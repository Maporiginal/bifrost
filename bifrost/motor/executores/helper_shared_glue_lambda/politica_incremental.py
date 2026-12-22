"""Decisões incrementais por tabela e preparação após o full."""

from copy import deepcopy

import pymysql


TIPOS_TEMPORAIS = {"timestamp", "timestamptz", "datetime"}
COLUNAS_CRIACAO = {"created_at", "criado_em", "data_criacao"}
COLUNAS_WATERMARK = COLUNAS_CRIACAO | {"updated_at"}


def tipo_coluna_temporal(nome: str) -> str | None:
    normalizado = nome.lower().replace("_", "")
    if normalizado == "updatedat":
        return "ATUALIZACAO"
    if normalizado in {"createdat", "criadoem", "datacriacao"}:
        return "CRIACAO"
    return None


def preparar_catalogo(conexao, configuracao: dict, catalogo: list[dict]) -> tuple[list[dict], list[dict]]:
    """Registra candidatos novos sem sobrescrever decisões já tomadas."""
    politicas = carregar_politicas(conexao, configuracao)
    for tabela in catalogo:
        nome = tabela["name"]
        candidatos = colunas_temporais(tabela)
        if nome in politicas or tabela.get("readable") is False:
            continue
        if len(tabela.get("primary_key", [])) == 0 or len(candidatos) == 0:
            continue
        with conexao.cursor() as cursor:
            cursor.execute(
                "INSERT INTO tb_bifrost_controle_incremental "
                "(pipeline_id, environment, source_schema, table_name, decision, "
                "watermark_column, changed_by, changed_at) "
                "VALUES (%s, %s, %s, %s, 'PENDENTE', NULL, 'descoberta_automatica', UTC_TIMESTAMP(6)) "
                "ON DUPLICATE KEY UPDATE table_name = VALUES(table_name)",
                (*identidade_pipeline(configuracao), nome),
            )
    politicas = carregar_politicas(conexao, configuracao)
    cadastradas = {tabela["name"]: tabela for tabela in configuracao.get("tables", [])}
    tabelas = []
    pendentes = []
    for descoberta in catalogo:
        tabela = aplicar_politica(descoberta, politicas.get(descoberta["name"]))
        copiar_tipos_declarados(cadastradas.get(tabela["name"], {}), tabela["columns"])
        tabelas.append(tabela)
        if (tabela.get("readable") is not False and len(tabela.get("primary_key", [])) > 0
                and len(colunas_temporais(tabela)) > 0 and tabela.get("decision") == "PENDENTE"):
            pendentes.append({"table": tabela["name"], "columns": colunas_temporais(tabela)})
    return tabelas, pendentes


def identidade_pipeline(configuracao: dict) -> tuple[str, str, str]:
    return configuracao["pipeline_id"], configuracao["environment"], configuracao["source"]["schema"]


def colunas_temporais(tabela: dict) -> list[str]:
    return [
        coluna["name"] for coluna in tabela.get("columns", [])
        if tipo_coluna_temporal(coluna["name"]) is not None
        and str(coluna.get("udt_name") or "").lower() in TIPOS_TEMPORAIS
    ]


def carregar_politicas(conexao, configuracao: dict) -> dict[str, dict]:
    with conexao.cursor(pymysql.cursors.DictCursor) as cursor:
        cursor.execute(
            "SELECT table_name, decision, watermark_column, changed_by, changed_at, "
            "initialized_at, full_execution_id, full_enabled FROM tb_bifrost_controle_incremental "
            "WHERE pipeline_id = %s AND environment = %s AND source_schema = %s FOR UPDATE",
            identidade_pipeline(configuracao),
        )
        return {registro["table_name"]: registro for registro in cursor.fetchall()}


def copiar_tipos_declarados(cadastrada: dict, colunas: list[dict]) -> None:
    publicadas = {coluna["name"]: coluna for coluna in cadastrada.get("columns", [])}
    for coluna in colunas:
        anterior = publicadas.get(coluna["name"])
        if anterior is None or anterior.get("bq_type") is None:
            continue
        if str(anterior["type"]).lower() == str(coluna["type"]).lower():
            coluna["bq_type"] = anterior["bq_type"]


def aplicar_politica(descoberta: dict, politica: dict | None) -> dict:
    tabela = deepcopy(descoberta)
    tabela["incremental_status"] = "SKIPPED"
    tabela["incremental_eligible"] = False
    tabela["watermark_column"] = None
    tabela["incremental_capability"] = None
    tabela["incremental_ready"] = False
    tabela["decision"] = "PENDENTE"
    tabela["incremental_reason"] = "Aguardando decisão sobre incremental."
    tabela["full_enabled"] = None
    if politica is None:
        return tabela
    tabela["full_enabled"] = politica["full_enabled"]
    tabela["decision"] = politica["decision"]
    if politica["decision"] != "INCREMENTAL":
        if politica["decision"] == "SOMENTE_FULL":
            tabela["incremental_reason"] = "Somente full aprovado no controle."
        return tabela
    if len(tabela.get("primary_key", [])) == 0:
        tabela["incremental_reason"] = "Sem chave primária declarada; somente full."
        return tabela
    coluna = politica["watermark_column"]
    if coluna not in colunas_temporais(tabela):
        tabela["incremental_reason"] = "Watermark escolhido ausente ou sem tipo temporal compatível."
        return tabela
    tabela["incremental_status"] = "ELIGIBLE"
    tabela["incremental_eligible"] = True
    tabela["watermark_column"] = coluna
    tabela["incremental_capability"] = "INSERT_ONLY"
    if tipo_coluna_temporal(coluna) == "ATUALIZACAO":
        tabela["incremental_capability"] = "INSERT_UPDATE"
    inicializacao = politica.get("initialized_at")
    alteracao = politica.get("changed_at")
    if (inicializacao is not None and politica.get("full_execution_id") is not None
            and (alteracao is None or inicializacao >= alteracao)):
        tabela["incremental_ready"] = True
    tabela["incremental_reason"] = "Incremental selecionado; aguardando full validado."
    if tabela["incremental_ready"]:
        tabela["incremental_reason"] = "Incremental preparado após full validado."
    return tabela


def confirmar_full(conexao, configuracao: dict, tabela: dict, execucao_id: str) -> None:
    if tabela.get("incremental_status") != "ELIGIBLE":
        return
    with conexao.cursor() as cursor:
        cursor.execute(
            "UPDATE tb_bifrost_controle_incremental SET initialized_at = UTC_TIMESTAMP(6), "
            "full_execution_id = %s WHERE pipeline_id = %s AND environment = %s "
            "AND source_schema = %s AND table_name = %s AND decision = 'INCREMENTAL' "
            "AND watermark_column = %s",
            (execucao_id, *identidade_pipeline(configuracao), tabela["name"], tabela["watermark_column"]),
        )


def selecao_evento(tabela: dict) -> dict:
    return {
        "name": tabela["name"], "primary_key": tabela["primary_key"],
        "watermark_column": tabela["watermark_column"],
        "incremental_capability": tabela["incremental_capability"],
    }


def validar_selecao(conexao, configuracao: dict, selecao: dict) -> None:
    politica = carregar_politicas(conexao, configuracao).get(selecao["name"])
    if politica is None or politica["decision"] != "INCREMENTAL":
        raise RuntimeError("Tabela não aprovada para incremental no controle MySQL.")
    if politica["watermark_column"] != selecao["watermark_column"]:
        raise RuntimeError("Watermark do evento difere da decisão vigente.")
    if (politica.get("initialized_at") is None or politica.get("full_execution_id") is None
            or politica["initialized_at"] < politica["changed_at"]):
        raise RuntimeError("Tabela aguarda um full validado após a escolha incremental.")


def registrar_cadastro(conexao, configuracao: dict, executar_full: bool, configuracao_anterior: dict | None = None, *, somente_validar: bool = False) -> None:
    """O cadastro explícito define escolhas; repetições não invalidam o full anterior."""
    politicas = carregar_politicas(conexao, configuracao)
    anteriores = {}
    if configuracao_anterior is not None:
        anteriores = {tabela["name"]: tabela for tabela in configuracao_anterior.get("tables", [])}
    for tabela in configuracao["tables"]:
        decisao = "SOMENTE_FULL"
        coluna = None
        if tabela["incremental_status"] == "ELIGIBLE":
            decisao = "INCREMENTAL"
            coluna = tabela["watermark_column"]
        anterior = politicas.get(tabela["name"])
        publicada = anteriores.get(tabela["name"])
        if anterior is not None and publicada is not None:
            mesma_selecao = publicada.get("incremental_status") == tabela["incremental_status"]
            mesmo_watermark = publicada.get("watermark_column") == coluna
            if mesma_selecao and mesmo_watermark:
                continue
        if anterior is not None and anterior["decision"] == decisao and anterior["watermark_column"] == coluna:
            continue
        if decisao == "INCREMENTAL" and executar_full is False:
            raise ValueError(f"{tabela['name']}: nova escolha incremental exige um full nesta publicação.")
        if somente_validar:
            continue
        with conexao.cursor() as cursor:
            cursor.execute(
                "INSERT INTO tb_bifrost_controle_incremental "
                "(pipeline_id, environment, source_schema, table_name, decision, watermark_column, changed_by, changed_at) "
                "VALUES (%s, %s, %s, %s, %s, %s, 'cadastro_publicado', UTC_TIMESTAMP(6)) "
                "ON DUPLICATE KEY UPDATE decision = VALUES(decision), watermark_column = VALUES(watermark_column), "
                "changed_by = VALUES(changed_by), changed_at = UTC_TIMESTAMP(6), initialized_at = NULL, full_execution_id = NULL",
                (*identidade_pipeline(configuracao), tabela["name"], decisao, coluna),
            )
