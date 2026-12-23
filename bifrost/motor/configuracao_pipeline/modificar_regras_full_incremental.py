import json
import boto3


import pymysql
from bifrost.motor.monitoramento_execucoes.ocorrencias import abrir_controle, consultar_regras_incrementais

def consultar_tabelas_pendentes(configuracao: dict) -> list[dict]:
    pipeline_id = configuracao["pipeline_id"]
    ambiente = configuracao["environment"]
    schema_origem = configuracao["source"]["schema"]

    conexao = abrir_controle(configuracao)

    try:
        with conexao.cursor(pymysql.cursors.DictCursor) as cursor:
            consulta = """
                select
                    pipeline_id,
                    environment,
                    source_schema,
                    table_name,
                    decision,
                    watermark_column,
                    full_enabled
                from tb_bifrost_controle_incremental
                where pipeline_id = %s
                    and environment = %s
                    and source_schema = %s
                order by table_name
            """
            cursor.execute(
                consulta,
                (pipeline_id, ambiente, schema_origem),
            )

            tabelas_pendentes = cursor.fetchall()

        return tabelas_pendentes

    finally:
        conexao.close()

def consultar_configuracao_s3(
        bucket: str,
        chave: str,
        regiao: str,
) -> dict:
    try:
        cliente_s3 = boto3.client("s3", region_name=regiao)

        resposta = cliente_s3.get_object(
            Bucket= bucket,
            Key=chave,
        )

        conteudo_json = resposta ["Body"].read()
        configuracao_publicada = json.loads(conteudo_json)

        return configuracao_publicada
    
    except Exception as erro:
        raise RuntimeError(
            "Não foi possível carregar a configuração publicada no S3."
        ) from erro

def incluir_tabelas_no_full(
    configuracao_publicada: dict,
    tabelas_selecionadas: list[str],
) -> dict:
    configuracao_full = configuracao_publicada["full"]
    selecao_atual = configuracao_full.get("table_selection")

    if selecao_atual is None:
        return configuracao_publicada

    if isinstance(selecao_atual, list) is False:
        raise ValueError("A seleção do full deve ser uma lista ou None.")

    for nome_tabela in tabelas_selecionadas:
        if nome_tabela not in selecao_atual:
            selecao_atual.append(nome_tabela)

    return configuracao_publicada

def salvar_tabelas_no_full(
    configuracao: dict,
    bucket: str,
    chave: str,
    regiao: str,
    tabelas_selecionadas: list[str],
    incluir: bool = True,
    regras: dict[str, dict] | None = None,
) -> None:
    if len(tabelas_selecionadas) == 0:
        raise ValueError("Selecione pelo menos uma tabela.")

    pipeline_id = configuracao["pipeline_id"]
    ambiente = configuracao["environment"]
    schema_origem = configuracao["source"]["schema"]

    responsavel = None
    catalogo = {}
    desativadas = []
    if regras is not None:
        if incluir is False or set(regras) != set(tabelas_selecionadas):
            raise ValueError("As regras devem corresponder às tabelas incluídas no full.")
        catalogo = {tabela["name"]: tabela for tabela in consultar_regras_incrementais(configuracao)}
        for nome_tabela, regra in regras.items():
            tabela = catalogo.get(nome_tabela)
            if tabela is None or (tabela["readable"] is False and regra["decision"] != "DESATIVADA"):
                raise ValueError(f"Tabela indisponível na origem: {nome_tabela}.")
            if regra["decision"] == "DESATIVADA":
                desativadas.append(nome_tabela)
            if regra["decision"] not in {"INCREMENTAL", "SOMENTE_FULL", "DESATIVADA"}:
                raise ValueError(f"Decisão inválida: {nome_tabela}.")
            if regra["decision"] == "INCREMENTAL":
                if configuracao.get("execution_mode") != "INCREMENTAL":
                    raise ValueError("O pipeline não está publicado em modo incremental.")
                if len(tabela["primary_key"]) == 0 or regra["column"] not in tabela["columns"]:
                    raise ValueError(f"Chave primária ou coluna incremental inválida: {nome_tabela}.")
        responsavel = boto3.client("sts").get_caller_identity()["Arn"]
    cliente_s3 = boto3.client("s3", region_name=regiao)
    conexao = abrir_controle(configuracao)
    s3_atualizado = False

    try:
        with conexao.cursor() as cursor:
            cursor.execute(
                "SELECT block_incremental, lease_until > UTC_TIMESTAMP(6) "
                "FROM tb_bifrost_controle_pipeline "
                "WHERE pipeline_id = %s AND environment = %s FOR UPDATE",
                (pipeline_id, ambiente),
            )
            pipeline = cursor.fetchone()
            if pipeline is None or pipeline[0] == 1 or pipeline[1] == 1:
                raise RuntimeError("Pipeline ocupado; aguarde a execução ou publicação terminar.")
            for nome_tabela in tabelas_selecionadas:
                habilitar_full = incluir
                cursor.execute(
                    """
                    SELECT table_name, decision, watermark_column
                    FROM tb_bifrost_controle_incremental
                    WHERE pipeline_id = %s
                      AND environment = %s
                      AND source_schema = %s
                      AND table_name = %s
                    FOR UPDATE
                    """,
                    (
                        pipeline_id,
                        ambiente,
                        schema_origem,
                        nome_tabela,
                    ),
                )

                registro = cursor.fetchone()
                if regras is not None:
                    regra = regras[nome_tabela]
                    decisao = regra["decision"]
                    coluna = None
                    if decisao == "DESATIVADA":
                        habilitar_full = False
                        decisao = "SOMENTE_FULL"
                    if decisao == "INCREMENTAL":
                        coluna = regra["column"]
                    if registro is None or registro[1:] != (decisao, coluna):
                        cursor.execute(
                            "INSERT INTO tb_bifrost_controle_incremental "
                            "(pipeline_id, environment, source_schema, table_name, decision, watermark_column, "
                            "changed_by, changed_at, full_enabled) VALUES (%s,%s,%s,%s,%s,%s,%s,UTC_TIMESTAMP(6),%s) "
                            "ON DUPLICATE KEY UPDATE decision=VALUES(decision), watermark_column=VALUES(watermark_column), "
                            "changed_by=VALUES(changed_by), changed_at=UTC_TIMESTAMP(6), "
                            "initialized_at=NULL, full_execution_id=NULL, full_enabled=VALUES(full_enabled)",
                            (pipeline_id, ambiente, schema_origem, nome_tabela, decisao, coluna, responsavel, habilitar_full),
                        )
                        continue
                if registro is None:
                    raise ValueError(
                        f"Tabela não encontrada no controle: {nome_tabela}."
                    )
                if incluir is False and registro[1] == "INCREMENTAL":
                    raise ValueError(
                        f"Retire {nome_tabela} do incremental antes de removê-la do full."
                    )

                cursor.execute(
                    """
                    UPDATE tb_bifrost_controle_incremental
                    SET full_enabled = %s
                    WHERE pipeline_id = %s
                      AND environment = %s
                      AND source_schema = %s
                      AND table_name = %s
                    """,
                    (
                        habilitar_full,
                        pipeline_id,
                        ambiente,
                        schema_origem,
                        nome_tabela,
                    ),
                )

            #procedimento no s3 agora
            resposta = cliente_s3.get_object(
                Bucket=bucket,
                Key=chave,
            )

            identificador_versao = resposta["ETag"]
            configuracao_publicada = json.loads(
                resposta["Body"].read()
            )

            if configuracao_publicada["pipeline_id"] != pipeline_id:
                raise ValueError("O JSON pertence a outro pipeline.")

            if configuracao_publicada["environment"] != ambiente:
                raise ValueError("O JSON pertence a outro ambiente.")

            if configuracao_publicada["source"]["schema"] != schema_origem:
                raise ValueError("O JSON pertence a outro schema.")

            if incluir:
                if len(desativadas) > 0 and configuracao_publicada["full"].get("table_selection") is None:
                    configuracao_publicada["full"]["table_selection"] = sorted(catalogo)
                ativas = [nome for nome in tabelas_selecionadas if nome not in desativadas]
                incluir_tabelas_no_full(configuracao_publicada, ativas)
                if len(desativadas) > 0:
                    retirar_tabelas_do_full(configuracao_publicada, desativadas)
                    selecao_incremental = configuracao_publicada.get("incremental_selection")
                    if isinstance(selecao_incremental, list):
                        configuracao_publicada["incremental_selection"] = [
                            escolha for escolha in selecao_incremental if escolha["name"] not in desativadas
                        ]
                    for tabela in configuracao_publicada.get("tables", []):
                        if tabela["name"] in desativadas:
                            tabela.update(
                                incremental_status="SKIPPED", incremental_eligible=False,
                                watermark_column=None, incremental_capability=None, full_enabled=False,
                            )
            else:
                configuracao_publicada = retirar_tabelas_do_full(configuracao_publicada, tabelas_selecionadas)

            conteudo_json = json.dumps(
                configuracao_publicada,
                ensure_ascii=False,
                indent=2,
            ).encode("utf-8")

            cliente_s3.put_object(
                Bucket=bucket,
                Key=chave,
                Body=conteudo_json,
                ContentType="application/json",
                IfMatch=identificador_versao,
            )
            s3_atualizado = True

        conexao.commit()

    except Exception as erro:
        conexao.rollback()
        if s3_atualizado:
            raise RuntimeError(
                "O S3 foi atualizado, mas o commit no MySQL falhou ou ficou incerto. "
                "Confira e reconcilie os dois estados antes de tentar novamente."
            ) from erro
        raise

    finally:
        conexao.close()

def retirar_tabelas_do_full(
    configuracao_publicada: dict,
    tabelas_selecionadas: list[str],
) -> dict:
    configuracao_full = configuracao_publicada["full"]
    selecao_atual = configuracao_full.get("table_selection")

    if selecao_atual is None:
        raise ValueError(
            "O full está configurado para descobrir todas as tabelas. "
            "É necessário montar uma seleção explícita antes de retirar tabelas."
        )

    if isinstance(selecao_atual, list) is False:
        raise ValueError("A seleção do full deve ser uma lista ou None.")

    for nome_tabela in tabelas_selecionadas:
        if nome_tabela in selecao_atual:
            selecao_atual.remove(nome_tabela)

    if len(selecao_atual) == 0:
        raise ValueError(
            "A retirada deixaria o full sem tabelas selecionadas."
        )
    return configuracao_publicada

    
