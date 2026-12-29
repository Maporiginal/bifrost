"""Contrato e MERGE de novo_admin adaptados para TEMP e RAW do Bifrost."""

import re

from google.api_core.exceptions import NotFound
from google.cloud import bigquery
from bifrost.motor.executores.helper_shared_glue_lambda.politica_incremental import tipo_coluna_temporal
from bifrost.motor.executores.helper_shared_glue_lambda.tipos_estruturados import tipo_array_postgres


TIPOS_EQUIVALENTES = {"INTEGER": "INT64", "FLOAT": "FLOAT64", "BOOLEAN": "BOOL"}


def tipo_raw(coluna: dict) -> str:
    elemento_array = tipo_array_postgres(coluna)
    if elemento_array is not None:
        return f"ARRAY<{elemento_array}>"
    tipo = coluna["type"].lower()
    udt = str(coluna.get("udt_name") or "").lower()
    tipo_declarado = coluna.get("bq_type")
    if tipo_declarado is not None:
        if tipo_declarado != "BOOL" or tipo != "tinyint(1)" or udt != "tinyint":
            raise ValueError(f"Tipo BigQuery declarado inválido para {coluna['name']}.")
        return "BOOL"
    if "unsigned" in tipo and udt == "bigint":
        return "NUMERIC"
    if tipo in {"smallint", "integer", "bigint"} or udt in {
        "int2", "int4", "int8", "tinyint", "smallint", "mediumint", "int", "integer", "bigint", "year",
    }:
        return "INT64"
    if tipo in {"real", "double precision"} or udt in {"float4", "float8", "float", "double"}:
        return "FLOAT64"
    if tipo.startswith("numeric") or tipo.startswith("decimal") or udt in {"numeric", "decimal"}:
        escala = coluna.get("numeric_scale")
        if escala is None or int(escala) > 9:
            return "BIGNUMERIC"
        return "NUMERIC"
    if udt == "money":
        return "NUMERIC"
    if tipo == "boolean" or udt == "bool":
        return "BOOL"
    if tipo == "date" or udt == "date":
        return "DATE"
    if "timestamp" in tipo or udt in {"timestamp", "timestamptz", "datetime"}:
        return "TIMESTAMP"
    if tipo in {"json", "jsonb"} or udt in {"json", "jsonb"}:
        return "JSON"
    if udt in {"binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob"}:
        return "BYTES"
    return "STRING"


def tipo_staging(coluna: dict) -> str:
    tipo = tipo_raw(coluna)
    if tipo in {"JSON", "NUMERIC", "BIGNUMERIC"}:
        return "STRING"
    return tipo


def criar_campo_bigquery(nome_coluna: str, tipo_coluna: str) -> bigquery.SchemaField:
    """Traduz o tipo SQL do motor para o formato da API de tabelas."""
    if tipo_coluna.startswith("ARRAY<"):
        tipo_elemento = tipo_coluna[6:-1]
        return bigquery.SchemaField(nome_coluna, tipo_elemento, mode="REPEATED")

    return bigquery.SchemaField(nome_coluna, tipo_coluna)


def identificador(nome: str) -> str:
    if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", nome) is None:
        raise ValueError(f"Identificador BigQuery inválido: {nome!r}.")
    return f"`{nome}`"


def validar_contrato(cliente, raw: str, colunas: list[dict], adicionar: bool) -> dict[str, str]:
    tipos_origem = {coluna["name"]: tipo_raw(coluna) for coluna in colunas}
    try:
        tabela = cliente.get_table(raw)
    except NotFound:
        if adicionar:
            raise RuntimeError("Tabela RAW ausente; execute o full inicial.")
        return tipos_origem
    tipos_existentes = {}
    for campo in tabela.schema:
        tipo_campo = TIPOS_EQUIVALENTES.get(campo.field_type, campo.field_type)
        if campo.mode == "REPEATED":
            tipo_campo = f"ARRAY<{tipo_campo}>"
        tipos_existentes[campo.name] = tipo_campo
    contrato = {}
    for nome, tipo in tipos_origem.items():
        tipo_atual = tipos_existentes.get(nome)
        if tipo_atual is not None and tipo_atual != tipo and (tipo.startswith("ARRAY<") or tipo_atual.startswith("ARRAY<")):
            raise RuntimeError(f"Tipo ou modo incompatível na coluna {nome}: RAW {tipo_atual}, origem {tipo}; execute um full validado.")
        if tipo_atual is not None and tipo_atual != tipo:
            if tipo_atual not in {"STRING", "DATETIME", "BYTES"}:
                raise RuntimeError(f"Tipo incompatível na coluna {nome}: {tipo_atual} → {tipo}.")
            if tipo_atual == "DATETIME" and tipo != "TIMESTAMP":
                raise RuntimeError(f"Tipo incompatível na coluna {nome}: {tipo_atual} → {tipo}.")
            if tipo_atual == "BYTES" and tipo != "STRING":
                raise RuntimeError(f"Tipo incompatível na coluna {nome}: {tipo_atual} → {tipo}.")
        if tipo_atual is None:
            contrato[nome] = tipo
        else:
            contrato[nome] = tipo_atual
    if adicionar:
        for nome, tipo in tipos_origem.items():
            if nome not in tipos_existentes:
                cliente.query(
                    f"ALTER TABLE `{raw}` ADD COLUMN IF NOT EXISTS {identificador(nome)} {tipo}"
                ).result()
    return contrato


def expressao_origem(nome: str, tipo: str) -> str:
    coluna = f"s.{identificador(nome)}"
    if tipo == "JSON":
        texto_json = f"CAST({coluna} AS STRING)"
        return (
            f"COALESCE(SAFE.PARSE_JSON({texto_json}, wide_number_mode=>'exact'), "
            f"PARSE_JSON({texto_json}, wide_number_mode=>'round'))"
        )
    if tipo == "BYTES":
        return f"FROM_BASE64(CAST({coluna} AS STRING))"
    if tipo == "DATETIME":
        return f"CAST({coluna} AS DATETIME)"
    if tipo in {"INT64", "FLOAT64", "NUMERIC", "BIGNUMERIC"}:
        return f"CAST({coluna} AS {tipo})"
    if tipo == "STRING":
        return f"CAST({coluna} AS STRING)"
    return coluna


def sql_full(raw: str, staging: str, colunas: list[dict], contrato: dict[str, str]) -> str:
    campos = []
    for coluna in colunas:
        nome = coluna["name"]
        campos.append(f"{expressao_origem(nome, contrato[nome])} AS {identificador(nome)}")
    return f"CREATE OR REPLACE TABLE `{raw}` AS SELECT {', '.join(campos)} FROM `{staging}` s"


def sql_incremental(
    raw: str, staging: str, colunas: list[dict], chaves_primarias: list[str],
    contrato: dict[str, str], coluna_watermark: str = "updated_at",
    capacidade: str = "INSERT_UPDATE",
) -> str:
    if len(chaves_primarias) == 0:
        raise RuntimeError("Tabela incremental sem chave primária.")
    colunas_por_nome = {coluna["name"]: coluna for coluna in colunas}
    for chave in chaves_primarias:
        if chave not in colunas_por_nome:
            raise RuntimeError(f"Chave primária ausente no staging: {chave}.")
    if tipo_coluna_temporal(coluna_watermark) is None:
        raise RuntimeError("Coluna de watermark inválida.")
    if coluna_watermark not in colunas_por_nome:
        raise RuntimeError("Coluna de watermark ausente no staging.")
    if capacidade not in {"INSERT_ONLY", "INSERT_UPDATE"}:
        raise RuntimeError("Capacidade incremental inválida.")
    if tipo_coluna_temporal(coluna_watermark) == "CRIACAO" and capacidade != "INSERT_ONLY":
        raise RuntimeError("Coluna de criação só permite incremental de inserções.")
    particao = ", ".join(identificador(chave) for chave in chaves_primarias)
    condicao = " AND ".join(
        f"t.{identificador(chave)} = {expressao_origem(chave, contrato[chave])}"
        for chave in chaves_primarias
    )
    atualizacoes = ", ".join(
        f"t.{identificador(nome)} = {expressao_origem(nome, contrato[nome])}"
        for nome, coluna in colunas_por_nome.items() if nome not in chaves_primarias
    )
    nomes = ", ".join(identificador(nome) for nome in colunas_por_nome)
    valores = ", ".join(
        expressao_origem(nome, contrato[nome]) for nome in colunas_por_nome
    )
    clausula_atualizacao = ""
    if capacidade == "INSERT_UPDATE":
        clausula_atualizacao = f"WHEN MATCHED THEN UPDATE SET {atualizacoes} "
    nomes_existentes = {nome.lower() for nome in colunas_por_nome}
    coluna_temporaria = "numero_linha_bifrost"
    sufixo = 1
    while coluna_temporaria.lower() in nomes_existentes:
        coluna_temporaria = f"numero_linha_bifrost_{sufixo}"
        sufixo += 1
    alias_temporario = identificador(coluna_temporaria)
    return (
        f"MERGE `{raw}` t USING ("
        f"SELECT * EXCEPT({alias_temporario}) FROM ("
        f"SELECT s.*, ROW_NUMBER() OVER (PARTITION BY {particao} "
        f"ORDER BY {identificador(coluna_watermark)} DESC, TO_JSON_STRING(s) DESC) AS {alias_temporario} "
        f"FROM `{staging}` s) WHERE {alias_temporario} = 1) s "
        f"ON {condicao} {clausula_atualizacao}"
        f"WHEN NOT MATCHED THEN INSERT ({nomes}) VALUES ({valores})"
    )
