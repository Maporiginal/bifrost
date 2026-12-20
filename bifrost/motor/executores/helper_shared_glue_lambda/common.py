"""Conexões e operações comuns aos executores do piloto."""

import base64
import json
import os
import re
from decimal import Decimal
from datetime import datetime, timezone
from io import BytesIO
from uuid import UUID

import boto3
import pymysql as pymysql
import pyarrow as pa
from google.cloud import bigquery
from google.oauth2 import service_account
from bifrost.motor.executores.helper_shared_glue_lambda.credenciais_origem import normalizar_credenciais_origem
from bifrost.motor.executores.helper_shared_glue_lambda.controle_conexao import ConexaoControle






def carregar_configuracao() -> dict:
    bucket = os.environ["CONFIG_BUCKET"]
    chave = os.environ["CONFIG_KEY"]
    resposta = boto3.client("s3").get_object(Bucket=bucket, Key=chave)
    return json.loads(resposta["Body"].read())


def ler_secret(nome: str, regiao: str) -> dict:
    cliente = boto3.client("secretsmanager", region_name=regiao)
    resposta = cliente.get_secret_value(SecretId=nome)
    return normalizar_credenciais_origem(json.loads(resposta["SecretString"]))


def abrir_controle(configuracao: dict, limitar_operacao: bool = False):
    controle = configuracao["control"]
    credenciais = ler_secret(controle["mysql_secret"], controle["mysql_secret_region"])
    conexao = ConexaoControle(credenciais, controle["mysql_database"])
    return conexao.abrir_mysql(autocommit=False, limitar_operacao=limitar_operacao)


def abrir_origem(configuracao: dict):
    from bifrost.motor.executores.helper_shared_glue_lambda.source_engine import FonteDados

    origem = configuracao["source"]
    credenciais = ler_secret(origem["secret_name"], origem["secret_region"])
    return FonteDados(origem, credenciais).abrir()


def abrir_bigquery(configuracao: dict):
    segredo = configuracao["bigquery"]
    dados = ler_secret(segredo["credentials_secret"], segredo["credentials_secret_region"])
    credencial = dados["credentials"]
    if isinstance(credencial, str):
        credencial = json.loads(base64.b64decode(credencial))
    identidade = service_account.Credentials.from_service_account_info(credencial)
    return bigquery.Client(
        project=configuracao["destination"]["project"],
        credentials=identidade,
        location=configuracao["destination"]["location"],
    )


def nome_tabela_bigquery(configuracao: dict, dataset: str, tabela: str) -> str:
    return f"{configuracao['destination']['project']}.{dataset}.{tabela}"


def prefixo_execucao(configuracao: dict, modo: str, inicio: str) -> str:
    if modo not in {"full", "incremental"}:
        raise ValueError("Modo de execução desconhecido.")
    instante = datetime.fromisoformat(inicio.replace("Z", "+00:00"))
    if instante.tzinfo is None:
        raise ValueError("Horário de execução precisa conter fuso UTC.")
    instante = instante.astimezone(timezone.utc)
    data = instante.strftime("%Y-%m-%d")
    hora = instante.strftime("%H-%M-%S.%f")
    return (
        f"bifrost/{configuracao['environment']}/{configuracao['pipeline_id']}/"
        f"execucoes/{modo}/{data}/{hora}/"
    )


def chave_dados(configuracao: dict, inicio: str, tabela: str, parte: int) -> str:
    prefixo = prefixo_execucao(configuracao, "incremental", inicio)
    return f"{prefixo}tabelas/{tabela}/parte-{parte:05d}.parquet"


def gravar_resultado_execucao(
    configuracao: dict, modo: str, inicio: str, execucao_id: str,
    tabela: str, status: str, extraidas: int | None = None,
    publicadas: int | None = None, watermark: str | None = None,
    erro: str | None = None,
) -> None:
    prefixo = prefixo_execucao(configuracao, modo, inicio)
    resultado = {
        "execution_id": execucao_id,
        "pipeline_id": configuracao["pipeline_id"],
        "mode": modo.upper(),
        "table": tabela,
        "status": status,
        "rows_extracted": extraidas,
        "rows_published": publicadas,
        "watermark_published_until": watermark,
        "error": erro,
        "updated_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    cliente_s3 = boto3.client("s3")
    cliente_s3.put_object(
        Bucket=configuracao["storage"]["bucket"],
        Key=f"{prefixo}tabelas/{tabela}/resultado.json",
        Body=json.dumps(resultado, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
    )


def publicar_watermark(
    conexao, configuracao: dict, tabela: str, fim_janela: datetime, execucao_id: str,
    confirmar: bool = True,
) -> None:
    if fim_janela.tzinfo is not None:
        fim_janela = fim_janela.astimezone(timezone.utc).replace(tzinfo=None)
    with conexao.cursor() as cursor:
        cursor.execute(
            "INSERT INTO tb_bifrost_controle_tabela_estado "
            "(pipeline_id, environment, source_schema, table_name, published_until, execution_id, updated_at) "
            "VALUES (%s, %s, %s, %s, %s, %s, UTC_TIMESTAMP(6)) "
            "ON DUPLICATE KEY UPDATE published_until = GREATEST(COALESCE(published_until, '1970-01-01 00:00:00'), VALUES(published_until)), "
            "execution_id = VALUES(execution_id), updated_at = UTC_TIMESTAMP(6)",
            (
                configuracao["pipeline_id"],
                configuracao["environment"],
                configuracao["source"]["schema"],
                tabela,
                fim_janela,
                execucao_id,
            ),
        )
    if confirmar:
        conexao.commit()


def carregar_parquet(bigquery_cliente, dados: bytes, tabela_destino: str, gravacao: str) -> None:
    from google.cloud.bigquery.format_options import ParquetOptions

    configuracao_job = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=gravacao,
    )
    opcoes_parquet = ParquetOptions()
    opcoes_parquet.enable_list_inference = True
    configuracao_job.parquet_options = opcoes_parquet
    job = bigquery_cliente.load_table_from_file(
        BytesIO(dados), tabela_destino, job_config=configuracao_job
    )
    job.result()


def linhas_para_arrow(colunas: list[dict], nomes: list[str], registros: list[tuple], origem: dict | None = None, tabela: str = "não informada"):
    from bifrost.motor.executores.helper_shared_glue_lambda.bigquery_engine import tipo_raw
    from bifrost.motor.executores.helper_shared_glue_lambda.fuso_origem import converter_valor_utc
    from bifrost.motor.executores.helper_shared_glue_lambda.tipos_estruturados import ler_array_json, tipo_array_postgres

    if origem is None:
        origem = {"type": "postgres", "timezone": "UTC"}

    campos = []
    colunas_por_nome = {coluna["name"]: coluna for coluna in colunas}
    for nome in nomes:
        tipo_origem = colunas_por_nome[nome]["type"].lower()
        tipo_basico = str(colunas_por_nome[nome].get("udt_name") or "").lower()
        elemento_array = tipo_array_postgres(colunas_por_nome[nome])
        if elemento_array is not None:
            tipos_arrow = {"STRING": pa.string(), "INT64": pa.int64(), "FLOAT64": pa.float64(), "BOOL": pa.bool_(), "DATE": pa.date32(), "TIMESTAMP": pa.timestamp("us", tz="UTC")}
            tipo_arrow = pa.list_(tipos_arrow[elemento_array])
        elif tipo_raw(colunas_por_nome[nome]) == "BOOL":
            tipo_arrow = pa.bool_()
        elif (tipo_origem in {"smallint", "integer", "bigint"} or tipo_basico in {
            "tinyint", "smallint", "mediumint", "int", "integer", "bigint", "year",
        }) and tipo_raw(colunas_por_nome[nome]) == "INT64":
            tipo_arrow = pa.int64()
        elif tipo_origem in {"real", "double precision"} or tipo_basico in {"float", "double"}:
            tipo_arrow = pa.float64()
        elif tipo_origem == "boolean":
            tipo_arrow = pa.bool_()
        elif tipo_origem == "date" or tipo_basico == "date":
            tipo_arrow = pa.date32()
        elif "timestamp" in tipo_origem or tipo_basico in {"datetime", "timestamp"}:
            tipo_arrow = pa.timestamp("us", tz="UTC")
        else:
            tipo_arrow = pa.string()
        campos.append(pa.field(nome, tipo_arrow))
    esquema = pa.schema(campos)
    linhas = []
    for registro in registros:
        linha = {}
        for nome, valor in zip(nomes, registro):
            if pa.types.is_list(esquema.field(nome).type):
                valor = ler_array_json(valor, nome)
                if valor is not None and tipo_array_postgres(colunas_por_nome[nome]) in {"DATE", "TIMESTAMP"}:
                    convertido = []
                    for elemento in valor:
                        if tipo_array_postgres(colunas_por_nome[nome]) == "DATE":
                            from datetime import date
                            convertido.append(date.fromisoformat(elemento))
                        else:
                            instante = datetime.fromisoformat(elemento.replace("Z", "+00:00"))
                            convertido.append(converter_valor_utc(instante, origem["type"], {"udt_name": str(colunas_por_nome[nome].get("udt_name", ""))[1:]}, origem))
                    valor = convertido
                linha[nome] = valor
                continue
            if origem.get("type") == "mysql" and isinstance(valor, str):
                if (pa.types.is_date(esquema.field(nome).type) or pa.types.is_timestamp(esquema.field(nome).type)) and re.fullmatch(r"0000-00-00(?: 00:00:00(?:\.0{1,6})?)?", valor):
                    valor = None
            if colunas_por_nome[nome].get("bq_type") == "BOOL" and valor is not None:
                if isinstance(valor, bool) is False and (isinstance(valor, int) is False or valor not in (0, 1)):
                    raise ValueError(f"Coluna {nome}: BOOL aceita somente 0, 1 ou NULL.")
                valor = bool(valor)
            if isinstance(valor, (dict, list)):
                valor = json.dumps(valor, ensure_ascii=False, default=str)
            elif isinstance(valor, (Decimal, UUID)):
                valor = str(valor)
            elif isinstance(valor, datetime) and pa.types.is_timestamp(esquema.field(nome).type):
                valor = converter_valor_utc(valor, origem["type"], colunas_por_nome[nome], origem)
            elif valor is not None and pa.types.is_string(esquema.field(nome).type) and isinstance(valor, str) is False:
                valor = str(valor)
            linha[nome] = valor
        linhas.append(linha)
    try:
        return pa.Table.from_pylist(linhas, schema=esquema)
    except (pa.ArrowException, TypeError, ValueError) as erro:
        for campo in esquema:
            try:
                pa.array([linha[campo.name] for linha in linhas], type=campo.type)
            except (pa.ArrowException, TypeError, ValueError) as erro_coluna:
                raise ValueError(
                    f"Tabela {tabela}; coluna {campo.name}; tipo esperado {campo.type}; "
                    f"valor incompatível ({type(erro_coluna).__name__})."
                ) from None
        raise ValueError(f"Tabela {tabela}; falha ao gerar Parquet ({type(erro).__name__}).") from None


def schema_bigquery(colunas: list[dict]) -> list:
    from bifrost.motor.executores.helper_shared_glue_lambda.bigquery_engine import tipo_staging

    campos = []
    for coluna in colunas:
        tipo = tipo_staging(coluna)
        if tipo.startswith("ARRAY<"):
            campos.append(bigquery.SchemaField(coluna["name"], tipo[6:-1], mode="REPEATED"))
        else:
            campos.append(bigquery.SchemaField(coluna["name"], tipo))
    return campos


def iniciar_execucao(conexao, configuracao: dict, execucao_id: str, modo: str) -> int:
    with conexao.cursor() as cursor:
        cursor.execute(
            "INSERT INTO tb_bifrost_auditoria_resultado "
            "(execution_id, pipeline_id, environment, execution_mode, status, started_at) "
            "VALUES (%s, %s, %s, %s, 'RUNNING', UTC_TIMESTAMP(6)) "
            "ON DUPLICATE KEY UPDATE status = 'RUNNING', finished_at = NULL, error_message = NULL",
            (execucao_id, configuracao["pipeline_id"], configuracao["environment"], modo),
        )
        cursor.execute(
            "SELECT id FROM tb_bifrost_auditoria_resultado WHERE execution_id = %s", (execucao_id,)
        )
        id_execucao = cursor.fetchone()[0]
    conexao.commit()
    return id_execucao


def registrar_tabela_execucao(
    conexao, id_execucao: int, configuracao: dict, tabela: str, status: str,
    extraidas: int | None = None, publicadas: int | None = None,
    erro: str | None = None,
) -> None:
    with conexao.cursor() as cursor:
        cursor.execute(
            "INSERT INTO tb_bifrost_auditoria_resultado "
            "(record_type, parent_execution_id, source_schema, table_name, status, rows_extracted, rows_published, "
            "started_at, finished_at, error_message) "
            "VALUES ('TABLE', %s, %s, %s, %s, %s, %s, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6), %s) "
            "ON DUPLICATE KEY UPDATE status = VALUES(status), rows_extracted = VALUES(rows_extracted), "
            "rows_published = VALUES(rows_published), error_message = VALUES(error_message), "
            "finished_at = UTC_TIMESTAMP(6)",
            (id_execucao, configuracao["source"]["schema"], tabela, status,
             extraidas, publicadas, erro),
        )
    conexao.commit()


def finalizar_execucao(conexao, id_execucao: int, status: str, erro: str | None = None) -> None:
    with conexao.cursor() as cursor:
        cursor.execute(
            "UPDATE tb_bifrost_auditoria_resultado SET status = %s, finished_at = UTC_TIMESTAMP(6), "
            "error_message = %s WHERE id = %s AND record_type = 'EXECUTION'",
            (status, erro, id_execucao),
        )
    conexao.commit()
