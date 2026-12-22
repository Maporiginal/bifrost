"""Consulta de auditoria e gestão da regra de full vazio."""

import json
from datetime import datetime, timezone
from pathlib import Path

import boto3
import pymysql
from bifrost.ambiente import obrigatorio


def listar_pipelines(diretorio_configuracoes: Path) -> list[Path]:
    caminhos = []
    for ambiente in ("dev", "prod"):
        caminhos.extend((diretorio_configuracoes / ambiente).glob("*.json"))
    return sorted(caminhos)


def carregar_configuracao(caminho: Path) -> dict:
    return json.loads(caminho.read_text(encoding="utf-8"))


def listar_pipelines_controle() -> list[dict]:
    configuracao = {"control": {
        "mysql_secret": obrigatorio("CONTROL_SECRET"),
        "mysql_secret_region": obrigatorio("CONTROL_SECRET_REGION"),
        "mysql_database": obrigatorio("CONTROL_DATABASE"),
    }}
    conexao = abrir_controle(configuracao)
    try:
        with conexao.cursor(pymysql.cursors.DictCursor) as cursor:
            cursor.execute(
                "SELECT pipeline_id, environment, configuration_json "
                "FROM tb_bifrost_controle_pipeline "
                "WHERE environment = %s AND status = %s",
                ("prod", "ENABLED"),
            )
            return cursor.fetchall()
    finally:
        conexao.close()


def abrir_controle(configuracao: dict):
    controle = configuracao["control"]
    sessao = boto3.Session(region_name=controle["mysql_secret_region"])
    resposta = sessao.client("secretsmanager").get_secret_value(
        SecretId=controle["mysql_secret"],
    )
    credenciais = json.loads(resposta["SecretString"])
    usuario = credenciais.get("username") or credenciais.get("user")
    return pymysql.connect(
        host=credenciais["host"],
        port=int(credenciais.get("port", 3306)),
        user=usuario,
        password=credenciais["password"],
        database=controle["mysql_database"],
        connect_timeout=10,
        autocommit=False,
    )


def listar_ocorrencias(configuracao: dict) -> list[dict]:
    conexao = abrir_controle(configuracao)
    try:
        with conexao.cursor(pymysql.cursors.DictCursor) as cursor:
            cursor.execute(
                "SELECT e.id, e.execution_id, e.execution_mode, e.status, "
                "e.started_at, e.finished_at, e.error_message, t.table_name, "
                "t.status AS table_status, t.error_message AS table_error, "
                "p.allow_empty_full "
                "FROM tb_bifrost_auditoria_resultado e "
                "LEFT JOIN tb_bifrost_auditoria_resultado t ON t.parent_execution_id = e.id "
                "LEFT JOIN tb_bifrost_controle_tabela_estado p ON "
                "p.pipeline_id = e.pipeline_id AND p.environment = e.environment "
                "AND p.source_schema = t.source_schema AND p.table_name = t.table_name "
                "WHERE e.pipeline_id = %s AND e.environment = %s AND e.record_type = 'EXECUTION' "
                "ORDER BY e.started_at DESC, t.table_name LIMIT 120",
                (configuracao["pipeline_id"], configuracao["environment"]),
            )
            return cursor.fetchall()
    finally:
        conexao.close()


def alterar_regra_vazio(configuracao: dict, tabela: str, permitir: bool, motivo: str) -> None:
    conexao = abrir_controle(configuracao)
    try:
        identidade = boto3.client("sts").get_caller_identity()
        responsavel = identidade["Arn"]
        with conexao.cursor() as cursor:
            cursor.execute(
                "SELECT 1 FROM tb_bifrost_auditoria_resultado t "
                "JOIN tb_bifrost_auditoria_resultado e ON e.id = t.parent_execution_id "
                "WHERE e.pipeline_id = %s AND e.environment = %s AND e.record_type = 'EXECUTION' "
                "AND t.source_schema = %s AND t.table_name = %s "
                "AND t.record_type = 'TABLE' AND t.status IN ('EMPTY_SOURCE', 'EMPTY_APPROVED') LIMIT 1",
                (configuracao["pipeline_id"], configuracao["environment"],
                 configuracao["source"]["schema"], tabela),
            )
            if cursor.fetchone() is None:
                raise ValueError("A tabela não tem ocorrência EMPTY_SOURCE neste pipeline.")
            cursor.execute(
                "INSERT INTO tb_bifrost_controle_tabela_estado "
                "(pipeline_id, environment, source_schema, table_name, allow_empty_full, "
                "changed_by, change_reason, changed_at, updated_at) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6)) "
                "ON DUPLICATE KEY UPDATE allow_empty_full = VALUES(allow_empty_full), "
                "changed_by = VALUES(changed_by), change_reason = VALUES(change_reason), "
                "changed_at = UTC_TIMESTAMP(6), updated_at = UTC_TIMESTAMP(6)",
                (configuracao["pipeline_id"], configuracao["environment"],
                 configuracao["source"]["schema"], tabela, permitir, responsavel, motivo),
            )
        conexao.commit()
    except Exception:
        conexao.rollback()
        raise
    finally:
        conexao.close()


def consultar_log_aws(configuracao: dict, ocorrencia: dict) -> str:
    regiao = configuracao["aws_region"]
    nome = configuracao["pipeline_id"].replace("_", "-")
    if ocorrencia["execution_mode"] == "FULL":
        recurso = f"bifrost-{nome}-full-{configuracao['environment']}"
        grupos = ["/aws-glue/jobs/error", "/aws-glue/jobs/output"]
        cliente_glue = boto3.Session(region_name=regiao).client("glue")
        resposta_runs = cliente_glue.get_job_runs(JobName=recurso, MaxResults=50)
        id_job = None
        for job in resposta_runs.get("JobRuns", []):
            if job.get("Arguments", {}).get("--full-request-id") == ocorrencia["execution_id"]:
                id_job = job["Id"]
                break
        if id_job is None:
            return "Job run do Glue não encontrado para esta execução. Consulte o histórico do Glue pelo nome do job."
    else:
        recurso = f"bifrost-{nome}-extract-incremental-{configuracao['environment']}"
        grupos = [
            f"/aws/lambda/{recurso}",
            f"/aws/lambda/bifrost-{nome}-load-incremental-{configuracao['environment']}",
            f"/aws/lambda/bifrost-{nome}-pipeline-control-{configuracao['environment']}",
        ]
    inicio = ocorrencia["started_at"].replace(tzinfo=timezone.utc)
    fim = ocorrencia.get("finished_at")
    if fim is None:
        fim = datetime.now(timezone.utc)
    else:
        fim = fim.replace(tzinfo=timezone.utc)
    cliente = boto3.Session(region_name=regiao).client("logs")
    mensagens = []
    for grupo in grupos:
        try:
            parametros = dict(
                logGroupName=grupo,
                startTime=int(inicio.timestamp() * 1000),
                endTime=int(fim.timestamp() * 1000) + 60000,
                limit=100,
            )
            if ocorrencia["execution_mode"] == "FULL":
                parametros["logStreamNamePrefix"] = id_job
            resposta = cliente.filter_log_events(**parametros)
        except cliente.exceptions.ResourceNotFoundException:
            continue
        for evento in resposta.get("events", []):
            mensagens.append(f"[{grupo}] {evento['message']}")
    if len(mensagens) == 0:
        return "Nenhum evento encontrado nos grupos CloudWatch deste período."
    return "\n".join(mensagens)


def consultar_regras_incrementais(configuracao: dict) -> list[dict]:
    from bifrost.motor.executores.helper_shared_glue_lambda.common import ler_secret
    from bifrost.motor.executores.helper_shared_glue_lambda.source_engine import FonteDados
    from bifrost.motor.executores.helper_shared_glue_lambda.politica_incremental import carregar_politicas, colunas_temporais

    origem = configuracao["source"]
    fonte = FonteDados(origem, ler_secret(origem["secret_name"], origem["secret_region"]))
    catalogo = fonte.descobrir_tabelas(permitir_vazio=True)
    conexao = abrir_controle(configuracao)
    try:
        politicas = carregar_politicas(conexao, configuracao)
    finally:
        conexao.close()
    regras = []
    for tabela in catalogo:
        politica = politicas.get(tabela["name"], {})
        regras.append({
            "name": tabela["name"], "decision": politica.get("decision", "PENDENTE"),
            "watermark_column": politica.get("watermark_column"),
            "ready": politica.get("initialized_at") is not None,
            "columns": colunas_temporais(tabela), "primary_key": tabela.get("primary_key", []),
            "readable": tabela.get("readable", True),
        })
    return regras


def alterar_regra_incremental(configuracao: dict, tabela: str, decisao: str, coluna: str | None) -> None:
    if decisao not in {"INCREMENTAL", "SOMENTE_FULL"}:
        raise ValueError("Escolha incremental ou somente full.")
    regras = {regra["name"]: regra for regra in consultar_regras_incrementais(configuracao)}
    regra = regras.get(tabela)
    if regra is None:
        raise ValueError("Tabela não encontrada na origem.")
    if decisao == "INCREMENTAL":
        if configuracao.get("execution_mode") != "INCREMENTAL":
            raise ValueError("Publique primeiro o pipeline com o modo incremental habilitado.")
        if regra["readable"] is False or len(regra["primary_key"]) == 0 or coluna not in regra["columns"]:
            raise ValueError("Incremental exige leitura, PK e coluna temporal reconhecida.")
    else:
        coluna = None
    responsavel = boto3.client("sts").get_caller_identity()["Arn"]
    conexao = abrir_controle(configuracao)
    try:
        with conexao.cursor() as cursor:
            cursor.execute(
                "SELECT block_incremental, lease_until > UTC_TIMESTAMP(6) FROM tb_bifrost_controle_pipeline "
                "WHERE pipeline_id = %s AND environment = %s FOR UPDATE",
                (configuracao["pipeline_id"], configuracao["environment"]),
            )
            pipeline = cursor.fetchone()
            if pipeline is None or pipeline[0] == 1 or pipeline[1] == 1:
                raise RuntimeError("Pipeline ocupado; aguarde o ciclo terminar antes de alterar a regra.")
            cursor.execute(
                "SELECT decision, watermark_column FROM tb_bifrost_controle_incremental "
                "WHERE pipeline_id = %s AND environment = %s AND source_schema = %s AND table_name = %s FOR UPDATE",
                (configuracao["pipeline_id"], configuracao["environment"], configuracao["source"]["schema"], tabela),
            )
            anterior = cursor.fetchone()
            if anterior == (decisao, coluna):
                conexao.rollback()
                return
            cursor.execute(
                "INSERT INTO tb_bifrost_controle_incremental "
                "(pipeline_id, environment, source_schema, table_name, decision, watermark_column, changed_by, changed_at) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, UTC_TIMESTAMP(6)) "
                "ON DUPLICATE KEY UPDATE decision = VALUES(decision), watermark_column = VALUES(watermark_column), "
                "changed_by = VALUES(changed_by), changed_at = UTC_TIMESTAMP(6), initialized_at = NULL, full_execution_id = NULL",
                (configuracao["pipeline_id"], configuracao["environment"], configuracao["source"]["schema"],
                 tabela, decisao, coluna, responsavel),
            )
        conexao.commit()
    except Exception:
        conexao.rollback()
        raise
    finally:
        conexao.close()


def alterar_regras_incrementais_em_lote(configuracao: dict, escolhas: list[dict], decisao: str) -> None:
    if decisao not in {"INCREMENTAL", "SOMENTE_FULL", "MISTA"} or len(escolhas) == 0:
        raise ValueError("Selecione tabelas e uma decisão válida.")
    regras = {regra["name"]: regra for regra in consultar_regras_incrementais(configuracao)}
    for escolha in escolhas:
        decisao_tabela = escolha.get("decision", decisao)
        if decisao_tabela not in {"INCREMENTAL", "SOMENTE_FULL"}:
            raise ValueError("Decisão inválida para a tabela.")
        regra = regras.get(escolha["name"])
        if regra is None:
            raise ValueError(f"Tabela não encontrada na origem: {escolha['name']}.")
        if decisao_tabela == "INCREMENTAL":
            if configuracao.get("execution_mode") != "INCREMENTAL":
                raise ValueError("O pipeline não está publicado em modo incremental.")
            if regra["readable"] is False or len(regra["primary_key"]) == 0 or escolha["column"] not in regra["columns"]:
                raise ValueError(f"Tabela sem leitura, chave primária ou coluna temporal válida: {escolha['name']}.")
    responsavel = boto3.client("sts").get_caller_identity()["Arn"]
    conexao = abrir_controle(configuracao)
    try:
        with conexao.cursor() as cursor:
            cursor.execute(
                "SELECT block_incremental, lease_until > UTC_TIMESTAMP(6) FROM tb_bifrost_controle_pipeline "
                "WHERE pipeline_id = %s AND environment = %s FOR UPDATE",
                (configuracao["pipeline_id"], configuracao["environment"]),
            )
            pipeline = cursor.fetchone()
            if pipeline is None or pipeline[0] == 1 or pipeline[1] == 1:
                raise RuntimeError("Pipeline ocupado; aguarde o ciclo terminar antes de alterar as regras.")
            for escolha in escolhas:
                decisao_tabela = escolha.get("decision", decisao)
                coluna = None
                if decisao_tabela == "INCREMENTAL":
                    coluna = escolha["column"]
                identidade = (configuracao["pipeline_id"], configuracao["environment"], configuracao["source"]["schema"], escolha["name"])
                cursor.execute(
                    "SELECT decision, watermark_column FROM tb_bifrost_controle_incremental "
                    "WHERE pipeline_id=%s AND environment=%s AND source_schema=%s AND table_name=%s FOR UPDATE", identidade,
                )
                if cursor.fetchone() == (decisao_tabela, coluna):
                    continue
                cursor.execute(
                    "INSERT INTO tb_bifrost_controle_incremental "
                    "(pipeline_id,environment,source_schema,table_name,decision,watermark_column,changed_by,changed_at) "
                    "VALUES (%s,%s,%s,%s,%s,%s,%s,UTC_TIMESTAMP(6)) ON DUPLICATE KEY UPDATE "
                    "decision=VALUES(decision),watermark_column=VALUES(watermark_column),changed_by=VALUES(changed_by), "
                    "changed_at=UTC_TIMESTAMP(6),initialized_at=NULL,full_execution_id=NULL",
                    (*identidade, decisao_tabela, coluna, responsavel),
                )
        conexao.commit()
    except Exception:
        conexao.rollback()
        raise
    finally:
        conexao.close()
