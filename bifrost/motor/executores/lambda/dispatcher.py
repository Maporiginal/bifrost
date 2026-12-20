"""Despacha os pipelines Bifrost elegiveis para uma regiao e ambiente."""

import json
import logging
import os
from datetime import datetime, time, timedelta, timezone
from uuid import uuid4

import boto3
import pymysql as pymysql

from bifrost.motor.executores.helper_shared_glue_lambda.alerts import enviar_alerta_erro
from bifrost.motor.executores.helper_shared_glue_lambda.agenda import ciclo_incremental_previsto, horario_agendado
from bifrost.motor.executores.helper_shared_glue_lambda.controle_conexao import ConexaoControle


def lambda_handler(evento: dict, contexto) -> dict:
    try:
        return selecionar_pipelines(evento)
    except Exception:
        enviar_alerta_erro("REGIONAL_DISPATCHER", None, "Falha ao consultar ou despachar pipelines.")
        raise


def abrir_controle():
    nome_secret = os.environ["MYSQL_SECRET_NAME"]
    regiao_secret = os.environ["MYSQL_SECRET_REGION"]
    nome_database = os.environ["MYSQL_DATABASE"]
    resposta = boto3.client("secretsmanager", region_name=regiao_secret).get_secret_value(
        SecretId=nome_secret
    )
    credenciais = json.loads(resposta["SecretString"])
    conexao = ConexaoControle(credenciais, nome_database)
    return conexao.abrir_mysql(autocommit=True, limitar_operacao=True)


def carregar_json_configuracao(valor) -> dict:
    if isinstance(valor, str):
        return json.loads(valor)
    if isinstance(valor, dict):
        return valor
    raise ValueError("Configuracao MySQL do pipeline possui formato invalido.")


def validar_arn_stepfunctions(
    configuracao: dict,
    pipeline_id: str,
    ambiente: str,
    regiao: str,
    conta: str,
) -> str:
    orquestracao = configuracao.get("orchestration")
    if isinstance(orquestracao, dict) is False:
        raise ValueError("Pipeline sem configuracao da Step Functions.")
    arn = orquestracao.get("state_machine_arn")
    slug = pipeline_id.replace("_", "-")
    nome_esperado = f"bifrost-{slug}-flow-{ambiente}"
    arn_esperado = f"arn:aws:states:{regiao}:{conta}:stateMachine:{nome_esperado}"
    if arn != arn_esperado:
        raise ValueError("ARN da Step Functions nao corresponde ao pipeline, conta ou regiao.")
    return arn


def escolher_modo(
    configuracao: dict,
    intervalo: int | None,
    ultimo_incremental: datetime | None,
    ultimo_full: datetime | None,
    agora: datetime,
    ultimo_full_tentado: datetime | None = None,
    horario_ciclo: datetime | None = None,
    ultimo_ciclo_concluido: datetime | None = None,
) -> str | None:
    agenda = configuracao.get("schedule", {})
    full_habilitado = agenda.get("full_enabled") is True
    hoje_utc = agora.date()
    if ultimo_full_tentado is None:
        ultimo_full_tentado = ultimo_full
    if full_habilitado and agora.time() >= time(8, 0):
        if ultimo_full_tentado is None or ultimo_full_tentado.date() < hoje_utc:
            return "FULL"

    incremental_habilitado = agenda.get("incremental_enabled") is True
    if incremental_habilitado is False or intervalo is None:
        return None
    if horario_ciclo is not None:
        if ciclo_incremental_previsto(horario_ciclo, intervalo) is False:
            return None
        if ultimo_ciclo_concluido is not None:
            if horario_ciclo.replace(tzinfo=None) <= ultimo_ciclo_concluido:
                return None
        return "INCREMENTAL"
    if ultimo_incremental is None:
        return "INCREMENTAL"
    ultimo_incremental_utc = ultimo_incremental.replace(tzinfo=timezone.utc)
    if (agora - ultimo_incremental_utc).total_seconds() >= intervalo * 60:
        return "INCREMENTAL"
    return None


def execucao_ativa(cliente_stepfunctions, arn: str) -> bool:
    paginador = cliente_stepfunctions.get_paginator("list_executions")
    paginas = paginador.paginate(stateMachineArn=arn, statusFilter="RUNNING")
    for pagina in paginas:
        if len(pagina.get("executions", [])) > 0:
            return True
    return False


def registrar_falha_despacho(conexao, pipeline_id: str, ambiente: str, erro: Exception) -> None:
    execucao_id = str(uuid4())
    tipo_erro = type(erro).__name__
    with conexao.cursor() as cursor:
        cursor.execute(
            "INSERT INTO tb_bifrost_auditoria_resultado "
            "(execution_id, pipeline_id, environment, execution_mode, status, started_at, finished_at, error_message) "
            "VALUES (%s, %s, %s, 'DISPATCH', 'FAILED', UTC_TIMESTAMP(6), UTC_TIMESTAMP(6), %s)",
            (execucao_id, pipeline_id, ambiente, tipo_erro),
        )
        cursor.execute(
            "SELECT id FROM tb_bifrost_auditoria_resultado WHERE execution_id = %s",
            (execucao_id,),
        )
        id_execucao = cursor.fetchone()[0]
        cursor.execute(
            "INSERT INTO tb_bifrost_auditoria_evento "
            "(execution_id, event_type, message, details, occurred_at) "
            "VALUES (%s, 'DISPATCH_FAILED', %s, %s, UTC_TIMESTAMP(6))",
            (
                id_execucao,
                "Falha ao despachar Step Functions; consulte os logs CloudWatch.",
                json.dumps({"error_type": tipo_erro}),
            ),
        )
    conexao.commit()


def selecionar_pipelines(evento: dict | None = None) -> dict:
    regiao = os.environ["AWS_REGION"]
    ambiente = os.environ["BIFROST_ENVIRONMENT"]
    cliente_stepfunctions = boto3.client("stepfunctions", region_name=regiao)
    conta = boto3.client("sts").get_caller_identity()["Account"]
    conexao = abrir_controle()
    agora = datetime.now(timezone.utc)
    ciclo = None
    if evento is not None and evento.get("scheduled_at") is not None:
        ciclo = horario_agendado(evento["scheduled_at"])
    resultado = {"jobs": [], "skipped": [], "failed": []}
    try:
        with conexao.cursor() as cursor:
            cursor.execute(
                "SELECT pipeline_id, configuration_json, interval_minutes, "
                "last_incremental_at, last_full_at, last_scheduled_incremental_at "
                "FROM tb_bifrost_controle_pipeline "
                "WHERE environment = %s AND status = 'ENABLED'",
                (ambiente,),
            )
            pipelines = cursor.fetchall()
        conexao.close()
        conexao = None

        for pipeline in pipelines:
            pipeline_id, configuracao_json, intervalo, ultimo_incremental, ultimo_full, ultimo_ciclo = pipeline
            try:
                configuracao = carregar_json_configuracao(configuracao_json)
                if configuracao.get("aws_region") != regiao:
                    continue
                arn = validar_arn_stepfunctions(
                    configuracao, pipeline_id, ambiente, regiao, conta,
                )
                conexao = abrir_controle()
                with conexao.cursor() as cursor:
                    cursor.execute(
                        "SELECT MAX(started_at) FROM tb_bifrost_auditoria_resultado "
                        "WHERE pipeline_id = %s AND environment = %s AND execution_mode = 'FULL' "
                        "AND status IN ('SUCCESS', 'PARTIAL_SUCCESS', 'FAILED')",
                        (pipeline_id, ambiente),
                    )
                    ultimo_full_tentado = cursor.fetchone()[0]
                modo = escolher_modo(
                    configuracao, intervalo, ultimo_incremental, ultimo_full, agora,
                    ultimo_full_tentado, ciclo, ultimo_ciclo,
                )
                if modo is None:
                    resultado["skipped"].append({"pipeline_id": pipeline_id, "reason": "not_due"})
                    continue
                if ciclo is not None and modo == "INCREMENTAL" and agora >= ciclo + timedelta(minutes=20):
                    resultado["skipped"].append({"pipeline_id": pipeline_id, "reason": "slot_expired"})
                    continue
                if ciclo is not None and intervalo is not None and configuracao.get("schedule", {}).get("incremental_enabled") is True:
                    if ciclo_incremental_previsto(ciclo, intervalo):
                        with conexao.cursor() as cursor:
                            cursor.execute(
                                "UPDATE tb_bifrost_controle_pipeline SET last_scheduled_incremental_attempt_at = %s "
                                "WHERE pipeline_id = %s AND environment = %s AND status = 'ENABLED' "
                                "AND (last_scheduled_incremental_attempt_at IS NULL OR last_scheduled_incremental_attempt_at < %s)",
                                (ciclo.replace(tzinfo=None), pipeline_id, ambiente, ciclo.replace(tzinfo=None)),
                            )
                            if cursor.rowcount != 1:
                                resultado["skipped"].append({"pipeline_id": pipeline_id, "reason": "slot_already_attempted"})
                                continue
                conexao.close()
                conexao = None
                if execucao_ativa(cliente_stepfunctions, arn):
                    resultado["skipped"].append({"pipeline_id": pipeline_id, "reason": "already_running"})
                    continue
                entrada = {
                    "pipeline_id": pipeline_id,
                    "mode": modo,
                    "source": "regional_dispatcher",
                }
                if ciclo is not None:
                    entrada["scheduled_at"] = ciclo.isoformat()
                resultado["jobs"].append(
                    {"pipeline_id": pipeline_id, "mode": modo, "state_machine_arn": arn, "input": entrada}
                )
            except Exception as erro:
                logging.exception("Falha ao despachar pipeline %s", pipeline_id)
                try:
                    if conexao is None:
                        conexao = abrir_controle()
                    registrar_falha_despacho(conexao, pipeline_id, ambiente, erro)
                except Exception:
                    logging.exception("Falha ao registrar a auditoria do despacho %s", pipeline_id)
                resultado["failed"].append(
                    {"pipeline_id": pipeline_id, "error": type(erro).__name__}
                )
            finally:
                if conexao is not None:
                    conexao.close()
                    conexao = None
    finally:
        if conexao is not None:
            conexao.close()

    if len(resultado["failed"]) > 0:
        logging.error("Um ou mais pipelines nao foram despachados: %s", json.dumps(resultado["failed"]))
    logging.info("Resultado do ciclo regional: %s", json.dumps(resultado))
    return resultado


despachar_pipelines = selecionar_pipelines
