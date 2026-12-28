"""Seleciona pipelines elegíveis e controla a execução incremental."""

import json
import logging
import os
import uuid
from datetime import datetime, timedelta, timezone

import boto3
from botocore.exceptions import ClientError

from bifrost.motor.executores.helper_shared_glue_lambda.alerts import enviar_alerta_erro
from bifrost.motor.executores.helper_shared_glue_lambda.agenda import horario_agendado
from bifrost.motor.executores.helper_shared_glue_lambda.common import abrir_controle, carregar_configuracao, prefixo_execucao, ler_secret, registrar_tabela_execucao
from bifrost.motor.executores.helper_shared_glue_lambda.source_engine import FonteDados
from bifrost.motor.executores.helper_shared_glue_lambda.politica_incremental import preparar_catalogo, selecao_evento


def lambda_handler(evento: dict, contexto) -> dict:
    try:
        return processar_evento(evento, contexto)
    except Exception:
        enviar_alerta_erro(
            "LAMBDA_CONTROL", None,
            f"Ação: {evento.get('action', 'plan')}; "
            f"pipeline: {evento.get('pipeline_id', 'não informado')}",
        )
        raise


def processar_evento(evento: dict, contexto) -> dict:
    if evento.get("action") == "notify_full_failure":
        notificar_falha_full(evento["execution"], evento["state"], evento.get("status"))
        return {"notified": True}
    configuracao_local = carregar_configuracao()
    conexao = abrir_controle(configuracao_local, limitar_operacao=True)
    try:
        acao = evento.get("action", "plan")
        if acao == "reserve_full":
            pipeline_id = evento["pipeline_id"]
            ambiente = configuracao_local["environment"]
            pedido = str(uuid.uuid4())
            reserva_previa = consultar_reserva_full(conexao, pipeline_id, ambiente)
            pedido_antigo = None
            if reserva_previa is not None and reserva_previa[0] is not None:
                if reserva_previa[1] is None:
                    raise RuntimeError("Reserva full sem prazo; revisão manual necessária.")
                if reserva_previa[1] <= datetime.now(timezone.utc).replace(tzinfo=None):
                    conexao.close()
                    conexao = None
                    conferir_reserva_abandonada(configuracao_local, evento)
                    conexao = abrir_controle(configuracao_local, limitar_operacao=True)
                    pedido_antigo = reserva_previa[0]
            conexao.begin()
            with conexao.cursor() as cursor:
                cursor.execute(
                    "SELECT full_request_id, full_request_lease_until FROM tb_bifrost_controle_pipeline WHERE pipeline_id = %s "
                    "AND environment = %s FOR UPDATE", (pipeline_id, ambiente),
                )
                registro = cursor.fetchone()
                if registro is None:
                    conexao.rollback()
                    raise RuntimeError("Pipeline ausente do controle MySQL.")
                if registro[0] is not None:
                    if pedido_antigo != registro[0] or registro[1] > datetime.now(timezone.utc).replace(tzinfo=None):
                        conexao.rollback()
                        return {"reserved": False, "reason": "full_already_requested"}
                    cursor.execute(
                        "UPDATE tb_bifrost_auditoria_resultado SET status = 'FAILED', "
                        "finished_at = UTC_TIMESTAMP(6), error_message = 'Reserva full vencida e recuperada' "
                        "WHERE execution_id = %s AND status = 'RUNNING'",
                        (pedido_antigo,),
                    )
                    cursor.execute(
                        "UPDATE tb_bifrost_controle_pipeline SET block_incremental = TRUE, full_request_id = %s, "
                        "full_request_lease_until = DATE_ADD(UTC_TIMESTAMP(6), INTERVAL 6 HOUR), "
                        "lease_until = UTC_TIMESTAMP(6), lock_updated_at = UTC_TIMESTAMP(6) "
                        "WHERE pipeline_id = %s AND environment = %s",
                        (pedido, pipeline_id, ambiente),
                    )
                else:
                    cursor.execute(
                        "UPDATE tb_bifrost_controle_pipeline SET block_incremental = TRUE, full_request_id = %s, "
                        "full_request_lease_until = DATE_ADD(UTC_TIMESTAMP(6), INTERVAL 6 HOUR), "
                        "lock_updated_at = UTC_TIMESTAMP(6) WHERE pipeline_id = %s AND environment = %s",
                        (pedido, pipeline_id, ambiente),
                    )
                cursor.execute(
                    "INSERT INTO tb_bifrost_auditoria_resultado (execution_id, pipeline_id, environment, "
                    "execution_mode, status, started_at) VALUES "
                    "(%s, %s, %s, 'FULL', 'RUNNING', UTC_TIMESTAMP(6))",
                    (pedido, pipeline_id, ambiente),
                )
            conexao.commit()
            return {"reserved": True, "pipeline_id": pipeline_id, "environment": ambiente,
                    "full_request_id": pedido, "glue_job": f"bifrost-{pipeline_id.replace('_', '-')}-full-{ambiente}"}

        if acao == "acquire_full":
            return adquirir_reserva_full(conexao, evento)
        if acao == "finish_full":
            return finalizar_reserva_full(conexao, evento)
        if acao == "finish":
            pipeline_id = evento["pipeline_id"]
            ambiente = evento["environment"]
            proprietario = evento["owner_execution_id"]
            falhas, sucesso = interpretar_resultados_incrementais(evento)
            falha_estrutural = evento.get("failure")
            registrar_finalizacao_incremental(conexao, evento, pipeline_id, ambiente, proprietario, falhas, sucesso)
            conexao.commit()
            conexao.close()
            conexao = None
            return concluir_notificacoes_incrementais(configuracao_local, evento, pipeline_id, ambiente, proprietario, falhas, sucesso, falha_estrutural)

        agora = datetime.now(timezone.utc)
        ciclo = None
        if evento.get("source") == "regional_dispatcher" and evento.get("scheduled_at") is not None:
            ciclo = horario_agendado(evento["scheduled_at"])
        pipelines = []
        with conexao.cursor() as cursor:
            cursor.execute(
                "SELECT pipeline_id, environment, configuration_json, status, interval_minutes, "
                "last_incremental_at, last_full_at FROM tb_bifrost_controle_pipeline "
                "WHERE environment = %s AND status IN ('PENDING', 'ENABLED')",
                (configuracao_local["environment"],),
            )
            registros = cursor.fetchall()
        for registro in registros:
            pipeline_id, ambiente, configuracao_json, status, intervalo, ultimo_incremental, ultimo_full = registro
            if pipeline_id != configuracao_local["pipeline_id"]:
                continue
            if evento.get("source") == "regional_dispatcher" and status != "ENABLED":
                continue
            if isinstance(configuracao_json, str):
                configuracao = json.loads(configuracao_json)
            else:
                configuracao = configuracao_json
            pipeline_solicitado = evento.get("pipeline_id")
            if pipeline_solicitado is not None and pipeline_solicitado != pipeline_id:
                continue
            if pipeline_solicitado is None and status != "ENABLED":
                continue
            modo_solicitado = evento.get("mode")
            if modo_solicitado == "FULL":
                modo = "FULL"
            elif modo_solicitado == "INCREMENTAL":
                modo = "INCREMENTAL"
            elif agora.hour == 8 and agora.minute < 20 and (ultimo_full is None or ultimo_full.date() < agora.date()):
                modo = "FULL"
            elif intervalo is not None and (ultimo_incremental is None or agora.replace(tzinfo=None) - ultimo_incremental >= timedelta(minutes=intervalo)):
                modo = "INCREMENTAL"
            else:
                continue
            if modo == "INCREMENTAL" and ultimo_full is None:
                raise RuntimeError(
                    f"Pipeline {pipeline_id} precisa de um full validado antes do incremental."
                )
            if modo == "FULL":
                pipelines.append(
                    {
                        "pipeline_id": pipeline_id,
                        "environment": ambiente,
                        "mode": "FULL",
                        "glue_job": f"bifrost-{pipeline_id.replace('_', '-')}-full-{ambiente}",
                        "config_bucket": configuracao["storage"]["bucket"],
                        "config_key": configuracao["storage"]["config_key"],
                    }
                )
                continue
            sem_leitura = []
            aguardando_full = []
            tabelas_solicitadas = evento.get("tables")
            origem = configuracao["source"]
            catalogo = None
            conexao.close()
            conexao = None
            if "secret_name" in origem and "secret_region" in origem:
                fonte = FonteDados(origem, ler_secret(origem["secret_name"], origem["secret_region"]))
                catalogo = fonte.descobrir_tabelas(permitir_vazio=True)
                catalogo = fonte.complementar_tabelas_ocultas(catalogo, configuracao["tables"])
            pendentes = []
            invalidas = []
            proprietario = str(uuid.uuid4())
            conexao = abrir_controle(configuracao_local, limitar_operacao=True)
            with conexao.cursor() as cursor:
                cursor.execute(
                    "SELECT owner_execution_id, lease_until, block_incremental, last_scheduled_incremental_at FROM tb_bifrost_controle_pipeline "
                    "WHERE pipeline_id = %s AND environment = %s FOR UPDATE",
                    (pipeline_id, ambiente),
                )
                lock = cursor.fetchone()
                if lock is None:
                    conexao.rollback()
                    raise RuntimeError("Pipeline ausente do controle MySQL.")
                if ciclo is not None and lock[3] is not None and ciclo.replace(tzinfo=None) <= lock[3]:
                    conexao.rollback()
                    continue
                if lock[2] is True or lock[2] == 1:
                    conexao.rollback()
                    registrar_incremental_ignorado(conexao, configuracao, "full_requested")
                    continue
                elif lock[1] <= agora.replace(tzinfo=None):
                    cursor.execute(
                        "UPDATE tb_bifrost_controle_pipeline SET lock_mode = 'INCREMENTAL', "
                        "owner_execution_id = %s, lease_until = DATE_ADD(UTC_TIMESTAMP(6), INTERVAL 2 HOUR), "
                        "lock_updated_at = UTC_TIMESTAMP(6) WHERE pipeline_id = %s AND environment = %s",
                        (proprietario, pipeline_id, ambiente),
                    )
                else:
                    conexao.rollback()
                    continue
                if catalogo is not None:
                    configuracao["tables"], pendentes = preparar_catalogo(conexao, configuracao, catalogo)
                    cursor.execute(
                        "SELECT table_name, published_until FROM tb_bifrost_controle_tabela_estado "
                        "WHERE pipeline_id = %s AND environment = %s AND source_schema = %s FOR UPDATE",
                        (pipeline_id, ambiente, origem["schema"]),
                    )
                    watermarks = {linha[0]: linha[1] for linha in cursor.fetchall()}
                    for tabela in configuracao["tables"]:
                        if tabela.get("decision") != "INCREMENTAL":
                            continue
                        if tabelas_solicitadas is not None and tabela["name"] not in tabelas_solicitadas:
                            continue
                        if tabela.get("readable") is False:
                            sem_leitura.append(tabela["name"])
                        elif len(tabela.get("primary_key", [])) == 0:
                            continue
                        elif tabela["incremental_status"] != "ELIGIBLE":
                            invalidas.append({"table": tabela["name"], "reason": tabela["incremental_reason"]})
                        elif tabela["incremental_ready"] is False or watermarks.get(tabela["name"]) is None:
                            aguardando_full.append(tabela["name"])
                cursor.execute(
                    "INSERT INTO tb_bifrost_auditoria_resultado "
                    "(execution_id, pipeline_id, environment, execution_mode, status, started_at) "
                    "VALUES (%s, %s, %s, 'INCREMENTAL', 'RUNNING', UTC_TIMESTAMP(6))",
                    (proprietario, pipeline_id, ambiente),
                )
                id_pai = cursor.lastrowid
            conexao.commit()
            conexao.close()
            conexao = None
            if len(invalidas) > 0:
                enviar_aviso_configuracao(configuracao, proprietario, [], invalidas)
            conexao = abrir_controle(configuracao_local, limitar_operacao=True)
            for pendente in pendentes:
                registrar_tabela_execucao(
                    conexao, id_pai, configuracao, pendente["table"], "PENDING_DECISION",
                    erro="Tabela candidata ao incremental aguarda decisão na interface.",
                )
            for invalida in invalidas:
                registrar_tabela_execucao(
                    conexao, id_pai, configuracao, invalida["table"], "INVALID_WATERMARK",
                    erro=invalida["reason"],
                )
            for nome in sem_leitura:
                registrar_tabela_execucao(conexao, id_pai, configuracao, nome, "SKIPPED_PERMISSION", erro="Sem permissão de leitura na origem.")
            for nome in aguardando_full:
                registrar_tabela_execucao(conexao, id_pai, configuracao, nome, "WAITING_FULL", erro="Aguardando full validado após a escolha incremental e inicialização do watermark.")
            conexao.close()
            conexao = None
            ciclo_serializado = None
            if ciclo is not None:
                ciclo_serializado = ciclo.isoformat()
            tabelas = []
            for tabela in configuracao["tables"]:
                if tabela["incremental_status"] != "ELIGIBLE":
                    continue
                if tabela["name"] in sem_leitura or tabela["name"] in aguardando_full:
                    continue
                if tabelas_solicitadas is not None and tabela["name"] not in tabelas_solicitadas:
                    continue
                tabelas.append(
                    {
                        "table": tabela["name"],
                        "window_end": agora.isoformat(),
                        "run_started_at": agora.isoformat(),
                        "execution_id": str(uuid.uuid4()),
                        "table_config": selecao_evento(tabela),
                    }
                )
            pipelines.append(
                {
                    "pipeline_id": pipeline_id,
                    "environment": ambiente,
                    "mode": "INCREMENTAL",
                    "owner_execution_id": proprietario,
                    "run_started_at": agora.isoformat(),
                    "scheduled_at": ciclo_serializado,
                    "skipped_permissions": sem_leitura,
                    "waiting_full": aguardando_full,
                    "tables": tabelas,
                }
            )
        return {"pipelines": pipelines}
    finally:
        if conexao is not None:
            conexao.close()




def consultar_reserva_full(conexao, pipeline_id: str, ambiente: str):
    with conexao.cursor() as cursor:
        cursor.execute(
            "SELECT full_request_id, full_request_lease_until FROM tb_bifrost_controle_pipeline "
            "WHERE pipeline_id = %s AND environment = %s",
            (pipeline_id, ambiente),
        )
        return cursor.fetchone()


def adquirir_reserva_full(conexao, evento: dict) -> dict:
    pipeline_id = evento["pipeline_id"]
    ambiente = evento["environment"]
    pedido = evento["full_request_id"]
    conexao.begin()
    with conexao.cursor() as cursor:
        cursor.execute(
            "SELECT owner_execution_id, lease_until, full_request_id, "
            "full_request_lease_until FROM tb_bifrost_controle_pipeline WHERE pipeline_id = %s "
            "AND environment = %s FOR UPDATE", (pipeline_id, ambiente),
        )
        registro = cursor.fetchone()
        if registro is None or registro[2] != pedido:
            conexao.rollback()
            raise RuntimeError("Reserva full inexistente ou pertencente a outra execução.")
        if registro[3] <= datetime.now(timezone.utc).replace(tzinfo=None):
            conexao.rollback()
            raise RuntimeError("Reserva full expirou; confira Step Functions e Glue antes de recuperar.")
        if registro[1] > datetime.now(timezone.utc).replace(tzinfo=None):
            prazo_espera = datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(minutes=210)
            if registro[3] <= prazo_espera and registro[0] != pedido:
                conexao.rollback()
                raise TimeoutError("Incremental não terminou em 30 minutos; full cancelado.")
        if registro[1] > datetime.now(timezone.utc).replace(tzinfo=None) and registro[0] != pedido:
            conexao.rollback()
            return {"ready": False, **evento}
        cursor.execute(
            "UPDATE tb_bifrost_controle_pipeline SET lock_mode = 'FULL', owner_execution_id = %s, "
            "lease_until = full_request_lease_until, lock_updated_at = UTC_TIMESTAMP(6) "
            "WHERE pipeline_id = %s AND environment = %s",
            (pedido, pipeline_id, ambiente),
        )
    conexao.commit()
    return {"ready": True, **evento}



def finalizar_reserva_full(conexao, evento: dict) -> dict:
    with conexao.cursor() as cursor:
        cursor.execute(
            "SELECT status, id FROM tb_bifrost_auditoria_resultado WHERE execution_id = %s "
            "AND pipeline_id = %s AND environment = %s",
            (evento["full_request_id"], evento["pipeline_id"], evento["environment"]),
        )
        registro_full = cursor.fetchone()
        if registro_full is None:
            status_full = "FAILED"
        else:
            status_full = registro_full[0]
        if status_full == "RUNNING":
            status_full = "FAILED"
            cursor.execute(
                "UPDATE tb_bifrost_auditoria_resultado SET status = 'FAILED', "
                "finished_at = UTC_TIMESTAMP(6), error_message = 'Full interrompido antes do Glue' "
                "WHERE execution_id = %s",
                (evento["full_request_id"],),
            )
        falhas = []
        pendentes = []
        if registro_full is not None and status_full != "SUCCESS":
            cursor.execute(
                "SELECT table_name, error_message FROM tb_bifrost_auditoria_resultado "
                "WHERE parent_execution_id = %s AND status = 'FAILED' ORDER BY table_name LIMIT 30",
                (registro_full[1],),
            )
            falhas = [{"table": tabela, "cause": str(causa or "")[:500]} for tabela, causa in cursor.fetchall()]
            cursor.execute(
                "SELECT details FROM tb_bifrost_auditoria_evento "
                "WHERE execution_id = %s AND event_type = 'FULL_PENDING_DECISIONS' ORDER BY id DESC LIMIT 1",
                (registro_full[1],),
            )
            registro_pendencias = cursor.fetchone()
            if registro_pendencias and registro_pendencias[0]:
                pendentes = json.loads(registro_pendencias[0])

        cursor.execute(
            "UPDATE tb_bifrost_controle_pipeline SET block_incremental = FALSE, full_request_id = NULL, "
            "full_request_lease_until = NULL, lease_until = UTC_TIMESTAMP(6), "
            "lock_updated_at = UTC_TIMESTAMP(6) WHERE pipeline_id = %s AND environment = %s "
            "AND full_request_id = %s",
            (evento["pipeline_id"], evento["environment"], evento["full_request_id"]),
        )
        if cursor.rowcount != 1:
            conexao.rollback()
            raise RuntimeError("Reserva full não foi liberada; conferir proprietário do lock.")
    conexao.commit()
    resultado = {"released": True, "status": status_full}
    if falhas:
        resultado["failures"] = falhas
    if pendentes:
        resultado["pending_decisions"] = pendentes
    return resultado



def concluir_notificacoes_incrementais(configuracao_local: dict, evento: dict, pipeline_id: str, ambiente: str, proprietario: str, falhas: list, sucesso: bool, falha_estrutural) -> dict:
    if sucesso:
        status_incremental = "SUCCESS"
    else:
        status_incremental = "FAILED"
    if len(falhas) > 0:
        enviar_resumo_falhas_incrementais(pipeline_id, ambiente, proprietario, falhas)
    elif falha_estrutural:
        enviar_resumo_falhas_incrementais(pipeline_id, ambiente, proprietario, [
            {"table": "não identificada", "stage": "ORQUESTRAÇÃO", "error": falha_estrutural}
        ])
    inicio_ciclo = evento.get("run_started_at")
    tabelas_sem_leitura = evento.get("skipped_permissions", [])
    aguardando_full = evento.get("waiting_full", [])
    if len(tabelas_sem_leitura) > 0:
        enviar_aviso_permissoes(configuracao_local, proprietario, tabelas_sem_leitura)
    if len(aguardando_full) > 0:
        logging.warning("Tabelas aguardando full inicial: %s", ", ".join(aguardando_full))
    if inicio_ciclo is not None:
        resumo = {
            "execution_id": proprietario,
            "pipeline_id": pipeline_id,
            "mode": "INCREMENTAL",
            "run_started_at": inicio_ciclo,
            "status": status_incremental,
            "tables": evento.get("results", []),
            "updated_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        try:
            prefixo = prefixo_execucao(configuracao_local, "incremental", inicio_ciclo)
            boto3.client("s3").put_object(
                Bucket=configuracao_local["storage"]["bucket"],
                Key=prefixo + "resumo-execucao.json",
                Body=json.dumps(resumo, ensure_ascii=False).encode("utf-8"),
                ContentType="application/json",
            )
        except Exception:
            logging.exception("Não foi possível gravar o resumo incremental no S3.")
    return {"released": True, "status": status_incremental, "skipped_permissions": tabelas_sem_leitura, "waiting_full": aguardando_full}


def interpretar_resultados_incrementais(evento: dict) -> tuple[list, bool]:
    resultados = evento.get("results", [])
    falhas = [resultado for resultado in resultados if resultado.get("status") == "FAILED"]
    sucesso = evento.get("succeeded") is True and len(falhas) == 0
    return falhas, sucesso


def registrar_finalizacao_incremental(conexao, evento: dict, pipeline_id: str, ambiente: str, proprietario: str, falhas: list, sucesso: bool) -> None:
    with conexao.cursor() as cursor:
        cursor.execute(
            "UPDATE tb_bifrost_controle_pipeline SET lease_until = UTC_TIMESTAMP(6), "
            "lock_updated_at = UTC_TIMESTAMP(6) WHERE pipeline_id = %s "
            "AND environment = %s AND owner_execution_id = %s",
            (pipeline_id, ambiente, proprietario),
        )
        if cursor.rowcount != 1:
            conexao.rollback()
            raise RuntimeError("Lock incremental não pertence a esta execução.")
        if sucesso:
            cursor.execute(
                "UPDATE tb_bifrost_controle_pipeline SET last_incremental_at = UTC_TIMESTAMP(6), "
                "updated_at = UTC_TIMESTAMP(6) WHERE pipeline_id = %s AND environment = %s",
                (pipeline_id, ambiente),
            )
            if evento.get("scheduled_at") is not None:
                ciclo = horario_agendado(evento["scheduled_at"]).replace(tzinfo=None)
                cursor.execute(
                    "UPDATE tb_bifrost_controle_pipeline SET last_scheduled_incremental_at = %s "
                    "WHERE pipeline_id = %s AND environment = %s "
                    "AND (last_scheduled_incremental_at IS NULL OR last_scheduled_incremental_at < %s)",
                    (ciclo, pipeline_id, ambiente, ciclo),
                )
        status_auditoria = "FAILED"
        if sucesso:
            status_auditoria = "SUCCESS"
        cursor.execute(
            "UPDATE tb_bifrost_auditoria_resultado SET status = %s, "
            "finished_at = UTC_TIMESTAMP(6) WHERE execution_id = %s "
            "AND pipeline_id = %s AND environment = %s AND record_type = 'EXECUTION'",
            (status_auditoria, proprietario, pipeline_id, ambiente),
        )
        for falha in falhas:
            erro = falha.get("error", {})
            mensagem = f"{falha.get('stage', 'UNKNOWN')}: {erro.get('Error', 'Unknown')}"
            cursor.execute(
                "UPDATE tb_bifrost_auditoria_resultado SET status = 'FAILED', "
                "finished_at = UTC_TIMESTAMP(6), error_message = %s "
                "WHERE execution_id = %s AND pipeline_id = %s AND environment = %s AND record_type = 'EXECUTION'",
                (mensagem, falha.get("execution_id"), pipeline_id, ambiente),
            )
            cursor.execute(
                "UPDATE tb_bifrost_auditoria_resultado tabela "
                "JOIN tb_bifrost_auditoria_resultado execucao ON execucao.id = tabela.parent_execution_id "
                "SET tabela.status = 'FAILED', tabela.finished_at = UTC_TIMESTAMP(6), tabela.error_message = %s "
                "WHERE execucao.execution_id = %s AND execucao.pipeline_id = %s "
                "AND execucao.environment = %s AND tabela.table_name = %s",
                (mensagem, falha.get("execution_id"), pipeline_id, ambiente, falha.get("table")),
            )


def detalhe_falha(erro: dict) -> str:
    causa = erro.get("Cause", "")
    if isinstance(causa, str):
        try:
            corpo = json.loads(causa)
        except ValueError:
            corpo = None
        if isinstance(corpo, dict):
            causa = corpo.get("errorMessage", erro.get("Error", ""))
    return str(causa).split("\n", 1)[0][:500]


def notificar_falha_full(execucao: str, estado: dict, status: str | None) -> None:
    job = estado.get("glue_status", {}).get("JobRun", {})
    auditoria = estado.get("full_finish", {}).get("Payload", {})
    estado_glue = job.get("JobRunState")
    if status is None:
        if estado_glue is not None and estado_glue != "SUCCEEDED":
            status = estado_glue
        else:
            status = auditoria.get("status", "FAILED")
    causa = job.get("ErrorMessage") or detalhe_falha(estado.get("error", {}))
    if status == "TIMEOUT" and not causa:
        causa = "Glue atingiu o limite de execução."
    mensagem = (
        f"Pipeline: {estado.get('pipeline_id')}\nAmbiente: {estado.get('environment')}"
        f"\nExecução: {execucao}\nResultado: {status}"
        f"\nGlue: {job.get('Id') or estado.get('glue_result', {}).get('JobRunId') or 'não iniciado'}"
        f"\nTimeout (min): {job.get('Timeout', 'não informado')}\nCausa: {causa or 'consulte a auditoria e o CloudWatch'}"
    )
    for falha in auditoria.get("failures", []):
        mensagem += f"\n- {falha['table']}: {falha['cause']}"
    pendentes = auditoria.get("pending_decisions", [])
    if pendentes:
        mensagem += "\nTabelas aguardando decisão incremental:"
        for tabela in pendentes:
            mensagem += f"\n- {tabela['table']} ({', '.join(tabela['columns'])})"
    logging.error("%s", mensagem[:20000])
    topico = os.environ.get("SNS_ARN", "")
    if topico:
        try:
            boto3.client("sns", region_name=topico.split(":")[3]).publish(
                TopicArn=topico, Subject=f"[BIFROST][{estado.get('environment')}][ERRO] FULL",
                Message=mensagem[:20000],
            )
        except Exception:
            logging.exception("Falha ao publicar resumo de erro full no SNS.")


def enviar_resumo_falhas_incrementais(pipeline_id: str, ambiente: str, proprietario: str, falhas: list[dict]) -> None:
    topico = os.environ.get("SNS_ARN", "")
    linhas = [f"Pipeline: {pipeline_id}", f"Ambiente: {ambiente}",
              f"Execução: {proprietario}", "Resultado: FAILED", "Tabelas com falha:"]
    for falha in falhas:
        erro = falha.get("error", {})
        causa = detalhe_falha(erro)
        linhas.append(f"- {falha.get('table', 'desconhecida')}: {falha.get('stage', 'UNKNOWN')} — {erro.get('Error', 'Unknown')} — {causa} — execução: {falha.get('execution_id', 'desconhecida')}")
    linhas.append("Detalhes técnicos: histórico da Step Functions e CloudWatch Logs.")
    if falhas:
        logging.error("%s", "\n".join(linhas)[:20000])
    if topico == "":
        logging.info("Alertas SNS desativados; resumo de falhas mantido na auditoria.")
        return
    try:
        boto3.client("sns", region_name=topico.split(":")[3]).publish(
            TopicArn=topico, Subject=f"[BIFROST][{ambiente}][ERRO] INCREMENTAL",
            Message="\n".join(linhas),
        )
    except Exception:
        logging.exception("Falha ao publicar resumo de erros incrementais no SNS")


def enviar_aviso_permissoes(configuracao: dict, execucao_id: str, tabelas: list[str]) -> None:
    topico = os.environ.get("SNS_ARN", "")
    if topico == "":
        logging.info("Alertas SNS desativados; aviso de tabelas sem leitura não enviado.")
        return
    linhas = [
        f"Pipeline: {configuracao['pipeline_id']}",
        f"Ambiente: {configuracao['environment']}",
        f"Execução: {execucao_id}",
        "Tipo: INCREMENTAL",
        "Resultado: tabelas ignoradas por falta de permissão de leitura.",
        "\nTabelas não integradas:",
    ]
    for tabela in tabelas:
        linhas.append(f"- {tabela}")
    linhas.append("Ação: solicitar permissão de leitura na origem para essas tabelas.")
    try:
        boto3.client("sns", region_name=topico.split(":")[3]).publish(
            TopicArn=topico, Subject=f"[BIFROST][{configuracao['environment']}][WARNING] INCREMENTAL"[:100],
            Message="\n".join(linhas),
        )
    except Exception:
        logging.exception("Falha ao publicar aviso SNS de tabelas sem leitura.")


def enviar_aviso_configuracao(configuracao: dict, execucao_id: str,
                              pendentes: list[dict], invalidas: list[dict]) -> None:
    topico = os.environ.get("SNS_ARN", "")
    if topico == "":
        logging.info("Alertas SNS desativados; aviso de configuração pendente não enviado.")
        return
    linhas = [
        f"Pipeline: {configuracao['pipeline_id']}", f"Ambiente: {configuracao['environment']}",
        f"Execução: {execucao_id}", "Tipo: INCREMENTAL", "Resultado: aviso de configuração.",
    ]
    if len(pendentes) > 0:
        linhas.append("\nTabelas com chave primária e data, sem decisão incremental:")
        for tabela in pendentes:
            linhas.append(f"- {tabela['table']} (colunas: {', '.join(tabela['columns'])})")
        linhas.append("Ação: em Ocorrências > Regras incrementais, selecionar incremental ou aprovar somente full.")
    if len(invalidas) > 0:
        linhas.append("\nTabelas incrementais com configuração inválida; watermark preservado:")
        for tabela in invalidas:
            linhas.append(f"- {tabela['table']}: {tabela['reason']}")
    try:
        boto3.client("sns", region_name=topico.split(":")[3]).publish(
            TopicArn=topico, Subject=f"[BIFROST][{configuracao['environment']}][WARNING] INCREMENTAL"[:100],
            Message="\n".join(linhas),
        )
    except Exception:
        logging.exception("Falha ao publicar aviso SNS de configuração incremental.")


def registrar_incremental_ignorado(conexao, configuracao: dict, motivo: str) -> None:
    with conexao.cursor() as cursor:
        cursor.execute(
            "INSERT INTO tb_bifrost_auditoria_resultado (execution_id, pipeline_id, environment, "
            "execution_mode, status, started_at, finished_at, error_message) "
            "VALUES (%s, %s, %s, 'INCREMENTAL', 'SKIPPED', UTC_TIMESTAMP(6), UTC_TIMESTAMP(6), %s)",
            (str(uuid.uuid4()), configuracao["pipeline_id"], configuracao["environment"], motivo),
        )
    conexao.commit()


def conferir_reserva_abandonada(configuracao: dict, evento: dict) -> None:
    regiao = boto3.session.Session().region_name
    if regiao is None:
        raise RuntimeError("Região AWS indisponível para verificar a reserva full expirada.")
    pipeline_id = configuracao["pipeline_id"]
    ambiente = configuracao["environment"]
    conta = boto3.client("sts").get_caller_identity()["Account"]
    nome_fluxo = f"bifrost-{pipeline_id.replace('_', '-')}-flow-{ambiente}"
    arn_fluxo = f"arn:aws:states:{regiao}:{conta}:stateMachine:{nome_fluxo}"
    arn_atual = evento.get("state_machine_execution_arn")
    cliente_stepfunctions = boto3.client("stepfunctions", region_name=regiao)
    paginas = cliente_stepfunctions.get_paginator("list_executions").paginate(
        stateMachineArn=arn_fluxo, statusFilter="RUNNING",
    )
    for pagina in paginas:
        for execucao in pagina.get("executions", []):
            if execucao["executionArn"] != arn_atual:
                raise RuntimeError("Reserva full vencida, mas há Step Functions ativa; recuperação bloqueada.")
    nome_glue = f"bifrost-{pipeline_id.replace('_', '-')}-full-{ambiente}"
    cliente_glue = boto3.client("glue", region_name=regiao)
    try:
        paginas_glue = cliente_glue.get_paginator("get_job_runs").paginate(JobName=nome_glue)
        for pagina in paginas_glue:
            for execucao_glue in pagina.get("JobRuns", []):
                if execucao_glue["JobRunState"] in {"STARTING", "RUNNING", "STOPPING", "WAITING"}:
                    raise RuntimeError("Reserva full vencida, mas há Glue ativo; recuperação bloqueada.")
    except ClientError as erro:
        if erro.response["Error"]["Code"] != "EntityNotFoundException":
            raise
