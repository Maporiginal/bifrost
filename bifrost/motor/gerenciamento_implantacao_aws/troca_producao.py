"""Pausa e restaura gatilhos aprovados durante a troca de uma integração."""
from bifrost.ambiente import validar_conta_aws


import json
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from botocore.exceptions import ClientError


def pausar_gatilhos(sessao, gatilhos: list[dict], diario: Path) -> dict:
    """Registra a intenção antes de pausar cada gatilho individual aprovado."""
    if diario.exists():
        raise RuntimeError("Já existe um diário de troca; recupere a operação anterior.")
    registro = {"status": "PAUSING", "triggers": []}
    for gatilho in gatilhos:
        if gatilho.get("shared") is not False:
            raise ValueError("Gatilho compartilhado ou sem classificação exige revisão.")
        if gatilho.get("type") not in {"scheduler", "eventbridge_rule", "glue_trigger"}:
            raise ValueError("Tipo de gatilho não suportado.")
        if gatilho.get("state") not in {"ENABLED", "DISABLED", "ACTIVATED", "DEACTIVATED", "CREATED"}:
            raise ValueError("Estado do gatilho não permite uma troca segura.")
    salvar_diario(diario, registro)
    try:
        for gatilho in gatilhos:
            estado_atual = consultar_gatilho(sessao, gatilho)
            if estado_atual["state"] != gatilho["state"] or sorted(estado_atual["targets"]) != sorted(gatilho["targets"]):
                raise RuntimeError("Gatilho alterado após a prévia; revise a troca.")
            entrada = {"trigger": gatilho, "phase": "INTENT"}
            registro["triggers"].append(entrada)
            salvar_diario(diario, registro)
            if gatilho["state"] in {"ENABLED", "ACTIVATED"}:
                alterar_estado(sessao, gatilho, False)
            entrada["phase"] = "PAUSED"
            salvar_diario(diario, registro)
    except Exception:
        # A pausa antecede o início do full; a restauração usa o diário gravado.
        restaurar_gatilhos(sessao, diario, True)
        raise
    registro["status"] = "PAUSED"
    salvar_diario(diario, registro)
    return registro


def restaurar_gatilhos(sessao, diario: Path, sem_escritas_ativas: bool) -> dict:
    """Restaura apenas gatilhos anteriormente ativos após confirmação da ausência de escritas."""
    if sem_escritas_ativas is not True:
        raise RuntimeError("A restauração exige confirmação de que não há escrita Bifrost ativa.")
    registro = json.loads(diario.read_text(encoding="utf-8"))
    for entrada in reversed(registro["triggers"]):
        gatilho = entrada["trigger"]
        if gatilho["state"] not in {"ENABLED", "ACTIVATED"}:
            continue
        estado_atual = consultar_gatilho(sessao, gatilho)
        if sorted(estado_atual["targets"]) != sorted(gatilho["targets"]):
            raise RuntimeError("Destino de gatilho mudou; restauração exige revisão manual.")
        if estado_atual["state"] in {"DISABLED", "DEACTIVATED"}:
            alterar_estado(sessao, gatilho, True)
        elif estado_atual["state"] not in {"ENABLED", "ACTIVATED"}:
            raise RuntimeError("Estado de gatilho desconhecido; restauração exige revisão manual.")
        entrada["phase"] = "RESTORED"
        salvar_diario(diario, registro)
    registro["status"] = "RESTORED"
    salvar_diario(diario, registro)
    return registro


def conferir_escritas_bifrost(sessao, configuracao: dict) -> None:
    """Bloqueia reativação se o fluxo, Glue ou Lambda recente ainda puder escrever."""
    regiao = configuracao["aws_region"]
    ambiente = configuracao["environment"]
    slug = configuracao["pipeline_id"].replace("_", "-")
    conta = sessao.client("sts").get_caller_identity()["Account"]
    validar_conta_aws(conta, "A conta AWS ativa não corresponde à conta permitida para a troca.")
    fluxo = f"arn:aws:states:{regiao}:{conta}:stateMachine:bifrost-{slug}-flow-{ambiente}"
    stepfunctions = sessao.client("stepfunctions", region_name=regiao)
    ultima_execucao = None
    try:
        for pagina in stepfunctions.get_paginator("list_executions").paginate(stateMachineArn=fluxo, statusFilter="RUNNING"):
            if pagina.get("executions"):
                raise RuntimeError("A Step Functions Bifrost ainda está em execução.")
        execucoes = stepfunctions.list_executions(stateMachineArn=fluxo, maxResults=1).get("executions", [])
        if len(execucoes) > 0:
            ultima_execucao = execucoes[0].get("stopDate")
            if ultima_execucao is None:
                raise RuntimeError("Não foi possível confirmar o término da execução Bifrost.")
    except ClientError as erro:
        if erro.response.get("Error", {}).get("Code") not in {"StateMachineDoesNotExist", "ResourceNotFoundException"}:
            raise
    glue = sessao.client("glue", region_name=regiao)
    try:
        for pagina in glue.get_paginator("get_job_runs").paginate(JobName=f"bifrost-{slug}-full-{ambiente}"):
            if any(job.get("JobRunState") in {"STARTING", "RUNNING", "STOPPING", "WAITING"} for job in pagina.get("JobRuns", [])):
                raise RuntimeError("O Glue full Bifrost ainda está em execução.")
    except ClientError as erro:
        if erro.response.get("Error", {}).get("Code") != "EntityNotFoundException":
            raise
    if ultima_execucao is not None:
        lambda_aws = sessao.client("lambda", region_name=regiao)
        tempo_maximo = 0
        for componente in ("extract-incremental", "load-incremental"):
            try:
                funcao = lambda_aws.get_function_configuration(FunctionName=f"bifrost-{slug}-{componente}-{ambiente}")
            except ClientError as erro:
                if erro.response.get("Error", {}).get("Code") != "ResourceNotFoundException":
                    raise
                continue
            tempo_maximo = max(tempo_maximo, int(funcao.get("Timeout", 0)))
        if ultima_execucao.tzinfo is None:
            ultima_execucao = ultima_execucao.replace(tzinfo=timezone.utc)
        if datetime.now(timezone.utc) < ultima_execucao + timedelta(seconds=tempo_maximo):
            raise RuntimeError("Aguarde o tempo máximo das Lambdas Bifrost antes de reativar os gatilhos antigos.")


def aguardar_glues_antigos(sessao, recursos: list[dict], prazo_segundos: int = 7200) -> None:
    inicio = time.monotonic()
    while True:
        ativos = []
        for recurso in recursos:
            if recurso["type"] != "glue":
                continue
            glue = sessao.client("glue", region_name=recurso["region"])
            for pagina in glue.get_paginator("get_job_runs").paginate(JobName=recurso["name"]):
                for job in pagina.get("JobRuns", []):
                    if job.get("JobRunState") in {"STARTING", "RUNNING", "STOPPING", "WAITING"}:
                        ativos.append(recurso["name"])
        if len(ativos) == 0:
            return
        if time.monotonic() - inicio >= prazo_segundos:
            raise TimeoutError("Glue antigo ainda em execução: " + ", ".join(sorted(set(ativos))))
        time.sleep(20)


def salvar_diario(caminho: Path, registro: dict) -> None:
    caminho.parent.mkdir(parents=True, exist_ok=True)
    temporario = caminho.with_name(caminho.name + ".tmp")
    registro["updated_at"] = datetime.now(timezone.utc).isoformat()
    with temporario.open("w", encoding="utf-8") as arquivo:
        json.dump(registro, arquivo, ensure_ascii=False, indent=2)
        arquivo.flush()
        os.fsync(arquivo.fileno())
    os.replace(temporario, caminho)


def consultar_gatilho(sessao, gatilho: dict) -> dict:
    regiao = gatilho["region"]
    if gatilho["type"] == "scheduler":
        resposta = sessao.client("scheduler", region_name=regiao).get_schedule(Name=gatilho["name"], GroupName=gatilho["group"])
        alvo = resposta["Target"]
        destino = alvo["Arn"]
        if destino == "arn:aws:scheduler:::aws-sdk:glue:startJobRun":
            destino = json.loads(alvo.get("Input") or "{}").get("JobName")
        return {"state": resposta["State"], "targets": [destino]}
    if gatilho["type"] == "eventbridge_rule":
        cliente = sessao.client("events", region_name=regiao)
        parametros = {"Name": gatilho["name"], "EventBusName": gatilho["bus"]}
        resposta = cliente.describe_rule(**parametros)
        alvos = []
        for pagina in cliente.get_paginator("list_targets_by_rule").paginate(Rule=gatilho["name"], EventBusName=gatilho["bus"]):
            alvos.extend(alvo["Arn"] for alvo in pagina.get("Targets", []))
        return {"state": resposta["State"], "targets": alvos}
    resposta = sessao.client("glue", region_name=regiao).get_trigger(Name=gatilho["name"])["Trigger"]
    return {"state": resposta["State"], "targets": [acao["JobName"] for acao in resposta.get("Actions", [])]}


def alterar_estado(sessao, gatilho: dict, habilitar: bool) -> None:
    regiao = gatilho["region"]
    if gatilho["type"] == "scheduler":
        cliente = sessao.client("scheduler", region_name=regiao)
        agenda = cliente.get_schedule(Name=gatilho["name"], GroupName=gatilho["group"])
        campos = {"ActionAfterCompletion", "Description", "EndDate", "FlexibleTimeWindow", "GroupName", "KmsKeyArn", "Name", "ScheduleExpression", "ScheduleExpressionTimezone", "StartDate", "Target"}
        parametros = {chave: valor for chave, valor in agenda.items() if chave in campos}
        parametros["State"] = "DISABLED"
        if habilitar:
            parametros["State"] = "ENABLED"
        cliente.update_schedule(**parametros)
        return
    if gatilho["type"] == "eventbridge_rule":
        cliente = sessao.client("events", region_name=regiao)
        parametros = {"Name": gatilho["name"], "EventBusName": gatilho["bus"]}
        if habilitar:
            cliente.enable_rule(**parametros)
        else:
            cliente.disable_rule(**parametros)
        return
    cliente = sessao.client("glue", region_name=regiao)
    if habilitar:
        cliente.start_trigger(Name=gatilho["name"])
    else:
        cliente.stop_trigger(Name=gatilho["name"])
