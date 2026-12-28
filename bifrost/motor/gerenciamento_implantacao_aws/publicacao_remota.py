"""Envio de cadastro revisado e acompanhamento independente do publicador local."""
import hashlib
import json
import re
import time
import uuid

import boto3

from bifrost.ambiente import obrigatorio


def validar_pedido(cadastro, ambiente, full):
    if ambiente not in ("dev", "prod") or cadastro["environment"] != ambiente:
        raise ValueError("Ambiente do cadastro incompatível com o projeto remoto.")
    if full not in ("sim", "nao"):
        raise ValueError("Opção de full inválida.")
    if not re.fullmatch(r"[a-z][a-z0-9_-]{0,99}", cadastro["pipeline_id"]):
        raise ValueError("Identificador de pipeline inválido.")
    if cadastro["aws_region"] not in ("us-east-1", "sa-east-1"):
        raise ValueError("Região de destino inválida.")


def iniciar(cadastro, full):
    ambiente = cadastro["environment"]
    validar_pedido(cadastro, ambiente, full)
    regiao = obrigatorio("BIFROST_CODEBUILD_REGION")
    projeto = obrigatorio("BIFROST_CODEBUILD_PROJECT_" + ambiente.upper())
    bucket = obrigatorio("BIFROST_CODEBUILD_BUCKET")
    conta = obrigatorio("AWS_ACCOUNT_ID")
    sessao = boto3.Session(region_name=regiao)
    if sessao.client("sts").get_caller_identity()["Account"] != conta:
        raise ValueError("Conta AWS diferente da configurada.")
    cliente = sessao.client("codebuild")
    projetos = cliente.batch_get_projects(names=[projeto])["projects"]
    if len(projetos) != 1:
        raise ValueError("Projeto CodeBuild ausente na região configurada.")
    variaveis = {item["name"]: item["value"] for item in projetos[0]["environment"]["environmentVariables"]}
    if variaveis.get("BIFROST_ENV") != ambiente or variaveis.get("BIFROST_BUCKET") != bucket:
        raise ValueError("Ambiente ou bucket do projeto CodeBuild divergente.")
    pedido = uuid.uuid4().hex
    chave = f"bifrost/candidatos/{ambiente}/{pedido}.json"
    corpo = json.dumps({"cadastro": cadastro, "full": full}, ensure_ascii=False).encode()
    resumo = hashlib.sha256(corpo).hexdigest()
    sessao.client("s3").put_object(
        Bucket=bucket, Key=chave, Body=corpo, ExpectedBucketOwner=conta,
        ContentType="application/json", IfNoneMatch="*",
    )
    resposta = cliente.start_build(
        projectName=projeto, idempotencyToken=pedido,
        environmentVariablesOverride=[
            {"name": "BIFROST_REQUEST", "value": pedido, "type": "PLAINTEXT"},
            {"name": "BIFROST_SHA256", "value": resumo, "type": "PLAINTEXT"},
        ],
    )
    return sessao, resposta["build"]["id"]


def acompanhar(sessao, identificador, imprimir):
    cliente = sessao.client("codebuild")
    logs = sessao.client("logs")
    token = None
    anterior = None
    while True:
        build = cliente.batch_get_builds(ids=[identificador])["builds"][0]
        fase = build.get("currentPhase")
        if fase != anterior:
            imprimir(f"CodeBuild — {fase}\n")
            anterior = fase
        dados = build.get("logs", {})
        if dados.get("streamName") and dados.get("groupName"):
            try:
                for _ in range(10):
                    argumentos = dict(logGroupName=dados["groupName"], logStreamName=dados["streamName"], startFromHead=True)
                    if token:
                        argumentos["nextToken"] = token
                    pagina = logs.get_log_events(**argumentos)
                    linhas = "".join(item["message"].rstrip() + "\n" for item in pagina["events"])
                    if linhas:
                        imprimir(linhas)
                    if token == pagina["nextForwardToken"]:
                        break
                    token = pagina["nextForwardToken"]
            except logs.exceptions.ResourceNotFoundException:
                pass
        if build["buildStatus"] != "IN_PROGRESS":
            return build["buildStatus"]
        time.sleep(5)
