"""Inventário AWS e versões publicadas de cada pipeline Bifrost."""
from bifrost.ambiente import obrigatorio, validar_conta_aws


import hashlib
import json
import uuid
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError

from bifrost.motor.gerenciamento_implantacao_aws.iam import nome_conexao_glue
from bifrost.motor.gerenciamento_implantacao_aws.regional import bucket_da_regiao


BUCKET_ESTADO = obrigatorio("STATE_BUCKET")


def conferir_conta(configuracao: dict):
    if configuracao["environment"] not in {"dev", "prod"}:
        raise ValueError("Ambiente inválido para gestão de implantação.")
    sessao = boto3.Session(region_name=configuracao["aws_region"])
    conta = sessao.client("sts").get_caller_identity()["Account"]
    validar_conta_aws(conta, "A conta AWS ativa não corresponde à conta permitida para o piloto.")
    return sessao


def garantir_arn_stepfunctions(configuracao: dict, conta: str) -> None:
    pipeline_id = configuracao["pipeline_id"]
    ambiente = configuracao["environment"]
    regiao = configuracao["aws_region"]
    slug = pipeline_id.replace("_", "-")
    nome = f"bifrost-{slug}-flow-{ambiente}"
    arn = f"arn:aws:states:{regiao}:{conta}:stateMachine:{nome}"
    orquestracao = configuracao.get("orchestration")
    if isinstance(orquestracao, dict) is False:
        orquestracao = {}
    orquestracao["state_machine_arn"] = arn
    configuracao["orchestration"] = orquestracao


def chave_estado(configuracao: dict) -> str:
    pipeline_id = configuracao["pipeline_id"]
    ambiente = configuracao["environment"]
    return f"bifrost/{ambiente}/{pipeline_id}/infraestrutura/terraform.tfstate"


def prefixo_versoes(configuracao: dict) -> str:
    return f"bifrost/{configuracao['environment']}/{configuracao['pipeline_id']}/implantacao/versoes/"


def ler_json_s3(cliente_s3, chave: str, bucket: str = BUCKET_ESTADO) -> dict | None:
    try:
        resposta = cliente_s3.get_object(Bucket=bucket, Key=chave)
    except ClientError as erro:
        if erro.response["Error"]["Code"] in {"NoSuchKey", "404", "NotFound"}:
            return None
        raise
    return json.loads(resposta["Body"].read())


def versao_atual(sessao, configuracao: dict) -> dict | None:
    cliente_s3 = sessao.client("s3")
    bucket = bucket_da_regiao(configuracao["aws_region"])
    ponteiro = ler_json_s3(
        cliente_s3,
        f"bifrost/{configuracao['environment']}/{configuracao['pipeline_id']}/implantacao/versao-atual.json",
        bucket,
    )
    if ponteiro is None:
        chave_antiga = (
            f"bifrost/{configuracao['environment']}/{configuracao['pipeline_id']}/"
            "_control/releases/current.json"
        )
        if ler_json_s3(cliente_s3, chave_antiga, bucket) is not None:
            raise RuntimeError("Migre a publicação anterior do S3 antes de publicar ou reverter este pipeline.")
        return None
    versao = ler_json_s3(cliente_s3, prefixo_versoes(configuracao) + ponteiro["release_id"] + "/manifest.json", bucket)
    if versao is None:
        raise RuntimeError("Registro da publicação atual ausente no S3.")
    return versao


def guardar_versao(
    sessao,
    configuracao: dict,
    imagem: str,
    script: bytes,
    pacote: bytes,
    pipeline_status: str = "ENABLED",
    controle: dict | None = None,
) -> dict:
    cliente_s3 = sessao.client("s3")
    bucket = bucket_da_regiao(configuracao["aws_region"])
    anterior = versao_atual(sessao, configuracao)
    marcador_adocao = ler_json_s3(
        cliente_s3,
        f"bifrost/{configuracao['environment']}/{configuracao['pipeline_id']}/implantacao/estado-adotado.json",
        bucket,
    )
    adotado_sem_historico = (
        anterior is None
        and marcador_adocao is not None
        and marcador_adocao.get("status") == "COMPLETE"
    )
    identificador = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    prefixo = prefixo_versoes(configuracao) + identificador + "/"
    inventario = consultar_inventario(sessao, configuracao)
    if len(inventario) == 0:
        raise RuntimeError("Publicação sem recursos AWS encontrados no estado Terraform.")
    if any(recurso["status"] == "Ausente" for recurso in inventario):
        raise RuntimeError("Publicação com recurso AWS ausente; histórico não registrado.")
    digest = imagem.rsplit("@", 1)[-1]
    if digest.startswith("sha256:") is False:
        raise ValueError("A imagem publicada precisa estar fixada pelo digest ECR.")
    manifesto = {
        "release_id": identificador,
        "previous_release_id": None,
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "account": sessao.client("sts").get_caller_identity()["Account"],
        "region": configuracao["aws_region"],
        "configuration": configuracao,
        "pipeline_status": pipeline_status,
        "adopted_without_history": adotado_sem_historico,
        "control_snapshot": controle,
        "image_uri": imagem,
        "glue_script_sha256": hashlib.sha256(script).hexdigest(),
        "runtime_zip_sha256": hashlib.sha256(pacote).hexdigest(),
        "resources": inventario,
    }
    if anterior is not None:
        manifesto["previous_release_id"] = anterior["release_id"]
    for nome, conteudo in (("glue_entry.py", script), ("runtime.zip", pacote)):
        cliente_s3.put_object(Bucket=bucket, Key=prefixo + nome, Body=conteudo)
    cliente_s3.put_object(
        Bucket=bucket, Key=prefixo + "manifest.json",
        Body=json.dumps(manifesto, ensure_ascii=False).encode("utf-8"), ContentType="application/json",
    )
    definir_versao_atual(sessao, configuracao, identificador)
    return manifesto


def retrato_controle(conexao, configuracao: dict) -> dict:
    pipeline_id = configuracao["pipeline_id"]
    ambiente = configuracao["environment"]
    with conexao.cursor() as cursor:
        cursor.execute(
            "SELECT last_incremental_at, last_full_at FROM tb_bifrost_controle_pipeline "
            "WHERE pipeline_id = %s AND environment = %s",
            (pipeline_id, ambiente),
        )
        registro = cursor.fetchone()
        if registro is None:
            raise RuntimeError("Pipeline ausente do MySQL ao registrar a publicação.")
        cursor.execute(
            "SELECT source_schema, table_name, published_until, execution_id "
            "FROM tb_bifrost_controle_tabela_estado WHERE pipeline_id = %s AND environment = %s AND published_until IS NOT NULL "
            "ORDER BY source_schema, table_name",
            (pipeline_id, ambiente),
        )
        registros_watermark = cursor.fetchall()
        cursor.execute(
            "SELECT source_schema, table_name, decision, watermark_column, changed_by, "
            "changed_at, initialized_at, full_execution_id FROM tb_bifrost_controle_incremental "
            "WHERE pipeline_id = %s AND environment = %s ORDER BY source_schema, table_name",
            (pipeline_id, ambiente),
        )
        campos = ("source_schema", "table_name", "decision", "watermark_column", "changed_by", "changed_at", "initialized_at", "full_execution_id")
        decisoes = []
        for linha in cursor.fetchall():
            decisao = dict(zip(campos, linha))
            for campo in ("changed_at", "initialized_at"):
                if decisao[campo] is not None:
                    decisao[campo] = decisao[campo].isoformat()
            decisoes.append(decisao)
    watermarks = []
    for schema, tabela, publicado_ate, execucao_id in registros_watermark:
        watermarks.append({
            "source_schema": schema,
            "table_name": tabela,
            "published_until": publicado_ate.isoformat(),
            "execution_id": execucao_id,
        })
    ultimo_incremental = None
    if registro[0] is not None:
        ultimo_incremental = registro[0].isoformat()
    ultimo_full = None
    if registro[1] is not None:
        ultimo_full = registro[1].isoformat()
    return {
        "version": 1,
        "last_incremental_at": ultimo_incremental,
        "last_full_at": ultimo_full,
        "watermarks": watermarks,
        "incremental_decisions": decisoes,
    }


def definir_versao_atual(sessao, configuracao: dict, identificador: str | None) -> None:
    cliente_s3 = sessao.client("s3")
    bucket = bucket_da_regiao(configuracao["aws_region"])
    chave = f"bifrost/{configuracao['environment']}/{configuracao['pipeline_id']}/implantacao/versao-atual.json"
    if identificador is None:
        cliente_s3.delete_object(Bucket=bucket, Key=chave)
        return
    cliente_s3.put_object(
        Bucket=bucket, Key=chave,
        Body=json.dumps({"release_id": identificador}).encode("utf-8"),
        ContentType="application/json",
    )


def consultar_inventario(sessao, configuracao: dict) -> list[dict]:
    conta_ativa = sessao.client("sts").get_caller_identity()["Account"]
    validar_conta_aws(conta_ativa, "A conta AWS ativa não corresponde à conta permitida para o inventário.")
    estado = ler_json_s3(
        sessao.client("s3"), chave_estado(configuracao),
        bucket_da_regiao(configuracao["aws_region"]),
    )
    recursos = []
    if estado is not None:
        recursos_estado = estado.get("resources", [])
    else:
        recursos_estado = []
    for recurso in recursos_estado:
        if recurso.get("mode") != "managed":
            continue
        for instancia in recurso.get("instances", []):
            atributos = instancia.get("attributes", {})
            tipo = recurso["type"]
            identificador = str(atributos.get("id") or atributos.get("arn") or "")
            nome = atributos.get("function_name") or atributos.get("name") or atributos.get("key") or identificador
            status = conferir_recurso(sessao, tipo, atributos)
            recursos.append({
                "type": tipo, "name": str(nome), "id": identificador,
                "region": configuracao["aws_region"], "status": status,
                "ownership": "Pipeline",
            })
    nome_rede = nome_conexao_glue(configuracao)
    nome_lambda_regional = f"bifrost-regional-dispatch-{configuracao['environment']}-{configuracao['aws_region']}"
    nome_agenda_regional = f"bifrost-regional-cycle-{configuracao['environment']}"
    nome_fluxo_regional = f"bifrost-regional-flow-{configuracao['environment']}-{configuracao['aws_region']}"
    nome_ecr_regional = f"bifrost-regional-runtime-{configuracao['environment']}"
    sufixo_iam = ""
    if configuracao["environment"] == "dev":
        sufixo_iam = "-dev"
    for tipo, nome, regiao in (
        ("aws_lambda_function", nome_lambda_regional, configuracao["aws_region"]),
        ("aws_scheduler_schedule", nome_agenda_regional, configuracao["aws_region"]),
        ("aws_sfn_state_machine", nome_fluxo_regional, configuracao["aws_region"]),
        ("aws_ecr_repository", nome_ecr_regional, configuracao["aws_region"]),
        ("aws_glue_connection", nome_rede, configuracao["aws_region"]),
        ("aws_iam_role", obrigatorio("TF_VAR_glue_role"), "Global"),
        ("aws_iam_role", obrigatorio("TF_VAR_lambda_role") + sufixo_iam, "Global"),
        ("aws_iam_role", obrigatorio("TF_VAR_step_role") + sufixo_iam, "Global"),
        ("aws_iam_role", obrigatorio("TF_VAR_scheduler_role") + sufixo_iam, "Global"),
    ):
        if any(recurso["type"] == tipo and recurso["name"] == nome for recurso in recursos):
            continue
        atributos = {"name": nome}
        identificador = nome
        if tipo == "aws_lambda_function":
            atributos["function_name"] = nome
        if tipo == "aws_sfn_state_machine":
            identificador = (
                f"arn:aws:states:{configuracao['aws_region']}:{conta_ativa}:stateMachine:{nome}"
            )
            atributos["id"] = identificador
        status = conferir_recurso(sessao, tipo, atributos)
        recursos.append({
            "type": tipo, "name": nome, "id": identificador, "region": regiao,
            "status": status, "ownership": "Reutilizado",
        })
    return sorted(recursos, key=lambda recurso: (recurso["type"], recurso["name"]))


def conferir_recurso(sessao, tipo: str, atributos: dict) -> str:
    try:
        if tipo == "aws_lambda_function":
            dados = sessao.client("lambda").get_function_configuration(FunctionName=atributos["function_name"])
            return dados["State"]
        if tipo == "aws_glue_job":
            sessao.client("glue").get_job(JobName=atributos["name"])
            return "Disponível"
        if tipo == "aws_glue_connection":
            sessao.client("glue").get_connection(Name=atributos["name"])
            return "Disponível"
        if tipo == "aws_sfn_state_machine":
            dados = sessao.client("stepfunctions").describe_state_machine(stateMachineArn=atributos["id"])
            return dados["status"]
        if tipo == "aws_scheduler_schedule":
            dados = sessao.client("scheduler").get_schedule(Name=atributos["name"])
            return dados["State"]
        if tipo == "aws_ecr_repository":
            sessao.client("ecr").describe_repositories(repositoryNames=[atributos["name"]])
            return "Disponível"
        if tipo == "aws_iam_role":
            sessao.client("iam").get_role(RoleName=atributos["name"])
            return "Disponível"
        if tipo == "aws_s3_object":
            sessao.client("s3").head_object(Bucket=atributos["bucket"], Key=atributos["key"])
            return "Disponível"
        if tipo == "aws_iam_role_policy":
            sessao.client("iam").get_role_policy(RoleName=atributos["role"], PolicyName=atributos["name"])
            return "Disponível"
        if tipo == "aws_iam_role_policy_attachment":
            paginas = sessao.client("iam").get_paginator("list_attached_role_policies")
            for pagina in paginas.paginate(RoleName=atributos["role"]):
                if any(politica["PolicyArn"] == atributos["policy_arn"] for politica in pagina["AttachedPolicies"]):
                    return "Disponível"
            return "Ausente"
    except ClientError as erro:
        codigo = erro.response["Error"]["Code"]
        if codigo in {"ResourceNotFoundException", "EntityNotFoundException", "NoSuchEntity", "RepositoryNotFoundException", "404", "NotFound"}:
            return "Ausente"
        raise
    return "Registrado no Terraform"
