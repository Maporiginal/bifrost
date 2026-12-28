"""Prévia e remoção dos recursos AWS de um pipeline gerenciado pelo Terraform."""
from bifrost.ambiente import DIRETORIO_ESTADO, obrigatorio, validar_conta_aws


import argparse
import json
import os
import subprocess
from pathlib import Path

import boto3
import pymysql
from botocore.exceptions import ClientError

from bifrost.motor.gerenciamento_implantacao_aws.terraform_comando import executar_comando, consultar_comando
from bifrost.motor.caminhos import diretorio_runtime, diretorio_terraform, executavel_terraform, preparar_diretorio_projeto
from bifrost.motor.gerenciamento_implantacao_aws.regional import bucket_da_regiao
from bifrost.motor.gerenciamento_implantacao_aws.implantacoes import chave_estado as chave_estado_pipeline, definir_versao_atual
from bifrost.motor.gerenciamento_implantacao_aws.regional import sincronizar_agenda_regional
from bifrost.motor.gerenciamento_implantacao_aws.iam import nome_conexao_glue, sincronizar_papel_lambda


DIRETORIO_PROJETO = preparar_diretorio_projeto()
DIRETORIO_RUNTIME = diretorio_runtime(DIRETORIO_PROJETO)
TERRAFORM = executavel_terraform(DIRETORIO_PROJETO)
TIPOS_PERMITIDOS = {
    "aws_ecr_repository", "aws_glue_connection", "aws_glue_job", "aws_iam_role",
    "aws_ecr_repository_policy",
    "aws_iam_role_policy", "aws_iam_role_policy_attachment", "aws_lambda_function",
    "aws_s3_object", "aws_sfn_state_machine",
}


def main() -> int:
    argumentos = argparse.ArgumentParser(description="Gerencia recursos AWS do pipeline.")
    argumentos.add_argument("configuracao", type=Path)
    argumentos.add_argument("--executar", action="store_true")
    argumentos.add_argument("--confirmar")
    parametros = argumentos.parse_args()
    configuracao = json.loads(parametros.configuracao.read_text(encoding="utf-8"))
    if parametros.executar and parametros.confirmar != configuracao["pipeline_id"]:
        raise ValueError("Confirme o identificador exato do pipeline para remover.")
    resumo, ambiente, plano = preparar_plano(configuracao)
    print(json.dumps(resumo, ensure_ascii=False, indent=2), flush=True)
    if parametros.executar is False:
        return 0
    marcar_pipeline_desabilitado(configuracao)
    sessao = boto3.Session(region_name=configuracao["aws_region"])
    estado_agenda = sincronizar_agenda_regional(sessao, configuracao)
    print(f"Agenda regional: {estado_agenda}.", flush=True)
    executar_remocao(configuracao, resumo, ambiente, plano)
    definir_versao_atual(sessao, configuracao, None)
    sincronizar_papel_lambda(sessao, ambiente_iam=configuracao["environment"])
    print("Recursos AWS removidos. Datasets BigQuery e históricos MySQL/S3 preservados.", flush=True)
    return 0


def preparar_plano(configuracao: dict, permitir_parcial: bool = False) -> tuple[dict, dict, Path]:
    if configuracao["environment"] not in {"dev", "prod"}:
        raise ValueError("Ambiente inválido para remoção.")
    sessao = boto3.Session(region_name=configuracao["aws_region"])
    conta = sessao.client("sts").get_caller_identity()["Account"]
    validar_conta_aws(conta, "A conta AWS ativa não corresponde à conta permitida para o piloto.")
    pipeline_id = configuracao["pipeline_id"]
    regiao = configuracao["aws_region"]
    bucket = bucket_da_regiao(regiao)
    configuracao["storage"] = {
        "bucket": bucket,
        "config_key": f"bifrost/{configuracao['environment']}/{pipeline_id}/implantacao/configuracao-publicada.json",
    }
    chave_estado = chave_estado_pipeline(configuracao)
    cliente_s3 = sessao.client("s3")
    cliente_s3.head_object(Bucket=bucket, Key=chave_estado)
    regiao_bucket = cliente_s3.get_bucket_location(Bucket=bucket)["LocationConstraint"]
    if regiao_bucket is None:
        regiao_bucket = "us-east-1"
    diretorio_build = DIRETORIO_ESTADO / "build"
    diretorio_build.mkdir(parents=True, exist_ok=True)
    plano = diretorio_build / f"remocao-{pipeline_id}.tfplan"
    ambiente = dict(os.environ)
    ambiente["AWS_REGION"] = regiao
    ambiente["NO_COLOR"] = "1"
    ambiente["TF_IN_AUTOMATION"] = "1"
    ambiente["TF_VAR_pipeline_config_json"] = json.dumps(configuracao)
    ambiente["TF_VAR_runtime_zip_path"] = str(DIRETORIO_RUNTIME / "glue" / "full.py")
    ambiente["TF_VAR_glue_script_path"] = str(DIRETORIO_RUNTIME / "glue" / "glue_entry.py")
    ambiente["TF_VAR_config_key"] = configuracao["storage"]["config_key"]
    ambiente["TF_VAR_subnet_id"] = configuracao["infrastructure"]["subnet_id"]
    ambiente["TF_VAR_security_group_id"] = configuracao["infrastructure"]["security_group_id"]
    ambiente["TF_VAR_glue_network_connection"] = nome_conexao_glue(configuracao)
    ambiente["TF_VAR_glue_bigquery_connection"] = configuracao[
        "infrastructure"
    ]["bigquery_connection"]
    ambiente["TF_VAR_image_uri"] = "placeholder.invalid/bifrost:removal"
    diretorio_infra = diretorio_terraform(DIRETORIO_PROJETO, "pipeline", chave_estado)
    comando = [str(TERRAFORM), "-chdir=" + str(diretorio_infra)]
    executar_comando(comando + [
        "init", "-no-color", "-input=false", "-reconfigure",
        f"-backend-config=bucket={bucket}",
        f"-backend-config=key={chave_estado}",
        f"-backend-config=region={regiao_bucket}",
        "-backend-config=use_lockfile=true",
    ], check=True, env=ambiente, stdout=subprocess.DEVNULL)
    executar_comando(comando + [
        "plan", "-destroy", "-no-color", "-input=false", "-out=" + str(plano),
    ], check=True, env=ambiente, stdout=subprocess.DEVNULL)
    resultado = consultar_comando(
        comando + ["show", "-json", str(plano)], env=ambiente, text=True,
    )
    mudancas = json.loads(resultado).get("resource_changes", [])
    recursos = validar_mudancas_plano(mudancas, configuracao)
    detalhes = []
    for mudanca in mudancas:
        if mudanca["change"]["actions"] != ["delete"]:
            continue
        anterior = mudanca["change"]["before"]
        nome = anterior.get("function_name") or anterior.get("name") or anterior.get("key") or anterior.get("id")
        detalhes.append({"tipo": mudanca["type"], "nome": nome})
    if len(recursos) == 0 and permitir_parcial is False:
        raise ValueError("O estado Terraform não contém recursos para remover.")
    repositorio = f"bifrost-{pipeline_id.replace('_', '-')}-runtime-{configuracao['environment']}"
    try:
        imagens = sessao.client("ecr").list_images(repositoryName=repositorio)["imageIds"]
    except ClientError as erro:
        if permitir_parcial is False or erro.response["Error"]["Code"] != "RepositoryNotFoundException":
            raise
        imagens = []
    resumo = {
        "pipeline_id": pipeline_id,
        "conta_aws": conta,
        "regiao": regiao,
        "recursos_terraform": recursos,
        "detalhes_recursos": detalhes,
        "imagens_ecr": len(imagens),
        "preservados": ["datasets BigQuery", "tabelas MySQL", "dados e histórico S3", "estado Terraform"],
    }
    return resumo, ambiente, plano


def validar_mudancas_plano(mudancas: list, configuracao: dict) -> list[str]:
    recursos = []
    configuracao["pipeline_id"]
    for mudanca in mudancas:
        acoes = mudanca["change"]["actions"]
        if acoes == ["no-op"]:
            continue
        if acoes != ["delete"] or mudanca["type"] not in TIPOS_PERMITIDOS:
            raise ValueError(f"Plano contém operação inesperada: {mudanca['address']} {acoes}.")
        validar_pertencimento_recurso(mudanca["type"], mudanca["change"]["before"], configuracao)
        recursos.append(mudanca["address"])
    return recursos


def validar_pertencimento_recurso(tipo: str, atributos: dict, configuracao: dict) -> None:
    pipeline_id = configuracao["pipeline_id"]
    slug = pipeline_id.replace("_", "-")
    if tipo == "aws_ecr_repository_policy":
        esperado = f"bifrost-{slug}-runtime-{configuracao['environment']}"
        if atributos.get("repository") != esperado:
            raise ValueError("Plano tenta apagar política ECR de outro pipeline.")
        return
    if tipo == "aws_s3_object":
        prefixo = f"bifrost/{configuracao['environment']}/{pipeline_id}/"
        if atributos.get("bucket") != configuracao["infrastructure"]["artifacts_bucket"]:
            raise ValueError("Plano tenta apagar objeto de outro bucket S3.")
        if str(atributos.get("key", "")).startswith(prefixo) is False:
            raise ValueError("Plano tenta apagar objeto fora dos artefatos do pipeline.")
        return
    if tipo in {"aws_iam_role_policy", "aws_iam_role_policy_attachment"}:
        nome = atributos.get("role") or ""
    else:
        nome = atributos.get("function_name") or atributos.get("name") or atributos.get("role") or ""
    if tipo in {"aws_iam_role", "aws_iam_role_policy", "aws_iam_role_policy_attachment"}:
        if nome in {obrigatorio("TF_VAR_glue_role"), obrigatorio("TF_VAR_lambda_role"), obrigatorio("TF_VAR_step_role"), obrigatorio("TF_VAR_scheduler_role")}:
            raise ValueError("Plano tenta apagar um papel IAM compartilhado.")
    if str(nome).startswith(f"bifrost-{slug}-") is False:
        raise ValueError(f"Plano contém recurso fora do pipeline: {tipo} {nome}.")
    if str(nome).endswith(f"-{configuracao['environment']}") is False:
        raise ValueError(f"Plano contém recurso de outro ambiente: {tipo} {nome}.")


def executar_remocao(configuracao: dict, resumo: dict, ambiente: dict, plano: Path, permitir_parcial: bool = False, validar_proprietario=None) -> None:
    sessao = boto3.Session(region_name=configuracao["aws_region"])
    fluxo = sessao.client("stepfunctions")
    arn_fluxo = f"arn:aws:states:{configuracao['aws_region']}:{resumo['conta_aws']}:stateMachine:bifrost-{configuracao['pipeline_id'].replace('_', '-')}-flow-{configuracao['environment']}"
    execucoes_ativas = []
    try:
        for pagina in fluxo.get_paginator("list_executions").paginate(
            stateMachineArn=arn_fluxo, statusFilter="RUNNING",
        ):
            execucoes_ativas.extend(pagina.get("executions", []))
    except ClientError as erro:
        if permitir_parcial is False or erro.response["Error"]["Code"] != "StateMachineDoesNotExist":
            raise
    if len(execucoes_ativas) > 0:
        raise RuntimeError("Há execução Step Functions ativa. O pipeline ficou DISABLED no MySQL; aguarde e tente novamente.")
    glue = sessao.client("glue")
    nome_glue = f"bifrost-{configuracao['pipeline_id'].replace('_', '-')}-full-{configuracao['environment']}"
    try:
        jobs = glue.get_job_runs(JobName=nome_glue, MaxResults=20)["JobRuns"]
    except ClientError as erro:
        if permitir_parcial is False or erro.response["Error"]["Code"] != "EntityNotFoundException":
            raise
        jobs = []
    if any(job["JobRunState"] in {"STARTING", "RUNNING", "STOPPING", "WAITING"} for job in jobs):
        raise RuntimeError("Há Glue full ativo. O pipeline ficou DISABLED no MySQL; aguarde e tente novamente.")
    ecr = sessao.client("ecr")
    repositorio = f"bifrost-{configuracao['pipeline_id'].replace('_', '-')}-runtime-{configuracao['environment']}"
    paginador = ecr.get_paginator("list_images")
    imagens = []
    try:
        for pagina in paginador.paginate(repositoryName=repositorio, PaginationConfig={"PageSize": 100}):
            for imagem in pagina["imageIds"]:
                if "imageTag" in imagem:
                    imagens.append({"imageTag": imagem["imageTag"]})
                else:
                    imagens.append({"imageDigest": imagem["imageDigest"]})
    except ClientError as erro:
        if permitir_parcial is False or erro.response["Error"]["Code"] != "RepositoryNotFoundException":
            raise
    for inicio in range(0, len(imagens), 100):
        if validar_proprietario is not None:
            validar_proprietario()
        resposta = ecr.batch_delete_image(repositoryName=repositorio, imageIds=imagens[inicio:inicio + 100])
        if len(resposta["failures"]) > 0:
            raise RuntimeError("Falha ao remover imagens do ECR; Terraform não foi executado.")
    diretorio_infra = diretorio_terraform(
        DIRETORIO_PROJETO, "pipeline", chave_estado_pipeline(configuracao),
    )
    comando = [str(TERRAFORM), "-chdir=" + str(diretorio_infra)]
    if validar_proprietario is not None:
        validar_proprietario()
    executar_comando(comando + ["apply", "-no-color", "-input=false", str(plano)], check=True, env=ambiente)


def marcar_pipeline_desabilitado(configuracao: dict) -> None:
    controle = configuracao["control"]
    sessao = boto3.Session(region_name=controle["mysql_secret_region"])
    resposta = sessao.client("secretsmanager").get_secret_value(SecretId=controle["mysql_secret"])
    credenciais = json.loads(resposta["SecretString"])
    usuario = credenciais.get("username")
    if usuario is None:
        usuario = credenciais["user"]
    conexao = pymysql.connect(
        host=credenciais["host"], port=int(credenciais.get("port", 3306)),
        user=usuario, password=credenciais["password"],
        database=controle["mysql_database"], connect_timeout=10,
    )
    try:
        with conexao.cursor() as cursor:
            cursor.execute(
                "UPDATE tb_bifrost_controle_pipeline SET status = 'DISABLED', "
                "updated_at = UTC_TIMESTAMP(6) WHERE pipeline_id = %s AND environment = %s",
                (configuracao["pipeline_id"], configuracao["environment"]),
            )
        conexao.commit()
    finally:
        conexao.close()


if __name__ == "__main__":
    raise SystemExit(main())
