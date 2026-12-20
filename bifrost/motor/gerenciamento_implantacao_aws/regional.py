"""Escolha única do bucket de dados e estado por região física declarada."""
from bifrost.ambiente import DIRETORIO_ESTADO, obrigatorio


import json
import os
import subprocess

import pymysql
from botocore.exceptions import ClientError

from bifrost.motor.caminhos import diretorio_terraform, executavel_terraform, preparar_diretorio_projeto

BUCKETS_POR_REGIAO = {
    "us-east-1": obrigatorio("DATA_BUCKET_US_EAST_1"),
    "sa-east-1": obrigatorio("DATA_BUCKET_SA_EAST_1"),
}


def bucket_da_regiao(regiao: str) -> str:
    bucket = BUCKETS_POR_REGIAO.get(regiao)
    if bucket is None:
        raise ValueError(f"Região {regiao} sem bucket de dados cadastrado no framework.")
    return bucket


def validar_bucket_regional(sessao, regiao: str) -> str:
    bucket = bucket_da_regiao(regiao)
    cliente_s3 = sessao.client("s3", region_name=regiao)
    cliente_s3.head_bucket(Bucket=bucket)
    resposta = cliente_s3.get_bucket_location(Bucket=bucket)
    regiao_bucket = resposta["LocationConstraint"]
    if regiao_bucket is None:
        regiao_bucket = "us-east-1"
    if regiao_bucket != regiao:
        raise RuntimeError(f"Bucket {bucket} está em {regiao_bucket}; esperado {regiao}.")
    return bucket




# Stack Terraform regional

DIRETORIO_PROJETO = preparar_diretorio_projeto()
TERRAFORM = executavel_terraform(DIRETORIO_PROJETO)


def preparar_stack_regional(sessao, configuracao: dict) -> tuple[dict, list[str], str]:
    ambiente = criar_ambiente_terraform(configuracao)
    diretorio_infra = diretorio_terraform(
        DIRETORIO_PROJETO, "regional", chave_estado_regional(configuracao),
    )
    comando = [str(TERRAFORM), "-chdir=" + str(diretorio_infra)]
    validar_stack_regional_existente(sessao, configuracao)
    recuperar_estado_regional(sessao, configuracao, ambiente, comando)
    subprocess.run(
        comando + [
            "apply", "-no-color", "-auto-approve", "-input=false",
            "-target=aws_ecr_repository.runtime",
        ],
        check=True,
        env=ambiente,
    )
    url_repositorio = subprocess.check_output(
        comando + ["output", "-raw", "ecr_repository_url"], env=ambiente, text=True,
    ).strip()
    return ambiente, comando, url_repositorio


def validar_stack_regional_existente(sessao, configuracao: dict) -> None:
    validar_estado_regional(sessao, configuracao)
    validar_configuracao_despachante_existente(sessao, configuracao)
    estado_agenda_atual(sessao, configuracao)


def recuperar_estado_regional(
    sessao, configuracao: dict, ambiente: dict | None = None,
    comando: list[str] | None = None,
) -> None:
    if ambiente is None:
        ambiente = criar_ambiente_terraform(configuracao)
    if comando is None:
        diretorio_infra = diretorio_terraform(
            DIRETORIO_PROJETO, "regional", chave_estado_regional(configuracao),
        )
        comando = [str(TERRAFORM), "-chdir=" + str(diretorio_infra)]
    ausentes_do_estado = validar_estado_regional(sessao, configuracao)
    inicializar_estado(sessao, configuracao, ambiente, comando)
    if len(ausentes_do_estado) == 0:
        return
    recursos_existentes = inventariar_recursos_regionais(sessao, configuracao, ausentes_do_estado)
    if len(recursos_existentes) == 0:
        return
    if "aws_lambda_function.dispatcher" in recursos_existentes:
        funcao = sessao.client("lambda", region_name=configuracao["aws_region"]).get_function(
            FunctionName=recursos_existentes["aws_lambda_function.dispatcher"],
        )
        ambiente["TF_VAR_image_uri"] = funcao["Code"]["ImageUri"]
    for endereco, identificador in recursos_existentes.items():
        subprocess.run(
            comando + ["import", "-no-color", "-input=false", endereco, identificador],
            check=True, env=ambiente,
        )
    diretorio_plano = DIRETORIO_ESTADO / "build"
    diretorio_plano.mkdir(parents=True, exist_ok=True)
    arquivo_plano = diretorio_plano / (
        f"recuperacao-regional-{configuracao['environment']}-{configuracao['aws_region']}.tfplan"
    )
    subprocess.run(
        comando + ["plan", "-no-color", "-input=false", "-refresh=true", "-out=" + str(arquivo_plano)],
        check=True, env=ambiente,
    )
    plano = json.loads(subprocess.check_output(
        comando + ["show", "-json", str(arquivo_plano)], env=ambiente, text=True,
    ))
    for alteracao in plano.get("resource_changes", []):
        endereco = alteracao["address"]
        acoes = alteracao["change"]["actions"]
        if "delete" in acoes:
            raise RuntimeError(f"Recuperação regional bloqueada: {endereco} seria removido ou substituído.")
        if "create" in acoes and endereco in recursos_existentes:
            raise RuntimeError(f"Recuperação regional bloqueada: {endereco} seria criado novamente.")


def validar_configuracao_despachante_existente(sessao, configuracao: dict) -> None:
    nome = nome_despachante(configuracao["environment"], configuracao["aws_region"])
    lambda_client = sessao.client("lambda", region_name=configuracao["aws_region"])
    try:
        funcao = lambda_client.get_function_configuration(FunctionName=nome)
    except ClientError as erro:
        if erro.response["Error"]["Code"] in {"ResourceNotFoundException", "404"}:
            return
        raise

    rede = configuracao["infrastructure"]
    vpc = funcao.get("VpcConfig", {})
    subnets = set(vpc.get("SubnetIds", []))
    grupos = set(vpc.get("SecurityGroupIds", []))
    if subnets != {rede["subnet_id"]} or grupos != {rede["security_group_id"]}:
        raise RuntimeError(
            "A Lambda despachante regional já usa outra subnet ou security group. "
            "Mantenha a rede compartilhada da região para não interromper os pipelines existentes."
        )

    variaveis = funcao.get("Environment", {}).get("Variables", {})
    controle = configuracao["control"]
    esperadas = {
        "MYSQL_SECRET_NAME": controle["mysql_secret"],
        "MYSQL_SECRET_REGION": controle["mysql_secret_region"],
        "MYSQL_DATABASE": controle["mysql_database"],
        "BIFROST_ENVIRONMENT": configuracao["environment"],
    }
    for chave, valor in esperadas.items():
        if variaveis.get(chave) != valor:
            raise RuntimeError(
                "A Lambda despachante regional já está ligada a outro controle MySQL. "
                "Todos os pipelines da região devem usar o mesmo catálogo central."
            )


def aplicar_stack_regional(
    configuracao: dict,
    ambiente: dict,
    comando: list[str],
    image_uri: str,
    estado_agenda: str,
) -> None:
    infraestrutura = configuracao["infrastructure"]
    controle = configuracao["control"]
    ambiente.update({
        "TF_VAR_image_uri": image_uri,
        "TF_VAR_schedule_state": estado_agenda,
        "TF_VAR_subnet_id": infraestrutura["subnet_id"],
        "TF_VAR_security_group_id": infraestrutura["security_group_id"],
        "TF_VAR_mysql_secret": controle["mysql_secret"],
        "TF_VAR_mysql_secret_region": controle["mysql_secret_region"],
        "TF_VAR_mysql_database": controle["mysql_database"],
    })
    subprocess.run(
        comando + ["apply", "-no-color", "-auto-approve", "-input=false"],
        check=True,
        env=ambiente,
    )


def estado_agenda_atual(sessao, configuracao: dict) -> str:
    nome = nome_agenda(configuracao["environment"])
    try:
        agenda = sessao.client("scheduler", region_name=configuracao["aws_region"]).get_schedule(
            Name=nome
        )
    except ClientError as erro:
        if erro.response["Error"]["Code"] == "ResourceNotFoundException":
            return "DISABLED"
        raise
    nome_fluxo = nome_fluxo_regional(configuracao["environment"], configuracao["aws_region"])
    conta = sessao.client("sts").get_caller_identity()["Account"]
    arn_fluxo = f"arn:aws:states:{configuracao['aws_region']}:{conta}:stateMachine:{nome_fluxo}"
    if agenda.get("Target", {}).get("Arn") != arn_fluxo:
        raise RuntimeError("Agenda regional aponta para um recurso inesperado.")
    return agenda["State"]


def verificar_agenda_publicada(sessao, configuracao: dict, estado_esperado: str) -> str:
    nome = nome_agenda(configuracao["environment"])
    sessao.client("scheduler", region_name=configuracao["aws_region"]).get_schedule(Name=nome)
    estado = estado_agenda_atual(sessao, configuracao)
    if estado != estado_esperado:
        raise RuntimeError(f"Agenda {nome} está {estado}; esperado {estado_esperado}.")
    return nome


def nome_despachante(ambiente: str, regiao: str) -> str:
    return f"bifrost-regional-dispatch-{ambiente}-{regiao}"


def nome_agenda(ambiente: str) -> str:
    return f"bifrost-regional-cycle-{ambiente}"


def nome_fluxo_regional(ambiente: str, regiao: str) -> str:
    return f"bifrost-regional-flow-{ambiente}-{regiao}"


def chave_estado_regional(configuracao: dict) -> str:
    return f"bifrost/infraestrutura/{configuracao['environment']}/regional/terraform.tfstate"


def criar_ambiente_terraform(configuracao: dict) -> dict:
    ambiente = dict(os.environ)
    infraestrutura = configuracao["infrastructure"]
    controle = configuracao["control"]
    ambiente["AWS_REGION"] = configuracao["aws_region"]
    ambiente["NO_COLOR"] = "1"
    ambiente["TF_IN_AUTOMATION"] = "1"
    ambiente["TF_VAR_aws_region"] = configuracao["aws_region"]
    ambiente["TF_VAR_environment"] = configuracao["environment"]
    ambiente["TF_VAR_image_uri"] = "placeholder.invalid/bifrost:initial"
    ambiente["TF_VAR_subnet_id"] = infraestrutura["subnet_id"]
    ambiente["TF_VAR_security_group_id"] = infraestrutura["security_group_id"]
    ambiente["TF_VAR_mysql_secret"] = controle["mysql_secret"]
    ambiente["TF_VAR_mysql_secret_region"] = controle["mysql_secret_region"]
    ambiente["TF_VAR_mysql_database"] = controle["mysql_database"]
    return ambiente


def validar_estado_regional(sessao, configuracao: dict) -> set[str]:
    cliente_s3 = sessao.client("s3")
    chave = chave_estado_regional(configuracao)
    try:
        resposta = cliente_s3.get_object(Bucket=bucket_da_regiao(configuracao["aws_region"]), Key=chave)
    except ClientError as erro:
        codigo = erro.response["Error"]["Code"]
        if codigo not in {"NoSuchKey", "404", "NotFound"}:
            raise
        chave_antiga = (
            f"bifrost/terraform-state/shared/{configuracao['environment']}/"
            f"{configuracao['aws_region']}/regional-dispatcher/terraform.tfstate"
        )
        try:
            cliente_s3.head_object(Bucket=bucket_da_regiao(configuracao["aws_region"]), Key=chave_antiga)
        except ClientError as erro_antigo:
            if erro_antigo.response["Error"]["Code"] not in {"NoSuchKey", "404", "NotFound"}:
                raise
        else:
            raise RuntimeError("Estado regional antigo ainda não foi migrado para infraestrutura/.")
        return {
            "aws_ecr_repository.runtime",
            "aws_lambda_function.dispatcher",
            "aws_scheduler_schedule.regional",
            "aws_sfn_state_machine.regional",
        }

    estado = json.loads(resposta["Body"].read())
    enderecos = set()
    for recurso in estado.get("resources", []):
        if recurso.get("mode") == "managed":
            enderecos.add(recurso.get("type", "") + "." + recurso.get("name", ""))
    recursos_esperados = {
        "aws_ecr_repository.runtime",
        "aws_lambda_function.dispatcher",
        "aws_scheduler_schedule.regional",
        "aws_sfn_state_machine.regional",
    }
    inesperados = enderecos - recursos_esperados
    if len(inesperados) > 0:
        raise RuntimeError("Estado Terraform regional contém recursos inesperados; revisão manual necessária.")
    ausentes_do_estado = recursos_esperados - enderecos
    return ausentes_do_estado


def inventariar_recursos_regionais(sessao, configuracao: dict, enderecos: set[str]) -> dict[str, str]:
    regiao = configuracao["aws_region"]
    ambiente = configuracao["environment"]
    conta = sessao.client("sts").get_caller_identity()["Account"]
    encontrados = {}
    if "aws_ecr_repository.runtime" in enderecos:
        ecr = sessao.client("ecr", region_name=regiao)
        nome_repositorio = f"bifrost-regional-runtime-{ambiente}"
        try:
            repositorio = ecr.describe_repositories(repositoryNames=[nome_repositorio])["repositories"][0]
        except ClientError as erro:
            if erro.response["Error"]["Code"] != "RepositoryNotFoundException":
                raise
        else:
            if repositorio["registryId"] != conta or repositorio["repositoryName"] != nome_repositorio:
                raise RuntimeError("Repositório ECR regional pertence a outra conta ou tem nome divergente.")
            encontrados["aws_ecr_repository.runtime"] = nome_repositorio

    if "aws_lambda_function.dispatcher" in enderecos:
        lambda_client = sessao.client("lambda", region_name=regiao)
        try:
            funcao = lambda_client.get_function(FunctionName=nome_despachante(ambiente, regiao))
        except ClientError as erro:
            if erro.response["Error"]["Code"] not in {"ResourceNotFoundException", "404"}:
                raise
        else:
            configuracao_lambda = funcao["Configuration"]
            arn = configuracao_lambda["FunctionArn"]
            if arn.startswith(f"arn:aws:lambda:{regiao}:{conta}:function:") is False:
                raise RuntimeError("Lambda regional pertence a outra conta ou região.")
            if configuracao_lambda.get("PackageType") != "Image":
                raise RuntimeError("Lambda regional não usa imagem ECR.")
            validar_configuracao_despachante_existente(sessao, configuracao)
            imagem = funcao.get("Code", {}).get("ImageUri", "")
            prefixo = f"{conta}.dkr.ecr.{regiao}.amazonaws.com/bifrost-regional-runtime-{ambiente}"
            if imagem.startswith(prefixo + "@") is False and imagem.startswith(prefixo + ":") is False:
                raise RuntimeError("Lambda regional usa imagem de outro repositório.")
            encontrados["aws_lambda_function.dispatcher"] = nome_despachante(ambiente, regiao)

    if "aws_scheduler_schedule.regional" in enderecos:
        scheduler = sessao.client("scheduler", region_name=regiao)
        try:
            agenda = scheduler.get_schedule(Name=nome_agenda(ambiente))
        except ClientError as erro:
            if erro.response["Error"]["Code"] != "ResourceNotFoundException":
                raise
        else:
            arn_fluxo = f"arn:aws:states:{regiao}:{conta}:stateMachine:{nome_fluxo_regional(ambiente, regiao)}"
            if agenda.get("Target", {}).get("Arn") != arn_fluxo:
                raise RuntimeError("Agenda regional aponta para outra Step Functions.")
            grupo = agenda.get("GroupName", "default")
            encontrados["aws_scheduler_schedule.regional"] = f"{grupo}/{nome_agenda(ambiente)}"

    if "aws_sfn_state_machine.regional" in enderecos:
        nome = nome_fluxo_regional(ambiente, regiao)
        arn = f"arn:aws:states:{regiao}:{conta}:stateMachine:{nome}"
        try:
            fluxo = sessao.client("stepfunctions", region_name=regiao).describe_state_machine(stateMachineArn=arn)
        except ClientError as erro:
            if erro.response["Error"]["Code"] != "StateMachineDoesNotExist":
                raise
        else:
            if fluxo["stateMachineArn"] != arn:
                raise RuntimeError("Step Functions regional pertence a outra conta ou região.")
            if nome_despachante(ambiente, regiao) not in fluxo.get("definition", ""):
                raise RuntimeError("Step Functions regional não chama o despachante esperado.")
            encontrados["aws_sfn_state_machine.regional"] = arn
    return encontrados


def inicializar_estado(sessao, configuracao: dict, ambiente: dict, comando: list[str]) -> None:
    cliente_s3 = sessao.client("s3")
    bucket = bucket_da_regiao(configuracao["aws_region"])
    regiao_bucket = cliente_s3.get_bucket_location(Bucket=bucket)["LocationConstraint"]
    if regiao_bucket is None:
        regiao_bucket = "us-east-1"
    subprocess.run(
        comando + [
            "init", "-no-color", "-input=false", "-reconfigure",
            "-backend-config=bucket=" + bucket,
            "-backend-config=key=" + chave_estado_regional(configuracao),
            "-backend-config=region=" + regiao_bucket,
            "-backend-config=use_lockfile=true",
        ],
        check=True,
        env=ambiente,
    )


# Agenda regional


def sincronizar_agenda_regional(sessao, configuracao: dict) -> str:
    pipelines_ativos = consultar_pipelines_ativos(sessao, configuracao)
    if len(pipelines_ativos) > 0:
        estado_desejado = "ENABLED"
    else:
        estado_desejado = "DISABLED"

    scheduler = sessao.client("scheduler", region_name=configuracao["aws_region"])
    nome = nome_agenda(configuracao["environment"])
    try:
        agenda = scheduler.get_schedule(Name=nome)
    except ClientError as erro:
        if erro.response["Error"]["Code"] == "ResourceNotFoundException":
            return "ABSENT"
        raise

    arn_alvo = agenda.get("Target", {}).get("Arn", "")
    conta = sessao.client("sts").get_caller_identity()["Account"]
    nome_fluxo = nome_fluxo_regional(configuracao["environment"], configuracao["aws_region"])
    arn_esperado = f"arn:aws:states:{configuracao['aws_region']}:{conta}:stateMachine:{nome_fluxo}"
    if arn_alvo != arn_esperado:
        raise RuntimeError("Agenda regional aponta para um recurso inesperado.")
    if agenda["State"] == estado_desejado:
        return estado_desejado

    campos = (
        "Name", "GroupName", "ScheduleExpression", "FlexibleTimeWindow", "Target",
        "Description", "StartDate", "EndDate", "KmsKeyArn",
        "ScheduleExpressionTimezone", "ActionAfterCompletion",
    )
    atualizacao = {}
    for campo in campos:
        if campo in agenda:
            atualizacao[campo] = agenda[campo]
    atualizacao["State"] = estado_desejado
    scheduler.update_schedule(**atualizacao)
    return estado_desejado


def consultar_pipelines_ativos(sessao, configuracao: dict) -> list[str]:
    controle = configuracao["control"]
    cliente_secrets = sessao.client(
        "secretsmanager", region_name=controle["mysql_secret_region"]
    )
    resposta = cliente_secrets.get_secret_value(SecretId=controle["mysql_secret"])
    credenciais = json.loads(resposta["SecretString"])
    usuario = credenciais.get("username")
    if usuario is None:
        usuario = credenciais["user"]
    conexao = pymysql.connect(
        host=credenciais["host"],
        port=int(credenciais.get("port", 3306)),
        user=usuario,
        password=credenciais["password"],
        database=controle["mysql_database"],
        connect_timeout=10,
    )
    try:
        with conexao.cursor() as cursor:
            cursor.execute(
                "SELECT pipeline_id, configuration_json FROM tb_bifrost_controle_pipeline "
                "WHERE environment = %s AND status = 'ENABLED'",
                (configuracao["environment"],),
            )
            registros = cursor.fetchall()
    finally:
        conexao.close()

    pipelines = []
    for pipeline_id, valor_configuracao in registros:
        if isinstance(valor_configuracao, str):
            configuracao_pipeline = json.loads(valor_configuracao)
        else:
            configuracao_pipeline = valor_configuracao
        if configuracao_pipeline.get("aws_region") == configuracao["aws_region"]:
            pipelines.append(pipeline_id)
    return pipelines
