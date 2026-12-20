"""Inventaria e adota recursos de pipeline quando o estado Terraform foi perdido."""
from bifrost.ambiente import obrigatorio


import json

from botocore.exceptions import ClientError

from bifrost.motor.gerenciamento_implantacao_aws.regional import bucket_da_regiao


def inventariar_recuperacao(
    sessao, configuracao: dict, estado: dict | None,
    marcador_recuperacao: dict | None = None,
) -> dict:
    pipeline_id = configuracao["pipeline_id"]
    ambiente = configuracao["environment"]
    regiao = configuracao["aws_region"]
    conta = sessao.client("sts").get_caller_identity()["Account"]
    slug = pipeline_id.replace("_", "-")
    bucket = bucket_da_regiao(regiao)
    prefixo = f"bifrost/{ambiente}/{pipeline_id}"
    chave_configuracao = configuracao["storage"]["config_key"]
    chaves_configuracao_aceitas = {
        chave_configuracao,
        f"{prefixo}/_control/config.json",
    }
    if regiao == "sa-east-1":
        chaves_configuracao_aceitas.add(f"{prefixo}/config.json")
    enderecos = enderecos_terraform(configuracao, conta)
    enderecos_estado = enderecos_no_estado(estado)
    atributos_estado = atributos_por_endereco(estado)
    recursos = []
    for endereco in enderecos:
        recurso = consultar_recurso(
            sessao, endereco, configuracao, bucket, conta, slug,
            chaves_configuracao_aceitas,
        )
        if recurso["exists"] is True:
            recurso["managed"] = endereco["address"] in enderecos_estado
            if endereco["type"] == "lambda" and recurso["managed"] is True:
                atributos_lambda = atributos_estado.get(endereco["address"], {})
                nome_lambda_estado = atributos_lambda.get("function_name")
                if nome_lambda_estado != endereco["id"]:
                    recurso["managed"] = False
                    recurso["repair_import"] = True
            recursos.append(recurso)
    recursos_principais = [
        recurso for recurso in recursos if recurso["core"] is True
    ]
    enderecos_principais = [
        endereco for endereco in enderecos if endereco["core"] is True
    ]
    if len(recursos_principais) > 0 and len(recursos_principais) != len(enderecos_principais):
        encontrados = {recurso["address"] for recurso in recursos_principais}
        ausentes = [
            endereco["name"] for endereco in enderecos_principais
            if endereco["address"] not in encontrados
        ]
        raise RuntimeError(
            "Recuperação bloqueada: a implantação existe parcialmente na AWS. "
            "Recursos essenciais ausentes: " + ", ".join(ausentes) + "."
        )
    estado_tem_recursos = len(enderecos_estado) > 0
    if estado_tem_recursos is True and len(recursos_principais) == 0:
        raise RuntimeError(
            "Recuperação bloqueada: o estado Terraform contém recursos, mas nenhum recurso essencial "
            "correspondente foi encontrado na AWS. Revise o estado e a conta/região antes de publicar."
        )
    todos_recursos_controlados = all(
        recurso["managed"] is True for recurso in recursos
    )
    recuperacao_em_andamento = marcador_recuperacao is not None and marcador_recuperacao.get("status") != "COMPLETE"
    requer_adocao = (
        (len(recursos) > 0 and (estado_tem_recursos is False or todos_recursos_controlados is False))
        or recuperacao_em_andamento
    )
    recursos_importar = [
        recurso for recurso in recursos if recurso["managed"] is False
    ]
    artefatos_recriar = [
        endereco["name"] for endereco in enderecos
        if endereco["artifact"] is True
        and endereco["address"] not in {recurso["address"] for recurso in recursos}
    ]
    return {
        "required": requer_adocao,
        "resources": recursos,
        "to_import": recursos_importar,
        "artifacts_to_create": artefatos_recriar,
        "core_resources_found": len(recursos_principais),
        "core_resources_expected": len(enderecos_principais),
        "expected_addresses": [endereco["address"] for endereco in enderecos],
        "pipeline_id": pipeline_id,
        "account": conta,
        "region": regiao,
        "no_previous_release_history": True,
        "marker": marcador_recuperacao,
    }


def enderecos_terraform(configuracao: dict, conta: str) -> list[dict]:
    pipeline_id = configuracao["pipeline_id"]
    ambiente = configuracao["environment"]
    slug = pipeline_id.replace("_", "-")
    regiao = configuracao["aws_region"]
    repositorio = f"bifrost-{slug}-runtime-{ambiente}"
    enderecos = [
        {
            "address": "aws_ecr_repository.runtime", "type": "ecr",
            "id": repositorio, "name": f"ECR {repositorio}", "core": True,
        },
        {
            "address": "aws_lambda_function.control", "type": "lambda",
            "id": f"bifrost-{slug}-pipeline-control-{ambiente}",
            "name": "Lambda pipeline-control", "core": True,
        },
        {
            "address": "aws_glue_job.full", "type": "glue",
            "id": f"bifrost-{slug}-full-{ambiente}",
            "name": "Glue full", "core": True,
        },
        {
            "address": "aws_sfn_state_machine.pipeline", "type": "stepfunctions",
            "id": f"arn:aws:states:{regiao}:{conta}:stateMachine:bifrost-{slug}-flow-{ambiente}",
            "name": "Step Functions do pipeline", "core": True,
        },
    ]
    if configuracao["execution_mode"] == "INCREMENTAL":
        enderecos.extend((
            {
                "address": "aws_lambda_function.extract[0]", "type": "lambda",
                "id": f"bifrost-{slug}-extract-incremental-{ambiente}",
                "name": "Lambda extract", "core": True,
            },
            {
                "address": "aws_lambda_function.load[0]", "type": "lambda",
                "id": f"bifrost-{slug}-load-incremental-{ambiente}",
                "name": "Lambda load", "core": True,
            },
        ))
    assets_bucket = configuracao["infrastructure"]["artifacts_bucket"]
    enderecos.extend((
        {
            "address": "aws_s3_object.glue_script", "type": "s3",
            "id": f"{assets_bucket}/bifrost/{ambiente}/{pipeline_id}/glue_entry.py",
            "name": "Script Glue no S3", "core": False, "artifact": True,
        },
        {
            "address": "aws_s3_object.runtime_zip", "type": "s3",
            "id": f"{assets_bucket}/bifrost/{ambiente}/{pipeline_id}/runtime.zip",
            "name": "Pacote runtime no S3", "core": False, "artifact": True,
        },
    ))
    for endereco in enderecos:
        endereco.setdefault("artifact", False)
    return enderecos


def atributos_por_endereco(estado: dict | None) -> dict[str, dict]:
    atributos = {}
    if estado is None:
        return atributos
    for recurso in estado.get("resources", []):
        if recurso.get("mode") != "managed":
            continue
        endereco = recurso.get("type", "") + "." + recurso.get("name", "")
        for instancia in recurso.get("instances", []):
            indice = instancia.get("index_key")
            endereco_instancia = endereco
            if indice is not None:
                endereco_instancia += f"[{json.dumps(indice)}]"
            atributos[endereco_instancia] = instancia.get("attributes", {})
    return atributos


def enderecos_no_estado(estado: dict | None) -> set[str]:
    enderecos = set(atributos_por_endereco(estado))
    return enderecos


def consultar_recurso(
    sessao, endereco: dict, configuracao: dict, bucket: str, conta: str,
    slug: str, chaves_configuracao_aceitas: set[str],
) -> dict:
    recurso = dict(endereco)
    recurso["exists"] = False
    recurso["managed"] = False
    regiao = configuracao["aws_region"]
    if endereco["type"] == "lambda":
        cliente = sessao.client("lambda", region_name=regiao)
        try:
            dados = cliente.get_function(FunctionName=endereco["id"])
        except cliente.exceptions.ResourceNotFoundException:
            return recurso
        config = dados["Configuration"]
        exigir(config["FunctionArn"].startswith(f"arn:aws:lambda:{regiao}:{conta}:function:"), "Conta ou região da Lambda diverge.")
        exigir(config["PackageType"] == "Image", "A Lambda existente não usa imagem de container.")
        variaveis = config.get("Environment", {}).get("Variables", {})
        exigir(variaveis.get("CONFIG_BUCKET") == bucket, "A Lambda aponta para outro bucket de configuração.")
        exigir(variaveis.get("CONFIG_KEY") in chaves_configuracao_aceitas, "A Lambda aponta para configuração de outro pipeline ou caminho desconhecido.")
        imagem = dados.get("Code", {}).get("ImageUri", "")
        repositorio = f"bifrost-{slug}-runtime-{configuracao['environment']}"
        prefixo_imagem = f"{conta}.dkr.ecr.{regiao}.amazonaws.com/{repositorio}"
        exigir(imagem.startswith(prefixo_imagem + "@") or imagem.startswith(prefixo_imagem + ":"), "A imagem da Lambda pertence a outro repositório.")
        tags = dados.get("Tags", {})
        validar_tags(tags, configuracao)
    elif endereco["type"] == "glue":
        cliente = sessao.client("glue", region_name=regiao)
        try:
            dados = cliente.get_job(JobName=endereco["id"])["Job"]
        except ClientError as erro:
            if erro.response["Error"]["Code"] == "EntityNotFoundException":
                return recurso
            raise
        argumentos = dados.get("DefaultArguments", {})
        exigir(argumentos.get("--config-bucket") == bucket, "O Glue aponta para outro bucket de configuração.")
        exigir(argumentos.get("--config-key") in chaves_configuracao_aceitas, "O Glue aponta para configuração de outro pipeline ou caminho desconhecido.")
        script = dados.get("Command", {}).get("ScriptLocation", "")
        exigir(script.startswith(f"s3://{configuracao['infrastructure']['artifacts_bucket']}/bifrost/{configuracao['environment']}/{configuracao['pipeline_id']}/"), "O script Glue pertence a outro bucket ou pipeline.")
        exigir(dados.get("Role", "").endswith(":role/" + obrigatorio("TF_VAR_glue_role")), "O Glue usa um papel de execução inesperado.")
        validar_tags(dados.get("Tags", {}), configuracao)
    elif endereco["type"] == "stepfunctions":
        cliente = sessao.client("stepfunctions", region_name=regiao)
        try:
            dados = cliente.describe_state_machine(stateMachineArn=endereco["id"])
        except ClientError as erro:
            if erro.response["Error"]["Code"] == "StateMachineDoesNotExist":
                return recurso
            raise
        exigir(dados["stateMachineArn"].startswith(f"arn:aws:states:{regiao}:{conta}:"), "Conta ou região da Step Functions diverge.")
        definir_fluxo = dados.get("definition", "")
        exigir(f"bifrost-{slug}-pipeline-control-{configuracao['environment']}" in definir_fluxo, "A Step Functions não chama o control deste pipeline.")
        if configuracao["execution_mode"] == "INCREMENTAL":
            exigir(f"bifrost-{slug}-extract-incremental-{configuracao['environment']}" in definir_fluxo, "A Step Functions não chama o extract deste pipeline.")
            exigir(f"bifrost-{slug}-load-incremental-{configuracao['environment']}" in definir_fluxo, "A Step Functions não chama o load deste pipeline.")
        recurso["id"] = dados["stateMachineArn"]
    elif endereco["type"] == "ecr":
        cliente = sessao.client("ecr", region_name=regiao)
        try:
            dados = cliente.describe_repositories(repositoryNames=[endereco["id"]])["repositories"][0]
        except ClientError as erro:
            if erro.response["Error"]["Code"] == "RepositoryNotFoundException":
                return recurso
            raise
        exigir(dados["registryId"] == conta, "O ECR pertence a outra conta.")
        exigir(dados["repositoryName"] == endereco["id"], "O repositório ECR não corresponde ao pipeline.")
    elif endereco["type"] == "s3":
        nome_bucket, chave = endereco["id"].split("/", 1)
        try:
            sessao.client("s3").head_object(Bucket=nome_bucket, Key=chave)
        except ClientError as erro:
            if erro.response["Error"]["Code"] in {"NoSuchKey", "404", "NotFound"}:
                return recurso
            raise
    recurso["exists"] = True
    return recurso


def validar_tags(tags: dict, configuracao: dict) -> None:
    pipeline = tags.get("pipeline")
    ambiente = tags.get("environment")
    if pipeline is not None:
        exigir(pipeline == configuracao["pipeline_id"], "As tags identificam outro pipeline.")
    if ambiente is not None:
        exigir(ambiente == configuracao["environment"], "As tags identificam outro ambiente.")


def exigir(condicao: bool, mensagem: str) -> None:
    if condicao is False:
        raise RuntimeError("Recuperação bloqueada: " + mensagem)
