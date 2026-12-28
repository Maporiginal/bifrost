"""Mantém os papéis IAM compartilhados fora dos estados dos pipelines."""
from bifrost.ambiente import obrigatorio


import hashlib
import json
import os
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pymysql
from botocore.exceptions import ClientError

from bifrost.motor.gerenciamento_implantacao_aws.terraform_comando import executar_comando, consultar_comando
from bifrost.motor.gerenciamento_implantacao_aws.tempos_publicacao import medir_etapa
from bifrost.motor.caminhos import diretorio_terraform, executavel_terraform, preparar_diretorio_projeto
from bifrost.motor.gerenciamento_implantacao_aws.regional import BUCKETS_POR_REGIAO, bucket_da_regiao


DIRETORIO_PROJETO = preparar_diretorio_projeto()
TERRAFORM = executavel_terraform(DIRETORIO_PROJETO)
BUCKET_ESTADO = obrigatorio("STATE_BUCKET")
CHAVE_ESTADO = "bifrost/infraestrutura/compartilhado/iam/terraform.tfstate"
CHAVE_RECUPERACAO = "bifrost/infraestrutura/compartilhado/iam/recuperacao.json"


def nome_conexao_glue(configuracao: dict) -> str:
    nome = configuracao["infrastructure"].get("glue_network_connection")
    if nome is not None:
        return nome
    raise ValueError("Conexão Glue NETWORK ausente na configuração.")


def sincronizar_papeis_compartilhados(
    sessao, configuracao_candidata: dict | None = None,
    preparar_despachante_regional: bool = False,
    *, ambiente_iam: str = "prod", cache_publicacao: dict | None = None,
) -> dict[str, str]:
    if configuracao_candidata is not None:
        ambiente_iam = configuracao_candidata.get("environment", ambiente_iam)
    if ambiente_iam == "prod" and os.environ.get("TF_VAR_sns_topic_arn", "").strip() == "":
        raise ValueError("Configure TF_VAR_sns_topic_arn antes de sincronizar o IAM de produção.")
    chave_estado = CHAVE_ESTADO
    if ambiente_iam == "dev":
        chave_estado = "bifrost/dev/infraestrutura/compartilhado/iam/terraform.tfstate"
    cliente_s3 = sessao.client("s3")
    if ambiente_iam == "prod":
        try:
            cliente_s3.head_object(Bucket=BUCKET_ESTADO, Key=chave_estado)
        except ClientError as erro:
            if erro.response["Error"]["Code"] not in {"404", "NoSuchKey", "NotFound"}:
                raise
            try:
                cliente_s3.head_object(
                    Bucket=BUCKET_ESTADO,
                    Key=f"bifrost/terraform-state/shared/{obrigatorio('TF_VAR_lambda_role')}/terraform.tfstate",
                )
            except ClientError as erro_antigo:
                if erro_antigo.response["Error"]["Code"] not in {"404", "NoSuchKey", "NotFound"}:
                    raise
            else:
                raise RuntimeError("Estado IAM global antigo ainda não foi migrado para infraestrutura/.")
    pipelines = inventariar_releases_iam(cliente_s3, ambiente_iam, cache_publicacao)
    if configuracao_candidata is not None and "control" in configuracao_candidata:
        with medir_etapa("IAM consulta MySQL"):
            configuracoes_controle = consultar_configuracoes_controle(sessao, configuracao_candidata)
        for configuracao in configuracoes_controle:
            if configuracao["aws_region"] in BUCKETS_POR_REGIAO and (
                ambiente_iam == "prod" or configuracao["environment"] == "dev"
            ):
                pipelines[(configuracao["environment"], configuracao["pipeline_id"])] = configuracao
    if configuracao_candidata is not None:
        pipelines[(configuracao_candidata.get("environment", "dev"), configuracao_candidata["pipeline_id"])] = configuracao_candidata

    regiao_bucket = cliente_s3.get_bucket_location(Bucket=BUCKET_ESTADO)["LocationConstraint"]
    if regiao_bucket is None:
        regiao_bucket = "us-east-1"
    ambiente = dict(os.environ)
    ambiente["TF_VAR_shared_aws_region"] = obrigatorio("AWS_REGION")
    ambiente["TF_VAR_iam_environment"] = ambiente_iam
    ambiente["NO_COLOR"] = "1"
    ambiente["TF_IN_AUTOMATION"] = "1"
    ambiente["TF_VAR_pipeline_permissions_json"] = json.dumps([pipelines[chave] for chave in sorted(pipelines)], sort_keys=True)
    if preparar_despachante_regional:
        ambiente["TF_VAR_regional_bootstrap_enabled"] = "true"
    else:
        ambiente["TF_VAR_regional_bootstrap_enabled"] = "false"
    diretorio_infra = diretorio_terraform(DIRETORIO_PROJETO, "shared", chave_estado)
    assinatura = None
    if cache_publicacao is not None:
        conta = sessao.client("sts").get_caller_identity()["Account"]
        variaveis = {nome: valor for nome, valor in ambiente.items()
                     if nome.startswith(("TF_VAR_", "TF_CLI_ARGS"))}
        insumos = (conta, BUCKET_ESTADO, chave_estado, regiao_bucket, variaveis)
        digest = hashlib.sha256(json.dumps(insumos, sort_keys=True).encode())
        digest.update((diretorio_infra / "main.tf").read_bytes())
        digest.update((diretorio_infra / ".terraform.lock.hcl").read_bytes())
        assinatura = digest.hexdigest()
        anterior = cache_publicacao.get("aplicacao")
        if anterior is not None and anterior[0] == assinatura:
            try:
                estado = cliente_s3.head_object(Bucket=BUCKET_ESTADO, Key=chave_estado)
            except ClientError as erro:
                if erro.response["Error"]["Code"] not in {"404", "NoSuchKey", "NotFound"}:
                    raise
            else:
                if (estado["ETag"], estado.get("VersionId")) == anterior[1]:
                    print("IAM: REUSED — Insumos e estado iguais nesta publicação; Terraform dispensado.", flush=True)
                    return dict(anterior[2])
    comando = [str(TERRAFORM), "-chdir=" + str(diretorio_infra)]
    executar_comando(comando + [
        "init", "-no-color", "-input=false", "-reconfigure",
        f"-backend-config=bucket={BUCKET_ESTADO}",
        f"-backend-config=key={chave_estado}",
        f"-backend-config=region={regiao_bucket}",
        "-backend-config=use_lockfile=true",
    ], check=True, env=ambiente)
    recuperando = False
    if ambiente_iam == "prod":
        recuperando = recuperar_estado_iam(sessao, cliente_s3, comando, ambiente, len(pipelines) > 0)
    with tempfile.TemporaryDirectory(prefix="bifrost-iam-") as diretorio_plano:
        arquivo_plano = Path(diretorio_plano) / "iam.tfplan"
        executar_comando(
            comando + ["plan", "-no-color", "-input=false", "-out=" + str(arquivo_plano)],
            check=True, env=ambiente,
        )
        plano = json.loads(consultar_comando(
            comando + ["show", "-json", str(arquivo_plano)], env=ambiente, text=True,
        ))
        with medir_etapa("IAM verificação de cotas"):
            verificar_cota_politicas(sessao, plano, ambiente_iam)
        if recuperando:
            validar_plano_recuperacao_iam(plano)
        executar_comando(comando + ["apply", "-no-color", "-input=false", str(arquivo_plano)], check=True, env=ambiente)
    if recuperando:
        cliente_s3.delete_object(Bucket=BUCKET_ESTADO, Key=CHAVE_RECUPERACAO)
    nomes_saidas = {
        "lambda": "role_arn",
        "step_functions": "step_functions_role_arn",
        "scheduler": "scheduler_role_arn",
    }
    papeis = {}
    for servico, nome_saida in nomes_saidas.items():
        papeis[servico] = consultar_comando(
            comando + ["output", "-raw", nome_saida], env=ambiente, text=True,
        ).strip()
    if cache_publicacao is not None:
        estado = cliente_s3.head_object(Bucket=BUCKET_ESTADO, Key=chave_estado)
        cache_publicacao["aplicacao"] = (
            assinatura, (estado["ETag"], estado.get("VersionId")), dict(papeis),
        )
    return papeis


def inventariar_releases_iam(cliente_s3, ambiente_iam: str, cache_publicacao: dict | None) -> dict:
    ambientes = ("dev", "prod")
    if ambiente_iam == "dev":
        ambientes = ("dev",)
    candidatos = []
    with medir_etapa("IAM listagem S3"):
        paginador = cliente_s3.get_paginator("list_objects_v2")
        for bucket in sorted(set(BUCKETS_POR_REGIAO.values())):
            for ambiente in ambientes:
                for pagina in paginador.paginate(Bucket=bucket, Prefix=f"bifrost/{ambiente}/", Delimiter="/"):
                    for pasta in pagina.get("CommonPrefixes", []):
                        candidatos.append((bucket, pasta["Prefix"] + "implantacao/versao-atual.json"))

    def ler_json(referencia):
        bucket, chave = referencia
        with cliente_s3.get_object(Bucket=bucket, Key=chave)["Body"] as corpo:
            return json.load(corpo)

    def ler_ponteiro(referencia):
        try:
            return ler_json(referencia)
        except ClientError as erro:
            if erro.response["Error"]["Code"] not in {"404", "NoSuchKey", "NotFound"}:
                raise
            return None

    manifestos = {}
    if cache_publicacao is not None:
        manifestos = cache_publicacao.setdefault("manifestos", {})
    with ThreadPoolExecutor(max_workers=8) as executor:
        with medir_etapa("IAM leitura dos ponteiros S3"):
            releases = list(executor.map(ler_ponteiro, candidatos))
        ponteiros = []
        referencias = []
        for (bucket, chave), release in zip(candidatos, releases):
            if release is None:
                continue
            ponteiros.append((bucket, chave))
            caminho = chave.removesuffix("versao-atual.json")
            referencias.append((bucket, caminho + "versoes/" + release["release_id"] + "/manifest.json"))
        faltantes = sorted(set(referencias) - manifestos.keys())
        with medir_etapa("IAM leitura dos manifestos S3"):
            manifestos.update(zip(faltantes, list(executor.map(ler_json, faltantes))))

    pipelines = {}
    for (bucket, chave), referencia in zip(ponteiros, referencias):
        configuracao = dict(manifestos[referencia]["configuration"])
        regiao = configuracao.get("aws_region")
        if BUCKETS_POR_REGIAO.get(regiao) != bucket:
            continue
        configuracao["storage"] = {**configuracao["storage"], "bucket": bucket_da_regiao(regiao)}
        pipeline_id = configuracao["pipeline_id"]
        ambiente = configuracao.get("environment", chave.split("/")[1])
        if ambiente_iam == "dev" and ambiente != "dev":
            continue
        identidade = (ambiente, pipeline_id)
        if identidade in pipelines:
            raise RuntimeError(f"Duas publicações ativas para {pipeline_id} em {ambiente}; revisão necessária.")
        pipelines[identidade] = configuracao
    return pipelines


def verificar_cota_politicas(sessao, plano: dict, ambiente_iam: str = "prod") -> None:
    """Confere a cota incluindo anexos atuais e novos antes de alterar IAM."""
    cotas = sessao.client("service-quotas", region_name="us-east-1")
    limite = int(cotas.get_service_quota(ServiceCode="iam", QuotaCode="L-0DA4ABF3")["Quota"]["Value"])
    iam = sessao.client("iam")
    papeis = {
        "lambda_bifrost": obrigatorio("TF_VAR_lambda_role"),
        "step_bifrost": obrigatorio("TF_VAR_step_role"),
    }
    for nome_recurso, papel in papeis.items():
        if ambiente_iam == "dev":
            papel += "-dev"
        try:
            paginas = iam.get_paginator("list_attached_role_policies").paginate(RoleName=papel)
            atuais = sum(len(pagina.get("AttachedPolicies", [])) for pagina in paginas)
        except ClientError as erro:
            if erro.response["Error"]["Code"] != "NoSuchEntity":
                raise
            atuais = 0
        prefixo = f"aws_iam_role_policy_attachment.{nome_recurso}["
        novas = sum(
            1 for recurso in plano.get("resource_changes", [])
            if recurso.get("address", "").startswith(prefixo)
            and "create" in recurso.get("change", {}).get("actions", [])
        )
        if atuais + novas > limite:
            raise RuntimeError(
                f"Publicação IAM bloqueada: {papel} tem {atuais} políticas anexadas, "
                f"precisa de mais {novas} e a cota é {limite}."
            )


def consultar_configuracoes_controle(sessao, configuracao: dict) -> list[dict]:
    controle = configuracao["control"]
    segredo = sessao.client("secretsmanager", region_name=controle["mysql_secret_region"]).get_secret_value(
        SecretId=controle["mysql_secret"],
    )
    credenciais = json.loads(segredo["SecretString"])
    usuario = credenciais.get("username")
    if usuario is None:
        usuario = credenciais["user"]
    conexao = pymysql.connect(
        host=credenciais["host"], port=int(credenciais.get("port", 3306)),
        user=usuario, password=credenciais["password"], database=controle["mysql_database"],
        connect_timeout=10,
    )
    try:
        with conexao.cursor() as cursor:
            cursor.execute(
                "SELECT configuration_json FROM tb_bifrost_controle_pipeline "
                "WHERE environment IN ('dev', 'prod') AND status IN ('ENABLED', 'PENDING')",
            )
            registros = cursor.fetchall()
    finally:
        conexao.close()
    configuracoes = []
    for registro in registros:
        conteudo = registro[0]
        if isinstance(conteudo, str):
            conteudo = json.loads(conteudo)
        configuracoes.append(conteudo)
    return configuracoes


def recuperar_estado_iam(sessao, cliente_s3, comando: list[str], ambiente: dict, possui_pipelines: bool) -> bool:
    try:
        cliente_s3.head_object(Bucket=BUCKET_ESTADO, Key=CHAVE_RECUPERACAO)
        recuperando = True
    except ClientError as erro:
        if erro.response["Error"]["Code"] not in {"404", "NoSuchKey", "NotFound"}:
            raise
        recuperando = False

    saida_estado = consultar_comando(comando + ["state", "list"], env=ambiente, text=True)
    enderecos_estado = set(saida_estado.splitlines())
    iam = sessao.client("iam")
    conta = sessao.client("sts").get_caller_identity()["Account"]
    papeis = (
        ("aws_iam_role.lambda_jobs", obrigatorio("TF_VAR_lambda_role"), "lambda.amazonaws.com"),
        ("aws_iam_role.step_functions_jobs", obrigatorio("TF_VAR_step_role"), "states.amazonaws.com"),
        ("aws_iam_role.scheduler_jobs", obrigatorio("TF_VAR_scheduler_role"), "scheduler.amazonaws.com"),
    )
    importacoes = []
    for endereco, nome, servico in papeis:
        try:
            papel = iam.get_role(RoleName=nome)["Role"]
        except ClientError as erro:
            if erro.response["Error"]["Code"] != "NoSuchEntity":
                raise
            continue
        if papel["Arn"] != f"arn:aws:iam::{conta}:role/{nome}":
            raise RuntimeError(f"Papel IAM {nome} pertence a outra conta ou caminho.")
        confianca = papel["AssumeRolePolicyDocument"].get("Statement", [])
        confiavel = False
        for declaracao in confianca:
            servicos = declaracao.get("Principal", {}).get("Service", [])
            if isinstance(servicos, str):
                servicos = [servicos]
            if declaracao.get("Effect") == "Allow" and servico in servicos:
                confiavel = True
        if confiavel is False:
            raise RuntimeError(f"Papel IAM {nome} não confia no serviço esperado {servico}.")
        if endereco not in enderecos_estado:
            importacoes.append((endereco, nome))

    politicas = []
    if os.environ.get("TF_VAR_sns_topic_arn", "").strip() != "":
        politicas.append(("aws_iam_role_policy.pipelines[0]", obrigatorio("TF_VAR_lambda_role")))
    if possui_pipelines:
        politicas.extend((
            ("aws_iam_role_policy.step_functions_pipelines[0]", obrigatorio("TF_VAR_step_role")),
            ("aws_iam_role_policy.scheduler_pipelines[0]", obrigatorio("TF_VAR_scheduler_role")),
        ))
    for endereco, nome in politicas:
        if endereco in enderecos_estado:
            continue
        try:
            iam.get_role_policy(RoleName=nome, PolicyName="bifrost-pipelines")
        except ClientError as erro:
            if erro.response["Error"]["Code"] != "NoSuchEntity":
                raise
        else:
            importacoes.append((endereco, nome + ":bifrost-pipelines"))

    permissoes = {
        "aws_iam_role_policy_attachment.lambda_basic": "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole",
        "aws_iam_role_policy_attachment.lambda_vpc": "arn:aws:iam::aws:policy/service-role/AWSLambdaVPCAccessExecutionRole",
    }
    if any(endereco not in enderecos_estado for endereco in permissoes):
        try:
            paginas = iam.get_paginator("list_attached_role_policies").paginate(RoleName=obrigatorio("TF_VAR_lambda_role"))
            anexadas = set()
            for pagina in paginas:
                for politica in pagina.get("AttachedPolicies", []):
                    anexadas.add(politica["PolicyArn"])
        except ClientError as erro:
            if erro.response["Error"]["Code"] != "NoSuchEntity":
                raise
            anexadas = set()
        for endereco, arn in permissoes.items():
            if endereco not in enderecos_estado and arn in anexadas:
                importacoes.append((endereco, obrigatorio("TF_VAR_lambda_role") + "/" + arn))

    if len(importacoes) > 0 and recuperando is False:
        cliente_s3.put_object(Bucket=BUCKET_ESTADO, Key=CHAVE_RECUPERACAO, Body=b'{"status":"IN_PROGRESS"}', ContentType="application/json")
        recuperando = True
    for endereco, identificador in importacoes:
        print(f"IAM: IMPORTING — {endereco}.", flush=True)
        executar_comando(
            comando + ["import", "-no-color", "-input=false", endereco, identificador],
            check=True, env=ambiente,
        )
    return recuperando


def validar_plano_recuperacao_iam(plano: dict) -> None:
    gerenciadas = {"aws_iam_role_policy.pipelines": set(), "aws_iam_role_policy.step_functions_pipelines[0]": set()}
    recursos_previstos = plano.get("planned_values", {}).get("root_module", {}).get("resources", [])
    enderecos_previstos = {recurso.get("address", "") for recurso in recursos_previstos}
    for recurso in recursos_previstos:
        endereco = recurso.get("address", "")
        destino = None
        if endereco.startswith("aws_iam_policy.lambda_bifrost["):
            destino = "aws_iam_role_policy.pipelines"
        if endereco.startswith("aws_iam_policy.step_bifrost["):
            destino = "aws_iam_role_policy.step_functions_pipelines[0]"
        if destino is not None:
            endereco_anexo = endereco.replace("aws_iam_policy.", "aws_iam_role_policy_attachment.", 1)
            if endereco_anexo not in enderecos_previstos:
                raise RuntimeError(f"Recuperação IAM bloqueada: anexo não previsto para {endereco}.")
            politica = recurso.get("values", {}).get("policy")
            if politica is None:
                raise RuntimeError(f"Recuperação IAM bloqueada: política gerenciada {endereco} desconhecida no plano.")
            gerenciadas[destino].update(permissoes_da_politica(politica))
    for recurso in plano.get("resource_changes", []):
        alteracao = recurso.get("change", {})
        acoes = alteracao.get("actions", [])
        endereco = recurso.get("address", "")
        if "delete" in acoes:
            raise RuntimeError(f"Recuperação IAM bloqueada: {endereco} seria removido ou substituído.")
        antes = alteracao.get("before") or {}
        depois = alteracao.get("after") or {}
        if recurso.get("type") == "aws_iam_role" and "update" in acoes:
            politica_anterior = json.loads(antes.get("assume_role_policy") or "{}")
            politica_nova = json.loads(depois.get("assume_role_policy") or "{}")
            if politica_anterior != politica_nova:
                raise RuntimeError(f"Recuperação IAM bloqueada: a confiança do papel {endereco} seria alterada.")
        if recurso.get("type") == "aws_iam_role_policy" and "update" in acoes:
            anterior = permissoes_da_politica(antes.get("policy"))
            nova = permissoes_da_politica(depois.get("policy"))
            nova.update(gerenciadas.get(endereco, set()))
            if permissoes_preservadas(anterior, nova) is False:
                raise RuntimeError(
                    f"Recuperação IAM bloqueada: a política {endereco} perderia permissões existentes. "
                    "Reconstrua as configurações dos demais pipelines antes de publicar."
                )


def permissoes_preservadas(anteriores: set[tuple], novas: set[tuple]) -> bool:
    """Aceita apenas cobertura comprovada por prefixo S3, sem ampliar condições."""
    for acao, recurso, detalhes in anteriores:
        if (acao, recurso, detalhes) in novas:
            continue
        coberta = False
        if acao in {"s3:GetObject", "s3:PutObject"} and recurso.startswith("arn:aws:s3:::"):
            for acao_nova, recurso_novo, detalhes_novos in novas:
                if acao_nova != acao or detalhes_novos != detalhes:
                    continue
                if recurso_novo.startswith("arn:aws:s3:::") is False:
                    continue
                if recurso_novo.count("*") != 1 or recurso_novo.endswith("*") is False or "?" in recurso_novo:
                    continue
                if recurso.startswith(recurso_novo[:-1]):
                    coberta = True
                    break
        if coberta is False:
            return False
    return True


def permissoes_da_politica(documento: str | None) -> set[tuple]:
    if documento is None:
        raise RuntimeError("Recuperação IAM bloqueada: política indisponível para comparação.")
    politica = json.loads(documento)
    resultado = set()
    for declaracao in politica.get("Statement", []):
        if "Action" not in declaracao or "Resource" not in declaracao:
            raise RuntimeError("Recuperação IAM bloqueada: formato de política não suportado para comparação.")
        acoes = declaracao["Action"]
        recursos = declaracao["Resource"]
        if isinstance(acoes, str):
            acoes = [acoes]
        if isinstance(recursos, str):
            recursos = [recursos]
        restante = {chave: valor for chave, valor in declaracao.items() if chave not in {"Action", "Resource", "Sid"}}
        condicao = restante.get("Condition", {})
        prefixos = condicao.get("StringLike", {}).get("s3:prefix")
        detalhes_por_prefixo = [restante]
        if isinstance(prefixos, list):
            detalhes_por_prefixo = []
            for prefixo in prefixos:
                detalhe = json.loads(json.dumps(restante))
                detalhe["Condition"]["StringLike"]["s3:prefix"] = prefixo
                detalhes_por_prefixo.append(detalhe)
        for detalhe in detalhes_por_prefixo:
            detalhes = json.dumps(detalhe, sort_keys=True, separators=(",", ":"))
            for acao in acoes:
                for recurso in recursos:
                    resultado.add((acao, recurso, detalhes))
    return resultado


def sincronizar_papel_lambda(sessao, configuracao_candidata: dict | None = None, *, ambiente_iam: str = "prod") -> str:
    """Compatibilidade com os caminhos existentes de remoção e rollback."""
    return sincronizar_papeis_compartilhados(sessao, configuracao_candidata, ambiente_iam=ambiente_iam)["lambda"]


def validar_glue_compartilhado(sessao, configuracao: dict, infraestrutura: dict) -> str:
    cliente_glue = sessao.client("glue")
    nome_conexao = infraestrutura["glue_network_connection"]
    conexao = cliente_glue.get_connection(Name=nome_conexao)["Connection"]
    requisitos = conexao.get("PhysicalConnectionRequirements") or {}
    grupos = requisitos.get("SecurityGroupIdList") or []
    if conexao["ConnectionType"] != "NETWORK":
        raise ValueError(f"Conexão Glue {nome_conexao} não é NETWORK.")
    if requisitos.get("SubnetId") != infraestrutura["subnet_id"]:
        raise ValueError(f"Conexão Glue {nome_conexao} usa outra subnet.")
    if infraestrutura["security_group_id"] not in grupos:
        raise ValueError(f"Conexão Glue {nome_conexao} não usa o security group configurado.")

    nome_bigquery = infraestrutura["bigquery_connection"]
    conexao_bigquery = cliente_glue.get_connection(
        Name=nome_bigquery, HidePassword=True,
    )["Connection"]
    if conexao_bigquery["ConnectionType"] != "BIGQUERY":
        raise ValueError(f"Conexão Glue {nome_bigquery} não é BIGQUERY.")
    if conexao_bigquery.get("Status") != "READY":
        raise ValueError(f"Conexão Glue {nome_bigquery} não está pronta.")
    projeto = conexao_bigquery.get("ConnectionProperties", {}).get("PROJECT_ID")
    if projeto != configuracao["destination"]["project"]:
        raise ValueError(f"Conexão Glue {nome_bigquery} aponta para outro projeto.")
    segredo_conexao = conexao_bigquery.get("AuthenticationConfiguration", {}).get("SecretArn")
    if segredo_conexao is None:
        raise ValueError(f"Conexão Glue {nome_bigquery} não possui secret associado.")

    cliente_iam = sessao.client("iam")
    papel = cliente_iam.get_role(RoleName=obrigatorio("TF_VAR_glue_role"))["Role"]
    confiancas = papel["AssumeRolePolicyDocument"]["Statement"]
    permitido = False
    for confianca in confiancas:
        principal = confianca.get("Principal", {}).get("Service", [])
        if isinstance(principal, str):
            principal = [principal]
        if confianca.get("Effect") == "Allow" and "glue.amazonaws.com" in principal:
            permitido = True
    if permitido is False:
        raise ValueError("O papel de Glue configurado não confia no serviço Glue.")

    sessao.client("sts").get_caller_identity()["Account"]
    prefixo = f"bifrost/{configuracao['environment']}/{configuracao['pipeline_id']}"
    verificacoes = [
        ("s3:GetObject", f"arn:aws:s3:::{configuracao['storage']['bucket']}/{prefixo}/implantacao/configuracao-publicada.json"),
        ("s3:PutObject", f"arn:aws:s3:::{configuracao['storage']['bucket']}/{prefixo}/execucoes/full/validacao.parquet"),
        ("s3:GetObject", f"arn:aws:s3:::{infraestrutura['artifacts_bucket']}/{prefixo}/glue_entry.py"),
    ]
    topico = os.environ.get("TF_VAR_sns_topic_arn", "").strip()
    if topico != "":
        verificacoes.append(("sns:Publish", topico))
    for segredo in (configuracao["source"], configuracao["bigquery"], configuracao["control"]):
        if "secret_name" in segredo:
            nome = segredo["secret_name"]
            regiao = segredo["secret_region"]
        elif "credentials_secret" in segredo:
            nome = segredo["credentials_secret"]
            regiao = segredo["credentials_secret_region"]
        else:
            nome = segredo["mysql_secret"]
            regiao = segredo["mysql_secret_region"]
        arn = sessao.client("secretsmanager", region_name=regiao).describe_secret(SecretId=nome)["ARN"]
        verificacoes.append(("secretsmanager:GetSecretValue", arn))
    verificacoes.append(("secretsmanager:GetSecretValue", segredo_conexao))
    for acao, recurso in verificacoes:
        resposta = cliente_iam.simulate_principal_policy(
            PolicySourceArn=papel["Arn"], ActionNames=[acao], ResourceArns=[recurso],
        )
        if resposta["EvaluationResults"][0]["EvalDecision"] != "allowed":
            raise ValueError(f"O papel de Glue não permite {acao} no recurso exigido.")
    return nome_conexao
