"""Regras de configuração usadas pela interface visual."""
from bifrost.ambiente import obrigatorio


import json
import re
import unicodedata
from pathlib import Path

import boto3

from bifrost.motor.caminhos import preparar_diretorio_projeto
from bifrost.motor.configuracao_pipeline.catalogo import normalizar_catalogo as normalizar_catalogo


DIRETORIO_PROJETO = preparar_diretorio_projeto()
from bifrost.ambiente import DIRETORIO_ESTADO

DIRETORIO_CONFIGURACOES = DIRETORIO_ESTADO / "configs"
NOME_CATALOGO = "pipelines.json"
ARQUIVO_ORIGENS = DIRETORIO_CONFIGURACOES / "origens.json"
ARQUIVO_REGIOES = DIRETORIO_CONFIGURACOES / "regioes.json"
AMBIENTES_ACEITOS = {"dev", "prod"}
REGIOES_AWS = {"1": "us-east-1", "2": "sa-east-1"}
FREQUENCIAS_INCREMENTAL = {
    "1": 20,
    "2": 60,
    "3": 180,
    "4": 360,
    "5": 480,
}




def normalizar_identificador(nome: str) -> str:
    sem_acentos = unicodedata.normalize("NFKD", nome)
    sem_acentos = "".join(letra for letra in sem_acentos if unicodedata.combining(letra) == 0)
    normalizado = re.sub(r"[\s-]+", "_", sem_acentos.strip().lower())
    return normalizado


def identificador_dataset_para_ambiente(pipeline_id: str, ambiente: str) -> str:
    if ambiente == "prod":
        return pipeline_id
    sufixo_ambiente = f"_{ambiente}"
    if pipeline_id.endswith(sufixo_ambiente):
        return pipeline_id
    return f"{pipeline_id}{sufixo_ambiente}"


def montar_configuracao(
    pipeline_id: str,
    ambiente: str,
    tipo_pipeline: str,
    frequencia_incremental: int | None,
    regiao_aws: str,
    infraestrutura: dict,
    nome_origem: str,
    origem: dict,
    schema_origem: str,
    dataset_raw: str,
    dataset_temp: str,
) -> dict:
    identificador_dataset_para_ambiente(pipeline_id, ambiente)
    erros = validar_configuracao(
        pipeline_id, ambiente, regiao_aws, schema_origem, dataset_raw,
        dataset_temp, tipo_pipeline, frequencia_incremental,
    )
    for campo in ("subnet_id", "security_group_id", "artifacts_bucket", "bigquery_secret_region"):
        if infraestrutura.get(campo, "") == "":
            erros.append(f"Informe {campo} para publicar na região escolhida.")
    if len(erros) > 0:
        raise ValueError("\n".join(erros))

    return {
        "pipeline_id": pipeline_id,
        "status": "DRAFT",
        "execution_mode": tipo_pipeline,
        "environment": ambiente,
        "aws_region": regiao_aws,
        "bigquery": {
            "credentials_secret": obrigatorio("BQ_SECRET"),
            "credentials_secret_region": infraestrutura["bigquery_secret_region"],
        },
        "infrastructure": {
            "subnet_id": infraestrutura["subnet_id"],
            "security_group_id": infraestrutura["security_group_id"],
            "artifacts_bucket": infraestrutura["artifacts_bucket"],
            "bigquery_connection": infraestrutura["bigquery_connection"],
        },
        "full": {
            "max_parallel_tables": 8,
            "jdbc_partitions": 2,
            "row_count_tolerance_percent": 0.1,
        },
        "control": {
            "mysql_secret": obrigatorio("CONTROL_SECRET"),
            "mysql_secret_region": obrigatorio("CONTROL_SECRET_REGION"),
            "mysql_database": obrigatorio("CONTROL_DATABASE"),
        },
        "source": {
            "name": nome_origem,
            "type": origem["type"],
            "secret_name": origem["secret_name"],
            "secret_region": origem["secret_region"],
            "secret_verified": origem["secret_verified"],
            "connection_verified": origem.get("connection_verified") is True,
            "schema": schema_origem,
            "schema_review_required": schema_origem not in origem["schemas"],
        },
        "destination": {
            "project": obrigatorio("BQ_PROJECT"),
            "location": obrigatorio("BQ_LOCATION"),
            "raw_dataset": dataset_raw,
            "temp_dataset": dataset_temp,
        },
        "schedule": {
            "incremental_enabled": tipo_pipeline == "INCREMENTAL",
            "incremental_interval_minutes": frequencia_incremental,
            "full_enabled": True,
            "full_schedule_utc": "0 8 * * ? *",
        },
        "tables": [],
        "incremental_selection": [],
    }






def salvar_configuracao(configuracao: dict, importar_existente: bool = False) -> Path:
    ambiente = configuracao["environment"]
    pipeline_id = configuracao["pipeline_id"]
    caminho_configuracao = DIRETORIO_CONFIGURACOES / ambiente / f"{pipeline_id}.json"
    caminho_catalogo = DIRETORIO_CONFIGURACOES / NOME_CATALOGO
    caminho_configuracao.parent.mkdir(parents=True, exist_ok=True)
    if caminho_catalogo.exists():
        catalogo = json.loads(caminho_catalogo.read_text(encoding="utf-8"))
    else:
        catalogo = {"pipelines": {}}
        for caminho_existente in DIRETORIO_CONFIGURACOES.glob("*/*.json"):
            configuracao_existente = json.loads(caminho_existente.read_text(encoding="utf-8"))
            ambiente_existente = caminho_existente.parent.name
            identificador_existente = caminho_existente.stem
            if ambiente_existente not in catalogo["pipelines"]:
                catalogo["pipelines"][ambiente_existente] = {}
            catalogo["pipelines"][ambiente_existente][identificador_existente] = configuracao_existente
    if "pipelines" not in catalogo or isinstance(catalogo["pipelines"], dict) is False:
        raise ValueError("Catálogo global inválido: pipelines deve ser um objeto.")
    if ambiente not in catalogo["pipelines"]:
        catalogo["pipelines"][ambiente] = {}
    if caminho_configuracao.exists():
        raise FileExistsError(caminho_configuracao)
    if pipeline_id in catalogo["pipelines"][ambiente] and importar_existente is False:
        raise FileExistsError(caminho_configuracao)

    catalogo["pipelines"][ambiente][pipeline_id] = configuracao
    with caminho_configuracao.open("x", encoding="utf-8") as arquivo_configuracao:
        json.dump(configuracao, arquivo_configuracao, ensure_ascii=False, indent=2)
        arquivo_configuracao.write("\n")
    try:
        caminho_catalogo.write_text(
            json.dumps(catalogo, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
    except OSError:
        caminho_configuracao.unlink()
        raise
    return caminho_configuracao


def atualizar_configuracao(configuracao: dict) -> Path:
    """Salva uma revisão explícita de um cadastro local já existente."""
    ambiente = configuracao["environment"]
    pipeline_id = configuracao["pipeline_id"]
    caminho = DIRETORIO_CONFIGURACOES / ambiente / f"{pipeline_id}.json"
    if caminho.exists() is False:
        raise FileNotFoundError(caminho)
    atual = json.loads(caminho.read_text(encoding="utf-8"))
    if atual["pipeline_id"] != pipeline_id or atual["environment"] != ambiente:
        raise ValueError("O cadastro existente pertence a outro pipeline.")
    catalogo_path = DIRETORIO_CONFIGURACOES / NOME_CATALOGO
    catalogo = json.loads(catalogo_path.read_text(encoding="utf-8"))
    catalogo["pipelines"][ambiente][pipeline_id] = configuracao
    caminho.write_text(json.dumps(configuracao, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    catalogo_path.write_text(json.dumps(catalogo, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return caminho


def listar_identificadores(ambiente: str) -> set[str]:
    identificadores = listar_identificadores_locais(ambiente)
    from bifrost.motor.gerenciamento_implantacao_aws.regional import BUCKETS_POR_REGIAO
    cliente = boto3.Session().client("s3")
    for bucket in set(BUCKETS_POR_REGIAO.values()):
        paginas = cliente.get_paginator("list_objects_v2").paginate(
            Bucket=bucket, Prefix=f"bifrost/{ambiente}/", Delimiter="/",
        )
        for pagina in paginas:
            for prefixo in pagina.get("CommonPrefixes", []):
                identificadores.add(prefixo["Prefix"].rstrip("/").split("/")[-1])
    return identificadores


def buscar_configuracao_remota(identificador: str, ambiente: str) -> dict:
    from bifrost.motor.gerenciamento_implantacao_aws.regional import BUCKETS_POR_REGIAO, bucket_da_regiao
    from botocore.exceptions import ClientError

    cliente = boto3.Session().client("s3")
    chave = f"bifrost/{ambiente}/{identificador}/implantacao/configuracao-publicada.json"
    candidatas = []
    for bucket in set(BUCKETS_POR_REGIAO.values()):
        try:
            resposta = cliente.get_object(Bucket=bucket, Key=chave)
        except ClientError as erro:
            if erro.response["Error"]["Code"] in {"NoSuchKey", "404", "NotFound"}:
                continue
            raise
        configuracao = json.load(resposta["Body"])
        if configuracao.get("pipeline_id") != identificador or configuracao.get("environment") != ambiente:
            raise ValueError("Configuração publicada não corresponde ao identificador ou ambiente.")
        candidatas.append((bucket, configuracao))
    ativas = []
    for bucket, configuracao in candidatas:
        if bucket == bucket_da_regiao(configuracao["aws_region"]):
            ativas.append(configuracao)
    if len(ativas) > 1:
        raise RuntimeError("Duas configurações ativas em buckets regionais; revisão necessária.")
    if len(ativas) == 1:
        return ativas[0]
    if len(candidatas) == 1:
        raise RuntimeError(
            "Foi encontrada apenas uma cópia histórica em outro bucket. "
            "Publique ou migre o pipeline antes de importá-lo como ativo."
        )
    raise FileNotFoundError("Configuração ativa não encontrada nos buckets regionais.")


def listar_identificadores_locais(ambiente: str) -> set[str]:
    identificadores = {caminho.stem for caminho in (DIRETORIO_CONFIGURACOES / ambiente).glob("*.json")}
    caminho_catalogo = DIRETORIO_CONFIGURACOES / NOME_CATALOGO
    if caminho_catalogo.exists():
        catalogo = json.loads(caminho_catalogo.read_text(encoding="utf-8"))
        pipelines = catalogo.get("pipelines", {})
        if isinstance(pipelines, dict) and isinstance(pipelines.get(ambiente, {}), dict):
            identificadores.update(pipelines.get(ambiente, {}))
    return identificadores








def resolver_schema(schema_informado: str, schemas_cadastrados: list[str]) -> str:
    schema_informado = schema_informado.strip()
    if len(schema_informado) >= 2:
        primeira_letra = schema_informado[0]
        ultima_letra = schema_informado[-1]
        if primeira_letra == ultima_letra and primeira_letra in {'"', "'"}:
            schema_informado = schema_informado[1:-1].strip()
    if schema_informado in schemas_cadastrados:
        return schema_informado
    nome_normalizado = schema_informado.replace("_", "-").lower()
    correspondencias = []
    for schema_cadastrado in schemas_cadastrados:
        if schema_cadastrado.replace("_", "-").lower() == nome_normalizado:
            correspondencias.append(schema_cadastrado)
    if len(correspondencias) == 1:
        return correspondencias[0]
    return schema_informado


def validar_configuracao(
    pipeline_id: str,
    ambiente: str,
    regiao_aws: str | None,
    schema_origem: str,
    dataset_raw: str,
    dataset_temp: str,
    tipo_pipeline: str,
    frequencia_incremental: int | None,
) -> list[str]:
    erros = []

    if re.fullmatch(r"[a-z][a-z0-9_]{1,62}", pipeline_id) is None:
        erros.append("Identificador deve começar com letra minúscula e usar letras, números ou _.")
    if ambiente not in AMBIENTES_ACEITOS:
        erros.append("Ambiente deve ser dev ou prod.")
    if regiao_aws is None or re.fullmatch(r"[a-z]{2}(?:-gov)?-[a-z]+(?:-[a-z]+)?-[0-9]+", regiao_aws) is None:
        erros.append("Informe um código de região AWS válido, como us-east-1.")
    if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_-]*", schema_origem) is None:
        erros.append("Schema deve começar com letra ou _ e conter letras, números, _ ou -.")
    if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,1023}", dataset_raw) is None:
        erros.append("Dataset RAW deve conter letras, números ou _ e começar com letra ou _.")
    if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,1023}", dataset_temp) is None:
        erros.append("Dataset TEMP deve conter letras, números ou _ e começar com letra ou _.")
    if dataset_raw == dataset_temp:
        erros.append("Datasets RAW e TEMP devem ser diferentes.")
    if tipo_pipeline not in {"FULL", "INCREMENTAL"}:
        erros.append("Tipo de pipeline deve ser FULL ou INCREMENTAL.")
    if tipo_pipeline == "INCREMENTAL" and frequencia_incremental not in FREQUENCIAS_INCREMENTAL.values():
        erros.append("Frequência incremental inválida.")
    if tipo_pipeline == "FULL" and frequencia_incremental is not None:
        erros.append("Pipeline FULL não deve possuir frequência incremental.")

    return erros
