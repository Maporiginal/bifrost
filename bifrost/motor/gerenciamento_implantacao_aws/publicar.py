"""Publica e valida um pipeline do framework a partir de uma configuração local."""
from bifrost.ambiente import DIRETORIO_ESTADO, obrigatorio, rede, validar_conta_aws


import argparse
import base64
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
import zipfile
from datetime import datetime, timezone
from functools import partial
from pathlib import Path

import boto3
import pymysql
from botocore.exceptions import BotoCoreError, ClientError
from google.api_core.exceptions import NotFound
from google.api_core.retry import Retry
from google.cloud import bigquery
from google.oauth2 import service_account

from bifrost.motor.gerenciamento_implantacao_aws.terraform_comando import executar_comando, consultar_comando
from bifrost.motor.gerenciamento_implantacao_aws.tempos_publicacao import cronometrar_publicacao, medir_chamada, medir_etapa
from bifrost.motor.caminhos import diretorio_runtime, diretorio_terraform, executavel_terraform, preparar_diretorio_projeto
from bifrost.motor.gerenciamento_implantacao_aws.regional import bucket_da_regiao, validar_bucket_regional
from bifrost.motor.gerenciamento_implantacao_aws.regional import sincronizar_agenda_regional
from bifrost.motor.configuracao_pipeline.catalogo import (
    carregar_catalogo_ambiente,
    secret_compativel_com_tipo,
)
from bifrost.motor.gerenciamento_implantacao_aws.implantacoes import (
    chave_estado, garantir_arn_stepfunctions, guardar_versao, ler_json_s3,
    retrato_controle, versao_atual,
)
from bifrost.motor.gerenciamento_implantacao_aws.regional import (
    aplicar_stack_regional,
    estado_agenda_atual,
    preparar_stack_regional,
    validar_stack_regional_existente,
    verificar_agenda_publicada,
)
from bifrost.motor.gerenciamento_implantacao_aws.iam import sincronizar_papeis_compartilhados, validar_glue_compartilhado
from bifrost.motor.gerenciamento_implantacao_aws.recuperacao_estado import inventariar_recuperacao
from bifrost.motor.configuracao_pipeline.catalogo import colunas_watermark, motivo_indisponibilidade, validar_e_aplicar_selecao
from bifrost.motor.executores.helper_shared_glue_lambda.source_engine import FonteDados
from bifrost.motor.executores.helper_shared_glue_lambda.politica_incremental import registrar_cadastro
from bifrost.motor.gerenciamento_implantacao_aws.tentativas import iniciar_tentativa, atualizar_tentativa, concluir_tentativa, verificar_tentativa_pendente, TentativaPendente, chave_tentativa, atividade_expirada, conferir_propriedade, assumir_recuperacao, MonitorTentativa


DIRETORIO_PROJETO = preparar_diretorio_projeto()
DIRETORIO_RUNTIME = diretorio_runtime(DIRETORIO_PROJETO)
DIRETORIO_CODIGO = DIRETORIO_PROJETO
if getattr(sys, "frozen", False):
    DIRETORIO_CODIGO = Path(sys._MEIPASS)
DIRETORIO_BUILD = DIRETORIO_ESTADO / "build"
ARQUIVO_REGIOES = DIRETORIO_PROJETO / "configs/regioes.json"
TERRAFORM = executavel_terraform(DIRETORIO_PROJETO)

TABELAS_CONTROLE = {
    "tb_bifrost_controle_incremental",
    "tb_bifrost_controle_pipeline",
    "tb_bifrost_controle_tabela_estado",
    "tb_bifrost_auditoria_resultado",
    "tb_bifrost_auditoria_evento",
}


class ValidacaoPublicacaoFalhou(RuntimeError):
    """Infraestrutura aplicada, mas carga inicial não validada."""


class FalhaLoginDocker(RuntimeError):
    """Falha sanitizada na autenticação do Docker no ECR."""


class AdocaoNecessaria(RuntimeError):
    """Há recursos existentes que precisam ser adotados com confirmação."""

    def __init__(self, previa: dict):
        super().__init__("Recursos existentes precisam ser adotados antes da publicação.")
        self.previa = previa


def main() -> int:
    argumentos = argparse.ArgumentParser()
    argumentos.add_argument("configuracao", type=Path)
    argumentos.add_argument("--full", choices=("sim", "nao"), required=True)
    argumentos.add_argument("--adotar-existentes", action="store_true")
    argumentos.add_argument("--validacao-manual", action="store_true",
                            help="Valida em dev sem habilitar o cadastro ou a agenda regional.")
    recuperacao = argumentos.add_mutually_exclusive_group()
    recuperacao.add_argument("--recuperar-tentativa", action="store_true")
    recuperacao.add_argument("--substituir-tentativa", action="store_true")
    parametros = argumentos.parse_args()
    with cronometrar_publicacao():
        linhas = []
        configuracao = json.loads(parametros.configuracao.read_text(encoding="utf-8"))
        try:
            if parametros.recuperar_tentativa:
                recuperar_tentativa_confirmada(configuracao)
            if parametros.substituir_tentativa:
                substituir_tentativa_confirmada(configuracao)
            publicar_pipeline(
                configuracao, parametros.full == "sim", linhas,
                parametros.adotar_existentes, parametros.validacao_manual,
            )
            registrar_resultado(linhas, "DEPLOY", "SUCCESS", "Infraestrutura e validações concluídas.")
        except TentativaPendente as erro:
            print("BIFROST_RECOVERY_REQUIRED:" + json.dumps(erro.registro, ensure_ascii=False), flush=True)
            return 3
        except AdocaoNecessaria as erro:
            print("BIFROST_ADOPTION_REQUIRED:" + json.dumps(erro.previa, ensure_ascii=False), flush=True)
            return 2
        except ValidacaoPublicacaoFalhou as erro:
            registrar_resultado(linhas, "DEPLOY", "FAILED_VALIDATION", str(erro)[:500])
        except FalhaLoginDocker as erro:
            registrar_resultado(linhas, "DEPLOY", "BLOCKED", str(erro)[:1500])
        except Exception as erro:
            mensagem = f"{type(erro).__name__}: {erro}"
            if "password" in mensagem.lower() or "credentials" in mensagem.lower():
                mensagem = f"{type(erro).__name__}: falha de credencial ou permissão."
            registrar_resultado(linhas, "DEPLOY", "BLOCKED", mensagem[:500])
        if linhas[-1][1] in {"BLOCKED", "FAILED_VALIDATION"}:
            return 1
        return 0



def validar_raws_do_full(cliente_bigquery, destino: dict, tabelas: list[dict], selecao: list[str] | None, resultados: dict[str, str]) -> int:
    if selecao is None:
        nomes = [tabela["name"] for tabela in tabelas]
    else:
        nomes = list(selecao)
    if len(nomes) == 0 or len(nomes) != len(set(nomes)):
        raise ValueError("Seleção do full vazia ou com tabelas duplicadas.")
    ausentes = set(nomes) - set(resultados)
    if len(ausentes) > 0:
        raise RuntimeError("Full sem auditoria para tabelas selecionadas: " + ", ".join(sorted(ausentes)))
    quantidade = 0
    for nome in nomes:
        status = resultados[nome]
        if status == "SKIPPED_PERMISSION":
            continue
        if status not in {"SUCCESS", "EMPTY_SOURCE", "EMPTY_APPROVED"}:
            raise RuntimeError(f"Full não validou a tabela {nome}: {status}.")
        cliente_bigquery.get_table(f"{destino['project']}.{destino['raw_dataset']}.{nome}")
        quantidade += 1
    return quantidade


def substituir_tentativa_confirmada(configuracao: dict) -> None:
    sessao = boto3.Session(region_name=configuracao["aws_region"])
    conta = sessao.client("sts").get_caller_identity()["Account"]
    validar_conta_aws(conta, "A conta AWS ativa não corresponde à conta permitida; substituição bloqueada.")
    bucket = bucket_da_regiao(configuracao["aws_region"])
    cliente = sessao.client("s3")
    resposta = cliente.get_object(Bucket=bucket, Key=chave_tentativa(configuracao))
    tentativa = json.loads(resposta["Body"].read())
    if (tentativa.get("account") != conta or tentativa.get("region") != configuracao["aws_region"]
            or tentativa.get("pipeline_id") != configuracao["pipeline_id"]
            or tentativa.get("environment") != configuracao["environment"]):
        raise RuntimeError("Tentativa pertence a outra conta, região ou pipeline.")
    if tentativa.get("status") not in {"STARTED", "RUNNING", "RECOVERING", "FAILED"}:
        raise RuntimeError("Estado da tentativa desconhecido; substituição bloqueada.")
    if atividade_expirada(cliente, bucket, configuracao, tentativa) is False:
        raise RuntimeError("Tentativa ainda pode estar ativa. Aguarde e confira antes de substituir.")
    nome = configuracao["pipeline_id"].replace("_", "-")
    ambiente = configuracao["environment"]
    regiao = configuracao["aws_region"]
    arn = f"arn:aws:states:{regiao}:{conta}:stateMachine:bifrost-{nome}-flow-{ambiente}"
    step = sessao.client("stepfunctions")
    for pagina in step.get_paginator("list_executions").paginate(stateMachineArn=arn, statusFilter="RUNNING"):
        if pagina.get("executions"):
            raise RuntimeError("Há Step Functions ativa para o pipeline.")
    glue = sessao.client("glue")
    try:
        for pagina in glue.get_paginator("get_job_runs").paginate(JobName=f"bifrost-{nome}-full-{ambiente}"):
            if any(item["JobRunState"] in {"STARTING", "RUNNING", "WAITING", "STOPPING"} for item in pagina.get("JobRuns", [])):
                raise RuntimeError("Há Glue full ativo para o pipeline.")
    except ClientError as erro:
        if erro.response["Error"]["Code"] != "EntityNotFoundException":
            raise
    chave_lock = f"bifrost/{ambiente}/{configuracao['pipeline_id']}/infraestrutura/terraform.tfstate.tflock"
    try:
        cliente.head_object(Bucket=bucket, Key=chave_lock)
    except ClientError as erro:
        if erro.response["Error"]["Code"] not in {"404", "NoSuchKey", "NotFound"}:
            raise
    else:
        raise RuntimeError("Estado Terraform está bloqueado; confira a publicação anterior.")
    from bifrost.motor.executores.helper_shared_glue_lambda.common import abrir_controle
    conexao = abrir_controle(configuracao, limitar_operacao=True)
    try:
        with conexao.cursor() as cursor:
            cursor.execute(
                "SELECT status, lease_until > UTC_TIMESTAMP(6), block_incremental, full_request_id "
                "FROM tb_bifrost_controle_pipeline WHERE pipeline_id=%s AND environment=%s",
                (configuracao["pipeline_id"], ambiente),
            )
            estado = cursor.fetchone()
        if estado is None or estado[0] != "PENDING" or estado[1] or estado[2] or estado[3]:
            raise RuntimeError("Pipeline não está PENDING ou possui lock/reserva ativo; confira o controle.")
    finally:
        conexao.close()
    assumida = assumir_recuperacao(cliente, bucket, configuracao, tentativa)
    arquivo = chave_tentativa(configuracao).replace("tentativa-ativa.json", f"tentativas-substituidas/{tentativa['id']}.json")
    cliente.put_object(Bucket=bucket, Key=arquivo, Body=json.dumps(tentativa).encode("utf-8"), ContentType="application/json", IfNoneMatch="*")
    concluir_tentativa(cliente, bucket, configuracao, assumida)
    print("TENTATIVA: SUBSTITUIDA — Diário preservado; infraestrutura atual será reconciliada pelo Terraform.", flush=True)


def recuperar_tentativa_confirmada(configuracao: dict) -> None:
    sessao = boto3.Session(region_name=configuracao["aws_region"])
    conta = sessao.client("sts").get_caller_identity()["Account"]
    bucket = bucket_da_regiao(configuracao["aws_region"])
    cliente = sessao.client("s3")
    resposta = cliente.get_object(Bucket=bucket, Key=chave_tentativa(configuracao))
    tentativa = json.loads(resposta["Body"].read())
    if (tentativa.get("account") != conta or tentativa.get("region") != configuracao["aws_region"]
            or tentativa.get("pipeline_id") != configuracao["pipeline_id"]
            or tentativa.get("environment") != configuracao["environment"]):
        raise RuntimeError("Tentativa pertence a outra conta, região ou pipeline.")
    estado_anterior = tentativa.get("status")
    if estado_anterior in {"STARTED", "RUNNING", "RECOVERING"}:
        if atividade_expirada(cliente, bucket, configuracao, tentativa) is False:
            raise RuntimeError("Tentativa ainda pode estar ativa. Aguarde e confira a execução antes de recuperar.")
    elif estado_anterior != "FAILED":
        raise RuntimeError("Estado da tentativa desconhecido; recuperação bloqueada.")
    release_id = tentativa.get("previous_release_id")
    tentativa = assumir_recuperacao(cliente, bucket, configuracao, tentativa)
    monitor = MonitorTentativa(cliente, bucket, configuracao, tentativa, "RECOVERING")
    def validar_proprietario():
        conferir_propriedade(cliente, bucket, configuracao, tentativa, "RECOVERING")

    try:
        monitor.iniciar()
        if release_id is None:
            from bifrost.motor.gerenciamento_implantacao_aws.limpeza_tentativa import limpar_primeira_tentativa
            limpar_primeira_tentativa(sessao, configuracao, tentativa, validar_proprietario)
        else:
            from bifrost.motor.gerenciamento_implantacao_aws.rollback import restaurar_release_valida
            restaurar_release_valida(sessao, configuracao, release_id, validar_proprietario)
        monitor.encerrar()
        concluir_tentativa(cliente, bucket, configuracao, tentativa)
    except Exception:
        monitor.encerrar()
        atualizar_tentativa(cliente, bucket, configuracao, tentativa, "RECUPERACAO", "FAILED", estado_esperado="RECOVERING")
        raise
    print("RECUPERACAO: SUCCESS — Tentativa anterior recuperada; dados BigQuery preservados.", flush=True)

def validar_mudanca_fuso(origem_anterior: dict, origem_atual: dict, executar_full: bool) -> bool:
    fuso_anterior = origem_anterior.get("timezone", "UTC")
    mudanca = (
        fuso_anterior != origem_atual["timezone"]
        or origem_anterior.get("timezone_rebuild_required") is True
    )
    if mudanca and executar_full is False:
        raise ValueError("Mudança do fuso da origem exige executar e validar um novo full antes do incremental.")
    return mudanca


def registrar_resultado(linhas: list, componente: str, status: str, detalhe: str) -> None:
    linhas.append((componente, status, detalhe))
    print(f"{componente}: {status} — {detalhe}", flush=True)


def verificar_datasets_bigquery(cliente, projeto: str, nomes: tuple[str, ...], localizacao: str, linhas: list) -> None:
    for nome_dataset in nomes:
        referencia = f"{projeto}.{nome_dataset}"
        registrar_resultado(linhas, "BIGQUERY", "RUNNING", f"Consultando dataset {referencia} (timeout de conexão e leitura: 15 segundos).")
        inicio = time.monotonic()
        try:
            dataset = cliente.get_dataset(referencia, timeout=15, retry=Retry(deadline=45))
        except NotFound:
            registrar_resultado(linhas, "BIGQUERY", "VALIDATED", f"Dataset {referencia} ainda não existe; será tratado na publicação.")
        except Exception as erro:
            tempo = time.monotonic() - inicio
            raise RuntimeError(
                f"Falha ao consultar dataset {referencia} no BigQuery após {tempo:.1f}s "
                f"({type(erro).__name__}); verifique rede e acesso da credencial BigQuery."
            ) from erro
        else:
            if dataset.location.upper() != localizacao.upper():
                raise ValueError(f"Dataset {referencia} está em {dataset.location}, esperado {localizacao}.")
            registrar_resultado(linhas, "BIGQUERY", "VALIDATED", f"Dataset {referencia} disponível em {dataset.location}.")


def autenticar_docker_ecr(registro: str, senha: str, etapa: str, ambiente_docker: dict) -> None:
    for tentativa_login in range(2):
        try:
            executar_comando(
                ["docker", "login", "--username", "AWS", "--password-stdin", registro],
                input=senha.encode("utf-8"), capture_output=True, check=True,
                env=ambiente_docker, timeout=45,
            )
            return
        except subprocess.TimeoutExpired:
            mensagem = f"Docker login no ECR ({etapa}) excedeu 45 segundos."
        except subprocess.CalledProcessError as erro:
            saida = erro.stderr or b""
            if isinstance(saida, bytes):
                saida = saida.decode("utf-8", errors="replace")
            transitorio = re.search(
                r"timeout|timed out|awaiting headers|connection reset|temporary failure|unexpected eof",
                saida, flags=re.IGNORECASE,
            )
            saida = ocultar_credencial_login(saida, senha)
            mensagem = f"Docker login no ECR ({etapa}) falhou, código {erro.returncode}: {saida}"
            if transitorio is None:
                raise FalhaLoginDocker(mensagem) from None
        if tentativa_login == 0:
            print("ECR: RETRY — Falha de rede no login Docker. Segunda tentativa em 2 segundos.", flush=True)
            time.sleep(2)
    raise FalhaLoginDocker(mensagem)


def ocultar_credencial_login(saida: str, senha: str) -> str:
    if senha != "":
        saida = saida.replace(senha, "[OCULTO]")
        token_codificado = base64.b64encode(f"AWS:{senha}".encode("utf-8")).decode("ascii")
        saida = saida.replace(token_codificado, "[OCULTO]")
    saida = re.sub(r'(?i)(password|token|authorization|secret|senha)(\s*[=:]\s*)([^\s,;]+)', r'\1\2[OCULTO]', saida)
    saida = re.sub(r'(?i)(bearer|basic)\s+[A-Za-z0-9+/=_-]+', r'\1 [OCULTO]', saida)
    saida = re.sub(r'[A-Za-z0-9+/=_-]{80,}', '[OCULTO]', saida)
    saida = " ".join(saida.split())[:1000]
    if saida == "":
        return "Docker não forneceu detalhes no stderr."
    return saida


def criar_arquivo_runtime(pipeline_id: str, ambiente: str = "dev") -> Path:
    DIRETORIO_BUILD.mkdir(parents=True, exist_ok=True)
    arquivo_zip = DIRETORIO_BUILD / f"runtime-{pipeline_id}-{ambiente}.zip"
    with zipfile.ZipFile(arquivo_zip, "w", zipfile.ZIP_DEFLATED) as pacote:
        for diretorio_pacote in (
            DIRETORIO_CODIGO / "bifrost",
            DIRETORIO_CODIGO / "bifrost" / "motor",
            DIRETORIO_RUNTIME,
            DIRETORIO_RUNTIME / "glue",
            DIRETORIO_RUNTIME / "helper_shared_glue_lambda",
        ):
            arquivo_init = diretorio_pacote / "__init__.py"
            pacote.write(arquivo_init, str(arquivo_init.relative_to(DIRETORIO_CODIGO)))
        for diretorio_codigo in (
            DIRETORIO_RUNTIME / "glue",
            DIRETORIO_RUNTIME / "helper_shared_glue_lambda",
        ):
            for arquivo_codigo in sorted(diretorio_codigo.glob("*.py")):
                if arquivo_codigo.name in {"__init__.py", "glue_entry.py"}:
                    continue
                pacote.write(arquivo_codigo, str(arquivo_codigo.relative_to(DIRETORIO_CODIGO)))
    return arquivo_zip


def preparar_contexto_docker(contexto: Path, despachante: bool = False) -> str:
    destino_runtime = contexto / "bifrost" / "motor" / "executores"
    destino_runtime.parent.mkdir(parents=True)
    if despachante:
        arquivos = (
            "__init__.py", "lambda/__init__.py", "lambda/dispatcher.py",
            "helper_shared_glue_lambda/__init__.py", "helper_shared_glue_lambda/agenda.py",
            "helper_shared_glue_lambda/alerts.py", "helper_shared_glue_lambda/controle_conexao.py",
        )
        for nome in arquivos:
            destino = destino_runtime / nome
            destino.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(DIRETORIO_RUNTIME / nome, destino)
        shutil.copy2(DIRETORIO_RUNTIME / "Dockerfile.dispatcher", destino_runtime / "Dockerfile")
    else:
        arquivos = [Path(nome) for nome in ("Dockerfile", "requirements.txt", "__init__.py")]
        for pacote_runtime in ("glue", "lambda", "helper_shared_glue_lambda"):
            arquivos.extend(
                caminho.relative_to(DIRETORIO_RUNTIME)
                for caminho in (DIRETORIO_RUNTIME / pacote_runtime).glob("*.py")
            )
        for nome in arquivos:
            origem = DIRETORIO_RUNTIME / nome
            if origem.is_symlink() or origem.parent.is_symlink():
                raise ValueError("Link simbólico não permitido no pacote de execução.")
            destino = destino_runtime / nome
            destino.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(origem, destino)
        # PyInstaller extrai o arquivo com modo 0600. O BuildKit considera esse modo no cache do COPY.
        (destino_runtime / "requirements.txt").chmod(0o600)
    for pacote in ("bifrost", "bifrost/motor"):
        destino = contexto / pacote / "__init__.py"
        shutil.copy2(DIRETORIO_CODIGO / pacote / "__init__.py", destino)
    conteudo = hashlib.sha256(b"bifrost-runtime-v1\0linux/amd64\0")
    arquivos = sorted(caminho for caminho in contexto.rglob("*") if caminho.is_file())
    for caminho in arquivos:
        conteudo.update(caminho.relative_to(contexto).as_posix().encode("utf-8"))
        conteudo.update(b"\0")
        conteudo.update(hashlib.sha256(caminho.read_bytes()).digest())
    return "runtime-" + conteudo.hexdigest()


def publicar_imagens_runtime(
    ecr, urls_repositorios, conferir_tentativa, linhas, *,
    despachante: bool = False, repositorio_cache: str | None = None,
) -> dict[str, str]:
    registro = urls_repositorios[0].split("/", 1)[0]
    if any(url.split("/", 1)[0] != registro for url in urls_repositorios):
        raise RuntimeError("Os repositórios individual e regional devem estar no mesmo registro ECR.")
    inicio = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="bifrost-docker-") as diretorio:
        contexto = Path(diretorio) / "contexto"
        tag = preparar_contexto_docker(contexto, despachante)
        imagens = {}
        pendentes = []
        for url in urls_repositorios:
            digest = buscar_digest_runtime(ecr, url, tag)
            if digest is None:
                pendentes.append(url)
            else:
                imagens[url] = url + "@" + digest
        if len(pendentes) == 0:
            registrar_resultado(linhas, "ECR", "REUSED", f"Imagens existentes no ECR em {time.monotonic() - inicio:.1f}s.")
            return imagens

        if shutil.which("docker") is None:
            raise FileNotFoundError("Docker é necessário para publicar uma imagem ainda ausente no ECR.")
        docker = executar_comando(
            ["docker", "info", "--format", "{{.ServerVersion}}"], capture_output=True,
            text=True, check=False, timeout=15,
        )
        if docker.returncode != 0:
            raise RuntimeError("Docker instalado, mas o daemon não está acessível para este usuário.")
        ambiente_docker = dict(os.environ)
        ambiente_docker["DOCKER_CONFIG"] = str(Path(diretorio) / "credenciais")
        registrar_resultado(linhas, "ECR", "RUNNING", f"Autenticando o Docker para {len(pendentes)} repositório(s) pendente(s).")
        token = ecr.get_authorization_token()["authorizationData"][0]["authorizationToken"]
        senha = base64.b64decode(token).decode("utf-8").split(":", 1)[1]
        autenticar_docker_ecr(registro, senha, "runtime", ambiente_docker)

        conferir_tentativa()
        origem = next(iter(imagens.values()), None)
        if origem is None and repositorio_cache is not None:
            digest_cache = buscar_digest_runtime(ecr, repositorio_cache, tag)
            if digest_cache is None:
                origem = None
            else:
                origem = repositorio_cache + "@" + digest_cache
        if origem is None:
            origem = pendentes[0] + ":" + tag
            dockerfile = contexto / "bifrost" / "motor" / "executores" / "Dockerfile"
            registrar_resultado(linhas, "DOCKER_BUILD", "RUNNING", f"Montando uma imagem de runtime para {len(pendentes)} repositórios.")
            inicio_build = time.monotonic()
            executar_comando(
                ["docker", "build", "--platform", "linux/amd64", "--provenance=false",
                 "-f", str(dockerfile), "-t", origem, str(contexto)],
                check=True, env=ambiente_docker,
            )
            registrar_resultado(linhas, "DOCKER_BUILD", "SUCCESS", f"Imagem construída em {time.monotonic() - inicio_build:.1f}s.")
        else:
            registrar_resultado(linhas, "DOCKER_PULL", "RUNNING", "Recuperando a imagem existente pelo digest no ECR.")
            executar_comando(["docker", "pull", origem], check=True, env=ambiente_docker)

        for url in pendentes:
            conferir_tentativa()
            destino = url + ":" + tag
            if destino != origem:
                executar_comando(["docker", "tag", origem, destino], check=True, env=ambiente_docker)
            nome = url.rsplit("/", 1)[1]
            registrar_resultado(linhas, "DOCKER_PUSH", "RUNNING", f"Publicando a imagem em {nome}.")
            inicio_push = time.monotonic()
            try:
                executar_comando(["docker", "push", destino], check=True, env=ambiente_docker)
            except subprocess.CalledProcessError:
                digest = buscar_digest_runtime(ecr, url, tag)
                if digest is None:
                    raise
                origem = url + "@" + digest
                if url != pendentes[-1]:
                    executar_comando(["docker", "pull", origem], check=True, env=ambiente_docker)
                registrar_resultado(linhas, "DOCKER_PUSH", "REUSED", f"A imagem já está disponível em {nome}.")
            else:
                digest = buscar_digest_runtime(ecr, url, tag)
                if digest is None:
                    raise RuntimeError(f"O ECR não confirmou o digest da imagem publicada em {nome}.")
                registrar_resultado(linhas, "DOCKER_PUSH", "SUCCESS", f"{nome} em {time.monotonic() - inicio_push:.1f}s.")
            conferir_tentativa()
            imagens[url] = url + "@" + digest
    registrar_resultado(linhas, "ECR", "READY", f"Imagens confirmadas em {time.monotonic() - inicio:.1f}s.")
    return imagens


def buscar_digest_runtime(ecr, uri_repositorio: str, tag: str) -> str | None:
    try:
        resposta = ecr.describe_images(
            repositoryName=uri_repositorio.rsplit("/", 1)[1], imageIds=[{"imageTag": tag}],
        )
    except ClientError as erro:
        if erro.response["Error"]["Code"] == "ImageNotFoundException":
            return None
        raise
    return resposta["imageDetails"][0]["imageDigest"]


def criar_ambiente_terraform(
    configuracao: dict, regiao_aws: str, infraestrutura: dict,
    nome_conexao_glue: str, arquivo_zip: Path, caminho_glue: Path,
) -> dict:
    ambiente = dict(os.environ)
    ambiente["AWS_REGION"] = regiao_aws
    ambiente["NO_COLOR"] = "1"
    ambiente["TF_IN_AUTOMATION"] = "1"
    ambiente["TF_VAR_pipeline_config_json"] = json.dumps(configuracao)
    ambiente["TF_VAR_runtime_zip_path"] = str(arquivo_zip)
    ambiente["TF_VAR_glue_script_path"] = str(caminho_glue.resolve())
    ambiente["TF_VAR_config_key"] = configuracao["storage"]["config_key"]
    ambiente["TF_VAR_subnet_id"] = infraestrutura["subnet_id"]
    ambiente["TF_VAR_security_group_id"] = infraestrutura["security_group_id"]
    ambiente["TF_VAR_glue_network_connection"] = nome_conexao_glue
    ambiente["TF_VAR_glue_bigquery_connection"] = infraestrutura["bigquery_connection"]
    ambiente["TF_VAR_image_uri"] = "placeholder.invalid/bifrost:initial"
    return ambiente


def preparar_importacao_estado(
    configuracao: dict, previa: dict, ambiente: dict,
    comando_terraform: list[str], cliente_s3, bucket_dados: str,
    chave_marcador: str, linhas: list,
) -> None:
    marcador = previa.get("marker")
    if marcador is None:
        marcador = {
            "pipeline_id": configuracao["pipeline_id"],
            "environment": configuracao["environment"],
            "aws_region": configuracao["aws_region"],
            "status": "IN_PROGRESS",
            "no_previous_release_history": True,
        }
        cliente_s3.put_object(
            Bucket=bucket_dados, Key=chave_marcador,
            Body=json.dumps(marcador, ensure_ascii=False).encode("utf-8"),
            ContentType="application/json",
        )
    elif marcador.get("status") != "IN_PROGRESS":
        marcador["status"] = "IN_PROGRESS"
        cliente_s3.put_object(
            Bucket=bucket_dados, Key=chave_marcador,
            Body=json.dumps(marcador, ensure_ascii=False).encode("utf-8"),
            ContentType="application/json",
        )
    for recurso in previa["to_import"]:
        registrar_resultado(
            linhas, "RECUPERACAO", "IMPORTING",
            f"{recurso['name']} ({recurso['address']}).",
        )
        if recurso.get("repair_import") is True:
            registrar_resultado(
                linhas, "RECUPERACAO", "REPAIRING_STATE",
                f"Removendo a referência incorreta de {recurso['address']} somente do estado Terraform.",
            )
            executar_comando(
                comando_terraform + [
                    "state", "rm", "-lock-timeout=60s", recurso["address"],
                ],
                check=True, env=ambiente,
            )
        executar_comando(
            comando_terraform + ["import", "-no-color", "-input=false", recurso["address"], recurso["id"]],
            check=True, env=ambiente,
        )
    DIRETORIO_BUILD.mkdir(parents=True, exist_ok=True)
    plano = DIRETORIO_BUILD / f"adocao-{configuracao['pipeline_id']}.tfplan"
    executar_comando(
        comando_terraform + ["plan", "-no-color", "-input=false", "-refresh=true", "-out=" + str(plano)],
        check=True, env=ambiente,
    )
    plano_json = json.loads(consultar_comando(
        comando_terraform + ["show", "-json", str(plano)], env=ambiente, text=True,
    ))
    mudancas = validar_plano_adocao(plano_json, previa)
    registrar_resultado(
        linhas, "RECUPERACAO", "PLAN_VALIDATED",
        "; ".join(mudancas) if len(mudancas) > 0 else "Estado e recursos já estão alinhados.",
    )
    marcador["status"] = "COMPLETE"
    marcador["completed_at_utc"] = datetime.now(timezone.utc).isoformat()
    cliente_s3.put_object(
        Bucket=bucket_dados, Key=chave_marcador,
        Body=json.dumps(marcador, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
    )


def validar_plano_adocao(plano_json: dict, previa: dict) -> list[str]:
    enderecos_criacao_permitidos = {
        "aws_s3_object.glue_script", "aws_s3_object.runtime_zip",
    }
    if previa["core_resources_found"] == 0:
        for recurso in previa["resources"]:
            if recurso["core"] is True:
                enderecos_criacao_permitidos.add(recurso["address"])
    enderecos_esperados = set(previa["expected_addresses"])
    mudancas = []
    bloqueios = []
    for mudanca in plano_json.get("resource_changes", []):
        endereco = mudanca["address"]
        acoes = mudanca["change"]["actions"]
        if acoes == ["no-op"]:
            continue
        mudancas.append(f"{endereco}: {'/'.join(acoes)}")
        if endereco not in enderecos_esperados:
            bloqueios.append(endereco + " não pertence ao conjunto esperado do pipeline")
        elif "delete" in acoes:
            bloqueios.append(endereco + " propõe exclusão ou substituição")
        elif "create" in acoes and endereco not in enderecos_criacao_permitidos:
            bloqueios.append(endereco + " propõe criação inesperada")
    if len(bloqueios) > 0:
        raise RuntimeError("Plano de adoção bloqueado: " + "; ".join(bloqueios) + ".")
    return mudancas


def diagnosticar_full(conexao, pipeline_id: str, ambiente: str = "dev") -> tuple[str, str] | None:
    conexao.commit()
    with conexao.cursor() as cursor:
        cursor.execute(
            "SELECT id, status FROM tb_bifrost_auditoria_resultado WHERE pipeline_id = %s "
            "AND environment = %s AND execution_mode = 'FULL' "
            "ORDER BY started_at DESC LIMIT 1",
            (pipeline_id, ambiente),
        )
        registro = cursor.fetchone()
        if registro is None:
            return None
        cursor.execute(
            "SELECT table_name, error_message FROM tb_bifrost_auditoria_resultado "
            "WHERE parent_execution_id = %s AND record_type = 'TABLE' AND status = 'FAILED' ORDER BY table_name LIMIT 5",
            (registro[0],),
        )
        falhas = cursor.fetchall()
    if len(falhas) == 0:
        return registro[1], "Falha estrutural; consulte os logs do Glue e a auditoria MySQL."
    detalhes = []
    for tabela, causa in falhas:
        detalhes.append(f"{tabela}: {causa or 'causa não registrada'}")
    return registro[1], "; ".join(detalhes)


def registrar_falha_execucao(cliente_stepfunctions, arn_execucao: str, componente: str, linhas: list) -> None:
    registrar_resultado(linhas, componente, "EXECUTION", arn_execucao)
    try:
        historico = cliente_stepfunctions.get_execution_history(
            executionArn=arn_execucao, reverseOrder=True, maxResults=100,
        )["events"]
    except (BotoCoreError, ClientError) as erro:
        registrar_resultado(
            linhas, componente, "DIAGNOSTIC_UNAVAILABLE",
            f"Não foi possível consultar o histórico da Step Functions: {type(erro).__name__}.",
        )
        return

    for indice, evento in enumerate(historico):
        if evento["type"] not in {"TaskFailed", "LambdaFunctionFailed"}:
            continue
        detalhes = evento.get("taskFailedEventDetails") or evento.get("lambdaFunctionFailedEventDetails") or {}
        etapa = "desconhecida"
        eventos_por_id = {registro["id"]: registro for registro in historico if "id" in registro}
        anterior_id = evento.get("previousEventId")
        while anterior_id in eventos_por_id:
            anterior = eventos_por_id[anterior_id]
            if anterior["type"] == "TaskStateEntered":
                etapa = anterior["stateEnteredEventDetails"]["name"]
                break
            anterior_id = anterior.get("previousEventId")
        erro_aws = detalhes.get("error", "Falha sem código informado")
        causa = detalhes.get("cause", "")
        try:
            causa_json = json.loads(causa)
            if isinstance(causa_json, dict):
                causa = causa_json.get("errorMessage", causa)
        except (TypeError, ValueError):
            pass
        causa = " ".join(str(causa).split())
        if re.search(r"password|passwd|credential|secret|token|authorization", causa, re.IGNORECASE):
            causa = "Detalhe omitido por conter possível credencial; consulte o histórico na AWS."
        registrar_resultado(
            linhas, componente, "ERROR", f"Etapa {etapa}; {erro_aws}: {causa[:400]}",
        )
        return

    registrar_resultado(
        linhas, componente, "ERROR", "A execução falhou; consulte o histórico da Step Functions pelo ARN acima.",
    )


def validar_migracao_regional(configuracao_anterior: dict, status_anterior: str) -> None:
    regiao_anterior = configuracao_anterior["aws_region"]
    if status_anterior != "DISABLED":
        raise ValueError(
            f"O pipeline ainda está {status_anterior} em {regiao_anterior}. "
            "Desative e remova a implantação anterior pelo rollback antes de mudar a região."
        )

    sessao_anterior = boto3.Session(region_name=regiao_anterior)
    cliente_s3 = sessao_anterior.client("s3")
    buckets_estado = [bucket_da_regiao(regiao_anterior)]
    if obrigatorio("STATE_BUCKET") not in buckets_estado:
        buckets_estado.append(obrigatorio("STATE_BUCKET"))
    for bucket_estado in buckets_estado:
        estado = ler_json_s3(cliente_s3, chave_estado(configuracao_anterior), bucket_estado)
        if estado is None:
            continue
        recursos_gerenciados = [
            recurso for recurso in estado.get("resources", [])
            if recurso.get("mode") == "managed" and len(recurso.get("instances", [])) > 0
        ]
        if len(recursos_gerenciados) > 0:
            raise ValueError(
                f"O pipeline ainda possui recursos no estado Terraform de {regiao_anterior}. "
                "Faça o rollback da implantação anterior antes de mudar a região."
            )

    try:
        validar_conflitos(sessao_anterior, configuracao_anterior, False)
    except RuntimeError as erro:
        raise ValueError(
            f"O pipeline ainda possui recursos AWS em {regiao_anterior}. "
            "Faça o rollback da implantação anterior antes de mudar a região."
        ) from erro


def validar_origem_publicacao(configuracao: dict, validacao_manual: bool) -> None:
    # Em dev, a validação manual permite publicar e testar sem deixar o pipeline ativo para execuções agendadas.
    if validacao_manual and configuracao.get("environment") != "dev":
        raise ValueError("A validação manual só é permitida em dev.")
    if configuracao.get("source", {}).get("type") not in {"postgres", "mysql"}:
        raise ValueError("O piloto aceita apenas PostgreSQL e MySQL como origem.")


def aplicar_padrao_fuso(configuracao: dict) -> None:
    if configuracao["source"].get("timezone") is None and configuracao["source"].get("timestamps_utc_confirmed") is True:
        configuracao["source"]["timezone"] = "UTC"


def validar_agenda_publicacao(configuracao: dict) -> None:
    if configuracao["source"].get("timezone") not in {"UTC", "America/Sao_Paulo"}:
        raise ValueError("Escolha UTC ou Brasília para as datas sem fuso da origem antes de publicar.")
    if configuracao.get("execution_mode") == "INCREMENTAL":
        selecao = configuracao.get("incremental_selection")
        if isinstance(selecao, list) is False or len(selecao) == 0:
            raise ValueError("Cadastro incremental sem seleção explícita; revise as tabelas antes de publicar.")
    if configuracao.get("schedule", {}).get("full_enabled") is not True:
        raise ValueError("O full diário é obrigatório.")


def aplicar_padroes_full(configuracao: dict):
    configuracao.setdefault("full", {
        "max_parallel_tables": 8,
        "jdbc_partitions": 2,
    })
    maximo_tabelas = configuracao["full"].get("max_parallel_tables")
    configuracao["full"].setdefault("worker_type", "G.1X")
    configuracao["full"].setdefault("timeout_minutes", 120)
    configuracao["full"].setdefault("row_count_tolerance_percent", 0.1)
    return maximo_tabelas


def validar_selecao_full(selecao_full) -> None:
    if selecao_full is not None:
        if isinstance(selecao_full, list) is False or len(selecao_full) == 0:
            raise ValueError("A seleção de tabelas do full deve ser uma lista não vazia de nomes.")
        for nome_tabela in selecao_full:
            if isinstance(nome_tabela, str) is False or nome_tabela == "":
                raise ValueError("A seleção de tabelas do full deve ser uma lista não vazia de nomes.")


def validar_capacidade_full(configuracao: dict, maximo_tabelas) -> None:
    timeout_full = configuracao["full"]["timeout_minutes"]
    if type(timeout_full) is not int or timeout_full < 1 or timeout_full > 240:
        raise ValueError("Timeout do Glue full deve estar entre 1 e 240 minutos.")
    worker = configuracao["full"]["worker_type"]
    tipos_basicos = ("G.1X", "G.2X", "G.4X", "G.8X")
    tipos_ampliados = ("G.12X", "G.16X", "R.1X", "R.2X", "R.4X", "R.8X")
    if worker not in tipos_basicos + tipos_ampliados:
        raise ValueError("Tipo de worker Glue inválido.")
    if worker in tipos_ampliados and configuracao["aws_region"] not in ("us-east-1", "us-west-2", "us-east-2", "eu-west-1", "eu-central-1", "eu-south-2", "ap-northeast-1", "sa-east-1"):
        raise ValueError("Tipo de worker Glue indisponível nesta região.")
    margem = configuracao["full"]["row_count_tolerance_percent"]
    if type(margem) not in (int, float) or not 0 <= margem <= 100:
        raise ValueError("A margem de contagem deve ser um percentual entre 0 e 100.")
    maximo_particoes = configuracao["full"].get("jdbc_partitions")
    if type(maximo_tabelas) is not int or maximo_tabelas < 1 or maximo_tabelas > 8:
        raise ValueError("full.max_parallel_tables deve estar entre 1 e 8.")
    if type(maximo_particoes) is not int or maximo_particoes < 1 or maximo_particoes > 2:
        raise ValueError("full.jdbc_partitions deve estar entre 1 e 2.")


def validar_identificador_e_raw(configuracao: dict, pipeline_id: str) -> None:
    if re.fullmatch(r"[a-z][a-z0-9_]{1,62}", pipeline_id) is None:
        raise ValueError("Identificador de pipeline inválido.")
    if configuracao["environment"] == "dev" and configuracao["destination"]["raw_dataset"].endswith(("_dev", "_test", "_sandbox")) is False:
        raise ValueError("O dataset RAW de desenvolvimento deve terminar em _dev, _test ou _sandbox.")


def validar_dataset_temporario(destino: dict) -> None:
    if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,1023}", destino.get("temp_dataset", "")) is None:
        raise ValueError("Dataset TEMP inválido.")
    if destino["raw_dataset"] == destino["temp_dataset"]:
        raise ValueError("Datasets RAW e TEMP devem ser diferentes.")


def validar_referencias_ambiente(configuracao: dict) -> None:
    origem = configuracao["source"]
    origens_configuradas = carregar_catalogo_ambiente()
    origem_autorizada = False
    for origem_catalogo in origens_configuradas.values():
        tipo_configurado = origem_catalogo["type"]
        if tipo_configurado == "supabase":
            tipo_configurado = "postgres"
        if (
            origem.get("secret_name") == origem_catalogo["secret_name"]
            and origem.get("secret_region") == origem_catalogo["secret_region"]
            and origem.get("type") == tipo_configurado
        ):
            origem_autorizada = True
    if origem_autorizada is False:
        raise ValueError("A origem selecionada não está no SOURCE_CATALOG do ambiente.")
    esperado = {
        "destination": {"project": "BQ_PROJECT", "location": "BQ_LOCATION"},
        "control": {"mysql_secret": "CONTROL_SECRET", "mysql_secret_region": "CONTROL_SECRET_REGION", "mysql_database": "CONTROL_DATABASE"},
        "bigquery": {"credentials_secret": "BQ_SECRET"},
    }
    for secao, campos in esperado.items():
        for campo, variavel in campos.items():
            if configuracao[secao].get(campo) != obrigatorio(variavel):
                raise ValueError(f"Cadastro diverge do ambiente: {secao}.{campo}")
    infraestrutura_regional = rede(configuracao["aws_region"])
    if configuracao["bigquery"].get("credentials_secret_region") != infraestrutura_regional["bigquery_secret_region"]:
        raise ValueError("Cadastro diverge da região configurada para o segredo BigQuery.")


def publicar_pipeline(
    configuracao: dict,
    executar_full: bool,
    linhas: list,
    adotar_existentes: bool = False,
    validacao_manual: bool = False,
) -> None:
    # 01 — Validar configurações do pipeline
    dados_publicacao = preparar_configuracao_publicacao(configuracao, validacao_manual)
    pipeline_id = dados_publicacao["pipeline_id"]
    regiao_aws = dados_publicacao["regiao_aws"]
    bucket_dados = dados_publicacao["bucket_dados"]
    infraestrutura = dados_publicacao["infraestrutura"]
    caminho_glue = dados_publicacao["caminho_glue"]
    selecao_full = dados_publicacao["selecao_full"]
    timeout_full = dados_publicacao["timeout_full"]

    # 02 — Conectar à AWS e consultar secrets
    acesso_aws = conectar_aws_publicacao(
        configuracao, regiao_aws, bucket_dados, infraestrutura, linhas
    )
    sessao = acesso_aws["sessao"]
    conta = acesso_aws["conta"]
    segredo_origem = acesso_aws["segredo_origem"]
    segredo_bigquery = acesso_aws["segredo_bigquery"]
    segredo_controle = acesso_aws["segredo_controle"]
    usuario = segredo_controle.get("username")
    if usuario is None:
        usuario = segredo_controle["user"]

    def abrir_conexao_controle():
        return pymysql.connect(
            host=segredo_controle["host"],
            port=int(segredo_controle.get("port", 3306)),
            user=usuario,
            password=segredo_controle["password"],
            database=configuracao["control"]["mysql_database"],
            connect_timeout=10,
            read_timeout=60,
            write_timeout=60,
            autocommit=False,
        )

    # 03 — Conectar ao MySQL de controle
    conexao = abrir_conexao_controle()
    tentativa = None
    monitor_tentativa = None
    try:
        medir_chamada("Schema MySQL de controle", validar_schema_controle, conexao, configuracao, linhas)
        configuracao_registrada, mudanca_regiao, mudanca_fuso = medir_chamada(
            "Cadastro e locks no MySQL",
            validar_cadastro_anterior,
            conexao,
            configuracao,
            pipeline_id,
            executar_full,
            regiao_aws,
            linhas,
        )

        # 04 — Descobrir tabelas da origem
        conexao_descoberta = conexao
        conexao = None
        tabelas = medir_chamada(
            "Descoberta da origem e auditoria",
            descobrir_e_auditar,
            conexao_descoberta,
            configuracao,
            segredo_origem,
            abrir_conexao_controle,
        )
        validar_leitura_da_origem(sessao, configuracao, pipeline_id, tabelas, linhas)
        configuracao["tables"] = tabelas
        configuracao["storage"] = {
            "bucket": bucket_dados,
            "config_key": f"bifrost/{configuracao['environment']}/{pipeline_id}/implantacao/configuracao-publicada.json",
        }
        garantir_arn_stepfunctions(configuracao, conta)
        registrar_resultado(
            linhas,
            configuracao["source"]["type"].upper(),
            "VALIDATED",
            f"{len(tabelas)} tabelas em {configuracao['source']['schema']}.",
        )
        nome_conexao_glue = medir_chamada(
            "Conexão Glue", validar_glue_compartilhado, sessao, configuracao, infraestrutura
        )
        registrar_resultado(linhas, "GLUE_NETWORK", "VALIDATED", f"Conexão compartilhada {nome_conexao_glue}.")

        # 05 — Validar destinos BigQuery
        cliente_bigquery = bigquery.Client(
            project=configuracao["destination"]["project"],
            credentials=criar_credencial_bigquery(segredo_bigquery),
            location=configuracao["destination"]["location"],
        )
        medir_chamada(
            "Prévia BigQuery",
            verificar_datasets_bigquery,
            cliente_bigquery,
            configuracao["destination"]["project"],
            (
                configuracao["destination"]["raw_dataset"],
                configuracao["destination"]["temp_dataset"],
            ),
            configuracao["destination"]["location"],
            linhas,
        )

        medir_chamada("Normalização dos tipos MySQL", normalizar_tipos_mysql, configuracao, linhas)

        cliente_s3, regiao_bucket, chave_estado, estado_existente, chave_marcador_adocao, previa_adocao = (
            medir_chamada(
                "Inventário e estado remoto",
                consultar_estado_publicacao,
                sessao,
                configuracao,
                bucket_dados,
                pipeline_id,
                regiao_aws,
            )
        )

        # 06 — Preparar arquivos e inicializar Terraform
        terraform_pipeline = preparar_terraform_pipeline(
            configuracao,
            regiao_aws,
            infraestrutura,
            nome_conexao_glue,
            caminho_glue,
            pipeline_id,
            chave_estado,
            bucket_dados,
            regiao_bucket,
            linhas,
        )
        arquivo_zip = terraform_pipeline["arquivo_zip"]
        ambiente = terraform_pipeline["ambiente"]
        comando_terraform = terraform_pipeline["comando_terraform"]
        if previa_adocao["required"] is True and adotar_existentes is False:
            raise AdocaoNecessaria(previa_adocao)
        if adotar_existentes is True and previa_adocao["required"] is False:
            raise RuntimeError(
                "Os recursos mudaram desde a prévia de recuperação. "
                "Revise novamente o inventário antes de publicar."
            )
        if previa_adocao["required"] is False:
            medir_chamada("Conflitos de recursos AWS", validar_conflitos, sessao, configuracao, estado_existente)
        release_anterior = verificar_release_anterior(
            sessao,
            configuracao,
            cliente_s3,
            bucket_dados,
            executar_full,
            abrir_conexao_controle,
            configuracao_registrada,
        )
        release_id = release_anterior["release_id"]
        configuracao_preexistente = release_anterior["configuracao_preexistente"]

        # 07 — Registrar tentativa e preparar recuperação
        tentativa = iniciar_tentativa(
            cliente_s3,
            bucket_dados,
            configuracao,
            release_id,
            conta,
            primeira_comprovada=(estado_existente is False and previa_adocao["required"] is False),
            configuracao_preexistente=configuracao_preexistente,
        )
        release_confirmada = versao_atual(sessao, configuracao)
        id_confirmado = None
        if release_confirmada is not None:
            id_confirmado = release_confirmada["release_id"]
        if id_confirmado != release_id:
            concluir_tentativa(cliente_s3, bucket_dados, configuracao, tentativa)
            tentativa = None
            raise RuntimeError("Release ativa mudou durante a preparação; tente novamente.")
        atualizar_tentativa(cliente_s3, bucket_dados, configuracao, tentativa, "ALTERACOES", "RUNNING")
        monitor_tentativa = MonitorTentativa(cliente_s3, bucket_dados, configuracao, tentativa)
        monitor_tentativa.iniciar()
        if previa_adocao["required"] is True:
            preparar_importacao_estado(
                configuracao,
                previa_adocao,
                ambiente,
                comando_terraform,
                cliente_s3,
                bucket_dados,
                chave_marcador_adocao,
                linhas,
            )
        medir_chamada("Validação da stack regional", validar_stack_regional_existente, sessao, configuracao)
        registrar_resultado(
            linhas, "TERRAFORM_REGIONAL", "VALIDATED", "Sem conflitos na stack regional compartilhada."
        )
        # Prepara os datasets e a retenção e registra o pipeline como pendente.
        medir_chamada("Preparação BigQuery", garantir_datasets_bigquery, cliente_bigquery, configuracao, linhas)
        medir_chamada(
            "Retenção S3", garantir_retencao_dados, sessao.client("s3", region_name=regiao_bucket), configuracao
        )
        conexao = abrir_conexao_controle()
        medir_chamada(
            "Cadastro pendente no MySQL",
            registrar_pipeline_pendente,
            conexao,
            configuracao,
            pipeline_id,
            executar_full,
            configuracao_registrada,
            mudanca_regiao,
            mudanca_fuso,
        )
        conexao.commit()
        conexao.close()
        conexao = None
        conferir_propriedade(cliente_s3, bucket_dados, configuracao, tentativa)
        if validacao_manual:
            estado_agenda_pendente = estado_agenda_atual(sessao, configuracao)
        else:
            estado_agenda_pendente = medir_chamada(
                "Sincronização da agenda regional", sincronizar_agenda_regional, sessao, configuracao
            )
        registrar_resultado(
            linhas,
            "PIPELINE",
            "PENDING",
            f"Configuração registrada no MySQL; agenda regional {estado_agenda_pendente}.",
        )

        # 08 — Sincronizar permissões IAM antes de criar os recursos
        cache_iam = {}
        sincronizar_iam_publicacao(sessao, configuracao, cache_iam, linhas, inicial=True)

        # Trata, quando necessário, a migração dos recursos IAM antigos do pipeline.
        if estado_existente:
            migrar_recursos_compartilhados(comando_terraform, ambiente, linhas)

        # 09 — Preparar infraestrutura regional e imagens ECR
        infraestrutura_regional = preparar_imagens_e_stack_regional(
            sessao,
            configuracao,
            comando_terraform,
            ambiente,
            conta,
            regiao_aws,
            pipeline_id,
            cliente_s3,
            bucket_dados,
            tentativa,
            linhas,
        )
        ambiente_regional = infraestrutura_regional["ambiente_regional"]
        comando_regional = infraestrutura_regional["comando_regional"]
        imagem_regional_digest = infraestrutura_regional["imagem_regional_digest"]
        # Reconfere o IAM após preparar a infraestrutura e reutiliza o resultado quando possível.
        sincronizar_iam_publicacao(sessao, configuracao, cache_iam, linhas, inicial=False)

        # 10 — Publicar configuração no S3
        conferir_propriedade(cliente_s3, bucket_dados, configuracao, tentativa)
        medir_chamada(
            "Gravação da configuração no S3",
            publicar_configuracao_s3,
            cliente_s3,
            bucket_dados,
            configuracao,
            tentativa,
        )

        # 11 — Publicar objetos do pipeline em infra/aws/main.tf
        # Lambda extract, Lambda load, Lambda control, Glue full e Step Functions pipeline.
        arn_fluxo_publicado = publicar_objetos_pipeline(
            comando_terraform,
            ambiente,
            cliente_s3,
            bucket_dados,
            configuracao,
            tentativa,
            linhas,
        )

        # 12 — Validar execução full ou conferir o full anterior
        glue = sessao.client("glue")  # noqa: F841 - preserva a inicialização original
        nome_glue = f"bifrost-{pipeline_id.replace('_', '-')}-full-{configuracao['environment']}"  # noqa: F841
        conexao = abrir_conexao_controle()
        with conexao.cursor() as cursor:
            cursor.execute(
                "SELECT last_full_at FROM tb_bifrost_controle_pipeline WHERE pipeline_id = %s AND environment = %s",
                (pipeline_id, configuracao["environment"]),
            )
            ultimo_full = cursor.fetchone()[0]
        if executar_full:
            conexao.close()
            conexao = None
            conferir_propriedade(cliente_s3, bucket_dados, configuracao, tentativa)
            stepfunctions_full, execucao_full, estado, inicio_espera = medir_chamada(
                "Step Functions full",
                executar_e_aguardar_full,
                sessao,
                arn_fluxo_publicado,
                pipeline_id,
                timeout_full,
            )
            if estado != "SUCCEEDED":
                conexao = abrir_conexao_controle()
                diagnostico = diagnosticar_full(conexao, pipeline_id, configuracao["environment"])
                if diagnostico is not None:
                    registrar_resultado(linhas, "FULL", diagnostico[0], diagnostico[1])
                registrar_falha_execucao(stepfunctions_full, execucao_full["executionArn"], "FULL", linhas)
                raise ValidacaoPublicacaoFalhou(
                    f"Full inicial não validado; Step Functions terminou em {estado}. "
                    "Pipeline permanece PENDING e agenda não será habilitada."
                )
            conexao = abrir_conexao_controle()
            # Encerra a leitura anterior para enxergar o commit feito pelo Glue.
            conexao.commit()
            validar_resultado_full(
                conexao,
                configuracao,
                pipeline_id,
                mudanca_fuso,
                tabelas,
                selecao_full,
                cliente_s3,
                bucket_dados,
                cliente_bigquery,
                inicio_espera,
                linhas,
            )
            ultimo_full = True

        # Exige um full válido anterior para continuar sem uma nova carga completa.
        if ultimo_full is None:
            registrar_resultado(
                linhas,
                "PIPELINE",
                "PENDING",
                "Full inicial ainda não validado; o despachante regional ignora este pipeline.",
            )
            conferir_propriedade(cliente_s3, bucket_dados, configuracao, tentativa)
            retrato = medir_chamada("Retrato do MySQL", retrato_controle, conexao, configuracao)
            conexao.close()
            conexao = None
            versao = medir_chamada(
                "Gravação da release",
                guardar_versao,
                sessao,
                configuracao,
                ambiente["TF_VAR_image_uri"],
                caminho_glue.read_bytes(),
                arquivo_zip.read_bytes(),
                pipeline_status="PENDING",
                controle=retrato,
            )
            registrar_resultado(linhas, "RELEASE", "SAVED", versao["release_id"])
            concluir_tentativa(cliente_s3, bucket_dados, configuracao, tentativa)
            tentativa = None
            return

        # 13 — Validar execução incremental
        if configuracao["execution_mode"] == "INCREMENTAL":
            conexao.close()
            conexao = None
            conferir_propriedade(cliente_s3, bucket_dados, configuracao, tentativa)
            executar_e_validar_incremental(sessao, arn_fluxo_publicado, pipeline_id, linhas)

        # 14 — Habilitar pipeline e sincronizar agendamento
        if conexao is None:
            conexao = abrir_conexao_controle()
        conferir_propriedade(cliente_s3, bucket_dados, configuracao, tentativa)
        status_final = "ENABLED"
        if validacao_manual:
            status_final = "DISABLED"
        with conexao.cursor() as cursor:
            cursor.execute(
                "UPDATE tb_bifrost_controle_pipeline SET status = %s, updated_at = UTC_TIMESTAMP(6) "
                "WHERE pipeline_id = %s AND environment = %s",
                (status_final, pipeline_id, configuracao["environment"]),
            )
        conexao.commit()
        conexao.close()
        conexao = None
        finalizar_agenda_regional(
            sessao,
            configuracao,
            validacao_manual,
            ambiente_regional,
            comando_regional,
            imagem_regional_digest,
            regiao_aws,
            linhas,
        )

        # 15 — Finalizar publicação e registrar release
        conferir_propriedade(cliente_s3, bucket_dados, configuracao, tentativa)
        conexao = abrir_conexao_controle()
        retrato = medir_chamada("Retrato do MySQL", retrato_controle, conexao, configuracao)
        conexao.close()
        conexao = None
        versao = medir_chamada(
            "Gravação da release",
            guardar_versao,
            sessao,
            configuracao,
            ambiente["TF_VAR_image_uri"],
            caminho_glue.read_bytes(),
            arquivo_zip.read_bytes(),
            controle=retrato,
        )
        registrar_resultado(linhas, "RELEASE", "SAVED", versao["release_id"])
        concluir_tentativa(cliente_s3, bucket_dados, configuracao, tentativa)
        tentativa = None
    except Exception:
        if conexao is not None:
            conexao.close()
            conexao = None
        if tentativa is not None:
            try:
                if monitor_tentativa is not None:
                    monitor_tentativa.encerrar()
                atualizar_tentativa(
                    cliente_s3,
                    bucket_dados,
                    configuracao,
                    tentativa,
                    "FALHOU",
                    "FAILED",
                    estado_esperado=tentativa["status"],
                )
                medir_chamada("Recuperação da publicação", recuperar_tentativa_confirmada, configuracao)
            except Exception as erro_recuperacao:
                print(f"RECUPERACAO: PENDING — {type(erro_recuperacao).__name__}: {erro_recuperacao}", flush=True)
        raise
    finally:
        if monitor_tentativa is not None:
            monitor_tentativa.encerrar()
        if conexao is not None:
            conexao.close()


def preparar_configuracao_publicacao(configuracao, validacao_manual) -> dict:
    # Validar origem, fuso e agenda
    validar_origem_publicacao(configuracao, validacao_manual)
    aplicar_padrao_fuso(configuracao)
    validar_agenda_publicacao(configuracao)

    # Conferir o Terraform e o script do Glue
    if TERRAFORM.is_file() is False:
        raise FileNotFoundError(f"Terraform não encontrado: {TERRAFORM}")

    caminho_glue = DIRETORIO_RUNTIME / "glue" / "glue_entry.py"
    if caminho_glue.is_file() is False:
        raise FileNotFoundError(f"Script Glue não encontrado no pacote: {caminho_glue}")

    # Validar ambiente e região AWS
    if configuracao["environment"] not in {"dev", "prod"}:
        raise ValueError("Ambiente deve ser dev ou prod.")

    regiao_aws = configuracao["aws_region"]
    bucket_dados = bucket_da_regiao(regiao_aws)
    if re.fullmatch(r"[a-z]{2}(?:-gov)?-[a-z]+(?:-[a-z]+)?-[0-9]+", regiao_aws) is None:
        raise ValueError("Código de região AWS inválido.")

    infraestrutura = rede(regiao_aws)
    validar_referencias_ambiente(configuracao)

    # Preparar a seleção e a capacidade do full
    maximo_tabelas = aplicar_padroes_full(configuracao)
    selecao_full = configuracao["full"].get("table_selection")
    validar_selecao_full(selecao_full)
    timeout_full = configuracao["full"]["timeout_minutes"]
    validar_capacidade_full(configuracao, maximo_tabelas)

    # Registrar a infraestrutura regional na configuração
    configuracao["infrastructure"] = {
        "vpc_id": infraestrutura["vpc_id"],
        "subnet_id": infraestrutura["subnet_id"],
        "security_group_id": infraestrutura["security_group_id"],
        "artifacts_bucket": infraestrutura["artifacts_bucket"],
        "glue_network_connection": infraestrutura["glue_network_connection"],
        "bigquery_connection": infraestrutura["bigquery_connection"],
    }

    # Validar o identificador e os datasets do BigQuery
    pipeline_id = configuracao["pipeline_id"]
    validar_identificador_e_raw(configuracao, pipeline_id)
    validar_dataset_temporario(configuracao["destination"])

    return {
        "pipeline_id": pipeline_id,
        "regiao_aws": regiao_aws,
        "bucket_dados": bucket_dados,
        "infraestrutura": infraestrutura,
        "caminho_glue": caminho_glue,
        "selecao_full": selecao_full,
        "timeout_full": timeout_full,
    }


def conectar_aws_publicacao(configuracao, regiao_aws, bucket_dados, infraestrutura, linhas) -> dict:
    sessao = boto3.Session(region_name=regiao_aws)
    identidade = sessao.client("sts").get_caller_identity()
    conta = identidade["Account"]
    validar_conta_aws(conta, "A conta AWS ativa não corresponde à conta permitida para o piloto.")
    verificar_tentativa_pendente(sessao.client("s3"), bucket_dados, configuracao)
    registrar_resultado(linhas, "AWS", "VALIDATED", f"Conta {conta}; {regiao_aws}")
    medir_chamada("Rede AWS", validar_infraestrutura_regional, sessao, infraestrutura, regiao_aws)
    medir_chamada("Bucket regional", validar_bucket_regional, sessao, regiao_aws)
    segredo_origem = medir_chamada(
        "Secrets Manager",
        buscar_secret_json,
        sessao,
        configuracao["source"]["secret_name"],
        configuracao["source"]["secret_region"],
    )
    if secret_compativel_com_tipo(segredo_origem, configuracao["source"]["type"]) is False:
        raise ValueError(
            "Secret da origem incompleto ou incompatível. São obrigatórios host, porta válida, "
            "usuário e senha; revise a origem antes de publicar."
        )
    segredo_bigquery = medir_chamada(
        "Secrets Manager",
        buscar_secret_json,
        sessao,
        configuracao["bigquery"]["credentials_secret"],
        configuracao["bigquery"]["credentials_secret_region"],
    )
    segredo_controle = medir_chamada(
        "Secrets Manager",
        buscar_secret_json,
        sessao,
        configuracao["control"]["mysql_secret"],
        configuracao["control"]["mysql_secret_region"],
    )
    return {
        "sessao": sessao,
        "conta": conta,
        "segredo_origem": segredo_origem,
        "segredo_bigquery": segredo_bigquery,
        "segredo_controle": segredo_controle,
    }


def validar_leitura_da_origem(sessao, configuracao, pipeline_id, tabelas, linhas):
    if all(tabela.get("readable", True) is False for tabela in tabelas):
        nomes = [tabela["name"] for tabela in tabelas]
        topico = os.environ.get("TF_VAR_sns_topic_arn", "").strip()
        if topico != "":
            try:
                sessao.client("sns", region_name=topico.split(":")[3]).publish(
                    TopicArn=topico,
                    Subject=f"[BIFROST][{configuracao['environment']}][WARNING] ORIGEM"[:100],
                    Message="\n".join(
                        [
                            f"Pipeline: {pipeline_id}",
                            f"Ambiente: {configuracao['environment']}",
                            "Resultado: publicação bloqueada; nenhuma tabela possui leitura permitida.",
                            "Tabelas sem leitura:",
                        ]
                        + [f"- {nome}" for nome in nomes]
                    ),
                )
            except Exception:
                registrar_resultado(
                    linhas, "SNS", "WARNING", "Não foi possível enviar o aviso de tabelas sem leitura."
                )
        raise RuntimeError("Nenhuma tabela do schema possui permissão de leitura; publicação bloqueada.")
    for tabela in tabelas:
        if tabela.get("readable") is False:
            registrar_resultado(
                linhas, f"TABELA {tabela['name']}", "WARNING", "Sem permissão de leitura na origem; será ignorada."
            )
        elif tabela["incremental_status"] == "SKIPPED":
            registrar_resultado(linhas, f"TABELA {tabela['name']}", "FULL_ONLY", tabela["incremental_reason"])


def preparar_terraform_pipeline(
    configuracao,
    regiao_aws,
    infraestrutura,
    nome_conexao_glue,
    caminho_glue,
    pipeline_id,
    chave_estado,
    bucket_dados,
    regiao_bucket,
    linhas,
) -> dict:
    arquivo_zip = medir_chamada(
        "Arquivo de runtime", criar_arquivo_runtime, pipeline_id, configuracao["environment"]
    )
    ambiente = criar_ambiente_terraform(
        configuracao,
        regiao_aws,
        infraestrutura,
        nome_conexao_glue,
        arquivo_zip,
        caminho_glue,
    )
    diretorio_infra = diretorio_terraform(DIRETORIO_PROJETO, "pipeline", chave_estado)
    comando_terraform = [str(TERRAFORM), "-chdir=" + str(diretorio_infra)]
    registrar_resultado(linhas, "TERRAFORM", "RUNNING", "Preparando o backend e o provider AWS.")
    executar_comando(
        comando_terraform
        + [
            "init",
            "-no-color",
            "-input=false",
            "-reconfigure",
            "-backend-config=bucket=" + bucket_dados,
            "-backend-config=key=" + chave_estado,
            "-backend-config=region=" + regiao_bucket,
            "-backend-config=use_lockfile=true",
        ],
        check=True,
        env=ambiente,
    )
    return {
        "arquivo_zip": arquivo_zip,
        "ambiente": ambiente,
        "comando_terraform": comando_terraform,
    }


def verificar_release_anterior(
    sessao,
    configuracao,
    cliente_s3,
    bucket_dados,
    executar_full,
    abrir_conexao_controle,
    configuracao_registrada,
) -> dict:
    release_ativa = versao_atual(sessao, configuracao)
    release_id = None
    if release_ativa is not None:
        release_id = release_ativa["release_id"]
    configuracao_preexistente = True
    try:
        cliente_s3.head_object(Bucket=bucket_dados, Key=configuracao["storage"]["config_key"])
    except ClientError as erro:
        if erro.response["Error"]["Code"] not in {"NoSuchKey", "404", "NotFound"}:
            raise
        configuracao_preexistente = False
    if executar_full is False:
        conexao_previa = abrir_conexao_controle()
        try:
            registrar_cadastro(
                conexao_previa,
                configuracao,
                executar_full,
                configuracao_registrada,
                somente_validar=True,
            )
        finally:
            conexao_previa.close()
    return {
        "release_id": release_id,
        "configuracao_preexistente": configuracao_preexistente,
    }


def sincronizar_iam_publicacao(sessao, configuracao, cache_iam, linhas, *, inicial: bool):
    inicio_iam = time.monotonic()
    papeis = medir_chamada(
        "Permissões IAM compartilhadas",
        sincronizar_papeis_compartilhados,
        sessao,
        configuracao,
        preparar_despachante_regional=True,
        cache_publicacao=cache_iam,
    )
    if inicial:
        for servico, arn in papeis.items():
            registrar_resultado(linhas, "IAM_" + servico.upper(), "VALIDATED", f"Papel compartilhado {arn}.")
        registrar_resultado(
            linhas, "IAM", "READY", f"Permissões iniciais conferidas em {time.monotonic() - inicio_iam:.1f}s."
        )
    else:
        registrar_resultado(
            linhas, "IAM", "APPLIED", f"Permissões definitivas em {time.monotonic() - inicio_iam:.1f}s."
        )


def migrar_recursos_compartilhados(comando_terraform, ambiente, linhas):
    recursos_estado = consultar_comando(
        comando_terraform + ["state", "list"],
        env=ambiente,
        text=True,
    ).splitlines()
    recurso_lifecycle_antigo = "aws_s3_bucket_lifecycle_configuration.data"
    if recurso_lifecycle_antigo in recursos_estado:
        executar_comando(
            comando_terraform + ["state", "rm", recurso_lifecycle_antigo],
            check=True,
            env=ambiente,
        )
    recursos_iam_antigos = {
        "aws_iam_role.lambda",
        "aws_iam_role.glue",
        "aws_iam_role_policy.lambda",
        "aws_iam_role_policy.glue",
        "aws_iam_role_policy_attachment.lambda_vpc",
        "aws_iam_role_policy_attachment.glue_service",
        "aws_glue_connection.network",
    }
    if len(recursos_iam_antigos.intersection(recursos_estado)) > 0:
        registrar_resultado(
            linhas, "TERRAFORM", "RUNNING", "Migrando Glue e Lambdas para recursos compartilhados."
        )
        executar_comando(
            comando_terraform
            + [
                "apply",
                "-no-color",
                "-auto-approve",
                "-input=false",
                "-target=aws_glue_job.full",
                "-target=aws_lambda_function.extract",
                "-target=aws_lambda_function.load",
                "-target=aws_lambda_function.control",
            ],
            check=True,
            env=ambiente,
        )


def preparar_imagens_e_stack_regional(
    sessao,
    configuracao,
    comando_terraform,
    ambiente,
    conta,
    regiao_aws,
    pipeline_id,
    cliente_s3,
    bucket_dados,
    tentativa,
    linhas,
) -> dict:
    registrar_resultado(linhas, "TERRAFORM", "RUNNING", "Criando ou conferindo o repositório ECR.")
    conferir_propriedade(cliente_s3, bucket_dados, configuracao, tentativa)
    executar_comando(
        comando_terraform
        + [
            "apply",
            "-no-color",
            "-auto-approve",
            "-input=false",
            "-target=aws_ecr_repository_policy.lambda_runtime",
        ],
        check=True,
        env=ambiente,
    )
    ecr = sessao.client("ecr")
    repositorio = f"bifrost-{pipeline_id.replace('_', '-')}-runtime-{configuracao['environment']}"
    uri_repositorio = f"{conta}.dkr.ecr.{regiao_aws}.amazonaws.com/{repositorio}"
    registrar_resultado(linhas, "TERRAFORM_REGIONAL", "RUNNING", "Preparando a stack compartilhada da região.")
    inicio_preparacao_regional = time.monotonic()
    conferir_propriedade(cliente_s3, bucket_dados, configuracao, tentativa)
    ambiente_regional, comando_regional, url_regional = medir_chamada(
        "Preparação da stack regional", preparar_stack_regional, sessao, configuracao
    )
    registrar_resultado(
        linhas,
        "TERRAFORM_REGIONAL",
        "READY",
        f"Backend e repositório preparados em {time.monotonic() - inicio_preparacao_regional:.1f}s.",
    )
    conferir_tentativa = partial(conferir_propriedade, cliente_s3, bucket_dados, configuracao, tentativa)
    imagens = medir_chamada(
        "Imagens ECR",
        publicar_imagens_runtime,
        ecr,
        (uri_repositorio,),
        conferir_tentativa,
        linhas,
        repositorio_cache=url_regional,
    )
    imagens_regionais = medir_chamada(
        "Imagens ECR",
        publicar_imagens_runtime,
        ecr,
        (url_regional,),
        conferir_tentativa,
        linhas,
        despachante=True,
    )
    ambiente["TF_VAR_image_uri"] = imagens[uri_repositorio]
    imagem_regional_digest = imagens_regionais[url_regional]
    estado_agenda = estado_agenda_atual(sessao, configuracao)
    conferir_propriedade(cliente_s3, bucket_dados, configuracao, tentativa)
    inicio_regional = time.monotonic()
    medir_chamada(
        "Aplicação da stack regional",
        aplicar_stack_regional,
        configuracao,
        ambiente_regional,
        comando_regional,
        imagem_regional_digest,
        estado_agenda,
    )
    conferir_propriedade(cliente_s3, bucket_dados, configuracao, tentativa)
    nome_agenda_publicada = verificar_agenda_publicada(sessao, configuracao, estado_agenda)
    registrar_resultado(
        linhas,
        "TERRAFORM_REGIONAL",
        "APPLIED",
        f"Agenda {nome_agenda_publicada} em {regiao_aws}, estado {estado_agenda}. "
        f"Aplicação em {time.monotonic() - inicio_regional:.1f}s.",
    )
    return {
        "ambiente_regional": ambiente_regional,
        "comando_regional": comando_regional,
        "imagem_regional_digest": imagem_regional_digest,
    }


def publicar_objetos_pipeline(
    comando_terraform,
    ambiente,
    cliente_s3,
    bucket_dados,
    configuracao,
    tentativa,
    linhas,
):
    registrar_resultado(
        linhas, "TERRAFORM", "RUNNING", "Publicando o pipeline como PENDING; o despachante ainda não o seleciona."
    )
    conferir_propriedade(cliente_s3, bucket_dados, configuracao, tentativa)
    inicio_terraform = time.monotonic()
    executar_comando(
        comando_terraform + ["apply", "-no-color", "-auto-approve", "-input=false"], check=True, env=ambiente
    )
    registrar_resultado(
        linhas,
        "TERRAFORM",
        "APPLIED",
        f"Lambdas, Glue e Step Functions individuais publicados em {time.monotonic() - inicio_terraform:.1f}s.",
    )
    # Confere a Step Functions publicada e consulta o último full registrado.
    arn_fluxo_publicado = consultar_comando(
        comando_terraform + ["output", "-raw", "state_machine_arn"],
        env=ambiente,
        text=True,
    ).strip()
    if arn_fluxo_publicado != configuracao["orchestration"]["state_machine_arn"]:
        raise RuntimeError("ARN da Step Functions publicado difere do cadastrado no MySQL.")
    return arn_fluxo_publicado


def validar_resultado_full(
    conexao,
    configuracao,
    pipeline_id,
    mudanca_fuso,
    tabelas,
    selecao_full,
    cliente_s3,
    bucket_dados,
    cliente_bigquery,
    inicio_espera,
    linhas,
):
    registro_full, tabelas_vazias, tabelas_sem_leitura, resultados_full = medir_chamada(
        "Auditoria do full",
        consultar_auditoria_full,
        conexao,
        pipeline_id,
        configuracao,
    )
    if registro_full is None or registro_full[1] != "SUCCESS":
        diagnostico = diagnosticar_full(conexao, pipeline_id, configuracao["environment"])
        if diagnostico is not None:
            registrar_resultado(linhas, "FULL", diagnostico[0], diagnostico[1])
        raise ValidacaoPublicacaoFalhou("Full inicial não alcançou SUCCESS; pipeline permanece PENDING.")
    if mudanca_fuso:
        incrementais = {tabela["name"] for tabela in tabelas if tabela["incremental_status"] == "ELIGIBLE"}
        if selecao_full is not None:
            nao_reconstruidas = incrementais - set(selecao_full)
            if len(nao_reconstruidas) > 0:
                raise ValidacaoPublicacaoFalhou(
                    "Mudança de fuso requer full para todas as incrementais: "
                    + ", ".join(sorted(nao_reconstruidas))
                )
        pendentes = incrementais.intersection(tabelas_vazias + tabelas_sem_leitura)
        if len(pendentes) > 0:
            raise ValidacaoPublicacaoFalhou(
                "Mudança de fuso requer full validado para todas as tabelas incrementais: "
                + ", ".join(sorted(pendentes))
                + ". Pipeline permanece PENDING."
            )
        configuracao["source"].pop("timezone_rebuild_required", None)
        cliente_s3.put_object(
            Bucket=bucket_dados,
            Key=configuracao["storage"]["config_key"],
            Body=json.dumps(configuracao, ensure_ascii=False).encode("utf-8"),
            ContentType="application/json",
        )
        with conexao.cursor() as cursor:
            cursor.execute(
                "UPDATE tb_bifrost_controle_pipeline SET configuration_json = %s "
                "WHERE pipeline_id = %s AND environment = %s",
                (json.dumps(configuracao), pipeline_id, configuracao["environment"]),
            )
        conexao.commit()
    if len(tabelas_vazias) > 0:
        registrar_resultado(
            linhas,
            "GLUE_FULL",
            "WARNING",
            "Origem vazia; RAW preservada ou criada vazia: " + ", ".join(tabelas_vazias) + ".",
        )
    if len(tabelas_sem_leitura) > 0:
        registrar_resultado(
            linhas, "GLUE_FULL", "WARNING", "Sem permissão de leitura: " + ", ".join(tabelas_sem_leitura) + "."
        )
    quantidade_valida = medir_chamada(
        "Validação das tabelas RAW",
        validar_raws_do_full,
        cliente_bigquery,
        configuracao["destination"],
        tabelas,
        selecao_full,
        resultados_full,
    )
    registrar_resultado(
        linhas,
        "GLUE_FULL",
        "VALIDATED",
        f"{quantidade_valida} tabelas RAW presentes. Validação em {time.monotonic() - inicio_espera:.1f}s.",
    )


def executar_e_validar_incremental(sessao, arn_fluxo_publicado, pipeline_id, linhas):
    entrada = json.dumps({"pipeline_id": pipeline_id, "mode": "INCREMENTAL"})
    stepfunctions = sessao.client("stepfunctions")
    with medir_etapa("Step Functions incremental"):
        execucao = stepfunctions.start_execution(stateMachineArn=arn_fluxo_publicado, input=entrada)
        inicio_espera = time.monotonic()
        while True:
            estado_fluxo = stepfunctions.describe_execution(executionArn=execucao["executionArn"])["status"]
            if estado_fluxo in {"SUCCEEDED", "FAILED", "TIMED_OUT", "ABORTED"}:
                break
            if time.monotonic() - inicio_espera > 7500:
                raise TimeoutError("Teste incremental não terminou no prazo.")
            time.sleep(20)
        if estado_fluxo != "SUCCEEDED":
            registrar_falha_execucao(stepfunctions, execucao["executionArn"], "INCREMENTAL", linhas)
            raise ValidacaoPublicacaoFalhou(
                f"Teste incremental terminou em {estado_fluxo}; pipeline permanece PENDING."
            )
    ignoradas = medir_chamada(
        "Conferência do histórico incremental",
        validar_execucao_incremental,
        stepfunctions,
        execucao["executionArn"],
        pipeline_id,
    )
    if len(ignoradas) > 0:
        registrar_resultado(
            linhas,
            "INCREMENTAL",
            "WARNING",
            "Tabelas ignoradas por falta de leitura ou aguardando full: " + ", ".join(ignoradas),
        )
    registrar_resultado(
        linhas,
        "INCREMENTAL",
        "VALIDATED",
        f"Tabelas elegíveis processadas em {time.monotonic() - inicio_espera:.1f}s. Confira eventuais avisos.",
    )


def finalizar_agenda_regional(
    sessao,
    configuracao,
    validacao_manual,
    ambiente_regional,
    comando_regional,
    imagem_regional_digest,
    regiao_aws,
    linhas,
):
    if validacao_manual:
        registrar_resultado(
            linhas, "SCHEDULE", "PRESERVED", "Validação manual: cadastro desabilitado e agenda não habilitada."
        )
    elif estado_agenda_atual(sessao, configuracao) != "ENABLED":
        registrar_resultado(
            linhas, "TERRAFORM_REGIONAL", "RUNNING", "Habilitando a agenda regional após validação."
        )
        medir_chamada(
            "Aplicação da stack regional",
            aplicar_stack_regional,
            configuracao,
            ambiente_regional,
            comando_regional,
            imagem_regional_digest,
            "ENABLED",
        )
    if validacao_manual is False:
        nome_agenda_publicada = verificar_agenda_publicada(sessao, configuracao, "ENABLED")
        registrar_resultado(
            linhas, "SCHEDULE", "ENABLED", f"Agenda {nome_agenda_publicada} ativa em {regiao_aws} após validação."
        )


def executar_e_aguardar_full(sessao, arn_fluxo_publicado: str, pipeline_id: str, timeout_full: int):
    stepfunctions_full = sessao.client("stepfunctions")
    execucao_full = stepfunctions_full.start_execution(
        stateMachineArn=arn_fluxo_publicado,
        input=json.dumps({"pipeline_id": pipeline_id, "mode": "FULL"}),
    )
    inicio_espera = time.monotonic()
    while True:
        estado = stepfunctions_full.describe_execution(
            executionArn=execucao_full["executionArn"],
        )["status"]
        if estado in {"SUCCEEDED", "FAILED", "TIMED_OUT", "ABORTED"}:
            break
        if time.monotonic() - inicio_espera > (timeout_full + 30) * 60:
            raise TimeoutError("Step Functions full não terminou no prazo.")
        time.sleep(30)
    return stepfunctions_full, execucao_full, estado, inicio_espera


def consultar_auditoria_full(conexao, pipeline_id: str, configuracao: dict):
    with conexao.cursor() as cursor:
        cursor.execute(
            "SELECT id, status FROM tb_bifrost_auditoria_resultado WHERE pipeline_id = %s "
            "AND environment = %s AND execution_mode = 'FULL' "
            "ORDER BY started_at DESC LIMIT 1", (pipeline_id, configuracao["environment"]),
        )
        registro_full = cursor.fetchone()
        tabelas_vazias = []
        tabelas_sem_leitura = []
        resultados_full = {}
        if registro_full is not None:
            cursor.execute(
                "SELECT table_name, status FROM tb_bifrost_auditoria_resultado "
                "WHERE parent_execution_id = %s AND record_type = 'TABLE'", (registro_full[0],),
            )
            resultados_full = dict(cursor.fetchall())
            cursor.execute(
                "SELECT table_name FROM tb_bifrost_auditoria_resultado "
                "WHERE parent_execution_id = %s AND record_type = 'TABLE' AND status = 'EMPTY_SOURCE' "
                "ORDER BY table_name", (registro_full[0],),
            )
            tabelas_vazias = [registro[0] for registro in cursor.fetchall()]
            cursor.execute(
                "SELECT table_name FROM tb_bifrost_auditoria_resultado "
                "WHERE parent_execution_id = %s AND record_type = 'TABLE' AND status = 'SKIPPED_PERMISSION' "
                "ORDER BY table_name", (registro_full[0],),
            )
            tabelas_sem_leitura = [registro[0] for registro in cursor.fetchall()]
    return registro_full, tabelas_vazias, tabelas_sem_leitura, resultados_full


def publicar_configuracao_s3(cliente_s3, bucket_dados: str, configuracao: dict, tentativa: dict) -> None:
    conteudo_configuracao = json.dumps(configuracao, ensure_ascii=False).encode("utf-8")
    detalhes_configuracao = {"configuration_sha256": hashlib.sha256(conteudo_configuracao).hexdigest()}
    condicao_configuracao = {}
    if tentativa["previous_release_id"] is None and tentativa["configuration_preexisting"] is True:
        resposta_anterior = cliente_s3.get_object(Bucket=bucket_dados, Key=configuracao["storage"]["config_key"])
        conteudo_anterior = resposta_anterior["Body"].read()
        chave_backup = chave_tentativa(configuracao) + "." + tentativa["id"] + ".config-anterior"
        cliente_s3.put_object(Bucket=bucket_dados, Key=chave_backup, Body=conteudo_anterior, IfNoneMatch="*")
        detalhes_configuracao["configuration_backup_key"] = chave_backup
        detalhes_configuracao["configuration_backup_sha256"] = hashlib.sha256(conteudo_anterior).hexdigest()
        condicao_configuracao["IfMatch"] = resposta_anterior["ETag"]
    elif tentativa["previous_release_id"] is None:
        condicao_configuracao["IfNoneMatch"] = "*"
    atualizar_tentativa(
        cliente_s3, bucket_dados, configuracao, tentativa, "CONFIGURACAO", "RUNNING",
        estado_esperado="RUNNING",
        detalhes=detalhes_configuracao,
    )
    cliente_s3.put_object(
        Bucket=bucket_dados,
        Key=configuracao["storage"]["config_key"],
        Body=conteudo_configuracao,
        ContentType="application/json",
        **condicao_configuracao,
    )


def registrar_pipeline_pendente(conexao, configuracao: dict, pipeline_id: str, executar_full: bool, configuracao_registrada, mudanca_regiao: bool, mudanca_fuso: bool) -> None:
    with conexao.cursor() as cursor:
        cursor.execute(
            "INSERT INTO tb_bifrost_controle_pipeline "
            "(pipeline_id, environment, configuration_json, status, interval_minutes, updated_at) "
            "VALUES (%s, %s, %s, 'PENDING', %s, UTC_TIMESTAMP(6)) "
            "ON DUPLICATE KEY UPDATE configuration_json = VALUES(configuration_json), "
            "status = 'PENDING', interval_minutes = VALUES(interval_minutes), "
            "last_incremental_at = IF(%s, NULL, last_incremental_at), "
            "last_full_at = IF(%s, NULL, last_full_at), "
            "updated_at = UTC_TIMESTAMP(6)",
            (
                pipeline_id, configuracao["environment"], json.dumps(configuracao),
                configuracao["schedule"]["incremental_interval_minutes"],
                mudanca_regiao or mudanca_fuso, mudanca_regiao or mudanca_fuso,
            ),
        )
    registrar_cadastro(conexao, configuracao, executar_full, configuracao_registrada)

    if configuracao_registrada is None:
        selecao_full = configuracao.get("full", {}).get("table_selection")
        tabelas = []
        for tabela in configuracao["tables"]:
            habilitada = selecao_full is None or tabela["name"] in selecao_full
            tabelas.append((
                habilitada, pipeline_id, configuracao["environment"],
                configuracao["source"]["schema"], tabela["name"],
            ))
        with conexao.cursor() as cursor:
            cursor.executemany(
                "UPDATE tb_bifrost_controle_incremental SET full_enabled = %s "
                "WHERE pipeline_id = %s AND environment = %s AND source_schema = %s AND table_name = %s",
                tabelas,
            )


def consultar_estado_publicacao(sessao, configuracao: dict, bucket_dados: str, pipeline_id: str, regiao_aws: str):
    cliente_s3 = sessao.client("s3")
    cliente_s3.head_bucket(Bucket=bucket_dados)
    regiao_bucket = cliente_s3.get_bucket_location(Bucket=bucket_dados)["LocationConstraint"]
    if regiao_bucket is None:
        regiao_bucket = "us-east-1"
    chave_estado = f"bifrost/{configuracao['environment']}/{pipeline_id}/infraestrutura/terraform.tfstate"
    estado = None
    estado_existente = True
    try:
        cliente_s3.head_object(Bucket=bucket_dados, Key=chave_estado)
        estado = json.loads(cliente_s3.get_object(Bucket=bucket_dados, Key=chave_estado)["Body"].read())
        estado_existente = any(recurso.get("mode") == "managed" for recurso in estado.get("resources", []))
    except ClientError as erro:
        codigo = erro.response["Error"]["Code"]
        if codigo in {"404", "NoSuchKey", "NotFound"}:
            estado_existente = False
        else:
            raise
    if estado_existente is False and configuracao["environment"] == "dev":
        if regiao_aws == "sa-east-1":
            chave_antiga = f"bifrost/terraform-state/dev/{pipeline_id}/terraform.tfstate"
        else:
            chave_antiga = f"bifrost/terraform-state/dev/{regiao_aws}/{pipeline_id}/terraform.tfstate"
        try:
            cliente_s3.head_object(Bucket=bucket_dados, Key=chave_antiga)
        except ClientError as erro:
            if erro.response["Error"]["Code"] not in {"404", "NoSuchKey", "NotFound"}:
                raise
        else:
            raise RuntimeError("Estado Terraform antigo ainda não foi migrado para infraestrutura/.")
    chave_marcador_adocao = f"bifrost/{configuracao['environment']}/{pipeline_id}/implantacao/estado-adotado.json"
    marcador_adocao = ler_json_s3(cliente_s3, chave_marcador_adocao, bucket_dados)
    previa_adocao = inventariar_recuperacao(
        sessao, configuracao, estado, marcador_adocao,
    )
    return cliente_s3, regiao_bucket, chave_estado, estado_existente, chave_marcador_adocao, previa_adocao


def validar_cadastro_anterior(conexao, configuracao: dict, pipeline_id: str, executar_full: bool, regiao_aws: str, linhas: list):
    configuracao_registrada = None
    mudanca_regiao = False
    mudanca_fuso = False
    with conexao.cursor() as cursor:
        cursor.execute(
            "SELECT configuration_json, status, last_full_at FROM tb_bifrost_controle_pipeline "
            "WHERE pipeline_id = %s AND environment = %s",
            (pipeline_id, configuracao["environment"]),
        )
        registro_pipeline = cursor.fetchone()
    if configuracao["environment"] == "prod" and executar_full is False:
        if registro_pipeline is None or registro_pipeline[2] is None:
            raise ValueError("O primeiro full de produção é obrigatório antes do incremental.")
    if registro_pipeline is not None:
        configuracao_registrada = registro_pipeline[0]
        if isinstance(configuracao_registrada, str):
            configuracao_registrada = json.loads(configuracao_registrada)
        mudanca_fuso = validar_mudanca_fuso(
            configuracao_registrada.get("source", {}), configuracao["source"], executar_full,
        )
        if mudanca_fuso:
            configuracao["source"]["timezone_rebuild_required"] = True
        if configuracao["source"]["type"] == "mysql" and executar_full is False:
            contrato_anterior = configuracao_registrada.get("source", {}).get("schema_contract")
            if contrato_anterior != "SOURCE_V1":
                raise ValueError(
                    "O contrato MySQL mudou para usar os tipos da origem. "
                    "Execute e valide um full nesta publicação antes do incremental."
                )
        if configuracao_registrada["aws_region"] != regiao_aws:
            validar_migracao_regional(configuracao_registrada, registro_pipeline[1])
            mudanca_regiao = True
            registrar_resultado(
                linhas, "REGIAO", "VALIDATED",
                f"Pipeline desativado em {configuracao_registrada['aws_region']}; "
                f"nova publicação em {regiao_aws} iniciará sem full validado.",
            )
    return configuracao_registrada, mudanca_regiao, mudanca_fuso


def normalizar_tipos_mysql(configuracao: dict, linhas: list) -> None:
    if configuracao["source"]["type"] == "mysql":
        configuracao["source"]["schema_contract"] = "SOURCE_V1"
        quantidade_numericas = 0
        for tabela in configuracao["tables"]:
            for coluna in tabela["columns"]:
                if coluna["type"].lower() == "tinyint(1)" and coluna["udt_name"].lower() == "tinyint":
                    coluna.pop("bq_type", None)
                    quantidade_numericas += 1
        registrar_resultado(
            linhas, "TIPOS_MYSQL", "VALIDATED",
            f"{quantidade_numericas} colunas tinyint(1) definidas como INT64 pela origem; "
            "o full recriará a RAW com esse contrato.",
        )


def validar_schema_controle(conexao, configuracao: dict, linhas: list) -> None:
    with conexao.cursor() as cursor:
        cursor.execute(
            "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = %s",
            (configuracao["control"]["mysql_database"],),
        )
        existentes = {registro[0] for registro in cursor.fetchall()}
    faltantes = TABELAS_CONTROLE - existentes
    if faltantes:
        raise RuntimeError(
            "Tabelas de controle ausentes: " + ", ".join(sorted(faltantes))
            + ". Em instalação nova, um administrador deve executar infra/mysql/schema.sql."
        )
    with conexao.cursor() as cursor:
        cursor.execute(
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = %s "
            "AND TABLE_NAME = 'tb_bifrost_controle_incremental'",
            (configuracao["control"]["mysql_database"],),
        )
        campos_decisao = {linha[0] for linha in cursor.fetchall()}
    if {"initialized_at", "full_execution_id"}.issubset(campos_decisao) is False:
        raise RuntimeError("Controle incremental sem campos de preparação; confira infra/mysql/schema.sql antes de publicar.")
    registrar_resultado(linhas, "MYSQL", "VALIDATED", "Cinco tabelas de auditoria e controle disponíveis.")
    with conexao.cursor() as cursor:
        cursor.execute(
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = %s "
            "AND TABLE_NAME = 'tb_bifrost_controle_pipeline'",
            (configuracao["control"]["mysql_database"],),
        )
        colunas_lock = {registro[0] for registro in cursor.fetchall()}
    campos_pipeline = {
        "configuration_json", "status", "lock_mode", "owner_execution_id",
        "lease_until", "block_incremental", "full_request_id",
        "full_request_lease_until", "lock_updated_at",
    }
    if not campos_pipeline.issubset(colunas_lock):
        raise RuntimeError("Esquema MySQL Bifrost incompleto; confira infra/mysql/schema.sql.")
    if {"last_scheduled_incremental_at", "last_scheduled_incremental_attempt_at"}.issubset(colunas_lock) is False:
        raise RuntimeError("Migração da agenda fixa pendente. Execute o ALTER TABLE documentado em infra/mysql/schema.sql antes da publicação.")
    with conexao.cursor() as cursor:
        cursor.execute(
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = %s "
            "AND TABLE_NAME = 'tb_bifrost_auditoria_resultado'",
            (configuracao["control"]["mysql_database"],),
        )
        colunas_resultado = {registro[0] for registro in cursor.fetchall()}
    if not {"record_type", "parent_execution_id"}.issubset(colunas_resultado):
        raise RuntimeError("Auditoria MySQL Bifrost incompleta; confira infra/mysql/schema.sql.")
    with conexao.cursor() as cursor:
        cursor.execute(
            "SELECT REFERENCED_TABLE_NAME FROM information_schema.KEY_COLUMN_USAGE "
            "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 'tb_bifrost_auditoria_evento' "
            "AND CONSTRAINT_NAME IN ('fk_ingestao_evento_execucao', 'fk_ingestao_evento_tabela')",
            (configuracao["control"]["mysql_database"],),
        )
        referencias_evento = [registro[0] for registro in cursor.fetchall()]
    if referencias_evento != ["tb_bifrost_auditoria_resultado", "tb_bifrost_auditoria_resultado"]:
        raise RuntimeError("Vínculos de auditoria MySQL Bifrost inválidos.")


def validar_infraestrutura_regional(sessao, infraestrutura: dict, regiao_aws: str) -> None:
    for campo in ("subnet_id", "security_group_id", "artifacts_bucket"):
        if infraestrutura.get(campo) is None or infraestrutura[campo] == "":
            raise ValueError(f"Infraestrutura regional sem {campo}.")
    cliente_ec2 = sessao.client("ec2")
    subnet = cliente_ec2.describe_subnets(
        SubnetIds=[infraestrutura["subnet_id"]]
    )["Subnets"][0]
    grupo = cliente_ec2.describe_security_groups(
        GroupIds=[infraestrutura["security_group_id"]]
    )["SecurityGroups"][0]
    if subnet["State"] != "available":
        raise ValueError("Subnet da região não está disponível.")
    if subnet["VpcId"] != infraestrutura["vpc_id"] or subnet["VpcId"] != grupo["VpcId"]:
        raise ValueError("Subnet e security group pertencem a VPCs diferentes.")
    cliente_s3 = sessao.client("s3")
    resposta_bucket = cliente_s3.get_bucket_location(Bucket=infraestrutura["artifacts_bucket"])
    regiao_bucket = resposta_bucket["LocationConstraint"]
    if regiao_bucket is None:
        regiao_bucket = "us-east-1"
    if regiao_bucket != regiao_aws:
        raise ValueError("Bucket de artefatos Glue deve estar na região escolhida.")


def validar_execucao_incremental(cliente_stepfunctions, arn_execucao: str, pipeline_id: str) -> list[str]:
    execucao = cliente_stepfunctions.describe_execution(executionArn=arn_execucao)
    entrada = json.loads(execucao.get("input") or "null")
    resultado = json.loads(execucao.get("output") or "null")
    if (isinstance(entrada, dict) is False or entrada.get("pipeline_id") != pipeline_id
            or entrada.get("mode") != "INCREMENTAL"
            or isinstance(resultado, list) is False or len(resultado) != 1):
        raise RuntimeError("Teste incremental concluiu sem selecionar o pipeline esperado.")
    retorno = resultado[0]
    if (execucao.get("status") != "SUCCEEDED" or isinstance(retorno, dict) is False
            or retorno.get("status") != "SUCCESS" or retorno.get("released") is not True):
        raise ValidacaoPublicacaoFalhou("Teste incremental não confirmou sucesso para o pipeline.")
    return retorno.get("skipped_permissions", []) + retorno.get("waiting_full", [])


def garantir_retencao_dados(cliente_s3, configuracao: dict) -> None:
    armazenamento = configuracao.get("storage")
    if armazenamento is None:
        bucket = bucket_da_regiao(configuracao["aws_region"])
    else:
        bucket = armazenamento["bucket"]
    pipeline_id = configuracao["pipeline_id"]
    ambiente = configuracao["environment"]
    identificador_regra = f"bifrost-{pipeline_id}-{ambiente}-data-15d"
    prefixo_dados = f"bifrost/{ambiente}/{pipeline_id}/execucoes/"
    regra_nova = {
        "ID": identificador_regra,
        "Status": "Enabled",
        "Filter": {"Prefix": prefixo_dados},
        "Expiration": {"Days": 15},
        "NoncurrentVersionExpiration": {"NoncurrentDays": 1},
    }
    try:
        resposta = cliente_s3.get_bucket_lifecycle_configuration(Bucket=bucket)
        regras = resposta["Rules"]
    except ClientError as erro:
        if erro.response["Error"]["Code"] != "NoSuchLifecycleConfiguration":
            raise
        regras = []
    for regra in regras:
        if regra["ID"] == identificador_regra:
            if regra != regra_nova:
                regra.update(regra_nova)
                cliente_s3.put_bucket_lifecycle_configuration(
                    Bucket=bucket, LifecycleConfiguration={"Rules": regras},
                )
            return
    regras.append(regra_nova)
    cliente_s3.put_bucket_lifecycle_configuration(
        Bucket=bucket,
        LifecycleConfiguration={"Rules": regras},
    )


def descobrir_e_auditar(conexao, configuracao: dict, credenciais: dict, abrir_conexao=None) -> list[dict]:
    with conexao.cursor() as cursor:
        cursor.execute(
            "INSERT INTO tb_bifrost_auditoria_resultado "
            "(execution_id, pipeline_id, environment, execution_mode, status, started_at) "
            "VALUES (%s, %s, %s, 'DISCOVERY', 'RUNNING', UTC_TIMESTAMP(6))",
            (str(uuid.uuid4()), configuracao["pipeline_id"], configuracao["environment"]),
        )
        id_execucao = cursor.lastrowid
        cursor.execute(
            "INSERT INTO tb_bifrost_auditoria_evento (execution_id, event_type, message, occurred_at) "
            "VALUES (%s, 'DISCOVERY_STARTED', 'Descoberta iniciada.', UTC_TIMESTAMP(6))",
            (id_execucao,),
        )
    conexao.commit()
    if abrir_conexao is not None:
        conexao.close()
        conexao = None
    try:
        descobertas = descobrir_tabelas_origem(configuracao, credenciais)
        if len(descobertas) == 0:
            raise ValueError("Nenhuma tabela visível no schema da origem.")
        tabelas = validar_e_aplicar_selecao(configuracao, descobertas)
        if abrir_conexao is not None:
            conexao = abrir_conexao()
        with conexao.cursor() as cursor:
            for tabela in tabelas:
                status_tabela = "SUCCESS"
                motivo = tabela["incremental_reason"]
                if tabela.get("readable") is False:
                    status_tabela = "SKIPPED_PERMISSION"
                    motivo = "Sem permissão de leitura na origem."
                cursor.execute(
                    "INSERT INTO tb_bifrost_auditoria_resultado "
                    "(record_type, parent_execution_id, source_schema, table_name, status, incremental_eligible, "
                    "decision_reason, started_at, finished_at) "
                    "VALUES ('TABLE', %s, %s, %s, %s, %s, %s, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))",
                    (
                        id_execucao,
                        configuracao["source"]["schema"],
                        tabela["name"],
                        status_tabela,
                        tabela["incremental_eligible"],
                        motivo,
                    ),
                )
            cursor.execute(
                "INSERT INTO tb_bifrost_auditoria_evento (execution_id, event_type, message, occurred_at) "
                "VALUES (%s, 'DISCOVERY_COMPLETED', %s, UTC_TIMESTAMP(6))",
                (id_execucao, f"{len(tabelas)} tabelas descobertas."),
            )
            cursor.execute(
                "UPDATE tb_bifrost_auditoria_resultado SET status = 'SUCCESS', "
                "finished_at = UTC_TIMESTAMP(6) WHERE id = %s",
                (id_execucao,),
            )
        conexao.commit()
        return tabelas
    except Exception as erro:
        if conexao is None:
            if abrir_conexao is None:
                raise
            conexao = abrir_conexao()
        conexao.rollback()
        mensagem = type(erro).__name__
        with conexao.cursor() as cursor:
            cursor.execute(
                "INSERT INTO tb_bifrost_auditoria_evento (execution_id, event_type, message, occurred_at) "
                "VALUES (%s, 'DISCOVERY_FAILED', %s, UTC_TIMESTAMP(6))",
                (id_execucao, mensagem),
            )
            cursor.execute(
                "UPDATE tb_bifrost_auditoria_resultado SET status = 'FAILED', "
                "finished_at = UTC_TIMESTAMP(6), error_message = %s WHERE id = %s",
                (mensagem, id_execucao),
            )
        conexao.commit()
        raise
    finally:
        if abrir_conexao is not None and conexao is not None:
            conexao.close()


def garantir_datasets_bigquery(cliente_bigquery, configuracao: dict, linhas: list) -> None:
    destino = configuracao["destination"]
    localizacao = destino["location"]
    for nome_dataset in (destino["raw_dataset"], destino["temp_dataset"]):
        referencia = f"{destino['project']}.{nome_dataset}"
        try:
            dataset = cliente_bigquery.get_dataset(referencia)
        except NotFound:
            novo_dataset = bigquery.Dataset(referencia)
            novo_dataset.location = localizacao
            dataset = cliente_bigquery.create_dataset(novo_dataset, exists_ok=True)
            status = "CREATED"
        else:
            status = "EXISTS"
        if dataset.location.upper() != localizacao.upper():
            raise ValueError(f"Dataset {nome_dataset} não está em {localizacao}.")
        registrar_resultado(linhas, f"DATASET {nome_dataset}", status, f"Localização {localizacao}.")


def buscar_secret_json(sessao_aws, nome_secret: str, regiao_secret: str) -> dict:
    resposta = sessao_aws.client(
        "secretsmanager", region_name=regiao_secret
    ).get_secret_value(SecretId=nome_secret)
    conteudo = resposta.get("SecretString")
    if conteudo is None:
        conteudo = base64.b64decode(resposta["SecretBinary"]).decode("utf-8")
    return json.loads(conteudo)

def criar_credencial_bigquery(segredo: dict):
    valor_credencial = segredo["credentials"]
    if isinstance(valor_credencial, str):
        valor_decodificado = base64.b64decode(valor_credencial).decode("utf-8")
        dados_credencial = json.loads(valor_decodificado)
    else:
        dados_credencial = valor_credencial
    return service_account.Credentials.from_service_account_info(dados_credencial)

def descobrir_tabelas_origem(configuracao: dict, credenciais: dict) -> list[dict]:
    fonte = FonteDados(configuracao["source"], credenciais)
    tabelas = fonte.descobrir_tabelas(permitir_vazio=True)
    tabelas = fonte.complementar_tabelas_ocultas(tabelas, configuracao.get("tables", []))
    for tabela in tabelas:
        if len(colunas_watermark(tabela)) == 0:
            tabela["incremental_reason"] = "Sem coluna de criação ou atualização reconhecida."
        else:
            tabela["incremental_reason"] = motivo_indisponibilidade(tabela)
    return tabelas

def validar_conflitos(sessao, configuracao: dict, estado_existente: bool) -> None:
    if estado_existente:
        return
    slug = configuracao["pipeline_id"].replace("_", "-")
    ambiente = configuracao["environment"]
    lambda_cliente = sessao.client("lambda")
    for nome in (
        f"bifrost-{slug}-extract-incremental-{ambiente}",
        f"bifrost-{slug}-load-incremental-{ambiente}",
        f"bifrost-{slug}-pipeline-control-{ambiente}",
    ):
        try:
            lambda_cliente.get_function(FunctionName=nome)
        except lambda_cliente.exceptions.ResourceNotFoundException:
            continue
        raise RuntimeError(f"Lambda {nome} já existe fora do estado Terraform deste pipeline.")
    glue = sessao.client("glue")
    try:
        glue.get_job(JobName=f"bifrost-{slug}-full-{ambiente}")
    except glue.exceptions.EntityNotFoundException:
        pass
    else:
        raise RuntimeError("Glue full já existe fora do estado Terraform deste pipeline.")
    conta = sessao.client("sts").get_caller_identity()["Account"]
    arn_fluxo = (
        f"arn:aws:states:{configuracao['aws_region']}:{conta}:stateMachine:"
        f"bifrost-{slug}-flow-{ambiente}"
    )
    try:
        sessao.client("stepfunctions").describe_state_machine(stateMachineArn=arn_fluxo)
    except ClientError as erro:
        if erro.response["Error"]["Code"] != "StateMachineDoesNotExist":
            raise
    else:
        raise RuntimeError("Step Functions individual existe fora do estado Terraform.")
    try:
        sessao.client("ecr").describe_repositories(
            repositoryNames=[f"bifrost-{slug}-runtime-{ambiente}"],
        )
    except ClientError as erro:
        if erro.response["Error"]["Code"] != "RepositoryNotFoundException":
            raise
    else:
        raise RuntimeError("Repositório ECR individual existe fora do estado Terraform.")


if __name__ == "__main__":
    raise SystemExit(main())
