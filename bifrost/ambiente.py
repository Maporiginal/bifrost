"""Configuracao do aplicativo local. Nao importar nos executores publicados."""

import os
import sys
from pathlib import Path

from dotenv import load_dotenv

RAIZ = Path(__file__).resolve().parent.parent
if getattr(sys, "frozen", False):
    RAIZ = Path(sys.executable).resolve().parent.parent

load_dotenv(RAIZ / ".env", override=False, interpolate=True)
DIRETORIO_ESTADO = RAIZ


def obrigatorio(nome: str) -> str:
    valor = os.environ.get(nome, "").strip()
    if valor == "":
        raise ValueError(f"Defina {nome} no ambiente ou no .env local.")
    return valor


def validar_conta_aws(conta_ativa: str, mensagem: str) -> None:
    conta_esperada = os.environ.get("AWS_ACCOUNT_ID", "").strip()
    if conta_esperada != "" and conta_ativa != conta_esperada:
        raise ValueError(mensagem)


def rede(regiao: str) -> dict:
    sufixos_regionais = {
        "us-east-1": "US_EAST_1",
        "sa-east-1": "SA_EAST_1",
    }
    sufixo = sufixos_regionais.get(regiao)
    if sufixo is None:
        raise ValueError("Região sem infraestrutura regional configurada no ambiente.")
    return {
        "vpc_id": obrigatorio(f"AWS_VPC_ID_{sufixo}"),
        "subnet_id": obrigatorio(f"AWS_SUBNET_ID_{sufixo}"),
        "security_group_id": obrigatorio(f"AWS_SECURITY_GROUP_ID_{sufixo}"),
        "artifacts_bucket": obrigatorio(f"GLUE_ARTIFACTS_BUCKET_{sufixo}"),
        "glue_network_connection": obrigatorio(f"GLUE_NETWORK_CONNECTION_{sufixo}"),
        "bigquery_connection": obrigatorio(f"GLUE_BIGQUERY_CONNECTION_{sufixo}"),
        "bigquery_secret_region": obrigatorio(f"BQ_SECRET_REGION_{sufixo}"),
    }


def resumo_publico(configuracao: dict) -> dict:
    campos = ("pipeline_id", "environment", "execution_mode", "schedule", "incremental_selection")
    return {campo: configuracao.get(campo) for campo in campos}
