"""Consultas externas e persistência usadas no cadastro visual."""
from bifrost.ambiente import obrigatorio


import json

import boto3

from bifrost.motor.configuracao_pipeline import cadastro, catalogo
from bifrost.motor.gerenciamento_implantacao_aws.publicar import (
    buscar_secret_json, descobrir_tabelas_origem,
)


def listar_perfis_aws() -> list[str]:
    return boto3.Session().available_profiles


def descobrir_tabelas(origem: dict, schema: str, perfil: str | None, conhecidas: list[dict] | None = None) -> list[dict]:
    sessao = boto3.Session(profile_name=perfil, region_name=origem["secret_region"])
    credenciais = buscar_secret_json(sessao, origem["secret_name"], origem["secret_region"])
    configuracao = {"source": {"type": origem["type"], "schema": schema}, "tables": conhecidas or []}
    return descobrir_tabelas_origem(configuracao, credenciais)


def verificar_identidade_aws() -> dict:
    sessao = boto3.Session(region_name=obrigatorio("AWS_REGION"))
    return sessao.client("sts").get_caller_identity()


def salvar_origem_catalogo(chave: str, origem: dict) -> None:
    caminho = cadastro.ARQUIVO_ORIGENS
    conteudo = json.loads(caminho.read_text(encoding="utf-8"))
    conteudo["sources"][chave] = origem
    conteudo["sources"] = catalogo.normalizar_catalogo(conteudo["sources"])
    caminho.write_text(json.dumps(conteudo, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
