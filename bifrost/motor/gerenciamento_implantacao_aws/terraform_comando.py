"""Executa comandos Terraform sem enviar JSONs extensos pelo ambiente."""

import json
import os
import shlex
import subprocess
import tempfile
from pathlib import Path

from bifrost.motor.gerenciamento_implantacao_aws.tempos_publicacao import medir_etapa


VARIAVEIS_EXTENSAS = ("pipeline_config_json", "pipeline_permissions_json")


def executar_comando(comando, **opcoes):
    with medir_etapa(nome_etapa_terraform(comando)):
        return executar_com_arquivo(comando, subprocess.run, opcoes)


def consultar_comando(comando, **opcoes):
    with medir_etapa(nome_etapa_terraform(comando)):
        return executar_com_arquivo(comando, subprocess.check_output, opcoes)


def nome_etapa_terraform(comando) -> str:
    escopo = "geral"
    acao = "comando"
    for argumento in comando[1:]:
        if argumento.startswith("-chdir="):
            modo = Path(argumento.removeprefix("-chdir=")).parent.name
            if modo in {"pipeline", "regional", "shared"}:
                escopo = modo
        elif argumento in {"init", "plan", "apply", "import", "show", "state", "output", "validate"}:
            acao = argumento
            break
    return f"Terraform {escopo} {acao}"


def executar_com_arquivo(comando, executor, opcoes):
    ambiente_original = opcoes.get("env")
    if ambiente_original is None:
        return executor(comando, **opcoes)
    ambiente = dict(ambiente_original)
    variaveis = {}
    for nome in VARIAVEIS_EXTENSAS:
        chave = "TF_VAR_" + nome
        if chave in ambiente:
            variaveis[nome] = ambiente.pop(chave)
    if len(variaveis) == 0:
        return executor(comando, **opcoes)
    opcoes["env"] = ambiente
    tamanho_ambiente = sum(len(os.fsencode(chave)) + len(os.fsencode(valor)) + 2 for chave, valor in ambiente.items())
    limite_variavel = os.sysconf("SC_PAGE_SIZE") * 32
    for chave, valor in ambiente.items():
        tamanho_variavel = len(os.fsencode(chave)) + len(os.fsencode(valor)) + 2
        if tamanho_variavel >= limite_variavel:
            raise ValueError(f"Variável de ambiente {chave} excede o limite do sistema: {tamanho_variavel} bytes.")
    for nome, valor in variaveis.items():
        print(f"TERRAFORM: variável {nome}: {len(valor.encode('utf-8'))} bytes; ambiente restante: {tamanho_ambiente} bytes.", flush=True)
    acao = None
    for argumento in comando[1:]:
        if argumento in ("init", "plan", "apply", "import", "show", "state", "output"):
            acao = argumento
            break
    if acao not in ("plan", "apply", "import"):
        return executor(comando, **opcoes)
    if acao == "apply" and any(str(argumento).endswith(".tfplan") for argumento in comando):
        return executor(comando, **opcoes)
    with tempfile.TemporaryDirectory(prefix="bifrost-terraform-") as diretorio_temporario:
        caminho_variaveis = Path(diretorio_temporario) / "configuracao.tfvars.json"
        descritor = os.open(caminho_variaveis, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descritor, "w", encoding="utf-8") as arquivo:
            json.dump(variaveis, arquivo, ensure_ascii=False)
        chave_argumentos = "TF_CLI_ARGS_" + acao
        argumentos_anteriores = ambiente.get(chave_argumentos, "")
        ambiente[chave_argumentos] = argumentos_anteriores + " -var-file=" + shlex.quote(str(caminho_variaveis))
        return executor(comando, **opcoes)
