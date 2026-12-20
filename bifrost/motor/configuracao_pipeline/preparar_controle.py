"""Preparação explícita das tabelas MySQL do controle."""

import json
import re
import sys
from pathlib import Path

import boto3

from bifrost.ambiente import RAIZ, obrigatorio, validar_conta_aws
from bifrost.motor.executores.helper_shared_glue_lambda.controle_conexao import ConexaoControle


def main() -> int:
    try:
        banco = obrigatorio("CONTROL_DATABASE")
        regiao = obrigatorio("CONTROL_SECRET_REGION")
    except ValueError as erro:
        print(f"Preparação cancelada: {erro}", file=sys.stderr)
        return 1
    if sys.stdin.isatty() is False:
        print("A preparação do controle exige confirmação em um terminal interativo.", file=sys.stderr)
        return 1
    identidade = boto3.Session(region_name=regiao).client("sts").get_caller_identity()
    conta = identidade["Account"]
    validar_conta_aws(conta, "A conta AWS ativa não corresponde à conta opcional configurada.")
    print(f"Banco de controle MySQL: {banco} | Conta AWS ativa: {conta} | Região do segredo: {regiao}")
    print("As tabelas ausentes serão criadas; tabelas existentes não serão alteradas.")
    resposta = input("Confirma a preparação deste banco? Digite SIM para continuar: ").strip()
    if resposta != "SIM":
        print("Preparação cancelada; compilação interrompida.")
        return 1
    try:
        resultado = preparar_banco_controle()
    except RuntimeError as erro:
        print(f"Preparação não concluída: {erro}", file=sys.stderr)
        return 1
    except Exception:
        print("Preparação não concluída. Verifique conta AWS, segredo, conexão e permissões CREATE. "
              "Algumas tabelas podem ter sido criadas; corrija o problema e tente novamente.", file=sys.stderr)
        return 1
    if len(resultado["criadas"]) == 0:
        print("Banco de controle verificado: tabelas já existentes.")
    else:
        print("Tabelas criadas: " + ", ".join(resultado["criadas"]))
    return 0


def preparar_banco_controle() -> dict:
    banco = obrigatorio("CONTROL_DATABASE")
    regiao = obrigatorio("CONTROL_SECRET_REGION")
    nome_secret = obrigatorio("CONTROL_SECRET")
    sessao = boto3.Session(region_name=regiao)
    identidade = sessao.client("sts").get_caller_identity()
    validar_conta_aws(identidade["Account"], "A conta AWS ativa não corresponde à conta opcional configurada.")
    resposta = sessao.client("secretsmanager").get_secret_value(SecretId=nome_secret)
    credenciais = json.loads(resposta["SecretString"])
    conexao = ConexaoControle(credenciais, banco).abrir_mysql(limitar_operacao=True)
    try:
        return preparar_estruturas(conexao, banco, carregar_instrucoes())
    finally:
        conexao.close()


def carregar_instrucoes() -> dict:
    raiz = RAIZ
    if getattr(sys, "frozen", False):
        raiz = Path(sys._MEIPASS)
    conteudo = (raiz / "infra" / "mysql" / "schema.sql").read_text(encoding="utf-8")
    instrucoes = {}
    for trecho in conteudo.split(";"):
        trecho = re.sub(r"^\s*--[^\n]*\n", "", trecho).strip()
        if trecho == "":
            continue
        resultado = re.match(r"CREATE TABLE IF NOT EXISTS `([^`]+)`", trecho, re.IGNORECASE)
        if resultado is None:
            raise ValueError("Instrução inesperada no schema de controle.")
        instrucoes[resultado.group(1)] = trecho
    if len(instrucoes) != 5:
        raise ValueError("Schema de controle incompleto: esperadas cinco tabelas.")
    return instrucoes


def validar_colunas(cursor, banco: str, tabela: str, instrucao: str) -> None:
    cursor.execute(
        "SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE, COLUMN_TYPE, EXTRA "
        "FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s",
        (banco, tabela),
    )
    existentes = {linha[0]: linha[1:] for linha in cursor.fetchall()}
    for linha in instrucao.splitlines()[1:]:
        resultado = re.match(r"\s{4}([a-z][a-z0-9_]*)\s+(VARCHAR\(\d+\)|CHAR\(\d+\)|BIGINT|INT|DATETIME\(6\)|BOOLEAN|JSON|TEXT)(.*)", linha, re.IGNORECASE)
        if resultado is None:
            continue
        nome, tipo, opcoes = resultado.groups()
        coluna = existentes.get(nome)
        if coluna is None:
            raise RuntimeError(f"Tabela {tabela} incompatível: coluna {nome} ausente.")
        tipo_esperado = tipo.lower().split("(")[0]
        if tipo_esperado == "boolean":
            tipo_esperado = "tinyint"
        if coluna[0].lower() != tipo_esperado:
            raise RuntimeError(f"Tabela {tabela} incompatível: tipo da coluna {nome} divergente.")
        if tipo_esperado in {"varchar", "char", "datetime"} and coluna[2].lower() != tipo.lower():
            raise RuntimeError(f"Tabela {tabela} incompatível: definição da coluna {nome} divergente.")
        if "NOT NULL" in opcoes.upper() and coluna[1] != "NO":
            raise RuntimeError(f"Tabela {tabela} incompatível: coluna {nome} aceita NULL.")
        if "UNSIGNED" in opcoes.upper() and "unsigned" not in coluna[2].lower():
            raise RuntimeError(f"Tabela {tabela} incompatível: coluna {nome} não é unsigned.")
        if "AUTO_INCREMENT" in opcoes.upper() and "auto_increment" not in coluna[3].lower():
            raise RuntimeError(f"Tabela {tabela} incompatível: coluna {nome} não é auto incrementada.")
    cursor.execute(
        "SELECT INDEX_NAME, NON_UNIQUE, COLUMN_NAME FROM information_schema.STATISTICS "
        "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s ORDER BY INDEX_NAME, SEQ_IN_INDEX",
        (banco, tabela),
    )
    indices = {}
    for nome, nao_unico, coluna in cursor.fetchall():
        indices.setdefault(nome, {"nao_unico": nao_unico, "colunas": []})["colunas"].append(coluna)
    for linha in instrucao.splitlines():
        resultado = re.match(r"\s*(PRIMARY KEY|UNIQUE KEY|KEY)\s*(\w*)\s*\(([^)]+)\)", linha, re.IGNORECASE)
        if resultado is None:
            continue
        tipo_indice, nome_indice, colunas = resultado.groups()
        if tipo_indice.upper() == "PRIMARY KEY":
            nome_indice = "PRIMARY"
        indice = indices.get(nome_indice)
        esperadas = [nome.strip().strip("`") for nome in colunas.split(",")]
        if indice is None and tipo_indice.upper() == "KEY":
            for indice_existente in indices.values():
                if indice_existente["colunas"] == esperadas and indice_existente["nao_unico"] == 1:
                    indice = indice_existente
                    break
        if indice is None or indice["colunas"] != esperadas:
            raise RuntimeError(f"Tabela {tabela} incompatível: índice {nome_indice} ausente ou divergente.")
        if tipo_indice.upper() in {"PRIMARY KEY", "UNIQUE KEY"} and indice["nao_unico"] != 0:
            raise RuntimeError(f"Tabela {tabela} incompatível: índice {nome_indice} não é único.")
        if tipo_indice.upper() == "KEY" and indice["nao_unico"] != 1:
            raise RuntimeError(f"Tabela {tabela} incompatível: índice {nome_indice} deve ser não exclusivo.")
    cursor.execute(
        "SELECT CONSTRAINT_NAME, CONSTRAINT_TYPE, ENFORCED FROM information_schema.TABLE_CONSTRAINTS "
        "WHERE CONSTRAINT_SCHEMA = %s AND TABLE_NAME = %s",
        (banco, tabela),
    )
    restricoes = {linha[0]: (linha[1], linha[2]) for linha in cursor.fetchall()}
    for nome, tipo in re.findall(r"CONSTRAINT\s+(\w+)\s+(FOREIGN KEY|CHECK)", instrucao, re.IGNORECASE):
        restricao = restricoes.get(nome)
        if restricao is None or restricao[0] != tipo.upper() or restricao[1] != "YES":
            raise RuntimeError(f"Tabela {tabela} incompatível: restrição {nome} ausente ou desativada.")


def preparar_estruturas(conexao, banco: str, instrucoes: dict) -> dict:
    with conexao.cursor() as cursor:
        cursor.execute("SELECT TABLE_NAME, TABLE_TYPE FROM information_schema.TABLES WHERE TABLE_SCHEMA = %s", (banco,))
        existentes = dict(cursor.fetchall())
        for tabela, instrucao in instrucoes.items():
            if tabela in existentes:
                if existentes[tabela] != "BASE TABLE":
                    raise RuntimeError(f"Objeto {tabela} não é uma tabela.")
                validar_colunas(cursor, banco, tabela, instrucao)
        criadas = []
        for tabela, instrucao in instrucoes.items():
            if tabela not in existentes:
                cursor.execute(instrucao)
                criadas.append(tabela)
        for tabela, instrucao in instrucoes.items():
            validar_colunas(cursor, banco, tabela, instrucao)
    return {"banco": banco, "criadas": criadas}


if __name__ == "__main__":
    raise SystemExit(main())
