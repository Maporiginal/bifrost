"""Catálogo de secrets de origem e cadastro seguro de conexões manuais."""
from bifrost.ambiente import obrigatorio


import json

import boto3
from botocore.exceptions import BotoCoreError as BotoCoreError, ClientError as ClientError
from bifrost.motor.executores.helper_shared_glue_lambda.credenciais_origem import normalizar_credenciais_origem

from bifrost.motor.executores.helper_shared_glue_lambda.politica_incremental import (
    COLUNAS_CRIACAO as COLUNAS_CRIACAO, COLUNAS_WATERMARK as COLUNAS_WATERMARK, TIPOS_TEMPORAIS, tipo_coluna_temporal,
)


def carregar_catalogo_ambiente() -> dict[str, dict]:
    catalogo = json.loads(obrigatorio("SOURCE_CATALOG"))
    if isinstance(catalogo, dict) is False or len(catalogo) == 0:
        raise ValueError("SOURCE_CATALOG deve ser um objeto JSON com ao menos uma origem.")
    for alias, origem in catalogo.items():
        if isinstance(alias, str) is False or alias.strip() == "":
            raise ValueError("Cada origem de SOURCE_CATALOG deve ter um alias.")
        if isinstance(origem, dict) is False:
            raise ValueError("Cada origem de SOURCE_CATALOG deve ser um objeto JSON.")
        for campo in ("secret_name", "secret_region", "type"):
            if isinstance(origem.get(campo), str) is False or origem[campo].strip() == "":
                raise ValueError(f"Cada origem deve informar {campo}.")
        if origem["type"] not in {"mysql", "postgres", "supabase"}:
            raise ValueError("Tipo de origem não suportado em SOURCE_CATALOG.")
        if "database" in origem and isinstance(origem["database"], str) is False:
            raise ValueError("O banco/schema inicial deve ser texto.")
    return catalogo


def normalizar_catalogo(origens: dict[str, dict]) -> dict[str, dict]:
    """Unifica chaves legadas e regionais do mesmo secret sem perder schemas."""
    normalizadas = {}
    for origem in origens.values():
        if origem.get("connection_verified") is not True:
            continue
        if origem.get("type") not in {"postgres", "mysql"}:
            continue
        nome = origem["secret_name"]
        regiao = origem["secret_region"]
        chave = f"{regiao}:{nome}"
        if chave not in normalizadas:
            normalizadas[chave] = dict(origem)
            normalizadas[chave]["name"] = nome
            normalizadas[chave]["schemas"] = list(origem.get("schemas", []))
            continue
        existente = normalizadas[chave]
        existente["schemas"] = list(dict.fromkeys(
            existente["schemas"] + list(origem.get("schemas", []))
        ))
        if origem.get("secret_verified") is True:
            existente["secret_verified"] = True
        if existente.get("type") == "incompatível" and origem.get("type") != "incompatível":
            existente["type"] = origem["type"]
    return normalizadas


def secret_compativel_com_tipo(credencial: dict, tipo_esperado: str) -> bool:
    if isinstance(credencial, dict) is False:
        return False
    credencial = normalizar_credenciais_origem(credencial)
    host = credencial.get("host")
    usuario = credencial.get("username") or credencial.get("user")
    senha = credencial.get("password")
    if any(isinstance(valor, str) is False or valor.strip() == "" for valor in (host, usuario, senha)):
        return False
    porta = credencial.get("port")
    if isinstance(porta, bool) or str(porta).isdecimal() is False:
        return False
    if int(porta) < 1 or int(porta) > 65535:
        return False
    motor_informado = str(credencial.get("engine", "")).lower()
    if motor_informado == "":
        return True
    if motor_informado == "postgresql":
        motor_informado = "postgres"
    return motor_informado == tipo_esperado


def listar_origens_aws(perfil: str | None = None) -> dict[str, dict]:
    sessao = boto3.Session(profile_name=perfil)
    origens = {}
    for alias, origem_configurada in carregar_catalogo_ambiente().items():
        nome = origem_configurada["secret_name"]
        regiao = origem_configurada["secret_region"]
        tipo_configurado = origem_configurada["type"]
        if tipo_configurado == "supabase":
            tipo_configurado = "postgres"
        origem = {
            "name": alias,
            "type": tipo_configurado,
            "secret_name": nome,
            "secret_region": regiao,
            "schemas": [],
            "secret_verified": False,
            "connection_verified": False,
        }
        banco_inicial = origem_configurada.get("database", "").strip()
        if banco_inicial != "":
            origem["schemas"] = [banco_inicial]
        try:
            cliente = sessao.client("secretsmanager", region_name=regiao)
            resposta = cliente.get_secret_value(SecretId=nome)
            credencial = json.loads(resposta["SecretString"])
            if secret_compativel_com_tipo(credencial, tipo_configurado) is False:
                raise ValueError("tipo do secret diferente do catálogo")
            origem["secret_verified"] = True
            origem["connection_verified"] = True
        except (BotoCoreError, ClientError, OSError, ValueError, KeyError, TypeError):
            origem["verification_error"] = "Secret indisponível ou incompatível com o tipo configurado."
        origens[f"{regiao}:{nome}"] = origem
    return origens


def classificar_secret(nome: str, credencial: dict) -> str:
    if isinstance(credencial, dict) is False:
        return "incompatível"
    credencial = normalizar_credenciais_origem(credencial)
    host = credencial.get("host")
    usuario = credencial.get("username") or credencial.get("user")
    senha = credencial.get("password")
    if any(isinstance(valor, str) is False or valor.strip() == "" for valor in (host, usuario, senha)):
        return "incompatível"
    porta_informada = credencial.get("port")
    if isinstance(porta_informada, bool):
        return "incompatível"
    porta = str(porta_informada)
    if porta.isdecimal() is False:
        return "incompatível"
    if int(porta) < 1 or int(porta) > 65535:
        return "incompatível"
    motor = str(credencial.get("engine", "")).lower()
    if motor in ("postgres", "postgresql"):
        return "postgres"
    if motor == "mysql":
        return "mysql"
    if motor != "":
        return "incompatível"
    nome_normalizado = nome.lower()
    if any(parte in nome_normalizado for parte in ("postgres", "supabase")):
        return "postgres"
    if "mysql" in nome_normalizado:
        return "mysql"
    if porta == "5432":
        return "postgres"
    if porta == "3306":
        return "mysql"
    return "incompatível"


def criar_secret_origem(
    perfil: str | None, regiao: str, nome: str,
    host: str, porta: str, usuario: str, senha: str, banco: str,
) -> dict:
    if any(valor.strip() == "" for valor in (regiao, nome, host, porta, usuario, senha, banco)):
        raise ValueError("Preencha região, nome, host, porta, usuário, senha e banco.")
    if porta.isdecimal() is False or int(porta) < 1 or int(porta) > 65535:
        raise ValueError("Porta inválida.")
    if int(porta) not in {5432, 3306}:
        raise ValueError("O piloto aceita PostgreSQL na porta 5432 ou MySQL na porta 3306.")
    tipo_origem = "postgres"
    if int(porta) == 3306:
        tipo_origem = "mysql"
    sessao = boto3.Session(profile_name=perfil)
    cliente = sessao.client("secretsmanager", region_name=regiao)
    credencial = {
        "host": host.strip(),
        "port": int(porta),
        "username": usuario.strip(),
        "password": senha,
        "dbname": banco.strip(),
        "engine": tipo_origem,
    }
    cliente.create_secret(
        Name=nome,
        Description=f"Conexão {tipo_origem} cadastrada pelo Bifrost",
        SecretString=json.dumps(credencial),
        Tags=[{"Key": "bifrost:source", "Value": tipo_origem}],
    )
    return {
        "name": nome,
        "type": tipo_origem,
        "secret_name": nome,
        "secret_region": regiao,
        "schemas": [],
        "secret_verified": True,
        "connection_verified": True,
    }


# Seleção de tabelas incrementais


def colunas_watermark(tabela: dict) -> list[str]:
    colunas = []
    for coluna in tabela["columns"]:
        if tipo_coluna_temporal(coluna["name"]) is not None:
            colunas.append(coluna["name"])
    return colunas


def sugerir_coluna_watermark(colunas_validas: list[str]) -> str:
    if len(colunas_validas) == 0:
        raise ValueError("Nenhuma coluna temporal válida para o incremental.")
    for coluna in colunas_validas:
        if tipo_coluna_temporal(coluna) == "ATUALIZACAO":
            return coluna
    if "created_at" in colunas_validas:
        return "created_at"
    return colunas_validas[0]


def motivo_indisponibilidade(tabela: dict) -> str:
    if tabela.get("readable") is False:
        return "Sem permissão de leitura na origem."
    if len(tabela["primary_key"]) == 0:
        return "Chave primária não declarada na origem."
    for nome in colunas_watermark(tabela):
        for coluna in tabela["columns"]:
            if coluna["name"] == nome and coluna["udt_name"] in TIPOS_TEMPORAIS:
                return ""
    return "Nenhuma coluna de criação ou atualização tem tipo temporal compatível."


def validar_e_aplicar_selecao(configuracao: dict, tabelas: list[dict]) -> list[dict]:
    modo = configuracao.get("execution_mode")
    if modo not in {"FULL", "INCREMENTAL"}:
        raise ValueError("Escolha obrigatoriamente se executará incremental.")
    agenda = configuracao.get("schedule", {})
    if agenda.get("full_enabled") is not True:
        raise ValueError("O full diário é obrigatório.")
    selecao = configuracao.get("incremental_selection")
    if modo == "FULL" and selecao is None:
        selecao = []
    if not isinstance(selecao, list):
        raise ValueError("Revise a seleção de tabelas antes de publicar novamente.")
    if modo == "FULL" and len(selecao) > 0:
        raise ValueError("Pipeline sem incremental não pode selecionar tabelas incrementais.")
    if modo == "INCREMENTAL" and len(selecao) == 0:
        raise ValueError("Selecione ao menos uma tabela incremental e sua coluna de watermark.")
    if agenda.get("incremental_enabled") is not (modo == "INCREMENTAL"):
        raise ValueError("Modo e agenda incremental não correspondem.")

    tipos_por_tabela = {
        tabela["name"]: {coluna["name"]: coluna.get("bq_type") for coluna in tabela.get("columns", [])}
        for tabela in configuracao.get("tables", [])
    }
    tabelas_descobertas = {tabela["name"]: tabela for tabela in tabelas}
    for nome_tabela, tipos_declarados in tipos_por_tabela.items():
        tabela_descoberta = tabelas_descobertas.get(nome_tabela)
        if tabela_descoberta is None:
            if any(tipo is not None for tipo in tipos_declarados.values()):
                raise ValueError(f"Tabela {nome_tabela} com tipo declarado não existe mais na origem.")
            continue
        nomes_colunas = {coluna["name"] for coluna in tabela_descoberta["columns"]}
        for nome_coluna, tipo_declarado in tipos_declarados.items():
            if tipo_declarado is not None and nome_coluna not in nomes_colunas:
                raise ValueError(f"Coluna {nome_tabela}.{nome_coluna} com tipo declarado não existe mais na origem.")
    for tabela in tabelas:
        tipos_declarados = tipos_por_tabela.get(tabela["name"], {})
        for coluna in tabela["columns"]:
            tipo_declarado = tipos_declarados.get(coluna["name"])
            if tipo_declarado is None:
                continue
            if (configuracao["source"]["type"] != "mysql" or tipo_declarado != "BOOL"
                    or coluna["type"].lower() != "tinyint(1)"
                    or coluna["udt_name"].lower() != "tinyint"):
                raise ValueError(
                    f"Tipo declarado de {tabela['name']}.{coluna['name']} incompatível com a origem."
                )
            coluna["bq_type"] = "BOOL"

    tabelas_por_nome = {tabela["name"]: tabela for tabela in tabelas}
    escolhas = {}
    for escolha in selecao:
        nome = escolha.get("name")
        if nome in escolhas:
            raise ValueError(f"Tabela {nome} selecionada mais de uma vez.")
        tabela = tabelas_por_nome.get(nome)
        if tabela is None:
            raise ValueError(f"Tabela selecionada {nome} não existe mais no schema.")
        motivo = motivo_indisponibilidade(tabela)
        if tabela.get("readable") is False:
            motivo = ""
        if motivo != "":
            raise ValueError(f"Tabela {nome}: {motivo}")
        coluna = escolha.get("watermark_column")
        if coluna not in colunas_watermark(tabela):
            raise ValueError(f"Tabela {nome}: coluna de watermark não existe mais.")
        tipo_coluna = next(coluna_atual["udt_name"] for coluna_atual in tabela["columns"] if coluna_atual["name"] == coluna)
        if tipo_coluna not in TIPOS_TEMPORAIS:
            raise ValueError(f"Tabela {nome}: coluna de watermark não é timestamp.")
        if escolha.get("primary_key") != tabela["primary_key"]:
            raise ValueError(f"Tabela {nome}: chave primária mudou; revise a seleção.")
        capacidade = "INSERT_ONLY"
        if tipo_coluna_temporal(coluna) == "ATUALIZACAO":
            capacidade = "INSERT_UPDATE"
        if escolha.get("incremental_capability") != capacidade:
            raise ValueError(f"Tabela {nome}: capacidade incremental inválida.")
        escolhas[nome] = escolha

    for tabela in tabelas:
        escolha = escolhas.get(tabela["name"])
        tabela["incremental_eligible"] = escolha is not None
        if escolha is None:
            tabela["incremental_status"] = "SKIPPED"
            if len(colunas_watermark(tabela)) == 0:
                tabela["incremental_reason"] = "Sem coluna de criação ou atualização reconhecida; full obrigatório."
            else:
                motivo = motivo_indisponibilidade(tabela)
                if motivo == "":
                    tabela["incremental_reason"] = "Não selecionada para incremental; full obrigatório."
                else:
                    tabela["incremental_reason"] = f"{motivo} Full obrigatório."
            tabela["watermark_column"] = None
            tabela["incremental_capability"] = None
        else:
            tabela["incremental_status"] = "ELIGIBLE"
            tabela["watermark_column"] = escolha["watermark_column"]
            tabela["incremental_capability"] = escolha["incremental_capability"]
            tabela["incremental_reason"] = (
                f"Selecionada: {tabela['watermark_column']} "
                f"({tabela['incremental_capability']}); PK declarada."
            )
    return tabelas
