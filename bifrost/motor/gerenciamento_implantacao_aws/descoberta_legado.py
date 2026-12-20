"""Pesquisa referências locais a um dataset antes de uma troca de integração."""

import json
import os
import re

import yaml
from botocore.exceptions import BotoCoreError, ClientError
from pathlib import Path


DIRETORIOS_IGNORADOS = {
    ".git", ".venv", "venv", "node_modules", "__pycache__", ".terraform",
    "dist", "build", ".cache", ".codex", ".local", ".pyenv",
}
EXTENSOES_CODIGO = {".py", ".yml", ".yaml", ".tf", ".json", ".sql", ".js", ".ts"}


class LeitorCloudFormation(yaml.SafeLoader):
    """Lê marcações CloudFormation sem executá-las."""


def ler_marcacao_cloudformation(leitor, sufixo, no):
    if isinstance(no, yaml.ScalarNode):
        valor = leitor.construct_scalar(no)
    elif isinstance(no, yaml.SequenceNode):
        valor = leitor.construct_sequence(no)
    else:
        valor = leitor.construct_mapping(no)
    if sufixo == "Ref":
        return {"Ref": valor}
    return {"Fn::" + sufixo: valor}


LeitorCloudFormation.add_multi_constructor("!", ler_marcacao_cloudformation)


def localizar_datalakes(diretorio_usuario: Path, falhas: list[dict] | None = None) -> list[Path]:
    encontrados = []
    if falhas is None:
        falhas = []
    def registrar_falha(erro: OSError) -> None:
        falhas.append({"path": str(erro.filename), "reason": "não foi possível pesquisar o diretório"})
    for diretorio, subdiretorios, _arquivos in os.walk(diretorio_usuario, followlinks=False, onerror=registrar_falha):
        pasta = Path(diretorio)
        subdiretorios[:] = [nome for nome in subdiretorios if nome not in DIRETORIOS_IGNORADOS and nome.startswith(".") is False]
        if pasta.name.lower() == "datalake":
            if (pasta / "aws-etl").is_dir():
                encontrados.append(pasta)
            subdiretorios.clear()
    return sorted(encontrados)


def procurar_dataset(diretorio_usuario: Path, dataset: str) -> dict:
    if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,1023}", dataset) is None:
        raise ValueError("Dataset RAW inválido para pesquisa local.")
    padrao = re.compile(r"(?<![A-Za-z0-9_])" + re.escape(dataset) + r"(?![A-Za-z0-9_])")
    falhas = []
    raizes = localizar_datalakes(diretorio_usuario, falhas)
    arquivos = []
    for raiz in raizes:
        caminhos = (
            raiz / "aws-etl" / "glue_jobs", raiz / "aws-etl" / "glue-jobs",
            raiz / "aws-etl" / "lambda_functions", raiz / "aws-etl" / "lambda",
            raiz / "lambda",
        )
        for caminho in caminhos:
            if caminho.is_dir() is False:
                continue
            def registrar_falha(erro: OSError) -> None:
                falhas.append({"path": str(erro.filename), "reason": "não foi possível pesquisar o diretório"})
            for pasta, subdiretorios, nomes in os.walk(caminho, followlinks=False, onerror=registrar_falha):
                subdiretorios[:] = [nome for nome in subdiretorios if nome not in DIRETORIOS_IGNORADOS and nome.startswith(".") is False]
                for nome in nomes:
                    arquivo = Path(pasta) / nome
                    if arquivo.suffix.lower() not in EXTENSOES_CODIGO:
                        continue
                    try:
                        if arquivo.stat().st_size > 5_000_000:
                            falhas.append({"path": str(arquivo), "reason": "arquivo grande demais para pesquisar"})
                            continue
                        conteudo = arquivo.read_bytes()
                        texto = conteudo.decode("utf-8")
                    except (OSError, UnicodeError):
                        falhas.append({"path": str(arquivo), "reason": "não foi possível ler o arquivo"})
                        continue
                    linhas = [numero for numero, linha in enumerate(texto.splitlines(), 1) if padrao.search(linha)]
                    if len(linhas) > 0:
                        arquivos.append({
                            "path": str(arquivo), "lines": linhas,
                            "project": str(caminho / arquivo.relative_to(caminho).parts[0]),
                        })
    arquivos.sort(key=lambda arquivo: arquivo["path"])
    return {"dataset": dataset, "roots": [str(raiz) for raiz in raizes], "files": arquivos, "errors": falhas}


def candidatos_locais(pesquisa: dict, regiao_padrao: str) -> tuple[list[dict], list[str]]:
    candidatos = {}
    problemas = []
    projetos = sorted({arquivo["project"] for arquivo in pesquisa["files"]})
    for projeto_nome in projetos:
        projeto = Path(projeto_nome)
        candidatos_anteriores = set(candidatos)
        if projeto.is_dir() is False:
            problemas.append(f"Projeto local inválido: {projeto}.")
            continue
        configuracoes = []
        nomes_configuracoes = {"serverless.yml", "serverless.yaml", "cloudformation.json", "cloudformation.yml", "cloudformation.yaml"}
        def registrar_erro_configuracao(erro: OSError) -> None:
            problemas.append(f"Não foi possível pesquisar as configurações em {erro.filename}.")
        for pasta, subdiretorios, nomes in os.walk(projeto, followlinks=False, onerror=registrar_erro_configuracao):
            subdiretorios[:] = [nome for nome in subdiretorios if nome not in DIRETORIOS_IGNORADOS and nome != "tests" and nome.startswith(".") is False]
            for nome in nomes:
                if nome in nomes_configuracoes:
                    configuracoes.append(Path(pasta) / nome)
        if len(configuracoes) == 0:
            problemas.append(f"Nenhuma configuração de recursos encontrada em {projeto}.")
            continue
        regioes_declaradas = set()
        for arquivo in configuracoes:
            if arquivo.name not in {"serverless.yml", "serverless.yaml"}:
                continue
            try:
                documento = yaml.load(arquivo.read_text(encoding="utf-8"), Loader=LeitorCloudFormation)
            except (OSError, UnicodeError, yaml.YAMLError):
                continue
            if isinstance(documento, dict) and isinstance(documento.get("provider"), dict):
                regiao_declarada = resolver_valor_local(documento["provider"].get("region"), None, None, None)
                if regiao_declarada is not None:
                    regioes_declaradas.add(regiao_declarada)
        regiao_projeto = regiao_padrao
        if len(regioes_declaradas) == 1:
            regiao_projeto = next(iter(regioes_declaradas))
        elif len(regioes_declaradas) > 1:
            regiao_projeto = None
        for arquivo in sorted(configuracoes):
            if any(parte in DIRETORIOS_IGNORADOS or parte == "tests" for parte in arquivo.relative_to(projeto).parts):
                continue
            try:
                conteudo = yaml.load(arquivo.read_text(encoding="utf-8"), Loader=LeitorCloudFormation)
            except (OSError, UnicodeError, yaml.YAMLError):
                problemas.append(f"Não foi possível ler a configuração {arquivo}.")
                continue
            if isinstance(conteudo, dict) is False:
                problemas.append(f"Configuração inválida: {arquivo}.")
                continue
            provedor = conteudo.get("provider") or {}
            if isinstance(provedor, dict) is False:
                problemas.append(f"Provedor não resolvido em {arquivo}.")
                continue
            regiao = resolver_valor_local(provedor.get("region"), None, None, regiao_projeto)
            ambiente = resolver_valor_local(provedor.get("stage"), None, None, "prod")
            servico = resolver_valor_local(conteudo.get("service"), None, ambiente, None)
            if regiao is None or ambiente is None:
                problemas.append(f"Região ou ambiente não resolvido em {arquivo}.")
                continue
            glue = conteudo.get("Glue") or {}
            if isinstance(glue, dict):
                jobs = glue.get("jobs") or []
                if isinstance(jobs, list) is False:
                    problemas.append(f"Jobs Glue não resolvidos em {arquivo}.")
                    jobs = []
                for job in jobs:
                    if isinstance(job, dict) is False:
                        problemas.append(f"Job Glue não resolvido em {arquivo}.")
                        continue
                    nome = resolver_valor_local(job.get("name"), servico, ambiente, None)
                    if nome is None:
                        problemas.append(f"Nome de Glue não resolvido em {arquivo}.")
                    else:
                        candidatos[("glue", regiao, nome)] = {"type": "glue", "name": nome, "region": regiao, "file": str(arquivo)}
            funcoes = conteudo.get("functions") or {}
            if isinstance(funcoes, dict) is False:
                problemas.append(f"Funções Lambda não resolvidas em {arquivo}.")
            if isinstance(funcoes, dict):
                for chave, funcao in funcoes.items():
                    if isinstance(funcao, dict) is False:
                        problemas.append(f"Função {chave} não resolvida em {arquivo}.")
                        continue
                    nome = funcao.get("name")
                    if nome is None and servico is not None:
                        nome = f"{servico}-{ambiente}-{chave}"
                    nome = resolver_valor_local(nome, servico, ambiente, None)
                    if nome is None:
                        problemas.append(f"Nome da Lambda {chave} não resolvido em {arquivo}.")
                    else:
                        candidatos[("lambda", regiao, nome)] = {"type": "lambda", "name": nome, "region": regiao, "file": str(arquivo)}
            recursos_cf = conteudo.get("Resources")
            if recursos_cf is None:
                recursos_embutidos = conteudo.get("resources") or {}
                if isinstance(recursos_embutidos, dict) is False:
                    problemas.append(f"Recursos CloudFormation não resolvidos em {arquivo}.")
                    recursos_embutidos = {}
                recursos_cf = recursos_embutidos.get("Resources", {})
            if isinstance(recursos_cf, dict):
                for recurso in recursos_cf.values():
                    if isinstance(recurso, dict) is False:
                        continue
                    tipo = recurso.get("Type")
                    if tipo not in {"AWS::Glue::Job", "AWS::Lambda::Function"}:
                        continue
                    propriedades = recurso.get("Properties") or {}
                    campo = "Name"
                    tipo_local = "glue"
                    if tipo == "AWS::Lambda::Function":
                        campo = "FunctionName"
                        tipo_local = "lambda"
                    nome = resolver_valor_local(propriedades.get(campo), servico, ambiente, None)
                    if nome is None:
                        problemas.append(f"Nome de {tipo} não resolvido em {arquivo}.")
                    else:
                        candidatos[(tipo_local, regiao, nome)] = {"type": tipo_local, "name": nome, "region": regiao, "file": str(arquivo)}
        if set(candidatos) == candidatos_anteriores:
            problemas.append(f"Nenhum nome de Glue ou Lambda pôde ser identificado em {projeto}.")
    return sorted(candidatos.values(), key=lambda candidato: (candidato["region"], candidato["type"], candidato["name"])), problemas


def resolver_valor_local(valor, servico, ambiente, padrao):
    if valor is None:
        return padrao
    if isinstance(valor, dict) and set(valor) == {"Fn::Sub"}:
        valor = valor["Fn::Sub"]
    if isinstance(valor, str) is False:
        return None
    valor = valor.strip()
    opcao = re.fullmatch(r"\$\{opt:(?:stage|region),\s*['\"]([^'\"]+)['\"]\}", valor)
    if opcao is not None:
        return opcao.group(1)
    if servico is not None:
        valor = valor.replace("${self:service}", servico)
    if ambiente is not None:
        valor = valor.replace("${self:provider.stage}", ambiente).replace("${sls:stage}", ambiente)
    if "${" in valor or valor == "":
        return None
    return valor


def inventariar_aws(sessao, regiao: str, dataset: str, pesquisa: dict, regiao_padrao: str | None = None) -> dict:
    """Consulta somente nomes identificados nos arquivos dos projetos locais."""
    conta = sessao.client("sts").get_caller_identity()["Account"]
    if regiao_padrao is None:
        regiao_padrao = regiao
    candidatos, limitacoes = candidatos_locais(pesquisa, regiao_padrao)
    recursos = []
    for candidato in candidatos:
        if candidato["region"] != regiao:
            continue
        nome = candidato["name"]
        try:
            if candidato["type"] == "glue":
                sessao.client("glue", region_name=regiao).get_job(JobName=nome)
                arn = f"arn:aws:glue:{regiao}:{conta}:job/{nome}"
            else:
                resposta = sessao.client("lambda", region_name=regiao).get_function_configuration(FunctionName=nome)
                arn = resposta["FunctionArn"]
        except ClientError as erro:
            codigo = erro.response.get("Error", {}).get("Code", "")
            if codigo in {"EntityNotFoundException", "ResourceNotFoundException", "404"}:
                limitacoes.append(f"Recurso {nome} ausente em {regiao} ({candidato['file']}).")
            else:
                limitacoes.append(f"Consulta do recurso {nome} falhou em {regiao}: {codigo}.")
            continue
        except BotoCoreError:
            limitacoes.append(f"Não foi possível consultar {nome} em {regiao} ({candidato['file']}).")
            continue
        if candidato["type"] == "lambda" and arn.startswith(f"arn:aws:lambda:{regiao}:{conta}:function:") is False:
            limitacoes.append(f"Lambda {nome} pertence a conta ou região inesperada.")
            continue
        recursos.append({**candidato, "arn": arn, "evidence": f"nome declarado em {candidato['file']}"})
    gatilhos = inventariar_gatilhos(sessao, regiao, recursos)
    return {"account": conta, "region": regiao, "dataset": dataset, "resources": recursos, "triggers": gatilhos, "limitations": limitacoes}


def inventariar_gatilhos(sessao, regiao: str, recursos: list[dict]) -> list[dict]:
    arns = {recurso["arn"] for recurso in recursos}
    nomes_glue = {recurso["name"] for recurso in recursos if recurso["type"] == "glue"}
    encontrados = []
    scheduler = sessao.client("scheduler", region_name=regiao)
    for pagina in scheduler.get_paginator("list_schedules").paginate():
        for resumo in pagina.get("Schedules", []):
            grupo = resumo.get("GroupName", "default")
            agenda = scheduler.get_schedule(Name=resumo["Name"], GroupName=grupo)
            alvo = agenda.get("Target", {})
            destinos, compartilhado = analisar_destinos(sessao, regiao, [alvo], arns, nomes_glue)
            if len(destinos) > 0:
                encontrados.append({"type": "scheduler", "name": resumo["Name"], "group": grupo,
                                    "region": regiao, "state": agenda["State"], "targets": destinos,
                                    "shared": compartilhado})
    eventos = sessao.client("events", region_name=regiao)
    for pagina in eventos.get_paginator("list_rules").paginate():
        for regra in pagina.get("Rules", []):
            if regra.get("ScheduleExpression") is None:
                continue
            alvos = []
            for lote in eventos.get_paginator("list_targets_by_rule").paginate(Rule=regra["Name"], EventBusName=regra.get("EventBusName", "default")):
                alvos.extend(lote.get("Targets", []))
            destinos, compartilhado = analisar_destinos(sessao, regiao, alvos, arns, nomes_glue)
            if len(destinos) > 0:
                encontrados.append({"type": "eventbridge_rule", "name": regra["Name"],
                                    "bus": regra.get("EventBusName", "default"), "region": regiao,
                                    "state": regra["State"], "targets": destinos, "shared": compartilhado})
    glue = sessao.client("glue", region_name=regiao)
    for pagina in glue.get_paginator("get_triggers").paginate():
        for gatilho in pagina.get("Triggers", []):
            if gatilho.get("Type") != "SCHEDULED":
                continue
            acoes = gatilho.get("Actions", [])
            destinos = [acao["JobName"] for acao in acoes if acao.get("JobName") in nomes_glue]
            if len(destinos) > 0:
                encontrados.append({"type": "glue_trigger", "name": gatilho["Name"], "region": regiao,
                                    "state": gatilho["State"], "targets": destinos,
                                    "shared": len(destinos) != len(acoes)})
    return sorted(encontrados, key=lambda gatilho: (gatilho["region"], gatilho["type"], gatilho["name"]))


def analisar_destinos(sessao, regiao: str, alvos: list[dict], arns: set[str], nomes_glue: set[str]) -> tuple[list[str], bool]:
    destinos = []
    compartilhado = False
    for alvo in alvos:
        arn = alvo.get("Arn", "")
        conhecido = False
        for recurso in arns:
            if arn == recurso or arn.startswith(recurso + ":"):
                destinos.append(arn)
                conhecido = True
        if arn == "arn:aws:scheduler:::aws-sdk:glue:startJobRun":
            entrada = json.loads(alvo.get("Input") or "{}")
            nome = entrada.get("JobName")
            if nome in nomes_glue:
                destinos.append(nome)
                conhecido = True
        if ":states:" in arn and ":stateMachine:" in arn:
            definicao = sessao.client("stepfunctions", region_name=regiao).describe_state_machine(stateMachineArn=arn)["definition"]
            if any(recurso in definicao for recurso in arns) or any(nome in definicao for nome in nomes_glue):
                destinos.append(arn)
                conhecido = True
                # Fluxos podem conter destinos dinâmicos; a troca exige revisão manual.
                compartilhado = True
        if conhecido is False:
            compartilhado = True
    return destinos, compartilhado


def contem_dataset(valor, dataset: str) -> bool:
    texto = json.dumps(valor, ensure_ascii=False, default=str)
    padrao = r"(?<![A-Za-z0-9_])" + re.escape(dataset) + r"(?![A-Za-z0-9_])"
    return re.search(padrao, texto) is not None
