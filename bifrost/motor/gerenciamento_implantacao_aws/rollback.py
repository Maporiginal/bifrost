"""Prévia e reversão da última publicação AWS de um pipeline."""

import argparse
import hashlib
import json
import os
import subprocess
import tempfile
import uuid
import zipfile
from datetime import datetime
from pathlib import Path

import pymysql

from bifrost.motor.gerenciamento_implantacao_aws import remover
from bifrost.motor.gerenciamento_implantacao_aws.regional import sincronizar_agenda_regional
from bifrost.motor.gerenciamento_implantacao_aws.iam import nome_conexao_glue, sincronizar_papel_lambda
from bifrost.motor.gerenciamento_implantacao_aws.terraform_comando import executar_comando, consultar_comando
from bifrost.motor.caminhos import diretorio_terraform, executavel_terraform, preparar_diretorio_projeto
from bifrost.motor.gerenciamento_implantacao_aws.regional import bucket_da_regiao
from bifrost.motor.gerenciamento_implantacao_aws.implantacoes import (
    conferir_conta, consultar_inventario, definir_versao_atual,
    garantir_arn_stepfunctions,
    chave_estado, ler_json_s3, prefixo_versoes, versao_atual,
)


DIRETORIO_PROJETO = preparar_diretorio_projeto()
TERRAFORM = executavel_terraform(DIRETORIO_PROJETO)


def main() -> int:
    argumentos = argparse.ArgumentParser(description="Desfaz a última publicação AWS do pipeline.")
    argumentos.add_argument("configuracao", type=Path)
    argumentos.add_argument("--executar", action="store_true")
    argumentos.add_argument("--confirmar")
    parametros = argumentos.parse_args()
    configuracao = json.loads(parametros.configuracao.read_text(encoding="utf-8"))
    if parametros.executar and parametros.confirmar != configuracao["pipeline_id"]:
        raise ValueError("Confirme o identificador exato do pipeline.")
    sessao = conferir_conta(configuracao)
    atual = versao_atual(sessao, configuracao)
    if atual is not None and atual.get("adopted_without_history") is True:
        raise RuntimeError(
            "Rollback indisponível: esta publicação adotou recursos existentes sem histórico anterior. "
            "Publique uma nova versão; depois dela, será possível reverter para esta versão adotada."
        )
    if atual is not None:
        status_pipeline = consultar_status_pipeline(sessao, configuracao)
        if status_pipeline == "PENDING":
            raise RuntimeError(
                "Rollback bloqueado: existe uma release válida e o pipeline está PENDING. "
                "Uma publicação pode ter falhado parcialmente; não é seguro remover os recursos. "
                "Recupere a última release válida antes de continuar."
            )
    if atual is None or atual["previous_release_id"] is None:
        resumo, ambiente, plano = remover.preparar_plano(configuracao)
        resumo["rollback"] = "Remover a primeira publicação AWS"
        resumo["controle"] = (
            "Desabilitar o pipeline, anular horários e recuar watermarks; "
            "um novo full validado será obrigatório"
        )
        print(json.dumps(resumo, ensure_ascii=False, indent=2), flush=True)
        if parametros.executar:
            remover.marcar_pipeline_desabilitado(configuracao)
            estado_agenda = sincronizar_agenda_regional(sessao, configuracao)
            print(f"Agenda regional: {estado_agenda}.", flush=True)
            remover.executar_remocao(configuracao, resumo, ambiente, plano)
            invalidar_controle_mysql(sessao, configuracao)
            definir_versao_atual(sessao, configuracao, None)
            sincronizar_papel_lambda(sessao, ambiente_iam=configuracao["environment"])
            print("Primeira publicação AWS removida. Datasets, dados e auditoria preservados.", flush=True)
        return 0

    anterior = ler_json_s3(
        sessao.client("s3"),
        prefixo_versoes(configuracao) + atual["previous_release_id"] + "/manifest.json",
        bucket_da_regiao(configuracao["aws_region"]),
    )
    if anterior is None:
        raise RuntimeError("Versão anterior ausente. Rollback bloqueado.")
    if anterior["account"] != atual["account"] or anterior["region"] != atual["region"]:
        raise RuntimeError("Versão anterior pertence a outra conta ou região.")
    if anterior["configuration"]["pipeline_id"] != configuracao["pipeline_id"]:
        raise RuntimeError("Versão anterior pertence a outro pipeline.")
    retrato = anterior.get("control_snapshot")
    controle_restauravel = validar_retrato_controle(retrato, anterior["configuration"])
    inventario_atual = consultar_inventario(sessao, configuracao)
    registrados = recursos_proprios(atual["resources"])
    encontrados = recursos_proprios(inventario_atual)
    if registrados != encontrados:
        raise RuntimeError("Estado AWS diverge da publicação atual; rollback bloqueado para revisão.")
    if any(
        recurso["status"] == "Ausente"
        for recurso in inventario_atual
        if recurso.get("ownership") != "Reutilizado"
    ):
        raise RuntimeError("Há recursos AWS ausentes; rollback bloqueado para revisão.")
    with tempfile.TemporaryDirectory(prefix="bifrost-rollback-") as diretorio:
        pasta = Path(diretorio)
        ambiente, comando = preparar_restauracao(sessao, anterior, pasta)
        plano = pasta / "rollback.tfplan"
        executar_comando(comando + ["plan", "-no-color", "-input=false", "-out=" + str(plano)], env=ambiente, check=True, stdout=subprocess.DEVNULL)
        conteudo = consultar_comando(comando + ["show", "-json", str(plano)], env=ambiente, text=True)
        mudancas = json.loads(conteudo).get("resource_changes", [])
        recursos = []
        for mudanca in mudancas:
            acoes = mudanca["change"]["actions"]
            if acoes == ["no-op"]:
                continue
            if mudanca["type"] not in remover.TIPOS_PERMITIDOS:
                raise RuntimeError(f"Plano contém recurso inesperado: {mudanca['address']}.")
            atual_recurso = mudanca["change"].get("before")
            destino_recurso = mudanca["change"].get("after")
            if atual_recurso is not None:
                remover.validar_pertencimento_recurso(mudanca["type"], atual_recurso, atual["configuration"])
            if destino_recurso is not None:
                remover.validar_pertencimento_recurso(mudanca["type"], destino_recurso, anterior["configuration"])
            recurso = destino_recurso or atual_recurso or {}
            nome = recurso.get("function_name") or recurso.get("name") or recurso.get("key") or recurso.get("id")
            recursos.append({"tipo": mudanca["type"], "nome": nome, "acoes": acoes})
        if controle_restauravel:
            resumo_controle = "Restaurar configuração e recuar watermarks da versão anterior"
        else:
            resumo_controle = "Versão antiga sem retrato completo: exigir novo full antes do incremental"
        resumo = {
            "rollback": "Restaurar a publicação anterior",
            "pipeline_id": configuracao["pipeline_id"],
            "versao_atual": atual["release_id"],
            "versao_destino": anterior["release_id"],
            "regiao": configuracao["aws_region"],
            "recursos_afetados": recursos,
            "preservados": ["datasets BigQuery", "dados S3", "auditoria MySQL"],
            "controle": resumo_controle,
        }
        print(json.dumps(resumo, ensure_ascii=False, indent=2), flush=True)
        if parametros.executar is False:
            return 0
        status_atual = consultar_status_pipeline(sessao, configuracao)
        atualizar_configuracao_mysql(sessao, configuracao, "PENDING")
        try:
            conferir_execucoes_pipeline(sessao, configuracao)
        except Exception:
            atualizar_configuracao_mysql(sessao, configuracao, status_atual)
            raise
        executar_comando(comando + ["apply", "-no-color", "-input=false", str(plano)], env=ambiente, check=True)
        destino = anterior["configuration"]
        destino["storage"]["bucket"] = bucket_da_regiao(destino["aws_region"])
        conta = sessao.client("sts").get_caller_identity()["Account"]
        garantir_arn_stepfunctions(destino, conta)
        cliente_s3 = sessao.client("s3")
        cliente_s3.put_object(
            Bucket=bucket_da_regiao(destino["aws_region"]), Key=destino["storage"]["config_key"],
            Body=json.dumps(destino, ensure_ascii=False).encode("utf-8"), ContentType="application/json",
        )
        status_destino = anterior.get("pipeline_status")
        if status_destino is None:
            status_destino = status_atual
        if controle_restauravel is False:
            status_destino = "PENDING"
            atualizar_configuracao_mysql(
                sessao, destino, "PENDING", invalidar_controle=True,
            )
        else:
            atualizar_configuracao_mysql(
                sessao, destino, "PENDING", retrato_controle=retrato,
            )
        inventario = consultar_inventario(sessao, destino)
        if len(recursos_proprios(inventario)) == 0 or any(
            recurso["status"] == "Ausente"
            for recurso in inventario
            if recurso.get("ownership") != "Reutilizado"
        ):
            raise RuntimeError("Recursos restaurados não passaram na validação AWS; pipeline mantido PENDING.")
        definir_versao_atual(sessao, configuracao, anterior["release_id"])
        sincronizar_papel_lambda(sessao, ambiente_iam=configuracao["environment"])
        atualizar_configuracao_mysql(sessao, destino, status_destino)
        estado_agenda = sincronizar_agenda_regional(sessao, destino)
        print(f"Agenda regional: {estado_agenda}.", flush=True)
        print(f"Publicação {anterior['release_id']} restaurada. Datasets, dados e auditoria preservados.", flush=True)
        if controle_restauravel is False:
            print("Controle sem retrato histórico: execute e valide um full antes de habilitar o incremental.", flush=True)
    return 0


def recursos_proprios(inventario: list[dict]) -> set[tuple[str, str]]:
    return {
        (recurso["type"], recurso["id"])
        for recurso in inventario if recurso.get("ownership") != "Reutilizado"
    }


def preparar_restauracao(sessao, versao: dict, pasta: Path) -> tuple[dict, list[str]]:
    configuracao = versao["configuration"]
    configuracao["storage"]["bucket"] = bucket_da_regiao(configuracao["aws_region"])
    cliente_s3 = sessao.client("s3")
    prefixo = prefixo_versoes(configuracao) + versao["release_id"] + "/"
    for nome, campo in (("glue_entry.py", "glue_script_sha256"), ("runtime.zip", "runtime_zip_sha256")):
        conteudo = cliente_s3.get_object(Bucket=bucket_da_regiao(configuracao["aws_region"]), Key=prefixo + nome)["Body"].read()
        if hashlib.sha256(conteudo).hexdigest() != versao[campo]:
            raise RuntimeError(f"Artefato {nome} não corresponde ao registro da publicação.")
        (pasta / nome).write_bytes(conteudo)
    with zipfile.ZipFile(pasta / "runtime.zip") as pacote:
        nomes_arquivos = set(pacote.namelist())
    prefixo_handler = ""
    if "bifrost/motor/executores/glue/full.py" in nomes_arquivos:
        prefixo_handler = "bifrost.motor.executores.lambda."
    imagem = versao["image_uri"]
    repositorio = f"bifrost-{configuracao['pipeline_id'].replace('_', '-')}-runtime-{configuracao['environment']}"
    digest = imagem.rsplit("@", 1)[-1]
    sessao.client("ecr").describe_images(repositoryName=repositorio, imageIds=[{"imageDigest": digest}])
    bucket = bucket_da_regiao(configuracao["aws_region"])
    bucket_regiao = cliente_s3.get_bucket_location(Bucket=bucket)["LocationConstraint"]
    if bucket_regiao is None:
        bucket_regiao = "us-east-1"
    ambiente = dict(os.environ)
    ambiente.update({
        "AWS_REGION": configuracao["aws_region"], "NO_COLOR": "1", "TF_IN_AUTOMATION": "1",
        "TF_VAR_pipeline_config_json": json.dumps(configuracao),
        "TF_VAR_runtime_zip_path": str(pasta / "runtime.zip"),
        "TF_VAR_glue_script_path": str(pasta / "glue_entry.py"),
        "TF_VAR_config_key": configuracao["storage"]["config_key"],
        "TF_VAR_subnet_id": configuracao["infrastructure"]["subnet_id"],
        "TF_VAR_security_group_id": configuracao["infrastructure"]["security_group_id"],
        "TF_VAR_glue_network_connection": nome_conexao_glue(configuracao),
        "TF_VAR_glue_bigquery_connection": configuracao["infrastructure"]["bigquery_connection"],
        "TF_VAR_image_uri": imagem,
        "TF_VAR_lambda_handler_prefix": prefixo_handler,
    })
    diretorio_infra = diretorio_terraform(
        DIRETORIO_PROJETO, "pipeline", chave_estado(configuracao),
    )
    comando = [str(TERRAFORM), "-chdir=" + str(diretorio_infra)]
    executar_comando(comando + [
        "init", "-no-color", "-input=false", "-reconfigure",
        "-backend-config=bucket=" + bucket,
        "-backend-config=key=" + chave_estado(configuracao),
        "-backend-config=region=" + bucket_regiao,
        "-backend-config=use_lockfile=true",
    ], env=ambiente, check=True, stdout=subprocess.DEVNULL)
    return ambiente, comando


def conferir_execucoes_pipeline(sessao, configuracao: dict) -> None:
    conta = sessao.client("sts").get_caller_identity()["Account"]
    nome_fluxo = f"bifrost-{configuracao['pipeline_id'].replace('_', '-')}-flow-{configuracao['environment']}"
    arn = f"arn:aws:states:{configuracao['aws_region']}:{conta}:stateMachine:{nome_fluxo}"
    stepfunctions = sessao.client("stepfunctions")
    for pagina in stepfunctions.get_paginator("list_executions").paginate(
        stateMachineArn=arn, statusFilter="RUNNING",
    ):
        if len(pagina.get("executions", [])) > 0:
            raise RuntimeError("Há Step Functions ativa para este pipeline. Aguarde e tente novamente.")
    nome_glue = f"bifrost-{configuracao['pipeline_id'].replace('_', '-')}-full-{configuracao['environment']}"
    jobs = sessao.client("glue").get_job_runs(JobName=nome_glue, MaxResults=20)["JobRuns"]
    if any(job["JobRunState"] in {"STARTING", "RUNNING", "STOPPING", "WAITING"} for job in jobs):
        raise RuntimeError("Há Glue full ativo para este pipeline. Aguarde e tente novamente.")


def consultar_status_pipeline(sessao, configuracao: dict) -> str:
    credenciais = boto3_sessao_secret(sessao, configuracao["control"])
    usuario = credenciais.get("username")
    if usuario is None:
        usuario = credenciais["user"]
    conexao = pymysql.connect(
        host=credenciais["host"], port=int(credenciais.get("port", 3306)), user=usuario,
        password=credenciais["password"], database=configuracao["control"]["mysql_database"],
        connect_timeout=10,
    )
    try:
        with conexao.cursor() as cursor:
            cursor.execute(
                "SELECT status FROM tb_bifrost_controle_pipeline "
                "WHERE pipeline_id = %s AND environment = %s",
                (configuracao["pipeline_id"], configuracao["environment"]),
            )
            registro = cursor.fetchone()
        if registro is None:
            raise RuntimeError("Pipeline não encontrado no controle MySQL.")
        return registro[0]
    finally:
        conexao.close()


def validar_retrato_controle(retrato: dict | None, configuracao: dict) -> bool:
    if isinstance(retrato, dict) is False or retrato.get("version") != 1:
        return False
    if isinstance(retrato.get("watermarks"), list) is False:
        return False
    for campo in ("last_incremental_at", "last_full_at"):
        valor = retrato.get(campo)
        if valor is not None:
            try:
                datetime.fromisoformat(valor)
            except (TypeError, ValueError):
                return False
    chaves = set()
    for watermark in retrato["watermarks"]:
        if isinstance(watermark, dict) is False:
            return False
        schema = watermark.get("source_schema")
        tabela = watermark.get("table_name")
        execucao_id = watermark.get("execution_id")
        if not isinstance(schema, str) or not isinstance(tabela, str):
            return False
        if not isinstance(execucao_id, str) or len(execucao_id) != 36:
            return False
        try:
            datetime.fromisoformat(watermark["published_until"])
        except (KeyError, TypeError, ValueError):
            return False
        chave = (schema, tabela)
        if chave in chaves:
            return False
        chaves.add(chave)
    schema_origem = configuracao["source"]["schema"]
    for tabela in configuracao["tables"]:
        if tabela["incremental_status"] == "ELIGIBLE":
            if (schema_origem, tabela["name"]) not in chaves:
                return False
    if retrato["last_full_at"] is None:
        return False
    return True


def invalidar_controle_mysql(sessao, configuracao: dict) -> None:
    controle = configuracao["control"]
    segredo = boto3_sessao_secret(sessao, controle)
    usuario = segredo.get("username")
    if usuario is None:
        usuario = segredo["user"]
    conexao = pymysql.connect(
        host=segredo["host"], port=int(segredo.get("port", 3306)), user=usuario,
        password=segredo["password"], database=controle["mysql_database"], connect_timeout=10,
    )
    try:
        with conexao.cursor() as cursor:
            cursor.execute(
                "UPDATE tb_bifrost_controle_pipeline SET last_incremental_at = NULL, "
                "last_full_at = NULL, updated_at = UTC_TIMESTAMP(6) "
                "WHERE pipeline_id = %s AND environment = %s",
                (configuracao["pipeline_id"], configuracao["environment"]),
            )
            cursor.execute(
                "UPDATE tb_bifrost_controle_tabela_estado SET published_until = '1970-01-01 00:00:00', "
                "execution_id = %s, updated_at = UTC_TIMESTAMP(6) "
                "WHERE pipeline_id = %s AND environment = %s AND published_until IS NOT NULL",
                (str(uuid.uuid4()), configuracao["pipeline_id"], configuracao["environment"]),
            )
            cursor.execute(
                "UPDATE tb_bifrost_controle_incremental SET initialized_at = NULL, full_execution_id = NULL "
                "WHERE pipeline_id = %s AND environment = %s",
                (configuracao["pipeline_id"], configuracao["environment"]),
            )
            registrar_recuo_auditoria(cursor, configuracao, "Controle invalidado; full obrigatório")
        conexao.commit()
    except Exception:
        conexao.rollback()
        raise
    finally:
        conexao.close()


def atualizar_configuracao_mysql(
    sessao, configuracao: dict, status: str,
    retrato_controle: dict | None = None,
    invalidar_controle: bool = False,
) -> None:
    controle = configuracao["control"]
    segredo = boto3_sessao_secret(sessao, controle)
    usuario = segredo.get("username")
    if usuario is None:
        usuario = segredo["user"]
    conexao = pymysql.connect(
        host=segredo["host"], port=int(segredo.get("port", 3306)), user=usuario,
        password=segredo["password"], database=controle["mysql_database"], connect_timeout=10,
    )
    try:
        with conexao.cursor() as cursor:
            if retrato_controle is not None:
                cursor.execute(
                    "UPDATE tb_bifrost_controle_pipeline SET configuration_json = %s, interval_minutes = %s, "
                    "status = %s, last_incremental_at = %s, last_full_at = %s, "
                    "updated_at = UTC_TIMESTAMP(6) WHERE pipeline_id = %s AND environment = %s",
                    (json.dumps(configuracao), configuracao["schedule"]["incremental_interval_minutes"],
                     status, retrato_controle["last_incremental_at"], retrato_controle["last_full_at"],
                     configuracao["pipeline_id"], configuracao["environment"]),
                )
            elif invalidar_controle:
                cursor.execute(
                    "UPDATE tb_bifrost_controle_pipeline SET configuration_json = %s, interval_minutes = %s, "
                    "status = %s, last_incremental_at = NULL, last_full_at = NULL, "
                    "updated_at = UTC_TIMESTAMP(6) WHERE pipeline_id = %s AND environment = %s",
                    (json.dumps(configuracao), configuracao["schedule"]["incremental_interval_minutes"],
                     status, configuracao["pipeline_id"], configuracao["environment"]),
                )
            else:
                cursor.execute(
                    "UPDATE tb_bifrost_controle_pipeline SET configuration_json = %s, interval_minutes = %s, "
                    "status = %s, updated_at = UTC_TIMESTAMP(6) WHERE pipeline_id = %s AND environment = %s",
                    (json.dumps(configuracao), configuracao["schedule"]["incremental_interval_minutes"],
                     status, configuracao["pipeline_id"], configuracao["environment"]),
                )
            if cursor.rowcount == 0:
                raise RuntimeError("Pipeline não encontrado no controle MySQL.")
            if invalidar_controle:
                cursor.execute(
                    "UPDATE tb_bifrost_controle_tabela_estado SET published_until = '1970-01-01 00:00:00', "
                    "execution_id = %s, updated_at = UTC_TIMESTAMP(6) "
                    "WHERE pipeline_id = %s AND environment = %s AND published_until IS NOT NULL",
                    (str(uuid.uuid4()), configuracao["pipeline_id"], configuracao["environment"]),
                )
            if retrato_controle is not None:
                cursor.execute(
                    "SELECT source_schema, table_name, published_until, execution_id "
                    "FROM tb_bifrost_controle_tabela_estado WHERE pipeline_id = %s AND environment = %s AND published_until IS NOT NULL FOR UPDATE",
                    (configuracao["pipeline_id"], configuracao["environment"]),
                )
                atuais = {
                    (schema, tabela): (publicado_ate, execucao_id)
                    for schema, tabela, publicado_ate, execucao_id in cursor.fetchall()
                }
                chaves_retrato = set()
                for watermark in retrato_controle["watermarks"]:
                    chave = (watermark["source_schema"], watermark["table_name"])
                    chaves_retrato.add(chave)
                    publicado_ate = datetime.fromisoformat(watermark["published_until"])
                    execucao_id = watermark["execution_id"]
                    atual = atuais.get(chave)
                    if atual is not None and atual[0] < publicado_ate:
                        publicado_ate = atual[0]
                        execucao_id = atual[1]
                    cursor.execute(
                        "INSERT INTO tb_bifrost_controle_tabela_estado "
                        "(pipeline_id, environment, source_schema, table_name, published_until, execution_id, updated_at) "
                        "VALUES (%s, %s, %s, %s, %s, %s, UTC_TIMESTAMP(6)) "
                        "ON DUPLICATE KEY UPDATE published_until = VALUES(published_until), "
                        "execution_id = VALUES(execution_id), updated_at = UTC_TIMESTAMP(6)",
                        (configuracao["pipeline_id"], configuracao["environment"],
                         chave[0], chave[1], publicado_ate, execucao_id),
                    )
                for chave in atuais:
                    if chave in chaves_retrato:
                        continue
                    cursor.execute(
                        "UPDATE tb_bifrost_controle_tabela_estado SET published_until = '1970-01-01 00:00:00', "
                        "execution_id = %s, updated_at = UTC_TIMESTAMP(6) "
                        "WHERE pipeline_id = %s AND environment = %s AND published_until IS NOT NULL "
                        "AND source_schema = %s AND table_name = %s",
                        (str(uuid.uuid4()), configuracao["pipeline_id"],
                         configuracao["environment"], chave[0], chave[1]),
                    )
            if invalidar_controle or retrato_controle is not None:
                cursor.execute(
                    "UPDATE tb_bifrost_controle_incremental SET decision = 'PENDENTE', watermark_column = NULL, initialized_at = NULL, full_execution_id = NULL "
                    "WHERE pipeline_id = %s AND environment = %s",
                    (configuracao["pipeline_id"], configuracao["environment"]),
                )
                if retrato_controle is not None and "incremental_decisions" in retrato_controle:
                    for decisao in retrato_controle["incremental_decisions"]:
                        cursor.execute(
                            "INSERT INTO tb_bifrost_controle_incremental "
                            "(pipeline_id,environment,source_schema,table_name,decision,watermark_column,changed_by,changed_at,initialized_at,full_execution_id) "
                            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON DUPLICATE KEY UPDATE "
                            "decision=VALUES(decision),watermark_column=VALUES(watermark_column),changed_by=VALUES(changed_by), "
                            "changed_at=VALUES(changed_at),initialized_at=VALUES(initialized_at),full_execution_id=VALUES(full_execution_id)",
                            (configuracao["pipeline_id"], configuracao["environment"], decisao["source_schema"],
                             decisao["table_name"], decisao["decision"], decisao["watermark_column"],
                             decisao["changed_by"], decisao["changed_at"], decisao["initialized_at"], decisao["full_execution_id"]),
                        )
                else:
                    for tabela in configuracao.get("tables", []):
                        decisao = "SOMENTE_FULL"
                        coluna = None
                        if tabela.get("incremental_status") == "ELIGIBLE":
                            decisao = "INCREMENTAL"
                            coluna = tabela["watermark_column"]
                        cursor.execute(
                            "INSERT INTO tb_bifrost_controle_incremental "
                            "(pipeline_id,environment,source_schema,table_name,decision,watermark_column,changed_by,changed_at) "
                            "VALUES (%s,%s,%s,%s,%s,%s,'rollback',UTC_TIMESTAMP(6)) ON DUPLICATE KEY UPDATE "
                            "decision=VALUES(decision),watermark_column=VALUES(watermark_column),changed_by='rollback', "
                            "changed_at=UTC_TIMESTAMP(6),initialized_at=NULL,full_execution_id=NULL",
                            (configuracao["pipeline_id"],configuracao["environment"],configuracao["source"]["schema"],
                             tabela["name"],decisao,coluna),
                        )
            if invalidar_controle or retrato_controle is not None:
                registrar_recuo_auditoria(
                    cursor, configuracao, "Rollback restaurou ou invalidou watermarks",
                )
        conexao.commit()
    except Exception:
        conexao.rollback()
        raise
    finally:
        conexao.close()


def registrar_recuo_auditoria(cursor, configuracao: dict, motivo: str) -> None:
    cursor.execute(
        "INSERT INTO tb_bifrost_auditoria_resultado "
        "(execution_id, pipeline_id, environment, execution_mode, status, started_at, finished_at) "
        "VALUES (%s, %s, %s, 'ROLLBACK', 'SUCCESS', UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))",
        (str(uuid.uuid4()), configuracao["pipeline_id"], configuracao["environment"]),
    )
    cursor.execute(
        "INSERT INTO tb_bifrost_auditoria_evento (execution_id, event_type, message, occurred_at) "
        "VALUES (%s, 'WATERMARK_ROLLBACK', %s, UTC_TIMESTAMP(6))",
        (cursor.lastrowid, motivo),
    )


def boto3_sessao_secret(sessao, controle: dict) -> dict:
    cliente = sessao.client("secretsmanager", region_name=controle["mysql_secret_region"])
    resposta = cliente.get_secret_value(SecretId=controle["mysql_secret"])
    return json.loads(resposta["SecretString"])


def restaurar_release_valida(sessao, configuracao: dict, release_id: str, validar_proprietario=None) -> None:
    """Restaura exatamente a release ativa antes de uma tentativa incompleta."""
    bucket = bucket_da_regiao(configuracao["aws_region"])
    cliente_s3 = sessao.client("s3")
    versao = ler_json_s3(cliente_s3, prefixo_versoes(configuracao) + release_id + "/manifest.json", bucket)
    if versao is None or versao.get("release_id") != release_id:
        raise RuntimeError("Release anterior indisponível; recuperação bloqueada.")
    identidade = sessao.client("sts").get_caller_identity()["Account"]
    if versao.get("account") != identidade or versao.get("region") != configuracao["aws_region"]:
        raise RuntimeError("Release pertence a outra conta ou região; recuperação bloqueada.")
    destino = versao["configuration"]
    if destino["pipeline_id"] != configuracao["pipeline_id"] or destino["environment"] != configuracao["environment"]:
        raise RuntimeError("Release pertence a outro pipeline ou ambiente.")
    retrato = versao.get("control_snapshot")
    if validar_retrato_controle(retrato, destino) is False:
        raise RuntimeError("Release sem retrato válido de controle; recuperação manual necessária.")
    if validar_proprietario is not None:
        validar_proprietario()
    atualizar_configuracao_mysql(sessao, configuracao, "PENDING")
    conferir_execucoes_pipeline(sessao, configuracao)
    inventario = consultar_inventario(sessao, configuracao)
    if recursos_proprios(inventario) != recursos_proprios(versao["resources"]):
        raise RuntimeError("Inventário diverge da release; recuperação bloqueada.")
    if any(recurso["status"] == "Ausente" for recurso in inventario if recurso.get("ownership") != "Reutilizado"):
        raise RuntimeError("Recurso da release ausente; recuperação bloqueada.")
    with tempfile.TemporaryDirectory(prefix="bifrost-recuperacao-") as diretorio:
        pasta = Path(diretorio)
        ambiente, comando = preparar_restauracao(sessao, versao, pasta)
        plano = pasta / "recuperacao.tfplan"
        executar_comando(comando + ["plan", "-no-color", "-input=false", "-out=" + str(plano)], env=ambiente, check=True, stdout=subprocess.DEVNULL)
        conteudo = consultar_comando(comando + ["show", "-json", str(plano)], env=ambiente, text=True)
        for mudanca in json.loads(conteudo).get("resource_changes", []):
            acoes = mudanca["change"]["actions"]
            if acoes == ["no-op"]:
                continue
            if mudanca["type"] not in remover.TIPOS_PERMITIDOS or acoes != ["update"]:
                raise RuntimeError(f"Plano de recuperação contém criação, exclusão ou substituição: {mudanca['address']}.")
            for campo, referencia in (("before", configuracao), ("after", destino)):
                atributos = mudanca["change"].get(campo)
                if atributos is not None:
                    remover.validar_pertencimento_recurso(mudanca["type"], atributos, referencia)
        conferir_execucoes_pipeline(sessao, configuracao)
        if validar_proprietario is not None:
            validar_proprietario()
        executar_comando(comando + ["apply", "-no-color", "-input=false", str(plano)], env=ambiente, check=True)
        if validar_proprietario is not None:
            validar_proprietario()
        cliente_s3.put_object(
            Bucket=bucket, Key=destino["storage"]["config_key"],
            Body=json.dumps(destino, ensure_ascii=False).encode("utf-8"), ContentType="application/json",
        )
        atualizar_configuracao_mysql(sessao, destino, "PENDING", retrato_controle=retrato)
        resultado = consultar_inventario(sessao, destino)
        if recursos_proprios(resultado) != recursos_proprios(versao["resources"]):
            raise RuntimeError("Inventário restaurado diverge da release; pipeline permanece PENDING.")
        if any(recurso["status"] == "Ausente" for recurso in resultado if recurso.get("ownership") != "Reutilizado"):
            raise RuntimeError("Recursos restaurados ausentes; pipeline permanece PENDING.")
        if validar_proprietario is not None:
            validar_proprietario()
        definir_versao_atual(sessao, destino, release_id)
        sincronizar_papel_lambda(sessao, ambiente_iam=destino["environment"])
        atualizar_configuracao_mysql(sessao, destino, versao.get("pipeline_status", "PENDING"))
        sincronizar_agenda_regional(sessao, destino)


if __name__ == "__main__":
    raise SystemExit(main())
