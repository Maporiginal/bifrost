"""Lambda que valida o manifesto e publica uma janela incremental no BigQuery."""

import json
import logging
import re
from datetime import datetime

import boto3
from google.cloud import bigquery

from bifrost.motor.executores.helper_shared_glue_lambda.politica_incremental import validar_selecao
from bifrost.motor.executores.helper_shared_glue_lambda.common import (
    abrir_bigquery,
    abrir_controle,
    carregar_configuracao,
    carregar_parquet,
    finalizar_execucao,
    iniciar_execucao,
    nome_tabela_bigquery,
    publicar_watermark,
    prefixo_execucao,
    gravar_resultado_execucao,
    registrar_tabela_execucao,
)
from bifrost.motor.executores.helper_shared_glue_lambda.bigquery_engine import sql_incremental, validar_contrato


def lambda_handler(evento: dict, contexto) -> dict:
    return processar_evento(evento, contexto)


def processar_evento(evento: dict, contexto) -> dict:
    configuracao = carregar_configuracao()
    conexao = abrir_controle(configuracao, limitar_operacao=True)
    try:
        id_execucao = iniciar_execucao(
            conexao, configuracao, evento["execution_id"], "INCREMENTAL"
        )
    finally:
        conexao.close()
    try:
        resultado = executar_carga(evento, configuracao)
        conexao = abrir_controle(configuracao, limitar_operacao=True)
        try:
            registrar_tabela_execucao(
                conexao, id_execucao, configuracao, resultado["table"], "SUCCESS",
                extraidas=evento["row_count"], publicadas=resultado["rows_published"],
            )
            finalizar_execucao(conexao, id_execucao, "SUCCESS")
        finally:
            conexao.close()
        try:
            gravar_resultado_execucao(
                configuracao, "incremental", evento["run_started_at"],
                evento["execution_id"], resultado["table"], "SUCCESS",
                extraidas=evento["row_count"], publicadas=resultado["rows_published"],
                watermark=resultado["window_end"],
            )
        except Exception:
            logging.exception("Não foi possível gravar o resultado incremental no S3.")
        return resultado
    except Exception as erro:
        try:
            conexao = abrir_controle(configuracao, limitar_operacao=True)
            try:
                finalizar_execucao(conexao, id_execucao, "FAILED", type(erro).__name__)
            finally:
                conexao.close()
        except Exception:
            logging.exception("Não foi possível registrar a falha da carga no controle.")
        if evento.get("run_started_at") is not None:
            try:
                gravar_resultado_execucao(
                    configuracao, "incremental", evento["run_started_at"],
                    evento["execution_id"], evento["table"], "FAILED",
                    extraidas=evento.get("row_count"), erro=type(erro).__name__,
                )
            except Exception:
                logging.exception("Não foi possível gravar a falha incremental no S3.")
        raise


def executar_carga(evento: dict, configuracao: dict) -> dict:
    bucket = evento["bucket"]
    if bucket != configuracao["storage"]["bucket"]:
        raise ValueError("Bucket do manifesto não corresponde à configuração.")
    chave_manifesto = evento["manifest_key"]
    prefixo = f"bifrost/{configuracao['environment']}/{configuracao['pipeline_id']}/execucoes/incremental/"
    if chave_manifesto.startswith(prefixo) is False:
        raise ValueError("Manifesto fora do prefixo do pipeline.")
    cliente_s3 = boto3.client("s3")
    resposta = cliente_s3.get_object(Bucket=bucket, Key=chave_manifesto)
    manifesto = json.loads(resposta["Body"].read())
    nome_tabela = manifesto["table"]
    if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", nome_tabela) is None:
        raise ValueError("Nome de tabela incompatível com BigQuery.")
    if manifesto["pipeline_id"] != configuracao["pipeline_id"]:
        raise ValueError("Manifesto pertence a outro pipeline.")
    if manifesto["environment"] != configuracao["environment"]:
        raise ValueError("Manifesto pertence a outro ambiente.")
    prefixo_ciclo = prefixo_execucao(configuracao, "incremental", manifesto["run_started_at"])
    if chave_manifesto != f"{prefixo_ciclo}tabelas/{nome_tabela}/manifesto.json":
        raise ValueError("Manifesto não corresponde à execução e tabela esperadas.")
    if manifesto["execution_id"] != evento["execution_id"]:
        raise ValueError("Identificador da execução difere do evento.")
    if manifesto["row_count"] > 0 and len(manifesto["parts"]) == 0:
        raise ValueError("Manifesto sem partes para uma janela com registros.")
    tabela = evento.get("table_config")
    for candidata in configuracao["tables"]:
        if tabela is None and candidata["name"] == nome_tabela:
            tabela = candidata
            break
    if tabela is None or tabela.get("name") != nome_tabela or len(tabela.get("primary_key", [])) == 0:
        raise ValueError("Tabela não elegível para o incremental.")
    if manifesto["primary_key"] != tabela["primary_key"]:
        raise ValueError("Chave primária do manifesto difere da configuração.")
    if manifesto.get("watermark_column") != tabela.get("watermark_column"):
        raise ValueError("Coluna de watermark do manifesto difere da configuração.")
    if manifesto.get("incremental_capability") != tabela.get("incremental_capability"):
        raise ValueError("Capacidade incremental do manifesto difere da configuração.")

    conexao_validacao = abrir_controle(configuracao, limitar_operacao=True)
    try:
        validar_selecao(conexao_validacao, configuracao, tabela)
    finally:
        conexao_validacao.close()

    cliente_bigquery = abrir_bigquery(configuracao)
    destino = configuracao["destination"]
    raw = nome_tabela_bigquery(configuracao, destino["raw_dataset"], nome_tabela)
    validar_contrato(cliente_bigquery, raw, [], adicionar=True)

    staging = None
    try:
        if manifesto["row_count"] > 0:
            nome_staging = f"_bifrost_{nome_tabela}_{manifesto['execution_id'].replace('-', '')}"
            staging = nome_tabela_bigquery(configuracao, destino["temp_dataset"], nome_staging)
            for numero_parte, chave in enumerate(manifesto["parts"]):
                if chave.startswith(f"{prefixo_ciclo}tabelas/{nome_tabela}/") is False:
                    raise ValueError("Parte fora do prefixo do pipeline.")
                dados = cliente_s3.get_object(Bucket=bucket, Key=chave)["Body"].read()
                if numero_parte == 0:
                    modo_gravacao = bigquery.WriteDisposition.WRITE_TRUNCATE
                else:
                    modo_gravacao = bigquery.WriteDisposition.WRITE_APPEND
                carregar_parquet(cliente_bigquery, dados, staging, modo_gravacao)
            tabela_staging = cliente_bigquery.get_table(staging)
            if tabela_staging.num_rows != manifesto["row_count"]:
                raise RuntimeError("Contagem do staging difere do manifesto.")

            campos_staging = {campo.name for campo in tabela_staging.schema}
            colunas_manifesto = manifesto.get("columns")
            if colunas_manifesto is None:
                colunas_manifesto = tabela["columns"]
            colunas_presentes = [coluna for coluna in colunas_manifesto if coluna["name"] in campos_staging]
            from bifrost.motor.executores.helper_shared_glue_lambda.bigquery_engine import TIPOS_EQUIVALENTES
            from bifrost.motor.executores.helper_shared_glue_lambda.tipos_estruturados import tipo_array_postgres
            campos_por_nome = {campo.name: campo for campo in tabela_staging.schema}
            for coluna in colunas_presentes:
                elemento_esperado = tipo_array_postgres(coluna)
                campo = campos_por_nome[coluna["name"]]
                if elemento_esperado is None:
                    continue
                tipo_esperado = f"ARRAY<{elemento_esperado}>"
                tipo_atual = TIPOS_EQUIVALENTES.get(campo.field_type, campo.field_type)
                if campo.mode == "REPEATED":
                    tipo_atual = f"ARRAY<{tipo_atual}>"
                if (tipo_esperado.startswith("ARRAY<") or tipo_atual.startswith("ARRAY<")) and tipo_atual != tipo_esperado:
                    raise RuntimeError(f"Staging incompatível na coluna {campo.name}: {tipo_atual}; esperado {tipo_esperado}.")
            for chave_primaria in tabela["primary_key"]:
                if chave_primaria not in campos_staging:
                    raise RuntimeError("Chave primária ausente no staging.")
            if tabela["watermark_column"] not in campos_staging:
                raise RuntimeError("Coluna de watermark ausente no staging.")
            contrato = validar_contrato(cliente_bigquery, raw, colunas_presentes, adicionar=True)
            consulta = sql_incremental(
                raw, staging, colunas_presentes, tabela["primary_key"], contrato,
                tabela["watermark_column"], tabela["incremental_capability"],
            )
            cliente_bigquery.query(consulta).result()

    finally:
        if staging is not None:
            cliente_bigquery.delete_table(staging, not_found_ok=True)

    fim_janela = datetime.fromisoformat(manifesto["window_end"])
    conexao = abrir_controle(configuracao, limitar_operacao=True)
    try:
        validar_selecao(conexao, configuracao, tabela)
        publicar_watermark(
            conexao,
            configuracao,
            nome_tabela,
            fim_janela,
            manifesto["execution_id"],
        )
    finally:
        conexao.close()
    return {
        "table": nome_tabela,
        "execution_id": manifesto["execution_id"],
        "rows_published": manifesto["row_count"],
        "window_end": manifesto["window_end"],
    }
