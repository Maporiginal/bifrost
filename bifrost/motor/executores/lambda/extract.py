"""Lambda de extração incremental de uma tabela SQL."""

import json
import logging
import uuid
from datetime import datetime, timedelta, timezone
from io import BytesIO

import boto3
import pyarrow.parquet as pq

from bifrost.motor.executores.helper_shared_glue_lambda.common import (
    abrir_controle, abrir_origem, carregar_configuracao, chave_dados, prefixo_execucao,
    finalizar_execucao, iniciar_execucao, linhas_para_arrow, registrar_tabela_execucao,
    gravar_resultado_execucao,
)
from bifrost.motor.executores.helper_shared_glue_lambda.source_engine import FonteDados
from bifrost.motor.executores.helper_shared_glue_lambda.politica_incremental import (
    validar_selecao, copiar_tipos_declarados, TIPOS_TEMPORAIS,
)


def lambda_handler(evento: dict, contexto) -> dict:
    return processar_evento(evento, contexto)


def processar_evento(evento: dict, contexto) -> dict:
    configuracao = carregar_configuracao()
    execucao_id = evento.get("execution_id")
    if execucao_id is None:
        execucao_id = str(uuid.uuid4())
    evento["execution_id"] = execucao_id
    conexao = abrir_controle(configuracao, limitar_operacao=True)
    try:
        id_execucao = iniciar_execucao(conexao, configuracao, execucao_id, "INCREMENTAL")
    finally:
        conexao.close()
    try:
        resultado = executar_extracao(evento, configuracao, contexto)
        conexao = abrir_controle(configuracao, limitar_operacao=True)
        try:
            registrar_tabela_execucao(
                conexao, id_execucao, configuracao, evento["table"], "EXTRACTED",
                extraidas=resultado["row_count"],
            )
        finally:
            conexao.close()
        return resultado
    except Exception as erro:
        try:
            conexao = abrir_controle(configuracao, limitar_operacao=True)
            try:
                finalizar_execucao(conexao, id_execucao, "FAILED", type(erro).__name__)
            finally:
                conexao.close()
        except Exception:
            logging.exception("Não foi possível registrar a falha da extração no controle.")
        raise


def executar_extracao(evento: dict, configuracao: dict, contexto=None) -> dict:
    nome_tabela = evento["table"]
    tabela = evento.get("table_config")
    for candidata in configuracao["tables"]:
        if tabela is None and candidata["name"] == nome_tabela:
            tabela = candidata
            break
    if tabela is None or tabela.get("name") != nome_tabela or len(tabela.get("primary_key", [])) == 0:
        raise ValueError("Tabela não elegível para o incremental.")

    execucao_id = evento.get("execution_id")
    if execucao_id is None:
        execucao_id = str(uuid.uuid4())
    fim_janela = datetime.fromisoformat(evento["window_end"].replace("Z", "+00:00"))
    if fim_janela.tzinfo is None:
        raise ValueError("window_end deve conter timezone.")
    fim_janela = fim_janela.astimezone(timezone.utc)
    inicio_ciclo = evento.get("run_started_at", evento["window_end"])
    prefixo = prefixo_execucao(configuracao, "incremental", inicio_ciclo)

    conexao_controle = abrir_controle(configuracao, limitar_operacao=True)
    try:
        validar_selecao(conexao_controle, configuracao, tabela)
        with conexao_controle.cursor() as cursor:
            cursor.execute(
                "SELECT published_until FROM tb_bifrost_controle_tabela_estado "
                "WHERE pipeline_id = %s AND environment = %s AND source_schema = %s AND table_name = %s",
                (
                    configuracao["pipeline_id"],
                    configuracao["environment"],
                    configuracao["source"]["schema"],
                    nome_tabela,
                ),
            )
            registro = cursor.fetchone()
    finally:
        conexao_controle.close()
    if registro is None or registro[0] is None:
        raise RuntimeError("Execute e valide o full antes do incremental.")
    inicio_janela = registro[0].replace(tzinfo=timezone.utc) - timedelta(minutes=15)

    cliente_s3 = boto3.client("s3")
    bucket = configuracao["storage"]["bucket"]
    partes = []
    total_registros = 0
    fonte = FonteDados(configuracao["source"])
    conexao_origem = abrir_origem(configuracao)
    try:
        colunas_atuais = fonte.descobrir_colunas(conexao_origem, nome_tabela)
        for publicada in configuracao.get("tables", []):
            if publicada["name"] == nome_tabela:
                copiar_tipos_declarados(publicada, colunas_atuais)
                break
        chave_atual = fonte.descobrir_chave_primaria(conexao_origem, nome_tabela)
        if chave_atual != tabela["primary_key"]:
            raise RuntimeError("Chave primária mudou após o planejamento; watermark preservado.")
        coluna_watermark = tabela["watermark_column"]
        temporais = {
            coluna["name"] for coluna in colunas_atuais
            if str(coluna.get("udt_name") or "").lower() in TIPOS_TEMPORAIS
        }
        if coluna_watermark not in temporais:
            raise RuntimeError("Watermark ausente ou não temporal; watermark preservado.")
        colunas = [coluna["name"] for coluna in colunas_atuais]
        for numero_parte, registros in enumerate(fonte.lotes(
            conexao_origem, nome_tabela, colunas_atuais, coluna_watermark,
            inicio_janela, fim_janela,
        )):
            if contexto is not None:
                tempo_restante = contexto.get_remaining_time_in_millis()
                if tempo_restante < 60000:
                    raise TimeoutError("Menos de 60 segundos para concluir a extração; watermark preservado.")
            tabela_arrow = linhas_para_arrow(colunas_atuais, colunas, registros, configuracao["source"], nome_tabela)
            arquivo = BytesIO()
            pq.write_table(tabela_arrow, arquivo, compression="snappy")
            chave = chave_dados(configuracao, inicio_ciclo, nome_tabela, numero_parte)
            cliente_s3.put_object(Bucket=bucket, Key=chave, Body=arquivo.getvalue())
            partes.append(chave)
            total_registros += len(registros)
    finally:
        conexao_origem.close()

    manifesto = {
        "pipeline_id": configuracao["pipeline_id"],
        "environment": configuracao["environment"],
        "table": nome_tabela,
        "execution_id": execucao_id,
        "run_started_at": inicio_ciclo,
        "window_start": inicio_janela.isoformat(),
        "window_end": fim_janela.isoformat(),
        "row_count": total_registros,
        "primary_key": tabela["primary_key"],
        "watermark_column": tabela["watermark_column"],
        "incremental_capability": tabela["incremental_capability"],
        "columns": colunas_atuais,
        "parts": partes,
    }
    chave_manifesto = f"{prefixo}tabelas/{nome_tabela}/manifesto.json"
    cliente_s3.put_object(
        Bucket=bucket,
        Key=chave_manifesto,
        Body=json.dumps(manifesto).encode("utf-8"),
        ContentType="application/json",
    )
    try:
        gravar_resultado_execucao(
            configuracao, "incremental", inicio_ciclo, execucao_id,
            nome_tabela, "EXTRACTED", extraidas=total_registros,
        )
    except Exception:
        logging.exception("Não foi possível gravar o resultado da extração no S3.")
    return {
        "table_config": {chave: tabela[chave] for chave in ("name", "primary_key", "watermark_column", "incremental_capability")},
        "bucket": bucket,
        "manifest_key": chave_manifesto,
        "execution_id": execucao_id,
        "run_started_at": inicio_ciclo,
        "table": nome_tabela,
        "row_count": total_registros,
    }
