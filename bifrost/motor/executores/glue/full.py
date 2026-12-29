"""Carga full com validação e publicação isoladas por tabela."""

import argparse
import json
import logging
import os
import time
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor

import boto3
from google.api_core.exceptions import NotFound
from google.cloud import bigquery

from bifrost.motor.executores.helper_shared_glue_lambda.bigquery_engine import criar_campo_bigquery, sql_full, tipo_raw, tipo_staging as tipo_staging, validar_contrato as validar_contrato
from bifrost.motor.executores.glue.spark_full import contar_bigquery, processar_tabela_spark
from bifrost.motor.executores.helper_shared_glue_lambda.common import (
    abrir_bigquery, abrir_controle, abrir_origem, carregar_parquet as carregar_parquet, chave_dados as chave_dados,
    finalizar_execucao, iniciar_execucao, linhas_para_arrow as linhas_para_arrow, nome_tabela_bigquery,
    publicar_watermark, registrar_tabela_execucao, gravar_resultado_execucao,
    prefixo_execucao, ler_secret,
)
from bifrost.motor.executores.helper_shared_glue_lambda.source_engine import FonteDados
from bifrost.motor.executores.helper_shared_glue_lambda.politica_incremental import preparar_catalogo, confirmar_full


def main() -> int:
    argumentos = argparse.ArgumentParser()
    argumentos.add_argument("--config-bucket", required=True)
    argumentos.add_argument("--config-key", required=True)
    argumentos.add_argument("--full-request-id", required=True)
    parametros, _ = argumentos.parse_known_args()
    resposta = boto3.client("s3").get_object(
        Bucket=parametros.config_bucket, Key=parametros.config_key,
    )
    configuracao = json.loads(resposta["Body"].read())
    executar_full(configuracao, parametros.full_request_id)
    return 0


def executar_full(configuracao: dict, pedido_full: str) -> dict:
    inicio_full = datetime.now(timezone.utc)
    conexao_controle = abrir_controle(configuracao)
    id_execucao = None
    executor = None
    try:
        with conexao_controle.cursor() as cursor:
            cursor.execute(
                "SELECT lock_mode, owner_execution_id, block_incremental, full_request_id, "
                "full_request_lease_until FROM tb_bifrost_controle_pipeline WHERE pipeline_id = %s "
                "AND environment = %s",
                (configuracao["pipeline_id"], configuracao["environment"]),
            )
            reserva = cursor.fetchone()
        validar_reserva_full(reserva, pedido_full, inicio_full)

        id_execucao = iniciar_execucao(conexao_controle, configuracao, pedido_full, "FULL")
        politicas_vazio = carregar_politicas_vazio(conexao_controle, configuracao)
        cliente_bigquery = abrir_bigquery(configuracao)
        cliente_s3 = boto3.client("s3")
        tabelas_publicadas = []
        tabelas_falhas = []
        tabelas_vazias = []
        tabelas_sem_leitura = []
        divergencias_contagem = []
        resultados_tabelas = {}
        atualizar_catalogo_full(conexao_controle, configuracao)
        pendentes = configuracao.get("pendencias_incrementais_full", [])
        if pendentes:
            with conexao_controle.cursor() as cursor:
                cursor.execute(
                    "INSERT INTO tb_bifrost_auditoria_evento (execution_id, event_type, message, details, occurred_at) "
                    "VALUES (%s, 'FULL_PENDING_DECISIONS', 'Tabelas aguardando decisão incremental', %s, UTC_TIMESTAMP(6))",
                    (id_execucao, json.dumps(pendentes, ensure_ascii=False)),
                )
            conexao_controle.commit()
        maximo_tabelas = preparar_tabelas_full(configuracao)
        executor = ThreadPoolExecutor(max_workers=maximo_tabelas, thread_name_prefix="bifrost-full")
        tarefas = agendar_tabelas_full(executor, configuracao, pedido_full, cliente_bigquery, cliente_s3, inicio_full)
        for tabela, tarefa in zip(configuracao["tables"], tarefas):
            nome_tabela = tabela["name"]
            raw = nome_tabela_bigquery(
                configuracao, configuracao["destination"]["raw_dataset"], nome_tabela,
            )
            staging = nome_tabela_bigquery(
                configuracao, configuracao["destination"]["temp_dataset"],
                f"_bifrost_full_{nome_tabela}_{pedido_full.replace('-', '')}",
            )
            backup = nome_tabela_bigquery(
                configuracao, configuracao["destination"]["temp_dataset"],
                f"_bifrost_backup_{nome_tabela}_{pedido_full.replace('-', '')}",
            )
            raw_existia = False
            publicacao_iniciada = False
            restauracao_falhou = False
            if tarefa is None:
                mensagem = "Sem permissão de leitura na origem."
                registrar_tabela_execucao(conexao_controle, id_execucao, configuracao, nome_tabela, "SKIPPED_PERMISSION", erro=mensagem)
                tabelas_sem_leitura.append({"table": nome_tabela, "reason": mensagem})
                resultados_tabelas[nome_tabela] = {"status": "SKIPPED_PERMISSION", "rows_extracted": None, "rows_published": None, "watermark": None, "error": mensagem}
                continue
            try:
                retorno_tabela = tarefa.result()
                quantidade, colunas_atuais = retorno_tabela[:2]
                metricas_tabela = {}
                if len(retorno_tabela) > 2:
                    metricas_tabela = retorno_tabela[2]
                divergencia_contagem = metricas_tabela.get("count_divergence")
                inicio_publicacao = time.monotonic()
                if quantidade == 0:
                    confirmar_origem_vazia(configuracao, nome_tabela)
                    if nome_tabela in politicas_vazio:
                        try:
                            cliente_bigquery.get_table(raw)
                            raw_existia = True
                        except NotFound:
                            raw_existia = False
                        if raw_existia:
                            cliente_bigquery.copy_table(raw, backup).result()
                        from bifrost.motor.executores.helper_shared_glue_lambda.common import schema_bigquery
                        esquema = schema_bigquery(colunas_atuais)
                        cliente_bigquery.create_table(bigquery.Table(staging, schema=esquema))
                        contrato = {coluna["name"]: tipo_raw(coluna) for coluna in colunas_atuais}
                        publicacao_iniciada = True
                        cliente_bigquery.query(
                            sql_full(raw, staging, colunas_atuais, contrato),
                        ).result()
                        if contar_bigquery(cliente_bigquery, raw) != 0:
                            raise RuntimeError("RAW não ficou vazia após a publicação.")
                        if tabela["incremental_status"] == "ELIGIBLE":
                            confirmar_watermark_full(conexao_controle, configuracao, tabela, inicio_full, pedido_full)
                        registrar_tabela_execucao(
                            conexao_controle, id_execucao, configuracao, nome_tabela,
                            "EMPTY_APPROVED", extraidas=0, publicadas=0,
                        )
                        tabelas_publicadas.append(nome_tabela)
                        watermark_publicado = None
                        if tabela["incremental_status"] == "ELIGIBLE":
                            watermark_publicado = inicio_full.isoformat()
                        resultados_tabelas[nome_tabela] = {
                            "status": "EMPTY_APPROVED", "rows_extracted": 0,
                            "rows_published": 0, "watermark": watermark_publicado,
                            "error": None,
                        }
                        logging.info(
                            "Métricas full %s: publicação RAW %.3fs",
                            nome_tabela, time.monotonic() - inicio_publicacao,
                        )
                    else:
                        resultado_vazio = tratar_origem_vazia(
                            conexao_controle, configuracao, tabela, raw, colunas_atuais,
                            cliente_bigquery, inicio_full, pedido_full,
                        )
                        registrar_tabela_execucao(
                            conexao_controle, id_execucao, configuracao, nome_tabela,
                            "EMPTY_SOURCE", extraidas=0, publicadas=0,
                        )
                        tabelas_vazias.append(resultado_vazio)
                        resultados_tabelas[nome_tabela] = {
                            "status": "EMPTY_SOURCE", "rows_extracted": 0,
                            "rows_published": 0, "watermark": None, "error": None,
                        }
                        logging.info(
                            "Métricas full %s: preservação RAW %.3fs",
                            nome_tabela, time.monotonic() - inicio_publicacao,
                        )
                    continue
                try:
                    cliente_bigquery.get_table(raw)
                    raw_existia = True
                except NotFound:
                    raw_existia = False
                if raw_existia:
                    cliente_bigquery.copy_table(raw, backup).result()
                contrato = {coluna["name"]: tipo_raw(coluna) for coluna in colunas_atuais}
                publicacao_iniciada = True
                publicar_raw_full(
                    cliente_bigquery, raw, staging, colunas_atuais, contrato,
                    quantidade, nome_tabela,
                )
                if tabela["incremental_status"] == "ELIGIBLE":
                    confirmar_watermark_full(conexao_controle, configuracao, tabela, inicio_full, pedido_full)
                aviso_contagem = None
                if divergencia_contagem is not None:
                    aviso_contagem = json.dumps(divergencia_contagem, ensure_ascii=False)
                registrar_tabela_execucao(
                    conexao_controle, id_execucao, configuracao, nome_tabela,
                    "SUCCESS", extraidas=quantidade, publicadas=quantidade,
                    erro=aviso_contagem,
                )
                if divergencia_contagem is not None:
                    divergencias_contagem.append(divergencia_contagem)
                tabelas_publicadas.append(nome_tabela)
                watermark_publicado = None
                if tabela["incremental_status"] == "ELIGIBLE":
                    watermark_publicado = inicio_full.isoformat()
                resultados_tabelas[nome_tabela] = {
                    "status": "SUCCESS", "rows_extracted": quantidade,
                    "rows_published": quantidade, "watermark": watermark_publicado,
                    "error": None,
                    "count_divergence": divergencia_contagem,
                }
                logging.info(
                    "Métricas full %s: publicação RAW %.3fs",
                    nome_tabela, time.monotonic() - inicio_publicacao,
                )
            except Exception as erro:
                logging.exception("Falha no full da tabela %s", nome_tabela)
                conexao_controle.rollback()
                if publicacao_iniciada:
                    try:
                        restaurar_raw(cliente_bigquery, raw, backup, raw_existia)
                    except Exception:
                        logging.exception("Falha ao restaurar RAW de %s", nome_tabela)
                        restauracao_falhou = True
                        raise RuntimeError(
                            f"RAW de {nome_tabela} pode ter sido alterada; revisão manual necessária."
                        ) from erro
                registrar_tabela_execucao(
                    conexao_controle, id_execucao, configuracao, nome_tabela,
                    "FAILED", erro=resumir_falha(erro, nome_tabela)[:2000],
                )
                tabelas_falhas.append({
                    "table": nome_tabela, "status": "FAILED",
                    "cause": resumir_falha(erro, nome_tabela),
                })
                resultados_tabelas[nome_tabela] = {
                    "status": "FAILED", "rows_extracted": None,
                    "rows_published": None, "watermark": None,
                    "error": resumir_falha(erro, nome_tabela),
                }
            finally:
                limpar_temporarios_full(cliente_bigquery, staging, backup, restauracao_falhou, nome_tabela)

        executor.shutdown(wait=True)
        executor = None
        status = calcular_status_full(tabelas_publicadas, tabelas_vazias, tabelas_falhas)
        if status == "SUCCESS":
            registrar_ultimo_full(conexao_controle, configuracao, inicio_full)
        finalizar_execucao(conexao_controle, id_execucao, status)
        if status == "SUCCESS" and (tabelas_vazias or tabelas_sem_leitura or divergencias_contagem
                                    or configuracao.get("pendencias_incrementais_full")):
            enviar_resumo_full(
                configuracao, pedido_full, status, tabelas_falhas, tabelas_vazias, tabelas_sem_leitura, divergencias_contagem,
            )
        resultado = {
            "execution_id": pedido_full, "status": status,
            "run_started_at": inicio_full.isoformat(),
            "tables_published": tabelas_publicadas, "tables_failed": tabelas_falhas,
            "tables_empty": tabelas_vazias,
            "tables_skipped_permission": tabelas_sem_leitura,
            "count_divergences": divergencias_contagem,
            "table_results": resultados_tabelas,
        }
        gravar_resumo_full(configuracao, cliente_s3, inicio_full, pedido_full, resultados_tabelas, resultado)
        if status == "FAILED":
            raise FullFalhou(json.dumps(resultado, ensure_ascii=False))
        return resultado
    except FullFalhou:
        raise
    except Exception as erro:
        logging.exception("Falha estrutural no full do pipeline %s", configuracao["pipeline_id"])
        conexao_controle.rollback()
        if id_execucao is not None:
            finalizar_execucao(conexao_controle, id_execucao, "FAILED", type(erro).__name__)
        raise FullFalhou(str(erro)) from erro
    finally:
        if executor is not None:
            executor.shutdown(wait=True)
        conexao_controle.close()


def confirmar_watermark_full(conexao_controle, configuracao: dict, tabela: dict, inicio_full: datetime, pedido_full: str) -> None:
    publicar_watermark(
        conexao_controle, configuracao, tabela["name"], inicio_full,
        pedido_full, confirmar=False,
    )
    confirmar_full(conexao_controle, configuracao, tabela, pedido_full)


def limpar_temporarios_full(cliente_bigquery, staging: str, backup: str, restauracao_falhou: bool, nome_tabela: str) -> None:
    try:
        cliente_bigquery.delete_table(staging, not_found_ok=True)
        if restauracao_falhou is False:
            cliente_bigquery.delete_table(backup, not_found_ok=True)
    except Exception:
        logging.exception("Não foi possível limpar staging/backup de %s", nome_tabela)


def publicar_raw_full(cliente_bigquery, raw: str, staging: str, colunas: list, contrato: dict, quantidade: int, nome_tabela: str) -> None:
    cliente_bigquery.query(sql_full(raw, staging, colunas, contrato)).result()
    quantidade_raw = contar_bigquery(cliente_bigquery, raw)
    if quantidade_raw != quantidade:
        raise RuntimeError(
            f"Contagem divergente na RAW de {nome_tabela}: "
            f"manifesto={quantidade}, RAW={quantidade_raw}."
        )


def restaurar_raw(cliente_bigquery, raw: str, backup: str, raw_existia: bool) -> None:
    if raw_existia:
        configuracao_copia = bigquery.CopyJobConfig(
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        )
        cliente_bigquery.copy_table(backup, raw, job_config=configuracao_copia).result()
    else:
        cliente_bigquery.delete_table(raw, not_found_ok=True)


def gravar_resumo_full(configuracao: dict, cliente_s3, inicio_full: datetime, pedido_full: str, resultados_tabelas: dict, resultado: dict) -> None:
    prefixo = prefixo_execucao(configuracao, "full", inicio_full.isoformat())
    try:
        for tabela in configuracao["tables"]:
            nome_tabela = tabela["name"]
            resultado_tabela = resultados_tabelas[nome_tabela]
            erro_tabela = resultado_tabela["error"]
            if resultado_tabela.get("count_divergence") is not None:
                erro_tabela = json.dumps(resultado_tabela["count_divergence"], ensure_ascii=False)
            gravar_resultado_execucao(
                configuracao, "full", inicio_full.isoformat(), pedido_full,
                nome_tabela, resultado_tabela["status"],
                extraidas=resultado_tabela["rows_extracted"],
                publicadas=resultado_tabela["rows_published"],
                watermark=resultado_tabela["watermark"],
                erro=erro_tabela,
            )
        cliente_s3.put_object(
            Bucket=configuracao["storage"]["bucket"],
            Key=prefixo + "resumo-execucao.json",
            Body=json.dumps(resultado, ensure_ascii=False).encode("utf-8"),
            ContentType="application/json",
        )
    except Exception:
        logging.exception("Não foi possível gravar o resumo do full no S3; consulte a auditoria MySQL.")


def atualizar_catalogo_full(conexao_controle, configuracao: dict) -> None:
    origem = configuracao.get("source", {})
    if "secret_name" in origem and "secret_region" in origem:
        fonte = FonteDados(origem, ler_secret(origem["secret_name"], origem["secret_region"]))
        atuais = fonte.descobrir_tabelas(permitir_vazio=True)
        atuais = fonte.complementar_tabelas_ocultas(atuais, configuracao["tables"])
        configuracao["tables"], configuracao["pendencias_incrementais_full"] = preparar_catalogo(conexao_controle, configuracao, atuais)
        conexao_controle.commit()


def registrar_ultimo_full(conexao_controle, configuracao: dict, inicio_full: datetime) -> None:
    with conexao_controle.cursor() as cursor:
        cursor.execute(
            "UPDATE tb_bifrost_controle_pipeline SET last_full_at = %s, "
            "updated_at = UTC_TIMESTAMP(6) WHERE pipeline_id = %s AND environment = %s",
            (inicio_full.replace(tzinfo=None), configuracao["pipeline_id"],
             configuracao["environment"]),
        )
    conexao_controle.commit()


def calcular_status_full(tabelas_publicadas: list, tabelas_vazias: list, tabelas_falhas: list) -> str:
    if len(tabelas_falhas) == 0 and len(tabelas_publicadas) + len(tabelas_vazias) > 0:
        return "SUCCESS"
    if len(tabelas_publicadas) > 0 or len(tabelas_vazias) > 0:
        return "PARTIAL_SUCCESS"
    return "FAILED"


def agendar_tabelas_full(executor, configuracao: dict, pedido_full: str, cliente_bigquery, cliente_s3, inicio_full: datetime) -> list:
    tarefas = []
    for tabela_pendente in configuracao["tables"]:
        staging_pendente = nome_tabela_bigquery(
            configuracao, configuracao["destination"]["temp_dataset"],
            f"_bifrost_full_{tabela_pendente['name']}_{pedido_full.replace('-', '')}",
        )
        if tabela_pendente.get("readable") is False:
            tarefas.append(None)
        else:
            tarefas.append(executor.submit(
                processar_tabela, configuracao, tabela_pendente, pedido_full,
                staging_pendente, cliente_bigquery, cliente_s3, inicio_full.isoformat(),
            ))
    return tarefas


def preparar_tabelas_full(configuracao: dict) -> int:
    tabelas_selecionadas = []
    for tabela in configuracao["tables"]:
        if tabela.get("full_enabled") == 1:
            tabelas_selecionadas.append(tabela)
    if len(tabelas_selecionadas) == 0:
        raise ValueError("Nenhuma tabela habilitada para full no MySQL de controle.")
    configuracao["tables"] = tabelas_selecionadas
    logging.warning("Seleção de full no MySQL: %s tabelas.", len(tabelas_selecionadas))
    maximo_tabelas = int(configuracao.get("full", {}).get("max_parallel_tables", 8))
    if maximo_tabelas < 1 or maximo_tabelas > 8:
        raise ValueError("full.max_parallel_tables deve estar entre 1 e 8.")
    logging.warning("Full usando até %s tabelas simultâneas.", maximo_tabelas)
    return maximo_tabelas


def validar_reserva_full(reserva, pedido_full: str, inicio_full: datetime) -> None:
    if reserva is None or reserva[0] != "FULL" or reserva[1] != pedido_full:
        raise RuntimeError("Glue full sem lock reservado pela Step Functions individual.")
    if reserva[2] != 1 or reserva[3] != pedido_full:
        raise RuntimeError("Reserva full inválida; publicação bloqueada.")
    if reserva[4] <= inicio_full.replace(tzinfo=None):
        raise RuntimeError("Lease da reserva full expirou; publicação bloqueada.")


def carregar_politicas_vazio(conexao_controle, configuracao: dict) -> set[str]:
    with conexao_controle.cursor() as cursor:
        cursor.execute(
            "SELECT table_name FROM tb_bifrost_controle_tabela_estado "
            "WHERE pipeline_id = %s AND environment = %s AND source_schema = %s "
            "AND allow_empty_full = TRUE",
            (configuracao["pipeline_id"], configuracao["environment"],
             configuracao["source"]["schema"]),
        )
        return {registro[0] for registro in cursor.fetchall()}


def confirmar_origem_vazia(configuracao: dict, nome_tabela: str) -> None:
    fonte = FonteDados(configuracao["source"])
    conexao = abrir_origem(configuracao)
    try:
        if fonte.tipo == "mysql":
            identificador = fonte._identificador_mysql
            consulta = (
                f"SELECT 1 FROM {identificador(fonte.schema)}."
                f"{identificador(nome_tabela)} LIMIT 1"
            )
        else:
            from psycopg2 import sql
            consulta = sql.SQL("SELECT 1 FROM {}.{} LIMIT 1").format(
                sql.Identifier(fonte.schema), sql.Identifier(nome_tabela),
            )
        with conexao.cursor() as cursor:
            cursor.execute(consulta)
            if cursor.fetchone() is not None:
                raise RuntimeError("Origem deixou de estar vazia durante o full; RAW preservada.")
    finally:
        conexao.close()


def resumir_falha(erro: Exception, nome_tabela: str) -> str:
    import pymysql
    causa = erro
    while causa.__cause__ is not None:
        causa = causa.__cause__
    if isinstance(causa, pymysql.err.OperationalError):
        codigo = causa.args[0]
        if codigo in {2006, 2013}:
            return f"Conexão MySQL perdida durante a leitura de {nome_tabela} ({codigo})"
    return f"{type(causa).__name__}: {str(causa)[:250]}"



def tratar_origem_vazia(
    conexao_controle, configuracao: dict, tabela: dict, raw: str,
    colunas_atuais: list[dict], cliente_bigquery, inicio_full: datetime,
    pedido_full: str,
) -> dict:
    nome_tabela = tabela["name"]
    try:
        tabela_raw = cliente_bigquery.get_table(raw)
    except NotFound:
        tabela_raw = None
    if tabela_raw is None:
        esquema = []
        for coluna in colunas_atuais:
            nome_coluna = coluna["name"]
            tipo_coluna = tipo_raw(coluna)
            campo = criar_campo_bigquery(nome_coluna, tipo_coluna)
            esquema.append(campo)
        cliente_bigquery.create_table(bigquery.Table(raw, schema=esquema))
        acao_raw = "CREATED_EMPTY"
        linhas_raw = 0
    else:
        acao_raw = "PRESERVED"
        linhas_raw = tabela_raw.num_rows

    if tabela["incremental_status"] == "ELIGIBLE":
        with conexao_controle.cursor() as cursor:
            cursor.execute(
                "SELECT published_until FROM tb_bifrost_controle_tabela_estado "
                "WHERE pipeline_id = %s AND environment = %s "
                "AND source_schema = %s AND table_name = %s",
                (
                    configuracao["pipeline_id"], configuracao["environment"],
                    configuracao["source"]["schema"], nome_tabela,
                ),
            )
            watermark_existente = cursor.fetchone()
        if (watermark_existente is None or watermark_existente[0] is None) and tabela_raw is None:
            publicar_watermark(
                conexao_controle, configuracao, nome_tabela, inicio_full, pedido_full,
                confirmar=False,
            )
            confirmar_full(conexao_controle, configuracao, tabela, pedido_full)
            acao_watermark = "CREATED"
        else:
            acao_watermark = "PRESERVED"
    else:
        acao_watermark = "NOT_APPLICABLE"
    return {
        "table": nome_tabela, "raw_action": acao_raw,
        "raw_rows": linhas_raw, "watermark_action": acao_watermark,
    }

def processar_tabela(
    configuracao: dict, tabela: dict, pedido_full: str, staging: str,
    cliente_bigquery, cliente_s3, inicio_ciclo: str | None = None,
) -> tuple[int, list[dict], dict]:
    if inicio_ciclo is None:
        inicio_ciclo = datetime.now(timezone.utc).isoformat()
    quantidade, colunas, tempos = processar_tabela_spark(
        configuracao, tabela, pedido_full, staging, cliente_bigquery, cliente_s3,
        inicio_ciclo,
    )
    return quantidade, colunas, tempos


def enviar_resumo_full(
    configuracao: dict, pedido_full: str, status: str, tabelas_falhas: list[dict],
    tabelas_vazias: list[dict] | None = None,
    tabelas_sem_leitura: list[dict] | None = None,
    divergencias_contagem: list[dict] | None = None,
) -> None:
    topico = os.environ.get("SNS_ARN", "")
    if topico == "":
        logging.info("Alertas SNS desativados; resumo full mantido na auditoria.")
        return
    linhas = [
        f"Pipeline: {configuracao['pipeline_id']}",
        f"Ambiente: {configuracao['environment']}",
        f"Execução: {pedido_full}",
        "Tipo: FULL",
        f"Resultado: {status}",
    ]
    if len(tabelas_sem_leitura or []) > 0:
        linhas.append("\nTabelas não integradas por falta de permissão de leitura:")
        for tabela in tabelas_sem_leitura:
            linhas.append(f"- {tabela['table']}")
        linhas.append("Ação: solicitar permissão de leitura na origem para essas tabelas.")
    if len(tabelas_vazias or []) > 0:
        linhas.append("\nTabelas com origem vazia não aprovada:")
        for tabela in tabelas_vazias:
            linhas.append(f"- {tabela['table']} (RAW: {tabela.get('raw_action', 'não informada')}; watermark: {tabela.get('watermark_action', 'não informado')})")
    if len(tabelas_falhas) > 0:
        linhas.append("\nTabelas com falha:")
        for tabela in tabelas_falhas:
            linhas.append(f"- {tabela['table']}: {tabela.get('cause', 'consulte o CloudWatch')}")
    if divergencias_contagem:
        linhas.append("\nDivergências de contagem aceitas dentro da margem:")
        for divergencia in divergencias_contagem:
            linhas.append(f"- {divergencia['table']}: origem={divergencia['source_rows']}, Parquet={divergencia['parquet_rows']}, diferença={divergencia['difference']} ({divergencia['percent']:.4f}%; margem={divergencia['tolerance_percent']}%)")
        linhas.append("A margem não comprova igualdade por chave e pode aceitar linhas faltantes.")
    pendentes = configuracao.get("pendencias_incrementais_full", [])
    if pendentes:
        linhas.append("\nTabelas aguardando decisão incremental:")
        for tabela in pendentes:
            linhas.append(f"- {tabela['table']} ({', '.join(tabela['columns'])})")
    mensagem = "\n".join(linhas)
    tipo_aviso = status
    if status == "SUCCESS" and (len(tabelas_vazias or []) > 0 or len(tabelas_sem_leitura or []) > 0 or len(divergencias_contagem or []) > 0 or pendentes):
        tipo_aviso = "WARNING"
    try:
        boto3.client("sns", region_name=topico.split(":")[3]).publish(
            TopicArn=topico,
            Subject=f"[BIFROST][{configuracao['environment']}][{tipo_aviso}] FULL"[:100],
            Message=mensagem[:20000],
        )
    except Exception:
        logging.exception("Falha ao publicar resumo full no SNS")


def selecionar_tabelas_full(tabelas: list[dict], selecao: list[str] | None) -> list[dict]:
    if selecao is None:
        return tabelas
    if isinstance(selecao, list) is False or len(selecao) == 0:
        raise ValueError("A seleção de tabelas do full deve ser uma lista não vazia de nomes.")
    for nome in selecao:
        if isinstance(nome, str) is False or nome == "":
            raise ValueError("A seleção de tabelas do full deve ser uma lista não vazia de nomes.")
    catalogo = {tabela["name"] for tabela in tabelas}
    ausentes = set(selecao) - catalogo
    if len(ausentes) > 0:
        raise ValueError("Tabelas selecionadas para o full ausentes na origem: " + ", ".join(sorted(ausentes)))
    return [tabela for tabela in tabelas if tabela["name"] in selecao]


class FullFalhou(RuntimeError):
    """Falha já registrada e notificada pelo executor full."""


if __name__ == "__main__":
    raise SystemExit(main())
