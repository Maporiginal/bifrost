"""Alertas de falhas dos executores de ingestão."""

import logging
import os
import sys

import boto3


def enviar_alerta_erro(processo: str, configuracao: dict | None, contexto: str) -> None:
    topico_arn = os.environ.get("SNS_ARN", "")
    if topico_arn == "":
        logging.info("Alertas SNS desativados; falha registrada sem envio externo.")
        return
    pipeline_id = "desconhecido"
    ambiente = "desconhecido"
    if configuracao is not None:
        pipeline_id = configuracao.get("pipeline_id", pipeline_id)
        ambiente = configuracao.get("environment", ambiente)
    elif os.environ.get("CONFIG_KEY", "").startswith("bifrost/"):
        partes_chave = os.environ["CONFIG_KEY"].split("/")
        if len(partes_chave) >= 3:
            ambiente = partes_chave[1]
            pipeline_id = partes_chave[2]
    erro_atual = sys.exc_info()[1]
    causa = "Consulte o CloudWatch para a causa técnica."
    if erro_atual is not None:
        causa = f"{type(erro_atual).__name__}: {str(erro_atual)[:250]}"
        try:
            import pymysql
            if isinstance(erro_atual, pymysql.err.OperationalError) and erro_atual.args[0] in {2006, 2013}:
                causa = f"Conexão MySQL perdida ({erro_atual.args[0]})"
        except ImportError:
            pass
    logging.exception("Falha em %s: %s", processo, contexto)
    mensagem = "\n".join((
        f"Pipeline: {pipeline_id}",
        f"Ambiente: {ambiente}",
        f"Processo: {processo}",
        f"Contexto: {contexto}",
        f"Causa: {causa}",
        "Resultado: FAILED",
        "Detalhes técnicos: CloudWatch Logs",
    ))
    try:
        regiao_sns = topico_arn.split(":")[3]
        boto3.client("sns", region_name=regiao_sns).publish(
            TopicArn=topico_arn,
            Subject=f"[BIFROST][{ambiente}][ERRO] {processo}"[:100],
            Message=mensagem[:20000],
        )
    except Exception:
        logging.exception("Falha ao publicar alerta SNS")
