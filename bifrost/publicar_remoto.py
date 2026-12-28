"""Entrada não interativa do CodeBuild. Executar com python -m bifrost.publicar_remoto."""
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

import boto3

from bifrost.ambiente import obrigatorio
from bifrost.motor.gerenciamento_implantacao_aws.publicacao_remota import validar_pedido


def executar():
    pedido = obrigatorio("BIFROST_REQUEST")
    ambiente = obrigatorio("BIFROST_ENV")
    if not re.fullmatch("[0-9a-f]{32}", pedido) or ambiente not in ("dev", "prod"):
        raise ValueError("Pedido remoto inválido.")
    conta = obrigatorio("AWS_ACCOUNT_ID")
    if boto3.client("sts").get_caller_identity()["Account"] != conta:
        raise ValueError("Conta AWS inesperada.")
    resposta = boto3.client("s3").get_object(
        Bucket=obrigatorio("BIFROST_BUCKET"), ExpectedBucketOwner=conta,
        Key=f"bifrost/candidatos/{ambiente}/{pedido}.json",
    )
    corpo = resposta["Body"].read()
    if hashlib.sha256(corpo).hexdigest() != obrigatorio("BIFROST_SHA256"):
        raise ValueError("Conteúdo do pedido alterado.")
    dados = json.loads(corpo)
    cadastro = dados["cadastro"]
    validar_pedido(cadastro, ambiente, dados["full"])
    with tempfile.TemporaryDirectory() as pasta:
        caminho = Path(pasta) / (cadastro["pipeline_id"] + ".json")
        caminho.write_text(json.dumps(cadastro), encoding="utf-8")
        ambiente_execucao = os.environ.copy()
        resultado = subprocess.run(
            [sys.executable, "-u", "main.py", "--publish", str(caminho), "--full", dados["full"]],
            env=ambiente_execucao, check=False,
        )
        if resultado.returncode in (2, 3):
            print("Adoção ou recuperação exige revisão local. Nenhuma autorização automática.")
        return resultado.returncode


if __name__ == "__main__":
    sys.exit(executar())
