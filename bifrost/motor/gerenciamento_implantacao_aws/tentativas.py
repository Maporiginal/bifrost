"""Registro compartilhado de tentativas e proteção contra publicações simultâneas."""

import json
import threading
import uuid
from datetime import datetime, timedelta, timezone

from botocore.exceptions import ClientError


class TentativaPendente(RuntimeError):
    def __init__(self, registro: dict):
        super().__init__("Existe uma publicação ou recuperação pendente para este pipeline.")
        self.registro = registro


def chave_tentativa(configuracao: dict) -> str:
    return f"bifrost/{configuracao['environment']}/{configuracao['pipeline_id']}/implantacao/tentativa-ativa.json"


def verificar_tentativa_pendente(cliente_s3, bucket: str, configuracao: dict) -> None:
    try:
        resposta = cliente_s3.get_object(Bucket=bucket, Key=chave_tentativa(configuracao))
    except ClientError as erro:
        if erro.response["Error"]["Code"] in {"NoSuchKey", "404", "NotFound"}:
            return
        raise
    raise TentativaPendente(json.loads(resposta["Body"].read()))


def iniciar_tentativa(cliente_s3, bucket: str, configuracao: dict, release_id: str | None, conta: str, primeira_comprovada: bool = False, configuracao_preexistente: bool = True) -> dict:
    tentativa = {
        "id": str(uuid.uuid4()), "pipeline_id": configuracao["pipeline_id"],
        "environment": configuracao["environment"], "region": configuracao["aws_region"],
        "account": conta, "previous_release_id": release_id,
        "status": "STARTED", "stage": "BEFORE_CHANGES",
        "first_owned": primeira_comprovada,
        "configuration_preexisting": configuracao_preexistente,
        "started_at": datetime.now(timezone.utc).isoformat(),
    }
    try:
        cliente_s3.put_object(
            Bucket=bucket, Key=chave_tentativa(configuracao),
            Body=json.dumps(tentativa).encode("utf-8"), ContentType="application/json", IfNoneMatch="*",
        )
    except ClientError as erro:
        if erro.response["Error"]["Code"] in {"PreconditionFailed", "412", "ConditionalRequestConflict", "409"}:
            resposta = cliente_s3.get_object(Bucket=bucket, Key=chave_tentativa(configuracao))
            registro = json.loads(resposta["Body"].read())
            raise TentativaPendente(registro) from erro
        raise
    return tentativa


def atualizar_tentativa(cliente_s3, bucket: str, configuracao: dict, tentativa: dict, etapa: str, estado: str, estado_esperado: str | None = None, detalhes: dict | None = None) -> None:
    atual = cliente_s3.get_object(Bucket=bucket, Key=chave_tentativa(configuracao))
    registro = json.loads(atual["Body"].read())
    if registro["id"] != tentativa["id"]:
        raise RuntimeError("Tentativa ativa pertence a outra publicação.")
    if estado_esperado is not None and registro.get("status") != estado_esperado:
        raise RuntimeError("O estado da tentativa mudou; outra recuperação pode estar em andamento.")
    registro["stage"] = etapa
    registro["status"] = estado
    if detalhes is not None:
        registro.update(detalhes)
    registro["updated_at"] = datetime.now(timezone.utc).isoformat()
    cliente_s3.put_object(
        Bucket=bucket, Key=chave_tentativa(configuracao), Body=json.dumps(registro).encode("utf-8"),
        ContentType="application/json", IfMatch=atual["ETag"],
    )
    tentativa.update(registro)


def concluir_tentativa(cliente_s3, bucket: str, configuracao: dict, tentativa: dict) -> None:
    atual = cliente_s3.get_object(Bucket=bucket, Key=chave_tentativa(configuracao))
    registro = json.loads(atual["Body"].read())
    if registro["id"] != tentativa["id"]:
        raise RuntimeError("Tentativa ativa pertence a outra publicação.")
    cliente_s3.delete_object(Bucket=bucket, Key=chave_tentativa(configuracao), IfMatch=atual["ETag"])


def chave_atividade(configuracao: dict, tentativa: dict) -> str:
    return chave_tentativa(configuracao) + "." + tentativa["id"] + ".atividade"


def conferir_propriedade(cliente_s3, bucket: str, configuracao: dict, tentativa: dict, estado_esperado: str = "RUNNING") -> None:
    resposta = cliente_s3.get_object(Bucket=bucket, Key=chave_tentativa(configuracao))
    atual = json.loads(resposta["Body"].read())
    if atual.get("id") != tentativa["id"] or atual.get("status") != estado_esperado:
        raise RuntimeError("Esta publicação perdeu o controle da tentativa; nenhuma nova etapa será iniciada.")


def atividade_expirada(cliente_s3, bucket: str, configuracao: dict, tentativa: dict, agora=None) -> bool:
    if agora is None:
        agora = datetime.now(timezone.utc)
    try:
        resposta = cliente_s3.head_object(Bucket=bucket, Key=chave_atividade(configuracao, tentativa))
        ultima_atividade = resposta["LastModified"]
    except ClientError as erro:
        if erro.response["Error"]["Code"] not in {"NoSuchKey", "404", "NotFound"}:
            raise
        ultima_atividade = datetime.fromisoformat(tentativa["started_at"])
    return ultima_atividade <= agora - timedelta(minutes=5)


class MonitorTentativa:
    def __init__(self, cliente_s3, bucket: str, configuracao: dict, tentativa: dict, estado_esperado: str = "RUNNING"):
        self.cliente_s3 = cliente_s3
        self.bucket = bucket
        self.configuracao = configuracao
        self.tentativa = tentativa
        self.estado_esperado = estado_esperado
        self.parar = threading.Event()
        self.thread = threading.Thread(target=self.monitorar, daemon=True)

    def iniciar(self) -> None:
        self.registrar()
        self.thread.start()

    def registrar(self) -> None:
        conferir_propriedade(self.cliente_s3, self.bucket, self.configuracao, self.tentativa, self.estado_esperado)
        self.cliente_s3.put_object(
            Bucket=self.bucket, Key=chave_atividade(self.configuracao, self.tentativa),
            Body=datetime.now(timezone.utc).isoformat().encode("utf-8"),
        )

    def monitorar(self) -> None:
        while self.parar.wait(30) is False:
            try:
                self.registrar()
            except RuntimeError:
                return
            except Exception:
                # Uma falha temporária de rede não interrompe futuras tentativas.
                continue

    def encerrar(self) -> None:
        self.parar.set()
        if self.thread.is_alive():
            self.thread.join(timeout=10)


def assumir_recuperacao(cliente_s3, bucket: str, configuracao: dict, tentativa: dict) -> dict:
    resposta = cliente_s3.get_object(Bucket=bucket, Key=chave_tentativa(configuracao))
    atual = json.loads(resposta["Body"].read())
    if atual.get("id") != tentativa.get("id") or atual.get("status") != tentativa.get("status"):
        raise RuntimeError("A tentativa mudou; outra recuperação pode estar em andamento.")
    atual["original_id"] = atual.get("original_id", atual["id"])
    atual["id"] = str(uuid.uuid4())
    atual["status"] = "RECOVERING"
    atual["stage"] = "RECUPERACAO"
    atual["started_at"] = datetime.now(timezone.utc).isoformat()
    cliente_s3.put_object(
        Bucket=bucket, Key=chave_tentativa(configuracao),
        Body=json.dumps(atual).encode("utf-8"), ContentType="application/json", IfMatch=resposta["ETag"],
    )
    return atual
