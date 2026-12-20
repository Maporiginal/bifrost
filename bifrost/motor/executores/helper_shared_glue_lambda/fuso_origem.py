"""Fuso dos valores sem informação de zona na origem SQL."""

from datetime import timezone
from zoneinfo import ZoneInfo


FUSOS_PERMITIDOS = {"UTC", "America/Sao_Paulo"}


def fuso_configurado(origem: dict) -> str:
    fuso = origem.get("timezone", "UTC")
    if fuso not in FUSOS_PERMITIDOS:
        raise ValueError("Fuso da origem deve ser UTC ou America/Sao_Paulo.")
    return fuso


def coluna_sem_fuso(tipo_banco: str, coluna: dict) -> bool:
    tipo = str(coluna.get("udt_name") or "").lower()
    if tipo_banco == "mysql":
        return tipo == "datetime"
    return tipo == "timestamp"


def converter_valor_utc(valor, tipo_banco: str, coluna: dict, origem: dict):
    if valor.tzinfo is not None and valor.utcoffset() is not None:
        return valor.astimezone(timezone.utc)
    fuso = "UTC"
    if coluna_sem_fuso(tipo_banco, coluna):
        fuso = fuso_configurado(origem)
    return valor.replace(tzinfo=ZoneInfo(fuso)).astimezone(timezone.utc)


def limites_consulta_utc(inicio, fim, tipo_banco: str, coluna: dict, origem: dict):
    if tipo_banco == "postgres" and str(coluna.get("udt_name") or "").lower() == "timestamptz":
        return inicio.astimezone(timezone.utc), fim.astimezone(timezone.utc)
    fuso = "UTC"
    if coluna_sem_fuso(tipo_banco, coluna):
        fuso = fuso_configurado(origem)
    zona = ZoneInfo(fuso)
    return inicio.astimezone(zona).replace(tzinfo=None), fim.astimezone(zona).replace(tzinfo=None)
