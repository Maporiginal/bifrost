"""Contrato de tipos estruturados transportados entre origem e BigQuery."""

import json

TIPOS_ARRAY_POSTGRES = {
    "_int2": "INT64", "_int4": "INT64", "_int8": "INT64",
    "_float4": "FLOAT64", "_float8": "FLOAT64",
    "_bool": "BOOL", "_date": "DATE",
    "_timestamp": "TIMESTAMP", "_timestamptz": "TIMESTAMP",
    "_text": "STRING", "_varchar": "STRING", "_bpchar": "STRING",
    "_uuid": "STRING",
}

def tipo_array_postgres(coluna: dict) -> str | None:
    """Retorna o tipo de elemento aceito ou falha para arrays não suportados."""
    tipo = str(coluna.get("type") or "").lower()
    udt = str(coluna.get("udt_name") or "").lower()
    if udt.startswith("_") is False and tipo.endswith("[]") is False and tipo != "array":
        return None
    elemento = TIPOS_ARRAY_POSTGRES.get(udt)
    if elemento is None and coluna.get("array_element_kind") == "enum":
        return "STRING"
    if elemento is None:
        raise ValueError(f"Coluna {coluna.get('name')}: array PostgreSQL de tipo {udt or tipo} sem mapeamento seguro.")
    return elemento


def ler_array_json(valor, coluna: str):
    """Decodifica o transporte JDBC e rejeita formas que o BigQuery não preserva."""
    if valor is None:
        return []
    if isinstance(valor, str):
        try:
            valor = json.loads(valor)
        except (TypeError, ValueError):
            raise ValueError(f"Coluna {coluna}: array não é JSON válido.") from None
    if isinstance(valor, list) is False:
        raise ValueError(f"Coluna {coluna}: valor de array inválido.")
    for elemento in valor:
        if elemento is None or isinstance(elemento, (list, dict)):
            raise ValueError(f"Coluna {coluna}: array com elemento nulo ou aninhado não é suportado.")
    return valor
