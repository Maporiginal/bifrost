"""Adapta o formato do secret legado de origem ao formato do Bifrost."""


def normalizar_credenciais_origem(credenciais: dict) -> dict:
    if isinstance(credenciais, dict) is False:
        return credenciais
    campos = {
        "host": "RDS_SIM_HOST",
        "port": "RDS_SIM_PORT",
        "username": "RDS_SIM_USER",
        "password": "RDS_SIM_PASSWORD",
        "dbname": "RDS_SIM_DB",
        "sslmode": "RDS_SSLMODE",
    }
    normalizadas = dict(credenciais)
    for destino, origem in campos.items():
        if destino not in normalizadas and origem in credenciais:
            normalizadas[destino] = credenciais[origem]
    return normalizadas
