"""Monta a prévia das tabelas RAW afetadas por um full de produção."""

from google.api_core.exceptions import NotFound

from bifrost.motor.executores.helper_shared_glue_lambda.bigquery_engine import TIPOS_EQUIVALENTES, tipo_raw


def prever_destino(cliente_bigquery, configuracao: dict, tabelas: list[dict]) -> dict:
    destino = configuracao["destination"]
    nome_dataset = f"{destino['project']}.{destino['raw_dataset']}"
    dataset_existe = True
    try:
        dataset = cliente_bigquery.get_dataset(nome_dataset)
    except NotFound:
        dataset_existe = False
        dataset = None
    if dataset is not None and dataset.location.upper() != destino["location"].upper():
        raise ValueError(f"Dataset {nome_dataset} está em {dataset.location}, e não em {destino['location']}.")
    resultado = []
    for tabela in tabelas:
        nome = tabela["name"]
        registro = {"name": nome, "exists": False, "readable": tabela.get("readable", True), "type_changes": []}
        if dataset_existe is False:
            resultado.append(registro)
            continue
        try:
            raw = cliente_bigquery.get_table(f"{nome_dataset}.{nome}")
        except NotFound:
            resultado.append(registro)
            continue
        registro["exists"] = True
        tipos_atuais = {coluna.name: TIPOS_EQUIVALENTES.get(coluna.field_type, coluna.field_type) for coluna in raw.schema}
        for coluna in tabela.get("columns", []):
            nome_coluna = coluna["name"]
            tipo_atual = tipos_atuais.get(nome_coluna)
            tipo_futuro = tipo_raw(coluna)
            if tipo_atual is not None and tipo_atual != tipo_futuro:
                registro["type_changes"].append({"column": nome_coluna, "current": tipo_atual, "source": tipo_futuro})
        resultado.append(registro)
    return {"dataset": nome_dataset, "dataset_exists": dataset_existe, "tables": resultado}
