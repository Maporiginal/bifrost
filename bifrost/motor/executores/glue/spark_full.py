"""Motor Spark/JDBC do full. Publica somente os Parquets da própria execução."""

import json
import logging
import threading
import time


from bifrost.motor.executores.helper_shared_glue_lambda.bigquery_engine import tipo_staging
from bifrost.motor.executores.helper_shared_glue_lambda.common import abrir_origem, ler_secret, prefixo_execucao
from bifrost.motor.executores.helper_shared_glue_lambda.source_engine import FonteDados

CONTEXTO_SPARK = None
CONTEXTO_GLUE = None
TRAVA_CONTEXTO = threading.Lock()


def validar_contagem_origem_parquet(tabela: str, origem: int, parquet: int, margem: float):
    if type(margem) not in (int, float) or not 0 <= margem <= 100:
        raise ValueError("Margem de contagem inválida: informe percentual entre 0 e 100.")
    diferenca = parquet - origem
    percentual = 0.0
    if origem > 0:
        percentual = abs(diferenca) * 100 / origem
    if diferenca != 0 and (origem == 0 or percentual > margem):
        raise RuntimeError(f"Contagem divergente entre JDBC e Parquet de {tabela}: origem={origem}, Parquet={parquet}, margem={margem}%.")
    if diferenca == 0:
        return None
    return {"table": tabela, "source_rows": origem, "parquet_rows": parquet,
            "difference": diferenca, "percent": percentual, "tolerance_percent": margem}


def obter_contextos():
    global CONTEXTO_SPARK, CONTEXTO_GLUE
    with TRAVA_CONTEXTO:
        if CONTEXTO_SPARK is None:
            from awsglue.context import GlueContext
            from pyspark.context import SparkContext

            CONTEXTO_GLUE = GlueContext(SparkContext.getOrCreate())
            CONTEXTO_SPARK = CONTEXTO_GLUE.spark_session
            CONTEXTO_SPARK.conf.set("spark.sql.session.timeZone", "UTC")
            CONTEXTO_SPARK.conf.set("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
            CONTEXTO_SPARK.conf.set("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
        return CONTEXTO_SPARK, CONTEXTO_GLUE


def validar_esquema_publicado(tabela: dict, colunas_atuais: list[dict]) -> None:
    colunas_publicadas = tabela.get("columns", [])
    tipos_publicados = {coluna["name"]: coluna for coluna in colunas_publicadas}
    for coluna in colunas_atuais:
        coluna_publicada = tipos_publicados.get(coluna["name"])
        if coluna_publicada is not None:
            tipo_declarado = coluna_publicada.get("bq_type")
            if tipo_declarado is not None and str(coluna_publicada["type"]).lower() == str(coluna["type"]).lower():
                coluna["bq_type"] = tipo_declarado
    nomes_atuais = {coluna["name"] for coluna in colunas_atuais}
    if tabela["incremental_status"] == "ELIGIBLE":
        if tabela["watermark_column"] not in nomes_atuais:
            raise RuntimeError("Coluna de watermark foi removida; revise o cadastro.")
        coluna_watermark = next(coluna for coluna in colunas_atuais if coluna["name"] == tabela["watermark_column"])
        if str(coluna_watermark.get("udt_name") or "").lower() not in {"timestamp", "timestamptz", "datetime"}:
            raise RuntimeError("Coluna de watermark não é mais temporal; revise o cadastro.")
        if any(chave not in nomes_atuais for chave in tabela["primary_key"]):
            raise RuntimeError("Chave primária foi alterada; revise o cadastro.")


def identificador_origem(tipo: str, nome: str) -> str:
    if tipo == "postgres":
        return '"' + nome.replace('"', '""') + '"'
    return "`" + nome.replace("`", "``") + "`"


def selecionar_particao(
    conexao, origem: dict, tabela: dict, colunas: list[dict], limite_particoes: int,
) -> dict:
    if limite_particoes < 2:
        return {}
    candidatos = [
        coluna["name"] for coluna in colunas
        if str(coluna.get("udt_name") or "").lower()
        in {"int2", "int4", "int8", "tinyint", "smallint", "mediumint", "int", "integer", "bigint"}
    ]
    if len(candidatos) == 0:
        return {}
    tipo = origem["type"]
    with conexao.cursor() as cursor:
        if tipo == "postgres":
            cursor.execute(
                "SELECT a.attname FROM pg_index i "
                "JOIN pg_class c ON c.oid = i.indrelid "
                "JOIN pg_namespace n ON n.oid = c.relnamespace "
                "JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = i.indkey[0] "
                "WHERE n.nspname = %s AND c.relname = %s AND i.indisvalid",
                (origem["schema"], tabela["name"]),
            )
            indices = {registro[0] for registro in cursor.fetchall()}
            cursor.execute(
                "SELECT c.reltuples::bigint FROM pg_class c "
                "JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = %s AND c.relname = %s",
                (origem["schema"], tabela["name"]),
            )
        else:
            cursor.execute(
                "SELECT COLUMN_NAME FROM information_schema.STATISTICS "
                "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s AND SEQ_IN_INDEX = 1",
                (origem["schema"], tabela["name"]),
            )
            indices = {registro[0] for registro in cursor.fetchall()}
            cursor.execute(
                "SELECT TABLE_ROWS FROM information_schema.TABLES "
                "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s",
                (origem["schema"], tabela["name"]),
            )
        registro = cursor.fetchone()
        estimativa = 0
        if registro is not None and registro[0] is not None:
            estimativa = int(registro[0])
        if estimativa < 500000:
            return {}
        selecionada = None
        for chave in tabela.get("primary_key", []):
            if chave in candidatos and chave in indices:
                selecionada = chave
                break
        if selecionada is None:
            for candidato in candidatos:
                if candidato in indices:
                    selecionada = candidato
                    break
        if selecionada is None:
            return {}
        identificador = identificador_origem(tipo, selecionada)
        nome_tabela = identificador_origem(tipo, tabela["name"])
        nome_schema = identificador_origem(tipo, origem["schema"])
        cursor.execute(
            f"SELECT MIN({identificador}), MAX({identificador}) "
            f"FROM {nome_schema}.{nome_tabela}"
        )
        limites = cursor.fetchone()
    if limites is None or limites[0] is None or limites[1] is None:
        return {}
    minimo = int(limites[0])
    maximo = int(limites[1])
    if minimo >= maximo:
        return {}
    return {
        "partitionColumn": selecionada,
        "lowerBound": str(minimo),
        "upperBound": str(maximo),
        "numPartitions": str(min(2, limite_particoes)),
    }


def consulta_origem(conexao, origem: dict, tabela: dict, colunas: list[dict]) -> str:
    tipo = origem["type"]
    if tipo == "postgres":
        from bifrost.motor.executores.helper_shared_glue_lambda.postgres_engine import montar_colunas_extracao

        expressoes = montar_colunas_extracao(colunas).as_string(conexao)
    else:
        campos = []
        for coluna in colunas:
            nome = identificador_origem(tipo, coluna["name"])
            tipo_basico = str(coluna.get("udt_name") or "").lower()
            if tipo_basico in {"binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob"}:
                campos.append(f"TO_BASE64({nome}) AS {nome}")
            elif tipo_basico in {"json", "geometry"}:
                campos.append(f"CAST({nome} AS CHAR) AS {nome}")
            elif tipo_basico in {"decimal", "numeric"}:
                campos.append(f"CAST({nome} AS CHAR) AS {nome}")
            else:
                campos.append(nome)
        expressoes = ", ".join(campos)
    schema = identificador_origem(tipo, origem["schema"])
    nome_tabela = identificador_origem(tipo, tabela["name"])
    return f"SELECT {expressoes} FROM {schema}.{nome_tabela}"


def ler_jdbc(spark, origem: dict, credenciais: dict, consulta: str, particao: dict):
    tipo = origem["type"]
    banco = credenciais.get("dbname") or credenciais.get("database")
    if tipo == "postgres":
        url = f"jdbc:postgresql://{credenciais['host']}:{credenciais['port']}/{banco}?sslmode=require"
        driver = "org.postgresql.Driver"
        sessao = "SET TIME ZONE 'UTC'"
    else:
        url = (
            f"jdbc:mysql://{credenciais['host']}:{credenciais['port']}/{origem['schema']}"
            "?useSSL=true&serverTimezone=UTC&zeroDateTimeBehavior=CONVERT_TO_NULL&tinyInt1isBit=false"
        )
        driver = "com.mysql.cj.jdbc.Driver"
        sessao = "SET time_zone = '+00:00'"
    usuario = credenciais.get("username") or credenciais.get("user")
    leitor = (
        spark.read.format("jdbc")
        .option("url", url)
        .option("dbtable", f"({consulta}) origem")
        .option("user", usuario)
        .option("password", credenciais["password"])
        .option("driver", driver)
        .option("fetchsize", "50000")
        .option("sessionInitStatement", sessao)
    )
    for nome, valor in particao.items():
        leitor = leitor.option(nome, valor)
    return leitor.load()


def sanear_tipos(dataframe, colunas: list[dict], origem: dict | None = None):
    from pyspark.sql import functions as funcoes
    from pyspark.sql.types import BinaryType, ArrayType, MapType, StructType
    from bifrost.motor.executores.helper_shared_glue_lambda.fuso_origem import coluna_sem_fuso, fuso_configurado
    from bifrost.motor.executores.helper_shared_glue_lambda.tipos_estruturados import tipo_array_postgres

    if origem is None:
        origem = {"type": "postgres", "timezone": "UTC"}
    fuso = fuso_configurado(origem)

    campos_por_nome = {campo.name: campo for campo in dataframe.schema.fields}
    expressoes = []
    for coluna in colunas:
        nome = coluna["name"]
        campo = campos_por_nome[nome]
        valor = funcoes.col("`" + nome.replace("`", "``") + "`")
        elemento_array = tipo_array_postgres(coluna)
        if elemento_array is not None:
            tipos_spark = {"STRING": "string", "INT64": "bigint", "FLOAT64": "double", "BOOL": "boolean", "DATE": "date", "TIMESTAMP": "timestamp"}
            interpretado = funcoes.from_json(valor, f"array<{tipos_spark[elemento_array]}>")
            invalido = valor.isNotNull() & interpretado.isNull()
            if dataframe.filter(invalido).limit(1).count() > 0:
                raise ValueError(f"Coluna {nome}: array nulo ou inválido não pode ser preservado no BigQuery.")
            if dataframe.select(interpretado.alias("array_bifrost")).filter(funcoes.expr("exists(array_bifrost, x -> x IS NULL)")).limit(1).count() > 0:
                raise ValueError(f"Coluna {nome}: array contém elemento nulo ou incompatível.")
            expressoes.append(funcoes.coalesce(interpretado, funcoes.array().cast(f"array<{tipos_spark[elemento_array]}>" )).alias(nome))
            continue
        if fuso != "UTC" and coluna_sem_fuso(origem["type"], coluna):
            # A sessão Spark está em UTC; interpreta o valor local e grava o instante em UTC.
            valor = funcoes.to_utc_timestamp(valor.cast("timestamp"), fuso)
        if coluna.get("bq_type") == "BOOL":
            invalidos = dataframe.filter(valor.isNotNull() & (~valor.isin(0, 1))).limit(1).count()
            if invalidos > 0:
                raise ValueError(f"Coluna {nome}: BOOL aceita somente 0, 1 ou NULL.")
            valor = valor.cast("boolean")
        elif isinstance(campo.dataType, BinaryType):
            valor = funcoes.base64(valor)
        elif isinstance(campo.dataType, (ArrayType, MapType, StructType)):
            valor = funcoes.to_json(valor)
        elif tipo_staging(coluna) == "STRING":
            valor = valor.cast("string")
        expressoes.append(valor.alias(nome))
    return dataframe.select(*expressoes)


def listar_parquets(cliente_s3, bucket: str, prefixo: str) -> list[str]:
    arquivos = []
    paginador = cliente_s3.get_paginator("list_objects_v2")
    for pagina in paginador.paginate(Bucket=bucket, Prefix=prefixo):
        for objeto in pagina.get("Contents", []):
            chave = objeto["Key"]
            if chave.endswith(".parquet") and "/part-" in chave:
                arquivos.append(chave)
    return sorted(arquivos)


def contar_bigquery(cliente_bigquery, tabela: str) -> int:
    consulta = cliente_bigquery.query(f"SELECT COUNT(*) AS total FROM `{tabela}`")
    return int(next(iter(consulta.result())).total)


def processar_tabela_spark(
    configuracao: dict, tabela: dict, pedido_full: str, staging: str,
    cliente_bigquery, cliente_s3, inicio_ciclo: str,
) -> tuple[int, list[dict], dict]:
    inicio = time.monotonic()
    origem = configuracao["source"]
    fonte = FonteDados(origem)
    conexao_origem = abrir_origem(configuracao)
    try:
        colunas = fonte.descobrir_colunas(conexao_origem, tabela["name"])
        validar_esquema_publicado(tabela, colunas)
        limite_particoes = int(configuracao.get("full", {}).get("jdbc_partitions", 2))
        if limite_particoes < 1 or limite_particoes > 2:
            raise ValueError("full.jdbc_partitions deve estar entre 1 e 2.")
        particao = selecionar_particao(
            conexao_origem, origem, tabela, colunas, limite_particoes,
        )
        consulta = consulta_origem(conexao_origem, origem, tabela, colunas)
    finally:
        conexao_origem.close()

    credenciais = ler_secret(origem["secret_name"], origem["secret_region"])
    spark, glue = obter_contextos()
    from pyspark import StorageLevel

    dataframe = ler_jdbc(spark, origem, credenciais, consulta, particao)
    dataframe = sanear_tipos(dataframe, colunas, origem)
    dataframe.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        quantidade_origem = dataframe.count()
        tempo_jdbc = time.monotonic() - inicio
        bucket = configuracao["storage"]["bucket"]
        prefixo = prefixo_execucao(configuracao, "full", inicio_ciclo)
        prefixo += f"tabelas/{tabela['name']}/"
        caminho = f"s3://{bucket}/{prefixo}"
        inicio_parquet = time.monotonic()
        dataframe.write.mode("overwrite").parquet(caminho)
        arquivos = listar_parquets(cliente_s3, bucket, prefixo)
        if len(arquivos) == 0:
            raise RuntimeError("Spark não produziu arquivos Parquet.")
        dataframe_publicacao = spark.read.parquet(caminho)
        quantidade = dataframe_publicacao.count()
        tempo_parquet = time.monotonic() - inicio_parquet
        margem = configuracao.get("full", {}).get("row_count_tolerance_percent", 0.1)
        divergencia = validar_contagem_origem_parquet(tabela["name"], quantidade_origem, quantidade, margem)
        if divergencia is not None:
            logging.warning("Divergência de contagem aceita: %s", json.dumps(divergencia))
        manifesto = {
            "version": 2, "mode": "FULL", "pipeline_id": configuracao["pipeline_id"],
            "execution_id": pedido_full, "run_started_at": inicio_ciclo,
            "table": tabela["name"],
            "source_schema": origem["schema"], "row_count": quantidade,
            "parts": arquivos, "columns": colunas, "count_divergence": divergencia,
        }
        cliente_s3.put_object(
            Bucket=bucket, Key=prefixo + "manifesto.json",
            Body=json.dumps(manifesto, ensure_ascii=False).encode("utf-8"),
            ContentType="application/json",
        )
    finally:
        dataframe.unpersist()
    tempo_bigquery = 0.0
    if quantidade > 0:
        inicio_bigquery = time.monotonic()
        from awsglue.dynamicframe import DynamicFrame

        cliente_bigquery.delete_table(staging, not_found_ok=True)
        nome_conexao = configuracao.get("infrastructure", {})["bigquery_connection"]
        glue.write_dynamic_frame.from_options(
            frame=DynamicFrame.fromDF(dataframe_publicacao, glue, tabela["name"]),
            connection_type="bigquery",
            connection_options={
                "connectionName": nome_conexao,
                "parentProject": configuracao["destination"]["project"],
                "writeMethod": "direct",
                "table": configuracao["destination"]["temp_dataset"] + "." + staging.rsplit(".", 1)[1],
            },
        )
        quantidade_staging = contar_bigquery(cliente_bigquery, staging)
        if quantidade_staging != quantidade:
            raise RuntimeError(
                f"Contagem divergente na TEMP de {tabela['name']}: "
                f"manifesto={quantidade}, TEMP={quantidade_staging}."
            )
        tempo_bigquery = time.monotonic() - inicio_bigquery
    tempos = {
        "jdbc_seconds": round(tempo_jdbc, 3),
        "parquet_seconds": round(tempo_parquet, 3),
        "bigquery_seconds": round(tempo_bigquery, 3),
        "jdbc_partitions": int(particao.get("numPartitions", "1")),
        "parquet_files": len(arquivos),
        "count_divergence": divergencia,
    }
    logging.info("Métricas full %s: %s", tabela["name"], json.dumps(tempos))
    return quantidade, colunas, tempos
