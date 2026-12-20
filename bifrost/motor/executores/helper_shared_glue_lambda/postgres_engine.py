"""Leitura PostgreSQL adaptada do motor novo_admin para os contratos Bifrost."""

from psycopg2 import sql


def descobrir_colunas_tabela(conexao, schema: str, tabela: str) -> list[dict]:
    with conexao.cursor() as cursor:
        cursor.execute(
            "SELECT a.attname, format_type(a.atttypid, NULL), ty.typname, "
            "CASE WHEN ty.typname IN ('numeric', 'decimal') AND a.atttypmod > 0 "
            "THEN ((a.atttypmod - 4) >> 16) & 65535 END, "
            "CASE WHEN ty.typname IN ('numeric', 'decimal') AND a.atttypmod > 0 "
            "THEN (a.atttypmod - 4) & 65535 END, elem.typtype "
            "FROM pg_class cl "
            "JOIN pg_namespace ns ON ns.oid = cl.relnamespace "
            "JOIN pg_attribute a ON a.attrelid = cl.oid AND a.attnum > 0 AND NOT a.attisdropped "
            "JOIN pg_type ty ON ty.oid = a.atttypid "
            "LEFT JOIN pg_type elem ON elem.oid = ty.typelem "
            "WHERE ns.nspname = %s AND cl.relname = %s AND cl.relkind IN ('r', 'p') "
            "ORDER BY a.attnum",
            (schema, tabela),
        )
        registros = cursor.fetchall()
    if len(registros) == 0:
        raise RuntimeError(f"Tabela de origem não encontrada: {schema}.{tabela}.")
    colunas = []
    for registro in registros:
        nome, tipo, udt, precisao, escala = registro[:5]
        coluna = {"name": nome, "type": tipo, "udt_name": udt,
                  "numeric_precision": precisao, "numeric_scale": escala}
        if len(registro) > 5 and registro[5] == "e":
            coluna["array_element_kind"] = "enum"
        colunas.append(coluna)
    return colunas


def montar_colunas_extracao(colunas: list[dict]):
    expressoes = []
    for coluna in colunas:
        nome = sql.Identifier(coluna["name"])
        tipo = coluna["type"].lower()
        udt = str(coluna.get("udt_name") or "").lower()
        if tipo.startswith("numeric") or tipo.startswith("decimal") or udt in {"numeric", "decimal"}:
            precisao = coluna.get("numeric_precision")
            escala = coluna.get("numeric_scale")
            if precisao is None or int(precisao) > 38 or escala is None or int(escala) > 28:
                escala_destino = 18
                if precisao is not None and escala is not None:
                    digitos_inteiros = max(0, int(precisao) - int(escala))
                    escala_destino = max(0, min(int(escala), 28, 38 - min(digitos_inteiros, 38)))
                expressao = sql.SQL("CAST({} AS numeric(38, {})) AS {}").format(
                    nome, sql.SQL(str(escala_destino)), nome,
                )
            else:
                expressao = nome
        elif udt == "money":
            expressao = sql.SQL("CAST({} AS numeric(38, 2)) AS {}").format(nome, nome)
        elif tipo == "bytea" or udt == "bytea":
            expressao = sql.SQL("encode({}, 'base64') AS {}").format(nome, nome)
        elif tipo in {"json", "jsonb"} or udt in {"json", "jsonb"}:
            expressao = sql.SQL("{}::text AS {}").format(nome, nome)
        elif tipo.endswith("[]") or udt.startswith("_"):
            expressao = sql.SQL("array_to_json({})::text AS {}").format(nome, nome)
        else:
            expressao = nome
        expressoes.append(expressao)
    return sql.SQL(", ").join(expressoes)
