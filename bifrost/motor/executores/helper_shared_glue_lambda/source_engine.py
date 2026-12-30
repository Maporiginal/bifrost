"""Conexão, catálogo e leitura SQL para as origens do Bifrost."""

import psycopg2
import pymysql
from bifrost.motor.executores.helper_shared_glue_lambda.politica_incremental import tipo_coluna_temporal
from bifrost.motor.executores.helper_shared_glue_lambda.credenciais_origem import (
    normalizar_credenciais_origem,
)
from psycopg2 import sql
from bifrost.motor.executores.helper_shared_glue_lambda.fuso_origem import limites_consulta_utc

try:
    from .postgres_engine import descobrir_colunas_tabela, montar_colunas_extracao
except ImportError:
    from bifrost.motor.executores.helper_shared_glue_lambda.postgres_engine import (
        descobrir_colunas_tabela,
        montar_colunas_extracao,
    )


def permissao_negada_leitura(erro: Exception) -> bool:
    if isinstance(erro, pymysql.MySQLError) and len(erro.args) > 0 and erro.args[0] in (1142, 1143):
        return True
    return False


class FonteDados:
    # 01 — Identificar a origem e abrir a conexão
    def __init__(self, origem: dict, credenciais: dict | None = None):
        self.tipo = origem["type"]
        self.schema = origem["schema"]
        self.origem = origem
        self.credenciais = normalizar_credenciais_origem(credenciais)
        if self.tipo not in {"postgres", "mysql"}:
            raise ValueError("O piloto aceita apenas PostgreSQL e MySQL como origem.")

    def abrir(self):
        if isinstance(self.credenciais, dict) is False:
            raise ValueError("Credencial da origem não foi informada.")
        usuario = self.credenciais.get("username") or self.credenciais.get("user")
        host = self.credenciais.get("host")
        senha = self.credenciais.get("password")
        if any(isinstance(valor, str) is False or valor.strip() == "" for valor in (host, usuario, senha)):
            raise ValueError("Secret da origem precisa de host, usuário e senha.")

        # Validar a porta antes de chamar o driver.
        porta_informada = self.credenciais.get("port")
        if isinstance(porta_informada, bool) or str(porta_informada).isdecimal() is False:
            raise ValueError("Secret da origem precisa de porta válida.")
        porta = int(porta_informada)
        if porta < 1 or porta > 65535:
            raise ValueError("Secret da origem precisa de porta válida.")

        # O PostgreSQL usa o banco do secret e uma sessão de leitura em UTC.
        if self.tipo == "postgres":
            banco = self.credenciais.get("dbname") or self.credenciais.get("database")
            conexao = psycopg2.connect(
                host=host,
                port=porta,
                dbname=banco,
                user=usuario,
                password=senha,
                sslmode=self.credenciais.get("sslmode", "require"),
                connect_timeout=10,
                options="-c default_transaction_read_only=on -c statement_timeout=280000 -c TimeZone=UTC",
            )
            return conexao

        # O MySQL usa o schema selecionado como banco da conexão.
        return pymysql.connect(
            host=host,
            port=porta,
            user=usuario,
            password=senha,
            database=self.schema,
            connect_timeout=10,
            read_timeout=280,
            autocommit=True,
            init_command="SET time_zone = '+00:00'",
        )

    # 02 — Descobrir as tabelas do schema
    def descobrir_tabelas(self, permitir_vazio: bool = False) -> list[dict]:
        conexao = self.abrir()
        try:
            registros = self.consultar_catalogo(conexao)
            permissoes = {}
            if self.tipo == "mysql":
                permissoes = self.consultar_permissoes_mysql(conexao, registros)
        finally:
            conexao.close()

        tabelas = self.montar_catalogo(registros, permissoes)
        if len(tabelas) == 0 and permitir_vazio is False:
            raise ValueError(f"Nenhuma tabela encontrada em {self.schema}.")
        return tabelas

    def consultar_catalogo(self, conexao):
        # O PostgreSQL informa a permissão por coluna na própria consulta.
        if self.tipo == "postgres":
            consulta = (
                "SELECT c.relname, a.attname, format_type(a.atttypid, NULL), "
                "COALESCE(pk.ordinality, 0), ty.typname, "
                "CASE WHEN ty.typname IN ('numeric', 'decimal') AND a.atttypmod > 0 "
                "THEN ((a.atttypmod - 4) >> 16) & 65535 END, "
                "CASE WHEN ty.typname IN ('numeric', 'decimal') AND a.atttypmod > 0 "
                "THEN (a.atttypmod - 4) & 65535 END, "
                "has_schema_privilege(n.oid, 'USAGE') AND "
                "(has_table_privilege(c.oid, 'SELECT') OR has_column_privilege(c.oid, a.attnum, 'SELECT')), elem.typtype "
                "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                "JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 "
                "AND a.attisdropped = FALSE JOIN pg_type ty ON ty.oid = a.atttypid "
                "LEFT JOIN pg_type elem ON elem.oid = ty.typelem "
                "LEFT JOIN pg_index i ON i.indrelid = c.oid AND i.indisprimary "
                "LEFT JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY "
                "AS pk(attnum, ordinality) ON pk.attnum = a.attnum "
                "WHERE n.nspname = %s AND c.relkind IN ('r', 'p') "
                "ORDER BY c.relname, a.attnum"
            )
        else:
            consulta = (
                "SELECT c.TABLE_NAME, c.COLUMN_NAME, c.COLUMN_TYPE, "
                "COALESCE(k.ORDINAL_POSITION, 0), c.DATA_TYPE, "
                "c.NUMERIC_PRECISION, c.NUMERIC_SCALE "
                "FROM information_schema.COLUMNS c "
                "JOIN information_schema.TABLES t ON t.TABLE_SCHEMA = c.TABLE_SCHEMA "
                "AND t.TABLE_NAME = c.TABLE_NAME AND t.TABLE_TYPE = 'BASE TABLE' "
                "LEFT JOIN information_schema.KEY_COLUMN_USAGE k "
                "ON k.TABLE_SCHEMA = c.TABLE_SCHEMA AND k.TABLE_NAME = c.TABLE_NAME "
                "AND k.COLUMN_NAME = c.COLUMN_NAME AND k.CONSTRAINT_NAME = 'PRIMARY' "
                "WHERE c.TABLE_SCHEMA = %s ORDER BY c.TABLE_NAME, c.ORDINAL_POSITION"
            )
        with conexao.cursor() as cursor:
            cursor.execute(consulta, (self.schema,))
            registros = cursor.fetchall()
        return registros

    def consultar_permissoes_mysql(self, conexao, registros) -> dict[str, bool]:
        # LIMIT 0 testa a leitura uma única vez por tabela, sem trazer linhas.
        permissoes = {}
        for registro in registros:
            nome_tabela = registro[0]
            if nome_tabela in permissoes:
                continue
            try:
                self.verificar_leitura(conexao, nome_tabela)
            except pymysql.MySQLError as erro:
                if permissao_negada_leitura(erro) is False:
                    raise
                permissoes[nome_tabela] = False
            else:
                permissoes[nome_tabela] = True
        return permissoes

    def montar_catalogo(self, registros, permissoes) -> list[dict]:
        # Cada registro descreve uma coluna. Agrupar pelo nome da tabela.
        tabelas_por_nome = {}
        for registro in registros:
            nome_tabela, nome_coluna, tipo, ordem_pk, udt, precisao, escala = registro[:7]
            leitura_permitida = True
            if self.tipo == "postgres" and len(registro) > 7:
                leitura_permitida = bool(registro[7])
            if self.tipo == "mysql":
                leitura_permitida = permissoes[nome_tabela]
            if nome_tabela not in tabelas_por_nome:
                tabelas_por_nome[nome_tabela] = {
                    "name": nome_tabela,
                    "columns": [],
                    "primary_key": [],
                    "updated_at_column": None,
                    "watermark_candidates": [],
                    "incremental_eligible": False,
                    "incremental_reason": "",
                    "readable": True,
                }
            tabela = tabelas_por_nome[nome_tabela]
            if leitura_permitida is False:
                tabela["readable"] = False
            coluna = {
                "name": nome_coluna,
                "type": tipo,
                "udt_name": udt,
                "numeric_precision": precisao,
                "numeric_scale": escala,
            }
            if self.tipo == "postgres" and len(registro) > 8 and registro[8] == "e":
                coluna["array_element_kind"] = "enum"
            tabela["columns"].append(coluna)

            tipo_temporal = tipo_coluna_temporal(nome_coluna)
            if tipo_temporal == "ATUALIZACAO":
                tabela["updated_at_column"] = nome_coluna
            if tipo_temporal is not None:
                tabela["watermark_candidates"].append(nome_coluna)
            if ordem_pk > 0:
                tabela["primary_key"].append((ordem_pk, nome_coluna))

        # Ordenar a chave composta pela posição no índice, independente da ordem das colunas.
        tabelas = list(tabelas_por_nome.values())
        for tabela in tabelas:
            tabela["primary_key"].sort()
            tabela["primary_key"] = [nome for _, nome in tabela["primary_key"]]
        return tabelas

    # 03 — Conferir tabelas conhecidas que o MySQL ocultou
    def complementar_tabelas_ocultas(self, tabelas: list[dict], conhecidas: list[dict]) -> list[dict]:
        if self.tipo != "mysql":
            return tabelas
        cadastradas = {tabela["name"]: tabela for tabela in conhecidas}
        for tabela in tabelas:
            if tabela.get("readable") is False and tabela["name"] in cadastradas:
                tabela.update(cadastradas[tabela["name"]])
                tabela["readable"] = False
        nomes = {tabela["name"] for tabela in tabelas}
        ausentes = [tabela for tabela in conhecidas if tabela["name"] not in nomes]
        if len(ausentes) == 0:
            return tabelas
        conexao = self.abrir()
        try:
            for tabela in ausentes:
                try:
                    self.verificar_leitura(conexao, tabela["name"])
                except pymysql.MySQLError as erro:
                    if permissao_negada_leitura(erro) is False:
                        raise
                    tabela_oculta = dict(tabela)
                    tabela_oculta["readable"] = False
                    tabelas.append(tabela_oculta)
                else:
                    raise RuntimeError(f"Tabela {tabela['name']} está ausente do catálogo; revise a origem.")
        finally:
            conexao.close()
        return tabelas

    # 04 — Consultar colunas, chave primária e acesso de uma tabela
    def descobrir_colunas(self, conexao, tabela: str) -> list[dict]:
        if self.tipo == "postgres":
            return descobrir_colunas_tabela(conexao, self.schema, tabela)
        with conexao.cursor() as cursor:
            cursor.execute(
                "SELECT COLUMN_NAME, COLUMN_TYPE, DATA_TYPE, NUMERIC_PRECISION, NUMERIC_SCALE "
                "FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s "
                "ORDER BY ORDINAL_POSITION",
                (self.schema, tabela),
            )
            registros = cursor.fetchall()
        if len(registros) == 0:
            raise RuntimeError(f"Tabela de origem não encontrada: {self.schema}.{tabela}.")
        return [
            {
                "name": nome,
                "type": tipo,
                "udt_name": udt,
                "numeric_precision": precisao,
                "numeric_scale": escala,
            }
            for nome, tipo, udt, precisao, escala in registros
        ]

    def descobrir_chave_primaria(self, conexao, tabela: str) -> list[str]:
        with conexao.cursor() as cursor:
            if self.tipo == "postgres":
                cursor.execute(
                    "SELECT a.attname FROM pg_index i "
                    "JOIN pg_class c ON c.oid = i.indrelid "
                    "JOIN pg_namespace n ON n.oid = c.relnamespace "
                    "JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS pk(attnum, ordem) ON TRUE "
                    "JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = pk.attnum "
                    "WHERE n.nspname = %s AND c.relname = %s AND i.indisprimary ORDER BY pk.ordem",
                    (self.schema, tabela),
                )
            else:
                cursor.execute(
                    "SELECT COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE "
                    "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s AND CONSTRAINT_NAME = 'PRIMARY' "
                    "ORDER BY ORDINAL_POSITION",
                    (self.schema, tabela),
                )
            return [registro[0] for registro in cursor.fetchall()]

    def verificar_leitura(self, conexao, tabela: str) -> None:
        with conexao.cursor() as cursor:
            if self.tipo == "postgres":
                consulta = sql.SQL("SELECT * FROM {}.{} LIMIT 0").format(
                    sql.Identifier(self.schema),
                    sql.Identifier(tabela),
                )
            else:
                consulta = (
                    "SELECT * FROM "
                    + self._identificador_mysql(self.schema)
                    + "."
                    + self._identificador_mysql(tabela)
                    + " LIMIT 0"
                )
            cursor.execute(consulta)

    # 05 — Ler os registros em lotes
    def lotes(
        self,
        conexao,
        tabela: str,
        colunas: list[dict],
        coluna_watermark: str | None = None,
        inicio=None,
        fim=None,
    ):
        if self.tipo == "postgres":
            campos = montar_colunas_extracao(colunas)
            consulta = sql.SQL("SELECT {} FROM {}.{}").format(
                campos,
                sql.Identifier(self.schema),
                sql.Identifier(tabela),
            )
            parametros = None
            if coluna_watermark is not None:
                coluna = sql.Identifier(coluna_watermark)
                consulta += sql.SQL(" WHERE {} >= %s AND {} < %s").format(
                    coluna,
                    coluna,
                )
                parametros = self.parametros_watermark(colunas, coluna_watermark, inicio, fim)
            with conexao.cursor(name="bifrost_source") as cursor:
                cursor.execute(consulta, parametros)
                yield from self.ler_lotes(cursor)
            return

        # Transportar campos binários do MySQL em Base64.
        campos = []
        for coluna in colunas:
            nome = self._identificador_mysql(coluna["name"])
            if coluna["udt_name"] in {"binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob"}:
                campos.append(f"TO_BASE64({nome}) AS {nome}")
            else:
                campos.append(nome)
        consulta = (
            "SELECT "
            + ", ".join(campos)
            + " FROM "
            + self._identificador_mysql(self.schema)
            + "."
            + self._identificador_mysql(tabela)
        )
        parametros = None
        if coluna_watermark is not None:
            coluna = self._identificador_mysql(coluna_watermark)
            consulta += f" WHERE {coluna} >= %s AND {coluna} < %s"
            parametros = self.parametros_watermark(colunas, coluna_watermark, inicio, fim)

        # SSCursor permite ler o resultado sem materializar a tabela inteira.
        cursor = conexao.cursor(pymysql.cursors.SSCursor)
        erro_leitura = None
        try:
            cursor.execute(consulta, parametros)
            yield from self.ler_lotes(cursor)
        except Exception as erro:
            erro_leitura = erro
            raise
        finally:
            # Preservar o erro de leitura se o fechamento também falhar.
            try:
                cursor.close()
            except Exception:
                if erro_leitura is None:
                    raise

    def parametros_watermark(self, colunas, coluna_watermark, inicio, fim):
        # O intervalo inclui o início e exclui o fim nos dois bancos.
        for coluna in colunas:
            if coluna["name"] == coluna_watermark:
                limites = limites_consulta_utc(inicio, fim, self.tipo, coluna, self.origem)
                if limites is None:
                    break
                return limites
        raise ValueError("Coluna de watermark ausente do catálogo da origem.")

    @staticmethod
    def ler_lotes(cursor):
        while True:
            registros = cursor.fetchmany(15_000)
            if len(registros) == 0:
                return
            yield registros

    @staticmethod
    def _identificador_mysql(nome: str) -> str:
        return "`" + nome.replace("`", "``") + "`"
