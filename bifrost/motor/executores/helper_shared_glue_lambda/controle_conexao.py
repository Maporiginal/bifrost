"""Conexão do banco de controle usado pelos executores."""

import pymysql


class ConexaoControle:
    def __init__(self, credenciais: dict, banco: str):
        self.credenciais = credenciais
        self.banco = banco

    def abrir_mysql(self, autocommit: bool = False, limitar_operacao: bool = False):
        usuario = self.credenciais.get("username")
        if usuario is None:
            usuario = self.credenciais["user"]
        limites = {}
        if limitar_operacao is True:
            limites = {"read_timeout": 60, "write_timeout": 60}
        return pymysql.connect(
            host=self.credenciais["host"],
            port=int(self.credenciais.get("port", 3306)),
            user=usuario,
            password=self.credenciais["password"],
            database=self.banco,
            autocommit=autocommit,
            connect_timeout=10,
            **limites,
        )
