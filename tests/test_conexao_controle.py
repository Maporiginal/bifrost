import unittest
from unittest.mock import patch

from bifrost.motor.executores.helper_shared_glue_lambda.controle_conexao import ConexaoControle


class TestConexaoControle(unittest.TestCase):
    def test_conexao_transacional_com_usuario_username(self):
        credenciais = {"host": "banco.example", "username": "usuario", "password": "senha-ficticia"}
        with patch("bifrost.motor.executores.helper_shared_glue_lambda.controle_conexao.pymysql.connect") as conectar:
            ConexaoControle(credenciais, "controle").abrir_mysql()
        conectar.assert_called_once_with(
            host="banco.example", port=3306, user="usuario", password="senha-ficticia",
            database="controle", autocommit=False, connect_timeout=10,
        )

    def test_conexao_despachante_com_timeouts(self):
        credenciais = {"host": "banco.example", "port": 3307, "user": "usuario", "password": "senha-ficticia"}
        with patch("bifrost.motor.executores.helper_shared_glue_lambda.controle_conexao.pymysql.connect") as conectar:
            ConexaoControle(credenciais, "controle").abrir_mysql(autocommit=True, limitar_operacao=True)
        conectar.assert_called_once_with(
            host="banco.example", port=3307, user="usuario", password="senha-ficticia",
            database="controle", autocommit=True, connect_timeout=10, read_timeout=60, write_timeout=60,
        )

    def test_nao_expõe_credenciais_na_representacao(self):
        conexao = ConexaoControle({"password": "senha-ficticia"}, "controle")
        self.assertNotIn("senha-ficticia", repr(conexao))
