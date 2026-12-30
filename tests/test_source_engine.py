import unittest
from unittest.mock import MagicMock, patch

import pymysql

from bifrost.motor.executores.helper_shared_glue_lambda import source_engine as motor


class TestFonteDados(unittest.TestCase):
    def fonte(self, tipo):
        fonte = motor.FonteDados({"type": tipo, "schema": "base"})
        fonte.abrir = MagicMock()
        return fonte

    def test_catalogo_postgres(self):
        fonte = self.fonte("postgres")
        conexao = fonte.abrir.return_value
        cursor = conexao.cursor.return_value.__enter__.return_value
        cursor.fetchall.return_value = [
            ("pedido", "id", "integer", 2, "int4", None, None, True, None),
            ("pedido", "loja", "integer", 1, "int4", None, None, True, None),
            ("pedido", "status", "estado[]", 0, "_estado", None, None, False, "e"),
            ("pedido", "updated_at", "timestamp", 0, "timestamp", None, None, True, None),
        ]
        tabela = fonte.descobrir_tabelas()[0]
        self.assertFalse(tabela["readable"])
        self.assertEqual(tabela["primary_key"], ["loja", "id"])
        self.assertEqual(tabela["columns"][2]["array_element_kind"], "enum")
        self.assertEqual(tabela["watermark_candidates"], ["updated_at"])
        self.assertEqual(tabela["updated_at_column"], "updated_at")
        conexao.close.assert_called_once()

    def test_permissao_mysql_e_falha_de_conexao(self):
        for codigo in (1142, 1143, 2013):
            with self.subTest(codigo=codigo):
                fonte = self.fonte("mysql")
                conexao = fonte.abrir.return_value
                cursor = conexao.cursor.return_value.__enter__.return_value
                cursor.fetchall.return_value = [
                    ("a", "id", "int", 1, "int", 10, 0),
                    ("a", "valor", "decimal", 0, "decimal", 15, 2),
                    ("b", "id", "int", 1, "int", 10, 0),
                ]
                cursor.execute.side_effect = [None, pymysql.OperationalError(codigo, "teste"), None]
                if codigo == 2013:
                    with self.assertRaises(pymysql.OperationalError):
                        fonte.descobrir_tabelas()
                else:
                    tabelas = fonte.descobrir_tabelas()
                    self.assertFalse(tabelas[0]["readable"])
                    self.assertTrue(tabelas[1]["readable"])
                    self.assertEqual(cursor.execute.call_count, 3)
                    self.assertEqual(tabelas[0]["columns"][1]["numeric_scale"], 2)
                conexao.close.assert_called_once()

    def test_catalogo_vazio(self):
        for tipo in ("postgres", "mysql"):
            fonte = self.fonte(tipo)
            fonte.abrir.return_value.cursor.return_value.__enter__.return_value.fetchall.return_value = []
            self.assertEqual(fonte.descobrir_tabelas(permitir_vazio=True), [])
            with self.assertRaisesRegex(ValueError, "Nenhuma tabela"):
                fonte.descobrir_tabelas()

    def test_lotes_e_intervalo(self):
        for tipo in ("postgres", "mysql"):
            for watermark in (None, "updated_at", "ausente"):
                with self.subTest(tipo=tipo, watermark=watermark):
                    fonte = self.fonte(tipo)
                    conexao = MagicMock()
                    cursor = conexao.cursor.return_value
                    cursor.__enter__.return_value = cursor
                    cursor.fetchmany.side_effect = [[(1,)], [(2,)], []]
                    colunas = [{"name": "updated_at", "type": "timestamp", "udt_name": "timestamp"}]
                    with patch.object(motor, "limites_consulta_utc", return_value=(10, 20)) as limites:
                        lotes = fonte.lotes(conexao, "pedidos", colunas, watermark, 10, 20)
                        if watermark == "ausente":
                            with self.assertRaisesRegex(ValueError, "watermark"):
                                list(lotes)
                            cursor.execute.assert_not_called()
                            continue
                        self.assertEqual(list(lotes), [[(1,)], [(2,)]])
                        consulta, parametros = cursor.execute.call_args.args
                        if watermark is None:
                            limites.assert_not_called()
                            self.assertIsNone(parametros)
                            self.assertNotIn("WHERE", str(consulta))
                        else:
                            self.assertEqual(parametros, (10, 20))
                            self.assertIn(">= %s", str(consulta))
                            self.assertIn("< %s", str(consulta))
                        cursor.fetchmany.assert_called_with(15000)

    def test_mysql_preserva_erro_de_leitura_e_escapa_identificadores(self):
        fonte = self.fonte("mysql")
        conexao = MagicMock()
        cursor = conexao.cursor.return_value
        cursor.fetchmany.side_effect = RuntimeError("leitura")
        cursor.close.side_effect = RuntimeError("fechamento")
        with self.assertRaisesRegex(RuntimeError, "leitura"):
            list(fonte.lotes(conexao, "docs", [{"name": "a`b", "udt_name": "blob"}]))
        self.assertIn("TO_BASE64(`a``b`)", cursor.execute.call_args.args[0])
        cursor.close.assert_called_once()
