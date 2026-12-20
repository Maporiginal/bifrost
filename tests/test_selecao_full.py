import unittest

from bifrost.motor.executores.glue.full import selecionar_tabelas_full


class SelecaoFullTest(unittest.TestCase):
    def test_cadastro_antigo_preserva_todas_as_tabelas(self):
        tabelas = [{"name": "a"}, {"name": "b"}]
        self.assertEqual(selecionar_tabelas_full(tabelas, None), tabelas)

    def test_selecao_limita_o_full(self):
        tabelas = [{"name": "a"}, {"name": "b"}]
        self.assertEqual(selecionar_tabelas_full(tabelas, ["b"]), [{"name": "b"}])

    def test_selecao_vazia_ou_ausente_e_bloqueada(self):
        for selecao in ([], [""], ["desconhecida"]):
            with self.subTest(selecao=selecao):
                with self.assertRaises(ValueError):
                    selecionar_tabelas_full([{"name": "a"}], selecao)
