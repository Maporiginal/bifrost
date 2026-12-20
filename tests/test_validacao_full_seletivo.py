import unittest
from unittest.mock import Mock

from google.api_core.exceptions import NotFound

from bifrost.motor.gerenciamento_implantacao_aws.publicar import validar_raws_do_full


class TestValidacaoFullSeletivo(unittest.TestCase):
    def test_valida_somente_as_tabelas_selecionadas(self):
        cliente = Mock()
        destino = {"project": "projeto", "raw_dataset": "raw"}
        tabelas = [{"name": "aprovada"}, {"name": "sem_acesso"}, {"name": "fora"}]
        resultados = {"aprovada": "SUCCESS", "sem_acesso": "SKIPPED_PERMISSION"}
        quantidade = validar_raws_do_full(cliente, destino, tabelas, ["aprovada", "sem_acesso"], resultados)
        self.assertEqual(quantidade, 1)
        cliente.get_table.assert_called_once_with("projeto.raw.aprovada")

    def test_rejeita_auditoria_ausente_ou_falha(self):
        cliente = Mock()
        destino = {"project": "projeto", "raw_dataset": "raw"}
        for resultados in ({}, {"aprovada": "FAILED"}):
            with self.subTest(resultados=resultados):
                with self.assertRaises(RuntimeError):
                    validar_raws_do_full(cliente, destino, [{"name": "aprovada"}], ["aprovada"], resultados)
        cliente.get_table.assert_not_called()

    def test_full_sem_selecao_valida_o_catalogo(self):
        cliente = Mock()
        destino = {"project": "projeto", "raw_dataset": "raw"}
        tabelas = [{"name": "aprovada"}, {"name": "vazia"}, {"name": "sem_acesso"}]
        resultados = {"aprovada": "SUCCESS", "vazia": "EMPTY_SOURCE", "sem_acesso": "SKIPPED_PERMISSION"}
        quantidade = validar_raws_do_full(cliente, destino, tabelas, None, resultados)
        self.assertEqual(quantidade, 2)
        self.assertEqual({chamada.args[0] for chamada in cliente.get_table.call_args_list}, {"projeto.raw.aprovada", "projeto.raw.vazia"})

    def test_rejeita_raw_selecionada_ausente(self):
        cliente = Mock()
        cliente.get_table.side_effect = NotFound("RAW ausente")
        with self.assertRaises(NotFound):
            validar_raws_do_full(cliente, {"project": "projeto", "raw_dataset": "raw"}, [{"name": "aprovada"}], ["aprovada"], {"aprovada": "SUCCESS"})

    def test_rejeita_selecao_vazia_ou_duplicada(self):
        for selecao in ([], ["aprovada", "aprovada"]):
            with self.subTest(selecao=selecao):
                with self.assertRaises(ValueError):
                    validar_raws_do_full(Mock(), {}, [], selecao, {})
