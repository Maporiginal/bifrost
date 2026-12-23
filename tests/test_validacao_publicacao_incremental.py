import json
import unittest
from unittest.mock import Mock

from bifrost.motor.gerenciamento_implantacao_aws.publicar import (
    ValidacaoPublicacaoFalhou,
    validar_execucao_incremental,
)


class TestValidacaoPublicacaoIncremental(unittest.TestCase):
    def setUp(self):
        self.cliente = Mock()
        self.execucao = {
            "status": "SUCCEEDED",
            "input": json.dumps({"pipeline_id": "piloto", "mode": "INCREMENTAL"}),
            "output": json.dumps([{"released": True, "status": "SUCCESS", "waiting_full": ["nova"]}]),
        }
        self.cliente.describe_execution.return_value = self.execucao

    def test_sucesso_independente_da_contagem_no_historico(self):
        self.assertEqual(validar_execucao_incremental(self.cliente, "arn", "piloto"), ["nova"])
        self.cliente.get_paginator.assert_not_called()

    def test_falha_real_de_carga_bloqueia(self):
        self.execucao["output"] = json.dumps([{"released": True, "status": "FAILED"}])
        with self.assertRaises(ValidacaoPublicacaoFalhou):
            validar_execucao_incremental(self.cliente, "arn", "piloto")

    def test_resultado_sem_pipeline_ou_com_identidade_diferente_bloqueia(self):
        with self.assertRaisesRegex(RuntimeError, "pipeline esperado"):
            validar_execucao_incremental(self.cliente, "arn", "outro")
        self.execucao["output"] = "[]"
        with self.assertRaisesRegex(RuntimeError, "pipeline esperado"):
            validar_execucao_incremental(self.cliente, "arn", "piloto")
