import unittest
from unittest.mock import Mock, patch

from bifrost.motor.executores.glue.spark_full import validar_contagem_origem_parquet
from bifrost.motor.executores.glue.full import enviar_resumo_full


class ContagemFullTest(unittest.TestCase):
    def test_contagens_iguais_e_diferencas_dentro_da_margem(self):
        self.assertIsNone(validar_contagem_origem_parquet("tabela", 1000, 1000, 0.1))
        self.assertEqual(validar_contagem_origem_parquet("tabela", 1000, 999, 0.1)["difference"], -1)
        self.assertEqual(validar_contagem_origem_parquet("tabela", 1000, 1001, 0.1)["difference"], 1)

    def test_diferencas_fora_da_margem_e_origem_vazia(self):
        with self.assertRaises(RuntimeError):
            validar_contagem_origem_parquet("tabela", 1000, 998, 0.1)
        with self.assertRaises(RuntimeError):
            validar_contagem_origem_parquet("tabela", 0, 1, 100)

    def test_margem_invalida(self):
        for margem in (-1, 101, True, "0.1"):
            with self.subTest(margem=margem):
                with self.assertRaises(ValueError):
                    validar_contagem_origem_parquet("tabela", 100, 100, margem)

    def test_alerta_de_divergencia_aceita_e_aviso(self):
        cliente = Mock()
        divergencia = validar_contagem_origem_parquet("tabela", 1000, 999, 0.1)
        with patch.dict("os.environ", {"SNS_ARN": "arn:aws:sns:us-east-1:123456789012:teste"}), patch("bifrost.motor.executores.glue.full.boto3.client", return_value=cliente):
            enviar_resumo_full({"pipeline_id": "piloto", "environment": "dev"}, "execucao", "SUCCESS", [], [], [], [divergencia])
        self.assertIn("WARNING", cliente.publish.call_args.kwargs["Subject"])
        self.assertIn("origem=1000, Parquet=999", cliente.publish.call_args.kwargs["Message"])
