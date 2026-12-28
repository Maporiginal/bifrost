import json
import unittest
from importlib import import_module
from unittest.mock import patch

from bifrost.motor.executores.helper_shared_glue_lambda.bigquery_engine import sql_full


controle = import_module("bifrost.motor.executores.lambda.control")


class TestAlertasFullOrquestracao(unittest.TestCase):
    def test_timeout_notifica_sem_exigir_conexao_de_controle(self):
        evento = {
            "action": "notify_full_failure",
            "execution": "arn:execucao",
            "state": {
                "pipeline_id": "backoffice",
                "environment": "prod",
                "glue_status": {"JobRun": {"JobRunState": "TIMEOUT", "Id": "jr_teste", "Timeout": 120}},
            },
        }
        with patch.dict(controle.os.environ, {"SNS_ARN": "arn:aws:sns:us-east-1:123:alertas"}), patch.object(
            controle.boto3, "client"
        ) as cliente, patch.object(controle, "abrir_controle") as mysql:
            with self.assertLogs(level="ERROR"):
                controle.processar_evento(evento, None)
        mysql.assert_not_called()
        publicar = cliente.return_value.publish
        publicar.assert_called_once()
        mensagem = publicar.call_args.kwargs["Message"]
        for trecho in ("TIMEOUT", "jr_teste", "120", "arn:execucao"):
            self.assertIn(trecho, mensagem)

    def test_causa_da_lambda_aparece_no_alerta(self):
        falha = {
            "table": "risk_order_identity", "stage": "LOAD", "execution_id": "tabela-1",
            "error": {"Error": "RuntimeError", "Cause": json.dumps({"errorMessage": "BOOL → INT64"})},
        }
        with patch.dict(controle.os.environ, {"SNS_ARN": "arn:aws:sns:us-east-1:123:alertas"}), patch.object(
            controle.boto3, "client"
        ) as cliente:
            with self.assertLogs(level="ERROR"):
                controle.enviar_resumo_falhas_incrementais("backoffice", "prod", "ciclo-1", [falha])
        self.assertIn("BOOL → INT64", cliente.return_value.publish.call_args.kwargs["Message"])

    def test_arredondamento_json_limitado_ao_destino_e_coluna(self):
        colunas = [{"name": "payload"}, {"name": "outro"}]
        contrato = {"payload": "JSON", "outro": "JSON"}
        sql = sql_full("allugator-main.v2_allu_backoffice_prd.analysis_engine_runs", "staging", colunas, contrato)
        self.assertIn("s.`payload` AS STRING), wide_number_mode=>'round'", sql)
        self.assertIn("s.`outro` AS STRING), wide_number_mode=>'exact'", sql)
        sql = sql_full("outro_projeto.v2_allu_backoffice_prd.analysis_engine_runs", "staging", colunas, contrato)
        self.assertNotIn("wide_number_mode=>'round'", sql)
