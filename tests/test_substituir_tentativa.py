import io
import json
import unittest
from unittest.mock import MagicMock, Mock, patch

from botocore.exceptions import ClientError

from bifrost.motor.gerenciamento_implantacao_aws import publicar


class SubstituirTentativaTest(unittest.TestCase):
    def setUp(self):
        self.configuracao = {"pipeline_id": "piloto", "environment": "dev", "aws_region": "us-east-1"}
        self.tentativa = {"id": "anterior", "pipeline_id": "piloto", "environment": "dev", "region": "us-east-1", "account": "123", "status": "FAILED"}
        self.sessao = Mock()
        self.s3, self.step, self.glue = Mock(), Mock(), Mock()
        sts = Mock()
        sts.get_caller_identity.return_value = {"Account": "123"}
        self.sessao.client.side_effect = lambda servico: {"sts": sts, "s3": self.s3, "stepfunctions": self.step, "glue": self.glue}[servico]
        self.s3.get_object.return_value = {"Body": io.BytesIO(json.dumps(self.tentativa).encode())}
        self.s3.head_object.side_effect = ClientError({"Error": {"Code": "404"}}, "HeadObject")
        self.step.get_paginator.return_value.paginate.return_value = [{"executions": []}]
        self.glue.get_paginator.return_value.paginate.return_value = [{"JobRuns": []}]
        self.controle = MagicMock()
        self.controle.cursor.return_value.__enter__.return_value.fetchone.return_value = ("PENDING", 0, 0, None)

    def test_preserva_diario_quando_nao_ha_atividade(self):
        with patch.object(publicar.boto3, "Session", return_value=self.sessao), patch.object(publicar, "obrigatorio", return_value="123"), patch.object(publicar, "bucket_da_regiao", return_value="bucket-ficticio"), patch.object(publicar, "atividade_expirada", return_value=True), patch.object(publicar, "assumir_recuperacao", return_value={"id": "nova"}), patch.object(publicar, "concluir_tentativa") as concluir, patch("bifrost.motor.executores.helper_shared_glue_lambda.common.abrir_controle", return_value=self.controle):
            publicar.substituir_tentativa_confirmada(self.configuracao)
        self.assertIn("tentativas-substituidas/anterior.json", self.s3.put_object.call_args.kwargs["Key"])
        concluir.assert_called_once()

    def test_bloqueia_tentativa_ativa(self):
        with patch.object(publicar.boto3, "Session", return_value=self.sessao), patch.object(publicar, "obrigatorio", return_value="123"), patch.object(publicar, "bucket_da_regiao", return_value="bucket-ficticio"), patch.object(publicar, "atividade_expirada", return_value=False), patch.object(publicar, "assumir_recuperacao") as assumir:
            with self.assertRaisesRegex(RuntimeError, "ainda pode estar ativa"):
                publicar.substituir_tentativa_confirmada(self.configuracao)
        assumir.assert_not_called()

    def test_bloqueia_conta_diferente(self):
        with patch.dict("os.environ", {"AWS_ACCOUNT_ID": "456"}), patch.object(publicar.boto3, "Session", return_value=self.sessao):
            with self.assertRaisesRegex(ValueError, "conta AWS ativa não corresponde"):
                publicar.substituir_tentativa_confirmada(self.configuracao)
        self.s3.get_object.assert_not_called()

    def test_bloqueia_step_functions_ativa(self):
        self.step.get_paginator.return_value.paginate.return_value = [{"executions": [{"status": "RUNNING"}]}]
        with patch.object(publicar.boto3, "Session", return_value=self.sessao), patch.object(publicar, "obrigatorio", return_value="123"), patch.object(publicar, "bucket_da_regiao", return_value="bucket-ficticio"), patch.object(publicar, "atividade_expirada", return_value=True), patch.object(publicar, "assumir_recuperacao") as assumir:
            with self.assertRaisesRegex(RuntimeError, "Step Functions ativa"):
                publicar.substituir_tentativa_confirmada(self.configuracao)
        assumir.assert_not_called()

    def test_bloqueia_lock_terraform(self):
        self.s3.head_object.side_effect = None
        with patch.object(publicar.boto3, "Session", return_value=self.sessao), patch.object(publicar, "obrigatorio", return_value="123"), patch.object(publicar, "bucket_da_regiao", return_value="bucket-ficticio"), patch.object(publicar, "atividade_expirada", return_value=True), patch.object(publicar, "assumir_recuperacao") as assumir:
            with self.assertRaisesRegex(RuntimeError, "Terraform está bloqueado"):
                publicar.substituir_tentativa_confirmada(self.configuracao)
        assumir.assert_not_called()

    def test_bloqueia_reserva_no_controle(self):
        self.controle.cursor.return_value.__enter__.return_value.fetchone.return_value = ("PENDING", 0, 1, "reserva")
        with patch.object(publicar.boto3, "Session", return_value=self.sessao), patch.object(publicar, "obrigatorio", return_value="123"), patch.object(publicar, "bucket_da_regiao", return_value="bucket-ficticio"), patch.object(publicar, "atividade_expirada", return_value=True), patch.object(publicar, "assumir_recuperacao") as assumir, patch("bifrost.motor.executores.helper_shared_glue_lambda.common.abrir_controle", return_value=self.controle):
            with self.assertRaisesRegex(RuntimeError, "lock/reserva ativo"):
                publicar.substituir_tentativa_confirmada(self.configuracao)
        assumir.assert_not_called()
