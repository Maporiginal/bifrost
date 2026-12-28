import io
import json
import os
import unittest
from unittest.mock import MagicMock, patch

from bifrost import publicar_remoto
from bifrost.motor.gerenciamento_implantacao_aws import publicacao_remota as remoto


class PublicacaoRemotaTest(unittest.TestCase):
    def setUp(self):
        ambiente = patch.dict(os.environ, {
            "AWS_ACCOUNT_ID": "123456789012", "BIFROST_CODEBUILD_REGION": "us-east-1",
            "BIFROST_CODEBUILD_PROJECT_DEV": "teste", "BIFROST_CODEBUILD_BUCKET": "bucket",
        })
        ambiente.start()
        self.addCleanup(ambiente.stop)
        self.cadastro = dict(environment="dev", pipeline_id="teste", aws_region="sa-east-1")
        self.aws = MagicMock()
        self.aws.get_caller_identity.return_value = {"Account": "123456789012"}
        self.aws.batch_get_projects.return_value = {"projects": [{"environment": {"environmentVariables": [
            {"name": "BIFROST_ENV", "value": "dev"}, {"name": "BIFROST_BUCKET", "value": "bucket"}
        ]}}]}
        self.aws.start_build.return_value = {"build": {"id": "teste:1"}}
        sessao = patch("boto3.Session")
        sessao.start().return_value.client.return_value = self.aws
        self.addCleanup(sessao.stop)

    def test_pedido_e_publicador(self):
        for full in ["sim", "nao"]:
            _, identificador = remoto.iniciar(self.cadastro, full)
            self.assertEqual(identificador, "teste:1")
            envio = self.aws.put_object.call_args.kwargs
            self.assertEqual(envio["IfNoneMatch"], "*")
            self.assertTrue(envio["Key"].startswith("bifrost/candidatos/dev/"))
            self.assertEqual(json.loads(envio["Body"])["cadastro"], self.cadastro)
            dados = self.aws.start_build.call_args.kwargs["environmentVariablesOverride"]
            valores = {item["name"]: item["value"] for item in dados}
            valores.update(BIFROST_BUCKET="bucket", BIFROST_ENV="dev")
            with patch.dict(os.environ, valores), patch("boto3.client", return_value=self.aws), patch("subprocess.run") as run:
                self.aws.get_object.return_value = {"Body": io.BytesIO(envio["Body"])}
                run.return_value.returncode = 3
                self.assertEqual(publicar_remoto.executar(), 3)
                self.assertEqual(run.call_args.args[0][-2:], ["--full", full])
                self.assertEqual(run.call_count, 1)
                self.aws.get_object.return_value = {"Body": io.BytesIO(b"alterado")}
                with self.assertRaises(ValueError):
                    publicar_remoto.executar()
                self.assertEqual(run.call_count, 1)

    def test_conta_incorreta(self):
        self.aws.get_caller_identity.return_value = {"Account": "outra"}
        with self.assertRaises(ValueError):
            remoto.iniciar(self.cadastro, "sim")
        self.aws.put_object.assert_not_called()

    def test_erro_envio(self):
        self.aws.put_object.side_effect = OSError()
        with self.assertRaises(OSError):
            remoto.iniciar(self.cadastro, "nao")
        self.aws.start_build.assert_not_called()

    def test_ambiente(self):
        with self.assertRaises(ValueError):
            remoto.validar_pedido(self.cadastro, "prod", "sim")

    def test_logs_e_falha(self):
        sessao = MagicMock()
        sessao.client.return_value = self.aws
        self.aws.batch_get_builds.return_value = {"builds": [{"buildStatus": "FAILED", "logs": {
            "groupName": "g", "streamName": "s"}}]}
        self.aws.get_log_events.side_effect = [
            {"events": [{"message": "erro"}], "nextForwardToken": "1"},
            {"events": [], "nextForwardToken": "1"}]
        linhas = []
        self.assertEqual(remoto.acompanhar(sessao, "teste:1", linhas.append), "FAILED")
        self.assertEqual(linhas, ["erro\n"])
