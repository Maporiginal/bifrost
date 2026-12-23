import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from bifrost.motor.gerenciamento_implantacao_aws import iam


class TestIamPublicacao(unittest.TestCase):
    def test_insumos_iguais_aplicam_uma_vez_e_mudanca_reaplica(self):
        sessao = Mock()
        cliente = sessao.client.return_value
        cliente.get_caller_identity.return_value = {"Account": "123"}
        cliente.get_bucket_location.return_value = {"LocationConstraint": "us-east-1"}
        cliente.head_object.return_value = {"ETag": "estado-reconciliado"}
        candidata = {"environment": "dev", "pipeline_id": "piloto", "execution_mode": "FULL"}
        cache = {}
        with tempfile.TemporaryDirectory() as pasta:
            workspace = Path(pasta)
            (workspace / "main.tf").write_text("template")
            (workspace / ".terraform.lock.hcl").write_text("lock")
            with (
                patch.object(iam, "diretorio_terraform", return_value=workspace),
                patch.object(iam, "inventariar_releases_iam", return_value={}),
                patch.object(iam, "executar_comando") as terraform,
                patch.object(iam, "consultar_comando", return_value="{}"),
                patch.object(iam, "verificar_cota_politicas") as cotas,
            ):
                primeiro = iam.sincronizar_papeis_compartilhados(sessao, candidata, cache_publicacao=cache)
                segundo = iam.sincronizar_papeis_compartilhados(sessao, candidata, cache_publicacao=cache)
                self.assertEqual(primeiro, segundo)
                self.assertEqual(terraform.call_count, 3)
                cotas.assert_called_once()
                candidata["execution_mode"] = "INCREMENTAL"
                iam.sincronizar_papeis_compartilhados(sessao, candidata, cache_publicacao=cache)
                self.assertEqual(terraform.call_count, 6)
                self.assertEqual(cotas.call_count, 2)

    def test_manifesto_reutilizado_mas_ponteiro_reconsultado(self):
        cliente = Mock()
        cliente.get_paginator.return_value.paginate.return_value = [
            {"CommonPrefixes": [{"Prefix": "bifrost/dev/piloto/"}]},
        ]
        manifesto = {"configuration": {"pipeline_id": "piloto", "environment": "dev", "aws_region": "us-east-1", "storage": {}}}
        cliente.get_object.side_effect = [
            {"Body": io.StringIO(json.dumps({"release_id": "v1"}))},
            {"Body": io.StringIO(json.dumps(manifesto))},
            {"Body": io.StringIO(json.dumps({"release_id": "v1"}))},
        ]
        cache = {}
        with patch.object(iam, "BUCKETS_POR_REGIAO", {"us-east-1": "bucket"}), patch.object(iam, "bucket_da_regiao", return_value="bucket"):
            primeiro = iam.inventariar_releases_iam(cliente, "dev", cache)
            segundo = iam.inventariar_releases_iam(cliente, "dev", cache)
        self.assertEqual(primeiro, segundo)
        self.assertEqual(cliente.get_object.call_count, 3)

    def test_falha_de_inventario_impede_terraform(self):
        sessao = Mock()
        with (
            patch.object(iam, "inventariar_releases_iam", side_effect=RuntimeError("S3 indisponível")),
            patch.object(iam, "executar_comando") as terraform,
        ):
            with self.assertRaisesRegex(RuntimeError, "S3 indisponível"):
                iam.sincronizar_papeis_compartilhados(sessao, {"environment": "dev"})
            terraform.assert_not_called()
