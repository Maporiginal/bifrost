"""Confere o uso compartilhado e a limpeza de tabelas temporárias."""

import importlib
import io
import json
import unittest
from unittest.mock import Mock, MagicMock, patch

load = importlib.import_module("bifrost.motor.executores.lambda.load")


class TempDatasetTest(unittest.TestCase):
    def test_carga_em_duas_partes_valida_staging_antes_do_watermark(self):
        for cenario in ("sucesso", "segunda_parte", "contagem", "merge"):
            with self.subTest(cenario=cenario):
                self.verificar_carga_em_duas_partes(cenario)

    def verificar_carga_em_duas_partes(self, cenario):
        configuracao = {
            "pipeline_id": "pipeline_teste",
            "environment": "dev",
            "storage": {"bucket": "bucket"},
            "destination": {
                "project": "projeto", "raw_dataset": "raw", "temp_dataset": "staging_teste",
            },
            "tables": [{
                "name": "pedidos", "incremental_status": "ELIGIBLE",
                "columns": [{"name": "id"}, {"name": "updated_at"}],
                "primary_key": ["id"], "watermark_column": "updated_at",
                "incremental_capability": "INSERT_UPDATE",
            }],
        }
        manifesto = {
            "table": "pedidos", "pipeline_id": "pipeline_teste", "environment": "dev",
            "row_count": 1, "parts": ["bifrost/dev/pipeline_teste/execucoes/incremental/2026-10-27/08-00-00.000000/tabelas/pedidos/parte.parquet"],
            "primary_key": ["id"], "watermark_column": "updated_at",
            "incremental_capability": "INSERT_UPDATE", "execution_id": "1234-5678",
            "run_started_at": "2026-10-27T08:00:00+00:00",
            "window_end": "2026-10-27T08:00:00+00:00",
        }
        evento = {
            "bucket": "bucket",
            "manifest_key": "bifrost/dev/pipeline_teste/execucoes/incremental/2026-10-27/08-00-00.000000/tabelas/pedidos/manifesto.json",
            "execution_id": "1234-5678",
        }
        manifesto["row_count"] = 20_000
        manifesto["parts"].append(manifesto["parts"][0].replace("parte.parquet", "segunda.parquet"))
        cliente_s3 = Mock()
        cliente_s3.get_object.side_effect = [
            {"Body": io.BytesIO(json.dumps(manifesto).encode())},
            {"Body": io.BytesIO(b"primeira")},
            {"Body": io.BytesIO(b"segunda")},
        ]
        cliente_bigquery = Mock()
        staging = cliente_bigquery.get_table.return_value
        staging.num_rows = 20_000
        staging.schema = [Mock(), Mock()]
        staging.schema[0].name = "id"
        staging.schema[1].name = "updated_at"
        if cenario == "contagem":
            staging.num_rows = 19_999
        if cenario == "merge":
            cliente_bigquery.query.return_value.result.side_effect = RuntimeError("merge")
        if cenario == "segunda_parte":
            cliente_bigquery.load_table_from_file.side_effect = [Mock(), RuntimeError("segunda parte")]
        with (
            patch.object(load, "validar_selecao"),
            patch.object(load, "abrir_controle", return_value=MagicMock()),
            patch.object(load.boto3, "client", return_value=cliente_s3),
            patch.object(load, "abrir_bigquery", return_value=cliente_bigquery),
            patch.object(load, "validar_contrato"),
            patch.object(load, "sql_incremental", return_value="MERGE"),
            patch.object(load, "publicar_watermark") as publicar,
        ):
            if cenario == "sucesso":
                resultado = load.executar_carga(evento, configuracao)
                self.assertEqual(resultado["rows_published"], 20_000)
                publicar.assert_called_once()
            else:
                with self.assertRaises(RuntimeError):
                    load.executar_carga(evento, configuracao)
                publicar.assert_not_called()
            chamadas = cliente_bigquery.load_table_from_file.call_args_list
            self.assertEqual(len(chamadas), 2)
            modos = [chamada.kwargs["job_config"].write_disposition for chamada in chamadas]
            self.assertEqual(modos, ["WRITE_TRUNCATE", "WRITE_APPEND"])
            if cenario == "segunda_parte":
                cliente_bigquery.get_table.assert_not_called()
            else:
                cliente_bigquery.get_table.assert_called_once()
            if cenario in ("segunda_parte", "contagem"):
                cliente_bigquery.query.assert_not_called()
        cliente_bigquery.delete_table.assert_called_once_with(
            "projeto.staging_teste._bifrost_pedidos_12345678", not_found_ok=True,
        )


if __name__ == "__main__":
    unittest.main()
