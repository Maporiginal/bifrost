import unittest

from bifrost.motor.executores.helper_shared_glue_lambda.tipos_estruturados import ler_array_json, tipo_array_postgres
from bifrost.motor.executores.helper_shared_glue_lambda.common import schema_bigquery
from bifrost.motor.executores.helper_shared_glue_lambda.bigquery_engine import tipo_raw


class ArraysPostgresTest(unittest.TestCase):
    def test_array_texto_no_contrato_bigquery(self):
        coluna = {"name": "tags", "type": "text[]", "udt_name": "_text"}
        self.assertEqual(tipo_array_postgres(coluna), "STRING")
        self.assertEqual(tipo_raw(coluna), "ARRAY<STRING>")
        campo = schema_bigquery([coluna])[0]
        self.assertEqual((campo.field_type, campo.mode), ("STRING", "REPEATED"))
        self.assertEqual(ler_array_json('["a", "b"]', "tags"), ["a", "b"])

    def test_elemento_nulo_nao_e_descartado_silenciosamente(self):
        with self.assertRaises(ValueError):
            ler_array_json('[null]', "tags")
