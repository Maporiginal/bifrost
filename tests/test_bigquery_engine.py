import unittest

from bifrost.motor.executores.helper_shared_glue_lambda.bigquery_engine import identificador, sql_full, sql_incremental


class TestBigQueryEngine(unittest.TestCase):
    def test_sql_incremental_chave_composta_exato(self):
        colunas = [{"name": "id"}, {"name": "tenant"}, {"name": "updated_at"}]
        contrato = {"id": "INT64", "tenant": "STRING", "updated_at": "TIMESTAMP"}
        esperado = "MERGE `p.d.t` t USING (SELECT * EXCEPT(`numero_linha_bifrost`) FROM (SELECT s.*, ROW_NUMBER() OVER (PARTITION BY `tenant`, `id` ORDER BY `updated_at` DESC, TO_JSON_STRING(s) DESC) AS `numero_linha_bifrost` FROM `p.s.t` s) WHERE `numero_linha_bifrost` = 1) s ON t.`tenant` = CAST(s.`tenant` AS STRING) AND t.`id` = CAST(s.`id` AS INT64) WHEN MATCHED THEN UPDATE SET t.`updated_at` = s.`updated_at` WHEN NOT MATCHED THEN INSERT (`id`, `tenant`, `updated_at`) VALUES (CAST(s.`id` AS INT64), CAST(s.`tenant` AS STRING), s.`updated_at`)"
        consulta = sql_incremental("p.d.t", "p.s.t", colunas, ["tenant", "id"], contrato, "updated_at", "INSERT_UPDATE")
        self.assertEqual(consulta, esperado)

    def test_sql_full_exato(self):
        colunas = [{"name": "id"}, {"name": "updated_at"}]
        contrato = {"id": "INT64", "updated_at": "TIMESTAMP"}
        esperado = "CREATE OR REPLACE TABLE `p.d.t` AS SELECT CAST(s.`id` AS INT64) AS `id`, s.`updated_at` AS `updated_at` FROM `p.s.t` s"
        self.assertEqual(sql_full("p.d.t", "p.s.t", colunas, contrato), esperado)

    def test_sql_incremental_exato(self):
        colunas = [{"name": "id"}, {"name": "updated_at"}]
        contrato = {"id": "INT64", "updated_at": "TIMESTAMP"}
        inicio = "MERGE `p.d.t` t USING (SELECT * EXCEPT(`numero_linha_bifrost`) FROM (SELECT s.*, ROW_NUMBER() OVER (PARTITION BY `id` ORDER BY `updated_at` DESC, TO_JSON_STRING(s) DESC) AS `numero_linha_bifrost` FROM `p.s.t` s) WHERE `numero_linha_bifrost` = 1) s ON t.`id` = CAST(s.`id` AS INT64) "
        fim = "WHEN NOT MATCHED THEN INSERT (`id`, `updated_at`) VALUES (CAST(s.`id` AS INT64), s.`updated_at`)"
        atualizacao = "WHEN MATCHED THEN UPDATE SET t.`updated_at` = s.`updated_at` "
        self.assertEqual(sql_incremental("p.d.t", "p.s.t", colunas, ["id"], contrato, "updated_at", "INSERT_UPDATE"), inicio + atualizacao + fim)
        self.assertEqual(sql_incremental("p.d.t", "p.s.t", colunas, ["id"], contrato, "updated_at", "INSERT_ONLY"), inicio + fim)

    def test_identificador_rejeita_sql_injetado(self):
        with self.assertRaises(ValueError):
            identificador("tabela; DROP TABLE exemplo")

    def test_incremental_deduplica_e_atualiza_por_chave(self):
        colunas = [
            {"name": "id", "type": "integer", "udt_name": "int4"},
            {"name": "updated_at", "type": "timestamp", "udt_name": "timestamp"},
        ]
        contrato = {"id": "INT64", "updated_at": "TIMESTAMP"}
        consulta = sql_incremental("projeto.raw.tabela", "projeto.staging.tabela", colunas, ["id"], contrato, "updated_at", "INSERT_UPDATE")
        self.assertIn("MERGE", consulta)
        self.assertIn("PARTITION BY `id`", consulta)
        self.assertIn("WHEN MATCHED", consulta)
