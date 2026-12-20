import unittest
from unittest.mock import Mock

from bifrost.motor.configuracao_pipeline.preparar_controle import validar_colunas


class TestPrepararControle(unittest.TestCase):
    def test_aceita_indice_secundario_equivalente_com_nome_diferente(self):
        cursor = Mock()
        cursor.fetchall.side_effect = [
            [("table_execution_id", "bigint", "NO", "bigint unsigned", "")],
            [("fk_ingestao_evento_tabela", 1, "table_execution_id")],
            [],
        ]
        instrucao = (
            "CREATE TABLE `tb_bifrost_auditoria_evento` (\n"
            "    table_execution_id BIGINT UNSIGNED NOT NULL,\n"
            "    KEY ix_ingestao_evento_tabela (table_execution_id)\n"
            ")"
        )

        validar_colunas(cursor, "controle", "tb_bifrost_auditoria_evento", instrucao)

    def test_rejeita_indice_equivalente_com_colunas_diferentes(self):
        cursor = Mock()
        cursor.fetchall.side_effect = [
            [("table_execution_id", "bigint", "NO", "bigint unsigned", "")],
            [("fk_ingestao_evento_tabela", 1, "execution_id")],
        ]
        instrucao = (
            "CREATE TABLE `tb_bifrost_auditoria_evento` (\n"
            "    table_execution_id BIGINT UNSIGNED NOT NULL,\n"
            "    KEY ix_ingestao_evento_tabela (table_execution_id)\n"
            ")"
        )

        with self.assertRaisesRegex(RuntimeError, "ix_ingestao_evento_tabela"):
            validar_colunas(cursor, "controle", "tb_bifrost_auditoria_evento", instrucao)


if __name__ == "__main__":
    unittest.main()
