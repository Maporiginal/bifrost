import importlib
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, call, patch

controle = importlib.import_module("bifrost.motor.executores.lambda.control")


class TestResumoFalhasIncrementais(unittest.TestCase):
    def test_consulta_reserva_full_nao_altera_transacao(self):
        conexao = MagicMock()
        cursor = conexao.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = ("pedido", None)
        resultado = controle.consultar_reserva_full(conexao, "piloto", "dev")
        self.assertEqual(resultado, ("pedido", None))
        self.assertEqual(cursor.execute.call_args.args[1], ("piloto", "dev"))
        self.assertNotIn("FOR UPDATE", cursor.execute.call_args.args[0])
        conexao.begin.assert_not_called()
        conexao.commit.assert_not_called()
        conexao.rollback.assert_not_called()
        conexao.close.assert_not_called()

    def test_resumo_de_falhas_ocorre_apos_commit_e_fechamento(self):
        conexao = MagicMock()
        conexao.cursor.return_value.__enter__.return_value.rowcount = 1
        trilha = MagicMock()
        trilha.attach_mock(conexao.commit, "commit")
        trilha.attach_mock(conexao.close, "fechar")
        evento = {"action": "finish", "pipeline_id": "piloto", "environment": "dev",
                  "owner_execution_id": "ciclo", "succeeded": True,
                  "results": [{"table": "pedidos", "status": "FAILED"}]}
        with patch.object(controle, "carregar_configuracao", return_value={"environment": "dev"}), patch.object(controle, "abrir_controle", return_value=conexao), patch.object(controle, "enviar_resumo_falhas_incrementais") as alerta:
            trilha.attach_mock(alerta, "alerta")
            resultado = controle.processar_evento(evento, None)
        self.assertEqual(resultado["status"], "FAILED")
        self.assertEqual([chamada[0] for chamada in trilha.mock_calls], ["commit", "fechar", "alerta"])
        self.assertEqual(trilha.mock_calls[0], call.commit())
        self.assertEqual(trilha.mock_calls[1], call.fechar())

    def test_aquisicao_full_sem_reserva_so_consulta_e_faz_rollback(self):
        conexao = MagicMock()
        cursor = conexao.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = None
        evento = {"action": "acquire_full", "pipeline_id": "piloto", "environment": "dev", "full_request_id": "pedido"}
        with patch.object(controle, "carregar_configuracao", return_value={"environment": "dev"}), patch.object(controle, "abrir_controle", return_value=conexao):
            with self.assertRaisesRegex(RuntimeError, "Reserva full inexistente"):
                controle.processar_evento(evento, None)
        self.assertEqual(cursor.execute.call_count, 1)
        self.assertIn("FOR UPDATE", cursor.execute.call_args.args[0])
        conexao.rollback.assert_called_once_with()
        conexao.commit.assert_not_called()
        conexao.close.assert_called_once_with()

    def test_falha_no_commit_incremental_nao_envia_resumo(self):
        conexao = MagicMock()
        conexao.cursor.return_value.__enter__.return_value.rowcount = 1
        conexao.commit.side_effect = RuntimeError("commit indisponível")
        evento = {"action": "finish", "pipeline_id": "piloto", "environment": "dev",
                  "owner_execution_id": "ciclo", "succeeded": False,
                  "results": [{"table": "pedidos", "status": "FAILED"}]}
        with patch.object(controle, "carregar_configuracao", return_value={"environment": "dev"}), patch.object(controle, "abrir_controle", return_value=conexao), patch.object(controle, "enviar_resumo_falhas_incrementais") as alerta:
            with self.assertRaisesRegex(RuntimeError, "commit indisponível"):
                controle.processar_evento(evento, None)
        alerta.assert_not_called()
        conexao.close.assert_called_once_with()

    def test_finalizacao_full_sem_auditoria_retorna_falha(self):
        conexao = MagicMock()
        cursor = conexao.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = None
        cursor.rowcount = 1
        evento = {"action": "finish_full", "pipeline_id": "piloto", "environment": "dev", "full_request_id": "pedido"}
        with patch.object(controle, "carregar_configuracao", return_value={"environment": "dev"}), patch.object(controle, "abrir_controle", return_value=conexao):
            resultado = controle.processar_evento(evento, None)
        self.assertEqual(resultado, {"released": True, "status": "FAILED"})
        self.assertEqual(cursor.execute.call_count, 2)
        conexao.commit.assert_called_once_with()
        conexao.close.assert_called_once_with()

    def test_aquisicao_full_cancela_se_reserva_nao_cobrir_espera_incremental(self):
        conexao = MagicMock()
        agora = datetime.now(timezone.utc).replace(tzinfo=None)
        conexao.cursor.return_value.__enter__.return_value.fetchone.return_value = (
            "incremental", agora + timedelta(minutes=1), "pedido", agora + timedelta(hours=1),
        )
        evento = {"action": "acquire_full", "pipeline_id": "piloto", "environment": "dev", "full_request_id": "pedido"}
        with patch.object(controle, "carregar_configuracao", return_value={"environment": "dev"}), patch.object(controle, "abrir_controle", return_value=conexao):
            with self.assertRaisesRegex(TimeoutError, "Incremental não terminou"):
                controle.processar_evento(evento, None)
        conexao.rollback.assert_called_once_with()
        conexao.commit.assert_not_called()
        conexao.close.assert_called_once_with()

    def test_finalizacao_full_running_registra_falha_antes_de_liberar(self):
        conexao = MagicMock()
        cursor = conexao.cursor.return_value.__enter__.return_value
        cursor.fetchone.side_effect = [("RUNNING", 123), None]
        cursor.fetchall.return_value = []
        cursor.rowcount = 1
        evento = {"action": "finish_full", "pipeline_id": "piloto", "environment": "dev", "full_request_id": "pedido"}
        with patch.object(controle, "carregar_configuracao", return_value={"environment": "dev"}), patch.object(controle, "abrir_controle", return_value=conexao):
            resultado = controle.processar_evento(evento, None)
        self.assertEqual(resultado, {"released": True, "status": "FAILED"})
        comandos = [chamada.args[0] for chamada in cursor.execute.call_args_list]
        self.assertIn("SELECT status", comandos[0])
        self.assertIn("Full interrompido antes do Glue", comandos[1])
        self.assertIn("block_incremental = FALSE", comandos[-1])
        conexao.commit.assert_called_once_with()

    def test_falha_no_resumo_s3_nao_reverte_finalizacao_incremental(self):
        conexao = MagicMock()
        conexao.cursor.return_value.__enter__.return_value.rowcount = 1
        configuracao = {"pipeline_id": "piloto", "environment": "dev", "storage": {"bucket": "ficticio"}}
        evento = {"action": "finish", "pipeline_id": "piloto", "environment": "dev",
                  "owner_execution_id": "ciclo", "succeeded": True, "results": [],
                  "run_started_at": "2026-01-01T12:00:00+00:00"}
        cliente = MagicMock()
        cliente.put_object.side_effect = RuntimeError("S3 indisponível")
        with patch.object(controle, "carregar_configuracao", return_value=configuracao), patch.object(controle, "abrir_controle", return_value=conexao), patch.object(controle.boto3, "client", return_value=cliente), patch.object(controle, "prefixo_execucao", return_value="teste/"), self.assertLogs(level="ERROR"):
            resultado = controle.processar_evento(evento, None)
        self.assertEqual(resultado["status"], "SUCCESS")
        conexao.commit.assert_called_once_with()
        conexao.close.assert_called_once_with()
        conexao.rollback.assert_not_called()

    def test_aquisicao_full_rejeita_lease_vencido(self):
        conexao = MagicMock()
        agora = datetime.now(timezone.utc).replace(tzinfo=None)
        conexao.cursor.return_value.__enter__.return_value.fetchone.return_value = ("pedido", agora, "pedido", agora - timedelta(minutes=1))
        evento = {"action": "acquire_full", "pipeline_id": "piloto", "environment": "dev", "full_request_id": "pedido"}
        with patch.object(controle, "carregar_configuracao", return_value={"environment": "dev"}), patch.object(controle, "abrir_controle", return_value=conexao):
            with self.assertRaisesRegex(RuntimeError, "Reserva full expirou"):
                controle.processar_evento(evento, None)
        conexao.rollback.assert_called_once_with()
        conexao.commit.assert_not_called()
        conexao.close.assert_called_once_with()

    def test_aquisicao_full_aguarda_incremental_ativo(self):
        conexao = MagicMock()
        agora = datetime.now(timezone.utc).replace(tzinfo=None)
        conexao.cursor.return_value.__enter__.return_value.fetchone.return_value = ("incremental", agora + timedelta(minutes=1), "pedido", agora + timedelta(hours=6))
        evento = {"action": "acquire_full", "pipeline_id": "piloto", "environment": "dev", "full_request_id": "pedido"}
        with patch.object(controle, "carregar_configuracao", return_value={"environment": "dev"}), patch.object(controle, "abrir_controle", return_value=conexao):
            resultado = controle.processar_evento(evento, None)
        self.assertFalse(resultado["ready"])
        conexao.rollback.assert_called_once_with()
        conexao.commit.assert_not_called()
        conexao.close.assert_called_once_with()

    def test_aquisicao_full_confirma_reserva_disponivel(self):
        conexao = MagicMock()
        cursor = conexao.cursor.return_value.__enter__.return_value
        agora = datetime.now(timezone.utc).replace(tzinfo=None)
        cursor.fetchone.return_value = ("pedido", agora - timedelta(minutes=1), "pedido", agora + timedelta(hours=6))
        evento = {"action": "acquire_full", "pipeline_id": "piloto", "environment": "dev", "full_request_id": "pedido"}
        with patch.object(controle, "carregar_configuracao", return_value={"environment": "dev"}), patch.object(controle, "abrir_controle", return_value=conexao):
            resultado = controle.processar_evento(evento, None)
        self.assertTrue(resultado["ready"])
        conexao.begin.assert_called_once_with()
        conexao.commit.assert_called_once_with()
        conexao.close.assert_called_once_with()

    def test_aquisicao_full_rejeita_reserva_de_outro_pedido(self):
        conexao = MagicMock()
        cursor = conexao.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = ("outro", datetime.now(), "outro", datetime.now())
        evento = {"action": "acquire_full", "pipeline_id": "piloto", "environment": "dev", "full_request_id": "pedido"}
        with patch.object(controle, "carregar_configuracao", return_value={"environment": "dev"}), patch.object(controle, "abrir_controle", return_value=conexao):
            with self.assertRaisesRegex(RuntimeError, "Reserva full inexistente"):
                controle.processar_evento(evento, None)
        conexao.rollback.assert_called_once_with()
        conexao.commit.assert_not_called()
        conexao.close.assert_called_once_with()

    def test_finalizacao_full_libera_reserva_e_preserva_status(self):
        conexao = MagicMock()
        cursor = conexao.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = ("SUCCESS",)
        cursor.rowcount = 1
        evento = {"action": "finish_full", "pipeline_id": "piloto", "environment": "dev", "full_request_id": "pedido"}
        with patch.object(controle, "carregar_configuracao", return_value={"environment": "dev"}), patch.object(controle, "abrir_controle", return_value=conexao):
            resultado = controle.processar_evento(evento, None)
        self.assertEqual(resultado, {"released": True, "status": "SUCCESS"})
        conexao.commit.assert_called_once_with()
        conexao.close.assert_called_once_with()
        conexao.rollback.assert_not_called()

    def test_finalizacao_full_nao_libera_reserva_de_outro_proprietario(self):
        conexao = MagicMock()
        cursor = conexao.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = ("SUCCESS",)
        cursor.rowcount = 0
        evento = {"action": "finish_full", "pipeline_id": "piloto", "environment": "dev", "full_request_id": "pedido"}
        with patch.object(controle, "carregar_configuracao", return_value={"environment": "dev"}), patch.object(controle, "abrir_controle", return_value=conexao):
            with self.assertRaisesRegex(RuntimeError, "Reserva full não foi liberada"):
                controle.processar_evento(evento, None)
        conexao.rollback.assert_called_once_with()
        conexao.commit.assert_not_called()
        conexao.close.assert_called_once_with()

    def test_interpretacao_incremental_requer_sucesso_sem_falhas(self):
        falha = {"table": "emails", "status": "FAILED"}
        eventos = [
            ({"succeeded": True, "results": [{"status": "SUCCESS"}]}, ([], True)),
            ({"succeeded": True, "results": [falha]}, ([falha], False)),
            ({"succeeded": False, "results": []}, ([], False)),
            ({"succeeded": 1, "results": []}, ([], False)),
        ]
        for evento, esperado in eventos:
            with self.subTest(evento=evento):
                self.assertEqual(controle.interpretar_resultados_incrementais(evento), esperado)

    def test_finalizacao_agendada_registra_horario_antes_da_auditoria(self):
        conexao = MagicMock()
        cursor = conexao.cursor.return_value.__enter__.return_value
        cursor.rowcount = 1
        configuracao = {"pipeline_id": "piloto", "environment": "dev"}
        evento = {"action": "finish", "pipeline_id": "piloto", "environment": "dev",
                  "owner_execution_id": "execucao", "succeeded": True, "results": [],
                  "scheduled_at": "2026-01-01T12:00:00Z"}
        with patch.object(controle, "carregar_configuracao", return_value=configuracao), patch.object(controle, "abrir_controle", return_value=conexao):
            resultado = controle.processar_evento(evento, None)
        self.assertEqual(resultado["status"], "SUCCESS")
        comandos = [chamada.args[0] for chamada in cursor.execute.call_args_list]
        self.assertEqual(len(comandos), 4)
        self.assertIn("last_scheduled_incremental_at", comandos[2])
        self.assertIn("tb_bifrost_auditoria_resultado", comandos[3])
        conexao.commit.assert_called_once_with()
        conexao.close.assert_called_once_with()

    def test_planejamento_fecha_conexao_quando_consulta_falha(self):
        conexao = MagicMock()
        cursor = conexao.cursor.return_value.__enter__.return_value
        cursor.execute.side_effect = RuntimeError("falha de leitura")
        configuracao = {"pipeline_id": "piloto", "environment": "dev"}
        with patch.object(controle, "carregar_configuracao", return_value=configuracao), patch.object(controle, "abrir_controle", return_value=conexao):
            with self.assertRaisesRegex(RuntimeError, "falha de leitura"):
                controle.processar_evento({}, None)
        conexao.close.assert_called_once_with()
        conexao.commit.assert_not_called()

    def test_falha_estrutural_sem_tabelas_envia_resumo_apos_commit(self):
        conexao = MagicMock()
        conexao.cursor.return_value.__enter__.return_value.rowcount = 1
        configuracao = {"pipeline_id": "piloto", "environment": "dev"}
        evento = {"action": "finish", "pipeline_id": "piloto", "environment": "dev",
                  "owner_execution_id": "ciclo", "succeeded": False, "results": [],
                  "failure": {"Error": "States.Timeout"}}
        with patch.object(controle, "carregar_configuracao", return_value=configuracao), patch.object(controle, "abrir_controle", return_value=conexao), patch.object(controle, "enviar_resumo_falhas_incrementais") as alerta:
            resultado = controle.processar_evento(evento, None)
        self.assertEqual(resultado["status"], "FAILED")
        conexao.commit.assert_called_once_with()
        conexao.close.assert_called_once_with()
        self.assertEqual(alerta.call_args.args[3][0]["error"]["Error"], "States.Timeout")
        comandos = [chamada.args[0] for chamada in conexao.cursor.return_value.__enter__.return_value.execute.call_args_list]
        self.assertFalse(any("SET last_incremental_at" in comando for comando in comandos))

    def test_finalizacao_bem_sucedida_registra_ciclo_antes_de_fechar(self):
        conexao = MagicMock()
        cursor = conexao.cursor.return_value.__enter__.return_value
        cursor.rowcount = 1
        configuracao = {"pipeline_id": "piloto", "environment": "dev"}
        evento = {"action": "finish", "pipeline_id": "piloto", "environment": "dev",
                  "owner_execution_id": "execucao", "succeeded": True, "results": []}
        with patch.object(controle, "carregar_configuracao", return_value=configuracao), patch.object(controle, "abrir_controle", return_value=conexao), patch.object(controle, "enviar_resumo_falhas_incrementais") as alerta:
            resultado = controle.processar_evento(evento, None)
        self.assertEqual(resultado, {"released": True, "status": "SUCCESS", "skipped_permissions": [], "waiting_full": []})
        comandos = [chamada.args[0] for chamada in cursor.execute.call_args_list]
        self.assertEqual(len(comandos), 3)
        self.assertIn("SET lease_until", comandos[0])
        self.assertIn("SET last_incremental_at", comandos[1])
        self.assertIn("tb_bifrost_auditoria_resultado SET status", comandos[2])
        self.assertEqual([chamada[0] for chamada in conexao.mock_calls if chamada[0] in {"commit", "close"}], ["commit", "close"])
        alerta.assert_not_called()

    def test_acao_desconhecida_usa_planejamento_e_fecha_conexao(self):
        conexao = MagicMock()
        cursor = conexao.cursor.return_value.__enter__.return_value
        cursor.fetchall.return_value = []
        configuracao = {"pipeline_id": "piloto", "environment": "dev"}
        with patch.object(controle, "carregar_configuracao", return_value=configuracao), patch.object(controle, "abrir_controle", return_value=conexao) as abrir:
            resultado = controle.processar_evento({"action": "desconhecida"}, None)
        self.assertEqual(resultado, {"pipelines": []})
        abrir.assert_called_once_with(configuracao, limitar_operacao=True)
        conexao.begin.assert_not_called()
        conexao.close.assert_called_once_with()
        self.assertIn("tb_bifrost_controle_pipeline", cursor.execute.call_args.args[0])

    def test_sns_desabilitado_nao_publica(self):
        with patch.dict(controle.os.environ, {"SNS_ARN": ""}), patch.object(controle.boto3, "client") as cliente:
            with self.assertLogs(level="INFO") as logs:
                controle.enviar_resumo_falhas_incrementais("piloto", "dev", "ciclo", [])
        cliente.assert_not_called()
        self.assertFalse(any("ERROR" in linha for linha in logs.output))

    def test_sns_ausente_nao_publica_nem_registra_erro(self):
        with patch.dict(controle.os.environ, {}, clear=True), patch.object(controle.boto3, "client") as cliente:
            with self.assertLogs(level="INFO") as logs:
                controle.enviar_resumo_falhas_incrementais("piloto", "dev", "ciclo", [])
        cliente.assert_not_called()
        self.assertFalse(any("ERROR" in linha for linha in logs.output))

    def test_lock_de_outro_ciclo_impede_finalizacao(self):
        conexao = MagicMock()
        cursor = conexao.cursor.return_value.__enter__.return_value
        cursor.rowcount = 0
        evento = {"action": "finish", "pipeline_id": "piloto", "environment": "dev",
                  "owner_execution_id": "outro", "succeeded": True, "results": []}
        configuracao = {"pipeline_id": "piloto", "environment": "dev", "storage": {"bucket": "teste"}}
        with patch.object(controle, "carregar_configuracao", return_value=configuracao), patch.object(controle, "abrir_controle", return_value=conexao), patch.object(controle, "enviar_resumo_falhas_incrementais") as alerta:
            with self.assertRaisesRegex(RuntimeError, "Lock incremental"):
                controle.processar_evento(evento, None)
        conexao.rollback.assert_called()
        alerta.assert_not_called()

    def test_falhas_mistas_mantem_ciclo_falho_e_enviam_um_resumo(self):
        conexao = MagicMock()
        cursor = conexao.cursor.return_value.__enter__.return_value
        cursor.rowcount = 1
        configuracao = {"pipeline_id": "piloto", "environment": "dev", "storage": {"bucket": "teste"}}
        evento = {
            "action": "finish", "pipeline_id": "piloto", "environment": "dev",
            "owner_execution_id": "ciclo", "succeeded": True,
            "results": [
                {"table": "boa", "status": "SUCCESS"},
                {"table": "emails", "status": "FAILED", "stage": "EXTRACT", "execution_id": "um", "error": {"Error": "Sandbox.Timedout"}},
                {"table": "outros", "status": "FAILED", "stage": "LOAD", "execution_id": "dois", "error": {"Error": "Runtime.OutOfMemory"}},
            ],
        }
        with patch.object(controle, "carregar_configuracao", return_value=configuracao), patch.object(controle, "abrir_controle", return_value=conexao), patch.object(controle, "enviar_resumo_falhas_incrementais") as alerta:
            resultado = controle.processar_evento(evento, None)
        self.assertEqual(resultado["status"], "FAILED")
        alerta.assert_called_once()
        self.assertEqual(len(alerta.call_args.args[3]), 2)
        comandos = [chamada.args[0] for chamada in cursor.execute.call_args_list]
        self.assertFalse(any("SET last_incremental_at" in comando for comando in comandos))
        self.assertEqual(sum("error_message = %s" in comando for comando in comandos), 4)

    def test_resumo_sns_e_unico_e_identifica_tabelas(self):
        sns = MagicMock()
        falhas = [{"table": "emails", "stage": "EXTRACT", "execution_id": "um", "error": {"Error": "Sandbox.Timedout"}}, {"table": "outros", "stage": "LOAD", "execution_id": "dois", "error": {"Error": "Runtime.OutOfMemory"}}]
        with patch.dict(controle.os.environ, {"SNS_ARN": "arn:aws:sns:us-east-1:123:avisos"}), patch.object(controle.boto3, "client", return_value=sns):
            controle.enviar_resumo_falhas_incrementais("piloto", "prod", "ciclo", falhas)
        sns.publish.assert_called_once()
        mensagem = sns.publish.call_args.kwargs["Message"]
        self.assertIn("emails", mensagem)
        self.assertIn("Sandbox.Timedout", mensagem)
        self.assertIn("Runtime.OutOfMemory", mensagem)

    def test_falha_no_sns_e_registrada_sem_ocultar_erro_do_ciclo(self):
        sns = MagicMock()
        sns.publish.side_effect = RuntimeError("SNS indisponível")
        falhas = [{"table": "emails", "stage": "EXTRACT", "execution_id": "um", "error": {"Error": "Sandbox.Timedout"}}]
        with patch.dict(controle.os.environ, {"SNS_ARN": "arn:aws:sns:us-east-1:123:avisos"}), patch.object(controle.boto3, "client", return_value=sns), self.assertLogs(level="ERROR") as logs:
            controle.enviar_resumo_falhas_incrementais("piloto", "prod", "ciclo", falhas)
        self.assertIn("Falha ao publicar resumo", " ".join(logs.output))


if __name__ == "__main__":
    unittest.main()
