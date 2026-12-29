import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, call, patch

from bifrost.motor.executores.glue import full


class TestFullReserva(unittest.TestCase):
    def test_origem_vazia_cria_raw_com_array_e_tipos_definitivos(self):
        cliente = MagicMock()
        cliente.get_table.side_effect = full.NotFound("RAW ausente")
        tabela = {"name": "pedidos", "incremental_status": "INELIGIBLE"}
        colunas = [
            {"name": "tags", "type": "ARRAY", "udt_name": "_text"},
            {"name": "dados", "type": "jsonb"},
            {"name": "valor", "type": "decimal", "numeric_scale": 9},
            {"name": "taxa", "type": "numeric", "numeric_scale": 10},
        ]
        resultado = full.tratar_origem_vazia(
            MagicMock(), {}, tabela, "projeto.raw.pedidos", colunas,
            cliente, datetime.now(timezone.utc), "pedido",
        )
        self.assertEqual(resultado["raw_action"], "CREATED_EMPTY")
        cliente.create_table.assert_called_once()
        esquema = cliente.create_table.call_args.args[0].to_api_repr()["schema"]["fields"]
        campos = []
        for campo in esquema:
            campos.append((campo["name"], campo["type"], campo["mode"]))
        self.assertEqual(campos, [
            ("tags", "STRING", "REPEATED"),
            ("dados", "JSON", "NULLABLE"),
            ("valor", "NUMERIC", "NULLABLE"),
            ("taxa", "BIGNUMERIC", "NULLABLE"),
        ])

    def test_origem_vazia_preserva_raw_e_watermark_existentes(self):
        conexao = MagicMock()
        conexao.cursor.return_value.__enter__.return_value.fetchone.return_value = (datetime(2026, 1, 1),)
        cliente = MagicMock()
        cliente.get_table.return_value.num_rows = 12
        configuracao = {"pipeline_id": "piloto", "environment": "dev", "source": {"schema": "origem"}}
        tabela = {"name": "pedidos", "incremental_status": "ELIGIBLE"}
        with patch.object(full, "publicar_watermark") as watermark, patch.object(full, "confirmar_full") as confirmar:
            resultado = full.tratar_origem_vazia(
                conexao, configuracao, tabela, "projeto.raw.pedidos", [{"name": "id"}],
                cliente, datetime.now(timezone.utc), "pedido",
            )
        self.assertEqual(resultado, {"table": "pedidos", "raw_action": "PRESERVED", "raw_rows": 12, "watermark_action": "PRESERVED"})
        cliente.create_table.assert_not_called()
        cliente.delete_table.assert_not_called()
        watermark.assert_not_called()
        confirmar.assert_not_called()

    def test_confirmacao_full_so_ocorre_depois_do_watermark(self):
        conexao = MagicMock()
        configuracao = {"pipeline_id": "piloto"}
        tabela = {"name": "pedidos"}
        inicio = datetime(2026, 1, 1, tzinfo=timezone.utc)
        trilha = MagicMock()
        with patch.object(full, "publicar_watermark") as watermark, patch.object(full, "confirmar_full") as confirmar:
            trilha.attach_mock(watermark, "watermark")
            trilha.attach_mock(confirmar, "confirmar")
            full.confirmar_watermark_full(conexao, configuracao, tabela, inicio, "pedido")
        self.assertEqual([chamada[0] for chamada in trilha.mock_calls], ["watermark", "confirmar"])
        watermark.assert_called_once_with(conexao, configuracao, "pedidos", inicio, "pedido", confirmar=False)
        confirmar.assert_called_once_with(conexao, configuracao, tabela, "pedido")

    def test_falha_no_watermark_impede_confirmacao_full(self):
        with patch.object(full, "publicar_watermark", side_effect=RuntimeError("falha")), patch.object(full, "confirmar_full") as confirmar:
            with self.assertRaisesRegex(RuntimeError, "falha"):
                full.confirmar_watermark_full(MagicMock(), {}, {"name": "pedidos"}, datetime.now(timezone.utc), "pedido")
        confirmar.assert_not_called()

    def test_falha_na_limpeza_nao_interrompe_fluxo_nem_exclui_backup(self):
        cliente = MagicMock()
        cliente.delete_table.side_effect = RuntimeError("BigQuery indisponível")
        with self.assertLogs(level="ERROR"):
            full.limpar_temporarios_full(cliente, "staging", "backup", False, "pedidos")
        cliente.delete_table.assert_called_once_with("staging", not_found_ok=True)

    def test_limpeza_preserva_backup_quando_restauracao_falha(self):
        cliente = MagicMock()
        full.limpar_temporarios_full(cliente, "staging", "backup", True, "pedidos")
        cliente.delete_table.assert_called_once_with("staging", not_found_ok=True)

    def test_publicacao_raw_confere_contagem_apos_finalizar_consulta(self):
        cliente = MagicMock()
        trilha = MagicMock()
        trilha.attach_mock(cliente.query.return_value.result, "publicar")
        with patch.object(full, "sql_full", return_value="sql"), \
             patch.object(full, "contar_bigquery", return_value=2) as contar:
            trilha.attach_mock(contar, "contar")
            with self.assertRaisesRegex(RuntimeError, "manifesto=3, RAW=2"):
                full.publicar_raw_full(cliente, "raw", "staging", [], {}, 3, "pedidos")
        self.assertEqual([chamada[0] for chamada in trilha.mock_calls], ["publicar", "contar"])
        cliente.query.assert_called_once_with("sql")

    def test_falha_de_carga_restaura_raw_e_permite_proxima_tabela(self):
        conexao = MagicMock()
        cliente = MagicMock()
        cliente.query.return_value.result.side_effect = [RuntimeError("falha de carga"), None]
        tarefa_pedidos = MagicMock()
        tarefa_clientes = MagicMock()
        tarefa_pedidos.result.return_value = (1, [{"name": "id"}])
        tarefa_clientes.result.return_value = (1, [{"name": "id"}])
        tabelas = [{"name": "pedidos", "incremental_status": "ELIGIBLE"},
                   {"name": "clientes", "incremental_status": "ELIGIBLE"}]
        configuracao = {"pipeline_id": "piloto", "environment": "dev", "tables": tabelas,
                        "destination": {"raw_dataset": "raw", "temp_dataset": "staging"}}
        nomes = ["raw.pedidos", "staging.pedidos", "backup.pedidos",
                 "raw.clientes", "staging.clientes", "backup.clientes"]
        with patch.object(full, "abrir_controle", return_value=conexao), \
             patch.object(full, "validar_reserva_full"), \
             patch.object(full, "iniciar_execucao", return_value=1), \
             patch.object(full, "carregar_politicas_vazio", return_value={}), \
             patch.object(full, "abrir_bigquery", return_value=cliente), \
             patch.object(full.boto3, "client"), \
             patch.object(full, "atualizar_catalogo_full"), \
             patch.object(full, "preparar_tabelas_full", return_value=1), \
             patch.object(full, "ThreadPoolExecutor"), \
             patch.object(full, "agendar_tabelas_full", return_value=[tarefa_pedidos, tarefa_clientes]), \
             patch.object(full, "nome_tabela_bigquery", side_effect=nomes), \
             patch.object(full, "tipo_raw", return_value="INT64"), \
             patch.object(full, "sql_full", return_value="SELECT 1"), \
             patch.object(full, "contar_bigquery", return_value=1), \
             patch.object(full, "publicar_watermark") as watermark, \
             patch.object(full, "confirmar_full"), \
             patch.object(full, "registrar_tabela_execucao"), \
             patch.object(full, "finalizar_execucao"), \
             patch.object(full, "enviar_resumo_full"), \
             patch.object(full, "gravar_resumo_full"):
            resultado = full.executar_full(configuracao, "pedido")
        self.assertEqual(resultado["status"], "PARTIAL_SUCCESS")
        self.assertEqual(resultado["tables_published"], ["clientes"])
        self.assertEqual(resultado["tables_failed"][0]["table"], "pedidos")
        self.assertEqual(watermark.call_count, 1)
        self.assertEqual(watermark.call_args.args[2], "clientes")
        self.assertEqual(cliente.copy_table.call_args_list[1].args, ("backup.pedidos", "raw.pedidos"))
        conexao.rollback.assert_called_once_with()

    def test_falha_ao_restaurar_raw_preserva_backup_e_nao_publica_watermark(self):
        conexao = MagicMock()
        cliente = MagicMock()
        cliente.query.return_value.result.side_effect = RuntimeError("falha de carga")
        cliente.copy_table.return_value.result.side_effect = [None, RuntimeError("falha de restauracao")]
        tarefa = MagicMock()
        tarefa.result.return_value = (1, [{"name": "id"}])
        tabela = {"name": "pedidos", "incremental_status": "ELIGIBLE"}
        configuracao = {"pipeline_id": "piloto", "environment": "dev", "tables": [tabela],
                        "destination": {"raw_dataset": "raw", "temp_dataset": "staging"}}
        nomes = ["projeto.raw.pedidos", "projeto.staging.carga", "projeto.staging.backup"]
        with patch.object(full, "abrir_controle", return_value=conexao), \
             patch.object(full, "validar_reserva_full"), \
             patch.object(full, "iniciar_execucao", return_value=1), \
             patch.object(full, "carregar_politicas_vazio", return_value={}), \
             patch.object(full, "abrir_bigquery", return_value=cliente), \
             patch.object(full.boto3, "client"), \
             patch.object(full, "atualizar_catalogo_full"), \
             patch.object(full, "preparar_tabelas_full", return_value=1), \
             patch.object(full, "ThreadPoolExecutor"), \
             patch.object(full, "agendar_tabelas_full", return_value=[tarefa]), \
             patch.object(full, "nome_tabela_bigquery", side_effect=nomes), \
             patch.object(full, "tipo_raw", return_value="INT64"), \
             patch.object(full, "sql_full", return_value="SELECT 1"), \
             patch.object(full, "publicar_watermark") as watermark, \
             patch.object(full, "finalizar_execucao"), \
             patch.object(full, "enviar_resumo_full"):
            with self.assertRaisesRegex(full.FullFalhou, "revisão manual necessária"):
                full.executar_full(configuracao, "pedido")
        watermark.assert_not_called()
        cliente.delete_table.assert_called_once_with("projeto.staging.carga", not_found_ok=True)
        self.assertEqual(cliente.copy_table.call_count, 2)
        conexao.close.assert_called_once_with()

    def test_restauracao_recupera_raw_anterior_do_backup(self):
        cliente = MagicMock()
        full.restaurar_raw(cliente, "projeto.raw.tabela", "projeto.staging.backup", True)
        argumentos = cliente.copy_table.call_args
        self.assertEqual(argumentos.args, ("projeto.staging.backup", "projeto.raw.tabela"))
        self.assertEqual(argumentos.kwargs["job_config"].write_disposition, "WRITE_TRUNCATE")
        cliente.copy_table.return_value.result.assert_called_once_with()
        cliente.delete_table.assert_not_called()

    def test_restauracao_remove_raw_criada_pela_tentativa(self):
        cliente = MagicMock()
        full.restaurar_raw(cliente, "projeto.raw.tabela", "projeto.staging.backup", False)
        cliente.delete_table.assert_called_once_with("projeto.raw.tabela", not_found_ok=True)
        cliente.copy_table.assert_not_called()

    def test_falha_na_descoberta_do_catalogo_nao_faz_commit(self):
        conexao = MagicMock()
        fonte = MagicMock()
        fonte.descobrir_tabelas.side_effect = RuntimeError("origem indisponível")
        configuracao = {"source": {"secret_name": "origem", "secret_region": "regiao"}, "tables": ["anterior"]}
        with patch.object(full, "ler_secret", return_value={"host": "ficticio"}), patch.object(full, "FonteDados", return_value=fonte):
            with self.assertRaisesRegex(RuntimeError, "origem indisponível"):
                full.atualizar_catalogo_full(conexao, configuracao)
        self.assertEqual(configuracao["tables"], ["anterior"])
        conexao.commit.assert_not_called()

    def test_falha_no_registro_individual_interrompe_resumo_geral(self):
        cliente = MagicMock()
        inicio = datetime(2026, 1, 1, tzinfo=timezone.utc)
        configuracao = {"tables": [{"name": "pedidos"}], "storage": {"bucket": "ficticio"}}
        resultados = {"pedidos": {"status": "SUCCESS", "rows_extracted": 1, "rows_published": 1, "watermark": None, "error": None}}
        with patch.object(full, "prefixo_execucao", return_value="teste/"), patch.object(full, "gravar_resultado_execucao", side_effect=RuntimeError("falha")), self.assertLogs(level="ERROR"):
            full.gravar_resumo_full(configuracao, cliente, inicio, "pedido", resultados, {"status": "SUCCESS"})
        cliente.put_object.assert_not_called()

    def test_resumo_full_registra_tabelas_e_nao_propaga_falha_s3(self):
        cliente = MagicMock()
        cliente.put_object.side_effect = RuntimeError("S3 indisponível")
        inicio = datetime(2026, 1, 1, tzinfo=timezone.utc)
        configuracao = {"tables": [{"name": "pedidos"}], "storage": {"bucket": "ficticio"}}
        resultados = {"pedidos": {"status": "SUCCESS", "rows_extracted": 1, "rows_published": 1, "watermark": None, "error": None}}
        with patch.object(full, "prefixo_execucao", return_value="teste/"), patch.object(full, "gravar_resultado_execucao") as gravar, self.assertLogs(level="ERROR"):
            full.gravar_resumo_full(configuracao, cliente, inicio, "pedido", resultados, {"status": "SUCCESS"})
        gravar.assert_called_once()
        cliente.put_object.assert_called_once()

    def test_atualizacao_catalogo_full_descobre_e_confirma(self):
        conexao = MagicMock()
        fonte = MagicMock()
        fonte.descobrir_tabelas.return_value = ["descoberta"]
        fonte.complementar_tabelas_ocultas.return_value = ["complementada"]
        configuracao = {"source": {"secret_name": "origem", "secret_region": "regiao"}, "tables": ["anterior"]}
        with patch.object(full, "ler_secret", return_value={"host": "ficticio"}), patch.object(full, "FonteDados", return_value=fonte), patch.object(full, "preparar_catalogo", return_value=(["atualizada"], [])) as preparar:
            full.atualizar_catalogo_full(conexao, configuracao)
        preparar.assert_called_once_with(conexao, configuracao, ["complementada"])
        self.assertEqual(configuracao["tables"], ["atualizada"])
        conexao.commit.assert_called_once_with()

    def test_atualizacao_catalogo_sem_secret_nao_faz_commit(self):
        conexao = MagicMock()
        configuracao = {"source": {}, "tables": []}
        with patch.object(full, "FonteDados") as fonte:
            full.atualizar_catalogo_full(conexao, configuracao)
        fonte.assert_not_called()
        conexao.commit.assert_not_called()

    def test_registro_ultimo_full_atualiza_data_e_faz_commit(self):
        conexao = MagicMock()
        cursor = conexao.cursor.return_value.__enter__.return_value
        inicio = datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
        configuracao = {"pipeline_id": "piloto", "environment": "dev"}
        full.registrar_ultimo_full(conexao, configuracao, inicio)
        self.assertIn("SET last_full_at = %s", cursor.execute.call_args.args[0])
        self.assertEqual(cursor.execute.call_args.args[1], (inicio.replace(tzinfo=None), "piloto", "dev"))
        conexao.commit.assert_called_once_with()

    def test_reserva_sem_bloqueio_incremental_nao_inicia_full(self):
        conexao = MagicMock()
        prazo_futuro = datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(minutes=10)
        conexao.cursor.return_value.__enter__.return_value.fetchone.return_value = ("FULL", "pedido", 0, "pedido", prazo_futuro)
        configuracao = {"pipeline_id": "piloto", "environment": "dev"}
        with patch.object(full, "abrir_controle", return_value=conexao), patch.object(full, "iniciar_execucao") as iniciar, patch.object(full, "enviar_resumo_full"):
            with self.assertRaisesRegex(full.FullFalhou, "Reserva full inválida"):
                full.executar_full(configuracao, "pedido")
        conexao.rollback.assert_called_once_with()
        conexao.close.assert_called_once_with()
        iniciar.assert_not_called()

    def test_status_full_preserva_resultados_possiveis(self):
        self.assertEqual(full.calcular_status_full(["ok"], [], []), "SUCCESS")
        self.assertEqual(full.calcular_status_full([], ["vazia"], []), "SUCCESS")
        self.assertEqual(full.calcular_status_full(["ok"], [], ["falha"]), "PARTIAL_SUCCESS")
        self.assertEqual(full.calcular_status_full([], [], ["falha"]), "FAILED")
        self.assertEqual(full.calcular_status_full([], [], []), "FAILED")

    def test_agendamento_preserva_ordem_e_tabelas_sem_leitura(self):
        executor = MagicMock()
        executor.submit.side_effect = ["tarefa-pedidos", "tarefa-clientes"]
        configuracao = {"destination": {"project": "projeto", "temp_dataset": "staging"},
                        "tables": [{"name": "pedidos"}, {"name": "negada", "readable": False},
                                   {"name": "clientes"}]}
        inicio = datetime(2026, 1, 1, tzinfo=timezone.utc)
        tarefas = full.agendar_tabelas_full(executor, configuracao, "pedido-123", "bq", "s3", inicio)
        self.assertEqual(tarefas, ["tarefa-pedidos", None, "tarefa-clientes"])
        self.assertEqual([chamada.args[2]["name"] for chamada in executor.submit.call_args_list], ["pedidos", "clientes"])
        self.assertEqual(executor.submit.call_args_list[0].args[4], "projeto.staging._bifrost_full_pedidos_pedido123")

    def test_preparacao_full_aplica_selecao_antes_de_validar_paralelismo(self):
        pedidos = {"name": "pedidos", "full_enabled": 1}
        configuracao = {
            "tables": [
                pedidos,
                {"name": "clientes", "full_enabled": 0},
                {"name": "itens", "full_enabled": None},
                {"name": "entregas"},
            ],
            "full": {"table_selection": ["clientes"], "max_parallel_tables": 9},
        }
        with self.assertRaisesRegex(ValueError, "max_parallel_tables deve estar entre 1 e 8"):
            full.preparar_tabelas_full(configuracao)
        self.assertEqual(configuracao["tables"], [pedidos])

    def test_preparacao_full_usa_paralelismo_padrao(self):
        pedidos = {"name": "pedidos", "full_enabled": 1}
        configuracao = {"tables": [pedidos]}
        self.assertEqual(full.preparar_tabelas_full(configuracao), 8)
        self.assertEqual(configuracao["tables"], [pedidos])

    def test_preparacao_full_bloqueia_catalogo_sem_tabelas_habilitadas(self):
        configuracao = {"tables": [{"name": "pedidos", "full_enabled": 0}]}
        with self.assertRaisesRegex(ValueError, "Nenhuma tabela habilitada para full"):
            full.preparar_tabelas_full(configuracao)

    def test_falha_de_reserva_mantem_ordem_de_rollback_alerta_e_fechamento(self):
        conexao = MagicMock()
        conexao.cursor.return_value.__enter__.return_value.fetchone.return_value = None
        trilha = MagicMock()
        trilha.attach_mock(conexao.rollback, "rollback")
        trilha.attach_mock(conexao.close, "fechar")
        configuracao = {"pipeline_id": "piloto", "environment": "dev"}
        with patch.object(full, "abrir_controle", return_value=conexao), patch.object(full, "enviar_resumo_full") as alerta:
            trilha.attach_mock(alerta, "alerta")
            with self.assertRaises(full.FullFalhou) as erro:
                full.executar_full(configuracao, "pedido")
        self.assertIn("sem lock reservado", str(erro.exception))
        self.assertEqual([chamada[0] for chamada in trilha.mock_calls], ["rollback", "fechar"])
        self.assertEqual(trilha.mock_calls[0], call.rollback())
        self.assertEqual(trilha.mock_calls[-1], call.fechar())

    def test_lock_invalido_fecha_conexao_sem_iniciar_execucao(self):
        conexao = MagicMock()
        conexao.cursor.return_value.__enter__.return_value.fetchone.return_value = None
        configuracao = {"pipeline_id": "piloto", "environment": "dev"}
        with patch.object(full, "abrir_controle", return_value=conexao), patch.object(full, "iniciar_execucao") as iniciar, patch.object(full, "enviar_resumo_full") as alerta:
            with self.assertRaisesRegex(full.FullFalhou, "sem lock reservado"):
                full.executar_full(configuracao, "pedido")
        conexao.rollback.assert_called_once_with()
        conexao.close.assert_called_once_with()
        iniciar.assert_not_called()
        alerta.assert_not_called()

    def test_lease_expirado_nao_inicia_execucao(self):
        conexao = MagicMock()
        prazo_expirado = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(minutes=1)
        conexao.cursor.return_value.__enter__.return_value.fetchone.return_value = ("FULL", "pedido", 1, "pedido", prazo_expirado)
        configuracao = {"pipeline_id": "piloto", "environment": "dev"}
        with patch.object(full, "abrir_controle", return_value=conexao), patch.object(full, "iniciar_execucao") as iniciar, patch.object(full, "enviar_resumo_full"):
            with self.assertRaisesRegex(full.FullFalhou, "Lease da reserva full expirou"):
                full.executar_full(configuracao, "pedido")
        conexao.rollback.assert_called_once_with()
        conexao.close.assert_called_once_with()
        iniciar.assert_not_called()
