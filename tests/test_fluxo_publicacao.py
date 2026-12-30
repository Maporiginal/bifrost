"""Exercita o orquestrador com serviços isolados, sem credenciais ou rede."""

import unittest
from contextlib import ExitStack
from unittest.mock import MagicMock, patch

from bifrost.motor.gerenciamento_implantacao_aws import publicar


class FluxoPublicacao(unittest.TestCase):
    def simular(self, full=True, anterior=True, manual=False, falha=None):
        ambiente = "prod"
        if manual:
            ambiente = "dev"
        cadastro = dict(
            environment=ambiente,
            execution_mode="INCREMENTAL",
            source=dict(type="mysql", schema="origem"),
            control=dict(mysql_database="controle"),
            destination=dict(project="teste", raw_dataset="raw", temp_dataset="temp", location="US"),
            orchestration=dict(state_machine_arn="fluxo"),
        )
        sessao = MagicMock()
        cliente = sessao.client.return_value
        cliente.start_execution.return_value = {"executionArn": "execucao"}
        cliente.describe_execution.return_value = {"status": "SUCCEEDED"}
        if falha == "incremental":
            cliente.describe_execution.return_value = {"status": "FAILED"}
        estado = "SUCCEEDED"
        if falha == "full":
            estado = "TIMED_OUT"
        release = None
        ultima_carga = None
        if anterior:
            release = {"release_id": "anterior"}
            ultima_carga = "ontem"
        conexoes = []

        def conectar(**opcoes):
            conexao = MagicMock()
            cursor = conexao.cursor.return_value.__enter__.return_value
            cursor.fetchone.return_value = (ultima_carga,)
            conexoes.append(conexao)
            return conexao

        def descobrir(conexao, *args):
            conexao.close()
            if falha == "descoberta":
                raise RuntimeError("falha simulada")
            return [{"name": "pedidos", "incremental_status": "ELIGIBLE"}]

        with ExitStack() as contexto:

            def substituir(objeto, nome):
                return contexto.enter_context(patch.object(objeto, nome))

            substituir(publicar.pymysql, "connect").side_effect = conectar
            substituir(publicar.bigquery, "Client")
            nomes = """
                preparar_configuracao_publicacao conectar_aws_publicacao validar_schema_controle
                validar_cadastro_anterior descobrir_e_auditar garantir_arn_stepfunctions validar_glue_compartilhado
                criar_credencial_bigquery verificar_datasets_bigquery normalizar_tipos_mysql consultar_estado_publicacao
                criar_arquivo_runtime criar_ambiente_terraform diretorio_terraform executar_comando consultar_comando
                validar_conflitos versao_atual registrar_cadastro iniciar_tentativa atualizar_tentativa MonitorTentativa
                validar_stack_regional_existente garantir_datasets_bigquery garantir_retencao_dados registrar_pipeline_pendente
                conferir_propriedade estado_agenda_atual sincronizar_agenda_regional sincronizar_papeis_compartilhados
                preparar_stack_regional publicar_imagens_runtime aplicar_stack_regional verificar_agenda_publicada
                publicar_configuracao_s3 executar_e_aguardar_full consultar_auditoria_full validar_raws_do_full
                validar_execucao_incremental retrato_controle guardar_versao concluir_tentativa recuperar_tentativa_confirmada
                diagnosticar_full registrar_falha_execucao registrar_resultado
            """.split()
            servicos = MagicMock()
            for nome in nomes:
                servicos.attach_mock(substituir(publicar, nome), nome)
            # A ordem diferente garante que o publicador usa o nome de cada campo.
            servicos.preparar_configuracao_publicacao.return_value = {
                "timeout_full": 120,
                "selecao_full": None,
                "caminho_glue": MagicMock(),
                "infraestrutura": {},
                "bucket_dados": "bucket",
                "regiao_aws": "us-east-1",
                "pipeline_id": "teste",
            }
            servicos.conectar_aws_publicacao.return_value = {
                "segredo_controle": dict(host="local", user="teste", password="teste"),
                "segredo_bigquery": {},
                "segredo_origem": {},
                "conta": "conta",
                "sessao": sessao,
            }
            servicos.validar_cadastro_anterior.return_value = (release, False, False)
            servicos.descobrir_e_auditar.side_effect = descobrir
            servicos.consultar_estado_publicacao.return_value = (
                cliente,
                "us-east-1",
                "estado",
                anterior,
                "marcador",
                {"required": False},
            )
            servicos.criar_ambiente_terraform.return_value = {}
            servicos.versao_atual.return_value = release
            servicos.iniciar_tentativa.return_value = {"status": "RUNNING"}
            servicos.consultar_comando.side_effect = ["", "fluxo"]
            if not anterior:
                servicos.consultar_comando.side_effect = ["fluxo"]
            servicos.preparar_stack_regional.return_value = ({}, [], "regional")
            servicos.publicar_imagens_runtime.side_effect = lambda cliente, urls, *args, **kwargs: {
                urls[0]: "digest"
            }
            servicos.estado_agenda_atual.return_value = "ENABLED"
            servicos.executar_e_aguardar_full.return_value = (cliente, {"executionArn": "full"}, estado, 0)
            servicos.consultar_auditoria_full.return_value = ((1, "SUCCESS"), [], [], {})
            servicos.diagnosticar_full.return_value = None
            servicos.validar_execucao_incremental.return_value = []
            servicos.guardar_versao.return_value = {"release_id": "nova"}
            if falha == "apply":
                servicos.executar_comando.side_effect = [None, None, RuntimeError("falha simulada")]
            elif falha == "agenda":
                servicos.verificar_agenda_publicada.side_effect = ["agenda", RuntimeError("falha simulada")]
            elif falha and falha not in ("full", "incremental", "descoberta"):
                getattr(servicos, falha).side_effect = RuntimeError("falha simulada")
            if falha:
                with self.assertRaisesRegex(Exception, "falha simulada|TIMED_OUT|terminou em FAILED"):
                    publicar.publicar_pipeline(cadastro, full, [], validacao_manual=manual)
            else:
                publicar.publicar_pipeline(cadastro, full, [], validacao_manual=manual)
            for conexao in conexoes:
                conexao.close.assert_called_once()
            if servicos.MonitorTentativa.called:
                servicos.MonitorTentativa.return_value.encerrar.assert_called()
            return servicos, conexoes

    def test_ordem_e_cache(self):
        for full, anterior, manual in [
            (True, False, False),
            (True, True, False),
            (False, True, False),
            (True, False, True),
        ]:
            with self.subTest(full=full, anterior=anterior, manual=manual):
                servicos, conexoes = self.simular(full, anterior, manual)
                ordem = []
                for chamada in servicos.mock_calls:
                    nome = chamada[0]
                    if nome == "executar_comando":
                        ordem.append(chamada.args[0][2])
                    elif nome in (
                        "sincronizar_papeis_compartilhados",
                        "publicar_imagens_runtime",
                        "aplicar_stack_regional",
                        "publicar_configuracao_s3",
                        "validar_execucao_incremental",
                        "guardar_versao",
                        "concluir_tentativa",
                    ):
                        ordem.append(nome)
                self.assertEqual(
                    ordem,
                    [
                        "init",
                        "sincronizar_papeis_compartilhados",
                        "apply",
                        "publicar_imagens_runtime",
                        "publicar_imagens_runtime",
                        "aplicar_stack_regional",
                        "sincronizar_papeis_compartilhados",
                        "publicar_configuracao_s3",
                        "apply",
                        "validar_execucao_incremental",
                        "guardar_versao",
                        "concluir_tentativa",
                    ],
                )
                comandos = servicos.executar_comando.call_args_list
                self.assertIn("-target=aws_ecr_repository_policy.lambda_runtime", comandos[1].args[0])
                self.assertFalse(any(arg.startswith("-target") for arg in comandos[2].args[0]))
                primeiro, segundo = servicos.sincronizar_papeis_compartilhados.call_args_list
                self.assertIs(primeiro.kwargs["cache_publicacao"], segundo.kwargs["cache_publicacao"])
                self.assertEqual(servicos.executar_e_aguardar_full.called, full)
                cursor = conexoes[-2].cursor.return_value.__enter__.return_value
                esperado = "ENABLED"
                if manual:
                    esperado = "DISABLED"
                    servicos.sincronizar_agenda_regional.assert_not_called()
                self.assertEqual(cursor.execute.call_args.args[1][0], esperado)
                servicos.recuperar_tentativa_confirmada.assert_not_called()

    def test_sem_full_anterior_nao_habilita(self):
        servicos, _ = self.simular(False, False)
        self.assertEqual(servicos.guardar_versao.call_args.kwargs["pipeline_status"], "PENDING")
        servicos.validar_execucao_incremental.assert_not_called()

    def test_recuperacao_por_etapa(self):
        antes = [
            "preparar_configuracao_publicacao",
            "conectar_aws_publicacao",
            "validar_schema_controle",
            "descoberta",
            "verificar_datasets_bigquery",
            "criar_arquivo_runtime",
            "iniciar_tentativa",
        ]
        depois = [
            "registrar_pipeline_pendente",
            "sincronizar_papeis_compartilhados",
            "publicar_imagens_runtime",
            "aplicar_stack_regional",
            "publicar_configuracao_s3",
            "apply",
            "agenda",
            "full",
            "validar_raws_do_full",
            "incremental",
            "validar_execucao_incremental",
            "guardar_versao",
        ]
        for falha in antes + depois:
            with self.subTest(falha=falha):
                servicos, _ = self.simular(falha=falha)
                self.assertEqual(servicos.recuperar_tentativa_confirmada.call_count, int(falha in depois))
                servicos.concluir_tentativa.assert_not_called()
