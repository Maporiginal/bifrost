import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import customtkinter as ctk

from bifrost.ui.interface import InterfaceCadastro


class InterfaceFullTest(unittest.TestCase):
    def test_infraestrutura_reflete_ambiente(self):
        valores = {
            "AWS_REGION": "us-east-1",
            "AWS_VPC_ID_US_EAST_1": "vpc-exemplo",
            "AWS_SUBNET_ID_US_EAST_1": "subnet-exemplo",
            "AWS_SECURITY_GROUP_ID_US_EAST_1": "sg-exemplo",
            "GLUE_ARTIFACTS_BUCKET_US_EAST_1": "artefatos-exemplo",
            "GLUE_NETWORK_CONNECTION_US_EAST_1": "rede-exemplo",
            "GLUE_BIGQUERY_CONNECTION_US_EAST_1": "bq-exemplo",
            "BQ_SECRET_REGION_US_EAST_1": "us-east-1",
            "DATA_BUCKET_US_EAST_1": "dados-exemplo-us",
        }
        try:
            janela = ctk.CTk()
        except Exception as erro:
            self.skipTest(f"Ambiente gráfico indisponível: {type(erro).__name__}")
        janela.withdraw()
        try:
            with patch.dict("os.environ", valores), patch(
                "bifrost.ui.cadastro.aba.bucket_da_regiao", return_value="dados-exemplo-us",
            ), patch(
                "bifrost.ui.cadastro.subabas.origem.bucket_da_regiao", return_value="dados-exemplo-us",
            ), patch(
                "bifrost.ui.cadastro.aba.servicos_cadastro.listar_perfis_aws",
                return_value=["perfil-lab"],
            ):
                interface = InterfaceCadastro(janela)
                self.assertEqual(interface.perfil_aws.get(), "Padrão do computador")
                self.assertEqual(interface.modo_publicacao.get(), "Local")
                interface.modo_publicacao.set("AWS — Remoto")
                self.assertEqual(interface.modo_publicacao.get(), "AWS — Remoto")
                self.assertIn("perfil-lab", interface.perfil_aws.cget("values"))
                textos = [widget.cget("text") for widget in interface.formulario.winfo_children() if isinstance(widget, ctk.CTkLabel)]
                for rotulo, valor in (("VPC", "vpc-exemplo"), ("Subnet", "subnet-exemplo"), ("Security group", "sg-exemplo"), ("Bucket de dados e releases", "dados-exemplo-us"), ("Bucket de artefatos Glue", "artefatos-exemplo")):
                    self.assertIn(f"{rotulo}: {valor}", textos)
        finally:
            for tarefa in janela.tk.splitlist(janela.tk.call("after", "info")):
                janela.tk.call("after", "cancel", tarefa)
            janela.destroy()

    def test_controles_de_full_sao_independentes(self):
        try:
            janela = ctk.CTk()
        except Exception as erro:
            self.skipTest(f"Ambiente gráfico indisponível: {type(erro).__name__}")
        janela.withdraw()
        try:
            interface = InterfaceCadastro(janela)
            interface.tabelas_descobertas = [
                {"name": "primeira", "columns": [], "readable": True},
                {"name": "segunda", "columns": [], "readable": True},
                {"name": "bloqueada", "columns": [], "readable": False},
            ]
            interface.mostrar_tabelas({})
            self.assertEqual(set(interface.linhas_full), {"primeira", "segunda"})
            linha_bloqueada = next(
                widget for widget in interface.painel_full.winfo_children()
                if isinstance(widget, ctk.CTkFrame)
            )
            caixa, aviso = linha_bloqueada.winfo_children()
            self.assertEqual(caixa.cget("state"), "disabled")
            self.assertEqual(caixa.get(), 0)
            self.assertIn("Sem permissão de leitura", aviso.cget("text"))
            interface.marcar_tabelas_full(False)
            self.assertFalse(interface.linhas_full["primeira"].get())
            self.assertFalse(interface.linhas_full["segunda"].get())
            interface.linhas_full["primeira"].set(True)
            self.assertTrue(interface.linhas_full["primeira"].get())
            self.assertFalse(interface.linhas_full["segunda"].get())
            interface.marcar_tabelas_full(True)
            self.assertTrue(interface.linhas_full["segunda"].get())
            self.assertEqual(caixa.get(), 0)
        finally:
            for tarefa in janela.tk.splitlist(janela.tk.call("after", "info")):
                janela.tk.call("after", "cancel", tarefa)
            janela.destroy()

    def test_navegacao_e_regras_em_lote(self):
        janela = ctk.CTk()
        try:
            interface = InterfaceCadastro(janela)
            configuracao = {
                "pipeline_id": "piloto", "environment": "prod", "aws_region": "us-east-1",
                "storage": {"bucket": "bucket-teste", "config_key": "config.json"},
            }
            with patch.object(interface, "atualizar_inventario"), patch.object(interface, "atualizar_ocorrencias"):
                interface.mostrar_aba("operacoes")
                janela.update()
                self.assertTrue(interface.painel_operacoes.winfo_ismapped())
                interface.mostrar_aba("ocorrencias")
                interface.pipeline_ocorrencias.set("piloto (prod)")
                interface.painel_regras_tabelas.grid()
                janela.update()
                regras = []
                for indice in range(40):
                    regras.append({
                        "name": f"tabela_{indice:02d}", "decision": "PENDENTE",
                        "ready": False, "columns": ["updated_at"], "watermark_column": None,
                    })
                interface.mostrar_regras_incrementais(configuracao, regras)
                janela.update()
                lista = interface.lista_regras_tabelas
                self.assertEqual(sum(isinstance(widget, ctk.CTkCheckBox) for widget in lista.winfo_children()), 40)
                lista._parent_canvas.event_generate("<Button-5>", x=5, y=5)
                janela.update()
                self.assertGreater(lista._parent_canvas.yview()[0], 0)
                linhas = lista.grid_slaves(row=0) + lista.grid_slaves(row=1)
                for componente in linhas:
                    if isinstance(componente, ctk.CTkCheckBox):
                        componente.select()
                    if isinstance(componente, ctk.CTkOptionMenu) and componente.grid_info()["column"] == 3:
                        if componente.grid_info()["row"] == 0:
                            componente.set("Incremental")
                for barra in interface.painel_regras_tabelas.winfo_children():
                    for botao in barra.winfo_children():
                        if isinstance(botao, ctk.CTkButton) and botao.cget("text") == "Salvar":
                            with patch("bifrost.ui.ocorrencias.subabas.tabelas_full_incrementais.messagebox.askyesno", return_value=True), patch(
                                "bifrost.ui.ocorrencias.subabas.tabelas_full_incrementais.modificar_regras_full_incremental.salvar_tabelas_no_full",
                            ) as salvar, patch(
                                "bifrost.ui.ocorrencias.subabas.tabelas_full_incrementais.threading.Thread",
                            ) as thread, TemporaryDirectory() as diretorio:
                                botao.invoke()
                                with patch("bifrost.ui.ocorrencias.subabas.tabelas_full_incrementais.DIRETORIO_ESTADO", Path(diretorio)):
                                    thread.call_args.kwargs["target"]()
                                salvar.assert_called_once_with(
                                    configuracao, "bucket-teste", "config.json", "us-east-1",
                                    ["tabela_00", "tabela_01"],
                                    regras={
                                        "tabela_00": {"name": "tabela_00", "column": "updated_at", "decision": "INCREMENTAL"},
                                        "tabela_01": {"name": "tabela_01", "column": "updated_at", "decision": "SOMENTE_FULL"},
                                    },
                                )
                interface.pipeline_ocorrencias.set("outro (prod)")
                interface.mostrar_regras_incrementais(configuracao, [])
                self.assertIs(interface.lista_regras_tabelas, lista)
                interface.voltar_ocorrencias()
                interface.mostrar_aba("cadastro")
                janela.update()
                self.assertTrue(interface.corpo_cadastro.winfo_ismapped())
        finally:
            for tarefa in janela.tk.splitlist(janela.tk.call("after", "info")):
                janela.tk.call("after", "cancel", tarefa)
            janela.destroy()
