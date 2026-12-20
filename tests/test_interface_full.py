import unittest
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
                "bifrost.ui.interface.bucket_da_regiao", return_value="dados-exemplo-us",
            ), patch(
                "bifrost.ui.interface.servicos_cadastro.listar_perfis_aws",
                return_value=["perfil-lab"],
            ):
                interface = InterfaceCadastro(janela)
                self.assertEqual(interface.perfil_aws.get(), "Padrão do computador")
                self.assertIn("perfil-lab", interface.perfil_aws.cget("values"))
                textos = [widget.cget("text") for widget in interface.formulario.winfo_children() if isinstance(widget, ctk.CTkLabel)]
                for rotulo, valor in (("VPC", "vpc-exemplo"), ("Subnet", "subnet-exemplo"), ("Security group", "sg-exemplo"), ("Bucket de dados e releases", "dados-exemplo-us"), ("Bucket de artefatos Glue", "artefatos-exemplo")):
                    self.assertIn(f"{rotulo}: {valor}", textos)
        finally:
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
            ]
            interface.mostrar_tabelas({})
            self.assertEqual(set(interface.linhas_full), {"primeira", "segunda"})
            interface.marcar_tabelas_full(False)
            self.assertFalse(interface.linhas_full["primeira"].get())
            self.assertFalse(interface.linhas_full["segunda"].get())
            interface.linhas_full["primeira"].set(True)
            self.assertTrue(interface.linhas_full["primeira"].get())
            self.assertFalse(interface.linhas_full["segunda"].get())
            interface.marcar_tabelas_full(True)
            self.assertTrue(interface.linhas_full["segunda"].get())
        finally:
            janela.destroy()
