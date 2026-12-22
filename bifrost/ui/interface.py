"""Janela de cadastro e publicação do framework de ingestão."""
from bifrost.ambiente import obrigatorio, rede, resumo_publico, validar_conta_aws


import json
import os
import re
import subprocess
import threading
from datetime import datetime, timezone
from difflib import get_close_matches
from pathlib import Path
from tkinter import BooleanVar, TclError, messagebox

import customtkinter as ctk
import boto3
from botocore.exceptions import BotoCoreError, ClientError, ProfileNotFound
from google.cloud import bigquery

from bifrost.motor.configuracao_pipeline import cadastro
from bifrost.motor.configuracao_pipeline import modificar_regras_full_incremental
from bifrost.motor.configuracao_pipeline import servicos as servicos_cadastro
from bifrost.motor.configuracao_pipeline import catalogo as catalogo_origens
from bifrost.motor.monitoramento_execucoes import ocorrencias
from bifrost.motor.caminhos import comando_publicacao, comando_rollback
from bifrost.motor.gerenciamento_implantacao_aws.implantacoes import conferir_conta, consultar_inventario, versao_atual
from bifrost.motor.gerenciamento_implantacao_aws.regional import bucket_da_regiao
from bifrost.motor.gerenciamento_implantacao_aws import descoberta_legado, previa_producao, publicar as publicador, troca_producao
from bifrost.motor.configuracao_pipeline.catalogo import (
    COLUNAS_CRIACAO as COLUNAS_CRIACAO, TIPOS_TEMPORAIS, colunas_watermark,
    motivo_indisponibilidade, sugerir_coluna_watermark, validar_e_aplicar_selecao, tipo_coluna_temporal,
)


FREQUENCIAS = {
    "20 minutos": 20,
    "1 hora": 60,
    "3 horas": 180,
    "6 horas": 360,
    "8 horas": 480,
}
FUSOS_ORIGEM = {"UTC": "UTC", "Brasília (America/Sao_Paulo)": "America/Sao_Paulo"}
PADRAO_ANSI = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
NOMES_RECURSOS = {
    "aws_lambda_function": "Lambda", "aws_glue_job": "Glue full",
    "aws_sfn_state_machine": "Step Functions", "aws_scheduler_schedule": "Agenda",
    "aws_ecr_repository": "Imagens ECR", "aws_glue_connection": "Conexão Glue",
    "aws_s3_object": "Artefato S3", "aws_iam_role": "Função IAM",
    "aws_iam_role_policy": "Política IAM",
    "aws_iam_role_policy_attachment": "Vínculo IAM",
}


def main() -> int:
    ctk.set_appearance_mode("dark")
    ctk.set_default_color_theme("dark-blue")
    janela = ctk.CTk()
    janela.title("Bifrost | Cadastro de pipelines")
    janela.geometry("1220x860")
    janela.minsize(960, 700)
    janela.configure(fg_color="#101720")
    janela.interface_cadastro = InterfaceCadastro(janela)
    janela.mainloop()
    return 0


from bifrost.ui.cadastro.aba import Cadastro
from bifrost.ui.implantacao.aba import Implantacao
from bifrost.ui.ocorrencias.aba import Ocorrencias


class InterfaceCadastro(Cadastro, Implantacao, Ocorrencias):
    def __init__(self, janela: ctk.CTk) -> None:
        self.janela = janela
        self.caminho_revisado: Path | None = None
        self.caminho_carregado: Path | None = None
        self.configuracao_revisada: dict | None = None
        self.publicando = False
        self.ultimo_erro_publicacao: str | None = None
        self.caminho_log_publicacao: Path | None = None
        self.caminho_log_operacao: Path | None = None
        self.previa_configuracao: Path | None = None
        self.previa_troca = None
        self.diario_troca = None
        self.verificacao_pendente = None
        self.identificador_sugerido: str | None = None
        self.identificadores_remotos: set[str] | None = None
        self.nome_consultado_remotamente: tuple[str, str] | None = None
        self.consulta_remota_falhou: tuple[str, str] | None = None
        self.tabelas_descobertas: list[dict] = []
        self.linhas_tabelas: dict = {}
        self.tipos_mysql: dict[tuple[str, str], object] = {}
        self.chave_descoberta: tuple[str, str, str] | None = None
        self.descoberta_em_andamento = False
        self.origem_importada_invalida: str | None = None
        self.perfil_aws_inicial = os.environ.get("AWS_PROFILE", "").strip()
        origens_configuradas = catalogo_origens.carregar_catalogo_ambiente()
        self.origens = {}
        for alias_origem, origem_configurada in origens_configuradas.items():
            chave_origem = f"{origem_configurada['secret_region']}:{origem_configurada['secret_name']}"
            tipo_origem = origem_configurada["type"]
            if tipo_origem == "supabase":
                tipo_origem = "postgres"
            schemas_origem = []
            banco_inicial = origem_configurada.get("database", "").strip()
            if banco_inicial != "":
                schemas_origem = [banco_inicial]
            self.origens[chave_origem] = {
                "name": alias_origem,
                "secret_name": origem_configurada["secret_name"],
                "secret_region": origem_configurada["secret_region"],
                "schemas": schemas_origem,
                "type": tipo_origem,
                "connection_verified": False,
                "secret_verified": False,
            }
        self.origem_selecionada = next(iter(self.origens))
        self.regioes = {obrigatorio("AWS_REGION"): rede(obrigatorio("AWS_REGION"))}

        janela.grid_columnconfigure(0, weight=1)
        janela.grid_rowconfigure(2, weight=1)
        cabecalho = ctk.CTkFrame(janela, fg_color="#172431", corner_radius=16)
        cabecalho.grid(row=0, column=0, sticky="ew", padx=26, pady=(22, 10))
        ctk.CTkLabel(
            cabecalho, text="BIFROST", font=ctk.CTkFont(size=29, weight="bold"),
            text_color="#83d9c3",
        ).pack(anchor="w", padx=20, pady=(12, 0))
        ctk.CTkLabel(
            cabecalho,
            text="Cadastro de pipelines  •  revise a configuração antes de publicar",
            text_color="#b4c4d2",
        ).pack(anchor="w", padx=20, pady=(0, 13))

        navegacao = ctk.CTkFrame(janela, fg_color="transparent")
        navegacao.grid(row=1, column=0, sticky="ew", padx=26)
        ctk.CTkButton(
            navegacao, text="Cadastro", command=lambda: self.mostrar_aba("cadastro"), width=140,
        ).pack(side="left", padx=(0, 8))
        ctk.CTkButton(
            navegacao, text="Gerenciar implantação", command=lambda: self.mostrar_aba("operacoes"),
            width=190,
        ).pack(side="left", padx=(0, 8))
        ctk.CTkButton(
            navegacao, text="Ocorrências", command=lambda: self.mostrar_aba("ocorrencias"),
            width=150,
        ).pack(side="left")

        self.montar_cadastro(janela)
        self.montar_implantacao(janela)
        self.montar_ocorrencias(janela)
        self.verificar_identificador_local()
        # A descoberta exige acao explicita; abrir a interface nao consulta secrets.
        self.janela.protocol("WM_DELETE_WINDOW", self.fechar_janela)
        self.janela.bind_all("<MouseWheel>", self.rolar_formulario)



























    def rolar_formulario(self, evento) -> str | None:
        widget = evento.widget
        if isinstance(widget, str):
            return None
        lista_regras = getattr(self, "lista_regras_tabelas", None)
        dentro_regras = False
        dentro_tabelas = False
        dentro_formulario = False
        dentro_inventario = False
        while widget is not None:
            if lista_regras is not None and (widget == lista_regras or widget == lista_regras._parent_canvas):
                dentro_regras = True
            if widget == self.painel_tabelas or widget == self.painel_tabelas._parent_canvas:
                dentro_tabelas = True
            if widget == self.formulario or widget == self.formulario._parent_canvas:
                dentro_formulario = True
            if widget == self.inventario or widget == self.inventario._parent_canvas:
                dentro_inventario = True
            widget = widget.master
        unidades = 3
        if getattr(evento, "num", None) == 4 or getattr(evento, "delta", 0) > 0:
            unidades = -3
        if dentro_regras and lista_regras.winfo_exists():
            lista_regras._parent_canvas.yview_scroll(unidades, "units")
            return "break"
        if dentro_tabelas:
            self.painel_tabelas._parent_canvas.yview_scroll(unidades, "units")
            return "break"
        if dentro_inventario:
            self.inventario._parent_canvas.yview_scroll(unidades, "units")
            return "break"
        if dentro_formulario:
            self.formulario._parent_canvas.yview_scroll(unidades, "units")
            return "break"
        return None



























    def copiar_log(self, caixa) -> None:
        conteudo = caixa.get("1.0", "end-1c")
        if conteudo == "":
            return
        self.janela.clipboard_clear()
        self.janela.clipboard_append(conteudo)

    def configurar_copia_texto(self, caixa) -> None:
        texto = caixa._textbox

        def copiar(evento):
            try:
                selecao = texto.get("sel.first", "sel.last")
            except TclError:
                return "break"
            texto.clipboard_clear()
            texto.clipboard_append(selecao)
            return "break"

        def selecionar_tudo(evento):
            texto.tag_add("sel", "1.0", "end-1c")
            return "break"

        texto.bind("<Control-c>", copiar)
        texto.bind("<Control-C>", copiar)
        texto.bind("<Control-a>", selecionar_tudo)
        texto.bind("<Control-A>", selecionar_tudo)



    def mostrar_aba(self, aba: str) -> None:
        self.painel_ocorrencias.grid_remove()
        if aba == "operacoes":
            self.corpo_cadastro.grid_remove()
            self.botoes_cadastro.grid_remove()
            self.painel_operacoes.grid()
            self.atualizar_inventario()
        elif aba == "ocorrencias":
            self.corpo_cadastro.grid_remove()
            self.botoes_cadastro.grid_remove()
            self.painel_operacoes.grid_remove()
            self.painel_ocorrencias.grid()
            self.atualizar_ocorrencias()
        else:
            self.painel_operacoes.grid_remove()
            self.corpo_cadastro.grid()
            self.botoes_cadastro.grid()

























    def fechar_janela(self) -> None:
        if self.publicando:
            messagebox.showwarning(
                "Publicação em andamento",
                "Aguarde o término da publicação antes de fechar a janela.",
                parent=self.janela,
            )
            return
        self.janela.destroy()
