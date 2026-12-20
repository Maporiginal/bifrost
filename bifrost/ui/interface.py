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


class InterfaceCadastro:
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

        corpo = ctk.CTkFrame(janela, fg_color="transparent")
        corpo.grid(row=2, column=0, sticky="nsew", padx=26)
        self.corpo_cadastro = corpo
        corpo.grid_columnconfigure(0, weight=13)
        corpo.grid_columnconfigure(1, weight=7)
        corpo.grid_rowconfigure(0, weight=1)
        formulario = ctk.CTkScrollableFrame(
            corpo, label_text="Parâmetros do pipeline", fg_color="#17202b",
        )
        formulario.grid(row=0, column=0, sticky="nsew", padx=(0, 10))
        formulario.grid_columnconfigure(0, weight=1)
        revisao = ctk.CTkFrame(corpo, fg_color="#17202b")
        revisao.grid(row=0, column=1, sticky="nsew")
        revisao.grid_columnconfigure(0, weight=1)
        revisao.grid_rowconfigure(1, weight=1)

        self.criar_secao(formulario, "01  Credenciais AWS")
        perfis_aws = servicos_cadastro.listar_perfis_aws()
        opcoes_perfil_aws = ["Padrão do computador", *perfis_aws]
        self.perfil_aws = self.criar_opcoes(
            formulario, "Credencial AWS deste computador", opcoes_perfil_aws,
        )
        if self.perfil_aws_inicial in perfis_aws:
            self.perfil_aws.set(self.perfil_aws_inicial)
        else:
            self.perfil_aws.set("Padrão do computador")
        self.perfil_aws.configure(command=self.perfil_aws_alterado)
        self.aplicar_perfil_aws()
        ctk.CTkButton(
            formulario, text="Verificar credencial AWS", command=self.verificar_credencial_aws
        ).pack(fill="x", padx=12, pady=(8, 0))
        self.identidade_aws = ctk.CTkLabel(
            formulario, text="Credencial AWS ainda não verificada", text_color="gray70"
        )
        self.identidade_aws.pack(anchor="w", padx=12, pady=(3, 5))

        self.criar_secao(formulario, "02  Identificação")
        self.identificador = self.criar_entrada(formulario, "Identificador do pipeline", "")
        self.ambiente = self.criar_opcoes(formulario, "Ambiente", ["dev", "prod"])
        ctk.CTkLabel(
            formulario,
            text="Separa nomes AWS, datasets e estado Terraform. Use dev para testes.",
            text_color="#95a9ba", wraplength=330, justify="left",
        ).pack(anchor="w", padx=12, pady=(4, 2))
        self.identificador.bind("<KeyRelease>", self.agendar_verificacao_identificador)
        self.ambiente.configure(command=self.ambiente_alterado)
        self.aviso_identificador = ctk.CTkLabel(
            formulario, text="Digite um nome para verificar", text_color="gray70",
            wraplength=300, justify="left",
        )
        self.aviso_identificador.pack(anchor="w", padx=12, pady=(5, 3))
        botoes_identificador = ctk.CTkFrame(formulario, fg_color="transparent")
        botoes_identificador.pack(fill="x", padx=12, pady=(0, 8))
        ctk.CTkButton(
            botoes_identificador, text="Verificar também no S3",
            command=self.verificar_identificador_remoto, width=160,
        ).pack(side="left", padx=(0, 8))
        self.botao_usar_existente = ctk.CTkButton(
            botoes_identificador, text="Usar existente", command=self.usar_existente,
            width=115, state="disabled",
        )
        self.botao_usar_existente.pack(side="left")
        self.criar_secao(formulario, "03  Execução e região")
        self.modo = self.criar_opcoes(formulario, "Executar incremental?", ["Escolha...", "Sim", "Não"])
        self.modo.configure(command=self.atualizar_modo)
        ctk.CTkLabel(formulario, text="Full diário: obrigatório", text_color="#83d9c3").pack(
            anchor="w", padx=12, pady=(6, 2)
        )
        self.frequencia_container = ctk.CTkFrame(formulario, fg_color="transparent")
        self.frequencia = self.criar_opcoes(self.frequencia_container, "Frequência incremental", list(FREQUENCIAS))
        self.frequencia.set("1 hora")
        self.frequencia_container.pack_forget()
        self.regiao = self.criar_opcoes(
            formulario,
            "Região AWS",
            list(dict.fromkeys([obrigatorio("AWS_REGION"), *cadastro.REGIOES_AWS.values()])),
        )
        self.regiao.configure(command=self.atualizar_regiao)
        self.regiao_codigo_container = ctk.CTkFrame(formulario, fg_color="transparent")
        self.regiao_codigo = self.criar_entrada(
            self.regiao_codigo_container, "Código da outra região AWS", ""
        )
        self.secao_origem = self.criar_secao(formulario, "04  Origem dos dados")
        ctk.CTkLabel(formulario, text="Credencial do banco no AWS Secrets Manager").pack(anchor="w", padx=12, pady=(11, 3))
        ctk.CTkLabel(
            formulario,
            text="Escolha o secret que fornece host, porta, usuário e senha para conectar ao banco de origem.",
            text_color="#95a9ba", wraplength=310, justify="left",
        ).pack(anchor="w", padx=12, pady=(0, 7))
        ctk.CTkButton(
            formulario, text="Validar origens configuradas", command=self.atualizar_secrets,
        ).pack(fill="x", padx=12)
        self.aviso_consulta_secrets = ctk.CTkLabel(
            formulario, text="A lista e o tipo das origens vêm do SOURCE_CATALOG no .env.",
            text_color="#95a9ba", wraplength=310, justify="left",
        )
        self.aviso_consulta_secrets.pack(anchor="w", padx=12, pady=(4, 0))
        self.aviso_origem = ctk.CTkLabel(
            formulario, text="A origem é definida pelo ambiente local.",
            text_color="gray70", wraplength=310, justify="left",
        )
        self.aviso_origem.pack(anchor="w", padx=12, pady=(5, 3))
        self.arvore_origens = ctk.CTkFrame(formulario)
        self.arvore_origens.pack(fill="x", padx=12, pady=(0, 5))
        self.grupos_abertos = {
            "PostgreSQL": True, "Supabase": False, "MySQL": False, "Outros": False,
        }
        self.desenhar_arvore_origens()
        self.rotulo_schema = ctk.CTkLabel(formulario, text="Schema PostgreSQL")
        self.rotulo_schema.pack(anchor="w", padx=12)
        self.schema = ctk.CTkEntry(formulario)
        schemas_iniciais = self.origens[self.origem_selecionada]["schemas"]
        if len(schemas_iniciais) > 0:
            self.schema.insert(0, schemas_iniciais[0])
        self.schema.pack(fill="x", padx=12, pady=(0, 10))
        self.schema.bind("<KeyRelease>", self.invalidar_descoberta)
        self.fuso_origem = self.criar_opcoes(
            formulario, "Fuso das datas sem fuso da origem", ["Escolha...", *FUSOS_ORIGEM],
        )
        ctk.CTkLabel(
            formulario,
            text="Datas sem fuso serão convertidas para UTC no full e no incremental.\n"
                 "Escolha conforme os valores gravados; colunas com fuso mantêm seu instante.",
            justify="left",
        ).pack(anchor="w", padx=12, pady=(3, 8))
        self.secao_full = self.criar_secao(formulario, "05  Tabelas do full")
        self.botao_descobrir = ctk.CTkButton(
            formulario, text="Descobrir tabelas da origem", command=self.iniciar_descoberta,
        )
        self.botao_descobrir.pack(fill="x", padx=12, pady=(5, 3))
        self.aviso_descoberta = ctk.CTkLabel(
            formulario, text="Selecione a origem e o schema para descobrir tabelas.",
            text_color="gray70", wraplength=540, justify="left",
        )
        self.aviso_descoberta.pack(anchor="w", padx=12, pady=(0, 4))
        self.selecao_full_salva = None
        self.particoes_jdbc = 2
        self.linhas_full = {}
        acoes_full = ctk.CTkFrame(formulario, fg_color="transparent")
        acoes_full.pack(fill="x", padx=12)
        ctk.CTkButton(acoes_full, text="Marcar todas", width=120, command=lambda: self.marcar_tabelas_full(True)).pack(side="left", padx=(0, 6))
        ctk.CTkButton(acoes_full, text="Desmarcar todas", width=120, command=lambda: self.marcar_tabelas_full(False)).pack(side="left")
        self.painel_full = ctk.CTkScrollableFrame(formulario, height=180)
        self.painel_full.pack(fill="x", padx=12)
        self.secao_tabelas = self.criar_secao(formulario, "Tabelas incrementais")
        self.acoes_tabelas = ctk.CTkFrame(formulario, fg_color="transparent")
        self.botao_selecionar_todas = ctk.CTkButton(
            self.acoes_tabelas, text="Selecionar todas", width=130,
            command=self.selecionar_todas_tabelas, state="disabled",
        )
        self.botao_selecionar_todas.pack(side="left", padx=(0, 8))
        self.botao_desmarcar_todas = ctk.CTkButton(
            self.acoes_tabelas, text="Desmarcar todas", width=130,
            command=self.desmarcar_todas_tabelas, state="disabled",
        )
        self.botao_desmarcar_todas.pack(side="left")
        self.contador_tabelas = ctk.CTkLabel(
            self.acoes_tabelas, text="0 de 0 tabelas aptas selecionadas",
            text_color="#83d9c3",
        )
        self.contador_tabelas.pack(side="right", padx=(8, 0))
        self.cabecalho_tabelas = ctk.CTkFrame(formulario, fg_color="#283847")
        self.cabecalho_tabelas.pack(fill="x", padx=(12, 34), pady=(0, 2))
        self.configurar_colunas_tabelas(self.cabecalho_tabelas)
        for indice, titulo in enumerate(("", "Tabela", "PK", "Watermark", "Situação")):
            ctk.CTkLabel(
                self.cabecalho_tabelas, text=titulo, anchor="w",
                font=ctk.CTkFont(size=12, weight="bold"), text_color="#83d9c3",
            ).grid(row=0, column=indice, sticky="ew", padx=5, pady=5)
        self.painel_tabelas = ctk.CTkScrollableFrame(formulario, height=370)
        self.painel_tabelas.pack(fill="x", padx=12, pady=(0, 8))
        self.painel_tipos_mysql = ctk.CTkScrollableFrame(formulario, height=160)
        self.painel_tipos_mysql.pack(fill="x", padx=12, pady=(0, 8))
        self.secao_glue = self.criar_secao(formulario, "Configurações do Glue")
        self.paralelismo_full = self.criar_entrada(formulario, "Tabelas simultâneas no Glue full", "8")
        self.worker_full = self.criar_opcoes(formulario, "Tipo de worker Glue", ["G.1X", "G.2X", "G.4X", "G.8X", "G.12X", "G.16X", "R.1X", "R.2X", "R.4X", "R.8X"])
        self.timeout_full = self.criar_entrada(formulario, "Timeout do full (minutos)", "120")
        self.margem_full = self.criar_entrada(formulario, "Margem entre origem e Parquet (%)", "0,1")
        ctk.CTkLabel(formulario, text="Uma margem maior que zero pode aceitar linhas faltantes.", wraplength=300).pack(anchor="w", padx=12)
        self.secao_destino = self.criar_secao(formulario, "06  Destino BigQuery")
        self.dataset_raw = self.criar_entrada(formulario, "Dataset RAW", "")
        self.dataset_temp = self.criar_entrada(formulario, "Dataset de staging", "")
        self.criar_secao(formulario, "07  Infraestrutura AWS do ambiente")
        infraestrutura_ambiente = rede(obrigatorio("AWS_REGION"))
        self.rotulos_infraestrutura = {}
        for rotulo, valor in (
            ("VPC", infraestrutura_ambiente["vpc_id"]),
            ("Subnet", infraestrutura_ambiente["subnet_id"]),
            ("Security group", infraestrutura_ambiente["security_group_id"]),
            ("Bucket de dados e releases", bucket_da_regiao(obrigatorio("AWS_REGION"))),
            ("Bucket de artefatos Glue", infraestrutura_ambiente["artifacts_bucket"]),
        ):
            rotulo_infraestrutura = ctk.CTkLabel(
                formulario, text=f"{rotulo}: {valor}", anchor="w", wraplength=380, justify="left",
            )
            rotulo_infraestrutura.pack(fill="x", padx=12, pady=3)
            self.rotulos_infraestrutura[rotulo] = rotulo_infraestrutura
        ctk.CTkLabel(formulario, text="Valores carregados do ambiente configurado.", anchor="w").pack(fill="x", padx=12, pady=(3, 8))
        self.atualizar_regiao(self.regiao.get())
        self.formulario = formulario
        formulario.bind_all("<Button-4>", self.rolar_formulario, add="+")
        formulario.bind_all("<Button-5>", self.rolar_formulario, add="+")

        cabecalho_revisao = ctk.CTkFrame(revisao, fg_color="transparent")
        cabecalho_revisao.grid(row=0, column=0, sticky="ew", padx=18, pady=(14, 8))
        ctk.CTkLabel(cabecalho_revisao, text="Revisão e execução", font=ctk.CTkFont(size=19, weight="bold")).pack(side="left")
        ctk.CTkButton(cabecalho_revisao, text="Copiar log", width=100,
                      command=lambda: self.copiar_log(self.resumo)).pack(side="right")
        self.resumo = ctk.CTkTextbox(revisao, font=ctk.CTkFont(family="monospace", size=12))
        self.configurar_copia_texto(self.resumo)
        self.resumo.grid(row=1, column=0, sticky="nsew", padx=18, pady=(0, 12))
        self.resumo.insert("1.0", "Preencha os campos e clique em Revisar.\n\nNenhum deploy será iniciado automaticamente.")
        self.resumo.configure(state="disabled")
        self.status = ctk.CTkLabel(revisao, text="Aguardando cadastro", anchor="w")
        self.status.grid(row=2, column=0, sticky="ew", padx=18, pady=(0, 8))

        botoes = ctk.CTkFrame(janela, fg_color="transparent")
        botoes.grid(row=3, column=0, sticky="ew", padx=26, pady=16)
        self.botoes_cadastro = botoes
        self.botao_revisar = ctk.CTkButton(botoes, text="Revisar configuração", command=self.revisar)
        self.botao_revisar.pack(side="left", padx=(0, 10))
        self.botao_salvar = ctk.CTkButton(botoes, text="Salvar cadastro", command=self.salvar, state="disabled")
        self.botao_salvar.pack(side="left", padx=(0, 10))
        self.botao_previa_producao = ctk.CTkButton(
            botoes, text="Prévia produção", command=self.iniciar_previa_producao,
        )
        self.botao_previa_producao.pack(side="left", padx=(0, 10))
        self.botao_pausar_legado = ctk.CTkButton(
            botoes, text="Pausar gatilhos antigos", command=self.confirmar_pausa_legado,
            state="disabled",
        )
        self.botao_pausar_legado.pack(side="left", padx=(0, 10))
        self.botao_publicar = ctk.CTkButton(
            botoes, text="Publicar recursos AWS", command=self.publicar,
            state="disabled", fg_color="#15765b", hover_color="#0d5a45",
        )
        self.botao_publicar.pack(side="right")
        self.atualizar_modo(self.modo.get())
        self.painel_operacoes = ctk.CTkFrame(janela, fg_color="#17202b")
        self.painel_operacoes.grid(row=2, column=0, rowspan=2, sticky="nsew", padx=26, pady=16)
        self.painel_operacoes.grid_columnconfigure(0, weight=1)
        self.painel_operacoes.grid_rowconfigure(2, weight=3)
        self.painel_operacoes.grid_rowconfigure(4, weight=1)
        ctk.CTkLabel(
            self.painel_operacoes, text="Recursos AWS do pipeline carregado",
            font=ctk.CTkFont(size=20, weight="bold"),
        ).grid(row=0, column=0, sticky="w", padx=18, pady=(16, 6))
        ctk.CTkLabel(
            self.painel_operacoes,
            text="Rollback preserva datasets BigQuery, dados S3 e auditoria MySQL. Confira a prévia antes de confirmar.",
            anchor="w", text_color="#b4c4d2",
        ).grid(row=1, column=0, sticky="ew", padx=18, pady=(0, 10))
        self.inventario = ctk.CTkScrollableFrame(self.painel_operacoes, fg_color="#222c37")
        self.inventario.grid(row=2, column=0, sticky="nsew", padx=18, pady=(0, 8))
        self.inventario.grid_columnconfigure(1, weight=1)
        self.aviso_inventario = ctk.CTkLabel(self.inventario, text="Carregue um pipeline para ver os recursos AWS.")
        self.aviso_inventario.grid(row=0, column=0, sticky="w", padx=8, pady=8)
        cabecalho_operacoes = ctk.CTkFrame(self.painel_operacoes, fg_color="transparent")
        cabecalho_operacoes.grid(row=3, column=0, sticky="ew", padx=18, pady=(0, 4))
        ctk.CTkLabel(cabecalho_operacoes, text="Log técnico e prévia do rollback", anchor="w").pack(side="left")
        ctk.CTkButton(cabecalho_operacoes, text="Copiar log", width=100,
                      command=lambda: self.copiar_log(self.log_operacoes)).pack(side="right")
        self.log_operacoes = ctk.CTkTextbox(self.painel_operacoes, font=ctk.CTkFont(family="monospace", size=12))
        self.configurar_copia_texto(self.log_operacoes)
        self.log_operacoes.grid(row=4, column=0, sticky="nsew", padx=18, pady=(0, 10))
        self.log_operacoes.insert("1.0", "Carregue um pipeline existente para consultar o inventário.")
        self.log_operacoes.configure(state="disabled")
        botoes_operacoes = ctk.CTkFrame(self.painel_operacoes, fg_color="transparent")
        botoes_operacoes.grid(row=5, column=0, sticky="ew", padx=18, pady=(0, 16))
        ctk.CTkButton(
            botoes_operacoes, text="Atualizar recursos", command=self.atualizar_inventario,
        ).pack(side="left", padx=(0, 8))
        self.botao_previa = ctk.CTkButton(
            botoes_operacoes, text="Prévia do rollback", command=self.prever_remocao,
        )
        self.botao_previa.pack(side="left")
        self.botao_remover = ctk.CTkButton(
            botoes_operacoes, text="Fazer rollback", command=self.confirmar_remocao,
            fg_color="#a34444", hover_color="#7b3030", state="disabled",
        )
        self.botao_remover.pack(side="right")
        self.painel_operacoes.grid_remove()
        self.painel_ocorrencias = ctk.CTkFrame(janela, fg_color="#17202b")
        self.painel_ocorrencias.grid(row=2, column=0, rowspan=2, sticky="nsew", padx=26, pady=16)
        self.painel_ocorrencias.grid_columnconfigure(0, weight=1)
        self.painel_ocorrencias.grid_rowconfigure(2, weight=1)
        ctk.CTkLabel(
            self.painel_ocorrencias, text="Ocorrências dos pipelines",
            font=ctk.CTkFont(size=20, weight="bold"),
        ).grid(row=0, column=0, sticky="w", padx=18, pady=(16, 6))
        barra_ocorrencias = ctk.CTkFrame(self.painel_ocorrencias, fg_color="transparent")
        barra_ocorrencias.grid(row=1, column=0, sticky="ew", padx=18, pady=8)
        self.pipeline_ocorrencias = ctk.CTkOptionMenu(
            barra_ocorrencias, values=["Nenhum cadastro"], width=260,
            command=lambda _nome: self.atualizar_ocorrencias(),
        )
        self.pipeline_ocorrencias.pack(side="left", padx=(0, 8))
        ctk.CTkButton(
            barra_ocorrencias, text="Atualizar", command=self.atualizar_ocorrencias,
        ).pack(side="left")
        ctk.CTkButton(
            barra_ocorrencias, text="Regras incrementais", command=self.abrir_regras_incrementais,
        ).pack(side="left", padx=8)
        self.lista_ocorrencias = ctk.CTkScrollableFrame(self.painel_ocorrencias)
        self.lista_ocorrencias.grid(row=2, column=0, sticky="nsew", padx=18, pady=8)
        self.lista_ocorrencias.grid_columnconfigure(0, weight=1)
        self.detalhe_ocorrencias = ctk.CTkTextbox(self.painel_ocorrencias, height=170)
        self.detalhe_ocorrencias.grid(row=3, column=0, sticky="ew", padx=18, pady=(0, 16))
        self.ocorrencias_carregadas = []
        self.painel_ocorrencias.grid_remove()
        self.verificar_identificador_local()
        # A descoberta exige acao explicita; abrir a interface nao consulta secrets.
        self.janela.protocol("WM_DELETE_WINDOW", self.fechar_janela)
        self.janela.bind_all("<MouseWheel>", self.rolar_formulario)

    def criar_entrada(self, pai, rotulo: str, valor: str):
        ctk.CTkLabel(pai, text=rotulo).pack(anchor="w", padx=12, pady=(11, 3))
        entrada = ctk.CTkEntry(pai)
        entrada.pack(fill="x", padx=12)
        entrada.insert(0, valor)
        return entrada

    def criar_opcoes(self, pai, rotulo: str, valores: list[str]):
        ctk.CTkLabel(pai, text=rotulo).pack(anchor="w", padx=12, pady=(11, 3))
        opcoes = ctk.CTkOptionMenu(pai, values=valores)
        opcoes.pack(fill="x", padx=12)
        opcoes.set(valores[0])
        return opcoes

    def criar_secao(self, pai, titulo: str):
        secao = ctk.CTkLabel(
            pai, text=titulo, font=ctk.CTkFont(size=15, weight="bold"),
            text_color="#83d9c3",
        )
        secao.pack(anchor="w", padx=12, pady=(20, 3))
        return secao

    def desenhar_arvore_origens(self) -> None:
        for widget in self.arvore_origens.winfo_children():
            widget.destroy()
        grupos = {"PostgreSQL": [], "Supabase": [], "MySQL": [], "Outros": []}
        for chave, origem in sorted(self.origens.items()):
            nome = origem["secret_name"].lower()
            if "supabase" in nome or nome.startswith("supa-"):
                grupo = "Supabase"
            elif origem["type"] == "postgres":
                grupo = "PostgreSQL"
            elif origem["type"] == "mysql":
                grupo = "MySQL"
            else:
                grupo = "Outros"
            grupos[grupo].append((chave, origem))
        for grupo, registros in grupos.items():
            if self.grupos_abertos[grupo]:
                simbolo = "▾"
            else:
                simbolo = "▸"
            ctk.CTkButton(
                self.arvore_origens, text=f"{simbolo} {grupo} ({len(registros)})",
                command=lambda nome=grupo: self.alternar_grupo_origens(nome),
                anchor="w", fg_color="transparent", hover_color="#303844",
            ).pack(fill="x", padx=5, pady=2)
            if self.grupos_abertos[grupo] is False:
                continue
            for chave, origem in registros:
                nome = origem["secret_name"]
                regiao = origem["secret_region"]
                rotulo = f"   {nome}  ·  {regiao}"
                if chave == self.origem_selecionada:
                    rotulo = f"✓ {nome}  ·  {regiao}"
                    cor_botao = "#27527a"
                else:
                    cor_botao = "transparent"
                ctk.CTkButton(
                    self.arvore_origens, text=rotulo, anchor="w",
                    command=lambda selecionada=chave: self.selecionar_origem(selecionada),
                    fg_color=cor_botao,
                    hover_color="#303844",
                ).pack(fill="x", padx=12, pady=1)

    def alternar_grupo_origens(self, grupo: str) -> None:
        self.grupos_abertos[grupo] = self.grupos_abertos[grupo] is False
        self.desenhar_arvore_origens()

    def selecionar_origem(self, chave: str) -> None:
        origem = self.origens[chave]
        if origem["type"] not in {"postgres", "mysql"} or origem.get("connection_verified") is not True:
            self.aviso_origem.configure(
                text=f"{origem['secret_name']}: valide o secret configurado antes de conectar.",
                text_color="#f0a050",
            )
            return
        if chave != self.origem_selecionada or self.origem_importada_invalida is not None:
            self.invalidar_descoberta()
        self.origem_importada_invalida = None
        self.origem_selecionada = chave
        self.atualizar_rotulo_schema()
        self.schema.delete(0, "end")
        if len(origem["schemas"]) > 0:
            self.schema.insert(0, origem["schemas"][0])
        self.aviso_origem.configure(
            text=f"Selecionado: {origem['secret_name']} ({origem['secret_region']})",
            text_color="#70d6a1",
        )
        self.desenhar_arvore_origens()

    def atualizar_rotulo_schema(self) -> None:
        origem = self.origens[self.origem_selecionada]
        if origem["type"] == "mysql":
            self.rotulo_schema.configure(text="Banco de dados MySQL")
        else:
            self.rotulo_schema.configure(text="Schema PostgreSQL")

    def aplicar_perfil_aws(self) -> None:
        perfil_selecionado = self.perfil_aws.get()
        if perfil_selecionado == "Padrão do computador":
            if self.perfil_aws_inicial == "":
                os.environ.pop("AWS_PROFILE", None)
            else:
                os.environ["AWS_PROFILE"] = self.perfil_aws_inicial
        else:
            os.environ["AWS_PROFILE"] = perfil_selecionado

    def perfil_aws_alterado(self, perfil_selecionado: str) -> None:
        self.aplicar_perfil_aws()
        self.identidade_aws.configure(
            text="Credencial AWS ainda não verificada", text_color="gray70",
        )
        self.atualizar_secrets()

    def atualizar_secrets(self) -> None:
        self.aviso_consulta_secrets.configure(
            text="Consultando Secrets Manager...", text_color="gray70"
        )
        self.aplicar_perfil_aws()
        perfil = os.environ.get("AWS_PROFILE", "").strip()
        if perfil == "":
            perfil = None
        threading.Thread(target=self.consultar_secrets, args=(perfil,), daemon=True).start()

    def consultar_secrets(self, perfil: str | None) -> None:
        try:
            encontrados = catalogo_origens.listar_origens_aws(perfil)
        except (BotoCoreError, ClientError, OSError, ProfileNotFound):
            self.janela.after(0, self.finalizar_consulta_secrets, None)
            return
        self.janela.after(0, self.finalizar_consulta_secrets, encontrados)

    def finalizar_consulta_secrets(self, encontrados: dict | None) -> None:
        if encontrados is None:
            self.aviso_consulta_secrets.configure(
                text="Não foi possível consultar a AWS. Confira perfil e permissões; catálogo local preservado.",
                text_color="#f0a050",
            )
            return
        for chave, origem in self.origens.items():
            origem_verificada = encontrados.get(chave)
            if origem_verificada is None:
                origem["secret_verified"] = False
                origem["connection_verified"] = False
                origem["verification_error"] = "Secret não consta no resultado da validação configurada."
            else:
                origem["secret_verified"] = origem_verificada["secret_verified"]
                origem["connection_verified"] = origem_verificada["connection_verified"]
                origem["verification_error"] = origem_verificada.get("verification_error", "")
        origem_selecionada = self.origem_selecionada
        if origem_selecionada not in self.origens:
            self.invalidar_descoberta()
            self.origem_importada_invalida = origem_selecionada
            if self.origens:
                self.origem_selecionada = next(iter(self.origens))
                self.atualizar_rotulo_schema()
        self.desenhar_arvore_origens()
        self.aviso_consulta_secrets.configure(
            text=f"{sum(origem['secret_verified'] for origem in encontrados.values())} de {len(encontrados)} origens configuradas validadas.",
            text_color="#70d6a1",
        )

    def atualizar_modo(self, modo: str) -> None:
        if modo == "Sim":
            self.frequencia_container.pack(fill="x", after=self.modo)
            self.secao_tabelas.pack(anchor="w", padx=12, pady=(20, 3), before=self.secao_glue)
            self.acoes_tabelas.pack(fill="x", padx=12, pady=(0, 6), before=self.secao_glue)
            self.cabecalho_tabelas.pack(fill="x", padx=(12, 34), pady=(0, 2), before=self.secao_glue)
            self.painel_tabelas.pack(fill="x", padx=12, pady=(0, 8), before=self.secao_glue)
            self.painel_tipos_mysql.pack(fill="x", padx=12, pady=(0, 8), before=self.secao_glue)
            if self.descoberta_em_andamento is False:
                self.botao_descobrir.configure(state="normal")
        else:
            self.frequencia_container.pack_forget()
            for componente in (
                self.acoes_tabelas, self.cabecalho_tabelas, self.painel_tabelas,
            ):
                componente.pack_forget()
            if modo == "Não":
                self.secao_tabelas.pack_forget()
                self.painel_tipos_mysql.pack(fill="x", padx=12, before=self.secao_glue)
                if self.descoberta_em_andamento is False:
                    self.botao_descobrir.configure(state="normal")
            else:
                for componente in (self.secao_tabelas, self.painel_tipos_mysql):
                    componente.pack_forget()
        self.atualizar_contador_tabelas()

    def configurar_colunas_tabelas(self, quadro) -> None:
        for indice, (largura, peso) in enumerate(((28, 0), (100, 3), (60, 2), (95, 2), (105, 2))):
            quadro.grid_columnconfigure(indice, minsize=largura, weight=peso)

    def selecionar_todas_tabelas(self) -> None:
        for controles_tabela in self.linhas_tabelas.values():
            controles_tabela[0].set(True)
        self.atualizar_contador_tabelas()

    def desmarcar_todas_tabelas(self) -> None:
        for controles_tabela in self.linhas_tabelas.values():
            controles_tabela[0].set(False)
        self.atualizar_contador_tabelas()

    def atualizar_contador_tabelas(self, *argumentos) -> None:
        quantidade_aptas = len(self.linhas_tabelas)
        quantidade_selecionadas = sum(
            1 for controles_tabela in self.linhas_tabelas.values() if controles_tabela[0].get() is True
        )
        self.contador_tabelas.configure(
            text=f"{quantidade_selecionadas} de {quantidade_aptas} tabelas aptas selecionadas"
        )
        estado = "disabled"
        if self.modo.get() == "Sim" and self.chave_descoberta is not None and quantidade_aptas > 0:
            estado = "normal"
        self.botao_selecionar_todas.configure(state=estado)
        self.botao_desmarcar_todas.configure(state=estado)

    def invalidar_descoberta(self, evento=None) -> None:
        self.tabelas_descobertas = []
        self.selecao_full_salva = None
        self.linhas_full = {}
        for componente in self.painel_full.winfo_children():
            componente.destroy()
        self.chave_descoberta = None
        self.linhas_tabelas = {}
        self.tipos_mysql = {}
        for componente in self.painel_tabelas.winfo_children():
            componente.destroy()
        for componente in self.painel_tipos_mysql.winfo_children():
            componente.destroy()
        self.aviso_descoberta.configure(
            text="Origem ou schema alterado. Descubra as tabelas novamente.",
            text_color="#f0a050",
        )
        self.atualizar_contador_tabelas()
        self.botao_publicar.configure(state="disabled")

    def iniciar_descoberta(self) -> None:
        if self.modo.get() not in {"Sim", "Não"}:
            return
        self.aplicar_perfil_aws()
        origem = self.origens[self.origem_selecionada]
        schema = cadastro.resolver_schema(self.schema.get(), origem["schemas"])
        if schema == "":
            messagebox.showerror("Origem obrigatória", "Informe o schema ou banco de dados.", parent=self.janela)
            return
        perfil = os.environ.get("AWS_PROFILE")
        chave = (origem["secret_region"], origem["secret_name"], schema)
        self.escolhas_descoberta_pendentes = {}
        self.tabelas_antes_descoberta = {}
        tabelas_conhecidas = []
        if self.chave_descoberta == chave:
            tabelas_conhecidas = list(self.tabelas_descobertas)
            self.escolhas_descoberta_pendentes.update(getattr(self, "selecoes_sem_leitura", {}))
            for tabela in self.tabelas_descobertas:
                self.tabelas_antes_descoberta[tabela["name"]] = tabela.get("readable", True)
                linha = self.linhas_tabelas.get(tabela["name"])
                if linha is not None and linha[0].get() is True:
                    coluna = linha[1].get()
                    capacidade = "INSERT_ONLY"
                    if tipo_coluna_temporal(coluna) == "ATUALIZACAO":
                        capacidade = "INSERT_UPDATE"
                    self.escolhas_descoberta_pendentes[tabela["name"]] = {
                        "name": tabela["name"], "primary_key": tabela["primary_key"],
                        "watermark_column": coluna, "incremental_capability": capacidade,
                    }
        self.invalidar_descoberta()
        self.descoberta_em_andamento = True
        self.botao_descobrir.configure(state="disabled")
        self.aviso_descoberta.configure(text="Consultando catálogo da origem...", text_color="gray70")
        threading.Thread(
            target=self.consultar_tabelas, args=(origem.copy(), schema, perfil, chave, tabelas_conhecidas), daemon=True,
        ).start()

    def consultar_tabelas(self, origem: dict, schema: str, perfil: str | None, chave: tuple, tabelas_conhecidas: list[dict]) -> None:
        try:
            tabelas = servicos_cadastro.descobrir_tabelas(origem, schema, perfil, tabelas_conhecidas)
        except Exception:
            self.janela.after(0, self.finalizar_descoberta, chave, None)
            return
        self.janela.after(0, self.finalizar_descoberta, chave, tabelas)

    def finalizar_descoberta(self, chave: tuple, tabelas: list[dict] | None) -> None:
        self.descoberta_em_andamento = False
        origem = self.origens[self.origem_selecionada]
        schema = cadastro.resolver_schema(self.schema.get(), origem["schemas"])
        chave_atual = (origem["secret_region"], origem["secret_name"], schema)
        if self.modo.get() not in {"Sim", "Não"}:
            return
        self.botao_descobrir.configure(state="normal")
        if chave != chave_atual:
            return
        if tabelas is None:
            self.aviso_descoberta.configure(
                text="Falha ao consultar a origem. Confira AWS, secret, rede e schema.",
                text_color="#f0a050",
            )
            return
        if len(self.linhas_full) > 0:
            selecionadas = [nome for nome, marcado in self.linhas_full.items() if marcado.get()]
            if self.selecao_full_salva is not None or len(selecionadas) != len(self.linhas_full):
                self.selecao_full_salva = selecionadas
        self.tabelas_descobertas = tabelas
        self.chave_descoberta = chave
        escolhas = {}
        anteriores = getattr(self, "tabelas_antes_descoberta", {})
        pendentes = getattr(self, "escolhas_descoberta_pendentes", {})
        for tabela in tabelas:
            nome = tabela["name"]
            if nome in pendentes and (tabela.get("readable") is False or anteriores.get(nome) is False):
                escolhas[nome] = pendentes[nome]
        self.mostrar_tabelas(escolhas)

    def marcar_tabelas_full(self, marcado: bool) -> None:
        for variavel in self.linhas_full.values():
            variavel.set(marcado)

    def mostrar_tabelas(self, escolhas: dict[str, dict]) -> None:
        for componente in self.painel_full.winfo_children():
            componente.destroy()
        self.linhas_full = {}
        for tabela_full in sorted(self.tabelas_descobertas, key=lambda atual: atual["name"].lower()):
            nome_full = tabela_full["name"]
            selecionada = self.selecao_full_salva is None or nome_full in self.selecao_full_salva
            variavel = BooleanVar(value=selecionada)
            self.linhas_full[nome_full] = variavel
            variavel.trace_add("write", self.atualizar_tabelas_incrementais_disponiveis)
            ctk.CTkCheckBox(self.painel_full, text=nome_full, variable=variavel).pack(anchor="w", padx=6, pady=2)
        self.linhas_tabelas = {}
        self.selecoes_sem_leitura = {}
        for componente in self.painel_tabelas.winfo_children():
            componente.destroy()
        self.tipos_mysql = {}
        for componente in self.painel_tipos_mysql.winfo_children():
            componente.destroy()
        origem = self.origens.get(self.origem_selecionada, {})
        if origem.get("type") == "mysql":
            ctk.CTkLabel(
                self.painel_tipos_mysql,
                text="Tipos MySQL tinyint(1): o full cria a RAW como INT64 com base na origem. "
                     "O esquema antigo da RAW não define o tipo da nova tabela.",
                wraplength=430, justify="left",
            ).pack(fill="x", pady=(2, 8))
        candidatas = 0
        for tabela in sorted(self.tabelas_descobertas, key=lambda atual: atual["name"].lower()):
            colunas = colunas_watermark(tabela)
            if len(colunas) == 0:
                continue
            candidatas += 1
            linha = ctk.CTkFrame(self.painel_tabelas, fg_color="#243441")
            linha.pack(fill="x", pady=2)
            self.configurar_colunas_tabelas(linha)
            escolha = escolhas.get(tabela["name"], {})
            motivo = motivo_indisponibilidade(tabela)
            marcado = BooleanVar(value=escolha != {} and motivo == "")
            checkbox = ctk.CTkCheckBox(linha, text="", width=28, variable=marcado)
            checkbox.grid(row=0, column=0, sticky="w", padx=(8, 0), pady=8)
            ctk.CTkLabel(
                linha, text=tabela["name"], anchor="w", wraplength=110, justify="left",
            ).grid(row=0, column=1, sticky="ew", padx=5, pady=8)
            chaves_primarias = ", ".join(tabela["primary_key"])
            if chaves_primarias == "":
                chaves_primarias = "—"
            ctk.CTkLabel(
                linha, text=chaves_primarias, anchor="w", wraplength=70, justify="left",
                text_color="#b4c4d2",
            ).grid(row=0, column=2, sticky="ew", padx=5, pady=8)
            opcoes_validas = [
                coluna["name"] for coluna in tabela["columns"]
                if coluna["name"] in colunas and coluna["udt_name"] in TIPOS_TEMPORAIS
            ]
            if motivo != "":
                if tabela.get("readable") is False and escolha != {}:
                    self.selecoes_sem_leitura[tabela["name"]] = escolha
                    marcado.set(True)
                checkbox.configure(state="disabled")
                ctk.CTkLabel(linha, text="—", anchor="w").grid(
                    row=0, column=3, sticky="ew", padx=5, pady=8
                )
                ctk.CTkLabel(
                    linha, text=motivo, anchor="w", wraplength=110,
                    justify="left", text_color="#f0a050",
                ).grid(row=0, column=4, sticky="ew", padx=5, pady=8)
                continue
            coluna = ctk.CTkOptionMenu(linha, values=opcoes_validas, width=95)
            coluna.grid(row=0, column=3, sticky="ew", padx=5, pady=8)
            sugerida = sugerir_coluna_watermark(opcoes_validas)
            coluna.set(escolha.get("watermark_column", sugerida))
            situacao = "Inserções/atualizações"
            if tipo_coluna_temporal(coluna.get()) == "CRIACAO":
                situacao = "Só inserções"
            rotulo_situacao = ctk.CTkLabel(
                linha, text=situacao, anchor="w", wraplength=110, justify="left",
                text_color="#83d9c3",
            )
            rotulo_situacao.grid(row=0, column=4, sticky="ew", padx=5, pady=8)
            coluna.configure(
                command=lambda valor, rotulo=rotulo_situacao: self.atualizar_situacao_tabela(rotulo, valor)
            )
            self.linhas_tabelas[tabela["name"]] = (marcado, coluna)
            marcado.trace_add("write", self.atualizar_contador_tabelas)
        if candidatas == 0:
            self.aviso_descoberta.configure(text="Nenhuma tabela com coluna de criação ou atualização reconhecida.")
        else:
            self.aviso_descoberta.configure(
                text=f"{candidatas} tabelas com coluna temporal. Colunas de criação carregam somente novas PKs; o full reconcilia alterações e exclusões.",
                text_color="#b4c4d2",
            )
        self.atualizar_contador_tabelas()
        self.atualizar_tabelas_incrementais_disponiveis()

    def atualizar_tabelas_incrementais_disponiveis(self, *argumentos) -> None:
        for nome_tabela, controles in self.linhas_tabelas.items():
            full_marcado = nome_tabela in self.linhas_full and self.linhas_full[nome_tabela].get() is True
            if full_marcado is False:
                controles[0].set(False)
                controles[0].configure(state="disabled")
                controles[1].configure(state="disabled")
            else:
                controles[0].configure(state="normal")
                controles[1].configure(state="normal")
        self.atualizar_contador_tabelas()

    def atualizar_situacao_tabela(self, rotulo, coluna: str) -> None:
        if tipo_coluna_temporal(coluna) == "CRIACAO":
            rotulo.configure(text="Só inserções")
        else:
            rotulo.configure(text="Inserções/atualizações")

    def atualizar_regiao(self, regiao: str) -> None:
        self.regiao_codigo_container.pack_forget()
        try:
            infraestrutura = rede(regiao)
            bucket = bucket_da_regiao(regiao)
            valores = {
                "VPC": infraestrutura["vpc_id"],
                "Subnet": infraestrutura["subnet_id"],
                "Security group": infraestrutura["security_group_id"],
                "Bucket de dados e releases": bucket,
                "Bucket de artefatos Glue": infraestrutura["artifacts_bucket"],
            }
        except ValueError:
            valores = {}
        for rotulo, componente in self.rotulos_infraestrutura.items():
            valor = valores.get(rotulo, "não configurado")
            componente.configure(text=f"{rotulo}: {valor}")

    def rolar_formulario(self, evento) -> str | None:
        widget = evento.widget
        dentro_tabelas = False
        dentro_formulario = False
        dentro_inventario = False
        while widget is not None:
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

    def agendar_verificacao_identificador(self, evento=None) -> None:
        pipeline_id = cadastro.normalizar_identificador(self.identificador.get())
        ambiente = self.ambiente.get()
        caminho_atual = cadastro.DIRETORIO_CONFIGURACOES / ambiente / f"{pipeline_id}.json"
        if self.caminho_carregado != caminho_atual:
            self.caminho_carregado = None
        self.caminho_revisado = None
        self.configuracao_revisada = None
        self.identificadores_remotos = None
        self.nome_consultado_remotamente = None
        self.consulta_remota_falhou = None
        self.botao_salvar.configure(state="disabled")
        self.botao_publicar.configure(state="disabled")
        if self.verificacao_pendente is not None:
            self.janela.after_cancel(self.verificacao_pendente)
        self.verificacao_pendente = self.janela.after(300, self.verificar_identificador_local)

    def ambiente_alterado(self, ambiente: str) -> None:
        self.agendar_verificacao_identificador()

    def verificar_identificador_local(self) -> None:
        self.verificacao_pendente = None
        pipeline_id = cadastro.normalizar_identificador(self.identificador.get())
        ambiente = self.ambiente.get()
        if pipeline_id == "":
            self.aviso_identificador.configure(text="Informe um identificador.", text_color="#f0a050")
            self.botao_usar_existente.configure(state="disabled")
            return
        identificadores = cadastro.listar_identificadores_locais(ambiente)
        if self.nome_consultado_remotamente == (pipeline_id, ambiente):
            if self.identificadores_remotos is not None:
                identificadores.update(self.identificadores_remotos)
        caminho = cadastro.DIRETORIO_CONFIGURACOES / ambiente / f"{pipeline_id}.json"
        if pipeline_id in identificadores:
            self.identificador_sugerido = pipeline_id
            if caminho.exists():
                self.botao_usar_existente.configure(text="Usar existente")
                self.aviso_identificador.configure(
                    text=f"{pipeline_id} já existe em {ambiente}. Você pode carregar o cadastro salvo.",
                    text_color="#f0c36d",
                )
                self.botao_usar_existente.configure(state="normal")
            else:
                self.aviso_identificador.configure(
                    text=f"{pipeline_id} já existe no catálogo ou S3. Use o cadastro publicado se ele estiver no S3.",
                    text_color="#f0c36d",
                )
                if self.nome_consultado_remotamente == (pipeline_id, ambiente):
                    self.botao_usar_existente.configure(text="Importar do S3", state="normal")
                else:
                    self.botao_usar_existente.configure(state="disabled")
            return
        if self.nome_consultado_remotamente != (pipeline_id, ambiente):
            if len(pipeline_id) >= 3:
                if self.consulta_remota_falhou != (pipeline_id, ambiente):
                    self.verificar_identificador_remoto()
        semelhantes = get_close_matches(pipeline_id, sorted(identificadores), n=1, cutoff=0.65)
        if len(semelhantes) > 0:
            sugestao = semelhantes[0]
            self.identificador_sugerido = sugestao
            caminho_sugerido = cadastro.DIRETORIO_CONFIGURACOES / ambiente / f"{sugestao}.json"
            self.aviso_identificador.configure(
                text=f"Nome parecido encontrado: {sugestao}. Você poderá confirmar a criação de {pipeline_id} ao salvar.",
                text_color="#f0c36d",
            )
            if caminho_sugerido.exists():
                self.botao_usar_existente.configure(text="Usar existente")
                self.botao_usar_existente.configure(state="normal")
            else:
                if self.nome_consultado_remotamente == (pipeline_id, ambiente):
                    if self.identificadores_remotos is not None:
                        if sugestao in self.identificadores_remotos:
                            self.botao_usar_existente.configure(
                                text=f"Importar {sugestao}", state="normal",
                            )
                        else:
                            self.botao_usar_existente.configure(state="disabled")
                else:
                    self.botao_usar_existente.configure(state="disabled")
            return
        self.identificador_sugerido = None
        self.botao_usar_existente.configure(state="disabled")
        if self.nome_consultado_remotamente == (pipeline_id, ambiente):
            self.aviso_identificador.configure(
                text="Nome disponível no cadastro local e no S3.", text_color="#70d6a1"
            )
        else:
            self.aviso_identificador.configure(
                text="Nome não encontrado localmente. Use o botão para consultar também o S3.",
                text_color="gray70",
            )

    def verificar_identificador_remoto(self) -> None:
        pipeline_id = cadastro.normalizar_identificador(self.identificador.get())
        ambiente = self.ambiente.get()
        if pipeline_id == "":
            self.verificar_identificador_local()
            return
        self.aviso_identificador.configure(text="Consultando prefixos no S3...", text_color="gray70")
        threading.Thread(
            target=self.consultar_identificadores_remotos,
            args=(pipeline_id, ambiente), daemon=True,
        ).start()

    def consultar_identificadores_remotos(self, pipeline_id: str, ambiente: str) -> None:
        try:
            identificadores = cadastro.listar_identificadores(ambiente)
        except (BotoCoreError, ClientError, OSError, ProfileNotFound) as erro:
            self.janela.after(0, self.finalizar_consulta_remota, pipeline_id, ambiente, None, str(erro))
            return
        self.janela.after(0, self.finalizar_consulta_remota, pipeline_id, ambiente, identificadores, None)

    def finalizar_consulta_remota(
        self, pipeline_id: str, ambiente: str,
        identificadores: set[str] | None, erro: str | None,
    ) -> None:
        if pipeline_id != cadastro.normalizar_identificador(self.identificador.get()):
            return
        if ambiente != self.ambiente.get():
            return
        if erro is not None:
            self.consulta_remota_falhou = (pipeline_id, ambiente)
            self.verificar_identificador_local()
            self.aviso_identificador.configure(
                text="Não foi possível consultar o S3. Confira o perfil AWS e tente novamente.",
                text_color="#f0a050",
            )
            return
        self.identificadores_remotos = identificadores
        self.nome_consultado_remotamente = (pipeline_id, ambiente)
        self.consulta_remota_falhou = None
        self.verificar_identificador_local()

    def usar_existente(self) -> None:
        identificador = self.identificador_sugerido
        if identificador is None:
            return
        caminho = cadastro.DIRETORIO_CONFIGURACOES / self.ambiente.get() / f"{identificador}.json"
        if caminho.exists() is False:
            self.importar_configuracao_remota(identificador)
            return
        self.carregar_configuracao_existente(caminho)

    def importar_configuracao_remota(self, identificador: str) -> None:
        ambiente = self.ambiente.get()
        nome_digitado = cadastro.normalizar_identificador(self.identificador.get())
        consulta_valida = self.nome_consultado_remotamente == (nome_digitado, ambiente)
        identificador_encontrado = self.identificadores_remotos is not None
        if identificador_encontrado:
            identificador_encontrado = identificador in self.identificadores_remotos
        if consulta_valida is False or identificador_encontrado is False:
            messagebox.showerror(
                "Consulta necessária", "Verifique o identificador no S3 antes de importar.",
                parent=self.janela,
            )
            return
        confirmou = messagebox.askyesno(
            "Importar pipeline",
            f"Importar a configuração publicada de {identificador} em {ambiente} para este computador?",
            parent=self.janela,
        )
        if confirmou is False:
            return
        try:
            configuracao = cadastro.buscar_configuracao_remota(identificador, ambiente)
            caminho = cadastro.salvar_configuracao(configuracao, importar_existente=True)
        except (BotoCoreError, ClientError, FileExistsError, KeyError, OSError, ProfileNotFound, ValueError, RuntimeError) as erro:
            messagebox.showerror("Importação não concluída", str(erro), parent=self.janela)
            return
        self.carregar_configuracao_existente(caminho)

    def carregar_configuracao_existente(self, caminho: Path) -> None:
        configuracao = json.loads(caminho.read_text(encoding="utf-8"))
        self.preencher_formulario_configuracao(configuracao)
        self.configuracao_revisada = configuracao
        self.caminho_carregado = caminho
        self.caminho_revisado = caminho
        self.identificador_sugerido = configuracao["pipeline_id"]
        self.aviso_identificador.configure(
            text=f"Cadastro {configuracao['pipeline_id']} carregado. Revise as alterações antes de salvar.",
            text_color="#70d6a1",
        )
        self.botao_usar_existente.configure(text="Usar existente", state="normal")
        self.status.configure(text="Pipeline existente: configuração salva carregada")
        self.botao_salvar.configure(state="disabled")
        if self.origem_importada_invalida is not None:
            self.botao_publicar.configure(state="disabled")
            self.status.configure(text="Origem antiga inválida: escolha outro secret e descubra as tabelas")
        elif configuracao.get("execution_mode") == "INCREMENTAL" and len(configuracao.get("incremental_selection", [])) == 0:
            self.botao_publicar.configure(state="disabled")
            self.status.configure(text="Cadastro antigo: descubra e selecione tabelas antes de publicar")
        else:
            self.botao_publicar.configure(state="normal")
        self.resumo.configure(state="normal")
        self.resumo.delete("1.0", "end")
        resumo = json.dumps(resumo_publico(configuracao), ensure_ascii=False, indent=2)
        selecao_full = configuracao["full"].get("table_selection")
        if selecao_full is not None:
            excluidas = [tabela["name"] for tabela in configuracao["tables"] if tabela["name"] not in selecao_full]
            if len(excluidas) > 0:
                resumo += "\n\nTabelas fora do full: " + ", ".join(excluidas)
        self.resumo.insert("1.0", resumo)
        self.resumo.configure(state="disabled")
        self.atualizar_inventario()

    def preencher_formulario_configuracao(self, configuracao: dict) -> None:
        self.ambiente.set(configuracao["environment"])
        modo = configuracao["execution_mode"]
        resposta_incremental = "Não"
        if modo == "INCREMENTAL":
            resposta_incremental = "Sim"
        self.modo.set(resposta_incremental)
        self.atualizar_modo(resposta_incremental)
        intervalo = configuracao.get("schedule", {}).get("incremental_interval_minutes")
        if modo == "INCREMENTAL":
            for rotulo, minutos in FREQUENCIAS.items():
                if minutos == intervalo:
                    self.frequencia.set(rotulo)
                    break
            else:
                raise ValueError(f"Frequência incremental não reconhecida: {intervalo} minutos.")

        regiao = configuracao["aws_region"]
        regioes_disponiveis = list(self.regiao.cget("values"))
        if regiao not in regioes_disponiveis:
            regioes_disponiveis.append(regiao)
            self.regiao.configure(values=regioes_disponiveis)
        self.regiao.set(regiao)
        self.atualizar_regiao(regiao)

        origem = configuracao["source"]
        nome_secret = origem["secret_name"]
        regiao_secret = origem["secret_region"]
        chave_origem = f"{regiao_secret}:{nome_secret}"
        self.origem_importada_invalida = None
        if chave_origem in self.origens:
            self.origem_selecionada = chave_origem
        else:
            self.origem_importada_invalida = chave_origem
        self.atualizar_rotulo_schema()
        fuso_salvo = origem.get("timezone")
        if fuso_salvo is None and origem.get("timestamps_utc_confirmed") is True:
            fuso_salvo = "UTC"
        self.fuso_origem.set("Escolha...")
        for rotulo, fuso in FUSOS_ORIGEM.items():
            if fuso == fuso_salvo:
                self.fuso_origem.set(rotulo)
                break
        if self.origem_importada_invalida is not None:
            self.aviso_origem.configure(
                text=f"Origem {chave_origem} inválida. Escolha um secret validado e descubra as tabelas novamente.",
                text_color="#f0a050",
            )
        else:
            self.aviso_origem.configure(
                text=f"Selecionado: {nome_secret} ({regiao_secret})",
                text_color="#70d6a1",
            )
        self.desenhar_arvore_origens()

        configuracao.get("infrastructure", {})
        destino = configuracao["destination"]
        self.selecao_full_salva = configuracao.get("full", {}).get("table_selection")
        self.particoes_jdbc = configuracao.get("full", {}).get("jdbc_partitions", 2)
        self.worker_full.set(configuracao.get("full", {}).get("worker_type", "G.1X"))
        for campo, valor in (
            (self.identificador, configuracao["pipeline_id"]),
            (self.schema, origem["schema"]),
            (self.dataset_raw, destino["raw_dataset"]),
            (self.dataset_temp, destino["temp_dataset"]),
            (self.margem_full, str(configuracao.get("full", {}).get("row_count_tolerance_percent", 0.1)).replace(".", ",")),
            (self.paralelismo_full, str(configuracao.get("full", {}).get("max_parallel_tables", 8))),
            (self.timeout_full, str(configuracao.get("full", {}).get("timeout_minutes", 120))),
        ):
            campo.delete(0, "end")
            campo.insert(0, valor)
        self.tabelas_descobertas = configuracao.get("tables", [])
        self.chave_descoberta = (regiao_secret, nome_secret, origem["schema"])
        if self.origem_importada_invalida is not None:
            self.tabelas_descobertas = []
            self.chave_descoberta = None
        escolhas = {
            escolha["name"]: escolha
            for escolha in configuracao.get("incremental_selection", [])
        }
        if self.origem_importada_invalida is not None:
            escolhas = {}
        self.mostrar_tabelas(escolhas)
        if modo == "INCREMENTAL" and len(escolhas) == 0:
            self.aviso_descoberta.configure(
                text="Configuração antiga: descubra e selecione as tabelas antes de publicar novamente.",
                text_color="#f0a050",
            )
        self.verificar_identificador_local()

    def criar_configuracao(self) -> dict:
        paralelismo = self.paralelismo_full.get().strip()
        timeout = self.timeout_full.get().strip()
        if len(paralelismo) != 1 or paralelismo not in "12345678":
            raise ValueError("Informe entre 1 e 8 tabelas simultâneas no full.")
        if timeout.isascii() is False or timeout.isdigit() is False or int(timeout) < 1 or int(timeout) > 240:
            raise ValueError("Informe timeout entre 1 e 240 minutos.")
        try:
            margem = float(self.margem_full.get().strip().replace(",", "."))
        except ValueError:
            raise ValueError("Informe uma margem percentual entre 0 e 100.")
        if 0 <= margem <= 100:
            pass
        else:
            raise ValueError("Informe uma margem percentual entre 0 e 100.")
        if self.origem_importada_invalida is not None:
            raise ValueError("Origem antiga inválida. Escolha um secret validado e descubra as tabelas novamente.")
        pipeline_id = cadastro.normalizar_identificador(self.identificador.get())
        ambiente = self.ambiente.get()
        resposta_incremental = self.modo.get()
        if resposta_incremental == "Escolha...":
            raise ValueError("Responda obrigatoriamente se executará incremental.")
        modo = "FULL"
        if resposta_incremental == "Sim":
            modo = "INCREMENTAL"
            frequencia = FREQUENCIAS[self.frequencia.get()]
        else:
            frequencia = None
        regiao = self.regiao.get()
        if regiao == "Outra região":
            regiao = self.regiao_codigo.get().strip()
        infraestrutura = rede(regiao)
        origem = self.origens[self.origem_selecionada]
        if origem.get("connection_verified") is not True:
            raise ValueError("Escolha uma origem com conexão validada no AWS Secrets Manager.")
        nome_origem = origem["secret_name"]
        if origem["type"] not in {"postgres", "mysql"}:
            raise ValueError("O piloto aceita apenas secrets de PostgreSQL e MySQL.")
        fuso = FUSOS_ORIGEM.get(self.fuso_origem.get())
        if fuso is None:
            raise ValueError("Escolha UTC ou Brasília para as datas sem fuso da origem.")
        schema = cadastro.resolver_schema(self.schema.get(), origem["schemas"])
        configuracao = cadastro.montar_configuracao(
            pipeline_id, ambiente, modo, frequencia, regiao, infraestrutura,
            nome_origem, origem, schema, self.dataset_raw.get().strip(), self.dataset_temp.get().strip(),
        )
        configuracao["full"]["row_count_tolerance_percent"] = margem
        configuracao["full"]["jdbc_partitions"] = self.particoes_jdbc
        configuracao["full"]["max_parallel_tables"] = int(paralelismo)
        configuracao["full"]["worker_type"] = self.worker_full.get()
        configuracao["full"]["timeout_minutes"] = int(timeout)
        if len(self.tabelas_descobertas) == 0:
            raise ValueError("Descubra as tabelas da origem antes de escolher o full.")
        if self.selecao_full_salva is not None:
            ausentes = set(self.selecao_full_salva) - {tabela["name"] for tabela in self.tabelas_descobertas}
            if len(ausentes) > 0:
                raise ValueError("Tabelas selecionadas para o full não constam no cadastro: " + ", ".join(sorted(ausentes)))
        selecionadas = [nome for nome, marcado in self.linhas_full.items() if marcado.get()]
        if len(selecionadas) == 0:
            raise ValueError("Selecione pelo menos uma tabela para o full.")
        if self.selecao_full_salva is None and len(selecionadas) == len(self.tabelas_descobertas):
            configuracao["full"]["table_selection"] = None
        else:
            configuracao["full"]["table_selection"] = selecionadas
        configuracao["source"]["timezone"] = fuso
        if origem["type"] == "mysql":
            chave_atual = (origem["secret_region"], origem["secret_name"], schema)
            if self.chave_descoberta != chave_atual:
                raise ValueError("Descubra as tabelas MySQL e revise as colunas tinyint(1).")
        if modo == "INCREMENTAL":
            chave_atual = (origem["secret_region"], origem["secret_name"], schema)
            if self.chave_descoberta != chave_atual:
                raise ValueError("Descubra as tabelas da origem e do schema selecionados.")
            selecao = list(getattr(self, "selecoes_sem_leitura", {}).values())
            for tabela in self.tabelas_descobertas:
                linha = self.linhas_tabelas.get(tabela["name"])
                if linha is None or linha[0].get() is False:
                    continue
                coluna = linha[1].get()
                capacidade = "INSERT_ONLY"
                if tipo_coluna_temporal(coluna) == "ATUALIZACAO":
                    capacidade = "INSERT_UPDATE"
                selecao.append({
                    "name": tabela["name"],
                    "primary_key": tabela["primary_key"],
                    "watermark_column": coluna,
                    "incremental_capability": capacidade,
                })
            configuracao["incremental_selection"] = selecao
        configuracao["tables"] = validar_e_aplicar_selecao(configuracao, self.tabelas_descobertas)
        return configuracao

    def revisar(self) -> None:
        pipeline_id = cadastro.normalizar_identificador(self.identificador.get())
        ambiente = self.ambiente.get()
        caminho_existente = cadastro.DIRETORIO_CONFIGURACOES / ambiente / f"{pipeline_id}.json"
        if caminho_existente.exists() and self.caminho_carregado != caminho_existente:
            confirmou = messagebox.askyesno(
                "Atualizar pipeline existente",
                f"Já existe um cadastro local para {pipeline_id}.\n\n"
                "Deseja revisar as alterações do formulário para atualizar esse cadastro?\n"
                "As tabelas selecionadas serão mantidas.",
                parent=self.janela,
            )
            if confirmou is False:
                return
            self.caminho_carregado = caminho_existente
        if caminho_existente.exists() is False and self.nome_consultado_remotamente == (pipeline_id, ambiente):
            if self.identificadores_remotos is not None and pipeline_id in self.identificadores_remotos:
                messagebox.showerror(
                    "Pipeline existente",
                    "Esse identificador já existe no S3. Use Importar do S3 para carregar a configuração publicada.",
                    parent=self.janela,
                )
                return
        try:
            configuracao = self.criar_configuracao()
        except (KeyError, ValueError) as erro:
            messagebox.showerror("Cadastro inválido", str(erro), parent=self.janela)
            return
        self.configuracao_revisada = configuracao
        if caminho_existente.exists():
            self.caminho_revisado = caminho_existente
        else:
            self.caminho_revisado = None
        self.status.configure(text="Revise o JSON e salve o cadastro")
        self.botao_salvar.configure(state="normal")
        self.botao_publicar.configure(state="disabled")
        self.resumo.configure(state="normal")
        self.resumo.delete("1.0", "end")
        self.resumo.insert("1.0", json.dumps(resumo_publico(configuracao), ensure_ascii=False, indent=2))
        self.resumo.configure(state="disabled")

    def salvar(self) -> None:
        try:
            configuracao = self.criar_configuracao()
            if configuracao != self.configuracao_revisada:
                raise ValueError("Os parâmetros mudaram desde a revisão. Clique em Revisar novamente.")
            pipeline_id = configuracao["pipeline_id"]
            ambiente = configuracao["environment"]
            caminho_existente = cadastro.DIRETORIO_CONFIGURACOES / ambiente / f"{pipeline_id}.json"
            if caminho_existente.exists():
                if self.caminho_revisado != caminho_existente:
                    raise ValueError("Carregue o cadastro existente antes de alterá-lo.")
                caminho = cadastro.atualizar_configuracao(configuracao)
                self.caminho_revisado = caminho
                self.botao_salvar.configure(state="disabled")
                self.botao_publicar.configure(state="normal")
                self.status.configure(text=f"Cadastro revisado: {caminho.name}")
                messagebox.showinfo("Cadastro salvo", f"Configuração atualizada em:\n{caminho}", parent=self.janela)
                return
            identificadores = cadastro.listar_identificadores(ambiente)
            if pipeline_id in identificadores:
                raise FileExistsError("O identificador já existe localmente ou no S3. Revise antes de salvar.")
            semelhantes = get_close_matches(pipeline_id, sorted(identificadores), n=1, cutoff=0.65)
            if len(semelhantes) > 0:
                confirmou = messagebox.askyesno(
                    "Confirmar novo pipeline",
                    f"Já existe um pipeline com nome parecido: {semelhantes[0]}.\n\n"
                    f"Tem certeza de que deseja criar um NOVO pipeline chamado {pipeline_id}?\n\n"
                    "Sim: criar o novo pipeline. Não: voltar ao cadastro.",
                    parent=self.janela,
                )
                if confirmou is False:
                    return
            caminho = cadastro.salvar_configuracao(configuracao)
        except (BotoCoreError, ClientError, FileExistsError, KeyError, OSError, ProfileNotFound, ValueError) as erro:
            messagebox.showerror("Cadastro não salvo", str(erro), parent=self.janela)
            return
        self.caminho_revisado = caminho
        self.botao_salvar.configure(state="disabled")
        self.botao_publicar.configure(state="normal")
        self.status.configure(text=f"Cadastro salvo: {caminho.name}")
        messagebox.showinfo("Cadastro salvo", f"Configuração salva em:\n{caminho}", parent=self.janela)

    def iniciar_previa_producao(self) -> None:
        if self.caminho_revisado is None or self.caminho_revisado.exists() is False:
            messagebox.showerror("Prévia", "Revise e salve o cadastro antes de consultar a produção.", parent=self.janela)
            return
        configuracao = json.loads(self.caminho_revisado.read_text(encoding="utf-8"))
        if configuracao["environment"] != "prod":
            messagebox.showerror("Prévia", "Selecione o ambiente prod para esta consulta.", parent=self.janela)
            return
        self.previa_troca = None
        self.botao_pausar_legado.configure(state="disabled")
        self.botao_previa_producao.configure(state="disabled")
        self.status.configure(text="Consultando dataset e integrações antigas...")
        threading.Thread(target=self.consultar_previa_producao, args=(configuracao,), daemon=True).start()

    def consultar_previa_producao(self, configuracao: dict) -> None:
        try:
            sessao = boto3.Session(region_name=configuracao["aws_region"])
            conta = sessao.client("sts").get_caller_identity()["Account"]
            validar_conta_aws(conta, "A conta AWS ativa não corresponde à conta permitida.")
            segredo_origem = publicador.buscar_secret_json(sessao, configuracao["source"]["secret_name"], configuracao["source"]["secret_region"])
            tabelas = publicador.descobrir_tabelas_origem(configuracao, segredo_origem)
            segredo_bq = publicador.buscar_secret_json(sessao, configuracao["bigquery"]["credentials_secret"], configuracao["bigquery"]["credentials_secret_region"])
            localizacao = configuracao["destination"]["location"]
            cliente = bigquery.Client(project=configuracao["destination"]["project"], credentials=publicador.criar_credencial_bigquery(segredo_bq), location=localizacao)
            destino = previa_producao.prever_destino(cliente, configuracao, tabelas)
            pesquisa = descoberta_legado.procurar_dataset(Path.home(), configuracao["destination"]["raw_dataset"])
            inventarios = []
            for regiao in self.regioes:
                inventarios.append(descoberta_legado.inventariar_aws(sessao, regiao, pesquisa["dataset"], pesquisa, configuracao["aws_region"]))
        except Exception as erro:
            mensagem = f"A consulta não terminou: {type(erro).__name__}. Confira a conexão, o dataset e as permissões AWS."
            self.janela.after(0, self.finalizar_previa_producao, mensagem, None)
            return
        linhas = [f"Dataset RAW: {destino['dataset']}", "", "Tabelas da origem:"]
        if destino["dataset_exists"] is False:
            linhas.insert(1, f"Dataset inexistente: será criado na publicação, na localização {localizacao}.")
        for tabela in destino["tables"]:
            estado = "será criada"
            if tabela["exists"]:
                estado = "poderá ser substituída"
            if tabela["readable"] is False:
                estado = "sem leitura; será ignorada"
            linhas.append(f"- {tabela['name']}: {estado}")
            for diferenca in tabela["type_changes"]:
                linhas.append(f"  {diferenca['column']}: {diferenca['current']} → {diferenca['source']}")
        linhas.append("\nReferências locais:")
        for arquivo in pesquisa["files"]:
            linhas.append(f"- {arquivo['path']}: linhas {arquivo['lines']}")
        for falha in pesquisa["errors"]:
            linhas.append(f"- Pesquisa incompleta: {falha['path']} ({falha['reason']})")
        for inventario in inventarios:
            linhas.append(f"\nAWS {inventario['region']}:")
            for recurso in inventario["resources"]:
                linhas.append(f"- {recurso['type']} {recurso['name']}: {recurso['evidence']}")
            for gatilho in inventario["triggers"]:
                linhas.append(f"- Gatilho {gatilho['name']}: {gatilho['state']}; destinos {gatilho['targets']}; compartilhado={gatilho['shared']}")
            linhas.extend(f"- Limitação: {texto}" for texto in inventario["limitations"])
        previa = {"configuration": configuracao, "search": pesquisa, "inventories": inventarios}
        self.janela.after(0, self.finalizar_previa_producao, "\n".join(linhas), previa)

    def finalizar_previa_producao(self, mensagem: str, previa: dict | None = None) -> None:
        self.botao_previa_producao.configure(state="normal")
        self.status.configure(text="Prévia consultada; confira os resultados antes de publicar")
        self.previa_troca = previa
        if previa is not None:
            self.botao_pausar_legado.configure(state="normal")
        self.resumo.configure(state="normal")
        self.resumo.delete("1.0", "end")
        self.resumo.insert("1.0", mensagem)
        self.resumo.configure(state="disabled")

    def confirmar_pausa_legado(self) -> None:
        previa = self.previa_troca
        if previa is None or self.caminho_revisado is None:
            return
        configuracao_atual = json.loads(self.caminho_revisado.read_text(encoding="utf-8"))
        if configuracao_atual != previa["configuration"]:
            messagebox.showerror("Prévia desatualizada", "O cadastro mudou. Consulte a prévia novamente.", parent=self.janela)
            return
        problemas = list(previa["search"]["errors"])
        gatilhos = []
        for inventario in previa["inventories"]:
            problemas.extend(inventario["limitations"])
            for gatilho in inventario["triggers"]:
                if gatilho["shared"]:
                    problemas.append(f"Gatilho compartilhado: {gatilho['name']}")
                gatilhos.append(gatilho)
        if len(problemas) > 0:
            messagebox.showerror("Revisão necessária", "A pesquisa está incompleta ou há gatilhos compartilhados. Confira a prévia antes de pausar.", parent=self.janela)
            return
        if len(gatilhos) == 0:
            messagebox.showinfo("Nenhum gatilho", "Nenhum gatilho foi identificado na prévia.", parent=self.janela)
            return
        detalhes = "\n".join(f"- {gatilho['name']} ({gatilho['region']}, {gatilho['state']})" for gatilho in gatilhos)
        confirmou = messagebox.askyesno("Pausar gatilhos antigos", f"Pausar os gatilhos abaixo que estiverem ativos?\n\n{detalhes}\n\nAs execuções já iniciadas continuam em andamento.", parent=self.janela)
        if confirmou is False:
            return
        self.botao_pausar_legado.configure(state="disabled")
        self.botao_publicar.configure(state="disabled")
        self.status.configure(text="Pausando gatilhos e aguardando jobs Glue antigos...")
        threading.Thread(target=self.pausar_legado, args=(previa,), daemon=True).start()

    def pausar_legado(self, previa: dict) -> None:
        diario = None
        try:
            configuracao = previa["configuration"]
            sessao = boto3.Session(region_name=configuracao["aws_region"])
            pesquisa = descoberta_legado.procurar_dataset(Path.home(), configuracao["destination"]["raw_dataset"])
            inventarios = []
            for regiao in self.regioes:
                inventarios.append(descoberta_legado.inventariar_aws(sessao, regiao, pesquisa["dataset"], pesquisa, configuracao["aws_region"]))
            if pesquisa["errors"] or pesquisa["files"] != previa["search"]["files"] or inventarios != previa["inventories"]:
                raise RuntimeError("A descoberta mudou desde a prévia; consulte novamente.")
            gatilhos = [gatilho for inventario in inventarios for gatilho in inventario["triggers"]]
            instante = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
            diario = cadastro.DIRETORIO_ESTADO / "trocas" / f"{configuracao['pipeline_id']}-{instante}.json"
            troca_producao.pausar_gatilhos(sessao, gatilhos, diario)
            recursos = [recurso for inventario in inventarios for recurso in inventario["resources"]]
            troca_producao.aguardar_glues_antigos(sessao, recursos)
        except Exception as erro:
            diario_existente = None
            if diario is not None and diario.exists():
                diario_existente = diario
            self.janela.after(0, self.finalizar_pausa_legado, diario_existente, f"Pausa interrompida: {type(erro).__name__}: {erro}. Confira o registro antes de prosseguir.")
            return
        self.janela.after(0, self.finalizar_pausa_legado, diario, "Gatilhos pausados e jobs Glue antigos concluídos. Confira manualmente as execuções e filas das Lambdas antes de publicar.")

    def finalizar_pausa_legado(self, diario: Path | None, mensagem: str) -> None:
        self.diario_troca = diario
        self.status.configure(text=mensagem)
        self.registrar_linha("\n" + mensagem + "\n")
        if diario is not None:
            self.registrar_linha(f"Registro da pausa: {diario}\n")
        else:
            self.botao_pausar_legado.configure(state="normal")
        if mensagem.startswith("Gatilhos pausados") or diario is None:
            self.botao_publicar.configure(state="normal")

    def publicar(self) -> None:
        if self.caminho_revisado is None or self.publicando:
            return
        if self.caminho_revisado.exists() is False:
            messagebox.showerror("Arquivo ausente", "A configuração salva não foi encontrada.", parent=self.janela)
            return
        try:
            configuracao_atual = self.criar_configuracao()
            configuracao_salva = json.loads(self.caminho_revisado.read_text(encoding="utf-8"))
            for campo in (
                "pipeline_id", "environment", "execution_mode", "aws_region",
                "source", "destination", "schedule", "infrastructure", "incremental_selection",
            ):
                if configuracao_atual.get(campo) != configuracao_salva.get(campo):
                    raise ValueError("O formulário mudou. Revise e salve antes de publicar.")
        except (KeyError, ValueError) as erro:
            messagebox.showerror("Publicação bloqueada", str(erro), parent=self.janela)
            return
        if configuracao_salva["environment"] == "prod":
            resposta = self.escolher_modo_publicacao_producao(configuracao_salva)
        else:
            resposta = messagebox.askyesnocancel(
                "Confirmar deploy",
                f"Publicar os recursos de {self.caminho_revisado.stem} na AWS?\n\nSim: publicar e executar full agora.\nNão: publicar sem full.\nCancelar: não publicar.",
                parent=self.janela,
            )
        if resposta is None:
            return
        if resposta:
            opcao_full = "sim"
        else:
            opcao_full = "nao"
        self.publicando = True
        self.ultimo_erro_publicacao = None
        diretorio_logs = cadastro.DIRETORIO_ESTADO / "logs"
        diretorio_logs.mkdir(parents=True, exist_ok=True)
        horario = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        self.caminho_log_publicacao = diretorio_logs / f"{self.caminho_revisado.stem}_{horario}.log"
        self.botao_publicar.configure(state="disabled")
        self.status.configure(text="Publicação em andamento")
        self.resumo.configure(state="normal")
        self.resumo.delete("1.0", "end")
        self.resumo.insert("1.0", f"Publicando {self.caminho_revisado.name}...\n")
        self.resumo.insert("end", f"Log salvo em: {self.caminho_log_publicacao}\n\n")
        self.resumo.configure(state="disabled")
        caminho = self.caminho_revisado
        threading.Thread(
            target=self.executar_publicacao, args=(caminho, opcao_full), daemon=True
        ).start()

    def escolher_modo_publicacao_producao(self, configuracao: dict) -> bool | None:
        destino = configuracao["destination"]
        janela = ctk.CTkToplevel(self.janela)
        janela.title("Publicar em produção")
        janela.geometry("680x360")
        janela.transient(self.janela)
        janela.resizable(False, False)
        escolha = {"valor": None}
        mensagem = (
            f"Pipeline: {configuracao['pipeline_id']}\n"
            f"Dataset RAW: {destino['project']}.{destino['raw_dataset']}\n\n"
            "Com full: atualiza os recursos e executa a carga completa, que pode substituir as tabelas RAW.\n\n"
            "Sem full: atualiza os recursos e executa um ciclo incremental de validação, se habilitado. "
            "Algumas alterações exigem full e serão bloqueadas com o motivo informado.\n\n"
            "Use a prévia para verificar os gatilhos antigos e suas execuções antes de continuar."
        )
        ctk.CTkLabel(janela, text=mensagem, justify="left", anchor="w", wraplength=600).pack(padx=24, pady=20)
        botoes = ctk.CTkFrame(janela, fg_color="transparent")
        botoes.pack(padx=20, pady=(0, 20))

        def escolher(valor: bool | None) -> None:
            escolha["valor"] = valor
            janela.destroy()

        ctk.CTkButton(botoes, text="Publicar com full", command=lambda: escolher(True)).pack(side="left", padx=5)
        ctk.CTkButton(botoes, text="Publicar sem full", command=lambda: escolher(False)).pack(side="left", padx=5)
        ctk.CTkButton(botoes, text="Cancelar", command=lambda: escolher(None)).pack(side="left", padx=5)
        janela.protocol("WM_DELETE_WINDOW", lambda: escolher(None))
        janela.update_idletasks()
        janela.grab_set()
        self.janela.wait_window(janela)
        return escolha["valor"]

    def executar_publicacao(
        self, caminho: Path, opcao_full: str, adotar_existentes: bool = False,
        recuperar_tentativa: bool = False,
        substituir_tentativa: bool = False,
    ) -> None:
        try:
            processo = subprocess.Popen(
                comando_publicacao(
                    cadastro.DIRETORIO_PROJETO, caminho, opcao_full,
                    adotar_existentes, recuperar_tentativa, substituir_tentativa,
                ),
                cwd=cadastro.DIRETORIO_PROJETO,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                bufsize=1,
            )
            avisos_publicacao = set()
            previa_adocao = None
            tentativa_pendente = None
            if processo.stdout is not None:
                for linha in processo.stdout:
                    if ": WARNING —" in linha:
                        if "Sem permissão de leitura" in linha:
                            avisos_publicacao.add("falta de permissão de leitura")
                        elif "Origem vazia" in linha:
                            avisos_publicacao.add("origem vazia")
                        else:
                            avisos_publicacao.add("outros avisos")
                    if linha.startswith("BIFROST_ADOPTION_REQUIRED:"):
                        conteudo_previa = linha.split(":", 1)[1].strip()
                        previa_adocao = json.loads(conteudo_previa)
                    if linha.startswith("BIFROST_RECOVERY_REQUIRED:"):
                        tentativa_pendente = json.loads(linha.split(":", 1)[1].strip())
                    self.janela.after(0, self.registrar_linha, linha)
            codigo_saida = processo.wait()
            if codigo_saida == 3 and tentativa_pendente is not None:
                self.janela.after(0, self.confirmar_recuperacao_tentativa, caminho, opcao_full, tentativa_pendente)
                return
            if codigo_saida == 2 and previa_adocao is not None:
                self.janela.after(
                    0, self.confirmar_adocao_recursos,
                    caminho, opcao_full, previa_adocao,
                )
                return
            if codigo_saida == 0:
                mensagem = "Publicação concluída. Confira o resultado acima."
                if len(avisos_publicacao) > 0:
                    descricao = ", ".join(sorted(avisos_publicacao))
                    mensagem = f"Publicação concluída com avisos: {descricao}. Confira os detalhes acima."
            else:
                mensagem = f"Publicação falhou (código {codigo_saida}). Confira o resultado acima."
                mensagem += self.restaurar_legado_apos_falha(caminho)
        except OSError as erro:
            mensagem = f"Não foi possível iniciar o publicador: {erro}"
            mensagem += self.restaurar_legado_apos_falha(caminho)
        self.janela.after(0, self.finalizar_publicacao, mensagem)

    def confirmar_recuperacao_tentativa(self, caminho: Path, opcao_full: str, tentativa: dict) -> None:
        if tentativa.get("status") not in {"FAILED", "STARTED", "RUNNING", "RECOVERING"}:
            self.finalizar_publicacao("Publicação falhou: tentativa anterior precisa de revisão antes da recuperação.")
            return
        acao = "Restaurar a última release válida"
        if tentativa.get("previous_release_id") is None:
            if tentativa.get("first_owned") is not True:
                acao = "Não é possível restaurar: propriedade dos recursos anteriores não comprovada"
            else:
                acao = "Remover os recursos individuais criados na primeira tentativa"
        mensagem = (
            f"Pipeline: {tentativa.get('pipeline_id')}\n"
            f"Etapa anterior: {tentativa.get('stage')}\n"
            f"Estado: {tentativa.get('status')}\n"
            f"Release anterior: {tentativa.get('previous_release_id')}\n\n"
            f"{acao} e tentar publicar novamente? "
            "Uma tentativa em andamento só poderá ser recuperada após ficar sem atividade por cinco minutos. "
            "A restauração da infraestrutura não desfaz dados já gravados na RAW."
        )
        escolha = messagebox.askyesnocancel(
            "Recuperar publicação",
            mensagem + "\n\nSim: restaurar e publicar. Não: publicar sem restaurar, após verificar execuções e locks. Cancelar: não publicar.",
            parent=self.janela,
        )
        if escolha is None:
            self.finalizar_publicacao("Recuperação cancelada; a tentativa continua pendente.")
            return
        if escolha is True:
            if tentativa.get("previous_release_id") is None and tentativa.get("first_owned") is not True:
                self.finalizar_publicacao("Restauração bloqueada: propriedade dos recursos anteriores não comprovada.")
                return
            threading.Thread(target=self.executar_publicacao, args=(caminho, opcao_full, False, True, False), daemon=True).start()
        else:
            threading.Thread(target=self.executar_publicacao, args=(caminho, opcao_full, False, False, True), daemon=True).start()

    def restaurar_legado_apos_falha(self, caminho: Path) -> str:
        diario = getattr(self, "diario_troca", None)
        previa = getattr(self, "previa_troca", None)
        if diario is None or previa is None:
            return ""
        try:
            registro = json.loads(diario.read_text(encoding="utf-8"))
            configuracao = json.loads(caminho.read_text(encoding="utf-8"))
            if registro.get("status") != "PAUSED" or configuracao != previa["configuration"]:
                return ""
            sessao = boto3.Session(region_name=configuracao["aws_region"])
            conta_ativa = sessao.client("sts").get_caller_identity()["Account"]
            validar_conta_aws(conta_ativa, "A conta AWS ativa não corresponde à conta permitida para a troca.")
            from bifrost.motor.gerenciamento_implantacao_aws.remover import marcar_pipeline_desabilitado
            marcar_pipeline_desabilitado(configuracao)
            troca_producao.conferir_escritas_bifrost(sessao, configuracao)
            troca_producao.restaurar_gatilhos(sessao, diario, True)
        except Exception as erro:
            return f" Gatilhos antigos permanecem pausados; recuperação precisa de revisão ({type(erro).__name__}). Registro: {diario}."
        return " Gatilhos anteriormente ativos foram reativados. Tabelas já substituídas pelo full não foram revertidas."

    def confirmar_adocao_recursos(
        self, caminho: Path, opcao_full: str, previa: dict,
    ) -> None:
        nomes_recursos = []
        for recurso in previa["to_import"]:
            nomes_recursos.append(f"• {recurso['name']} — {recurso['id']}")
        nomes_artefatos = []
        for nome in previa["artifacts_to_create"]:
            nomes_artefatos.append(f"• {nome}")
        detalhes = "\n".join(nomes_recursos)
        if len(nomes_artefatos) > 0:
            detalhes += "\n\nArtefatos S3 que serão criados:\n" + "\n".join(nomes_artefatos)
        if detalhes == "":
            detalhes = "O estado será conferido e sincronizado com os recursos atuais."
        mensagem = (
            f"O estado Terraform de {previa['pipeline_id']} está ausente ou incompleto.\n\n"
            f"Conta: {previa['account']}\nRegião: {previa['region']}\n\n"
            f"Recursos que serão adotados:\n{detalhes}\n\n"
            "O Bifrost importará esses recursos e revisará um plano antes de publicar. "
            "Recursos de outro pipeline ou planos com exclusão/substituição serão bloqueados.\n\n"
            "O histórico antigo de rollback foi apagado. Esta publicação ficará sem versão anterior; "
            "o rollback para ela estará disponível depois de uma publicação futura.\n\n"
            "Deseja adotar os recursos e continuar a publicação?"
        )
        confirmou = messagebox.askyesno(
            "Confirmar recuperação do Terraform", mensagem, parent=self.janela,
        )
        if confirmou is False:
            threading.Thread(target=self.cancelar_adocao, args=(caminho,), daemon=True).start()
            return
        self.registrar_linha("\nConfirmação recebida. Revalidando e importando os recursos existentes...\n")
        threading.Thread(
            target=self.executar_publicacao,
            args=(caminho, opcao_full, True), daemon=True,
        ).start()

    def cancelar_adocao(self, caminho: Path) -> None:
        mensagem = "Adoção cancelada; nenhuma publicação foi iniciada."
        mensagem += self.restaurar_legado_apos_falha(caminho)
        self.janela.after(0, self.finalizar_publicacao, mensagem)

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

    def registrar_linha(self, linha: str) -> None:
        linha = PADRAO_ANSI.sub("", linha)
        if self.caminho_log_publicacao is not None:
            with self.caminho_log_publicacao.open("a", encoding="utf-8") as arquivo_log:
                arquivo_log.write(linha)
        if linha.startswith(("FULL: ERROR", "FULL: PARTIAL_SUCCESS", "FULL: FAILED", "INCREMENTAL: ERROR")):
            self.ultimo_erro_publicacao = linha.strip()
        elif linha.startswith(("DEPLOY: BLOCKED", "DEPLOY: FAILED_VALIDATION")) and self.ultimo_erro_publicacao is None:
            self.ultimo_erro_publicacao = linha.strip()
        self.resumo.configure(state="normal")
        self.resumo.insert("end", linha)
        self.resumo.see("end")
        self.resumo.configure(state="disabled")

    def finalizar_publicacao(self, mensagem: str) -> None:
        self.publicando = False
        self.botao_publicar.configure(state="normal")
        self.registrar_linha(f"\n{mensagem}\n")
        if mensagem.startswith("Publicação falhou"):
            if self.ultimo_erro_publicacao is not None:
                self.registrar_linha(f"CAUSA: {self.ultimo_erro_publicacao}\n")
            self.status.configure(text="Publicação falhou; confira a causa no painel")
            return
        self.status.configure(text=f"{mensagem} Log: {self.caminho_log_publicacao}")
        self.atualizar_inventario()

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

    def atualizar_ocorrencias(self) -> None:
        caminhos = ocorrencias.listar_pipelines(cadastro.DIRETORIO_CONFIGURACOES)
        self.caminhos_ocorrencias = {caminho.stem: caminho for caminho in caminhos}
        nomes = sorted(self.caminhos_ocorrencias)
        if len(nomes) == 0:
            self.pipeline_ocorrencias.configure(values=["Nenhum cadastro"])
            return
        atual = self.pipeline_ocorrencias.get()
        if atual not in nomes:
            if self.configuracao_revisada is not None:
                atual = self.configuracao_revisada["pipeline_id"]
            if atual not in nomes:
                atual = nomes[0]
        self.pipeline_ocorrencias.configure(values=nomes)
        self.pipeline_ocorrencias.set(atual)
        self.detalhe_ocorrencias.delete("1.0", "end")
        self.detalhe_ocorrencias.insert("end", "Consultando auditoria MySQL...")
        threading.Thread(
            target=self.consultar_ocorrencias, args=(self.caminhos_ocorrencias[atual],), daemon=True,
        ).start()

    def consultar_ocorrencias(self, caminho: Path) -> None:
        try:
            configuracao = ocorrencias.carregar_configuracao(caminho)
            registros = ocorrencias.listar_ocorrencias(configuracao)
            erro = None
        except Exception as excecao:
            configuracao = None
            registros = []
            erro = f"Não foi possível ler a auditoria: {type(excecao).__name__}: {excecao}"
        self.janela.after(0, self.mostrar_ocorrencias, caminho, configuracao, registros, erro)

    def mostrar_ocorrencias(self, caminho: Path, configuracao: dict | None,
                            registros: list[dict], erro: str | None) -> None:
        if self.pipeline_ocorrencias.get() != caminho.stem:
            return
        for componente in self.lista_ocorrencias.winfo_children():
            componente.destroy()
        self.ocorrencias_carregadas = registros
        self.configuracao_ocorrencias = configuracao
        nome_recurso = configuracao["pipeline_id"].replace("_", "-")
        ambiente_recurso = configuracao["environment"]
        self.detalhe_ocorrencias.delete("1.0", "end")
        if erro is not None:
            self.detalhe_ocorrencias.insert("end", erro)
            return
        if len(registros) == 0:
            self.detalhe_ocorrencias.insert("end", "Nenhuma execução encontrada na auditoria MySQL.")
            return
        for indice, registro in enumerate(registros):
            tabela = registro["table_name"] or "execução"
            estado = registro["table_status"] or registro["status"]
            recurso = f"bifrost-{nome_recurso}-full-{ambiente_recurso}"
            if registro["execution_mode"] != "FULL":
                recurso_extract = f"bifrost-{nome_recurso}-extract-incremental-{ambiente_recurso}"
                recurso_load = f"bifrost-{nome_recurso}-load-incremental-{ambiente_recurso}"
                if estado == "EXTRACTED":
                    recurso = recurso_extract
                elif estado in {"LOADED", "SUCCESS"}:
                    recurso = recurso_load
                else:
                    recurso = f"{recurso_extract} / {recurso_load}"
            linha = ctk.CTkFrame(self.lista_ocorrencias, fg_color="#222c37")
            linha.grid(row=indice, column=0, sticky="ew", pady=3)
            linha.grid_columnconfigure(0, weight=1)
            titulo = f"{registro['started_at']}  {recurso}  {tabela}  {estado}"
            ctk.CTkLabel(linha, text=titulo, anchor="w").grid(row=0, column=0, sticky="ew", padx=8)
            ctk.CTkButton(
                linha, text="Logs AWS", width=80,
                command=lambda item=registro: self.abrir_log_ocorrencia(item),
            ).grid(row=0, column=1, padx=5)
            if estado in {"EMPTY_SOURCE", "EMPTY_APPROVED"}:
                aprovado = bool(registro["allow_empty_full"])
                if aprovado:
                    estado_regra = "Aprovado"
                else:
                    estado_regra = "Não aprovado"
                ctk.CTkLabel(
                    linha, text=f"Regra atual: {estado_regra}", anchor="w",
                    text_color="#83d9c3",
                ).grid(row=1, column=0, sticky="ew", padx=8)
                acao = "Revogar aprovação"
                if aprovado is False:
                    acao = "Aprovar vazio"
                ctk.CTkButton(
                    linha, text=acao, width=120,
                    command=lambda item=registro, permitir=(aprovado is False):
                    self.confirmar_regra_vazio(item, permitir),
                ).grid(row=0, column=2, padx=5)
            if registro["table_error"]:
                ctk.CTkLabel(
                    linha, text=registro["table_error"], anchor="w", text_color="#ffbc73",
                ).grid(row=2, column=0, columnspan=3, sticky="ew", padx=8)

    def abrir_regras_incrementais(self) -> None:
        configuracao = getattr(self, "configuracao_ocorrencias", None)
        if configuracao is None:
            return
        def consultar():
            try:
                regras = ocorrencias.consultar_regras_incrementais(configuracao)
            except Exception as erro:
                self.janela.after(0, messagebox.showerror, "Consulta não concluída", str(erro))
                return
            self.janela.after(0, self.mostrar_regras_incrementais, configuracao, regras)
        threading.Thread(target=consultar, daemon=True).start()

    def mostrar_regras_incrementais(self, configuracao: dict, regras: list[dict]) -> None:
        janela = ctk.CTkToplevel(self.janela)
        janela.title("Regras incrementais — " + configuracao["pipeline_id"])
        janela.geometry("1000x650")
        ctk.CTkLabel(
            janela, text="Novas escolhas incrementais aguardam um full validado antes de processar. "
            "Sem PK: somente full. Aprovar somente full encerra os avisos.", wraplength=950,
        ).pack(padx=12, pady=12)
        lista = ctk.CTkScrollableFrame(janela)
        lista.pack(fill="both", expand=True, padx=12, pady=12)
        for regra in regras:
            linha = ctk.CTkFrame(lista)
            linha.pack(fill="x", pady=4)
            estado = regra["decision"]
            if estado == "INCREMENTAL" and regra["ready"] is False:
                estado += " (aguarda full)"
            ctk.CTkLabel(linha, text=regra["name"] + " | " + estado, width=370, anchor="w").pack(side="left", padx=8)
            colunas = regra["columns"]
            if len(colunas) == 0:
                colunas = ["Sem coluna temporal"]
            escolha = ctk.CTkOptionMenu(linha, values=colunas, width=160)
            escolha.pack(side="left", padx=4)
            if regra["watermark_column"] in colunas:
                escolha.set(regra["watermark_column"])
            ctk.CTkButton(
                linha, text="Somente full", width=110,
                command=lambda nome=regra["name"]: self.salvar_regra_incremental(configuracao, nome, "SOMENTE_FULL", None, janela),
            ).pack(side="left", padx=4)
            if regra["readable"] and len(regra["primary_key"]) > 0 and len(regra["columns"]) > 0:
                ctk.CTkButton(
                    linha, text="Incremental", width=110,
                    command=lambda nome=regra["name"], menu=escolha: self.salvar_regra_incremental(configuracao, nome, "INCREMENTAL", menu.get(), janela),
                ).pack(side="left", padx=4)

    def salvar_regra_incremental(self, configuracao: dict, tabela: str, decisao: str, coluna: str | None, janela) -> None:
        mensagem = f"{tabela}: registrar {decisao}?"
        if decisao == "INCREMENTAL":
            mensagem += f"\nWatermark: {coluna}. A ativação aguardará o próximo full validado."
        if messagebox.askyesno("Confirmar regra incremental", mensagem, parent=janela) is False:
            return
        def gravar():
            try:
                ocorrencias.alterar_regra_incremental(configuracao, tabela, decisao, coluna)
            except Exception as erro:
                self.janela.after(0, messagebox.showerror, "Regra não alterada", str(erro))
                return
            self.janela.after(0, janela.destroy)
            self.janela.after(0, self.abrir_regras_incrementais)
        threading.Thread(target=gravar, daemon=True).start()

    def confirmar_regra_vazio(self, registro: dict, permitir: bool) -> None:
        tabela = registro["table_name"]
        mensagem = f"Alterar regra de full vazio para {tabela}?"
        if permitir:
            mensagem += "\n\nO próximo full vazio poderá esvaziar a RAW desta tabela."
        if messagebox.askyesno("Regra de full vazio", mensagem, parent=self.janela) is False:
            return
        configuracao = self.configuracao_ocorrencias
        threading.Thread(
            target=self.gravar_regra_vazio, args=(configuracao, tabela, permitir), daemon=True,
        ).start()

    def gravar_regra_vazio(self, configuracao: dict, tabela: str, permitir: bool) -> None:
        try:
            motivo = "Aprovado pela interface após revisão de origem vazia"
            if permitir is False:
                motivo = "Aprovação revogada pela interface"
            ocorrencias.alterar_regra_vazio(configuracao, tabela, permitir, motivo)
        except Exception as erro:
            self.janela.after(
                0, messagebox.showerror, "Regra não alterada", str(erro),
            )
            return
        self.janela.after(0, self.atualizar_ocorrencias)

    def abrir_log_ocorrencia(self, registro: dict) -> None:
        self.detalhe_ocorrencias.delete("1.0", "end")
        self.detalhe_ocorrencias.insert("end", "Consultando CloudWatch...")
        threading.Thread(
            target=self.consultar_log_ocorrencia,
            args=(self.configuracao_ocorrencias, registro), daemon=True,
        ).start()

    def consultar_log_ocorrencia(self, configuracao: dict, registro: dict) -> None:
        try:
            detalhe = ocorrencias.consultar_log_aws(configuracao, registro)
        except Exception as erro:
            detalhe = f"Falha ao consultar CloudWatch: {type(erro).__name__}: {erro}"
        self.janela.after(0, self.mostrar_log_ocorrencia, detalhe)

    def mostrar_log_ocorrencia(self, detalhe: str) -> None:
        self.detalhe_ocorrencias.delete("1.0", "end")
        self.detalhe_ocorrencias.insert("end", detalhe)

    def prever_remocao(self) -> None:
        if self.publicando:
            return
        if self.caminho_revisado is None or self.caminho_revisado.exists() is False:
            messagebox.showerror(
                "Pipeline não carregado", "Carregue um cadastro existente antes da prévia.",
                parent=self.janela,
            )
            return
        self.iniciar_operacao_remocao(None)

    def atualizar_inventario(self) -> None:
        if self.caminho_revisado is None or self.publicando:
            return
        caminho = self.caminho_revisado
        for widget in self.inventario.winfo_children():
            widget.destroy()
        ctk.CTkLabel(self.inventario, text="Consultando recursos AWS...").grid(row=0, column=0, padx=8, pady=8)
        threading.Thread(target=self.consultar_inventario, args=(caminho,), daemon=True).start()

    def consultar_inventario(self, caminho: Path) -> None:
        try:
            configuracao = json.loads(caminho.read_text(encoding="utf-8"))
            sessao = conferir_conta(configuracao)
            recursos = consultar_inventario(sessao, configuracao)
            atual = versao_atual(sessao, configuracao)
            erro = None
        except (BotoCoreError, ClientError, OSError, ValueError, RuntimeError, KeyError) as falha:
            recursos = []
            atual = None
            erro = str(falha)
        self.janela.after(0, self.exibir_inventario, caminho, recursos, atual, erro)

    def exibir_grupo_inventario(self, titulo: str, recursos: list[dict], linha: int) -> int:
        ctk.CTkLabel(
            self.inventario, text=titulo, font=ctk.CTkFont(weight="bold"),
        ).grid(row=linha, column=0, columnspan=4, sticky="w", padx=8, pady=(6, 3))
        linha += 1
        for coluna, nome in enumerate(("Tipo", "Nome AWS", "Região", "Estado")):
            ctk.CTkLabel(self.inventario, text=nome, text_color="#83d9c3").grid(
                row=linha, column=coluna, sticky="w", padx=8,
            )
        linha += 1
        for recurso in recursos:
            tipo = NOMES_RECURSOS.get(recurso["type"], recurso["type"])
            nome = recurso["name"]
            if recurso["id"] != nome:
                nome += f"\n{recurso['id']}"
            valores = (tipo, nome, recurso["region"], recurso["status"])
            for coluna, valor in enumerate(valores):
                ctk.CTkLabel(
                    self.inventario, text=valor, anchor="w", justify="left", wraplength=550,
                ).grid(row=linha, column=coluna, sticky="w", padx=8, pady=4)
            linha += 1
        return linha

    def exibir_inventario(self, caminho: Path, recursos: list[dict], atual: dict | None, erro: str | None) -> None:
        if caminho != self.caminho_revisado:
            return
        for widget in self.inventario.winfo_children():
            widget.destroy()
        if erro is not None:
            ctk.CTkLabel(self.inventario, text=f"Consulta falhou: {erro}", text_color="#f0a0a0").grid(row=0, column=0, sticky="w", padx=8, pady=8)
            return
        recursos_pipeline = []
        for recurso in recursos:
            if recurso.get("ownership", "Pipeline") == "Pipeline":
                recursos_pipeline.append(recurso)
        if len(recursos_pipeline) == 0:
            ctk.CTkLabel(self.inventario, text="Nenhum recurso AWS publicado neste pipeline.").grid(row=0, column=0, sticky="w", padx=8, pady=8)
            return
        titulo = f"{len(recursos_pipeline)} recursos publicados"
        if atual is not None:
            titulo += f"  ·  Versão {atual['release_id']}"
        ctk.CTkLabel(self.inventario, text=titulo, font=ctk.CTkFont(weight="bold")).grid(row=0, column=0, columnspan=4, sticky="w", padx=8, pady=8)
        self.exibir_grupo_inventario("Recursos deste pipeline", recursos_pipeline, 1)

    def confirmar_remocao(self) -> None:
        if self.publicando or self.caminho_revisado is None:
            return
        if self.previa_configuracao != self.caminho_revisado:
            messagebox.showerror("Prévia necessária", "Atualize a prévia antes de remover.", parent=self.janela)
            return
        identificador = self.caminho_revisado.stem
        dialogo = ctk.CTkInputDialog(
            text=(f"Digite {identificador} para confirmar o rollback AWS.\n\n"
                  "A configuração e os watermarks serão restaurados da versão anterior, "
                  "quando houver retrato de controle. Sem esse retrato, será exigido novo full.\n\n"
                  "Datasets BigQuery, dados no S3 e registros de auditoria MySQL não serão apagados."),
            title="Confirmar rollback",
        )
        confirmacao = dialogo.get_input()
        if confirmacao != identificador:
            return
        self.iniciar_operacao_remocao(confirmacao)

    def iniciar_operacao_remocao(self, confirmar: str | None) -> None:
        self.publicando = True
        self.botao_previa.configure(state="disabled")
        self.botao_remover.configure(state="disabled")
        diretorio_logs = cadastro.DIRETORIO_ESTADO / "logs"
        diretorio_logs.mkdir(parents=True, exist_ok=True)
        horario = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        self.caminho_log_operacao = diretorio_logs / f"rollback_{self.caminho_revisado.stem}_{horario}.log"
        self.log_operacoes.configure(state="normal")
        self.log_operacoes.delete("1.0", "end")
        self.log_operacoes.insert("1.0", f"Log salvo em: {self.caminho_log_operacao}\n\n")
        self.log_operacoes.configure(state="disabled")
        threading.Thread(
            target=self.executar_operacao_remocao,
            args=(self.caminho_revisado, confirmar), daemon=True,
        ).start()

    def executar_operacao_remocao(self, caminho: Path, confirmar: str | None) -> None:
        try:
            processo = subprocess.Popen(
                comando_rollback(cadastro.DIRETORIO_PROJETO, caminho, confirmar),
                cwd=cadastro.DIRETORIO_PROJETO,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1,
            )
            if processo.stdout is not None:
                for linha in processo.stdout:
                    self.janela.after(0, self.registrar_linha_operacao, linha)
            codigo_saida = processo.wait()
        except OSError as erro:
            codigo_saida = 1
            self.janela.after(0, self.registrar_linha_operacao, f"Erro ao iniciar: {erro}\n")
        self.janela.after(0, self.finalizar_operacao_remocao, caminho, confirmar, codigo_saida)

    def registrar_linha_operacao(self, linha: str) -> None:
        linha = PADRAO_ANSI.sub("", linha)
        if self.caminho_log_operacao is not None:
            with self.caminho_log_operacao.open("a", encoding="utf-8") as arquivo_log:
                arquivo_log.write(linha)
        self.log_operacoes.configure(state="normal")
        self.log_operacoes.insert("end", linha)
        self.log_operacoes.see("end")
        self.log_operacoes.configure(state="disabled")

    def finalizar_operacao_remocao(self, caminho: Path, confirmar: str | None, codigo_saida: int) -> None:
        self.publicando = False
        self.botao_previa.configure(state="normal")
        if codigo_saida == 0 and confirmar is None:
            self.previa_configuracao = caminho
            self.botao_remover.configure(state="normal")
        else:
            self.previa_configuracao = None
        if codigo_saida == 0 and confirmar is not None:
            self.registrar_linha_operacao("\nRollback concluído. Cadastro local preservado.\n")
            self.atualizar_inventario()
        elif codigo_saida != 0:
            self.registrar_linha_operacao("\nOperação falhou. Confira os detalhes acima.\n")

    def fechar_janela(self) -> None:
        if self.publicando:
            messagebox.showwarning(
                "Publicação em andamento",
                "Aguarde o término da publicação antes de fechar a janela.",
                parent=self.janela,
            )
            return
        self.janela.destroy()

    def verificar_credencial_aws(self) -> None:
        try:
            self.aplicar_perfil_aws()
            identidade = servicos_cadastro.verificar_identidade_aws()
            validar_conta_aws(identidade["Account"], "A conta ativa difere da conta opcional configurada.")
        except (BotoCoreError, ClientError, OSError, ValueError) as erro:
            self.identidade_aws.configure(text="Credencial AWS indisponível")
            messagebox.showerror("Acesso AWS", str(erro), parent=self.janela)
            return
        self.identidade_aws.configure(
            text=f"Conta AWS {identidade['Account']} | {identidade['Arn']}",
        )
