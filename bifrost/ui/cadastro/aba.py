"""Interface de Cadastro."""

from bifrost.ambiente import obrigatorio
from bifrost.ambiente import rede
from bifrost.ambiente import resumo_publico
from bifrost.ambiente import validar_conta_aws
import json
import threading
from difflib import get_close_matches
from pathlib import Path
from tkinter import messagebox
import customtkinter as ctk
from botocore.exceptions import BotoCoreError
from botocore.exceptions import ClientError
from botocore.exceptions import ProfileNotFound
from bifrost.motor.configuracao_pipeline import cadastro
from bifrost.motor.configuracao_pipeline import servicos as servicos_cadastro
from bifrost.motor.gerenciamento_implantacao_aws.regional import bucket_da_regiao
FREQUENCIAS = {
    "20 minutos": 20,
    "1 hora": 60,
    "3 horas": 180,
    "6 horas": 360,
    "8 horas": 480,
}
FUSOS_ORIGEM = {"UTC": "UTC", "Brasília (America/Sao_Paulo)": "America/Sao_Paulo"}
from .subabas.origem import Origem
from .subabas.selecao_tabelas import SelecaoTabelas
from .subabas.revisao_publicacao import RevisaoPublicacao
from bifrost.motor.monitoramento_execucoes import ocorrencias
from bifrost.motor.executores.helper_shared_glue_lambda.politica_incremental import carregar_politicas

class Cadastro(Origem, SelecaoTabelas, RevisaoPublicacao):
    def montar_cadastro(self, janela: ctk.CTk) -> None:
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
        modos = ctk.CTkFrame(revisao, fg_color="transparent")
        modos.grid(row=3, column=0, sticky="ew", padx=18, pady=(0, 10))
        ctk.CTkLabel(modos, text="Modo de publicação").pack(anchor="w")
        self.modo_publicacao = ctk.CTkSegmentedButton(modos, values=["Local", "AWS — Remoto"])
        self.modo_publicacao.set("Local")
        self.modo_publicacao.pack(anchor="w")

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
            botoes, text="Publicar pipeline", command=self.publicar,
            state="disabled", fg_color="#15765b", hover_color="#0d5a45",
        )
        self.botao_publicar.pack(side="right")
        self.atualizar_modo(self.modo.get())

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
        self.escolhas_controle_carregadas = {}
        if configuracao.get("storage"):
            try:
                self.aplicar_perfil_aws()
                conexao = ocorrencias.abrir_controle(configuracao)
                try:
                    politicas = carregar_politicas(conexao, configuracao)
                finally:
                    conexao.close()
                escolhas = []
                for nome, politica in politicas.items():
                    if politica["decision"] == "INCREMENTAL":
                        escolhas.append({"name": nome, "watermark_column": politica["watermark_column"]})
                configuracao["incremental_selection"] = escolhas
                self.escolhas_controle_carregadas = {escolha["name"]: escolha for escolha in escolhas}
            except Exception as erro:
                messagebox.showerror("Regras do pipeline indisponíveis", str(erro), parent=self.janela)
                return
        self.preencher_formulario_configuracao(configuracao)
        if self.selecao_full_salva is not None:
            nomes_catalogo = {tabela["name"] for tabela in self.tabelas_descobertas}
            if set(self.selecao_full_salva) - nomes_catalogo and self.origem_importada_invalida is None:
                self.iniciar_descoberta()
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
        elif configuracao.get("storage"):
            self.botao_publicar.configure(state="disabled")
            self.status.configure(text="Revise e salve o cadastro com as regras atuais antes de publicar.")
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
