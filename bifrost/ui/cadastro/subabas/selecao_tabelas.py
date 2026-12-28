"""Interface de SelecaoTabelas."""

import os
import threading
from tkinter import BooleanVar
from tkinter import messagebox
import customtkinter as ctk
from bifrost.motor.configuracao_pipeline import cadastro
from bifrost.motor.configuracao_pipeline import servicos as servicos_cadastro
from bifrost.motor.configuracao_pipeline.catalogo import TIPOS_TEMPORAIS
from bifrost.motor.configuracao_pipeline.catalogo import colunas_watermark
from bifrost.motor.configuracao_pipeline.catalogo import motivo_indisponibilidade
from bifrost.motor.configuracao_pipeline.catalogo import sugerir_coluna_watermark
from bifrost.motor.configuracao_pipeline.catalogo import tipo_coluna_temporal


class SelecaoTabelas:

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
        tabelas_conhecidas = []
        if self.chave_descoberta == chave:
            tabelas_conhecidas = list(self.tabelas_descobertas)
            nomes_conhecidos = {tabela["name"] for tabela in tabelas_conhecidas}
            for nome, regra in getattr(self, "escolhas_controle_carregadas", {}).items():
                if nome not in nomes_conhecidos:
                    self.escolhas_descoberta_pendentes[nome] = regra
            self.escolhas_descoberta_pendentes.update(getattr(self, "selecoes_sem_leitura", {}))
            for tabela in self.tabelas_descobertas:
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
        selecao_full = None
        if self.chave_descoberta == chave:
            selecao_full = self.selecao_full_salva
            if len(self.linhas_full) > 0:
                selecionadas = [nome for nome, marcado in self.linhas_full.items() if marcado.get()]
                if selecao_full is not None or len(selecionadas) != len(self.linhas_full):
                    selecao_full = selecionadas
        self.invalidar_descoberta()
        self.escolhas_controle_carregadas = {}
        self.selecao_full_salva = selecao_full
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
        pendentes = getattr(self, "escolhas_descoberta_pendentes", {})
        for tabela in tabelas:
            nome = tabela["name"]
            if nome in pendentes:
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
            if tabela_full.get("readable") is False:
                linha = ctk.CTkFrame(self.painel_full, fg_color="transparent")
                linha.pack(fill="x", padx=6, pady=2)
                ctk.CTkCheckBox(linha, text=nome_full, state="disabled").pack(side="left")
                ctk.CTkLabel(
                    linha, text="Sem permissão de leitura na origem.",
                    text_color="#f0a050", wraplength=180, justify="left",
                ).pack(side="left", padx=8)
                continue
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
            self.linhas_tabelas[tabela["name"]] = (marcado, coluna, checkbox)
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
                controles[2].configure(state="disabled")
                controles[1].configure(state="disabled")
            else:
                controles[2].configure(state="normal")
                controles[1].configure(state="normal")
        self.atualizar_contador_tabelas()

    def atualizar_situacao_tabela(self, rotulo, coluna: str) -> None:
        if tipo_coluna_temporal(coluna) == "CRIACAO":
            rotulo.configure(text="Só inserções")
        else:
            rotulo.configure(text="Inserções/atualizações")
