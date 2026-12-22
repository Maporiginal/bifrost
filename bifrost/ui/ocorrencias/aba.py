"""Interface de Ocorrencias."""

import json
import threading
import customtkinter as ctk
from bifrost.motor.monitoramento_execucoes import ocorrencias
from .subabas.listagem import Listagem
from .subabas.logs import Logs
from .subabas.tabelas_full_incrementais import TabelasFullIncrementais
from .subabas.aprovacao_origem_vazia import AprovacaoOrigemVazia

class Ocorrencias(Listagem, Logs, TabelasFullIncrementais, AprovacaoOrigemVazia):
    def montar_ocorrencias(self, janela: ctk.CTk) -> None:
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
            barra_ocorrencias, text="Regras das tabelas", command=self.abrir_regras_incrementais,
        ).pack(side="left", padx=8)
        ctk.CTkButton(
            barra_ocorrencias, text="Adicionar/retirar tabelas full/incremental",
            command=self.abrir_regras_incrementais,
        ).pack(side="left", padx=8)
        self.lista_ocorrencias = ctk.CTkScrollableFrame(self.painel_ocorrencias)
        self.lista_ocorrencias.grid(row=2, column=0, sticky="nsew", padx=18, pady=8)
        self.lista_ocorrencias.grid_columnconfigure(0, weight=1)
        self.painel_regras_tabelas = ctk.CTkFrame(self.painel_ocorrencias)
        self.painel_regras_tabelas.grid(row=2, column=0, sticky="nsew", padx=18, pady=8)
        self.painel_regras_tabelas.grid_remove()
        self.detalhe_ocorrencias = ctk.CTkTextbox(self.painel_ocorrencias, height=170)
        self.detalhe_ocorrencias.grid(row=3, column=0, sticky="ew", padx=18, pady=(0, 16))
        self.ocorrencias_carregadas = []
        self.painel_ocorrencias.grid_remove()

    def atualizar_ocorrencias(self) -> None:
        self.painel_regras_tabelas.grid_remove()
        self.lista_ocorrencias.grid()
        self.configuracao_ocorrencias = None
        self.detalhe_ocorrencias.delete("1.0", "end")
        self.detalhe_ocorrencias.insert("end", "Consultando pipelines no controle MySQL...")
        threading.Thread(target=self.carregar_pipelines_ocorrencias, daemon=True).start()

    def carregar_pipelines_ocorrencias(self) -> None:
        configuracoes = {}
        erros = []
        try:
            for registro in ocorrencias.listar_pipelines_controle():
                conteudo = registro["configuration_json"]
                if conteudo is None:
                    continue
                if isinstance(conteudo, str):
                    conteudo = json.loads(conteudo)
                if conteudo.get("pipeline_id") != registro["pipeline_id"] or conteudo.get("environment") != registro["environment"]:
                    continue
                chave = f"{registro['pipeline_id']} ({registro['environment']})"
                configuracoes[chave] = conteudo
        except Exception as erro:
            erros.append(f"Controle MySQL: {type(erro).__name__}: {erro}")
        self.janela.after(0, self.exibir_pipelines_ocorrencias, configuracoes, erros)

    def exibir_pipelines_ocorrencias(self, configuracoes: dict, erros: list[str]) -> None:
        self.configuracoes_ocorrencias = configuracoes
        nomes = sorted(configuracoes)
        if len(nomes) == 0:
            self.pipeline_ocorrencias.configure(values=["Nenhum cadastro"])
            self.detalhe_ocorrencias.delete("1.0", "end")
            self.detalhe_ocorrencias.insert("end", "\n".join(erros) or "Nenhum cadastro encontrado.")
            return
        atual = self.pipeline_ocorrencias.get()
        if atual not in nomes:
            if self.configuracao_revisada is not None:
                atual = f"{self.configuracao_revisada['pipeline_id']} ({self.configuracao_revisada['environment']})"
            if atual not in nomes:
                atual = nomes[0]
        self.pipeline_ocorrencias.configure(values=nomes)
        self.pipeline_ocorrencias.set(atual)
        self.detalhe_ocorrencias.delete("1.0", "end")
        mensagem = "Consultando auditoria MySQL..."
        if len(erros) > 0:
            mensagem += "\n" + "\n".join(erros)
        self.detalhe_ocorrencias.insert("end", mensagem)
        threading.Thread(
            target=self.consultar_ocorrencias, args=(atual, configuracoes[atual]), daemon=True,
        ).start()

    def voltar_ocorrencias(self) -> None:
        self.painel_regras_tabelas.grid_remove()
        self.lista_ocorrencias.grid()
        self.atualizar_ocorrencias()
