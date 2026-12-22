"""Interface de Implantacao."""

import customtkinter as ctk
from .subabas.inventario import Inventario
from .subabas.operacoes import Operacoes

class Implantacao(Inventario, Operacoes):
    def montar_implantacao(self, janela: ctk.CTk) -> None:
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
