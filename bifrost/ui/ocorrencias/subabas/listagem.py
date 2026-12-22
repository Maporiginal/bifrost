"""Interface de Listagem."""

import customtkinter as ctk
from bifrost.motor.monitoramento_execucoes import ocorrencias


class Listagem:

    def consultar_ocorrencias(self, nome: str, configuracao: dict) -> None:
        try:
            registros = ocorrencias.listar_ocorrencias(configuracao)
            erro = None
        except Exception as excecao:
            configuracao = None
            registros = []
            erro = f"Não foi possível ler a auditoria: {type(excecao).__name__}: {excecao}"
        self.janela.after(0, self.mostrar_ocorrencias, nome, configuracao, registros, erro)

    def mostrar_ocorrencias(self, nome: str, configuracao: dict | None,
                            registros: list[dict], erro: str | None) -> None:
        if self.pipeline_ocorrencias.get() != nome:
            return
        for componente in self.lista_ocorrencias.winfo_children():
            componente.destroy()
        self.ocorrencias_carregadas = registros
        self.configuracao_ocorrencias = configuracao
        self.detalhe_ocorrencias.delete("1.0", "end")
        if erro is not None:
            self.detalhe_ocorrencias.insert("end", erro)
            return
        if configuracao is None:
            self.detalhe_ocorrencias.insert("end", "Configuração do pipeline indisponível.")
            return
        nome_recurso = configuracao["pipeline_id"].replace("_", "-")
        ambiente_recurso = configuracao["environment"]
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
