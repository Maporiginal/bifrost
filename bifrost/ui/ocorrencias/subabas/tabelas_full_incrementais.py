"""Interface de TabelasFullIncrementais."""

import json
import threading
from datetime import datetime, timezone
from tkinter import messagebox
import customtkinter as ctk
from bifrost.ambiente import DIRETORIO_ESTADO
from bifrost.motor.configuracao_pipeline import modificar_regras_full_incremental
from bifrost.motor.monitoramento_execucoes import ocorrencias


class TabelasFullIncrementais:

    def abrir_regras_incrementais(self) -> None:
        configuracao = getattr(self, "configuracao_ocorrencias", None)
        if configuracao is None:
            return
        self.lista_ocorrencias.grid_remove()
        self.painel_regras_tabelas.grid()
        for componente in self.painel_regras_tabelas.winfo_children():
            componente.destroy()
        ctk.CTkLabel(self.painel_regras_tabelas, text="Consultando tabelas e regras...").pack(pady=20)
        def consultar():
            try:
                regras = ocorrencias.consultar_regras_incrementais(configuracao)
                armazenamento = configuracao["storage"]
                publicada = modificar_regras_full_incremental.consultar_configuracao_s3(
                    armazenamento["bucket"], armazenamento["config_key"], configuracao["aws_region"],
                )
                selecao_full = publicada["full"].get("table_selection")
                for regra in regras:
                    regra["no_full"] = selecao_full is None or regra["name"] in selecao_full
            except Exception as erro:
                self.janela.after(0, messagebox.showerror, "Consulta não concluída", str(erro))
                return
            self.janela.after(0, self.mostrar_regras_incrementais, configuracao, regras)
        threading.Thread(target=consultar, daemon=True).start()

    def mostrar_regras_incrementais(self, configuracao: dict, regras: list[dict]) -> None:
        if self.painel_regras_tabelas.winfo_ismapped() == 0:
            return
        selecionado = self.pipeline_ocorrencias.get()
        identidade = f"{configuracao['pipeline_id']} ({configuracao['environment']})"
        if selecionado != identidade:
            return
        self.lista_ocorrencias.grid_remove()
        self.painel_regras_tabelas.grid()
        janela = self.painel_regras_tabelas
        for componente in janela.winfo_children():
            componente.destroy()
        ctk.CTkLabel(
            janela, text="Selecione uma tabela e a regra incremental. "
            "Novas escolhas incrementais aguardam um full validado.", wraplength=660,
        ).pack(padx=12, pady=12)
        if len(regras) == 0:
            ctk.CTkLabel(janela, text="Nenhuma tabela descoberta para este pipeline.").pack(pady=20)
            return

        barra = ctk.CTkFrame(janela, fg_color="transparent")
        barra.pack(fill="x", padx=16, pady=4)
        lista = ctk.CTkScrollableFrame(janela)
        self.lista_regras_tabelas = lista
        lista.pack(fill="both", expand=True, padx=16, pady=6)
        lista.grid_columnconfigure(1, weight=1)
        escolhas = []
        for indice, regra in enumerate(sorted(regras, key=lambda registro: registro["name"])):
            selecionada = ctk.BooleanVar(value=False)
            ctk.CTkCheckBox(lista, text="", width=26, variable=selecionada).grid(row=indice, column=0, padx=6, pady=3)
            estado = regra["decision"]
            if estado == "INCREMENTAL" and regra["ready"] is False:
                estado += " (aguarda full)"
            ctk.CTkLabel(lista, text=regra["name"], anchor="w").grid(row=indice, column=1, sticky="ew", padx=6)
            modo = ctk.CTkOptionMenu(lista, values=["Somente full", "Incremental", "Desativada"], width=145)
            modo.grid(row=indice, column=3, padx=6, pady=3)
            if regra["decision"] == "INCREMENTAL":
                modo.set("Incremental")
            elif regra.get("no_full", True) is False:
                estado = "Desativada"
                modo.set("Desativada")
            else:
                modo.set("Somente full")
            ctk.CTkLabel(lista, text=estado, width=185, anchor="w").grid(row=indice, column=2, padx=6)
            colunas = list(regra["columns"])
            if len(colunas) == 0:
                colunas = ["Sem coluna temporal"]
            menu = ctk.CTkOptionMenu(lista, values=colunas, width=160)
            menu.grid(row=indice, column=4, padx=6, pady=3)
            if regra["watermark_column"] in colunas:
                menu.set(regra["watermark_column"])
            else:
                for coluna in colunas:
                    if coluna.lower().replace("_", "") == "updatedat":
                        menu.set(coluna)
                        break
            escolhas.append((regra, selecionada, modo, menu))

        def selecionar_todas(valor: bool) -> None:
            for regra, selecionada, modo, menu in escolhas:
                selecionada.set(valor)

        def salvar_lote() -> None:
            selecionadas = []
            for regra, selecionada, modo, menu in escolhas:
                if selecionada.get():
                    decisao_tabela = "SOMENTE_FULL"
                    if modo.get() == "Incremental":
                        decisao_tabela = "INCREMENTAL"
                    elif modo.get() == "Desativada":
                        decisao_tabela = "DESATIVADA"
                    selecionadas.append({"name": regra["name"], "column": menu.get(), "decision": decisao_tabela})
            if len(selecionadas) == 0:
                messagebox.showerror("Nenhuma tabela selecionada", "Marque as tabelas desejadas.", parent=self.janela)
                return
            mensagem = f"Salvar as regras de {len(selecionadas)} tabela(s)?"
            if any(escolha["decision"] == "DESATIVADA" for escolha in selecionadas):
                mensagem += (
                    "\nAs tabelas desativadas sairão do full e do incremental. "
                    "Se o full for automático, ele passará a usar uma lista explícita."
                )
            if messagebox.askyesno("Confirmar regras", mensagem, parent=self.janela) is False:
                return
            botao_salvar.configure(state="disabled", text="Salvando…")
            def informar_resultado(sucesso: bool, mensagem: str) -> None:
                if botao_salvar.winfo_exists():
                    botao_salvar.configure(state="normal", text="Salvar")
                if sucesso:
                    messagebox.showinfo("Regras salvas", mensagem, parent=self.janela)
                    if botao_salvar.winfo_exists() and botao_salvar.winfo_ismapped():
                        self.abrir_regras_incrementais()
                else:
                    messagebox.showerror("Gravação não concluída", mensagem, parent=self.janela)

            def gravar():
                try:
                    armazenamento = configuracao["storage"]
                    regras = {escolha["name"]: escolha for escolha in selecionadas}
                    modificar_regras_full_incremental.salvar_tabelas_no_full(
                        configuracao, armazenamento["bucket"], armazenamento["config_key"],
                        configuracao["aws_region"], list(regras), regras=regras,
                    )
                except Exception as erro:
                    self.janela.after(0, informar_resultado, False, str(erro))
                    return
                mensagem = f"{len(selecionadas)} regra(s) salva(s) no MySQL e configuração sincronizada no S3."
                caminho_log = DIRETORIO_ESTADO / "logs" / "regras_tabelas.jsonl"
                registro = {
                    "horario_utc": datetime.now(timezone.utc).isoformat(),
                    "status": "SUCCESS",
                    "pipeline_id": configuracao["pipeline_id"],
                    "ambiente": configuracao["environment"],
                    "destinos": ["mysql", "s3"],
                    "regras": [],
                }
                for escolha in selecionadas:
                    watermark = None
                    if escolha["decision"] == "INCREMENTAL":
                        watermark = escolha["column"]
                    registro["regras"].append({
                        "tabela": escolha["name"],
                        "decisao": escolha["decision"],
                        "watermark": watermark,
                    })
                try:
                    caminho_log.parent.mkdir(parents=True, exist_ok=True)
                    with caminho_log.open("a", encoding="utf-8") as arquivo:
                        arquivo.write(json.dumps(registro, ensure_ascii=False) + "\n")
                    mensagem += f"\nRegistro local: {caminho_log}"
                except OSError as erro:
                    mensagem += f"\nNão foi possível gravar o registro local: {erro}"
                self.janela.after(0, informar_resultado, True, mensagem)
            threading.Thread(target=gravar, daemon=True).start()

        ctk.CTkButton(barra, text="Marcar todas", width=120, command=lambda: selecionar_todas(True)).pack(side="left", padx=4)
        ctk.CTkButton(barra, text="Desmarcar todas", width=120, command=lambda: selecionar_todas(False)).pack(side="left", padx=4)
        botao_salvar = ctk.CTkButton(barra, text="Salvar", command=salvar_lote)
        botao_salvar.pack(side="right", padx=4)

    def salvar_regra_incremental(self, configuracao: dict, tabela: str, decisao: str, coluna: str | None, janela) -> None:
        mensagem = f"{tabela}: registrar {decisao}?"
        if decisao == "INCREMENTAL":
            mensagem += f"\nWatermark: {coluna}. A ativação aguardará o próximo full validado."
        if messagebox.askyesno("Confirmar regra incremental", mensagem, parent=self.janela) is False:
            return
        def gravar():
            try:
                ocorrencias.alterar_regra_incremental(configuracao, tabela, decisao, coluna)
            except Exception as erro:
                self.janela.after(0, messagebox.showerror, "Regra não alterada", str(erro))
                return
            self.janela.after(0, self.abrir_regras_incrementais)
        threading.Thread(target=gravar, daemon=True).start()
