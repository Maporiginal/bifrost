"""Interface de Operacoes."""

import subprocess
import threading
from datetime import datetime
from datetime import timezone
from pathlib import Path
from tkinter import messagebox
import customtkinter as ctk
from bifrost.motor.configuracao_pipeline import cadastro
from bifrost.motor.caminhos import comando_rollback
import re
PADRAO_ANSI = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")


class Operacoes:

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
