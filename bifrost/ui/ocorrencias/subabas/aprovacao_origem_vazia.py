"""Interface de AprovacaoOrigemVazia."""

import threading
from tkinter import messagebox
from bifrost.motor.monitoramento_execucoes import ocorrencias


class AprovacaoOrigemVazia:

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
