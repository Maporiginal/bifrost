"""Interface de Logs."""

import threading
from bifrost.motor.monitoramento_execucoes import ocorrencias


class Logs:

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
