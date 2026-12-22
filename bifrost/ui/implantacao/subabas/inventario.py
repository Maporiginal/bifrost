"""Interface de Inventario."""

import json
import threading
from pathlib import Path
import customtkinter as ctk
from botocore.exceptions import BotoCoreError
from botocore.exceptions import ClientError
from bifrost.motor.gerenciamento_implantacao_aws.implantacoes import conferir_conta
from bifrost.motor.gerenciamento_implantacao_aws.implantacoes import consultar_inventario
from bifrost.motor.gerenciamento_implantacao_aws.implantacoes import versao_atual
NOMES_RECURSOS = {
    "aws_lambda_function": "Lambda", "aws_glue_job": "Glue full",
    "aws_sfn_state_machine": "Step Functions", "aws_scheduler_schedule": "Agenda",
    "aws_ecr_repository": "Imagens ECR", "aws_glue_connection": "Conexão Glue",
    "aws_s3_object": "Artefato S3", "aws_iam_role": "Função IAM",
    "aws_iam_role_policy": "Política IAM",
    "aws_iam_role_policy_attachment": "Vínculo IAM",
}


class Inventario:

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
