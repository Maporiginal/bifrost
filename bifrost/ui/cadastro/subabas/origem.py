"""Interface de Origem."""

from bifrost.ambiente import rede
import os
import threading
import customtkinter as ctk
from botocore.exceptions import BotoCoreError
from botocore.exceptions import ClientError
from botocore.exceptions import ProfileNotFound
from bifrost.motor.configuracao_pipeline import catalogo as catalogo_origens
from bifrost.motor.gerenciamento_implantacao_aws.regional import bucket_da_regiao


class Origem:

    def desenhar_arvore_origens(self) -> None:
        for widget in self.arvore_origens.winfo_children():
            widget.destroy()
        grupos = {"PostgreSQL": [], "Supabase": [], "MySQL": [], "Outros": []}
        for chave, origem in sorted(self.origens.items()):
            nome = origem["secret_name"].lower()
            if "supabase" in nome or nome.startswith("supa-"):
                grupo = "Supabase"
            elif origem["type"] == "postgres":
                grupo = "PostgreSQL"
            elif origem["type"] == "mysql":
                grupo = "MySQL"
            else:
                grupo = "Outros"
            grupos[grupo].append((chave, origem))
        for grupo, registros in grupos.items():
            if self.grupos_abertos[grupo]:
                simbolo = "▾"
            else:
                simbolo = "▸"
            ctk.CTkButton(
                self.arvore_origens, text=f"{simbolo} {grupo} ({len(registros)})",
                command=lambda nome=grupo: self.alternar_grupo_origens(nome),
                anchor="w", fg_color="transparent", hover_color="#303844",
            ).pack(fill="x", padx=5, pady=2)
            if self.grupos_abertos[grupo] is False:
                continue
            for chave, origem in registros:
                nome = origem["secret_name"]
                regiao = origem["secret_region"]
                rotulo = f"   {nome}  ·  {regiao}"
                if chave == self.origem_selecionada:
                    rotulo = f"✓ {nome}  ·  {regiao}"
                    cor_botao = "#27527a"
                else:
                    cor_botao = "transparent"
                ctk.CTkButton(
                    self.arvore_origens, text=rotulo, anchor="w",
                    command=lambda selecionada=chave: self.selecionar_origem(selecionada),
                    fg_color=cor_botao,
                    hover_color="#303844",
                ).pack(fill="x", padx=12, pady=1)

    def alternar_grupo_origens(self, grupo: str) -> None:
        self.grupos_abertos[grupo] = self.grupos_abertos[grupo] is False
        self.desenhar_arvore_origens()

    def selecionar_origem(self, chave: str) -> None:
        origem = self.origens[chave]
        if origem["type"] not in {"postgres", "mysql"} or origem.get("connection_verified") is not True:
            self.aviso_origem.configure(
                text=f"{origem['secret_name']}: valide o secret configurado antes de conectar.",
                text_color="#f0a050",
            )
            return
        if chave != self.origem_selecionada or self.origem_importada_invalida is not None:
            self.invalidar_descoberta()
        self.origem_importada_invalida = None
        self.origem_selecionada = chave
        self.atualizar_rotulo_schema()
        self.schema.delete(0, "end")
        if len(origem["schemas"]) > 0:
            self.schema.insert(0, origem["schemas"][0])
        self.aviso_origem.configure(
            text=f"Selecionado: {origem['secret_name']} ({origem['secret_region']})",
            text_color="#70d6a1",
        )
        self.desenhar_arvore_origens()

    def atualizar_rotulo_schema(self) -> None:
        origem = self.origens[self.origem_selecionada]
        if origem["type"] == "mysql":
            self.rotulo_schema.configure(text="Banco de dados MySQL")
        else:
            self.rotulo_schema.configure(text="Schema PostgreSQL")

    def aplicar_perfil_aws(self) -> None:
        perfil_selecionado = self.perfil_aws.get()
        if perfil_selecionado == "Padrão do computador":
            if self.perfil_aws_inicial == "":
                os.environ.pop("AWS_PROFILE", None)
            else:
                os.environ["AWS_PROFILE"] = self.perfil_aws_inicial
        else:
            os.environ["AWS_PROFILE"] = perfil_selecionado

    def perfil_aws_alterado(self, perfil_selecionado: str) -> None:
        self.aplicar_perfil_aws()
        self.identidade_aws.configure(
            text="Credencial AWS ainda não verificada", text_color="gray70",
        )
        self.atualizar_secrets()

    def atualizar_secrets(self) -> None:
        self.aviso_consulta_secrets.configure(
            text="Consultando Secrets Manager...", text_color="gray70"
        )
        self.aplicar_perfil_aws()
        perfil = os.environ.get("AWS_PROFILE", "").strip()
        if perfil == "":
            perfil = None
        threading.Thread(target=self.consultar_secrets, args=(perfil,), daemon=True).start()

    def consultar_secrets(self, perfil: str | None) -> None:
        try:
            encontrados = catalogo_origens.listar_origens_aws(perfil)
        except (BotoCoreError, ClientError, OSError, ProfileNotFound):
            self.janela.after(0, self.finalizar_consulta_secrets, None)
            return
        self.janela.after(0, self.finalizar_consulta_secrets, encontrados)

    def finalizar_consulta_secrets(self, encontrados: dict | None) -> None:
        if encontrados is None:
            self.aviso_consulta_secrets.configure(
                text="Não foi possível consultar a AWS. Confira perfil e permissões; catálogo local preservado.",
                text_color="#f0a050",
            )
            return
        for chave, origem in self.origens.items():
            origem_verificada = encontrados.get(chave)
            if origem_verificada is None:
                origem["secret_verified"] = False
                origem["connection_verified"] = False
                origem["verification_error"] = "Secret não consta no resultado da validação configurada."
            else:
                origem["secret_verified"] = origem_verificada["secret_verified"]
                origem["connection_verified"] = origem_verificada["connection_verified"]
                origem["verification_error"] = origem_verificada.get("verification_error", "")
        origem_selecionada = self.origem_selecionada
        if origem_selecionada not in self.origens:
            self.invalidar_descoberta()
            self.origem_importada_invalida = origem_selecionada
            if self.origens:
                self.origem_selecionada = next(iter(self.origens))
                self.atualizar_rotulo_schema()
        self.desenhar_arvore_origens()
        self.aviso_consulta_secrets.configure(
            text=f"{sum(origem['secret_verified'] for origem in encontrados.values())} de {len(encontrados)} origens configuradas validadas.",
            text_color="#70d6a1",
        )

    def atualizar_regiao(self, regiao: str) -> None:
        self.regiao_codigo_container.pack_forget()
        try:
            infraestrutura = rede(regiao)
            bucket = bucket_da_regiao(regiao)
            valores = {
                "VPC": infraestrutura["vpc_id"],
                "Subnet": infraestrutura["subnet_id"],
                "Security group": infraestrutura["security_group_id"],
                "Bucket de dados e releases": bucket,
                "Bucket de artefatos Glue": infraestrutura["artifacts_bucket"],
            }
        except ValueError:
            valores = {}
        for rotulo, componente in self.rotulos_infraestrutura.items():
            valor = valores.get(rotulo, "não configurado")
            componente.configure(text=f"{rotulo}: {valor}")
