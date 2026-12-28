"""Interface de RevisaoPublicacao."""

from bifrost.motor.gerenciamento_implantacao_aws import publicacao_remota
from bifrost.ambiente import rede
from bifrost.ambiente import resumo_publico
from bifrost.ambiente import validar_conta_aws
import json
import subprocess
import threading
from datetime import datetime
from datetime import timezone
from difflib import get_close_matches
from pathlib import Path
from tkinter import messagebox
import customtkinter as ctk
import boto3
from botocore.exceptions import BotoCoreError
from botocore.exceptions import ClientError
from botocore.exceptions import ProfileNotFound
from google.cloud import bigquery
from bifrost.motor.configuracao_pipeline import cadastro
from bifrost.motor.caminhos import comando_publicacao
from bifrost.motor.gerenciamento_implantacao_aws import descoberta_legado
from bifrost.motor.gerenciamento_implantacao_aws import previa_producao
from bifrost.motor.gerenciamento_implantacao_aws import publicar as publicador
from bifrost.motor.gerenciamento_implantacao_aws import troca_producao
from bifrost.motor.configuracao_pipeline.catalogo import validar_e_aplicar_selecao
from bifrost.motor.configuracao_pipeline.catalogo import tipo_coluna_temporal
FREQUENCIAS = {
    "20 minutos": 20,
    "1 hora": 60,
    "3 horas": 180,
    "6 horas": 360,
    "8 horas": 480,
}
FUSOS_ORIGEM = {"UTC": "UTC", "Brasília (America/Sao_Paulo)": "America/Sao_Paulo"}
import re
PADRAO_ANSI = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")


class RevisaoPublicacao:

    def criar_configuracao(self) -> dict:
        paralelismo = self.paralelismo_full.get().strip()
        timeout = self.timeout_full.get().strip()
        if len(paralelismo) != 1 or paralelismo not in "12345678":
            raise ValueError("Informe entre 1 e 8 tabelas simultâneas no full.")
        if timeout.isascii() is False or timeout.isdigit() is False or int(timeout) < 1 or int(timeout) > 240:
            raise ValueError("Informe timeout entre 1 e 240 minutos.")
        try:
            margem = float(self.margem_full.get().strip().replace(",", "."))
        except ValueError:
            raise ValueError("Informe uma margem percentual entre 0 e 100.")
        if 0 <= margem <= 100:
            pass
        else:
            raise ValueError("Informe uma margem percentual entre 0 e 100.")
        if self.origem_importada_invalida is not None:
            raise ValueError("Origem antiga inválida. Escolha um secret validado e descubra as tabelas novamente.")
        pipeline_id = cadastro.normalizar_identificador(self.identificador.get())
        ambiente = self.ambiente.get()
        resposta_incremental = self.modo.get()
        if resposta_incremental == "Escolha...":
            raise ValueError("Responda obrigatoriamente se executará incremental.")
        modo = "FULL"
        if resposta_incremental == "Sim":
            modo = "INCREMENTAL"
            frequencia = FREQUENCIAS[self.frequencia.get()]
        else:
            frequencia = None
        regiao = self.regiao.get()
        if regiao == "Outra região":
            regiao = self.regiao_codigo.get().strip()
        infraestrutura = rede(regiao)
        origem = self.origens[self.origem_selecionada]
        if origem.get("connection_verified") is not True:
            raise ValueError("Escolha uma origem com conexão validada no AWS Secrets Manager.")
        nome_origem = origem["secret_name"]
        if origem["type"] not in {"postgres", "mysql"}:
            raise ValueError("O piloto aceita apenas secrets de PostgreSQL e MySQL.")
        fuso = FUSOS_ORIGEM.get(self.fuso_origem.get())
        if fuso is None:
            raise ValueError("Escolha UTC ou Brasília para as datas sem fuso da origem.")
        schema = cadastro.resolver_schema(self.schema.get(), origem["schemas"])
        configuracao = cadastro.montar_configuracao(
            pipeline_id, ambiente, modo, frequencia, regiao, infraestrutura,
            nome_origem, origem, schema, self.dataset_raw.get().strip(), self.dataset_temp.get().strip(),
        )
        configuracao["full"]["row_count_tolerance_percent"] = margem
        configuracao["full"]["jdbc_partitions"] = self.particoes_jdbc
        configuracao["full"]["max_parallel_tables"] = int(paralelismo)
        configuracao["full"]["worker_type"] = self.worker_full.get()
        configuracao["full"]["timeout_minutes"] = int(timeout)
        if len(self.tabelas_descobertas) == 0:
            raise ValueError("Descubra as tabelas da origem antes de escolher o full.")
        if self.selecao_full_salva is not None:
            ausentes = set(self.selecao_full_salva) - {tabela["name"] for tabela in self.tabelas_descobertas}
            if len(ausentes) > 0:
                raise ValueError("Atualize o catálogo com o botão de descoberta. Tabelas do full ausentes no cadastro: " + ", ".join(sorted(ausentes)))
        selecionadas = [nome for nome, marcado in self.linhas_full.items() if marcado.get()]
        if len(selecionadas) == 0:
            raise ValueError("Selecione pelo menos uma tabela para o full.")
        if self.selecao_full_salva is None and len(selecionadas) == len(self.tabelas_descobertas):
            configuracao["full"]["table_selection"] = None
        else:
            configuracao["full"]["table_selection"] = selecionadas
        configuracao["source"]["timezone"] = fuso
        if origem["type"] == "mysql":
            chave_atual = (origem["secret_region"], origem["secret_name"], schema)
            if self.chave_descoberta != chave_atual:
                raise ValueError("Descubra as tabelas MySQL e revise as colunas tinyint(1).")
        if modo == "INCREMENTAL":
            chave_atual = (origem["secret_region"], origem["secret_name"], schema)
            if self.chave_descoberta != chave_atual:
                raise ValueError("Descubra as tabelas da origem e do schema selecionados.")
            selecao = list(getattr(self, "selecoes_sem_leitura", {}).values())
            for tabela in self.tabelas_descobertas:
                linha = self.linhas_tabelas.get(tabela["name"])
                if linha is None or linha[0].get() is False:
                    continue
                coluna = linha[1].get()
                capacidade = "INSERT_ONLY"
                if tipo_coluna_temporal(coluna) == "ATUALIZACAO":
                    capacidade = "INSERT_UPDATE"
                selecao.append({
                    "name": tabela["name"],
                    "primary_key": tabela["primary_key"],
                    "watermark_column": coluna,
                    "incremental_capability": capacidade,
                })
            configuracao["incremental_selection"] = selecao
        configuracao["tables"] = validar_e_aplicar_selecao(configuracao, self.tabelas_descobertas)
        return configuracao

    def revisar(self) -> None:
        pipeline_id = cadastro.normalizar_identificador(self.identificador.get())
        ambiente = self.ambiente.get()
        caminho_existente = cadastro.DIRETORIO_CONFIGURACOES / ambiente / f"{pipeline_id}.json"
        if caminho_existente.exists() and self.caminho_carregado != caminho_existente:
            confirmou = messagebox.askyesno(
                "Atualizar pipeline existente",
                f"Já existe um cadastro local para {pipeline_id}.\n\n"
                "Deseja revisar as alterações do formulário para atualizar esse cadastro?\n"
                "As tabelas selecionadas serão mantidas.",
                parent=self.janela,
            )
            if confirmou is False:
                return
            self.caminho_carregado = caminho_existente
        if caminho_existente.exists() is False and self.nome_consultado_remotamente == (pipeline_id, ambiente):
            if self.identificadores_remotos is not None and pipeline_id in self.identificadores_remotos:
                messagebox.showerror(
                    "Pipeline existente",
                    "Esse identificador já existe no S3. Use Importar do S3 para carregar a configuração publicada.",
                    parent=self.janela,
                )
                return
        try:
            configuracao = self.criar_configuracao()
        except (KeyError, ValueError) as erro:
            messagebox.showerror("Cadastro inválido", str(erro), parent=self.janela)
            return
        self.configuracao_revisada = configuracao
        if caminho_existente.exists():
            self.caminho_revisado = caminho_existente
        else:
            self.caminho_revisado = None
        self.status.configure(text="Revise o JSON e salve o cadastro")
        self.botao_salvar.configure(state="normal")
        self.botao_publicar.configure(state="disabled")
        self.resumo.configure(state="normal")
        self.resumo.delete("1.0", "end")
        self.resumo.insert("1.0", json.dumps(resumo_publico(configuracao), ensure_ascii=False, indent=2))
        self.resumo.configure(state="disabled")

    def salvar(self) -> None:
        try:
            configuracao = self.criar_configuracao()
            if configuracao != self.configuracao_revisada:
                raise ValueError("Os parâmetros mudaram desde a revisão. Clique em Revisar novamente.")
            pipeline_id = configuracao["pipeline_id"]
            ambiente = configuracao["environment"]
            caminho_existente = cadastro.DIRETORIO_CONFIGURACOES / ambiente / f"{pipeline_id}.json"
            if caminho_existente.exists():
                if self.caminho_revisado != caminho_existente:
                    raise ValueError("Carregue o cadastro existente antes de alterá-lo.")
                caminho = cadastro.atualizar_configuracao(configuracao)
                self.caminho_revisado = caminho
                self.botao_salvar.configure(state="disabled")
                self.botao_publicar.configure(state="normal")
                self.status.configure(text=f"Cadastro revisado: {caminho.name}")
                messagebox.showinfo("Cadastro salvo", f"Configuração atualizada em:\n{caminho}", parent=self.janela)
                return
            identificadores = cadastro.listar_identificadores(ambiente)
            if pipeline_id in identificadores:
                raise FileExistsError("O identificador já existe localmente ou no S3. Revise antes de salvar.")
            semelhantes = get_close_matches(pipeline_id, sorted(identificadores), n=1, cutoff=0.65)
            if len(semelhantes) > 0:
                confirmou = messagebox.askyesno(
                    "Confirmar novo pipeline",
                    f"Já existe um pipeline com nome parecido: {semelhantes[0]}.\n\n"
                    f"Tem certeza de que deseja criar um NOVO pipeline chamado {pipeline_id}?\n\n"
                    "Sim: criar o novo pipeline. Não: voltar ao cadastro.",
                    parent=self.janela,
                )
                if confirmou is False:
                    return
            caminho = cadastro.salvar_configuracao(configuracao)
        except (BotoCoreError, ClientError, FileExistsError, KeyError, OSError, ProfileNotFound, ValueError) as erro:
            messagebox.showerror("Cadastro não salvo", str(erro), parent=self.janela)
            return
        self.caminho_revisado = caminho
        self.botao_salvar.configure(state="disabled")
        self.botao_publicar.configure(state="normal")
        self.status.configure(text=f"Cadastro salvo: {caminho.name}")
        messagebox.showinfo("Cadastro salvo", f"Configuração salva em:\n{caminho}", parent=self.janela)

    def iniciar_previa_producao(self) -> None:
        if self.caminho_revisado is None or self.caminho_revisado.exists() is False:
            messagebox.showerror("Prévia", "Revise e salve o cadastro antes de consultar a produção.", parent=self.janela)
            return
        configuracao = json.loads(self.caminho_revisado.read_text(encoding="utf-8"))
        if configuracao["environment"] != "prod":
            messagebox.showerror("Prévia", "Selecione o ambiente prod para esta consulta.", parent=self.janela)
            return
        self.previa_troca = None
        self.botao_pausar_legado.configure(state="disabled")
        self.botao_previa_producao.configure(state="disabled")
        self.status.configure(text="Consultando dataset e integrações antigas...")
        threading.Thread(target=self.consultar_previa_producao, args=(configuracao,), daemon=True).start()

    def consultar_previa_producao(self, configuracao: dict) -> None:
        try:
            sessao = boto3.Session(region_name=configuracao["aws_region"])
            conta = sessao.client("sts").get_caller_identity()["Account"]
            validar_conta_aws(conta, "A conta AWS ativa não corresponde à conta permitida.")
            segredo_origem = publicador.buscar_secret_json(sessao, configuracao["source"]["secret_name"], configuracao["source"]["secret_region"])
            tabelas = publicador.descobrir_tabelas_origem(configuracao, segredo_origem)
            segredo_bq = publicador.buscar_secret_json(sessao, configuracao["bigquery"]["credentials_secret"], configuracao["bigquery"]["credentials_secret_region"])
            localizacao = configuracao["destination"]["location"]
            cliente = bigquery.Client(project=configuracao["destination"]["project"], credentials=publicador.criar_credencial_bigquery(segredo_bq), location=localizacao)
            destino = previa_producao.prever_destino(cliente, configuracao, tabelas)
            pesquisa = descoberta_legado.procurar_dataset(Path.home(), configuracao["destination"]["raw_dataset"])
            inventarios = []
            for regiao in self.regioes:
                inventarios.append(descoberta_legado.inventariar_aws(sessao, regiao, pesquisa["dataset"], pesquisa, configuracao["aws_region"]))
        except Exception as erro:
            mensagem = f"A consulta não terminou: {type(erro).__name__}. Confira a conexão, o dataset e as permissões AWS."
            self.janela.after(0, self.finalizar_previa_producao, mensagem, None)
            return
        linhas = [f"Dataset RAW: {destino['dataset']}", "", "Tabelas da origem:"]
        if destino["dataset_exists"] is False:
            linhas.insert(1, f"Dataset inexistente: será criado na publicação, na localização {localizacao}.")
        for tabela in destino["tables"]:
            estado = "será criada"
            if tabela["exists"]:
                estado = "poderá ser substituída"
            if tabela["readable"] is False:
                estado = "sem leitura; será ignorada"
            linhas.append(f"- {tabela['name']}: {estado}")
            for diferenca in tabela["type_changes"]:
                linhas.append(f"  {diferenca['column']}: {diferenca['current']} → {diferenca['source']}")
        linhas.append("\nReferências locais:")
        for arquivo in pesquisa["files"]:
            linhas.append(f"- {arquivo['path']}: linhas {arquivo['lines']}")
        for falha in pesquisa["errors"]:
            linhas.append(f"- Pesquisa incompleta: {falha['path']} ({falha['reason']})")
        for inventario in inventarios:
            linhas.append(f"\nAWS {inventario['region']}:")
            for recurso in inventario["resources"]:
                linhas.append(f"- {recurso['type']} {recurso['name']}: {recurso['evidence']}")
            for gatilho in inventario["triggers"]:
                linhas.append(f"- Gatilho {gatilho['name']}: {gatilho['state']}; destinos {gatilho['targets']}; compartilhado={gatilho['shared']}")
            linhas.extend(f"- Limitação: {texto}" for texto in inventario["limitations"])
        previa = {"configuration": configuracao, "search": pesquisa, "inventories": inventarios}
        self.janela.after(0, self.finalizar_previa_producao, "\n".join(linhas), previa)

    def finalizar_previa_producao(self, mensagem: str, previa: dict | None = None) -> None:
        self.botao_previa_producao.configure(state="normal")
        self.status.configure(text="Prévia consultada; confira os resultados antes de publicar")
        self.previa_troca = previa
        if previa is not None:
            self.botao_pausar_legado.configure(state="normal")
        self.resumo.configure(state="normal")
        self.resumo.delete("1.0", "end")
        self.resumo.insert("1.0", mensagem)
        self.resumo.configure(state="disabled")

    def confirmar_pausa_legado(self) -> None:
        previa = self.previa_troca
        if previa is None or self.caminho_revisado is None:
            return
        configuracao_atual = json.loads(self.caminho_revisado.read_text(encoding="utf-8"))
        if configuracao_atual != previa["configuration"]:
            messagebox.showerror("Prévia desatualizada", "O cadastro mudou. Consulte a prévia novamente.", parent=self.janela)
            return
        problemas = list(previa["search"]["errors"])
        gatilhos = []
        for inventario in previa["inventories"]:
            problemas.extend(inventario["limitations"])
            for gatilho in inventario["triggers"]:
                if gatilho["shared"]:
                    problemas.append(f"Gatilho compartilhado: {gatilho['name']}")
                gatilhos.append(gatilho)
        if len(problemas) > 0:
            messagebox.showerror("Revisão necessária", "A pesquisa está incompleta ou há gatilhos compartilhados. Confira a prévia antes de pausar.", parent=self.janela)
            return
        if len(gatilhos) == 0:
            messagebox.showinfo("Nenhum gatilho", "Nenhum gatilho foi identificado na prévia.", parent=self.janela)
            return
        detalhes = "\n".join(f"- {gatilho['name']} ({gatilho['region']}, {gatilho['state']})" for gatilho in gatilhos)
        confirmou = messagebox.askyesno("Pausar gatilhos antigos", f"Pausar os gatilhos abaixo que estiverem ativos?\n\n{detalhes}\n\nAs execuções já iniciadas continuam em andamento.", parent=self.janela)
        if confirmou is False:
            return
        self.botao_pausar_legado.configure(state="disabled")
        self.botao_publicar.configure(state="disabled")
        self.status.configure(text="Pausando gatilhos e aguardando jobs Glue antigos...")
        threading.Thread(target=self.pausar_legado, args=(previa,), daemon=True).start()

    def pausar_legado(self, previa: dict) -> None:
        diario = None
        try:
            configuracao = previa["configuration"]
            sessao = boto3.Session(region_name=configuracao["aws_region"])
            pesquisa = descoberta_legado.procurar_dataset(Path.home(), configuracao["destination"]["raw_dataset"])
            inventarios = []
            for regiao in self.regioes:
                inventarios.append(descoberta_legado.inventariar_aws(sessao, regiao, pesquisa["dataset"], pesquisa, configuracao["aws_region"]))
            if pesquisa["errors"] or pesquisa["files"] != previa["search"]["files"] or inventarios != previa["inventories"]:
                raise RuntimeError("A descoberta mudou desde a prévia; consulte novamente.")
            gatilhos = [gatilho for inventario in inventarios for gatilho in inventario["triggers"]]
            instante = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
            diario = cadastro.DIRETORIO_ESTADO / "trocas" / f"{configuracao['pipeline_id']}-{instante}.json"
            troca_producao.pausar_gatilhos(sessao, gatilhos, diario)
            recursos = [recurso for inventario in inventarios for recurso in inventario["resources"]]
            troca_producao.aguardar_glues_antigos(sessao, recursos)
        except Exception as erro:
            diario_existente = None
            if diario is not None and diario.exists():
                diario_existente = diario
            self.janela.after(0, self.finalizar_pausa_legado, diario_existente, f"Pausa interrompida: {type(erro).__name__}: {erro}. Confira o registro antes de prosseguir.")
            return
        self.janela.after(0, self.finalizar_pausa_legado, diario, "Gatilhos pausados e jobs Glue antigos concluídos. Confira manualmente as execuções e filas das Lambdas antes de publicar.")

    def finalizar_pausa_legado(self, diario: Path | None, mensagem: str) -> None:
        self.diario_troca = diario
        self.status.configure(text=mensagem)
        self.registrar_linha("\n" + mensagem + "\n")
        if diario is not None:
            self.registrar_linha(f"Registro da pausa: {diario}\n")
        else:
            self.botao_pausar_legado.configure(state="normal")
        if mensagem.startswith("Gatilhos pausados") or diario is None:
            self.botao_publicar.configure(state="normal")

    def publicar(self) -> None:
        if self.caminho_revisado is None or self.publicando:
            return
        if self.caminho_revisado.exists() is False:
            messagebox.showerror("Arquivo ausente", "A configuração salva não foi encontrada.", parent=self.janela)
            return
        try:
            configuracao_atual = self.criar_configuracao()
            configuracao_salva = json.loads(self.caminho_revisado.read_text(encoding="utf-8"))
            for campo in (
                "pipeline_id", "environment", "execution_mode", "aws_region",
                "source", "full", "destination", "schedule", "infrastructure", "incremental_selection",
            ):
                if configuracao_atual.get(campo) != configuracao_salva.get(campo):
                    raise ValueError("O formulário mudou. Revise e salve antes de publicar.")
        except (KeyError, ValueError) as erro:
            messagebox.showerror("Publicação bloqueada", str(erro), parent=self.janela)
            return
        remoto = self.modo_publicacao.get() == "AWS — Remoto"
        if remoto and getattr(self, "diario_troca", None) is not None:
            messagebox.showerror("Troca de legado", "Use o modo local para concluir a troca com gatilhos pausados.", parent=self.janela)
            return
        if configuracao_salva["environment"] == "prod":
            resposta = self.escolher_modo_publicacao_producao(configuracao_salva)
        else:
            resposta = messagebox.askyesnocancel(
                "Confirmar deploy",
                f"Publicar os recursos de {self.caminho_revisado.stem} na AWS?\n\nSim: publicar e executar full agora.\nNão: publicar sem full.\nCancelar: não publicar.",
                parent=self.janela,
            )
        if resposta is None:
            return
        if resposta:
            opcao_full = "sim"
        else:
            opcao_full = "nao"
        self.publicando = True
        self.ultimo_erro_publicacao = None
        diretorio_logs = cadastro.DIRETORIO_ESTADO / "logs"
        diretorio_logs.mkdir(parents=True, exist_ok=True)
        horario = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        self.caminho_log_publicacao = diretorio_logs / f"{self.caminho_revisado.stem}_{horario}.log"
        self.botao_publicar.configure(state="disabled")
        self.status.configure(text="Publicação em andamento")
        self.resumo.configure(state="normal")
        self.resumo.delete("1.0", "end")
        self.resumo.insert("1.0", f"Publicando {self.caminho_revisado.name}...\n")
        self.resumo.insert("end", f"Log salvo em: {self.caminho_log_publicacao}\n\n")
        self.resumo.configure(state="disabled")
        caminho = self.caminho_revisado
        if remoto:
            threading.Thread(
                target=self.executar_remota, args=(configuracao_salva, opcao_full), daemon=True
            ).start()
            return
        threading.Thread(
            target=self.executar_publicacao, args=(caminho, opcao_full), daemon=True
        ).start()

    def escolher_modo_publicacao_producao(self, configuracao: dict) -> bool | None:
        destino = configuracao["destination"]
        janela = ctk.CTkToplevel(self.janela)
        janela.title("Publicar em produção")
        janela.geometry("680x360")
        janela.transient(self.janela)
        janela.resizable(False, False)
        escolha = {"valor": None}
        mensagem = (
            f"Pipeline: {configuracao['pipeline_id']}\n"
            f"Dataset RAW: {destino['project']}.{destino['raw_dataset']}\n\n"
            "Com full: atualiza os recursos e executa a carga completa, que pode substituir as tabelas RAW.\n\n"
            "Sem full: atualiza os recursos e executa um ciclo incremental de validação, se habilitado. "
            "Algumas alterações exigem full e serão bloqueadas com o motivo informado.\n\n"
            "Use a prévia para verificar os gatilhos antigos e suas execuções antes de continuar."
        )
        ctk.CTkLabel(janela, text=mensagem, justify="left", anchor="w", wraplength=600).pack(padx=24, pady=20)
        botoes = ctk.CTkFrame(janela, fg_color="transparent")
        botoes.pack(padx=20, pady=(0, 20))

        def escolher(valor: bool | None) -> None:
            escolha["valor"] = valor
            janela.destroy()

        ctk.CTkButton(botoes, text="Publicar com full", command=lambda: escolher(True)).pack(side="left", padx=5)
        ctk.CTkButton(botoes, text="Publicar sem full", command=lambda: escolher(False)).pack(side="left", padx=5)
        ctk.CTkButton(botoes, text="Cancelar", command=lambda: escolher(None)).pack(side="left", padx=5)
        janela.protocol("WM_DELETE_WINDOW", lambda: escolher(None))
        janela.update_idletasks()
        janela.grab_set()
        self.janela.wait_window(janela)
        return escolha["valor"]

    def executar_remota(self, configuracao, full):
        identificador = None

        def imprimir(linha):
            self.janela.after(0, self.registrar_linha, linha)

        try:
            sessao, identificador = publicacao_remota.iniciar(configuracao, full)
            imprimir(f"CodeBuild aceitou {identificador} em {sessao.region_name}. Pode fechar o Bifrost.\n")
            resultado = publicacao_remota.acompanhar(sessao, identificador, imprimir)
            mensagem = f"Publicação falhou no CodeBuild ({resultado}). Confira {identificador} antes de repetir."
            if resultado == "SUCCEEDED":
                mensagem = f"Publicação remota concluída. CodeBuild {identificador}."
        except Exception as erro:
            detalhe = type(erro).__name__
            if isinstance(erro, ValueError):
                detalhe = str(erro)
            if isinstance(erro, ClientError):
                detalhe = erro.response["Error"]["Code"]
            mensagem = f"Disparo remoto sem confirmação ({detalhe}). Confira o CodeBuild antes de repetir."
            if identificador:
                mensagem = f"Monitoramento interrompido ({detalhe}). Consulte {identificador} no CodeBuild."
            imprimir(mensagem + "\n")
        self.janela.after(0, self.finalizar_publicacao, mensagem)

    def executar_publicacao(
        self, caminho: Path, opcao_full: str, adotar_existentes: bool = False,
        recuperar_tentativa: bool = False,
        substituir_tentativa: bool = False,
    ) -> None:
        try:
            processo = subprocess.Popen(
                comando_publicacao(
                    cadastro.DIRETORIO_PROJETO, caminho, opcao_full,
                    adotar_existentes, recuperar_tentativa, substituir_tentativa,
                ),
                cwd=cadastro.DIRETORIO_PROJETO,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                bufsize=1,
            )
            avisos_publicacao = set()
            previa_adocao = None
            tentativa_pendente = None
            if processo.stdout is not None:
                for linha in processo.stdout:
                    if ": WARNING —" in linha:
                        if "Sem permissão de leitura" in linha:
                            avisos_publicacao.add("falta de permissão de leitura")
                        elif "Origem vazia" in linha:
                            avisos_publicacao.add("origem vazia")
                        else:
                            avisos_publicacao.add("outros avisos")
                    if linha.startswith("BIFROST_ADOPTION_REQUIRED:"):
                        conteudo_previa = linha.split(":", 1)[1].strip()
                        previa_adocao = json.loads(conteudo_previa)
                    if linha.startswith("BIFROST_RECOVERY_REQUIRED:"):
                        tentativa_pendente = json.loads(linha.split(":", 1)[1].strip())
                    self.janela.after(0, self.registrar_linha, linha)
            codigo_saida = processo.wait()
            if codigo_saida == 3 and tentativa_pendente is not None:
                self.janela.after(0, self.confirmar_recuperacao_tentativa, caminho, opcao_full, tentativa_pendente)
                return
            if codigo_saida == 2 and previa_adocao is not None:
                self.janela.after(
                    0, self.confirmar_adocao_recursos,
                    caminho, opcao_full, previa_adocao,
                )
                return
            if codigo_saida == 0:
                mensagem = "Publicação concluída. Confira o resultado acima."
                if len(avisos_publicacao) > 0:
                    descricao = ", ".join(sorted(avisos_publicacao))
                    mensagem = f"Publicação concluída com avisos: {descricao}. Confira os detalhes acima."
            else:
                mensagem = f"Publicação falhou (código {codigo_saida}). Confira o resultado acima."
                mensagem += self.restaurar_legado_apos_falha(caminho)
        except OSError as erro:
            mensagem = f"Não foi possível iniciar o publicador: {erro}"
            mensagem += self.restaurar_legado_apos_falha(caminho)
        self.janela.after(0, self.finalizar_publicacao, mensagem)

    def confirmar_recuperacao_tentativa(self, caminho: Path, opcao_full: str, tentativa: dict) -> None:
        if tentativa.get("status") not in {"FAILED", "STARTED", "RUNNING", "RECOVERING"}:
            self.finalizar_publicacao("Publicação falhou: tentativa anterior precisa de revisão antes da recuperação.")
            return
        acao = "Restaurar a última release válida"
        if tentativa.get("previous_release_id") is None:
            if tentativa.get("first_owned") is not True:
                acao = "Não é possível restaurar: propriedade dos recursos anteriores não comprovada"
            else:
                acao = "Remover os recursos individuais criados na primeira tentativa"
        mensagem = (
            f"Pipeline: {tentativa.get('pipeline_id')}\n"
            f"Etapa anterior: {tentativa.get('stage')}\n"
            f"Estado: {tentativa.get('status')}\n"
            f"Release anterior: {tentativa.get('previous_release_id')}\n\n"
            f"{acao} e tentar publicar novamente? "
            "Uma tentativa em andamento só poderá ser recuperada após ficar sem atividade por cinco minutos. "
            "A restauração da infraestrutura não desfaz dados já gravados na RAW."
        )
        escolha = messagebox.askyesnocancel(
            "Recuperar publicação",
            mensagem + "\n\nSim: restaurar e publicar. Não: publicar sem restaurar, após verificar execuções e locks. Cancelar: não publicar.",
            parent=self.janela,
        )
        if escolha is None:
            self.finalizar_publicacao("Recuperação cancelada; a tentativa continua pendente.")
            return
        if escolha is True:
            if tentativa.get("previous_release_id") is None and tentativa.get("first_owned") is not True:
                self.finalizar_publicacao("Restauração bloqueada: propriedade dos recursos anteriores não comprovada.")
                return
            threading.Thread(target=self.executar_publicacao, args=(caminho, opcao_full, False, True, False), daemon=True).start()
        else:
            threading.Thread(target=self.executar_publicacao, args=(caminho, opcao_full, False, False, True), daemon=True).start()

    def restaurar_legado_apos_falha(self, caminho: Path) -> str:
        diario = getattr(self, "diario_troca", None)
        previa = getattr(self, "previa_troca", None)
        if diario is None or previa is None:
            return ""
        try:
            registro = json.loads(diario.read_text(encoding="utf-8"))
            configuracao = json.loads(caminho.read_text(encoding="utf-8"))
            if registro.get("status") != "PAUSED" or configuracao != previa["configuration"]:
                return ""
            sessao = boto3.Session(region_name=configuracao["aws_region"])
            conta_ativa = sessao.client("sts").get_caller_identity()["Account"]
            validar_conta_aws(conta_ativa, "A conta AWS ativa não corresponde à conta permitida para a troca.")
            from bifrost.motor.gerenciamento_implantacao_aws.remover import marcar_pipeline_desabilitado
            marcar_pipeline_desabilitado(configuracao)
            troca_producao.conferir_escritas_bifrost(sessao, configuracao)
            troca_producao.restaurar_gatilhos(sessao, diario, True)
        except Exception as erro:
            return f" Gatilhos antigos permanecem pausados; recuperação precisa de revisão ({type(erro).__name__}). Registro: {diario}."
        return " Gatilhos anteriormente ativos foram reativados. Tabelas já substituídas pelo full não foram revertidas."

    def confirmar_adocao_recursos(
        self, caminho: Path, opcao_full: str, previa: dict,
    ) -> None:
        nomes_recursos = []
        for recurso in previa["to_import"]:
            nomes_recursos.append(f"• {recurso['name']} — {recurso['id']}")
        nomes_artefatos = []
        for nome in previa["artifacts_to_create"]:
            nomes_artefatos.append(f"• {nome}")
        detalhes = "\n".join(nomes_recursos)
        if len(nomes_artefatos) > 0:
            detalhes += "\n\nArtefatos S3 que serão criados:\n" + "\n".join(nomes_artefatos)
        if detalhes == "":
            detalhes = "O estado será conferido e sincronizado com os recursos atuais."
        mensagem = (
            f"O estado Terraform de {previa['pipeline_id']} está ausente ou incompleto.\n\n"
            f"Conta: {previa['account']}\nRegião: {previa['region']}\n\n"
            f"Recursos que serão adotados:\n{detalhes}\n\n"
            "O Bifrost importará esses recursos e revisará um plano antes de publicar. "
            "Recursos de outro pipeline ou planos com exclusão/substituição serão bloqueados.\n\n"
            "O histórico antigo de rollback foi apagado. Esta publicação ficará sem versão anterior; "
            "o rollback para ela estará disponível depois de uma publicação futura.\n\n"
            "Deseja adotar os recursos e continuar a publicação?"
        )
        confirmou = messagebox.askyesno(
            "Confirmar recuperação do Terraform", mensagem, parent=self.janela,
        )
        if confirmou is False:
            threading.Thread(target=self.cancelar_adocao, args=(caminho,), daemon=True).start()
            return
        self.registrar_linha("\nConfirmação recebida. Revalidando e importando os recursos existentes...\n")
        threading.Thread(
            target=self.executar_publicacao,
            args=(caminho, opcao_full, True), daemon=True,
        ).start()

    def cancelar_adocao(self, caminho: Path) -> None:
        mensagem = "Adoção cancelada; nenhuma publicação foi iniciada."
        mensagem += self.restaurar_legado_apos_falha(caminho)
        self.janela.after(0, self.finalizar_publicacao, mensagem)

    def registrar_linha(self, linha: str) -> None:
        linha = PADRAO_ANSI.sub("", linha)
        if self.caminho_log_publicacao is not None:
            with self.caminho_log_publicacao.open("a", encoding="utf-8") as arquivo_log:
                arquivo_log.write(linha)
        if linha.startswith(("FULL: ERROR", "FULL: PARTIAL_SUCCESS", "FULL: FAILED", "INCREMENTAL: ERROR")):
            self.ultimo_erro_publicacao = linha.strip()
        elif linha.startswith(("DEPLOY: BLOCKED", "DEPLOY: FAILED_VALIDATION")) and self.ultimo_erro_publicacao is None:
            self.ultimo_erro_publicacao = linha.strip()
        self.resumo.configure(state="normal")
        self.resumo.insert("end", linha)
        self.resumo.see("end")
        self.resumo.configure(state="disabled")

    def finalizar_publicacao(self, mensagem: str) -> None:
        self.publicando = False
        self.botao_publicar.configure(state="normal")
        self.registrar_linha(f"\n{mensagem}\n")
        if mensagem.startswith("Publicação falhou"):
            if self.ultimo_erro_publicacao is not None:
                self.registrar_linha(f"CAUSA: {self.ultimo_erro_publicacao}\n")
            self.status.configure(text="Publicação falhou; confira a causa no painel")
            return
        self.status.configure(text=f"{mensagem} Log: {self.caminho_log_publicacao}")
        self.atualizar_inventario()
