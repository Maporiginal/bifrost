"""Localiza arquivos distribuídos e dados editáveis do aplicativo."""

import json as json
import hashlib
import os
import shutil
import sys
from pathlib import Path

from bifrost.ambiente import DIRETORIO_ESTADO, RAIZ
from bifrost.motor.configuracao_pipeline.catalogo import normalizar_catalogo as normalizar_catalogo


def preparar_diretorio_projeto() -> Path:
    raiz = RAIZ
    pasta = DIRETORIO_ESTADO / "configs"
    pasta.mkdir(parents=True, exist_ok=True)
    catalogo = pasta / "origens.json"
    if catalogo.exists() is False:
        catalogo.write_text('{"sources": {}}', encoding="utf-8")
    return raiz


def diretorio_runtime(diretorio_projeto: Path) -> Path:
    if getattr(sys, "frozen", False):
        return Path(sys._MEIPASS) / "bifrost" / "motor" / "executores"
    return diretorio_projeto / "bifrost" / "motor" / "executores"


def diretorio_terraform(diretorio_projeto: Path, modo: str, chave_estado: str) -> Path:
    fontes = {"pipeline": "main.tf", "regional": "regional.tf.template", "shared": "shared.tf.template"}
    if modo not in fontes:
        raise ValueError("Modo Terraform inválido.")
    identificador = hashlib.sha256(chave_estado.encode("utf-8")).hexdigest()[:16]
    diretorio_trabalho = diretorio_projeto / ".runtime" / "terraform_workspaces" / modo / identificador
    diretorio_trabalho.mkdir(parents=True, exist_ok=True)
    infraestrutura = diretorio_projeto / "infra" / "aws"
    if getattr(sys, "frozen", False):
        infraestrutura = Path(sys._MEIPASS) / "infra" / "aws"
    shutil.copy2(infraestrutura / fontes[modo], diretorio_trabalho / "main.tf")
    shutil.copy2(infraestrutura / ".terraform.lock.hcl", diretorio_trabalho / ".terraform.lock.hcl")
    return diretorio_trabalho


def executavel_terraform(diretorio_projeto: Path) -> Path:
    if getattr(sys, "frozen", False):
        configurar_mirror_terraform(diretorio_projeto)
        return Path(sys._MEIPASS) / ".tools" / "terraform"
    terraform_local = diretorio_projeto / ".tools" / "terraform"
    if terraform_local.exists():
        return terraform_local
    terraform_sistema = shutil.which("terraform")
    if terraform_sistema is None:
        return terraform_local
    return Path(terraform_sistema)


def configurar_mirror_terraform(diretorio_projeto: Path) -> None:
    mirror = Path(sys._MEIPASS) / ".tools" / "provider-mirror"
    if mirror.is_dir() is False:
        raise FileNotFoundError("Provider AWS do Terraform não foi incluído no executável.")
    diretorio_ferramentas = diretorio_projeto / ".tools"
    diretorio_ferramentas.mkdir(parents=True, exist_ok=True)
    configuracao = diretorio_ferramentas / "terraform.tfrc"
    conteudo = (
        "provider_installation {\n"
        "  filesystem_mirror {\n"
        f'    path = "{mirror}"\n'
        '    include = ["registry.terraform.io/hashicorp/aws"]\n'
        "  }\n"
        "  direct {\n"
        '    exclude = ["registry.terraform.io/hashicorp/aws"]\n'
        "  }\n"
        "}\n"
    )
    configuracao.write_text(conteudo, encoding="utf-8")
    os.environ["TF_CLI_CONFIG_FILE"] = str(configuracao)


def comando_publicacao(
    diretorio_projeto: Path, configuracao: Path, full: str,
    adotar_existentes: bool = False, recuperar_tentativa: bool = False,
    substituir_tentativa: bool = False,
) -> list[str]:
    if getattr(sys, "frozen", False):
        comando = [sys.executable, "--publish", str(configuracao), "--full", full]
    else:
        comando = [sys.executable, "-m", "bifrost.motor.gerenciamento_implantacao_aws.publicar", str(configuracao), "--full", full]
    if adotar_existentes:
        comando.append("--adotar-existentes")
    if recuperar_tentativa:
        comando.append("--recuperar-tentativa")
    if substituir_tentativa:
        comando.append("--substituir-tentativa")
    return comando


def comando_remocao(diretorio_projeto: Path, configuracao: Path, confirmar: str | None) -> list[str]:
    if getattr(sys, "frozen", False):
        comando = [sys.executable, "--remove", str(configuracao)]
    else:
        comando = [sys.executable, "-m", "bifrost.motor.gerenciamento_implantacao_aws.remover", str(configuracao)]
    if confirmar is not None:
        comando.extend(["--executar", "--confirmar", confirmar])
    return comando


def comando_rollback(diretorio_projeto: Path, configuracao: Path, confirmar: str | None) -> list[str]:
    if getattr(sys, "frozen", False):
        comando = [sys.executable, "--rollback", str(configuracao)]
    else:
        comando = [sys.executable, "-m", "bifrost.motor.gerenciamento_implantacao_aws.rollback", str(configuracao)]
    if confirmar is not None:
        comando.extend(["--executar", "--confirmar", confirmar])
    return comando
