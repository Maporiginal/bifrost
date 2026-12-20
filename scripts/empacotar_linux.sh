#!/usr/bin/env bash
set -euo pipefail

diretorio_projeto="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$diretorio_projeto"

instalar_pacotes_apt() {
  if ! command -v apt-get >/dev/null 2>&1; then
    return 1
  fi
  echo "Instalando dependências do sistema: $*"
  if [[ "$EUID" -eq 0 ]]; then
    apt-get update
    apt-get install -y "$@"
  elif command -v sudo >/dev/null 2>&1; then
    sudo apt-get update
    sudo apt-get install -y "$@"
  else
    return 1
  fi
}

if [[ "$(uname -s)" != "Linux" ]]; then
  echo "Este empacotador gera somente o executável Linux." >&2
  exit 1
fi

if [[ -x .venv/bin/python ]]; then
  python_empacotamento=".venv/bin/python"
else
  if ! command -v python3 >/dev/null 2>&1; then
    instalar_pacotes_apt python3 python3-venv python3-tk || {
      echo "Python 3.10 ou superior é necessário para iniciar o empacotamento." >&2
      exit 1
    }
  fi
  python3 -c 'import sys; assert sys.version_info >= (3, 10), "Python 3.10 ou superior é necessário"'
  if ! python3 -c 'import tkinter, venv' >/dev/null 2>&1; then
    caminho_python="$(readlink -f "$(command -v python3)")"
    if [[ "$caminho_python" == /usr/bin/python3* ]]; then
      instalar_pacotes_apt python3-venv python3-tk || true
    fi
    if ! python3 -c 'import tkinter, venv' >/dev/null 2>&1; then
      echo "O Python precisa ter tkinter e venv. Instale o suporte Tcl/Tk para $caminho_python e execute novamente." >&2
      exit 1
    fi
  fi
  echo "Criando ambiente Python em .venv..."
  python3 -m venv .venv
  python_empacotamento=".venv/bin/python"
fi

"$python_empacotamento" -c 'import sys, tkinter, venv; assert sys.version_info >= (3, 10), "Python 3.10 ou superior é necessário"' || {
  echo "O Python do ambiente .venv precisa ter tkinter e venv." >&2
  exit 1
}

echo "Instalando dependências de empacotamento..."
PIP_DISABLE_PIP_VERSION_CHECK=1 .venv/bin/python -m pip install -r dependencias/requirements-build.txt

echo "Preparando o banco de controle MySQL..."
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m bifrost.motor.configuracao_pipeline.preparar_controle

mkdir -p .tools build dist
if [[ ! -x .tools/terraform ]]; then
  if command -v terraform >/dev/null 2>&1; then
    echo "Copiando Terraform instalado no sistema..."
    cp "$(command -v terraform)" .tools/terraform
  else
    versao_terraform="1.16.6"
    case "$(uname -m)" in
      x86_64) arquitetura_terraform="amd64" ;;
      aarch64|arm64) arquitetura_terraform="arm64" ;;
      *) echo "Arquitetura Linux não suportada pelo instalador do Terraform." >&2; exit 1 ;;
    esac
    for comando in curl unzip sha256sum; do
      if ! command -v "$comando" >/dev/null 2>&1; then
        instalar_pacotes_apt curl unzip coreutils || {
          echo "O utilitário $comando é necessário para baixar e verificar o Terraform." >&2
          exit 1
        }
      fi
    done
    diretorio_download="$(mktemp -d)"
    trap 'rm -rf -- "$diretorio_download"' EXIT
    nome_arquivo="terraform_${versao_terraform}_linux_${arquitetura_terraform}.zip"
    url_base="https://releases.hashicorp.com/terraform/${versao_terraform}"
    echo "Baixando Terraform ${versao_terraform} para linux_${arquitetura_terraform}..."
    curl --fail --location --retry 3 --silent --show-error \
      "$url_base/$nome_arquivo" -o "$diretorio_download/$nome_arquivo"
    curl --fail --location --retry 3 --silent --show-error \
      "$url_base/terraform_${versao_terraform}_SHA256SUMS" -o "$diretorio_download/SHA256SUMS"
    (cd "$diretorio_download" && grep "  $nome_arquivo$" SHA256SUMS | sha256sum --check --status)
    unzip -oq "$diretorio_download/$nome_arquivo" terraform -d "$diretorio_download"
    install -m 755 "$diretorio_download/terraform" .tools/terraform
  fi
fi

case "$(uname -m)" in
  x86_64) plataforma_provider="linux_amd64" ;;
  aarch64|arm64) plataforma_provider="linux_arm64" ;;
  *) echo "Arquitetura Linux não suportada para o provider Terraform." >&2; exit 1 ;;
esac

echo "Preparando provider AWS do Terraform para $plataforma_provider..."
diretorio_mirror="$diretorio_projeto/.tools/provider-mirror"
mkdir -p "$diretorio_mirror"
mkdir -p "$diretorio_projeto/.tools/terraform-build-cache"
arquivo_lock="$diretorio_projeto/infra/aws/.terraform.lock.hcl"
versao_provider="$(awk '$1 == "provider" { aws = ($2 == "\"registry.terraform.io/hashicorp/aws\"") }
  aws && $1 == "version" { gsub(/"/, "", $3); print $3; exit }' "$arquivo_lock")"
arquivo_provider="$diretorio_mirror/registry.terraform.io/hashicorp/aws/terraform-provider-aws_"
arquivo_provider+="$versao_provider"_"$plataforma_provider.zip"
provider_verificado=false
if [[ -n "$versao_provider" && -f "$arquivo_provider" ]]; then
  checksum_provider="$(sha256sum "$arquivo_provider" | awk '{print $1}')"
  if grep -Fq "\"zh:$checksum_provider\"" "$arquivo_lock"; then
    provider_verificado=true
  fi
fi
if [[ "$provider_verificado" == true ]]; then
  echo "Reutilizando o provider AWS $versao_provider verificado pelo lock do Terraform."
else
  TF_DATA_DIR="$diretorio_projeto/.tools/terraform-build-cache" \
  "$diretorio_projeto/.tools/terraform" -chdir="$diretorio_projeto/infra/aws" \
    providers mirror -platform="$plataforma_provider" "$diretorio_mirror"
fi

echo "Gerando dist/bifrost..."

runtime="bifrost/motor/executores"
dados_runtime=()
for arquivo in "$runtime"/Dockerfile "$runtime"/Dockerfile.dispatcher "$runtime"/requirements.txt \
  "$runtime"/__init__.py "$runtime"/{glue,lambda,helper_shared_glue_lambda}/*.py; do
  if [[ ! -f "$arquivo" || -L "$arquivo" || -L "${arquivo%/*}" ]]; then
    echo "Arquivo de runtime inválido: $arquivo" >&2
    exit 1
  fi
  dados_runtime+=(--add-data "$arquivo:${arquivo%/*}")
done

.venv/bin/python -m PyInstaller \
  --noconfirm \
  --clean \
  --onefile \
  --name bifrost \
  --collect-all customtkinter \
  --hidden-import bifrost.motor.gerenciamento_implantacao_aws.troca_producao \
  --add-data "infra/aws/main.tf:infra/aws" \
  --add-data "infra/aws/regional.tf.template:infra/aws" \
  --add-data "infra/aws/shared.tf.template:infra/aws" \
  --add-data "infra/aws/.terraform.lock.hcl:infra/aws" \
  --add-data "infra/mysql/schema.sql:infra/mysql" \
  --add-data "bifrost/__init__.py:bifrost" \
  --add-data "bifrost/motor/__init__.py:bifrost/motor" \
  "${dados_runtime[@]}" \
  --add-data "$arquivo_provider:.tools/provider-mirror/registry.terraform.io/hashicorp/aws" \
  --add-binary ".tools/terraform:.tools" \
  main.py

mv -f bifrost.spec build/bifrost.spec
echo "Executável criado em: $diretorio_projeto/dist/bifrost"
