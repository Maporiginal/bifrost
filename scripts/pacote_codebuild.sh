#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p dist
.venv/bin/python - <<'PY'
from pathlib import Path
from zipfile import ZipFile, ZIP_DEFLATED
arquivos = [
    'main.py', 'buildspec.yml', 'dependencias/requirements.txt',
    'infra/mysql/schema.sql', 'infra/aws/main.tf', 'infra/aws/regional.tf.template',
    'infra/aws/shared.tf.template', 'infra/aws/.terraform.lock.hcl', '.tools/terraform',
    'bifrost/motor/executores/Dockerfile', 'bifrost/motor/executores/Dockerfile.dispatcher',
    'bifrost/motor/executores/requirements.txt',
]
arquivos.extend(sorted(str(caminho) for caminho in Path('bifrost').rglob('*.py')))
with ZipFile('dist/publicador.zip', 'w', ZIP_DEFLATED, compresslevel=1) as pacote:
    for nome in arquivos:
        caminho = Path(nome)
        if caminho.is_symlink() or not caminho.resolve().is_relative_to(Path.cwd()):
            raise ValueError(nome)
        pacote.write(caminho)
PY
sha256sum dist/publicador.zip
