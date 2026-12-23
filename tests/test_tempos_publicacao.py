import io
import subprocess
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

from bifrost.motor.gerenciamento_implantacao_aws.tempos_publicacao import (
    cronometrar_publicacao,
    medir_etapa,
)
from bifrost.motor.gerenciamento_implantacao_aws.terraform_comando import executar_comando


class TestTemposPublicacao(unittest.TestCase):
    def test_resumo_exclui_tempo_de_etapas_internas(self):
        saida = io.StringIO()
        relogio = [0, 1, 2, 5, 7, 8]
        with redirect_stdout(saida), patch(
            "bifrost.motor.gerenciamento_implantacao_aws.tempos_publicacao.time.monotonic",
            side_effect=relogio,
        ):
            with cronometrar_publicacao(), medir_etapa("Preparação regional"):
                with medir_etapa("Terraform regional init"):
                    pass
        log = saida.getvalue()
        self.assertIn("Preparação regional: 6.00s (OK)", log)
        self.assertIn("RESUMO — Terraform regional init: 3.00s", log)
        self.assertIn("RESUMO — Preparação regional: 3.00s", log)
        self.assertIn("Outras operações do publicador: 2.00s", log)

    def test_erro_terraform_preserva_excecao_e_nao_expoe_argumentos(self):
        saida = io.StringIO()
        comando = ["terraform", "-chdir=/temporario/shared/ficticio", "plan", "-var=valor-privado"]
        erro = subprocess.CalledProcessError(1, comando)
        with redirect_stdout(saida), patch(
            "bifrost.motor.gerenciamento_implantacao_aws.terraform_comando.subprocess.run",
            side_effect=erro,
        ):
            with self.assertRaises(subprocess.CalledProcessError) as captura:
                with cronometrar_publicacao():
                    executar_comando(comando, check=True)
        self.assertIs(captura.exception, erro)
        log = saida.getvalue()
        self.assertIn("Terraform shared plan", log)
        self.assertIn("(ERRO)", log)
        self.assertIn("TEMPO: RESUMO", log)
        self.assertNotIn("valor-privado", log)
        self.assertNotIn("/temporario", log)
