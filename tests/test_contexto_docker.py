import shutil
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from bifrost.motor.gerenciamento_implantacao_aws import publicar


class TestContextoDocker(unittest.TestCase):
    def test_contextos_ignoram_arquivos_locais_no_runtime(self):
        with TemporaryDirectory() as temporario:
            pasta = Path(temporario)
            runtime = pasta / "executores"
            shutil.copytree(publicar.DIRETORIO_RUNTIME, runtime)
            marcador = b"credencial-sintetica-qa"
            for nome in (".env", "lambda/credencial.json", "glue/backup.zip"):
                (runtime / nome).write_bytes(marcador)

            with patch.object(publicar, "DIRETORIO_RUNTIME", runtime):
                for despachante, entrada in ((False, "extract.py"), (True, "dispatcher.py")):
                    with self.subTest(despachante=despachante):
                        contexto = pasta / entrada
                        publicar.preparar_contexto_docker(contexto, despachante)
                        self.assertEqual(len(list(contexto.rglob(entrada))), 1)
                        for arquivo in contexto.rglob("*"):
                            if arquivo.is_file():
                                self.assertNotIn(marcador, arquivo.read_bytes())
