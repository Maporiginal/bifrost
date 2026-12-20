import os
import json
import shutil
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from dotenv import dotenv_values

from bifrost import ambiente
from bifrost.motor.configuracao_pipeline import cadastro
from bifrost.motor.configuracao_pipeline import catalogo as catalogo_origens
from bifrost.motor.gerenciamento_implantacao_aws import publicar
from bifrost.ui.interface import InterfaceCadastro


class TestConfiguracaoModular(unittest.TestCase):
    def test_perfil_aws_selecionado_e_aplicado_ao_processo(self):
        interface = InterfaceCadastro.__new__(InterfaceCadastro)
        interface.perfil_aws_inicial = ""
        interface.perfil_aws = Mock()
        interface.perfil_aws.get.return_value = "perfil-dev"
        with patch.dict(os.environ, {}, clear=True):
            interface.aplicar_perfil_aws()
            self.assertEqual(os.environ["AWS_PROFILE"], "perfil-dev")

    def test_perfil_padrao_restabelece_a_credencial_inicial(self):
        interface = InterfaceCadastro.__new__(InterfaceCadastro)
        interface.perfil_aws_inicial = "perfil-original"
        interface.perfil_aws = Mock()
        interface.perfil_aws.get.return_value = "Padrão do computador"
        with patch.dict(os.environ, {"AWS_PROFILE": "perfil-dev"}, clear=True):
            interface.aplicar_perfil_aws()
            self.assertEqual(os.environ["AWS_PROFILE"], "perfil-original")

    def test_conta_aws_ativa_e_aceita_sem_trava_configurada(self):
        with patch.dict(os.environ, {"AWS_ACCOUNT_ID": ""}):
            self.assertIsNone(ambiente.validar_conta_aws("123456789012", "conta diferente"))

    def test_conta_aws_opcional_bloqueia_identidade_divergente(self):
        with patch.dict(os.environ, {"AWS_ACCOUNT_ID": "123456789012"}):
            ambiente.validar_conta_aws("123456789012", "conta diferente")
            with self.assertRaisesRegex(ValueError, "conta diferente"):
                ambiente.validar_conta_aws("210987654321", "conta diferente")

    def test_padroes_full_preservam_valores_existentes(self):
        configuracao = {"full": {"worker_type": "R.2X", "timeout_minutes": 30}}
        self.assertIsNone(publicar.aplicar_padroes_full(configuracao))
        self.assertEqual(configuracao["full"], {"worker_type": "R.2X", "timeout_minutes": 30, "row_count_tolerance_percent": 0.1})
        nova = {}
        self.assertEqual(publicar.aplicar_padroes_full(nova), 8)
        self.assertEqual(nova["full"]["jdbc_partitions"], 2)

    def test_catalogo_de_origens_e_um_objeto_json_com_tipo_explicito(self):
        catalogo = {
            "origem_mysql": {
                "secret_name": "mysql-lab",
                "secret_region": "us-east-1",
                "type": "mysql",
            },
            "origem_postgres": {
                "secret_name": "postgres-lab",
                "secret_region": "sa-east-1",
                "type": "supabase",
                "database": "public",
            },
        }
        with patch.object(catalogo_origens, "obrigatorio", return_value=json.dumps(catalogo)):
            self.assertEqual(catalogo_origens.carregar_catalogo_ambiente(), catalogo)
        with patch.object(catalogo_origens, "obrigatorio", return_value="[]"):
            with self.assertRaisesRegex(ValueError, "objeto JSON"):
                catalogo_origens.carregar_catalogo_ambiente()

    def test_validacao_aws_consulta_somente_secrets_do_catalogo(self):
        catalogo = {
            "origem_mysql": {
                "secret_name": "mysql-lab",
                "secret_region": "us-east-1",
                "type": "mysql",
            },
            "origem_postgres": {
                "secret_name": "postgres-lab",
                "secret_region": "sa-east-1",
                "type": "postgres",
            },
        }
        cliente_mysql = Mock()
        cliente_mysql.get_secret_value.return_value = {
            "SecretString": json.dumps({
                "host": "db.example", "port": 3306, "username": "usuario", "password": "teste",
            }),
        }
        cliente_postgres = Mock()
        cliente_postgres.get_secret_value.return_value = {
            "SecretString": json.dumps({
                "host": "db.example", "port": 5432, "username": "usuario", "password": "teste",
            }),
        }
        sessao = Mock()
        sessao.client.side_effect = [cliente_mysql, cliente_postgres]
        with patch.object(catalogo_origens, "obrigatorio", return_value=json.dumps(catalogo)), patch.object(
            catalogo_origens.boto3, "Session", return_value=sessao
        ):
            origens = catalogo_origens.listar_origens_aws("perfil-lab")
        self.assertEqual(set(origens), {"us-east-1:mysql-lab", "sa-east-1:postgres-lab"})
        self.assertTrue(origens["us-east-1:mysql-lab"]["connection_verified"])
        self.assertTrue(origens["sa-east-1:postgres-lab"]["connection_verified"])
        self.assertEqual(sessao.client.call_count, 2)
        sessao.client.assert_any_call("secretsmanager", region_name="us-east-1")
        sessao.client.assert_any_call("secretsmanager", region_name="sa-east-1")

    def test_catalogo_nao_infere_motor_pela_porta_quando_secret_nao_declara_engine(self):
        credencial = {
            "host": "db.example", "port": 5432, "username": "usuario", "password": "teste",
        }
        self.assertTrue(catalogo_origens.secret_compativel_com_tipo(credencial, "mysql"))
        credencial["engine"] = "postgres"
        self.assertFalse(catalogo_origens.secret_compativel_com_tipo(credencial, "mysql"))

    def test_padrao_fuso_so_e_aplicado_com_confirmacao_utc(self):
        configuracao = {"source": {"timestamps_utc_confirmed": True}}
        publicar.aplicar_padrao_fuso(configuracao)
        self.assertEqual(configuracao["source"]["timezone"], "UTC")
        configuracao = {"source": {"timestamps_utc_confirmed": False}}
        publicar.aplicar_padrao_fuso(configuracao)
        self.assertNotIn("timezone", configuracao["source"])
        configuracao = {"source": {"timestamps_utc_confirmed": True, "timezone": "America/Sao_Paulo"}}
        publicar.aplicar_padrao_fuso(configuracao)
        self.assertEqual(configuracao["source"]["timezone"], "America/Sao_Paulo")

    def test_publicacao_sem_full_diario_falha_antes_da_aws(self):
        configuracao = {"environment": "dev", "source": {"type": "mysql", "timezone": "UTC"},
                        "execution_mode": "FULL", "schedule": {"full_enabled": False}}
        with patch.object(publicar.boto3, "Session") as sessao:
            with self.assertRaisesRegex(ValueError, "full diário é obrigatório"):
                publicar.publicar_pipeline(configuracao, False, [])
        sessao.assert_not_called()

    def test_dataset_temporario_valida_nome_e_igualdade_com_raw(self):
        destino = {"raw_dataset": "mesmo", "temp_dataset": "mesmo"}
        with self.assertRaisesRegex(ValueError, "RAW e TEMP devem ser diferentes"):
            publicar.validar_dataset_temporario(destino)
        destino["raw_dataset"] = "raw"
        publicar.validar_dataset_temporario(destino)
        destino["temp_dataset"] = "invalido-com-hifen"
        with self.assertRaisesRegex(ValueError, "Dataset TEMP inválido"):
            publicar.validar_dataset_temporario(destino)

    def test_identificador_e_raw_sao_validados_na_ordem_original(self):
        configuracao = {"environment": "dev", "destination": {"raw_dataset": "dados"}}
        with self.assertRaisesRegex(ValueError, "Identificador de pipeline inválido"):
            publicar.validar_identificador_e_raw(configuracao, "INVALIDO")
        with self.assertRaisesRegex(ValueError, "dataset RAW de desenvolvimento"):
            publicar.validar_identificador_e_raw(configuracao, "piloto")
        for sufixo in ("_dev", "_test", "_sandbox"):
            configuracao["destination"]["raw_dataset"] = "dados" + sufixo
            publicar.validar_identificador_e_raw(configuracao, "piloto")
        configuracao["environment"] = "prod"
        configuracao["destination"]["raw_dataset"] = "dados"
        publicar.validar_identificador_e_raw(configuracao, "piloto")

    def test_validacao_selecao_full_aceita_ausencia_e_rejeita_valores_invalidos(self):
        publicar.validar_selecao_full(None)
        selecao = ["pedidos", "clientes"]
        publicar.validar_selecao_full(selecao)
        self.assertEqual(selecao, ["pedidos", "clientes"])
        for selecao_invalida in ([], "pedidos", [""], [123]):
            with self.subTest(selecao=selecao_invalida):
                with self.assertRaisesRegex(ValueError, "lista não vazia de nomes"):
                    publicar.validar_selecao_full(selecao_invalida)

    def test_capacidade_full_valida_limites_sem_mutacao(self):
        import copy

        configuracao = {"aws_region": "us-east-1", "full": {"timeout_minutes": 120,
            "worker_type": "G.1X", "row_count_tolerance_percent": 0.1, "jdbc_partitions": 2}}
        original = copy.deepcopy(configuracao)
        publicar.validar_capacidade_full(configuracao, 8)
        self.assertEqual(configuracao, original)
        casos = [("timeout_minutes", 0, "Timeout"), ("worker_type", "invalido", "worker"),
                 ("row_count_tolerance_percent", 101, "margem"), ("jdbc_partitions", 3, "jdbc_partitions")]
        for campo, valor, mensagem in casos:
            with self.subTest(campo=campo):
                alterada = copy.deepcopy(configuracao)
                alterada["full"][campo] = valor
                with self.assertRaisesRegex(ValueError, mensagem):
                    publicar.validar_capacidade_full(alterada, 8)
        with self.assertRaisesRegex(ValueError, "max_parallel_tables"):
            publicar.validar_capacidade_full(configuracao, 9)
        configuracao["full"]["worker_type"] = "R.2X"
        configuracao["aws_region"] = "regiao-invalida"
        with self.assertRaisesRegex(ValueError, "indisponível nesta região"):
            publicar.validar_capacidade_full(configuracao, 8)

    def test_validadores_publicacao_nao_modificam_o_cadastro(self):
        import copy

        configuracao = {"environment": "dev", "source": {"type": "postgres", "timezone": "UTC"},
                        "execution_mode": "INCREMENTAL", "incremental_selection": ["pedidos"],
                        "schedule": {"full_enabled": True}}
        original = copy.deepcopy(configuracao)
        publicar.validar_origem_publicacao(configuracao, True)
        publicar.validar_agenda_publicacao(configuracao)
        self.assertEqual(configuracao, original)

    def test_validadores_publicacao_preservam_mensagens(self):
        configuracao = {"environment": "dev", "source": {"type": "postgres", "timezone": "invalido"},
                        "execution_mode": "INCREMENTAL", "incremental_selection": [],
                        "schedule": {"full_enabled": False}}
        with self.assertRaisesRegex(ValueError, "Escolha UTC ou Brasília"):
            publicar.validar_agenda_publicacao(configuracao)
        configuracao["source"]["timezone"] = "UTC"
        with self.assertRaisesRegex(ValueError, "sem seleção explícita"):
            publicar.validar_agenda_publicacao(configuracao)
        configuracao["incremental_selection"] = ["pedidos"]
        with self.assertRaisesRegex(ValueError, "full diário é obrigatório"):
            publicar.validar_agenda_publicacao(configuracao)

    def test_origem_invalida_precede_normalizacao_e_aws(self):
        configuracao = {"environment": "dev", "source": {"type": "desconhecido", "timestamps_utc_confirmed": True}}
        with patch.object(publicar.boto3, "Session") as sessao:
            with self.assertRaisesRegex(ValueError, "aceita apenas PostgreSQL e MySQL"):
                publicar.publicar_pipeline(configuracao, False, [])
        self.assertNotIn("timezone", configuracao["source"])
        sessao.assert_not_called()

    def test_fuso_confirmado_e_aplicado_antes_da_validacao_incremental(self):
        configuracao = {
            "environment": "dev",
            "source": {"type": "postgres", "timestamps_utc_confirmed": True},
            "execution_mode": "INCREMENTAL",
            "incremental_selection": [],
        }
        with patch.object(publicar.boto3, "Session") as sessao:
            with self.assertRaisesRegex(ValueError, "sem seleção explícita"):
                publicar.publicar_pipeline(configuracao, False, [])
        self.assertEqual(configuracao["source"]["timezone"], "UTC")
        sessao.assert_not_called()

    def test_validacao_manual_rejeita_producao_sem_chamada_aws(self):
        with patch.object(publicar.boto3, "Session") as sessao:
            with self.assertRaisesRegex(ValueError, "só é permitida em dev"):
                publicar.publicar_pipeline({"environment": "prod"}, True, [], validacao_manual=True)
        sessao.assert_not_called()

    def test_bigquery_cria_e_valida_datasets_na_localizacao_configurada(self):
        cliente = Mock()
        cliente.get_dataset.side_effect = publicar.NotFound("dataset ficticio")
        cliente.create_dataset.side_effect = lambda dataset, **opcoes: dataset
        destino = {"project": "projeto-ficticio", "location": "EU",
                   "raw_dataset": "dados_dev", "temp_dataset": "temporario"}
        publicar.garantir_datasets_bigquery(cliente, {"destination": destino}, [])
        self.assertEqual([chamada.args[0].location for chamada in cliente.create_dataset.call_args_list], ["EU", "EU"])

        cliente.get_dataset.side_effect = None
        cliente.get_dataset.return_value = Mock(location="US")
        with self.assertRaisesRegex(ValueError, "esperado EU"):
            publicar.verificar_datasets_bigquery(cliente, destino["project"], ("dados_dev",), "EU", [])

    def test_raiz_do_projeto_define_o_env_e_o_estado(self):
        with TemporaryDirectory() as temporario:
            raiz_teste = Path(temporario)
            pacote_teste = raiz_teste / "bifrost"
            pacote_teste.mkdir()
            shutil.copy2(ambiente.RAIZ / "bifrost/__init__.py", pacote_teste / "__init__.py")
            shutil.copy2(ambiente.RAIZ / "bifrost/ambiente.py", pacote_teste / "ambiente.py")
            (raiz_teste / ".env").write_text("QA_ROOT_VALUE=raiz-do-projeto\n", encoding="utf-8")
            verificacao = (
                "from pathlib import Path; "
                "from bifrost.ambiente import DIRETORIO_ESTADO, RAIZ, obrigatorio; "
                "assert RAIZ == Path.cwd(); "
                "assert DIRETORIO_ESTADO == RAIZ; "
                "assert obrigatorio('QA_ROOT_VALUE') == 'raiz-do-projeto'"
            )
            ambiente_processo = {
                "PATH": os.environ.get("PATH", ""),
                "PYTHONPATH": str(raiz_teste),
            }
            subprocess.run(
                [sys.executable, "-c", verificacao], cwd=raiz_teste,
                env=ambiente_processo, check=True,
            )

    def test_destino_dev_e_conta_divergente_bloqueiam_publicacao(self):
        valores = dotenv_values(ambiente.RAIZ / ".env.example")
        regiao = valores["AWS_REGION"]
        valores["AWS_ACCOUNT_ID"] = "222222222222"
        with patch.dict(os.environ, valores, clear=True), patch.object(
            publicar, "bucket_da_regiao", return_value="bucket-ficticio"
        ), patch.object(publicar, "TERRAFORM") as terraform, patch.object(
            publicar.boto3, "Session"
        ) as criar_sessao:
            terraform.is_file.return_value = True
            origem_catalogo = next(iter(json.loads(valores["SOURCE_CATALOG"]).values()))
            tipo_origem = origem_catalogo["type"]
            if tipo_origem == "supabase":
                tipo_origem = "postgres"
            origem = {
                "type": tipo_origem, "secret_name": origem_catalogo["secret_name"],
                "secret_region": origem_catalogo["secret_region"], "secret_verified": False,
                "schemas": [origem_catalogo.get("database", "")],
            }
            schema_origem = origem_catalogo.get("database", "public")
            configuracao = cadastro.montar_configuracao(
                "piloto_dev", "dev", "FULL", None, regiao, ambiente.rede(regiao),
                "origem-ficticia", origem, schema_origem, "destino_producao", "staging_lab",
            )
            configuracao["source"]["timezone"] = "UTC"
            configuracao["full"]["max_parallel_tables"] = 4
            with self.assertRaisesRegex(ValueError, "dataset RAW de desenvolvimento"):
                publicar.publicar_pipeline(configuracao, True, [])
            self.assertEqual(configuracao["full"]["max_parallel_tables"], 4)
            criar_sessao.assert_not_called()

            configuracao["destination"]["raw_dataset"] = "destino_sandbox"
            configuracao["destination"]["temp_dataset"] = "destino_sandbox"
            with self.assertRaisesRegex(ValueError, "RAW e TEMP devem ser diferentes"):
                publicar.publicar_pipeline(configuracao, True, [])
            criar_sessao.assert_not_called()
            configuracao["destination"]["temp_dataset"] = "staging_lab"
            sessao = criar_sessao.return_value
            sessao.client.return_value.get_caller_identity.return_value = {"Account": "111111111111"}
            with self.assertRaisesRegex(ValueError, "conta AWS ativa não corresponde"):
                publicar.publicar_pipeline(configuracao, True, [])
            sessao.client.assert_called_once_with("sts")

    def test_configuracao_obrigatoria_ausente(self):
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaisesRegex(ValueError, "infraestrutura regional"):
                ambiente.rede("us-east-2")

    def test_rede_seleciona_recursos_da_regiao(self):
        valores = {
            "AWS_VPC_ID_US_EAST_1": "vpc-us",
            "AWS_SUBNET_ID_US_EAST_1": "subnet-us",
            "AWS_SECURITY_GROUP_ID_US_EAST_1": "sg-us",
            "GLUE_ARTIFACTS_BUCKET_US_EAST_1": "artifacts-us",
            "GLUE_NETWORK_CONNECTION_US_EAST_1": "network-us",
            "GLUE_BIGQUERY_CONNECTION_US_EAST_1": "bigquery-us",
            "BQ_SECRET_REGION_US_EAST_1": "us-east-1",
        }
        with patch.dict(os.environ, valores, clear=True):
            infraestrutura = ambiente.rede("us-east-1")
        self.assertEqual(infraestrutura["vpc_id"], "vpc-us")
        self.assertEqual(infraestrutura["subnet_id"], "subnet-us")
        self.assertEqual(infraestrutura["security_group_id"], "sg-us")
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaisesRegex(ValueError, "sem infraestrutura regional"):
                ambiente.rede("eu-west-1")

    def test_rede_incompativel_bloqueia_validacao_antes_do_s3(self):
        sessao = Mock()
        ec2 = sessao.client.return_value
        ec2.describe_subnets.return_value = {"Subnets": [{"State": "available", "VpcId": "vpc-alfa"}]}
        ec2.describe_security_groups.return_value = {"SecurityGroups": [{"VpcId": "vpc-beta"}]}
        infraestrutura = {
            "vpc_id": "vpc-alfa",
            "subnet_id": "subnet-alfa",
            "security_group_id": "sg-beta",
            "artifacts_bucket": "bucket-ficticio",
        }
        with self.assertRaisesRegex(ValueError, "VPC"):
            publicar.validar_infraestrutura_regional(sessao, infraestrutura, "us-east-2")
        sessao.client.assert_called_once_with("ec2")
