"""Limpeza conservadora de recursos de uma primeira publicação interrompida."""

import hashlib

from bifrost.motor.gerenciamento_implantacao_aws import remover
from bifrost.motor.gerenciamento_implantacao_aws.implantacoes import chave_estado, ler_json_s3, versao_atual
from bifrost.motor.gerenciamento_implantacao_aws.recuperacao_estado import (
    atributos_por_endereco, consultar_recurso, enderecos_terraform,
)
from bifrost.motor.gerenciamento_implantacao_aws.regional import bucket_da_regiao
from botocore.exceptions import ClientError


def conferir_recursos_da_tentativa(sessao, configuracao: dict, conta: str) -> dict:
    """Recusa recursos existentes que não estejam associados ao estado do pipeline."""
    bucket = bucket_da_regiao(configuracao["aws_region"])
    pipeline = configuracao["pipeline_id"]
    ambiente = configuracao["environment"]
    configuracao["storage"] = {
        "bucket": bucket,
        "config_key": f"bifrost/{ambiente}/{pipeline}/implantacao/configuracao-publicada.json",
    }
    estado = ler_json_s3(sessao.client("s3"), chave_estado(configuracao), bucket)
    atributos = atributos_por_endereco(estado)
    enderecos = enderecos_terraform(configuracao, conta)
    enderecos_esperados = {endereco["address"] for endereco in enderecos}
    politica_ecr = "aws_ecr_repository_policy.lambda_runtime"
    enderecos_esperados.add(politica_ecr)
    if politica_ecr in atributos:
        remover.validar_pertencimento_recurso("aws_ecr_repository_policy", atributos[politica_ecr], configuracao)
    desconhecidos = set(atributos) - enderecos_esperados
    if len(desconhecidos) > 0:
        raise RuntimeError("O estado contém recursos inesperados; limpeza bloqueada: " + ", ".join(sorted(desconhecidos)))
    prefixo = f"bifrost/{ambiente}/{pipeline}"
    chaves = {configuracao["storage"]["config_key"], f"{prefixo}/_control/config.json"}
    if configuracao["aws_region"] == "sa-east-1":
        chaves.add(f"{prefixo}/config.json")
    encontrados = []
    for endereco in enderecos:
        recurso = consultar_recurso(
            sessao, endereco, configuracao, bucket, conta, pipeline.replace("_", "-"), chaves,
        )
        if recurso["exists"] is False:
            continue
        encontrados.append(endereco["address"])
        if endereco["address"] not in atributos:
            raise RuntimeError("Recurso existente fora do estado; limpeza bloqueada: " + endereco["name"])
        tipo = endereco["address"].split(".", 1)[0]
        remover.validar_pertencimento_recurso(tipo, atributos[endereco["address"]], configuracao)
    return {"estado_existe": estado is not None, "recursos_encontrados": encontrados}


def limpar_primeira_tentativa(sessao, configuracao: dict, tentativa: dict, validar_proprietario=None) -> None:
    if tentativa.get("first_owned") is not True or tentativa.get("previous_release_id") is not None:
        raise RuntimeError("A tentativa não comprova primeira publicação; limpeza bloqueada.")
    conta = sessao.client("sts").get_caller_identity()["Account"]
    if conta != tentativa.get("account") or configuracao["aws_region"] != tentativa.get("region"):
        raise RuntimeError("Conta ou região diverge da tentativa; limpeza bloqueada.")
    if versao_atual(sessao, configuracao) is not None:
        raise RuntimeError("Já existe uma release válida; limpeza de primeira publicação bloqueada.")
    bucket = bucket_da_regiao(configuracao["aws_region"])
    try:
        sessao.client("s3").head_object(Bucket=bucket, Key=chave_estado(configuracao) + ".tflock")
    except ClientError as erro:
        if erro.response["Error"]["Code"] not in {"NoSuchKey", "404", "NotFound"}:
            raise
    else:
        raise RuntimeError("Terraform ainda possui um lock para o pipeline; limpeza bloqueada.")
    inventario = conferir_recursos_da_tentativa(sessao, configuracao, conta)
    if validar_proprietario is not None:
        validar_proprietario()
    remover.marcar_pipeline_desabilitado(configuracao)
    if inventario["estado_existe"] is True:
        resumo, ambiente, plano = remover.preparar_plano(configuracao, permitir_parcial=True)
        enderecos = {endereco["address"] for endereco in enderecos_terraform(configuracao, conta)}
        enderecos.add("aws_ecr_repository_policy.lambda_runtime")
        if set(resumo["recursos_terraform"]).issubset(enderecos) is False:
            raise RuntimeError("O plano de limpeza contém recursos inesperados.")
        if validar_proprietario is not None:
            validar_proprietario()
        remover.executar_remocao(
            configuracao, resumo, ambiente, plano, permitir_parcial=True,
            validar_proprietario=validar_proprietario,
        )
    final = conferir_recursos_da_tentativa(sessao, configuracao, conta)
    if len(final["recursos_encontrados"]) > 0:
        raise RuntimeError("A limpeza não removeu todos os recursos individuais; nova tentativa necessária.")
    if tentativa.get("configuration_preexisting") is False:
        resumo_esperado = tentativa.get("configuration_sha256")
        if resumo_esperado is None:
            return
        cliente_s3 = sessao.client("s3")
        chave = configuracao["storage"]["config_key"]
        try:
            resposta = cliente_s3.get_object(Bucket=bucket, Key=chave)
        except ClientError as erro:
            if erro.response["Error"]["Code"] in {"NoSuchKey", "404", "NotFound"}:
                return
            raise
        resumo_atual = hashlib.sha256(resposta["Body"].read()).hexdigest()
        if resumo_atual != resumo_esperado:
            raise RuntimeError("Configuração S3 mudou após a tentativa; remoção bloqueada.")
        if validar_proprietario is not None:
            validar_proprietario()
        cliente_s3.delete_object(Bucket=bucket, Key=chave, IfMatch=resposta["ETag"])
    elif tentativa.get("configuration_preexisting") is True and tentativa.get("configuration_sha256") is not None:
        chave_backup = tentativa.get("configuration_backup_key")
        resumo_backup = tentativa.get("configuration_backup_sha256")
        if chave_backup is None or resumo_backup is None:
            raise RuntimeError("Backup da configuração anterior ausente; recuperação bloqueada.")
        cliente_s3 = sessao.client("s3")
        chave = configuracao["storage"]["config_key"]
        resposta = cliente_s3.get_object(Bucket=bucket, Key=chave)
        conteudo_atual = resposta["Body"].read()
        backup = cliente_s3.get_object(Bucket=bucket, Key=chave_backup)["Body"].read()
        if hashlib.sha256(backup).hexdigest() != resumo_backup:
            raise RuntimeError("Backup da configuração anterior não passou na verificação.")
        if hashlib.sha256(conteudo_atual).hexdigest() != tentativa["configuration_sha256"]:
            if conteudo_atual == backup:
                return
            raise RuntimeError("Configuração S3 mudou após a tentativa; restauração bloqueada.")
        if validar_proprietario is not None:
            validar_proprietario()
        cliente_s3.put_object(Bucket=bucket, Key=chave, Body=backup, ContentType="application/json", IfMatch=resposta["ETag"])
