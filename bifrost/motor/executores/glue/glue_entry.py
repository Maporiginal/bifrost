"""Entrada do AWS Glue para carga full."""

import argparse
import os

from bifrost.motor.executores.helper_shared_glue_lambda.alerts import enviar_alerta_erro


if __name__ == "__main__":
    argumentos = argparse.ArgumentParser(add_help=False)
    argumentos.add_argument("--SNS_ARN")
    parametros, _ = argumentos.parse_known_args()
    if parametros.SNS_ARN is not None:
        os.environ["SNS_ARN"] = parametros.SNS_ARN
    try:
        from bifrost.motor.executores.glue.full import main

        main()
    except Exception as erro:
        if type(erro).__name__ != "FullFalhou":
            enviar_alerta_erro("GLUE_FULL", None, "Falha estrutural antes da carga full")
        raise
