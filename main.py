"""Entrada única da interface e dos processos internos do Bifrost."""

import sys


def main() -> int:
    if "--publish" in sys.argv:
        sys.argv.remove("--publish")
        from bifrost.motor.gerenciamento_implantacao_aws.publicar import main as publicar

        return publicar()
    if "--rollback" in sys.argv:
        sys.argv.remove("--rollback")
        from bifrost.motor.gerenciamento_implantacao_aws.rollback import main as rollback

        return rollback()
    if "--remove" in sys.argv:
        sys.argv.remove("--remove")
        from bifrost.motor.gerenciamento_implantacao_aws.remover import main as remover

        return remover()
    if len(sys.argv) > 1:
        raise ValueError("Abra o Bifrost pela interface; argumentos desconhecidos.")
    from bifrost.ui.interface import main as abrir_interface

    return abrir_interface()


if __name__ == "__main__":
    raise SystemExit(main())
