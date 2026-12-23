"""Cronometragem local da publicação, sem registrar entradas dos serviços."""

import time
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone


CRONOMETRO = ContextVar("cronometro_publicacao", default=None)


@contextmanager
def cronometrar_publicacao():
    inicio = time.monotonic()
    tempos = {}
    pilha = []
    token = CRONOMETRO.set((tempos, pilha))
    try:
        yield
    finally:
        CRONOMETRO.reset(token)
        total = time.monotonic() - inicio
        print(f"TEMPO: RESUMO — total {total:.2f}s; tempos exclusivos por etapa.", flush=True)
        for nome, (segundos, chamadas) in sorted(tempos.items(), key=lambda etapa: -etapa[1][0]):
            print(f"TEMPO: RESUMO — {nome}: {segundos:.2f}s em {chamadas} chamada(s).", flush=True)
        restante = max(0, total - sum(segundos for segundos, chamadas in tempos.values()))
        print(f"TEMPO: RESUMO — Outras operações do publicador: {restante:.2f}s.", flush=True)


@contextmanager
def medir_etapa(nome: str):
    cronometro = CRONOMETRO.get()
    if cronometro is None:
        yield
        return
    tempos, pilha = cronometro
    inicio = time.monotonic()
    pilha.append(0.0)
    print(f"TEMPO: INICIO — {datetime.now(timezone.utc).isoformat(timespec='seconds')} {nome}", flush=True)
    resultado = "OK"
    try:
        yield
    except BaseException:
        resultado = "ERRO"
        raise
    finally:
        duracao = time.monotonic() - inicio
        tempo_interno = pilha.pop()
        if len(pilha) > 0:
            pilha[-1] += duracao
        acumulado, chamadas = tempos.get(nome, (0.0, 0))
        tempos[nome] = (acumulado + max(0, duracao - tempo_interno), chamadas + 1)
        fim = datetime.now(timezone.utc).isoformat(timespec="seconds")
        print(f"TEMPO: FIM — {fim} {nome}: {duracao:.2f}s ({resultado})", flush=True)


def medir_chamada(nome, funcao, *argumentos, **opcoes):
    with medir_etapa(nome):
        return funcao(*argumentos, **opcoes)
