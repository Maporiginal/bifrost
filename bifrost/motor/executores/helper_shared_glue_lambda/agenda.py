"""Horários UTC dos ciclos regionais de incremental."""

from datetime import datetime, timezone


def horario_agendado(valor: str) -> datetime:
    if isinstance(valor, str) is False:
        raise ValueError("Horário agendado ausente ou inválido.")
    horario = datetime.fromisoformat(valor.replace("Z", "+00:00"))
    if horario.tzinfo is None or horario.utcoffset() is None:
        raise ValueError("Horário agendado deve incluir fuso UTC.")
    horario = horario.astimezone(timezone.utc)
    if horario.minute not in (0, 20, 40) or horario.second != 0 or horario.microsecond != 0:
        raise ValueError("Horário agendado fora dos ciclos de 20 minutos.")
    return horario


def ciclo_incremental_previsto(horario: datetime, intervalo: int) -> bool:
    if intervalo not in (20, 60, 180, 360, 480):
        raise ValueError("Frequência incremental não suportada pela agenda fixa.")
    minutos_do_dia = horario.hour * 60 + horario.minute
    return minutos_do_dia % intervalo == 0
