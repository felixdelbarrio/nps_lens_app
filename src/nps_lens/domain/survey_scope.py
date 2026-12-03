"""Canonical survey population and independent taxonomy scope."""
from __future__ import annotations

import unicodedata
from typing import Literal, cast

SurveyType = Literal["canal", "termico"]
SURVEY_TYPES = ("canal", "termico")
DEFAULT_SURVEY_TYPE: SurveyType = "canal"


def normalized_label(value: str) -> str:
    return " ".join(unicodedata.normalize("NFKD", value).encode("ascii", "ignore").decode().casefold().split())


def survey_type(value: str) -> SurveyType:
    key = normalized_label(value)
    if key not in SURVEY_TYPES:
        raise ValueError("Tipo de NPS inválido: selecciona Canal o Térmico.")
    return cast(SurveyType, key)


def taxonomy_scope_key(owner: str, kind: str, channel: str = "Todos") -> str:
    # The historic owner key is migrated explicitly, never used as a fallback.
    return f"{owner}:survey:{kind}" + (f":channel:{channel.strip().casefold()}" if channel.strip().casefold() not in {"", "todos"} else "")


def survey_label(kind: str) -> str:
    return {"canal": "Canal", "termico": "Térmico"}.get(kind, "Sin asignar")
