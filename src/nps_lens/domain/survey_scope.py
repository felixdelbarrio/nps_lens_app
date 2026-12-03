"""Canonical survey population and independent taxonomy scope."""

from __future__ import annotations

import unicodedata
from typing import Any, Literal, cast

import pandas as pd

SurveyType = Literal["canal", "termico"]
SURVEY_TYPES = ("canal", "termico")
DEFAULT_SURVEY_TYPE: SurveyType = "canal"


def normalized_label(value: str) -> str:
    return " ".join(
        unicodedata.normalize("NFKD", value).encode("ascii", "ignore").decode().casefold().split()
    )


def survey_type(value: str) -> SurveyType:
    key = normalized_label(value)
    if key not in SURVEY_TYPES:
        raise ValueError("Tipo de NPS inválido: selecciona Canal o Térmico.")
    return cast(SurveyType, key)


def taxonomy_scope_key(owner: str, kind: str, channel: str = "Todos") -> str:
    # The historic owner key is migrated explicitly, never used as a fallback.
    normalized = channel.strip().casefold()
    return f"{owner}:survey:{kind}" + (
        f":channel:{normalized}" if normalized not in {"", "todos"} else ""
    )


def survey_label(kind: str) -> str:
    return {"canal": "Canal", "termico": "Térmico"}.get(kind, "Sin asignar")


# Keep App as the existing wire/data value; the UI presents it as Móvil.
# Analysis choices and source values are different contracts: thermal surveys
# retain historical Other rows, but those rows are only presented within Todos.
_ANALYSIS_CHANNELS = {
    "canal": ("Todos", "Web", "App"),
    "termico": ("Todos", "Web", "App", "BBVA"),
}
CHANNELS_BY_SURVEY = {
    "canal": _ANALYSIS_CHANNELS["canal"][1:],
    "termico": (*_ANALYSIS_CHANNELS["termico"][1:], "Otros Canales"),
}


def analysis_channels(kind: str) -> list[str]:
    return list(_ANALYSIS_CHANNELS[survey_type(kind)])


def publication_channel(kind: str, value: str) -> str:
    """New editions must use an active analysis choice, never relabel old data."""
    channel = canonical_channel(value)
    if channel not in analysis_channels(kind):
        raise ValueError(
            "Canal de análisis no válido para publicar: selecciona un canal disponible o Todos."
        )
    return channel


_CHANNEL_ALIASES = {
    "web": "Web",
    "app": "App",
    "movil": "App",
    "mobile": "App",
    "banca movil": "App",
    "bbva movil": "App",
    "app movil": "App",
    "app bbva": "App",
    "bbva app": "App",
    "banca web": "Web",
    "bbva web": "Web",
    "bbva": "BBVA",
    "bbva en general": "BBVA",
    "general": "BBVA",
    "otros": "Otros Canales",
    "otros canales": "Otros Canales",
    "todos": "Todos",
    "all": "Todos",
}


def canonical_channel(value: str) -> str:
    label = str(value or "").strip()
    return _CHANNEL_ALIASES.get(normalized_label(label), label)


def canonical_channels(values: pd.Series[Any]) -> pd.Series[Any]:
    """Normalize each distinct source label once, including categorical inputs."""
    labels = values.astype("string").fillna("")
    mapping = {
        str(value): canonical_channel(str(value)) for value in labels.drop_duplicates().tolist()
    }
    return labels.map(mapping).astype(object)


def upload_channel(kind: str, value: str) -> str:
    channel = canonical_channel(value)
    if channel not in ("Todos", *CHANNELS_BY_SURVEY[survey_type(kind)]):
        raise ValueError("El canal seleccionado no es válido para este tipo de NPS.")
    return channel


def ingest_scope_channel(kind: str, value: str = "") -> str:
    """Canal imports are single-channel; thermal imports retain the whole file."""
    kind = survey_type(kind)
    selected = upload_channel(kind, value or ("Web" if kind == "canal" else "Todos"))
    if kind == "canal" and selected == "Todos":
        raise ValueError("Para NPS Canal selecciona Web o Móvil antes de cargar.")
    if kind == "termico" and selected != "Todos":
        raise ValueError("NPS Térmico se carga completo: selecciona Todos.")
    return selected


def deletion_channel(kind: str, value: str = "Todos") -> str:
    """The deletion scope refers to whole uploads, not to individual responses."""
    selected = upload_channel(kind, value)
    if kind == "termico" and selected != "Todos":
        raise ValueError("El borrado de NPS Térmico se realiza por carga completa.")
    return selected


def filter_channels(frame: pd.DataFrame, channel: str | None) -> pd.DataFrame:
    """Explicit selection never falls back to all on an empty country/channel."""
    selected = canonical_channel(channel or "Todos")
    if selected == "Todos":
        return frame
    if "Canal" not in frame:
        return frame.iloc[:0]
    return frame.loc[canonical_channels(frame["Canal"]).str.casefold().eq(selected.casefold())]
