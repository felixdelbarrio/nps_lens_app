from __future__ import annotations

from typing import Any

# Association policy: no coverage target may relax the evidence requirements.
LINK_MIN_SHARED_TERMS = 2
# A product or channel match alone does not establish a shared failure.
LINK_CONTEXT_TERMS = frozenset(
    {
        "acceso",
        "seguridad",
        "login",
        "cuenta",
        "cuentas",
        "tarjeta",
        "tarjetas",
        "credito",
        "debito",
        "pago",
        "pagos",
        "transferencia",
        "transferencias",
        "saldo",
        "saldos",
        "movimientos",
        "consulta",
        "consultas",
        "comprobante",
        "comprobantes",
        "producto",
        "productos",
        "net",
        "cash",
        "operativa",
    }
)
LINK_MIN_SIMILARITY = 0.15
LINK_TOP_K_PER_INCIDENT = 5
HOTSPOT_MIN_TERM_OCCURRENCES = 3
LINK_MAX_DAYS_APART = 90
# Evidence samples are bounded; totals and organization metrics use all accepted pairs.
LINK_MAX_VISIBLE_INCIDENTS = 50
LINK_MAX_VISIBLE_COMMENTS = 50

LINK_MAX_FEATURES = 50000
LINK_EVIDENCE_CHUNK_SIZE = 128


def temporal_mask(
    comment_dates: Any, incident_dates: Any, max_days_apart: int = LINK_MAX_DAYS_APART
) -> Any:
    """Business association window: inclusive calendar days before the comment."""
    import numpy as np
    import pandas as pd

    def days(values):
        dates = pd.to_datetime(values, errors="coerce", utc=True)
        if isinstance(dates, pd.Series):
            return dates.dt.normalize()
        if isinstance(dates, pd.DatetimeIndex):
            return dates.normalize()
        return pd.DatetimeIndex([dates]).normalize()[0]

    delta = (days(comment_dates) - days(incident_dates)) / pd.Timedelta(days=1)
    return np.isfinite(delta) & (delta >= 0) & (delta <= max(0, int(max_days_apart)))


def temporal_scope_mask(
    comment_dates: Any, incident_dates: Any, max_days_apart: int = LINK_MAX_DAYS_APART
) -> Any:
    """Cheap envelope prefilter; individual pairs still pass temporal_mask."""
    import pandas as pd

    comments = pd.to_datetime(comment_dates, errors="coerce", utc=True).dropna()
    incidents = pd.to_datetime(incident_dates, errors="coerce", utc=True)
    if comments.empty:
        return incidents.notna() & False
    return (
        incidents.between(comments.min(), comments.max())
        | temporal_mask(comments.min(), incidents, max_days_apart)
        | temporal_mask(comments.max(), incidents, max_days_apart)
    )


def pairable_comment_mask(comment_dates: Any, incident_dates: Any, max_days_apart: int) -> Any:
    """Existence of a valid temporal pair without a Cartesian join.

    Search the latest preceding incident day for each comment. If even that day
    lies outside the lookback, no earlier incident can be a candidate.
    """
    import numpy as np
    import pandas as pd

    comments = pd.to_datetime(comment_dates, errors="coerce", utc=True).dt.normalize()
    incident_days = (
        pd.to_datetime(incident_dates, errors="coerce", utc=True).dt.normalize().dropna()
    )
    if incident_days.empty:
        return pd.Series(False, index=comments.index)
    days = np.unique(incident_days.to_numpy(dtype="datetime64[D]"))
    values = comments.to_numpy(dtype="datetime64[D]")
    positions = np.searchsorted(days, values, side="right") - 1
    delta = values - days[np.clip(positions, 0, len(days) - 1)]
    return pd.Series(
        comments.notna().to_numpy()
        & (positions >= 0)
        & (delta <= np.timedelta64(max_days_apart, "D")),
        index=comments.index,
    )


def pairable_incident_mask(comment_dates: Any, incident_dates: Any, max_days_apart: int) -> Any:
    """Existence of a following comment within the inclusive lookback interval."""
    import numpy as np
    import pandas as pd

    comments = pd.to_datetime(comment_dates, errors="coerce", utc=True).dt.normalize().dropna()
    incidents = pd.to_datetime(incident_dates, errors="coerce", utc=True).dt.normalize()
    if comments.empty:
        return pd.Series(False, index=incidents.index)
    days = np.unique(comments.to_numpy(dtype="datetime64[D]"))
    values = incidents.to_numpy(dtype="datetime64[D]")
    positions = np.searchsorted(days, values, side="left")
    delta = days[np.clip(positions, 0, len(days) - 1)] - values
    return pd.Series(
        incidents.notna().to_numpy()
        & (positions < len(days))
        & (delta <= np.timedelta64(max_days_apart, "D")),
        index=incidents.index,
    )


def evaluation_diagnostic(
    *,
    eligible: int = 0,
    candidate_count: int = 0,
    with_candidates: int = 0,
    matches: int = 0,
    reason: str = "",
) -> dict[str, Any]:
    state = (
        "MATCHED"
        if matches
        else "NOT_EVALUATED" if reason or not candidate_count else "EVALUATED_NO_MATCH"
    )
    reason = reason or ("no_candidates" if state == "NOT_EVALUATED" else "")
    messages = {
        "MATCHED": "Evidencia Helix ↔ VoC",
        "EVALUATED_NO_MATCH": "Candidatos evaluados sin vínculos aceptados",
        "NOT_EVALUATED": "Vínculos no evaluados: "
        + {
            "classification_pending": "clasificación de la lente activa pendiente",
            "evaluation_pending": "evaluación LLM pendiente",
            "no_candidates": "sin candidatos elegibles en la ventana",
            "channel_mapping_missing": "falta configurar la correspondencia Helix N1/N2 del canal seleccionado",
        }.get(reason, reason),
    }
    return dict(
        evaluation_state=state,
        evaluation_reason=reason,
        evaluation_message=messages[state],
        eligible_incidents=eligible,
        incidents_with_candidates=with_candidates,
        incidents_without_candidates=max(0, eligible - with_candidates),
        candidate_count=candidate_count,
    )


def accepted_evidence_pairs(
    links: Any, *, comments: Any, incidents: Any, min_similarity: float, max_days_apart: int
) -> Any:
    """Final business gate shared by lexical and LLM results, including cached imports."""
    import math

    import pandas as pd

    from nps_lens.domain.record_identity import analytical_response_ids
    from nps_lens.ingest.helix_dates import incident_creation_dates

    if not math.isfinite(min_similarity) or not 0 <= min_similarity <= 1:
        raise ValueError("La similitud mínima debe estar entre 0 y 1.")
    if not 0 <= max_days_apart <= 365:
        raise ValueError("La ventana de vinculación debe estar entre 0 y 365 días.")
    comment_dates = dict(zip(analytical_response_ids(comments), comments["Fecha"], strict=False))
    incident_dates = dict(
        zip(
            incidents["Incident Number"].astype(str),
            incident_creation_dates(incidents),
            strict=False,
        )
    )
    result = links.copy()
    result["nps_date"] = result["nps_id"].map(comment_dates)
    result["incident_date"] = result["incident_id"].map(incident_dates)
    similarity = pd.to_numeric(result["text_similarity"], errors="coerce")
    valid = similarity.between(min_similarity, 1) & temporal_mask(
        result["nps_date"], result["incident_date"], max_days_apart
    )
    result = result.loc[valid].copy()
    result["text_similarity"] = similarity.loc[valid]
    result = result.sort_values("text_similarity", ascending=False, kind="stable").drop_duplicates(
        ["incident_id", "nps_id"]
    )
    result.attrs.update(links.attrs)
    return result
