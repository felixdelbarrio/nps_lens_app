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


def normalize_text_similarity(scores: Any) -> Any:
    """Correct only float32 cosine roundoff at unity, never malformed scores."""
    import numpy as np

    return np.where(np.abs(scores - 1.0) <= 4 * np.finfo(np.float32).eps, 1.0, scores)


def temporal_mask(
    comment_dates: Any, incident_dates: Any, max_days_apart: int = LINK_MAX_DAYS_APART
) -> Any:
    """Business association window: inclusive calendar days before the comment."""
    import numpy as np
    import pandas as pd

    def days(values):
        dates = pd.to_datetime(values, errors="coerce", utc=True, format="mixed")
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

    comments = (
        pd.to_datetime(comment_dates, errors="coerce", utc=True, format="mixed")
        .dt.normalize()
        .dropna()
    )
    incidents = pd.to_datetime(
        incident_dates, errors="coerce", utc=True, format="mixed"
    ).dt.normalize()
    if comments.empty:
        return incidents.notna() & False
    return incidents.between(comments.min() - pd.Timedelta(days=max_days_apart), comments.max())


def pairable_comment_mask(comment_dates: Any, incident_dates: Any, max_days_apart: int) -> Any:
    """Existence of a valid temporal pair without a Cartesian join.

    Search the latest preceding incident day for each comment. If even that day
    lies outside the lookback, no earlier incident can be a candidate.
    """
    import numpy as np
    import pandas as pd

    comments = pd.to_datetime(
        comment_dates, errors="coerce", utc=True, format="mixed"
    ).dt.normalize()
    incident_days = (
        pd.to_datetime(incident_dates, errors="coerce", utc=True, format="mixed")
        .dt.normalize()
        .dropna()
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

    comments = (
        pd.to_datetime(comment_dates, errors="coerce", utc=True, format="mixed")
        .dt.normalize()
        .dropna()
    )
    incidents = pd.to_datetime(
        incident_dates, errors="coerce", utc=True, format="mixed"
    ).dt.normalize()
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
    from nps_lens.ingest.helix_incidents import incident_number_series

    if not math.isfinite(min_similarity) or not 0 <= min_similarity <= 1:
        raise ValueError("La similitud mínima debe estar entre 0 y 1.")
    if not 0 <= max_days_apart <= 365:
        raise ValueError("La ventana de vinculación debe estar entre 0 y 365 días.")

    def unique_dates(ids: Any, dates: Any) -> Any:
        # Never attach evidence to an arbitrary row when its identity is ambiguous.
        unique = ids.ne("") & ~ids.duplicated(keep=False)
        return pd.Series(dates.loc[unique].to_numpy(), index=ids.loc[unique])

    comment_ids = analytical_response_ids(comments)
    comment_dates = unique_dates(
        comment_ids, comments.get("Fecha", pd.Series(pd.NaT, index=comments.index))
    )
    incident_ids = incident_number_series(incidents)
    incident_dates = unique_dates(incident_ids, incident_creation_dates(incidents))
    result = links.copy()
    result["nps_date"] = result["nps_id"].map(comment_dates)
    result["incident_date"] = result["incident_id"].map(incident_dates)
    similarity = pd.Series(
        normalize_text_similarity(
            pd.to_numeric(result["text_similarity"], errors="coerce").to_numpy(
                dtype=float, na_value=float("nan")
            )
        ),
        index=result.index,
    )
    valid = similarity.between(min_similarity, 1) & temporal_mask(
        result["nps_date"], result["incident_date"], max_days_apart
    )
    result = result.loc[valid].copy()
    result["text_similarity"] = similarity.loc[valid]
    result = result.sort_values("text_similarity", ascending=False, kind="stable").drop_duplicates(
        ["incident_id", "nps_id"]
    )
    result.attrs.update(links.attrs)
    result.attrs.update(
        evaluation_diagnostic(
            eligible=int(links.attrs.get("eligible_incidents", len(incidents))),
            candidate_count=int(links.attrs.get("candidate_count", len(links))),
            with_candidates=int(
                links.attrs.get("incidents_with_candidates", links["incident_id"].nunique())
            ),
            matches=len(result),
            reason=str(links.attrs.get("evaluation_reason", "")) if links.empty else "",
        )
    )
    return result
