"""Temporal envelope of the existing analysis and its historical comparisons."""

from __future__ import annotations

import re
from calendar import monthrange
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any

import pandas as pd

from nps_lens.analytics.linking_policy import LINK_MAX_DAYS_APART
from nps_lens.ui.business import default_windows
from nps_lens.ui.population import POP_ALL, population_date_window


@dataclass(frozen=True)
class AnalysisHorizon:
    comment_start: date | None
    comment_end: date | None
    max_days_apart: int
    link_comment_start: date | None
    link_comment_end: date | None
    link_windows: tuple[tuple[date, date], ...] = ()

    @property
    def helix_start(self) -> date | None:
        return (
            self.link_comment_start - timedelta(days=self.max_days_apart)
            if self.link_comment_start
            else None
        )

    def mask(self, dates: Any, *, helix: bool = False) -> Any:
        dates = pd.to_datetime(dates, errors="coerce", utc=True).dt.date
        if helix:
            return self._link_mask(dates, lookback=self.max_days_apart)
        start, end = self.comment_start, self.comment_end
        return dates.between(start, end) if start and end else dates.notna() & False

    def _link_mask(self, dates: Any, *, lookback: int = 0) -> Any:
        windows = self.link_windows
        if not windows and self.link_comment_start and self.link_comment_end:
            windows = ((self.link_comment_start, self.link_comment_end),)
        mask = dates.notna() & False
        for start, end in windows:
            mask |= dates.between(start - timedelta(days=lookback), end)
        return mask

    def link_comment_mask(self, dates: Any) -> Any:
        return self._link_mask(pd.to_datetime(dates, errors="coerce", utc=True).dt.date)

    def payload(self) -> dict[str, Any]:
        return {
            "comment_start": self.comment_start.isoformat() if self.comment_start else None,
            "comment_end": self.comment_end.isoformat() if self.comment_end else None,
            "helix_start": self.helix_start.isoformat() if self.helix_start else None,
            "helix_end": self.link_comment_end.isoformat() if self.link_comment_end else None,
            "link_comment_start": (
                self.link_comment_start.isoformat() if self.link_comment_start else None
            ),
            "link_comment_end": (
                self.link_comment_end.isoformat() if self.link_comment_end else None
            ),
            "max_days_apart": self.max_days_apart,
            **(
                {
                    "link_windows": [
                        {
                            "comment_start": start.isoformat(),
                            "comment_end": end.isoformat(),
                            "helix_start": (
                                start - timedelta(days=self.max_days_apart)
                            ).isoformat(),
                        }
                        for start, end in self.link_windows
                    ]
                }
                if self.link_windows
                else {}
            ),
        }


def analysis_horizon(frame: pd.DataFrame, **scope: Any) -> AnalysisHorizon:
    """Keep the cumulative comment corpus independent of the monthly KPI baseline.

    The historical evolution and cumulative classification consume all observations
    through the selected period, independently of channel/NPS group. Helix continues
    to use only the selected linking period and its lookback window.
    """
    year, month = scope.get("pop_year") or POP_ALL, scope.get("pop_month") or POP_ALL
    days = int(scope.get("max_days_apart", LINK_MAX_DAYS_APART))
    if not 0 <= days <= 365:
        raise ValueError("La ventana debe estar entre 0 y 365 días.")
    current, _ = default_windows(frame, pop_year=year, pop_month=month)
    if current is None:
        return AnalysisHorizon(None, None, days, None, None)
    dates = pd.to_datetime(frame["Fecha"], errors="coerce", utc=True).dropna().dt.date
    start, end, month_filter = population_date_window(year, month)
    selected = dates
    if start and end:
        selected = selected.loc[
            selected.between(date.fromisoformat(start), date.fromisoformat(end))
        ]
    windows: tuple[tuple[date, date], ...] = ()
    if month_filter:
        selected = selected.loc[pd.to_datetime(selected).dt.month.eq(int(month_filter))]
        windows = tuple(
            (last.replace(day=1), last)
            for last in selected.groupby(pd.to_datetime(selected).dt.year).max()
        )
    return AnalysisHorizon(
        min(
            current.start,
            dates.min() if len(dates) else current.start,
            selected.min() if len(selected) else current.start,
        ),
        max(current.end, selected.max() if len(selected) else current.end),
        days,
        (
            (windows[0][0] if windows else date.fromisoformat(start) if start else selected.min())
            if len(selected)
            else None
        ),
        selected.max() if len(selected) else None,
        windows,
    )


def required_comments(frame: pd.DataFrame, **scope: Any) -> tuple[pd.DataFrame, AnalysisHorizon]:
    horizon = analysis_horizon(frame, **scope)
    return (
        frame.loc[horizon.mask(frame["Fecha"])] if "Fecha" in frame else frame,
        horizon,
    )


def eligible_helix(
    incidents: pd.DataFrame,
    horizon: AnalysisHorizon,
    assignments: list[str],
    *,
    comments: pd.DataFrame | None = None,
    require_channel_mapping: bool = False,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Context-loaded incidents sharing the channel, temporal and quality linking policy."""
    from nps_lens.analytics.linking_policy import pairable_incident_mask
    from nps_lens.analytics.nps_helix_link import annotate_incident_link_quality, nps_narrative_mask
    from nps_lens.domain.helix import SOURCE_SERVICE_N1, SOURCE_SERVICE_N2
    from nps_lens.domain.normalization import equivalence_key
    from nps_lens.ingest.helix_dates import incident_creation_dates
    from nps_lens.ingest.helix_incidents import deduplicate_helix_incidents, incident_number_series

    incidents = deduplicate_helix_incidents(incidents)
    keys = {equivalence_key(value) for value in assignments if equivalence_key(value)}
    if require_channel_mapping and not keys:
        incidents = incidents.iloc[:0]
    if keys:
        n1 = incidents.get(SOURCE_SERVICE_N1, pd.Series("", index=incidents.index)).map(
            equivalence_key
        )
        n2 = (
            incidents.get(SOURCE_SERVICE_N2, pd.Series("", index=incidents.index))
            .astype(str)
            .map(lambda value: any(equivalence_key(token) in keys for token in value.split(",")))
        )
        incidents = incidents.loc[n1.isin(keys) | n2]
    occurrence = incident_creation_dates(incidents)
    envelope = horizon.mask(occurrence, helix=True)
    period = envelope
    if comments is not None:
        dates = comments.get("Fecha", pd.Series(pd.NaT, index=comments.index))
        period = envelope & pairable_incident_mask(
            dates.loc[nps_narrative_mask(comments)], occurrence, horizon.max_days_apart
        )
    window = annotate_incident_link_quality(incidents.loc[period])
    identified = incident_number_series(window).ne("")
    window.loc[~identified, "Causal Match Eligible"] = False
    window.loc[~identified, "Causal Exclusion Reason"] = "Identificador de incidencia ausente"
    eligible = window.loc[window["Causal Match Eligible"]]
    eligible.attrs["window_total"] = len(window)
    eligible.attrs["without_temporal_pair"] = int(envelope.sum() - period.sum())
    return incidents, eligible


def calendar_months(dates: pd.Series[Any]) -> pd.Series[Any]:
    """Use the same UTC calendar date convention as the analytical horizon."""
    return pd.to_datetime(dates, errors="coerce", utc=True).dt.strftime("%Y-%m").fillna("")


def classification_month(value: str) -> str:
    if not re.fullmatch(r"[0-9]{4}-(0[1-9]|1[0-2])", value) or value.startswith("0000"):
        raise ValueError("El mes de clasificación debe ser AAAA-MM.")
    return value


def classification_month_horizon(value: str) -> AnalysisHorizon:
    start = date.fromisoformat(f"{classification_month(value)}-01")
    end = start.replace(day=monthrange(start.year, start.month)[1])
    return AnalysisHorizon(start, end, 0, None, None)


def monthly_coverage(
    months: pd.Series[Any], processed: pd.Series[Any]
) -> dict[str, dict[str, int]]:
    counts = (
        pd.DataFrame({"month": months, "processed": processed.astype(int)})
        .groupby("month")["processed"]
        .agg(["size", "sum"])
    )
    return {
        str(month): {
            "total": int(row["size"]),
            "received": int(row["sum"]),
            "pending": int(row["size"] - row["sum"]),
        }
        for month, row in counts.iterrows()
    }
