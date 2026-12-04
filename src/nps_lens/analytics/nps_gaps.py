"""Monthly topic-to-itself NPS comparisons, shared by every analytical surface."""

from dataclasses import dataclass

import pandas as pd

from nps_lens.analytics.drivers import grouped_driver_stats
from nps_lens.analytics.signal_quality import actionable_rows
from nps_lens.core.metrics import summarize
from nps_lens.domain.survey_scope import filter_channels
from nps_lens.domain.topic_labels import topic_paths
from nps_lens.settings import DEFAULT_UI_MIN_N_NPS_GAPS
from nps_lens.ui.business import PeriodWindow, default_windows, slice_by_window

COMPARISON_BASIS = "same_topic_previous_month_v1"


@dataclass(frozen=True)
class NpsGaps:
    rows: pd.DataFrame
    base_nps: float | None
    base_n: int


def _topic_population(frame: pd.DataFrame, dimension: str, channel: str) -> pd.DataFrame:
    scoped = filter_channels(frame, channel)
    if dimension not in scoped or "NPS" not in scoped:
        return pd.DataFrame(columns=[dimension, "NPS"])
    scoped = actionable_rows(scoped)
    if dimension == "Subpalanca" and "Palanca" in scoped:
        scoped = scoped.assign(Subpalanca=topic_paths(scoped))
    labels = scoped[dimension].astype("string").fillna("").str.strip()
    return scoped.loc[labels.ne("")].assign(**{dimension: labels})


def order_gap_rows(rows: pd.DataFrame) -> pd.DataFrame:
    """Worst deterioration first; missing comparisons last; stable business ties."""
    return rows.sort_values(
        ["gap_vs_base", "n", "value"],
        ascending=[True, False, True],
        na_position="last",
        kind="stable",
    ).reset_index(drop=True)


def nps_gaps(
    current: pd.DataFrame,
    baseline: pd.DataFrame,
    dimension: str,
    *,
    channel: str = "Todos",
    min_n: int = DEFAULT_UI_MIN_N_NPS_GAPS,
) -> NpsGaps:
    if min_n < 1:
        raise ValueError("El mínimo de respuestas válidas debe ser positivo.")
    selected = _topic_population(current, dimension, channel)
    previous = _topic_population(baseline, dimension, channel)
    base = summarize(previous)
    base_nps = base.nps_classic_pp if base.n else None
    rows = (
        grouped_driver_stats(selected, dimension)
        .rename(columns={dimension: "value", "det_count": "detractors"})
        .drop(columns=["pro_count"])
    )
    prior = grouped_driver_stats(previous, dimension)[[dimension, "valid_n", "nps"]].rename(
        columns={dimension: "value", "valid_n": "base_n", "nps": "base_nps"}
    )
    rows = rows.merge(prior, on="value", how="left", validate="one_to_one")
    rows["base_n"] = rows["base_n"].fillna(0).astype(int)
    rows["dimension"] = dimension
    rows["sample_share"] = rows["n"] / len(selected) if len(selected) else 0.0
    rows["comparison_status"] = "comparable"
    rows.loc[(rows["valid_n"] < min_n) | (rows["base_n"] < min_n), "comparison_status"] = (
        "insufficient_sample"
    )
    rows.loc[rows["base_n"].eq(0), "comparison_status"] = "missing_baseline"
    rows["gap_vs_base"] = (rows["nps"] - rows["base_nps"]).where(
        rows["comparison_status"].eq("comparable")
    )
    return NpsGaps(order_gap_rows(rows), base_nps, base.n)


@dataclass(frozen=True)
class GapPopulation:
    current: pd.DataFrame
    baseline: pd.DataFrame
    current_window: PeriodWindow | None
    base_window: PeriodWindow | None


def select_gap_population(
    history: pd.DataFrame, *, pop_year: str = "Todos", pop_month: str = "Todos"
) -> GapPopulation:
    current, base = default_windows(history, pop_year=pop_year, pop_month=pop_month)
    return GapPopulation(
        slice_by_window(history, current) if current else history.iloc[:0],
        slice_by_window(history, base) if base else history.iloc[:0],
        current,
        base,
    )
