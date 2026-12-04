from __future__ import annotations

import calendar
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any, Optional

import numpy as np
import pandas as pd

from nps_lens.ui.population import POP_ALL


@dataclass(frozen=True)
class PeriodWindow:
    start: date
    end: date


def _anchor_month(
    dates: pd.Series[Any], pop_year: str, pop_month: str
) -> tuple[Optional[int], Optional[int]]:
    year = str(pop_year or POP_ALL).strip()
    month = str(pop_month or POP_ALL).strip()
    try:
        if year != POP_ALL and month != POP_ALL and 1 <= int(month) <= 12:
            return int(year), int(month)
        selected = dates.dropna()
        if year != POP_ALL:
            selected = selected.loc[selected.dt.year.eq(int(year))]
        if month != POP_ALL:
            selected = selected.loc[selected.dt.month.eq(int(month))]
        if not selected.empty:
            anchor = selected.max()
            return int(anchor.year), int(anchor.month)
    except ValueError:
        pass
    return None, None


def selected_month_label(
    *,
    pop_year: str = "",
    pop_month: str = "",
    df: Optional[pd.DataFrame] = None,
) -> str:
    """Return a business-friendly label for the selected context month."""
    months = {
        1: "Enero",
        2: "Febrero",
        3: "Marzo",
        4: "Abril",
        5: "Mayo",
        6: "Junio",
        7: "Julio",
        8: "Agosto",
        9: "Septiembre",
        10: "Octubre",
        11: "Noviembre",
        12: "Diciembre",
    }

    dates = (
        pd.to_datetime(df["Fecha"], errors="coerce")
        if df is not None and "Fecha" in df.columns
        else pd.Series(dtype="datetime64[ns]")
    )
    anchor_year, anchor_month = _anchor_month(dates, pop_year, pop_month)

    if anchor_year is None or anchor_month is None or not (1 <= anchor_month <= 12):
        return "periodo seleccionado"

    return f"{months.get(anchor_month, 'Mes')} {anchor_year}"


def default_windows(
    df: pd.DataFrame,
    days: int = 14,
    *,
    pop_year: str = "",
    pop_month: str = "",
) -> tuple[Optional[PeriodWindow], Optional[PeriodWindow]]:
    """Return default (current, baseline) windows aligned to the selected context month.

    - current: selected natural month in context; if no explicit month is selected,
      the latest month available in the dataframe
    - baseline: previous calendar month, without skipping months
    """
    del days
    if "Fecha" not in df.columns:
        return None, None
    dts = pd.to_datetime(df["Fecha"], errors="coerce")
    dts = dts.dropna()
    if dts.empty:
        return None, None

    anchor_year, anchor_month = _anchor_month(dts, pop_year, pop_month)
    if anchor_year is None or anchor_month is None:
        return None, None

    current_start = date(anchor_year, anchor_month, 1)
    current_end_natural = date(
        anchor_year,
        anchor_month,
        calendar.monthrange(anchor_year, anchor_month)[1],
    )

    dates_only = dts.dt.date
    current_month_mask = (dates_only >= current_start) & (dates_only <= current_end_natural)
    current_month_dates = dts.loc[current_month_mask]
    current_end = (
        current_month_dates.max().date() if not current_month_dates.empty else current_end_natural
    )
    current_window = PeriodWindow(current_start, current_end)

    baseline_end = current_start - timedelta(days=1)
    baseline_start = baseline_end.replace(day=1)
    baseline_window = PeriodWindow(baseline_start, baseline_end)

    return current_window, baseline_window


def context_period_days(df: pd.DataFrame, *, minimum: int = 1) -> int:
    """Return the full active context span in days.

    The app already scopes data by the selected context/time period, so charts that
    should follow that context must use this full span rather than an extra UI slider.
    """
    if "Fecha" not in df.columns:
        return int(max(1, minimum))
    dts = pd.to_datetime(df["Fecha"], errors="coerce").dropna()
    if dts.empty:
        return int(max(1, minimum))
    span = int((dts.max().date() - dts.min().date()).days) + 1
    return int(max(int(minimum), span))


def slice_by_window(df: pd.DataFrame, w: PeriodWindow) -> pd.DataFrame:
    if "Fecha" not in df.columns:
        return df.iloc[0:0].copy()
    dates = pd.to_datetime(df["Fecha"], errors="coerce")
    # Preserve the local calendar day of timezone-aware timestamps.
    calendar_dates = dates.dt.tz_localize(None) if dates.dt.tz is not None else dates
    mask = (calendar_dates >= pd.Timestamp(w.start)) & (
        calendar_dates < pd.Timestamp(w.end) + pd.Timedelta(days=1)
    )
    out = df.loc[mask].copy()
    out["Fecha"] = dates.loc[mask]
    out.attrs["period_window"] = w
    return out


def safe_mean(series: pd.Series) -> float:
    s = pd.to_numeric(series, errors="coerce")
    if s.dropna().empty:
        return float("nan")
    return float(np.nanmean(s))
