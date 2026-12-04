"""Regression tests for the temporal filters used by the dashboard and reports."""

from datetime import date

import pandas as pd
import pytest

from nps_lens.services.dashboard_service import DashboardService
from nps_lens.ui.business import PeriodWindow, slice_by_window


@pytest.fixture
def period_frame() -> pd.DataFrame:
    frame = pd.DataFrame(
        {
            "Fecha": pd.to_datetime(
                [
                    "2025-08-03",
                    "2026-07-31 23:59",
                    "2026-08-01",
                    "2026-08-31 23:59:59",
                    "2026-09-01",
                    None,
                ],
                format="mixed",
            ),
            "ID": ["a", "b", "c", "d", "e", "f"],
        },
        index=[1, 1, 3, 3, 5, 5],
    )
    frame.attrs["source"] = "synthetic"
    return frame


@pytest.mark.parametrize(
    ("year", "month", "expected"),
    [
        ("Todos", "Todos", ["a", "b", "c", "d", "e", "f"]),
        ("2026", "Todos", ["b", "c", "d", "e"]),
        ("Todos", "08", ["a", "c", "d"]),
        ("2026", "08", ["c", "d"]),
        ("2024", "08", []),
    ],
)
def test_population_filter_preserves_selection(period_frame, year, month, expected):
    service = object.__new__(DashboardService)
    original = period_frame.copy(deep=True)
    selected = service._apply_population_filters(period_frame, year, month)
    pd.testing.assert_frame_equal(selected, original.loc[original["ID"].isin(expected)])
    assert selected.attrs == original.attrs
    pd.testing.assert_frame_equal(period_frame, original)


@pytest.mark.parametrize("timezone", [None, "Europe/Madrid"])
def test_slice_by_window_preserves_calendar_boundaries(period_frame, timezone):
    if timezone:
        period_frame["Fecha"] = period_frame["Fecha"].dt.tz_localize(timezone)
    original = period_frame.copy(deep=True)
    window = PeriodWindow(date(2026, 8, 1), date(2026, 8, 31))
    selected = slice_by_window(period_frame, window)
    assert selected["ID"].tolist() == ["c", "d"]
    assert selected["Fecha"].dtype == original["Fecha"].dtype
    assert selected.attrs["source"] == "synthetic"
    assert selected.attrs["period_window"] == window
    pd.testing.assert_frame_equal(period_frame, original)


def test_slice_by_window_all_missing_dates_is_empty(period_frame):
    window = PeriodWindow(date(2026, 8, 1), date(2026, 8, 31))
    selected = slice_by_window(period_frame.assign(Fecha=pd.NaT), window)
    assert selected.empty
    assert selected.attrs["period_window"] == window
