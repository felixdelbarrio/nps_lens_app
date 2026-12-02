from datetime import date

import pandas as pd
import pytest

from nps_lens.core.nps_math import daily_metrics, month_to_date_metrics
from nps_lens.services.analytics.kpis_service import (
    build_period_aggregates,
    build_period_kpis,
    selected_month_frame,
)
from nps_lens.ui.business import default_windows
from nps_lens.ui.population import POP_ALL


def frame():
    return pd.DataFrame(
        {
            "Fecha": pd.to_datetime(
                [
                    "2025-12-29",
                    "2025-12-30",
                    "2025-12-30",
                    "2025-12-30",
                    "2026-01-01",
                    "2026-01-02",
                    "2026-01-02",
                    "2026-01-04",
                    "2026-03-01",
                    "2026-03-02",
                    "2026-04-01",
                ]
            ),
            "NPS": [10, 0, 0, 0, 0, 10, 10, 99, 7, 10, 0],
            "Comment": ["comentario"] * 11,
        }
    )


def test_mtd_weighted_reset_and_final_point_matches_month():
    data = frame()
    daily = daily_metrics(data)
    mtd = month_to_date_metrics(daily)
    assert daily["classic_nps"].tolist() == [100, -100, -100, 100, 0, 100, -100]
    assert mtd["n"].tolist() == [1, 4, 1, 3, 1, 2, 1]
    assert mtd["classic_nps"].tolist() == pytest.approx([100, -50, -100, 100 / 3, 0, 50, -100])
    monthly = build_period_aggregates(data, POP_ALL, POP_ALL)
    last = mtd.groupby(mtd["day"].dt.to_period("M"))["classic_nps"].last().tolist()
    assert [r["classic_nps"] for r in monthly if r["samples"]] == pytest.approx(last)
    assert monthly[2]["label"] == "Febrero 2026"
    assert monthly[2]["classic_nps"] is None


def test_cutoff_accumulates_before_window_truncation():
    data = frame().iloc[:4]
    mtd = month_to_date_metrics(daily_metrics(data), days=1)
    assert mtd["n"].tolist() == [4]
    assert mtd["classic_nps"].tolist() == [-50]


def test_month_delta_compares_previous_calendar_month_not_history():
    data = frame()
    result = build_period_kpis(
        history_df=data,
        current_df=data,
        pop_year="2026",
        pop_month="01",
        context_label="Enero 2026",
    )
    assert result["period"]["kpis"]["classic_nps"] == pytest.approx(100 / 3)
    assert result["period"]["deltas"]["classic_nps"]["value"] == pytest.approx(100 / 3 + 50)
    assert result["period"]["base_label"] == "Diciembre 2025"
    assert result["cumulative"]["kpis"]["classic_nps"] is None
    assert result["cumulative"]["kpis"]["detractor_count"] == 4
    assert result["cumulative"]["kpis"]["promoter_count"] == 3


def test_missing_previous_month_does_not_skip_to_january():
    data = frame()
    result = build_period_kpis(
        history_df=data,
        current_df=data,
        pop_year="2026",
        pop_month="03",
        context_label="Marzo 2026",
    )
    assert result["period"]["base_label"] == "Febrero 2026"
    assert result["period"]["base_kpis"]["classic_nps"] is None
    assert result["period"]["deltas"]["classic_nps"]["value"] is None
    _, base = default_windows(data, pop_year="2026", pop_month="03")
    assert base.start == date(2026, 2, 1)
    assert base.end == date(2026, 2, 28)


def test_open_filters_resolve_latest_eligible_month():
    data = frame()
    assert selected_month_frame(data, "2025", POP_ALL)["Fecha"].dt.month.unique().tolist() == [12]
    assert selected_month_frame(data, POP_ALL, "01")["Fecha"].dt.month.unique().tolist() == [1]
    assert selected_month_frame(data, POP_ALL, POP_ALL)["Fecha"].dt.month.unique().tolist() == [4]
    result = build_period_kpis(
        history_df=data,
        current_df=data,
        pop_year="2026",
        pop_month="02",
        context_label="Febrero 2026",
    )
    assert result["period"]["kpis"]["classic_nps"] is None
    assert result["period_aggregates"][-1]["classic_nps"] is None


def test_explicit_report_end_excludes_later_days_and_months():
    data = frame()
    result = build_period_kpis(
        history_df=data,
        current_df=data,
        pop_year=POP_ALL,
        pop_month=POP_ALL,
        context_label="Enero 2026",
        period_start=date(2026, 1, 1),
        period_end=date(2026, 1, 1),
    )
    assert result["period"]["kpis"]["classic_nps"] == -100
    assert result["period_aggregates"][-1]["classic_nps"] == -100
    assert result["period"]["end_date"] == "2026-01-01"
