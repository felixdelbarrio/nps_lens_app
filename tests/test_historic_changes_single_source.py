from __future__ import annotations

import pandas as pd
import pytest

from nps_lens.analytics.nps_gaps import nps_gaps, select_gap_population
from nps_lens.reports.executive_ppt import _build_dimension_view_model
from nps_lens.services.dashboard_service import DashboardService
from nps_lens.settings import DEFAULT_UI_MIN_N_NPS_GAPS
from nps_lens.ui.theme import get_theme


@pytest.mark.parametrize("dimension", ["Palanca", "Subpalanca"])
@pytest.mark.parametrize("channel", ["Todos", "Web", "App"])
@pytest.mark.parametrize("min_n", [1, None, 35])
def test_app_and_ppt_use_identical_same_topic_baseline_gaps(dimension, channel, min_n):
    current = pd.DataFrame(
        {
            "Fecha": pd.to_datetime(["2026-08-01"] * 4),
            "NPS": [0, 0, 0, 0],
            "Palanca": ["A", "A", "B", "Nuevo"],
            "Subpalanca": ["a", "a", "b", "nuevo"],
            "Canal": ["Web", "App", "App", "Web"],
        }
    )
    baseline = pd.DataFrame(
        {
            "Fecha": pd.to_datetime(["2026-07-01"] * 4),
            "NPS": [0, 10, 10, 10],
            "Palanca": ["A", "B", "B", "B"],
            "Subpalanca": ["a", "b", "b", "b"],
            "Canal": ["Web", "App", "App", "App"],
        }
    )
    # Exercise both implicit business policy and explicit overrides with sufficient data.
    threshold = DEFAULT_UI_MIN_N_NPS_GAPS if min_n is None else min_n
    policy = {} if min_n is None else {"min_n": min_n}
    current = pd.concat([current] * threshold, ignore_index=True)
    baseline = pd.concat([baseline] * threshold, ignore_index=True)
    result = nps_gaps(current, baseline, dimension, channel=channel, **policy)
    app = object.__new__(DashboardService)._build_gap_payload(
        current, baseline, dimension, get_theme("light"), channel=channel, **policy
    )
    ppt = _build_dimension_view_model(
        dimension=dimension,
        selected_raw=current,
        current_source_period=current,
        baseline_source_period=baseline,
        topic_channel=channel,
        **policy,
    )
    assert app["base_nps"] == ppt.base_nps == result.base_nps
    assert ppt.base_n == result.base_n
    assert app["min_n"] == ppt.gap_min_n == threshold
    expected = result.rows.loc[result.rows.gap_vs_base.lt(0)].head(4).reset_index(drop=True)
    # Exercise a real deterioration, not just equality of two empty outputs.
    assert len(expected) == (0 if channel == "Web" else 1)
    pd.testing.assert_frame_equal(ppt.gap_table_df.reset_index(drop=True), expected)
    for row in ppt.gap_table_df.to_dict("records"):
        actual = next(item for item in app["table"] if item["value"] == row["value"])
        assert actual["gap_vs_base"] == row["gap_vs_base"] == row["nps"] - row["base_nps"]
        assert row["gap_vs_base"] == -200
    actual_rows = result.rows.set_index("value")
    label = "A" if dimension == "Palanca" else "A > a"
    if channel != "App":
        assert actual_rows.loc[label, "gap_vs_base"] == 0
        assert actual_rows.loc[label, "base_nps"] == -100
    else:
        assert pd.isna(actual_rows.loc[label, "gap_vs_base"])


@pytest.mark.parametrize(
    ("current_n", "base_n", "expected_status"),
    [
        (19, 20, "insufficient_sample"),
        (20, 19, "insufficient_sample"),
        (20, 20, "comparable"),
        (20, 0, "missing_baseline"),
    ],
)
def test_default_business_threshold_has_app_ppt_parity(current_n, base_n, expected_status):
    current = pd.DataFrame({"Palanca": ["Acceso"] * current_n, "NPS": [0] * current_n})
    baseline = pd.DataFrame({"Palanca": ["Acceso"] * base_n, "NPS": [10] * base_n})
    app = object.__new__(DashboardService)._build_gap_payload(
        current, baseline, "Palanca", get_theme("light")
    )
    ppt = _build_dimension_view_model(
        dimension="Palanca",
        selected_raw=current,
        current_source_period=current,
        baseline_source_period=baseline,
        topic_channel="Todos",
    )
    row = app["table"][0]
    assert app["min_n"] == ppt.gap_min_n == 20
    assert row["valid_n"] == current_n and row["base_n"] == base_n
    assert row["comparison_status"] == expected_status
    if expected_status == "comparable":
        assert row["gap_vs_base"] == ppt.gap_table_df.iloc[0]["gap_vs_base"] == -200
        assert app["figure"] is not None
    else:
        assert row["gap_vs_base"] is None
        assert ppt.gap_table_df.empty
        assert app["figure"] is None


def test_shared_gap_windows_use_latest_month_for_accumulated_scope():
    frame = pd.DataFrame(
        {"Fecha": pd.to_datetime(["2025-12-01", "2026-01-01", "2026-08-18"]), "NPS": [10, 0, 0]}
    )
    result = select_gap_population(frame, pop_year="2026", pop_month="Todos")
    assert result.current.Fecha.tolist() == [pd.Timestamp("2026-08-18")]
    assert result.baseline.empty
    assert result.base_window.start.isoformat() == "2026-07-01"
    assert result.base_window.end.isoformat() == "2026-07-31"
    assert nps_gaps(result.current, result.baseline, "Palanca").base_nps is None


def test_no_valid_historical_scores_produces_no_fabricated_gaps():
    current = pd.DataFrame({"NPS": [0, 10], "Palanca": ["A", "B"]})
    for baseline in [pd.DataFrame(), pd.DataFrame({"NPS": [None, -1, 11]})]:
        result = nps_gaps(current, baseline, "Palanca", min_n=1)
        assert result.rows["comparison_status"].eq("missing_baseline").all()
        assert (
            result.base_nps is None and result.base_n == 0 and result.rows.gap_vs_base.isna().all()
        )


def test_valid_zero_baseline_is_not_treated_as_missing():
    current = pd.DataFrame({"NPS": [0], "Palanca": ["Nuevo"]})
    baseline = pd.DataFrame({"NPS": [0, 10, None, 11], "Palanca": ["Nuevo"] * 4})
    result = nps_gaps(current, baseline, "Palanca", min_n=1)
    assert result.base_nps == 0 and result.base_n == 2
    assert result.rows.gap_vs_base.tolist() == [-100]
    default = nps_gaps(current, baseline, "Palanca")
    assert default.base_nps == 0
    assert default.rows.comparison_status.tolist() == ["insufficient_sample"]
    assert default.rows.gap_vs_base.isna().all()


def test_gap_population_is_used_without_replacing_full_period_topic_metrics():
    history = pd.DataFrame(
        {
            "Fecha": pd.to_datetime(["2026-01-01", "2026-07-01", "2026-08-01"]),
            "NPS": [0, 10, 0],
            "Palanca": ["Mixed CASE", "Mixed CASE", "Mixed CASE"],
            "Canal": ["Web", "Web", "Web"],
        }
    )
    population = select_gap_population(history, pop_year="2026", pop_month="Todos")
    result = _build_dimension_view_model(
        dimension="Palanca",
        selected_raw=history,
        current_source_period=history,
        baseline_source_period=pd.DataFrame(),
        topic_channel="Todos",
        gap_population=population,
        min_n=1,
    )
    assert result.base_nps == 100
    assert result.gap_table_df.iloc[0]["value"] == "Mixed CASE"
    assert result.gap_table_df.iloc[0]["gap_vs_base"] == -200
    assert result.base_n == 1
    assert (
        result.topic_table_df.loc[result.topic_table_df["value"].eq("Mixed CASE"), "n"].item() == 3
    )
    assert result.topic_table_df["n"].sum() == 3
