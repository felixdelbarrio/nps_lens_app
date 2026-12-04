"""Regression: persisted gap thresholds must govern both calendar-month samples."""

from pathlib import Path

import pandas as pd
import pytest
from dotenv import dotenv_values

from nps_lens.analytics.nps_gaps import nps_gaps, select_gap_population
from nps_lens.settings import DEFAULT_UI_MIN_N_NPS_GAPS, Settings, persist_ui_prefs


@pytest.mark.parametrize(
    ("configured", "effective", "comparable"),
    [
        (200, 200, 0),
        (50, 50, 1),
        (30, 30, 4),
        (20, 20, 5),
        (1, 1, 5),
        (0, 1, 5),
        (-5, 1, 5),
    ],
)
def test_gap_threshold_survives_preferences_roundtrip(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    configured: int,
    effective: int,
    comparable: int,
) -> None:
    monkeypatch.setenv("NPS_LENS_SERVICE_ORIGIN_BUUG", "Test")
    monkeypatch.setenv("NPS_LENS_SERVICE_ORIGIN_N1", '{"Test": ["Web"]}')
    monkeypatch.setenv("NPS_LENS_UI_MIN_N_NPS_GAPS", "200")
    settings = Settings.from_env()
    dotenv_path = tmp_path / ".env"
    persist_ui_prefs(dotenv_path, {"min_n_nps_gaps": configured})

    # The live preferences response must not silently raise the selected minimum.
    assert settings.ui_defaults()["min_n_nps_gaps"] == effective
    # Simulate loading the saved value in a new process.
    monkeypatch.delenv("NPS_LENS_UI_MIN_N_NPS_GAPS")
    saved = dotenv_values(dotenv_path)["NPS_LENS_UI_MIN_N_NPS_GAPS"]
    assert isinstance(saved, str)
    assert saved == str(configured)
    monkeypatch.setenv("NPS_LENS_UI_MIN_N_NPS_GAPS", saved)
    restarted = Settings.from_env()
    assert restarted.default_min_n_nps_gaps == effective
    threshold = restarted.ui_defaults()["min_n_nps_gaps"]
    assert threshold == effective

    # Synthetic observations reproduce the volumes of the five visible topics.
    volumes = [(150, 224), (44, 53), (36, 42), (31, 61), (26, 38)]
    observations = []
    for index, (current_n, prior_n) in enumerate(volumes):
        for month, count, score in [("08", current_n, 0), ("07", prior_n, 10)]:
            observations.extend(
                {
                    "Fecha": f"2026-{month}-15",
                    "Canal": "Web",
                    "Palanca": f"Tema {index}",
                    "NPS": score,
                    "Comment": "Problema de autenticación en la aplicación",
                }
                for _ in range(count)
            )
    population = select_gap_population(pd.DataFrame(observations), pop_year="2026", pop_month="08")
    result = nps_gaps(
        population.current, population.baseline, "Palanca", channel="Web", min_n=effective
    ).rows.set_index("value")

    assert result["gap_vs_base"].notna().sum() == comparable
    for index, (current_n, prior_n) in enumerate(volumes):
        row = result.loc[f"Tema {index}"]
        assert row["valid_n"] == current_n
        assert row["base_n"] == prior_n
        if min(current_n, prior_n) >= effective:
            assert row["comparison_status"] == "comparable"
            assert row["gap_vs_base"] == -200
        else:
            assert row["comparison_status"] == "insufficient_sample"
            assert pd.isna(row["gap_vs_base"])


def test_gap_default_is_twenty_and_preserves_explicit_preferences(monkeypatch):
    monkeypatch.setenv("NPS_LENS_SERVICE_ORIGIN_BUUG", "Test")
    monkeypatch.setenv("NPS_LENS_SERVICE_ORIGIN_N1", '{"Test": ["Web"]}')
    monkeypatch.delenv("NPS_LENS_UI_MIN_N_NPS_GAPS", raising=False)
    settings = Settings.from_env()
    assert DEFAULT_UI_MIN_N_NPS_GAPS == 20
    assert settings.default_min_n_nps_gaps == 20
    assert settings.ui_defaults()["min_n_nps_gaps"] == 20
    monkeypatch.setenv("NPS_LENS_UI_MIN_N_NPS_GAPS", "200")
    assert Settings.from_env().ui_defaults()["min_n_nps_gaps"] == 200


def test_gap_threshold_requires_twenty_valid_responses_in_both_months():
    def frame(volumes, score):
        return pd.DataFrame(
            [
                {
                    "Palanca": label,
                    "Canal": "Web",
                    "NPS": score,
                    "Comment": "Problema de autenticación en la aplicación",
                }
                for label, count in volumes.items()
                for _ in range(count)
            ]
        )

    current = frame({"A": 20, "B": 19, "C": 20, "D": 20}, 0)
    previous = frame({"A": 20, "B": 20, "C": 19}, 10)
    rows = nps_gaps(
        current, previous, "Palanca", channel="Web", min_n=DEFAULT_UI_MIN_N_NPS_GAPS
    ).rows.set_index("value")
    assert rows.loc["A", "gap_vs_base"] == -200
    assert rows.loc["B", "comparison_status"] == "insufficient_sample"
    assert rows.loc["C", "comparison_status"] == "insufficient_sample"
    assert rows.loc["D", "comparison_status"] == "missing_baseline"
    assert rows.loc[["B", "C", "D"], "gap_vs_base"].isna().all()


def test_business_gap_policy_resolves_effective_persisted_value(monkeypatch):
    monkeypatch.setenv("NPS_LENS_SERVICE_ORIGIN_BUUG", "Test")
    monkeypatch.setenv("NPS_LENS_SERVICE_ORIGIN_N1", '{"Test": ["Web"]}')
    monkeypatch.setenv("NPS_LENS_UI_MIN_N_NPS_GAPS", "35")
    settings = Settings.from_env()
    assert settings.resolve_gap_min_n() == 35
    assert settings.resolve_gap_min_n(20) == 20
    with pytest.raises(ValueError):
        settings.resolve_gap_min_n(0)


def test_empty_gap_description_distinguishes_volume_and_missing_baseline():
    from nps_lens.domain.analysis_labels import gap_empty_state

    assert "No hay comentarios" in gap_empty_state(pd.DataFrame(), 20)
    assert "mes anterior" in gap_empty_state(
        pd.DataFrame({"comparison_status": ["missing_baseline"]}), 20
    )
    assert "20 respuestas válidas" in gap_empty_state(
        pd.DataFrame({"comparison_status": ["insufficient_sample", "missing_baseline"]}), 20
    )
    assert not gap_empty_state(pd.DataFrame({"comparison_status": ["comparable"]}), 20)


def test_analytics_default_is_twenty_without_callsite_override():
    current = pd.DataFrame({"Palanca": ["Acceso"] * 19, "NPS": [0] * 19})
    previous = pd.DataFrame({"Palanca": ["Acceso"] * 20, "NPS": [10] * 20})
    assert nps_gaps(current, previous, "Palanca").rows["gap_vs_base"].isna().all()
    current = pd.concat([current, current.iloc[:1]], ignore_index=True)
    assert nps_gaps(current, previous, "Palanca").rows.iloc[0]["gap_vs_base"] == -200
