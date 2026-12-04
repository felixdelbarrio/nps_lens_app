"""Regression: persisted gap thresholds must govern both calendar-month samples."""

from pathlib import Path

import pandas as pd
import pytest
from dotenv import dotenv_values

from nps_lens.analytics.nps_gaps import nps_gaps, select_gap_population
from nps_lens.settings import Settings, persist_ui_prefs


@pytest.mark.parametrize(
    ("configured", "effective", "comparable"),
    [(200, 200, 0), (50, 50, 1), (30, 30, 4), (1, 1, 5), (0, 1, 5), (-5, 1, 5)],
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
    population = select_gap_population(
        pd.DataFrame(observations), pop_year="2026", pop_month="08"
    )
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
