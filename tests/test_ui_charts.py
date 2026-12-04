from __future__ import annotations

import pandas as pd

from nps_lens.ui.charts import chart_driver_bar
from nps_lens.ui.theme import get_theme


def test_driver_gap_chart_makes_zero_gaps_explicit() -> None:
    frame = pd.DataFrame(
        [
            {"value": "Uso", "n": 49, "nps": -100.0, "gap_vs_base": 0.0},
            {
                "value": "Funcionamiento continuo",
                "n": 63,
                "nps": -100.0,
                "gap_vs_base": 0.0,
            },
        ]
    )

    figure = chart_driver_bar(frame, get_theme("light"))

    assert figure is not None
    assert len(figure.data) == 2
    assert list(figure.data[1].text) == ["0 pts", "0 pts"]
    assert figure.layout.xaxis.range == (-1.0, 1.0)
    assert "Sin brechas" in figure.layout.annotations[0].text


def test_gap_chart_displays_both_valid_samples_and_nps_bases():
    frame = pd.DataFrame(
        [
            {
                "value": "Acceso",
                "n": 21,
                "valid_n": 20,
                "base_n": 25,
                "nps": -80.0,
                "base_nps": -60.0,
                "gap_vs_base": -20.0,
            },
            {
                "value": "Sin muestra",
                "n": 19,
                "valid_n": 19,
                "base_n": 25,
                "nps": -80.0,
                "base_nps": -60.0,
                "gap_vs_base": None,
            },
        ]
    )
    figure = chart_driver_bar(frame, get_theme("light"), base_label="Julio 2026")
    assert figure is not None
    assert list(figure.data[0].y) == ["Acceso"]
    assert list(figure.data[0].customdata[0]) == [20, 25, -80.0, -60.0, -20.0, "Deterioro"]
    assert "Respuestas válidas" in figure.data[0].hovertemplate
    assert "NPS mismo tópico mes anterior" in figure.data[0].hovertemplate


def test_gap_chart_order_matches_table_negative_to_positive():
    from nps_lens.analytics.nps_gaps import order_gap_rows

    frame = pd.DataFrame(
        [
            {"value": "Mejora", "n": 30, "nps": -80.0, "gap_vs_base": 10.0},
            {"value": "Deterioro menor", "n": 80, "nps": -90.0, "gap_vs_base": -2.0},
            {"value": "Sin base", "n": 200, "nps": -90.0, "gap_vs_base": None},
            {"value": "Empate B", "n": 40, "nps": -90.0, "gap_vs_base": -20.0},
            {"value": "Empate A", "n": 40, "nps": -90.0, "gap_vs_base": -20.0},
            {"value": "Cero", "n": 21, "nps": -90.0, "gap_vs_base": 0.0},
        ]
    )
    table = order_gap_rows(frame)
    expected = ["Empate A", "Empate B", "Deterioro menor", "Cero", "Mejora"]
    assert table["value"].tolist() == expected + ["Sin base"]
    figure = chart_driver_bar(frame, get_theme("light"))
    assert figure is not None
    assert list(reversed(figure.layout.yaxis.categoryarray)) == expected
    assert list(reversed(figure.data[0].y)) == expected
    assert list(reversed(figure.data[0].x)) == [-20.0, -20.0, -2.0, 0.0, 10.0]
