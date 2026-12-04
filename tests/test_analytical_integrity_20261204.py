"""Synthetic business invariants, independent of production data."""

import pandas as pd
import pytest

from nps_lens.analytics.linking_policy import accepted_evidence_pairs
from nps_lens.analytics.nps_gaps import nps_gaps, select_gap_population
from nps_lens.ingest.helix_dates import incident_creation_dates
from nps_lens.reports.executive_ppt import _build_dimension_view_model
from nps_lens.services.dashboard_service import DashboardService
from nps_lens.ui.theme import get_theme


def test_calendar_month_topic_delta_and_channel_parity():
    frame = pd.DataFrame(
        {
            "Fecha": pd.to_datetime(
                [
                    "2025-08-01",
                    "2026-06-30",
                    "2026-07-01",
                    "2026-07-31",
                    "2026-07-12",
                    "2026-08-01",
                    "2026-08-31 23:59",
                    "2026-08-12",
                    "2026-08-12",
                    "2026-09-01",
                    "2026-08-20",
                    "2026-08-21",
                ],
                format="mixed",
            ),
            "Canal": ["Web"] * 4 + ["App", "Web", "Web", "App", "Web", "Web", "Web", "Web"],
            "Palanca": ["Acceso"] * 8 + ["Nuevo", "Acceso", "Acceso", "Acceso"],
            "Subpalanca": ["Login"] * 8 + ["Firma", "Login", "Login", "Login"],
            "NPS": [0, 0, 10, 8, 0, 0, 9, 10, 0, 0, 10, 11],
            "Comment": ["Problema de autenticación"] * 10 + ["", "Error de autenticación"],
        }
    )
    pop = select_gap_population(frame, pop_year="2026", pop_month="08")
    assert len(pop.current) == 6 and len(pop.baseline) == 3
    gaps = nps_gaps(pop.current, pop.baseline, "Palanca", channel="Web", min_n=1)
    r = gaps.rows.set_index("value")
    assert r.loc["Acceso", "nps"] == 0
    assert r.loc["Acceso", "base_nps"] == 50
    assert r.loc["Acceso", "gap_vs_base"] == -50
    assert r.loc["Acceso", "valid_n"] == r.loc["Acceso", "base_n"] == 2
    assert pd.isna(r.loc["Nuevo", "gap_vs_base"])
    assert r.loc["Nuevo", "comparison_status"] == "missing_baseline"
    app = object.__new__(DashboardService)._build_gap_payload(
        pop.current, pop.baseline, "Palanca", get_theme("light"), channel="Web", min_n=2
    )
    ppt = _build_dimension_view_model(
        dimension="Palanca",
        selected_raw=pop.current,
        current_source_period=pop.current,
        baseline_source_period=pop.baseline,
        topic_channel="Web",
        min_n=2,
    )
    assert app["comparison_basis"] == "same_topic_previous_month_v1"
    assert app["table"][0]["gap_vs_base"] == ppt.gap_table_df.iloc[0]["gap_vs_base"] == -50
    assert app["table"][0]["base_nps"] == ppt.gap_table_df.iloc[0]["base_nps"] == 50
    small = nps_gaps(pop.current, pop.baseline, "Palanca", channel="Web", min_n=3)
    assert small.rows["gap_vs_base"].isna().all()
    assert (
        nps_gaps(pop.current, pop.baseline, "Palanca", channel="App", min_n=1)
        .rows.iloc[0]
        .gap_vs_base
        == 200
    )


def test_sublever_labels_under_different_parents_do_not_merge():
    current = pd.DataFrame(
        {"Palanca": ["A", "B"], "Subpalanca": ["Firma", "Firma"], "NPS": [0, 10]}
    )
    baseline = current.assign(NPS=[10, 0])
    rows = nps_gaps(current, baseline, "Subpalanca", min_n=1).rows.set_index("value")
    assert rows["gap_vs_base"].to_dict() == {"A > Firma": -200, "B > Firma": 200}


@pytest.mark.parametrize("engine", ["rules", "llm"])
def test_common_link_gate_inclusive_day_creation_threshold_and_unique_pairs(engine):
    comments = pd.DataFrame({"ID": ["aug"], "Fecha": pd.to_datetime(["2026-08-31 08:00"])})
    incidents = pd.DataFrame(
        {
            "Incident Number": ["same", "90", "91", "future", "weak", "unknown"],
            "Submit Date": pd.to_datetime(
                ["2026-08-31 23:50", "2026-06-02", "2026-06-01", "2026-09-01", "2026-08-30", None],
                format="mixed",
            ),
            "incident_occurred_at": pd.to_datetime(["2026-08-30"] * 6),
            "incident_occurred_at_source": ["Start Date"] * 6,
        }
    )
    links = pd.DataFrame(
        {
            "nps_id": ["aug"] * 7 + ["jul"],
            "incident_id": ["same", "90", "91", "future", "weak", "unknown", "90", "same"],
            "text_similarity": [0.15, 0.16, 1, 1, 0.149, 0.99, 0.17, 0.99],
            "causal_engine": engine,
            "semantic_confidence": 0.99,
        }
    )
    result = accepted_evidence_pairs(
        links, comments=comments, incidents=incidents, min_similarity=0.15, max_days_apart=90
    )
    assert result.incident_id.tolist() == ["90", "same"]
    assert result.text_similarity.tolist() == [0.17, 0.15]
    assert pd.isna(incident_creation_dates(incidents).iloc[-1])
    assert accepted_evidence_pairs(
        links, comments=comments, incidents=incidents, min_similarity=0.15, max_days_apart=0
    ).incident_id.tolist() == ["same"]


def test_exact_cosine_roundoff_and_ambiguous_evidence_identity():
    comments = pd.DataFrame({"ID": ["a", "ambiguous", "ambiguous"], "Fecha": ["2026-08-31"] * 3})
    incidents = pd.DataFrame(
        {
            "Incident Number": ["exact", "invalid", "duplicate", "duplicate"],
            "Submit Date": ["2026-08-31 23:00", "2026-08-01", "2026-08-01", "2026-08-02"],
        }
    )
    links = pd.DataFrame(
        {
            "nps_id": ["a", "a", "a", "ambiguous"],
            "incident_id": ["exact", "invalid", "duplicate", "exact"],
            "text_similarity": [1.0000001192092896, 1.01, 1.0, 1.0],
        }
    )
    links.attrs.update(candidate_count=4, evaluation_state="MATCHED")
    result = accepted_evidence_pairs(
        links, comments=comments, incidents=incidents, min_similarity=1, max_days_apart=90
    )
    assert result.incident_id.tolist() == ["exact"]
    assert result.text_similarity.tolist() == [1.0]
    rejected = accepted_evidence_pairs(
        links.iloc[1:], comments=comments, incidents=incidents, min_similarity=1, max_days_apart=90
    )
    assert rejected.empty
    assert rejected.attrs["evaluation_state"] == "EVALUATED_NO_MATCH"


def test_llm_final_similarity_uses_same_active_corpus_as_rules():
    from nps_lens.analytics.nps_helix_link import (
        link_incidents_to_nps_topics,
        rescore_evidence_pairs,
        retrieve_incident_candidates,
    )

    comments = pd.DataFrame(
        {
            "ID": ["a", "b"],
            "Fecha": ["2026-08-31", "2026-08-31 10:45"],
            "NPS": [0, 1],
            "Comment": ["Transferencia retenida sin comprobante", "Firma bloqueada"],
            "Palanca": ["Pagos", "Acceso"],
            "Subpalanca": ["Transferencia", "Firma"],
        }
    )
    incidents = pd.DataFrame(
        {
            "Incident Number": ["i", "j"],
            "Submit Date": ["2026-08-30", "2026-08-30"],
            "summary": ["Transferencia retenida comprobante pendiente", "Comprobante impreso"],
        }
    )
    cached = retrieve_incident_candidates(comments, incidents.iloc[:1])
    cached = cached.loc[cached.nps_id.eq("a")].copy()
    cached["semantic_confidence"] = 0.9
    score_at_export = cached.text_similarity.iloc[0]
    _, rules = link_incidents_to_nps_topics(comments, incidents, min_similarity=0)
    expected = rules.loc[rules.incident_id.eq("i") & rules.nps_id.eq("a"), "text_similarity"]
    rescored = rescore_evidence_pairs(cached, comments, incidents)
    assert rescored.text_similarity.iloc[0] == pytest.approx(expected.iloc[0], abs=1e-7)
    assert abs(rescored.text_similarity.iloc[0] - score_at_export) > 1e-5
    assert cached.text_similarity.iloc[0] == score_at_export
    assert rescored.semantic_confidence.iloc[0] == 0.9
