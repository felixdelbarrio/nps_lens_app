"""Regression contracts for selective, temporal LLM readiness and durable imports."""

import copy
from datetime import date

import numpy as np
import pandas as pd
import pytest
import test_helix_period_reuse
import test_iteration28_taxonomy_helix
import test_taxonomy_exchange
from test_helix_period_reuse import AUGUST, MODE, evaluate, v1_inputs
from test_iteration28_taxonomy_helix import helix_response
from test_taxonomy_exchange import exported, zipped

from nps_lens.analytics.linking_policy import pairable_comment_mask, pairable_incident_mask
from nps_lens.ingest.helix_incidents import deduplicate_helix_incidents
from nps_lens.reports.coherence import ReportCoherenceError
from nps_lens.services.analysis_horizon import analysis_horizon

period_exchange = test_helix_period_reuse.period_exchange
helix_fixture = test_iteration28_taxonomy_helix.helix_fixture
exchange_fixture = test_taxonomy_exchange.exchange_fixture


def append_comment(frame, key, day, text, *, classified=False):
    row = frame.iloc[0].copy()
    row["_business_key"], row["Fecha"], row["Comment"] = key, pd.Timestamp(day), text
    if not classified:
        row["Palanca"], row["Subpalanca"] = "", ""
    frame.loc[len(frame)] = row


def test_all_years_month_uses_disjoint_windows(period_exchange):
    handler, context, frame, incidents, classify = period_exchange
    append_comment(frame, "old-aug", "2025-08-20", "Transferencia retenida en agosto anterior")
    append_comment(frame, "irrelevant", "2025-11-15", "Narrativa sin clasificar de noviembre")
    classify(["aug-1", "aug-2", "old-aug"])
    incidents = pd.concat(
        [
            incidents,
            pd.DataFrame(
                {
                    "Incident Number": ["old", "between", "too-early"],
                    "Detailed Description": ["Transferencia retenida sin comprobante"] * 3,
                    "Submit Date": pd.to_datetime(["2025-08-01", "2025-11-01", "2026-05-03"]),
                    "BBVA_SourceServiceN2": ["Web"] * 3,
                }
            ),
        ],
        ignore_index=True,
    )
    scope = {**AUGUST, "pop_year": "Todos"}
    horizon = analysis_horizon(frame, **scope)
    assert horizon.link_windows == (
        (date(2025, 8, 1), date(2025, 8, 20)),
        (date(2026, 8, 1), date(2026, 8, 20)),
    )
    inputs = handler.inputs(context, incidents, MODE, **scope)
    assert {row["id"] for row in inputs["comments"]} == {"aug-1", "aug-2", "old-aug"}
    assert {row["id"] for row in inputs["incidents"]} == {"INC-1", "INC-2", "old"}
    assert inputs["comment_pending"] == 0
    assert handler.status(context, inputs)["excluded_without_temporal_pair"] == 1
    evaluate(handler, context, inputs)
    assert handler.status(context, inputs)["ready"]


def category_response(request):
    category = next(iter(next(iter(request["taxonomies.json"].values()))))
    return {
        "manifest.json": request["manifest.json"],
        **{
            name.replace("incidents/", "results/"): {
                "classifications": [
                    {
                        "id": row["id"],
                        **row.get("classification", {"primary": category, "secondary": []}),
                        "links": [],
                    }
                    for row in batch["incidents"]
                ]
            }
            for name, batch in request.items()
            if name.startswith("incidents/")
        },
    }


def test_category_only_when_relevant_comments_pending(period_exchange):
    handler, context, frame, incidents, classify = period_exchange
    incidents = incidents.iloc[:1].copy()
    incidents["Submit Date"] = pd.Timestamp("2026-08-15")
    append_comment(frame, "blank", "2026-08-20", "")
    append_comment(frame, "placeholder", "2026-08-20", "Sin comentario")
    append_comment(frame, "unreachable", "2026-08-01", "Narrativa real sin clasificar")
    append_comment(frame, "pending", "2026-08-21", "Transferencia sin completar")
    inputs = handler.inputs(context, incidents, MODE, **AUGUST)
    assert (inputs["comment_total"], inputs["comment_pending"]) == (2, 1)
    request = exported(handler.export(context, inputs)["saved_paths"])
    assert not request["incidents/000001.json"]["incidents"][0]["candidates"]
    imported = handler.import_response(context, inputs, zipped(category_response(request)))
    assert imported["import_summary"]["categories_only"] == 1
    status = handler.status(context, inputs)
    assert (status["received"], status["link_received"], status["ready"]) == (1, 0, False)
    assert handler.export(context, inputs)["pending"] == 0
    classify(["aug-1", "aug-2", "pending"])
    updated = handler.inputs(context, incidents, MODE, **AUGUST)
    assert updated["comment_pending"] == 0
    request = exported(handler.export(context, updated)["saved_paths"])
    row = request["incidents/000001.json"]["incidents"][0]
    assert "classification" in row
    assert all(c["id"] not in {"blank", "placeholder", "unreachable"} for c in row["candidates"])
    imported = handler.import_response(context, updated, zipped(category_response(request)))
    assert imported["ready"]
    assert handler.status(context, updated)["ready"]


def test_changed_comment_invalidates_only_its_incident_cohort(period_exchange):
    handler, context, frame, incidents, classify = period_exchange
    incidents = incidents.iloc[:2].copy()
    incidents["Submit Date"] = pd.to_datetime(["2026-08-09", "2026-08-19"])
    scope = {**AUGUST, "max_days_apart": 7}
    before = handler.inputs(context, incidents, MODE, **scope)
    evaluate(handler, context, before)
    assert handler.status(context, before)["ready"]
    frame.loc[frame._business_key.eq("aug-2"), "Comment"] = (
        "Transferencia retenida sin justificante nuevo"
    )
    classify(["aug-1", "aug-2"])
    after = handler.inputs(context, incidents, MODE, **scope)
    assert before["effective_scopes"]["INC-1"] == after["effective_scopes"]["INC-1"]
    assert before["effective_scopes"]["INC-2"] != after["effective_scopes"]["INC-2"]
    status = handler.status(context, after)
    assert (status["received"], status["link_received"], status["link_pending"]) == (2, 1, 1)
    request = exported(handler.export(context, after)["saved_paths"])
    assert [row["id"] for row in request["incidents/000001.json"]["incidents"]] == ["INC-2"]
    assert "classification" in request["incidents/000001.json"]["incidents"][0]


def test_exact_legacy_evaluation_survives_new_irrelevant_rows(period_exchange):
    handler, context, frame, incidents, _ = period_exchange
    initial = handler.inputs(context, incidents, MODE, **AUGUST)
    evaluate(handler, context, v1_inputs(initial))
    assert handler.status(context, initial)["ready"]  # proven migration, not guessed from quotes
    append_comment(frame, "empty", "2026-08-20", "Sin comentario")
    revised = handler.inputs(context, incidents, MODE, **AUGUST)
    assert revised["comment_pending"] == 0
    assert handler.status(context, revised)["ready"]
    assert handler.export(context, revised)["pending"] == 0
    with handler.repository._connect() as db:
        assert db.execute("SELECT COUNT(*) FROM helix_incident_links").fetchone()[0] == 4


def test_status_update_and_auxiliary_identity_do_not_duplicate_incident(period_exchange):
    handler, context, _, incidents, _ = period_exchange
    incidents = incidents.iloc[:2].copy()
    incidents["Record ID"] = ["old-row-1", "old-row-2"]
    incidents["Status"] = "Assigned"
    initial = handler.inputs(context, incidents, MODE, **AUGUST)
    evaluate(handler, context, initial)
    latest = incidents.iloc[:1].assign(
        **{
            "Record ID": "new-row-1",
            "Status": "Resolved",
            "Last Modified Date": pd.Timestamp("2026-11-01"),
        }
    )
    missing = incidents.iloc[:1].assign(**{"Incident Number": None, "Record ID": "audit-only"})
    combined = pd.concat([latest, incidents, missing], ignore_index=True)
    canonical = deduplicate_helix_incidents(combined)
    assert len(canonical) == 3
    assert canonical.loc[canonical["Incident Number"].eq("INC-1"), "Status"].tolist() == [
        "Resolved"
    ]
    updated = handler.inputs(context, combined, MODE, **AUGUST)
    assert {r["id"] for r in updated["incidents"]} == {"INC-1", "INC-2"}
    assert handler.status(context, updated)["ready"]
    assert handler.export(context, updated)["pending"] == 0


def test_late_zip_saves_unchanged_incident_and_category_for_date_only_change(helix):
    handler, context, _, incidents, _ = helix
    incidents = incidents.iloc[:3].copy()
    original = handler.inputs(context, incidents, "SOURCE")
    request = exported(handler.export(context, original)["saved_paths"])
    response = helix_response(request, original["comments"][0]["id"])
    incidents.loc[0, "Detailed Description"] = "Narrativa modificada: no funciona acceso"
    incidents.loc[1, "Submit Date"] = pd.Timestamp("2026-08-31")
    revised = handler.inputs(context, incidents, "SOURCE")
    invalid = copy.deepcopy(response)
    invalid["results/000001.json"]["classifications"][2]["primary"] = "inventada"
    with pytest.raises(ValueError):
        handler.import_response(context, revised, zipped(invalid))
    assert handler.status(context, revised)["received"] == 0
    result = handler.import_response(context, revised, zipped(response))
    assert result["import_summary"] == {
        "evaluations_saved": 1,
        "categories_only": 1,
        "stale": 1,
        "unchanged": 0,
    }
    status = handler.status(context, revised)
    assert (
        status["received"],
        status["link_received"],
        status["pending"],
        status["link_pending"],
    ) == (2, 1, 1, 1)
    pending = exported(handler.export(context, revised)["saved_paths"])
    rows = {r["id"]: r for r in pending["incidents/000001.json"]["incidents"]}
    assert set(rows) == {"INC-0", "INC-1"}
    assert "classification" not in rows["INC-0"] and "classification" in rows["INC-1"]
    handler.import_response(context, revised, zipped(helix_response(pending, "no-link")))
    assert handler.status(context, revised)["ready"]
    # Replaying the old ZIP must never overwrite the new live narrative/date evaluation.
    handler.import_response(context, revised, zipped(response))
    assert handler.status(context, revised)["ready"]


def test_api_and_report_share_exact_eligibility(helix, monkeypatch):
    handler, context, frame, incidents, client = helix
    frame.drop(frame.index[2:], inplace=True)
    frame["Fecha"] = pd.to_datetime(["2026-08-20", "2026-08-25"])
    append_comment(frame, "empty", "2026-08-25", "Sin comentario")
    append_comment(frame, "other-month", "2026-09-10", "Texto sin clasificar en septiembre")
    incidents = incidents.iloc[:3].copy()
    incidents["Submit Date"] = pd.to_datetime(["2026-05-03", "2026-08-19", "2026-09-01"])
    dashboard = client.app.state.dashboard_service
    monkeypatch.setattr(dashboard, "_load_helix_df", lambda ctx: incidents)
    scope = {**AUGUST, "score_channel": "Todos"}
    params = {"service_origin": context.service_origin, **scope}
    inputs = handler.inputs(context, incidents, "SOURCE", **scope)
    assert {r["id"] for r in inputs["incidents"]} == {"INC-1"}
    request = exported(handler.export(context, inputs)["saved_paths"])
    response = zipped(
        helix_response(
            request, request["incidents/000001.json"]["incidents"][0]["candidates"][0]["id"]
        )
    )
    assert (
        client.post(
            "/api/taxonomy/helix/import",
            params=params,
            files={"file": ("result.zip", response, "application/zip")},
        ).status_code
        == 200
    )
    status = client.get("/api/taxonomy/helix/engine", params=params).json()
    assert status["linking_ready"] and status["total"] == 1
    assert status["excluded_without_temporal_pair"] == 1
    assert (
        client.put("/api/taxonomy/helix/engine", params={**params, "engine": "llm"}).status_code
        == 200
    )
    result = client.get("/api/dashboard/linking", params=params)
    assert result.status_code == 200, result.text
    assert result.json()["diagnostics"]["evaluation_state"] == "MATCHED"
    assert dashboard._report_classification_context(context, **scope)["causal_engine"] == "llm"
    with handler.repository._connect() as db:
        db.execute("DELETE FROM helix_incident_links")
    dashboard.clear_caches()
    with pytest.raises(ReportCoherenceError):
        dashboard._report_classification_context(context, **scope)


@pytest.mark.parametrize("days", [0, 7, 90, 365])
def test_pairability_matches_cartesian_reference(days):
    rng = np.random.default_rng(42)
    comments = pd.Series(
        pd.Timestamp("2026-01-01") + pd.to_timedelta(rng.integers(0, 600, 127), unit="D")
    )
    incidents = pd.Series(
        pd.Timestamp("2026-01-01") + pd.to_timedelta(rng.integers(0, 600, 93), unit="D")
    )
    comments.loc[0], incidents.loc[0] = pd.NaT, pd.NaT
    delta = (comments.to_numpy()[:, None] - incidents.to_numpy()[None, :]) / np.timedelta64(1, "D")
    expected = (delta >= 0) & (delta <= days)
    assert np.array_equal(pairable_comment_mask(comments, incidents, days), expected.any(axis=1))
    assert np.array_equal(pairable_incident_mask(comments, incidents, days), expected.any(axis=0))
