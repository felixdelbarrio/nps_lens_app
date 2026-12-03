"""Correctness contracts for scoped revisions and bounded evidence retrieval."""

from __future__ import annotations

import sqlite3
from contextlib import closing

import pandas as pd
import pytest
import test_helix_period_reuse
from test_dashboard_cache import _service
from test_survey_scope_refactor import client_for, row, upload

from nps_lens.analytics.nps_helix_link import (
    link_incidents_to_nps_topics,
    retrieve_incident_candidates,
)
from nps_lens.domain.models import UploadContext
from nps_lens.services.helix_exchange import HelixExchange
from nps_lens.services.taxonomy_service import context_key

period_exchange = test_helix_period_reuse.period_exchange


def test_scoped_revisions_follow_commits_not_provenance(tmp_path, monkeypatch):
    with client_for(tmp_path, monkeypatch) as client:
        service = client.app.state.dashboard_service
        repo = service.repository
        canal = UploadContext("BBVA Argentina")
        thermal = UploadContext("BBVA Argentina", survey_type="termico")
        mexico = UploadContext("BBVA México")
        assert upload(client, [row()])["status"] == "completed"
        assert upload(client, [row(score=10)], kind="termico")["status"] == "completed"
        original = repo.analysis_revision(canal, "records")
        other_type = repo.analysis_revision(thermal, "records")
        other_country = repo.analysis_revision(mexico, "records")
        with closing(sqlite3.connect(repo.db_path)) as writer:
            writer.execute("UPDATE records SET times_seen=times_seen+1")
            writer.commit()
            assert repo.analysis_revision(canal, "records") == original
            writer.execute("UPDATE records SET nps_score=6 WHERE survey_type='canal'")
            writer.rollback()
            assert repo.analysis_revision(canal, "records") == original
            writer.execute("UPDATE records SET nps_score=6 WHERE survey_type='canal'")
            writer.commit()
        assert repo.analysis_revision(canal, "records") != original
        assert repo.analysis_revision(thermal, "records") == other_type
        assert repo.analysis_revision(mexico, "records") == other_country
        assert service._load_nps_df(canal).NPS.tolist() == [6]


def test_cache_reuses_other_population_and_tracks_helix_import(tmp_path, monkeypatch):
    with client_for(tmp_path, monkeypatch) as client:
        service = client.app.state.dashboard_service
        repo = service.repository
        canal = UploadContext("BBVA Argentina")
        thermal = UploadContext("BBVA Argentina", survey_type="termico")
        assert upload(client, [row()])["status"] == "completed"
        HelixExchange(service.taxonomy, tmp_path)
        monkeypatch.setattr(service, "_build_nps_dashboard", lambda **kw: {"marker": object()})
        first = service.nps_dashboard(context=canal)
        assert upload(client, [row(score=10)], kind="termico")["status"] == "completed"
        assert service.nps_dashboard(context=canal) is first
        before = repo.analysis_revision(canal, "taxonomy", "helix")
        other = repo.analysis_revision(thermal, "taxonomy", "helix")
        with repo._connect() as db:
            db.execute(
                "INSERT OR IGNORE INTO taxonomy_artifacts VALUES (?,?,?,?)",
                ("derived-fixture", context_key(canal), "SOURCE", '{"input_signature":"x"}'),
            )
        assert repo.analysis_revision(canal, "taxonomy", "helix") == before
        with repo._connect() as db:
            db.execute(
                "INSERT OR IGNORE INTO taxonomy_artifacts VALUES (?,?,?,?)",
                ("assignment-fixture", context_key(canal), "SOURCE", '{"config":{}}'),
            )
        after = repo.analysis_revision(canal, "taxonomy", "helix")
        assert after != before
        assert repo.analysis_revision(thermal, "taxonomy", "helix") == other
        with repo._connect() as db:
            db.execute(
                "INSERT OR REPLACE INTO helix_incident_links VALUES (?,?,?,?,?)",
                (context_key(canal), "scope", "INC-1", "fp", '{"links":[]}'),
            )
        assert repo.analysis_revision(canal, "taxonomy", "helix") != after
        assert repo.analysis_revision(thermal, "taxonomy", "helix") == other


@pytest.mark.parametrize("window", [0, 7, 90])
def test_temporal_blocks_preserve_exact_candidates_and_ties(window):
    dates = pd.to_datetime(
        [
            "2026-03-01",
            "2026-03-08",
            "2026-02-28",
            "2026-09-10",
            "2026-09-11",
            "2026-03-02",
            None,
        ]
    )
    comments = pd.DataFrame(
        {
            "ID": [f"n{i}" for i in range(len(dates))],
            "Fecha": dates,
            "NPS": [2] * len(dates),
            "Palanca": ["Pagos"] * len(dates),
            "Subpalanca": ["Transferencias"] * len(dates),
            "Comment": ["Transferencia retenida comprobante ausente"] * len(dates),
        }
    )
    incidents = pd.DataFrame(
        {
            "Incident Number": ["INC-2", "INC-1", "INC-3"],
            "Submit Date": pd.to_datetime(["2026-09-10", "2026-03-01", None]),
            "Detailed Description": ["Transferencia retenida comprobante ausente"] * 3,
        }
    )
    for retrieve in (retrieve_incident_candidates, link_incidents_to_nps_topics):
        first = retrieve(comments, incidents, max_days_apart=window, evidence_chunk_size=1)
        second = retrieve(comments, incidents, max_days_apart=window, evidence_chunk_size=50)
        if isinstance(first, tuple):
            for left, right in zip(first, second, strict=True):
                pd.testing.assert_frame_equal(left, right, check_exact=True)
                assert left.attrs == right.attrs
        else:
            pd.testing.assert_frame_equal(first, second, check_exact=True)
            assert first.attrs == second.attrs


def test_preparation_is_reused_and_invalidated_after_classifier_commit(
    period_exchange, tmp_path, monkeypatch
):
    handler, context, _, incidents, classify = period_exchange
    service = _service(tmp_path)
    service.repository = handler.repository
    service.taxonomy = handler.taxonomy
    monkeypatch.setattr(service, "_load_helix_df", lambda _: incidents.copy())
    original = service.helix_classification_inputs
    calls = []

    def counted(*args, **kwargs):
        calls.append(1)
        return original(*args, **kwargs)

    monkeypatch.setattr(service, "helix_classification_inputs", counted)
    scope = {"pop_year": "2026", "pop_month": "08", "score_channel": "Web", "max_days_apart": 90}
    first = service._prepare_helix_analysis(context, **scope)
    assert service._prepare_helix_analysis(context, **scope) is first
    assert (
        service.classification_status("helix", context, **scope)["total"] == first.coverage["total"]
    )
    assert len(calls) == 1
    classify(["aug-1", "aug-2", "sep-1"])
    assert service._prepare_helix_analysis(context, **scope) is not first
    assert len(calls) == 2
