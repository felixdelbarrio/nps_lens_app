"""Regression tests for the production telemetry-driven backend changes."""

from concurrent.futures import ThreadPoolExecutor
from threading import Lock

import pandas as pd
import pytest
import test_helix_period_reuse
from test_dashboard_cache import _service
from test_survey_scope_refactor import client_for, row, upload

from nps_lens.analytics.nps_helix_link import annotate_incident_link_quality, daily_aggregates
from nps_lens.domain.models import UploadContext

# Register the existing fixture without shadowing an imported name in the test.
period_exchange = test_helix_period_reuse.period_exchange


def test_helix_status_shares_prepared_population(period_exchange, tmp_path, monkeypatch):
    handler, context, _, incidents, classify = period_exchange
    service = _service(tmp_path)
    service.repository = handler.repository
    service.taxonomy = handler.taxonomy
    monkeypatch.setattr(service, "_load_helix_df", lambda _: incidents.copy())
    calls = []
    original = service.helix_classification_inputs

    def counted(*args, **kwargs):
        calls.append(1)
        return original(*args, **kwargs)

    monkeypatch.setattr(service, "helix_classification_inputs", counted)
    scope = {"pop_year": "2026", "pop_month": "08", "score_channel": "Web", "max_days_apart": 90}
    reference_inputs = original(context, handler, **scope)
    reference = handler.status(context, reference_inputs)
    status = service.helix_exchange_status(context, **scope)
    assert status == reference
    assert service.classification_status("helix", context, **scope)["total"] == status["total"]
    assert service.helix_exchange_status(context, nps_group="Promotores", **scope) == status
    status["total"] = -1
    assert service.helix_exchange_status(context, **scope)["total"] == reference["total"]
    assert len(calls) == 1
    classify(["aug-1", "aug-2", "sep-1"])
    service.helix_exchange_status(context, **scope)
    assert len(calls) == 2


def test_taxonomy_metadata_cache_is_revision_scoped_bounded_and_isolated(tmp_path):
    service = _service(tmp_path)
    context = UploadContext("BBVA México")
    other = UploadContext("BBVA México", survey_type="termico")
    lock = Lock()
    calls = 0

    def build():
        nonlocal calls
        with lock:
            calls += 1
            return {"counts": [calls]}

    with ThreadPoolExecutor(max_workers=4) as executor:
        results = list(
            executor.map(
                lambda _: service.taxonomy_metadata(context, "studio", (), build), range(8)
            )
        )
    assert calls == 1
    results[0]["counts"].append(99)
    assert service.taxonomy_metadata(context, "studio", (), build) == {"counts": [1]}
    assert service.taxonomy_metadata(other, "studio", (), build) == {"counts": [2]}
    # A committed taxonomy update invalidates only this country/survey population.
    state = service.taxonomy.state(context)
    state["test_revision"] = 1
    service.taxonomy.save_state(context, state)
    assert service.taxonomy_metadata(context, "studio", (), build) == {"counts": [3]}
    assert service.taxonomy_metadata(other, "studio", (), build) == {"counts": [2]}
    service.clear_caches(context)
    assert service.taxonomy_metadata(context, "studio", (), build) == {"counts": [4]}
    for i in range(12):
        service.taxonomy_metadata(context, "progress", (i,), build)
    assert len(service._metadata_cache) <= 8
    service.clear_caches()
    assert not service._metadata_cache


def test_metadata_changed_during_calculation_is_not_cached(tmp_path):
    service = _service(tmp_path)
    context = UploadContext("BBVA México")

    def build():
        state = service.taxonomy.state(context)
        state["revision_marker"] = 1
        service.taxonomy.save_state(context, state)
        return {"marker": "old"}

    service.taxonomy_metadata(context, "studio", (), build)
    assert not service._metadata_cache
    assert service.taxonomy_metadata(context, "studio", (), lambda: {"marker": "new"}) == {
        "marker": "new"
    }


def test_taxonomy_read_routes_reuse_results_and_invalidate_on_ingestion(tmp_path, monkeypatch):
    with client_for(tmp_path, monkeypatch) as client:
        assert upload(client, [row()])["status"] == "completed"
        service = client.app.state.dashboard_service
        calls = []
        original = service.taxonomy.studio

        def counted(context):
            calls.append(1)
            return original(context)

        monkeypatch.setattr(service.taxonomy, "studio", counted)
        params = {"service_origin": "BBVA Argentina", "survey_type": "canal"}
        first = client.get("/api/taxonomy", params=params)
        second = client.get("/api/taxonomy", params=params)
        assert first.status_code == second.status_code == 200
        assert first.json() == second.json()
        assert len(calls) == 1
        for path in ("/api/taxonomy/discovery/progress", "/api/taxonomy/manual"):
            response = client.get(path, params=params)
            assert response.status_code == 200, response.text
            assert client.get(path, params=params).json() == response.json()
        assert upload(client, [row(id="2", score=10)])["status"] == "completed"
        assert client.get("/api/taxonomy", params=params).status_code == 200
        assert len(calls) == 2


def test_derived_artifacts_use_same_lru_and_remain_persisted(tmp_path, monkeypatch):
    with client_for(tmp_path, monkeypatch) as client:
        assert upload(client, [row()])["status"] == "completed"
        taxonomy = client.app.state.dashboard_service.taxonomy
        context = UploadContext("BBVA Argentina")
        frame = taxonomy.source(context)
        signatures = []
        for i in range(5):
            variant = frame.copy()
            variant["Comment"] = f"Transferencia retenida {i}"
            resolved = taxonomy.resolve(context, frame=variant)
            signatures.append(resolved.attrs["classification_signature"])
            assert len(taxonomy._cache) <= 2
        assert len(set(signatures)) == 5
        assert taxonomy.artifact(signatures[0])["signature"] == signatures[0]
        assert len(taxonomy._cache) <= 2

        def read_or_clear(i):
            if i % 3 == 0:
                taxonomy.clear_artifact_caches()
            else:
                sig = signatures[i % len(signatures)]
                assert taxonomy.artifact(sig)["signature"] == sig

        with ThreadPoolExecutor(max_workers=4) as executor:
            list(executor.map(read_or_clear, range(60)))
        assert len(taxonomy._cache) <= 2


@pytest.mark.parametrize("offset,limit", [(0, 2), (1, 1), (2, 5), (10, 2)])
def test_helix_page_preserves_rows_quality_urls_and_columns(tmp_path, monkeypatch, offset, limit):
    service = _service(tmp_path)
    context = UploadContext("BBVA México")
    frame = pd.DataFrame(
        {
            "Incident Number": ["INC-1", "INC-2", "INC-3"],
            "Detailed Description": ["Transferencia retenida", "ejemplo", None],
            "Incident URL": ["https://example.test/1", None, "https://example.test/3"],
            "Submit Date": pd.to_datetime(["2026-08-03", "2026-08-04", None]),
        },
        index=[5, 8, 11],
    )
    monkeypatch.setattr(service, "_load_helix_df", lambda _: frame)
    reference = annotate_incident_link_quality(service._enrich_helix_links(frame))
    original = service._enrich_helix_links
    sizes = []

    def counted(rows):
        sizes.append(len(rows))
        return original(rows)

    monkeypatch.setattr(service, "_enrich_helix_links", counted)
    result = service.dataset_rows(dataset_kind="helix", context=context, offset=offset, limit=limit)
    expected = reference.iloc[offset : offset + limit]
    assert sizes == [len(expected)]
    assert result["rows"] == service._serialize_rows(expected)
    assert result["total_rows"] == len(frame)
    assert result["has_more"] == (offset + len(expected) < len(frame))
    assert result["columns"] == [
        str(col) for col in reference if not str(col).endswith(("__href", "__hyperlink"))
    ]
    assert "Causal Match Eligible" not in frame


@pytest.mark.parametrize("focus", ["detractor", "promoter", "passive"])
def test_daily_overall_identical_without_unused_topic_aggregation(focus):
    nps = pd.DataFrame(
        {
            "Fecha": ["2026-08-01", "2026-08-01", "2026-08-02", "2026-08-03", None],
            "NPS": [0, 10, 8, 11, 6],
            "Palanca": ["Pagos"] * 5,
            "Subpalanca": ["Transferencias"] * 5,
        }
    )
    incidents = pd.DataFrame(
        {
            "Incident Number": ["INC-1", "INC-1", "INC-2"],
            "Submit Date": ["2026-08-01", "2026-08-01", "2026-08-04"],
            "Fecha": ["2026-08-01", "2026-08-01", "2026-08-04"],
        }
    )
    assignments = pd.DataFrame({"incident_id": ["INC-1"], "nps_topic": ["Pagos > Transferencias"]})
    expected, topics = daily_aggregates(nps, incidents, assignments, focus_group=focus)
    actual, skipped = daily_aggregates(
        nps, incidents, assignments, focus_group=focus, include_topics=False
    )
    pd.testing.assert_frame_equal(actual, expected, check_exact=True)
    assert not topics.empty
    assert skipped.empty


def test_publication_lens_is_execution_local_and_restored_on_error(tmp_path, monkeypatch):
    service = _service(tmp_path)
    taxonomy = service.taxonomy
    context = UploadContext("BBVA México")
    other = UploadContext("BBVA México", survey_type="termico")
    for scope, mode in ((context, "COMPLETED"), (other, "SOURCE")):
        state = taxonomy.state(scope)
        state["active"] = mode
        taxonomy.save_state(scope, state)
    monkeypatch.setattr(taxonomy, "resolve", lambda *args, **kwargs: pd.DataFrame())
    with ThreadPoolExecutor(max_workers=1) as executor, taxonomy.snapshot_lens(context):
        assert taxonomy.lens_override == "COMPLETED"
        # A simultaneous request cannot inherit the publication's lens/cache key.
        assert executor.submit(lambda: taxonomy.lens_override).result(timeout=5) is None
        other_revision = executor.submit(service._configuration_revision, other).result(timeout=5)
        assert other_revision[2] is None
        with pytest.raises(RuntimeError), taxonomy.snapshot_lens(other):
            assert taxonomy.lens_override == "SOURCE"
            raise RuntimeError("synthetic publication error")
        assert taxonomy.lens_override == "COMPLETED"
    assert taxonomy.lens_override is None
