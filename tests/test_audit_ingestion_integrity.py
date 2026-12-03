"""Integrity contracts for the ingestion transaction and exact summaries."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier

import pandas as pd
import pytest
from test_nps_selective_deletion import AR, frame, source
from test_survey_scope_refactor import client_for, row, upload, workbook

from nps_lens.domain.models import UploadContext
from nps_lens.domain.survey_scope import canonical_channel, canonical_channels, filter_channels
from nps_lens.services import nps_service


def ingest(service, payload):
    return service.ingest_excel(
        filename="synthetic.xlsx",
        payload=payload,
        context=UploadContext(AR, survey_channel="Web"),
        validate_company=True,
    )


def test_failure_after_records_written_rolls_back_everything(tmp_path, monkeypatch):
    client = client_for(tmp_path, monkeypatch)
    repo = client.app.state.repository
    previous = upload(client, [row(id="shared", score=2)])
    assert previous["status"] == "completed"
    before = frame(client).copy()
    persist = repo.persist_upload_attempt

    def fail_before_commit(attempt, **kwargs):
        persist(attempt, **kwargs)
        if attempt.status == "completed":
            raise RuntimeError("synthetic commit failure")

    monkeypatch.setattr(repo, "persist_upload_attempt", fail_before_commit)
    result = upload(client, [row(id="shared", score=9), row(id="new")])
    assert result["status"] == "failed"
    pd.testing.assert_frame_equal(frame(client), before)
    with repo._connect() as db:
        assert (
            db.execute(
                "SELECT count(*) FROM upload_records WHERE upload_id=?", (result["upload_id"],)
            ).fetchone()[0]
            == 0
        )
        assert db.execute("SELECT count(*) FROM nps_response_identity").fetchone()[0] == 1
    assert repo.get_upload(previous["upload_id"])["status"] == "completed"


def test_concurrent_uploads_recheck_duplicate_under_writer_lock(tmp_path, monkeypatch):
    client = client_for(tmp_path, monkeypatch)
    service = client.app.state.service
    repo = client.app.state.repository
    original_complete = repo.complete_upload
    barrier = Barrier(2, timeout=10)
    payload = workbook([row(id="same")])

    def concurrent_complete(*args, **kwargs):
        barrier.wait()
        return original_complete(*args, **kwargs)

    monkeypatch.setattr(repo, "complete_upload", concurrent_complete)
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: ingest(service, payload), range(2)))
    assert sorted(result["status"] for result in results) == ["completed", "duplicate_upload"]
    assert len(frame(client)) == 1
    with repo._connect() as db:
        assert db.execute("SELECT times_seen FROM records").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM upload_records").fetchone()[0] == 1


def test_replacement_restores_previous_version_and_verifies_source(tmp_path, monkeypatch):
    client = client_for(tmp_path, monkeypatch)
    service = client.app.state.service
    repo = client.app.state.repository
    previous = ingest(service, workbook([row(id="shared", score=2)]))
    payload = workbook([row(id="shared", score=9), row(id="keep", score=8)])
    original = ingest(service, payload)
    duplicate = ingest(service, payload)
    assert duplicate["status"] == "duplicate_upload"
    duplicate_path = source(tmp_path, duplicate)
    duplicate_path.write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="ha cambiado"):
        service.replace_duplicate_upload(duplicate["upload_id"])
    duplicate_path.write_bytes(payload)
    parser = nps_service.read_nps_thermal_excel

    def revised_parser(path, *args, **kwargs):
        parsed = parser(path, *args, **kwargs)
        if path == str(duplicate_path):
            selected = parsed.df.loc[parsed.df.ID.ne("shared")].copy()
            return replace(
                parsed, df=selected, meta={**parsed.meta, "normalized_rows": len(selected)}
            )
        return parsed

    monkeypatch.setattr(nps_service, "read_nps_thermal_excel", revised_parser)
    result = service.replace_duplicate_upload(duplicate["upload_id"])
    assert result["status"] == "completed", result
    actual = frame(client)
    assert dict(zip(actual.ID, actual.NPS, strict=True)) == {"shared": 2.0, "keep": 8.0}
    assert repo.get_upload(original["upload_id"])["status"] == "replaced"
    assert repo.get_upload(previous["upload_id"])["status"] == "completed"
    assert any(
        issue["details"]["restored_rows"] == 1
        for issue in result["issues"]
        if issue["code"] == "previous_upload_replaced"
    )


def test_failed_replacement_preserves_active_upload_and_retry(tmp_path, monkeypatch):
    client = client_for(tmp_path, monkeypatch)
    service = client.app.state.service
    repo = client.app.state.repository
    payload = workbook([row(id="same")])
    original = ingest(service, payload)
    duplicate = ingest(service, payload)
    persist = repo.persist_upload_attempt

    def fail_before_commit(attempt, **kwargs):
        persist(attempt, **kwargs)
        if attempt.status == "completed":
            raise RuntimeError("synthetic commit failure")

    monkeypatch.setattr(repo, "persist_upload_attempt", fail_before_commit)
    with pytest.raises(ValueError, match="No se pudo reemplazar"):
        service.replace_duplicate_upload(duplicate["upload_id"])
    assert repo.get_upload(original["upload_id"])["status"] == "completed"
    assert repo.get_upload(duplicate["upload_id"])["status"] == "duplicate_upload"
    assert len(frame(client)) == 1
    monkeypatch.setattr(repo, "persist_upload_attempt", persist)
    assert service.replace_duplicate_upload(duplicate["upload_id"])["status"] == "completed"


def test_recovery_distinguishes_committed_legacy_records_from_empty_attempt(tmp_path, monkeypatch):
    client = client_for(tmp_path, monkeypatch)
    repo = client.app.state.repository
    service = client.app.state.service
    payload = workbook([row(id="same")])
    original = ingest(service, payload)
    duplicate = ingest(service, payload)
    with repo._connect() as db:
        db.execute("UPDATE uploads SET status='processing', inserted_rows=0")
    assert repo.reconcile_processing_uploads() == 2
    restored = repo.get_upload(original["upload_id"])
    assert restored["status"] == "completed"
    assert restored["inserted_rows"] == 1
    assert any(issue["code"] == "interrupted_upload_recovered" for issue in restored["issues"])
    assert repo.get_upload(duplicate["upload_id"])["status"] == "failed"
    assert repo.reconcile_processing_uploads() == 0
    assert len(frame(client)) == 1


def test_summary_count_is_not_limited_to_recent_uploads(tmp_path, monkeypatch):
    client = client_for(tmp_path, monkeypatch)
    service = client.app.state.service
    payload = workbook([row(id="same")])
    for _ in range(12):
        ingest(service, payload)
    summary = service.summary(UploadContext(AR))
    assert summary["uploads"] == 12
    assert len(summary["latest_uploads"]) == 10
    assert summary["total_records"] == 1


def test_canonical_channels_preserve_exact_labels_and_empty_inputs():
    values = pd.Series(["Web", "  Móvil  ", "APP", "BBVA en general", "Otros", "Desconocido", None])
    expected = values.fillna("").astype(str).map(canonical_channel)
    pd.testing.assert_series_equal(canonical_channels(values), expected)
    pd.testing.assert_series_equal(canonical_channels(values.astype("category")), expected)
    assert filter_channels(pd.DataFrame({"Canal": values}), "App").index.tolist() == [1, 2]
    assert filter_channels(pd.DataFrame({"Canal": []}), "Web").empty
    assert filter_channels(pd.DataFrame({"Canal": values}), "Todos").shape[0] == len(values)


def test_history_order_tracks_commit_not_parser_start(tmp_path, monkeypatch):
    client = client_for(tmp_path, monkeypatch)
    service = client.app.state.service
    repo = client.app.state.repository
    original_complete = repo.complete_upload

    def reverse_start_time(attempt, data, **kwargs):
        start = "2026-01-02T00:00:00Z" if data.NPS.iloc[0] == 2 else "2026-01-01T00:00:00Z"
        return original_complete(replace(attempt, uploaded_at=start), data, **kwargs)

    monkeypatch.setattr(repo, "complete_upload", reverse_start_time)
    first = ingest(service, workbook([row(id="same", score=2)]))
    last = ingest(service, workbook([row(id="same", score=9)]))
    assert first["uploaded_at"] < last["uploaded_at"]
    assert frame(client).NPS.tolist() == [9]
    result = service.delete_upload(last["upload_id"], AR, kind="canal", channel="Web")
    assert result["restored_records"] == 1
    assert frame(client).NPS.tolist() == [2]
