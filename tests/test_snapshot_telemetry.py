from __future__ import annotations

import hashlib
import json
from io import BytesIO
from zipfile import ZipFile

import pytest

from nps_lens.core.telemetry import TelemetryCollector
from nps_lens.platform import publication as publication_module
from nps_lens.platform.publication import build_publication_archive, web_projection


def test_telemetry_is_bounded_and_does_not_export_payloads() -> None:
    collector = TelemetryCollector(max_events=100)
    for index in range(140):
        collector.record(
            method="GET",
            route="/api/dashboard/nps",
            status=200,
            duration_ms=index,
            cpu_ms=1.5,
            response_bytes=42,
        )
    payload = json.loads(collector.to_json_bytes())
    assert payload["metric_semantics"]["rss_mb"] == "process_peak_resident_memory_mb"
    assert len(payload["events"]) == 100
    assert payload["privacy"]["query_parameters_recorded"] is False
    assert "query" not in payload["events"][0]
    assert "body" not in payload["events"][0]


def _build_archive(publication: dict[str, object], *, max_bytes: int = 25_000):
    return build_publication_archive(
        publication,
        report_name="informe.pptx",
        report_content=b"PPTX" * 100,
        compact_report_name="informe-sin-evolucion-nps.pptx",
        compact_report_content=b"COMPACT" * 100,
        file_name="publication.zip",
        max_bytes=max_bytes,
    )


def test_publication_is_self_contained_and_never_exceeds_budget() -> None:
    rows = [
        {
            "id": index,
            "comment": "LOCAL_ONLY_" + hashlib.sha256(str(index).encode()).hexdigest() * 10,
        }
        for index in range(800)
    ]
    publication: dict[str, object] = {
        "schema_version": "5.0",
        "screens": {
            "dashboard": {"kpis": {"samples": 800, "delta_nps": float("nan")}},
            "comments": {"topics": []},
            "linking": {"diagnostics": {"nps_total": 800, "nps_non_matchable": 123}},
            "data": {"nps": {"deferred": True}, "helix": {"deferred": True}},
        },
        "snapshots": {
            "data": {"datasets": {"nps": {"rows": rows}, "helix": {"rows": rows}}},
            "taxonomy": {"records": "unused" * 300_000},
        },
        "manifest": {"data_rows": {"nps": 800, "helix": 800}, "truncated": True},
    }
    artifact = _build_archive(publication)
    assert artifact.size_bytes == len(artifact.content) <= 25_000
    with ZipFile(BytesIO(artifact.content)) as archive:
        assert set(archive.namelist()) == {
            "publication.json",
            "newsletter.html",
            "informe.pptx",
            "informe-sin-evolucion-nps.pptx",
        }
        publication_json = archive.read("publication.json")
        assert b"NaN" not in publication_json
        assert b"Infinity" not in publication_json
        assert b"LOCAL_ONLY_" not in publication_json
        contract = json.loads(publication_json)
        assert contract["schema_version"] == "5.1"
        assert set(contract["screens"]) == {"dashboard", "comments", "linking"}
        assert contract["screens"]["dashboard"]["kpis"]["samples"] == 800
        assert contract["screens"]["dashboard"]["kpis"]["delta_nps"] is None
        assert contract["screens"]["linking"]["diagnostics"]["nps_non_matchable"] == 123
        assert "snapshots" not in contract
        assert "data_rows" not in contract["manifest"]
        assert "truncated" not in contract["manifest"]
        assert contract["manifest"]["size_budget_bytes"] == 25_000
        assert contract["manifest"]["publication_json_bytes"] < 100_000
        assert b"Banca de Empresas e Instituciones" in archive.read("newsletter.html")
    # The local source remains untouched when generating a web publication.
    assert "snapshots" in publication
    assert publication["schema_version"] == "5.0"


def test_web_projection_excludes_wide_raw_exports_without_losing_analytical_evidence() -> None:
    extra = {f"raw_{index}": index for index in range(30)}
    nps = {
        **extra,
        "ID": "opinion-42",
        "NPS": 4,
        "match_status": "non_matchable",
        "_source_id": "duplicate-id",
        "_identity_source": "Opinion Identifier",
    }
    helix = {
        **extra,
        "Incident Number": "INC42",
        "_source_sheet": "Argentina",
        "incident_occurred_at": "2026-09-01",
        "incident_registered_at": "2026-09-03",
        "incident_occurred_at_source": "bbva_startdatetime",
    }
    data = {"nps": {"rows": [nps]}, "helix": {"rows": [helix]}}
    analytics = {
        "dashboard": {"kpis": {"samples": 1}},
        "comments": {"topics": []},
        "linking": {"diagnostics": {"nps_non_matchable": 1}},
    }
    publication: dict[str, object] = {
        "screens": {**analytics, "data": data},
        "snapshots": {"data": data},
        "manifest": {"data_rows": 2, "truncated": False, "report": "informe.pptx"},
    }
    projected = web_projection(publication)
    assert projected["screens"] == analytics
    assert projected["manifest"] == {"report": "informe.pptx"}
    assert "snapshots" not in projected
    assert publication["screens"] == {**analytics, "data": data}
    assert publication["snapshots"] == {"data": data}


def test_publication_rejects_missing_analytic_screens() -> None:
    with pytest.raises(ValueError, match="tres pantallas analíticas"):
        _build_archive({"screens": {"dashboard": {}, "linking": {}}})


def test_publication_rejects_zip_over_budget() -> None:
    publication: dict[str, object] = {
        "screens": {"dashboard": {}, "comments": {}, "linking": {}},
    }
    with pytest.raises(ValueError, match="límite absoluto"):
        _build_archive(publication, max_bytes=1)


def test_publication_rejects_oversized_analytic_json(monkeypatch) -> None:
    monkeypatch.setattr(publication_module, "MAX_PUBLICATION_JSON_BYTES", 100)
    publication: dict[str, object] = {
        "screens": {"dashboard": {"note": "x" * 200}, "comments": {}, "linking": {}},
    }
    with pytest.raises(ValueError, match="más datos de los permitidos"):
        _build_archive(publication)
