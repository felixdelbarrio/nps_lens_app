"""Survey scope must survive ingestion, replay, migration and analytics boundaries."""

from __future__ import annotations

import io
import json
from dataclasses import replace

import pandas as pd
import pytest
from fastapi.testclient import TestClient

from nps_lens.api.app import create_app
from nps_lens.domain.models import UploadContext
from nps_lens.domain.publication_scope import build_publication_scope
from nps_lens.repositories.survey_migration import migrate_survey_schema
from nps_lens.services.helix_exchange import HelixExchange
from nps_lens.services.taxonomy_service import context_key
from nps_lens.settings import Settings


def workbook(rows):
    out = io.BytesIO()
    pd.DataFrame(rows).to_excel(out, index=False)
    return out.getvalue()


def client_for(tmp_path, monkeypatch):
    monkeypatch.setenv(
        "NPS_LENS_SERVICE_ORIGIN_BUUG", '["BBVA Argentina","BBVA México","Test Bank"]'
    )
    monkeypatch.setenv("NPS_LENS_DEFAULT_SERVICE_ORIGIN", "BBVA Argentina")
    settings = replace(
        Settings.from_env(),
        database_path=tmp_path / "nps.sqlite3",
        data_dir=tmp_path,
        dotenv_path=tmp_path / ".env",
        equivalences_path=tmp_path / "equivalences.json",
        auth_mode="local",
    )
    return TestClient(create_app(settings))


def row(owner="Argentina", channel="Web", id="1", score=2, **extra):
    return {
        "ID": id,
        "Fecha": "2026-08-03",
        "NPS": score,
        "Canal": channel,
        "Comment": "Transferencia retenida",
        "País": owner,
        **extra,
    }


def upload(client, rows, country="BBVA Argentina", kind="canal", attested=False, channel=None):
    """Submit source rows or reuse the exact bytes of an existing workbook."""
    channel = channel or ("Todos" if kind == "termico" else "Web")
    result = client.post(
        "/api/uploads/nps",
        data={
            "service_origin": country,
            "survey_type": kind,
            "survey_channel": channel,
            "country_attested": str(attested).lower(),
        },
        files={
            "file": (
                "test.xlsx",
                rows if isinstance(rows, bytes) else workbook(rows),
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            )
        },
    )
    assert result.status_code == 200, result.text
    return result.json()


def test_scope_ingestion_dedup_validation_and_replay(tmp_path, monkeypatch):
    client = client_for(tmp_path, monkeypatch)
    repo = client.app.state.repository
    country = "BBVA Argentina"
    canal = UploadContext(country, survey_type="canal")
    thermal = UploadContext(country, survey_type="termico")
    first = upload(client, [row()])
    assert first["status"] == "completed", first
    second = upload(client, [row(score=10)], kind="termico")
    assert second["status"] == "completed", second
    assert repo.load_records_df(canal).NPS.tolist() == [2]
    assert repo.load_records_df(thermal).NPS.tolist() == [10]
    assert (
        repo.load_records_df(canal)._business_key.iloc[0]
        != repo.load_records_df(thermal)._business_key.iloc[0]
    )
    mixed = upload(client, [row(), row("Mexico", id="2")], attested=True)
    assert mixed["status"] == "failed"
    assert any(issue["code"] == "company_mismatch" for issue in mixed["issues"])
    invalid = upload(client, [row(**{"Tipo de NPS": "Térmico"})])
    assert invalid["status"] == "failed"
    missing = row(id="3")
    del missing["País"]
    assert upload(client, [missing])["status"] == "failed"
    assert upload(client, [missing], attested=True)["status"] == "completed"
    assert upload(client, [row(channel="App", id="2")], channel="App")["status"] == "completed"
    assert len(repo.load_records_df(UploadContext(country, taxonomy_channel="Web"))) == 2
    assert len(repo.load_records_df(UploadContext(country, taxonomy_channel="App"))) == 1
    taxonomy = client.app.state.dashboard_service.taxonomy
    assert len(taxonomy.source(canal)) == 3
    assert len(taxonomy.source(thermal)) == 1
    state = taxonomy.state(canal)
    state["survey_test_marker"] = True
    taxonomy.save_state(canal, state)
    assert "survey_test_marker" not in taxonomy.state(thermal)
    assert (
        taxonomy.state(UploadContext(country, taxonomy_channel="Web"))["survey_test_marker"] is True
    )
    params = {"service_origin": country, "survey_type": "termico"}
    config = client.get("/api/dashboard/context", params=params).json()
    assert config["nps_dataset"]["rows"] == 1
    assert all(
        r["survey_type"] == "termico" for r in client.get("/api/uploads", params=params).json()
    )
    response = client.delete(
        f"/api/uploads/nps/{first['upload_id']}",
        params={"service_origin": country, "survey_type": "canal"},
    )
    assert response.status_code == 200, response.text
    assert len(repo.load_records_df(canal)) == 2
    assert repo.load_records_df(thermal).NPS.tolist() == [10]


def test_migration_preserves_ids_and_legacy_evidence(tmp_path, monkeypatch):
    client = client_for(tmp_path, monkeypatch)
    repo = client.app.state.repository
    for owner, source in [
        ("BBVA Argentina", "Argentina"),
        ("BBVA México", "Mexico"),
        ("Test Bank", "Test Bank"),
    ]:
        assert upload(client, [row(source)], country=owner)["status"] == "completed"
    HelixExchange(client.app.state.dashboard_service.taxonomy, tmp_path)
    with repo._connect() as db:
        identities = dict(db.execute("SELECT service_origin,business_key FROM records"))
        before = list(db.execute("SELECT upload_id,business_key FROM upload_records"))
        for (trigger,) in db.execute(
            "SELECT name FROM sqlite_master WHERE type='trigger' "
            "AND name LIKE 'analysis_revision_%'"
        ).fetchall():
            db.execute(f'DROP TRIGGER "{trigger}"')
        db.execute("DROP TABLE IF EXISTS analysis_revisions")
        db.execute("DROP TABLE nps_response_identity")
        db.execute("DROP INDEX idx_records_survey")
        db.execute("DROP INDEX idx_uploads_survey")
        db.execute("DROP INDEX idx_uploads_deletion")
        db.execute("ALTER TABLE uploads DROP COLUMN legacy_channel")
        db.execute("ALTER TABLE uploads DROP COLUMN sheet_name")
        db.execute("ALTER TABLE records DROP COLUMN survey_type")
        db.execute("ALTER TABLE uploads DROP COLUMN survey_type")
        db.execute("ALTER TABLE uploads DROP COLUMN survey_channel")
        db.execute("PRAGMA user_version=3")
        for owner in identities:
            db.execute(
                "INSERT INTO taxonomy_state(context,payload) VALUES (?,?)",
                (owner, json.dumps({"active": "SOURCE", "marker": owner})),
            )
            db.execute(
                "INSERT INTO helix_incident_links VALUES (?,?,?,?,?)",
                (owner, "old-scope", "INC-1", "fp", "{}"),
            )
    with repo._connect() as db:
        db.execute("BEGIN IMMEDIATE")
        migrate_survey_schema(db)
    with repo._connect() as db:
        assert dict(db.execute("SELECT service_origin,business_key FROM records")) == identities
        assert list(db.execute("SELECT upload_id,business_key FROM upload_records")) == before
        assert dict(db.execute("SELECT service_origin,survey_type FROM records")) == {
            "BBVA Argentina": "canal",
            "BBVA México": "termico",
            "Test Bank": "unassigned",
        }
        assert (
            db.execute(
                "SELECT count(*) FROM helix_incident_links WHERE context=?",
                (context_key(UploadContext("BBVA México", survey_type="termico")),),
            ).fetchone()[0]
            == 1
        )
        assert db.execute("PRAGMA user_version").fetchone()[0] == 6
        db.execute("BEGIN IMMEDIATE")
        migrate_survey_schema(db)
    assert repo.load_records_df(UploadContext("BBVA México")).empty
    assert repo.load_records_df(
        UploadContext("BBVA México", survey_type="termico")
    )._business_key.tolist() == [identities["BBVA México"]]
    assert repo.unassigned_records("Test Bank") == 1
    result = upload(client, [row("Mexico", score=4)], country="BBVA México", kind="termico")
    assert result["status"] == "completed", result
    frame = repo.load_records_df(UploadContext("BBVA México", survey_type="termico"))
    assert frame._business_key.tolist() == [identities["BBVA México"]]
    assert frame.NPS.tolist() == [4]


def test_publication_identity_isolated_by_type_and_channel():
    base = dict(
        owner_support_company="BBVA Argentina",
        year="2026",
        month="08",
        causal_method="broken_journeys",
        edition_id="same",
    )
    scopes = [
        build_publication_scope(**base, survey_kind=kind, taxonomy_channel=channel)
        for kind, channel in [("canal", "Todos"), ("termico", "Todos"), ("canal", "Web")]
    ]
    assert len({scope["key"] for scope in scopes}) == 3
    assert len({scope["audience_key"] for scope in scopes}) == 1
    with pytest.raises(ValueError, match="Canal de análisis no válido"):
        build_publication_scope(**base, survey_kind="termico", taxonomy_channel="Otros Canales")
    with pytest.raises(ValueError, match="Canal de análisis no válido"):
        build_publication_scope(**base, survey_kind="canal", taxonomy_channel="BBVA")


def test_webapp_publication_catalog_does_not_replace_other_survey_types():
    import subprocess
    from pathlib import Path

    source = (
        Path(__file__).resolve().parents[1] / "webapp/apps-script/10_Publication.gs"
    ).read_text()
    metadata = source.split("function _surveyMetadata_", 1)[1].split(
        "function _publicationRows_", 1
    )[0]
    selection = source.split("function _publicationByKey_", 1)[1].split(
        "function _selectedPublication_", 1
    )[0]
    script = (
        "function _surveyMetadata_"
        + metadata
        + "function _publicationByKey_"
        + selection
        + r"""
const assert=require('node:assert/strict');
const make=(scopeKey,ownerSupportCompany,survey_type,taxonomy_channel,generatedAt)=>({scopeKey,ownerSupportCompany,audienceKey:ownerSupportCompany,generatedAt,..._surveyMetadata_(ownerSupportCompany,{survey_type,taxonomy_channel})});
const rows=[
  make('a','BBVA Argentina','canal','Todos','2026-01-01'),
  make('b','BBVA Argentina','canal','Todos','2026-02-01'),
  make('c','BBVA Argentina','termico','Todos','2026-03-01'),
  make('d','BBVA Argentina','canal','Web','2026-04-01'),
  make('e','BBVA México',undefined,undefined,'2026-05-01'),
  make('retired','BBVA México','termico','Otros Canales','2026-06-01')
];
function _publicationRows_(){return rows;}
assert.deepEqual(_latestPublications_().map(x=>x.scopeKey),['retired','e','d','c','b']);
assert.deepEqual(_latestPublications_().filter(_selectablePublication_).map(x=>x.scopeKey),['e','d','c','b']);
assert.equal(_entryPublication_('retired',true).taxonomyChannel,'Otros Canales');
assert.equal(_entryPublication_('retired',false).scopeKey,'retired');
assert.equal(_entryPublication_('a',false).scopeKey,'b');
assert.equal(_entryPublication_('a',true).scopeKey,'a');
assert.equal(_publicationByKey_('').scopeKey,'b');
assert.equal(_surveyMetadata_('BBVA México','{}').surveyType,'termico');
assert.equal(_surveyMetadata_('Otro país','{}').surveyType,'unassigned');
"""
    )
    subprocess.run(["node", "-e", script], check=True, capture_output=True, text=True)
