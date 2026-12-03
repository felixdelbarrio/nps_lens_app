"""Selective deletion must preserve independent populations and surviving provenance."""

from __future__ import annotations

import pandas as pd
import pytest
from test_survey_scope_refactor import client_for, row, upload, workbook

from nps_lens.domain.models import UploadContext
from nps_lens.repositories.survey_migration import migrate_survey_database
from nps_lens.services.helix_exchange import HelixExchange
from nps_lens.services.taxonomy_service import context_key

AR = "BBVA Argentina"
MX = "BBVA México"


def params(owner=AR, kind="canal", channel="Todos", **extra):
    return {"service_origin": owner, "survey_type": kind, "channel": channel, **extra}


def inventory(client, **scope):
    response = client.get("/api/data/nps", params=params(**scope))
    assert response.status_code == 200, response.text
    return response.json()


def delete(client, **scope):
    response = client.delete("/api/data/nps", params=params(**scope))
    assert response.status_code == 200, response.text
    return response.json()


def frame(client, owner=AR, kind="canal", channel="Todos"):
    return client.app.state.repository.load_records_df(
        UploadContext(owner, survey_type=kind, taxonomy_channel=channel)
    )


def source(tmp_path, upload):
    (path,) = (tmp_path / "uploads").glob(upload["upload_id"] + "__*")
    return path


def test_channel_and_geography_bulk_deletion_preserves_other_populations(tmp_path, monkeypatch):
    client = client_for(tmp_path, monkeypatch)
    web = upload(client, [row(id="web")])
    mobile = upload(client, [row(channel="Móvil", id="app")], channel="Móvil")
    thermal = upload(client, [row(id="thermal")], kind="termico")
    mexico = upload(client, [row("Mexico", id="mx")], country=MX)
    assert all(item["status"] == "completed" for item in (web, mobile, thermal, mexico))
    taxonomy = client.app.state.dashboard_service.taxonomy
    context = UploadContext(AR)
    taxonomy.save_state(context, {**taxonomy.state(context), "marker": "keep"})
    HelixExchange(taxonomy, tmp_path)
    with client.app.state.repository._connect() as db:
        db.execute(
            "INSERT INTO helix_incident_links VALUES (?,?,?,?,?)",
            (context_key(context), "scope", "INC-1", "fp", '{"links":[]}'),
        )
    assert inventory(client, channel="Web")["total_uploads"] == 1
    assert inventory(client, channel="Móvil")["uploads"][0]["upload_id"] == mobile["upload_id"]
    wrong = client.delete(
        "/api/data/nps", params=params(channel="Web", upload_id=mobile["upload_id"])
    )
    assert wrong.status_code == 409
    stale = client.delete("/api/data/nps", params=params(channel="Web", expected_uploads=2))
    assert stale.status_code == 409
    result = delete(client, channel="Web", expected_uploads=1)
    assert result["removed_uploads"] == result["removed_records"] == 1
    assert result["restored_records"] == 0
    assert frame(client).ID.tolist() == ["app"]
    assert frame(client, kind="termico").ID.tolist() == ["thermal"]
    assert frame(client, owner=MX).ID.tolist() == ["mx"]
    assert taxonomy.state(context)["marker"] == "keep"
    with client.app.state.repository._connect() as db:
        assert db.execute("SELECT count(*) FROM helix_incident_links").fetchone()[0] == 1
    assert not list((tmp_path / "uploads").glob(web["upload_id"] + "__*"))
    assert source(tmp_path, mobile).exists()
    assert inventory(client, channel="Web")["total_uploads"] == 0


def test_thermal_full_load_and_four_analysis_channels(tmp_path, monkeypatch):
    client = client_for(tmp_path, monkeypatch)
    channels = ["BBVA en general", "Web", "Móvil", "Otros Canales"]
    rows = [row("Mexico", channel=channel, id=str(i)) for i, channel in enumerate(channels)]
    result = upload(client, rows, country=MX, kind="termico")
    assert result["status"] == "completed", result
    assert result["load_channel"] == "Todos"
    assert len(frame(client, MX, "termico")) == 4
    for channel in ["BBVA", "Web", "App"]:
        assert len(frame(client, MX, "termico", channel)) == 1
    # The historical source channel is retained, but is no longer a selectable filter.
    assert frame(client, MX, "termico", "Otros Canales").ID.tolist() == ["3"]
    thermal_params = {"service_origin": MX, "survey_type": "termico"}
    thermal_options = client.get("/api/dashboard/context", params=thermal_params).json()
    assert thermal_options["score_channels"] == ["Todos", "Web", "App", "BBVA"]
    canal_options = client.get(
        "/api/dashboard/context", params={**thermal_params, "survey_type": "canal"}
    ).json()
    assert canal_options["score_channels"] == ["Todos", "Web", "App"]
    service = client.app.state.dashboard_service
    context = UploadContext(MX, survey_type="termico")
    history, _ = service._comment_analysis_frame(context)
    assert set(service.comments_scope(history, score_channel="Todos", nps_group="Todos").ID) == set(
        "0123"
    )
    assert service.comments_scope(history, score_channel="BBVA", nps_group="Todos").ID.tolist() == [
        "0"
    ]
    assert service._available_score_channels(history) == ["Todos", "Web", "App", "BBVA"]
    response = client.get("/api/data/nps", params=params(owner=MX, kind="termico", channel="Web"))
    assert response.status_code == 422
    for kind, channel in (("canal", "Todos"), ("termico", "Web")):
        response = client.post(
            "/api/uploads/nps",
            data={"service_origin": MX, "survey_type": kind, "survey_channel": channel},
            files={"file": ("test.xlsx", workbook(rows))},
        )
        assert response.status_code == 422, response.text
    assert (
        delete(client, owner=MX, kind="termico", upload_id=result["upload_id"])["removed_records"]
        == 4
    )
    assert frame(client, MX, "termico").empty


def test_thermal_missing_channel_remains_in_complete_population(tmp_path, monkeypatch):
    client = client_for(tmp_path, monkeypatch)
    rows = [
        row("Mexico", channel="Web", id="web"),
        row("Mexico", channel="", id="unknown"),
        row("Mexico", channel="Otros", id="other"),
    ]
    result = upload(client, rows, country=MX, kind="termico")
    assert result["status"] == "completed", result
    assert any(issue["code"] == "thermal_channel_missing" for issue in result["issues"])
    assert set(frame(client, MX, "termico").ID) == {"web", "unknown", "other"}
    assert frame(client, MX, "termico", "Web").ID.tolist() == ["web"]
    assert frame(client, MX, "termico", "Otros Canales").ID.tolist() == ["other"]
    assert frame(client, MX, "termico", "App").empty
    assert frame(client, MX, "termico", "BBVA").empty
    invalid = upload(
        client, [row("Mexico", channel="No reconocido", id="bad")], country=MX, kind="termico"
    )
    assert invalid["status"] == "failed"
    assert any(issue["code"] == "survey_channel_mismatch" for issue in invalid["issues"])
    assert len(frame(client, MX, "termico")) == 3


def test_deleting_one_load_retains_identical_response_without_replaying(tmp_path, monkeypatch):
    client = client_for(tmp_path, monkeypatch)
    first = upload(client, [row(id="shared"), row(id="first")])
    second = upload(client, [row(id="shared"), row(id="second")])
    # The surviving copy of shared is identical. No replay (nor unrelated
    # historical source file) is needed to keep it.
    source(tmp_path, first).unlink()
    result = delete(client, channel="Web", upload_id=second["upload_id"])
    assert result["removed_records"] == 1
    assert result["retained_records"] == 1
    assert result["restored_records"] == 0
    assert set(frame(client).ID) == {"shared", "first"}
    with client.app.state.repository._connect() as db:
        current = db.execute(
            "SELECT first_upload_id,last_upload_id,times_seen FROM records WHERE external_id='shared'"
        ).fetchone()
        assert tuple(current) == (first["upload_id"], first["upload_id"], 1)


def test_restore_only_previous_changed_version(tmp_path, monkeypatch):
    client = client_for(tmp_path, monkeypatch)
    previous = upload(client, [row(id="shared", score=2)])
    unrelated = upload(client, [row(id="unrelated", score=9)])
    later = upload(client, [row(id="shared", score=8), row(id="new")])
    keys_before = dict(zip(frame(client).ID, frame(client)._business_key, strict=True))
    source(tmp_path, unrelated).unlink()
    result = delete(client, channel="Web", upload_id=later["upload_id"])
    assert result["restored_records"] == 1
    assert result["removed_records"] == 1
    actual = frame(client)
    assert dict(zip(actual.ID, actual.NPS, strict=True)) == {"shared": 2.0, "unrelated": 9.0}
    assert dict(zip(actual.ID, actual._business_key, strict=True)) == {
        k: v for k, v in keys_before.items() if k != "new"
    }
    assert source(tmp_path, previous).exists()


def test_missing_required_source_rolls_back(tmp_path, monkeypatch):
    client = client_for(tmp_path, monkeypatch)
    previous = upload(client, [row(id="shared", score=2)])
    later = upload(client, [row(id="shared", score=8), row(id="new")])
    source(tmp_path, previous).unlink()
    before = frame(client).copy()
    response = client.delete(
        "/api/data/nps", params=params(channel="Web", upload_id=later["upload_id"])
    )
    assert response.status_code == 409, response.text
    pd.testing.assert_frame_equal(frame(client), before)
    assert inventory(client)["total_uploads"] == 2
    assert source(tmp_path, later).exists()


@pytest.mark.parametrize("version", [4, 5])
def test_upgrade_infers_only_proven_historical_uploads(tmp_path, monkeypatch, version):
    client = client_for(tmp_path, monkeypatch)
    repo = client.app.state.repository
    web = upload(client, [row(id="web")])
    mobile = upload(client, [row(channel="Móvil", id="app")], channel="App")
    unknown = upload(client, [row(id="unknown")])
    thermal = upload(
        client, [row("Mexico", channel="BBVA en general", id="thermal")], country=MX, kind="termico"
    )
    assert thermal["status"] == "completed"
    with repo._connect() as db:
        db.execute("UPDATE uploads SET survey_channel='' ")
        db.execute(
            "UPDATE upload_records SET record_fingerprint='unverifiable' WHERE upload_id=?",
            (unknown["upload_id"],),
        )
        db.execute("DROP INDEX idx_uploads_deletion")
        db.execute("ALTER TABLE uploads DROP COLUMN legacy_channel")
        db.execute("ALTER TABLE uploads DROP COLUMN sheet_name")
        db.execute(f"PRAGMA user_version={version}")
    assert migrate_survey_database(repo.db_path) is not None
    assert migrate_survey_database(repo.db_path) is None
    inv = inventory(client)
    assert inv["unscoped_uploads"] == 1
    assert {u["upload_id"]: u["load_channel"] for u in inv["uploads"]} == {
        web["upload_id"]: "Web",
        mobile["upload_id"]: "App",
        unknown["upload_id"]: "",
    }
    assert inventory(client, owner=MX, kind="termico")["uploads"][0]["load_channel"] == "Todos"
    result = delete(client, channel="Web")
    assert result["removed_uploads"] == 1
    assert set(frame(client).ID) == {"app", "unknown"}
    assert result["unscoped_uploads"] == 1
    assert delete(client)["removed_uploads"] == 2
    assert frame(client).empty
    assert frame(client, MX, "termico").ID.tolist() == ["thermal"]


def test_complete_type_deletion_does_not_require_old_files(tmp_path, monkeypatch):
    client = client_for(tmp_path, monkeypatch)
    first = upload(client, [row(id="shared", score=2)])
    second = upload(client, [row(id="shared", score=9)])
    for item in (first, second):
        source(tmp_path, item).unlink()
    assert delete(client)["removed_uploads"] == 2
    assert frame(client).empty


def test_legacy_unscoped_endpoint_cannot_erase_a_company(tmp_path, monkeypatch):
    client = client_for(tmp_path, monkeypatch)
    upload(client, [row()])
    response = client.delete("/api/data", params={"service_origin": AR})
    assert response.status_code == 409, response.text
    assert len(frame(client)) == 1


def test_exact_sheet_and_fingerprint_are_retained_for_historical_restore(tmp_path, monkeypatch):
    import io

    client = client_for(tmp_path, monkeypatch)
    payload = io.BytesIO()
    with pd.ExcelWriter(payload, engine="openpyxl") as writer:
        pd.DataFrame([row(id="shared", score=2)]).to_excel(writer, sheet_name="First", index=False)
        pd.DataFrame([row(id="shared", score=9)]).to_excel(writer, sheet_name="Second", index=False)
    uploaded = []
    for sheet in ("First", "Second"):
        response = client.post(
            "/api/uploads/nps",
            data={
                "service_origin": AR,
                "survey_type": "canal",
                "survey_channel": "Web",
                "sheet_name": sheet,
            },
            files={"file": ("two-sheets.xlsx", payload.getvalue())},
        )
        assert response.status_code == 200, response.text
        result = response.json()
        assert result["status"] == "completed", result
        assert result["sheet_name"] == sheet
        uploaded.append(result)
    assert frame(client).NPS.tolist() == [9]
    result = delete(client, channel="Web", upload_id=uploaded[1]["upload_id"])
    assert result["restored_records"] == 1
    assert frame(client).NPS.tolist() == [2]


def test_historical_mixed_file_remains_indivisible(tmp_path, monkeypatch):
    client = client_for(tmp_path, monkeypatch)
    repo = client.app.state.repository
    service = client.app.state.service
    mixed = service.ingest_excel(
        filename="legacy.xlsx",
        payload=workbook([row(id="web"), row(channel="App", id="app")]),
        context=UploadContext(AR),
    )
    assert mixed["status"] == "completed", mixed
    with repo._connect() as db:
        db.execute("PRAGMA user_version=5")
    migrate_survey_database(repo.db_path)
    inv = inventory(client)
    assert inv["unscoped_uploads"] == 1
    assert inv["uploads"][0]["load_channel"] == "Todos"
    assert inventory(client, channel="Web")["total_uploads"] == 0
    assert inventory(client, channel="App")["total_uploads"] == 0
    assert delete(client, upload_id=mixed["upload_id"])["removed_records"] == 2
