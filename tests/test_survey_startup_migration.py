"""The active database is upgraded before the API can serve requests."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from test_survey_scope_refactor import row, upload

from nps_lens.api.app import create_app
from nps_lens.repositories import survey_migration
from nps_lens.repositories.sqlite_repository import SqliteNpsRepository
from nps_lens.services.helix_exchange import HelixExchange
from nps_lens.settings import Settings

OWNERS = ("BBVA Argentina", "BBVA M\u00e9xico", "Test Bank")
TYPES = {OWNERS[0]: "canal", OWNERS[1]: "termico", OWNERS[2]: "unassigned"}


def _version(path: Path) -> int:
    with closing(sqlite3.connect(path)) as db:
        return survey_migration.schema_version(db)


def _backups(path: Path) -> list[Path]:
    return sorted(path.parent.glob(path.name + ".before-survey-*.sqlite3"))


def _legacy(settings: Settings) -> tuple[list[tuple], list[tuple]]:
    """Build genuine rows via the API, then restore the preceding schema."""
    with TestClient(create_app(settings)) as client:
        assert _version(settings.database_path) == 6
        assert not _backups(settings.database_path)
        for owner in OWNERS:
            assert upload(client, [row(owner)], country=owner)["status"] == "completed"
        HelixExchange(client.app.state.dashboard_service.taxonomy, settings.data_dir)
    with closing(sqlite3.connect(settings.database_path)) as db, db:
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
        for owner in OWNERS:
            db.execute(
                "INSERT INTO taxonomy_state VALUES (?,?)",
                (owner, json.dumps({"active": "SOURCE", "marker": owner})),
            )
            db.execute(
                "INSERT INTO helix_incident_links VALUES (?,?,?,?,?)",
                (owner, "scope", "INC-1", "fp", '{"links":[]}'),
            )
        records = db.execute(
            "SELECT service_origin,business_key FROM records ORDER BY 1"
        ).fetchall()
        references = db.execute(
            "SELECT upload_id,business_key FROM upload_records ORDER BY 1,2"
        ).fetchall()
    return records, references


@pytest.fixture
def runtime_settings(tmp_path, monkeypatch):
    for key in (
        "NPS_LENS_DATABASE_PATH",
        "NPS_LENS_DATA_DIR",
        "NPS_LENS_EQUIVALENCES_PATH",
        "NPS_LENS_COLUMN_ALIASES_PATH",
        "NPS_LENS_DOTENV_PATH",
        "NPS_LENS_KNOWLEDGE_DIR",
    ):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("NPS_LENS_SERVICE_ORIGIN_BUUG", json.dumps(OWNERS))
    monkeypatch.setenv("NPS_LENS_DEFAULT_SERVICE_ORIGIN", OWNERS[0])
    monkeypatch.setenv("NPS_LENS_AUTH_MODE", "local")
    monkeypatch.setenv("NPS_LENS_UI_DOWNLOADS_PATH", str(tmp_path / "downloads"))
    monkeypatch.setenv("NPS_LENS_APP_HOME", str(tmp_path / "build-home"))
    develop = tmp_path / "develop"
    develop.mkdir()
    monkeypatch.chdir(develop)
    monkeypatch.setattr(sys, "frozen", False, raising=False)
    return Settings.from_env()


def _assert_migrated(path, records, references):
    with closing(sqlite3.connect(path)) as db:
        assert survey_migration.schema_version(db) == 6
        assert db.execute("PRAGMA quick_check").fetchone() == ("ok",)
        assert not db.execute("PRAGMA foreign_key_check").fetchall()
        assert (
            db.execute("SELECT service_origin,business_key FROM records ORDER BY 1").fetchall()
            == records
        )
        assert (
            db.execute("SELECT upload_id,business_key FROM upload_records ORDER BY 1,2").fetchall()
            == references
        )
        assert dict(db.execute("SELECT service_origin,survey_type FROM records")) == TYPES
        assert dict(db.execute("SELECT service_origin,survey_type FROM uploads")) == TYPES
        assert db.execute("SELECT count(*) FROM nps_response_identity").fetchone()[0] == len(
            records
        )
        scopes = {f"{owner}:survey:{kind}" for owner, kind in TYPES.items()}
        assert {r[0] for r in db.execute("SELECT context FROM taxonomy_state")} == scopes
        assert {r[0] for r in db.execute("SELECT context FROM helix_incident_links")} == scopes
    (backup,) = _backups(path)
    with closing(sqlite3.connect(backup)) as db:
        assert survey_migration.schema_version(db) == 3
        assert (
            db.execute("SELECT service_origin,business_key FROM records ORDER BY 1").fetchall()
            == records
        )
        assert {r[0] for r in db.execute("SELECT context FROM taxonomy_state")} == set(OWNERS)
    return backup


def test_develop_and_frozen_migrate_independently(runtime_settings, tmp_path, monkeypatch):
    develop = runtime_settings
    assert develop.database_path == Path("data/nps_lens.sqlite3")
    assert develop.database_path.resolve() == tmp_path / "develop/data/nps_lens.sqlite3"
    dev_records, dev_refs = _legacy(develop)
    monkeypatch.setattr(sys, "frozen", True)
    frozen = Settings.from_env()
    assert frozen.database_path == tmp_path / "build-home/data/nps_lens.sqlite3"
    build_records, build_refs = _legacy(frozen)
    with TestClient(create_app(frozen)) as client:
        assert client.get("/api/health").status_code == 200
    build_backup = _assert_migrated(frozen.database_path, build_records, build_refs)
    assert _version(develop.database_path) == 3
    assert not _backups(develop.database_path)
    monkeypatch.setattr(sys, "frozen", False)
    with TestClient(create_app(develop)) as client:
        assert client.get("/api/health").status_code == 200
    dev_backup = _assert_migrated(develop.database_path, dev_records, dev_refs)

    def unexpected(*args, **kwargs):
        pytest.fail("A current database must not be migrated or backed up again")

    monkeypatch.setattr(survey_migration, "migrate_survey_schema", unexpected)
    monkeypatch.setattr(survey_migration, "_backup_database", unexpected)
    with TestClient(create_app(develop)) as client:
        assert client.get("/api/health").status_code == 200
    monkeypatch.setattr(sys, "frozen", True)
    with TestClient(create_app(frozen)) as client:
        assert client.get("/api/health").status_code == 200
    assert _backups(develop.database_path) == [dev_backup]
    assert _backups(frozen.database_path) == [build_backup]


def test_concurrent_migration_includes_wal(runtime_settings):
    path = runtime_settings.database_path
    records, references = _legacy(runtime_settings)
    with closing(sqlite3.connect(path)) as writer:
        assert writer.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)
        writer.execute("PRAGMA wal_autocheckpoint=0")
        writer.execute("UPDATE records SET nps_score=9 WHERE service_origin=?", (OWNERS[0],))
        writer.commit()
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(
                pool.map(lambda _: survey_migration.migrate_survey_database(path), range(2))
            )
        assert sum(result is not None for result in results) == 1
    backup = _assert_migrated(path, records, references)
    for candidate in (path, backup):
        with closing(sqlite3.connect(candidate)) as db:
            assert db.execute(
                "SELECT nps_score FROM records WHERE service_origin=?", (OWNERS[0],)
            ).fetchone() == (9.0,)


def test_conflict_rolls_back_and_retains_recovery_copy(runtime_settings):
    path = runtime_settings.database_path
    records, references = _legacy(runtime_settings)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("INSERT INTO taxonomy_state VALUES (?,?)", (OWNERS[0] + ":survey:canal", "{}"))
    with pytest.raises(ValueError, match="Conflicto de taxonom"):
        create_app(runtime_settings)
    assert _version(path) == 3
    (backup,) = _backups(path)
    with closing(sqlite3.connect(path)) as db, db:
        assert "survey_type" not in {r[1] for r in db.execute("PRAGMA table_info(records)")}
        assert (
            db.execute("SELECT service_origin,business_key FROM records ORDER BY 1").fetchall()
            == records
        )
        assert (
            db.execute("SELECT upload_id,business_key FROM upload_records ORDER BY 1,2").fetchall()
            == references
        )
        db.execute("DELETE FROM taxonomy_state WHERE context=?", (OWNERS[0] + ":survey:canal",))
    original_backup = hashlib.sha256(backup.read_bytes()).hexdigest()
    with TestClient(create_app(runtime_settings)) as client:
        assert client.get("/api/health").status_code == 200
    assert _version(path) == 6
    assert len(_backups(path)) == 2
    assert hashlib.sha256(backup.read_bytes()).hexdigest() == original_backup


def test_backup_failure_prevents_migration(runtime_settings, monkeypatch):
    path = runtime_settings.database_path
    _legacy(runtime_settings)

    def fail(_path):
        raise OSError("Simulated disk error")

    monkeypatch.setattr(survey_migration, "_backup_database", fail)
    with pytest.raises(OSError, match="Simulated disk error"):
        create_app(runtime_settings)
    assert _version(path) == 3
    with closing(sqlite3.connect(path)) as db:
        assert "survey_type" not in {r[1] for r in db.execute("PRAGMA table_info(records)")}
    assert not _backups(path)


def test_v2_runs_existing_migrations_before_survey(runtime_settings):
    path = runtime_settings.database_path
    records, _ = _legacy(runtime_settings)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("PRAGMA user_version=2")
    with TestClient(create_app(runtime_settings)) as client:
        assert client.get("/api/health").status_code == 200
    assert _version(path) == 6
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT count(*) FROM records").fetchone()[0] == len(records)
        assert dict(db.execute("SELECT service_origin,survey_type FROM records")) == TYPES
    (backup,) = _backups(path)
    assert _version(backup) == 3


def test_future_version_is_not_modified(tmp_path):
    path = tmp_path / "future.sqlite3"
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("PRAGMA user_version=7")
    before = path.read_bytes()
    with pytest.raises(ValueError, match="v7"):
        SqliteNpsRepository(path)
    assert path.read_bytes() == before
    assert not _backups(path)


def test_optional_script_uses_the_same_migration(runtime_settings):
    path = runtime_settings.database_path
    records, references = _legacy(runtime_settings)
    command = [
        sys.executable,
        str(Path(__file__).resolve().parents[1] / "scripts/migrate_nps_survey_types.py"),
        "--database",
        str(path),
    ]
    before = hashlib.sha256(path.read_bytes()).hexdigest()
    preview = json.loads(subprocess.check_output(command, text=True))
    assert preview["mode"] == "dry-run"
    assert _version(path) == 3
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before
    assert not _backups(path)
    applied = json.loads(subprocess.check_output([*command, "--apply"], text=True))
    assert applied["before"] == preview["before"]
    assert applied["after"] == preview["after"]
    assert Path(applied["backup"]) == _assert_migrated(path, records, references).resolve()


def test_explicit_database_path_is_respected(runtime_settings, tmp_path, monkeypatch):
    original = runtime_settings.database_path
    _legacy(runtime_settings)
    custom = tmp_path / "custom" / "active.sqlite3"
    monkeypatch.setenv("NPS_LENS_DATABASE_PATH", str(custom))
    configured = Settings.from_env()
    assert configured.database_path == custom
    records, references = _legacy(configured)
    with TestClient(create_app(configured)) as client:
        assert client.get("/api/health").status_code == 200
    _assert_migrated(custom, records, references)
    assert _version(original) == 3
    assert not _backups(original)
