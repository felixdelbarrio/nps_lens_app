"""Add survey identity without rewriting existing response IDs or LLM evidence."""

from __future__ import annotations

import json
import os
import sqlite3
import tempfile
from collections.abc import Mapping
from contextlib import closing
from pathlib import Path
from typing import Any, TypedDict

from nps_lens.domain.survey_scope import (
    canonical_channel,
    normalized_label,
    survey_type,
    taxonomy_scope_key,
)

PRE_SURVEY_SCHEMA_VERSION = 3
SURVEY_SCHEMA_VERSION = 6
MIGRATION_TIMEOUT_SECONDS = 30

CONTEXT_TABLES = (
    "taxonomy_state",
    "taxonomy_artifacts",
    "taxonomy_exchange",
    "helix_exchange",
    "helix_incident_categories",
    "helix_incident_links",
    "helix_classifications",
)
DEFAULT_LEGACY_TYPES = {
    "bbva argentina": "canal",
    "argentina": "canal",
    "bbva mexico": "termico",
    "mexico": "termico",
}


def migrate_survey_schema(
    db: sqlite3.Connection, assignments: Mapping[str, str] | None = None
) -> dict[str, int]:
    """Called in a write transaction. Unknown legacy owners stay unassigned."""
    mapping = {
        **DEFAULT_LEGACY_TYPES,
        **{normalized_label(k): survey_type(v) for k, v in (assignments or {}).items()},
    }
    tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    for table in ("records", "uploads"):
        columns = {row[1] for row in db.execute(f"PRAGMA table_info({table})")}
        if "survey_type" not in columns:
            db.execute(
                f"ALTER TABLE {table} ADD COLUMN survey_type TEXT NOT NULL DEFAULT 'unassigned' CHECK(survey_type IN ('canal','termico','unassigned'))"
            )
    if "survey_channel" not in {row[1] for row in db.execute("PRAGMA table_info(uploads)")}:
        db.execute(
            "ALTER TABLE uploads ADD COLUMN survey_channel TEXT NOT NULL DEFAULT '' CHECK(survey_channel IN ('','Web','App','BBVA','Otros Canales','Todos'))"
        )
    if "legacy_channel" not in {row[1] for row in db.execute("PRAGMA table_info(uploads)")}:
        db.execute(
            "ALTER TABLE uploads ADD COLUMN legacy_channel TEXT NOT NULL DEFAULT '' CHECK(legacy_channel IN ('','Web','App','Todos'))"
        )
    if "sheet_name" not in {row[1] for row in db.execute("PRAGMA table_info(uploads)")}:
        db.execute("ALTER TABLE uploads ADD COLUMN sheet_name TEXT NOT NULL DEFAULT ''")
    db.execute(
        "CREATE INDEX IF NOT EXISTS idx_upload_records_business ON upload_records(business_key,upload_id)"
    )
    db.execute(
        "CREATE INDEX IF NOT EXISTS idx_uploads_deletion ON uploads(service_origin,survey_type,COALESCE(NULLIF(survey_channel,''),legacy_channel),uploaded_at DESC,upload_id DESC)"
    )
    if "taxonomy_artifacts" in tables:
        db.execute(
            "CREATE INDEX IF NOT EXISTS idx_taxonomy_artifacts_context_mode ON taxonomy_artifacts(context,mode)"
        )
    db.execute(
        "CREATE INDEX IF NOT EXISTS idx_records_survey ON records(service_origin,survey_type,response_at,source_channel)"
    )
    db.execute(
        "CREATE INDEX IF NOT EXISTS idx_uploads_survey ON uploads(service_origin,survey_type,file_hash,status)"
    )
    db.execute(
        "CREATE TABLE IF NOT EXISTS nps_response_identity (owner TEXT NOT NULL, survey_type TEXT NOT NULL, base_key TEXT NOT NULL, business_key TEXT NOT NULL UNIQUE, PRIMARY KEY(owner,survey_type,base_key))"
    )
    owners = {
        row[0]
        for table in ("records", "uploads")
        for row in db.execute(
            f"SELECT DISTINCT service_origin FROM {table} WHERE survey_type='unassigned'"
        )
    }
    for table in CONTEXT_TABLES:
        if table in tables:
            owners.update(
                row[0]
                for row in db.execute(
                    f"SELECT DISTINCT context FROM {table} WHERE instr(context, ':survey:')=0"
                )
            )
    for table in CONTEXT_TABLES:
        if table in tables:
            owners.update(
                row[0].removesuffix(":survey:unassigned")
                for row in db.execute(
                    f"SELECT DISTINCT context FROM {table} WHERE context LIKE ?",
                    ("%:survey:unassigned",),
                )
            )
    counts = {}
    for owner in sorted(owners):
        kind = mapping.get(normalized_label(owner), "unassigned")
        counts[owner] = (
            db.execute(
                "UPDATE records SET survey_type=? WHERE service_origin=? AND survey_type='unassigned'",
                (kind, owner),
            ).rowcount
            if kind != "unassigned"
            else 0
        )
        if kind != "unassigned":
            db.execute(
                "UPDATE uploads SET survey_type=? WHERE service_origin=? AND survey_type='unassigned'",
                (kind, owner),
            )
            db.execute(
                "UPDATE nps_response_identity SET survey_type=? WHERE owner=? AND survey_type='unassigned'",
                (kind, owner),
            )
        target = taxonomy_scope_key(owner, kind)
        for table in CONTEXT_TABLES:
            if table not in tables:
                continue
            old: tuple[str, ...] = (
                (str(owner), taxonomy_scope_key(owner, "unassigned"))
                if kind != "unassigned"
                else (str(owner),)
            )
            if target in old:
                old = tuple(x for x in old if x != target)
            for previous in old:
                # Conflicting scope state must be reviewed, not merged by overwriting.
                if db.execute(
                    f"SELECT 1 FROM {table} WHERE context=? LIMIT 1", (previous,)
                ).fetchone():
                    if db.execute(
                        f"SELECT 1 FROM {table} WHERE context=? LIMIT 1", (target,)
                    ).fetchone():
                        raise ValueError(
                            f"Conflicto de taxonomía histórica: {owner}. Revisa la migración antes de continuar."
                        )
                    if table in {"taxonomy_exchange", "taxonomy_state"}:
                        # Preserve the old corpus namespace of pending jobs; restore checks use provenance.
                        rows = db.execute(
                            f"SELECT rowid,payload FROM {table} WHERE context=?", (previous,)
                        ).fetchall()
                        for rowid, payload in rows:
                            data = json.loads(payload)
                            if table == "taxonomy_exchange":
                                data.setdefault("legacy_corpus_context", owner)
                            elif isinstance(data.get("restored"), dict):
                                # A restored historical snapshot may not carry the new dimension.
                                data["legacy_survey_type"] = kind
                            db.execute(
                                f"UPDATE {table} SET payload=? WHERE rowid=?",
                                (json.dumps(data, ensure_ascii=False), rowid),
                            )
                    db.execute(f"UPDATE {table} SET context=? WHERE context=?", (target, previous))
    db.execute(
        "INSERT OR IGNORE INTO nps_response_identity(owner,survey_type,base_key,business_key) "
        "SELECT service_origin,survey_type,business_key,business_key FROM records "
        "WHERE NOT EXISTS (SELECT 1 FROM nps_response_identity i "
        "WHERE i.business_key=records.business_key)"
    )
    # A single approved historical channel catalog can seed the common catalog if
    # no common state exists. Keep the original scope and all of its artifacts.
    # Never promote a frozen or proposed-only catalog or decide between competing catalogs.
    if schema_version(db) in (PRE_SURVEY_SCHEMA_VERSION, 4) and "taxonomy_state" in tables:
        grouped: dict[str, list[dict[str, Any]]] = {}
        for context, payload in db.execute(
            "SELECT context,payload FROM taxonomy_state WHERE instr(context, ':channel:')>0"
        ):
            state = json.loads(payload)
            if not state.get("restored") and (
                state.get("discovered_taxonomy") or state.get("artifacts")
            ):
                grouped.setdefault(context.split(":channel:", 1)[0], []).append(state)
        for target, states in grouped.items():
            if (
                len(states) != 1
                or db.execute("SELECT 1 FROM taxonomy_state WHERE context=?", (target,)).fetchone()
            ):
                continue
            state = dict(states[0])
            for field in (
                "designer_progress",
                "proposed_discovered_taxonomy",
                "proposed_discovered_fingerprint",
                "designer_review",
            ):
                state.pop(field, None)
            db.execute(
                "INSERT INTO taxonomy_state VALUES (?,?)",
                (target, json.dumps(state, ensure_ascii=False)),
            )
    # Exact evidence identities can be reused across former channel-specific scopes.
    # Never overwrite existing common decisions or choose between conflicting archives.
    if schema_version(db) in (PRE_SURVEY_SCHEMA_VERSION, 4):
        for table in ("helix_incident_categories", "helix_incident_links"):
            if table in tables:
                db.execute(
                    f"""
                    INSERT OR IGNORE INTO {table}(context,scope,incident,fingerprint,payload)
                    SELECT substr(context,1,instr(context,':channel:')-1),scope,incident,
                           min(fingerprint),min(payload)
                    FROM {table} WHERE instr(context,':channel:')>0
                    GROUP BY 1,scope,incident
                    HAVING count(DISTINCT fingerprint)=1 AND count(DISTINCT payload)=1
                """
                )
    # Infer a legacy upload's channel only if every historical reference still
    # has the same fingerprint and belongs to that upload's company/type. A
    # mixed or unprovable file remains indivisible and visible under Todos.
    # Inferred metadata is separate from the original parser declaration.
    db.create_function("nps_channel", 1, canonical_channel, deterministic=True)
    db.execute(
        "UPDATE uploads SET legacy_channel='Todos' WHERE survey_type='termico' AND survey_channel='' AND legacy_channel=''"
    )
    db.execute(
        """
        WITH known AS (
            SELECT u.upload_id,
                   CASE WHEN count(DISTINCT nps_channel(r.source_channel))=1
                        THEN min(nps_channel(r.source_channel)) ELSE 'Todos' END AS channel
            FROM uploads u JOIN upload_records e ON e.upload_id=u.upload_id
            LEFT JOIN records r ON r.business_key=e.business_key
                AND r.record_fingerprint=e.record_fingerprint
                AND r.service_origin=u.service_origin AND r.survey_type=u.survey_type
            WHERE u.survey_type='canal' AND u.survey_channel='' AND u.legacy_channel=''
              AND u.status IN ('completed','replaced')
            GROUP BY u.upload_id
            HAVING count(*)=sum(CASE WHEN r.business_key IS NOT NULL AND
                         nps_channel(r.source_channel) IN ('Web','App') THEN 1 ELSE 0 END)
        )
        UPDATE uploads SET legacy_channel=(SELECT channel FROM known WHERE known.upload_id=uploads.upload_id)
        WHERE upload_id IN (SELECT upload_id FROM known)
    """
    )
    if schema_version(db) in (PRE_SURVEY_SCHEMA_VERSION, 4, 5):
        db.execute(f"PRAGMA user_version = {SURVEY_SCHEMA_VERSION}")
    return counts


class SurveyInventoryRow(TypedDict):
    owner: str
    survey_type: str
    records: int


class SurveyMigrationResult(TypedDict):
    before: list[SurveyInventoryRow]
    after: list[SurveyInventoryRow]
    assigned: dict[str, int]
    backup: str | None


def schema_version(db: sqlite3.Connection) -> int:
    return int(db.execute("PRAGMA user_version").fetchone()[0])


def inventory(db: sqlite3.Connection) -> list[SurveyInventoryRow]:
    columns = {row[1] for row in db.execute("PRAGMA table_info(records)")}
    kind = "survey_type" if "survey_type" in columns else "'unassigned'"
    return [
        {"owner": str(row[0]), "survey_type": str(row[1]), "records": int(row[2])}
        for row in db.execute(
            f"SELECT service_origin,{kind},count(*) FROM records GROUP BY 1,2 ORDER BY 1,2"
        )
    ]


def _check_integrity(db: sqlite3.Connection) -> None:
    if db.execute("PRAGMA quick_check").fetchone()[0] != "ok":
        raise ValueError("SQLite no supera quick_check; migración detenida.")
    if db.execute("PRAGMA foreign_key_check").fetchone() is not None:
        raise ValueError("SQLite contiene referencias inválidas; migración detenida.")


def _backup_database(path: Path) -> Path:
    """Snapshot committed data (including WAL), with the caller holding a writer lock.

    Never call Connection.backup on the connection holding the write transaction:
    SQLite can wait for that transaction indefinitely. A separate reader is safe.
    A temporary file prevents a failed backup from looking like a valid recovery copy.
    """
    descriptor, filename = tempfile.mkstemp(
        prefix=path.name + ".before-survey-", suffix=".tmp", dir=path.parent
    )
    os.close(descriptor)
    temporary = Path(filename)
    backup = temporary.with_suffix(".sqlite3")
    try:
        with (
            closing(
                sqlite3.connect(
                    path.as_uri() + "?mode=ro", uri=True, timeout=MIGRATION_TIMEOUT_SECONDS
                )
            ) as source,
            closing(sqlite3.connect(temporary)) as target,
        ):
            source.backup(target)
            _check_integrity(target)
        os.replace(temporary, backup)
    finally:
        temporary.unlink(missing_ok=True)
    return backup


def migrate_survey_database(
    path: Path,
    assignments: Mapping[str, str] | None = None,
    *,
    initialize_empty: bool = False,
    allow_current: bool = False,
    backup: bool = True,
) -> SurveyMigrationResult | None:
    """Single checked v3/v4/v5 -> v6 migration for startup and the optional CLI.

    Only explicitly requested manual runs may revisit the current schema to assign legacy owners.
    New, empty databases can be initialized directly without a recovery copy.
    Pre-v3 databases must first pass the existing repository migrations.
    """
    path = path.expanduser().resolve(strict=True)
    with closing(sqlite3.connect(path, timeout=MIGRATION_TIMEOUT_SECONDS)) as db:
        # Fast path: no lock, scan, or backup once the database is migrated.
        if schema_version(db) == SURVEY_SCHEMA_VERSION and not allow_current:
            return None
        db.execute("PRAGMA foreign_keys=ON")
        with db:
            db.execute("BEGIN IMMEDIATE")
            # Recheck after acquiring the lock: another process may have migrated it.
            version = schema_version(db)
            if version == SURVEY_SCHEMA_VERSION and not allow_current:
                return None
            fresh = initialize_empty and version == 0
            if fresh:
                tables = ("records", "uploads", "upload_records", *CONTEXT_TABLES)
                present = {
                    row[0]
                    for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")
                }
                if any(
                    db.execute(f"SELECT 1 FROM {table} LIMIT 1").fetchone() is not None
                    for table in tables
                    if table in present
                ):
                    raise ValueError("La base no está vacía; requiere las migraciones anteriores.")
            elif version not in (PRE_SURVEY_SCHEMA_VERSION, 4, 5, SURVEY_SCHEMA_VERSION):
                raise ValueError(f"Esquema SQLite v{version} incompatible con la migración NPS v6.")
            _check_integrity(db)
            before = inventory(db)
            uploads_before = int(db.execute("SELECT count(*) FROM uploads").fetchone()[0])
            references_before = int(db.execute("SELECT count(*) FROM upload_records").fetchone()[0])
            recovery = _backup_database(path) if backup and not fresh else None
            if fresh:
                db.execute(f"PRAGMA user_version = {PRE_SURVEY_SCHEMA_VERSION}")
            assigned = migrate_survey_schema(db, assignments)
            after = inventory(db)
            if (
                sum(row["records"] for row in before) != sum(row["records"] for row in after)
                or uploads_before != db.execute("SELECT count(*) FROM uploads").fetchone()[0]
                or references_before
                != db.execute("SELECT count(*) FROM upload_records").fetchone()[0]
            ):
                raise ValueError(
                    "La migración alteró el número de respuestas, cargas o referencias."
                )
            missing = db.execute(
                "SELECT 1 FROM records r LEFT JOIN nps_response_identity i "
                "ON r.business_key=i.business_key AND r.service_origin=i.owner "
                "AND r.survey_type=i.survey_type WHERE i.business_key IS NULL LIMIT 1"
            ).fetchone()
            if missing is not None or schema_version(db) != SURVEY_SCHEMA_VERSION:
                raise ValueError("La migración no conserva la identidad de las respuestas.")
            _check_integrity(db)
            result: SurveyMigrationResult = {
                "before": before,
                "after": after,
                "assigned": assigned,
                "backup": str(recovery) if recovery else None,
            }
        return result
