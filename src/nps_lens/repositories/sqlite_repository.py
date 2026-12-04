from __future__ import annotations

import json
import logging
import sqlite3
from contextlib import closing, nullcontext
from dataclasses import replace
from datetime import date, datetime, time, timezone
from pathlib import Path
from typing import Any, Callable, ContextManager, Optional, cast

import pandas as pd

from nps_lens.core.nps_math import classify_nps_scores
from nps_lens.domain.models import SummarySnapshot, UploadAttempt, UploadContext
from nps_lens.domain.record_identity import business_keys
from nps_lens.domain.survey_scope import (
    canonical_channel,
    deletion_channel,
    survey_type,
    taxonomy_scope_key,
)
from nps_lens.ingest.base import ValidationIssue
from nps_lens.repositories.analysis_revision import ensure_analysis_revisions
from nps_lens.repositories.survey_migration import (
    MIGRATION_TIMEOUT_SECONDS,
    PRE_SURVEY_SCHEMA_VERSION,
    SURVEY_SCHEMA_VERSION,
    migrate_survey_database,
    schema_version,
)

CORE_COLUMNS = {
    "survey_type",
    "source_channel",
    "source_lever",
    "source_sublever",
    "source_preserved",
    "ID",
    "Fecha",
    "NPS",
    "NPS Group",
    "Comment",
    "UsuarioDecisión",
    "Canal",
    "Palanca",
    "Subpalanca",
    "Browser",
    "Operating System",
    "service_origin",
    "service_origin_n1",
    "service_origin_n2",
    "_business_key",
    "_record_fingerprint",
    "_source_row_number",
    "_service_origin_n2_key",
    "_text_norm",
    "_palanca_key",
    "_subpalanca_key",
    "_canal_key",
}
_SQLITE_IN_BATCH_SIZE = 900


def _json_scalar(value: object) -> object:
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if value is pd.NA or value is pd.NaT:
        return None
    raise TypeError(f"Unsupported source value: {type(value).__name__}")


class SqliteNpsRepository:
    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        fresh = not self.db_path.exists()
        version = 0
        if not fresh:
            with closing(
                sqlite3.connect(self.db_path, timeout=MIGRATION_TIMEOUT_SECONDS)
            ) as existing:
                version = schema_version(existing)
                if version > SURVEY_SCHEMA_VERSION:
                    raise ValueError(
                        f"Esquema SQLite v{version} posterior al soportado por esta aplicación."
                    )
                fresh = (
                    version == 0
                    and existing.execute(
                        "SELECT 1 FROM sqlite_master "
                        "WHERE type='table' AND name NOT LIKE 'sqlite_%' LIMIT 1"
                    ).fetchone()
                    is None
                )
                columns = {row[1] for row in existing.execute("PRAGMA table_info(records)")}
                backup = self.db_path.with_suffix(".before-taxonomy.sqlite3")
                if "channel" in columns and not backup.exists():
                    with closing(sqlite3.connect(backup)) as target:
                        existing.backup(target)
        self._init_schema()
        # New repositories and v3 databases can be opened directly. Existing v0-v2
        # databases keep the established source/owner migration order in NpsService.
        if fresh or version >= PRE_SURVEY_SCHEMA_VERSION:
            self.migrate_survey_types(initialize_empty=fresh)

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.db_path)
        connection.row_factory = sqlite3.Row
        connection.create_function("nps_channel", 1, canonical_channel, deterministic=True)
        connection.execute("PRAGMA foreign_keys = ON")
        return connection

    def _init_schema(self) -> None:
        with self._connect() as connection:
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS uploads (
                    upload_id TEXT PRIMARY KEY,
                    filename TEXT NOT NULL,
                    file_hash TEXT NOT NULL,
                    uploaded_at TEXT NOT NULL,
                    parser_version TEXT NOT NULL,
                    service_origin TEXT NOT NULL,
                    service_origin_n1 TEXT NOT NULL,
                    service_origin_n2 TEXT NOT NULL,
                    status TEXT NOT NULL,
                    total_rows INTEGER NOT NULL,
                    normalized_rows INTEGER NOT NULL,
                    inserted_rows INTEGER NOT NULL,
                    updated_rows INTEGER NOT NULL,
                    duplicate_in_file_rows INTEGER NOT NULL,
                    duplicate_historical_rows INTEGER NOT NULL,
                    extra_columns_json TEXT NOT NULL,
                    missing_optional_columns_json TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_uploads_hash ON uploads (file_hash);
                CREATE INDEX IF NOT EXISTS idx_uploads_context ON uploads (
                    service_origin,
                    service_origin_n1,
                    service_origin_n2,
                    uploaded_at DESC
                );

                CREATE TABLE IF NOT EXISTS upload_issues (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    upload_id TEXT NOT NULL REFERENCES uploads(upload_id) ON DELETE CASCADE,
                    level TEXT NOT NULL,
                    code TEXT NOT NULL,
                    message TEXT NOT NULL,
                    column_name TEXT,
                    details_json TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS records (
                    business_key TEXT PRIMARY KEY,
                    external_id TEXT NOT NULL,
                    response_at TEXT NOT NULL,
                    nps_score REAL NOT NULL,
                    nps_group TEXT NOT NULL,
                    comment_text TEXT NOT NULL,
                    decision_user TEXT NOT NULL,
                    source_channel TEXT NOT NULL,
                    source_lever TEXT NOT NULL,
                    source_sublever TEXT NOT NULL,
                    browser TEXT NOT NULL,
                    operating_system TEXT NOT NULL,
                    service_origin TEXT NOT NULL,
                    service_origin_n1 TEXT NOT NULL,
                    service_origin_n2 TEXT NOT NULL,
                    normalized_text TEXT NOT NULL,
                    record_fingerprint TEXT NOT NULL,
                    extra_payload_json TEXT NOT NULL,
                    first_upload_id TEXT NOT NULL,
                    last_upload_id TEXT NOT NULL,
                    first_seen_at TEXT NOT NULL,
                    last_seen_at TEXT NOT NULL,
                    times_seen INTEGER NOT NULL DEFAULT 1
                );

                CREATE INDEX IF NOT EXISTS idx_records_context ON records (
                    service_origin,
                    service_origin_n1,
                    service_origin_n2
                );
                CREATE INDEX IF NOT EXISTS idx_records_response_at ON records (response_at);
                CREATE INDEX IF NOT EXISTS idx_records_context_response_at ON records (
                    service_origin,
                    service_origin_n1,
                    service_origin_n2,
                    response_at
                );

                CREATE TABLE IF NOT EXISTS upload_records (
                    upload_id TEXT NOT NULL REFERENCES uploads(upload_id) ON DELETE CASCADE,
                    business_key TEXT NOT NULL,
                    row_number INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    record_fingerprint TEXT NOT NULL,
                    PRIMARY KEY (upload_id, row_number, business_key)
                );
                """
            )

        with self._connect() as connection:
            columns = {row[1] for row in connection.execute("PRAGMA table_info(records)")}
            if "source_preserved" not in columns:
                connection.execute(
                    "ALTER TABLE records ADD COLUMN source_preserved INTEGER NOT NULL DEFAULT "
                    + ("0" if "channel" in columns else "1")
                )
            for old, new in [
                ("channel", "source_channel"),
                ("lever", "source_lever"),
                ("sublever", "source_sublever"),
            ]:
                if old in columns:
                    connection.execute(f"ALTER TABLE records RENAME COLUMN {old} TO {new}")
            connection.execute(
                "CREATE TABLE IF NOT EXISTS taxonomy_artifacts (signature TEXT PRIMARY KEY, context TEXT NOT NULL, mode TEXT NOT NULL, payload TEXT NOT NULL)"
            )
            connection.execute(
                "CREATE TABLE IF NOT EXISTS taxonomy_state (context TEXT PRIMARY KEY, payload TEXT NOT NULL)"
            )

    def migrate_source_identity(
        self, uploads_dir: Path, column_aliases_path: Optional[Path] = None
    ) -> None:
        """Recover originals from retained uploads, then migrate keys once in a transaction."""
        with self._connect() as connection:
            version = connection.execute("PRAGMA user_version").fetchone()[0]
            if version >= 2:
                return
            old = pd.read_sql_query(
                "SELECT business_key, last_upload_id, external_id AS ID, response_at AS Fecha, "
                'nps_score AS NPS, comment_text AS Comment, decision_user AS "UsuarioDecisión", '
                "service_origin, service_origin_n1, service_origin_n2 "
                "FROM records WHERE source_preserved = 0",
                connection,
            )
            if not old.empty:
                from nps_lens.ingest.nps_thermal import read_nps_thermal_excel

                for upload_id, group in old.groupby("last_upload_id", sort=False):
                    paths = list(uploads_dir.glob(str(upload_id) + "__*"))
                    if not paths:
                        continue
                    from nps_lens.analytics.text_mining import preprocess_text

                    first = group.iloc[0]
                    parsed = read_nps_thermal_excel(
                        str(paths[0]),
                        first["service_origin"],
                        first["service_origin_n1"],
                        first["service_origin_n2"],
                        column_aliases_path=column_aliases_path,
                    ).df
                    if parsed.empty:
                        continue
                    group = group.assign(Fecha=pd.to_datetime(group["Fecha"]))
                    group["_recovery_key"] = business_keys(
                        group.assign(Comment=group["Comment"].map(preprocess_text))
                    )
                    parsed["_recovery_key"] = business_keys(
                        parsed.assign(Comment=parsed["Comment"].map(preprocess_text))
                    )
                    joined = group[["business_key", "_recovery_key"]].merge(
                        parsed.drop_duplicates("_recovery_key", keep="last"), on="_recovery_key"
                    )
                    connection.executemany(
                        "UPDATE records SET source_channel = ?, source_lever = ?, source_sublever = ?, comment_text = ?, source_preserved = 1 WHERE business_key = ?",
                        list(
                            joined[
                                [
                                    "source_channel",
                                    "source_lever",
                                    "source_sublever",
                                    "Comment",
                                    "business_key",
                                ]
                            ].itertuples(index=False, name=None)
                        ),
                    )
            frame = pd.read_sql_query(
                'SELECT business_key, external_id AS ID, response_at AS Fecha, nps_score AS NPS, comment_text AS Comment, decision_user AS "UsuarioDecisión", '
                "service_origin, service_origin_n1, service_origin_n2 FROM records ORDER BY last_seen_at",
                connection,
            )
            if not frame.empty:
                frame["Fecha"] = pd.to_datetime(frame["Fecha"])
                frame["new_key"] = business_keys(frame)
                connection.execute(
                    "CREATE TEMP TABLE key_migration (old_key TEXT PRIMARY KEY, new_key TEXT)"
                )
                connection.executemany(
                    "INSERT INTO key_migration VALUES (?, ?)",
                    list(frame[["business_key", "new_key"]].itertuples(index=False, name=None)),
                )
                # Keep the latest observation when old taxonomy-dependent identities collapse.
                redundant = frame.loc[frame.duplicated("new_key", keep="last"), "business_key"]
                connection.executemany(
                    "DELETE FROM records WHERE business_key = ?", [(key,) for key in redundant]
                )
                connection.execute("UPDATE records SET business_key = 'migrating:' || business_key")
                connection.execute(
                    "UPDATE records SET business_key = (SELECT new_key FROM key_migration WHERE old_key = substr(records.business_key, 11))"
                )
                connection.execute(
                    "UPDATE OR REPLACE upload_records SET business_key = COALESCE((SELECT new_key FROM key_migration WHERE old_key = upload_records.business_key), business_key)"
                )
            connection.execute("PRAGMA user_version = 2")

    def migrate_owner_support_company_context(self) -> None:
        """Collapse the obsolete BUUG/N1/N2 partition into company-only identity."""
        with self._connect() as connection:
            version = connection.execute("PRAGMA user_version").fetchone()[0]
            if version >= 3:
                return
            frame = pd.read_sql_query(
                'SELECT business_key, external_id AS ID, response_at AS Fecha, nps_score AS NPS, comment_text AS Comment, decision_user AS "UsuarioDecisión", '
                "service_origin, service_origin_n1, service_origin_n2, last_seen_at FROM records ORDER BY last_seen_at",
                connection,
            )
            if not frame.empty:
                frame["Fecha"] = pd.to_datetime(frame["Fecha"])
                frame["service_origin_n1"] = ""
                frame["service_origin_n2"] = ""
                frame["new_key"] = business_keys(frame)
                connection.execute(
                    "CREATE TEMP TABLE owner_context_key_migration (old_key TEXT PRIMARY KEY, new_key TEXT)"
                )
                connection.executemany(
                    "INSERT INTO owner_context_key_migration VALUES (?, ?)",
                    list(frame[["business_key", "new_key"]].itertuples(index=False, name=None)),
                )
                redundant = frame.loc[frame.duplicated("new_key", keep="last"), "business_key"]
                connection.executemany(
                    "DELETE FROM records WHERE business_key = ?", [(key,) for key in redundant]
                )
                connection.execute(
                    "UPDATE records SET business_key = 'owner-migrating:' || business_key"
                )
                connection.execute(
                    "UPDATE records SET business_key = (SELECT new_key FROM owner_context_key_migration WHERE old_key = substr(records.business_key, 17)), service_origin_n1 = '', service_origin_n2 = ''"
                )
                connection.execute(
                    "UPDATE OR REPLACE upload_records SET business_key = COALESCE((SELECT new_key FROM owner_context_key_migration WHERE old_key = upload_records.business_key), business_key)"
                )
            connection.execute("UPDATE uploads SET service_origin_n1 = '', service_origin_n2 = ''")
            connection.execute("DELETE FROM taxonomy_artifacts")
            connection.execute("DELETE FROM taxonomy_state")
            connection.execute("PRAGMA user_version = 3")

    def migrate_survey_types(self, *, initialize_empty: bool = False) -> None:
        result = migrate_survey_database(self.db_path, initialize_empty=initialize_empty)
        with closing(self._connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            ensure_analysis_revisions(db)
        if result is not None:
            logging.getLogger(__name__).info(
                "Survey schema initialized to v%d; recovery backup created: %s",
                SURVEY_SCHEMA_VERSION,
                result["backup"] is not None,
            )

    def analysis_revision(self, context: UploadContext, *namespaces: str) -> tuple[object, ...]:
        """Read exact population revisions in one indexed SQLite query.

        The conservative fallback is used only if a pre-v6 or manually restored
        database lacks the rebuildable metadata. Include inode identity for file
        replacement; transactional tokens distinguish writes and rollback.
        """
        stat = self.db_path.stat()
        identity = (stat.st_dev, stat.st_ino)
        scope = taxonomy_scope_key(context.service_origin, context.survey_type)
        with closing(self._connect()) as db:
            try:
                tokens = dict(
                    db.execute(
                        "SELECT namespace, token FROM analysis_revisions "
                        "WHERE scope=? AND namespace IN ('records','taxonomy','helix') "
                        "UNION ALL SELECT namespace, token FROM analysis_revisions "
                        "WHERE namespace='epoch' AND scope=''",
                        (scope,),
                    )
                )
            except sqlite3.OperationalError as exc:
                if "no such table: analysis_revisions" not in str(exc):
                    raise
                tokens = {}
        if "epoch" in tokens:
            return (identity, tokens["epoch"], *(tokens.get(name, b"") for name in namespaces))
        revisions = []
        for path in (self.db_path, Path(f"{self.db_path}-wal")):
            try:
                item = path.stat()
                revisions.append((item.st_mtime_ns, item.st_size))
            except FileNotFoundError:
                revisions.append((0, 0))
        return (identity, *revisions)

    def unassigned_records(self, owner: str) -> int:
        with self._connect() as db:
            return int(
                db.execute(
                    "SELECT count(*) FROM records WHERE service_origin=? AND survey_type='unassigned'",
                    (owner,),
                ).fetchone()[0]
            )

    def find_completed_upload(
        self, file_hash: str, context: UploadContext, sheet_name: str = ""
    ) -> Optional[dict[str, Any]]:
        with self._connect() as connection:
            row = connection.execute(
                """
                SELECT *
                FROM uploads
                WHERE file_hash = ?
                  AND service_origin = ?
                  AND service_origin_n1 = ?
                  AND service_origin_n2 = ?
                  AND survey_type = ?
                  AND sheet_name = ?
                  AND status = 'completed'
                ORDER BY uploaded_at DESC
                LIMIT 1
                """,
                (
                    file_hash,
                    context.service_origin,
                    context.service_origin_n1,
                    context.service_origin_n2,
                    context.survey_type,
                    sheet_name,
                ),
            ).fetchone()
        return self._serialize_upload_row(row) if row is not None else None

    def get_upload(self, upload_id: str) -> Optional[dict[str, Any]]:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT * FROM uploads WHERE upload_id = ?", (upload_id,)
            ).fetchone()
        return self._serialize_upload_row(row) if row is not None else None

    def persist_upload_attempt(
        self, attempt: UploadAttempt, *, _connection: Optional[sqlite3.Connection] = None
    ) -> None:
        connection_context = cast(
            ContextManager[sqlite3.Connection],
            self._connect() if _connection is None else nullcontext(_connection),
        )
        with connection_context as connection:
            connection.execute(
                """
                INSERT INTO uploads (
                    upload_id,
                    filename,
                    file_hash,
                    uploaded_at,
                    parser_version,
                    service_origin,
                    service_origin_n1,
                    service_origin_n2,
                    status,
                    total_rows,
                    normalized_rows,
                    inserted_rows,
                    updated_rows,
                    duplicate_in_file_rows,
                    duplicate_historical_rows,
                    extra_columns_json,
                    missing_optional_columns_json,
                    survey_type, survey_channel, sheet_name
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(upload_id) DO UPDATE SET
                filename = excluded.filename,
                file_hash = excluded.file_hash,
                uploaded_at = excluded.uploaded_at,
                parser_version = excluded.parser_version,
                service_origin = excluded.service_origin,
                service_origin_n1 = excluded.service_origin_n1,
                service_origin_n2 = excluded.service_origin_n2,
                status = excluded.status,
                total_rows = excluded.total_rows,
                normalized_rows = excluded.normalized_rows,
                inserted_rows = excluded.inserted_rows,
                updated_rows = excluded.updated_rows,
                duplicate_in_file_rows = excluded.duplicate_in_file_rows,
                duplicate_historical_rows = excluded.duplicate_historical_rows,
                extra_columns_json = excluded.extra_columns_json,
                missing_optional_columns_json = excluded.missing_optional_columns_json,
                survey_type = excluded.survey_type,
                survey_channel = excluded.survey_channel,
                sheet_name = excluded.sheet_name
                """,
                (
                    attempt.upload_id,
                    attempt.filename,
                    attempt.file_hash,
                    attempt.uploaded_at,
                    attempt.parser_version,
                    attempt.context.service_origin,
                    attempt.context.service_origin_n1,
                    attempt.context.service_origin_n2,
                    attempt.status,
                    attempt.total_rows,
                    attempt.normalized_rows,
                    attempt.inserted_rows,
                    attempt.updated_rows,
                    attempt.duplicate_in_file_rows,
                    attempt.duplicate_historical_rows,
                    json.dumps(attempt.extra_columns, ensure_ascii=False),
                    json.dumps(attempt.missing_optional_columns, ensure_ascii=False),
                    attempt.context.survey_type,
                    attempt.context.survey_channel,
                    attempt.sheet_name,
                ),
            )
            connection.execute(
                "DELETE FROM upload_issues WHERE upload_id = ?",
                (attempt.upload_id,),
            )
            if attempt.issues:
                connection.executemany(
                    """
                    INSERT INTO upload_issues (
                        upload_id,
                        level,
                        code,
                        message,
                        column_name,
                        details_json
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    [
                        (
                            attempt.upload_id,
                            issue.level,
                            issue.code,
                            issue.message,
                            issue.column,
                            json.dumps(issue.details, ensure_ascii=False),
                        )
                        for issue in attempt.issues
                    ],
                )

    def reconcile_processing_uploads(self) -> int:
        """Recover fully committed legacy ingestions without discarding provenance."""
        with closing(self._connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            rows = db.execute(
                """
                SELECT u.upload_id, u.normalized_rows, count(e.business_key) AS events,
                    sum(CASE WHEN e.status='inserted' THEN 1 ELSE 0 END) AS inserted,
                    sum(CASE WHEN e.status='updated' THEN 1 ELSE 0 END) AS updated,
                    sum(CASE WHEN e.status='duplicate_historical' THEN 1 ELSE 0 END) AS duplicates,
                    sum(CASE WHEN r.business_key IS NOT NULL AND
                        r.service_origin=u.service_origin AND r.survey_type=u.survey_type AND
                        (r.last_upload_id<>u.upload_id OR r.record_fingerprint=e.record_fingerprint)
                        THEN 1 ELSE 0 END) AS valid
                FROM uploads u LEFT JOIN upload_records e ON e.upload_id=u.upload_id
                LEFT JOIN records r ON r.business_key=e.business_key
                WHERE u.status='processing' GROUP BY u.upload_id
                """
            ).fetchall()
            for row in rows:
                events = int(row["events"])
                inserted = int(row["inserted"])
                updated = int(row["updated"])
                duplicates = int(row["duplicates"])
                recovered = (
                    events > 0
                    and events == row["normalized_rows"] == row["valid"]
                    and events == inserted + updated + duplicates
                )
                if recovered:
                    db.execute(
                        """
                        UPDATE uploads SET status='completed', inserted_rows=?,
                          updated_rows=?, duplicate_historical_rows=? WHERE upload_id=?
                        """,
                        (inserted, updated, duplicates, row["upload_id"]),
                    )
                    level, code, message = (
                        "INFO",
                        "interrupted_upload_recovered",
                        "Se recuperó la carga interrumpida: todos sus registros ya estaban confirmados.",
                    )
                else:
                    db.execute(
                        "UPDATE uploads SET status='failed' WHERE upload_id=?", (row["upload_id"],)
                    )
                    level, code, message = (
                        "ERROR",
                        "interrupted_upload",
                        "La carga anterior quedó interrumpida antes de completarse. "
                        "Se marcó como fallida al reabrir la aplicación.",
                    )
                    if events:
                        message = (
                            "La carga interrumpida tiene una trazabilidad incompleta. "
                            "Los datos no se han borrado; requiere revisar esta ingesta."
                        )
                db.execute(
                    """
                    INSERT INTO upload_issues
                      (upload_id,level,code,message,column_name,details_json)
                    VALUES (?,?,?,?,NULL,?)
                    """,
                    (row["upload_id"], level, code, message, json.dumps({"events": events})),
                )
        return len(rows)

    def persist_failed_upload(self, attempt: UploadAttempt) -> None:
        """Record an error without overwriting a concurrent successful replacement."""
        with closing(self._connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT status FROM uploads WHERE upload_id=?", (attempt.upload_id,)
            ).fetchone()
            if row is not None and row["status"] in {"completed", "replaced"}:
                raise ValueError("La carga ha cambiado; actualiza el histórico antes de continuar.")
            self.persist_upload_attempt(attempt, _connection=db)

    def upsert_records(
        self,
        *,
        upload_id: str,
        uploaded_at: str,
        frame: pd.DataFrame,
        _connection: Optional[sqlite3.Connection] = None,
        _track_upload_events: bool = True,
    ) -> tuple[int, int, int]:
        rows = [
            {str(key): value for key, value in row.items()}
            for row in frame.to_dict(orient="records")
        ]
        if not rows:
            return 0, 0, 0

        inserted = 0
        updated = 0
        duplicate_historical = 0

        connection_context = cast(
            ContextManager[sqlite3.Connection],
            self._connect() if _connection is None else nullcontext(_connection),
        )
        with connection_context as connection:
            # Keep migrated opaque IDs stable, including after upload replay. Reserve a
            # different physical key when the same survey ID exists in another type.
            if not connection.in_transaction:
                connection.execute("BEGIN IMMEDIATE")
            grouped: dict[tuple[str, str], list[dict[str, Any]]] = {}
            for row in rows:
                kind = str(row.get("survey_type", "canal"))
                if kind != "unassigned":
                    survey_type(kind)
                grouped.setdefault((str(row.get("service_origin", "")), kind), []).append(row)
            for (owner, kind), group in grouped.items():
                for start in range(0, len(group), 400):
                    batch = group[start : start + 400]
                    bases = [str(row["_business_key"]) for row in batch]
                    marks = ",".join("?" for _ in bases)
                    known = dict(
                        connection.execute(
                            f"SELECT base_key,business_key FROM nps_response_identity WHERE owner=? AND survey_type=? AND base_key IN ({marks})",
                            (owner, kind, *bases),
                        )
                    )
                    missing = list(dict.fromkeys(base for base in bases if base not in known))
                    if missing:
                        occupied = {
                            row[0]
                            for row in connection.execute(
                                f"SELECT business_key FROM nps_response_identity WHERE business_key IN ({marks})",
                                bases,
                            )
                        }
                        for base in missing:
                            key = (
                                base
                                if kind == "canal" and base not in occupied
                                else f"{base}:nps:{kind}"
                            )
                            known[base] = key
                        connection.executemany(
                            "INSERT INTO nps_response_identity VALUES (?,?,?,?)",
                            [(owner, kind, base, known[base]) for base in missing],
                        )
                    for row in batch:
                        row["_business_key"] = known[str(row["_business_key"])]
            business_keys = [str(row["_business_key"]) for row in rows]
            existing: dict[str, dict[str, Any]] = {}
            for start in range(0, len(business_keys), _SQLITE_IN_BATCH_SIZE):
                chunk = business_keys[start : start + _SQLITE_IN_BATCH_SIZE]
                placeholders = ",".join("?" for _ in chunk)
                existing_rows = connection.execute(
                    f"""
                    SELECT business_key, record_fingerprint, times_seen, source_channel
                    FROM records
                    WHERE business_key IN ({placeholders})
                    """,
                    chunk,
                ).fetchall()
                existing.update(
                    {
                        str(row["business_key"]): {
                            "record_fingerprint": str(row["record_fingerprint"]),
                            "times_seen": int(row["times_seen"]),
                            "source_channel": canonical_channel(str(row["source_channel"])),
                        }
                        for row in existing_rows
                    }
                )

            inserts: list[tuple[Any, ...]] = []
            duplicates: list[tuple[Any, ...]] = []
            updates: list[tuple[Any, ...]] = []
            upload_events: list[tuple[str, str, int, str, str]] = []
            for row in rows:
                business_key = str(row["_business_key"])
                record_fingerprint = str(row["_record_fingerprint"])
                row_number = int(row["_source_row_number"])
                extra_payload = {key: row.get(key, "") for key in row if key not in CORE_COLUMNS}
                payload = (
                    business_key,
                    str(row.get("ID", "")),
                    pd.Timestamp(row["Fecha"]).isoformat(),
                    float(row["NPS"]),
                    str(row.get("NPS Group", "")),
                    str(row.get("Comment", "")),
                    str(row.get("UsuarioDecisión", "")),
                    str(row.get("source_channel", row.get("Canal", ""))),
                    str(row.get("source_lever", row.get("Palanca", ""))),
                    str(row.get("source_sublever", row.get("Subpalanca", ""))),
                    str(row.get("Browser", "")),
                    str(row.get("Operating System", "")),
                    str(row.get("service_origin", "")),
                    str(row.get("service_origin_n1", "")),
                    str(row.get("service_origin_n2", "")),
                    str(row.get("_text_norm", "")),
                    record_fingerprint,
                    json.dumps(extra_payload, ensure_ascii=False, default=_json_scalar),
                    upload_id,
                    upload_id,
                    uploaded_at,
                    uploaded_at,
                    1,
                    str(row.get("survey_type", "canal")),
                )

                new_channel = canonical_channel(payload[7])
                if business_key in existing:
                    previous_channel = existing[business_key]["source_channel"]
                    if previous_channel and new_channel and previous_channel != new_channel:
                        raise ValueError(
                            "La misma identidad de respuesta aparece en dos canales distintos."
                        )
                if business_key not in existing:
                    inserts.append(payload)
                    existing[business_key] = {
                        "record_fingerprint": record_fingerprint,
                        "times_seen": 1,
                        "source_channel": new_channel,
                    }
                    inserted += 1
                    upload_events.append(
                        (upload_id, business_key, row_number, "inserted", record_fingerprint)
                    )
                    continue

                if existing[business_key]["record_fingerprint"] == record_fingerprint:
                    duplicates.append((upload_id, uploaded_at, business_key))
                    existing[business_key]["times_seen"] = (
                        int(existing[business_key]["times_seen"]) + 1
                    )
                    duplicate_historical += 1
                    upload_events.append(
                        (
                            upload_id,
                            business_key,
                            row_number,
                            "duplicate_historical",
                            record_fingerprint,
                        )
                    )
                    continue

                updates.append(
                    (
                        payload[1],
                        payload[2],
                        payload[3],
                        payload[4],
                        payload[5],
                        payload[6],
                        payload[7],
                        payload[8],
                        payload[9],
                        payload[10],
                        payload[11],
                        payload[12],
                        payload[13],
                        payload[14],
                        payload[15],
                        payload[16],
                        payload[17],
                        upload_id,
                        uploaded_at,
                        business_key,
                    )
                )
                existing[business_key]["record_fingerprint"] = record_fingerprint
                existing[business_key]["source_channel"] = new_channel
                existing[business_key]["times_seen"] = int(existing[business_key]["times_seen"]) + 1
                updated += 1
                upload_events.append(
                    (upload_id, business_key, row_number, "updated", record_fingerprint)
                )

            connection.executemany(
                """
                        INSERT INTO records (
                            business_key,
                            external_id,
                            response_at,
                            nps_score,
                            nps_group,
                            comment_text,
                            decision_user,
                            source_channel,
                            source_lever,
                            source_sublever,
                            browser,
                            operating_system,
                            service_origin,
                            service_origin_n1,
                            service_origin_n2,
                            normalized_text,
                            record_fingerprint,
                            extra_payload_json,
                            first_upload_id,
                            last_upload_id,
                            first_seen_at,
                            last_seen_at,
                            times_seen, survey_type, source_preserved
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)
                        """,
                inserts,
            )
            connection.executemany(
                """
                        UPDATE records
                        SET last_upload_id = ?,
                            last_seen_at = ?,
                            times_seen = times_seen + 1
                        WHERE business_key = ?
                        """,
                duplicates,
            )
            connection.executemany(
                """
                    UPDATE records
                    SET source_preserved = 1, external_id = ?,
                        response_at = ?,
                        nps_score = ?,
                        nps_group = ?,
                        comment_text = ?,
                        decision_user = ?,
                        source_channel = ?,
                        source_lever = ?,
                        source_sublever = ?,
                        browser = ?,
                        operating_system = ?,
                        service_origin = ?,
                        service_origin_n1 = ?,
                        service_origin_n2 = ?,
                        normalized_text = ?,
                        record_fingerprint = ?,
                        extra_payload_json = ?,
                        last_upload_id = ?,
                        last_seen_at = ?,
                        times_seen = times_seen + 1
                    WHERE business_key = ?
                    """,
                updates,
            )

            if _track_upload_events:
                connection.executemany(
                    """
                    INSERT OR REPLACE INTO upload_records (
                        upload_id,
                        business_key,
                        row_number,
                        status,
                        record_fingerprint
                    ) VALUES (?, ?, ?, ?, ?)
                    """,
                    upload_events,
                )

        return inserted, updated, duplicate_historical

    def complete_upload(
        self,
        attempt: UploadAttempt,
        frame: pd.DataFrame,
        *,
        replaced_upload_id: str | None = None,
        load_history: Callable[[dict[str, Any]], pd.DataFrame],
    ) -> UploadAttempt:
        """Commit the file audit, records, provenance and replacement together.

        The parser runs outside the SQLite writer lock. Recheck duplicate and
        replacement identities after acquiring it, so concurrent requests cannot
        publish two active copies or replace a different upload.
        """
        context = attempt.context
        with closing(self._connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            existing = db.execute(
                """
                SELECT upload_id, COALESCE(NULLIF(survey_channel, ''), legacy_channel) AS channel
                FROM uploads
                WHERE file_hash=? AND service_origin=? AND service_origin_n1=?
                  AND service_origin_n2=? AND survey_type=? AND sheet_name=? AND status='completed'
                ORDER BY uploaded_at DESC, rowid DESC LIMIT 1
                """,
                (
                    attempt.file_hash,
                    context.service_origin,
                    context.service_origin_n1,
                    context.service_origin_n2,
                    context.survey_type,
                    attempt.sheet_name,
                ),
            ).fetchone()
            if (
                existing is not None
                and context.survey_type == "canal"
                and existing["channel"]
                and context.survey_channel
                and existing["channel"] != context.survey_channel
            ):
                raise ValueError("El fichero ya está registrado en otro canal.")
            if replaced_upload_id is not None:
                duplicate = db.execute(
                    "SELECT status FROM uploads WHERE upload_id=?", (attempt.upload_id,)
                ).fetchone()
                if (
                    existing is None
                    or existing["upload_id"] != replaced_upload_id
                    or duplicate is None
                    or duplicate["status"] != "duplicate_upload"
                ):
                    raise ValueError(
                        "La carga ha cambiado; actualiza el histórico antes de reemplazar."
                    )
            elif existing is not None:
                duplicate_attempt = replace(
                    attempt,
                    status="duplicate_upload",
                    total_rows=0,
                    normalized_rows=0,
                    duplicate_in_file_rows=0,
                    extra_columns=[],
                    missing_optional_columns=[],
                    issues=[
                        ValidationIssue(
                            level="WARN",
                            code="duplicate_upload",
                            message="El fichero ya se ha cargado para este contexto.",
                            details={
                                "file_hash": attempt.file_hash,
                                "existing_upload_id": existing["upload_id"],
                                "replace_available": True,
                            },
                        )
                    ],
                )
                self.persist_upload_attempt(duplicate_attempt, _connection=db)
                return duplicate_attempt

            # History replay must follow publication order, not the order in
            # which concurrent Excel parsers happened to start.
            attempt = replace(
                attempt, uploaded_at=datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
            )
            self.persist_upload_attempt(attempt, _connection=db)
            inserted, updated, duplicates = self.upsert_records(
                upload_id=attempt.upload_id,
                uploaded_at=attempt.uploaded_at,
                frame=frame,
                _connection=db,
            )
            issues = list(attempt.issues)
            if updated:
                issues.append(
                    ValidationIssue(
                        level="WARN",
                        code="historical_records_updated",
                        message=(
                            f"Se actualizaron {updated} registros históricos porque "
                            "la misma clave de negocio reapareció con payload distinto."
                        ),
                        details={"rows": updated},
                    )
                )
            if replaced_upload_id is not None:
                # Include the new completed observation when resolving the old
                # upload's lineage, while preserving the original audit history.
                db.execute(
                    "UPDATE uploads SET status='completed' WHERE upload_id=?",
                    (attempt.upload_id,),
                )
                db.execute("CREATE TEMP TABLE nps_delete_uploads(upload_id TEXT PRIMARY KEY)")
                db.execute("INSERT INTO nps_delete_uploads VALUES (?)", (replaced_upload_id,))
                reconciled = self._reconcile_retained_uploads(
                    db, (context.service_origin, context.survey_type), load_history
                )
                db.execute(
                    "UPDATE uploads SET status='replaced' WHERE upload_id=?", (replaced_upload_id,)
                )
                issues.append(
                    ValidationIssue(
                        level="INFO",
                        code="previous_upload_replaced",
                        message="La carga anterior se sustituyó con las reglas actuales.",
                        details={
                            "replaced_upload_id": replaced_upload_id,
                            "removed_rows": reconciled["removed_records"],
                            "restored_rows": reconciled["restored_records"],
                        },
                    )
                )
            completed = replace(
                attempt,
                status="completed",
                inserted_rows=inserted,
                updated_rows=updated,
                duplicate_historical_rows=duplicates,
                issues=issues,
            )
            self.persist_upload_attempt(completed, _connection=db)
            return completed

    def list_uploads(
        self,
        limit: int = 50,
        context: Optional[UploadContext] = None,
    ) -> list[dict[str, Any]]:
        query = """
            SELECT *
            FROM uploads
        """
        params: list[Any] = []
        if context is not None:
            query += """
                WHERE service_origin = ? AND survey_type = ?
            """
            params.extend((context.service_origin, context.survey_type))
        query += """
            ORDER BY uploaded_at DESC
            LIMIT ?
        """
        params.append(limit)

        with self._connect() as connection:
            rows = connection.execute(query, params).fetchall()
        return [self._serialize_upload_row(row) for row in rows]

    @staticmethod
    def _deletion_scope(
        owner: str, kind: str, channel: str, upload_id: str | None = None
    ) -> tuple[str, list[str]]:
        kind = survey_type(kind)
        channel = deletion_channel(kind, channel)
        if not owner.strip():
            raise ValueError("Selecciona una geografía antes de borrar.")
        where = "service_origin=? AND survey_type=?"
        params = [owner, kind]
        if channel != "Todos":
            where += " AND COALESCE(NULLIF(survey_channel,''),legacy_channel)=?"
            params.append(channel)
        if upload_id is not None:
            where += " AND upload_id=?"
            params.append(upload_id)
        return where, params

    def deletion_inventory(
        self, owner: str, kind: str, channel: str, *, offset: int = 0, limit: int = 50
    ) -> dict[str, Any]:
        where, params = self._deletion_scope(owner, kind, channel)
        with closing(self._connect()) as db, db:
            db.execute("BEGIN")
            total = int(
                db.execute(f"SELECT count(*) FROM uploads WHERE {where}", params).fetchone()[0]
            )
            total_records = (
                int(
                    db.execute(
                        "SELECT count(*) FROM records WHERE service_origin=? AND survey_type=?",
                        (owner, kind),
                    ).fetchone()[0]
                )
                if channel == "Todos"
                else 0
            )
            rows = db.execute(
                f"SELECT * FROM uploads WHERE {where} ORDER BY uploaded_at DESC,upload_id DESC LIMIT ? OFFSET ?",
                (*params, limit, offset),
            ).fetchall()
            ambiguous = (
                int(
                    db.execute(
                        "SELECT count(*) FROM uploads WHERE service_origin=? AND survey_type='canal' "
                        "AND COALESCE(NULLIF(survey_channel,''),legacy_channel) NOT IN ('Web','App')",
                        (owner,),
                    ).fetchone()[0]
                )
                if kind == "canal"
                else 0
            )
        return {
            "total_uploads": total,
            "total_records": total_records,
            "offset": offset,
            "limit": limit,
            "unscoped_uploads": ambiguous,
            "uploads": [self._serialize_upload_row(row, include_issues=False) for row in rows],
        }

    def delete_scoped_uploads(
        self,
        owner: str,
        kind: str,
        channel: str,
        *,
        upload_id: str | None,
        load_history: Callable[[dict[str, Any]], pd.DataFrame],
        expected_uploads: int | None = None,
    ) -> tuple[dict[str, int], list[str]]:
        """Delete whole selected uploads; recover only affected response versions.

        The plan, overlap checks and writes share a single writer transaction.
        An unrelated missing workbook never blocks deletion. Existing events and
        opaque response identities of retained uploads are not rewritten.
        """
        kind = survey_type(kind)
        channel = deletion_channel(kind, channel)
        where, params = self._deletion_scope(owner, kind, channel, upload_id)
        scope = (owner, kind)
        with closing(self._connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if db.execute(
                "SELECT 1 FROM uploads WHERE service_origin=? AND survey_type=? AND status='processing' LIMIT 1",
                scope,
            ).fetchone():
                raise ValueError("Hay una ingesta en curso. Finalízala antes de borrar datos.")
            db.execute("CREATE TEMP TABLE nps_delete_uploads(upload_id TEXT PRIMARY KEY)")
            db.execute(
                f"INSERT INTO nps_delete_uploads SELECT upload_id FROM uploads WHERE {where}",
                params,
            )
            ids = [str(row[0]) for row in db.execute("SELECT upload_id FROM nps_delete_uploads")]
            if expected_uploads is not None and len(ids) != expected_uploads:
                raise ValueError(
                    "El número de cargas ha cambiado. Actualiza el histórico antes de confirmar el borrado."
                )
            if upload_id is not None and not ids:
                raise ValueError(
                    "La ingesta no pertenece a la geografía, tipo y canal seleccionados."
                )
            unscoped = (
                int(
                    db.execute(
                        "SELECT count(*) FROM uploads WHERE service_origin=? AND survey_type='canal' "
                        "AND COALESCE(NULLIF(survey_channel,''),legacy_channel) NOT IN ('Web','App')",
                        (owner,),
                    ).fetchone()[0]
                )
                if kind == "canal" and channel != "Todos"
                else 0
            )
            result = {
                "removed_uploads": len(ids),
                "removed_records": 0,
                "restored_records": 0,
                "retained_records": 0,
                "unscoped_uploads": unscoped,
            }
            # The complete type can be erased without replay, including legacy
            # records whose original workbook or audit reference is unavailable.
            if upload_id is None and channel == "Todos":
                result["removed_records"] = db.execute(
                    "DELETE FROM records WHERE service_origin=? AND survey_type=?", scope
                ).rowcount
                db.execute(
                    "DELETE FROM uploads WHERE upload_id IN (SELECT upload_id FROM nps_delete_uploads)"
                )
                return result, ids
            if not ids:
                return result, ids

            result.update(self._reconcile_retained_uploads(db, scope, load_history))
            db.execute(
                "DELETE FROM uploads WHERE upload_id IN (SELECT upload_id FROM nps_delete_uploads)"
            )
        return result, ids

    def _reconcile_retained_uploads(
        self,
        db: sqlite3.Connection,
        scope: tuple[str, str],
        load_history: Callable[[dict[str, Any]], pd.DataFrame],
    ) -> dict[str, int]:
        """Rebuild only affected live versions; the caller owns the transaction."""
        result: dict[str, int] = {}
        db.execute("CREATE TEMP TABLE nps_delete_keys(business_key TEXT PRIMARY KEY)")
        db.execute(
            """
            INSERT OR IGNORE INTO nps_delete_keys
            SELECT r.business_key FROM records r JOIN upload_records e USING(business_key)
            JOIN nps_delete_uploads d ON d.upload_id=e.upload_id
            WHERE r.service_origin=? AND r.survey_type=?
        """,
            scope,
        )
        db.execute(
            """
            INSERT OR IGNORE INTO nps_delete_keys SELECT business_key FROM records
            WHERE service_origin=? AND survey_type=? AND
              (first_upload_id IN (SELECT upload_id FROM nps_delete_uploads)
               OR last_upload_id IN (SELECT upload_id FROM nps_delete_uploads))
        """,
            scope,
        )
        # A corrupt/missing audit must not cause deletion of a surviving
        # observation. Fail before any write to persistent data in that case.
        missing_audit = db.execute(
            """
            SELECT 1 FROM records r JOIN nps_delete_keys k USING(business_key)
            JOIN uploads u ON u.upload_id=r.first_upload_id OR u.upload_id=r.last_upload_id
            WHERE u.status='completed' AND u.upload_id NOT IN (SELECT upload_id FROM nps_delete_uploads)
              AND NOT EXISTS (SELECT 1 FROM upload_records e WHERE e.upload_id=u.upload_id AND e.business_key=r.business_key)
            LIMIT 1
        """
        ).fetchone()
        if missing_audit is not None:
            raise ValueError(
                "Falta trazabilidad de una carga conservada. No se ha borrado ningún dato."
            )

        db.execute(
            """
            CREATE TEMP TABLE nps_retained_versions AS
            WITH events AS (
                SELECT e.business_key,e.record_fingerprint,e.row_number,u.upload_id,u.uploaded_at,
                    row_number() OVER (PARTITION BY e.business_key ORDER BY u.uploaded_at DESC,u.rowid DESC,e.row_number DESC) AS position,
                    first_value(u.upload_id) OVER (PARTITION BY e.business_key ORDER BY u.uploaded_at,u.rowid,e.row_number) AS first_id,
                    min(u.uploaded_at) OVER (PARTITION BY e.business_key) AS first_at,
                    count(*) OVER (PARTITION BY e.business_key) AS occurrences
                FROM nps_delete_keys k JOIN upload_records e USING(business_key)
                JOIN uploads u ON u.upload_id=e.upload_id
                WHERE u.service_origin=? AND u.survey_type=? AND u.status='completed'
                  AND u.upload_id NOT IN (SELECT upload_id FROM nps_delete_uploads)
            ) SELECT business_key,record_fingerprint,row_number,upload_id,uploaded_at,first_id,first_at,occurrences
              FROM events WHERE position=1
        """,
            scope,
        )
        db.execute("CREATE UNIQUE INDEX nps_retained_key ON nps_retained_versions(business_key)")
        restore = db.execute(
            """
            SELECT v.* FROM nps_retained_versions v JOIN records r USING(business_key)
            WHERE r.record_fingerprint<>v.record_fingerprint
            ORDER BY v.upload_id,v.row_number
        """
        ).fetchall()
        by_upload: dict[str, list[sqlite3.Row]] = {}
        for version in restore:
            by_upload.setdefault(str(version["upload_id"]), []).append(version)
        for retained_id, versions in by_upload.items():
            upload = db.execute(
                "SELECT * FROM uploads WHERE upload_id=?", (retained_id,)
            ).fetchone()
            if upload is None:
                raise ValueError("Falta una carga conservada. No se ha borrado ningún dato.")
            parsed = load_history(dict(upload))
            # Verify both the persisted event fingerprint and the original
            # response identity. Never reconstruct by a mutable display ID.
            expected = pd.DataFrame([dict(version) for version in versions])
            source_rows = parsed.loc[
                parsed["_source_row_number"].isin(expected["row_number"])
            ].copy()
            if len(source_rows) != len(expected):
                raise ValueError(
                    "No se pueden recuperar todas las versiones históricas; no se ha borrado ningún dato."
                )
            expected_by_row = expected.set_index("row_number")
            identities = dict(
                db.execute(
                    "SELECT base_key,business_key FROM nps_response_identity WHERE owner=? AND survey_type=? "
                    "AND business_key IN (SELECT business_key FROM nps_retained_versions WHERE upload_id=?)",
                    (*scope, retained_id),
                )
            )
            keys = source_rows["_business_key"].map(identities)
            expected_keys = source_rows["_source_row_number"].map(expected_by_row["business_key"])
            fingerprints = source_rows["_source_row_number"].map(
                expected_by_row["record_fingerprint"]
            )
            if (
                keys.isna().any()
                or not keys.eq(expected_keys).all()
                or not source_rows["_record_fingerprint"].eq(fingerprints).all()
            ):
                raise ValueError(
                    "La identidad o huella de una versión histórica no coincide. No se ha borrado ningún dato."
                )
            self.upsert_records(
                upload_id=retained_id,
                uploaded_at=str(upload["uploaded_at"]),
                frame=source_rows,
                _connection=db,
                _track_upload_events=False,
            )
        result["restored_records"] = len(restore)
        result["retained_records"] = int(
            db.execute("SELECT count(*) FROM nps_retained_versions").fetchone()[0]
        )
        result["removed_records"] = db.execute(
            """
            DELETE FROM records WHERE business_key IN (SELECT business_key FROM nps_delete_keys)
              AND business_key NOT IN (SELECT business_key FROM nps_retained_versions)
        """
        ).rowcount
        db.execute(
            """
            UPDATE records AS r SET first_upload_id=v.first_id,first_seen_at=v.first_at,
                last_upload_id=v.upload_id,last_seen_at=v.uploaded_at,times_seen=v.occurrences
            FROM nps_retained_versions v WHERE r.business_key=v.business_key
        """
        )
        return result

    def get_upload_issues(self, upload_id: str) -> list[dict[str, Any]]:
        with self._connect() as connection:
            rows = connection.execute(
                """
                SELECT level, code, message, column_name, details_json
                FROM upload_issues
                WHERE upload_id = ?
                ORDER BY id ASC
                """,
                (upload_id,),
            ).fetchall()
        return [
            {
                "level": str(row["level"]),
                "code": str(row["code"]),
                "message": str(row["message"]),
                "column": row["column_name"],
                "details": json.loads(str(row["details_json"]) or "{}"),
            }
            for row in rows
        ]

    def load_records_df(self, context: Optional[UploadContext] = None) -> pd.DataFrame:
        query = """
            SELECT
                external_id AS ID,
                response_at AS Fecha,
                nps_score AS NPS,
                nps_group AS "NPS Group",
                comment_text AS Comment,
                decision_user AS "UsuarioDecisión",
                source_channel AS Canal,
                source_lever AS Palanca,
                source_sublever AS Subpalanca,
                source_channel, source_lever, source_sublever, source_preserved,
                browser AS Browser,
                operating_system AS "Operating System",
                service_origin,
                service_origin_n1,
                service_origin_n2,
                survey_type,
                normalized_text AS _text_norm,
                business_key AS _business_key,
                record_fingerprint AS _record_fingerprint
            FROM records
        """
        params: list[Any] = []
        if context is not None:
            query += """
                WHERE service_origin = ? AND survey_type = ?
            """
            params.extend((context.service_origin, context.survey_type))
        if context is not None and context.taxonomy_channel.casefold() != "todos":
            query += " AND lower(nps_channel(source_channel)) = lower(nps_channel(?))"
            params.append(context.taxonomy_channel)
        query += " ORDER BY response_at ASC"

        with self._connect() as connection:
            frame = pd.read_sql_query(query, connection, params=params)
        if frame.empty:
            return frame
        frame["Fecha"] = pd.to_datetime(frame["Fecha"], errors="coerce")
        frame["NPS Group"] = classify_nps_scores(frame["NPS"])
        # Business dimensions repeat heavily across the corpus. Categoricals preserve
        # their exact labels while avoiding one Python string object per row.
        for column in (
            "NPS Group",
            "UsuarioDecisión",
            "Canal",
            "Palanca",
            "Subpalanca",
            "Browser",
            "Operating System",
            "service_origin",
            "service_origin_n1",
            "service_origin_n2",
        ):
            if column not in frame.columns:
                continue
            unique_values = int(frame[column].nunique(dropna=False))
            if unique_values <= max(64, len(frame) // 10):
                frame[column] = frame[column].astype("category")
        return frame

    def records_profile(self, context: UploadContext) -> dict[str, object]:
        """Return navigation metadata without materializing the customer corpus."""
        with self._connect() as connection:
            channel_clause = (
                ""
                if context.taxonomy_channel.casefold() == "todos"
                else " AND lower(nps_channel(source_channel))=lower(nps_channel(?))"
            )
            params = (
                (context.service_origin, context.survey_type)
                if not channel_clause
                else (context.service_origin, context.survey_type, context.taxonomy_channel)
            )
            rows = connection.execute(
                f"""
                SELECT
                    substr(response_at, 1, 4) AS year,
                    substr(response_at, 6, 2) AS month,
                    source_channel AS channel,
                    COUNT(*) AS row_count
                FROM records
                WHERE service_origin = ? AND survey_type = ?{channel_clause}
                GROUP BY year, month, channel
                ORDER BY year, month, channel
                """,
                params,
            ).fetchall()

        periods: set[tuple[str, str]] = set()
        channels: list[str] = []
        seen_channels: set[str] = set()
        total_rows = 0
        for row in rows:
            year, month = str(row["year"] or ""), str(row["month"] or "")
            if len(year) == 4 and len(month) == 2:
                periods.add((year, month))
            channel = canonical_channel(str(row["channel"] or ""))
            if channel and channel not in seen_channels:
                seen_channels.add(channel)
                channels.append(channel)
            total_rows += int(row["row_count"] or 0)
        return {
            "rows": total_rows,
            "columns": 17,
            "periods": sorted(periods),
            "score_channels": channels,
        }

    def channels_by_owner(self, owners: list[str], kind: str = "canal") -> dict[str, list[str]]:
        """Return the source NPS channels observed for each Owner Support Company."""
        result: dict[str, list[str]] = {owner: [] for owner in owners}
        if not owners:
            return result
        placeholders = ",".join("?" for _ in owners)
        with self._connect() as connection:
            rows = connection.execute(
                f"""
                SELECT service_origin, source_channel
                FROM records
                WHERE service_origin IN ({placeholders}) AND survey_type = ? AND trim(source_channel) <> ''
                GROUP BY service_origin, source_channel
                ORDER BY service_origin, source_channel
                """,
                [*owners, kind],
            ).fetchall()
        for row in rows:
            owner = str(row["service_origin"])
            if owner in result:
                channel = canonical_channel(str(row["source_channel"]))
                if channel not in result[owner]:
                    result[owner].append(channel)
        return result

    def build_summary(self, context: Optional[UploadContext] = None) -> SummarySnapshot:
        records = self.load_records_df(context)
        uploads = self.list_uploads(limit=10, context=context)
        with self._connect() as connection:
            query = """
                SELECT
                    COUNT(*) AS total_uploads,
                    COALESCE(SUM(duplicate_in_file_rows + duplicate_historical_rows), 0) AS duplicates
                FROM uploads
            """
            params: list[Any] = []
            if context is not None:
                query += """
                    WHERE service_origin = ? AND survey_type = ?
                """
                params.extend((context.service_origin, context.survey_type))
            duplicates_prevented_row = connection.execute(query, params).fetchone()
        duplicates_prevented = (
            int(duplicates_prevented_row["duplicates"]) if duplicates_prevented_row else 0
        )

        if records.empty:
            return SummarySnapshot(
                total_records=0,
                date_range={"min": None, "max": None},
                classic_nps=None,
                promoter_rate=None,
                detractor_rate=None,
                uploads=(
                    int(duplicates_prevented_row["total_uploads"])
                    if duplicates_prevented_row
                    else 0
                ),
                duplicates_prevented=duplicates_prevented,
                top_drivers={},
                latest_uploads=uploads,
            )

        from nps_lens.analytics.drivers import driver_table
        from nps_lens.analytics.signal_quality import actionable_rows
        from nps_lens.core.metrics import summarize

        dates = pd.to_datetime(records["Fecha"], errors="coerce")
        latest_month_start = dates.max().to_period("M").start_time if dates.notna().any() else None
        # All dated records at or after this boundary belong to the latest available month.
        monthly_records = (
            records.loc[dates.ge(latest_month_start)]
            if latest_month_start is not None
            else records.iloc[:0]
        )
        monthly = summarize(monthly_records)
        promoter_rate = monthly.promoter_rate if monthly.n else None
        detractor_rate = monthly.detractor_rate if monthly.n else None
        classic_nps = monthly.nps_classic_pp if monthly.n else None

        insight_records = actionable_rows(monthly_records)
        top_drivers: dict[str, list[dict[str, Any]]] = {}
        for dimension in ["Palanca", "Subpalanca", "Canal"]:
            top_drivers[dimension] = [
                stat.__dict__
                for stat in driver_table(
                    insight_records, dimension=dimension, base_nps=classic_nps
                )[:5]
            ]

        return SummarySnapshot(
            total_records=int(len(records)),
            date_range={
                "min": (
                    records["Fecha"].min().isoformat() if records["Fecha"].notna().any() else None
                ),
                "max": (
                    records["Fecha"].max().isoformat() if records["Fecha"].notna().any() else None
                ),
            },
            classic_nps=classic_nps,
            promoter_rate=promoter_rate,
            detractor_rate=detractor_rate,
            uploads=(
                int(duplicates_prevented_row["total_uploads"]) if duplicates_prevented_row else 0
            ),
            duplicates_prevented=duplicates_prevented,
            top_drivers=top_drivers,
            latest_uploads=uploads,
        )

    def _serialize_upload_row(
        self, row: sqlite3.Row, *, include_issues: bool = True
    ) -> dict[str, Any]:
        issues = self.get_upload_issues(str(row["upload_id"])) if include_issues else []
        return {
            "upload_id": str(row["upload_id"]),
            "filename": str(row["filename"]),
            "file_hash": str(row["file_hash"]),
            "uploaded_at": str(row["uploaded_at"]),
            "parser_version": str(row["parser_version"]),
            "status": str(row["status"]),
            "service_origin": str(row["service_origin"]),
            "survey_type": str(row["survey_type"]),
            "survey_channel": str(row["survey_channel"]),
            "load_channel": (
                "Todos"
                if row["survey_type"] == "termico"
                else str(row["survey_channel"] or row["legacy_channel"])
            ),
            "channel_inferred": bool(not row["survey_channel"] and row["legacy_channel"]),
            "sheet_name": str(row["sheet_name"]),
            "service_origin_n1": str(row["service_origin_n1"]),
            "service_origin_n2": str(row["service_origin_n2"]),
            "total_rows": int(row["total_rows"]),
            "normalized_rows": int(row["normalized_rows"]),
            "inserted_rows": int(row["inserted_rows"]),
            "updated_rows": int(row["updated_rows"]),
            "duplicate_in_file_rows": int(row["duplicate_in_file_rows"]),
            "duplicate_historical_rows": int(row["duplicate_historical_rows"]),
            "extra_columns": json.loads(str(row["extra_columns_json"])),
            "missing_optional_columns": json.loads(str(row["missing_optional_columns_json"])),
            "issues": issues,
        }
