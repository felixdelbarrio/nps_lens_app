"""Transactional cache generations; these contain no business or customer data."""

from __future__ import annotations

import sqlite3

# Rebuildable metadata, deliberately independent of the survey data schema version.
# Tokens rather than counters prevent ABA when a database backup is restored.
_TABLE = "analysis_revisions"
_TABLES = {
    "records": "records",
    "taxonomy_state": "taxonomy",
    "taxonomy_artifacts": "taxonomy",
    "helix_incident_categories": "helix",
    "helix_incident_links": "helix",
}
_RECORD_COLUMNS = (
    "business_key",
    "external_id",
    "response_at",
    "nps_score",
    "nps_group",
    "comment_text",
    "decision_user",
    "source_channel",
    "source_lever",
    "source_sublever",
    "source_preserved",
    "browser",
    "operating_system",
    "service_origin",
    "service_origin_n1",
    "service_origin_n2",
    "survey_type",
    "normalized_text",
    "record_fingerprint",
    "extra_payload_json",
)


def _scope(table: str, prefix: str) -> str:
    if table == "records":
        return f"{prefix}.service_origin || ':survey:' || {prefix}.survey_type"
    # Archived channel-specific taxonomies remain a valid classification source.
    value = f"{prefix}.context"
    return (
        f"CASE WHEN instr({value}, ':channel:') > 0 "
        f"THEN substr({value}, 1, instr({value}, ':channel:') - 1) ELSE {value} END"
    )


def _mark(namespace: str, scope: str) -> str:
    return (
        f"INSERT INTO {_TABLE}(namespace, scope, token) "
        f"VALUES ('{namespace}', {scope}, randomblob(16)) "
        "ON CONFLICT(namespace, scope) DO UPDATE SET token=excluded.token;"
    )


def ensure_analysis_revisions(db: sqlite3.Connection) -> None:
    """Install pure-SQL triggers in the caller's transaction, including lazy tables.

    All writers (also other application processes) participate. No table scans,
    backfill or changes to survey identities are needed. Reinstalling a missing
    trigger rotates the epoch so existing readers cannot reuse old cache keys.
    """
    names = {row[0] for row in db.execute("SELECT name FROM sqlite_master")}
    db.execute(
        f"CREATE TABLE IF NOT EXISTS {_TABLE} ("
        "namespace TEXT NOT NULL, scope TEXT NOT NULL, token BLOB NOT NULL, "
        "PRIMARY KEY(namespace, scope))"
    )
    changed = _TABLE not in names
    for table, namespace in _TABLES.items():
        if table not in names:
            continue
        for event in ("INSERT", "UPDATE", "DELETE"):
            name = f"analysis_revision_{table}_{event.lower()}"
            if name in names:
                continue
            old, new = _scope(table, "OLD"), _scope(table, "NEW")
            operation = event
            condition = ""
            if event == "UPDATE" and table == "records":
                # Identical historical duplicates only update provenance, not analytics.
                operation += " OF " + ", ".join(_RECORD_COLUMNS)
                condition = " WHEN " + " OR ".join(
                    f"OLD.{column} IS NOT NEW.{column}" for column in _RECORD_COLUMNS
                )
            if event == "INSERT" and table == "taxonomy_artifacts":
                # resolve() stores immutable derived analytical artifacts without a
                # config/catalog. They are outputs, never classification assignments.
                # User/import artifacts have config or taxonomy; UPDATE/DELETE of
                # any artifact still invalidates its population.
                condition = (
                    " WHEN CASE WHEN json_valid(NEW.payload) THEN NOT ("
                    "json_type(NEW.payload, '$.input_signature') IS NOT NULL AND "
                    "json_type(NEW.payload, '$.config') IS NULL AND "
                    "json_type(NEW.payload, '$.taxonomy') IS NULL) ELSE 1 END"
                )
            statements = []
            if event != "DELETE":
                statements.append(_mark(namespace, new))
            if event == "DELETE":
                statements.append(_mark(namespace, old))
            elif event == "UPDATE":
                statements.append(
                    f"INSERT INTO {_TABLE}(namespace, scope, token) "
                    f"SELECT '{namespace}', {old}, randomblob(16) WHERE ({old}) <> ({new}) "
                    "ON CONFLICT(namespace, scope) DO UPDATE SET token=excluded.token;"
                )
            db.execute(
                f"CREATE TRIGGER {name} AFTER {operation} ON {table}{condition} "
                f"BEGIN {' '.join(statements)} END"
            )
            changed = True
    if changed:
        db.execute(_mark("epoch", "''"))
    else:
        db.execute(f"INSERT OR IGNORE INTO {_TABLE} VALUES ('epoch', '', randomblob(16))")
