"""Add survey identity without rewriting existing response IDs or LLM evidence."""
from __future__ import annotations

import json
import sqlite3
from collections.abc import Mapping

from nps_lens.domain.survey_scope import normalized_label, survey_type, taxonomy_scope_key

CONTEXT_TABLES = ("taxonomy_state", "taxonomy_artifacts", "taxonomy_exchange", "helix_exchange", "helix_incident_categories", "helix_incident_links", "helix_classifications")
DEFAULT_LEGACY_TYPES = {"bbva argentina": "canal", "argentina": "canal", "bbva mexico": "termico", "mexico": "termico"}


def migrate_survey_schema(db: sqlite3.Connection, assignments: Mapping[str, str] | None = None) -> dict[str, int]:
    """Called in a write transaction. Unknown legacy owners stay unassigned."""
    mapping = {**DEFAULT_LEGACY_TYPES, **{normalized_label(k): survey_type(v) for k, v in (assignments or {}).items()}}
    tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    for table in ("records", "uploads"):
        columns = {row[1] for row in db.execute(f"PRAGMA table_info({table})")}
        if "survey_type" not in columns:
            db.execute(f"ALTER TABLE {table} ADD COLUMN survey_type TEXT NOT NULL DEFAULT 'unassigned' CHECK(survey_type IN ('canal','termico','unassigned'))")
    db.execute("CREATE INDEX IF NOT EXISTS idx_records_survey ON records(service_origin,survey_type,response_at,source_channel)")
    db.execute("CREATE INDEX IF NOT EXISTS idx_uploads_survey ON uploads(service_origin,survey_type,file_hash,status)")
    db.execute("CREATE TABLE IF NOT EXISTS nps_response_identity (owner TEXT NOT NULL, survey_type TEXT NOT NULL, base_key TEXT NOT NULL, business_key TEXT NOT NULL UNIQUE, PRIMARY KEY(owner,survey_type,base_key))")
    owners = {row[0] for table in ("records", "uploads") for row in db.execute(f"SELECT DISTINCT service_origin FROM {table} WHERE survey_type='unassigned'")}
    for table in CONTEXT_TABLES:
        if table in tables:
            owners.update(row[0] for row in db.execute(f"SELECT DISTINCT context FROM {table} WHERE instr(context, ':survey:')=0"))
    for table in CONTEXT_TABLES:
        if table in tables:
            owners.update(row[0].removesuffix(":survey:unassigned") for row in db.execute(f"SELECT DISTINCT context FROM {table} WHERE context LIKE ?", ("%:survey:unassigned",)))
    counts = {}
    for owner in sorted(owners):
        kind = mapping.get(normalized_label(owner), "unassigned")
        counts[owner] = db.execute("UPDATE records SET survey_type=? WHERE service_origin=? AND survey_type='unassigned'", (kind,owner)).rowcount if kind != "unassigned" else 0
        if kind != "unassigned":
            db.execute("UPDATE uploads SET survey_type=? WHERE service_origin=? AND survey_type='unassigned'", (kind,owner))
            db.execute("UPDATE nps_response_identity SET survey_type=? WHERE owner=? AND survey_type='unassigned'", (kind,owner))
        target = taxonomy_scope_key(owner,kind)
        for table in CONTEXT_TABLES:
            if table not in tables:
                continue
            old = (owner,taxonomy_scope_key(owner,"unassigned")) if kind != "unassigned" else (owner,)
            if target in old:
                old = tuple(x for x in old if x != target)
            for previous in old:
                # Conflicting scope state must be reviewed, not merged by overwriting.
                if db.execute(f"SELECT 1 FROM {table} WHERE context=? LIMIT 1", (previous,)).fetchone():
                    if db.execute(f"SELECT 1 FROM {table} WHERE context=? LIMIT 1", (target,)).fetchone():
                        raise ValueError(f"Conflicto de taxonomía histórica: {owner}. Revisa la migración antes de continuar.")
                    if table in {"taxonomy_exchange", "taxonomy_state"}:
                        # Preserve the old corpus namespace of pending jobs; restore checks use provenance.
                        rows = db.execute(f"SELECT rowid,payload FROM {table} WHERE context=?", (previous,)).fetchall()
                        for rowid, payload in rows:
                            data=json.loads(payload)
                            if table=="taxonomy_exchange":
                                data.setdefault("legacy_corpus_context", owner)
                            elif isinstance(data.get("restored"),dict):
                                # A restored historical snapshot may not carry the new dimension.
                                data["legacy_survey_type"] = kind
                            db.execute(f"UPDATE {table} SET payload=? WHERE rowid=?",(json.dumps(data,ensure_ascii=False),rowid))
                    db.execute(f"UPDATE {table} SET context=? WHERE context=?", (target,previous))
    db.execute("INSERT OR IGNORE INTO nps_response_identity(owner,survey_type,base_key,business_key) SELECT service_origin,survey_type,business_key,business_key FROM records WHERE NOT EXISTS (SELECT 1 FROM nps_response_identity i WHERE i.business_key=records.business_key)")
    if db.execute("PRAGMA user_version").fetchone()[0] == 3:
        db.execute("PRAGMA user_version = 4")
    return counts
