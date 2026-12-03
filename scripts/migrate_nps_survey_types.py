#!/usr/bin/env python3
"""Migrate EDC NPS Lens SQLite v3 to v4; dry-run unless --apply is passed."""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import tempfile
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from nps_lens.repositories.survey_migration import migrate_survey_schema


def inventory(db: sqlite3.Connection) -> list[dict[str, object]]:
    columns = {row[1] for row in db.execute("PRAGMA table_info(records)")}
    kind = "survey_type" if "survey_type" in columns else "'unassigned'"
    return [dict(owner=row[0], survey_type=row[1], records=row[2]) for row in db.execute(
        f"SELECT service_origin,{kind},count(*) FROM records GROUP BY 1,2 ORDER BY 1,2"
    )]


def migrate(db: sqlite3.Connection, assignments: dict[str, str]) -> dict[str, object]:
    if db.execute("PRAGMA user_version").fetchone()[0] not in {3, 4}:
        raise ValueError("Se requiere el esquema SQLite v3 o v4 de EDC NPS Lens. Migra primero las versiones anteriores con la aplicación original.")
    if db.execute("PRAGMA quick_check").fetchone()[0] != "ok":
        raise ValueError("SQLite no supera quick_check; no se ha migrado.")
    db.execute("PRAGMA foreign_keys=ON")
    db.execute("BEGIN IMMEDIATE")
    try:
        before = inventory(db)
        assigned = migrate_survey_schema(db, assignments)
        after = inventory(db)
        if sum(int(row["records"]) for row in before) != sum(int(row["records"]) for row in after):
            raise ValueError("La migración alteró el número de respuestas.")
        missing = db.execute("SELECT count(*) FROM records r LEFT JOIN nps_response_identity i ON r.business_key=i.business_key AND r.service_origin=i.owner AND r.survey_type=i.survey_type WHERE i.business_key IS NULL").fetchone()[0]
        if missing or db.execute("PRAGMA foreign_key_check").fetchone():
            raise ValueError("La migración no conserva la integridad referencial.")
        db.commit()
    except BaseException:
        db.rollback()
        raise
    return {"before": before, "after": after, "assigned": assigned}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", required=True, type=Path, help="Ruta del SQLite activo (NPS_LENS_DATABASE_PATH)")
    parser.add_argument("--apply", action="store_true", help="Aplica después de generar una copia consistente")
    parser.add_argument("--assign", action="append", default=[], metavar="COMPANIA=TIPO", help="Asignación explícita de históricos aún sin tipo")
    args = parser.parse_args()
    try:
        assignments = dict(item.rsplit("=", 1) for item in args.assign)
        path = args.database.expanduser().resolve(strict=True)
        with closing(sqlite3.connect(path.as_uri()+"?mode=ro", uri=True, timeout=30)) as source:
            if args.apply:
                stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
                backup = path.with_name(path.name+".before-survey-"+stamp)
                with closing(sqlite3.connect(backup)) as target:
                    source.backup(target)
                print(f"Copia de seguridad: {backup}", flush=True)
            else:
                with tempfile.TemporaryDirectory() as directory:
                    with closing(sqlite3.connect(Path(directory)/"preview.sqlite3")) as target:
                        source.backup(target)
                        result = migrate(target, assignments)
                print(json.dumps({"mode":"dry-run", **result}, ensure_ascii=False, indent=2))
                return 0
        with closing(sqlite3.connect(path, timeout=30)) as db:
            result = migrate(db, assignments)
        print(json.dumps({"mode":"applied", **result}, ensure_ascii=False, indent=2))
        return 0
    except (OSError, sqlite3.Error, ValueError) as exc:
        print(f"Migración detenida: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
