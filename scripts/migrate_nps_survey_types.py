#!/usr/bin/env python3
"""Optional manual preview or assignment of unassigned historical surveys.

Normal startup migrates automatically; this command is not required for upgrades.
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import tempfile
from contextlib import closing
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from nps_lens.repositories.survey_migration import migrate_survey_database


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--database", required=True, type=Path, help="SQLite activo (NPS_LENS_DATABASE_PATH)"
    )
    parser.add_argument("--apply", action="store_true", help="Aplica con copia de seguridad")
    parser.add_argument(
        "--assign",
        action="append",
        default=[],
        metavar="COMPANIA=TIPO",
        help="Asignación explícita de históricos aún sin tipo",
    )
    args = parser.parse_args()
    try:
        assignments = dict(item.rsplit("=", 1) for item in args.assign)
        path = args.database.expanduser().resolve(strict=True)
        if args.apply:
            result = migrate_survey_database(path, assignments, allow_current=True)
            mode = "applied"
        else:
            with tempfile.TemporaryDirectory() as directory:
                preview = Path(directory) / "preview.sqlite3"
                with (
                    closing(
                        sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=30)
                    ) as source,
                    closing(sqlite3.connect(preview)) as target,
                ):
                    source.backup(target)
                result = migrate_survey_database(
                    preview, assignments, allow_current=True, backup=False
                )
            mode = "dry-run"
        print(
            json.dumps(
                {"mode": mode, **(result or {"already_current": True})},
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0
    except (OSError, sqlite3.Error, ValueError) as exc:
        print(f"Migración detenida: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
