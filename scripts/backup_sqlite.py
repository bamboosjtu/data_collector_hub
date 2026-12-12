#!/usr/bin/env python3
"""Manual SQLite backup script using the online backup API."""

import argparse
import os
import sqlite3
import sys
from datetime import datetime
from pathlib import Path
from uuid import uuid4


def main() -> None:
    parser = argparse.ArgumentParser(description="Back up a SQLite database using the online backup API.")
    parser.add_argument("--db", default=os.environ.get("DATAHUB_DB_PATH", "data/datahub_mvp.db"),
                        help="Path to the SQLite database file (default: DATAHUB_DB_PATH env or data/datahub_mvp.db)")
    parser.add_argument("--output-dir", type=Path, default=Path(__file__).resolve().parent.parent / "backups")
    args = parser.parse_args()

    db_path = Path(args.db)
    if not db_path.exists():
        print(f"Error: database file not found: {db_path}", file=sys.stderr)
        sys.exit(1)

    backup_dir = args.output_dir
    backup_dir.mkdir(parents=True, exist_ok=True)

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup_path = backup_dir / f"datahub_{timestamp}_{db_path.stem}_{uuid4().hex[:12]}.sqlite"

    src = dst = None
    try:
        src = sqlite3.connect(str(db_path))
        dst = sqlite3.connect(str(backup_path))
        src.backup(dst)
        result = dst.execute("PRAGMA integrity_check").fetchone()
        if not result or result[0] != "ok":
            raise RuntimeError(f"backup integrity_check failed: {result}")
    except (sqlite3.Error, OSError, RuntimeError) as exc:
        print(f"Error: backup failed: {exc}", file=sys.stderr)
        sys.exit(1)
    finally:
        if dst is not None:
            dst.close()
        if src is not None:
            src.close()

    if not backup_path.exists() or backup_path.stat().st_size == 0:
        print("Error: backup file is missing or empty", file=sys.stderr)
        sys.exit(1)

    print(backup_path)


if __name__ == "__main__":
    main()
