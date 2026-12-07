#!/usr/bin/env python3
"""Create an API key directly in an initialized DataHub SQLite database.

Use this for the first admin key in production, where the HTTP admin endpoint
requires an existing admin key. The token is printed once and never stored in
plaintext.
"""

from __future__ import annotations

import argparse
import os
import sqlite3
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.datahub.core.registry import SchemaRegistry  # noqa: E402
from src.datahub.storage.sqlite import DataHubStore  # noqa: E402

ALLOWED_SCOPES = ("admin", "ingestion", "query")


def main() -> int:
    parser = argparse.ArgumentParser(description="Create a DataHub API key.")
    parser.add_argument("--db", default=os.environ.get("DATAHUB_DB_PATH", "data/datahub_mvp.db"))
    parser.add_argument("--name", required=True)
    parser.add_argument("--scopes", default="admin", help="comma-separated: admin,ingestion,query")
    parser.add_argument("--token", help="fixed token (tests/automation only; otherwise generated)")
    args = parser.parse_args()

    db_path = Path(args.db)
    if not db_path.exists():
        print(f"Error: database not found: {db_path} (start DataHub once to initialize it)", file=sys.stderr)
        return 1

    scopes = [item.strip() for item in args.scopes.split(",") if item.strip()]
    invalid = sorted(set(scopes) - set(ALLOWED_SCOPES))
    if invalid:
        print(f"Error: unknown scopes: {', '.join(invalid)}", file=sys.stderr)
        return 1

    registry = SchemaRegistry(version=1, tables={}, datasets=set(), raw={})
    store = DataHubStore(db_path, registry)
    try:
        created = store.create_api_key(args.name, scopes, token=args.token)
    except (ValueError, sqlite3.Error) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    print(f"key_id: {created['key_id']}")
    print(f"name:   {created['name']}")
    print(f"scopes: {', '.join(created['scopes'])}")
    print(f"token:  {created['token']}")
    print("Store this token securely; it will not be shown again.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
