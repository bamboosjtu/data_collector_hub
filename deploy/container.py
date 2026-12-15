"""Linux container operations. Native datahub/run.py remains independent."""

from __future__ import annotations

import argparse
import json
import os
import secrets
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path
from urllib.request import ProxyHandler, build_opener


def check_health() -> None:
    with build_opener(ProxyHandler({})).open("http://127.0.0.1:8000/health/ready", timeout=3) as response:
        result = json.load(response)
    if (result.get("status") != "ok" or result.get("db") != "ok" or result.get("plugins_failed") != 0
            or not result.get("tables") or result.get("fanout_scheduler") != "running"
            or result.get("status_poller") != "running"
            or (result.get("scheduler_enabled") and result.get("collection_scheduler") != "running")):
        raise SystemExit("DataHub is not ready")


@contextmanager
def exclusive(db_path: Path):
    import fcntl

    with db_path.with_suffix(".lock").open("a") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit("Another DataHub is using this volume. Stop it first.") from None
        yield


def initialize(db_path: Path, key_path: Path, plugin_dir: Path) -> None:
    from src.datahub.plugin_runtime.validation import prepare_plugins
    from src.datahub.storage.sqlite import DataHubStore

    _, _, registry = prepare_plugins(plugin_dir, strict=True)
    if not registry.tables:
        raise SystemExit("No business tables found")
    store = DataHubStore(db_path, registry)
    store.init_schema(dev_mode=False)
    if key_path.exists():
        verify_callback(db_path, key_path.read_text(encoding="utf-8").strip())
        print("Already initialized. No keys changed.")
        return

    token = "dh_" + secrets.token_urlsafe(32)
    with closing(store.connect()) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        if conn.execute("SELECT 1 FROM api_keys WHERE name='compose-callback'").fetchone():
            raise SystemExit("Existing callback registration. Restore its key volume before starting.")
        store.create_api_key("compose-callback", ["ingestion"], token=token, conn=conn)
        admin = store.create_api_key("compose-admin", ["admin"], conn=conn)
        operator = store.create_api_key("compose-operator", ["ingestion"], conn=conn)
        with key_path.open("x", encoding="utf-8") as handle:
            handle.write(token)
    print("Save these keys now. They will not be printed again.")
    print("admin=" + admin["token"])
    print("ingestion=" + operator["token"])


def verify_callback(db_path: Path, token: str) -> None:
    from src.datahub.storage.sqlite import DataHubStore

    if not token or not db_path.is_file():
        raise SystemExit("Missing database or callback key. Run init first.")
    with closing(sqlite3.connect(db_path.resolve().as_uri() + "?mode=ro", uri=True)) as conn:
        row = conn.execute(
            "SELECT scopes_json FROM api_keys WHERE active=1 AND key_hash=?", (DataHubStore.hash_token(token),),
        ).fetchone()
        if not row or json.loads(row[0]) != ["ingestion"]:
            raise SystemExit("Expected an active ingestion-only callback key for this database")


def restore(source: Path, db_path: Path, token: str) -> None:
    if not source.is_file() or source.resolve() == db_path.resolve():
        raise SystemExit("Expected a separate SQLite backup file")
    verify_callback(source, token)
    with closing(sqlite3.connect(source.resolve().as_uri() + "?mode=ro", uri=True)) as backup:
        if backup.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
            raise SystemExit("Backup failed integrity_check")
        with closing(sqlite3.connect(db_path)) as target:
            backup.backup(target)
    print("Database restored. Check readiness after startup.")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=("init", "serve", "health", "restore"))
    parser.add_argument("--from-backup", type=Path)
    args = parser.parse_args()
    if args.command == "health":
        check_health()
        return

    from src.datahub.settings import Settings

    os.umask(0o077)
    db_path = Path(os.environ["DATAHUB_DB_PATH"])
    key_path = Path(os.environ["DATAHUB_CALLBACK_API_KEY_FILE"])
    with exclusive(db_path):
        if args.command == "init":
            initialize(db_path, key_path, Path(os.getenv("DATAHUB_PLUGIN_DIR", str(Settings.plugin_dir))))
            return
        if not key_path.is_file():
            raise SystemExit("Missing callback key. Run docker compose run --rm datahub init first.")
        settings = Settings.from_env()
        if settings.dev_mode:
            raise SystemExit("Development keys are disabled in the container")
        if args.command == "restore":
            if not args.from_backup:
                parser.error("restore requires --from-backup")
            restore(args.from_backup, db_path, settings.callback_api_key)
            return

        import uvicorn

        from src.datahub.app import create_app

        verify_callback(db_path, settings.callback_api_key)
        app = create_app(settings)
        uvicorn.run(app, host=os.environ.get("DATAHUB_BIND", "0.0.0.0"), port=8000, workers=1,
                    proxy_headers=False, lifespan="on")


if __name__ == "__main__":
    main()
