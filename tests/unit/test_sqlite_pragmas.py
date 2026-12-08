from __future__ import annotations

from fastapi.testclient import TestClient

from src.datahub.app import create_app
from src.datahub.core.registry import SchemaRegistry
from src.datahub.settings import Settings
from src.datahub.storage.sqlite import DataHubStore


def test_connection_uses_normal_synchronous(tmp_path):
    store = DataHubStore(tmp_path / "pragmas.db", SchemaRegistry(version=1, tables={}, datasets=set(), raw={}))
    store.init_schema()
    with store.connect() as conn:
        assert conn.execute("PRAGMA synchronous").fetchone()[0] == 1
        assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1
        assert conn.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"


def test_app_uses_bounded_ingestion_executor(tmp_path):
    app = create_app(Settings(
        db_path=tmp_path / "executor.db",
        callback_base_url="http://localhost:8000",
        callback_api_key="test-key",
        dev_mode=True,
        ingest_workers=2,
    ))
    assert app.state.ingestion_executor._max_workers == 2
    with TestClient(app):
        pass
