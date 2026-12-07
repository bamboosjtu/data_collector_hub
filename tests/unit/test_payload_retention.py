from __future__ import annotations

from datetime import timedelta
from pathlib import Path

from fastapi import FastAPI
from fastapi.testclient import TestClient

from src.datahub.api.admin import build_admin_router
from src.datahub.core.registry import SchemaRegistry
from src.datahub.core.time_utils import datahub_now
from src.datahub.storage.sqlite import DataHubStore


def _store(tmp_path: Path) -> DataHubStore:
    store = DataHubStore(tmp_path / "retention.db", SchemaRegistry(version=1, tables={}, datasets=set(), raw={}))
    store.init_schema(dev_mode=True)
    return store


def _insert(store: DataHubStore, message_id: str, *, status: str, payload: str, days_old: int) -> None:
    received = (datahub_now() - timedelta(days=days_old)).strftime("%Y-%m-%d %H:%M:%S")
    with store.connect() as conn, conn:
        conn.execute(
            """
            INSERT INTO ingestion_messages(
              message_id, idempotency_key, dataset_key, payload_hash, status,
              received_payload_json, received_at, created_at, updated_at
            ) VALUES (?, ?, 'ds', 'h', ?, ?, ?, ?, ?)
            """,
            (message_id, "k-" + message_id, status, payload, received, received, received),
        )


def test_old_failed_payload_is_purged_but_metadata_and_recent_payload_remain(tmp_path):
    store = _store(tmp_path)
    _insert(store, "old", status="failed", payload='{"secret":1}', days_old=60)
    _insert(store, "recent", status="failed", payload='{"secret":2}', days_old=1)
    _insert(store, "ok", status="succeeded", payload='{"keep":1}', days_old=60)

    assert store.purge_failed_payloads(30) == 1
    assert store.get_message("old")["received_payload_json"] is None
    assert store.get_message("old")["error"] is None
    assert store.get_message("recent")["received_payload_json"] == '{"secret":2}'
    assert store.get_message("ok")["received_payload_json"] == '{"keep":1}'


def test_zero_retention_disables_purge(tmp_path):
    store = _store(tmp_path)
    _insert(store, "old", status="failed", payload='{"secret":1}', days_old=60)
    assert store.purge_failed_payloads(0) == 0
    assert store.get_message("old")["received_payload_json"] is not None


def test_admin_purge_endpoint(tmp_path):
    store = _store(tmp_path)
    _insert(store, "old", status="failed", payload='{"secret":1}', days_old=60)
    app = FastAPI()
    app.include_router(build_admin_router(store, failed_payload_retention_days=30))
    response = TestClient(app).post(
        "/admin/maintenance/purge-failed-payloads",
        headers={"X-API-Key": "dev-admin-key"},
    )
    assert response.status_code == 200
    assert response.json()["purged"] == 1
    assert store.get_message("old")["received_payload_json"] is None
