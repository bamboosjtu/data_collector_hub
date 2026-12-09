from __future__ import annotations

from fastapi import FastAPI
from fastapi.testclient import TestClient

from src.datahub.api.admin import build_admin_router
from src.datahub.api.auth import is_loopback_request
from src.datahub.api.ops import build_ops_router
from src.datahub.app import create_app
from src.datahub.core.registry import SchemaRegistry
from src.datahub.settings import Settings
from src.datahub.storage.sqlite import DataHubStore


def test_table_stats_route_uses_repository():
    class TableStatsStore:
        def get_api_key_scopes(self, token):
            return ["admin"] if token == "test-key" else None

        def get_table_stats(self, table_name):
            if table_name != "entries":
                raise ValueError(f"unknown_table: {table_name}")
            return {"table": table_name, "row_count": 1, "last_updated": None}

    app = FastAPI()
    app.include_router(build_ops_router(store=TableStatsStore()))
    client = TestClient(app, headers={"X-API-Key": "test-key"})
    assert client.get("/api/v1/ops/table-stats?table=entries").json() == {
        "table": "entries", "row_count": 1, "last_updated": None,
    }
    assert client.get("/api/v1/ops/table-stats?table=missing").status_code == 404


def _app(tmp_path):
    store = DataHubStore(tmp_path / "ops.db", SchemaRegistry(version=1, tables={}, datasets=set(), raw={}))
    store.init_schema(dev_mode=True)
    app = FastAPI()
    app.include_router(build_ops_router(store=store))
    app.include_router(build_admin_router(store))
    return app


def test_ops_page_is_loopback_only(tmp_path):
    app = _app(tmp_path)
    assert TestClient(app).get("/ops").status_code == 403
    local = TestClient(app, client=("127.0.0.1", 50000))
    response = local.get("/ops")
    assert response.status_code == 200
    assert "本机运维" in response.text
    assert response.cookies.get("datahub_local_ops") == "1"


def test_local_admin_scope_requires_ops_cookie(tmp_path):
    app = _app(tmp_path)
    remote = TestClient(app)
    assert remote.get("/admin/api-keys").status_code == 401
    local = TestClient(app, client=("127.0.0.1", 50000))
    assert local.get("/admin/api-keys").status_code == 401
    assert local.get("/ops").status_code == 200
    response = local.get("/admin/api-keys")
    assert response.status_code == 200


def test_timezone_header_is_explicit(tmp_path):
    app = create_app(Settings(
        db_path=tmp_path / "time.db",
        callback_base_url="http://localhost:8000",
        callback_api_key="test-key",
        dev_mode=True,
    ))
    with TestClient(app, client=("127.0.0.1", 50000)) as client:
        response = client.get("/health")
    assert response.headers["X-DataHub-Timezone"]
    assert response.headers["X-DataHub-Time-Format"] == "local-wall-clock"


def test_loopback_detection_rejects_non_loopback_host():
    class Client:
        host = "10.0.0.8"

    class Request:
        client = Client()

    assert is_loopback_request(Request()) is False
