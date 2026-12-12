from __future__ import annotations

from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

from src.datahub.app import create_app
from src.datahub.plugin_runtime.manifest import PluginLoadError
from src.datahub.settings import Settings


def test_write_scope_matrix_and_ops_session(tmp_path):
    client = Mock()
    client.sync.return_value = {"status": "accepted"}
    app = create_app(Settings(db_path=tmp_path / "hub.db", callback_api_key="callback-secret"),
                     trigger_clients={"dcp": client})
    store = app.state.store
    assert not store.list_api_keys()
    for scope in (["admin"], ["ingestion"], ["admin", "ingestion"], ["query"]):
        token = store.create_api_key("test", scope)["token"]
        allowed = "ingestion" in scope
        assert store.verify_api_key(token, "ingestion") is allowed
        http = TestClient(app, client=("192.0.2.1", 50000), headers={"X-API-Key": token})
        paths = {
            "/ingestion/v1/jobs": ({"command": "refresh_annual_plans_current"}, 202),
            "/ingestion/v1/jobs/missing/retry": ({}, 404),
            "/ingestion/v1/jobs/missing/retry-failed-children": ({}, 404),
            "/ingestion/v1/table-batches": ({}, 422),
        }
        for path, (data, status) in paths.items():
            assert http.post(path, json=data).status_code == (status if allowed else 403)
    assert client.sync.call_count == 2
    with TestClient(app, client=("127.0.0.1", 50000)) as local:
        html = local.get("/ops").text
        assert "callback-secret" not in html
        assert 'id="ingestion-key" type="password"' in html
        assert html.count("headers:ingestionHeaders()") == 3
        assert not any(key in html for key in ("sessionStorage", "localStorage"))
        assert local.get("/admin/api-keys").status_code == 200
        for path, (data, _) in paths.items():
            assert local.post(path, json=data).status_code == 401
        token = store.create_api_key("ops", ["ingestion"])["token"]
        resp = local.post("/ingestion/v1/jobs", json={"command": "refresh_annual_plans_current"},
                          headers={"X-API-Key": token})
        assert resp.status_code == 202


def test_time_headers_include_unhandled_errors(tmp_path, monkeypatch):
    app = create_app(Settings(db_path=tmp_path / "hub.db", callback_api_key="fake"), trigger_clients={})
    http = TestClient(app, client=("127.0.0.1", 50000), raise_server_exceptions=False)
    missing = http.get("/metadata")
    ok = http.get("/ops")
    invalid = http.get("/api/v1/plan/projects?limit=0")
    monkeypatch.setattr(app.state.store, "query_table_page", Mock(side_effect=RuntimeError("private trace")))
    error = http.get("/api/v1/plan/projects")
    assert "private trace" not in error.text
    responses = (missing, ok, invalid, error)
    assert [r.status_code for r in responses] == [401, 200, 422, 500]
    for response in responses:
        assert response.headers["X-DataHub-Timezone"]
        assert response.headers["X-DataHub-Time-Format"] == "local-wall-clock"


@pytest.mark.parametrize("mapping", ["{a: q, b: q}", "{a: class}", "{a: limit}"])
def test_bad_query_signature_isolated_before_startup(tmp_path, mapping):
    plugin = tmp_path / "bad"
    plugin.mkdir()
    (plugin / "plugin.yaml").write_text(
        "name: bad\nversion: 1\nconnector: {type: external_sync}\n"
        f"query_routes:\n  - path: /demo\n    table: t\n    query_filters: {mapping}\n", encoding="utf-8",
    )
    (plugin / "tables.yaml").write_text(
        "version: 1\ntables:\n  t:\n    dataset_key: ds\n    write_mode: upsert\n"
        "    primary_key: [a]\n    columns: {a: {type: string}, b: {type: string}}\n", encoding="utf-8",
    )
    settings = dict(db_path=tmp_path / "test.db", plugin_dir=tmp_path, callback_api_key="test", dev_mode=True)
    app = create_app(Settings(**settings))
    http = TestClient(app, headers={"X-API-Key": "dev-admin-key"})
    ready = http.get("/health/ready").json()
    assert ready["status"] == "degraded" and ready["plugins_failed"] == 1
    assert http.post("/admin/plugins/validate").json()["failures"] == ready["plugin_failures"]
    with pytest.raises(PluginLoadError):
        create_app(Settings(**settings, strict_plugins=True))
