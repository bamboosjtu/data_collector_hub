"""Security, query and ingestion regressions from the 2026-12 review."""

from __future__ import annotations

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from src.datahub.app import create_app
from src.datahub.core.registry import SchemaRegistry
from src.datahub.core.specs import ColumnSpec, TableSpec
from src.datahub.ingestion.service import IngestionService
from src.datahub.settings import Settings
from src.datahub.storage.sqlite import DataHubStore
from src.datahub.storage.writer import write_table


@pytest.fixture
def app_client(tmp_path):
    settings = Settings(
        db_path=tmp_path / "hub.db",
        dev_mode=True,
        callback_api_key="dev-ingestion-key",
    )
    app = create_app(settings)
    with TestClient(app) as client:
        yield app, client


def _auth(token: str = "dev-admin-key") -> dict[str, str]:
    return {"X-API-Key": token}


def _batch(message_id: str, idempotency_key: str, rows: list[dict], payload_hash: str = "h"):
    return {
        "batch_version": "v1",
        "message_id": message_id,
        "idempotency_key": idempotency_key,
        "downloader_job_id": "dl_test",
        "collect_run_id": "run_test",
        "dataset_key": "tower",
        "payload_hash": payload_hash,
        "tables": [{
            "table_name": "dcp_project_tower",
            "scope_values": {"singleProjectCode": "SP1"},
            "rows": rows,
        }],
    }


class TestAuth:
    def test_missing_key_is_rejected(self, app_client):
        _app, client = app_client
        assert client.get("/ingestion/v1/jobs").status_code == 401

    def test_invalid_key_is_rejected(self, app_client):
        _app, client = app_client
        assert client.get("/ingestion/v1/jobs", headers=_auth("bad")).status_code == 401

    def test_scope_is_enforced(self, app_client):
        _app, client = app_client
        assert client.get("/ingestion/v1/jobs", headers=_auth("dev-ingestion-key")).status_code == 403

    def test_metadata_requires_query_scope(self, app_client):
        _app, client = app_client
        assert client.get("/metadata").status_code == 401
        assert client.get("/metadata", headers=_auth("dev-ingestion-key")).status_code == 403
        assert client.get("/metadata", headers=_auth()).status_code == 200

    def test_key_lifecycle(self, app_client):
        _app, client = app_client
        created = client.post(
            "/admin/api-keys",
            headers=_auth(),
            json={"name": "reporting", "scopes": ["query"]},
        )
        assert created.status_code == 201
        token = created.json()["token"]
        assert client.get("/metadata", headers=_auth(token)).status_code == 200

        key_id = created.json()["key_id"]
        revoked = client.delete(f"/admin/api-keys/{key_id}", headers=_auth())
        assert revoked.status_code == 200
        assert client.get("/metadata", headers=_auth(token)).status_code == 401


class TestJobProducerStatusDTO:
    def test_producer_status_is_opt_in(self, app_client):
        app, client = app_client
        store = app.state.store
        store.create_ingestion_job(
            ingestion_job_id="job_dto",
            producer_job_id="dl_dto",
            job_type="test",
            params={},
            plugin_id="dcp",
        )
        store.mark_job("job_dto", status="succeeded", producer_status={"raw": "payload"})

        listed = client.get("/ingestion/v1/jobs", headers=_auth()).json()["items"][0]
        assert "producer_status_json" not in listed

        default = client.get("/ingestion/v1/jobs/job_dto", headers=_auth()).json()
        assert "producer_status_json" not in default

        with_status = client.get(
            "/ingestion/v1/jobs/job_dto?include_producer_status=true",
            headers=_auth(),
        ).json()
        assert "producer_status_json" in with_status


class TestJobAttempts:
    def test_attempt_history_survives_retry(self, app_client):
        _app, client = app_client
        store = _app.state.store
        store.create_ingestion_job(
            ingestion_job_id="job_attempt",
            producer_job_id="dl_attempt_1",
            job_type="test",
            params={},
            plugin_id="dcp",
        )
        assert len(store.list_job_attempts("job_attempt")) == 1
        store.mark_job("job_attempt", status="failed", error="boom")
        assert store.reopen_job_for_retry(
            "job_attempt",
            new_downloader_job_id="dl_attempt_2",
            params_json="{}",
        )
        attempts = store.list_job_attempts("job_attempt")
        assert [row["attempt_no"] for row in attempts] == [1, 2]
        assert attempts[0]["status"] == "failed"
        store.mark_job("job_attempt", status="succeeded")
        assert store.list_job_attempts("job_attempt")[-1]["status"] == "succeeded"

        response = client.get("/ingestion/v1/jobs/job_attempt/attempts", headers=_auth())
        assert response.status_code == 200
        assert len(response.json()["items"]) == 2


class TestSuccessArtifact:
    def test_success_payload_can_be_archived(self, tmp_path):
        store, _svc = TestIngestion()._service(tmp_path)
        artifact_dir = tmp_path / "artifacts"
        svc = IngestionService(store, artifact_dir=str(artifact_dir))
        result = svc.ingest_table_batch(_batch("m_artifact", "k_artifact", [{
            "singleProjectCode": "SP1", "id": "T1",
        }]))
        assert result["status"] == "accepted"
        files = list((artifact_dir / "ingestion").rglob("*.json"))
        assert len(files) == 1
        assert "m_artifact" in files[0].read_text(encoding="utf-8")
        assert store.get_message("m_artifact")["received_payload_json"] is None


class TestRawPayloadDTO:
    def test_failed_message_payload_is_opt_in(self, app_client):
        _app, client = app_client
        bad = _batch("m_dto", "k_dto", [{"bogus": 1}])
        resp = client.post(
            "/ingestion/v1/table-batches",
            headers=_auth("dev-ingestion-key"),
            json=bad,
        )
        assert resp.status_code == 422

        default = client.get("/ingestion/v1/messages/m_dto", headers=_auth())
        assert default.status_code == 200
        assert "received_payload_json" not in default.json()

        with_payload = client.get(
            "/ingestion/v1/messages/m_dto?include_payload=true",
            headers=_auth(),
        )
        assert "received_payload_json" in with_payload.json()


class TestPlanEnableAPI:
    def test_enable_and_disable_plan(self, app_client):
        _app, client = app_client
        enabled = client.put(
            "/admin/schedules/plans/dcp_daily_update/enabled",
            headers=_auth(),
            json={"enabled": True},
        )
        assert enabled.status_code == 200
        assert enabled.json()["enabled"] == 1
        assert enabled.json()["next_run_at"]

        disabled = client.put(
            "/admin/schedules/plans/dcp_daily_update/enabled",
            headers=_auth(),
            json={"enabled": False},
        )
        assert disabled.status_code == 200
        assert disabled.json()["enabled"] == 0
        assert disabled.json()["next_run_at"] is None


class TestOpsAndQuerySecurity:
    def test_fanout_runs_endpoint(self, app_client):
        _app, client = app_client
        resp = client.get("/ingestion/v1/fanout-runs", headers=_auth())
        assert resp.status_code == 200
        assert resp.json() == {"items": []}

    def test_table_stats_rejects_unregistered_table(self, app_client):
        _app, client = app_client
        resp = client.get("/api/v1/ops/table-stats", params={"table": "api_keys"}, headers=_auth())
        assert resp.status_code == 404

    def test_table_stats_rejects_injection(self, app_client):
        _app, client = app_client
        resp = client.get(
            "/api/v1/ops/table-stats",
            params={"table": "api_keys] UNION SELECT key_hash FROM api_keys --"},
            headers=_auth(),
        )
        assert resp.status_code == 404

    @pytest.mark.parametrize("limit", ["abc", "-1", "1001"])
    def test_query_limit_is_validated(self, app_client, limit):
        _app, client = app_client
        resp = client.get(f"/api/v1/project/substations?limit={limit}", headers=_auth())
        assert resp.status_code == 422

    def test_query_returns_pagination_meta(self, app_client):
        _app, client = app_client
        resp = client.get("/api/v1/project/substations?limit=5&offset=0", headers=_auth())
        assert resp.status_code == 200
        assert resp.json() == {"items": [], "total": 0, "limit": 5, "offset": 0}

    def test_query_route_body_cannot_override_table(self, app_client):
        _app, client = app_client
        # FastAPI must no longer parse QueryRouteSpec as a GET request body.
        resp = client.request(
            "GET",
            "/api/v1/project/substations",
            headers=_auth(),
            json={"path": "/x", "table": "dcp_safe_daily_meeting", "max_limit": 999999},
        )
        assert resp.status_code == 200
        assert resp.json()["items"] == []

    def test_query_filters_are_explicit_openapi_parameters(self, app_client):
        _app, client = app_client
        schema = client.get("/openapi.json").json()
        params = schema["paths"]["/api/v1/plan/projects"]["get"]["parameters"]
        names = {item["name"] for item in params}
        assert {"year", "prjCode", "limit", "offset"} <= names
        assert "path_filters" not in names

    def test_query_filter_value_is_applied(self, app_client):
        app, client = app_client
        with app.state.store.connect() as conn, conn:
            conn.execute(
                "INSERT INTO dcp_plan_year_project(year, prjCode, prjName) VALUES ('2026', 'P1', 'Filtered')"
            )
        resp = client.get(
            "/api/v1/plan/projects?year=2026&prjCode=P1",
            headers=_auth(),
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["total"] == 1
        assert body["items"][0]["prjName"] == "Filtered"


class TestIngestion:
    def _service(self, tmp_path) -> tuple[DataHubStore, IngestionService]:
        path = tmp_path / "ingest.db"
        from src.datahub.core.plugin_loader import build_normalizer_map, build_scope_map, load_all_plugins
        from src.datahub.core.registry import load_registry_from_plugins

        plugins = load_all_plugins(Path("plugins"))
        registry = load_registry_from_plugins(plugins)
        store = DataHubStore(path, registry, scope_mappings=build_scope_map(plugins))
        store.init_schema(dev_mode=True)
        return store, IngestionService(store, normalizer_map=build_normalizer_map(plugins))

    def test_idempotency_states(self, tmp_path):
        store, svc = self._service(tmp_path)
        payload = _batch("m1", "k1", [{"singleProjectCode": "SP1", "id": "T1"}])
        assert svc.ingest_table_batch(payload)["status"] == "accepted"
        assert svc.ingest_table_batch(payload)["status"] == "duplicate_accepted"
        assert svc.ingest_table_batch({**payload, "payload_hash": "other"})["error_code"] == "payload_hash_conflict"
        assert svc.ingest_table_batch(_batch("m2", "k1", [{"singleProjectCode": "SP1", "id": "T2"}]))["error_code"] == "idempotency_conflict"
        assert store.get_message("m1")["status"] == "succeeded"

    def test_failed_batch_is_persisted_and_does_not_overwrite_success(self, tmp_path):
        store, svc = self._service(tmp_path)
        good = _batch("m1", "k1", [{"singleProjectCode": "SP1", "id": "T1"}])
        assert svc.ingest_table_batch(good)["status"] == "accepted"
        bad = _batch("m2", "k2", [{"bogus": 1}])
        result = svc.ingest_table_batch(bad)
        assert result["status"] == "failed"
        assert store.get_message("m2")["status"] == "failed"
        assert store.get_message("m1")["status"] == "succeeded"
        # Conflict must not rewrite the successful message.
        svc.ingest_table_batch({**good, "payload_hash": "other"})
        assert store.get_message("m1")["status"] == "succeeded"

    def test_partial_upsert_preserves_omitted_columns(self, tmp_path):
        store, svc = self._service(tmp_path)

        def plan_batch(message_id, idempotency_key, rows):
            return {
                "batch_version": "v1",
                "message_id": message_id,
                "idempotency_key": idempotency_key,
                "downloader_job_id": "dl_test",
                "collect_run_id": "run_test",
                "dataset_key": "plan_sgcc_year",
                "payload_hash": "h-" + message_id,
                "tables": [{
                    "table_name": "dcp_plan_year_project",
                    "scope_values": {"year": "2026"},
                    "rows": rows,
                }],
            }

        svc.ingest_table_batch(plan_batch("m1", "k1", [{
            "year": "2026", "prjCode": "P1", "prjName": "KeepMe",
        }]))
        svc.ingest_table_batch(plan_batch("m2", "k2", [{"year": "2026", "prjCode": "P1"}]))
        row = store.query_table("dcp_plan_year_project", {"prjCode": "P1"})[0]
        assert row["prjName"] == "KeepMe"

    def test_scope_mismatch_is_rejected(self, tmp_path):
        _store, svc = self._service(tmp_path)
        result = svc.ingest_table_batch(_batch("m1", "k1", [{
            "singleProjectCode": "SP2", "id": "T1",
        }]))
        assert result["error_code"] == "scope_mismatch"

    def test_empty_full_replace_snapshot_deletes_rows(self, tmp_path):
        store, svc = self._service(tmp_path)
        svc.ingest_table_batch(_batch("m1", "k1", [{"singleProjectCode": "SP1", "id": "T1"}]))
        assert len(store.query_table("dcp_project_tower", {})) == 1
        empty = {
            "batch_version": "v1",
            "message_id": "m2",
            "idempotency_key": "k2",
            "downloader_job_id": "dl_test",
            "collect_run_id": "run_test",
            "dataset_key": "plan_progress",
            "payload_hash": "h2",
            "snapshot_complete": True,
            "tables": [{
                "table_name": "dcp_plan_project_progress",
                "scope_values": {},
                "rows": [],
            }],
        }
        assert svc.ingest_table_batch(empty)["status"] == "accepted"
        assert store.query_table("dcp_plan_project_progress", {}) == []

    def test_duplicate_replace_scope_tables_do_not_delete_each_other(self, tmp_path):
        store, svc = self._service(tmp_path)
        assert svc.ingest_table_batch(_batch("old", "old", [{"id": "old"}]))["status"] == "accepted"
        other = _batch("other", "other", [{"id": "preserved"}])
        other["tables"][0]["scope_values"] = {"singleProjectCode": "SP2"}
        assert svc.ingest_table_batch(other)["status"] == "accepted"
        payload = {
            "batch_version": "v1",
            "message_id": "m_dup",
            "idempotency_key": "k_dup",
            "downloader_job_id": "dl_test",
            "collect_run_id": "run_test",
            "dataset_key": "tower",
            "payload_hash": "h_dup",
            "tables": [
                {
                    "table_name": "dcp_project_tower",
                    "scope_values": {"singleProjectCode": "SP1", "year": "2025"},
                    "rows": [{"singleProjectCode": "SP1", "id": "T1"}],
                },
                {
                    "table_name": "dcp_project_tower",
                    "scope_values": {"singleProjectCode": "SP1", "year": "2026"},
                    "rows": [{"singleProjectCode": "SP1", "id": "T2"}],
                },
            ],
        }
        result = svc.ingest_table_batch(payload)
        assert (result["status"], result["table_count"], result["row_count"]) == ("accepted", 1, 2)
        assert svc.ingest_table_batch(payload)["status"] == "duplicate_accepted"
        rows = store.query_table("dcp_project_tower", {"singleProjectCode": "SP1"})
        assert {row["id"] for row in rows} == {"T1", "T2"}
        assert store.query_table("dcp_project_tower", {"singleProjectCode": "SP2"})[0]["id"] == "preserved"

    def test_multipart_snapshot_cannot_replace_existing_rows(self, tmp_path):
        store, svc = self._service(tmp_path)
        assert svc.ingest_table_batch(_batch("base", "base", [{"id": "old"}]))["status"] == "accepted"
        for batch in [
            {**_batch("tail", "tail", []), "part_index": 2},
            {**_batch("head", "head", [{"id": "first"}]), "part_index": 1},
            {**_batch("last", "last", [{"id": "last"}]), "part_index": 2, "snapshot_complete": True},
        ]:
            batch.update(snapshot_id="split-snapshot", part_count=2)
            for _ in range(2):
                assert svc.ingest_table_batch(batch)["error_code"] == "incomplete_snapshot"
                assert [row["id"] for row in store.query_table("dcp_project_tower", {})] == ["old"]

    def test_upstream_error_wrapper_does_not_clear_progress_tables(self, tmp_path):
        store, svc = self._service(tmp_path)
        with store.connect() as conn, conn:
            conn.execute(
                "INSERT INTO dcp_plan_project_progress(prjCode, prjName) VALUES ('P1', 'Existing')"
            )
        payload = {
            "batch_version": "v1",
            "message_id": "m_error",
            "idempotency_key": "k_error",
            "downloader_job_id": "dl_test",
            "collect_run_id": "run_test",
            "dataset_key": "plan_progress",
            "payload_hash": "h_error",
            "snapshot_complete": True,
            "tables": [{
                "table_name": "dcp_plan_progress",
                "scope_values": {},
                "rows": [{"raw": {"success": False, "code": "500", "message": "upstream down"}}],
            }],
        }
        result = svc.ingest_table_batch(payload)
        assert result["status"] == "failed"
        assert result["error_code"] == "upstream_error"
        assert store.query_table("dcp_plan_project_progress", {})[0]["prjCode"] == "P1"

    def test_producer_cannot_write_another_plugins_table(self, tmp_path):
        store, svc = self._service(tmp_path)
        store.create_ingestion_job(
            ingestion_job_id="job_other",
            producer_job_id="dl_test",
            job_type="other_cmd",
            params={},
            plugin_id="other",
        )
        result = svc.ingest_table_batch(_batch("m_owner", "k_owner", [{
            "singleProjectCode": "SP1", "id": "T1",
        }]))
        assert result["status"] == "failed"
        assert result["error_code"] == "table_owner_mismatch"
        assert store.query_table("dcp_project_tower", {}) == []

    def test_terminal_job_is_not_reopened_by_late_batch(self, tmp_path):
        store, svc = self._service(tmp_path)
        store.create_ingestion_job(
            ingestion_job_id="job_1",
            producer_job_id="dl_test",
            job_type="test",
            params={},
            plugin_id="dcp",
        )
        store.mark_job("job_1", status="succeeded")
        svc.ingest_table_batch(_batch("m1", "k1", [{"singleProjectCode": "SP1", "id": "T1"}]))
        assert store.get_job("job_1")["status"] == "succeeded"


class TestSchemaMigration:
    def test_missing_business_column_is_added(self, tmp_path):
        def table(columns):
            return TableSpec(
                table_name="t",
                dataset_key="ds",
                description="",
                write_mode="upsert",
                primary_key=("id",),
                scope_column_names=(),
                columns={"id": ColumnSpec("id", "string", False), **columns},
            )

        path = tmp_path / "schema.db"
        r1 = SchemaRegistry(version=1, tables={"t": table({})}, datasets={"ds"}, raw={"tables": {"t": {}}})
        s1 = DataHubStore(path, r1)
        s1.init_schema()
        r2 = SchemaRegistry(
            version=2,
            tables={"t": table({"new_col": ColumnSpec("new_col", "string", True)})},
            datasets={"ds"},
            raw={"tables": {"t": {}}},
        )
        s2 = DataHubStore(path, r2)
        s2.init_schema()
        with s2.connect() as conn:
            names = {row[1] for row in conn.execute("PRAGMA table_info(t)")}
            active = conn.execute("SELECT schema_version FROM schema_versions WHERE active = 1").fetchall()
        assert "new_col" in names
        assert [row[0] for row in active] == ["v2"]
        with s2.connect() as conn:
            write_table(conn, r2.tables["t"], [{"id": "1", "new_col": "x"}], {}, {
                "message_id": "m", "downloader_job_id": "d", "collect_run_id": "c", "payload_hash": "h",
            }, None)
            conn.commit()
