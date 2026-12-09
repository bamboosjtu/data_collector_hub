"""Real-SQLite concurrency regressions (no MagicMock store)."""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from src.datahub.control.polling import poll_downloader_jobs
from src.datahub.core.plugin_loader import build_normalizer_map, build_scope_map, load_all_plugins
from src.datahub.core.registry import load_registry_from_plugins
from src.datahub.core.services.collection_plan_service import CollectionPlanError, CollectionPlanService
from src.datahub.core.services.job_service import JobResult, JobService
from src.datahub.core.specs import PlanSpec
from src.datahub.ingestion.service import IngestionService
from src.datahub.storage.sqlite import DataHubStore


@pytest.fixture
def store(tmp_path):
    plugins = load_all_plugins(Path("plugins"))
    registry = load_registry_from_plugins(plugins)
    s = DataHubStore(tmp_path / "concurrency.db", registry, scope_mappings=build_scope_map(plugins))
    s.init_schema(dev_mode=True)
    return s


def _payload(message_id: str = "m1", idempotency_key: str = "k1") -> dict:
    return {
        "batch_version": "v1",
        "message_id": message_id,
        "idempotency_key": idempotency_key,
        "downloader_job_id": "dl_concurrency",
        "collect_run_id": "run_concurrency",
        "dataset_key": "tower",
        "payload_hash": "hash-" + message_id,
        "tables": [{
            "table_name": "dcp_project_tower",
            "scope_values": {"singleProjectCode": "SP1"},
            "rows": [{"singleProjectCode": "SP1", "id": "T1"}],
        }],
    }


class _NoopJobService:
    def submit_command(self, *args, **kwargs):
        time.sleep(0.5)
        return JobResult(ingestion_job_id="ing_noop", status="accepted")


class _StoreJobService:
    """Minimal JobService substitute that creates real child jobs in SQLite."""

    def __init__(self, store: DataHubStore):
        self.store = store
        self.counter = 0

    def submit_command(self, command, params, *, source="api", parent_job_id=None, fanout_claim=None):
        self.counter += 1
        job_id = f"child_{self.counter}"
        self.store.create_ingestion_job(
            ingestion_job_id=job_id,
            producer_job_id=f"producer_{self.counter}",
            job_type=command,
            params=params,
            plugin_id="dcp",
            parent_job_id=parent_job_id,
            fanout_claim=fanout_claim,
        )
        return JobResult(ingestion_job_id=job_id, status="accepted")


class TestSchedulerRealStore:
    def test_submit_and_close_with_real_sqlite(self, store):
        from src.datahub.core.fanout_scheduler import _advance_fanout_run

        store.create_ingestion_job(
            ingestion_job_id="parent_real",
            producer_job_id="producer_parent",
            job_type="parent_cmd",
            params={},
            plugin_id="dcp",
        )
        store.create_fanout_run_with_items(
            parent_job_id="parent_real",
            plugin_id="dcp",
            parent_command="parent_cmd",
            child_command="child_cmd",
            param_sets=[{"projectCode": "P1"}],
            max_concurrency=1,
            cooldown_seconds=0,
        )
        job_service = _StoreJobService(store)
        run = store.get_fanout_run("parent_real")

        _advance_fanout_run(
            store, {}, [], run,
            callback_base_url="http://localhost:8000",
            callback_headers=None,
            scheduler_id="test-real",
            job_service=job_service,
        )
        items = store.list_fanout_items_with_child_jobs("parent_real")
        assert len(items) == 1
        assert items[0]["item_status"] == "submitted"
        child_id = items[0]["child_job_id"]
        assert child_id

        store.mark_job(child_id, status="succeeded")
        run = store.get_fanout_run("parent_real")
        _advance_fanout_run(
            store, {}, [], run,
            callback_base_url="http://localhost:8000",
            callback_headers=None,
            scheduler_id="test-real",
            job_service=job_service,
        )
        assert store.get_fanout_run("parent_real")["status"] == "succeeded"
        assert store.get_job("parent_real")["status"] == "succeeded"

    def test_takeover_during_sync_keeps_the_bound_job(self, store):
        from src.datahub.core.fanout_scheduler import fanout_scheduler_tick

        plugins = load_all_plugins(Path("plugins"))
        other = DataHubStore(store.db_path, store.registry)
        entered, release = threading.Event(), threading.Event()
        calls = []

        class Connector:
            def sync(self, *, producer_job_id, **kwargs):
                calls.append(producer_job_id)
                if len(calls) == 1:
                    entered.set()
                    assert release.wait(10)
                return {"status": "accepted"}

        clients = {"dcp": Connector()}

        def tick(db, owner):
            service = JobService(store=db, plugins=plugins, trigger_clients=clients)
            fanout_scheduler_tick(
                db, clients, plugins, scheduler_id=owner, callback_base_url="http://localhost:8000",
                callback_headers=None, job_service=service,
            )

        store.create_fanout_run_with_items(
            parent_job_id="parent", plugin_id="dcp", parent_command="parent",
            child_command="refresh_annual_plans_current", param_sets=[{}],
        )
        with ThreadPoolExecutor(max_workers=1) as pool:
            first = pool.submit(tick, store, "first")
            try:
                assert entered.wait(5)
                with closing(other.connect()) as conn, conn:
                    conn.execute("UPDATE fanout_runs SET lease_until = '2000-01-01 00:00:00'")
                    conn.execute("UPDATE fanout_items SET claimed_at = '2000-01-01 00:00:00'")
                tick(other, "second")
            finally:
                release.set()
            first.result(timeout=5)
        children = store.list_child_jobs("parent")
        assert len(children) == 1
        assert calls == [children[0]["downloader_job_id"]]
        assert store.list_fanout_items_with_child_jobs("parent")[0]["child_job_id"] == children[0]["ingestion_job_id"]


class TestConcurrentIngestion:
    def test_sealed_attempt_waits_for_distinct_committed_batches(self, store):
        store.create_ingestion_job(
            ingestion_job_id="job", producer_job_id="dl_concurrency", job_type="cmd", plugin_id="dcp", params={},
        )
        assert store.list_job_attempts("job")[0]["phase"] == "pending"
        store.mark_job("job", status="accepted")
        assert store.list_job_attempts("job")[0]["phase"] == "dispatched"
        store.mark_job("job", status="running")
        assert store.list_job_attempts("job")[0]["phase"] == "collecting"
        client = MagicMock()
        client.get_job_status.return_value = {"status": "succeeded", "sealed_message_count": 2}
        clients = {"dcp": client}
        poll_downloader_jobs(store, clients)
        assert store.get_job("job")["status"] == "delivering"

        service = IngestionService(store)
        assert service.ingest_table_batch(_payload())["status"] == "accepted"
        assert service.ingest_table_batch(_payload())["status"] == "duplicate_accepted"
        assert store.list_job_attempts("job")[0]["phase"] == "ingesting"
        poll_downloader_jobs(store, clients)
        assert store.get_job("job")["status"] == "delivering"
        assert service.ingest_table_batch(_payload("second", "second"))["status"] == "accepted"
        poll_downloader_jobs(store, clients)
        assert store.get_job("job")["status"] == "succeeded"
        assert store.list_job_attempts("job")[0]["phase"] == "succeeded"

    def test_late_callback_for_previous_attempt_cannot_write(self, store):
        store.create_ingestion_job(
            ingestion_job_id="job", producer_job_id="dl_concurrency", job_type="cmd", plugin_id="dcp", params={},
        )
        service = IngestionService(store)
        first = _payload()
        assert service.ingest_table_batch(first)["status"] == "accepted"
        store.mark_job("job", status="failed")
        assert store.reopen_job_for_retry("job", new_downloader_job_id="new", params_json="{}")
        assert service.ingest_table_batch(first)["status"] == "duplicate_accepted"
        late = _payload("late", "late")
        late["tables"][0]["rows"][0]["id"] = "late_row"
        assert service.ingest_table_batch(late)["error_code"] == "stale_attempt"
        assert [row["id"] for row in store.query_table("dcp_project_tower", {})] == ["T1"]

    def test_same_message_is_ingested_once(self, store):
        plugins = load_all_plugins(Path("plugins"))
        svc = IngestionService(store, normalizer_map=build_normalizer_map(plugins))
        barrier = threading.Barrier(2)
        results: list[dict] = []

        def worker():
            barrier.wait()
            results.append(svc.ingest_table_batch(_payload()))

        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(worker) for _ in range(2)]
            for future in futures:
                future.result()

        statuses = sorted(result["status"] for result in results)
        assert statuses == ["accepted", "duplicate_accepted"]
        assert len(store.query_table("dcp_project_tower", {})) == 1


class TestConcurrentPlanRun:
    def test_same_plan_creates_one_run(self, store):
        plan = PlanSpec(
            name="concurrent_plan",
            schedule_type="manual",
            config={"steps": [{"command": "x", "params": {}, "wait_for_terminal": False}]},
        )
        svc = CollectionPlanService(store=store, job_service=_NoopJobService(), plans=(plan,))
        svc.seed_default_plans()
        barrier = threading.Barrier(2)
        outcomes: list[str] = []

        def worker():
            barrier.wait()
            try:
                svc.run_plan_now("concurrent_plan", source="api")
                outcomes.append("started")
            except CollectionPlanError as exc:
                outcomes.append(exc.error_code)

        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(worker) for _ in range(2)]
            for future in futures:
                future.result()

        assert sorted(outcomes) == ["plan_already_running", "started"]
        assert len(store.list_scheduled_runs("concurrent_plan")) == 1


class TestConcurrentReopen:
    def test_only_one_reopen_wins(self, store):
        store.create_ingestion_job(
            ingestion_job_id="job_cas",
            producer_job_id="dl_cas",
            job_type="test",
            params={},
        )
        store.mark_job("job_cas", status="failed", error="boom", guard_terminal=False)
        barrier = threading.Barrier(2)

        def worker(index: int) -> bool:
            barrier.wait()
            return store.reopen_job_for_retry(
                "job_cas",
                new_downloader_job_id=f"dl_retry_{index}",
                params_json="{}",
                source="retry",
            )

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = [future.result() for future in [pool.submit(worker, i) for i in range(2)]]

        assert sorted(results) == [False, True]
        assert store.get_job("job_cas")["status"] == "triggering"
