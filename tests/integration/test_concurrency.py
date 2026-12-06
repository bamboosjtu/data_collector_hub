"""Real-SQLite concurrency regressions (no MagicMock store)."""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from src.datahub.core.plugin_loader import build_normalizer_map, build_scope_map, load_all_plugins
from src.datahub.core.registry import load_registry_from_plugins
from src.datahub.core.services.collection_plan_service import CollectionPlanError, CollectionPlanService
from src.datahub.core.services.job_service import JobResult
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

    def submit_command(self, command, params, *, source="api", parent_job_id=None):
        self.counter += 1
        job_id = f"child_{self.counter}"
        self.store.create_ingestion_job(
            ingestion_job_id=job_id,
            producer_job_id=f"producer_{self.counter}",
            job_type=command,
            params=params,
            plugin_id="dcp",
            parent_job_id=parent_job_id,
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


class TestConcurrentIngestion:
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
