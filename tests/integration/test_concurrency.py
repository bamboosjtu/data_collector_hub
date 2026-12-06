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
