"""Tests for the generic CollectionPlanService (plans are plugin-declared)."""

from __future__ import annotations

import json
import time
from unittest.mock import MagicMock

import pytest

from src.datahub.core.registry import SchemaRegistry
from src.datahub.core.services.collection_plan_service import (
    CollectionPlanError,
    CollectionPlanService,
    StartPlanRunResult,
    resolve_plan_params,
)
from src.datahub.core.services.job_service import JobResult, JobService
from src.datahub.core.services.job_types import JobServiceError
from src.datahub.core.specs import PlanSpec
from src.datahub.core.time_utils import datahub_today, datahub_yesterday
from src.datahub.storage.ddl import create_metadata_tables
from src.datahub.storage.sqlite import DataHubStore


def _steps(count: int = 3) -> list[dict]:
    return [
        {"command": f"test_command_{index}", "params": {}, "wait_for_terminal": True}
        for index in range(count)
    ]


def _plan(
    name: str = "test_daily",
    *,
    schedule_type: str = "daily",
    schedule_time: str | None = "02:00",
    enabled: bool = False,
    step_count: int = 3,
) -> PlanSpec:
    return PlanSpec(
        name=name,
        schedule_type=schedule_type,
        schedule_time=schedule_time,
        enabled=enabled,
        config={
            "description": "test plan",
            "wait_timeout_seconds": 60,
            "poll_interval_seconds": 0.01,
            "steps": _steps(step_count),
        },
    )


@pytest.fixture
def db_path(tmp_path):
    return tmp_path / "test_collection_plan.db"


@pytest.fixture
def store(db_path):
    registry = SchemaRegistry(version=1, tables={}, datasets=set(), raw={})
    s = DataHubStore(str(db_path), registry)
    with s.connect() as conn:
        create_metadata_tables(conn)
    return s


@pytest.fixture
def mock_job_service():
    svc = MagicMock(spec=JobService)
    svc.submit_command.return_value = JobResult(
        ingestion_job_id="ing_test_cmd_abc123",
        status="accepted",
        downloader_job_id="job_test_abc123",
    )
    return svc


@pytest.fixture
def plan_service(store, mock_job_service):
    svc = CollectionPlanService(store=store, job_service=mock_job_service, plans=(_plan(),))
    svc._wait_for_job_terminal = MagicMock(return_value=("succeeded", False))
    return svc


def _wait_for_run(store, run_id, timeout=5.0):
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        run = store.get_scheduled_run(run_id)
        if run and run["status"] in ("succeeded", "partial", "failed", "cancelled", "skipped"):
            return run
        time.sleep(0.01)
    return store.get_scheduled_run(run_id)


class TestSeedPlans:
    def test_seed_creates_plan_from_spec(self, plan_service, store):
        plan_service.seed_default_plans()
        plan = store.get_scheduled_plan("test_daily")
        assert plan is not None
        assert plan["enabled"] == 0
        assert plan["schedule_type"] == "daily"
        assert plan["schedule_time"] == "02:00"
        assert len(json.loads(plan["config_json"])["steps"]) == 3

    def test_enable_sets_next_run_and_disable_clears_it(self, plan_service, store):
        plan_service.seed_default_plans()
        enabled = plan_service.set_plan_enabled("test_daily", True)
        assert enabled["enabled"] == 1
        assert enabled["next_run_at"] is not None
        disabled = plan_service.set_plan_enabled("test_daily", False)
        assert disabled["enabled"] == 0
        assert disabled["next_run_at"] is None

    def test_seed_is_idempotent(self, plan_service, store):
        plan_service.seed_default_plans()
        plan_service.seed_default_plans()
        assert len(store.list_scheduled_plans()) == 1

    def test_enabled_flag_is_respected(self, store, mock_job_service):
        svc = CollectionPlanService(
            store=store,
            job_service=mock_job_service,
            plans=(_plan(name="enabled_plan", schedule_type="manual", schedule_time=None, enabled=True),),
        )
        svc.seed_default_plans()
        assert store.get_scheduled_plan("enabled_plan")["enabled"] == 1


class TestAtomicRunCreation:
    def test_second_running_run_is_rejected(self, store):
        assert store.create_scheduled_run_if_no_running(
            run_id="run_1", plan_name="p", trigger_source="api"
        ) is True
        assert store.create_scheduled_run_if_no_running(
            run_id="run_2", plan_name="p", trigger_source="api"
        ) is False
        assert len(store.list_scheduled_runs("p")) == 1


class TestRunPlanNow:
    def test_returns_immediately_and_creates_steps(self, plan_service, store):
        plan_service.seed_default_plans()
        result = plan_service.run_plan_now("test_daily", source="api")
        assert isinstance(result, StartPlanRunResult)
        assert result.status == "running"
        assert result.run_id.startswith("run_test_daily_")
        steps = store.get_scheduled_run_steps(result.run_id)
        assert len(steps) == 3

    def test_background_executes_all_steps(self, plan_service, store, mock_job_service):
        plan_service.seed_default_plans()
        result = plan_service.run_plan_now("test_daily", source="api")
        run = _wait_for_run(store, result.run_id)
        assert run["status"] == "succeeded"
        assert mock_job_service.submit_command.call_count == 3

    def test_source_is_passed_to_submit(self, plan_service, store, mock_job_service):
        plan_service.seed_default_plans()
        result = plan_service.run_plan_now("test_daily", source="scheduler")
        _wait_for_run(store, result.run_id)
        assert all(call.kwargs["source"] == "scheduler" for call in mock_job_service.submit_command.call_args_list)

    def test_unknown_plan_raises(self, plan_service):
        with pytest.raises(CollectionPlanError) as exc_info:
            plan_service.run_plan_now("missing_plan")
        assert exc_info.value.error_code == "plan_not_found"

    def test_overlap_is_rejected(self, plan_service, store):
        plan_service.seed_default_plans()
        store.create_scheduled_run(
            run_id="run_test_daily_existing",
            plan_name="test_daily",
            trigger_source="api",
            status="running",
        )
        with pytest.raises(CollectionPlanError) as exc_info:
            plan_service.run_plan_now("test_daily")
        assert exc_info.value.error_code == "plan_already_running"

    def test_plan_without_steps_is_rejected(self, store, mock_job_service):
        svc = CollectionPlanService(
            store=store,
            job_service=mock_job_service,
            plans=(PlanSpec(name="empty_plan", schedule_type="manual", config={"steps": []}),),
        )
        svc.seed_default_plans()
        with pytest.raises(CollectionPlanError) as exc_info:
            svc.run_plan_now("empty_plan")
        assert exc_info.value.error_code == "plan_empty"


class TestFailureHandling:
    def test_step_failure_marks_remaining_skipped(self, plan_service, store, mock_job_service):
        plan_service.seed_default_plans()
        from src.datahub.core.services.job_service import JobServiceError

        mock_job_service.submit_command.side_effect = [
            JobResult(ingestion_job_id="ing_1", status="accepted"),
            JobServiceError("external_sync_failed", "boom"),
        ]
        result = plan_service.run_plan_now("test_daily", source="api")
        run = _wait_for_run(store, result.run_id)
        steps = store.get_scheduled_run_steps(result.run_id)
        assert run["status"] == "failed"
        assert [step["status"] for step in steps] == ["succeeded", "failed", "skipped"]

    def test_timeout_marks_run_failed(self, plan_service, store):
        plan_service.seed_default_plans()
        plan_service._wait_for_job_terminal = MagicMock(return_value=("failed", True))
        result = plan_service.run_plan_now("test_daily", source="api")
        run = _wait_for_run(store, result.run_id)
        assert run["status"] == "failed"
        assert "wait timeout" in (run["error"] or "")


class TestLongStepHeartbeat:
    def test_wait_calls_heartbeat_each_poll(self):
        store = MagicMock()
        store.get_job.return_value = {"status": "running"}
        svc = CollectionPlanService(store=store, job_service=MagicMock())
        beats = []
        status, is_timeout = svc._wait_for_job_terminal(
            "job_1", timeout=0.03, poll_interval=0.01,
            heartbeat=lambda: beats.append(1),
        )
        assert (status, is_timeout) == ("failed", True)
        assert len(beats) >= 1

    def test_shutdown_returns_cancelled_and_stops_polling(self):
        store = MagicMock()
        store.get_job.return_value = {"status": "running"}
        svc = CollectionPlanService(store=store, job_service=MagicMock())
        svc.shutdown()
        assert svc.shutting_down is True
        assert svc._wait_for_job_terminal("job_1", timeout=10, poll_interval=0.01) == ("cancelled", False)
        assert store.get_job.call_count == 0

    def test_cancelled_step_marks_run_cancelled(self, plan_service, store):
        plan_service.seed_default_plans()
        plan_service._wait_for_job_terminal = MagicMock(return_value=("cancelled", False))
        result = plan_service.run_plan_now("test_daily", source="api")
        run = _wait_for_run(store, result.run_id)
        assert run["status"] == "cancelled"
        assert "shutdown" in (run["error"] or "")

    def test_run_plan_now_rejected_after_shutdown(self, plan_service):
        plan_service.shutdown()
        with pytest.raises(CollectionPlanError) as exc_info:
            plan_service.run_plan_now("test_daily", source="api")
        assert exc_info.value.error_code == "plan_service_stopping"

    def test_resume_skips_completed_steps(self, plan_service, store, mock_job_service):
        plan_service.seed_default_plans()
        submitted = JobResult(ingestion_job_id="job", status="accepted")
        mock_job_service.submit_command.side_effect = [
            submitted, JobServiceError("external_sync_failed", "boom"), submitted, submitted,
        ]
        result = plan_service.run_plan_now("test_daily", source="api")
        assert _wait_for_run(store, result.run_id)["status"] == "failed"
        assert [step["status"] for step in store.get_scheduled_run_steps(result.run_id)] == [
            "succeeded", "failed", "skipped",
        ]
        plan_service.resume_run(result.run_id, source="api")
        resumed = _wait_for_run(store, result.run_id)
        assert resumed["status"] == "succeeded"
        assert [call.args[0] for call in mock_job_service.submit_command.call_args_list] == [
            "test_command_0", "test_command_1", "test_command_1", "test_command_2",
        ]
        steps = store.get_scheduled_run_steps(result.run_id)
        assert [(step["status"], step["error"]) for step in steps] == [("succeeded", None)] * 3

    def test_finished_run_thread_is_removed(self, plan_service, store):
        plan_service.seed_default_plans()
        result = plan_service.run_plan_now("test_daily", source="api")
        _wait_for_run(store, result.run_id)
        deadline = time.monotonic() + 2
        while plan_service._run_threads and time.monotonic() < deadline:
            time.sleep(0.01)
        assert plan_service._run_threads == set()


class TestNextRunAndScheduler:
    def test_compute_next_daily_run(self, plan_service, store):
        plan_service.seed_default_plans()
        plan = store.get_scheduled_plan("test_daily")
        next_run = plan_service._compute_next_daily_run(plan)
        assert next_run.endswith("02:00:00")

    def test_scheduler_skips_manual_plan(self, plan_service, store):
        plan_service.seed_default_plans()
        store.upsert_scheduled_plan(
            plan_name="manual_plan",
            enabled=1,
            schedule_type="manual",
            schedule_time=None,
            timezone="Asia/Shanghai",
            config_json=json.dumps({"steps": _steps(1)}),
        )
        plan_service.scheduler_tick()
        assert store.list_scheduled_runs("manual_plan") == []

    def test_scheduler_triggers_due_daily_plan(self, store, mock_job_service):
        svc = CollectionPlanService(store=store, job_service=mock_job_service, plans=(_plan(enabled=True),))
        svc.seed_default_plans()
        svc._wait_for_job_terminal = MagicMock(return_value=("succeeded", False))
        store.update_plan_next_run("test_daily", "2020-01-01 02:00:00")
        svc.scheduler_tick()
        runs = store.list_scheduled_runs("test_daily")
        assert len(runs) == 1
        assert _wait_for_run(store, runs[0]["run_id"])["status"] == "succeeded"

    def test_mark_stale_runs(self, plan_service, store):
        plan_service.seed_default_plans()
        store.create_scheduled_run(
            run_id="run_stale",
            plan_name="test_daily",
            trigger_source="api",
            status="running",
        )
        with store.connect() as conn:
            conn.execute(
                "UPDATE scheduled_runs SET started_at = '2020-01-01 00:00:00', updated_at = '2020-01-01 00:00:00' WHERE run_id = 'run_stale'"
            )
            conn.commit()
        assert plan_service.mark_stale_runs(stale_seconds=60) == 1
        assert store.get_scheduled_run("run_stale")["status"] == "failed"


class TestResolvePlanParams:
    def test_resolve_today(self):
        assert resolve_plan_params("$today") == datahub_today().isoformat()

    def test_resolve_yesterday(self):
        assert resolve_plan_params("$yesterday") == datahub_yesterday().isoformat()

    def test_resolve_nested(self):
        result = resolve_plan_params({"start": "$today", "items": ["$yesterday", "plain"]})
        assert result["start"] == datahub_today().isoformat()
        assert result["items"][0] == datahub_yesterday().isoformat()
        assert result["items"][1] == "plain"

    def test_non_placeholder_string_unchanged(self):
        assert resolve_plan_params("hello") == "hello"


@pytest.mark.parametrize("index", [0, 1, 2])
def test_run_creation_rolls_back_with_steps(plan_service, store, index):
    import sqlite3
    from contextlib import closing

    plan_service.seed_default_plans()
    with closing(store.connect()) as conn, conn:
        conn.execute(f"""CREATE TRIGGER no_step BEFORE INSERT ON scheduled_run_steps
                        WHEN NEW.step_order={index} BEGIN SELECT RAISE(ABORT, 'interrupted'); END""")
    with pytest.raises(sqlite3.IntegrityError, match="interrupted"):
        plan_service.run_plan_now("test_daily")
    assert not store.list_scheduled_runs()
    assert not store._get_rows("SELECT * FROM scheduled_run_steps", ())


def test_incomplete_legacy_run_cannot_resume(plan_service, store):
    plan_service.seed_default_plans()
    store.create_scheduled_run(run_id="old", plan_name="test_daily", status="failed", trigger_source="api")
    store.create_scheduled_run_step(run_id="old", step_order=0, command_name="test_command_0", params_json="{}")
    with pytest.raises(CollectionPlanError, match="legacy steps"):
        plan_service.resume_run("old")
    assert store.get_scheduled_run("old")["status"] == "failed"


@pytest.mark.parametrize("prior", ["running", "succeeded", "failed"])
def test_resume_reconciles_previous_job(store, mock_job_service, prior):
    svc = CollectionPlanService(store=store, job_service=mock_job_service, plans=(_plan(step_count=1),))
    svc.seed_default_plans()
    store.create_ingestion_job(ingestion_job_id="first", producer_job_id="dl", job_type="test_command_0", params={})
    store.mark_job("first", status=prior)
    mock_job_service.submit_command.return_value = JobResult("first", "accepted")
    svc._wait_for_job_terminal = MagicMock(return_value=("failed", True))
    run_id = svc.run_plan_now("test_daily").run_id
    assert _wait_for_run(store, run_id)["status"] == "failed"
    mock_job_service.submit_command.reset_mock()
    mock_job_service.submit_command.return_value = JobResult("second", "accepted")
    svc._wait_for_job_terminal = MagicMock(return_value=("succeeded", False))
    svc.resume_run(run_id)
    assert _wait_for_run(store, run_id)["status"] == "succeeded"
    assert mock_job_service.submit_command.call_count == int(prior == "failed")
    assert svc.get_run_steps(run_id)[0]["job_id"] == ("second" if prior == "failed" else "first")
    with pytest.raises(CollectionPlanError, match="succeeded"):
        svc.resume_run(run_id)


def test_resume_and_new_run_are_mutually_exclusive(plan_service, store, monkeypatch):
    import threading

    plan_service.seed_default_plans()
    for name in ["a", "b"]:
        assert store.create_scheduled_run_if_no_running(
            run_id=name, plan_name="test_daily", trigger_source="api", steps=[("cmd", "{}", True)],
        )
        store.update_scheduled_run(name, status="failed", error="failed")
    start = MagicMock()
    monkeypatch.setattr(threading.Thread, "start", start)
    plan_service.resume_run("a")
    assert store.get_scheduled_run("a")["finished_at"] is None
    assert store.get_scheduled_run("a")["error"] is None
    for name in ["a", "b"]:
        with pytest.raises(CollectionPlanError):
            plan_service.resume_run(name)
    with pytest.raises(CollectionPlanError):
        plan_service.run_plan_now("test_daily")
    assert start.call_count == 1
    assert [r["run_id"] for r in store.running_scheduled_runs()] == ["a"]


def test_scheduler_seeds_due_time_and_recovers_stale_run_before_overlap(store, mock_job_service):
    from contextlib import closing

    svc = CollectionPlanService(store=store, job_service=mock_job_service, plans=(_plan(enabled=True),))
    svc.seed_default_plans()
    assert svc.get_plan("test_daily")["next_run_at"].endswith("02:00:00")
    store.update_plan_next_run("test_daily", "2000-01-01 02:00:00")
    store.create_scheduled_run(run_id="orphan", plan_name="test_daily", trigger_source="scheduler")
    svc.scheduler_tick()
    assert len(svc.list_runs()) == 1
    with closing(store.connect()) as conn, conn:
        conn.execute("UPDATE scheduled_runs SET updated_at='2000-01-01 00:00:00'")
    svc._wait_for_job_terminal = MagicMock(return_value=("succeeded", False))
    svc.scheduler_tick()
    assert store.get_scheduled_run("orphan")["status"] == "failed"
    new_run, = [r for r in svc.list_runs() if r["run_id"] != "orphan"]
    assert _wait_for_run(store, new_run["run_id"])["status"] == "succeeded"
