"""Collection plan service: manages scheduled plans, runs, and step execution.

All command triggering goes through JobService.submit_command().
run_plan_now is async: it creates the run and kicks off a background thread,
then returns immediately with status="running".
"""

from __future__ import annotations

import json
import logging
import threading
import time
from collections.abc import Callable
from datetime import datetime, timedelta
from typing import Any
from uuid import uuid4
from zoneinfo import ZoneInfo

from src.datahub.contracts.specs import PlanSpec
from src.datahub.core.services.job_service import JobService
from src.datahub.core.services.plan_executor import execute_plan_run
from src.datahub.core.services.plan_types import (
    CollectionPlanError,
    StartPlanRunResult,
    resolve_plan_params,
)
from src.datahub.core.time_utils import datahub_now
from src.datahub.storage.sqlite import DataHubStore

logger = logging.getLogger(__name__)

_TERMINAL_STATUSES = frozenset({"succeeded", "partial", "failed", "cancelled"})


class CollectionPlanService:
    """Service for managing and executing collection plans."""

    def __init__(
        self,
        *,
        store: DataHubStore,
        job_service: JobService,
        plans: tuple[PlanSpec, ...] = (),
    ):
        self._store = store
        self._job_service = job_service
        self._plans = tuple(plans)
        self._shutdown_event = threading.Event()
        self._threads_lock = threading.Lock()
        self._run_threads: set[threading.Thread] = set()

    def shutdown(self, wait_timeout: float = 5.0) -> None:
        """Stop plan waits and wait briefly for tracked run threads."""
        self._shutdown_event.set()
        deadline = time.monotonic() + wait_timeout
        while time.monotonic() < deadline:
            with self._threads_lock:
                threads = list(self._run_threads)
            if not threads:
                return
            remaining = max(0.0, deadline - time.monotonic())
            for thread in threads:
                thread.join(timeout=remaining)
                if time.monotonic() >= deadline:
                    break
            if not any(thread.is_alive() for thread in threads):
                return
            time.sleep(0.05)

    @property
    def shutting_down(self) -> bool:
        return self._shutdown_event.is_set()

    # ── Plan CRUD ────────────────────────────────────────────────

    def seed_default_plans(self) -> None:
        """Seed the plans declared by loaded plugins, without overwriting existing rows."""
        for plan in self._plans:
            current = self._store.get_scheduled_plan(plan.name)
            if current:
                if current["enabled"] and current["schedule_type"] == "daily" and not current["next_run_at"]:
                    self._store.update_plan_next_run(plan.name, self._compute_next_daily_run(current))
                continue
            self._store.upsert_scheduled_plan(
                plan_name=plan.name,
                enabled=1 if plan.enabled else 0,
                schedule_type=plan.schedule_type,
                schedule_time=plan.schedule_time,
                timezone=plan.timezone,
                config_json=json.dumps(plan.config, ensure_ascii=False),
                next_run_at=self._compute_next_daily_run(
                    {"timezone": plan.timezone, "schedule_time": plan.schedule_time},
                ) if plan.enabled and plan.schedule_type == "daily" else None,
            )
            logger.info("seeded plan: %s (%s, enabled=%s)", plan.name, plan.schedule_type, plan.enabled)

    def get_plan(self, plan_name: str) -> dict[str, Any] | None:
        return self._store.get_scheduled_plan(plan_name)

    def set_plan_enabled(self, plan_name: str, enabled: bool) -> dict[str, Any]:
        plan = self._store.get_scheduled_plan(plan_name)
        if plan is None:
            raise CollectionPlanError("plan_not_found", f"plan {plan_name} not found")
        next_run_at = None
        if enabled and plan["schedule_type"] == "daily" and plan["schedule_time"]:
            next_run_at = self._compute_next_daily_run(plan)
        if not self._store.update_plan_enabled(plan_name, enabled, next_run_at):
            raise CollectionPlanError("plan_not_found", f"plan {plan_name} not found")
        updated = self._store.get_scheduled_plan(plan_name)
        return updated or plan

    def list_plans(self) -> list[dict[str, Any]]:
        return self._store.list_scheduled_plans()

    def get_run(self, run_id: str) -> dict[str, Any] | None:
        return self._store.get_scheduled_run(run_id)

    def get_run_steps(self, run_id: str) -> list[dict[str, Any]]:
        return self._store.get_scheduled_run_steps(run_id)

    def list_runs(self, plan_name: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        return self._store.list_scheduled_runs(plan_name, limit)

    # ── Run lifecycle ────────────────────────────────────────────

    def run_plan_now(self, plan_name: str, source: str = "api") -> StartPlanRunResult:
        """Start a plan run immediately (async).

        Creates the run record, creates step records, kicks off a background
        thread to execute steps, and returns immediately with status="running".

        Args:
            plan_name: The plan to execute.
            source: Trigger source — api / cli / scheduler / ui_manual.

        Returns:
            StartPlanRunResult with run_id and status="running".

        Raises:
            CollectionPlanError: If plan not found or already running.
        """
        if self._shutdown_event.is_set():
            raise CollectionPlanError("plan_service_stopping", "collection plan service is shutting down")

        # Clean up stale runs before overlap check
        self.mark_stale_runs()

        plan = self._store.get_scheduled_plan(plan_name)
        if not plan:
            raise CollectionPlanError("plan_not_found", f"plan {plan_name} not found")

        # Prevent overlapping runs
        existing_run = self._store.get_running_plan_run(plan_name)
        if existing_run:
            raise CollectionPlanError(
                "plan_already_running",
                f"plan {plan_name} already has a running run: {existing_run['run_id']}",
            )

        config = json.loads(plan["config_json"] or "{}")
        steps = config.get("steps", [])
        if not steps:
            raise CollectionPlanError("plan_empty", f"plan {plan_name} has no steps")

        resolved = [
            (step["command"], json.dumps(resolve_plan_params(step.get("params", {})), ensure_ascii=False),
             bool(step.get("wait_for_terminal", True)))
            for step in steps
        ]
        # Admit the run and materialize its full step list in one transaction.
        run_id = f"run_{plan_name}_{uuid4().hex[:12]}"
        if not self._store.create_scheduled_run_if_no_running(
            run_id=run_id,
            plan_name=plan_name,
            trigger_source=source,
            steps=resolved,
        ):
            raise CollectionPlanError(
                "plan_already_running",
                f"plan {plan_name} already has a running run",
            )

        # Kick off background execution
        thread = threading.Thread(
            target=self._execute_run,
            args=(run_id, plan_name, source),
            daemon=True,
            name=f"hub-plan-run-{run_id[:20]}",
        )
        with self._threads_lock:
            self._run_threads.add(thread)
        thread.start()

        logger.info("plan %s run %s started (source=%s)", plan_name, run_id, source)
        return StartPlanRunResult(run_id=run_id, status="running")

    def resume_run(self, run_id: str, source: str = "api") -> StartPlanRunResult:
        """Resume a failed/cancelled run, skipping already-completed steps."""
        if self._shutdown_event.is_set():
            raise CollectionPlanError("plan_service_stopping", "collection plan service is shutting down")
        self.mark_stale_runs()
        run = self._store.get_scheduled_run(run_id)
        if not run:
            raise CollectionPlanError("run_not_found", f"run {run_id} not found")
        if run["status"] == "running":
            raise CollectionPlanError("run_already_running", f"run {run_id} is already running")
        if run["status"] not in ("failed", "cancelled", "partial"):
            raise CollectionPlanError("run_not_resumable", f"run {run_id} is {run['status']}")
        steps = self.checked_steps(run_id)
        if not self._store.resume_scheduled_run(run_id, len(steps)):
            raise CollectionPlanError("plan_already_running", "plan is running or run status changed")
        thread = threading.Thread(
            target=self._execute_run,
            args=(run_id, run["plan_name"], source),
            daemon=True,
            name=f"hub-plan-resume-{run_id[:16]}",
        )
        with self._threads_lock:
            self._run_threads.add(thread)
        thread.start()
        return StartPlanRunResult(run_id=run_id, status="running")

    def checked_steps(self, run_id: str) -> list[dict[str, Any]]:
        run = self._store.get_scheduled_run(run_id)
        steps = self._store.get_scheduled_run_steps(run_id)
        if not steps:
            raise CollectionPlanError("run_empty", f"run {run_id} has no steps")
        expected = run["expected_steps"]
        if expected is None:  # Runs created before atomic step materialization.
            plan = self._store.get_scheduled_plan(run["plan_name"])
            configured = json.loads(plan["config_json"]).get("steps", []) if plan else []
            if [s["command_name"] for s in steps] != [s["command"] for s in configured]:
                raise CollectionPlanError("run_incomplete", "legacy steps do not match plan")
            expected = len(configured)
        if len(steps) != expected or any(s["step_order"] != i for i, s in enumerate(steps)):
            raise CollectionPlanError("run_incomplete", f"run {run_id} has missing or duplicate steps")
        return steps

    def _execute_run(self, run_id: str, plan_name: str, source: str) -> None:
        try:
            execute_plan_run(self, run_id, plan_name, source)
        finally:
            with self._threads_lock:
                self._run_threads.discard(threading.current_thread())

    def _compute_next_daily_run(self, plan: dict[str, Any]) -> str:
        """Compute the next daily run time for a plan.

        Uses: next_dt = today at schedule_time; if next_dt <= now, add 1 day.
        """
        tz = ZoneInfo(plan.get("timezone", "Asia/Shanghai"))
        now_tz = datahub_now().astimezone(tz)
        hour, minute = (int(x) for x in plan["schedule_time"].split(":"))
        next_dt = now_tz.replace(hour=hour, minute=minute, second=0, microsecond=0)
        if next_dt <= now_tz:
            next_dt += timedelta(days=1)
        return next_dt.strftime("%Y-%m-%d %H:%M:%S")

    # ── Scheduler tick ───────────────────────────────────────────

    def scheduler_tick(self) -> None:
        """Check enabled plans and trigger runs that are due.

        Called periodically by the collection scheduler background thread.
        Non-blocking: only calls run_plan_now which starts a background thread.
        Manual plans are skipped — they can only be triggered via run-now.
        """
        self.mark_stale_runs()
        plans = self._store.list_scheduled_plans()

        for plan in plans:
            if not plan["enabled"]:
                continue
            # Manual plans are never auto-triggered by scheduler
            if plan["schedule_type"] == "manual":
                continue
            if not plan["next_run_at"]:
                continue
            plan_tz = ZoneInfo(plan.get("timezone") or "Asia/Shanghai")
            plan_now = datetime.now(plan_tz).strftime("%Y-%m-%d %H:%M:%S")
            if plan["next_run_at"] > plan_now:
                continue

            # Check for overlapping run (mark_stale_runs called inside run_plan_now)
            existing = self._store.get_running_plan_run(plan["plan_name"])
            if existing:
                logger.debug("scheduler: plan %s already running (%s), skipping", plan["plan_name"], existing["run_id"])
                continue

            try:
                logger.info("scheduler: triggering plan %s (scheduled at %s)", plan["plan_name"], plan["next_run_at"])
                self.run_plan_now(plan["plan_name"], source="scheduler")
            except CollectionPlanError as exc:
                logger.error("scheduler: plan %s tick failed: %s", plan["plan_name"], exc.message)
            except Exception as exc:
                logger.error("scheduler: plan %s tick error: %s", plan["plan_name"], exc, exc_info=True)

    # ── Helpers ──────────────────────────────────────────────────

    def _wait_for_job_terminal(
        self,
        ingestion_job_id: str,
        timeout: float = 3600,
        poll_interval: float = 5.0,
        heartbeat: Callable[[], None] | None = None,
    ) -> tuple[str, bool]:
        """Poll until an ingestion_job reaches terminal status.

        Calls ``heartbeat`` on every poll so the scheduled run does not look
        stale during a long step. Returns ("cancelled", False) when the app is
        shutting down.

        Returns:
            (status, is_timeout): status is the job status string;
            is_timeout is True if the poll loop exhausted the timeout.
        """
        start = time.monotonic()
        while time.monotonic() - start < timeout:
            if self._shutdown_event.is_set():
                return "cancelled", False
            if heartbeat is not None:
                heartbeat()
            job = self._store.get_job(ingestion_job_id)
            if job and job["status"] in _TERMINAL_STATUSES:
                return job["status"], False
            if self._shutdown_event.wait(poll_interval):
                return "cancelled", False
        return "failed", True

    def mark_stale_runs(self, stale_seconds: int = 32400) -> int:
        """Mark running scheduled_runs as failed if their heartbeat is too old.

        Active executors refresh scheduled_runs.updated_at per step, so this is a
        crash-recovery path rather than a wall-clock cap. Default stale_seconds
        is 32400 (9 hours); per-plan timeout can extend the cutoff.
        """
        runs = self._store.running_scheduled_runs()
        marked = 0
        for run in runs:
            if run["status"] != "running":
                continue
            # Determine per-plan stale cutoff
            plan_name = run.get("plan_name", "")
            plan = self._store.get_scheduled_plan(plan_name) if plan_name else None
            plan_stale = stale_seconds
            if plan:
                config = json.loads(plan.get("config_json") or "{}")
                plan_timeout = config.get("wait_timeout_seconds", 0)
                if plan_timeout:
                    plan_stale = max(stale_seconds, plan_timeout + 3600)

            cutoff = (datahub_now() - timedelta(seconds=plan_stale)).strftime("%Y-%m-%d %H:%M:%S")
            heartbeat = run.get("updated_at") or run.get("started_at")
            if heartbeat and heartbeat < cutoff:
                marked += int(self._store.expire_scheduled_run(run["run_id"], cutoff))
        if marked:
            logger.info("marked %d stale scheduled_runs as failed", marked)
        return marked
