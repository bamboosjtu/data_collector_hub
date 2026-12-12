"""Execute collection-plan runs in a background thread."""

from __future__ import annotations

import json
import logging
from typing import Any

from src.datahub.core.services.job_types import JobServiceError

logger = logging.getLogger(__name__)


def execute_plan_run(service: Any, run_id: str, plan_name: str, source: str) -> None:
    """Execute a plan run and always persist a terminal state."""
    try:
        _execute_plan_run_impl(service, run_id, plan_name, source)
    except Exception as exc:
        logger.exception("plan %s run %s crashed", plan_name, run_id)
        service._store.update_scheduled_run(run_id, status="failed", error=f"executor crashed: {exc}")


def _execute_plan_run_impl(service: Any, run_id: str, plan_name: str, source: str) -> None:
    """Execute a plan run; errors are caught by the public wrapper."""
    plan = service._store.get_scheduled_plan(plan_name)
    if not plan:
        service._store.update_scheduled_run(run_id, status="failed", error="plan not found during execution")
        return

    config = json.loads(plan["config_json"] or "{}")
    plan_timeout = config.get("wait_timeout_seconds", 3600)
    plan_poll_interval = config.get("poll_interval_seconds", 5)

    run_status = "succeeded"
    run_error = None
    failed = False

    step_rows = service.checked_steps(run_id)
    for step_row in step_rows:
        step_id = step_row["id"]
        command_name = step_row["command_name"]
        params = json.loads(step_row["params_json"] or "{}")
        wait_for_terminal = bool(step_row["wait_for_terminal"])

        # A resumed run must not execute already-completed steps again.
        if step_row["status"] == "succeeded":
            continue

        # If a previous step failed, mark remaining as skipped
        if failed:
            service._store.update_scheduled_run_step(
                step_id, status="skipped", error="previous step failed",
            )
            continue

        # A wait timeout or shutdown does not cancel a producer dispatch.
        job_id = step_row["job_id"]
        if job_id:
            prior = service._store.get_job(job_id)
            if not prior:
                raise RuntimeError(f"cannot reconcile missing job {job_id}")
            if prior["status"] in ("failed", "partial", "cancelled"):
                job_id = None
        service._store.start_scheduled_run_step(step_id, job_id=job_id)
        service._store.update_scheduled_run(run_id, status="running")

        try:
            if not job_id:
                job_result = service._job_service.submit_command(
                    command_name, params, source=source, scheduled_step_id=step_id,
                )
                job_id = job_result.ingestion_job_id
                service._store.update_scheduled_run_step(step_id, job_id=job_id)
        except JobServiceError as exc:
            service._store.update_scheduled_run_step(
                step_id, status="failed", error=exc.message,
                job_id=exc.ingestion_job_id,
            )
            run_status = "failed"
            run_error = f"step {command_name} failed: {exc.message}"
            failed = True
            continue

        # Wait for terminal status if required
        if wait_for_terminal:
            # Step-level timeout overrides plan-level
            step_cfg = config.get("steps", [])
            step_idx = step_row["step_order"]
            step_timeout = plan_timeout
            if step_idx < len(step_cfg):
                step_timeout = step_cfg[step_idx].get("wait_timeout_seconds", plan_timeout)

            step_status, is_timeout = service._wait_for_job_terminal(
                job_id,
                timeout=step_timeout,
                poll_interval=plan_poll_interval,
                heartbeat=lambda: service._store.update_scheduled_run(run_id, status="running"),
            )
            job_detail = service._store.get_job(job_id)
            step_error = job_detail.get("error") if job_detail else None

            if is_timeout:
                timeout_msg = f"wait timeout after {step_timeout}s"
                service._store.update_scheduled_run_step(
                    step_id, status="failed", error=timeout_msg,
                    result_json=json.dumps(job_detail, ensure_ascii=False, default=str) if job_detail else None,
                )
                run_status = "failed"
                run_error = f"step {command_name} {timeout_msg}"
                failed = True
            else:
                service._store.update_scheduled_run_step(
                    step_id, status=step_status, error=step_error,
                    result_json=json.dumps(job_detail, ensure_ascii=False, default=str) if job_detail else None,
                )
                if step_status == "failed":
                    run_status = "failed"
                    run_error = f"step {command_name} failed"
                    failed = True
                elif step_status == "cancelled":
                    run_status = "cancelled"
                    run_error = "shutdown requested"
                    failed = True
                elif step_status == "partial":
                    if run_status == "succeeded":
                        run_status = "partial"
        else:
            # Fire-and-forget: mark succeeded once submitted
            service._store.update_scheduled_run_step(step_id, status="succeeded")

    # Compute next_run_at: only for scheduler-triggered runs on daily plans
    next_run_at = None
    if source == "scheduler" and plan["schedule_type"] == "daily" and plan["schedule_time"]:
        next_run_at = service._compute_next_daily_run(plan)
    elif source != "scheduler" and plan["schedule_type"] == "daily" and plan["schedule_time"]:
        # Manual run: only fill next_run_at if it's currently empty
        current_plan = service._store.get_scheduled_plan(plan_name)
        if current_plan and not current_plan.get("next_run_at"):
            next_run_at = service._compute_next_daily_run(plan)

    final_steps = service.checked_steps(run_id)
    if run_status == "succeeded" and any(step["status"] != "succeeded" for step in final_steps):
        run_status = "failed"
        run_error = "plan has unfinished steps"

    # Finalize run
    service._store.update_scheduled_run(run_id, status=run_status, error=run_error)
    service._store.update_plan_last_run(plan_name, run_id=run_id, status=run_status, next_run_at=next_run_at)

    logger.info("plan %s run %s completed: %s (source=%s)", plan_name, run_id, run_status, source)
