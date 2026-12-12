"""Fan-out scheduler: advances running fanout_runs by submitting child jobs.

Each tick:
1. Claim running fanout_run leases
2. Recover stale submitting items
3. Sync submitted child terminal states from ingestion_jobs
4. Compute stats and consecutive failures
5. Circuit-break: skip pending items if threshold reached
6. Submit new child jobs within capacity and cooldown
7. Close fanout_run when all items are terminal
"""

from __future__ import annotations

import json
import logging
import os
import threading
from datetime import datetime
from typing import Any
from uuid import uuid4

from src.datahub.control.job_state import SUBMISSION_UNCONFIRMED, FanoutClaim
from src.datahub.core.time_utils import datahub_now_text

logger = logging.getLogger(__name__)

_TERMINAL_STATUSES = frozenset({"succeeded", "partial", "failed", "cancelled"})

_GENERIC_TRANSIENT_KEYWORDS = (
    "recoverable",
    "timeout",
    "etimedout",
    "econnreset",
)

_MAX_TRANSIENT_RETRIES = 2


def _transient_keywords_for_run(plugins, run) -> tuple[str, ...]:
    """Use only the owning plugin's declared transient keywords."""
    plugin_id = run.get("plugin_id")
    for plugin in plugins:
        if plugin.name == plugin_id:
            return tuple(plugin.transient_error_keywords)
    return ()


def _is_transient_child_failure(child_job: dict[str, Any], extra_keywords: tuple[str, ...] = ()) -> bool:
    """Check if a failed child job matches a generic or plugin-declared transient error."""
    texts: list[str] = []
    for key in ("error", "producer_status_json", "result_json"):
        val = child_job.get(key)
        if val:
            texts.append(str(val))
    combined = " ".join(texts).lower()
    return any(kw in combined for kw in _GENERIC_TRANSIENT_KEYWORDS + tuple(extra_keywords))


def _is_child_failed(child_job: dict[str, Any] | None) -> bool:
    """Generic child failure policy (no data-source-specific string matching)."""
    if child_job is None:
        return True
    if child_job.get("status") in ("failed", "cancelled"):
        return True
    if child_job.get("error"):
        return True
    if child_job.get("status") == "partial":
        return not bool(child_job.get("row_count") or child_job.get("message_received"))
    return False


def _is_child_non_success(child_job: dict[str, Any]) -> bool:
    """Check if a child job is in a non-success terminal state (failed/partial/cancelled)."""
    return child_job.get("status") in ("failed", "partial", "cancelled")


def _get_child_retry_count(child_job: dict[str, Any]) -> int:
    """Read retry_count from child job's __datahub internal params."""
    import json
    try:
        params = json.loads(child_job.get("params_json") or "{}")
        internal = params.get("__datahub")
        if isinstance(internal, dict):
            return int(internal.get("retry_count", 0))
    except (json.JSONDecodeError, TypeError, ValueError):
        pass
    return 0


def _build_job_service(store, trigger_clients, plugins, callback_base_url, callback_headers):
    from src.datahub.core.services.job_service import JobService

    return JobService(
        store=store,
        plugins=plugins,
        trigger_clients=trigger_clients,
        callback_base_url=callback_base_url,
        callback_headers=callback_headers,
    )


def start_fanout_scheduler(
    store,
    trigger_clients,
    plugins,
    *,
    callback_base_url: str,
    callback_headers: dict[str, str] | None,
    tick_interval: float = 3.0,
    job_service=None,
) -> tuple[threading.Event, threading.Thread]:
    """Start the fan-out scheduler background thread. Returns (shutdown event, thread)."""
    scheduler_id = f"hub-{os.getpid()}-{uuid4().hex[:8]}"
    shutdown = threading.Event()

    def loop():
        while not shutdown.is_set():
            try:
                fanout_scheduler_tick(
                    store,
                    trigger_clients,
                    plugins,
                    callback_base_url=callback_base_url,
                    callback_headers=callback_headers,
                    scheduler_id=scheduler_id,
                    job_service=job_service,
                )
            except Exception as exc:
                logger.error("fanout scheduler tick error: %s", exc, exc_info=True)
            shutdown.wait(tick_interval)

    thread = threading.Thread(target=loop, name="hub-fanout-scheduler", daemon=True)
    thread.start()
    return shutdown, thread


def fanout_scheduler_tick(
    store,
    trigger_clients,
    plugins,
    *,
    callback_base_url: str,
    callback_headers: dict[str, str] | None,
    scheduler_id: str,
    job_service=None,
) -> None:
    """Advance all running fanout_runs."""
    if job_service is None:
        job_service = _build_job_service(store, trigger_clients, plugins, callback_base_url, callback_headers)
    runs = store.get_running_fanout_runs(limit=50)
    for run in runs:
        try:
            _advance_fanout_run(
                store,
                trigger_clients,
                plugins,
                run,
                callback_base_url=callback_base_url,
                callback_headers=callback_headers,
                scheduler_id=scheduler_id,
                job_service=job_service,
            )
        except Exception as exc:
            logger.error("fanout scheduler error for %s: %s", run["parent_job_id"], exc, exc_info=True)


def _inplace_retry_child(store, item, child_job) -> None:
    """Return to the normal capacity/cooldown path and keep the same child job."""
    if not child_job.get("trigger_key"):
        store.update_fanout_item_terminal(item["id"], status="failed", error=child_job.get("error"))
        return
    store.retry_fanout_item(item["id"], error=child_job.get("error") or "non-success", delay_seconds=0)


def _advance_fanout_run(
    store,
    trigger_clients,
    plugins,
    run,
    *,
    callback_base_url: str,
    callback_headers: dict[str, str] | None,
    scheduler_id: str,
    job_service=None,
) -> None:
    """Advance one fanout run, batching terminal item writes per tick."""
    store.begin_fanout_tick()
    try:
        _advance_fanout_run_body(
            store,
            trigger_clients,
            plugins,
            run,
            callback_base_url=callback_base_url,
            callback_headers=callback_headers,
            scheduler_id=scheduler_id,
            job_service=job_service,
        )
    finally:
        store.flush_fanout_tick()


def _advance_fanout_run_body(
    store,
    trigger_clients,
    plugins,
    run,
    *,
    callback_base_url: str,
    callback_headers: dict[str, str] | None,
    scheduler_id: str,
    job_service=None,
) -> None:
    if job_service is None:
        job_service = _build_job_service(store, trigger_clients, plugins, callback_base_url, callback_headers)
    parent_job_id = run["parent_job_id"]
    transient_keywords = _transient_keywords_for_run(plugins, run)

    # Claim lease
    if not store.claim_fanout_run(parent_job_id, scheduler_id, lease_seconds=30):
        return

    # 1. Recover stale submitting items
    reset_count = store.reset_stale_submitting_items(parent_job_id, stale_seconds=120)
    if reset_count:
        logger.info("fanout %s: reset %d stale submitting items", parent_job_id, reset_count)

    # 2. Sync submitted child terminal states from ingestion_jobs
    submitted_items = store.list_submitted_fanout_items(parent_job_id)
    child_jobs = store.get_jobs([item["child_job_id"] for item in submitted_items])
    if not isinstance(child_jobs, dict):
        child_jobs = {}
    for item in submitted_items:
        child_job = child_jobs.get(item["child_job_id"]) or store.get_job(item["child_job_id"])
        if child_job and child_job["status"] in _TERMINAL_STATUSES:
            failed = _is_child_failed(child_job)
            if run["circuit_opened"] and failed:
                store.update_fanout_item_terminal(item["id"], status="failed", error=child_job.get("error"))
            elif child_job.get("error") == SUBMISSION_UNCONFIRMED:
                store.update_fanout_item_terminal(item["id"], status="failed", error=SUBMISSION_UNCONFIRMED)
            elif failed:
                child_retry_count = _get_child_retry_count(child_job)

                # Transient failure: retry with backoff (up to _MAX_TRANSIENT_RETRIES)
                if _is_transient_child_failure(child_job, transient_keywords) and item.get("retry_count", 0) < _MAX_TRANSIENT_RETRIES:
                    retry_count = item.get("retry_count", 0)
                    delay_seconds = 3 * (2 ** retry_count)
                    error_summary = (child_job.get("error") or "transient failure")[:200]
                    logger.info(
                        "fanout %s: transient child failure, retrying item %s after %ds "
                        "(retry_count=%d, child_job_id=%s, error=%s)",
                        parent_job_id, item["id"], delay_seconds,
                        retry_count, item["child_job_id"], error_summary,
                    )
                    store.retry_fanout_item(
                        item["id"],
                        error=child_job.get("error") or "transient failure",
                        delay_seconds=delay_seconds,
                    )
                # Non-success auto-retry: in-place retry once (retry_count < 1)
                elif _is_child_non_success(child_job) and child_retry_count < 1 and item.get("retry_count", 0) < 1:
                    logger.info(
                        "fanout %s: auto-retrying child %s in-place (child_retry_count=%d, status=%s)",
                        parent_job_id, item["child_job_id"], child_retry_count, child_job["status"],
                    )
                    try:
                        _inplace_retry_child(store, item, child_job)
                    except Exception as exc:
                        logger.exception(
                            "fanout %s: inplace retry failed for child %s, marking item failed",
                            parent_job_id, item["child_job_id"],
                        )
                        store.update_fanout_item_terminal(
                            item["id"],
                            status="failed",
                            error=f"inplace_retry_failed: {exc}",
                        )
                else:
                    store.update_fanout_item_terminal(
                        item["id"],
                        status="failed",
                        error=child_job.get("error"),
                    )
            else:
                store.update_fanout_item_terminal(
                    item["id"],
                    status="succeeded",
                )

    # Flush terminal item updates before stats must observe them; open a fresh
    # batch for any later submit-failure updates in this tick.
    store.flush_fanout_tick()
    store.begin_fanout_tick()

    # 3. Compute stats and consecutive failures
    stats = store.get_fanout_stats(parent_job_id)
    consecutive_failures = store.get_consecutive_failures(parent_job_id)
    store.update_fanout_run_consecutive(parent_job_id, consecutive_failures)

    # 4. Circuit breaker
    run = store.get_fanout_run(parent_job_id)
    if not run["circuit_opened"] and consecutive_failures >= run["consecutive_failure_threshold"]:
        logger.error("fanout %s: circuit breaker opened after %d consecutive failures (threshold=%d)",
                     parent_job_id, consecutive_failures, run["consecutive_failure_threshold"])
        store.mark_fanout_circuit_open(parent_job_id)
    if run["circuit_opened"] or consecutive_failures >= run["consecutive_failure_threshold"]:
        store.skip_pending_fanout_items(parent_job_id)
        stats = store.get_fanout_stats(parent_job_id)
        run = store.get_fanout_run(parent_job_id)

    # 5. Close if no pending/submitting/submitted work remains
    if stats["pending"] == 0 and stats["submitting"] == 0 and stats["submitted"] == 0:
        _close_fanout_parent(store, parent_job_id, stats, run, scheduler_id=scheduler_id)
        return

    # 6. If circuit is open, wait for submitted items to drain
    run = store.get_fanout_run(parent_job_id)
    if run["circuit_opened"]:
        return

    # 7. Submit new child jobs within capacity and cooldown
    capacity = run["max_concurrency"] - stats["submitted"] - stats["submitting"]
    while capacity > 0:
        if not _cooldown_elapsed(run["last_submit_at"], run["cooldown_seconds"]):
            break

        item = store.claim_next_pending_fanout_item(parent_job_id, scheduler_id)
        if item is None:
            break
        claim = FanoutClaim(item["id"], item["claimed_by"], item["claimed_at"])

        try:
            _submit_claimed_item(
                store,
                job_service,
                run,
                item,
                claim,
            )
        except Exception as exc:
            logger.exception("fanout %s: submit item %s failed", parent_job_id, item.get("id"))
            store.update_fanout_item_terminal(
                item["id"], status="failed", error=str(exc),
                expected_claim=claim,
            )
        store.update_fanout_run_submit(parent_job_id, datahub_now_text())
        run = store.get_fanout_run(parent_job_id)
        capacity -= 1


def _cooldown_elapsed(last_submit_at: str | None, cooldown_seconds: float) -> bool:
    """Check if enough time has elapsed since last submission.

    Both stored timestamps and datahub_now() are Beijing time text.
    strptime produces a naive datetime; compare as naive to avoid tz mismatch.
    """
    if not last_submit_at or cooldown_seconds <= 0:
        return True
    try:
        last_dt = datetime.strptime(last_submit_at, "%Y-%m-%d %H:%M:%S")
        # Use naive now (same Beijing time, just without tzinfo) for comparison
        now_naive = datetime.strptime(datahub_now_text(), "%Y-%m-%d %H:%M:%S")
        elapsed = (now_naive - last_dt).total_seconds()
        return elapsed >= cooldown_seconds
    except (ValueError, TypeError):
        return True


def _submit_claimed_item(store, job_service, run, item, claim: FanoutClaim) -> None:
    """Submit a claimed fanout_item through the unified JobService."""
    from src.datahub.core.services.job_service import JobServiceError

    child_command = run["child_command"]
    params = json.loads(item["params_json"])
    try:
        if item.get("child_job_id"):
            job_service.retry_job(
                item["child_job_id"], source=item.get("retry_source") or "retry",
                reason="manual" if item.get("error") is None else "auto_non_success", fanout_claim=claim,
            )
            return
        job_service.submit_command(
            child_command,
            params,
            source=item.get("retry_source") or "scheduler",
            parent_job_id=run["parent_job_id"],
            fanout_claim=claim,
        )
    except JobServiceError as exc:
        if exc.error_code != "fanout_claim_lost" and not exc.ingestion_job_id:
            store.update_fanout_item_terminal(item["id"], status="failed", error=exc.message, expected_claim=claim)


def _close_fanout_parent(
    store, parent_job_id: str, stats: dict[str, int], run: dict[str, Any], *, scheduler_id: str | None = None,
) -> None:
    """Close a fanout_run and mark the parent ingestion_job."""
    succeeded = stats.get("succeeded", 0)
    failed = stats.get("failed", 0)
    skipped = stats.get("skipped", 0)

    # Determine parent status
    if succeeded > 0 and failed == 0 and skipped == 0:
        run_status = "succeeded"
    elif succeeded > 0:
        run_status = "partial"
    else:
        run_status = "failed"

    result = {
        "total": run["total"],
        "succeeded": succeeded,
        "failed": failed,
        "skipped": skipped,
        "circuit_opened": bool(run["circuit_opened"]),
        "consecutive_failure_threshold": run["consecutive_failure_threshold"],
        "max_concurrency": run["max_concurrency"],
    }

    error_msg = None
    if run["circuit_opened"]:
        error_msg = f"circuit breaker opened: {run['consecutive_failure_threshold']} consecutive failures"
    elif failed > 0 and succeeded == 0:
        error_msg = f"all {failed} child jobs failed"

    if not store.close_fanout_run(
        parent_job_id, status=run_status, result=result, error=error_msg, lease_owner=scheduler_id,
    ):
        return

    logger.info("fanout %s closed: %s (succeeded=%d, failed=%d, skipped=%d)",
                parent_job_id, run_status, succeeded, failed, skipped)
