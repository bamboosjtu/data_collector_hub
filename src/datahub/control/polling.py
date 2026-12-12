from __future__ import annotations

import json
import logging
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from typing import Any, Protocol

from src.datahub.contracts.collector import ConnectorClient
from src.datahub.control.job_state import SUBMISSION_UNCONFIRMED, observed_status
from src.datahub.core.time_utils import datahub_now


class PollingRepository(Protocol):
    def list_pollable_jobs(self, limit: int) -> list[dict[str, Any]]: ...
    def list_active_job_parents(self) -> list[dict[str, Any]]: ...
    def list_child_job_statuses(self, parent_id: str) -> list[dict[str, Any]]: ...
    def has_fanout_run(self, parent_job_id: str) -> bool: ...

    def mark_job(
        self,
        ingestion_job_id: str,
        *,
        status: str,
        producer_status: dict[str, Any] | None = None,
        result: dict[str, Any] | None = None,
        error: str | None = None,
        expected_statuses: tuple[str, ...] | None = None,
        expected_producer_job_id: str | None = None,
        stale_before: str | None = None,
    ) -> bool: ...


logger = logging.getLogger(__name__)

# Map downloader status -> Hub status
_DOWNLOADER_STATUS_MAP = {
    "accepted": "accepted",
    "running": "running",
    "delivering": "delivering",
    "succeeded": "succeeded",
    "partial": "partial",
    "failed": "failed",
    "cancelled": "cancelled",
}

# Terminal states — no further polling needed
_TERMINAL_STATUSES = frozenset({"succeeded", "partial", "failed", "cancelled"})

# Default stale threshold: 30 minutes
_DEFAULT_STALE_THRESHOLD_SECONDS = 1800


def _extract_producer_result(dl_status: dict[str, Any]) -> dict[str, Any]:
    """Extract relevant fields from downloader job status for Hub result_json."""
    return {
        "collect_total": dl_status.get("collect_total"),
        "collect_done": dl_status.get("collect_done"),
        "collect_failed": dl_status.get("collect_failed"),
        "row_count": dl_status.get("row_count"),
        "message_count": dl_status.get("message_count"),
        "outbox_delivered": dl_status.get("outbox_delivered"),
        "outbox_failed": dl_status.get("outbox_failed"),
        "current_message": dl_status.get("current_message"),
    }


def poll_downloader_jobs(
    store: PollingRepository,
    trigger_clients: dict[str, ConnectorClient],
    *,
    max_polls: int = 500,
    stale_threshold_seconds: int = _DEFAULT_STALE_THRESHOLD_SECONDS,
    poll_workers: int = 4,
) -> dict[str, int]:
    """Poll downloader for non-terminal downloader_sync jobs and sync status.

    Returns summary: {"polled": N, "updated": N, "failed": N, "stale": N}
    """
    summary = {"polled": 0, "updated": 0, "failed": 0, "stale": 0}

    rows = store.list_pollable_jobs(max_polls)

    def fetch(row):
        plugin_id = row["plugin_id"]
        client = trigger_clients.get(plugin_id) if plugin_id else None
        if client is None:
            return row, None
        try:
            return row, client.get_job_status(row["downloader_job_id"])
        except Exception:
            logger.exception("producer status check failed for %s", row["ingestion_job_id"])
            return row, None

    if rows:
        with ThreadPoolExecutor(max_workers=max(1, min(poll_workers, len(rows)))) as pool:
            polled_rows = list(pool.map(fetch, rows))
    else:
        polled_rows = []

    for row, dl_status in polled_rows:
        job_id = row["ingestion_job_id"]
        dl_job_id = row["downloader_job_id"]
        current_status = row["status"]

        if dl_status is None:
            continue

        summary["polled"] += 1
        dl_raw_status = dl_status.get("status", "")
        mapped_status = _DOWNLOADER_STATUS_MAP.get(dl_raw_status)
        if not mapped_status:
            continue
        mapped_status = observed_status(mapped_status, dl_status.get("sealed_message_count"), row["message_received"] or 0)
        if current_status == "delivering":
            if mapped_status in ("accepted", "running"):
                continue
            # Persist the first seal even when the producer was already delivering.
            # A repeated seal is not progress and must not renew the deadline.
            prior = json.loads(row["producer_status_json"] or "{}")
            if (prior.get("status") in ("succeeded", "partial")
                    and type(prior.get("sealed_message_count")) is int
                    and prior["sealed_message_count"] > (row["message_received"] or 0)
                    and mapped_status not in ("failed", "cancelled")):
                continue
        if current_status == "running" and mapped_status == "accepted":
            continue

        if mapped_status and mapped_status != current_status:
            error = None
            if mapped_status in ("failed", "partial"):
                error = dl_status.get("current_message") or dl_status.get("error") or None
            producer_result = _extract_producer_result(dl_status)
            if not store.mark_job(
                job_id, status=mapped_status, producer_status=dl_status, result=producer_result,
                error=error, expected_producer_job_id=dl_job_id, expected_statuses=(current_status,),
            ):
                continue
            summary["updated"] += 1
            if mapped_status == "failed":
                summary["failed"] += 1
                logger.warning("downloader job %s -> failed: %s", dl_job_id, error)
        elif mapped_status and mapped_status == current_status:
            # Status unchanged — update producer_status_json anyway
            producer_result = _extract_producer_result(dl_status)
            store.mark_job(
                job_id, status=current_status, producer_status=dl_status, result=producer_result,
                expected_producer_job_id=dl_job_id, expected_statuses=(current_status,),
            )

    stale_cutoff = (datahub_now() - timedelta(seconds=stale_threshold_seconds)).strftime("%Y-%m-%d %H:%M:%S")
    # Never expire an attempt that did not get a turn in this poll cycle.
    for row, _ in polled_rows:
        if (row["updated_at"] or row["started_at"] or "") >= stale_cutoff:
            continue
        error = "job stale: no status update within threshold"
        if row["status"] == "triggering":
            error = SUBMISSION_UNCONFIRMED
        changed = store.mark_job(
            row["ingestion_job_id"],
            status="failed",
            error=error,
            expected_statuses=(row["status"],),
            expected_producer_job_id=row["downloader_job_id"],
            stale_before=stale_cutoff,
        )
        summary["stale"] += int(changed)

    # Aggregate parent job status from children
    _aggregate_parent_jobs(store)

    return summary


def _aggregate_parent_jobs(store: PollingRepository) -> None:
    """Update parent job status based on child job statuses.

    Skips parents that have a fanout_runs row — the fan-out scheduler
    owns those parents' final status.
    Also skips parents with fan_out_in_progress=True (legacy).
    """
    parents = store.list_active_job_parents()

    for parent_row in parents:
        parent_id = parent_row["ingestion_job_id"]

        # Skip parents managed by the fan-out scheduler
        if store.has_fanout_run(parent_id):
            continue

        # Skip parents that are still in the process of creating children (legacy)
        result_json_str = parent_row["result_json"]
        if result_json_str:
            try:
                rj = json.loads(result_json_str) if isinstance(result_json_str, str) else result_json_str
                if rj.get("fan_out_in_progress"):
                    continue
            except (json.JSONDecodeError, TypeError):
                pass
        children = store.list_child_job_statuses(parent_id)

        if not children:
            continue

        total = len(children)
        terminal = [c for c in children if c["status"] in _TERMINAL_STATUSES]
        if len(terminal) < total:
            # Not all children are terminal yet — parent stays running
            continue

        succeeded = sum(1 for c in terminal if c["status"] == "succeeded")
        failed = sum(1 for c in terminal if c["status"] == "failed")
        partial = sum(1 for c in terminal if c["status"] == "partial")
        cancelled = sum(1 for c in terminal if c["status"] == "cancelled")

        if succeeded == 0 and failed == 0 and partial == 0 and cancelled > 0:
            parent_status = "cancelled"
        elif failed == 0 and partial == 0 and cancelled == 0:
            parent_status = "succeeded"
        elif succeeded == 0:
            parent_status = "failed"
        else:
            parent_status = "partial"

        errors = [c["error"] for c in terminal if c["error"]]
        error_msg = "; ".join(errors[:3]) if errors else None
        result = {"total": total, "succeeded": succeeded, "failed": failed, "partial": partial}
        store.mark_job(parent_id, status=parent_status, result=result, error=error_msg)
