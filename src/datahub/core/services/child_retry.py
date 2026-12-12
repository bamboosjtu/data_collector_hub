"""Request fan-out retries. Only the scheduler dispatches queued items."""

from __future__ import annotations

from typing import Any

from src.datahub.core.services.job_types import VALID_SOURCES, JobServiceError
from src.datahub.storage.sqlite import DataHubStore


def retry_failed_children(
    store: DataHubStore, parent_job_id: str, item_indexes: list[int] | None, *, source: str = "retry",
) -> dict[str, Any]:
    if source not in VALID_SOURCES:
        raise JobServiceError("invalid_source", f"invalid retry source {source}")
    queued, skipped = store.queue_fanout_retries(parent_job_id, item_indexes, source)
    if not queued:
        if skipped:
            raise JobServiceError("no_retry_submitted", "no eligible child jobs")
        raise JobServiceError("no_failed_children", f"no failed/skipped children for {parent_job_id}")
    return {
        "parent_job_id": parent_job_id,
        "queued": len(queued),
        "submitted": 0,
        "skipped": len(skipped),
        "items": queued,
        "skipped_items": skipped,
    }
