"""Job domain types and internal retry-parameter helpers."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

VALID_SOURCES = frozenset({"cli", "api", "scheduler", "ui_manual", "retry"})
RETRYABLE_STATUSES = frozenset({"failed", "partial", "cancelled"})

_DATAHUB_INTERNAL_KEY = "__datahub"


def strip_internal_params(params: dict[str, Any]) -> dict[str, Any]:
    """Remove __datahub internal key before sending to downloader/plugin."""
    if not params or _DATAHUB_INTERNAL_KEY not in params:
        return params
    return {key: value for key, value in params.items() if key != _DATAHUB_INTERNAL_KEY}


def get_internal_retry_count(params: dict[str, Any]) -> int:
    """Read retry_count from __datahub internal params. Returns 0 if absent."""
    if not params:
        return 0
    internal = params.get(_DATAHUB_INTERNAL_KEY)
    if not isinstance(internal, dict):
        return 0
    return int(internal.get("retry_count", 0))


def bump_internal_retry_meta(
    params: dict[str, Any],
    reason: str,
    last_error: str | None = None,
) -> dict[str, Any]:
    """Increment retry_count and update retry metadata in __datahub.

    External __datahub is always overwritten (prevents user forgery).
    For retry_job, params come from the DB (trusted), so retry_count increments.
    For submit_command, __datahub is stripped first.
    """
    from src.datahub.core.time_utils import datahub_now_text

    params = dict(params) if params else {}
    retry_count = get_internal_retry_count(params) + 1
    params[_DATAHUB_INTERNAL_KEY] = {
        "retry_count": retry_count,
        "last_retry_at": datahub_now_text(),
        "last_retry_reason": reason,
        "last_error": last_error or "",
    }
    return params


class JobServiceError(Exception):
    """Raised when job submission fails due to validation or execution errors."""

    def __init__(self, error_code: str, message: str, ingestion_job_id: str | None = None):
        self.error_code = error_code
        self.message = message
        self.ingestion_job_id = ingestion_job_id
        super().__init__(message)


@dataclass
class JobResult:
    """Result of a job submission."""

    ingestion_job_id: str
    status: str
    downloader_job_id: str | None = None
    message: str | None = None
    original_job_id: str | None = None
    retry_of_job_id: str | None = None
