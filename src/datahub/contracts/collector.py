from __future__ import annotations

from typing import Any, Protocol


class ConnectorClient(Protocol):
    """Transport contract used by JobService and the status poller."""

    def sync(
        self,
        *,
        producer_job_id: str,
        job_type: str,
        params: dict[str, Any],
        callback_url: str,
        callback_headers: dict[str, str] | None = None,
        debug: bool = False,
    ) -> dict[str, Any]: ...

    def get_job_status(self, producer_job_id: str) -> dict[str, Any] | None: ...
