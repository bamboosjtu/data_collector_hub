from __future__ import annotations

import json
from typing import Any
from urllib import request

from src.datahub.contracts.specs import ConnectorSpec


class ExternalSyncClient:
    def __init__(self, connector: ConnectorSpec):
        self.connector = connector
        self.base_url = connector.base_url.rstrip("/")
        self.timeout_seconds = connector.timeout_seconds

    def sync(self, *, producer_job_id: str, job_type: str, params: dict[str, Any], callback_url: str, callback_headers: dict[str, str] | None = None, debug: bool = False) -> dict[str, Any]:
        sink: dict[str, Any] = {"type": "http_callback", "url": callback_url}
        if callback_headers:
            sink["headers"] = callback_headers
        return self._json(
            "/sync",
            "POST",
            {
                "downloader_job_id": producer_job_id,
                "job_type": job_type,
                "params": params,
                "sink": sink,
                "debug": debug,
            },
        )

    def get_job_status(self, producer_job_id: str) -> dict[str, Any] | None:
        """Poll downloader for job status. Returns status dict or None if not found."""
        try:
            return self._json(f"/sync/jobs/{producer_job_id}", "GET")
        except Exception:
            # Polling treats an unreachable producer as "no update" and retries next tick.
            return None

    def _json(self, path: str, method: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        data = None if payload is None else json.dumps(payload, ensure_ascii=False).encode("utf-8")
        req = request.Request(f"{self.base_url}{path}", data=data, method=method, headers={"Content-Type": "application/json"})
        opener = request.build_opener(request.ProxyHandler({}))
        with opener.open(req, timeout=self.timeout_seconds) as response:
            text = response.read().decode("utf-8")
            return json.loads(text) if text else {}
