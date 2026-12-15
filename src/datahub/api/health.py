from __future__ import annotations

import logging
from typing import Any

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from src.datahub.core.registry import SchemaRegistry
from src.datahub.core.time_utils import datahub_timezone_name
from src.datahub.plugin_runtime.manifest import PluginLoadFailure
from src.datahub.settings import Settings
from src.datahub.storage.sqlite import DataHubStore

logger = logging.getLogger(__name__)


def build_health_router(
    registry: SchemaRegistry,
    *,
    store: DataHubStore,
    settings: Settings,
    plugin_failures: list[PluginLoadFailure] | None = None,
) -> APIRouter:
    router = APIRouter()
    failures = list(plugin_failures or [])

    @router.get("/health")
    def health() -> dict[str, Any]:
        return {
            "status": "ok",
            "service": "datahub",
            "schema_version": registry.version,
            "timezone": datahub_timezone_name(),
            "time_format": "local-wall-clock",
            "plugins_failed": len(failures),
        }

    @router.get("/health/ready")
    def health_ready(request: Request):
        db_status = "ok"
        try:
            with store.connect() as conn:
                conn.execute("SELECT 1")
        except Exception:
            logger.exception("readiness DB check failed")
            db_status = "error"

        fanout_thread = getattr(request.app.state, "fanout_scheduler_thread", None)
        fanout_status = "running" if fanout_thread is not None and fanout_thread.is_alive() else "unknown"
        poller = getattr(request.app.state, "status_poller_thread", None)
        scheduler = getattr(request.app.state, "collection_scheduler_thread", None)

        payload: dict[str, Any] = {
            "status": "degraded" if db_status == "error" or failures else "ok",
            "db": db_status,
            "tables": len(registry.tables),
            "scheduler_enabled": settings.collection_scheduler_enabled,
            "fanout_scheduler": fanout_status,
            "status_poller": "running" if poller is not None and poller.is_alive() else "unknown",
            "collection_scheduler": "running" if scheduler is not None and scheduler.is_alive() else "unknown",
            "plugins_failed": len(failures),
            "plugin_failures": [
                {"directory": failure.directory, "error": failure.error}
                for failure in failures
            ],
        }
        if settings.dev_mode:
            payload["db_path"] = str(store.db_path)
        if db_status == "error":
            return JSONResponse(status_code=503, content=payload)
        return payload

    @router.get("/")
    def root() -> dict[str, Any]:
        return {"service": "DataHub MVP", "docs": "/docs", "health": "/health"}

    return router
