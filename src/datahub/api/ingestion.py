from __future__ import annotations

import asyncio
import json
import logging
import threading
from concurrent.futures import Executor
from typing import Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from pydantic import BaseModel, Field

from src.datahub.contracts.collector import ConnectorClient
from src.datahub.contracts.specs import PluginSpec
from src.datahub.core.services.job_service import JobService, JobServiceError
from src.datahub.ingestion.models import TableBatchPayload
from src.datahub.ingestion.service import IngestionService
from src.datahub.settings import Settings
from src.datahub.storage.sqlite import DataHubStore

from .auth import require_scope

logger = logging.getLogger(__name__)


_ERROR_STATUS_MAP: dict[str, int] = {
    "unknown_command": 422,
    "command_disabled": 422,
    "missing_required_param": 422,
    "invalid_trigger": 422,
    "invalid_source": 422,
    "no_connector": 502,
    "external_sync_failed": 502,
    "plugin_handler_failed": 500,
    "job_not_found": 404,
    "no_command": 422,
    "job_not_retryable": 409,
    "fanout_retry_required": 409,
    "retry_already_started": 409,
    "not_fanout_parent": 404,
    "no_failed_children": 409,
    "no_retry_submitted": 409,
}

_MAX_BATCH_BYTES = 64 * 1024 * 1024

_MESSAGE_FIELDS = (
    "message_id", "idempotency_key", "ingestion_job_id", "downloader_job_id",
    "collect_run_id", "dataset_key", "scope_key", "payload_hash", "content_hash",
    "status", "table_count", "row_count", "error", "received_at", "written_at",
    "created_at", "updated_at",
)


def _job_dto(row: dict[str, Any], *, include_producer_status: bool = False) -> dict[str, Any]:
    dto = dict(row)
    if not include_producer_status:
        dto.pop("producer_status_json", None)
    return dto


def _message_dto(row: dict[str, Any], *, include_payload: bool = False) -> dict[str, Any]:
    dto = {field: row.get(field) for field in _MESSAGE_FIELDS}
    if include_payload:
        dto["received_payload_json"] = row.get("received_payload_json")
    return dto


def _error_status(error_code: str) -> int:
    return _ERROR_STATUS_MAP.get(error_code, 500)


class IngestionJobRequest(BaseModel):
    command: str = Field(min_length=1, max_length=200)
    params: dict[str, Any] = Field(default_factory=dict)
    source: Literal["api", "cli", "scheduler", "ui_manual", "retry"] = "api"


class RetryFailedChildrenRequest(BaseModel):
    item_indexes: list[int] | None = None


def build_ingestion_router(
    *,
    settings: Settings,
    plugins: list[PluginSpec],
    store: DataHubStore,
    trigger_clients: dict[str, ConnectorClient],
    ingestion_service: IngestionService,
    job_service: JobService | None = None,
    executor: Executor | None = None,
    admission: threading.BoundedSemaphore | None = None,
) -> APIRouter:
    router = APIRouter()
    _job_service = job_service or JobService(
        store=store,
        plugins=plugins,
        trigger_clients=trigger_clients,
        callback_base_url=settings.callback_base_url,
        callback_headers={"X-API-Key": settings.callback_api_key} if settings.callback_api_key else None,
    )

    @router.post("/ingestion/v1/table-batches", dependencies=[Depends(require_scope(store, "ingestion"))])
    async def ingest_table_batch(request: Request) -> dict[str, Any]:
        content_length = request.headers.get("content-length")
        if content_length and content_length.isdigit() and int(content_length) > _MAX_BATCH_BYTES:
            raise HTTPException(
                status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
                detail={"error": "payload_too_large", "message": f"body exceeds {_MAX_BATCH_BYTES} bytes"},
            )
        body_bytes = await request.body()
        if len(body_bytes) > _MAX_BATCH_BYTES:
            raise HTTPException(
                status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
                detail={"error": "payload_too_large", "message": f"body exceeds {_MAX_BATCH_BYTES} bytes"},
            )
        body_text = body_bytes.decode("utf-8", errors="replace")
        try:
            raw = json.loads(body_text)
        except json.JSONDecodeError as e:
            logger.error("Invalid JSON in table-batches: %s", e)
            raise HTTPException(status_code=422, detail={"error": "invalid_json", "message": str(e)}) from e
        try:
            payload = TableBatchPayload.model_validate(raw)
        except Exception as e:
            logger.error("Pydantic validation failed for table-batches: %s", e)
            raise HTTPException(status_code=422, detail={"error": "validation_failed", "message": str(e)}) from e
        loop = asyncio.get_running_loop()
        acquired = False
        if admission is not None:
            acquired = admission.acquire(blocking=False)
            if not acquired:
                raise HTTPException(
                    status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                    detail={
                        "error": "ingest_backpressure",
                        "message": "ingestion queue is full; retry later",
                    },
                )
        try:
            result = await loop.run_in_executor(
                executor,
                ingestion_service.ingest_table_batch,
                payload.model_dump(),
            )
        finally:
            if acquired:
                admission.release()
        if result["status"] in {"failed", "conflict"}:
            logger.error("ingest_table_batch returned %s: %s", result["status"], result)
            code = status.HTTP_409_CONFLICT if result["status"] == "conflict" else 422
            if result.get("error_code") == "storage_error":
                code = status.HTTP_500_INTERNAL_SERVER_ERROR
            raise HTTPException(status_code=code, detail=result)
        return result

    @router.post("/ingestion/v1/jobs", status_code=202, dependencies=[Depends(require_scope(store, "ingestion"))])
    def create_ingestion_job(payload: IngestionJobRequest) -> dict[str, Any]:
        try:
            result = _job_service.submit_command(payload.command, payload.params, source=payload.source)
        except JobServiceError as exc:
            status_code = _error_status(exc.error_code)
            detail: dict[str, Any] = {"error": exc.error_code, "message": exc.message}
            if exc.ingestion_job_id:
                detail["ingestion_job_id"] = exc.ingestion_job_id
            raise HTTPException(status_code=status_code, detail=detail) from exc
        resp: dict[str, Any] = {"ingestion_job_id": result.ingestion_job_id, "status": result.status}
        if result.downloader_job_id:
            resp["downloader_job_id"] = result.downloader_job_id
        if result.message:
            resp["message"] = result.message
        return resp

    @router.get("/ingestion/v1/jobs", dependencies=[Depends(require_scope(store, "admin"))])
    def list_jobs(
        limit: int = Query(default=100, ge=1, le=1000),
        offset: int = Query(default=0, ge=0),
        status: str | None = Query(default=None),
        source: str | None = Query(default=None),
        parent_job_id: str | None = Query(default=None),
        retry_of_job_id: str | None = Query(default=None),
        trigger_key: str | None = Query(default=None),
        q: str | None = Query(default=None),
    ) -> dict[str, Any]:
        page = store.list_jobs_page(
            limit=limit, offset=offset,
            status=status, source=source,
            parent_job_id=parent_job_id,
            retry_of_job_id=retry_of_job_id,
            trigger_key=trigger_key, q=q,
        )
        page["items"] = [_job_dto(item) for item in page["items"]]
        return page

    @router.get("/ingestion/v1/jobs/summary", dependencies=[Depends(require_scope(store, "admin"))])
    def jobs_summary(
        status: str | None = Query(default=None),
        source: str | None = Query(default=None),
        parent_job_id: str | None = Query(default=None),
        retry_of_job_id: str | None = Query(default=None),
        trigger_key: str | None = Query(default=None),
        q: str | None = Query(default=None),
    ) -> dict[str, Any]:
        return store.get_jobs_summary(
            status=status, source=source,
            parent_job_id=parent_job_id,
            retry_of_job_id=retry_of_job_id,
            trigger_key=trigger_key, q=q,
        )

    @router.get("/ingestion/v1/jobs/{ingestion_job_id}", dependencies=[Depends(require_scope(store, "admin"))])
    def get_job(
        ingestion_job_id: str,
        include_producer_status: bool = Query(default=False),
    ) -> dict[str, Any]:
        row = store.get_job(ingestion_job_id)
        if not row:
            raise HTTPException(status_code=404, detail="ingestion job not found")
        return _job_dto(row, include_producer_status=include_producer_status)

    @router.get("/ingestion/v1/jobs/{parent_job_id}/children", dependencies=[Depends(require_scope(store, "admin"))])
    def list_child_jobs(parent_job_id: str) -> dict[str, Any]:
        children = [_job_dto(row) for row in store.list_child_jobs(parent_job_id)]
        return {"parent_job_id": parent_job_id, "total": len(children), "items": children}

    @router.get("/ingestion/v1/jobs/{ingestion_job_id}/attempts", dependencies=[Depends(require_scope(store, "admin"))])
    def list_job_attempts(ingestion_job_id: str) -> dict[str, Any]:
        return {
            "ingestion_job_id": ingestion_job_id,
            "items": store.list_job_attempts(ingestion_job_id),
        }

    @router.get("/ingestion/v1/fanout-runs", dependencies=[Depends(require_scope(store, "admin"))])
    def list_fanout_runs(limit: int = Query(default=50, ge=1, le=200)) -> dict[str, Any]:
        return {"items": store.list_fanout_runs(limit)}

    @router.get("/ingestion/v1/jobs/{parent_job_id}/fanout", dependencies=[Depends(require_scope(store, "admin"))])
    def get_fanout_detail(parent_job_id: str) -> dict[str, Any]:
        """Get fanout run detail with items and child job info."""
        fanout_run = store.get_fanout_run(parent_job_id)
        if not fanout_run:
            raise HTTPException(status_code=404, detail={"error": "not_fanout_parent", "message": f"job {parent_job_id} is not a fanout parent"})

        items = store.list_fanout_items_with_child_jobs(parent_job_id)

        # Compute stats from fanout_items
        stats: dict[str, int] = {}
        for item in items:
            s = item["item_status"]
            stats[s] = stats.get(s, 0) + 1

        # Format items for response
        formatted_items = []
        for item in items:
            formatted_items.append({
                "item_id": item["item_id"],
                "item_index": item["item_index"],
                "status": item["item_status"],
                "retry_count": item["retry_count"],
                "child_job_id": item["child_job_id"],
                "error": item["item_error"],
                "params_json": item["params_json"],
                "child_status": item["child_status"],
                "child_source": item["child_source"],
                "child_retry_of_job_id": item["child_retry_of_job_id"],
                "child_error": item["child_error"],
            })

        return {
            "parent_job_id": parent_job_id,
            "fanout_run": fanout_run,
            "stats": stats,
            "items": formatted_items,
        }

    @router.post("/ingestion/v1/jobs/{ingestion_job_id}/retry", status_code=202, dependencies=[Depends(require_scope(store, "ingestion"))])
    def retry_ingestion_job(ingestion_job_id: str) -> dict[str, Any]:
        """Retry a failed job in-place using the same ingestion_job_id."""
        try:
            result = _job_service.retry_job(ingestion_job_id)
        except JobServiceError as exc:
            status_code = _error_status(exc.error_code)
            detail = {"error": exc.error_code, "message": exc.message}
            if exc.error_code == "fanout_retry_required":
                detail["parent_job_id"] = exc.ingestion_job_id or ingestion_job_id
            raise HTTPException(status_code=status_code, detail=detail) from exc
        resp: dict[str, Any] = {"ingestion_job_id": result.ingestion_job_id, "status": result.status}
        if result.downloader_job_id:
            resp["downloader_job_id"] = result.downloader_job_id
        return resp

    @router.post("/ingestion/v1/jobs/{parent_job_id}/retry-failed-children", status_code=202, dependencies=[Depends(require_scope(store, "ingestion"))])
    def retry_failed_children(parent_job_id: str, payload: RetryFailedChildrenRequest | None = None) -> dict[str, Any]:
        """Retry failed/skipped children of a fan-out parent job."""
        item_indexes = payload.item_indexes if payload else None
        try:
            result = _job_service.retry_failed_children(parent_job_id, item_indexes=item_indexes)
        except JobServiceError as exc:
            status_code = _error_status(exc.error_code)
            raise HTTPException(status_code=status_code, detail={"error": exc.error_code, "message": exc.message}) from exc
        return result

    @router.get("/ingestion/v1/messages", dependencies=[Depends(require_scope(store, "admin"))])
    def list_messages(
        limit: int = Query(default=50, ge=1, le=200),
        include_payload: bool = Query(default=False),
    ) -> dict[str, Any]:
        rows = store.list_messages(limit)
        return {"items": [_message_dto(row, include_payload=include_payload) for row in rows]}

    @router.get("/ingestion/v1/messages/{message_id}", dependencies=[Depends(require_scope(store, "admin"))])
    def get_message(
        message_id: str,
        include_payload: bool = Query(default=False),
    ) -> dict[str, Any]:
        row = store.get_message(message_id)
        if not row:
            raise HTTPException(status_code=404, detail="ingestion message not found")
        return _message_dto(row, include_payload=include_payload)

    @router.get("/ingestion/v1/table-writes", dependencies=[Depends(require_scope(store, "admin"))])
    def table_writes(limit: int = Query(default=100, ge=1, le=500)) -> dict[str, Any]:
        return {"items": store.list_table_writes(limit)}

    return router
