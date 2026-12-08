from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field


class TablePayload(BaseModel):
    table_name: str = Field(min_length=1, max_length=200)
    scope_values: dict[str, Any] = Field(default_factory=dict)
    rows: list[dict[str, Any]] = Field(default_factory=list)


class TableBatchPayload(BaseModel):
    batch_version: Literal["v1"] = "v1"
    message_id: str = Field(min_length=1, max_length=200)
    idempotency_key: str = Field(min_length=1, max_length=300)
    downloader_job_id: str = Field(min_length=1, max_length=200)
    collect_run_id: str = Field(min_length=1, max_length=200)
    dataset_key: str = Field(min_length=1, max_length=200)
    scope_key: str | None = None
    payload_hash: str = Field(min_length=1, max_length=200)
    snapshot_id: str | None = Field(default=None, max_length=200)
    snapshot_complete: bool | None = None
    part_index: int | None = Field(default=None, ge=1)
    part_count: int | None = Field(default=None, ge=1)
    tables: list[TablePayload] = Field(min_length=1)
