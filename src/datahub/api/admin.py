from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel, Field

from src.datahub.storage.sqlite import DataHubStore

from .auth import require_scope


class ApiKeyRequest(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    scopes: list[str] = Field(min_length=1)


def build_admin_router(
    store: DataHubStore,
    *,
    failed_payload_retention_days: int = 30,
) -> APIRouter:
    router = APIRouter(dependencies=[Depends(require_scope(store, "admin"))])

    @router.post("/admin/maintenance/purge-failed-payloads")
    def purge_failed_payloads() -> dict:
        purged = store.purge_failed_payloads(failed_payload_retention_days)
        return {
            "purged": purged,
            "retention_days": failed_payload_retention_days,
        }

    @router.post("/admin/api-keys", status_code=status.HTTP_201_CREATED)
    def create_key(payload: ApiKeyRequest) -> dict:
        try:
            return store.create_api_key(payload.name, payload.scopes)
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(exc)) from exc

    @router.get("/admin/api-keys")
    def list_keys() -> dict:
        return {"items": store.list_api_keys()}

    @router.delete("/admin/api-keys/{key_id}")
    def revoke_key(key_id: str) -> dict:
        if not store.revoke_api_key(key_id):
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"api key {key_id} not found or already revoked")
        return {"key_id": key_id, "active": False}

    return router
