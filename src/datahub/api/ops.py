"""Minimal ops dashboard for DataHub.

Single-page HTML dashboard served by FastAPI.
No external dependencies — vanilla HTML/CSS/JS calling existing API endpoints.
"""

from __future__ import annotations

from typing import Any, Protocol

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import HTMLResponse

from .auth import LOCAL_OPS_COOKIE, ApiKeyLookup, require_local_request, require_scope
from .ops_dashboard import DASHBOARD_HTML


class OpsStore(ApiKeyLookup, Protocol):
    def get_table_stats(self, table_name: str) -> dict[str, Any]: ...


def build_ops_router(*, store: OpsStore) -> APIRouter:
    router = APIRouter()

    @router.get("/ops", response_class=HTMLResponse, dependencies=[Depends(require_local_request)])
    def ops_dashboard():
        response = HTMLResponse(DASHBOARD_HTML)
        response.set_cookie(
            LOCAL_OPS_COOKIE,
            "1",
            httponly=True,
            samesite="strict",
            path="/",
        )
        return response

    @router.get("/api/v1/ops/table-stats", dependencies=[Depends(require_scope(store, "admin"))])
    def table_stats(table: str) -> dict[str, Any]:
        """Get row count and last updated time for a registered business table."""
        try:
            return store.get_table_stats(table)
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    return router
