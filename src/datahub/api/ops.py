"""Minimal ops dashboard for DataHub.

Single-page HTML dashboard served by FastAPI.
No external dependencies — vanilla HTML/CSS/JS calling existing API endpoints.
"""

from __future__ import annotations

from contextlib import closing
from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import HTMLResponse

from src.datahub.storage.ddl import quote_ident
from src.datahub.storage.sqlite import DataHubStore

from .auth import LOCAL_OPS_COOKIE, require_local_request, require_scope
from .ops_dashboard import DASHBOARD_HTML


def build_ops_router(*, store: DataHubStore) -> APIRouter:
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
            store.registry.require_table(table)
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

        with closing(store.connect()) as conn:
            row = conn.execute(f"SELECT COUNT(*) AS cnt FROM {quote_ident(table)}").fetchone()
            row_count = int(row["cnt"]) if row else 0
            row = conn.execute(
                "SELECT MAX(im.created_at) AS last_updated FROM ingestion_messages im "
                "JOIN table_writes tw ON im.message_id = tw.message_id "
                "WHERE tw.table_name = ?",
                (table,),
            ).fetchone()
            last_updated = row["last_updated"] if row else None

        return {"table": table, "row_count": row_count, "last_updated": last_updated}

    return router
