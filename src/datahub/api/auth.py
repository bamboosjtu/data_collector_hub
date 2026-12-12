from __future__ import annotations

import ipaddress
from typing import Protocol

from fastapi import Header, HTTPException, Request, status

from src.datahub.control.scopes import grants_scope

_LOCAL_SCOPES = frozenset({"admin", "query"})
LOCAL_OPS_COOKIE = "datahub_local_ops"


class ApiKeyLookup(Protocol):
    def get_api_key_scopes(self, token: str | None) -> list[str] | None: ...


def is_loopback_request(request: Request) -> bool:
    """True only for a direct loopback client (127.0.0.0/8, ::1)."""
    client = request.client
    if client is None:
        return False
    host = (client.host or "").strip().lower()
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def require_local_request(request: Request) -> None:
    """Restrict a route to the local operator interface."""
    if not is_loopback_request(request):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={"error": "local_only", "message": "this endpoint is available only on loopback"},
        )


def require_scope(store: ApiKeyLookup, scope: str):
    """Fail-closed API key dependency with a loopback operator exception.

    Missing/invalid key -> 401. Valid key without the required scope -> 403.
    The local ops page gets an HttpOnly loopback cookie; only requests carrying
    that cookie may use admin/query without a key. Ingestion callbacks still
    require an ingestion key.
    """

    def dependency(request: Request, x_api_key: str | None = Header(default=None)) -> None:
        if (
            scope in _LOCAL_SCOPES
            and is_loopback_request(request)
            and request.cookies.get(LOCAL_OPS_COOKIE) == "1"
        ):
            return
        token = (x_api_key or "").strip()
        if not token:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail={"error": "missing_api_key", "message": "X-API-Key header is required"},
            )
        scopes = store.get_api_key_scopes(token)
        if scopes is None:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail={"error": "invalid_api_key", "message": "API key is invalid or revoked"},
            )
        if not grants_scope(scopes, scope):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail={"error": "insufficient_scope", "message": f"API key does not grant scope: {scope}"},
            )

    return dependency
