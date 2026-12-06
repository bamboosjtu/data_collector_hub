from __future__ import annotations

from fastapi import Header, HTTPException, status

from src.datahub.storage.sqlite import DataHubStore


def require_scope(store: DataHubStore, scope: str):
    """Fail-closed API key dependency.

    Missing/invalid key -> 401. Valid key without the required scope -> 403.
    """

    def dependency(x_api_key: str | None = Header(default=None)) -> None:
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
        if "admin" not in scopes and scope not in scopes:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail={"error": "insufficient_scope", "message": f"API key does not grant scope: {scope}"},
            )

    return dependency
