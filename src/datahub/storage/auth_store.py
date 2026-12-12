"""API key storage methods (mixin for DataHubStore)."""

from __future__ import annotations

import hashlib
import json
import secrets
import sqlite3
from contextlib import closing
from typing import Any

from src.datahub.control.scopes import grants_scope
from src.datahub.core.time_utils import datahub_now_text

_ALLOWED_SCOPES = frozenset({"admin", "ingestion", "query"})


class AuthStoreMixin:
    def create_api_key(self, name: str, scopes: list[str], *, token: str | None = None, conn: sqlite3.Connection | None = None) -> dict[str, Any]:
        invalid = sorted(set(scopes) - _ALLOWED_SCOPES)
        if invalid:
            raise ValueError(f"unknown scopes: {', '.join(invalid)}")
        if not scopes:
            raise ValueError("at least one scope is required")
        token = token or f"dh_{secrets.token_urlsafe(24)}"
        key_id = f"key_{secrets.token_hex(8)}"
        active_conn = conn or self.connect()
        owns_conn = conn is None
        try:
            active_conn.execute(
                "INSERT INTO api_keys(key_id, key_hash, name, scopes_json, created_at) VALUES (?, ?, ?, ?, ?)",
                (key_id, self.hash_token(token), name, self._json(scopes), datahub_now_text()),
            )
            if owns_conn:
                active_conn.commit()
        finally:
            if owns_conn:
                active_conn.close()
        return {"key_id": key_id, "token": token, "name": name, "scopes": scopes}

    def get_api_key_scopes(self, token: str | None) -> list[str] | None:
        """Return scopes for an active key, or None if the key is missing/revoked."""
        if not token:
            return None
        row = self._get_row("SELECT scopes_json FROM api_keys WHERE key_hash = ? AND active = 1", (self.hash_token(token),))
        if not row:
            return None
        try:
            scopes = json.loads(row["scopes_json"] or "[]")
        except json.JSONDecodeError:
            return None
        return scopes if isinstance(scopes, list) else None

    def verify_api_key(self, token: str | None, required_scope: str) -> bool:
        scopes = self.get_api_key_scopes(token)
        return scopes is not None and grants_scope(scopes, required_scope)

    def list_api_keys(self) -> list[dict[str, Any]]:
        rows = self._get_rows(
            "SELECT key_id, name, scopes_json, active, created_at FROM api_keys ORDER BY id",
            (),
        )
        return [
            {
                "key_id": row["key_id"],
                "name": row["name"],
                "scopes": json.loads(row["scopes_json"] or "[]"),
                "active": bool(row["active"]),
                "created_at": row["created_at"],
            }
            for row in rows
        ]

    def revoke_api_key(self, key_id: str) -> bool:
        with closing(self.connect()) as conn, conn:
            cursor = conn.execute("UPDATE api_keys SET active = 0 WHERE key_id = ? AND active = 1", (key_id,))
            return cursor.rowcount == 1

    @staticmethod
    def hash_token(token: str) -> str:
        return hashlib.sha256(token.encode("utf-8")).hexdigest()
