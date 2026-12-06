from __future__ import annotations

from typing import Any


def classify(
    existing_message: dict[str, Any] | None,
    existing_idempotency: dict[str, Any] | None,
    payload: dict[str, Any],
    content_hash: str | None = None,
) -> str:
    if existing_idempotency and existing_idempotency["message_id"] != payload["message_id"]:
        return "idempotency_conflict"
    if not existing_message:
        return "new"

    if existing_message["payload_hash"] != payload["payload_hash"]:
        return "payload_hash_conflict"

    stored_content_hash = existing_message.get("content_hash")
    if stored_content_hash and content_hash is not None and stored_content_hash != content_hash:
        return "payload_hash_conflict"

    if existing_message["status"] == "succeeded":
        return "duplicate_accepted"
    return "retry"
