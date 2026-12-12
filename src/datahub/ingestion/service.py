from __future__ import annotations

import hashlib
import json
import logging
import sqlite3
from contextlib import closing
from typing import Any

from src.datahub.core.time_utils import datahub_now_text
from src.datahub.plugin_runtime.manifest import NormalizerSpec, PluginSpec, load_normalizer_handler
from src.datahub.storage.sqlite import DataHubStore
from src.datahub.storage.writer import write_table

from .idempotency import classify
from .validator import prepare_payload

logger = logging.getLogger(__name__)


class IngestionService:
    def __init__(
        self,
        store: DataHubStore,
        normalizer_map: dict[str, tuple[NormalizerSpec, PluginSpec]] | None = None,
        *,
        artifact_dir: str | None = None,
    ):
        self.store = store
        self.normalizer_map = normalizer_map or {}
        self.artifact_dir = artifact_dir
        self._handler_cache: dict[str, Any] = {}

    def ingest_table_batch(self, payload: dict[str, Any]) -> dict[str, Any]:
        required = ["message_id", "idempotency_key", "downloader_job_id", "collect_run_id", "dataset_key", "payload_hash", "tables"]
        for key in required:
            if key not in payload:
                return self._failed_response(payload.get("message_id"), "missing_required_field", f"missing field: {key}")

        message_id = str(payload["message_id"])
        validated: list[tuple[Any, dict[str, Any], list[dict[str, Any]]]] = []
        content_hash: str | None = None
        try:
            expanded_tables = self._apply_normalizers(payload.get("tables") or [])
            expanded_payload = {**payload, "tables": expanded_tables}
            batch = prepare_payload(self.store.registry, expanded_payload, self.store.apply_scope_mappings)
            validated = batch.writes
            content_hash = _content_hash(payload["dataset_key"], batch.fingerprint)
        except ValueError as exc:
            return self._record_failure(payload, exc, content_hash)
        except Exception as exc:
            logger.exception("payload preparation failed for message %s", message_id)
            return self._record_failure(payload, exc, content_hash, "normalizer_error")

        conn: sqlite3.Connection | None = None
        try:
            with closing(self.store.connect()) as conn:
                conn.execute("BEGIN IMMEDIATE")
                existing_message = self._get_message_on(conn, message_id)
                existing_idem = self._get_message_by_idempotency_on(conn, str(payload["idempotency_key"]))
                mode = classify(existing_message, existing_idem, payload, content_hash)
                if mode == "duplicate_accepted":
                    conn.commit()
                    return {"status": "duplicate_accepted", "message_id": message_id}
                if mode.endswith("_conflict"):
                    conn.rollback()
                    logger.warning(
                        "ingestion conflict for message %s (%s); existing message left unchanged",
                        message_id, mode,
                    )
                    return self._failed_response(message_id, mode, mode, status="conflict")

                if self.store.is_previous_job_attempt(conn, payload["downloader_job_id"]):
                    return self._failed_response(
                        message_id, "stale_attempt", "producer attempt has been superseded", status="conflict",
                    )
                self._upsert_writing_message(conn, payload, retry=(mode == "retry"), content_hash=content_hash)
                total_rows = 0
                ingestion_job_id = self.store.job_id_for_producer(conn, payload["downloader_job_id"])
                plugin_id = self.store.plugin_id_for_producer(conn, payload["downloader_job_id"])
                if plugin_id:
                    for table, _scope_values, _rows in validated:
                        owner = self.store.registry.table_owners.get(table.table_name)
                        if owner is not None and owner != plugin_id:
                            raise ValueError(
                                f"table_owner_mismatch: plugin {plugin_id!r} cannot write "
                                f"{table.table_name!r} owned by {owner!r}"
                            )
                for table, scope_values, rows in validated:
                    stats = write_table(conn, table, rows, scope_values, payload, ingestion_job_id)
                    total_rows += stats["row_count"]
                    conn.execute(
                        """
                        INSERT INTO table_writes(
                          message_id, table_name, dataset_key, scope_values_json, write_mode, status,
                          row_count, inserted_count, updated_count, deleted_count, discarded_count,
                          started_at, finished_at, created_at, updated_at
                        ) VALUES (?, ?, ?, ?, ?, 'succeeded', ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            payload["message_id"],
                            table.table_name,
                            table.dataset_key,
                            self._json(scope_values),
                            table.write_mode,
                            stats["row_count"],
                            stats["inserted_count"],
                            stats["updated_count"],
                            stats["deleted_count"],
                            stats["discarded_count"],
                            datahub_now_text(),
                            datahub_now_text(),
                            datahub_now_text(),
                            datahub_now_text(),
                        ),
                    )
                self._archive_success_payload(payload)
                now_text = datahub_now_text()
                conn.execute(
                    """
                    UPDATE ingestion_messages
                    SET status = 'succeeded', row_count = ?, written_at = ?, error = NULL,
                        received_payload_json = NULL, updated_at = ?
                    WHERE message_id = ?
                    """,
                    (total_rows, now_text, now_text, payload["message_id"]),
                )
                if ingestion_job_id is not None:
                    self.store.record_ingested_batch(conn, ingestion_job_id, total_rows, now_text)
                conn.commit()
                return {
                    "status": "accepted",
                    "message_id": payload["message_id"],
                    "table_count": len(validated),
                    "row_count": total_rows,
                }
        except ValueError as exc:
            _safe_rollback(conn)
            return self._record_failure(payload, exc, content_hash)
        except Exception as exc:
            _safe_rollback(conn)
            logger.exception("ingestion failed for message %s", message_id)
            return self._record_failure(payload, exc, content_hash, "storage_error")

    def _apply_normalizers(self, tables: list[dict]) -> list[dict]:
        """Expand tables using plugin normalizers before validation."""
        if not self.normalizer_map:
            return tables

        result: list[dict] = []
        for table_payload in tables:
            table_name = table_payload.get("table_name", "")
            if not isinstance(table_payload.get("rows"), list):
                raise ValueError(f"invalid_batch: {table_name} requires an explicit rows list")
            entry = self.normalizer_map.get(table_name)
            if entry is None:
                result.append(table_payload)
                continue

            normalizer, plugin = entry
            handler = self._get_handler(plugin, normalizer)
            scope_values = table_payload.get("scope_values") or {}
            rows = table_payload.get("rows") or []
            expanded = handler(table_name, scope_values, rows)
            for item in expanded:
                result.append({
                    "table_name": item.get("table_name", ""),
                    "scope_values": item.get("scope_values", scope_values),
                    "rows": item.get("rows"),
                })
            logger.info("normalizer %s expanded %s -> %d output tables (%d input rows)",
                        normalizer.handler, table_name, len(expanded), len(rows))
        return result

    def _archive_success_payload(self, payload: dict[str, Any]) -> None:
        if not self.artifact_dir:
            return
        import os
        import tempfile
        from pathlib import Path

        raw = self._json(payload).encode("utf-8")
        digest = hashlib.sha256(raw).hexdigest()
        root = Path(self.artifact_dir) / "ingestion" / digest[:2]
        root.mkdir(parents=True, exist_ok=True)
        target = root / f"{digest}.json"
        if target.exists():
            return
        fd, temp_name = tempfile.mkstemp(dir=root, prefix=".tmp-", suffix=".json")
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(raw)
            os.replace(temp_name, target)
        finally:
            if os.path.exists(temp_name):
                os.unlink(temp_name)

    def _get_handler(self, plugin: PluginSpec, normalizer: NormalizerSpec) -> Any:
        cache_key = f"{plugin.name}:{normalizer.handler}"
        if cache_key not in self._handler_cache:
            self._handler_cache[cache_key] = load_normalizer_handler(plugin, normalizer)
        return self._handler_cache[cache_key]

    def _upsert_writing_message(
        self,
        conn: sqlite3.Connection,
        payload: dict[str, Any],
        *,
        retry: bool,
        content_hash: str,
    ) -> None:
        raw_payload = self._json(payload)
        now_text = datahub_now_text()
        if retry:
            conn.execute(
                """
                UPDATE ingestion_messages
                SET status = 'writing', table_count = ?, row_count = 0, received_payload_json = ?,
                    content_hash = ?, error = NULL, updated_at = ?
                WHERE message_id = ?
                """,
                (len(payload.get("tables") or []), raw_payload, content_hash, now_text, payload["message_id"]),
            )
            return
        conn.execute(
            """
            INSERT INTO ingestion_messages(
              message_id, idempotency_key, ingestion_job_id, downloader_job_id, collect_run_id,
              dataset_key, scope_key, payload_hash, content_hash, status, table_count, row_count,
              received_payload_json, received_at, created_at, updated_at
            ) VALUES (?, ?, (SELECT ingestion_job_id FROM ingestion_jobs WHERE downloader_job_id = ?), ?, ?, ?, ?, ?, ?, 'writing', ?, 0, ?, ?, ?, ?)
            """,
            (
                payload["message_id"],
                payload["idempotency_key"],
                payload["downloader_job_id"],
                payload["downloader_job_id"],
                payload["collect_run_id"],
                payload["dataset_key"],
                payload.get("scope_key"),
                payload["payload_hash"],
                content_hash,
                len(payload.get("tables") or []),
                raw_payload,
                now_text,
                now_text,
                now_text,
            ),
        )

    def _record_failed_message(
        self,
        payload: dict[str, Any],
        message: str,
        *,
        error_code: str,
        content_hash: str | None = None,
    ) -> str | None:
        """Persist a failed message on its own committed connection.

        The ingestion transaction may already be rolled back; failures must
        still be auditable and must not mask the original error.
        """
        now_text = datahub_now_text()
        detail = message.removeprefix(f"{error_code}: ")
        try:
            with closing(self.store.connect()) as conn, conn:
                conn.execute("BEGIN IMMEDIATE")
                mode = classify(
                    self._get_message_on(conn, payload["message_id"]),
                    self._get_message_by_idempotency_on(conn, payload["idempotency_key"]),
                    payload, content_hash,
                )
                if mode.endswith("_conflict"):
                    return mode
                if mode == "duplicate_accepted":
                    return None
                if self.store.is_previous_job_attempt(conn, payload["downloader_job_id"]):
                    return "stale_attempt"
                conn.execute(
                    """
                    INSERT INTO ingestion_messages(
                      message_id, idempotency_key, ingestion_job_id, downloader_job_id, collect_run_id,
                      dataset_key, scope_key, payload_hash, content_hash, status, table_count, row_count,
                      received_payload_json, error, received_at, created_at, updated_at
                    ) VALUES (?, ?, (SELECT ingestion_job_id FROM ingestion_jobs WHERE downloader_job_id = ?), ?, ?, ?, ?, ?, ?, 'failed', ?, 0, ?, ?, ?, ?, ?)
                    ON CONFLICT(message_id) DO UPDATE SET
                      status = 'failed', received_payload_json = excluded.received_payload_json,
                      content_hash = COALESCE(excluded.content_hash, ingestion_messages.content_hash),
                      error = excluded.error, updated_at = ?
                    WHERE ingestion_messages.status != 'succeeded'
                    """,
                    (
                        payload.get("message_id"),
                        payload.get("idempotency_key"),
                        payload.get("downloader_job_id"),
                        payload.get("downloader_job_id"),
                        payload.get("collect_run_id"),
                        payload.get("dataset_key", ""),
                        payload.get("scope_key"),
                        payload.get("payload_hash", ""),
                        content_hash,
                        len(payload.get("tables") or []),
                        self._json(payload),
                        f"{error_code}: {detail}",
                        now_text,
                        now_text,
                        now_text,
                        now_text,
                    ),
                )
                conn.execute(
                    """
                    UPDATE ingestion_jobs
                    SET message_failed = message_failed + 1, updated_at = ?
                    WHERE downloader_job_id = ?
                      AND status NOT IN ('succeeded','partial','failed','cancelled')
                    """,
                    (now_text, payload.get("downloader_job_id")),
                )
        except sqlite3.IntegrityError:
            logger.warning(
                "failed ingestion message %s was not recorded: idempotency_key %r is already owned by another message",
                payload.get("message_id"), payload.get("idempotency_key"),
            )
        except Exception:
            logger.exception("failed to persist failed ingestion message %s", payload.get("message_id"))

    @staticmethod
    def _get_message_on(conn: sqlite3.Connection, message_id: str) -> dict[str, Any] | None:
        row = conn.execute("SELECT * FROM ingestion_messages WHERE message_id = ?", (message_id,)).fetchone()
        return dict(row) if row else None

    @staticmethod
    def _get_message_by_idempotency_on(conn: sqlite3.Connection, idempotency_key: str) -> dict[str, Any] | None:
        row = conn.execute("SELECT * FROM ingestion_messages WHERE idempotency_key = ?", (idempotency_key,)).fetchone()
        return dict(row) if row else None

    def _record_failure(
        self, payload: dict[str, Any], exc: Exception, content_hash: str | None, code: str | None = None,
    ) -> dict[str, Any]:
        message = str(exc)
        code = code or _error_code(message)
        conflict = self._record_failed_message(payload, message, error_code=code, content_hash=content_hash)
        if conflict:
            return self._failed_response(payload["message_id"], conflict, conflict, status="conflict")
        return self._failed_response(payload["message_id"], code, message)

    def _failed_response(self, message_id: str | None, error_code: str, message: str, *, status: str = "failed") -> dict[str, Any]:
        return {"status": status, "error_code": error_code, "message": message, "message_id": message_id}

    @staticmethod
    def _json(value: Any) -> str:
        return json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)


def _content_hash(dataset_key: str, validated: list[tuple[Any, dict[str, Any], list[dict[str, Any]]]]) -> str:
    canonical = {
        "dataset_key": dataset_key,
        "tables": [
            {
                "table_name": table.table_name,
                "scope_values": scope_values,
                "rows": rows,
            }
            for table, scope_values, rows in validated
        ],
    }
    raw = json.dumps(canonical, ensure_ascii=False, sort_keys=True, default=str)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _safe_rollback(conn: sqlite3.Connection | None) -> None:
    if conn is None:
        return
    try:
        if conn.in_transaction:
            conn.rollback()
    except sqlite3.ProgrammingError:
        pass


def _error_code(message: str) -> str:
    if ":" in message:
        return message.split(":", 1)[0]
    return "invalid_batch"
