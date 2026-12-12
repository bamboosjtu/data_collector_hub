from __future__ import annotations

import hashlib
import json
import logging
import sqlite3
from collections.abc import Iterator
from contextlib import closing
from datetime import timedelta
from pathlib import Path
from typing import Any

from src.datahub.control.job_state import FanoutClaim, advance_attempt_phase
from src.datahub.core.registry import SchemaRegistry
from src.datahub.core.time_utils import datahub_now, datahub_now_text

from .auth_store import AuthStoreMixin
from .ddl import create_business_table, create_metadata_tables, quote_ident, sqlite_type
from .fanout_store import FanoutStoreMixin
from .job_queries import JobQueryStoreMixin
from .schedule_store import ScheduleStoreMixin
from .writer import public_row

logger = logging.getLogger(__name__)


class SchemaMigrationError(RuntimeError):
    """Raised when the live SQLite schema is incompatible with the registry."""


class DataHubStore(FanoutStoreMixin, ScheduleStoreMixin, AuthStoreMixin, JobQueryStoreMixin):
    def __init__(self, db_path: str | Path, registry: SchemaRegistry, scope_mappings: dict[str, dict[str, str]] | None = None):
        self.db_path = Path(db_path)
        self.registry = registry
        self.scope_mappings = scope_mappings or {}
        self._fanout_write_batch: list[tuple[int, str, str | None, str | None, FanoutClaim | None]] | None = None

    def begin_fanout_tick(self) -> None:
        """Buffer per-item terminal updates for one fan-out tick.

        Submissions/retries still commit immediately; the common success/failure
        path is flushed in a single transaction by ``flush_fanout_tick``.
        """
        if self._fanout_write_batch is not None:
            raise RuntimeError("nested fanout tick batch is not supported")
        self._fanout_write_batch = []

    def flush_fanout_tick(self) -> int:
        """Flush buffered fanout item terminal updates in one transaction."""
        updates = self._fanout_write_batch
        self._fanout_write_batch = None
        if not updates:
            return 0
        now = datahub_now_text()
        with closing(self.connect()) as conn, conn:
            conn.executemany(
                """UPDATE fanout_items
                   SET status = ?, child_job_id = COALESCE(?, child_job_id),
                       error = COALESCE(?, error), updated_at = ?
                   WHERE id = ? AND (
                     ? IS NULL OR (status = 'submitting' AND claimed_by = ? AND claimed_at = ?)
                   )""",
                [(status, child_job_id, error, now, item_id,
                  claim.owner if claim else None, claim.owner if claim else None, claim.claimed_at if claim else None)
                 for item_id, status, child_job_id, error, claim in updates],
            )
        return len(updates)



    def connect(self) -> sqlite3.Connection:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout = 30000")
        conn.execute("PRAGMA foreign_keys = ON")
        # WAL + NORMAL avoids an fsync per commit and is durable across app
        # crashes; only an OS/power loss can lose the latest transactions.
        conn.execute("PRAGMA synchronous = NORMAL")
        return conn

    def init_schema(self, *, dev_mode: bool = False) -> None:
        with closing(self.connect()) as conn, conn:
            conn.execute("PRAGMA journal_mode = WAL")
            create_metadata_tables(conn, begin_immediate=True)
            for plugin_id, plugin_schema in self.registry.plugin_schemas.items():
                plugin_version = int(plugin_schema["version"])
                existing_plugin = conn.execute(
                    "SELECT schema_version, checksum FROM plugin_schema_versions WHERE plugin_id = ?",
                    (plugin_id,),
                ).fetchone()
                if existing_plugin is not None:
                    stored_version = existing_plugin["schema_version"]
                    if plugin_version < stored_version:
                        raise SchemaMigrationError(
                            f"plugin {plugin_id!r} schema downgrade from {stored_version} to {plugin_version}"
                        )
                    if plugin_version == stored_version and existing_plugin["checksum"] != plugin_schema["checksum"]:
                        raise SchemaMigrationError(
                            f"plugin {plugin_id!r} schema checksum changed without a version bump; "
                            "update that plugin's tables.yaml version and provide a migration"
                        )
                conn.execute(
                    """
                    INSERT INTO plugin_schema_versions(plugin_id, schema_version, checksum, updated_at)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(plugin_id) DO UPDATE SET
                      schema_version = excluded.schema_version,
                      checksum = excluded.checksum,
                      updated_at = excluded.updated_at
                    """,
                    (
                        plugin_id,
                        plugin_version,
                        str(plugin_schema["checksum"]),
                        datahub_now_text(),
                    ),
                )
            raw = json.dumps(self.registry.as_dict(), ensure_ascii=False, sort_keys=True)
            checksum = hashlib.sha256(raw.encode("utf-8")).hexdigest()
            version = f"v{self.registry.version}"
            existing = conn.execute(
                "SELECT checksum FROM schema_versions WHERE schema_version = ?",
                (version,),
            ).fetchone()
            # Plugin registries are gated per plugin above; the global row is
            # retained for diagnostics/backward compatibility.
            if (
                not self.registry.plugin_schemas
                and existing is not None
                and existing["checksum"] != checksum
            ):
                raise SchemaMigrationError(
                    f"schema {version} checksum changed without a version bump; "
                    "update tables.yaml version and provide a migration"
                )
            self._migrate_metadata_columns(conn)
            self._reconcile_closed_fanouts(conn)
            active = conn.execute("SELECT registry_json FROM schema_versions WHERE active = 1").fetchone()
            previous = json.loads(active[0]).get("tables", {}) if active else {}
            for table in self.registry.tables.values():
                self._migrate_business_table(conn, table)
                create_business_table(conn, table)
                self._validate_business_table_schema(conn, table)
                self._check_table_policy(conn, table, previous.get(table.table_name, {}))
            conn.execute("UPDATE schema_versions SET active = 0 WHERE schema_version != ?", (version,))
            conn.execute(
                """
                INSERT INTO schema_versions(schema_version, registry_json, checksum, active, created_at)
                VALUES (?, ?, ?, 1, ?)
                ON CONFLICT(schema_version) DO UPDATE SET
                  registry_json = excluded.registry_json,
                  checksum = excluded.checksum,
                  active = 1
                """,
                (version, raw, checksum, datahub_now_text()),
            )
            if dev_mode and not conn.execute("SELECT 1 FROM api_keys LIMIT 1").fetchone():
                self.create_api_key("local-admin", ["admin", "ingestion", "query"], token="dev-admin-key", conn=conn)
                self.create_api_key("local-ingestion", ["ingestion"], token="dev-ingestion-key", conn=conn)

    def plugin_id_for_producer(self, conn: sqlite3.Connection, producer_job_id: str) -> str | None:
        row = conn.execute(
            "SELECT plugin_id FROM ingestion_jobs WHERE downloader_job_id = ?",
            (producer_job_id,),
        ).fetchone()
        return str(row["plugin_id"]) if row and row["plugin_id"] else None

    def purge_failed_payloads(self, retention_days: int) -> int:
        """Remove stored raw payloads from failed messages older than the window.

        Audit metadata, error text and hashes are retained; only the potentially
        large/sensitive ``received_payload_json`` is cleared.
        """
        if retention_days < 0:
            raise ValueError("retention_days must be >= 0")
        if retention_days == 0:
            return 0
        cutoff = (datahub_now() - timedelta(days=retention_days)).strftime("%Y-%m-%d %H:%M:%S")
        with closing(self.connect()) as conn, conn:
            cursor = conn.execute(
                """
                UPDATE ingestion_messages
                SET received_payload_json = NULL, updated_at = ?
                WHERE status = 'failed'
                  AND received_payload_json IS NOT NULL
                  AND COALESCE(received_at, updated_at, created_at) < ?
                """,
                (datahub_now_text(), cutoff),
            )
            return int(cursor.rowcount or 0)

    @staticmethod
    def _check_table_policy(conn: sqlite3.Connection, table, previous: dict[str, Any]) -> None:
        # Retain policies even when a plugin is temporarily isolated at startup.
        row = conn.execute(
            "SELECT * FROM business_table_policies WHERE table_name = ?", (table.table_name,),
        ).fetchone()
        if row:
            previous = {
                "write_mode": row["write_mode"],
                "primary_key": json.loads(row["primary_key_json"]),
                "scope_column_names": json.loads(row["scope_columns_json"]),
            }
        if "write_mode" in previous and (
            previous["write_mode"] != table.write_mode
            or tuple(previous.get("primary_key") or ()) != table.primary_key
            or (table.write_mode == "replace_scope"
                and tuple(previous.get("scope_column_names") or ()) != table.scope_column_names)
        ):
            raise SchemaMigrationError(
                f"{table.table_name} write_mode, primary_key or scope changed; write a versioned migration"
            )
        if not row:
            conn.execute(
                """INSERT INTO business_table_policies(table_name, write_mode, primary_key_json, scope_columns_json)
                   VALUES (?, ?, ?, ?)""",
                (table.table_name, table.write_mode, json.dumps(table.primary_key), json.dumps(table.scope_column_names)),
            )

    @staticmethod
    def _migrate_metadata_columns(conn: sqlite3.Connection) -> None:
        items = {row[1] for row in conn.execute("PRAGMA table_info(fanout_items)")}
        if "retry_source" not in items:
            conn.execute("ALTER TABLE fanout_items ADD COLUMN retry_source TEXT")
        if "counts_for_breaker" not in items:
            conn.execute("ALTER TABLE fanout_items ADD COLUMN counts_for_breaker INTEGER NOT NULL DEFAULT 1")
        runs = {row[1] for row in conn.execute("PRAGMA table_info(scheduled_runs)")}
        if "expected_steps" not in runs:
            conn.execute("ALTER TABLE scheduled_runs ADD COLUMN expected_steps INTEGER")
        attempts = {row[1] for row in conn.execute("PRAGMA table_info(job_attempts)")}
        if "phase" not in attempts:
            conn.execute("ALTER TABLE job_attempts ADD COLUMN phase TEXT")
        # Pre-attempt databases still need the old producer identity after a retry.
        conn.execute(
            """INSERT INTO job_attempts(ingestion_job_id, attempt_no, downloader_job_id, source, status,
                      error, started_at, finished_at, created_at, updated_at)
               SELECT ingestion_job_id, 1, downloader_job_id, source, status, error,
                      started_at, finished_at, created_at, updated_at FROM ingestion_jobs j
               WHERE NOT EXISTS (SELECT 1 FROM job_attempts a WHERE a.ingestion_job_id=j.ingestion_job_id)"""
        )

        columns = {row[1] for row in conn.execute("PRAGMA table_info(ingestion_messages)").fetchall()}
        if "content_hash" not in columns:
            conn.execute("ALTER TABLE ingestion_messages ADD COLUMN content_hash TEXT")
            logger.info("migrated ingestion_messages: added content_hash")
        write_columns = {row[1] for row in conn.execute("PRAGMA table_info(table_writes)").fetchall()}
        if "discarded_count" not in write_columns:
            conn.execute("ALTER TABLE table_writes ADD COLUMN discarded_count INTEGER DEFAULT 0")
            logger.info("migrated table_writes: added discarded_count")

    @staticmethod
    def _migrate_business_table(conn: sqlite3.Connection, table) -> None:
        existing = {row[1] for row in conn.execute(f"PRAGMA table_info({quote_ident(table.table_name)})").fetchall()}
        if not existing:
            return
        for name, column in table.columns.items():
            if name in existing:
                continue
            if not column.nullable:
                raise SchemaMigrationError(
                    f"cannot add NOT NULL column {table.table_name}.{name}; "
                    "write a versioned migration with a default/backfill"
                )
            sql_type = sqlite_type(column.type)
            conn.execute(f"ALTER TABLE {quote_ident(table.table_name)} ADD COLUMN {quote_ident(name)} {sql_type}")
            logger.info("migrated %s: added column %s (%s)", table.table_name, name, sql_type)

    @staticmethod
    def _index_columns(conn: sqlite3.Connection, index_name: str) -> tuple[str, ...]:
        rows = conn.execute(f"PRAGMA index_info({quote_ident(index_name)})").fetchall()
        return tuple(row["name"] for row in rows)

    @classmethod
    def _validate_business_table_schema(cls, conn: sqlite3.Connection, table) -> None:
        rows = conn.execute(f"PRAGMA table_info({quote_ident(table.table_name)})").fetchall()
        actual = {row["name"]: row for row in rows}
        expected_names = set(table.columns)
        extra = sorted(set(actual) - expected_names - {
            "_ingest_message_id", "_ingest_job_id", "_downloader_job_id",
            "_collect_run_id", "_ingest_row_index", "_ingest_payload_hash",
            "_ingest_created_at", "_ingest_updated_at",
        })
        if extra:
            logger.warning(
                "schema drift %s: columns in DB but not registry: %s",
                table.table_name,
                ", ".join(extra),
            )
        for name, column in table.columns.items():
            row = actual.get(name)
            if row is None:
                raise SchemaMigrationError(f"{table.table_name}.{name} is missing from the live table")
            expected_type = sqlite_type(column.type).upper()
            actual_type = (row["type"] or "").upper()
            if actual_type != expected_type:
                raise SchemaMigrationError(
                    f"{table.table_name}.{name} type drift: registry={expected_type}, db={actual_type or '(empty)'}; "
                    "write a versioned migration"
                )
            if not column.nullable and not row["notnull"]:
                raise SchemaMigrationError(
                    f"{table.table_name}.{name} nullability drift: registry=NOT NULL, db=NULL"
                )
            if column.nullable and row["notnull"]:
                raise SchemaMigrationError(
                    f"{table.table_name}.{name} nullability drift: registry=NULL, db=NOT NULL"
                )

        indexes = {
            row["name"]: row
            for row in conn.execute(f"PRAGMA index_list({quote_ident(table.table_name)})").fetchall()
        }
        indexed_columns = {name: cls._index_columns(conn, name) for name in indexes}

        def require_columns(expected: tuple[str, ...], *, unique: bool) -> None:
            for index_name, columns_in_index in indexed_columns.items():
                if columns_in_index != expected:
                    continue
                if unique and not indexes[index_name]["unique"]:
                    continue
                return
            kind = "unique index" if unique else "index"
            raise SchemaMigrationError(
                f"{table.table_name} missing expected {kind} on {expected}; write a versioned migration"
            )

        if table.primary_key:
            require_columns(tuple(table.primary_key), unique=True)
        if table.write_mode == "append":
            require_columns(("_ingest_message_id", "_ingest_row_index"), unique=True)
        for columns_in_index in table.scope_column_names:
            require_columns((columns_in_index,), unique=False)
        for columns_in_index in table.indexes:
            require_columns(tuple(columns_in_index), unique=False)

    def create_ingestion_job(
        self,
        *,
        ingestion_job_id: str,
        producer_job_id: str,
        job_type: str,
        params: dict[str, Any],
        plugin_id: str | None = None,
        dataset_key: str | None = None,
        parent_job_id: str | None = None,
        retry_of_job_id: str | None = None,
        source: str = "api",
        fanout_claim: FanoutClaim | None = None,
        scheduled_step_id: int | None = None,
    ) -> bool:
        now_text = datahub_now_text()
        with closing(self.connect()) as conn, conn:
            if fanout_claim and not self._bind_fanout_claim(conn, fanout_claim, parent_job_id, ingestion_job_id, now_text):
                return False
            if scheduled_step_id is not None:
                bound = conn.execute(
                    """UPDATE scheduled_run_steps SET job_id=?, updated_at=?
                       WHERE id=? AND status='running' AND job_id IS NULL
                       AND EXISTS (SELECT 1 FROM scheduled_runs r WHERE r.run_id=scheduled_run_steps.run_id
                                   AND r.status='running')""",
                    (ingestion_job_id, now_text, scheduled_step_id),
                )
                if not bound.rowcount:
                    raise RuntimeError("plan step is no longer eligible for dispatch")
            conn.execute(
                """
                INSERT INTO ingestion_jobs(ingestion_job_id, parent_job_id, retry_of_job_id, plugin_id, trigger_key, downloader_job_id, dataset_key, params_json, source, status, started_at, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'triggering', ?, ?, ?)
                """,
                (ingestion_job_id, parent_job_id, retry_of_job_id, plugin_id, job_type, producer_job_id, dataset_key, self._json(params), source, now_text, now_text, now_text),
            )
            conn.execute(
                """INSERT INTO job_attempts(ingestion_job_id, attempt_no, downloader_job_id, source,
                   status, phase, started_at, created_at, updated_at)
                   VALUES (?, 1, ?, ?, 'triggering', 'pending', ?, ?, ?)""",
                (ingestion_job_id, producer_job_id, source, now_text, now_text, now_text),
            )
        return True

    def mark_job(
        self,
        ingestion_job_id: str,
        *,
        status: str,
        producer_status: dict[str, Any] | None = None,
        result: dict[str, Any] | None = None,
        error: str | None = None,
        expected_statuses: tuple[str, ...] | None = None,
        guard_terminal: bool = True,
        expected_producer_job_id: str | None = None,
        stale_before: str | None = None,
    ) -> bool:
        """Update job status with an optional CAS guard.

        By default terminal jobs are immutable; pass ``expected_statuses`` for
        an explicit transition guard. Returns True when a row was updated.
        """
        where = ["ingestion_job_id = ?"]
        where_params: list[Any] = [ingestion_job_id]
        if expected_producer_job_id is not None:
            where.append("downloader_job_id = ?")
            where_params.append(expected_producer_job_id)
        if stale_before is not None:
            where.append("COALESCE(updated_at, started_at) < ?")
            where_params.append(stale_before)
        if expected_statuses:
            where.append(f"status IN ({', '.join('?' for _ in expected_statuses)})")
            where_params.extend(expected_statuses)
        elif guard_terminal:
            where.append("status NOT IN ('succeeded','partial','failed','cancelled')")
        set_params: list[Any] = [
            status,
            self._json(producer_status) if producer_status else None,
            self._json(result) if result else None,
            error,
            status,
            datahub_now_text(),
            datahub_now_text(),
        ]
        with closing(self.connect()) as conn, conn:
            cursor = conn.execute(
                f"""
                UPDATE ingestion_jobs
                SET status = ?, producer_status_json = COALESCE(?, producer_status_json),
                    result_json = COALESCE(?, result_json), error = COALESCE(?, error),
                    finished_at = CASE WHEN ? IN ('succeeded','partial','failed','cancelled') THEN ? ELSE finished_at END,
                    updated_at = ?
                WHERE {' AND '.join(where)}
                """,
                tuple(set_params + where_params),
            )
            updated = cursor.rowcount > 0
            if updated:
                finished = datahub_now_text() if status in ("succeeded", "partial", "failed", "cancelled") else None
                self._update_current_attempt(conn, ingestion_job_id, status, error, finished)
            return updated

    @staticmethod
    def _update_current_attempt(
        conn: sqlite3.Connection, ingestion_job_id: str, status: str, error: str | None = None,
        finished_at: str | None = None, *, batch_committed: bool = False,
    ) -> None:
        attempt = conn.execute(
            """SELECT attempt_id, phase FROM job_attempts WHERE ingestion_job_id = ?
               ORDER BY attempt_no DESC LIMIT 1""",
            (ingestion_job_id,),
        ).fetchone()
        if attempt is None:
            return
        phase = advance_attempt_phase(attempt["phase"], status, batch_committed=batch_committed)
        conn.execute(
            """UPDATE job_attempts SET status = ?, phase = ?, error = COALESCE(?, error),
               finished_at = COALESCE(?, finished_at), updated_at = ? WHERE attempt_id = ?""",
            (status, phase, error, finished_at, datahub_now_text(), attempt["attempt_id"]),
        )

    def record_ingested_batch(
        self, conn: sqlite3.Connection, ingestion_job_id: str, rows: int, now: str,
    ) -> None:
        cursor = conn.execute(
            """
            UPDATE ingestion_jobs
            SET status = CASE WHEN status = 'delivering' THEN status ELSE 'running' END,
                message_received = message_received + 1, row_count = row_count + ?, updated_at = ?
            WHERE ingestion_job_id = ? AND status NOT IN ('succeeded','partial','failed','cancelled')
            """,
            (rows, now, ingestion_job_id),
        )
        if cursor.rowcount:
            job = conn.execute(
                "SELECT status, producer_status_json, message_received FROM ingestion_jobs WHERE ingestion_job_id = ?",
                (ingestion_job_id,),
            ).fetchone()
            if job["status"] == "delivering":
                report = json.loads(job["producer_status_json"] or "{}")
                terminal = report.get("status")
                sealed = report.get("sealed_message_count")
                if terminal in ("succeeded", "partial") and type(sealed) is int and sealed == job["message_received"]:
                    error = (report.get("current_message") or report.get("error")) if terminal == "partial" else None
                    conn.execute(
                        "UPDATE ingestion_jobs SET status=?, error=?, finished_at=? WHERE ingestion_job_id=?",
                        (terminal, error, now, ingestion_job_id),
                    )
                    self._update_current_attempt(conn, ingestion_job_id, terminal, error, now)
                    return
            self._update_current_attempt(conn, ingestion_job_id, job["status"], batch_committed=True)

    def list_job_attempts(self, ingestion_job_id: str) -> list[dict[str, Any]]:
        return self._get_rows(
            "SELECT * FROM job_attempts WHERE ingestion_job_id = ? ORDER BY attempt_no",
            (ingestion_job_id,),
        )

    def is_previous_job_attempt(self, conn: sqlite3.Connection, producer_job_id: str) -> bool:
        return conn.execute(
            """SELECT 1 FROM job_attempts a JOIN ingestion_jobs j USING (ingestion_job_id)
               WHERE a.downloader_job_id = ? AND j.downloader_job_id IS NOT a.downloader_job_id
               UNION ALL
               SELECT 1 FROM ingestion_jobs j JOIN fanout_runs f ON f.parent_job_id=j.parent_job_id
               WHERE j.downloader_job_id=? AND (
                   j.status IN ('failed','cancelled') OR NOT EXISTS (
                       SELECT 1 FROM fanout_items it WHERE it.child_job_id=j.ingestion_job_id
                       AND it.status IN ('submitted','succeeded')
                   )
               ) LIMIT 1""",
            (producer_job_id, producer_job_id),
        ).fetchone() is not None

    def get_job(self, ingestion_job_id: str) -> dict[str, Any] | None:
        return self._get_row("SELECT * FROM ingestion_jobs WHERE ingestion_job_id = ?", (ingestion_job_id,))

    def get_jobs(self, ingestion_job_ids: list[str]) -> dict[str, dict[str, Any]]:
        ids = [job_id for job_id in ingestion_job_ids if job_id]
        if not ids:
            return {}
        placeholders = ", ".join("?" for _ in ids)
        rows = self._get_rows(
            f"SELECT * FROM ingestion_jobs WHERE ingestion_job_id IN ({placeholders})",
            tuple(ids),
        )
        return {row["ingestion_job_id"]: row for row in rows}

    def get_message(self, message_id: str) -> dict[str, Any] | None:
        return self._get_row("SELECT * FROM ingestion_messages WHERE message_id = ?", (message_id,))

    def find_message_by_idempotency_key(self, idempotency_key: str) -> dict[str, Any] | None:
        return self._get_row("SELECT * FROM ingestion_messages WHERE idempotency_key = ?", (idempotency_key,))

    @staticmethod
    def _build_jobs_where(
        *,
        status: str | None = None,
        source: str | None = None,
        parent_job_id: str | None = None,
        retry_of_job_id: str | None = None,
        trigger_key: str | None = None,
        q: str | None = None,
    ) -> tuple[str, list[Any]]:
        """Build WHERE clause and params for job queries."""
        where_clauses: list[str] = []
        params: list[Any] = []

        if status is not None:
            where_clauses.append("status = ?")
            params.append(status)
        if source is not None:
            where_clauses.append("source = ?")
            params.append(source)
        if parent_job_id is not None:
            where_clauses.append("parent_job_id = ?")
            params.append(parent_job_id)
        if retry_of_job_id is not None:
            where_clauses.append("retry_of_job_id = ?")
            params.append(retry_of_job_id)
        if trigger_key is not None:
            where_clauses.append("trigger_key = ?")
            params.append(trigger_key)
        if q is not None:
            where_clauses.append("(ingestion_job_id LIKE ? OR trigger_key LIKE ? OR parent_job_id LIKE ? OR retry_of_job_id LIKE ? OR error LIKE ?)")
            pattern = f"%{q}%"
            params.extend([pattern] * 5)

        where_sql = (" WHERE " + " AND ".join(where_clauses)) if where_clauses else ""
        return where_sql, params

    def list_jobs_page(
        self,
        *,
        limit: int = 100,
        offset: int = 0,
        status: str | None = None,
        source: str | None = None,
        parent_job_id: str | None = None,
        retry_of_job_id: str | None = None,
        trigger_key: str | None = None,
        q: str | None = None,
    ) -> dict[str, Any]:
        """Paginated job listing with filters and full-text search."""
        limit = min(limit, 1000)
        where_sql, params = self._build_jobs_where(
            status=status, source=source, parent_job_id=parent_job_id,
            retry_of_job_id=retry_of_job_id, trigger_key=trigger_key, q=q,
        )

        # Count total (unaffected by limit/offset)
        count_row = self._get_row(f"SELECT COUNT(*) as cnt FROM ingestion_jobs{where_sql}", tuple(params))
        total = count_row["cnt"] if count_row else 0

        # Fetch page
        page_params = params + [limit, offset]
        items = self._get_rows(
            f"SELECT * FROM ingestion_jobs{where_sql} ORDER BY id DESC LIMIT ? OFFSET ?",
            tuple(page_params),
        )

        return {"items": items, "total": total, "limit": limit, "offset": offset}

    def get_jobs_summary(
        self,
        *,
        status: str | None = None,
        source: str | None = None,
        parent_job_id: str | None = None,
        retry_of_job_id: str | None = None,
        trigger_key: str | None = None,
        q: str | None = None,
    ) -> dict[str, int]:
        """Aggregate status counts for jobs matching the given filters."""
        where_sql, params = self._build_jobs_where(
            status=status, source=source, parent_job_id=parent_job_id,
            retry_of_job_id=retry_of_job_id, trigger_key=trigger_key, q=q,
        )

        row = self._get_row(
            f"SELECT "
            f"COUNT(*) as total, "
            f"COALESCE(SUM(CASE WHEN status IN ('running','triggering','accepted','submitted') THEN 1 ELSE 0 END),0) as running, "
            f"COALESCE(SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END),0) as failed, "
            f"COALESCE(SUM(CASE WHEN status='partial' THEN 1 ELSE 0 END),0) as partial, "
            f"COALESCE(SUM(CASE WHEN source='retry' THEN 1 ELSE 0 END),0) as retry, "
            f"COALESCE(SUM(CASE WHEN status='succeeded' THEN 1 ELSE 0 END),0) as succeeded "
            f"FROM ingestion_jobs{where_sql}",
            tuple(params),
        )

        return {
            "total": row["total"] if row else 0,
            "running": row["running"] if row else 0,
            "failed": row["failed"] if row else 0,
            "partial": row["partial"] if row else 0,
            "retry": row["retry"] if row else 0,
            "succeeded": row["succeeded"] if row else 0,
        }

    def list_child_jobs(self, parent_job_id: str) -> list[dict[str, Any]]:
        return self._get_rows("SELECT * FROM ingestion_jobs WHERE parent_job_id = ? ORDER BY id", (parent_job_id,))

    def list_messages(self, limit: int = 50) -> list[dict[str, Any]]:
        return self._get_rows("SELECT * FROM ingestion_messages ORDER BY id DESC LIMIT ?", (limit,))

    def list_table_writes(self, limit: int = 100) -> list[dict[str, Any]]:
        return self._get_rows("SELECT * FROM table_writes ORDER BY id DESC LIMIT ?", (limit,))

    @staticmethod
    def _filter_sql(columns: dict[str, Any], filters: dict[str, Any]) -> tuple[str, list[Any]]:
        where: list[str] = []
        params: list[Any] = []
        for key, value in filters.items():
            if value is None:
                continue
            if key not in columns:
                raise ValueError(f"unknown filter column: {key}")
            where.append(f"{quote_ident(key)} = ?")
            params.append(value)
        return ((" WHERE " + " AND ".join(where)) if where else "", params)

    def query_table_page(
        self,
        table_name: str,
        filters: dict[str, Any],
        *,
        limit: int = 200,
        offset: int = 0,
    ) -> dict[str, Any]:
        table = self.registry.require_table(table_name)
        where_sql, params = self._filter_sql(table.columns, filters)
        quoted_table = quote_ident(table_name)
        count_row = self._get_row(f"SELECT COUNT(*) AS cnt FROM {quoted_table}{where_sql}", tuple(params))
        sql = f"SELECT * FROM {quoted_table}{where_sql} ORDER BY rowid DESC LIMIT ? OFFSET ?"
        rows = self._get_rows(sql, tuple(params + [limit, offset]))
        return {
            "items": [public_row(table, row) for row in rows],
            "total": int(count_row["cnt"]) if count_row else 0,
        }

    def query_table(self, table_name: str, filters: dict[str, Any], limit: int = 200) -> list[dict[str, Any]]:
        return self.query_table_page(table_name, filters, limit=limit)["items"]

    def iter_table_rows(
        self, table_name: str, filters: dict[str, Any], columns: tuple[str, ...],
    ) -> Iterator[dict[str, Any]]:
        """Read a projected local snapshot without imposing an API page limit."""
        table = self.registry.require_table(table_name)
        if not columns or any(column not in table.columns for column in columns):
            raise ValueError("invalid projection")
        where, params = self._filter_sql(table.columns, filters)
        projection = ", ".join(quote_ident(column) for column in columns)
        with closing(self.connect()) as conn:
            cursor = conn.execute(
                f"SELECT {projection} FROM {quote_ident(table_name)}{where} ORDER BY rowid DESC", params,
            )
            while rows := cursor.fetchmany(512):
                yield from map(dict, rows)

    def get_table_stats(self, table_name: str) -> dict[str, Any]:
        self.registry.require_table(table_name)
        with closing(self.connect()) as conn:
            row = conn.execute(
                f"""SELECT (SELECT COUNT(*) FROM {quote_ident(table_name)}) AS row_count,
                           (SELECT MAX(im.created_at) FROM ingestion_messages im
                            JOIN table_writes tw ON im.message_id = tw.message_id
                            WHERE tw.table_name = ?) AS last_updated""",
                (table_name,),
            ).fetchone()
        return {"table": table_name, "row_count": row["row_count"], "last_updated": row["last_updated"]}






    def apply_scope_mappings(self, table_name: str, scope_values: dict[str, Any]) -> dict[str, Any]:
        mapping = self.scope_mappings.get(table_name)
        if not mapping:
            return scope_values
        result = dict(scope_values)
        for source_key, target_key in mapping.items():
            if source_key in result and target_key not in result:
                result[target_key] = result[source_key]
        return result

    # ── Fan-out scheduler store APIs ──────────────────────────────





























    # ── Collection plan store APIs ──────────────────────────────
















    def job_id_for_producer(self, conn: sqlite3.Connection, producer_job_id: str) -> str | None:
        row = conn.execute("SELECT ingestion_job_id FROM ingestion_jobs WHERE downloader_job_id = ?", (producer_job_id,)).fetchone()
        return row["ingestion_job_id"] if row else None


    @staticmethod
    def _json(value: Any) -> str:
        return json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)

    def _get_row(self, sql: str, params: tuple[Any, ...]) -> dict[str, Any] | None:
        with closing(self.connect()) as conn:
            row = conn.execute(sql, params).fetchone()
            return dict(row) if row else None

    def _get_rows(self, sql: str, params: tuple[Any, ...]) -> list[dict[str, Any]]:
        with closing(self.connect()) as conn:
            return [dict(row) for row in conn.execute(sql, params).fetchall()]
