"""Fan-out scheduler storage methods (mixin for DataHubStore)."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from datetime import timedelta
from typing import Any

from src.datahub.control.job_state import FanoutClaim
from src.datahub.core.time_utils import datahub_now, datahub_now_text


class FanoutStoreMixin:
    def create_fanout_run_with_items(
        self,
        *,
        parent_job_id: str,
        plugin_id: str,
        parent_command: str,
        child_command: str,
        param_sets: list[dict[str, Any]],
        max_concurrency: int = 1,
        cooldown_seconds: float = 0.0,
        consecutive_failure_threshold: int = 5,
    ) -> None:
        now = datahub_now_text()
        with closing(self.connect()) as conn, conn:
            conn.execute(
                """INSERT INTO fanout_runs(parent_job_id, plugin_id, parent_command, child_command,
                   status, total, max_concurrency, cooldown_seconds, consecutive_failure_threshold,
                   created_at, updated_at)
                   VALUES (?, ?, ?, ?, 'running', ?, ?, ?, ?, ?, ?)""",
                (parent_job_id, plugin_id, parent_command, child_command,
                 len(param_sets), max_concurrency, cooldown_seconds, consecutive_failure_threshold,
                 now, now),
            )
            for idx, params in enumerate(param_sets):
                conn.execute(
                    """INSERT INTO fanout_items(parent_job_id, item_index, params_json, status, created_at, updated_at)
                       VALUES (?, ?, ?, 'pending', ?, ?)""",
                    (parent_job_id, idx, self._json(params), now, now),
                )

    def get_running_fanout_runs(self, limit: int = 50) -> list[dict[str, Any]]:
        return self._get_rows(
            "SELECT * FROM fanout_runs WHERE status = 'running' ORDER BY created_at LIMIT ?",
            (limit,),
        )

    def list_fanout_runs(self, limit: int = 50) -> list[dict[str, Any]]:
        return self._get_rows(
            "SELECT * FROM fanout_runs ORDER BY created_at DESC LIMIT ?",
            (limit,),
        )

    def claim_fanout_run(self, parent_job_id: str, scheduler_id: str, lease_seconds: int = 30) -> bool:

        from src.datahub.core.time_utils import datahub_now
        lease_until = (datahub_now() + timedelta(seconds=lease_seconds)).strftime("%Y-%m-%d %H:%M:%S")
        with closing(self.connect()) as conn, conn:
            cursor = conn.execute(
                """UPDATE fanout_runs
                   SET lease_owner = ?, lease_until = ?, updated_at = ?
                   WHERE parent_job_id = ? AND status = 'running'
                     AND (lease_until IS NULL OR lease_until < ? OR lease_owner = ?)""",
                (scheduler_id, lease_until, datahub_now_text(),
                 parent_job_id, datahub_now_text(), scheduler_id),
            )
            return cursor.rowcount > 0

    def get_fanout_run(self, parent_job_id: str) -> dict[str, Any] | None:
        return self._get_row("SELECT * FROM fanout_runs WHERE parent_job_id = ?", (parent_job_id,))

    def list_submitted_fanout_items(self, parent_job_id: str) -> list[dict[str, Any]]:
        return self._get_rows(
            "SELECT * FROM fanout_items WHERE parent_job_id = ? AND status = 'submitted' ORDER BY item_index",
            (parent_job_id,),
        )

    def reset_stale_submitting_items(self, parent_job_id: str, stale_seconds: int = 120) -> int:

        from src.datahub.core.time_utils import datahub_now
        cutoff = (datahub_now() - timedelta(seconds=stale_seconds)).strftime("%Y-%m-%d %H:%M:%S")
        with closing(self.connect()) as conn, conn:
            cursor = conn.execute(
                """UPDATE fanout_items
                   SET status = 'pending', claimed_by = NULL, claimed_at = NULL, updated_at = ?
                   WHERE parent_job_id = ? AND status = 'submitting'
                     AND claimed_at < ?""",
                (datahub_now_text(), parent_job_id, cutoff),
            )
            return cursor.rowcount

    def claim_next_pending_fanout_item(self, parent_job_id: str, scheduler_id: str) -> dict[str, Any] | None:
        now = datahub_now_text()
        with closing(self.connect()) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                """SELECT id FROM fanout_items
                   WHERE parent_job_id = ? AND status = 'pending'
                     AND (next_attempt_at IS NULL OR next_attempt_at <= ?)
                   ORDER BY item_index LIMIT 1""",
                (parent_job_id, now),
            ).fetchone()
            if row is None:
                conn.rollback()
                return None
            item_id = row["id"]
            cursor = conn.execute(
                """UPDATE fanout_items
                   SET status = 'submitting', claimed_by = ?, claimed_at = ?, updated_at = ?
                   WHERE id = ? AND status = 'pending'""",
                (scheduler_id, now, now, item_id),
            )
            if cursor.rowcount == 0:
                conn.rollback()
                return None
            conn.commit()
            item_row = conn.execute("SELECT * FROM fanout_items WHERE id = ?", (item_id,)).fetchone()
            return dict(item_row) if item_row else None

    def update_fanout_item_submitted(self, item_id: int, *, child_job_id: str) -> None:
        with closing(self.connect()) as conn, conn:
            conn.execute(
                "UPDATE fanout_items SET status = 'submitted', child_job_id = ?, updated_at = ? WHERE id = ?",
                (child_job_id, datahub_now_text(), item_id),
            )

    @staticmethod
    def _bind_fanout_claim(
        conn: sqlite3.Connection, claim: FanoutClaim, parent_id: str | None, child_id: str, now: str,
    ) -> bool:
        return conn.execute(
            """UPDATE fanout_items SET status = 'submitted', child_job_id = ?, error = NULL, next_attempt_at = NULL, updated_at = ?
               WHERE id = ? AND parent_job_id = ? AND status = 'submitting'
                 AND claimed_by = ? AND claimed_at = ? AND (child_job_id IS NULL OR child_job_id = ?)
                 AND EXISTS (
                     SELECT 1 FROM fanout_runs WHERE parent_job_id = ?
                       AND status = 'running' AND circuit_opened = 0 AND lease_owner = ? AND lease_until >= ?
                 )""",
            (child_id, now, claim.item_id, parent_id, claim.owner, claim.claimed_at, child_id, parent_id, claim.owner, now),
        ).rowcount == 1

    def update_fanout_item_terminal(
        self, item_id: int, *, status: str, child_job_id: str | None = None, error: str | None = None,
        expected_claim: FanoutClaim | None = None,
    ) -> None:
        batch = getattr(self, "_fanout_write_batch", None)
        if batch is not None:
            batch.append((item_id, status, child_job_id, error, expected_claim))
            return
        with closing(self.connect()) as conn, conn:
            conn.execute(
                """UPDATE fanout_items
                   SET status = ?, child_job_id = COALESCE(?, child_job_id), error = COALESCE(?, error), updated_at = ?
                   WHERE id = ? AND (
                     ? IS NULL OR (status = 'submitting' AND claimed_by = ? AND claimed_at = ?)
                   )""",
                (status, child_job_id, error, datahub_now_text(), item_id,
                 expected_claim.owner if expected_claim else None, expected_claim.owner if expected_claim else None,
                 expected_claim.claimed_at if expected_claim else None),
            )

    def retry_fanout_item(self, item_id: int, *, error: str, delay_seconds: int) -> None:
        """Reset a fanout_item back to pending for transient retry.

        Increments retry_count, sets next_attempt_at to now + delay_seconds,
        retains the child identity for an in-place attempt, and clears its claim.
        """
        now = datahub_now()
        now_text = now.strftime("%Y-%m-%d %H:%M:%S")
        from datetime import timedelta
        next_attempt = (now + timedelta(seconds=delay_seconds)).strftime("%Y-%m-%d %H:%M:%S")
        with closing(self.connect()) as conn, conn:
            conn.execute(
                """UPDATE fanout_items
                   SET status = 'pending',
                       retry_source = 'retry',
                       claimed_by = NULL,
                       claimed_at = NULL,
                       retry_count = retry_count + 1,
                       next_attempt_at = ?,
                       error = ?,
                       updated_at = ?
                   WHERE id = ? AND status='submitted'""",
                (next_attempt, error, now_text, item_id),
            )

    def skip_pending_fanout_items(self, parent_job_id: str) -> int:
        with closing(self.connect()) as conn, conn:
            cursor = conn.execute(
                """UPDATE fanout_items
                   SET status = 'skipped', updated_at = ?
                   WHERE parent_job_id = ? AND status = 'pending'""",
                (datahub_now_text(), parent_job_id),
            )
            return cursor.rowcount

    def get_fanout_stats(self, parent_job_id: str) -> dict[str, int]:
        with closing(self.connect()) as conn:
            rows = conn.execute(
                "SELECT status, COUNT(*) as cnt FROM fanout_items WHERE parent_job_id = ? GROUP BY status",
                (parent_job_id,),
            ).fetchall()
        counts = {s: 0 for s in ("pending", "submitting", "submitted", "succeeded", "failed", "skipped")}
        for row in rows:
            counts[row["status"]] = row["cnt"]
        return counts

    def get_consecutive_failures(self, parent_job_id: str) -> int:
        with closing(self.connect()) as conn:
            rows = conn.execute(
                """SELECT status FROM fanout_items
                   WHERE parent_job_id = ? AND counts_for_breaker=1 AND status IN ('succeeded', 'failed')
                   ORDER BY item_index DESC""",
                (parent_job_id,),
            ).fetchall()
        count = 0
        for row in rows:
            if row["status"] == "failed":
                count += 1
            else:
                break
        return count

    def update_fanout_run_consecutive(self, parent_job_id: str, count: int) -> None:
        with closing(self.connect()) as conn, conn:
            conn.execute(
                "UPDATE fanout_runs SET consecutive_failures = ?, updated_at = ? WHERE parent_job_id = ?",
                (count, datahub_now_text(), parent_job_id),
            )

    def mark_fanout_circuit_open(self, parent_job_id: str) -> None:
        with closing(self.connect()) as conn, conn:
            conn.execute(
                "UPDATE fanout_runs SET circuit_opened = 1, updated_at = ? WHERE parent_job_id = ?",
                (datahub_now_text(), parent_job_id),
            )

    def update_fanout_run_submit(self, parent_job_id: str, last_submit_at: str) -> None:
        with closing(self.connect()) as conn, conn:
            conn.execute(
                "UPDATE fanout_runs SET last_submit_at = ?, updated_at = ? WHERE parent_job_id = ?",
                (last_submit_at, datahub_now_text(), parent_job_id),
            )

    def close_fanout_run(
        self, parent_job_id: str, status: str, result: dict[str, Any] | None = None, *,
        error: str | None = None, lease_owner: str | None = None,
    ) -> bool:
        """Publish a drained run, parent and current orchestration attempt together."""
        with closing(self.connect()) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            now = datahub_now_text()
            result_json = self._json(result) if result else None
            changed = conn.execute(
                """UPDATE fanout_runs SET status=?, result_json=?, lease_owner=NULL, lease_until=NULL, updated_at=?
                   WHERE parent_job_id=? AND status='running'
                     AND (? IS NULL OR (lease_owner=? AND lease_until>=?))
                     AND NOT EXISTS (SELECT 1 FROM fanout_items WHERE parent_job_id=?
                                     AND status IN ('pending','submitting','submitted'))""",
                (status, result_json, now, parent_job_id, lease_owner, lease_owner, now, parent_job_id),
            )
            if not changed.rowcount:
                return False
            if not self._finish_fanout_parent(conn, parent_job_id, status, result_json, error, now):
                conn.rollback()
                return False
            return True

    def _finish_fanout_parent(self, conn, parent_id, status, result_json, error, now) -> bool:
        changed = conn.execute(
            """UPDATE ingestion_jobs SET status=?, result_json=?, error=?, finished_at=?, updated_at=?
               WHERE ingestion_job_id=? AND status NOT IN ('succeeded','partial','failed','cancelled')""",
            (status, result_json, error, now, now, parent_id),
        )
        if changed.rowcount:
            self._update_current_attempt(conn, parent_id, status, error, now)
        return bool(changed.rowcount)

    def _reconcile_closed_fanouts(self, conn: sqlite3.Connection) -> None:
        rows = conn.execute(
            """SELECT f.* FROM fanout_runs f JOIN ingestion_jobs j ON j.ingestion_job_id=f.parent_job_id
               WHERE f.status IN ('succeeded','partial','failed','cancelled')
                 AND j.status NOT IN ('succeeded','partial','failed','cancelled')
                 AND NOT EXISTS (SELECT 1 FROM fanout_items i WHERE i.parent_job_id=f.parent_job_id
                                 AND i.status IN ('pending','submitting','submitted'))"""
        ).fetchall()
        for row in rows:
            self._finish_fanout_parent(
                conn, row["parent_job_id"], row["status"], row["result_json"], None, row["updated_at"],
            )

    def has_fanout_run(self, parent_job_id: str) -> bool:
        row = self._get_row("SELECT 1 FROM fanout_runs WHERE parent_job_id = ?", (parent_job_id,))
        return row is not None

    def find_active_retry(self, retry_of_job_id: str) -> dict[str, Any] | None:
        """Find an active (non-terminal) retry job for the given original job."""
        return self._get_row(
            """SELECT * FROM ingestion_jobs
               WHERE retry_of_job_id = ? AND status NOT IN ('succeeded','partial','failed','cancelled')
               ORDER BY created_at DESC LIMIT 1""",
            (retry_of_job_id,),
        )

    def queue_fanout_retries(
        self, parent_job_id: str, item_indexes: list[int] | None, source: str,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """Reserve eligible items and reopen their parent without contacting a producer."""
        requested = set(item_indexes) if item_indexes is not None else None
        queued, skipped = [], []
        with closing(self.connect()) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            run = conn.execute("SELECT status, circuit_opened FROM fanout_runs WHERE parent_job_id=?", (parent_job_id,)).fetchone()
            if not run:
                return queued, skipped
            if run["status"] == "running" and run["circuit_opened"]:
                return [], [{"reason": "circuit is draining"}]
            now = datahub_now_text()
            items = conn.execute(
                """SELECT i.id, i.item_index, i.child_job_id, j.status AS child_status
                   FROM fanout_items i LEFT JOIN ingestion_jobs j ON j.ingestion_job_id=i.child_job_id
                   WHERE i.parent_job_id=? AND (
                       i.status IN ('failed','skipped') OR
                       (i.status='succeeded' AND j.status IN ('failed','partial','cancelled')))
                   ORDER BY i.item_index""", (parent_job_id,),
            ).fetchall()
            eligible = []
            for item in items:
                if requested is not None and item["item_index"] not in requested:
                    continue
                detail = {"item_index": item["item_index"], "child_job_id": item["child_job_id"]}
                if item["child_job_id"] and item["child_status"] not in ("failed", "partial", "cancelled"):
                    skipped.append({**detail, "reason": f"child status={item['child_status']}"})
                    continue
                eligible.append((source, now, item["id"]))
                queued.append({**detail, "status": "pending"})
            if not queued:
                return queued, skipped
            if run["status"] != "running":
                conn.execute(
                    """UPDATE fanout_runs SET status='running', result_json=NULL, circuit_opened=0,
                       consecutive_failures=0, lease_owner=NULL, lease_until=NULL, updated_at=? WHERE parent_job_id=?""",
                    (now, parent_job_id),
                )
                conn.execute("UPDATE fanout_items SET counts_for_breaker=0 WHERE parent_job_id=?", (parent_job_id,))
                self._reopen_parent(conn, parent_job_id, now)
            conn.executemany(
                """UPDATE fanout_items SET status='pending', error=NULL, claimed_by=NULL, claimed_at=NULL,
                       retry_count=retry_count+1, next_attempt_at=NULL, counts_for_breaker=1, retry_source=?, updated_at=?
                   WHERE id=?""", eligible,
            )
        return queued, skipped

    def reopen_parent_ingestion_job(self, ingestion_job_id: str) -> None:
        with closing(self.connect()) as conn, conn:
            self._reopen_parent(conn, ingestion_job_id, datahub_now_text())

    @staticmethod
    def _reopen_parent(conn: sqlite3.Connection, ingestion_job_id: str, now: str) -> None:
        cursor = conn.execute(
            """UPDATE ingestion_jobs SET status='running', error=NULL, result_json=NULL,
                      finished_at=NULL, started_at=?, updated_at=?
               WHERE ingestion_job_id=? AND status IN ('succeeded','partial','failed','cancelled')""",
            (now, now, ingestion_job_id),
        )
        if cursor.rowcount:
            conn.execute(
                """INSERT INTO job_attempts(ingestion_job_id, attempt_no, source,
                   status, phase, started_at, created_at, updated_at)
                   SELECT ?, COALESCE(MAX(attempt_no), 0) + 1, 'retry', 'running', 'collecting', ?, ?, ?
                   FROM job_attempts WHERE ingestion_job_id = ?""",
                (ingestion_job_id, now, now, now, ingestion_job_id),
            )

    def reopen_job_for_retry(
        self,
        ingestion_job_id: str,
        *,
        new_downloader_job_id: str,
        params_json: str,
        source: str = "retry",
        expected_producer_job_id: str | None = None,
        fanout_claim: FanoutClaim | None = None,
    ) -> bool:
        """Reopen an existing job for in-place retry.

        Resets status/downloader_job_id/params_json/source and clears
        error/result/producer_status/message counters/row_count/finished_at.
        Unlike mark_job, this explicitly sets fields to NULL/0 (no COALESCE).

        Only succeeds if current status is in (failed, partial, cancelled).
        Returns True if exactly one row was updated, False otherwise.
        """
        with closing(self.connect()) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            now_text = datahub_now_text()
            if fanout_claim:
                parent = conn.execute(
                    "SELECT parent_job_id FROM ingestion_jobs WHERE ingestion_job_id=?", (ingestion_job_id,),
                ).fetchone()
                if not parent or not self._bind_fanout_claim(
                    conn, fanout_claim, parent["parent_job_id"], ingestion_job_id, now_text,
                ):
                    return False
            cursor = conn.execute(
                """UPDATE ingestion_jobs
                   SET status = 'triggering',
                       downloader_job_id = ?,
                       params_json = ?,
                       source = ?,
                       error = NULL,
                       result_json = NULL,
                       producer_status_json = NULL,
                       message_total = 0,
                       message_received = 0,
                       message_failed = 0,
                       row_count = 0,
                       started_at = ?,
                       finished_at = NULL,
                       updated_at = ?
                   WHERE ingestion_job_id = ?
                     AND status IN ('failed','partial','cancelled')
                     AND (? IS NULL OR downloader_job_id=?)""",
                (new_downloader_job_id, params_json, source, now_text, now_text, ingestion_job_id,
                 expected_producer_job_id, expected_producer_job_id),
            )
            if cursor.rowcount != 1:
                conn.rollback()
                return False
            next_attempt = conn.execute(
                "SELECT COALESCE(MAX(attempt_no), 0) + 1 FROM job_attempts WHERE ingestion_job_id = ?",
                (ingestion_job_id,),
            ).fetchone()[0]
            conn.execute(
                """INSERT INTO job_attempts(ingestion_job_id, attempt_no, downloader_job_id, source,
                   status, phase, started_at, created_at, updated_at)
                   VALUES (?, ?, ?, ?, 'triggering', 'pending', ?, ?, ?)""",
                (ingestion_job_id, next_attempt, new_downloader_job_id, source, now_text, now_text, now_text),
            )
            return True

    def list_job_retries(self, ingestion_job_id: str) -> list[dict[str, Any]]:
        """List all retry jobs for the given original job."""
        return self._get_rows(
            "SELECT * FROM ingestion_jobs WHERE retry_of_job_id = ? ORDER BY created_at",
            (ingestion_job_id,),
        )

    def list_fanout_items_with_child_jobs(self, parent_job_id: str) -> list[dict[str, Any]]:
        """List fanout_items joined with child ingestion_jobs for fanout detail API."""
        return self._get_rows(
            """SELECT
                 fi.id as item_id,
                 fi.item_index,
                 fi.status as item_status,
                 fi.retry_count,
                 fi.child_job_id,
                 fi.error as item_error,
                 fi.params_json,
                 ij.ingestion_job_id,
                 ij.status as child_status,
                 ij.source as child_source,
                 ij.retry_of_job_id as child_retry_of_job_id,
                 ij.error as child_error
               FROM fanout_items fi
               LEFT JOIN ingestion_jobs ij ON fi.child_job_id = ij.ingestion_job_id
               WHERE fi.parent_job_id = ?
               ORDER BY fi.item_index""",
            (parent_job_id,),
        )
