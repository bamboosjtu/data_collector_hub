from __future__ import annotations

from typing import Any


class JobQueryStoreMixin:
    _poll_cursor = 0

    def list_pollable_jobs(self, limit: int) -> list[dict[str, Any]]:
        # Descend by persistent ID, wrapping only after older jobs had a turn.
        # New arrivals cannot displace an existing backlog indefinitely.
        rows = self._get_rows(
            """
            SELECT id, ingestion_job_id, downloader_job_id, plugin_id, status, updated_at,
                   started_at, message_received, parent_job_id, producer_status_json
            FROM ingestion_jobs j
            WHERE status NOT IN ('succeeded', 'partial', 'failed', 'cancelled')
              AND downloader_job_id IS NOT NULL
              AND NOT EXISTS (SELECT 1 FROM fanout_runs f WHERE f.parent_job_id=j.ingestion_job_id)
              AND NOT EXISTS (SELECT 1 FROM ingestion_jobs j2 WHERE j2.parent_job_id=j.ingestion_job_id)
              AND (NOT EXISTS (SELECT 1 FROM fanout_runs f WHERE f.parent_job_id=j.parent_job_id)
                   OR EXISTS (SELECT 1 FROM fanout_items it
                              WHERE it.child_job_id=j.ingestion_job_id AND it.status='submitted'))
            ORDER BY (id < ?) DESC, id DESC LIMIT ?
            """,
            (self._poll_cursor, limit),
        )
        self._poll_cursor = rows[-1]["id"] if rows and len(rows) == limit else 0
        return rows

    def list_active_job_parents(self) -> list[dict[str, Any]]:
        return self._get_rows(
            """
            SELECT j.ingestion_job_id, j.result_json
            FROM ingestion_jobs j
            WHERE j.parent_job_id IS NULL AND j.status NOT IN ('succeeded', 'partial', 'failed', 'cancelled')
              AND EXISTS (SELECT 1 FROM ingestion_jobs child WHERE child.parent_job_id = j.ingestion_job_id)
            """,
            (),
        )

    def list_child_job_statuses(self, parent_id: str) -> list[dict[str, Any]]:
        return self._get_rows("SELECT status, error FROM ingestion_jobs WHERE parent_job_id = ?", (parent_id,))
