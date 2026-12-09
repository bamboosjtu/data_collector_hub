from __future__ import annotations

from typing import Any


class JobQueryStoreMixin:
    def list_pollable_jobs(self, limit: int) -> list[dict[str, Any]]:
        return self._get_rows(
            """
            SELECT ingestion_job_id, downloader_job_id, plugin_id, status, updated_at, message_received
            FROM ingestion_jobs
            WHERE status NOT IN ('succeeded', 'partial', 'failed', 'cancelled')
              AND downloader_job_id IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM ingestion_jobs j2 WHERE j2.parent_job_id = ingestion_jobs.ingestion_job_id
              )
            ORDER BY id DESC LIMIT ?
            """,
            (limit,),
        )

    def list_stale_jobs(self, cutoff: str) -> list[dict[str, Any]]:
        return self._get_rows(
            """
            SELECT ingestion_job_id, downloader_job_id, status, parent_job_id FROM ingestion_jobs
            WHERE status NOT IN ('succeeded', 'partial', 'failed', 'cancelled')
              AND downloader_job_id IS NOT NULL
              AND (parent_job_id IS NULL OR EXISTS (
                SELECT 1 FROM fanout_items it
                WHERE it.child_job_id = ingestion_jobs.ingestion_job_id AND it.status = 'submitted'
              ))
              AND NOT EXISTS (
                SELECT 1 FROM ingestion_jobs j2 WHERE j2.parent_job_id = ingestion_jobs.ingestion_job_id
              )
              AND COALESCE(updated_at, started_at) < ?
            """,
            (cutoff,),
        )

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
