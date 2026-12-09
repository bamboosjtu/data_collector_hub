from __future__ import annotations

import json
import sqlite3
from typing import Any

from src.datahub.contracts.specs import TableSpec
from src.datahub.core.time_utils import datahub_now_text
from src.datahub.storage.ddl import quote_ident


def write_table(
    conn: sqlite3.Connection,
    table: TableSpec,
    rows: list[dict[str, Any]],
    scope_values: dict[str, Any],
    payload: dict[str, Any],
    ingestion_job_id: str | None,
) -> dict[str, int]:
    deleted_count = 0
    if table.write_mode == "replace_scope":
        if table.scope_column_names:
            where = " AND ".join(f"{quote_ident(name)} = ?" for name in table.scope_column_names)
            values = [_db_value(scope_values[name]) for name in table.scope_column_names]
            deleted_count = conn.execute(f"DELETE FROM {quote_ident(table.table_name)} WHERE {where}", values).rowcount
        else:
            deleted_count = conn.execute(f"DELETE FROM {quote_ident(table.table_name)}").rowcount

    inserted = 0
    updated = 0
    discarded = 0
    now_text = datahub_now_text()
    for index, row in enumerate(rows, start=1):
        row_with_meta = dict(row)
        row_with_meta.update(
            {
                "_ingest_message_id": payload["message_id"],
                "_ingest_job_id": ingestion_job_id,
                "_downloader_job_id": payload["downloader_job_id"],
                "_collect_run_id": payload["collect_run_id"],
                "_ingest_row_index": index,
                "_ingest_payload_hash": payload["payload_hash"],
                "_ingest_created_at": now_text,
                "_ingest_updated_at": now_text,
            }
        )
        columns = list(row_with_meta)
        column_sql = ", ".join(quote_ident(column) for column in columns)
        placeholders = ", ".join("?" for _ in columns)
        values = [_db_value(row_with_meta[column]) for column in columns]

        if table.write_mode in {"upsert", "replace_scope"} and table.primary_key:
            primary_keys = [quote_ident(key) for key in table.primary_key]
            insert_sql = (
                f"INSERT INTO {quote_ident(table.table_name)} ({column_sql}) VALUES ({placeholders}) "
                f"ON CONFLICT({', '.join(primary_keys)}) DO NOTHING"
            )
            cursor = conn.execute(insert_sql, values)
            if cursor.rowcount:
                inserted += 1
                continue

            update_columns = [
                column for column in columns
                if column not in table.primary_key and column != "_ingest_created_at"
            ]
            if not update_columns:
                update_columns = ["_ingest_updated_at"]
            assignments = ", ".join(f"{quote_ident(column)} = ?" for column in update_columns)
            where = " AND ".join(f"{quote_ident(key)} = ?" for key in table.primary_key)
            update_values = [
                now_text if column == "_ingest_updated_at" else _db_value(row_with_meta[column])
                for column in update_columns
            ]
            update_values.extend(row_with_meta[key] for key in table.primary_key)
            conn.execute(
                f"UPDATE {quote_ident(table.table_name)} SET {assignments} WHERE {where}",
                update_values,
            )
            updated += 1
        elif table.write_mode == "append":
            cursor = conn.execute(
                f"INSERT OR IGNORE INTO {quote_ident(table.table_name)} ({column_sql}) VALUES ({placeholders})",
                values,
            )
            if cursor.rowcount:
                inserted += cursor.rowcount
            else:
                discarded += 1
        else:
            conn.execute(
                f"INSERT INTO {quote_ident(table.table_name)} ({column_sql}) VALUES ({placeholders})",
                values,
            )
            inserted += 1

    return {
        "row_count": len(rows),
        "inserted_count": inserted,
        "updated_count": updated,
        "deleted_count": deleted_count,
        "discarded_count": discarded,
    }


def public_row(table: TableSpec, row: dict[str, Any]) -> dict[str, Any]:
    return {name: row.get(name) for name in table.columns}


def _db_value(value: Any) -> Any:
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False, sort_keys=True)
    return value
