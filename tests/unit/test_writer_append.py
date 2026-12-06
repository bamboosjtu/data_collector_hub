"""Append write-mode duplicate accounting."""

from __future__ import annotations

import sqlite3

from src.datahub.core.specs import ColumnSpec, TableSpec
from src.datahub.storage.ddl import create_business_table
from src.datahub.storage.writer import write_table


def _table() -> TableSpec:
    return TableSpec(
        table_name="append_table",
        dataset_key="ds",
        description="",
        write_mode="append",
        primary_key=(),
        scope_column_names=(),
        columns={"id": ColumnSpec("id", "string", False), "name": ColumnSpec("name", "string", True)},
    )


def test_append_counts_discarded_rows():
    conn = sqlite3.connect(":memory:")
    table = _table()
    create_business_table(conn, table)
    payload = {
        "message_id": "m1",
        "downloader_job_id": "d",
        "collect_run_id": "c",
        "payload_hash": "h",
    }
    first = write_table(conn, table, [{"id": "1"}], {}, payload, None)
    second = write_table(conn, table, [{"id": "2"}], {}, payload, None)

    assert first["inserted_count"] == 1
    assert first["discarded_count"] == 0
    assert second["inserted_count"] == 0
    assert second["discarded_count"] == 1
    assert conn.execute("SELECT COUNT(*) FROM append_table").fetchone()[0] == 1
    conn.close()
