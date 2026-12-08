from __future__ import annotations

import pytest

from src.datahub.core.registry import SchemaRegistry
from src.datahub.core.specs import ColumnSpec, TableSpec
from src.datahub.storage.sqlite import DataHubStore, SchemaMigrationError


def _table(name: str) -> TableSpec:
    return TableSpec(
        table_name=name,
        dataset_key="ds",
        description="",
        write_mode="upsert",
        primary_key=("id",),
        scope_column_names=(),
        columns={"id": ColumnSpec("id", "string", False)},
    )


def _registry(*, version: int, plugins: dict[str, dict], tables: dict[str, TableSpec]) -> SchemaRegistry:
    return SchemaRegistry(
        version=version,
        tables=tables,
        datasets={"ds"},
        raw={"version": version, "tables": {name: {} for name in tables}},
        plugin_schemas=plugins,
    )


def test_lower_version_plugin_can_be_added_without_global_failure(tmp_path):
    path = tmp_path / "plugin_versions.db"
    dcp = {"version": 7, "checksum": "dcp-checksum", "tables": ("dcp_table",)}
    dcp_only = _registry(version=7, plugins={"dcp": dcp}, tables={"dcp_table": _table("dcp_table")})
    DataHubStore(path, dcp_only).init_schema()

    ecp = {"version": 1, "checksum": "ecp-checksum", "tables": ("ecp_table",)}
    both = _registry(
        version=7,
        plugins={"dcp": dcp, "ecp": ecp},
        tables={"dcp_table": _table("dcp_table"), "ecp_table": _table("ecp_table")},
    )
    store = DataHubStore(path, both)
    store.init_schema()
    with store.connect() as conn:
        rows = dict(conn.execute(
            "SELECT plugin_id, schema_version FROM plugin_schema_versions"
        ).fetchall())
    assert rows == {"dcp": 7, "ecp": 1}


def test_same_plugin_version_checksum_change_is_rejected(tmp_path):
    path = tmp_path / "plugin_checksum.db"
    first = _registry(
        version=7,
        plugins={"dcp": {"version": 7, "checksum": "one", "tables": ("dcp_table",)}},
        tables={"dcp_table": _table("dcp_table")},
    )
    DataHubStore(path, first).init_schema()
    changed = _registry(
        version=7,
        plugins={"dcp": {"version": 7, "checksum": "two", "tables": ("dcp_table",)}},
        tables={"dcp_table": _table("dcp_table")},
    )
    with pytest.raises(SchemaMigrationError, match="plugin 'dcp'"):
        DataHubStore(path, changed).init_schema()
