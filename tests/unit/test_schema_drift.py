from __future__ import annotations

import pytest

from src.datahub.core.registry import SchemaRegistry
from src.datahub.core.specs import ColumnSpec, TableSpec
from src.datahub.storage.sqlite import DataHubStore, SchemaMigrationError


def _table(*, value_type: str = "string", extra: dict[str, ColumnSpec] | None = None) -> TableSpec:
    columns = {
        "id": ColumnSpec("id", "string", False),
        "value": ColumnSpec("value", value_type, True),
    }
    columns.update(extra or {})
    return TableSpec(
        table_name="t",
        dataset_key="ds",
        description="",
        write_mode="upsert",
        primary_key=("id",),
        scope_column_names=(),
        columns=columns,
    )


def _registry(version: int, table: TableSpec) -> SchemaRegistry:
    return SchemaRegistry(
        version=version,
        tables={"t": table},
        datasets={"ds"},
        raw={"version": version, "tables": {"t": {"columns": {name: {"type": col.type} for name, col in table.columns.items()}}}},
    )


def test_type_drift_is_rejected(tmp_path):
    path = tmp_path / "drift.db"
    DataHubStore(path, _registry(1, _table(value_type="string"))).init_schema()
    with pytest.raises(SchemaMigrationError, match="type drift"):
        DataHubStore(path, _registry(2, _table(value_type="number"))).init_schema()


def test_checksum_change_without_version_bump_is_rejected(tmp_path):
    path = tmp_path / "checksum.db"
    DataHubStore(path, _registry(1, _table())).init_schema()
    changed = _table(extra={"new_col": ColumnSpec("new_col", "string", True)})
    with pytest.raises(SchemaMigrationError, match="checksum changed"):
        DataHubStore(path, _registry(1, changed)).init_schema()


def test_not_null_column_cannot_be_added_implicitly(tmp_path):
    path = tmp_path / "notnull.db"
    DataHubStore(path, _registry(1, _table())).init_schema()
    changed = _table(extra={"required": ColumnSpec("required", "string", False)})
    with pytest.raises(SchemaMigrationError, match="NOT NULL column"):
        DataHubStore(path, _registry(2, changed)).init_schema()


def test_primary_key_change_requires_migration(tmp_path):
    path = tmp_path / "pk.db"
    DataHubStore(path, _registry(1, _table())).init_schema()
    changed = TableSpec(
        table_name="t",
        dataset_key="ds",
        description="",
        write_mode="upsert",
        primary_key=("value",),
        scope_column_names=(),
        columns=_table().columns,
    )
    with pytest.raises(SchemaMigrationError, match="unique index"):
        DataHubStore(path, _registry(2, changed)).init_schema()


def test_write_mode_change_to_append_requires_migration(tmp_path):
    path = tmp_path / "append.db"
    DataHubStore(path, _registry(1, _table())).init_schema()
    changed = TableSpec(
        table_name="t",
        dataset_key="ds",
        description="",
        write_mode="append",
        primary_key=("id",),
        scope_column_names=(),
        columns=_table().columns,
    )
    with pytest.raises(SchemaMigrationError, match="unique index"):
        DataHubStore(path, _registry(2, changed)).init_schema()
