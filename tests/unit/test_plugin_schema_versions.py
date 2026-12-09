from __future__ import annotations

import pytest
import yaml

from src.datahub.core.plugin_loader import load_plugin
from src.datahub.core.registry import SchemaRegistry, load_registry_from_plugins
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


@pytest.fixture
def plugin_database(tmp_path):
    folder = tmp_path / "demo"
    folder.mkdir()
    (folder / "plugin.yaml").write_text(
        "name: demo\nversion: 1\nconnector: {type: external_sync}\n", encoding="utf-8",
    )

    def store(version, *, changed=False, incompatible=False):
        columns = {"id": {"type": "integer" if incompatible else "string", "nullable": False}}
        if changed:
            columns["comment"] = {"type": "string", "nullable": True}
        settings = {"dataset_key": "ds", "write_mode": "upsert", "primary_key": ["id"], "columns": columns}
        if changed:
            settings["indexes"] = [["comment"]]
        (folder / "tables.yaml").write_text(
            yaml.safe_dump({"version": version, "tables": {"entries": settings}}), encoding="utf-8",
        )
        return DataHubStore(tmp_path / "demo.db", load_registry_from_plugins([load_plugin(folder)]))

    return store


def test_plugin_version_bump_adds_nullable_column_with_index(plugin_database):
    old = plugin_database(1)
    old.init_schema()
    upgraded = plugin_database(2, changed=True)
    upgraded.init_schema()
    upgraded.init_schema()
    assert upgraded._get_row("SELECT schema_version FROM plugin_schema_versions", ()) == {"schema_version": 2}
    assert "comment" in {row["name"] for row in upgraded._get_rows("PRAGMA table_info(entries)", ())}
    assert ("comment",) == tuple(
        row["name"] for row in upgraded._get_rows("PRAGMA index_info(idx_entries_comment)", ())
    )
    with pytest.raises(SchemaMigrationError, match="downgrade"):
        old.init_schema()


@pytest.mark.parametrize(("version", "incompatible", "error"), [(1, False, "checksum"), (2, True, "type drift")])
def test_rejected_plugin_migration_preserves_schema(plugin_database, version, incompatible, error):
    old = plugin_database(1)
    old.init_schema()
    before = old._get_rows("SELECT name, sql FROM sqlite_master ORDER BY name", ())
    versions = old._get_rows("SELECT * FROM plugin_schema_versions", ())
    changed = plugin_database(version, changed=True, incompatible=incompatible)
    with pytest.raises(SchemaMigrationError, match=error):
        changed.init_schema()
    assert old._get_rows("SELECT name, sql FROM sqlite_master ORDER BY name", ()) == before
    assert old._get_rows("SELECT * FROM plugin_schema_versions", ()) == versions
