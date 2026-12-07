from __future__ import annotations

from pathlib import Path

import pytest

from src.datahub.core.plugin_loader import build_scope_map, load_all_plugins
from src.datahub.core.registry import load_registry, load_registry_from_plugins
from src.datahub.storage.sqlite import DataHubStore


def test_query_filter_indexes_are_created(tmp_path):
    plugins = load_all_plugins(Path("plugins"))
    registry = load_registry_from_plugins(plugins)
    store = DataHubStore(tmp_path / "indexes.db", registry, scope_mappings=build_scope_map(plugins))
    store.init_schema(dev_mode=True)
    with store.connect() as conn:
        names = {
            row["name"]
            for row in conn.execute("PRAGMA index_list('dcp_safe_daily_meeting')").fetchall()
        }
        assert "idx_dcp_safe_daily_meeting_date_provinceCode" in names
        assert "idx_dcp_safe_daily_meeting_biddingSectionCode" in names
        assert "idx_dcp_safe_daily_meeting_leaderName" in names

        plan_index_names = {
            row["name"]
            for row in conn.execute("PRAGMA index_list('dcp_plan_year_project')").fetchall()
        }
        assert "idx_dcp_plan_year_project_prjCode" in plan_index_names


def test_invalid_index_column_is_rejected(tmp_path):
    path = tmp_path / "tables.yaml"
    path.write_text(
        """
version: 1
tables:
  t:
    dataset_key: ds
    description: ""
    write_mode: upsert
    primary_key: [id]
    scope_column_names: []
    indexes: [[missing_col]]
    columns:
      id: {type: string, nullable: false}
""",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="index references unknown column"):
        load_registry(path)
