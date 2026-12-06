"""Static consistency checks and manifest validation for plugin assets."""

from __future__ import annotations

import textwrap
from pathlib import Path

import pytest
import yaml

from src.datahub.core.plugin_loader import load_plugin

PLUGIN_DIR = Path(__file__).resolve().parents[2] / "plugins"


def _load(name: str) -> dict:
    return yaml.safe_load((PLUGIN_DIR / "dcp" / name).read_text(encoding="utf-8"))


class TestDcpPluginAssets:
    def test_tables_are_registered(self):
        tables = _load("tables.yaml")["tables"]
        assert "dcp_project_line_sections" in tables
        assert "dcp_project_line_section" not in tables

    def test_line_section_normalizer_source(self):
        plugin = _load("plugin.yaml")
        normalizers = [n for n in plugin.get("normalizers", []) if "line_section" in n["handler"]]
        assert len(normalizers) == 1
        assert normalizers[0]["source_table"] == "dcp_project_line_section"

    def test_plans_are_declared_in_plugin_not_core(self):
        plugin = _load("plugin.yaml")
        names = {plan["name"] for plan in plugin.get("plans", [])}
        assert {"dcp_initial_full_load", "dcp_daily_update"} <= names

    def test_transient_keywords_are_plugin_declared(self):
        plugin = _load("plugin.yaml")
        keywords = set(plugin.get("transient_error_keywords", []))
        assert "dcp_client_expired" in keywords
        assert "slot_unavailable" in keywords


def _write_manifest(tmp_path: Path, manifest: str) -> Path:
    (tmp_path / "plugin.yaml").write_text(textwrap.dedent(manifest), encoding="utf-8")
    return tmp_path


class TestManifestValidation:
    def test_unknown_top_level_key_is_rejected(self, tmp_path):
        _write_manifest(tmp_path, """
            name: p
            version: 1
            connector: {type: downloader_sync}
            unexpected: true
        """)
        with pytest.raises(ValueError, match="unknown plugin.yaml top-level"):
            load_plugin(tmp_path)

    def test_downloader_command_requires_job_type(self, tmp_path):
        _write_manifest(tmp_path, """
            name: p
            version: 1
            connector: {type: downloader_sync}
            commands:
              - name: c
                trigger: {type: downloader_sync}
        """)
        with pytest.raises(ValueError, match="requires job_type"):
            load_plugin(tmp_path)

    def test_route_limits_are_validated(self, tmp_path):
        _write_manifest(tmp_path, """
            name: p
            version: 1
            connector: {type: downloader_sync}
            query_routes:
              - path: /api/v1/x
                table: t
                default_limit: 100
                max_limit: 10
        """)
        with pytest.raises(ValueError, match="cannot exceed max_limit"):
            load_plugin(tmp_path)

    def test_plan_requires_steps(self, tmp_path):
        _write_manifest(tmp_path, """
            name: p
            version: 1
            connector: {type: downloader_sync}
            plans:
              - name: daily
                schedule_type: daily
                schedule_time: "02:00"
                steps: []
        """)
        with pytest.raises(ValueError, match="at least one step"):
            load_plugin(tmp_path)
