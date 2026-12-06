"""Static consistency checks for the DCP plugin assets (UTF-8 on all platforms)."""

from __future__ import annotations

from pathlib import Path

import yaml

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
