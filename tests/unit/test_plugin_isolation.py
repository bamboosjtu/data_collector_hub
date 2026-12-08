from __future__ import annotations

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from src.datahub.app import create_app
from src.datahub.core.plugin_loader import PluginLoadError, load_plugins
from src.datahub.core.plugin_validation import prepare_plugins
from src.datahub.settings import Settings


def _write_plugin(root: Path, dirname: str, *, name: str = "good", version: int = 1) -> None:
    path = root / dirname
    path.mkdir(parents=True)
    (path / "plugin.yaml").write_text(
        f"""
name: {name}
version: {version}
display:
  label: {name}
connector:
  type: external_sync
""",
        encoding="utf-8",
    )


class TestPluginIsolation:
    def test_bad_plugin_is_skipped_in_non_strict_mode(self, tmp_path):
        _write_plugin(tmp_path, "good", name="good")
        _write_plugin(tmp_path, "bad", name="bad", version=0)
        loaded, failures = load_plugins(tmp_path, strict=False)
        assert [plugin.name for plugin in loaded] == ["good"]
        assert len(failures) == 1
        assert failures[0].directory == "bad"
        assert "version" in failures[0].error

    def test_strict_mode_keeps_fail_fast(self, tmp_path):
        _write_plugin(tmp_path, "bad", name="bad", version=0)
        with pytest.raises(PluginLoadError):
            load_plugins(tmp_path, strict=True)

    def test_bad_tables_yaml_is_isolated(self, tmp_path):
        _write_plugin(tmp_path, "good", name="good")
        bad = tmp_path / "bad-tables"
        bad.mkdir()
        (bad / "plugin.yaml").write_text(
            """
name: bad-tables
version: 1
display: {label: bad-tables}
connector: {type: external_sync}
""",
            encoding="utf-8",
        )
        (bad / "tables.yaml").write_text(
            """
version: 1
tables:
  bad:
    dataset_key: ds
    description: ""
    write_mode: upsert
    primary_key: [id]
    scope_column_names: []
    indexes: [[missing]]
    columns:
      id: {type: string, nullable: false}
""",
            encoding="utf-8",
        )
        loaded, failures, registry = prepare_plugins(tmp_path)
        assert [plugin.name for plugin in loaded] == ["good"]
        assert len(failures) == 1
        assert "index references unknown column" in failures[0].error
        assert "bad" not in registry.tables

    def test_invalid_connector_base_url_is_rejected(self, tmp_path):
        path = tmp_path / "bad-url"
        path.mkdir()
        (path / "plugin.yaml").write_text(
            """
name: bad-url
version: 1
display: {label: bad-url}
connector:
  type: external_sync
  base_url: localhost:9000
""",
            encoding="utf-8",
        )
        with pytest.raises(PluginLoadError, match="absolute http"):
            load_plugins(tmp_path, strict=True)

    def test_duplicate_name_is_isolated(self, tmp_path):
        _write_plugin(tmp_path, "first", name="same")
        _write_plugin(tmp_path, "second", name="same")
        loaded, failures = load_plugins(tmp_path, strict=False)
        assert len(loaded) == 1
        assert len(failures) == 1
        assert "duplicate plugin name" in failures[0].error

    def test_app_starts_with_failed_plugin_and_reports_degraded(self, tmp_path):
        plugins_dir = tmp_path / "plugins"
        _write_plugin(plugins_dir, "good", name="good")
        _write_plugin(plugins_dir, "bad", name="bad", version=0)
        app = create_app(Settings(
            db_path=tmp_path / "hub.db",
            plugin_dir=plugins_dir,
            callback_base_url="http://localhost:8000",
            callback_api_key="test-key",
            dev_mode=True,
            strict_plugins=False,
        ))
        assert [plugin.name for plugin in app.state.plugins] == ["good"]
        assert len(app.state.plugin_failures) == 1
        with TestClient(app) as client:
            health = client.get("/health/ready").json()
            assert health["status"] == "degraded"
            assert health["plugins_failed"] == 1
            assert health["plugin_failures"][0]["directory"] == "bad"
            validation = client.post(
                "/admin/plugins/validate",
                headers={"X-API-Key": "dev-admin-key"},
            )
            assert validation.status_code == 200
            assert validation.json()["loaded"] == ["good"]
            assert validation.json()["applied"] is False

    def test_app_strict_mode_fails_fast(self, tmp_path):
        plugins_dir = tmp_path / "plugins"
        _write_plugin(plugins_dir, "bad", name="bad", version=0)
        with pytest.raises(PluginLoadError):
            create_app(Settings(
                db_path=tmp_path / "hub.db",
                plugin_dir=plugins_dir,
                callback_base_url="http://localhost:8000",
                callback_api_key="test-key",
                dev_mode=True,
                strict_plugins=True,
            ))
