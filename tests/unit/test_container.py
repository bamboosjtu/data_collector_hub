from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from unittest.mock import Mock

import pytest

from deploy import container
from src.datahub.plugin_runtime.manifest import PluginLoadError
from src.datahub.plugin_runtime.validation import prepare_plugins
from src.datahub.settings import Settings
from src.datahub.storage.sqlite import DataHubStore


def test_connector_override_and_host_defaults(monkeypatch):
    monkeypatch.delenv("DATAHUB_CONNECTOR_DCP_URL", raising=False)
    plugins, _, _ = prepare_plugins(Settings.plugin_dir, strict=True)
    assert plugins[0].connector.base_url == "http://localhost:8010"
    monkeypatch.setenv("DATAHUB_CONNECTOR_DCP_URL", "http://producer:8010/")
    plugins, _, _ = prepare_plugins(Settings.plugin_dir, strict=True)
    assert plugins[0].connector.base_url == "http://producer:8010"
    for value in ["", "file:///config", "http://username:password@host", "http://host:65536"]:
        monkeypatch.setenv("DATAHUB_CONNECTOR_DCP_URL", value)
        with pytest.raises(PluginLoadError):
            prepare_plugins(Settings.plugin_dir, strict=True)


def test_file_key_requires_unambiguous_configuration(tmp_path, monkeypatch):
    key = tmp_path / "secret"
    monkeypatch.setenv("DATAHUB_CALLBACK_API_KEY_FILE", str(key))
    monkeypatch.delenv("DATAHUB_CALLBACK_API_KEY", raising=False)
    with pytest.raises(FileNotFoundError):
        Settings.from_env()
    key.write_text("  ", encoding="utf-8")
    with pytest.raises(RuntimeError, match="empty"):
        Settings.from_env()
    key.write_text("value\n", encoding="utf-8")
    assert Settings.from_env().callback_api_key == "value"
    monkeypatch.setenv("DATAHUB_CALLBACK_API_KEY", "different")
    with pytest.raises(RuntimeError, match="only one"):
        Settings.from_env()


def test_bootstrap_scopes_no_reissue_or_revocation_bypass(tmp_path, capsys):
    db, secret = tmp_path / "test.db", tmp_path / "key"
    container.initialize(db, secret, Settings.plugin_dir)
    printed = capsys.readouterr().out
    keys = dict(line.split("=", 1) for line in printed.splitlines() if "=" in line)
    token = secret.read_text(encoding="utf-8")
    assert token and token not in printed
    _, _, registry = prepare_plugins(Settings.plugin_dir, strict=True)
    store = DataHubStore(db, registry)
    assert store.get_api_key_scopes(token) == ["ingestion"]
    assert store.get_api_key_scopes(keys["admin"]) == ["admin"]
    assert store.get_api_key_scopes(keys["ingestion"]) == ["ingestion"]
    assert store.get_api_key_scopes("dev-admin-key") is None
    container.initialize(db, secret, Settings.plugin_dir)
    assert keys["admin"] not in capsys.readouterr().out
    assert len(store.list_api_keys()) == 3
    store.revoke_api_key(next(k["key_id"] for k in store.list_api_keys() if k["name"] == "compose-callback"))
    with pytest.raises(SystemExit, match="active"):
        container.initialize(db, secret, Settings.plugin_dir)
    secret.unlink()
    with pytest.raises(SystemExit, match="Restore"):
        container.initialize(db, secret, Settings.plugin_dir)


def test_restore_requires_matching_callback(tmp_path):
    db, backup, secret = tmp_path / "test.db", tmp_path / "copy.db", tmp_path / "callback"
    container.initialize(backup, secret, Settings.plugin_dir)
    with pytest.raises(SystemExit, match="active"):
        container.restore(backup, db, "wrong")
    assert not db.exists()
    container.restore(backup, db, secret.read_text())
    with closing(sqlite3.connect(db)) as conn:
        assert conn.execute("SELECT COUNT(*) FROM api_keys").fetchone()[0] == 3


@pytest.mark.parametrize("change", [{"status": "degraded"}, {"tables": 0}, {"plugins_failed": 1},
                                    {"fanout_scheduler": "unknown"}, {"db": "error"},
                                    {"scheduler_enabled": True}, {"status_poller": "unknown"}])
def test_health_requires_ready_components(monkeypatch, change):
    from io import BytesIO

    opener = Mock()
    monkeypatch.setattr(container, "build_opener", lambda *_: opener)
    data = {"status": "ok", "tables": 12, "db": "ok", "plugins_failed": 0,
            "fanout_scheduler": "running", "status_poller": "running"}
    opener.open.return_value = BytesIO(json.dumps(data).encode())
    container.check_health()
    opener.open.return_value = BytesIO(json.dumps({**data, **change}).encode())
    with pytest.raises(SystemExit):
        container.check_health()
