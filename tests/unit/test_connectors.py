from __future__ import annotations

from dataclasses import replace

import pytest

from src.datahub.core.connectors import (
    ConnectorConfigError,
    build_connector,
    build_trigger_clients,
    connector_metadata,
    get_connector_factory,
    register_connector,
)
from src.datahub.core.specs import CommandSpec, ConnectorSpec, DisplaySpec, PluginSpec
from src.datahub.core.trigger_runtime import ExternalSyncClient


def _plugin(
    *,
    name: str = "demo",
    connector_type: str = "downloader_sync",
    base_url: str = "http://localhost:9000",
    trigger_type: str = "downloader_sync",
) -> PluginSpec:
    trigger = {"type": trigger_type}
    if trigger_type == "downloader_sync":
        trigger["job_type"] = "demo"
    return PluginSpec(
        name=name,
        version=1,
        display=DisplaySpec(label=name),
        connector=ConnectorSpec(type=connector_type, base_url=base_url),
        commands=(CommandSpec(name="run", trigger=trigger),),
    )


class TestConnectorFactory:
    def test_builtin_downloader_transport(self):
        client = build_connector(_plugin())
        assert isinstance(client, ExternalSyncClient)
        assert client.base_url == "http://localhost:9000"

    def test_unknown_transport_is_rejected(self):
        with pytest.raises(ConnectorConfigError, match="unsupported connector"):
            build_connector(_plugin(connector_type="carrier_pigeon"))

    def test_custom_factory_can_be_registered(self):
        marker = object()
        register_connector("test_custom", lambda spec: marker)
        try:
            assert build_connector(_plugin(connector_type="test_custom")) is marker
            assert get_connector_factory("test_custom") is not None
        finally:
            from src.datahub.core.connectors import _FACTORIES

            _FACTORIES.pop("test_custom", None)

    def test_plugin_handler_without_base_url_has_no_client(self):
        plugin = replace(
            _plugin(base_url="", trigger_type="plugin_handler"),
            commands=(CommandSpec(name="run", trigger={"type": "plugin_handler", "handler": "x:y"}),),
        )
        assert build_connector(plugin) is None
        assert build_trigger_clients([plugin]) == {}

    def test_downloader_without_base_url_fails_fast(self):
        plugin = _plugin(base_url="")
        with pytest.raises(ConnectorConfigError, match="no connector.base_url"):
            build_trigger_clients([plugin])

    def test_metadata_does_not_expose_base_url(self):
        metadata = connector_metadata([_plugin()])
        assert metadata == [{"plugin": "demo", "type": "downloader_sync", "configured": True}]

    def test_all_plugins_get_isolated_clients(self):
        clients = build_trigger_clients([
            _plugin(name="a", base_url="http://a"),
            _plugin(name="b", base_url="http://b"),
        ])
        assert set(clients) == {"a", "b"}
        assert clients["a"] is not clients["b"]
