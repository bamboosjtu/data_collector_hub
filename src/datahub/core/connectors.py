"""Connector factory: map plugin-declared connector types to clients.

The core only depends on the ``ConnectorClient`` protocol. A plugin can use the
built-in ``external_sync`` transport, while future plugins can register another
factory during bootstrap without changing ``JobService`` or ``app.py``.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from src.datahub.adapters.producer.http_sync import ExternalSyncClient
from src.datahub.contracts.collector import ConnectorClient
from src.datahub.contracts.specs import ConnectorSpec, PluginSpec

ConnectorFactory = Callable[[ConnectorSpec], ConnectorClient]

_FACTORIES: dict[str, ConnectorFactory] = {
    # downloader_sync is the historical manifest value; external_sync is the
    # generic name. Both use the same HTTP /sync transport.
    "downloader_sync": ExternalSyncClient,
    "external_sync": ExternalSyncClient,
    "http_json": ExternalSyncClient,
}


class ConnectorConfigError(ValueError):
    """Raised when a plugin declares a connector that cannot be built."""


def register_connector(connector_type: str, factory: ConnectorFactory) -> None:
    """Register (or replace) a connector factory.

    Intended for application bootstrap/tests, not request handling.
    """
    key = connector_type.strip()
    if not key:
        raise ValueError("connector type must be non-empty")
    _FACTORIES[key] = factory


def get_connector_factory(connector_type: str) -> ConnectorFactory:
    try:
        return _FACTORIES[connector_type]
    except KeyError as exc:
        known = ", ".join(sorted(_FACTORIES))
        raise ConnectorConfigError(
            f"unsupported connector type {connector_type!r}; known types: {known}"
        ) from exc


def build_connector(plugin: PluginSpec) -> ConnectorClient | None:
    """Build the client for one plugin, or None when it declares no base_url."""
    connector = plugin.connector
    if not connector.base_url:
        return None
    factory = get_connector_factory(connector.type)
    client = factory(connector)
    if client is None:
        raise ConnectorConfigError(
            f"connector factory {connector.type!r} returned no client for plugin {plugin.name!r}"
        )
    return client


def build_trigger_clients(plugins: list[PluginSpec]) -> dict[str, ConnectorClient]:
    """Build one connector client per plugin that has a transport configured.

    Raises ``ConnectorConfigError`` for an unknown transport or a plugin whose
    connector is required by a downloader_sync command but cannot be built.
    """
    clients: dict[str, ConnectorClient] = {}
    for plugin in plugins:
        client = build_connector(plugin)
        if client is None:
            if any(command.trigger.get("type", "downloader_sync") == "downloader_sync" for command in plugin.commands):
                raise ConnectorConfigError(
                    f"plugin {plugin.name!r} has downloader_sync commands but no connector.base_url"
                )
            continue
        clients[plugin.name] = client
    return clients


def connector_metadata(plugins: list[PluginSpec]) -> list[dict[str, Any]]:
    """Describe plugin transports for health/ops without exposing secrets."""
    return [
        {
            "plugin": plugin.name,
            "type": plugin.connector.type,
            "configured": bool(plugin.connector.base_url),
        }
        for plugin in plugins
    ]
