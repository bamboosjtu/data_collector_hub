"""Shared test fixtures and session cleanup."""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest

from src.datahub.core.plugin_loader import build_scope_map, load_all_plugins
from src.datahub.core.registry import SchemaRegistry, load_registry_from_plugins
from src.datahub.settings import Settings
from src.datahub.storage.sqlite import DataHubStore

ARTIFACT_DIR = Path(__file__).resolve().parent / ".artifacts"


@pytest.fixture
def store_factory(tmp_path):
    """Create an isolated SQLite store with an empty registry."""

    def make(
        registry: SchemaRegistry | None = None,
        *,
        name: str = "test.db",
        scope_mappings: dict[str, dict[str, str]] | None = None,
        init: bool = True,
        dev_mode: bool = True,
    ) -> DataHubStore:
        active_registry = registry or SchemaRegistry(version=1, tables={}, datasets=set(), raw={})
        store = DataHubStore(tmp_path / name, active_registry, scope_mappings=scope_mappings)
        if init:
            store.init_schema(dev_mode=dev_mode)
        return store

    return make


@pytest.fixture
def plugin_store_factory(tmp_path):
    """Create a store using the real plugins/ schema."""

    def make(name: str = "plugin.db") -> DataHubStore:
        plugins = load_all_plugins(Settings.plugin_dir)
        registry = load_registry_from_plugins(plugins)
        store = DataHubStore(
            tmp_path / name,
            registry,
            scope_mappings=build_scope_map(plugins),
        )
        store.init_schema(dev_mode=True)
        return store

    return make


@pytest.fixture(scope="session", autouse=True)
def cleanup_test_artifacts():
    shutil.rmtree(ARTIFACT_DIR, ignore_errors=True)
    yield
    shutil.rmtree(ARTIFACT_DIR, ignore_errors=True)
