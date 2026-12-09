"""Full plugin validation pipeline.

Manifest loading, per-plugin schema/connector checks and cross-plugin checks are
kept in one place so startup and /admin/plugins/validate cannot disagree.
"""

from __future__ import annotations

from pathlib import Path

from src.datahub.contracts.specs import PluginSpec
from src.datahub.core.connectors import build_trigger_clients
from src.datahub.core.registry import SchemaRegistry, load_registry_from_plugins
from src.datahub.plugin_runtime.manifest import (
    PluginLoadError,
    PluginLoadFailure,
    build_normalizer_map,
    load_plugins,
)


def prepare_plugins(
    plugins_dir: Path,
    *,
    strict: bool = False,
) -> tuple[list[PluginSpec], list[PluginLoadFailure], SchemaRegistry]:
    """Load and validate every plugin, isolating per-plugin failures.

    Manifest failures, per-plugin schema failures and connector failures are
    reported and the plugin is skipped. Cross-plugin conflicts (duplicate
    route/normalizer/table) are fatal because there is no safe owner to choose.
    """
    loaded, failures = load_plugins(plugins_dir, strict=strict)
    valid: list[PluginSpec] = []
    for plugin in loaded:
        try:
            load_registry_from_plugins([plugin])
            build_normalizer_map([plugin])
            build_trigger_clients([plugin])
        except Exception as exc:
            message = f"failed to validate plugin {plugin.name}: {exc}"
            if strict:
                raise PluginLoadError(message) from exc
            failures.append(PluginLoadFailure(directory=plugin.name, error=str(exc)))
            continue
        valid.append(plugin)

    try:
        registry = load_registry_from_plugins(valid)
        build_normalizer_map(valid)
        build_trigger_clients(valid)
    except Exception as exc:
        if strict:
            raise PluginLoadError(f"cross-plugin validation failed: {exc}") from exc
        raise PluginLoadError(f"cross-plugin validation failed: {exc}") from exc
    return valid, failures, registry
