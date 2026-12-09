"""Compatibility imports for existing DataHub extensions."""

from src.datahub.plugin_runtime.manifest import (
    CommandSpec as CommandSpec,
)
from src.datahub.plugin_runtime.manifest import (
    ConnectorSpec as ConnectorSpec,
)
from src.datahub.plugin_runtime.manifest import (
    DisplaySpec as DisplaySpec,
)
from src.datahub.plugin_runtime.manifest import (
    NormalizerSpec as NormalizerSpec,
)
from src.datahub.plugin_runtime.manifest import (
    PlanSpec as PlanSpec,
)
from src.datahub.plugin_runtime.manifest import (
    PluginLoadError as PluginLoadError,
)
from src.datahub.plugin_runtime.manifest import (
    PluginLoadFailure as PluginLoadFailure,
)
from src.datahub.plugin_runtime.manifest import (
    PluginSpec as PluginSpec,
)
from src.datahub.plugin_runtime.manifest import (
    QueryRouteSpec as QueryRouteSpec,
)
from src.datahub.plugin_runtime.manifest import (
    ScopeMapping as ScopeMapping,
)
from src.datahub.plugin_runtime.manifest import (
    build_normalizer_map as build_normalizer_map,
)
from src.datahub.plugin_runtime.manifest import (
    build_scope_map as build_scope_map,
)
from src.datahub.plugin_runtime.manifest import (
    find_command as find_command,
)
from src.datahub.plugin_runtime.manifest import (
    find_plugin_for_job as find_plugin_for_job,
)
from src.datahub.plugin_runtime.manifest import (
    load_all_plugins as load_all_plugins,
)
from src.datahub.plugin_runtime.manifest import (
    load_normalizer_handler as load_normalizer_handler,
)
from src.datahub.plugin_runtime.manifest import (
    load_plugin as load_plugin,
)
from src.datahub.plugin_runtime.manifest import (
    load_plugins as load_plugins,
)
