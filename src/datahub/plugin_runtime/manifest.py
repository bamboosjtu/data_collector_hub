from __future__ import annotations

import importlib
import keyword
import logging
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlparse
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml

from src.datahub.contracts.specs import (
    CommandSpec,
    ConnectorSpec,
    DisplaySpec,
    NormalizerSpec,
    PlanSpec,
    PluginSpec,
    QueryRouteSpec,
    ScopeMapping,
)

logger = logging.getLogger(__name__)

_TOP_LEVEL_KEYS = frozenset({
    "name", "version", "display", "connector", "commands", "normalizers",
    "plans", "transient_error_keywords", "scope_mappings", "query_routes",
})
_COMMAND_KEYS = frozenset({
    "name", "job_type", "description", "required_params", "trigger", "enabled",
    "max_concurrency", "max_concurrency_limit", "cooldown_seconds",
})
_TRIGGER_KEYS = frozenset({"type", "job_type", "handler", "context"})
_ROUTE_KEYS = frozenset({"path", "table", "query_filters", "default_limit", "max_limit"})
_NORMALIZER_KEYS = frozenset({"source_table", "targets", "handler"})
_PLAN_KEYS = frozenset({
    "name", "description", "schedule_type", "schedule_time", "timezone", "enabled",
    "wait_timeout_seconds", "poll_interval_seconds", "steps",
})
_SCOPE_KEYS = frozenset({"table", "map"})
_CONNECTOR_KEYS = frozenset({"type", "base_url", "base_url_env", "timeout_seconds"})
_DISPLAY_KEYS = frozenset({"label", "description"})


class PluginLoadError(ValueError):
    """Raised when a plugin directory cannot be loaded."""


@dataclass(frozen=True)
class PluginLoadFailure:
    """One plugin directory that was skipped or failed validation."""

    directory: str
    error: str


def _reject_unknown(item: dict, allowed: frozenset[str], where: str) -> None:
    unknown = sorted(set(item) - allowed)
    if unknown:
        raise ValueError(f"unknown {where} keys: {', '.join(unknown)}")


def _require_mapping(value: Any, where: str) -> dict:
    if not isinstance(value, dict):
        raise ValueError(f"{where} must be a mapping")
    return value


def load_plugin(plugin_dir: Path) -> PluginSpec:
    config_path = plugin_dir / "plugin.yaml"
    payload = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
    if not isinstance(payload, dict):
        raise ValueError(f"{config_path} must contain a YAML mapping")
    _reject_unknown(payload, _TOP_LEVEL_KEYS, "plugin.yaml top-level")
    _validate_manifest(payload)

    display_payload = _require_mapping(payload.get("display") or {}, "display")
    connector_payload = _require_mapping(payload.get("connector") or {}, "connector")

    plugin = PluginSpec(
        name=str(payload.get("name", plugin_dir.name)),
        version=int(payload.get("version", 1)),
        display=DisplaySpec(
            label=str(display_payload.get("label", plugin_dir.name)),
            description=str(display_payload.get("description", "")),
        ),
        connector=ConnectorSpec(
            type=str(connector_payload.get("type", "external_sync")),
            base_url=str(connector_payload.get("base_url", "")).rstrip("/"),
            timeout_seconds=int(connector_payload.get("timeout_seconds", 30)),
        ),
        commands=tuple(_parse_command(item) for item in (payload.get("commands") or [])),
        query_routes=tuple(_parse_query_route(item) for item in (payload.get("query_routes") or [])),
        scope_mappings=tuple(_parse_scope_mapping(item) for item in (payload.get("scope_mappings") or [])),
        normalizers=tuple(_parse_normalizer(item) for item in (payload.get("normalizers") or [])),
        plans=tuple(_parse_plan(item) for item in (payload.get("plans") or [])),
        transient_error_keywords=tuple(
            str(item).lower() for item in (payload.get("transient_error_keywords") or [])
        ),
        tables_path=(plugin_dir / "tables.yaml") if (plugin_dir / "tables.yaml").exists() else None,
    )
    _validate_plugin(plugin)
    return plugin


def load_plugins(
    plugins_dir: Path,
    *,
    strict: bool = False,
) -> tuple[list[PluginSpec], list[PluginLoadFailure]]:
    """Load plugin directories with per-plugin isolation.

    With ``strict=False`` (the default at app startup), a bad or duplicate
    plugin is skipped and reported to the caller/health endpoint. With
    ``strict=True`` the first error raises ``PluginLoadError``.
    """
    if not plugins_dir.is_dir():
        return [], []
    plugins: list[PluginSpec] = []
    failures: list[PluginLoadFailure] = []
    seen: dict[str, Path] = {}
    for item in sorted(plugins_dir.iterdir()):
        if not item.is_dir() or not (item / "plugin.yaml").exists():
            continue
        try:
            plugin = load_plugin(item)
        except Exception as exc:
            message = f"failed to load plugin directory {item.name}: {exc}"
            if strict:
                raise PluginLoadError(message) from exc
            logger.error("%s", message)
            failures.append(PluginLoadFailure(directory=item.name, error=str(exc)))
            continue
        if plugin.name in seen:
            message = f"duplicate plugin name {plugin.name!r} in {seen[plugin.name].name} and {item.name}"
            if strict:
                raise PluginLoadError(message)
            logger.error("%s", message)
            failures.append(PluginLoadFailure(directory=item.name, error=message))
            continue
        seen[plugin.name] = item
        plugins.append(plugin)
    return plugins, failures


def load_all_plugins(plugins_dir: Path) -> list[PluginSpec]:
    """Strict loader retained for callers that require a complete plugin set."""
    plugins, failures = load_plugins(plugins_dir, strict=True)
    assert not failures
    return plugins


def build_scope_map(plugins: list[PluginSpec]) -> dict[str, dict[str, str]]:
    result: dict[str, dict[str, str]] = {}
    for plugin in plugins:
        for mapping in plugin.scope_mappings:
            result[mapping.table] = dict(mapping.map)
    return result


def build_normalizer_map(plugins: list[PluginSpec]) -> dict[str, tuple[NormalizerSpec, PluginSpec]]:
    """Build source_table -> (NormalizerSpec, PluginSpec) mapping."""
    result: dict[str, tuple[NormalizerSpec, PluginSpec]] = {}
    for plugin in plugins:
        for norm in plugin.normalizers:
            if norm.source_table in result:
                raise ValueError(f"duplicate normalizer source_table: {norm.source_table}")
            result[norm.source_table] = (norm, plugin)
    return result


def find_command(plugins: list[PluginSpec], name: str) -> CommandSpec | None:
    for plugin in plugins:
        for command in plugin.commands:
            if command.name == name and command.enabled:
                return command
    return None


def find_plugin_for_job(plugins: list[PluginSpec], name: str) -> PluginSpec | None:
    for plugin in plugins:
        if any(command.name == name and command.enabled for command in plugin.commands):
            return plugin
    return None


def load_normalizer_handler(plugin: PluginSpec, normalizer: NormalizerSpec) -> Any:
    """Load normalizer handler function, restricted to the plugin's own module path.

    Handler format in YAML: ``<plugin>.normalizers:<function>``
    The prefix before the dot must match the plugin name.
    """
    handler_ref = normalizer.handler
    if ":" not in handler_ref:
        raise ValueError(f"normalizer handler must be in 'module:function' format, got: {handler_ref}")
    module_part, func_name = handler_ref.split(":", 1)
    prefix = module_part.split(".")[0]
    if prefix != plugin.name:
        raise ValueError(
            f"normalizer handler '{handler_ref}' must be scoped to plugin '{plugin.name}' "
            f"(expected prefix '{plugin.name}.xxx', got '{prefix}')"
        )
    full_module = f"plugins.{module_part}"
    try:
        mod = importlib.import_module(full_module)
    except ImportError as exc:
        raise ImportError(f"cannot import normalizer module '{full_module}': {exc}") from exc
    handler = getattr(mod, func_name, None)
    if handler is None:
        raise AttributeError(f"module '{full_module}' has no function '{func_name}'")
    return handler


def _validate_manifest(payload: dict[str, Any]) -> None:
    name = payload.get("name")
    if not isinstance(name, str) or not name.strip():
        raise ValueError("plugin.yaml requires a non-empty name")
    version = payload.get("version")
    if not isinstance(version, int) or isinstance(version, bool) or version < 1:
        raise ValueError("plugin.yaml version must be a positive integer")

    display = _require_mapping(payload.get("display") or {}, "display")
    _reject_unknown(display, _DISPLAY_KEYS, "display")
    connector = _require_mapping(payload.get("connector") or {}, "connector")
    _reject_unknown(connector, _CONNECTOR_KEYS, "connector")
    env_name = connector.get("base_url_env")
    if env_name is not None:
        if not isinstance(env_name, str) or not env_name.startswith("DATAHUB_CONNECTOR_") or not env_name.isidentifier():
            raise ValueError("connector.base_url_env must name a DATAHUB_CONNECTOR_* variable")
        if env_name in os.environ:
            override = os.environ[env_name].strip()
            if not override:
                raise ValueError(f"{env_name} must not be empty")
            connector["base_url"] = override
    connector_type = connector.get("type")
    if not isinstance(connector_type, str) or not connector_type.strip():
        raise ValueError("connector.type must be a non-empty string")
    timeout = connector.get("timeout_seconds", 30)
    if not isinstance(timeout, int) or isinstance(timeout, bool) or timeout <= 0:
        raise ValueError("connector.timeout_seconds must be a positive integer")
    base_url = connector.get("base_url")
    if base_url:
        if not isinstance(base_url, str):
            raise ValueError("connector.base_url must be a string")
        parsed = urlparse(base_url)
        if (parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.username is not None
                or parsed.query or parsed.fragment or any(c.isspace() for c in base_url) or parsed.port == 0):
            raise ValueError("connector.base_url must be an absolute http(s) URL")

    for item in payload.get("commands") or []:
        item = _require_mapping(item, "command")
        _reject_unknown(item, _COMMAND_KEYS, "command")
        if not isinstance(item.get("name"), str) or not item["name"].strip():
            raise ValueError("command.name must be a non-empty string")
        required = item.get("required_params") or []
        if not isinstance(required, list) or not all(isinstance(param, str) for param in required):
            raise ValueError(f"command {item['name']} required_params must be a list of strings")
        trigger = _require_mapping(item.get("trigger") or {}, f"command {item['name']} trigger")
        _reject_unknown(trigger, _TRIGGER_KEYS, f"command {item['name']} trigger")
        trigger_type = trigger.get("type", "downloader_sync")
        if trigger_type not in {"downloader_sync", "plugin_handler"}:
            raise ValueError(f"command {item['name']} has unsupported trigger type: {trigger_type}")
        if "context" in trigger and (trigger_type != "plugin_handler" or trigger["context"] != "operations"):
            raise ValueError(f"command {item['name']} context must be operations for a plugin_handler")
        if trigger_type == "downloader_sync" and not trigger.get("job_type"):
            raise ValueError(f"command {item['name']} downloader_sync trigger requires job_type")
        if trigger_type == "plugin_handler":
            handler = trigger.get("handler")
            if not isinstance(handler, str) or ":" not in handler:
                raise ValueError(f"command {item['name']} plugin_handler trigger requires module:function handler")
        for field in ("max_concurrency", "max_concurrency_limit"):
            value = item.get(field)
            if value is not None and (not isinstance(value, int) or isinstance(value, bool) or value < 1):
                raise ValueError(f"command {item['name']} {field} must be a positive integer")
        cooldown = item.get("cooldown_seconds")
        if cooldown is not None and (not isinstance(cooldown, (int, float)) or cooldown < 0):
            raise ValueError(f"command {item['name']} cooldown_seconds must be >= 0")

    for item in payload.get("query_routes") or []:
        item = _require_mapping(item, "query route")
        _reject_unknown(item, _ROUTE_KEYS, "query route")
        path = item.get("path")
        if not isinstance(path, str) or not path.startswith("/") or " " in path:
            raise ValueError(f"query route path is invalid: {path!r}")
        if not isinstance(item.get("table"), str) or not item["table"]:
            raise ValueError(f"query route {path} requires table")
        mapping = item.get("query_filters") or {}
        if not isinstance(mapping, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in mapping.items()):
            raise ValueError(f"query route {path} query_filters must map column names to parameter names")
        reserved = {"request", "limit", "offset"}
        if len(set(mapping.values())) != len(mapping):
            raise ValueError(f"query route {path} has duplicate query parameter names")
        for param_name in mapping.values():
            if not param_name.isidentifier() or keyword.iskeyword(param_name) or param_name in reserved:
                raise ValueError(f"query route {path} has invalid query parameter name: {param_name!r}")
        default_limit = item.get("default_limit", 200)
        max_limit = item.get("max_limit", 200)
        for label, value in (("default_limit", default_limit), ("max_limit", max_limit)):
            if not isinstance(value, int) or isinstance(value, bool) or value < 1:
                raise ValueError(f"query route {path} {label} must be a positive integer")
        if default_limit > max_limit:
            raise ValueError(f"query route {path} default_limit cannot exceed max_limit")

    for item in payload.get("normalizers") or []:
        item = _require_mapping(item, "normalizer")
        _reject_unknown(item, _NORMALIZER_KEYS, "normalizer")
        if not isinstance(item.get("source_table"), str) or not item["source_table"]:
            raise ValueError("normalizer.source_table is required")
        targets = item.get("targets")
        if not isinstance(targets, list) or not targets or not all(isinstance(t, str) for t in targets):
            raise ValueError(f"normalizer {item['source_table']} targets must be a non-empty list of strings")
        handler = item.get("handler")
        if not isinstance(handler, str) or ":" not in handler:
            raise ValueError(f"normalizer {item['source_table']} handler must be module:function")

    for item in payload.get("plans") or []:
        item = _require_mapping(item, "plan")
        _reject_unknown(item, _PLAN_KEYS, "plan")
        if not isinstance(item.get("name"), str) or not item["name"].strip():
            raise ValueError("plan.name must be a non-empty string")
        for field in ("wait_timeout_seconds", "poll_interval_seconds"):
            value = item.get(field)
            if value is not None and (not isinstance(value, (int, float)) or value <= 0):
                raise ValueError(f"plan {item['name']} {field} must be > 0")
        steps = item.get("steps")
        if not isinstance(steps, list) or not steps:
            raise ValueError(f"plan {item['name']} requires at least one step")
        for step in steps:
            step = _require_mapping(step, f"plan {item['name']} step")
            _reject_unknown(step, frozenset({"command", "params", "wait_for_terminal", "wait_timeout_seconds"}), "plan step")
            if not isinstance(step.get("command"), str) or not step["command"]:
                raise ValueError(f"plan {item['name']} step requires command")
            if not isinstance(step.get("params", {}), dict):
                raise ValueError(f"plan {item['name']} step params must be a mapping")

    for item in payload.get("scope_mappings") or []:
        item = _require_mapping(item, "scope mapping")
        _reject_unknown(item, _SCOPE_KEYS, "scope mapping")
        if not isinstance(item.get("table"), str) or not item["table"]:
            raise ValueError("scope mapping requires table")
        if not isinstance(item.get("map", {}), dict):
            raise ValueError(f"scope mapping for {item['table']} map must be a mapping")

    keywords = payload.get("transient_error_keywords") or []
    if not isinstance(keywords, list) or not all(isinstance(keyword, str) for keyword in keywords):
        raise ValueError("transient_error_keywords must be a list of strings")


def _parse_command(item: dict[str, Any]) -> CommandSpec:
    mc = max(1, int(item.get("max_concurrency", 1)))
    raw_limit = item.get("max_concurrency_limit")
    limit = max(mc, int(raw_limit)) if raw_limit is not None else None
    cooldown = max(0.0, float(item.get("cooldown_seconds", 0.0)))
    return CommandSpec(
        name=str(item.get("name") or item.get("job_type", "")),
        description=str(item.get("description", "")),
        required_params=tuple(item.get("required_params") or ()),
        trigger=dict(item.get("trigger") or {}),
        enabled=bool(item.get("enabled", True)),
        max_concurrency=mc,
        max_concurrency_limit=limit,
        cooldown_seconds=cooldown,
    )


def _parse_query_route(item: dict[str, Any]) -> QueryRouteSpec:
    return QueryRouteSpec(
        path=str(item["path"]),
        table=str(item["table"]),
        query_filters=dict(item.get("query_filters") or {}),
        default_limit=int(item.get("default_limit", 200)),
        max_limit=int(item.get("max_limit", 200)),
    )


def _parse_scope_mapping(item: dict[str, Any]) -> ScopeMapping:
    return ScopeMapping(table=str(item["table"]), map=dict(item.get("map") or {}))


def _parse_plan(item: dict[str, Any]) -> PlanSpec:
    excluded = {"name", "schedule_type", "schedule_time", "timezone", "enabled"}
    config = {key: value for key, value in item.items() if key not in excluded}
    return PlanSpec(
        name=str(item["name"]),
        schedule_type=str(item.get("schedule_type", "manual")),
        schedule_time=(str(item["schedule_time"]) if item.get("schedule_time") else None),
        timezone=str(item.get("timezone", "Asia/Shanghai")),
        enabled=bool(item.get("enabled", False)),
        config=config,
    )


def _parse_normalizer(item: dict[str, Any]) -> NormalizerSpec:
    return NormalizerSpec(
        source_table=str(item["source_table"]),
        targets=tuple(item.get("targets") or []),
        handler=str(item["handler"]),
    )


def _validate_plugin(plugin: PluginSpec) -> None:
    seen_names: set[str] = set()
    for command in plugin.commands:
        if command.name in seen_names:
            raise ValueError(f"duplicate command name in plugin {plugin.name}: {command.name}")
        seen_names.add(command.name)
    seen_routes: set[str] = set()
    for route in plugin.query_routes:
        if not route.path.startswith("/"):
            raise ValueError(f"query route path must start with /: {route.path}")
        if route.path in seen_routes:
            raise ValueError(f"duplicate query route in plugin {plugin.name}: {route.path}")
        seen_routes.add(route.path)
    seen_plans: set[str] = set()
    for plan in plugin.plans:
        if plan.name in seen_plans:
            raise ValueError(f"duplicate plan name in plugin {plugin.name}: {plan.name}")
        seen_plans.add(plan.name)
        if plan.schedule_type not in {"manual", "daily"}:
            raise ValueError(f"plan {plan.name} has unsupported schedule_type: {plan.schedule_type}")
        if plan.schedule_type == "daily":
            try:
                ZoneInfo(plan.timezone)
            except (ValueError, ZoneInfoNotFoundError) as exc:
                raise ValueError(f"plan {plan.name} has invalid timezone: {plan.timezone}") from exc
            if not plan.schedule_time:
                raise ValueError(f"plan {plan.name} requires schedule_time")
            try:
                hour, minute = (int(part) for part in plan.schedule_time.split(":"))
            except (TypeError, ValueError) as exc:
                raise ValueError(f"plan {plan.name} has invalid schedule_time: {plan.schedule_time}") from exc
            if not (0 <= hour <= 23 and 0 <= minute <= 59):
                raise ValueError(f"plan {plan.name} has invalid schedule_time: {plan.schedule_time}")
        if not plan.config.get("steps"):
            raise ValueError(f"plan {plan.name} requires at least one step")
