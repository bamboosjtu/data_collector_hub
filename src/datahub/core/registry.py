from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path
from typing import Any

import yaml

from src.datahub.contracts.specs import ColumnSpec, PluginSpec, TableSpec


class SchemaRegistry:
    def __init__(
        self,
        *,
        version: int,
        tables: dict[str, TableSpec],
        datasets: set[str],
        raw: dict[str, Any],
        table_owners: dict[str, str] | None = None,
        plugin_schemas: dict[str, dict[str, Any]] | None = None,
    ):
        self.version = version
        self.tables = tables
        self.datasets = datasets
        self.raw = raw
        self.table_owners = table_owners or {}
        self.plugin_schemas = plugin_schemas or {}

    def require_table(self, table_name: str) -> TableSpec:
        try:
            return self.tables[table_name]
        except KeyError as exc:
            raise ValueError(f"unknown_table: {table_name}") from exc

    def require_dataset(self, dataset_key: str) -> None:
        if dataset_key not in self.datasets:
            raise ValueError(f"unknown_dataset: {dataset_key}")

    def as_dict(self) -> dict[str, Any]:
        return self.raw


def load_registry(path: str | Path) -> SchemaRegistry:
    payload = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}
    return _registry_from_table_payloads([(None, payload)])


def load_registry_from_plugins(plugins: list[PluginSpec]) -> SchemaRegistry:
    payloads: list[tuple[PluginSpec | None, dict[str, Any]]] = []
    for plugin in plugins:
        if plugin.tables_path is None:
            continue
        payloads.append((plugin, yaml.safe_load(plugin.tables_path.read_text(encoding="utf-8")) or {}))
    registry = _registry_from_table_payloads(payloads)
    _validate_routes(plugins, registry)
    _validate_plugins(plugins, registry)
    return registry


def overflow_column(table: TableSpec) -> str | None:
    """Return the declared JSON overflow column, if any.

    The documented contract is ``unknown_fields``; ``extra`` is kept as an
    accepted alias for older plugin schemas.
    """
    for name in ("unknown_fields", "extra"):
        column = table.columns.get(name)
        if column is not None and column.type == "json":
            return name
    return None


def validate_row(table: TableSpec, row: dict[str, Any]) -> dict[str, Any]:
    overflow_name = overflow_column(table)
    unknown = sorted(set(row) - set(table.columns))
    if unknown and overflow_name is None:
        raise ValueError(f"schema_mismatch: unknown columns in {table.table_name}: {', '.join(unknown)}")

    normalized: dict[str, Any] = {}
    overflow: dict[str, Any] = {
        key: value for key, value in row.items() if key not in table.columns
    }
    for name, column in table.columns.items():
        if name == overflow_name:
            continue
        if name in row:
            value = row[name]
            if value is None and not column.nullable:
                raise ValueError(f"schema_mismatch: {table.table_name}.{name} is required")
            normalized[name] = _coerce(value, column.type, table.table_name, name)
        elif not column.nullable:
            raise ValueError(f"schema_mismatch: {table.table_name}.{name} is required")
        # Omitted nullable columns are intentionally absent, not written as NULL.

    if overflow_name is not None:
        existing_overflow = row.get(overflow_name)
        if existing_overflow is not None:
            if not isinstance(existing_overflow, dict):
                raise ValueError(f"schema_mismatch: {table.table_name}.{overflow_name} must be an object")
            overflow.update(existing_overflow)
        overflow = _filter_overflow(table, overflow)
        if overflow or existing_overflow is not None:
            normalized[overflow_name] = overflow

    for key in table.primary_key:
        if normalized.get(key) is None:
            raise ValueError(f"missing_primary_key: {table.table_name}.{key} primary key is required")
    return normalized


def validate_scope(table: TableSpec, scope_values: dict[str, Any]) -> dict[str, Any]:
    if table.write_mode != "replace_scope":
        return scope_values
    missing = [name for name in table.scope_column_names if scope_values.get(name) is None]
    if missing:
        raise ValueError(f"missing_scope_values: {table.table_name} requires scope values: {', '.join(missing)}")
    return {
        name: _coerce(scope_values[name], table.columns[name].type, table.table_name, name)
        for name in table.scope_column_names
    }


def _registry_from_table_payloads(payloads: list[tuple[PluginSpec | None, dict[str, Any]]]) -> SchemaRegistry:
    all_tables: dict[str, TableSpec] = {}
    raw_tables: dict[str, Any] = {}
    table_owners: dict[str, str] = {}
    plugin_schemas: dict[str, dict[str, Any]] = {}
    datasets: set[str] = set()
    version = 1
    for plugin, payload in payloads:
        plugin_version = int(payload.get("version") or 1)
        version = max(version, plugin_version)
        if plugin is not None:
            plugin_raw = {"version": plugin_version, "tables": payload.get("tables") or {}}
            plugin_checksum = hashlib.sha256(
                json.dumps(plugin_raw, ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")
            ).hexdigest()
            plugin_schemas[plugin.name] = {
                "version": plugin_version,
                "checksum": plugin_checksum,
                "tables": tuple(sorted((payload.get("tables") or {}).keys())),
            }
        for table_name, item in (payload.get("tables") or {}).items():
            if table_name in all_tables:
                raise ValueError(f"duplicate table: {table_name}")
            table = _parse_table(table_name, item)
            _validate_table(table)
            all_tables[table_name] = table
            raw_tables[table_name] = item
            if plugin is not None:
                table_owners[table_name] = plugin.name
            datasets.add(table.dataset_key)
    return SchemaRegistry(
        version=version,
        tables=all_tables,
        datasets=datasets,
        raw={"version": version, "tables": raw_tables},
        table_owners=table_owners,
        plugin_schemas=plugin_schemas,
    )


def _parse_table(table_name: str, item: dict[str, Any]) -> TableSpec:
    columns = {
        name: ColumnSpec(name=name, type=str(spec.get("type") or "string"), nullable=bool(spec.get("nullable", True)))
        for name, spec in (item.get("columns") or {}).items()
    }
    indexes: list[tuple[str, ...]] = []
    for raw_index in item.get("indexes") or []:
        if isinstance(raw_index, str):
            columns_in_index = (raw_index,)
        elif isinstance(raw_index, list) and raw_index:
            columns_in_index = tuple(str(name) for name in raw_index)
        else:
            raise ValueError(f"{table_name}.indexes entries must be column names or non-empty lists")
        indexes.append(columns_in_index)
    return TableSpec(
        table_name=table_name,
        dataset_key=str(item["dataset_key"]),
        description=str(item.get("description") or ""),
        write_mode=str(item["write_mode"]),
        primary_key=tuple(item.get("primary_key") or ()),
        scope_column_names=tuple(item.get("scope_column_names") or ()),
        columns=columns,
        indexes=tuple(indexes),
    )


def _validate_table(table: TableSpec) -> None:
    if table.write_mode not in {"upsert", "replace_scope", "append"}:
        raise ValueError(f"unknown write_mode for {table.table_name}: {table.write_mode}")
    for column in table.columns.values():
        if column.type not in {"string", "date", "integer", "number", "json"}:
            raise ValueError(f"{table.table_name}.{column.name} has unknown column type: {column.type}")
    for name in table.primary_key + table.scope_column_names:
        if name not in table.columns:
            raise ValueError(f"{table.table_name} references unknown column: {name}")
    for index_columns in table.indexes:
        if not index_columns:
            raise ValueError(f"{table.table_name} has an empty index")
        for name in index_columns:
            if name not in table.columns:
                raise ValueError(f"{table.table_name} index references unknown column: {name}")
    if table.write_mode == "upsert" and not table.primary_key:
        raise ValueError(f"{table.table_name} upsert requires primary_key")
    if table.write_mode == "replace_scope" and not table.scope_column_names and not table.primary_key:
        raise ValueError(f"{table.table_name} replace_scope requires scope_column_names or primary_key")


def _validate_routes(plugins: list[PluginSpec], registry: SchemaRegistry) -> None:
    seen: set[str] = set()
    for plugin in plugins:
        for route in plugin.query_routes:
            if route.path in seen:
                raise ValueError(f"duplicate query route path: {route.path}")
            seen.add(route.path)
            registry.require_table(route.table)
            table = registry.tables[route.table]
            for column in route.query_filters:
                if column not in table.columns:
                    raise ValueError(f"query route {route.path} references unknown column {route.table}.{column}")


def _validate_plugins(plugins: list[PluginSpec], registry: SchemaRegistry) -> None:
    commands: dict[str, str] = {}
    normalizer_sources: dict[str, str] = {}
    plan_names: dict[str, str] = {}
    for plugin in plugins:
        for command in plugin.commands:
            previous = commands.setdefault(command.name, plugin.name)
            if previous != plugin.name:
                raise ValueError(f"duplicate command {command.name!r} in plugins {previous} and {plugin.name}")
        for normalizer in plugin.normalizers:
            previous = normalizer_sources.setdefault(normalizer.source_table, plugin.name)
            if previous != plugin.name:
                raise ValueError(
                    f"duplicate normalizer source {normalizer.source_table!r} in plugins {previous} and {plugin.name}"
                )
            for target in normalizer.targets:
                registry.require_table(target)
        for plan in plugin.plans:
            previous = plan_names.setdefault(plan.name, plugin.name)
            if previous != plugin.name:
                raise ValueError(f"duplicate plan {plan.name!r} in plugins {previous} and {plugin.name}")


def _filter_overflow(table: TableSpec, overflow: dict[str, Any]) -> dict[str, Any]:
    """Remove envelope keys and declared columns from the overflow payload."""
    _FORBIDDEN_OVERFLOW_KEYS = frozenset({"raw", "extra.raw", "payload", "response", "result"})
    declared = set(table.columns)
    return {
        k: v for k, v in overflow.items()
        if k not in _FORBIDDEN_OVERFLOW_KEYS and k not in declared
    }


def _coerce(value: Any, column_type: str, table_name: str, column_name: str) -> Any:
    if value is None:
        return None
    if column_type in {"string", "date"}:
        if isinstance(value, (dict, list)):
            raise ValueError(f"schema_mismatch: {table_name}.{column_name} must be a scalar")
        return str(value)
    if column_type == "integer":
        if isinstance(value, bool):
            raise ValueError(f"schema_mismatch: {table_name}.{column_name} must be integer")
        try:
            if isinstance(value, float) and not value.is_integer():
                raise ValueError
            return int(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"schema_mismatch: {table_name}.{column_name} must be integer") from exc
    if column_type == "number":
        if isinstance(value, bool):
            raise ValueError(f"schema_mismatch: {table_name}.{column_name} must be number")
        try:
            number = float(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"schema_mismatch: {table_name}.{column_name} must be number") from exc
        if not math.isfinite(number):
            raise ValueError(f"schema_mismatch: {table_name}.{column_name} must be finite")
        return number
    if column_type == "json":
        return value
    raise ValueError(f"schema_mismatch: {table_name}.{column_name} has unknown type {column_type}")
