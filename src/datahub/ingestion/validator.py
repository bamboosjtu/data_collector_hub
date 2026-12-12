from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from src.datahub.core.registry import SchemaRegistry, TableSpec, validate_row, validate_scope

TableWrite = tuple[TableSpec, dict[str, Any], list[dict[str, Any]]]


@dataclass
class ValidatedBatch:
    writes: list[TableWrite]
    fingerprint: list[TableWrite]


def validate_payload(
    registry: SchemaRegistry, payload: dict[str, Any], apply_scope_mappings
) -> list[TableWrite]:
    return prepare_payload(registry, payload, apply_scope_mappings).writes


def prepare_payload(registry: SchemaRegistry, payload: dict[str, Any], apply_scope_mappings) -> ValidatedBatch:
    """Validate a table-batch payload.

    Return the entries to write and the entries used for the v1 content hash.
    Rows are scoped to the payload's ``scope_values``; a row whose scope column
    disagrees with the declared scope is rejected instead of silently moving
    data between scopes.

    ``replace_scope`` requires a trustworthy snapshot. An empty snapshot is
    accepted only with explicit completeness; legacy non-empty batches remain
    compatible. The replacement must fit in one TableBatch.
    """
    dataset_key = str(payload["dataset_key"])
    registry.require_dataset(dataset_key)
    tables = payload.get("tables")
    if not isinstance(tables, list) or not tables:
        raise ValueError("invalid_batch: tables must be a non-empty list")
    snapshot_state = _snapshot_state(payload)
    validated: list[TableWrite] = []
    fingerprint: list[TableWrite] = []
    replaces_scope = False
    for table_payload in tables:
        table = registry.require_table(str(table_payload.get("table_name")))
        if table.dataset_key != dataset_key:
            raise ValueError(f"table_dataset_mismatch: {table.table_name} belongs to {table.dataset_key}, not {dataset_key}")
        mapped_scope = apply_scope_mappings(table.table_name, dict(table_payload.get("scope_values") or {}))
        scope_values = validate_scope(table, mapped_scope)
        if table.write_mode == "replace_scope" and (snapshot_state is False or (payload.get("part_count") or 1) > 1):
            raise ValueError(
                f"incomplete_snapshot: {table.table_name} replace_scope requires a complete snapshot in one batch"
            )
        raw_rows = table_payload.get("rows")
        if not isinstance(raw_rows, list):
            raise ValueError(f"invalid_batch: {table.table_name} requires an explicit rows list")
        valid_rows: list[dict[str, Any]] = []
        for raw_row in raw_rows:
            row = dict(raw_row)
            for name in table.scope_column_names:
                if row.get(name) is None and name in scope_values:
                    row[name] = scope_values[name]
            normalized = validate_row(table, row)
            _check_row_scope(table, row, normalized, scope_values)
            valid_rows.append(normalized)
        if table.write_mode == "replace_scope":
            replaces_scope = True
            if not valid_rows and snapshot_state is not True:
                raise ValueError(
                    f"incomplete_snapshot: {table.table_name} empty replace_scope requires snapshot_complete=true"
                )
            validated.append((table, scope_values, valid_rows))
            fingerprint.append((table, mapped_scope, valid_rows))
        elif valid_rows:
            validated.append((table, scope_values, valid_rows))
            fingerprint.append((table, scope_values, valid_rows))

    writes = _merge_duplicate_tables(validated)
    # Keep the v1 content_hash stable for callbacks replayed against older databases.
    if replaces_scope:
        fingerprint = _merge_duplicate_tables(fingerprint, fingerprint=True)
    else:
        fingerprint = writes
    return ValidatedBatch(writes=writes, fingerprint=fingerprint)


def _merge_duplicate_tables(
    entries: list[TableWrite], *, fingerprint: bool = False,
) -> list[TableWrite]:
    """Merge repeated table entries so a physical table is written once.

    append/upsert are merged per table (scope is irrelevant for append and
    upsert rows already carry their scope columns). replace_scope is merged
    per (table, canonical scope) so each scope is deleted exactly once.
    """
    merged: dict[tuple[str, Any], TableWrite] = {}
    for table, scope_values, rows in entries:
        scope_key = ()
        if table.write_mode == "replace_scope":
            if fingerprint:
                scope_key = json.dumps(scope_values, ensure_ascii=False, sort_keys=True, default=str)
            else:
                scope_key = tuple(scope_parameter(scope_values[name]) for name in table.scope_column_names)
        key = (table.table_name, scope_key)
        if key not in merged:
            merged[key] = (table, scope_values, list(rows))
        else:
            merged[key][2].extend(rows)
    return list(merged.values())


def scope_parameter(value: Any) -> Any:
    """Use the same scalar representation for grouping and SQL binding."""
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False, sort_keys=True)
    return value


def _snapshot_state(payload: dict[str, Any]) -> bool | None:
    """Return True/False when the payload declares completeness, else None."""
    part_index = payload.get("part_index")
    part_count = payload.get("part_count")
    if (part_index is None) != (part_count is None):
        raise ValueError("invalid_snapshot: part_index and part_count must be provided together")
    if part_index is not None and part_count is not None:
        if part_index < 1 or part_count < 1 or part_index > part_count:
            raise ValueError("invalid_snapshot: part_index must be between 1 and part_count")
        if payload.get("snapshot_complete") is True and part_index < part_count:
            raise ValueError("invalid_snapshot: snapshot_complete=true conflicts with part_index < part_count")
        if part_index < part_count:
            return False
    declared = payload.get("snapshot_complete")
    if declared is False:
        return False
    if declared is True:
        return True
    if part_index is not None and part_count is not None and part_index == part_count:
        return True
    return None


def _check_row_scope(
    table: TableSpec, row: dict[str, Any], normalized: dict[str, Any], scope_values: dict[str, Any],
) -> None:
    for column in table.scope_column_names:
        if column not in scope_values:
            continue
        declared = scope_values[column]
        value = normalized.get(column) if table.write_mode == "replace_scope" else row.get(column)
        if scope_parameter(value) != scope_parameter(declared) and (
            table.write_mode == "replace_scope" or str(value) != str(declared)
        ):
            raise ValueError(
                f"scope_mismatch: {table.table_name}.{column}={value!r} does not match "
                f"scope_values {declared!r}"
            )
