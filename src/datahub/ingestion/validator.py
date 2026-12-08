from __future__ import annotations

import json
from typing import Any

from src.datahub.core.registry import SchemaRegistry, TableSpec, validate_row, validate_scope


def validate_payload(
    registry: SchemaRegistry, payload: dict[str, Any], apply_scope_mappings
) -> list[tuple[TableSpec, dict[str, Any], list[dict[str, Any]]]]:
    """Validate a table-batch payload.

    Returns a list of ``(table, scope_values, rows)`` entries to write.
    Rows are scoped to the payload's ``scope_values``; a row whose scope column
    disagrees with the declared scope is rejected instead of silently moving
    data between scopes.

    ``replace_scope`` requires a trustworthy snapshot. An empty snapshot is
    accepted only with ``snapshot_complete=true`` (or the final part of a
    complete multi-part snapshot); legacy non-empty batches remain compatible.
    """
    dataset_key = str(payload["dataset_key"])
    registry.require_dataset(dataset_key)
    tables = payload.get("tables")
    if not isinstance(tables, list) or not tables:
        raise ValueError("invalid_batch: tables must be a non-empty list")
    snapshot_state = _snapshot_state(payload)
    validated: list[tuple[TableSpec, dict[str, Any], list[dict[str, Any]]]] = []
    for table_payload in tables:
        table = registry.require_table(str(table_payload.get("table_name")))
        if table.dataset_key != dataset_key:
            raise ValueError(f"table_dataset_mismatch: {table.table_name} belongs to {table.dataset_key}, not {dataset_key}")
        scope_values = apply_scope_mappings(table.table_name, dict(table_payload.get("scope_values") or {}))
        validate_scope(table, scope_values)
        raw_rows = table_payload.get("rows") or []
        valid_rows: list[dict[str, Any]] = []
        for raw_row in raw_rows:
            row = dict(raw_row)
            _apply_scope_to_row(table, row, scope_values)
            valid_rows.append(validate_row(table, row))
        if table.write_mode == "replace_scope":
            if snapshot_state is False:
                raise ValueError(
                    f"incomplete_snapshot: {table.table_name} replace_scope requires a complete snapshot"
                )
            if not valid_rows and snapshot_state is not True:
                raise ValueError(
                    f"incomplete_snapshot: {table.table_name} empty replace_scope requires snapshot_complete=true"
                )
            validated.append((table, scope_values, valid_rows))
        elif valid_rows:
            validated.append((table, scope_values, valid_rows))
    return _merge_duplicate_tables(validated)


def _merge_duplicate_tables(
    entries: list[tuple[TableSpec, dict[str, Any], list[dict[str, Any]]]],
) -> list[tuple[TableSpec, dict[str, Any], list[dict[str, Any]]]]:
    """Merge repeated table entries so a physical table is written once.

    append/upsert are merged per table (scope is irrelevant for append and
    upsert rows already carry their scope columns). replace_scope is merged
    per (table, canonical scope) so each scope is deleted exactly once.
    """
    merged: dict[tuple[str, str | None], tuple[TableSpec, dict[str, Any], list[dict[str, Any]]]] = {}
    order: list[tuple[str, str | None]] = []
    for table, scope_values, rows in entries:
        if table.write_mode == "replace_scope":
            scope_key = json.dumps(scope_values, ensure_ascii=False, sort_keys=True, default=str)
        else:
            scope_key = None
        key = (table.table_name, scope_key)
        if key not in merged:
            merged[key] = (table, scope_values, list(rows))
            order.append(key)
        else:
            merged[key][2].extend(rows)
    return [merged[key] for key in order]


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


def _apply_scope_to_row(table: TableSpec, row: dict[str, Any], scope_values: dict[str, Any]) -> None:
    for column in table.scope_column_names:
        if column not in scope_values:
            continue
        declared = scope_values[column]
        if column in row:
            value = row[column]
            if value is None:
                row[column] = declared
            elif str(value) != str(declared):
                raise ValueError(
                    f"scope_mismatch: {table.table_name}.{column}={value!r} does not match "
                    f"scope_values {declared!r}"
                )
        else:
            row[column] = declared
