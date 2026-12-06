from __future__ import annotations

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
    """
    dataset_key = str(payload["dataset_key"])
    registry.require_dataset(dataset_key)
    tables = payload.get("tables")
    if not isinstance(tables, list) or not tables:
        raise ValueError("invalid_batch: tables must be a non-empty list")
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
        if valid_rows or table.write_mode == "replace_scope":
            # An empty replace_scope snapshot is meaningful: it must clear the
            # declared scope (or the whole table when no scope column exists).
            validated.append((table, scope_values, valid_rows))
    return validated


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
