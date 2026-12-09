"""Unit tests for row/scope validation and TableBatch payload validation."""

from __future__ import annotations

import pytest

from src.datahub.core.registry import SchemaRegistry, validate_row
from src.datahub.core.specs import ColumnSpec, TableSpec
from src.datahub.ingestion.validator import validate_payload


def _table(
    *,
    write_mode: str = "upsert",
    primary_key: tuple[str, ...] = ("id",),
    scope_columns: tuple[str, ...] = (),
    overflow: str | None = "unknown_fields",
) -> TableSpec:
    columns = {
        "id": ColumnSpec("id", "string", False),
        "name": ColumnSpec("name", "string", True),
        "count": ColumnSpec("count", "integer", True),
        "amount": ColumnSpec("amount", "number", True),
    }
    if overflow:
        columns[overflow] = ColumnSpec(overflow, "json", True)
    for name in scope_columns:
        columns[name] = ColumnSpec(name, "string", True)
    return TableSpec(
        table_name="t",
        dataset_key="ds",
        description="test",
        write_mode=write_mode,
        primary_key=primary_key,
        scope_column_names=scope_columns,
        columns=columns,
    )


def _registry(table: TableSpec | None = None) -> SchemaRegistry:
    table = table or _table()
    return SchemaRegistry(version=1, tables={"t": table}, datasets={"ds"}, raw={"tables": {"t": {}}})


def _payload(rows, *, scope_values=None, table_name="t", dataset_key="ds", **snapshot):
    payload = {
        "dataset_key": dataset_key,
        "tables": [{
            "table_name": table_name,
            "scope_values": scope_values or {},
            "rows": rows,
        }],
    }
    payload.update(snapshot)
    return payload


def _validate(rows, table=None, **kwargs):
    return validate_payload(_registry(table), _payload(rows, **kwargs), lambda _table, scope: scope)


class TestValidateRow:
    def test_unknown_columns_go_to_unknown_fields(self):
        row = validate_row(_table(), {"id": "1", "new_field": "value"})
        assert row["unknown_fields"] == {"new_field": "value"}
        assert "new_field" not in row

    def test_extra_alias_is_supported(self):
        row = validate_row(_table(overflow="extra"), {"id": "1", "new_field": "value"})
        assert row["extra"] == {"new_field": "value"}

    def test_unknown_columns_rejected_without_overflow_column(self):
        with pytest.raises(ValueError, match="unknown columns"):
            validate_row(_table(overflow=None), {"id": "1", "new_field": "value"})

    def test_omitted_nullable_columns_are_not_written(self):
        row = validate_row(_table(), {"id": "1"})
        assert row == {"id": "1"}

    def test_explicit_none_is_preserved(self):
        row = validate_row(_table(), {"id": "1", "name": None})
        assert "name" in row and row["name"] is None

    def test_required_column_missing_is_rejected(self):
        with pytest.raises(ValueError, match="id is required"):
            validate_row(_table(), {"name": "x"})

    def test_primary_key_missing_is_rejected(self):
        with pytest.raises(ValueError, match="missing_primary_key"):
            validate_row(_table(primary_key=("name",)), {"id": "1"})

    def test_numeric_coercion(self):
        row = validate_row(_table(), {"id": "1", "count": "3", "amount": "1.5"})
        assert row["count"] == 3
        assert row["amount"] == 1.5

    def test_invalid_integer_is_rejected(self):
        with pytest.raises(ValueError, match="must be integer"):
            validate_row(_table(), {"id": "1", "count": "abc"})

    def test_fractional_integer_is_rejected(self):
        with pytest.raises(ValueError, match="must be integer"):
            validate_row(_table(), {"id": "1", "count": 1.5})

    def test_boolean_is_not_an_integer(self):
        with pytest.raises(ValueError, match="must be integer"):
            validate_row(_table(), {"id": "1", "count": True})

    def test_nan_number_is_rejected(self):
        with pytest.raises(ValueError, match="must be finite"):
            validate_row(_table(), {"id": "1", "amount": float("nan")})

    def test_scalar_string_rejects_nested_value(self):
        with pytest.raises(ValueError, match="must be a scalar"):
            validate_row(_table(), {"id": "1", "name": {"nested": 1}})

    def test_overflow_filters_forbidden_envelope_keys(self):
        row = validate_row(_table(), {"id": "1", "raw": {"x": 1}, "payload": "x", "ok": 1})
        assert row["unknown_fields"] == {"ok": 1}


class TestValidatePayload:
    def test_rejects_unknown_table(self):
        with pytest.raises(ValueError, match="unknown_table"):
            _validate([], table_name="missing")

    def test_rejects_unknown_dataset(self):
        with pytest.raises(ValueError, match="unknown_dataset"):
            _validate([], dataset_key="missing")

    def test_rejects_table_dataset_mismatch(self):
        registry = _registry()
        payload = _payload([], dataset_key="other")
        payload["dataset_key"] = "other"
        with pytest.raises(ValueError, match="unknown_dataset"):
            validate_payload(registry, payload, lambda _table, scope: scope)

    def test_rejects_empty_tables(self):
        registry = _registry()
        with pytest.raises(ValueError, match="tables must be a non-empty list"):
            validate_payload(registry, {"dataset_key": "ds", "tables": []}, lambda _table, scope: scope)

    def test_scope_values_are_injected_into_rows(self):
        table = _table(scope_columns=("scope",))
        result = _validate([{"id": "1"}], table=table, scope_values={"scope": "S1"})
        _, scope_values, rows = result[0]
        assert scope_values == {"scope": "S1"}
        assert rows[0]["scope"] == "S1"

    def test_scope_mismatch_is_rejected(self):
        table = _table(scope_columns=("scope",))
        with pytest.raises(ValueError, match="scope_mismatch"):
            _validate([{"id": "1", "scope": "S2"}], table=table, scope_values={"scope": "S1"})

    def test_missing_scope_value_is_rejected(self):
        table = _table(write_mode="replace_scope", scope_columns=("scope",))
        with pytest.raises(ValueError, match="missing_scope_values"):
            _validate([{"id": "1"}], table=table, scope_values={})

    def test_empty_replace_scope_is_kept_only_when_complete(self):
        table = _table(write_mode="replace_scope", scope_columns=("scope",))
        result = _validate(
            [], table=table, scope_values={"scope": "S1"}, snapshot_complete=True,
        )
        assert len(result) == 1
        assert result[0][2] == []

    def test_empty_replace_scope_without_completeness_is_rejected(self):
        table = _table(write_mode="replace_scope", scope_columns=())
        with pytest.raises(ValueError, match="empty replace_scope requires"):
            _validate([], table=table)

    def test_empty_replace_scope_with_false_completeness_is_rejected(self):
        table = _table(write_mode="replace_scope", scope_columns=())
        with pytest.raises(ValueError, match="requires a complete snapshot"):
            _validate([], table=table, snapshot_complete=False)

    def test_incomplete_partial_replace_scope_is_rejected(self):
        table = _table(write_mode="replace_scope", scope_columns=())
        with pytest.raises(ValueError, match="requires a complete snapshot"):
            _validate(
                [{"id": "1"}], table=table, part_index=1, part_count=2,
            )

    def test_single_part_can_replace(self):
        table = _table(write_mode="replace_scope", scope_columns=())
        result = _validate(
            [{"id": "1"}], table=table, part_index=1, part_count=1,
        )
        assert len(result) == 1

    def test_legacy_non_empty_replace_scope_remains_compatible(self):
        table = _table(write_mode="replace_scope", scope_columns=())
        assert len(_validate([{"id": "1"}], table=table)) == 1

    def test_duplicate_same_scope_is_merged(self):
        table = _table(write_mode="replace_scope", scope_columns=("scope",))
        payload = {
            "dataset_key": "ds",
            "snapshot_complete": True,
            "tables": [
                {"table_name": "t", "scope_values": {"scope": "S1"}, "rows": [{"id": "1"}]},
                {"table_name": "t", "scope_values": {"scope": "S1"}, "rows": [{"id": "2"}]},
            ],
        }
        result = validate_payload(_registry(table), payload, lambda _table, scope: scope)
        assert len(result) == 1
        assert [row["id"] for row in result[0][2]] == ["1", "2"]

    def test_append_duplicate_tables_are_merged_across_scopes(self):
        table = _table(write_mode="append", primary_key=(), scope_columns=("scope",))
        payload = {
            "dataset_key": "ds",
            "tables": [
                {"table_name": "t", "scope_values": {"scope": "S1"}, "rows": [{"id": "1"}]},
                {"table_name": "t", "scope_values": {"scope": "S2"}, "rows": [{"id": "2"}]},
            ],
        }
        result = validate_payload(_registry(table), payload, lambda _table, scope: scope)
        assert len(result) == 1
        assert [row["id"] for row in result[0][2]] == ["1", "2"]

    def test_empty_upsert_is_skipped(self):
        assert _validate([], table=_table(write_mode="upsert")) == []
