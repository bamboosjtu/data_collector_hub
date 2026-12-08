from __future__ import annotations

import pytest

from plugins.dcp.normalizers import normalize_plan_progress


def test_error_wrapper_is_rejected_before_empty_snapshot():
    rows = [{"raw": {"success": False, "code": "500", "message": "upstream down"}}]
    with pytest.raises(ValueError, match="upstream_error"):
        normalize_plan_progress("dcp_plan_progress", {}, rows)


def test_empty_wrapper_is_rejected():
    rows = [{"raw": {"success": True, "code": "0", "message": "ok"}}]
    with pytest.raises(ValueError, match="upstream_error"):
        normalize_plan_progress("dcp_plan_progress", {}, rows)


def test_valid_progress_rows_are_flattened():
    rows = [{
        "raw": {
            "type": 1,
            "prjCode": "P1",
            "prjName": "Project",
            "children": [{"type": 2, "prjCode": "P1", "singleProjectCode": "S1"}],
        },
    }]
    tables = normalize_plan_progress("dcp_plan_progress", {}, rows)
    by_name = {table["table_name"]: table["rows"] for table in tables}
    assert by_name["dcp_plan_project_progress"][0]["prjCode"] == "P1"
    assert by_name["dcp_plan_single_project_progress"][0]["singleProjectCode"] == "S1"
    assert by_name["dcp_plan_bidsection_progress"] == []
