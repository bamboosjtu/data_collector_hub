"""DCP plugin normalizers.

Each normalizer handler takes (table_name, scope_values, rows) and returns
a list of {"table_name": ..., "scope_values": ..., "rows": ...} dicts.
"""

from __future__ import annotations

from typing import Any

# Fields to exclude from all normalizer outputs (DCP system fields)
_SKIP_FIELDS = {"extra", "traceId", "children", "singleList", "raw", "recordKey", "sourceRowIndex"}

# API wrapper fields that must not appear in substation output or extra
_SUBSTATION_WRAPPER_FIELDS = {"code", "message", "success", "traceId", "data", "extra"}

# Business fields for dcp_project_substation output
_SUBSTATION_BUSINESS_FIELDS = {"id", "prjCode", "longitude", "latitude", "longitudeLook", "latitudeLook"}

# Fields specific to each progress type level
_PROJECT_PROGRESS_FIELDS = {
    "id", "prjCode", "prjName", "provinceCode", "buildUnitCode",
    "provinceBuildUnitName", "projectType", "weight",
    "constructionStatus", "constructionLineLength", "constrTransformerCapacity",
    "progressStatus", "planProgress", "actualProgress", "prjActualProgress",
    "weeklyIncrease", "monthlyIncrease", "noUpdateDays", "planDuration",
    "planStartDate", "planFinDate", "actualDuration", "actualStartDate",
    "actualFinDate", "rectifyFlag", "stopFlag", "warningFlag",
    "suspensionCause", "suspensionCauseType", "updateTime", "orderNum", "messageId",
}

_SINGLE_PROJECT_PROGRESS_FIELDS = _PROJECT_PROGRESS_FIELDS | {
    "singleProjectCode", "singleActualProgress", "singleProjectDetailsType",
}

_BIDDING_SECTION_PROGRESS_FIELDS = _SINGLE_PROJECT_PROGRESS_FIELDS | {
    "biddingSectionCode", "biddingSectionType",
}


def normalize_plan_sgcc_year(
    table_name: str,
    scope_values: dict[str, Any],
    rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Expand dcp_plan_sgcc_year raw rows into dcp_plan_year_project and dcp_plan_year_single_project."""
    project_rows: list[dict[str, Any]] = []
    single_project_rows: list[dict[str, Any]] = []

    for row in rows:
        raw = row.get("raw") or {}
        year = row.get("year") or scope_values.get("year", "")

        # Project-level row
        proj = {"year": year}
        for k, v in raw.items():
            if k not in _SKIP_FIELDS:
                proj[k] = v
        project_rows.append(proj)

        # Single project rows from singleList
        for item in raw.get("singleList") or []:
            sp = {"year": year}
            for k, v in item.items():
                if k not in _SKIP_FIELDS:
                    sp[k] = v
            single_project_rows.append(sp)

    return [
        {"table_name": "dcp_plan_year_project", "scope_values": scope_values, "rows": project_rows},
        {"table_name": "dcp_plan_year_single_project", "scope_values": scope_values, "rows": single_project_rows},
    ]


_PROGRESS_WRAPPER_KEYS = {"code", "message", "success", "successful", "traceId", "resultHint", "data"}


def _reject_failure(row: dict[str, Any]) -> None:
    if row.get("success") is False or row.get("successful") is False:
        detail = row.get("message") or row.get("code") or "upstream returned success=false"
        raise ValueError(f"upstream_error: {detail}")


def _reject_progress_error_wrapper(raw: dict[str, Any]) -> None:
    """Fail closed when upstream returns an error/envelope instead of progress data."""
    if not isinstance(raw, dict):
        raise ValueError("upstream_error: invalid progress node")
    _reject_failure(raw)
    if not raw:
        raise ValueError("upstream_error: empty progress response")
    if set(raw) <= _PROGRESS_WRAPPER_KEYS and "type" not in raw and "children" not in raw:
        detail = raw.get("message") or raw.get("code") or "progress response contains no data"
        raise ValueError(f"upstream_error: {detail}")


def normalize_plan_progress(
    table_name: str,
    scope_values: dict[str, Any],
    rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Expand dcp_plan_progress raw rows into three progress tables.

    The raw data has a tree structure:
      - type=1: project-level progress (primary key: prjCode)
      - type=2: single-project-level progress (primary key: singleProjectCode)
      - type=3: bidding-section-level progress (primary key: biddingSectionCode)
    """
    project_progress: list[dict[str, Any]] = []
    single_project_progress: list[dict[str, Any]] = []
    bidding_section_progress: list[dict[str, Any]] = []

    def _extract_row(raw: dict[str, Any], allowed_fields: set[str]) -> dict[str, Any]:
        """Extract business fields from a raw progress record, filtering by allowed fields."""
        result = {}
        for k, v in raw.items():
            if k not in _SKIP_FIELDS and k in allowed_fields:
                result[k] = v
        return result

    def _flatten(raw_list: list[dict[str, Any]]) -> None:
        for raw in raw_list:
            _reject_progress_error_wrapper(raw)
            row_type = raw.get("type")
            if row_type in ("1", "2", "3"):
                row_type = int(row_type)
            if type(row_type) is not int or row_type not in (1, 2, 3):
                raise ValueError("upstream_error: invalid progress node type")

            if row_type == 1:
                project_progress.append(_extract_row(raw, _PROJECT_PROGRESS_FIELDS))
            elif row_type == 2:
                single_project_progress.append(_extract_row(raw, _SINGLE_PROJECT_PROGRESS_FIELDS))
            elif row_type == 3:
                bidding_section_progress.append(_extract_row(raw, _BIDDING_SECTION_PROGRESS_FIELDS))

            children = raw.get("children")
            if children is not None:
                if not isinstance(children, list):
                    raise ValueError("upstream_error: progress children must be a list")
                _flatten(children)

    for row in rows:
        raw = row.get("raw") or {}
        _reject_failure(row)
        _flatten([raw])

    return [
        {"table_name": "dcp_plan_project_progress", "scope_values": scope_values, "rows": project_progress},
        {"table_name": "dcp_plan_single_project_progress", "scope_values": scope_values, "rows": single_project_progress},
        {"table_name": "dcp_plan_bidsection_progress", "scope_values": scope_values, "rows": bidding_section_progress},
    ]


def normalize_plan_dept_key_personnel(
    table_name: str,
    scope_values: dict[str, Any],
    rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Expand dcp_plan_dept_key_personnel raw rows into field-extracted business table."""
    personnel_rows: list[dict[str, Any]] = []

    for row in rows:
        _reject_failure(row)
        raw = row.get("raw") or {}
        _reject_failure(raw)
        extracted = {}
        for k, v in raw.items():
            if k not in _SKIP_FIELDS:
                extracted[k] = v
        personnel_rows.append(extracted)

    return [
        {"table_name": "dcp_plan_dept_key_personnel", "scope_values": scope_values, "rows": personnel_rows},
    ]


# Fields allowed in dcp_project_line_sections (from sectionDTOList)
_SECTION_DTO_FIELDS = {
    "id", "biddingSectionCode", "sectionNo", "sectionName",
    "startNo", "terminalNo", "sectionLength", "towerTotalNumber",
    "totalTensionTower", "sequenceNo", "provinceCode",
    "frontSpan", "backSpan", "strartAdjustType", "startDistance",
    "endAdjustType", "endDistance",
}


def normalize_line_section(
    table_name: str,
    scope_values: dict[str, Any],
    rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Expand dcp_project_line_section two-layer structure into dcp_project_line_branches and dcp_project_line_sections.

    Outer layer (branch): sectionId, sectionName, sectionVo
    Inner layer (sections): sectionVo.sectionDTOList
    """
    branch_rows: list[dict[str, Any]] = []
    section_rows: list[dict[str, Any]] = []

    for row in rows:
        _reject_failure(row)
        bidding_section_code = row.get("biddingSectionCode") or scope_values.get("biddingSectionCode", "")
        section_id = row.get("sectionId", "")
        section_name = row.get("sectionName", "")
        section_vo = row.get("sectionVo") or {}

        # Branch row (outer layer)
        branch_rows.append({
            "biddingSectionCode": bidding_section_code,
            "branchId": section_id,
            "branchName": section_name,
            "towerNoList": section_vo.get("towerNoList"),
            "spanList": section_vo.get("spanList"),
        })

        # Section rows (inner layer from sectionDTOList)
        for dto in section_vo.get("sectionDTOList") or []:
            section_row = {"biddingSectionCode": bidding_section_code, "branchId": section_id}
            for k, v in dto.items():
                if k in _SECTION_DTO_FIELDS:
                    # Map id -> sectionId for the target table
                    if k == "id":
                        section_row["sectionId"] = v
                    else:
                        section_row[k] = v
            section_rows.append(section_row)

    return [
        {"table_name": "dcp_project_line_branches", "scope_values": scope_values, "rows": branch_rows},
        {"table_name": "dcp_project_line_sections", "scope_values": scope_values, "rows": section_rows},
    ]


def normalize_substation(
    table_name: str,
    scope_values: dict[str, Any],
    rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Filter and clean dcp_project_substation rows.

    Removes API wrapper-only rows (data=null) and strips wrapper fields.
    Only outputs rows with at least one non-null business field.

    Rules:
    - singleProjectCode is scope, not a business field for validity check.
    - A row is valid only if at least one of id/prjCode/longitude/latitude/
      longitudeLook/latitudeLook is non-null.
    - Wrapper fields (code/message/success/traceId/data/extra) are never output.
    - If business fields exist but singleProjectCode is missing, the row passes
      through so the validator will catch the missing primary key.
    """
    output_rows: list[dict[str, Any]] = []

    for row in rows:
        _reject_failure(row)
        single_project_code = row.get("singleProjectCode")

        # Extract only business fields
        out: dict[str, Any] = {}
        if single_project_code is not None:
            out["singleProjectCode"] = single_project_code

        for field in _SUBSTATION_BUSINESS_FIELDS:
            value = row.get(field)
            if value is not None:
                out[field] = value

        # Check if any business field is non-null
        has_business_data = any(
            row.get(field) is not None for field in _SUBSTATION_BUSINESS_FIELDS
        )

        if not has_business_data:
            # Wrapper-only row (e.g. data=null API response) — skip entirely
            continue

        output_rows.append(out)

    return [
        {"table_name": "dcp_project_substation", "scope_values": scope_values, "rows": output_rows},
    ]


# API wrapper fields that must not appear in daily meeting output or extra
_DAILY_MEETING_WRAPPER_FIELDS = {"code", "message", "success", "traceId", "data", "extra"}

# Business fields for dcp_safe_daily_meeting / dcp_safe_daily_meeting_snapshot output
# Must match tables.yaml column declarations (excluding date, id, extra)
_DAILY_MEETING_FIELDS = [
    "prjName", "prjCode", "ticketId", "ticketNo", "ticketName",
    "reAssessmentRiskLevel", "reAssessmentRiskLevelChines",
    "currentConstrHeadcount", "constructionHeadcount",
    "currentConstrDate", "workStartTime",
    "currentConstructionStatus", "workOvernightFlag",
    "toolBoxTalkAddress", "toolBoxTalkLongitude", "toolBoxTalkLatitude",
    "biddingSectionCode", "biddingSectionName",
    "singleProjectCode", "singleProjectName",
    "constructionUnitName", "supervisionUnitName", "voltageLevel",
    "buildUnitCode", "buildUnitName", "provinceCode", "provinceName",
    "cameraNum", "leaderId", "leaderName",
    "safeStringIds", "safeStringNames",
    "workProcedure", "workSiteName", "workContents",
    "lonAndLatString", "addSafetyCtrlMeasure", "abnormalRiskCause",
    "subcontractUnitName", "dailyMeetingFileList",
]


def normalize_daily_meeting(
    table_name: str,
    scope_values: dict[str, Any],
    rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Normalize dcp_safe_daily_meeting / dcp_safe_daily_meeting_snapshot rows.

    Extracts declared business fields from row top-level keys.
    Strips API wrapper fields. Outputs same table_name (no cross-table expansion).

    Rules:
    - date comes from row or scope_values (required primary key).
    - id comes from row (required primary key).
    - Only declared schema fields are output.
    - Wrapper fields (code/message/success/traceId/data/extra) are never output.
    - Overflow fields not in schema are not included (they go to extra via core logic).
    """
    output_rows: list[dict[str, Any]] = []

    for row in rows:
        out: dict[str, Any] = {}

        # Primary keys
        date_val = row.get("date") or scope_values.get("date")
        if date_val is not None:
            out["date"] = date_val
        id_val = row.get("id")
        if id_val is not None:
            out["id"] = id_val

        # Business fields
        for field in _DAILY_MEETING_FIELDS:
            value = row.get(field)
            if value is not None:
                out[field] = value

        # Must have both primary keys to be a valid row
        if "date" not in out or "id" not in out:
            continue

        output_rows.append(out)

    return [
        {"table_name": table_name, "scope_values": scope_values, "rows": output_rows},
    ]
