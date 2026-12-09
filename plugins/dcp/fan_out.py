"""DCP plugin fan-out handlers.

Contains project fan-out and date-range fan-out logic specific to DCP.
These handlers are invoked by core's plugin_handler trigger mechanism.

Each handler receives a standard context dict and is responsible for:
- Querying source tables or parsing date ranges
- Creating fanout_runs / fanout_items in SQLite
- Returning immediately — the scheduler tick advances execution
"""

from __future__ import annotations

import logging
from datetime import date, datetime, timedelta
from typing import Any

from src.datahub.core.time_utils import datahub_current_year, datahub_days_ago, datahub_today, datahub_yesterday

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Shared utilities
# ---------------------------------------------------------------------------

def resolve_auto_params(auto_params: dict[str, str], overrides: dict[str, Any] | None = None) -> dict[str, str]:
    """Resolve auto_params placeholders: yesterday, today, N_days_ago."""
    today = datahub_today()
    resolved: dict[str, str] = {}
    for key, value in auto_params.items():
        if overrides and key in overrides and overrides[key] is not None:
            resolved[key] = str(overrides[key])
        elif value == "today":
            resolved[key] = today.isoformat()
        elif value == "yesterday":
            resolved[key] = datahub_yesterday().isoformat()
        elif value.endswith("_days_ago"):
            try:
                n = int(value.split("_")[0])
                resolved[key] = datahub_days_ago(n).isoformat()
            except (ValueError, IndexError):
                resolved[key] = value
        else:
            resolved[key] = value
    return resolved


def _resolve_concurrency(command_spec, params) -> int:
    """Resolve max_concurrency from command spec and user params."""
    default = command_spec.max_concurrency
    limit = command_spec.max_concurrency_limit or default
    requested = int(params.get("max_concurrency", default))
    actual = max(1, min(requested, limit))
    if requested > limit:
        logger.warning("max_concurrency=%d exceeds limit=%d, capped", requested, limit)
    return actual


def _resolve_cooldown(command_spec, params, default: float = 3.0) -> float:
    """Resolve cooldown_seconds from command spec, params, or default."""
    spec_val = command_spec.cooldown_seconds
    param_val = params.get("cooldown_seconds")
    if param_val is not None:
        return max(0.0, float(param_val))
    if spec_val > 0:
        return spec_val
    return default


def _resolve_failure_threshold(params, default: int = 5) -> int:
    """Resolve consecutive_failure_threshold from params or default."""
    val = params.get("consecutive_failure_threshold")
    if val is not None:
        return max(1, int(val))
    return default


# ---------------------------------------------------------------------------
# Project fan-out handlers
# ---------------------------------------------------------------------------

def refresh_towers_for_current_plan_projects(ctx: dict[str, Any]) -> dict[str, Any]:
    """Fan-out: query dcp_plan_year_project for current year, trigger tower refresh per projectCode."""
    return _project_fan_out(
        ctx=ctx,
        child_command="refresh_towers_for_project",
        params_mapping={"prjCode": "projectCode"},
    )


def refresh_substations_for_current_plan_projects(ctx: dict[str, Any]) -> dict[str, Any]:
    """Fan-out: query dcp_plan_year_project for current year, trigger substation refresh per projectCode."""
    return _project_fan_out(
        ctx=ctx,
        child_command="refresh_substations_for_project",
        params_mapping={"prjCode": "projectCode"},
    )


def refresh_line_sections_for_current_plan_projects(ctx: dict[str, Any]) -> dict[str, Any]:
    """Fan-out: query dcp_plan_year_project for current year, trigger line section refresh per projectCode."""
    return _project_fan_out(
        ctx=ctx,
        child_command="refresh_line_sections_for_project",
        params_mapping={"prjCode": "projectCode"},
    )


def refresh_towers_for_all_plan_projects(ctx: dict[str, Any]) -> dict[str, Any]:
    """Fan-out: query dcp_plan_year_project for specified years, trigger tower refresh per projectCode."""
    return _project_fan_out(
        ctx=ctx,
        child_command="refresh_towers_for_project",
        params_mapping={"prjCode": "projectCode"},
        multi_year=True,
    )


def refresh_substations_for_all_plan_projects(ctx: dict[str, Any]) -> dict[str, Any]:
    """Fan-out: query dcp_plan_year_project for specified years, trigger substation refresh per projectCode."""
    return _project_fan_out(
        ctx=ctx,
        child_command="refresh_substations_for_project",
        params_mapping={"prjCode": "projectCode"},
        multi_year=True,
    )


def refresh_line_sections_for_all_plan_projects(ctx: dict[str, Any]) -> dict[str, Any]:
    """Fan-out: query dcp_plan_year_project for specified years, trigger line section refresh per projectCode."""
    return _project_fan_out(
        ctx=ctx,
        child_command="refresh_line_sections_for_project",
        params_mapping={"prjCode": "projectCode"},
        multi_year=True,
    )


def _project_fan_out(
    *,
    ctx: dict[str, Any],
    child_command: str,
    params_mapping: dict[str, str],
    multi_year: bool = False,
) -> dict[str, Any]:
    """Generic project fan-out: query dcp_plan_year_project, create fanout_run.

    When multi_year=False (default): queries current year only.
    When multi_year=True: queries years from params.years (list of ints),
      falling back to [current_year] if not specified.

    Handler returns immediately — scheduler tick advances execution.
    """
    store = ctx.get("operations") or ctx["store"]
    parent_job_id = ctx["ingestion_job_id"]
    parent_command = ctx["command"].name
    plugin_id = ctx["plugin"].name
    params = ctx.get("params", {})

    max_concurrency = _resolve_concurrency(ctx["command"], params)
    cooldown_seconds = _resolve_cooldown(ctx["command"], params, default=3.0)
    consecutive_failure_threshold = _resolve_failure_threshold(params)

    # Parameter validation
    if cooldown_seconds < 0:
        error_msg = f"project_fan_out: cooldown_seconds must be >= 0, got {cooldown_seconds}"
        logger.error(error_msg)
        store.mark_job(parent_job_id, status="failed", error=error_msg)
        return {"total": 0, "succeeded": 0, "failed": 0, "error": error_msg}
    if consecutive_failure_threshold < 1:
        error_msg = f"project_fan_out: consecutive_failure_threshold must be >= 1, got {consecutive_failure_threshold}"
        logger.error(error_msg)
        store.mark_job(parent_job_id, status="failed", error=error_msg)
        return {"total": 0, "succeeded": 0, "failed": 0, "error": error_msg}

    max_items_param = params.get("max_items")
    if max_items_param is not None:
        max_items_param = int(max_items_param)
        if max_items_param < 1:
            error_msg = f"project_fan_out: max_items must be >= 1, got {max_items_param}"
            logger.error(error_msg)
            store.mark_job(parent_job_id, status="failed", error=error_msg)
            return {"total": 0, "succeeded": 0, "failed": 0, "error": error_msg}

    # 1. Determine years to query
    if multi_year:
        years_param = params.get("years")
        if years_param:
            years = [str(y) for y in years_param]
        else:
            years = [datahub_current_year()]
    else:
        years = [datahub_current_year()]

    # 2. Query dcp_plan_year_project for each year
    all_rows: list[dict[str, Any]] = []
    for year in years:
        rows = store.query_table("dcp_plan_year_project", {"year": year}, limit=10000)
        all_rows.extend(rows)

    if not all_rows:
        logger.warning("project fan-out %s: no rows in dcp_plan_year_project for years=%s", child_command, years)
        store.mark_job(parent_job_id, status="succeeded", result={"total": 0, "succeeded": 0, "failed": 0})
        return {"total": 0, "succeeded": 0, "failed": 0}

    # 3. Extract unique projectCodes — explicit dedup by projectCode
    # Same projectCode may appear across multiple years; tower/substation/line_section
    # collection only depends on projectCode, not year, so we must emit one child per projectCode.
    source_columns = list(params_mapping.keys())
    param_sets: list[dict[str, str]] = []
    seen_project_codes: set[str] = set()
    duplicate_project_rows = 0
    skipped_empty_project_code = 0

    for row in all_rows:
        # Read the source column (prjCode) value
        raw_values: dict[str, str] = {}
        for source_col in source_columns:
            value = row.get(source_col)
            if value is not None:
                raw_values[source_col] = str(value)

        # Determine projectCode for dedup (use the first source column, typically prjCode)
        dedup_col = source_columns[0]
        project_code = raw_values.get(dedup_col, "").strip()

        if not project_code:
            skipped_empty_project_code += 1
            continue

        if project_code in seen_project_codes:
            duplicate_project_rows += 1
            continue
        seen_project_codes.add(project_code)

        # Build child params — only business fields, never control params
        child_params: dict[str, str] = {}
        for source_col in source_columns:
            target_param = params_mapping.get(source_col, source_col)
            value = raw_values.get(source_col)
            if value is not None:
                child_params[target_param] = value
        param_sets.append(child_params)

    # Apply max_items limit
    if max_items_param is not None:
        param_sets = param_sets[:max_items_param]

    if not param_sets:
        store.mark_job(parent_job_id, status="succeeded", result={"total": 0, "succeeded": 0, "failed": 0})
        return {"total": 0, "succeeded": 0, "failed": 0}

    logger.info("project fan-out %s: source_rows=%d, unique_projects=%d, duplicate_project_rows=%d, "
                "skipped_empty_project_code=%d, years=%s, max_concurrency=%d",
                child_command, len(all_rows), len(param_sets), duplicate_project_rows,
                skipped_empty_project_code, years, max_concurrency)

    # 3. Create fanout_run + fanout_items (single transaction)
    store.create_fanout_run_with_items(
        parent_job_id=parent_job_id,
        plugin_id=plugin_id,
        parent_command=parent_command,
        child_command=child_command,
        param_sets=param_sets,
        max_concurrency=max_concurrency,
        cooldown_seconds=cooldown_seconds,
        consecutive_failure_threshold=consecutive_failure_threshold,
    )

    store.mark_job(
        parent_job_id,
        status="running",
        result={
            "fanout_scheduler": True,
            "total": len(param_sets),
            "source_rows": len(all_rows),
            "unique_projects": len(param_sets),
            "duplicate_project_rows": duplicate_project_rows,
            "skipped_empty_project_code": skipped_empty_project_code,
            "years": years,
            "max_concurrency": max_concurrency,
        },
    )

    return {
        "fanout_scheduler": True,
        "status": "running",
        "total": len(param_sets),
        "source_rows": len(all_rows),
        "unique_projects": len(param_sets),
        "duplicate_project_rows": duplicate_project_rows,
        "skipped_empty_project_code": skipped_empty_project_code,
        "years": years,
        "max_concurrency": max_concurrency,
    }


# ---------------------------------------------------------------------------
# Date-range fan-out handlers
# ---------------------------------------------------------------------------

def backfill_daily_meetings_by_range(ctx: dict[str, Any]) -> dict[str, Any]:
    """Date-range fan-out: split date range into chunks, create fanout_run."""
    return _date_range_fan_out(
        ctx=ctx,
        child_command="refresh_daily_meetings_by_range",
        start_date_param="startDate",
        end_date_param="endDate",
        chunk_days=7,
    )


def _date_range_fan_out(
    *,
    ctx: dict[str, Any],
    child_command: str,
    start_date_param: str = "startDate",
    end_date_param: str = "endDate",
    chunk_days: int = 7,
    date_format: str = "%Y-%m-%d",
) -> dict[str, Any]:
    """Generic date-range fan-out: split date range, create fanout_run.

    Handler returns immediately — scheduler tick advances execution.
    """
    store = ctx.get("operations") or ctx["store"]
    parent_job_id = ctx["ingestion_job_id"]
    parent_command = ctx["command"].name
    plugin_id = ctx["plugin"].name
    params = ctx.get("params", {})

    # Allow chunk_days override from params
    if "chunk_days" in params:
        chunk_days = int(params["chunk_days"])

    max_concurrency = _resolve_concurrency(ctx["command"], params)
    cooldown_seconds = _resolve_cooldown(ctx["command"], params, default=2.0)
    consecutive_failure_threshold = _resolve_failure_threshold(params)

    # Parameter validation
    if chunk_days < 1:
        error_msg = f"date_range_fan_out: chunk_days must be >= 1, got {chunk_days}"
        logger.error(error_msg)
        store.mark_job(parent_job_id, status="failed", error=error_msg)
        return {"total": 0, "succeeded": 0, "failed": 0, "error": error_msg}
    if cooldown_seconds < 0:
        error_msg = f"date_range_fan_out: cooldown_seconds must be >= 0, got {cooldown_seconds}"
        logger.error(error_msg)
        store.mark_job(parent_job_id, status="failed", error=error_msg)
        return {"total": 0, "succeeded": 0, "failed": 0, "error": error_msg}
    if consecutive_failure_threshold < 1:
        error_msg = f"date_range_fan_out: consecutive_failure_threshold must be >= 1, got {consecutive_failure_threshold}"
        logger.error(error_msg)
        store.mark_job(parent_job_id, status="failed", error=error_msg)
        return {"total": 0, "succeeded": 0, "failed": 0, "error": error_msg}

    # 1. Parse dates
    start_str = params.get(start_date_param)
    end_str = params.get(end_date_param)
    if not start_str or not end_str:
        error_msg = f"date_range_fan_out requires {start_date_param} and {end_date_param}"
        logger.error(error_msg)
        return {"total": 0, "succeeded": 0, "failed": 0, "error": error_msg}

    start_date = datetime.strptime(str(start_str), date_format).date()
    end_date = datetime.strptime(str(end_str), date_format).date()

    # 2. Generate chunks
    chunks: list[tuple[date, date]] = []
    current = start_date
    while current <= end_date:
        chunk_end = min(current + timedelta(days=chunk_days - 1), end_date)
        chunks.append((current, chunk_end))
        current = chunk_end + timedelta(days=1)

    if not chunks:
        store.mark_job(parent_job_id, status="succeeded", result={"total": 0, "succeeded": 0, "failed": 0})
        return {"total": 0, "succeeded": 0, "failed": 0}

    logger.info("date_range_fan_out %s: %d chunks from %s to %s (chunk_days=%d, max_concurrency=%d, circuit_breaker=%d)",
                child_command, len(chunks), start_date, end_date, chunk_days, max_concurrency, consecutive_failure_threshold)

    # 3. Build param_sets for each chunk
    param_sets: list[dict[str, str]] = []
    for chunk_start, chunk_end in chunks:
        child_params = dict(params)
        child_params[start_date_param] = chunk_start.strftime(date_format)
        child_params[end_date_param] = chunk_end.strftime(date_format)
        # Remove fan-out control params — must not be passed to downloader child
        child_params.pop("chunk_days", None)
        child_params.pop("cooldown_seconds", None)
        child_params.pop("consecutive_failure_threshold", None)
        child_params.pop("max_concurrency", None)
        child_params.pop("max_items", None)
        param_sets.append(child_params)

    # 4. Create fanout_run + fanout_items (single transaction)
    store.create_fanout_run_with_items(
        parent_job_id=parent_job_id,
        plugin_id=plugin_id,
        parent_command=parent_command,
        child_command=child_command,
        param_sets=param_sets,
        max_concurrency=max_concurrency,
        cooldown_seconds=cooldown_seconds,
        consecutive_failure_threshold=consecutive_failure_threshold,
    )

    store.mark_job(
        parent_job_id,
        status="running",
        result={"fanout_scheduler": True, "total": len(param_sets), "date_range": f"{start_date}~{end_date}",
                "chunk_days": chunk_days, "max_concurrency": max_concurrency},
    )

    return {"status": "running", "total": len(param_sets), "date_range": f"{start_date}~{end_date}",
            "chunk_days": chunk_days, "max_concurrency": max_concurrency}


# ---------------------------------------------------------------------------
# Yesterday incremental handler
# ---------------------------------------------------------------------------

def refresh_daily_meetings_yesterday(ctx: dict[str, Any]) -> dict[str, Any]:
    """Resolve yesterday's date and submit a single daily_meeting_range child job."""
    store = ctx.get("operations") or ctx["store"]
    parent_job_id = ctx["ingestion_job_id"]
    operations = ctx.get("operations") or ctx.get("job_service")
    submit_command = operations.submit_command if operations is not None else None
    if submit_command is None:
        store.mark_job(parent_job_id, status="failed", error="job_service not available")
        return {"total": 1, "succeeded": 0, "failed": 1, "error": "job_service not available"}

    yesterday = datahub_yesterday().isoformat()
    child_params = {"startDate": yesterday, "endDate": yesterday}
    try:
        result = submit_command(
            "refresh_daily_meetings_by_range",
            child_params,
            source="scheduler",
            parent_job_id=parent_job_id,
        )
    except Exception as exc:
        store.mark_job(parent_job_id, status="failed", error=str(exc))
        return {"total": 1, "succeeded": 0, "failed": 1, "error": str(exc)}

    payload = {"total": 1, "items": [{
        "params": child_params,
        "ingestion_job_id": result.ingestion_job_id,
        "status": result.status,
    }]}
    store.mark_job(parent_job_id, status="running", result=payload)
    return {"status": "running", **payload}
