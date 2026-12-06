"""Collection-plan parameter resolution and public result types."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from src.datahub.core.time_utils import datahub_today, datahub_yesterday

_DOLLAR_PLACEHOLDERS = {
    "$today": lambda: datahub_today().isoformat(),
    "$yesterday": lambda: datahub_yesterday().isoformat(),
    "$current_year": lambda: str(datahub_today().year),
}


def resolve_plan_params(params: Any) -> Any:
    """Recursively resolve $-placeholders in plan step params.

    Only string values matching a placeholder are replaced; lists and dicts
    are traversed recursively.
    """
    if isinstance(params, str):
        resolver = _DOLLAR_PLACEHOLDERS.get(params)
        return resolver() if resolver else params
    if isinstance(params, list):
        return [resolve_plan_params(item) for item in params]
    if isinstance(params, dict):
        return {key: resolve_plan_params(value) for key, value in params.items()}
    return params


class CollectionPlanError(Exception):
    """Raised when a collection plan operation fails."""

    def __init__(self, error_code: str, message: str):
        self.error_code = error_code
        self.message = message
        super().__init__(message)


@dataclass
class StartPlanRunResult:
    """Result of starting a plan run (returned immediately, before execution)."""

    run_id: str
    status: str
