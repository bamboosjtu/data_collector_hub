from __future__ import annotations

from typing import Any
from uuid import uuid4

from src.datahub.contracts.specs import CommandSpec


def new_producer_job_id(command_name: str, params: dict[str, Any], command: CommandSpec | None = None) -> str:
    suffix = None
    if command:
        for param in command.required_params:
            if params.get(param):
                suffix = str(params[param])
                break
    if not suffix:
        suffix = uuid4().hex[:12]
    safe_suffix = suffix.replace(":", "_").replace("/", "_").replace("\\", "_")
    return f"job_{command_name}_{safe_suffix}_{uuid4().hex[:8]}"
