"""Unified job service — single entry point for triggering and querying ingestion jobs.

All callers (CLI, API, future scheduler, future UI) should go through this service
instead of directly calling store / trigger_runtime / fan_out.
"""

from __future__ import annotations

import logging
from typing import Any
from urllib.error import URLError
from uuid import uuid4

from src.datahub.contracts.collector import ConnectorClient
from src.datahub.contracts.specs import CommandSpec, PluginSpec
from src.datahub.control.job_ids import new_producer_job_id
from src.datahub.control.job_state import FanoutClaim, observed_status
from src.datahub.core.services.child_retry import retry_failed_children as retry_failed_children_impl
from src.datahub.core.services.job_types import (
    RETRYABLE_STATUSES,
    VALID_SOURCES,
    JobResult,
    JobServiceError,
    bump_internal_retry_meta,
    get_internal_retry_count,
    strip_internal_params,
)
from src.datahub.plugin_runtime.handlers import build_handler_context, load_plugin_handler, run_handler_async
from src.datahub.plugin_runtime.manifest import find_command, find_plugin_for_job
from src.datahub.storage.sqlite import DataHubStore

logger = logging.getLogger(__name__)

__all__ = [
    "RETRYABLE_STATUSES",
    "VALID_SOURCES",
    "JobResult",
    "JobService",
    "JobServiceError",
    "bump_internal_retry_meta",
    "get_internal_retry_count",
    "strip_internal_params",
]


class JobService:
    """Unified service for submitting and querying ingestion jobs."""

    def __init__(
        self,
        *,
        store: DataHubStore,
        plugins: list[PluginSpec],
        trigger_clients: dict[str, ConnectorClient],
        callback_base_url: str = "",
        callback_headers: dict[str, str] | None = None,
    ):
        self._store = store
        self._plugins = plugins
        self._trigger_clients = trigger_clients
        self._callback_base_url = callback_base_url
        self._callback_headers = callback_headers

    def submit_command(
        self,
        command_name: str,
        params: dict[str, Any] | None = None,
        source: str = "api",
        *,
        parent_job_id: str | None = None,
        retry_of_job_id: str | None = None,
        fanout_claim: FanoutClaim | None = None,
        scheduled_step_id: int | None = None,
    ) -> JobResult:
        """Submit a command for execution.

        Args:
            command_name: The plugin-declared command to trigger.
            params: Command parameters.
            source: Who triggered this job — one of cli/api/scheduler/ui_manual/retry.

        Returns:
            JobResult with ingestion_job_id and initial status.

        Raises:
            JobServiceError: On validation or execution failure.
        """
        if source not in VALID_SOURCES:
            raise JobServiceError("invalid_source", f"source must be one of {sorted(VALID_SOURCES)}, got '{source}'")

        params = params or {}
        # Strip any externally-provided __datahub to prevent forgery
        params = strip_internal_params(params)
        command = find_command(self._plugins, command_name)
        plugin = find_plugin_for_job(self._plugins, command_name)

        if command is None or plugin is None:
            # Check if command exists but is disabled
            for p in self._plugins:
                for c in p.commands:
                    if c.name == command_name and not c.enabled:
                        raise JobServiceError("command_disabled", f"command {command_name} is currently disabled")
            raise JobServiceError("unknown_command", f"command {command_name} not declared by any plugin")
        for param in command.required_params:
            if param not in params or params[param] is None:
                raise JobServiceError("missing_required_param", f"command {command_name} requires param {param}")

        ingestion_job_id = f"ing_{command_name}_{uuid4().hex[:12]}"
        producer_job_id = new_producer_job_id(command_name, params, command)
        trigger_type = command.trigger.get("type", "downloader_sync")

        handler_path = command.trigger.get("handler")
        if trigger_type == "plugin_handler" and not handler_path:
            raise JobServiceError("invalid_trigger", f"command {command_name} trigger has no handler")

        claim_args = {"fanout_claim": fanout_claim} if fanout_claim is not None else {}
        if scheduled_step_id is not None:
            claim_args["scheduled_step_id"] = scheduled_step_id
        created = self._store.create_ingestion_job(
            ingestion_job_id=ingestion_job_id,
            producer_job_id=producer_job_id,
            job_type=command_name,
            params=params,
            plugin_id=plugin.name,
            source=source,
            parent_job_id=parent_job_id,
            retry_of_job_id=retry_of_job_id,
            **claim_args,
        )
        if created is False:
            raise JobServiceError("fanout_claim_lost", f"claim expired for {command_name}")

        return self._dispatch(ingestion_job_id, producer_job_id, command, plugin, params, fanout_claim)

    def _dispatch(
        self,
        ingestion_job_id: str,
        producer_job_id: str,
        command: CommandSpec,
        plugin: PluginSpec,
        params: dict[str, Any],
        fanout_claim: FanoutClaim | None,
    ) -> JobResult:
        """Submit an already persisted attempt. Only that attempt may observe the reply."""
        command_name = command.name
        guard = {"expected_producer_job_id": producer_job_id, "expected_statuses": ("triggering",)}

        def current_result() -> JobResult:
            job = self._store.get_job(ingestion_job_id)
            return JobResult(ingestion_job_id, job["status"], job["downloader_job_id"])

        if command.trigger.get("type") == "plugin_handler":
            handler_path = command.trigger.get("handler")
            if not self._store.mark_job(ingestion_job_id, status="running", **guard):
                return current_result()
            try:
                handler = load_plugin_handler(handler_path, plugin_name=plugin.name)
                ctx = build_handler_context(
                    store=self._store,
                    plugins=self._plugins,
                    trigger_clients=self._trigger_clients,
                    ingestion_job_id=ingestion_job_id,
                    callback_base_url=self._callback_base_url,
                    callback_headers=self._callback_headers,
                    params=params,
                    command=command,
                    plugin=plugin,
                    job_service=self,
                )
                run_handler_async(handler, ctx)
            except Exception as exc:
                self._store.mark_job(ingestion_job_id, status="failed", error=str(exc),
                                     expected_producer_job_id=producer_job_id, expected_statuses=("running",))
                raise JobServiceError("plugin_handler_failed", str(exc), ingestion_job_id=ingestion_job_id) from exc

            return JobResult(
                ingestion_job_id=ingestion_job_id,
                status="running",
                message="plugin_handler started in background",
            )

        client = self._trigger_clients.get(plugin.name)
        if client is None:
            self._store.mark_job(ingestion_job_id, status="failed", error="no external trigger connector configured", **guard)
            raise JobServiceError("no_connector", f"no connector configured for command {command_name}", ingestion_job_id=ingestion_job_id)

        downloader_job_type = command.trigger.get("job_type")
        if not downloader_job_type:
            self._store.mark_job(ingestion_job_id, status="failed", error="command trigger has no job_type", **guard)
            raise JobServiceError("invalid_trigger", f"command {command_name} trigger has no job_type", ingestion_job_id=ingestion_job_id)

        callback_url = f"{self._callback_base_url}/ingestion/v1/table-batches"
        try:
            response = client.sync(
                producer_job_id=producer_job_id,
                job_type=downloader_job_type,
                params=params,
                callback_url=callback_url,
                callback_headers=self._callback_headers,
            )
        except Exception as exc:
            reason = exc.reason if isinstance(exc, URLError) else exc
            if fanout_claim is not None or isinstance(reason, (TimeoutError, ConnectionResetError, BrokenPipeError)):
                # Do not resubmit a potentially accepted request. The poller
                # reconciles it using the ID persisted before the external call.
                logger.warning("submission result unknown for %s: %s", producer_job_id, exc)
                return current_result()
            if not self._store.mark_job(ingestion_job_id, status="failed", error=str(exc), **guard):
                return current_result()
            raise JobServiceError("external_sync_failed", str(exc), ingestion_job_id=ingestion_job_id) from exc

        status = str(response.get("status") or "accepted")
        if status in ("succeeded", "partial", "failed", "cancelled"):
            current = self._store.get_job(ingestion_job_id)
            status = observed_status(status, response.get("sealed_message_count"), (current or {}).get("message_received") or 0)
            guard["expected_statuses"] = ("triggering", "accepted", "submitted", "running", "delivering")
        error = (response.get("current_message") or response.get("error")) if status in ("failed", "partial") else None
        if not self._store.mark_job(
            ingestion_job_id, status=status, producer_status=response, error=error, **guard,
        ):
            return current_result()
        return JobResult(ingestion_job_id, status, producer_job_id)

    def get_job_detail(self, ingestion_job_id: str) -> dict[str, Any] | None:
        """Get job detail by ingestion_job_id.

        Returns:
            Job dict or None if not found.
        """
        return self._store.get_job(ingestion_job_id)

    def retry_job(
        self, ingestion_job_id: str, *, source: str = "retry", reason: str = "manual",
        fanout_claim: FanoutClaim | None = None,
    ) -> JobResult:
        """Retry a failed job in-place using the same ingestion_job_id.

        Only jobs in a failed terminal state (failed / partial / cancelled) can be retried.
        The job is reopened with bumped __datahub.retry_count in params_json.
        No new ingestion_jobs row is created.

        Args:
            ingestion_job_id: The job ID to retry (same ID will be reused).
            source: Source label for the retry (default: "retry").

        Returns:
            JobResult with the same ingestion_job_id.

        Raises:
            JobServiceError: If the job is not found, has no command,
                is not in a retryable state, or is already running.
        """
        import json

        original = self._store.get_job(ingestion_job_id)
        if not original:
            raise JobServiceError("job_not_found", f"ingestion job {ingestion_job_id} not found")

        original_status = original.get("status", "")
        if original_status not in RETRYABLE_STATUSES:
            raise JobServiceError(
                "job_not_retryable",
                f"job {ingestion_job_id} has status '{original_status}', only {sorted(RETRYABLE_STATUSES)} can be retried",
            )

        command_name = original.get("trigger_key")
        if not command_name:
            raise JobServiceError("no_command", f"original job {ingestion_job_id} has no command")

        # Read and bump internal retry metadata
        params = json.loads(original.get("params_json") or "{}")
        last_error = original.get("error")
        params = bump_internal_retry_meta(params, reason=reason, last_error=last_error)

        # Reopen the same job row
        command = find_command(self._plugins, command_name)
        plugin = find_plugin_for_job(self._plugins, command_name)
        if command is None or plugin is None:
            raise JobServiceError("unknown_command", f"command {command_name} not found")

        if command.trigger.get("type") == "plugin_handler" and self._store.get_fanout_run(ingestion_job_id):
            raise JobServiceError("fanout_retry_required", "use retry-failed-children on this fan-out parent")
        parent_id = original.get("parent_job_id")
        if parent_id and fanout_claim is None and self._store.get_fanout_run(parent_id):
            raise JobServiceError(
                "fanout_retry_required", f"use retry-failed-children on parent {parent_id}", ingestion_job_id=parent_id,
            )

        producer_job_id = new_producer_job_id(command_name, params, command)
        reopened = self._store.reopen_job_for_retry(
            ingestion_job_id,
            new_downloader_job_id=producer_job_id,
            params_json=json.dumps(params, ensure_ascii=False),
            source=source,
            expected_producer_job_id=original.get("downloader_job_id"),
            fanout_claim=fanout_claim,
        )

        # Concurrent protection: if reopen failed, another retry may have already started
        if not reopened:
            recheck = self._store.get_job(ingestion_job_id)
            if not recheck:
                raise JobServiceError("job_not_found", f"ingestion job {ingestion_job_id} not found")
            if recheck["status"] in ("triggering", "running", "accepted", "submitted"):
                raise JobServiceError(
                    "retry_already_started",
                    f"job {ingestion_job_id} is already {recheck['status']}, cannot retry again",
                    ingestion_job_id=ingestion_job_id,
                )
            raise JobServiceError(
                "job_not_retryable",
                f"job {ingestion_job_id} has status '{recheck['status']}', only {sorted(RETRYABLE_STATUSES)} can be retried",
                ingestion_job_id=ingestion_job_id,
            )

        return self._dispatch(
            ingestion_job_id, producer_job_id, command, plugin, strip_internal_params(params), fanout_claim,
        )

    def retry_failed_children(
        self,
        parent_job_id: str,
        item_indexes: list[int] | None = None,
        *,
        source: str = "retry",
    ) -> dict[str, Any]:
        """Retry failed/skipped children of a fan-out parent job in-place."""
        run = self._store.get_fanout_run(parent_job_id)
        if not run:
            raise JobServiceError("not_fanout_parent", f"job {parent_job_id} is not a fanout parent")
        plugin = find_plugin_for_job(self._plugins, run["child_command"])
        if plugin is None:
            raise JobServiceError("unknown_command", f"unknown child command {run['child_command']}")
        command = find_command(self._plugins, run["child_command"])
        if command.trigger.get("type") != "plugin_handler" and plugin.name not in self._trigger_clients:
            raise JobServiceError("no_connector", "no connector configured for child retry")
        return retry_failed_children_impl(self._store, parent_job_id, item_indexes, source=source)
