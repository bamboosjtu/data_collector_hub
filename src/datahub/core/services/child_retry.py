"""Retry failed fan-out children in-place."""

from __future__ import annotations

import json
from typing import Any

from src.datahub.core.services.job_types import (
    RETRYABLE_STATUSES,
    JobServiceError,
    bump_internal_retry_meta,
    strip_internal_params,
)


def retry_failed_children(
    service: Any,
    parent_job_id: str,
    item_indexes: list[int] | None = None,
    *,
    source: str = "retry",
    find_command: Any,
    find_plugin_for_job: Any,
    new_producer_job_id: Any,
    load_plugin_handler: Any,
    build_handler_context: Any,
    run_handler_async: Any,
) -> dict[str, Any]:
    """Retry failed/skipped children through JobService state transitions."""


    fanout_run = service._store.get_fanout_run(parent_job_id)
    if not fanout_run:
        raise JobServiceError("not_fanout_parent", f"job {parent_job_id} is not a fanout parent")

    failed_items = service._store.list_failed_fanout_items(parent_job_id, item_indexes=item_indexes)
    if not failed_items:
        raise JobServiceError("no_failed_children", f"no failed/skipped children found for fanout parent {parent_job_id}")

    child_command = fanout_run["child_command"]
    submitted = []
    skipped = []

    for item in failed_items:
        child_job_id = item.get("child_job_id")

        if child_job_id:
            child_job = service._store.get_job(child_job_id)
            if child_job and child_job["status"] not in RETRYABLE_STATUSES:
                skipped.append({
                    "item_index": item["item_index"],
                    "child_job_id": child_job_id,
                    "reason": f"child status={child_job['status']}",
                })
                continue

            # In-place retry: reopen the same child job
            try:
                params = json.loads(child_job.get("params_json") or "{}") if child_job else json.loads(item.get("params_json") or "{}")
                last_error = child_job.get("error") if child_job else None
                params = bump_internal_retry_meta(params, reason="manual", last_error=last_error)

                command = find_command(service._plugins, child_command)
                plugin = find_plugin_for_job(service._plugins, child_command)
                if command is None or plugin is None:
                    skipped.append({
                        "item_index": item["item_index"],
                        "child_job_id": child_job_id,
                        "reason": f"command {child_command} not found",
                    })
                    continue

                producer_job_id = new_producer_job_id(child_command, params, command)
                reopened = service._store.reopen_job_for_retry(
                    child_job_id,
                    new_downloader_job_id=producer_job_id,
                    params_json=json.dumps(params, ensure_ascii=False),
                    source=source,
                )
                if not reopened:
                    skipped.append({
                        "item_index": item["item_index"],
                        "child_job_id": child_job_id,
                        "reason": "child job changed state before retry",
                    })
                    continue

                # Trigger execution with stripped params
                business_params = strip_internal_params(params)
                trigger_type = command.trigger.get("type", "downloader_sync")

                if trigger_type == "plugin_handler":
                    service._store.mark_job(child_job_id, status="running")
                    handler_path = command.trigger.get("handler")
                    handler = load_plugin_handler(handler_path, plugin_name=plugin.name)
                    ctx = build_handler_context(
                        store=service._store,
                        plugins=service._plugins,
                        trigger_clients=service._trigger_clients,
                        ingestion_job_id=child_job_id,
                        callback_base_url=service._callback_base_url,
                        callback_headers=service._callback_headers,
                        params=business_params,
                        command=command,
                        plugin=plugin,
                        job_service=service,
                    )
                    run_handler_async(handler, ctx)
                else:
                    client = service._trigger_clients.get(plugin.name)
                    downloader_job_type = command.trigger.get("job_type")
                    if client and downloader_job_type:
                        callback_url = f"{service._callback_base_url}/ingestion/v1/table-batches"
                        try:
                            response = client.sync(
                                producer_job_id=producer_job_id,
                                job_type=downloader_job_type,
                                params=business_params,
                                callback_url=callback_url,
                                callback_headers=service._callback_headers,
                            )
                            service._store.mark_job(child_job_id, status=str(response.get("status") or "accepted"), producer_status=response)
                        except Exception as exc:
                            service._store.mark_job(child_job_id, status="failed", error=str(exc))
                    else:
                        service._store.mark_job(child_job_id, status="failed", error="no connector for child retry")

                # Update fanout_item: reset to submitted, same child_job_id, increment retry_count
                service._store.update_fanout_item_for_inplace_retry(item["id"])

                submitted.append({
                    "item_index": item["item_index"],
                    "child_job_id": child_job_id,
                    "status": "submitted",
                })
            except Exception as exc:
                skipped.append({
                    "item_index": item["item_index"],
                    "child_job_id": child_job_id,
                    "reason": f"retry failed: {exc}",
                })
        else:
            # No child_job_id yet — need to submit fresh
            params = json.loads(item.get("params_json") or "{}")
            try:
                result = service.submit_command(
                    child_command,
                    params,
                    source=source,
                    parent_job_id=parent_job_id,
                )
                service._store.update_fanout_item_for_retry(item["id"], new_child_job_id=result.ingestion_job_id)
                submitted.append({
                    "item_index": item["item_index"],
                    "child_job_id": result.ingestion_job_id,
                    "status": "submitted",
                })
            except JobServiceError as exc:
                skipped.append({
                    "item_index": item["item_index"],
                    "child_job_id": child_job_id,
                    "reason": f"submit failed: {exc.message}",
                })

    # Only reopen if we actually submitted retries
    if len(submitted) > 0:
        if fanout_run["status"] in ("partial", "failed", "succeeded"):
            service._store.reopen_fanout_run(parent_job_id)
            service._store.reopen_parent_ingestion_job(parent_job_id)
    elif skipped:
        raise JobServiceError(
            "no_retry_submitted",
            f"0 of {len(failed_items)} items submitted, {len(skipped)} skipped: "
            + "; ".join(f"item {s['item_index']}: {s['reason']}" for s in skipped[:5]),
        )

    return {
        "parent_job_id": parent_job_id,
        "submitted": len(submitted),
        "skipped": len(skipped),
        "items": submitted,
        "skipped_items": skipped,
    }
