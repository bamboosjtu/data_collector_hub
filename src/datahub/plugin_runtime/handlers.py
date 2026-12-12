"""Thin plugin_handler trigger mechanism.

Core provides only the mechanism to load and invoke a plugin-declared handler.
All fan-out logic, date slicing, auto_params, and data queries belong in plugins.

Trigger config example::

    trigger:
      type: plugin_handler
      handler: <plugin_module>.<module>:<function>

Core resolves the handler, builds a context dict, and calls it.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Any

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class HandlerOperations:
    query_table: Callable[..., list[dict[str, Any]]]
    iter_table_rows: Callable[..., Iterator[dict[str, Any]]]
    mark_job: Callable[..., bool]
    create_fanout_run_with_items: Callable[..., None]
    submit_command: Callable[..., Any] | None


def load_plugin_handler(handler_path: str, *, plugin_name: str | None = None):
    """Load a handler function from a module:path string.

    Example: "myplugin.fan_out:refresh_items"

    If plugin_name is provided, validates that the handler module prefix
    matches the plugin name (e.g. "myplugin.xxx" must belong to plugin "myplugin").
    """
    if ":" not in handler_path:
        raise ValueError(f"Invalid handler path: {handler_path!r} — expected 'module:function'")
    module_path, func_name = handler_path.rsplit(":", 1)

    # Validate handler belongs to the declaring plugin
    if plugin_name is not None:
        prefix = module_path.split(".")[0]
        if prefix != plugin_name:
            raise ValueError(
                f"plugin_handler '{handler_path}' must be scoped to plugin '{plugin_name}' "
                f"(expected prefix '{plugin_name}.xxx', got '{prefix}')"
            )

    import importlib
    module = importlib.import_module(f"plugins.{module_path}")
    handler = getattr(module, func_name)
    if not callable(handler):
        raise TypeError(f"Handler {handler_path!r} is not callable")
    return handler


def build_handler_context(
    *,
    store: Any,
    plugins: list,
    trigger_clients: dict[str, Any],
    ingestion_job_id: str,
    callback_base_url: str,
    callback_headers: dict[str, str] | None = None,
    params: dict[str, Any],
    command: Any,
    plugin: Any,
    job_service: Any | None = None,
) -> dict[str, Any]:
    """Build the context dict passed to plugin handlers.

    This is the only contract between core and plugin handlers.
    Core does not prescribe what the handler does with it.
    """
    context = {
        "ingestion_job_id": ingestion_job_id,
        "params": params,
        "command": command,
        "plugin": plugin,
    }
    if command.trigger.get("context") == "operations":
        context["operations"] = HandlerOperations(
            query_table=store.query_table,
            iter_table_rows=store.iter_table_rows,
            mark_job=store.mark_job,
            create_fanout_run_with_items=store.create_fanout_run_with_items,
            submit_command=job_service.submit_command if job_service is not None else None,
        )
    else:
        context.update(
            store=store, plugins=plugins, trigger_clients=trigger_clients, callback_base_url=callback_base_url,
            callback_headers=callback_headers, job_service=job_service,
        )
    return context


def run_handler_async(handler, ctx: dict[str, Any]) -> None:
    """Run a plugin handler in a background thread.

    This is the only async mechanism core provides for plugin handlers.
    """
    def _run():
        try:
            handler(ctx)
        except Exception as exc:
            logger.exception("plugin_handler async execution failed: %s", exc)
            try:
                operations = ctx.get("operations") or ctx.get("store")
                parent_job_id = ctx.get("ingestion_job_id")
                if operations and parent_job_id:
                    operations.mark_job(parent_job_id, status="failed", error=str(exc))
            except Exception:
                logger.exception("failed to mark plugin_handler job failed")

    thread = threading.Thread(target=_run, daemon=True, name=f"plugin-handler-{ctx.get('ingestion_job_id', 'unknown')}")
    thread.start()
