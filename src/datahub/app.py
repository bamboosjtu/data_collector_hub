from __future__ import annotations

import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from src.datahub.api import (
    build_admin_router,
    build_health_router,
    build_ingestion_router,
    build_metadata_router,
    build_ops_router,
    build_schedules_router,
    register_query_routes,
)
from src.datahub.api.auth import require_scope
from src.datahub.contracts.collector import ConnectorClient
from src.datahub.control.polling import poll_downloader_jobs
from src.datahub.core.connectors import build_trigger_clients, connector_metadata
from src.datahub.core.fanout_scheduler import start_fanout_scheduler
from src.datahub.core.services.collection_plan_service import CollectionPlanService
from src.datahub.core.services.job_service import JobService
from src.datahub.core.time_utils import datahub_timezone_name
from src.datahub.ingestion.service import IngestionService
from src.datahub.plugin_runtime.manifest import PluginLoadError, build_normalizer_map, build_scope_map
from src.datahub.plugin_runtime.validation import prepare_plugins
from src.datahub.settings import Settings
from src.datahub.storage.sqlite import DataHubStore

logger = logging.getLogger(__name__)


def _start_status_poller(store: DataHubStore, trigger_clients: dict[str, ConnectorClient], interval: float = 5.0, stale_threshold: int = 1800) -> tuple[threading.Event, threading.Thread]:
    """Start a background thread that polls downloader job status."""
    stop_event = threading.Event()

    def _poll_loop():
        while not stop_event.is_set():
            try:
                summary = poll_downloader_jobs(store, trigger_clients, stale_threshold_seconds=stale_threshold)
                if summary["updated"] > 0 or summary["stale"] > 0:
                    logger.info("status poll: %s", summary)
            except Exception:
                logger.exception("status poll error")
            stop_event.wait(timeout=interval)

    thread = threading.Thread(target=_poll_loop, daemon=True, name="hub-status-poller")
    thread.start()
    return stop_event, thread


def _start_collection_scheduler(
    plan_service: CollectionPlanService,
    settings: Settings,
) -> tuple[threading.Event, threading.Thread] | None:
    """Start the collection scheduler background thread. Returns (event, thread) or None if disabled."""
    if not settings.collection_scheduler_enabled:
        logger.info("collection scheduler disabled (DATAHUB_COLLECTION_SCHEDULER_ENABLED not set)")
        return None

    stop_event = threading.Event()
    tick_interval = float(settings.collection_scheduler_tick_seconds)

    def loop():
        while not stop_event.is_set():
            try:
                plan_service.scheduler_tick()
            except Exception as exc:
                logger.error("collection scheduler tick error: %s", exc, exc_info=True)
            stop_event.wait(tick_interval)

    thread = threading.Thread(target=loop, name="hub-collection-scheduler", daemon=True)
    thread.start()
    logger.info("collection scheduler started (tick=%ds)", settings.collection_scheduler_tick_seconds)
    return stop_event, thread


def create_app(
    settings: Settings | None = None,
    store: DataHubStore | None = None,
    trigger_clients: dict[str, ConnectorClient] | None = None,
) -> FastAPI:
    active_settings = settings or Settings.from_env()
    plugins, plugin_failures, registry = prepare_plugins(
        active_settings.plugin_dir,
        strict=active_settings.strict_plugins,
    )
    if plugin_failures:
        logger.error(
            "loaded %d plugins with %d failure(s): %s",
            len(plugins),
            len(plugin_failures),
            ", ".join(f"{failure.directory}: {failure.error}" for failure in plugin_failures),
        )
    active_store = store or DataHubStore(active_settings.db_path, registry, scope_mappings=build_scope_map(plugins))
    active_store.init_schema(dev_mode=active_settings.dev_mode)
    purged = active_store.purge_failed_payloads(active_settings.failed_payload_retention_days)
    if purged:
        logger.info(
            "purged raw payloads from %d failed messages older than %d days",
            purged,
            active_settings.failed_payload_retention_days,
        )
    clients = trigger_clients if trigger_clients is not None else build_trigger_clients(plugins)
    normalizer_map = build_normalizer_map(plugins)
    ingestion_service = IngestionService(
        active_store,
        normalizer_map=normalizer_map,
        artifact_dir=str(active_settings.artifact_dir) if active_settings.artifact_dir else None,
    )
    ingest_executor = ThreadPoolExecutor(
        max_workers=active_settings.ingest_workers,
        thread_name_prefix="hub-ingest",
    )
    ingest_admission = threading.BoundedSemaphore(active_settings.ingest_max_pending)
    callback_headers = {"X-API-Key": active_settings.callback_api_key} if active_settings.callback_api_key else None
    job_service = JobService(
        store=active_store,
        plugins=plugins,
        trigger_clients=clients,
        callback_base_url=active_settings.callback_base_url,
        callback_headers=callback_headers,
    )

    # Collection plan service; plans are declared by plugins, not by core.
    plan_service = CollectionPlanService(
        store=active_store,
        job_service=job_service,
        plans=tuple(plan for plugin in plugins for plan in plugin.plans),
    )
    plan_service.seed_default_plans()
    # Always clean up stale runs on startup (regardless of scheduler enabled)
    plan_service.mark_stale_runs()

    def _start_background(app: FastAPI) -> list[tuple[threading.Event, threading.Thread]]:
        handles: list[tuple[threading.Event, threading.Thread]] = []
        app.state.status_poller_stop = None
        app.state.fanout_scheduler_stop = None
        app.state.collection_scheduler_stop = None
        if clients:
            stop_event, thread = _start_status_poller(active_store, clients, interval=5.0, stale_threshold=1800)
            app.state.status_poller_stop = stop_event
            app.state.status_poller_thread = thread
            handles.append((stop_event, thread))
            logger.info("status poller started (interval=5s, stale_threshold=1800s)")

        if clients or any(cmd.trigger.get("type") == "plugin_handler" for p in plugins for cmd in p.commands):
            stop_event, thread = start_fanout_scheduler(
                active_store,
                clients,
                plugins,
                callback_base_url=active_settings.callback_base_url,
                callback_headers=callback_headers,
                tick_interval=3.0,
                job_service=job_service,
            )
            app.state.fanout_scheduler_stop = stop_event
            app.state.fanout_scheduler_thread = thread
            handles.append((stop_event, thread))
            logger.info("fan-out scheduler started (tick=3s)")

        scheduler = _start_collection_scheduler(plan_service, active_settings)
        if scheduler is not None:
            stop_event, thread = scheduler
            app.state.collection_scheduler_stop = stop_event
            app.state.collection_scheduler_thread = thread
            handles.append((stop_event, thread))
        return handles

    def _stop_background(handles: list[tuple[threading.Event, threading.Thread]]) -> None:
        plan_service.shutdown()
        for stop_event, _thread in handles:
            stop_event.set()
        for _stop_event, thread in handles:
            thread.join(timeout=5.0)
        ingest_executor.shutdown(wait=False, cancel_futures=False)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        handles = _start_background(app)
        app.state.background_started = True
        try:
            yield
        finally:
            app.state.background_started = False
            _stop_background(handles)

    app = FastAPI(title="DataCollectorHub MVP", version="1.0.0", lifespan=lifespan)

    def time_headers() -> dict[str, str]:
        return {"X-DataHub-Timezone": datahub_timezone_name(), "X-DataHub-Time-Format": "local-wall-clock"}

    @app.exception_handler(Exception)
    async def internal_error(request: Request, exc: Exception):
        # Starlette's outer error middleware handles uncaught exceptions after
        # the regular HTTP middleware has unwound. It re-raises for logging.
        return JSONResponse({"detail": "Internal Server Error"}, status_code=500, headers=time_headers())

    @app.middleware("http")
    async def add_timezone_header(request: Request, call_next):
        response = await call_next(request)
        response.headers.update(time_headers())
        return response

    app.state.settings = active_settings
    app.state.plugins = plugins
    app.state.plugin_failures = plugin_failures
    app.state.registry = registry
    app.state.store = active_store
    app.state.trigger_clients = clients
    app.state.connector_metadata = connector_metadata(plugins)
    app.state.job_service = job_service
    app.state.plan_service = plan_service
    app.state.ingestion_service = ingestion_service
    app.state.ingestion_executor = ingest_executor
    app.state.ingestion_admission = ingest_admission
    app.state.background_started = False

    @app.exception_handler(RequestValidationError)
    async def validation_error_handler(request: Request, exc: RequestValidationError):
        errors = exc.errors()
        logger.warning("RequestValidationError %s %s: %s", request.method, request.url.path, errors)
        return JSONResponse(status_code=422, content={"detail": errors})

    app.include_router(
        build_health_router(
            registry,
            store=active_store,
            settings=active_settings,
            plugin_failures=plugin_failures,
        )
    )
    @app.post("/admin/plugins/validate", dependencies=[Depends(require_scope(active_store, "admin"))])
    def validate_plugins() -> dict[str, object]:
        """Validate the plugin directory without mutating the running app.

        Applying a changed plugin set still requires a restart because routers,
        registry and store are wired at create_app() time.
        """
        try:
            loaded, failures, _registry = prepare_plugins(
                active_settings.plugin_dir, strict=False,
            )
        except PluginLoadError as exc:
            return {
                "loaded": [],
                "failures": [{"directory": "<cross-plugin>", "error": str(exc)}],
                "applied": False,
                "note": "restart required to apply plugin changes",
            }
        return {
            "loaded": [plugin.name for plugin in loaded],
            "failures": [{"directory": failure.directory, "error": failure.error} for failure in failures],
            "applied": False,
            "note": "restart required to apply plugin changes",
        }

    app.include_router(
        build_metadata_router(plugins, registry),
        dependencies=[Depends(require_scope(active_store, "query"))],
    )
    app.include_router(build_admin_router(
        active_store,
        failed_payload_retention_days=active_settings.failed_payload_retention_days,
    ))
    app.include_router(build_ops_router(store=active_store))
    app.include_router(build_schedules_router(store=active_store, plan_service=plan_service))
    app.include_router(
        build_ingestion_router(
            settings=active_settings,
            plugins=plugins,
            store=active_store,
            trigger_clients=clients,
            ingestion_service=ingestion_service,
            job_service=job_service,
            executor=ingest_executor,
            admission=ingest_admission,
        )
    )
    register_query_routes(app, plugins, active_store)

    return app
