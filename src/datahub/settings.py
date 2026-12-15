from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

logger = logging.getLogger(__name__)

# Sentinel indicating no explicit key was configured — dev mode will use a default.
_UNCONFIGURED = "DATAHUB_CALLBACK_API_KEY_NOT_SET"


@dataclass(frozen=True)
class Settings:
    db_path: Path = ROOT / "data" / "datahub_mvp.db"
    plugin_dir: Path = ROOT / "plugins"
    callback_base_url: str = "http://localhost:8000"
    callback_api_key: str = _UNCONFIGURED
    dev_mode: bool = False
    strict_plugins: bool = False
    failed_payload_retention_days: int = 30
    ingest_workers: int = 2
    ingest_max_pending: int = 100
    artifact_dir: Path | None = None
    collection_scheduler_enabled: bool = False
    collection_scheduler_tick_seconds: int = 30

    @classmethod
    def from_env(cls) -> Settings:
        raw_key = os.getenv("DATAHUB_CALLBACK_API_KEY", "").strip()
        key_file = os.getenv("DATAHUB_CALLBACK_API_KEY_FILE", "").strip()
        if key_file:
            if raw_key:
                raise RuntimeError("configure only one callback key source")
            raw_key = Path(key_file).read_text(encoding="utf-8").strip()
            if not raw_key:
                raise RuntimeError("callback key file is empty")
        raw_key = raw_key or _UNCONFIGURED
        dev_mode = os.getenv("DATAHUB_DEV_MODE", "0").strip().lower() in ("1", "true", "yes")

        # In dev mode, fall back to a known dev key if none configured.
        # In production mode, a missing key is a startup error.
        if raw_key == _UNCONFIGURED:
            if dev_mode:
                raw_key = "dev-ingestion-key"
                logger.warning("DATAHUB_CALLBACK_API_KEY not set; using dev default in dev mode")
            else:
                raise RuntimeError(
                    "DATAHUB_CALLBACK_API_KEY must be explicitly set in production "
                    "(set DATAHUB_DEV_MODE=1 for development defaults)"
                )

        return cls(
            db_path=Path(os.getenv("DATAHUB_DB_PATH", str(cls.db_path))),
            plugin_dir=Path(os.getenv("DATAHUB_PLUGIN_DIR", str(cls.plugin_dir))),
            callback_base_url=os.getenv("DATAHUB_CALLBACK_BASE_URL", cls.callback_base_url).rstrip("/"),
            callback_api_key=raw_key,
            dev_mode=dev_mode,
            strict_plugins=os.getenv("DATAHUB_STRICT_PLUGINS", "0").strip().lower() in ("1", "true", "yes"),
            failed_payload_retention_days=int(os.getenv("DATAHUB_FAILED_PAYLOAD_RETENTION_DAYS", "30")),
            ingest_workers=max(1, int(os.getenv("DATAHUB_INGEST_WORKERS", "2"))),
            ingest_max_pending=max(1, int(os.getenv("DATAHUB_INGEST_MAX_PENDING", "100"))),
            artifact_dir=Path(value) if (value := os.getenv("DATAHUB_ARTIFACT_DIR", "").strip()) else None,
            collection_scheduler_enabled=os.getenv("DATAHUB_COLLECTION_SCHEDULER_ENABLED", "").strip().lower() in ("1", "true", "yes"),
            collection_scheduler_tick_seconds=int(os.getenv("DATAHUB_COLLECTION_SCHEDULER_TICK_SECONDS", str(cls.collection_scheduler_tick_seconds))),
        )
