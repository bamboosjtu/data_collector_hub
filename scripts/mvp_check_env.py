"""Check ENV configuration completeness for DataHub deployment."""

from __future__ import annotations

import os
import sys

DEFAULT_DB_PATH = "data/datahub_mvp.db"
DEFAULT_CALLBACK_BASE_URL = "http://localhost:8000"


def _ok(msg: str) -> None:
    print(f"[OK]   {msg}")


def _warn(msg: str) -> None:
    print(f"[WARN] {msg}")


def _fail(msg: str) -> None:
    print(f"[FAIL] {msg}")


def _truthy(value: str | None) -> bool:
    return (value or "").strip().lower() in ("1", "true", "yes")


def check_required() -> bool:
    """Return True if all required checks pass."""
    all_ok = True

    db_path = os.getenv("DATAHUB_DB_PATH", DEFAULT_DB_PATH)
    parent = os.path.dirname(db_path)
    if parent:
        if os.path.isdir(parent):
            _ok(f"DATAHUB_DB_PATH={db_path} (parent directory exists)")
        else:
            ancestor = os.path.dirname(parent) or "."
            if os.path.isdir(ancestor):
                _ok(f"DATAHUB_DB_PATH={db_path} (parent directory creatable)")
            else:
                _fail(f"DATAHUB_DB_PATH={db_path} (parent directory does not exist and cannot be created)")
                all_ok = False
    else:
        _ok(f"DATAHUB_DB_PATH={db_path} (current directory)")

    base_url = os.getenv("DATAHUB_CALLBACK_BASE_URL", DEFAULT_CALLBACK_BASE_URL)
    if base_url.startswith(("http://", "https://")):
        _ok(f"DATAHUB_CALLBACK_BASE_URL={base_url}")
    else:
        _fail(f"DATAHUB_CALLBACK_BASE_URL={base_url} (must start with http:// or https://)")
        all_ok = False

    dev_mode = _truthy(os.getenv("DATAHUB_DEV_MODE"))
    api_key = os.getenv("DATAHUB_CALLBACK_API_KEY", "").strip()
    key_file = os.getenv("DATAHUB_CALLBACK_API_KEY_FILE", "").strip()
    if key_file:
        if api_key:
            _fail("configure only one callback key source")
            all_ok = False
        try:
            with open(key_file, encoding="utf-8") as handle:
                api_key = handle.read().strip()
        except (OSError, UnicodeError):
            api_key = ""
        if not api_key:
            _fail("DATAHUB_CALLBACK_API_KEY_FILE must be readable and nonempty")
            all_ok = False
    if dev_mode:
        if api_key:
            _ok("DATAHUB_CALLBACK_API_KEY is set")
        else:
            _warn("DATAHUB_CALLBACK_API_KEY is not set (dev mode - acceptable for development)")
    else:
        if api_key:
            _ok("DATAHUB_CALLBACK_API_KEY is set")
        else:
            _fail("DATAHUB_CALLBACK_API_KEY is not set (required in production mode)")
            all_ok = False

    _ok(f"DATAHUB_DEV_MODE={os.getenv('DATAHUB_DEV_MODE', '(not set)')}")
    return all_ok


def check_optional() -> None:
    """Print current values of optional variables."""
    for var in (
        "DATAHUB_COLLECTION_SCHEDULER_ENABLED",
        "DATAHUB_COLLECTION_SCHEDULER_TICK_SECONDS",
    ):
        _ok(f"{var}={os.getenv(var, '(not set)')}")

    plugin_dir = os.getenv("DATAHUB_PLUGIN_DIR")
    if plugin_dir is None:
        _ok("DATAHUB_PLUGIN_DIR=(not set)")
    elif os.path.isdir(plugin_dir):
        _ok(f"DATAHUB_PLUGIN_DIR={plugin_dir}")
    else:
        _warn(f"DATAHUB_PLUGIN_DIR={plugin_dir} (directory does not exist)")

    timezone = os.getenv("DATAHUB_TIMEZONE")
    if timezone is None:
        _ok("DATAHUB_TIMEZONE=(not set, default Asia/Shanghai)")
    else:
        try:
            from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

            ZoneInfo(timezone)
            _ok(f"DATAHUB_TIMEZONE={timezone}")
        except (ZoneInfoNotFoundError, ValueError):
            _warn(f"DATAHUB_TIMEZONE={timezone} (unknown IANA timezone)")


def main() -> None:
    print("=== DataHub MVP Environment Check ===\n")
    print("--- Required Variables ---")
    required_ok = check_required()
    print("\n--- Optional Variables ---")
    check_optional()
    print()
    if required_ok:
        _ok("All required checks passed")
        sys.exit(0)
    _fail("One or more required checks failed")
    sys.exit(1)


if __name__ == "__main__":
    main()
