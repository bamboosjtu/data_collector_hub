"""Exercise the actual production image using a disposable, isolated Compose project."""

from __future__ import annotations

import argparse
import json
import os
import socket
import subprocess
import time
import uuid
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener

ROOT = Path(__file__).resolve().parents[2]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--image", default="data-collector-hub:local")
    args = parser.parse_args()
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    base = f"http://127.0.0.1:{port}"
    project = "dh-smoke-" + uuid.uuid4().hex[:12]
    env = {k: v for k, v in os.environ.items() if not k.startswith(("DATAHUB_", "COMPOSE_"))}
    env.update(DATAHUB_PORT=str(port), DATAHUB_IMAGE=args.image)

    def compose(*params, success=True):
        result = subprocess.run(
            ["docker", "compose", "-p", project, "--env-file", ".env.example", "-f", "compose.yaml",
             "-f", "tests/docker/compose.test.yaml", *params],
            env=env, cwd=ROOT, stdout=subprocess.PIPE, text=True, timeout=180,
        )
        # init prints credentials once. Never echo captured output in CI.
        if (result.returncode == 0) != success:
            raise RuntimeError(f"Unexpected status {result.returncode} for {params[0]}")
        return result.stdout.strip()

    def api(path, key=None, payload=None, status=200):
        request = Request(base + path, data=json.dumps(payload).encode() if payload is not None else None,
                          headers={"Content-Type": "application/json", "X-Forwarded-For": "127.0.0.1"})
        if key:
            request.add_header("X-API-Key", key)
        try:
            response = build_opener(ProxyHandler({})).open(request, timeout=40)
        except HTTPError as exc:
            response = exc
        with response:
            assert response.status == status, (path, response.status, status)
            assert response.headers["X-DataHub-Time-Format"] == "local-wall-clock"
            return json.load(response)

    def verify_data():
        rows = api("/api/v1/project/towers", admin)
        assert rows["total"] == 1 and rows["items"][0]["id"] == "from-compose"
        compose("exec", "-T", "datahub", "python", "-c",
                "import pathlib; assert list(pathlib.Path('/artifacts/ingestion').rglob('*.json'))")

    try:
        compose("config", "--quiet")
        setup = ("run", "--rm", "--no-deps", "-T", "datahub", "init")
        keys = dict(line.split("=", 1) for line in compose(*setup).splitlines() if "=" in line)
        admin, ingestion = keys["admin"], keys["ingestion"]
        assert "Already initialized" in compose(*setup)
        start = ("up", "-d", "--no-build", "--pull", "never", "--wait", "--wait-timeout", "120")
        compose(*start)
        compose(*setup, success=False)
        assert api("/health/ready")["scheduler_enabled"]
        api("/ops", status=403)
        api("/metadata", status=401)
        api("/metadata", "dev-admin-key", status=401)
        api("/metadata", ingestion, status=403)
        api("/ingestion/v1/table-batches", admin, {}, 403)
        compose("exec", "-T", "datahub", "python", "-c",
                "from urllib.request import urlopen; assert urlopen('http://127.0.0.1:8000/ops').status == 200")
        job = api("/ingestion/v1/jobs", ingestion, {
            "command": "refresh_towers_for_project", "params": {"projectCode": "P"},
        }, 202)
        for _ in range(30):
            state = api("/ingestion/v1/jobs/" + job["ingestion_job_id"], admin)
            if state["status"] == "succeeded":
                break
            time.sleep(1)
        assert state["status"] == "succeeded" and state["message_received"] == 1
        verify_data()
        backup = compose("exec", "-T", "datahub", "python", "scripts/backup_sqlite.py", "--output-dir", "/backups")
        assert backup.startswith("/backups/")
        compose(*start, "--force-recreate")
        verify_data()
        api("/admin/api-keys", admin, {"name": "after-backup", "scopes": ["query"]}, 201)
        compose("stop", "datahub")
        compose("run", "--rm", "--no-deps", "-T", "datahub", "restore", "--from-backup", backup)
        compose(*start)
        verify_data()
        assert all(k["name"] != "after-backup" for k in api("/admin/api-keys", admin)["items"])
        print("Compose smoke passed: auth, single-instance lock, callback, polling, persistence, backup and restore")
    finally:
        compose("down", "--volumes", "--remove-orphans")


if __name__ == "__main__":
    main()
