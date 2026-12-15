"""Local fixture implementing the producer HTTP contract for the Compose test."""

import json
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.request import Request, urlopen


class Handler(BaseHTTPRequestHandler):
    def reply(self, payload):
        body = json.dumps(payload).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        self.reply({"status": "succeeded", "sealed_message_count": 1})

    def do_POST(self):
        if self.path != "/sync":
            self.send_error(404)
            return
        job = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        sink = job["sink"]
        if sink["url"] != "http://datahub:8000/ingestion/v1/table-batches":
            self.send_error(400)
            return
        batch = {
            "batch_version": "v1", "message_id": "compose", "payload_hash": "compose",
            "idempotency_key": "compose", "downloader_job_id": job["downloader_job_id"],
            "collect_run_id": "compose", "dataset_key": "tower", "snapshot_complete": True,
            "tables": [{"table_name": "dcp_project_tower", "scope_values": {"singleProjectCode": "P"},
                        "rows": [{"id": "from-compose"}]}],
        }
        req = Request(sink["url"], data=json.dumps(batch).encode(),
                      headers={**sink["headers"], "Content-Type": "application/json"})
        with urlopen(req, timeout=15) as response:
            if json.load(response)["status"] != "accepted":
                self.send_error(500)
                return
        self.reply({"status": "accepted"})


HTTPServer(("0.0.0.0", 8010), Handler).serve_forever()
