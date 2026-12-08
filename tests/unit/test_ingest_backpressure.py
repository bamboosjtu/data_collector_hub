from __future__ import annotations

from fastapi.testclient import TestClient

from src.datahub.app import create_app
from src.datahub.settings import Settings


def _payload() -> dict:
    return {
        "batch_version": "v1",
        "message_id": "m_backpressure",
        "idempotency_key": "k_backpressure",
        "downloader_job_id": "dl_backpressure",
        "collect_run_id": "run_backpressure",
        "dataset_key": "tower",
        "payload_hash": "h_backpressure",
        "tables": [{
            "table_name": "dcp_project_tower",
            "scope_values": {"singleProjectCode": "SP1"},
            "rows": [{"singleProjectCode": "SP1", "id": "T1"}],
        }],
    }


def test_full_ingest_admission_returns_429(tmp_path):
    app = create_app(Settings(
        db_path=tmp_path / "backpressure.db",
        callback_base_url="http://localhost:8000",
        callback_api_key="test-key",
        dev_mode=True,
        ingest_workers=1,
        ingest_max_pending=1,
    ))
    admission = app.state.ingestion_admission
    assert admission.acquire(blocking=False)
    try:
        response = TestClient(app).post(
            "/ingestion/v1/table-batches",
            json=_payload(),
            headers={"X-API-Key": "dev-ingestion-key"},
        )
        assert response.status_code == 429
        assert response.json()["detail"]["error"] == "ingest_backpressure"
    finally:
        admission.release()
