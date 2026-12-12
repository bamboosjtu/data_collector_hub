from __future__ import annotations

from contextlib import closing
from unittest.mock import Mock

import pytest

from src.datahub.control.job_state import SUBMISSION_UNCONFIRMED
from src.datahub.control.polling import poll_downloader_jobs
from src.datahub.core.fanout_scheduler import fanout_scheduler_tick
from src.datahub.core.plugin_loader import load_all_plugins
from src.datahub.core.services.job_service import JobService, JobServiceError
from src.datahub.ingestion.service import IngestionService
from src.datahub.settings import Settings

COMMAND = "refresh_annual_plans_current"
PARENT = "refresh_towers_for_current_plan_projects"


@pytest.fixture
def hub(plugin_store_factory):
    store = plugin_store_factory()
    connector = Mock()
    connector.sync.return_value = {"status": "accepted"}
    connector.get_job_status.return_value = None
    service = JobService(store=store, plugins=load_all_plugins(Settings.plugin_dir), trigger_clients={"dcp": connector})
    return store, service, connector


def tick(hub):
    store, service, connector = hub
    fanout_scheduler_tick(store, {"dcp": connector}, service._plugins,
                          callback_base_url="", callback_headers=None, scheduler_id="sched", job_service=service)


def fanout(hub, count=1):
    store, _, _ = hub
    store.create_ingestion_job(ingestion_job_id="parent", producer_job_id="p", plugin_id="dcp",
                               job_type=PARENT, params={})
    store.mark_job("parent", status="running")
    store.create_fanout_run_with_items(
        parent_job_id="parent", plugin_id="dcp", parent_command=PARENT, child_command="refresh_towers_for_project",
        param_sets=[{"projectCode": str(i)} for i in range(count)], max_concurrency=2,
        consecutive_failure_threshold=1,
    )
    tick(hub)
    return store.list_child_jobs("parent")


def deliver(store, producer, mid):
    return IngestionService(store).ingest_table_batch({
        "message_id": mid, "idempotency_key": mid, "payload_hash": mid,
        "downloader_job_id": producer, "collect_run_id": "demo", "dataset_key": "tower",
        "tables": [{"table_name": "dcp_project_tower", "scope_values": {"singleProjectCode": "P"},
                    "rows": [{"id": mid}]}],
    })


def test_transient_backoff_rejects_superseded_callback(hub):
    store, _, client = hub
    old, = fanout(hub)
    child = old["ingestion_job_id"]
    store.mark_job(child, status="failed", error="timeout")
    tick(hub)
    assert deliver(store, old["downloader_job_id"], "during")["error_code"] == "stale_attempt"
    with closing(store.connect()) as conn, conn:
        conn.execute("UPDATE fanout_items SET next_attempt_at=NULL")
    tick(hub)
    assert client.sync.call_count == 2
    new, = store.list_child_jobs("parent")
    assert new["ingestion_job_id"] == child
    assert len(store.list_job_attempts(child)) == 2
    assert deliver(store, new["downloader_job_id"], "new")["status"] == "accepted"
    store.mark_job(child, status="succeeded")
    tick(hub)
    assert store.get_job("parent")["status"] == "succeeded"
    assert deliver(store, old["downloader_job_id"], "old")["status"] == "conflict"
    assert [row["id"] for row in store.query_table("dcp_project_tower", {})] == ["new"]
    assert store.get_job(child)["message_received"] == 1


def test_legacy_upgrade_preserves_old_producer_id(hub):
    store, service, _ = hub
    old = service.submit_command(COMMAND)
    store.mark_job(old.ingestion_job_id, status="failed")
    with closing(store.connect()) as conn, conn:
        conn.execute("DROP TABLE job_attempts")
    store.init_schema()
    service.retry_job(old.ingestion_job_id)
    assert len(store.list_job_attempts(old.ingestion_job_id)) == 2
    assert deliver(store, old.downloader_job_id, "late")["status"] == "conflict"


@pytest.mark.parametrize("outcome", ["succeeded", "exception"])
@pytest.mark.parametrize("retry", [True, False])
def test_late_dispatch_result_cannot_finish_new_attempt(hub, retry, outcome):
    store, service, client = hub
    if retry:
        first = service.submit_command(COMMAND)
        store.mark_job(first.ingestion_job_id, status="failed")

    def race(**kwargs):
        job = store.list_jobs_page()["items"][0]["ingestion_job_id"]
        store.mark_job(job, status="failed")
        assert store.reopen_job_for_retry(job, new_downloader_job_id="new", params_json="{}")
        if outcome == "exception":
            raise RuntimeError("old failure")
        return {"status": "succeeded"}

    client.sync.side_effect = race
    result = service.retry_job(first.ingestion_job_id) if retry else service.submit_command(COMMAND)
    assert (result.status, result.downloader_job_id) == ("triggering", "new")
    assert store.get_job(result.ingestion_job_id)["producer_status_json"] is None
    assert store.list_job_attempts(result.ingestion_job_id)[-1]["status"] == "triggering"


def test_callback_before_ack_preserves_running(hub):
    store, service, client = hub

    def callback(**kwargs):
        deliver(store, kwargs["producer_job_id"], "early")
        return {"status": "accepted"}

    client.sync.side_effect = callback
    assert service.submit_command(COMMAND).status == "running"


@pytest.mark.parametrize("state", ["succeeded", "partial"])
@pytest.mark.parametrize("seal", [0, 1, None])
def test_sync_obeys_seal(hub, state, seal):
    store, service, client = hub
    response = {"status": state}
    if seal is not None:
        response["sealed_message_count"] = seal
    client.sync.return_value = response
    result = service.submit_command(COMMAND)
    assert result.status == ("delivering" if seal else state)
    if seal:
        assert deliver(store, result.downloader_job_id, "batch")["status"] == "accepted"
        assert store.get_job(result.ingestion_job_id)["status"] == state
        client.get_job_status.return_value = response
        poll_downloader_jobs(store, {"dcp": client})
    assert store.list_job_attempts(result.ingestion_job_id)[0]["status"] == state


def test_retry_timeout_is_reconciled_before_closing(hub):
    store, service, client = hub
    child, = fanout(hub)
    store.mark_job(child["ingestion_job_id"], status="failed", error="fatal")
    client.sync.side_effect = TimeoutError("lost")
    tick(hub)
    assert store.get_job(child["ingestion_job_id"])["status"] == "triggering"
    assert store.get_fanout_stats("parent")["submitted"] == 1
    with closing(store.connect()) as conn, conn:
        conn.execute("UPDATE ingestion_jobs SET updated_at='2000-01-01 00:00:00'")
    poll_downloader_jobs(store, {"dcp": client})
    tick(hub)
    assert store.get_job(child["ingestion_job_id"])["error"] == SUBMISSION_UNCONFIRMED
    assert store.get_job("parent")["status"] == "failed"
    assert client.sync.call_count == 2
    with pytest.raises(JobServiceError, match="retry-failed-children"):
        service.retry_job("parent")
    assert len(store.list_job_attempts("parent")) == 1


def test_seal_observed_while_delivering_survives_later_unsealed_status(hub):
    store, service, client = hub
    client.sync.return_value = {"status": "delivering"}
    job = service.submit_command(COMMAND)
    client.get_job_status.side_effect = [{"status": "succeeded", "sealed_message_count": 1}, {"status": "succeeded"}]
    for _ in range(2):
        poll_downloader_jobs(store, {"dcp": client})
        assert store.get_job(job.ingestion_job_id)["status"] == "delivering"
    assert deliver(store, job.downloader_job_id, "last")["status"] == "accepted"
    assert store.get_job(job.ingestion_job_id)["status"] == "succeeded"


def test_circuit_drains_late_transient_and_stale_claim(hub):
    store, _, client = hub
    first, second = fanout(hub, count=3)
    for _ in range(2):
        store.mark_job(first["ingestion_job_id"], status="failed", error="fatal")
        tick(hub)
    assert store.get_fanout_run("parent")["circuit_opened"]
    with closing(store.connect()) as conn, conn:
        conn.execute("UPDATE fanout_items SET status='submitting', claimed_at='2000-01-01' WHERE item_index=2")
    store.mark_job(second["ingestion_job_id"], status="failed", error="timeout")
    tick(hub)
    assert store.get_job("parent")["status"] == "failed"
    assert store.get_fanout_stats("parent")["skipped"] == 1
    assert client.sync.call_count == 3


def test_close_atomic_and_legacy_recovery(hub, monkeypatch):
    store, _, _ = hub
    child, = fanout(hub)
    store.mark_job(child["ingestion_job_id"], status="succeeded")
    with monkeypatch.context() as patch:
        patch.setattr(store, "_update_current_attempt", Mock(side_effect=RuntimeError("interrupted")))
        tick(hub)
    assert store.get_fanout_run("parent")["status"] == store.get_job("parent")["status"] == "running"
    tick(hub)
    assert store.get_fanout_run("parent")["status"] == store.get_job("parent")["status"] == "succeeded"
    with closing(store.connect()) as conn, conn:
        conn.execute("UPDATE ingestion_jobs SET status='running' WHERE ingestion_job_id='parent'")
        conn.execute("UPDATE job_attempts SET phase='collecting', status='running' WHERE ingestion_job_id='parent'")
    store.init_schema()
    assert store.get_job("parent")["status"] == "succeeded"
    assert store.list_job_attempts("parent")[0]["phase"] == "succeeded"


def test_poll_rotation_only_expires_checked_attempts(hub):
    store, service, client = hub
    old, new = [service.submit_command(COMMAND) for _ in range(2)]
    with closing(store.connect()) as conn, conn:
        conn.execute("UPDATE ingestion_jobs SET updated_at='2000-01-01 00:00:00'")
    client.get_job_status.side_effect = [{"status": "running"}, {"status": "succeeded"}]
    assert poll_downloader_jobs(store, {"dcp": client}, max_polls=1)["stale"] == 0
    assert store.get_job(old.ingestion_job_id)["status"] == "accepted"
    poll_downloader_jobs(store, {"dcp": client}, max_polls=1)
    assert store.get_job(old.ingestion_job_id)["status"] == "succeeded"
    assert store.get_job(new.ingestion_job_id)["status"] == "running"


def test_direct_child_expires_and_parent_closes(hub):
    store, service, client = hub
    parent = service.submit_command(COMMAND)
    child = service.submit_command(COMMAND, parent_job_id=parent.ingestion_job_id)
    with closing(store.connect()) as conn, conn:
        conn.execute("UPDATE ingestion_jobs SET updated_at='2000-01-01 00:00:00'")
    assert poll_downloader_jobs(store, {"dcp": client})["stale"] == 1
    assert store.get_job(child.ingestion_job_id)["status"] == store.get_job(parent.ingestion_job_id)["status"] == "failed"
