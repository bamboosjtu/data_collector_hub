from __future__ import annotations

import json

import pytest

from src.datahub.core.plugin_loader import build_normalizer_map, load_all_plugins
from src.datahub.ingestion.models import TableBatchPayload
from src.datahub.ingestion.service import IngestionService
from src.datahub.settings import Settings


@pytest.fixture
def svc(plugin_store_factory):
    plugins = load_all_plugins(Settings.plugin_dir)
    return IngestionService(plugin_store_factory(), normalizer_map=build_normalizer_map(plugins))


def batch(mid, rows, *, table="dcp_project_tower", dataset="tower", producer="a"):
    return {
        "message_id": mid, "idempotency_key": f"k-{mid}", "payload_hash": "hash",
        "collect_run_id": "run", "downloader_job_id": producer,
        "dataset_key": dataset, "snapshot_complete": True,
        "tables": [{"table_name": table, "rows": rows, "scope_values": {"singleProjectCode": "SP"}}],
    }


def test_substation_error_is_not_an_empty_snapshot(svc):
    def submit(mid, rows):
        return svc.ingest_table_batch(batch(mid, rows, table="dcp_project_substation", dataset="substation"))

    assert submit("seed", [{"id": "S1"}])["status"] == "accepted"
    assert submit("bad", [{"success": False, "data": None}])["error_code"] == "upstream_error"
    assert svc.store.query_table("dcp_project_substation", {})[0]["id"] == "S1"
    assert submit("empty", [])["status"] == "accepted"
    assert not svc.store.query_table("dcp_project_substation", {})


@pytest.mark.parametrize("node", [{"type": 9}, {"type": True}, {"type": 2, "children": {}},
                                  {"type": 2, "success": False}, {}])
def test_malformed_progress_tree_keeps_all_three_tables(svc, node):
    def submit(mid, raw):
        msg = batch(mid, [{"raw": raw}], table="dcp_plan_progress", dataset="plan_progress")
        msg["tables"][0]["scope_values"] = {}
        return svc.ingest_table_batch(msg)

    leaf = {"type": "3", "singleProjectCode": "S", "biddingSectionCode": "B"}
    single = {"type": "2", "singleProjectCode": "S", "children": [leaf]}
    root = {"type": "1", "prjCode": "P", "children": [single]}
    assert submit("seed", root)["row_count"] == 3
    assert submit("bad", {**root, "children": [node]})["error_code"] == "upstream_error"
    for name in ("project", "single_project", "bidsection"):
        assert len(svc.store.query_table(f"dcp_plan_{name}_progress", {})) == 1


def test_omitted_rows_do_not_delete_scope(svc):
    assert svc.ingest_table_batch(batch("seed", [{"id": "T"}]))["status"] == "accepted"
    bad = batch("bad", [])
    del bad["tables"][0]["rows"]
    with pytest.raises(ValueError, match="rows"):
        TableBatchPayload.model_validate(bad)
    assert svc.ingest_table_batch(bad)["status"] == "failed"
    assert svc.store.query_table("dcp_project_tower", {})[0]["id"] == "T"


def test_failed_message_cannot_change_ownership_or_occupy_another_key(svc):
    store = svc.store
    for name in ["a", "b"]:
        store.create_ingestion_job(ingestion_job_id=name, producer_job_id=name, job_type="cmd", params={})
    bad = batch("m", [{}])
    assert svc.ingest_table_batch(bad)["status"] == "failed"
    original = store.get_message("m")
    good = batch("m", [{"id": "T"}])
    for change in ({"downloader_job_id": "b"}, {"idempotency_key": "k2"}, {"collect_run_id": "another"}):
        for message in (bad, good):
            assert svc.ingest_table_batch({**message, **change})["status"] == "conflict"
            assert store.get_message("m") == original
    assert not store.find_message_by_idempotency_key("k2")
    assert svc.ingest_table_batch(good)["status"] == "accepted"
    assert svc.ingest_table_batch(good)["status"] == "duplicate_accepted"
    assert svc.ingest_table_batch({**good, "downloader_job_id": "b"})["status"] == "conflict"
    assert [store.get_job(n)["message_received"] for n in ["a", "b"]] == [1, 0]
    assert store.get_message("m")["ingestion_job_id"] == "a"
    assert store._get_row("SELECT _ingest_job_id FROM dcp_project_tower", ())["_ingest_job_id"] == "a"


def test_overflow_never_restores_forbidden_fields(svc):
    fields = {"raw": {"x": 1}, "payload": 1, "id": "ignored"}
    for mid, extra in [("empty", {}), ("mixed", {"ok": 42})]:
        row = {"id": "T", "unknown_fields": {**fields, **extra}}
        assert svc.ingest_table_batch(batch(mid, [row]))["status"] == "accepted"
        assert json.loads(svc.store.query_table("dcp_project_tower", {})[0]["unknown_fields"]) == extra
    bad = batch("invalid", [{"id": "T", "unknown_fields": "raw"}])
    assert svc.ingest_table_batch(bad)["error_code"] == "schema_mismatch"
