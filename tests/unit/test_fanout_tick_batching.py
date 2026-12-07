from __future__ import annotations

from src.datahub.core.registry import SchemaRegistry
from src.datahub.storage.sqlite import DataHubStore


def _store(tmp_path):
    store = DataHubStore(tmp_path / "batch.db", SchemaRegistry(version=1, tables={}, datasets=set(), raw={}))
    store.init_schema()
    store.create_fanout_run_with_items(
        parent_job_id="parent",
        plugin_id="demo",
        parent_command="parent_cmd",
        child_command="child_cmd",
        param_sets=[{"i": 1}, {"i": 2}],
    )
    return store


def _item_ids(store):
    with store.connect() as conn:
        return [row["id"] for row in conn.execute("SELECT id FROM fanout_items ORDER BY item_index")]


def test_terminal_updates_are_buffered_until_flush(tmp_path):
    store = _store(tmp_path)
    first, second = _item_ids(store)

    store.begin_fanout_tick()
    store.update_fanout_item_terminal(first, status="succeeded")
    store.update_fanout_item_terminal(second, status="failed", error="boom")
    with store.connect() as conn:
        statuses = [row["status"] for row in conn.execute("SELECT status FROM fanout_items ORDER BY item_index")]
    assert statuses == ["pending", "pending"]

    assert store.flush_fanout_tick() == 2
    with store.connect() as conn:
        rows = list(conn.execute("SELECT status, error FROM fanout_items ORDER BY item_index"))
    assert [row["status"] for row in rows] == ["succeeded", "failed"]
    assert rows[1]["error"] == "boom"


def test_update_outside_tick_commits_immediately(tmp_path):
    store = _store(tmp_path)
    first = _item_ids(store)[0]
    store.update_fanout_item_terminal(first, status="succeeded")
    with store.connect() as conn:
        assert conn.execute("SELECT status FROM fanout_items WHERE id = ?", (first,)).fetchone()[0] == "succeeded"
