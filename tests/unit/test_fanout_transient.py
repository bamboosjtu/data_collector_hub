from __future__ import annotations

from types import SimpleNamespace

from src.datahub.core.fanout_scheduler import _transient_keywords_for_run


def test_only_owning_plugin_keywords_are_used():
    plugins = [
        SimpleNamespace(name="a", transient_error_keywords=("a_error",)),
        SimpleNamespace(name="b", transient_error_keywords=("b_error",)),
    ]
    assert _transient_keywords_for_run(plugins, {"plugin_id": "a"}) == ("a_error",)
    assert _transient_keywords_for_run(plugins, {"plugin_id": "b"}) == ("b_error",)


def test_unknown_plugin_has_no_extra_keywords():
    plugins = [SimpleNamespace(name="a", transient_error_keywords=("a_error",))]
    assert _transient_keywords_for_run(plugins, {"plugin_id": "missing"}) == ()
