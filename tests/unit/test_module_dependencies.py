import ast
from pathlib import Path


def test_polling_and_ops_do_not_import_sqlite():
    root = Path(__file__).resolve().parents[2] / "src" / "datahub"
    for name in ("control/polling.py", "api/ops.py"):
        tree = ast.parse((root / name).read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                assert not (node.module or "").startswith(("sqlite3", "src.datahub.storage")), name
            if isinstance(node, ast.Import):
                assert all(
                    not alias.name.startswith(("sqlite3", "src.datahub.storage")) for alias in node.names
                ), name
