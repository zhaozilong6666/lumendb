"""``lumendb storage``：不写 SQL 也能看空间账，并把数字翻成下一步命令。

另外守住一条容易漂的规则：只读副本能不能执行某条 ``SHOW``，由 AST 自动
收集的纯读名单决定。``ShowStorage`` 曾经只被 ``Database`` 认，
``Executor`` 的白名单没跟上，于是只读副本上 ``SHOW STORAGE`` 被拒，
提示里却写着“SHOW 可以执行”。
"""

from __future__ import annotations

import json

import pytest

from lumendb.cli import _storage_advice, build_parser, main
from lumendb.engine import executor as executor_module
from lumendb.engine.database import Database, _READ_ONLY_STATEMENTS
from lumendb.errors import NotSupportedError
from lumendb.sql import ast as ast_module


def _build(path, tables: int = 20) -> None:
    db = Database(path)
    try:
        for i in range(tables):
            db.execute_one(f"CREATE TABLE t{i} (id INT PRIMARY KEY, v INT)")
    finally:
        db.close()


def _run(argv) -> int:
    args = build_parser().parse_args(argv)
    return args.handler(args)


class TestStorageCommand:
    def test_prints_file_and_catalog_sections(self, tmp_path, capsys):
        path = tmp_path / "db"
        _build(path)
        assert _run(["storage", "--path", str(path)]) == 0
        out = capsys.readouterr().out
        assert "[文件]" in out and "[目录]" in out and "[建议]" in out
        assert "page_count" in out
        assert "catalog_history_pages" in out

    def test_json_output_is_machine_readable(self, tmp_path, capsys):
        path = tmp_path / "db"
        _build(path)
        assert _run(["storage", "--path", str(path), "--json"]) == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["tables"] == 20
        assert payload["storage"]["catalog_versions"] == 20
        assert isinstance(payload["advice"], list) and payload["advice"]

    def test_missing_directory_is_reported(self, tmp_path, capsys):
        assert _run(["storage", "--path", str(tmp_path / "nope")]) == 2
        assert "不存在" in capsys.readouterr().out

    def test_advice_points_at_vacuum_catalog_when_history_is_fat(self):
        report = {
            "page_count": 40,
            "highest_live_page": 39,
            "tail_free_pages": 0,
            "catalog_versions": 30,
            "catalog_history_pages": 30,
            "catalog_history_budget_pages": 0,
        }
        advice = _storage_advice(report, 30)
        assert any("VACUUM CATALOG TO" in line and "SHRINK" in line for line in advice)

    def test_advice_mentions_tail_pages_and_holes(self):
        report = {
            "page_count": 100,
            "highest_live_page": 20,
            "tail_free_pages": 7,
            "catalog_versions": 2,
            "catalog_history_pages": 2,
            "catalog_history_budget_pages": 0,
        }
        advice = _storage_advice(report, 2)
        assert any("文件尾有 7 页" in line for line in advice)
        assert any("VACUUM FULL" in line for line in advice)


class TestReadOnlyShowSurface:
    def test_read_only_replica_allows_every_show(self, tmp_path):
        path = tmp_path / "db"
        _build(path, tables=3)
        db = Database(path, read_only=True)
        try:
            for sql in (
                "SHOW STORAGE",
                "SHOW TABLES",
                "SHOW CATALOG VERSIONS",
                "SHOW HISTORY WINDOW",
                "SHOW COMMIT LOG",
            ):
                assert db.execute(sql)[-1] is not None
            with pytest.raises(NotSupportedError):
                db.execute("CREATE TABLE bad (id INT)")
        finally:
            db.close()

    def test_pure_read_set_covers_every_show_class(self):
        shows = {
            obj.__name__
            for obj in vars(ast_module).values()
            if isinstance(obj, type)
            and issubclass(obj, ast_module.Statement)
            and obj.__name__.startswith("Show")
        }
        assert shows <= set(ast_module.PURE_READ_STATEMENTS)
        assert shows <= set(executor_module._NON_WRITING_STATEMENTS)
        assert shows <= _READ_ONLY_STATEMENTS

    def test_read_only_set_is_pure_read_plus_transaction_control(self):
        assert set(ast_module.PURE_READ_STATEMENTS) <= _READ_ONLY_STATEMENTS
        assert "SetConstraints" in _READ_ONLY_STATEMENTS
        # 真正写页的语句不能被误收进来
        for name in ("Insert", "Update", "Delete", "CreateTable", "Vacuum"):
            assert name not in _READ_ONLY_STATEMENTS


def test_pure_read_statements_is_frozen():
    assert isinstance(ast_module.PURE_READ_STATEMENTS, frozenset)
    assert "Query" in ast_module.PURE_READ_STATEMENTS
