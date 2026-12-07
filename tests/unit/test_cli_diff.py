"""``lumendb diff``：不写 SQL 也能看 schema 差异 / 导出迁移脚本。"""

from __future__ import annotations

import json

from lumendb.cli import build_parser
from lumendb.engine.database import Database


def _build(path, statements) -> None:
    db = Database(path)
    try:
        for statement in statements:
            db.execute_one(statement)
    finally:
        db.close()


def _run(argv) -> int:
    args = build_parser().parse_args(argv)
    return args.handler(args)


SCHEMA = [
    "CREATE TABLE t (id INT PRIMARY KEY, v INT)",
    "ALTER TABLE t ADD COLUMN name TEXT",
    "CREATE INDEX idx_v ON t (v)",
]


class TestDiffCommand:
    def test_default_compares_previous_version_with_current(self, tmp_path, capsys):
        path = tmp_path / "db"
        _build(path, SCHEMA)
        assert _run(["diff", "--path", str(path)]) == 0
        out = capsys.readouterr().out
        assert "schema 差异" in out
        assert "idx_v" in out

    def test_explicit_versions_and_head(self, tmp_path, capsys):
        path = tmp_path / "db"
        _build(path, SCHEMA)
        assert _run(["diff", "--path", str(path), "--from", "1", "--to", "HEAD"]) == 0
        out = capsys.readouterr().out
        assert "t.name" in out and "idx_v" in out

    def test_migration_prints_runnable_script(self, tmp_path, capsys):
        path = tmp_path / "db"
        _build(path, SCHEMA)
        assert _run(["diff", "--path", str(path), "--from", "1", "--migration"]) == 0
        out = capsys.readouterr().out
        assert out.startswith("-- LumenDB schema 迁移")
        statements = [
            line for line in out.splitlines() if line and not line.startswith("--")
        ]
        assert statements, "脚本里应当有可执行语句"
        assert all(line.endswith(";") for line in statements)

    def test_json_output_is_machine_readable(self, tmp_path, capsys):
        path = tmp_path / "db"
        _build(path, SCHEMA)
        assert _run(["diff", "--path", str(path), "--from", "1", "--json"]) == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["base"] == 1
        assert payload["columns"] == ["object_kind", "object_name", "change", "detail"]
        assert any(row[1] == "t.name" for row in payload["rows"])

    def test_fail_on_diff_exit_codes(self, tmp_path, capsys):
        path = tmp_path / "db"
        _build(path, SCHEMA)
        assert _run(["diff", "--path", str(path), "--from", "1", "--fail-on-diff"]) == 1
        capsys.readouterr()
        assert (
            _run(["diff", "--path", str(path), "--from", "HEAD", "--to", "HEAD", "--fail-on-diff"])
            == 0
        )

    def test_missing_directory_is_reported(self, tmp_path, capsys):
        assert _run(["diff", "--path", str(tmp_path / "nope")]) == 2
        assert "不存在" in capsys.readouterr().out

    def test_version_outside_window_returns_two(self, tmp_path, capsys):
        path = tmp_path / "db"
        _build(path, SCHEMA)
        assert _run(["diff", "--path", str(path), "--from", "9999"]) == 2
        err = capsys.readouterr().err
        assert "窗口" in err or "不在" in err

    def test_bad_version_argument_returns_two(self, tmp_path, capsys):
        path = tmp_path / "db"
        _build(path, SCHEMA)
        assert _run(["diff", "--path", str(path), "--from", "abc"]) == 2
        assert "整数或 HEAD" in capsys.readouterr().out
