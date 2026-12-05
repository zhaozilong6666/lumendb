"""``lumendb check``：只读自检目录链、空闲表与根页。

命令的价值全在“坏的时候说清楚哪一项、哪一版、哪个页号”，所以除了正向
用例，这里把四类能人工注入的损伤各测一遍：测试直接改内存结构再跑检查，
不写任何坏文件。
"""

from __future__ import annotations

import json

from lumendb.cli import build_parser
from lumendb.engine.database import Database
from lumendb.engine.health import check_database


def _run(argv) -> int:
    args = build_parser().parse_args(argv)
    return args.handler(args)


def _build(path, *, versions: int = 4) -> None:
    db = Database(path)
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        db.execute_one("CREATE INDEX idx_v ON t (v)")
        db.execute_one("INSERT INTO t VALUES (1, 'a')")
        for i in range(max(0, versions - 2)):
            db.execute_one(f"CREATE TABLE extra{i} (id INT)")
            db.execute_one(f"DROP TABLE extra{i}")
    finally:
        db.close()


class TestCheckCommand:
    def test_healthy_database_passes(self, tmp_path, capsys):
        path = tmp_path / "db"
        _build(path)
        assert _run(["check", "--path", str(path)]) == 0
        out = capsys.readouterr().out
        assert "结论：通过" in out
        assert "catalog-chain" in out and "free-list" in out

    def test_missing_directory_returns_2(self, tmp_path, capsys):
        assert _run(["check", "--path", str(tmp_path / "nope")]) == 2
        assert "数据目录不存在" in capsys.readouterr().out

    def test_json_report_shape(self, tmp_path, capsys):
        path = tmp_path / "db"
        _build(path)
        assert _run(["check", "--path", str(path), "--json"]) == 0
        report = json.loads(capsys.readouterr().out)
        assert report["ok"] is True
        assert {c["name"] for c in report["checks"]} == {
            "file",
            "catalog-chain",
            "catalog-payload",
            "table-roots",
            "free-list",
        }
        assert report["counts"]["tables"] == 1
        assert report["counts"]["versions"] >= 2

    def test_deep_decodes_whole_window(self, tmp_path, capsys):
        path = tmp_path / "db"
        _build(path)
        assert _run(["check", "--path", str(path), "--deep", "--json"]) == 0
        report = json.loads(capsys.readouterr().out)
        payload = next(c for c in report["checks"] if c["name"] == "catalog-payload")
        assert "整窗" in payload["detail"]


class TestCheckDetectsDamage:
    def test_table_root_out_of_range(self, tmp_path):
        path = tmp_path / "db"
        _build(path)
        db = Database(path, read_only=True)
        try:
            db.catalog.tables["t"].root_page = 10**6
            report = check_database(db)
        finally:
            db.close()
        assert report["ok"] is False
        codes = {f["code"] for f in report["failures"]}
        assert "table.page" in codes
        assert any("root_page" in f["detail"] for f in report["failures"])

    def test_free_page_that_is_a_live_root(self, tmp_path, monkeypatch):
        path = tmp_path / "db"
        _build(path)
        db = Database(path, read_only=True)
        try:
            live = int(db.catalog.tables["t"].root_page)
            monkeypatch.setattr(db.disk, "free_page_ids", lambda: [live, live])
            report = check_database(db)
        finally:
            db.close()
        codes = {f["code"] for f in report["failures"]}
        assert "free.live" in codes
        assert "free.duplicate" in codes

    def test_catalog_page_shared_by_two_versions(self, tmp_path):
        path = tmp_path / "db"
        _build(path)
        db = Database(path, read_only=True)
        try:
            entries = list(db.catalog._window_entries())
            assert len(entries) >= 2
            db.catalog._window = [entries[0], dict(entries[1], root=entries[0]["root"])]
            report = check_database(db)
        finally:
            db.close()
        codes = {f["code"] for f in report["failures"]}
        assert "catalog.version.shared_page" in codes

    def test_previous_root_mismatch(self, tmp_path):
        path = tmp_path / "db"
        _build(path)
        db = Database(path, read_only=True)
        try:
            entries = list(db.catalog._window_entries())
            entries[0] = dict(entries[0], previous_root=int(entries[1]["root"]) + 1)
            db.catalog._window = entries
            report = check_database(db)
        finally:
            db.close()
        codes = {f["code"] for f in report["failures"]}
        assert "catalog.version.link" in codes

    def test_cli_returns_1_and_lists_failures(self, tmp_path, monkeypatch, capsys):
        path = tmp_path / "db"
        _build(path)

        db = Database(path, read_only=True)
        try:
            report = check_database(db)
        finally:
            db.close()
        assert report["ok"] is True

        # CLI 自己开库，所以这里用坏文件之外的办法：把检查函数换成带一条失败
        import lumendb.engine.health as health_module

        original = health_module.check_database

        def broken(db, *, deep=False):
            result = original(db, deep=deep)
            result["ok"] = False
            result["failures"] = [{"check": "file", "code": "x.y", "detail": "手工注入"}]
            return result

        monkeypatch.setattr(health_module, "check_database", broken)
        assert _run(["check", "--path", str(path)]) == 1
        out = capsys.readouterr().out
        assert "结论：1 项失败" in out and "手工注入" in out
