"""目录版本链检查（`lumendb check` 的第 8 节）。

这一节查的是**目录自己**有没有断：裁剪/搬迁写错 `previous_root`、把还在引用的
页发给别的版本，都不会让库打不开，只会让历史读越走越偏。所以每条判据都先
人工制造损坏，再要求检查器指名报出来——检查器最怕的不是漏查，是永远报干净。
"""

from __future__ import annotations

import shutil

import pytest

from lumendb.engine.database import Database
from lumendb.integrity import check_open_database


def _build(path) -> None:
    db = Database(path)
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        db.execute_one("CREATE INDEX idx_v ON t (v)")
        db.execute_one("INSERT INTO t VALUES (1, 'a')")
        db.execute_one("CREATE TABLE extra (id INT)")
        db.execute_one("DROP TABLE extra")
    finally:
        db.close()


def _codes(report) -> set[str]:
    return {finding.code for finding in report.findings}


class TestHealthy:
    def test_clean_database_has_no_catalog_findings(self, tmp_path):
        path = tmp_path / "db"
        _build(path)
        db = Database(path, read_only=True)
        try:
            report = check_open_database(db, deep=True)
        finally:
            db.close()
        assert [f for f in report.findings if f.code.startswith("catalog.")] == []
        assert "catalog.version_link" in report.checks
        assert "catalog.payload" in report.checks

    def test_deep_decodes_whole_window(self, tmp_path):
        path = tmp_path / "db"
        _build(path)
        db = Database(path, read_only=True)
        try:
            shallow = check_open_database(db)
            deep = check_open_database(db, deep=True)
        finally:
            db.close()
        # 两者都干净；deep 只是多解几版负载，不该引入新发现
        assert shallow.ok and deep.ok

    def test_library_with_free_pages_is_clean(self, tmp_path):
        path = tmp_path / "db"
        db = Database(path)
        try:
            for i in range(12):
                db.execute_one(f"CREATE TABLE big{i} (id INT PRIMARY KEY, v TEXT)")
                for j in range(40):
                    db.execute_one(f"INSERT INTO big{i} VALUES ({j}, 'x{j}')")
            for i in range(6):
                db.execute_one(f"DROP TABLE big{i}")
        finally:
            db.close()
        db = Database(path, read_only=True)
        try:
            report = check_open_database(db)
        finally:
            db.close()
        assert report.ok, [f.detail for f in report.findings]


class TestDetectsDamage:
    def test_table_root_out_of_range(self, tmp_path):
        path = tmp_path / "db"
        _build(path)
        db = Database(path, read_only=True)
        try:
            db.catalog.tables["t"].root_page = 10**6
            report = check_open_database(db)
        finally:
            db.close()
        assert "catalog.root_range" in _codes(report)
        assert any("root_page" in f.detail for f in report.findings)

    def test_index_root_out_of_range(self, tmp_path):
        path = tmp_path / "db"
        _build(path)
        db = Database(path, read_only=True)
        try:
            db.catalog.tables["t"].indexes["idx_v"].root_page = 10**6
            report = check_open_database(db)
        finally:
            db.close()
        assert "catalog.root_range" in _codes(report)

    def test_shared_page_between_two_versions(self, tmp_path):
        path = tmp_path / "db"
        _build(path)
        db = Database(path, read_only=True)
        try:
            entries = list(db.catalog._window_entries())
            assert len(entries) >= 2
            db.catalog._window = [entries[0], dict(entries[1], root=entries[0]["root"])]
            report = check_open_database(db)
        finally:
            db.close()
        assert "catalog.version_shared_page" in _codes(report)

    def test_previous_root_mismatch(self, tmp_path):
        path = tmp_path / "db"
        _build(path)
        db = Database(path, read_only=True)
        try:
            entries = list(db.catalog._window_entries())
            entries[0] = dict(entries[0], previous_root=int(entries[1]["root"]) + 1)
            db.catalog._window = entries
            report = check_open_database(db)
        finally:
            db.close()
        assert "catalog.version_link" in _codes(report)

    def test_version_order_not_decreasing(self, tmp_path):
        path = tmp_path / "db"
        _build(path)
        db = Database(path, read_only=True)
        try:
            entries = list(db.catalog._window_entries())
            entries[1] = dict(entries[1], version=int(entries[0]["version"]) + 5)
            db.catalog._window = entries
            report = check_open_database(db)
        finally:
            db.close()
        assert "catalog.version_order" in _codes(report)

    def test_payload_undecodable(self, tmp_path, monkeypatch):
        path = tmp_path / "db"
        _build(path)
        db = Database(path, read_only=True)
        try:
            monkeypatch.setattr(
                db.catalog, "_load_payload", lambda root, **kw: None
            )
            report = check_open_database(db)
        finally:
            db.close()
        assert "catalog.payload" in _codes(report)


class TestCli:
    def test_cli_check_reports_catalog_section(self, tmp_path, capsys):
        from lumendb.cli import build_parser

        path = tmp_path / "db"
        _build(path)
        args = build_parser().parse_args(["check", "--path", str(path), "--json"])
        assert args.handler(args) == 0
        out = capsys.readouterr().out
        assert "catalog.version_link" in out

    def test_cli_check_missing_dir(self, tmp_path, capsys):
        from lumendb.cli import build_parser

        args = build_parser().parse_args(
            ["check", "--path", str(tmp_path / "nope")]
        )
        assert args.handler(args) == 2
        assert "数据目录不存在" in capsys.readouterr().out
