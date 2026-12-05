"""关库前按页预算兜底裁剪目录历史。

页预算只在“写下一版”时生效，于是有一个很现实的洞：批量建完表的库如果
再也不做结构写，历史目录会一直停在超预算状态，直到有人手动
``VACUUM CATALOG``。关库是最自然的兜底点——那时没有活跃事务、没有读者，
裁历史 + 冲脏页 + 搬目录 + 截尾可以一趟做完。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.errors import TableNotFoundError


def _build(path, tables: int = 60):
    db = Database(path, catalog_history_limit=1000)
    try:
        for i in range(tables):
            db.execute_one(f"CREATE TABLE t{i} (id INT PRIMARY KEY, v INT)")
    finally:
        db.close()


def _report(path) -> dict[str, int]:
    db = Database(path)
    try:
        return {
            name: int(value)
            for name, value in db.execute("SHOW STORAGE")[-1].rows
        }
    finally:
        db.close()


class TestCloseTimeCatalogTrim:
    def test_budgeted_close_trims_history_and_keeps_tables(self, tmp_path):
        path = tmp_path / "db"
        _build(path, tables=120)
        before = _report(path)
        assert before["catalog_history_pages"] == 120

        # 只打开、不做任何写，然后带预算关库：裁剪发生在 close 里。
        Database(path, catalog_history_bytes=64 * 1024, catalog_history_limit=1000).close()

        after = _report(path)
        assert after["catalog_history_pages"] <= 16
        assert after["catalog_versions"] == after["catalog_history_pages"]
        assert after["catalog_history_floor_version"] > 1
        assert after["page_count"] < before["page_count"]

        db = Database(path)
        try:
            assert len(db.execute("SHOW TABLES")[-1].rows) == 120
            # 水位以下的版本明确报“已被裁剪”，不是静默丢表
            with pytest.raises(TableNotFoundError):
                db.execute("SHOW COLUMNS FROM t0 AT CATALOG VERSION 1")
        finally:
            db.close()

    def test_close_without_budget_keeps_history(self, tmp_path):
        path = tmp_path / "db"
        _build(path, tables=40)
        Database(path).close()
        assert _report(path)["catalog_history_pages"] == 40

    def test_budget_that_already_fits_is_noop(self, tmp_path):
        path = tmp_path / "db"
        _build(path, tables=10)
        Database(path, catalog_history_bytes=1024 * 1024).close()
        assert _report(path)["catalog_history_pages"] == 10

    def test_checkpoint_enforces_budget_with_notice(self, tmp_path):
        path = tmp_path / "db"
        _build(path, tables=80)
        db = Database(path, catalog_history_bytes=64 * 1024, catalog_history_limit=1000)
        try:
            result = db.execute("CHECKPOINT")[-1]
            assert "目录历史按页预算裁剪" in (result.notice or "")
            db_rows = dict(db.execute("SHOW STORAGE")[-1].rows)
            assert db_rows["catalog_history_pages"] <= 16
            assert len(db.execute("SHOW TABLES")[-1].rows) == 80
        finally:
            db.close()

    def test_checkpoint_without_budget_leaves_history(self, tmp_path):
        path = tmp_path / "db"
        _build(path, tables=20)
        db = Database(path)
        try:
            result = db.execute("CHECKPOINT")[-1]
            assert not (result.notice or "").startswith("目录历史")
            assert dict(db.execute("SHOW STORAGE")[-1].rows)["catalog_history_pages"] == 20
        finally:
            db.close()

    def test_read_only_close_does_not_trim(self, tmp_path):
        path = tmp_path / "db"
        _build(path, tables=40)
        db = Database(path, read_only=True, catalog_history_bytes=64 * 1024)
        db.close()
        assert _report(path)["catalog_history_pages"] == 40
