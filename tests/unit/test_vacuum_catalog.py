"""``VACUUM CATALOG``：不等下一次 DDL，立刻按页预算裁剪目录版本历史。

页预算（#62）只在“写下一个版本”时生效，批量建完一批表就想省空间时不该
为了触发裁剪再改一次 schema。这条语句当场把窗口压到预算内，重写当前版本
链头的水位并回收更老的整条链；水位必须跟着重写，否则重开库重建窗口会
沿着已释放的 ``previous_root`` 往下读。
"""

from __future__ import annotations

import os

import pytest

from lumendb.engine.database import Database
from lumendb.errors import NotSupportedError


def _report(db: Database) -> dict[str, int]:
    return {name: int(value) for name, value in db.execute("SHOW STORAGE")[-1].rows}


def _versions(db: Database) -> list[int]:
    return [row[0] for row in db.execute("SHOW CATALOG VERSIONS")[-1].rows]


def test_vacuum_catalog_trims_history_and_reclaims_pages(tmp_path):
    db = Database(tmp_path)
    try:
        for i in range(40):
            db.execute_one(f"CREATE TABLE t{i} (id INT, v TEXT)")
        before = _report(db)
        assert before["catalog_history_pages"] == 40
        result = db.execute("VACUUM CATALOG TO 4")[-1]
        after = _report(db)
        assert result.rows == [(4, 37, 37, 4)]
        assert after["catalog_history_pages"] == 4
        assert after["catalog_versions"] == 4
        assert _versions(db) == [40, 39, 38, 37]
        # 只裁历史窗口：当前 schema 一张表都没少。
        assert len(db.execute("SHOW TABLES")[-1].rows) == 40
        assert len(db.execute("SHOW COLUMNS FROM t39")[-1].rows) == 2
        # 被裁掉的版本确实读不到了。
        assert db.catalog.table_at(36, "t36") is None
    finally:
        db.close()

    # 重开后水位与窗口一致：不会顺着已释放的 previous_root 读到别的链。
    reopened = Database(tmp_path)
    try:
        report = _report(reopened)
        assert report["catalog_versions"] == 4
        assert report["catalog_history_pages"] == 4
        assert len(reopened.execute("SHOW TABLES")[-1].rows) == 40
        # 关闭时的截尾把回收出来的页真的还给了文件系统。
        assert report["page_count"] <= 8
    finally:
        reopened.close()


def test_vacuum_catalog_uses_configured_budget_and_is_idempotent(tmp_path):
    db = Database(tmp_path, catalog_history_bytes=4 * 4096)
    try:
        for i in range(20):
            db.execute_one(f"CREATE TABLE t{i} (id INT)")
        # 页预算在每次 DDL 后已经生效，窗口本来就在预算内。
        assert _report(db)["catalog_versions"] == 4
        result = db.execute("VACUUM CATALOG")[-1]
        assert result.affected == 0
        assert "already within" in result.tag
        assert _report(db)["catalog_versions"] == 4
    finally:
        db.close()


def test_vacuum_catalog_shrinks_more_than_configured_budget(tmp_path):
    """``TO`` 覆盖配置的预算：配置宽松时也能手动收到更小。"""
    db = Database(tmp_path, catalog_history_bytes=64 * 4096)
    try:
        for i in range(30):
            db.execute_one(f"CREATE TABLE t{i} (id INT)")
        assert _report(db)["catalog_versions"] == 30
        result = db.execute("VACUUM CATALOG TO 3")[-1]
        # 27 条旧链 + 被重写的旧链头（水位换了，旧链头进空闲表）。
        assert result.rows == [(3, 28, 28, 3)]
        assert _versions(db) == [30, 29, 28]
    finally:
        db.close()


def test_vacuum_catalog_shrink_returns_pages_without_reopen(tmp_path):
    """带 SHRINK 时裁剪提交后就把文件缩下去，不用等关库。"""
    db = Database(tmp_path)
    try:
        for i in range(60):
            db.execute_one(f"CREATE TABLE t{i} (id INT, v TEXT)")
        before = _report(db)
        assert before["page_count"] == 61
        result = db.execute("VACUUM CATALOG TO 3 SHRINK")[-1]
        assert "shrink" in result.tag
        assert "已物理回收" in (result.notice or "")
        after = _report(db)
        # 60 条历史链被裁掉、目录链搬到低页，尾页当场还给文件系统。
        assert after["page_count"] <= 6
        assert after["catalog_versions"] == 3
        assert len(db.execute("SHOW TABLES")[-1].rows) == 60
        assert db.execute("SHOW COLUMNS FROM t59")[-1].rows
    finally:
        db.close()

    reopened = Database(tmp_path)
    try:
        report = _report(reopened)
        assert report["page_count"] <= 6
        assert report["catalog_versions"] == 3
        assert len(reopened.execute("SHOW TABLES")[-1].rows) == 60
    finally:
        reopened.close()


def test_vacuum_catalog_shrink_still_autocommit_only(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute_one("CREATE TABLE t (id INT)")
        db.execute_one("BEGIN")
        with pytest.raises(NotSupportedError, match="自动提交"):
            db.execute("VACUUM CATALOG TO 3 SHRINK")
        db.execute_one("ROLLBACK")
    finally:
        db.close()


def test_vacuum_catalog_requires_budget_and_autocommit(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute_one("CREATE TABLE t (id INT)")
        with pytest.raises(NotSupportedError, match="需要页预算"):
            db.execute("VACUUM CATALOG")
        db.execute_one("BEGIN")
        with pytest.raises(NotSupportedError, match="自动提交"):
            db.execute("VACUUM CATALOG TO 4")
        db.execute_one("ROLLBACK")
    finally:
        db.close()


def test_vacuum_catalog_keeps_at_least_one_version(tmp_path):
    db = Database(tmp_path)
    try:
        for i in range(12):
            db.execute_one(f"CREATE TABLE t{i} (id INT, v TEXT)")
        result = db.execute("VACUUM CATALOG TO 1")[-1]
        assert result.rows[0][0] == 1
        assert _versions(db) == [12]
        assert len(db.execute("SHOW TABLES")[-1].rows) == 12
    finally:
        db.close()
