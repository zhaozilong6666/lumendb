"""目录版本历史的页预算：按"预算能养几版"动态收窄保留窗口。

版本数上限（``catalog_history_limit``）管不住文件大小：目录越厚，单版链
越多页，1000 版能把文件撑到几万页。页预算按每版实际页数换算保留版本数，
写下一版之前就把水位定下来，所以链头里的 ``history_floor_version`` 永远
和实际保留的窗口一致。
"""

from __future__ import annotations

import os

import pytest

from lumendb.engine.database import Database


def _pages(directory) -> int:
    return os.path.getsize(os.path.join(str(directory), "lumendb.data")) // 4096


def _report(db: Database) -> dict[str, int]:
    return {name: int(value) for name, value in db.execute("SHOW STORAGE")[-1].rows}


def test_history_bytes_budget_caps_retained_versions(tmp_path):
    """5 页预算 + 120 个 DDL：窗口压到 5 版，文件不再随版本数线性长。"""
    db = Database(tmp_path, catalog_history_bytes=5 * 4096)
    try:
        for i in range(120):
            db.execute_one(f"CREATE TABLE t{i} (id INT PRIMARY KEY, v TEXT)")
        report = _report(db)
        assert report["catalog_versions"] == 5
        assert report["catalog_history_pages"] <= 5
        assert report["page_count"] <= 10, report["page_count"]
        versions = [row[0] for row in db.execute("SHOW CATALOG VERSIONS")[-1].rows]
        assert versions == [120, 119, 118, 117, 116]
        # 保留窗口内的历史 schema 仍能按版本读。
        assert db.catalog.table_at(116, "t115") is not None
        assert db.catalog.table_at(115, "t115") is None
    finally:
        db.close()

    reopened = Database(tmp_path, catalog_history_bytes=5 * 4096)
    try:
        again = _report(reopened)
        assert again["catalog_versions"] == 5
        assert again["catalog_history_pages"] <= 5
        assert len(reopened.execute("SHOW TABLES")[-1].rows) == 120
    finally:
        reopened.close()


def test_history_bytes_budget_keeps_count_limit_when_under_budget(tmp_path):
    """预算宽松时退回版本数上限，不悄悄多留版本。"""
    db = Database(
        tmp_path, catalog_history_limit=3, catalog_history_bytes=1024 * 4096
    )
    try:
        for i in range(6):
            db.execute_one(f"CREATE TABLE t{i} (id INT)")
        report = _report(db)
        assert report["catalog_versions"] == 3
        assert [row[0] for row in db.execute("SHOW CATALOG VERSIONS")[-1].rows] == [
            6,
            5,
            4,
        ]
    finally:
        db.close()


def test_history_bytes_budget_zero_keeps_old_behavior(tmp_path):
    db = Database(tmp_path, catalog_history_limit=4)
    try:
        for i in range(8):
            db.execute_one(f"CREATE TABLE t{i} (id INT)")
        assert _report(db)["catalog_versions"] == 4
    finally:
        db.close()


def test_history_bytes_rejects_negative(tmp_path):
    with pytest.raises(ValueError):
        Database(tmp_path, catalog_history_bytes=-1)
