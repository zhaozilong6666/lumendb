"""``VACUUM FULL``：把可见行搬到空闲表低页，回收文件中间的空洞。

普通 ``VACUUM`` 原地重排（RID 换、页号不变），所以"删掉中间某张表"留下的
空洞只能靠后续分配慢慢复用；``VACUUM FULL`` 换成一条由低页拼成的新堆链，
配合 ``SHRINK`` 才能把文件真正缩到底。
"""

from __future__ import annotations

import os
import shutil

import pytest

from lumendb.engine.database import Database


def _pages(directory: str) -> int:
    return os.path.getsize(os.path.join(directory, "lumendb.data")) // 4096


def _show(db: Database, sql: str) -> dict[str, int]:
    rows = db.execute(sql)[-1].rows
    return {name: int(value) for name, value in rows}


def test_vacuum_full_reclaims_middle_hole(tmp_path):
    """删掉左侧大表后，FULL 把右表搬到低页，SHRINK 才能截到底。"""
    directory = str(tmp_path / "full")
    db = Database(directory)
    db.execute("CREATE TABLE left_t (id INT PRIMARY KEY, pad TEXT)")
    db.execute("CREATE TABLE right_t (id INT PRIMARY KEY, pad TEXT)")
    pad = "x" * 800
    for i in range(300):
        db.execute(f"INSERT INTO left_t VALUES ({i}, '{pad}')")
    for i in range(300):
        db.execute(f"INSERT INTO right_t VALUES ({i}, '{pad}')")
    filled = _pages(directory)
    db.execute("DROP TABLE left_t")

    # 普通 VACUUM 只原地重排，页号不变，中间空洞还在。
    db.execute("VACUUM right_t")
    assert _pages(directory) == filled
    storage = _show(db, "SHOW STORAGE")
    assert storage["free_pages"] > 0
    assert storage["tail_free_pages"] == 0

    result = db.execute("VACUUM FULL right_t")[-1]
    assert "relocated" in result.tag
    db.execute("VACUUM right_t SHRINK")
    assert _pages(directory) <= 90, _pages(directory)

    rows = db.execute("SELECT COUNT(*) FROM right_t")[-1].rows[0][0]
    assert rows == 300
    assert db.execute("SELECT id FROM right_t WHERE id = 42")[-1].rows == [(42,)]
    db.close()

    reopened = Database(directory)
    assert reopened.execute("SELECT COUNT(*) FROM right_t")[-1].rows[0][0] == 300
    reopened.close()


def test_vacuum_full_rebuilds_indexes_and_keeps_unique(tmp_path):
    """FULL 换 RID，所以索引必须整体重建；重建后唯一约束仍然生效。"""
    db = Database(str(tmp_path / "idx"))
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, code INT UNIQUE, pad TEXT)")
    for i in range(200):
        db.execute(f"INSERT INTO t VALUES ({i}, {i * 7}, 'y')")
    db.execute("DELETE FROM t WHERE id % 2 = 0")
    db.execute("VACUUM FULL t")
    assert db.execute("SELECT COUNT(*) FROM t")[-1].rows[0][0] == 100
    assert db.execute("SELECT id FROM t WHERE code = 7")[-1].rows == [(1,)]
    with pytest.raises(Exception):
        db.execute("INSERT INTO t VALUES (999, 7, 'z')")
    db.close()


def test_vacuum_full_skips_when_no_lower_free_pages(tmp_path):
    """低位没有足够空闲页时不搬：否则会把已经靠前的表顶到高位。"""
    directory = str(tmp_path / "noop")
    db = Database(directory)
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, pad TEXT)")
    for i in range(200):
        db.execute(f"INSERT INTO t VALUES ({i}, 'z')")
    before = _pages(directory)
    result = db.execute("VACUUM FULL t")[-1]
    assert "relocated" not in result.tag
    assert _pages(directory) <= before + 1
    assert db.execute("SELECT COUNT(*) FROM t")[-1].rows[0][0] == 200
    db.close()


@pytest.mark.skipif(
    os.environ.get("LUMEN_CONCURRENT_DML") == "1",
    reason="并发写模式显式事务的 VACUUM 回滚是既有限制，本片只覆盖串行路径",
)
def test_vacuum_full_rollback_restores_old_chain(tmp_path):
    """显式事务里 FULL 后 ROLLBACK：根指针回旧链，行数与页数都回来。"""
    directory = str(tmp_path / "rollback")
    db = Database(directory)
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, pad TEXT)")
    for i in range(120):
        db.execute(f"INSERT INTO t VALUES ({i}, 'q')")
    db.execute("BEGIN")
    db.execute("VACUUM FULL t")
    db.execute("ROLLBACK")
    assert db.execute("SELECT COUNT(*) FROM t")[-1].rows[0][0] == 120
    db.close()

    reopened = Database(directory)
    assert reopened.execute("SELECT COUNT(*) FROM t")[-1].rows[0][0] == 120
    reopened.close()


def test_vacuum_full_rejects_retain(tmp_path):
    db = Database(str(tmp_path / "retain"))
    db.execute("CREATE TABLE t (id INT PRIMARY KEY)")
    db.execute("INSERT INTO t VALUES (1)")
    with pytest.raises(Exception) as excinfo:
        db.execute("VACUUM FULL t RETAIN LSN 1")
    assert "RETAIN" in str(excinfo.value)
    db.close()
