"""运行期截尾：VACUUM ... SHRINK 不关库也能把文件尾还回去。"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.errors import NotSupportedError
from lumendb.storage.pager import PAGE_SIZE


def _pages(db: Database) -> int:
    return (db.path / "lumendb.data").stat().st_size // PAGE_SIZE


def _storage(db: Database) -> dict[str, int]:
    return {name: int(value) for name, value in db.execute_one("SHOW STORAGE").rows}


def _count(db: Database, table: str) -> int:
    return db.execute_one(f"SELECT count(*) FROM {table}").rows[0][0]


def test_vacuum_shrink_returns_tail_pages_without_closing(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute_one("CREATE TABLE t (id INT, v TEXT)")
        for i in range(200):
            db.execute_one(f"INSERT INTO t VALUES ({i}, 'payload-{i}')")
        before = _storage(db)["page_count"]
        assert before > 3

        db.execute_one("DELETE FROM t")
        result = db.execute_one("VACUUM SHRINK")
        after = _storage(db)
        assert after["page_count"] < before
        assert after["page_count"] == after["highest_live_page"] + 1
        assert "已物理回收" in (result.notice or "")
        # 文件真的短了，不是只改了元数据。
        assert _pages(db) == after["page_count"]
        assert _count(db, "t") == 0
    finally:
        db.close()


def test_vacuum_shrink_keeps_other_table_and_index(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute_one("CREATE TABLE keep (id INT PRIMARY KEY, v TEXT)")
        db.execute_one("CREATE TABLE gone (id INT, v TEXT)")
        for i in range(150):
            db.execute_one(f"INSERT INTO keep VALUES ({i}, 'k-{i}')")
        for i in range(150):
            db.execute_one(f"INSERT INTO gone VALUES ({i}, 'g-{i}')")
        db.execute_one("DELETE FROM gone")
        before = _storage(db)["page_count"]
        db.execute_one("VACUUM SHRINK")
        after = _storage(db)
        assert after["page_count"] < before
        assert _count(db, "keep") == 150
        assert _count(db, "gone") == 0
        assert db.execute_one("SELECT v FROM keep WHERE id = 42").rows == [("k-42",)]
    finally:
        db.close()


def test_vacuum_shrink_survives_reopen_and_further_writes(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute_one("CREATE TABLE t (id INT, v TEXT)")
        for i in range(200):
            db.execute_one(f"INSERT INTO t VALUES ({i}, 'payload-{i}')")
        db.execute_one("DELETE FROM t")
        db.execute_one("VACUUM SHRINK")
        shrunk = _storage(db)["page_count"]
        for i in range(50):
            db.execute_one(f"INSERT INTO t VALUES ({i}, 'again-{i}')")
        assert _count(db, "t") == 50
    finally:
        db.close()

    db = Database(tmp_path)
    try:
        assert _count(db, "t") == 50
        assert db.execute_one("SELECT v FROM t WHERE id = 7").rows == [("again-7",)]
        assert _storage(db)["page_count"] >= shrunk
    finally:
        db.close()


def test_vacuum_shrink_rejected_inside_explicit_transaction(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute_one("CREATE TABLE t (id INT)")
        db.execute_one("BEGIN")
        with pytest.raises(NotSupportedError, match="自动提交"):
            db.execute_one("VACUUM SHRINK")
        db.execute_one("ROLLBACK")
    finally:
        db.close()


def test_vacuum_shrink_recovery_from_unclosed_copy(tmp_path):
    """模拟崩溃：不关库，把目录整份复制出来在副本上恢复。"""
    import shutil

    src = tmp_path / "live"
    db = Database(src)
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        for i in range(200):
            db.execute_one(f"INSERT INTO t VALUES ({i}, 'payload-{i}')")
        db.execute_one("DELETE FROM t WHERE id % 2 = 0")
        db.execute_one("VACUUM SHRINK")
        pages_after = _pages(db)
        # 逐文件复制，跳过 .lock：Windows 上整目录 copytree 会撞到被占用的
        # 锁文件（实测 CI 上两个 Windows job 都因此失败）。
        copy = tmp_path / "crash"
        copy.mkdir()
        for name in ("lumendb.data", "commit-ledger.bin"):
            source = src / name
            if source.exists():
                (copy / name).write_bytes(source.read_bytes())
        wal_dir = src / "wal"
        if wal_dir.is_dir():
            shutil.copytree(
                wal_dir, copy / "wal", ignore=shutil.ignore_patterns("*.lock")
            )
    finally:
        db.close()

    recovered = Database(copy)
    try:
        assert _count(recovered, "t") == 100
        assert recovered.execute_one("SELECT v FROM t WHERE id = 3").rows == [
            ("payload-3",)
        ]
        assert recovered.execute_one("SHOW CATALOG VERSIONS LIMIT 2").rows[0][0] == 1
        # 恢复不会把已截掉的页整段扩回来（最多补一页写 meta）。
        assert _pages(recovered) <= pages_after + 1
    finally:
        recovered.close()
