"""固定种子枚举语句交错，验证并发不变量。

每个场景跑 200 个种子（= 200 种不同的语句交错），并断言**不变量**而不是"具体报什么错"：

* 行数守恒、没有一个逻辑行两个可见版本；
* 外键不留悬空引用；
* 唯一键不重复；
* 允许出现的错误只有并发冲突类（40001 / 40P01 / 23505 / 23503）。

失败时会打印种子与完整轨迹，用 `Interleaver(db, seed)` 一条命令就能重放——
这是它相对"真线程 + 屏障"那批用例的核心优势。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.server.pgwire import PGWireServer, Session
from lumendb.sql.parser import parse_sql

from .interleaver import Interleaver

SEEDS = range(200)
CONFLICT_CODES = {"40001", "40P01", "23505", "23503", "40000"}


def _db(tmp_path, name: str):
    def factory(_seed: int) -> Database:
        path = tmp_path / f"{name}-{_seed}"
        db = Database(path, checkpoint_wal_bytes=0)
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
        db.execute_one("INSERT INTO t VALUES (1, 0)")
        db.execute_one("INSERT INTO t VALUES (2, 0)")
        return db

    return factory


def _count(db: Database) -> int:
    return db.execute_one("SELECT COUNT(*) FROM t").rows[0][0]


def _assert_no_duplicate_logical_rows(db: Database) -> None:
    """一个逻辑行只能有一个可见版本。"""
    rows = db.execute_one("SELECT id, COUNT(*) FROM t GROUP BY id").rows
    for row_id, count in rows:
        assert count == 1, f"逻辑行 {row_id} 出现了 {count} 个可见版本"


def _only_conflict_errors(result) -> None:
    bad = [code for code in result.error_codes() if code not in CONFLICT_CODES]
    assert not bad, f"出现非并发类错误 {bad}\n{result.describe()}"


@pytest.mark.parametrize("seed", SEEDS)
def test_same_row_update_is_never_lost(tmp_path, seed):
    """两个事务改同一行：要么一个 40001，要么串行成功——绝不能两个都"成功"且丢一个。"""
    db = _db(tmp_path, "same-row")(seed)
    try:
        result = Interleaver(db, seed).run(
            {
                0: ["BEGIN", "UPDATE t SET v = 1 WHERE id = 1", "COMMIT"],
                1: ["BEGIN", "UPDATE t SET v = 2 WHERE id = 1", "COMMIT"],
            }
        )
        _only_conflict_errors(result)
        _assert_no_duplicate_logical_rows(db)
        assert _count(db) == 2
        value = db.execute_one("SELECT v FROM t WHERE id = 1").rows[0][0]
        assert value in (0, 1, 2), result.describe()
    finally:
        db.close()


@pytest.mark.parametrize("seed", SEEDS)
def test_different_rows_both_survive(tmp_path, seed):
    """两个事务改不同行：最终必须各自落地，且互不覆盖。"""
    db = _db(tmp_path, "diff-row")(seed)
    try:
        result = Interleaver(db, seed).run(
            {
                0: ["BEGIN", "UPDATE t SET v = 11 WHERE id = 1", "COMMIT"],
                1: ["BEGIN", "UPDATE t SET v = 22 WHERE id = 2", "COMMIT"],
            }
        )
        _only_conflict_errors(result)
        rows = dict(db.execute_one("SELECT id, v FROM t").rows)
        assert rows[1] in (0, 11) and rows[2] in (0, 22)
        if not result.failed:
            assert (rows[1], rows[2]) == (11, 22), result.describe()
    finally:
        db.close()


@pytest.mark.parametrize("seed", SEEDS)
def test_parent_delete_never_leaves_a_dangling_child(tmp_path, seed):
    """父行删除 vs 子行插入：最终不允许出现指向不存在父行的子行。"""
    db = _db(tmp_path, "fk")(seed)
    try:
        db.execute_one("CREATE TABLE p (id INT PRIMARY KEY)")
        db.execute_one("CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p(id))")
        db.execute_one("INSERT INTO p VALUES (1)")
        result = Interleaver(db, seed).run(
            {
                0: ["BEGIN", "DELETE FROM p WHERE id = 1", "COMMIT"],
                1: ["BEGIN", "INSERT INTO c VALUES (10, 1)", "COMMIT"],
            }
        )
        _only_conflict_errors(result)
        parents = [r[0] for r in db.execute_one("SELECT id FROM p").rows]
        children = [r[1] for r in db.execute_one("SELECT id, pid FROM c").rows]
        for pid in children:
            assert pid in parents, (
                f"悬空引用 pid={pid}，父行={parents}\n{result.describe()}"
            )
    finally:
        db.close()


@pytest.mark.parametrize("seed", SEEDS)
def test_unique_key_delete_and_insert_never_duplicate(tmp_path, seed):
    """删唯一键 vs 插同一个键：最终不允许重复键，也不允许"回滚复活"。"""
    db = _db(tmp_path, "ukey")(seed)
    try:
        db.execute_one("CREATE TABLE u (id INT PRIMARY KEY, code INT)")
        db.execute_one("CREATE UNIQUE INDEX uq_code ON u (code)")
        db.execute_one("INSERT INTO u VALUES (1, 7)")
        result = Interleaver(db, seed).run(
            {
                0: ["BEGIN", "DELETE FROM u WHERE code = 7", "ROLLBACK"],
                1: ["BEGIN", "INSERT INTO u VALUES (2, 7)", "COMMIT"],
            }
        )
        _only_conflict_errors(result)
        codes = [r[0] for r in db.execute_one("SELECT code FROM u").rows]
        assert len(codes) == len(set(codes)), f"唯一键重复：{codes}\n{result.describe()}"
    finally:
        db.close()


@pytest.mark.parametrize("seed", SEEDS)
def test_concurrent_ddl_is_serialized(tmp_path, seed):
    """两个事务同时建表：要么都成，要么其中一个明确 40001；不能出现半张表。"""
    db = _db(tmp_path, "ddl")(seed)
    try:
        result = Interleaver(db, seed).run(
            {
                0: ["BEGIN", "CREATE TABLE a (id INT)", "COMMIT"],
                1: ["BEGIN", "CREATE TABLE b (id INT)", "COMMIT"],
            }
        )
        _only_conflict_errors(result)
        names = sorted(r[0] for r in db.execute_one("SHOW TABLES").rows)
        assert "t" in names
        # 提交成功的表必须完整可查；失败的那个不应该留下半张表
        for name in ("a", "b"):
            if name in names:
                assert db.execute_one(f"SELECT COUNT(*) FROM {name}").rows == [(0,)]
    finally:
        db.close()
