"""loser 的改动必须"**结局写进记录**"，不能只靠内存里的状态表。

## 背景（实测的 Blocker）

`TransactionManager._prune_states` 的注释里写着一条不变量：

> 已回滚事务的页写在 abort / 崩溃恢复时已经被物理撤销，不会留下带该 xmin 的
> 可见记录，所以"当成已提交"也不会让回滚的数据复活。

这句话在两种情况下**不成立**：

1. 并发模式（``logical_abort``）下，中止事务的 DML 按设计**不做物理 undo**；
2. 物理模式下，条件 undo 会因为"页面已被改写"而**跳过**。

两种情况都会把 loser 的记录留在页上，而它的不可见性完全依赖内存里的
``_states``。一旦状态被剪枝，``_committed_before`` 对未知 xid 的结论是
"已经结束且已提交"——**中止的插入就复活了**。

实测：一次崩溃留下的 loser INSERT，在后续 2200 个提交把状态表剪枝之后，
``SELECT`` 又能查到它。

## 修法

恢复时为 loser 的物理记录打上永久标记（插入 → ``FLAG_ABORTED``；删除 → 清掉
``xmax``），并且把改动写进 WAL。这样可见性不再依赖可被回收的内存状态。

## 这组用例

两个方向都验，而且都**直接把状态表里的条目删掉**来模拟剪枝（确定性、毫秒级），
另有一条用真实的 2200 次提交做端到端验证。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database

from tests.crash.power_cut import PowerCutController, detach


def _prepare(path, *, concurrent: bool) -> None:
    db = Database(path, concurrent_dml=concurrent, checkpoint_wal_bytes=0)
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
    db.execute_one("INSERT INTO t VALUES (1, 'committed')")
    db.close()


def _crash_with_loser(path, *, concurrent: bool, body) -> int:
    """在控制器下跑 ``body``，然后掉电；返回 loser 的 xid。"""
    controller = PowerCutController(path)
    controller.fsyncs = -1000
    db = Database(path, concurrent_dml=concurrent, checkpoint_wal_bytes=0)
    try:
        body(db)
        # 让 BEGIN + 这条语句的记录落盘，恢复才看得见这个 loser
        db.wal.flush()
        db.bp.flush_all()
    finally:
        detach(db, controller)
    return 0


def _reopen(path, *, concurrent: bool) -> Database:
    return Database(path, concurrent_dml=concurrent, checkpoint_wal_bytes=0)


@pytest.mark.parametrize("concurrent", [False, True])
def test_aborted_insert_never_becomes_visible(tmp_path, concurrent):
    path = tmp_path / "db"
    _prepare(path, concurrent=concurrent)

    def body(db):
        db.execute_one("BEGIN")
        db.execute_one("INSERT INTO t VALUES (42, 'ghost')")

    _crash_with_loser(path, concurrent=concurrent, body=body)

    db = _reopen(path, concurrent=concurrent)
    try:
        assert db.recovery_report.losers, "这个负载应当留下一个 loser"
        loser = db.recovery_report.losers[0]
        if concurrent:
            # 并发模式不做物理 undo，只能靠"把结局写进记录"。
            assert db.recovery_report.loser_records_marked >= 1, (
                db.recovery_report.summary()
            )
        else:
            # 物理模式直接 undo 掉了那条记录，打标记不是必需的。
            assert db.recovery_report.undo_applied >= 1 or (
                db.recovery_report.loser_records_marked >= 1
            ), db.recovery_report.summary()
        assert db.execute_one("SELECT id FROM t WHERE id = 42").rows == []

        # 模拟状态表被剪枝：把 loser 的结局从内存里删掉
        db.txns._states.pop(loser, None)
        assert db.execute_one("SELECT id FROM t WHERE id = 42").rows == [], (
            "状态被剪掉之后中止的插入复活了——结局没有写进记录"
        )
    finally:
        db.close()


@pytest.mark.parametrize("concurrent", [False, True])
def test_aborted_delete_keeps_the_row_visible(tmp_path, concurrent):
    """反过来：loser 的删除被中止后，那一行必须一直看得见。"""
    path = tmp_path / "db"
    _prepare(path, concurrent=concurrent)

    def body(db):
        db.execute_one("BEGIN")
        db.execute_one("DELETE FROM t WHERE id = 1")

    _crash_with_loser(path, concurrent=concurrent, body=body)

    db = _reopen(path, concurrent=concurrent)
    try:
        loser = db.recovery_report.losers[0]
        assert db.execute_one("SELECT id FROM t WHERE id = 1").rows == [(1,)]
        db.txns._states.pop(loser, None)
        assert db.execute_one("SELECT id FROM t WHERE id = 1").rows == [(1,)], (
            "状态被剪掉之后，被中止的删除生效了——行丢了"
        )
    finally:
        db.close()


def test_real_pruning_does_not_resurrect(tmp_path):
    """端到端：用真实的 2200 次提交触发 ``_prune_states``，行仍然不可见。"""
    path = tmp_path / "db"
    _prepare(path, concurrent=True)

    def body(db):
        db.execute_one("BEGIN")
        db.execute_one("INSERT INTO t VALUES (42, 'ghost')")

    _crash_with_loser(path, concurrent=True, body=body)

    db = _reopen(path, concurrent=True)
    try:
        loser = db.recovery_report.losers[0]
        assert loser in db.txns._states
        for i in range(1000, 3300):
            db.execute_one(f"INSERT INTO t VALUES ({i}, 'x')")
        assert loser not in db.txns._states, "状态表没有被剪枝，这条用例失去意义"
        assert db.execute_one("SELECT id FROM t WHERE id = 42").rows == []
    finally:
        db.close()
