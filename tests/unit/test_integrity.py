"""完整性检查（``lumendb check``）自己的有效性。

一个检查器最怕的不是漏查，而是**永远报干净**——那样它比没有更糟，因为它给了
虚假的保证。所以这里逐项**先制造损坏**，再要求检查器指名道姓报出来：

* 绕过执行器直接往堆里塞一行 → 外键悬空 / MATCH FULL 部分 NULL；
* 直接从索引里摘掉一个条目 → 行对自己的索引"不可见"；
* 把活着的页登记进空闲表 → 空闲表复用在用页。

最后一条同样重要：健康库必须报"干净"，否则没人会信它。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.integrity import check_database, check_open_database, render
from lumendb.storage.heap import HeapFile


def _codes(report) -> set[str]:
    return {finding.code for finding in report.findings}


@pytest.fixture
def db(tmp_path):
    database = Database(tmp_path / "db")
    database.execute_one("CREATE TABLE p (id INT PRIMARY KEY, v TEXT UNIQUE)")
    database.execute_one(
        "CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p(id))"
    )
    database.execute_one("INSERT INTO p VALUES (1, 'a'), (2, 'b')")
    database.execute_one("INSERT INTO c VALUES (1, 1), (2, 2)")
    yield database
    database.close()


def test_healthy_database_is_clean(db):
    report = check_open_database(db)
    assert report.ok, report.findings
    assert report.rows == 4
    assert report.tables == 2
    assert "fk.dangling" in report.checks


def test_dangling_foreign_key_is_reported(db):
    table = db.catalog.get_table("c")
    txn = db.txns.begin()
    # 绕过执行器与约束，直接写堆：模拟"某条历史代码路径漏了外键检查"。
    HeapFile(db.bp, table, db.txns).insert(txn, [99, 404])
    db.txns.commit(txn)

    report = check_open_database(db)
    assert not report.ok
    assert "fk.dangling" in _codes(report)
    dangling = [f for f in report.findings if f.code == "fk.dangling"]
    assert "99" in dangling[0].detail and "404" in dangling[0].detail
    # 顺带说明绕过执行器的代价：索引也没维护，所以它同时报"索引里查不到"。
    # 这不是误报——真实损坏往往同时打破好几条不变量。
    assert "index.entry_missing" in _codes(report)


def test_missing_index_entry_is_reported(db):
    table = db.catalog.get_table("p")
    unique_index = next(iter(table.indexes.values()))
    txn = db.txns.begin()
    heap = HeapFile(db.bp, table, db.txns)
    rid = next(rid for rid, values in heap.scan(txn) if values[0] == 1)
    db.txns.commit(txn)

    # 直接从索引里摘掉这一条：堆里还有行，索引却查不到它。
    from lumendb.integrity import _key_for, _tree

    tree = _tree(db, table, unique_index)
    txn = db.txns.begin()
    tree.delete(txn, _key_for(table, unique_index, [1, "a"]), rid)
    db.txns.commit(txn)

    report = check_open_database(db)
    assert "index.entry_missing" in _codes(report), report.findings


def test_match_full_partial_null_is_reported(tmp_path):
    database = Database(tmp_path / "db")
    try:
        database.execute_one("CREATE TABLE p (a INT, b INT, UNIQUE(a, b))")
        database.execute_one("INSERT INTO p VALUES (1, 2)")
        database.execute_one(
            "CREATE TABLE c (id INT PRIMARY KEY, x INT, y INT, "
            "FOREIGN KEY (x, y) REFERENCES p(a, b) MATCH FULL)"
        )
        table = database.catalog.get_table("c")
        txn = database.txns.begin()
        HeapFile(database.bp, table, database.txns).insert(txn, [1, 1, None])
        database.txns.commit(txn)

        report = check_open_database(database)
        assert "fk.partial_null" in _codes(report), report.findings
    finally:
        database.close()


def test_free_list_pointing_at_a_live_page_is_reported(db):
    table = db.catalog.get_table("p")
    meta = db.disk.meta
    original = list(meta.free_page_ids())
    meta.set_free_page_ids([table.root_page])
    try:
        report = check_open_database(db)
        assert "freelist.live_page" in _codes(report), report.findings
    finally:
        meta.set_free_page_ids(original)


def test_check_database_opens_and_closes(tmp_path):
    """``check_database`` 是给运维用的入口：开库、查、关库，不留句柄。"""
    path = tmp_path / "db"
    db = Database(path)
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
    db.execute_one("INSERT INTO t VALUES (1)")
    db.close()

    report = check_database(path)
    assert report.ok
    assert report.rows == 1
    # 报告要能读：结论 + 明细都在
    text = render(report)
    assert "干净" in text and str(path) in text


def test_ledger_wal_bound_is_skipped_for_read_only_replicas(tmp_path):
    """副本不写本地 WAL，账本里记的是**主库**的 LSN，不能拿本地 WAL 末尾去卡它。

    这条是实测踩出来的：副本掉电用例跑 fsck 时，报
    `提交账本的最后提交点 70260 超出 WAL 末尾 0`——对主库是真理，对副本是假阳性。
    """
    path = tmp_path / "db"
    db = Database(path)
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        db.execute_one("INSERT INTO t VALUES (1)")
        # 造一条"远超本地 WAL"的提交点，模拟副本账本里的主库 LSN
        db.txns.install_commit_lsns({999: 10**9})

        report = check_open_database(db)
        assert "ledger.not_monotonic" in _codes(report), (
            "主库上这条界必须成立"
        )

        db._read_only = True  # 与副本的打开方式一致
        replica_report = check_open_database(db)
        assert "ledger.not_monotonic" not in _codes(replica_report), (
            f"副本上不该报账本越界：{replica_report.findings}"
        )
    finally:
        db._read_only = False
        db.close()


def test_check_on_a_replica_directory_is_clean(tmp_path):
    """运维最需要 ``lumendb check`` 的时刻就是副本崩了——它必须能用、且不误报。

    ``check_database`` 默认以**可写**方式打开目录（为了看到"重启之后"的状态），
    所以不能靠 ``db._read_only`` 判断副本；可靠信号是副本目录里的 ``replica.lsn``。
    没有这个判定时，副本会被误报成"账本超出本地 WAL 末尾"。
    """
    from lumendb.replication.replica import Replica

    primary = Database(tmp_path / "primary")
    try:
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        for i in range(10):
            primary.execute_one(f"INSERT INTO t VALUES ({i}, 'x')")
        replica = Replica.bootstrap(primary, tmp_path / "replica")
        try:
            for i in range(10, 20):
                primary.execute_one(f"INSERT INTO t VALUES ({i}, 'x')")
            replica.apply_from_primary(primary)
            assert replica.execute_one("SELECT count(*) FROM t").rows == [(20,)]
        finally:
            replica.db.close()
    finally:
        primary.close()

    report = check_database(tmp_path / "replica")
    assert report.ok, [f.detail for f in report.findings]
    assert report.rows == 20
    # 主库目录上的那条界不能被顺手放过
    primary_report = check_database(tmp_path / "primary")
    assert primary_report.ok, [f.detail for f in primary_report.findings]


def test_zeroed_page_lsn_is_reported(db):
    """页里有条目却 ``pageLSN=0``：页级增量备份会整片跳过它。

    这条检查是从一个真实 bug 反推出来的（B+ 树整页赋值把 LSN 覆盖回旧值，
    索引页 LSN 恒为 0 → 重建后的副本"有行、没索引"）。这里手工把根页 LSN
    抹成 0，要求检查器指名报出来。
    """
    index = db.catalog.get_table("p").indexes["p_pkey"]
    page = db.bp.fetch_page(index.root_page)
    try:
        page.page_lsn = 0
    finally:
        db.bp.unpin(index.root_page, dirty=True)

    report = check_open_database(db)
    assert not report.ok
    zero = [f for f in report.findings if f.code == "page.lsn_zero"]
    assert zero, [f.code for f in report.findings]
    assert str(index.root_page) in zero[0].detail
    assert "增量备份" in zero[0].detail


def test_logical_abort_loser_is_not_reported_after_default_reopen(tmp_path):
    """并发模式建库、默认参数重开：检查器不能把逻辑中止的 loser 报成损坏。

    这是 CI #50748202466 的实测失败：并发写入留下一个未提交的插入，掉电后
    用默认参数（``concurrent_dml=False``）重开做 fsck。此时 ``bp.logical_abort``
    是 False，若检查器只看运行期参数，就会把这行"ROOT + 未提交 xmin +
    prev=INVALID"的逻辑中止记录误判成 ``mvcc.unreachable_row``——形状和真损坏
    完全一样，实际它只是并发模式按设计不做物理 undo 留下的记录。

    判据是元数据页里的持久 ``abort_mode``：建库时定为 LOGICAL，任何参数重开
    都不覆盖。老库（UNKNOWN）仍回落运行期值，保持兼容。
    """
    from lumendb.storage.pager import ABORT_MODE_LOGICAL, ABORT_MODE_UNKNOWN
    from tests.crash.power_cut import PowerCutController, detach

    path = tmp_path / "db"
    # 1) 并发模式建库并插入一条已提交的行。
    db = Database(path, concurrent_dml=True, checkpoint_wal_bytes=0)
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
    db.execute_one("INSERT INTO t VALUES (1, 'committed')")
    db.close()

    # 2) 再开一个未提交事务插入 ghost，让 WAL/脏页落盘后掉电，留下 loser。
    controller = PowerCutController(path)
    controller.fsyncs = -1000
    db = Database(path, concurrent_dml=True, checkpoint_wal_bytes=0)
    try:
        assert db.disk.meta.abort_mode == ABORT_MODE_LOGICAL
        db.execute_one("BEGIN")
        db.execute_one("INSERT INTO t VALUES (42, 'ghost')")
        db.wal.flush()
        db.bp.flush_all()
    finally:
        detach(db, controller)

    # 3) 默认参数重开（模拟运维 `lumendb check` 用默认参数打开）。
    reopened = Database(path)
    try:
        assert reopened.disk.meta.abort_mode == ABORT_MODE_LOGICAL, (
            "默认参数重开不允许覆盖库的中止模式"
        )
        assert reopened.recovery_report.losers, "这个负载应当留下一个 loser"
        report = check_open_database(reopened, path=str(path))
        assert report.ok, [f.detail for f in report.findings]
        assert "mvcc.unreachable_row" not in _codes(report)
    finally:
        reopened.close()


def test_old_database_unknown_mode_falls_back_to_runtime(db):
    """老库（abort_mode=UNKNOWN）回落运行期值，行为与修复前一致。"""
    from lumendb.storage.pager import ABORT_MODE_UNKNOWN

    # 模拟老库：新库建好后把持久字段抹回 UNKNOWN（升级前的库没有这个字段）。
    db.disk.meta.abort_mode = ABORT_MODE_UNKNOWN
    db.disk._persist_meta()
    db.disk.sync()
    # 默认库是物理 undo 模式：检查器仍会查 unreachable 这条。
    report = check_open_database(db)
    assert "mvcc.unreachable_row" in report.checks
    assert report.ok
