"""异步提交（``async_commit_interval_ms``）的掉电契约。

这个功能用**持久性**换吞吐：``COMMIT`` 返回时事务对其它会话可见，但它的
WAL 记录可能还没 fsync。所以要钉住的不是"不丢"，而是三条更硬的：

1. **一致性**：掉电恢复出来的库永远是可用的——不出现"页改了、日志没了"那种
   无法判定的状态（WAL 规则：任何脏页落盘前先 ``flush_upto(page_lsn)``）；
2. **前缀性**：丢掉的只能是**提交顺序的尾部**。绝不允许出现"第 5 条在、第 3 条
   没了"——那意味着恢复后的事务顺序和客户端看到的顺序不一样；
3. **同步模式零变化**：``async_commit_interval_ms=0``（默认）行为与以前完全一致。

掉电怎么模拟：真实硬件上「``write`` 只是进了 OS 页缓存，``fsync`` 之后才算落盘」。
这里把 WAL 段文件的 ``write`` 缓冲起来，**只有出现 ``os.fsync`` 时才真正落到
真实文件**；崩溃 = 丢掉还没 fsync 的那部分。这比"关掉句柄"更狠（Windows 上
关句柄会把缓存刷下去，等于什么都没丢），也是唯一能暴露 WAL 规则漏洞的模型。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.errors import NotSupportedError

from lumendb.integrity import check_open_database
from tests.crash.power_cut import PowerCutController, detach


def _assert_structurally_sound(path) -> None:
    """掉电恢复之后，除了行数/前缀，结构也必须干净（B+树/索引/外键/空闲表/账本）。"""
    db = Database(path)
    try:
        report = check_open_database(db, path=str(path))
    finally:
        db.close()
    if not report.ok:
        detail = " ；".join(f"[{f.code}] {f.detail}" for f in report.findings[:6])
        raise AssertionError(f"掉电恢复后结构损坏：{detail}")


@pytest.fixture
def power_cut(tmp_path):
    """接管 ``os.fsync`` 与 WAL 目录下的 ``open``（见 tests/crash/power_cut.py）。"""
    db_root = tmp_path / "db"
    db_root.mkdir()
    with PowerCutController(db_root) as cut:
        yield cut, db_root


def _ids(db: Database) -> list[int]:
    return [row[0] for row in db.execute_one("SELECT id FROM t ORDER BY id").rows]


def test_default_is_synchronous(tmp_path):
    """默认关着：每条提交返回时，它的 COMMIT 记录已经 fsync。

    判据是 ``durable_lsn`` 追上最后一条提交的 LSN——而不是"某本内部计数器等于 0"。
    后者会把实现细节写成契约，实现一改测试就假红。
    """
    db = Database(tmp_path / "db", checkpoint_wal_bytes=0)
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        for i in range(5):
            db.execute_one(f"INSERT INTO t VALUES ({i})")
            committed = db.txns.commit_log()[-1][1]
            assert db.txns.durable_lsn >= committed, (
                "同步提交必须是「返回即落盘」"
            )
    finally:
        db.close()


def test_async_commit_is_visible_immediately(tmp_path):
    db = Database(tmp_path / "db", async_commit_interval_ms=20)
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        for i in range(20):
            db.execute_one(f"INSERT INTO t VALUES ({i})")
        # 立刻可见：异步提交改的是"何时落盘"，不是"何时提交"。
        assert len(_ids(db)) == 20
    finally:
        db.close()


def test_async_commit_conflicts_with_sync_replication():
    """同步复制要求"COMMIT OK 即多数派已持有"，与异步提交互斥。"""
    with pytest.raises(NotSupportedError, match="异步提交"):
        Database("unused", async_commit_interval_ms=10, commit_barrier=lambda lsn: None)


def test_power_cut_loses_only_the_unsynced_suffix(power_cut):
    """掉电后留下的必须是前缀：{0..k-1}，不能有洞。"""
    cut, root = power_cut
    db = Database(root, async_commit_interval_ms=10_000, checkpoint_wal_bytes=0)
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
    for i in range(60):
        db.execute_one(f"INSERT INTO t VALUES ({i}, 'x{i}')")
    assert len(_ids(db)) == 60
    detach(db, cut)

    _assert_structurally_sound(root)
    reopened = Database(root)
    try:
        # 一次 fsync 都没发生，所以**连 CREATE TABLE 都不该活下来**——库回到
        # 空状态是合法结果（这一点我第一版漏了：断言"表一定还在"同样是把实现
        # 时序当成了语义）。真正要守的是：留下来的必须是一个前缀。
        existed = "t" in reopened.catalog.tables
        ids = _ids(reopened) if existed else []
        if existed:
            assert ids == list(range(len(ids))), f"存活集合不是前缀：{ids[:8]}…"
            assert len(ids) < 60, "窗口是 10s，不该把 60 条全刷下去"
        # 库必须是可用的：能重新建表并写入。表是否活下来取决于后台刷盘时机，
        # 所以这里不能假设"表一定不在"——活下来就先 DROP 再建，否则这条语句
        # 会在表已存在时炸掉（把实现时序当成了语义）。
        if existed:
            reopened.execute_one("DROP TABLE t")
        reopened.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        reopened.execute_one(f"INSERT INTO t VALUES ({len(ids) + 500}, 'after-recovery')")
        assert len(_ids(reopened)) == 1
    finally:
        reopened.close()


def test_power_cut_after_explicit_flush_keeps_a_prefix(power_cut):
    """显式刷盘过的部分必须全部活着，并且是前缀。"""
    cut, root = power_cut
    db = Database(root, async_commit_interval_ms=10_000, checkpoint_wal_bytes=0)
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
    for i in range(30):
        db.execute_one(f"INSERT INTO t VALUES ({i}, 'x{i}')")
    db.txns.flush_now()  # 落盘到 30
    for i in range(30, 60):
        db.execute_one(f"INSERT INTO t VALUES ({i}, 'x{i}')")  # 这 30 条只进了缓冲
    detach(db, cut)

    _assert_structurally_sound(root)
    reopened = Database(root)
    try:
        ids = _ids(reopened)
        # 显式刷过盘的那 30 条必须全在；之后还有几条被后台线程刷下去也是合法的
        # ——契约只保证"丢的是尾部"，不保证"尾部一定丢"。
        assert ids == list(range(len(ids))), f"存活集合不是前缀：{ids[:8]}…"
        assert len(ids) >= 30, f"显式 fsync 过的 {0}..29 丢了：只剩 {len(ids)} 条"
    finally:
        reopened.close()


def test_power_cut_is_consistent_when_pages_were_written(power_cut):
    """关键用例：掉电发生在「页已经写了、日志还没刷」的窗口里。

    如果 WAL 规则（脏页落盘前 ``flush_upto(page_lsn)``）有任何一条路径漏了，
    恢复就会重放到一个改了一半的页上——这里会表现为行数对不上、主键重复或者
    直接抛异常。强制 checkpoint 制造大量页写，再掉电。
    """
    cut, root = power_cut
    db = Database(
        root, async_commit_interval_ms=10_000, checkpoint_wal_bytes=0, pool_size=4
    )
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
    for i in range(80):
        db.execute_one(f"INSERT INTO t VALUES ({i}, 'x{i}')")
        if i % 20 == 19:
            # checkpoint 会把脏页刷盘：WAL 规则要求它先把日志刷到 page_lsn。
            db.checkpoint()
    before = _ids(db)
    detach(db, cut)

    _assert_structurally_sound(root)
    reopened = Database(root)
    try:
        ids = _ids(reopened)
        assert ids == list(range(len(ids))), f"存活集合不是前缀：{ids[:10]}…"
        assert len(ids) >= 80 - 20, (
            "checkpoint 写过页，日志必然已经刷到那些页的 LSN，"
            f"丢的不该超过最后一个 checkpoint 之后的提交，实际只剩 {len(ids)}"
        )
        assert ids == before[: len(ids)]
        # 恢复后还能正常读写（没有半页、没有重复键）。
        reopened.execute_one(f"INSERT INTO t VALUES ({len(ids) + 1000}, 'later')")
        assert reopened.execute_one(
            f"SELECT count(*) FROM t WHERE id = {len(ids) + 1000}"
        ).rows == [(1,)]
    finally:
        reopened.close()


def test_close_flushes_async_commits(tmp_path):
    """干净关闭必须把异步提交刷下去（否则关库就等于丢数据）。"""
    path = tmp_path / "db"
    db = Database(path, async_commit_interval_ms=10_000, checkpoint_wal_bytes=0)
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
    for i in range(25):
        db.execute_one(f"INSERT INTO t VALUES ({i})")
    db.close()

    reopened = Database(path)
    try:
        assert len(_ids(reopened)) == 25
    finally:
        reopened.close()


# ---------------------------------------------------------------------------
# 背压与并发：异步提交不能把"fsync 卡了"变成"内存爆了"
# ---------------------------------------------------------------------------


def test_pending_bytes_is_visible_and_bounded(tmp_path, monkeypatch):
    """超过待刷盘字节上限时当场同步刷一次，把无界内存换成一次延迟。"""
    db = Database(tmp_path / "db", async_commit_interval_ms=10_000, checkpoint_wal_bytes=0)
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        # 把上限压到很小：一条记录就超。
        db.txns._async_max_pending_bytes = 32
        before = db.txns.durable_lsn
        for i in range(20):
            db.execute_one(f"INSERT INTO t VALUES ({i})")
        # 背压生效：不等 10s 的窗口，日志已经被刷下去了。
        assert db.txns.durable_lsn > before
        assert db.txns.pending_wal_bytes <= 32, "背压之后不该还积着超过上限的字节"
    finally:
        db.close()


def test_durable_lsn_tracks_page_eviction(tmp_path):
    """缓冲池刷页会顺手把日志推到 page_lsn；durable_lsn 必须如实反映。

    这条守的是口径：如果自己维护一份 durable_lsn，就会漏掉
    ``BufferPool.flush_page``（它调 wal.flush_upto）这条路径，长期低报。

    断言只写**语义**，不写时序：``durable_lsn`` 永远不会超过已经写进 WAL 的
    位置（``wal.last_lsn``），而 checkpoint 之后必然覆盖到最后一个提交。
    早先这里写的是 ``durable_lsn <= committed_lsn``，而 ``committed_lsn`` 取自
    ``db.txns.current``——自动提交语句执行完之后 ``current`` 是 None，于是这条
    断言实际是 ``durable_lsn <= 0``：没有发生刷页的机器上恒真（空转），只要
    缓冲池因为内存压力驱逐过页就必红（CI 的 ubuntu runner 就是这样，12426 <= 0）。
    """
    db = Database(
        tmp_path / "db", async_commit_interval_ms=10_000, checkpoint_wal_bytes=0
    )
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        for i in range(10):
            db.execute_one(f"INSERT INTO t VALUES ({i}, 'x')")
        entries = db.txns.commit_log()
        committed_lsn = max((lsn for _xid, lsn in entries), default=0)
        assert db.txns.durable_lsn <= int(db.wal.last_lsn), (
            "durable_lsn 不能超过已经写入 WAL 的位置"
        )
        db.checkpoint()  # 刷所有脏页 → 顺带把日志刷到 page_lsn
        assert db.txns.durable_lsn >= committed_lsn, (
            "checkpoint 之后日志必然已经覆盖到最后一个提交"
        )
    finally:
        db.close()


def test_durable_lsn_advances_on_page_eviction_without_checkpoint(tmp_path):
    """小缓冲池逼出驱逐：没有任何 checkpoint，durable_lsn 也必须跟着页写走。

    这是 ``flush_page`` → ``wal.flush_upto`` 那条路径的直接证据：池子只有 8 页，
    写 200 行必然淘汰脏页，而 WAL 规则要求脏页落盘前先把日志推到 page_lsn。
    """
    db = Database(
        tmp_path / "db",
        async_commit_interval_ms=10_000,
        checkpoint_wal_bytes=0,
        pool_size=8,
    )
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        pad = "x" * 200
        for i in range(200):
            db.execute_one(f"INSERT INTO t VALUES ({i}, '{pad}')")
        assert db.txns.durable_lsn > 0, (
            "小池必然发生驱逐刷页，durable_lsn 却还是 0：flush_page 没有推日志"
        )
        assert db.txns.durable_lsn <= int(db.wal.last_lsn)
    finally:
        db.close()


def test_concurrent_async_commits_survive_power_cut(power_cut):
    """并发写 + 异步提交 + 掉电：存活集合仍须是每个会话的前缀，且库可用。

    单线程的掉电用例盖不到并发路径：多个线程同时 ``commit()``、同时触发后台
    刷盘、并且可能在别的线程刷页时被迫 ``flush_upto``。这里让四个会话各写一段
    不相交的键区间，掉电后逐个区间检查前缀性。
    """
    import threading

    from lumendb.server.pgwire import PGWireServer, Session
    from lumendb.sql.parser import parse_sql

    cut, root = power_cut
    db = Database(
        root, async_commit_interval_ms=10_000, checkpoint_wal_bytes=0,
        concurrent_dml=True,
    )
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
    server = PGWireServer(db)
    stmt = parse_sql("INSERT INTO t VALUES ($1, 'x')")[0]
    per_thread = 25
    threads = 4
    errors: list[str] = []

    def work(index: int) -> None:
        session = Session(database=db)
        try:
            for k in range(per_thread):
                server._run_statement(session, stmt, [index * 1000 + k])
        except BaseException as exc:  # pragma: no cover - 失败时给出证据
            errors.append(repr(exc))

    workers = [threading.Thread(target=work, args=(i,)) for i in range(threads)]
    for t in workers:
        t.start()
    for t in workers:
        t.join()

    if errors:
        db.close()
        pytest.fail(f"并发写入本身失败了：{errors[:3]}")

    detach(db, cut)

    _assert_structurally_sound(root)
    reopened = Database(root)
    try:
        ids = sorted(row[0] for row in reopened.execute_one("SELECT id FROM t").rows)
        # 每个会话的存活前缀必须是自己的前 k 个键。
        for index in range(threads):
            mine = [i for i in ids if i // 1000 == index]
            base = index * 1000
            assert mine == list(range(base, base + len(mine))), (
                f"会话 {index} 的存活集合不是前缀：{mine}"
            )
        reopened.execute_one("INSERT INTO t VALUES (9999, 'after')")
    finally:
        reopened.close()
