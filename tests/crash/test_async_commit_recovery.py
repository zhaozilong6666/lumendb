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

import builtins
import os
from pathlib import Path

import pytest

from lumendb.engine.database import Database
from lumendb.errors import NotSupportedError


class _PowerCut:
    """把 WAL 段文件的写入缓冲起来，只有 ``os.fsync`` 才真落盘。"""

    def __init__(self, root: Path) -> None:
        self.root = root
        self._buffers: dict[int, bytearray] = {}
        self._handles: dict[int, object] = {}
        self._real_open = builtins.open
        self._real_fsync = os.fsync
        self.active = True

    # -- 文件层 ---------------------------------------------------------

    def _open(self, path, mode="r", *args, **kwargs):
        handle = self._real_open(path, mode, *args, **kwargs)
        if not self.active:
            return handle
        # 只管 WAL：数据文件的写入要现场生效，否则分页/读回会拿不到刚写的字节。
        # 掉电模型之所以能只管 WAL，是因为"页是否已落盘"对恢复不是未知量：
        # WAL 规则保证页落盘前日志已经 fsync（本测试正是去验证这一点）。
        if "wal" not in str(Path(path)).lower():
            return handle
        if "a" not in mode and "w" not in mode and "+" not in mode:
            return handle
        return _BufferedHandle(handle, self, handle.fileno())

    def fsync(self, fd: int) -> None:
        buffer = self._buffers.pop(fd, None)
        handle = self._handles.get(fd)
        if buffer is not None and handle is not None:
            handle.write(bytes(buffer))
            handle.flush()
        self._real_fsync(fd)

    # -- 崩溃 -----------------------------------------------------------

    def crash(self) -> None:
        """丢掉所有还没 fsync 的字节。"""
        self._buffers.clear()
        self.active = False


class _BufferedHandle:
    def __init__(self, handle, cut: _PowerCut, fd: int) -> None:
        self._handle = handle
        self._cut = cut
        self._fd = fd
        cut._handles[fd] = handle

    def write(self, data) -> int:
        if not self._cut.active:
            return self._handle.write(data)
        self._cut._buffers.setdefault(self._fd, bytearray()).extend(data)
        return len(data)

    def flush(self) -> None:
        # Python 层 flush 只把用户态缓冲推给 OS；掉电模型里它不等于持久。
        return None

    def fileno(self) -> int:
        return self._fd

    def __getattr__(self, name):
        return getattr(self._handle, name)


@pytest.fixture
def power_cut(tmp_path, monkeypatch):
    """接管 ``os.fsync`` 与 WAL 目录下的 ``open``。"""
    db_root = tmp_path / "db"
    db_root.mkdir()
    cut = _PowerCut(db_root)
    real_builtin_open = builtins.open

    def opening(path, *args, **kwargs):
        return cut._open(path, *args, **kwargs)

    monkeypatch.setattr(builtins, "open", opening)
    monkeypatch.setattr(os, "fsync", cut.fsync)
    yield cut, db_root
    monkeypatch.setattr(builtins, "open", real_builtin_open)


def _power_off(db: Database, cut: _PowerCut) -> None:
    """模拟掉电，而不是"干净关闭"。

    两件事必须同时发生，否则丢的东西会被凭空补回来：

    1. 丢掉还没 ``fsync`` 的 WAL 字节（``cut.crash()``）；
    2. 丢掉**内存里还没提交给文件的 pending 记录**——``wal.close()`` 会先
       ``flush()`` 一次，把第 2 步丢掉的东西又写下去，那样等于什么都没丢。

    所以这里故意不调 ``wal.close()``：掉电时它本来就不会被调用。
    """
    cut.crash()
    pending = getattr(db.wal, "_pending", None)
    if pending is not None:
        pending.clear()
    # 关掉真实句柄：掉电时进程没了，句柄自然也没了。注意不能用
    # ``wal.close()`` / ``disk.close()``——它们会先 flush/持久化 meta，
    # 等于把"丢掉的"东西写回去。
    wal_fh = getattr(db.wal, "_fh", None)
    if wal_fh is not None:
        wal_fh.close()
    if not db.disk._fh.closed:
        db.disk._fh.close()
    # 目录锁随进程消失；这里显式释放，才能在同一进程里重开。
    db.disk._lock.release()
    # 后台刷盘线程也随进程消失。这里显式停掉（并且不触发最后一次 flush），
    # 否则它会在同一进程的后续用例里继续活着——`test_thread_leaks.py` 会抓。
    tm = db.txns
    with tm._flush_cv:
        tm._flusher_stop = True
        tm._flush_wanted = False
        tm._flush_cv.notify_all()
    if tm._flusher is not None:
        tm._flusher.join(timeout=5)
        tm._flusher = None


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
    # 一次 fsync 都没发生（interval 10s），所以掉电后应该一条都不剩。
    _power_off(db, cut)

    reopened = Database(root)
    try:
        ids = _ids(reopened)
        assert ids == [], f"没刷过盘的提交不该存活，却读到了 {ids[:5]}…"
        # 但库必须是可用的：表还在，能继续写。
        reopened.execute_one("INSERT INTO t VALUES (0, 'after-recovery')")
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
    _power_off(db, cut)

    reopened = Database(root)
    try:
        ids = _ids(reopened)
        assert ids == list(range(30)), f"掉电后应剩 {{0..29}}，实际 {ids[:8]}…"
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
    _power_off(db, cut)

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
    """
    db = Database(
        tmp_path / "db", async_commit_interval_ms=10_000, checkpoint_wal_bytes=0
    )
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        for i in range(10):
            db.execute_one(f"INSERT INTO t VALUES ({i}, 'x')")
        committed_lsn = db.txns.current.last_lsn if db.txns.current else 0
        assert db.txns.durable_lsn <= committed_lsn
        db.checkpoint()  # 刷所有脏页 → 顺带把日志刷到 page_lsn
        assert db.txns.durable_lsn >= committed_lsn, (
            "checkpoint 之后日志必然已经覆盖到最后一个提交"
        )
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

    _power_off(db, cut)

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
