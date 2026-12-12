"""自动死行回收（autovacuum）：E 子系统的触发层。

``VACUUM`` 已经能重排堆页、重建索引，但没人自动去做：删掉的行会一直留在
页里，表越大越占空间，直到有人手工跑一次 ``VACUUM``。这里钉住触发层的
四件事——阈值形状、关闭开关、显式事务推迟、纯读提交不触发也不自锁。
"""

from __future__ import annotations

import os
import threading
import time

from lumendb.engine.database import Database
from lumendb.server.pgwire import PGWireServer, Session
from lumendb.sql.parser import parse_sql


def _run(server, session, sql: str):
    return [server._run_statement(session, st) for st in parse_sql(sql)]


def _pages(directory: str) -> int:
    return os.path.getsize(os.path.join(directory, "lumendb.data")) // 4096


def _show(db: Database, sql: str) -> dict[str, int]:
    rows = db.execute(sql)[-1].rows
    return {name: int(value) for name, value in rows}


def _fill(db: Database, table: str, count: int, pad: str = "x" * 400) -> None:
    db.execute(f"CREATE TABLE {table} (id INT PRIMARY KEY, pad TEXT)")
    for i in range(count):
        db.execute(f"INSERT INTO {table} VALUES ({i}, '{pad}')")


def test_autovacuum_reclaims_dead_rows_after_commit(tmp_path):
    """删掉一半行：提交时顺手回收，页数落回去，脏账清零。"""
    directory = str(tmp_path / "auto")
    # 只看绝对下限，避免表的规模影响这条用例的判定。
    db = Database(directory, autovacuum_threshold=5, autovacuum_scale_percent=0)
    try:
        _fill(db, "t", 400)
        filled = _show(db, "SHOW STORAGE FROM t")["heap_pages"]
        assert filled > 1

        result = db.execute_one("DELETE FROM t WHERE id % 2 = 0")
        # 自动回收不往客户端吐回执：这条 DELETE 的回执就是它自己。
        assert result.tag == "DELETE 200"
        assert db.dead_rows_since_vacuum("t") == 0

        packed = _show(db, "SHOW STORAGE FROM t")["heap_pages"]
        assert packed < filled, (filled, packed)
        assert db.execute_one("SELECT COUNT(*) FROM t").rows[0][0] == 200
        # 索引跟着重建过：按主键还能精确查到留下的行。
        assert db.execute_one("SELECT id FROM t WHERE id = 41").rows == [(41,)]
        assert db.execute_one("SELECT id FROM t WHERE id = 40").rows == []
    finally:
        db.close()

    reopened = Database(directory)
    try:
        assert reopened.execute_one("SELECT COUNT(*) FROM t").rows[0][0] == 200
    finally:
        reopened.close()


def test_autovacuum_rewrites_count_as_dead_rows(tmp_path):
    """UPDATE 把旧版本留在页里，同样算死行；账到线就回收。"""
    db = Database(str(tmp_path / "update"), autovacuum_threshold=3)
    try:
        _fill(db, "t", 20, pad="y")
        db.execute_one("UPDATE t SET pad = 'z' WHERE id < 3")
        assert db.dead_rows_since_vacuum("t") == 0  # 3 行刚好到线，已回收
        db.execute_one("UPDATE t SET pad = 'z' WHERE id = 7")
        assert db.dead_rows_since_vacuum("t") == 1  # 没到线，先记着
    finally:
        db.close()


def test_autovacuum_disabled_keeps_dead_rows(tmp_path):
    """关掉自动回收后只认显式 VACUUM，脏账一直涨。"""
    directory = str(tmp_path / "off")
    db = Database(directory, autovacuum=False, autovacuum_threshold=1)
    try:
        _fill(db, "t", 100)
        db.execute_one("DELETE FROM t WHERE id % 2 = 0")
        assert db.dead_rows_since_vacuum("t") == 50
        dirty = _show(db, "SHOW STORAGE FROM t")["heap_pages"]
        assert dirty > 1

        db.execute_one("VACUUM t")
        assert db.dead_rows_since_vacuum("t") == 0
        # 死行回收掉之后整表压回一页（文件本身不一定缩短，页只是空出来）。
        assert _show(db, "SHOW STORAGE FROM t")["heap_pages"] < dirty
    finally:
        db.close()


def test_autovacuum_deferred_until_after_explicit_transaction(tmp_path):
    """显式事务里不回收（RID 重排会串改未提交视图），提交后立刻结清。"""
    db = Database(str(tmp_path / "txn"), autovacuum_threshold=5)
    try:
        _fill(db, "t", 40)
        db.execute_one("BEGIN")
        db.execute_one("DELETE FROM t WHERE id < 20")
        # 事务内只记账：回收要等这条事务提交、写者锁放掉之后。
        assert db.dead_rows_since_vacuum("t") == 20
        db.execute_one("COMMIT")
        # COMMIT 这条语句退出写者锁之后就把欠账收掉，不用等用户再敲一条。
        assert db.dead_rows_since_vacuum("t") == 0

        db.execute_one("INSERT INTO t VALUES (100, 'q')")
        assert db.dead_rows_since_vacuum("t") == 0
        assert db.execute_one("SELECT COUNT(*) FROM t").rows[0][0] == 21
    finally:
        db.close()


def test_autovacuum_does_not_fire_on_pure_read_commit(tmp_path):
    """纯读的自动提交也走 commit_transaction，但它握着读者名额——不能自锁。"""
    db = Database(str(tmp_path / "read"), autovacuum_threshold=1)
    try:
        _fill(db, "t", 30)
        db.execute_one("DELETE FROM t WHERE id < 10")
        assert db.dead_rows_since_vacuum("t") == 0
        # 再攒一批死行，然后连续跑只读语句：它们提交时不能去拿独占门。
        db.execute_one("DELETE FROM t WHERE id < 20")
        for _ in range(5):
            assert db.execute_one("SELECT COUNT(*) FROM t").rows[0][0] == 10
    finally:
        db.close()


def test_autovacuum_threshold_scales_with_table_size(tmp_path):
    """阈值形状 ``max(threshold, scale% × 行数)``：大表不会每删几行就重排。"""
    db = Database(str(tmp_path / "scale"), autovacuum_threshold=1)
    try:
        _fill(db, "t", 1000)
        db.execute_one("ANALYZE t")
        # 10% × 1000 = 100：删 99 行还不够，第 100 行到线。
        db.execute_one("DELETE FROM t WHERE id < 99")
        assert db.dead_rows_since_vacuum("t") == 99
        db.execute_one("DELETE FROM t WHERE id = 200")
        assert db.dead_rows_since_vacuum("t") == 0
    finally:
        db.close()


def test_autovacuum_waits_for_other_active_transactions(tmp_path):
    """别人还开着事务时不回收（RID 重排会串掉它的视图），退出后下一条语句收。"""
    db = Database(str(tmp_path / "busy"), autovacuum_threshold=5)
    try:
        _fill(db, "t", 40)
        other = db.txns.begin()
        try:
            db.execute_one("DELETE FROM t WHERE id < 20")
            # 另一个活跃事务还在：这笔账先挂着。
            assert db.dead_rows_since_vacuum("t") == 20
        finally:
            db.txns.abort(other)
        db.execute_one("INSERT INTO t VALUES (200, 'q')")
        assert db.dead_rows_since_vacuum("t") == 0
        assert db.execute_one("SELECT COUNT(*) FROM t").rows[0][0] == 21
    finally:
        db.close()


def test_autovacuum_fires_after_wire_commit(tmp_path):
    """线协议的 COMMIT 出口同样收账：提交点记欠账，退出写者锁后补收。"""
    db = Database(str(tmp_path / "wire"), autovacuum_threshold=5)
    server = PGWireServer(db)
    session = Session(database=db)
    try:
        _fill(db, "t", 40)
        _run(server, session, "BEGIN")
        _run(server, session, "DELETE FROM t WHERE id < 20")
        assert db.dead_rows_since_vacuum("t") == 20
        _run(server, session, "COMMIT")
        assert db.dead_rows_since_vacuum("t") == 0
        assert _run(server, session, "SELECT COUNT(*) FROM t")[-1].rows == [(20,)]
    finally:
        db.close()


def test_autovacuum_rejects_bad_threshold(tmp_path):
    for kwargs in (
        {"autovacuum_threshold": 0},
        {"autovacuum_scale_percent": -1},
    ):
        try:
            Database(str(tmp_path / "bad"), **kwargs)
        except ValueError:
            continue
        raise AssertionError(f"应当拒绝 {kwargs}")


# -- 按页增量回收（VACUUM ... PAGES n）---------------------------------------


def test_incremental_vacuum_reclaims_one_window_at_a_time(tmp_path):
    """一窗只收 n 页：没轮到的死行还在，游标接着往下走。"""
    db = Database(str(tmp_path / "win"), autovacuum=False)
    try:
        _fill(db, "t", 400)
        dirty_pages = _show(db, "SHOW STORAGE FROM t")["heap_pages"]
        assert dirty_pages > 3
        db.execute_one("DELETE FROM t WHERE id % 2 = 0")
        # 增量路径不清零脏账：它只收了这一窗里的死版本。
        assert db.dead_rows_since_vacuum("t") == 200

        result = db.execute_one("VACUUM t PAGES 1")
        assert "incremental" in result.tag
        assert "1-page window" in result.tag
        assert "rows kept" not in result.tag
        # 一页里收掉一部分，但整表还有别的页没轮到。
        assert 0 < db.dead_rows_since_vacuum("t") <= 200
        assert _show(db, "SHOW STORAGE FROM t")["vacuum_cursor_page"] != 4294967295
    finally:
        db.close()


def test_incremental_vacuum_wraps_to_root_at_tail(tmp_path):
    """窗口够大就扫到链尾，游标复位成 INVALID_PAGE_ID，账也清了。"""
    db = Database(str(tmp_path / "wrap"), autovacuum=False)
    try:
        _fill(db, "t", 200)
        db.execute_one("DELETE FROM t WHERE id < 100")
        db.execute_one("VACUUM t PAGES 1000")
        assert db.dead_rows_since_vacuum("t") == 0
        assert _show(db, "SHOW STORAGE FROM t")["vacuum_cursor_page"] == 4294967295
        # 行还在，索引也没被动过：增量路径只做 tombstone + compact。
        assert db.execute_one("SELECT COUNT(*) FROM t").rows[0][0] == 100
        assert db.execute_one("SELECT id FROM t WHERE id = 150").rows == [(150,)]
        assert db.execute_one("SELECT id FROM t WHERE id = 50").rows == []
    finally:
        db.close()

    reopened = Database(str(tmp_path / "wrap"))
    try:
        assert reopened.execute_one("SELECT COUNT(*) FROM t").rows[0][0] == 100
    finally:
        reopened.close()


def test_incremental_vacuum_keeps_rows_visible_to_other_snapshot(tmp_path):
    """别的活跃事务还看得见旧版本时，增量回收不许删它。"""
    db = Database(str(tmp_path / "viewer"), autovacuum=False)
    try:
        _fill(db, "t", 50, pad="v")
        # 快照必须开在删除之前：这样那 10 行对它是可见的，回收就得让路。
        other = db.txns.begin()
        try:
            db.execute_one("DELETE FROM t WHERE id < 10")
            db.execute_one("VACUUM t PAGES 64")
            assert db.dead_rows_since_vacuum("t") == 10
        finally:
            db.txns.abort(other)
        db.execute_one("VACUUM t PAGES 64")
        assert db.dead_rows_since_vacuum("t") == 0
    finally:
        db.close()


def test_incremental_vacuum_rejects_conflicting_options(tmp_path):
    db = Database(str(tmp_path / "opts"), autovacuum=False)
    try:
        _fill(db, "t", 10)
        for sql in (
            "VACUUM PAGES 4",
            "VACUUM FULL t PAGES 4",
            "VACUUM t PAGES 4 SHRINK",
        ):
            try:
                db.execute_one(sql)
            except Exception as exc:  # noqa: BLE001 - 只关心它拒绝了
                assert "PAGES" in str(exc) or "表名" in str(exc), (sql, exc)
            else:
                raise AssertionError(f"应当拒绝 {sql}")
    finally:
        db.close()


def test_autovacuum_incremental_mode_allows_concurrent_snapshots(tmp_path):
    """``autovacuum_pages`` 非零时改走按页增量：别人开着事务也不挡触发。"""
    db = Database(
        str(tmp_path / "inc"),
        autovacuum_threshold=5,
        autovacuum_scale_percent=0,
        autovacuum_pages=2,
    )
    try:
        _fill(db, "t", 60)
        assert _show(db, "SHOW STORAGE FROM t")["heap_pages"] > 2
        other = db.txns.begin()
        try:
            db.execute_one("DELETE FROM t WHERE id < 20")
            # 它确实跑了（游标从根页往下挪了一窗），不是像整表回收那样
            # 一看有人开着事务就整笔放弃。
            assert _show(db, "SHOW STORAGE FROM t")["vacuum_cursor_page"] != 4294967295
            # 但那个快照还看得见这 20 行，所以一条都不许删。
            assert db.dead_rows_since_vacuum("t") == 20
        finally:
            db.txns.abort(other)
        db.execute_one("VACUUM t PAGES 64")
        assert db.dead_rows_since_vacuum("t") == 0
        assert db.execute_one("SELECT COUNT(*) FROM t").rows[0][0] == 40
        # 增量路径不重建索引：主键查询仍然打得中。
        assert db.execute_one("SELECT id FROM t WHERE id = 45").rows == [(45,)]
        assert db.execute_one("SELECT id FROM t WHERE id = 5").rows == []
    finally:
        db.close()


def test_explicit_pages_wins_over_online_path(tmp_path):
    """并发模式下显式 ``PAGES`` 必须走增量，不能被 ``vacuum_online`` 吞掉。

    两条路径都能和别人的快照共存，但只有增量会挪 ``vacuum_cursor_page``。
    曾经 ``online`` 分支排在 ``window`` 之前：并发模式里 ``VACUUM t PAGES 64``
    整笔被在线路径接管，游标永远停在 ``INVALID_PAGE_ID``，调用方点名要的
    "一次只收一窗"完全没发生——而且没有任何报错。
    """
    db = Database(
        str(tmp_path / "prec"),
        concurrent_dml=True,
        autovacuum=False,
        autovacuum_pages=0,
    )
    try:
        _fill(db, "t", 60)
        assert _show(db, "SHOW STORAGE FROM t")["heap_pages"] > 2
        # 别人开着事务：这正是 online 分支会被选中的条件。
        other = db.txns.begin()
        try:
            db.execute_one("DELETE FROM t WHERE id < 20")
            assert _show(db, "SHOW STORAGE FROM t")["vacuum_cursor_page"] == 4294967295
            result = db.execute_one("VACUUM t PAGES 2")
            # 回执自己就得说是增量：这是分支选择的对外证据。
            assert "incremental" in result.tag, result.tag
            # 游标挪过一窗，说明增量路径真的跑了。
            assert _show(db, "SHOW STORAGE FROM t")["vacuum_cursor_page"] != 4294967295
        finally:
            db.txns.abort(other)
        db.execute_one("VACUUM t PAGES 64")
        assert db.dead_rows_since_vacuum("t") == 0
        assert db.execute_one("SELECT COUNT(*) FROM t").rows[0][0] == 40
    finally:
        db.close()


# -- 后台 worker（--autovacuum-interval-ms）-----------------------------------


def _wait_for(predicate, timeout: float = 10.0, interval: float = 0.02) -> bool:
    """轮询等到 predicate 为真；后台线程没有"通知"，只能这样等。"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


def test_no_worker_thread_by_default(tmp_path):
    """默认 interval 为 0：不起线程，行为与只有提交钩子时完全一致。"""
    db = Database(str(tmp_path / "nothread"))
    try:
        assert db._autovacuum_worker is None
    finally:
        db.close()


def test_background_worker_reclaims_without_any_further_statement(tmp_path):
    """提交点收不了（别人开着事务）时，后台线程自己按 naptime 把它收掉。

    这条钉住的是"没有新语句也能回收"：放开那个事务之后，测试**不再发任何
    SQL**，死行账只能由 worker 结清。
    """
    db = Database(
        str(tmp_path / "worker"),
        autovacuum_threshold=5,
        autovacuum_interval_ms=50,
    )
    try:
        _fill(db, "t", 40)
        other = db.txns.begin()
        try:
            db.execute_one("DELETE FROM t WHERE id < 20")
        finally:
            db.txns.abort(other)
        # 提交点上别人还活着 → 只记欠账，没收。
        assert db.dead_rows_since_vacuum("t") > 0
        assert _wait_for(lambda: db.dead_rows_since_vacuum("t") == 0)
    finally:
        db.close()


def test_background_worker_stops_on_close(tmp_path):
    """close 之后线程必须退出，句柄不再被后台碰。"""
    db = Database(
        str(tmp_path / "stop"),
        autovacuum_interval_ms=20,
    )
    worker = db._autovacuum_worker
    assert worker is not None and worker.is_alive()
    db.close()
    assert db._autovacuum_stop is True
    assert db._autovacuum_worker is None
    assert not worker.is_alive()


def test_background_worker_not_started_for_read_only(tmp_path):
    """只读副本不回收：它连 VACUUM 都不该跑。"""
    source = Database(str(tmp_path / "src"))
    source.execute("CREATE TABLE t (id INT PRIMARY KEY)")
    source.close()
    db = Database(str(tmp_path / "ro"), read_only=True, autovacuum_interval_ms=50)
    try:
        assert db._autovacuum_worker is None
    finally:
        db.close()


def test_autovacuum_rejects_negative_interval(tmp_path):
    try:
        Database(str(tmp_path / "badinterval"), autovacuum_interval_ms=-1)
    except ValueError:
        return
    raise AssertionError("应当拒绝 autovacuum_interval_ms=-1")


def test_close_works_while_worker_is_busy(tmp_path):
    """worker 正抢着写者锁干活时，close 也要能干净收场。

    ``close`` 自己也要独占写者锁；worker 一轮 VACUUM 会握着这把锁不放。
    所以停线程必须排在拿写者锁**之前**：反过来的话 close 先占锁、worker
    在 ``exclusive_guard`` 里等锁，``join(10s)`` 只能干等到超时，之后 close
    继续关句柄，而 worker 醒来正好撞上已关闭的页缓存。
    """
    db = Database(
        str(tmp_path / "busy"),
        autovacuum_threshold=1,
        autovacuum_interval_ms=10,
    )
    _fill(db, "t", 200)
    # 制造一堆死行，让 worker 每轮都想干活（反复抢写者锁）。
    for round_no in range(3):
        db.execute("DELETE FROM t WHERE id % 2 = 0")
        for i in range(200):
            db.execute(f"INSERT INTO t VALUES ({1000 + round_no * 1000 + i}, 'y')")
    worker = db._autovacuum_worker
    closer = threading.Thread(target=db.close, daemon=True)
    closer.start()
    closer.join(timeout=20.0)
    assert not closer.is_alive(), "close 卡在 worker 的锁上"
    # 关完之后线程必须已经退出，且不会再被唤醒复活。
    assert db._autovacuum_stop is True
    assert db._autovacuum_worker is None
    assert not worker.is_alive()
    db.wake_autovacuum()
    assert not worker.is_alive()
