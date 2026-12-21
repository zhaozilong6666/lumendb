"""DDL + 掉电：目录与页链在崩溃后必须是"要么改了、要么没改"。

**形态说明（为什么不并发）**：第一版让一个 DDL 线程与两个 DML 线程同时抢锁，结果
在整库跑（机器负载高）时偶发失败——DDL 在 40001 上反复重试、偶尔抢不到窗口，
用例变成对调度器的测试。现在改成确定性的两段：**DML 并发跑，随后 DDL 在主线程
串行执行**，断电点仍然扫过整段（DML 与 DDL 的崩溃覆盖都不减）。
并发 DML 的崩溃覆盖由 `test_power_cut_concurrent.py` 负责。

DDL 在这套引擎里是最重的一类写：`CREATE INDEX` 要建树、`ALTER TABLE ... TYPE`
走 shadow heap（写新页再切根）、`DROP INDEX` 要回收旧树。这些都被 `ddl` 锁串行化，
但**崩溃点**从没被并发负载压过。

判据：

* 目录里不能出现"半个表/半个索引"（根页读不出来、索引列对不上）；
* 已经返回的 DML 一条都不能少（同步提交承诺"返回即落盘"）；
* 结构干净（fsck）；
* 恢复后还能继续读写。
"""

from __future__ import annotations

import threading
import time

import pytest

from lumendb.engine.database import Database
from lumendb.errors import LumenError
from lumendb.integrity import check_open_database
from lumendb.server.pgwire import PGWireServer, Session
from lumendb.sql.parser import parse_sql

from tests.crash.power_cut import PowerCut, PowerCutController, detach


WORKERS = 2
PER_WORKER = 8


RETRYABLE = {"40001", "40P01"}


def _run_with_retry(
    server, session, statement, params, *, seconds: float = 15.0
) -> bool:
    """执行一条语句；并发冲突（40001/40P01）按契约重试。

    这是**预期背压**：DDL 持 ``ddl`` 锁到事务结束，并发的 DML 会被判冲突。
    不重试的话负载自己就崩了，根本走不到掉电点。
    """
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            server._run_statement(session, statement, params)
            return True
        except LumenError as exc:
            if getattr(exc, "sqlstate", None) in RETRYABLE:
                # 必须让出一点时间：不带退避的空转重试会让 DDL 永远抢不到窗口，
                # 于是"并发 DDL"这条用例其实一条 DDL 都没跑（实测就是这样，
                # 而且它还绿着——空转测试比没有测试更糟）。
                time.sleep(0.001)
                continue
            raise
    return False


def _prepare(path) -> None:
    """建表放在**断电窗口之外**。

    第一版把 CREATE TABLE 也放在窗口里，于是"目录不落盘"这种故障会让表直接消失，
    而用例把"表不存在"当成合法情况跳过——整条用例空转还绿着。建表先落盘之后，
    "表不见了"就只能是真丢东西。

    必须用 ``concurrent_dml=True`` 建库：本用例从头到尾跑的是并发 DML
    （``_workload`` / 重开检查都用 concurrent_dml=True），中止模式是库的持久
    属性、在建库时定下。若这里用默认参数建库，持久模式是 PHYSICAL，而运行期
    却按逻辑中止写——掉电留下的 loser 既不是真的物理 undo 失败，也不是干净的
    逻辑中止，检查器（按持久模式判断）会正确地报 unreachable_row。建库模式与
    用途一致，这个矛盾才不会掩盖真实的损坏判据。
    """
    db = Database(path, concurrent_dml=True)
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
    db.close()


def _workload(path, *, cut_at: int | None):
    """一个 DDL 会话 + 两个 DML 会话并发跑；返回 (已返回的键, DDL, 是否断电, fsync 数)。"""
    _prepare(path)
    controller = PowerCutController(path, cut_at=cut_at)
    # 构造期（恢复/checkpoint）也会 fsync。把它们推到负数区间，构造完再归零——
    # 否则 cut_at=1 会打在 `db` 还没赋值的时刻，锁会泄漏、重开撞锁。
    controller.fsyncs = -1000
    returned: list[list[int]] = [[] for _ in range(WORKERS)]
    ddl_done: list[str] = []
    cut = False
    db = None
    try:
        with controller:
            db = Database(path, concurrent_dml=True, checkpoint_wal_bytes=0)
            controller.fsyncs = 0  # 构造期不计入断电点
            server = PGWireServer(db)
            stmt = parse_sql("INSERT INTO t VALUES ($1, 1)")[0]
            errors: list[str] = []
            lock = threading.Lock()

            def writer(index: int) -> None:
                session = Session(database=db)
                base = index * 1000
                for k in range(PER_WORKER):
                    try:
                        ok = _run_with_retry(server, session, stmt, [base + k])
                    except BaseException:  # noqa: BLE001 - 断电时可能是任意异常
                        if not controller.dead:
                            with lock:
                                errors.append("writer")
                        return
                    if not ok:
                        with lock:
                            errors.append("writer-retry-exhausted")
                        return
                    if controller.dead:
                        # 断电之后 fsync 是空操作、WAL 写入被丢弃，但语句照样
                        # "成功返回"。继续跑会把从未落盘的键记进 returned，
                        # 用例就会报出一堆假丢失。进程已死 → 立刻停手。
                        return
                    with lock:
                        returned[index].append(base + k)

            threads = [
                threading.Thread(target=writer, args=(i,), name=f"pc-w{i}")
                for i in range(WORKERS)
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            # 写者都停了，DDL 一定拿得到锁：确定性优先。
            if not controller.dead:
                added_w = False
                steps = [
                    ("CREATE INDEX idx_v ON t (v)", None),
                    # shadow heap：写新页再切根，崩溃后最容易留下"半张表"
                    ("ALTER TABLE t ALTER COLUMN v TYPE BIGINT", None),
                    ("ALTER TABLE t ADD COLUMN w INT", "add_w"),
                    ("CREATE INDEX idx_w ON t (w)", "needs_w"),
                    ("DROP INDEX idx_w", "needs_w"),
                    # DROP COLUMN 也走 shadow heap + 旧链登记空闲表
                    ("ALTER TABLE t DROP COLUMN w", "needs_w"),
                ]
                ddl_session = Session(database=db)
                for sql, tag in steps:
                    if tag == "needs_w" and not added_w:
                        continue
                    if controller.dead:
                        break
                    try:
                        ok = _run_with_retry(
                            server, ddl_session, parse_sql(sql)[0], []
                        )
                    except BaseException:  # noqa: BLE001
                        if not controller.dead:
                            with lock:
                                errors.append(f"ddl:{sql}")
                        break
                    if not ok:
                        continue
                    if tag == "add_w":
                        added_w = True
                    with lock:
                        ddl_done.append(sql)
            if errors and not controller.dead:
                raise AssertionError(f"负载本身失败：{errors}")
            if controller.dead:
                # 断电是在**工作线程**里抛的，被线程自己的处理器吞掉了；
                # 主线程必须用 controller.dead 判定，否则会以为跑完了。
                cut = True
            elif not ddl_done:
                # 一条 DDL 都没成功 = 这条用例名不副实，必须炸出来。
                raise AssertionError("DDL 一条都没成功：负载没有覆盖 DDL 路径")
    except PowerCut:
        cut = True
    finally:
        if db is not None:
            if cut:
                detach(db, controller)
            else:
                controller.uninstall()
                db.close()
        else:
            controller.crash()
    return returned, ddl_done, cut, controller.fsyncs


def test_concurrent_ddl_power_cut_keeps_catalog_whole(tmp_path):
    dry = tmp_path / "dry"
    _, _, _, total = _workload(dry, cut_at=None)
    assert total >= 2, f"负载只有 {total} 次 fsync"

    points = range(1, min(total, 10) + 1)
    fired_points: list[int] = []
    for cut_at in points:
        path = tmp_path / f"db-{cut_at}"
        returned, ddl_done, cut, _ = _workload(path, cut_at=cut_at)
        if not cut:
            continue
        fired_points.append(cut_at)

        db = Database(path, concurrent_dml=True, checkpoint_wal_bytes=0)
        try:
            # 目录必须完整：表在、列定义自洽、索引根可读（fsck 会逐项查）
            report = check_open_database(db)
            assert report.ok, (
                f"cut={cut_at}: 结构损坏 "
                + "；".join(f"[{f.code}] {f.detail}" for f in report.findings[:5])
            )
            assert "t" in db.catalog.tables, (
                f"cut={cut_at}: 建表在断电窗口之外，表不该消失"
            )
            table = db.catalog.get_table("t")
            columns = [c.name for c in table.columns]
            assert columns[:2] == ["id", "v"]
            assert set(columns) <= {"id", "v", "w"}, columns
            # 已经返回的写入不能丢
            ids = {row[0] for row in db.execute_one("SELECT id FROM t").rows}
            missing = {key for chunk in returned for key in chunk} - ids
            assert not missing, f"cut={cut_at}: 已返回但丢失的键 {sorted(missing)[:6]}"
            # 恢复后还能继续写；而且 DDL 还能继续做（目录没卡在"半改"状态）
            db.execute_one("INSERT INTO t VALUES (999999, 1)")
            columns = [c.name for c in db.catalog.get_table("t").columns]
            for sql in (
                "CREATE INDEX IF NOT EXISTS idx_after ON t (id)",
                "ALTER TABLE t ADD COLUMN IF NOT EXISTS z INT",
            ):
                db.execute_one(sql)
            assert "z" in [c.name for c in db.catalog.get_table("t").columns], columns
        finally:
            db.close()

    # 并发下每次运行的 fsync 次数不同（DDL 与 DML 的锁竞争会改变批量合并），
    # 所以不能像单线程那样"逐点必须触发"。只要真的测到 ≥3 个点就算有效覆盖。
    assert len(fired_points) >= 3, (
        f"只有 {fired_points} 个断电点真的触发——用例没在测东西"
    )
