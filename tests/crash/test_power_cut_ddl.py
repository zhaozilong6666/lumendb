"""并发 DDL + 掉电：目录与页链在崩溃后必须是"要么改了、要么没改"。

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


def _run_with_retry(server, session, statement, params, *, attempts: int = 40) -> bool:
    """执行一条语句；并发冲突（40001/40P01）按契约重试。

    这是**预期背压**：DDL 持 ``ddl`` 锁到事务结束，并发的 DML 会被判冲突。
    不重试的话负载自己就崩了，根本走不到掉电点。
    """
    for _ in range(attempts):
        try:
            server._run_statement(session, statement, params)
            return True
        except LumenError as exc:
            if getattr(exc, "sqlstate", None) in RETRYABLE:
                continue
            raise
    return False


def _workload(path, *, cut_at: int | None):
    """一个 DDL 会话 + 两个 DML 会话并发跑；返回 (已返回的键, 是否断电, fsync 数)。"""
    controller = PowerCutController(path, cut_at=cut_at)
    returned: list[list[int]] = [[] for _ in range(WORKERS)]
    ddl_done: list[str] = []
    cut = False
    db = None
    try:
        with controller:
            db = Database(path, concurrent_dml=True, checkpoint_wal_bytes=0)
            controller.fsyncs = 0  # 构造期不计入断电点
            db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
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
                    with lock:
                        returned[index].append(base + k)

            def ddl() -> None:
                session = Session(database=db)
                for sql in (
                    "CREATE INDEX idx_v ON t (v)",
                    "ALTER TABLE t ADD COLUMN w INT",
                    "CREATE INDEX idx_w ON t (w)",
                ):
                    try:
                        ok = _run_with_retry(server, session, parse_sql(sql)[0], [])
                    except BaseException:  # noqa: BLE001
                        if not controller.dead:
                            with lock:
                                errors.append("ddl")
                        return
                    if ok:
                        with lock:
                            ddl_done.append(sql)

            threads = [
                threading.Thread(target=writer, args=(i,), name=f"pc-w{i}")
                for i in range(WORKERS)
            ] + [threading.Thread(target=ddl, name="pc-ddl")]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            if errors and not controller.dead:
                raise AssertionError(f"负载本身失败：{errors}")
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
            if "t" not in db.catalog.tables:
                # 断电落在建表那次提交里：库是空的，合法。
                assert not any(returned), "表都没了，却有已返回的写入"
                assert not ddl_done
                continue
            table = db.catalog.get_table("t")
            columns = [c.name for c in table.columns]
            assert columns[:2] == ["id", "v"]
            assert set(columns) <= {"id", "v", "w"}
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
