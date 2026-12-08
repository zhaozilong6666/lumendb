"""并发写 + 掉电：多个写者同时跑，崩在任意 fsync 上，恢复后必须仍然一致。

已有的掉电模糊测试（`tests/stress/test_power_cut_fuzz.py`）是**单线程**的，
只覆盖串行化路径。但引擎支持 ``concurrent_dml``：多个执行器同时写不同行/不同
键，共享缓冲池、空闲表、页 latch。这些共享结构在崩溃点附近最容易出问题：

* 页分配（空闲表）可能把同一页交给两个写者；
* 唯一索引项的"延迟回收"可能留下重复；
* 页 latch 下的"改字节 + 盖 pageLSN"如果被崩溃切开，恢复会读到半页。

判据仍然用模型 + fsck 两条腿：行必须等于所有**已经返回**的语句，结构必须干净。
"""

from __future__ import annotations

import random
import threading

import pytest

from lumendb.engine.database import Database
from lumendb.integrity import check_open_database
from lumendb.server.pgwire import PGWireServer, Session
from lumendb.sql.parser import parse_sql

from tests.crash.power_cut import PowerCut, PowerCutController, detach


THREADS = 3
PER_THREAD = 20


def _workload(path, *, cut_at: int | None):
    """并发写入；返回 (每个会话已返回的键区间, 是否断电, fsync 次数)。"""
    controller = PowerCutController(path, cut_at=cut_at)
    returned: list[list[int]] = [[] for _ in range(THREADS)]
    cut = False
    db = None
    try:
        with controller:
            db = Database(path, concurrent_dml=True, checkpoint_wal_bytes=0)
            controller.fsyncs = 0  # 构造期不计入断电点
            db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
            db.execute_one("CREATE INDEX idx_v ON t (v)")
            server = PGWireServer(db)
            stmt = parse_sql("INSERT INTO t VALUES ($1, 'v')")[0]
            errors: list[str] = []
            lock = threading.Lock()

            def work(index: int) -> None:
                session = Session(database=db)
                base = index * 1000
                for k in range(PER_THREAD):
                    try:
                        server._run_statement(session, stmt, [base + k])
                    except BaseException as exc:  # noqa: BLE001 - 断电时可能是任意异常
                        with lock:
                            errors.append(repr(exc))
                        return
                    with lock:
                        returned[index].append(base + k)

            workers = [
                threading.Thread(target=work, args=(i,), name=f"pc-{i}")
                for i in range(THREADS)
            ]
            for worker in workers:
                worker.start()
            for worker in workers:
                worker.join()
            if errors and not controller.dead:
                raise AssertionError(f"并发写入本身失败：{errors[:2]}")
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
    return returned, cut, controller.fsyncs


def _expected(returned: list[list[int]]) -> set[int]:
    return {key for chunk in returned for key in chunk}


def test_concurrent_writers_power_cut_at_every_fsync(tmp_path):
    """每个 fsync 点断电：已返回的键必须全在，且每个会话的存活集合是各自前缀。"""
    dry = tmp_path / "dry"
    _, _, total = _workload(dry, cut_at=None)
    assert total >= 2, f"负载只有 {total} 次 fsync，扫不出东西"

    # 并发下 fsync 次数**本身就不确定**（批量合并取决于调度），所以不能像单线程
    # 那样"逐点断言必须触发"。做法：扫前若干个点，允许个别点因当次 fsync 更少而
    # 没触发，但要求绝大多数点真的触发——既不假绿（真的没测），也不假红。
    points = range(1, min(total, 8) + 1)
    fired_points: list[int] = []
    for cut_at in points:
        path = tmp_path / f"db-{cut_at}"
        returned, cut, _ = _workload(path, cut_at=cut_at)
        if not cut:
            continue
        fired_points.append(cut_at)

        db = Database(path, concurrent_dml=True, checkpoint_wal_bytes=0)
        try:
            if "t" not in db.catalog.tables:
                # 断电落在建表/建索引那次提交里：库是空的，这是合法结果。
                # 但既然一句写入都没返回过，就不能有"已返回却丢了"的键。
                assert not _expected(returned), "表都没了，却有已返回的写入"
                assert check_open_database(db).ok
                continue
            ids = [row[0] for row in db.execute_one("SELECT id FROM t").rows]
            # 主键唯一性由主键索引保证，这里再确认一次没有重复。
            assert len(ids) == len(set(ids)), f"cut_at={cut_at}: 出现重复主键"
            # 已经返回过的键一条都不能少（同步提交承诺"返回即落盘"）。
            missing = _expected(returned) - set(ids)
            assert not missing, f"cut_at={cut_at}: 已返回但丢失的键 {sorted(missing)[:8]}"
            # 每个会话的存活集合必须是自己的前 k 个（并发下也是前缀，
            # 因为同一会话内是顺序提交的）。
            for index, chunk in enumerate(returned):
                mine = sorted(key for key in ids if key // 1000 == index)
                assert mine == chunk[: len(mine)], (
                    f"cut_at={cut_at}: 会话 {index} 的存活集合不是前缀"
                    f"（存活 {mine[:5]}… 已返回 {chunk[:5]}…）"
                )
            report = check_open_database(db)
            assert report.ok, (
                f"cut_at={cut_at}: 结构损坏 "
                + "；".join(f"[{f.code}] {f.detail}" for f in report.findings[:5])
            )
        finally:
            db.close()

    assert len(fired_points) >= max(3, len(list(points)) // 2), (
        f"只有 {fired_points} 个断电点真的触发（目标 {list(points)}）——"
        "并发负载的 fsync 次数远低于预期，这条用例没在测东西"
    )


def test_concurrent_writers_with_conflicts_power_cut(tmp_path):
    """故意让多个会话抢同一批键：冲突路径也会写 WAL，崩溃后同样要收敛。"""
    rng = random.Random(20261207)
    path = tmp_path / "db"
    keys = [rng.randrange(6) for _ in range(60)]

    for cut_at in (2, 5, 9):
        target = tmp_path / f"conflict-{cut_at}"
        controller = PowerCutController(target, cut_at=cut_at)
        committed: list[int] = []
        cut = False
        db = None
        try:
            with controller:
                db = Database(target, concurrent_dml=True, checkpoint_wal_bytes=0)
                controller.fsyncs = 0
                db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
                db.execute_one("INSERT INTO t VALUES (0, 0), (1, 0)")
                server = PGWireServer(db)
                stmt = parse_sql("UPDATE t SET v = v + 1 WHERE id = $1")[0]
                errors: list[str] = []
                lock = threading.Lock()

                def work(chunk) -> None:
                    session = Session(database=db)
                    for key in chunk:
                        try:
                            server._run_statement(session, stmt, [key])
                        except BaseException as exc:  # noqa: BLE001
                            with lock:
                                errors.append(repr(exc))
                            return
                        with lock:
                            committed.append(key)

                chunks = [keys[i::3] for i in range(3)]
                workers = [
                    threading.Thread(target=work, args=(chunk,), name=f"conf-{i}")
                    for i, chunk in enumerate(chunks)
                ]
                for worker in workers:
                    worker.start()
                for worker in workers:
                    worker.join()
                if errors and not controller.dead:
                    raise AssertionError(f"并发更新本身失败：{errors[:2]}")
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

        if not cut:
            continue  # 这个点没触发（计数漂了），换个点
        db = Database(target, concurrent_dml=True, checkpoint_wal_bytes=0)
        try:
            if "t" not in db.catalog.tables:
                assert not committed, "表都没了，却有已返回的更新"
                assert check_open_database(db).ok
                continue
            rows = dict(db.execute_one("SELECT id, v FROM t").rows)
            assert set(rows) == {0, 1}
            # 已返回的更新次数是**下界**：崩溃前可能已经有人多加了 1 但没返回，
            # 那也算合法（sybase 语义：结果未知）。至少要覆盖已返回的次数。
            for key in (0, 1):
                done = committed.count(key)
                assert rows[key] >= done, (
                    f"cut_at={cut_at} key={key}: 已返回 {done} 次自增，"
                    f"恢复后只有 {rows[key]}"
                )
            report = check_open_database(db)
            assert report.ok, [f.detail for f in report.findings]
        finally:
            db.close()
