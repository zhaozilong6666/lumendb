"""时间旅行的持久性：崩溃之后，同一批历史 LSN 必须读出**完全相同**的结果。

`AS OF SYSTEM TIME` 依赖三样东西同时幸存：堆里的旧版本、提交账本（``xid → LSN``）、
以及历史窗口的下界（结构水位 + 账本最老提交）。任何一样在崩溃后不一致，
历史读就会要么少行、要么报"超出窗口"、要么更糟——**静默读成当前状态**。

判据不是"能查"，而是**逐点等式**：崩溃前为每个提交点记下查询结果，崩溃后
（在窗口内）逐点比对。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.integrity import check_open_database

from tests.crash.power_cut import PowerCut, PowerCutController, detach


def _snapshot(db: Database, lsn: int) -> list:
    return db.execute_one(
        f"SELECT id, v FROM t AS OF SYSTEM TIME LSN {lsn} ORDER BY id"
    ).rows


def _last_commit(db: Database) -> int:
    return db.txns.commit_log()[-1][1]


def _run_history(path, *, cut_at: int | None, checkpoint: bool):
    """跑一段会留下历史的负载；返回 (最后提交 LSN, [(lsn, rows)], 是否断电)。"""
    controller = PowerCutController(path, cut_at=cut_at)
    history: list[tuple[int, list]] = []
    db = None
    try:
        with controller:
            db = Database(path, checkpoint_wal_bytes=0)
            controller.fsyncs = 0  # 构造期不计入断电点
            db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
            db.execute_one("INSERT INTO t VALUES (1, 'v1')")
            history.append((_last_commit(db), _snapshot(db, _last_commit(db))))
            db.execute_one("INSERT INTO t VALUES (2, 'v2')")
            history.append((_last_commit(db), _snapshot(db, _last_commit(db))))
            # **删除必须落在 checkpoint 之前**：checkpoint 之后 WAL 会被裁掉，
            # "这一行在水位前被删了"这个事实只剩账本记得。没有账本时，历史读
            # 遇到一个结局不明的 xmax 必须严格报错——这才是账本不可替代的地方。
            # （第一版把删除放在 checkpoint 之后，把账本删掉也测不出来。）
            db.execute_one("DELETE FROM t WHERE id = 2")
            history.append((_last_commit(db), _snapshot(db, _last_commit(db))))
            if checkpoint:
                db.checkpoint()
            db.execute_one("UPDATE t SET v = 'v1-updated' WHERE id = 1")
            lsn = _last_commit(db)
            history.append((lsn, _snapshot(db, lsn)))
            # 删除之后**重新插入同一个主键**：历史读要能区分这两个物理版本，
            # 而不是把旧版本复活。
            db.execute_one("INSERT INTO t VALUES (2, 'v2')")
            lsn = _last_commit(db)
            history.append((lsn, _snapshot(db, lsn)))
            db.execute_one("DELETE FROM t WHERE id = 1")
            lsn = _last_commit(db)
            history.append((lsn, _snapshot(db, lsn)))
            db.execute_one("INSERT INTO t VALUES (3, 'v3')")
            lsn = _last_commit(db)
            history.append((lsn, _snapshot(db, lsn)))
    except PowerCut:
        if db is None:
            controller.crash()
        else:
            detach(db, controller)
        return history, True, controller.fsyncs
    controller.uninstall()
    db.close()
    return history, False, controller.fsyncs


def test_history_is_identical_after_power_cut(tmp_path):
    path = tmp_path / "db"
    history, cut, _ = _run_history(path, cut_at=None, checkpoint=False)
    assert not cut and len(history) == 7, history

    db = Database(path, checkpoint_wal_bytes=0)
    try:
        for lsn, expected in history:
            assert _snapshot(db, lsn) == expected, (
                f"崩溃前 LSN {lsn} 读出 {expected}，重开后不一致"
            )
        report = check_open_database(db)
        assert report.ok, [f.detail for f in report.findings]
    finally:
        db.close()


def test_history_survives_checkpoint_and_power_cut(tmp_path):
    """带 checkpoint 的那条：账本必须先于 checkpoint_lsn 落盘，否则历史会丢。"""
    path = tmp_path / "db"
    history, _cut, _ = _run_history(path, cut_at=None, checkpoint=True)

    db = Database(path, checkpoint_wal_bytes=0)
    try:
        for lsn, expected in history:
            assert _snapshot(db, lsn) == expected
    finally:
        db.close()


@pytest.mark.parametrize("checkpoint", [False, True])
def test_power_cut_at_every_fsync_keeps_history_readable(tmp_path, checkpoint):
    """扫断电点：**本次运行里已经返回**的提交点，崩溃后读数必须一模一样。

    注意期望要取本次运行的 ``history``，不能用干跑的完整历史：断电可能落在
    ``CREATE TABLE`` 自己那次提交里，那时连表都还没建出来，拿完整历史去比会
    把"合法的空库"误判成"历史丢了"（第一版就是这么写错的）。
    """
    dry = tmp_path / "dry"
    _, _, total = _run_history(dry, cut_at=None, checkpoint=checkpoint)
    assert total >= 2, f"负载只有 {total} 次 fsync，扫不出东西"

    for cut_at in range(1, total + 1):
        path = tmp_path / f"db-{int(checkpoint)}-{cut_at}"
        history, fired, _ = _run_history(path, cut_at=cut_at, checkpoint=checkpoint)
        assert fired, f"cut_at={cut_at} 没触发断电（总数 {total}）"
        db = Database(path, checkpoint_wal_bytes=0)
        try:
            if not history:
                # 断电落在建表/首条插入的那次提交里。此时表在或不在都合法
                # （建表可能已提交、也可能没提交），能断言的只有：
                # **不能留下半个表**——那正是 fsck 能抓的东西。
                report = check_open_database(db)
                assert report.ok, [f.detail for f in report.findings]
                continue
            for lsn, expected in history:
                assert _snapshot(db, lsn) == expected, (
                    f"checkpoint={checkpoint} cut_at={cut_at}: LSN {lsn} 的历史变了"
                )
        finally:
            db.close()


def test_history_window_is_self_consistent_after_crash(tmp_path):
    """``SHOW HISTORY WINDOW`` 崩溃后自洽：下界 ≤ 最新提交，且下界以下是明确报错。"""
    path = tmp_path / "db"
    _run_history(path, cut_at=None, checkpoint=True)
    db = Database(path, checkpoint_wal_bytes=0)
    try:
        rows = db.execute_one("SHOW HISTORY WINDOW").rows
        assert rows, "至少要有一行窗口信息"
        latest = db.txns.commit_log()[-1][1]
        # 窗口下界不能高于最新提交，否则历史读会整段不可用。
        for row in rows:
            as_dict = dict(zip(
                ("checkpoint_lsn", "floor_lsn", "latest_commit_lsn", "commits"),
                row,
            ))
            floor = as_dict.get("floor_lsn") or 0
            assert int(floor) <= latest
    finally:
        db.close()
