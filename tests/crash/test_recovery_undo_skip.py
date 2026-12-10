"""条件 undo 的**跳过**分支必须留证据。

恢复阶段撤销 loser 时有一条安全条件：只有页面上仍是本记录的 after image 才写回
before image，否则跳过——因为同一字节区间可能已经被更高 LSN 的已提交事务改写，
硬写会把赢家的数据抹掉（这条判断是对的，有实测依据）。

问题在于**跳过是完全静默的**。跳过意味着"loser 的这处改动没有被撤销"，之后只能
靠 xmin/xmax 可见性把它挡掉；一旦同时有 VACUUM 把旧版本收走，整行就不可达
（这正是"掉电后已提交行消失"的候选机制之一）。所以至少要能看见它发生了。

这条用例手工制造"after image 已被覆盖"的现场，要求 `RecoveryReport` 记下跳过。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.storage.wal import LogType, decode_page_update

from tests.crash.power_cut import detach, PowerCutController


def _prepare(path) -> None:
    db = Database(path)
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
    db.execute_one("INSERT INTO t VALUES (1, 'old')")
    db.close()


def test_conditional_undo_skip_is_reported(tmp_path):
    path = tmp_path / "db"
    _prepare(path)

    controller = PowerCutController(path)
    db = Database(path)
    try:
        db.execute_one("BEGIN")
        db.execute_one("UPDATE t SET v = 'loser-value' WHERE id = 1")
        # 让 BEGIN/UPDATE 记录落盘：恢复才看得见这个 loser
        db.wal.flush()
        # 让 after image 也落盘：否则页面本来就是旧的，比较会"相等"而走不到跳过
        db.bp.flush_all()

        # 找到这条 UPDATE 记录作用的 (page, offset)，把它在磁盘上改成别的字节，
        # 模拟"同一区间被更高 LSN 的已提交事务改写"。
        target = None
        for record in db.wal.read_all():
            if record.rtype != LogType.UPDATE:
                continue
            page_id, offset, old, new = decode_page_update(record.payload)
            if old and new and new != old:
                target = (page_id, offset, old, new)
        assert target is not None, "没找到可用的页更新记录"
        page_id, offset, _old, new = target

        raw = bytearray(db.disk.read_page(page_id))
        raw[offset : offset + len(new)] = bytes([0xAB]) * len(new)
        db.disk.write_page(page_id, raw)
        db.disk.sync()
    finally:
        detach(db, controller)

    recovered = Database(path)
    try:
        report = recovered.recovery_report
        assert report.undo_skipped >= 1, (
            f"条件 undo 被跳过却没有记账：{report.summary()}"
        )
        assert report.undo_skipped_detail, "跳过明细为空"
        assert "跳过 undo" in report.summary()
        # 页里那行仍然要能读（跳过 undo 不该让读者看到 loser 的值）
        rows = recovered.execute_one("SELECT id, v FROM t").rows
        assert rows == [(1, "old")], rows
    finally:
        recovered.close()


def test_no_skip_when_page_still_matches(tmp_path):
    """对照：页面没被改写时不该记跳过（否则计数会变噪声）。"""
    path = tmp_path / "db"
    _prepare(path)

    controller = PowerCutController(path)
    db = Database(path)
    try:
        db.execute_one("BEGIN")
        db.execute_one("UPDATE t SET v = 'loser-value' WHERE id = 1")
        db.wal.flush()
        db.bp.flush_all()
    finally:
        detach(db, controller)

    recovered = Database(path)
    try:
        assert recovered.recovery_report.undo_skipped == 0, (
            recovered.recovery_report.summary()
        )
        assert recovered.recovery_report.undo_applied >= 1
        assert recovered.execute_one("SELECT id, v FROM t").rows == [(1, "old")]
    finally:
        recovered.close()


def test_fsck_names_the_row_when_undo_was_skipped(tmp_path):
    """两个仪器串起来：恢复报告说"跳过 undo"，fsck 要能**指名**受损的行。

    实测历史：修复前 seed 5/cut 24 掉电后 ``SELECT`` 少一行、fsck 却报"干净"——
    loser 的 undo 被条件 undo 跳过，旧版本又已被回收，这条逻辑行既不可见、
    也没有 prev 可回退，而当时的检查项里没有一条能描述这种状态。

    修复（``recovery`` 撤销时剥掉 pageLSN 再比较）之后 undo 不再被跳过，
    那个现场整体消失；剩下能稳定复现的跳过现场是 seed 4/cut 68——丢已提交行、
    fsck 报 ``fk.dangling``。这条用例改钉后者：**跳过必须留证据，fsck 不能装干净**。
    """
    from tests.stress import test_power_cut_fuzz as fuzz
    from lumendb.engine.database import Database as DB
    from lumendb.integrity import check_open_database

    _, _, total = fuzz._run_workload(tmp_path / "dry", 4, None, 0.0)
    path = tmp_path / "crash"
    _model, fired, _ = fuzz._run_workload(path, 4, total, 0.0)
    assert fired, "这个种子/断电点应当触发断电"

    db = DB(path)
    try:
        assert db.recovery_report.undo_skipped >= 1, db.recovery_report.summary()
        report = check_open_database(db)
        codes = {f.code for f in report.findings}
        assert "fk.dangling" in codes, [f.code for f in report.findings]
    finally:
        db.close()
