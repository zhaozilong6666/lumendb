"""回滚 UPDATE 之后掉电：物理状态必须能靠 WAL 撤销回来。

背景（审查报告 §38.1）：``heap.update()`` 写新版本时记了日志，但"给旧版本打
``xmax``"和"把根的 ``newest`` 指针改过去"这两步**只改内存页、不记日志**——
回滚靠进程内 undo 回调，恢复端没有任何记录可撤。掉电落在"UPDATE 的页已
落盘、回滚只改了内存"这个窗口时，磁盘上就是"新版本 + 根 newest 指向它"
的半提交状态：已提交的行对谁都不可见。

本用例把这个窗口做成确定性的：UPDATE 后 ``checkpoint()`` 把页和日志落盘，
ROLLBACK 只动内存，然后 ``detach``（模拟进程消失，不 flush）。没有修复时
重开库查不到这行；修复后（两步各补一条 UPDATE 日志）恢复端按条件 undo 撤
回 ``xmax``/``newest``，行回到更新前的值。

变异检查：删掉 heap.update() 里 ``_set_xmax`` 前的补日志 → 本用例红。
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from lumendb.engine.database import Database  # noqa: E402

from tests.crash.power_cut import PowerCutController, detach  # noqa: E402


@pytest.mark.parametrize("env", [False, True], ids=["default", "concurrent_dml"])
def test_rollback_update_survives_power_cut(tmp_path, env):
    path = tmp_path / "db"
    controller = PowerCutController(tmp_path)
    with controller:
        db = Database(str(path))
        try:
            db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
            db.execute_one("INSERT INTO t VALUES (1, 'old')")
            db.execute_one("BEGIN")
            db.execute_one("UPDATE t SET v = 'new' WHERE id = 1")
            # 把 UPDATE 的页写与日志真正落盘（断电前的新版本在盘上），
            # 之后 ROLLBACK 只改内存 + OS 缓存。
            db.checkpoint()
            db.execute_one("ROLLBACK")
        finally:
            detach(db, controller)  # 进程消失：绝不 flush

    db2 = Database(str(path))
    try:
        rows = db2.execute_one("SELECT v FROM t WHERE id = 1").rows
    finally:
        db2.close()
    assert rows == [("old",)], (
        f"回滚 UPDATE 后掉电，行丢了或值不对：{rows}——"
        "xmax/newest 两步没有日志，磁盘上的半提交状态撤不回来"
    )
