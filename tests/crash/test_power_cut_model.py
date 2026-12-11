"""掉电模型自身的不变量：断电之后 fsync 必须失败，绝不允许静默成功。

seed 4 的根因就在这里：``PowerCutController.fsync`` 在 ``dead`` 时静默
``return``，于是 abort/清理路径"成功"把 WAL 刷新，再把 pageLSN 指向已丢失
日志的数据页写进数据文件；恢复既 redo 不了也撤销不了，loser 的二次 undo
恰好命中 after image，把已提交版本从槽目录里截掉。

这些用例不碰引擎，只钉模型：``os.fsync`` 在掉电前后的行为必须和真实断电
一致（正常时成功、断电后每一次都失败、cut 点那次不返回）。
"""

from __future__ import annotations

import os

import pytest

from tests.crash.power_cut import PowerCut, PowerCutController


def _open_probe(tmp_path):
    return os.open(tmp_path / "fsync-probe", os.O_CREAT | os.O_WRONLY)


def test_fsync_succeeds_before_power_cut(tmp_path):
    controller = PowerCutController(tmp_path / "db")
    with controller:
        fd = _open_probe(tmp_path)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    assert not controller.dead


def test_cut_point_fsync_raises_instead_of_returning(tmp_path):
    controller = PowerCutController(tmp_path / "db", cut_at=2)
    with controller:
        fd = _open_probe(tmp_path)
        try:
            os.fsync(fd)  # 第 1 次：正常
            with pytest.raises(PowerCut):
                os.fsync(fd)  # 第 2 次：断电，不许返回
            assert controller.dead
        finally:
            os.close(fd)


def test_fsync_always_fails_after_power_cut(tmp_path):
    controller = PowerCutController(tmp_path / "db")
    with controller:
        fd = _open_probe(tmp_path)
        try:
            os.fsync(fd)
            controller.crash()  # 进程消失，但 Python 对象还活着
            # 第一次和第二次都必须失败：静默成功过一次，就足以把
            # pageLSN 指向丢失日志的数据页写进数据文件。
            with pytest.raises(PowerCut):
                os.fsync(fd)
            with pytest.raises(PowerCut):
                os.fsync(fd)
        finally:
            os.close(fd)