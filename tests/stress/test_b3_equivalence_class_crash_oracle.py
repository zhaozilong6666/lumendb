"""B3 有界崩溃测试：按语义等价类枚举切点，而非盲目抽样 fsync。

文献依据：B3 (Bounded Black-box Crash testing, USENIX ATC'23) 的核心是把
崩溃点从 ad-hoc 抽样换成「按操作语义划分的等价类有界枚举」。
`test_bounded_crash_equivalence.py` 已对一段随机负载的每次 fsync 做
完整/撕裂两档穷举；本 oracle 的增量是把切点显式标注到语义边界上：

* 事务边界（自动提交末尾 / 显式 COMMIT / ROLLBACK）
* 组提交与 WAL 规则内部边界（单条语句内部的非末尾 fsync）
* 维护边界（VACUUM、CREATE INDEX、checkpoint）

并对每个等价类枚举 4 档撕裂比例（0.00 / 0.25 / 0.50 / 0.75），逐一核对
「恢复结果 == 已返回提交精确等式 + 结构不变量 + 恢复幂等」。相比无标注的
全 fsync 穷举，这里额外保证每一类边界都至少被击中一次，且覆盖更细的
1/4、3/4 撕裂片，防止某类边界在随机负载里根本没有出现。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from tests.crash.power_cut import PowerCutController, detach
from tests.stress.test_power_cut_fuzz import (
    _assert_structurally_sound,
    _read,
)

# (语义标签, SQL, 成功返回后对模型生效的变更)
# 变更元组：(kind, args)；None 表示不改逻辑行（DDL/维护/事务控制）。
STEPS: list[tuple[str, str, list[tuple[str, tuple]] | None]] = [
    ("setup_ddl", "CREATE TABLE p (id INT PRIMARY KEY, v TEXT)", None),
    ("setup_ddl", "CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p(id) ON DELETE CASCADE)", None),
    ("autocommit_dml", "INSERT INTO p VALUES (1, 'v1')", [("p_set", (1, "v1"))]),
    ("autocommit_dml", "INSERT INTO c VALUES (1, 1)", [("c_set", (1, 1))]),
    ("autocommit_dml", "INSERT INTO p VALUES (2, 'v2')", [("p_set", (2, "v2"))]),
    ("txn_dml", "BEGIN", None),
    ("txn_dml", "UPDATE p SET v = 'u1' WHERE id = 1", None),
    ("txn_dml", "INSERT INTO p VALUES (3, 'v3')", None),
    ("explicit_commit", "COMMIT", [("p_set", (1, "u1")), ("p_set", (3, "v3"))]),
    ("txn_dml", "BEGIN", None),
    ("txn_dml", "INSERT INTO p VALUES (4, 'v4')", None),
    ("rollback", "ROLLBACK", None),
    ("vacuum", "VACUUM p", None),
    ("ddl_index", "CREATE INDEX idx_p_v ON p (v)", None),
    ("autocommit_dml", "DELETE FROM c WHERE id = 1", [("c_del", (1,))]),
    ("txn_dml", "BEGIN", None),
    ("txn_dml", "INSERT INTO p VALUES (5, 'v5')", None),
    ("txn_dml", "INSERT INTO c VALUES (2, 5)", None),
    ("explicit_commit", "COMMIT", [("p_set", (5, "v5")), ("c_set", (2, 5))]),
]

FRACTIONS = (0.0, 0.25, 0.5, 0.75)

REQUIRED_CLASSES = (
    "setup_ddl", "intra_autocommit", "autocommit_commit",
    "explicit_commit", "rollback", "vacuum", "ddl_index", "checkpoint",
)


def _apply(model: dict, changes: list[tuple[str, tuple]]) -> None:
    for kind, args in changes:
        if kind == "p_set":
            model["p"][args[0]] = args[1]
        elif kind == "p_del":
            model["p"].pop(args[0], None)
        elif kind == "c_set":
            model["c"][args[0]] = args[1]
        elif kind == "c_del":
            model["c"].pop(args[0], None)


def _workload(path, cut_at: int | None, fraction: float):
    """执行固定负载；返回 (已返回提交的模型, 语义区间列表, 是否断电)。"""
    controller = PowerCutController(path, cut_at=cut_at, cut_fraction=fraction)
    model: dict = {"p": {}, "c": {}}
    spans: list[tuple[str, int, int]] = []
    db = None
    try:
        with controller:
            db = Database(path, pool_size=3)
            controller.fsyncs = 0
            for label, sql, changes in STEPS:
                before = controller.fsyncs
                db.execute_one(sql)
                spans.append((label, before + 1, controller.fsyncs))
                if changes:
                    _apply(model, changes)
            before = controller.fsyncs
            db.checkpoint()
            spans.append(("checkpoint", before + 1, controller.fsyncs))
    except BaseException:
        if not controller.dead:
            if db is not None:
                try:
                    db.close()
                except Exception:
                    pass
            raise
        if db is None:
            controller.crash()
        else:
            detach(db, controller)
        return model, spans, True, controller.fsyncs
    total = controller.fsyncs
    controller.uninstall()
    db.close()
    return model, spans, False, total


def _classify(spans: list[tuple[str, int, int]]) -> dict[str, list[int]]:
    """把每个 fsync 编号归入操作语义等价类。"""
    classes: dict[str, list[int]] = {}
    for label, start, end in spans:
        for point in range(start, end + 1):
            if label == "autocommit_dml":
                kind = "autocommit_commit" if point == end else "intra_autocommit"
            elif label == "explicit_commit":
                kind = "explicit_commit" if point == end else "intra_commit"
            elif label in ("setup_ddl", "txn_dml", "rollback", "vacuum",
                           "ddl_index", "checkpoint"):
                kind = label
            else:
                raise AssertionError(f"未知语义标签 {label!r}")
            classes.setdefault(kind, []).append(point)
    return classes


@pytest.fixture(scope="module")
def class_map(tmp_path_factory):
    """干跑一遍，拿到断电点编号与语义等价类的稳定映射。"""
    path = tmp_path_factory.mktemp("b3_dry")
    result = _workload(path, None, 0.0)
    model, spans, dead, total = result
    assert not dead
    assert total > 0
    classes = _classify(spans)
    for required in REQUIRED_CLASSES:
        assert classes.get(required), f"等价类 {required} 没有对应的 fsync 切点"
    return classes, total


@pytest.mark.parametrize("fraction", FRACTIONS)
def test_b3_equivalence_classes_exact_recovery(tmp_path, class_map, fraction):
    """每个等价类的每个切点 × 4 档撕裂，都精确等于已返回提交。"""
    classes, total = class_map
    for kind, points in classes.items():
        for cut_at in points:
            path = tmp_path / f"{kind}-{cut_at}-f{int(fraction * 100)}"
            model, _, dead, _ = _workload(path, cut_at, fraction)
            assert dead, f"{kind} cut_at={cut_at} 未触发断电（编号漂移）"
            expected = (model["p"], model["c"])
            actual = _read(path)
            assert actual == expected, (
                f"{kind} cut_at={cut_at}/{total} fraction={fraction}："
                f"实际={actual} 期望={expected}"
            )
            dangling = {cid: pid for cid, pid in actual[1].items() if pid not in actual[0]}
            assert not dangling, f"{kind} cut_at={cut_at}：悬空外键 {dangling}"
            _assert_structurally_sound(path)
            assert _read(path) == expected, f"{kind} cut_at={cut_at}：恢复不幂等"
