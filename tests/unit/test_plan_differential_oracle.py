"""计划差分 oracle：索引路径 vs 纯顺序扫描，逐条对照执行结果。

已有 ``test_query_fuzz_oracle`` 用 Python 参照模型校验语义；本文件换一个
独立的差分轴：在完全相同的库/数据上，把 Binder 的 6 个索引路径识别器
全部关掉（强制 Scan + Filter），与正常索引路径对比查询结果与错误类型。

这样即便参照模型与实现共享同一处误解，只要索引路径与顺序路径的语义
出现分歧（残余 Filter 缺失、类型强制/NULL 三值逻辑不一致、顺序假设
错误等），就会被直接抓住。全部查询都带确定性 ORDER BY（以 id 破并），
无需归一化行序。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.plan.binder import Binder

INDEX_PATHS = (
    "_try_index_lookup",
    "_try_index_in",
    "_try_composite_lookup",
    "_try_index_range",
    "_try_composite_range",
    "_try_index_like",
)

QUERIES = [
    # lookup / IN / OR 等值 / 复合等值
    "SELECT id, a, b, s FROM t WHERE a = 3 ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE s = 'abc1' ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE a IN (1, 3, 5) ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE s IN ('abc1', 'abd', 'ABCD') ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE a = 20 OR a < 10 ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE a = 3 AND b = 2 ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE a = 3 AND s = 'abc1' ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE a = 3 AND b = 2 AND s = 'abc1' ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE a = 3 AND b > 1 ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE a = 3 AND a IS NOT NULL ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE a = NULL ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE s = 'ABC1' ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE a = '3' ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE a = 3.0 ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE a = 3.5 ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE a = 3.0 AND b = 2 ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE a > 3.5 AND a < 13.0 ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE a = TRUE ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE s = 'abc1' OR a = 3 ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE a IN (1, NULL, 3) ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE a NOT IN (1, 3) ORDER BY id",
    # range / BETWEEN / LIKE / NULL
    "SELECT id, a, b, s FROM t WHERE a > 3 ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE a >= 3 AND a < 13 ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE a BETWEEN 2 AND 8 ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE s > 'abc1' ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE s LIKE 'abc%' ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE s LIKE '%bc%' ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE s LIKE 'abc_' ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE a IS NULL ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE a IS NOT NULL AND b IS NULL ORDER BY id",
    "SELECT id, a, b, s FROM t WHERE NOT (a > 3 AND b < 5) ORDER BY id",
    # 顺序 / 去重 / 聚合 / 分组 / 窗口 / 限量
    "SELECT id, a, b, s FROM t WHERE a = 3 ORDER BY a ASC, id DESC",
    "SELECT id, a, b, s FROM t WHERE a IN (1, 3, 5) ORDER BY a DESC, id ASC",
    "SELECT id, a, b, s FROM t WHERE a > 3 ORDER BY a DESC, b ASC, id ASC LIMIT 7 OFFSET 2",
    "SELECT DISTINCT a, b FROM t WHERE a IN (1, 2, 3) ORDER BY a, b",
    "SELECT a, COUNT(*), SUM(b), MIN(b), MAX(b) FROM t WHERE a > 2 GROUP BY a ORDER BY a",
    "SELECT a, COUNT(*) FROM t WHERE s LIKE 'abc%' GROUP BY a HAVING COUNT(*) > 1 ORDER BY a",
    "SELECT id, a, ROW_NUMBER() OVER (ORDER BY a, id) FROM t WHERE a IN (1, 3) ORDER BY id",
    # JOIN / 子查询 / CTE / 集合运算
    "SELECT t.id, u.id FROM t JOIN t u ON t.a = u.a WHERE t.a = 3 AND u.b = 2 ORDER BY t.id, u.id",
    "SELECT t.id FROM t LEFT JOIN t u ON t.id = u.id WHERE u.a IS NULL ORDER BY t.id",
    "SELECT id FROM t WHERE a IN (SELECT a FROM t WHERE b = 2) ORDER BY id",
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t u WHERE u.a = t.a AND u.id <> t.id) ORDER BY id",
    "WITH c AS (SELECT id, a FROM t WHERE a > 3) SELECT id FROM c WHERE a < 13 ORDER BY id",
    "SELECT id FROM t WHERE a = 3 UNION ALL SELECT id FROM t WHERE a = 5 ORDER BY id",
    # 优化改写与索引岔路的组合（单开关差分重点覆盖）
    "SELECT DISTINCT a FROM t WHERE a IN (1, 3, 5) ORDER BY a DESC LIMIT 2",
    "SELECT a, COUNT(*) FROM t WHERE a IN (1, 3, 5) AND b IS NOT NULL GROUP BY a ORDER BY a DESC LIMIT 2",
    "SELECT a, COUNT(*) FROM t WHERE s LIKE 'abc%' GROUP BY a HAVING COUNT(*) > 1 ORDER BY a DESC LIMIT 1",
    "SELECT id, a, SUM(b) OVER (PARTITION BY a ORDER BY id) FROM t WHERE a > 2 ORDER BY id",
    "SELECT id FROM t WHERE a = 3 AND (b IS NULL OR b > 2) ORDER BY id",
    "SELECT id FROM t WHERE a = 3 OR a IS NULL ORDER BY id",
    "SELECT id FROM t WHERE NOT (a IN (1, 3) OR s = 'abc1') ORDER BY id",
    "SELECT id FROM t WHERE a BETWEEN 1 AND 5 AND s LIKE 'abc%' ORDER BY a DESC, id",
    "SELECT id FROM t WHERE a = 3.0 AND a = 3 ORDER BY id",
    "SELECT id FROM t WHERE (a, b) IN ((3, 2), (1, 2)) ORDER BY id",
]


@pytest.fixture(scope="module")
def dbs(tmp_path_factory):
    root = tmp_path_factory.mktemp("plan_diff_oracle")
    dbs = []
    for suffix in ("index", "seq"):
        db = Database(root / suffix)
        db.execute_one(
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, s TEXT)"
        )
        # 固定数据：含 NULL、重复、大小写、边界值、字符串形式的数字
        rows = [
            (1, 1, 2, "abc1"),
            (2, 3, 2, "abc1"),
            (3, 3, None, "abc2"),
            (4, 3, 3, "ABCD"),
            (5, 5, 1, "abd"),
            (6, 8, 5, None),
            (7, 13, 3, "abc9"),
            (8, 21, None, "bcd"),
            (9, 34, 1, "ab"),
            (10, 55, 2, "abc1"),
            (11, None, None, None),
            (12, None, 1, "abc1"),
            (13, 3, 1, "abc1"),
            (14, 2, 2, "abc1"),
            (15, 1, None, "ABD"),
        ]
        for r in rows:
            nulls = ", ".join("NULL" if v is None else repr(v) for v in r)
            db.execute_one("INSERT INTO t VALUES (" + nulls + ")")
        db.execute_one("CREATE INDEX ix_a ON t (a)")
        db.execute_one("CREATE INDEX ix_ab ON t (a, b)")
        db.execute_one("CREATE INDEX ix_s ON t (s)")
        db.execute_one("ANALYZE t")
        dbs.append(db)
    yield dbs
    for db in dbs:
        db.close()


def _run(db: Database, sql: str):
    try:
        return ("ok", [tuple(r) for r in db.execute_one(sql).rows])
    except Exception as exc:  # 错误类型与消息也纳入差分
        return ("err", type(exc).__name__, str(exc))


def _disable_index_paths(binder: Binder, names=INDEX_PATHS) -> None:
    for name in names:
        setattr(binder, name, lambda *args, **kwargs: None)


def test_index_paths_match_seq_scan(dbs, monkeypatch):
    """所有查询在索引路径与纯顺序扫描下必须给出一致结果或一致错误。"""
    db_index, db_seq = dbs
    # 只关掉顺序库的 Binder 实例（及其子查询新建的 Binder），索引库保持原样
    _disable_index_paths(db_seq.executor.binder)
    original_new_binder = db_seq.executor._new_binder

    def _new_seq_binder():
        binder = original_new_binder()
        _disable_index_paths(binder)
        return binder

    monkeypatch.setattr(db_seq.executor, "_new_binder", _new_seq_binder)

    failures = []
    plan_diffs = 0
    for sql in QUERIES:
        indexed_explain = _run(db_index, "EXPLAIN " + sql)
        seq_explain = _run(db_seq, "EXPLAIN " + sql)
        if indexed_explain != seq_explain:
            plan_diffs += 1
        left, right = _run(db_index, sql), _run(db_seq, sql)
        if left != right:
            failures.append((sql, left, right))
    assert plan_diffs >= 15, f"差分 oracle 失去区分度：仅 {plan_diffs} 条计划不同"
    assert not failures, "索引路径与顺序扫描结果不一致：\n" + "\n".join(
        f"{sql}\n  indexed={left}\n  seq={right}" for sql, left, right in failures
    )


def test_single_rewrite_toggle_matches_full_index_plan(dbs, monkeypatch):
    """逐项关闭 6 个索引识别器：每次只关一个，结果仍须与全开计划一致。

    全关/全开差分无法发现两个识别器互相掩护的错误（例如 A 修好了语义，
    B 却在同一形状下偷偷走了不同路径）。单开关差分把每条优化规则单独
    作为实验组，对应文献中的单项改写开关计划差分 oracle。
    """
    db_index, db_seq = dbs
    disabled = set(INDEX_PATHS)
    original_new_binder = db_seq.executor._new_binder

    def _new_seq_binder():
        binder = original_new_binder()
        _disable_index_paths(binder, disabled)
        return binder

    monkeypatch.setattr(db_seq.executor, "_new_binder", _new_seq_binder)
    _disable_index_paths(db_seq.executor.binder, disabled)

    for name in INDEX_PATHS:
        disabled = {name}
        _disable_index_paths(db_seq.executor.binder, disabled)
        failures = []
        plan_diffs = 0
        for sql in QUERIES:
            if _run(db_index, "EXPLAIN " + sql) != _run(db_seq, "EXPLAIN " + sql):
                plan_diffs += 1
            left, right = _run(db_index, sql), _run(db_seq, sql)
            if left != right:
                failures.append((sql, left, right))
        assert plan_diffs >= 1, f"单开关 {name} 未改变任何计划，失去区分度"
        assert not failures, f"单开关 {name} 与全开计划不一致：\n" + "\n".join(
            f"{sql}\n  full={left}\n  toggled={right}" for sql, left, right in failures
        )
