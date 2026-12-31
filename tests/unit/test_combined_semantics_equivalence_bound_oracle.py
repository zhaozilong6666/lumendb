"""Few Rows Tell Them Apart 有界等价判定 oracle（arXiv:2609.09978）。

验证五件事：
1. 论文 Example 1：DISTINCT 与 bag 投影在 2 元组角点上分歧，
   Thm 7 界 w=1、B=2 精确命中；
2. 安全等价改写在界内返回 equivalent=True（完备判定）；
3. 自连接多重性对在 Thm 7 界内被反例击破；
4. 片段外查询 fail-closed（equivalent=None，拒绝伪完备）；
5. 显式 schema 下未观察属性折叠（Lemma 9）同样给出正确判定。
"""

import pytest

from lumendb.plan.equiv_bound import (
    bounded_refute,
    multiset_width,
    padded_pair,
    parse_combined_query,
    witness_bound,
)

EXAMPLE_QA = "SELECT DISTINCT name FROM customer WHERE type = 'vip'"
EXAMPLE_QB = "SELECT name FROM customer WHERE type = 'vip'"


def test_example1_bound_and_two_tuple_witness(tmp_path):
    qa = parse_combined_query(EXAMPLE_QA)
    qb = parse_combined_query(EXAMPLE_QB)
    assert qa is not None and qb is not None
    pa, pb, _columns = padded_pair(qa, qb)
    assert multiset_width(pb) == 1 and multiset_width(pa) == 0
    w, total, per_rel = witness_bound(pa, pb)
    assert (w, total) == (1, 2)
    assert per_rel == {"customer": 2}
    res = bounded_refute(EXAMPLE_QA, EXAMPLE_QB, workdir=tmp_path)
    assert res.equivalent is False
    assert res.bound == 2 and res.checked == 3
    assert res.witness_family == "B"
    assert res.witness_db is not None and len(res.witness_db["customer"]) == 2


def test_equivalent_rewrites_certified_within_bound(tmp_path):
    pairs = [
        # 谓词交换
        (
            "SELECT DISTINCT name FROM customer WHERE type = 'vip' AND city = 'oslo'",
            "SELECT DISTINCT name FROM customer WHERE city = 'oslo' AND type = 'vip'",
        ),
        # 连接顺序交换（同一合取体）
        (
            "SELECT c.name FROM customer c JOIN orders o ON c.cid = o.cid",
            "SELECT c.name FROM orders o JOIN customer c ON o.cid = c.cid",
        ),
        # 恒等
        (EXAMPLE_QB, EXAMPLE_QB),
    ]
    for a, b in pairs:
        res = bounded_refute(a, b, workdir=tmp_path)
        assert res.equivalent is True, (a, b, res)
        assert res.reason is None and res.checked > 0
        assert res.bound is not None and res.checked <= 256


def test_self_join_multiplicity_pair_refuted_within_bound(tmp_path):
    qa = "SELECT x FROM r"
    qb = "SELECT a.x FROM r a JOIN r b ON a.x = b.x"
    res = bounded_refute(qa, qb, workdir=tmp_path)
    assert res.equivalent is False
    assert res.bound == 4  # w=1：b.x 统一到头变量 a.x，多重性来自折叠列
    assert res.witness_db is not None
    assert len(res.witness_db["r"]) <= 4  # Thm 7 每关系规模界


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT COUNT(*) FROM customer",
        "SELECT name FROM customer WHERE cid > 1",
        "SELECT name FROM customer LEFT JOIN orders o ON customer.cid = o.cid",
        "SELECT name FROM customer WHERE type = 'vip' OR city = 'oslo'",
        "SELECT name FROM customer LIMIT 1",
        "SELECT name FROM customer GROUP BY name",
        "SELECT name FROM (SELECT name FROM customer) d",
        "SELECT name FROM customer UNION SELECT name FROM orders",
        "SELECT * FROM customer",
    ],
)
def test_fail_closed_outside_fragment(tmp_path, sql):
    res = bounded_refute(sql, EXAMPLE_QB, workdir=tmp_path)
    assert res.equivalent is None
    assert res.reason == "fragment-unsupported"


def test_explicit_schema_collapses_unobserved_columns(tmp_path):
    res = bounded_refute(
        EXAMPLE_QA,
        EXAMPLE_QB,
        workdir=tmp_path,
        schema={"customer": ["cid", "name", "type", "email", "phone"]},
    )
    assert res.equivalent is False
    assert res.bound == 2
    assert res.witness_db is not None and len(res.witness_db["customer"]) == 2


def test_multiset_width_and_bound_sanity():
    qa = parse_combined_query(EXAMPLE_QA)
    qb = parse_combined_query(EXAMPLE_QB)
    assert qa is not None and qb is not None
    pa, pb, _columns = padded_pair(qa, qb)
    # 折叠列在 bag 查询里是多重集变量，DISTINCT 查询里是 set 变量
    assert pa.multiset == frozenset() and pb.multiset != frozenset()
    # 头变量不是多重集变量
    assert all(t not in pb.multiset for t in pb.head if isinstance(t, str))
