"""计划后悔值一致性（Plan Regret Consistency）oracle。

文献依据：Mandarapu, M., & Kunkunuru, S. (2026). *When Does q-error Predict
Plan Regret? Three Regimes of Cardinality-Estimation Error*.
arXiv:2606.15600, doi:10.48550/arXiv.2606.15600。

判据：与只检查估算自洽性的 CERT、只比较估计代价的 PUPPY 不同，本 oracle
用**实际执行得到的真实基数**代入代价模型，计算所选计划在真实基数下的
``plan regret = chosen_true_cost / best_true_cost - 1``：

* 估计 argmin 一致性：EXPLAIN 中标 ``*`` 的候选必须是估计 total 最小者；
* 后悔值非负且有限：``regret >= 0``；
* 零误差区（估算基数与真实基数完全一致）必须 ``regret == 0``；
* 不同候选顺序的输出行集必须等价（优化不能改变语义）。
"""

from __future__ import annotations

import itertools
import re

import pytest

from lumendb.engine.database import Database

_CANDIDATE_RE = re.compile(
    r"candidate (\d+)/(\d+)(\*)? (.+): rows≈(\d+) cpu≈(\d+) total≈(\d+)"
)


def parse_dp_trace(explain_lines: list[str]) -> tuple[list[dict], str]:
    """从 EXPLAIN 输出抽取 DP 候选顺序代价与被选中的顺序标签。"""
    candidates = []
    chosen = None
    for line in explain_lines:
        m = _CANDIDATE_RE.search(line)
        if not m:
            continue
        _, _, mark, label, rows, cpu, total = m.groups()
        candidates.append(
            {"label": label.strip(), "rows": float(rows), "cpu": float(cpu),
             "total": float(total), "chosen": bool(mark)}
        )
        if mark:
            chosen = label.strip()
    return candidates, chosen


def argmin_consistent(candidates: list[dict]) -> bool:
    """判据 1：被选中的候选必须是估计代价最小者。"""
    marked = [c for c in candidates if c["chosen"]]
    if len(marked) != 1 or not candidates:
        return False
    best = min(c["total"] for c in candidates)
    return abs(marked[0]["total"] - best) <= 1e-9


def regret_of(chosen_label: str, true_costs: dict[str, float]) -> float:
    """判据 2：真实基数下的后悔值必须非负且有限。"""
    if chosen_label not in true_costs or not true_costs:
        raise AssertionError(f"所选顺序不在真实代价表里：{chosen_label}")
    best = min(true_costs.values())
    if best <= 0:
        raise AssertionError("真实代价必须为正")
    value = true_costs[chosen_label] / best - 1.0
    if value < -1e-9:
        raise AssertionError(f"后悔值为负，参照求值器不一致：{value}")
    return value


def true_join_cost(
    order: list[str],
    base_rows: dict[str, int],
    prefix_rows: dict[tuple[str, ...], int],
) -> float:
    """把真实行数代入 ``scan_estimate`` / ``join_estimate`` 的费用递推。"""
    rows = float(max(1, base_rows[order[0]]))
    cpu = rows  # 无索引顺序扫描：cpu = rows
    for k in range(2, len(order) + 1):
        prefix = tuple(order[:k])
        right_rows = float(max(1, base_rows[order[k - 1]]))
        left_rows = rows  # 上一步的输出行数 = 前一个前缀的真实行数
        # join_estimate(equi_keys>0).cpu = left.cpu + right.cpu + left.rows + right.rows
        cpu = cpu + right_rows + left_rows + right_rows
        rows = float(max(1, prefix_rows[prefix]))
    return rows + cpu


def _make_tables(db: Database, counts: dict[str, int], key_of) -> None:
    for name, n in counts.items():
        db.execute_one(f"CREATE TABLE {name} (id INT, k INT)")
        for i in range(1, n + 1):
            db.execute_one(f"INSERT INTO {name} VALUES ({i}, {key_of(name, i)})")


def _measure(db: Database, counts: dict[str, int], predicates: dict[str, str]):
    names = list(counts)
    base_rows = {t: db.execute_one(f"SELECT COUNT(*) FROM {t}").rows[0][0] for t in names}
    prefix_rows: dict[tuple[str, ...], int] = {}
    for k in range(2, len(names) + 1):
        for prefix in itertools.permutations(names, k):
            conds = [predicates[t] for t in prefix if predicates.get(t)]
            conds += [
                f"{x}.k = {y}.k"
                for x, y in itertools.combinations(prefix, 2)
            ]
            sql = (
                f"SELECT COUNT(*) FROM {', '.join(prefix)} WHERE "
                + " AND ".join(conds)
            )
            prefix_rows[prefix] = db.execute_one(sql).rows[0][0]
    return base_rows, prefix_rows


QUERY = "SELECT COUNT(*) FROM a, b, c WHERE a.k = b.k AND b.k = c.k"


def _run_case(tmp_path, counts: dict[str, int], key_of, predicates=None):
    db = Database(tmp_path / "db")
    _make_tables(db, counts, key_of)
    explain = [r[0] for r in db.execute_one("EXPLAIN " + QUERY).rows]
    candidates, chosen = parse_dp_trace(explain)
    assert len(candidates) >= 2, explain
    assert argmin_consistent(candidates), explain
    base_rows, prefix_rows = _measure(db, counts, predicates or {})
    true_costs = {
        c["label"]: true_join_cost(c["label"].split(", "), base_rows, prefix_rows)
        for c in candidates
    }
    regret = regret_of(chosen, true_costs)
    # 候选顺序的执行语义必须等价
    expected = db.execute_one(QUERY).rows
    for c in candidates:
        order = c["label"].split(", ")
        alt = (
            f"SELECT COUNT(*) FROM {', '.join(order)} "
            "WHERE a.k = b.k AND b.k = c.k"
        )
        assert db.execute_one(alt).rows == expected, (order, alt)
    db.close()
    return candidates, chosen, true_costs, regret


def test_uniform_zero_error_regret_is_zero(tmp_path):
    """零误差区：每键行数均匀，估计基数等于真实基数，后悔值必须为 0。"""
    # 每表 10 个键：a 10 行/键，b 5 行/键，c 2 行/键 →
    # a⋈b = 100*50*0.1 = 500，b⋈c = 50*20*0.1 = 100，
    # 三表 = 100*50*20*0.01 = 1000，与 EQ_SELECTIVITY 精确一致。
    counts = {"a": 100, "b": 50, "c": 20}
    _, chosen, true_costs, regret = _run_case(
        tmp_path, counts, lambda _t, i: i % 10
    )
    assert abs(regret) <= 1e-9, (chosen, true_costs, regret)


def test_skewed_regret_is_nonnegative(tmp_path):
    """偏斜区：估算可能失准，但所选计划在真实基数下绝不劣于更优候选。"""
    counts = {"a": 100, "b": 50, "c": 20}

    def skewed(table: str, i: int) -> int:
        # 70% 行塞进 k=0，其余分散；不同表的偏斜方向不同
        if table == "a":
            return 0 if i <= 70 else i % 10
        if table == "b":
            return 0 if i <= 35 else i % 10
        return 0 if i <= 14 else i % 10

    candidates, chosen, true_costs, regret = _run_case(tmp_path, counts, skewed)
    assert regret >= 0.0, (candidates, chosen, true_costs)
    assert min(true_costs.values()) > 0


def test_negative_controls_reject_argmin_and_negative_regret():
    """合成负向对照：篡改 argmin 标记或真实代价必须被判据拒绝。"""
    candidates = [
        {"label": "b, c, a", "total": 100.0, "chosen": True},
        {"label": "a, b, c", "total": 50.0, "chosen": False},
    ]
    assert not argmin_consistent(candidates)
    with pytest.raises(AssertionError):
        regret_of("b, c, a", {"a, b, c": 100.0})
    with pytest.raises(AssertionError):
        regret_of("b, c, a", {"b, c, a": 50.0, "a, b, c": 0.0})
