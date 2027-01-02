"""xBound 可证明连接基数下界 oracle（硬 ℓ₀ + 最小度界）。

文献依据：Stoian, M., Bang, T., Zhao, H., Camacho-Rodríguez, J., Tian, Y.,
Kipf, A. (2026). *The Case for Cardinality Lower Bounds*. arXiv:2601.13117。
`evidence.quote`: "xBound, the first theoretical framework for computing
provable join size lower bounds ... By clipping the optimizer's estimates
from below, xBound offers strict mathematical safety nets"。

判据：用全量 ANALYZE 得到的 (n_distinct, zonemap min/max, min_freq) 计算
严格下界，必须 ``<=`` 真实连接行数（可靠性）；抽样统计不提供保证，必须
保守返回 0；规划器在下裁剪后对极端低估的 q-error 必须有界改进。
"""

from __future__ import annotations

import random

import pytest

from lumendb.engine.database import Database
from lumendb.plan.cost import join_size_lower_bound

QUERY = "SELECT COUNT(*) FROM a, b, c WHERE a.k = b.k AND b.k = c.k"


def _collect_stats(db: Database, key: str = "k", tables: tuple[str, ...] = ("a", "b", "c")):
    return [
        db.catalog.get_table(t).column_stats[key]
        for t in tables
    ]


def _explain_rows(db: Database) -> tuple[list[str], float]:
    lines = [r[0] for r in db.execute_one("EXPLAIN " + QUERY).rows]
    for line in lines:
        if "HashJoin (INNER)" in line and "order=dp" in line:
            import re
            m = re.search(r"rows≈(\d+)", line)
            if m:
                return lines, float(m.group(1))
    return lines, 0.0


@pytest.mark.parametrize("seed", range(60))
def test_lower_bound_is_sound_over_random_overlaps(tmp_path, seed):
    """60 组随机重叠/偏斜数据：严格下界绝不能超过真实连接行数。"""
    rng = random.Random(9000 + seed)
    db = Database(tmp_path / "db")
    for t, n in (("a", rng.randint(10, 60)), ("b", rng.randint(10, 50)),
                 ("c", rng.randint(10, 40))):
        db.execute_one(f"CREATE TABLE {t}(id INT, k INT)")
        lo = rng.randint(0, 5)
        hi = lo + rng.randint(1, 12)
        for i in range(n):
            db.execute_one(f"INSERT INTO {t} VALUES ({i}, {rng.randint(lo, hi)})")
    db.execute_one("ANALYZE")
    lb = join_size_lower_bound(_collect_stats(db))
    actual = db.execute_one(QUERY).rows[0][0]
    assert lb <= actual, f"下界 {lb} > 真实连接行数 {actual} (seed={seed})"
    db.close()


def test_clipping_corrects_extreme_underestimation(tmp_path):
    """偏斜双键：默认估算严重低估，xBound 下界裁剪把 q-error 降到 1。"""
    db = Database(tmp_path / "db")
    for t, n in (("a", 100), ("b", 50), ("c", 20)):
        db.execute_one(f"CREATE TABLE {t}(id INT, k INT)")
        for i in range(n):
            db.execute_one(f"INSERT INTO {t} VALUES ({i}, {i % 2})")
    db.execute_one("ANALYZE")
    # 隔离 xBound：NDV 感知连接估计本身已消除此处的低估
    db.catalog._ndv_join_estimation = False
    lb = join_size_lower_bound(_collect_stats(db))
    actual = db.execute_one(QUERY).rows[0][0]
    lines, clipped = _explain_rows(db)
    # 默认 EQ_SELECTIVITY=0.1^2：100*50*20*0.01 = 1000，真实 25000
    assert lb == actual == 25000, (lb, actual)
    assert clipped == actual, lines
    assert any("xBound 下界裁剪" in ln for ln in lines), lines
    assert abs(clipped / actual - 1.0) == 0.0
    db.close()


def test_sampled_analyze_gives_conservative_zero_bound(tmp_path):
    """抽样 ANALYZE 不提供可证明下界，必须保守返回 0。"""
    db = Database(tmp_path / "db")
    for t, n in (("a", 100), ("b", 50), ("c", 20)):
        db.execute_one(f"CREATE TABLE {t}(id INT, k INT)")
        for i in range(n):
            db.execute_one(f"INSERT INTO {t} VALUES ({i}, {i % 2})")
    for t in ("a", "b", "c"):
        db.execute_one(f"ANALYZE {t} SAMPLE 10")
    assert db.catalog.get_table("a").stats_sample_rows == 10
    assert join_size_lower_bound(_collect_stats(db)) == 0
    db.close()


def test_negative_controls_tampered_stats_break_soundness(tmp_path):
    """合成负向对照：篡改 n_distinct / min_freq 会让下界越过真实值而被拒绝。"""
    from dataclasses import replace
    from lumendb.catalog.schema import ColumnStats

    db = Database(tmp_path / "db")
    for t, n in (("a", 20), ("b", 15), ("c", 10)):
        db.execute_one(f"CREATE TABLE {t}(id INT, k INT)")
        for i in range(n):
            db.execute_one(f"INSERT INTO {t} VALUES ({i}, {i % 5})")
    db.execute_one("ANALYZE")
    actual = db.execute_one(QUERY).rows[0][0]
    stats = _collect_stats(db)
    assert join_size_lower_bound(stats) <= actual
    tampered = [replace(s, n_distinct=s.n_distinct + 100) for s in stats]
    assert join_size_lower_bound(tampered) > actual
    tampered2 = [replace(s, min_freq=s.min_freq * 100) for s in stats]
    assert join_size_lower_bound(tampered2) > actual
    # 缺最小频次统计（抽样或旧统计格式）必须保守为 0
    assert join_size_lower_bound([replace(s, min_freq=0) for s in stats]) == 0
    db.close()


def test_rearrangement_lower_bound_soundness_fuzz(tmp_path):
    """60 组互补偏斜分布验证重排不等式下界 <= 真实连接行数。"""
    import random
    from dataclasses import replace

    rng = random.Random(20270101)
    for case in range(60):
        db = Database(tmp_path / f"fuzz{case}")
        keys = 6 + case % 5
        db.execute_one("CREATE TABLE a(id INT, k INT)")
        db.execute_one("CREATE TABLE b(id INT, k INT)")
        for k in range(keys):
            # 互补偏斜：a 高基数在前半，b 高基数在后半
            da = 1 + (rng.randrange(8) if k < keys // 2 else rng.randrange(1, 9))
            db_count = 1 + (rng.randrange(1, 9) if k < keys // 2 else rng.randrange(8))
            for i in range(da):
                db.execute_one(f"INSERT INTO a VALUES ({k * 20 + i}, {k})")
            for i in range(db_count):
                db.execute_one(f"INSERT INTO b VALUES ({k * 20 + i}, {k})")
        db.execute_one("ANALYZE")
        actual = db.execute_one(
            "SELECT COUNT(*) FROM a JOIN b ON a.k = b.k"
        ).rows[0][0]
        stats = _collect_stats(db, tables=("a", "b"))
        assert all(len(s.degree_prefix) > 0 for s in stats)
        lb = join_size_lower_bound(stats)
        assert lb <= actual, (case, lb, actual)
        old = join_size_lower_bound([replace(s, degree_prefix=[]) for s in stats])
        assert lb >= old
        db.close()


def test_rearrangement_beats_min_degree_bound(tmp_path):
    """互补偏斜下重排界严格优于 m·Πmin_freq 界。"""
    from dataclasses import replace

    db = Database(tmp_path / "db")
    db.execute_one("CREATE TABLE a(id INT, k INT)")
    db.execute_one("CREATE TABLE b(id INT, k INT)")
    # 8 个公共键：a 的度 [1]*4+[10]*4，b 反向 [10]*4+[1]*4
    for k in range(8):
        da = 1 if k < 4 else 10
        db_c = 10 if k < 4 else 1
        for i in range(da):
            db.execute_one(f"INSERT INTO a VALUES ({k * 20 + i}, {k})")
        for i in range(db_c):
            db.execute_one(f"INSERT INTO b VALUES ({k * 20 + i}, {k})")
    db.execute_one("ANALYZE")
    stats = _collect_stats(db, tables=("a", "b"))
    actual = db.execute_one("SELECT COUNT(*) FROM a JOIN b ON a.k = b.k").rows[0][0]
    old = join_size_lower_bound([
        replace(s, degree_prefix=[]) for s in stats
    ])
    new = join_size_lower_bound(stats)
    assert old == 8
    assert new == 4 * 1 * 10 + 4 * 10 * 1 == actual
    db.close()
