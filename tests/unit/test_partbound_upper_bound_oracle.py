"""PartBound 共享分区上界与 xBound 下界夹逼 oracle（arXiv:2612.45119）。"""

import math
import random
from dataclasses import replace

import pytest

from lumendb.engine.database import Database
from lumendb.plan.cost import join_size_lower_bound, partbound_join_upper_bound


def _stats(db: Database, tables: tuple[str, ...], key: str = "k"):
    return [db.catalog.get_table(t).column_stats[key] for t in tables]


def test_partbound_upper_bound_soundness_fuzz(tmp_path):
    """60 组错位热点键：下界 <= 真实连接行数 <= 上界，且上界紧于朴素界。"""
    rng = random.Random(20270102)
    for case in range(60):
        db = Database(tmp_path / f"pb{case}")
        n_tables = 2 + case % 3
        keys = 12 + case % 8
        tables = [f"t{i}" for i in range(n_tables)]
        for t in tables:
            db.execute_one(f"CREATE TABLE {t}(id INT, k INT)")
        counts = {t: {} for t in tables}
        for k in range(keys):
            for t in tables:
                # 热点键在不同表错位分布，制造排序度序列丢失的身份信息
                hot = rng.random() < 0.25
                d = 1 + (rng.randrange(8, 16) if hot else rng.randrange(3))
                counts[t][k] = d
                for i in range(d):
                    db.execute_one(f"INSERT INTO {t} VALUES ({k * 100 + i}, {k})")
        db.execute_one("ANALYZE")
        from_clause = ", ".join(tables)
        where = " AND ".join(f"{tables[0]}.k = {t}.k" for t in tables[1:])
        actual = db.execute_one(
            f"SELECT COUNT(*) FROM {from_clause} WHERE {where}"
        ).rows[0][0]
        stats = _stats(db, tuple(tables))
        lb = join_size_lower_bound(stats, integer_keys=True)
        ub = partbound_join_upper_bound(stats, integer_keys=True)
        assert ub is not None
        assert lb <= actual <= ub, (case, lb, actual, ub)
        assert all(len(s.part_groups) == 8 for s in stats)
        # 朴素全局 Cauchy × ℓ∞ 界（不分共享组）
        g0, g1 = stats[0], stats[1]
        global_l2_1 = sum(g[1] for g in g0.part_groups)
        global_l2_2 = sum(g[1] for g in g1.part_groups)
        global_max = 1
        for s in stats[2:]:
            global_max *= max(g[2] for g in s.part_groups)
        root = math.isqrt(global_l2_1 * global_l2_2)
        loose = (root + (1 if root * root < global_l2_1 * global_l2_2 else 0)) * global_max
        assert ub <= loose, (case, ub, loose)
        db.close()


def test_partbound_clips_explain_overestimate(tmp_path):
    """共享分区上界把偏斜高估夹逼到真实值附近并在 EXPLAIN 标注。"""
    db = Database(tmp_path / "db")
    for t in ("a", "b", "c"):
        db.execute_one(f"CREATE TABLE {t}(id INT, k INT)")
    for k in range(16):
        da = 20 if k % 8 == 0 else 1
        dbc = 20 if k % 8 == 4 else 1
        dt = 20 if k % 8 == 2 else 1
        for i in range(da):
            db.execute_one(f"INSERT INTO a VALUES ({k * 100 + i}, {k})")
        for i in range(dbc):
            db.execute_one(f"INSERT INTO b VALUES ({k * 100 + i}, {k})")
        for i in range(dt):
            db.execute_one(f"INSERT INTO c VALUES ({k * 100 + i}, {k})")
    db.execute_one("ANALYZE")
    q = "SELECT COUNT(*) FROM a, b, c WHERE a.k = b.k AND b.k = c.k"
    actual = db.execute_one(q).rows[0][0]
    explain = "\n".join(r[0] for r in db.execute_one("EXPLAIN " + q).rows)
    stats = _stats(db, ("a", "b", "c"))
    ub = partbound_join_upper_bound(stats)
    assert ub is not None and actual <= ub
    assert "PartBound 上界裁剪" in explain
    db.close()


def test_partbound_sampled_and_tampered_stats(tmp_path):
    """抽样统计保守返回 None；篡改组 ℓ₂² 必须被判据检出。"""
    db = Database(tmp_path / "db")
    for t in ("a", "b"):
        db.execute_one(f"CREATE TABLE {t}(id INT, k INT)")
        for k in range(8):
            d = 10 if k == 0 else 1
            for i in range(d):
                db.execute_one(f"INSERT INTO {t} VALUES ({k * 100 + i}, {k})")
    db.execute_one("ANALYZE")
    stats = _stats(db, ("a", "b"))
    actual = db.execute_one("SELECT COUNT(*) FROM a, b WHERE a.k = b.k").rows[0][0]
    assert partbound_join_upper_bound(stats) >= actual
    tampered = [
        replace(s, part_groups=[
            [g[0], 0 if i == 0 else g[1], g[2]] for i, g in enumerate(s.part_groups)
        ])
        for s in stats
    ]
    assert partbound_join_upper_bound(tampered) < actual
    for t in ("a", "b"):
        db.execute_one(f"ANALYZE {t} SAMPLE 2")
    assert partbound_join_upper_bound(_stats(db, ("a", "b"))) is None
    db.close()
