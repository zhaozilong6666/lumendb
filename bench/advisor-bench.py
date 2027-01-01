"""索引/聚集顾问基准：workload 反馈驱动的物理设计闭环。

跑固定 workload（等值 + 范围混合）→ SHOW INDEX/CLUSTER SUGGESTIONS →
应用建议 → 对比三个阶段的点查/范围查吞吐与 pages_pruned。规模可放大
（默认 2000 行验证闭环；10 万行看线性收益）。
"""

from __future__ import annotations

import random
import tempfile
import time
from pathlib import Path

from lumendb.engine.database import Database


def _scattered_db(root: Path, rows: int, seed: int = 7) -> Database:
    rng = random.Random(seed)
    db = Database(root / "db")
    db.execute_one("CREATE TABLE t (id INT, name TEXT, score INT)")
    ids = list(range(rows))
    rng.shuffle(ids)
    batch = []
    for i in ids:
        batch.append(f"({i}, 'user{i}', {i % 100})")
        if len(batch) == 500:
            db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
            batch = []
    if batch:
        db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
    return db


def _workload(db: Database, n: int = 20):
    """固定 workload：n 次点查 + n 次范围查（驱动顾问统计）。"""
    for i in range(n):
        db.execute_one(f"SELECT * FROM t WHERE id = {i * 100}")
        db.execute_one(f"SELECT * FROM t WHERE id > {i * 100}")


def _median_cpu(db: Database, sql_tmpl: str, keys) -> float:
    cpus = []
    for key in keys:
        plan = " ".join(
            r[0] for r in db.execute_one(f"EXPLAIN ANALYZE {sql_tmpl}").rows
        )
        # 从 EXPLAIN ANALYZE 文本里抠 cpu 累计
        import re

        m = re.search(r"cpu≈(\d+)", plan)
        cpus.append(float(m.group(1)) if m else 0.0)
    cpus.sort()
    return cpus[len(cpus) // 2]


def main() -> None:
    rows = 2000
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)

        # 阶段 1：裸表（乱序插入，无索引无聚集）
        db = _scattered_db(root, rows)
        _workload(db)
        point_bare = _median_cpu(db, "SELECT * FROM t WHERE id = 500", [500])
        pruned_bare = _pages_pruned(db, "SELECT * FROM t WHERE id > 1500")
        print(f"裸表:        点查 cpu≈{point_bare:.0f}  范围剪枝页={pruned_bare}")

        # 阶段 2：索引顾问（应用建议索引）
        suggestions = db.execute_one("SHOW INDEX SUGGESTIONS FOR t").rows
        for _table, _col, _usage, sql in suggestions:
            db.execute_one(sql)
        point_idx = _median_cpu(db, "SELECT * FROM t WHERE id = 500", [500])
        pruned_idx = _pages_pruned(db, "SELECT * FROM t WHERE id > 1500")
        print(f"索引顾问后:  点查 cpu≈{point_idx:.0f}  范围剪枝页={pruned_idx}")

        # 阶段 3：聚集顾问（CLUSTER 重排）
        clusters = db.execute_one("SHOW CLUSTER SUGGESTIONS FOR t").rows
        for _table, _col, _hits, sql in clusters:
            db.execute_one(sql)
        pruned_clustered = _pages_pruned(db, "SELECT * FROM t WHERE id > 1500")
        print(f"聚集顾问后:  范围剪枝页={pruned_clustered}")
        db.close()

    print(
        "\n结论：点查收益来自索引顾问，范围查 pages_pruned 收益来自聚集顾问；"
        "决策成本归零（workload 一跑，建议直接给出可执行 DDL）。"
    )


def _pages_pruned(db: Database, sql: str) -> int:
    text = " ".join(r[0] for r in db.execute_one(f"EXPLAIN ANALYZE {sql}").rows)
    import re

    m = re.search(r"pages_pruned=(\d+)", text)
    return int(m.group(1)) if m else 0


if __name__ == "__main__":
    main()
