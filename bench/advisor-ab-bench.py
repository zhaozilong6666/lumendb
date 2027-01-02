"""自驱顾问 A/B 闭环基准（holdout → 代价门控 → capture/replay 实测）。

把本轮新增的五块能力串成一条可复现流水线：
1. ``CAPTURE WORKLOAD TO train HOLDOUT test`` 确定性划分训练/留出集；
2. ``TUNE INDEXES VERIFY test REPORT cost.jsonl`` 以只读留出集的绑定估计
   代价做确定性 A/B 门控，退化时自动回滚；
3. ``REPLAY WORKLOAD FROM test REPORT before`` / ``... BASELINE before``
   在调优前后实测逐条耗时并判改善/回归；
4. ``SHOW COLUMN PAIR STATISTICS`` 观测列对相关因子。
"""

from __future__ import annotations

import json
import random
import tempfile
from pathlib import Path

from lumendb.engine.database import Database


def main() -> None:
    rows = 20000
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        db = Database(root / "db")
        rng = random.Random(11)
        db.execute_one("CREATE TABLE t (id INT, v INT)")
        ids = list(range(rows))
        rng.shuffle(ids)
        for i in ids:
            db.execute_one(f"INSERT INTO t VALUES ({i}, {i})")
        db.executor._workload_log.clear()

        train_sqls = [
            f"SELECT * FROM t WHERE id = {i * 137 % rows}" for i in range(20)
        ] + [f"SELECT * FROM t WHERE v = {i * 71 % rows}" for i in range(20)]
        for sql in train_sqls:
            db.execute_one(sql)
        train, test = root / "train.jsonl", root / "test.jsonl"
        cap = db.execute_one(
            f"CAPTURE WORKLOAD TO '{train}' HOLDOUT '{test}'"
        )
        print(f"CAPTURE: {cap.tag}")

        before = root / "before.jsonl"
        after = root / "after.jsonl"
        cost = root / "cost.jsonl"
        pre = db.execute_one(f"REPLAY WORKLOAD FROM '{test}' REPORT '{before}'")
        print(f"REPLAY(before): {pre.tag}")

        # 训练集重建顾问信号（留出集不参与），全量 ANALYZE 采集列对统计
        db.executor._workload.clear()
        for sql in train_sqls:
            db.execute_one(sql)
        db.execute_one("ANALYZE t")
        tune = db.execute_one(
            f"TUNE INDEXES VERIFY '{test}' REPORT '{cost}'"
        )
        print(f"TUNE VERIFY: {tune.tag}")
        costs = [
            json.loads(line)
            for line in cost.read_text(encoding="utf-8").splitlines()
        ]
        print(
            "VERIFY 代价: "
            + ", ".join(
                f"{e['before_cost']:.1f}→{e['after_cost']:.1f}"
                for e in costs[:3]
            )
        )
        post = db.execute_one(
            f"REPLAY WORKLOAD FROM '{test}' BASELINE '{before}' REPORT '{after}'"
        )
        print(f"REPLAY(after): {post.tag}")
        pairs = db.execute_one("SHOW COLUMN PAIR STATISTICS")
        print(f"PAIR STATS: {pairs.tag} {pairs.rows[:3]}")
        db.close()


if __name__ == "__main__":
    main()
