"""查询反馈选择率收益基准（Bespoke-Card 式：观测 vs 均匀假设）。

重尾分布表（90% 行 id=1）：ANALYZE 的均匀假设把点查估计压到 ~190 行，
实际 900 行。EXPLAIN ANALYZE 观测一次后，反馈模型把估计抬到贴近实际。
基准量：EXPLAIN 的 Filter 估计行数 vs 实际行数的相对误差。
"""

from __future__ import annotations

import tempfile
from pathlib import Path

from lumendb.engine.database import Database


def _skewed_db(root: Path) -> Database:
    db = Database(root / "db")
    db.execute_one("CREATE TABLE t (id INT)")
    rows = ["(1)"] * 900 + [f"({i})" for i in range(2, 1002)]
    batch = []
    for r in rows:
        batch.append(r)
        if len(batch) == 200:
            db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
            batch = []
    if batch:
        db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
    return db


def _filter_estimate(db: Database) -> int:
    for row in db.execute_one("EXPLAIN SELECT * FROM t WHERE id = 1").rows:
        if "rows≈" in row[0] and "Filter" in row[0]:
            return int(row[0].split("rows≈")[1].split()[0])
    return -1


def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        db = _skewed_db(root)
        actual = 900  # 重尾分布里 id=1 的真实行数
        est_uniform = _filter_estimate(db)
        err_uniform = abs(est_uniform - actual) / actual
        db.execute_one("EXPLAIN ANALYZE SELECT * FROM t WHERE id = 1")
        est_feedback = _filter_estimate(db)
        err_feedback = abs(est_feedback - actual) / actual
        db.close()

    print(f"实际行数:        {actual}")
    print(f"均匀假设估计:    {est_uniform}  相对误差 {err_uniform:.0%}")
    print(f"反馈模型估计:    {est_feedback}  相对误差 {err_feedback:.0%}")
    print(
        f"\n结论：一次 EXPLAIN ANALYZE 观测把点查估计误差从 {err_uniform:.0%}"
        f" 压到 {err_feedback:.0%}（Bespoke-Card 式：workload 已知时"
        "通用统计不该是唯一起点）。"
    )


if __name__ == "__main__":
    main()
