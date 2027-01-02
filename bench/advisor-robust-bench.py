"""自驱顾问鲁棒性基准（what-if / 早停 / 漂移 / 鲁棒画像 / 写账本）。

把 2027-01-02 夜间新增的自驱能力串成一条可复现流水线，实测数值写进
``bench/advisor-robust-bench.md``（不手写）：
1. ``SHOW INDEX BENEFIT`` what-if 净收益；
2. ``CAPTURE ... HOLDOUT BY TEMPLATE`` + ``TUNE ... VERIFY BUDGET TOLERANCE``；
3. ``SHOW WORKLOAD DRIFT`` 与 ``STRICT DRIFT`` 门控；
4. ``EXPLAIN ROBUST`` 选择率扰动遗憾比；
5. ``SHOW NDV CALIBRATION`` / 桶内四分位范围估计 / ``SHOW INDEX WRITE COST``。
"""

from __future__ import annotations

import json
import random
import sys
import tempfile
from pathlib import Path

from lumendb.engine.database import Database


def _explain_rows(db: Database, sql: str) -> float:
    text = " ".join(r[0] for r in db.execute_one("EXPLAIN " + sql).rows)
    return float(__import__("re").findall(r"rows≈(\d+)", text)[0])


def main() -> None:
    lines: list[str] = []
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        db = Database(root / "db")
        try:
            db.execute_one("CREATE TABLE t (id INT, v INT, c INT)")
            ids = list(range(4000))
            random.Random(7).shuffle(ids)
            for i in ids:
                db.execute_one(f"INSERT INTO t VALUES ({i}, {i % 50}, {i % 1000})")
            db.executor._workload_log.clear()

            train_sqls = (
                [f"SELECT * FROM t WHERE id = {i * 137 % 4000}" for i in range(30)]
                + [f"SELECT * FROM t WHERE v = {i * 7 % 50}" for i in range(6)]
                + [f"SELECT * FROM t WHERE c = {i * 31 % 1000}" for i in range(5)]
            )
            for sql in train_sqls:
                db.execute_one(sql)
            train, test = root / "train.jsonl", root / "test.jsonl"
            cap = db.execute_one(
                f"CAPTURE WORKLOAD TO '{train}' HOLDOUT '{test}' BY TEMPLATE"
            )
            lines.append(f"- CAPTURE: {cap.tag}")

            db.executor._workload.clear()
            for sql in train_sqls:
                db.execute_one(sql)
            db.execute_one("ANALYZE t")
            wl = root / "holdout.jsonl"
            wl.write_text(
                json.dumps({"sql": "SELECT * FROM t WHERE id = 1234"}) + "\n"
                + json.dumps({"sql": "SELECT * FROM t WHERE v = 7"}) + "\n",
                encoding="utf-8",
            )
            benefit = db.execute_one(f"SHOW INDEX BENEFIT FOR t USING '{wl}'")
            lines.append(f"- INDEX BENEFIT: {benefit.tag}")
            for row in benefit.rows[:3]:
                lines.append(
                    f"  - {row[1]}: score={row[2]}, read_gain={row[5]}, "
                    f"write_penalty={row[6]}, net={row[7]}, {row[8]}"
                )
            tune = db.execute_one(
                f"TUNE INDEXES FOR t VERIFY '{wl}' BUDGET 3 TOLERANCE 0.15"
            )
            lines.append(f"- TUNE VERIFY: {tune.tag}")
            lines.append(f"  - notice: {tune.notice or '(无)'}")
            writes = db.execute_one("SHOW INDEX WRITE COST FOR t")
            lines.append(f"- WRITE COST: {writes.tag}，{writes.rows}")

            stable = db.execute_one(f"SHOW WORKLOAD DRIFT USING '{train}'")
            lines.append(f"- DRIFT(稳定): {stable.tag}，JSD={stable.rows[0][2]}")
            for i in range(1, 41):
                db.execute_one(f"SELECT * FROM t WHERE v > {10 + i}")
            drift = db.execute_one(f"SHOW WORKLOAD DRIFT USING '{train}'")
            lines.append(f"- DRIFT(新模板): {drift.tag}，JSD={drift.rows[0][2]}")

            robust = db.execute_one(
                "EXPLAIN ROBUST SELECT * FROM t a JOIN t b ON a.v = b.v WHERE a.v = 7"
            )
            lines.append(f"- EXPLAIN ROBUST: {robust.tag}")

            # 重尾表：NDV 校准 + 桶内四分位
            db.execute_one("CREATE TABLE skew (x INT)")
            db.execute_one(
                "INSERT INTO skew VALUES "
                + ", ".join(["(3)"] * 1500 + [f"({i})" for i in range(10, 110)])
            )
            db.execute_one("ANALYZE skew")
            db.catalog.get_table("skew").column_stats["x"].n_distinct = 300
            db.execute_one("EXPLAIN ANALYZE SELECT x FROM skew GROUP BY x")
            cal = db.execute_one("SHOW NDV CALIBRATION FOR skew")
            lines.append(f"- NDV CALIBRATION: {cal.rows}")
            sql = "SELECT * FROM skew WHERE x BETWEEN 5 AND 6"
            nonuniform = _explain_rows(db, sql)
            db.catalog.get_table("skew").column_stats["x"].bucket_quantiles = []
            uniform = _explain_rows(db, sql)
            lines.append(
                f"- 桶内四分位范围估计: 实际 0 行，四分位 {nonuniform:.0f} 行，"
                f"均匀插值 {uniform:.0f} 行"
            )
        finally:
            db.close()

    report = (
        "# 自驱顾问鲁棒性基准（生成物）\n\n"
        "运行：`D:\\projects\\lumendb\\.venv\\Scripts\\python.exe bench/advisor-robust-bench.py`\n\n"
        "固定种子 7、4000 行、单次临时库，所有数值由脚本生成。\n\n"
        + "\n".join(lines)
        + "\n"
    ).replace(str(root), "<tmp>")
    out = Path(sys.argv[1]) if len(sys.argv) > 1 else (
        Path(__file__).parent / "advisor-robust-bench.md"
    )
    out.write_text(report, encoding="utf-8")
    print(report)


if __name__ == "__main__":
    main()
