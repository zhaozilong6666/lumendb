"""基准测试：给出可复现的数字，而不是"感觉很快"。

跑法：
    python -m bench.run

输出一张 Markdown 表格，直接贴进 README。所有数字都来自本机实测，
换机器会变；这也是为什么脚本本身要进仓库——别人能自己复现。
"""

from __future__ import annotations

import argparse
import random
import shutil
import statistics
import sys
import tempfile
import time
from pathlib import Path
from typing import Callable

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from lumendb.engine.database import Database


# 默认重复次数；CLI --repeat 可覆盖。多次运行取中位数，避免单次抖动。
REPEAT = 3


def timed(
    fn: Callable[[], None], *, repeat: int | None = None
) -> tuple[float, float]:
    """跑 repeat 次，返回 (最好成绩秒数, 中位数秒数)。"""
    if repeat is None:
        repeat = REPEAT
    samples = []
    for _ in range(repeat):
        start = time.perf_counter()
        fn()
        samples.append(time.perf_counter() - start)
    return min(samples), statistics.median(samples)


def fresh_db(root: Path, name: str) -> Database:
    path = root / name
    if path.exists():
        shutil.rmtree(path)
    return Database(path, pool_size=1024)


def bench_insert(root: Path, rows: int) -> dict:
    def run() -> None:
        db = fresh_db(root, "insert")
        db.execute_one("CREATE TABLE t (id INT, name VARCHAR(32), score INT)")
        batch = []
        for i in range(rows):
            batch.append(f"({i}, 'user{i}', {i % 100})")
            if len(batch) == 200:
                db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
                batch = []
        if batch:
            db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
        db.close()

    best, median = timed(run, repeat=REPEAT)
    return {
        "name": "批量插入（含主键索引维护）",
        "rows": rows,
        "seconds": best,
        "median_seconds": median,
        "per_sec": rows / best,
    }


def bench_insert_no_index(root: Path, rows: int) -> dict:
    def run() -> None:
        db = fresh_db(root, "insert_noidx")
        db.execute_one("CREATE TABLE t (id INT, name VARCHAR(32), score INT)")
        batch = []
        for i in range(rows):
            batch.append(f"({i}, 'user{i}', {i % 100})")
            if len(batch) == 200:
                db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
                batch = []
        if batch:
            db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
        db.close()

    best, median = timed(run, repeat=REPEAT)
    return {
        "name": "批量插入（无索引）",
        "rows": rows,
        "seconds": best,
        "median_seconds": median,
        "per_sec": rows / best,
    }


def _prepare_scan_db(root: Path, rows: int, name: str = "scan") -> Path:
    path = root / name
    if path.exists():
        shutil.rmtree(path)
    db = Database(path, pool_size=1024)
    db.execute_one("CREATE TABLE t (id INT, name VARCHAR(32), score INT)")
    batch = []
    for i in range(rows):
        batch.append(f"({i}, 'user{i}', {i % 100})")
        if len(batch) == 200:
            db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
            batch = []
    if batch:
        db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
    db.close()
    return path


def bench_scan(root: Path, rows: int) -> dict:
    # 打开一次，只给查询计时。此前每个 run() 都重开数据库，~0.3 s 的冷启动
    # 被摊进单次 COUNT 的耗时里，报出来的"吞吐"描述的是打开速度（见
    # bench_open 单独量的那一项）。
    path = _prepare_scan_db(root, rows)
    db = Database(path, pool_size=1024)
    ops = 20

    def run() -> None:
        for _ in range(ops):
            db.execute_one("SELECT COUNT(*) FROM t")

    try:
        best, median = timed(run)
    finally:
        db.close()
    per_op = best / ops
    return {
        "name": "全表扫描 COUNT(*)（每次，热缓存）",
        "rows": rows,
        "seconds": per_op,
        "median_seconds": median / ops,
        "per_sec": rows / per_op,
    }


def bench_point_lookup_index(root: Path, rows: int) -> dict:
    path = _prepare_scan_db(root, rows)
    # 索引回填单独做，不混进点查的耗时里
    builder = Database(path, pool_size=1024)
    builder.execute_one("CREATE INDEX idx_id ON t (id)")
    builder.close()
    probes = min(500, max(50, rows // 10))
    db = Database(path, pool_size=1024)
    random.seed(7)
    keys = [random.randrange(rows) for _ in range(probes)]

    def run() -> None:
        for key in keys:
            db.execute_one(f"SELECT name FROM t WHERE id = {key}")

    try:
        best, median = timed(run, repeat=REPEAT)
    finally:
        db.close()
    per_op = best / probes
    return {
        "name": f"索引点查（{probes} 次，每次）",
        "rows": probes,
        "seconds": per_op,
        "median_seconds": median / probes,
        "per_sec": 1 / per_op,
    }


def bench_point_lookup_scan(root: Path, rows: int) -> dict:
    path = _prepare_scan_db(root, rows)
    probes = min(50, max(10, rows // 100))
    db = Database(path, pool_size=1024)
    random.seed(7)
    keys = [random.randrange(rows) for _ in range(probes)]

    def run() -> None:
        for key in keys:
            db.execute_one(f"SELECT name FROM t WHERE id = {key}")

    try:
        best, median = timed(run, repeat=REPEAT)
    finally:
        db.close()
    per_op = best / probes
    return {
        "name": f"无索引点查（{probes} 次，全表扫描，每次）",
        "rows": probes,
        "seconds": per_op,
        "median_seconds": median / probes,
        "per_sec": 1 / per_op,
    }


def bench_update(root: Path, rows: int) -> dict:
    path = _prepare_scan_db(root, rows)
    updated = min(500, rows)

    def run() -> None:
        db = Database(path, pool_size=1024)
        db.execute_one(f"UPDATE t SET score = score + 1 WHERE id < {updated}")
        db.close()

    best, median = timed(run, repeat=REPEAT)
    return {
        "name": f"更新 {updated} 行",
        "rows": updated,
        "seconds": best,
        "median_seconds": median,
        "per_sec": updated / best,
    }


def bench_group_by(root: Path, rows: int) -> dict:
    path = _prepare_scan_db(root, rows)

    db = Database(path, pool_size=1024)
    ops = 10

    def run() -> None:
        for _ in range(ops):
            db.execute_one("SELECT score, COUNT(*), AVG(score) FROM t GROUP BY score")

    try:
        best, median = timed(run)
    finally:
        db.close()
    per_op = best / ops
    return {
        "name": "GROUP BY（100 个分组，每次）",
        "rows": rows,
        "seconds": per_op,
        "median_seconds": median / ops,
        "per_sec": rows / per_op,
    }


def bench_vacuum(root: Path, rows: int) -> dict:
    """先制造 500 个死版本，再单独计时 VACUUM 的压实成本。"""
    updated = min(500, rows)
    samples = []
    for _ in range(REPEAT):
        path = _prepare_scan_db(root, rows, name="vacuum")
        db = Database(path, pool_size=1024)
        db.execute_one(f"UPDATE t SET score = score + 1 WHERE id < {updated}")
        start = time.perf_counter()
        result = db.execute_one("VACUUM t")
        samples.append(time.perf_counter() - start)
        assert "rows kept" in result.tag
        db.close()
    best = min(samples)
    median = statistics.median(samples)
    return {
        "name": f"VACUUM 压实 {rows} 行（回收 {updated} 个死版本）",
        "rows": rows,
        "seconds": best,
        "median_seconds": median,
        "per_sec": rows / best,
    }


def bench_truncate(root: Path, rows: int) -> dict:
    samples = []
    for _ in range(REPEAT):
        path = _prepare_scan_db(root, rows, name="truncate")
        db = Database(path, pool_size=1024)
        start = time.perf_counter()
        result = db.execute_one("TRUNCATE TABLE t")
        samples.append(time.perf_counter() - start)
        assert result.affected == rows
        db.close()
    best = min(samples)
    median = statistics.median(samples)
    return {
        "name": f"TRUNCATE 清空 {rows} 行",
        "rows": rows,
        "seconds": best,
        "median_seconds": median,
        "per_sec": rows / best,
    }


def bench_range_index(root: Path, rows: int) -> dict:
    path = _prepare_scan_db(root, rows, name="range_idx")
    builder = Database(path, pool_size=1024)
    builder.execute_one("CREATE INDEX idx_score ON t (score)")
    builder.close()
    probes = min(100, max(20, rows // 40))

    db = Database(path, pool_size=1024)

    def run() -> None:
        for _ in range(probes):
            db.execute_one("SELECT COUNT(*) FROM t WHERE score >= 99")

    try:
        best, median = timed(run, repeat=REPEAT)
    finally:
        db.close()
    per_op = best / probes
    return {
        "name": f"索引范围查询（score >= 99，{probes} 次，每次）",
        "rows": probes,
        "seconds": per_op,
        "median_seconds": median / probes,
        "per_sec": 1 / per_op,
    }


def bench_range_scan(root: Path, rows: int) -> dict:
    path = _prepare_scan_db(root, rows, name="range_scan")
    probes = min(30, max(10, rows // 100))

    db = Database(path, pool_size=1024)

    def run() -> None:
        for _ in range(probes):
            db.execute_one("SELECT COUNT(*) FROM t WHERE score >= 99")

    try:
        best, median = timed(run, repeat=REPEAT)
    finally:
        db.close()
    per_op = best / probes
    return {
        "name": f"无索引范围查询（score >= 99，{probes} 次，全表扫描，每次）",
        "rows": probes,
        "seconds": per_op,
        "median_seconds": median / probes,
        "per_sec": 1 / per_op,
    }


def bench_fk_insert(root: Path, rows: int) -> dict:
    """子表每行都触发一次外键点查，父表已有唯一索引。"""
    parents = max(10, rows // 2)
    db = fresh_db(root, "fk_insert")
    db.execute_one("CREATE TABLE parent (id INT PRIMARY KEY)")
    db.execute_one(
        "CREATE TABLE child (id INT PRIMARY KEY, "
        "parent_id INT NOT NULL REFERENCES parent(id))"
    )
    batch = []
    for i in range(parents):
        batch.append(f"({i})")
        if len(batch) == 200:
            db.execute_one("INSERT INTO parent VALUES " + ", ".join(batch))
            batch = []
    if batch:
        db.execute_one("INSERT INTO parent VALUES " + ", ".join(batch))

    def run() -> None:
        db.execute_one("DELETE FROM child")
        batch = []
        for i in range(rows):
            batch.append(f"({i}, {i % parents})")
            if len(batch) == 200:
                db.execute_one("INSERT INTO child VALUES " + ", ".join(batch))
                batch = []
        if batch:
            db.execute_one("INSERT INTO child VALUES " + ", ".join(batch))

    best, median = timed(run, repeat=REPEAT)
    db.close()
    return {
        "name": "外键子表插入（每行唯一索引点查）",
        "rows": rows,
        "seconds": best,
        "median_seconds": median,
        "per_sec": rows / best,
    }


def bench_join(root: Path, rows: int) -> dict:
    customers = max(100, rows // 2)
    path = root / "join"
    if path.exists():
        shutil.rmtree(path)
    db = Database(path, pool_size=1024)
    db.execute_one("CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(32))")
    db.execute_one("CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT, amount INT)")
    batch = []
    for i in range(customers):
        batch.append(f"({i}, 'c{i}')")
        if len(batch) == 200:
            db.execute_one("INSERT INTO customers VALUES " + ", ".join(batch))
            batch = []
    if batch:
        db.execute_one("INSERT INTO customers VALUES " + ", ".join(batch))
    batch = []
    for i in range(rows):
        batch.append(f"({i}, {i % customers}, {i % 1000})")
        if len(batch) == 200:
            db.execute_one("INSERT INTO orders VALUES " + ", ".join(batch))
            batch = []
    if batch:
        db.execute_one("INSERT INTO orders VALUES " + ", ".join(batch))
    db.close()

    conn = Database(path, pool_size=1024)
    ops = 5

    def run() -> None:
        for _ in range(ops):
            conn.execute_one(
                "SELECT COUNT(*) FROM orders o JOIN customers c ON o.customer_id = c.id"
            )

    try:
        best, median = timed(run, repeat=REPEAT)
    finally:
        conn.close()
    per_op = best / ops
    return {
        "name": f"等值连接（{rows} 订单 × {customers} 客户，哈希，每次）",
        "rows": rows,
        "seconds": per_op,
        "median_seconds": median / ops,
        "per_sec": rows / per_op,
    }


def bench_open(root: Path, rows: int) -> dict:
    """冷启动：打开一个已有数据的库并做一次 COUNT。

    单独量这一项，是因为其余场景此前都把 ``Database(path)`` 放进了计时的
    ``run()`` 里——打开一次约 0.3 s，比单次点查贵两个数量级，于是"索引点查
    294 行/秒"这类数字描述的其实是冷启动，不是查询能力。现在读场景都改成
    "打开一次、重复查询"，冷启动成本在这里显式给出。
    """
    path = _prepare_scan_db(root, rows, name="open")

    def run() -> None:
        db = Database(path, pool_size=1024)
        db.execute_one("SELECT COUNT(*) FROM t")
        db.close()

    best, median = timed(run)
    return {
        "name": f"冷启动（打开 {rows} 行库 + 1 次 COUNT）",
        "rows": 1,
        "seconds": best,
        "median_seconds": median,
        "per_sec": 1 / best,
    }


def bench_zone_prune_scan(root: Path, rows: int) -> list[dict]:
    """页级 zone map 剪枝：同一范围查询在聚集序与乱序序上各跑一遍。

    聚集序下 ``id > 0.9N`` 的匹配行只落在最后几页，其余已封页被 zone
    map 剪掉；乱序序下几乎无页可剪。两行对照展示剪枝的真实收益。
    """
    results = []
    random.seed(11)
    for label, clustered in (("聚集", True), ("乱序", False)):
        path = root / f"zone_{label}"
        if path.exists():
            shutil.rmtree(path)
        db = Database(path, pool_size=1024)
        db.execute_one("CREATE TABLE t (id INT, name VARCHAR(32), score INT)")
        ids = range(rows) if clustered else random.sample(range(rows), rows)
        batch = []
        for i in ids:
            batch.append(f"({i}, 'user{i}', {i % 100})")
            if len(batch) == 200:
                db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
                batch = []
        if batch:
            db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
        db.close()
        db = Database(path, pool_size=1024)
        ops = 20
        hi = rows * 9 // 10

        def run() -> None:
            for _ in range(ops):
                db.execute_one(f"SELECT COUNT(*) FROM t WHERE id > {hi}")

        try:
            best, median = timed(run)
        finally:
            db.close()
        per_op = best / ops
        results.append(
            {
                "name": f"zone map 范围剪枝（{label}序，id > {hi}）",
                "rows": rows,
                "seconds": per_op,
                "median_seconds": median / ops,
                "per_sec": rows / per_op,
            }
        )
    return results


BENCHMARKS = [
    bench_insert,
    bench_insert_no_index,
    bench_scan,
    bench_group_by,
    bench_update,
    bench_vacuum,
    bench_truncate,
    bench_point_lookup_index,
    bench_point_lookup_scan,
    bench_range_index,
    bench_range_scan,
    bench_join,
    bench_open,
    bench_fk_insert,
    bench_zone_prune_scan,
]


def main() -> int:
    parser = argparse.ArgumentParser(description="LumenDB 基准测试")
    parser.add_argument("--rows", type=int, default=1000, help="基础数据量")
    parser.add_argument(
        "--repeat",
        type=int,
        default=3,
        help="每个场景重复次数（取最好成绩与中位数）",
    )
    parser.add_argument("--out", type=Path, default=None, help="输出 Markdown 文件")
    args = parser.parse_args()
    if args.repeat < 1:
        parser.error("--repeat 必须 >= 1")

    global REPEAT
    REPEAT = args.repeat

    with tempfile.TemporaryDirectory(prefix="lumendb-bench-") as tmp:
        root = Path(tmp)
        results = []
        for bench in BENCHMARKS:
            print(f"running {bench.__name__} ...", flush=True)
            result = bench(root, args.rows)
            if isinstance(result, list):
                results.extend(result)
            else:
                results.append(result)

    lines = [
        "| 场景 | 行数 | 最好 (s) | 中位 (s) | 吞吐 (行/秒) |",
        "|---|---:|---:|---:|---:|",
    ]
    for r in results:
        lines.append(
            f"| {r['name']} | {r['rows']} | {r['seconds']:.3f} | "
            f"{r['median_seconds']:.3f} | {r['per_sec']:.0f} |"
        )
    table = "\n".join(lines)
    print()
    print(table)

    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(table + "\n", encoding="utf-8")
        print(f"\n已写入 {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
