"""并发写入基准：串行 / 多会话 / 多会话 + concurrent_dml。

`docs/concurrency.md` 里那条"短事务吞吐还不优于默认模式"是临时探针得出的，没有
可复现脚本。这个基准把三种执行方式放在同一口径下（2000 行、每行一个自动提交事务，
`fsync` 提交 = 真实写入路径）：

* **serial**：单线程走 `Database.execute_one`（默认串行模式）；
* **sessions**：N 个线协议会话各占一个线程，各插互不相交的键区间
  （每个会话有自己的执行器，不经过 `Database._statement_lock`）；
* **sessions+concurrent_dml**：同上，但数据库开 `concurrent_dml=True`
  （行级逻辑 undo、按行/键锁、无全库写者锁）。

```bash
python -m bench.concurrent_dml --rows 2000 --threads 4 --repeat 1
```

输出每秒行数、墙钟时间与每线程 p50/p95 延迟。所有数字都由脚本实测，不手写。
"""

from __future__ import annotations

import argparse
import statistics
import sys
import tempfile
import threading
import time
from pathlib import Path

from lumendb.engine.database import Database
from lumendb.server.pgwire import PGWireServer, Session
from lumendb.sql.parser import parse_sql


def _prepare(root: Path) -> Path:
    path = root / "db"
    db = Database(path, checkpoint_wal_bytes=0)
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
    db.close()
    return path


def _insert_session(
    db: Database,
    server: PGWireServer,
    session: Session,
    keys: range,
    latencies: list[float],
) -> None:
    stmt = parse_sql("INSERT INTO t VALUES ($1, 'x')")[0]
    for key in keys:
        started = time.perf_counter()
        server._run_statement(session, stmt, [key])
        latencies.append(time.perf_counter() - started)


def run_serial(path: Path, rows: int, *, async_commit_ms: int = 0) -> dict:
    db = Database(path, checkpoint_wal_bytes=0,
                  async_commit_interval_ms=async_commit_ms)
    counter = _count_flushes(db)
    try:
        started = time.perf_counter()
        for key in range(rows):
            db.execute_one(f"INSERT INTO t VALUES ({key}, 'x')")
        elapsed = time.perf_counter() - started
    finally:
        db.close()
    return {
        "wall": elapsed,
        "rows": rows,
        "threads": 1,
        "latencies": [],
        "flushes": counter[0],
    }


def run_sessions(path: Path, rows: int, threads: int, *, concurrent_dml: bool) -> dict:
    db = Database(path, checkpoint_wal_bytes=0, concurrent_dml=concurrent_dml)
    counter = _count_flushes(db)
    server = PGWireServer(db)
    per_thread: list[list[float]] = [[] for _ in range(threads)]
    chunk = rows // threads

    def worker(index: int) -> None:
        session = Session(database=db)
        start = index * chunk
        end = rows if index == threads - 1 else start + chunk
        _insert_session(db, server, session, range(start, end), per_thread[index])

    threads_list = [
        threading.Thread(target=worker, args=(i,), name=f"bench-{i}")
        for i in range(threads)
    ]
    started = time.perf_counter()
    try:
        for thread in threads_list:
            thread.start()
        for thread in threads_list:
            thread.join()
    finally:
        elapsed = time.perf_counter() - started
        db.close()
    flat = [lat for chunk_lat in per_thread for lat in chunk_lat]
    return {
        "wall": elapsed,
        "rows": rows,
        "threads": threads,
        "latencies": flat,
        "flushes": counter[0],
    }


def _percentile(values: list[float], q: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, int(len(ordered) * q))
    return ordered[index] * 1000


def _count_flushes(db: Database) -> list[int]:
    """统计 ``wal.flush`` 次数：判据是"fsync 有没有被批量合并"。"""
    counter = [0]
    original = db.wal.flush

    def counting_flush():
        counter[0] += 1
        return original()

    db.wal.flush = counting_flush  # type: ignore[method-assign]
    return counter


def _report(name: str, result: dict) -> None:
    wall = result["wall"]
    rows = result["rows"]
    lat = result["latencies"]
    p50 = _percentile(lat, 0.5)
    p95 = _percentile(lat, 0.95)
    flushes = result.get("flushes")
    per_flush = ""
    if flushes:
        per_flush = f"  fsync={flushes}（{rows / flushes:.2f} 行/次）"
    print(
        f"{name:26s} rows={rows:5d} threads={result['threads']} "
        f"wall={wall:6.2f}s  {rows / wall:8.1f} 行/秒"
        + (f"  p50={p50:5.2f}ms p95={p95:5.2f}ms" if lat else "")
        + per_flush
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="并发写入基准（串行 vs 多会话）")
    parser.add_argument("--rows", type=int, default=2000)
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument(
        "--async-commit-ms", type=int, default=0,
        help="异步提交窗口（0=每次提交都 fsync；>0 只测这一档）",
    )
    args = parser.parse_args(argv)

    for round_index in range(args.repeat):
        print(f"--- round {round_index + 1}/{args.repeat} ---")
        with tempfile.TemporaryDirectory(prefix="bench-conc-") as tmp:
            root = Path(tmp)
            _report("serial（单线程）", run_serial(_prepare(root / "a"), args.rows))
        if args.async_commit_ms > 0:
            with tempfile.TemporaryDirectory(prefix="bench-conc-") as tmp:
                root = Path(tmp)
                _report(
                    f"serial+async({args.async_commit_ms}ms)",
                    run_serial(_prepare(root / "d"), args.rows,
                               async_commit_ms=args.async_commit_ms),
                )
        with tempfile.TemporaryDirectory(prefix="bench-conc-") as tmp:
            root = Path(tmp)
            _report(
                f"sessions（{args.threads} 线程）",
                run_sessions(_prepare(root / "b"), args.rows, args.threads,
                             concurrent_dml=False),
            )
        with tempfile.TemporaryDirectory(prefix="bench-conc-") as tmp:
            root = Path(tmp)
            _report(
                f"sessions+dml（{args.threads} 线程）",
                run_sessions(_prepare(root / "c"), args.rows, args.threads,
                             concurrent_dml=True),
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
