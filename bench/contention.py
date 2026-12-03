"""争用剖面：并发写到底卡在哪把锁上（以及 fsync 占了多少）。

`bench/concurrent_dml.py` 给出行/秒与"每 fsync 行数"，但答不出"剩下的时间花在哪"。
这里用**外部探针**回答（不改引擎代码）：

* `BufferPool._lock`：包装成计时代理，累计"被持有的秒数"与进入次数；
* `wal.flush`：累计 fsync 次数与秒数（组提交的收益直接体现在这里）；
* `txns.commit`：累计提交路径总时长（含 flush、含等待）；
* 其余 = 墙钟 − 上面三项，包含 Python 解释器、页 latch、GIL 与估算开销。

```bash
python -m bench.contention --rows 1200 --threads 4
```

读数方法：**占比**才是结论。`fsync` 占比高 → 杠杆是组提交窗口；`BufferPool._lock`
占比高 → 杠杆是拆缓冲池锁；`其余` 占比高 → 下一步该给页 latch 加探针。
"""

from __future__ import annotations

import argparse
import tempfile
import threading
import time
from pathlib import Path

from lumendb.engine.database import Database
from lumendb.server.pgwire import PGWireServer, Session
from lumendb.sql.parser import parse_sql


class TimedLock:
    """RLock 的计时代理：只统计持有时间与次数（不改语义）。"""

    def __init__(self, inner) -> None:
        self._inner = inner
        self.count = 0
        self.held = 0.0
        self._entered: dict[int, float] = {}

    def __enter__(self):
        stack = self._entered
        tid = threading.get_ident()
        self.count += 1
        stack[tid] = time.perf_counter()
        return self._inner.__enter__()

    def __exit__(self, *exc):
        tid = threading.get_ident()
        started = self._entered.pop(tid, None)
        if started is not None:
            self.held += time.perf_counter() - started
        return self._inner.__exit__(*exc)

    def acquire(self, *args, **kwargs):
        self.count += 1
        started = time.perf_counter()
        result = self._inner.acquire(*args, **kwargs)
        if result:
            self._entered[threading.get_ident()] = started
        return result

    def release(self):
        tid = threading.get_ident()
        started = self._entered.pop(tid, None)
        if started is not None:
            self.held += time.perf_counter() - started
        return self._inner.release()

    def __getattr__(self, item):
        return getattr(self._inner, item)


class Meter:
    def __init__(self) -> None:
        self.count = 0
        self.seconds = 0.0
        self.lock = threading.Lock()

    def add(self, seconds: float) -> None:
        with self.lock:
            self.count += 1
            self.seconds += seconds


def _wrap(db: Database) -> tuple[TimedLock, Meter, Meter]:
    pool_lock = TimedLock(db.bp._lock)
    db.bp._lock = pool_lock  # type: ignore[assignment]

    flush_meter = Meter()
    original_flush = db.wal.flush

    def timed_flush():
        started = time.perf_counter()
        try:
            return original_flush()
        finally:
            flush_meter.add(time.perf_counter() - started)

    db.wal.flush = timed_flush  # type: ignore[method-assign]

    commit_meter = Meter()
    original_commit = db.txns.commit

    def timed_commit(txn):
        started = time.perf_counter()
        try:
            return original_commit(txn)
        finally:
            commit_meter.add(time.perf_counter() - started)

    db.txns.commit = timed_commit  # type: ignore[method-assign]
    return pool_lock, flush_meter, commit_meter


def run(rows: int, threads: int, *, concurrent_dml: bool) -> dict:
    with tempfile.TemporaryDirectory(prefix="bench-contention-") as tmp:
        path = Path(tmp) / "db"
        db = Database(path, checkpoint_wal_bytes=0, concurrent_dml=concurrent_dml)
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        pool_lock, flush_meter, commit_meter = _wrap(db)
        server = PGWireServer(db)
        stmt = parse_sql("INSERT INTO t VALUES ($1, 'x')")[0]
        chunk = rows // threads

        def worker(index: int) -> None:
            session = Session(database=db)
            start = index * chunk
            end = rows if index == threads - 1 else start + chunk
            for key in range(start, end):
                server._run_statement(session, stmt, [key])

        workers = [threading.Thread(target=worker, args=(i,)) for i in range(threads)]
        started = time.perf_counter()
        try:
            for worker_thread in workers:
                worker_thread.start()
            for worker_thread in workers:
                worker_thread.join()
            wall = time.perf_counter() - started
        finally:
            db.close()
        return {
            "wall": wall,
            "rows": rows,
            "pool_held": pool_lock.held,
            "pool_count": pool_lock.count,
            "flush": flush_meter,
            "commit": commit_meter,
        }


def _report(name: str, result: dict) -> None:
    wall = result["wall"]
    rows = result["rows"]
    flush: Meter = result["flush"]
    commit: Meter = result["commit"]
    pool_held = result["pool_held"]
    other = max(0.0, wall - flush.seconds - pool_held)
    print(f"\n### {name}（{rows} 行 / {wall:.2f}s / {rows / wall:.1f} 行/秒）")
    print(f"| 项 | 累计 | 占墙钟 | 次数 |")
    print(f"|---|---:|---:|---:|")
    print(
        f"| fsync（wal.flush） | {flush.seconds:.2f}s | {flush.seconds / wall:.0%} |"
        f" {flush.count}（{rows / max(1, flush.count):.2f} 行/次） |"
    )
    print(
        f"| BufferPool._lock 持有 | {pool_held:.2f}s | {pool_held / wall:.0%} |"
        f" {result['pool_count']} |"
    )
    print(
        f"| txns.commit 全程 | {commit.seconds:.2f}s | {commit.seconds / wall:.0%} |"
        f" {commit.count} |"
    )
    print(f"| 其余（解释器/页 latch/GIL） | {other:.2f}s | {other / wall:.0%} | — |")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="并发写争用剖面")
    parser.add_argument("--rows", type=int, default=1200)
    parser.add_argument("--threads", type=int, default=4)
    args = parser.parse_args(argv)

    _report(
        "serial（单线程，默认模式）",
        run(args.rows, 1, concurrent_dml=False),
    )
    _report(
        f"sessions（{args.threads} 线程，默认模式）",
        run(args.rows, args.threads, concurrent_dml=False),
    )
    _report(
        f"sessions + concurrent_dml（{args.threads} 线程）",
        run(args.rows, args.threads, concurrent_dml=True),
    )
    print(
        "\n怎么读：`fsync` 占比高 → 杠杆是组提交窗口；"
        "`BufferPool._lock` 占比高 → 拆缓冲池锁；"
        "`其余` 占比高 → 下一步给页 latch 加探针。"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
