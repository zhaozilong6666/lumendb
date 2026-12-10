"""seed 4 / cut=68 现场探针：谁提交了、谁没提交、WAL 里剩什么。

用法：python scripts/probe_seed4_wal.py
"""

from __future__ import annotations

import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tests.stress import test_power_cut_fuzz as fuzz
from lumendb.engine.database import Database
from lumendb.storage.wal import LogType


def _trace(path, seed, cut_at):
    """跑负载；execute_one 打日志（语句 + 事务 xid）。"""
    events: list[tuple[str, int]] = []
    orig = Database.execute_one

    def traced(self, sql, *a, **k):
        txn = self.txns.current
        xid = txn.xid if txn is not None else 0
        events.append((sql, xid))
        return orig(self, sql, *a, **k)

    Database.execute_one = traced
    try:
        model, fired, _ = fuzz._run_workload(path, seed, cut_at, 0.0)
    finally:
        Database.execute_one = orig
    return model, fired, events


def _dump_wal(path, focus_xids):
    db = Database(path)
    try:
        wal = db.wal
        records = wal.read_all()
        print(f"  WAL 记录总数={len(records)}")
        by_xid: dict[int, list] = {}
        for rec in records:
            by_xid.setdefault(rec.xid, []).append(rec)
        for xid in sorted(by_xid):
            if xid < min(focus_xids):
                continue
            marks = []
            for rec in by_xid[xid]:
                marks.append(f"{LogType(rec.rtype).name}@{rec.lsn}")
            has_commit = any(rec.rtype == LogType.COMMIT for rec in by_xid[xid])
            print(f"  xid={xid}: commit={'Y' if has_commit else 'N'} " + " ".join(marks))
    finally:
        db.close()


def main() -> int:
    seed, cut_at = 4, 68
    root = Path(tempfile.mkdtemp(prefix="lumendb-probe4-"))

    print("== 干跑（不断电）：语句序列 ==")
    model_dry, _, events = _trace(root / "dry", seed, None)
    for sql, xid in events:
        print(f"  xid={xid:<3} {sql[:70]}")

    print("\n== 断电 cut=68 ==")
    path = root / "cut68"
    model, fired, events2 = _trace(path, seed, cut_at)
    print(f"  断电触发={fired}")
    p, c = fuzz._read(path)
    print(f"  模型 p={model.p}")
    print(f"  实际 p={p}")

    print("\n== 存活 WAL（xid>=15）==")
    _dump_wal(path, focus_xids={15, 16, 17, 18, 19, 20, 21})
    return 0


if __name__ == "__main__":
    sys.exit(main())
