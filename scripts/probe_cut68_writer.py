#!/usr/bin/env python3
"""谁在断电后写了 page 3？记录每次 DiskManager.write_page(3) 的 pageLSN、线程与栈。"""

from __future__ import annotations

import sys
import tempfile
import threading
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from lumendb.storage import pager as pager_mod

WRITES: list[tuple[int, int, str, str]] = []
_orig_write = pager_mod.DiskManager.write_page


def _spy(self, page_id: int, data) -> None:
    lsn = int.from_bytes(bytes(data[24:32]), "little")
    if page_id == 3:
        WRITES.append(
            (
                page_id,
                lsn,
                threading.current_thread().name,
                "".join(traceback.format_stack(limit=10)),
            )
        )
    return _orig_write(self, page_id, data)


pager_mod.DiskManager.write_page = _spy

from lumendb.storage.wal_segments import SegmentedWAL  # noqa: E402
from tests.stress import test_power_cut_fuzz as fuzz  # noqa: E402


def main() -> int:
    root = Path(tempfile.mkdtemp(prefix="lumendb-writer-"))
    path = root / "cut68"
    WRITES.clear()
    model, fired, _ = fuzz._run_workload(path, 4, 68, 0.0)
    print(f"fired={fired} model.p={model.p}")

    wal = SegmentedWAL(path / "wal")
    wal_dir = path / "wal"
    print("wal dir files:", [(p.name, p.stat().st_size) for p in sorted(wal_dir.iterdir())])
    recs = list(wal.iter_records())
    print(f"durable WAL: {recs[0].lsn}..{recs[-1].lsn} n={len(recs)}")
    max_durable = max(r.lsn for r in recs)
    print(f"page3 writes: {len(WRITES)}")
    for i, (_pid, lsn, th, trace) in enumerate(WRITES):
        print(f"--- write #{i} pageLSN={lsn} thread={th} above_durable={lsn > max_durable}")
        if lsn > max_durable:
            print(trace)
    return 0


if __name__ == "__main__":
    sys.exit(main())