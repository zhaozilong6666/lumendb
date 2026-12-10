#!/usr/bin/env python3
"""seed 4 / cut=total 的恢复报告与 fsck 发现（修好后预期 clean）。"""

from __future__ import annotations

import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from lumendb.engine.database import Database  # noqa: E402
from lumendb.integrity import check_open_database  # noqa: E402
from tests.stress import test_power_cut_fuzz as fuzz  # noqa: E402


def main() -> int:
    root = Path(tempfile.mkdtemp(prefix="seed4-check-"))
    _, _, total = fuzz._run_workload(root / "dry", 4, None, 0.0)
    print("total", total)
    model, fired, _ = fuzz._run_workload(root / "crash", 4, total, 0.0)
    print("fired", fired, "model", model.p, model.c)
    db = Database(root / "crash")
    try:
        rep = db.recovery_report
        print(
            "scanned", rep.scanned, "undo_applied", rep.undo_applied,
            "undo_skipped", rep.undo_skipped, "losers", rep.losers,
        )
        print("skipped_detail", rep.undo_skipped_detail)
        print("p", db.execute_one("SELECT id, v FROM p").rows)
        print("c", db.execute_one("SELECT id, pid FROM c").rows)
        rep2 = check_open_database(db)
        print("ok", rep2.ok, "codes", [f.code for f in rep2.findings])
    finally:
        db.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())