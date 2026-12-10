#!/usr/bin/env python3
"""扫 seed 4 的全部断电点：每个 (cut, fraction) 检查恢复后的行与外键。

用法：python scripts/sweep_seed4.py [seed]
"""

from __future__ import annotations

import sys
import tempfile
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tests.stress import test_power_cut_fuzz as fuzz  # noqa: E402


def main() -> int:
    seed = int(sys.argv[1]) if len(sys.argv) > 1 else 4
    root = Path(tempfile.mkdtemp(prefix=f"lumendb-sweep-s{seed}-"))
    total = fuzz._count_fsyncs(root / "count", seed)
    print(f"seed={seed} total_fsyncs={total}", flush=True)

    bad: list[tuple[int, float, str]] = []
    for cut_at in range(1, total + 1):
        for fraction in (0.0, 0.5):
            path = root / f"s{seed}-cut{cut_at}-f{int(fraction * 100)}"
            try:
                model, cut, _ = fuzz._run_workload(path, seed, cut_at, fraction)
                if not cut:
                    print(f"cut={cut_at} f={fraction}: NOT FIRED", flush=True)
                    continue
                p, c = fuzz._read(path)
                problems = []
                if p != model.p:
                    problems.append(f"p={p!r} model={model.p!r}")
                if c != model.c:
                    problems.append(f"c={c!r} model={model.c!r}")
                dangling = {cid: pid for cid, pid in c.items() if pid not in p}
                if dangling:
                    problems.append(f"dangling={dangling}")
                if problems:
                    msg = " | ".join(problems)
                    bad.append((cut_at, fraction, msg))
                    print(f"cut={cut_at} f={fraction}: BAD {msg}", flush=True)
                else:
                    print(f"cut={cut_at} f={fraction}: ok", flush=True)
            except Exception as exc:  # noqa: BLE001
                bad.append((cut_at, fraction, f"{type(exc).__name__}: {exc}"))
                print(f"cut={cut_at} f={fraction}: EXC {type(exc).__name__}: {exc}", flush=True)
                traceback.print_exc()

    print(f"\nBAD {len(bad)} / {total * 2}")
    for cut_at, fraction, msg in bad:
        print(f"  cut={cut_at} f={fraction}: {msg}")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())