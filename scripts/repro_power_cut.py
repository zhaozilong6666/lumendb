#!/usr/bin/env python3
"""一键重放掉电模糊测试里某个种子/断电点的现场。

`tests/stress/test_power_cut_fuzz.py` 里 `KNOWN_BAD_SEEDS` 标出的种子（带 VACUUM
的负载在掉电后丢已提交行）需要能一条命令重放，否则下一个接手的人得先读懂那套
夹具。这个脚本就是给那种场景用的：

```bash
python scripts/repro_power_cut.py --seed 4            # 自动扫所有断电点，报第一个不一致
python scripts/repro_power_cut.py --seed 4 --cut 68   # 复现指定的断电点
python scripts/repro_power_cut.py --seed 4 --pages    # 额外打印堆页链与槽位状态
```

输出包含：模型（已返回语句的效果）、恢复后的实际内容、fsck 的发现，以及
（`--pages` 时）根页的类型/`pageLSN`/槽位/页链——够判断"行是被删了、被搬走了，
还是页被回收了"。

退出码：0 = 一致；1 = 发现不一致；2 = 参数/环境问题。
"""

from __future__ import annotations

import argparse
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _describe_pages(db) -> list[str]:
    from lumendb.storage.page import Page

    lines = []
    try:
        table = db.catalog.get_table("p")
    except Exception as exc:
        return [f"  读不到表 p：{type(exc).__name__}: {exc}"]
    lines.append(
        f"  p.root_page={table.root_page} num_pages={db.disk.num_pages} "
        f"free={db.disk.meta.free_page_ids()[:8]} next_page={db.disk.meta.next_page}"
    )
    seen: list[int] = []
    current = table.root_page
    while current != 0xFFFFFFFF and current not in seen and len(seen) < 20:
        seen.append(current)
        raw = db.disk.read_page(current)
        page = Page(current, raw)
        lines.append(
            f"    page {current}: type={page.page_type} slots="
            f"{int.from_bytes(raw[2:4], 'little')} next={page.next_page} "
            f"pageLSN={page.page_lsn} data_end={int.from_bytes(raw[4:6], 'little')}"
        )
        current = page.next_page
    lines.append(f"  页链：{seen}")

    # 逐个槽位的记录头：判断"行是被删了(MVCC)、被搬走了，还是版本链断了"。
    from lumendb.storage.heap import HeapFile

    heap = HeapFile(db.bp, table, db.txns)
    for slot in range(8):
        try:
            got = heap._read_rid((table.root_page, slot))
        except Exception:
            got = None
        if got is None:
            continue
        _page, record = got
        header = record.header
        lines.append(
            f"    slot {slot}: values={record.values} xmin={header.xmin} "
            f"xmax={header.xmax} flags={header.flags} "
            f"prev=({header.prev_page},{header.prev_slot})"
        )
    return lines


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="重放掉电模糊测试的现场")
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--cut", type=int, default=None, help="断电点（1 起的 fsync 序号）")
    parser.add_argument("--pages", action="store_true", help="额外打印堆页链与槽位状态")
    args = parser.parse_args(argv)

    from tests.stress import test_power_cut_fuzz as fuzz
    from lumendb.engine.database import Database
    from lumendb.integrity import check_open_database

    root = Path(tempfile.mkdtemp(prefix="lumendb-repro-"))
    _, _, total = fuzz._run_workload(root / "dry", args.seed, None, 0.0)
    print(f"seed={args.seed} 总 fsync 次数={total}")

    cuts = [args.cut] if args.cut is not None else list(range(1, total + 1))
    failures = 0
    for cut in cuts:
        path = root / f"cut{cut}"
        model, fired, _ = fuzz._run_workload(path, args.seed, cut, 0.0)
        if not fired:
            print(f"cut={cut}: 未触发断电（当次 fsync 更少）")
            continue
        p, c = fuzz._read(path)
        ok = p == model.p and c == model.c
        dangling = {k: v for k, v in c.items() if v not in p}
        if ok and not dangling:
            continue
        failures += 1
        print(f"\ncut={cut}: **不一致**")
        print(f"  模型 p={model.p}")
        print(f"  实际 p={p}")
        print(f"  模型 c={model.c} | 实际 c={c}")
        if dangling:
            print(f"  悬空外键：{dangling}")
        db = Database(path)
        try:
            report = check_open_database(db)
            print(f"  fsck ok={report.ok}")
            for finding in report.findings[:6]:
                print(f"    [{finding.code}] {finding.detail[:110]}")
            if args.pages:
                for line in _describe_pages(db):
                    print(line)
        finally:
            db.close()
        if args.cut is not None:
            break

    print(f"\n结论：{'发现不一致' if failures else '所有断电点一致'}")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
