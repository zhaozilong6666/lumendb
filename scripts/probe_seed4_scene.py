#!/usr/bin/env python3
"""seed 4 / cut=68 现场解剖：恢复前磁盘上的 page 3、关键 WAL 记录的 old/new 镜像、恢复后 page 3。

用来回答：'u1_60' 版本是在恢复**之前**就已经不在磁盘页 3 上了（运行期/VACUUM/刷脏
损坏），还是恢复阶段的 redo/undo 把它弄丢的。
"""

from __future__ import annotations

import struct
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from lumendb.catalog.schema import Column
from lumendb.datatypes import TypeSpec
from lumendb.storage.pager import DiskManager
from lumendb.storage.record import decode_header, decode_record
from lumendb.storage.wal import (
    LogType,
    decode_page_image,
    decode_page_update,
)
from lumendb.storage.wal_segments import SegmentedWAL

COLS = [
    Column("id", TypeSpec.parse("INT"), nullable=False, primary_key=True),
    Column("v", TypeSpec.parse("TEXT"), nullable=True),
]

INTERESTING = {465274, 465317, 465356, 465479, 465526, 495536, 583298, 583341, 583380, 583259}


def dump_slots(raw: bytes, label: str) -> None:
    nslots = int.from_bytes(raw[2:4], "little")
    print(
        f"== {label}: pageLSN={int.from_bytes(raw[24:32], 'little')} "
        f"nslots={nslots} data_end={int.from_bytes(raw[4:6], 'little')} "
        f"free=[{int.from_bytes(raw[6:8], 'little')},{int.from_bytes(raw[8:10], 'little')})"
    )
    for slot in range(nslots):
        off, ln = struct.unpack_from("<HH", raw, 32 + 4 * slot)
        if ln == 0:
            print(f"  slot {slot}: <tombstone>")
            continue
        rec = raw[off : off + ln]
        h = decode_header(rec)
        try:
            vals = decode_record(COLS, rec, allow_missing=True).values
        except Exception as exc:  # noqa: BLE001
            vals = f"<decode error: {exc}>"
        extra = {
            k: getattr(h, k)
            for k in ("root_page", "root_slot", "newest_page", "newest_slot", "prev_page", "prev_slot")
            if getattr(h, k, None) not in (None,)
        }
        print(
            f"  slot {slot} @{off} len={ln}: xmin={h.xmin} xmax={h.xmax} "
            f"flags={h.flags} {extra} values={vals}"
        )


def dump_frag(frag: bytes, label: str) -> None:
    print(f"  {label}: len={len(frag)} hex={frag.hex()}")


def main() -> int:
    from tests.stress import test_power_cut_fuzz as fuzz

    root = Path(tempfile.mkdtemp(prefix="lumendb-scene-"))
    path = root / "cut68"
    model, fired, _ = fuzz._run_workload(path, 4, 68, 0.0)
    print(f"fired={fired} model.p={model.p}")

    # ---- 恢复前：磁盘上的 page 3（直接读文件，避免 DataDirLocked）----
    with open(path / "lumendb.data", "rb") as fh:
        fh.seek(3 * 4096)
        pre = fh.read(4096)
    dump_slots(pre, "恢复前 磁盘 page 3")

    # ---- 存活 WAL 关键记录的 old/new 镜像 ----
    wal = SegmentedWAL(path / "wal")
    print("\n== 关键 WAL 记录 ==")
    for rec in wal.iter_records():
        if rec.lsn not in INTERESTING:
            continue
        if rec.rtype == LogType.UPDATE:
            page_id, offset, old, new = decode_page_update(rec.payload)
            print(
                f"lsn={rec.lsn} xid={rec.xid} UPDATE page={page_id} "
                f"off={offset} old_len={len(old)} new_len={len(new)}"
            )
            if offset == 0 and len(new) == 4096:
                dump_slots(new, f"lsn={rec.lsn} new 全页镜像")
                dump_slots(old, f"lsn={rec.lsn} old 全页镜像")
            else:
                dump_frag(old, f"lsn={rec.lsn} old@{offset}")
                dump_frag(new, f"lsn={rec.lsn} new@{offset}")
        elif rec.rtype == LogType.PAGE_IMAGE:
            page_id, image = decode_page_image(rec.payload)
            print(
                f"lsn={rec.lsn} xid={rec.xid} PAGE_IMAGE page={page_id} len={len(image)}"
            )
            if page_id == 3:
                dump_slots(image, f"lsn={rec.lsn} 页镜像")

    # ---- 恢复后 ----
    from lumendb.engine.database import Database

    db = Database(path)
    try:
        post = db.disk.read_page(3)
        dump_slots(post, "恢复后 page 3")
        print(f"num_pages={db.disk.num_pages} meta.checkpoint_lsn={db.disk.meta.checkpoint_lsn}")
        rep = db.recovery_report
        print(
            f"report: scanned={rep.scanned} redo={rep.redo_applied} "
            f"undo={rep.undo_applied} undo_skipped={rep.undo_skipped} "
            f"undo_logical={rep.undo_logical} "
            f"losers={rep.losers} committed={rep.committed} "
            f"checkpoint_lsn={rep.checkpoint_lsn}"
        )
        print(f"undo_skipped_detail={rep.undo_skipped_detail}")
        all_lsns = [r.lsn for r in wal.iter_records()]
        print(f"WAL lsn 范围: {min(all_lsns)}..{max(all_lsns)} 记录数={len(all_lsns)}")
        for r in wal.iter_records():
            if r.lsn > 584000:
                print(
                    f"  tail lsn={r.lsn} xid={r.xid} rtype={LogType(r.rtype).name} "
                    f"payload_len={len(r.payload)}"
                )
        # 每个 xid 的最终结局（最后一条非 UPDATE/PAGE_IMAGE 记录）
        finals: dict[int, str] = {}
        for r in wal.iter_records():
            if r.rtype in (LogType.BEGIN, LogType.COMMIT, LogType.ABORT):
                finals[r.xid] = f"{LogType(r.rtype).name}@{r.lsn}"
        print(f"每事务结局: {dict(sorted(finals.items()))}")
    finally:
        db.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
