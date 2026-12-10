#!/usr/bin/env python3
"""seed 5 / cut 24 现场插桩：xid 10 的 COMMIT 记录到底在不在盘上？

recovery 把已提交的 xid 10 判成 loser。本脚本：
1. 跑一遍 fuzz._run_workload(seed=5, cut_at=24)（与 repro 同一条路径）；
2. 直接解析 path/wal/*.log 里的原始字节（容忍 CRC 失败，报告停在哪）；
3. 打印 xid 10 的全部记录 + 每个段的最后几条记录 + 恢复端 read_all() 的视角。

这是 §38.3 接手点的第一步：分清"记录丢了"还是"判定错了"。
"""

from __future__ import annotations

import struct
import sys
import tempfile
import zlib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from lumendb.storage.wal import decode_page_image, decode_page_update

HEADER = struct.Struct("<QIBI")
CRC = struct.Struct("<I")
CRC_FLAG = 0x80


def parse_segment(path: Path) -> list[str]:
    """逐条解析；遇到坏 CRC/截断就停在那里（真实恢复也会停）。"""
    buf = path.read_bytes()
    lines: list[str] = []
    pos = 0
    while pos < len(buf):
        if pos + HEADER.size > len(buf):
            lines.append(f"  [尾] 记录头被截断 @{pos}")
            break
        lsn, xid, tf, plen = HEADER.unpack_from(buf, pos)
        has_crc = bool(tf & CRC_FLAG)
        rtype = tf & ~CRC_FLAG
        end = pos + HEADER.size + plen + (CRC.size if has_crc else 0)
        if end > len(buf):
            lines.append(
                f"  [尾] 记录体被截断 lsn={lsn} xid={xid} rtype={rtype} "
                f"plen={plen} @{pos}"
            )
            break
        if has_crc:
            expected = struct.unpack_from("<I", buf, end - 4)[0]
            actual = zlib.crc32(buf[pos : end - 4]) & 0xFFFFFFFF
            if expected != actual:
                lines.append(
                    f"  [尾] CRC 失配 lsn={lsn} xid={xid} rtype={rtype} "
                    f"expect=0x{expected:08x} actual=0x{actual:08x} @{pos}"
                )
                break
        extra = ""
        if rtype == 4:  # UPDATE: page_id, offset, old, new
            try:
                page_id, offset, old, new = decode_page_update(buf[pos + HEADER.size : end - (CRC.size if has_crc else 0)])
                extra = f" page={page_id} off={offset} old_len={len(old)} new_len={len(new)}"
            except Exception as exc:
                extra = f" <解码失败 {exc}>"
        elif rtype == 7:  # PAGE_IMAGE: page_id, image
            try:
                page_id, image = decode_page_image(buf[pos + HEADER.size : end - (CRC.size if has_crc else 0)])
                extra = f" page={page_id} image_len={len(image)}"
            except Exception as exc:
                extra = f" <解码失败 {exc}>"
        lines.append(
            f"  ok lsn={lsn} xid={xid} rtype={rtype} plen={plen} @{pos}{extra}"
        )
        pos = end
    return lines


def main() -> int:
    from tests.stress import test_power_cut_fuzz as fuzz

    root = Path(tempfile.mkdtemp(prefix="lumendb-probe-"))
    path = root / "db"
    model, fired, _ = fuzz._run_workload(path, 5, 24, 0.0)
    print(f"fired={fired} 模型 p={model.p}")

    wal_dir = path / "wal"
    if not wal_dir.exists():
        print(f"没有 wal 目录：{[p.name for p in path.iterdir()]}")
        return 2

    segs = sorted(wal_dir.iterdir())
    print(f"\n段文件 {len(segs)} 个：{[s.name for s in segs]}")
    for seg in segs:
        lines = parse_segment(seg)
        print(f"\n== {seg.name}（{len(lines)} 条可解析）==")
        for ln in lines:
            print(ln)
        # xid 10 的记录单独抽出来
        mine = [l for l in lines if "xid=10 " in l]
        if mine:
            print(f"  -- xid=10 的记录：{mine}")

    # 恢复端视角
    from lumendb.engine.database import Database

    db = Database(path)
    try:
        records = list(db.wal.read_all())
        print(f"\n恢复端 read_all() 拿到 {len(records)} 条")
        x10 = [r for r in records if r.xid == 10]
        print(f"  xid=10：{[f'{r.rtype}/{r.lsn}' for r in x10]}")
        kinds: dict[int, int] = {}
        for r in records:
            kinds[r.rtype] = kinds.get(r.rtype, 0) + 1
        print(f"  类型分布：{kinds}")
        print(f"  最后 5 条：{[f'{r.rtype}/{r.lsn}/xid={r.xid}' for r in records[-5:]]}")
    finally:
        db.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
