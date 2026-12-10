#!/usr/bin/env python3
"""生成 PGCOPY 归档验真样本（合法包 + 各类坏包），写入 quota/quota/samples/。

用法：python3 scripts/gen_archive_samples.py
样本全部由 quota.pgcopy 编码器构造，再按错误类型定点破坏，覆盖：
合法、坏魔数、坏文件头、字段越界（虚报超长/负长度）、列数非法、UTF-8 非法、
断尾、缺结束标、尾随字节、预占结算失配、seq 非升序。
"""
from __future__ import annotations

import struct
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "quota"))

from quota import pgcopy  # noqa: E402

SAMPLE_DIR = Path(__file__).resolve().parents[1] / "quota" / "quota" / "samples"

# 两组成套的已结清会话 + 一条孤立拒绝流水（按 seq 升序，前十列）
VALID_ROWS = [
    # sess-x1：reserve 2000 -> writeoff 1500（lock 2000）
    (9001, "ARC-S-001", "space-alpha", "sess-x1", "reserve", 2000, None,
     "old", "accepted", None),
    (9002, "ARC-S-002", "space-alpha", "sess-x1", "writeoff", 1500, 2000,
     "old", "accepted", None),
    # sess-x2：reserve 800 -> release（lock 800）
    (9003, "ARC-S-003", "space-beta", "sess-x2", "reserve", 800, None,
     "old", "accepted", None),
    (9004, "ARC-S-004", "space-beta", "sess-x2", "release", 0, 800,
     "old", "accepted", None),
    # 孤立拒绝（无存活会话）
    (9005, "ARC-S-005", "space-beta", "sess-x9", "writeoff", 50, None,
     "old", "rejected", "SESSION_NOT_RESERVED"),
]


def _field(payload: bytes | None) -> bytes:
    # PGCOPY 长度前缀一律小端（魔数/int8 载荷为大端，勿混）
    if payload is None:
        return struct.pack("<i", -1)
    return struct.pack("<i", len(payload)) + payload


def _text(s: str) -> bytes:
    return s.encode("utf-8")


def _row(values: tuple) -> bytes:
    out = [struct.pack("<h", len(values))]
    for idx, v in enumerate(values):
        if v is None:
            out.append(_field(None))
        elif idx in pgcopy.INT_COLUMNS:
            out.append(_field(struct.pack(">q", int(v))))
        else:
            out.append(_field(_text(v)))
    return b"".join(out)


def write(name: str, data: bytes) -> None:
    p = SAMPLE_DIR / name
    p.write_bytes(data)
    print(f"  {name:34s} {len(data):5d} bytes")


def main() -> int:
    SAMPLE_DIR.mkdir(parents=True, exist_ok=True)
    for old in SAMPLE_DIR.glob("*.pgcopy"):
        old.unlink()

    valid = pgcopy.encode_rows(VALID_ROWS)
    print("生成样本：")

    # 1) 合法
    write("valid_alpha_beta.pgcopy", valid)

    # 2) 坏魔数：首字节翻转
    bad = bytearray(valid)
    bad[0] = ord("X")
    write("bad_magic.pgcopy", bytes(bad))

    # 3) 坏文件头：flags 写成 1（无 OID 模式要求 0）
    bad = bytearray(valid)
    bad[11:15] = struct.pack(">i", 1)
    write("bad_header_flags.pgcopy", bytes(bad))

    # 4) 字段越界·虚报超长：第一行 request_no 的长度声明改成 999999（远超包尾）。
    #    长度前缀为小端；用“小端长度+载荷”定位，避免与文件头的大端字段撞车。
    bad = bytearray(valid)
    marker = struct.pack("<i", len("ARC-S-001")) + _text("ARC-S-001")
    off = valid.find(marker, 21)
    assert off >= 21
    bad[off:off + 4] = struct.pack("<i", 999_999)
    write("bad_field_oversize.pgcopy", bytes(bad))

    # 5) 字段越界·负长度（-1 之外的负数）
    bad = bytearray(valid)
    bad[off:off + 4] = struct.pack("<i", -2)
    write("bad_field_negative_len.pgcopy", bytes(bad))

    # 6) 列数非法：第一行列数改成 9（列数为小端 int16）
    bad = bytearray(valid)
    bad[19:21] = struct.pack("<h", 9)
    write("bad_column_count.pgcopy", bytes(bad))

    # 7) UTF-8 非法：把第一行 space_id 文本载荷首字节改成 0xFF（非法起始字节）
    sp_marker = _text("space-alpha")
    sp_value_off = valid.find(sp_marker, 21)
    assert sp_value_off > 0
    bad = bytearray(valid)
    bad[sp_value_off] = 0xFF
    write("bad_utf8.pgcopy", bytes(bad))

    # 8) 断尾：截掉最后 10 字节（结束标与末行尾部被截断）
    write("bad_truncated.pgcopy", valid[:-10])

    # 9) 缺结束标：仅去掉末尾 2 字节 trailer
    write("bad_missing_trailer.pgcopy", valid[:-2])

    # 10) 尾随字节：结束标后追加垃圾
    write("bad_trailing_bytes.pgcopy", valid + b"\x00\x01\x02JUNK")

    # 11) 预占结算失配：writeoff 的 lock_amount 与 reserve R 不一致（2000 -> 9999）
    mism = [list(r) for r in VALID_ROWS]
    mism[1][6] = 9999  # lock_amount
    write("bad_settle_mismatch.pgcopy", pgcopy.encode_rows([tuple(r) for r in mism]))

    # 12) seq 非升序：交换后两行顺序
    rows = list(VALID_ROWS)
    rows[-1], rows[-2] = rows[-2], rows[-1]
    write("bad_seq_order.pgcopy", pgcopy.encode_rows(rows))

    print(f"完成，共 {len(list(SAMPLE_DIR.glob('*.pgcopy')))} 个样本 -> {SAMPLE_DIR}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
