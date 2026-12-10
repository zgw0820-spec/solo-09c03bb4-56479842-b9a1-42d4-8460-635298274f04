"""无 OID 的 PostgreSQL 二进制 COPY（PGCOPY）编解码。

格式（大端，见 PostgreSQL 文档「Binary Data Format / COPY BINARY」）：
  文件头 19 字节：11 字节魔数 ``PGCOPY\\n\\377\\r\\n\\0`` + flags(4) + header ext area 长度(4, 恒 0)
  每行：列数 int16，随后每列 ``int32 长度 + 载荷``；长度 -1 表示 NULL
  文件尾：int16 列数 = -1（2 字节 0xFF 0xFF），无尾随字节

本服务只编码 request_log 的前十列（seq, request_no, space_id, session_id,
action, amount, lock_amount, queue_name, status, reason），顺序与 seq 升序一致。

解析器为单遍流式：任何时刻只持有当前列/行的数据，内存占用不随行数或声明长度
增长——遇到声明长度先做边界检查，绝不按声明长度预分配。所有畸形错误都抛出
:class:`PGCopyError`，其中带首个出错位置的字节偏移与原因。
"""
from __future__ import annotations

import struct
from typing import Any, BinaryIO, Iterator, Sequence

# 11 字节魔数：b"PGCOPY\n" + b"\xff\r\n" + b"\0"
MAGIC = b"PGCOPY\n\xff\r\n\x00"
HEADER_LEN = 19
TRAILER = b"\xff\xff"
COLUMN_COUNT = 10

# 单字段与整包硬上限：解析内存只与该上限有关，与声明长度/行数无关
MAX_FIELD_LEN = 10 * 1024 * 1024          # 单列 10MiB
MAX_PACKET_LEN = 128 * 1024 * 1024        # 整包 128MiB
MAX_TEXT_LEN = 4096                       # 文本列实际允许的最大长度

# 前十列的列名与类型标记（int8 走有符号 64 位二进制，文本走 UTF-8 字节）
COLUMNS: tuple[tuple[str, str], ...] = (
    ("seq", "int8"),
    ("request_no", "text"),
    ("space_id", "text"),
    ("session_id", "text"),
    ("action", "text"),
    ("amount", "int8"),
    ("lock_amount", "int8"),
    ("queue_name", "text"),
    ("status", "text"),
    ("reason", "text"),
)
COLUMN_NAMES = tuple(name for name, _ in COLUMNS)
INT_COLUMNS = {idx for idx, (_, typ) in enumerate(COLUMNS) if typ == "int8"}
TEXT_COLUMNS = {idx for idx, (_, typ) in enumerate(COLUMNS) if typ == "text"}


class PGCopyError(ValueError):
    """格式畸形：``offset`` 为首个出错位置的字节偏移（未知位置时为 -1）。"""

    def __init__(self, message: str, offset: int = -1):
        if offset >= 0:
            message = f"{message}（字节偏移 {offset}）"
        super().__init__(message)
        self.offset = offset


# --------------------------------------------------------------------- 编码
def _encode_field(value: Any, is_int: bool) -> bytes:
    # 长度前缀小端；int8 载荷自身大端（PGCOPY 二进制规范：头部/整数大端，长度计数小端）
    if value is None:
        return struct.pack("<i", -1)
    if is_int:
        return struct.pack("<i", 8) + struct.pack(">q", int(value))
    if isinstance(value, bytes):
        raw = value
    else:
        raw = str(value).encode("utf-8")
    return struct.pack("<i", len(raw)) + raw


def encode_row(row: Sequence[Any]) -> bytes:
    """编码一行（10 列；lock_amount/reason 可为 None）。"""
    if len(row) != COLUMN_COUNT:
        raise ValueError(f"每行必须为 {COLUMN_COUNT} 列，实际 {len(row)} 列")
    parts = [struct.pack("<h", COLUMN_COUNT)]
    for idx, value in enumerate(row):
        parts.append(_encode_field(value, idx in INT_COLUMNS))
    return b"".join(parts)


def encode_rows(rows: Sequence[Sequence[Any]]) -> bytes:
    """编码完整 PGCOPY 包（头 + 按序行 + 结束标）。调用方保证 rows 按 seq 升序。"""
    parts = [MAGIC, struct.pack("<ii", 0, 0)]
    for row in rows:
        parts.append(encode_row(row))
    parts.append(TRAILER)
    return b"".join(parts)


def write_stream(stream: BinaryIO, rows: Iterator[Sequence[Any]]) -> int:
    """流式写完整包，返回写出的字节数（避免在内存中拼接整包）。"""
    written = stream.write(MAGIC)
    written += stream.write(struct.pack("<ii", 0, 0))
    n_rows = 0
    for row in rows:
        written += stream.write(encode_row(row))
        n_rows += 1
    written += stream.write(TRAILER)
    return written


# --------------------------------------------------------------------- 解码
class _Reader:
    """带偏移统计的最小读取器；read 不足即按断尾报错，绝不返回半截数据。"""

    def __init__(self, stream: BinaryIO, total_len: int):
        self.stream = stream
        self.total = total_len
        self.offset = 0

    def read(self, size: int) -> bytes:
        if size < 0:
            raise PGCopyError("非法读取长度", self.offset)
        if self.offset + size > self.total:
            raise PGCopyError(
                f"断尾：头部声明需要再读 {size} 字节，仅剩 {max(self.total - self.offset, 0)} 字节",
                self.offset,
            )
        chunk = self.stream.read(size)
        if chunk is None or len(chunk) != size:
            raise PGCopyError("断尾：数据流提前结束", self.offset)
        self.offset += len(chunk)
        return chunk


def _check_field_bounds(reader: _Reader, declared: int) -> None:
    if declared == -1:
        return
    if declared < 0:
        # -1 以外的负数（含虚报的巨大无符号值落入负区间）一律非法
        raise PGCopyError(f"字段长度非法（负值 {declared}）", reader.offset - 4)
    if declared > MAX_FIELD_LEN:
        raise PGCopyError(
            f"字段声明长度 {declared} 超过硬上限 {MAX_FIELD_LEN}（虚报超长）",
            reader.offset - 4,
        )
    if reader.offset + declared > reader.total:
        raise PGCopyError(
            f"断尾/虚报超长：字段声明 {declared} 字节超出包尾（当前偏移 {reader.offset}，"
            f"包长 {reader.total}）",
            reader.offset - 4,
        )


def parse_stream(stream: BinaryIO, total_len: int) -> Iterator[tuple[int, tuple[Any, ...]]]:
    """逐行解析 PGCOPY 二进制流。

    生成 ``(行号(从 0 起), 十列元组)``；int 列为 int，text 列为 str，
    NULL 为 None。畸形（坏魔数/坏头、字段越界、列数不符、UTF-8 非法、
    断尾、缺结束标、尾随字节等）一律抛 :class:`PGCopyError`（带字节偏移）。
    """
    if total_len < HEADER_LEN:
        raise PGCopyError(f"断尾：长度不足文件头（{total_len}<{HEADER_LEN} 字节）", 0)
    if total_len > MAX_PACKET_LEN:
        raise PGCopyError(f"包体积 {total_len} 超过硬上限 {MAX_PACKET_LEN}", 0)

    reader = _Reader(stream, total_len)

    # ---- 文件头：魔数 + flags + 头扩展区长度（必须为 0，无 OID/无扩展）----
    magic = reader.read(len(MAGIC))
    if magic != MAGIC:
        raise PGCopyError("坏魔数：不是无 OID 的 PGCOPY 二进制 COPY 数据", 0)
    flags = reader.read(4)
    (flag_val,) = struct.unpack(">i", flags)
    if flag_val != 0:
        raise PGCopyError(f"文件头 flags 非 0（值 {flag_val}），含不被支持的扩展位", 11)
    ext_len_raw = reader.read(4)
    (ext_len,) = struct.unpack(">i", ext_len_raw)
    if ext_len != 0:
        raise PGCopyError(f"文件头扩展区长度非 0（值 {ext_len}），无 OID 模式不允许扩展", 15)

    row_no = 0
    while True:
        ncol_raw = reader.read(2)
        # 注意：PGCOPY 的列数/字段长度前缀是小端；魔数、flags 与 int8 载荷是大端
        (ncol,) = struct.unpack("<h", ncol_raw)
        if ncol == -1:
            # 结束标之后不允许任何尾随字节
            if reader.offset != reader.total:
                raise PGCopyError(
                    f"结束标之后存在 {reader.total - reader.offset} 字节尾随数据",
                    reader.offset,
                )
            return
        if ncol != COLUMN_COUNT:
            raise PGCopyError(
                f"列数非法：每行须为 {COLUMN_COUNT} 列，第 {row_no + 1} 行声明 {ncol} 列",
                reader.offset - 2,
            )
        values: list[Any] = []
        for col_idx in range(COLUMN_COUNT):
            len_raw = reader.read(4)
            (declared,) = struct.unpack("<i", len_raw)
            _check_field_bounds(reader, declared)
            if declared == -1:
                values.append(None)
                continue
            payload = reader.read(declared)
            if col_idx in INT_COLUMNS:
                if declared != 8:
                    raise PGCopyError(
                        f"第 {row_no + 1} 行第 {col_idx + 1} 列（{COLUMN_NAMES[col_idx]}）"
                        f"为 int8，载荷长度须为 8，实际 {declared}",
                        reader.offset - declared - 4,
                    )
                (ival,) = struct.unpack(">q", payload)
                values.append(ival)
            else:
                try:
                    values.append(payload.decode("utf-8"))
                except UnicodeDecodeError as e:
                    raise PGCopyError(
                        f"第 {row_no + 1} 行第 {col_idx + 1} 列（{COLUMN_NAMES[col_idx]}）"
                        f"含非法 UTF-8 序列：{e.reason}",
                        reader.offset - declared + e.start,
                    ) from e
        yield row_no, tuple(values)
        row_no += 1


def parse_bytes(data: bytes) -> list[tuple[Any, ...]]:
    """解析字节串为行列表（仅用于小数据/测试；大文件用 parse_stream）。"""
    import io

    return [row for _, row in parse_stream(io.BytesIO(data), len(data))]
