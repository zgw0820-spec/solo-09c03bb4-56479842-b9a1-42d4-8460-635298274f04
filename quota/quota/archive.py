"""旧账归档裁剪与 PGCOPY 验真回装（全程流式、常量内存）。

裁剪（trim，按截止号 cutoff_seq）：
  * 范围内存在 queued 流水 → 拒绝并回报该流水号（取最小一个）；
  * 只导出并裁掉「已结清会话的成套记录」（reserve+writeoff/release 及同会话
    拒绝流水）与「没有任何存活会话的孤立拒绝流水」；
  * 未结清会话（sessions.status='reserved'）及其预占/尝试流水一律保留；
  * 已裁请求号写入 request_tombstone：重试仍回原 seq、原队列，且不重新入队；
  * 每空间聚合写入 ledger_archive_summary，作为对账与按序重放的初始态；
  * 终态会话行随成套记录一并裁剪，余额（space_quota）永不修改。

回装（restore）：单遍流式验真（格式/域/业务一致性），行数据直接落入 TEMP
暂存表（后端内存/磁盘），Python 侧只保留标量状态；再在单事务内做冲突联查、
回装与受影响空间余额重算。任何错误整体回滚，服务存活、账本不变。
整包重复回装幂等（已存在且完全一致的行跳过，影响 0 行即 no-op）。
"""
from __future__ import annotations

import logging
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, BinaryIO

from . import db, pgcopy

log = logging.getLogger("quota.archive")

# 内置验真样本随镜像发布
SAMPLE_DIR = Path(__file__).resolve().parent / "samples"
MAX_UPLOAD = pgcopy.MAX_PACKET_LEN
INSERT_CHUNK = 500

ACTIONS = {"reserve", "writeoff", "release"}
QUEUES = {"old", "new"}
# 只允许归档终态记录；queued/failed 绝不进入归档包
ARCHIVABLE_STATUS = {"accepted", "rejected"}
TEXT_MAX = pgcopy.MAX_TEXT_LEN

# 暂存表列（与 request_log 前十列对齐）
_STAGE_COLS = ("seq", "request_no", "space_id", "session_id", "action", "amount",
               "lock_amount", "queue_name", "status", "reason")


class ArchiveError(RuntimeError):
    def __init__(self, status_code: int, code: str, message: str,
                 offset: int | None = None, seq: int | None = None):
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.offset = offset
        self.seq = seq

    def as_dict(self) -> dict[str, Any]:
        d: dict[str, Any] = {"ok": False, "code": self.code, "error": self.message}
        if self.offset is not None:
            d["offset"] = self.offset
        if self.seq is not None:
            d["conflict_seq"] = self.seq
        return d


@dataclass
class ParsedRow:
    seq: int
    request_no: str
    space_id: str
    session_id: str
    action: str
    amount: int
    lock_amount: int | None
    queue_name: str
    status: str
    reason: str | None
    row_no: int

    def as_tuple(self) -> tuple[Any, ...]:
        return (self.seq, self.request_no, self.space_id, self.session_id, self.action,
                self.amount, self.lock_amount, self.queue_name, self.status, self.reason)


def _ensure_stage(conn, name: str) -> None:
    # 显式定义前十列（不带 NOT NULL/默认值），避免 LIKE 带来 attempts 等约束
    conn.execute(
        f"""
        CREATE TEMP TABLE IF NOT EXISTS {name} (
            seq          BIGINT,
            request_no   TEXT,
            space_id     TEXT,
            session_id   TEXT,
            action       TEXT,
            amount       BIGINT,
            lock_amount  BIGINT,
            queue_name   TEXT,
            status       TEXT,
            reason       TEXT
        ) ON COMMIT DROP
        """
    )
    conn.execute(f"TRUNCATE {name}")


def _insert_chunked(conn, table: str, chunk: list[tuple[Any, ...]]) -> None:
    if not chunk:
        return
    placeholders = ",".join(["%s"] * len(_STAGE_COLS))
    with conn.cursor() as cur:
        cur.executemany(
            f"INSERT INTO {table} ({','.join(_STAGE_COLS)}) VALUES ({placeholders})", chunk
        )


# ===================================================================== 裁剪
def trim_archive(cutoff_seq: int) -> dict[str, Any]:
    """按截止号流式导出并裁剪旧账，返回含文件流与统计的结果（不把整包读进内存）。"""
    if not isinstance(cutoff_seq, int) or isinstance(cutoff_seq, bool) or cutoff_seq <= 0:
        raise ArchiveError(400, "BAD_CUTOFF", "cutoff_seq 必须为正整数")

    out_file = tempfile.SpooledTemporaryFile(max_size=8 * 1024 * 1024, suffix=".pgcopy")
    n_rows = 0
    seq_min: int | None = None
    seq_max = 0
    chunk: list[tuple[Any, ...]] = []

    with db.transaction() as conn:
        # 模式锁：阻塞裁剪期间对 request_log 的并发写入/删除（毫秒级），
        # 使 queued 检查、成套选取与最终删除在稳定快照下完成，杜绝检查后插入竞态。
        conn.execute("LOCK TABLE request_log IN SHARE ROW EXCLUSIVE MODE")
        # 1) 范围内有 queued 流水 → 拒绝并报该号（最小者）
        queued = conn.execute(
            "SELECT min(seq) AS s FROM request_log WHERE seq <= %s AND status='queued'",
            (cutoff_seq,),
        ).fetchone()
        if queued is not None and queued["s"] is not None:
            s = int(queued["s"])
            raise ArchiveError(
                409, "QUEUED_IN_RANGE",
                f"截止号 {cutoff_seq} 范围内存在未入账 queued 流水（seq={s}），拒绝裁剪；"
                "请待其入账或提高截止号避开",
                seq=s,
            )

        _ensure_stage(conn, "tmp_trim_stage")

        # 2) 服务端游标流式选取可裁行（成套已结清 + 孤立拒绝），不落 Python 列表
        select_sql = """
            SELECT r.seq, r.request_no, r.space_id, r.session_id, r.action, r.amount,
                   r.lock_amount, r.queue_name, r.status, r.reason
            FROM request_log r
            WHERE r.seq <= %s
              AND r.status IN ('accepted', 'rejected')
              AND (
                ( r.status = 'accepted'
                  AND EXISTS (
                      SELECT 1 FROM sessions s
                      WHERE s.session_id = r.session_id AND s.space_id = r.space_id
                        AND s.status IN ('written_off', 'released')
                        AND s.reserve_seq <= %s
                        AND s.settle_seq IS NOT NULL AND s.settle_seq <= %s)
                )
                OR
                ( r.status = 'rejected'
                  AND NOT EXISTS (
                      SELECT 1 FROM sessions s
                      WHERE s.session_id = r.session_id AND s.space_id = r.space_id
                        AND s.status = 'reserved')
                  AND NOT EXISTS (
                      SELECT 1 FROM request_log r2
                      WHERE r2.session_id = r.session_id AND r2.space_id = r.space_id
                        AND r2.seq > %s)
                )
              )
            ORDER BY r.seq ASC
        """
        out_file.write(pgcopy.MAGIC)
        import struct
        out_file.write(struct.pack(">ii", 0, 0))

        with conn.cursor(name="trim_cursor") as cur:
            cur.itersize = INSERT_CHUNK
            cur.execute(select_sql, (cutoff_seq, cutoff_seq, cutoff_seq, cutoff_seq))
            for r in cur:
                row = (int(r["seq"]), r["request_no"], r["space_id"], r["session_id"],
                       r["action"], int(r["amount"]),
                       None if r["lock_amount"] is None else int(r["lock_amount"]),
                       r["queue_name"], r["status"], r["reason"])
                out_file.write(pgcopy.encode_row(row))
                chunk.append(row)
                if len(chunk) >= INSERT_CHUNK:
                    _insert_chunked(conn, "tmp_trim_stage", chunk)
                    chunk.clear()
                n_rows += 1
                seq_min = row[0] if seq_min is None else seq_min
                seq_max = row[0]
        _insert_chunked(conn, "tmp_trim_stage", chunk)
        out_file.write(pgcopy.TRAILER)

        if n_rows == 0:
            raise ArchiveError(
                409, "NOTHING_TO_ARCHIVE",
                f"截止号 {cutoff_seq} 内没有可裁剪的成套已结清记录（未结清会话与预占保留）",
            )

        # 3) 审计
        audit = conn.execute(
            "INSERT INTO archive_operations (kind, cutoff_seq, file_name, rows_exported, detail) "
            "VALUES ('trim', %s, %s, %s, %s) RETURNING id",
            (cutoff_seq, f"archive-cutoff-{cutoff_seq}.pgcopy", n_rows,
             f"seq {seq_min}..{seq_max} 成套已结清记录 {n_rows} 行"),
        ).fetchone()
        archive_id = int(audit["id"])

        # 4) 墓碑：直接由暂存表灌入（已裁请求号的原号/原队列等全部要素）
        conn.execute(
            """
            INSERT INTO request_tombstone
                (seq, request_no, space_id, session_id, action, amount, lock_amount,
                 queue_name, status, reason, archive_id)
            SELECT seq, request_no, space_id, session_id, action, amount, lock_amount,
                   queue_name, status, reason, %s
            FROM tmp_trim_stage
            """,
            (archive_id,),
        )

        # 5) 归档聚合 UPSERT（与入账同一套公式）
        conn.execute(
            """
            INSERT INTO ledger_archive_summary
                (space_id, archived_rows, used_amount, reserved_amount, max_seq)
            SELECT t.space_id,
                   COUNT(*),
                   COALESCE(SUM(t.amount) FILTER (WHERE t.action='writeoff'
                                                  AND t.status='accepted'), 0),
                   COALESCE(SUM(t.amount) FILTER (WHERE t.action='reserve'
                                                  AND t.status='accepted'), 0)
                   - COALESCE(SUM(t.lock_amount) FILTER (
                       WHERE t.action IN ('writeoff','release') AND t.status='accepted'), 0),
                   MAX(t.seq)
            FROM tmp_trim_stage t
            GROUP BY t.space_id
            ON CONFLICT (space_id) DO UPDATE SET
                archived_rows   = ledger_archive_summary.archived_rows + EXCLUDED.archived_rows,
                used_amount     = ledger_archive_summary.used_amount + EXCLUDED.used_amount,
                reserved_amount = ledger_archive_summary.reserved_amount + EXCLUDED.reserved_amount,
                max_seq         = GREATEST(ledger_archive_summary.max_seq, EXCLUDED.max_seq),
                updated_at      = now()
            """
        )

        # 6) 删除终态会话行（仅当该会话全部流水都在裁剪集合内 → 成套）
        conn.execute(
            """
            DELETE FROM sessions s
            WHERE s.status IN ('written_off', 'released')
              AND NOT EXISTS (
                  SELECT 1 FROM request_log r
                  WHERE r.session_id = s.session_id AND r.space_id = s.space_id
                    AND r.seq NOT IN (SELECT seq FROM tmp_trim_stage))
            """
        )

        # 7) 裁掉流水行
        deleted = conn.execute(
            "DELETE FROM request_log WHERE seq IN "
            "(SELECT seq FROM tmp_trim_stage) RETURNING seq"
        ).fetchall()
        if len(deleted) != n_rows:  # 并发保护：实际删除数须与选行数一致
            raise ArchiveError(500, "TRIM_CONFLICT",
                               "裁剪过程中检测到并发变更，事务回滚，账本未改动")

    size = out_file.tell()
    out_file.seek(0)
    file_name = f"archive-cutoff-{cutoff_seq}.pgcopy"
    log.info("trim cutoff=%s exported=%s rows seq %s..%s bytes=%s",
             cutoff_seq, n_rows, seq_min, seq_max, size)
    return {
        "ok": True,
        "file_name": file_name,
        "cutoff_seq": cutoff_seq,
        "rows_exported": n_rows,
        "seq_min": seq_min,
        "seq_max": seq_max,
        "size_bytes": size,
        "stream": out_file,
    }


# ===================================================================== 回装
def _validate_row(r: ParsedRow, prev_seq: int) -> int:
    """单行域校验（无跨行状态，prev_seq 仅为标量）；返回新的 prev_seq。"""
    tag = f"第 {r.row_no + 1} 行"
    if not isinstance(r.seq, int) or r.seq <= 0:
        raise ArchiveError(400, "BAD_DOMAIN", f"{tag} seq 必须为正整数", seq=r.seq)
    if r.seq <= prev_seq:
        raise ArchiveError(
            400, "SEQ_NOT_ASCENDING",
            f"{tag} seq={r.seq} 未按 seq 升序排列（上一行为 {prev_seq}）", seq=r.seq,
        )
    for name, val in (("request_no", r.request_no), ("space_id", r.space_id),
                      ("session_id", r.session_id)):
        if not val or not isinstance(val, str) or len(val) > TEXT_MAX:
            raise ArchiveError(400, "BAD_DOMAIN",
                               f"{tag} {name} 缺失或超长（≤{TEXT_MAX}）", seq=r.seq)
    if r.action not in ACTIONS:
        raise ArchiveError(400, "BAD_DOMAIN", f"{tag} action={r.action!r} 非法", seq=r.seq)
    if r.queue_name not in QUEUES:
        raise ArchiveError(400, "BAD_DOMAIN",
                           f"{tag} queue_name={r.queue_name!r} 非法", seq=r.seq)
    if r.status not in ARCHIVABLE_STATUS:
        raise ArchiveError(
            400, "BAD_DOMAIN",
            f"{tag} status={r.status!r} 不允许出现在归档包（仅 accepted/rejected）",
            seq=r.seq,
        )
    if not isinstance(r.amount, int) or r.amount < 0:
        raise ArchiveError(400, "BAD_DOMAIN", f"{tag} amount 必须为非负整数", seq=r.seq)
    if r.lock_amount is not None and (not isinstance(r.lock_amount, int)
                                      or r.lock_amount < 0):
        raise ArchiveError(400, "BAD_DOMAIN",
                           f"{tag} lock_amount 必须为非负整数或 NULL", seq=r.seq)
    if r.status == "accepted":
        if r.reason is not None:
            raise ArchiveError(400, "BAD_DOMAIN",
                               f"{tag} accepted 流水的 reason 必须为 NULL", seq=r.seq)
        if r.action in ("writeoff", "release") and r.lock_amount is None:
            raise ArchiveError(
                400, "SETTLE_MISMATCH",
                f"{tag} 已入账的 {r.action} 结算流水缺少 lock_amount（预占结算失配）",
                seq=r.seq,
            )
    elif not r.reason:
        raise ArchiveError(400, "BAD_DOMAIN",
                           f"{tag} rejected 流水必须带拒绝原因 reason", seq=r.seq)
    return r.seq


def _check_stage_integrity(conn) -> None:
    """对暂存表做跨行/SQL 侧完整性校验（不依赖 Python 累积状态）。"""
    def first(sql: str, args=()):
        return conn.execute(sql, args).fetchone()

    row = first("SELECT seq FROM tmp_restore_stage GROUP BY seq HAVING count(*) > 1 LIMIT 1")
    if row:
        raise ArchiveError(400, "DUP_SEQ_IN_PACKET",
                           f"包内 seq={int(row['seq'])} 重复", seq=int(row["seq"]))
    row = first("SELECT request_no, min(seq) AS s FROM tmp_restore_stage "
                "GROUP BY request_no HAVING count(*) > 1 LIMIT 1")
    if row:
        raise ArchiveError(400, "DUP_REQUEST_NO_IN_PACKET",
                           f"包内请求号 {row['request_no']} 重复", seq=int(row["s"]))
    # 未知空间
    row = first(
        "SELECT t.seq AS s FROM tmp_restore_stage t "
        "LEFT JOIN space_quota q ON q.space_id = t.space_id "
        "WHERE q.space_id IS NULL ORDER BY t.seq LIMIT 1"
    )
    if row:
        raise ArchiveError(400, "UNKNOWN_SPACE",
                           f"seq={int(row['s'])} 引用了不存在的空间", seq=int(row["s"]))
    # 已入账结算缺少同会话 accepted 预占
    row = first(
        """
        SELECT min(t.seq) AS s FROM tmp_restore_stage t
        WHERE t.status='accepted' AND t.action IN ('writeoff','release')
          AND NOT EXISTS (
              SELECT 1 FROM tmp_restore_stage r
              WHERE r.space_id=t.space_id AND r.session_id=t.session_id
                AND r.action='reserve' AND r.status='accepted')
        """
    )
    if row and row["s"] is not None:
        raise ArchiveError(
            400, "SETTLE_MISMATCH",
            f"seq={int(row['s'])} 的已入账结算缺少对应 accepted reserve 预占（预占结算失配）",
            seq=int(row["s"]),
        )
    # 同会话多笔 accepted 预占/结算
    row = first(
        """
        SELECT session_id, min(seq) AS s FROM tmp_restore_stage
        WHERE status='accepted' AND action='reserve'
        GROUP BY space_id, session_id HAVING count(*) > 1 LIMIT 1
        """
    )
    if row:
        raise ArchiveError(400, "SETTLE_MISMATCH",
                           f"会话 {row['session_id']} 存在多笔 accepted 预占",
                           seq=int(row["s"]))
    row = first(
        """
        SELECT session_id, min(seq) AS s FROM tmp_restore_stage
        WHERE status='accepted' AND action IN ('writeoff','release')
        GROUP BY space_id, session_id HAVING count(*) > 1 LIMIT 1
        """
    )
    if row:
        raise ArchiveError(400, "SETTLE_MISMATCH",
                           f"会话 {row['session_id']} 存在多笔已入账结算（与单笔预占失配）",
                           seq=int(row["s"]))
    # lock_amount 与预占 R 不一致
    row = first(
        """
        SELECT min(st.seq) AS s
        FROM tmp_restore_stage st
        JOIN tmp_restore_stage rv
          ON rv.space_id=st.space_id AND rv.session_id=st.session_id
         AND rv.action='reserve' AND rv.status='accepted'
        WHERE st.status='accepted' AND st.action IN ('writeoff','release')
          AND st.lock_amount IS DISTINCT FROM rv.amount
        """
    )
    if row and row["s"] is not None:
        raise ArchiveError(
            400, "SETTLE_MISMATCH",
            f"seq={int(row['s'])} 的 lock_amount 与同会话预占额度 R 不一致（预占结算失配）",
            seq=int(row["s"]),
        )


def _spool_upload(stream: BinaryIO):
    """把上传流转存到临时文件；全程不随声明长度膨胀内存。"""
    tmp = tempfile.SpooledTemporaryFile(max_size=8 * 1024 * 1024)
    total = 0
    while True:
        chunk = stream.read(1024 * 1024)
        if not chunk:
            break
        total += len(chunk)
        if total > MAX_UPLOAD:
            tmp.close()
            raise ArchiveError(413, "PACKAGE_TOO_LARGE",
                               f"归档包超过硬上限 {MAX_UPLOAD} 字节")
        tmp.write(chunk)
    tmp.seek(0)
    return tmp, total


def restore_archive(stream: BinaryIO, total_len: int | None = None,
                    source_name: str = "upload") -> dict[str, Any]:
    """验真并回装 PGCOPY 归档包（流式、常量内存）。失败整体回滚、账本不变。"""
    if total_len is None:
        stream, total_len = _spool_upload(stream)
    if total_len < pgcopy.HEADER_LEN:
        raise ArchiveError(400, "BAD_PGCOPY",
                           f"断尾：长度不足文件头（{total_len}<{pgcopy.HEADER_LEN} 字节）",
                           offset=0)
    if total_len > MAX_UPLOAD:
        raise ArchiveError(413, "PACKAGE_TOO_LARGE",
                           f"归档包超过硬上限 {MAX_UPLOAD} 字节")

    total_rows = 0
    seq_min: int | None = None
    seq_max = 0

    with db.transaction() as conn:
        _ensure_stage(conn, "tmp_restore_stage")

        # ---- 阶段一：流式解析（常量内存）+ 单行域校验，分块灌暂存表 ----
        chunk: list[tuple[Any, ...]] = []
        prev_seq = 0
        try:
            for row_no, values in pgcopy.parse_stream(stream, total_len):
                (seq, request_no, space_id, session_id, action, amount,
                 lock_amount, queue_name, status, reason) = values
                pr = ParsedRow(
                    seq=int(seq), request_no=request_no, space_id=space_id,
                    session_id=session_id, action=action, amount=int(amount),
                    lock_amount=None if lock_amount is None else int(lock_amount),
                    queue_name=queue_name, status=status, reason=reason, row_no=row_no,
                )
                prev_seq = _validate_row(pr, prev_seq)
                chunk.append(pr.as_tuple())
                total_rows += 1
                seq_min = pr.seq if seq_min is None else seq_min
                seq_max = pr.seq
                if len(chunk) >= INSERT_CHUNK:
                    _insert_chunked(conn, "tmp_restore_stage", chunk)
                    chunk.clear()
        except pgcopy.PGCopyError as e:
            raise ArchiveError(400, "BAD_PGCOPY", str(e), offset=e.offset) from e
        _insert_chunked(conn, "tmp_restore_stage", chunk)

        if total_rows == 0:
            raise ArchiveError(400, "EMPTY_PACKET", "归档包不含任何数据行")

        # ---- 阶段二：暂存表跨行完整性校验 ----
        _check_stage_integrity(conn)

        # 稳定快照：阻塞回装期间对 request_log 的并发写入，冲突联查与回装原子完成
        conn.execute("LOCK TABLE request_log IN SHARE ROW EXCLUSIVE MODE")

        # ---- 阶段三：与现存记录冲突联查 ----
        conflict = conn.execute(_conflict_sql("request_log")).fetchone()
        if conflict is not None:
            raise ArchiveError(
                409, "RECORD_CONFLICT",
                f"seq={int(conflict['seq'])} 与现存 request_log 记录内容冲突（同号不同内容）",
                seq=int(conflict["seq"]),
            )
        conflict_no = conn.execute(
            "SELECT t.seq AS seq FROM tmp_restore_stage t "
            "JOIN request_log r ON r.request_no = t.request_no AND r.seq <> t.seq "
            "ORDER BY t.seq LIMIT 1"
        ).fetchone()
        if conflict_no is not None:
            raise ArchiveError(
                409, "REQUEST_NO_CONFLICT",
                f"seq={int(conflict_no['seq'])} 的请求号已被其他现存流水占用（请求号冲突）",
                seq=int(conflict_no["seq"]),
            )
        tomb_conflict = conn.execute(_conflict_sql("request_tombstone")).fetchone()
        if tomb_conflict is not None:
            raise ArchiveError(
                409, "TOMBSTONE_CONFLICT",
                f"seq={int(tomb_conflict['seq'])} 与已裁剪墓碑内容冲突（同号不同内容）",
                seq=int(tomb_conflict["seq"]),
            )
        # ---- 阶段四：幂等判定与回装 ----
        already = conn.execute(
            "SELECT COUNT(*) AS c FROM tmp_restore_stage t "
            "JOIN request_log r ON r.seq = t.seq"
        ).fetchone()
        already_n = int(already["c"])
        idempotent_noop = already_n == total_rows

        if not idempotent_noop:
            # 会话冲突只检查真正要新增的行（包内已存在行对应的回装会话不算冲突）
            sess_conflict = conn.execute(
                """
                SELECT t.seq AS seq, t.session_id AS sid
                FROM tmp_restore_stage t
                JOIN sessions s ON s.session_id = t.session_id AND s.space_id = t.space_id
                WHERE t.action = 'reserve' AND t.status = 'accepted'
                  AND NOT EXISTS (SELECT 1 FROM request_log r WHERE r.seq = t.seq)
                ORDER BY t.seq LIMIT 1
                """
            ).fetchone()
            if sess_conflict is not None:
                raise ArchiveError(
                    409, "SESSION_CONFLICT",
                    f"seq={int(sess_conflict['seq'])} 的会话 {sess_conflict['sid']} "
                    "在现存 sessions 表中已存在（会话冲突）",
                    seq=int(sess_conflict["seq"]),
                )

            # 锁定受影响空间行：与 worker 的同空间余额变更串行化
            conn.execute(
                "SELECT space_id FROM space_quota WHERE space_id IN "
                "(SELECT DISTINCT space_id FROM tmp_restore_stage) FOR UPDATE"
            ).fetchall()

            conn.execute(
                """
                INSERT INTO request_log
                    (seq, request_no, space_id, session_id, action, amount, lock_amount,
                     queue_name, status, reason, processed_at, created_at)
                SELECT t.seq, t.request_no, t.space_id, t.session_id, t.action, t.amount,
                       t.lock_amount, t.queue_name, t.status, t.reason, now(), now()
                FROM tmp_restore_stage t
                WHERE NOT EXISTS (SELECT 1 FROM request_log r WHERE r.seq = t.seq)
                """
            )
            conn.execute(_rebuild_sessions_sql())
            conn.execute(
                "DELETE FROM request_tombstone WHERE seq IN "
                "(SELECT seq FROM tmp_restore_stage)"
            )
            # 归档聚合按剩余墓碑整体重算
            conn.execute(
                """
                INSERT INTO ledger_archive_summary
                    (space_id, archived_rows, used_amount, reserved_amount, max_seq)
                SELECT b.space_id,
                       COUNT(*),
                       COALESCE(SUM(b.amount) FILTER (WHERE b.action='writeoff'
                                                      AND b.status='accepted'), 0),
                       COALESCE(SUM(b.amount) FILTER (WHERE b.action='reserve'
                                                      AND b.status='accepted'), 0)
                       - COALESCE(SUM(b.lock_amount) FILTER (
                           WHERE b.action IN ('writeoff','release')
                             AND b.status='accepted'), 0),
                       COALESCE(MAX(b.seq), 0)
                FROM request_tombstone b
                GROUP BY b.space_id
                ON CONFLICT (space_id) DO UPDATE SET
                    archived_rows   = EXCLUDED.archived_rows,
                    used_amount     = EXCLUDED.used_amount,
                    reserved_amount = EXCLUDED.reserved_amount,
                    max_seq         = EXCLUDED.max_seq,
                    updated_at      = now()
                """
            )
            conn.execute(
                "DELETE FROM ledger_archive_summary WHERE space_id NOT IN "
                "(SELECT DISTINCT space_id FROM request_tombstone)"
            )
            # 受影响空间余额重算：归档聚合初始态 + 现存 accepted 流水。
            # 对 trim 产出的包这是净零变动；对外来历史包则使账本与流水重新自洽。
            conn.execute(
                """
                UPDATE space_quota q SET
                    used_amount = calc.used_amt,
                    reserved_amount = calc.reserved_amt
                FROM (
                    SELECT sp.space_id,
                           COALESCE(las.used_amount, 0)
                             + COALESCE((SELECT SUM(r.amount) FROM request_log r
                                WHERE r.space_id=sp.space_id AND r.action='writeoff'
                                  AND r.status='accepted'), 0) AS used_amt,
                           COALESCE(las.reserved_amount, 0)
                             + COALESCE((SELECT SUM(r.amount) FROM request_log r
                                WHERE r.space_id=sp.space_id AND r.action='reserve'
                                  AND r.status='accepted'), 0)
                             - COALESCE((SELECT SUM(r.lock_amount) FROM request_log r
                                WHERE r.space_id=sp.space_id AND r.action IN ('writeoff','release')
                                  AND r.status='accepted'), 0) AS reserved_amt
                    FROM (SELECT DISTINCT space_id FROM tmp_restore_stage) t
                    JOIN space_quota sp ON sp.space_id = t.space_id
                    LEFT JOIN ledger_archive_summary las ON las.space_id = sp.space_id
                ) calc
                WHERE q.space_id = calc.space_id
                """
            )
            # 序列校准：保证后续 nextval 严格高于现存最大 seq，杜绝主键碰撞
            conn.execute(
                "SELECT setval('request_seq', "
                "GREATEST((SELECT last_value FROM request_seq), "
                "          (SELECT COALESCE(max(seq), 0) FROM request_log)), true)"
            )

        restored = 0 if idempotent_noop else total_rows - already_n
        audit = conn.execute(
            "INSERT INTO archive_operations (kind, cutoff_seq, file_name, rows_restored, detail) "
            "VALUES ('restore', NULL, %s, %s, %s) RETURNING id",
            (source_name[:255], restored,
             f"包内 {total_rows} 行，已存在 {already_n} 行，实际回装 {restored} 行"
             + ("（幂等 no-op）" if idempotent_noop else "")),
        ).fetchone()

    log.info("restore source=%s rows=%s restored=%s idempotent=%s",
             source_name, total_rows, restored, idempotent_noop)
    return {
        "ok": True,
        "source": source_name,
        "rows_in_package": total_rows,
        "already_present": already_n,
        "rows_restored": restored,
        "idempotent": idempotent_noop,
        "seq_min": seq_min,
        "seq_max": seq_max,
        "audit_id": int(audit["id"]),
    }


def _conflict_sql(table: str) -> str:
    cols = ("request_no", "space_id", "session_id", "action", "amount",
            "lock_amount", "queue_name", "status", "reason")
    diff = " OR ".join(f"t.{c} IS DISTINCT FROM x.{c}" for c in cols)
    return (
        f"SELECT t.seq AS seq FROM tmp_restore_stage t "
        f"JOIN {table} x ON x.seq = t.seq WHERE ({diff}) ORDER BY t.seq LIMIT 1"
    )


def _rebuild_sessions_sql() -> str:
    """从回装流水重建终态会话（reserve + 同会话单笔 writeoff/release 成套）。"""
    return """
        INSERT INTO sessions
            (session_id, space_id, status, reserved_amount, used_amount,
             remaining_amount, reserve_seq, settle_seq, created_at, closed_at)
        SELECT rv.session_id, rv.space_id,
               CASE WHEN st.action = 'writeoff' THEN 'written_off' ELSE 'released' END,
               rv.amount,
               CASE WHEN st.action = 'writeoff' THEN st.amount ELSE 0 END,
               0, rv.seq, st.seq, now(), now()
        FROM (SELECT * FROM tmp_restore_stage
              WHERE action='reserve' AND status='accepted') rv
        JOIN (SELECT * FROM tmp_restore_stage
              WHERE action IN ('writeoff','release') AND status='accepted') st
          ON st.session_id = rv.session_id AND st.space_id = rv.space_id
        WHERE NOT EXISTS (SELECT 1 FROM sessions s
                          WHERE s.session_id = rv.session_id AND s.space_id = rv.space_id)
        ON CONFLICT (session_id) DO NOTHING
    """


# ===================================================================== 样本
def list_samples() -> list[dict[str, Any]]:
    if not SAMPLE_DIR.exists():
        return []
    return [{"name": p.name, "size": p.stat().st_size}
            for p in sorted(SAMPLE_DIR.glob("*.pgcopy"))]


def sample_path(name: str) -> Path:
    # 防目录穿越：只允许 samples 目录下的单层文件名
    if not name or "/" in name or "\\" in name or name in ("..", "."):
        raise ArchiveError(400, "BAD_SAMPLE", "非法样本名")
    p = (SAMPLE_DIR / name).resolve()
    if SAMPLE_DIR.resolve() not in p.parents or not p.is_file():
        raise ArchiveError(404, "SAMPLE_NOT_FOUND", f"样本不存在: {name}")
    return p


def restore_sample(name: str) -> dict[str, Any]:
    p = sample_path(name)
    with open(p, "rb") as f:
        return restore_archive(f, total_len=p.stat().st_size, source_name=name)


def find_tombstone(request_no: str) -> dict[str, Any] | None:
    """已裁剪请求号的墓碑查询：供受理层实现「重试回原号原队列、不重入队」。"""
    row = db.fetch_one(
        "SELECT seq, request_no, queue_name, status, space_id, session_id, action, amount "
        "FROM request_tombstone WHERE request_no=%s",
        (request_no,),
    )
    return dict(row) if row else None


def archive_status() -> dict[str, Any]:
    summaries = db.fetch_all("SELECT * FROM ledger_archive_summary ORDER BY space_id")
    tombs = db.fetch_one("SELECT COUNT(*) AS c, COALESCE(MAX(seq),0) AS max_seq "
                         "FROM request_tombstone")
    ops = db.fetch_all(
        "SELECT id, kind, cutoff_seq, file_name, rows_exported, rows_restored, detail, created_at "
        "FROM archive_operations ORDER BY id DESC LIMIT 20"
    )
    return {
        "ok": True,
        "tombstone_rows": int(tombs["c"]),
        "tombstone_max_seq": int(tombs["max_seq"]),
        "summaries": [dict(r) for r in summaries],
        "recent_operations": [dict(r) for r in ops],
        "samples": list_samples(),
    }
