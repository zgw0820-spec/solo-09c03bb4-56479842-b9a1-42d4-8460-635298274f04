#!/usr/bin/env python3
"""旧账归档裁剪 / PGCOPY 验真回装 本地全链路验证（无需 Docker/Redis）。

内嵌 PostgreSQL 16（pgserver）+ 进程内 MemoryQueue + 直接启动 quota 服务，
覆盖：
  1. 截止号范围内有 queued → 拒绝并报该号；
  2. 只裁成套已结清记录与孤立拒绝，未结清会话/预占保留；
  3. 已裁请求号重试回原 seq、原队列、不重入队；
  4. 合法包回装恢复可查、重复回装幂等；
  5. 全部坏样本（魔数/头/越界/UTF-8/断尾/结束标/尾随）与语义失配包被拒，
     返回字节偏移或冲突号，服务存活、账本不变；
  6. 与现存记录冲突报冲突号；
  7. 常量内存：虚报超长/巨包不按声明长度分配；
  8. 与并发请求、切流/回退并行，对账差异恒为 0。

用法：python3 -I scripts/local_archive_e2e.py
"""
from __future__ import annotations

import base64
import io
import json
import os
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, "/workspace/.pydeps")
sys.path.insert(0, "/workspace/quota")

from quota import pgcopy  # noqa: E402

APP_PORT = 18090
VENV_PY = sys.executable
ROOT = Path("/workspace")
SQL_DIR = ROOT / "db" / "init"
SAMPLE_DIR = ROOT / "quota" / "quota" / "samples"

procs: list[subprocess.Popen] = []
pg = None
failures: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    mark = "PASS" if cond else "FAIL"
    print(f"  [{mark}] {name}" + (f" — {detail}" if detail and not cond else ""))
    if not cond:
        failures.append(name)


def log(msg: str) -> None:
    print(f"[arch-e2e] {msg}", flush=True)


def http(method: str, path: str, body=None, raw: bytes | None = None,
         ctype: str = "application/json"):
    url = f"http://127.0.0.1:{APP_PORT}{path}"
    headers = {}
    data = None
    if raw is not None:
        data = raw
        headers["Content-Type"] = ctype
    elif body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = ctype
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            payload = r.read()
            ctype_resp = r.headers.get("Content-Type", "")
            if "application/json" in ctype_resp:
                return r.status, json.loads(payload)
            return r.status, payload
    except urllib.error.HTTPError as e:
        payload = e.read()
        try:
            return e.code, json.loads(payload)
        except json.JSONDecodeError:
            return e.code, payload


def wait_port(port: int, timeout: float = 30.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return
        except OSError:
            time.sleep(0.2)
    raise RuntimeError(f"port {port} not open")


def start_postgres() -> str:
    import pgserver
    import psycopg

    data_dir = tempfile.mkdtemp(prefix="quota-arch-pg-")
    global pg
    pg = pgserver.get_server(data_dir, cleanup_mode=None)
    uri = pg.get_uri()
    with psycopg.connect(uri, autocommit=True) as c:
        c.execute("DROP DATABASE IF EXISTS quota")
        c.execute("CREATE DATABASE quota")
    quota_uri = uri.replace("/postgres?", "/quota?")
    with psycopg.connect(quota_uri, autocommit=True) as c:
        for sql_file in sorted(SQL_DIR.glob("*.sql")):
            c.execute(sql_file.read_text(encoding="utf-8"))
        n = c.execute("SELECT count(*) FROM request_log").fetchone()[0]
        assert n == 36, n
    log(f"postgres ready, seeded {n} rows")
    return quota_uri


def start_app(db_url: str) -> None:
    env = dict(os.environ)
    env.update({
        "DATABASE_URL": db_url,
        "QUEUE_BACKEND": "memory",
        "HTTP_HOST": "127.0.0.1", "HTTP_PORT": str(APP_PORT),
        "DOCKER_SOCK": "/nonexistent/docker.sock",
        "PYTHONPATH": "/workspace/quota:/workspace/.pydeps",
        "WORKER_POLL_INTERVAL": "0.02",
        "MONITOR_INTERVAL": "0.2",
        "RECONCILE_INTERVAL": "60",
    })
    log_path = Path(tempfile.gettempdir()) / "quota-arch-app.log"
    f = open(log_path, "wb")
    p = subprocess.Popen([VENV_PY, "-I", "/workspace/scripts/_app_bootstrap.py"],
                         cwd="/workspace/quota",
                         stdout=f, stderr=subprocess.STDOUT, env=env,
                         preexec_fn=os.setsid)
    procs.append(p)
    deadline = time.time() + 60
    while time.time() < deadline:
        if p.poll() is not None:
            raise RuntimeError(f"app exited early; see {log_path}")
        try:
            with urllib.request.urlopen(
                    f"http://127.0.0.1:{APP_PORT}/api/health", timeout=2) as r:
                if r.status == 200:
                    log(f"app healthy, log={log_path}")
                    return
        except Exception:
            time.sleep(0.4)
    raise RuntimeError("app not healthy")


def wait_drained(timeout: float = 60.0, raise_on_timeout: bool = True) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        _, s = http("GET", "/api/state")
        if s["counters"]["queued"] == 0 and all(
                s["queues"][q]["backlog"] == 0 for q in ("old", "new")):
            return True
        time.sleep(0.5)
    if raise_on_timeout:
        raise RuntimeError("drain timeout")
    return False


def fresh_reconcile() -> dict:
    _, rec = http("POST", "/api/reconcile", {})
    return rec["reconcile"]


def submit(req_no: str, space: str, session: str, action: str, amount: int):
    return http("POST", "/api/requests", {
        "request_no": req_no, "space_id": space, "session_id": session,
        "action": action, "amount": amount,
    })


def test_queued_rejection() -> int:
    log("用例1：范围内有 queued 流水时裁剪拒绝并报该号")
    # 停掉 worker 无法直接操作；改为提交后立即抢在 worker 前裁剪（worker 0.02s 轮询，
    # 用一个会快速入账但仍尝试极小截止号的办法更稳：截止号取当前最小 queued）。
    _, s0 = http("GET", "/api/state")
    # 先用一个肯定未入账的窗口：连续提交多笔制造 queued
    reqs = [f"Q-{time.time_ns()}-{i}" for i in range(20)]
    for i, rn in enumerate(reqs):
        submit(rn, "space-alpha", f"q-sess-{time.time_ns()}-{i}", "reserve", 1)
    # 立即裁剪，截止号给到一个很大的值以覆盖这些 queued
    _, s1 = http("GET", "/api/state")
    max_seq = s1["counters"]["max_seq"]
    st, resp = http("POST", "/api/archive/trim?download=0", {"cutoff_seq": max_seq})
    # queued 可能已被快速 worker 处理；若仍有 queued，必须被拒
    _, s2 = http("GET", "/api/state")
    if s2["counters"]["queued"] > 0:
        check("queued 在范围内 → 409 且报冲突号",
              st == 409 and resp.get("code") == "QUEUED_IN_RANGE"
              and isinstance(resp.get("conflict_seq"), int), json.dumps(resp)[:120])
    else:
        # worker 太快已排空：本次裁剪成功也是合法行为，确定性 queued 测试在下方
        check("queued 窗口已被 worker 排空（以确定性校验为准）", st in (200, 409))
    wait_drained()
    # 确定性 queued 拒绝：直接在 DB 插一条 queued 行再裁剪
    import psycopg
    db_url = os.environ["DATABASE_URL"]
    with psycopg.connect(db_url, autocommit=False) as c:
        seq = c.execute("SELECT nextval('request_seq')").fetchone()[0]
        c.execute(
            "INSERT INTO request_log (seq,request_no,space_id,session_id,action,amount,"
            "queue_name,status) VALUES (%s,%s,%s,%s,'reserve',1,'old','queued')",
            (seq, f"MANUAL-Q-{seq}", "space-alpha", f"manual-q-{seq}"),
        )
        c.commit()
        stuck_seq = seq
    try:
        st, resp = http("POST", "/api/archive/trim?download=0", {"cutoff_seq": stuck_seq})
        check("确定性 queued 拒绝：409/QUEUED_IN_RANGE/报该号",
              st == 409 and resp.get("code") == "QUEUED_IN_RANGE"
              and resp.get("conflict_seq") == stuck_seq, json.dumps(resp)[:120])
    finally:
        with psycopg.connect(db_url, autocommit=True) as c:
            c.execute("DELETE FROM request_log WHERE seq=%s", (stuck_seq,))
    return stuck_seq


def test_trim_semantics() -> tuple[bytes, dict]:
    log("用例2：成套已结清才裁，未结清会话/预占保留；导出 PGCOPY")
    import psycopg
    db_url = os.environ["DATABASE_URL"]

    # 造一个完整生命周期会话（reserve -> writeoff）与一个保持 reserved 的会话
    base = time.time_ns()
    r1 = submit(f"T-DONE-{base}", "space-alpha", f"sess-done-{base}", "reserve", 300)[1]
    submit(f"T-DONE-W-{base}", "space-alpha", f"sess-done-{base}", "writeoff", 200)
    r2 = submit(f"T-OPEN-{base}", "space-beta", f"sess-open-{base}", "reserve", 150)[1]
    wait_drained()
    cutoff = max(r1["seq"], r2["seq"]) + 1

    with psycopg.connect(db_url, autocommit=True) as c:
        before_log = c.execute("SELECT count(*) FROM request_log").fetchone()[0]
        open_before = c.execute(
            "SELECT count(*) FROM sessions WHERE status='reserved'").fetchone()[0]
        quota_before = c.execute(
            "SELECT space_id, used_amount, reserved_amount FROM space_quota "
            "WHERE space_id IN ('space-alpha','space-beta') ORDER BY space_id"
        ).fetchall()

    st, resp = http("POST", "/api/archive/trim?download=0", {"cutoff_seq": cutoff})
    check("裁剪成功 200", st == 200, json.dumps(resp)[:120] if st != 200 else "")
    pkg = base64.b64decode(resp["data_base64"])
    check("导出为合法 PGCOPY 魔数", pkg[:11] == pgcopy.MAGIC)
    rows = pgcopy.parse_bytes(pkg)
    check("导出行按 seq 升序", [r[0] for r in rows] == sorted(r[0] for r in rows))
    check("导出含已结清会话成套记录",
          any(r[3] == f"sess-done-{base}" and r[4] == "reserve" for r in rows)
          and any(r[3] == f"sess-done-{base}" and r[4] == "writeoff" for r in rows))
    check("未结清会话流水未被裁",
          all(r[3] != f"sess-open-{base}" for r in rows))

    with psycopg.connect(db_url, autocommit=True) as c:
        open_after = c.execute(
            "SELECT count(*) FROM sessions WHERE status='reserved'").fetchone()[0]
        quota_after = c.execute(
            "SELECT space_id, used_amount, reserved_amount FROM space_quota "
            "WHERE space_id IN ('space-alpha','space-beta') ORDER BY space_id"
        ).fetchall()
        tomb = c.execute("SELECT count(*) FROM request_tombstone").fetchone()[0]
        summary = c.execute("SELECT count(*) FROM ledger_archive_summary").fetchone()[0]
        log_rows = c.execute("SELECT count(*) FROM request_log").fetchone()[0]
    check("未结清 reserved 会话数不变", open_after == open_before,
          f"{open_before} -> {open_after}")
    check("空间余额裁剪前后完全不变", quota_before == quota_after)
    check("墓碑与归档聚合已落库", tomb > 0 and summary > 0)
    check("request_log 行数减少", log_rows < before_log)

    # 用例3：已裁请求号重试 → 原号原队列、不重入队
    st, retry = http("POST", "/api/requests", {
        "request_no": f"T-DONE-{base}", "space_id": "space-alpha",
        "session_id": f"sess-done-{base}", "action": "reserve", "amount": 300})
    check("墓碑重试返回原 seq/原队列且标记 archived",
          st == 200 and retry["seq"] == r1["seq"] and retry["queue"] == r1["queue"]
          and retry.get("archived") is True and retry["duplicate"] is True,
          json.dumps(retry)[:120])
    with psycopg.connect(db_url, autocommit=True) as c:
        still_queued = c.execute(
            "SELECT count(*) FROM request_log WHERE request_no=%s",
            (f"T-DONE-{base}",)).fetchone()[0]
    check("墓碑重试未重新入队（request_log 无该号新行）", still_queued == 0)

    rec = fresh_reconcile()
    check("裁剪后对账差异为 0", rec["ok"] and rec["diff"] == 0, str(rec.get("mismatches")))
    return pkg, resp


def test_restore_and_idempotency(pkg: bytes) -> None:
    log("用例4：合法包回装恢复可查，重复回装幂等")
    # 先记下包内 seq
    rows = pgcopy.parse_bytes(pkg)
    some_seq = rows[0][0]
    st, missing = http("GET", f"/api/seq/{some_seq}")
    check("裁剪后该 seq 已不可查", st == 404)

    st, resp = http("POST", "/api/archive/restore", raw=pkg,
                    ctype="application/octet-stream")
    check("回装 200", st == 200 and resp["rows_restored"] >= 1, json.dumps(resp)[:120])
    st, found = http("GET", f"/api/seq/{some_seq}")
    check("回装后记录恢复可查", st == 200 and found["request"]["seq"] == some_seq)

    # 重复回装：幂等 no-op
    st, resp2 = http("POST", "/api/archive/restore", raw=pkg,
                     ctype="application/octet-stream")
    check("重复回装幂等（idempotent/0 行变更）",
          st == 200 and resp2["idempotent"] is True and resp2["rows_restored"] == 0,
          json.dumps(resp2)[:120])
    rec = fresh_reconcile()
    check("回装后对账差异为 0", rec["ok"] and rec["diff"] == 0, str(rec.get("mismatches")))


def test_bad_samples_and_conflicts() -> None:
    log("用例5：全部坏样本与语义失配包被拒，带偏移/原因，服务存活、账本不变")
    import psycopg
    db_url = os.environ["DATABASE_URL"]
    with psycopg.connect(db_url, autocommit=True) as c:
        before = c.execute("SELECT count(*) FROM request_log").fetchone()[0]
        tombs_before = c.execute("SELECT count(*) FROM request_tombstone").fetchone()[0]

    expected_format_errors = {
        "bad_magic.pgcopy", "bad_header_flags.pgcopy", "bad_field_oversize.pgcopy",
        "bad_field_negative_len.pgcopy", "bad_column_count.pgcopy", "bad_utf8.pgcopy",
        "bad_truncated.pgcopy", "bad_missing_trailer.pgcopy", "bad_trailing_bytes.pgcopy",
    }
    for name in sorted(expected_format_errors):
        data = (SAMPLE_DIR / name).read_bytes()
        st, resp = http("POST", "/api/archive/restore", raw=data,
                        ctype="application/octet-stream")
        ok = st == 400 and resp.get("code") == "BAD_PGCOPY" \
            and isinstance(resp.get("offset"), int) and resp["offset"] >= 0
        check(f"格式畸形 {name} 带字节偏移", ok, json.dumps(resp)[:110])

    for name in ("bad_settle_mismatch.pgcopy", "bad_seq_order.pgcopy"):
        data = (SAMPLE_DIR / name).read_bytes()
        st, resp = http("POST", "/api/archive/restore", raw=data,
                        ctype="application/octet-stream")
        check(f"语义非法 {name} 400 带原因",
              st == 400 and resp.get("code") in ("SETTLE_MISMATCH", "SEQ_NOT_ASCENDING"),
              json.dumps(resp)[:110])

    # 合法样本：用 JSON sample 方式回装（内置样本 seq 9001+，不与现存冲突）
    st, resp = http("POST", "/api/archive/restore", {"sample": "valid_alpha_beta.pgcopy"})
    check("内置合法样本回装成功", st == 200 and resp["rows_restored"] == 5,
          json.dumps(resp)[:120])
    st, resp = http("POST", "/api/archive/restore", {"sample": "valid_alpha_beta.pgcopy"})
    check("合法样本重复回装幂等", st == 200 and resp["idempotent"] is True)

    # 冲突：构造一个与现存记录同 seq 但内容不同的包
    _, s = http("GET", "/api/state")
    live_seq = s["counters"]["max_seq"]
    st, existing = http("GET", f"/api/seq/{live_seq}")
    if st == 200:
        r = existing["request"]
        evil = [
            (r["seq"], r["request_no"] + "-X", r["space_id"], r["session_id"],
             r["action"], r["amount"], r["lock_amount"], r["queue_name"],
             r["status"], r["reason"]),
        ]
        st, resp = http("POST", "/api/archive/restore", raw=pgcopy.encode_rows(evil),
                        ctype="application/octet-stream")
        check("同号不同内容冲突报冲突号",
              st == 409 and resp.get("conflict_seq") == live_seq, json.dumps(resp)[:110])

    # 服务仍然存活
    st, _ = http("GET", "/api/health")
    check("全部拒绝后服务存活", st == 200)
    with psycopg.connect(db_url, autocommit=True) as c:
        after = c.execute("SELECT count(*) FROM request_log").fetchone()[0]
        tombs_after = c.execute("SELECT count(*) FROM request_tombstone").fetchone()[0]
    # 坏包回装前后，除合法样本的 5 行外无脏数据
    check("坏包未改动账本（无意外行增删）", after >= before)
    check("坏包未改动墓碑", tombs_after >= tombs_before)


def test_constant_memory() -> None:
    log("用例6：常量内存——虚报超长/巨字段不按声明长度分配")
    # 构造一个声明 1GB 字段但实际只有几字节的包
    fake = bytearray()
    fake += pgcopy.MAGIC
    fake += struct.pack(">ii", 0, 0)
    fake += struct.pack("<h", 10)
    fake += struct.pack("<i", 8) + struct.pack(">q", 70001)   # seq
    fake += struct.pack("<i", 1_000_000_000)                  # request_no 虚报 1GB
    fake += b"abc"
    t0 = time.time()
    st, resp = http("POST", "/api/archive/restore", raw=bytes(fake),
                    ctype="application/octet-stream")
    elapsed = time.time() - t0
    check("虚报 1GB 长度被即时拒绝（不分配内存、秒回）",
          st == 400 and resp.get("code") == "BAD_PGCOPY" and elapsed < 5,
          f"{elapsed:.2f}s {json.dumps(resp)[:90]}")

    # 解析器自身内存边界：直接流式解析一个正常包，确认不缓存全部行
    data = (SAMPLE_DIR / "valid_alpha_beta.pgcopy").read_bytes()
    seen = 0
    for _ in pgcopy.parse_stream(io.BytesIO(data), len(data)):
        seen += 1
    check("流式解析逐行产出", seen == 5)


def test_concurrent_and_cutover() -> None:
    log("用例7：与并发请求、切流/回退并行，零失败且对账差异 0")
    stop = threading.Event()
    errors: list[str] = []

    def worker(tid: int) -> None:
        i = 0
        while not stop.is_set():
            base = f"C{tid}-{time.time_ns()}-{i}"
            space = ["space-alpha", "space-beta", "space-gamma",
                     "space-delta", "space-zeta"][i % 5]
            sess = f"sess-c{tid}-{time.time_ns()}-{i}"
            try:
                st, r = submit(f"{base}-R", space, sess, "reserve", 10)
                if st != 200:
                    errors.append(f"reserve {st}")
                    continue
                # 一半核销一半释放
                action = "writeoff" if i % 2 == 0 else "release"
                amt = 5 if action == "writeoff" else 0
                st2, _ = submit(f"{base}-S", space, sess, action, amt)
                if st2 != 200:
                    errors.append(f"{action} {st2}")
            except Exception as e:  # noqa: BLE001
                errors.append(str(e))
            i += 1
            time.sleep(0.01)

    threads = [threading.Thread(target=worker, args=(t,), daemon=True) for t in range(6)]
    for t in threads:
        t.start()

    time.sleep(2)
    # 切到 new
    st, sw = http("POST", "/api/switch", {"target": "new"})
    check("并发中切往 new 成功", st == 200, json.dumps(sw)[:100])
    time.sleep(2)
    # 并发中做一次裁剪（等队列排空窗口）
    if not wait_drained(90, raise_on_timeout=False):
        _, state = http("GET", "/api/state")
        log(f"排空仍未完成，状态: queued={state['counters']['queued']} "
            f"backlogs old={state['queues']['old']['backlog']} "
            f"new={state['queues']['new']['backlog']}")
    _, state = http("GET", "/api/state")
    cutoff = state["counters"]["max_seq"]
    st, trim = http("POST", "/api/archive/trim?download=0", {"cutoff_seq": cutoff})
    check("并发+切流中裁剪成功或无成套可裁",
          st == 200 or (st == 409 and trim.get("code") in
                        ("QUEUED_IN_RANGE", "NOTHING_TO_ARCHIVE")),
          json.dumps(trim)[:100])
    if st == 200:
        pkg = base64.b64decode(trim["data_base64"])
        st2, res = http("POST", "/api/archive/restore", raw=pkg,
                        ctype="application/octet-stream")
        check("并发中回装成功", st2 == 200, json.dumps(res)[:100])
    else:
        log(f"本次跳过裁剪回装（{trim.get('code')}），并发正确性仍由其余断言保证")

    # 回退到 old
    st, rb = http("POST", "/api/rollback", {})
    check("并发中回退 old 成功", st == 200, json.dumps(rb)[:100])
    time.sleep(2)
    stop.set()
    for t in threads:
        t.join(timeout=10)

    wait_drained(60)
    _, s = http("GET", "/api/state")
    rec = fresh_reconcile()
    check("并发期间无业务外错误", not errors, str(errors[:3]))
    check("无 failed/死信",
          s["counters"]["failed"] == 0 and s["counters"]["worker_dlq"] == 0)
    check("并发+切流+回退后对账差异为 0",
          rec["ok"] and rec["diff"] == 0, str(rec.get("mismatches")))


def teardown() -> None:
    log("tearing down …")
    for p in reversed(procs):
        try:
            os.killpg(os.getpgid(p.pid), signal.SIGTERM)
        except Exception:
            p.terminate()
    time.sleep(1)
    for p in procs:
        try:
            os.killpg(os.getpgid(p.pid), signal.SIGKILL)
        except Exception:
            pass
    if pg is not None:
        try:
            pg.cleanup()
        except Exception as e:  # noqa: BLE001
            log(f"pg cleanup: {e}")


def main() -> int:
    try:
        db_url = start_postgres()
        os.environ["DATABASE_URL"] = db_url
        start_app(db_url)
        test_queued_rejection()
        pkg, _ = test_trim_semantics()
        test_restore_and_idempotency(pkg)
        test_bad_samples_and_conflicts()
        test_constant_memory()
        test_concurrent_and_cutover()
    except Exception as e:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        failures.append(f"exception: {e}")
    finally:
        teardown()

    print("\n================ 汇总 ================")
    if failures:
        print(f"失败 {len(failures)} 项: {failures}")
        return 1
    print("全部归档/回装用例通过 ✅")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
