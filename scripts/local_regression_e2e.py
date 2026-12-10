#!/usr/bin/env python3
"""既有功能回归验证（内存队列模式，无需 Docker/Redis）。

覆盖原 local_e2e.py 的关键断言：
  - 种子数据（36 流水/7 空间/序列 100）与初始对账 diff=0；
  - 并发混合负载（reserve/writeoff/release + 幂等重试）零系统失败、无死信；
  - 切往 new、回退 old 的状态机与队列排空；
  - 同请求号重试返回同 seq 且不重复入队；
  - 全程对账差异恒为 0。
用法：python3 -I scripts/local_regression_e2e.py
"""
from __future__ import annotations

import json
import os
import signal
import socket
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

APP_PORT = 18091
ROOT = Path("/workspace")
SQL_DIR = ROOT / "db" / "init"

procs: list[subprocess.Popen] = []
pg = None
failures: list[str] = []


def check(name, cond, detail=""):
    print(f"  [{'PASS' if cond else 'FAIL'}] {name}" + (f" — {detail}" if detail and not cond else ""))
    if not cond:
        failures.append(name)


def log(m): print(f"[regress] {m}", flush=True)


def http(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        f"http://127.0.0.1:{APP_PORT}{path}", data=data,
        headers={"Content-Type": "application/json"}, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def wait_port(port, timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return
        except OSError:
            time.sleep(0.2)
    raise RuntimeError(f"port {port} not open")


def start_postgres():
    import pgserver, psycopg
    global pg
    pg = pgserver.get_server(tempfile.mkdtemp(prefix="quota-reg-pg-"), cleanup_mode=None)
    uri = pg.get_uri()
    with psycopg.connect(uri, autocommit=True) as c:
        c.execute("DROP DATABASE IF EXISTS quota")
        c.execute("CREATE DATABASE quota")
    quri = uri.replace("/postgres?", "/quota?")
    with psycopg.connect(quri, autocommit=True) as c:
        for f in sorted(SQL_DIR.glob("*.sql")):
            c.execute(f.read_text(encoding="utf-8"))
        n = c.execute("SELECT count(*) FROM request_log").fetchone()[0]
        seq = c.execute("SELECT last_value FROM request_seq").fetchone()[0]
        spaces = c.execute("SELECT count(*) FROM space_quota").fetchone()[0]
    check("种子 36 流水 / 7 空间 / 序列 100", n == 36 and spaces == 7 and seq == 100,
          f"n={n} spaces={spaces} seq={seq}")
    return quri


def start_app(db_url):
    env = dict(os.environ)
    env.update({
        "DATABASE_URL": db_url, "QUEUE_BACKEND": "memory",
        "HTTP_HOST": "127.0.0.1", "HTTP_PORT": str(APP_PORT),
        "DOCKER_SOCK": "/nonexistent/docker.sock",
        "WORKER_POLL_INTERVAL": "0.01", "MONITOR_INTERVAL": "0.2",
        "RECONCILE_INTERVAL": "60",
    })
    lp = Path(tempfile.gettempdir()) / "quota-reg-app.log"
    f = open(lp, "wb")
    p = subprocess.Popen([sys.executable, "-I", "/workspace/scripts/_app_bootstrap.py"],
                         cwd="/workspace/quota", stdout=f, stderr=subprocess.STDOUT,
                         env=env, preexec_fn=os.setsid)
    procs.append(p)
    deadline = time.time() + 60
    while time.time() < deadline:
        if p.poll() is not None:
            raise RuntimeError(f"app exited; see {lp}")
        try:
            with urllib.request.urlopen(
                    f"http://127.0.0.1:{APP_PORT}/api/health", timeout=2) as r:
                if r.status == 200:
                    log(f"app healthy, log={lp}")
                    return
        except Exception:
            time.sleep(0.4)
    raise RuntimeError("app not healthy")


def wait_drained(timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        _, s = http("GET", "/api/state")
        if s["counters"]["queued"] == 0 and all(
                s["queues"][q]["backlog"] == 0 for q in ("old", "new")):
            return True
        time.sleep(0.5)
    return False


def main():
    try:
        db_url = start_postgres()
        start_app(db_url)

        # 初始对账
        _, rec = http("POST", "/api/reconcile", {})
        check("初始对账 diff=0", rec["reconcile"]["ok"] and rec["reconcile"]["diff"] == 0)

        # 并发混合负载
        stop = threading.Event()
        errors = []
        idem = {}

        def worker(tid):
            i = 0
            while not stop.is_set():
                base = f"R{tid}-{time.time_ns()}-{i}"
                space = ["space-alpha", "space-beta", "space-gamma",
                         "space-delta", "space-epsilon", "space-zeta"][i % 6]
                sess = f"sess-r{tid}-{time.time_ns()}-{i}"
                try:
                    st, r = http("POST", "/api/requests", {
                        "request_no": f"{base}-R", "space_id": space,
                        "session_id": sess, "action": "reserve", "amount": 10})
                    if st != 200:
                        errors.append(f"reserve {st}")
                    else:
                        idem[(tid, i)] = r["seq"]
                        # 幂等重试：同请求号必须回同 seq
                        st2, r2 = http("POST", "/api/requests", {
                            "request_no": f"{base}-R", "space_id": space,
                            "session_id": sess, "action": "reserve", "amount": 10})
                        if st2 != 200 or r2["seq"] != r["seq"] or not r2["duplicate"]:
                            errors.append(f"idempotency {st2} {r2}")
                    act = "writeoff" if i % 2 == 0 else "release"
                    st3, _ = http("POST", "/api/requests", {
                        "request_no": f"{base}-S", "space_id": space,
                        "session_id": sess, "action": act,
                        "amount": 5 if act == "writeoff" else 0})
                    if st3 != 200:
                        errors.append(f"{act} {st3}")
                except Exception as e:  # noqa: BLE001
                    errors.append(str(e))
                i += 1
                time.sleep(0.008)

        threads = [threading.Thread(target=worker, args=(t,), daemon=True) for t in range(6)]
        for t in threads: t.start()
        time.sleep(3)

        st, sw = http("POST", "/api/switch", {"target": "new"})
        check("切往 new", st == 200, json.dumps(sw)[:100])
        time.sleep(3)
        st, rb = http("POST", "/api/rollback", {})
        check("回退 old", st == 200, json.dumps(rb)[:100])
        time.sleep(2)
        stop.set()
        for t in threads: t.join(10)

        check("并发负载排空", wait_drained(90))
        _, s = http("GET", "/api/state")
        check("零系统失败/零死信",
              s["counters"]["failed"] == 0 and s["counters"]["worker_dlq"] == 0,
              json.dumps(s["counters"])[:160])
        check("无并发外错误（含幂等重试）", not errors, str(errors[:3]))
        _, rec = http("POST", "/api/reconcile", {})
        check("最终对账 diff=0",
              rec["reconcile"]["ok"] and rec["reconcile"]["diff"] == 0,
              str(rec["reconcile"].get("mismatches")))
        # 网页可访问
        req = urllib.request.Request(f"http://127.0.0.1:{APP_PORT}/")
        with urllib.request.urlopen(req, timeout=10) as r:
            page = r.read().decode()
        check("控制台网页可访问且含归档面板", "队列切流控制台" in page and "PGCOPY" in page)
        # 归档状态接口
        st, a = http("GET", "/api/archive")
        check("归档状态接口与样本列表", st == 200 and len(a["samples"]) >= 12)
    except Exception:
        import traceback; traceback.print_exc()
        failures.append("exception")
    finally:
        for p in reversed(procs):
            try: os.killpg(os.getpgid(p.pid), signal.SIGTERM)
            except Exception: p.terminate()
        time.sleep(1)
        for p in procs:
            try: os.killpg(os.getpgid(p.pid), signal.SIGKILL)
            except Exception: pass
        if pg is not None:
            try: pg.cleanup()
            except Exception as e: log(f"pg cleanup: {e}")

    print("\n================ 汇总 ================")
    if failures:
        print(f"失败 {len(failures)} 项: {failures}")
        return 1
    print("既有功能回归全部通过 ✅")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
