"""WAL 高水位闸门自测（仅依赖 Flask 测试客户端 + 标准库）。

用法：
    python3 tests/test_wal_gate.py

覆盖需求：
1. 一次写入可以使 WAL 达到/超过高水位；超过之后后续写入立即返回 503 可重试提示；
2. 503 期间镜像、副本数、管理方、认领与事件全部保持原样（闸门在任何写入前）；
3. 状态查询 GET /api/state 与健康检查 GET /healthz 照常 200；
4. 并发写请求共同遵守同一条高水位规则（串行闸门，无 500、无部分写入）；
5. 备份读事务结束（旧快照释放）后，在原网页等价的重试即可成功，
   checkpoint(TRUNCATE) 把 WAL 截到高水位以下，恢复原有写入规则；
6. WAL_HIGH_WATERMARK=0 关闭闸门后，长读事务期间也始终可写。
"""

import os
import sys
import tempfile
import threading
import time

# 在导入 server 前指定独立的临时数据库，避免污染演练库。
_TMP = tempfile.mkdtemp(prefix="wal-gate-test-")
os.environ["DB_PATH"] = os.path.join(_TMP, "test.db")
os.environ["WAL_HIGH_WATERMARK"] = "20480"  # 20 KiB，几次写入即可触及

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "app"))

import sqlite3  # noqa: E402

import server  # noqa: E402

PASSED = 0
FAILED = 0


def check(name, cond, detail=""):
    global PASSED, FAILED
    if cond:
        PASSED += 1
        print(f"  ✅ {name}")
    else:
        FAILED += 1
        print(f"  ❌ {name} {detail}")


def section(title):
    print(f"\n=== {title} ===")


class LongReader(threading.Thread):
    """后台线程：独立连接持有一个长读事务（模拟备份连接保留旧快照）。"""

    def __init__(self, db_path):
        super().__init__(daemon=True)
        self.db_path = db_path
        self.ready = threading.Event()
        self.stop = threading.Event()
        self.conn = None

    def run(self):
        self.conn = sqlite3.connect(self.db_path, isolation_level=None)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("BEGIN")
        row = self.conn.execute(
            "SELECT replicas, replica_gen FROM deployment WHERE id=1"
        ).fetchone()
        self.snapshot = row
        self.ready.set()
        while not self.stop.is_set():
            time.sleep(0.05)
        self.conn.execute("COMMIT")
        self.conn.close()

    def release(self):
        self.stop.set()
        self.join(timeout=5)


def main():
    app = server.create_app()
    app.config["WAL_HIGH_WATERMARK"] = 20480

    section("0. 准备：重置并确认 WAL 状态字段")
    client = app.test_client()
    resp = client.post("/api/reset", json={})
    check("重置 200", resp.status_code == 200, resp.status_code)
    wal = resp.get_json()["wal"]
    check("状态中包含 wal_size_bytes", isinstance(wal["wal_size_bytes"], int), str(wal))
    check("状态中包含高水位=20480", wal["wal_high_watermark_bytes"] == 20480, str(wal))
    check("初始未触及高水位", wal["writes_paused"] is False, str(wal))

    resp = client.get("/healthz")
    check("健康检查 200 且含 WAL 信息",
          resp.status_code == 200 and resp.get_json()["ok"] is True
          and "wal_size_bytes" in resp.get_json(), str(resp.get_json()))

    section("1. 开启备份长读事务，持续写入直到触及高水位")
    reader = LongReader(os.environ["DB_PATH"])
    reader.start()
    reader.ready.wait(5)
    check("备份读事务已持有快照", reader.ready.is_set(), str(getattr(reader, "snapshot", None)))

    hwm = 20480
    first_503_at = None
    last_ok_gen = None
    for i in range(200):
        resp = client.post("/api/scaler/read", json={})
        if resp.status_code == 503:
            first_503_at = i
            body = resp.get_json()
            check("503 标记为可重试", body.get("retryable") is True, str(body))
            check("503 带 Retry-After 头", resp.headers.get("Retry-After") is not None,
                  str(dict(resp.headers)))
            check("503 提示在原页面重试", "重试" in body.get("error", ""), str(body))
            break
        check_status = resp.status_code == 200
        if not check_status:
            check(f"第 {i} 次写入 200", False, str(resp.status_code))
            break
        last_ok_gen = resp.get_json()["deployment"]["replica_gen"]
        cur_wal = resp.get_json()["wal"]["wal_size_bytes"]
        # 关键边界语义：允许一次写入把 WAL 推到 >= 高水位。
        if cur_wal >= hwm:
            check("允许写入把 WAL 推到/超过高水位（放行判定只看写入前）", True)
    check("在 200 次写入内触及高水位并收到 503", first_503_at is not None,
          f"first_503_at={first_503_at}")

    section("2. 503 期间所有写接口都被闸门挡下，且数据/事件保持原样")
    state_before = client.get("/api/state").get_json()
    events_before = state_before["events"]
    dep_before = state_before["deployment"]

    blocked_calls = [
        ("POST", "/api/pipeline/release", {"image": "registry.example/app:blocked-1"}),
        ("POST", "/api/pipeline/release", {"replicas": 99}),
        ("POST", "/api/scaler/scale", {"replicas": 88}),
        ("POST", "/api/handover", {}),
        ("POST", "/api/scaler/read", {}),
        ("POST", "/api/reset", {}),
    ]
    for method, path, payload in blocked_calls:
        resp = client.open(path, method=method, json=payload)
        check(f"{path} 被高水位挡下 → 503", resp.status_code == 503,
              f"{resp.status_code} {resp.get_data(as_text=True)[:120]}")

    state_after = client.get("/api/state").get_json()
    check("镜像保持原样", state_after["deployment"]["image"] == dep_before["image"])
    check("副本数保持原样", state_after["deployment"]["replicas"] == dep_before["replicas"])
    check("管理方保持原样", state_after["deployment"]["manager"] == dep_before["manager"])
    check("认领保持原样", state_after["deployment"]["claim"] == dep_before["claim"])
    check("代次保持原样",
          state_after["deployment"]["replica_gen"] == dep_before["replica_gen"])
    check("事件日志一条未增",
          state_after["events"] == events_before,
          f"{len(events_before)} vs {len(state_after['events'])}")
    check("状态查询在阻断期间照常 200", client.get("/api/state").status_code == 200)
    check("健康检查在阻断期间照常 200", client.get("/healthz").status_code == 200)
    check("状态显示 writes_paused=true",
          state_after["wal"]["writes_paused"] is True, str(state_after["wal"]))

    section("3. 并发写请求：共同遵守同一条高水位规则（无 500、无部分写入）")
    errors = []
    statuses = []
    barrier = threading.Barrier(8)
    lock = threading.Lock()

    def worker(worker_id):
        local = app.test_client()
        barrier.wait()
        for j in range(5):
            resp = local.post("/api/pipeline/release",
                              json={"image": f"registry.example/app:c{worker_id}-{j}"})
            with lock:
                statuses.append(resp.status_code)
                if resp.status_code not in (200, 503):
                    errors.append((worker_id, j, resp.status_code))
                if resp.status_code == 200:
                    body = resp.get_json()
                    if body["deployment"]["image"] != f"registry.example/app:c{worker_id}-{j}":
                        errors.append((worker_id, j, "partial-write", body["deployment"]["image"]))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)

    check("40 个并发写入只出现 200 或 503（无 500/异常）", not errors, str(errors[:5]))
    check("高水位阻断在并发下仍然生效（至少一个 503）", 503 in statuses, str(statuses))
    state_mid = client.get("/api/state").get_json()
    check("并发结束后 WAL 仍 >= 高水位（旧快照未释放）",
          state_mid["wal"]["wal_size_bytes"] >= hwm, str(state_mid["wal"]))

    section("4. 备份结束、旧快照释放：原网页等价重试恢复写入，WAL 被截短")
    reader.release()
    check("备份读事务已结束", not reader.is_alive())

    # 值班员在原网页重试 = 再发一次同样的写请求。
    resp = client.post("/api/pipeline/release",
                       json={"image": "registry.example/app:after-backup"})
    check("备份结束后重试写入成功 200", resp.status_code == 200,
          f"{resp.status_code} {resp.get_data(as_text=True)[:120]}")
    body = resp.get_json()
    check("重试后镜像已更新",
          body["deployment"]["image"] == "registry.example/app:after-backup")
    check("重试后 WAL 降到高水位以下",
          body["wal"]["wal_size_bytes"] < hwm, str(body["wal"]))
    check("重试后 writes_paused=false", body["wal"]["writes_paused"] is False)

    # 恢复原有写入规则：连续多次写入都成功。
    ok_streak = all(
        client.post("/api/scaler/read", json={}).status_code == 200 for _ in range(5)
    )
    check("恢复后连续写入均成功", ok_streak)

    section("5. 关闭高水位（WAL_HIGH_WATERMARK=0）：长读事务期间也始终可写")
    app.config["WAL_HIGH_WATERMARK"] = 0
    reader2 = LongReader(os.environ["DB_PATH"])
    reader2.start()
    reader2.ready.wait(5)
    all_ok = True
    for i in range(12):
        resp = client.post("/api/pipeline/release",
                           json={"image": f"registry.example/app:gate-off-{i}"})
        if resp.status_code != 200:
            all_ok = False
            break
    check("闸门关闭后 12 次写入全部成功", all_ok)
    check("状态中高水位显示为 0（关闭）",
          client.get("/api/state").get_json()["wal"]["wal_high_watermark_bytes"] == 0)
    check("关闭后 writes_paused 恒为 false",
          client.get("/api/state").get_json()["wal"]["writes_paused"] is False)
    reader2.release()

    print(f"\n结果：{PASSED} 通过 / {FAILED} 失败")
    if FAILED:
        sys.exit(1)


if __name__ == "__main__":
    main()
