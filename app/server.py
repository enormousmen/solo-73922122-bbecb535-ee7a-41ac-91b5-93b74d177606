"""Kubernetes Deployment 接管演练平台（Flask + SQLite）。

角色：
- pipeline（发布流水线）：交接前可发镜像、可改副本数；交接后只能单独换镜像，
  一旦发布单里带副本数，整单退回、镜像保持原样。
- autoscaler（扩缩容器）：先读取副本数并认领，流水线确认交接后才成为管理方，
  此后只有它能伸缩副本数。

认领有效性：认领时记录 (副本数, replica_gen)。任何一次成功的副本数写入都会令
replica_gen +1（即使数值改回原值也一样），因此“改了再改回”必须重新读取认领；
只换镜像不推进 replica_gen，认领继续有效。
"""

import os
import sqlite3
import threading
from datetime import datetime, timezone

from flask import Flask, g, jsonify, render_template, request

DB_PATH = os.environ.get(
    "DB_PATH",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "deploy.db"),
)

# ---------------------------------------------------------------------------
# WAL 高水位（演练用，默认 64 KiB，发布/伸缩几次即可触及）
#
# 备份连接持有旧快照时，SQLite 无法回收 WAL，WAL 会随每次写入持续增长。
# 规则：
# - 一次写入允许把 WAL 推到 >= 高水位（写入前 < 高水位即放行）；
# - WAL 已 >= 高水位时，后续写入先尝试 checkpoint(TRUNCATE)；
# - 旧快照挡住回收、checkpoint 后 WAL 仍 >= 高水位 → 立即返回 503
#   可重试提示，镜像/副本数/管理方/认领/事件全部保持原样；
# - 备份结束、旧快照释放后，值班员在原网页重试即可恢复写入。
# 设为 0 表示关闭高水位闸门（恢复“总是允许写入”的原有行为）。
# ---------------------------------------------------------------------------
DEFAULT_WAL_HIGH_WATERMARK = 64 * 1024


def parse_wal_hwm(raw):
    """解析高水位配置（字节）；非法值回退默认；0 表示关闭闸门。"""
    if raw is None:
        return DEFAULT_WAL_HIGH_WATERMARK
    try:
        value = int(str(raw).strip())
    except (TypeError, ValueError):
        return DEFAULT_WAL_HIGH_WATERMARK
    return value if value >= 0 else DEFAULT_WAL_HIGH_WATERMARK


WAL_HIGH_WATERMARK = parse_wal_hwm(os.environ.get("WAL_HIGH_WATERMARK"))

DEFAULT_IMAGE = "registry.example/app:1.0.0"
DEFAULT_REPLICAS = 3

SCHEMA = """
CREATE TABLE IF NOT EXISTS deployment (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    image TEXT NOT NULL,
    replicas INTEGER NOT NULL CHECK (replicas >= 0),
    manager TEXT NOT NULL CHECK (manager IN ('pipeline', 'autoscaler')),
    replica_gen INTEGER NOT NULL DEFAULT 0,
    claim_replicas INTEGER,
    claim_gen INTEGER,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT NOT NULL,
    actor TEXT NOT NULL,
    action TEXT NOT NULL,
    result TEXT NOT NULL,
    detail TEXT NOT NULL
);
"""


class ApiError(Exception):
    def __init__(self, status, message, *, retryable=False, retry_after=None):
        super().__init__(message)
        self.status = status
        self.message = message
        self.retryable = retryable
        self.retry_after = retry_after


def now_utc():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def get_db():
    if "db" not in g:
        conn = sqlite3.connect(DB_PATH, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA busy_timeout=5000")
        g.db = conn
    return g.db


def close_db(_exc=None):
    conn = g.pop("db", None)
    if conn is not None:
        conn.close()


# 高水位闸门的串行锁：保证并发写请求对“检查 → checkpoint → 放行/拒绝”
# 这段判定是原子的，并发请求遵循同一条高水位规则。
_wal_gate_lock = threading.Lock()


def wal_path():
    return DB_PATH + "-wal"


def wal_size_bytes():
    """当前 WAL 文件大小（字节）；不存在则视为 0。"""
    try:
        return os.path.getsize(wal_path())
    except OSError:
        return 0


def gate_wal_write():
    """写请求进入事务前的高水位闸门。

    - 高水位为 0 时直接放行（关闭闸门）；
    - WAL 当前 < 高水位：放行，本次写入可以把 WAL 推到或超过高水位；
    - WAL 当前 >= 高水位：先尝试 PRAGMA wal_checkpoint(TRUNCATE) 回收；
      回收后仍 >= 高水位（旧快照挡住）→ 立即抛 503 可重试 ApiError。

    闸门在任何业务写入与事件记录之前执行，因此被拒时
    镜像、副本数、管理方、认领与事件都保持原样。

    checkpoint 用独立短超时连接执行：被备份旧快照挡住时立即拿到
    busy 结果并返回 503，而不是在写连接的 busy_timeout 上干等。
    """
    hwm = current_wal_hwm()
    if hwm <= 0:
        return
    with _wal_gate_lock:
        size = wal_size_bytes()
        if size < hwm:
            return
        # 已达高水位：尽力回收。TRUNCATE 会把可回收的 WAL 截短；
        # 备份连接的旧快照会让 busy/部分页无法回收。
        helper = sqlite3.connect(DB_PATH, isolation_level=None, timeout=0.2)
        try:
            helper.execute("PRAGMA journal_mode=WAL")
            row = helper.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        finally:
            helper.close()
        busy = int(row[0]) if row is not None else 1
        log_pages = int(row[1]) if row is not None else 0
        checkpointed = int(row[2]) if row is not None else 0
        size_after = wal_size_bytes()
        if size_after < hwm:
            return
        raise ApiError(
            503,
            "WAL 已达到高水位且暂时无法回收（可能存在备份长读事务持有旧快照），"
            f"本次写入未执行（WAL={size_after}B，高水位={hwm}B，"
            f"checkpoint busy={busy}，日志页={log_pages}，已回收页={checkpointed}）；"
            "请等待备份结束后在原页面重试。",
            retryable=True,
            retry_after=5,
        )


def current_wal_hwm():
    """当前生效的高水位（字节）；优先取应用配置，便于测试覆盖。"""
    from flask import current_app, has_app_context

    if has_app_context():
        configured = current_app.config.get("WAL_HIGH_WATERMARK")
        if configured is not None:
            return int(configured)
    return WAL_HIGH_WATERMARK


def wal_status():
    """供状态查询展示的 WAL 信息（只读，不触发 checkpoint）。"""
    hwm = current_wal_hwm()
    size = wal_size_bytes()
    return {
        "wal_size_bytes": size,
        "wal_high_watermark_bytes": hwm,
        "wal_at_high_watermark": hwm > 0 and size >= hwm,
        "writes_paused": hwm > 0 and size >= hwm,
    }


def init_db():
    """建表并写入初始 Deployment 状态（已存在则不动）。"""
    conn = sqlite3.connect(DB_PATH, isolation_level=None)
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript(SCHEMA)
        row = conn.execute("SELECT id FROM deployment WHERE id = 1").fetchone()
        if row is None:
            conn.execute(
                "INSERT INTO deployment "
                "(id, image, replicas, manager, replica_gen, claim_replicas, claim_gen, updated_at) "
                "VALUES (1, ?, ?, 'pipeline', 0, NULL, NULL, ?)",
                (DEFAULT_IMAGE, DEFAULT_REPLICAS, now_utc()),
            )
            conn.execute(
                "INSERT INTO events (ts, actor, action, result, detail) "
                "VALUES (?, 'system', 'init', 'success', ?)",
                (now_utc(), f"演练初始化：镜像 {DEFAULT_IMAGE}，副本数 {DEFAULT_REPLICAS}，管理方=流水线"),
            )
    finally:
        conn.close()


def log_event(conn, actor, action, result, detail):
    conn.execute(
        "INSERT INTO events (ts, actor, action, result, detail) VALUES (?, ?, ?, ?, ?)",
        (now_utc(), actor, action, result, detail),
    )


def claim_is_valid(row):
    return (
        row["claim_replicas"] is not None
        and row["claim_gen"] == row["replica_gen"]
        and row["claim_replicas"] == row["replicas"]
    )


def serialize(row):
    if row["claim_replicas"] is None:
        claim = None
    else:
        claim = {
            "replicas": row["claim_replicas"],
            "gen": row["claim_gen"],
            "valid": claim_is_valid(row),
        }
    return {
        "image": row["image"],
        "replicas": row["replicas"],
        "manager": row["manager"],
        "replica_gen": row["replica_gen"],
        "claim": claim,
        "updated_at": row["updated_at"],
    }


def fetch_state(conn):
    row = conn.execute("SELECT * FROM deployment WHERE id = 1").fetchone()
    events = conn.execute(
        "SELECT ts, actor, action, result, detail FROM events ORDER BY id DESC LIMIT 30"
    ).fetchall()
    return {
        "deployment": serialize(row),
        "events": [dict(e) for e in events],
        "wal": wal_status(),
    }


def parse_release_payload(data):
    """返回 (image, replicas)，缺省为 None；校验失败抛 ApiError。"""
    if not isinstance(data, dict):
        raise ApiError(400, "请求体必须是 JSON 对象")

    image = None
    if "image" in data:
        image = data["image"]
        if not isinstance(image, str) or not image.strip():
            raise ApiError(400, "image 必须是非空字符串")
        image = image.strip()
        if len(image) > 200:
            raise ApiError(400, "image 长度不能超过 200")

    replicas = None
    if "replicas" in data:
        replicas = data["replicas"]
        if isinstance(replicas, bool) or not isinstance(replicas, int) or replicas < 0:
            raise ApiError(400, "replicas 必须是 >= 0 的整数")

    if image is None and replicas is None:
        raise ApiError(400, "发布单为空：至少要提交 image 或 replicas")

    return image, replicas


def create_app():
    app = Flask(__name__)
    app.config["WAL_HIGH_WATERMARK"] = WAL_HIGH_WATERMARK
    app.teardown_appcontext(close_db)
    init_db()

    @app.errorhandler(ApiError)
    def handle_api_error(err):
        resp = jsonify({
            "ok": False,
            "error": err.message,
            "retryable": err.retryable,
        })
        resp.status_code = err.status
        if err.retryable and err.retry_after is not None:
            resp.headers["Retry-After"] = str(err.retry_after)
        return resp

    # ---------- 页面 ----------

    @app.get("/")
    def index():
        return render_template("index.html")

    @app.get("/scaler")
    def scaler_page():
        return render_template("role.html", role="scaler")

    @app.get("/pipeline")
    def pipeline_page():
        return render_template("role.html", role="pipeline")

    # ---------- 健康检查（不经高水位闸门，始终照常响应） ----------

    @app.get("/healthz")
    def healthz():
        return jsonify({"ok": True, "status": "healthy", **wal_status()})

    # ---------- 状态查询（只读，不经高水位闸门） ----------

    @app.get("/api/state")
    def api_state():
        return jsonify({"ok": True, **fetch_state(get_db())})

    # ---------- 演练重置 ----------

    @app.post("/api/reset")
    def api_reset():
        conn = get_db()
        gate_wal_write()
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute(
                "UPDATE deployment SET image=?, replicas=?, manager='pipeline', "
                "replica_gen=0, claim_replicas=NULL, claim_gen=NULL, updated_at=? WHERE id=1",
                (DEFAULT_IMAGE, DEFAULT_REPLICAS, now_utc()),
            )
            conn.execute("DELETE FROM events")
            log_event(
                conn, "system", "reset", "success",
                f"演练重置：镜像 {DEFAULT_IMAGE}，副本数 {DEFAULT_REPLICAS}，管理方=流水线",
            )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        return jsonify({"ok": True, **fetch_state(conn)})

    # ---------- 扩缩容器：读取并认领 ----------

    @app.post("/api/scaler/read")
    def api_scaler_read():
        conn = get_db()
        gate_wal_write()
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute("SELECT * FROM deployment WHERE id=1").fetchone()
            conn.execute(
                "UPDATE deployment SET claim_replicas=?, claim_gen=?, updated_at=? WHERE id=1",
                (row["replicas"], row["replica_gen"], now_utc()),
            )
            if row["manager"] == "autoscaler":
                detail = f"重新读取副本数={row['replicas']}（当前已是扩缩容器管理）"
            else:
                detail = f"读取副本数={row['replicas']} 并认领（代次 {row['replica_gen']}）"
            log_event(conn, "scaler", "read-claim", "success", detail)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        return jsonify({"ok": True, **fetch_state(conn)})

    # ---------- 扩缩容器：伸缩副本（交接后才有权限） ----------

    @app.post("/api/scaler/scale")
    def api_scaler_scale():
        data = request.get_json(silent=True) or {}
        replicas = data.get("replicas")
        if isinstance(replicas, bool) or not isinstance(replicas, int) or replicas < 0:
            raise ApiError(400, "replicas 必须是 >= 0 的整数")

        conn = get_db()
        gate_wal_write()
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute("SELECT * FROM deployment WHERE id=1").fetchone()
            if row["manager"] != "autoscaler":
                log_event(
                    conn, "scaler", "scale", "rejected",
                    f"伸缩被拒：当前管理方=流水线，尚未完成交接（目标副本数={replicas}）",
                )
                conn.commit()
                return jsonify({
                    "ok": False,
                    "error": "交接尚未完成，扩缩容器无权伸缩副本数",
                    **fetch_state(conn),
                }), 409

            conn.execute(
                "UPDATE deployment SET replicas=?, replica_gen=replica_gen+1, updated_at=? WHERE id=1",
                (replicas, now_utc()),
            )
            log_event(
                conn, "scaler", "scale", "success",
                f"副本数 {row['replicas']} -> {replicas}（代次 {row['replica_gen']} -> {row['replica_gen'] + 1}）",
            )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        return jsonify({"ok": True, **fetch_state(conn)})

    # ---------- 流水线：确认交接 ----------

    @app.post("/api/handover")
    def api_handover():
        conn = get_db()
        gate_wal_write()
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute("SELECT * FROM deployment WHERE id=1").fetchone()
            if row["manager"] == "autoscaler":
                log_event(conn, "pipeline", "handover", "rejected",
                          "交接被拒：扩缩容器已经是管理方")
                conn.commit()
                return jsonify({
                    "ok": False,
                    "error": "扩缩容器已经是管理方，无需重复交接",
                    **fetch_state(conn),
                }), 409

            if not claim_is_valid(row):
                if row["claim_replicas"] is None:
                    reason = "扩缩容器尚未读取并认领"
                else:
                    reason = (
                        f"认领已失效：认领时副本数={row['claim_replicas']}（代次 {row['claim_gen']}），"
                        f"当前副本数={row['replicas']}（代次 {row['replica_gen']}），需重新读取认领"
                    )
                log_event(conn, "pipeline", "handover", "rejected", f"交接被拒：{reason}")
                conn.commit()
                return jsonify({
                    "ok": False,
                    "error": f"无有效认领，不能交接：{reason}",
                    **fetch_state(conn),
                }), 409

            # 交接：保留现有镜像与副本数，只切换管理方；此后只有扩缩容器能伸缩。
            conn.execute(
                "UPDATE deployment SET manager='autoscaler', claim_replicas=NULL, "
                "claim_gen=NULL, updated_at=? WHERE id=1",
                (now_utc(),),
            )
            log_event(
                conn, "pipeline", "handover", "success",
                f"交接完成：保留镜像 {row['image']}、副本数 {row['replicas']}，"
                "管理方切换为扩缩容器；此后流水线提交副本数将整单退回",
            )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        return jsonify({"ok": True, **fetch_state(conn)})

    # ---------- 流水线：发布 ----------

    @app.post("/api/pipeline/release")
    def api_pipeline_release():
        image, replicas = parse_release_payload(request.get_json(silent=True))
        conn = get_db()
        gate_wal_write()
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute("SELECT * FROM deployment WHERE id=1").fetchone()

            # 交接后：发布单一旦带副本数，整单退回，镜像保持原样。
            if row["manager"] == "autoscaler" and replicas is not None:
                parts = [f"目标副本数={replicas}"]
                if image is not None:
                    parts.append(f"目标镜像={image}（一并退回，保持 {row['image']} 不变）")
                log_event(
                    conn, "pipeline", "release", "rejected",
                    "交接后流水线无权伸缩，整份发布单退回：" + "，".join(parts),
                )
                conn.commit()
                return jsonify({
                    "ok": False,
                    "error": "交接后只有扩缩容器能伸缩副本数，整份发布单已退回，镜像保持原样",
                    **fetch_state(conn),
                }), 409

            new_image = row["image"]
            changes = []
            if image is not None and image != row["image"]:
                new_image = image
                changes.append(f"镜像 {row['image']} -> {image}")
            elif image is not None:
                changes.append(f"镜像 {image} 无变化")

            if replicas is not None:
                # 无论数值是否与当前相同，提交副本数即推进代次，旧认领立即失效。
                conn.execute(
                    "UPDATE deployment SET image=?, replicas=?, replica_gen=replica_gen+1, updated_at=? WHERE id=1",
                    (new_image, replicas, now_utc()),
                )
                changes.append(
                    f"副本数 {row['replicas']} -> {replicas}"
                    f"（代次 {row['replica_gen']} -> {row['replica_gen'] + 1}，旧认领失效）"
                )
            else:
                conn.execute(
                    "UPDATE deployment SET image=?, updated_at=? WHERE id=1",
                    (new_image, now_utc()),
                )
                if row["claim_replicas"] is not None:
                    changes.append("仅换镜像，副本代次不变，扩缩容器认领继续有效")

            log_event(conn, "pipeline", "release", "success", "；".join(changes))
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        return jsonify({"ok": True, **fetch_state(conn)})

    return app


app = create_app()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))
