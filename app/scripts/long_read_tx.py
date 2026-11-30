"""模拟“备份连接长时间保留旧快照”的本地复现脚本（仅标准库）。

SQLite 在 WAL 模式下，一个先执行了读事务的连接会保留其开始时刻的快照；
只要该读事务不结束，checkpoint 就无法回收它之后产生的 WAL 帧——
这正是“备份连接长时间保留旧快照，WAL 随发布和伸缩持续增长”的场景。

用法：
    # 1) Docker Compose 启动演练页后（SQLite 在容器内 /data/deploy.db）：
    docker compose exec takeover-drill python /app/scripts/long_read_tx.py
    #   默认保持读事务 120 秒；可用第二个参数自定义秒数：
    docker compose exec takeover-drill python /app/scripts/long_read_tx.py /data/deploy.db 300

    # 2) 不用 Docker 时（与本地 server.py 使用同一个 DB_PATH）：
    DB_PATH=./deploy.db python3 app/scripts/long_read_tx.py
    python3 app/scripts/long_read_tx.py ./deploy.db 300

脚本保持运行期间，在演练页（/pipeline、/scaler）持续发布镜像或伸缩副本：
  - WAL 文件（deploy.db-wal）持续增大；
  - 达到 WAL_HIGH_WATERMARK 后，写请求立即返回 HTTP 503 可重试提示，
    镜像/副本数/管理方/认领/事件保持原样，状态查询与健康检查照常响应；
  - 本脚本结束（= 备份完成、旧快照释放）后，在原网页点重试即可写入，
    下一次写入前的 checkpoint(TRUNCATE) 会把 WAL 截短，恢复原有写入规则。
"""

import os
import sqlite3
import sys
import time


def main():
    db_path = sys.argv[1] if len(sys.argv) > 1 else os.environ.get(
        "DB_PATH",
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "deploy.db"),
    )
    db_path = os.path.abspath(db_path)
    hold_seconds = int(sys.argv[2]) if len(sys.argv) > 2 else 120

    if not os.path.exists(db_path):
        print(f"数据库不存在：{db_path}；请先启动一次演练服务完成初始化。", file=sys.stderr)
        return 2

    wal_path = db_path + "-wal"
    conn = sqlite3.connect(db_path, isolation_level=None)
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        # 显式 BEGIN 开启读事务并取得当前快照；不提交/回滚就一直持有。
        conn.execute("BEGIN")
        row = conn.execute("SELECT id, image, replicas, replica_gen FROM deployment WHERE id=1").fetchone()
        snap_wal = os.path.getsize(wal_path) if os.path.exists(wal_path) else 0
        print(
            f"[{time.strftime('%H:%M:%S')}] 备份读事务已开启，持有旧快照："
            f"deployment={row}，起始 WAL={snap_wal}B",
            flush=True,
        )
        print(
            f"接下来 {hold_seconds} 秒内保持事务不结束（模拟备份）。"
            "请在演练页持续发布/伸缩，观察 WAL 增长与高水位 503。",
            flush=True,
        )
        deadline = time.time() + hold_seconds
        while time.time() < deadline:
            remaining = int(deadline - time.time())
            cur_wal = os.path.getsize(wal_path) if os.path.exists(wal_path) else 0
            # 同一快照内重复读取，验证自己始终看到旧视图。
            view = conn.execute("SELECT replicas, replica_gen FROM deployment WHERE id=1").fetchone()
            print(
                f"[{time.strftime('%H:%M:%S')}] 剩余 {remaining:4d}s | "
                f"WAL={cur_wal}B | 备份快照视图 replicas/gen={view}",
                flush=True,
            )
            time.sleep(5)
        conn.execute("COMMIT")
        print(f"[{time.strftime('%H:%M:%S')}] 备份读事务已提交，旧快照释放。现在可在原网页重试写入。", flush=True)
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
