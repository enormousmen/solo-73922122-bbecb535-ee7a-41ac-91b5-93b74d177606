# Deployment 接管演练（Flask + SQLite）

模拟**发布流水线**把单个 Kubernetes Deployment 的副本伸缩权交接给**自动扩缩容器**的演练页面。
两个角色用两个浏览器标签页同时操作，页面每 2 秒轮询共享状态，可直接看到交接结果与操作审计日志。

## 业务规则

| 阶段 | 发布流水线 pipeline | 扩缩容器 autoscaler |
| --- | --- | --- |
| 交接前（管理方=pipeline） | 可发镜像、可改副本数，发布照常 | 只能读取并认领；此时伸缩会被拒绝 |
| 认领期间 | 改副本数 → 认领立即失效（**改回原值也失效，必须重新读取认领**）；只换镜像 → 认领继续有效 | 持有效认领等待交接 |
| 交接 | 凭有效认领确认交接；**保留现有镜像与副本数**，管理方切给扩缩容器 | 交接后成为管理方，独占副本伸缩权 |
| 交接后（管理方=autoscaler） | 只换镜像 → 照常发布；发布单**一旦带副本数，整单退回、镜像保持原样**（HTTP 409） | 唯一可伸缩副本数的角色 |

### 认领有效性的实现：副本代次 `replica_gen`

- 每次成功的副本数写入（流水线发布带 `replicas`，或扩缩容器伸缩）都会令 `replica_gen += 1`，
  与数值是否变化无关——因此「3→4→3」之后旧认领照样失效。
- 只换镜像不推进代次，认领快照 `(replicas, replica_gen)` 仍与当前状态匹配，认领继续有效。
- 认领快照与当前状态同时满足 `replicas 相等` 且 `gen 相等` 才判定为有效。

## WAL 高水位闸门（备份长读事务保护）

备份连接在 WAL 模式下开启一个读事务后会持有当时的快照；只要该事务不结束，
`wal_checkpoint` 就无法回收它之后产生的 WAL 帧——于是每次发布/伸缩都会让
`deploy.db-wal` 持续增长。为此增加一个**可配置高水位**（环境变量
`WAL_HIGH_WATERMARK`，单位字节，默认 `65536` 即 64 KiB；设为 `0` 关闭闸门）。

闸门规则（所有写接口统一在开启写事务**之前**判定）：

1. 写入前 WAL **小于**高水位 → 放行，因此**一次写入可以把 WAL 推到或超过高水位**；
2. 写入前 WAL 已 **≥ 高水位** → 先用独立短超时连接执行 `PRAGMA wal_checkpoint(TRUNCATE)` 尝试回收；
3. 旧快照挡住回收、checkpoint 后 WAL 仍 ≥ 高水位 → **立即**返回
   `HTTP 503` 与 `Retry-After: 5`，JSON 为
   `{"ok": false, "retryable": true, "error": "...请等待备份结束后在原页面重试。"}`；
4. 判定在任何业务 SQL 之前执行，被拒时**镜像、副本数、管理方、认领与事件全部保持原样，也不写事件**；
5. `GET /api/state` 与 `GET /healthz` 是只读接口，**不经闸门、始终照常响应**，
   返回体里的 `wal` 字段实时给出 `wal_size_bytes / wal_high_watermark_bytes / writes_paused`；
6. 并发写请求由进程内同一把锁串行化“检查 → checkpoint → 放行/拒绝”，共同遵守同一条规则，不会出现部分写入；
7. 备份结束、旧快照释放后，值班员在原网页 toast 上点「备份已结束，重试」（或重新提交同一请求），
   闸门内的 checkpoint 随即把 WAL 截短到高水位以下，**恢复原有写入规则**。

### 可复现的长读事务本地操作

`app/scripts/long_read_tx.py` 用一个独立连接显式 `BEGIN` 并保持不提交，
真实模拟“备份连接保留旧快照”，并每 5 秒打印 WAL 大小与自己看到的旧快照视图。

```bash
# 方式一：Docker Compose（推荐，与演练页同一个容器内的 /data/deploy.db）
docker compose up --build
docker compose exec takeover-drill python /app/scripts/long_read_tx.py            # 默认持有 120 秒
docker compose exec takeover-drill python /app/scripts/long_read_tx.py /data/deploy.db 300

# 方式二：不用 Docker（DB_PATH 与本地 server.py 指向同一个库）
DB_PATH=./deploy.db python3 app/scripts/long_read_tx.py
python3 app/scripts/long_read_tx.py ./deploy.db 300
```

脚本运行期间，在 `/pipeline`、`/scaler` 页连续发布镜像或伸缩副本：

- 观察 `deploy.db-wal` 与页面状态卡的「WAL 高水位闸门」持续增长；
- 达到高水位后写请求立刻收到 503 可重试提示，页面出现「备份已结束，重试」按钮；
- 阻断期间状态查询、健康检查、页面轮询全部正常，镜像/副本数/认领/事件不变；
- 脚本结束（备份完成）后点重试 → 写入成功，WAL 被截短，恢复正常写入。

## 目录结构

```
.
├── docker-compose.yml          # 一键启动（命名卷持久化 SQLite）
├── app/
│   ├── Dockerfile              # python:3.11-slim + gunicorn
│   ├── requirements.txt
│   ├── server.py               # Flask 应用 + 状态机 + SQLite + WAL 高水位闸门
│   ├── scripts/
│   │   └── long_read_tx.py     # 备份长读事务本地复现脚本
│   ├── templates/              # 总览页 / 扩缩容器页 / 流水线页
│   └── static/                 # 轮询与交互 JS、样式
└── tests/
    ├── selftest.py             # 业务规则端到端自测（仅标准库）
    └── test_wal_gate.py        # WAL 高水位闸门与并发自测
```

## 用 Docker Compose 启动

```bash
docker compose up --build
# 打开：
#   http://localhost:8000/          总览（规则 + 全局状态 + 日志 + 重置）
#   http://localhost:8000/scaler    扩缩容器标签页
#   http://localhost:8000/pipeline  发布流水线标签页
```

SQLite 文件位于容器内 `/data/deploy.db`，挂载在命名卷 `drill-data` 上；
`docker compose restart` / 容器重建后，当前镜像、副本数、管理方、代次与日志均保留。

## 不用 Docker 的本地启动

```bash
python3 -m venv .venv
.venv/bin/pip install -r app/requirements.txt
DB_PATH=./deploy.db PORT=8000 WAL_HIGH_WATERMARK=65536 .venv/bin/python app/server.py
# WAL_HIGH_WATERMARK 可省略（默认 65536）；设为 0 关闭高水位闸门。
```

## 建议的双标签页演练路径

1. 分别在两个标签页打开 `/scaler` 与 `/pipeline`。
2. 扩缩容器点「读取副本数并认领」→ 两页均显示认领**有效**。
3. 流水线只换镜像提交 → 认领仍有效；再提交一次带副本数的发布 → 认领变**失效**（可再改回原值观察同样失效）。
4. 扩缩容器重新读取认领 → 流水线点「确认交接」→ 两页管理方均变为扩缩容器，镜像与副本数不变。
5. 流水线提交带副本数的发布单（哪怕同时换镜像）→ 整单 409 退回，镜像保持原样；只换镜像则成功。
6. 扩缩容器伸缩副本数成功；重启服务后刷新两页，状态保持。

## API 一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/state` | Deployment 状态 + 最近 30 条事件 + `wal` 闸门状态 |
| GET | `/healthz` | 健康检查（含 WAL 状态），阻断期间照常 200 |
| POST | `/api/reset` | 重置演练到初始状态 |
| POST | `/api/scaler/read` | 扩缩容器读取副本数并认领 |
| POST | `/api/scaler/scale` | 扩缩容器伸缩（交接前调用返回 409） |
| POST | `/api/handover` | 流水线确认交接（无有效认领返回 409） |
| POST | `/api/pipeline/release` | 流水线发布，body：`{"image": "..."}` 和/或 `{"replicas": n}` |

业务退回均为 HTTP 409 且返回 JSON `{"ok": false, "error": "..."}`，参数错误为 400；
**WAL 高水位阻断为 HTTP 503**，返回 `{"ok": false, "retryable": true, "error": "..."}`
并带 `Retry-After` 头。被业务退回的操作会写入事件日志；被高水位挡下的请求不产生任何写入。

## 自测

```bash
# 先启动服务，然后（业务规则，42 项断言）：
python3 tests/selftest.py            # 默认 http://127.0.0.1:8000
python3 tests/selftest.py http://127.0.0.1:8011

# WAL 高水位闸门（38 项断言，Flask 测试客户端 + 真实长读事务，无需起服务）：
python3 tests/test_wal_gate.py
```

- `selftest.py` 覆盖：初始状态、交接前越权伸缩、认领、改副本（含改回原值）失效、
  只换镜像认领保留、无认领交接拒绝、交接保留状态、迟到发布整单退回且镜像不变、
  交接后独占伸缩、参数校验、页面可访问性。
- `test_wal_gate.py` 覆盖：单写越过高水位、越过后续写立即 503、阻断期间五项数据与事件不变、
  状态/健康检查照常、8 线程并发共 40 次写入只出现 200/503 且无部分写入、
  备份结束后原请求重试成功且 WAL 截短、`WAL_HIGH_WATERMARK=0` 关闭闸门。
