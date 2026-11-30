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

## 目录结构

```
.
├── docker-compose.yml          # 一键启动（命名卷持久化 SQLite）
├── app/
│   ├── Dockerfile              # python:3.11-slim + gunicorn
│   ├── requirements.txt
│   ├── server.py               # Flask 应用 + 状态机 + SQLite
│   ├── templates/              # 总览页 / 扩缩容器页 / 流水线页
│   └── static/                 # 轮询与交互 JS、样式
└── tests/
    └── selftest.py             # 端到端自测（仅标准库）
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
DB_PATH=./deploy.db PORT=8000 .venv/bin/python app/server.py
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
| GET | `/api/state` | Deployment 状态 + 最近 30 条事件 |
| POST | `/api/reset` | 重置演练到初始状态 |
| POST | `/api/scaler/read` | 扩缩容器读取副本数并认领 |
| POST | `/api/scaler/scale` | 扩缩容器伸缩（交接前调用返回 409） |
| POST | `/api/handover` | 流水线确认交接（无有效认领返回 409） |
| POST | `/api/pipeline/release` | 流水线发布，body：`{"image": "..."}` 和/或 `{"replicas": n}` |

所有退回均为 HTTP 409 且返回 JSON `{"ok": false, "error": "..."}`，参数错误为 400；
被退回的操作也会写入事件日志，便于在页面上复盘。

## 自测

```bash
# 先启动服务，然后：
python3 tests/selftest.py            # 默认 http://127.0.0.1:8000
python3 tests/selftest.py http://127.0.0.1:8011
```

覆盖 42 项断言：初始状态、交接前越权伸缩、认领、改副本（含改回原值）失效、
只换镜像认领保留、无认领交接拒绝、交接保留状态、迟到发布整单退回且镜像不变、
交接后独占伸缩、参数校验、页面可访问性。
