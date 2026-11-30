"""接管演练端到端自测脚本（标准库实现，无需第三方依赖）。

用法：
    python tests/selftest.py [BASE_URL]

默认对 http://127.0.0.1:8000 执行全流程断言，覆盖：
1. 初始状态与重置
2. 交接前扩缩容器伸缩被拒
3. 读取认领 → 有效
4. 流水线改副本数（含改回原值）→ 认领失效，必须重新认领
5. 只换镜像 → 认领保持有效
6. 无有效认领先交接 → 拒绝
7. 重新认领 → 交接成功，保留镜像与副本数
8. 迟到发布：带副本数整单退回且镜像不变
9. 交接后只换镜像照常生效
10. 交接后扩缩容器伸缩成功，流水线再发副本仍被拒
"""

import json
import sys
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"

PASSED = 0
FAILED = 0


def call(method, path, payload=None, expect_status=None):
    url = BASE + path
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            status = resp.status
            raw = resp.read().decode()
    except urllib.error.HTTPError as e:
        status = e.code
        raw = e.read().decode()
    try:
        body = json.loads(raw)
    except json.JSONDecodeError:
        body = {"_raw": raw[:200]}
    if expect_status is not None and status != expect_status:
        raise AssertionError(f"{method} {path} 期望 HTTP {expect_status}，实际 {status}：{body}")
    return status, body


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


def main():
    section("0. 重置演练")
    _, body = call("POST", "/api/reset", {}, 200)
    d = body["deployment"]
    check("初始管理方=pipeline", d["manager"] == "pipeline", str(d))
    check("初始副本数=3", d["replicas"] == 3, str(d))
    check("初始无认领", d["claim"] is None, str(d))
    check("初始代次=0", d["replica_gen"] == 0, str(d))
    image_v1 = d["image"]

    section("1. 交接前扩缩容器无权伸缩（被拒且状态不变）")
    status, body = call("POST", "/api/scaler/scale", {"replicas": 5}, 409)
    check("伸缩返回 409", status == 409)
    check("拒绝后副本数仍为 3", body["deployment"]["replicas"] == 3)
    check("拒绝后管理方仍为 pipeline", body["deployment"]["manager"] == "pipeline")

    section("2. 扩缩容器读取并认领")
    _, body = call("POST", "/api/scaler/read", {}, 200)
    d = body["deployment"]
    check("认领副本数=3", d["claim"] and d["claim"]["replicas"] == 3, str(d["claim"]))
    check("认领有效", d["claim"] and d["claim"]["valid"] is True)

    section("3. 流水线改副本数 3→4：认领失效（代次推进）")
    _, body = call("POST", "/api/pipeline/release", {"replicas": 4}, 200)
    d = body["deployment"]
    check("副本数=4", d["replicas"] == 4)
    check("代次推进到 1", d["replica_gen"] == 1)
    check("认领标记为失效", d["claim"] and d["claim"]["valid"] is False)

    section("4. 无有效认领先交接：拒绝")
    status, body = call("POST", "/api/handover", {}, 409)
    check("交接返回 409", status == 409)
    check("管理方仍为 pipeline", body["deployment"]["manager"] == "pipeline")

    section("5. 改回原值 4→3：认领仍然失效（改回也必须重新认领）")
    _, body = call("POST", "/api/pipeline/release", {"replicas": 3}, 200)
    d = body["deployment"]
    check("副本数回到 3", d["replicas"] == 3)
    check("代次继续推进到 2", d["replica_gen"] == 2)
    check("旧认领仍失效", d["claim"] and d["claim"]["valid"] is False)

    section("6. 重新读取认领，然后只换镜像：认领继续有效")
    _, body = call("POST", "/api/scaler/read", {}, 200)
    check("重新认领且有效", body["deployment"]["claim"]["valid"] is True)
    image_v2 = "registry.example/app:2.0.0"
    _, body = call("POST", "/api/pipeline/release", {"image": image_v2}, 200)
    d = body["deployment"]
    check("镜像已更新", d["image"] == image_v2, d["image"])
    check("副本数保持 3", d["replicas"] == 3)
    check("代次保持 2（未推进）", d["replica_gen"] == 2)
    check("认领仍然有效", d["claim"] and d["claim"]["valid"] is True)

    section("7. 流水线确认交接：保留镜像与副本数")
    _, body = call("POST", "/api/handover", {}, 200)
    d = body["deployment"]
    check("管理方切换为 autoscaler", d["manager"] == "autoscaler", str(d))
    check("交接保留镜像", d["image"] == image_v2)
    check("交接保留副本数 3", d["replicas"] == 3)
    check("交接后认领记录清空", d["claim"] is None)

    section("8. 迟到发布①：只换镜像 → 照常生效")
    image_v3 = "registry.example/app:2.1.0"
    _, body = call("POST", "/api/pipeline/release", {"image": image_v3}, 200)
    check("镜像更新为 2.1.0", body["deployment"]["image"] == image_v3)
    check("副本数仍为 3", body["deployment"]["replicas"] == 3)

    section("9. 迟到发布②：带副本数 → 整单退回，镜像保持原样")
    status, body = call(
        "POST",
        "/api/pipeline/release",
        {"image": "registry.example/app:9.9.9", "replicas": 7},
        409,
    )
    d = body["deployment"]
    check("发布返回 409", status == 409)
    check("镜像保持 2.1.0（未被发布单改动）", d["image"] == image_v3, d["image"])
    check("副本数保持 3", d["replicas"] == 3)
    check("管理方仍为 autoscaler", d["manager"] == "autoscaler")

    section("10. 迟到发布③：只带副本数无镜像 → 同样整单退回")
    status, body = call("POST", "/api/pipeline/release", {"replicas": 9}, 409)
    check("返回 409 且副本数仍为 3", status == 409 and body["deployment"]["replicas"] == 3)

    section("11. 交接后扩缩容器独占伸缩权")
    _, body = call("POST", "/api/scaler/scale", {"replicas": 5}, 200)
    d = body["deployment"]
    check("扩缩容器伸缩成功：副本数=5", d["replicas"] == 5)
    check("伸缩推进代次", d["replica_gen"] == 3)
    status, body = call("POST", "/api/pipeline/release", {"replicas": 2}, 409)
    check("流水线再发副本仍被拒且副本数=5", status == 409 and body["deployment"]["replicas"] == 5)

    section("12. 参数校验")
    status, _ = call("POST", "/api/pipeline/release", {}, 400)
    check("空发布单 400", status == 400)
    status, _ = call("POST", "/api/pipeline/release", {"replicas": -1}, 400)
    check("负数副本数 400", status == 400)
    status, _ = call("POST", "/api/scaler/scale", {"replicas": "x"}, 400)
    check("非整数副本数 400", status == 400)

    section("13. 页面可访问")
    for path in ("/", "/scaler", "/pipeline"):
        status, _ = call("GET", path)
        check(f"GET {path} → 200", status == 200)

    print(f"\n结果：{PASSED} 通过 / {FAILED} 失败")
    if FAILED:
        sys.exit(1)


if __name__ == "__main__":
    main()
