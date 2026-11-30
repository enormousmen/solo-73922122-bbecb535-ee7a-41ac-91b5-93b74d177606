// 两个标签页共用：每 2 秒轮询 /api/state，操作后立即刷新。
const ROLE = window.ROLE;

let lastEventCount = 0;

function el(id) {
  return document.getElementById(id);
}

function toast(message, ok = true) {
  const box = el("toast");
  if (!box) return;
  box.textContent = message;
  box.className = `toast ${ok ? "ok" : "err"}`;
  clearTimeout(box._timer);
  box._timer = setTimeout(() => box.classList.add("hidden"), 5000);
}

async function callApi(url, body) {
  const resp = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body || {}),
  });
  const data = await resp.json();
  if (!resp.ok || data.ok === false) {
    const err = new Error(data.error || `HTTP ${resp.status}`);
    err.payload = data;
    throw err;
  }
  return data;
}

function renderState(data) {
  const d = data.deployment;
  el("st-image").textContent = d.image;
  el("st-replicas").textContent = d.replicas;
  el("st-gen").textContent = d.replica_gen;
  el("st-updated").textContent = d.updated_at;
  el("st-manager").innerHTML = d.manager === "autoscaler"
    ? '<span class="badge manager-autoscaler">扩缩容器 autoscaler</span>'
    : '<span class="badge manager-pipeline">发布流水线 pipeline</span>';

  const claimEl = el("st-claim");
  if (!d.claim) {
    claimEl.innerHTML = '<span class="badge claim-none">无认领</span>';
  } else if (d.claim.valid) {
    claimEl.innerHTML =
      `<span class="badge claim-valid">有效</span> 认领副本数=${d.claim.replicas}（代次 ${d.claim.gen}）`;
  } else {
    claimEl.innerHTML =
      `<span class="badge claim-invalid">已失效</span> 认领副本数=${d.claim.replicas}` +
      `（代次 ${d.claim.gen}），当前代次 ${d.replica_gen}，需重新读取`;
  }

  // 角色相关控件状态
  if (ROLE === "scaler") {
    const hint = el("scale-hint");
    if (hint) {
      hint.textContent = d.manager === "autoscaler"
        ? "已交接，可伸缩副本数。"
        : "尚未交接：此时提交伸缩会被拒绝。";
    }
  }
  if (ROLE === "pipeline") {
    const btn = el("handover-btn");
    if (btn) btn.disabled = !(d.claim && d.claim.valid) || d.manager === "autoscaler";
    const hint = el("release-hint");
    if (hint) {
      hint.textContent = d.manager === "autoscaler"
        ? "已交接：只换镜像可正常发布；发布单里一旦带副本数，整单退回且镜像不变。"
        : "接管前：镜像与副本数均可发布；任何副本写入都会使扩缩容器的认领失效。";
    }
    const imgInput = el("release-image");
    if (imgInput && document.activeElement !== imgInput && !imgInput.value) {
      imgInput.placeholder = `当前镜像：${d.image}`;
    }
  }

  // 事件表
  const body = el("events-body");
  if (body) {
    if (!data.events.length) {
      body.innerHTML = '<tr><td colspan="5" class="muted">暂无日志</td></tr>';
    } else {
      body.innerHTML = data.events.map((e) => `
        <tr>
          <td class="mono">${e.ts}</td>
          <td class="tag-actor tag-actor-${e.actor}">${
            { scaler: "扩缩容器", pipeline: "流水线", system: "系统" }[e.actor] || e.actor
          }</td>
          <td class="mono">${e.action}</td>
          <td class="tag-result-${e.result}">${e.result === "success" ? "成功" : "退回"}</td>
          <td>${e.detail}</td>
        </tr>`).join("");
    }
  }
}

async function refresh() {
  try {
    const resp = await fetch("/api/state");
    const data = await resp.json();
    renderState(data);
  } catch (err) {
    // 网络抖动时静默，等下一轮
  }
}

function bind() {
  const safe = async (fn, okMsg) => {
    try {
      const data = await fn();
      renderState(data);
      if (okMsg) toast(okMsg, true);
    } catch (err) {
      toast(err.message, false);
      if (err.payload) renderState(err.payload);
      else refresh();
    }
  };

  const readBtn = el("read-btn");
  if (readBtn) {
    readBtn.addEventListener("click", () =>
      safe(() => callApi("/api/scaler/read"), "已读取副本数并认领"));
  }

  const scaleBtn = el("scale-btn");
  if (scaleBtn) {
    scaleBtn.addEventListener("click", () => {
      const value = el("scale-replicas").value;
      if (value === "") return toast("请输入目标副本数", false);
      const n = Number(value);
      if (!Number.isInteger(n) || n < 0) return toast("副本数必须是 >= 0 的整数", false);
      safe(() => callApi("/api/scaler/scale", { replicas: n }), "伸缩已提交");
    });
  }

  const releaseBtn = el("release-btn");
  if (releaseBtn) {
    releaseBtn.addEventListener("click", () => {
      const image = el("release-image").value.trim();
      const repRaw = el("release-replicas").value;
      const payload = {};
      if (image) payload.image = image;
      if (repRaw !== "") {
        const n = Number(repRaw);
        if (!Number.isInteger(n) || n < 0) return toast("副本数必须是 >= 0 的整数", false);
        payload.replicas = n;
      }
      if (!image && repRaw === "") return toast("发布单为空：至少填写镜像或副本数", false);
      safe(
        () => callApi("/api/pipeline/release", payload),
        repRaw !== "" ? "发布单已提交（含副本数）" : "镜像发布已提交"
      );
    });
  }

  const handoverBtn = el("handover-btn");
  if (handoverBtn) {
    handoverBtn.addEventListener("click", () =>
      safe(() => callApi("/api/handover"), "交接完成，扩缩容器成为管理方"));
  }

  const resetBtn = el("reset-btn");
  if (resetBtn) {
    resetBtn.addEventListener("click", () => {
      if (!window.confirm("确认重置演练？所有状态与日志将清空。")) return;
      safe(() => callApi("/api/reset"), "演练已重置");
    });
  }
}

bind();
refresh();
setInterval(refresh, 2000);
