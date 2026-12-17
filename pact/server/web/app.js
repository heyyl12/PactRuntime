const state = {
  token: "",
  actor: null,
  permissions: [],
  runs: [],
  filter: "all",
  selectedRunId: null,
  selectedDetail: null,
  modalMode: "event",
};

const el = (id) => document.getElementById(id);

function esc(value) {
  return String(value ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function prettyJson(obj) {
  if (obj === null || obj === undefined) return "";
  if (typeof obj === "string") return obj;
  try {
    return JSON.stringify(obj, null, 2);
  } catch {
    return String(obj);
  }
}

async function api(path, options = {}) {
  const headers = { "Content-Type": "application/json" };
  if (state.token) headers.Authorization = "Bearer " + state.token;
  const res = await fetch(path, {
    headers,
    ...options,
  });
  const data = await res.json();
  if (!res.ok) {
    throw Object.assign(new Error(data.error || `HTTP ${res.status}`), {status: res.status});
  }
  return data;
}

async function refreshMetrics() {
  const m = await api("/api/metrics");
  state.actor = m.actor;
  state.memoryEnabled = m.memory_enabled;
  state.permissions = m.permissions || [];
  if (state.actor) {
    el("signOut").textContent = `${m.workspace} · ${m.actor} · 退出`;
    for (const id of ["btnResumeAll", "btnDemoBatch", "btnInjectEvent", "btnNewChat", "takeoverForm"]) {
      el(id).classList.toggle("hidden", !state.permissions.includes("submit"));
    }
  }
  el("modeBadge").textContent = `${m.scenario} · ${m.mode.toUpperCase()} (${m.model})`;
  document.querySelectorAll("[data-preset]").forEach((btn, i) => {
    btn.hidden = !m.examples[i];
    btn.dataset.preset = m.examples[i] || "";
  });
  el("modalText").placeholder = m.examples[0];
  el("kpiTotalRuns").textContent = m.total_runs ?? 0;
  const evCnt = m.by_trigger?.event ?? 0;
  const chCnt = m.by_trigger?.chat ?? 0;
  el("kpiTriggerSplit").textContent = `Event ${evCnt} · Chat ${chCnt}`;
  el("kpiPending").textContent = m.pending_approvals ?? 0;
  el("kpiAutoRate").textContent = `${Math.round((m.auto_closed_rate ?? 0) * 100)}%`;
  el("kpiAutoCount").textContent = `${m.auto_closed_runs ?? 0} 笔无需打扰人工`;
  el("kpiBlocks").textContent = m.policy_blocks ?? 0;
  el("kpiBreakers").textContent = `熔断 ${m.breaker_events ?? 0} 次`;
  el("kpiRollbacks").textContent = m.rolled_back_actions ?? 0;
  el("kpiCommitted").textContent = `已提交写操作 ${m.committed_actions ?? 0}`;
  el("kpiTokens").textContent = m.total_tokens ?? 0;
  el("kpiWorkers").textContent = `Active Worker: ${m.active_workers ?? 0}`;
}

async function refreshRuns() {
  const data = await api("/api/runs");
  state.runs = data.runs || [];
  renderRunList();
  if (!state.selectedRunId && state.runs.length > 0) {
    await selectRun(state.runs[0].run_id);
  }
}

function filteredRuns() {
  if (state.filter === "all") return state.runs;
  if (state.filter === "parked") return state.runs.filter((r) => r.status === "parked");
  return state.runs.filter((r) => r.trigger_type === state.filter);
}

function renderRunList() {
  const list = filteredRuns();
  el("runCountBadge").textContent = list.length;
  const container = el("runList");
  if (!list.length) {
    container.innerHTML = `<div class="empty-hint">当前筛选下暂无任务。</div>`;
    return;
  }
  container.innerHTML = list
    .map((r) => {
      const selected = r.run_id === state.selectedRunId ? "selected" : "";
      const trigLabel = r.trigger_type === "event" ? "EVENT" : "CHAT";
      const trigCls = r.trigger_type === "event" ? "trigger-event" : "trigger-chat";
      return `
        <div class="run-item ${selected}" data-run-id="${esc(r.run_id)}">
          <div class="run-item-top">
            <span class="pill ${trigCls}">${trigLabel}</span>
            <span class="pill status-${esc(r.status)}">${esc(r.status)}</span>
          </div>
          <div class="run-item-id">${esc(r.run_id)}${r.request_id ? ` · ${esc(r.request_id)}` : ""}</div>
          <div class="run-item-meta">
            <span>Steps: ${r.step_count} · Writes: ${r.write_count}</span>
            <span>${(r.input_tokens || 0) + (r.output_tokens || 0)} tok</span>
          </div>
        </div>
      `;
    })
    .join("");

  container.querySelectorAll(".run-item").forEach((node) => {
    node.addEventListener("click", () => selectRun(node.dataset.runId));
  });
}

async function selectRun(runId) {
  state.selectedRunId = runId;
  renderRunList();
  const detail = await api(`/api/runs/${encodeURIComponent(runId)}`);
  state.selectedDetail = detail;
  renderDetail(detail);
}

function renderDetail(detail) {
  const { run, entries, actions } = detail;
  el("detailTitle").textContent = run.run_id;
  el("detailSubtitle").textContent = run.request_id ? ` (${run.request_id})` : "";
  el("detailBadges").innerHTML = `
    <span class="pill ${run.trigger_type === "event" ? "trigger-event" : "trigger-chat"}">${esc(run.trigger_type)}</span>
    <span class="pill status-${esc(run.status)}">${esc(run.status)}</span>
  `;

  // Parked approval / breaker card
  const parkCard = el("parkCard");
  if (run.status === "parked" && run.parked_signal_key) {
    const p = run.parked_payload || {};
    const isTurnPark = p.kind === "turn_park";
    const diffHtml = p.diff
      ? `
        <div class="diff-grid">
          <div class="diff-box"><strong>Before</strong>\n${esc(prettyJson(p.diff.before ?? p.before_snapshot))}</div>
          <div class="diff-box"><strong>After (Dry-Run)</strong>\n${esc(prettyJson(p.diff.after ?? p.diff))}</div>
        </div>
      `
      : `<div class="code-block">${esc(prettyJson(p))}</div>`;

    parkCard.classList.remove("hidden");
    parkCard.innerHTML = `
      <div class="park-card-head">
        <strong>${isTurnPark ? "熔断挂起 · 等待人工接管" : "L2 高危写操作挂起 · 等待审批"}</strong>
        <span class="pill status-parked">${esc(p.risk || "PARKED")} · ${esc(run.parked_signal_key)}</span>
      </div>
      <div class="muted">${isTurnPark ? esc(p.reason || "") : `工具: ${esc(p.tool || run.parked_signal_key)} | 参数: ${esc(prettyJson(p.args || {}))}`}</div>
      ${diffHtml}
      <div class="park-actions">
        <button class="btn btn-success btn-sm" id="btnApprovePark">${isTurnPark ? "继续执行" : "批准执行 (Approve)"}</button>
        <button class="btn btn-danger btn-sm" id="btnRejectPark">${isTurnPark ? "终止任务 (Halt)" : "拒绝动作 (Reject)"}</button>
      </div>
    `;
    if (state.actor && !isTurnPark) {
      parkCard.querySelector(".park-actions").textContent = "等待另一位有权限的成员审批";
    } else {
      el("btnApprovePark").addEventListener("click", () =>
        sendParkDecision(run.run_id, run.parked_signal_key, true, isTurnPark)
      );
      el("btnRejectPark").addEventListener("click", () =>
        sendParkDecision(run.run_id, run.parked_signal_key, false, isTurnPark)
      );
    }
  } else {
    parkCard.classList.add("hidden");
    parkCard.innerHTML = "";
  }

  // Timeline
  const timeline = el("timeline");
  if (!entries.length) {
    timeline.innerHTML = `<div class="empty-hint">暂无执行记录。</div>`;
  } else {
    timeline.innerHTML = entries
      .filter((e) => e.kind !== "tool_intent")
      .map((e) => {
        const c = e.content || {};
        let body = "";
        if (e.kind === "user" || e.kind === "system_note") {
          body = `<div class="entry-body">${esc(c.text || "")}</div>`;
        } else if (e.kind === "input_decision") {
          body = `<div class="entry-body">意图 ${esc(c.intent || "unknown")} · ${esc(c.action)}</div>`;
        } else if (e.kind === "assistant") {
          const calls = (c.tool_calls || [])
            .map((tc) => `${tc.name}(${JSON.stringify(tc.args)})`)
            .join("\n");
          body = `
            ${c.text ? `<div class="entry-body">${esc(c.text)}</div>` : ""}
            ${calls ? `<div class="code-block">Tool Calls:\n${esc(calls)}</div>` : ""}
          `;
        } else if (e.kind === "tool_result") {
          body = `
            <div class="entry-body"><strong>${esc(c.name)}</strong> ${c.is_error ? "(ERROR)" : ""}</div>
            <div class="code-block">${esc(c.output || "")}</div>
          `;
        } else if (e.kind === "policy_block") {
          body = `<div class="entry-body"><strong>[执行拦截]</strong> ${esc(c.name)}: ${esc(c.reason)}</div>`;
        } else {
          body = `<div class="code-block">${esc(prettyJson(c))}</div>`;
        }
        return `
          <div class="entry-card entry-${esc(e.kind)}">
            <div class="entry-head">
              <span>#${e.seq} · ${esc(e.kind.toUpperCase())}</span>
              <span>${new Date((e.created_at || 0) * 1000).toLocaleTimeString()}</span>
            </div>
            ${body}
          </div>
        `;
      })
      .join("");
    timeline.scrollTop = timeline.scrollHeight;
  }

  // Takeover bar enabled for any selected run
  el("takeoverInput").disabled = false;
  el("takeoverBtn").disabled = run.status === "running";

  // Action Ledger & Saga Rollback
  const canCompensate = (a) => (!state.actor || (state.permissions.includes("rollback") &&
    !["queued", "running", "parked"].includes(run.status))) &&
    ["committed", "rollback_failed"].includes(a.status) && a.comp_tool;
  const hasCommitted = actions.some(canCompensate);
  const btnRbRun = el("btnRollbackRun");
  btnRbRun.classList.toggle("hidden", !hasCommitted);
  btnRbRun.onclick = () => triggerRollback(run.run_id, null);

  const ledger = el("ledgerList");
  const statusLabels = {
    committed: "已提交", rolled_back: "已回滚", rollback_failed: "回滚失败",
    failed: "执行失败", uncertain: "待核实", parked: "待审批", approved: "已批准待执行",
    rejected: "已拒绝", cancelled: "已取消", expired: "已过期", intent: "待确认结果",
  };
  el("actionProgress").textContent = Object.entries(detail.progress.counts)
    .map(([status, count]) => `${statusLabels[status] || status} ${count}`).join(" · ");
  if (!actions.length) {
    ledger.innerHTML = `<div class="empty-hint">该任务暂无写操作账本记录。</div>`;
  } else {
    ledger.innerHTML = actions
      .map((a) => {
        const canRb = canCompensate(a);
        return `
          <div class="ledger-card">
            <div class="ledger-head">
              <strong>#${a.id} ${esc(a.tool_name)}</strong>
              <span class="pill status-${esc(a.status)}">${esc(a.status)}</span>
            </div>
            <div class="muted">Risk: ${esc(a.risk_level)} · Idem: ${esc((a.idempotency_key || "").slice(0, 12))}…</div>
            <div class="code-block">Args: ${esc(prettyJson(a.args))}</div>
            ${a.before_snapshot ? `<div class="code-block">Snapshot: ${esc(prettyJson(a.before_snapshot))}</div>` : ""}
            ${
              canRb
                ? `<div style="margin-top:8px;"><button class="btn btn-danger btn-xs" data-rb-action="${a.id}">${a.status === "rollback_failed" ? "重试补偿" : "回滚此步"} (${esc(a.comp_tool)})</button></div>`
                : ""
            }
          </div>
        `;
      })
      .join("");
    ledger.querySelectorAll("[data-rb-action]").forEach((btn) => {
      btn.addEventListener("click", () => triggerRollback(run.run_id, Number(btn.dataset.rbAction)));
    });
  }
}

async function sendParkDecision(runId, signalKey, approved, isTurnPark) {
  const payload = isTurnPark
    ? { action: approved ? "continue" : "halt", approved }
    : { approved, reason: approved ? "Approved in console" : "Rejected in console" };
  await api(`/api/runs/${encodeURIComponent(runId)}/signal`, {
    method: "POST",
    body: JSON.stringify({ signal_key: signalKey, payload }),
  });
  await refreshAll();
}

async function triggerRollback(runId, actionId) {
  await api(`/api/runs/${encodeURIComponent(runId)}/rollback`, {
    method: "POST",
    body: JSON.stringify(actionId ? { action_id: actionId } : {}),
  });
  await refreshAll();
}

async function refreshAll() {
  await refreshMetrics();
  if (state.permissions.includes("approve")) {
    const {approvals} = await api("/api/approvals");
    const panel = el("approvals");
    panel.classList.toggle("hidden", !approvals.length);
    panel.replaceChildren();
    for (const item of approvals) {
      const card = document.createElement("article");
      card.className = "ledger-card";
      card.innerHTML = `<strong>待我审批 · ${esc(item.applicant)} · ${esc(item.tool)}</strong>
        <div class="code-block">${esc(prettyJson({args: item.args, diff: item.diff}))}</div>`;
      for (const accept of [true, false]) {
        const btn = document.createElement("button");
        btn.className = "btn " + (accept ? "btn-success" : "btn-danger");
        btn.textContent = accept ? "批准" : "拒绝";
        btn.onclick = () => sendParkDecision(item.run_id, item.signal_key, accept, false);
        card.append(btn);
      }
      panel.append(card);
    }
  }
  await refreshRuns();
  if (state.selectedRunId) {
    await selectRun(state.selectedRunId);
  }
}

function openModal(mode) {
  state.modalMode = mode;
  el("modalTitle").textContent = mode === "event" ? "触发单条后台事件" : "发起对话协同任务";
  el("modalText").value = "";
  el("modalReqId").value = "";
  el("modalSession").value = "";
  for (const id of ["modalSession", "sessionField"]) {
    el(id).classList.toggle("hidden", mode !== "chat" || !state.memoryEnabled);
  }
  el("modalBackdrop").classList.remove("hidden");
}

function closeModal() {
  el("modalBackdrop").classList.add("hidden");
}

function connectSSE() {
  const es = new EventSource("/api/stream");
  const ind = el("sseStatus");
  const lbl = el("sseLabel");

  es.addEventListener("connected", () => {
    ind.classList.add("connected");
    lbl.textContent = "SSE 实时已连接";
  });
  es.onerror = () => {
    ind.classList.remove("connected");
    lbl.textContent = "SSE 重连中...";
  };
  const onUpdate = async (ev) => {
    try {
      const data = JSON.parse(ev.data || "{}");
      await refreshMetrics();
      await refreshRuns();
      const targetId = data.run_id || data.run?.run_id;
      if (state.selectedRunId && (!targetId || targetId === state.selectedRunId)) {
        await selectRun(state.selectedRunId);
      }
    } catch {
      // ignore transient parse errors
    }
  };
  es.addEventListener("run_updated", onUpdate);
  es.addEventListener("entry", onUpdate);
  es.addEventListener("metrics_updated", () => refreshMetrics());
}

function bindUI() {
  el("filterTabs").querySelectorAll(".tab").forEach((btn) => {
    btn.addEventListener("click", () => {
      el("filterTabs").querySelectorAll(".tab").forEach((t) => t.classList.remove("active"));
      btn.classList.add("active");
      state.filter = btn.dataset.filter;
      renderRunList();
    });
  });

  el("btnDemoBatch").addEventListener("click", async () => {
    const res = await api("/api/demo/inject", { method: "POST", body: "{}" });
    const first = res.submitted?.[0]?.run?.run_id;
    await refreshAll();
    if (first) await selectRun(first);
  });

  el("btnInjectEvent").addEventListener("click", () => openModal("event"));
  el("btnNewChat").addEventListener("click", () => openModal("chat"));
  el("btnResumeAll").addEventListener("click", async () => {
    await api("/api/runs/resume", { method: "POST", body: "{}" });
    await refreshAll();
  });

  el("modalClose").addEventListener("click", closeModal);
  el("modalCancel").addEventListener("click", closeModal);
  document.querySelectorAll("[data-preset]").forEach((btn) => {
    btn.addEventListener("click", () => {
      el("modalText").value = btn.dataset.preset;
    });
  });

  el("modalForm").addEventListener("submit", async (e) => {
    e.preventDefault();
    const text = el("modalText").value.trim();
    const reqId = el("modalReqId").value.trim() || undefined;
    if (!text) return;
    let newRunId = null;
    if (state.modalMode === "event") {
      const res = await api("/api/events", {
        method: "POST",
        body: JSON.stringify({ text, request_id: reqId }),
      });
      newRunId = res.submitted?.[0]?.run?.run_id;
    } else {
      const res = await api("/api/chat", {
        method: "POST",
        body: JSON.stringify({ text, request_id: reqId, session_id: el("modalSession").value.trim() || undefined }),
      });
      newRunId = res.run?.run_id;
    }
    closeModal();
    await refreshRuns();
    if (newRunId) await selectRun(newRunId);
  });

  el("takeoverForm").addEventListener("submit", async (e) => {
    e.preventDefault();
    if (!state.selectedRunId) return;
    const text = el("takeoverInput").value.trim();
    if (!text) return;
    el("takeoverInput").value = "";
    await api(`/api/runs/${encodeURIComponent(state.selectedRunId)}/takeover`, {
      method: "POST",
      body: JSON.stringify({ text }),
    });
    await refreshAll();
  });
}

async function startConsole() {
  try {
    await refreshAll();
  } catch (err) {
    if (err.status !== 401) throw err;
    if (state.token) el("loginMessage").textContent = "令牌无效，请重新输入。";
    state.token = "";
    if (!el("signIn").open) el("signIn").showModal();
    return;
  }
  el("signIn").close();
  bindUI();
  if (!state.token) return connectSSE();
  el("signOut").classList.remove("hidden");
  el("signOut").onclick = () => location.reload();
  el("sseLabel").textContent = "每 5 秒刷新";
  // Native EventSource cannot send a Bearer header. Keep tokens out of URLs.
  async function poll() {
    try {
      await refreshAll();
    } catch (err) {
      if (err.status === 401) return location.reload();
    }
    setTimeout(poll, 5000);
  }
  setTimeout(poll, 5000);
}

el("signIn").oncancel = (event) => event.preventDefault();
el("signInForm").onsubmit = (event) => {
  event.preventDefault();
  state.token = el("accessToken").value.trim();
  el("accessToken").value = "";
  startConsole();
};
startConsole();
