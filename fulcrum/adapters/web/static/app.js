(() => {
  const state = {
    token: new URLSearchParams(location.search).get("token") || localStorage.getItem("fulcrum_token") || "",
    view: "chat", // chat | decisions | audits | gateway | setup
    activeSeatId: "chief",
    preflight: { ready: true, missing: [], checks: [], settings: {} },
    fleet: { node_name: "", seats: [], gateway: { pool: [] }, pending_decisions_count: 0 },
    messagesBySeat: {},
    decisions: [],
    audits: [],
    stream: [],
    sse: null,
    firstLoadDone: false,
  };

  if (new URLSearchParams(location.search).get("token")) {
    localStorage.setItem("fulcrum_token", state.token);
  }

  const $ = (id) => document.getElementById(id);

  function escapeHtml(str) {
    return String(str || "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function renderRichText(str) {
    return escapeHtml(str)
      .replace(/`([^`]+)`/g, "<code>$1</code>")
      .replace(/\*\*([^*]+)\*\*/g, "<strong>$1</strong>");
  }

  function fmtTime(ts) {
    if (!ts) return "";
    const d = new Date(ts * 1000);
    return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
  }

  async function api(path, opts = {}) {
    const headers = Object.assign({ "Content-Type": "application/json" }, opts.headers || {});
    if (state.token) headers["Authorization"] = `Bearer ${state.token}`;
    const res = await fetch(path, Object.assign({}, opts, { headers }));
    if (res.status === 401) {
      openAuthModal();
      throw new Error("Unauthorized");
    }
    const data = await res.json();
    if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
    return data;
  }

  function openAuthModal() {
    $("auth-token-input").value = state.token;
    $("auth-modal").classList.remove("hidden");
  }

  function closeAuthModal() {
    $("auth-modal").classList.add("hidden");
  }

  function renderSetupBanner() {
    const pf = state.preflight || { ready: true, checks: [] };
    const banner = $("setup-banner");
    const badge = $("badge-setup");
    if (pf.ready) {
      banner.classList.add("hidden");
      badge.classList.add("hidden");
    } else {
      const missingTitles = (pf.checks || [])
        .filter((c) => c.required && !c.ok)
        .map((c) => c.title)
        .join(", ");
      $("setup-banner-text").textContent = `⚠️ Local setup incomplete (${missingTitles || "check settings"}) — complete setup to unlock agent execution.`;
      banner.classList.remove("hidden");
      badge.classList.remove("hidden");
    }
  }

  function renderSidebar() {
    $("node-name").textContent = state.fleet.node_name || "local";
    const pending = state.decisions.filter((d) => d.status === "pending").length;
    const badge = $("badge-decisions");
    badge.textContent = String(pending);
    badge.classList.toggle("hidden", pending === 0);

    const gwSlot = (state.fleet.gateway && state.fleet.gateway.active_slot) || "none";
    $("gw-pill").textContent = gwSlot;

    const listEl = $("seat-list");
    listEl.innerHTML = "";
    const filterEl = $("telemetry-filter");
    const prevFilter = filterEl.value;
    filterEl.innerHTML = `<option value="">All Seats</option>`;

    (state.fleet.seats || []).forEach((seat) => {
      const btn = document.createElement("button");
      btn.className = "nav-item" + (state.view === "chat" && state.activeSeatId === seat.id ? " active" : "");
      const warmIcon = seat.state === "warm_standby" ? " 🔥" : seat.needs_attention ? " ⚠️" : "";
      const qBadge = seat.queued_count > 0 ? `<span class="badge badge-warn">+${seat.queued_count}</span>` : "";
      const wtInfo =
        seat.active_worktrees && seat.active_worktrees.length
          ? `🌿 ${seat.active_worktrees[0].branch}`
          : "";
      const step = wtInfo || (seat.latest_task && seat.latest_task.last_step) || `${seat.runtime_provider || "claude"} · ${seat.permission_mode || "safe"}`;
      btn.innerHTML = `
        <span class="state-dot ${escapeHtml(seat.state)}"></span>
        <div class="seat-meta">
          <span class="nav-title">${escapeHtml(seat.name)}${warmIcon}</span>
          <span class="seat-step">${escapeHtml(step)}</span>
        </div>
        ${qBadge}
      `;
      btn.onclick = () => selectSeat(seat.id);
      listEl.appendChild(btn);

      const opt = document.createElement("option");
      opt.value = seat.id;
      opt.textContent = seat.name;
      filterEl.appendChild(opt);
    });
    filterEl.value = prevFilter;

    document.querySelectorAll("[data-view]").forEach((el) => {
      el.classList.toggle("active", state.view === el.dataset.view);
    });
    renderSetupBanner();
  }

  function renderTopbar() {
    $("seat-actions").classList.toggle("hidden", state.view !== "chat");

    if (state.view === "chat") {
      const seat = (state.fleet.seats || []).find((s) => s.id === state.activeSeatId);
      $("view-title").textContent = seat ? seat.name : state.activeSeatId;
      $("view-subtitle").textContent = seat
        ? `${seat.role} · ${seat.runtime_provider || "claude-code"} · ${seat.permission_mode || "safe"} · ${seat.state}`
        : "Agent workspace";
    } else if (state.view === "decisions") {
      $("view-title").textContent = "Pending Decisions";
      $("view-subtitle").textContent = "Exception-driven L2 Inbox Zero";
    } else if (state.view === "audits") {
      $("view-title").textContent = "L1 Autonomous Log";
      $("view-subtitle").textContent = "Zero-interruption decision audit trail";
    } else if (state.view === "gateway") {
      $("view-title").textContent = "LLM Gateways";
      $("view-subtitle").textContent = "Multi-gateway failover pool & hot reload";
    } else if (state.view === "setup") {
      $("view-title").textContent = "Setup & Readiness";
      $("view-subtitle").textContent = "Auto-detected environment checks & local configuration";
    }

    document.querySelectorAll(".view").forEach((v) => v.classList.remove("active"));
    $(`view-${state.view}`).classList.add("active");
  }

  function renderMessages() {
    const el = $("chat-messages");
    const msgs = state.messagesBySeat[state.activeSeatId] || [];
    if (!msgs.length) {
      el.innerHTML = `<div class="muted" style="margin:auto;text-align:center;">
        No messages yet for <strong>${escapeHtml(state.activeSeatId)}</strong>.<br/>
        Send a task or try <code>/status</code>, <code>/todo</code>, <code>/gateway</code>.
      </div>`;
      return;
    }
    el.innerHTML = msgs
      .map(
        (m) => `
      <div class="msg ${m.direction === "in" ? "in" : "out"}">
        <div class="msg-head">
          <strong>${escapeHtml(m.sender_name || (m.direction === "in" ? "Owner" : m.seat_id))}</strong>
          <span>${fmtTime(m.created_at)}${m.task_id ? ` · ${escapeHtml(m.task_id)}` : ""}</span>
        </div>
        <div>${renderRichText(m.text)}</div>
      </div>`
      )
      .join("");
    el.scrollTop = el.scrollHeight;
  }

  function renderDecisions() {
    const el = $("decisions-list");
    if (!state.decisions.length) {
      el.innerHTML = `<div class="card">🎉 <strong>0 pending decisions.</strong> Everything is running autonomously.</div>`;
      return;
    }
    el.innerHTML = state.decisions
      .map((d) => {
        const isPending = d.status === "pending";
        return `
        <div class="card ${isPending ? "pending" : "resolved"}">
          <div class="card-title">
            <span>${isPending ? "🟠" : "✅"} ${escapeHtml(d.title)}</span>
            <span class="pill">${escapeHtml(d.decision_id)} · ${escapeHtml(d.status)}</span>
          </div>
          <div class="card-body"><strong>Question:</strong> ${renderRichText(d.question)}
${d.context ? `\n<strong>Context:</strong> ${renderRichText(d.context)}` : ""}
<strong>✅ Recommended:</strong> ${renderRichText(d.recommend)}${d.alternatives ? `\n<strong>🔀 Alternative:</strong> ${renderRichText(d.alternatives)}` : ""}${d.resolution ? `\n<strong>Resolution:</strong> ${renderRichText(d.resolution)}` : ""}</div>
          ${
            isPending
              ? `<div class="card-actions">
                  <button class="btn-sm btn-success" data-resolve-id="${escapeHtml(d.decision_id)}" data-resolve-choice="recommend">✅ Approve Recommended</button>
                  ${d.alternatives ? `<button class="btn-sm" data-resolve-id="${escapeHtml(d.decision_id)}" data-resolve-choice="alt">🔀 Pick Alternative</button>` : ""}
                  <button class="btn-sm" data-resolve-id="${escapeHtml(d.decision_id)}" data-resolve-choice="custom">💬 Custom Reply</button>
                </div>`
              : ""
          }
        </div>`;
      })
      .join("");

    el.querySelectorAll("[data-resolve-id]").forEach((btn) => {
      btn.onclick = async () => {
        const id = btn.dataset.resolveId;
        const choice = btn.dataset.resolveChoice;
        const item = state.decisions.find((x) => x.decision_id === id);
        if (!item) return;
        let resolution = item.recommend;
        if (choice === "alt") resolution = item.alternatives;
        if (choice === "custom") {
          const custom = prompt(`Enter your decision for "${item.title}":`, item.recommend);
          if (!custom) return;
          resolution = custom;
        }
        await api(`/api/decisions/${encodeURIComponent(id)}/resolve`, {
          method: "POST",
          body: JSON.stringify({ resolution, status: "resolved", notify_chief: true }),
        });
        await loadOverview();
      };
    });
  }

  function renderAudits() {
    const el = $("audits-list");
    if (!state.audits.length) {
      el.innerHTML = `<div class="card muted">No autonomous L1 decisions recorded yet.</div>`;
      return;
    }
    el.innerHTML = state.audits
      .map(
        (a) => `
      <div class="card audit">
        <div class="card-title">
          <span>🟢 [${escapeHtml(a.level)}] ${escapeHtml(a.title)}</span>
          <span class="pill">${escapeHtml(a.seat_id)} · ${fmtTime(a.created_at)}</span>
        </div>
        <div class="card-body"><strong>Action:</strong> ${renderRichText(a.action)}
<strong>Reason:</strong> ${renderRichText(a.reason)}</div>
        <div class="card-actions">
          <button class="btn-sm" data-correct-title="${escapeHtml(a.title)}">↩ Correct / Follow-up</button>
        </div>
      </div>`
      )
      .join("");

    el.querySelectorAll("[data-correct-title]").forEach((btn) => {
      btn.onclick = () => {
        selectSeat("chief");
        $("chat-input").value = `[Correction on L1 "${btn.dataset.correctTitle}"]: `;
        $("chat-input").focus();
      };
    });
  }

  function resetGatewayForm() {
    $("gw-id").value = "";
    $("gw-label").value = "";
    $("gw-model").value = "claude-sonnet-4-5";
    $("gw-url").value = "";
    $("gw-key").value = "";
    $("gw-proxy").value = "";
    $("gw-enabled").checked = true;
    $("gw-form-heading").textContent = "➕ Add LLM Gateway";
    $("btn-gw-cancel-edit").classList.add("hidden");
    $("gw-form-status").textContent = "";
    $("gw-form-status").className = "form-status";
  }

  function populateGatewayEdit(g) {
    $("gw-id").value = g.id;
    $("gw-label").value = g.label || "";
    $("gw-model").value = g.model || "claude-sonnet-4-5";
    $("gw-url").value = g.base_url || "";
    $("gw-key").value = "";
    $("gw-proxy").value = g.proxy || "";
    $("gw-enabled").checked = g.enabled !== false;
    $("gw-form-heading").textContent = `✏️ Edit Gateway: ${g.id}`;
    $("btn-gw-cancel-edit").classList.remove("hidden");
    $("gw-form-status").textContent = g.has_api_key ? `Current key: ${g.api_key_masked} (leave blank to keep)` : "";
    $("gw-form-status").className = "form-status";
    $("gw-label").focus();
  }

  function renderGateway(gwData) {
    const gw = gwData || state.fleet.gateway || {};
    state.fleet.gateway = gw;
    const pool = gw.pool || Object.values(gw.slots || {});
    const el = $("gateway-cards");

    const summary = `
      <div class="card">
        <div class="card-title">
          <span>Failover Mode: <code>${escapeHtml(gw.mode || "auto")}</code> · Active: <code>${escapeHtml(gw.active_slot || "none")}</code></span>
          <span class="pill">Switches: ${gw.switch_count || 0} · Stored in ${escapeHtml(gw.config_path || "~/.fulcrum/config.json")}</span>
        </div>
        <div class="muted">${escapeHtml(gw.last_switch_reason || "Ordered failover active — priority #1 is preferred unless cooling down.")}</div>
      </div>`;

    const cards = pool
      .map((g, idx) => {
        const probe = g.probe
          ? `${g.probe.ok ? "🟢" : "🔴"} ${escapeHtml(g.probe.detail)} (${g.probe.latency_ms}ms)`
          : "Not probed yet";
        const statusClass = g.active ? "pending" : g.configured ? "check-ok" : "check-err";
        return `
        <div class="card ${statusClass}">
          <div class="card-title">
            <span>#${idx + 1} ${g.active ? "⚡ " : ""}${escapeHtml(g.label)} <code>${escapeHtml(g.id)}</code></span>
            <span class="pill">${!g.enabled ? "disabled" : g.configured ? "ready" : "missing key/url"}</span>
          </div>
          <div class="card-body">Base URL: <code>${escapeHtml(g.base_url || "(unset)")}</code>
Model: <code>${escapeHtml(g.model)}</code> · Key: <code>${escapeHtml(g.api_key_masked)}</code>${g.proxy ? ` · Proxy: <code>${escapeHtml(g.proxy)}</code>` : ""}
Cooldown: <code>${g.cooldown_remaining_sec || 0}s</code> · Probe: <span id="probe-res-${escapeHtml(g.id)}">${probe}</span></div>
          <div class="card-actions">
            ${g.configured ? `<button class="btn-sm btn-success" data-gw-pin="${escapeHtml(g.id)}">📌 Pin Active</button>` : ""}
            ${g.configured ? `<button class="btn-sm" data-gw-probe-one="${escapeHtml(g.id)}">🔍 Probe</button>` : ""}
            ${idx > 0 ? `<button class="btn-sm" data-gw-move="${escapeHtml(g.id)}" data-dir="-1">↑ Up</button>` : ""}
            ${idx < pool.length - 1 ? `<button class="btn-sm" data-gw-move="${escapeHtml(g.id)}" data-dir="1">↓ Down</button>` : ""}
            <button class="btn-sm" data-gw-edit="${escapeHtml(g.id)}">✏️ Edit</button>
            ${pool.length > 1 ? `<button class="btn-sm btn-danger" data-gw-del="${escapeHtml(g.id)}">🗑 Delete</button>` : ""}
          </div>
        </div>`;
      })
      .join("");

    el.innerHTML = summary + cards;

    el.querySelectorAll("[data-gw-pin]").forEach((btn) => {
      btn.onclick = async () => {
        const res = await api("/api/gateways/mode", { method: "POST", body: JSON.stringify({ mode: btn.dataset.gwPin }) });
        renderGateway(res.gateway);
        renderSidebar();
      };
    });
    el.querySelectorAll("[data-gw-probe-one]").forEach((btn) => {
      btn.onclick = async () => {
        const gid = btn.dataset.gwProbeOne;
        const span = $(`probe-res-${gid}`);
        if (span) span.textContent = "Probing...";
        const res = await api(`/api/gateways/${encodeURIComponent(gid)}/probe`, { method: "POST", body: "{}" });
        if (span) span.textContent = `${res.ok ? "🟢" : "🔴"} ${res.detail} (${res.latency_ms}ms)`;
      };
    });
    el.querySelectorAll("[data-gw-edit]").forEach((btn) => {
      btn.onclick = () => {
        const g = pool.find((x) => x.id === btn.dataset.gwEdit);
        if (g) populateGatewayEdit(g);
      };
    });
    el.querySelectorAll("[data-gw-del]").forEach((btn) => {
      btn.onclick = async () => {
        const gid = btn.dataset.gwDel;
        if (!confirm(`Delete gateway "${gid}"?`)) return;
        const res = await api(`/api/gateways/${encodeURIComponent(gid)}`, { method: "DELETE" });
        state.preflight = res.preflight;
        renderGateway(res.gateway);
        renderSidebar();
      };
    });
    el.querySelectorAll("[data-gw-move]").forEach((btn) => {
      btn.onclick = async () => {
        const gid = btn.dataset.gwMove;
        const dir = Number(btn.dataset.dir);
        const ids = pool.map((x) => x.id);
        const i = ids.indexOf(gid);
        const j = i + dir;
        if (i < 0 || j < 0 || j >= ids.length) return;
        [ids[i], ids[j]] = [ids[j], ids[i]];
        const res = await api("/api/gateways/reorder", { method: "POST", body: JSON.stringify({ order: ids }) });
        renderGateway(res.gateway);
        renderSidebar();
      };
    });
  }

  function renderHeteroWorkersEditor(count, existingWorkers) {
    const box = $("hetero-workers-box");
    if (!box) return;
    const n = Math.max(0, Math.min(8, Number(count) || 0));
    if (n === 0) {
      box.innerHTML = "";
      return;
    }
    const labels = ["A", "B", "C", "D", "E", "F", "G", "H"];
    const gwPool = (state.fleet.gateway && state.fleet.gateway.pool) || [];
    const gwOpts = (sel) =>
      `<option value="">Auto Pool</option>` +
      gwPool.map((g) => `<option value="${escapeHtml(g.id)}" ${sel === g.id ? "selected" : ""}>${escapeHtml(g.label)}</option>`).join("");

    const rows = [];
    for (let i = 0; i < n; i++) {
      const cur = (existingWorkers && existingWorkers[i]) || {
        id: labels[i] || `W${i + 1}`,
        name: `Engineer ${labels[i] || i + 1}`,
        role: "Full-stack autonomous software engineer",
        runtime_provider: "",
        permission_mode: "",
        gateway_id: "",
      };
      rows.push(`
        <div class="worker-row" data-wid="${escapeHtml(cur.id)}">
          <span class="pill" style="text-align:center;">${escapeHtml(cur.id)}</span>
          <input type="text" class="w-name" value="${escapeHtml(cur.name)}" placeholder="Name" />
          <input type="text" class="w-role" value="${escapeHtml(cur.role)}" placeholder="Specialization / Role" />
          <select class="w-rt">
            <option value="" ${!cur.runtime_provider ? "selected" : ""}>Engine: Default</option>
            <option value="claude-code" ${cur.runtime_provider === "claude-code" ? "selected" : ""}>Claude Code</option>
            <option value="codex" ${cur.runtime_provider === "codex" ? "selected" : ""}>Codex CLI</option>
          </select>
          <select class="w-perm">
            <option value="" ${!cur.permission_mode ? "selected" : ""}>Perm: Default</option>
            <option value="safe" ${cur.permission_mode === "safe" ? "selected" : ""}>🛡️ Safe</option>
            <option value="read_only" ${cur.permission_mode === "read_only" ? "selected" : ""}>👀 Read-Only</option>
            <option value="full_auto" ${cur.permission_mode === "full_auto" ? "selected" : ""}>⚠️ Full-Auto</option>
          </select>
          <select class="w-gw">${gwOpts(cur.gateway_id || "")}</select>
        </div>`);
    }
    box.innerHTML = `<div class="muted" style="margin-bottom:4px;">Per-Seat Heterogeneous Specialization (Name · Role · Engine · Sandbox · Gateway):</div>` + rows.join("");
  }

  function collectHeteroWorkers() {
    const box = $("hetero-workers-box");
    if (!box) return [];
    const out = [];
    box.querySelectorAll(".worker-row").forEach((row) => {
      out.push({
        id: row.dataset.wid,
        name: row.querySelector(".w-name").value.trim(),
        role: row.querySelector(".w-role").value.trim(),
        runtime_provider: row.querySelector(".w-rt").value,
        permission_mode: row.querySelector(".w-perm").value,
        gateway_id: row.querySelector(".w-gw").value,
      });
    });
    return out;
  }

  async function renderWorktrees() {
    const el = $("worktrees-list");
    if (!el) return;
    try {
      const data = await api("/api/worktrees");
      const items = data.worktrees || [];
      if (!items.length) {
        el.innerHTML = `<div class="muted">No active isolated git worktrees on disk.</div>`;
        return;
      }
      el.innerHTML = items
        .map(
          (w) => `
        <div class="card" style="padding:10px 12px;">
          <div class="card-title" style="margin-bottom:4px;">
            <span>🌿 <code>${escapeHtml(w.branch || "HEAD")}</code> @ <strong>${escapeHtml(w.repo)}</strong></span>
            <span class="pill">${escapeHtml(w.task_id)} · ${escapeHtml(w.status)}</span>
          </div>
          <div class="muted" style="margin-bottom:8px;">${escapeHtml(w.worktree_path)}</div>
          <div class="card-actions">
            <button type="button" class="btn-sm btn-danger" data-clean-wt="${escapeHtml(w.task_id)}">🧹 Clean Worktree</button>
          </div>
        </div>`
        )
        .join("");
      el.querySelectorAll("[data-clean-wt]").forEach((btn) => {
        btn.onclick = async () => {
          const tid = btn.dataset.cleanWt;
          if (!confirm(`Remove isolated worktree for task "${tid}"?`)) return;
          await api(`/api/worktrees/${encodeURIComponent(tid)}?force=1`, { method: "DELETE" });
          await renderWorktrees();
        };
      });
    } catch {
      el.innerHTML = `<div class="muted">Unable to load worktrees.</div>`;
    }
  }

  function updateWorkerHint(count) {
    const n = Math.max(0, Math.min(8, Number(count) || 0));
    const el = $("worker-mode-hint");
    if (!el) return;
    if (n === 0) {
      el.textContent = "Solo Chief Mode: Chief of Staff executes all tasks directly without delegation.";
    } else {
      const names = ["A", "B", "C", "D", "E", "F", "G", "H"].slice(0, n).join(", ");
      el.textContent = `1 Chief + ${n} customizable seat(s): ${names} (each can use its own engine, sandbox, and gateway).`;
    }
  }

  function renderSetup() {
    const pf = state.preflight || { ready: false, checks: [], settings: {} };
    $("btn-enter-cockpit").classList.toggle("hidden", !pf.ready);

    const s = pf.settings || {};
    $("setup-config-path").textContent = s.config_path || "~/.fulcrum/config.json";
    $("set-node-name").value = s.node_name || "";
    $("set-runtime-provider").value = s.runtime_provider || "claude-code";
    $("set-permission-mode").value = s.permission_mode || "safe";
    $("set-l3-guardrails").checked = s.l3_guardrails !== false;
    $("set-chief-name").value = (s.chief && s.chief.name) || "Chief of Staff";
    $("set-workspace").value = s.workspace_root || "";
    $("set-claude-bin").value = s.claude_bin || "";
    $("set-codex-bin").value = s.codex_bin || "";
    $("set-warm-sec").value = String(s.idle_warm_sec ?? 300);
    $("set-worker-count").value = String(s.worker_count ?? 3);
    updateWorkerHint(s.worker_count ?? 3);
    renderHeteroWorkersEditor(s.worker_count ?? 3, s.workers || []);
    renderWorktrees();

    const el = $("preflight-checks");
    el.innerHTML = (pf.checks || [])
      .map((c) => {
        const cls = c.ok ? "check-ok" : c.required ? "check-err" : "check-warn";
        const icon = c.ok ? "🟢" : c.required ? "🔴" : "🟡";
        const actionBtn =
          !c.ok && c.id === "llm_gateway"
            ? `<button class="btn-sm btn-warn" id="btn-fix-gw-inline">Configure Gateway →</button>`
            : "";
        return `
        <div class="card ${cls}">
          <div class="card-title">
            <span>${icon} ${escapeHtml(c.title)} ${c.required ? "" : '<span class="pill">optional</span>'}</span>
            ${actionBtn}
          </div>
          <div class="card-body" style="margin-bottom:0;">${renderRichText(c.detail)}${!c.ok ? `\n<span class="muted">💡 ${renderRichText(c.fix_hint)}</span>` : ""}</div>
        </div>`;
      })
      .join("");

    const inlineGwBtn = $("btn-fix-gw-inline");
    if (inlineGwBtn) inlineGwBtn.onclick = () => selectView("gateway");
  }

  function renderTelemetry() {
    const filter = $("telemetry-filter").value;
    const el = $("telemetry-feed");
    const items = state.stream.filter((e) => !filter || e.seat_id === filter).slice(-100);
    el.innerHTML = items
      .map(
        (e) => `
      <div class="tel-item ${escapeHtml(e.kind)}">
        <div class="tel-meta">[${fmtTime(e.timestamp)}] ${escapeHtml(e.seat_name || e.seat_id)} · ${escapeHtml(e.kind)}</div>
        <div>${escapeHtml(e.summary)}</div>
      </div>`
      )
      .join("");
    el.scrollTop = el.scrollHeight;
  }

  async function selectSeat(seatId) {
    state.view = "chat";
    state.activeSeatId = seatId;
    renderSidebar();
    renderTopbar();
    const res = await api(`/api/messages?seat_id=${encodeURIComponent(seatId)}&limit=100`);
    state.messagesBySeat[seatId] = res.messages || [];
    renderMessages();
  }

  async function selectView(viewName) {
    state.view = viewName;
    renderSidebar();
    renderTopbar();
    if (viewName === "decisions") renderDecisions();
    if (viewName === "audits") renderAudits();
    if (viewName === "gateway") renderGateway(await api("/api/gateway?probe=0"));
    if (viewName === "setup") {
      state.preflight = await api("/api/preflight");
      renderSetup();
      renderSetupBanner();
    }
  }

  async function loadOverview() {
    const data = await api("/api/overview");
    state.preflight = data.preflight || state.preflight;
    state.fleet = data.fleet;
    state.decisions = data.decisions || [];
    state.audits = data.audits || [];
    state.stream = data.stream || [];
    renderSidebar();
    renderTopbar();
    renderTelemetry();
    if (state.view === "decisions") renderDecisions();
    if (state.view === "audits") renderAudits();
    if (state.view === "gateway") renderGateway(state.fleet.gateway);
    if (state.view === "setup") renderSetup();
  }

  function connectSSE() {
    if (state.sse) state.sse.close();
    const url = state.token ? `/api/events?token=${encodeURIComponent(state.token)}` : "/api/events";
    const es = new EventSource(url);
    state.sse = es;
    es.onopen = () => { $("sse-dot").className = "conn-dot ok"; };
    es.onerror = () => { $("sse-dot").className = "conn-dot err"; };
    es.onmessage = (evt) => {
      let msg;
      try { msg = JSON.parse(evt.data); } catch { return; }
      const { topic, data } = msg;
      if (topic === "stream.event" && data) {
        state.stream.push(data);
        if (state.stream.length > 200) state.stream.shift();
        renderTelemetry();
      } else if (topic === "message.inbound" || topic === "message.outbound") {
        const sid = data.seat_id;
        if (!state.messagesBySeat[sid]) state.messagesBySeat[sid] = [];
        const normalized = Object.assign({ direction: topic === "message.inbound" ? "in" : "out" }, data);
        if (!state.messagesBySeat[sid].some((m) => m.message_id === normalized.message_id)) {
          state.messagesBySeat[sid].push(normalized);
        }
        if (state.view === "chat" && state.activeSeatId === sid) renderMessages();
      } else if (topic === "seat.updated" && data) {
        const idx = (state.fleet.seats || []).findIndex((s) => s.id === data.id);
        if (idx >= 0) state.fleet.seats[idx] = data;
        renderSidebar();
        renderTopbar();
      } else if (
        topic === "decision.created" ||
        topic === "decision.resolved" ||
        topic === "audit.created" ||
        topic === "gateway.changed" ||
        topic === "preflight.updated" ||
        topic === "fleet.updated"
      ) {
        loadOverview().catch(() => {});
      }
    };
  }

  async function sendChatText(text) {
    if (!text.trim()) return;
    try {
      await api("/api/chat", {
        method: "POST",
        body: JSON.stringify({ seat_id: state.activeSeatId, text }),
      });
    } catch (err) {
      console.error(err);
    }
  }

  // Event Bindings
  $("chat-form").onsubmit = async (e) => {
    e.preventDefault();
    const input = $("chat-input");
    const val = input.value.trim();
    if (!val) return;
    input.value = "";
    await sendChatText(val);
  };

  $("chat-input").addEventListener("keydown", (e) => {
    if ((e.metaKey || e.ctrlKey) && e.key === "Enter") $("chat-form").requestSubmit();
  });

  $("btn-cmd-todo").onclick = () => sendChatText("/todo");
  $("btn-cmd-status").onclick = () => sendChatText("/status");
  $("btn-seat-reset").onclick = () => sendChatText("/new");
  $("btn-seat-stop").onclick = () => sendChatText("/stop");
  $("btn-banner-fix").onclick = () => selectView("setup");
  $("btn-goto-gateways").onclick = () => selectView("gateway");
  $("btn-enter-cockpit").onclick = () => selectSeat("chief");
  $("btn-recheck-preflight").onclick = async () => {
    state.preflight = await api("/api/preflight");
    renderSetup();
    renderSetupBanner();
  };

  $("set-worker-count").addEventListener("input", (e) => {
    updateWorkerHint(e.target.value);
    renderHeteroWorkersEditor(e.target.value, collectHeteroWorkers());
  });
  document.querySelectorAll("[data-wcount]").forEach((btn) => {
    btn.onclick = () => {
      $("set-worker-count").value = btn.dataset.wcount;
      updateWorkerHint(btn.dataset.wcount);
      renderHeteroWorkersEditor(btn.dataset.wcount, collectHeteroWorkers());
    };
  });
  $("btn-refresh-worktrees").onclick = renderWorktrees;

  $("settings-form").onsubmit = async (e) => {
    e.preventDefault();
    const stEl = $("settings-status");
    stEl.textContent = "Saving...";
    stEl.className = "form-status";
    try {
      const workerCount = Number($("set-worker-count").value || 0);
      const res = await api("/api/settings", {
        method: "POST",
        body: JSON.stringify({
          node_name: $("set-node-name").value.trim(),
          runtime_provider: $("set-runtime-provider").value,
          permission_mode: $("set-permission-mode").value,
          l3_guardrails: $("set-l3-guardrails").checked,
          chief_name: $("set-chief-name").value.trim(),
          worker_count: workerCount,
          workers: workerCount === 0 ? [] : collectHeteroWorkers(),
          workspace_root: $("set-workspace").value.trim(),
          claude_bin: $("set-claude-bin").value.trim(),
          codex_bin: $("set-codex-bin").value.trim(),
          idle_warm_sec: Number($("set-warm-sec").value || 300),
          create_workspace_dir: $("set-create-ws").checked,
        }),
      });
      state.preflight = res.preflight;
      if (res.fleet) state.fleet = res.fleet;
      // If active seat was removed (e.g. switched to 0 workers), fall back to chief
      if (!(state.fleet.seats || []).some((s) => s.id === state.activeSeatId)) {
        state.activeSeatId = "chief";
      }
      renderSetup();
      renderSidebar();
      stEl.textContent = "✅ Saved & hot-reloaded";
      stEl.className = "form-status ok";
    } catch (err) {
      stEl.textContent = `❌ ${err.message}`;
      stEl.className = "form-status err";
    }
  };

  $("btn-gw-test").onclick = async () => {
    const stEl = $("gw-form-status");
    stEl.textContent = "Testing connection...";
    stEl.className = "form-status";
    try {
      const res = await api("/api/gateways/test", {
        method: "POST",
        body: JSON.stringify({
          id: $("gw-id").value.trim(),
          base_url: $("gw-url").value.trim(),
          api_key: $("gw-key").value.trim(),
          proxy: $("gw-proxy").value.trim(),
        }),
      });
      stEl.textContent = `${res.ok ? "🟢" : "🔴"} ${res.detail} (${res.latency_ms}ms)`;
      stEl.className = `form-status ${res.ok ? "ok" : "err"}`;
    } catch (err) {
      stEl.textContent = `❌ ${err.message}`;
      stEl.className = "form-status err";
    }
  };

  $("gw-form").onsubmit = async (e) => {
    e.preventDefault();
    const stEl = $("gw-form-status");
    stEl.textContent = "Saving...";
    stEl.className = "form-status";
    try {
      const res = await api("/api/gateways", {
        method: "POST",
        body: JSON.stringify({
          id: $("gw-id").value.trim(),
          label: $("gw-label").value.trim(),
          model: $("gw-model").value.trim(),
          base_url: $("gw-url").value.trim(),
          api_key: $("gw-key").value.trim(),
          proxy: $("gw-proxy").value.trim(),
          enabled: $("gw-enabled").checked,
        }),
      });
      state.preflight = res.preflight;
      resetGatewayForm();
      renderGateway(res.gateway);
      renderSidebar();
      $("gw-form-status").textContent = "✅ Gateway saved & active immediately";
      $("gw-form-status").className = "form-status ok";
    } catch (err) {
      stEl.textContent = `❌ ${err.message}`;
      stEl.className = "form-status err";
    }
  };

  $("btn-gw-cancel-edit").onclick = resetGatewayForm;
  $("btn-gw-probe-all").onclick = async () => renderGateway(await api("/api/gateway?probe=1"));
  $("btn-gw-auto").onclick = async () => {
    const res = await api("/api/gateways/mode", { method: "POST", body: JSON.stringify({ mode: "auto" }) });
    renderGateway(res.gateway);
    renderSidebar();
  };

  document.querySelectorAll("[data-view]").forEach((btn) => {
    btn.onclick = () => selectView(btn.dataset.view);
  });

  $("telemetry-filter").onchange = renderTelemetry;
  $("btn-toggle-telemetry").onclick = () => $("app").classList.toggle("no-telemetry");
  $("btn-auth-token").onclick = openAuthModal;
  $("auth-cancel").onclick = closeAuthModal;
  $("auth-save").onclick = async () => {
    state.token = $("auth-token-input").value.trim();
    localStorage.setItem("fulcrum_token", state.token);
    closeAuthModal();
    await bootstrap();
  };

  $("btn-new-decision").onclick = async () => {
    const title = prompt("Decision title:");
    if (!title) return;
    const question = prompt("Core question to decide:");
    if (!question) return;
    const recommend = prompt("Recommended option:");
    if (!recommend) return;
    const alternatives = prompt("Alternative option (optional):") || "";
    await api("/api/decisions", {
      method: "POST",
      body: JSON.stringify({ title, question, recommend, alternatives }),
    });
    await loadOverview();
  };

  async function bootstrap() {
    try {
      await loadOverview();
      if (!state.firstLoadDone) {
        state.firstLoadDone = true;
        if (state.preflight && !state.preflight.ready) {
          await selectView("setup");
        } else {
          await selectSeat(state.activeSeatId);
        }
      }
      connectSSE();
    } catch (err) {
      console.error("Bootstrap error:", err);
    }
  }

  bootstrap();
})();
