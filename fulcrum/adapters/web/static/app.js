(() => {
  const state = {
    token: new URLSearchParams(location.search).get("token") || localStorage.getItem("fulcrum_token") || "",
    view: "chat", // chat | decisions | audits | gateway
    activeSeatId: "chief",
    fleet: { node_name: "", seats: [], gateway: {}, pending_decisions_count: 0 },
    messagesBySeat: {},
    decisions: [],
    audits: [],
    stream: [],
    sse: null,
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

  function renderSidebar() {
    $("node-name").textContent = state.fleet.node_name || "local";
    const pending = state.decisions.filter((d) => d.status === "pending").length;
    const badge = $("badge-decisions");
    badge.textContent = String(pending);
    badge.classList.toggle("hidden", pending === 0);

    const gwSlot = (state.fleet.gateway && state.fleet.gateway.active_slot) || "primary";
    $("gw-pill").textContent = gwSlot;

    const listEl = $("seat-list");
    listEl.innerHTML = "";
    const filterEl = $("telemetry-filter");
    const prevFilter = filterEl.value;
    filterEl.innerHTML = `<option value="">All Seats</option>`;

    (state.fleet.seats || []).forEach((seat) => {
      const btn = document.createElement("button");
      btn.className = "nav-item" + (state.view === "chat" && state.activeSeatId === seat.id ? " active" : "");
      const warmIcon = seat.state === "warm_standby" ? " 🔥" : "";
      const step = (seat.latest_task && seat.latest_task.last_step) || seat.role;
      btn.innerHTML = `
        <span class="state-dot ${escapeHtml(seat.state)}"></span>
        <div class="seat-meta">
          <span class="nav-title">${escapeHtml(seat.name)}${warmIcon}</span>
          <span class="seat-step">${escapeHtml(step)}</span>
        </div>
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
  }

  function renderTopbar() {
    const showSeatActions = state.view === "chat";
    $("seat-actions").classList.toggle("hidden", !showSeatActions);

    if (state.view === "chat") {
      const seat = (state.fleet.seats || []).find((s) => s.id === state.activeSeatId);
      $("view-title").textContent = seat ? seat.name : state.activeSeatId;
      $("view-subtitle").textContent = seat
        ? `${seat.role} · state: ${seat.state}`
        : "Agent workspace";
    } else if (state.view === "decisions") {
      $("view-title").textContent = "Pending Decisions";
      $("view-subtitle").textContent = "Exception-driven L2 Inbox Zero";
    } else if (state.view === "audits") {
      $("view-title").textContent = "L1 Autonomous Log";
      $("view-subtitle").textContent = "Zero-interruption decision audit trail";
    } else if (state.view === "gateway") {
      $("view-title").textContent = "LLM Gateway HA";
      $("view-subtitle").textContent = "Primary / Backup failover & live health probes";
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
          <button class="btn-sm" data-correct-title="${escapeHtml(a.title)}" data-correct-action="${escapeHtml(a.action)}">↩ Correct / Follow-up</button>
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

  function renderGateway(gwData) {
    const gw = gwData || state.fleet.gateway || {};
    const el = $("gateway-cards");
    const slots = gw.slots || {};
    const header = `
      <div class="card">
        <div class="card-title">
          <span>Mode: <code>${escapeHtml(gw.mode || "auto")}</code> · Active: <code>${escapeHtml(gw.active_slot || "primary")}</code></span>
          <span class="pill">Total Switches: ${gw.switch_count || 0}</span>
        </div>
        <div class="muted">${escapeHtml(gw.last_switch_reason || "No failover events recorded.")}</div>
      </div>`;
    const slotCards = Object.values(slots)
      .map((s) => {
        const probe = s.probe
          ? `${s.probe.ok ? "🟢" : "🔴"} ${escapeHtml(s.probe.detail)} (${s.probe.latency_ms}ms)`
          : "Click Live Probe to test";
        return `
        <div class="card ${s.active ? "pending" : ""}">
          <div class="card-title">
            <span>${s.active ? "⚡ " : ""}${escapeHtml(s.slot.toUpperCase())} — ${escapeHtml(s.label)}</span>
            <span class="pill">${s.configured ? "configured" : "not configured"}</span>
          </div>
          <div class="card-body">Base URL: <code>${escapeHtml(s.base_url || "(unset)")}</code>
Model: <code>${escapeHtml(s.model)}</code> · Key: <code>${escapeHtml(s.api_key_masked)}</code>
Cooldown: <code>${s.cooldown_remaining_sec || 0}s</code> · Probe: ${probe}</div>
        </div>`;
      })
      .join("");
    el.innerHTML = header + slotCards;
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
  }

  async function loadOverview() {
    const data = await api("/api/overview");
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
  }

  function connectSSE() {
    if (state.sse) state.sse.close();
    const url = state.token ? `/api/events?token=${encodeURIComponent(state.token)}` : "/api/events";
    const es = new EventSource(url);
    state.sse = es;
    es.onopen = () => {
      $("sse-dot").className = "conn-dot ok";
    };
    es.onerror = () => {
      $("sse-dot").className = "conn-dot err";
    };
    es.onmessage = (evt) => {
      let msg;
      try {
        msg = JSON.parse(evt.data);
      } catch {
        return;
      }
      const { topic, data } = msg;
      if (topic === "stream.event" && data) {
        state.stream.push(data);
        if (state.stream.length > 200) state.stream.shift();
        renderTelemetry();
      } else if (topic === "message.inbound" || topic === "message.outbound") {
        const sid = data.seat_id;
        if (!state.messagesBySeat[sid]) state.messagesBySeat[sid] = [];
        const normalized = Object.assign(
          { direction: topic === "message.inbound" ? "in" : "out" },
          data
        );
        if (!state.messagesBySeat[sid].some((m) => m.message_id === normalized.message_id)) {
          state.messagesBySeat[sid].push(normalized);
        }
        if (state.view === "chat" && state.activeSeatId === sid) renderMessages();
      } else if (topic === "seat.updated" && data) {
        const idx = (state.fleet.seats || []).findIndex((s) => s.id === data.id);
        if (idx >= 0) state.fleet.seats[idx] = data;
        renderSidebar();
        renderTopbar();
      } else if (topic === "decision.created" || topic === "decision.resolved" || topic === "audit.created" || topic === "gateway.changed") {
        loadOverview().catch(() => {});
      }
    };
  }

  async function sendChatText(text) {
    if (!text.trim()) return;
    await api("/api/chat", {
      method: "POST",
      body: JSON.stringify({ seat_id: state.activeSeatId, text }),
    });
  }

  // Event bindings
  $("chat-form").onsubmit = async (e) => {
    e.preventDefault();
    const input = $("chat-input");
    const val = input.value.trim();
    if (!val) return;
    input.value = "";
    await sendChatText(val);
  };

  $("chat-input").addEventListener("keydown", (e) => {
    if ((e.metaKey || e.ctrlKey) && e.key === "Enter") {
      $("chat-form").requestSubmit();
    }
  });

  $("btn-cmd-todo").onclick = () => sendChatText("/todo");
  $("btn-cmd-status").onclick = () => sendChatText("/status");
  $("btn-seat-reset").onclick = () => sendChatText("/new");
  $("btn-seat-stop").onclick = () => sendChatText("/stop");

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

  $("btn-gw-probe").onclick = async () => {
    renderGateway(await api("/api/gateway?probe=1"));
  };
  document.querySelectorAll("[data-gw-mode]").forEach((btn) => {
    btn.onclick = async () => {
      const res = await api("/api/gateway/mode", {
        method: "POST",
        body: JSON.stringify({ mode: btn.dataset.gwMode }),
      });
      renderGateway(res.gateway);
      await loadOverview();
    };
  });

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
      await selectSeat(state.activeSeatId);
      connectSSE();
    } catch (err) {
      console.error("Bootstrap error:", err);
    }
  }

  bootstrap();
})();
