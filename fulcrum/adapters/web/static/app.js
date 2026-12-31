(() => {
  const state = {
    token: new URLSearchParams(location.search).get("token") || localStorage.getItem("fulcrum_token") || "",
    view: "chat",
    goals: [],
    goalsOffset: 0,
    moreGoals: false,
    activeGoals: 0,
    settingsDirty: false,
    activeSeatId: "chief",
    activeTopicSlug: "",
    customTopics: [],
    automations: [],
    opsItems: [],
    opsTopics: [],
    opsBlackboard: "",
    preflight: { ready: true, missing: [], checks: [], settings: {} },
    fleet: { node_name: "", seats: [], agents: [], instances: [], leaders: [], profiles: {}, execution: {}, gateway: { pool: [] }, pending_decisions_count: 0 },
    agents: [],
    projects: [],
    activeProjectId: "",
    activeProjectTab: "chat",
    projectEditMode: "",
    projectSending: false,
    projectLiveSteps: {},
    instances: [],
    leaders: [],
    maxActiveLeaders: 6,
    activeLeadersCount: 0,
    teamTree: [],
    instanceFilter: "all",
    observerSelectedId: "",
    observerFilter: "all",
    observerStreamTab: "all",
    observerEvents: [],
    observerNextOffset: 0,
    observerStderr: "",
    observerResult: "",
    observerError: "",
    observerDetailInst: null,
    observerAutoScroll: true,
    observerPinnedByUser: false,
    observerSending: false,
    observerPollTick: 0,
    chiefLiveStep: "",
    messagesBySeat: {},
    decisions: [],
    audits: [],
    stream: [],
    sse: null,
    firstLoadDone: false,
    olderPage: false,
  };

  if (new URLSearchParams(location.search).get("token")) {
    localStorage.setItem("fulcrum_token", state.token);
    const url = new URL(location.href);
    url.searchParams.delete("token");
    history.replaceState(history.state, "", url);
  }

  const $ = (id) => document.getElementById(id);

  function activeChatChannel() {
    const base = "web:" + state.activeSeatId;
    return state.activeTopicSlug ? `${base}:${state.activeTopicSlug}` : base;
  }

  function activeLeaderKeyLabel() {
    return state.activeTopicSlug ? `owner:topic:${state.activeTopicSlug}` : "owner:main";
  }

  function renderChatTopicBar() {
    const sel = $("chat-topic-select");
    const pill = $("chat-leader-pill");
    if (!sel) return;
    const slugs = new Set(state.customTopics);
    (state.leaders || []).forEach((l) => {
      const lk = String(l.leader_key || "");
      if (lk.startsWith("owner:topic:")) {
        const s = lk.slice("owner:topic:".length).trim();
        if (s) slugs.add(s);
      }
    });
    if (state.activeTopicSlug) slugs.add(state.activeTopicSlug);
    const ordered = [...slugs].sort();
    sel.replaceChildren(
      new Option("主控 (owner:main)", ""),
      ...ordered.map((s) => new Option(`话题 · ${s}`, s))
    );
    sel.value = state.activeTopicSlug || "";
    if (pill) pill.textContent = activeLeaderKeyLabel();
  }

  function escapeHtml(str) {
    return String(str || "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function renderInline(str) {
    const tokens = [];
    let html = escapeHtml(str).replace(/`([^`\n]+)`/g, (_, code) => {
      const idx = tokens.push(`<code class="md-inline-code">${code}</code>`) - 1;
      return `\u0000CODE${idx}\u0000`;
    });
    html = html
      .replace(/\[([^\]]+)\]\((https?:\/\/[^\s)]+)\)/g, '<a href="$2" target="_blank" rel="noopener noreferrer">$1</a>')
      .replace(/\*\*([^*\n]+)\*\*/g, "<strong>$1</strong>")
      .replace(/~~([^~\n]+)~~/g, "<del>$1</del>")
      .replace(/(^|[^*\w])\*([^*\n]+)\*(?!\w)/g, "$1<em>$2</em>");
    return html.replace(/\u0000CODE(\d+)\u0000/g, (_, i) => tokens[Number(i)]);
  }

  function _isTableSeparator(line) {
    return /^\s*\|?(?:\s*:?-{3,}:?\s*\|)+\s*:?-{3,}:?\s*\|?\s*$/.test(line);
  }

  function _splitTableRow(line) {
    const trimmed = line.trim().replace(/^\|/, "").replace(/\|$/, "");
    return trimmed.split("|").map((c) => c.trim());
  }

  function renderMarkdownBlocks(chunk) {
    const lines = String(chunk || "").replace(/\r\n/g, "\n").split("\n");
    const out = [];
    let i = 0;
    const isBlockStart = (ln) =>
      /^\s*#{1,6}\s+/.test(ln) ||
      /^\s*(?:[-*_]){3,}\s*$/.test(ln) ||
      /^\s*>\s?/.test(ln) ||
      /^\s*[-*+]\s+/.test(ln) ||
      /^\s*\d+\.\s+/.test(ln);

    while (i < lines.length) {
      const line = lines[i];
      if (!line.trim()) {
        i++;
        continue;
      }

      // Headings (# .. ####)
      const hMatch = line.match(/^\s*(#{1,6})\s+(.+?)\s*#*$/);
      if (hMatch) {
        const level = Math.min(4, hMatch[1].length);
        out.push(`<h${level} class="md-h md-h${level}">${renderInline(hMatch[2])}</h${level}>`);
        i++;
        continue;
      }

      // Horizontal rule
      if (/^\s*(?:[-*_]){3,}\s*$/.test(line)) {
        out.push('<hr class="md-hr" />');
        i++;
        continue;
      }

      // GFM Pipe Table
      if (line.includes("|") && i + 1 < lines.length && _isTableSeparator(lines[i + 1])) {
        const headers = _splitTableRow(line);
        i += 2;
        const rows = [];
        while (i < lines.length && lines[i].trim() && lines[i].includes("|")) {
          rows.push(_splitTableRow(lines[i]));
          i++;
        }
        const thead = `<thead><tr>${headers.map((h) => `<th>${renderInline(h)}</th>`).join("")}</tr></thead>`;
        const tbody = `<tbody>${rows.map((r) => `<tr>${headers.map((_, idx) => `<td>${renderInline(r[idx] || "")}</td>`).join("")}</tr>`).join("")}</tbody>`;
        out.push(`<div class="md-table-wrap"><table class="md-table">${thead}${tbody}</table></div>`);
        continue;
      }

      // Blockquote
      if (/^\s*>\s?/.test(line)) {
        const bqLines = [];
        while (i < lines.length && /^\s*>\s?/.test(lines[i])) {
          bqLines.push(lines[i].replace(/^\s*>\s?/, ""));
          i++;
        }
        out.push(`<blockquote class="md-quote">${bqLines.map((l) => renderInline(l)).join("<br>")}</blockquote>`);
        continue;
      }

      // Unordered or Ordered list (with 2-level nested indent support)
      const ulStart = line.match(/^(\s*)[-*+]\s+(.*)$/);
      const olStart = !ulStart ? line.match(/^(\s*)\d+\.\s+(.*)$/) : null;
      if (ulStart || olStart) {
        const tag = ulStart ? "ul" : "ol";
        const baseIndent = (ulStart || olStart)[1].length;
        const items = [];
        while (i < lines.length) {
          const ln = lines[i];
          const mItem = tag === "ul" ? ln.match(/^(\s*)[-*+]\s+(.*)$/) : ln.match(/^(\s*)\d+\.\s+(.*)$/);
          const mNested = !mItem ? ln.match(/^(\s{2,})[-*+]\s+(.*)$/) : null;
          if (mItem) {
            const ind = mItem[1].length;
            if (ind > baseIndent + 1 && items.length) {
              items[items.length - 1].sub.push(mItem[2]);
            } else {
              items.push({ text: mItem[2], sub: [] });
            }
            i++;
          } else if (mNested && items.length) {
            items[items.length - 1].sub.push(mNested[2]);
            i++;
          } else if (!ln.trim()) {
            i++;
            break;
          } else {
            break;
          }
        }
        const lis = items.map((it) => {
          const subHtml = it.sub.length
            ? `<ul class="md-list md-sublist">${it.sub.map((s) => `<li>${renderInline(s)}</li>`).join("")}</ul>`
            : "";
          return `<li>${renderInline(it.text)}${subHtml}</li>`;
        });
        out.push(`<${tag} class="md-list">${lis.join("")}</${tag}>`);
        continue;
      }

      // Regular paragraph
      const pLines = [];
      while (i < lines.length && lines[i].trim() && !isBlockStart(lines[i])) {
        if (lines[i].includes("|") && i + 1 < lines.length && _isTableSeparator(lines[i + 1])) break;
        pLines.push(lines[i]);
        i++;
      }
      out.push(`<p class="md-p">${pLines.map((l) => renderInline(l)).join("<br>")}</p>`);
    }
    return out.join("");
  }

  function renderRichText(str) {
    const text = String(str || "");
    const parts = [];
    const fence = /```([A-Za-z0-9_+-]*)[ \t]*\r?\n([\s\S]*?)```/g;
    let last = 0;
    let match;
    while ((match = fence.exec(text)) !== null) {
      if (match.index > last) parts.push(renderMarkdownBlocks(text.slice(last, match.index)));
      const lang = (match[1] || "").trim();
      const langBadge = lang ? `<div class="code-lang">${escapeHtml(lang)}</div>` : "";
      parts.push(`<div class="code-wrap">${langBadge}<pre class="code-block"><code>${escapeHtml(match[2].replace(/\r?\n$/, ""))}</code></pre></div>`);
      last = fence.lastIndex;
    }
    if (last < text.length) parts.push(renderMarkdownBlocks(text.slice(last)));
    return `<div class="md-body">${parts.join("")}</div>`;
  }

  // Theme management (refined warm light default + neutral obsidian dark toggle)
  function applyTheme(theme) {
    const t = theme === "dark" ? "dark" : "light";
    document.documentElement.dataset.theme = t;
    localStorage.setItem("fulcrum_theme", t);
    const btn = $("btn-theme-toggle");
    if (btn) btn.textContent = t === "dark" ? "☀️ 浅色" : "🌙 深色";
  }
  applyTheme(localStorage.getItem("fulcrum_theme") || "light");
  if ($("btn-theme-toggle")) {
    $("btn-theme-toggle").onclick = () => {
      applyTheme(document.documentElement.dataset.theme === "dark" ? "light" : "dark");
    };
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
    if (!res.ok) throw new Error(data.message || data.error || `HTTP ${res.status}`);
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
      $("setup-banner-text").textContent = `待准备：${missingTitles || "运行环境"}`;
      banner.classList.remove("hidden");
      badge.classList.remove("hidden");
    }
  }

  function updateObserverSidebarBadge() {
    const oBadge = $("badge-observer");
    if (!oBadge) return;
    const allInsts = state.instances.length ? state.instances : (state.fleet.instances || []);
    const stuckCount = allInsts.filter((x) => computeLiveVitals(x).health_state === "suspected_stuck").length;
    const runningCount = allInsts.filter((x) => ["starting", "running"].includes(x.status)).length;
    if (stuckCount > 0) {
      oBadge.textContent = `!${stuckCount}`;
      oBadge.className = "badge badge-err";
    } else if (runningCount > 0) {
      oBadge.textContent = String(runningCount);
      oBadge.className = "badge badge-warn";
    } else {
      oBadge.classList.add("hidden");
    }
  }

  function renderSidebar() {
    $("node-name").textContent = state.fleet.node_name || "local";
    const pending = state.fleet.pending_decisions_count;
    const badge = $("badge-decisions");
    badge.textContent = String(pending);
    badge.classList.toggle("hidden", pending === 0);

    const activeGoals = state.activeGoals;
    const gBadge = $("badge-goals");
    if (gBadge) {
      gBadge.textContent = String(activeGoals);
      gBadge.classList.toggle("hidden", activeGoals === 0);
    }

    const activeInsts = Number(state.fleet.active_worker_count || 0);
    const iBadge = $("badge-instances");
    if (iBadge) {
      iBadge.textContent = String(activeInsts);
      iBadge.classList.toggle("hidden", activeInsts === 0);
    }

    const oBadge = $("badge-observer");
    if (oBadge) updateObserverSidebarBadge();

    const filterEl = $("telemetry-filter");
    const prevFilter = filterEl.value;
    filterEl.innerHTML = '<option value="">全部席位</option>';
    (state.fleet.seats || []).forEach((seat) => {
      const opt = document.createElement("option");
      opt.value = seat.id;
      opt.textContent = seat.name;
      filterEl.appendChild(opt);
    });
    filterEl.value = prevFilter;

    document.querySelectorAll("[data-view]").forEach((el) => {
      el.classList.toggle("active", state.view === el.dataset.view);
    });
    renderSidebarProjects();
    renderSetupBanner();
  }

  function renderSidebarProjects() {
    const listEl = $("sidebar-projects-list");
    if (!listEl) return;
    const projs = Array.isArray(state.projects) ? state.projects : [];
    const dispSel = $("disp-project");
    if (dispSel) {
      const prev = dispSel.value;
      dispSel.replaceChildren(
        new Option("全局工作区（不限定项目）", ""),
        ...projs.filter((p) => p.enabled !== false).map((p) => new Option(`📁 ${p.name || p.id} (${p.id})`, p.id))
      );
      if ([...dispSel.options].some((o) => o.value === prev)) dispSel.value = prev;
    }
    if (!projs.length) {
      listEl.innerHTML = '<div class="sidebar-proj-empty">暂无项目，点右上 ＋ 添加</div>';
      return;
    }
    listEl.innerHTML = projs.map((p) => {
      const isAct = state.view === "project" && state.activeProjectId === p.id;
      const wCount = state.instances.filter(
        (x) => !x.is_planner && ["starting", "running"].includes(x.status) && (x.project_id === p.id || (x.linked_projects || []).includes(p.id))
      ).length;
      const badge = wCount > 0 ? `<span class="badge badge-warn">${wCount}</span>` : "";
      return `<button type="button" class="nav-item ${isAct ? "active" : ""}" data-open-project="${escapeHtml(p.id)}" title="${escapeHtml(p.primary_path || p.id)}"><span class="nav-ico">📁</span><span class="nav-title">${escapeHtml(p.name || p.id)}</span> ${badge}</button>`;
    }).join("");
  }

  function renderTopbar() {
    $("chat-history").classList.toggle("hidden", state.view !== "chat" || !state.preflight.ready);

    if (state.view === "chat") {
      const seat = (state.fleet.seats || []).find((s) => s.id === state.activeSeatId);
      $("view-title").textContent = seat && seat.name !== "Personal Assistant" ? seat.name : "个人助理";
      $("view-subtitle").textContent = seat?.state === "running"
        ? `处理中… (${activeLeaderKeyLabel()})`
        : (state.activeTopicSlug ? activeLeaderKeyLabel() : "");
      renderChatTopicBar();
    } else if (state.view === "goals") {
      $("view-title").textContent = "执行记录";
      $("view-subtitle").textContent = "";
    } else if (state.view === "instances") {
      $("view-title").textContent = "动态实例";
      const act = state.fleet.active_worker_count || 0;
      const cap = state.fleet.max_concurrent_workers || 1;
      const wAct = state.fleet.active_write_worker_count || 0;
      const wCap = state.fleet.max_write_workers || cap;
      const lAct = state.activeLeadersCount || 0;
      const lCap = state.maxActiveLeaders || state.fleet.max_active_leaders || 6;
      $("view-subtitle").textContent = `Leader ${lAct}/${lCap} · 并发 ${act}/${cap} · 写配额 ${wAct}/${wCap}`;
    } else if (state.view === "observer") {
      $("view-title").textContent = "Worker 观测台";
      const allInsts = state.instances.length ? state.instances : (state.fleet.instances || []);
      const runningN = allInsts.filter((x) => ["starting", "running"].includes(x.status)).length;
      const stuckN = allInsts.filter((x) => computeLiveVitals(x).health_state === "suspected_stuck").length;
      $("view-subtitle").textContent = stuckN > 0
        ? `运行中 ${runningN} · ⚠️ 疑似卡住 ${stuckN}`
        : `运行中 ${runningN} · 实时流式观测与现场直接指导`;
    } else if (state.view === "project") {
      const proj = (state.projects || []).find((p) => p.id === state.activeProjectId);
      $("view-title").textContent = proj ? `📁 ${proj.name || proj.id}` : "项目工作空间";
      $("view-subtitle").textContent = proj ? `owner:project:${proj.id} · ${(proj.workspaces || []).length} 个关联目录` : "";
    } else if (state.view === "decisions") {
      $("view-title").textContent = "决策与授权";
      $("view-subtitle").textContent = "";
    } else if (state.view === "ops") {
      $("view-title").textContent = "自动化与黑板";
      $("view-subtitle").textContent = "定时规则 · 四态事项 · Topic 协调锁";
    } else if (state.view === "audits") {
      $("view-title").textContent = "L1 自治审计";
      $("view-subtitle").textContent = "无需打扰用户的自治执行与安全拦截记录";
    } else if (state.view === "gateway") {
      $("view-title").textContent = "模型网关池";
      $("view-subtitle").textContent = "有序故障切换与热重载";
    } else if (state.view === "setup") {
      $("view-title").textContent = "设置";
      $("view-subtitle").textContent = "";
    }

    document.querySelectorAll(".view").forEach((v) => v.classList.remove("active"));
    $(`view-${state.view}`).classList.add("active");
  }

  function decisionForMessage(message) {
    if (!message?.metadata?.decision_id) return null;
    return state.decisions.find(d => d.decision_id === message.metadata.decision_id) || message.decision;
  }

  function renderDecisionText(text, decision) {
    if (decision?.links?.some(link => link.kind === "tool_permission")) {
      return `<pre class="code-block">${escapeHtml(text)}</pre>`;
    }
    return renderRichText(text);
  }

  function renderMessages() {
    const el = $("chat-messages");
    const msgs = state.messagesBySeat[activeChatChannel()] || [];
    const nearEnd = el.scrollHeight - el.scrollTop - el.clientHeight < 70;
    if (!msgs.length) {
      if (!el.querySelector(".chat-empty")) el.innerHTML = '<p class="chat-empty">有什么需要我处理？</p>';
      return;
    }
    el.querySelector(".chat-empty")?.remove();
    const old = new Map(Array.from(el.children, node => [node.dataset.id, node]));
    const ids = new Set(msgs.map(m => m.message_id));
    for (const [id, node] of old) if (!ids.has(id)) node.remove();
    msgs.forEach((m, i) => {
      const decision = decisionForMessage(m);
      const node = old.get(m.message_id) || document.createElement("article");
      const status = decision?.status || "";
      const reactions = Array.isArray(m.metadata?.reactions) ? m.metadata.reactions : [];
      const rev = String(m._rev || 0) + ":" + reactions.join(",");
      const textVal = String(m.text || "");
      if (
        !node.dataset.id ||
        node.dataset.status !== status ||
        node.dataset.rev !== rev ||
        node.dataset.text !== textVal
      ) {
        node.dataset.id = m.message_id;
        node.dataset.status = status;
        node.dataset.rev = rev;
        node.dataset.text = textVal;
        node.className = "msg " + (m.direction === "in" ? "in" : "out");
        node.innerHTML = '<div>' + renderDecisionText(m.text, decision) + '</div>';
        if (reactions.length) {
          node.insertAdjacentHTML(
            "beforeend",
            '<div class="msg-reactions muted">' +
              reactions.map((r) => '<span class="pill">' + escapeHtml(String(r)) + '</span>').join(" ") +
              '</div>'
          );
        }
        if (decision) {
          if (decision.status === "pending") node.insertAdjacentHTML("beforeend", decisionActions(decision));
          else node.insertAdjacentHTML("beforeend", '<div class="muted">你的答复 · ' + escapeHtml(decision.resolution) + '</div>');
        }
      }
      if (el.children[i] !== node) el.insertBefore(node, el.children[i] || null);
    });
    if (nearEnd) el.scrollTop = el.scrollHeight;
  }

  const goalStates = {
    queued: "排队中", running: "执行中", working: "工单处理中", waiting: "等待你的答复",
    completed: "已交付", done: "已完成", failed: "失败", rejected: "已拒绝",
    interrupted: "已中断", cancelled: "已取消", pending: "待答复", resolved: "已答复",
  };

  function renderGoals() {
    $("goals-prev").classList.toggle("hidden", !state.goalsOffset);
    $("goals-next").classList.toggle("hidden", !state.moreGoals);
    const list = $("goal-list");
    const expanded = new Set(Array.from(list.querySelectorAll("details[open]"), (el) => el.dataset.id));
    list.innerHTML = state.goals.map((goal) => {
      const request = goal.decisions.find((item) => item.status === "pending");
      const tasks = goal.tasks.map((task) => `
        <li><strong>${escapeHtml(task.title)}</strong>
          <small>${escapeHtml(task.seat || task.worker)} · ${escapeHtml(goalStates[task.status])}</small>
          <div class="goal-text">${escapeHtml(task.result || task.prompt)}</div>
          ${task.workspace && !Object.keys(task.worktrees || {}).length
            ? `<div class="goal-text muted">执行目录 <code>${escapeHtml(task.workspace)}</code></div>` : ""}
          ${Object.values(task.worktrees || {}).map((wt) => `
            <div class="goal-text muted">分支 <code>${escapeHtml(wt.branch)}</code><br>工作树 <code>${escapeHtml(wt.worktree_path)}</code></div>
          `).join("")}
          ${task.result_truncated ? `<button type="button" class="btn-sm" data-report="${escapeHtml(task.id)}">查看完整报告</button>` : ""}
          ${task.report_path ? `<div class="goal-text muted">归档报告 <code>${escapeHtml(task.report_path)}</code></div>` : ""}
        </li>`).join("");
      const notes = (goal.notes || []).map((n) => `<li>用户补充 · ${escapeHtml(n.text)}</li>`).join("");
      const records = (goal.evidence_records || []).map((r) => {
        const label = r.command || r.tool || r.report || r.job || r.file || r.decision_id || r.settings;
        const exit = r.exit_code == null ? "" : ` (exit=${r.exit_code})`;
        return label ? `<li>${escapeHtml(label + exit)}</li>` : "";
      }).join("");
      const decisions = goal.decisions.map((d) => `
        <li><strong>${d.kind === "authorization" ? "授权" : "决策"} · ${escapeHtml(d.question)}</strong>
          <div class="goal-text">${escapeHtml(d.resolution || d.recommend)}</div></li>`).join("");
      return `<article class="card goal-card" data-goal="${escapeHtml(goal.id)}">
        <header><strong>${escapeHtml(goal.brief)}</strong><span class="pill">${escapeHtml(goalStates[goal.status])}</span></header>
        ${goal.boundary ? `<p class="muted">授权范围 · ${escapeHtml(goal.boundary)}</p>` : ""}
        ${goal.result ? `<div class="goal-text">${renderRichText(goal.result)}</div>` : ""}
        ${goal.evidence ? `<p class="goal-text"><strong>助理说明</strong>　${escapeHtml(goal.evidence)}</p>` : ""}
        ${tasks || decisions || notes || records ? `<details data-id="${escapeHtml(goal.id)}" ${expanded.has(goal.id) ? "open" : ""}>
          <summary>执行记录 · ${goal.tasks.length} 个工单，${goal.decisions.length} 个请求</summary>
          <ul>${notes}${tasks}${decisions}</ul>
          ${records ? `<strong>交付关联记录</strong><ul>${records}</ul>` : ""}</details>` : ""}
        <footer><small>${escapeHtml(goal.id)} · ${fmtTime(goal.updated_at)}</small>
          ${goal.status !== "rejected" ? '<button class="btn-sm" data-goal-action="notes">补充要求</button>' : ""}
          ${request ? `<button class="btn-sm btn-warn" data-request="${escapeHtml(request.id)}">处理请求</button>` : ""}
          ${["failed", "interrupted"].includes(goal.status) ? '<button class="btn-sm" data-goal-action="resume">核查后继续</button>' : ""}
          ${["queued", "working", "running"].includes(goal.status) ? '<button class="btn-sm" data-goal-action="pause">暂停</button>' : ""}
        </footer></article>`;
    }).join("") || '<p class="muted">助理开始处理任务后，执行记录会显示在这里。</p>';
  }

  $("goals-prev").onclick = () => { state.goalsOffset = Math.max(0, state.goalsOffset - 30); refreshGoals().catch(console.error); };
  $("goals-next").onclick = () => { state.goalsOffset += 30; refreshGoals().catch(console.error); };
  let goalsFetch = 0;
  async function refreshGoals() {
    const seq = ++goalsFetch;
    const revision = goalRevision;
    const data = await api(`/api/goals?offset=${state.goalsOffset}`);
    if (seq !== goalsFetch) return;
    state.goals = data.goals;
    state.moreGoals = data.has_more;
    if (revision === goalRevision) state.activeGoals = data.active;
    renderSidebar();
    if (state.view === "goals") renderGoals();
  }

  $("goal-list").onclick = async (event) => {
    const button = event.target.closest("button");
    if (!button) return;
    try {
      if (button.dataset.request) {
        await selectView("decisions");
        await loadOverview();
        const card = $("decision-" + button.dataset.request);
        if (card) card.scrollIntoView({ block: "center" });
        return;
      }
      button.disabled = true;
      const id = button.closest("[data-goal]").dataset.goal;
      if (button.dataset.report) {
        const data = await api(`/api/goals/${encodeURIComponent(id)}?report=${encodeURIComponent(button.dataset.report)}`);
        $("goal-report-text").textContent = data.report;
        $("goal-report").showModal();
        button.disabled = false;
        return;
      }
      const action = button.dataset.goalAction;
      let payload = {};
      if (action === "notes") {
        const note = prompt("补充给助理的要求，将在下次决策时读取");
        if (!note || !note.trim()) { button.disabled = false; return; }
        payload = { text: note, request_id: String(Date.now()) };
      }
      await api(`/api/goals/${encodeURIComponent(id)}/${action}`, { method: "POST", body: JSON.stringify(payload) });
      await refreshGoals();
    } catch (err) {
      button.disabled = false;
      $("goal-feedback").textContent = err.message;
    }
  };

  function decisionActions(d) {
    const link = (d.links || []).find(v => v.kind === "config_change") || (d.links || []).find(v => ["authorization", "tool_permission"].includes(v.kind));
    const authorization = Boolean(link);
    return `${(link?.private_fields || []).map(path => `<label>${escapeHtml(path)} <input type="password" autocomplete="new-password" data-private-field="${escapeHtml(path)}"></label>`).join("")}
                 <div class="card-actions">
                  <button class="btn-sm btn-success" data-resolve-id="${escapeHtml(d.decision_id)}" data-resolve-choice="recommend">${authorization ? "同意本次授权" : "采用建议"}</button>
                  ${d.alternatives ? `<button class="btn-sm" data-resolve-id="${escapeHtml(d.decision_id)}" data-resolve-choice="alt">采用备选方案</button>` : ""}
                  ${authorization ? "" : `<button class="btn-sm" data-resolve-id="${escapeHtml(d.decision_id)}" data-resolve-choice="custom">自行答复</button>`}
                  <button class="btn-sm btn-danger" data-resolve-id="${escapeHtml(d.decision_id)}" data-resolve-choice="reject">拒绝</button>
                </div>`;
  }

  function renderDecisions() {
    const el = $("decisions-list");
    if (!state.decisions.length) {
      el.innerHTML = '<div class="card">当前没有需要答复的请求。</div>';
      return;
    }
    el.innerHTML = state.decisions
      .map((d) => {
        const isPending = d.status === "pending";
        const link = (d.links || []).find((item) => item.kind === "config_change") || (d.links || []).find((item) => item.kind === "tool_permission" || item.goal_id);
        const authorization = link && ["authorization","config_change","tool_permission"].includes(link.kind);
        const kind = authorization ? "需要授权" : "需要决策";
        return `
        <div class="card ${isPending ? "pending" : "resolved"}" id="decision-${escapeHtml(d.decision_id)}">
          <div class="card-title">
            <span>${isPending ? kind : "已答复"} · ${escapeHtml(d.title)}</span>
            <span class="pill">${escapeHtml(d.decision_id)} · ${escapeHtml(goalStates[d.status] || d.status)}</span>
          </div>
          <div class="card-body">${d.question !== d.title ? renderDecisionText(d.question, d) : ""}${d.context ? `\n<strong>背景</strong>　${renderRichText(d.context)}` : ""}
<strong>助理建议</strong>　${renderRichText(d.recommend)}${d.alternatives ? `\n<strong>备选方案</strong>　${renderRichText(d.alternatives)}` : ""}${d.resolution ? `\n<strong>你的答复</strong>　${renderRichText(d.resolution)}` : ""}</div>
          ${isPending ? decisionActions(d) : ""}
        </div>`;
      })
      .join("");
  }

  async function answerDecision(event) {
    const btn = event.target.closest("[data-resolve-id]");
    if (!btn || btn.disabled) return;
    const id = btn.dataset.resolveId;
    const choice = btn.dataset.resolveChoice;
    const projCh = state.activeProjectId ? projectChatChannel(state.activeProjectId) : "";
    const message =
      (state.messagesBySeat[activeChatChannel()] || []).find((m) => m.metadata?.decision_id === id) ||
      (projCh ? (state.messagesBySeat[projCh] || []).find((m) => m.metadata?.decision_id === id) : null);
    const item = state.decisions.find(d => d.decision_id === id) || message?.decision;
    if (!item) return;
    let resolution = item.recommend;
    if (choice === "reject") resolution = "用户拒绝了此请求。";
    if (choice === "alt") resolution = item.alternatives;
    if (choice === "custom") {
      if (btn.closest("#chat-messages")) {
        replyDecision = id;
        $("chat-status").textContent = "回复 · " + item.question;
        $("cancel-reply").classList.remove("hidden");
        $("chat-input").focus();
        return;
      }
      const custom = prompt(`你对“${item.title}”的决定是？`, item.recommend);
      if (!custom) return;
      resolution = custom;
    }
    btn.disabled = true;
    try {
      const fields = btn.closest(".card, .msg").querySelectorAll("[data-private-field]");
      const privateValues = Object.fromEntries(Array.from(fields, input => [input.dataset.privateField, input.value]));
      await api(`/api/decisions/${encodeURIComponent(id)}/resolve`, {
        method: "POST",
        body: JSON.stringify({ resolution, status: choice === "reject" ? "rejected" : "resolved", notify_chief: true,
          private: choice === "reject" ? undefined : privateValues }),
      });
      await loadOverview();
    } catch (err) {
      btn.disabled = false;
      window.alert(err.message);
    }
  }
  $("chat-messages").onclick = answerDecision;
  if ($("proj-chat-messages")) $("proj-chat-messages").onclick = answerDecision;
  $("decisions-list").onclick = answerDecision;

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
        selectView("chat");
        $("chat-input").value = `[Correction on L1 "${btn.dataset.correctTitle}"]: `;
        $("chat-input").focus();
      };
    });
  }

  function setProtocols(group, protocols) {
    for (const input of $(group).querySelectorAll("input")) input.checked = protocols.includes(input.value);
  }

  function selectedProtocols(group) {
    const checked = Array.from($(group).querySelectorAll("input:checked"), input => input.value);
    if (!checked.length) throw new Error("请至少选择一种网关支持的协议。");
    return checked;
  }

  function resetGatewayForm() {
    $("gw-id").value = "";
    setProtocols("gw-protocols", [state.preflight.settings.runtime_provider === "codex" ? "responses" : "messages"]);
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
    setProtocols("gw-protocols", g.protocols);
    $("gw-label").value = g.label || "";
    $("gw-model").value = g.model || "claude-sonnet-4-5";
    $("gw-url").value = g.base_url || "";
    $("gw-key").value = "";
    $("gw-proxy").value = g.proxy || "";
    $("gw-enabled").checked = g.enabled !== false;
    $("gw-form-heading").textContent = `✏️ Edit Gateway: ${g.id}`;
    $("btn-gw-cancel-edit").classList.remove("hidden");
    $("gw-form-status").textContent = g.has_api_key ? `当前密钥 ${g.api_key_masked}。更换地址或代理时，请填写对应的密钥。` : "";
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
          <span>${Object.entries(gw.routes || {}).map(([engine, r]) => `${escapeHtml(engine)} · <code>${escapeHtml(r.slot)}</code>（${r.mode === "pinned" ? "固定" : "自动"}）`).join("　") || "暂无可用网关"}</span>
          <span class="pill">已切换 ${gw.switch_count || 0} 次 · 配置文件 ${escapeHtml(gw.config_path || "~/.fulcrum/config.json")}</span>
        </div>
        <div class="muted">${escapeHtml(gw.last_switch_reason || "自动模式按优先级选择协议兼容且可用的网关。")}</div>
      </div>`;

    const cards = pool
      .map((g, idx) => {
        const probe = g.probe
          ? `${g.probe.ok ? "🟢" : "🔴"} ${escapeHtml(g.probe.detail)} (${g.probe.latency_ms}ms)`
          : "尚未探测";
        const statusClass = g.active ? "pending" : g.configured ? "check-ok" : "check-err";
        return `
        <div class="card ${statusClass}">
          <div class="card-title">
            <span>#${idx + 1} ${g.active ? "⚡ " : ""}${escapeHtml(g.label)} <code>${escapeHtml(g.id)}</code></span>
            <span class="pill">${!g.enabled ? "已禁用" : g.configured ? "可用" : "缺少密钥或地址"}</span>
          </div>
          <div class="card-body">Base URL: <code>${escapeHtml(g.base_url || "(unset)")}</code>
Model: <code>${escapeHtml(g.model)}</code> · ${g.protocols.map(p => p === "messages" ? "Messages" : "Responses").join(" + ")} · Key: <code>${escapeHtml(g.api_key_masked)}</code>${g.proxy ? ` · Proxy: <code>${escapeHtml(g.proxy)}</code>` : ""}
冷却时间 <code>${g.cooldown_remaining_sec || 0}s</code> · 探测结果 <span id="probe-res-${escapeHtml(g.id)}">${probe}</span></div>
          <div class="card-actions">
            ${g.configured ? `<button class="btn-sm btn-success" data-gw-pin="${escapeHtml(g.id)}">📌 固定此网关支持的协议</button>` : ""}
            ${g.configured ? `<button class="btn-sm" data-gw-probe-one="${escapeHtml(g.id)}">检查连接</button>` : ""}
            ${idx > 0 ? `<button class="btn-sm" data-gw-move="${escapeHtml(g.id)}" data-dir="-1">↑ 上移</button>` : ""}
            ${idx < pool.length - 1 ? `<button class="btn-sm" data-gw-move="${escapeHtml(g.id)}" data-dir="1">↓ 下移</button>` : ""}
            <button class="btn-sm" data-gw-edit="${escapeHtml(g.id)}">编辑</button>
            ${pool.length > 1 ? `<button class="btn-sm btn-danger" data-gw-del="${escapeHtml(g.id)}">删除</button>` : ""}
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

  const instanceStates = {
    starting: "启动中", running: "执行中", warm_standby: "会话待命", idle: "待命",
    queued: "排队中", waiting_gate: "等待 Gate", done: "已完成", failed: "失败",
    stopped: "已停止", interrupted: "已中断", released: "已释放",
  };

  function renderWorkbenchOverview() {
    const leaders = state.leaders.length ? state.leaders : (state.fleet.leaders || []);
    const lMax = Number(state.maxActiveLeaders || state.fleet.max_active_leaders || 6);
    const lAct = leaders.filter((l) => Number(l.active_turns || 0) > 0 || l.status === "running").length;
    state.activeLeadersCount = lAct;
    const wTotalAct = Number(state.fleet.active_worker_count || 0);
    const wTotalMax = Number(state.fleet.max_concurrent_workers || 1);
    const wWriteAct = Number(state.fleet.active_write_worker_count || 0);
    const wWriteMax = Number(state.fleet.max_write_workers || wTotalMax);
    const wReadAct = Number(state.fleet.active_read_worker_count || 0);
    const wQueued = Number(state.fleet.queued_dispatches_count || 0);
    const pendingDec = Number(state.fleet.pending_decisions_count || 0);

    if ($("kpi-leaders-val")) {
      $("kpi-leaders-val").textContent = `${lAct} / ${lMax}`;
      const residentCount = leaders.filter((l) => l.is_resident).length;
      $("kpi-leaders-sub").textContent = `池内分片 ${leaders.length} 个（常驻 ${residentCount}）`;
    }
    if ($("kpi-workers-val")) {
      $("kpi-workers-val").textContent = `${wTotalAct} / ${wTotalMax} · 写 ${wWriteAct} / ${wWriteMax}`;
      $("kpi-workers-sub").textContent = `只读运行 ${wReadAct} · 排队中 ${wQueued}`;
    }
    if ($("kpi-decisions-val")) {
      $("kpi-decisions-val").textContent = String(pendingDec);
      const pendingShortNos = (state.decisions || [])
        .filter((d) => d.status === "pending")
        .slice(0, 4)
        .map((d) => (Number(d.short_no || 0) > 0 ? `#${d.short_no}` : d.decision_id));
      $("kpi-decisions-sub").textContent = pendingDec === 0
        ? "Inbox Zero"
        : `待拍板：${pendingShortNos.join(" · ") || `${pendingDec} 项`}`;
    }
    if ($("leaders-capacity-pill")) {
      $("leaders-capacity-pill").textContent = `${lAct} / ${lMax} 活跃 · ${leaders.length} 分片`;
    }
  }

  function renderLeaderTree() {
    const el = $("leaders-tree-list");
    if (!el) return;
    let tree = Array.isArray(state.teamTree) && state.teamTree.length ? state.teamTree : null;
    if (!tree) {
      const leaders = state.leaders.length ? state.leaders : (state.fleet.leaders || []);
      const allWorkers = (state.instances.length ? state.instances : (state.fleet.instances || [])).filter(
        (inst) => ["starting", "running", "warm_standby", "idle", "queued", "waiting_gate"].includes(inst.status) || inst.keep_open
      );
      const byLeader = new Map();
      leaders.forEach((l) => byLeader.set(l.leader_key, Object.assign({}, l, { workers: [] })));
      allWorkers.forEach((w) => {
        const lk = w.caller_leader_key || w.leader_key || "owner:main";
        if (!byLeader.has(lk)) {
          byLeader.set(lk, {
            leader_key: lk,
            label: lk,
            scope: lk.startsWith("ext:") ? "external_readonly" : "owner",
            status: "standby",
            ctx_tokens: 0,
            active_turns: 0,
            is_resident: lk === "owner:main",
            last_active_at: 0,
            workers: [],
          });
        }
        byLeader.get(lk).workers.push(w);
      });
      if (!byLeader.size) {
        byLeader.set("owner:main", {
          leader_key: "owner:main",
          label: "Owner Main",
          scope: "owner",
          status: "idle",
          ctx_tokens: 0,
          active_turns: 0,
          is_resident: true,
          last_active_at: 0,
          workers: [],
        });
      }
      tree = [...byLeader.values()];
    }

    el.innerHTML = tree.map((node) => {
      const lk = String(node.leader_key || "owner:main");
      const isReadonly = node.scope === "external_readonly";
      const isRunning = Number(node.active_turns || 0) > 0 || node.status === "running";
      const cardCls = isReadonly ? "leader-readonly" : (isRunning ? "leader-running" : "");
      const canStop = !node.is_resident ? node.status !== "stopped" && node.status !== "standby" : isRunning;
      const stopLabel = node.is_resident ? "⏹️ 中止回合" : "⏹️ 停止分片";
      const workers = Array.isArray(node.workers) ? node.workers : [];
      const workersHtml = workers.length
        ? `<ul class="leader-workers-list">${workers.map((w) => {
            const isRead = w.exec_mode === "read";
            const modeBadge = `<span class="pill ${isRead ? "mode-badge-read" : "mode-badge-write"}">${isRead ? "读" : "写"}</span>`;
            const st = String(w.status || "idle");
            const fullInst = state.instances.find((x) => x.instance_id === w.instance_id) || w;
            const vit = computeLiveVitals(fullInst);
            const timingTag = vit.elapsed_sec != null
              ? `<span class="muted">· ${escapeHtml(fmtDur(vit.elapsed_sec))} / 静默 ${escapeHtml(fmtDur(vit.silent_sec))}</span>`
              : "";
            return `
              <li class="leader-worker-row">
                <span>
                  <span title="${escapeHtml(vit.health_label)}">${vit.health_icon}</span>
                  ${modeBadge}
                  <code>${escapeHtml(w.instance_id)}</code>
                  <span class="pill">${escapeHtml(w.agent_id || "")}</span>
                  <strong>${escapeHtml(w.title || w.last_step || w.task_id || "")}</strong>
                  ${timingTag}
                </span>
                <span style="display:inline-flex; gap:6px; align-items:center;">
                  <span class="pill">${escapeHtml(vit.health_label || instanceStates[st] || st)}</span>
                  <button type="button" class="btn-sm" data-observe-instance="${escapeHtml(w.instance_id)}">👁️ 观测</button>
                </span>
              </li>`;
          }).join("")}</ul>`
        : '<div class="muted" style="margin-top:6px;">└─ 当前无在途 Worker</div>';

      return `
        <article class="leader-tree-card ${cardCls}" data-leader-key="${escapeHtml(lk)}">
          <div class="card-title" style="margin-bottom:4px;">
            <span>
              <code>${escapeHtml(lk)}</code>
              · <strong>${escapeHtml(node.label || lk)}</strong>
              ${node.is_resident ? '<span class="pill mode-badge-write">常驻</span>' : ""}
              <span class="pill">${escapeHtml(node.scope || "owner")}</span>
            </span>
            <span class="btn-row" style="align-items:center;">
              <span class="pill">${escapeHtml(node.status || "idle")}</span>
              ${canStop ? `<button type="button" class="btn-sm btn-danger" data-leader-stop="${escapeHtml(lk)}">${stopLabel}</button>` : ""}
            </span>
          </div>
          <div class="muted">
            ctx_tokens=<code>${escapeHtml(String(node.ctx_tokens || 0))}</code>
            · active_turns=<code>${escapeHtml(String(node.active_turns || 0))}</code>
            · 名下 Worker <code>${escapeHtml(String(workers.length))}</code>
            ${node.last_active_at ? ` · 最近活跃 ${escapeHtml(fmtTime(node.last_active_at))}` : ""}
          </div>
          ${workersHtml}
        </article>`;
    }).join("");
  }

  function renderAgents() {
    const agents = state.agents.length ? state.agents : (state.fleet.agents || []);
    const grid = $("agents-grid");
    if (!grid) return;
    $("agents-count-pill").textContent = `${agents.filter((a) => a.enabled).length}/${agents.length} 启用`;
    grid.innerHTML = agents.map((ag) => {
      const p = ag.probe;
      const cls = !ag.enabled ? "agent-disabled" : ((p ? p.ok : ag.installed) ? "agent-ok" : "agent-warn");
      const statusText = !ag.enabled
        ? "已禁用"
        : (p ? `${p.ok ? "🟢 探活正常" : "🔴 探活失败"} (${p.latency_ms || 0}ms)${p.version ? " · " + p.version : ""}`
          : (ag.installed ? "🟢 已检测到二进制" : "🟡 未检测到二进制"));
      const caps = Object.entries(ag.capabilities || {})
        .filter(([, v]) => Boolean(v))
        .map(([k]) => `<span class="pill">${escapeHtml(k.replace(/^supports_/, ""))}</span>`)
        .join("");
      return `
        <article class="agent-card ${cls}">
          <div class="card-title" style="margin-bottom:0;">
            <span><strong>${escapeHtml(ag.display_name || ag.id)}</strong> <code>${escapeHtml(ag.id)}</code></span>
            ${ag.is_default ? '<span class="pill">默认</span>' : ""}
          </div>
          <div class="muted">${escapeHtml(statusText)}</div>
          <div class="muted">路径 <code>${escapeHtml(ag.resolved_bin || ag.configured_bin || ag.id)}</code></div>
          <div class="muted">默认模型 <code>${escapeHtml(ag.default_model || "(CLI 默认)")}</code> · 协议 <code>${escapeHtml((ag.gateway_protocols || []).join(",") || "native")}</code></div>
          ${p && !p.ok && p.detail ? `<div class="muted" style="color:var(--red-text);">${escapeHtml(p.detail)}</div>` : ""}
          <div class="cap-tags">${caps}</div>
        </article>`;
    }).join("") || '<p class="muted">暂无已注册 Agent CLI。</p>';

    const enabledAgents = agents.filter((a) => a.enabled);
    const dispAgent = $("disp-agent");
    if (dispAgent) {
      const prev = dispAgent.value;
      dispAgent.replaceChildren(
        new Option(`自动 (${state.fleet.execution?.default_agent || "claude"})`, ""),
        ...enabledAgents.map((a) => new Option(`${a.display_name || a.id} (${a.id})`, a.id))
      );
      if ([...dispAgent.options].some((o) => o.value === prev)) dispAgent.value = prev;
    }
    for (const selId of ["pdisp-agent", "pe-agent"]) {
      const el = $(selId);
      if (!el) continue;
      const prev = el.value;
      const defaultLbl = selId === "pdisp-agent" ? "默认（项目 / 全局）" : "继承全局默认";
      el.replaceChildren(
        new Option(defaultLbl, ""),
        ...enabledAgents.map((a) => new Option(`${a.display_name || a.id} (${a.id})`, a.id))
      );
      if ([...el.options].some((o) => o.value === prev)) el.value = prev;
    }

    const dispProfile = $("disp-profile");
    if (dispProfile) {
      const prev = dispProfile.value;
      const profiles = state.fleet.profiles || state.preflight?.settings?.profiles || {};
      dispProfile.replaceChildren(
        new Option("不使用预设", ""),
        ...Object.entries(profiles).map(([pid, pc]) => new Option(`${pid}${pc.agent ? " · " + pc.agent : ""}`, pid))
      );
      if ([...dispProfile.options].some((o) => o.value === prev)) dispProfile.value = prev;
    }
  }

  function fmtDur(seconds) {
    if (seconds == null || Number.isNaN(Number(seconds))) return "-";
    const sec = Math.max(0, Math.round(Number(seconds)));
    if (sec < 60) return `${sec}s`;
    const mins = Math.floor(sec / 60);
    const rem = sec % 60;
    if (mins < 60) return `${mins}m ${String(rem).padStart(2, "0")}s`;
    const hrs = Math.floor(mins / 60);
    const remM = mins % 60;
    return `${hrs}h ${String(remM).padStart(2, "0")}m`;
  }

  function computeLiveVitals(inst) {
    const st = String(inst?.status || "idle").toLowerCase();
    const isRunning = st === "starting" || st === "running";
    const nowSec = Date.now() / 1000;
    const startedAt = Number(inst?.started_at || inst?.created_at || 0);
    const lastOut = Number(inst?.last_output_at || inst?.updated_at || startedAt || 0);
    const elapsedSec = isRunning && startedAt > 0 ? Math.max(0, nowSec - startedAt) : (inst?.elapsed_sec ?? null);
    const silentSec = isRunning && lastOut > 0 ? Math.max(0, nowSec - lastOut) : (inst?.silent_sec ?? null);

    let healthState = inst?.health_state || "idle";
    let healthLabel = inst?.health_label || instanceStates[st] || st;
    let healthReason = inst?.health_reason || "";
    const icons = {
      active: "🟢", quiet: "🟡", waiting_permission: "🟠", verifying: "🔵",
      suspected_stuck: "🔴", queued: "⏳", idle: "⚪", completed: "✅",
      failed: "❌", stopped: "⏹️", released: "🗑️",
    };
    if (isRunning) {
      if (inst?.waiting_permission || Number(inst?.pending_permissions || 0) > 0) {
        healthState = "waiting_permission";
        healthLabel = "等待授权";
      } else if (inst?.verifying) {
        healthState = "verifying";
        healthLabel = "机器验收中";
      } else if (inst?.child_pid && inst?.child_alive === false) {
        healthState = "suspected_stuck";
        healthLabel = "子进程失联";
      } else if (silentSec != null && silentSec >= 180) {
        healthState = "suspected_stuck";
        healthLabel = "疑似卡住";
        healthReason = `已连续 ${fmtDur(silentSec)} 无新输出，建议查看 stderr 或介入指导。`;
      } else if (silentSec != null && silentSec >= 45) {
        healthState = "quiet";
        healthLabel = "长耗时 / 思考中";
        healthReason = `距上次输出 ${fmtDur(silentSec)}，进程仍存活。`;
      } else {
        healthState = "active";
        healthLabel = inst?.is_planner ? "规划 / 汇总中" : "活跃推进";
        healthReason = inst?.current_tool
          ? `正在执行：${String(inst.current_tool).slice(0, 80)}`
          : (inst?.is_planner ? "Goal 编排器正在规划拆单或汇总交付结果。" : "持续输出事件中。");
      }
    }
    return {
      elapsed_sec: elapsedSec,
      silent_sec: silentSec,
      health_state: healthState,
      health_icon: icons[healthState] || inst?.health_icon || "⚪",
      health_label: healthLabel,
      health_reason: healthReason,
    };
  }

  function renderInstances() {
    renderWorkbenchOverview();
    renderLeaderTree();
    const summaryEl = $("instances-budget-summary");
    if (summaryEl) {
      const act = state.fleet.active_worker_count || 0;
      const cap = state.fleet.max_concurrent_workers || 1;
      const wAct = state.fleet.active_write_worker_count || 0;
      const wCap = state.fleet.max_write_workers || cap;
      const q = state.fleet.queued_dispatches_count || 0;
      summaryEl.textContent = `总并发 ${act} / ${cap} · 写配额 ${wAct} / ${wCap}` + (q ? ` · 排队中 ${q}` : "") + ` · 默认 Agent：${state.fleet.execution?.default_agent || "claude"}`;
    }
    const list = $("instances-list");
    if (!list) return;
    const all = state.instances.length ? state.instances : (state.fleet.instances || []);
    const filter = state.instanceFilter || "all";
    const activeSet = new Set(["starting", "running", "warm_standby", "idle", "queued", "waiting_gate"]);
    const filtered = all.filter((inst) => {
      if (filter === "active") return activeSet.has(inst.status) || Boolean(inst.keep_open);
      if (filter === "done") return ["done", "failed", "stopped", "interrupted"].includes(inst.status);
      if (filter === "released") return inst.status === "released";
      return true;
    });
    if (!filtered.length) {
      list.innerHTML = '<div class="card muted">当前筛选条件下暂无动态实例。可在上方手动派发或向助理委托任务。</div>';
      return;
    }
    list.innerHTML = filtered.map((inst) => {
      const st = inst.status || "idle";
      const vit = computeLiveVitals(inst);
      const cls = vit.health_state === "suspected_stuck" || st === "failed"
        ? "check-err"
        : (st === "running" || st === "starting" || st === "waiting_gate" ? "pending" : st === "released" ? "resolved" : "check-ok");
      const isReleased = st === "released";
      const canStop = activeSet.has(st);
      const isRead = inst.exec_mode === "read";
      const modePill = `<span class="pill ${isRead ? "mode-badge-read" : "mode-badge-write"}">${isRead ? "读" : "写"}</span>`;
      const roleTags = [];
      if (inst.worker_role) roleTags.push(inst.worker_role);
      if (inst.tier) roleTags.push(String(inst.tier).toUpperCase());
      if (inst.cr_verdict) roleTags.push(inst.cr_verdict);
      if (inst.architect_status) roleTags.push(inst.architect_status);
      const rolePill = roleTags.length ? `<span class="pill role-badge">${escapeHtml(roleTags.join(" · "))}</span> ` : "";
      const projTags = [];
      if (inst.project_id) projTags.push(`📁 ${inst.project_id}`);
      if (Array.isArray(inst.linked_projects) && inst.linked_projects.length) projTags.push(`+${inst.linked_projects.join(",")}`);
      const projPill = projTags.length ? `<span class="pill proj-badge">${escapeHtml(projTags.join(" "))}</span> ` : "";
      const ownerLk = inst.caller_leader_key || inst.leader_key || "";
      const metaParts = [
        `agent=${inst.agent_id || "?"}`,
        ownerLk ? `leader=${ownerLk}` : "",
        inst.model ? `model=${inst.model}` : "",
        inst.effort ? `effort=${inst.effort}` : "",
        inst.profile_id ? `profile=${inst.profile_id}` : "",
        `turns=${inst.turn_count || 0}`,
        inst.tool_calls_count ? `tools=${inst.tool_calls_count}` : "",
      ].filter(Boolean);
      const vitChips = [];
      if (vit.elapsed_sec != null) vitChips.push(`<span class="obs-timing-chip" data-live-elapsed="${escapeHtml(inst.instance_id)}">⏱ 已跑 ${escapeHtml(fmtDur(vit.elapsed_sec))}</span>`);
      if (vit.silent_sec != null) {
        const sCls = vit.silent_sec >= 180 ? "danger" : (vit.silent_sec >= 45 ? "warn" : "");
        vitChips.push(`<span class="obs-timing-chip ${sCls}" data-live-silent="${escapeHtml(inst.instance_id)}">🤫 静默 ${escapeHtml(fmtDur(vit.silent_sec))}</span>`);
      }
      if (inst.current_tool) vitChips.push(`<span class="obs-current-tool-chip">🔧 ${escapeHtml(inst.current_tool)}</span>`);
      return `
        <article class="card ${cls}" data-instance="${escapeHtml(inst.instance_id)}">
          <div class="card-title">
            <span>${modePill} ${projPill}${rolePill}<code>${escapeHtml(inst.instance_id)}</code> · <strong>${escapeHtml(inst.title || inst.seat_name || inst.agent_id)}</strong></span>
            <span>
              ${inst.keep_open ? '<span class="pill mode-badge-write">keep_open</span> ' : ""}
              <span class="obs-health-pill health-${escapeHtml(vit.health_state)}">${vit.health_icon} ${escapeHtml(vit.health_label)}</span>
            </span>
          </div>
          <div class="muted" style="margin-bottom:6px;">${escapeHtml(metaParts.join(" · "))} · ${escapeHtml(fmtTime(inst.updated_at))}</div>
          ${vitChips.length ? `<div class="observer-timing-row" style="margin-bottom:6px;">${vitChips.join("")}</div>` : ""}
          ${inst.last_step ? `<div class="goal-text" style="margin-block:4px;">${escapeHtml(inst.last_step)}</div>` : ""}
          ${inst.last_result ? `<div class="goal-text muted" style="margin-block:4px;">${escapeHtml(String(inst.last_result).slice(0, 260))}</div>` : ""}
          <div class="card-actions" style="margin-top:8px;">
            <button type="button" class="btn-sm btn-primary" data-inst-action="observe">👁️ 实时观测 &amp; 指导</button>
            ${!isReleased ? `<button type="button" class="btn-sm ${inst.keep_open ? "btn-warn" : ""}" data-inst-action="keep-open" data-keep-next="${inst.keep_open ? "0" : "1"}">${inst.keep_open ? "🔓 取消 Keep-Open" : "🔒 保持开启"}</button>` : ""}
            ${canStop ? '<button type="button" class="btn-sm btn-danger" data-inst-action="stop">⏹️ 停止</button>' : ""}
            ${!isReleased ? '<button type="button" class="btn-sm btn-danger" data-inst-action="release">🗑️ 释放实例</button>' : ""}
          </div>
        </article>`;
    }).join("");
  }

  // ── Live Worker Observer & Direct Steering Cockpit ──────────────────────────
  function _sortedObserverInstances() {
    const all = state.instances.length ? state.instances : (state.fleet.instances || []);
    const rank = (x) => {
      const vit = computeLiveVitals(x);
      if (vit.health_state === "suspected_stuck") return 0;
      if (vit.health_state === "waiting_permission") return 1;
      if (x.status === "running" || x.status === "starting") return 2;
      if (x.status === "queued") return 3;
      if (x.status === "warm_standby" || x.status === "idle") return 4;
      if (x.status === "released") return 6;
      return 5;
    };
    return [...all].sort((a, b) => {
      const d = rank(a) - rank(b);
      return d !== 0 ? d : Number(b.updated_at || 0) - Number(a.updated_at || 0);
    });
  }

  function renderObserverList() {
    const listEl = $("observer-worker-list");
    if (!listEl) return;
    const ordered = _sortedObserverInstances();
    const filter = state.observerFilter || "all";
    const filtered = ordered.filter((inst) => {
      const vit = computeLiveVitals(inst);
      if (filter === "active") return ["starting", "running", "waiting_gate", "queued"].includes(inst.status);
      if (filter === "stuck") return vit.health_state === "suspected_stuck" || vit.health_state === "waiting_permission";
      if (filter === "done") return ["done", "failed", "stopped", "interrupted", "timeout", "warm_standby", "idle"].includes(inst.status);
      return inst.status !== "released";
    });
    const runningN = ordered.filter((x) => ["starting", "running"].includes(x.status)).length;
    const stuckN = ordered.filter((x) => computeLiveVitals(x).health_state === "suspected_stuck").length;
    const sumEl = $("observer-list-summary");
    if (sumEl) {
      sumEl.textContent = stuckN > 0
        ? `运行 ${runningN} · 🔴 疑似卡住 ${stuckN}`
        : `运行 ${runningN} · 共 ${ordered.filter((x) => x.status !== "released").length} 个实例`;
    }
    if (!filtered.length) {
      listEl.innerHTML = '<div class="muted" style="padding:14px; text-align:center;">当前筛选下暂无 Worker 实例。</div>';
      return;
    }
    listEl.innerHTML = filtered.map((inst) => {
      const vit = computeLiveVitals(inst);
      const sel = inst.instance_id === state.observerSelectedId ? "selected" : "";
      const isPlanner = Boolean(inst.is_planner);
      const modeTag = isPlanner ? "🧠 规划" : (inst.exec_mode === "read" ? "读" : "写");
      const modeCls = isPlanner ? "role-badge" : (inst.exec_mode === "read" ? "mode-badge-read" : "mode-badge-write");
      const timingBits = [];
      if (vit.elapsed_sec != null) timingBits.push(`⏱ ${fmtDur(vit.elapsed_sec)}`);
      if (vit.silent_sec != null) timingBits.push(`静默 ${fmtDur(vit.silent_sec)}`);
      if (inst.tool_calls_count) timingBits.push(`🔧${inst.tool_calls_count}`);
      const stepLine = inst.current_tool || inst.last_step || inst.health_reason || "";
      return `
        <button type="button" class="obs-list-item health-${escapeHtml(vit.health_state)} ${sel}" data-obs-select="${escapeHtml(inst.instance_id)}">
          <div class="obs-list-head">
            <span class="obs-list-title">${vit.health_icon} ${escapeHtml(inst.title || inst.seat_name || inst.instance_id)}</span>
            <span class="pill ${modeCls}">${modeTag}</span>
          </div>
          <div class="obs-list-meta">
            <span>${escapeHtml(inst.agent_id || "?")}</span>
            ${inst.project_id ? `<span>· 📁 ${escapeHtml(inst.project_id)}</span>` : ""}
            ${inst.worker_role ? `<span>· ${escapeHtml(inst.worker_role)}</span>` : ""}
            <span data-obs-list-health="${escapeHtml(inst.instance_id)}">· ${escapeHtml(vit.health_label)}</span>
            ${timingBits.length ? `<span data-obs-list-timing="${escapeHtml(inst.instance_id)}">· ${escapeHtml(timingBits.join(" · "))}</span>` : ""}
          </div>
          ${stepLine ? `<div class="obs-list-step">${escapeHtml(stepLine)}</div>` : ""}
        </button>`;
    }).join("");
  }

  function _eventKindMeta(kind) {
    const map = {
      tool_use: { icon: "🔧", label: "工具调用" },
      tool_result: { icon: "📤", label: "工具结果" },
      thinking: { icon: "💭", label: "思考过程" },
      text: { icon: "💬", label: "模型输出" },
      owner_guidance: { icon: "🎯", label: "现场指导" },
      error: { icon: "❌", label: "错误" },
      l3_blocked: { icon: "🛑", label: "L3 护栏拦截" },
      l3_match: { icon: "🛡️", label: "PreToolUse 策略" },
      done: { icon: "✅", label: "轮次结束" },
      system: { icon: "⚙️", label: "系统" },
    };
    return map[kind] || { icon: "•", label: kind || "event" };
  }

  function _renderSingleObserverEvent(ev) {
    const kind = String(ev.kind || "info");
    const meta = _eventKindMeta(kind);
    const det = ev.detail && typeof ev.detail === "object" ? ev.detail : {};
    const isErr = kind === "tool_result" && det.success === false;
    let bodyHtml = `<div class="obs-ev-summary">${escapeHtml(ev.summary || "")}</div>`;
    let detailHtml = "";

    if (kind === "owner_guidance") {
      const fullTxt = det.instruction || ev.summary || "";
      const modeTag = det.mode ? ` · ${det.mode}` : "";
      bodyHtml = `<div class="obs-ev-summary"><strong>${escapeHtml(det.sender || "owner")}${escapeHtml(modeTag)}</strong><div style="margin-top:4px; white-space:pre-wrap;">${escapeHtml(fullTxt)}</div></div>`;
    } else if (kind === "text") {
      const fullTxt = det.text || ev.summary || "";
      bodyHtml = `<div class="obs-ev-summary">${renderRichText(fullTxt)}</div>`;
    } else if (kind === "thinking") {
      const fullThink = det.thinking || ev.summary || "";
      bodyHtml = `<details class="obs-ev-detail"><summary>💭 ${escapeHtml((ev.summary || "").slice(0, 110))}</summary><pre class="obs-ev-code">${escapeHtml(fullThink)}</pre></details>`;
    } else if (kind === "tool_use") {
      const extraLines = [];
      if (det.command) extraLines.push(`$ ${det.command}`);
      if (det.file_path) extraLines.push(`file: ${det.file_path}`);
      if (det.pattern) extraLines.push(`pattern: ${det.pattern}`);
      if (!extraLines.length && det.input && Object.keys(det.input).length) {
        try { extraLines.push(JSON.stringify(det.input, null, 2)); } catch {}
      }
      if (extraLines.length) {
        detailHtml = `<details class="obs-ev-detail"><summary>查看工具参数 / 命令</summary><pre class="obs-ev-code">${escapeHtml(extraLines.join("\n"))}</pre></details>`;
      }
    } else if (kind === "tool_result") {
      const statusBadge = det.success === false ? "❌ 失败" : "✅ 成功";
      const codeStr = det.exit_code != null ? ` (exit=${det.exit_code})` : "";
      bodyHtml = `<div class="obs-ev-summary"><span>${statusBadge}${escapeHtml(codeStr)}</span> · ${escapeHtml(ev.summary || "")}</div>`;
      if (det.output_preview) {
        detailHtml = `<details class="obs-ev-detail"><summary>查看输出预览</summary><pre class="obs-ev-code">${escapeHtml(det.output_preview)}</pre></details>`;
      }
    }

    return `
      <div class="obs-ev-card kind-${escapeHtml(kind)} ${isErr ? "is-err" : ""}">
        <div class="obs-ev-head">
          <span class="obs-ev-kind">${meta.icon} ${escapeHtml(meta.label)}</span>
          <span>${fmtTime(ev.timestamp)}</span>
        </div>
        ${bodyHtml}
        ${detailHtml}
      </div>`;
  }

  function _eventMatchesObserverTab(ev, tab) {
    const k = String(ev?.kind || "");
    if (tab === "tools") return ["tool_use", "tool_result", "owner_guidance", "error", "l3_blocked", "done"].includes(k);
    if (tab === "thinking") return k !== "system";
    return k !== "thinking";
  }

  function appendObserverEventsToDOM(newEvents) {
    const timelineEl = $("obs-timeline");
    const countEl = $("obs-event-count");
    if (countEl) countEl.textContent = `${state.observerEvents.length} 条事件`;
    if (!timelineEl || !Array.isArray(newEvents) || !newEvents.length) return;
    const tab = state.observerStreamTab || "all";
    if (tab === "result" || tab === "stderr") return;
    const matching = newEvents.filter((ev) => _eventMatchesObserverTab(ev, tab));
    if (!matching.length) return;
    // Remove placeholder empty notice if present
    if (!timelineEl.querySelector(".obs-ev-card")) {
      timelineEl.innerHTML = "";
    }
    const tpl = document.createElement("template");
    tpl.innerHTML = matching.map(_renderSingleObserverEvent).join("");
    timelineEl.appendChild(tpl.content);
    while (timelineEl.children.length > 500) {
      timelineEl.removeChild(timelineEl.firstElementChild);
    }
    if (state.observerAutoScroll) {
      const wrap = $("obs-stream-wrap");
      if (wrap) wrap.scrollTop = wrap.scrollHeight;
    }
  }

  function renderObserverTimeline() {
    const timelineEl = $("obs-timeline");
    const resultEl = $("obs-result-panel");
    const stderrEl = $("obs-stderr-panel");
    const countEl = $("obs-event-count");
    if (!timelineEl || !resultEl || !stderrEl) return;

    const tab = state.observerStreamTab || "all";
    document.querySelectorAll("[data-obs-tab]").forEach((btn) => {
      btn.classList.toggle("active", btn.dataset.obsTab === tab);
    });
    if (countEl) countEl.textContent = `${state.observerEvents.length} 条事件`;

    const showResult = tab === "result";
    const showStderr = tab === "stderr";
    timelineEl.classList.toggle("hidden", showResult || showStderr);
    resultEl.classList.toggle("hidden", !showResult);
    stderrEl.classList.toggle("hidden", !showStderr);

    if (showResult) {
      const txt = state.observerResult || state.observerError || "（当前尚无阶段或最终结果输出）";
      resultEl.innerHTML = renderRichText(txt);
      return;
    }
    if (showStderr) {
      stderrEl.textContent = state.observerStderr || "（当前无 stderr 输出）";
      return;
    }

    const filtered = state.observerEvents.filter((ev) => _eventMatchesObserverTab(ev, tab));
    if (!filtered.length) {
      timelineEl.innerHTML = '<div class="muted" style="padding:18px; text-align:center;">等待流式事件抵达…（工具调用、思考过程、文本输出与你的指导会实时显示在这里）</div>';
      return;
    }
    timelineEl.innerHTML = filtered.map(_renderSingleObserverEvent).join("");
    if (state.observerAutoScroll) {
      const wrap = $("obs-stream-wrap");
      if (wrap) wrap.scrollTop = wrap.scrollHeight;
    }
  }

  function renderObserverDetail() {
    const emptyEl = $("observer-empty");
    const detailEl = $("observer-detail");
    if (!emptyEl || !detailEl) return;

    const iid = state.observerSelectedId;
    const fromList = state.instances.find((x) => x.instance_id === iid);
    const inst = fromList || state.observerDetailInst;
    if (!iid || !inst) {
      emptyEl.classList.remove("hidden");
      detailEl.classList.add("hidden");
      return;
    }
    emptyEl.classList.add("hidden");
    detailEl.classList.remove("hidden");

    const vit = computeLiveVitals(inst);
    const hBadge = $("obs-health-badge");
    if (hBadge) {
      hBadge.className = `obs-health-pill health-${vit.health_state}`;
      hBadge.textContent = `${vit.health_icon} ${vit.health_label}`;
    }
    if ($("obs-worker-title")) $("obs-worker-title").textContent = inst.title || inst.seat_name || iid;
    if ($("obs-worker-id")) $("obs-worker-id").textContent = iid;
    if ($("obs-health-reason")) $("obs-health-reason").textContent = vit.health_reason || "";

    const timingEl = $("obs-timing");
    if (timingEl) {
      const chips = [];
      if (vit.elapsed_sec != null) chips.push(`<span class="obs-timing-chip">⏱ 已运行 ${escapeHtml(fmtDur(vit.elapsed_sec))}</span>`);
      if (vit.silent_sec != null) {
        const sCls = vit.silent_sec >= 180 ? "danger" : (vit.silent_sec >= 45 ? "warn" : "");
        chips.push(`<span class="obs-timing-chip ${sCls}">🤫 距上次输出 ${escapeHtml(fmtDur(vit.silent_sec))}</span>`);
      }
      const evToolCount = state.observerEvents.filter((e) => e.kind === "tool_use").length;
      const toolCalls = Math.max(Number(inst.tool_calls_count || 0), evToolCount);
      chips.push(`<span class="obs-timing-chip">🔧 工具调用 ${toolCalls} 次</span>`);
      chips.push(`<span class="obs-timing-chip">🔁 轮次 ${Number(inst.turn_count || 0)}</span>`);
      if (inst.child_pid) {
        const aliveTag = inst.child_alive === false ? "已退出" : "存活";
        chips.push(`<span class="obs-timing-chip ${inst.child_alive === false ? "danger" : ""}">PID ${escapeHtml(String(inst.child_pid))} (${aliveTag})</span>`);
      }
      timingEl.innerHTML = chips.join("");
    }

    const metaEl = $("obs-meta-strip");
    if (metaEl) {
      const isRead = inst.exec_mode === "read";
      const bits = [
        `<span class="pill ${isRead ? "mode-badge-read" : "mode-badge-write"}">${isRead ? "读" : "写"}</span>`,
        inst.project_id ? `<span class="pill proj-badge">📁 ${escapeHtml(inst.project_id)}${(inst.linked_projects || []).length ? ` +${escapeHtml(inst.linked_projects.join(","))}` : ""}</span>` : "",
        `<span>引擎：<strong>${escapeHtml(inst.agent_id || "?")}</strong>${inst.model ? ` / ${escapeHtml(inst.model)}` : ""}</span>`,
        inst.worker_role ? `<span class="pill role-badge">${escapeHtml(inst.worker_role)}${inst.tier ? ` · ${escapeHtml(String(inst.tier).toUpperCase())}` : ""}</span>` : "",
        inst.caller_leader_key ? `<span>Leader：<code>${escapeHtml(inst.caller_leader_key)}</code></span>` : "",
        inst.workspace ? `<span>目录：<code>${escapeHtml(inst.workspace)}</code></span>` : "",
        inst.current_tool ? `<span class="obs-current-tool-chip">🔧 当前：${escapeHtml(inst.current_tool)}</span>` : "",
      ].filter(Boolean);
      metaEl.innerHTML = bits.join("");
    }

    const st = String(inst.status || "idle");
    const isPlanner = Boolean(inst.is_planner);
    const isRunning = st === "starting" || st === "running";
    const isReleased = st === "released";
    const isQueued = st === "queued";
    const canLiveInject = !isPlanner && Boolean(inst.supports_live_inject);
    const keepBtn = $("obs-btn-keep");
    if (keepBtn) {
      keepBtn.disabled = isReleased || isPlanner;
      keepBtn.textContent = inst.keep_open ? "🔓 取消 Keep-Open" : "🔒 Keep-Open";
      keepBtn.className = inst.keep_open ? "btn-sm btn-warn" : "btn-sm";
    }
    if ($("obs-btn-stop")) $("obs-btn-stop").disabled = isPlanner || !["starting", "running", "waiting_gate", "queued"].includes(st);
    if ($("obs-btn-release")) $("obs-btn-release").disabled = isReleased || isPlanner;

    const hintEl = $("obs-steer-hint");
    if (hintEl) {
      hintEl.textContent = inst.steering_hint || "";
      hintEl.className = (!isPlanner && isRunning && !canLiveInject) || vit.health_state === "suspected_stuck"
        ? "obs-steer-hint warn"
        : "obs-steer-hint";
    }
    const primaryBtn = $("obs-btn-guide-primary");
    const interruptBtn = $("obs-btn-guide-interrupt");
    const inputEl = $("obs-guide-input");
    const guideForm = $("obs-guide-form");
    if (guideForm) guideForm.classList.toggle("hidden", isPlanner);
    if (inputEl) inputEl.disabled = isPlanner || isReleased || isQueued || state.observerSending;
    if (primaryBtn) {
      if (isPlanner) {
        primaryBtn.classList.add("hidden");
      } else if (isRunning && canLiveInject) {
        primaryBtn.textContent = "⚡ 实时热注入";
        primaryBtn.disabled = state.observerSending;
        primaryBtn.classList.remove("hidden");
      } else if (isRunning && !canLiveInject) {
        primaryBtn.classList.add("hidden");
      } else {
        primaryBtn.textContent = "▶️ 续跑指导";
        primaryBtn.disabled = isReleased || isQueued || state.observerSending;
        primaryBtn.classList.remove("hidden");
      }
    }
    if (interruptBtn) {
      interruptBtn.className = isRunning && !canLiveInject ? "btn-primary" : "btn-sm btn-warn";
      interruptBtn.classList.toggle("hidden", isPlanner || !isRunning);
      interruptBtn.disabled = isPlanner || !isRunning || state.observerSending;
    }
  }

  function renderChatLiveStatus() {
    const statusEl = $("chat-status");
    if (!statusEl || state.view !== "chat") return;
    const seat = (state.fleet.seats || []).find((s) => s.id === state.activeSeatId);
    const chiefRunning = seat && seat.state === "running";
    const runningWorkers = state.instances.filter((x) => !x.is_planner && ["starting", "running"].includes(x.status));
    const runningPlanners = state.instances.filter((x) => x.is_planner && ["starting", "running"].includes(x.status));

    if (!chiefRunning && !runningWorkers.length && !runningPlanners.length) {
      if (statusEl.dataset.liveBar === "1") {
        statusEl.textContent = "";
        statusEl.dataset.liveBar = "";
      }
      return;
    }
    const parts = [];
    if (chiefRunning) {
      const step = state.chiefLiveStep || "思考处理中…";
      parts.push(`<span>🧠 助理处理中：${escapeHtml(step.slice(0, 90))}</span>`);
    }
    if (runningWorkers.length) {
      const w = runningWorkers[0];
      const vit = computeLiveVitals(w);
      const step = w.current_tool || w.last_step || vit.health_label;
      const more = runningWorkers.length > 1 ? ` 等 ${runningWorkers.length} 个` : "";
      parts.push(
        `<span>${vit.health_icon} Worker${more} (${escapeHtml(fmtDur(vit.elapsed_sec))})：${escapeHtml(String(step).slice(0, 80))}</span>` +
        ` <button type="button" class="btn-sm" data-chat-observe="${escapeHtml(w.instance_id)}">👁️ 实时观测</button>`
      );
    } else if (runningPlanners.length) {
      const p = runningPlanners[0];
      const vit = computeLiveVitals(p);
      parts.push(
        `<span>🧠 Goal 正在规划 / 汇总结果 (${escapeHtml(fmtDur(vit.elapsed_sec))})，完成后会自动回复…</span>` +
        ` <button type="button" class="btn-sm" data-chat-observe="${escapeHtml(p.instance_id)}">👁️ 查看进度</button>`
      );
    }
    statusEl.dataset.liveBar = "1";
    statusEl.innerHTML = parts.join(" · ");
  }

  function updateLiveTimingBadges() {
    const instMap = new Map(state.instances.map((x) => [x.instance_id, x]));
    if (state.view === "instances") {
      document.querySelectorAll("[data-live-elapsed]").forEach((el) => {
        const inst = instMap.get(el.dataset.liveElapsed);
        if (!inst) return;
        const vit = computeLiveVitals(inst);
        if (vit.elapsed_sec != null) el.textContent = `⏱ 已跑 ${fmtDur(vit.elapsed_sec)}`;
      });
      document.querySelectorAll("[data-live-silent]").forEach((el) => {
        const inst = instMap.get(el.dataset.liveSilent);
        if (!inst) return;
        const vit = computeLiveVitals(inst);
        if (vit.silent_sec != null) {
          el.textContent = `🤫 静默 ${fmtDur(vit.silent_sec)}`;
          el.className = `obs-timing-chip ${vit.silent_sec >= 180 ? "danger" : (vit.silent_sec >= 45 ? "warn" : "")}`;
        }
      });
      return;
    }
    if (state.view === "observer") {
      document.querySelectorAll("[data-obs-list-timing]").forEach((el) => {
        const inst = instMap.get(el.dataset.obsListTiming);
        if (!inst) return;
        const vit = computeLiveVitals(inst);
        const bits = [];
        if (vit.elapsed_sec != null) bits.push(`⏱ ${fmtDur(vit.elapsed_sec)}`);
        if (vit.silent_sec != null) bits.push(`静默 ${fmtDur(vit.silent_sec)}`);
        if (inst.tool_calls_count) bits.push(`🔧${inst.tool_calls_count}`);
        el.textContent = bits.length ? `· ${bits.join(" · ")}` : "";
      });
      document.querySelectorAll("[data-obs-list-health]").forEach((el) => {
        const inst = instMap.get(el.dataset.obsListHealth);
        if (!inst) return;
        const vit = computeLiveVitals(inst);
        el.textContent = `· ${vit.health_label}`;
      });
      const selInst = instMap.get(state.observerSelectedId) || state.observerDetailInst;
      if (selInst) {
        const vit = computeLiveVitals(selInst);
        const hBadge = $("obs-health-badge");
        if (hBadge) {
          hBadge.className = `obs-health-pill health-${vit.health_state}`;
          hBadge.textContent = `${vit.health_icon} ${vit.health_label}`;
        }
        if ($("obs-health-reason")) $("obs-health-reason").textContent = vit.health_reason || "";
        const timingEl = $("obs-timing");
        if (timingEl) {
          const chips = [];
          if (vit.elapsed_sec != null) chips.push(`<span class="obs-timing-chip">⏱ 已运行 ${escapeHtml(fmtDur(vit.elapsed_sec))}</span>`);
          if (vit.silent_sec != null) {
            const sCls = vit.silent_sec >= 180 ? "danger" : (vit.silent_sec >= 45 ? "warn" : "");
            chips.push(`<span class="obs-timing-chip ${sCls}">🤫 距上次输出 ${escapeHtml(fmtDur(vit.silent_sec))}</span>`);
          }
          const evToolCount = state.observerEvents.filter((e) => e.kind === "tool_use").length;
          const toolCalls = Math.max(Number(selInst.tool_calls_count || 0), evToolCount);
          chips.push(`<span class="obs-timing-chip">🔧 工具调用 ${toolCalls} 次</span>`);
          chips.push(`<span class="obs-timing-chip">🔁 轮次 ${Number(selInst.turn_count || 0)}</span>`);
          if (selInst.child_pid) {
            const aliveTag = selInst.child_alive === false ? "已退出" : "存活";
            chips.push(`<span class="obs-timing-chip ${selInst.child_alive === false ? "danger" : ""}">PID ${escapeHtml(String(selInst.child_pid))} (${aliveTag})</span>`);
          }
          timingEl.innerHTML = chips.join("");
        }
      }
      renderTopbar();
    }
  }

  function _isDupObserverEvent(ev) {
    if (ev && ev.id != null && Number(ev.id) > 0) {
      const targetId = Number(ev.id);
      return state.observerEvents.some((e) => Number(e.id) === targetId);
    }
    const sig = `${ev?.timestamp}|${ev?.kind}|${ev?.summary}`;
    return state.observerEvents.slice(-80).some((e) => `${e.timestamp}|${e.kind}|${e.summary}` === sig);
  }

  let observerFetchSeq = 0;
  async function loadObserverInstance(iid, { incremental = false } = {}) {
    if (!iid) return;
    const seq = ++observerFetchSeq;
    const since = incremental ? state.observerNextOffset : 0;
    try {
      const data = await api(`/api/instances/${encodeURIComponent(iid)}?since=${since}&include_stderr=1`);
      if (seq !== observerFetchSeq || state.observerSelectedId !== iid) return;
      const inst = data.instance || null;
      if (inst) {
        state.observerDetailInst = inst;
        const idx = state.instances.findIndex((x) => x.instance_id === inst.instance_id);
        if (idx >= 0) state.instances[idx] = inst;
        else state.instances.unshift(inst);
      }
      const incoming = Array.isArray(data.events) ? data.events : [];
      const added = [];
      if (!incremental) {
        state.observerEvents = incoming;
      } else if (incoming.length) {
        for (const ev of incoming) {
          if (!_isDupObserverEvent(ev)) {
            state.observerEvents.push(ev);
            added.push(ev);
          }
        }
        if (state.observerEvents.length > 500) state.observerEvents = state.observerEvents.slice(-500);
      }
      if (data.next_offset != null) {
        state.observerNextOffset = Math.max(incremental ? state.observerNextOffset : 0, Number(data.next_offset));
      }
      const prevStderr = state.observerStderr;
      const prevResult = state.observerResult;
      const prevError = state.observerError;
      state.observerStderr = String(data.stderr_tail || "");
      state.observerResult = String(data.last_result || "");
      state.observerError = String(data.last_error || "");
      renderObserverList();
      renderObserverDetail();
      if (!incremental) {
        renderObserverTimeline();
      } else {
        if (added.length) appendObserverEventsToDOM(added);
        if (state.observerStreamTab === "stderr" && state.observerStderr !== prevStderr) renderObserverTimeline();
        if (state.observerStreamTab === "result" && (state.observerResult !== prevResult || state.observerError !== prevError)) renderObserverTimeline();
      }
      renderSidebar();
      renderTopbar();
    } catch (err) {
      if ($("obs-guide-feedback")) {
        $("obs-guide-feedback").textContent = `⚠️ 加载实例失败：${err.message}`;
        $("obs-guide-feedback").className = "form-status err";
      }
    }
  }

  // ── First-Class Project Workspace (Orca-style) ───────────────────────────────
  function projectChatChannel(pid) {
    return `web:${state.activeSeatId}:project:${pid}`;
  }

  async function refreshProjects(inspectGit = true) {
    try {
      const data = await api(`/api/projects?inspect_git=${inspectGit ? "1" : "0"}`);
      state.projects = Array.isArray(data.projects) ? data.projects : [];
    } catch {
      state.projects = Array.isArray(state.fleet.projects) ? state.fleet.projects : [];
    }
    renderSidebarProjects();
    if (state.view === "project") renderProjectView();
  }

  function renderProjectChatLiveStatus() {
    const el = $("proj-chat-status");
    if (!el || state.projectSending || !state.activeProjectId) return;
    const pid = state.activeProjectId;
    const lk = `owner:project:${pid}`;
    const leaderRow = (state.leaders || []).find((l) => l.leader_key === lk);
    const leaderRunning = Boolean(leaderRow && (leaderRow.status === "running" || Number(leaderRow.active_turns || 0) > 0));
    const projWorkers = (state.instances || []).filter(
      (x) => !x.is_planner && ["starting", "running"].includes(x.status) && (x.project_id === pid || (x.linked_projects || []).includes(pid))
    );
    const parts = [];
    if (leaderRunning) {
      const step = state.projectLiveSteps[pid];
      parts.push(step ? `⏳ 项目助理处理中：${escapeHtml(String(step).slice(0, 72))}` : "⏳ 项目助理思考中…");
    }
    if (projWorkers.length) {
      const top = projWorkers[0];
      const vit = computeLiveVitals(top);
      parts.push(
        `<button type="button" class="link-btn" data-proj-jump-observer="${escapeHtml(top.instance_id)}">${vit.health_icon} ${projWorkers.length} 个项目 Worker 运行中（${escapeHtml(top.title || top.instance_id)}）→ 观测台</button>`
      );
    }
    if (!parts.length) {
      if (el.dataset.liveStatus === "1") {
        el.innerHTML = "";
        delete el.dataset.liveStatus;
      }
      return;
    }
    el.dataset.liveStatus = "1";
    el.innerHTML = parts.join(" · ");
    const jump = el.querySelector("[data-proj-jump-observer]");
    if (jump) {
      jump.onclick = () => openWorkerObserver(jump.dataset.projJumpObserver).catch(console.error);
    }
  }

  function renderProjectChatMessages() {
    const el = $("proj-chat-messages");
    if (!el || !state.activeProjectId) return;
    const ch = projectChatChannel(state.activeProjectId);
    const msgs = state.messagesBySeat[ch] || [];
    if (!msgs.length) {
      el.innerHTML = `<p class="chat-empty">在项目 <code>${escapeHtml(state.activeProjectId)}</code> 专属空间发消息，助理会自动聚焦该项目关联的所有目录与规范。</p>`;
      renderProjectChatLiveStatus();
      return;
    }
    const nearEnd = el.scrollHeight - el.scrollTop - el.clientHeight < 70;
    el.innerHTML = msgs.map((m) => {
      const decision = decisionForMessage(m);
      const reactions = Array.isArray(m.metadata?.reactions) ? m.metadata.reactions : [];
      const rxHtml = reactions.length
        ? `<div class="msg-reactions muted">${reactions.map((r) => `<span class="pill">${escapeHtml(String(r))}</span>`).join(" ")}</div>`
        : "";
      let decHtml = "";
      if (decision) {
        decHtml = decision.status === "pending"
          ? decisionActions(decision)
          : `<div class="muted">你的答复 · ${escapeHtml(decision.resolution)}</div>`;
      }
      return `<article class="msg ${m.direction === "in" ? "in" : "out"}" data-id="${escapeHtml(m.message_id)}"><div>${renderDecisionText(m.text, decision)}</div>${rxHtml}${decHtml}</article>`;
    }).join("");
    if (nearEnd) el.scrollTop = el.scrollHeight;
    renderProjectChatLiveStatus();
  }

  async function refreshProjectChat(pid) {
    if (!pid) return;
    const ch = projectChatChannel(pid);
    try {
      const data = await api(`/api/messages?seat_id=${encodeURIComponent(state.activeSeatId)}&channel_id=${encodeURIComponent(ch)}&source=web&limit=80`);
      state.messagesBySeat[ch] = data.messages || [];
      if (state.view === "project" && state.activeProjectId === pid) renderProjectChatMessages();
    } catch {}
  }

  function renderProjectView() {
    const pid = state.activeProjectId;
    const proj = (state.projects || []).find((p) => p.id === pid);
    if (!proj) {
      state.activeProjectId = "";
      if ($("proj-title")) $("proj-title").textContent = "项目不存在或已移除";
      if ($("proj-ws-strip")) $("proj-ws-strip").innerHTML = "";
      if (state.view === "project") selectView("chat").catch(console.error);
      return;
    }
    if ($("proj-title")) $("proj-title").textContent = proj.name || proj.id;
    if ($("proj-id-pill")) $("proj-id-pill").textContent = proj.id;
    if ($("proj-leader-pill")) $("proj-leader-pill").textContent = `owner:project:${proj.id}`;
    if ($("proj-desc")) $("proj-desc").textContent = proj.description || "未填写简介";

    const strip = $("proj-ws-strip");
    if (strip) {
      const wsList = proj.workspaces || [];
      strip.innerHTML = wsList.map((ws) => {
        const gitTag = ws.is_git ? `git:${ws.branch || "HEAD"}` : (ws.exists === false ? "⚠️ 路径不存在" : "dir");
        const accTag = ws.access === "read_only" ? "只读" : "读写";
        const canRm = wsList.length > 1;
        return `
          <span class="project-ws-chip ${ws.primary ? "is-primary" : ""}">
            <span>${ws.primary ? "★ " : ""}${escapeHtml(ws.display_label || ws.label || "")}</span>
            <code>${escapeHtml(ws.resolved_path || ws.path)}</code>
            <button type="button" class="pill ws-access-btn ${ws.access === "read_only" ? "mode-badge-read" : "mode-badge-write"}" data-proj-toggle-ws="${escapeHtml(ws.path)}" title="点击切换读写 / 只读">${escapeHtml(gitTag)} · ${accTag}</button>
            ${canRm ? `<button type="button" class="project-ws-rm" data-proj-rm-ws="${escapeHtml(ws.path)}" title="解绑该目录">×</button>` : ""}
          </span>`;
      }).join("");
    }
    const notesEl = $("proj-meta-notes");
    if (notesEl) {
      const bits = [];
      if (proj.default_agent) bits.push(`默认引擎：${proj.default_agent}`);
      if ((proj.domains || []).length) bits.push(`领域：${proj.domains.join(", ")}`);
      if ((proj.default_checks || []).length) bits.push(`默认验收：${proj.default_checks.join(" ; ")}`);
      if (proj.notes) bits.push(`备注：${proj.notes}`);
      notesEl.textContent = bits.join(" · ");
    }

    const tab = state.activeProjectTab || "chat";
    document.querySelectorAll("[data-proj-tab]").forEach((b) => b.classList.toggle("active", b.dataset.projTab === tab));
    if ($("proj-pane-chat")) $("proj-pane-chat").classList.toggle("hidden", tab !== "chat");
    if ($("proj-pane-workers")) $("proj-pane-workers").classList.toggle("hidden", tab !== "workers");
    if ($("proj-pane-dispatch")) $("proj-pane-dispatch").classList.toggle("hidden", tab !== "dispatch");

    // Project workers list
    const projWorkers = (state.instances || []).filter(
      (x) => !x.is_planner && (x.project_id === pid || (x.linked_projects || []).includes(pid))
    );
    const activeCount = projWorkers.filter((x) => ["starting", "running"].includes(x.status)).length;
    if ($("proj-workers-count")) $("proj-workers-count").textContent = activeCount ? `(${activeCount})` : "";
    const wListEl = $("proj-workers-list");
    if (wListEl) {
      if (!projWorkers.length) {
        wListEl.innerHTML = '<div class="card muted">该项目暂无 Worker 执行记录。可在「项目对话」或「向本项目派发」中启动任务。</div>';
      } else {
        wListEl.innerHTML = projWorkers.map((inst) => {
          const vit = computeLiveVitals(inst);
          const wtChips = (inst.worktrees || []).map((w) => {
            const repoLabel = w.repo_path ? String(w.repo_path).split("/").filter(Boolean).pop() : "";
            const txt = repoLabel && w.branch ? `${repoLabel}: ${w.branch}` : (w.branch || w.worktree_path || "");
            return `<span class="pill">🌿 ${escapeHtml(txt)}</span>`;
          }).join(" ");
          return `
            <article class="card ${vit.health_state === "suspected_stuck" ? "check-err" : "check-ok"}">
              <div class="card-title">
                <span><code>${escapeHtml(inst.instance_id)}</code> · <strong>${escapeHtml(inst.title || inst.seat_name)}</strong></span>
                <span class="obs-health-pill health-${escapeHtml(vit.health_state)}">${vit.health_icon} ${escapeHtml(vit.health_label)}</span>
              </div>
              <div class="muted" style="margin-bottom:6px;">agent=${escapeHtml(inst.agent_id || "?")} · ${escapeHtml(inst.worker_role || inst.exec_mode || "")} ${wtChips}</div>
              ${inst.last_step ? `<div class="goal-text">${escapeHtml(inst.last_step)}</div>` : ""}
              <div class="card-actions" style="margin-top:8px;">
                <button type="button" class="btn-sm btn-primary" data-proj-observe="${escapeHtml(inst.instance_id)}">👁️ 实时观测 &amp; 指导</button>
              </div>
            </article>`;
        }).join("");
      }
    }

    // Linked projects checkboxes in project dispatch tab (preserve checked selections across SSE refreshes)
    const linkedBox = $("pdisp-linked-boxes");
    if (linkedBox) {
      const prevChecked = new Set(
        linkedBox.dataset.forProject === pid
          ? [...linkedBox.querySelectorAll('input[name="pdisp-linked"]:checked')].map((el) => el.value)
          : []
      );
      linkedBox.dataset.forProject = pid;
      const others = (state.projects || []).filter((p) => p.id !== pid && p.enabled !== false);
      if (!others.length) {
        linkedBox.innerHTML = '<span class="muted">暂无其他可关联项目（可点击侧边栏「📁 项目 ＋」添加更多项目）</span>';
      } else {
        linkedBox.innerHTML = others.map((o) => `
          <label class="proj-linked-chip">
            <input type="checkbox" name="pdisp-linked" value="${escapeHtml(o.id)}" ${prevChecked.has(o.id) ? "checked" : ""} />
            <span>📁 ${escapeHtml(o.name || o.id)} <code>(${escapeHtml(o.id)})</code></span>
          </label>`).join("");
      }
    }

    renderProjectChatMessages();
    renderTopbar();
  }

  async function openProjectWorkspace(pid) {
    state.activeProjectId = pid;
    state.activeProjectTab = "chat";
    await selectView("project");
  }

  function openProjectEditor(existingProj) {
    const dlg = $("project-editor-dialog");
    if (!dlg || !existingProj) return;
    state.projectEditMode = existingProj.id;
    $("project-editor-title").textContent = `编辑项目 · ${existingProj.id}`;
    $("pe-id").value = existingProj.id;
    $("pe-name").value = existingProj.name || "";
    $("pe-agent").value = existingProj.default_agent || "";
    $("pe-domains").value = (existingProj.domains || []).join(", ");
    $("pe-desc").value = existingProj.description || "";
    $("pe-checks").value = (existingProj.default_checks || []).join("\n");
    $("pe-notes").value = existingProj.notes || "";
    $("pe-status").textContent = "";
    dlg.showModal();
  }

  let _fbCallback = null;
  let _fbCurPath = "";
  let _fbParentPath = "";

  async function _loadFolderBrowser(dirPath = "") {
    const st = $("fb-status");
    if (st) { st.textContent = ""; st.className = "form-status"; }
    const data = await api(`/api/fs/browse?path=${encodeURIComponent(dirPath || "")}`);
    _fbCurPath = data.path || "";
    _fbParentPath = data.parent || "";
    if ($("fb-path-input")) $("fb-path-input").value = _fbCurPath;
    if ($("btn-fb-up")) $("btn-fb-up").disabled = !_fbParentPath;
    if (st && data.notice) {
      st.textContent = `ℹ️ ${data.notice}`;
      st.className = "form-status";
    }
    const list = $("fb-list");
    if (list) {
      const dirs = data.dirs || [];
      if (!dirs.length) {
        list.innerHTML = '<div class="muted" style="padding:12px;">当前目录下没有子文件夹，可直接点击右下角「选择当前目录」。</div>';
      } else {
        list.innerHTML = dirs.map((d) => `
          <button type="button" class="fb-row" data-fb-dir="${escapeHtml(d.path)}">
            <span>📁 ${escapeHtml(d.name)}</span>
            ${d.is_git ? '<span class="pill mode-badge-read">git</span>' : ""}
          </button>`).join("");
      }
    }
  }

  function openFolderBrowser(title, onChosen, initialDir = "") {
    _fbCallback = onChosen;
    if ($("folder-browser-title")) $("folder-browser-title").textContent = title;
    _loadFolderBrowser(initialDir).catch((err) => {
      if ($("fb-status")) { $("fb-status").textContent = `❌ ${err.message}`; $("fb-status").className = "form-status err"; }
    });
    $("folder-browser-dialog").showModal();
  }

  async function pickDirectoryAndRun(promptTitle, onChosen, initialDir = "") {
    let picked = null;
    try {
      const res = await api("/api/fs/pick-directory", {
        method: "POST",
        body: JSON.stringify({ prompt: promptTitle, initial_dir: initialDir }),
      });
      if (res.ok && res.path) {
        picked = res.path;
      } else if (res.cancelled) {
        return;
      }
    } catch {
      // Fall back to lightweight folder browser when OS picker unavailable (e.g. headless SSH)
    }
    if (picked) {
      await onChosen(picked);
      return;
    }
    openFolderBrowser(promptTitle, onChosen, initialDir);
  }

  async function pickAndAddProject() {
    await pickDirectoryAndRun("选择项目目录", async (chosenPath) => {
      const res = await api("/api/projects", {
        method: "POST",
        body: JSON.stringify({ path: chosenPath }),
      });
      await refreshProjects(true);
      if (res.project?.id) await openProjectWorkspace(res.project.id);
    });
  }

  async function pickAndAddWorkspace(pid) {
    if (!pid) return;
    await pickDirectoryAndRun("选择要添加到项目的目录", async (chosenPath) => {
      await api(`/api/projects/${encodeURIComponent(pid)}/workspaces`, {
        method: "POST",
        body: JSON.stringify({ path: chosenPath, access: "read_write" }),
      });
      await refreshProjects(true);
    });
  }

  async function openWorkerObserver(iid) {
    if (iid) {
      state.observerSelectedId = iid;
      state.observerEvents = [];
      state.observerNextOffset = 0;
      state.observerAutoScroll = true;
      if ($("obs-autoscroll")) $("obs-autoscroll").checked = true;
    }
    await selectView("observer");
  }

  async function submitObserverGuidance(mode) {
    const iid = state.observerSelectedId;
    const input = $("obs-guide-input");
    const fb = $("obs-guide-feedback");
    if (!iid || !input || state.observerSending) return;
    const text = input.value.trim();
    if (!text) return;

    state.observerSending = true;
    renderObserverDetail();
    if (fb) {
      fb.textContent = mode === "interrupt_resume" ? "正在打断当前轮次并带着你的指导续跑…" : "正在发送现场指导…";
      fb.className = "form-status";
    }
    try {
      const res = await api(`/api/instances/${encodeURIComponent(iid)}/guide`, {
        method: "POST",
        body: JSON.stringify({ instruction: text, mode, sender: "web" }),
      });
      input.value = "";
      if (fb) {
        const modeLabel = res.mode === "live_inject"
          ? "⚡ 已 0-Token 实时热注入"
          : (res.mode === "interrupt_resume" ? "🔄 已打断并带指导续跑" : "▶️ 已沿用原会话续跑");
        fb.textContent = `${modeLabel}（${res.method || res.mode}）`;
        fb.className = "form-status ok";
      }
      await refreshInstances();
      await loadObserverInstance(iid, { incremental: true });
    } catch (err) {
      if (fb) {
        fb.textContent = `❌ ${err.message}`;
        fb.className = "form-status err";
      }
    } finally {
      state.observerSending = false;
      renderObserverDetail();
    }
  }

  async function refreshAgents(probe = false) {
    const data = await api(`/api/agents?probe=${probe ? "1" : "0"}`);
    state.agents = data.agents || [];
    state.fleet.agents = state.agents;
    renderAgents();
  }

  async function refreshWorkbench() {
    try {
      const [leadersRes, teamRes] = await Promise.all([
        api("/api/leaders"),
        api("/api/workbench/team"),
      ]);
      state.leaders = leadersRes.leaders || [];
      state.maxActiveLeaders = Number(leadersRes.max_active_leaders || state.fleet.max_active_leaders || 6);
      state.activeLeadersCount = Number(leadersRes.active_count || 0);
      state.fleet.leaders = state.leaders;
      state.fleet.max_active_leaders = state.maxActiveLeaders;
      state.teamTree = Array.isArray(teamRes.tree) ? teamRes.tree : [];
    } catch {
      state.teamTree = [];
    }
    renderWorkbenchOverview();
    renderLeaderTree();
    renderTopbar();
  }

  async function refreshInstances() {
    const data = await api("/api/instances?include_released=1&limit=80");
    state.instances = data.instances || [];
    state.fleet.instances = state.instances;
    state.fleet.active_worker_count = data.active_worker_count;
    state.fleet.max_concurrent_workers = data.max_concurrent_workers;
    if (data.active_write_worker_count != null) state.fleet.active_write_worker_count = data.active_write_worker_count;
    if (data.max_write_workers != null) state.fleet.max_write_workers = data.max_write_workers;
    if (data.active_read_worker_count != null) state.fleet.active_read_worker_count = data.active_read_worker_count;
    state.fleet.queued_dispatches_count = data.queued_dispatches_count;
    renderSidebar();
    renderTopbar();
    renderInstances();
    if (state.view === "observer") {
      renderObserverList();
      renderObserverDetail();
    }
  }

  function renderAgentsConfigEditor(agentsMap) {
    const box = $("agents-config-box");
    if (!box) return;
    const entries = Object.entries(agentsMap || {});
    if (!entries.length) {
      box.innerHTML = '<div class="muted">暂无 Agent 配置</div>';
      return;
    }
    box.innerHTML = entries.map(([aid, ac]) => `
      <div class="agent-cfg-row" data-aid="${escapeHtml(aid)}">
        <span class="pill" style="text-align:center;">${escapeHtml(aid)}</span>
        <label class="checkbox-row"><input type="checkbox" class="ag-enabled" ${ac.enabled !== false ? "checked" : ""} /><span>启用</span></label>
        <input type="text" class="ag-bin" value="${escapeHtml(ac.bin || aid)}" placeholder="CLI 路径" />
        <input type="text" class="ag-model" value="${escapeHtml(ac.default_model || "")}" placeholder="默认模型" />
        <input type="text" class="ag-protos" value="${escapeHtml((ac.gateway_protocols || []).join(","))}" placeholder="协议 (如 messages)" />
      </div>`).join("");
  }

  function collectAgentsConfig() {
    const box = $("agents-config-box");
    if (!box) return {};
    const out = {};
    box.querySelectorAll(".agent-cfg-row").forEach((row) => {
      const aid = row.dataset.aid;
      const protos = row.querySelector(".ag-protos").value.split(",").map((s) => s.trim().toLowerCase()).filter(Boolean);
      out[aid] = {
        enabled: row.querySelector(".ag-enabled").checked,
        bin: row.querySelector(".ag-bin").value.trim() || aid,
        default_model: row.querySelector(".ag-model").value.trim(),
        gateway_protocols: protos,
      };
    });
    return out;
  }

  function renderProfilesEditor(profilesMap, agentsMap) {
    const box = $("profiles-config-box");
    if (!box) return;
    const agentIds = Object.keys(agentsMap || state.preflight?.settings?.agents || { claude: {}, codex: {}, gemini: {} });
    const entries = Object.entries(profilesMap || {});
    if (!entries.length) {
      box.innerHTML = '<div class="muted">尚未定义角色预设（可直接按 Agent 动态派发，或点击「新增角色预设」添加复用模板）。</div>';
      return;
    }
    const agentOpts = (sel) =>
      '<option value="">继承默认 Agent</option>' +
      agentIds.map((id) => `<option value="${escapeHtml(id)}" ${sel === id ? "selected" : ""}>${escapeHtml(id)}</option>`).join("");
    box.innerHTML = entries.map(([pid, pc]) => `
      <div class="profile-row" data-pid="${escapeHtml(pid)}" data-name="${escapeHtml(pc.name || "")}" data-prompt-file="${escapeHtml(pc.system_prompt_file || "")}" data-gateway-id="${escapeHtml(pc.gateway_id || "")}">
        <input type="text" class="p-id" value="${escapeHtml(pid)}" placeholder="预设 ID" />
        <select class="p-agent">${agentOpts(pc.agent || "")}</select>
        <input type="text" class="p-model" value="${escapeHtml(pc.model || "")}" placeholder="模型覆盖" />
        <select class="p-effort">
          <option value="" ${!pc.effort ? "selected" : ""}>Effort: 默认</option>
          <option value="low" ${pc.effort === "low" ? "selected" : ""}>low</option>
          <option value="medium" ${pc.effort === "medium" ? "selected" : ""}>medium</option>
          <option value="high" ${pc.effort === "high" ? "selected" : ""}>high</option>
          <option value="max" ${pc.effort === "max" ? "selected" : ""}>max</option>
        </select>
        <select class="p-perm">
          <option value="" ${!pc.permission_mode ? "selected" : ""}>权限: 默认</option>
          <option value="managed" ${pc.permission_mode === "managed" ? "selected" : ""}>managed</option>
          <option value="safe" ${pc.permission_mode === "safe" ? "selected" : ""}>safe</option>
          <option value="read_only" ${pc.permission_mode === "read_only" ? "selected" : ""}>read_only</option>
          <option value="full_auto" ${pc.permission_mode === "full_auto" ? "selected" : ""}>full_auto</option>
        </select>
        <button type="button" class="btn-sm btn-danger p-remove">删除</button>
        <input type="text" class="p-role worker-field" value="${escapeHtml(pc.role || "")}" placeholder="角色定位说明" />
        <input type="text" class="p-workspace worker-field" value="${escapeHtml(pc.workspace || "")}" placeholder="工作目录（留空继承全局）" />
        <textarea class="p-prompt worker-prompt" rows="2" placeholder="预设补充提示词…">${escapeHtml(pc.system_prompt || "")}</textarea>
      </div>`).join("");
    box.querySelectorAll(".p-remove").forEach((btn) => {
      btn.onclick = () => {
        state.settingsDirty = true;
        btn.closest(".profile-row").remove();
      };
    });
  }

  function collectProfilesConfig() {
    const box = $("profiles-config-box");
    if (!box) return {};
    const out = {};
    box.querySelectorAll(".profile-row").forEach((row) => {
      const pid = row.querySelector(".p-id").value.trim();
      if (!pid) return;
      const item = {
        agent: row.querySelector(".p-agent").value,
        model: row.querySelector(".p-model").value.trim(),
        effort: row.querySelector(".p-effort").value,
        permission_mode: row.querySelector(".p-perm").value,
        role: row.querySelector(".p-role").value.trim(),
        workspace: row.querySelector(".p-workspace").value.trim(),
        system_prompt: row.querySelector(".p-prompt").value.trim(),
      };
      if (row.dataset.name) item.name = row.dataset.name;
      if (row.dataset.promptFile) item.system_prompt_file = row.dataset.promptFile;
      if (row.dataset.gatewayId) item.gateway_id = row.dataset.gatewayId;
      out[pid] = item;
    });
    return out;
  }

  let worktreeRequest = 0;
  let worktreeRefresh;
  function scheduleWorktreeRefresh() {
    if (state.view !== "setup" || worktreeRefresh) return;
    worktreeRefresh = setTimeout(() => {
      worktreeRefresh = null;
      if (state.view === "setup") renderWorktrees();
    }, 100);
  }

  async function renderWorktrees() {
    const request = ++worktreeRequest;
    const el = $("worktrees-list");
    if (!el) return;
    try {
      const data = await api("/api/worktrees");
      if (request !== worktreeRequest) return;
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
            <span class="pill">${escapeHtml(w.active_task_id || w.task_id)} · ${escapeHtml(w.seat_name || w.seat_id)} · ${escapeHtml(w.status)}</span>
          </div>
          <div class="muted" style="margin-bottom:8px;">${escapeHtml(w.worktree_path)}</div>
          <div class="card-actions">
            <button type="button" class="btn-sm btn-danger" data-clean-wt="${escapeHtml(w.task_id)}" ${w.active_task_id ? "disabled" : ""}>清理此任务的工作树</button>
          </div>
        </div>`
        )
        .join("");
      el.querySelectorAll("[data-clean-wt]").forEach((btn) => {
        btn.onclick = async () => {
          const tid = btn.dataset.cleanWt;
          if (!confirm(`清理任务 ${tid} 的工作树？Git 会保留有未提交改动的工作树。`)) return;
          try {
            await api(`/api/worktrees/${encodeURIComponent(tid)}`, { method: "DELETE" });
          } catch (err) {
            alert(err.message);
          }
          await renderWorktrees();
        };
      });
    } catch {
      if (request !== worktreeRequest) return;
      el.innerHTML = `<div class="muted">Unable to load worktrees.</div>`;
    }
  }

  function renderSettingsFields(s) {
    $("set-node-name").value = s.node_name || "";
    const exec = s.execution || {};
    const agentsMap = s.agents || {};
    const defAgentEl = $("set-default-agent");
    if (defAgentEl) {
      defAgentEl.replaceChildren(
        ...Object.keys(agentsMap).map((aid) => new Option(aid, aid))
      );
      defAgentEl.value = exec.default_agent || "claude";
    }
    $("set-max-concurrent").value = String(exec.max_concurrent_workers ?? 3);
    if ($("set-max-write")) $("set-max-write").value = String(exec.max_write_workers ?? exec.max_concurrent_workers ?? 3);
    if ($("set-max-leaders")) $("set-max-leaders").value = String(exec.max_active_leaders ?? 6);
    $("set-warm-sec").value = String(exec.idle_warm_sec ?? s.idle_warm_sec ?? 300);
    $("set-auto-release").checked = exec.auto_release !== false;
    if ($("set-detached-workers")) $("set-detached-workers").checked = exec.detached_workers !== false;
    if ($("set-multi-identity")) $("set-multi-identity").checked = Boolean(exec.multi_identity_enabled);
    const fsCfg = s.feishu || {};
    if ($("set-feishu-team-mode")) $("set-feishu-team-mode").value = fsCfg.team_mode || "owner_only";
    if ($("set-feishu-group-mention")) $("set-feishu-group-mention").checked = Boolean(fsCfg.allow_group_mention);
    if ($("set-feishu-owners")) $("set-feishu-owners").value = (fsCfg.owner_open_ids || []).join(", ");
    if ($("set-feishu-readonly")) $("set-feishu-readonly").value = (fsCfg.readonly_open_ids || []).join(", ");
    $("set-permission-mode").value = s.permission_mode || "full_auto";
    $("set-l3-guardrails").checked = s.l3_guardrails !== false;
    const chief = s.chief || {};
    $("set-chief-name").value = chief.name || "Personal Assistant";
    $("set-chief-role").value = chief.role || "";
    $("set-chief-engine").value = chief.runtime_provider || "";
    $("set-chief-permission").value = chief.permission_mode || "";
    $("set-chief-gateway").replaceChildren(new Option("自动选择", ""),
      ...(state.fleet.gateway.pool || []).map((g) => new Option(g.label || g.id, g.id)));
    $("set-chief-gateway").value = chief.gateway_id || "";
    $("set-chief-workspace").value = chief.workspace || "";
    $("set-chief-prompt").value = chief.system_prompt || "";
    $("set-chief-file").value = chief.system_prompt_file || "";
    $("set-workspace").value = s.workspace_root || "";
    renderAgentsConfigEditor(agentsMap);
    renderProfilesEditor(s.profiles || {}, agentsMap);
  }

  function renderSetup() {
    const pf = state.preflight || { ready: false, checks: [], settings: {} };
    $("btn-enter-cockpit").classList.toggle("hidden", !pf.ready);

    const s = pf.settings || {};
    const exec = s.execution || {};
    const enabledAgents = Object.entries(s.agents || {}).filter(([, a]) => a.enabled !== false).map(([id]) => id);
    $("quick-fleet").textContent =
      `1 名助理 · 并发上限 ${exec.max_concurrent_workers ?? 3} · 默认 Agent ${exec.default_agent || "claude"} · ` +
      `已启用 CLI [${enabledAgents.join(", ") || "claude"}] · ${s.permission_mode || "full_auto"} 权限`;
    $("detect-native").classList.toggle("hidden", !s.can_detect_native);
    if (s.native_cli?.length) $("quick-fleet").textContent += " · 正在使用本机 CLI 的登录和默认模型";
    $("settings-chat-hint").classList.toggle("hidden", !pf.ready);
    const gateway = s.quick_gateway || {};
    if (!$("quick-protocols").dataset.edited) setProtocols("quick-protocols", gateway.protocols?.length ? gateway.protocols : ["messages"]);
    if (!$("quick-url").matches(":focus") && !$("quick-url").dataset.edited) $("quick-url").value = gateway.base_url || "";
    if (!$("quick-model").matches(":focus") && !$("quick-model").dataset.edited) $("quick-model").value = gateway.configured ? gateway.model : "";
    updateQuickKey();
    const agentsInv = (state.fleet.agents || []).map((ag) => `
      <div><strong>Agent ${escapeHtml(ag.display_name || ag.id)}</strong> (<code>${escapeHtml(ag.id)}</code>) · ${ag.enabled ? "启用" : "禁用"} · ${ag.installed ? "已安装" : "未检测到"}
      <br>路径 <code>${escapeHtml(ag.resolved_bin || ag.configured_bin)}</code> · 默认模型 <code>${escapeHtml(ag.default_model || "(CLI 默认)")}</code> · 协议 <code>${escapeHtml((ag.gateway_protocols || []).join(", ") || "native")}</code></div>`).join("");
    const profInv = Object.entries(s.profiles || {}).map(([pid, pc]) => `
      <div><strong>预设 ${escapeHtml(pid)}</strong> · Agent <code>${escapeHtml(pc.agent || "默认")}</code> · 模型 <code>${escapeHtml(pc.model || "默认")}</code> · 权限 <code>${escapeHtml(pc.permission_mode || "默认")}</code>
      ${pc.role ? `<br>${escapeHtml(pc.role)}` : ""}</div>`).join("");
    $("seat-inventory").innerHTML = agentsInv + profInv;
    $("setup-config-path").textContent = s.config_path || "~/.fulcrum/config.json";
    if (!state.settingsDirty) renderSettingsFields(s);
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

  let chatRequest = 0;
  async function refreshChat(before = "") {
    const request = ++chatRequest;
    const seat = state.activeSeatId;
    const ch = activeChatChannel();
    const qs = new URLSearchParams({seat_id: seat, source: "web", channel_id: ch, limit: 100});
    if (before) qs.set("before", before);
    const res = await api("/api/messages?" + qs);
    if (request !== chatRequest || ch !== activeChatChannel()) return;
    const cached = before || state.olderPage ? [] : state.messagesBySeat[ch] || [];
    const merged = new Map(cached.map(m => [m.message_id, m]));
    for (const m of res.messages) merged.set(m.message_id, m);
    state.messagesBySeat[ch] = [...merged.values()].sort((a,b) => a.created_at - b.created_at).slice(-100);
    state.olderPage = Boolean(before);
    $("chat-pages").classList.toggle("hidden", !res.has_more && !before);
    $("chat-older").classList.toggle("hidden", !res.has_more);
    $("chat-latest").classList.toggle("hidden", !before);
    if (state.view === "chat") renderMessages();
  }
  $("chat-older").onclick = () => {
    const list = state.messagesBySeat[activeChatChannel()] || [];
    if (list.length) refreshChat(list[0].message_id).catch(showChatError);
  };
  $("chat-latest").onclick = () => refreshChat().catch(showChatError);
  function showChatError(err) { $("chat-status").textContent = err.message; }

  const itemStatusLabels = {
    in_progress: "进行中 (in_progress)",
    waiting: "等待外部 (waiting)",
    needs_you: "待你处理 (needs_you)",
    done: "已完成 (done)",
  };

  function renderOps() {
    const autoList = $("ops-automations-list");
    const autoCount = $("ops-auto-count");
    if (autoCount) autoCount.textContent = String(state.automations.length);
    if (autoList) {
      if (!state.automations.length) {
        autoList.innerHTML = '<div class="muted">暂无自动化规则。可点击上方「新建自动化规则」或用 `fulcrum automation add` 创建。</div>';
      } else {
        autoList.innerHTML = state.automations.map((a) => `
          <article class="card" data-auto-id="${escapeHtml(a.automation_id)}">
            <div class="card-title">
              <span><strong>${escapeHtml(a.name || a.automation_id)}</strong> · <code>${escapeHtml(a.trigger_type)}</code>${a.schedule_expr ? ` (<code>${escapeHtml(a.schedule_expr)}</code>)` : ""}</span>
              <span class="pill">${a.enabled ? "已启用" : "已禁用"}</span>
            </div>
            ${a.precheck_cmd ? `<div class="muted" style="font-size:12px;">0-Token precheck: <code>${escapeHtml(a.precheck_cmd)}</code></div>` : ""}
            <div class="goal-text" style="margin-block:4px;">${escapeHtml(String(a.prompt || "").slice(0, 220))}</div>
            <div class="card-actions" style="margin-top:6px;">
              <button type="button" class="btn-sm" data-auto-action="run">▶ 立即运行</button>
              <button type="button" class="btn-sm btn-danger" data-auto-action="delete">🗑️ 删除</button>
            </div>
          </article>`).join("");
      }
    }

    const itemsList = $("ops-items-list");
    const itemsCount = $("ops-items-count");
    if (itemsCount) itemsCount.textContent = String(state.opsItems.length);
    if (itemsList) {
      if (!state.opsItems.length) {
        itemsList.innerHTML = '<div class="muted">暂无跟踪事项。</div>';
      } else {
        itemsList.innerHTML = state.opsItems.map((it) => {
          const stOpts = ["in_progress", "waiting", "needs_you", "done"]
            .map((k) => `<option value="${k}" ${it.status === k ? "selected" : ""}>${escapeHtml(itemStatusLabels[k])}</option>`)
            .join("");
          return `
            <article class="card" data-item-id="${escapeHtml(it.item_id)}" data-item-ver="${Number(it.version || 1)}">
              <div class="card-title">
                <span><strong>${escapeHtml(it.title)}</strong> <code class="muted">${escapeHtml(it.item_id)}</code></span>
                <select class="btn-sm" data-item-status="${escapeHtml(it.item_id)}">${stOpts}</select>
              </div>
              ${it.done_means ? `<div class="muted" style="font-size:12.5px;">验收标准：${escapeHtml(it.done_means)}</div>` : ""}
            </article>`;
        }).join("");
      }
    }

    const topicsList = $("ops-topics-list");
    const topicsCount = $("ops-topics-count");
    const bbEl = $("ops-blackboard-text");
    if (topicsCount) topicsCount.textContent = String(state.opsTopics.length);
    if (bbEl) bbEl.textContent = state.opsBlackboard || "（公共黑板暂无近期完成摘要）";
    if (topicsList) {
      if (!state.opsTopics.length) {
        topicsList.innerHTML = '<div class="muted">当前无活跃 Topic 锁或订阅。</div>';
      } else {
        topicsList.innerHTML = state.opsTopics.map((t) => `
          <div class="card" style="padding:10px 12px;">
            <div class="card-title" style="margin-bottom:4px;">
              <span><code>${escapeHtml(t.topic_key)}</code></span>
              <span class="pill">${escapeHtml(t.mode || "idle")}</span>
            </div>
            <div class="muted" style="font-size:12px;">
              holder=${escapeHtml(t.holder_instance_id || "-")} · repo=${escapeHtml(t.repo || "-")} · branch=${escapeHtml(t.branch || "-")}
            </div>
          </div>`).join("");
      }
    }
  }

  async function refreshOps() {
    const [aRes, iRes, tRes] = await Promise.all([
      api("/api/automations").catch(() => ({ automations: [] })),
      api("/api/items?limit=100").catch(() => ({ items: [] })),
      api("/api/topics?limit=50").catch(() => ({ topics: [], blackboard: "" })),
    ]);
    state.automations = aRes.automations || [];
    state.opsItems = iRes.items || [];
    state.opsTopics = tRes.topics || [];
    state.opsBlackboard = tRes.blackboard || "";
    renderOps();
  }

  async function selectView(viewName) {
    setMobileMenu(false);
    if (viewName === "chat" && !state.preflight.ready) viewName = "setup";
    state.view = viewName;
    renderSidebar();
    renderTopbar();
    if (viewName === "chat") await refreshChat();
    if (viewName === "goals") await refreshGoals();
    if (viewName === "instances") {
      await Promise.all([refreshAgents(false), refreshInstances(), refreshWorkbench()]);
    }
    if (viewName === "observer") {
      await refreshInstances();
      const ordered = _sortedObserverInstances().filter((x) => x.status !== "released");
      if (!state.observerSelectedId || !state.instances.some((x) => x.instance_id === state.observerSelectedId)) {
        state.observerSelectedId = ordered.length ? ordered[0].instance_id : "";
      }
      renderObserverList();
      if (state.observerSelectedId) {
        await loadObserverInstance(state.observerSelectedId, { incremental: false });
      } else {
        renderObserverDetail();
      }
    }
    if (viewName === "project") {
      await Promise.all([refreshProjects(true), refreshInstances()]);
      if (!state.activeProjectId && state.projects.length) state.activeProjectId = state.projects[0].id;
      if (state.activeProjectId) await refreshProjectChat(state.activeProjectId);
      renderProjectView();
    }
    if (viewName === "decisions") renderDecisions();
    if (viewName === "ops") await refreshOps();
    if (viewName === "audits") renderAudits();
    if (viewName === "gateway") renderGateway(await api("/api/gateway?probe=0"));
    if (viewName === "setup") {
      renderSetup();
      if ($("mobile-channels").open) refreshChannels();
      state.preflight = await api("/api/preflight");
      if (state.view !== "setup") return;
      renderSetup();
      renderSetupBanner();
    }
  }

  let overviewRequest = 0;
  let goalRevision = 0;
  async function loadOverview() {
    const request = ++overviewRequest;
    const revision = goalRevision;
    const page = goalsFetch;
    const data = await api("/api/overview");
    if (request !== overviewRequest) return;
    state.preflight = data.preflight || state.preflight;
    state.fleet = data.fleet;
    if (Array.isArray(data.fleet?.agents)) state.agents = data.fleet.agents;
    if (Array.isArray(data.fleet?.projects)) {
      const prevById = new Map((state.projects || []).map((p) => [p.id, p]));
      state.projects = data.fleet.projects.map((p) => {
        const prev = prevById.get(p.id);
        if (!prev || !Array.isArray(prev.workspaces) || !Array.isArray(p.workspaces)) return p;
        const prevWs = new Map(prev.workspaces.map((w) => [w.resolved_path || w.path, w]));
        return Object.assign({}, p, {
          workspaces: p.workspaces.map((w) => {
            if (w.is_git !== undefined) return w;
            const oldW = prevWs.get(w.resolved_path || w.path);
            return oldW
              ? Object.assign({ is_git: oldW.is_git, branch: oldW.branch, exists: oldW.exists }, w)
              : w;
          }),
        });
      });
    }
    if (Array.isArray(data.fleet?.instances)) state.instances = data.fleet.instances;
    if (Array.isArray(data.fleet?.leaders)) {
      state.leaders = data.fleet.leaders;
      state.activeLeadersCount = state.leaders.filter((l) => Number(l.active_turns || 0) > 0 || l.status === "running").length;
    }
    if (data.fleet?.max_active_leaders != null) state.maxActiveLeaders = Number(data.fleet.max_active_leaders);
    state.activeSeatId = state.preflight.settings.chief.id;
    $("chat-input").disabled = !state.preflight.ready;
    $("chat-send").disabled = !state.preflight.ready || sending;
    if ($("proj-chat-input")) $("proj-chat-input").disabled = !state.preflight.ready;
    if ($("proj-chat-send")) $("proj-chat-send").disabled = !state.preflight.ready || state.projectSending;
    if (revision === goalRevision) state.activeGoals = data.fleet.active_goals_count + data.fleet.waiting_goals_count;
    state.decisions = data.decisions || [];
    if (!state.goalsOffset && page === goalsFetch && revision === goalRevision) {
      state.goals = data.goals || [];
      state.moreGoals = data.has_more;
    }
    if (state.view === "goals") renderGoals();
    if (state.view === "instances") { renderAgents(); renderInstances(); }
    if (state.view === "observer") { renderObserverList(); renderObserverDetail(); }
    state.audits = data.audits || [];
    state.stream = data.stream || [];
    renderSidebar();
    renderTopbar();
    renderTelemetry();
    if (state.view === "chat") renderMessages();
    if (state.view === "decisions") renderDecisions();
    if (state.view === "audits") renderAudits();
    if (state.view === "gateway") renderGateway(state.fleet.gateway);
    if (state.view === "setup" && !state.settingsDirty) renderSetup();
  }

  function batchRefresh(refresh) {
    let scheduled = false;
    return () => {
      if (scheduled) return;
      scheduled = true;
      setTimeout(() => {
        scheduled = false;
        refresh().catch(console.error);
      }, 100);
    };
  }
  const scheduleGoalRefresh = batchRefresh(async () => {
    if (state.view === "goals") await refreshGoals();
  });
  const scheduleInstancesRefresh = batchRefresh(async () => {
    if (state.view === "instances") await Promise.all([refreshInstances(), refreshWorkbench()]);
  });
  const scheduleOverview = batchRefresh(loadOverview);

  function connectSSE() {
    if (state.sse) state.sse.close();
    const url = state.token ? `/api/events?token=${encodeURIComponent(state.token)}` : "/api/events";
    const es = new EventSource(url);
    state.sse = es;
    es.onopen = async () => {
      $("sse-dot").className = "conn-dot ok";
      try {
        await loadOverview();
        if (state.view === "chat" && !state.olderPage) await refreshChat();
        if (state.view === "project" && state.activeProjectId) {
          await Promise.all([refreshProjects(true), refreshProjectChat(state.activeProjectId)]);
        }
        if (state.view === "observer" && state.observerSelectedId) {
          await loadObserverInstance(state.observerSelectedId, { incremental: true });
        }
      } catch (err) { $("chat-status").textContent = err.message; }
    };
    es.onerror = () => { $("sse-dot").className = "conn-dot err"; };
    es.onmessage = (evt) => {
      let msg;
      try { msg = JSON.parse(evt.data); } catch { return; }
      const { topic, data } = msg;
      if (topic === "seat.updated" || topic === "goal.updated") scheduleWorktreeRefresh();
      if (topic === "goal.updated") {
        goalRevision++;
        state.activeGoals = data.active;
        renderSidebar();
        if (state.view === "goals") scheduleGoalRefresh();
      } else if (topic === "stream.event" && data) {
        state.stream.push(data);
        if (state.stream.length > 200) state.stream.shift();
        renderTelemetry();
        if (data.seat_id === state.activeSeatId && !data.task_id?.startsWith("assistant-goal-")) {
          if (data.kind === "done" || data.kind === "error") {
            state.chiefLiveStep = "";
            if (state.activeProjectId) delete state.projectLiveSteps[state.activeProjectId];
          } else if (data.summary) {
            state.chiefLiveStep = String(data.summary);
            if (state.activeProjectId && state.view === "project") {
              state.projectLiveSteps[state.activeProjectId] = String(data.summary);
            }
          }
          renderChatLiveStatus();
          if (state.view === "project") renderProjectChatLiveStatus();
        }
        const evIid = String(data.instance_id || "");
        const evTid = String(data.task_id || "");
        const matchInst = state.instances.find((x) => (evIid && x.instance_id === evIid) || (evTid && x.task_id === evTid));
        if (matchInst) {
          const ts = Number(data.timestamp || (Date.now() / 1000));
          matchInst.last_output_at = Math.max(Number(matchInst.last_output_at || 0), ts);
          matchInst.updated_at = Math.max(Number(matchInst.updated_at || 0), ts);
          if (data.summary) matchInst.last_step = String(data.summary).slice(0, 120);
          if (data.kind === "tool_use") {
            matchInst.current_tool = String(data.summary || "").slice(0, 160);
            matchInst.tool_calls_count = Number(matchInst.tool_calls_count || 0) + 1;
          } else if (data.kind === "tool_result" || data.kind === "done") {
            matchInst.current_tool = "";
          }
          if (state.view === "instances") renderInstances();
          if (state.view === "observer") {
            renderObserverList();
            const isSel = matchInst.instance_id === state.observerSelectedId;
            if (isSel) {
              if (!_isDupObserverEvent(data)) {
                state.observerEvents.push(data);
                if (state.observerEvents.length > 500) state.observerEvents.shift();
                if (data.id != null && Number(data.id) > 0) {
                  state.observerNextOffset = Math.max(state.observerNextOffset, Number(data.id));
                }
                appendObserverEventsToDOM([data]);
              }
              renderObserverDetail();
            }
          }
        } else if (state.view === "observer" && state.observerSelectedId && (evIid === state.observerSelectedId || evTid === state.observerSelectedId)) {
          if (!_isDupObserverEvent(data)) {
            state.observerEvents.push(data);
            if (state.observerEvents.length > 500) state.observerEvents.shift();
            if (data.id != null && Number(data.id) > 0) {
              state.observerNextOffset = Math.max(state.observerNextOffset, Number(data.id));
            }
            appendObserverEventsToDOM([data]);
          }
        }
      } else if (topic === "message.inbound" || topic === "message.outbound") {
        const sid = data.seat_id;
        const ch = activeChatChannel();
        const projCh = state.activeProjectId ? projectChatChannel(state.activeProjectId) : "";
        const targetCh = data.channel_id;
        if (sid !== state.activeSeatId || (data.target_adapter || data.source) !== "web") return;
        if (targetCh !== ch && targetCh !== projCh) return;
        if (targetCh === ch && state.olderPage) return;
        if (!state.messagesBySeat[targetCh]) state.messagesBySeat[targetCh] = [];
        const normalized = Object.assign({ direction: topic === "message.inbound" ? "in" : "out" }, data);
        if (!state.messagesBySeat[targetCh].some((m) => m.message_id === normalized.message_id)) {
          state.messagesBySeat[targetCh].push(normalized);
          if (state.messagesBySeat[targetCh].length > 100) {
            state.messagesBySeat[targetCh].shift();
            if (targetCh === ch) {
              $("chat-pages").classList.remove("hidden");
              $("chat-older").classList.remove("hidden");
            }
          }
        }
        if (state.view === "chat" && targetCh === ch && state.activeSeatId === sid) renderMessages();
        if (state.view === "project" && targetCh === projCh) renderProjectChatMessages();
      } else if (topic === "message.updated" && data && data.message_id) {
        let hit = false;
        Object.keys(state.messagesBySeat).forEach((sid) => {
          const list = state.messagesBySeat[sid] || [];
          const found = list.find((m) => m.message_id === data.message_id);
          if (found) {
            found.text = data.text;
            found._rev = (found._rev || 0) + 1;
            hit = true;
          }
        });
        if (hit && state.view === "chat") renderMessages();
        if (hit && state.view === "project") renderProjectChatMessages();
      } else if (topic === "message.reaction" && data && data.message_id && data.emoji) {
        let hit = false;
        Object.keys(state.messagesBySeat).forEach((sid) => {
          const list = state.messagesBySeat[sid] || [];
          const found = list.find((m) => m.message_id === data.message_id);
          if (found) {
            if (!found.metadata) found.metadata = {};
            const listR = Array.isArray(found.metadata.reactions) ? found.metadata.reactions : [];
            if (!listR.includes(data.emoji)) listR.push(data.emoji);
            found.metadata.reactions = listR;
            found._rev = (found._rev || 0) + 1;
            hit = true;
          }
        });
        if (hit && state.view === "chat") renderMessages();
        if (hit && state.view === "project") renderProjectChatMessages();
      } else if (topic === "leader.updated" && data) {
        const lIdx = (state.leaders || []).findIndex((l) => l.leader_key === data.leader_key);
        if (lIdx >= 0) state.leaders[lIdx] = data;
        else if (data.leader_key) state.leaders.push(data);
        if (String(data.leader_key || "").startsWith("owner:project:") && data.status !== "running") {
          delete state.projectLiveSteps[String(data.leader_key).slice("owner:project:".length)];
        }
        if (state.view === "project") renderProjectChatLiveStatus();
        if (state.view === "instances") scheduleInstancesRefresh();
        scheduleOverview();
      } else if (topic === "instance.updated" && data) {
        const idx = state.instances.findIndex((x) => x.instance_id === data.instance_id);
        if (idx >= 0) state.instances[idx] = data;
        else state.instances.unshift(data);
        if (state.view === "instances") scheduleInstancesRefresh();
        if (state.view === "project") renderProjectView();
        if (state.view === "chat") renderChatLiveStatus();
        if (state.view === "observer") {
          renderObserverList();
          const isNewActive = ["starting", "running"].includes(data.status);
          const curSel = state.instances.find((x) => x.instance_id === state.observerSelectedId) || state.observerDetailInst;
          const curRunning = curSel && ["starting", "running"].includes(curSel.status);
          const hasUnsentDraft = Boolean(($("obs-guide-input")?.value || "").trim().length > 0);
          const shouldAutoFollow = isNewActive && !hasUnsentDraft && (
            !state.observerSelectedId
            || (curSel?.is_planner && !data.is_planner)
            || (!state.observerPinnedByUser && !curRunning)
          );
          if (shouldAutoFollow && data.instance_id !== state.observerSelectedId) {
            state.observerSelectedId = data.instance_id;
            state.observerEvents = [];
            state.observerNextOffset = 0;
            state.observerDetailInst = data;
            loadObserverInstance(data.instance_id, { incremental: false }).catch(console.error);
          } else if (data.instance_id === state.observerSelectedId) {
            state.observerDetailInst = data;
            renderObserverDetail();
            if (["done", "failed", "stopped", "interrupted", "timeout"].includes(data.status)) {
              if (data.is_planner && !hasUnsentDraft) {
                const nextActive = _sortedObserverInstances().find((x) => !x.is_planner && x.status !== "released");
                if (nextActive) {
                  state.observerSelectedId = nextActive.instance_id;
                  state.observerEvents = [];
                  state.observerNextOffset = 0;
                  loadObserverInstance(nextActive.instance_id, { incremental: false }).catch(console.error);
                }
              } else {
                loadObserverInstance(data.instance_id, { incremental: true }).catch(console.error);
              }
            }
          }
        }
        scheduleOverview();
      } else if (topic === "seat.updated" && data) {
        const idx = (state.fleet.seats || []).findIndex((s) => s.id === data.id);
        if (idx >= 0) state.fleet.seats[idx] = data;
        if (data.id === state.activeSeatId && data.state !== "running") state.chiefLiveStep = "";
        renderSidebar();
        renderTopbar();
        renderChatLiveStatus();
      } else if (topic === "projects.updated") {
        refreshProjects(true).catch(console.error);
      } else if (
        topic === "decision.created" ||
        topic === "decision.resolved" ||
        topic === "audit.created" ||
        topic === "gateway.changed" ||
        topic === "preflight.updated" ||
        topic === "fleet.updated"
      ) {
        scheduleOverview();
      }
    };
  }

  function setMobileMenu(open) {
    $("app").classList.toggle("menu-open", open);
    $("mobile-menu").setAttribute("aria-expanded", String(open));
    if (open) $("navigation").querySelector("[data-view]").focus();
    else if ($("navigation").contains(document.activeElement)) $("mobile-menu").focus();
  }
  $("mobile-menu").onclick = () => setMobileMenu(!$("app").classList.contains("menu-open"));
  $("menu-backdrop").onclick = () => setMobileMenu(false);
  document.addEventListener("keydown", (event) => { if (event.key === "Escape") setMobileMenu(false); });

  // Event Bindings
  let sending = false;
  let replyDecision = "";
  $("cancel-reply").onclick = () => {
    replyDecision = "";
    $("chat-status").textContent = "";
    $("cancel-reply").classList.add("hidden");
  };
  $("chat-form").onsubmit = async (event) => {
    event.preventDefault();
    const input = $("chat-input");
    const draft = input.value;
    if (sending || !state.preflight.ready || !draft.trim()) return;
    sending = true;
    $("chat-send").disabled = true;
    $("chat-status").textContent = "发送中…";
    try {
      const text = draft.trim();
      const ch = activeChatChannel();
      const messages = state.messagesBySeat[ch] || [];
      const pending = decisionForMessage(messages.at(-1));
      const solePending = messages.filter(m => decisionForMessage(m)?.status === "pending").length === 1;
      const explicit = !state.olderPage && pending?.status === "pending" && solePending && /^(同意|批准|采用建议|拒绝)[。！!]?$/.test(text);
      if (replyDecision || explicit) {
        const id = replyDecision || pending.decision_id;
        const rejected = /^拒绝[。！!]?$/.test(text);
        await api("/api/decisions/" + encodeURIComponent(id) + "/resolve", {method: "POST",
          body: JSON.stringify({resolution: text, status: rejected ? "rejected" : "resolved"})});
        $("cancel-reply").click();
        await loadOverview();
      } else {
        const chatBody = { seat_id: state.activeSeatId, channel_id: ch, text };
        if (state.activeTopicSlug) chatBody.topic_slug = state.activeTopicSlug;
        const res = await api("/api/chat", { method: "POST", body: JSON.stringify(chatBody) });
        if (!res.ok) throw new Error(res.error || "发送失败");
      }
      if (input.value === draft) input.value = "";
      $("chat-status").textContent = "";
      await refreshChat();
    } catch (err) {
      $("chat-status").textContent = err.message;
    } finally {
      sending = false;
      $("chat-send").disabled = !state.preflight.ready;
    }
  };
  $("chat-input").onkeydown = (event) => {
    if (event.key === "Enter" && !event.shiftKey && !event.isComposing && event.keyCode !== 229) {
      event.preventDefault();
      if (!event.repeat) $("chat-form").requestSubmit();
    }
  };
  $("chat-history").onclick = () => selectView("goals");
  if ($("chat-topic-select")) {
    $("chat-topic-select").onchange = async (e) => {
      state.activeTopicSlug = e.target.value || "";
      state.olderPage = false;
      renderTopbar();
      await refreshChat().catch(showChatError);
    };
  }
  if ($("btn-new-topic")) {
    $("btn-new-topic").onclick = async () => {
      const raw = prompt("输入新话题标识（例如 auth-refactor、release-v2）：");
      if (!raw) return;
      const slug = raw.trim().replace(/[^A-Za-z0-9._-]+/g, "-").replace(/^-+|-+$/g, "");
      if (!slug) return;
      if (!state.customTopics.includes(slug)) state.customTopics.push(slug);
      state.activeTopicSlug = slug;
      state.olderPage = false;
      renderTopbar();
      await refreshChat().catch(showChatError);
    };
  }
  document.querySelectorAll("[data-quick-cmd]").forEach((btn) => {
    btn.onclick = () => {
      if (!state.preflight.ready || sending) return;
      $("chat-input").value = btn.dataset.quickCmd;
      $("chat-form").requestSubmit();
    };
  });
  $("btn-banner-fix").onclick = () => selectView("setup");
  function updateQuickKey() {
    const gw = state.preflight.settings.quick_gateway || {};
    const saved = gw.configured && $("quick-url").value.trim().replace(/\/+$/, "") === gw.base_url;
    $("quick-key").required = !saved;
    $("quick-key").placeholder = saved ? "已保存，留空沿用当前密钥" : "输入网关密钥";
  }
  $("quick-protocols").onchange = () => { $("quick-protocols").dataset.edited = "true"; };
  $("quick-model").oninput = () => { $("quick-model").dataset.edited = "true"; };
  $("quick-url").oninput = () => {
    $("quick-url").dataset.edited = "true";
    updateQuickKey();
  };
  $("btn-settings-chat").onclick = () => selectView("chat");
  let channelRefresh = 0;
  let channelTimer = 0;
  function renderChannel(name, data) {
    const pairing = Boolean(data.qr_image || data.authorizing || data.pair_command);
    $(name + "-bind").classList.toggle("hidden", Boolean(data.bound || pairing || data.disabled));
    $(name + "-unlink").classList.toggle("hidden", !data.bound && !pairing);
    let status = data.bound ? "已绑定" : pairing ? "等待绑定" : "尚未绑定";
    if (data.authorizing) status = data.verification_url ? (data.confirm_identity ? "请用刚才的飞书账号再次确认身份。" : "请扫码或打开链接，在飞书确认授权。") : "正在核实飞书身份…";
    $(name + "-state").textContent = data.notice || status;
    const qr = $(name + "-qr");
    qr.classList.toggle("hidden", !data.qr_image);
    if (data.qr_image) qr.src = data.qr_image;
    else qr.removeAttribute("src");
    if (name === "wechat") {
      $("wechat-verify").classList.toggle("hidden", !data.needs_code);
    } else {
      $("feishu-mode-label").classList.toggle("hidden", !data.organization_available);
      if (!data.organization_available) $("feishu-mode").value = "personal";
      const link = $("feishu-authorize");
      link.classList.toggle("hidden", !data.verification_url);
      if (data.verification_url) link.href = data.verification_url;
      else link.removeAttribute("href");
      $("feishu-pair").textContent = data.pair_command || "";
    }
  }
  async function refreshChannels() {
    const turn = ++channelRefresh;
    clearTimeout(channelTimer);
    if (!$("mobile-channels").open || state.view !== "setup") return;
    try {
      const channels = await api("/api/channels");
      if (turn !== channelRefresh) return;
      for (const name of ["wechat", "feishu"]) {
        renderChannel(name, channels[name] || { disabled: true, notice: "此服务未启用该渠道" });
      }
      if (Object.values(channels).some((v) => v.qr_image || v.authorizing || v.pair_command)) {
        channelTimer = setTimeout(refreshChannels, 2000);
      }
    } catch (err) {
      if (turn === channelRefresh) {
        for (const name of ["wechat", "feishu"]) $(name + "-state").textContent = err.message;
        channelTimer = setTimeout(refreshChannels, 5000);
      }
    }
  }
  async function changeChannel(name, action, body = {}) {
    const control = $(name + "-" + action);
    const button = control.matches("button") ? control : control.querySelector("button");
    button.disabled = true;
    try {
      const data = await api(`/api/channels/${name}/${action}`, {method: "POST", body: JSON.stringify(body)});
      renderChannel(name, data);
      await refreshChannels();
    } catch (err) {
      $(name + "-state").textContent = err.message;
    } finally {
      button.disabled = false;
    }
  }
  $("mobile-channels").ontoggle = refreshChannels;
  $("wechat-bind").onclick = () => changeChannel("wechat", "bind");
  $("wechat-verify").onsubmit = (event) => {
    event.preventDefault();
    const code = $("wechat-code").value;
    $("wechat-code").value = "";
    return changeChannel("wechat", "verify", {code});
  };
  $("feishu-bind").onsubmit = (event) => {
    event.preventDefault();
    return changeChannel("feishu", "bind", {mode: $("feishu-mode").value});
  };
  for (const name of ["wechat", "feishu"]) {
    $(name + "-unlink").onclick = () => changeChannel(name, "unlink");
  }
  $("detect-native").onclick = async () => {
    const button = $("detect-native");
    const status = $("quick-status");
    button.disabled = true;
    status.textContent = "正在用本机 CLI 验证模型连接…";
    try {
      const {preflight} = await api("/api/setup/detect", {method: "POST", body: "{}"});
      await loadOverview();
      if (preflight.ready) await selectView("chat");
      status.textContent = preflight.settings.native_cli.length ? "已连接本机 CLI。" : "未收到有效回复。请确认 CLI 在服务账号下可以对话，或填写网关。";
    } catch (error) { status.textContent = error.message; }
    finally { button.disabled = false; }
  };

  $("quick-setup-form").onsubmit = async (event) => {
    event.preventDefault();
    const status = $("quick-status");
    $("quick-save").disabled = true;
    status.className = "form-status";
    status.textContent = "正在准备网关和执行环境，首次安装 CLI 可能需要几分钟…";
    try {
      const res = await api("/api/setup", {method: "POST", body: JSON.stringify({
        base_url: $("quick-url").value.trim(), api_key: $("quick-key").value.trim(), model: $("quick-model").value.trim(),
        protocols: selectedProtocols("quick-protocols")
      })});
      $("quick-key").value = "";
      delete $("quick-url").dataset.edited;
      delete $("quick-model").dataset.edited;
      delete $("quick-protocols").dataset.edited;
      state.preflight = res.preflight;
      state.fleet = res.fleet;
      renderSetup();
      renderSidebar();
      if (res.preflight.ready) {
        await loadOverview();
        await selectView("chat");
      } else $("advanced-settings").open = true;
      status.textContent = res.preflight.ready ? "配置已保存，可以与助理对话。" : "配置已保存，请查看尚未就绪的项目。";
    } catch (err) {
      status.textContent = err.message;
      status.className = "form-status err";
    } finally {
      $("quick-save").disabled = false;
    }
  };
  $("btn-goto-gateways").onclick = () => selectView("gateway");
  $("btn-enter-cockpit").onclick = () => selectView("chat");
  $("btn-recheck-preflight").onclick = async () => {
    state.preflight = await api("/api/preflight");
    renderSetup();
    renderSetupBanner();
  };

  $("btn-agents-probe-all").onclick = async () => {
    const btn = $("btn-agents-probe-all");
    btn.disabled = true;
    const orig = btn.textContent;
    btn.textContent = "⏳ 探活中…";
    try {
      await refreshAgents(true);
    } catch (err) {
      $("instances-feedback").textContent = err.message;
      $("instances-feedback").className = "form-status err";
    } finally {
      btn.disabled = false;
      btn.textContent = orig;
    }
  };
  $("btn-instances-refresh").onclick = () => Promise.all([refreshAgents(false), refreshInstances(), refreshWorkbench()]).catch(console.error);
  if ($("btn-kpi-decisions")) {
    $("btn-kpi-decisions").onclick = () => selectView("decisions");
  }
  if ($("leaders-tree-list")) {
    $("leaders-tree-list").onclick = async (e) => {
      const obsBtn = e.target.closest("[data-observe-instance]");
      if (obsBtn) {
        await openWorkerObserver(obsBtn.dataset.observeInstance);
        return;
      }
      const btn = e.target.closest("[data-leader-stop]");
      if (!btn || btn.disabled) return;
      const lk = btn.dataset.leaderStop;
      const fb = $("leaders-feedback");
      if (fb) {
        fb.textContent = "";
        fb.className = "form-status";
      }
      btn.disabled = true;
      try {
        const res = await api(`/api/leaders/${encodeURIComponent(lk)}/stop`, { method: "POST", body: "{}" });
        if (fb) {
          fb.textContent = res.is_resident
            ? `⏹️ 已中止常驻分片 ${lk} 的活跃回合`
            : `⏹️ 已停止 Leader 分片 ${lk}`;
          fb.className = "form-status ok";
        }
        await Promise.all([refreshWorkbench(), refreshInstances()]);
      } catch (err) {
        if (fb) {
          fb.textContent = `❌ ${err.message}`;
          fb.className = "form-status err";
        }
        btn.disabled = false;
      }
    };
  }
  $("instances-filter").onchange = (e) => {
    state.instanceFilter = e.target.value;
    renderInstances();
  };
  function buildDispatchPayload() {
    const rawChecks = $("disp-required-checks") ? $("disp-required-checks").value : "";
    const requiredChecks = rawChecks
      .split(/\r?\n/)
      .map((line) => line.trim())
      .filter(Boolean);
    const rawDomains = $("disp-domains") ? $("disp-domains").value.trim() : "";
    const domains = rawDomains ? rawDomains.split(",").map((s) => s.trim()).filter(Boolean) : [];
    const rawLinked = $("disp-linked-projects") ? $("disp-linked-projects").value.trim() : "";
    const linked_projects = rawLinked ? rawLinked.split(",").map((s) => s.trim()).filter(Boolean) : [];
    const payload = {
      project_id: $("disp-project") ? $("disp-project").value : "",
      linked_projects,
      agent: $("disp-agent").value,
      profile: $("disp-profile").value,
      worker_role: $("disp-worker-role") ? $("disp-worker-role").value : "",
      tier: $("disp-tier") ? $("disp-tier").value : "",
      cr_scope: $("disp-cr-scope") ? $("disp-cr-scope").value : "",
      domains,
      exec_mode: $("disp-exec-mode") ? $("disp-exec-mode").value : "",
      topic_key: $("disp-topic-key") ? $("disp-topic-key").value.trim() : "",
      model: $("disp-model").value.trim(),
      effort: $("disp-effort").value,
      worktree: $("disp-worktree").value,
      repo: $("disp-repo").value.trim(),
      keep_open: $("disp-keep-open").checked,
      title: $("disp-title").value.trim(),
      prompt: $("disp-prompt").value.trim(),
    };
    if (requiredChecks.length) payload.required_checks = requiredChecks;
    return payload;
  }
  if ($("btn-dispatch-preview")) {
    $("btn-dispatch-preview").onclick = async () => {
      const st = $("dispatch-status");
      st.textContent = "正在生成 Prompt 预览…";
      st.className = "form-status";
      try {
        const p = buildDispatchPayload();
        const res = await api("/api/prompts/preview", { method: "POST", body: JSON.stringify(p) });
        if (!res.ok) throw new Error(res.error || "预览失败");
        const r = res.resolved || {};
        const stats = res.stats || {};
        const blocks = res.task_data_blocks || {};
        $("instance-output-title").textContent = "角色分层 Prompt Dry-Run 预览";
        $("instance-output-meta").textContent =
          `role=${r.worker_role || "(base_only)"} · mode=${r.exec_mode || "-"} · tier=${r.tier || "-"} · perm=${r.effective_permission_mode || "-"} · strategy=${r.strategy || "-"} · ~${stats.approx_tokens || 0} tokens`;
        const parts = [res.full_system_prompt || "(empty)"];
        if (blocks.required_checks_block) parts.push("\n--- Required Checks Block ---\n" + blocks.required_checks_block);
        if (blocks.review_task_data) parts.push("\n--- Review Task Data ---\n" + blocks.review_task_data);
        $("instance-output-text").textContent = parts.join("\n");
        $("instance-output-events").innerHTML = "";
        $("instance-output-dialog").showModal();
        st.textContent = "";
      } catch (err) {
        st.textContent = `❌ ${err.message}`;
        st.className = "form-status err";
      }
    };
  }
  $("dispatch-form").onsubmit = async (e) => {
    e.preventDefault();
    const st = $("dispatch-status");
    const btn = $("btn-dispatch-submit");
    btn.disabled = true;
    st.textContent = "派发中…";
    st.className = "form-status";
    try {
      const payload = buildDispatchPayload();
      const res = await api("/api/dispatch", { method: "POST", body: JSON.stringify(payload) });
      if (!res.ok) throw new Error(res.error || "派发失败");
      st.textContent = `✅ 已派发实例 ${res.instance_id || res.holder_instance_id || ""} (${res.agent_id || ""} · ${res.worker_role || "base"} · ${res.exec_mode || ""} · ${res.mode})`;
      st.className = "form-status ok";
      $("disp-title").value = "";
      $("disp-prompt").value = "";
      if ($("disp-topic-key")) $("disp-topic-key").value = "";
      if ($("disp-required-checks")) $("disp-required-checks").value = "";
      await Promise.all([refreshInstances(), refreshWorkbench()]);
    } catch (err) {
      st.textContent = `❌ ${err.message}`;
      st.className = "form-status err";
    } finally {
      btn.disabled = false;
    }
  };
  if ($("btn-ops-refresh")) {
    $("btn-ops-refresh").onclick = () => refreshOps().catch(console.error);
  }
  if ($("auto-create-form")) {
    $("auto-create-form").onsubmit = async (e) => {
      e.preventDefault();
      const st = $("auto-form-status");
      st.textContent = "保存中…";
      st.className = "form-status";
      try {
        await api("/api/automations", {
          method: "POST",
          body: JSON.stringify({
            name: $("auto-name").value.trim(),
            trigger_type: $("auto-trigger").value,
            schedule_expr: $("auto-schedule").value.trim(),
            webhook_secret_env: $("auto-secret-env") ? $("auto-secret-env").value.trim() : "",
            precheck_cmd: $("auto-precheck").value.trim(),
            prompt: $("auto-prompt").value.trim(),
          }),
        });
        $("auto-name").value = "";
        $("auto-schedule").value = "";
        if ($("auto-secret-env")) $("auto-secret-env").value = "";
        $("auto-precheck").value = "";
        $("auto-prompt").value = "";
        st.textContent = "✅ 已保存";
        st.className = "form-status ok";
        await refreshOps();
      } catch (err) {
        st.textContent = `❌ ${err.message}`;
        st.className = "form-status err";
      }
    };
  }
  if ($("ops-automations-list")) {
    $("ops-automations-list").onclick = async (e) => {
      const btn = e.target.closest("[data-auto-action]");
      if (!btn) return;
      const card = btn.closest("[data-auto-id]");
      if (!card) return;
      const aid = card.dataset.autoId;
      const fb = $("ops-auto-feedback");
      fb.textContent = "";
      try {
        if (btn.dataset.autoAction === "run") {
          const r = await api(`/api/automations/${encodeURIComponent(aid)}/run`, { method: "POST", body: "{}" });
          fb.textContent = `✅ 已触发 ${aid}（状态：${r.run?.status || "ok"}）`;
          fb.className = "form-status ok";
        } else if (btn.dataset.autoAction === "delete") {
          if (!confirm(`删除自动化规则 ${aid}？`)) return;
          await api(`/api/automations/${encodeURIComponent(aid)}`, { method: "DELETE" });
          fb.textContent = `🗑️ 已删除 ${aid}`;
          fb.className = "form-status ok";
        }
        await refreshOps();
      } catch (err) {
        fb.textContent = `❌ ${err.message}`;
        fb.className = "form-status err";
      }
    };
  }
  if ($("item-create-form")) {
    $("item-create-form").onsubmit = async (e) => {
      e.preventDefault();
      const fb = $("ops-items-feedback");
      fb.textContent = "";
      try {
        await api("/api/items", {
          method: "POST",
          body: JSON.stringify({
            title: $("item-title").value.trim(),
            done_means: $("item-done-means").value.trim(),
            status: "in_progress",
          }),
        });
        $("item-title").value = "";
        $("item-done-means").value = "";
        await refreshOps();
      } catch (err) {
        fb.textContent = `❌ ${err.message}`;
        fb.className = "form-status err";
      }
    };
  }
  if ($("ops-items-list")) {
    $("ops-items-list").onchange = async (e) => {
      const sel = e.target.closest("[data-item-status]");
      if (!sel) return;
      const card = sel.closest("[data-item-id]");
      if (!card) return;
      const fb = $("ops-items-feedback");
      fb.textContent = "";
      try {
        await api(`/api/items/${encodeURIComponent(card.dataset.itemId)}`, {
          method: "POST",
          body: JSON.stringify({ status: sel.value, expected_version: Number(card.dataset.itemVer || 1) }),
        });
        await refreshOps();
      } catch (err) {
        fb.textContent = `❌ ${err.message}`;
        fb.className = "form-status err";
        await refreshOps();
      }
    };
  }
  $("instances-list").onclick = async (e) => {
    const btn = e.target.closest("[data-inst-action]");
    if (!btn || btn.disabled) return;
    const card = btn.closest("[data-instance]");
    if (!card) return;
    const iid = card.dataset.instance;
    const action = btn.dataset.instAction;
    const fb = $("instances-feedback");
    fb.textContent = "";
    btn.disabled = true;
    try {
      if (action === "observe") {
        btn.disabled = false;
        await openWorkerObserver(iid);
        return;
      }
      if (action === "read") {
        const data = await api(`/api/instances/${encodeURIComponent(iid)}`);
        const inst = data.instance || {};
        $("instance-output-title").textContent = `实例输出 · ${inst.instance_id || iid}`;
        $("instance-output-meta").textContent = `Agent: ${inst.agent_id || ""} · 状态: ${data.status} · 轮次: ${data.turn_count || 0}`;
        $("instance-output-text").textContent = data.last_result || data.last_error || "(尚无输出)";
        $("instance-output-events").innerHTML = (data.events || []).map((ev) => `
          <div class="tel-item ${escapeHtml(ev.kind)}">
            <div class="tel-meta">[${fmtTime(ev.timestamp)}] ${escapeHtml(ev.kind)}</div>
            <div>${escapeHtml(ev.summary)}</div>
          </div>`).join("") || '<div class="muted">暂无事件记录</div>';
        $("instance-output-dialog").showModal();
        btn.disabled = false;
        return;
      }
      if (action === "keep-open") {
        const enabled = btn.dataset.keepNext === "1";
        await api(`/api/instances/${encodeURIComponent(iid)}/keep-open`, {
          method: "POST",
          body: JSON.stringify({ enabled }),
        });
      } else if (action === "stop" || action === "release") {
        await api(`/api/instances/${encodeURIComponent(iid)}/${action}`, {
          method: "POST",
          body: "{}",
        });
      }
      await refreshInstances();
    } catch (err) {
      fb.textContent = `❌ ${err.message}`;
      fb.className = "form-status err";
      btn.disabled = false;
    }
  };

  $("btn-add-profile").onclick = () => {
    state.settingsDirty = true;
    const cur = collectProfilesConfig();
    let idx = Object.keys(cur).length + 1;
    while (cur[`profile-${idx}`]) idx++;
    cur[`profile-${idx}`] = { agent: "", model: "", effort: "", permission_mode: "", role: "", workspace: "", system_prompt: "" };
    renderProfilesEditor(cur, collectAgentsConfig());
  };
  $("btn-refresh-worktrees").onclick = renderWorktrees;

  if ($("set-feishu-team-mode")) {
    $("set-feishu-team-mode").onchange = (e) => {
      state.settingsDirty = true;
      if (e.target.value === "tenant_readonly" && $("set-multi-identity")) {
        $("set-multi-identity").checked = true;
      }
    };
  }
  $("settings-form").oninput = () => { state.settingsDirty = true; };
  $("settings-form").onsubmit = async (e) => {
    e.preventDefault();
    const stEl = $("settings-status");
    stEl.textContent = "Saving...";
    stEl.className = "form-status";
    try {
      const agentsCfg = collectAgentsConfig();
      const profilesCfg = collectProfilesConfig();
      const defaultAgent = $("set-default-agent").value || "claude";
      const res = await api("/api/settings", {
        method: "POST",
        body: JSON.stringify({
          node_name: $("set-node-name").value.trim(),
          permission_mode: $("set-permission-mode").value,
          l3_guardrails: $("set-l3-guardrails").checked,
          chief: {
            name: $("set-chief-name").value.trim(),
            role: $("set-chief-role").value.trim(),
            runtime_provider: $("set-chief-engine").value,
            permission_mode: $("set-chief-permission").value,
            gateway_id: $("set-chief-gateway").value,
            workspace: $("set-chief-workspace").value.trim(),
            system_prompt: $("set-chief-prompt").value.trim(),
            system_prompt_file: $("set-chief-file").value.trim(),
          },
          agents: agentsCfg,
          profiles: profilesCfg,
          execution: (() => {
            const maxConc = Math.max(1, Number($("set-max-concurrent").value || 3));
            const rawWrite = Number($("set-max-write") ? $("set-max-write").value || maxConc : maxConc);
            return {
              max_concurrent_workers: maxConc,
              max_write_workers: Math.max(1, Math.min(maxConc, rawWrite)),
              max_active_leaders: Math.max(1, Number($("set-max-leaders") ? $("set-max-leaders").value || 6 : 6)),
              default_agent: defaultAgent,
              idle_warm_sec: Number($("set-warm-sec").value || 300),
              auto_release: $("set-auto-release").checked,
              detached_workers: $("set-detached-workers") ? $("set-detached-workers").checked : true,
              multi_identity_enabled: $("set-multi-identity") ? $("set-multi-identity").checked : false,
            };
          })(),
          feishu: {
            team_mode: $("set-feishu-team-mode") ? $("set-feishu-team-mode").value : "owner_only",
            allow_group_mention: $("set-feishu-group-mention") ? $("set-feishu-group-mention").checked : false,
            owner_open_ids: $("set-feishu-owners")
              ? $("set-feishu-owners").value.split(/[\s,;]+/).map((s) => s.trim()).filter(Boolean)
              : [],
            readonly_open_ids: $("set-feishu-readonly")
              ? $("set-feishu-readonly").value.split(/[\s,;]+/).map((s) => s.trim()).filter(Boolean)
              : [],
          },
          workspace_root: $("set-workspace").value.trim(),
          create_workspace_dir: $("set-create-ws").checked,
        }),
      });
      state.preflight = res.preflight;
      if (res.fleet) {
        state.fleet = res.fleet;
        if (Array.isArray(res.fleet.agents)) state.agents = res.fleet.agents;
        if (Array.isArray(res.fleet.instances)) state.instances = res.fleet.instances;
      }
      if (!(state.fleet.seats || []).some((s) => s.id === state.activeSeatId)) {
        state.activeSeatId = "chief";
      }
      state.settingsDirty = false;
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
          protocols: selectedProtocols("gw-protocols"),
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
  $("btn-auth-token").onclick = openAuthModal;
  $("auth-cancel").onclick = closeAuthModal;
  $("auth-save").onclick = async () => {
    state.token = $("auth-token-input").value.trim();
    localStorage.setItem("fulcrum_token", state.token);
    closeAuthModal();
    await bootstrap();
  };

  async function bootstrap() {
    try {
      await loadOverview();
      if (!state.firstLoadDone) {
        state.firstLoadDone = true;
        if (state.preflight && !state.preflight.ready) {
          await selectView("setup");
        } else {
          await selectView("chat");
        }
      }
      connectSSE();
    } catch (err) {
      $("chat-status").textContent = "连接失败，请检查服务或 SSH 隧道后刷新。";
      console.error("Bootstrap error:", err);
    }
  }

  // ── Project Sidebar & Workspace Event Bindings ──────────────────────────────
  if ($("sidebar-projects-list")) {
    $("sidebar-projects-list").onclick = (e) => {
      const btn = e.target.closest("button[data-open-project]");
      if (btn) openProjectWorkspace(btn.dataset.openProject).catch(console.error);
    };
  }
  if ($("btn-project-new")) {
    $("btn-project-new").onclick = () => {
      pickAndAddProject().catch((err) => alert(`添加项目失败：${err.message}`));
    };
  }
  if ($("btn-pe-cancel")) $("btn-pe-cancel").onclick = () => $("project-editor-dialog").close();
  if ($("btn-fb-cancel")) $("btn-fb-cancel").onclick = () => $("folder-browser-dialog").close();
  if ($("btn-fb-up")) $("btn-fb-up").onclick = () => { if (_fbParentPath) _loadFolderBrowser(_fbParentPath).catch(console.error); };
  if ($("btn-fb-go")) $("btn-fb-go").onclick = () => _loadFolderBrowser($("fb-path-input").value.trim()).catch(console.error);
  if ($("fb-path-input")) {
    $("fb-path-input").addEventListener("keydown", (e) => {
      if (e.key === "Enter") { e.preventDefault(); _loadFolderBrowser($("fb-path-input").value.trim()).catch(console.error); }
    });
  }
  if ($("fb-list")) {
    $("fb-list").onclick = (e) => {
      const btn = e.target.closest("button[data-fb-dir]");
      if (btn) _loadFolderBrowser(btn.dataset.fbDir).catch(console.error);
    };
  }
  if ($("btn-fb-choose")) {
    $("btn-fb-choose").onclick = async () => {
      const chosen = ($("fb-path-input")?.value || _fbCurPath || "").trim();
      if (!chosen || !_fbCallback) return;
      try {
        await _fbCallback(chosen);
        $("folder-browser-dialog").close();
      } catch (err) {
        if ($("fb-status")) { $("fb-status").textContent = `❌ ${err.message}`; $("fb-status").className = "form-status err"; }
      }
    };
  }
  if ($("btn-proj-edit")) {
    $("btn-proj-edit").onclick = () => {
      const p = (state.projects || []).find((x) => x.id === state.activeProjectId);
      if (p) openProjectEditor(p);
    };
  }
  if ($("btn-proj-add-ws")) {
    $("btn-proj-add-ws").onclick = () => {
      pickAndAddWorkspace(state.activeProjectId).catch((err) => alert(`添加目录失败：${err.message}`));
    };
  }
  if ($("btn-proj-delete")) {
    $("btn-proj-delete").onclick = async () => {
      const pid = state.activeProjectId;
      if (!pid || !confirm(`确定从 Fulcrum 移除项目「${pid}」吗？（不会删除本地任何文件）`)) return;
      try {
        await api(`/api/projects/${encodeURIComponent(pid)}`, { method: "DELETE" });
        state.activeProjectId = "";
        await refreshProjects(true);
        await selectView("chat");
      } catch (err) {
        alert(`移除项目失败：${err.message}`);
      }
    };
  }
  if ($("proj-ws-strip")) {
    $("proj-ws-strip").onclick = async (e) => {
      const toggleBtn = e.target.closest("button[data-proj-toggle-ws]");
      if (toggleBtn && state.activeProjectId) {
        try {
          await api(`/api/projects/${encodeURIComponent(state.activeProjectId)}/toggle-workspace`, {
            method: "POST",
            body: JSON.stringify({ target: toggleBtn.dataset.projToggleWs }),
          });
          await refreshProjects(true);
        } catch (err) {
          alert(`切换权限失败：${err.message}`);
        }
        return;
      }
      const rmBtn = e.target.closest("button[data-proj-rm-ws]");
      if (!rmBtn || !state.activeProjectId) return;
      const target = rmBtn.dataset.projRmWs;
      try {
        await api(`/api/projects/${encodeURIComponent(state.activeProjectId)}/workspaces?target=${encodeURIComponent(target)}`, { method: "DELETE" });
        await refreshProjects(true);
      } catch (err) {
        alert(`解绑目录失败：${err.message}`);
      }
    };
  }
  if ($("project-subtabs")) {
    $("project-subtabs").onclick = (e) => {
      const btn = e.target.closest("button[data-proj-tab]");
      if (!btn) return;
      state.activeProjectTab = btn.dataset.projTab || "chat";
      renderProjectView();
    };
  }
  if ($("proj-workers-list")) {
    $("proj-workers-list").onclick = (e) => {
      const btn = e.target.closest("button[data-proj-observe]");
      if (btn) openWorkerObserver(btn.dataset.projObserve).catch(console.error);
    };
  }
  if ($("project-editor-form")) {
    $("project-editor-form").onsubmit = async (e) => {
      e.preventDefault();
      const st = $("pe-status");
      st.textContent = "保存中…";
      st.className = "form-status";
      const pid = state.projectEditMode || $("pe-id").value.trim();
      const existing = (state.projects || []).find((p) => p.id === pid);
      if (!existing) return;
      const payload = {
        id: pid,
        name: $("pe-name").value.trim() || pid,
        description: $("pe-desc").value.trim(),
        notes: $("pe-notes").value.trim(),
        default_agent: $("pe-agent").value,
        domains: $("pe-domains").value.split(",").map((s) => s.trim()).filter(Boolean),
        default_checks: $("pe-checks").value.split(/\r?\n/).map((s) => s.trim()).filter(Boolean),
        workspaces: (existing.workspaces || []).map((w) => ({
          path: w.path,
          label: w.label || "",
          primary: Boolean(w.primary),
          access: w.access || "read_write",
          default_branch: w.default_branch || "",
        })),
        enabled: true,
      };
      try {
        await api(`/api/projects/${encodeURIComponent(pid)}`, {
          method: "POST",
          body: JSON.stringify(payload),
        });
        $("project-editor-dialog").close();
        await refreshProjects(true);
      } catch (err) {
        st.textContent = `❌ ${err.message}`;
        st.className = "form-status err";
      }
    };
  }
  if ($("proj-chat-form")) {
    $("proj-chat-form").onsubmit = async (e) => {
      e.preventDefault();
      const pid = state.activeProjectId;
      const inp = $("proj-chat-input");
      const text = inp ? inp.value.trim() : "";
      if (!pid || !text || state.projectSending) return;
      state.projectSending = true;
      if ($("proj-chat-send")) $("proj-chat-send").disabled = true;
      if ($("proj-chat-status")) $("proj-chat-status").textContent = "正在发送到项目专属 Leader…";
      try {
        await api("/api/chat", {
          method: "POST",
          body: JSON.stringify({
            seat_id: state.activeSeatId,
            channel_id: projectChatChannel(pid),
            project_id: pid,
            text,
          }),
        });
        inp.value = "";
        if ($("proj-chat-status")) {
          $("proj-chat-status").textContent = "⏳ 已发送给项目助理，思考中…";
          $("proj-chat-status").dataset.liveStatus = "1";
        }
      } catch (err) {
        if ($("proj-chat-status")) {
          $("proj-chat-status").textContent = `❌ ${err.message}`;
          delete $("proj-chat-status").dataset.liveStatus;
        }
      } finally {
        state.projectSending = false;
        if ($("proj-chat-send")) $("proj-chat-send").disabled = !state.preflight.ready;
      }
    };
  }
  if ($("proj-chat-input")) {
    $("proj-chat-input").addEventListener("keydown", (e) => {
      if ((e.metaKey || e.ctrlKey) && e.key === "Enter") {
        e.preventDefault();
        $("proj-chat-form")?.requestSubmit();
      }
    });
  }
  if ($("proj-dispatch-form")) {
    $("proj-dispatch-form").onsubmit = async (e) => {
      e.preventDefault();
      const pid = state.activeProjectId;
      const st = $("pdisp-status");
      if (!pid) return;
      const linked = [...document.querySelectorAll('input[name="pdisp-linked"]:checked')].map((el) => el.value);
      st.textContent = "派发中…";
      st.className = "form-status";
      try {
        const res = await api("/api/dispatch", {
          method: "POST",
          body: JSON.stringify({
            project_id: pid,
            linked_projects: linked,
            agent: $("pdisp-agent").value,
            worker_role: $("pdisp-role").value,
            title: $("pdisp-title").value.trim(),
            prompt: $("pdisp-prompt").value.trim(),
            channel_id: projectChatChannel(pid),
            callback_chief: false,
            trigger_message_id: `projdisp_${Date.now()}`,
          }),
        });
        if (!res.ok) throw new Error(res.message || res.error || "派发失败");
        $("pdisp-title").value = "";
        $("pdisp-prompt").value = "";
        st.textContent = `✅ 已派发 Worker ${res.instance_id}`;
        st.className = "form-status ok";
        await refreshInstances();
        await openWorkerObserver(res.instance_id);
      } catch (err) {
        st.textContent = `❌ ${err.message}`;
        st.className = "form-status err";
      }
    };
  }

  // ── Observer View Event Bindings & 1s Live Ticker ───────────────────────────
  if ($("btn-observer-refresh")) {
    $("btn-observer-refresh").onclick = async () => {
      await refreshInstances();
      if (state.observerSelectedId) await loadObserverInstance(state.observerSelectedId, { incremental: false });
    };
  }
  if ($("observer-filter-bar")) {
    $("observer-filter-bar").onclick = (e) => {
      const btn = e.target.closest("button[data-obs-filter]");
      if (!btn) return;
      state.observerFilter = btn.dataset.obsFilter || "all";
      document.querySelectorAll("[data-obs-filter]").forEach((b) => b.classList.toggle("active", b === btn));
      renderObserverList();
    };
  }
  if ($("observer-worker-list")) {
    $("observer-worker-list").onclick = async (e) => {
      const btn = e.target.closest("button[data-obs-select]");
      if (!btn) return;
      const iid = btn.dataset.obsSelect;
      if (!iid) return;
      state.observerSelectedId = iid;
      state.observerPinnedByUser = true;
      state.observerEvents = [];
      state.observerNextOffset = 0;
      state.observerAutoScroll = true;
      if ($("obs-autoscroll")) $("obs-autoscroll").checked = true;
      if ($("obs-guide-feedback")) $("obs-guide-feedback").textContent = "";
      renderObserverList();
      await loadObserverInstance(iid, { incremental: false });
    };
  }
  if ($("obs-stream-tabs")) {
    $("obs-stream-tabs").onclick = (e) => {
      const btn = e.target.closest("button[data-obs-tab]");
      if (!btn) return;
      state.observerStreamTab = btn.dataset.obsTab || "all";
      renderObserverTimeline();
    };
  }
  if ($("obs-autoscroll")) {
    $("obs-autoscroll").onchange = (e) => {
      state.observerAutoScroll = Boolean(e.target.checked);
      if (state.observerAutoScroll) {
        const wrap = $("obs-stream-wrap");
        if (wrap) wrap.scrollTop = wrap.scrollHeight;
      }
    };
  }
  if ($("obs-stream-wrap")) {
    $("obs-stream-wrap").addEventListener("scroll", () => {
      const wrap = $("obs-stream-wrap");
      if (!wrap) return;
      const nearBottom = wrap.scrollHeight - wrap.scrollTop - wrap.clientHeight < 60;
      if (!nearBottom && state.observerAutoScroll) {
        state.observerAutoScroll = false;
        if ($("obs-autoscroll")) $("obs-autoscroll").checked = false;
      }
    });
  }
  if ($("obs-btn-refresh")) {
    $("obs-btn-refresh").onclick = async () => {
      if (state.observerSelectedId) await loadObserverInstance(state.observerSelectedId, { incremental: false });
    };
  }
  async function _runObserverButtonAction(btn, fn) {
    const fb = $("obs-guide-feedback");
    if (btn) btn.disabled = true;
    try {
      await fn();
    } catch (err) {
      if (fb) {
        fb.textContent = `❌ ${err.message}`;
        fb.className = "form-status err";
      }
    } finally {
      if (btn) btn.disabled = false;
      renderObserverDetail();
    }
  }
  if ($("obs-btn-keep")) {
    $("obs-btn-keep").onclick = async () => {
      const iid = state.observerSelectedId;
      const cur = state.instances.find((x) => x.instance_id === iid) || state.observerDetailInst;
      if (!iid || !cur) return;
      await _runObserverButtonAction($("obs-btn-keep"), async () => {
        await api(`/api/instances/${encodeURIComponent(iid)}/keep-open`, {
          method: "POST",
          body: JSON.stringify({ enabled: !cur.keep_open }),
        });
        await refreshInstances();
        await loadObserverInstance(iid, { incremental: true });
      });
    };
  }
  if ($("obs-btn-stop")) {
    $("obs-btn-stop").onclick = async () => {
      const iid = state.observerSelectedId;
      if (!iid) return;
      await _runObserverButtonAction($("obs-btn-stop"), async () => {
        await api(`/api/instances/${encodeURIComponent(iid)}/stop`, { method: "POST", body: "{}" });
        await refreshInstances();
        await loadObserverInstance(iid, { incremental: true });
      });
    };
  }
  if ($("obs-btn-release")) {
    $("obs-btn-release").onclick = async () => {
      const iid = state.observerSelectedId;
      if (!iid) return;
      await _runObserverButtonAction($("obs-btn-release"), async () => {
        await api(`/api/instances/${encodeURIComponent(iid)}/release`, { method: "POST", body: "{}" });
        await refreshInstances();
        await loadObserverInstance(iid, { incremental: true });
      });
    };
  }
  if ($("obs-guide-form")) {
    $("obs-guide-form").onsubmit = async (e) => {
      e.preventDefault();
      await submitObserverGuidance("auto");
    };
  }
  if ($("obs-btn-guide-interrupt")) {
    $("obs-btn-guide-interrupt").onclick = async () => {
      await submitObserverGuidance("interrupt_resume");
    };
  }
  if ($("obs-guide-input")) {
    $("obs-guide-input").addEventListener("keydown", (e) => {
      if ((e.metaKey || e.ctrlKey) && e.key === "Enter") {
        e.preventDefault();
        const cur = state.instances.find((x) => x.instance_id === state.observerSelectedId) || state.observerDetailInst;
        const isRunning = cur && ["starting", "running"].includes(cur.status);
        const mode = isRunning && !cur.supports_live_inject ? "interrupt_resume" : "auto";
        submitObserverGuidance(mode).catch(console.error);
      }
    });
  }

  if ($("chat-status")) {
    $("chat-status").onclick = (e) => {
      const btn = e.target.closest("button[data-chat-observe]");
      if (btn) openWorkerObserver(btn.dataset.chatObserve).catch(console.error);
    };
  }

  setInterval(() => {
    const hasRunning = state.instances.some((x) => ["starting", "running"].includes(x.status));
    if (hasRunning) {
      updateObserverSidebarBadge();
      updateLiveTimingBadges();
    }
    if (state.view === "chat") renderChatLiveStatus();
    if (state.view === "observer") {
      state.observerPollTick = (state.observerPollTick + 1) % 5;
      if (state.observerPollTick === 0 && state.observerSelectedId) {
        const cur = state.instances.find((x) => x.instance_id === state.observerSelectedId) || state.observerDetailInst;
        if (cur && ["starting", "running", "waiting_gate", "queued"].includes(cur.status)) {
          loadObserverInstance(state.observerSelectedId, { incremental: true }).catch(() => {});
        }
      }
    }
  }, 1000);

  bootstrap();
})();
