(() => {
  "use strict";

  const STORAGE_KEY = "bsc_monitor_web_admin_token";

  const state = {
    adminToken: localStorage.getItem(STORAGE_KEY) || "",
    authConfigured: false,
    unlocked: false,
    paused: false,
    autoRefresh: true,
    refreshTimer: null,
    overview: null,
    tokens: [],
    transfers: [],
    lastCheck: null,
  };

  const $ = (id) => document.getElementById(id);

  function escapeHtml(str) {
    if (str === null || str === undefined) return "";
    return String(str)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  function formatInt(n) {
    if (n === null || n === undefined) return "-";
    return Number(n).toLocaleString("en-US");
  }

  function formatDuration(secs) {
    const s = Math.max(0, Number(secs) || 0);
    const d = Math.floor(s / 86400);
    const h = Math.floor((s % 86400) / 3600);
    const m = Math.floor((s % 3600) / 60);
    const rem = s % 60;
    if (d > 0) return `${d}天 ${h}小时 ${m}分`;
    if (h > 0) return `${h}小时 ${m}分`;
    if (m > 0) return `${m}分 ${rem}秒`;
    return `${rem}秒`;
  }

  function shortAddr(addr) {
    if (!addr || addr.length < 14) return addr || "";
    return `${addr.slice(0, 6)}...${addr.slice(-4)}`;
  }

  function toast(message, kind = "ok") {
    const container = $("toast-container");
    const el = document.createElement("div");
    el.className = `toast ${kind}`;
    el.textContent = message;
    container.appendChild(el);
    setTimeout(() => {
      el.remove();
    }, 4200);
  }

  async function copyText(text, label = "地址") {
    try {
      await navigator.clipboard.writeText(text);
      toast(`已复制${label}：${shortAddr(text)}`, "ok");
    } catch {
      toast("复制失败，请手动选中复制", "warn");
    }
  }

  async function apiFetch(url, options = {}) {
    const headers = Object.assign(
      { "Content-Type": "application/json" },
      options.headers || {}
    );
    if (state.adminToken) {
      headers["X-Admin-Token"] = state.adminToken;
    }
    const resp = await fetch(url, { ...options, headers });
    let data = null;
    try {
      data = await resp.json();
    } catch {
      data = null;
    }
    if (!resp.ok) {
      const msg = (data && data.error) || `请求失败 (HTTP ${resp.status})`;
      const err = new Error(msg);
      err.status = resp.status;
      throw err;
    }
    return data;
  }

  function updateAuthUI() {
    const btnAuth = $("btn-auth");
    const badge = $("control-lock-badge");
    const notice = $("auth-notice");
    const noticeText = $("auth-notice-text");
    const bannerBtn = $("btn-banner-unlock");

    if (!state.authConfigured) {
      btnAuth.textContent = "未设置控制密码";
      btnAuth.className = "btn";
      badge.textContent = "只读模式";
      badge.className = "badge badge-unknown";
      notice.style.display = "flex";
      noticeText.textContent =
        "请在 Railway Variables 添加 WEB_ADMIN_TOKEN 密码以开启网页控制权限";
      bannerBtn.style.display = "none";
      return;
    }

    if (state.unlocked) {
      btnAuth.textContent = "已解锁（点击锁定）";
      btnAuth.className = "btn btn-success";
      badge.textContent = "管理员已解锁";
      badge.className = "badge badge-buy";
      notice.style.display = "none";
    } else {
      btnAuth.textContent = "解锁控制权限";
      btnAuth.className = "btn btn-primary";
      badge.textContent = "控制已锁定";
      badge.className = "badge badge-burn";
      notice.style.display = "flex";
      noticeText.textContent = "当前为只读视图，解锁后可控制机器人开关、阈值与代币";
      bannerBtn.style.display = "inline-flex";
    }
  }

  function openAuthModal() {
    if (!state.authConfigured) {
      toast(
        "请先在 Railway Variables 中设置 WEB_ADMIN_TOKEN 环境变量后重新部署",
        "warn"
      );
      return;
    }
    $("input-admin-token").value = "";
    $("auth-modal").classList.add("open");
    setTimeout(() => $("input-admin-token").focus(), 40);
  }

  function closeAuthModal() {
    $("auth-modal").classList.remove("open");
  }

  function ensureUnlocked() {
    if (!state.authConfigured) {
      toast(
        "尚未配置 WEB_ADMIN_TOKEN，请在 Railway Variables 添加后再执行控制操作",
        "warn"
      );
      return false;
    }
    if (!state.unlocked) {
      openAuthModal();
      return false;
    }
    return true;
  }

  async function verifyStoredToken() {
    if (!state.adminToken || !state.authConfigured) {
      state.unlocked = false;
      updateAuthUI();
      return;
    }
    try {
      await apiFetch("/api/auth/verify", { method: "POST" });
      state.unlocked = true;
    } catch {
      state.unlocked = false;
      state.adminToken = "";
      localStorage.removeItem(STORAGE_KEY);
    }
    updateAuthUI();
  }

  async function submitAdminToken() {
    const token = $("input-admin-token").value.trim();
    if (!token) {
      toast("请输入 WEB_ADMIN_TOKEN", "warn");
      return;
    }
    const prev = state.adminToken;
    state.adminToken = token;
    try {
      await apiFetch("/api/auth/verify", { method: "POST" });
      localStorage.setItem(STORAGE_KEY, token);
      state.unlocked = true;
      closeAuthModal();
      updateAuthUI();
      toast("控制权限已解锁", "ok");
    } catch (e) {
      state.adminToken = prev;
      toast(e.message || "密码验证失败", "err");
    }
  }

  function renderOverview(data) {
    state.overview = data;
    state.authConfigured = Boolean(data.auth_configured);
    state.paused = Boolean(data.paused);

    // Header WS status
    const dot = $("ws-dot");
    const wsLabel = $("ws-label");
    if (!data.telemetry.ws_enabled) {
      dot.className = "status-dot warn";
      wsLabel.textContent = "HTTP 轮询模式";
    } else if (data.telemetry.ws_connected) {
      dot.className = "status-dot ok";
      wsLabel.textContent = `WebSocket 实时监听中 (${data.telemetry.active_ws_url || "BSC"})`;
    } else {
      dot.className = "status-dot err";
      wsLabel.textContent = `WS 断开 ${data.telemetry.ws_disconnected_secs}s · HTTP 补查兜底`;
    }
    $("uptime-text").textContent = formatDuration(data.uptime_secs);

    // KPIs
    $("kpi-latest-block").textContent = formatInt(data.telemetry.latest_chain_block);
    $("kpi-processed-block").textContent = formatInt(data.telemetry.last_processed_block);
    $("kpi-lag").textContent = `落后 ${formatInt(data.telemetry.block_lag)} 块`;

    $("kpi-today-events").textContent = formatInt(data.stats.today_events);
    $("kpi-total-events").textContent = formatInt(data.stats.total_events);
    $("kpi-backfill-events").textContent = formatInt(data.stats.http_backfill_events);
    $("kpi-whales").textContent = `大额 ${formatInt(data.stats.whale_events)} 笔`;

    $("kpi-notify-state").textContent = data.paused ? "已暂停" : "监控提醒中";
    $("kpi-notify-state").style.color = data.paused
      ? "var(--status-warn)"
      : "var(--status-ok)";
    $("kpi-min-amount").textContent = data.min_transfer_amount || "0";

    const enabledCount = state.tokens.filter((t) => t.enabled).length;
    $("kpi-token-count").textContent = `${enabledCount} 个代币`;

    $("kpi-queue-sent").textContent = `${formatInt(data.stats.notifications_sent)} 已推送`;
    $("kpi-queue-pending").textContent = formatInt(data.stats.queue.pending);
    $("kpi-queue-dead").textContent = formatInt(data.stats.queue.dead_letter);
    $("kpi-reorgs").textContent = formatInt(data.stats.reorged_events);
    $("kpi-db-badge").textContent = data.db_ok
      ? `DB ${data.db_backend.toUpperCase()} 正常`
      : "DB 异常";

    // Pause/Resume button
    const pauseBtn = $("btn-toggle-pause");
    if (data.paused) {
      pauseBtn.textContent = "恢复通知推送";
      pauseBtn.className = "btn btn-success";
    } else {
      pauseBtn.textContent = "暂停通知推送";
      pauseBtn.className = "btn btn-danger";
    }

    // Only sync input value if user isn't currently editing it
    const minInput = $("input-min-amount");
    if (document.activeElement !== minInput) {
      minInput.value = data.min_transfer_amount || "0";
    }

    // RPC nodes table
    const nodesEl = $("rpc-nodes-list");
    if (!data.http_nodes || data.http_nodes.length === 0) {
      nodesEl.innerHTML = `<div class="empty-state" style="padding:12px;">暂无 HTTP RPC 节点</div>`;
    } else {
      nodesEl.innerHTML = data.http_nodes
        .map((n) => {
          const icon = n.healthy
            ? `<span class="status-dot ok"></span>`
            : `<span class="status-dot err"></span>`;
          const lat =
            n.last_latency_ms !== null && n.last_latency_ms !== undefined
              ? `${n.last_latency_ms} ms`
              : "-";
          const errNote = n.last_error
            ? `<div style="color:#f87171;font-size:11px;margin-top:2px;">${escapeHtml(n.last_error)}</div>`
            : "";
          return `
            <div class="check-row">
              <div class="check-key mono">${icon} ${escapeHtml(n.url)}</div>
              <div class="check-val mono">${escapeHtml(lat)}${errNote}</div>
            </div>
          `;
        })
        .join("");
    }

    updateAuthUI();
  }

  function renderTokens(tokens) {
    state.tokens = tokens;
    const enabledCount = tokens.filter((t) => t.enabled).length;
    $("kpi-token-count").textContent = `${enabledCount} 个代币`;

    // Sync token filter dropdown
    const filterSel = $("filter-token");
    const prevVal = filterSel.value;
    filterSel.innerHTML = `<option value="">全部监控代币 (${tokens.length})</option>`;
    for (const t of tokens) {
      const opt = document.createElement("option");
      opt.value = t.address;
      opt.textContent = `${t.symbol} (${t.name})${t.enabled ? "" : " [已停用]"}`;
      filterSel.appendChild(opt);
    }
    if ([...filterSel.options].some((o) => o.value === prevVal)) {
      filterSel.value = prevVal;
    }

    const listEl = $("token-list");
    if (!tokens.length) {
      listEl.innerHTML = `<div class="empty-state" style="padding:18px;">尚未添加监控代币，可在上方输入合约地址添加</div>`;
      return;
    }

    listEl.innerHTML = tokens
      .map((t) => {
        const badge = t.enabled
          ? `<span class="badge badge-buy">监控中</span>`
          : `<span class="badge badge-unknown">已停用</span>`;
        const priceStr = t.price_usd ? `$${escapeHtml(t.price_usd)}` : "暂无行情";
        const minStr = t.min_transfer_amount
          ? `单独阈值 ${escapeHtml(t.min_transfer_amount)}`
          : "跟随全局阈值";
        const actionBtn = t.enabled
          ? `<button class="btn btn-sm btn-danger" data-action="remove-token" data-addr="${escapeHtml(t.checksum_address)}">停止监控</button>`
          : `<button class="btn btn-sm btn-success" data-action="enable-token" data-addr="${escapeHtml(t.checksum_address)}">重新启用</button>`;
        return `
          <div class="token-item ${t.enabled ? "" : "disabled"}">
            <div class="token-item-head">
              <div>
                <span class="token-sym">${escapeHtml(t.symbol)}</span>
                <span class="token-name">${escapeHtml(t.name)}</span>
              </div>
              ${badge}
            </div>
            <div class="token-addr mono">
              <span>${escapeHtml(t.checksum_address)}</span>
              <button class="copy-btn" type="button" data-copy="${escapeHtml(t.checksum_address)}" data-label="合约地址">复制</button>
            </div>
            <div class="token-metrics mono">
              <span>精度 ${t.decimals}</span>
              <span>价格 ${priceStr}</span>
              <span>已捕获 ${formatInt(t.event_count)} 笔</span>
              <span>${minStr}</span>
            </div>
            <div class="token-actions">
              ${actionBtn}
              <button class="btn btn-sm" type="button" data-action="token-min" data-addr="${escapeHtml(t.checksum_address)}" data-sym="${escapeHtml(t.symbol)}" data-cur="${escapeHtml(t.min_transfer_amount || "0")}">单独阈值</button>
              <a class="btn btn-sm" href="https://bscscan.com/token/${escapeHtml(t.checksum_address)}" target="_blank" rel="noopener noreferrer">BscScan</a>
              <a class="btn btn-sm" href="https://dexscreener.com/bsc/${escapeHtml(t.checksum_address)}" target="_blank" rel="noopener noreferrer">行情</a>
            </div>
          </div>
        `;
      })
      .join("");
  }

  function renderTransfers() {
    const tbody = $("transfers-tbody");
    const search = $("filter-search").value.trim().toLowerCase();
    const tokenFilter = $("filter-token").value.toLowerCase();
    const typeFilter = $("filter-type").value;

    const filtered = state.transfers.filter((r) => {
      if (tokenFilter && r.token_address.toLowerCase() !== tokenFilter) return false;
      if (typeFilter && r.transfer_type !== typeFilter) return false;
      if (search) {
        const hay = `${r.tx_hash} ${r.from_address} ${r.to_address} ${r.token_symbol}`.toLowerCase();
        if (!hay.includes(search)) return false;
      }
      return true;
    });

    $("transfers-meta").textContent = `显示 ${filtered.length} / ${state.transfers.length} 笔 · 北京时间 (UTC+8)`;

    if (!filtered.length) {
      tbody.innerHTML = `<tr><td colspan="6" class="empty-state">暂无符合筛选条件的链上转账记录</td></tr>`;
      return;
    }

    tbody.innerHTML = filtered
      .map((r) => {
        const typeClass = `badge-${escapeHtml(r.transfer_type || "unknown")}`;
        const whaleHtml = r.is_whale ? `<span class="badge badge-whale">大额</span>` : "";
        const usdHtml = r.usd_formatted
          ? `<span class="amount-usd mono">${escapeHtml(r.usd_formatted)}</span>`
          : "";
        const sourceTag = r.source === "http_backfill" ? "补查" : "实时";
        const filterNote = r.filtered_out
          ? `<span class="amount-usd">未推送(已过滤)</span>`
          : "";
        return `
          <tr>
            <td class="mono" style="white-space:nowrap;">
              <div>${escapeHtml(r.time_beijing)}</div>
              <div style="font-size:11px;color:var(--text-muted);">${sourceTag}${r.filtered_out ? " · 已过滤" : ""}</div>
            </td>
            <td>
              <span class="badge ${typeClass}">${escapeHtml(r.transfer_type_zh)}</span>${whaleHtml}
            </td>
            <td class="amount-cell mono">
              ${escapeHtml(r.amount_formatted)} ${escapeHtml(r.token_symbol)}
              ${usdHtml}
              ${filterNote}
            </td>
            <td>
              <div class="addr-stack mono">
                <div class="addr-row">
                  <span class="addr-dir">出</span>
                  <a href="https://bscscan.com/address/${escapeHtml(r.from_address)}" target="_blank" rel="noopener noreferrer" title="${escapeHtml(r.from_address)}">${escapeHtml(shortAddr(r.from_address))}</a>
                  <button class="copy-btn" type="button" data-copy="${escapeHtml(r.from_address)}" data-label="转出地址">复制</button>
                </div>
                <div class="addr-row">
                  <span class="addr-dir">入</span>
                  <a href="https://bscscan.com/address/${escapeHtml(r.to_address)}" target="_blank" rel="noopener noreferrer" title="${escapeHtml(r.to_address)}">${escapeHtml(shortAddr(r.to_address))}</a>
                  <button class="copy-btn" type="button" data-copy="${escapeHtml(r.to_address)}" data-label="接收地址">复制</button>
                </div>
              </div>
            </td>
            <td class="mono" style="white-space:nowrap;">
              <div>#${formatInt(r.block_number)}</div>
              <div style="font-size:11px;color:var(--text-muted);">${formatInt(r.detect_latency_ms)} ms</div>
            </td>
            <td style="white-space:nowrap;">
              <a href="https://bscscan.com/tx/${escapeHtml(r.tx_hash)}" target="_blank" rel="noopener noreferrer">交易</a>
              <span style="color:var(--text-muted);margin:0 4px;">·</span>
              <a href="https://dexscreener.com/bsc/${escapeHtml(r.token_address)}" target="_blank" rel="noopener noreferrer">行情</a>
            </td>
          </tr>
        `;
      })
      .join("");
  }

  function renderCheckReport(r) {
    state.lastCheck = r;
    const el = $("check-report");
    const overallMap = {
      healthy: `<span class="badge badge-buy">一切正常</span>`,
      warning: `<span class="badge badge-burn">存在告警</span>`,
      unhealthy: `<span class="badge badge-sell">存在异常</span>`,
    };
    const wsDesc = !r.ws_enabled
      ? "HTTP 轮询模式"
      : r.ws_connected
        ? `已连接${r.ws_last_message_age_secs !== null ? ` (${r.ws_last_message_age_secs}s 前活跃)` : ""}`
        : `已断开 ${r.ws_disconnected_secs}s`;
    const tgDesc = r.telegram_ok
      ? `@${r.telegram_bot_username || "Bot"} (${r.telegram_latency_ms} ms)`
      : `异常：${r.telegram_error || "unknown"}`;
    const whDesc = r.telegram_webhook_url
      ? `冲突：${r.telegram_webhook_url}`
      : "无冲突";

    const issuesHtml =
      r.issues && r.issues.length
        ? `<div class="issue-box"><strong>排查建议：</strong><ul>${r.issues.map((i) => `<li>${escapeHtml(i)}</li>`).join("")}</ul></div>`
        : "";

    el.innerHTML = `
      <div class="check-row"><span class="check-key">综合结论</span><span class="check-val">${overallMap[r.overall_status] || overallMap.unhealthy} <span class="mono" style="margin-left:6px;color:var(--text-muted);">${r.total_check_ms} ms</span></span></div>
      <div class="check-row"><span class="check-key">数据库</span><span class="check-val mono">${r.db_ok ? `正常 (${escapeHtml(r.db_backend)}, ${r.db_latency_ms} ms)` : `异常：${escapeHtml(r.db_error)}`}</span></div>
      <div class="check-row"><span class="check-key">BSC HTTP RPC</span><span class="check-val mono">${r.rpc_ok ? `Chain ${r.rpc_chain_id} · #${formatInt(r.rpc_latest_block)} (${r.rpc_latency_ms} ms)` : `异常：${escapeHtml(r.rpc_error)}`}</span></div>
      <div class="check-row"><span class="check-key">WebSocket</span><span class="check-val mono">${escapeHtml(wsDesc)}</span></div>
      <div class="check-row"><span class="check-key">Telegram API</span><span class="check-val mono">${escapeHtml(tgDesc)}</span></div>
      <div class="check-row"><span class="check-key">Webhook 状态</span><span class="check-val mono">${escapeHtml(whDesc)}</span></div>
      <div class="check-row"><span class="check-key">合约读取</span><span class="check-val mono">${escapeHtml(r.token_summary)}</span></div>
      <div class="check-row"><span class="check-key">通知队列</span><span class="check-val mono">待发 ${r.queue_pending} / 已发 ${formatInt(r.queue_sent)} / 死信 ${r.queue_dead_letter}</span></div>
      ${issuesHtml}
    `;
  }

  async function refreshAll(silent = false) {
    const limit = Number($("filter-limit").value) || 50;
    try {
      const [overview, tokens, transfers] = await Promise.all([
        apiFetch("/api/overview"),
        apiFetch("/api/tokens"),
        apiFetch(`/api/transfers?limit=${limit}`),
      ]);
      renderTokens(tokens);
      renderOverview(overview);
      state.transfers = transfers;
      renderTransfers();
    } catch (e) {
      if (!silent) toast(`刷新数据失败：${e.message}`, "err");
    }
  }

  async function runActiveDiagnostics() {
    const btn1 = $("btn-run-check");
    const btn2 = $("btn-panel-check");
    btn1.disabled = true;
    btn2.disabled = true;
    btn1.textContent = "检测中...";
    try {
      const resp = await fetch("/api/check");
      const data = await resp.json();
      renderCheckReport(data);
      toast(
        data.overall_status === "healthy"
          ? "全链路实时检测通过：一切正常"
          : `检测完成（${data.overall_status}），请查看检测面板详情`,
        data.overall_status === "healthy" ? "ok" : "warn"
      );
    } catch (e) {
      toast(`实时检测请求失败：${e.message}`, "err");
    } finally {
      btn1.disabled = false;
      btn2.disabled = false;
      btn1.textContent = "全链路检测";
    }
  }

  async function togglePause() {
    if (!ensureUnlocked()) return;
    const endpoint = state.paused ? "/api/control/resume" : "/api/control/pause";
    try {
      await apiFetch(endpoint, { method: "POST" });
      toast(state.paused ? "已恢复转账提醒通知" : "已暂停转账提醒通知", "ok");
      await refreshAll(true);
    } catch (e) {
      handleControlError(e);
    }
  }

  async function saveGlobalMin(amount) {
    if (!ensureUnlocked()) return;
    try {
      const res = await apiFetch("/api/control/min", {
        method: "POST",
        body: JSON.stringify({ amount: String(amount).trim() }),
      });
      toast(`已更新全局最低提醒数量为 ${res.min_transfer_amount}`, "ok");
      await refreshAll(true);
    } catch (e) {
      handleControlError(e);
    }
  }

  async function addToken(address) {
    if (!ensureUnlocked()) return;
    const addr = address.trim();
    if (!addr) {
      toast("请输入 BSC ERC-20 合约地址", "warn");
      return;
    }
    const btn = $("btn-add-token");
    btn.disabled = true;
    btn.textContent = "读取中...";
    try {
      const tok = await apiFetch("/api/control/tokens", {
        method: "POST",
        body: JSON.stringify({ address: addr }),
      });
      $("input-add-token").value = "";
      toast(`已启用监控：${tok.symbol} (${tok.name})，WS 订阅已热更新`, "ok");
      await refreshAll(true);
    } catch (e) {
      handleControlError(e);
    } finally {
      btn.disabled = false;
      btn.textContent = "添加";
    }
  }

  async function removeToken(addr) {
    if (!ensureUnlocked()) return;
    try {
      await apiFetch(`/api/control/tokens/${encodeURIComponent(addr)}`, {
        method: "DELETE",
      });
      toast(`已停止监控代币 ${shortAddr(addr)}`, "ok");
      await refreshAll(true);
    } catch (e) {
      handleControlError(e);
    }
  }

  async function sendTestAlert() {
    if (!ensureUnlocked()) return;
    const btn = $("btn-send-test");
    btn.disabled = true;
    btn.textContent = "发送中...";
    try {
      const res = await apiFetch("/api/control/test", { method: "POST" });
      toast(`模拟测试通知已发送至 Telegram (msg_id=${res.message_id || "-"})`, "ok");
    } catch (e) {
      handleControlError(e);
    } finally {
      btn.disabled = false;
      btn.textContent = "发送测试提醒";
    }
  }

  function handleControlError(e) {
    if (e && e.status === 401) {
      state.unlocked = false;
      localStorage.removeItem(STORAGE_KEY);
      state.adminToken = "";
      updateAuthUI();
      openAuthModal();
    }
    toast(e.message || "操作失败", "err");
  }

  function startAutoRefresh() {
    if (state.refreshTimer) clearInterval(state.refreshTimer);
    if (state.autoRefresh) {
      state.refreshTimer = setInterval(() => refreshAll(true), 5000);
    }
  }

  function bindEvents() {
    $("btn-refresh").addEventListener("click", () => refreshAll(false));
    $("btn-auto-refresh").addEventListener("click", () => {
      state.autoRefresh = !state.autoRefresh;
      $("btn-auto-refresh").textContent = `自动刷新：${state.autoRefresh ? "开" : "关"}`;
      startAutoRefresh();
    });
    $("btn-run-check").addEventListener("click", runActiveDiagnostics);
    $("btn-panel-check").addEventListener("click", runActiveDiagnostics);

    $("btn-auth").addEventListener("click", () => {
      if (state.unlocked) {
        state.unlocked = false;
        state.adminToken = "";
        localStorage.removeItem(STORAGE_KEY);
        updateAuthUI();
        toast("已锁定网页控制权限", "ok");
      } else {
        openAuthModal();
      }
    });
    $("btn-banner-unlock").addEventListener("click", openAuthModal);
    $("btn-modal-cancel").addEventListener("click", closeAuthModal);
    $("btn-modal-submit").addEventListener("click", submitAdminToken);
    $("input-admin-token").addEventListener("keydown", (e) => {
      if (e.key === "Enter") submitAdminToken();
    });
    $("auth-modal").addEventListener("click", (e) => {
      if (e.target === $("auth-modal")) closeAuthModal();
    });

    $("btn-toggle-pause").addEventListener("click", togglePause);
    $("btn-send-test").addEventListener("click", sendTestAlert);
    $("btn-save-min").addEventListener("click", () =>
      saveGlobalMin($("input-min-amount").value)
    );
    document.querySelectorAll(".preset-min").forEach((btn) => {
      btn.addEventListener("click", () => saveGlobalMin(btn.dataset.min));
    });

    $("btn-add-token").addEventListener("click", () =>
      addToken($("input-add-token").value)
    );
    $("input-add-token").addEventListener("keydown", (e) => {
      if (e.key === "Enter") addToken($("input-add-token").value);
    });

    // Filters
    $("filter-search").addEventListener("input", renderTransfers);
    $("filter-token").addEventListener("change", renderTransfers);
    $("filter-type").addEventListener("change", renderTransfers);
    $("filter-limit").addEventListener("change", () => refreshAll(true));

    // Delegated click handlers for dynamic copy/token buttons
    document.addEventListener("click", async (e) => {
      const copyBtn = e.target.closest("[data-copy]");
      if (copyBtn) {
        copyText(copyBtn.dataset.copy, copyBtn.dataset.label || "内容");
        return;
      }
      const actBtn = e.target.closest("[data-action]");
      if (!actBtn) return;
      const action = actBtn.dataset.action;
      const addr = actBtn.dataset.addr;
      if (action === "remove-token") {
        await removeToken(addr);
      } else if (action === "enable-token") {
        await addToken(addr);
      } else if (action === "token-min") {
        if (!ensureUnlocked()) return;
        const sym = actBtn.dataset.sym || "Token";
        const cur = actBtn.dataset.cur || "0";
        const val = window.prompt(
          `设置 ${sym} 单独最低提醒数量（输入 0 表示恢复跟随全局阈值）：`,
          cur
        );
        if (val === null) return;
        try {
          await apiFetch("/api/control/min", {
            method: "POST",
            body: JSON.stringify({ amount: val.trim(), token_address: addr }),
          });
          toast(`已更新 ${sym} 的单独最低提醒数量`, "ok");
          await refreshAll(true);
        } catch (err) {
          handleControlError(err);
        }
      }
    });
  }

  async function init() {
    bindEvents();
    await refreshAll(true);
    await verifyStoredToken();
    startAutoRefresh();
  }

  init();
})();
