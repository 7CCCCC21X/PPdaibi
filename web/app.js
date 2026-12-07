(() => {
  "use strict";

  const STORAGE_KEY = "bsc_monitor_web_admin_token";
  const ALL_TYPES = ["buy", "sell", "transfer", "mint", "burn", "unknown"];

  const state = {
    adminToken: localStorage.getItem(STORAGE_KEY) || "",
    authConfigured: false,
    unlocked: false,
    paused: false,
    autoRefresh: true,
    soundEnabled: false,
    activeView: "feed",
    refreshTimer: null,
    overview: null,
    tokens: [],
    transfers: [],
    addresses: [],
    addressFilter: "all",
    addressFormMode: "label",
    modalAddressTarget: null,
    modalAddressMode: "label",
    summaryHours: 24,
    summary: null,
    notifyTypesDirty: false,
    deadLetters: [],
    seenTransferKeys: new Set(),
    initializedFeed: false,
    tokenMinTarget: null,
    audioCtx: null,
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
    if (d > 0) return `${d}天 ${h}时`;
    if (h > 0) return `${h}时 ${m}分`;
    if (m > 0) return `${m}分 ${rem}秒`;
    return `${rem}秒`;
  }

  function formatRelativeTime(epochSecs) {
    if (!epochSecs) return "";
    const diff = Math.max(0, Math.floor(Date.now() / 1000) - Number(epochSecs));
    if (diff < 60) return `${diff}秒前`;
    if (diff < 3600) return `${Math.floor(diff / 60)}分钟前`;
    if (diff < 86400) return `${Math.floor(diff / 3600)}小时前`;
    return `${Math.floor(diff / 86400)}天前`;
  }

  function shortAddr(addr) {
    if (!addr || addr.length < 14) return addr || "";
    return `${addr.slice(0, 6)}...${addr.slice(-4)}`;
  }

  function playChime(isPriority) {
    if (!state.soundEnabled) return;
    try {
      const Ctx = window.AudioContext || window.webkitAudioContext;
      if (!Ctx) return;
      if (!state.audioCtx) state.audioCtx = new Ctx();
      const ctx = state.audioCtx;
      if (ctx.state === "suspended") ctx.resume();

      const now = ctx.currentTime;
      const osc = ctx.createOscillator();
      const gain = ctx.createGain();
      osc.type = "sine";
      osc.frequency.setValueAtTime(isPriority ? 880 : 660, now);
      if (isPriority) {
        osc.frequency.setValueAtTime(1100, now + 0.09);
      }
      gain.gain.setValueAtTime(0.06, now);
      gain.gain.exponentialRampToValueAtTime(0.0008, now + (isPriority ? 0.28 : 0.16));
      osc.connect(gain);
      gain.connect(ctx.destination);
      osc.start(now);
      osc.stop(now + (isPriority ? 0.3 : 0.18));
    } catch {
      // Audio playback blocked before user gesture
    }
  }

  function toast(message, kind = "ok") {
    const container = $("toast-container");
    const el = document.createElement("div");
    el.className = `toast ${kind}`;
    el.textContent = message;
    container.appendChild(el);
    setTimeout(() => el.remove(), 4200);
  }

  async function copyText(text, label = "内容") {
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

  function switchView(view) {
    state.activeView = view;
    document.querySelectorAll(".nav-item").forEach((btn) => {
      const active = btn.dataset.view === view;
      btn.classList.toggle("active", active);
      btn.setAttribute("aria-selected", String(active));
    });
    document.querySelectorAll(".view-section").forEach((sec) => {
      sec.classList.toggle("active", sec.id === `view-${view}`);
    });
    if (view === "analytics") {
      loadSummary();
    } else if (view === "addresses") {
      loadAddresses();
    } else if (view === "health") {
      loadDeadLetters();
      runActiveDiagnostics(true);
    }
  }

  function updateAuthUI() {
    const btnAuth = $("btn-auth");
    const badge = $("control-lock-badge");
    const notice = $("auth-notice");
    const noticeText = $("auth-notice-text");
    const bannerBtn = $("btn-banner-unlock");

    if (!state.authConfigured) {
      btnAuth.textContent = "未配置控制密码";
      btnAuth.className = "btn btn-sm rail-auth-btn";
      badge.textContent = "只读模式";
      badge.className = "badge badge-unknown";
      notice.style.display = "flex";
      noticeText.textContent =
        "请在 Railway Variables 添加 WEB_ADMIN_TOKEN 环境变量后即可启用网页端控制操作";
      bannerBtn.style.display = "none";
      return;
    }

    if (state.unlocked) {
      btnAuth.textContent = "已解锁（点击锁定）";
      btnAuth.className = "btn btn-success btn-sm rail-auth-btn";
      badge.textContent = "管理员已解锁";
      badge.className = "badge badge-buy";
      notice.style.display = "none";
    } else {
      btnAuth.textContent = "解锁控制权限";
      btnAuth.className = "btn btn-primary btn-sm rail-auth-btn";
      badge.textContent = "控制已锁定";
      badge.className = "badge badge-burn";
      notice.style.display = "flex";
      noticeText.textContent =
        "当前处于只读保护模式，解锁后可控制开关、阈值、地址簿、历史回溯与队列重发";
      bannerBtn.style.display = "inline-flex";
    }
  }

  function openAuthModal() {
    if (!state.authConfigured) {
      toast("请先在 Railway Variables 中添加 WEB_ADMIN_TOKEN 后重新部署", "warn");
      return;
    }
    $("input-admin-token").value = "";
    $("auth-modal").classList.add("open");
    setTimeout(() => $("input-admin-token").focus(), 40);
  }

  function closeAllOverlays() {
    $("auth-modal").classList.remove("open");
    $("token-min-modal").classList.remove("open");
    $("address-modal").classList.remove("open");
    $("transfer-drawer").classList.remove("open");
  }

  function ensureUnlocked() {
    if (!state.authConfigured) {
      toast("未配置 WEB_ADMIN_TOKEN，无法在网页端执行写入操作", "warn");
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
      closeAllOverlays();
      updateAuthUI();
      toast("控制权限已解锁", "ok");
    } catch (e) {
      state.adminToken = prev;
      toast(e.message || "密码验证失败", "err");
    }
  }

  function renderDistribution(breakdown) {
    const items = [
      { key: "buy", label: "买入", count: breakdown.buy || 0, color: "var(--ok)" },
      { key: "sell", label: "卖出", count: breakdown.sell || 0, color: "var(--err)" },
      { key: "transfer", label: "普通转账", count: breakdown.transfer || 0, color: "var(--info)" },
      { key: "mint", label: "铸造", count: breakdown.mint || 0, color: "var(--accent-gold)" },
      { key: "burn", label: "销毁", count: breakdown.burn || 0, color: "var(--warn)" },
      { key: "unknown", label: "未知", count: breakdown.unknown || 0, color: "#475569" },
    ];
    const total = items.reduce((sum, x) => sum + x.count, 0);

    $("dist-track").innerHTML =
      total > 0
        ? items
            .filter((x) => x.count > 0)
            .map(
              (x) =>
                `<div class="dist-seg ${x.key}" style="width:${((x.count / total) * 100).toFixed(2)}%" title="${x.label}: ${x.count}"></div>`
            )
            .join("")
        : `<div class="dist-seg unknown" style="width:100%;opacity:0.25;"></div>`;

    $("dist-legend").innerHTML = items
      .map(
        (x) =>
          `<span class="dist-legend-item"><span class="dist-swatch" style="background:${x.color};"></span>${x.label} <strong>${formatInt(x.count)}</strong></span>`
      )
      .join("");
  }

  function syncNotifyTypeChips(typesList) {
    const enabled = new Set(Array.isArray(typesList) ? typesList : ALL_TYPES);
    document.querySelectorAll("#notify-type-chips .type-chip").forEach((chip) => {
      chip.classList.toggle("active", enabled.has(chip.dataset.notifyType));
    });
  }

  function renderOverview(data) {
    state.overview = data;
    state.authConfigured = Boolean(data.auth_configured);
    state.paused = Boolean(data.paused);

    // Rail live status
    const dot = $("ws-dot");
    const wsLabel = $("ws-label");
    if (!data.telemetry.ws_enabled) {
      dot.className = "status-dot warn";
      wsLabel.textContent = "HTTP 轮询模式";
    } else if (data.telemetry.ws_connected) {
      dot.className = "status-dot ok";
      wsLabel.textContent = "WS 实时监听正常";
    } else {
      dot.className = "status-dot err";
      wsLabel.textContent = `WS 断开 ${data.telemetry.ws_disconnected_secs}s`;
    }
    $("uptime-text").textContent = formatDuration(data.uptime_secs);
    $("rail-db-text").textContent = data.db_ok
      ? `${data.db_backend.toUpperCase()} 正常`
      : "异常";

    // Nav pills
    $("nav-badge-today").textContent = formatInt(data.stats.today_events);
    const addrCounts = data.address_rule_counts || { total: 0, watched: 0, ignored: 0 };
    $("nav-badge-addresses").textContent = formatInt(addrCounts.total);

    const deadPill = $("nav-badge-dead");
    if (data.stats.queue.dead_letter > 0) {
      deadPill.style.display = "inline-block";
      deadPill.className = "nav-pill alert mono";
      deadPill.textContent = `${data.stats.queue.dead_letter} 失败`;
    } else {
      deadPill.style.display = "none";
    }

    // KPIs
    const healthyRpc = (data.http_nodes || []).filter((n) => n.healthy).length;
    const totalRpc = (data.http_nodes || []).length;
    $("kpi-latest-block").textContent = formatInt(data.telemetry.latest_chain_block);
    $("kpi-processed-block").textContent = formatInt(data.telemetry.last_processed_block);
    $("kpi-lag").textContent = `落后 ${formatInt(data.telemetry.block_lag)} 块`;
    $("kpi-rpc-ratio").textContent = `RPC ${healthyRpc}/${totalRpc}`;

    $("kpi-today-events").textContent = formatInt(data.stats.today_events);
    $("kpi-total-events").textContent = formatInt(data.stats.total_events);
    $("kpi-backfill-events").textContent = formatInt(data.stats.http_backfill_events);
    $("kpi-whales").textContent = `大额 ${formatInt(data.stats.whale_events)}`;

    $("kpi-notify-state").textContent = data.paused ? "已暂停" : "监听提醒中";
    $("kpi-notify-state").style.color = data.paused ? "var(--warn)" : "var(--ok)";
    $("kpi-min-amount").textContent = data.min_transfer_amount || "0";

    $("kpi-queue-sent").textContent = formatInt(data.stats.notifications_sent);
    $("kpi-queue-pending").textContent = formatInt(data.stats.queue.pending);
    $("kpi-queue-dead").textContent = formatInt(data.stats.queue.dead_letter);
    $("kpi-reorgs").textContent = `重组 ${formatInt(data.stats.reorged_events)}`;

    // Control pause button
    const pauseBtn = $("btn-toggle-pause");
    const pauseDesc = $("pause-desc");
    if (data.paused) {
      pauseBtn.textContent = "恢复通知";
      pauseBtn.className = "btn btn-success";
      pauseDesc.textContent = "当前已暂停 Telegram 推送，后台仍在持续同步链上区块与记录数据";
    } else {
      pauseBtn.textContent = "暂停通知";
      pauseBtn.className = "btn btn-danger";
      pauseDesc.textContent = "当前已开启，链上捕获符合条件的转账后立即推送";
    }

    const minInput = $("input-min-amount");
    if (document.activeElement !== minInput) {
      minInput.value = data.min_transfer_amount || "0";
    }

    const whaleUsdInput = $("input-whale-usd");
    if (document.activeElement !== whaleUsdInput) {
      whaleUsdInput.value = data.whale_threshold_usd || "0";
    }
    const whaleAmtInput = $("input-whale-amount");
    if (document.activeElement !== whaleAmtInput) {
      whaleAmtInput.value = data.whale_threshold_amount || "0";
    }

    const whaleBadge = $("whale-channel-badge");
    if (data.whale_chat_configured) {
      whaleBadge.textContent = "独立大额群已启用";
      whaleBadge.className = "badge badge-buy";
    } else {
      whaleBadge.textContent = "主群推送";
      whaleBadge.className = "badge badge-unknown";
    }

    if (!state.notifyTypesDirty && Array.isArray(data.notify_types)) {
      syncNotifyTypeChips(data.notify_types);
    }

    const reportInput = $("input-report-hours");
    if (document.activeElement !== reportInput) {
      const hrs = Array.isArray(data.daily_report_hours) ? data.daily_report_hours : [];
      reportInput.value = hrs.length
        ? hrs.map((h) => String(h).padStart(2, "0")).join(",")
        : "";
    }

    renderDistribution(data.stats.type_breakdown || {});

    // RPC Nodes list
    const nodesEl = $("rpc-nodes-list");
    if (!data.http_nodes || !data.http_nodes.length) {
      nodesEl.innerHTML = `<div class="empty-state" style="padding:16px;">未配置 HTTP RPC 节点</div>`;
    } else {
      nodesEl.innerHTML = data.http_nodes
        .map((n) => {
          const dotCls = n.healthy ? "ok" : "err";
          const lat =
            n.last_latency_ms !== null && n.last_latency_ms !== undefined
              ? `${n.last_latency_ms} ms`
              : "待探测";
          const errHtml = n.last_error
            ? `<div style="color:#fda4af;font-size:11.5px;margin-top:3px;">${escapeHtml(n.last_error)}</div>`
            : "";
          return `
            <div class="node-row">
              <div>
                <div class="mono" style="display:flex;align-items:center;gap:8px;">
                  <span class="status-dot ${dotCls}"></span>
                  <span>${escapeHtml(n.url)}</span>
                </div>
                ${errHtml}
              </div>
              <span class="badge ${n.healthy ? "badge-buy" : "badge-sell"} mono">${escapeHtml(lat)}</span>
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
    $("nav-badge-tokens").textContent = String(enabledCount);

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

    const gridEl = $("token-grid");
    if (!tokens.length) {
      gridEl.innerHTML = `<div class="empty-state">尚未添加监控代币，请在上方输入 BSC 合约地址添加</div>`;
      return;
    }

    gridEl.innerHTML = tokens
      .map((t) => {
        const badge = t.enabled
          ? `<span class="badge badge-buy">监控中</span>`
          : `<span class="badge badge-unknown">已停用</span>`;
        const priceStr = t.price_usd ? `$${escapeHtml(t.price_usd)}` : "暂无行情";
        const minStr = t.min_transfer_amount
          ? escapeHtml(t.min_transfer_amount)
          : "跟随全局";
        const toggleBtn = t.enabled
          ? `<button class="btn btn-sm btn-danger" type="button" data-action="remove-token" data-addr="${escapeHtml(t.checksum_address)}">停止监控</button>`
          : `<button class="btn btn-sm btn-success" type="button" data-action="enable-token" data-addr="${escapeHtml(t.checksum_address)}">重新启用</button>`;
        const backfillBtn = t.enabled
          ? `<button class="btn btn-sm" type="button" data-action="backfill-token" data-addr="${escapeHtml(t.checksum_address)}" data-sym="${escapeHtml(t.symbol)}">回溯 500 块</button>`
          : "";
        return `
          <article class="token-card ${t.enabled ? "" : "disabled"}">
            <div class="token-head">
              <div>
                <div class="token-sym">${escapeHtml(t.symbol)}</div>
                <div class="token-name">${escapeHtml(t.name)}</div>
              </div>
              ${badge}
            </div>
            <div class="token-addr-box mono">
              <span>${escapeHtml(t.checksum_address)}</span>
              <button class="copy-chip" type="button" data-copy="${escapeHtml(t.checksum_address)}" data-label="合约地址">复制</button>
            </div>
            <div class="token-stats mono">
              <div>参考价格<strong>${priceStr}</strong></div>
              <div>已捕获笔数<strong>${formatInt(t.event_count)} 笔</strong></div>
              <div>代币精度<strong>${t.decimals} decimals</strong></div>
              <div>最低阈值<strong>${minStr}</strong></div>
            </div>
            <div class="token-footer">
              ${toggleBtn}
              <button class="btn btn-sm" type="button" data-action="token-min" data-addr="${escapeHtml(t.checksum_address)}" data-sym="${escapeHtml(t.symbol)}" data-cur="${escapeHtml(t.min_transfer_amount || "0")}">设单独阈值</button>
              ${backfillBtn}
              <a class="btn btn-sm btn-ghost" href="https://bscscan.com/token/${escapeHtml(t.checksum_address)}" target="_blank" rel="noopener noreferrer">BscScan</a>
              <a class="btn btn-sm btn-ghost" href="https://dexscreener.com/bsc/${escapeHtml(t.checksum_address)}" target="_blank" rel="noopener noreferrer">行情</a>
            </div>
          </article>
        `;
      })
      .join("");
  }

  function getFilteredTransfers() {
    const search = $("filter-search").value.trim().toLowerCase();
    const tokenFilter = $("filter-token").value.toLowerCase();
    const typeFilter = $("filter-type").value;
    return state.transfers.filter((r) => {
      if (tokenFilter && r.token_address.toLowerCase() !== tokenFilter) return false;
      if (typeFilter && r.transfer_type !== typeFilter) return false;
      if (search) {
        const hay = `${r.tx_hash} ${r.from_address} ${r.to_address} ${r.from_label || ""} ${r.to_label || ""} ${r.token_symbol}`.toLowerCase();
        if (!hay.includes(search)) return false;
      }
      return true;
    });
  }

  function renderTransfers(newKeys = new Set()) {
    const tbody = $("transfers-tbody");
    const filtered = getFilteredTransfers();

    $("transfers-meta").textContent = `当前显示 ${filtered.length} / ${state.transfers.length} 笔 · 点击任意行查看完整余额、快捷打标签或加入重点盯盘`;

    if (!filtered.length) {
      tbody.innerHTML = `<tr><td colspan="6" class="empty-state">暂无符合筛选条件的链上转账记录</td></tr>`;
      return;
    }

    tbody.innerHTML = filtered
      .map((r) => {
        const key = `${r.tx_hash}:${r.log_index}`;
        const flashCls = newKeys.has(key) ? "is-new" : "";
        const typeCls = `badge-${escapeHtml(r.transfer_type || "unknown")}`;
        const watchedHtml = r.is_watched ? `<span class="badge badge-watched">重点</span>` : "";
        const whaleHtml = r.is_whale ? `<span class="badge badge-whale">大额</span>` : "";
        const fromLabelHtml = r.from_label
          ? `<span class="label-chip" title="${escapeHtml(r.from_label)}">${escapeHtml(r.from_label)}</span>`
          : "";
        const toLabelHtml = r.to_label
          ? `<span class="label-chip" title="${escapeHtml(r.to_label)}">${escapeHtml(r.to_label)}</span>`
          : "";
        const usdHtml = r.usd_formatted
          ? `<span class="amount-sub mono">${escapeHtml(r.usd_formatted)}</span>`
          : "";
        const rel = formatRelativeTime(r.block_timestamp);
        const srcTag = r.source === "http_backfill" ? "补查" : "实时";
        return `
          <tr class="${flashCls}" data-tx-key="${escapeHtml(key)}">
            <td class="mono" style="white-space:nowrap;">
              <div>${escapeHtml(r.time_beijing)}</div>
              <div style="font-size:11px;color:var(--text-muted);">${escapeHtml(rel)} · ${srcTag}${r.filtered_out ? " · 已过滤" : ""}</div>
            </td>
            <td>
              <span class="badge ${typeCls}">${escapeHtml(r.transfer_type_zh)}</span>${watchedHtml}${whaleHtml}
            </td>
            <td class="amount-main mono">
              ${escapeHtml(r.amount_formatted)} ${escapeHtml(r.token_symbol)}
              ${usdHtml}
            </td>
            <td>
              <div class="addr-stack mono">
                <div class="addr-row">
                  <span class="addr-tag">出</span>
                  ${fromLabelHtml}
                  <a href="https://bscscan.com/address/${escapeHtml(r.from_address)}" target="_blank" rel="noopener noreferrer" data-stop-drawer="1" title="${escapeHtml(r.from_address)}">${escapeHtml(shortAddr(r.from_address))}</a>
                  <button class="copy-chip" type="button" data-copy="${escapeHtml(r.from_address)}" data-label="转出地址" data-stop-drawer="1">复制</button>
                </div>
                <div class="addr-row">
                  <span class="addr-tag">入</span>
                  ${toLabelHtml}
                  <a href="https://bscscan.com/address/${escapeHtml(r.to_address)}" target="_blank" rel="noopener noreferrer" data-stop-drawer="1" title="${escapeHtml(r.to_address)}">${escapeHtml(shortAddr(r.to_address))}</a>
                  <button class="copy-chip" type="button" data-copy="${escapeHtml(r.to_address)}" data-label="接收地址" data-stop-drawer="1">复制</button>
                </div>
              </div>
            </td>
            <td class="mono" style="white-space:nowrap;">
              <div>#${formatInt(r.block_number)}</div>
              <div style="font-size:11px;color:var(--text-muted);">${formatInt(r.detect_latency_ms)} ms</div>
            </td>
            <td style="white-space:nowrap;">
              <a href="https://bscscan.com/tx/${escapeHtml(r.tx_hash)}" target="_blank" rel="noopener noreferrer" data-stop-drawer="1">交易</a>
              <span style="color:var(--text-muted);margin:0 4px;">·</span>
              <a href="https://dexscreener.com/bsc/${escapeHtml(r.token_address)}" target="_blank" rel="noopener noreferrer" data-stop-drawer="1">行情</a>
            </td>
          </tr>
        `;
      })
      .join("");
  }

  function openTransferDrawer(txKey) {
    const r = state.transfers.find((x) => `${x.tx_hash}:${x.log_index}` === txKey);
    if (!r) return;
    const typeCls = `badge-${escapeHtml(r.transfer_type || "unknown")}`;
    const watchedHtml = r.is_watched ? `<span class="badge badge-watched">重点钱包</span>` : "";
    const whaleHtml = r.is_whale ? `<span class="badge badge-whale">大额预警</span>` : "";
    const fromLbl = r.from_label
      ? `<span class="label-chip">${escapeHtml(r.from_label)}</span>`
      : "";
    const toLbl = r.to_label
      ? `<span class="label-chip">${escapeHtml(r.to_label)}</span>`
      : "";

    $("drawer-title").textContent = `${r.token_symbol} 转账详情`;
    $("drawer-body").innerHTML = `
      <div style="display:flex;align-items:center;justify-content:space-between;gap:10px;flex-wrap:wrap;">
        <div><span class="badge ${typeCls}">${escapeHtml(r.transfer_type_zh)}</span>${watchedHtml}${whaleHtml}</div>
        <span class="mono" style="font-size:12px;color:var(--text-muted);">${escapeHtml(r.time_beijing)} (UTC+8)</span>
      </div>

      <div class="detail-kv">
        <div class="detail-k"><span>转移数量与估值</span><span class="mono">${r.notified ? "已推送 TG" : "已过滤未推送"}</span></div>
        <div class="detail-v mono" style="font-size:18px;font-weight:600;">${escapeHtml(r.amount_formatted)} ${escapeHtml(r.token_symbol)}</div>
        ${r.usd_formatted ? `<div class="mono" style="font-size:13px;color:var(--accent-gold);margin-top:4px;">估值 ${escapeHtml(r.usd_formatted)}</div>` : ""}
      </div>

      <div class="detail-kv">
        <div class="detail-k">
          <span style="display:inline-flex;align-items:center;gap:6px;">转出地址 (From) ${fromLbl}</span>
          <button class="copy-chip" type="button" data-copy="${escapeHtml(r.from_address)}" data-label="转出地址">复制完整地址</button>
        </div>
        <div class="detail-v mono">${escapeHtml(r.from_address)}</div>
        <div style="font-size:12px;color:var(--text-secondary);margin-top:6px;">剩余余额：<span class="mono">${escapeHtml(r.from_balance || "暂不可用")}</span></div>
        <div class="drawer-quick-actions">
          <button class="btn btn-sm btn-ghost" type="button" data-action="quick-label" data-addr="${escapeHtml(r.from_address)}">打标签</button>
          <button class="btn btn-sm btn-ghost" type="button" data-action="quick-watch" data-addr="${escapeHtml(r.from_address)}">重点盯盘</button>
          <button class="btn btn-sm btn-ghost" type="button" data-action="quick-ignore" data-addr="${escapeHtml(r.from_address)}">屏蔽提醒</button>
        </div>
      </div>

      <div class="detail-kv">
        <div class="detail-k">
          <span style="display:inline-flex;align-items:center;gap:6px;">接收地址 (To) ${toLbl}</span>
          <button class="copy-chip" type="button" data-copy="${escapeHtml(r.to_address)}" data-label="接收地址">复制完整地址</button>
        </div>
        <div class="detail-v mono">${escapeHtml(r.to_address)}</div>
        <div style="font-size:12px;color:var(--text-secondary);margin-top:6px;">最新余额：<span class="mono">${escapeHtml(r.to_balance || "暂不可用")}</span></div>
        <div class="drawer-quick-actions">
          <button class="btn btn-sm btn-ghost" type="button" data-action="quick-label" data-addr="${escapeHtml(r.to_address)}">打标签</button>
          <button class="btn btn-sm btn-ghost" type="button" data-action="quick-watch" data-addr="${escapeHtml(r.to_address)}">重点盯盘</button>
          <button class="btn btn-sm btn-ghost" type="button" data-action="quick-ignore" data-addr="${escapeHtml(r.to_address)}">屏蔽提醒</button>
        </div>
      </div>

      <div class="detail-kv">
        <div class="detail-k">
          <span>交易哈希 (Tx Hash · Log #${r.log_index})</span>
          <button class="copy-chip" type="button" data-copy="${escapeHtml(r.tx_hash)}" data-label="交易哈希">复制</button>
        </div>
        <div class="detail-v mono" style="font-size:12px;">${escapeHtml(r.tx_hash)}</div>
      </div>

      <div class="detail-kv">
        <div class="detail-k"><span>链上同步指标</span></div>
        <div class="detail-v mono" style="font-size:12.5px;">
          区块高度 #${formatInt(r.block_number)} · 监控延迟 ${formatInt(r.detect_latency_ms)} ms · 来源 ${r.source === "http_backfill" ? "HTTP 补查" : "WebSocket 实时"}
        </div>
      </div>

      <div style="display:flex;flex-wrap:wrap;gap:8px;margin-top:4px;">
        <a class="btn btn-primary btn-sm" href="https://bscscan.com/tx/${escapeHtml(r.tx_hash)}" target="_blank" rel="noopener noreferrer">BscScan 交易</a>
        <a class="btn btn-sm" href="https://bscscan.com/address/${escapeHtml(r.from_address)}" target="_blank" rel="noopener noreferrer">转出地址</a>
        <a class="btn btn-sm" href="https://bscscan.com/address/${escapeHtml(r.to_address)}" target="_blank" rel="noopener noreferrer">接收地址</a>
        <a class="btn btn-sm" href="https://dexscreener.com/bsc/${escapeHtml(r.token_address)}" target="_blank" rel="noopener noreferrer">DexScreener 行情</a>
      </div>
    `;
    $("transfer-drawer").classList.add("open");
  }

  function renderRankList(containerId, items) {
    const el = $(containerId);
    if (!items || !items.length) {
      el.innerHTML = `<div class="empty-state" style="padding:20px;">该时间窗口内暂无交易记录</div>`;
      return;
    }
    el.innerHTML = items
      .map((item, idx) => {
        const lbl = item.label
          ? `<span class="label-chip">${escapeHtml(item.label)}</span>`
          : "";
        return `
          <div class="rank-row">
            <div style="display:flex;align-items:center;gap:8px;min-width:0;">
              <span class="rank-idx mono">${idx + 1}</span>
              ${lbl}
              <a class="mono" href="https://bscscan.com/address/${escapeHtml(item.address)}" target="_blank" rel="noopener noreferrer" title="${escapeHtml(item.address)}">${escapeHtml(shortAddr(item.address))}</a>
              <button class="copy-chip" type="button" data-copy="${escapeHtml(item.address)}" data-label="地址">复制</button>
            </div>
            <div class="mono" style="text-align:right;white-space:nowrap;">
              <div style="font-weight:600;color:var(--text-primary);">${escapeHtml(item.total_usd || "-")}</div>
              <div style="font-size:11px;color:var(--text-muted);">${formatInt(item.tx_count)} 笔</div>
            </div>
          </div>
        `;
      })
      .join("");
  }

  function renderSummary(s) {
    state.summary = s;
    $("summary-meta").textContent = `近 ${s.hours} 小时链上统计 · 精确 Decimal 估值聚合 · 自动关联地址簿备注标签`;
    $("sum-total-events").textContent = formatInt(s.total_events);
    $("sum-whales").textContent = `大额 ${formatInt(s.whale_count)} 笔`;
    $("sum-buy-usd").textContent = s.buy_usd_total || "$0.00";
    $("sum-buy-cnt").textContent = `${formatInt(s.buy_count)} 笔买入`;
    $("sum-sell-usd").textContent = s.sell_usd_total || "$0.00";
    $("sum-sell-cnt").textContent = `${formatInt(s.sell_count)} 笔卖出`;
    $("sum-total-usd").textContent = s.total_usd_volume || "$0.00";
    $("sum-other-cnt").textContent = `转账 ${formatInt(s.transfer_count)} · 铸造 ${formatInt(s.mint_count)} · 销毁 ${formatInt(s.burn_count)} · 未知 ${formatInt(s.unknown_count)}`;

    renderRankList("top-senders-list", s.top_senders || []);
    renderRankList("top-receivers-list", s.top_receivers || []);
  }

  async function loadSummary() {
    try {
      const s = await apiFetch(`/api/summary?hours=${state.summaryHours}`);
      renderSummary(s);
    } catch (e) {
      toast(`加载资金汇总失败：${e.message}`, "err");
    }
  }

  function setAddressFormMode(mode) {
    state.addressFormMode = mode;
    document.querySelectorAll("#addr-mode-picker .mode-btn").forEach((btn) => {
      btn.classList.toggle("active", btn.dataset.mode === mode);
    });
  }

  function setModalAddressMode(mode) {
    state.modalAddressMode = mode;
    document.querySelectorAll("#modal-addr-mode-picker .mode-btn").forEach((btn) => {
      btn.classList.toggle("active", btn.dataset.modalMode === mode);
    });
  }

  function renderAddresses() {
    const all = state.addresses || [];
    const watchedCnt = all.filter((r) => r.is_watched).length;
    const ignoredCnt = all.filter((r) => r.is_ignored).length;
    $("addr-summary-text").textContent = `共 ${all.length} 条 · 重点盯盘 ${watchedCnt} · 已屏蔽 ${ignoredCnt}`;
    $("nav-badge-addresses").textContent = String(all.length);

    const filtered = all.filter((r) => {
      if (state.addressFilter === "watched") return r.is_watched;
      if (state.addressFilter === "ignored") return r.is_ignored;
      return true;
    });

    const el = $("address-rules-list");
    if (!filtered.length) {
      el.innerHTML = `<div class="empty-state" style="padding:24px;">当前筛选下暂无地址规则</div>`;
      return;
    }

    el.innerHTML = filtered
      .map((r) => {
        const modeBadge = r.is_watched
          ? `<span class="badge badge-watched">重点盯盘</span>`
          : r.is_ignored
            ? `<span class="badge badge-sell">已屏蔽</span>`
            : `<span class="badge badge-transfer">仅备注</span>`;
        const lbl = r.label ? escapeHtml(r.label) : "未命名地址";
        return `
          <div class="rule-row">
            <div class="rule-main">
              <div class="rule-title">
                <span>${lbl}</span>
                ${modeBadge}
              </div>
              <div class="rule-addr mono">${escapeHtml(r.checksum_address)}</div>
            </div>
            <div class="inline-row">
              <button class="btn btn-sm btn-ghost" type="button" data-copy="${escapeHtml(r.checksum_address)}" data-label="地址">复制</button>
              <button class="btn btn-sm" type="button" data-action="edit-address" data-addr="${escapeHtml(r.checksum_address)}">编辑</button>
              <button class="btn btn-sm btn-danger" type="button" data-action="delete-address" data-addr="${escapeHtml(r.checksum_address)}">删除</button>
            </div>
          </div>
        `;
      })
      .join("");
  }

  async function loadAddresses() {
    try {
      const rules = await apiFetch("/api/addresses");
      state.addresses = Array.isArray(rules) ? rules : [];
      renderAddresses();
    } catch {
      // Ignore transient load error
    }
  }

  function findRuleByAddress(addr) {
    const low = String(addr || "").toLowerCase();
    return (state.addresses || []).find((r) => r.address.toLowerCase() === low) || null;
  }

  function openAddressModal(addr) {
    if (!ensureUnlocked()) return;
    const existing = findRuleByAddress(addr);
    state.modalAddressTarget = addr;
    $("addr-modal-address").textContent = addr;
    $("input-modal-addr-label").value = existing?.label || "";
    const mode = existing?.is_watched ? "watch" : existing?.is_ignored ? "ignore" : "label";
    setModalAddressMode(mode);
    $("address-modal").classList.add("open");
    setTimeout(() => $("input-modal-addr-label").focus(), 40);
  }

  async function upsertAddressRule(payload, successMsg) {
    if (!ensureUnlocked()) return false;
    try {
      await apiFetch("/api/control/addresses", {
        method: "POST",
        body: JSON.stringify(payload),
      });
      toast(successMsg || "地址规则已保存", "ok");
      await Promise.all([loadAddresses(), refreshAll(true)]);
      return true;
    } catch (e) {
      handleControlError(e);
      return false;
    }
  }

  async function deleteAddressRule(addr) {
    if (!ensureUnlocked()) return;
    try {
      await apiFetch(`/api/control/addresses/${encodeURIComponent(addr)}`, {
        method: "DELETE",
      });
      toast(`已移除地址规则 ${shortAddr(addr)}`, "ok");
      await Promise.all([loadAddresses(), refreshAll(true)]);
    } catch (e) {
      handleControlError(e);
    }
  }

  function renderCheckReport(r) {
    const badgeMap = {
      healthy: `<span class="badge badge-buy">一切正常</span>`,
      warning: `<span class="badge badge-burn">存在告警项</span>`,
      unhealthy: `<span class="badge badge-sell">存在异常</span>`,
    };
    const wsDesc = !r.ws_enabled
      ? "HTTP 轮询模式"
      : r.ws_connected
        ? `已连接${r.ws_last_message_age_secs !== null ? ` · ${r.ws_last_message_age_secs}s 前活跃` : ""}`
        : `已断开 ${r.ws_disconnected_secs}s（HTTP 补查兜底中）`;
    const tgDesc = r.telegram_ok
      ? `@${r.telegram_bot_username || "Bot"} · ${r.telegram_latency_ms} ms`
      : r.telegram_error || "连接异常";
    const whDesc = r.telegram_webhook_url
      ? `冲突：${r.telegram_webhook_url}`
      : "无 Webhook 冲突";

    const issuesHtml =
      r.issues && r.issues.length
        ? `<div class="issue-box"><strong>排查建议：</strong><ul>${r.issues.map((i) => `<li>${escapeHtml(i)}</li>`).join("")}</ul></div>`
        : "";

    $("check-report").innerHTML = `
      <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:14px;">
        <div>综合检测结果：${badgeMap[r.overall_status] || badgeMap.unhealthy}</div>
        <span class="mono" style="font-size:12px;color:var(--text-muted);">总耗时 ${r.total_check_ms} ms</span>
      </div>
      <div class="diag-grid">
        <div class="diag-tile">
          <div class="diag-tile-label"><span>数据库</span><span class="status-dot ${r.db_ok ? "ok" : "err"}"></span></div>
          <div class="diag-tile-val mono">${r.db_ok ? `${escapeHtml(r.db_backend.toUpperCase())} · ${r.db_latency_ms} ms` : escapeHtml(r.db_error || "异常")}</div>
        </div>
        <div class="diag-tile">
          <div class="diag-tile-label"><span>BSC HTTP RPC</span><span class="status-dot ${r.rpc_ok ? "ok" : "err"}"></span></div>
          <div class="diag-tile-val mono">${r.rpc_ok ? `Chain ${r.rpc_chain_id} · #${formatInt(r.rpc_latest_block)} (${r.rpc_latency_ms} ms)` : escapeHtml(r.rpc_error || "异常")}</div>
        </div>
        <div class="diag-tile">
          <div class="diag-tile-label"><span>WebSocket 通道</span><span class="status-dot ${!r.ws_enabled ? "warn" : r.ws_connected ? "ok" : "err"}"></span></div>
          <div class="diag-tile-val mono">${escapeHtml(wsDesc)}</div>
        </div>
        <div class="diag-tile">
          <div class="diag-tile-label"><span>Telegram Bot API</span><span class="status-dot ${r.telegram_ok ? "ok" : "err"}"></span></div>
          <div class="diag-tile-val mono">${escapeHtml(tgDesc)}</div>
        </div>
        <div class="diag-tile">
          <div class="diag-tile-label"><span>Webhook 冲突检测</span><span class="status-dot ${r.telegram_webhook_url ? "err" : "ok"}"></span></div>
          <div class="diag-tile-val mono">${escapeHtml(whDesc)}</div>
        </div>
        <div class="diag-tile">
          <div class="diag-tile-label"><span>监控合约读取</span><span class="status-dot ${r.token_check_ok ? "ok" : "warn"}"></span></div>
          <div class="diag-tile-val mono">${escapeHtml(r.token_summary)}</div>
        </div>
      </div>
      ${issuesHtml}
    `;
  }

  function renderDeadLetters(items) {
    state.deadLetters = items;
    const el = $("dead-letter-list");
    $("btn-retry-dead").disabled = items.length === 0;
    $("btn-clear-dead").disabled = items.length === 0;
    if (!items.length) {
      el.innerHTML = `<div class="empty-state" style="padding:20px;">当前没有发送失败的死信消息</div>`;
      return;
    }
    el.innerHTML = items
      .map(
        (d) => `
        <div class="dead-item">
          <div class="mono" style="display:flex;justify-content:space-between;gap:8px;color:var(--text-secondary);">
            <span>#${d.id} · ${escapeHtml(d.dedupe_key)}</span>
            <span>重试 ${d.attempt_count} 次 · ${escapeHtml(d.updated_at_beijing)}</span>
          </div>
          <div class="dead-err mono">${escapeHtml(d.last_error || "未知发送错误")}</div>
        </div>
      `
      )
      .join("");
  }

  async function loadDeadLetters() {
    try {
      const items = await apiFetch("/api/queue/failed");
      renderDeadLetters(items);
    } catch {
      // Ignore transient poll error
    }
  }

  async function refreshAll(silent = false) {
    const limit = Number($("filter-limit").value) || 50;
    try {
      const [overview, tokens, transfers] = await Promise.all([
        apiFetch("/api/overview"),
        apiFetch("/api/tokens"),
        apiFetch(`/api/transfers?limit=${limit}`),
      ]);

      const newKeys = new Set();
      let hasPriorityNew = false;
      if (state.initializedFeed) {
        for (const r of transfers) {
          const k = `${r.tx_hash}:${r.log_index}`;
          if (!state.seenTransferKeys.has(k)) {
            newKeys.add(k);
            if (r.is_whale || r.is_watched) hasPriorityNew = true;
          }
        }
        if (newKeys.size > 0) {
          playChime(hasPriorityNew);
        }
      }
      state.seenTransferKeys = new Set(transfers.map((r) => `${r.tx_hash}:${r.log_index}`));
      state.initializedFeed = true;

      renderTokens(tokens);
      renderOverview(overview);
      state.transfers = transfers;
      renderTransfers(newKeys);
      if (state.activeView === "analytics") {
        loadSummary();
      } else if (state.activeView === "addresses") {
        loadAddresses();
      } else if (state.activeView === "health") {
        loadDeadLetters();
      }
    } catch (e) {
      if (!silent) toast(`刷新数据失败：${e.message}`, "err");
    }
  }

  async function runActiveDiagnostics(silentToast = false) {
    const btn1 = $("btn-quick-check");
    const btn2 = $("btn-panel-check");
    btn1.disabled = true;
    btn2.disabled = true;
    btn1.textContent = "检测中...";
    try {
      const resp = await fetch("/api/check");
      const data = await resp.json();
      renderCheckReport(data);
      if (!silentToast) {
        switchView("health");
        toast(
          data.overall_status === "healthy"
            ? "全链路实时检测通过：一切正常"
            : `检测完成（${data.overall_status}），请查看排查建议`,
          data.overall_status === "healthy" ? "ok" : "warn"
        );
      }
    } catch (e) {
      if (!silentToast) toast(`实时检测失败：${e.message}`, "err");
    } finally {
      btn1.disabled = false;
      btn2.disabled = false;
      btn1.textContent = "全链路检测";
    }
  }

  function exportCsv() {
    const rows = getFilteredTransfers();
    if (!rows.length) {
      toast("当前没有可导出的转账记录", "warn");
      return;
    }
    const header = [
      "北京时间(UTC+8)",
      "代币",
      "类型",
      "数量",
      "USD估值",
      "大额标识",
      "重点盯盘",
      "转出标签",
      "转出地址",
      "接收标签",
      "接收地址",
      "区块高度",
      "监控延迟(ms)",
      "来源",
      "交易哈希",
    ];
    const esc = (v) => `"${String(v ?? "").replace(/"/g, '""')}"`;
    const lines = [
      header.map(esc).join(","),
      ...rows.map((r) =>
        [
          r.time_beijing,
          r.token_symbol,
          r.transfer_type_zh,
          r.amount_formatted,
          r.usd_formatted || "",
          r.is_whale ? "是" : "否",
          r.is_watched ? "是" : "否",
          r.from_label || "",
          r.from_address,
          r.to_label || "",
          r.to_address,
          r.block_number,
          r.detect_latency_ms,
          r.source,
          r.tx_hash,
        ]
          .map(esc)
          .join(",")
      ),
    ];
    const blob = new Blob(["\uFEFF" + lines.join("\n")], {
      type: "text/csv;charset=utf-8;",
    });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `bsc_transfers_${new Date().toISOString().slice(0, 19).replace(/[:T]/g, "-")}.csv`;
    a.click();
    URL.revokeObjectURL(url);
    toast(`已导出 ${rows.length} 条记录到 CSV`, "ok");
  }

  async function togglePause() {
    if (!ensureUnlocked()) return;
    const ep = state.paused ? "/api/control/resume" : "/api/control/pause";
    try {
      await apiFetch(ep, { method: "POST" });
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

  async function saveWhaleThresholds() {
    if (!ensureUnlocked()) return;
    const usd = $("input-whale-usd").value.trim();
    const amount = $("input-whale-amount").value.trim();
    try {
      const res = await apiFetch("/api/control/whale", {
        method: "POST",
        body: JSON.stringify({ usd: usd || "0", amount: amount || "0" }),
      });
      toast(
        `大额阈值已更新（USD: ${res.whale_threshold_usd || "关闭"} / 数量: ${res.whale_threshold_amount || "关闭"}）`,
        "ok"
      );
      await refreshAll(true);
    } catch (e) {
      handleControlError(e);
    }
  }

  async function saveNotifyTypes() {
    if (!ensureUnlocked()) return;
    const types = [...document.querySelectorAll("#notify-type-chips .type-chip.active")].map(
      (el) => el.dataset.notifyType
    );
    if (!types.length) {
      toast("至少需要保留一种推送交易类型", "warn");
      return;
    }
    try {
      const res = await apiFetch("/api/control/types", {
        method: "POST",
        body: JSON.stringify({ types }),
      });
      state.notifyTypesDirty = false;
      syncNotifyTypeChips(res.notify_types);
      toast(`已保存通知交易类型过滤（共 ${res.notify_types.length} 种）`, "ok");
      await refreshAll(true);
    } catch (e) {
      handleControlError(e);
    }
  }

  async function saveReportHours(raw) {
    if (!ensureUnlocked()) return;
    const hours = String(raw ?? "").trim();
    try {
      const res = await apiFetch("/api/control/report", {
        method: "POST",
        body: JSON.stringify({ hours: hours || "off" }),
      });
      const list = res.daily_report_hours || [];
      toast(
        list.length
          ? `定时 24h 简报已设为北京时间 ${list.map((h) => `${String(h).padStart(2, "0")}:00`).join("、")}`
          : "已关闭定时资金简报",
        "ok"
      );
      await refreshAll(true);
    } catch (e) {
      handleControlError(e);
    }
  }

  async function runBackfill(tokenAddress = null, symbol = null, blocks = 500, triggerBtn = null) {
    if (!ensureUnlocked()) return;
    const prevText = triggerBtn ? triggerBtn.textContent : "";
    if (triggerBtn) {
      triggerBtn.disabled = true;
      triggerBtn.textContent = "回溯中...";
    }
    try {
      const res = await apiFetch("/api/control/backfill", {
        method: "POST",
        body: JSON.stringify({
          blocks,
          token_address: tokenAddress || undefined,
          notify: false,
        }),
      });
      const rep = res.report;
      const scope = symbol ? `${symbol} ` : "全部代币 ";
      toast(
        `${scope}回溯完成 (#${formatInt(rep.from_block)} → #${formatInt(rep.to_block)})：扫描 ${rep.scanned_logs} 条，新增入库 ${rep.inserted_events} 笔`,
        "ok"
      );
      await refreshAll(true);
    } catch (e) {
      handleControlError(e);
    } finally {
      if (triggerBtn) {
        triggerBtn.disabled = false;
        triggerBtn.textContent = prevText;
      }
    }
  }

  async function saveTokenMin() {
    if (!ensureUnlocked() || !state.tokenMinTarget) return;
    const val = $("input-token-min").value.trim();
    try {
      await apiFetch("/api/control/min", {
        method: "POST",
        body: JSON.stringify({
          amount: val,
          token_address: state.tokenMinTarget.addr,
        }),
      });
      toast(`已更新 ${state.tokenMinTarget.sym} 单独阈值为 ${val}`, "ok");
      closeAllOverlays();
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
    btn.textContent = "链上校验中...";
    try {
      const tok = await apiFetch("/api/control/tokens", {
        method: "POST",
        body: JSON.stringify({ address: addr }),
      });
      $("input-add-token").value = "";
      toast(`已启用监控：${tok.symbol} (${tok.name})，WS 已自动热更新`, "ok");
      await refreshAll(true);
    } catch (e) {
      handleControlError(e);
    } finally {
      btn.disabled = false;
      btn.textContent = "添加监控";
    }
  }

  async function removeToken(addr) {
    if (!ensureUnlocked()) return;
    try {
      await apiFetch(`/api/control/tokens/${encodeURIComponent(addr)}`, {
        method: "DELETE",
      });
      toast(`已停止监控 ${shortAddr(addr)}`, "ok");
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
      toast(`模拟测试通知已送达 Telegram (msg_id=${res.message_id || "-"})`, "ok");
    } catch (e) {
      handleControlError(e);
    } finally {
      btn.disabled = false;
      btn.textContent = "发送测试";
    }
  }

  async function retryDeadLetters() {
    if (!ensureUnlocked()) return;
    try {
      const res = await apiFetch("/api/control/queue/retry", { method: "POST" });
      toast(`已将 ${res.retried} 条失败消息重新加入发送队列`, "ok");
      await Promise.all([refreshAll(true), loadDeadLetters()]);
    } catch (e) {
      handleControlError(e);
    }
  }

  async function clearDeadLetters() {
    if (!ensureUnlocked()) return;
    try {
      const res = await apiFetch("/api/control/queue/dead", { method: "DELETE" });
      toast(`已清空 ${res.deleted} 条死信记录`, "ok");
      await Promise.all([refreshAll(true), loadDeadLetters()]);
    } catch (e) {
      handleControlError(e);
    }
  }

  function handleControlError(e) {
    if (e && e.status === 401) {
      state.unlocked = false;
      state.adminToken = "";
      localStorage.removeItem(STORAGE_KEY);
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
    document.querySelectorAll(".nav-item").forEach((btn) => {
      btn.addEventListener("click", () => switchView(btn.dataset.view));
    });

    $("btn-refresh").addEventListener("click", () => refreshAll(false));
    $("btn-auto-refresh").addEventListener("click", () => {
      state.autoRefresh = !state.autoRefresh;
      $("btn-auto-refresh").textContent = `自动刷新：${state.autoRefresh ? "5s" : "关"}`;
      startAutoRefresh();
    });
    $("btn-sound").addEventListener("click", () => {
      state.soundEnabled = !state.soundEnabled;
      $("sound-label").textContent = `提示音：${state.soundEnabled ? "开" : "关"}`;
      if (state.soundEnabled) playChime(false);
    });

    $("btn-quick-check").addEventListener("click", () => runActiveDiagnostics(false));
    $("btn-panel-check").addEventListener("click", () => runActiveDiagnostics(false));
    $("btn-export-csv").addEventListener("click", exportCsv);
    $("btn-retry-dead").addEventListener("click", retryDeadLetters);
    $("btn-clear-dead").addEventListener("click", clearDeadLetters);

    // Analytics period toggle
    document.querySelectorAll("[data-summary-hours]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.summaryHours = Number(btn.dataset.summaryHours) || 24;
        document.querySelectorAll("[data-summary-hours]").forEach((b) => {
          b.classList.toggle("active", b === btn);
        });
        loadSummary();
      });
    });
    $("btn-refresh-summary").addEventListener("click", loadSummary);

    // Address book form & filter
    document.querySelectorAll("#addr-mode-picker .mode-btn").forEach((btn) => {
      btn.addEventListener("click", () => setAddressFormMode(btn.dataset.mode));
    });
    document.querySelectorAll("#modal-addr-mode-picker .mode-btn").forEach((btn) => {
      btn.addEventListener("click", () => setModalAddressMode(btn.dataset.modalMode));
    });
    document.querySelectorAll("[data-addr-filter]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.addressFilter = btn.dataset.addrFilter;
        document.querySelectorAll("[data-addr-filter]").forEach((b) => {
          b.classList.toggle("active", b === btn);
        });
        renderAddresses();
      });
    });

    $("btn-save-address").addEventListener("click", async () => {
      const address = $("input-addr-address").value.trim();
      const label = $("input-addr-label").value.trim();
      if (!address) {
        toast("请输入 BSC 地址", "warn");
        return;
      }
      const ok = await upsertAddressRule(
        {
          address,
          label: label || null,
          is_watched: state.addressFormMode === "watch",
          is_ignored: state.addressFormMode === "ignore",
        },
        "地址簿规则已保存"
      );
      if (ok) {
        $("input-addr-address").value = "";
        $("input-addr-label").value = "";
        setAddressFormMode("label");
      }
    });
    $("btn-reset-address-form").addEventListener("click", () => {
      $("input-addr-address").value = "";
      $("input-addr-label").value = "";
      setAddressFormMode("label");
    });

    // Address quick modal
    $("btn-addr-modal-cancel").addEventListener("click", closeAllOverlays);
    $("btn-addr-modal-save").addEventListener("click", async () => {
      if (!state.modalAddressTarget) return;
      const label = $("input-modal-addr-label").value.trim();
      const ok = await upsertAddressRule(
        {
          address: state.modalAddressTarget,
          label: label || null,
          is_watched: state.modalAddressMode === "watch",
          is_ignored: state.modalAddressMode === "ignore",
        },
        "地址规则已更新"
      );
      if (ok) closeAllOverlays();
    });
    $("input-modal-addr-label").addEventListener("keydown", (e) => {
      if (e.key === "Enter") $("btn-addr-modal-save").click();
    });

    // Auth modal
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
    $("btn-modal-cancel").addEventListener("click", closeAllOverlays);
    $("btn-modal-submit").addEventListener("click", submitAdminToken);
    $("input-admin-token").addEventListener("keydown", (e) => {
      if (e.key === "Enter") submitAdminToken();
    });

    // Token min modal
    $("btn-token-min-cancel").addEventListener("click", closeAllOverlays);
    $("btn-token-min-save").addEventListener("click", saveTokenMin);
    $("input-token-min").addEventListener("keydown", (e) => {
      if (e.key === "Enter") saveTokenMin();
    });

    $("btn-drawer-close").addEventListener("click", closeAllOverlays);
    ["auth-modal", "token-min-modal", "address-modal", "transfer-drawer"].forEach((id) => {
      $(id).addEventListener("click", (e) => {
        if (e.target === $(id)) closeAllOverlays();
      });
    });

    // Controls: pause, min, whale, types, report, backfill, tokens
    $("btn-toggle-pause").addEventListener("click", togglePause);
    $("btn-send-test").addEventListener("click", sendTestAlert);
    $("btn-save-min").addEventListener("click", () =>
      saveGlobalMin($("input-min-amount").value)
    );
    document.querySelectorAll(".preset-min").forEach((btn) => {
      btn.addEventListener("click", () => saveGlobalMin(btn.dataset.min));
    });

    $("btn-save-whale").addEventListener("click", saveWhaleThresholds);

    document.querySelectorAll("#notify-type-chips .type-chip").forEach((chip) => {
      chip.addEventListener("click", () => {
        chip.classList.toggle("active");
        state.notifyTypesDirty = true;
      });
    });
    $("btn-types-all").addEventListener("click", () => {
      syncNotifyTypeChips(ALL_TYPES);
      state.notifyTypesDirty = true;
    });
    $("btn-types-dex").addEventListener("click", () => {
      syncNotifyTypeChips(["buy", "sell"]);
      state.notifyTypesDirty = true;
    });
    $("btn-save-types").addEventListener("click", saveNotifyTypes);

    $("btn-save-report").addEventListener("click", () =>
      saveReportHours($("input-report-hours").value)
    );
    document.querySelectorAll(".preset-report").forEach((btn) => {
      btn.addEventListener("click", () => saveReportHours(btn.dataset.hours));
    });

    $("btn-backfill-all").addEventListener("click", (e) =>
      runBackfill(null, null, 500, e.currentTarget)
    );

    $("btn-add-token").addEventListener("click", () =>
      addToken($("input-add-token").value)
    );
    $("input-add-token").addEventListener("keydown", (e) => {
      if (e.key === "Enter") addToken($("input-add-token").value);
    });

    $("filter-search").addEventListener("input", () => renderTransfers());
    $("filter-token").addEventListener("change", () => renderTransfers());
    $("filter-type").addEventListener("change", () => renderTransfers());
    $("filter-limit").addEventListener("change", () => refreshAll(true));
    $("btn-clear-filters").addEventListener("click", () => {
      $("filter-search").value = "";
      $("filter-token").value = "";
      $("filter-type").value = "";
      renderTransfers();
    });

    // Global keyboard shortcuts
    document.addEventListener("keydown", (e) => {
      if (e.key === "Escape") {
        closeAllOverlays();
        return;
      }
      if (
        e.key === "/" &&
        !["INPUT", "TEXTAREA", "SELECT"].includes(document.activeElement?.tagName)
      ) {
        e.preventDefault();
        switchView("feed");
        $("filter-search").focus();
      }
    });

    // Delegated clicks for copy, token/address actions, and row detail drawer
    document.addEventListener("click", async (e) => {
      const copyBtn = e.target.closest("[data-copy]");
      if (copyBtn) {
        e.stopPropagation();
        copyText(copyBtn.dataset.copy, copyBtn.dataset.label || "内容");
        return;
      }

      const actBtn = e.target.closest("[data-action]");
      if (actBtn) {
        const action = actBtn.dataset.action;
        const addr = actBtn.dataset.addr;
        if (action === "remove-token") {
          await removeToken(addr);
        } else if (action === "enable-token") {
          await addToken(addr);
        } else if (action === "token-min") {
          if (!ensureUnlocked()) return;
          state.tokenMinTarget = { addr, sym: actBtn.dataset.sym || "Token" };
          $("token-min-title").textContent = `设置 ${state.tokenMinTarget.sym} 单独最低阈值`;
          $("input-token-min").value = actBtn.dataset.cur || "0";
          $("token-min-modal").classList.add("open");
          setTimeout(() => $("input-token-min").focus(), 40);
        } else if (action === "backfill-token") {
          await runBackfill(addr, actBtn.dataset.sym || "Token", 500, actBtn);
        } else if (action === "edit-address") {
          const rule = findRuleByAddress(addr);
          $("input-addr-address").value = rule ? rule.checksum_address : addr;
          $("input-addr-label").value = rule?.label || "";
          setAddressFormMode(
            rule?.is_watched ? "watch" : rule?.is_ignored ? "ignore" : "label"
          );
          $("input-addr-label").focus();
        } else if (action === "delete-address") {
          await deleteAddressRule(addr);
        } else if (action === "quick-label") {
          openAddressModal(addr);
        } else if (action === "quick-watch") {
          const existing = findRuleByAddress(addr);
          await upsertAddressRule(
            {
              address: addr,
              label: existing?.label || null,
              is_watched: true,
              is_ignored: false,
            },
            `已将 ${shortAddr(addr)} 加入重点盯盘`
          );
        } else if (action === "quick-ignore") {
          const existing = findRuleByAddress(addr);
          await upsertAddressRule(
            {
              address: addr,
              label: existing?.label || null,
              is_watched: false,
              is_ignored: true,
            },
            `已屏蔽 ${shortAddr(addr)} 的提醒通知`
          );
        }
        return;
      }

      if (e.target.closest("[data-stop-drawer]")) return;
      const row = e.target.closest("tr[data-tx-key]");
      if (row) {
        openTransferDrawer(row.dataset.txKey);
      }
    });
  }

  async function init() {
    bindEvents();
    await Promise.all([refreshAll(true), loadAddresses()]);
    await verifyStoredToken();
    startAutoRefresh();
  }

  init();
})();
