(() => {
  "use strict";

  const STORAGE_KEY = "bsc_monitor_web_admin_token";
  const UI_PREFS_KEY = "bsc_monitor_ui_prefs";
  const ALL_TYPES = ["buy", "sell", "transfer", "mint", "burn", "unknown"];
  const VALID_TYPES = new Set(ALL_TYPES);
  const VALID_LIMITS = new Set([30, 50, 100, 200]);
  const VALID_VIEWS = new Set(["feed", "analytics", "addresses", "control", "health"]);
  const WRITABLE_VIEWS = new Set(["addresses", "control", "health"]);
  const VALID_THEMES = ["dark", "dim", "light"];
  const VALID_REFRESH_MS = [0, 3000, 5000, 10000, 30000];
  const ETH_ADDR_RE = /^0x[a-f0-9]{40}$/i;

  const THEME_META = {
    dark: {
      short: "深色",
      full: "深邃暗黑",
      svg: `<path d="M21 12.79A9 9 0 1 1 11.21 3 7 7 0 0 0 21 12.79z"/>`,
    },
    dim: {
      short: "柔暗",
      full: "柔暗护眼",
      svg: `<circle cx="12" cy="12" r="9"/><path d="M12 3a9 9 0 0 0 0 18z" fill="currentColor" stroke="none"/>`,
    },
    light: {
      short: "浅色",
      full: "浅色日间",
      svg: `<circle cx="12" cy="12" r="4"/><line x1="12" y1="2" x2="12" y2="5"/><line x1="12" y1="19" x2="12" y2="22"/><line x1="4.93" y1="4.93" x2="7.05" y2="7.05"/><line x1="16.95" y1="16.95" x2="19.07" y2="19.07"/><line x1="2" y1="12" x2="5" y2="12"/><line x1="19" y1="12" x2="22" y2="12"/><line x1="4.93" y1="19.07" x2="7.05" y2="16.95"/><line x1="16.95" y1="7.05" x2="19.07" y2="4.93"/>`,
    },
  };

  function clampBrightness(val) {
    const n = Number(val);
    if (!Number.isFinite(n)) return 100;
    return Math.min(125, Math.max(70, Math.round(n / 5) * 5));
  }

  function defaultUiPrefs() {
    const sysPref =
      window.matchMedia && window.matchMedia("(prefers-color-scheme: light)").matches
        ? "light"
        : "dark";
    return {
      theme: sysPref,
      brightness: 100,
      density: "comfortable",
      fontSize: "md",
      refreshMs: 5000,
      lastActiveRefreshMs: 5000,
    };
  }

  function readUiPrefs() {
    const defs = defaultUiPrefs();
    try {
      const raw = localStorage.getItem(UI_PREFS_KEY);
      if (!raw) return defs;
      const p = JSON.parse(raw);
      const refreshMs = VALID_REFRESH_MS.includes(Number(p.refreshMs))
        ? Number(p.refreshMs)
        : defs.refreshMs;
      const lastActive =
        VALID_REFRESH_MS.includes(Number(p.lastActiveRefreshMs)) && Number(p.lastActiveRefreshMs) > 0
          ? Number(p.lastActiveRefreshMs)
          : refreshMs > 0
            ? refreshMs
            : 5000;
      return {
        theme: VALID_THEMES.includes(p.theme) ? p.theme : defs.theme,
        brightness: clampBrightness(p.brightness),
        density: p.density === "compact" ? "compact" : "comfortable",
        fontSize: ["sm", "md", "lg"].includes(p.fontSize) ? p.fontSize : "md",
        refreshMs,
        lastActiveRefreshMs: lastActive,
      };
    } catch {
      return defs;
    }
  }

  function saveUiPrefs(prefs) {
    try {
      localStorage.setItem(UI_PREFS_KEY, JSON.stringify(prefs));
    } catch {
      // Ignore private-mode storage restrictions
    }
  }

  function readStoredToken() {
    try {
      return sessionStorage.getItem(STORAGE_KEY) || localStorage.getItem(STORAGE_KEY) || "";
    } catch {
      return "";
    }
  }

  function saveStoredToken(token, remember) {
    try {
      sessionStorage.removeItem(STORAGE_KEY);
      localStorage.removeItem(STORAGE_KEY);
      if (remember) {
        localStorage.setItem(STORAGE_KEY, token);
      } else {
        sessionStorage.setItem(STORAGE_KEY, token);
      }
    } catch {
      // Ignore storage quota / private mode restrictions
    }
  }

  function clearStoredToken() {
    try {
      sessionStorage.removeItem(STORAGE_KEY);
      localStorage.removeItem(STORAGE_KEY);
    } catch {
      // Ignore storage errors
    }
  }

  const initialUiPrefs = readUiPrefs();

  const state = {
    adminToken: readStoredToken(),
    authConfigured: false,
    unlocked: false,
    paused: false,
    uiPrefs: initialUiPrefs,
    autoRefresh: initialUiPrefs.refreshMs > 0,
    soundEnabled: false,
    activeView: "feed",
    refreshTimer: null,
    refreshInFlight: false,
    searchDebounceTimer: null,
    transfersAbort: null,
    transfersSeq: 0,
    summaryAbort: null,
    summarySeq: 0,
    checkInFlight: false,
    overview: null,
    tokens: [],
    transfers: [],
    addresses: [],
    addressFilter: "all",
    addressFormMode: "label",
    modalAddressTarget: null,
    modalAddressMode: "label",
    summaryHours: 24,
    summaryToken: "",
    summary: null,
    feedFilters: {
      q: "",
      token: "",
      type: "",
      limit: 50,
      whaleOnly: false,
      watchedOnly: false,
      hideFiltered: false,
    },
    dirtyFields: {
      min: false,
      whaleUsd: false,
      whaleAmt: false,
      report: false,
    },
    notifyTypesDirty: false,
    deadLetters: [],
    seenTransferKeys: new Set(),
    initializedFeed: false,
    activeDrawerTxKey: null,
    activeDrawerSnapshot: "",
    tokenMinTarget: null,
    backfillTarget: { tokenAddress: null, symbol: null },
    confirmResolver: null,
    consecutivePollErrors: 0,
    lastSyncBeijing: "",
    audioCtx: null,
    suppressHashSync: false,
  };

  const $ = (id) => document.getElementById(id);

  function applyUiPrefs(persist = false) {
    const p = state.uiPrefs;
    const root = document.documentElement;
    root.dataset.theme = p.theme;
    root.dataset.density = p.density;
    root.dataset.fontsize = p.fontSize;
    root.dataset.brightnessActive = p.brightness !== 100 ? "1" : "0";
    root.style.colorScheme = p.theme === "light" ? "light" : "dark";
    root.style.setProperty("--ui-brightness", String(p.brightness / 100));

    const meta = THEME_META[p.theme] || THEME_META.dark;
    const themeIcon = $("theme-cycle-icon");
    if (themeIcon) themeIcon.innerHTML = meta.svg;
    const themeLbl = $("theme-cycle-label");
    if (themeLbl) themeLbl.textContent = meta.short;
    const themeDesc = $("display-theme-desc");
    if (themeDesc) themeDesc.textContent = meta.full;

    const brightSlider = $("range-brightness");
    if (brightSlider) brightSlider.value = String(p.brightness);
    const brightVal = $("brightness-val");
    if (brightVal) brightVal.textContent = `${p.brightness}%`;
    const dispLabel = $("display-settings-label");
    if (dispLabel) {
      dispLabel.textContent = p.brightness === 100 ? "亮度与显示" : `亮度 ${p.brightness}%`;
    }

    document.querySelectorAll("[data-set-theme]").forEach((btn) => {
      btn.classList.toggle("active", btn.dataset.setTheme === p.theme);
    });
    document.querySelectorAll("[data-brightness]").forEach((btn) => {
      btn.classList.toggle("active", Number(btn.dataset.brightness) === p.brightness);
    });
    document.querySelectorAll("[data-set-density]").forEach((btn) => {
      btn.classList.toggle("active", btn.dataset.setDensity === p.density);
    });
    document.querySelectorAll("[data-set-fontsize]").forEach((btn) => {
      btn.classList.toggle("active", btn.dataset.setFontsize === p.fontSize);
    });
    document.querySelectorAll("[data-set-refresh]").forEach((btn) => {
      btn.classList.toggle("active", Number(btn.dataset.setRefresh) === p.refreshMs);
    });

    state.autoRefresh = p.refreshMs > 0;
    const autoBtn = $("btn-auto-refresh");
    if (autoBtn) {
      autoBtn.textContent = p.refreshMs > 0 ? `自动刷新：${Math.round(p.refreshMs / 1000)}s` : "自动刷新：关";
    }

    if (persist) saveUiPrefs(p);
  }

  function positionDisplayPopover() {
    const pop = $("display-popover");
    const btn = $("btn-display-settings");
    if (!pop || !btn) return;
    if (window.innerWidth <= 640) {
      pop.style.top = "";
      pop.style.left = "";
      pop.style.right = "";
      return;
    }
    const rect = btn.getBoundingClientRect();
    const popW = pop.offsetWidth || 318;
    const popH = pop.offsetHeight || 380;
    const left = Math.max(12, Math.min(rect.right - popW, window.innerWidth - popW - 12));
    const top = Math.max(12, Math.min(rect.bottom + 8, window.innerHeight - popH - 12));
    pop.style.right = "auto";
    pop.style.left = `${Math.round(left)}px`;
    pop.style.top = `${Math.round(top)}px`;
  }

  function openDisplayPopover() {
    const pop = $("display-popover");
    const btn = $("btn-display-settings");
    if (!pop || !btn) return;
    pop.classList.add("open");
    btn.classList.add("is-active");
    btn.setAttribute("aria-expanded", "true");
    positionDisplayPopover();
  }

  function closeDisplayPopover() {
    const pop = $("display-popover");
    const btn = $("btn-display-settings");
    if (!pop || !btn) return;
    pop.classList.remove("open");
    btn.classList.remove("is-active");
    btn.setAttribute("aria-expanded", "false");
  }

  function toggleDisplayPopover() {
    const pop = $("display-popover");
    if (pop?.classList.contains("open")) {
      closeDisplayPopover();
    } else {
      openDisplayPopover();
    }
  }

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

  function formatPriceAge(ageSecs) {
    if (ageSecs === null || ageSecs === undefined) return "DexScreener";
    const s = Math.max(0, Number(ageSecs));
    if (s < 60) return `DexScreener · ${s}秒前`;
    return `DexScreener · ${Math.floor(s / 60)}分钟前`;
  }

  function shortAddr(addr) {
    if (!addr || addr.length < 14) return addr || "";
    return `${addr.slice(0, 6)}...${addr.slice(-4)}`;
  }

  const EXT_ICON_SVG = `<svg width="11" height="11" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M18 13v6a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h6"/><polyline points="15 3 21 3 21 9"/><line x1="10" y1="14" x2="21" y2="3"/></svg>`;

  function renderTokenSitePills(addr, stopDrawer = false) {
    const enc = encodeURIComponent(String(addr || ""));
    const stop = stopDrawer ? ` data-stop-drawer="1"` : "";
    return `
      <span class="site-links-row">
        <a class="site-link-pill" href="https://bscscan.com/token/${enc}" target="_blank" rel="noopener noreferrer"${stop}>BscScan</a>
        <a class="site-link-pill" href="https://dexscreener.com/bsc/${enc}" target="_blank" rel="noopener noreferrer"${stop}>DexScreener</a>
        <a class="site-link-pill" href="https://gmgn.ai/bsc/token/${enc}" target="_blank" rel="noopener noreferrer"${stop}>GMGN</a>
        <a class="site-link-pill" href="https://ave.ai/token/${enc}-bsc" target="_blank" rel="noopener noreferrer"${stop}>Ave.ai</a>
        <a class="site-link-pill" href="https://pancakeswap.finance/swap?chain=bsc&outputCurrency=${enc}" target="_blank" rel="noopener noreferrer"${stop}>Pancake</a>
      </span>
    `;
  }

  function updateBotShortcuts(username) {
    const clean = String(username || "").replace(/^@/, "").trim();
    if (!clean) return;
    const url = `https://t.me/${encodeURIComponent(clean)}`;
    const railWrap = $("rail-bot-wrap");
    const railLink = $("rail-bot-link");
    if (railWrap && railLink) {
      railWrap.style.display = "inline";
      railLink.textContent = `@${clean}`;
      railLink.href = url;
    }
    const openBtn = $("btn-open-tg-bot");
    if (openBtn) {
      openBtn.style.display = "inline-flex";
      openBtn.textContent = `打开 @${clean}`;
      openBtn.href = url;
    }
  }

  function playChime(isPriority) {
    if (!state.soundEnabled) return;
    try {
      const Ctx = window.AudioContext || window.webkitAudioContext;
      if (!Ctx) return;
      if (!state.audioCtx) state.audioCtx = new Ctx();
      const ctx = state.audioCtx;
      if (ctx.state === "suspended") {
        ctx.resume().catch(() => {});
      }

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

  const TOAST_ICONS = {
    ok: `<svg class="toast-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.1" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M22 11.08V12a10 10 0 1 1-5.93-9.14"/><polyline points="22 4 12 14.01 9 11.01"/></svg>`,
    warn: `<svg class="toast-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.1" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M10.29 3.86L1.82 18a2 2 0 0 0 1.71 3h16.94a2 2 0 0 0 1.71-3L13.71 3.86a2 2 0 0 0-3.42 0z"/><line x1="12" y1="9" x2="12" y2="13"/><line x1="12" y1="17" x2="12.01" y2="17"/></svg>`,
    err: `<svg class="toast-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.1" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><circle cx="12" cy="12" r="10"/><line x1="15" y1="9" x2="9" y2="15"/><line x1="9" y1="9" x2="15" y2="15"/></svg>`,
  };

  function toast(message, kind = "ok") {
    const container = $("toast-container");
    while (container.children.length >= 4) {
      container.firstElementChild.remove();
    }
    const el = document.createElement("div");
    el.className = `toast ${kind}`;
    el.setAttribute("role", kind === "err" ? "alert" : "status");
    el.innerHTML = `${TOAST_ICONS[kind] || TOAST_ICONS.ok}<span class="toast-msg"></span><button class="toast-close" type="button" aria-label="关闭提示"><svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><line x1="18" y1="6" x2="6" y2="18"/><line x1="6" y1="6" x2="18" y2="18"/></svg></button>`;
    el.querySelector(".toast-msg").textContent = message;

    let remaining = kind === "ok" ? 4000 : 6500;
    let startedAt = Date.now();
    let timer = null;

    const dismiss = () => {
      if (timer) clearTimeout(timer);
      el.remove();
    };
    const startTimer = () => {
      startedAt = Date.now();
      timer = setTimeout(dismiss, Math.max(800, remaining));
    };

    el.querySelector(".toast-close").addEventListener("click", dismiss);
    el.addEventListener("mouseenter", () => {
      if (timer) {
        clearTimeout(timer);
        timer = null;
        remaining = Math.max(800, remaining - (Date.now() - startedAt));
      }
    });
    el.addEventListener("mouseleave", () => {
      if (!timer && el.isConnected) startTimer();
    });

    container.appendChild(el);
    startTimer();
  }

  async function copyText(text, label = "内容", triggerEl = null) {
    let copied = false;
    try {
      if (navigator.clipboard && typeof navigator.clipboard.writeText === "function") {
        await navigator.clipboard.writeText(text);
        copied = true;
      }
    } catch {
      copied = false;
    }
    if (!copied) {
      try {
        const ta = document.createElement("textarea");
        ta.value = String(text ?? "");
        ta.setAttribute("readonly", "");
        ta.style.position = "fixed";
        ta.style.top = "-9999px";
        ta.style.opacity = "0";
        document.body.appendChild(ta);
        ta.select();
        copied = document.execCommand("copy");
        ta.remove();
      } catch {
        copied = false;
      }
    }
    if (copied) {
      if (triggerEl) {
        if (!triggerEl.dataset.origCopyText) {
          triggerEl.dataset.origCopyText = triggerEl.textContent;
        }
        if (triggerEl._copyResetTimer) clearTimeout(triggerEl._copyResetTimer);
        triggerEl.textContent = "已复制 ✓";
        triggerEl.classList.add("copied");
        triggerEl._copyResetTimer = setTimeout(() => {
          triggerEl.textContent = triggerEl.dataset.origCopyText || "复制";
          triggerEl.classList.remove("copied");
          delete triggerEl._copyResetTimer;
        }, 1400);
      }
      toast(`已复制${label}：${shortAddr(text)}`, "ok");
    } else {
      toast("复制失败，请手动选中复制", "warn");
    }
  }

  async function withButtonBusy(btn, busyText, fn) {
    if (!btn) return fn();
    if (btn.dataset.busy === "1") return;
    const prevText = btn.textContent;
    const prevDisabled = btn.disabled;
    btn.dataset.busy = "1";
    delete btn.dataset.desiredDisabled;
    btn.disabled = true;
    if (busyText) btn.textContent = busyText;
    try {
      return await fn();
    } finally {
      delete btn.dataset.busy;
      if (btn.dataset.desiredDisabled !== undefined) {
        btn.disabled = btn.dataset.desiredDisabled === "1";
        delete btn.dataset.desiredDisabled;
      } else {
        btn.disabled = prevDisabled;
      }
      if (!busyText || btn.textContent === busyText) {
        btn.textContent = prevText;
      }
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

  /* ==================== URL Hash Routing & State Persistence ==================== */

  function serializeHash() {
    const p = new URLSearchParams();
    if (state.activeView === "feed") {
      if (state.feedFilters.q) p.set("q", state.feedFilters.q);
      if (state.feedFilters.token) p.set("token", state.feedFilters.token);
      if (state.feedFilters.type) p.set("type", state.feedFilters.type);
      if (state.feedFilters.limit !== 50) p.set("limit", String(state.feedFilters.limit));
      if (state.feedFilters.whaleOnly) p.set("whale", "1");
      if (state.feedFilters.watchedOnly) p.set("watched", "1");
      if (state.feedFilters.hideFiltered) p.set("clean", "1");
    } else if (state.activeView === "analytics") {
      if (state.summaryHours !== 24) p.set("hours", String(state.summaryHours));
      if (state.summaryToken) p.set("token", state.summaryToken);
    } else if (state.activeView === "addresses") {
      if (state.addressFilter !== "all") p.set("filter", state.addressFilter);
    }
    const qs = p.toString();
    return `#${state.activeView}${qs ? `?${qs}` : ""}`;
  }

  let lastAppliedHash = null;

  function syncHash(push = false) {
    if (state.suppressHashSync) return;
    const next = serializeHash();
    lastAppliedHash = next;
    if (window.location.hash === next) return;
    try {
      if (push) {
        history.pushState(null, "", next);
      } else {
        history.replaceState(null, "", next);
      }
    } catch {
      window.location.hash = next;
    }
  }

  function applyRouteFromHash(force = false, skipInitialLoad = false) {
    const currentHash = window.location.hash || "";
    if (!force && currentHash === lastAppliedHash) return;
    lastAppliedHash = currentHash;

    const raw = currentHash.replace(/^#/, "");
    const [viewPart, queryPart] = raw.split("?");
    const view = VALID_VIEWS.has(viewPart) ? viewPart : "feed";
    const p = new URLSearchParams(queryPart || "");

    state.suppressHashSync = true;
    try {
      if (view === "feed") {
        const rawTok = (p.get("token") || "").trim().toLowerCase();
        const rawType = (p.get("type") || "").trim().toLowerCase();
        const rawLimit = Number(p.get("limit"));
        state.feedFilters.q = (p.get("q") || "").slice(0, 128);
        state.feedFilters.token = ETH_ADDR_RE.test(rawTok) ? rawTok : "";
        state.feedFilters.type = VALID_TYPES.has(rawType) ? rawType : "";
        state.feedFilters.limit = VALID_LIMITS.has(rawLimit) ? rawLimit : 50;
        state.feedFilters.whaleOnly = p.get("whale") === "1";
        state.feedFilters.watchedOnly = p.get("watched") === "1";
        state.feedFilters.hideFiltered = p.get("clean") === "1";
        syncFeedFilterControls();
      } else if (view === "analytics") {
        const rawTok = (p.get("token") || "").trim().toLowerCase();
        state.summaryHours = Number(p.get("hours")) === 1 ? 1 : 24;
        state.summaryToken = ETH_ADDR_RE.test(rawTok) ? rawTok : "";
        syncAnalyticsControls();
      } else if (view === "addresses") {
        const f = p.get("filter");
        state.addressFilter = ["all", "watched", "ignored"].includes(f) ? f : "all";
        document.querySelectorAll("[data-addr-filter]").forEach((b) => {
          b.classList.toggle("active", b.dataset.addrFilter === state.addressFilter);
        });
      }
      switchView(view, false, skipInitialLoad);
    } finally {
      state.suppressHashSync = false;
    }
  }

  function syncSearchClearButton() {
    const input = $("filter-search");
    const clearBtn = $("btn-clear-search");
    const kbdHint = $("search-kbd-hint");
    if (!input || !clearBtn) return;
    const hasVal = Boolean(input.value);
    clearBtn.hidden = !hasVal;
    if (kbdHint) kbdHint.hidden = hasVal;
  }

  function syncFeedFilterControls() {
    $("filter-search").value = state.feedFilters.q;
    syncSearchClearButton();
    if ([...$("filter-token").options].some((o) => o.value === state.feedFilters.token)) {
      $("filter-token").value = state.feedFilters.token;
    }
    $("filter-type").value = state.feedFilters.type;
    $("filter-limit").value = String(state.feedFilters.limit);

    const syncToggle = (id, active) => {
      const el = $(id);
      el.classList.toggle("active", active);
      el.setAttribute("aria-pressed", String(active));
    };
    syncToggle("toggle-whale-only", state.feedFilters.whaleOnly);
    syncToggle("toggle-watched-only", state.feedFilters.watchedOnly);
    syncToggle("toggle-hide-filtered", state.feedFilters.hideFiltered);

    const activeLabels = [];
    if (state.feedFilters.token) {
      const tok = state.tokens.find((t) => t.address.toLowerCase() === state.feedFilters.token);
      activeLabels.push(`代币:${tok ? tok.symbol : shortAddr(state.feedFilters.token)}`);
    }
    if (state.feedFilters.type) activeLabels.push(`类型:${state.feedFilters.type}`);
    if (state.feedFilters.q) activeLabels.push(`关键词:${state.feedFilters.q}`);
    if (state.feedFilters.whaleOnly) activeLabels.push("仅大额");
    if (state.feedFilters.watchedOnly) activeLabels.push("仅重点");
    if (state.feedFilters.hideFiltered) activeLabels.push("隐藏已过滤");
    $("active-filter-hint").textContent = activeLabels.length
      ? `服务端筛选已生效：${activeLabels.join(" · ")}`
      : "";

    document.querySelectorAll("#dist-legend .dist-legend-btn").forEach((btn) => {
      btn.classList.toggle("active", btn.dataset.filterType === state.feedFilters.type);
    });
  }

  function syncAnalyticsControls() {
    document.querySelectorAll("[data-summary-hours]").forEach((b) => {
      b.classList.toggle("active", Number(b.dataset.summaryHours) === state.summaryHours);
    });
    if ([...$("summary-token").options].some((o) => o.value === state.summaryToken)) {
      $("summary-token").value = state.summaryToken;
    }
  }

  function switchView(view, pushHistory = true, skipAutoFetch = false) {
    if (!VALID_VIEWS.has(view)) view = "feed";
    state.activeView = view;
    $("main-wrap").dataset.activeView = view;
    document.querySelectorAll(".nav-item").forEach((btn) => {
      const active = btn.dataset.view === view;
      btn.classList.toggle("active", active);
      btn.setAttribute("aria-selected", String(active));
    });
    document.querySelectorAll(".view-section").forEach((sec) => {
      sec.classList.toggle("active", sec.id === `view-${view}`);
    });
    updateAuthUI();
    if (pushHistory) syncHash(true);
    if (skipAutoFetch) return;

    if (view === "feed") {
      loadTransfers(false);
    } else if (view === "analytics") {
      loadSummary();
    } else if (view === "addresses") {
      loadAddresses();
    } else if (view === "health") {
      loadDeadLetters();
      runActiveDiagnostics(true, false);
    }
  }

  /* ==================== Auth & Overlays ==================== */

  function hasAnyOverlayOpen() {
    const ids = [
      "display-popover",
      "confirm-modal",
      "address-modal",
      "backfill-modal",
      "token-min-modal",
      "auth-modal",
      "transfer-drawer",
    ];
    return ids.some((id) => $(id)?.classList.contains("open"));
  }

  function setAdminTokenVisible(visible) {
    const input = $("input-admin-token");
    const btn = $("btn-toggle-token-vis");
    if (!input || !btn) return;
    input.type = visible ? "text" : "password";
    btn.setAttribute("aria-pressed", String(visible));
    btn.setAttribute("aria-label", visible ? "隐藏密码" : "显示密码");
    const eyeOpen = btn.querySelector(".eye-open");
    const eyeClosed = btn.querySelector(".eye-closed");
    if (eyeOpen) eyeOpen.hidden = visible;
    if (eyeClosed) eyeClosed.hidden = !visible;
  }

  function updateAuthUI() {
    const btnAuth = $("btn-auth");
    const badge = $("control-lock-badge");
    const notice = $("auth-notice");
    const noticeText = $("auth-notice-text");
    const bannerBtn = $("btn-banner-unlock");
    const onWritableView = WRITABLE_VIEWS.has(state.activeView);

    // Disable write forms & controls consistently when WEB_ADMIN_TOKEN is not configured
    const disableInputs = !state.authConfigured;
    [
      "input-addr-address",
      "input-addr-label",
      "btn-save-address",
      "btn-toggle-pause",
      "btn-send-test",
      "btn-backfill-all",
      "input-min-amount",
      "btn-save-min",
      "btn-save-min-all",
      "input-whale-usd",
      "input-whale-amount",
      "btn-save-whale",
      "btn-save-types",
      "input-report-hours",
      "btn-save-report",
      "input-test-chat-id",
      "input-add-token",
      "input-add-token-min",
      "btn-switch-token",
      "btn-add-token",
    ].forEach((id) => {
      const el = $(id);
      if (el && el.dataset.busy !== "1") el.disabled = disableInputs;
    });
    document.querySelectorAll(".preset-min, .preset-report").forEach((el) => {
      if (el.dataset.busy !== "1") el.disabled = disableInputs;
    });
    ["btn-retry-dead", "btn-clear-dead"].forEach((id) => {
      const el = $(id);
      if (!el) return;
      const shouldDisable = disableInputs || state.deadLetters.length === 0;
      if (el.dataset.busy === "1") {
        el.dataset.desiredDisabled = shouldDisable ? "1" : "0";
      } else {
        el.disabled = shouldDisable;
      }
    });

    if (!state.authConfigured) {
      btnAuth.textContent = "未配置控制密码";
      btnAuth.className = "btn btn-sm rail-auth-btn";
      badge.textContent = "只读模式";
      badge.className = "badge badge-unknown";
      notice.style.display = onWritableView ? "flex" : "none";
      noticeText.textContent =
        "当前为只读模式：请在 Railway Variables 添加 WEB_ADMIN_TOKEN 环境变量后即可启用网页端控制与编辑操作";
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
      notice.style.display = onWritableView ? "flex" : "none";
      noticeText.textContent =
        "当前处于只读保护模式，解锁管理员密码后方可编辑地址簿、修改阈值、回溯区块或操作死信队列";
      bannerBtn.style.display = "inline-flex";
    }
  }

  function openAuthModal() {
    if (!state.authConfigured) {
      toast("请先在 Railway Variables 中添加 WEB_ADMIN_TOKEN 后重新部署", "warn");
      return;
    }
    $("input-admin-token").value = "";
    setAdminTokenVisible(false);
    $("auth-modal").classList.add("open");
    setTimeout(() => $("input-admin-token").focus(), 40);
  }

  function closeModal(id) {
    const el = $(id);
    if (el) el.classList.remove("open");
    if (id === "auth-modal") {
      setAdminTokenVisible(false);
    }
    if (id === "confirm-modal" && state.confirmResolver) {
      const res = state.confirmResolver;
      state.confirmResolver = null;
      res(false);
    }
  }

  function closeDrawer() {
    $("transfer-drawer").classList.remove("open");
    state.activeDrawerTxKey = null;
    state.activeDrawerSnapshot = "";
  }

  function closeTopmostOverlay() {
    if ($("display-popover")?.classList.contains("open")) {
      closeDisplayPopover();
      return;
    }
    const modalIds = [
      "confirm-modal",
      "address-modal",
      "backfill-modal",
      "token-min-modal",
      "auth-modal",
    ];
    for (const id of modalIds) {
      if ($(id).classList.contains("open")) {
        closeModal(id);
        return;
      }
    }
    if ($("transfer-drawer").classList.contains("open")) {
      closeDrawer();
    }
  }

  function askConfirm({ title, desc, okText = "确认执行", danger = true }) {
    if (state.confirmResolver) {
      const prev = state.confirmResolver;
      state.confirmResolver = null;
      prev(false);
    }
    return new Promise((resolve) => {
      state.confirmResolver = resolve;
      $("confirm-title").textContent = title;
      $("confirm-desc").textContent = desc;
      const okBtn = $("btn-confirm-ok");
      okBtn.textContent = okText;
      okBtn.className = danger ? "btn btn-danger" : "btn btn-primary";
      $("confirm-modal").classList.add("open");
    });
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
    } catch (e) {
      state.unlocked = false;
      // Only wipe stored token when server explicitly rejects credentials (401/403),
      // not on transient network hiccups or server restarts.
      if (e && (e.status === 401 || e.status === 403)) {
        state.adminToken = "";
        clearStoredToken();
      }
    }
    updateAuthUI();
  }

  async function submitAdminToken() {
    const token = $("input-admin-token").value.trim();
    if (!token) {
      toast("请输入 WEB_ADMIN_TOKEN", "warn");
      return;
    }
    const remember = Boolean($("chk-remember-token")?.checked);
    await withButtonBusy($("btn-modal-submit"), "验证中...", async () => {
      const prev = state.adminToken;
      state.adminToken = token;
      try {
        await apiFetch("/api/auth/verify", { method: "POST" });
        saveStoredToken(token, remember);
        state.unlocked = true;
        closeModal("auth-modal");
        updateAuthUI();
        toast(remember ? "控制权限已解锁（本设备记住）" : "控制权限已解锁（关闭标签页后自动锁定）", "ok");
        // Immediately refresh unmasked Chat IDs & dead-letter diagnostics
        const refreshTasks = [refreshAll(true)];
        if (state.activeView === "health") {
          refreshTasks.push(loadDeadLetters(), runActiveDiagnostics(true, false));
        }
        await Promise.all(refreshTasks);
      } catch (e) {
        state.adminToken = prev;
        toast(e.message || "密码验证失败", "err");
      }
    });
  }

  /* ==================== Offline & Sync Freshness Indicator ==================== */

  function markSyncSuccess(serverTimeBeijing) {
    state.consecutivePollErrors = 0;
    const hhmmss = serverTimeBeijing
      ? serverTimeBeijing.slice(11, 19)
      : new Date().toTimeString().slice(0, 8);
    state.lastSyncBeijing = hhmmss;
    $("last-sync-text").textContent = `同步于 ${hhmmss}`;
    $("offline-banner").style.display = "none";
  }

  function markSyncError() {
    state.consecutivePollErrors += 1;
    if (state.consecutivePollErrors >= 2) {
      $("offline-since").textContent = state.lastSyncBeijing || "上次加载";
      $("offline-banner").style.display = "flex";
      $("ws-dot").className = "status-dot err";
      $("ws-label").textContent = "服务端连接中断";
    }
  }

  /* ==================== Renderers ==================== */

  function setNotifyTypesDirty(dirty) {
    state.notifyTypesDirty = dirty;
    $("types-dirty-badge").style.display = dirty ? "inline-flex" : "none";
    $("btn-reset-types").style.display = dirty ? "inline-flex" : "none";
  }

  function syncNotifyTypeChips(typesList) {
    const enabled = new Set(Array.isArray(typesList) ? typesList : ALL_TYPES);
    document.querySelectorAll("#notify-type-chips .type-chip").forEach((chip) => {
      chip.classList.toggle("active", enabled.has(chip.dataset.notifyType));
    });
  }

  function renderDistribution(breakdown) {
    const items = [
      { key: "buy", label: "买入", count: breakdown.buy || 0, color: "var(--ok)" },
      { key: "sell", label: "卖出", count: breakdown.sell || 0, color: "var(--err)" },
      { key: "transfer", label: "普通转账", count: breakdown.transfer || 0, color: "var(--info)" },
      { key: "mint", label: "铸造", count: breakdown.mint || 0, color: "var(--accent-gold)" },
      { key: "burn", label: "销毁", count: breakdown.burn || 0, color: "var(--warn)" },
      { key: "unknown", label: "未知", count: breakdown.unknown || 0, color: "var(--unknown-seg)" },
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
      .map((x) => {
        const activeCls = state.feedFilters.type === x.key ? "active" : "";
        return `<button class="dist-legend-btn ${activeCls}" type="button" data-filter-type="${x.key}"><span class="dist-swatch" style="background:${x.color};"></span>${x.label} <strong>${formatInt(x.count)}</strong></button>`;
      })
      .join("");
  }

  function syncPauseButtonState(paused) {
    const pauseBtn = $("btn-toggle-pause");
    const pauseDesc = $("pause-desc");
    if (pauseBtn && pauseBtn.dataset.busy !== "1") {
      if (paused) {
        pauseBtn.textContent = "一键恢复监控";
        pauseBtn.className = "btn btn-success";
      } else {
        pauseBtn.textContent = "一键停止监控";
        pauseBtn.className = "btn btn-danger";
      }
    }
    if (pauseDesc) {
      pauseDesc.textContent = paused
        ? "已彻底停止链上订阅、扫块与全部 Telegram 推送（含待发队列、异常告警、定时简报与重启通知），恢复前不会再发任何消息"
        : "当前已开启，链上捕获符合条件的转账后立即推送（点击右侧可一键停止全部监控并清空待发队列）";
    }
  }

  function renderOverview(data) {
    state.overview = data;
    state.authConfigured = Boolean(data.auth_configured);
    state.paused = Boolean(data.paused);

    markSyncSuccess(data.server_time_beijing);

    // Rail live status
    const dot = $("ws-dot");
    const wsLabel = $("ws-label");
    if (data.paused) {
      dot.className = "status-dot warn";
      wsLabel.textContent = "监控已手动停止（已静音）";
    } else if (!data.telemetry.ws_enabled) {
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
    const lagEl = $("kpi-lag");
    lagEl.textContent = `落后 ${formatInt(data.telemetry.block_lag)} 块`;
    lagEl.classList.toggle("warn", Number(data.telemetry.block_lag) >= 20);
    $("kpi-rpc-ratio").textContent = `RPC ${healthyRpc}/${totalRpc}`;

    $("kpi-today-events").textContent = formatInt(data.stats.today_events);
    $("kpi-total-events").textContent = formatInt(data.stats.total_events);
    $("kpi-backfill-events").textContent = formatInt(data.stats.http_backfill_events);
    $("kpi-whales").textContent = `大额 ${formatInt(data.stats.whale_events)}`;

    $("kpi-notify-state").textContent = data.paused ? "已停止监控" : "监听提醒中";
    $("kpi-notify-state").style.color = data.paused ? "var(--warn-text)" : "var(--ok-text)";
    const notifyDot = $("kpi-notify-dot");
    if (notifyDot) {
      notifyDot.className = data.paused ? "status-dot warn" : "status-dot ok";
    }
    syncKpiMinAmount();

    $("kpi-queue-sent").textContent = formatInt(data.stats.notifications_sent);
    $("kpi-queue-pending").textContent = formatInt(data.stats.queue.pending);
    $("kpi-queue-dead").textContent = formatInt(data.stats.queue.dead_letter);
    $("kpi-dead-wrap").classList.toggle("has-alert", data.stats.queue.dead_letter > 0);
    $("kpi-reorgs").textContent = `重组 ${formatInt(data.stats.reorged_events)}`;

    syncPauseButtonState(data.paused);

    if (data.telegram_chat_id) {
      $("test-chat-desc").textContent = data.chat_id_masked
        ? `当前默认目标 Chat：${data.telegram_chat_id}（已脱敏，解锁后显示完整 ID）`
        : `当前默认目标 Chat：${data.telegram_chat_id}（可在下方临时填其他数字 ID 实测）`;
    }

    const minInput = $("input-min-amount");
    if (!state.dirtyFields.min && document.activeElement !== minInput) {
      minInput.value = data.min_transfer_amount || "0";
    }

    const whaleUsdInput = $("input-whale-usd");
    if (!state.dirtyFields.whaleUsd && document.activeElement !== whaleUsdInput) {
      whaleUsdInput.value = data.whale_threshold_usd || "0";
    }
    const whaleAmtInput = $("input-whale-amount");
    if (!state.dirtyFields.whaleAmt && document.activeElement !== whaleAmtInput) {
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
    if (!state.dirtyFields.report && document.activeElement !== reportInput) {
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
          const isRangeLimit =
            n.healthy && n.last_error && String(n.last_error).includes("-32005");
          const errHtml = n.last_error
            ? isRangeLimit
              ? `<div class="node-warn-note">BSC 公共节点日志跨度限流 (-32005)，已自动二分重试，不影响正常监控</div>`
              : `<div class="node-err-note">${escapeHtml(n.last_error)}</div>`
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

  function populateTokenSelect(selectEl, tokens, selectedValue) {
    const sig = tokens
      .map((t) => `${t.address.toLowerCase()}|${t.symbol}|${t.name}|${t.enabled ? 1 : 0}`)
      .join(";");
    if (selectEl.dataset.optSig !== sig) {
      selectEl.dataset.optSig = sig;
      selectEl.innerHTML = `<option value="">全部监控代币 (${tokens.length})</option>`;
      for (const t of tokens) {
        const opt = document.createElement("option");
        opt.value = t.address.toLowerCase();
        opt.textContent = `${t.symbol} (${t.name})${t.enabled ? "" : " [已停用]"}`;
        selectEl.appendChild(opt);
      }
    }
    if (selectedValue && [...selectEl.options].some((o) => o.value === selectedValue)) {
      if (selectEl.value !== selectedValue) selectEl.value = selectedValue;
    } else if (!selectedValue && selectEl.value !== "") {
      selectEl.value = "";
    }
  }

  function formatThresholdDisplay(raw) {
    const s = String(raw ?? "0").trim();
    if (!s || s === "0") return "0";
    const [intPart, fracPart] = s.split(".");
    const withCommas = intPart.replace(/\B(?=(\d{3})+(?!\d))/g, ",");
    return fracPart ? `${withCommas}.${fracPart}` : withCommas;
  }

  function syncKpiMinAmount() {
    const kpiMinEl = $("kpi-min-amount");
    if (!kpiMinEl) return;
    const enabledTokens = (state.tokens || []).filter((t) => t.enabled);
    if (enabledTokens.length === 1) {
      const eff =
        enabledTokens[0].effective_min_transfer_amount ||
        state.overview?.min_transfer_amount ||
        "0";
      kpiMinEl.textContent =
        eff === "0"
          ? "0（全部）"
          : `≥ ${formatThresholdDisplay(eff)} ${enabledTokens[0].symbol}`;
    } else {
      const g = state.overview?.min_transfer_amount || "0";
      kpiMinEl.textContent = g === "0" ? "0（全部）" : `≥ ${formatThresholdDisplay(g)}`;
    }
  }

  function renderTokens(tokens) {
    state.tokens = tokens;
    const enabledTokens = tokens.filter((t) => t.enabled);
    const enabledCount = enabledTokens.length;
    $("kpi-token-count").textContent = `${enabledCount} 个代币`;
    $("nav-badge-tokens").textContent = String(enabledCount);

    // Highlight if any active token has its own separate min-amount override
    const customMinTokens = enabledTokens.filter((t) => t.uses_custom_min);
    const overrideBadge = $("min-override-badge");
    const applyAllBtn = $("btn-save-min-all");
    if (overrideBadge) {
      if (customMinTokens.length > 0) {
        overrideBadge.style.display = "inline-flex";
        overrideBadge.textContent = `${customMinTokens.length} 个代币已设单独过滤`;
      } else {
        overrideBadge.style.display = "none";
      }
    }
    if (applyAllBtn) {
      applyAllBtn.style.display = customMinTokens.length > 0 ? "inline-flex" : "none";
    }

    syncKpiMinAmount();

    populateTokenSelect($("filter-token"), tokens, state.feedFilters.token);
    populateTokenSelect($("summary-token"), tokens, state.summaryToken);

    // Render global clickable Monitored Tokens Quick-Access Ribbon
    const ribbonEl = $("token-ribbon");
    if (!enabledTokens.length) {
      ribbonEl.style.display = "none";
      ribbonEl.innerHTML = "";
    } else {
      ribbonEl.style.display = "flex";
      ribbonEl.innerHTML = enabledTokens
        .map((t) => {
          const encAddr = encodeURIComponent(t.checksum_address);
          const lowAddr = t.address.toLowerCase();
          const isFiltered = state.feedFilters.token === lowAddr;
          const avatarTxt = escapeHtml(String(t.symbol || "T").slice(0, 2).toUpperCase());
          const priceHtml = t.price_usd
            ? `<span class="token-ribbon-price mono">$${escapeHtml(t.price_usd)} USD</span>`
            : `<span class="panel-sub">暂无行情</span>`;
          const effMin = t.effective_min_transfer_amount || t.min_transfer_amount || "0";
          const minPillHtml =
            effMin && effMin !== "0"
              ? `<span class="token-ribbon-min mono" title="低于此数量的小额转账已自动过滤">≥ ${escapeHtml(formatThresholdDisplay(effMin))}</span>`
              : "";
          return `
            <div class="token-ribbon-item ${isFiltered ? "is-filtered" : ""}" data-ribbon-token="${escapeHtml(lowAddr)}">
              <button class="token-ribbon-sym-btn" type="button" data-action="ribbon-filter-token" data-addr="${escapeHtml(lowAddr)}" title="${isFiltered ? "点击取消按此代币筛选" : `点击在流水表中仅看 ${escapeHtml(t.symbol)}`}">
                <span class="token-avatar">${avatarTxt}</span>
                <span class="token-ribbon-sym">${escapeHtml(t.symbol)}</span>
              </button>
              ${priceHtml}
              ${minPillHtml}
              <span class="ribbon-sep" aria-hidden="true"></span>
              <a class="token-addr-link mono" href="https://bscscan.com/token/${encAddr}" target="_blank" rel="noopener noreferrer" title="点击在 BscScan 查看 ${escapeHtml(t.symbol)} 合约 (${escapeHtml(t.checksum_address)})">
                <span>${escapeHtml(shortAddr(t.checksum_address))}</span>${EXT_ICON_SVG}
              </a>
              <button class="copy-chip" type="button" data-copy="${escapeHtml(t.checksum_address)}" data-label="合约地址">复制</button>
              ${renderTokenSitePills(t.checksum_address, false)}
            </div>
          `;
        })
        .join("");
    }

    const gridEl = $("token-grid");
    if (!tokens.length) {
      gridEl.innerHTML = `<div class="empty-state">尚未添加监控代币，请在上方输入 BSC 合约地址切换或添加</div>`;
      return;
    }

    gridEl.innerHTML = tokens
      .map((t) => {
        const encAddr = encodeURIComponent(t.checksum_address);
        const badge = t.enabled
          ? `<span class="badge badge-buy">监控中</span>`
          : `<span class="badge badge-unknown">已停用</span>`;
        const priceStr = t.price_usd ? `$${escapeHtml(t.price_usd)} USD` : "暂无行情";
        const priceMeta = t.price_usd ? formatPriceAge(t.price_age_secs) : "DexScreener 未收录";
        const effMin = t.effective_min_transfer_amount || t.min_transfer_amount || "0";
        const minStr = t.min_transfer_amount
          ? `≥ ${escapeHtml(formatThresholdDisplay(t.min_transfer_amount))} ${escapeHtml(t.symbol)}（单独）`
          : effMin !== "0"
            ? `≥ ${escapeHtml(formatThresholdDisplay(effMin))}（跟随全局）`
            : "全部非零";
        const showSwitchOnly = !t.enabled || enabledCount > 1;
        const switchBtn = showSwitchOnly
          ? `<button class="btn btn-sm btn-primary-soft" type="button" data-action="switch-token" data-addr="${escapeHtml(t.checksum_address)}" data-sym="${escapeHtml(t.symbol)}" title="停用其他代币，一键无缝切换为仅监控 ${escapeHtml(t.symbol)}">仅监控此币</button>`
          : "";
        const toggleBtn = t.enabled
          ? `<button class="btn btn-sm btn-danger" type="button" data-action="remove-token" data-addr="${escapeHtml(t.checksum_address)}" data-sym="${escapeHtml(t.symbol)}">停止监控</button>`
          : `<button class="btn btn-sm btn-success" type="button" data-action="enable-token" data-addr="${escapeHtml(t.checksum_address)}" data-sym="${escapeHtml(t.symbol)}">追加启用</button>`;
        const backfillBtn = t.enabled
          ? `<button class="btn btn-sm" type="button" data-action="backfill-token" data-addr="${escapeHtml(t.checksum_address)}" data-sym="${escapeHtml(t.symbol)}">回溯区块</button>`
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
              <a class="token-addr-link" style="background:transparent;border:none;padding:0;" href="https://bscscan.com/token/${encAddr}" target="_blank" rel="noopener noreferrer" title="点击在 BscScan 查看代币合约">
                <span>${escapeHtml(t.checksum_address)}</span>${EXT_ICON_SVG}
              </a>
              <button class="copy-chip" type="button" data-copy="${escapeHtml(t.checksum_address)}" data-label="合约地址">复制</button>
            </div>
            <div style="margin-top:9px;">
              ${renderTokenSitePills(t.checksum_address, false)}
            </div>
            <div class="token-stats mono">
              <div>参考价 (USD)<strong>${priceStr}</strong><span style="font-size:10.5px;color:var(--text-muted);">${escapeHtml(priceMeta)}</span></div>
              <div>已捕获笔数<strong>${formatInt(t.event_count)} 笔</strong></div>
              <div>代币精度<strong>${t.decimals} decimals</strong></div>
              <div>过滤门槛<strong>${minStr}</strong></div>
            </div>
            <div class="token-footer">
              ${switchBtn}
              ${toggleBtn}
              <button class="btn btn-sm" type="button" data-action="token-min" data-addr="${escapeHtml(t.checksum_address)}" data-sym="${escapeHtml(t.symbol)}" data-cur="${escapeHtml(t.min_transfer_amount || "0")}">设过滤数量</button>
              ${backfillBtn}
            </div>
          </article>
        `;
      })
      .join("");
  }

  function formatDeliveryBadge(r, compact = false) {
    const st = r.delivery_status || (r.filtered_out ? "filtered" : r.notified ? "sent" : "not_queued");
    if (st === "dead_letter") {
      return compact
        ? `<button class="delivery-link" type="button" data-action="goto-health" data-stop-drawer="1" title="${escapeHtml(r.delivery_error || "TG 推送失败")}">TG 失败</button>`
        : `<button class="badge badge-sell" type="button" data-action="goto-health" style="border:none;cursor:pointer;" title="${escapeHtml(r.delivery_error || "")}">TG 推送失败 · 点击排查</button>`;
    }
    if (st === "pending" || st === "sending") {
      return compact
        ? `<span style="color:var(--warn-text);">队列待发</span>`
        : `<span class="badge badge-burn">TG 队列待发</span>`;
    }
    if (st === "sent") {
      return compact
        ? `<span style="color:var(--ok-text);">已送达</span>`
        : `<span class="badge badge-buy">已送达 TG</span>`;
    }
    if (st === "filtered") {
      return compact
        ? `<span>已过滤</span>`
        : `<span class="badge badge-unknown">已过滤未推送</span>`;
    }
    return compact
      ? `<span>未入队</span>`
      : `<span class="badge badge-unknown">静默入库（未推送）</span>`;
  }

  function buildTransfersUrl() {
    const p = new URLSearchParams();
    p.set("limit", String(state.feedFilters.limit || 50));
    if (state.feedFilters.token) p.set("token", state.feedFilters.token);
    if (state.feedFilters.type) p.set("type", state.feedFilters.type);
    if (state.feedFilters.q.trim()) p.set("q", state.feedFilters.q.trim());
    if (state.feedFilters.whaleOnly) p.set("whale_only", "true");
    if (state.feedFilters.watchedOnly) p.set("watched_only", "true");
    if (state.feedFilters.hideFiltered) p.set("hide_filtered", "true");
    return `/api/transfers?${p.toString()}`;
  }

  function hasActiveFeedFilters() {
    const f = state.feedFilters;
    return Boolean(f.q.trim() || f.token || f.type || f.whaleOnly || f.watchedOnly || f.hideFiltered);
  }

  function renderTransfers(newKeys = new Set()) {
    const tbody = $("transfers-tbody");
    const rows = state.transfers || [];
    syncFeedFilterControls();

    // Sync ribbon active token filter highlight
    document.querySelectorAll("#token-ribbon .token-ribbon-item").forEach((el) => {
      el.classList.toggle("is-filtered", el.dataset.ribbonToken === state.feedFilters.token);
    });

    $("transfers-meta").textContent = `服务端返回 ${rows.length} 笔（上限 ${state.feedFilters.limit} 条）· 点击任意行查看完整快照余额、投递状态与快捷打标`;

    if (!rows.length) {
      const clearBtn = hasActiveFeedFilters()
        ? `<button class="btn btn-sm btn-primary-soft" type="button" data-action="clear-all-filters">清除筛选条件</button>`
        : "";
      tbody.innerHTML = `
        <tr>
          <td colspan="6" class="empty-state">
            <div class="empty-state-inner">
              <svg class="empty-state-icon" viewBox="0 0 24 24" aria-hidden="true"><circle cx="11" cy="11" r="8"/><line x1="21" y1="21" x2="16.65" y2="16.65"/></svg>
              <span>${hasActiveFeedFilters() ? "当前筛选条件下暂无匹配的链上转账记录" : "暂无捕获的链上转账记录，正在实时监听 BSC 区块…"}</span>
              ${clearBtn}
            </div>
          </td>
        </tr>
      `;
      return;
    }

    tbody.innerHTML = rows
      .map((r) => {
        const key = `${r.tx_hash}:${r.log_index}`;
        const rowClasses = [];
        if (newKeys.has(key)) rowClasses.push("is-new");
        if (r.is_whale) rowClasses.push("is-whale");
        const isWatched = Boolean(r.is_watched);
        if (isWatched) rowClasses.push("is-watched");
        if (r.filtered_out) rowClasses.push("is-filtered");
        const typeCls = `badge-${escapeHtml(r.transfer_type || "unknown")}`;
        const fromLabel = r.from_label || null;
        const toLabel = r.to_label || null;
        const encTok = encodeURIComponent(r.token_address);
        const encFrom = encodeURIComponent(r.from_address);
        const encTo = encodeURIComponent(r.to_address);
        const encTx = encodeURIComponent(r.tx_hash);

        const watchedHtml = isWatched ? `<span class="badge badge-watched">重点</span>` : "";
        const whaleHtml = r.is_whale ? `<span class="badge badge-whale">大额</span>` : "";
        const fromLabelHtml = fromLabel
          ? `<span class="label-chip" title="${escapeHtml(fromLabel)}">${escapeHtml(fromLabel)}</span>`
          : "";
        const toLabelHtml = toLabel
          ? `<span class="label-chip" title="${escapeHtml(toLabel)}">${escapeHtml(toLabel)}</span>`
          : "";
        const usdHtml = r.usd_formatted
          ? `<span class="amount-sub mono">≈ ${escapeHtml(r.usd_formatted)} USD</span>`
          : r.filtered_out
            ? `<span class="amount-sub" style="color:var(--text-muted);">已过滤（跳过估值）</span>`
            : "";
        const rel = formatRelativeTime(r.block_timestamp);
        const srcTag = r.source === "http_backfill" ? "补查" : "实时";
        const deliveryCompact = formatDeliveryBadge(r, true);

        return `
          <tr class="${rowClasses.join(" ")}" data-tx-key="${escapeHtml(key)}" tabindex="0" aria-label="查看 ${escapeHtml(r.token_symbol)} ${escapeHtml(r.amount_formatted)} 转账详情">
            <td class="mono" style="white-space:nowrap;">
              <div>${escapeHtml(r.time_beijing)}</div>
              <div style="font-size:11px;color:var(--text-muted);">${escapeHtml(rel)} · ${srcTag} · ${deliveryCompact}</div>
            </td>
            <td>
              <span class="badge ${typeCls}">${escapeHtml(r.transfer_type_zh)}</span>${watchedHtml}${whaleHtml}
            </td>
            <td class="amount-main mono">
              ${escapeHtml(r.amount_formatted)} <a class="token-sym-link" href="https://bscscan.com/token/${encTok}" target="_blank" rel="noopener noreferrer" data-stop-drawer="1" title="在 BscScan 查看 ${escapeHtml(r.token_symbol)} 合约">${escapeHtml(r.token_symbol)}</a>
              ${usdHtml}
            </td>
            <td>
              <div class="addr-stack mono">
                <div class="addr-row">
                  <span class="addr-tag out">出</span>
                  ${fromLabelHtml}
                  <a href="https://bscscan.com/address/${encFrom}" target="_blank" rel="noopener noreferrer" data-stop-drawer="1" title="${escapeHtml(r.from_address)}">${escapeHtml(shortAddr(r.from_address))}</a>
                  <button class="copy-chip" type="button" data-copy="${escapeHtml(r.from_address)}" data-label="转出地址" data-stop-drawer="1">复制</button>
                </div>
                <div class="addr-row">
                  <span class="addr-tag in">入</span>
                  ${toLabelHtml}
                  <a href="https://bscscan.com/address/${encTo}" target="_blank" rel="noopener noreferrer" data-stop-drawer="1" title="${escapeHtml(r.to_address)}">${escapeHtml(shortAddr(r.to_address))}</a>
                  <button class="copy-chip" type="button" data-copy="${escapeHtml(r.to_address)}" data-label="接收地址" data-stop-drawer="1">复制</button>
                </div>
              </div>
            </td>
            <td class="mono col-hide-sm" style="white-space:nowrap;">
              <div>#${formatInt(r.block_number)}</div>
              <div style="font-size:11px;color:var(--text-muted);">${formatInt(r.detect_latency_ms)} ms</div>
            </td>
            <td class="col-hide-sm" style="white-space:nowrap;">
              <a href="https://bscscan.com/tx/${encTx}" target="_blank" rel="noopener noreferrer" data-stop-drawer="1">交易</a>
              <span style="color:var(--text-muted);margin:0 4px;">·</span>
              <a href="https://dexscreener.com/bsc/${encTok}" target="_blank" rel="noopener noreferrer" data-stop-drawer="1">行情</a>
            </td>
          </tr>
        `;
      })
      .join("");
  }

  function renderDrawerAddressActions(addr) {
    const rule = findRuleByAddress(addr);
    const labelText = rule?.label ? `改标签 [${escapeHtml(rule.label)}]` : "打标签";
    const watchBtn = rule?.is_watched
      ? `<button class="btn btn-sm is-active-watch" type="button" data-action="quick-unwatch" data-addr="${escapeHtml(addr)}">已盯盘（取消）</button>`
      : `<button class="btn btn-sm btn-ghost" type="button" data-action="quick-watch" data-addr="${escapeHtml(addr)}">重点盯盘</button>`;
    const ignoreBtn = rule?.is_ignored
      ? `<button class="btn btn-sm is-active-ignore" type="button" data-action="quick-unignore" data-addr="${escapeHtml(addr)}">已屏蔽（取消）</button>`
      : `<button class="btn btn-sm btn-ghost" type="button" data-action="quick-ignore" data-addr="${escapeHtml(addr)}">屏蔽提醒</button>`;
    return `
      <div class="drawer-quick-actions">
        <button class="btn btn-sm btn-ghost" type="button" data-action="quick-label" data-addr="${escapeHtml(addr)}">${labelText}</button>
        ${watchBtn}
        ${ignoreBtn}
      </div>
    `;
  }

  function openTransferDrawer(txKey, isBackgroundRefresh = false) {
    const r = state.transfers.find((x) => `${x.tx_hash}:${x.log_index}` === txKey);
    if (!r) return;
    state.activeDrawerTxKey = txKey;

    const fromRule = findRuleByAddress(r.from_address);
    const toRule = findRuleByAddress(r.to_address);
    const fromLabel = r.from_label ?? fromRule?.label ?? null;
    const toLabel = r.to_label ?? toRule?.label ?? null;
    const isWatched = Boolean(r.is_watched || fromRule?.is_watched || toRule?.is_watched);

    const snapshot = JSON.stringify([
      txKey,
      r.delivery_status,
      r.delivery_error,
      fromLabel,
      toLabel,
      isWatched,
      Boolean(fromRule?.is_watched),
      Boolean(fromRule?.is_ignored),
      Boolean(toRule?.is_watched),
      Boolean(toRule?.is_ignored),
      fromRule?.label || "",
      toRule?.label || "",
    ]);
    const drawerEl = $("transfer-drawer");
    if (isBackgroundRefresh && drawerEl.classList.contains("open") && state.activeDrawerSnapshot === snapshot) {
      return;
    }
    const drawerBody = $("drawer-body");
    const prevScrollTop = isBackgroundRefresh ? drawerBody.scrollTop : 0;
    state.activeDrawerSnapshot = snapshot;

    const typeCls = `badge-${escapeHtml(r.transfer_type || "unknown")}`;
    const watchedHtml = isWatched ? `<span class="badge badge-watched">重点钱包</span>` : "";
    const whaleHtml = r.is_whale ? `<span class="badge badge-whale">大额预警</span>` : "";
    const fromLbl = fromLabel ? `<span class="label-chip">${escapeHtml(fromLabel)}</span>` : "";
    const toLbl = toLabel ? `<span class="label-chip">${escapeHtml(toLabel)}</span>` : "";

    const fromBalText = r.from_balance
      ? `${escapeHtml(r.from_balance)} ${escapeHtml(r.token_symbol)}（捕获时刻快照）`
      : "暂不可用（已过滤或节点超时）";
    const toBalText = r.to_balance
      ? `${escapeHtml(r.to_balance)} ${escapeHtml(r.token_symbol)}（捕获时刻快照）`
      : "暂不可用（已过滤或节点超时）";

    const usdBlock = r.usd_formatted
      ? `<div class="mono" style="font-size:13px;color:var(--accent-text);margin-top:4px;">估值 ${escapeHtml(r.usd_formatted)} USD（转账时 DexScreener 参考价）</div>`
      : r.filtered_out
        ? `<div style="font-size:12px;color:var(--text-muted);margin-top:4px;">已过滤事件自动跳过行情与余额查询以节省 RPC 额度</div>`
        : `<div style="font-size:12px;color:var(--text-muted);margin-top:4px;">暂无参考 USD 估值</div>`;

    const deliveryErrBlock =
      r.delivery_status === "dead_letter" && r.delivery_error
        ? `<div class="dead-err mono" style="font-size:11.5px;margin-top:6px;">失败原因：${escapeHtml(r.delivery_error)}</div>`
        : "";

    $("drawer-title").textContent = `${r.token_symbol} 转账详情`;
    drawerBody.innerHTML = `
      <div style="display:flex;align-items:center;justify-content:space-between;gap:10px;flex-wrap:wrap;">
        <div><span class="badge ${typeCls}">${escapeHtml(r.transfer_type_zh)}</span>${watchedHtml}${whaleHtml}</div>
        <span class="mono" style="font-size:12px;color:var(--text-muted);">${escapeHtml(r.time_beijing)} (UTC+8)</span>
      </div>

      <div class="detail-kv">
        <div class="detail-k"><span>转移数量与估值</span>${formatDeliveryBadge(r, false)}</div>
        <div class="detail-v mono" style="font-size:18px;font-weight:600;">${escapeHtml(r.amount_formatted)} ${escapeHtml(r.token_symbol)}</div>
        ${usdBlock}
        ${deliveryErrBlock}
      </div>

      <div class="detail-kv">
        <div class="detail-k">
          <span>代币合约地址 (${escapeHtml(r.token_symbol)})</span>
          <button class="copy-chip" type="button" data-copy="${escapeHtml(r.token_address)}" data-label="代币合约">复制合约</button>
        </div>
        <div class="detail-v mono" style="font-size:12px;margin-bottom:8px;">
          <a class="token-addr-link" href="https://bscscan.com/token/${encodeURIComponent(r.token_address)}" target="_blank" rel="noopener noreferrer" title="点击在 BscScan 查看代币合约">
            <span>${escapeHtml(r.token_address)}</span>${EXT_ICON_SVG}
          </a>
        </div>
        ${renderTokenSitePills(r.token_address, false)}
      </div>

      <div class="detail-kv">
        <div class="detail-k">
          <span style="display:inline-flex;align-items:center;gap:6px;flex-wrap:wrap;">转出地址 (From) ${fromLbl}</span>
          <button class="copy-chip" type="button" data-copy="${escapeHtml(r.from_address)}" data-label="转出地址">复制完整地址</button>
        </div>
        <div class="detail-v mono">${escapeHtml(r.from_address)}</div>
        <div style="font-size:12px;color:var(--text-secondary);margin-top:6px;">剩余余额：<span class="mono">${fromBalText}</span></div>
        ${renderDrawerAddressActions(r.from_address)}
      </div>

      <div class="detail-kv">
        <div class="detail-k">
          <span style="display:inline-flex;align-items:center;gap:6px;flex-wrap:wrap;">接收地址 (To) ${toLbl}</span>
          <button class="copy-chip" type="button" data-copy="${escapeHtml(r.to_address)}" data-label="接收地址">复制完整地址</button>
        </div>
        <div class="detail-v mono">${escapeHtml(r.to_address)}</div>
        <div style="font-size:12px;color:var(--text-secondary);margin-top:6px;">最新余额：<span class="mono">${toBalText}</span></div>
        ${renderDrawerAddressActions(r.to_address)}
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
        <a class="btn btn-primary btn-sm" href="https://bscscan.com/tx/${encodeURIComponent(r.tx_hash)}" target="_blank" rel="noopener noreferrer">BscScan 交易</a>
        <a class="btn btn-sm" href="https://bscscan.com/address/${encodeURIComponent(r.from_address)}" target="_blank" rel="noopener noreferrer">转出地址</a>
        <a class="btn btn-sm" href="https://bscscan.com/address/${encodeURIComponent(r.to_address)}" target="_blank" rel="noopener noreferrer">接收地址</a>
      </div>
    `;
    drawerEl.classList.add("open");
    if (isBackgroundRefresh) {
      drawerBody.scrollTop = prevScrollTop;
    }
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
            <div style="display:flex;align-items:center;gap:7px;min-width:0;flex-wrap:wrap;">
              <span class="rank-idx mono">${idx + 1}</span>
              ${lbl}
              <a class="mono" href="https://bscscan.com/address/${encodeURIComponent(item.address)}" target="_blank" rel="noopener noreferrer" title="${escapeHtml(item.address)}">${escapeHtml(shortAddr(item.address))}</a>
              <button class="copy-chip" type="button" data-copy="${escapeHtml(item.address)}" data-label="地址">复制</button>
              <button class="btn btn-sm btn-ghost" style="height:24px;padding:0 7px;font-size:11px;" type="button" data-action="inspect-addr-feed" data-addr="${escapeHtml(item.address)}">查流水</button>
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
    const scope = s.token_symbol ? `${s.token_symbol} · ` : "全部代币 · ";
    $("summary-meta").textContent = `${scope}近 ${s.hours} 小时链上统计 · 精确 Decimal 估值聚合 · 自动关联地址簿备注标签`;
    $("sum-total-events").textContent = formatInt(s.total_events);
    $("sum-whales").textContent = `大额 ${formatInt(s.whale_count)} 笔`;
    $("sum-buy-usd").textContent = s.buy_usd_total || "$0.00";
    $("sum-buy-cnt").textContent = `${formatInt(s.buy_count)} 笔买入`;
    $("sum-sell-usd").textContent = s.sell_usd_total || "$0.00";
    $("sum-sell-cnt").textContent = `${formatInt(s.sell_count)} 笔卖出`;
    $("sum-total-usd").textContent = s.total_usd_volume || "$0.00";
    $("sum-other-cnt").textContent = `转账 ${formatInt(s.transfer_count)} · 铸造 ${formatInt(s.mint_count)} · 销毁 ${formatInt(s.burn_count)} · 未知 ${formatInt(s.unknown_count)}`;

    const netPill = $("sum-net-flow-pill");
    const buyBar = $("flow-buy-bar");
    const sellBar = $("flow-sell-bar");
    const buyLbl = $("sum-buy-pct-label");
    const sellLbl = $("sum-sell-pct-label");
    const netText = s.net_flow_usd || "$0.00";
    const sign = Number(s.net_flow_sign || 0);
    netPill.textContent = sign > 0 ? `净买入 ${netText}` : sign < 0 ? `净卖出 ${netText}` : `净流向 ${netText}`;
    netPill.className = `badge mono ${sign > 0 ? "badge-buy" : sign < 0 ? "badge-sell" : "badge-unknown"}`;
    if (typeof s.buy_ratio_pct === "number" && Number.isFinite(s.buy_ratio_pct)) {
      const buyPct = Math.max(0, Math.min(100, s.buy_ratio_pct));
      const sellPct = Math.max(0, 100 - buyPct);
      buyBar.style.width = `${buyPct.toFixed(1)}%`;
      sellBar.style.width = `${sellPct.toFixed(1)}%`;
      buyLbl.textContent = `买入占比 ${buyPct.toFixed(1)}% (${s.buy_usd_total || "$0.00"})`;
      sellLbl.textContent = `卖出占比 ${sellPct.toFixed(1)}% (${s.sell_usd_total || "$0.00"})`;
    } else {
      buyBar.style.width = "50%";
      sellBar.style.width = "50%";
      buyLbl.textContent = "买入占比 暂无估值数据";
      sellLbl.textContent = "卖出占比 暂无估值数据";
    }

    renderRankList("top-senders-list", s.top_senders || []);
    renderRankList("top-receivers-list", s.top_receivers || []);
  }

  async function loadSummary() {
    if (state.summaryAbort) state.summaryAbort.abort();
    const ctrl = new AbortController();
    state.summaryAbort = ctrl;
    const seq = ++state.summarySeq;

    const p = new URLSearchParams({ hours: String(state.summaryHours) });
    if (state.summaryToken) p.set("token", state.summaryToken);
    try {
      const s = await apiFetch(`/api/summary?${p.toString()}`, { signal: ctrl.signal });
      if (seq !== state.summarySeq) return;
      renderSummary(s);
    } catch (e) {
      if (e && e.name === "AbortError") return;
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
              <button class="btn btn-sm btn-ghost" type="button" data-action="inspect-addr-feed" data-addr="${escapeHtml(r.checksum_address)}">查流水</button>
              <button class="btn btn-sm btn-ghost" type="button" data-copy="${escapeHtml(r.checksum_address)}" data-label="地址">复制</button>
              <button class="btn btn-sm" type="button" data-action="edit-address" data-addr="${escapeHtml(r.checksum_address)}">编辑</button>
              <button class="btn btn-sm btn-danger" type="button" data-action="delete-address" data-addr="${escapeHtml(r.checksum_address)}" data-label="${escapeHtml(r.label || shortAddr(r.checksum_address))}">删除</button>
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

  async function openAddressModal(addr) {
    if (!ensureUnlocked()) return;
    await loadAddresses();
    const existing = findRuleByAddress(addr);
    state.modalAddressTarget = addr;
    $("addr-modal-address").textContent = addr;
    $("input-modal-addr-label").value = existing?.label || "";
    const mode = existing?.is_watched ? "watch" : existing?.is_ignored ? "ignore" : "label";
    setModalAddressMode(mode);
    $("address-modal").classList.add("open");
    setTimeout(() => $("input-modal-addr-label").focus(), 40);
  }

  function openBackfillModal(tokenAddress = null, symbol = null) {
    if (!ensureUnlocked()) return;
    state.backfillTarget = { tokenAddress, symbol };
    $("backfill-modal-title").textContent = symbol
      ? `回溯 ${symbol} 历史区块`
      : "回溯全部启用代币历史区块";
    $("backfill-modal-desc").textContent =
      "BSC 出块约 0.4 秒/块。默认静默写入数据库（不刷屏 Telegram），完成后可在实时流水与资金汇总中查看。";
    $("input-backfill-blocks").value = "3000";
    $("backfill-modal").classList.add("open");
    setTimeout(() => $("input-backfill-blocks").focus(), 40);
  }

  async function refreshOpenDrawerIfAny() {
    if (state.activeDrawerTxKey && $("transfer-drawer").classList.contains("open")) {
      openTransferDrawer(state.activeDrawerTxKey, true);
    }
  }

  async function upsertAddressRule(payload, successMsg, triggerBtn = null) {
    if (!ensureUnlocked()) return false;
    return await withButtonBusy(triggerBtn, "保存中...", async () => {
      try {
        await apiFetch("/api/control/addresses", {
          method: "POST",
          body: JSON.stringify(payload),
        });
        toast(successMsg || "地址规则已保存", "ok");
        await Promise.all([loadAddresses(), refreshAll(true)]);
        await refreshOpenDrawerIfAny();
        return true;
      } catch (e) {
        handleControlError(e);
        return false;
      }
    });
  }

  async function deleteAddressRule(addr, label, triggerBtn = null) {
    if (!ensureUnlocked()) return;
    const confirmed = await askConfirm({
      title: "确认删除地址规则",
      desc: `确认移除「${label || shortAddr(addr)}」(${shortAddr(addr)}) 的标签、盯盘或屏蔽规则？`,
      okText: "确认删除",
      danger: true,
    });
    if (!confirmed) return;

    await withButtonBusy(triggerBtn, "删除中...", async () => {
      try {
        await apiFetch(`/api/control/addresses/${encodeURIComponent(addr)}`, {
          method: "DELETE",
        });
        toast(`已移除地址规则 ${shortAddr(addr)}`, "ok");
        await Promise.all([loadAddresses(), refreshAll(true)]);
        await refreshOpenDrawerIfAny();
      } catch (e) {
        handleControlError(e);
      }
    });
  }

  function renderCheckReport(r) {
    if (r.telegram_bot_username) {
      updateBotShortcuts(r.telegram_bot_username);
    }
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
    const tgValHtml = r.telegram_ok
      ? r.telegram_bot_username
        ? `<a href="https://t.me/${encodeURIComponent(r.telegram_bot_username)}" target="_blank" rel="noopener noreferrer">@${escapeHtml(r.telegram_bot_username)} ${EXT_ICON_SVG}</a> · ${r.telegram_latency_ms} ms`
        : `Bot · ${r.telegram_latency_ms} ms`
      : escapeHtml(r.telegram_error || "连接异常");
    const tgChatSub = r.telegram_chat_id
      ? `<div class="diag-tile-sub mono"><span>推送目标：${escapeHtml(r.telegram_chat_id)}</span>${
          r.chat_id_masked
            ? `<span class="chatid-masked-note">（解锁后显示完整 ID）</span>`
            : `<button class="copy-chip" type="button" data-copy="${escapeHtml(r.telegram_chat_id)}" data-label="Chat ID">复制</button>`
        }</div>`
      : "";
    const whDesc = r.telegram_webhook_url
      ? `冲突：${r.telegram_webhook_url}`
      : "无 Webhook 冲突";

    const encTokenAddr = r.token_address ? encodeURIComponent(r.token_address) : "";
    const tokenAddrSub = r.token_address
      ? `<div class="diag-tile-sub mono">
           <a class="token-addr-link" style="font-size:11px;padding:1px 6px;" href="https://bscscan.com/token/${encTokenAddr}" target="_blank" rel="noopener noreferrer" title="${escapeHtml(r.token_address)}">${escapeHtml(shortAddr(r.token_address))} ${EXT_ICON_SVG}</a>
           <a class="site-link-pill" style="height:21px;font-size:11px;" href="https://dexscreener.com/bsc/${encTokenAddr}" target="_blank" rel="noopener noreferrer">DexScreener</a>
           <a class="site-link-pill" style="height:21px;font-size:11px;" href="https://gmgn.ai/bsc/token/${encTokenAddr}" target="_blank" rel="noopener noreferrer">GMGN</a>
         </div>`
      : "";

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
          <div class="diag-tile-val mono">${tgValHtml}</div>
          ${tgChatSub}
        </div>
        <div class="diag-tile">
          <div class="diag-tile-label"><span>Webhook 冲突检测</span><span class="status-dot ${r.telegram_webhook_url ? "err" : "ok"}"></span></div>
          <div class="diag-tile-val mono">${escapeHtml(whDesc)}</div>
        </div>
        <div class="diag-tile">
          <div class="diag-tile-label"><span>监控合约读取</span><span class="status-dot ${r.token_check_ok ? "ok" : "warn"}"></span></div>
          <div class="diag-tile-val mono">${escapeHtml(r.token_summary)}</div>
          ${tokenAddrSub}
        </div>
      </div>
      ${issuesHtml}
    `;
  }

  function renderDeadLetters(items) {
    state.deadLetters = items;
    const el = $("dead-letter-list");
    const shouldDisable = !state.authConfigured || items.length === 0;
    ["btn-retry-dead", "btn-clear-dead"].forEach((id) => {
      const btn = $(id);
      if (!btn) return;
      if (btn.dataset.busy === "1") {
        btn.dataset.desiredDisabled = shouldDisable ? "1" : "0";
      } else {
        btn.disabled = shouldDisable;
      }
    });
    if (!items.length) {
      el.innerHTML = `<div class="empty-state" style="padding:20px;">当前没有发送失败的死信消息</div>`;
      return;
    }
    el.innerHTML = items
      .map((d) => {
        const cid = String(d.chat_id || "").trim();
        const isMasked = Boolean(d.chat_id_masked) || cid.includes("***");
        let quickFixes = "";
        if (!isMasked && /^-(?!100)\d{8,12}$/.test(cid)) {
          const pos = cid.slice(1);
          quickFixes = `
            <div style="margin-top:6px;display:flex;flex-wrap:wrap;gap:6px;">
              <button class="btn btn-sm btn-ghost" style="height:24px;padding:0 8px;font-size:11.5px;" type="button" data-copy="${escapeHtml(pos)}" data-label="私聊 Chat ID">复制私聊候选 ${escapeHtml(pos)}</button>
              <button class="btn btn-sm btn-ghost" style="height:24px;padding:0 8px;font-size:11.5px;" type="button" data-copy="-100${escapeHtml(pos)}" data-label="超级群 Chat ID">复制群组候选 -100${escapeHtml(pos)}</button>
            </div>
          `;
        }
        const diagHtml = d.diagnosis_hint
          ? `<div class="dead-diagnosis">💡 <strong>智能排查建议：</strong>${escapeHtml(d.diagnosis_hint)}${quickFixes}</div>`
          : "";
        const copyIdHtml =
          cid && !isMasked
            ? `<button class="copy-chip" type="button" data-copy="${escapeHtml(cid)}" data-label="Chat ID">复制 ID</button>`
            : isMasked
              ? `<span class="chatid-masked-note">解锁后可复制完整 ID</span>`
              : "";
        const retryOneBtn = state.authConfigured
          ? `<button class="btn btn-sm btn-ghost" style="height:24px;padding:0 8px;font-size:11.5px;" type="button" data-action="retry-single-dead" data-id="${d.id}">重发此条</button>`
          : "";
        return `
          <div class="dead-item">
            <div class="dead-meta-row mono">
              <span style="display:inline-flex;align-items:center;gap:6px;flex-wrap:wrap;">
                <span>#${d.id} · ${escapeHtml(d.dedupe_key)}</span>
                <span class="dead-chat-pill">目标 Chat: ${escapeHtml(cid || "-")}</span>
                ${copyIdHtml}
              </span>
              <span class="dead-actions">
                <span>重试 ${d.attempt_count} 次 · ${escapeHtml(d.updated_at_beijing)}</span>
                ${retryOneBtn}
              </span>
            </div>
            ${d.message_preview ? `<div class="dead-preview">${escapeHtml(d.message_preview)}</div>` : ""}
            <div class="dead-err mono">${escapeHtml(d.last_error || "未知发送错误")}</div>
            ${diagHtml}
          </div>
        `;
      })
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

  async function loadTransfers(detectNew = false) {
    if (state.transfersAbort) state.transfersAbort.abort();
    const ctrl = new AbortController();
    state.transfersAbort = ctrl;
    const seq = ++state.transfersSeq;

    try {
      const transfers = await apiFetch(buildTransfersUrl(), { signal: ctrl.signal });
      if (seq !== state.transfersSeq) return;

      const newKeys = new Set();
      let hasPriorityNew = false;
      if (detectNew && state.initializedFeed) {
        for (const r of transfers) {
          const k = `${r.tx_hash}:${r.log_index}`;
          if (!state.seenTransferKeys.has(k)) {
            newKeys.add(k);
            if (r.is_whale || r.is_watched) hasPriorityNew = true;
          }
        }
        if (newKeys.size > 0) playChime(hasPriorityNew);
      }
      state.seenTransferKeys = new Set(transfers.map((r) => `${r.tx_hash}:${r.log_index}`));
      state.initializedFeed = true;
      state.transfers = transfers;
      renderTransfers(newKeys);
      await refreshOpenDrawerIfAny();
    } catch (e) {
      if (e && e.name === "AbortError") return;
      toast(`加载转账记录失败：${e.message}`, "err");
    }
  }

  async function refreshAll(silent = false) {
    if (state.refreshInFlight) {
      state.pendingRefresh = true;
      state.pendingRefreshSilent = state.pendingRefreshSilent && silent;
      return;
    }
    state.refreshInFlight = true;
    state.pendingRefresh = false;
    state.pendingRefreshSilent = true;
    const refreshBtn = $("btn-refresh");
    if (refreshBtn) refreshBtn.classList.add("is-spinning");
    const needTransfers =
      state.activeView === "feed" ||
      (state.activeDrawerTxKey && $("transfer-drawer").classList.contains("open"));
    const transferSeq = needTransfers ? ++state.transfersSeq : null;
    try {
      const reqs = [apiFetch("/api/overview"), apiFetch("/api/tokens")];
      if (needTransfers) reqs.push(apiFetch(buildTransfersUrl()));
      const [overview, tokens, transfers] = await Promise.all(reqs);

      renderTokens(tokens);
      renderOverview(overview);

      if (needTransfers && Array.isArray(transfers) && transferSeq === state.transfersSeq) {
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
          if (newKeys.size > 0) playChime(hasPriorityNew);
        }
        state.seenTransferKeys = new Set(transfers.map((r) => `${r.tx_hash}:${r.log_index}`));
        state.initializedFeed = true;
        state.transfers = transfers;
        renderTransfers(newKeys);
        await refreshOpenDrawerIfAny();
      }

      if (state.activeView === "analytics") {
        loadSummary();
      } else if (state.activeView === "addresses") {
        loadAddresses();
      } else if (state.activeView === "health") {
        loadDeadLetters();
      }
    } catch (e) {
      markSyncError();
      if (!silent) toast(`刷新数据失败：${e.message}`, "err");
    } finally {
      state.refreshInFlight = false;
      if (refreshBtn) refreshBtn.classList.remove("is-spinning");
      if (state.pendingRefresh) {
        const nextSilent = state.pendingRefreshSilent;
        state.pendingRefresh = false;
        state.pendingRefreshSilent = true;
        refreshAll(nextSilent);
      }
    }
  }

  async function runActiveDiagnostics(silentToast = false, fresh = !silentToast) {
    if (state.checkInFlight) return;
    state.checkInFlight = true;
    const btn1 = $("btn-quick-check");
    const btn2 = $("btn-panel-check");
    btn1.disabled = true;
    btn2.disabled = true;
    btn1.textContent = "检测中...";
    try {
      const headers = state.adminToken ? { "X-Admin-Token": state.adminToken } : {};
      const resp = await fetch(fresh ? "/api/check?fresh=1" : "/api/check", { headers });
      const rawText = await resp.text();
      let data = null;
      try {
        data = rawText ? JSON.parse(rawText) : null;
      } catch {
        data = null;
      }
      if (!data || typeof data.overall_status !== "string") {
        const snippet = rawText ? `：${rawText.slice(0, 120)}` : "";
        throw new Error(`检测接口返回异常响应 (HTTP ${resp.status})${snippet}`);
      }
      renderCheckReport(data);
      if (!silentToast) {
        switchView("health", true, true);
        loadDeadLetters();
        toast(
          data.overall_status === "healthy"
            ? "全链路实时检测通过：一切正常"
            : `检测完成（${data.overall_status}），请查看排查建议`,
          data.overall_status === "healthy" ? "ok" : "warn"
        );
      }
    } catch (e) {
      const msg = (e && e.message) || "网络连接失败";
      $("check-report").innerHTML = `<div class="issue-box"><strong>实时检测失败：</strong>${escapeHtml(msg)}</div>`;
      if (!silentToast) {
        switchView("health", true, true);
        toast(`实时检测失败：${msg}`, "err");
      }
    } finally {
      state.checkInFlight = false;
      btn1.disabled = false;
      btn2.disabled = false;
      btn1.textContent = "全链路检测";
    }
  }

  function exportCsv() {
    const rows = state.transfers || [];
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
      "TG投递状态",
      "转出标签",
      "转出地址",
      "接收标签",
      "接收地址",
      "区块高度",
      "监控延迟(ms)",
      "来源",
      "交易哈希",
    ];
    // Prevent Excel / Sheets CSV formula injection (=, +, -, @, tab, CR)
    const esc = (v) => {
      let s = String(v ?? "");
      if (/^[=+\-@\t\r]/.test(s)) s = "'" + s;
      return `"${s.replace(/"/g, '""')}"`;
    };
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
          r.delivery_status || "",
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
    setTimeout(() => URL.revokeObjectURL(url), 1000);
    toast(`已导出 ${rows.length} 条记录到 CSV`, "ok");
  }

  /* ==================== Control Mutations ==================== */

  async function togglePause() {
    if (!ensureUnlocked()) return;
    let succeeded = false;
    await withButtonBusy($("btn-toggle-pause"), "处理中...", async () => {
      const targetPaused = !state.paused;
      const ep = targetPaused ? "/api/control/stop" : "/api/control/resume";
      try {
        const res = await apiFetch(ep, { method: "POST" });
        state.paused = targetPaused;
        succeeded = true;
        if (targetPaused) {
          const cleared = Number(res?.cleared_pending || 0);
          toast(
            cleared > 0
              ? `已一键停止全部监控与推送（并清空 ${cleared} 条待发队列）`
              : "已一键停止全部监控与推送",
            "ok"
          );
        } else {
          toast("已一键恢复实时监控与推送", "ok");
        }
      } catch (e) {
        handleControlError(e);
      }
    });
    // Update button label & color AFTER withButtonBusy releases busy flag so it never snaps back
    syncPauseButtonState(state.paused);
    if (succeeded) {
      await refreshAll(true);
    }
  }

  function setFieldDirty(key, inputId, dirty) {
    state.dirtyFields[key] = dirty;
    const el = $(inputId);
    if (el) el.classList.toggle("is-dirty", dirty);
  }

  async function saveGlobalMin(amount, triggerBtn = $("btn-save-min"), applyAll = false) {
    if (!ensureUnlocked()) return;
    await withButtonBusy(triggerBtn, "保存中...", async () => {
      try {
        const res = await apiFetch("/api/control/min", {
          method: "POST",
          body: JSON.stringify({
            amount: String(amount).trim() || "0",
            apply_all: Boolean(applyAll),
          }),
        });
        setFieldDirty("min", "input-min-amount", false);
        const minInput = $("input-min-amount");
        if (minInput && res.min_transfer_amount !== undefined) {
          minInput.value = res.min_transfer_amount;
        }
        const disp = formatThresholdDisplay(res.min_transfer_amount);
        const cleared = Number(res.cleared_overrides || 0);
        const remaining = Array.isArray(res.remaining_overrides) ? res.remaining_overrides : [];
        if (applyAll) {
          toast(
            res.min_transfer_amount === "0"
              ? `已统一恢复全部代币全金额提醒（清除 ${cleared} 个单独覆盖）`
              : `已统一将全部代币小额过滤门槛设为 ≥ ${disp}（清除 ${cleared} 个单独覆盖）`,
            "ok"
          );
        } else if (res.synced_single_symbol) {
          toast(
            res.min_transfer_amount === "0"
              ? `已恢复全金额提醒（已同步生效到 ${res.synced_single_symbol}）`
              : `已更新过滤门槛为 ≥ ${disp}（已同步生效到 ${res.synced_single_symbol}）`,
            "ok"
          );
        } else if (remaining.length > 0) {
          toast(
            `已更新全局门槛为 ${res.min_transfer_amount === "0" ? "0" : `≥ ${disp}`}；注意 ${remaining.join("、")} 仍使用单独阈值（点「统一覆盖全部」可清除）`,
            "warn"
          );
        } else {
          toast(
            res.min_transfer_amount === "0"
              ? "已更新全局最低提醒数量为 0（全部非零）"
              : `已更新全局最低提醒数量为 ≥ ${disp}（低于此数量的小额将过滤）`,
            "ok"
          );
        }
        await refreshAll(true);
      } catch (e) {
        handleControlError(e);
      }
    });
  }

  async function saveWhaleThresholds() {
    if (!ensureUnlocked()) return;
    await withButtonBusy($("btn-save-whale"), "保存中...", async () => {
      const usd = $("input-whale-usd").value.trim();
      const amount = $("input-whale-amount").value.trim();
      try {
        const res = await apiFetch("/api/control/whale", {
          method: "POST",
          body: JSON.stringify({ usd: usd || "0", amount: amount || "0" }),
        });
        setFieldDirty("whaleUsd", "input-whale-usd", false);
        setFieldDirty("whaleAmt", "input-whale-amount", false);
        toast(
          `大额阈值已更新（USD: ${res.whale_threshold_usd || "关闭"} / 数量: ${res.whale_threshold_amount || "关闭"}）`,
          "ok"
        );
        await refreshAll(true);
      } catch (e) {
        handleControlError(e);
      }
    });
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
    await withButtonBusy($("btn-save-types"), "保存中...", async () => {
      try {
        const res = await apiFetch("/api/control/types", {
          method: "POST",
          body: JSON.stringify({ types }),
        });
        setNotifyTypesDirty(false);
        syncNotifyTypeChips(res.notify_types);
        toast(`已保存通知交易类型过滤（共 ${res.notify_types.length} 种）`, "ok");
        await refreshAll(true);
      } catch (e) {
        handleControlError(e);
      }
    });
  }

  async function saveReportHours(raw, triggerBtn = $("btn-save-report")) {
    if (!ensureUnlocked()) return;
    await withButtonBusy(triggerBtn, "保存中...", async () => {
      const hours = String(raw ?? "").trim();
      try {
        const res = await apiFetch("/api/control/report", {
          method: "POST",
          body: JSON.stringify({ hours: hours || "off" }),
        });
        setFieldDirty("report", "input-report-hours", false);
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
    });
  }

  async function submitBackfill() {
    if (!ensureUnlocked()) return;
    const blocks = Number($("input-backfill-blocks").value);
    if (!Number.isInteger(blocks) || blocks < 1 || blocks > 10000) {
      toast("回溯区块数必须在 1 ～ 10,000 之间", "warn");
      return;
    }
    await withButtonBusy($("btn-backfill-submit"), "回溯中...", async () => {
      try {
        const res = await apiFetch("/api/control/backfill", {
          method: "POST",
          body: JSON.stringify({
            blocks,
            token_address: state.backfillTarget.tokenAddress || undefined,
            notify: false,
          }),
        });
        const rep = res.report;
        const scope = state.backfillTarget.symbol
          ? `${state.backfillTarget.symbol} `
          : "全部代币 ";
        closeModal("backfill-modal");
        toast(
          `${scope}回溯完成 (#${formatInt(rep.from_block)} → #${formatInt(rep.to_block)})：扫描 ${rep.scanned_logs} 条，新增入库 ${rep.inserted_events} 笔`,
          "ok"
        );
        await refreshAll(true);
      } catch (e) {
        handleControlError(e);
      }
    });
  }

  async function saveTokenMin() {
    if (!ensureUnlocked() || !state.tokenMinTarget) return;
    await withButtonBusy($("btn-token-min-save"), "保存中...", async () => {
      const val = $("input-token-min").value.trim() || "0";
      try {
        const res = await apiFetch("/api/control/min", {
          method: "POST",
          body: JSON.stringify({
            amount: val,
            token_address: state.tokenMinTarget.addr,
          }),
        });
        const norm = res.min_transfer_amount || "0";
        toast(
          norm === "0"
            ? `已恢复 ${state.tokenMinTarget.sym} 跟随全局阈值`
            : `已设置 ${state.tokenMinTarget.sym} 小额过滤门槛为 ≥ ${formatThresholdDisplay(norm)} ${state.tokenMinTarget.sym}`,
          "ok"
        );
        closeModal("token-min-modal");
        await refreshAll(true);
      } catch (e) {
        handleControlError(e);
      }
    });
  }

  async function addToken(address, triggerBtn = $("btn-add-token"), minAmount = "") {
    if (!ensureUnlocked() || state.tokenOpInFlight) return;
    const addr = String(address || "").trim();
    const minStr = String(minAmount || "").trim();
    if (!addr) {
      toast("请输入 BSC ERC-20 合约地址或粘贴浏览器链接", "warn");
      return;
    }
    state.tokenOpInFlight = true;
    const siblingBtn = $("btn-switch-token");
    if (siblingBtn && siblingBtn !== triggerBtn) siblingBtn.disabled = true;
    try {
      await withButtonBusy(triggerBtn, "链上校验中...", async () => {
        try {
          const payload = { address: addr };
          if (minStr) payload.min_transfer_amount = minStr;
          const tok = await apiFetch("/api/control/tokens", {
            method: "POST",
            body: JSON.stringify(payload),
          });
          if (triggerBtn === $("btn-add-token")) {
            $("input-add-token").value = "";
            if ($("input-add-token-min")) $("input-add-token-min").value = "";
          }
          const eff = tok.effective_min_transfer_amount || "0";
          const minTip =
            eff !== "0" ? `，过滤门槛 ≥ ${formatThresholdDisplay(eff)} ${tok.symbol}` : "";
          toast(`已追加监控：${tok.symbol} (${tok.name})${minTip}，WS 已自动热更新`, "ok");
          await refreshAll(true);
        } catch (e) {
          handleControlError(e);
        }
      });
    } finally {
      state.tokenOpInFlight = false;
      if (siblingBtn && siblingBtn !== triggerBtn && siblingBtn.dataset.busy !== "1") {
        siblingBtn.disabled = !state.authConfigured;
      }
    }
  }

  async function switchToken(address, minAmount = "", triggerBtn = $("btn-switch-token")) {
    if (!ensureUnlocked() || state.tokenOpInFlight) return;
    const addr = String(address || "").trim();
    const minStr = String(minAmount || "").trim();
    if (!addr) {
      toast("请输入要切换的 BSC ERC-20 合约地址或粘贴浏览器链接", "warn");
      return;
    }
    const enabledTokens = (state.tokens || []).filter((t) => t.enabled);
    if (enabledTokens.length > 1) {
      const names = enabledTokens.map((t) => t.symbol).join("、");
      const ok = await askConfirm({
        title: "确认切换为单币监控",
        desc: `当前同时监控 ${enabledTokens.length} 个代币（${names}）。执行「一键无缝切换」将停用其他代币并仅保留新目标（历史数据不丢失，随时可切回）。`,
        okText: "确认切换",
        danger: false,
      });
      if (!ok) return;
    }

    state.tokenOpInFlight = true;
    const siblingBtn = $("btn-add-token");
    if (siblingBtn && siblingBtn !== triggerBtn) siblingBtn.disabled = true;
    try {
      await withButtonBusy(triggerBtn, "无缝切换中...", async () => {
        try {
          const payload = { address: addr, auto_resume: true };
          if (minStr) payload.min_transfer_amount = minStr;
          const res = await apiFetch("/api/control/tokens/switch", {
            method: "POST",
            body: JSON.stringify(payload),
          });
          if (triggerBtn === $("btn-switch-token")) {
            $("input-add-token").value = "";
            if ($("input-add-token-min")) $("input-add-token-min").value = "";
          }
          // Reset feed & summary token filters if pinned to an old disabled token
          if (state.feedFilters.token && state.feedFilters.token !== res.address) {
            state.feedFilters.token = "";
            syncFeedFilterControls();
          }
          if (state.summaryToken && state.summaryToken !== res.address) {
            state.summaryToken = "";
            if ($("summary-token")) $("summary-token").value = "";
          }
          const eff = res.effective_min_transfer_amount || "0";
          const headline = res.already_active
            ? `${res.symbol} 已在监控中，配置已更新`
            : `已无缝切换监控：${res.symbol} (${res.name})`;
          const parts = [headline];
          if (eff !== "0") {
            parts.push(`过滤 ≥ ${formatThresholdDisplay(eff)} ${res.symbol}`);
          } else {
            parts.push("全部非零转账");
          }
          if (Array.isArray(res.replaced_tokens) && res.replaced_tokens.length > 0) {
            parts.push(`已停用 ${res.replaced_tokens.join("、")}`);
          }
          if (Number(res.cleared_pending || 0) > 0) {
            parts.push(`清空旧队列 ${res.cleared_pending} 条`);
          }
          if (res.auto_resumed) {
            parts.push("已自动恢复推送");
          }
          toast(parts.join(" · "), "ok");
          await refreshAll(true);
        } catch (e) {
          handleControlError(e);
        }
      });
    } finally {
      state.tokenOpInFlight = false;
      if (siblingBtn && siblingBtn !== triggerBtn && siblingBtn.dataset.busy !== "1") {
        siblingBtn.disabled = !state.authConfigured;
      }
    }
  }

  async function removeToken(addr, sym, triggerBtn = null) {
    if (!ensureUnlocked()) return;
    const confirmed = await askConfirm({
      title: `确认停止监控 ${sym || shortAddr(addr)}`,
      desc: `停止后不再接收该代币的新转账提醒（历史记录仍保留在数据库中，随时可重新启用）。`,
      okText: "停止监控",
      danger: true,
    });
    if (!confirmed) return;

    await withButtonBusy(triggerBtn, "停止中...", async () => {
      try {
        await apiFetch(`/api/control/tokens/${encodeURIComponent(addr)}`, {
          method: "DELETE",
        });
        toast(`已停止监控 ${sym || shortAddr(addr)}`, "ok");
        await refreshAll(true);
      } catch (e) {
        handleControlError(e);
      }
    });
  }

  async function sendTestAlert() {
    if (!ensureUnlocked()) return;
    await withButtonBusy($("btn-send-test"), "发送中...", async () => {
      try {
        const customChat = ($("input-test-chat-id")?.value || "").trim();
        const opts = customChat
          ? { method: "POST", body: JSON.stringify({ chat_id: customChat }) }
          : { method: "POST" };
        const res = await apiFetch("/api/control/test", opts);
        const dst = res.target_chat_id ? ` → ${res.target_chat_id}` : "";
        toast(`模拟测试通知已送达 Telegram${dst} (msg_id=${res.message_id || "-"})`, "ok");
      } catch (e) {
        handleControlError(e);
      }
    });
  }

  async function retryDeadLetters() {
    if (!ensureUnlocked()) return;
    await withButtonBusy($("btn-retry-dead"), "重发中...", async () => {
      try {
        const res = await apiFetch("/api/control/queue/retry", { method: "POST" });
        toast(`已将 ${res.retried} 条失败消息重新加入发送队列（已自动套用当前目标 Chat ID）`, "ok");
        await Promise.all([refreshAll(true), loadDeadLetters()]);
      } catch (e) {
        handleControlError(e);
      }
    });
  }

  async function retrySingleDeadLetter(id, triggerBtn = null) {
    if (!ensureUnlocked()) return;
    await withButtonBusy(triggerBtn, "重发中...", async () => {
      try {
        await apiFetch(`/api/control/queue/retry/${encodeURIComponent(id)}`, { method: "POST" });
        toast(`死信 #${id} 已重新加入发送队列（自动套用当前目标 Chat ID）`, "ok");
        await Promise.all([refreshAll(true), loadDeadLetters()]);
      } catch (e) {
        handleControlError(e);
      }
    });
  }

  async function clearDeadLetters() {
    if (!ensureUnlocked()) return;
    const cnt = state.overview?.stats?.queue?.dead_letter ?? state.deadLetters.length;
    const confirmed = await askConfirm({
      title: "确认清空全部死信消息",
      desc: `即将永久删除当前死信队列中的全部 ${cnt} 条失败记录，清空后无法再一键重发。确认继续吗？`,
      okText: "确认清空",
      danger: true,
    });
    if (!confirmed) return;

    await withButtonBusy($("btn-clear-dead"), "清空中...", async () => {
      try {
        const res = await apiFetch("/api/control/queue/dead", { method: "DELETE" });
        toast(`已清空 ${res.deleted} 条死信记录`, "ok");
        await Promise.all([refreshAll(true), loadDeadLetters()]);
      } catch (e) {
        handleControlError(e);
      }
    });
  }

  function handleControlError(e) {
    if (e && e.status === 401) {
      state.unlocked = false;
      state.adminToken = "";
      clearStoredToken();
      updateAuthUI();
      openAuthModal();
    }
    toast(e.message || "操作失败", "err");
  }

  function stopAutoRefresh() {
    if (state.refreshTimer) {
      clearTimeout(state.refreshTimer);
      state.refreshTimer = null;
    }
  }

  function scheduleNextRefresh() {
    stopAutoRefresh();
    const interval = Number(state.uiPrefs.refreshMs) || 0;
    if (!state.autoRefresh || interval <= 0 || document.hidden) return;
    state.refreshTimer = setTimeout(async () => {
      state.refreshTimer = null;
      if (!state.autoRefresh || document.hidden) return;
      await refreshAll(true);
      scheduleNextRefresh();
    }, interval);
  }

  function startAutoRefresh() {
    scheduleNextRefresh();
  }

  function applyFeedFilterChange(debounced = false) {
    state.seenTransferKeys = new Set();
    state.initializedFeed = false;
    syncFeedFilterControls();
    syncHash(false);
    if (state.searchDebounceTimer) clearTimeout(state.searchDebounceTimer);
    if (debounced) {
      state.searchDebounceTimer = setTimeout(() => loadTransfers(false), 250);
    } else {
      loadTransfers(false);
    }
  }

  function bindEvents() {
    document.querySelectorAll(".nav-item").forEach((btn) => {
      btn.addEventListener("click", () => switchView(btn.dataset.view, true));
    });

    window.addEventListener("hashchange", () => applyRouteFromHash(false));
    window.addEventListener("popstate", () => applyRouteFromHash(false));
    document.addEventListener("visibilitychange", () => {
      if (document.hidden) {
        stopAutoRefresh();
      } else if (state.autoRefresh) {
        refreshAll(true).finally(() => scheduleNextRefresh());
      }
    });

    // Appearance: Theme Cycle + Display & Brightness Settings Popover
    $("btn-theme-cycle").addEventListener("click", () => {
      const idx = VALID_THEMES.indexOf(state.uiPrefs.theme);
      state.uiPrefs.theme = VALID_THEMES[(idx + 1) % VALID_THEMES.length];
      applyUiPrefs(true);
      toast(`已切换外观主题：${THEME_META[state.uiPrefs.theme].full}`, "ok");
    });

    $("btn-display-settings").addEventListener("click", (e) => {
      e.stopPropagation();
      toggleDisplayPopover();
    });
    $("btn-close-display").addEventListener("click", closeDisplayPopover);

    document.querySelectorAll("[data-set-theme]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const next = btn.dataset.setTheme;
        if (!VALID_THEMES.includes(next)) return;
        state.uiPrefs.theme = next;
        applyUiPrefs(true);
      });
    });

    $("range-brightness").addEventListener("input", () => {
      state.uiPrefs.brightness = clampBrightness($("range-brightness").value);
      applyUiPrefs(true);
    });

    document.querySelectorAll("[data-brightness]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.uiPrefs.brightness = clampBrightness(btn.dataset.brightness);
        applyUiPrefs(true);
      });
    });

    document.querySelectorAll("[data-set-density]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.uiPrefs.density = btn.dataset.setDensity === "compact" ? "compact" : "comfortable";
        applyUiPrefs(true);
      });
    });

    document.querySelectorAll("[data-set-fontsize]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const next = btn.dataset.setFontsize;
        if (!["sm", "md", "lg"].includes(next)) return;
        state.uiPrefs.fontSize = next;
        applyUiPrefs(true);
      });
    });

    document.querySelectorAll("[data-set-refresh]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const ms = Number(btn.dataset.setRefresh);
        if (!VALID_REFRESH_MS.includes(ms)) return;
        state.uiPrefs.refreshMs = ms;
        if (ms > 0) state.uiPrefs.lastActiveRefreshMs = ms;
        applyUiPrefs(true);
        if (ms > 0) {
          startAutoRefresh();
        } else {
          stopAutoRefresh();
        }
      });
    });

    $("btn-reset-display").addEventListener("click", () => {
      state.uiPrefs = defaultUiPrefs();
      applyUiPrefs(true);
      startAutoRefresh();
      toast("已恢复默认外观与亮度设置", "ok");
    });

    // Close display popover on outside click & keep anchored on resize/scroll
    document.addEventListener("mousedown", (e) => {
      const pop = $("display-popover");
      const btn = $("btn-display-settings");
      if (pop.classList.contains("open") && !pop.contains(e.target) && !btn.contains(e.target)) {
        closeDisplayPopover();
      }
    });
    window.addEventListener("resize", () => {
      if ($("display-popover").classList.contains("open")) positionDisplayPopover();
    });
    window.addEventListener(
      "scroll",
      () => {
        const backTop = $("btn-back-top");
        if (backTop) backTop.classList.toggle("visible", window.scrollY > 360);
        if ($("display-popover").classList.contains("open") && window.innerWidth > 640) {
          positionDisplayPopover();
        }
      },
      { passive: true }
    );
    $("btn-back-top").addEventListener("click", () => {
      window.scrollTo({ top: 0, behavior: "smooth" });
    });

    $("btn-refresh").addEventListener("click", () => refreshAll(false));
    $("btn-reconnect-now").addEventListener("click", () => refreshAll(false));
    $("btn-auto-refresh").addEventListener("click", () => {
      if (state.uiPrefs.refreshMs > 0) {
        state.uiPrefs.lastActiveRefreshMs = state.uiPrefs.refreshMs;
        state.uiPrefs.refreshMs = 0;
        applyUiPrefs(true);
        stopAutoRefresh();
      } else {
        const restored = VALID_REFRESH_MS.includes(state.uiPrefs.lastActiveRefreshMs) && state.uiPrefs.lastActiveRefreshMs > 0
          ? state.uiPrefs.lastActiveRefreshMs
          : 5000;
        state.uiPrefs.refreshMs = restored;
        applyUiPrefs(true);
        startAutoRefresh();
      }
    });
    $("btn-sound").addEventListener("click", () => {
      state.soundEnabled = !state.soundEnabled;
      $("sound-label").textContent = `提示音：${state.soundEnabled ? "开" : "关"}`;
      $("btn-sound").classList.toggle("is-active", state.soundEnabled);
      if (state.soundEnabled) playChime(false);
    });

    $("btn-quick-check").addEventListener("click", () => runActiveDiagnostics(false, true));
    $("btn-panel-check").addEventListener("click", () => runActiveDiagnostics(false, true));
    $("btn-export-csv").addEventListener("click", exportCsv);
    $("btn-retry-dead").addEventListener("click", retryDeadLetters);
    $("btn-clear-dead").addEventListener("click", clearDeadLetters);

    // Dirty-state tracking + Enter-key submit on control inputs
    $("input-min-amount").addEventListener("input", () => {
      setFieldDirty("min", "input-min-amount", true);
    });
    $("input-min-amount").addEventListener("keydown", (e) => {
      if (e.key === "Enter") saveGlobalMin($("input-min-amount").value, $("btn-save-min"));
    });
    $("input-whale-usd").addEventListener("input", () => {
      setFieldDirty("whaleUsd", "input-whale-usd", true);
    });
    $("input-whale-usd").addEventListener("keydown", (e) => {
      if (e.key === "Enter") saveWhaleThresholds();
    });
    $("input-whale-amount").addEventListener("input", () => {
      setFieldDirty("whaleAmt", "input-whale-amount", true);
    });
    $("input-whale-amount").addEventListener("keydown", (e) => {
      if (e.key === "Enter") saveWhaleThresholds();
    });
    $("input-report-hours").addEventListener("input", () => {
      setFieldDirty("report", "input-report-hours", true);
    });
    $("input-report-hours").addEventListener("keydown", (e) => {
      if (e.key === "Enter") saveReportHours($("input-report-hours").value, $("btn-save-report"));
    });
    $("input-test-chat-id").addEventListener("keydown", (e) => {
      if (e.key === "Enter") sendTestAlert();
    });

    // Analytics period & token filters
    document.querySelectorAll("[data-summary-hours]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.summaryHours = Number(btn.dataset.summaryHours) || 24;
        syncAnalyticsControls();
        syncHash(false);
        loadSummary();
      });
    });
    $("summary-token").addEventListener("change", () => {
      state.summaryToken = $("summary-token").value;
      syncHash(false);
      loadSummary();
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
        syncHash(false);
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
        "地址簿规则已保存",
        $("btn-save-address")
      );
      if (ok) {
        $("input-addr-address").value = "";
        $("input-addr-label").value = "";
        setAddressFormMode("label");
      }
    });
    $("input-addr-label").addEventListener("keydown", (e) => {
      if (e.key === "Enter") $("btn-save-address").click();
    });
    $("btn-reset-address-form").addEventListener("click", () => {
      $("input-addr-address").value = "";
      $("input-addr-label").value = "";
      setAddressFormMode("label");
    });

    // Address quick modal (closes ONLY itself, keeping Transfer Detail Drawer open!)
    $("btn-addr-modal-cancel").addEventListener("click", () => closeModal("address-modal"));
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
        "地址规则已更新",
        $("btn-addr-modal-save")
      );
      if (ok) closeModal("address-modal");
    });
    $("input-modal-addr-label").addEventListener("keydown", (e) => {
      if (e.key === "Enter") $("btn-addr-modal-save").click();
    });

    // Backfill modal
    $("btn-backfill-all").addEventListener("click", () => openBackfillModal(null, null));
    $("btn-backfill-cancel").addEventListener("click", () => closeModal("backfill-modal"));
    $("btn-backfill-submit").addEventListener("click", submitBackfill);
    $("input-backfill-blocks").addEventListener("keydown", (e) => {
      if (e.key === "Enter") submitBackfill();
    });
    document.querySelectorAll(".preset-backfill").forEach((btn) => {
      btn.addEventListener("click", () => {
        $("input-backfill-blocks").value = btn.dataset.blocks;
      });
    });

    // Confirm modal
    $("btn-confirm-cancel").addEventListener("click", () => closeModal("confirm-modal"));
    $("btn-confirm-ok").addEventListener("click", () => {
      const res = state.confirmResolver;
      state.confirmResolver = null;
      $("confirm-modal").classList.remove("open");
      if (res) res(true);
    });

    // Auth modal + Password visibility toggle
    $("btn-toggle-token-vis").addEventListener("click", () => {
      const input = $("input-admin-token");
      setAdminTokenVisible(input.type === "password");
      input.focus();
    });
    $("btn-auth").addEventListener("click", async () => {
      if (state.unlocked) {
        state.unlocked = false;
        state.adminToken = "";
        clearStoredToken();
        updateAuthUI();
        toast("已锁定网页控制权限", "ok");
        const tasks = [refreshAll(true)];
        if (state.activeView === "health") {
          tasks.push(loadDeadLetters(), runActiveDiagnostics(true, false));
        }
        await Promise.all(tasks);
      } else {
        openAuthModal();
      }
    });
    $("btn-banner-unlock").addEventListener("click", openAuthModal);
    $("btn-modal-cancel").addEventListener("click", () => closeModal("auth-modal"));
    $("btn-modal-submit").addEventListener("click", submitAdminToken);
    $("input-admin-token").addEventListener("keydown", (e) => {
      if (e.key === "Enter") submitAdminToken();
    });

    // Token min modal
    $("btn-token-min-cancel").addEventListener("click", () => closeModal("token-min-modal"));
    $("btn-token-min-save").addEventListener("click", saveTokenMin);
    $("input-token-min").addEventListener("keydown", (e) => {
      if (e.key === "Enter") saveTokenMin();
    });
    document.querySelectorAll(".preset-token-min").forEach((btn) => {
      btn.addEventListener("click", () => {
        $("input-token-min").value = btn.dataset.tokenMin || "0";
        $("input-token-min").focus();
      });
    });

    $("btn-drawer-close").addEventListener("click", closeDrawer);
    ["auth-modal", "token-min-modal", "address-modal", "backfill-modal", "confirm-modal"].forEach(
      (id) => {
        $(id).addEventListener("click", (e) => {
          if (e.target === $(id)) closeModal(id);
        });
      }
    );
    $("transfer-drawer").addEventListener("click", (e) => {
      if (e.target === $("transfer-drawer")) closeDrawer();
    });

    // Controls
    $("btn-toggle-pause").addEventListener("click", togglePause);
    $("btn-send-test").addEventListener("click", sendTestAlert);
    $("btn-save-min").addEventListener("click", () =>
      saveGlobalMin($("input-min-amount").value, $("btn-save-min"), false)
    );
    if ($("btn-save-min-all")) {
      $("btn-save-min-all").addEventListener("click", () =>
        saveGlobalMin($("input-min-amount").value, $("btn-save-min-all"), true)
      );
    }
    document.querySelectorAll(".preset-min").forEach((btn) => {
      btn.addEventListener("click", () => saveGlobalMin(btn.dataset.min, btn, false));
    });

    $("btn-save-whale").addEventListener("click", saveWhaleThresholds);

    document.querySelectorAll("#notify-type-chips .type-chip").forEach((chip) => {
      chip.addEventListener("click", () => {
        chip.classList.toggle("active");
        setNotifyTypesDirty(true);
      });
    });
    $("btn-types-all").addEventListener("click", () => {
      syncNotifyTypeChips(ALL_TYPES);
      setNotifyTypesDirty(true);
    });
    $("btn-types-dex").addEventListener("click", () => {
      syncNotifyTypeChips(["buy", "sell"]);
      setNotifyTypesDirty(true);
    });
    $("btn-reset-types").addEventListener("click", () => {
      syncNotifyTypeChips(state.overview?.notify_types || ALL_TYPES);
      setNotifyTypesDirty(false);
    });
    $("btn-save-types").addEventListener("click", saveNotifyTypes);

    $("btn-save-report").addEventListener("click", () =>
      saveReportHours($("input-report-hours").value, $("btn-save-report"))
    );
    document.querySelectorAll(".preset-report").forEach((btn) => {
      btn.addEventListener("click", () => saveReportHours(btn.dataset.hours, btn));
    });

    if ($("btn-switch-token")) {
      $("btn-switch-token").addEventListener("click", () =>
        switchToken(
          $("input-add-token").value,
          $("input-add-token-min") ? $("input-add-token-min").value : "",
          $("btn-switch-token")
        )
      );
    }
    $("btn-add-token").addEventListener("click", () =>
      addToken(
        $("input-add-token").value,
        $("btn-add-token"),
        $("input-add-token-min") ? $("input-add-token-min").value : ""
      )
    );
    $("input-add-token").addEventListener("keydown", (e) => {
      if (e.key === "Enter") {
        switchToken(
          $("input-add-token").value,
          $("input-add-token-min") ? $("input-add-token-min").value : "",
          $("btn-switch-token") || $("btn-add-token")
        );
      }
    });
    if ($("input-add-token-min")) {
      $("input-add-token-min").addEventListener("keydown", (e) => {
        if (e.key === "Enter") {
          switchToken(
            $("input-add-token").value,
            $("input-add-token-min").value,
            $("btn-switch-token") || $("btn-add-token")
          );
        }
      });
    }

    // Feed server-side filters + clear search button
    $("filter-search").addEventListener("input", () => {
      state.feedFilters.q = $("filter-search").value;
      syncSearchClearButton();
      applyFeedFilterChange(true);
    });
    $("btn-clear-search").addEventListener("click", () => {
      $("filter-search").value = "";
      state.feedFilters.q = "";
      syncSearchClearButton();
      applyFeedFilterChange(false);
      $("filter-search").focus();
    });
    $("filter-token").addEventListener("change", () => {
      state.feedFilters.token = $("filter-token").value;
      applyFeedFilterChange(false);
    });
    $("filter-type").addEventListener("change", () => {
      state.feedFilters.type = $("filter-type").value;
      applyFeedFilterChange(false);
    });
    $("filter-limit").addEventListener("change", () => {
      state.feedFilters.limit = Number($("filter-limit").value) || 50;
      applyFeedFilterChange(false);
    });
    $("toggle-whale-only").addEventListener("click", () => {
      state.feedFilters.whaleOnly = !state.feedFilters.whaleOnly;
      applyFeedFilterChange(false);
    });
    $("toggle-watched-only").addEventListener("click", () => {
      state.feedFilters.watchedOnly = !state.feedFilters.watchedOnly;
      applyFeedFilterChange(false);
    });
    $("toggle-hide-filtered").addEventListener("click", () => {
      state.feedFilters.hideFiltered = !state.feedFilters.hideFiltered;
      applyFeedFilterChange(false);
    });
    const resetAllFeedFilters = () => {
      state.feedFilters = {
        q: "",
        token: "",
        type: "",
        limit: 50,
        whaleOnly: false,
        watchedOnly: false,
        hideFiltered: false,
      };
      applyFeedFilterChange(false);
    };
    $("btn-clear-filters").addEventListener("click", resetAllFeedFilters);

    // Global keyboard shortcuts & keyboard accessibility for transfer rows
    document.addEventListener("keydown", (e) => {
      if (e.key === "Escape") {
        closeTopmostOverlay();
        return;
      }
      if (
        (e.key === "Enter" || e.key === " ") &&
        document.activeElement &&
        document.activeElement.matches("tr[data-tx-key]")
      ) {
        e.preventDefault();
        openTransferDrawer(document.activeElement.dataset.txKey);
        return;
      }
      if (
        e.key === "/" &&
        !hasAnyOverlayOpen() &&
        !["INPUT", "TEXTAREA", "SELECT"].includes(document.activeElement?.tagName)
      ) {
        e.preventDefault();
        switchView("feed", true);
        $("filter-search").focus();
      }
    });

    // Delegated clicks
    document.addEventListener("click", async (e) => {
      const legendBtn = e.target.closest("[data-filter-type]");
      if (legendBtn) {
        const t = legendBtn.dataset.filterType;
        state.feedFilters.type = state.feedFilters.type === t ? "" : t;
        applyFeedFilterChange(false);
        return;
      }

      const copyBtn = e.target.closest("[data-copy]");
      if (copyBtn) {
        e.stopPropagation();
        copyText(copyBtn.dataset.copy, copyBtn.dataset.label || "内容", copyBtn);
        return;
      }

      const actBtn = e.target.closest("[data-action]");
      if (actBtn) {
        e.stopPropagation();
        const action = actBtn.dataset.action;
        const addr = actBtn.dataset.addr;

        if (action === "goto-health") {
          closeDrawer();
          switchView("health", true);
        } else if (action === "clear-all-filters") {
          resetAllFeedFilters();
        } else if (action === "ribbon-filter-token") {
          const target = String(addr || "").toLowerCase();
          state.feedFilters.token = state.feedFilters.token === target ? "" : target;
          if (state.activeView !== "feed") {
            state.seenTransferKeys = new Set();
            state.initializedFeed = false;
            syncFeedFilterControls();
            switchView("feed", true);
          } else {
            applyFeedFilterChange(false);
          }
        } else if (action === "retry-single-dead") {
          const deadId = Number(actBtn.dataset.id);
          if (Number.isInteger(deadId) && deadId > 0) {
            await retrySingleDeadLetter(deadId, actBtn);
          }
        } else if (action === "inspect-addr-feed") {
          state.feedFilters.q = addr;
          state.feedFilters.type = "";
          state.feedFilters.whaleOnly = false;
          state.feedFilters.watchedOnly = false;
          if (state.activeView === "analytics" && state.summaryToken) {
            state.feedFilters.token = state.summaryToken;
          }
          state.seenTransferKeys = new Set();
          state.initializedFeed = false;
          syncFeedFilterControls();
          switchView("feed", true);
        } else if (action === "switch-token") {
          await switchToken(addr, "", actBtn);
        } else if (action === "remove-token") {
          await removeToken(addr, actBtn.dataset.sym, actBtn);
        } else if (action === "enable-token") {
          await addToken(addr, actBtn);
        } else if (action === "token-min") {
          if (!ensureUnlocked()) return;
          state.tokenMinTarget = { addr, sym: actBtn.dataset.sym || "Token" };
          const globalMin = state.overview?.min_transfer_amount || "0";
          const globalDesc =
            globalMin === "0"
              ? "0（全部非零）"
              : `≥ ${formatThresholdDisplay(globalMin)}`;
          $("token-min-title").textContent = `设置 ${state.tokenMinTarget.sym} 小额过滤数量`;
          if ($("token-min-desc")) {
            $("token-min-desc").textContent =
              `低于此数量的小额转账将自动过滤不推送（支持 1000 / 10k / 5万）。输入 0 恢复跟随全局阈值（当前全局：${globalDesc}）。`;
          }
          $("input-token-min").value = actBtn.dataset.cur || "0";
          $("token-min-modal").classList.add("open");
          setTimeout(() => $("input-token-min").focus(), 40);
        } else if (action === "backfill-token") {
          openBackfillModal(addr, actBtn.dataset.sym || "Token");
        } else if (action === "edit-address") {
          const rule = findRuleByAddress(addr);
          $("input-addr-address").value = rule ? rule.checksum_address : addr;
          $("input-addr-label").value = rule?.label || "";
          setAddressFormMode(
            rule?.is_watched ? "watch" : rule?.is_ignored ? "ignore" : "label"
          );
          $("input-addr-label").focus();
        } else if (action === "delete-address") {
          await deleteAddressRule(addr, actBtn.dataset.label, actBtn);
        } else if (action === "quick-label") {
          await openAddressModal(addr);
        } else if (
          action === "quick-watch" ||
          action === "quick-unwatch" ||
          action === "quick-ignore" ||
          action === "quick-unignore"
        ) {
          if (!ensureUnlocked()) return;
          // Refresh addresses first so we never clobber an existing label added from Telegram or another tab
          await loadAddresses();
          const existing = findRuleByAddress(addr);
          const is_watched = action === "quick-watch";
          const is_ignored = action === "quick-ignore";
          const msgMap = {
            "quick-watch": `已将 ${shortAddr(addr)} 加入重点盯盘`,
            "quick-unwatch": `已取消 ${shortAddr(addr)} 的重点盯盘`,
            "quick-ignore": `已屏蔽 ${shortAddr(addr)} 的提醒通知`,
            "quick-unignore": `已恢复 ${shortAddr(addr)} 的提醒通知`,
          };
          await upsertAddressRule(
            {
              address: addr,
              label: existing?.label || null,
              is_watched,
              is_ignored,
            },
            msgMap[action],
            actBtn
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
    applyUiPrefs(false);
    bindEvents();
    applyRouteFromHash(true, true);
    const startupTasks = [refreshAll(true), loadAddresses()];
    if (state.activeView === "health") {
      startupTasks.push(runActiveDiagnostics(true, false));
    }
    await Promise.all(startupTasks);
    // Re-sync token selects in case route hash specified a token before tokens loaded
    syncFeedFilterControls();
    syncAnalyticsControls();
    await verifyStoredToken();
    startAutoRefresh();
  }

  init();
})();
