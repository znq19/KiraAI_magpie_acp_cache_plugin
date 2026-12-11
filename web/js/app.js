/* Main controller for KiraAI kira_magpie_acp_cache sidebar Command Deck. */
(function (global) {
  "use strict";

  const POLL_MS = 3000;
  const state = {
    timer: null,
    loading: false,
    advDirty: false,
    eventFilter: "all",
    lastData: null,
    toastTimer: null,
  };

  function syncTheme() {
    let dark = false;
    try {
      if (global.parent && global.parent !== global) {
        dark = global.parent.document.documentElement.classList.contains("dark");
      } else {
        dark = global.matchMedia("(prefers-color-scheme: dark)").matches;
      }
    } catch (_err) {
      dark = global.matchMedia("(prefers-color-scheme: dark)").matches;
    }
    document.documentElement.classList.toggle("dark", dark);
  }

  function observeParentTheme() {
    try {
      if (global.parent && global.parent !== global) {
        const obs = new MutationObserver(syncTheme);
        obs.observe(global.parent.document.documentElement, {
          attributes: true,
          attributeFilter: ["class"],
        });
      }
    } catch (_err) {
      // Cross-origin fallback uses periodic syncTheme.
    }
  }

  function initAvatar() {
    const img = document.getElementById("hero-avatar");
    if (!img) return;
    img.src = global.ACPCacheApi.avatarUrl;
    img.addEventListener("error", function () {
      img.style.visibility = "hidden";
    });
  }

  function showToast(msg) {
    const toast = document.getElementById("toast");
    if (!toast) return;
    toast.textContent = msg;
    toast.classList.add("show");
    if (state.toastTimer) clearTimeout(state.toastTimer);
    state.toastTimer = setTimeout(function () {
      toast.classList.remove("show");
    }, 2400);
  }

  async function refresh(silent) {
    if (state.loading) return;
    state.loading = true;
    try {
      const data = await global.ACPCacheApi.getStatus();
      state.lastData = data;
      global.ACPCacheRender.renderStatus(data, state);
      if (!silent) showToast("状态已刷新");
    } catch (err) {
      if (!silent) showToast("读取状态失败：" + err.message);
    } finally {
      state.loading = false;
    }
  }

  async function saveSetting(patch, successMsg) {
    try {
      const res = await global.ACPCacheApi.updateSettings(patch);
      if (!res || !res.ok) {
        showToast("保存失败：" + ((res && res.error) || "未知错误"));
      } else {
        showToast(successMsg || "设置已热生效");
      }
      await refresh(true);
    } catch (err) {
      showToast("保存失败：" + err.message);
    }
  }

  function buildDiagSummary() {
    const d = state.lastData || {};
    const s = d.summary || {};
    const cfg = d.settings || {};
    const matched = (d.matched_models || []).filter(function (m) { return m.matched; });
    return [
      "=== KiraAI Magpie ACP Cache Diagnostics ===",
      "Version: v" + (d.version || "1.1.0"),
      "Enabled: " + Boolean(cfg.enabled) + " | Ledger: " + Boolean(cfg.enable_ledger) + " | Effort: " + (cfg.thinking_effort || "default"),
      "Avg Cache Hit: " + (s.avg_cache_hit_rate != null ? s.avg_cache_hit_rate + "%" : "N/A") +
        " | Session Reuse: " + (s.session_reuse_rate || 0) + "%",
      "Requests: total=" + (s.total_requests || 0) +
        " warm=" + (s.warm_hits || 0) +
        " cont=" + (s.continuations || 0) +
        " cold=" + (s.cold_starts || 0),
      "Active Sessions: " + (s.active_sessions || 0) +
        " | KSM Deltas: " + (s.ksm_deltas_synced || 0) +
        " | msg_id Syncs: " + (s.msg_id_syncs || 0),
      "Matched Models (" + matched.length + "): " +
        (matched.map(function (m) { return m.model_name; }).join(", ") || "none"),
      "Resets: " + JSON.stringify(s.resets_by_reason || {}),
    ].join("\n");
  }

  function bindEvents() {
    const btnRefresh = document.getElementById("btn-refresh");
    if (btnRefresh) {
      btnRefresh.addEventListener("click", function () {
        refresh(false);
      });
    }

    const btnCopyDiag = document.getElementById("btn-copy-diag");
    if (btnCopyDiag) {
      btnCopyDiag.addEventListener("click", async function () {
        const text = buildDiagSummary();
        try {
          await navigator.clipboard.writeText(text);
          showToast("已复制诊断摘要到剪贴板");
        } catch (_err) {
          showToast("无法自动写入剪贴板，请检查浏览器权限");
        }
      });
    }

    const btnResetAll = document.getElementById("btn-reset-all");
    if (btnResetAll) {
      btnResetAll.addEventListener("click", async function () {
        try {
          const res = await global.ACPCacheApi.resetAllSessions();
          showToast("已重置全部会话（共 " + (res.cleared || 0) + " 个）");
          await refresh(true);
        } catch (err) {
          showToast("重置失败：" + err.message);
        }
      });
    }

    const btnResetBreakers = document.getElementById("btn-reset-breakers");
    if (btnResetBreakers) {
      btnResetBreakers.addEventListener("click", async function () {
        try {
          await global.ACPCacheApi.resetBreaker(null);
          showToast("已重置全部传输熔断器");
          await refresh(true);
        } catch (err) {
          showToast("操作失败：" + err.message);
        }
      });
    }

    // Diagnostic banner quick actions
    const diagHost = document.getElementById("diag-banners");
    if (diagHost) {
      diagHost.addEventListener("click", async function (e) {
        if (e.target.closest("[data-quick-enable]")) {
          await saveSetting({ enabled: true }, "已开启 ACP 缓存加速");
        } else if (e.target.closest("[data-quick-reset-breakers]")) {
          try {
            await global.ACPCacheApi.resetBreaker(null);
            showToast("已重置全部熔断器");
            await refresh(true);
          } catch (err) {
            showToast("操作失败：" + err.message);
          }
        }
      });
    }

    // Effort preset deck
    const effortDeck = document.getElementById("effort-deck");
    if (effortDeck) {
      effortDeck.addEventListener("click", function (e) {
        const card = e.target.closest(".effort-card");
        if (!card || !card.dataset.effort) return;
        const effort = card.dataset.effort;
        saveSetting({ thinking_effort: effort }, "思考档位已热切为 " + effort);
      });
    }

    // Switches
    document.querySelectorAll("input[type='checkbox'][data-setting]").forEach(function (input) {
      input.addEventListener("change", function () {
        const key = input.dataset.setting;
        const patch = {};
        patch[key] = input.checked;
        saveSetting(patch, "开关已保存并即时生效");
      });
    });

    // Collapsible advanced drawer
    const drawerBtn = document.getElementById("btn-toggle-advanced");
    const drawerBody = document.getElementById("advanced-body");
    if (drawerBtn && drawerBody) {
      drawerBtn.addEventListener("click", function () {
        const open = drawerBtn.getAttribute("aria-expanded") === "true";
        drawerBtn.setAttribute("aria-expanded", String(!open));
        drawerBody.hidden = open;
      });
    }

    const advIds = [
      "input-max-turns",
      "input-idle-seconds",
      "input-max-chars",
      "input-max-media",
      "input-ksm-max",
      "input-prefixes",
      "input-extra-kw",
      "input-extra-urls",
      "input-excl-models",
    ];
    advIds.forEach(function (id) {
      const inp = document.getElementById(id);
      if (inp) {
        inp.addEventListener("input", function () {
          state.advDirty = true;
        });
      }
    });

    const btnSaveAdv = document.getElementById("btn-save-advanced");
    if (btnSaveAdv) {
      btnSaveAdv.addEventListener("click", async function () {
        const getVal = function (id) {
          const n = document.getElementById(id);
          return n ? n.value : "";
        };
        state.advDirty = false;
        await saveSetting(
          {
            max_cached_turns: parseInt(getVal("input-max-turns") || "25", 10),
            idle_reset_seconds: parseInt(getVal("input-idle-seconds") || "300", 10),
            max_ledger_chars: parseInt(getVal("input-max-chars") || "180000", 10),
            max_media_mb: parseInt(getVal("input-max-media") || "8", 10),
            ksm_delta_max_items: parseInt(getVal("input-ksm-max") || "12", 10),
            model_prefixes: getVal("input-prefixes"),
            extra_provider_keywords: getVal("input-extra-kw"),
            extra_base_urls: getVal("input-extra-urls"),
            exclude_models: getVal("input-excl-models"),
          },
          "高级配置已保存并热生效"
        );
      });
    }

    // Event mode filter chips
    const filterBar = document.getElementById("event-filters");
    if (filterBar) {
      filterBar.addEventListener("click", function (e) {
        const chip = e.target.closest(".chip");
        if (!chip || !chip.dataset.filter) return;
        state.eventFilter = chip.dataset.filter;
        filterBar.querySelectorAll(".chip").forEach(function (c) {
          c.classList.toggle("active", c === chip);
        });
        if (state.lastData) {
          global.ACPCacheRender.renderEvents(state.lastData.recent_events || [], state.eventFilter);
        }
      });
    }

    // Per-session reset
    const sessionsTbody = document.getElementById("sessions-tbody");
    if (sessionsTbody) {
      sessionsTbody.addEventListener("click", async function (e) {
        const btn = e.target.closest("button[data-reset-sid]");
        if (!btn) return;
        const sid = btn.dataset.resetSid;
        try {
          await global.ACPCacheApi.resetSession(sid);
          showToast("已重置会话 " + sid);
          await refresh(true);
        } catch (err) {
          showToast("重置失败：" + err.message);
        }
      });
    }

    // Per-breaker reset
    const breakersList = document.getElementById("breakers-list");
    if (breakersList) {
      breakersList.addEventListener("click", async function (e) {
        const btn = e.target.closest("button[data-reset-breaker]");
        if (!btn) return;
        const name = btn.dataset.resetBreaker;
        try {
          await global.ACPCacheApi.resetBreaker(name);
          showToast("已重置熔断器 " + name);
          await refresh(true);
        } catch (err) {
          showToast("重置失败：" + err.message);
        }
      });
    }

    document.addEventListener("visibilitychange", function () {
      if (!document.hidden) {
        syncTheme();
        refresh(true);
      }
    });
  }

  function startPolling() {
    if (state.timer) clearInterval(state.timer);
    state.timer = setInterval(function () {
      if (!document.hidden) {
        syncTheme();
        refresh(true);
      }
    }, POLL_MS);
  }

  document.addEventListener("DOMContentLoaded", function () {
    syncTheme();
    observeParentTheme();
    initAvatar();
    bindEvents();
    refresh(true);
    startPolling();
  });
})(window);
