/* Main controller for KiraAI kira_magpie_acp_cache sidebar dashboard. */
(function (global) {
  "use strict";

  const POLL_MS = 3000;
  const state = {
    timer: null,
    loading: false,
    numericDirty: false,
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

  function bindEvents() {
    const btnRefresh = document.getElementById("btn-refresh");
    if (btnRefresh) {
      btnRefresh.addEventListener("click", function () {
        refresh(false);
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

    const effortBar = document.getElementById("effort-pills");
    if (effortBar) {
      effortBar.addEventListener("click", function (e) {
        const btn = e.target.closest(".effort-btn");
        if (!btn || !btn.dataset.effort) return;
        const effort = btn.dataset.effort;
        saveSetting({ thinking_effort: effort }, "思考档位已切换为 " + effort);
      });
    }

    document.querySelectorAll("input[type='checkbox'][data-setting]").forEach(function (input) {
      input.addEventListener("change", function () {
        const key = input.dataset.setting;
        const patch = {};
        patch[key] = input.checked;
        saveSetting(patch, "开关已保存并即时生效");
      });
    });

    const maxTurnsInput = document.getElementById("input-max-turns");
    const idleInput = document.getElementById("input-idle-seconds");
    [maxTurnsInput, idleInput].forEach(function (inp) {
      if (!inp) return;
      inp.addEventListener("input", function () {
        state.numericDirty = true;
      });
    });

    const btnSaveNumeric = document.getElementById("btn-save-numeric");
    if (btnSaveNumeric) {
      btnSaveNumeric.addEventListener("click", async function () {
        const maxTurns = parseInt((maxTurnsInput && maxTurnsInput.value) || "25", 10);
        const idleSec = parseInt((idleInput && idleInput.value) || "300", 10);
        state.numericDirty = false;
        await saveSetting(
          { max_cached_turns: maxTurns, idle_reset_seconds: idleSec },
          "阈值已保存并即时生效"
        );
      });
    }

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
    bindEvents();
    refresh(true);
    startPolling();
  });
})(window);
