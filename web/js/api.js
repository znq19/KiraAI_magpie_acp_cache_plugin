/* API client for KiraAI kira_magpie_acp_cache sidebar Command Deck. */
(function (global) {
  "use strict";

  const API_BASE = "/api/plugin/kira_magpie_acp_cache";

  async function requestJson(path, options) {
    const opts = Object.assign(
      {
        credentials: "include",
        headers: { "Content-Type": "application/json" },
      },
      options || {}
    );
    const resp = await fetch(API_BASE + path, opts);
    let data = null;
    try {
      data = await resp.json();
    } catch (_err) {
      data = null;
    }
    if (!resp.ok) {
      const detail = (data && (data.detail || data.error)) || ("HTTP " + resp.status);
      throw new Error(detail);
    }
    return data;
  }

  global.ACPCacheApi = {
    avatarUrl: API_BASE + "/avatar",
    getStatus: function () {
      return requestJson("/status", { method: "GET" });
    },
    resetSession: function (sid) {
      return requestJson("/reset", {
        method: "POST",
        body: JSON.stringify({ sid: sid }),
      });
    },
    resetAllSessions: function () {
      return requestJson("/reset", {
        method: "POST",
        body: JSON.stringify({ all: true }),
      });
    },
    resetBreaker: function (name) {
      const body = name ? { name: name } : { all: true };
      return requestJson("/breaker/reset", {
        method: "POST",
        body: JSON.stringify(body),
      });
    },
    updateSettings: function (patch) {
      return requestJson("/settings", {
        method: "POST",
        body: JSON.stringify(patch || {}),
      });
    },
  };
})(window);
