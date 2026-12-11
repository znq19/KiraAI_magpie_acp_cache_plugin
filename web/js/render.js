/* DOM rendering helpers for KiraAI kira_magpie_acp_cache sidebar dashboard. */
(function (global) {
  "use strict";

  const EFFORT_HINTS = {
    default: "default：跟随 Magpie / 模型默认配置，不做额外覆盖。",
    minimal: "minimal：极速低思考，适合高频闲聊，首字与整轮最快。",
    low: "low：轻量思考（日常推荐，可显著缩短 Gemini 4 思考等待时间）。",
    medium: "medium：速度与推理质量均衡，适合日常 + 工具调用。",
    high: "high：深度思考，适合复杂推理与长链任务。",
    xhigh: "xhigh：极限深度思考，耗时最长。",
  };

  const MODE_META = {
    warm_hit: { label: "热命中", cls: "pill-ok" },
    continuation: { label: "续跑", cls: "pill-info" },
    cold_start: { label: "冷启动", cls: "pill-warn" },
    passthrough: { label: "透传", cls: "pill-muted" },
  };

  const REASON_LABELS = {
    initial: "首次建账",
    system_changed: "System Prompt 变化",
    session_cleared: "会话清空",
    ksm_summary_reset: "KSM 摘要重置",
    idle_expired: "空闲超时",
    max_turns: "达最大轮数",
    max_chars: "达字符上限",
    max_media: "达图片上限",
    previous_error: "上轮报错恢复",
    incomplete_tool_turn: "工具中断恢复",
    non_user_tail: "非用户尾消息",
  };

  function el(tag, className, text) {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (text !== undefined && text !== null) node.textContent = String(text);
    return node;
  }

  function formatDuration(sec) {
    const s = Math.max(0, Number(sec) || 0);
    if (s < 60) return s + " 秒";
    const m = Math.floor(s / 60);
    const rem = s % 60;
    if (m < 60) return m + " 分 " + rem + " 秒";
    const h = Math.floor(m / 60);
    return h + " 小时 " + (m % 60) + " 分";
  }

  function formatTime(ts) {
    if (!ts) return "--";
    const d = new Date(ts * 1000);
    const hh = String(d.getHours()).padStart(2, "0");
    const mm = String(d.getMinutes()).padStart(2, "0");
    const ss = String(d.getSeconds()).padStart(2, "0");
    return hh + ":" + mm + ":" + ss;
  }

  function formatInt(n) {
    if (n === null || n === undefined) return "--";
    return Number(n).toLocaleString();
  }

  function renderStatus(data, state) {
    const summary = data.summary || {};
    const settings = data.settings || {};
    const health = data.health || [];

    const versionBadge = document.getElementById("version-badge");
    if (versionBadge && data.version) {
      versionBadge.textContent = "v" + data.version;
    }

    const statusPill = document.getElementById("status-pill");
    if (statusPill) {
      const trippedCount = health.filter(function (h) { return h.tripped; }).length;
      if (!settings.enabled) {
        statusPill.className = "pill pill-muted";
        statusPill.textContent = "总开关已关闭";
      } else if (trippedCount > 0) {
        statusPill.className = "pill pill-danger";
        statusPill.textContent = "部分接管已熔断 (" + trippedCount + ")";
      } else if (!settings.enable_ledger) {
        statusPill.className = "pill pill-warn";
        statusPill.textContent = "仅思考档位 / 账本关";
      } else {
        statusPill.className = "pill pill-ok";
        statusPill.textContent = "运行中";
      }
    }

    // KPI 1: Cache Hit Rate
    const kpiCache = document.getElementById("kpi-cache-rate");
    const kpiCacheSub = document.getElementById("kpi-cache-sub");
    if (kpiCache) {
      kpiCache.textContent =
        summary.avg_cache_hit_rate !== null && summary.avg_cache_hit_rate !== undefined
          ? summary.avg_cache_hit_rate.toFixed(1) + "%"
          : "--";
    }
    if (kpiCacheSub) {
      if (summary.usage_samples > 0) {
        const lastRate =
          summary.last_cache_hit_rate !== null && summary.last_cache_hit_rate !== undefined
            ? summary.last_cache_hit_rate.toFixed(1) + "%"
            : "--";
        kpiCacheSub.textContent =
          "最近一轮 " + lastRate + " · 样本 " + summary.usage_samples + " 次";
      } else {
        kpiCacheSub.textContent = "等待首轮用量统计";
      }
    }

    // KPI 2: Session Reuse Rate
    const kpiReuse = document.getElementById("kpi-reuse-rate");
    const kpiReuseSub = document.getElementById("kpi-reuse-sub");
    if (kpiReuse) {
      kpiReuse.textContent =
        summary.total_requests > 0
          ? Number(summary.session_reuse_rate || 0).toFixed(1) + "%"
          : "--";
    }
    if (kpiReuseSub) {
      kpiReuseSub.textContent =
        "热命中 " + (summary.warm_hits || 0) +
        " · 续跑 " + (summary.continuations || 0) +
        " · 冷启 " + (summary.cold_starts || 0);
    }

    // KPI 3: Active Sessions
    const kpiSessions = document.getElementById("kpi-sessions");
    const kpiSessionsSub = document.getElementById("kpi-sessions-sub");
    if (kpiSessions) kpiSessions.textContent = String(summary.active_sessions || 0);
    if (kpiSessionsSub) {
      kpiSessionsSub.textContent =
        "KSM 增量 " + (summary.ksm_deltas_synced || 0) +
        " · msg_id 同步 " + (summary.msg_id_syncs || 0);
    }

    // KPI 4: Thinking Effort & Hook Health
    const kpiEffort = document.getElementById("kpi-effort");
    const kpiEffortSub = document.getElementById("kpi-effort-sub");
    if (kpiEffort) kpiEffort.textContent = settings.thinking_effort || "default";
    if (kpiEffortSub) {
      const activeHooks = health.filter(function (h) { return h.active && !h.tripped; }).length;
      kpiEffortSub.textContent = "传输接管正常 " + activeHooks + "/" + health.length;
    }

    // Effort pills
    const effort = settings.thinking_effort || "default";
    document.querySelectorAll("#effort-pills .effort-btn").forEach(function (btn) {
      btn.classList.toggle("active", btn.dataset.effort === effort);
    });
    const effortHint = document.getElementById("effort-hint");
    if (effortHint) {
      effortHint.textContent = EFFORT_HINTS[effort] || EFFORT_HINTS.default;
    }

    // Switches
    document.querySelectorAll("input[type='checkbox'][data-setting]").forEach(function (input) {
      const key = input.dataset.setting;
      if (key in settings) {
        input.checked = Boolean(settings[key]);
      }
    });

    // Numeric inputs (do not overwrite while user is typing)
    const maxTurnsInput = document.getElementById("input-max-turns");
    if (maxTurnsInput && document.activeElement !== maxTurnsInput && !state.numericDirty) {
      maxTurnsInput.value = String(settings.max_cached_turns || 25);
    }
    const idleInput = document.getElementById("input-idle-seconds");
    if (idleInput && document.activeElement !== idleInput && !state.numericDirty) {
      idleInput.value = String(settings.idle_reset_seconds ?? 300);
    }

    renderSessions(data.sessions || []);
    renderEvents(data.recent_events || []);
    renderBreakers(health, summary.resets_by_reason || {});
  }

  function renderSessions(sessions) {
    const tbody = document.getElementById("sessions-tbody");
    const badge = document.getElementById("sessions-count-badge");
    if (badge) badge.textContent = sessions.length + " 个会话";
    if (!tbody) return;
    tbody.textContent = "";

    if (!sessions.length) {
      const tr = el("tr");
      const td = el("td", "empty-cell", "暂无活跃 ACP 会话，发一条消息后将自动显示。");
      td.colSpan = 7;
      tr.appendChild(td);
      tbody.appendChild(tr);
      return;
    }

    sessions.forEach(function (s) {
      const tr = el("tr");

      tr.appendChild(el("td", "mono", s.sid || "-"));
      tr.appendChild(el("td", "", s.provider || "-"));
      tr.appendChild(el("td", "", (s.turn_count || 0) + " 轮 / " + (s.wire_msgs || 0) + " 条"));

      const charsK = ((s.total_chars || 0) / 1000).toFixed(1) + "k 字符";
      const mediaText = s.media_kb > 0 ? " · " + s.media_kb + " KB 图" : "";
      tr.appendChild(el("td", "", charsK + mediaText));

      tr.appendChild(el("td", "", formatDuration(s.idle_seconds)));

      const tdStatus = el("td");
      if (s.dirty) {
        tdStatus.appendChild(el("span", "pill pill-danger", "待重建"));
      } else {
        tdStatus.appendChild(el("span", "pill pill-ok", s.has_ksm_summary ? "保活 · KSM" : "保活中"));
      }
      tr.appendChild(tdStatus);

      const tdAct = el("td", "col-action");
      const btn = el("button", "btn btn-secondary btn-sm", "重置");
      btn.type = "button";
      btn.dataset.resetSid = s.sid;
      tdAct.appendChild(btn);
      tr.appendChild(tdAct);

      tbody.appendChild(tr);
    });
  }

  function renderEvents(events) {
    const tbody = document.getElementById("events-tbody");
    const badge = document.getElementById("events-count-badge");
    if (badge) badge.textContent = events.length + " 条";
    if (!tbody) return;
    tbody.textContent = "";

    if (!events.length) {
      const tr = el("tr");
      const td = el("td", "empty-cell", "尚无请求记录。");
      td.colSpan = 5;
      tr.appendChild(td);
      tbody.appendChild(tr);
      return;
    }

    events.forEach(function (ev) {
      const tr = el("tr");
      tr.appendChild(el("td", "mono", formatTime(ev.ts)));

      const sidCell = el("td", "mono", ev.sid || "-");
      if (ev.model) sidCell.title = ev.model;
      tr.appendChild(sidCell);

      const tdMode = el("td");
      const meta = MODE_META[ev.mode] || { label: ev.mode || "-", cls: "pill-muted" };
      const label = ev.status === "error" ? meta.label + " (异常)" : meta.label;
      const pill = el("span", "pill " + (ev.status === "error" ? "pill-danger" : meta.cls), label);
      if (ev.reason) {
        pill.title = "原因: " + (REASON_LABELS[ev.reason] || ev.reason);
      }
      tdMode.appendChild(pill);
      if (ev.ksm_deltas > 0) {
        const dTag = el("span", "pill pill-info", " +" + ev.ksm_deltas + " KSM");
        dTag.style.marginLeft = "4px";
        tdMode.appendChild(dTag);
      }
      tr.appendChild(tdMode);

      tr.appendChild(el("td", "mono", ev.effort || "default"));

      let usageText = "--";
      if (ev.input_tokens) {
        const rate = ev.hit_rate !== null && ev.hit_rate !== undefined ? " (" + ev.hit_rate.toFixed(1) + "%)" : "";
        usageText = formatInt(ev.cached_tokens || 0) + " / " + formatInt(ev.input_tokens) + rate;
      }
      tr.appendChild(el("td", "mono", usageText));

      tbody.appendChild(tr);
    });
  }

  function renderBreakers(health, resetsByReason) {
    const box = document.getElementById("breakers-list");
    if (box) {
      box.textContent = "";
      if (!health.length) {
        box.appendChild(el("div", "empty-cell", "未检测到已挂载传输接管点。"));
      } else {
        health.forEach(function (h) {
          const row = el("div", "breaker-row");
          const meta = el("div", "breaker-meta");
          meta.appendChild(el("div", "breaker-name mono", h.name));
          const subText = h.last_error
            ? "成功 " + h.total_ok + " · 失败 " + h.total_failures + " · " + h.last_error
            : "成功 " + h.total_ok + " · 失败 " + h.total_failures;
          const sub = el("div", "breaker-sub", subText);
          if (h.last_error) sub.title = h.last_error;
          meta.appendChild(sub);
          row.appendChild(meta);

          const right = el("div", "breaker-right");
          if (h.tripped) {
            right.appendChild(el("span", "pill pill-danger", "已熔断"));
            const btn = el("button", "btn btn-secondary btn-sm", "重置");
            btn.type = "button";
            btn.dataset.resetBreaker = h.name;
            right.appendChild(btn);
          } else if (h.active) {
            right.appendChild(el("span", "pill pill-ok", "已生效"));
          } else {
            right.appendChild(el("span", "pill pill-muted", "旁路"));
          }
          row.appendChild(right);
          box.appendChild(row);
        });
      }
    }

    const resetsBox = document.getElementById("resets-summary");
    if (resetsBox) {
      resetsBox.textContent = "";
      const keys = Object.keys(resetsByReason || {});
      if (!keys.length) {
        resetsBox.textContent = "冷启动/重置原因统计：暂无记录";
      } else {
        resetsBox.appendChild(el("span", "", "冷启动统计："));
        keys.forEach(function (k) {
          const label = (REASON_LABELS[k] || k) + " × " + resetsByReason[k];
          resetsBox.appendChild(el("span", "pill pill-muted", label));
        });
      }
    }
  }

  global.ACPCacheRender = {
    renderStatus: renderStatus,
  };
})(window);
