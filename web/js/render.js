/* DOM rendering helpers for KiraAI kira_magpie_acp_cache sidebar Command Deck. */
(function (global) {
  "use strict";

  const GAUGE_CIRC = 2 * Math.PI * 48;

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
    session_deleted: "会话已删除",
    session_memory_written: "会话历史重写",
    manual_reset: "手动重置",
    idle_expired: "空闲超时",
    max_turns: "达最大轮数",
    max_chars: "达字符上限",
    max_media: "达图片上限",
    previous_error: "上轮报错恢复",
    incomplete_tool_turn: "工具中断恢复",
    non_user_tail: "非用户尾消息",
    step_shape_mismatch: "步进形态重建",
    context_overflow: "上游超限自愈",
  };

  function el(tag, className, text) {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (text !== undefined && text !== null) node.textContent = String(text);
    return node;
  }

  function formatDuration(sec) {
    const s = Math.max(0, Number(sec) || 0);
    if (s < 60) return s + "s";
    const m = Math.floor(s / 60);
    const rem = s % 60;
    if (m < 60) return m + "m " + rem + "s";
    return Math.floor(m / 60) + "h " + (m % 60) + "m";
  }

  function formatTime(ts) {
    if (!ts) return "--";
    const d = new Date(ts * 1000);
    return (
      String(d.getHours()).padStart(2, "0") +
      ":" +
      String(d.getMinutes()).padStart(2, "0") +
      ":" +
      String(d.getSeconds()).padStart(2, "0")
    );
  }

  function formatTokens(n) {
    const v = Number(n) || 0;
    if (v >= 1000000) return (v / 1000000).toFixed(2) + "M";
    if (v >= 1000) return (v / 1000).toFixed(1) + "k";
    return String(v);
  }

  function formatMatchReason(reason) {
    if (!reason || reason === "unmatched") return "未命中规则";
    if (reason.startsWith("prefix:")) return "前缀 " + reason.slice(7);
    if (reason.startsWith("provider_keyword:")) return "关键词 " + reason.slice(17);
    if (reason.startsWith("base_url:")) return "URL 匹配";
    if (reason.startsWith("excluded_model:")) return "已排除模型";
    if (reason.startsWith("excluded_provider:")) return "已排除提供商";
    return reason;
  }

  function renderDiagnostics(data) {
    const host = document.getElementById("diag-banners");
    if (!host) return;
    host.textContent = "";

    const settings = data.settings || {};
    const health = data.health || [];
    const summary = data.summary || {};
    const models = data.matched_models || [];
    const resets = summary.resets_by_reason || {};

    if (!settings.enabled) {
      const b = el("div", "diag-banner warn");
      const left = el("div", "diag-left", "插件总开关当前已关闭，所有 agy-cli 请求正原样透传。");
      const btn = el("button", "btn btn-primary btn-sm", "立即开启加速");
      btn.type = "button";
      btn.dataset.quickEnable = "1";
      b.appendChild(left);
      b.appendChild(btn);
      host.appendChild(b);
    }

    const tripped = health.filter(function (h) { return h.tripped; });
    if (tripped.length > 0) {
      const b = el("div", "diag-banner danger");
      const names = tripped.map(function (h) { return h.name; }).join(", ");
      const left = el("div", "diag-left", "传输接管熔断保护已触发：" + names + "（已安全旁路回退原生客户端）。");
      const btn = el("button", "btn btn-danger btn-sm", "重置熔断");
      btn.type = "button";
      btn.dataset.quickResetBreakers = "1";
      b.appendChild(left);
      b.appendChild(btn);
      host.appendChild(b);
    }

    if ((resets.system_changed || 0) >= 2) {
      const b = el("div", "diag-banner warn");
      b.appendChild(
        el(
          "div",
          "diag-left",
          "检测到 " +
            resets.system_changed +
            " 次因 System Prompt 变化触发冷启动：请检查 KiraAI 设置中 dynamic_prompt_position / memory_prompt_position 是否保持为 latest_user。"
        )
      );
      host.appendChild(b);
    }

    if (settings.enabled && models.length > 0 && !models.some(function (m) { return m.matched; })) {
      const b = el("div", "diag-banner info");
      b.appendChild(
        el(
          "div",
          "diag-left",
          "当前 KiraAI 已配置 " +
            models.length +
            " 个模型，但尚无模型命中默认前缀（agy-cli/）。若使用自定义 Magpie 路由名，可在「高级预算阈值与自定义匹配规则」中添加关键词或 Base URL。"
        )
      );
      host.appendChild(b);
    }
  }

  function renderSparkChart(events) {
    const host = document.getElementById("spark-chart");
    if (!host) return;
    host.textContent = "";

    const slice = (events || []).slice(0, 24).reverse();
    if (!slice.length) {
      host.appendChild(
        el("div", "spark-empty", "发送消息后，这里将实时绘制每轮 Prompt Cache 命中柱状图")
      );
      return;
    }

    slice.forEach(function (ev) {
      const col = el("div", "spark-col");
      const modeKey = ev.status === "error" ? "error" : (ev.mode || "passthrough");
      let pct = 0;
      if (ev.hit_rate !== null && ev.hit_rate !== undefined) {
        pct = Math.max(0, Math.min(100, Number(ev.hit_rate)));
      } else if (modeKey === "warm_hit" || modeKey === "continuation") {
        pct = 70;
      } else if (modeKey === "cold_start") {
        pct = 14;
      } else {
        pct = 20;
      }

      const modeLabel = (MODE_META[ev.mode] && MODE_META[ev.mode].label) || ev.mode || "-";
      const tipParts = [
        formatTime(ev.ts) + " · " + (ev.sid || "-"),
        "模式: " + modeLabel + (ev.reason ? " (" + (REASON_LABELS[ev.reason] || ev.reason) + ")" : ""),
        "档位: " + (ev.effort || "default"),
      ];
      if (ev.model) tipParts.push("模型: " + ev.model);
      if (ev.input_tokens) {
        tipParts.push(
          "缓存: " +
            formatTokens(ev.cached_tokens || 0) +
            " / " +
            formatTokens(ev.input_tokens) +
            " (" +
            (ev.hit_rate !== null && ev.hit_rate !== undefined ? ev.hit_rate.toFixed(1) + "%" : "--") +
            ")"
        );
      }
      col.title = tipParts.join("\n");

      const bar = el("div", "spark-bar " + modeKey);
      bar.style.height = Math.max(8, Math.round(pct * 0.84)) + "%";
      col.appendChild(bar);

      const labelText =
        ev.hit_rate !== null && ev.hit_rate !== undefined
          ? Math.round(ev.hit_rate) + "%"
          : (modeKey === "cold_start" ? "0%" : "-");
      col.appendChild(el("span", "spark-pct", labelText));
      host.appendChild(col);
    });
  }

  function renderStatus(data, state) {
    const summary = data.summary || {};
    const settings = data.settings || {};
    const health = data.health || [];

    const versionBadge = document.getElementById("version-badge");
    if (versionBadge && data.version) versionBadge.textContent = "v" + data.version;

    const statusPill = document.getElementById("status-pill");
    const statusText = document.getElementById("status-pill-text");
    if (statusPill && statusText) {
      const trippedCount = health.filter(function (h) { return h.tripped; }).length;
      if (!settings.enabled) {
        statusPill.className = "pill pill-muted";
        statusText.textContent = "总开关已关闭";
      } else if (trippedCount > 0) {
        statusPill.className = "pill pill-danger";
        statusText.textContent = "接管已熔断 (" + trippedCount + ")";
      } else if (!settings.enable_ledger) {
        statusPill.className = "pill pill-warn";
        statusText.textContent = "仅思考档位";
      } else {
        statusPill.className = "pill pill-ok";
        statusText.textContent = "加速运行中";
      }
    }

    // Radial Cache Gauge
    const avgRate =
      summary.avg_cache_hit_rate !== null && summary.avg_cache_hit_rate !== undefined
        ? Number(summary.avg_cache_hit_rate)
        : null;
    const gaugeVal = document.getElementById("kpi-cache-rate");
    const gaugeArc = document.getElementById("gauge-arc");
    if (gaugeVal) gaugeVal.textContent = avgRate !== null ? avgRate.toFixed(1) + "%" : "--";
    if (gaugeArc) {
      const pct = avgRate !== null ? Math.max(0, Math.min(100, avgRate)) : 0;
      gaugeArc.style.strokeDashoffset = String(GAUGE_CIRC * (1 - pct / 100));
    }

    const lastRateEl = document.getElementById("kpi-last-rate");
    if (lastRateEl) {
      lastRateEl.textContent =
        summary.last_cache_hit_rate !== null && summary.last_cache_hit_rate !== undefined
          ? Number(summary.last_cache_hit_rate).toFixed(1) + "%"
          : "--";
    }
    const savedEl = document.getElementById("kpi-saved-tokens");
    if (savedEl) savedEl.textContent = formatTokens(summary.usage_cache_read_total || 0);
    const samplesEl = document.getElementById("kpi-samples");
    if (samplesEl) samplesEl.textContent = (summary.usage_samples || 0) + " 次";

    // Mini KPIs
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

    const kpiSessions = document.getElementById("kpi-sessions");
    const kpiSessionsSub = document.getElementById("kpi-sessions-sub");
    if (kpiSessions) kpiSessions.textContent = String(summary.active_sessions || 0);
    if (kpiSessionsSub) {
      kpiSessionsSub.textContent =
        "KSM 增量 " + (summary.ksm_deltas_synced || 0) +
        " · msg_id 同步 " + (summary.msg_id_syncs || 0);
    }

    const kpiEffort = document.getElementById("kpi-effort");
    const kpiEffortSub = document.getElementById("kpi-effort-sub");
    if (kpiEffort) kpiEffort.textContent = settings.thinking_effort || "default";
    if (kpiEffortSub) {
      const okHooks = health.filter(function (h) { return h.active && !h.tripped; }).length;
      kpiEffortSub.textContent = "传输接管健康 " + okHooks + "/" + health.length;
    }

    // Effort deck active state
    const effort = settings.thinking_effort || "default";
    document.querySelectorAll("#effort-deck .effort-card").forEach(function (card) {
      card.classList.toggle("active", card.dataset.effort === effort);
    });

    // Switches
    document.querySelectorAll("input[type='checkbox'][data-setting]").forEach(function (input) {
      const key = input.dataset.setting;
      if (key in settings) input.checked = Boolean(settings[key]);
    });

    // Advanced drawer fields (skip while user is editing)
    if (!state.advDirty) {
      setInputValue("input-max-turns", settings.max_cached_turns ?? 0);
      setInputValue("input-idle-seconds", settings.idle_reset_seconds ?? 0);
      setInputValue("input-max-chars", settings.max_ledger_chars ?? 0);
      setInputValue("input-max-media", settings.max_media_mb ?? 0);
      setInputValue("input-ksm-max", settings.ksm_delta_max_items ?? 0);
      setInputValue("input-prefixes", (settings.model_prefixes || []).join(", "));
      setInputValue("input-extra-kw", (settings.extra_provider_keywords || []).join(", "));
      setInputValue("input-extra-urls", (settings.extra_base_urls || []).join(", "));
      setInputValue("input-excl-models", (settings.exclude_models || []).join(", "));
    }

    renderDiagnostics(data);
    renderSparkChart(data.recent_events || []);
    renderSessions(data.sessions || [], settings);
    renderEvents(data.recent_events || [], state.eventFilter || "all");
    renderModels(data.matched_models || []);
    renderBreakers(health, summary.resets_by_reason || {});
  }

  function setInputValue(id, value) {
    const inp = document.getElementById(id);
    if (inp && document.activeElement !== inp) {
      inp.value = String(value);
    }
  }

  function renderSessions(sessions, settings) {
    const tbody = document.getElementById("sessions-tbody");
    const badge = document.getElementById("sessions-count-badge");
    if (badge) badge.textContent = sessions.length + " 个会话";
    if (!tbody) return;
    tbody.textContent = "";

    if (!sessions.length) {
      const tr = el("tr");
      const td = el("td", "empty-cell", "暂无活跃 ACP 会话，在聊天中发一条消息后将自动点亮。");
      td.colSpan = 7;
      tr.appendChild(td);
      tbody.appendChild(tr);
      return;
    }

    const maxTurns = Number(settings.max_cached_turns) || 0;
    const idleLimit = Number(settings.idle_reset_seconds) || 0;

    sessions.forEach(function (s) {
      const tr = el("tr");
      tr.appendChild(el("td", "mono", s.sid || "-"));
      tr.appendChild(el("td", "", s.provider || "-"));

      // Turn counter / optional progress meter
      const tdTurns = el("td");
      if (maxTurns > 0) {
        const turnPct = Math.min(100, Math.round(((s.turn_count || 0) / maxTurns) * 100));
        const m1 = el("div", "meter");
        const t1 = el("div", "meter-text");
        t1.appendChild(el("span", "mono", (s.turn_count || 0) + " / " + maxTurns + " 轮"));
        t1.appendChild(el("span", "", (s.wire_msgs || 0) + " 条"));
        const trk1 = el("div", "meter-track");
        const fill1 = el("div", "meter-fill" + (turnPct >= 85 ? " warn" : ""));
        fill1.style.width = turnPct + "%";
        trk1.appendChild(fill1);
        m1.appendChild(t1);
        m1.appendChild(trk1);
        tdTurns.appendChild(m1);
      } else {
        tdTurns.appendChild(
          el("span", "mono", (s.turn_count || 0) + " 轮 · " + (s.wire_msgs || 0) + " 条")
        );
      }
      tr.appendChild(tdTurns);

      // Idle duration / optional TTL countdown meter
      const tdIdle = el("td");
      if (idleLimit > 0) {
        const idlePct = Math.min(100, Math.round(((s.idle_seconds || 0) / idleLimit) * 100));
        const m2 = el("div", "meter");
        const t2 = el("div", "meter-text");
        t2.appendChild(el("span", "mono", formatDuration(s.idle_seconds)));
        t2.appendChild(el("span", "", "/ " + formatDuration(idleLimit)));
        const trk2 = el("div", "meter-track");
        const fill2 = el("div", "meter-fill" + (idlePct >= 75 ? " warn" : ""));
        fill2.style.width = idlePct + "%";
        trk2.appendChild(fill2);
        m2.appendChild(t2);
        m2.appendChild(trk2);
        tdIdle.appendChild(m2);
      } else {
        tdIdle.appendChild(el("span", "mono", formatDuration(s.idle_seconds) + "（不限时）"));
      }
      tr.appendChild(tdIdle);

      const charsText = ((s.total_chars || 0) / 1000).toFixed(1) + "k 字符";
      const mediaText = s.media_kb > 0 ? " · " + s.media_kb + " KB" : "";
      tr.appendChild(el("td", "mono", charsText + mediaText));

      const tdStatus = el("td");
      if (s.dirty) {
        tdStatus.appendChild(el("span", "pill pill-danger", "待重建"));
      } else {
        tdStatus.appendChild(el("span", "pill pill-ok", "保活中"));
      }
      tr.appendChild(tdStatus);

      const tdAct = el("td", "col-action");
      const btn = el("button", "btn btn-glass btn-sm", "重置");
      btn.type = "button";
      btn.dataset.resetSid = s.sid;
      tdAct.appendChild(btn);
      tr.appendChild(tdAct);

      tbody.appendChild(tr);
    });
  }

  function renderEvents(events, filter) {
    const tbody = document.getElementById("events-tbody");
    if (!tbody) return;
    tbody.textContent = "";

    const filtered = (events || []).filter(function (ev) {
      if (filter === "all") return true;
      if (filter === "error") return ev.status === "error";
      return ev.mode === filter && ev.status !== "error";
    });

    if (!filtered.length) {
      const tr = el("tr");
      const td = el("td", "empty-cell", filter === "all" ? "尚无请求记录。" : "该筛选条件下暂无记录。");
      td.colSpan = 5;
      tr.appendChild(td);
      tbody.appendChild(tr);
      return;
    }

    filtered.forEach(function (ev) {
      const tr = el("tr");
      tr.appendChild(el("td", "mono", formatTime(ev.ts)));

      const tdSid = el("td");
      tdSid.appendChild(el("span", "mono", ev.sid || "-"));
      if (ev.model) {
        const sub = el("span", "sub-mono mono", ev.model);
        sub.title = ev.model;
        tdSid.appendChild(sub);
      }
      tr.appendChild(tdSid);

      const tdMode = el("td");
      const meta = MODE_META[ev.mode] || { label: ev.mode || "-", cls: "pill-muted" };
      const isErr = ev.status === "error";
      const pill = el("span", "pill " + (isErr ? "pill-danger" : meta.cls), isErr ? meta.label + "·异常" : meta.label);
      if (ev.reason) pill.title = "原因：" + (REASON_LABELS[ev.reason] || ev.reason);
      tdMode.appendChild(pill);
      if (ev.ksm_deltas > 0) {
        const kTag = el("span", "pill pill-info", "+" + ev.ksm_deltas + " KSM");
        kTag.style.marginLeft = "4px";
        tdMode.appendChild(kTag);
      }
      tr.appendChild(tdMode);

      tr.appendChild(el("td", "mono", ev.effort || "default"));

      let usageText = "--";
      if (ev.input_tokens) {
        const rate =
          ev.hit_rate !== null && ev.hit_rate !== undefined
            ? " (" + Number(ev.hit_rate).toFixed(1) + "%)"
            : "";
        usageText = formatTokens(ev.cached_tokens || 0) + " / " + formatTokens(ev.input_tokens) + rate;
      }
      tr.appendChild(el("td", "mono", usageText));
      tbody.appendChild(tr);
    });
  }

  function renderModels(models) {
    const host = document.getElementById("models-list");
    const badge = document.getElementById("models-count-badge");
    const matchedCount = models.filter(function (m) { return m.matched; }).length;
    if (badge) badge.textContent = matchedCount + " / " + models.length + " 已纳管";
    if (!host) return;
    host.textContent = "";

    if (!models.length) {
      host.appendChild(el("div", "empty-cell", "未扫描到已配置的 LLM 模型（发消息时仍会自动按前缀匹配）。"));
      return;
    }

    models.slice(0, 12).forEach(function (m) {
      const row = el("div", "list-row");
      const meta = el("div", "list-meta");
      const title = el("div", "list-title mono", m.model_name || m.model_id);
      title.title = m.model_name || "";
      meta.appendChild(title);
      const subText = (m.provider_name || m.provider_id) + (m.base_url ? " · " + m.base_url : "");
      const sub = el("div", "list-sub", subText);
      sub.title = subText;
      meta.appendChild(sub);
      row.appendChild(meta);

      const right = el("div", "list-right");
      if (m.matched) {
        const p = el("span", "pill pill-ok", "已纳管");
        p.title = formatMatchReason(m.reason);
        right.appendChild(p);
      } else if (m.reason && m.reason.startsWith("excluded_")) {
        right.appendChild(el("span", "pill pill-warn", "已排除"));
      } else {
        right.appendChild(el("span", "pill pill-muted", "透传"));
      }
      row.appendChild(right);
      host.appendChild(row);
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
          const row = el("div", "list-row");
          const meta = el("div", "list-meta");
          meta.appendChild(el("div", "list-title mono", h.name));
          const subText = h.last_error
            ? "成功 " + h.total_ok + " · 失败 " + h.total_failures + " · " + h.last_error
            : "成功 " + h.total_ok + " · 失败 " + h.total_failures;
          const sub = el("div", "list-sub", subText);
          if (h.last_error) sub.title = h.last_error;
          meta.appendChild(sub);
          row.appendChild(meta);

          const right = el("div", "list-right");
          if (h.tripped) {
            right.appendChild(el("span", "pill pill-danger", "已熔断"));
            const btn = el("button", "btn btn-glass btn-sm", "重置");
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
          resetsBox.appendChild(
            el("span", "pill pill-muted", (REASON_LABELS[k] || k) + " × " + resetsByReason[k])
          );
        });
      }
    }
  }

  global.ACPCacheRender = {
    renderStatus: renderStatus,
    renderEvents: renderEvents,
  };
})(window);
