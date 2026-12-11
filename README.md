# Magpie 反重力缓存加速（`kira_magpie_acp_cache`）

> 专为 **KiraAI** 搭配 **Magpie 本地 Antigravity CLI 插件（`agy-cli` / ACP）** 打造的一键提速与 Prompt Cache 保活插件。  
> **作者**：`znq19` ｜ **适用框架**：KiraAI `>= 3.2.0`（已按最新 `v3.4.2` 规范开发与审计）

---

## 一句话看懂它解决什么问题

当你把 Magpie 的 **Antigravity (local agy CLI)**（`agy-cli/*` 模型，如 `agy-cli/gemini-4-hydrogen`、`agy-cli/gemini-4-neon`）接到 KiraAI 上聊天时，经常会遇到两个让人抓狂的现象：

1. **永远 0% 缓存**：聊了十几句，后台日志和 Token 统计永远显示 `Cached tokens: 0 (0.0%)`。
2. **每句话都要等 30–40 多秒**：明明只是回一句「呜呜呜」，却像每次重启一样卡半分钟。

### 为什么会这样？（小白也能懂的原理）

普通中转 API 是「无状态」的，但 Magpie 的 `agy-cli` 底层走的是 **有状态的 `agy acp` 活会话** —— 只有当下一轮发过去的**系统提示词 + 历史消息前缀一字不差**时，`agy-cli` 才会复用活着的进程并命中 Google Prompt Cache。

而在 KiraAI 的正常聊天里，有 **4 个机制** 会让历史消息每一轮都在变：
1. **滑动窗口 1 轮 1 滑**：满 10 轮后每聊 1 句就从开头踢掉最早 1 句 → 第一条消息每轮都变 → `agy-cli` 每次都以为是全新对话，被迫重新开 `agy` 进程（+6–9 秒）并死等 6 秒 MCP 工具预加载（+6 秒），缓存归零！
2. **临时 `<system_reminder>` 被丢弃**：发给模型时塞了时间和记忆提示，存库时不存 → 下一轮历史对不上 → 缓存归零！
3. **发完消息后改写历史**：KiraAI 发完 QQ 后会往自己刚说的 `<msg>` 里补写 `message_id="..."`，而 `kira_session_merger`（KSM）会给历史加 `[source:...]` 前缀并穿插其他群的消息 → 历史对不上 → 缓存归零！
4. **流式缓存统计漏读（显示假象）**：`agy-cli` 把真实缓存数放在 Anthropic SSE 末尾的 `message_delta` 里，而 KiraAI 原生流式客户端只读了开头 `message_start`，导致**即使命中了 90% 缓存，日志也依然显示 0%**！

### 装上本插件后的效果对比

| 指标 | 优化前 | 装上本插件后 |
|---|---|---|
| 活会话复用（省掉 `session/new` + 6s MCP 等待） | 每轮重开（白等 ~12–15 秒） | **90%+ 轮次直接复用（0 秒）** |
| Prompt Cache 命中率 | 0%（全量重算 45K+ tokens） | **85%–95%+ 命中** |
| 日常聊天思考耗时（可选切 `low`/`medium`） | 默认 `high`（每句想 15–19 秒） | **可自由切换（`low` 约 2–4 秒）** |
| KiraAI 日志 / Token 统计缓存显示 | 永远显示 `0.0%` | **实时显示真实命中率** |
| **综合单轮耗时** | **30–42 秒** | **3–8 秒**（配合关闭脱敏更佳） |

---

## 核心特性

- **零配置自动识别**：自动识别所有 `agy-cli/*`、`antigravity-acp/*`、`antigravity/*` 模型，**不挑提供商名称**，同时兼容 Anthropic 格式（`/v1/messages`）与 OpenAI 格式（`/v1/chat/completions`）；也支持在配置里为 Magpie 自定义路由组添加关键词或 Base URL。
- **严格追加会话账本（Append-Only Ledger）**：为每个聊天会话（群聊/私聊隔离）维护严格只追加的发送账本，彻底屏蔽滑动窗口、临时 `<system_reminder>` 丢弃与 `add_message_ids` 改写对 ACP 活会话的破坏。
- **完整无损兼容 `kira_session_merger`（KSM）**：
  - 其他群/私聊新聊的内容、以及 KSM 偷看池 `[msg_type: peek]` 消息，会以**增量块**自动附在本轮末尾，**不破坏前面的 Prompt Cache，也不丢失任何跨会话记忆**。
  - 自动识别 KSM 的硬重开摘要（`[前情摘要|系统注入]`）与跨会话路由（`route_hop`），无缝同步重置账本。
  - 上一轮机器人发出的 `message_id` 也会以轻量备注增量告知模型，**不影响撤回/引用自己消息**。
- **独立侧边栏 WebUI 控制台（v1.1.0 新增）**：在 KiraAI WebUI 左侧菜单提供 **`ACP 缓存`** 专属页面，实时查看平均缓存命中率、会话保活复用率、活跃会话账本列表、最近 30 条请求详情与熔断器状态；支持一键切换思考档位、热开关核心选项、单会话/全量手动重置，且修改配置时不丢失已热身缓存。
- **多档思考力度真实可切**：侧边栏控制台与插件配置页均支持 `default`（默认，走 Magpie/模型默认不做覆盖）、`minimal`、`low`、`medium`、`high`、`xhigh`，点击/保存即热生效。
- **修复流式缓存统计**：自动合并 Anthropic SSE `message_delta` 中的 `input_tokens` 与 `cache_read_input_tokens`，让 KiraAI 控制台日志和 `KiraAI_token_stats_plugin` 都能看到真实缓存命中率。
- **面向未来 Magpie 更新的高兼容性**：**完全不修改** Magpie 插件目录（`node_modules`），也**完全不修改** KiraAI 核心代码；只依赖所有有状态 ACP / Prefix Cache 协议通用的「严格追加前缀」不变量与标准协议头/字段，自带熔断保护，随时放心升级 Magpie 与 KiraAI。

---

## 三步快速安装（小白教程）

### 方式一：KiraAI 插件市场安装（发布后推荐）
在 KiraAI WebUI 的 **插件商店** 搜索 `Magpie 反重力缓存加速` 或 `kira_magpie_acp_cache`，点击安装并启用即可。

### 方式二：手动安装
1. 下载本仓库（或直接复制 `kira_magpie_acp_cache` 文件夹），放到你的 KiraAI 插件目录：
   ```text
   <你的 KiraAI 目录>/data/plugins/kira_magpie_acp_cache/
   ```
2. 重启 KiraAI（或在 WebUI 插件管理页点刷新/启用）。
3. **完成！** 只要你在 KiraAI 里用的模型名以 `agy-cli/` 开头（例如 `agy-cli/gemini-4-hydrogen`），插件会自动接管，无需任何额外配置。

---

## 推荐搭配设置（让速度再上一层楼）

本插件装好即可大幅提速并恢复缓存，如果你希望把响应压到 **3–6 秒极致体验**，建议顺手检查这 3 项（均按需自选）：

1. **在插件 WebUI 里切换「思考档位」**（`② 思考档位切换`）：
   - 默认是 `default`（完全跟随 Magpie 默认，不干预）。
   - `agy-cli/gemini-4-hydrogen` 默认会走 `high` 深度思考，普通闲聊动辄思考 2000–3000 tokens（白等 15 秒+）。
   - 日常 QQ 陪聊建议直接在插件配置里选 **`low`**（最快，2–4 秒）或 **`medium`**（速度与质量均衡），保存即生效！
2. **检查 Magpie 的「隐私脱敏（Redact）」开关**：
   - 如果你的 Magpie 开启了本地脱敏模型（`astrlink-guard`），面对 KiraAI 较长的提示词经常会触发 **2 秒超时**，每轮固定多等 2 秒。
   - 纯本地跑聊天机器人不涉及敏感代码密钥时，可在 Magpie 设置里关掉脱敏，立省 2 秒。
3. **（可选）Magpie 进程空闲保活环境变量**：
   - Magpie 的 `agy-cli` 插件默认 `AGY_BRIDGE_REUSE_IDLE_MS=60000`（空闲 60 秒后可被回收）、`AGY_BRIDGE_MAX_IDLE=2`（最多留 2 个空闲进程）。
   - 如果你同时在 3 个以上 QQ 群活跃、或者说话间隔经常在 1–4 分钟，可以在启动 Magpie 前配置系统环境变量：
     - `AGY_BRIDGE_REUSE_IDLE_MS=300000`（5 分钟，贴合 Google 缓存有效期）
     - `AGY_BRIDGE_MAX_IDLE=6`（按机器内存酌情调整）

---

## 配置项一览（全部支持 WebUI 热修改）

| 分组 | 配置项 | 默认值 | 说明 |
|---|---|---|---|
| ① 总开关与识别 | `enabled` | `true` | 插件总开关 |
| | `auto_detect` | `true` | 自动识别以 `model_prefixes` 开头的模型（如 `agy-cli/`） |
| | `model_prefixes` | `["agy-cli/", "antigravity-acp/", "antigravity/"]` | 自动匹配的模型名前缀 |
| | `extra_provider_keywords` / `extra_base_urls` | `[]` | 可选：给 Magpie 自定义路由名（不含 `agy-cli/` 前缀）指定额外匹配 |
| | `exclude_models` / `exclude_providers` | `[]` | 可选：排除不想走本插件的模型或提供商 |
| ② 思考档位 | `thinking_effort` | `default` | `default` / `minimal` / `low` / `medium` / `high` / `xhigh` |
| | `apply_effort_to_non_im` | `false` | 默认仅对主聊天生效，不影响子代理/摘要/提取等后台调用 |
| ③ 会话账本与 KSM | `enable_ledger` | `true` | 严格追加会话账本（核心缓存引擎） |
| | `max_cached_turns` | `25` | 连续命中缓存 N 轮后平滑重置开启新周期（防上下文无限增长） |
| | `idle_reset_seconds` | `300` | 会话空闲超 N 秒自动重置（对齐 5 分钟缓存 TTL，`0`=不限制） |
| | `max_ledger_chars` | `180000` | 账本安全字符上限 |
| | `max_media_mb` | `8` | 单会话账本图片内存上限（MB），防内存暴涨 |
| | `ksm_delta_sync` | `true` | 将 KSM 跨会话 / 偷看池新消息作为增量块同步，既保留记忆又不破缓存 |
| | `ksm_delta_max_items` | `12` | 单轮最多同步的跨会话增量条数 |
| | `sync_reply_message_ids` | `true` | 增量告知模型上一轮回复的 `message_id`，不改写历史原文 |
| ④ 统计与诊断 | `fix_anthropic_stream_usage` | `true` | 修复 Anthropic 流式 `message_delta` 漏读缓存计数 |
| | `debug_log` | `false` | 打印每轮命中/重置原因、KSM 增量条数等详细日志 |

---

## 生态插件兼容性清单

| 插件 / 机制 | 兼容状态 | 说明 |
|---|---|---|
| **`kira_session_merger`（KSM）** | ✅ 完整兼容 | 支持跨群/私聊合并、偷看池 `[msg_type: peek]` 增量同步、硬重开摘要检测、`route_hop` 自动重置、原生媒体引用 |
| **`kira_accelerator`（提速器）** | ✅ 完整兼容 | 与 `LLMClientProxy`、强制流式、抢先发送、HTTP 连接池复用的补丁点完全不冲突，任意加载顺序均可协同工作 |
| **`kira_plugin_kiraos`（双脑记忆）** | ✅ 完整兼容 | 记忆召回正常注入最新一轮，不因 `<system_reminder>` 丢弃而破坏缓存 |
| **`midflight_message_plugin`** | ✅ 完整兼容 | 连续步数中途消息流入（`steer` / `tool_result`）均保持同一活会话命中 |
| **`KiraAI_token_stats_plugin`** | ✅ 增强兼容 | 修复 `message_delta` 后可准确统计真实缓存命中率与节省量 |
| **`model-router` / `model-fallback`** | ✅ 完整兼容 | 永不原地修改 `request.messages`，主模型报错切换备用模型时零污染、零回滚风险 |
| **多步工具调用 & 原生发图** | ✅ 完整兼容 | 工具多步循环完整续接；图片在写入账本前完成解析，防止磁盘清理导致报错 |

---

## 如何确认插件已经生效？

1. **侧边栏专属 WebUI 控制台 & 概览页卡片**：启用后，KiraAI 左侧导航栏会出现 **`ACP 缓存`** 页面（带实时 KPI、活跃会话列表、最近请求记录、思考档位一键切换与会话重置按钮），概览页同时提供 **`ACP 缓存复用率`** 小卡片（零新增 LLM 工具，不占用任何工具 Token 预算）。
2. **查看后台日志**：连续聊 2–3 句后，观察 KiraAI 日志：
   - 第 1 句（冷启动）：`Cached tokens: 0`
   - 第 2 句起（命中缓存）：`Cached tokens: 43xxx (Cache hit rate: 85~95%)`，耗时大幅下降！
3. **排障模式**：如果发现某会话总是冷启动，可在配置里打开 `debug_log`，日志会清晰打印每次重置原因（如 `system_changed`、`idle_expired`、`ksm_summary_reset`、`max_turns`）。
   - 小提示：如果频繁看到 `system_changed`，请确认 KiraAI 设置中的「动态提示词位置（`dynamic_prompt_position`）」和「记忆提示词位置（`memory_prompt_position`）」已设为 `latest_user`（KiraAI 默认值）。

---

## 开发与自测

本插件自带完整自动化测试（涵盖滑动窗口、`<system_reminder>`、`add_message_ids`、KSM 跨会话增量与硬重开、工具循环 + 中途流入、思考档位注入、Anthropic SSE `message_delta` 修复、`kira_accelerator` 组合代理、热重载与干净卸载）：

```bash
python data/plugins/kira_magpie_acp_cache/tests/test_acp_cache.py
```

---

## License

详见仓库根目录 [LICENSE](LICENSE) — Author: `znq19`
