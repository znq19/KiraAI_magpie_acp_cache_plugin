# Magpie 反重力缓存加速（`kira_magpie_acp_cache`）

> 专为 **KiraAI** 搭配 **Magpie 本地 Antigravity CLI 插件（`agy-cli` / ACP）** 打造的一键提速与 Prompt Cache 保活插件。  
> **作者**：`znq19` ｜ **适用框架**：KiraAI `>= 3.2.0`（已按最新 `v3.5.2` 规范开发与审计）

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
  - **统一跟随 KiraAI 真实会话生命周期**：原生监听 KiraAI `EventBus` 的 `session_memory_written` 与 `session_deleted` 事件。无论是 KSM `hard` 模式压缩重开、`/resum`、独立 ADS 压缩、`/reboot`，还是在 KiraAI WebUI 会话管理里手动清空/删单条/编辑历史，本插件都会**自动同步重置账本并释放 Token**；而正常每轮聊天与 KSM 多群时间线滑窗不会触发误重置，零冗余开关、零人工猜测。
  - 上一轮机器人发出的 `message_id` 也会以轻量备注增量告知模型，**不影响撤回/引用自己消息**。
- **零人为打断 + 上游超限自动自愈（v1.2.0 升级）**：默认全放开（不按空闲时间、轮数、字符数、图片大小提前打断缓存），最大程度吃满云端长效缓存与 Magpie 10 分钟活进程 / 6 小时恢复窗口；会话历史发生真实重写/清空/删除时自动同步重置，上游真正返回上下文超限 / 请求体过大（413）时自动重建账本自愈（普通 429 限流或网络波动不动账本，重试照样命中缓存）。老版本升级时自动完成一次性配置迁移。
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
| | `max_cached_turns` | `0` | 单周期最大缓存轮数（`0` = 不限制，默认全放开吃满缓存；可手动设 ≥2） |
| | `idle_reset_seconds` | `0` | 空闲自动重置秒数（`0` = 关闭，默认不误杀云端长效缓存与 Magpie 10 分钟活进程） |
| | `max_ledger_chars` | `0` | 账本字符上限（`0` = 不限制，依赖上游真超限时自动自愈） |
| | `max_media_mb` | `0` | 单会话图片内存上限 MB（`0` = 不限制，遇上游 413 自动自愈） |
| | `ksm_delta_sync` | `true` | 将 KSM 跨会话 / 偷看池新消息作为增量块同步，既保留记忆又不破缓存 |
| | `ksm_delta_max_items` | `0` | 单轮最多同步的跨会话增量条数（`0` = 不限制，默认完整同步所有未见增量；可手动设正整数） |
| | `sync_reply_message_ids` | `true` | 增量告知模型上一轮回复的 `message_id`，不改写历史原文 |
| ④ 统计与诊断 | `fix_anthropic_stream_usage` | `true` | 修复 Anthropic 流式 `message_delta` 漏读缓存计数 |
| | `debug_log` | `false` | 打印每轮命中/重置原因、KSM 增量条数等详细日志 |

---

## 生态插件兼容性清单

| 插件 / 机制 | 兼容状态 | 说明 |
|---|---|---|
| **`kira_session_merger`（KSM）** | ✅ 完整兼容 | 支持跨群/私聊合并、偷看池 `[msg_type: peek]` 增量同步、`hard` 模式压缩重开 / `/resum` 自动同步释放 Token、原生媒体引用 |
| **`kira_accelerator`（提速器）** | ✅ 完整兼容 | 与 `LLMClientProxy`、强制流式、抢先发送完全兼容；不再读写其私有代理缓存，任意加载顺序均可协同工作 |
| **`kira_plugin_kiraos` / `alife_memory_z`（记忆插件）** | ✅ 完整兼容 | 完整透传静态规则与每轮被动召回记忆（`persist=False`），自动记录持久化指纹避免次轮误判重复同步 |
| **`reboot_plugin` / 独立 ADS / WebUI 会话编辑** | ✅ 完整兼容 | 统一通过 KiraAI 原生 `session_memory_written` / `session_deleted` 事件感知所有真实会话重写、删除与清空，自动同步账本并释放 Token |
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
3. **排障模式**：如果发现某会话总是冷启动，可在配置里打开 `debug_log`，日志会清晰打印每次重置原因（如 `system_changed`、`session_memory_written`、`session_deleted`、`session_cleared`、`idle_expired`、`max_turns`）。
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

---

<details>
<summary><b>更新日志 / Changelog（点击展开）</b></summary>

### v1.3.0（KiraAI v3.5.2）
- **覆盖插件启用前已缓存的模型客户端**（issue #9）：新增 `ProviderManager.get_model_client`
  入口补丁，对“客户端先创建、插件后启用”的缓存实例安装外层包装；包装仍调用原框架
  guard（生命周期检查 + 媒体边界解析不绕过），并通过 active owner 动态分派热重载后的新实例。
- **移除 `_evict_stale_proxy_caches`**：不再读写 `kira_accelerator._proxy_cache` 等跨插件私有状态，
  也不再清空框架客户端缓存或关闭其他组件持有的客户端。
- **适配 v3.5.2 媒体边界**：不再在热路径调用 `resolve_media_references()`（旧框架保留兼容回退），
  由框架在 `ProviderManager` 边界统一解析后把准备好的消息交给客户端。
- **修复 Anthropic 请求体构造**：v3.5.2 的 `_build_request_body()` 删除了 `resolved_messages`
  参数（旧调用会把该参数塞进请求体并忽略 wire messages）。现在统一走原方法/原 guard 执行，
  保留流式优先、usage 提取与账本语义；3.5.2 由核心合并 Anthropic 流式用量。
- 兼容叠加包装（第三方 / accelerator `__slots__` 代理）、重复启停与卸载安全透传；
  新增 `tests/test_v352_cached_client.py`（22 项），3.4.2 / 3.5.1 / 3.5.2 全量测试通过。

### v1.2.4
- **兼容 KiraAI 3.5.0 的流式用量新形态**：`LLMStreamChunk.usage` 从 dict 变为
  `core.provider.TokenUsage`（frozen dataclass）。
  - **读**（旧代码 `final_usage.get(...)`）：不是"少记一笔"——它在**流结束后**抛
    `AttributeError`，整次 LLM 调用被判失败（`test_stream_usage_read_35.py` 在旧版复现）。
  - **写**（产出 dict）：3.5.0 的 `BaseAgentExecutor` 会执行 `usage.merge(chunk.usage)`
    ⇒ `'dict' object has no attribute 'input_tokens'`（webchat 流式/子代理路径）。
  新增 `usage_shape.py`：读两代归一；写按核心版本产出（3.4 仍是 dict，逐字节等价；
  3.5.0 产出 `TokenUsage`）。
- **请求体一行未动（缓存前缀零影响）**：`fix_anthropic_stream_usage` 两代都保留
  本插件自己的合并实现。原因不是"新旧核心语义不同"（3.5.0 也修了用量），
  而是两者的**请求构造路径不同**（核心走 `copy(request)` + 回灌
  `extra_headers/extra_body/thinking`，本插件走 `_build_request_body` 的整体 body）。
  为保证线上请求（与缓存命中）与 3.4.x **逐字节一致**，不做路径切换。
  实测：同一请求在 3.4.2 / 3.5.0 下、两条路径构造出的 Anthropic body
  哈希完全相同（文本 / 系统提示 / 图片 / max_tokens 覆盖四种场景）。
- 自检在 **3.2.0 / 3.4.2 / 3.5.0** 上均通过（新增
  `test_stream_usage_shape_matches_running_core` 写侧形态/数值/merge 三重断言 +
  `test_stream_usage_read_35.py` 读侧端到端）。

### v1.2.3
- **统一监听 KiraAI 原生会话生命周期（取代冗余摘要猜测开关）**：
  - 原生订阅 KiraAI `EventBus` 的 `session_memory_written`（跳过 `old_memory == new_memory` 的无变化写入）与 `session_deleted` 事件：无论是 WebUI 会话管理手动清空 / 删除单条消息 / 编辑历史，还是 KSM `hard_reset`、`/resum`、独立 ADS、`/reboot`、`kira_rhythm_Date` 等任意插件修改会话历史，本插件均自动精准重置账本并立即释放 Token；正常每轮聊天与 KSM 多群合并视图滑窗绝不误触发。
  - 引入按会话代次计数（generation guard）与同轮事件让出机制，彻底杜绝请求飞行途中发生异步摘要写回或清空导致旧账本回写复活的竞态问题。
  - 移除多余的 `reset_on_ksm_summary` 开关与 `summary_fp` 启发式猜测（旧配置中的该字段会自动静默忽略，升级零报错）。
- **全面兼容 `alife_memory_z`、`kira-ai-plugin-qq-enhance2`、`sustained-chat`、`payload-defense`、`kira_rhythm_Date` 等所有使用 `persist=False` 注入 `user_prompt` 的插件**：自动记录当前轮 `persist=True` 的持久化指纹，彻底消除次轮落盘剥离临时块后把本群上轮消息误判为“未见跨会话增量”重复同步进 `<context_sync>` 的问题，零改动对方逻辑、零额外 token 浪费。
- **补全 KSM 全部来源前缀格式识别**：兼容 `source_tag_mode = "compact"`（`[gm:123|群名]` / `[dm:123|昵称]`）与 `prefix` 补全字段（`[group_name: ...]` / `[user_nickname: ...]` / `[chat_type: ...]` / `[title: ...]`），避免指纹漂移重复同步。
- **取消单条增量文本 500 字硬截断**：`format_delta_line` 默认不再对长跨会话消息或识图描述做隐式截断，完整保留冷会话解冻与跨群消息原文。

### v1.2.2
- **KSM 跨会话增量条数默认不设上限**：`ksm_delta_max_items` 默认值从 `12` 调整为 **`0`（不限制）**，完整同步两轮之间所有未见过的跨群/私聊/偷看新消息，避免静默截断丢信息；仍保留在高级设置与配置项中按需手动限制（`0`–`1000`）。
- **一次性自动配置迁移**：升级到 `v1.2.2` 时，若旧配置仍为默认 `12` 则自动一次性迁移为 `0`（不限制），用户已手动自定义的其他正整数值不受影响；从 `v1.0.x` / `v1.1.x` 跨版本升级时自动合并执行全部待迁移项，只触发一次热重载。

### v1.2.1
- **彻底修复热更新 / 配置保存 / 迁移重载后与 `kira_accelerator` 共存时 Hook 失效导致 0% 缓存与面板无统计的严重 Bug**：
  - 根因：KiraAI `ProviderManager.get_model_client()` 会把 `chat_stream` / `chat` 以实例属性绑定在客户端对象上，而 `kira_accelerator` 会把该客户端长期缓存在 `_proxy_cache` 中；此前热重载/改配置后旧实例 `_terminated=True`，缓存客户端仍指向旧包装，导致后续请求完全绕过插件（0% 缓存、30s+ 冷启、侧边栏与概览页均无统计）。
  - 修复①：**类级活跃实例动态派发**（`__kira_magpie_acp_active__` + 同任务重入防抖）：即便旧客户端实例的绑定方法被任何插件长期缓存，热重载后仍自动无缝派发到最新活跃插件实例。
  - 修复②：**热更新自动刷新残留代理缓存**：初始化时安全清理 `kira_accelerator._proxy_cache` 中残留的 Anthropic/OpenAI 客户端外壳（不动 HTTP 连接池），老版本原地在线更新到 `v1.2.1` 无需重启 KiraAI 即可立刻恢复 95%+ 缓存与实时面板统计。

### v1.2.0
- **最大化缓存命中（默认全放开）**：`idle_reset_seconds`、`max_cached_turns`、`max_ledger_chars`、`max_media_mb` 默认值统一调整为 `0`（不限制），彻底避免提前打断云端长效隐式缓存与 Magpie `agy-cli` 10 分钟活进程 / 6 小时恢复窗口；所有阈值仍保留在高级设置中按需可调。
- **KSM 后台摘要不中断缓存**：新增 `reset_on_ksm_summary` 开关（默认关闭），KSM 后台自动压缩生成 `[前情摘要|系统注入]` 时不再强制冷启重置，且不重复把摘要塞进增量块。
- **上游超限自动自愈**：当上游真正返回上下文超长或请求体过大（HTTP 413 / token limit）错误时，自动标记该会话在下一轮平滑重建账本；普通 429 限流或网络超时不动账本，重试继续命中缓存。
- **一次性自动配置迁移**：从 `v1.0.x` / `v1.1.x` 升级时通过 KiraAI 官方 `update_plugin_config` 通道自动将旧重置阈值统一迁移至新默认（原子标记文件保证仅执行一次，绝不覆盖后续手动修改，完整保留思考档位、前缀、排除项等其它配置）。

### v1.1.0
- **独立侧边栏 WebUI 控制台**：新增左侧导航栏 **`ACP 缓存`** 中控台（`@register.page` + 5 个鉴权管理 API），支持环形缓存命中率仪表盘、近期 24 轮趋势柱状图、智能诊断横幅、6 档思考力度热切矩阵、KiraAI 模型自动纳管雷达、活跃会话监控、单会话/全量重置、一键复制诊断摘要与折叠式高级设置抽屉。
- **定制图标**：重绘侧边栏反重力轨道环 + 缓存闪电 `icon.svg`（自适应浅/深色主题）；修复概览页小卡片回退为默认 Box 图标的问题，升级为 `TrendCharts` + `Cpu` 双卡片。
- **零 LLM 工具**：移除不必要的 LLM 工具，不占用任何工具 Token 预算。

### v1.0.0
- 首个正式发布版本：实现严格追加 ACP 会话账本、Magpie `agy-cli/*` 自动识别、KSM 跨会话 / 偷看池增量同步、`message_id` 轻量增量同步、Anthropic SSE `message_delta` 缓存统计修复、多档思考力度切换、`kira_accelerator` / `midflight_message_plugin` / `kira_plugin_kiraos` 全兼容、热重载无损保活与传输层熔断保护。

</details>
