"""Comprehensive unit & integration tests for kira_magpie_acp_cache.

Runnable with either `pytest` or directly via `python tests/test_acp_cache.py`
from the KiraAI root directory.
"""

from __future__ import annotations

import asyncio
import builtins
import copy
import hashlib
import json
import os
import sys
import traceback
import types
from pathlib import Path
from types import SimpleNamespace

# Locate KiraAI root: works both when installed under <KiraAI>/data/plugins/<plugin>
# and when run standalone from Desktop next to KiraAI3 (or via KIRAAI_ROOT env var).
PLUGIN_DIR = Path(__file__).resolve().parent.parent


def _usage_get(usage, key):
    """Read one token field from either generation's usage shape.

    3.4: dict；3.5.0+: core.provider.TokenUsage（dataclass）。
    测试只关心"值有没有被合并进来"，不应绑死容器类型。
    """
    if usage is None:
        return None
    if isinstance(usage, dict):
        return usage.get(key)
    return getattr(usage, key, None)

def _find_kiraai_root() -> Path:
    env_root = os.environ.get("KIRAAI_ROOT")
    if env_root and (Path(env_root) / "core").is_dir():
        return Path(env_root)
    candidate = PLUGIN_DIR.parent.parent.parent
    if (candidate / "core").is_dir():
        return candidate
    for sibling in PLUGIN_DIR.parent.iterdir():
        if sibling.is_dir() and (sibling / "core" / "plugin" / "manager.py").is_file():
            return sibling
    return candidate


KIRAAI_ROOT = _find_kiraai_root()
if str(KIRAAI_ROOT) not in sys.path:
    sys.path.insert(0, str(KIRAAI_ROOT))
if not (Path.cwd() / "data").is_dir() and (KIRAAI_ROOT / "data").is_dir():
    os.chdir(KIRAAI_ROOT)

# 组件包必须按 **manifest 里的 plugin_id** 注册，与克隆目录名无关
# （否则 clone 成 KiraAI_magpie_acp_cache_plugin 时 `import plugins.kira_...` 会失败）。
_PLUGIN_ID = json.loads((PLUGIN_DIR / "manifest.json").read_text(encoding="utf-8"))["plugin_id"]

if "plugins" not in sys.modules:
    pkg = types.ModuleType("plugins")
    pkg.__path__ = [str(PLUGIN_DIR.parent), str(KIRAAI_ROOT / "data" / "plugins")]
    sys.modules["plugins"] = pkg

for _alias in {_PLUGIN_ID, PLUGIN_DIR.name}:
    _name = f"plugins.{_alias}"
    if _name not in sys.modules:
        _mod = types.ModuleType(_name)
        _mod.__path__ = [str(PLUGIN_DIR)]
        sys.modules[_name] = _mod

PKG = f"plugins.{_PLUGIN_ID}"

from core.agent.message import OpenAIMessage  # noqa: E402
from core.config.config_field import build_fields  # noqa: E402
from core.provider.llm_model import LLMRequest, LLMResponse  # noqa: E402
from core.provider.openai_compatible import OpenAICompatibleLLMClient  # noqa: E402
from core.provider.src.anthropic.model_clients import (  # noqa: E402
    AnthropicCompatibleLLMClient,
)
import importlib  # noqa: E402

plugin_main_mod = importlib.import_module(f"{PKG}.main")
_ledger_mod = importlib.import_module(f"{PKG}.ledger")
ACPSessionLedger = _ledger_mod.ACPSessionLedger
MAX_ACTIVE_LEDGERS = _ledger_mod.MAX_ACTIVE_LEDGERS
message_fingerprint = _ledger_mod.message_fingerprint
MagpieACPCachePlugin = plugin_main_mod.MagpieACPCachePlugin
_matcher_mod = importlib.import_module(f"{PKG}.matcher")
PluginSettings = _matcher_mod.PluginSettings
apply_anthropic_effort = _matcher_mod.apply_anthropic_effort
apply_openai_effort = _matcher_mod.apply_openai_effort
is_target_client = _matcher_mod.is_target_client
resolve_target_effort = _matcher_mod.resolve_target_effort
merge_anthropic_usage = importlib.import_module(
    f"{PKG}.stream_usage"
).merge_anthropic_usage


def _sim_agy_conv_key(wire_messages: list[dict]) -> str:
    """Mirror opencode-agy-cli-auth's conversationKey invariant (system + messages[0])."""
    sys_text = "\n".join(m["content"] for m in wire_messages if m["role"] == "system")
    conv = [m for m in wire_messages if m["role"] != "system"]
    first = json.dumps(conv[0], ensure_ascii=False, sort_keys=True) if conv else ""
    return hashlib.sha256(f"{sys_text}\n===\n{first}".encode("utf-8")).hexdigest()[:12]


def _sim_agy_matches_history(expected_conv: list[dict], incoming_conv: list[dict]) -> bool:
    """Mirror opencode-agy-cli-auth's strict exact prefix match (sameHistory)."""
    if len(incoming_conv) < len(expected_conv):
        return False
    return incoming_conv[: len(expected_conv)] == expected_conv


# ── 1. Manifest & Schema Validation ─────────────────────────────────


def test_manifest_and_schema_valid():
    manifest = json.loads((PLUGIN_DIR / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["plugin_id"] == "kira_magpie_acp_cache"
    assert manifest["author"] == "znq19"
    assert "zh" in manifest["locales"] and "en" in manifest["locales"]

    schema = json.loads((PLUGIN_DIR / "schema.json").read_text(encoding="utf-8"))
    fields = build_fields(schema)
    assert len(fields) >= 5
    defaults = {}
    for sec_key, sec_def in schema.items():
        if sec_def.get("type") == "section":
            defaults[sec_key] = {
                k: v.get("default") for k, v in (sec_def.get("fields") or {}).items()
            }
    settings = PluginSettings.from_raw(defaults)
    assert settings.enabled is True
    assert settings.auto_detect is True
    assert settings.thinking_effort == "default"
    assert settings.ksm_delta_sync is True


# ── 2. Matcher & Effort Control ─────────────────────────────────────


def _fake_client(
    model_name: str,
    provider_name: str = "magpie",
    base_url: str = "http://127.0.0.1:3425",
):
    model = SimpleNamespace(
        model_name=model_name,
        provider_name=provider_name,
        provider_id="prov_1",
        provider_config={"base_url": base_url, "api_key": "magpie"},
        model_config={"max_tokens": 4096, "timeout": 120, "section_advanced": {}},
    )
    return SimpleNamespace(model=model)


async def _init_client(client):
    """v3.5.2: directly constructed clients must be initialized before use."""
    if hasattr(client, "initialize"):
        await client.initialize()


def test_matcher_auto_detection_and_exclusions():
    settings = PluginSettings()
    assert is_target_client(_fake_client("agy-cli/gemini-4-hydrogen", "任意名称"), settings)
    assert is_target_client(_fake_client("AGY-CLI/gemini-4-neon", "custom"), settings)
    assert is_target_client(_fake_client("antigravity-acp/claude-sonnet"), settings)
    assert not is_target_client(
        _fake_client("deepseek-chat", "deepseek官方", "https://api.deepseek.com/v1"),
        settings,
    )
    assert not is_target_client(
        _fake_client("claude-sonnet-4-6", "relay-demo", "https://api.example.com/v1"),
        settings,
    )

    custom_settings = PluginSettings(
        extra_provider_keywords=("我的反重力",),
        exclude_models=("image",),
    )
    assert is_target_client(_fake_client("fast-route", "我的反重力通道"), custom_settings)
    assert not is_target_client(
        _fake_client("agy-cli/gemini-3.1-flash-image", "我的反重力通道"),
        custom_settings,
    )


def test_effort_injection_default_vs_explicit():
    assert resolve_target_effort(PluginSettings(thinking_effort="default"), is_im=True) == ""
    assert resolve_target_effort(PluginSettings(thinking_effort="low"), is_im=True) == "low"
    assert resolve_target_effort(PluginSettings(thinking_effort="low"), is_im=False) == ""
    assert (
        resolve_target_effort(
            PluginSettings(thinking_effort="medium", apply_effort_to_non_im=True),
            is_im=False,
        )
        == "medium"
    )

    base_body = {"model": "agy-cli/gemini-4-hydrogen", "max_tokens": 4096, "messages": []}
    assert apply_anthropic_effort(base_body, "default") == base_body

    low_body = apply_anthropic_effort(base_body, "low")
    assert low_body["extra_headers"]["X-Magpie-Effort"] == "low"
    assert low_body["extra_body"]["thinking"] == {"type": "adaptive"}
    assert low_body["extra_body"]["output_config"]["effort"] == "low"

    disabled_body = dict(base_body, thinking={"type": "disabled"})
    med_body = apply_anthropic_effort(disabled_body, "medium")
    assert "thinking" not in med_body
    assert med_body["extra_body"]["thinking"] == {"type": "adaptive"}
    assert med_body["extra_body"]["output_config"]["effort"] == "medium"

    oai = apply_openai_effort({}, "low", base_extra_body={"custom_flag": True})
    assert oai["extra_headers"]["X-Magpie-Effort"] == "low"
    assert oai["extra_body"] == {"custom_flag": True, "reasoning_effort": "low"}


# ── 3. Ledger: Sliding Window + <system_reminder> + add_message_ids ─


def test_ledger_beats_sliding_window_reminder_and_message_ids():
    ledger = ACPSessionLedger()
    settings = PluginSettings(max_cached_turns=25, idle_reset_seconds=300)
    key = ("qq:dm:100001", "prov_magpie", "http://127.0.0.1:3425")
    sys_msg = {"role": "system", "content": "You are TestBot. Anchor: qq:dm:100001"}

    db_history: list[dict] = [
        {"role": "user", "content": f"[Dec 11 13:0{i}] [message_id: {100+i}] old msg {i}"}
        if j == 0
        else {
            "role": "assistant",
            "content": f'<msg message_id="{200+i}"><text>old reply {i}</text></msg>',
        }
        for i in range(9)
        for j in (0, 1)
    ]

    expected_agy_conv: list[dict] | None = None
    first_conv_key: str | None = None

    for turn in range(1, 16):
        user_plain = f"[Dec 11 14:{turn:02d}] [message_id: {1000+turn}] hello turn {turn}"
        user_with_reminder = (
            f"<system_reminder>\nCurrent time: 14:{turn:02d}\nMemory: fact {turn}\n</system_reminder>\n{user_plain}"
        )
        incoming = [sys_msg] + copy.deepcopy(db_history) + [{"role": "user", "content": user_with_reminder}]

        plan = ledger.prepare(
            key=key,
            sid="qq:dm:100001",
            turn_id=f"t{turn}",
            resolved_messages=incoming,
            settings=settings,
            now=1000.0 + turn * 20.0,
        )

        conv_key = _sim_agy_conv_key(plan.wire_messages)
        wire_conv = [m for m in plan.wire_messages if m["role"] != "system"]

        if turn == 1:
            assert plan.mode == "cold_start"
            first_conv_key = conv_key
        else:
            assert plan.mode == "warm_hit"
            assert conv_key == first_conv_key
            assert expected_agy_conv is not None
            assert _sim_agy_matches_history(expected_agy_conv, wire_conv[:-1])
            assert str(5000 + turn - 1) in wire_conv[-1]["content"]

        raw_reply = f"<msg><text>reply {turn}</text></msg>"
        ledger.commit(plan, assistant_text=raw_reply, now=1000.0 + turn * 20.0 + 3.0)
        expected_agy_conv = wire_conv + [{"role": "assistant", "content": raw_reply}]

        db_history.append({"role": "user", "content": user_plain})
        db_history.append(
            {"role": "assistant", "content": f'<msg message_id="{5000+turn}"><text>reply {turn}</text></msg>'}
        )
        db_history = db_history[-18:]

    snap = ledger.summary()
    assert snap["cold_starts"] == 1
    assert snap["warm_hits"] == 14
    assert builtins.abs(snap["session_reuse_rate"] - 93.3) <= 0.2


# ── 4. KSM Compatibility: Cross-Session Delta, Peek, Hard Reset ─────


def test_ksm_cross_session_delta_and_hard_reset():
    ledger = ACPSessionLedger()
    settings = PluginSettings(ksm_delta_sync=True, sync_reply_message_ids=True)
    key = ("qq:dm:100001", "prov_magpie", "http://127.0.0.1:3425")
    sys_msg = {"role": "system", "content": "Persona + KSM Anchor qq:dm:100001"}

    t1_in = [
        sys_msg,
        {"role": "user", "content": "[source: 私聊Alice] [message_id: 1] hi"},
        {"role": "assistant", "content": "<msg><text>hello</text></msg>"},
        {"role": "user", "content": "<system_reminder>t1</system_reminder>\n[message_id: 2] how are you"},
    ]
    p1 = ledger.prepare(
        key=key, sid="qq:dm:100001", turn_id="t1", resolved_messages=t1_in, settings=settings, now=100.0
    )
    assert p1.mode == "cold_start"
    ledger.commit(p1, assistant_text="<msg><text>doing great</text></msg>", now=103.0)
    expected_after_t1 = [m for m in p1.wire_messages if m["role"] != "system"] + [
        {"role": "assistant", "content": "<msg><text>doing great</text></msg>"}
    ]

    t2_in = [
        sys_msg,
        {"role": "user", "content": "[source: 私聊Alice] [message_id: 1] hi"},
        {"role": "assistant", "content": '[source: 私聊Alice] <msg message_id="901"><text>hello</text></msg>'},
        {"role": "user", "content": "[source: 私聊Alice] [message_id: 2] how are you"},
        {"role": "assistant", "content": '[source: 私聊Alice] <msg message_id="902"><text>doing great</text></msg>'},
        {"role": "user", "content": "[source: DemoGroup] [user_nickname: Bob] | 今晚开黑吗"},
        {"role": "user", "content": "[msg_type: peek] [source: DemoGroup] [user_nickname: Carol] | 准备出发啦"},
        {"role": "user", "content": "<system_reminder>t2</system_reminder>\n[message_id: 3] 群里刚刚说啥了"},
    ]
    p2 = ledger.prepare(
        key=key, sid="qq:dm:100001", turn_id="t2", resolved_messages=t2_in, settings=settings, now=120.0
    )
    assert p2.mode == "warm_hit"
    assert p2.delta_count == 2
    assert p2.synced_msg_ids == ["902"]
    wire_conv2 = [m for m in p2.wire_messages if m["role"] != "system"]
    assert _sim_agy_matches_history(expected_after_t1, wire_conv2[:-1])
    latest_text = wire_conv2[-1]["content"]
    assert "今晚开黑吗" in latest_text
    assert "准备出发啦" in latest_text
    assert "902" in latest_text
    ledger.commit(p2, assistant_text="<msg><text>群里在说开黑和准备出发</text></msg>", now=124.0)

    t3_in = t2_in[:-1] + [
        {"role": "user", "content": "[source: 私聊Alice] [message_id: 3] 群里刚刚说啥了"},
        {"role": "assistant", "content": '<msg message_id="903"><text>群里在说开黑和准备出发</text></msg>'},
        {"role": "user", "content": "<system_reminder>t3</system_reminder>\n[message_id: 4] 好的"},
    ]
    p3 = ledger.prepare(
        key=key, sid="qq:dm:100001", turn_id="t3", resolved_messages=t3_in, settings=settings, now=140.0
    )
    assert p3.mode == "warm_hit"
    assert p3.delta_count == 0
    ledger.commit(p3, assistant_text="<msg><text>嗯哼</text></msg>", now=142.0)

    # Cross-session summary from another merged group drifting into the view
    # WITHOUT a real session_memory_written on this sid must NOT falsely bust cache.
    t4_in = [
        sys_msg,
        {"role": "user", "content": "[前情摘要|系统注入] 以下是另一群更早对话的自动摘要：聊了开黑。"},
        {"role": "user", "content": "[message_id: 4] 好的"},
        {"role": "assistant", "content": "<msg><text>嗯哼</text></msg>"},
        {"role": "user", "content": "<system_reminder>t4</system_reminder>\n[message_id: 5] 继续"},
    ]
    p4 = ledger.prepare(
        key=key, sid="qq:dm:100001", turn_id="t4", resolved_messages=t4_in, settings=settings, now=160.0
    )
    assert p4.mode == "warm_hit"
    ledger.commit(p4, assistant_text="<msg><text>继续聊</text></msg>", now=162.0)

    # When KiraAI persists a real hard reset / compaction (session_memory_written),
    # invalidate_session() resets the ledger cleanly and records the truthful reason.
    removed = ledger.invalidate_session("qq:dm:100001", reason="session_memory_written")
    assert removed == 1
    t5_in = [
        sys_msg,
        {"role": "user", "content": "[前情摘要|系统注入] 新一轮自动摘要：聊完开黑又继续聊。"},
        {"role": "user", "content": "[message_id: 5] 继续"},
        {"role": "assistant", "content": "<msg><text>继续聊</text></msg>"},
        {"role": "user", "content": "<system_reminder>t5</system_reminder>\n[message_id: 6] 走起"},
    ]
    p5 = ledger.prepare(
        key=key, sid="qq:dm:100001", turn_id="t5", resolved_messages=t5_in, settings=settings, now=180.0
    )
    assert p5.mode == "cold_start"
    assert p5.reset_reason == "session_memory_written"


# ── 5. Tool Loop + Mid-Turn add_message_ids + Midflight Steering ────


def test_tool_loop_and_midflight_steering():
    ledger = ACPSessionLedger()
    settings = PluginSettings()
    key = ("qq:dm:1", "prov", "http://127.0.0.1:3425")
    sys_msg = {"role": "system", "content": "sys"}

    s1_in = [sys_msg, {"role": "user", "content": "check weather"}]
    p1 = ledger.prepare(key=key, sid="qq:dm:1", turn_id="turnA", resolved_messages=s1_in, settings=settings, now=10.0)
    raw_tool_calls = [{"id": "tc_1", "type": "function", "function": {"name": "weather", "arguments": "{}"}}]
    ledger.commit(p1, assistant_text="<msg><text>checking...</text></msg>", tool_calls=raw_tool_calls, now=12.0)

    s2_in = s1_in + [
        {
            "role": "assistant",
            "content": '<msg message_id="777"><text>checking...</text></msg>',
            "tool_calls": raw_tool_calls,
        },
        {"role": "tool", "tool_call_id": "tc_1", "content": "Sunny 25C"},
        {"role": "user", "content": "[midflight] also check tomorrow"},
    ]
    p2 = ledger.prepare(key=key, sid="qq:dm:1", turn_id="turnA", resolved_messages=s2_in, settings=settings, now=13.0)
    assert p2.mode == "continuation"
    wire_conv2 = [m for m in p2.wire_messages if m["role"] != "system"]
    assert wire_conv2[1]["content"] == "<msg><text>checking...</text></msg>"
    assert wire_conv2[2]["role"] == "tool"
    assert wire_conv2[3]["content"] == "[midflight] also check tomorrow"
    ledger.commit(p2, assistant_text="<msg><text>Sunny today and tomorrow!</text></msg>", now=15.0)

    s3_in = s2_in + [
        {"role": "assistant", "content": '<msg message_id="778"><text>Sunny today and tomorrow!</text></msg>'},
        {"role": "user", "content": "[midflight] thanks!"},
    ]
    p3 = ledger.prepare(key=key, sid="qq:dm:1", turn_id="turnA", resolved_messages=s3_in, settings=settings, now=16.0)
    assert p3.mode == "continuation"
    wire_conv3 = [m for m in p3.wire_messages if m["role"] != "system"]
    assert wire_conv3[-2]["content"] == "<msg><text>Sunny today and tomorrow!</text></msg>"
    assert wire_conv3[-1]["content"] == "[midflight] thanks!"


# ── 6. Reset Boundaries & Empty Reply / Error Rollback Safety ───────


def test_reset_boundaries_and_empty_reply_safety():
    ledger = ACPSessionLedger()
    settings = PluginSettings(max_cached_turns=2, idle_reset_seconds=60, max_media_mb=1)
    key = ("qq:dm:9", "prov", "http://127.0.0.1:3425")
    sys_msg = {"role": "system", "content": "sysA"}

    p1 = ledger.prepare(
        key=key,
        sid="qq:dm:9",
        turn_id="t1",
        resolved_messages=[sys_msg, {"role": "user", "content": "u1"}],
        settings=settings,
        now=100.0,
    )
    # Empty reply must NOT commit a broken assistant turn!
    ledger.commit(p1, assistant_text="   ", now=101.0)
    assert ledger.summary()["active_sessions"] == 0

    # Normal Turn 1
    p1b = ledger.prepare(
        key=key,
        sid="qq:dm:9",
        turn_id="t1b",
        resolved_messages=[sys_msg, {"role": "user", "content": "u1"}],
        settings=settings,
        now=102.0,
    )
    ledger.commit(p1b, assistant_text="a1", now=103.0)

    # Idle expiry resets cleanly
    p_idle = ledger.prepare(
        key=key,
        sid="qq:dm:9",
        turn_id="t2",
        resolved_messages=[sys_msg, {"role": "user", "content": "u1"}, {"role": "assistant", "content": "a1"}, {"role": "user", "content": "u2"}],
        settings=settings,
        now=200.0,
    )
    assert p_idle.mode == "cold_start" and p_idle.reset_reason == "idle_expired"
    ledger.commit(p_idle, assistant_text="a2", now=201.0)

    # Warm hit on turn 2 of new cycle
    p_warm = ledger.prepare(
        key=key,
        sid="qq:dm:9",
        turn_id="t3",
        resolved_messages=[sys_msg, {"role": "user", "content": "u2"}, {"role": "assistant", "content": "a2"}, {"role": "user", "content": "u3"}],
        settings=settings,
        now=210.0,
    )
    assert p_warm.mode == "warm_hit"
    ledger.commit(p_warm, assistant_text="a3", now=211.0)

    # Exceeding max_cached_turns=2 resets cleanly
    p_max = ledger.prepare(
        key=key,
        sid="qq:dm:9",
        turn_id="t4",
        resolved_messages=[sys_msg, {"role": "user", "content": "u3"}, {"role": "assistant", "content": "a3"}, {"role": "user", "content": "u4"}],
        settings=settings,
        now=220.0,
    )
    assert p_max.mode == "cold_start" and p_max.reset_reason == "max_turns"
    ledger.commit(p_max, assistant_text="a4", now=221.0)

    # System change (e.g. KSM route_hop or persona change) resets cleanly
    p_sys = ledger.prepare(
        key=key,
        sid="qq:dm:9",
        turn_id="t5",
        resolved_messages=[{"role": "system", "content": "sysB route_hop"}, {"role": "user", "content": "u4"}, {"role": "assistant", "content": "a4"}, {"role": "user", "content": "u5"}],
        settings=settings,
        now=225.0,
    )
    assert p_sys.mode == "cold_start" and p_sys.reset_reason == "system_changed"


# ── 7. Anthropic Streaming Usage Merge (message_delta bug fix) ──────


def test_anthropic_usage_merge_fixes_message_delta_zero_cache():
    in_t, out_t, cache_t = merge_anthropic_usage({"input_tokens": 0, "output_tokens": 0}, None, None, None)
    assert (in_t, out_t, cache_t) == (0, 0, None)

    in_t, out_t, cache_t = merge_anthropic_usage(
        {"input_tokens": 3517, "cache_read_input_tokens": 43591, "output_tokens": 1573},
        in_t,
        out_t,
        cache_t,
    )
    assert in_t == 47108
    assert out_t == 1573
    assert cache_t == 43591


# ── 8. Full Plugin Integration + kira_accelerator Composition + Clean Uninstall ─


class _FakeSDKEvent:
    def __init__(self, data: dict):
        self._data = data

    def to_dict(self) -> dict:
        return self._data


class _FakeAnthropicStream:
    def __init__(self, events: list[dict]):
        self._events = [_FakeSDKEvent(e) for e in events]

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    def __aiter__(self):
        self._it = iter(self._events)
        return self

    async def __anext__(self):
        try:
            return next(self._it)
        except StopIteration:
            raise StopAsyncIteration from None


class _FakeAsyncAnthropic:
    def __init__(self, captured_bodies: list[dict], reply_text: str, cached_read: int):
        self._captured = captured_bodies
        self._reply = reply_text
        self._cached = cached_read
        self.messages = self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    async def create(self, **kwargs):
        self._captured.append(copy.deepcopy(kwargs))
        events = [
            {"type": "message_start", "message": {"usage": {"input_tokens": 0, "output_tokens": 0}}},
            {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}},
            {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": self._reply}},
            {"type": "content_block_stop", "index": 0},
            {
                "type": "message_delta",
                "delta": {"stop_reason": "end_turn"},
                "usage": {
                    "input_tokens": 3500,
                    "cache_read_input_tokens": self._cached,
                    "output_tokens": 80,
                },
            },
            {"type": "message_stop"},
        ]
        return _FakeAnthropicStream(events)


def test_plugin_end_to_end_anthropic_and_accelerator_proxy_composition():
    async def _run():
        orig_stream = AnthropicCompatibleLLMClient.chat_stream
        orig_chat = AnthropicCompatibleLLMClient.chat
        orig_oai_stream = OpenAICompatibleLLMClient.chat_stream
        orig_oai_chat = OpenAICompatibleLLMClient.chat

        class _FakeBus:
            def __init__(self):
                self.subs = {}

            def subscribe(self, ev, fn):
                self.subs.setdefault(ev, []).append(fn)

            def unsubscribe(self, ev, fn):
                if ev in self.subs and fn in self.subs[ev]:
                    self.subs[ev].remove(fn)

        bus = _FakeBus()
        ctx = SimpleNamespace(event_bus=bus)
        cfg = {
            "section_general": {"enabled": True, "auto_detect": True},
            "section_thinking": {"thinking_effort": "low"},
            "section_ledger": {"enable_ledger": True, "max_cached_turns": 25},
            "section_compat": {"fix_anthropic_stream_usage": True},
        }
        plugin = MagpieACPCachePlugin(ctx, cfg)
        await plugin.initialize()

        try:
            captured: list[dict] = []
            model_info = SimpleNamespace(
                model_name="agy-cli/gemini-4-hydrogen",
                provider_name="magpie（Anthropic）",
                provider_id="p_magpie",
                provider_config={"base_url": "http://127.0.0.1:3425", "api_key": "magpie"},
                model_config={"max_tokens": 4096, "timeout": 120, "section_advanced": {}},
            )
            client = AnthropicCompatibleLLMClient(model_info)

            # Compose with kira_accelerator's real LLMClientProxy + StreamEngine when installed;
            # fall back to calling client.chat_stream directly in standalone installations.
            try:
                from plugins.kira_accelerator.stream_engine import LLMClientProxy, StreamEngine

                proxy = LLMClientProxy(client, lambda _req: StreamEngine(force_stream=True))
                async def _call(req):
                    return await proxy.chat(req)
            except ImportError:
                async def _call(req):
                    text_p, usage = [], None
                    async for ch in client.chat_stream(req):
                        if ch.delta_text:
                            text_p.append(ch.delta_text)
                        if ch.usage:
                            usage = ch.usage
                    return LLMResponse(
                        "".join(text_p),
                        input_tokens=_usage_get(usage, "input_tokens"),
                        output_tokens=_usage_get(usage, "output_tokens"),
                        cached_tokens=_usage_get(usage, "cached_tokens"),
                    )

            # Turn 1
            client._build_client = lambda: _FakeAsyncAnthropic(captured, "<msg><text>hi 1</text></msg>", 0)
            await _init_client(client)
            req1 = LLMRequest(
                messages=[
                    OpenAIMessage(role="system", content="System Persona"),
                    OpenAIMessage(role="user", content="<system_reminder>t1</system_reminder>\nhello 1"),
                ]
            )
            ev = SimpleNamespace(sid="qq:dm:42")
            await plugin.tag_im_request(ev, req1)

            resp1 = await _call(req1)
            assert resp1.text_response == "<msg><text>hi 1</text></msg>"
            assert resp1.input_tokens == 3500
            assert resp1.cached_tokens == 0
            assert captured[0]["extra_headers"]["X-Magpie-Effort"] == "low"

            # Turn 2 -> hits warm ledger + real 43591 cached_tokens!
            client._build_client = lambda: _FakeAsyncAnthropic(captured, "<msg><text>hi 2</text></msg>", 43591)
            await _init_client(client)
            req2 = LLMRequest(
                messages=[
                    OpenAIMessage(role="system", content="System Persona"),
                    OpenAIMessage(role="user", content="hello 1"),
                    OpenAIMessage(role="assistant", content='<msg message_id="888"><text>hi 1</text></msg>'),
                    OpenAIMessage(role="user", content="<system_reminder>t2</system_reminder>\nhello 2"),
                ]
            )
            await plugin.tag_im_request(ev, req2)

            resp2 = await _call(req2)
            assert resp2.text_response == "<msg><text>hi 2</text></msg>"
            assert resp2.input_tokens == 47091
            assert resp2.cached_tokens == 43591
            assert captured[1]["messages"][0] == captured[0]["messages"][0]
            assert captured[1]["messages"][1]["content"][0]["text"] == "<msg><text>hi 1</text></msg>"
            # Original req2.messages never mutated (failover-safe).
            assert req2.messages[2].content == '<msg message_id="888"><text>hi 1</text></msg>'

            # Overview widget works cleanly and plugin registers zero LLM tools (zero tool token bloat)
            assert not hasattr(plugin, "tool_acp_cache_control")
            assert "%" in plugin.widget_acp_cache_rate()

            # Session deletion event cleans ledger
            for fn in list(bus.subs.get("session_deleted", [])):
                await fn(SimpleNamespace(payload={"session": "qq:dm:42"}))
            assert plugin.ledger.summary()["active_sessions"] == 0

            # Hot-reload second instance safely replaces first instance wrapper
            plugin2 = MagpieACPCachePlugin(ctx, cfg)
            await plugin2.initialize()
            await plugin2.terminate()
        finally:
            await plugin.terminate()

        assert AnthropicCompatibleLLMClient.chat_stream is orig_stream
        assert AnthropicCompatibleLLMClient.chat is orig_chat
        assert OpenAICompatibleLLMClient.chat_stream is orig_oai_stream
        assert OpenAICompatibleLLMClient.chat is orig_oai_chat

    asyncio.run(_run())


def test_audit_regressions_xml_whitespace_aborted_tool_and_lru():
    # 1. XML inter-tag whitespace changes from ElementTree.tostring must keep identical fingerprint
    raw_asst = {"role": "assistant", "content": "<msg><text>A</text></msg><msg><text>B</text></msg>"}
    persisted_asst = {
        "role": "assistant",
        "content": '<msg message_id="101">\n    <text>A</text>\n</msg>\n\n<msg message_id="102">\n    <text>B</text>\n</msg>',
    }
    assert message_fingerprint(raw_asst) == message_fingerprint(persisted_asst)

    # 1b. Tool-call JSON argument whitespace differences must keep identical fingerprint
    tc_compact = {
        "role": "assistant",
        "content": "checking",
        "tool_calls": [{"id": "1", "type": "function", "function": {"name": "w", "arguments": '{"a":1,"b":2}'}}],
    }
    tc_spaced = {
        "role": "assistant",
        "content": "checking",
        "tool_calls": [{"id": "2", "type": "function", "function": {"name": "w", "arguments": '{"b": 2, "a": 1}'}}],
    }
    assert message_fingerprint(tc_compact) == message_fingerprint(tc_spaced)

    # 2. Aborted tool execution (no tool_result followup) must safely fall back to cold_start
    ledger = ACPSessionLedger()
    settings = PluginSettings()
    key = ("qq:dm:abort_tool", "prov", "http://127.0.0.1:3425")
    sys_msg = {"role": "system", "content": "sys"}
    p1 = ledger.prepare(
        key=key,
        sid="qq:dm:abort_tool",
        turn_id="t_abort",
        resolved_messages=[sys_msg, {"role": "user", "content": "run tool"}],
        settings=settings,
        now=10.0,
    )
    ledger.commit(
        p1,
        assistant_text="calling...",
        tool_calls=[{"id": "tc1", "type": "function", "function": {"name": "foo", "arguments": "{}"}}],
        now=11.0,
    )
    # Step 2 arrives with assistant only (0 tool_results because hook aborted)
    p2 = ledger.prepare(
        key=key,
        sid="qq:dm:abort_tool",
        turn_id="t_abort",
        resolved_messages=[
            sys_msg,
            {"role": "user", "content": "run tool"},
            {"role": "assistant", "content": "calling...", "tool_calls": []},
        ],
        settings=settings,
        now=12.0,
    )
    assert p2.mode == "cold_start" and p2.reset_reason == "step_shape_mismatch"

    # 3. Lazy LRU cap bounds memory across many distinct sessions
    ledger_lru = ACPSessionLedger()
    for i in range(MAX_ACTIVE_LEDGERS + 10):
        k = (f"qq:gm:{i}", "prov", "http://127.0.0.1:3425")
        p = ledger_lru.prepare(
            key=k,
            sid=f"qq:gm:{i}",
            turn_id=f"t{i}",
            resolved_messages=[sys_msg, {"role": "user", "content": f"hi {i}"}],
            settings=settings,
            now=100.0 + i,
        )
        ledger_lru.commit(p, assistant_text=f"ok {i}", now=100.5 + i)
    assert ledger_lru.summary()["active_sessions"] <= MAX_ACTIVE_LEDGERS


def test_idempotent_reinitialize_no_duplicate_event_bus_handlers():
    async def _run():
        class _FakeBus:
            def __init__(self):
                self.subs = {}

            def subscribe(self, ev, fn):
                self.subs.setdefault(ev, []).append(fn)

            def unsubscribe(self, ev, fn):
                if ev in self.subs and fn in self.subs[ev]:
                    self.subs[ev].remove(fn)

        bus = _FakeBus()
        ctx = SimpleNamespace(event_bus=bus)
        plugin = MagpieACPCachePlugin(ctx, {})
        try:
            await plugin.initialize()
            await plugin.initialize()
            assert len(bus.subs.get("session_deleted", [])) == 1
            assert len(bus.subs.get("session_memory_written", [])) == 1
        finally:
            await plugin.terminate()
        assert len(bus.subs.get("session_deleted", [])) == 0
        assert len(bus.subs.get("session_memory_written", [])) == 0

    asyncio.run(_run())


class _FakeAnthropicNonStreamResp:
    def __init__(self, text: str, cached_read: int):
        self._data = {
            "content": [{"type": "text", "text": text}],
            "usage": {
                "input_tokens": 2000,
                "cache_read_input_tokens": cached_read,
                "output_tokens": 50,
            },
        }

    def to_dict(self) -> dict:
        return self._data


class _FakeAsyncAnthropicNonStream:
    def __init__(self, captured: list[dict], text: str, cached_read: int):
        self._captured = captured
        self._text = text
        self._cached = cached_read
        self.messages = self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    async def create(self, **kwargs):
        self._captured.append(copy.deepcopy(kwargs))
        return _FakeAnthropicNonStreamResp(self._text, self._cached)


def test_standalone_non_stream_and_zero_cache_loss_hot_reload():
    """Verify standalone mode (no KSM, no kira_accelerator, non-streaming chat())
    and WebUI hot-reload (changing thinking_effort preserves warm ACP ledger!).
    """
    async def _run():
        plugin_main_mod._RELOAD_HANDOFF = None
        ctx = SimpleNamespace(event_bus=None)
        cfg_default = {
            "section_general": {"enabled": True, "auto_detect": True},
            "section_thinking": {"thinking_effort": "default"},
            "section_ledger": {"enable_ledger": True, "max_cached_turns": 25},
        }
        p1 = MagpieACPCachePlugin(ctx, cfg_default)
        await p1.initialize()

        captured: list[dict] = []
        model_info = SimpleNamespace(
            model_name="agy-cli/gemini-4-hydrogen",
            provider_name="standalone-magpie",
            provider_id="p_standalone",
            provider_config={"base_url": "http://127.0.0.1:3425", "api_key": "magpie"},
            model_config={"max_tokens": 4096, "timeout": 120, "section_advanced": {}},
        )
        client = AnthropicCompatibleLLMClient(model_info)
        ev = SimpleNamespace(sid="qq:dm:standalone_99")

        try:
            # Turn 1: non-streaming chat() with default effort (no effort header injected)
            client._build_client = lambda: _FakeAsyncAnthropicNonStream(captured, "<msg><text>hello!</text></msg>", 0)
            await _init_client(client)
            req1 = LLMRequest(
                messages=[
                    OpenAIMessage(role="system", content="Standalone Persona"),
                    OpenAIMessage(role="user", content="<system_reminder>t1</system_reminder>\nhi"),
                ]
            )
            await p1.tag_im_request(ev, req1)
            r1 = await client.chat(req1)
            assert r1.text_response == "<msg><text>hello!</text></msg>"
            assert "extra_headers" not in captured[0]

            # Simulate WebUI config Save: terminate(p1) -> initialize(p2) with thinking_effort="low"
            await p1.terminate()
            cfg_low = copy.deepcopy(cfg_default)
            cfg_low["section_thinking"]["thinking_effort"] = "low"
            p2 = MagpieACPCachePlugin(ctx, cfg_low)
            await p2.initialize()
            try:
                assert p2.ledger.summary()["active_sessions"] == 1
                client._build_client = lambda: _FakeAsyncAnthropicNonStream(captured, "<msg><text>fast!</text></msg>", 35000)
                await _init_client(client)
                req2 = LLMRequest(
                    messages=[
                        OpenAIMessage(role="system", content="Standalone Persona"),
                        OpenAIMessage(role="user", content="hi"),
                        OpenAIMessage(role="assistant", content='<msg message_id="555"><text>hello!</text></msg>'),
                        OpenAIMessage(role="user", content="<system_reminder>t2</system_reminder>\nnext"),
                    ]
                )
                await p2.tag_im_request(ev, req2)
                r2 = await client.chat(req2)
                assert r2.cached_tokens == 35000
                # Effort switch took effect immediately AND warm cache prefix stayed byte-identical!
                assert captured[1]["extra_headers"]["X-Magpie-Effort"] == "low"
                assert captured[1]["messages"][0] == captured[0]["messages"][0]
                assert p2.ledger.summary()["warm_hits"] == 1
            finally:
                await p2.terminate()
                plugin_main_mod._RELOAD_HANDOFF = None
        finally:
            if not p1._terminated:
                await p1.terminate()
            plugin_main_mod._RELOAD_HANDOFF = None

    asyncio.run(_run())


def test_warm_hit_skips_disk_io_for_historical_images():
    """Verify resolve_media_references is ONLY called on newly appended messages during warm_hit."""
    async def _run():
        plugin_main_mod._RELOAD_HANDOFF = None
        ctx = SimpleNamespace(event_bus=None)
        plugin = MagpieACPCachePlugin(ctx, {})
        await plugin.initialize()

        resolve_calls: list[int] = []
        orig_resolve = plugin_main_mod.resolve_media_references

        async def _spy_resolve(msgs):
            lst = list(msgs)
            resolve_calls.append(len(lst))
            # Fake-resolve any kira_image_ref without touching disk
            out = []
            for m in lst:
                d = dict(m) if isinstance(m, dict) else m.to_dict()
                if isinstance(d.get("content"), list):
                    d["content"] = [
                        {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}}
                        if isinstance(p, dict) and p.get("type") == "kira_image_ref"
                        else p
                        for p in d["content"]
                    ]
                out.append(d)
            return out

        plugin_main_mod.resolve_media_references = _spy_resolve
        try:
            client = _fake_client("agy-cli/gemini-4-hydrogen")
            ev = SimpleNamespace(sid="qq:dm:img_io")

            # Turn 1 (cold start): resolves all 2 messages
            req1 = LLMRequest(
                messages=[
                    OpenAIMessage(role="system", content="sys"),
                    OpenAIMessage(
                        role="user",
                        content=[
                            {"type": "text", "text": "look at this"},
                            {"type": "kira_image_ref", "path": "session_media/x/1.png"},
                        ],
                    ),
                ]
            )
            await plugin.tag_im_request(ev, req1)
            plan1, wire1 = await plugin._prepare_wire_messages(client, req1)
            assert plan1 is not None and plan1.mode == "cold_start"
            resolves_media = getattr(plugin_main_mod, "_FRAMEWORK_RESOLVES_MEDIA", False)
            if resolves_media:
                assert resolve_calls == [], resolve_calls
            else:
                assert resolve_calls == [2]
            plugin.ledger.commit(plan1, assistant_text="<msg><text>nice pic</text></msg>")

            # Turn 2 (warm hit): incoming history still carries kira_image_ref,
            # but spy must ONLY be called with len==1 (the brand-new user message)!
            req2 = LLMRequest(
                messages=[
                    OpenAIMessage(role="system", content="sys"),
                    OpenAIMessage(
                        role="user",
                        content=[
                            {"type": "text", "text": "look at this"},
                            {"type": "kira_image_ref", "path": "session_media/x/1.png"},
                        ],
                    ),
                    OpenAIMessage(role="assistant", content='<msg message_id="1"><text>nice pic</text></msg>'),
                    OpenAIMessage(role="user", content="what color is it?"),
                ]
            )
            await plugin.tag_im_request(ev, req2)
            plan2, wire2 = await plugin._prepare_wire_messages(client, req2)
            assert plan2 is not None and plan2.mode == "warm_hit"
            assert plan2.delta_count == 0  # Pre-resolve kira_image_ref matched seen_fps!
            if resolves_media:
                assert resolve_calls == [], resolve_calls
                # Boundary-prepared messages arrive already resolved; here the raw
                # reference is passed through untouched for the framework to resolve.
                assert wire2[1]["content"][1]["type"] == "kira_image_ref"
            else:
                assert resolve_calls == [2, 1]  # ZERO historical image disk I/O!
                assert wire2[1]["content"][1]["type"] == "image_url"
        finally:
            plugin_main_mod.resolve_media_references = orig_resolve
            await plugin.terminate()
            plugin_main_mod._RELOAD_HANDOFF = None

    asyncio.run(_run())


def test_sidebar_webui_page_assets_and_bindings():
    """Verify sidebar page declaration, split web assets, SVG icon, and FastAPI mount."""
    import json
    from fastapi import FastAPI
    from core.plugin import registry as plugin_registry
    from core.plugin.manager import PluginManager
    from core.plugin.pages import PluginPage, PluginPageSource
    from webui.plugin_bindings import PluginWebBindings

    manifest = json.loads((PLUGIN_DIR / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["version"] == plugin_main_mod.PLUGIN_VERSION, (
        manifest["version"], plugin_main_mod.PLUGIN_VERSION)
    assert (PLUGIN_DIR / "icon.svg").is_file()
    svg_text = (PLUGIN_DIR / "icon.svg").read_text(encoding="utf-8")
    assert "<svg" in svg_text and "currentColor" in svg_text
    assert "<style" not in svg_text.lower() and "style=" not in svg_text.lower()

    for rel in (
        "web/index.html",
        "web/css/style.css",
        "web/js/api.js",
        "web/js/render.js",
        "web/js/app.js",
    ):
        assert (PLUGIN_DIR / rel).is_file(), f"missing web asset: {rel}"

    pid = "kira_magpie_acp_cache"
    comp = plugin_registry._plugin_components.get(pid)
    assert comp is not None, "plugin components were not registered at import time"
    assert len(comp.tools) == 0, "plugin must not register any LLM tools"
    assert len(comp.pages) == 1
    page_decl = comp.pages[0]
    assert page_decl["route"] == "/index"
    assert page_decl["auth"] is True
    assert page_decl["menu"] is not None
    assert page_decl["menu"].icon == "icon.svg"
    assert page_decl["menu"].label["zh"] == "ACP 缓存"
    assert len(comp.api_routes) == 5
    assert len(comp.widgets) == 2

    # Verify every Overview widget uses an icon explicitly present in KiraAI's iconMap.ts (never Box fallback!)
    valid_overview_icons = {"TrendCharts", "Cpu"}
    widget_icons = {w["icon"] for w in comp.widgets}
    assert widget_icons == valid_overview_icons, f"unexpected widget icons: {widget_icons}"

    plugin = MagpieACPCachePlugin(SimpleNamespace(event_bus=None), {})
    page_obj = plugin.page_dashboard()
    assert isinstance(page_obj, PluginPage)
    assert page_obj.source == PluginPageSource.FOLDER
    assert page_obj.source_value == "./web"

    # Verify real PluginManager resolves the SVG sidebar icon path safely
    pm = PluginManager()
    icon_path = pm.get_page_menu_icon_path(pid, "/index")
    assert icon_path is not None and icon_path.name == "icon.svg" and icon_path.is_file()

    # Mount into a real FastAPI app via KiraAI's PluginWebBindings
    class _FakeMgr:
        def get_plugin_components(self):
            return {pid: comp}

        def get_plugin_inst(self, _pid):
            return plugin

        def get_plugin_module_path(self, _pid):
            return PLUGIN_DIR

        def is_plugin_enabled(self, _pid):
            return True

    app = FastAPI()
    bindings = PluginWebBindings(_FakeMgr(), app)
    bindings.register_apis(pid)
    bindings.register_pages(pid)

    route_paths = {getattr(r, "path", "") for r in app.routes}
    assert "/api/plugin/kira_magpie_acp_cache/avatar" in route_paths
    assert "/api/plugin/kira_magpie_acp_cache/status" in route_paths
    assert "/api/plugin/kira_magpie_acp_cache/reset" in route_paths
    assert "/api/plugin/kira_magpie_acp_cache/breaker/reset" in route_paths
    assert "/api/plugin/kira_magpie_acp_cache/settings" in route_paths
    assert "/page/plugin/kira_magpie_acp_cache/index" in route_paths


def test_webui_api_endpoints_and_settings_hot_reload():
    """Verify status, session reset, breaker reset, and section-preserving settings API."""
    async def _run():
        plugin_main_mod._RELOAD_HANDOFF = None
        saved_updates: list[dict] = []

        class _FakePluginMgr:
            def __init__(self, initial_cfg):
                self.plugin_configs = {"kira_magpie_acp_cache": copy.deepcopy(initial_cfg)}

            async def update_plugin_config(self, pid, patch_cfg):
                assert pid == "kira_magpie_acp_cache"
                saved_updates.append(copy.deepcopy(patch_cfg))
                cur = self.plugin_configs[pid]
                for k, v in patch_cfg.items():
                    cur[k] = copy.deepcopy(v)
                return copy.deepcopy(cur)

        initial_cfg = {
            "section_general": {
                "enabled": True,
                "auto_detect": True,
                "model_prefixes": ["agy-cli/", "custom-acp/"],
            },
            "section_thinking": {
                "thinking_effort": "default",
                "apply_effort_to_non_im": True,
            },
            "section_ledger": {
                "enable_ledger": True,
                "max_cached_turns": 25,
                "idle_reset_seconds": 300,
                "ksm_delta_sync": True,
                "sync_reply_message_ids": True,
            },
            "section_compat": {
                "fix_anthropic_stream_usage": True,
                "debug_log": False,
            },
        }
        class _FakeProviderMgr:
            def get_all_providers(self):
                return {"p_magpie": SimpleNamespace(), "p_other": SimpleNamespace()}

            def get_provider_info(self, pid):
                if pid == "p_magpie":
                    return SimpleNamespace(
                        provider_name="Local Magpie",
                        provider_config={"base_url": "http://127.0.0.1:3425"},
                    )
                return SimpleNamespace(
                    provider_name="Cloud API",
                    provider_config={"base_url": "https://api.example.com"},
                )

            def get_models(self, pid):
                if pid == "p_magpie":
                    return {"llm": {"m1": {"model_name": "agy-cli/gemini-4-hydrogen"}}}
                return {"llm": {"m2": {"model_name": "gpt-4.1-mini"}}}

        fake_mgr = _FakePluginMgr(initial_cfg)
        ctx = SimpleNamespace(
            event_bus=None, plugin_mgr=fake_mgr, provider_mgr=_FakeProviderMgr()
        )
        plugin = MagpieACPCachePlugin(ctx, initial_cfg)
        await plugin.initialize()

        try:
            # Avatar endpoint serves custom PNG icon
            avatar_resp = await plugin.api_avatar()
            assert avatar_resp.media_type == "image/png"
            assert avatar_resp.body.startswith(b"\x89PNG")

            # Seed one active session and one event
            key = ("qq:dm:webui_1", "prov_a", "http://127.0.0.1:3425")
            plan = plugin.ledger.prepare(
                key=key,
                sid="qq:dm:webui_1",
                turn_id="t1",
                resolved_messages=[
                    {"role": "system", "content": "sys"},
                    {"role": "user", "content": "hello"},
                ],
                settings=plugin.settings,
            )
            plugin.ledger.commit(plan, assistant_text="<msg><text>hi</text></msg>")
            plugin.ledger.record_usage(10000, 8500)
            plugin.ledger.record_event(
                sid="qq:dm:webui_1",
                mode="warm_hit",
                effort="low",
                model="agy-cli/gemini-4-hydrogen",
                wire_msgs=4,
                input_tokens=10000,
                cached_tokens=8500,
                output_tokens=120,
            )

            status = await plugin.api_status()
            assert status["version"] == plugin_main_mod.PLUGIN_VERSION
            assert status["summary"]["active_sessions"] == 1
            assert status["summary"]["avg_cache_hit_rate"] == 85.0
            assert status["summary"]["usage_cache_read_total"] == 8500
            assert len(status["sessions"]) == 1
            assert status["sessions"][0]["sid"] == "qq:dm:webui_1"
            assert len(status["recent_events"]) == 1
            assert status["recent_events"][0]["hit_rate"] == 85.0
            assert len(status["health"]) == 5
            assert len(status["matched_models"]) == 2
            assert status["matched_models"][0]["model_name"] == "agy-cli/gemini-4-hydrogen"
            assert status["matched_models"][0]["matched"] is True
            assert status["matched_models"][1]["matched"] is False
            assert "85.0%" in plugin.widget_acp_cache_rate()
            assert "1 活跃" in plugin.widget_acp_sessions_effort()

            # Trip a breaker and reset it via API
            plugin.patches._handles[0].breaker.record_failure(RuntimeError("boom"))
            assert plugin.patches.health()[0]["consecutive_failures"] == 1
            bad_br = await plugin.api_breaker_reset({"name": "nonexistent"})
            assert bad_br["ok"] is False
            ok_br = await plugin.api_breaker_reset({"name": plugin.patches._handles[0].name})
            assert ok_br["ok"] is True
            assert plugin.patches.health()[0]["consecutive_failures"] == 0

            # Settings API: switch effort, thresholds (including 0=unlimited), and custom lists without clobbering untouched fields
            bad_eff = await plugin.api_settings({"thinking_effort": "ultra_mega"})
            assert bad_eff["ok"] is False
            ok_set = await plugin.api_settings(
                {
                    "thinking_effort": "low",
                    "max_cached_turns": 0,
                    "idle_reset_seconds": 0,
                    "max_ledger_chars": 0,
                    "max_media_mb": 0,
                    "extra_provider_keywords": "magpie-agy, custom-route",
                    "debug_log": True,
                }
            )
            assert ok_set["ok"] is True and ok_set["persisted"] is True
            assert ok_set["settings"]["thinking_effort"] == "low"
            assert ok_set["settings"]["max_cached_turns"] == 0
            assert ok_set["settings"]["idle_reset_seconds"] == 0
            assert ok_set["settings"]["max_ledger_chars"] == 0
            assert ok_set["settings"]["max_media_mb"] == 0
            assert "reset_on_ksm_summary" not in ok_set["settings"]
            assert ok_set["settings"]["extra_provider_keywords"] == ["magpie-agy", "custom-route"]
            assert ok_set["settings"]["debug_log"] is True
            # Untouched fields inside both touched and untouched sections survived!
            assert fake_mgr.plugin_configs["kira_magpie_acp_cache"]["section_general"]["model_prefixes"] == [
                "agy-cli/",
                "custom-acp/",
            ]
            assert fake_mgr.plugin_configs["kira_magpie_acp_cache"]["section_thinking"]["apply_effort_to_non_im"] is True

            # Reset single session & reset all
            bad_rst = await plugin.api_reset({})
            assert bad_rst["ok"] is False
            rst1 = await plugin.api_reset({"sid": "qq:dm:webui_1"})
            assert rst1["ok"] is True and rst1["cleared"] == 1
            assert plugin.ledger.summary()["active_sessions"] == 0
            rst_all = await plugin.api_reset({"all": True})
            assert rst_all["ok"] is True and rst_all["scope"] == "all"
        finally:
            await plugin.terminate()
            plugin_main_mod._RELOAD_HANDOFF = None

    asyncio.run(_run())


def test_unlimited_defaults_and_context_overflow_self_healing():
    """Verify v1.2.0 unlimited defaults (all caps 0) and automatic self-healing on real overflow."""
    defaults = PluginSettings.from_raw({})
    assert defaults.idle_reset_seconds == 0
    assert defaults.max_cached_turns == 0
    assert defaults.max_ledger_chars == 0
    assert defaults.max_media_mb == 0
    assert defaults.max_media_bytes == 0
    assert not hasattr(defaults, "reset_on_ksm_summary")

    ledger = ACPSessionLedger()
    key = ("qq:dm:unlimited", "prov", "http://127.0.0.1:3425")
    sys_msg = {"role": "system", "content": "sys"}
    hist: list[dict] = []

    # 35 turns with 1-hour idle gaps and large payloads all remain warm_hit!
    for turn in range(1, 36):
        user_msg = {"role": "user", "content": f"turn {turn} " + ("x" * 6000)}
        plan = ledger.prepare(
            key=key,
            sid="qq:dm:unlimited",
            turn_id=f"u{turn}",
            resolved_messages=[sys_msg] + hist + [user_msg],
            settings=defaults,
            now=1000.0 + turn * 3600.0,
        )
        if turn == 1:
            assert plan.mode == "cold_start"
        else:
            assert plan.mode == "warm_hit", f"unexpected reset at turn {turn}: {plan.reset_reason}"
        reply = f"<msg><text>ok {turn}</text></msg>"
        ledger.commit(plan, assistant_text=reply, now=1001.0 + turn * 3600.0)
        hist.extend([user_msg, {"role": "assistant", "content": reply}])
        hist = hist[-10:]

    # Transient 429 / network timeout on warm_hit must NOT discard the warm ledger
    p_retry = ledger.prepare(
        key=key,
        sid="qq:dm:unlimited",
        turn_id="u36",
        resolved_messages=[sys_msg] + hist + [{"role": "user", "content": "ping"}],
        settings=defaults,
        now=200000.0,
    )
    assert p_retry.mode == "warm_hit"
    ledger.abort(p_retry, RuntimeError("429 Too Many Requests: rate limit exceeded"))

    p_after_429 = ledger.prepare(
        key=key,
        sid="qq:dm:unlimited",
        turn_id="u36b",
        resolved_messages=[sys_msg] + hist + [{"role": "user", "content": "ping"}],
        settings=defaults,
        now=200005.0,
    )
    assert p_after_429.mode == "warm_hit"

    # Real upstream context-overflow / 413 error (including wrapped __cause__) MUST self-heal
    class _Status413Error(Exception):
        status_code = 413

    try:
        try:
            raise _Status413Error("body too big")
        except _Status413Error as inner:
            raise RuntimeError("provider error") from inner
    except RuntimeError as wrapped_413:
        ledger.abort(p_after_429, wrapped_413)
    p_healed = ledger.prepare(
        key=key,
        sid="qq:dm:unlimited",
        turn_id="u37",
        resolved_messages=[sys_msg] + hist + [{"role": "user", "content": "recover"}],
        settings=defaults,
        now=200010.0,
    )
    assert p_healed.mode == "cold_start"
    assert p_healed.reset_reason == "context_overflow"


def test_v120_one_time_config_migration():
    """Verify strictly one-time migration of legacy v1.0/v1.1 caps without clobbering future edits."""
    import tempfile
    from importlib import import_module
    _cm = import_module(f"{PKG}.config_migrations")
    marker_applied = _cm.marker_applied
    run_v120_migration = _cm.run_v120_migration

    async def _run():
        with tempfile.TemporaryDirectory() as tmpdir:
            data_dir = Path(tmpdir)
            update_calls: list[dict] = []

            class _FakeLogger:
                def info(self, *_a, **_kw):
                    pass

                def warning(self, *_a, **_kw):
                    pass

            class _FakeMgr:
                def __init__(self, cfg, fail_update: bool = False):
                    self.plugin_configs = {"kira_magpie_acp_cache": copy.deepcopy(cfg)}
                    self.plugin_instances = {}
                    self.fail_update = fail_update

                def is_plugin_enabled(self, _pid):
                    return True

                def get_plugin_config(self, pid):
                    return copy.deepcopy(self.plugin_configs[pid])

                async def update_plugin_config(self, pid, patch_cfg):
                    if self.fail_update:
                        raise IOError("disk full")
                    update_calls.append(copy.deepcopy(patch_cfg))
                    for k, v in patch_cfg.items():
                        self.plugin_configs[pid][k] = copy.deepcopy(v)
                    return copy.deepcopy(self.plugin_configs[pid])

            legacy_cfg = {
                "section_general": {"enabled": True, "model_prefixes": ["agy-cli/", "my-acp/"]},
                "section_thinking": {"thinking_effort": "low"},
                "section_ledger": {
                    "enable_ledger": True,
                    "max_cached_turns": 25,
                    "idle_reset_seconds": 300,
                    "max_ledger_chars": 180000,
                    "max_media_mb": 8,
                    "ksm_delta_sync": True,
                    "ksm_delta_max_items": 20,
                    "sync_reply_message_ids": True,
                },
            }

            # 1. Failed update rolls back marker so next load retries
            mgr_fail = _FakeMgr(legacy_cfg, fail_update=True)
            plug_fail = SimpleNamespace(ctx=SimpleNamespace(plugin_mgr=mgr_fail), plugin_cfg=legacy_cfg)
            mgr_fail.plugin_instances["kira_magpie_acp_cache"] = plug_fail
            res_err = await run_v120_migration(plug_fail, "kira_magpie_acp_cache", data_dir, _FakeLogger())
            assert res_err == "error"
            assert not marker_applied(data_dir)

            # 2. Successful one-time migration sets all 4 numeric caps to 0
            mgr = _FakeMgr(legacy_cfg)
            plug = SimpleNamespace(ctx=SimpleNamespace(plugin_mgr=mgr), plugin_cfg=legacy_cfg)
            mgr.plugin_instances["kira_magpie_acp_cache"] = plug
            res1 = await run_v120_migration(plug, "kira_magpie_acp_cache", data_dir, _FakeLogger())
            assert res1 == "migrated"
            assert marker_applied(data_dir)
            assert len(update_calls) == 1
            migrated_ledger = mgr.plugin_configs["kira_magpie_acp_cache"]["section_ledger"]
            assert migrated_ledger["idle_reset_seconds"] == 0
            assert migrated_ledger["max_cached_turns"] == 0
            assert migrated_ledger["max_ledger_chars"] == 0
            assert migrated_ledger["max_media_mb"] == 0
            assert "reset_on_ksm_summary" not in migrated_ledger
            # Untouched settings preserved intact!
            assert migrated_ledger["ksm_delta_max_items"] == 20
            assert mgr.plugin_configs["kira_magpie_acp_cache"]["section_thinking"]["thinking_effort"] == "low"
            assert mgr.plugin_configs["kira_magpie_acp_cache"]["section_general"]["model_prefixes"] == [
                "agy-cli/",
                "my-acp/",
            ]

            # 3. User later manually sets custom values -> subsequent run MUST skip and never overwrite
            mgr.plugin_configs["kira_magpie_acp_cache"]["section_ledger"]["idle_reset_seconds"] = 900
            res2 = await run_v120_migration(plug, "kira_magpie_acp_cache", data_dir, _FakeLogger())
            assert res2 == "skip"
            assert mgr.plugin_configs["kira_magpie_acp_cache"]["section_ledger"]["idle_reset_seconds"] == 900
            assert len(update_calls) == 1

            # 4. Fresh install (already all 0) only marks without triggering update_plugin_config reload
            fresh_dir = Path(tmpdir) / "fresh"
            fresh_cfg = {
                "section_ledger": {
                    "idle_reset_seconds": 0,
                    "max_cached_turns": 0,
                    "max_ledger_chars": 0,
                    "max_media_mb": 0,
                }
            }
            mgr_fresh = _FakeMgr(fresh_cfg)
            plug_fresh = SimpleNamespace(ctx=SimpleNamespace(plugin_mgr=mgr_fresh), plugin_cfg=fresh_cfg)
            mgr_fresh.plugin_instances["kira_magpie_acp_cache"] = plug_fresh
            res3 = await run_v120_migration(plug_fresh, "kira_magpie_acp_cache", fresh_dir, _FakeLogger())
            assert res3 == "marked"
            assert marker_applied(fresh_dir)
            assert len(update_calls) == 1

            # 5. End-to-end real deferred _migration_task hot-reload:
            # update_plugin_config() calls old.terminate() -> new.initialize() INSIDE
            # the running _migration_task; terminate() must NOT self-cancel it!
            e2e_dir = Path(tmpdir) / "e2e_reload"
            plugin_main_mod._RELOAD_HANDOFF = None
            reloaded_insts: list[MagpieACPCachePlugin] = []

            class _RealReloadMgr:
                def __init__(self, cfg):
                    self.plugin_configs = {"kira_magpie_acp_cache": copy.deepcopy(cfg)}
                    self.plugin_instances = {}
                    self.plugin_data_dir = e2e_dir

                def is_plugin_enabled(self, _pid):
                    return True

                def get_plugin_config(self, pid):
                    return copy.deepcopy(self.plugin_configs[pid])

                async def update_plugin_config(self, pid, patch_cfg):
                    for k, v in patch_cfg.items():
                        self.plugin_configs[pid][k] = copy.deepcopy(v)
                    old = self.plugin_instances.get(pid)
                    if old is not None:
                        await old.terminate()
                    new_inst = MagpieACPCachePlugin(old.ctx, copy.deepcopy(self.plugin_configs[pid]))
                    self.plugin_instances[pid] = new_inst
                    await new_inst.initialize()
                    reloaded_insts.append(new_inst)
                    return copy.deepcopy(self.plugin_configs[pid])

            rmgr = _RealReloadMgr(legacy_cfg)
            rctx = SimpleNamespace(
                event_bus=None,
                plugin_mgr=rmgr,
                get_plugin_data_dir=lambda: e2e_dir,
            )
            orig_delay = plugin_main_mod.MIGRATION_DELAY_S
            plugin_main_mod.MIGRATION_DELAY_S = 0.01
            p_old = MagpieACPCachePlugin(rctx, copy.deepcopy(legacy_cfg))
            rmgr.plugin_instances["kira_magpie_acp_cache"] = p_old
            try:
                await p_old.initialize()
                # Seed 1 warm session before migration fires so we verify zero cache loss!
                k_warm = ("qq:dm:warm_mig", "prov", "http://127.0.0.1:3425")
                pl = p_old.ledger.prepare(
                    key=k_warm,
                    sid="qq:dm:warm_mig",
                    turn_id="tm1",
                    resolved_messages=[
                        {"role": "system", "content": "sys"},
                        {"role": "user", "content": "hello"},
                    ],
                    settings=p_old.settings,
                )
                p_old.ledger.commit(pl, assistant_text="<msg><text>hi</text></msg>")
                assert p_old._migration_task is not None
                await p_old._migration_task
                assert len(reloaded_insts) == 1
                p_new = reloaded_insts[0]
                assert not p_new._terminated
                assert p_new.settings.idle_reset_seconds == 0
                assert p_new.settings.max_cached_turns == 0
                assert p_new.settings.max_ledger_chars == 0
                assert p_new.settings.max_media_mb == 0
                assert p_new.ledger.summary()["active_sessions"] == 1
                assert p_new._migration_task is None  # Marker prevented loop!
            finally:
                plugin_main_mod.MIGRATION_DELAY_S = orig_delay
                cur = rmgr.plugin_instances.get("kira_magpie_acp_cache")
                if cur is not None and not cur._terminated:
                    await cur.terminate()
                plugin_main_mod._RELOAD_HANDOFF = None

    asyncio.run(_run())


def test_hot_reload_with_provider_manager_bound_method_and_accelerator_proxy_cache():
    """Reproduce exact KiraAI8 failure: ProviderManager._guard_model_call binds
    client.chat_stream on the instance + kira_accelerator caches that client in
    _proxy_cache across hot-reload. Verify dynamic dispatch routes old bound
    methods to the new live plugin instance AND stale proxy entries are evicted.
    """
    async def _run():
        plugin_main_mod._RELOAD_HANDOFF = None
        captured: list[dict] = []

        model_info = SimpleNamespace(
            model_name="agy-cli/gemini-4-neon",
            provider_name="magpie（Anthropic）",
            provider_id="p_magpie",
            provider_config={"base_url": "http://127.0.0.1:3425/v1", "api_key": "magpie"},
            model_config={"max_tokens": 4096, "timeout": 120, "section_advanced": {}},
        )
        non_llm_proxy = SimpleNamespace(_wrapped=object())

        fake_accel = SimpleNamespace(_proxy_cache={})
        ctx = SimpleNamespace(
            event_bus=None,
            get_plugin_inst=lambda pid: fake_accel if pid == "kira_accelerator" else None,
        )

        p1 = MagpieACPCachePlugin(ctx, {"section_thinking": {"thinking_effort": "default"}})
        await p1.initialize()

        # Simulate ProviderManager.get_model_client() binding chat_stream as an instance attr
        client = AnthropicCompatibleLLMClient(model_info)
        bound_v1_stream = client.chat_stream

        async def _guarded_stream(*args, **kwargs):
            async for ch in bound_v1_stream(*args, **kwargs):
                yield ch

        client.chat_stream = _guarded_stream  # instance attribute traps bound_v1_stream!
        fake_accel._proxy_cache[("p_magpie", "m1")] = SimpleNamespace(_wrapped=client)
        fake_accel._proxy_cache[("other", "m2")] = non_llm_proxy

        ev = SimpleNamespace(sid="qq:gm:hot_reload_proxy")
        try:
            # Turn 1 on p1
            client._build_client = lambda: _FakeAsyncAnthropic(
                captured, "<msg><text>t1</text></msg>", 0
            )
            await _init_client(client)
            req1 = LLMRequest(
                messages=[
                    OpenAIMessage(role="system", content="Persona"),
                    OpenAIMessage(role="user", content="hello 1"),
                ]
            )
            await p1.tag_im_request(ev, req1)
            chunks1 = [c async for c in client.chat_stream(req1)]
            assert chunks1[-1].is_final
            assert p1.ledger.summary()["active_sessions"] == 1

            # Hot-reload: p1 terminates, p2 initializes with thinking_effort="low"
            await p1.terminate()
            p2 = MagpieACPCachePlugin(ctx, {"section_thinking": {"thinking_effort": "low"}})
            await p2.initialize()
            try:
                # 1. v1.3.0 no longer reaches into accelerator's private proxy cache;
                #    dynamic owner dispatch handles the old bound method directly.
                assert ("p_magpie", "m1") in fake_accel._proxy_cache
                assert ("other", "m2") in fake_accel._proxy_cache

                # 2. EVEN calling the OLD client instance directly (bound to p1's wrapper!)
                # MUST dynamically dispatch to p2, hit warm cache, inject p2's effort, and update p2 UI stats!
                client._build_client = lambda: _FakeAsyncAnthropic(
                    captured, "<msg><text>t2</text></msg>", 42000
                )
                await _init_client(client)
                req2 = LLMRequest(
                    messages=[
                        OpenAIMessage(role="system", content="Persona"),
                        OpenAIMessage(role="user", content="hello 1"),
                        OpenAIMessage(role="assistant", content='<msg message_id="1"><text>t1</text></msg>'),
                        OpenAIMessage(role="user", content="hello 2"),
                    ]
                )
                await p2.tag_im_request(ev, req2)
                chunks2 = [c async for c in client.chat_stream(req2)]
                assert _usage_get(chunks2[-1].usage, "cached_tokens") == 42000
                assert captured[1]["extra_headers"]["X-Magpie-Effort"] == "low"
                assert captured[1]["messages"][0] == captured[0]["messages"][0]

                st = await p2.api_status()
                assert st["summary"]["warm_hits"] == 1
                assert st["summary"]["usage_samples"] == 2
                assert len(st["recent_events"]) == 2
                assert st["recent_events"][0]["hit_rate"] > 90.0
                assert "%" in p2.widget_acp_cache_rate()
            finally:
                await p2.terminate()
                plugin_main_mod._RELOAD_HANDOFF = None
        finally:
            if not p1._terminated:
                await p1.terminate()
            plugin_main_mod._RELOAD_HANDOFF = None

    asyncio.run(_run())


def test_v122_unlimited_ksm_delta_and_migration():
    """v1.2.2: ksm_delta_max_items defaults to 0 (unlimited), positive cap still works,
    and one-time migration upgrades legacy default 12 -> 0 without touching custom values.
    """
    # 1. Default settings & unlimited delta sync (>12 unseen cross-session messages all synced)
    default_settings = PluginSettings.from_raw({})
    assert default_settings.ksm_delta_max_items == 0

    ledger = ACPSessionLedger()
    key = ("qq:gm:delta_unlimited", "magpie", "http://127.0.0.1:3425/v1")
    p1 = ledger.prepare(
        key=key,
        sid="qq:gm:delta_unlimited",
        turn_id="t1",
        resolved_messages=[
            {"role": "system", "content": "Persona"},
            {"role": "user", "content": "turn 1 msg"},
        ],
        settings=default_settings,
    )
    ledger.commit(p1, assistant_text="<msg><text>reply 1</text></msg>")

    unseen_18 = [
        {"role": "user", "content": f"[source:other_group] cross msg #{i}"}
        for i in range(1, 19)
    ]
    p2 = ledger.prepare(
        key=key,
        sid="qq:gm:delta_unlimited",
        turn_id="t2",
        resolved_messages=[
            {"role": "system", "content": "Persona"},
            {"role": "user", "content": "turn 1 msg"},
            {"role": "assistant", "content": "<msg><text>reply 1</text></msg>"},
            *unseen_18,
            {"role": "user", "content": "turn 2 msg"},
        ],
        settings=default_settings,
    )
    assert p2.mode == "warm_hit"
    assert p2.delta_count == 18
    last_user_txt = p2.wire_messages[-1]["content"]
    assert "cross msg #1" in last_user_txt
    assert "cross msg #18" in last_user_txt

    # 2. Explicit positive cap still keeps newest N items
    capped_settings = PluginSettings.from_raw({"section_ledger": {"ksm_delta_max_items": 3}})
    assert capped_settings.ksm_delta_max_items == 3
    ledger_cap = ACPSessionLedger()
    q1 = ledger_cap.prepare(
        key=key,
        sid="qq:gm:delta_unlimited",
        turn_id="c1",
        resolved_messages=[
            {"role": "system", "content": "Persona"},
            {"role": "user", "content": "turn 1 msg"},
        ],
        settings=capped_settings,
    )
    ledger_cap.commit(q1, assistant_text="<msg><text>reply 1</text></msg>")
    q2 = ledger_cap.prepare(
        key=key,
        sid="qq:gm:delta_unlimited",
        turn_id="c2",
        resolved_messages=[
            {"role": "system", "content": "Persona"},
            {"role": "user", "content": "turn 1 msg"},
            {"role": "assistant", "content": "<msg><text>reply 1</text></msg>"},
            *unseen_18,
            {"role": "user", "content": "turn 2 msg"},
        ],
        settings=capped_settings,
    )
    assert q2.delta_count == 3
    cap_txt = q2.wire_messages[-1]["content"]
    assert "cross msg #16" in cap_txt and "cross msg #18" in cap_txt
    assert "cross msg #1\n" not in cap_txt

    # 3. One-time v1.2.2 migration: 12 -> 0, custom value preserved, WebUI accepts 0
    import tempfile
    from importlib import import_module
    _cm = import_module(f"{PKG}.config_migrations")
    MIGRATION_KEY = _cm.MIGRATION_KEY
    MIGRATION_KEY_V122 = _cm.MIGRATION_KEY_V122
    has_pending_migrations = _cm.has_pending_migrations
    marker_applied = _cm.marker_applied
    run_pending_migrations = _cm.run_pending_migrations
    write_marker = _cm.write_marker

    async def _run():

        class _Log:
            def info(self, *a, **kw):
                pass
            def warning(self, *a, **kw):
                pass

        class _Mgr:
            def __init__(self, cfg):
                self.plugin_configs = {"kira_magpie_acp_cache": copy.deepcopy(cfg)}
                self.plugin_instances = {}
                self.updates = []
            def is_plugin_enabled(self, _pid):
                return True
            def get_plugin_config(self, pid):
                return copy.deepcopy(self.plugin_configs[pid])
            async def update_plugin_config(self, pid, patch):
                self.updates.append(copy.deepcopy(patch))
                for k, v in patch.items():
                    self.plugin_configs[pid][k] = copy.deepcopy(v)
                return copy.deepcopy(self.plugin_configs[pid])

        with tempfile.TemporaryDirectory() as tmpdir:
            # Case A: upgrading from v1.2.1 (v1.2.0 already applied, ksm_delta_max_items=12)
            dir_a = Path(tmpdir) / "from_v121"
            write_marker(dir_a, migrated=True, key=MIGRATION_KEY)
            assert has_pending_migrations(dir_a)
            cfg_a = {
                "section_ledger": {
                    "idle_reset_seconds": 0,
                    "max_cached_turns": 0,
                    "max_ledger_chars": 0,
                    "max_media_mb": 0,
                    "ksm_delta_max_items": 12,
                }
            }
            mgr_a = _Mgr(cfg_a)
            plug_a = SimpleNamespace(ctx=SimpleNamespace(plugin_mgr=mgr_a), plugin_cfg=cfg_a)
            mgr_a.plugin_instances["kira_magpie_acp_cache"] = plug_a
            res_a = await run_pending_migrations(plug_a, "kira_magpie_acp_cache", dir_a, _Log())
            assert res_a == "migrated"
            assert mgr_a.plugin_configs["kira_magpie_acp_cache"]["section_ledger"]["ksm_delta_max_items"] == 0
            assert marker_applied(dir_a, MIGRATION_KEY_V122)
            assert not has_pending_migrations(dir_a)

            # Case B: user customized ksm_delta_max_items=20 -> must NOT be overwritten
            dir_b = Path(tmpdir) / "custom_20"
            write_marker(dir_b, migrated=True, key=MIGRATION_KEY)
            cfg_b = {"section_ledger": {"ksm_delta_max_items": 20}}
            mgr_b = _Mgr(cfg_b)
            plug_b = SimpleNamespace(ctx=SimpleNamespace(plugin_mgr=mgr_b), plugin_cfg=cfg_b)
            mgr_b.plugin_instances["kira_magpie_acp_cache"] = plug_b
            res_b = await run_pending_migrations(plug_b, "kira_magpie_acp_cache", dir_b, _Log())
            assert res_b == "marked"
            assert mgr_b.plugin_configs["kira_magpie_acp_cache"]["section_ledger"]["ksm_delta_max_items"] == 20
            assert len(mgr_b.updates) == 0

            # Case C: upgrading directly from v1.0.0 -> both v1.2.0 + v1.2.2 in ONE update_plugin_config call
            dir_c = Path(tmpdir) / "from_v100"
            cfg_c = {
                "section_ledger": {
                    "idle_reset_seconds": 300,
                    "max_cached_turns": 25,
                    "max_ledger_chars": 180000,
                    "max_media_mb": 8,
                    "ksm_delta_max_items": 12,
                }
            }
            mgr_c = _Mgr(cfg_c)
            plug_c = SimpleNamespace(ctx=SimpleNamespace(plugin_mgr=mgr_c), plugin_cfg=cfg_c)
            mgr_c.plugin_instances["kira_magpie_acp_cache"] = plug_c
            res_c = await run_pending_migrations(plug_c, "kira_magpie_acp_cache", dir_c, _Log())
            assert res_c == "migrated"
            assert len(mgr_c.updates) == 1
            led_c = mgr_c.plugin_configs["kira_magpie_acp_cache"]["section_ledger"]
            assert led_c["idle_reset_seconds"] == 0
            assert led_c["ksm_delta_max_items"] == 0
            assert not has_pending_migrations(dir_c)

            # Case D: WebUI settings API accepts ksm_delta_max_items=0 cleanly
            plug_ui = MagpieACPCachePlugin(
                SimpleNamespace(event_bus=None, plugin_mgr=mgr_b),
                copy.deepcopy(cfg_b),
            )
            mgr_b.plugin_instances["kira_magpie_acp_cache"] = plug_ui
            await plug_ui.initialize()
            try:
                resp = await plug_ui.api_settings({"ksm_delta_max_items": 0})
                assert resp["ok"] is True
                assert resp["settings"]["ksm_delta_max_items"] == 0
            finally:
                await plug_ui.terminate()

    asyncio.run(_run())


def test_v123_alife_memory_reboot_ads_ksm_compact_and_no_delta_truncation():
    """Verify v1.2.3 ecosystem fixes:
    1. alife_memory_z / qq-enhance2 / sustained-chat persist=False user_prompt blocks
       are sent verbatim without causing false <context_sync> echoes on the next turn.
    2. KSM source_tag_mode='compact' ([gm:123|群名]) & prefix ([group_name:...]) do not
       trigger duplicate delta echoes.
    3. Cold-session wake-up messages > 500 chars are synced verbatim without truncation.
    4. Empty history guard (len(conv_msgs) <= 1) cleanly resets as session_cleared.
    """
    from core.prompt_manager import Prompt

    # 1. alife_memory_z + qq-enhance2 persist=False end-to-end test
    async def _run_alife():
        plugin_main_mod._RELOAD_HANDOFF = None
        captured: list[dict] = []
        model_info = SimpleNamespace(
            model_name="agy-cli/gemini-4-neon",
            provider_name="magpie（Anthropic）",
            provider_id="p_magpie",
            provider_config={"base_url": "http://127.0.0.1:3425/v1", "api_key": "magpie"},
            model_config={"max_tokens": 4096, "timeout": 120, "section_advanced": {}},
        )
        p = MagpieACPCachePlugin(SimpleNamespace(event_bus=None), {})
        await p.initialize()
        try:
            client = AnthropicCompatibleLLMClient(model_info)
            ev = SimpleNamespace(sid="qq:gm:alife_test")

            # Turn 1: alife_memory_z + qq-enhance2 inject persist=False prompts
            client._build_client = lambda: _FakeAsyncAnthropic(
                captured, "<msg><text>reply 1</text></msg>", 0
            )
            await _init_client(client)
            alife_block_1 = '{"m":{"facts":["user likes matcha"]}}'
            qq_env_1 = "[群动态·截至 07:45]\n· 用户A 拍了拍 你"
            user_text_1 = "[Dec 12 2026 07:45 Sat] [message_id: 101] | 早上好呀"
            req1 = LLMRequest(
                messages=[
                    OpenAIMessage(role="system", content="Persona + alife_rules"),
                    OpenAIMessage(
                        role="user",
                        content=f"{alife_block_1}\n{qq_env_1}\n{user_text_1}",
                    ),
                ],
                user_prompt=[
                    Prompt(alife_block_1, name="alife_memory", persist=False),
                    Prompt(qq_env_1, name="qq_social_env", persist=False),
                    Prompt(user_text_1, name="message", persist=True),
                ],
            )
            await p.tag_im_request(ev, req1)
            _ = [c async for c in client.chat_stream(req1)]
            # Verify alife_memory_z content reached upstream verbatim!
            sent_t1 = str(captured[0]["messages"][-1]["content"])
            assert "user likes matcha" in sent_t1
            assert "早上好呀" in sent_t1

            # Turn 2: KiraAI persisted ONLY user_text_1 (no alife_block_1, no qq_env_1)
            # AND KSM compact mode prepended [gm:100|测试群] to Turn 1's saved message!
            client._build_client = lambda: _FakeAsyncAnthropic(
                captured, "<msg><text>reply 2</text></msg>", 35000
            )
            alife_block_2 = '{"m":{"facts":["user likes matcha","new fact"]}}'
            user_text_2 = "[Dec 12 2026 07:46 Sat] [message_id: 102] | 今天吃啥"
            req2 = LLMRequest(
                messages=[
                    OpenAIMessage(role="system", content="Persona + alife_rules"),
                    OpenAIMessage(role="user", content=f"[gm:100|测试群] {user_text_1}"),
                    OpenAIMessage(
                        role="assistant",
                        content='<msg message_id="9001"><text>reply 1</text></msg>',
                    ),
                    OpenAIMessage(role="user", content=f"{alife_block_2}\n{user_text_2}"),
                ],
                user_prompt=[
                    Prompt(alife_block_2, name="alife_memory", persist=False),
                    Prompt(user_text_2, name="message", persist=True),
                ],
            )
            await p.tag_im_request(ev, req2)
            _ = [c async for c in client.chat_stream(req2)]

            # Prefix byte-identical, new alife_memory intact, ZERO false delta echo of user_text_1!
            assert captured[1]["messages"][0] == captured[0]["messages"][0]
            sent_t2 = str(captured[1]["messages"][-1]["content"])
            assert "new fact" in sent_t2
            assert "Recent updates from other merged sessions" not in sent_t2
            assert p.ledger.stats["ksm_deltas_synced"] == 0
        finally:
            await p.terminate()
            plugin_main_mod._RELOAD_HANDOFF = None

    asyncio.run(_run_alife())

    # 2. KSM compact/prefix tags, cold-session long messages without truncation,
    #    and empty-history fallback guard (len(conv_msgs) <= 1).
    settings_keep = PluginSettings(ksm_delta_sync=True, ksm_delta_max_items=0)
    ledger = ACPSessionLedger()
    key = ("qq:gm:reboot_ads", "magpie", "http://127.0.0.1:3425/v1")
    p1 = ledger.prepare(
        key=key,
        sid="qq:gm:reboot_ads",
        turn_id="r1",
        resolved_messages=[
            {"role": "system", "content": "Persona"},
            {"role": "user", "content": "turn 1"},
        ],
        settings=settings_keep,
    )
    ledger.commit(p1, assistant_text="<msg><text>a1</text></msg>")

    # 2a. KSM prefix tag [session: ...][group_name: ...] keeps identical fingerprint (0 false deltas)
    p2 = ledger.prepare(
        key=key,
        sid="qq:gm:reboot_ads",
        turn_id="r2",
        resolved_messages=[
            {"role": "system", "content": "Persona"},
            {"role": "user", "content": "[session: qq:gm:reboot_ads] [group_name: 测试群] turn 1"},
            {"role": "assistant", "content": "<msg><text>a1</text></msg>"},
            {"role": "user", "content": "turn 2"},
        ],
        settings=settings_keep,
    )
    assert p2.mode == "warm_hit"
    assert p2.delta_count == 0
    ledger.commit(p2, assistant_text="<msg><text>a2</text></msg>")

    # 2b. Cold session wakes up with an 850-char image description -> synced verbatim without truncation!
    long_cold_msg = "[gm:999|冷群] [Image " + ("细节描述" * 210) + "]"
    assert len(long_cold_msg) > 800
    p3 = ledger.prepare(
        key=key,
        sid="qq:gm:reboot_ads",
        turn_id="r3",
        resolved_messages=[
            {"role": "system", "content": "Persona"},
            {"role": "user", "content": long_cold_msg},
            {"role": "user", "content": "turn 2"},
            {"role": "assistant", "content": "<msg><text>a2</text></msg>"},
            {"role": "user", "content": "turn 3"},
        ],
        settings=settings_keep,
    )
    assert p3.mode == "warm_hit"
    assert p3.delta_count == 1
    wire_last = p3.wire_messages[-1]["content"]
    assert long_cold_msg in wire_last
    assert "...(truncated)" not in wire_last
    ledger.commit(p3, assistant_text="<msg><text>a3</text></msg>")

    # 2c. Empty history guard (len(conv_msgs) <= 1) cleanly resets as session_cleared
    p4 = ledger.prepare(
        key=key,
        sid="qq:gm:reboot_ads",
        turn_id="r4",
        resolved_messages=[
            {"role": "system", "content": "Persona"},
            {"role": "user", "content": "fresh turn after empty history"},
        ],
        settings=settings_keep,
    )
    assert p4.mode == "cold_start"
    assert p4.reset_reason == "session_cleared"
    assert len(p4.wire_messages) == 2


def test_v123_unified_session_lifecycle_events_and_race_guard():
    """Verify single-source-of-truth EventBus lifecycle handling:
    1. session_memory_written with real change resets ledger (WebUI clear/edit, KSM hard_reset, ADS, /reboot).
    2. session_memory_written no-op (old_memory == new_memory) keeps warm cache intact.
    3. session_deleted resets ledger and records session_deleted reason.
    4. In-flight race guard prevents stale cold_start/warm_hit commit() after concurrent invalidation or clear_all().
    5. Same-turn queued EventBus dispatch is drained during tag_im_request before prepare().
    6. Legacy config files containing old reset_on_ksm_summary load cleanly without errors.
    """
    # Legacy config key is silently ignored
    legacy_settings = PluginSettings.from_raw(
        {"section_ledger": {"reset_on_ksm_summary": True, "ksm_delta_max_items": 0}}
    )
    assert not hasattr(legacy_settings, "reset_on_ksm_summary")
    assert legacy_settings.ksm_delta_max_items == 0

    async def _run():
        plugin_main_mod._RELOAD_HANDOFF = None

        class _AsyncEventBus:
            def __init__(self):
                self.subs: dict[str, list] = {}
                self.queue: asyncio.Queue = asyncio.Queue()
                self._task: asyncio.Task | None = None

            def subscribe(self, ev, fn):
                self.subs.setdefault(ev, []).append(fn)

            def unsubscribe(self, ev, fn):
                if ev in self.subs and fn in self.subs[ev]:
                    self.subs[ev].remove(fn)

            async def publish(self, event):
                await self.queue.put(event)

            async def _dispatch_loop(self):
                while True:
                    event = await self.queue.get()
                    ev_type = getattr(event, "event_type", None)
                    for fn in tuple(self.subs.get(ev_type, [])):
                        asyncio.create_task(fn(event))

            def start(self):
                self._task = asyncio.create_task(self._dispatch_loop())

            def stop(self):
                if self._task is not None:
                    self._task.cancel()

        bus = _AsyncEventBus()
        bus.start()
        ctx = SimpleNamespace(event_bus=bus)
        plugin = MagpieACPCachePlugin(ctx, {})
        await plugin.initialize()
        try:
            await asyncio.sleep(0)  # Let dispatcher block on queue.get()
            sid = "qq:gm:lifecycle_1"
            key = (sid, "magpie", "http://127.0.0.1:3425/v1")
            sys_msg = {"role": "system", "content": "Persona"}

            # Seed warm ledger
            p1 = plugin.ledger.prepare(
                key=key,
                sid=sid,
                turn_id="l1",
                resolved_messages=[sys_msg, {"role": "user", "content": "turn 1"}],
                settings=plugin.settings,
            )
            plugin.ledger.commit(p1, assistant_text="<msg><text>reply 1</text></msg>")
            assert plugin.ledger.summary()["active_sessions"] == 1

            # 1. No-op session_memory_written (old == new) must NOT invalidate warm cache
            same_mem = [[{"role": "user", "content": "turn 1"}, {"role": "assistant", "content": "reply 1"}]]
            for fn in list(bus.subs.get("session_memory_written", [])):
                await fn(
                    SimpleNamespace(
                        event_type="session_memory_written",
                        payload={"session": sid, "old_memory": same_mem, "new_memory": copy.deepcopy(same_mem)},
                    )
                )
            assert plugin.ledger.summary()["active_sessions"] == 1

            # 2. Real session_memory_written (WebUI edit/clear, KSM hard_reset, ADS, /reboot) invalidates immediately
            new_mem = [[{"role": "user", "content": "[前情摘要|系统注入] compacted"}]]
            for fn in list(bus.subs.get("session_memory_written", [])):
                await fn(
                    SimpleNamespace(
                        event_type="session_memory_written",
                        payload={"session": sid, "old_memory": same_mem, "new_memory": new_mem},
                    )
                )
            assert plugin.ledger.summary()["active_sessions"] == 0

            # Next turn cold-starts with truthful reason "session_memory_written"
            p2 = plugin.ledger.prepare(
                key=key,
                sid=sid,
                turn_id="l2",
                resolved_messages=[
                    sys_msg,
                    {"role": "user", "content": "[前情摘要|系统注入] compacted"},
                    {"role": "user", "content": "turn 2"},
                ],
                settings=plugin.settings,
            )
            assert p2.mode == "cold_start"
            assert p2.reset_reason == "session_memory_written"

            # 3. Race guard: async summary / WebUI write arrives WHILE cold_start p2 is in-flight!
            for fn in list(bus.subs.get("session_memory_written", [])):
                await fn(
                    SimpleNamespace(
                        event_type="session_memory_written",
                        payload={"session": sid, "old_memory": new_mem, "new_memory": []},
                    )
                )
            # p2 finishes later and calls commit() -> MUST be ignored (no stale resurrection!)
            plugin.ledger.commit(p2, assistant_text="<msg><text>stale reply 2</text></msg>")
            assert plugin.ledger.summary()["active_sessions"] == 0

            # 4. Same-turn queued EventBus dispatch (mirrors SessionManager._publish_session_event):
            # Re-seed warm ledger, queue session_memory_written via create_task, then call tag_im_request!
            p3 = plugin.ledger.prepare(
                key=key,
                sid=sid,
                turn_id="l3",
                resolved_messages=[sys_msg, {"role": "user", "content": "turn 3"}],
                settings=plugin.settings,
            )
            plugin.ledger.commit(p3, assistant_text="<msg><text>reply 3</text></msg>")
            assert plugin.ledger.summary()["active_sessions"] == 1

            asyncio.create_task(
                bus.publish(
                    SimpleNamespace(
                        event_type="session_memory_written",
                        payload={"session": sid, "old_memory": [["t3"]], "new_memory": [["summary"]]},
                    )
                )
            )
            req = LLMRequest(messages=[OpenAIMessage(role="user", content="turn 4")])
            await plugin.tag_im_request(SimpleNamespace(sid=sid), req)
            # tag_im_request drained the 3-hop EventBus queue BEFORE prepare() runs on the same turn!
            assert plugin.ledger.summary()["active_sessions"] == 0

            # 5. session_deleted invalidates and records reason "session_deleted"
            p4 = plugin.ledger.prepare(
                key=key,
                sid=sid,
                turn_id="l4",
                resolved_messages=[sys_msg, {"role": "user", "content": "turn 4"}],
                settings=plugin.settings,
            )
            assert p4.mode == "cold_start"
            assert p4.reset_reason == "session_memory_written"
            plugin.ledger.commit(p4, assistant_text="<msg><text>reply 4</text></msg>")

            for fn in list(bus.subs.get("session_deleted", [])):
                await fn(SimpleNamespace(event_type="session_deleted", payload={"session": sid}))
            assert plugin.ledger.summary()["active_sessions"] == 0
            p5 = plugin.ledger.prepare(
                key=key,
                sid=sid,
                turn_id="l5",
                resolved_messages=[sys_msg, {"role": "user", "content": "turn 5"}],
                settings=plugin.settings,
            )
            assert p5.mode == "cold_start"
            assert p5.reset_reason == "session_deleted"

            # 6. clear_all() during in-flight cold_start also blocks stale commit
            plugin.ledger.clear_all()
            plugin.ledger.commit(p5, assistant_text="<msg><text>stale reply 5</text></msg>")
            assert plugin.ledger.summary()["active_sessions"] == 0
        finally:
            bus.stop()
            await plugin.terminate()
            plugin_main_mod._RELOAD_HANDOFF = None

    asyncio.run(_run())



def test_stream_usage_shape_matches_running_core():
    """流式产出的 usage 必须是**当前核心**能消费的形态。

    3.4 及以前：dict（框架不读，插件自己用）
    3.5.0 起：``core.provider.TokenUsage``，框架会执行 ``usage.merge(chunk.usage)``
              ⇒ 给 dict 会 AttributeError（实测），给 dataclass 才安全。

    同时锁住数值：message_start 的 input 与 message_delta 的 cache_read 都要合并进来。
    """
    from core.provider.llm_model import LLMResponse
    from importlib import import_module
    stream_anthropic_with_merged_usage = import_module(
        f"{PKG}.stream_usage"
    ).stream_anthropic_with_merged_usage

    captured: list[dict] = []

    class _Client:
        def _build_client(self):
            return _FakeAsyncAnthropic(captured, "hi", 42000)

    async def _run():
        chunks = [
            c
            async for c in stream_anthropic_with_merged_usage(
                _Client(), {"model": "claude-test", "messages": [{"role": "user", "content": "x"}]}
            )
        ]
        return chunks

    chunks = asyncio.run(_run())
    final = chunks[-1]
    assert final.is_final, "最后一帧必须是 final"
    # message_delta 的 input_tokens(3500) + cache_read(42000) 合并进 input（与线上口径一致）
    assert _usage_get(final.usage, "input_tokens") == 45500, _usage_get(final.usage, "input_tokens")
    assert _usage_get(final.usage, "output_tokens") == 80
    assert _usage_get(final.usage, "cached_tokens") == 42000

    try:
        from core.provider.token_usage import TokenUsage

        assert isinstance(final.usage, TokenUsage), type(final.usage)
        merged = TokenUsage().merge(final.usage)
        assert merged.input_tokens == 45500 and merged.cached_tokens == 42000
        # 反向护栏：框架的 LLMResponse 也必须能直接吃下这个用量
        resp = LLMResponse("x")
        resp.usage = final.usage
        assert resp.input_tokens == 45500 and resp.cached_tokens == 42000
    except ImportError:
        assert isinstance(final.usage, dict), type(final.usage)

def test_real_plugin_manager_metadata_load():
    from core.plugin.manager import PLUGIN_CONFIG_DIR, PluginManager

    cfg_path = PLUGIN_CONFIG_DIR / "kira_magpie_acp_cache.json"
    existed_before = cfg_path.exists()
    try:
        pm = PluginManager()
        pid = pm._load_plugin_meta(PLUGIN_DIR, PLUGIN_DIR.name)
        assert pid == "kira_magpie_acp_cache"
        info = pm.get_plugin_info(pid)
        assert info is not None
        assert info.author == "znq19"
        assert info.error is None
        assert len(pm.get_plugin_schema(pid)) >= 5
    finally:
        if not existed_before and cfg_path.exists():
            cfg_path.unlink(missing_ok=True)


if __name__ == "__main__":
    passed = 0
    failed = 0
    for name in sorted(globals()):
        if name.startswith("test_") and callable(globals()[name]):
            try:
                globals()[name]()
                print(f"PASS  {name}")
                passed += 1
            except Exception:
                print(f"FAIL  {name}")
                traceback.print_exc()
                failed += 1
    print(f"\nSummary: {passed} passed, {failed} failed")
    sys.exit(1 if failed else 0)
