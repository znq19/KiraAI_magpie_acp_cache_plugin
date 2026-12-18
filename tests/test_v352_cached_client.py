# -*- coding: utf-8 -*-
"""v1.3.0 / KiraAI v3.5.2 适配回归：插件启用前已缓存的客户端也能命中 ACP 缓存。

覆盖 issue #9 验收：
  · 客户端先创建（guard 已捕获原始类方法），插件后启用 → 同一引用调用仍走 ACP；
  · 外层包装保留原 guard（生命周期 / 媒体边界仍然执行）；
  · 卸载后安全透传；热重载后旧包装分派到新实例且不重复处理；
  · 与 accelerator 式 __slots__ 代理组合；
  · 不再读取/清空 accelerator 私有代理缓存，也不再依赖媒体存储实现。
"""
from __future__ import annotations

import asyncio
import copy
import importlib.machinery
import importlib.util
import os
import sys
import types
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
os.makedirs("/tmp/magpie_v352/data", exist_ok=True)
os.chdir("/tmp/magpie_v352")

FW = os.environ.get("KIRAAI_ROOT") or os.environ.get("KIRA_FW")
if FW and os.path.isdir(os.path.join(FW, "core")):
    sys.path.insert(0, FW)
    (Path(FW) / "data").mkdir(exist_ok=True)

if "plugins" not in sys.modules:
    pkg = types.ModuleType("plugins")
    pkg.__path__ = [str(ROOT.parent)]
    sys.modules["plugins"] = pkg
ALIAS = "plugins._magpie_under_test"
if ALIAS not in sys.modules:
    spec = importlib.machinery.ModuleSpec(ALIAS, None, is_package=True)
    mod = importlib.util.module_from_spec(spec)
    mod.__path__ = [str(ROOT)]
    sys.modules[ALIAS] = mod

from plugins._magpie_under_test import main as plugin_main  # noqa: E402

try:
    from core.provider.src.anthropic.model_clients import AnthropicCompatibleLLMClient
    from core.provider.openai_compatible import OpenAICompatibleLLMClient
    from core.provider.llm_model import LLMRequest
    from core.agent.message import OpenAIMessage
    from core.provider import BaseModelClient
except Exception as exc:  # pragma: no cover
    print("SKIP: framework unavailable:", exc)
    sys.exit(0)

if not hasattr(BaseModelClient, "initialize"):
    print("SKIP: v3.5.2 lifecycle framework required for this regression")
    sys.exit(0)

results = []


def check(label, cond, detail=""):
    results.append(bool(cond))
    print(("  PASS  " if cond else "  FAIL  ") + label + ((" — " + str(detail)) if detail else ""))


class _Delta:
    def __init__(self, content=None):
        self.content = content
        self.reasoning_content = None
        self.tool_calls = None
        self.model_extra = {}


class _Choice:
    def __init__(self, delta, finish_reason=None):
        self.delta = delta
        self.finish_reason = finish_reason


class _Event:
    def __init__(self, choices, usage=None):
        self.choices = choices
        self.usage = usage


class _Stream:
    def __init__(self, events):
        self._events = events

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


class _FakeAnthropic:
    def __init__(self, captured, reply, cached):
        self._captured = captured
        self._reply = reply
        self._cached = cached
        self.messages = self

    async def create(self, **kwargs):
        self._captured.append(copy.deepcopy(kwargs))
        events = [
            {"type": "message_start", "message": {"usage": {"input_tokens": 0, "output_tokens": 0}}},
            {"type": "content_block_delta", "index": 0,
             "delta": {"type": "text_delta", "text": self._reply}},
            {"type": "message_delta", "delta": {"stop_reason": "end_turn"},
             "usage": {"input_tokens": 1000, "cache_read_input_tokens": self._cached,
                       "output_tokens": 20}},
            {"type": "message_stop"},
        ]
        return _Stream([types.SimpleNamespace(to_dict=lambda e=e: e) for e in events])


class _SlottedProxy:
    """Mimics kira_accelerator.LLMClientProxy shape."""

    __slots__ = ("_wrapped",)

    def __init__(self, wrapped):
        object.__setattr__(self, "_wrapped", wrapped)

    def __getattr__(self, name):
        return getattr(object.__getattribute__(self, "_wrapped"), name)

    @property
    def __class__(self):
        return object.__getattribute__(self, "_wrapped").__class__

    async def chat(self, request, **kw):
        return await object.__getattribute__(self, "_wrapped").chat(request, **kw)

    async def chat_stream(self, request, **kw):
        async for chunk in object.__getattribute__(self, "_wrapped").chat_stream(request, **kw):
            yield chunk


def make_model():
    return types.SimpleNamespace(
        model_name="agy-cli/gemini-4-hydrogen",
        provider_name="magpie（Anthropic）",
        provider_id="p_magpie",
        provider_config={"base_url": "http://127.0.0.1:3425", "api_key": "magpie"},
        model_config={"max_tokens": 4096, "timeout": 120, "section_advanced": {}},
    )


def make_request(user_text, with_assistant=False):
    msgs = [
        OpenAIMessage(role="system", content="System Persona"),
        OpenAIMessage(role="user", content=user_text),
    ]
    if with_assistant:
        msgs += [
            OpenAIMessage(role="assistant", content="<msg><text>hi 1</text></msg>"),
            OpenAIMessage(role="user", content="hello 2"),
        ]
    return LLMRequest(messages=msgs)


def simulate_framework_guard(client, guard_calls):
    """Simulate ProviderManager._guard_model_call capturing bound class methods."""
    captured_stream = client.chat_stream
    captured_chat = client.chat

    async def guarded_stream(request, **kwargs):
        guard_calls.append("stream")
        async for chunk in captured_stream(request, **kwargs):
            yield chunk

    async def guarded_chat(request, **kwargs):
        guard_calls.append("chat")
        return await captured_chat(request, **kwargs)

    client.chat_stream = guarded_stream
    client.chat = guarded_chat


async def test_cached_client_before_plugin():
    print("\n## 1) 客户端先创建、插件后启用")
    plugin_main._RELOAD_HANDOFF = None
    captured = []
    guard_calls = []
    client = AnthropicCompatibleLLMClient(make_model())
    client._build_client = lambda: _FakeAnthropic(
        captured, "<msg><text>hi 1</text></msg>", 0
    )
    await client.initialize()
    simulate_framework_guard(client, guard_calls)

    plugin = plugin_main.MagpieACPCachePlugin(
        types.SimpleNamespace(event_bus=None),
        {"section_thinking": {"thinking_effort": "low"}},
    )
    await plugin.initialize()
    try:
        plugin._ensure_client_wrapped(client)
        check("预存客户端被装上外层包装",
              getattr(client.chat_stream, "__name__", "") == "inst_stream")

        ev = types.SimpleNamespace(sid="qq:dm:cached_1")
        req1 = make_request("hello 1")
        await plugin.tag_im_request(ev, req1)
        chunks = [c async for c in client.chat_stream(req1)]
        check("经预存客户端调用成功", bool(chunks) and chunks[-1].is_final)
        check("ACP 账本已记录会话", plugin.ledger.summary()["active_sessions"] == 1)
        check("guard 被调用（生命周期/媒体边界未被绕过）", guard_calls.count("stream") == 1,
              guard_calls)
        check("effort 已注入", captured[0]["extra_headers"]["X-Magpie-Effort"] == "low")

        # Turn 2: warm hit + same prefix
        client._build_client = lambda: _FakeAnthropic(
            captured, "<msg><text>hi 2</text></msg>", 42000
        )
        await client.initialize()
        req2 = make_request("hello 1", with_assistant=True)
        await plugin.tag_im_request(ev, req2)
        _ = [c async for c in client.chat_stream(req2)]
        check("第二轮回 warm hit", plugin.ledger.summary()["warm_hits"] == 1,
              plugin.ledger.summary())
        check("缓存前缀逐字节一致", captured[1]["messages"][0] == captured[0]["messages"][0])

        # Uninstall: pass-through, guard still runs, no new ledger events
        before_events = len(plugin.ledger.recent_events())
        await plugin.terminate()
        check("卸载后实例包装已还原为原 guard",
              getattr(client.chat_stream, "__name__", "") == "guarded_stream",
              getattr(client.chat_stream, "__name__", ""))
        client._build_client = lambda: _FakeAnthropic(
            captured, "<msg><text>hi 3</text></msg>", 42000
        )
        await client.initialize()
        req3 = make_request("hello 1", with_assistant=True)
        chunks3 = [c async for c in client.chat_stream(req3)]
        check("卸载后调用仍成功（安全透传）", bool(chunks3) and chunks3[-1].is_final)
        check("卸载后不再记录新请求", len(plugin.ledger.recent_events()) == before_events)
    finally:
        if not plugin._terminated:
            await plugin.terminate()
        plugin_main._RELOAD_HANDOFF = None


async def test_reload_and_stacked_wrapper():
    print("\n## 2) 热重载与叠加包装（旧包装分派新实例）")
    plugin_main._RELOAD_HANDOFF = None
    captured = []
    guard_calls = []
    client = AnthropicCompatibleLLMClient(make_model())
    client._build_client = lambda: _FakeAnthropic(captured, "<msg><text>r1</text></msg>", 0)
    await client.initialize()
    simulate_framework_guard(client, guard_calls)

    p1 = plugin_main.MagpieACPCachePlugin(
        types.SimpleNamespace(event_bus=None),
        {"section_thinking": {"thinking_effort": "default"}},
    )
    await p1.initialize()
    p1._ensure_client_wrapped(client)
    old_wrapper = client.chat_stream

    # Simulate a third-party wrapper installed on top of ours.
    top_calls = []

    async def top_wrapper(request, **kwargs):
        top_calls.append(1)
        async for ch in old_wrapper(request, **kwargs):
            yield ch

    client.chat_stream = top_wrapper

    # Hot reload: p1 terminates (cannot restore because top wrapper is on top)
    await p1.terminate()
    p2 = plugin_main.MagpieACPCachePlugin(
        types.SimpleNamespace(event_bus=None),
        {"section_thinking": {"thinking_effort": "low"}},
    )
    await p2.initialize()
    try:
        # New instance sees our wrapper already in the chain and does not stack.
        p2._ensure_client_wrapped(client)
        check("不重复叠加包装（顶层仍是第三方包装）", client.chat_stream is top_wrapper)

        ev = types.SimpleNamespace(sid="qq:dm:stacked")
        req = make_request("hello")
        await p2.tag_im_request(ev, req)
        client._build_client = lambda: _FakeAnthropic(captured, "<msg><text>r2</text></msg>", 0)
        await client.initialize()
        chunks = [c async for c in client.chat_stream(req)]
        check("旧包装经 active owner 分派到新实例", bool(chunks))
        check("新实例账本记录到请求", p2.ledger.summary()["active_sessions"] == 1,
              p2.ledger.summary())
        check("新实例 effort 生效", captured[-1]["extra_headers"]["X-Magpie-Effort"] == "low")
        check("顶层包装仍被调用", len(top_calls) == 1)
        check("guard 仍被调用", guard_calls.count("stream") == 1, guard_calls)
    finally:
        await p2.terminate()
        plugin_main._RELOAD_HANDOFF = None


async def test_accelerator_proxy_composition():
    print("\n## 3) 与 accelerator __slots__ 代理组合")
    plugin_main._RELOAD_HANDOFF = None
    captured = []
    guard_calls = []
    client = AnthropicCompatibleLLMClient(make_model())
    client._build_client = lambda: _FakeAnthropic(captured, "<msg><text>p1</text></msg>", 0)
    await client.initialize()
    simulate_framework_guard(client, guard_calls)
    proxy = _SlottedProxy(client)

    plugin = plugin_main.MagpieACPCachePlugin(
        types.SimpleNamespace(event_bus=None), {"section_thinking": {"thinking_effort": "low"}}
    )
    await plugin.initialize()
    try:
        plugin._ensure_client_wrapped(proxy)
        check("穿透代理包装到内层真客户端",
              getattr(client.chat_stream, "__name__", "") == "inst_stream")
        ev = types.SimpleNamespace(sid="qq:dm:proxy")
        req = make_request("hello")
        await plugin.tag_im_request(ev, req)
        chunks = [c async for c in proxy.chat_stream(req)]
        check("经代理调用命中 ACP",
              bool(chunks) and plugin.ledger.summary()["active_sessions"] == 1)
        check("guard 仍被调用", guard_calls.count("stream") == 1, guard_calls)
    finally:
        await plugin.terminate()
        plugin_main._RELOAD_HANDOFF = None



class _FakeOpenAI:
    """Minimal AsyncOpenAI stand-in for chat_stream()."""

    def __init__(self, captured, reply, cached):
        self._captured = captured
        self._reply = reply
        self._cached = cached
        self.chat = types.SimpleNamespace(
            completions=types.SimpleNamespace(create=self._create)
        )

    async def _create(self, **kwargs):
        self._captured.append(copy.deepcopy(kwargs))
        events = [
            _Event([_Choice(_Delta(content=self._reply))]),
            _Event([], usage=types.SimpleNamespace(
                prompt_tokens=1000,
                completion_tokens=20,
                prompt_tokens_details=types.SimpleNamespace(cached_tokens=self._cached),
            )),
        ]
        return _Stream(events)


async def test_openai_cached_client():
    print("\n## 4) OpenAI 兼容客户端（预存缓存）")
    plugin_main._RELOAD_HANDOFF = None
    captured = []
    guard_calls = []
    model = make_model()
    model.model_name = "agy-cli/gpt-test"
    client = OpenAICompatibleLLMClient(model)
    client._build_client = lambda: _FakeOpenAI(
        captured, "<msg><text>o1</text></msg>", 0
    )
    await client.initialize()
    simulate_framework_guard(client, guard_calls)

    plugin = plugin_main.MagpieACPCachePlugin(
        types.SimpleNamespace(event_bus=None),
        {"section_thinking": {"thinking_effort": "high"}},
    )
    await plugin.initialize()
    try:
        plugin._ensure_client_wrapped(client)
        ev = types.SimpleNamespace(sid="qq:dm:openai_cached")
        req1 = make_request("hello oai")
        await plugin.tag_im_request(ev, req1)
        chunks = [c async for c in client.chat_stream(req1)]
        check("OpenAI 经预存客户端调用成功", bool(chunks))
        check("OpenAI guard 被调用", guard_calls.count("stream") == 1, guard_calls)
        check("OpenAI effort 已注入",
              captured[0].get("extra_headers", {}).get("X-Magpie-Effort") == "high",
              captured[0].get("extra_headers"))
        check("OpenAI ACP 账本记录会话",
              plugin.ledger.summary()["active_sessions"] == 1)

        client._build_client = lambda: _FakeOpenAI(
            captured, "<msg><text>o2</text></msg>", 42000
        )
        await client.initialize()
        req2 = make_request("hello oai", with_assistant=True)
        await plugin.tag_im_request(ev, req2)
        _ = [c async for c in client.chat_stream(req2)]
        check("OpenAI 第二轮回 warm hit",
              plugin.ledger.summary()["warm_hits"] == 1,
              plugin.ledger.summary())
    finally:
        await plugin.terminate()
        plugin_main._RELOAD_HANDOFF = None


def test_no_private_cache_or_media_dependency():
    print("\n## 4) 源码层面：不碰私有缓存 / 不再依赖媒体存储")
    src = (ROOT / "main.py").read_text(encoding="utf-8")
    check("不再调用 _evict_stale_proxy_caches", "_evict_stale_proxy_caches" not in src)
    check("不再读写 accelerator._proxy_cache", "_proxy_cache" not in src)
    check("v3.5.2 热路径不调用 resolve_media_references",
          "_FRAMEWORK_RESOLVES_MEDIA" in src)


async def main():
    await test_cached_client_before_plugin()
    await test_reload_and_stacked_wrapper()
    await test_accelerator_proxy_composition()
    await test_openai_cached_client()
    test_no_private_cache_or_media_dependency()
    passed = sum(results)
    print(f"\nTOTAL {passed}/{len(results)} passed")
    sys.exit(0 if passed == len(results) else 1)


if __name__ == "__main__":
    asyncio.run(main())
