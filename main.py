"""Magpie Antigravity ACP Cache — standalone KiraAI plugin.

Eliminates 0% prompt cache and 30s+ cold-start latency when KiraAI calls
Antigravity models through Magpie's `opencode-agy-cli-auth` (agy-cli) ACP
plugin. Compatible with kira_session_merger (KSM), kira_accelerator,
kira_plugin_kiraos, midflight_message_plugin, model fallback/router plugins,
and KiraAI_token_stats_plugin.
"""

from __future__ import annotations

import copy
import time
import uuid
from typing import Any

from core.agent.message import provider_message_dict
from core.chat.message_utils import KiraMessageBatchEvent
from core.plugin import BasePlugin, PageMenu, PluginPage, Priority, logger, on, register
from core.provider.llm_model import LLMRequest, LLMResponse
from core.utils.media_refs import resolve_media_references

from .ledger import ACPSessionLedger, TurnPlan, message_fingerprint
from .matcher import (
    VALID_EFFORTS,
    PluginSettings,
    apply_anthropic_effort,
    apply_openai_effort,
    is_target_client,
    normalize_base_url,
    resolve_target_effort,
    unwrap_client_model,
)
from .patches import CircuitBreaker, PatchRegistry, install_patch
from .stream_usage import stream_anthropic_with_merged_usage

PLUGIN_ID = "kira_magpie_acp_cache"
PLUGIN_VERSION = "1.1.0"
_CTX_ATTR = "_kira_magpie_acp_ctx"
_RELOAD_HANDOFF_TTL = 15.0
_RELOAD_HANDOFF: tuple[float, ACPSessionLedger] | None = None


class MagpieACPCachePlugin(BasePlugin):
    """Append-only ACP session ledger + effort control + Anthropic usage fix."""

    def __init__(self, ctx, cfg: dict) -> None:
        super().__init__(ctx, cfg)
        self.settings = PluginSettings.from_raw(cfg)
        self.ledger = ACPSessionLedger()
        self.patches = PatchRegistry()
        self._terminated = False
        self._session_deleted_handler = None

    async def initialize(self) -> None:
        global _RELOAD_HANDOFF
        self._terminated = False
        self.settings = PluginSettings.from_raw(self.plugin_cfg)

        # Preserve warm ACP session ledgers across WebUI hot-reloads (update_plugin_config
        # calls terminate() -> init_plugin() within milliseconds), so switching thinking_effort
        # or tuning thresholds takes effect immediately with zero cache loss.
        handoff = _RELOAD_HANDOFF
        _RELOAD_HANDOFF = None
        restored = 0
        if (
            handoff is not None
            and (time.monotonic() - handoff[0]) <= _RELOAD_HANDOFF_TTL
            and self.settings.enabled
            and self.settings.enable_ledger
        ):
            self.ledger = handoff[1]
            restored = self.ledger.summary()["active_sessions"]

        self._install_patches()
        self._subscribe_session_events()
        logger.info(
            "[magpie-acp-cache] initialized (enabled=%s, auto_detect=%s, effort=%s, "
            "ledger=%s, restored=%d, max_turns=%d, idle_reset=%ds, ksm_delta=%s)",
            self.settings.enabled,
            self.settings.auto_detect,
            self.settings.thinking_effort,
            self.settings.enable_ledger,
            restored,
            self.settings.max_cached_turns,
            self.settings.idle_reset_seconds,
            self.settings.ksm_delta_sync,
        )

    async def terminate(self) -> None:
        global _RELOAD_HANDOFF
        self._terminated = True
        self._unsubscribe_session_events()
        self.patches.uninstall_all()
        active = self.ledger.summary()["active_sessions"]
        has_state = (
            active > 0
            or self.ledger.stats["total_requests"] > 0
            or bool(self.ledger.recent_events())
        )
        if self.settings.enabled and self.settings.enable_ledger and has_state:
            _RELOAD_HANDOFF = (time.monotonic(), self.ledger)
        else:
            _RELOAD_HANDOFF = None
            self.ledger.clear_all()
        logger.info(
            "[magpie-acp-cache] terminated (staged %d session ledgers for hot-reload)",
            active,
        )

    # ── EventBus session cleanup ─────────────────────────────────────

    def _subscribe_session_events(self) -> None:
        self._unsubscribe_session_events()
        bus = getattr(self.ctx, "event_bus", None)
        if bus is None or not callable(getattr(bus, "subscribe", None)):
            return

        async def _on_session_deleted(event: Any) -> None:
            payload = getattr(event, "payload", None)
            sid = payload.get("session") if isinstance(payload, dict) else None
            if sid:
                removed = self.ledger.invalidate_session(str(sid))
                if removed and self.settings.debug_log:
                    logger.info(
                        "[magpie-acp-cache] invalidated %d ledger(s) on session_deleted (%s)",
                        removed,
                        sid,
                    )

        self._session_deleted_handler = _on_session_deleted
        try:
            bus.subscribe("session_deleted", _on_session_deleted)
        except Exception as exc:
            logger.debug("[magpie-acp-cache] failed to subscribe session_deleted: %s", exc)
            self._session_deleted_handler = None

    def _unsubscribe_session_events(self) -> None:
        bus = getattr(self.ctx, "event_bus", None)
        handler = self._session_deleted_handler
        self._session_deleted_handler = None
        if bus is None or handler is None:
            return
        try:
            bus.unsubscribe("session_deleted", handler)
        except Exception:
            pass

    # ── Read-only IM request tagger ──────────────────────────────────

    @on.llm_request(priority=Priority.LOW - 10)
    async def tag_im_request(
        self, event: KiraMessageBatchEvent, request: LLMRequest, *_args: Any
    ) -> None:
        """Tag main IM turns so the transport layer can isolate per-session ledgers.

        Strictly read-only on request.messages and request.system_prompt: never
        interferes with kira_session_merger (KSM), kira_plugin_kiraos, payload
        defense, or kira_accelerator.
        """
        if self._terminated or not self.settings.enabled:
            return
        sid = str(getattr(event, "sid", "") or "")
        if not sid:
            return
        try:
            setattr(
                request,
                _CTX_ATTR,
                {
                    "sid": sid,
                    "turn_id": uuid.uuid4().hex,
                    "is_im": True,
                },
            )
        except Exception:
            pass

    # ── Patch installation ───────────────────────────────────────────

    def _install_patches(self) -> None:
        installed: list[str] = []
        try:
            from core.provider.src.anthropic.model_clients import (
                AnthropicCompatibleLLMClient,
            )

            self.patches.add(
                install_patch(
                    "anthropic.chat_stream",
                    AnthropicCompatibleLLMClient,
                    "chat_stream",
                    self._make_anthropic_stream_factory,
                    owner_token=self,
                )
            )
            self.patches.add(
                install_patch(
                    "anthropic.chat",
                    AnthropicCompatibleLLMClient,
                    "chat",
                    self._make_anthropic_chat_factory,
                    owner_token=self,
                )
            )
            installed.append("anthropic")
        except Exception as exc:
            logger.warning("[magpie-acp-cache] Anthropic client unavailable: %s", exc)

        try:
            from core.provider.openai_compatible import OpenAICompatibleLLMClient

            self.patches.add(
                install_patch(
                    "openai.chat_stream",
                    OpenAICompatibleLLMClient,
                    "chat_stream",
                    self._make_openai_stream_factory,
                    owner_token=self,
                )
            )
            self.patches.add(
                install_patch(
                    "openai.chat",
                    OpenAICompatibleLLMClient,
                    "chat",
                    self._make_openai_chat_factory,
                    owner_token=self,
                )
            )
            installed.append("openai")
        except Exception as exc:
            logger.warning("[magpie-acp-cache] OpenAI client unavailable: %s", exc)

        logger.debug("[magpie-acp-cache] transport hooks installed: %s", installed)

    # ── Ledger helpers ───────────────────────────────────────────────

    def _get_im_ctx(self, request: LLMRequest) -> dict[str, Any] | None:
        raw = getattr(request, _CTX_ATTR, None)
        return raw if isinstance(raw, dict) and raw.get("sid") else None

    def _ledger_key(self, client: Any, sid: str) -> tuple[str, str, str]:
        model = unwrap_client_model(client)
        provider_id = str(getattr(model, "provider_id", "") or getattr(model, "provider_name", "") or "")
        provider_cfg = getattr(model, "provider_config", None) or {}
        base_url = normalize_base_url(
            provider_cfg.get("base_url", "") if isinstance(provider_cfg, dict) else ""
        )
        return (sid, provider_id, base_url)

    async def _prepare_wire_messages(
        self,
        client: Any,
        request: LLMRequest,
    ) -> tuple[TurnPlan | None, list[dict[str, Any]]]:
        """Prepare append-only wire_messages while avoiding redundant disk I/O on warm hits.

        On warm hits and continuations, older historical messages are already resolved
        inside the ledger; only newly appended messages are passed through
        resolve_media_references(), eliminating repeated disk reads and base64 encoding.
        """
        if not self.settings.enable_ledger or self._get_im_ctx(request) is None:
            resolved = await resolve_media_references(request.messages)
            return None, resolved

        raw_dicts = [provider_message_dict(m) for m in request.messages]
        im_ctx = self._get_im_ctx(request)
        assert im_ctx is not None
        sid = str(im_ctx["sid"])
        turn_id = str(im_ctx["turn_id"])
        key = self._ledger_key(client, sid)

        plan = self.ledger.prepare(
            key=key,
            sid=sid,
            turn_id=turn_id,
            resolved_messages=raw_dicts,
            settings=self.settings,
        )

        if plan.warn_dynamic_system:
            logger.warning(
                "[magpie-acp-cache] [%s] system prompt changed across consecutive turns; "
                "check dynamic_prompt_position/memory_prompt_position (should be 'latest_user') "
                "or plugins injecting per-turn text into system_prompt",
                sid,
            )

        if plan.mode == "cold_start":
            resolved_wire = await resolve_media_references(plan.wire_messages)
            plan.wire_messages = resolved_wire
            if plan.seed_conv is not None:
                conv_offset = len(resolved_wire) - len(plan.seed_conv)
                plan.seed_conv = resolved_wire[conv_offset:]
        elif plan.appended_conv:
            # Resolve media ONLY for newly added turn/continuation messages (zero disk I/O for cached prefix!).
            resolved_new = await resolve_media_references(plan.appended_conv)
            for msg in resolved_new:
                plan.extra_seen_fps.append(message_fingerprint(msg))
            prefix_len = len(plan.wire_messages) - len(plan.appended_conv)
            plan.wire_messages = plan.wire_messages[:prefix_len] + resolved_new
            plan.appended_conv = resolved_new

        if self.settings.debug_log:
            logger.info(
                "[magpie-acp-cache] [%s] ledger mode=%s reason=%s wire_msgs=%d ksm_deltas=%d msg_ids=%d",
                sid,
                plan.mode,
                plan.reset_reason or "-",
                len(plan.wire_messages),
                plan.delta_count,
                len(plan.synced_msg_ids),
            )
        return plan, plan.wire_messages

    @staticmethod
    def _client_model_name(client: Any) -> str:
        model = unwrap_client_model(client)
        return str(getattr(model, "model_name", "") or "")

    def _record_request_event(
        self,
        *,
        client: Any,
        plan: TurnPlan | None,
        effort: str,
        wire_msgs: int,
        input_tokens: int | None = None,
        cached_tokens: int | None = None,
        output_tokens: int | None = None,
        status: str = "ok",
    ) -> None:
        self.ledger.record_event(
            sid=plan.sid if plan is not None else "non-im",
            mode=plan.mode if plan is not None else "passthrough",
            reason=plan.reset_reason if plan is not None else "",
            effort=effort or "default",
            model=self._client_model_name(client),
            wire_msgs=wire_msgs,
            ksm_deltas=plan.delta_count if plan is not None else 0,
            msg_ids=len(plan.synced_msg_ids) if plan is not None else 0,
            input_tokens=input_tokens,
            cached_tokens=cached_tokens,
            output_tokens=output_tokens,
            status=status,
        )

    @staticmethod
    def _assemble_tool_calls(tool_acc: dict[int, dict[str, Any]]) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for idx in sorted(tool_acc):
            item = tool_acc[idx]
            out.append(
                {
                    "id": item.get("id") or "",
                    "type": "function",
                    "function": {
                        "name": item.get("name") or "",
                        "arguments": item.get("arguments") or "",
                    },
                }
            )
        return out

    # ── Anthropic wrappers ───────────────────────────────────────────

    def _make_anthropic_stream_factory(self, original, breaker: CircuitBreaker):
        plugin = self

        async def wrapped_chat_stream(client_self, request: LLMRequest, **kwargs: Any):
            if (
                plugin._terminated
                or breaker.should_bypass()
                or not is_target_client(client_self, plugin.settings)
            ):
                async for chunk in original(client_self, request, **kwargs):
                    yield chunk
                return

            plan: TurnPlan | None = None
            try:
                plan, wire_messages = await plugin._prepare_wire_messages(
                    client_self, request
                )
                body = client_self._build_request_body(
                    request, resolved_messages=wire_messages, stream=True, **kwargs
                )
                effort = resolve_target_effort(
                    plugin.settings, is_im=plugin._get_im_ctx(request) is not None
                )
                body = apply_anthropic_effort(body, effort)
            except Exception as exc:
                breaker.record_failure(exc)
                logger.warning(
                    "[magpie-acp-cache] anthropic.chat_stream prep failed; falling back: %s",
                    exc,
                )
                async for chunk in original(client_self, request, **kwargs):
                    yield chunk
                return

            text_parts: list[str] = []
            tool_acc: dict[int, dict[str, Any]] = {}
            final_usage: dict[str, Any] | None = None
            completed = False

            try:
                if plugin.settings.fix_anthropic_stream_usage:
                    stream_iter = stream_anthropic_with_merged_usage(client_self, body)
                else:
                    wire_req = copy.copy(request)
                    wire_req.messages = wire_messages
                    extra_kw = dict(kwargs)
                    if "extra_headers" in body:
                        extra_kw["extra_headers"] = body["extra_headers"]
                    if "extra_body" in body:
                        extra_kw["extra_body"] = body["extra_body"]
                        if effort and isinstance(body["extra_body"].get("thinking"), dict):
                            extra_kw["thinking"] = body["extra_body"]["thinking"]
                    stream_iter = original(client_self, wire_req, **extra_kw)

                async for chunk in stream_iter:
                    if chunk.delta_text:
                        text_parts.append(chunk.delta_text)
                    for frag in chunk.tool_calls_delta or []:
                        idx = frag.get("index", 0)
                        acc = tool_acc.setdefault(
                            idx, {"id": "", "name": "", "arguments": ""}
                        )
                        if frag.get("id"):
                            acc["id"] = frag["id"]
                        fn = frag.get("function") or {}
                        if fn.get("name"):
                            acc["name"] = fn["name"]
                        if fn.get("arguments"):
                            acc["arguments"] += fn["arguments"]
                    if chunk.usage:
                        final_usage = chunk.usage
                    if chunk.is_final:
                        completed = True
                    yield chunk

                breaker.record_ok()
                if final_usage:
                    plugin.ledger.record_usage(
                        final_usage.get("input_tokens"),
                        final_usage.get("cached_tokens"),
                    )
                if plan is not None and (completed or text_parts or tool_acc):
                    plugin.ledger.commit(
                        plan,
                        assistant_text="".join(text_parts),
                        tool_calls=plugin._assemble_tool_calls(tool_acc) or None,
                    )
                plugin._record_request_event(
                    client=client_self,
                    plan=plan,
                    effort=effort,
                    wire_msgs=len(wire_messages),
                    input_tokens=final_usage.get("input_tokens") if final_usage else None,
                    cached_tokens=final_usage.get("cached_tokens") if final_usage else None,
                    output_tokens=final_usage.get("output_tokens") if final_usage else None,
                    status="ok",
                )
            except BaseException:
                if plan is not None:
                    plugin.ledger.abort(plan)
                plugin._record_request_event(
                    client=client_self,
                    plan=plan,
                    effort=effort,
                    wire_msgs=len(wire_messages),
                    status="error",
                )
                raise

        return wrapped_chat_stream

    def _make_anthropic_chat_factory(self, original, breaker: CircuitBreaker):
        plugin = self

        async def wrapped_chat(client_self, request: LLMRequest, **kwargs: Any) -> LLMResponse:
            if (
                plugin._terminated
                or breaker.should_bypass()
                or not is_target_client(client_self, plugin.settings)
            ):
                return await original(client_self, request, **kwargs)

            plan: TurnPlan | None = None
            try:
                plan, wire_messages = await plugin._prepare_wire_messages(
                    client_self, request
                )
                body = client_self._build_request_body(
                    request, resolved_messages=wire_messages, **kwargs
                )
                effort = resolve_target_effort(
                    plugin.settings, is_im=plugin._get_im_ctx(request) is not None
                )
                body = apply_anthropic_effort(body, effort)
            except Exception as exc:
                breaker.record_failure(exc)
                logger.warning(
                    "[magpie-acp-cache] anthropic.chat prep failed; falling back: %s",
                    exc,
                )
                return await original(client_self, request, **kwargs)

            from anthropic import AnthropicError
            from core.provider import ProviderAPIError

            start_time = time.perf_counter()
            try:
                async with client_self._build_client() as sdk_client:
                    response = await sdk_client.messages.create(**body)
            except AnthropicError as exc:
                if plan is not None:
                    plugin.ledger.abort(plan)
                plugin._record_request_event(
                    client=client_self,
                    plan=plan,
                    effort=effort,
                    wire_msgs=len(wire_messages),
                    status="error",
                )
                raise ProviderAPIError(str(exc)) from exc
            except BaseException:
                if plan is not None:
                    plugin.ledger.abort(plan)
                plugin._record_request_event(
                    client=client_self,
                    plan=plan,
                    effort=effort,
                    wire_msgs=len(wire_messages),
                    status="error",
                )
                raise

            elapsed = round(time.perf_counter() - start_time, 2)
            resp = client_self._parse_response(response.to_dict(), elapsed)
            breaker.record_ok()
            plugin.ledger.record_usage(resp.input_tokens, resp.cached_tokens)
            if plan is not None and resp.status != "error":
                plugin.ledger.commit(
                    plan,
                    assistant_text=resp.text_response or "",
                    tool_calls=resp.tool_calls or None,
                )
            plugin._record_request_event(
                client=client_self,
                plan=plan,
                effort=effort,
                wire_msgs=len(wire_messages),
                input_tokens=resp.input_tokens,
                cached_tokens=resp.cached_tokens,
                output_tokens=resp.output_tokens,
                status="error" if resp.status == "error" else "ok",
            )
            return resp

        return wrapped_chat

    @staticmethod
    def _model_base_extra_body(client: Any) -> dict[str, Any] | None:
        model = unwrap_client_model(client)
        model_cfg = getattr(model, "model_config", None) if model is not None else None
        if not isinstance(model_cfg, dict):
            return None
        adv = model_cfg.get("section_advanced")
        if not isinstance(adv, dict):
            return None
        eb = adv.get("extra_body")
        return eb if isinstance(eb, dict) else None

    # ── OpenAI-compatible wrappers (for Magpie /v1/chat/completions) ─

    def _make_openai_stream_factory(self, original, breaker: CircuitBreaker):
        plugin = self

        async def wrapped_chat_stream(client_self, request: LLMRequest, **kwargs: Any):
            if (
                plugin._terminated
                or breaker.should_bypass()
                or not is_target_client(client_self, plugin.settings)
            ):
                async for chunk in original(client_self, request, **kwargs):
                    yield chunk
                return

            plan: TurnPlan | None = None
            try:
                plan, wire_messages = await plugin._prepare_wire_messages(
                    client_self, request
                )
                effort = resolve_target_effort(
                    plugin.settings, is_im=plugin._get_im_ctx(request) is not None
                )
                call_kwargs = apply_openai_effort(
                    dict(kwargs), effort, plugin._model_base_extra_body(client_self)
                )
                wire_req = copy.copy(request)
                wire_req.messages = wire_messages
            except Exception as exc:
                breaker.record_failure(exc)
                logger.warning(
                    "[magpie-acp-cache] openai.chat_stream prep failed; falling back: %s",
                    exc,
                )
                async for chunk in original(client_self, request, **kwargs):
                    yield chunk
                return

            text_parts: list[str] = []
            tool_acc: dict[int, dict[str, Any]] = {}
            final_usage: dict[str, Any] | None = None
            completed = False

            try:
                async for chunk in original(client_self, wire_req, **call_kwargs):
                    if chunk.delta_text:
                        text_parts.append(chunk.delta_text)
                    for frag in chunk.tool_calls_delta or []:
                        idx = frag.get("index", 0)
                        acc = tool_acc.setdefault(
                            idx, {"id": "", "name": "", "arguments": ""}
                        )
                        if frag.get("id"):
                            acc["id"] = frag["id"]
                        fn = frag.get("function") or {}
                        if fn.get("name"):
                            acc["name"] = fn["name"]
                        if fn.get("arguments"):
                            acc["arguments"] += fn["arguments"]
                    if chunk.usage:
                        final_usage = chunk.usage
                    if chunk.is_final:
                        completed = True
                    yield chunk

                breaker.record_ok()
                if final_usage:
                    plugin.ledger.record_usage(
                        final_usage.get("input_tokens"),
                        final_usage.get("cached_tokens"),
                    )
                if plan is not None and (completed or text_parts or tool_acc):
                    plugin.ledger.commit(
                        plan,
                        assistant_text="".join(text_parts),
                        tool_calls=plugin._assemble_tool_calls(tool_acc) or None,
                    )
                plugin._record_request_event(
                    client=client_self,
                    plan=plan,
                    effort=effort,
                    wire_msgs=len(wire_messages),
                    input_tokens=final_usage.get("input_tokens") if final_usage else None,
                    cached_tokens=final_usage.get("cached_tokens") if final_usage else None,
                    output_tokens=final_usage.get("output_tokens") if final_usage else None,
                    status="ok",
                )
            except BaseException:
                if plan is not None:
                    plugin.ledger.abort(plan)
                plugin._record_request_event(
                    client=client_self,
                    plan=plan,
                    effort=effort,
                    wire_msgs=len(wire_messages),
                    status="error",
                )
                raise

        return wrapped_chat_stream

    def _make_openai_chat_factory(self, original, breaker: CircuitBreaker):
        plugin = self

        async def wrapped_chat(client_self, request: LLMRequest, **kwargs: Any) -> LLMResponse:
            if (
                plugin._terminated
                or breaker.should_bypass()
                or not is_target_client(client_self, plugin.settings)
            ):
                return await original(client_self, request, **kwargs)

            plan: TurnPlan | None = None
            try:
                plan, wire_messages = await plugin._prepare_wire_messages(
                    client_self, request
                )
                effort = resolve_target_effort(
                    plugin.settings, is_im=plugin._get_im_ctx(request) is not None
                )
                call_kwargs = apply_openai_effort(
                    dict(kwargs), effort, plugin._model_base_extra_body(client_self)
                )
                wire_req = copy.copy(request)
                wire_req.messages = wire_messages
            except Exception as exc:
                breaker.record_failure(exc)
                logger.warning(
                    "[magpie-acp-cache] openai.chat prep failed; falling back: %s",
                    exc,
                )
                return await original(client_self, request, **kwargs)

            try:
                resp = await original(client_self, wire_req, **call_kwargs)
            except BaseException:
                if plan is not None:
                    plugin.ledger.abort(plan)
                plugin._record_request_event(
                    client=client_self,
                    plan=plan,
                    effort=effort,
                    wire_msgs=len(wire_messages),
                    status="error",
                )
                raise

            breaker.record_ok()
            plugin.ledger.record_usage(resp.input_tokens, resp.cached_tokens)
            if plan is not None and resp.status != "error":
                plugin.ledger.commit(
                    plan,
                    assistant_text=resp.text_response or "",
                    tool_calls=resp.tool_calls or None,
                )
            plugin._record_request_event(
                client=client_self,
                plan=plan,
                effort=effort,
                wire_msgs=len(wire_messages),
                input_tokens=resp.input_tokens,
                cached_tokens=resp.cached_tokens,
                output_tokens=resp.output_tokens,
                status="error" if resp.status == "error" else "ok",
            )
            return resp

        return wrapped_chat

    # ── Sidebar WebUI Page & Management APIs ─────────────────────────

    @staticmethod
    def _serialize_settings(s: PluginSettings) -> dict[str, Any]:
        return {
            "enabled": s.enabled,
            "auto_detect": s.auto_detect,
            "model_prefixes": list(s.model_prefixes),
            "thinking_effort": s.thinking_effort,
            "apply_effort_to_non_im": s.apply_effort_to_non_im,
            "enable_ledger": s.enable_ledger,
            "max_cached_turns": s.max_cached_turns,
            "idle_reset_seconds": s.idle_reset_seconds,
            "max_ledger_chars": s.max_ledger_chars,
            "max_media_mb": s.max_media_mb,
            "ksm_delta_sync": s.ksm_delta_sync,
            "ksm_delta_max_items": s.ksm_delta_max_items,
            "sync_reply_message_ids": s.sync_reply_message_ids,
            "fix_anthropic_stream_usage": s.fix_anthropic_stream_usage,
            "debug_log": s.debug_log,
        }

    @register.page(
        "/index",
        auth=True,
        menu=PageMenu(
            label={"zh": "ACP 缓存", "en": "ACP Cache"},
            icon="icon.svg",
            order=96,
        ),
    )
    def page_dashboard(self) -> PluginPage:
        return PluginPage.from_folder("./web")

    @register.api(method="GET", path="/status", auth=True)
    async def api_status(self) -> dict[str, Any]:
        return {
            "plugin_id": PLUGIN_ID,
            "version": PLUGIN_VERSION,
            "summary": self.ledger.summary(),
            "sessions": self.ledger.list_sessions(),
            "recent_events": self.ledger.recent_events(),
            "health": self.patches.health(),
            "settings": self._serialize_settings(self.settings),
            "valid_efforts": list(VALID_EFFORTS),
        }

    @register.api(method="POST", path="/reset", auth=True)
    async def api_reset(self, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        data = payload if isinstance(payload, dict) else {}
        if data.get("all"):
            cleared = self.ledger.clear_all()
            return {"ok": True, "cleared": cleared, "scope": "all"}
        sid = str(data.get("sid") or "").strip()
        if not sid:
            return {"ok": False, "error": "missing sid or all"}
        cleared = self.ledger.invalidate_session(sid)
        return {"ok": True, "cleared": cleared, "scope": sid}

    @register.api(method="POST", path="/breaker/reset", auth=True)
    async def api_breaker_reset(
        self, payload: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        data = payload if isinstance(payload, dict) else {}
        known = {h["name"] for h in self.patches.health()}
        if data.get("all"):
            return {"ok": True, "reset": self.patches.reset_breaker(None)}
        name = str(data.get("name") or "").strip()
        if not name or name not in known:
            return {"ok": False, "error": f"unknown patch: {name}"}
        return {"ok": True, "reset": self.patches.reset_breaker(name)}

    @register.api(method="POST", path="/settings", auth=True)
    async def api_settings(
        self, payload: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        data = payload if isinstance(payload, dict) else {}
        if not data:
            return {"ok": False, "error": "empty settings payload"}

        mgr = getattr(self.ctx, "plugin_mgr", None)
        base_cfg: dict[str, Any] = {}
        mgr_cfgs = getattr(mgr, "plugin_configs", None) if mgr is not None else None
        if isinstance(mgr_cfgs, dict) and isinstance(mgr_cfgs.get(PLUGIN_ID), dict):
            base_cfg = copy.deepcopy(mgr_cfgs[PLUGIN_ID])
        elif isinstance(self.plugin_cfg, dict):
            base_cfg = copy.deepcopy(self.plugin_cfg)

        sec_gen = (
            dict(base_cfg["section_general"])
            if isinstance(base_cfg.get("section_general"), dict)
            else {
                "enabled": self.settings.enabled,
                "auto_detect": self.settings.auto_detect,
                "model_prefixes": list(self.settings.model_prefixes),
                "extra_provider_keywords": list(self.settings.extra_provider_keywords),
                "extra_base_urls": list(self.settings.extra_base_urls),
                "exclude_models": list(self.settings.exclude_models),
                "exclude_providers": list(self.settings.exclude_providers),
            }
        )
        sec_think = (
            dict(base_cfg["section_thinking"])
            if isinstance(base_cfg.get("section_thinking"), dict)
            else {
                "thinking_effort": self.settings.thinking_effort,
                "apply_effort_to_non_im": self.settings.apply_effort_to_non_im,
            }
        )
        sec_ledger = (
            dict(base_cfg["section_ledger"])
            if isinstance(base_cfg.get("section_ledger"), dict)
            else {
                "enable_ledger": self.settings.enable_ledger,
                "max_cached_turns": self.settings.max_cached_turns,
                "idle_reset_seconds": self.settings.idle_reset_seconds,
                "max_ledger_chars": self.settings.max_ledger_chars,
                "max_media_mb": self.settings.max_media_mb,
                "ksm_delta_sync": self.settings.ksm_delta_sync,
                "ksm_delta_max_items": self.settings.ksm_delta_max_items,
                "sync_reply_message_ids": self.settings.sync_reply_message_ids,
            }
        )
        sec_compat = (
            dict(base_cfg["section_compat"])
            if isinstance(base_cfg.get("section_compat"), dict)
            else {
                "fix_anthropic_stream_usage": self.settings.fix_anthropic_stream_usage,
                "debug_log": self.settings.debug_log,
            }
        )

        changed_sections: set[str] = set()

        if "enabled" in data:
            sec_gen["enabled"] = bool(data["enabled"])
            changed_sections.add("section_general")
        if "auto_detect" in data:
            sec_gen["auto_detect"] = bool(data["auto_detect"])
            changed_sections.add("section_general")

        if "thinking_effort" in data:
            effort = str(data["thinking_effort"] or "").strip().lower()
            if effort not in VALID_EFFORTS:
                return {"ok": False, "error": f"invalid thinking_effort: {effort}"}
            sec_think["thinking_effort"] = effort
            changed_sections.add("section_thinking")
        if "apply_effort_to_non_im" in data:
            sec_think["apply_effort_to_non_im"] = bool(data["apply_effort_to_non_im"])
            changed_sections.add("section_thinking")

        if "enable_ledger" in data:
            sec_ledger["enable_ledger"] = bool(data["enable_ledger"])
            changed_sections.add("section_ledger")
        if "max_cached_turns" in data:
            try:
                val = int(data["max_cached_turns"])
            except (TypeError, ValueError):
                return {"ok": False, "error": "invalid max_cached_turns"}
            sec_ledger["max_cached_turns"] = max(2, min(200, val))
            changed_sections.add("section_ledger")
        if "idle_reset_seconds" in data:
            try:
                val = int(data["idle_reset_seconds"])
            except (TypeError, ValueError):
                return {"ok": False, "error": "invalid idle_reset_seconds"}
            sec_ledger["idle_reset_seconds"] = max(0, min(86400, val))
            changed_sections.add("section_ledger")
        if "ksm_delta_sync" in data:
            sec_ledger["ksm_delta_sync"] = bool(data["ksm_delta_sync"])
            changed_sections.add("section_ledger")
        if "sync_reply_message_ids" in data:
            sec_ledger["sync_reply_message_ids"] = bool(data["sync_reply_message_ids"])
            changed_sections.add("section_ledger")

        if "fix_anthropic_stream_usage" in data:
            sec_compat["fix_anthropic_stream_usage"] = bool(
                data["fix_anthropic_stream_usage"]
            )
            changed_sections.add("section_compat")
        if "debug_log" in data:
            sec_compat["debug_log"] = bool(data["debug_log"])
            changed_sections.add("section_compat")

        if not changed_sections:
            return {"ok": False, "error": "no recognized settings keys"}

        section_map = {
            "section_general": sec_gen,
            "section_thinking": sec_think,
            "section_ledger": sec_ledger,
            "section_compat": sec_compat,
        }
        patch_cfg = {k: section_map[k] for k in changed_sections}
        merged = dict(base_cfg)
        merged.update(patch_cfg)

        updater = getattr(mgr, "update_plugin_config", None) if mgr is not None else None
        if callable(updater):
            updated_cfg = await updater(PLUGIN_ID, patch_cfg)
            new_settings = PluginSettings.from_raw(updated_cfg)
            return {
                "ok": True,
                "persisted": True,
                "settings": self._serialize_settings(new_settings),
            }

        self.plugin_cfg = merged
        self.settings = PluginSettings.from_raw(merged)
        if not self.settings.enabled or not self.settings.enable_ledger:
            self.ledger.clear_all()
        return {
            "ok": True,
            "persisted": False,
            "settings": self._serialize_settings(self.settings),
        }

    # ── Overview Dashboard Widget ────────────────────────────────────

    @register.widget(
        label={"zh": "ACP 缓存复用率", "en": "ACP Cache Reuse"},
        icon="Lightning",
        color="green",
        order=65,
        size="small",
    )
    def widget_acp_cache_rate(self) -> str:
        snap = self.ledger.summary()
        if snap["avg_cache_hit_rate"] is not None:
            return f"{snap['avg_cache_hit_rate']:.1f}% ({snap['warm_hits']}/{snap['total_requests']})"
        return f"{snap['session_reuse_rate']:.1f}% ({snap['active_sessions']} active)"
