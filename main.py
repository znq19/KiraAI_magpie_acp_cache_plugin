"""Magpie Antigravity ACP Cache — standalone KiraAI plugin.

Eliminates 0% prompt cache and 30s+ cold-start latency when KiraAI calls
Antigravity models through Magpie's `opencode-agy-cli-auth` (agy-cli) ACP
plugin. Compatible with kira_session_merger (KSM), kira_accelerator,
kira_plugin_kiraos, midflight_message_plugin, model fallback/router plugins,
and KiraAI_token_stats_plugin.
"""

from __future__ import annotations

import asyncio
import copy
import time
import uuid
import weakref
from pathlib import Path
from typing import Any

from core.agent.message import provider_message_dict
from core.chat.message_utils import KiraMessageBatchEvent
from core.plugin import BasePlugin, PageMenu, PluginPage, Priority, logger, on, register
from core.provider.llm_model import LLMRequest, LLMResponse

try:
    from core.provider import BaseModelClient as _BaseModelClient
except Exception:  # pragma: no cover
    _BaseModelClient = None

#: v3.5.2+ resolves media references at the ProviderManager boundary.
_FRAMEWORK_RESOLVES_MEDIA = bool(
    _BaseModelClient is not None and hasattr(_BaseModelClient, "initialize")
)

async def resolve_media_references(messages):
    """Legacy helper (pre-3.5.2 frameworks only).

    Kept as a module-level indirection so old-version tests can still spy it;
    the v3.5.2 hot path never calls it.
    """
    from core.utils.media_refs import resolve_media_references as _resolve

    return await _resolve(messages)

from .config_migrations import (
    MIGRATION_DELAY_S,
    has_pending_migrations,
    run_pending_migrations,
)
from .ledger import ACPSessionLedger, TurnPlan, message_fingerprint
from .matcher import (
    VALID_EFFORTS,
    PluginSettings,
    apply_anthropic_effort,
    apply_openai_effort,
    describe_target_match,
    is_target_client,
    normalize_base_url,
    resolve_target_effort,
    unwrap_client_model,
)
from .patches import CircuitBreaker, PatchRegistry, install_patch, is_own_wrapper
from .stream_usage import stream_anthropic_with_merged_usage
from .usage_shape import usage_values

PLUGIN_ID = "kira_magpie_acp_cache"
PLUGIN_VERSION = "1.3.0"
_CTX_ATTR = "_kira_magpie_acp_ctx"
_ACTIVE_OWNER_ATTR = "__kira_magpie_acp_active__"
_RELOAD_HANDOFF_TTL = 15.0
_RELOAD_HANDOFF: tuple[float, ACPSessionLedger] | None = None
_ACTIVE_PLUGIN: Any = None
_INSTANCE_MARK = "__kira_magpie_acp_instance_wrapped__"


def _unwrap_client(client: Any) -> Any:
    """Follow proxy wrappers (e.g. kira_accelerator LLMClientProxy) to the real client."""
    cur = client
    for _ in range(5):
        inner = getattr(cur, "_wrapped", None)
        if inner is None or inner is cur:
            break
        cur = inner
    return cur


def _contains_our_wrapper(fn: Any, depth: int = 0, seen: set[int] | None = None) -> bool:
    """Return True when this callable (or something it wraps) is our own wrapper."""
    if fn is None or depth > 6:
        return False
    if seen is None:
        seen = set()
    if id(fn) in seen:
        return False
    seen.add(id(fn))
    if is_own_wrapper(fn) or getattr(fn, "_kira_magpie_acp_instance_wrapper", False):
        return True
    func = getattr(fn, "__func__", None)
    if func is not None and func is not fn and _contains_our_wrapper(func, depth + 1, seen):
        return True
    for attr in ("__wrapped__", "_kira_bridge_orig", "_xtf_rescue_original",
                 "_kira_accel_original", "_accel_original"):
        inner = getattr(fn, attr, None)
        if inner is not None and inner is not fn and _contains_our_wrapper(inner, depth + 1, seen):
            return True
    closure = getattr(fn, "__closure__", None) or ()
    for cell in closure:
        try:
            value = cell.cell_contents
        except Exception:
            continue
        if callable(value) and _contains_our_wrapper(value, depth + 1, seen):
            return True
    return False


def _current_task_id() -> int:
    try:
        task = asyncio.current_task()
        return id(task) if task is not None else 0
    except RuntimeError:
        return 0


def _persisted_user_fingerprint(
    request: LLMRequest, raw_user_msg: dict[str, Any] | None
) -> str:
    """Compute the fingerprint of the persisted (persist=True) user message.

    Plugins such as alife_memory_z, kira-ai-plugin-qq-enhance2, sustained-chat,
    kira-ai-plugin-payload-defense, and kira_rhythm_Date inject per-turn context
    into request.user_prompt with persist=False. KiraAI strips those blocks when
    saving the turn to session history, so recording this fingerprint prevents
    the saved user message from being misclassified as an unseen cross-session
    delta on the next turn.
    """
    if raw_user_msg is None or raw_user_msg.get("role") != "user":
        return ""
    user_prompts = getattr(request, "user_prompt", None)
    if not isinstance(user_prompts, list) or not user_prompts:
        return ""
    if not any(not getattr(p, "persist", True) for p in user_prompts):
        return ""

    parts: list[str] = []
    for p in user_prompts:
        if not getattr(p, "persist", True):
            continue
        to_str = getattr(p, "to_string", None)
        if callable(to_str):
            parts.append(str(to_str()))
        elif isinstance(p, str):
            parts.append(p)
    persisted_text = "".join(parts)

    raw_content = raw_user_msg.get("content")
    if isinstance(raw_content, list):
        media_parts = [
            item
            for item in raw_content
            if isinstance(item, dict) and item.get("type") not in ("text", "input_text")
        ]
        if not persisted_text and not media_parts:
            return ""
        content: list[Any] = []
        if persisted_text:
            content.append({"type": "text", "text": persisted_text})
        content.extend(media_parts)
        return message_fingerprint({"role": "user", "content": content})

    if not persisted_text:
        return ""
    return message_fingerprint({"role": "user", "content": persisted_text})


def _resolve_active_owner_for(client: Any) -> Any | None:
    """Resolve the live plugin instance for a (possibly proxied) client."""
    real = _unwrap_client(client)
    owner = getattr(type(real), _ACTIVE_OWNER_ATTR, None)
    if owner is not None and not getattr(owner, "_terminated", False):
        return owner
    owner = _ACTIVE_PLUGIN
    if owner is not None and not getattr(owner, "_terminated", False):
        return owner
    return None


def _resolve_active_owner(client_self: Any) -> Any | None:
    """Resolve the currently live plugin instance from the patched client class.

    Why this matters:
        KiraAI's ProviderManager.get_model_client() binds client.chat_stream and
        client.chat as instance attributes via _guard_model_call(), and plugins
        such as kira_accelerator retain those client instances across hot-reloads.
        Looking up the live owner on the client class ensures
        even cached bound methods seamlessly dispatch to the newly reloaded plugin
        instance instead of turning into dead passthroughs after a config save or
        in-process plugin update.
    """
    owner = getattr(type(client_self), _ACTIVE_OWNER_ATTR, None)
    if owner is None or getattr(owner, "_terminated", False):
        return None
    return owner


class MagpieACPCachePlugin(BasePlugin):
    """Append-only ACP session ledger + effort control + Anthropic usage fix."""

    def __init__(self, ctx, cfg: dict) -> None:
        super().__init__(ctx, cfg)
        self.settings = PluginSettings.from_raw(cfg)
        self.ledger = ACPSessionLedger()
        self.patches = PatchRegistry()
        self._terminated = False
        self._session_deleted_handler = None
        self._session_memory_written_handler = None
        self._migration_task: asyncio.Task[Any] | None = None
        self._patched_classes: list[type] = []
        self._anthropic_cls: type | None = None
        self._openai_cls: type | None = None
        self._instance_wrappers: list[dict[str, Any]] = []
        self._in_flight_calls: set[tuple[int, int]] = set()

    def _resolve_data_dir(self) -> Path | None:
        getter = getattr(self.ctx, "get_plugin_data_dir", None)
        if callable(getter):
            try:
                p = getter()
                if p is not None:
                    return Path(p)
            except Exception:
                pass
        mgr = getattr(self.ctx, "plugin_mgr", None)
        base = getattr(mgr, "plugin_data_dir", None) if mgr is not None else None
        if base is not None:
            return Path(base) / PLUGIN_ID
        return None

    async def _run_deferred_migration(self, data_dir: Path) -> None:
        try:
            await asyncio.sleep(MIGRATION_DELAY_S)
            if self._terminated:
                return
            await run_pending_migrations(self, PLUGIN_ID, data_dir, logger)
        except asyncio.CancelledError:
            return
        except Exception as exc:
            logger.debug("[magpie-acp-cache] deferred migration skipped: %s", exc)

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

        # Schedule strictly one-time config migrations outside initialize()
        # so update_plugin_config() never re-enters init_plugin().
        data_dir = self._resolve_data_dir()
        if (
            data_dir is not None
            and getattr(self.ctx, "plugin_mgr", None) is not None
            and has_pending_migrations(data_dir)
        ):
            if self._migration_task is not None and not self._migration_task.done():
                self._migration_task.cancel()
            self._migration_task = asyncio.create_task(
                self._run_deferred_migration(data_dir)
            )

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
        global _RELOAD_HANDOFF, _ACTIVE_PLUGIN
        self._terminated = True
        if _ACTIVE_PLUGIN is self:
            _ACTIVE_PLUGIN = None
        task = self._migration_task
        self._migration_task = None
        if task is not None and not task.done() and task is not asyncio.current_task():
            task.cancel()
        self._unsubscribe_session_events()
        for cls in self._patched_classes:
            if getattr(cls, _ACTIVE_OWNER_ATTR, None) is self:
                try:
                    delattr(cls, _ACTIVE_OWNER_ATTR)
                except Exception:
                    try:
                        setattr(cls, _ACTIVE_OWNER_ATTR, None)
                    except Exception:
                        pass
        self._patched_classes.clear()
        self.patches.uninstall_all()
        self._restore_instance_wrappers()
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
                removed = self.ledger.invalidate_session(
                    str(sid), reason="session_deleted"
                )
                if removed and self.settings.debug_log:
                    logger.info(
                        "[magpie-acp-cache] invalidated %d ledger(s) on session_deleted (%s)",
                        removed,
                        sid,
                    )

        async def _on_session_memory_written(event: Any) -> None:
            payload = getattr(event, "payload", None)
            if not isinstance(payload, dict):
                return
            sid = payload.get("session")
            if not sid:
                return
            # Skip no-op writes (e.g. WebUI saving unchanged history) to preserve cache.
            if (
                "old_memory" in payload
                and "new_memory" in payload
                and payload["old_memory"] == payload["new_memory"]
            ):
                return
            removed = self.ledger.invalidate_session(
                str(sid), reason="session_memory_written"
            )
            if removed and self.settings.debug_log:
                logger.info(
                    "[magpie-acp-cache] invalidated %d ledger(s) on session_memory_written (%s)",
                    removed,
                    sid,
                )

        self._session_deleted_handler = _on_session_deleted
        try:
            bus.subscribe("session_deleted", _on_session_deleted)
        except Exception as exc:
            logger.debug("[magpie-acp-cache] failed to subscribe session_deleted: %s", exc)
            self._session_deleted_handler = None

        self._session_memory_written_handler = _on_session_memory_written
        try:
            bus.subscribe("session_memory_written", _on_session_memory_written)
        except Exception as exc:
            logger.debug(
                "[magpie-acp-cache] failed to subscribe session_memory_written: %s",
                exc,
            )
            self._session_memory_written_handler = None

    def _unsubscribe_session_events(self) -> None:
        bus = getattr(self.ctx, "event_bus", None)
        deleted_handler = self._session_deleted_handler
        written_handler = self._session_memory_written_handler
        self._session_deleted_handler = None
        self._session_memory_written_handler = None
        if bus is None:
            return
        for event_name, handler in (
            ("session_deleted", deleted_handler),
            ("session_memory_written", written_handler),
        ):
            if handler is None:
                continue
            try:
                bus.unsubscribe(event_name, handler)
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
        # Let any same-turn EventBus session_memory_written / session_deleted
        # queued by higher-priority @on.llm_request hooks (e.g. KSM hard_reset
        # or ADS) finish dispatching before prepare() inspects the ledger.
        if (
            self._session_memory_written_handler is not None
            or self._session_deleted_handler is not None
        ):
            for _ in range(3):
                await asyncio.sleep(0)

    # ── Patch installation ───────────────────────────────────────────

    def _install_patches(self) -> None:
        global _ACTIVE_PLUGIN
        _ACTIVE_PLUGIN = self
        installed: list[str] = []
        self._patched_classes = []
        self._anthropic_cls = None
        self._openai_cls = None
        try:
            from core.provider.src.anthropic.model_clients import (
                AnthropicCompatibleLLMClient,
            )

            self._anthropic_cls = AnthropicCompatibleLLMClient
            setattr(AnthropicCompatibleLLMClient, _ACTIVE_OWNER_ATTR, self)
            self._patched_classes.append(AnthropicCompatibleLLMClient)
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

            self._openai_cls = OpenAICompatibleLLMClient
            setattr(OpenAICompatibleLLMClient, _ACTIVE_OWNER_ATTR, self)
            self._patched_classes.append(OpenAICompatibleLLMClient)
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

        self._install_provider_entry_patch()
        logger.debug("[magpie-acp-cache] transport hooks installed: %s", installed)

    def _install_provider_entry_patch(self) -> None:
        """Wrap ``ProviderManager.get_model_client`` to cover cached clients.

        v3.5.2 caches model clients and installs instance-level guards when they
        are first created. A client created before this plugin was enabled keeps
        a guard that captured the original class methods, so class-level patches
        alone cannot reach it. Wrapping the public entry point lets us install
        an outer wrapper (which still delegates through the existing guard) on
        the cached instance the next time it is handed out.
        """
        try:
            from core.provider.provider_manager import ProviderManager
        except Exception as exc:
            logger.warning("[magpie-acp-cache] ProviderManager unavailable: %s", exc)
            return
        self.patches.add(
            install_patch(
                "provider.get_model_client",
                ProviderManager,
                "get_model_client",
                self._make_provider_entry_factory,
                owner_token=self,
            )
        )

    def _make_provider_entry_factory(self, original, _breaker):
        plugin = self

        def wrapped_get_model_client(p_self, *args, **kwargs):
            client = original(p_self, *args, **kwargs)
            if client is None:
                return client
            active = _resolve_active_owner_for(client) or plugin
            if active is not None and not getattr(active, "_terminated", False):
                try:
                    active._ensure_client_wrapped(client)
                except Exception:
                    logger.exception(
                        "[magpie-acp-cache] instance wrapper install failed; passing through"
                    )
            return client

        return wrapped_get_model_client

    def _ensure_client_wrapped(self, client: Any) -> Any:
        """Cover a pre-existing cached client that was created before this plugin.

        The framework guard on such a client still points at the original class
        methods. We install an outer wrapper that keeps calling the existing
        guard (so lifecycle checks and boundary media resolution still run) and
        dispatches through the dynamic active-owner lookup on every call.
        """
        if client is None or self._terminated:
            return client
        try:
            real = _unwrap_client(client)
            cur_stream = getattr(real, "chat_stream", None)
            cur_chat = getattr(real, "chat", None)
            if not callable(cur_stream) or not callable(cur_chat):
                return client
            if _contains_our_wrapper(cur_stream) and _contains_our_wrapper(cur_chat):
                return client

            kind = None
            if self._anthropic_cls is not None and isinstance(real, self._anthropic_cls):
                kind = "anthropic"
            elif self._openai_cls is not None and isinstance(real, self._openai_cls):
                kind = "openai"
            if kind is None:
                return client

            records: dict[str, Any] = {}
            if not _contains_our_wrapper(cur_stream):
                breaker = self.patches.get_breaker(f"{kind}.chat_stream") or CircuitBreaker(
                    f"{kind}.chat_stream"
                )
                factory = (
                    self._make_anthropic_stream_factory
                    if kind == "anthropic"
                    else self._make_openai_stream_factory
                )

                def _stream_adapter(_client_self, req, _orig=cur_stream, **kw):
                    return _orig(req, **kw)

                wrapped_stream = factory(_stream_adapter, breaker)

                async def inst_stream(request, _fn=wrapped_stream, _real=real, **kw):
                    async for chunk in _fn(_real, request, **kw):
                        yield chunk

                setattr(inst_stream, "_kira_magpie_acp_instance_wrapper", True)
                try:
                    setattr(real, "chat_stream", inst_stream)
                    records["stream"] = (inst_stream, cur_stream)
                except Exception:
                    logger.debug(
                        "[magpie-acp-cache] could not wrap chat_stream on %s",
                        type(real).__name__,
                        exc_info=True,
                    )

            if not _contains_our_wrapper(cur_chat):
                breaker = self.patches.get_breaker(f"{kind}.chat") or CircuitBreaker(
                    f"{kind}.chat"
                )
                factory = (
                    self._make_anthropic_chat_factory
                    if kind == "anthropic"
                    else self._make_openai_chat_factory
                )

                def _chat_adapter(_client_self, req, _orig=cur_chat, **kw):
                    return _orig(req, **kw)

                wrapped_chat = factory(_chat_adapter, breaker)

                async def inst_chat(request, _fn=wrapped_chat, _real=real, **kw):
                    return await _fn(_real, request, **kw)

                setattr(inst_chat, "_kira_magpie_acp_instance_wrapper", True)
                try:
                    setattr(real, "chat", inst_chat)
                    records["chat"] = (inst_chat, cur_chat)
                except Exception:
                    logger.debug(
                        "[magpie-acp-cache] could not wrap chat on %s",
                        type(real).__name__,
                        exc_info=True,
                    )

            if records:
                try:
                    setattr(real, _INSTANCE_MARK, True)
                except Exception:
                    pass
                self._instance_wrappers.append({"client": weakref.ref(real), **records})
        except Exception:
            logger.exception("[magpie-acp-cache] ensure_client_wrapped failed")
        return client

    def _restore_instance_wrappers(self) -> None:
        """Restore instance wrappers we installed when they are still on top."""
        for rec in self._instance_wrappers:
            ref = rec.get("client")
            client = ref() if ref is not None else None
            if client is None:
                continue
            restored = False
            for key, attr in (("stream", "chat_stream"), ("chat", "chat")):
                item = rec.get(key)
                if not item:
                    continue
                wrapper, original = item
                try:
                    if getattr(client, attr, None) is wrapper:
                        setattr(client, attr, original)
                        restored = True
                except Exception:
                    continue
            if restored:
                try:
                    if getattr(client, _INSTANCE_MARK, None) is not None:
                        delattr(client, _INSTANCE_MARK)
                except Exception:
                    pass
        self._instance_wrappers.clear()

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
        """Prepare append-only wire_messages.

        v3.5.2 resolves media references at the ProviderManager boundary before
        the client is called, so managed requests arrive with prepared messages
        and this plugin no longer imports media storage internals. Legacy
        frameworks keep the local resolve fallback.
        """
        if not self.settings.enable_ledger or self._get_im_ctx(request) is None:
            if _FRAMEWORK_RESOLVES_MEDIA:
                return None, [provider_message_dict(m) for m in request.messages]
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

        # Record the persist=True user-message fingerprint (stripping persist=False
        # blocks injected by alife_memory_z, qq-enhance2, sustained-chat, etc.) so
        # the saved turn is recognized on the next turn without false delta replays.
        if plan.mode in ("cold_start", "warm_hit") and raw_dicts:
            persisted_fp = _persisted_user_fingerprint(request, raw_dicts[-1])
            if persisted_fp and persisted_fp not in plan.extra_seen_fps:
                plan.extra_seen_fps.append(persisted_fp)

        if plan.warn_dynamic_system:
            logger.warning(
                "[magpie-acp-cache] [%s] system prompt changed across consecutive turns; "
                "check dynamic_prompt_position/memory_prompt_position (should be 'latest_user') "
                "or plugins injecting per-turn text into system_prompt",
                sid,
            )

        if not _FRAMEWORK_RESOLVES_MEDIA:
            if plan.mode == "cold_start":
                resolved_wire = await resolve_media_references(plan.wire_messages)
                plan.wire_messages = resolved_wire
                if plan.seed_conv is not None:
                    conv_offset = len(resolved_wire) - len(plan.seed_conv)
                    plan.seed_conv = resolved_wire[conv_offset:]
            elif plan.appended_conv:
                # Resolve media ONLY for newly added turn/continuation messages.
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

    # ── Anthropic wrappers (dynamic live-owner dispatch) ────────────

    def _make_anthropic_stream_factory(self, original, fallback_breaker: CircuitBreaker):
        async def wrapped_chat_stream(client_self, request: LLMRequest, **kwargs: Any):
            active = _resolve_active_owner(client_self)
            if active is None:
                async for chunk in original(client_self, request, **kwargs):
                    yield chunk
                return
            call_key = (id(client_self), _current_task_id())
            in_flight = getattr(active, "_in_flight_calls", None)
            if isinstance(in_flight, set) and call_key in in_flight:
                async for chunk in original(client_self, request, **kwargs):
                    yield chunk
                return
            breaker = active.patches.get_breaker("anthropic.chat_stream") or fallback_breaker
            async for chunk in active._exec_anthropic_stream(
                client_self, request, original, breaker, call_key, kwargs
            ):
                yield chunk

        return wrapped_chat_stream

    async def _exec_anthropic_stream(
        self,
        client_self: Any,
        request: LLMRequest,
        original: Any,
        breaker: CircuitBreaker,
        call_key: tuple[int, int],
        kwargs: dict[str, Any],
    ):
        if (
            self._terminated
            or breaker.should_bypass()
            or not is_target_client(client_self, self.settings)
        ):
            async for chunk in original(client_self, request, **kwargs):
                yield chunk
            return

        self._in_flight_calls.add(call_key)
        try:
            plan: TurnPlan | None = None
            try:
                plan, wire_messages = await self._prepare_wire_messages(
                    client_self, request
                )
                effort = resolve_target_effort(
                    self.settings, is_im=self._get_im_ctx(request) is not None
                )
                wire_req = copy.copy(request)
                wire_req.messages = wire_messages
                call_kwargs = apply_anthropic_effort(dict(kwargs), effort)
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
            final_usage: Any = None  # 3.4: dict；3.5.0+: TokenUsage
            completed = False

            try:
                if _FRAMEWORK_RESOLVES_MEDIA or not self.settings.fix_anthropic_stream_usage:
                    # v3.5.2: core already merges message_start/message_delta usage and
                    # the framework boundary prepared media messages; call through the
                    # original method (class method inside the guard, or the guard itself
                    # when this is an outer instance wrapper).
                    stream_iter = original(client_self, wire_req, **call_kwargs)
                else:
                    # Legacy frameworks: keep the merged-usage parser.
                    body = client_self._build_request_body(
                        request, resolved_messages=wire_messages, stream=True, **kwargs
                    )
                    body = apply_anthropic_effort(body, effort)
                    stream_iter = stream_anthropic_with_merged_usage(client_self, body)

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
                    _in, _out, _cached = usage_values(final_usage)
                    self.ledger.record_usage(_in, _cached)
                if plan is not None and (completed or text_parts or tool_acc):
                    self.ledger.commit(
                        plan,
                        assistant_text="".join(text_parts),
                        tool_calls=self._assemble_tool_calls(tool_acc) or None,
                    )
                self._record_request_event(
                    client=client_self,
                    plan=plan,
                    effort=effort,
                    wire_msgs=len(wire_messages),
                    input_tokens=usage_values(final_usage)[0] if final_usage else None,
                    cached_tokens=usage_values(final_usage)[2] if final_usage else None,
                    output_tokens=usage_values(final_usage)[1] if final_usage else None,
                    status="ok",
                )
            except BaseException as exc:
                if plan is not None:
                    self.ledger.abort(plan, exc)
                self._record_request_event(
                    client=client_self,
                    plan=plan,
                    effort=effort,
                    wire_msgs=len(wire_messages),
                    status="error",
                )
                raise
        finally:
            self._in_flight_calls.discard(call_key)

    def _make_anthropic_chat_factory(self, original, fallback_breaker: CircuitBreaker):
        async def wrapped_chat(client_self, request: LLMRequest, **kwargs: Any) -> LLMResponse:
            active = _resolve_active_owner(client_self)
            if active is None:
                return await original(client_self, request, **kwargs)
            call_key = (id(client_self), _current_task_id())
            in_flight = getattr(active, "_in_flight_calls", None)
            if isinstance(in_flight, set) and call_key in in_flight:
                return await original(client_self, request, **kwargs)
            breaker = active.patches.get_breaker("anthropic.chat") or fallback_breaker
            return await active._exec_anthropic_chat(
                client_self, request, original, breaker, call_key, kwargs
            )

        return wrapped_chat

    async def _exec_anthropic_chat(
        self,
        client_self: Any,
        request: LLMRequest,
        original: Any,
        breaker: CircuitBreaker,
        call_key: tuple[int, int],
        kwargs: dict[str, Any],
    ) -> LLMResponse:
        if (
            self._terminated
            or breaker.should_bypass()
            or not is_target_client(client_self, self.settings)
        ):
            return await original(client_self, request, **kwargs)

        self._in_flight_calls.add(call_key)
        try:
            plan: TurnPlan | None = None
            try:
                plan, wire_messages = await self._prepare_wire_messages(
                    client_self, request
                )
                effort = resolve_target_effort(
                    self.settings, is_im=self._get_im_ctx(request) is not None
                )
                wire_req = copy.copy(request)
                wire_req.messages = wire_messages
                call_kwargs = apply_anthropic_effort(dict(kwargs), effort)
            except Exception as exc:
                breaker.record_failure(exc)
                logger.warning(
                    "[magpie-acp-cache] anthropic.chat prep failed; falling back: %s",
                    exc,
                )
                return await original(client_self, request, **kwargs)

            start_time = time.perf_counter()
            try:
                resp = await original(client_self, wire_req, **call_kwargs)
            except BaseException as exc:
                if plan is not None:
                    self.ledger.abort(plan, exc)
                self._record_request_event(
                    client=client_self,
                    plan=plan,
                    effort=effort,
                    wire_msgs=len(wire_messages),
                    status="error",
                )
                raise

            elapsed = round(time.perf_counter() - start_time, 2)
            if not getattr(resp, "time_consumed", None):
                try:
                    resp.time_consumed = elapsed
                except Exception:
                    pass
            breaker.record_ok()
            self.ledger.record_usage(resp.input_tokens, resp.cached_tokens)
            if plan is not None:
                if resp.status != "error":
                    self.ledger.commit(
                        plan,
                        assistant_text=resp.text_response or "",
                        tool_calls=resp.tool_calls or None,
                    )
                else:
                    err_info = getattr(resp, "error_message", None) or resp.text_response
                    self.ledger.abort(plan, err_info)
            self._record_request_event(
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
        finally:
            self._in_flight_calls.discard(call_key)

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

    # ── OpenAI-compatible wrappers (dynamic live-owner dispatch) ────

    def _make_openai_stream_factory(self, original, fallback_breaker: CircuitBreaker):
        async def wrapped_chat_stream(client_self, request: LLMRequest, **kwargs: Any):
            active = _resolve_active_owner(client_self)
            if active is None:
                async for chunk in original(client_self, request, **kwargs):
                    yield chunk
                return
            call_key = (id(client_self), _current_task_id())
            in_flight = getattr(active, "_in_flight_calls", None)
            if isinstance(in_flight, set) and call_key in in_flight:
                async for chunk in original(client_self, request, **kwargs):
                    yield chunk
                return
            breaker = active.patches.get_breaker("openai.chat_stream") or fallback_breaker
            async for chunk in active._exec_openai_stream(
                client_self, request, original, breaker, call_key, kwargs
            ):
                yield chunk

        return wrapped_chat_stream

    async def _exec_openai_stream(
        self,
        client_self: Any,
        request: LLMRequest,
        original: Any,
        breaker: CircuitBreaker,
        call_key: tuple[int, int],
        kwargs: dict[str, Any],
    ):
        if (
            self._terminated
            or breaker.should_bypass()
            or not is_target_client(client_self, self.settings)
        ):
            async for chunk in original(client_self, request, **kwargs):
                yield chunk
            return

        self._in_flight_calls.add(call_key)
        try:
            plan: TurnPlan | None = None
            try:
                plan, wire_messages = await self._prepare_wire_messages(
                    client_self, request
                )
                effort = resolve_target_effort(
                    self.settings, is_im=self._get_im_ctx(request) is not None
                )
                call_kwargs = apply_openai_effort(
                    dict(kwargs), effort, self._model_base_extra_body(client_self)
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
            final_usage: Any = None  # 3.4: dict；3.5.0+: TokenUsage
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
                    _in, _out, _cached = usage_values(final_usage)
                    self.ledger.record_usage(_in, _cached)
                if plan is not None and (completed or text_parts or tool_acc):
                    self.ledger.commit(
                        plan,
                        assistant_text="".join(text_parts),
                        tool_calls=self._assemble_tool_calls(tool_acc) or None,
                    )
                self._record_request_event(
                    client=client_self,
                    plan=plan,
                    effort=effort,
                    wire_msgs=len(wire_messages),
                    input_tokens=usage_values(final_usage)[0] if final_usage else None,
                    cached_tokens=usage_values(final_usage)[2] if final_usage else None,
                    output_tokens=usage_values(final_usage)[1] if final_usage else None,
                    status="ok",
                )
            except BaseException as exc:
                if plan is not None:
                    self.ledger.abort(plan, exc)
                self._record_request_event(
                    client=client_self,
                    plan=plan,
                    effort=effort,
                    wire_msgs=len(wire_messages),
                    status="error",
                )
                raise
        finally:
            self._in_flight_calls.discard(call_key)

    def _make_openai_chat_factory(self, original, fallback_breaker: CircuitBreaker):
        async def wrapped_chat(client_self, request: LLMRequest, **kwargs: Any) -> LLMResponse:
            active = _resolve_active_owner(client_self)
            if active is None:
                return await original(client_self, request, **kwargs)
            call_key = (id(client_self), _current_task_id())
            in_flight = getattr(active, "_in_flight_calls", None)
            if isinstance(in_flight, set) and call_key in in_flight:
                return await original(client_self, request, **kwargs)
            breaker = active.patches.get_breaker("openai.chat") or fallback_breaker
            return await active._exec_openai_chat(
                client_self, request, original, breaker, call_key, kwargs
            )

        return wrapped_chat

    async def _exec_openai_chat(
        self,
        client_self: Any,
        request: LLMRequest,
        original: Any,
        breaker: CircuitBreaker,
        call_key: tuple[int, int],
        kwargs: dict[str, Any],
    ) -> LLMResponse:
        if (
            self._terminated
            or breaker.should_bypass()
            or not is_target_client(client_self, self.settings)
        ):
            return await original(client_self, request, **kwargs)

        self._in_flight_calls.add(call_key)
        try:
            plan: TurnPlan | None = None
            try:
                plan, wire_messages = await self._prepare_wire_messages(
                    client_self, request
                )
                effort = resolve_target_effort(
                    self.settings, is_im=self._get_im_ctx(request) is not None
                )
                call_kwargs = apply_openai_effort(
                    dict(kwargs), effort, self._model_base_extra_body(client_self)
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
            except BaseException as exc:
                if plan is not None:
                    self.ledger.abort(plan, exc)
                self._record_request_event(
                    client=client_self,
                    plan=plan,
                    effort=effort,
                    wire_msgs=len(wire_messages),
                    status="error",
                )
                raise

            breaker.record_ok()
            self.ledger.record_usage(resp.input_tokens, resp.cached_tokens)
            if plan is not None:
                if resp.status != "error":
                    self.ledger.commit(
                        plan,
                        assistant_text=resp.text_response or "",
                        tool_calls=resp.tool_calls or None,
                    )
                else:
                    err_info = getattr(resp, "error_message", None) or resp.text_response
                    self.ledger.abort(plan, err_info)
            self._record_request_event(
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
        finally:
            self._in_flight_calls.discard(call_key)

    # ── Sidebar WebUI Page & Management APIs ─────────────────────────

    @staticmethod
    def _serialize_settings(s: PluginSettings) -> dict[str, Any]:
        return {
            "enabled": s.enabled,
            "auto_detect": s.auto_detect,
            "model_prefixes": list(s.model_prefixes),
            "extra_provider_keywords": list(s.extra_provider_keywords),
            "extra_base_urls": list(s.extra_base_urls),
            "exclude_models": list(s.exclude_models),
            "exclude_providers": list(s.exclude_providers),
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

    def _inspect_configured_models(self) -> list[dict[str, Any]]:
        """Read-only scan of configured KiraAI LLM models and their match status."""
        out: list[dict[str, Any]] = []
        try:
            mgr = getattr(self.ctx, "provider_mgr", None) or getattr(
                self.ctx, "provider_manager", None
            )
            if mgr is None:
                return out
            get_all = getattr(mgr, "get_all_providers", None)
            if not callable(get_all):
                return out
            providers = get_all() or {}
            for pid, prov in providers.items():
                pid_str = str(pid or "")
                pname = pid_str
                base_url = ""
                try:
                    info = mgr.get_provider_info(pid_str)
                    if info is not None:
                        pname = str(getattr(info, "provider_name", None) or pid_str)
                        pcfg = getattr(info, "provider_config", None) or getattr(
                            info, "config", None
                        )
                        if isinstance(pcfg, dict):
                            base_url = str(pcfg.get("base_url", "") or "")
                except Exception:
                    pass
                if not base_url:
                    pcfg = getattr(prov, "provider_config", None) or getattr(
                        prov, "config", None
                    )
                    if isinstance(pcfg, dict):
                        base_url = str(pcfg.get("base_url", "") or "")

                models = None
                gm = getattr(mgr, "get_models", None)
                if callable(gm):
                    try:
                        models = gm(pid_str)
                    except Exception:
                        models = None
                if not isinstance(models, dict):
                    models = getattr(prov, "models", None) or {}
                llm_models = models.get("llm") if isinstance(models, dict) else None
                if not isinstance(llm_models, dict):
                    continue
                for mid, entry in llm_models.items():
                    mname = (
                        str(entry.get("model_name") or mid)
                        if isinstance(entry, dict)
                        else str(mid)
                    )
                    matched, reason = describe_target_match(
                        mname, pname, base_url, self.settings
                    )
                    out.append(
                        {
                            "provider_id": pid_str,
                            "provider_name": pname,
                            "model_id": str(mid),
                            "model_name": mname,
                            "base_url": normalize_base_url(base_url),
                            "matched": bool(self.settings.enabled and matched),
                            "would_match": matched,
                            "reason": reason,
                        }
                    )
        except Exception as exc:
            logger.debug("[magpie-acp-cache] model scan skipped: %s", exc)
        out.sort(key=lambda item: (not item["would_match"], item["provider_name"], item["model_name"]))
        return out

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

    @register.api(method="GET", path="/avatar", auth=True)
    async def api_avatar(self):
        from fastapi import HTTPException
        from fastapi.responses import Response

        icon_path = Path(__file__).resolve().parent / "icon.png"
        if not icon_path.is_file():
            raise HTTPException(status_code=404, detail="avatar not found")
        return Response(
            content=icon_path.read_bytes(),
            media_type="image/png",
            headers={"Cache-Control": "public, max-age=86400"},
        )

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
            "matched_models": self._inspect_configured_models(),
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
        cleared = self.ledger.invalidate_session(sid, reason="manual_reset")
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

        def _parse_str_list(raw: Any) -> list[str]:
            if isinstance(raw, str):
                return [s.strip() for s in raw.replace("\r", "\n").replace(",", "\n").split("\n") if s.strip()]
            if isinstance(raw, list):
                return [str(s).strip() for s in raw if str(s).strip()]
            return []

        if "enabled" in data:
            sec_gen["enabled"] = bool(data["enabled"])
            changed_sections.add("section_general")
        if "auto_detect" in data:
            sec_gen["auto_detect"] = bool(data["auto_detect"])
            changed_sections.add("section_general")
        for list_key in (
            "model_prefixes",
            "extra_provider_keywords",
            "extra_base_urls",
            "exclude_models",
            "exclude_providers",
        ):
            if list_key in data:
                sec_gen[list_key] = _parse_str_list(data[list_key])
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
        for int_key, allow_zero, lo, hi in (
            ("max_cached_turns", True, 2, 1000),
            ("idle_reset_seconds", True, 0, 86400),
            ("max_ledger_chars", True, 10_000, 5_000_000),
            ("max_media_mb", True, 1, 512),
            ("ksm_delta_max_items", True, 1, 1000),
        ):
            if int_key in data:
                try:
                    val = int(data[int_key])
                except (TypeError, ValueError):
                    return {"ok": False, "error": f"invalid {int_key}"}
                if allow_zero and val <= 0:
                    sec_ledger[int_key] = 0
                else:
                    sec_ledger[int_key] = max(lo, min(hi, val))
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

    # ── Overview Dashboard Widgets ───────────────────────────────────
    # Note: KiraAI's OverviewView resolves widget icons strictly against
    # webui/frontend/src/utils/iconMap.ts (unknown names fall back to Box).
    # Both "TrendCharts" and "Cpu" are registered icons in iconMap.ts.

    @register.widget(
        label={"zh": "ACP 缓存命中率", "en": "ACP Cache Hit Rate"},
        icon="TrendCharts",
        color="green",
        order=65,
        size="small",
    )
    def widget_acp_cache_rate(self) -> str:
        snap = self.ledger.summary()
        if snap["avg_cache_hit_rate"] is not None:
            return f"{snap['avg_cache_hit_rate']:.1f}% · {snap['warm_hits']}/{snap['total_requests']}"
        if snap["total_requests"] > 0:
            return f"{snap['session_reuse_rate']:.1f}% · {snap['warm_hits']}/{snap['total_requests']}"
        return "待命中 · 0 轮"

    @register.widget(
        label={"zh": "ACP 保活 · 档位", "en": "ACP Sessions · Effort"},
        icon="Cpu",
        color="purple",
        order=66,
        size="small",
    )
    def widget_acp_sessions_effort(self) -> str:
        if not self.settings.enabled:
            return "已停用"
        snap = self.ledger.summary()
        return f"{snap['active_sessions']} 活跃 · {self.settings.thinking_effort}"
