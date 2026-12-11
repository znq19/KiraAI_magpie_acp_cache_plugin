"""Idempotent, hot-reload-safe, circuit-broken monkey-patch helpers.

Supports synchronous functions, coroutine functions, and async generator
functions (required for LLMModelClient.chat_stream). Uses private marker
attributes distinct from other KiraAI plugins such as kira_accelerator so
multiple plugins can compose safely in any load order.
"""

from __future__ import annotations

import asyncio
import functools
import inspect
import time
from typing import Any, Callable

from core.plugin import logger

MARK = "__kira_magpie_acp_cache__"
MARK_ORIGINAL = "__kira_magpie_acp_cache_original__"
MARK_OWNER = "__kira_magpie_acp_cache_owner__"

BREAKER_THRESHOLD = 4
BREAKER_BASE_COOLDOWN = 30.0
BREAKER_MAX_COOLDOWN = 300.0


class CircuitBreaker:
    """Half-open circuit breaker that bypasses a failing wrapper automatically."""

    def __init__(
        self,
        name: str,
        threshold: int = BREAKER_THRESHOLD,
        base_cooldown: float = BREAKER_BASE_COOLDOWN,
        max_cooldown: float = BREAKER_MAX_COOLDOWN,
    ) -> None:
        self.name = name
        self.threshold = max(1, int(threshold))
        self.base_cooldown = float(base_cooldown)
        self.max_cooldown = float(max_cooldown)
        self.consecutive_failures = 0
        self.total_failures = 0
        self.total_ok = 0
        self.opened_at: float | None = None
        self.cooldown = self.base_cooldown
        self.last_error: str = ""

    def should_bypass(self) -> bool:
        if self.opened_at is None:
            return False
        if time.monotonic() - self.opened_at >= self.cooldown:
            # Half-open probe: allow one call through.
            return False
        return True

    def record_ok(self) -> None:
        self.total_ok += 1
        self.consecutive_failures = 0
        self.opened_at = None
        self.cooldown = self.base_cooldown

    def reset(self) -> None:
        self.consecutive_failures = 0
        self.opened_at = None
        self.cooldown = self.base_cooldown
        self.last_error = ""

    def record_failure(self, exc: BaseException) -> None:
        self.total_failures += 1
        self.consecutive_failures += 1
        self.last_error = f"{type(exc).__name__}: {exc}"
        if self.consecutive_failures >= self.threshold:
            if self.opened_at is not None:
                self.cooldown = min(self.cooldown * 2.0, self.max_cooldown)
            else:
                self.cooldown = self.base_cooldown
            self.opened_at = time.monotonic()
            logger.warning(
                "[magpie-acp-cache] circuit breaker '%s' opened for %.0fs (%s)",
                self.name,
                self.cooldown,
                self.last_error,
            )

    def snapshot(self) -> dict[str, Any]:
        tripped = self.opened_at is not None and (
            time.monotonic() - self.opened_at < self.cooldown
        )
        return {
            "name": self.name,
            "tripped": tripped,
            "consecutive_failures": self.consecutive_failures,
            "total_failures": self.total_failures,
            "total_ok": self.total_ok,
            "last_error": self.last_error,
        }


def is_own_wrapper(fn: Any) -> bool:
    """Return True only when fn itself was installed by this plugin."""
    target = getattr(fn, "__func__", fn)
    try:
        if not getattr(target, MARK, False):
            return False
        return getattr(target, "__wrapped__", None) is getattr(
            target, MARK_ORIGINAL, None
        )
    except Exception:
        return False


def _mark(wrapper: Callable, original: Callable, owner_token: Any) -> Callable:
    setattr(wrapper, MARK, True)
    setattr(wrapper, MARK_ORIGINAL, original)
    setattr(wrapper, MARK_OWNER, owner_token)
    return wrapper


class PatchHandle:
    """Tracks one installed patch point so terminate() can cleanly restore it."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.owner: Any = None
        self.attr: str = ""
        self.original: Callable | None = None
        self.installed: Callable | None = None
        self.breaker = CircuitBreaker(name)

    @property
    def active(self) -> bool:
        return self.installed is not None and (
            self.owner is None
            or getattr(self.owner, self.attr, None) is self.installed
        )

    def uninstall(self) -> bool:
        if self.owner is None or self.installed is None:
            return False
        current = getattr(self.owner, self.attr, None)
        if current is not self.installed:
            # Another plugin wrapped on top of us; do not clobber their wrapper.
            # Because our wrapper checks plugin._terminated, it becomes a zero-cost passthrough.
            logger.info(
                "[magpie-acp-cache] patch '%s' wrapped by another plugin; leaving passthrough intact",
                self.name,
            )
            return False
        setattr(self.owner, self.attr, self.original)
        self.installed = None
        return True


def install_patch(
    name: str,
    owner: Any,
    attr: str,
    factory: Callable[[Callable, CircuitBreaker], Callable],
    owner_token: Any,
) -> PatchHandle | None:
    """Install a reversible, hot-reload-safe wrapper on owner.attr."""
    original = getattr(owner, attr, None)
    if original is None:
        logger.warning(
            "[magpie-acp-cache] patch target %s.%s not found; skipping",
            getattr(owner, "__name__", owner),
            attr,
        )
        return None

    handle = PatchHandle(name)

    if is_own_wrapper(original):
        same_owner = getattr(original, MARK_OWNER, None) is owner_token
        if same_owner:
            handle.owner = owner
            handle.attr = attr
            handle.installed = original
            handle.original = getattr(original, MARK_ORIGINAL, None)
            return handle
        # Hot-reload: unwrap stale instance wrapper before installing fresh one.
        prev = getattr(original, MARK_ORIGINAL, None)
        if prev is not None:
            setattr(owner, attr, prev)
            original = prev

    impl = factory(original, handle.breaker)

    if inspect.isasyncgenfunction(original):

        @functools.wraps(original)
        async def agen_wrapper(*args: Any, **kwargs: Any):
            async for item in impl(*args, **kwargs):
                yield item

        wrapper = _mark(agen_wrapper, original, owner_token)
    elif asyncio.iscoroutinefunction(original):

        @functools.wraps(original)
        async def async_wrapper(*args: Any, **kwargs: Any):
            return await impl(*args, **kwargs)

        wrapper = _mark(async_wrapper, original, owner_token)
    else:

        @functools.wraps(original)
        def sync_wrapper(*args: Any, **kwargs: Any):
            return impl(*args, **kwargs)

        wrapper = _mark(sync_wrapper, original, owner_token)

    setattr(owner, attr, wrapper)
    handle.owner = owner
    handle.attr = attr
    handle.original = original
    handle.installed = wrapper
    return handle


class PatchRegistry:
    """Manages all active PatchHandle instances for one plugin instance."""

    def __init__(self) -> None:
        self._handles: list[PatchHandle] = []

    def add(self, handle: PatchHandle | None) -> None:
        if handle is None:
            return
        for idx, existing in enumerate(self._handles):
            if existing.name == handle.name:
                self._handles[idx] = handle
                return
        self._handles.append(handle)

    def uninstall_all(self) -> None:
        for handle in reversed(self._handles):
            try:
                handle.uninstall()
            except Exception as exc:
                logger.warning(
                    "[magpie-acp-cache] failed to restore patch '%s': %s",
                    handle.name,
                    exc,
                )
        self._handles.clear()

    def health(self) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for handle in self._handles:
            snap = handle.breaker.snapshot()
            snap["active"] = handle.active
            out.append(snap)
        return out

    def get_breaker(self, name: str) -> CircuitBreaker | None:
        for handle in self._handles:
            if handle.name == name:
                return handle.breaker
        return None

    def reset_breaker(self, name: str | None = None) -> list[str]:
        reset_names: list[str] = []
        for handle in self._handles:
            if name is None or handle.name == name:
                handle.breaker.reset()
                reset_names.append(handle.name)
        return reset_names
