"""Append-only ACP session ledger with kira_session_merger (KSM) delta sync.

Why this exists:
    Magpie's local Antigravity CLI bridge (opencode-agy-cli-auth) maintains a
    stateful `agy acp` process per conversation. It reuses that live session
    (and Google's prompt cache) only when:
      1. The system prompt is unchanged;
      2. messages[0] is unchanged (same conversationKey);
      3. messages[0..N-1] matches the bridge's expectedMessages.

    In KiraAI, four normal behaviors break those invariants on every turn:
      - 1-by-1 sliding window eviction (shifts messages[0] every turn);
      - Non-persisted <system_reminder> blocks dropped on the next turn;
      - MessageDeliveryService.add_message_ids() mutating assistant <msg> tags;
      - kira_session_merger adding [source:...] tags and interleaving messages
        from other groups/DMs into the middle of the history array.

    This ledger preserves a strictly append-only message history per session
    while syncing unseen KSM cross-session/peek messages and newly assigned
    bot message_ids as compact deltas on the latest user turn.
"""

from __future__ import annotations

import copy
import hashlib
import json
import re
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any

from .matcher import PluginSettings

# Matches KSM / ADS / reboot summary header injected after hard reset.
KSM_SUMMARY_MARKER = "[前情摘要|系统注入]"

_SYSTEM_REMINDER_RE = re.compile(
    r"<system[_-]reminder(?:\s[^>]*)?>[\s\S]*?</system[_-]reminder\s*>",
    re.IGNORECASE,
)
_MSG_ID_ATTR_RE = re.compile(
    r'(<msg\b[^>]*?)\s+message_id=(?:"[^"]*"|\'[^\']*\')([^>]*>)',
    re.IGNORECASE,
)
_MSG_ID_EXTRACT_RE = re.compile(
    r'<msg\b[^>]*?\s+message_id=(?:"([^"]+)"|\'([^\']+)\')',
    re.IGNORECASE,
)
_SOURCE_PREFIX_RE = re.compile(
    r"^(?:\[(?:source|source_sid|session|msg_type|gm|dm|group_name|user_nickname|chat_type|title)\s*:[^\]]*\]\s*)+",
    re.IGNORECASE,
)
_CONTEXT_SYNC_BLOCK_RE = re.compile(
    r"\n?<context_sync>[\s\S]*?</context_sync>\s*",
    re.IGNORECASE,
)


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8", errors="ignore")).hexdigest()


def _extract_plain_text(content: Any) -> str:
    """Extract concatenated text from string or multimodal list content."""
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts: list[str] = []
        for item in content:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, dict):
                t = item.get("type")
                if t in ("text", "input_text") and isinstance(item.get("text"), str):
                    parts.append(item["text"])
        return "\n".join(parts)
    return str(content)


def _extract_media_hashes(content: Any) -> list[str]:
    """Return stable hashes for non-text media parts in a message."""
    if not isinstance(content, list):
        return []
    hashes: list[str] = []
    for item in content:
        if not isinstance(item, dict):
            continue
        t = item.get("type")
        if t == "image_url":
            url_obj = item.get("image_url")
            url = url_obj.get("url") if isinstance(url_obj, dict) else str(url_obj or "")
            if url:
                hashes.append("img:" + _sha256(str(url))[:16])
        elif t == "image":
            src = item.get("source") or {}
            data = src.get("data") or src.get("url") or ""
            if data:
                hashes.append("img:" + _sha256(str(data))[:16])
        elif t == "kira_image_ref":
            path = str(item.get("path") or "")
            if path:
                hashes.append("ref:" + path)
    return hashes


def _estimate_message_sizes(msg: dict[str, Any]) -> tuple[int, int]:
    """Return (text_chars, media_bytes) for one resolved message dict."""
    content = msg.get("content")
    text_chars = 0
    media_bytes = 0
    if isinstance(content, str):
        text_chars += len(content)
    elif isinstance(content, list):
        for item in content:
            if isinstance(item, str):
                text_chars += len(item)
            elif isinstance(item, dict):
                t = item.get("type")
                if t in ("text", "input_text"):
                    text_chars += len(str(item.get("text") or ""))
                elif t == "image_url":
                    url_obj = item.get("image_url")
                    url = url_obj.get("url") if isinstance(url_obj, dict) else str(url_obj or "")
                    media_bytes += len(str(url))
                elif t == "image":
                    src = item.get("source") or {}
                    media_bytes += len(str(src.get("data") or ""))
    for tc in msg.get("tool_calls") or []:
        if isinstance(tc, dict):
            fn = tc.get("function") or {}
            text_chars += len(str(fn.get("name") or "")) + len(str(fn.get("arguments") or ""))
    return text_chars, media_bytes


def normalize_text_for_fp(text: str) -> str:
    """Strip transient wrappers and post-send attributes so identical messages match."""
    cleaned = _SYSTEM_REMINDER_RE.sub("", text or "")
    cleaned = _CONTEXT_SYNC_BLOCK_RE.sub("", cleaned)
    cleaned = _MSG_ID_ATTR_RE.sub(r"\1\2", cleaned)
    cleaned = _SOURCE_PREFIX_RE.sub("", cleaned.strip())
    # Normalize inter-tag XML whitespace changed by ElementTree.tostring in add_message_ids().
    cleaned = re.sub(r">\s+<", "><", cleaned)
    # Collapse whitespace runs so minor formatting differences do not cause false deltas.
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned


def _canonical_tool_args(raw_args: Any) -> str:
    """Normalize JSON spacing/key order in tool_call arguments for stable fingerprints."""
    if isinstance(raw_args, dict):
        return json.dumps(raw_args, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    text = str(raw_args or "").strip()
    if not text:
        return ""
    try:
        parsed = json.loads(text)
        return json.dumps(parsed, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    except (ValueError, TypeError):
        return text


def message_fingerprint(msg: dict[str, Any]) -> str:
    """Compute a stable fingerprint for a conversation message."""
    role = str(msg.get("role") or "")
    norm_text = normalize_text_for_fp(_extract_plain_text(msg.get("content")))
    media = _extract_media_hashes(msg.get("content"))

    tool_sig: list[str] = []
    for tc in msg.get("tool_calls") or []:
        if isinstance(tc, dict):
            fn = tc.get("function") or {}
            tool_sig.append(f"{fn.get('name', '')}:{_canonical_tool_args(fn.get('arguments', ''))}")

    payload = json.dumps(
        {
            "r": role,
            "t": norm_text,
            "m": media,
            "tc": tool_sig,
            "tid": str(msg.get("tool_call_id") or "") if role == "tool" else "",
        },
        ensure_ascii=False,
        sort_keys=True,
    )
    return _sha256(payload)[:24]


def extract_reply_message_ids(msg: dict[str, Any]) -> list[str]:
    """Extract message_id attribute values injected by MessageDeliveryService.add_message_ids."""
    text = _extract_plain_text(msg.get("content"))
    if "message_id=" not in text:
        return []
    out: list[str] = []
    for m in _MSG_ID_EXTRACT_RE.finditer(text):
        val = m.group(1) or m.group(2)
        if val and val not in out:
            out.append(val)
    return out


def is_summary_message(msg: dict[str, Any]) -> bool:
    """Return True if msg is a KSM / ADS / reboot_plugin [前情摘要|系统注入] summary."""
    if msg.get("role") != "user":
        return False
    text = _extract_plain_text(msg.get("content")).lstrip()
    if not text:
        return False
    stripped = _SOURCE_PREFIX_RE.sub("", text).lstrip()
    return stripped.startswith(KSM_SUMMARY_MARKER)


def extract_ksm_summary_fp(messages: list[dict[str, Any]]) -> str:
    """Return fingerprint of any KSM/ADS/reboot summary message present in history."""
    summaries: list[str] = []
    for msg in messages:
        if is_summary_message(msg):
            text = _extract_plain_text(msg.get("content")).lstrip()
            summaries.append(_SOURCE_PREFIX_RE.sub("", text).lstrip())
    if not summaries:
        return ""
    return _sha256("\n---\n".join(summaries))[:24]


def split_system_and_conv(
    messages: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Split leading system messages from conversation messages."""
    system_msgs: list[dict[str, Any]] = []
    conv_msgs: list[dict[str, Any]] = []
    in_leading_system = True
    for msg in messages:
        role = msg.get("role")
        if in_leading_system and role == "system":
            system_msgs.append(msg)
        else:
            in_leading_system = False
            conv_msgs.append(msg)
    return system_msgs, conv_msgs


def system_fingerprint(system_msgs: list[dict[str, Any]]) -> str:
    """Hash normalized system prompt messages."""
    joined = "\n\n".join(_extract_plain_text(m.get("content")) for m in system_msgs)
    return _sha256(joined)


def _shallow_clone_msg(msg: dict[str, Any]) -> dict[str, Any]:
    """Fast copy of a message dict without recursively duplicating large media strings."""
    out = dict(msg)
    content = out.get("content")
    if isinstance(content, list):
        out["content"] = [dict(p) if isinstance(p, dict) else p for p in content]
    tool_calls = out.get("tool_calls")
    if isinstance(tool_calls, list):
        out["tool_calls"] = [copy.deepcopy(tc) for tc in tool_calls]
    return out


def append_text_to_user_message(msg: dict[str, Any], extra_text: str) -> dict[str, Any]:
    """Return a copy of a user message with extra_text appended cleanly."""
    if not extra_text:
        return _shallow_clone_msg(msg)
    cloned = _shallow_clone_msg(msg)
    content = cloned.get("content")
    if isinstance(content, str):
        cloned["content"] = f"{content}\n\n{extra_text}" if content else extra_text
    elif isinstance(content, list):
        content.append({"type": "text", "text": "\n\n" + extra_text})
    elif content is None:
        cloned["content"] = extra_text
    else:
        cloned["content"] = f"{content}\n\n{extra_text}"
    return cloned


def format_delta_line(msg: dict[str, Any], max_chars: int = 0) -> str:
    """Format an unseen cross-session / peek / proactive message without silent loss."""
    role = str(msg.get("role") or "user")
    text = _extract_plain_text(msg.get("content")).strip()
    text = _SYSTEM_REMINDER_RE.sub("", text).strip()
    if not text:
        media = _extract_media_hashes(msg.get("content"))
        if media:
            text = f"[{len(media)} image(s)]"
        else:
            return ""
    if max_chars > 0 and len(text) > max_chars:
        text = text[:max_chars] + "...(truncated)"
    label = "assistant" if role == "assistant" else "user"
    return f"- ({label}) {text}"


_CONTEXT_OVERFLOW_PATTERNS: tuple[str, ...] = (
    "context length",
    "context_length",
    "context window",
    "maximum context",
    "prompt is too long",
    "too many tokens",
    "token limit",
    "exceeds the maximum",
    "max_tokens_exceeded",
    "input is too long",
    "request too large",
    "payload too large",
    "entity too large",
    "http 413",
    "status code: 413",
    "error code: 413",
)


def is_context_overflow_error(exc_or_msg: BaseException | str | None) -> bool:
    """Return True when an upstream failure indicates context/payload overflow."""
    if exc_or_msg is None:
        return False
    for obj in (exc_or_msg, getattr(exc_or_msg, "__cause__", None)):
        if obj is not None and getattr(obj, "status_code", None) == 413:
            return True
    text = str(exc_or_msg).lower()
    if not text:
        return False
    return any(pat in text for pat in _CONTEXT_OVERFLOW_PATTERNS)


@dataclass
class LedgerEntry:
    """Persistent in-memory state of one active ACP conversation ledger."""

    key: tuple[str, str, str]
    sid: str
    system_hash: str
    messages: list[dict[str, Any]] = field(default_factory=list)
    seen_fps: set[str] = field(default_factory=set)
    seen_order: deque[str] = field(default_factory=lambda: deque(maxlen=4000))
    last_summary_fp: str = ""
    turn_count: int = 0
    total_chars: int = 0
    media_bytes: int = 0
    created_at: float = field(default_factory=time.monotonic)
    last_used_at: float = field(default_factory=time.monotonic)
    active_turn_id: str | None = None
    last_raw_len: int = 0
    pending_tool_assistant: dict[str, Any] | None = None
    last_raw_assistant_fp: str = ""
    last_synced_msg_ids: set[str] = field(default_factory=set)
    consecutive_sys_changes: int = 0
    warned_sys_change: bool = False
    dirty: bool = False
    dirty_reason: str = ""

    def remember_fp(self, fp: str) -> None:
        if not fp or fp in self.seen_fps:
            return
        if len(self.seen_order) == self.seen_order.maxlen:
            evicted = self.seen_order.popleft()
            self.seen_fps.discard(evicted)
        self.seen_order.append(fp)
        self.seen_fps.add(fp)

    def append_wire_message(self, msg: dict[str, Any]) -> None:
        copied = _shallow_clone_msg(msg)
        self.messages.append(copied)
        tc, mb = _estimate_message_sizes(copied)
        self.total_chars += tc
        self.media_bytes += mb
        self.remember_fp(message_fingerprint(copied))


@dataclass
class TurnPlan:
    """Prepared outbound messages plus state needed to commit upon LLM success."""

    key: tuple[str, str, str]
    sid: str
    turn_id: str
    mode: str  # "cold_start" | "warm_hit" | "continuation"
    reset_reason: str
    system_hash: str
    summary_fp: str
    wire_messages: list[dict[str, Any]]
    seed_conv: list[dict[str, Any]] | None = None
    appended_conv: list[dict[str, Any]] = field(default_factory=list)
    raw_conv_len: int = 0
    delta_count: int = 0
    synced_msg_ids: list[str] = field(default_factory=list)
    extra_seen_fps: list[str] = field(default_factory=list)
    warn_dynamic_system: bool = False


# Hard cap on concurrent in-memory session ledgers to prevent unbounded RAM growth.
MAX_ACTIVE_LEDGERS = 64


class ACPSessionLedger:
    """Manages append-only ACP session ledgers across all KiraAI sessions."""

    def __init__(self) -> None:
        self._entries: dict[tuple[str, str, str], LedgerEntry] = {}
        self._recent_events: deque[dict[str, Any]] = deque(maxlen=30)
        self.stats: dict[str, Any] = {
            "total_requests": 0,
            "warm_hits": 0,
            "continuations": 0,
            "cold_starts": 0,
            "resets_by_reason": {},
            "ksm_deltas_synced": 0,
            "msg_id_syncs": 0,
            "usage_cache_read_total": 0,
            "usage_input_total": 0,
            "usage_samples": 0,
            "last_cache_hit_rate": None,
        }

    def _bump_reset(self, reason: str) -> None:
        counts = self.stats["resets_by_reason"]
        counts[reason] = counts.get(reason, 0) + 1

    def _evict_stale(
        self,
        now: float,
        idle_reset_seconds: int,
        protect_key: tuple[str, str, str] | None = None,
    ) -> None:
        """Lazily prune long-idle or excess ledgers so memory stays bounded."""
        if not self._entries:
            return
        ttl = max(idle_reset_seconds * 2, 1800) if idle_reset_seconds > 0 else 21_600
        if len(self._entries) > 16:
            expired = [
                k
                for k, v in self._entries.items()
                if k != protect_key and (now - v.last_used_at) > ttl
            ]
            for k in expired:
                self._entries.pop(k, None)
        while len(self._entries) >= MAX_ACTIVE_LEDGERS:
            victims = [
                (v.last_used_at, k)
                for k, v in self._entries.items()
                if k != protect_key
            ]
            if not victims:
                break
            victims.sort()
            self._entries.pop(victims[0][1], None)

    def invalidate_session(self, sid: str) -> int:
        """Remove all ledger entries for a given session ID."""
        if not sid:
            return 0
        to_delete = [k for k, v in self._entries.items() if v.sid == sid]
        for k in to_delete:
            self._entries.pop(k, None)
        return len(to_delete)

    def clear_all(self) -> int:
        count = len(self._entries)
        self._entries.clear()
        return count

    def record_usage(self, input_tokens: int | None, cached_tokens: int | None) -> None:
        if input_tokens is None or input_tokens <= 0:
            return
        cached = max(0, int(cached_tokens or 0))
        self.stats["usage_input_total"] += int(input_tokens)
        self.stats["usage_cache_read_total"] += cached
        self.stats["usage_samples"] += 1
        self.stats["last_cache_hit_rate"] = round(cached / input_tokens * 100.0, 1)

    def record_event(
        self,
        *,
        sid: str,
        mode: str,
        reason: str = "",
        effort: str = "default",
        model: str = "",
        wire_msgs: int = 0,
        ksm_deltas: int = 0,
        msg_ids: int = 0,
        input_tokens: int | None = None,
        cached_tokens: int | None = None,
        output_tokens: int | None = None,
        status: str = "ok",
    ) -> None:
        hit_rate = None
        if input_tokens and input_tokens > 0 and cached_tokens is not None:
            hit_rate = round(max(0, int(cached_tokens)) / int(input_tokens) * 100.0, 1)
        self._recent_events.appendleft(
            {
                "ts": int(time.time()),
                "sid": sid,
                "mode": mode,
                "reason": reason,
                "effort": effort or "default",
                "model": model,
                "wire_msgs": wire_msgs,
                "ksm_deltas": ksm_deltas,
                "msg_ids": msg_ids,
                "input_tokens": input_tokens,
                "cached_tokens": cached_tokens,
                "output_tokens": output_tokens,
                "hit_rate": hit_rate,
                "status": status,
            }
        )

    def list_sessions(self, now: float | None = None) -> list[dict[str, Any]]:
        ts = time.monotonic() if now is None else now
        out: list[dict[str, Any]] = []
        for entry in sorted(
            self._entries.values(), key=lambda e: e.last_used_at, reverse=True
        ):
            out.append(
                {
                    "sid": entry.sid,
                    "provider": entry.key[1],
                    "base_url": entry.key[2],
                    "turn_count": entry.turn_count,
                    "wire_msgs": len(entry.messages),
                    "total_chars": entry.total_chars,
                    "media_kb": round(entry.media_bytes / 1024.0, 1),
                    "idle_seconds": max(0, int(ts - entry.last_used_at)),
                    "has_ksm_summary": bool(entry.last_summary_fp),
                    "dirty": entry.dirty,
                }
            )
        return out

    def recent_events(self) -> list[dict[str, Any]]:
        return list(self._recent_events)

    def prepare(
        self,
        *,
        key: tuple[str, str, str],
        sid: str,
        turn_id: str,
        resolved_messages: list[dict[str, Any]],
        settings: PluginSettings,
        now: float | None = None,
    ) -> TurnPlan:
        """Build append-only wire_messages without mutating caller's messages."""
        ts = time.monotonic() if now is None else now
        self._evict_stale(ts, settings.idle_reset_seconds, protect_key=key)
        self.stats["total_requests"] += 1

        system_msgs, conv_msgs = split_system_and_conv(resolved_messages)
        sys_hash = system_fingerprint(system_msgs)
        summary_fp = extract_ksm_summary_fp(conv_msgs[:-1] if conv_msgs else [])

        entry = self._entries.get(key)

        # Case 1: Multi-step continuation within the SAME IM turn (tool_use -> tool_result
        # or midflight_message_plugin steering / final_step_hint).
        if (
            entry is not None
            and not entry.dirty
            and entry.active_turn_id == turn_id
            and entry.system_hash == sys_hash
            and len(conv_msgs) >= entry.last_raw_len
        ):
            tail = [_shallow_clone_msg(m) for m in conv_msgs[entry.last_raw_len :]]
            if entry.pending_tool_assistant is not None:
                has_followup = any(
                    m.get("role") in ("tool", "user") for m in tail[1:]
                )
                if tail and tail[0].get("role") == "assistant" and has_followup:
                    # Restore unmutated raw assistant text while preserving BaseAgentExecutor's
                    # filtered answered tool_calls.
                    tail[0]["content"] = entry.pending_tool_assistant.get("content", "")
                else:
                    # Unexpected shape (e.g. tool execution aborted with 0 results); fall back cleanly.
                    return self._make_cold_plan(
                        key, sid, turn_id, system_msgs, conv_msgs, sys_hash, summary_fp, "step_shape_mismatch"
                    )
            elif not tail:
                return self._make_cold_plan(
                    key, sid, turn_id, system_msgs, conv_msgs, sys_hash, summary_fp, "step_shape_mismatch"
                )

            wire_conv = [_shallow_clone_msg(m) for m in entry.messages] + tail
            self.stats["continuations"] += 1
            return TurnPlan(
                key=key,
                sid=sid,
                turn_id=turn_id,
                mode="continuation",
                reset_reason="",
                system_hash=sys_hash,
                summary_fp=summary_fp,
                wire_messages=[_shallow_clone_msg(m) for m in system_msgs] + wire_conv,
                appended_conv=tail,
                raw_conv_len=len(conv_msgs),
                extra_seen_fps=[message_fingerprint(m) for m in tail],
            )

        # Case 2: New turn (Step 1). Check whether existing ledger can be reused.
        reset_reason = self._check_reset_reason(
            entry=entry,
            sys_hash=sys_hash,
            summary_fp=summary_fp,
            conv_msgs=conv_msgs,
            settings=settings,
            now=ts,
        )
        if reset_reason:
            warn_sys = False
            if reset_reason == "system_changed" and entry is not None:
                entry.consecutive_sys_changes += 1
                if entry.consecutive_sys_changes >= 2 and not entry.warned_sys_change:
                    entry.warned_sys_change = True
                    warn_sys = True
            plan = self._make_cold_plan(
                key, sid, turn_id, system_msgs, conv_msgs, sys_hash, summary_fp, reset_reason
            )
            plan.warn_dynamic_system = warn_sys
            return plan

        assert entry is not None
        incoming_history = conv_msgs[:-1]
        current_user_msg = conv_msgs[-1]
        current_user_fp = message_fingerprint(current_user_msg)

        delta_lines: list[str] = []
        extra_seen_fps: list[str] = [current_user_fp]
        synced_msg_ids: list[str] = []

        # Sync newly assigned message_ids from our immediately preceding assistant reply.
        if settings.sync_reply_message_ids and entry.last_raw_assistant_fp:
            for msg in reversed(incoming_history):
                if msg.get("role") != "assistant":
                    continue
                if message_fingerprint(msg) == entry.last_raw_assistant_fp:
                    ids = extract_reply_message_ids(msg)
                    new_ids = [i for i in ids if i not in entry.last_synced_msg_ids]
                    if new_ids:
                        synced_msg_ids = new_ids
                    break

        # Extract unseen KSM cross-session / peek / proactive messages without mutating history.
        if settings.ksm_delta_sync and incoming_history:
            unseen_candidates: list[tuple[str, str]] = []
            for msg in incoming_history:
                role = msg.get("role")
                if role not in ("user", "assistant"):
                    continue
                fp = message_fingerprint(msg)
                if fp in entry.seen_fps:
                    continue
                # Avoid duplicating the exact current user message if already echoed.
                if fp == current_user_fp:
                    continue
                # When reset_on_ksm_summary is off (default), our warm ledger already
                # retains the verbatim pre-summary history, so skip re-injecting KSM/ADS's
                # compressed [前情摘要|系统注入] summary as a redundant delta.
                if not settings.reset_on_ksm_summary and is_summary_message(msg):
                    extra_seen_fps.append(fp)
                    continue
                line = format_delta_line(msg)
                if line:
                    unseen_candidates.append((fp, line))
                else:
                    extra_seen_fps.append(fp)

            if unseen_candidates:
                # Mark all unseen messages as seen even if capped, so older overflow never replays.
                for fp, _ in unseen_candidates:
                    extra_seen_fps.append(fp)
                limit = settings.ksm_delta_max_items
                kept = unseen_candidates[-limit:] if limit > 0 else unseen_candidates
                delta_lines = [line for _, line in kept]

        sync_parts: list[str] = []
        if synced_msg_ids:
            sync_parts.append(
                f"Previous reply delivered with message_id(s): {', '.join(synced_msg_ids)}"
            )
        if delta_lines:
            sync_parts.append(
                "Recent updates from other merged sessions / background context (since last turn):\n"
                + "\n".join(delta_lines)
            )

        if sync_parts:
            sync_block = "<context_sync>\n" + "\n".join(sync_parts) + "\n</context_sync>"
            outbound_user_msg = append_text_to_user_message(current_user_msg, sync_block)
        else:
            outbound_user_msg = _shallow_clone_msg(current_user_msg)

        wire_conv = [_shallow_clone_msg(m) for m in entry.messages] + [outbound_user_msg]
        self.stats["warm_hits"] += 1
        if delta_lines:
            self.stats["ksm_deltas_synced"] += len(delta_lines)
        if synced_msg_ids:
            self.stats["msg_id_syncs"] += 1

        return TurnPlan(
            key=key,
            sid=sid,
            turn_id=turn_id,
            mode="warm_hit",
            reset_reason="",
            system_hash=sys_hash,
            summary_fp=summary_fp,
            wire_messages=[_shallow_clone_msg(m) for m in system_msgs] + wire_conv,
            appended_conv=[outbound_user_msg],
            raw_conv_len=len(conv_msgs),
            delta_count=len(delta_lines),
            synced_msg_ids=synced_msg_ids,
            extra_seen_fps=extra_seen_fps,
        )

    def _check_reset_reason(
        self,
        *,
        entry: LedgerEntry | None,
        sys_hash: str,
        summary_fp: str,
        conv_msgs: list[dict[str, Any]],
        settings: PluginSettings,
        now: float,
    ) -> str:
        if entry is None:
            return "initial"
        if not conv_msgs or conv_msgs[-1].get("role") != "user":
            return "non_user_tail"
        if entry.dirty:
            return entry.dirty_reason or "previous_error"
        if entry.pending_tool_assistant is not None:
            return "incomplete_tool_turn"
        if entry.system_hash != sys_hash:
            return "system_changed"
        if entry.turn_count > 0:
            if len(conv_msgs) <= 1:
                return "session_cleared"
            # Detect full context reset (e.g. reboot_plugin memory_only mode or ADS
            # full clear with keep_turns=0) where only [前情摘要] remains in history
            # and zero non-summary turns survive, while preserving warm cache during
            # KSM/ADS background progressive compaction that retains recent turns.
            if not any(not is_summary_message(m) for m in conv_msgs[:-1]):
                return "session_cleared"
        if (
            settings.reset_on_ksm_summary
            and summary_fp
            and summary_fp != entry.last_summary_fp
        ):
            return "ksm_summary_reset"
        if (
            settings.idle_reset_seconds > 0
            and (now - entry.last_used_at) > settings.idle_reset_seconds
        ):
            return "idle_expired"
        if settings.max_cached_turns > 0 and entry.turn_count >= settings.max_cached_turns:
            return "max_turns"
        if settings.max_ledger_chars > 0 and entry.total_chars >= settings.max_ledger_chars:
            return "max_chars"
        if settings.max_media_bytes > 0 and entry.media_bytes >= settings.max_media_bytes:
            return "max_media"
        return ""

    def _make_cold_plan(
        self,
        key: tuple[str, str, str],
        sid: str,
        turn_id: str,
        system_msgs: list[dict[str, Any]],
        conv_msgs: list[dict[str, Any]],
        sys_hash: str,
        summary_fp: str,
        reason: str,
    ) -> TurnPlan:
        self.stats["cold_starts"] += 1
        self._bump_reset(reason)
        seed = [_shallow_clone_msg(m) for m in conv_msgs]
        raw_fps = [message_fingerprint(m) for m in seed]
        return TurnPlan(
            key=key,
            sid=sid,
            turn_id=turn_id,
            mode="cold_start",
            reset_reason=reason,
            system_hash=sys_hash,
            summary_fp=summary_fp,
            wire_messages=[_shallow_clone_msg(m) for m in system_msgs] + seed,
            seed_conv=seed,
            raw_conv_len=len(conv_msgs),
            extra_seen_fps=raw_fps,
        )

    def commit(
        self,
        plan: TurnPlan,
        *,
        assistant_text: str,
        tool_calls: list[dict[str, Any]] | None = None,
        now: float | None = None,
    ) -> None:
        """Commit a completed LLM step into the ledger after upstream succeeds."""
        ts = time.monotonic() if now is None else now
        has_tools = bool(tool_calls)
        if not has_tools and not (assistant_text or "").strip():
            # Avoid committing an empty assistant reply that Anthropic converters
            # would drop, which would collapse adjacent user turns and break cache.
            self.abort(plan)
            return

        if plan.mode == "cold_start":
            prev_entry = self._entries.get(plan.key)
            entry = LedgerEntry(
                key=plan.key,
                sid=plan.sid,
                system_hash=plan.system_hash,
                last_summary_fp=plan.summary_fp,
                turn_count=1,
                created_at=ts,
                last_used_at=ts,
                consecutive_sys_changes=(
                    prev_entry.consecutive_sys_changes
                    if prev_entry is not None and plan.reset_reason == "system_changed"
                    else 0
                ),
                warned_sys_change=(
                    prev_entry.warned_sys_change
                    if prev_entry is not None and plan.reset_reason == "system_changed"
                    else False
                ),
            )
            for msg in plan.seed_conv or []:
                entry.append_wire_message(msg)
            self._entries[plan.key] = entry
        else:
            entry = self._entries.get(plan.key)
            if entry is None:
                return
            entry.consecutive_sys_changes = 0
            for msg in plan.appended_conv:
                entry.append_wire_message(msg)
            if plan.mode == "warm_hit":
                entry.turn_count += 1
            if plan.summary_fp:
                entry.last_summary_fp = plan.summary_fp

        for fp in plan.extra_seen_fps:
            entry.remember_fp(fp)
        for mid in plan.synced_msg_ids:
            entry.last_synced_msg_ids.add(mid)

        entry.dirty = False
        entry.dirty_reason = ""
        entry.last_used_at = ts
        entry.active_turn_id = plan.turn_id

        if has_tools:
            # Defer appending assistant+tool_calls until Step N+1 arrives with
            # BaseAgentExecutor's answered tool_calls + tool_results.
            entry.pending_tool_assistant = {
                "role": "assistant",
                "content": assistant_text or "",
                "tool_calls": copy.deepcopy(tool_calls),
            }
            entry.last_raw_len = plan.raw_conv_len
            entry.last_raw_assistant_fp = ""
        else:
            entry.pending_tool_assistant = None
            raw_asst = {"role": "assistant", "content": assistant_text or ""}
            entry.append_wire_message(raw_asst)
            entry.last_raw_assistant_fp = message_fingerprint(raw_asst)
            # BaseAgentExecutor appends this 1 assistant message before any midflight
            # steered user message on the same turn.
            entry.last_raw_len = plan.raw_conv_len + 1

    def abort(
        self, plan: TurnPlan, exc: BaseException | str | None = None
    ) -> None:
        """Handle an upstream error/cancellation without corrupting ledger history.

        - Continuation failures always mark the entry dirty because the tool loop
          was interrupted mid-turn.
        - Warm-hit failures mark the entry dirty ONLY on real context-length or
          payload-too-large errors (automatic self-healing when artificial caps
          are disabled); transient network/429/5xx errors keep the warm prefix
          intact so immediate retries still hit cache.
        """
        entry = self._entries.get(plan.key)
        if entry is None:
            return
        overflow = is_context_overflow_error(exc)
        if plan.mode == "continuation":
            entry.dirty = True
            entry.dirty_reason = "context_overflow" if overflow else "previous_error"
            entry.pending_tool_assistant = None
        elif plan.mode == "warm_hit" and overflow:
            entry.dirty = True
            entry.dirty_reason = "context_overflow"
            entry.pending_tool_assistant = None

    def summary(self) -> dict[str, Any]:
        total = self.stats["total_requests"]
        reused = self.stats["warm_hits"] + self.stats["continuations"]
        reuse_rate = round(reused / total * 100.0, 1) if total > 0 else 0.0
        usage_in = self.stats["usage_input_total"]
        usage_cached = self.stats["usage_cache_read_total"]
        avg_cache_rate = round(usage_cached / usage_in * 100.0, 1) if usage_in > 0 else None
        return {
            "active_sessions": len(self._entries),
            "total_requests": total,
            "warm_hits": self.stats["warm_hits"],
            "continuations": self.stats["continuations"],
            "cold_starts": self.stats["cold_starts"],
            "session_reuse_rate": reuse_rate,
            "ksm_deltas_synced": self.stats["ksm_deltas_synced"],
            "msg_id_syncs": self.stats["msg_id_syncs"],
            "resets_by_reason": dict(self.stats["resets_by_reason"]),
            "avg_cache_hit_rate": avg_cache_rate,
            "last_cache_hit_rate": self.stats["last_cache_hit_rate"],
            "usage_samples": self.stats["usage_samples"],
            "usage_input_total": usage_in,
            "usage_cache_read_total": usage_cached,
        }
