"""Auto-detection for Magpie Antigravity ACP models and effort injection."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

DEFAULT_MODEL_PREFIXES: tuple[str, ...] = (
    "agy-cli/",
    "antigravity-acp/",
    "antigravity/",
)

VALID_EFFORTS: tuple[str, ...] = (
    "default",
    "minimal",
    "low",
    "medium",
    "high",
    "xhigh",
)


@dataclass(slots=True)
class PluginSettings:
    """Normalized runtime configuration for kira_magpie_acp_cache."""

    enabled: bool = True
    auto_detect: bool = True
    model_prefixes: tuple[str, ...] = DEFAULT_MODEL_PREFIXES
    extra_provider_keywords: tuple[str, ...] = ()
    extra_base_urls: tuple[str, ...] = ()
    exclude_models: tuple[str, ...] = ()
    exclude_providers: tuple[str, ...] = ()

    thinking_effort: str = "default"
    apply_effort_to_non_im: bool = False

    enable_ledger: bool = True
    max_cached_turns: int = 0
    idle_reset_seconds: int = 0
    max_ledger_chars: int = 0
    max_media_mb: int = 0
    ksm_delta_sync: bool = True
    ksm_delta_max_items: int = 0
    reset_on_ksm_summary: bool = False
    sync_reply_message_ids: bool = True

    fix_anthropic_stream_usage: bool = True
    debug_log: bool = False

    @property
    def max_media_bytes(self) -> int:
        return self.max_media_mb * 1024 * 1024 if self.max_media_mb > 0 else 0

    @classmethod
    def from_raw(cls, raw: dict[str, Any] | None) -> "PluginSettings":
        cfg = raw if isinstance(raw, dict) else {}
        sec_gen = _section(cfg, "section_general")
        sec_think = _section(cfg, "section_thinking")
        sec_ledger = _section(cfg, "section_ledger")
        sec_compat = _section(cfg, "section_compat")

        effort = str(sec_think.get("thinking_effort", "default") or "default").strip().lower()
        if effort not in VALID_EFFORTS:
            effort = "default"

        prefixes = _str_tuple(sec_gen.get("model_prefixes"), DEFAULT_MODEL_PREFIXES)
        if not prefixes:
            prefixes = DEFAULT_MODEL_PREFIXES

        raw_turns = _int(sec_ledger.get("max_cached_turns"), 0)
        raw_idle = _int(sec_ledger.get("idle_reset_seconds"), 0)
        raw_chars = _int(sec_ledger.get("max_ledger_chars"), 0)
        raw_media = _int(sec_ledger.get("max_media_mb"), 0)
        raw_ksm_max = _int(sec_ledger.get("ksm_delta_max_items"), 0)

        return cls(
            enabled=bool(sec_gen.get("enabled", True)),
            auto_detect=bool(sec_gen.get("auto_detect", True)),
            model_prefixes=prefixes,
            extra_provider_keywords=_str_tuple(sec_gen.get("extra_provider_keywords")),
            extra_base_urls=_str_tuple(sec_gen.get("extra_base_urls")),
            exclude_models=_str_tuple(sec_gen.get("exclude_models")),
            exclude_providers=_str_tuple(sec_gen.get("exclude_providers")),
            thinking_effort=effort,
            apply_effort_to_non_im=bool(sec_think.get("apply_effort_to_non_im", False)),
            enable_ledger=bool(sec_ledger.get("enable_ledger", True)),
            max_cached_turns=0 if raw_turns <= 0 else max(2, raw_turns),
            idle_reset_seconds=max(0, raw_idle),
            max_ledger_chars=0 if raw_chars <= 0 else max(10_000, raw_chars),
            max_media_mb=max(0, raw_media),
            ksm_delta_sync=bool(sec_ledger.get("ksm_delta_sync", True)),
            ksm_delta_max_items=max(0, raw_ksm_max),
            reset_on_ksm_summary=bool(sec_ledger.get("reset_on_ksm_summary", False)),
            sync_reply_message_ids=bool(sec_ledger.get("sync_reply_message_ids", True)),
            fix_anthropic_stream_usage=bool(
                sec_compat.get("fix_anthropic_stream_usage", True)
            ),
            debug_log=bool(sec_compat.get("debug_log", False)),
        )


def _section(cfg: dict[str, Any], name: str) -> dict[str, Any]:
    val = cfg.get(name)
    return val if isinstance(val, dict) else cfg


def _int(val: Any, default: int) -> int:
    try:
        return int(val)
    except (TypeError, ValueError):
        return default


def _str_tuple(val: Any, default: tuple[str, ...] = ()) -> tuple[str, ...]:
    if not isinstance(val, (list, tuple)):
        return default
    out = [str(item).strip() for item in val if str(item).strip()]
    return tuple(out)


def unwrap_client_model(client: Any) -> Any:
    """Safely retrieve ModelInfo even when client is wrapped by LLMClientProxy."""
    model = getattr(client, "model", None)
    if model is not None:
        return model
    wrapped = getattr(client, "_wrapped", None)
    if wrapped is not None:
        return getattr(wrapped, "model", None)
    return None


def normalize_base_url(url: str) -> str:
    return (url or "").strip().rstrip("/").lower()


def describe_target_match(
    model_name: str,
    provider_name: str,
    base_url: str,
    settings: PluginSettings,
) -> tuple[bool, str]:
    """Return (matched, reason) for a candidate model/provider pair."""
    model_lower = (model_name or "").strip().lower()
    provider_lower = (provider_name or "").strip().lower()
    norm_url = normalize_base_url(base_url)

    for excl in settings.exclude_models:
        if excl.lower() in model_lower:
            return False, f"excluded_model:{excl}"
    for excl in settings.exclude_providers:
        if excl.lower() in provider_lower:
            return False, f"excluded_provider:{excl}"

    if settings.auto_detect:
        for prefix in settings.model_prefixes:
            if model_lower.startswith(prefix.lower()):
                return True, f"prefix:{prefix}"

    for kw in settings.extra_provider_keywords:
        if kw.lower() in provider_lower:
            return True, f"provider_keyword:{kw}"

    if norm_url:
        for prefix in settings.extra_base_urls:
            norm = normalize_base_url(prefix)
            if norm and norm_url.startswith(norm):
                return True, f"base_url:{prefix}"

    return False, "unmatched"


def is_target_client(client: Any, settings: PluginSettings) -> bool:
    """Determine whether a KiraAI LLMModelClient targets Magpie Antigravity ACP."""
    if not settings.enabled:
        return False

    model = unwrap_client_model(client)
    if model is None:
        return False

    model_name = str(getattr(model, "model_name", "") or "").strip()
    provider_name = str(getattr(model, "provider_name", "") or "").strip()
    provider_cfg = getattr(model, "provider_config", None) or {}
    base_url = provider_cfg.get("base_url", "") if isinstance(provider_cfg, dict) else ""

    matched, _ = describe_target_match(model_name, provider_name, base_url, settings)
    return matched


def resolve_target_effort(settings: PluginSettings, is_im: bool) -> str:
    """Return an explicit effort string, or '' when default should be preserved."""
    effort = settings.thinking_effort
    if not effort or effort == "default" or effort not in VALID_EFFORTS:
        return ""
    if not is_im and not settings.apply_effort_to_non_im:
        return ""
    return effort


def apply_anthropic_effort(body: dict[str, Any], effort: str) -> dict[str, Any]:
    """Apply standard Anthropic + Magpie effort fields non-destructively.

    Uses both X-Magpie-Effort header (read first by Magpie's opencode-agy-cli-auth)
    and standard Anthropic adaptive thinking + output_config.effort (fallback for
    future Magpie versions), while preserving any existing extra_headers / extra_body.
    """
    if not effort or effort == "default":
        return body

    updated = dict(body)
    extra_headers = dict(updated.get("extra_headers") or {})
    extra_headers["X-Magpie-Effort"] = effort
    updated["extra_headers"] = extra_headers

    # Use extra_body for output_config + adaptive thinking so older Anthropic SDK
    # versions never fail client-side kwarg validation on output_config.
    extra_body = dict(updated.get("extra_body") or {})
    top_thinking = updated.get("thinking")
    if isinstance(top_thinking, dict) and top_thinking.get("type") == "disabled":
        updated.pop("thinking", None)
        extra_body["thinking"] = {"type": "adaptive"}
    elif "thinking" not in updated:
        eb_thinking = extra_body.get("thinking")
        if not isinstance(eb_thinking, dict) or eb_thinking.get("type") == "disabled":
            extra_body["thinking"] = {"type": "adaptive"}

    existing_out_cfg = extra_body.get("output_config")
    out_cfg = dict(existing_out_cfg) if isinstance(existing_out_cfg, dict) else {}
    out_cfg["effort"] = effort
    extra_body["output_config"] = out_cfg
    updated["extra_body"] = extra_body
    return updated


def apply_openai_effort(
    kwargs: dict[str, Any],
    effort: str,
    base_extra_body: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Apply standard OpenAI + Magpie effort fields non-destructively."""
    if not effort or effort == "default":
        return kwargs

    updated = dict(kwargs)
    extra_headers = dict(updated.get("extra_headers") or {})
    extra_headers["X-Magpie-Effort"] = effort
    updated["extra_headers"] = extra_headers

    merged_extra: dict[str, Any] = {}
    if isinstance(base_extra_body, dict):
        merged_extra.update(base_extra_body)
    if isinstance(updated.get("extra_body"), dict):
        merged_extra.update(updated["extra_body"])
    merged_extra["reasoning_effort"] = effort
    updated["extra_body"] = merged_extra
    return updated
