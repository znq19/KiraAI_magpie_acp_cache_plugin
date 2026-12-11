"""Anthropic SSE usage merger & streaming helpers for Magpie agy-cli.

Fixes KiraAI's AnthropicCompatibleLLMClient.chat_stream ignoring input_tokens
and cache_read_input_tokens reported in SSE `message_delta` events (which is
where Magpie's opencode-agy-cli-auth emits actual ACP token usage).
"""

from __future__ import annotations

from collections.abc import AsyncGenerator
from typing import Any

from core.provider.llm_model import LLMStreamChunk


def merge_anthropic_usage(
    usage: dict[str, Any] | None,
    input_tokens: int | None,
    output_tokens: int | None,
    cached_tokens: int | None,
) -> tuple[int | None, int | None, int | None]:
    """Merge an Anthropic message_start or message_delta usage object."""
    if not isinstance(usage, dict) or not usage:
        return input_tokens, output_tokens, cached_tokens

    raw_in = usage.get("input_tokens")
    raw_create = usage.get("cache_creation_input_tokens")
    raw_read = usage.get("cache_read_input_tokens")

    if any(v is not None for v in (raw_in, raw_create, raw_read)):
        total_in = int(raw_in or 0) + int(raw_create or 0) + int(raw_read or 0)
        # Do not clobber a non-zero input count with a placeholder 0.
        if total_in > 0 or input_tokens is None:
            input_tokens = total_in

    if raw_read is not None:
        cached_val = int(raw_read)
        if cached_val > 0 or cached_tokens is None:
            cached_tokens = cached_val

    if usage.get("output_tokens") is not None:
        out_val = int(usage["output_tokens"])
        if out_val > 0 or output_tokens is None:
            output_tokens = out_val

    return input_tokens, output_tokens, cached_tokens


def finish_reason_from_anthropic(stop_reason: str | None) -> str:
    return {
        "tool_use": "tool_calls",
        "max_tokens": "length",
        "refusal": "content_filter",
    }.get(stop_reason or "", "stop")


async def stream_anthropic_with_merged_usage(
    client_obj: Any,
    body: dict[str, Any],
) -> AsyncGenerator[LLMStreamChunk, None]:
    """Stream Anthropic SSE events via client_obj._build_client(), merging delta usage."""
    from anthropic import AnthropicError
    from core.provider import ProviderAPIError

    input_tokens: int | None = None
    output_tokens: int | None = None
    cached_tokens: int | None = None
    stop_reason: str | None = None
    tool_indices: dict[int, int] = {}

    try:
        async with client_obj._build_client() as sdk_client:
            stream = await sdk_client.messages.create(**body)
            async for sdk_event in stream:
                event = sdk_event.to_dict() if hasattr(sdk_event, "to_dict") else sdk_event
                if not isinstance(event, dict):
                    continue
                event_type = event.get("type")

                if event_type == "message_start":
                    usage = (event.get("message") or {}).get("usage") or {}
                    input_tokens, output_tokens, cached_tokens = merge_anthropic_usage(
                        usage, input_tokens, output_tokens, cached_tokens
                    )
                    continue

                if event_type == "content_block_start":
                    index = event.get("index", 0)
                    block = event.get("content_block") or {}
                    btype = block.get("type")
                    if btype == "text" and block.get("text"):
                        yield LLMStreamChunk(delta_text=block["text"])
                    elif btype == "thinking" and block.get("thinking"):
                        yield LLMStreamChunk(delta_reasoning=block["thinking"])
                    elif btype == "tool_use":
                        tool_index = len(tool_indices)
                        tool_indices[index] = tool_index
                        yield LLMStreamChunk(
                            tool_calls_delta=[
                                {
                                    "index": tool_index,
                                    "id": block.get("id") or "",
                                    "type": "function",
                                    "function": {
                                        "name": block.get("name") or "",
                                        "arguments": "",
                                    },
                                }
                            ]
                        )
                    continue

                if event_type == "content_block_delta":
                    index = event.get("index", 0)
                    delta = event.get("delta") or {}
                    dtype = delta.get("type")
                    if dtype == "text_delta":
                        yield LLMStreamChunk(delta_text=delta.get("text") or "")
                    elif dtype == "thinking_delta":
                        yield LLMStreamChunk(delta_reasoning=delta.get("thinking") or "")
                    elif dtype == "input_json_delta":
                        yield LLMStreamChunk(
                            tool_calls_delta=[
                                {
                                    "index": tool_indices.get(index, index),
                                    "id": "",
                                    "type": "function",
                                    "function": {
                                        "name": "",
                                        "arguments": delta.get("partial_json") or "",
                                    },
                                }
                            ]
                        )
                    continue

                if event_type == "message_delta":
                    stop_reason = (event.get("delta") or {}).get("stop_reason") or stop_reason
                    usage = event.get("usage") or {}
                    input_tokens, output_tokens, cached_tokens = merge_anthropic_usage(
                        usage, input_tokens, output_tokens, cached_tokens
                    )
                    continue

                if event_type == "message_stop":
                    yield LLMStreamChunk(
                        is_final=True,
                        finish_reason=finish_reason_from_anthropic(stop_reason),
                        usage={
                            "input_tokens": input_tokens,
                            "output_tokens": output_tokens,
                            "cached_tokens": cached_tokens,
                        },
                    )
    except AnthropicError as exc:
        raise ProviderAPIError(str(exc)) from exc
