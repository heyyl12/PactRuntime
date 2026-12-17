"""Minimal dual-protocol (OpenAI / Anthropic) LLM client with retries."""
from __future__ import annotations

import asyncio
import json
import os
import time
from typing import Any, Protocol
from urllib.parse import urlparse

from dotenv import find_dotenv, load_dotenv

from .types import LLMResponse, ToolCall


class LLMProvider(Protocol):
    async def complete(
        self,
        system_prompt: str,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
    ) -> LLMResponse: ...


def _clean_env(value: str | None) -> str | None:
    if value is None:
        return None
    return value.strip() or None


def _is_anthropic_base_url(base_url: str | None) -> bool:
    if not base_url:
        return False
    parsed = urlparse(base_url)
    path = (parsed.path or "").lower().rstrip("/")
    return (
        parsed.hostname == "api.anthropic.com"
        or path.endswith("/anthropic")
        or "/anthropic/" in path
    )


def resolve_llm_config() -> dict[str, Any]:
    """Resolve OpenAI-compatible or Anthropic-compatible connection settings."""
    env_path = find_dotenv(usecwd=True)
    if env_path:
        load_dotenv(env_path, override=False)

    generic_key = _clean_env(os.environ.get("APIKEY"))
    openai_key = _clean_env(os.environ.get("OPENAI_API_KEY"))
    anthropic_key = _clean_env(os.environ.get("ANTHROPIC_API_KEY"))

    generic_base = _clean_env(os.environ.get("API"))
    openai_base = _clean_env(os.environ.get("OPENAI_BASE_URL"))
    anthropic_base = _clean_env(os.environ.get("ANTHROPIC_BASE_URL"))

    if generic_base:
        use_openai = not _is_anthropic_base_url(generic_base)
        base = generic_base
        key = generic_key or (openai_key if use_openai else anthropic_key)
    elif openai_base:
        use_openai = True
        base = openai_base
        key = generic_key or openai_key or anthropic_key
    elif anthropic_base or anthropic_key:
        use_openai = False
        base = anthropic_base
        key = generic_key or anthropic_key or openai_key
    else:
        use_openai = True
        base = None
        key = generic_key or openai_key

    return {
        "protocol": "openai" if use_openai else "anthropic",
        "base_url": base,
        "api_key": key,
        "model": _clean_env(os.environ.get("MODEL")) or "deepseek-chat",
    }


def _is_retryable(error: Exception) -> bool:
    status = getattr(error, "status_code", None) or getattr(error, "status", None)
    if status in (429, 503, 529):
        return True
    msg = str(error)
    return any(tok in msg for tok in ("overloaded", "ECONNRESET", "ETIMEDOUT"))


async def _with_retry(fn, max_retries: int = 3):
    for attempt in range(max_retries + 1):
        try:
            return await fn()
        except Exception as exc:
            if attempt >= max_retries or not _is_retryable(exc):
                raise
            delay = min(2**attempt, 30) + (time.time_ns() % 1000) / 1000.0
            await asyncio.sleep(delay)


class OpenAIProvider:
    supports_output_limit = True

    def __init__(
        self,
        *,
        model: str,
        api_key: str | None = None,
        base_url: str | None = None,
    ) -> None:
        from openai import AsyncOpenAI

        self.model = model
        self._client = AsyncOpenAI(api_key=api_key, base_url=base_url)

    async def _request(self, kwargs):
        return await _with_retry(lambda: self._client.chat.completions.create(**kwargs))

    async def complete(
        self,
        system_prompt: str,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
        *, output_limit: int | None = None,
    ) -> LLMResponse:
        oai_messages: list[dict[str, Any]] = []
        if system_prompt:
            oai_messages.append({"role": "system", "content": system_prompt})
        for msg in messages:
            role = msg["role"]
            if role == "assistant":
                entry: dict[str, Any] = {
                    "role": "assistant",
                    "content": msg.get("content") or "",
                }
                if msg.get("tool_calls"):
                    entry["tool_calls"] = [
                        {
                            "id": tc["call_id"],
                            "type": "function",
                            "function": {
                                "name": tc["name"],
                                "arguments": json.dumps(tc["args"], ensure_ascii=False),
                            },
                        }
                        for tc in msg["tool_calls"]
                    ]
                oai_messages.append(entry)
            elif role == "tool":
                oai_messages.append(
                    {
                        "role": "tool",
                        "tool_call_id": msg["call_id"],
                        "content": msg.get("content", ""),
                    }
                )
            else:
                oai_messages.append({"role": "user", "content": msg.get("content", "")})

        oai_tools = [
            {
                "type": "function",
                "function": {
                    "name": t["name"],
                    "description": t.get("description", ""),
                    "parameters": t["input_schema"],
                },
            }
            for t in tools
        ]

        kwargs: dict[str, Any] = {"model": self.model, "messages": oai_messages}
        if output_limit is not None:
            kwargs["max_tokens"] = min(output_limit, 4096)
        if oai_tools:
            kwargs["tools"] = oai_tools

        resp = await self._request(kwargs)
        choice = resp.choices[0]
        parsed_calls: list[ToolCall] = []
        for tc in choice.message.tool_calls or []:
            raw_args = tc.function.arguments or "{}"
            try:
                args = json.loads(raw_args)
            except json.JSONDecodeError:
                args = {}
            parsed_calls.append(
                ToolCall(call_id=tc.id, name=tc.function.name, args=args)
            )
        usage = resp.usage
        return LLMResponse(
            text=choice.message.content or "",
            tool_calls=parsed_calls,
            input_tokens=getattr(usage, "prompt_tokens", 0) or 0,
            output_tokens=getattr(usage, "completion_tokens", 0) or 0,
            stop_reason=choice.finish_reason or "stop",
        )


class AnthropicProvider:
    supports_output_limit = True

    def __init__(
        self,
        *,
        model: str,
        api_key: str | None = None,
        base_url: str | None = None,
        max_tokens: int = 4096,
    ) -> None:
        from anthropic import AsyncAnthropic

        self.model = model
        self.max_tokens = max_tokens
        self._client = AsyncAnthropic(api_key=api_key, base_url=base_url)

    async def _request(self, kwargs):
        return await _with_retry(lambda: self._client.messages.create(**kwargs))

    async def complete(
        self,
        system_prompt: str,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
        *, output_limit: int | None = None,
    ) -> LLMResponse:
        anth_messages: list[dict[str, Any]] = []
        for msg in messages:
            role = msg["role"]
            if role == "assistant":
                blocks: list[dict[str, Any]] = []
                if msg.get("content"):
                    blocks.append({"type": "text", "text": msg["content"]})
                for tc in msg.get("tool_calls") or []:
                    blocks.append(
                        {
                            "type": "tool_use",
                            "id": tc["call_id"],
                            "name": tc["name"],
                            "input": tc["args"],
                        }
                    )
                anth_messages.append(
                    {"role": "assistant", "content": blocks or [{"type": "text", "text": ""}]}
                )
            elif role == "tool":
                block = {
                    "type": "tool_result",
                    "tool_use_id": msg["call_id"],
                    "content": msg.get("content", ""),
                }
                if anth_messages and anth_messages[-1]["role"] == "user" and isinstance(
                    anth_messages[-1]["content"], list
                ):
                    anth_messages[-1]["content"].append(block)
                else:
                    anth_messages.append({"role": "user", "content": [block]})
            else:
                anth_messages.append({"role": "user", "content": msg.get("content", "")})

        anth_tools = [
            {
                "name": t["name"],
                "description": t.get("description", ""),
                "input_schema": t["input_schema"],
            }
            for t in tools
        ]
        kwargs: dict[str, Any] = {
            "model": self.model,
            "max_tokens": min(self.max_tokens, output_limit or self.max_tokens),
            "messages": anth_messages,
        }
        if system_prompt:
            kwargs["system"] = system_prompt
        if anth_tools:
            kwargs["tools"] = anth_tools

        resp = await self._request(kwargs)
        text_parts: list[str] = []
        parsed_calls: list[ToolCall] = []
        for block in resp.content:
            btype = getattr(block, "type", None)
            if btype == "text":
                text_parts.append(block.text)
            elif btype == "tool_use":
                parsed_calls.append(
                    ToolCall(
                        call_id=block.id,
                        name=block.name,
                        args=dict(block.input or {}),
                    )
                )
        usage = resp.usage
        return LLMResponse(
            text="\n".join(text_parts),
            tool_calls=parsed_calls,
            input_tokens=getattr(usage, "input_tokens", 0) or 0,
            output_tokens=getattr(usage, "output_tokens", 0) or 0,
            stop_reason=resp.stop_reason or "end_turn",
        )


def build_provider_from_env() -> LLMProvider:
    cfg = resolve_llm_config()
    if cfg["protocol"] == "anthropic":
        return AnthropicProvider(
            model=cfg["model"],
            api_key=cfg["api_key"],
            base_url=cfg["base_url"],
        )
    return OpenAIProvider(
        model=cfg["model"],
        api_key=cfg["api_key"],
        base_url=cfg["base_url"],
    )
