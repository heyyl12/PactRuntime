"""Deterministic input routing. A label can narrow capabilities, never grant them."""

from __future__ import annotations

import re

from pact.runtime.types import (
    Allow,
    BaseExtension,
    Block,
    InputContinue,
    InputDecision,
    InputHandle,
    InputTransform,
    RunContext,
    ToolCall,
    ToolDef,
)

_QUERY = re.compile(
    r"^(?:请?(?:帮我)?[只先]?(?:查|显示|列出|核对)|"
    r"(?:please\s+)?(?:show|list|check|inspect|get|look up|what is|how much)\b)",
    re.IGNORECASE,
)
_CHANGE = re.compile(
    r"修改|更新|调整|新建|创建|删除|撤销|回滚|转账|退款|退还|冻结|支付|扣款|增加|减少|"
    r"\b(?:apply|adjust|change|update|create|delete|cancel|transfer|refund|pay|mutation|"
    r"set|revert|rollback|increase|decrease)\b",
    re.IGNORECASE,
)


class IntentExtension(BaseExtension):
    """Route common queries to read-only tools. Leave ambiguous inputs to policy."""

    name = "intent"

    async def on_input(self, ctx: RunContext, text: str, source: str) -> InputDecision:
        text = text.strip()
        if re.match(r"^/read(?:\s|$)", text, re.IGNORECASE):
            question = text[5:].strip()
            if not question:
                return InputHandle("用法 /read <查询内容>", intent="read_only")
            return InputTransform(question, intent="read_only")
        if re.search(r"只读|不要修改|禁止写入|\bread[- ]only\b", text, re.IGNORECASE):
            return InputContinue(intent="read_only")
        if _CHANGE.search(text):
            return InputContinue(intent="mutation")
        return InputContinue(intent="query" if _QUERY.match(text) else "unknown")

    def prompt_sections(self, ctx: RunContext) -> list[str]:
        if ctx.intent in {"query", "read_only"}:
            return [
                "Read-only request. Inspect state and report findings. No changes are permitted."
            ]
        return []

    def tool_allowed(self, ctx: RunContext, tool: ToolDef) -> bool:
        return ctx.intent not in {"query", "read_only"} or tool.read_only

    def before_write(self, ctx: RunContext, call: ToolCall) -> Allow | Block:
        # Policy can promote an otherwise read-looking tool to a mutation.
        if ctx.intent in {"query", "read_only"}:
            return Block("Writes are disabled for read-only input")
        return Allow()
