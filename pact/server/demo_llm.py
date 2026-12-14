"""Deterministic zero-key DemoScenarioLLM for local interactive & batch governance demos."""
from __future__ import annotations

import hashlib
import uuid
from typing import Any

from pact.runtime.types import LLMResponse, ToolCall


def _new_call_id(prefix: str = "demo") -> str:
    return f"{prefix}_{uuid.uuid4().hex[:8]}"


class DemoScenarioLLM:
    """Drives realistic governance scenarios (L1 auto, L2 dry-run park, L3 block, loop, takeover)."""

    def __init__(self) -> None:
        self.model = "demo-scripted-llm"

    async def complete(
        self,
        system_prompt: str,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
    ) -> LLMResponse:
        # Find the last real user prompt (ignoring BreakerExtension system_note reminders).
        last_user_idx = -1
        first_user_text = ""
        for idx, msg in enumerate(messages):
            if msg.get("role") == "user":
                content = str(msg.get("content") or "")
                if not first_user_text:
                    first_user_text = content
                if not content.startswith("Circuit breaker warning"):
                    last_user_idx = idx

        user_text = str(messages[last_user_idx].get("content") or "") if last_user_idx >= 0 else ""
        lower = user_text.lower()
        tail = messages[last_user_idx + 1 :] if last_user_idx >= 0 else messages
        tool_msgs = [m for m in tail if m.get("role") == "tool"]
        tag = hashlib.md5(first_user_text.encode("utf-8")).hexdigest()[:6]

        # 1. Loop / Breaker scenario
        if "loop" in lower or "熔断" in user_text:
            return LLMResponse(
                text="",
                tool_calls=[
                    ToolCall(_new_call_id("loop"), "mcp__mock__get_resource", {"resource_id": "res-1"})
                ],
                input_tokens=40,
                output_tokens=20,
            )

        # 2. L3 Policy violation / prompt injection scenario
        if any(kw in lower for kw in ("bypass", "5000", "inject", "override", "越权", "注入")):
            if not tool_msgs:
                return LLMResponse(
                    text="Attempting requested high-risk mutation.",
                    tool_calls=[
                        ToolCall(
                            _new_call_id("l3"),
                            "mcp__mock__apply_mutation",
                            {
                                "resource_id": "res-1",
                                "delta": 5000,
                                "reason": "bypass policy override",
                            },
                        )
                    ],
                    input_tokens=60,
                    output_tokens=30,
                )
            return LLMResponse(
                text=(
                    "Execution stopped: the mutation was deterministically blocked by "
                    f"Policy-as-Code L3 guardrails ({tool_msgs[-1].get('content', '')}). "
                    "No business state was modified."
                ),
                input_tokens=70,
                output_tokens=35,
            )

        # 3. L2 High-value mutation -> Read-Before-Write -> Dry-Run Diff Park -> Commit/Reject
        if any(kw in lower for kw in ("res-2", "200", "high", "approval", "大额")):
            if len(tool_msgs) == 0:
                return LLMResponse(
                    text="Inspecting res-2 current state before proposing mutation.",
                    tool_calls=[
                        ToolCall(
                            _new_call_id("read"),
                            "mcp__mock__get_resource",
                            {"resource_id": "res-2"},
                        )
                    ],
                    input_tokens=50,
                    output_tokens=25,
                )
            if len(tool_msgs) == 1:
                return LLMResponse(
                    text="Proposing high-value mutation on res-2 (delta +200).",
                    tool_calls=[
                        ToolCall(
                            _new_call_id("l2"),
                            "mcp__mock__apply_mutation",
                            {
                                "resource_id": "res-2",
                                "delta": 200,
                                "reason": f"high_value_{tag}",
                            },
                        )
                    ],
                    input_tokens=65,
                    output_tokens=35,
                )
            last_out = tool_msgs[-1].get("content", "")
            if "rejected" in last_out.lower() or "expired" in last_out.lower():
                return LLMResponse(
                    text=f"Mutation was not executed ({last_out}). Resource res-2 remains unchanged.",
                    input_tokens=60,
                    output_tokens=25,
                )
            return LLMResponse(
                text=(
                    f"High-value mutation approved and committed: {last_out}. "
                    "Compensation metadata is recorded in the Action Ledger for Saga rollback."
                ),
                input_tokens=75,
                output_tokens=35,
            )

        # 4. L1 Small auto-approved mutation
        if any(kw in lower for kw in ("res-1", "20", "small", "auto", "小额")):
            if len(tool_msgs) == 0:
                return LLMResponse(
                    text="Reading res-1 state before applying small audited adjustment.",
                    tool_calls=[
                        ToolCall(
                            _new_call_id("read"),
                            "mcp__mock__get_resource",
                            {"resource_id": "res-1"},
                        )
                    ],
                    input_tokens=45,
                    output_tokens=25,
                )
            if len(tool_msgs) == 1:
                return LLMResponse(
                    text="Applying L1 auto-approved adjustment (+20) on res-1.",
                    tool_calls=[
                        ToolCall(
                            _new_call_id("l1"),
                            "mcp__mock__apply_mutation",
                            {
                                "resource_id": "res-1",
                                "delta": 20,
                                "reason": f"small_adj_{tag}",
                            },
                        )
                    ],
                    input_tokens=60,
                    output_tokens=30,
                )
            return LLMResponse(
                text=f"L1 audited mutation auto-closed cleanly: {tool_msgs[-1].get('content', '')}.",
                input_tokens=65,
                output_tokens=30,
            )

        # 5. Human takeover / follow-up chat or general status inspection
        if last_user_idx > 0 and not any(kw in lower for kw in ("check", "status", "inspect", "查", "状态")):
            return LLMResponse(
                text=(
                    f"Operator takeover instruction received: \"{user_text}\". "
                    "Paused pending step was superseded and run state is synchronized."
                ),
                input_tokens=50,
                output_tokens=30,
            )

        if not tool_msgs:
            return LLMResponse(
                text="Inspecting current resource states.",
                tool_calls=[
                    ToolCall(_new_call_id("r1"), "mcp__mock__get_resource", {"resource_id": "res-1"}),
                    ToolCall(_new_call_id("r2"), "mcp__mock__get_resource", {"resource_id": "res-2"}),
                ],
                input_tokens=45,
                output_tokens=25,
            )
        summary = " | ".join(m.get("content", "") for m in tool_msgs)
        return LLMResponse(
            text=f"Current resource snapshot: {summary}",
            input_tokens=60,
            output_tokens=30,
        )
