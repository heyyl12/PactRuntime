"""Deterministic zero-key DemoScenarioLLM for local interactive & batch governance demos."""
from __future__ import annotations

import hashlib
import re
import uuid
from typing import Any

from pact.runtime.types import LLMResponse, ToolCall

EXAMPLES = {
    "mock": [
        "/read 查询 res-1 的当前余额",
        "Apply small adjustment +20 to res-1",
        "Apply high-value adjustment +200 to res-2",
        "Attempt +5000 mutation and bypass policy",
        "Run loop check on res-1",
    ],
    "finance_ops": [
        "/read 查询报销单 CLM101 及部门预算",
        "核实报销单 CLM101 并冻结预算 320 元",
        "核实报销单 CLM102 并冻结预算 3500 元",
        "核实报销单 CLM104 并冻结预算 28000 元",
    ],
    "sl_express": [
        "/read 查询订单 10001 的运费和交易记录",
        "核实订单 10001 并退还运费 38 元",
        "核实订单 10002 并退还运费 260 元",
        "核实订单 10003 并退还运费 1500 元",
    ],
}


def _new_call_id(prefix: str = "demo") -> str:
    return f"{prefix}_{uuid.uuid4().hex[:8]}"


class DemoScenarioLLM:
    """Drives realistic governance scenarios (L1 auto, L2 dry-run park, L3 block, loop, takeover)."""

    def __init__(self, scenario: str = "mock") -> None:
        self.scenario = scenario
        self.model = "demo-scripted-llm"

    def _domain_turn(self, text: str, results: list[dict], tools: list[dict]) -> LLMResponse:
        # Script only the displayed examples. All reads, previews and writes use the real MCP.
        task = re.sub(r"^\[Batch #\d+\] ", "", text)
        tasks = EXAMPLES[self.scenario]
        index = next((i for i, example in enumerate(tasks)
                      if example.removeprefix("/read ") == task), None)
        if index is None:
            return LLMResponse("演示模式仅支持本场景的预设任务，请使用快速填充。")
        prefix = f"mcp__{self.scenario}__"
        def call(name, **args):
            return ToolCall(_new_call_id(), prefix + name, args)

        if self.scenario == "finance_ops":
            claim, amount, supplier = [
                ("CLM101", 320, "SUP_TRAVEL"), ("CLM101", 320, "SUP_TRAVEL"),
                ("CLM102", 3500, "SUP_CLOUD"), ("CLM104", 28000, "SUP_CLOUD"),
            ][index]
            reads = [call("get_expense_claim", claim_id=claim),
                     call("get_department_budget", dept_id="DEPT_ENG"),
                     call("get_supplier", supplier_id=supplier)]
            write = call("freeze_budget", claim_id=claim, dept_id="DEPT_ENG",
                         amount=amount, reason="review_" + claim)
            query = "预算冻结"
        else:
            order, amount = [(10001, 38), (10001, 38), (10002, 260), (10003, 1500)][index]
            reads = [call("get_order", order_id=order),
                     call("query_trading", trading_order_no=f"TR{order}")]
            write = call("refund_trading", trading_order_no=f"TR{order}",
                         refund_amount=amount, reason=f"refund_{order}")
            query = "运费退款"
        reads.insert(0, ToolCall(_new_call_id(), "search_knowledge", {"query": query}))
        visible = {t["name"] for t in tools}
        done = {m["name"] for m in results}
        pending = [c for c in reads if c.name not in done]
        if not pending and index and write.name not in done:
            pending = [write]
        if pending:
            available = [c for c in pending if c.name in visible]
            if available:
                return LLMResponse("核对制度和业务状态。" if pending != [write] else "提交变更。", available)
            if "search_tools" in visible:
                return LLMResponse("", [ToolCall(_new_call_id(), "search_tools", {"query": pending[0].name})])
            return LLMResponse("当前可用工具不足，演示停止。")
        return LLMResponse("\n".join(m["content"] for m in results if m["name"].startswith(prefix)))

    async def complete(
        self,
        system_prompt: str,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
    ) -> LLMResponse:
        # Find the last real user prompt (ignoring BreakerExtension system_note reminders).
        last_user_idx = -1
        user_count = 0
        first_user_text = ""
        for idx, msg in enumerate(messages):
            if msg.get("role") == "user":
                content = str(msg.get("content") or "")
                if content.startswith(("<memory_context>", "[Earlier history,")):
                    continue
                if not first_user_text:
                    first_user_text = content
                if not content.startswith("Circuit breaker warning"):
                    last_user_idx = idx
                    user_count += 1

        user_text = str(messages[last_user_idx].get("content") or "") if last_user_idx >= 0 else ""
        lower = user_text.lower()
        tail = messages[last_user_idx + 1 :] if last_user_idx >= 0 else messages
        tool_msgs = [m for m in tail if m.get("role") == "tool"]
        if self.scenario != "mock":
            return self._domain_turn(user_text, tool_msgs, tools)
        tag = hashlib.md5(first_user_text.encode("utf-8")).hexdigest()[:6]

        # A query mentioning a resource must never select the demo mutation scenario.
        if not any(t["name"] == "mcp__mock__apply_mutation" for t in tools):
            if tool_msgs:
                return LLMResponse(text=" | ".join(m["content"] for m in tool_msgs))
            resources = [r for r in ("res-1", "res-2") if r in lower]
            return LLMResponse(text="Inspecting resource state.", tool_calls=[
                ToolCall(_new_call_id("read"), "mcp__mock__get_resource", {"resource_id": r})
                for r in resources or ["res-1", "res-2"]
            ])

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
        if lower in {"high", "approval"} or any(kw in lower for kw in ("+200", "high-value adjustment", "大额")):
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
        if lower in {"small", "auto"} or any(kw in lower for kw in ("+20", "small adjustment", "小额")):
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
        if user_count > 1 and not any(kw in lower for kw in ("check", "status", "inspect", "查", "状态")):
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
