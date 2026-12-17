"""Loop & Budget Circuit Breaker extension: detects repeated failures and hard budget overruns."""
from __future__ import annotations

import json
from collections import Counter
from typing import Literal

from pact.runtime.types import (
    Allow, Block, ToolCall,
    BaseExtension,
    Continue,
    End,
    InjectMessage,
    Park,
    ParkTurn,
    RunContext,
    TurnDecision,
    TurnInfo,
)


class BreakerExtension(BaseExtension):
    """Detects tool call loops / error streaks and enforces step, token, and write budgets."""

    name = "breaker"
    adaptive = False

    def __init__(
        self,
        *,
        repeat_limit: int = 3,
        error_streak_limit: int = 4,
        max_steps: int = 15,
        max_tokens: int = 100_000,
        max_write_actions: int = 10,
        on_hard_break: Literal["park", "halt"] = "park",
    ) -> None:
        self.repeat_limit = repeat_limit
        self.error_streak_limit = error_streak_limit
        self.max_steps = max_steps
        self.max_tokens = max_tokens
        self.max_write_actions = max_write_actions
        self.on_hard_break = on_hard_break

    def _hard_stop(self, ctx: RunContext, reason: str, step: int) -> TurnDecision:
        event = ctx.store.append_entry(
            ctx.run.run_id, "breaker", {"level": "hard", "reason": reason, "step": step}
        )
        if self.on_hard_break == "park":
            return ParkTurn(
                Park(
                    signal_key=f"takeover:breaker:{step}:{event.seq}",
                    reason=reason,
                    payload={"step": step, "reason": reason},
                )
            )
        return End(reason=reason, status="halted")

    def output_budget(self, ctx: RunContext) -> int:
        return self.max_tokens - ctx.run.input_tokens - ctx.run.output_tokens

    async def before_model(self, ctx: RunContext) -> TurnDecision:
        if ctx.run.step_count >= self.max_steps:
            return self._hard_stop(ctx, "budget_max_steps_exceeded", ctx.run.step_count)
        if self.output_budget(ctx) <= 0:
            return self._hard_stop(ctx, "budget_max_tokens_exceeded", ctx.run.step_count)
        return Continue()

    def before_write(self, ctx: RunContext, call: ToolCall) -> Allow | Block:
        if ctx.run.write_count >= self.max_write_actions:
            return Block("budget_max_writes_exceeded")
        return Allow()

    def _recent_segment(self, ctx: RunContext):
        # Scan entries since the last user takeover or hard breaker reset.
        start = 0
        for idx in range(len(ctx.entries) - 1, -1, -1):
            if ctx.entries[idx].kind in ("user",):
                start = idx + 1
                break
        return ctx.entries[start:]

    async def finish_turn(
        self, ctx: RunContext, turn_info: TurnInfo
    ) -> TurnDecision:
        run = ctx.run
        total_tokens = run.input_tokens + run.output_tokens

        # 1. Hard budget limits
        if run.step_count >= self.max_steps:
            return self._hard_stop(ctx, "budget_max_steps_exceeded", turn_info.step)
        if total_tokens >= self.max_tokens:
            return self._hard_stop(ctx, "budget_max_tokens_exceeded", turn_info.step)
        if run.write_count >= self.max_write_actions:
            return self._hard_stop(ctx, "budget_max_writes_exceeded", turn_info.step)

        # 2. Loop detection over the active conversation segment
        segment = self._recent_segment(ctx)
        # A fresh observation is progress, even if the query is unchanged.
        signatures = {}
        counts = Counter()
        seen_warnings = set()
        error_streak = 0
        for entry in segment:
            data = entry.content
            if entry.kind == "assistant":
                for call in data.get("tool_calls") or []:
                    signatures[call["call_id"]] = (
                        call["name"], json.dumps(call.get("args") or {}, sort_keys=True),
                    )
            elif entry.kind == "tool_result":
                error = data.get("is_error")
                error_streak = error_streak + 1 if error else 0
                cid = data["call_id"]
                if cid not in signatures:
                    continue
                tool = ctx.engine.get_tool(data["name"])
                if tool and tool.read_only and not error:
                    signatures[cid] += (data.get("output"),)
                counts[signatures[cid]] += 1
            elif entry.kind == "breaker" and data.get("level") == "soft":
                seen_warnings.add(signatures.get(data.get("call_id")))

        warning = self.repeat_limit
        if self.adaptive:
            warning = min(warning, max(2, ctx.run.metadata.get("adaptive", {}).get("warn", warning)))
        repeated = None
        for call, _ in turn_info.tool_results:
            key = signatures.get(call.call_id, ())
            # Only successful reads have the observation in their signature.
            threshold = warning if len(key) == 3 else self.repeat_limit
            if counts[key] >= threshold and (key not in seen_warnings or counts[key] > self.repeat_limit):
                repeated = call.call_id
                break
        if repeated is not None:
            reason = "repeated_tool_call_loop"
        elif error_streak >= self.error_streak_limit and turn_info.tool_results:
            reason = "consecutive_tool_error_streak"
        else:
            return Continue()

        # A warning for a different query must not turn a first warning into a halt.
        if signatures.get(repeated) in seen_warnings:
            return self._hard_stop(ctx, reason, turn_info.step)
        ctx.store.append_entry(
            run.run_id, "breaker",
            {"level": "soft", "reason": reason, "step": turn_info.step, "call_id": repeated},
        )
        return InjectMessage(
            f"Circuit breaker warning ({reason}): use the existing observations. "
            "Change strategy or summarize what is blocking progress."
        )
