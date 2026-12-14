"""Loop & Budget Circuit Breaker extension: detects repeated failures and hard budget overruns."""
from __future__ import annotations

import json
from collections import Counter
from typing import Literal

from pact.runtime.types import (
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
        ctx.store.append_entry(
            ctx.run.run_id, "breaker", {"level": "hard", "reason": reason, "step": step}
        )
        if self.on_hard_break == "park":
            return ParkTurn(
                Park(
                    signal_key=f"takeover:breaker:{step}",
                    reason=reason,
                    payload={"step": step, "reason": reason},
                )
            )
        return End(reason=reason, status="halted")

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
        sig_counts: Counter[tuple[str, str]] = Counter()
        for entry in segment:
            if entry.kind == "assistant":
                for tc in entry.content.get("tool_calls") or []:
                    sig = (
                        tc["name"],
                        json.dumps(tc.get("args") or {}, sort_keys=True, ensure_ascii=False),
                    )
                    sig_counts[sig] += 1

        error_streak = 0
        for entry in reversed(segment):
            if entry.kind == "tool_result":
                if entry.content.get("is_error"):
                    error_streak += 1
                else:
                    break

        repeated = any(count >= self.repeat_limit for count in sig_counts.values())
        errored_out = error_streak >= self.error_streak_limit

        if not (repeated or errored_out):
            return Continue()

        reason = (
            "repeated_tool_call_loop" if repeated else "consecutive_tool_error_streak"
        )
        soft_warned = bool(ctx.state.get("breaker_soft_warned")) or any(
            e.kind == "breaker" and e.content.get("level") == "soft" for e in segment
        )

        if not soft_warned:
            ctx.state["breaker_soft_warned"] = True
            ctx.store.append_entry(
                run.run_id,
                "breaker",
                {"level": "soft", "reason": reason, "step": turn_info.step},
            )
            return InjectMessage(
                f"Circuit breaker warning ({reason}): stop repeating identical failing calls. "
                "Change strategy or summarize what is blocking progress."
            )

        # After a soft warning, only hard-break if this turn STILL repeats an over-limit
        # signature or continues an error streak.
        turn_repeated = any(
            sig_counts[
                (
                    tc.name,
                    json.dumps(tc.args or {}, sort_keys=True, ensure_ascii=False),
                )
            ]
            >= self.repeat_limit
            for tc in turn_info.response.tool_calls
        )
        turn_errored = errored_out and any(
            res.is_error for _, res in turn_info.tool_results
        )
        if not (turn_repeated or turn_errored):
            return Continue()

        return self._hard_stop(ctx, reason, turn_info.step)
