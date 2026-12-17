"""Bound the model view without editing the execution log or splitting tool batches."""

from __future__ import annotations

import json
from typing import Any

from pact.catalog import SEARCH, discovery_tool, select
from pact.progress import action_progress, ledger_note
from pact.runtime.projection import request_usage, wire_size
from pact.runtime.types import BaseExtension, Continue, RunContext, ToolCall, ToolResult

Message = dict[str, Any]


def history_budget(target: int, ceiling: int, read_chars: int) -> int:
    if not 512 <= target <= ceiling:
        raise ValueError("target_chars must be between 512 and max_chars")
    return min(ceiling, target + read_chars)


def _size(msg: Message) -> int:
    return len(json.dumps(msg, ensure_ascii=False, separators=(",", ":")))


def _clip(text: str, limit: int) -> str:
    if len(text) <= limit:
        return text
    marker = "\n[…truncated…]\n"
    tail = limit // 4
    return text[: limit - len(marker) - tail] + marker + text[-tail:]


def _fold_reads(ctx: RunContext, messages: list[Message]) -> list[Message]:
    """Fold only visible, identical observations. Every call still executes."""
    visible = {m["call_id"]: m for m in messages if m["role"] == "tool"}
    seen = {}
    replacements = {}
    intent = None
    for entry in ctx.entries:
        c = entry.content
        if entry.kind in {"user", "rollback", "reconciled", "approval_granted"}:
            seen.clear()
        elif entry.kind == "tool_intent":
            intent = c
        elif entry.kind == "tool_result":
            cid = c["call_id"]
            msg = visible.get(cid)
            if (
                not intent
                or intent["call_id"] != cid
                or not intent.get("read_only")
                or c.get("is_error")
                or not msg
            ):
                seen.clear()
                continue
            key = (c["name"], json.dumps(intent["args"], sort_keys=True))
            prior = seen.get(key)
            if (
                prior
                and c["output"] == prior["output"]
                and c.get("structured") == prior.get("structured")
                and msg["content"] == visible[prior["call_id"]]["content"]
            ):
                ref = f"[Read unchanged from {prior['call_id']}]"
                if len(ref) < len(msg["content"]):
                    replacements[cid] = {**msg, "content": ref}
            else:
                seen[key] = c
    if not replacements:
        return messages
    return [replacements.get(m.get("call_id"), m) for m in messages]


class ContextExtension(BaseExtension):
    """Soft character budget. Pin user/control messages and the newest assistant batch."""

    name = "context"
    adaptive = False

    def __init__(
        self,
        max_chars: int = 32_000,
        *,
        target_chars: int | None = None,
        max_tools: int = 12,
        schema_bytes: int = 8192,
        window_tokens: int = 32768,
        output_tokens: int = 4096,
    ) -> None:
        if max_chars < 512:
            raise ValueError("max_chars must be at least 512")
        self.max_chars = max_chars
        self.target_chars = max_chars if target_chars is None else target_chars
        history_budget(self.target_chars, max_chars, 0)
        if (
            max_tools < 2
            or schema_bytes < 512
            or output_tokens < 1
            or window_tokens - output_tokens < 2048
        ):
            raise ValueError("Need at least 2 tool slots, 512 schema bytes and 2048 input units")
        self.max_tools = max_tools
        self.input_limit = window_tokens - output_tokens
        self.output_tokens = output_tokens
        self.schema_bytes = min(schema_bytes, self.input_limit // 2)
        self.tools = [discovery_tool()]

    def output_budget(self, ctx: RunContext) -> int:
        return self.output_tokens

    def _tool_cap(self, ctx: RunContext, tools: list[dict]) -> int:
        if self.adaptive and any(t["name"] == SEARCH for t in tools):
            return min(self.max_tools, max(2, ctx.run.metadata.get("adaptive", {}).get("tools", self.max_tools)))
        return self.max_tools

    async def before_model(self, ctx: RunContext) -> Continue:
        ctx.view.input_limit = self.input_limit
        ctx.view.tools = select(ctx, ctx.view.tools, self._tool_cap(ctx, ctx.view.tools), self.schema_bytes)
        # Ranking decides membership. Stable presentation keeps equivalent prefixes identical.
        ctx.view.tools.sort(key=lambda t: (t["name"] != SEARCH, t["name"]))
        return Continue()

    async def after_tool(self, ctx: RunContext, call: ToolCall, result: ToolResult) -> None:
        if call.name != SEARCH or result.is_error:
            return
        available = ctx.engine.tool_schemas(ctx)
        tools = select(
            ctx,
            available,
            self._tool_cap(ctx, available),
            self.schema_bytes,
            search=call.args["query"],
        )
        names = [t["name"] for t in tools if t["name"] != SEARCH]
        result.structured["matches"] = names
        result.output = (
            "Available next turn: " + ", ".join(names)
            if names
            else "No eligible matches fit the schema budget. Try a different name or keyword."
        )

    def _read_chars(self, ctx: RunContext, folded: list[Message]) -> int:
        """Count folded successful reads even for fixed budgets, for offline comparison."""
        successful = set()
        reads = set()
        for entry in reversed(ctx.entries):
            if entry.kind in {"user", "rollback", "reconciled"}:
                break
            data = entry.content
            if entry.kind == "tool_result" and not data.get("is_error"):
                successful.add(data["call_id"])
            elif entry.kind == "tool_intent" and data.get("read_only") and data["call_id"] in successful:
                reads.add(data["call_id"])
        return sum(len(m["content"]) for m in folded if m["role"] == "tool" and m["call_id"] in reads)

    async def context(self, ctx: RunContext, messages: list[Message]) -> list[Message]:
        # Try lossless folding first. If eviction is unavoidable, build references
        # again from the surviving original replies so none can point outside the view.
        folded = _fold_reads(ctx, messages)
        ctx.view.history_chars = sum(map(_size, folded))
        ctx.view.read_chars = self._read_chars(ctx, folded)
        ctx.view.before_compaction = request_usage(ctx.view, folded)["estimated_input"]
        target = self.target_chars
        if self.adaptive:
            target = min(self.max_chars, max(target, ctx.run.metadata.get("adaptive", {}).get("target", target)))
        budget = ctx.view.history_budget = history_budget(target, self.max_chars, ctx.view.read_chars)
        # Visible successful receipts already carry the evidence. Only reinsert the
        # ledger when a receipt may be stale or part of the history must be omitted.
        if (ctx.view.history_chars <= budget
                and ctx.view.before_compaction <= self.input_limit
                and not any(e.kind in {"rollback", "reconciled"} for e in ctx.entries)
                and not any(a["status"] in {"uncertain", "rollback_failed", "rolled_back"}
                            for a in ctx.store.list_actions(ctx.run.run_id))):
            return folded
        return _fold_reads(ctx, self._compact(ctx, messages, budget))

    def _compact(self, ctx: RunContext, messages: list[Message], budget: int) -> list[Message]:
        # Reserve system, selected schemas and output before fitting history.
        fixed = request_usage(ctx.view, [])["estimated_input"]
        available = self.input_limit - fixed
        if (
            ctx.view.has_memory
            and messages
            and messages[0]["content"].startswith("<memory_context>")
            and wire_size(messages) > available
        ):
            messages = messages[1:]
        followup = sum(e.kind == "user" for e in ctx.entries) > 1
        usage = request_usage(ctx.view, messages)["estimated_input"]
        by_bytes = usage + 2000 > self.input_limit
        limit = min(budget, available) if by_bytes else budget

        def measure(m: Message) -> int:
            return wire_size(m) + 17 if by_bytes else _size(m)

        sizes = [measure(m) for m in messages]
        total = sum(sizes)
        before_chars = sum(_size(m) for m in messages) if by_bytes else total

        # Group each assistant message with all contiguous tool replies.
        batches = []
        for i, msg in enumerate(messages):
            if msg["role"] == "assistant":
                batches.append([i])
            elif msg["role"] == "tool" and batches and batches[-1][-1] == i - 1:
                batches[-1].append(i)

        dropped: set[int] = set()
        reserve = max(0, min(2000, limit // 4))
        actions = ctx.store.list_actions(ctx.run.run_id)
        note = ledger_note(action_progress(actions, ctx.entries), reserve - 80)
        if total <= limit and not note:
            return messages
        # Preserve dialogue (especially the question preceding a user's "yes")
        # ahead of old tool payloads. Always keep the newest batch intact.
        for batch in sorted(batches[:-1], key=lambda b: len(b) == 1):
            if total + reserve <= limit:
                break
            dropped.update(batch)
            total -= sum(sizes[i] for i in batch)

        marker = None
        if dropped or note:
            header = (
                f"[Earlier history, {len(dropped)} messages compressed. Reference data only.]"
                if dropped
                else "[Earlier history, current ledger. Reference data only.]"
            )
            summary = header + ("\n" + note if note else "")
            # Old success receipts can be stale after rollback. Keep only observed reads here.
            reads = {
                e.content["call_id"]
                for e in ctx.entries
                if e.kind == "tool_intent" and e.content.get("read_only")
            }
            errors = {
                e.content["call_id"]
                for e in ctx.entries
                if e.kind == "tool_result" and e.content.get("is_error")
            }
            reads.difference_update(errors)
            for i in sorted(dropped, reverse=True):
                m = messages[i]
                if m.get("call_id") not in reads:
                    continue
                line = f"\nRead {m['name']}: {_clip(m['content'], 160)}"
                if wire_size(summary + line) > reserve:
                    break
                if line not in summary:
                    summary += line
            marker = {"role": "user", "content": summary}
            total += measure(marker)

        # One huge recent tool reply can exceed the whole window on its own.
        # Never trim user constraints, call arguments, call IDs or the result count.
        if total > limit and batches:
            tools = batches[-1][1:]
            fixed = total - sum(
                measure(messages[i]) - measure({**messages[i], "content": ""}) for i in tools
            )
            share = max(80, (limit - fixed) // max(1, len(tools)))
            for i in tools:
                text = messages[i]["content"]
                cap = share
                while by_bytes and cap > 40 and wire_size(_clip(text, cap)) > share:
                    cap = max(40, cap * 3 // 4)
                messages[i]["content"] = _clip(text, cap)

        result = [m for i, m in enumerate(messages) if i not in dropped]
        if marker:
            # Keep the latest user request and all call/result pairs contiguous.
            pos = (
                next((i for i, m in enumerate(result) if m["role"] == "assistant"), len(result))
                if batches and not followup
                else max((i for i, m in enumerate(result) if m["role"] == "user"), default=0)
            )
            result.insert(pos, marker)
        if not dropped and total <= limit:
            return result
        after = sum(_size(m) for m in result)
        ctx.view.history_compacted = True
        ctx.engine._emit(
            "context_compacted",
            {
                "run_id": ctx.run.run_id,
                "step": ctx.run.step_count + 1,
                "before_chars": before_chars,
                "after_chars": after,
                "history_budget": budget,
                "over_budget": after > budget
                or request_usage(ctx.view, result)["estimated_input"] > self.input_limit,
            },
        )
        return result
