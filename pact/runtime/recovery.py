"""Replay only when the persisted intent and current tool agree on semantics."""
from __future__ import annotations

from .types import Entry, Park, RunContext, ToolCall, ToolResult

def find_unresolved_calls(entries: list[Entry]) -> list[ToolCall]:
    last_assistant_idx = None
    for idx in range(len(entries) - 1, -1, -1):
        if entries[idx].kind == "assistant":
            last_assistant_idx = idx
            break
    if last_assistant_idx is None:
        return []
    raw_calls = entries[last_assistant_idx].content.get("tool_calls") or []
    if not raw_calls:
        return []
    resolved_ids = {
        e.content.get("call_id")
        for e in entries[last_assistant_idx + 1 :]
        if e.kind == "tool_result"
    }
    unresolved: list[ToolCall] = []
    for raw in raw_calls:
        if raw["call_id"] not in resolved_ids:
            unresolved.append(
                ToolCall(
                    call_id=raw["call_id"],
                    name=raw["name"],
                    args=dict(raw.get("args") or {}),
                )
            )
    return unresolved

async def recover_interrupted_intents(
    ctx: RunContext
) -> list[tuple[ToolCall, ToolResult]] | Park | None:
    """Recover unresolved tool calls left behind by an interrupted process."""
    ctx.refresh()
    entries = ctx.entries
    unresolved = find_unresolved_calls(entries)
    if not unresolved:
        return None

    # Only entries after the last assistant turn matter for intent checks.
    last_assistant_idx = max(
        i for i, e in enumerate(entries) if e.kind == "assistant"
    )
    intents = {
        e.content["call_id"]: e.content
        for e in entries[last_assistant_idx + 1 :]
        if e.kind == "tool_intent"
    }

    recovered_results: list[tuple[ToolCall, ToolResult]] = []
    for call in unresolved:
        tool = ctx.engine.get_tool(call.name)
        ledger_row = ctx.store.find_action_by_call_id(ctx.run.run_id, call.call_id)
        if ledger_row is not None and ledger_row["status"] in ("committed", "failed", "uncertain") and ledger_row.get("result"):
            stored = ledger_row.get("result") or {}
            res = ToolResult(
                output=stored.get("output", "[RECOVERED_COMMITTED]"),
                structured=stored.get("structured"),
                details=stored.get("details"),
                is_error=bool(stored.get("is_error", False)),
            )
            ctx.store.append_entry(
                ctx.run.run_id,
                "tool_result",
                {
                    "call_id": call.call_id,
                    "name": call.name,
                    "output": res.output,
                    "structured": res.structured,
                    "details": res.details,
                    "is_error": res.is_error,
                },
            )
            recovered_results.append((call, res))
            continue

        intent = intents.get(call.call_id)
        if intent:
            replay = intent.get("replay", "once")
            keyed = (tool and tool.keyed_handler and intent.get("operation_id") == f"{ctx.run.run_id}:{call.call_id}"
                     and replay == tool.replay == "idempotent")
            safe = tool and replay == tool.replay == "safe" and ledger_row is None
            if not (safe or keyed):
                message = (f"Tool '{call.name}' execution interrupted; replay='{replay}' forbids "
                           "automatic retry. Inspect actual state before retrying.")
                data = {"call_id": call.call_id, "name": call.name, "output": message,
                        "details": {"uncertain": True}, "is_error": True}
                with ctx.store.transaction():
                    if ledger_row and ledger_row["status"] == "intent":
                        ctx.store.update_action(ledger_row["id"], status="uncertain", result=data)
                    ctx.store.append_entry(ctx.run.run_id, "tool_result", data)
                recovered_results.append((call, ToolResult(output=message, is_error=True)))
                continue

        res, park = await ctx.engine._execute_call(ctx, call)
        if park is not None:
            return park
        assert res is not None
        recovered_results.append((call, res))

    return recovered_results

