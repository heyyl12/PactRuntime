"""Transaction & Saga Rollback extension: idempotency ledger, Dry-Run Park, and reverse compensation."""
from __future__ import annotations

import hashlib
import json
from typing import Any

from pact.runtime.types import (
    Allow,
    BaseExtension,
    Block,
    HookDecision,
    Park,
    ParkDecision,
    RunContext,
    ShortCircuit,
    ToolCall,
    ToolResult,
)


def compute_idempotency_key(
    tool_name: str,
    args: dict[str, Any],
    *,
    fields: list[str] | None = None,
    scope_prefix: str = "global",
) -> str:
    if fields:
        subset = {k: args.get(k) for k in fields}
    else:
        subset = {k: v for k, v in args.items() if k != "dry_run"}
    canonical = json.dumps(
        {"scope": scope_prefix, "tool": tool_name, "args": subset},
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class SagaExtension(BaseExtension):
    """Provides Dry-Run Diff approval parking, idempotent deduplication, and Saga rollback."""

    name = "saga"

    def __init__(
        self,
        *,
        idempotency_scope: str = "global",
        idempotency_fields_by_tool: dict[str, list[str]] | None = None,
    ) -> None:
        self.idempotency_scope = idempotency_scope
        self.idempotency_fields_by_tool = idempotency_fields_by_tool or {}

    def _is_tracked_mutation(self, ctx: RunContext, call: ToolCall) -> bool:
        tool = ctx.engine.get_tool(call.name)
        if call.args.get("dry_run") is True and tool is not None and tool.dry_run_supported:
            return False
        meta = ctx.state.get("tool_meta", {}).get(call.call_id, {})
        risk = meta.get("risk_level", tool.risk_hint if tool else "L0")
        action = meta.get("effective_action", "allow")
        return bool(
            risk in ("L1", "L2")
            or action in ("allow_audited", "require_approval")
            or (tool is not None and (tool.replay == "idempotent" or tool.dry_run_supported or tool.compensate_tool))
        )

    async def before_tool(self, ctx: RunContext, call: ToolCall) -> HookDecision:
        if not self._is_tracked_mutation(ctx, call):
            return Allow()

        tool = ctx.engine.get_tool(call.name)
        meta = ctx.state.get("tool_meta", {}).get(call.call_id, {})
        risk_level = meta.get("risk_level", tool.risk_hint if tool else "L1")
        fields = meta.get("idempotency_fields") or self.idempotency_fields_by_tool.get(
            call.name
        )
        scope = meta.get("idempotency_scope") or self.idempotency_scope
        scope_prefix = ctx.run.run_id if scope == "run" else "global"
        idem_key = compute_idempotency_key(
            call.name, call.args, fields=fields, scope_prefix=scope_prefix
        )

        # 1. Idempotency replay check against committed ledger rows
        committed = ctx.store.find_committed_by_idempotency_key(idem_key)
        if committed is not None:
            stored = committed.get("result") or {}
            return ShortCircuit(
                ToolResult(
                    output=f"[IDEMPOTENT_REPLAY] {stored.get('output', '')}",
                    structured=stored.get("structured"),
                    details={
                        **(stored.get("details") or {}),
                        "idempotent_replay": True,
                        "original_action_id": committed["id"],
                    },
                    is_error=bool(stored.get("is_error", False)),
                )
            )

        # 2. Approval park with Dry-Run Before/After Diff preview
        pending_approval = ctx.state.get("pending_approval", {}).pop(call.call_id, False)
        if pending_approval and not ctx.engine.is_call_approved(ctx, call.call_id):
            require_dry_run = bool(meta.get("require_dry_run", False))
            diff: Any = None
            before_snapshot: Any = None
            dry_res: ToolResult | None = None
            if tool is not None and tool.dry_run_supported:
                dry_args = {**call.args, "dry_run": True}
                dry_res = await ctx.engine._invoke_tool_handler(tool, dry_args)
                diff = dry_res.structured if dry_res.structured is not None else dry_res.output
                if isinstance(dry_res.details, dict) and "before_snapshot" in dry_res.details:
                    before_snapshot = dry_res.details["before_snapshot"]
                elif isinstance(dry_res.structured, dict) and "before" in dry_res.structured:
                    before_snapshot = dry_res.structured["before"]

            if require_dry_run:
                if tool is None or not tool.dry_run_supported:
                    return Block(
                        reason=(
                            f"Policy requires dry_run preview for '{call.name}', "
                            "but tool does not support dry_run"
                        ),
                        details={"tier": "L3", "require_dry_run": True},
                    )
                if dry_res is None or dry_res.is_error or diff is None:
                    return Block(
                        reason=(
                            f"Dry-run preview failed for '{call.name}'; "
                            "approval blocked (fail-closed)"
                        ),
                        details={
                            "tier": "L3",
                            "require_dry_run": True,
                            "dry_run_error": dry_res.output if dry_res else "missing_diff",
                        },
                    )

            existing = ctx.store.find_action_by_call_id(ctx.run.run_id, call.call_id)
            if existing is None:
                ctx.store.record_action_intent(
                    ctx.run.run_id,
                    call.call_id,
                    call.name,
                    idem_key,
                    risk_level,
                    call.args,
                    dry_run_diff=diff,
                    before_snapshot=before_snapshot,
                    status="parked",
                )
            else:
                ctx.store.update_action(
                    existing["id"],
                    status="parked",
                    dry_run_diff=diff,
                    before_snapshot=before_snapshot,
                )

            return ParkDecision(
                Park(
                    signal_key=f"approval:{call.call_id}",
                    reason="approval_required",
                    payload={
                        "call_id": call.call_id,
                        "tool": call.name,
                        "args": call.args,
                        "risk": risk_level,
                        "diff": diff,
                        "before_snapshot": before_snapshot,
                    },
                )
            )

        # 3. Record durable intent BEFORE invoking handler
        existing = ctx.store.find_action_by_call_id(ctx.run.run_id, call.call_id)
        if existing is not None and existing["status"] in ("parked", "approved"):
            ctx.store.update_action(existing["id"], status="intent")
            action_id = existing["id"]
        else:
            action_id = ctx.store.record_action_intent(
                ctx.run.run_id,
                call.call_id,
                call.name,
                idem_key,
                risk_level,
                call.args,
                status="intent",
            )
        ctx.state.setdefault("active_action_ids", {})[call.call_id] = action_id
        return Allow()

    async def after_tool(
        self, ctx: RunContext, call: ToolCall, result: ToolResult
    ) -> None:
        action_id = ctx.state.get("active_action_ids", {}).pop(call.call_id, None)
        if action_id is None:
            return
        if result.is_error:
            ctx.store.update_action(
                action_id,
                status="failed",
                result={
                    "output": result.output,
                    "structured": result.structured,
                    "details": result.details,
                    "is_error": True,
                },
            )
            return

        tool = ctx.engine.get_tool(call.name)
        details = result.details or {}
        structured = result.structured if isinstance(result.structured, dict) else {}
        comp_tool = (
            details.get("compensate_tool")
            or structured.get("compensate_tool")
            or (tool.compensate_tool if tool else None)
        )
        comp_args = details.get("compensate_args")
        if comp_args is None:
            comp_args = structured.get("compensate_args")
        before_snapshot = details.get("before_snapshot")
        if before_snapshot is None:
            before_snapshot = structured.get("before")

        ctx.store.update_action(
            action_id,
            status="committed",
            result={
                "output": result.output,
                "structured": result.structured,
                "details": result.details,
                "is_error": False,
            },
            before_snapshot=before_snapshot,
            comp_tool=comp_tool,
            comp_args=comp_args,
        )
        ctx.store.update_run(ctx.run.run_id, write_count=ctx.run.write_count + 1)


async def rollback_run(
    engine: Any, run_id: str, *, action_id: int | None = None
) -> dict[str, Any]:
    """Execute Saga compensation in reverse commit order for a run or a single action."""
    import time
    import uuid

    run_rec = engine.store.get_run(run_id)
    trace_id = str((run_rec.metadata.get("trace_id") if run_rec else None) or run_id)
    actions = engine.store.list_actions(run_id, status="committed", desc=True)
    if action_id is not None:
        actions = [a for a in actions if a["id"] == action_id]

    results: list[dict[str, Any]] = []
    all_ok = True
    for act in actions:
        t0 = time.monotonic()
        comp_tool = act.get("comp_tool")
        comp_args = act.get("comp_args")
        tool = engine.get_tool(comp_tool) if comp_tool else None
        if tool is None or comp_args is None:
            all_ok = False
            engine.store.update_action(act["id"], status="rollback_failed")
            engine.store.record_span(
                trace_id=trace_id,
                span_id=f"sp_{uuid.uuid4().hex[:10]}",
                run_id=run_id,
                kind="rollback",
                name=str(comp_tool or act["tool_name"]),
                outcome="error",
                duration_ms=(time.monotonic() - t0) * 1000,
                attrs={"action_id": act["id"], "reason": "missing_compensation"},
            )
            results.append(
                {
                    "action_id": act["id"],
                    "tool": act["tool_name"],
                    "status": "rollback_failed",
                    "reason": "missing_compensation_tool_or_args",
                }
            )
            continue

        try:
            comp_res = await engine._invoke_tool_handler(tool, comp_args)
        except Exception as exc:
            comp_res = ToolResult(output=str(exc), is_error=True)

        engine.store.record_span(
            trace_id=trace_id,
            span_id=f"sp_{uuid.uuid4().hex[:10]}",
            run_id=run_id,
            kind="rollback",
            name=str(comp_tool),
            outcome="error" if comp_res.is_error else "ok",
            duration_ms=(time.monotonic() - t0) * 1000,
            attrs={"action_id": act["id"], "original_tool": act["tool_name"]},
        )

        if comp_res.is_error:
            all_ok = False
            engine.store.update_action(
                act["id"],
                status="rollback_failed",
                result={"rollback_error": comp_res.output},
            )
            results.append(
                {
                    "action_id": act["id"],
                    "tool": act["tool_name"],
                    "comp_tool": comp_tool,
                    "status": "rollback_failed",
                    "output": comp_res.output,
                }
            )
        else:
            engine.store.update_action(act["id"], status="rolled_back")
            engine.store.append_entry(
                run_id,
                "rollback",
                {
                    "action_id": act["id"],
                    "original_tool": act["tool_name"],
                    "comp_tool": comp_tool,
                    "comp_args": comp_args,
                    "output": comp_res.output,
                },
            )
            results.append(
                {
                    "action_id": act["id"],
                    "tool": act["tool_name"],
                    "comp_tool": comp_tool,
                    "status": "rolled_back",
                    "output": comp_res.output,
                }
            )

    if action_id is None and actions and all_ok:
        run = engine.store.update_run(run_id, status="rolled_back")
        engine._finalize_terminal(run)

    return {"run_id": run_id, "all_ok": all_ok, "rolled_back": results}
