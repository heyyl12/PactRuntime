"""Transaction & Saga Rollback extension: idempotency ledger, Dry-Run Park, and reverse compensation."""
from __future__ import annotations

import hashlib
import json
from typing import Any

from pact.runtime.types import (
    Allow,
    BaseExtension,
    Block, Continue, End,
    HookDecision,
    ParkDecision,
    RunContext,
    ShortCircuit,
    ToolCall,
    ToolDef,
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
        compensate_on_failure: bool = False,
        idempotency_fields_by_tool: dict[str, list[str]] | None = None,
    ) -> None:
        self.compensate_on_failure = compensate_on_failure
        self.idempotency_scope = idempotency_scope
        self.idempotency_fields_by_tool = idempotency_fields_by_tool or {}

    def tool_allowed(self, ctx: RunContext, tool: ToolDef) -> bool:
        # Automatic rollback owns its inverse operations. A model-issued inverse
        # would create a second write with no compensation of its own.
        if not self.compensate_on_failure:
            return True
        if "saga_inverses" not in ctx.state:
            ctx.state["saga_inverses"] = {
                t.compensate_tool for t in ctx.engine.all_tools() if t.compensate_tool and t.compensate_tool != t.name
            }
        return tool.name not in ctx.state["saga_inverses"]

    async def before_model(self, ctx: RunContext) -> Continue | End:
        """Optional all-or-compensate mode for a single workflow per run."""
        if ctx.store.list_actions(ctx.run.run_id, status="uncertain"):
            return End("action_outcome_unknown", status="halted")
        if not self.compensate_on_failure:
            return Continue()
        rows = ctx.store.list_actions(ctx.run.run_id)
        if not any(row["status"] == "failed" for row in rows):
            return Continue()
        if not any(row["status"] in ("committed", "rolled_back", "rollback_failed") for row in rows):
            return End("action_failed", status="failed")
        result = await rollback_run(ctx.engine, ctx.run.run_id, finalize=False)
        if not result["all_ok"]:
            return End("compensation_failed", status="failed")
        return End(status="rolled_back")

    # Ledger reservation runs only after all policy and budget checks.
    async def prepare_write(self, ctx: RunContext, call: ToolCall) -> HookDecision:
        if ctx.store.list_actions(ctx.run.run_id, status="uncertain"):
            return Block(reason="Earlier write outcome unknown; reconcile before continuing")
        if self.compensate_on_failure and ctx.store.list_actions(ctx.run.run_id, status="failed"):
            return Block(reason="Earlier write failed; workflow stopped")
        plan = ctx.execution
        scope = plan.idempotency_scope or self.idempotency_scope
        key = compute_idempotency_key(
            call.name, call.args,
            fields=plan.idempotency_fields or self.idempotency_fields_by_tool.get(call.name),
            scope_prefix=ctx.run.run_id if scope == "run" else "global",
        )
        prior = ctx.store.active_action(key)
        if prior and prior["status"] == "committed":
            return self._duplicate(ctx, prior, call)
        preview = plan.approval
        diff = before = None
        if preview:
            tool = ctx.engine.get_tool(call.name)
            if tool and tool.dry_run_supported:
                try:
                    dry = await ctx.engine._invoke_tool_handler(tool, {**call.args, "dry_run": True})
                except Exception as exc:
                    return Block(reason=f"Dry-run preview failed: {exc}")
                if dry.is_error:
                    return Block(reason=f"Dry-run preview failed: {dry.output}")
                diff = dry.structured if dry.structured is not None else dry.output
                before = (dry.details or {}).get("before_snapshot")
                if before is None and isinstance(diff, dict):
                    before = diff.get("before")
            if plan.require_dry_run and not diff:
                return Block(reason="Required dry-run preview unavailable")
            preview.payload.update(diff=diff, before_snapshot=before)

        # Recheck under a write transaction after any asynchronous preview.
        with ctx.store.transaction():
            prior = ctx.store.active_action(key)
            if prior:
                if (prior["run_id"], prior["call_id"]) != (ctx.run.run_id, call.call_id) or prior["status"] in ("committed", "uncertain"):
                    return self._duplicate(ctx, prior, call)
                if prior["args"] != call.args or prior["tool_name"] != call.name:
                    return Block(reason="Persisted action arguments changed")
                if not preview and prior["status"] == "parked":
                    return Block(reason="Action is still waiting for approval")
                action_id = prior["id"]
                ctx.store.update_action(action_id, status="parked" if preview else "intent",
                                        dry_run_diff=diff, before_snapshot=before)
            else:
                action_id = ctx.store.record_action_intent(
                    ctx.run.run_id, call.call_id, call.name, key, plan.risk, call.args,
                    dry_run_diff=diff, before_snapshot=before, status="parked" if preview else "intent",
                )
            if preview:
                return ParkDecision(preview)
            plan.action_id = action_id
        return Allow()

    @staticmethod
    def _duplicate(ctx: RunContext, row: dict, call: ToolCall) -> ShortCircuit:
        # Retain business-wide deduplication without sharing another user's receipt.
        actor = ctx.run.metadata.get("actor")
        if actor and row["run_id"] != ctx.run.run_id:
            original = ctx.store.get_run(row["run_id"])
            if not original or original.metadata.get("actor") != actor:
                return ShortCircuit(ToolResult("Action already reserved by another run.", is_error=True))
        if row["status"] != "committed":
            return ShortCircuit(ToolResult(
                output=f"Action already reserved ({row['status']}); check the original run.",
                details={"original_action_id": row["id"], "status": row["status"]}, is_error=True,
            ))
        if row["args"] != call.args:
            return ShortCircuit(ToolResult(
                output="Idempotency key conflicts with different arguments.", is_error=True,
                details={"original_action_id": row["id"], "status": "conflict"},
            ))
        result = row["result"] or {}
        return ShortCircuit(ToolResult(
            output=f"[IDEMPOTENT_REPLAY] {result.get('output', '')}",
            structured=result.get("structured"),
            details={**(result.get("details") or {}), "idempotent_replay": True,
                     "original_action_id": row["id"]},
        ))

    async def after_tool(
        self, ctx: RunContext, call: ToolCall, result: ToolResult
    ) -> None:
        action_id = ctx.execution.action_id
        if action_id is None:
            return
        if result.is_error:
            ctx.store.update_action(
                action_id,
                status="uncertain" if (result.details or {}).get("uncertain") else "failed",
                result={
                    "output": result.output,
                    "structured": result.structured,
                    "details": result.details,
                    "is_error": True,
                },
            )
            return

        self._commit(ctx.engine, ctx.run, action_id, call.name, result)

    @staticmethod
    def reconcile(engine, run_id: str, call_id: str, verified: ToolResult, *, operator: str) -> None:
        """Record a verified downstream outcome. Never invoke the external tool here."""
        with engine.store.transaction():
            row = engine.store.find_action_by_call_id(run_id, call_id)
            run = engine.store.get_run(run_id)
            if not row or row["status"] != "uncertain" or not run:
                raise ValueError("Expected an unresolved action")
            if not operator.strip() or (verified.details or {}).get("uncertain"):
                raise ValueError("A reviewer and definitive outcome are required")
            if verified.is_error:
                engine.store.update_action(row["id"], status="failed",
                                           result={"output": verified.output, "is_error": True})
            else:
                SagaExtension._commit(engine, run, row["id"], row["tool_name"], verified)
            engine.store.append_entry(run_id, "reconciled", {
                "call_id": call_id, "operator": operator, "applied": not verified.is_error,
                "output": verified.output,
            })

    @staticmethod
    def _commit(engine, run, action_id, tool_name, result):
        tool = engine.get_tool(tool_name)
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

        with engine.store.transaction():
            engine.store.update_action(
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
            engine.store.update_run(run.run_id, write_count=run.write_count + 1)


async def rollback_run(
    engine: Any, run_id: str, *, action_id: int | None = None, finalize: bool = True
) -> dict[str, Any]:
    """Execute Saga compensation in reverse commit order for a run or a single action."""
    import time
    import uuid

    run_rec = engine.store.get_run(run_id)
    trace_id = str((run_rec.metadata.get("trace_id") if run_rec else None) or run_id)
    actions = [a for a in engine.store.list_actions(run_id, desc=True)
               if a["status"] in ("committed", "rollback_failed")]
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
            comp_res = await engine._invoke_tool_handler(
                tool, comp_args, operation_id=f"rollback:{run_id}:{act['id']}"
            )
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
                result={**(act.get("result") or {}), "rollback_error": comp_res.output},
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
            with engine.store.transaction():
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

    if finalize and action_id is None and actions and all_ok:
        run = engine.store.update_run(run_id, status="rolled_back")
        engine._finalize_terminal(run)

    return {"run_id": run_id, "all_ok": all_ok, "rolled_back": results}
