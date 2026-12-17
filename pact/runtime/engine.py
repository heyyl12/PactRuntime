"""Minimal durable microkernel: Commit-Before-Execute, Park/Signal, and Extension hooks."""
from __future__ import annotations

import copy
import inspect
import json
import logging
import time
import uuid
from collections.abc import Callable
from typing import Any

from jsonschema import Draft202012Validator
from referencing import Registry

from .llm import LLMProvider
from .projection import build_messages, convert_to_llm, request_usage
from .recovery import find_unresolved_calls, recover_interrupted_intents
from .store import TERMINAL_STATUSES, SqliteStore
from .types import (
    Allow,
    BaseExtension,
    Block,
    Continue,
    End,
    Entry,
    Extension,
    InjectMessage,
    InputContinue,
    InputHandle,
    InputTransform,
    LLMResponse,
    ModelView,
    Park,
    ParkDecision,
    ParkTurn,
    RunContext,
    RunRecord,
    ShortCircuit,
    ToolCall,
    ToolDef,
    ToolExecution,
    ToolResult,
    TriggerType,
    TurnInfo,
)


def _checked_tool(tool: ToolDef) -> tuple[ToolDef, Draft202012Validator]:
    schema = copy.deepcopy(tool.input_schema)
    Draft202012Validator.check_schema(schema)
    return tool, Draft202012Validator(schema, registry=Registry())


def _validate_tool_args(args: Any, validator: Draft202012Validator) -> str | None:
    if not isinstance(args, dict):
        return "tool arguments must be a JSON object"
    try:
        json.dumps(args, allow_nan=False)
        err = next(validator.iter_errors(args), None)
        if err:
            path = ".".join(map(str, err.path)) or "input"
            return f"{path}: {err.message}"
        return None
    except Exception as exc:
        return f"schema validation failed: {exc}"


class PactEngine:
    """Durable agent runtime microkernel with orthogonal extension hooks."""

    def __init__(
        self,
        store: SqliteStore,
        llm: LLMProvider,
        extensions: list[Extension] | None = None,
        base_system_prompt: str = "",
        max_loop_turns: int = 50,
        on_event: Callable[[str, dict[str, Any]], None] | None = None,
        redact_pii: bool = True,
    ) -> None:
        self.store = store
        self.llm = llm
        self.base_system_prompt = base_system_prompt
        self.max_loop_turns = max_loop_turns
        self.on_event = on_event
        self.redact_pii = redact_pii
        self._extensions: list[Extension] = []
        self._hooks: dict[str, list[Callable]] = {name: [] for name in (
            "context", "memory_recall", "memory_commit", "before_model", "output_budget",
            "before_write", "prepare_write", "tool_allowed",
        )}
        self._tools: dict[str, tuple[ToolDef, Draft202012Validator]] = {}
        self.tool_dependencies: dict[str, tuple[str, ...]] = {}
        self._run_states: dict[str, dict[str, Any]] = {}
        for ext in extensions or []:
            self.register_extension(ext)

    def _emit(self, event_type: str, data: dict[str, Any]) -> None:
        if self.on_event is None:
            return
        try:
            self.on_event(event_type, data)
        except Exception:
            logging.getLogger(__name__).exception("Event observer failed: %s", event_type)

    def _record_entry(self, run_id: str, kind: str, content: dict[str, Any]) -> Entry:
        entry = self.store.append_entry(run_id, kind, content)
        self._emit(
            "entry",
            {
                "run_id": run_id,
                "seq": entry.seq,
                "kind": entry.kind,
                "content": entry.content,
                "created_at": entry.created_at,
            },
        )
        return entry

    def register_extension(self, ext: Extension) -> None:
        # Check the full batch before installing any tools or hooks.
        tools = getattr(ext, "tools", None) or ()
        self._tools.update({t.name: _checked_tool(t) for t in tools})
        for name, hooks in self._hooks.items():
            hook = getattr(ext, name, None)
            if callable(hook) and getattr(hook, "__func__", hook) is not getattr(BaseExtension, name, None):
                hooks.append(hook)
        self._extensions.append(ext)
        # Advisory only. Dependencies never make a tool eligible for execution.
        self.tool_dependencies.update(getattr(ext, "tool_dependencies", {}))

    def register_tool(self, tool: ToolDef) -> None:
        self._tools[tool.name] = _checked_tool(tool)

    def get_tool(self, name: str) -> ToolDef | None:
        entry = self._tools.get(name)
        return entry[0] if entry else None

    def all_tools(self) -> list[ToolDef]:
        return [tool for tool, _ in self._tools.values()]

    def get_extension(self, ext_type: type) -> Any:
        for ext in self._extensions:
            if isinstance(ext, ext_type):
                return ext
        return None

    def _get_run_state(self, run_id: str) -> dict[str, Any]:
        return self._run_states.setdefault(run_id, {})

    def is_call_approved(self, ctx: RunContext, call_id: str) -> bool:
        """Check durable approval truth (entries + action_ledger) with in-memory cache."""
        if call_id in ctx.state.get("approved_calls", set()):
            return True
        if any(
            e.kind == "approval_granted" and e.content.get("call_id") == call_id
            for e in ctx.entries
        ):
            ctx.state.setdefault("approved_calls", set()).add(call_id)
            return True
        row = self.store.find_action_by_call_id(ctx.run.run_id, call_id)
        if row is not None and row["status"] == "approved":
            ctx.state.setdefault("approved_calls", set()).add(call_id)
            return True
        return False

    def submit_with_created(
        self,
        input_text: str,
        *,
        request_id: str | None = None,
        trigger_type: TriggerType = "chat",
        run_id: str | None = None,
        parent_run_id: str | None = None,
        notify_signal: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> tuple[RunRecord, bool]:
        """Durably admit a new run (idempotent on request_id) or append takeover input."""
        if run_id is not None:
            existing = self.store.get_run(run_id)
            if existing is None:
                raise KeyError(f"Unknown run_id: {run_id}")
            if existing.status == "running":
                raise ValueError("Wait for the current turn to stop before taking over")
            self._close_unresolved_tool_calls(
                run_id,
                reason="Superseded by human takeover instruction.",
                ledger_status="cancelled",
            )
            self._record_entry(run_id, "user", {"text": input_text})
            updated = self.store.update_run(
                run_id,
                status="queued",
                parked_signal_key=None,
                parked_deadline_ts=None,
                parked_payload=None,
                error=None,
            )
            self._emit("run_status", {"run_id": run_id, "status": updated.status})
            return updated, False

        run_meta = dict(metadata or {})
        if "trace_id" not in run_meta:
            if parent_run_id:
                parent = self.store.get_run(parent_run_id)
                if parent and parent.metadata.get("trace_id"):
                    run_meta["trace_id"] = parent.metadata["trace_id"]
                else:
                    run_meta["trace_id"] = f"tr_{uuid.uuid4().hex[:12]}"
            else:
                run_meta["trace_id"] = f"tr_{uuid.uuid4().hex[:12]}"

        run, created = self.store.create_or_get_run(
            request_id=request_id,
            trigger_type=trigger_type,
            parent_run_id=parent_run_id,
            notify_signal=notify_signal,
            model=getattr(self.llm, "model", None),
            metadata=run_meta,
            initial_user_text=input_text,
        )
        if created:
            self._emit("run_status", {"run_id": run.run_id, "status": run.status})
        return run, created

    def submit(
        self,
        input_text: str,
        *,
        request_id: str | None = None,
        trigger_type: TriggerType = "chat",
        run_id: str | None = None,
        parent_run_id: str | None = None,
        notify_signal: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> RunRecord:
        """Durably admit a new run (idempotent on request_id) or append human takeover input."""
        run, _ = self.submit_with_created(
            input_text,
            request_id=request_id,
            trigger_type=trigger_type,
            run_id=run_id,
            parent_run_id=parent_run_id,
            notify_signal=notify_signal,
            metadata=metadata,
        )
        return run

    def signal(
        self, run_id: str, signal_key: str, payload: dict[str, Any] | None = None
    ) -> str:
        """Deliver an external durable signal (approval, takeover, child completion)."""
        data = payload or {}
        outcome = self.store.deliver_signal(run_id, signal_key, data)
        if outcome == "delivered":
            self._record_entry(
                run_id, "signal", {"signal_key": signal_key, "payload": data}
            )
        return outcome

    def _close_unresolved_tool_calls(
        self, run_id: str, *, reason: str, ledger_status: str
    ) -> None:
        entries = self.store.list_entries(run_id)
        unresolved = find_unresolved_calls(entries)
        for tc in unresolved:
            row = self.store.find_action_by_call_id(run_id, tc.call_id)
            if row is not None and row["status"] in ("parked", "approved"):
                self.store.update_action(row["id"], status=ledger_status)
            self.store.append_entry(
                run_id,
                "tool_result",
                {
                    "call_id": tc.call_id,
                    "name": tc.name,
                    "output": reason,
                    "is_error": True,
                },
            )

    def convert_to_llm(self, entries: list[Entry]) -> list[dict[str, Any]]:
        return convert_to_llm(entries, self.redact_pii)

    async def _recover_interrupted_intents(self, ctx: RunContext):
        return await recover_interrupted_intents(ctx)

    def _build_system_prompt(self, ctx: RunContext) -> None:
        ctx.view.system = self.base_system_prompt
        for ext in self._extensions:
            for section in ext.prompt_sections(ctx):
                if section:
                    ctx.view.system += ("\n\n" if ctx.view.system else "") + section

    async def _call_hook(self, hook_name: str, hook: Any, *args: Any) -> Any:
        """Invoke an observation hook; a failure is reported and skipped."""
        try:
            return await hook(*args)
        except Exception as exc:
            self._emit("extension_error", {"hook": hook_name, "error": str(exc)})
            return None

    async def _commit_memory(self, ctx: RunContext, turn_info: TurnInfo) -> None:
        for hook in self._hooks["memory_commit"]:
            await self._call_hook("memory_commit", hook, ctx, turn_info)

    async def _process_pending_input(self, ctx: RunContext) -> RunRecord | None:
        """Run ``on_input`` hooks once per user input (intent routing).

        Decisions are persisted as ``input_decision`` entries so a restart never
        re-routes an input, and inputs that already have model output are never
        re-routed either (protects interrupted tool calls during recovery).
        ``InputTransform`` records the rewritten text in the decision entry and
        ``convert_to_llm`` substitutes it, while the original user entry stays in
        the audit transcript; ``InputHandle`` answers without a model call and
        finishes the run, with the reply/status stored in the decision so an
        interrupted fast path is recovered on restart. Earlier pending inputs are
        marked superseded (dropped from the model context) and only the latest is
        routed.
        """
        run_id = ctx.run.run_id
        ctx.refresh()
        handled_decision = next(
            (
                e
                for e in reversed(ctx.entries)
                if e.kind == "input_decision" and e.content.get("action") == "handled"
                and not any(u.kind == "user" and u.seq > e.seq for u in ctx.entries)
            ),
            None,
        )
        if handled_decision is not None:
            # A handled decision is the commit point for a fast-path answer. If the
            # process died before the reply/status writes, finish them now instead of
            # falling through to the model.
            dc = handled_decision.content
            has_reply = any(
                e.kind == "assistant" and (e.seq or 0) > (handled_decision.seq or 0)
                for e in ctx.entries
            )
            if not has_reply:
                self._record_entry(
                    run_id,
                    "assistant",
                    {"text": str(dc.get("response", "")), "tool_calls": []},
                )
            run = self.store.update_run(
                run_id,
                status=str(dc.get("status", "completed")),
                error=dc.get("error"),
            )
            return self._finalize_terminal(run)
        decided = {
            e.content.get("user_seq")
            for e in ctx.entries
            if e.kind == "input_decision"
        }
        assistant_seqs = [
            e.seq for e in ctx.entries if e.kind == "assistant" and e.seq is not None
        ]
        pending = [
            e
            for e in ctx.entries
            if e.kind == "user"
            and e.seq not in decided
            and not any(a > (e.seq or 0) for a in assistant_seqs)
        ]
        if not pending:
            return None

        # Only the latest pending input is routed; earlier pending inputs are
        # superseded (and therefore excluded from the model context).
        for stale in pending[:-1]:
            self._record_entry(
                run_id,
                "input_decision",
                {"user_seq": stale.seq, "action": "superseded"},
            )
        user_entry = pending[-1]
        original = str(user_entry.content.get("text", ""))
        text = original
        intent: str | None = None
        handled: InputHandle | None = None
        try:
            for ext in self._extensions:
                hook = getattr(ext, "on_input", None)
                if not callable(hook):
                    continue
                decision = await hook(ctx, text, ctx.run.trigger_type)
                if isinstance(decision, InputTransform):
                    text = str(decision.text)
                    intent = decision.intent or intent
                elif isinstance(decision, InputHandle):
                    handled = decision
                    intent = decision.intent or intent
                    break
                elif isinstance(decision, InputContinue):
                    intent = decision.intent or intent
        except Exception as exc:
            run = self.store.update_run(
                run_id, status="failed", error=f"input hook failed: {exc}"
            )
            return self._finalize_terminal(run)

        action = (
            "handled"
            if handled is not None
            else ("transform" if text != original else "continue")
        )
        decision_content: dict[str, Any] = {
            "user_seq": user_entry.seq,
            "action": action,
            "intent": intent,
            "text": text,
        }
        if handled is not None:
            # Store the reply/status with the decision so a crash between this write
            # and the writes below is recovered by the restart path above.
            if handled.local_only:
                decision_content["local_only"] = True
            decision_content.update(
                {
                    "response": str(handled.response),
                    "status": handled.status,
                    "error": handled.error,
                }
            )
        self._record_entry(run_id, "input_decision", decision_content)
        if handled is not None:
            self._record_entry(
                run_id, "assistant", {"text": str(handled.response), "tool_calls": []}
            )
            run = self.store.update_run(
                run_id, status=handled.status, error=handled.error
            )
            return self._finalize_terminal(run)
        return None

    def _tool_allowed(self, ctx: RunContext, tool: ToolDef) -> bool:
        return all(check(ctx, tool) is True for check in self._hooks["tool_allowed"])

    def tool_schemas(self, ctx: RunContext) -> list[dict[str, Any]]:
        schemas: list[dict[str, Any]] = []
        for t, _ in self._tools.values():
            if not self._tool_allowed(ctx, t):
                continue
            # The disposable model view must never expose the validator's private schema.
            schema = t.input_schema
            if t.dry_run_supported and isinstance(schema, dict):
                schema = copy.deepcopy(schema)
                props = schema.get("properties")
                if isinstance(props, dict):
                    props.pop("dry_run", None)
                req = schema.get("required")
                if isinstance(req, list) and "dry_run" in req:
                    schema["required"] = [r for r in req if r != "dry_run"]
            schemas.append(
                {
                    "name": t.name,
                    "description": t.description,
                    "input_schema": schema,
                }
            )
        return schemas

    async def _invoke_tool_handler(
        self, tool: ToolDef, args: dict[str, Any], *, operation_id: str | None = None
    ) -> ToolResult:
        if operation_id and tool.keyed_handler:
            res = tool.keyed_handler(args, operation_id)
        else:
            res = tool.handler(args)
        if inspect.isawaitable(res):
            res = await res
        return res if isinstance(res, ToolResult) else ToolResult(output=str(res))

    async def _prepare_call(self, ctx: RunContext, call: ToolCall, tool: ToolDef):
        if not self._tool_allowed(ctx, tool):
            return Block(f"Tool '{tool.name}' is unavailable for the current input")
        preview = tool.dry_run_supported and call.args.get("dry_run") is True
        ctx.execution = ToolExecution(
            risk=tool.risk_hint,
            mutation=not preview and bool(tool.risk_hint in ("L1", "L2") or
                tool.replay != "safe" or tool.dry_run_supported or tool.compensate_tool),
        )
        for ext in self._extensions:
            decision = await ext.before_tool(ctx, call)
            if not isinstance(decision, Allow):
                return decision
        if ctx.execution.mutation and not preview:
            for check in self._hooks["before_write"]:
                decision = check(ctx, call)
                if not isinstance(decision, Allow):
                    return decision
            for prepare in self._hooks["prepare_write"]:
                decision = await prepare(ctx, call)
                if not isinstance(decision, Allow):
                    return decision
        if ctx.execution.approval:
            if ctx.execution.require_dry_run:
                return Block("Required dry-run preview unavailable")
            return ParkDecision(ctx.execution.approval)
        return Allow()

    async def _execute_call(
        self,
        ctx: RunContext,
        call: ToolCall,
        parent_span_id: str | None = None,
    ) -> tuple[ToolResult | None, Park | None]:
        """Run validation, before_tool hooks, intent commit, execution, and after_tool hooks."""
        t0 = time.monotonic()
        span_id = f"sp_{uuid.uuid4().hex[:10]}"
        trace_id = str(ctx.run.metadata.get("trace_id") or ctx.run.run_id)

        def _rec_span(outcome: str, attrs: dict[str, Any] | None = None) -> None:
            self.store.record_span(
                trace_id=trace_id,
                span_id=span_id,
                parent_span_id=parent_span_id,
                run_id=ctx.run.run_id,
                kind="tool",
                name=call.name,
                outcome=outcome,
                duration_ms=(time.monotonic() - t0) * 1000,
                attrs={"call_id": call.call_id, **(attrs or {})},
            )

        def finish(res: ToolResult, outcome: str) -> tuple[ToolResult, None]:
            self._record_entry(ctx.run.run_id, "tool_result", {
                "call_id": call.call_id, "name": call.name, "output": res.output,
                "structured": res.structured, "details": res.details, "is_error": res.is_error,
            })
            _rec_span(outcome)
            return res, None

        registered = self._tools.get(call.name)
        if registered is None:
            return finish(ToolResult(f"Unknown tool: {call.name}", is_error=True), "error")
        tool, validator = registered
        err = _validate_tool_args(call.args, validator)
        if err:
            return finish(ToolResult(f"Invalid arguments for {call.name}: {err}", is_error=True), "error")
        ctx.refresh()
        decision = await self._prepare_call(ctx, call, tool)
        if isinstance(decision, ShortCircuit):
            replay = (decision.result.details or {}).get("idempotent_replay")
            return finish(decision.result, "idempotent_replay" if replay else "short_circuit")
        if isinstance(decision, Block):
            self._record_entry(ctx.run.run_id, "policy_block", {
                "call_id": call.call_id, "name": call.name,
                "reason": decision.reason, "details": decision.details,
            })
            return finish(ToolResult(f"Action blocked: {decision.reason}", details=decision.details,
                                     is_error=True), "blocked")
        if isinstance(decision, ParkDecision):
            _rec_span("parked", {"signal_key": decision.park.signal_key})
            return None, decision.park

        operation_id = f"{ctx.run.run_id}:{call.call_id}" if tool.keyed_handler else None
        self._record_entry(ctx.run.run_id, "tool_intent", {
            "call_id": call.call_id, "name": call.name, "args": call.args,
            "replay": tool.replay, "operation_id": operation_id,
            "read_only": tool.read_only and not ctx.execution.mutation and ctx.execution.risk == "L0",
        })
        try:
            result = await self._invoke_tool_handler(tool, call.args, operation_id=operation_id)
        except Exception as exc:
            result = ToolResult(output=f"Tool execution error: {exc}", is_error=True,
                                details={"uncertain": ctx.execution.mutation})
        ctx.refresh()
        for ext in self._extensions:
            await ext.after_tool(ctx, call, result)
        if ctx.execution.mutation and not result.is_error and ctx.execution.action_id is None:
            with self.store.transaction():
                ctx.run = self.store.update_run(ctx.run.run_id, write_count=ctx.run.write_count + 1)
                return finish(result, "ok")
        ctx.run = self.store.get_run(ctx.run.run_id) or ctx.run
        return finish(result, "error" if result.is_error else "ok")

    def _park_run(self, run_id: str, park: Park, *, kind: str, extra: dict[str, Any] | None = None) -> RunRecord:
        payload = {**park.payload, "kind": kind, "reason": park.reason}
        if extra:
            payload.update(extra)
        with self.store.transaction():
            self._record_entry(
                run_id,
                "park",
                {
                    "signal_key": park.signal_key,
                    "reason": park.reason,
                    "payload": payload,
                    "deadline_ts": park.deadline_ts,
                },
            )
            run = self.store.update_run(
                run_id,
                status="parked",
                parked_signal_key=park.signal_key,
                parked_deadline_ts=park.deadline_ts,
                parked_payload=payload,
            )
        self._emit("run_status", {"run_id": run_id, "status": "parked"})
        return run

    def _finalize_terminal(self, run: RunRecord) -> RunRecord:
        self._run_states.pop(run.run_id, None)
        self._emit("run_status", {"run_id": run.run_id, "status": run.status})
        if run.status in TERMINAL_STATUSES and run.parent_run_id and run.notify_signal:
            entries = self.store.list_entries(run.run_id)
            final_text = ""
            for e in reversed(entries):
                if e.kind == "assistant" and e.content.get("text"):
                    final_text = e.content["text"]
                    break
            self.signal(
                run.parent_run_id,
                run.notify_signal,
                {
                    "child_run_id": run.run_id,
                    "status": run.status,
                    "final_output": final_text,
                    "error": run.error,
                },
            )
        return run

    async def step_or_run(
        self, run_id: str, *, now_ts: float | None = None
    ) -> RunRecord:
        """Advance a queued, running, or woken parked run until completion, park, or halt."""
        run = self.store.get_run(run_id)
        if run is None:
            raise KeyError(f"Unknown run_id: {run_id}")
        if run.status in TERMINAL_STATUSES:
            self._run_states.pop(run_id, None)
            return run

        ctx = RunContext(
            run=run,
            entries=self.store.list_entries(run_id),
            store=self.store,
            engine=self,
            state=self._get_run_state(run_id),
        )

        if run.status == "parked":
            resumed = self.store.resume_parked_run(run_id, now_ts)
            if resumed is None:
                return run
            if resumed.status in TERMINAL_STATUSES:
                return self._finalize_terminal(resumed)
            ctx.run = resumed
            ctx.refresh()
        else:
            ctx.run = self.store.update_run(run_id, status="running")
        ctx.state["approved_calls"] = {
            e.content["call_id"] for e in ctx.entries if e.kind == "approval_granted"
        }
        self._emit("run_status", {"run_id": run_id, "status": "running"})

        # Input hooks (intent routing / fast-path handling) run before the first model call.
        handled = await self._process_pending_input(ctx)
        if handled is not None:
            return handled

        # Recover any tool calls interrupted mid-turn (or remaining after approval wake).
        recovered = await self._recover_interrupted_intents(ctx)
        if isinstance(recovered, Park):
            return self._park_run(
                run_id,
                recovered,
                kind="tool_approval",
                extra={
                    "call_id": recovered.payload.get("call_id"),
                    "tool_name": recovered.payload.get("tool"),
                },
            )

        for _ in range(self.max_loop_turns):
            ctx.run = self.store.get_run(run_id) or ctx.run
            ctx.refresh()
            try:
                ctx.view = ModelView(tools=self.tool_schemas(ctx))
                for check in self._hooks["before_model"]:
                    decision = await check(ctx)
                    if isinstance(decision, ParkTurn):
                        return self._park_run(run_id, decision.park, kind="turn_park")
                    if isinstance(decision, End):
                        run = self.store.update_run(run_id, status=decision.status, error=decision.reason)
                        return self._finalize_terminal(run)
                response, span_id = await self._generate(ctx)
            except Exception as exc:
                run = self.store.update_run(run_id, status="failed", error=str(exc))
                return self._finalize_terminal(run)
            stopped = await self._execute_turn(ctx, response, span_id)
            if stopped is not None:
                return stopped

        run = self.store.update_run(
            run_id, status="halted", error="max_loop_turns_exceeded"
        )
        return self._finalize_terminal(run)

    async def _generate(self, ctx: RunContext) -> tuple[LLMResponse, str]:
        run_id = ctx.run.run_id
        self._build_system_prompt(ctx)
        llm_messages = await build_messages(ctx)
        usage = request_usage(ctx.view, llm_messages)

        trace_id = str(ctx.run.metadata.get("trace_id") or run_id)
        llm_span_id = f"sp_{uuid.uuid4().hex[:10]}"
        llm_t0 = time.monotonic()
        model_name = str(getattr(self.llm, "model", "llm") or "llm")
        try:
            if ctx.view.input_limit and usage["estimated_input"] > ctx.view.input_limit:
                raise ValueError(f"Model input exceeds budget after compaction: "
                                 f"{usage['estimated_input']} > {ctx.view.input_limit}")
            options = {}
            if self._hooks["output_budget"] and getattr(self.llm, "supports_output_limit", False):
                options["output_limit"] = min(f(ctx) for f in self._hooks["output_budget"])
            response = await self.llm.complete(
                ctx.view.system, llm_messages, ctx.view.tools, **options
            )
        except Exception as exc:
            self.store.record_span(
                trace_id=trace_id,
                span_id=llm_span_id,
                run_id=run_id,
                kind="llm",
                name=model_name,
                outcome="error",
                duration_ms=(time.monotonic() - llm_t0) * 1000,
                attrs={"error": str(exc), **usage},
            )
            raise

        self.store.record_span(
            trace_id=trace_id,
            span_id=llm_span_id,
            run_id=run_id,
            kind="llm",
            name=model_name,
            outcome="ok",
            duration_ms=(time.monotonic() - llm_t0) * 1000,
            input_tokens=response.input_tokens,
            output_tokens=response.output_tokens,
            attrs={"tool_calls": [tc.name for tc in response.tool_calls], **usage},
        )

        # Provider call IDs are scoped to a response. Durable actions need run-wide IDs.
        seen = {tc["call_id"] for e in ctx.entries if e.kind == "assistant"
                for tc in e.content.get("tool_calls", [])}
        for tc in response.tool_calls:
            if not tc.call_id or tc.call_id in seen:
                tc.call_id = f"call_{uuid.uuid4().hex[:20]}"
            seen.add(tc.call_id)
        serialized_calls = [
            {"call_id": tc.call_id, "name": tc.name, "args": tc.args}
            for tc in response.tool_calls
        ]
        # Commit-Before-Execute: persist assistant intent before invoking tools.
        with self.store.transaction():
            self._record_entry(
                run_id,
                "assistant",
                {
                    "text": response.text,
                    "tool_calls": serialized_calls,
                    "input_tokens": response.input_tokens,
                    "output_tokens": response.output_tokens,
                },
            )
            ctx.run = self.store.update_run(
                run_id,
                step_count=ctx.run.step_count + 1,
                input_tokens=ctx.run.input_tokens + response.input_tokens,
                output_tokens=ctx.run.output_tokens + response.output_tokens,
            )

        return response, llm_span_id

    async def _execute_turn(
        self, ctx: RunContext, response: LLMResponse, llm_span_id: str
    ) -> RunRecord | None:
        run_id = ctx.run.run_id
        turn_results: list[tuple[ToolCall, ToolResult]] = []
        for call in response.tool_calls:
            res, park = await self._execute_call(
                ctx, call, parent_span_id=llm_span_id
            )
            if park is not None:
                # A parked turn is finalized at the suspension boundary:
                # memory_commit sees the work done so far; on resume the
                # pending tool call is recovered before the next model turn.
                ctx.refresh()
                await self._commit_memory(
                    ctx,
                    TurnInfo(
                        step=ctx.run.step_count,
                        response=response,
                        tool_results=turn_results,
                    ),
                )
                return self._park_run(
                    run_id,
                    park,
                    kind="tool_approval",
                    extra={"call_id": call.call_id, "tool_name": call.name},
                )
            assert res is not None
            turn_results.append((call, res))

        ctx.refresh()
        turn_info = TurnInfo(
            step=ctx.run.step_count,
            response=response,
            tool_results=turn_results,
        )
        decision = Continue()
        for ext in self._extensions:
            ext_dec = await ext.finish_turn(ctx, turn_info)
            if not isinstance(ext_dec, Continue):
                decision = ext_dec
                break

        await self._commit_memory(ctx, turn_info)

        if isinstance(decision, ParkTurn):
            return self._park_run(run_id, decision.park, kind="turn_park")
        if isinstance(decision, End):
            run = self.store.update_run(
                run_id,
                status=decision.status,
                error=decision.reason or None,
            )
            return self._finalize_terminal(run)
        if isinstance(decision, InjectMessage):
            self._record_entry(
                run_id, "user" if decision.as_user else "system_note", {"text": decision.content}
            )
            return None

        if not response.tool_calls:
            run = self.store.update_run(run_id, status="completed")
            return self._finalize_terminal(run)

        return None

    async def resume_all(self, *, now_ts: float | None = None) -> list[RunRecord]:
        """Resume all queued, interrupted, or woken parked runs from durable storage."""
        runs = self.store.list_resumable_runs(now_ts=now_ts)
        results: list[RunRecord] = []
        for run in runs:
            results.append(await self.step_or_run(run.run_id, now_ts=now_ts))
        return results
