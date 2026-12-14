"""Minimal durable microkernel: Commit-Before-Execute, Park/Signal, and Extension hooks."""
from __future__ import annotations

import copy
import inspect
import json
import time
import uuid
from typing import Any, Callable

from .llm import LLMProvider
from .redaction import redact_text
from .store import SqliteStore, TERMINAL_STATUSES
from .types import (
    Allow,
    Block,
    Continue,
    End,
    Entry,
    Extension,
    InjectMessage,
    Park,
    ParkDecision,
    ParkTurn,
    RunContext,
    RunRecord,
    ShortCircuit,
    ToolCall,
    ToolDef,
    ToolResult,
    TriggerType,
    TurnInfo,
)


def _validate_tool_args(args: Any, schema: dict[str, Any]) -> str | None:
    if not isinstance(args, dict):
        return "tool arguments must be a JSON object"
    try:
        from jsonschema import Draft202012Validator
        from referencing import Registry

        json.dumps(args, allow_nan=False)
        errors = sorted(
            Draft202012Validator(schema, registry=Registry()).iter_errors(args),
            key=lambda err: str(list(err.path)),
        )
        if errors:
            err = errors[0]
            path = ".".join(map(str, err.path)) or "input"
            return f"{path}: {err.message}"
        return None
    except ImportError:
        required = schema.get("required") or []
        for key in required:
            if key not in args:
                return f"input: '{key}' is a required property"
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
        self._tools: dict[str, ToolDef] = {}
        self._run_states: dict[str, dict[str, Any]] = {}
        for ext in extensions or []:
            self.register_extension(ext)

    def _emit(self, event_type: str, data: dict[str, Any]) -> None:
        if self.on_event is None:
            return
        try:
            self.on_event(event_type, data)
        except Exception:
            pass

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
        self._extensions.append(ext)
        for tool in getattr(ext, "tools", []) or []:
            self.register_tool(tool)

    def register_tool(self, tool: ToolDef) -> None:
        self._tools[tool.name] = tool

    def get_tool(self, name: str) -> ToolDef | None:
        return self._tools.get(name)

    def all_tools(self) -> list[ToolDef]:
        return list(self._tools.values())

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
        unresolved = self._find_unresolved_calls(entries)
        for tc in unresolved:
            row = self.store.find_action_by_call_id(run_id, tc.call_id)
            if row is not None and row["status"] in ("parked", "intent"):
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

    @staticmethod
    def _find_unresolved_calls(entries: list[Entry]) -> list[ToolCall]:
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

    def convert_to_llm(self, entries: list[Entry]) -> list[dict[str, Any]]:
        """Project immutable transcript entries into clean LLM protocol messages."""
        def _mask(text: str) -> str:
            return redact_text(text) if self.redact_pii else text

        messages: list[dict[str, Any]] = []
        for entry in entries:
            kind = entry.kind
            c = entry.content
            if kind == "user":
                messages.append({"role": "user", "content": _mask(c.get("text", ""))})
            elif kind == "assistant":
                messages.append(
                    {
                        "role": "assistant",
                        "content": c.get("text", ""),
                        "tool_calls": c.get("tool_calls") or [],
                    }
                )
            elif kind == "tool_result":
                messages.append(
                    {
                        "role": "tool",
                        "call_id": c["call_id"],
                        "name": c.get("name", ""),
                        "content": _mask(c.get("output", "")),
                    }
                )
            elif kind == "system_note":
                messages.append({"role": "user", "content": _mask(c.get("text", ""))})
        return messages

    def _build_system_prompt(self, ctx: RunContext) -> str:
        parts: list[str] = []
        if self.base_system_prompt:
            parts.append(self.base_system_prompt)
        for ext in self._extensions:
            for section in ext.prompt_sections(ctx):
                if section:
                    parts.append(section)
        return "\n\n".join(parts)

    def _tool_schemas(self) -> list[dict[str, Any]]:
        schemas: list[dict[str, Any]] = []
        for t in self._tools.values():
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

    async def _invoke_tool_handler(self, tool: ToolDef, args: dict[str, Any]) -> ToolResult:
        res = tool.handler(args)
        if inspect.isawaitable(res):
            res = await res
        if not isinstance(res, ToolResult):
            return ToolResult(output=str(res))
        return res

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

        tool = self._tools.get(call.name)
        if tool is None:
            result = ToolResult(output=f"Unknown tool: {call.name}", is_error=True)
            self._record_entry(
                ctx.run.run_id,
                "tool_result",
                {
                    "call_id": call.call_id,
                    "name": call.name,
                    "output": result.output,
                    "is_error": True,
                },
            )
            _rec_span("error", {"reason": "unknown_tool"})
            return result, None

        err = _validate_tool_args(call.args, tool.input_schema)
        if err:
            result = ToolResult(
                output=f"Invalid arguments for {call.name}: {err}", is_error=True
            )
            self._record_entry(
                ctx.run.run_id,
                "tool_result",
                {
                    "call_id": call.call_id,
                    "name": call.name,
                    "output": result.output,
                    "is_error": True,
                },
            )
            _rec_span("error", {"reason": "invalid_args"})
            return result, None

        ctx.entries = self.store.list_entries(ctx.run.run_id)
        for ext in self._extensions:
            decision = await ext.before_tool(ctx, call)
            if isinstance(decision, ShortCircuit):
                res = decision.result
                self._record_entry(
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
                outcome = (
                    "idempotent_replay"
                    if res.details.get("idempotent_replay")
                    else "short_circuit"
                )
                _rec_span(outcome)
                return res, None
            if isinstance(decision, Block):
                self._record_entry(
                    ctx.run.run_id,
                    "policy_block",
                    {
                        "call_id": call.call_id,
                        "name": call.name,
                        "reason": decision.reason,
                        "details": decision.details,
                    },
                )
                res = ToolResult(
                    output=f"Action blocked: {decision.reason}",
                    details=decision.details,
                    is_error=True,
                )
                self._record_entry(
                    ctx.run.run_id,
                    "tool_result",
                    {
                        "call_id": call.call_id,
                        "name": call.name,
                        "output": res.output,
                        "details": res.details,
                        "is_error": True,
                    },
                )
                _rec_span("blocked", {"reason": decision.reason})
                return res, None
            if isinstance(decision, ParkDecision):
                _rec_span("parked", {"signal_key": decision.park.signal_key})
                return None, decision.park

        self._record_entry(
            ctx.run.run_id,
            "tool_intent",
            {
                "call_id": call.call_id,
                "name": call.name,
                "args": call.args,
                "replay": tool.replay,
            },
        )
        try:
            result = await self._invoke_tool_handler(tool, call.args)
        except Exception as exc:
            result = ToolResult(output=f"Tool execution error: {exc}", is_error=True)

        ctx.entries = self.store.list_entries(ctx.run.run_id)
        for ext in self._extensions:
            await ext.after_tool(ctx, call, result)

        self._record_entry(
            ctx.run.run_id,
            "tool_result",
            {
                "call_id": call.call_id,
                "name": call.name,
                "output": result.output,
                "structured": result.structured,
                "details": result.details,
                "is_error": result.is_error,
            },
        )
        _rec_span("error" if result.is_error else "ok")
        ctx.run = self.store.get_run(ctx.run.run_id) or ctx.run
        return result, None

    async def _recover_interrupted_intents(
        self, ctx: RunContext
    ) -> list[tuple[ToolCall, ToolResult]] | Park | None:
        """Recover unresolved tool calls left behind by an interrupted process."""
        entries = self.store.list_entries(ctx.run.run_id)
        unresolved = self._find_unresolved_calls(entries)
        if not unresolved:
            return None

        # Only entries after the last assistant turn matter for intent checks.
        last_assistant_idx = max(
            i for i, e in enumerate(entries) if e.kind == "assistant"
        )
        intent_ids = {
            e.content.get("call_id")
            for e in entries[last_assistant_idx + 1 :]
            if e.kind == "tool_intent"
        }

        recovered_results: list[tuple[ToolCall, ToolResult]] = []
        for call in unresolved:
            tool = self._tools.get(call.name)
            ledger_row = self.store.find_action_by_call_id(ctx.run.run_id, call.call_id)
            if ledger_row is not None and ledger_row["status"] == "committed":
                stored = ledger_row.get("result") or {}
                res = ToolResult(
                    output=stored.get("output", "[RECOVERED_COMMITTED]"),
                    structured=stored.get("structured"),
                    details=stored.get("details"),
                    is_error=bool(stored.get("is_error", False)),
                )
                self.store.append_entry(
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

            if (
                tool is not None
                and tool.replay == "once"
                and call.call_id in intent_ids
            ):
                res = ToolResult(
                    output=(
                        f"Tool '{call.name}' execution interrupted; replay='once' forbids "
                        "automatic retry. Inspect actual state before retrying."
                    ),
                    is_error=True,
                )
                if ledger_row is not None and ledger_row["status"] == "intent":
                    self.store.update_action(ledger_row["id"], status="failed")
                self.store.append_entry(
                    ctx.run.run_id,
                    "tool_result",
                    {
                        "call_id": call.call_id,
                        "name": call.name,
                        "output": res.output,
                        "is_error": True,
                    },
                )
                recovered_results.append((call, res))
                continue

            res, park = await self._execute_call(ctx, call)
            if park is not None:
                return park
            assert res is not None
            recovered_results.append((call, res))

        return recovered_results

    def _park_run(self, run_id: str, park: Park, *, kind: str, extra: dict[str, Any] | None = None) -> RunRecord:
        payload = {**park.payload, "kind": kind}
        if extra:
            payload.update(extra)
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
            return run

        ctx = RunContext(
            run=run,
            entries=self.store.list_entries(run_id),
            store=self.store,
            engine=self,
            state=self._get_run_state(run_id),
        )

        if run.status == "parked":
            assert run.parked_signal_key is not None
            sig = self.store.consume_signal(
                run_id,
                run.parked_signal_key,
                deadline_ts=run.parked_deadline_ts,
                now_ts=now_ts,
            )
            if sig is None:
                return run

            parked_meta = run.parked_payload or {}
            park_kind = parked_meta.get("kind", "tool_approval")
            run = self.store.update_run(
                run_id,
                status="running",
                parked_signal_key=None,
                parked_deadline_ts=None,
                parked_payload=None,
            )
            ctx.run = run

            if park_kind == "tool_approval":
                call_id = parked_meta["call_id"]
                call_name = parked_meta["tool_name"]
                if sig["kind"] == "expired":
                    row = self.store.find_action_by_call_id(run_id, call_id)
                    if row is not None and row["status"] == "parked":
                        self.store.update_action(row["id"], status="expired")
                    self.store.append_entry(
                        run_id,
                        "tool_result",
                        {
                            "call_id": call_id,
                            "name": call_name,
                            "output": "Approval request expired before decision.",
                            "is_error": True,
                        },
                    )
                else:
                    val = sig["value"]
                    approved = val.get("approved")
                    if approved is None:
                        approved = val.get("decision") != "reject"
                    if approved:
                        self._record_entry(
                            run_id,
                            "approval_granted",
                            {
                                "call_id": call_id,
                                "tool_name": call_name,
                                "operator": val.get("operator", "anonymous"),
                            },
                        )
                        row = self.store.find_action_by_call_id(run_id, call_id)
                        if row is not None and row["status"] == "parked":
                            self.store.update_action(row["id"], status="approved")
                        ctx.state.setdefault("approved_calls", set()).add(call_id)
                    else:
                        row = self.store.find_action_by_call_id(run_id, call_id)
                        if row is not None and row["status"] == "parked":
                            self.store.update_action(row["id"], status="rejected")
                        reason = val.get("reason") or "Denied by human reviewer"
                        self.store.append_entry(
                            run_id,
                            "tool_result",
                            {
                                "call_id": call_id,
                                "name": call_name,
                                "output": f"Action rejected by reviewer: {reason}",
                                "is_error": True,
                            },
                        )
            elif park_kind == "turn_park":
                if sig["kind"] == "expired":
                    run = self.store.update_run(
                        run_id, status="halted", error="parked_turn_expired"
                    )
                    return self._finalize_terminal(run)
                val = sig["value"]
                if val.get("action") == "halt" or val.get("approved") is False:
                    run = self.store.update_run(
                        run_id,
                        status="halted",
                        error=val.get("reason", "halted_by_reviewer"),
                    )
                    return self._finalize_terminal(run)
                instruction = val.get("instruction") or val.get("message")
                if instruction:
                    self.store.append_entry(run_id, "user", {"text": str(instruction)})
                ctx.state["breaker_soft_warned"] = False
        else:
            run = self.store.update_run(run_id, status="running")
            ctx.run = run
            self._emit("run_status", {"run_id": run_id, "status": "running"})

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
            ctx.entries = self.store.list_entries(run_id)
            llm_messages = self.convert_to_llm(ctx.entries)
            system_prompt = self._build_system_prompt(ctx)

            trace_id = str(ctx.run.metadata.get("trace_id") or run_id)
            llm_span_id = f"sp_{uuid.uuid4().hex[:10]}"
            llm_t0 = time.monotonic()
            model_name = str(getattr(self.llm, "model", "llm") or "llm")
            try:
                response = await self.llm.complete(
                    system_prompt, llm_messages, self._tool_schemas()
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
                    attrs={"error": str(exc)},
                )
                run = self.store.update_run(run_id, status="failed", error=str(exc))
                return self._finalize_terminal(run)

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
                attrs={"tool_calls": [tc.name for tc in response.tool_calls]},
            )

            serialized_calls = [
                {"call_id": tc.call_id, "name": tc.name, "args": tc.args}
                for tc in response.tool_calls
            ]
            # Commit-Before-Execute: persist assistant intent before invoking tools.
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

            turn_results: list[tuple[ToolCall, ToolResult]] = []
            for call in response.tool_calls:
                res, park = await self._execute_call(
                    ctx, call, parent_span_id=llm_span_id
                )
                if park is not None:
                    return self._park_run(
                        run_id,
                        park,
                        kind="tool_approval",
                        extra={"call_id": call.call_id, "tool_name": call.name},
                    )
                assert res is not None
                turn_results.append((call, res))

            ctx.entries = self.store.list_entries(run_id)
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
                    run_id, "system_note", {"text": decision.content}
                )
                continue

            if not response.tool_calls:
                run = self.store.update_run(run_id, status="completed")
                return self._finalize_terminal(run)

        run = self.store.update_run(
            run_id, status="halted", error="max_loop_turns_exceeded"
        )
        return self._finalize_terminal(run)

    async def resume_all(self, *, now_ts: float | None = None) -> list[RunRecord]:
        """Resume all queued, interrupted, or woken parked runs from durable storage."""
        runs = self.store.list_resumable_runs(now_ts=now_ts)
        results: list[RunRecord] = []
        for run in runs:
            results.append(await self.step_or_run(run.run_id, now_ts=now_ts))
        return results
