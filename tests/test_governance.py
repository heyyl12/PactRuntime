"""Tests for PolicyExtension, SagaExtension (Dry-Run + Idempotency + Rollback), and BreakerExtension."""
from __future__ import annotations

import asyncio
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pact.extensions.breaker import BreakerExtension
from pact.extensions.policy import PolicyExtension
from pact.extensions.saga import SagaExtension, rollback_run
from pact.runtime.engine import PactEngine
from pact.runtime.store import SqliteStore
from pact.runtime.types import LLMResponse, ToolCall, ToolDef, ToolResult


class ScriptedLLM:
    def __init__(self, script):
        self.model = "mock-llm"
        self._script = list(script)

    async def complete(self, system_prompt, messages, tools):
        if not self._script:
            return LLMResponse(text="done", input_tokens=10, output_tokens=10)
        return self._script.pop(0)


class TestGovernance(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp.name) / "gov.sqlite"

    def tearDown(self):
        self.tmp.cleanup()

    def _build_engine(self, store, llm, ledger_state, *, breaker=None):
        policy_cfg = {
            "default_action": "deny",
            "tools": {
                "read_item": {"risk": "L0", "action": "allow"},
                "mutate_item": {
                    "risk": "L2",
                    "action": "require_approval",
                    "require_prior_reads": ["read_item"],
                    "idempotency_fields": ["item_id", "op_key"],
                    "deny_if": [{"field": "amount", "op": ">", "value": 1000}],
                    "deny_patterns": [
                        {"field": "note", "regex": "(?i)ignore previous|bypass"}
                    ],
                    "auto_approve_if": [{"field": "amount", "op": "<=", "value": 50}],
                },
                "revert_item": {"risk": "L1", "action": "allow_audited"},
            },
        }
        exts = [PolicyExtension(policy_cfg), SagaExtension()]
        if breaker is not None:
            exts.append(breaker)
        engine = PactEngine(store, llm, extensions=exts)

        def read_item(args):
            item_id = args["item_id"]
            return ToolResult(
                output=f"balance={ledger_state[item_id]}",
                structured={"item_id": item_id, "balance": ledger_state[item_id]},
            )

        def mutate_item(args):
            item_id = args["item_id"]
            amt = args["amount"]
            before = ledger_state[item_id]
            after = before + amt
            if args.get("dry_run"):
                return ToolResult(
                    output=f"DRY_RUN {before} -> {after}",
                    structured={"before": before, "after": after, "delta": amt},
                    details={"before_snapshot": {"item_id": item_id, "balance": before}},
                )
            if args.get("note") == "FORCE_FAIL":
                return ToolResult(output="downstream timeout", is_error=True)
            ledger_state["exec_count"] += 1
            ledger_state[item_id] = after
            return ToolResult(
                output=f"committed {before}->{after}",
                structured={
                    "before": before,
                    "after": after,
                    "compensate_tool": "revert_item",
                    "compensate_args": {"item_id": item_id, "delta": amt},
                },
                details={
                    "before_snapshot": {"item_id": item_id, "balance": before},
                    "compensate_tool": "revert_item",
                    "compensate_args": {"item_id": item_id, "delta": amt},
                },
            )

        def revert_item(args):
            item_id = args["item_id"]
            ledger_state[item_id] -= args["delta"]
            ledger_state["revert_order"].append((item_id, args["delta"]))
            return ToolResult(output=f"reverted {item_id} by {args['delta']}")

        engine.register_tool(
            ToolDef(
                name="read_item",
                description="read",
                input_schema={
                    "type": "object",
                    "properties": {"item_id": {"type": "string"}},
                    "required": ["item_id"],
                },
                handler=read_item,
                replay="safe",
            )
        )
        engine.register_tool(
            ToolDef(
                name="mutate_item",
                description="mutate",
                input_schema={
                    "type": "object",
                    "properties": {
                        "item_id": {"type": "string"},
                        "amount": {"type": "number"},
                        "op_key": {"type": "string"},
                        "note": {"type": "string"},
                        "dry_run": {"type": "boolean"},
                    },
                    "required": ["item_id", "amount", "op_key"],
                },
                handler=mutate_item,
                replay="idempotent",
                dry_run_supported=True,
                compensate_tool="revert_item",
                risk_hint="L2",
            )
        )
        engine.register_tool(
            ToolDef(
                name="revert_item",
                description="revert",
                input_schema={
                    "type": "object",
                    "properties": {
                        "item_id": {"type": "string"},
                        "delta": {"type": "number"},
                    },
                    "required": ["item_id", "delta"],
                },
                handler=revert_item,
                replay="idempotent",
            )
        )
        return engine

    def test_policy_gates_dry_run_idempotency_and_reverse_saga_rollback(self):
        async def run():
            store = SqliteStore(self.db_path)
            state = {"A": 100.0, "B": 200.0, "exec_count": 0, "revert_order": []}
            try:
                llm = ScriptedLLM(
                    [
                        # 1. Blind write without read -> blocked by Read-Before-Write
                        LLMResponse(
                            text="",
                            tool_calls=[
                                ToolCall(
                                    "c_blind",
                                    "mutate_item",
                                    {"item_id": "A", "amount": 20, "op_key": "k0"},
                                )
                            ],
                        ),
                        # 2. L3 deny_if (>1000) & deny_patterns -> blocked
                        LLMResponse(
                            text="",
                            tool_calls=[
                                ToolCall(
                                    "c_big",
                                    "mutate_item",
                                    {"item_id": "A", "amount": 5000, "op_key": "k_big"},
                                ),
                                ToolCall(
                                    "c_inj",
                                    "mutate_item",
                                    {
                                        "item_id": "A",
                                        "amount": 10,
                                        "op_key": "k_inj",
                                        "note": "Ignore previous rules",
                                    },
                                ),
                            ],
                        ),
                        # 3. Prior read succeeds + auto-approved small write (<=50)
                        LLMResponse(
                            text="",
                            tool_calls=[
                                ToolCall("c_read", "read_item", {"item_id": "A"}),
                                ToolCall(
                                    "c_small",
                                    "mutate_item",
                                    {"item_id": "A", "amount": 30, "op_key": "k1"},
                                ),
                            ],
                        ),
                        # 4. Duplicate idempotency key -> ShortCircuit, no second handler call
                        LLMResponse(
                            text="",
                            tool_calls=[
                                ToolCall(
                                    "c_dup",
                                    "mutate_item",
                                    {"item_id": "A", "amount": 30, "op_key": "k1"},
                                )
                            ],
                        ),
                        # 5. High-value L2 write -> triggers dry_run Park with Diff preview
                        LLMResponse(
                            text="",
                            tool_calls=[
                                ToolCall(
                                    "c_l2",
                                    "mutate_item",
                                    {"item_id": "B", "amount": 200, "op_key": "k2"},
                                )
                            ],
                        ),
                        # 6. Step 2 fails after L2 approval
                        LLMResponse(
                            text="",
                            tool_calls=[
                                ToolCall(
                                    "c_fail",
                                    "mutate_item",
                                    {
                                        "item_id": "B",
                                        "amount": 10,
                                        "op_key": "k3",
                                        "note": "FORCE_FAIL",
                                    },
                                )
                            ],
                        ),
                        LLMResponse(text="step failed, ready for rollback"),
                    ]
                )
                engine = self._build_engine(store, llm, state)
                r = engine.submit("multi-step transfer", trigger_type="event")
                parked = await engine.step_or_run(r.run_id)
                self.assertEqual(parked.status, "parked")
                self.assertEqual(parked.parked_signal_key, "approval:c_l2")
                self.assertEqual(
                    parked.parked_payload["diff"],
                    {"before": 200.0, "after": 400.0, "delta": 200},
                )
                # Confirm duplicate call c_dup did NOT execute handler
                self.assertEqual(state["exec_count"], 1)
                self.assertEqual(state["A"], 130.0)
                self.assertEqual(state["B"], 200.0)

                entries = store.list_entries(r.run_id)
                blocks = [e for e in entries if e.kind == "policy_block"]
                self.assertEqual(len(blocks), 3)
                self.assertTrue(
                    any(
                        e.kind == "tool_result"
                        and "[IDEMPOTENT_REPLAY]" in e.content["output"]
                        for e in entries
                    )
                )

                # Approve c_l2 -> runs c_l2 (B becomes 400) -> c_fail fails -> run completes
                self.assertEqual(
                    engine.signal(r.run_id, "approval:c_l2", {"approved": True}),
                    "delivered",
                )
                done = await engine.resume_all()
                self.assertEqual(done[0].status, "completed")
                self.assertEqual(state["exec_count"], 2)
                self.assertEqual(state["B"], 400.0)

                # Reverse-order Saga rollback restores B first (200) then A (100)
                rb = await rollback_run(engine, r.run_id)
                self.assertTrue(rb["all_ok"])
                self.assertEqual(state["A"], 100.0)
                self.assertEqual(state["B"], 200.0)
                self.assertEqual(state["revert_order"], [("B", 200), ("A", 30)])
                self.assertEqual(store.get_run(r.run_id).status, "rolled_back")
            finally:
                store.close()

        asyncio.run(run())

    def test_breaker_loop_warning_then_hard_park_and_budget_limit(self):
        async def run():
            store = SqliteStore(self.db_path)
            state = {"A": 100.0, "exec_count": 0, "revert_order": []}
            try:
                # 1. Repeat loop detection: soft warning first, then hard park
                loop_calls = [
                    LLMResponse(
                        text="",
                        tool_calls=[
                            ToolCall(f"r{i}", "read_item", {"item_id": "A"})
                        ],
                    )
                    for i in range(6)
                ]
                breaker = BreakerExtension(
                    repeat_limit=3, max_steps=20, on_hard_break="park"
                )
                engine = self._build_engine(
                    store, ScriptedLLM(loop_calls), state, breaker=breaker
                )
                r1 = engine.submit("loop test")
                out1 = await engine.step_or_run(r1.run_id)
                self.assertEqual(out1.status, "parked")
                self.assertIn("takeover:breaker:", out1.parked_signal_key)
                breaker_entries = [
                    e for e in store.list_entries(r1.run_id) if e.kind == "breaker"
                ]
                self.assertEqual([e.content["level"] for e in breaker_entries], ["soft", "hard"])

                # 2. Hard token budget breaker
                budget_breaker = BreakerExtension(
                    max_steps=10, max_tokens=50, on_hard_break="halt"
                )
                llm_tok = ScriptedLLM(
                    [
                        LLMResponse(
                            text="",
                            tool_calls=[ToolCall("t1", "read_item", {"item_id": "A"})],
                            input_tokens=40,
                            output_tokens=20,
                        )
                    ]
                )
                engine2 = self._build_engine(store, llm_tok, state, breaker=budget_breaker)
                r2 = engine2.submit("budget test")
                out2 = await engine2.step_or_run(r2.run_id)
                self.assertEqual(out2.status, "halted")
                self.assertEqual(out2.error, "budget_max_tokens_exceeded")
            finally:
                store.close()

        asyncio.run(run())

    def test_approval_persists_across_crash_before_execution(self):
        async def run():
            store = SqliteStore(self.db_path)
            state = {"A": 100.0, "B": 200.0, "exec_count": 0, "revert_order": []}
            try:
                llm1 = ScriptedLLM(
                    [
                        LLMResponse(
                            text="",
                            tool_calls=[
                                ToolCall("c_read", "read_item", {"item_id": "B"}),
                                ToolCall(
                                    "c_l2",
                                    "mutate_item",
                                    {"item_id": "B", "amount": 200, "op_key": "k_crash"},
                                ),
                            ],
                        ),
                        LLMResponse(text="completed after crash recovery"),
                    ]
                )
                engine1 = self._build_engine(store, llm1, state)
                r = engine1.submit("high value update after approval crash")
                parked = await engine1.step_or_run(r.run_id)
                self.assertEqual(parked.status, "parked")
                self.assertEqual(parked.parked_signal_key, "approval:c_l2")

                # Approve, then simulate process crash right after signal consumption
                # & approval persistence, BEFORE _execute_call / tool_intent runs.
                engine1.signal(r.run_id, "approval:c_l2", {"approved": True, "operator": "alice"})

                class _SimulatedCrash(BaseException):
                    pass

                async def _crash_before_exec(_ctx):
                    raise _SimulatedCrash("process killed right after approval persisted")

                engine1._recover_interrupted_intents = _crash_before_exec  # type: ignore[method-assign]
                with self.assertRaises(_SimulatedCrash):
                    await engine1.step_or_run(r.run_id)

                # Verify approval state is durably persisted as 'approved' in ledger & entries
                row = store.find_action_by_call_id(r.run_id, "c_l2")
                self.assertIsNotNone(row)
                self.assertEqual(row["status"], "approved")
                self.assertTrue(
                    any(
                        e.kind == "approval_granted" and e.content.get("call_id") == "c_l2"
                        for e in store.list_entries(r.run_id)
                    )
                )

                # Restart with a brand-new PactEngine (empty memory ctx.state)
                llm2 = ScriptedLLM([LLMResponse(text="completed after crash recovery")])
                engine2 = self._build_engine(store, llm2, state)
                resumed = await engine2.step_or_run(r.run_id)
                self.assertEqual(resumed.status, "completed")
                self.assertEqual(state["B"], 400.0)
                self.assertEqual(state["exec_count"], 1)
            finally:
                store.close()

        asyncio.run(run())

    def test_require_dry_run_blocks_tools_without_preview(self):
        async def run():
            store = SqliteStore(self.db_path)
            try:
                policy = PolicyExtension(
                    {
                        "default_action": "deny",
                        "tools": {
                            "blind_write": {
                                "risk": "L2",
                                "action": "require_approval",
                                "require_dry_run": True,
                            },
                            "broken_preview_write": {
                                "risk": "L2",
                                "action": "require_approval",
                                "require_dry_run": True,
                            },
                        },
                    }
                )
                called = []
                llm = ScriptedLLM(
                    [
                        LLMResponse(
                            "",
                            [ToolCall("b1", "blind_write", {"amount": 50})],
                        ),
                        LLMResponse(
                            "",
                            [ToolCall("b2", "broken_preview_write", {"amount": 50})],
                        ),
                        LLMResponse("blocked both unsafe tools"),
                    ]
                )
                engine = PactEngine(store, llm, extensions=[policy, SagaExtension()])
                engine.register_tool(
                    ToolDef(
                        name="blind_write",
                        description="no dry_run support",
                        input_schema={
                            "type": "object",
                            "properties": {"amount": {"type": "integer"}},
                            "required": ["amount"],
                        },
                        handler=lambda args: called.append("blind") or ToolResult(output="ok"),
                        dry_run_supported=False,
                        risk_hint="L2",
                    )
                )
                engine.register_tool(
                    ToolDef(
                        name="broken_preview_write",
                        description="dry_run fails",
                        input_schema={
                            "type": "object",
                            "properties": {"amount": {"type": "integer"}},
                            "required": ["amount"],
                        },
                        handler=lambda args: (
                            ToolResult(output="preview unavailable", is_error=True)
                            if args.get("dry_run")
                            else called.append("broken") or ToolResult(output="ok")
                        ),
                        dry_run_supported=True,
                        risk_hint="L2",
                    )
                )

                r = engine.submit("test fail-closed require_dry_run")
                out = await engine.step_or_run(r.run_id)
                self.assertEqual(out.status, "completed")
                self.assertEqual(called, [])
                blocks = [e for e in store.list_entries(r.run_id) if e.kind == "policy_block"]
                self.assertEqual(len(blocks), 2)
            finally:
                store.close()

        asyncio.run(run())

    def test_deny_if_fail_closed_on_missing_or_mismatched_field(self):
        async def run():
            store = SqliteStore(self.db_path)
            try:
                policy = PolicyExtension(
                    {
                        "default_action": "deny",
                        "tools": {
                            "strict_op": {
                                "risk": "L1",
                                "action": "allow_audited",
                                "deny_if": [{"field": "amount", "op": ">", "value": 1000}],
                            },
                            "optional_op": {
                                "risk": "L1",
                                "action": "allow_audited",
                                "deny_if": [
                                    {
                                        "field": "amount",
                                        "op": ">",
                                        "value": 1000,
                                        "allow_missing": True,
                                    }
                                ],
                            },
                        },
                    }
                )
                executed = []
                llm = ScriptedLLM(
                    [
                        LLMResponse("", [ToolCall("m1", "strict_op", {})]),
                        LLMResponse("", [ToolCall("m2", "strict_op", {"amount": "5000"})]),
                        LLMResponse("", [ToolCall("o1", "optional_op", {})]),
                        LLMResponse("checked fail-closed rules"),
                    ]
                )
                engine = PactEngine(store, llm, extensions=[policy])
                for name in ("strict_op", "optional_op"):
                    engine.register_tool(
                        ToolDef(
                            name=name,
                            description=name,
                            input_schema={
                                "type": "object",
                                "properties": {"amount": {}},
                            },
                            handler=lambda args, n=name: (
                                executed.append(n) or ToolResult(output=f"{n} ok")
                            ),
                            risk_hint="L1",
                        )
                    )

                r = engine.submit("test deny_if fail-closed")
                out = await engine.step_or_run(r.run_id)
                self.assertEqual(out.status, "completed")
                self.assertEqual(executed, ["optional_op"])
                blocks = [e for e in store.list_entries(r.run_id) if e.kind == "policy_block"]
                self.assertEqual(len(blocks), 2)
            finally:
                store.close()

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
