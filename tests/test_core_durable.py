"""Tests for durable microkernel: idempotent submit, Park/Signal, crash recovery, takeover, parent-child."""
from __future__ import annotations

import asyncio
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pact.runtime.engine import PactEngine
from pact.runtime.store import SqliteStore
from pact.runtime.types import (
    Allow,
    BaseExtension,
    LLMResponse,
    Park,
    ParkDecision,
    ToolCall,
    ToolDef,
    ToolResult,
)


class ScriptedLLM:
    def __init__(self, script):
        self.model = "mock-llm"
        self._script = list(script)
        self.seen_messages = []

    async def complete(self, system_prompt, messages, tools):
        self.seen_messages.append((system_prompt, messages))
        if not self._script:
            return LLMResponse(text="done", input_tokens=5, output_tokens=5)
        item = self._script.pop(0)
        if callable(item):
            return item(system_prompt, messages, tools)
        return item


class AlwaysParkToolExt(BaseExtension):
    name = "park_ext"

    async def before_tool(self, ctx, call):
        if call.name == "confirm_needed" and call.call_id not in ctx.state.get(
            "approved_calls", set()
        ):
            return ParkDecision(
                Park(
                    signal_key=f"approval:{call.call_id}",
                    reason="approval_required",
                    payload={"call_id": call.call_id, "tool": call.name},
                    deadline_ts=ctx.state.get("park_deadline"),
                )
            )
        return Allow()


class TestCoreDurable(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp.name) / "pact.sqlite"

    def tearDown(self):
        self.tmp.cleanup()

    def test_idempotent_submit_request_id(self):
        store = SqliteStore(self.db_path)
        try:
            engine = PactEngine(store, ScriptedLLM([]))
            r1 = engine.submit("hello", request_id="evt-100", trigger_type="event")
            r2 = engine.submit("hello", request_id="evt-100", trigger_type="event")
            self.assertEqual(r1.run_id, r2.run_id)
            self.assertEqual(len(store.list_runs()), 1)
            self.assertEqual(len(store.list_entries(r1.run_id)), 1)
        finally:
            store.close()

    def test_park_and_signal_early_duplicate_and_expiry(self):
        async def run():
            store = SqliteStore(self.db_path)
            try:
                executed = []

                def handler(args):
                    executed.append(args["x"])
                    return ToolResult(output=f"ok:{args['x']}")

                tool = ToolDef(
                    name="confirm_needed",
                    description="needs approval",
                    input_schema={
                        "type": "object",
                        "properties": {"x": {"type": "integer"}},
                        "required": ["x"],
                    },
                    handler=handler,
                )
                llm = ScriptedLLM(
                    [
                        LLMResponse(
                            text="",
                            tool_calls=[ToolCall("c1", "confirm_needed", {"x": 42})],
                        ),
                        LLMResponse(text="completed after approval"),
                    ]
                )
                engine = PactEngine(store, llm, extensions=[AlwaysParkToolExt()])
                engine.register_tool(tool)

                run_rec = engine.submit("do action", trigger_type="event")
                parked = await engine.step_or_run(run_rec.run_id)
                self.assertEqual(parked.status, "parked")
                self.assertEqual(executed, [])

                # Deliver approval signal and verify duplicate returns "duplicate"
                s1 = engine.signal(run_rec.run_id, "approval:c1", {"approved": True})
                s2 = engine.signal(run_rec.run_id, "approval:c1", {"approved": True})
                self.assertEqual(s1, "delivered")
                self.assertEqual(s2, "duplicate")

                resumed = await engine.resume_all()
                self.assertEqual(len(resumed), 1)
                self.assertEqual(resumed[0].status, "completed")
                self.assertEqual(executed, [42])

                # Closed run rejects new signals
                self.assertEqual(
                    engine.signal(run_rec.run_id, "other", {}), "closed"
                )

                # Early signal buffering + deadline expiry
                r_early = engine.submit("early sig")
                self.assertEqual(
                    store.deliver_signal(r_early.run_id, "k_early", {"v": 1}),
                    "delivered",
                )
                consumed = store.consume_signal(r_early.run_id, "k_early")
                self.assertEqual(consumed, {"kind": "value", "value": {"v": 1}})

                # Deadline expiry on parked run
                llm2 = ScriptedLLM(
                    [
                        LLMResponse(
                            text="",
                            tool_calls=[ToolCall("c2", "confirm_needed", {"x": 9})],
                        ),
                        LLMResponse(text="handled expiry"),
                    ]
                )
                engine2 = PactEngine(store, llm2, extensions=[AlwaysParkToolExt()])
                engine2.register_tool(tool)
                r_exp = engine2.submit("expire test")
                engine2._get_run_state(r_exp.run_id)["park_deadline"] = 100.0
                p2 = await engine2.step_or_run(r_exp.run_id)
                self.assertEqual(p2.status, "parked")
                done2 = await engine2.step_or_run(r_exp.run_id, now_ts=150.0)
                self.assertEqual(done2.status, "completed")
                self.assertEqual(executed, [42])
                entries = store.list_entries(r_exp.run_id)
                self.assertTrue(
                    any(
                        e.kind == "tool_result" and "expired" in e.content["output"]
                        for e in entries
                    )
                )
            finally:
                store.close()

        asyncio.run(run())

    def test_crash_recovery_replay_safe_vs_once(self):
        async def run():
            store1 = SqliteStore(self.db_path)
            safe_calls = 0
            once_calls = 0

            def safe_handler(args):
                nonlocal safe_calls
                safe_calls += 1
                return ToolResult(output="safe_ok")

            def once_handler(args):
                nonlocal once_calls
                once_calls += 1
                return ToolResult(output="once_ok")

            try:
                engine1 = PactEngine(store1, ScriptedLLM([]))
                r = engine1.submit("crash test", trigger_type="event")
                # Simulate crash after assistant intent + tool_intent persisted, before tool_result
                store1.update_run(r.run_id, status="running")
                store1.append_entry(
                    r.run_id,
                    "assistant",
                    {
                        "text": "",
                        "tool_calls": [
                            {"call_id": "csafe", "name": "safe_read", "args": {}},
                            {"call_id": "conce", "name": "once_send", "args": {}},
                        ],
                    },
                )
                store1.append_entry(
                    r.run_id,
                    "tool_intent",
                    {"call_id": "csafe", "name": "safe_read", "args": {}, "replay": "safe"},
                )
                store1.append_entry(
                    r.run_id,
                    "tool_intent",
                    {"call_id": "conce", "name": "once_send", "args": {}, "replay": "once"},
                )
            finally:
                store1.close()

            # Fresh process opens the same SQLite DB
            store2 = SqliteStore(self.db_path)
            try:
                llm2 = ScriptedLLM([LLMResponse(text="recovered cleanly")])
                engine2 = PactEngine(store2, llm2)
                engine2.register_tool(
                    ToolDef(
                        name="safe_read",
                        description="safe",
                        input_schema={"type": "object", "properties": {}},
                        handler=safe_handler,
                        replay="safe",
                    )
                )
                engine2.register_tool(
                    ToolDef(
                        name="once_send",
                        description="once",
                        input_schema={"type": "object", "properties": {}},
                        handler=once_handler,
                        replay="once",
                    )
                )
                resumed = await engine2.resume_all()
                self.assertEqual(len(resumed), 1)
                self.assertEqual(resumed[0].status, "completed")
                self.assertEqual(safe_calls, 1)
                self.assertEqual(once_calls, 0)
                tool_results = [
                    e for e in store2.list_entries(r.run_id) if e.kind == "tool_result"
                ]
                by_id = {e.content["call_id"]: e.content for e in tool_results}
                self.assertFalse(by_id["csafe"]["is_error"])
                self.assertTrue(by_id["conce"]["is_error"])
                self.assertIn("replay='once'", by_id["conce"]["output"])
            finally:
                store2.close()

        asyncio.run(run())

    def test_human_takeover_and_parent_child_signal(self):
        async def run():
            store = SqliteStore(self.db_path)
            try:
                # 1. Human takeover on a parked event run
                llm = ScriptedLLM(
                    [
                        LLMResponse(
                            text="",
                            tool_calls=[ToolCall("c1", "confirm_needed", {"x": 1})],
                        ),
                        LLMResponse(text="takeover answered"),
                    ]
                )
                engine = PactEngine(store, llm, extensions=[AlwaysParkToolExt()])
                engine.register_tool(
                    ToolDef(
                        name="confirm_needed",
                        description="needs approval",
                        input_schema={
                            "type": "object",
                            "properties": {"x": {"type": "integer"}},
                            "required": ["x"],
                        },
                        handler=lambda a: ToolResult(output="ok"),
                    )
                )
                ev_run = engine.submit("event task", trigger_type="event")
                parked = await engine.step_or_run(ev_run.run_id)
                self.assertEqual(parked.status, "parked")

                # Operator takes over via chat message on the same run_id
                taken = engine.submit(
                    "Ignore that tool and explain why it stalled.",
                    run_id=ev_run.run_id,
                    trigger_type="chat",
                )
                self.assertEqual(taken.status, "queued")
                completed = await engine.step_or_run(ev_run.run_id)
                self.assertEqual(completed.status, "completed")

                # 2. Parent-child notify_signal (Multi-Agent plugin readiness)
                parent_calls = []

                class SubAgentExt(BaseExtension):
                    name = "subagent"

                    async def before_tool(self, ctx, call):
                        if call.name == "delegate":
                            if call.call_id not in ctx.state.get("delegated", set()):
                                ctx.state.setdefault("delegated", set()).add(call.call_id)
                                child = ctx.engine.submit(
                                    call.args["task"],
                                    parent_run_id=ctx.run.run_id,
                                    notify_signal=f"child:{call.call_id}",
                                )
                                parent_calls.append(child.run_id)
                                return ParkDecision(
                                    Park(
                                        signal_key=f"child:{call.call_id}",
                                        reason="waiting_for_child",
                                        payload={"child_run_id": child.run_id},
                                    )
                                )
                        return Allow()

                llm_mc = ScriptedLLM(
                    [
                        # Parent turn 1: delegates
                        LLMResponse(
                            text="",
                            tool_calls=[ToolCall("d1", "delegate", {"task": "sub work"})],
                        ),
                        # Child turn 1: finishes immediately
                        LLMResponse(text="child result 99"),
                        # Parent turn 2: after waking, finishes
                        LLMResponse(text="parent combined child result"),
                    ]
                )
                ma_engine = PactEngine(store, llm_mc, extensions=[SubAgentExt()])
                ma_engine.register_tool(
                    ToolDef(
                        name="delegate",
                        description="delegate to child",
                        input_schema={
                            "type": "object",
                            "properties": {"task": {"type": "string"}},
                            "required": ["task"],
                        },
                        handler=lambda a: ToolResult(output="child woke parent"),
                    )
                )
                p_run = ma_engine.submit("orchestrate")
                p_parked = await ma_engine.step_or_run(p_run.run_id)
                self.assertEqual(p_parked.status, "parked")
                self.assertEqual(len(parent_calls), 1)

                # Run child -> completion automatically signals parent -> resume_all wakes parent
                child_done = await ma_engine.step_or_run(parent_calls[0])
                self.assertEqual(child_done.status, "completed")
                woken = await ma_engine.resume_all()
                self.assertTrue(
                    any(r.run_id == p_run.run_id and r.status == "completed" for r in woken)
                )
            finally:
                store.close()

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
