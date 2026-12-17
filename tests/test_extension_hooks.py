"""Tests for the three extension hook areas: on_input (intent), context, and memory."""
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
    Continue,
    InputContinue,
    InputHandle,
    InputTransform,
    LLMResponse,
    Park,
    ParkDecision,
    ToolCall,
    ToolDef,
    ToolResult,
)


class ScriptedLLM:
    def __init__(self, script=None):
        self.model = "mock-llm"
        self._script = list(script or [])
        self.calls: list[dict] = []

    async def complete(self, system_prompt, messages, tools):
        self.calls.append(
            {
                "system": system_prompt,
                "messages": [dict(m) for m in messages],
            }
        )
        if not self._script:
            return LLMResponse(text="done", input_tokens=5, output_tokens=5)
        item = self._script.pop(0)
        return item(system_prompt, messages, tools) if callable(item) else item


class Classifier(BaseExtension):
    def __init__(self, fn):
        self.fn = fn
        self.seen: list[tuple[str, str]] = []

    async def on_input(self, ctx, text, source):
        self.seen.append((text, source))
        return self.fn(text, source)


class ApprovalParkExt(BaseExtension):
    """Parks the first call to 'risky' until approved."""

    async def before_tool(self, ctx, call):
        if call.name == "risky" and call.call_id not in ctx.state.get(
            "approved_calls", set()
        ):
            return ParkDecision(
                Park(
                    signal_key=f"approval:{call.call_id}",
                    reason="approval_required",
                    payload={"call_id": call.call_id, "tool": call.name},
                )
            )
        return Allow()


class HookTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp.name) / "pact.sqlite"

    def tearDown(self):
        self.tmp.cleanup()

    def test_input_transform_rewrites_for_model_and_keeps_original(self):
        store = SqliteStore(self.db_path)
        try:
            llm = ScriptedLLM([LLMResponse(text="ok")])
            ext = Classifier(
                lambda t, s: InputTransform(text="REFUND TR10001 38", intent="refund")
            )
            engine = PactEngine(store, llm, extensions=[ext])
            run = engine.submit("帮我退 TR10001 的 38 元", trigger_type="chat")
            done = asyncio.run(engine.step_or_run(run.run_id))

            self.assertEqual(done.status, "completed")
            self.assertEqual(
                llm.calls[0]["messages"],
                [{"role": "user", "content": "REFUND TR10001 38"}],
            )
            entries = store.list_entries(run.run_id)
            users = [e for e in entries if e.kind == "user"]
            self.assertEqual(len(users), 1)
            self.assertEqual(users[0].content["text"], "帮我退 TR10001 的 38 元")
            decisions = [e for e in entries if e.kind == "input_decision"]
            self.assertEqual(len(decisions), 1)
            self.assertEqual(
                decisions[0].content,
                {
                    "user_seq": users[0].seq,
                    "action": "transform",
                    "intent": "refund",
                    "text": "REFUND TR10001 38",
                },
            )
            self.assertEqual(ext.seen, [("帮我退 TR10001 的 38 元", "chat")])
        finally:
            store.close()

    def test_input_handle_skips_model_and_completes(self):
        store = SqliteStore(self.db_path)
        try:
            llm = ScriptedLLM([])
            ext = Classifier(
                lambda t, s: InputHandle(response="已受理：查询请求", intent="status")
            )
            engine = PactEngine(store, llm, extensions=[ext])
            run = engine.submit("查一下余额")
            done = asyncio.run(engine.step_or_run(run.run_id))

            self.assertEqual(done.status, "completed")
            self.assertEqual(done.step_count, 0)
            self.assertEqual(llm.calls, [])
            assistants = [
                e for e in store.list_entries(run.run_id) if e.kind == "assistant"
            ]
            self.assertEqual(assistants[0].content["text"], "已受理：查询请求")
        finally:
            store.close()

    def test_input_hook_failure_fails_run_closed(self):
        store = SqliteStore(self.db_path)
        try:

            class Boom(BaseExtension):
                async def on_input(self, ctx, text, source):
                    raise RuntimeError("classifier down")

            llm = ScriptedLLM([])
            engine = PactEngine(store, llm, extensions=[Boom()])
            run = engine.submit("hello")
            done = asyncio.run(engine.step_or_run(run.run_id))

            self.assertEqual(done.status, "failed")
            self.assertIn("input hook failed", done.error or "")
            self.assertEqual(llm.calls, [])
        finally:
            store.close()

    def test_context_hooks_chain_redact_and_keep_transcript(self):
        store = SqliteStore(self.db_path)
        try:

            class AppendNote(BaseExtension):
                async def context(self, ctx, messages):
                    return [
                        *messages,
                        {
                            "role": "user",
                            "content": "note phone=13900001111 key=sk-abcd1234efgh5678",
                        },
                    ]

            class Inspector(BaseExtension):
                def __init__(self):
                    self.seen: list[list[dict]] = []

                async def context(self, ctx, messages):
                    self.seen.append([dict(m) for m in messages])
                    return messages

            inspector = Inspector()
            llm = ScriptedLLM([LLMResponse(text="ok")])
            engine = PactEngine(
                store, llm, extensions=[AppendNote(), inspector], redact_pii=True
            )
            run = engine.submit("hello")
            done = asyncio.run(engine.step_or_run(run.run_id))
            self.assertEqual(done.status, "completed")

            # Chained: the second hook sees the first hook's appended message.
            self.assertTrue(
                any(
                    "note phone=" in str(m.get("content")) for m in inspector.seen[0]
                )
            )
            # Redaction runs after all context hooks.
            notes = [
                m
                for m in llm.calls[0]["messages"]
                if "note phone=" in str(m.get("content"))
            ]
            self.assertEqual(len(notes), 1)
            self.assertIn("139****1111", notes[0]["content"])
            self.assertIn("sk-***", notes[0]["content"])
            self.assertNotIn("13900001111", notes[0]["content"])
            self.assertNotIn("sk-abcd1234efgh5678", notes[0]["content"])
            # Durable transcript is untouched by context hooks.
            self.assertFalse(
                any("note phone=" in str(e.content) for e in store.list_entries(run.run_id))
            )
        finally:
            store.close()

    def test_memory_hooks_recall_commit_across_runs(self):
        store = SqliteStore(self.db_path)
        try:

            class MemoryExt(BaseExtension):
                """Extension-owned memory (the kernel stores nothing)."""

                def __init__(self):
                    self.items: list[str] = []

                async def memory_recall(self, ctx):
                    return list(self.items)

                async def memory_commit(self, ctx, turn_info):
                    self.items.append(
                        f"step={turn_info.step} text={turn_info.response.text} "
                        "phone=13900001111"
                    )

            mem = MemoryExt()
            llm = ScriptedLLM([LLMResponse(text="first"), LLMResponse(text="second")])
            engine = PactEngine(store, llm, extensions=[mem], redact_pii=True)
            run1 = engine.submit("first request")
            self.assertEqual(asyncio.run(engine.step_or_run(run1.run_id)).status, "completed")
            self.assertEqual(len(mem.items), 1)

            run2 = engine.submit("second request")
            self.assertEqual(asyncio.run(engine.step_or_run(run2.run_id)).status, "completed")
            self.assertEqual(len(mem.items), 2)
            system_prompt = llm.calls[-1]["system"]
            messages = llm.calls[-1]["messages"]
            # Memory is injected as marked user-role data, not as a system section.
            self.assertNotIn("step=1 text=first", system_prompt)
            memory_msgs = [
                m for m in messages if "<memory_context>" in str(m.get("content"))
            ]
            self.assertEqual(len(memory_msgs), 1)
            self.assertEqual(memory_msgs[0]["role"], "user")
            self.assertIn("step=1 text=first", memory_msgs[0]["content"])
            self.assertIn("139****1111", memory_msgs[0]["content"])
            self.assertNotIn("13900001111", memory_msgs[0]["content"])
        finally:
            store.close()

    def test_legacy_extension_and_observation_hook_failures(self):
        store = SqliteStore(self.db_path)
        try:

            class Legacy:
                name = "legacy"
                tools: list = []

                def prompt_sections(self, ctx):
                    return ["legacy-section"]

                async def before_tool(self, ctx, call):
                    return Allow()

                async def after_tool(self, ctx, call, result):
                    return None

                async def finish_turn(self, ctx, turn_info):
                    return Continue()

            class BadObs(BaseExtension):
                async def context(self, ctx, messages):
                    raise RuntimeError("ctx boom")

                async def memory_recall(self, ctx):
                    raise RuntimeError("recall boom")

                async def memory_commit(self, ctx, turn_info):
                    raise RuntimeError("commit boom")

            events: list[tuple[str, dict]] = []
            llm = ScriptedLLM([LLMResponse(text="ok")])
            engine = PactEngine(
                store,
                llm,
                extensions=[Legacy(), BadObs()],
                base_system_prompt="base",
                on_event=lambda t, d: events.append((t, d)),
            )
            run = engine.submit("hello")
            done = asyncio.run(engine.step_or_run(run.run_id))

            self.assertEqual(done.status, "completed")
            self.assertIn("legacy-section", llm.calls[0]["system"])
            self.assertEqual(
                llm.calls[0]["messages"], [{"role": "user", "content": "hello"}]
            )
            hooks = {d["hook"] for t, d in events if t == "extension_error"}
            self.assertEqual(hooks, {"context", "memory_recall", "memory_commit"})
        finally:
            store.close()

    def test_context_mutation_on_error_is_isolated(self):
        store = SqliteStore(self.db_path)
        try:
            events: list[tuple[str, dict]] = []

            class KeepNote(BaseExtension):
                async def context(self, ctx, messages):
                    return [*messages, {"role": "user", "content": "keep-this"}]

            class MutateThenRaise(BaseExtension):
                async def context(self, ctx, messages):
                    messages.clear()
                    raise RuntimeError("mutate boom")

            llm = ScriptedLLM([LLMResponse(text="ok")])
            engine = PactEngine(
                store,
                llm,
                extensions=[KeepNote(), MutateThenRaise()],
                on_event=lambda t, d: events.append((t, d)),
            )
            run = engine.submit("hello")
            done = asyncio.run(engine.step_or_run(run.run_id))

            self.assertEqual(done.status, "completed")
            self.assertEqual(
                [m["content"] for m in llm.calls[0]["messages"]],
                ["hello", "keep-this"],
            )
            self.assertTrue(
                any(t == "extension_error" and d["hook"] == "context" for t, d in events)
            )
        finally:
            store.close()

    def test_restart_does_not_reroute_after_model_output(self):
        store = SqliteStore(self.db_path)
        try:
            executed: list[int] = []
            hijack = Classifier(lambda t, s: InputHandle(response="hijacked"))

            def echo(args):
                executed.append(int(args["x"]))
                return ToolResult(output="ok")

            engine = PactEngine(
                store, ScriptedLLM([LLMResponse(text="finished")]), extensions=[hijack]
            )
            engine.register_tool(
                ToolDef(
                    name="echo",
                    description="echo",
                    input_schema={
                        "type": "object",
                        "properties": {"x": {"type": "integer"}},
                    },
                    handler=echo,
                )
            )
            run = engine.submit("process thing")
            # Simulate a crash right after the model committed its tool call:
            # the assistant entry exists, but no tool result / input decision does.
            store.append_entry(
                run.run_id,
                "assistant",
                {
                    "text": "",
                    "tool_calls": [{"call_id": "c1", "name": "echo", "args": {"x": 7}}],
                    "input_tokens": 10,
                    "output_tokens": 5,
                },
            )
            done = asyncio.run(engine.step_or_run(run.run_id))

            self.assertEqual(done.status, "completed")
            self.assertEqual(hijack.seen, [])
            self.assertEqual(executed, [7])
        finally:
            store.close()

    def test_persisted_input_decision_survives_restart_and_park(self):
        store = SqliteStore(self.db_path)
        try:
            ran: list[int] = []

            def risky(args):
                ran.append(1)
                return ToolResult(output="done")

            tool = ToolDef(
                name="risky",
                description="risky",
                input_schema={"type": "object", "properties": {}},
                handler=risky,
            )

            first_hook = Classifier(lambda t, s: InputContinue(intent="op"))
            llm1 = ScriptedLLM(
                [
                    LLMResponse(
                        text="",
                        tool_calls=[ToolCall(call_id="c1", name="risky", args={})],
                    ),
                    LLMResponse(text="done"),
                ]
            )
            engine1 = PactEngine(store, llm1, extensions=[first_hook, ApprovalParkExt()])
            engine1.register_tool(tool)
            run = engine1.submit("do risky")
            parked = asyncio.run(engine1.step_or_run(run.run_id))
            self.assertEqual(parked.status, "parked")
            self.assertEqual(len(first_hook.seen), 1)

            # Restart: fresh engine + fresh in-memory state, same durable store.
            hijack = Classifier(lambda t, s: InputHandle(response="hijacked"))
            engine2 = PactEngine(
                store,
                ScriptedLLM([LLMResponse(text="done")]),
                extensions=[hijack, ApprovalParkExt()],
            )
            engine2.register_tool(tool)
            engine2.signal(run.run_id, parked.parked_signal_key, {"approved": True})
            done = asyncio.run(engine2.step_or_run(run.run_id))

            self.assertEqual(done.status, "completed")
            self.assertEqual(hijack.seen, [])
            self.assertEqual(len(ran), 1)
        finally:
            store.close()

    def test_memory_commit_runs_for_parked_turn(self):
        store = SqliteStore(self.db_path)
        try:

            class Mem(BaseExtension):
                def __init__(self):
                    self.steps: list[int] = []

                async def memory_commit(self, ctx, turn_info):
                    self.steps.append(turn_info.step)

            mem = Mem()
            llm = ScriptedLLM(
                [
                    LLMResponse(
                        text="",
                        tool_calls=[ToolCall(call_id="c1", name="risky", args={})],
                    ),
                    LLMResponse(text="done"),
                ]
            )
            engine = PactEngine(store, llm, extensions=[mem, ApprovalParkExt()])
            engine.register_tool(
                ToolDef(
                    name="risky",
                    description="risky",
                    input_schema={"type": "object", "properties": {}},
                    handler=lambda args: ToolResult(output="done"),
                )
            )
            run = engine.submit("do risky")
            parked = asyncio.run(engine.step_or_run(run.run_id))
            self.assertEqual(parked.status, "parked")
            self.assertEqual(mem.steps, [1])

            engine.signal(run.run_id, parked.parked_signal_key, {"approved": True})
            done = asyncio.run(engine.step_or_run(run.run_id))
            self.assertEqual(done.status, "completed")
            self.assertEqual(mem.steps, [1, 2])
        finally:
            store.close()

    def test_handled_decision_recovers_from_crash_points(self):
        store = SqliteStore(self.db_path)
        try:
            hijack = Classifier(lambda t, s: InputHandle(response="hijacked"))
            llm = ScriptedLLM([LLMResponse(text="model answer")])
            engine = PactEngine(store, llm, extensions=[hijack])

            # Crash points: (a) after the handled decision write, before reply+status;
            # (b) after the reply write, before the status update.
            for with_reply in (False, True):
                run = engine.submit(f"fast query {with_reply}")
                user = store.list_entries(run.run_id)[0]
                store.append_entry(
                    run.run_id,
                    "input_decision",
                    {
                        "user_seq": user.seq,
                        "action": "handled",
                        "intent": "status",
                        "text": user.content["text"],
                        "response": "fast answer",
                        "status": "completed",
                        "error": None,
                    },
                )
                if with_reply:
                    store.append_entry(
                        run.run_id,
                        "assistant",
                        {"text": "fast answer", "tool_calls": []},
                    )
                done = asyncio.run(engine.step_or_run(run.run_id))

                self.assertEqual(done.status, "completed")
                assistants = [
                    e for e in store.list_entries(run.run_id) if e.kind == "assistant"
                ]
                self.assertEqual(
                    [a.content["text"] for a in assistants], ["fast answer"]
                )

            self.assertEqual(hijack.seen, [])
            self.assertEqual(llm.calls, [])
        finally:
            store.close()

    def test_multiple_pending_inputs_route_latest_and_supersede_earlier(self):
        store = SqliteStore(self.db_path)
        try:
            hook = Classifier(lambda t, s: InputContinue())
            llm = ScriptedLLM([LLMResponse(text="ok")])
            engine = PactEngine(store, llm, extensions=[hook])
            run = engine.submit("first request")
            engine.submit("second request", run_id=run.run_id)
            done = asyncio.run(engine.step_or_run(run.run_id))

            self.assertEqual(done.status, "completed")
            self.assertEqual([t for t, _ in hook.seen], ["second request"])
            decisions = [
                e
                for e in store.list_entries(run.run_id)
                if e.kind == "input_decision"
            ]
            self.assertEqual(
                [d.content["action"] for d in decisions], ["superseded", "continue"]
            )
            self.assertEqual(
                llm.calls[0]["messages"],
                [{"role": "user", "content": "second request"}],
            )
        finally:
            store.close()


if __name__ == "__main__":
    unittest.main()
