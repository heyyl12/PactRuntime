"""Integration checks against real projections, durable entries and the mock MCP."""

import asyncio
import sqlite3
from contextlib import closing

import pytest

from pact.extensions.context import ContextExtension
from pact.extensions.intent import IntentExtension
from pact.extensions.memory import MemoryExtension
from pact.extensions.policy import PolicyExtension
from pact.extensions.saga import SagaExtension
from pact.runtime.engine import PactEngine
from pact.runtime.store import SqliteStore
from pact.runtime.types import BaseExtension, LLMResponse, ToolCall, ToolDef, ToolResult
from pact.server.worker import RuntimeService
from tests.test_extension_hooks import ScriptedLLM


@pytest.fixture
def store(tmp_path):
    with closing(SqliteStore(tmp_path / "runtime.sqlite")) as db:
        yield db


def drive(engine, text, **kwargs):
    run = engine.submit(text, **kwargs)
    return asyncio.run(engine.step_or_run(run.run_id))


def test_tool_filter_checks_invocation_and_restores_intent_after_restart(store):
    calls = []

    def capture(system, messages, tools):
        assert {t["name"] for t in tools} == {"get"}
        assert messages[-1]["content"] == "adjust res-1"
        return LLMResponse("", [ToolCall("a", "put", {})])

    def engine(llm):
        result = PactEngine(store, llm, [IntentExtension(), SagaExtension()])
        result.register_tool(ToolDef("get", "", {}, lambda _: ToolResult("ok")))
        result.register_tool(ToolDef("put", "", {}, lambda _: calls.append(1), replay="once"))
        return result

    run = drive(engine(ScriptedLLM([capture])), "/read adjust res-1")
    assert run.status == "completed" and not calls
    assert store.list_actions(run.run_id) == []
    assert any(e.kind == "policy_block" for e in store.list_entries(run.run_id))

    # Crash after persisting the assistant call, before tool invocation.
    rid = engine(ScriptedLLM()).submit("查询 res-1").run_id
    seq = store.list_entries(rid)[0].seq
    store.append_entry(
        rid, "input_decision", {"user_seq": seq, "action": "continue", "intent": "query"}
    )
    store.append_entry(
        rid, "assistant", {"tool_calls": [{"call_id": "b", "name": "put", "args": {}}]}
    )
    recovered = engine(ScriptedLLM())
    assert asyncio.run(recovered.step_or_run(rid)).status == "completed"
    assert not calls and not store.list_actions(rid)
    drive(recovered, "先查询再修改 res-1", run_id=rid)
    assert "Read-only request" not in recovered.llm.calls[-1]["system"]


def test_policy_promoted_writes_and_multiple_filters(store):
    class HideSecond(BaseExtension):
        def tool_allowed(self, ctx, tool):
            return tool.name != "second"

    def model(system, messages, tools):
        assert [t["name"] for t in tools] == ["first"]
        return LLMResponse("", [ToolCall("x", "first", {}), ToolCall("y", "second", {})])

    policy = PolicyExtension({"tools": {"first": {"action": "allow_audited", "risk": "L1"}}})
    engine = PactEngine(
        store, ScriptedLLM([model]), [HideSecond(), IntentExtension(), policy, SagaExtension()]
    )
    for name in ("first", "second"):
        engine.register_tool(ToolDef(name, "", {}, lambda _: pytest.fail("should be blocked")))
    run = drive(engine, "请帮我查询当前状态，不要修改")
    assert run.status == "completed"
    assert len([e for e in store.list_entries(run.run_id) if e.kind == "policy_block"]) == 2
    assert not store.list_actions(run.run_id)


def test_compression_keeps_batches_and_full_audit_across_approval(store):
    events = []
    replies = [
        LLMResponse("", [ToolCall("r1", "read", {}), ToolCall("r2", "read", {})]),
        LLMResponse("", [ToolCall("r3", "read", {}), ToolCall("w", "write", {})]),
    ]

    def engine(llm):
        policy = PolicyExtension(
            {
                "tools": {
                    "read": {"risk": "L0", "action": "allow"},
                    "write": {
                        "risk": "L2",
                        "action": "require_approval",
                        "require_prior_reads": ["read"],
                    },
                }
            }
        )
        instance = PactEngine(
            store,
            llm,
            [ContextExtension(1100), policy, SagaExtension()],
            on_event=lambda t, d: events.append((t, d)),
        )
        instance.register_tool(
            ToolDef("read", "", {}, lambda _: ToolResult("start" + "x" * 5000 + "end"))
        )
        instance.register_tool(
            ToolDef("write", "", {}, lambda _: ToolResult("paid"), replay="once")
        )
        return instance

    run = drive(engine(ScriptedLLM(replies)), "keep this constraint")
    assert run.status == "parked"
    model = ScriptedLLM()
    restarted = engine(model)
    restarted.signal(run.run_id, run.parked_signal_key, {"approved": True})
    done = asyncio.run(restarted.step_or_run(run.run_id))
    assert done.status == "completed" and done.write_count == 1
    messages = model.calls[0]["messages"]
    assert messages[0]["content"] == "keep this constraint"
    assert "compressed" in messages[1]["content"]
    assert "committed=1" in messages[1]["content"]
    assert "write (approval granted)" in messages[1]["content"]
    assert [t["call_id"] for t in messages[-3]["tool_calls"]] == ["r3", "w"]
    assert [m["call_id"] for m in messages[-2:]] == ["r3", "w"]
    assert "truncated" in messages[-2]["content"] and messages[-2]["content"].endswith("end")
    assert messages[-1]["content"] == "paid"
    audit = [e for e in store.list_entries(run.run_id) if e.kind == "tool_result"]
    assert [len(e.content["output"]) for e in audit] == [5008, 5008, 5008, 4]
    stats = [data for event, data in events if event == "context_compacted"]
    assert stats[-1]["after_chars"] <= 1100 < stats[-1]["before_chars"]


def test_long_projection_retains_current_constraints_and_reports_soft_overflow(store):
    events = []
    model = ScriptedLLM(
        [LLMResponse("", [ToolCall(f"r{i}", "fetch", {"page": i})]) for i in range(20)]
    )
    engine = PactEngine(
        store, model, [ContextExtension(4096)], on_event=lambda t, d: events.append((t, d))
    )
    engine.register_tool(
        ToolDef("fetch", "", {}, lambda args: ToolResult(f"page {args['page']} " + "x" * 1200))
    )
    run = drive(engine, "keep the original goal")
    last = model.calls[-1]["messages"]
    assert run.step_count == 21 and last[0]["content"] == "keep the original goal"
    assert last[-1]["content"].startswith("page 19 ")
    assert all(
        m["role"] != "tool" or last[i - 1]["tool_calls"][0]["call_id"] == m["call_id"]
        for i, m in enumerate(last)
    )
    stats = [data for t, data in events if t == "context_compacted"][-1]
    assert stats["after_chars"] <= 4096 and stats["before_chars"] > 20_000
    assert not stats["over_budget"]

    constraint = "exact user constraint " * 500
    drive(engine, constraint, run_id=run.run_id)
    assert model.calls[-1]["messages"][-1]["content"] == constraint
    assert [data for t, data in events if t == "context_compacted"][-1]["over_budget"]


def test_memory_bound_and_workspace_change(store):
    meta = {"memory_scope": "one"}
    with closing(MemoryExtension(store.db_path, scope="one")) as memory:
        engine = PactEngine(store, ScriptedLLM(), [memory])
        for i in range(12):
            drive(engine, f"/remember k{i} value{i}", metadata=meta)
        refused = drive(engine, "/remember k12 more", metadata=meta)
        assert "已满" in store.list_entries(refused.run_id)[-1].content["text"]
        drive(engine, "/remember k1 changed", metadata=meta)
        drive(engine, "/forget k2", metadata=meta)
        drive(engine, "/remember k12 more", metadata=meta)
        run = drive(engine, "/memory", metadata=meta)
        listing = store.list_entries(run.run_id)[-1].content["text"]
        assert (
            len(listing.splitlines()) == 12
            and "k1 = changed" in listing
            and "k12 = more" in listing
        )
    with closing(MemoryExtension(store.db_path, scope="two")) as memory:
        engine = PactEngine(store, ScriptedLLM(), [memory])
        drive(engine, "/remember k0 other", metadata={"memory_scope": "two"})
        drive(engine, "resume old workspace", run_id=run.run_id)
        assert engine.llm.calls[0]["messages"] == [
            {"role": "user", "content": "resume old workspace"}
        ]


def test_workspace_preferences_isolation_replay_and_forget(store):
    llm = ScriptedLLM()
    meta = {"memory_scope": "a"}
    with closing(MemoryExtension(store.db_path, scope="a")) as memory:
        engine = PactEngine(store, llm, [memory, IntentExtension(), ContextExtension(512)])
        command = drive(engine, "/remember city 杭州", metadata=meta)
        drive(engine, "/remember city 上海", metadata=meta)
        drive(engine, "/remember secret 13812345678", metadata=meta)
        drive(engine, "/remember city 深圳", metadata=meta, trigger_type="event")
        assert not llm.calls
        assert not engine.convert_to_llm(store.list_entries(command.run_id))
        drive(engine, "event", metadata=meta, trigger_type="event")
        drive(engine, "different", metadata={"memory_scope": "b"})
        assert all(len(c["messages"]) == 1 for c in llm.calls)

    with closing(MemoryExtension(store.db_path, scope="a")) as memory:
        engine = PactEngine(store, llm, [memory, ContextExtension(512)])
        drive(engine, "hello", metadata=meta)
        recall = llm.calls[-1]["messages"][0]
        assert recall["role"] == "user" and "<memory_context>" in recall["content"]
        assert "city = 上海" in recall["content"] and "secret" not in recall["content"]
        assert "上海" not in llm.calls[-1]["system"]
        listed = drive(engine, "/memory", metadata=meta)
        assert store.list_entries(listed.run_id)[-1].content["text"] == "city = 上海"
        drive(engine, "/forget city", metadata=meta)
        drive(engine, "continue", run_id=listed.run_id)
        assert llm.calls[-1]["messages"] == [{"role": "user", "content": "continue"}]


def test_stale_memory_command_after_crash_does_not_restore_forgotten_value(store):
    meta = {"memory_scope": "a"}
    with closing(MemoryExtension(store.db_path, scope="a")) as memory:
        llm = ScriptedLLM()
        engine = PactEngine(store, llm, [memory])
        old = engine.submit("/remember city Paris", metadata=meta)
        drive(engine, "/forget city", metadata=meta)
        asyncio.run(engine.step_or_run(old.run_id))
        drive(engine, "hello", metadata=meta)
        assert llm.calls[-1]["messages"] == [{"role": "user", "content": "hello"}]


def test_demo_read_only_with_real_mcp(tmp_path):
    service = RuntimeService(db_path=tmp_path / "runtime.sqlite", demo_mode=True)
    try:
        service.start()

        async def wait_for_run(rid):
            while service.store.get_run(rid).status in {"queued", "running"}:
                await asyncio.sleep(0.01)
            return service.get_run_detail(rid)

        for text in ("/read 查询 res-1", "查询 res-1 的余额", "/remember language 中文"):
            run = service.submit_chat(text, metadata={"memory_scope": "forged"})["run"]
            assert run["metadata"]["memory_scope"] is None
            detail = service._run_coro(wait_for_run(run["run_id"]), timeout=5)
            assert detail["run"]["status"] == "completed" and not detail["actions"]
            if text.startswith("/remember"):
                assert detail["run"]["step_count"] == 0
            else:
                assert "100.0" in detail["entries"][-1]["content"]["text"]
        with closing(sqlite3.connect(service.biz_db_path)) as db:
            assert db.execute("SELECT count(*) FROM operations").fetchone()[0] == 0
    finally:
        service.stop()
