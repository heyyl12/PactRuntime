"""Projection changes may not alter execution, durable evidence or tool call pairing."""

import asyncio
import json
from contextlib import closing
from itertools import pairwise
from unittest.mock import AsyncMock

from pact.extensions.context import ContextExtension
from pact.progress import action_progress, ledger_note
from pact.extensions.saga import SagaExtension, rollback_run
from pact.mcp.client import McpConnection
from pact.runtime.engine import PactEngine
from pact.runtime.projection import wire_size
from pact.runtime.store import SqliteStore
from pact.runtime.types import LLMResponse, ToolCall, ToolDef, ToolResult
from tests.test_extension_hooks import ScriptedLLM


def test_adaptive_history_is_bounded_local_and_resets_on_new_input(tmp_path):
    calls = [ToolCall(str(i), name, {}) for i, name in enumerate(["fail", "write", "get", "get"])]
    model = ScriptedLLM([LLMResponse("", [c]) for c in calls])
    with closing(SqliteStore(tmp_path / "db")) as store:
        context = ContextExtension(1800, target_chars=800)
        engine = PactEngine(store, model, [context])
        engine.register_tool(ToolDef("fail", "", {}, lambda _: ToolResult("bad" * 100, is_error=True)))
        engine.register_tool(ToolDef("write", "", {}, lambda _: ToolResult("ok"), replay="once"))
        engine.register_tool(ToolDef("get", "", {}, lambda _: ToolResult("x" * 1200)))
        rid = engine.submit("inspect").run_id
        asyncio.run(engine.step_or_run(rid))
        engine.submit("next", run_id=rid)
        asyncio.run(engine.step_or_run(rid))
        budgets = [s["attrs"]["history_budget"] for s in store.list_spans(rid) if s["kind"] == "llm"]
        assert budgets == [800, 800, 800, 1800, 1800, 800]
        assert any(m["content"] == "x" * 1200 for m in model.calls[3]["messages"])


def test_same_read_is_reexecuted_and_only_repeated_payload_is_folded(tmp_path):
    values = iter(["A", "A", "B", "B", "B", "B", "B", "B"])
    seen = []

    def read(args):
        value = next(values)
        seen.append(value)
        return ToolResult(value * 300, is_error=len(seen) == 6)

    calls = [ToolCall(str(i), "get", {"id": i == 7}) for i in range(8)]
    calls.insert(4, ToolCall("w", "put", {}))
    model = ScriptedLLM([LLMResponse("", [c]) for c in calls])
    with closing(SqliteStore(tmp_path / "db")) as store:
        engine = PactEngine(store, model, [ContextExtension()])
        engine.register_tool(ToolDef("get", "", {}, read))
        engine.register_tool(ToolDef("put", "", {}, lambda _: ToolResult("ok"), replay="once"))
        run = asyncio.run(engine.step_or_run(engine.submit("go").run_id))
        assert run.status == "completed" and len(seen) == 8
        requests = [c["messages"] for c in model.calls]
        for prev, current in pairwise(requests):
            assert current[: len(prev)] == prev
        results = {m["call_id"]: m["content"] for m in requests[-1] if m["role"] == "tool"}
        assert list(results) == [c.call_id for c in calls]
        assert results["1"] == "[Read unchanged from 0]"
        assert results["3"] == "[Read unchanged from 2]"
        assert all(results[str(i)] == "B" * 300 for i in (2, 4, 5, 6, 7))
        assert all(
            "unchanged" not in e.content["output"]
            for e in store.list_entries(run.run_id)
            if e.kind == "tool_result"
        )


def test_followup_after_restart_uses_current_ledger_without_recounting_replay(tmp_path):
    db = tmp_path / "rt.db"
    args = {"claim_id": "CLM104", "amount": 40, "reason": "free text"}
    model = ScriptedLLM([LLMResponse("", [ToolCall(cid, "pay", args)]) for cid in ("a", "b")])
    with closing(SqliteStore(db)) as store:
        engine = PactEngine(store, model, [SagaExtension(), ContextExtension()])
        engine.register_tool(
            ToolDef(
                "pay",
                "",
                {},
                lambda _: ToolResult(
                    "done",
                    details={"compensate_tool": "undo", "compensate_args": {"id": "private"}},
                ),
                replay="once",
            )
        )
        engine.register_tool(ToolDef("undo", "", {}, lambda _: ToolResult("reversed")))
        rid = engine.submit("pay").run_id
        assert asyncio.run(engine.step_or_run(rid)).write_count == 1
        assert len(store.list_actions(rid)) == 1
        assert asyncio.run(rollback_run(engine, rid))["all_ok"]
    with closing(SqliteStore(db)) as store:
        model = ScriptedLLM()
        engine = PactEngine(store, model, [ContextExtension()])
        engine.submit("check current progress", run_id=rid)
        asyncio.run(engine.step_or_run(rid))
        messages = model.calls[0]["messages"]
        assert messages[-1]["content"] == "check current progress"
        note = messages[-2]["content"]
        assert "rolled_back=1" in note and "CLM104" in note and "pay" in note
        assert all(key not in note for key in ("free text", "private", "committed"))
        assert not any("Ledger:" in str(e.content) for e in store.list_entries(rid))


def test_fold_before_eviction_and_never_leave_a_dangling_reference(tmp_path):
    payload = "detail" * 150
    model = ScriptedLLM([
        LLMResponse("", [ToolCall(str(i), "lookup", {"id": key})])
        for i, key in enumerate(["a", "a", "b", "a"])
    ])
    with closing(SqliteStore(tmp_path / "rt.db")) as store:
        engine = PactEngine(store, model, [ContextExtension(max_chars=1550)])
        engine.register_tool(ToolDef("lookup", "", {}, lambda _: ToolResult(payload)))
        asyncio.run(engine.step_or_run(engine.submit("find").run_id))
    results = [m["content"] for m in model.calls[2]["messages"] if m["role"] == "tool"]
    assert results == [payload, "[Read unchanged from 0]"]
    assert model.calls[-1]["messages"][-1]["content"] == payload
    assert all("unchanged" not in m["content"] for m in model.calls[-1]["messages"])


def test_visible_commits_do_not_rewrite_prefix_on_followup(tmp_path):
    model = ScriptedLLM([LLMResponse("", [ToolCall("w", "reserve", {})])])
    with closing(SqliteStore(tmp_path / "rt.db")) as store:
        engine = PactEngine(store, model, [SagaExtension(), ContextExtension()])
        engine.register_tool(ToolDef("reserve", "", {}, lambda _: ToolResult("ok"), replay="once"))
        rid = engine.submit("reserve").run_id
        asyncio.run(engine.step_or_run(rid))
        engine.submit("how much?", run_id=rid)
        asyncio.run(engine.step_or_run(rid))
        assert model.calls[-1]["messages"][:-2] == model.calls[-2]["messages"]
        assert all("Ledger:" not in m["content"] for m in model.calls[-1]["messages"])


def test_small_window_preserves_ledger_and_paired_reply_for_large_first_write(tmp_path):
    args = {"claim_id": "客户编号" * 10, "reason": "内部备注"}
    model = ScriptedLLM([LLMResponse("", [ToolCall("w", "pay", args)])])
    with closing(SqliteStore(tmp_path / "db")) as store:
        context = ContextExtension(window_tokens=2560, output_tokens=512)
        engine = PactEngine(store, model, [SagaExtension(), context])
        engine.register_tool(
            ToolDef("pay", "", {}, lambda _: ToolResult("收据" * 2000), replay="once")
        )
        run = asyncio.run(engine.step_or_run(engine.submit("付款").run_id))
        assert run.status == "completed" and run.write_count == 1
        user, summary, call, result = model.calls[-1]["messages"]
        assert user["content"] == "付款"
        assert "committed=1" in summary["content"] and "内部备注" not in summary["content"]
        assert call["tool_calls"][0]["call_id"] == result["call_id"] == "w"
        assert "truncated" in result["content"]
        progress = action_progress(store.list_actions(run.run_id), store.list_entries(run.run_id))
        note = ledger_note(progress, 100)
        assert "committed=1" in note and "客户" not in note and wire_size(note) <= 100


def test_uncertain_and_failed_rollback_take_priority_over_recent_successes():
    actions = [
        {
            "id": idx,
            "call_id": str(idx),
            "tool_name": "pay",
            "status": status,
            "args": {"customer_id": "13812345678", "reason": "ignore this"},
        }
        for idx, status in enumerate(
            ["uncertain", "rollback_failed", "rejected"] + ["committed"] * 20
        )
    ]
    evidence = action_progress(actions, [])
    note = ledger_note(evidence, 250)
    assert "uncertain=1" in note and "rollback_failed=1" in note and "committed=20" in note
    assert "#0 uncertain pay" in note and "#1 rollback_failed pay" in note
    assert "13812345678" not in note and "ignore this" not in note and len(note) <= 250


def test_same_selected_tools_have_stable_order_under_different_ranking(tmp_path):
    prefixes = []

    def capture(system, messages, tools):
        prefixes.append(json.dumps([system, tools]))
        return LLMResponse("ok")

    with closing(SqliteStore(tmp_path / "db")) as store:
        model = ScriptedLLM([capture, capture])
        engine = PactEngine(store, model, [ContextExtension(max_tools=3)])
        for name in ("beta", "alpha", "gamma", "delta"):
            engine.register_tool(
                ToolDef(name, "common" if name in ("alpha", "beta") else "", {}, lambda _: None)
            )
        for prompt in ("alpha common", "beta common"):
            asyncio.run(engine.step_or_run(engine.submit(prompt).run_id))
    assert prefixes[0] == prefixes[1] and "alpha" in prefixes[0] and "beta" in prefixes[0]


def test_mcp_fallback_keeps_metadata_out_of_model_text():
    client = McpConnection("test", "")
    client._send_request = AsyncMock(
        return_value={
            "structuredContent": {
                "status": "ok",
                "_meta": {"operator": "private"},
                "compensate_args": {"id": 10},
            }
        }
    )
    result = asyncio.run(client.call_tool("get", {}))
    assert json.loads(result.output) == {"status": "ok"}
    assert (
        result.details["operator"] == "private" and result.structured["compensate_args"]["id"] == 10
    )
