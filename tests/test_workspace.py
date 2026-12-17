"""Team-mode integration with the real HTTP API, SQLite and bundled MCP."""

import asyncio
import json
import urllib.request
from contextlib import closing
from pathlib import Path

import pytest

from pact.access import Access
from pact.extensions.knowledge import KnowledgeExtension
from pact.extensions.memory import MemoryExtension
from pact.extensions.policy import PolicyExtension, load_policy_config
from pact.runtime.engine import PactEngine
from pact.runtime.store import SqliteStore
from pact.runtime.types import BaseExtension, LLMResponse, ToolCall
from pact.server.app import PactWebServer
from pact.server.worker import RuntimeService
from tests.test_extension_hooks import ScriptedLLM
from tests.test_production_readiness import _http_req, _wait_until

CONFIG = Path(__file__).parents[1] / "examples" / "access.yaml"


@pytest.fixture
def identities(monkeypatch):
    tokens = {name: name * 10 for name in ("alice", "bob")}
    for name, value in tokens.items():
        monkeypatch.setenv(f"PACT_{name.upper()}_TOKEN", value)
    return tokens


def test_team_requires_service_bound_policy_before_opening_database(
    tmp_path, identities, monkeypatch
):
    class PretendPolicy(BaseExtension):
        name = "policy"

    monkeypatch.setenv("PACT_ACCESS_FILE", str(CONFIG))
    db = tmp_path / "team.db"
    for combo in (
        [],
        ["context"],
        [PretendPolicy()],
        [PolicyExtension({"default_action": "allow"})],
        ["policy", PolicyExtension({})],
        ["policy", KnowledgeExtension(domain="mock")],
    ):
        with pytest.raises(ValueError, match="policy|Duplicate"):
            RuntimeService(db_path=db, demo_mode=True, extensions=combo)
        assert not db.exists()


def test_custom_team_policy_precedes_other_extensions_without_context(tmp_path, identities):
    class Observer(BaseExtension):
        name = "observer"

        async def before_tool(self, ctx, call):
            pytest.fail("unauthorized resource reached a later extension")

    name = "mcp__mock__get_resource"
    model = ScriptedLLM([LLMResponse("", [ToolCall("r", name, {"resource_id": "res-1"})])])
    selected = [Observer(), "policy"]
    service = RuntimeService(
        db_path=tmp_path / "rt.db", access_file=CONFIG, llm=model, extensions=selected
    )
    selected.clear()
    service.start()
    try:
        assert service.engine.get_extension(PolicyExtension).access is service.access
        bob = service.access.users["bob"]
        rid = service.submit_chat("inspect", actor=bob)["run"]["run_id"]
        _wait_until(lambda: service.store.get_run(rid).status == "completed")
        entries = service.store.list_entries(rid)
        assert any(e.kind == "policy_block" and "Resource" in e.content["reason"] for e in entries)
        assert not any(e.kind == "tool_intent" for e in entries)
    finally:
        service.stop()


@pytest.fixture
def workspace(tmp_path, identities):
    service = RuntimeService(
        db_path=tmp_path / "rt.db", access_file=CONFIG, demo_mode=True, memory_scope="preferences"
    )
    server = PactWebServer(service, port=0, api_token="personal")
    server.start_in_thread()

    def api(name, path, body=None, expected=200):
        code, result = _http_req(
            server.base_url + "/api/" + path,
            method="POST" if body is not None else "GET",
            headers={"Authorization": "Bearer " + identities.get(name, name), "X-Operator": "fake"},
            body=body,
        )
        assert code == expected, (path, code, result)
        return result

    def settled(name, rid):
        def check():
            detail = api(name, "runs/" + rid)
            if detail["run"]["status"] not in ("queued", "running"):
                return detail

        return _wait_until(check)

    try:
        yield api, settled
    finally:
        server.shutdown()


def test_personal_history_memory_metrics_and_request_ids(workspace, identities):
    api, settled = workspace
    api("personal", "metrics", expected=401)
    api("invalid", "runs?token=" + identities["alice"], expected=401)
    forged = {"actor": "bob", "workspace": "other", "trace_id": "shared", "memory_scope": "other"}
    body = {"request_id": "same", "text": "/remember city Paris", "metadata": forged}
    rid = api("alice", "chat", body, 202)["run"]["run_id"]
    saved = settled("alice", rid)
    assert saved["run"]["request_id"] == "same"
    assert saved["run"]["metadata"]["actor"] == "alice"
    assert saved["run"]["metadata"]["trace_id"] != "shared"
    assert api("alice", "chat", body, 202)["run"]["run_id"] == rid
    assert api("bob", "metrics")["total_runs"] == 0
    assert api("bob", "runs")["runs"] == []
    for suffix in ("", "/trace", "/ledger"):
        api("bob", f"runs/{rid}" + suffix, expected=404)
    api("bob", f"runs/{rid}/takeover", {"text": "more"}, 404)
    api("bob", f"runs/{rid}/rollback", {}, 404)
    bob = api("bob", "chat", {"request_id": "same", "text": "/memory"}, 202)["run"]["run_id"]
    assert bob != rid
    assert "暂无记忆" in settled("bob", bob)["entries"][-1]["content"]["text"]
    own = api("alice", "chat", {"text": "/memory"}, 202)["run"]["run_id"]
    assert "city = Paris" in settled("alice", own)["entries"][-1]["content"]["text"]
    assert api("bob", "metrics")["total_runs"] == 1
    assert api("alice", "metrics")["total_runs"] == 2
    event = api("bob", "events", {"text": "/memory", "metadata": forged}, 202)["submitted"][0][
        "run"
    ]
    assert event["metadata"]["actor"] == "bob" and "memory_scope" not in event["metadata"]
    assert "未启用" in settled("bob", event["run_id"])["entries"][-1]["content"]["text"]


def test_session_admission_and_forged_metadata(workspace):
    api, settled = workspace
    body = {"text": "hello", "request_id": "test", "session_id": "plan-A",
            "metadata": {"session_id": "plan-B", "memory_domain": "other", "actor": "bob"}}
    run = api("alice", "chat", body, 202)["run"]
    assert run["metadata"]["session_id"] == "plan-A"
    assert run["metadata"]["memory_domain"] == "mock"
    settled("alice", run["run_id"])
    api("alice", "chat", dict(body, session_id="plan-B"), 400)
    api("alice", "chat", dict(body, session_id="../bad"), 400)
    run = api("bob", "chat", {"text": "/memory", "metadata": body["metadata"]}, 202)["run"]
    assert "session_id" not in run["metadata"]
    assert run["metadata"]["actor"] == "bob"


def test_independent_reviewer_gets_only_scoped_preview_and_owner_can_rollback(workspace):
    api, settled = workspace
    task = api("alice", "metrics")["examples"][2]
    rid = api("alice", "chat", {"text": task}, 202)["run"]["run_id"]
    detail = settled("alice", rid)
    assert detail["progress"]["counts"] == {"parked": 1}
    (review,) = api("bob", "approvals")["approvals"]
    assert (
        review["applicant"] == "alice"
        and review["diff"]
        and review["args"]["resource_id"] == "res-2"
    )
    assert "entries" not in review
    api("bob", f"runs/{rid}", expected=404)
    decision = {
        "signal_key": review["signal_key"],
        "payload": {"approved": True, "operator": "fake"},
    }
    api("alice", f"runs/{rid}/signal", decision, 403)
    api("bob", f"runs/{rid}/signal", {**decision, "signal_key": "old"}, 403)
    assert api("bob", f"runs/{rid}/signal", decision) == {"outcome": "delivered"}
    done = settled("alice", rid)
    assert done["progress"]["counts"] == {"committed": 1}
    assert api("bob", "approvals")["approvals"] == []
    assert (
        next(e["content"] for e in done["entries"] if e["kind"] == "approval_granted")["operator"]
        == "bob"
    )
    duplicate = api("bob", "chat", {"text": task}, 202)["run"]["run_id"]
    other = settled("bob", duplicate)
    assert other["run"]["write_count"] == 0 and not other["actions"]
    last = [e["content"] for e in other["entries"] if e["kind"] == "tool_result"][-1]
    assert last["is_error"] and not last.get("details") and not last.get("structured")
    assert api("alice", f"runs/{rid}/rollback", {})["all_ok"]
    assert settled("alice", rid)["progress"]["counts"] == {"rolled_back": 1}


def test_grants_apply_before_read_preview_and_write_and_no_self_approval(workspace):
    api, settled = workspace
    examples = api("bob", "metrics")["examples"]

    def start(n):
        rid = api("bob", "chat", {"text": examples[n]}, 202)["run"]["run_id"]
        return rid, settled("bob", rid)

    rid, blocked = start(1)
    assert not blocked["actions"]
    assert any(e["kind"] == "policy_block" for e in blocked["entries"])
    assert not any(e["kind"] == "tool_intent" for e in blocked["entries"])
    api("bob", f"runs/{rid}/rollback", {}, 403)
    rid, parked = start(2)
    assert parked["run"]["status"] == "parked"
    assert api("bob", "approvals")["approvals"] == []
    api(
        "bob",
        f"runs/{rid}/signal",
        {"signal_key": parked["run"]["parked_signal_key"], "payload": {"approved": True}},
        403,
    )


def test_team_sse_only_emits_own_run_updates(tmp_path, identities):
    team = RuntimeService(db_path=tmp_path / "rt.db", access_file=CONFIG, demo_mode=True)
    server = PactWebServer(team, port=0)
    server.start_in_thread()
    try:
        request = urllib.request.Request(
            server.base_url + "/api/stream",
            headers={"Authorization": "Bearer " + identities["bob"]},
        )
        with urllib.request.urlopen(request, timeout=5) as stream:
            assert stream.readline().strip() == b"event: connected"
            stream.readline()
            stream.readline()
            team.submit_chat("/memory", actor=team.access.users["alice"])
            target = team.submit_chat("/memory", actor=team.access.users["bob"])["run"]
            assert stream.readline().strip() == b"event: run_updated"
            event = json.loads(stream.readline().removeprefix(b"data: "))
            assert event["run"]["run_id"] == target["run_id"]
    finally:
        server.shutdown()


def test_memory_budget_does_not_truncate_values_or_local_listing(tmp_path):
    db = tmp_path / "rt.db"
    with (
        closing(SqliteStore(db)) as store,
        closing(MemoryExtension(db, scope="team", max_chars=20)) as mem,
    ):
        model = ScriptedLLM()
        engine = PactEngine(store, model, [mem])

        def submit(text):
            run = engine.submit(text, metadata={"memory_scope": "team"})
            asyncio.run(engine.step_or_run(run.run_id))
            return store.list_entries(run.run_id)[-1].content["text"]

        submit("/remember city Paris")
        submit("/remember long " + "z" * 80)
        listing = submit("/memory")
        assert "Paris" in listing and "z" * 80 in listing
        submit("hi")
        recall = model.calls[-1]["messages"][0]["content"]
        assert "city = Paris" in recall and "long" not in recall
        submit("/forget city")
        assert "Paris" not in submit("/memory")


def test_grants_and_workspace_binding(tmp_path, identities, monkeypatch):
    config = load_policy_config(CONFIG)
    config["users"]["bob"]["tools"]["dispatch"] = {"task_ids": [1, 2]}
    bob = Access(config).users["bob"]
    assert bob.allows("dispatch", {"task_ids": [1, 2]})
    for value in (None, True, [], [1, 3], ["1"]):
        assert not bob.allows("dispatch", {"task_ids": value})
    assert not bob.allows("dispatch", {}) and not bob.allows("unlisted", {})
    monkeypatch.setenv("PACT_BOB_TOKEN", identities["alice"])
    with pytest.raises(ValueError):
        Access(config)
    with closing(SqliteStore(tmp_path / "rt.db")) as store:
        store.bind_workspace("team")
        store.bind_workspace("team")
        for other in (None, "another"):
            with pytest.raises(ValueError):
                store.bind_workspace(other)


def test_restarted_team_rechecks_pending_grants_and_keeps_private_memory(tmp_path, identities):
    db = tmp_path / "runtime.db"
    team = RuntimeService(db_path=db, access_file=CONFIG, demo_mode=True, memory_scope="test")
    team.start()
    try:
        alice = team.access.users["alice"]
        cmd = team.submit_chat("/remember city Paris", actor=alice)["run"]["run_id"]
        _wait_until(lambda: team.store.get_run(cmd).status == "completed")
        task = team.get_metrics(alice)["examples"][2]
        rid = team.submit_chat(task, actor=alice)["run"]["run_id"]
        _wait_until(lambda: team.store.get_run(rid).status == "parked")
        (review,) = team.approvals(team.access.users["bob"])
    finally:
        team.stop()

    grants = load_policy_config(CONFIG)
    grants["users"]["bob"]["tools"]["mcp__mock__apply_mutation"] = {"resource_id": ["res-1"]}
    path = tmp_path / "access.json"
    path.write_text(json.dumps(grants), encoding="utf8")
    team = RuntimeService(db_path=db, access_file=path, demo_mode=True, memory_scope="test")
    team.start()
    try:
        alice, bob = team.access.users["alice"], team.access.users["bob"]
        assert not team.approvals(bob)
        with pytest.raises(PermissionError):
            team.deliver_signal(rid, review["signal_key"], {"approved": True}, actor=bob)
        assert team.store.get_run(rid).status == "parked"
        for user in (alice, bob):
            cmd = team.submit_chat("/memory", actor=user)["run"]["run_id"]
            _wait_until(lambda rid=cmd: team.store.get_run(rid).status == "completed")
            assert ("Paris" in team.store.list_entries(cmd)[-1].content["text"]) == (user is alice)
    finally:
        team.stop()


def test_restricted_skill_catalog_and_prompt(tmp_path, identities):
    config = load_policy_config(CONFIG)
    config["users"]["alice"]["tools"]["load_skill"] = {"skill_name": ["allowed"]}
    access = Access(config)
    for name in ("allowed", "private"):
        (tmp_path / f"{name}.md").write_text(
            f"---\nname: {name}\ndescription: {name}\n---\n{name} body", encoding="utf8"
        )
    llm = ScriptedLLM()
    policy = PolicyExtension({"default_action": "allow"}, access=access)
    with (
        closing(SqliteStore(tmp_path / "rt.db")) as store,
        closing(KnowledgeExtension(domain="test", skills_dir=tmp_path, access=access)) as kb,
    ):
        engine = PactEngine(store, llm, [policy, kb])
        for name in ("alice", "bob"):
            run = engine.submit(
                "allowed private", metadata={"workspace": access.workspace, "actor": name}
            )
            asyncio.run(engine.step_or_run(run.run_id))
        assert "allowed" in llm.calls[0]["system"] and "private" not in llm.calls[0]["system"]
        assert "allowed" not in llm.calls[1]["system"] and "private" not in llm.calls[1]["system"]
        assert kb._handle_load_skill({"query": "private", "skill_name": "allowed"}).is_error
