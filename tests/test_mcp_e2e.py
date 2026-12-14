"""End-to-end test over a real stdio MCP server subprocess with Policy + Saga + Breaker."""
from __future__ import annotations

from contextlib import closing
import asyncio
import sqlite3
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
from pact.mcp.client import McpManager
from pact.runtime.engine import PactEngine
from pact.runtime.store import SqliteStore
from pact.runtime.types import LLMResponse, ToolCall


class ScriptedLLM:
    def __init__(self, script):
        self.model = "mock-llm"
        self._script = list(script)

    async def complete(self, system_prompt, messages, tools):
        if not self._script:
            return LLMResponse(text="done", input_tokens=5, output_tokens=5)
        return self._script.pop(0)


class TestMcpEndToEnd(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.runtime_db = Path(self.tmp.name) / "runtime.sqlite"
        self.biz_db = Path(self.tmp.name) / "business.sqlite"

    def tearDown(self):
        self.tmp.cleanup()

    def test_real_stdio_mcp_policy_approval_fault_and_saga_rollback(self):
        async def run():
            store = SqliteStore(self.runtime_db)
            mcp = McpManager()
            server_script = str(ROOT / "pact" / "plugins" / "mock_business_mcp.py")
            try:
                await mcp.connect_server(
                    "mock",
                    sys.executable,
                    [server_script, "--db", str(self.biz_db)],
                    env={"MOCK_FAIL_ON_REASON": "injected_crash"},
                )

                policy_cfg = {
                    "default_action": "deny",
                    "tools": {
                        "mcp__mock__get_resource": {"risk": "L0", "action": "allow"},
                        "mcp__mock__list_operations": {"risk": "L0", "action": "allow"},
                        "mcp__mock__apply_mutation": {
                            "risk": "L2",
                            "action": "require_approval",
                            "require_prior_reads": ["mcp__mock__get_resource"],
                            "idempotency_fields": ["resource_id", "reason"],
                            "deny_if": [{"field": "delta", "op": "abs_gt", "value": 1000}],
                        },
                        "mcp__mock__revert_mutation": {
                            "risk": "L1",
                            "action": "allow_audited",
                        },
                    },
                }

                llm = ScriptedLLM(
                    [
                        # 1. Blind mutation blocked by Read-Before-Write
                        LLMResponse(
                            text="",
                            tool_calls=[
                                ToolCall(
                                    "c1",
                                    "mcp__mock__apply_mutation",
                                    {"resource_id": "res-1", "delta": 50, "reason": "step1"},
                                )
                            ],
                        ),
                        # 2. Read succeeds, then mutation parks with real MCP dry_run Diff
                        LLMResponse(
                            text="",
                            tool_calls=[
                                ToolCall(
                                    "c2",
                                    "mcp__mock__get_resource",
                                    {"resource_id": "res-1"},
                                ),
                                ToolCall(
                                    "c3",
                                    "mcp__mock__apply_mutation",
                                    {"resource_id": "res-1", "delta": 50, "reason": "step1"},
                                ),
                            ],
                        ),
                        # 3. After approval, second mutation fails via injected fault
                        LLMResponse(
                            text="",
                            tool_calls=[
                                ToolCall(
                                    "c4",
                                    "mcp__mock__apply_mutation",
                                    {
                                        "resource_id": "res-1",
                                        "delta": 25,
                                        "reason": "injected_crash",
                                    },
                                )
                            ],
                        ),
                        # Approve c4 too so it actually invokes MCP and hits fault
                        LLMResponse(text="second mutation failed"),
                    ]
                )

                engine = PactEngine(
                    store,
                    llm,
                    extensions=[
                        PolicyExtension(policy_cfg),
                        SagaExtension(),
                        BreakerExtension(max_steps=15),
                    ],
                )
                for td in mcp.to_tool_defs():
                    engine.register_tool(td)

                r = engine.submit("update res-1 safely", trigger_type="event")
                p1 = await engine.step_or_run(r.run_id)
                self.assertEqual(p1.status, "parked")
                self.assertEqual(p1.parked_signal_key, "approval:c3")
                self.assertEqual(p1.parked_payload["diff"]["before"], {"value": 100.0})
                self.assertEqual(p1.parked_payload["diff"]["after"], {"value": 150.0})

                # Approve c3 -> commits +50 to SQLite, then proposes c4 and parks
                self.assertEqual(
                    engine.signal(r.run_id, "approval:c3", {"approved": True}),
                    "delivered",
                )
                p2 = (await engine.resume_all())[0]
                self.assertEqual(p2.status, "parked")
                self.assertEqual(p2.parked_signal_key, "approval:c4")

                # Verify res-1 is currently 150.0 in real business SQLite
                with closing(sqlite3.connect(str(self.biz_db))) as conn:
                    val = conn.execute(
                        "SELECT value FROM resources WHERE resource_id = 'res-1'"
                    ).fetchone()[0]
                    self.assertEqual(val, 150.0)

                # Approve c4 -> hits injected fault -> completes turn
                self.assertEqual(
                    engine.signal(r.run_id, "approval:c4", {"approved": True}),
                    "delivered",
                )
                done = (await engine.resume_all())[0]
                self.assertEqual(done.status, "completed")

                # Rollback run via Saga -> invokes mcp__mock__revert_mutation -> restores 100.0
                rb = await rollback_run(engine, r.run_id)
                self.assertTrue(rb["all_ok"])
                self.assertEqual(len(rb["rolled_back"]), 1)

                with closing(sqlite3.connect(str(self.biz_db))) as conn:
                    val_after = conn.execute(
                        "SELECT value FROM resources WHERE resource_id = 'res-1'"
                    ).fetchone()[0]
                    self.assertEqual(val_after, 100.0)
            finally:
                await mcp.disconnect_all()
                store.close()

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
