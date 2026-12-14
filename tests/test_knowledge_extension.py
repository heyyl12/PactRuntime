"""Unit tests for KnowledgeExtension: domain isolation, CJK+ASCII FTS5 search, SOP injection, Policy synergy."""
from __future__ import annotations

import asyncio
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pact.extensions.knowledge import KnowledgeExtension
from pact.extensions.policy import PolicyExtension
from pact.runtime.engine import PactEngine
from pact.runtime.store import SqliteStore
from pact.runtime.types import LLMResponse, ToolCall, ToolDef, ToolResult


class ScriptedLLM:
    def __init__(self, script):
        self.model = "mock-llm"
        self._script = list(script)
        self.prompts = []

    async def complete(self, system_prompt, messages, tools):
        self.prompts.append(system_prompt)
        if not self._script:
            return LLMResponse(text="done", input_tokens=5, output_tokens=5)
        return self._script.pop(0)


def _create_sample_domains(base: Path) -> tuple[Path, Path]:
    dom_a = base / "domain_a"
    (dom_a / "skills").mkdir(parents=True)
    (dom_a / "knowledge").mkdir(parents=True)
    (dom_a / "skills" / "quota_sop.md").write_text(
        "---\nname: quota_sop\ndescription: Quota adjustment workflow\ntriggers: 配额, 调整, adjustment\n---\nAlways inspect balance before adjusting quota.\n",
        encoding="utf-8",
    )
    (dom_a / "knowledge" / "handbook_a.md").write_text(
        "# 配额与变更规范\n\n## 小额自动调整阈值\n单次调整额度不超过 100 单位可自动执行；超过 100 必须经过 Dry-Run 审批挂起。\n\n## 受限实体\n严禁对 BLOCKED_VENDOR 执行出账。\n",
        encoding="utf-8",
    )

    dom_b = base / "domain_b"
    (dom_b / "skills").mkdir(parents=True)
    (dom_b / "knowledge").mkdir(parents=True)
    (dom_b / "skills" / "dispatch_sop.md").write_text(
        "---\nname: dispatch_sop\ndescription: Dispatch failover procedure\ntriggers: 调度, 改派, failover\n---\nCheck target capacity with query_pool before reassigning tasks.\n",
        encoding="utf-8",
    )
    (dom_b / "knowledge" / "handbook_b.md").write_text(
        "# 任务调度手册\n\n## 批量改派规则\n单批改派上限 5 条任务，超出部分需人工确认。\n\n## 故障熔断\n节点连续返回 HTTP 503 时触发降级策略 NODE_FALLBACK。\n",
        encoding="utf-8",
    )
    return dom_a, dom_b


class TestKnowledgeExtension(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp.name) / "kb.sqlite"
        self.dom_a, self.dom_b = _create_sample_domains(Path(self.tmp.name))

    def tearDown(self):
        self.tmp.cleanup()

    def test_domain_isolation_and_fts5_cjk_search(self):
        ext_a = KnowledgeExtension(
            domain="domain_a",
            skills_dir=self.dom_a / "skills",
            knowledge_dir=self.dom_a / "knowledge",
        )
        ext_b = KnowledgeExtension(
            domain="domain_b",
            skills_dir=self.dom_b / "skills",
            knowledge_dir=self.dom_b / "knowledge",
        )
        try:
            self.assertTrue(ext_a._fts_available)
            self.assertTrue(ext_b._fts_available)

            # Pure Chinese 2-char/multi-char queries hit FTS5 index directly
            hits_a = ext_a.search_chunks("自动调整阈值", top_k=2)
            self.assertGreaterEqual(len(hits_a), 1)
            self.assertIn("100", hits_a[0]["content"])
            self.assertEqual(ext_a.search_chunks("NODE_FALLBACK", top_k=2), [])

            hits_b = ext_b.search_chunks("批量改派上限", top_k=2)
            self.assertGreaterEqual(len(hits_b), 1)
            self.assertIn("5 条任务", hits_b[0]["content"])
            self.assertEqual(ext_b.search_chunks("BLOCKED_VENDOR", top_k=2), [])

            # On-demand load_skill tool
            load_tool = next(t for t in ext_a.tools if t.name == "load_skill")
            res = load_tool.handler({"skill_name": "quota_sop"})
            self.assertFalse(res.is_error)
            self.assertIn("adjusting quota", res.output)
        finally:
            ext_a.close()
            ext_b.close()

    def test_prompt_injection_and_policy_require_knowledge_lookup(self):
        async def run():
            store = SqliteStore(self.db_path)
            kb_ext = KnowledgeExtension(
                domain="domain_a",
                skills_dir=self.dom_a / "skills",
                knowledge_dir=self.dom_a / "knowledge",
            )
            policy_cfg = {
                "default_action": "deny",
                "tools": {
                    "search_knowledge": {"risk": "L0", "action": "allow"},
                    "load_skill": {"risk": "L0", "action": "allow"},
                    "apply_quota": {
                        "risk": "L1",
                        "action": "allow_audited",
                        "require_prior_reads": ["search_knowledge"],
                    },
                },
            }
            executed = []
            try:
                llm = ScriptedLLM(
                    [
                        LLMResponse(
                            "",
                            [ToolCall("w1", "apply_quota", {"amount": 50})],
                        ),
                        LLMResponse(
                            "",
                            [ToolCall("k1", "search_knowledge", {"query": "小额自动调整阈值"})],
                        ),
                        LLMResponse(
                            "",
                            [ToolCall("w2", "apply_quota", {"amount": 50})],
                        ),
                        LLMResponse("completed after checking handbook"),
                    ]
                )
                engine = PactEngine(
                    store,
                    llm,
                    extensions=[PolicyExtension(policy_cfg), kb_ext],
                )
                engine.register_tool(
                    ToolDef(
                        name="apply_quota",
                        description="apply quota change",
                        input_schema={
                            "type": "object",
                            "properties": {"amount": {"type": "number"}},
                            "required": ["amount"],
                        },
                        handler=lambda args: (
                            executed.append(args["amount"])
                            or ToolResult(output=f"applied {args['amount']}")
                        ),
                        replay="idempotent",
                    )
                )

                r = engine.submit("请帮我办理配额调整 50 单位", trigger_type="event")
                out = await engine.step_or_run(r.run_id)
                self.assertEqual(out.status, "completed")
                self.assertEqual(executed, [50])

                self.assertTrue(llm.prompts)
                self.assertIn("[Matched SOP Skill: quota_sop]", llm.prompts[0])

                entries = store.list_entries(r.run_id)
                blocks = [e for e in entries if e.kind == "policy_block"]
                self.assertEqual(len(blocks), 1)
                self.assertIn("search_knowledge", blocks[0].content["reason"])
            finally:
                kb_ext.close()
                store.close()

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
