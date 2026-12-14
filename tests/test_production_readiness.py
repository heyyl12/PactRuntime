"""Tests for Trace spans, PII redaction, Bearer token auth, X-Operator audit, and /api/health probes."""
from __future__ import annotations

import asyncio
import json
import sys
import tempfile
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pact.extensions.saga import SagaExtension, rollback_run
from pact.runtime.engine import PactEngine
from pact.runtime.llm import LLMProvider, LLMResponse
from pact.runtime.redaction import redact_text
from pact.runtime.store import SqliteStore
from pact.runtime.types import ToolCall, ToolDef, ToolResult
from pact.server.app import PactWebServer
from pact.server.worker import RuntimeService


class _CapturingLLM(LLMProvider):
    model = "capture-llm"

    def __init__(self, script: list[LLMResponse]) -> None:
        self._script = list(script)
        self.seen_messages: list[list[dict[str, Any]]] = []

    async def complete(
        self,
        system_prompt: str,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
    ) -> LLMResponse:
        self.seen_messages.append(messages)
        if self._script:
            return self._script.pop(0)
        return LLMResponse(text="done", input_tokens=10, output_tokens=5)


def _http_req(
    url: str,
    *,
    method: str = "GET",
    body: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[int, dict[str, Any]]:
    data = None if body is None else json.dumps(body).encode("utf-8")
    req = urllib.request.Request(url, data=data, method=method)
    if body is not None:
        req.add_header("Content-Type", "application/json")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


def _wait_until(predicate, timeout: float = 10.0, interval: float = 0.05):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        val = predicate()
        if val:
            return val
        time.sleep(interval)
    raise TimeoutError("Condition was not satisfied before timeout")


class TestProductionReadiness(unittest.TestCase):
    def test_pii_redaction_preserves_business_ids(self) -> None:
        raw = (
            "Order 10001 TR10001 claim CLM101 depot 5001 code 9001 "
            "key=sk-testdummykey0123456789abcdef01 "
            "手机号13812345678 身份证110105199001011234 卡号6222021234567890123"
        )
        masked = redact_text(raw)
        # Sensitive fields masked
        self.assertNotIn("sk-testdummykey0123456789abcdef01", masked)
        self.assertIn("sk-***", masked)
        self.assertNotIn("13812345678", masked)
        self.assertIn("138****5678", masked)
        self.assertNotIn("110105199001011234", masked)
        self.assertNotIn("6222021234567890123", masked)
        # Business identifiers preserved
        for biz_id in ("10001", "TR10001", "CLM101", "5001", "9001"):
            self.assertIn(biz_id, masked)

    def test_trace_spans_redaction_and_rollback_span(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = SqliteStore(Path(tmp) / "rt.sqlite")
            try:
                state = {"val": 0}

                def mutate(args: dict[str, Any]) -> ToolResult:
                    prev = state["val"]
                    state["val"] += int(args["delta"])
                    return ToolResult(
                        output=f"updated val={state['val']} phone=13900001111",
                        structured={"before": prev, "after": state["val"]},
                        details={
                            "compensate_tool": "undo_mutate",
                            "compensate_args": {"target": prev},
                        },
                    )

                def undo_mutate(args: dict[str, Any]) -> ToolResult:
                    state["val"] = int(args["target"])
                    return ToolResult(output=f"reverted to {state['val']}")

                llm = _CapturingLLM(
                    [
                        LLMResponse(
                            text="",
                            tool_calls=[
                                ToolCall(
                                    call_id="c1", name="mutate", args={"delta": 10}
                                )
                            ],
                            input_tokens=20,
                            output_tokens=8,
                        ),
                        LLMResponse(text="completed", input_tokens=25, output_tokens=6),
                        LLMResponse(text="child done", input_tokens=12, output_tokens=4),
                    ]
                )
                engine = PactEngine(
                    store,
                    llm,
                    extensions=[SagaExtension()],
                    redact_pii=True,
                )
                engine.register_tool(
                    ToolDef(
                        name="mutate",
                        description="Mutate state",
                        input_schema={
                            "type": "object",
                            "properties": {"delta": {"type": "integer"}},
                            "required": ["delta"],
                        },
                        handler=mutate,
                        risk_hint="L1",
                    )
                )
                engine.register_tool(
                    ToolDef(
                        name="undo_mutate",
                        description="Undo mutation",
                        input_schema={
                            "type": "object",
                            "properties": {"target": {"type": "integer"}},
                            "required": ["target"],
                        },
                        handler=undo_mutate,
                        risk_hint="L0",
                    )
                )

                parent = engine.submit(
                    "Apply delta=10 for user 13812345678 key sk-abcd1234efgh5678"
                )
                asyncio.run(engine.step_or_run(parent.run_id))

                # LLM saw masked inputs, while transcript retains raw input
                first_prompt_msg = llm.seen_messages[0][0]["content"]
                self.assertIn("138****5678", first_prompt_msg)
                self.assertNotIn("13812345678", first_prompt_msg)
                self.assertNotIn("sk-abcd1234efgh5678", first_prompt_msg)
                second_tool_msg = llm.seen_messages[1][2]["content"]
                self.assertIn("139****1111", second_tool_msg)

                raw_user_entry = store.list_entries(parent.run_id)[0].content["text"]
                self.assertIn("13812345678", raw_user_entry)

                # Spans linked under LLM parent_span_id and trace_id
                parent_rec = store.get_run(parent.run_id)
                assert parent_rec is not None
                trace_id = parent_rec.metadata["trace_id"]
                spans = store.list_spans(parent.run_id)
                self.assertEqual([s["kind"] for s in spans], ["llm", "tool", "llm"])
                self.assertEqual(spans[1]["parent_span_id"], spans[0]["span_id"])
                self.assertEqual(spans[0]["input_tokens"], 20)

                # Child run inherits parent trace_id
                child = engine.submit("Child follow-up", parent_run_id=parent.run_id)
                asyncio.run(engine.step_or_run(child.run_id))
                child_rec = store.get_run(child.run_id)
                assert child_rec is not None
                self.assertEqual(child_rec.metadata["trace_id"], trace_id)

                # Rollback appends a rollback span on same trace
                asyncio.run(rollback_run(engine, parent.run_id))
                all_trace_spans = store.list_spans_by_trace(trace_id)
                kinds = [s["kind"] for s in all_trace_spans]
                self.assertIn("rollback", kinds)
                self.assertEqual(len({s["run_id"] for s in all_trace_spans}), 2)
            finally:
                store.close()

    def test_auth_operator_trace_and_health_probe(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            service = RuntimeService(
                db_path=Path(tmp) / "runtime.sqlite",
                biz_db_path=Path(tmp) / "biz.sqlite",
                max_concurrency=2,
                demo_mode=True,
            )
            server = PactWebServer(
                service,
                host="127.0.0.1",
                port=0,
                api_token="pact-secret-token",
            )
            server.start_in_thread()
            try:
                base = server.base_url
                # /api/health is open without auth
                code, health = _http_req(f"{base}/api/health")
                self.assertEqual(code, 200)
                self.assertEqual(health["status"], "ok")
                self.assertTrue(health["db"])
                self.assertTrue(health["mcp"]["healthy"])

                # Protected endpoints reject missing/bad token
                code, _ = _http_req(f"{base}/api/metrics")
                self.assertEqual(code, 401)
                code, _ = _http_req(
                    f"{base}/api/metrics",
                    headers={"Authorization": "Bearer wrong"},
                )
                self.assertEqual(code, 401)

                # Query ?token= works (for SSE EventSource clients)
                code, _ = _http_req(f"{base}/api/runs?token=pact-secret-token")
                self.assertEqual(code, 200)

                auth = {"Authorization": "Bearer pact-secret-token"}
                # Submit L2 approval-gated event
                code, ev_out = _http_req(
                    f"{base}/api/events",
                    method="POST",
                    body={
                        "request_id": "prod-l2-1",
                        "text": "Apply high-value adjustment +200 to res-2",
                    },
                    headers=auth,
                )
                self.assertEqual(code, 202)
                run_id = ev_out["submitted"][0]["run"]["run_id"]

                def _is_parked():
                    _, detail = _http_req(f"{base}/api/runs/{run_id}", headers=auth)
                    return detail if detail["run"]["status"] == "parked" else None

                parked_detail = _wait_until(_is_parked)
                sig_key = parked_detail["run"]["parked_signal_key"]

                # Approve with X-Operator attribution
                code, _ = _http_req(
                    f"{base}/api/runs/{run_id}/signal",
                    method="POST",
                    body={"signal_key": sig_key, "payload": {"approved": True}},
                    headers={**auth, "X-Operator": "alice"},
                )
                self.assertEqual(code, 200)

                def _is_done():
                    _, detail = _http_req(f"{base}/api/runs/{run_id}", headers=auth)
                    return detail if detail["run"]["status"] == "completed" else None

                done_detail = _wait_until(_is_done)
                sig_entries = [
                    e for e in done_detail["entries"] if e["kind"] == "signal"
                ]
                self.assertTrue(sig_entries)
                self.assertEqual(sig_entries[0]["content"]["payload"]["operator"], "alice")

                # /api/runs/{id}/trace returns recorded spans
                code, trace_out = _http_req(
                    f"{base}/api/runs/{run_id}/trace", headers=auth
                )
                self.assertEqual(code, 200)
                self.assertGreaterEqual(trace_out["span_count"], 2)
                self.assertTrue(any(s["kind"] == "llm" for s in trace_out["spans"]))
                self.assertTrue(any(s["kind"] == "tool" for s in trace_out["spans"]))

                # Killing the MCP child process degrades /api/health to 503
                for conn in service.mcp._connections.values():
                    if conn._process is not None and conn._process.returncode is None:
                        conn._process.kill()

                def _is_unhealthy():
                    c, h = _http_req(f"{base}/api/health")
                    return (c, h) if c == 503 else None

                h_code, h_body = _wait_until(_is_unhealthy, timeout=5.0)
                self.assertEqual(h_code, 503)
                self.assertEqual(h_body["status"], "unhealthy")
                self.assertFalse(h_body["mcp"]["healthy"])
            finally:
                server.shutdown()


if __name__ == "__main__":
    unittest.main()
