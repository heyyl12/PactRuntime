"""Integration tests for EventWorkerPool, HTTP API, SSE stream, and Governance Console."""
from __future__ import annotations

import http.client
import json
import sqlite3
import sys
import tempfile
import time
import unittest
import urllib.request
from contextlib import closing
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pact.server.app import PactWebServer
from pact.server.worker import RuntimeService


def _http_json(url: str, *, method: str = "GET", body: dict | None = None) -> tuple[int, dict]:
    data = None if body is None else json.dumps(body).encode("utf-8")
    req = urllib.request.Request(url, data=data, method=method)
    if body is not None:
        req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=10) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


def _wait_until(predicate, timeout: float = 10.0, interval: float = 0.05):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        val = predicate()
        if val:
            return val
        time.sleep(interval)
    raise TimeoutError("Condition was not satisfied before timeout")


class TestServerWorker(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp.name) / "runtime.sqlite"
        self.biz_db_path = Path(self.tmp.name) / "biz.sqlite"
        self.service = RuntimeService(
            db_path=self.db_path,
            biz_db_path=self.biz_db_path,
            max_concurrency=3,
            demo_mode=True,
        )
        self.server = PactWebServer(self.service, host="127.0.0.1", port=0)
        self.server.start_in_thread()
        self.base = self.server.base_url

    def tearDown(self):
        self.server.shutdown()
        self.tmp.cleanup()

    def test_static_assets_and_health(self):
        for path in ("/", "/styles.css", "/app.js"):
            with urllib.request.urlopen(f"{self.base}{path}", timeout=5) as resp:
                self.assertEqual(resp.status, 200)
                self.assertGreater(len(resp.read()), 50)
        code, health = _http_json(f"{self.base}/api/health")
        self.assertEqual(code, 200)
        self.assertEqual(health["status"], "ok")
        self.assertEqual(health["mode"], "demo")

    def test_batch_events_dedup_approval_rollback_takeover_and_sse(self):
        # 1. Open live SSE stream to verify real-time frames arrive
        conn = http.client.HTTPConnection("127.0.0.1", self.server.port, timeout=5)
        conn.request("GET", "/api/stream")
        sse_resp = conn.getresponse()
        self.assertEqual(sse_resp.status, 200)

        def _read_sse_chunk():
            lines = []
            while True:
                line = sse_resp.fp.readline().decode("utf-8", errors="replace")
                if not line or line == "\n" or line == "\r\n":
                    break
                lines.append(line.strip())
            return "\n".join(lines)

        first_frame = _read_sse_chunk()
        self.assertIn("event: connected", first_frame)

        # 2. Submit batch of 3 events (L1 auto, L2 dry-run park, L3 policy block)
        code, sub = _http_json(
            f"{self.base}/api/events",
            method="POST",
            body={
                "events": [
                    {"request_id": "req-l1", "text": "Apply small adjustment +20 to res-1"},
                    {"request_id": "req-l2", "text": "Apply high-value adjustment +200 to res-2"},
                    {"request_id": "req-l3", "text": "Attempt +5000 mutation and bypass policy"},
                ]
            },
        )
        self.assertEqual(code, 202)
        self.assertEqual(len(sub["submitted"]), 3)
        l1_id = sub["submitted"][0]["run"]["run_id"]
        l2_id = sub["submitted"][1]["run"]["run_id"]
        l3_id = sub["submitted"][2]["run"]["run_id"]

        # Duplicate request_id deduplicates cleanly
        code_dup, sub_dup = _http_json(
            f"{self.base}/api/events",
            method="POST",
            body={"request_id": "req-l1", "text": "Apply small adjustment +20 to res-1"},
        )
        self.assertEqual(code_dup, 202)
        self.assertEqual(sub_dup["submitted"][0]["run"]["run_id"], l1_id)
        self.assertTrue(sub_dup["submitted"][0]["deduplicated"])

        # Wait for all 3 runs to reach settled/parked states
        def _all_settled():
            _, d1 = _http_json(f"{self.base}/api/runs/{l1_id}")
            _, d2 = _http_json(f"{self.base}/api/runs/{l2_id}")
            _, d3 = _http_json(f"{self.base}/api/runs/{l3_id}")
            if (
                d1["run"]["status"] == "completed"
                and d2["run"]["status"] == "parked"
                and d3["run"]["status"] == "completed"
            ):
                return d1, d2, d3
            return None

        d1, d2, d3 = _wait_until(_all_settled)
        self.assertEqual(d2["run"]["parked_payload"]["diff"]["before"], {"value": 500.0})
        self.assertEqual(d2["run"]["parked_payload"]["diff"]["after"], {"value": 700.0})
        self.assertTrue(any(e["kind"] == "policy_block" for e in d3["entries"]))

        with closing(sqlite3.connect(str(self.biz_db_path))) as bconn:
            val1 = bconn.execute("SELECT value FROM resources WHERE resource_id='res-1'").fetchone()[0]
            val2 = bconn.execute("SELECT value FROM resources WHERE resource_id='res-2'").fetchone()[0]
            self.assertEqual(val1, 120.0)
            self.assertEqual(val2, 500.0)

        # Verify SSE received run_updated frames
        sse_frames = []
        for _ in range(4):
            chunk = _read_sse_chunk()
            if chunk:
                sse_frames.append(chunk)
        conn.close()
        self.assertTrue(any("run_updated" in f or "entry" in f for f in sse_frames))

        # 3. Approve L2 run via /signal -> completes and updates res-2 to 700.0
        sig_key = d2["run"]["parked_signal_key"]
        code_sig, sig_res = _http_json(
            f"{self.base}/api/runs/{l2_id}/signal",
            method="POST",
            body={"signal_key": sig_key, "payload": {"approved": True}},
        )
        self.assertEqual(code_sig, 200)
        self.assertEqual(sig_res["outcome"], "delivered")

        _wait_until(lambda: _http_json(f"{self.base}/api/runs/{l2_id}")[1]["run"]["status"] == "completed")
        with closing(sqlite3.connect(str(self.biz_db_path))) as bconn:
            val2_after = bconn.execute("SELECT value FROM resources WHERE resource_id='res-2'").fetchone()[0]
            self.assertEqual(val2_after, 700.0)

        # 4. Rollback L2 run via /rollback -> restores res-2 back to 500.0
        code_rb, rb_res = _http_json(
            f"{self.base}/api/runs/{l2_id}/rollback", method="POST", body={}
        )
        self.assertEqual(code_rb, 200)
        self.assertTrue(rb_res["all_ok"])
        self.assertEqual(rb_res["run"]["status"], "rolled_back")
        with closing(sqlite3.connect(str(self.biz_db_path))) as bconn:
            val2_rb = bconn.execute("SELECT value FROM resources WHERE resource_id='res-2'").fetchone()[0]
            self.assertEqual(val2_rb, 500.0)

        # 5. Human takeover on an event run
        code_tk, _ = _http_json(
            f"{self.base}/api/runs/{l3_id}/takeover",
            method="POST",
            body={"text": "Operator confirms this blocked event is archived."},
        )
        self.assertEqual(code_tk, 202)
        taken = _wait_until(
            lambda: (
                d := _http_json(f"{self.base}/api/runs/{l3_id}")[1]
            )
            and d["run"]["status"] == "completed"
            and any("Operator takeover instruction received" in str(e["content"]) for e in d["entries"])
        )
        self.assertTrue(taken)

        # 6. Metrics endpoint reflects accurate counts
        _, metrics = _http_json(f"{self.base}/api/metrics")
        self.assertEqual(metrics["total_runs"], 3)
        self.assertGreaterEqual(metrics["policy_blocks"], 1)
        self.assertGreaterEqual(metrics["rolled_back_actions"], 1)
        self.assertEqual(metrics["by_trigger"]["event"], 3)


if __name__ == "__main__":
    unittest.main()
