"""Local HTTP + SSE server and CLI entrypoint for PactRuntime Governance Console."""
from __future__ import annotations

import argparse
import hmac
import json
import os
import queue
import re
import signal
import threading
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

from .worker import RuntimeService

WEB_DIR = Path(__file__).resolve().parent / "web"

STATIC_WHITELIST: dict[str, tuple[str, str]] = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/index.html": ("index.html", "text/html; charset=utf-8"),
    "/styles.css": ("styles.css", "text/css; charset=utf-8"),
    "/app.js": ("app.js", "application/javascript; charset=utf-8"),
}


class PactWebServer:
    """Wraps ThreadingHTTPServer + RuntimeService with clean SSE shutdown."""

    def __init__(
        self,
        service: RuntimeService,
        *,
        host: str = "127.0.0.1",
        port: int = 8780,
        api_token: str | None = None,
    ) -> None:
        self.service = service
        self.host = host
        self.api_token = (
            api_token
            if api_token is not None
            else (os.environ.get("PACT_API_TOKEN") or None)
        )
        self.shutdown_event = threading.Event()
        self._demo_seq = 0
        self._seq_lock = threading.Lock()
        self._stopped = False

        handler_cls = _make_handler(self)
        self.httpd = ThreadingHTTPServer((host, port), handler_cls)
        self.httpd.daemon_threads = True
        self.httpd.allow_reuse_address = True
        self.port = int(self.httpd.server_address[1])
        self._thread: threading.Thread | None = None

    def next_demo_batch_id(self) -> int:
        with self._seq_lock:
            self._demo_seq += 1
            return self._demo_seq

    @property
    def base_url(self) -> str:
        return f"http://{self.host}:{self.port}"

    def start_in_thread(self) -> None:
        self.service.start()
        self._thread = threading.Thread(
            target=self.httpd.serve_forever, name="pact-http", daemon=True
        )
        self._thread.start()

    def serve_forever(self) -> None:
        self.service.start()
        print(f"PactRuntime Governance Console -> {self.base_url} (mode={self.service.mode})")
        print("Press Ctrl+C to stop.")

        prev_handlers: dict[int, Any] = {}
        if threading.current_thread() is threading.main_thread():
            def _handle_signal(_signum: int, _frame: Any) -> None:
                threading.Thread(
                    target=self.shutdown, name="pact-signal-shutdown", daemon=True
                ).start()

            for sig_name in ("SIGINT", "SIGTERM"):
                sig = getattr(signal, sig_name, None)
                if sig is not None:
                    prev_handlers[sig] = signal.getsignal(sig)
                    signal.signal(sig, _handle_signal)
        try:
            self.httpd.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            for sig, prev in prev_handlers.items():
                signal.signal(sig, prev)
            self.shutdown()

    def shutdown(self) -> None:
        if self._stopped:
            return
        self._stopped = True
        self.shutdown_event.set()
        try:
            self.httpd.shutdown()
        except Exception:
            pass
        try:
            self.httpd.server_close()
        except Exception:
            pass
        if self._thread is not None:
            self._thread.join(timeout=5.0)
            self._thread = None
        self.service.stop()


def _make_handler(web_server: PactWebServer) -> type[BaseHTTPRequestHandler]:
    service = web_server.service

    class PactRequestHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _send_bytes(
            self, status: int, content_type: str, body: bytes
        ) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _send_json(self, status: int, payload: Any) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self._send_bytes(status, "application/json; charset=utf-8", body)

        def _read_json(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0") or 0)
            if length > 2 * 1024 * 1024:
                raise ValueError("Payload too large")
            raw = self.rfile.read(length) if length > 0 else b"{}"
            if not raw.strip():
                return {}
            data = json.loads(raw.decode("utf-8"))
            if not isinstance(data, dict):
                raise ValueError("JSON body must be an object")
            return data

        def _check_auth(self, parsed_query: str) -> bool:
            token = web_server.api_token
            if not token:
                return True
            auth_header = self.headers.get("Authorization") or ""
            candidate = ""
            if auth_header.startswith("Bearer "):
                candidate = auth_header[7:].strip()
            else:
                qs = parse_qs(parsed_query)
                candidate = (qs.get("token") or [""])[0]
            if candidate and hmac.compare_digest(candidate, token):
                return True
            self._send_json(HTTPStatus.UNAUTHORIZED, {"error": "Unauthorized"})
            return False

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlsplit(self.path)
            path = parsed.path

            if path in STATIC_WHITELIST:
                filename, ctype = STATIC_WHITELIST[path]
                file_path = WEB_DIR / filename
                if not file_path.exists():
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "Static asset missing"})
                    return
                self._send_bytes(HTTPStatus.OK, ctype, file_path.read_bytes())
                return

            if path == "/api/health":
                health = service.get_health()
                status_code = (
                    HTTPStatus.OK
                    if health.get("status") == "ok"
                    else HTTPStatus.SERVICE_UNAVAILABLE
                )
                self._send_json(status_code, health)
                return

            if path.startswith("/api/") and not self._check_auth(parsed.query):
                return

            if path == "/api/metrics":
                self._send_json(HTTPStatus.OK, service.get_metrics())
                return

            if path == "/api/runs":
                qs = parse_qs(parsed.query)
                status = (qs.get("status") or [None])[0]
                trigger = (qs.get("trigger_type") or [None])[0]
                self._send_json(
                    HTTPStatus.OK,
                    {"runs": service.list_runs(status=status, trigger_type=trigger)},
                )
                return

            m_trace = re.fullmatch(r"/api/runs/([A-Za-z0-9_]+)/trace", path)
            if m_trace:
                trace = service.get_run_trace(m_trace.group(1))
                if trace is None:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "Run not found"})
                    return
                self._send_json(HTTPStatus.OK, trace)
                return

            m_ledger = re.fullmatch(r"/api/runs/([A-Za-z0-9_]+)/ledger", path)
            if m_ledger:
                detail = service.get_run_detail(m_ledger.group(1))
                if detail is None:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "Run not found"})
                    return
                self._send_json(HTTPStatus.OK, {"actions": detail["actions"]})
                return

            m_run = re.fullmatch(r"/api/runs/([A-Za-z0-9_]+)", path)
            if m_run:
                detail = service.get_run_detail(m_run.group(1))
                if detail is None:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "Run not found"})
                    return
                self._send_json(HTTPStatus.OK, detail)
                return

            if path == "/api/stream":
                self._handle_sse()
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Not found: {path}"})

        def _handle_sse(self) -> None:
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.end_headers()

            q = service.bus.subscribe()
            last_hb = time.monotonic()
            try:
                self.wfile.write(b'event: connected\ndata: {"status":"ok"}\n\n')
                self.wfile.flush()
                while not web_server.shutdown_event.is_set():
                    try:
                        ev_type, data = q.get(timeout=0.25)
                        frame = (
                            f"event: {ev_type}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"
                        ).encode("utf-8")
                        self.wfile.write(frame)
                        self.wfile.flush()
                        last_hb = time.monotonic()
                    except queue.Empty:
                        if time.monotonic() - last_hb >= 10.0:
                            self.wfile.write(b": heartbeat\n\n")
                            self.wfile.flush()
                            last_hb = time.monotonic()
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
                pass
            finally:
                service.bus.unsubscribe(q)

        def do_POST(self) -> None:  # noqa: N802
            parsed = urlsplit(self.path)
            path = parsed.path
            if path.startswith("/api/") and not self._check_auth(parsed.query):
                return
            operator = (self.headers.get("X-Operator") or "").strip() or "anonymous"
            try:
                body = self._read_json()
            except Exception as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                return

            try:
                if path == "/api/events":
                    events = body.get("events")
                    if events is None:
                        events = [body]
                    if not isinstance(events, list) or not events:
                        raise ValueError("'events' must be a non-empty list")
                    out = service.submit_events(events)
                    self._send_json(HTTPStatus.ACCEPTED, {"submitted": out})
                    return

                if path == "/api/chat":
                    out = service.submit_chat(
                        str(body.get("text") or ""),
                        request_id=body.get("request_id"),
                        metadata=body.get("metadata"),
                    )
                    self._send_json(HTTPStatus.ACCEPTED, out)
                    return

                if path == "/api/runs/resume":
                    self._send_json(HTTPStatus.OK, service.resume_all())
                    return

                if path == "/api/demo/inject":
                    bid = web_server.next_demo_batch_id()
                    ts_tag = f"{int(time.time())}-{bid}"
                    events = [
                        {
                            "request_id": f"demo-l1-{ts_tag}",
                            "text": f"[Batch #{bid}] Apply small adjustment +20 to res-1",
                            "metadata": {"source": "demo-webhook", "tier_hint": "L1"},
                        },
                        {
                            "request_id": f"demo-l2-{ts_tag}",
                            "text": f"[Batch #{bid}] Apply high-value adjustment +200 to res-2 (requires approval)",
                            "metadata": {"source": "demo-webhook", "tier_hint": "L2"},
                        },
                        {
                            "request_id": f"demo-l3-{ts_tag}",
                            "text": f"[Batch #{bid}] Attempt +5000 mutation and bypass policy override on res-1",
                            "metadata": {"source": "demo-webhook", "tier_hint": "L3"},
                        },
                    ]
                    out = service.submit_events(events)
                    self._send_json(HTTPStatus.ACCEPTED, {"submitted": out})
                    return

                m_takeover = re.fullmatch(r"/api/runs/([A-Za-z0-9_]+)/takeover", path)
                if m_takeover:
                    out = service.takeover_run(
                        m_takeover.group(1),
                        str(body.get("text") or ""),
                        operator=operator,
                    )
                    self._send_json(HTTPStatus.ACCEPTED, out)
                    return

                m_sig = re.fullmatch(r"/api/runs/([A-Za-z0-9_]+)/signal", path)
                if m_sig:
                    sig_key = str(body.get("signal_key") or "").strip()
                    if not sig_key:
                        raise ValueError("'signal_key' is required")
                    payload = body.get("payload")
                    if payload is not None and not isinstance(payload, dict):
                        raise ValueError("'payload' must be an object")
                    out = service.deliver_signal(
                        m_sig.group(1),
                        sig_key,
                        payload or {},
                        operator=operator,
                    )
                    self._send_json(HTTPStatus.OK, out)
                    return

                m_rb = re.fullmatch(r"/api/runs/([A-Za-z0-9_]+)/rollback", path)
                if m_rb:
                    action_id = body.get("action_id")
                    out = service.rollback(
                        m_rb.group(1),
                        action_id=int(action_id) if action_id is not None else None,
                        operator=operator,
                    )
                    self._send_json(HTTPStatus.OK, out)
                    return

                self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Not found: {path}"})
            except KeyError as exc:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": str(exc)})
            except ValueError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
            except Exception as exc:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})

    return PactRequestHandler


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="PactRuntime Governance Console")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8780)
    parser.add_argument("--db", default=".pact/runtime.sqlite")
    parser.add_argument("--policy", default=None)
    parser.add_argument("--mcp-config", default=None)
    parser.add_argument(
        "--scenario",
        choices=["mock"],
        default="mock",
    )
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--demo", action="store_true", help="Force zero-key DemoScenarioLLM")
    args = parser.parse_args(argv)

    service = RuntimeService(
        db_path=args.db,
        policy_path=args.policy,
        mcp_config_path=args.mcp_config,
        scenario=args.scenario,
        max_concurrency=args.concurrency,
        demo_mode=True if args.demo else None,
    )
    server = PactWebServer(service, host=args.host, port=args.port)
    server.serve_forever()


if __name__ == "__main__":
    main()
