"""Shared stdio transport and result envelopes for the three bundled MCP servers."""

from __future__ import annotations

import json
import sqlite3
import sys
from collections.abc import Callable
from typing import Any

if __package__:
    from .receipts import describe, dispatch
else:  # A plugin's server.py was launched as a standalone script.
    from receipts import describe, dispatch


def ok(data: Any, *, meta: dict | None = None, fields: tuple[str, ...] = ()) -> dict:
    """Project public JSON once, keeping structured evidence and rollback data intact."""
    public = data
    if isinstance(data, dict):
        private = {"_meta", "before_snapshot", "compensate_tool", "compensate_args"}
        public = {k: v for k, v in data.items() if k not in private and (not fields or k in fields)}
    text = json.dumps(public, ensure_ascii=False, separators=(",", ":"))
    result = {"content": [{"type": "text", "text": text}], "structuredContent": data}
    if meta is not None:
        result["_meta"] = meta
    return result


def error(msg: str, *, injected: bool = False) -> dict:
    return {
        "isError": True,
        "_meta": {"injected_fault": injected},
        "content": [{"type": "text", "text": msg}],
    }


def serve(
    name: str,
    tools: list[dict],
    conn: sqlite3.Connection | None,
    invoke: Callable[[str, dict], dict],
) -> None:
    """Serve line-delimited JSON-RPC. Use UTF-8 even on hosts with a legacy code page."""
    sys.stdin.reconfigure(encoding="utf-8")
    sys.stdout.reconfigure(encoding="utf-8")
    try:
        for line in sys.stdin:
            try:
                req = json.loads(line)
            except json.JSONDecodeError:
                continue
            if not isinstance(req, dict) or req.get("id") is None:
                continue
            method = req.get("method")
            resp = {"jsonrpc": "2.0", "id": req["id"]}
            if method == "initialize":
                resp["result"] = {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": name, "version": "0.1.0"},
                }
            elif method == "tools/list":
                resp["result"] = {"tools": describe(tools, conn)}
            elif method == "tools/call":
                resp["result"] = dispatch(conn, req.get("params") or {}, invoke)
            else:
                resp["error"] = {"code": -32601, "message": f"Method not found: {method}"}
            print(json.dumps(resp, ensure_ascii=False), flush=True)
    finally:
        if conn is not None:
            conn.close()
