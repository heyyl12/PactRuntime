"""Generic SQLite-backed stdio MCP server for testing PactRuntime without business lock-in."""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import time
import uuid
from pathlib import Path
from typing import Any

if __package__:
    from ..stdio import error as _err, ok as _ok, serve
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from stdio import error as _err, ok as _ok, serve


def _init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        PRAGMA journal_mode=WAL;
        CREATE TABLE IF NOT EXISTS resources (
            resource_id TEXT PRIMARY KEY,
            value REAL NOT NULL,
            status TEXT NOT NULL DEFAULT 'active'
        );
        CREATE TABLE IF NOT EXISTS operations (
            operation_id TEXT PRIMARY KEY,
            resource_id TEXT NOT NULL,
            delta REAL NOT NULL,
            before_value REAL NOT NULL,
            after_value REAL NOT NULL,
            reason TEXT NOT NULL,
            reverted INTEGER NOT NULL DEFAULT 0,
            created_at REAL NOT NULL
        );
        """
    )
    conn.execute(
        "INSERT OR IGNORE INTO resources (resource_id, value, status) VALUES ('res-1', 100.0, 'active')"
    )
    conn.execute(
        "INSERT OR IGNORE INTO resources (resource_id, value, status) VALUES ('res-2', 500.0, 'active')"
    )
    conn.commit()


TOOLS_SPEC = [
    {
        "name": "get_resource",
        "description": "Read current resource state and balance/value.",
        "inputSchema": {
            "type": "object",
            "properties": {"resource_id": {"type": "string"}},
            "required": ["resource_id"],
        },
        "x-pact-replay": "safe",
        "x-pact-risk": "L0",
    },
    {
        "name": "list_operations",
        "description": "List recent mutations applied to a resource.",
        "inputSchema": {
            "type": "object",
            "properties": {"resource_id": {"type": "string"}},
            "required": ["resource_id"],
        },
        "x-pact-replay": "safe",
        "x-pact-risk": "L0",
    },
    {
        "name": "apply_mutation",
        "description": "Apply a numeric delta mutation to a resource; supports dry_run preview and compensation.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "resource_id": {"type": "string"},
                "delta": {"type": "number"},
                "reason": {"type": "string"},
                "dry_run": {"type": "boolean"},
            },
            "required": ["resource_id", "delta", "reason"],
        },
        "x-pact-replay": "idempotent",
        "x-pact-dry-run": True,
        "x-pact-compensate-tool": "mcp__mock__revert_mutation",
        "x-pact-risk": "L2",
    },
    {
        "name": "revert_mutation",
        "description": "Compensation tool that reverts an operation_id back to its before_value.",
        "inputSchema": {
            "type": "object",
            "properties": {"operation_id": {"type": "string"}},
            "required": ["operation_id"],
        },
        "x-pact-replay": "idempotent",
        "x-pact-risk": "L1",
    },
]


def _handle_tool_call(conn: sqlite3.Connection, name: str, args: dict[str, Any]) -> dict[str, Any]:
    if name == "get_resource":
        rid = args["resource_id"]
        row = conn.execute(
            "SELECT resource_id, value, status FROM resources WHERE resource_id = ?", (rid,)
        ).fetchone()
        if row is None:
            return _err(f"Resource {rid} not found")
        data = {"resource_id": row["resource_id"], "value": row["value"], "status": row["status"]}
        return _ok(data)

    if name == "list_operations":
        rid = args["resource_id"]
        rows = conn.execute(
            "SELECT operation_id, delta, before_value, after_value, reason, reverted FROM operations WHERE resource_id = ? ORDER BY created_at ASC",
            (rid,),
        ).fetchall()
        ops = [dict(r) for r in rows]
        return {"content": [{"type": "text", "text": json.dumps(ops)}], "structuredContent": {"operations": ops}}

    if name == "apply_mutation":
        rid = args["resource_id"]
        delta = float(args["delta"])
        reason = str(args["reason"])
        dry_run = bool(args.get("dry_run", False))

        row = conn.execute("SELECT value, status FROM resources WHERE resource_id = ?", (rid,)).fetchone()
        if row is None:
            return _err(f"Resource {rid} not found")
        before_val = float(row["value"])
        after_val = before_val + delta

        if dry_run:
            preview = {
                "dry_run": True,
                "resource_id": rid,
                "before": {"value": before_val},
                "after": {"value": after_val},
                "delta": delta,
                "reason": reason,
            }
            return _ok(preview, meta={"before_snapshot": {"resource_id": rid, "value": before_val}})

        fail_reason = os.environ.get("MOCK_FAIL_ON_REASON")
        if fail_reason and reason == fail_reason:
            return _err(f"Injected fault for reason={reason}", injected=True)

        op_id = f"op_{uuid.uuid4().hex[:10]}"
        conn.execute("UPDATE resources SET value = ? WHERE resource_id = ?", (after_val, rid))
        conn.execute(
            "INSERT INTO operations (operation_id, resource_id, delta, before_value, after_value, reason, reverted, created_at) VALUES (?, ?, ?, ?, ?, ?, 0, ?)",
            (op_id, rid, delta, before_val, after_val, reason, time.time()),
        )
        payload = {
            "operation_id": op_id,
            "resource_id": rid,
            "before": {"value": before_val},
            "after": {"value": after_val},
            "compensate_tool": "mcp__mock__revert_mutation",
            "compensate_args": {"operation_id": op_id},
        }
        return _ok(payload, meta={
            "before_snapshot": {"resource_id": rid, "value": before_val},
            "compensate_tool": payload["compensate_tool"],
            "compensate_args": payload["compensate_args"],
        })

    if name == "revert_mutation":
        op_id = args["operation_id"]
        op = conn.execute("SELECT * FROM operations WHERE operation_id = ?", (op_id,)).fetchone()
        if op is None:
            return _err(f"Operation {op_id} not found")
        if op["reverted"]:
            data = {"operation_id": op_id, "already_reverted": True, "restored_value": op["before_value"]}
            return _ok(data)
        conn.execute(
            "UPDATE resources SET value = value - ? WHERE resource_id = ?",
            (op["delta"], op["resource_id"]),
        )
        conn.execute("UPDATE operations SET reverted = 1 WHERE operation_id = ?", (op_id,))
        row = conn.execute("SELECT value FROM resources WHERE resource_id = ?", (op["resource_id"],)).fetchone()
        data = {
            "operation_id": op_id,
            "reverted": True,
            "resource_id": op["resource_id"],
            "restored_value": float(row["value"]),
        }
        return _ok(data)

    return _err(f"Unknown tool: {name}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", default=os.environ.get("MOCK_MCP_DB", "mock_mcp.sqlite"))
    args = parser.parse_args()

    db_path = Path(args.db)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    _init_db(conn)

    serve("mock-business-mcp", TOOLS_SPEC, conn, lambda name, args: _handle_tool_call(conn, name, args))


if __name__ == "__main__":
    main()
