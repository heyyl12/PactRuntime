"""SQLite receipt and mutation share one transaction. Only for the bundled MCPs."""
import json
import sqlite3
from typing import Any, Callable


def describe(tools: list[dict], conn: sqlite3.Connection | None) -> list[dict]:
    return [
        {**tool, "x-pact-operation-id": conn is not None,
         "x-pact-replay": "idempotent" if conn is not None else "once"}
        if tool.get("x-pact-replay") == "idempotent" else tool
        for tool in tools
    ]


def dispatch(conn: sqlite3.Connection | None, params: dict[str, Any],
             invoke: Callable[[str, dict], dict]) -> dict:
    name = params["name"]
    args = dict(params.get("arguments") or {})
    key = (params.get("_meta") or {}).get("pact/operationId")
    if conn is None:
        return invoke(name, args)
    if not key or args.get("dry_run"):
        with conn:
            return invoke(name, args)

    request = json.dumps([name, args], sort_keys=True, separators=(",", ":"))
    with conn:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("""CREATE TABLE IF NOT EXISTS pact_receipts (
            operation_id TEXT PRIMARY KEY, request TEXT NOT NULL, response TEXT NOT NULL)""")
        row = conn.execute("SELECT request, response FROM pact_receipts WHERE operation_id=?",
                           (key,)).fetchone()
        if row:
            if request != row[0]:
                return {"isError": True, "content": [{"type": "text", "text": "Operation ID conflict"}]}
            return json.loads(row[1])
        result = invoke(name, args)
        if result.get("isError"):
            conn.rollback()
            return result
        conn.execute("INSERT INTO pact_receipts VALUES (?, ?, ?)", (key, request, json.dumps(result)))
        return result
