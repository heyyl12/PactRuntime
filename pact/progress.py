"""Bounded ledger evidence shared by the model view and run detail page."""

from __future__ import annotations

import json
from collections import Counter

from pact.runtime.projection import wire_size
from pact.runtime.redaction import redact_text
from pact.runtime.types import Entry

_NEEDS_ATTENTION = {"uncertain", "rollback_failed", "parked", "intent", "approved", "failed"}


def action_progress(actions: list[dict], entries: list[Entry]) -> dict:
    """Count each ledger row once, even after a replay. Show unresolved actions first."""
    counts = Counter(row["status"] for row in actions)
    if not actions:
        return {"counts": {}, "items": []}
    approved = {e.content["call_id"] for e in entries if e.kind == "approval_granted"}
    verified = {e.content["call_id"] for e in entries if e.kind == "reconciled"}
    items = []
    for row in sorted(actions, key=lambda r: (r["status"] not in _NEEDS_ATTENTION, -r["id"]))[:8]:
        # Only short business references from original call arguments. No result.details,
        # snapshots, free text, compensation payloads or operator names.
        refs = {}
        for key, value in row["args"].items():
            if len(refs) == 4:
                break
            if (
                (
                    key.endswith(("_id", "_no", "_amount"))
                    or key in {"amount", "delta", "target_status"}
                )
                and isinstance(value, (str, int, float))
                and len(str(value)) <= 48
            ):
                refs[key] = redact_text(str(value))
        items.append(
            {
                "id": row["id"],
                "tool": row["tool_name"],
                "status": row["status"],
                "approved": row["call_id"] in approved,
                "verified": row["call_id"] in verified,
                "refs": refs,
            }
        )
    return {"counts": dict(counts), "items": items}


def ledger_note(progress: dict, limit: int) -> str:
    """Retain whole facts. Counts cover rows that did not fit in the detail budget."""
    if not progress["counts"]:
        return ""
    text = "Ledger: " + ", ".join(f"{k}={v}" for k, v in progress["counts"].items())
    for item in progress["items"]:
        line = f"\n#{item['id']} {item['status']} {item['tool']}"
        if item["approved"]:
            line += " (approval granted)"
        if item["verified"]:
            line += " (verified)"
        if wire_size(text + line) > limit:
            break
        text += line
        refs = " " + json.dumps(item["refs"], ensure_ascii=False, separators=(",", ":"))
        if item["refs"] and wire_size(text + refs) <= limit:
            text += refs
    return text if wire_size(text) <= limit else ""
