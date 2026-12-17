"""Pull-based quality observer. Reads persisted evidence, never participates in execution."""

from __future__ import annotations

import json
import math
import re
from copy import deepcopy
from functools import lru_cache

from pact.catalog import SEARCH
from pact.runtime.redaction import redact_text
from pact.runtime.store import TERMINAL_STATUSES

FORMAT = "pact.business.v1"
_STATES = {"suspected", "confirmed", "dismissed"}
_FEEDBACK = {
    "rating": ("submit", {"positive", "negative"}),
    "outcome": ("outcome", {"passed", "failed"}),
    "decision": ("badcase", {"confirmed", "dismissed"}),
}


def _feedback(body):
    fields = _FEEDBACK.keys() & body.keys()
    if len(fields) != 1 or body.keys() - fields - {"reason", "comment", "feedback_id"}:
        raise ValueError("Send exactly one rating, outcome or decision")
    field = fields.pop()
    permission, choices = _FEEDBACK[field]
    if not isinstance(body[field], str) or body[field] not in choices:
        raise ValueError("Invalid feedback value")
    data = {field: body[field]}
    for key in ("feedback_id", "reason"):
        if key in body:
            if not isinstance(body[key], str) or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,80}", body[key]):
                raise ValueError(f"Expected a short code for {key}")
            data[key] = body[key]
    if "comment" in body:
        if not isinstance(body["comment"], str) or len(body["comment"]) > 500:
            raise ValueError("Expected a comment of up to 500 characters")
        data["comment"] = redact_text(body["comment"])
    return permission, data


def _repeats(entries):
    """Count successful identical reads only, with no intervening mutation."""
    seen, intents = {}, {}
    repeats = peak = 0
    for entry in entries:
        data = entry.content
        if entry.kind in {"user", "rollback", "reconciled"}:
            seen.clear()
        elif entry.kind == "tool_intent":
            if data.get("read_only"):
                intents[data["call_id"]] = (data["name"], json.dumps(data["args"], sort_keys=True))
            else:
                seen.clear()
        elif entry.kind == "tool_result" and data["call_id"] in intents:
            key = intents.pop(data["call_id"])
            if data.get("is_error"):
                seen.pop(key, None)
                continue
            value = (data.get("output"), data.get("structured"))
            previous, count = seen.get(key, (None, 0))
            count = count + 1 if value == previous else 1
            seen[key] = (value, count)
            repeats += count > 1
            peak = max(peak, count)
    return repeats, peak


def _measurements(spans):
    # Explicit numeric allowlist. Never copy tool names, arguments, errors or arbitrary attrs.
    for span in spans:
        if span["kind"] != "llm":
            continue
        attrs = span["attrs"]
        row = {
            k: attrs[k]
            for k in (
                "history_chars",
                "history_budget",
                "read_chars",
                "tool_count",
                "schema_bytes",
                "estimated_input",
                "input_limit",
                "before_compaction",
            )
            if type(attrs.get(k)) is int and attrs[k] >= 0
        }
        row["compact"] = int(bool(attrs.get("history_compacted")))
        row["calls"] = len(attrs.get("tool_calls") or [])
        row["search"] = int(SEARCH in (attrs.get("tool_calls") or []))
        yield row


class BadcaseExtension:
    """Optional service component. Cache only derived data, keyed by durable revision."""

    name = "badcase"

    def __init__(self, detector=None):
        self.detector = detector
        self._cached = lru_cache(maxsize=512)(self._inspect)

    def record(self, service, run_id, body, actor):
        with service.store.transaction():
            run = service.owned_run(run_id, actor)
            permission, data = _feedback(body)
            if actor:
                actor.require(permission)
            if run.status not in TERMINAL_STATUSES:
                raise ValueError("Feedback requires a finished run")
            data["operator"] = actor.name if actor else "local"
            if "feedback_id" in data:
                for entry in service.store.list_entries(run_id):
                    if (
                        entry.kind == "feedback"
                        and entry.content.get("feedback_id") == data["feedback_id"]
                    ):
                        if entry.content != data:
                            raise ValueError("Conflicting feedback_id")
                        return {"recorded": True, "deduplicated": True}
            service.store.append_entry(run_id, "feedback", data)
            if service.adaptive and "outcome" in data:
                service.adaptive.observe(run, data["outcome"] == "passed")
        return {"recorded": True, "deduplicated": False}

    def _inspect(self, service, actor_name, rid, changed):
        actor = service.access.users[actor_name] if service.access else None
        run = service.owned_run(rid, actor)
        entries = service.store.list_entries(rid)
        actions = service.store.list_actions(rid)
        spans = service.store.list_spans(rid)
        steps = list(_measurements(spans))
        labels = {}
        signals = set()
        if run.status in {"failed", "halted"}:
            signals.add(run.status)
        for entry in entries:
            if entry.kind == "feedback":
                labels.update({k: entry.content[k] for k in _FEEDBACK if k in entry.content})
            elif entry.kind == "breaker":
                signals.add("breaker")
            elif entry.kind == "tool_result" and (entry.content.get("details") or {}).get("uncertain"):
                signals.add("uncertain")
            elif entry.kind == "operator_audit" and entry.content.get("action") == "takeover":
                signals.add("takeover")
        signals.update(a["status"] for a in actions if a["status"] in {"rollback_failed", "uncertain"})
        if any(s["kind"] == "rollback" and s["outcome"] == "error" for s in spans):
            signals.add("rollback_failed")
        if any(s["kind"] == "tool" and s["outcome"] == "error" for s in spans):
            signals.add("tool_error")
        repeats, peak = _repeats(entries)
        if repeats:
            signals.add("repeat_read")
        if sum(s["compact"] for s in steps) >= 2:
            signals.add("compaction")
        if labels.get("rating") == "negative":
            signals.add("negative")
        if self.detector and self.detector(run, entries, actions):
            signals.add("business_rule")
        if labels.get("outcome") == "failed":
            signals.add("business_failure")
        if not signals and "decision" not in labels:
            return None
        state = labels.get("decision") or ("confirmed" if "business_failure" in signals else "suspected")
        return {
            "state": state,
            "signals": sorted(signals),
            "repeat_reads": repeats,
            "peak_same_read": peak,
            "steps": steps,
        }

    def collect(self, service, actor, *, export=False, state=None, signal=None, since=0):
        if service.access:
            if not actor or service.access.users.get(actor.name) is not actor:
                raise PermissionError("Identity required")
            actor.require("badcase")
        workspace = service.access.workspace if service.access else None
        owner = actor.name if actor else None
        if state is None and export:
            state = "confirmed"
        if (state is not None and state not in _STATES) or not math.isfinite(since) or since < 0:
            raise ValueError("Invalid state or since")
        cases = []
        for rid, changed in service.store.run_revisions(workspace, owner, since):
            item = self._cached(service, owner, rid, changed)
            if (
                not item
                or (state and state != item["state"])
                or (signal and signal not in item["signals"])
            ):
                continue
            if export:
                cases.append(dict(id=len(cases) + 1, **deepcopy(item)))
            else:
                cases.append(
                    {
                        "run_id": rid,
                        "changed": changed,
                        "state": item["state"],
                        "signals": item["signals"].copy(),
                        "repeat_reads": item["repeat_reads"],
                        "requests": len(item["steps"]),
                    }
                )
        return {"format": FORMAT, "cases": cases} if export else {"cases": cases}
