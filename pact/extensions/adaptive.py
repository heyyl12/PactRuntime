"""Bounded trials over explicit business outcomes. No model calls or shared mutable settings."""

from __future__ import annotations

import hashlib
import json
import time

from pact.extensions.badcase import _measurements, _repeats

WINDOW = 20
TRIAL_SECONDS = 7 * 86400


def sample(passed, steps, repeats, tokens):
    pressure = any(
        s.get("compact")
        and s.get("history_chars", 0) > s.get("history_budget", 0)
        and s.get("before_compaction", 0) <= s.get("input_limit", 0)
        for s in steps
    )
    heavy = any(
        s.get("tool_count", 0) >= 6
        and s.get("estimated_input")
        and 4 * s.get("schema_bytes", 0) >= s["estimated_input"]
        for s in steps
    )
    return {
        "failed": not passed,
        "tokens": tokens,
        "target": pressure and repeats > 0,
        "tools": heavy and not any(s.get("search") for s in steps),
        "warn": repeats > 0 and not pressure,
    }


def advance(policy, rows, ceiling, floor):
    """One version per cohort. A trial needs actual improvement and a token guard."""
    if len(rows) < WINDOW:
        return policy
    failures = sum(r["failed"] for r in rows)
    tokens = sum(r["tokens"] for r in rows)
    updated = {**policy, "version": policy["version"] + 1}
    trial = updated.pop("trial", None)
    if trial:
        field = trial["field"]
        better = failures < trial["failures"] or (
            failures == trial["failures"] and sum(r[field] for r in rows) < trial["signals"]
        )
        if (
            failures < len(rows)
            and better
            and (not trial["tokens"] or 0 < tokens <= 1.2 * trial["tokens"])
        ):
            updated["stage"] = "accepted"
        else:
            updated.update({field: trial["prior"], "stage": "rolled_back"})
        return updated
    if policy["stage"] == "rolled_back":
        return {**updated, "stage": "stable"}  # one fresh cohort before retrying
    choices = {
        "target": min(ceiling, policy["target"] + 4000),
        "tools": max(floor, policy["tools"] - 2),
        "warn": min(2, policy["warn"]),
    }
    for field, value in choices.items():
        if value == policy[field] or sum(r["failed"] and r[field] for r in rows) < WINDOW // 5:
            continue
        updated.update(
            {
                field: value,
                "stage": "trial",
                "trial": {
                    "field": field,
                    "prior": policy[field],
                    "failures": failures,
                    "signals": sum(r[field] for r in rows),
                    "tokens": tokens,
                    "until": time.time() + TRIAL_SECONDS,
                },
            }
        )
        return updated
    return policy


class AdaptivePolicy:
    """Server owns the scope and pins the policy at admission, including across restarts."""

    def __init__(self, store, scenario, model, context, breaker):
        self.store = store
        self.ceiling = context.max_chars
        self.floor = min(context.max_tools, max(4, context.max_tools // 2))
        self.base = {
            "target": context.target_chars,
            "tools": context.max_tools,
            "warn": breaker.repeat_limit if breaker else 0,
            "version": 0,
            "stage": "base",
        }
        self.namespace = [
            scenario,
            model,
            self.base,
            self.ceiling,
            context.input_limit,
            context.schema_bytes,
        ]

    def scope(self, metadata, trigger):
        key = [self.namespace, metadata.get("workspace"), metadata.get("actor"), trigger]
        return hashlib.sha256(json.dumps(key, sort_keys=True).encode()).hexdigest()

    def current(self, scope):
        records = self.store.recent_observations("adaptive_policy", scope, 1)
        policy = records[0] if records else {**self.base, "scope": scope}
        if "trial" in policy and time.time() >= policy["trial"]["until"]:
            trial = policy.pop("trial")
            policy.update(
                {
                    trial["field"]: trial["prior"],
                    "stage": "rolled_back",
                    "version": policy["version"] + 1,
                }
            )
        return policy

    def observe(self, run, passed):
        pinned = run.metadata.get("adaptive")
        scope = self.scope(run.metadata, run.trigger_type)
        if not pinned or pinned["scope"] != scope or pinned != self.current(scope):
            return
        steps = list(_measurements(self.store.list_spans(run.run_id)))
        if not any("history_budget" in s for s in steps):
            return
        repeats, _ = _repeats(self.store.list_entries(run.run_id))
        point = sample(passed, steps, repeats, run.input_tokens + run.output_tokens)
        cohort = f"{scope}/{pinned['version']}"
        self.store.append_entry(run.run_id, "adaptive_sample", dict(point, scope=cohort))
        rows = self.store.recent_observations("adaptive_sample", cohort, WINDOW)
        updated = advance(pinned, rows, self.ceiling, self.floor)
        if updated != pinned:
            self.store.append_entry(run.run_id, "adaptive_policy", updated)
