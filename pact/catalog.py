"""Search terms for tools and skills, and bounded selection from eligible schemas."""

from __future__ import annotations

import re
from typing import Any

from pact.runtime.projection import wire_size
from pact.runtime.types import RunContext, ToolDef, ToolResult

Schema = dict[str, Any]
SEARCH = "search_tools"


def tokenize_mixed(text: str) -> list[str]:
    lower = text.lower()
    tokens = re.findall(r"[a-z0-9_]+", lower)
    for run in re.findall(r"[\u4e00-\u9fff]+", lower):
        tokens.append(run)
        tokens.extend(run[i : i + 2] for i in range(len(run) - 1))
    return tokens


def discovery_tool() -> ToolDef:
    # The context extension resolves this request in after_tool, after ordinary
    # validation and policy checks and with access to the correct run.
    return ToolDef(
        SEARCH,
        "Find eligible tools by name or keywords. Matches become available next turn.",
        {
            "type": "object",
            "properties": {"query": {"type": "string", "minLength": 1, "maxLength": 256}},
            "required": ["query"],
        },
        lambda args: ToolResult("", structured={"query": args["query"]}),
    )


def last_search(ctx: RunContext) -> list[str]:
    for entry in reversed(ctx.entries):
        if entry.kind == "user":
            break
        if entry.kind == "tool_result" and entry.content.get("name") == SEARCH:
            return (entry.content.get("structured") or {}).get("matches", [])
    return []


def _words(text: str) -> set[str]:
    return set(tokenize_mixed(text.replace("_", " ")))


def rank(tools: dict[str, Schema], query: str, *, matches_only: bool = False) -> list[str]:
    tokens = _words(query)
    exact = set(re.findall(r"[a-z0-9_]+", query.lower()))
    scores = {}
    for name, tool in tools.items():
        if name == SEARCH:
            continue
        leaf = name.split("__")[-1].lower()
        score = 1000 * (leaf in exact or name.lower() in exact)
        score += 5 * len(tokens & _words(leaf)) + len(tokens & _words(tool["description"]))
        if score or not matches_only:
            scores[name] = score
    return sorted(scores, key=scores.get, reverse=True)


def select(
    ctx: RunContext, schemas: list[Schema], count: int, size: int, search: str | None = None
) -> list[Schema]:
    eligible = {t["name"]: t for t in schemas}
    ordinary = [t for n, t in eligible.items() if n != SEARCH]
    if search is None and len(ordinary) <= count and wire_size(ordinary) <= size:
        return ordinary

    ranked = rank(
        eligible, search if search is not None else ctx.query, matches_only=search is not None
    )
    discovered = last_search(ctx) if search is None else []
    priority = discovered or ranked
    # Reserve discovery, then the most relevant action and its prerequisite reads.
    order = [SEARCH, *discovered]
    if priority:
        first = priority[0]
        order += [first, *ctx.engine.tool_dependencies.get(first, ())]
    if search is None:
        order += ["load_skill", "search_knowledge"]
    order.extend(ranked)
    selected = []
    used = 2
    for name in dict.fromkeys(order):
        if len(selected) >= count:
            break
        if name not in eligible:
            continue
        cost = wire_size(eligible[name]) + int(bool(selected))
        if used + cost <= size:
            selected.append(eligible[name])
            used += cost
    return selected
