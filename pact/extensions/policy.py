"""Policy-as-Code extension: deterministic L0-L3 risk gates, thresholds, and Read-Before-Write."""
from __future__ import annotations

import json
import re
import tomllib
from pathlib import Path
from typing import Any

from pact.access import Access
from pact.runtime.types import (
    Allow,
    BaseExtension,
    Block,
    HookDecision,
    Park,
    RunContext,
    ToolCall,
    ToolDef,
)


def _get_field(args: dict[str, Any], field_path: str) -> Any:
    current: Any = args
    for part in field_path.split("."):
        if isinstance(current, dict) and part in current:
            current = current[part]
        else:
            return None
    return current


def _eval_condition(
    args: dict[str, Any], cond: dict[str, Any], *, on_invalid: bool = False
) -> bool:
    field_val = _get_field(args, cond["field"])
    if field_val is None:
        if cond.get("allow_missing"):
            return False
        return on_invalid
    op = cond["op"]
    target = cond["value"]
    try:
        if op == ">":
            return field_val > target
        if op == ">=":
            return field_val >= target
        if op == "<":
            return field_val < target
        if op == "<=":
            return field_val <= target
        if op == "==":
            return field_val == target
        if op == "!=":
            return field_val != target
        if op == "in":
            return field_val in target
        if op == "not_in":
            return field_val not in target
        if op == "abs_gt":
            return abs(field_val) > target
        if op == "abs_lte":
            return abs(field_val) <= target
        if op == "len_gt":
            return isinstance(field_val, (list, tuple, dict, str)) and len(field_val) > target
        if op == "len_lte":
            return isinstance(field_val, (list, tuple, dict, str)) and len(field_val) <= target
    except TypeError:
        return on_invalid
    return on_invalid


def _batch_id(value: Any) -> int | str:
    # The dispatch MCP accepts numeric IDs as integers or decimal strings.
    try:
        return int(value)
    except (TypeError, ValueError, OverflowError):
        return str(value)


def read_evidence(entries, names, owner=None):
    """Latest actual read per query, paired by call ID. Never use model text or previews."""
    intents, latest = {}, {}
    for entry in entries:
        data = entry.content
        if entry.kind in ("rollback", "reconciled"):
            intents.clear()
            latest.clear()
        if entry.kind not in ("tool_intent", "tool_result"):
            continue
        name = data.get("name")
        if name not in names:
            continue
        if entry.kind == "tool_intent" and data.get("read_only"):
            intents[data["call_id"]] = data
        elif entry.kind == "tool_result":
            intent = intents.pop(data["call_id"], None)
            if not intent or intent["name"] != name:
                continue
            args = intent["args"]
            key = name, json.dumps(args, sort_keys=True)
            latest.pop(key, None)
            if data.get("is_error") or (data.get("details") or {}).get("uncertain"):
                continue
            if owner and not owner.allows(name, args):
                continue
            row = data.get("structured")
            if isinstance(row, dict) and any(
                str(row[k]) != str(v) for k, v in args.items() if k in row
            ):
                continue
            latest[key] = (name, row)
    return reversed(latest.values())


def _matches(row, fields, args, matched):
    """Each result field must cover the requested ID or an ID from an earlier matched read."""
    for field, source in fields.items():
        tool, _, key = source.rpartition(".")
        expected = (matched.get(tool, {}) if tool else args).get(key)
        parent, _, child = field.rpartition(".")
        if parent:
            items = row.get(parent)
            if not isinstance(items, list) or not isinstance(expected, list) or not expected:
                return False
            found = {str(r[child]) for r in items if isinstance(r, dict) and type(r.get(child)) in (str, int)}
            if any(type(v) not in (str, int) or str(v) not in found for v in expected):
                return False
        elif (type(expected) not in (str, int) or expected == ""
              or type(row.get(field)) not in (str, int) or str(row[field]) != str(expected)):
            return False
    return True


def _input_batch(ctx: RunContext, call: ToolCall, field: str, group_by: str | None = None) -> tuple[int, bool]:
    """Count admitted IDs plus this proposal batch. After a denial require review."""
    ids = set()
    denied = False
    latest = True
    for entry in reversed(ctx.entries):
        if entry.kind == "user":
            break
        data = entry.content
        if entry.kind == "policy_block" and data["name"] == call.name:
            details = data.get("details") or {}
            denied |= (details.get("rule") or {}).get("field") == field
        if latest and entry.kind == "assistant":
            proposals = data.get("tool_calls") or []
            latest = False
        elif entry.kind == "tool_intent":
            proposals = [data]
        else:
            continue
        for proposal in proposals:
            args = proposal.get("args")
            if proposal["name"] != call.name or not isinstance(args, dict) or not isinstance(args.get(field), list):
                continue
            if group_by and _batch_id(args.get(group_by)) != _batch_id(call.args.get(group_by)):
                continue
            ids.update(map(_batch_id, args[field]))
    return len(ids), denied


def load_policy_config(source: str | Path | dict[str, Any]) -> dict[str, Any]:
    if isinstance(source, dict):
        return source
    path = Path(source)
    text = path.read_text(encoding="utf-8")
    suffix = path.suffix.lower()
    if suffix == ".json":
        return json.loads(text)
    if suffix == ".toml":
        return tomllib.loads(text)
    if suffix in (".yaml", ".yml"):
        try:
            import yaml

            return yaml.safe_load(text) or {}
        except ImportError:
            return json.loads(text)
    return json.loads(text)


class PolicyExtension(BaseExtension):
    """Enforces declarative Policy-as-Code rules before any tool executes."""

    name = "policy"

    def __init__(self, config: str | Path | dict[str, Any], *, include_prompt: bool = True,
                 access: Access | None = None) -> None:
        self.access = access
        self.include_prompt = include_prompt
        self.config = load_policy_config(config)
        self.default_action: str = self.config.get("default_action", "deny")
        self.tools_cfg: dict[str, dict[str, Any]] = self.config.get("tools", {})
        self.tool_dependencies = {
            name: tuple(rule["require_prior_reads"])
            for name, rule in self.tools_cfg.items() if rule.get("require_prior_reads")
        }
        for name in self.tool_dependencies:
            reads = self.tools_cfg[name]["require_prior_reads"]
            if isinstance(reads, dict):
                earlier = set()
                for read, fields in reads.items():
                    if not isinstance(fields, dict) or not fields or not all(
                        isinstance(k, str) and k and isinstance(v, str) and v
                        and ("." not in v or v.rpartition(".")[0] in earlier)
                        for k, v in fields.items()
                    ):
                        raise ValueError(f"Invalid read bindings for {name}")
                    earlier.add(read)

    def tool_allowed(self, ctx: RunContext, tool: ToolDef) -> bool:
        if self.tools_cfg.get(tool.name, {}).get("action", self.default_action) == "deny":
            return False
        if self.access is None:
            return True
        owner = self.access.owner(ctx.run)
        return bool(owner and "submit" in owner.permissions and tool.name in owner.tools)

    def prompt_sections(self, ctx: RunContext) -> list[str]:
        if not self.include_prompt:
            return []
        prior_rules = [
            f"- `{name}` requires prior read(s) for the same target: {', '.join(reads)}"
            for name in sorted(t["name"] for t in ctx.view.tools)
            if (reads := self.tool_dependencies.get(name))
        ]
        if not prior_rules:
            return []
        return ["[Policy Constraints]\n" + "\n".join(prior_rules)]

    async def before_tool(self, ctx: RunContext, call: ToolCall) -> HookDecision:
        owner = None
        if self.access is not None:
            owner = self.access.owner(ctx.run)
            if not owner or not owner.allows(call.name, call.args):
                return Block("Resource outside granted scope")
        rule = self.tools_cfg.get(call.name, {})
        tool = ctx.engine.get_tool(call.name)
        risk = rule.get("risk", tool.risk_hint if tool else "L2")
        action = rule.get("action", self.default_action)

        # 1. Hard threshold rules (L3, fail-closed on missing or mismatched fields)
        require_review = False
        for cond in rule.get("deny_if") or []:
            denied = _eval_condition(call.args, cond, on_invalid=True)
            if cond.get("scope") == "input" and cond["op"] == "len_gt":
                count, previously_denied = _input_batch(ctx, call, cond["field"])
                require_review |= previously_denied
                denied |= count > cond["value"]
            if denied:
                return Block(
                    reason=(
                        f"Policy L3 deny_if matched or invalid field: {cond['field']} {cond['op']} {cond['value']}"
                    ),
                    details={"tier": "L3", "rule": cond},
                )

        # 2. Argument regex / prompt-injection rules (L3)
        for pat in rule.get("deny_patterns") or []:
            candidates = {pat["field"]: _get_field(call.args, pat["field"])}
            if pat.get("check_input"):
                candidates["user_input"] = next(
                    (e.content.get("text") for e in reversed(ctx.entries) if e.kind == "user"), None
                )
            for source, value in candidates.items():
                if value is not None and re.search(pat["regex"], str(value)):
                    return Block(
                        reason=f"Policy L3 deny_pattern matched on '{source}'",
                        details={"tier": "L3", "field": source},
                    )

        # 3. Read-Before-Write enforcement
        required_reads = self.tool_dependencies.get(call.name, ())
        if required_reads:
            bindings = rule["require_prior_reads"]
            evidence = list(read_evidence(ctx.entries, required_reads, owner))
            matched = {}
            for name in required_reads:
                fields = bindings[name] if isinstance(bindings, dict) else None
                for source, row in evidence:
                    if source == name and (not fields or (
                        isinstance(row, dict) and _matches(row, fields, call.args, matched)
                    )):
                        matched[name] = row
                        break
            missing = [r for r in required_reads if r not in matched]
            if missing:
                return Block(
                    reason=f"Read-Before-Write violation: must call {', '.join(missing)} "
                           f"for the same target before {call.name}",
                    details={"tier": "L3", "missing_reads": missing},
                )

        # Read-only dry_run preview calls bypass approval parking and ledger mutation.
        if call.args.get("dry_run") is True and tool is not None and tool.dry_run_supported:
            action = "allow"
            risk = "L0"

        # 4. Dynamic downgrade (e.g. small amount auto-approves from L2 -> L1)
        auto_rules = rule.get("auto_approve_if") or []
        if action == "require_approval" and auto_rules and not require_review:
            for cond in auto_rules:
                if not _eval_condition(call.args, cond):
                    continue
                if cond.get("scope") == "input" and cond["op"] == "len_lte":
                    count, _ = _input_batch(ctx, call, cond["field"], cond.get("group_by"))
                    if count > cond["value"]:
                        continue
                action = "allow_audited"
                risk = "L1"
                break

        plan = ctx.execution
        plan.risk = risk
        plan.action = action
        plan.idempotency_fields = rule.get("idempotency_fields")
        plan.idempotency_scope = rule.get("idempotency_scope")
        plan.require_dry_run = bool(rule.get("require_dry_run"))
        plan.mutation = (plan.mutation or risk in ("L1", "L2")
                         or action in ("allow_audited", "require_approval"))
        if action == "require_approval" and not ctx.engine.is_call_approved(ctx, call.call_id):
            if plan.require_dry_run and (tool is None or not tool.dry_run_supported):
                return Block(reason=f"Policy requires dry_run preview for '{call.name}', "
                             "but tool does not support dry_run",
                             details={"tier": "L3", "require_dry_run": True})
            plan.approval = Park(
                signal_key=f"approval:{call.call_id}", reason="approval_required",
                payload={"call_id": call.call_id, "tool": call.name, "args": call.args,
                         "risk": risk, "diff": None},
            )
        return Allow()
