"""Policy-as-Code extension: deterministic L0-L3 risk gates, thresholds, and Read-Before-Write."""
from __future__ import annotations

import json
import re
import tomllib
from pathlib import Path
from typing import Any

from pact.runtime.types import (
    Allow,
    BaseExtension,
    Block,
    HookDecision,
    Park,
    ParkDecision,
    RunContext,
    ToolCall,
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

    def __init__(self, config: str | Path | dict[str, Any]) -> None:
        self.config = load_policy_config(config)
        self.default_action: str = self.config.get("default_action", "deny")
        self.tools_cfg: dict[str, dict[str, Any]] = self.config.get("tools", {})

    def prompt_sections(self, ctx: RunContext) -> list[str]:
        prior_rules = [
            f"- `{name}` requires prior read(s): {', '.join(rule['require_prior_reads'])}"
            for name, rule in self.tools_cfg.items()
            if rule.get("require_prior_reads")
        ]
        if not prior_rules:
            return []
        return ["[Policy Constraints]\n" + "\n".join(prior_rules)]

    async def before_tool(self, ctx: RunContext, call: ToolCall) -> HookDecision:
        rule = self.tools_cfg.get(call.name, {})
        tool = ctx.engine.get_tool(call.name)
        risk = rule.get("risk", tool.risk_hint if tool else "L2")
        action = rule.get("action", self.default_action)

        # 1. Hard threshold rules (L3, fail-closed on missing or mismatched fields)
        for cond in rule.get("deny_if") or []:
            if _eval_condition(call.args, cond, on_invalid=True):
                return Block(
                    reason=(
                        f"Policy L3 deny_if matched or invalid field: {cond['field']} {cond['op']} {cond['value']}"
                    ),
                    details={"tier": "L3", "rule": cond},
                )

        # 2. Argument regex / prompt-injection rules (L3)
        for pat in rule.get("deny_patterns") or []:
            val = _get_field(call.args, pat["field"])
            if val is not None and re.search(pat["regex"], str(val)):
                return Block(
                    reason=f"Policy L3 deny_pattern matched on field '{pat['field']}'",
                    details={"tier": "L3", "field": pat["field"]},
                )

        # 3. Read-Before-Write enforcement
        required_reads = rule.get("require_prior_reads") or []
        if required_reads:
            succeeded_reads = {
                e.content.get("name")
                for e in ctx.entries
                if e.kind == "tool_result" and not e.content.get("is_error")
            }
            missing = [r for r in required_reads if r not in succeeded_reads]
            if missing:
                return Block(
                    reason=f"Read-Before-Write violation: must call {', '.join(missing)} before {call.name}",
                    details={"tier": "L3", "missing_reads": missing},
                )

        # 4. Explicit deny
        if action == "deny":
            return Block(
                reason=f"Tool '{call.name}' is denied by policy",
                details={"tier": "L3"},
            )

        # Read-only dry_run preview calls bypass approval parking and ledger mutation.
        if call.args.get("dry_run") is True and tool is not None and tool.dry_run_supported:
            action = "allow"
            risk = "L0"

        # 5. Dynamic downgrade (e.g. small amount auto-approves from L2 -> L1)
        auto_rules = rule.get("auto_approve_if") or []
        if action == "require_approval" and auto_rules:
            if any(_eval_condition(call.args, cond) for cond in auto_rules):
                action = "allow_audited"
                risk = "L1"

        meta_map = ctx.state.setdefault("tool_meta", {})
        meta_map[call.call_id] = {
            "risk_level": risk,
            "effective_action": action,
            "idempotency_fields": rule.get("idempotency_fields"),
            "idempotency_scope": rule.get("idempotency_scope"),
            "require_dry_run": bool(rule.get("require_dry_run", False)),
        }

        if action == "require_approval" and not ctx.engine.is_call_approved(
            ctx, call.call_id
        ):
            if rule.get("require_dry_run") and (
                tool is None or not tool.dry_run_supported
            ):
                return Block(
                    reason=(
                        f"Policy requires dry_run preview for '{call.name}', "
                        "but tool does not support dry_run"
                    ),
                    details={"tier": "L3", "require_dry_run": True},
                )
            ctx.state.setdefault("pending_approval", {})[call.call_id] = True
            # Defer ParkDecision to SagaExtension when present so it can attach dry_run Diff.
            from pact.extensions.saga import SagaExtension

            if ctx.engine.get_extension(SagaExtension) is None:
                return ParkDecision(
                    Park(
                        signal_key=f"approval:{call.call_id}",
                        reason="approval_required",
                        payload={
                            "call_id": call.call_id,
                            "tool": call.name,
                            "args": call.args,
                            "risk": risk,
                            "diff": None,
                        },
                    )
                )

        return Allow()
