"""Workspace identities and resource grants shared by the service and extensions."""

from __future__ import annotations

import hmac
import os
import re
from dataclasses import dataclass, field


@dataclass(frozen=True)
class Principal:
    name: str
    permissions: frozenset[str]
    tools: dict[str, dict[str, list]]
    token: bytes = field(repr=False)

    def require(self, permission: str) -> None:
        if permission not in self.permissions:
            raise PermissionError("Permission denied")

    def allows(self, tool: str, args: dict) -> bool:
        """All constrained arguments are required. Every element of a batch must match."""
        if tool not in self.tools:
            return False
        for key, allowed in self.tools[tool].items():
            value = args.get(key)
            values = value if isinstance(value, list) else [value]
            if not values or any(type(v) not in (str, int) or v not in allowed for v in values):
                return False
        return True


class Access:
    def __init__(self, config: dict):
        self.workspace = config["workspace"]
        if not isinstance(self.workspace, str) or not self.workspace.strip():
            raise ValueError("Expected a workspace name")
        self.users: dict[str, Principal] = {}
        self.token_env = set()
        for name, spec in config["users"].items():
            if not isinstance(name, str) or not re.fullmatch(r"[\w.-]{1,64}", name):
                raise ValueError("Invalid actor name")
            permissions = frozenset(spec["permissions"])
            if not permissions or permissions - {"submit", "approve", "rollback", "outcome", "badcase"}:
                raise ValueError(f"Invalid permissions for {name}")
            tools = spec["tools"]
            if not isinstance(tools, dict) or any(
                not isinstance(rule, dict)
                or any(
                    not isinstance(ids, list)
                    or not ids
                    or any(type(i) not in (str, int) for i in ids)
                    for ids in rule.values()
                )
                for rule in tools.values()
            ):
                raise ValueError(f"Invalid resource grants for {name}")
            self.token_env.add(spec["token_env"])
            token = os.environ.get(spec["token_env"], "")
            if (
                len(token) < 24
                or not token.isascii()
                or not token.isprintable()
                or " " in token
                or self.authenticate(token)
            ):
                raise ValueError(f"Missing, invalid or duplicate Bearer token for {name}")
            self.users[name] = Principal(name, permissions, tools, token.encode())
        if not self.users:
            raise ValueError("Expected at least one user")

    def authenticate(self, token: str) -> Principal | None:
        candidate = token.encode()
        return next(
            (u for u in self.users.values() if hmac.compare_digest(candidate, u.token)), None
        )

    def owner(self, run) -> Principal | None:
        if run.metadata.get("workspace") == self.workspace:
            return self.users.get(run.metadata.get("actor"))
        return None

    def can_review(self, actor: Principal, run) -> bool:
        owner = self.owner(run)
        p = run.parked_payload or {}
        return (
            owner is not None
            and "submit" in owner.permissions
            and self.users.get(actor.name) is actor
            and actor is not owner
            and "approve" in actor.permissions
            and run.status == "parked"
            and p.get("kind") == "tool_approval"
            and actor.allows(p["tool_name"], p["args"])
            and owner.allows(p["tool_name"], p["args"])
        )
