"""Private user preferences, short session context and explicitly reviewed tool paths."""

from __future__ import annotations

import json
import re
import sqlite3
import time
from datetime import UTC, datetime
from pathlib import Path

from pact.access import Access
from pact.catalog import tokenize_mixed
from pact.runtime.redaction import redact_text
from pact.runtime.types import (
    BaseExtension,
    InputContinue,
    InputDecision,
    InputHandle,
    RunContext,
)

_KEY = re.compile(r"[\w.-]{1,32}")
_DAY = 86400
_USAGE = "用法 /remember 键[@7d] 值、/forget 键、/memory [键]、/learn 键 run_id、/confirm 预览任务ID。"
_DENIED = "无法验证来源或权限，请重新预览本人已确认成功的任务。"


class MemoryExtension(BaseExtension):
    name = "memory"

    def __init__(
        self,
        db_path: str | Path,
        *,
        scope: str | None = None,
        max_chars: int = 800,
        domain: str = "mock",
        access: Access | None = None,
    ) -> None:
        if max_chars < 0:
            raise ValueError("Memory budget cannot be negative")
        self.max_chars, self.scope = max_chars, scope
        self.domain, self.access = domain, access
        self.db = None
        if scope:
            self.db = sqlite3.connect(db_path, check_same_thread=False)
            self.db.row_factory = sqlite3.Row
            self.db.execute("""
                CREATE TABLE IF NOT EXISTS chat_memory (
                    scope TEXT NOT NULL, key TEXT NOT NULL, value TEXT,
                    user_seq INTEGER NOT NULL, PRIMARY KEY (scope, key)
                )
            """)
            columns = {r["name"] for r in self.db.execute("PRAGMA table_info(chat_memory)")}
            for name, typ in (("expires", "REAL"), ("source", "TEXT"), ("proof", "INTEGER")):
                if name not in columns:
                    self.db.execute(f"ALTER TABLE chat_memory ADD COLUMN {name} {typ}")
            if self.db.execute("SELECT 1 FROM sqlite_master WHERE name='runs'").fetchone():
                self.db.execute("""
                    CREATE INDEX IF NOT EXISTS idx_chat_session ON runs(
                        json_extract(metadata_json,'$.session_id'), json_extract(metadata_json,'$.actor'),
                        created_at DESC
                    ) WHERE trigger_type='chat' AND json_extract(metadata_json,'$.session_id') IS NOT NULL
                """)

    def close(self) -> None:
        if self.db is not None:
            self.db.close()

    def _enabled(self, run) -> bool:
        if not self.db or run.trigger_type != "chat":
            return False
        meta = run.metadata
        if meta.get("memory_scope") != self.scope or meta.get("memory_domain", "mock") != self.domain:
            return False
        if self.access:
            owner = self.access.owner(run)
            return bool(owner and "submit" in owner.permissions)
        return not meta.get("actor") and not meta.get("workspace")

    def _scope(self, run) -> str:
        m = run.metadata
        # Keep the legacy mock preferences readable. Domain is supplied by the service.
        if self.domain != "mock":
            return json.dumps([m.get("workspace"), self.scope, m.get("actor"), self.domain])
        return json.dumps([m["workspace"], self.scope, m["actor"]]) if self.access else self.scope

    def _session(self, ctx):
        m = ctx.run.metadata
        if not m.get("session_id"):
            return []
        # Carry only prior user requests. Never replay assistant, command or tool output.
        rows = self.db.execute(
            """
            SELECT json_extract(e.content_json,'$.text') FROM runs r CROSS JOIN entries e USING(run_id)
            WHERE r.status='completed' AND r.trigger_type='chat'
              AND json_extract(r.metadata_json,'$.session_id')=?
              AND json_extract(r.metadata_json,'$.memory_scope')=?
              AND json_extract(r.metadata_json,'$.memory_domain')=?
              AND json_extract(r.metadata_json,'$.workspace') IS ?
              AND json_extract(r.metadata_json,'$.actor') IS ?
              AND e.kind='input_decision' AND json_extract(e.content_json,'$.action') IN ('continue','transform')
              AND r.created_at>=? AND e.seq<? AND r.run_id<>?
            ORDER BY r.created_at DESC,e.seq DESC LIMIT 3
        """,
            (
                m["session_id"],
                self.scope,
                self.domain,
                m.get("workspace"),
                m.get("actor"),
                time.time() - _DAY,
                ctx.entries[0].seq,
                ctx.run.run_id,
            ),
        )
        result = []
        for (text,) in rows:
            text = " ".join(redact_text(text).split()).replace("<", "＜").replace(">", "＞")
            if text and not text.startswith("/"):
                result.append("先前需求 " + (text if len(text) <= 160 else text[:159] + "…"))
        return result

    def _owned(self, ctx, rid):
        run = ctx.store.get_run(rid)
        return (
            run
            and run.status == "completed"
            and self._enabled(run)
            and self._scope(run) == self._scope(ctx.run)
        )

    def _evidence(self, ctx, rid):
        """Only the tool sequence survives. A corrected outcome invalidates the old proof."""
        owner = self.access.owner(ctx.run) if self.access else None
        if (owner and "outcome" not in owner.permissions) or not self._owned(ctx, rid):
            return None
        names, pending = [], set()
        proof = None
        for entry in ctx.store.list_entries(rid):
            data = entry.content
            if entry.kind == "feedback" and "outcome" in data:
                proof = (
                    entry.seq
                    if (
                        data["outcome"] == "passed"
                        and data["operator"] == (owner.name if owner else "local")
                    )
                    else None
                )
            elif entry.kind == "tool_intent":
                name = data["name"]
                tool = ctx.engine.get_tool(name)
                if (
                    not tool
                    or not ctx.engine._tool_allowed(ctx, tool)
                    or (owner and not owner.allows(name, data["args"]))
                    or not re.fullmatch(r"[\w.-]+", name)
                ):
                    return None
                pending.add(data["call_id"])
                names.append(name)
                proof = None
            elif entry.kind == "tool_result":
                if data.get("is_error") or (data.get("details") or {}).get("uncertain"):
                    return None
                if data["call_id"] not in pending:
                    return None
                pending.remove(data["call_id"])
            elif entry.kind in ("user", "rollback", "policy_block"):
                proof = None
        if (
            not proof
            or pending
            or not names
            or any(a["status"] != "committed" for a in ctx.store.list_actions(rid))
        ):
            return None
        path = " → ".join(names)
        return (path, proof) if len(path) <= 200 and redact_text(path) == path else None

    def _items(self, ctx):
        rows = self.db.execute(
            """
            SELECT * FROM chat_memory WHERE scope=? AND value IS NOT NULL
              AND (expires IS NULL OR expires>?) ORDER BY user_seq DESC LIMIT 12
        """,
            (self._scope(ctx.run), time.time()),
        ).fetchall()
        return rows

    def _valid(self, ctx, row):
        return not row["proof"] or self._evidence(ctx, row["source"]) == (row["value"], row["proof"])

    async def memory_recall(self, ctx: RunContext) -> list[str]:
        if not self._enabled(ctx.run) or not self.max_chars:
            return []
        query = set(tokenize_mixed(ctx.query[:2048]))
        ranked = []
        for row in self._items(ctx):
            key, value = row["key"], row["value"]
            score = 3 * len(query.intersection(tokenize_mixed(key))) + len(
                query.intersection(tokenize_mixed(value))
            )
            if row["proof"] and (not score or not self._valid(ctx, row)):
                continue
            line = f"{key} = {value}"
            ranked.append((score, ("历史步骤 " if row["proof"] else "") + line))
        ranked.sort(key=lambda item: -item[0])  # SQL already ordered ties by recency.
        lines = self._session(ctx) + [line for _, line in ranked]
        remaining, items = self.max_chars, []
        for line in lines:
            cost = len(line) + 3
            if cost <= remaining:
                items.append(line)
                remaining -= cost
        return items

    @staticmethod
    def _preview(key, rid, preview_id, evidence):
        if not evidence:
            return None
        path, proof = evidence
        return f"候选 {key} = {path}（来源 {rid}，反馈 {proof}，有效期 30 天）\n确认请发送 /confirm {preview_id}"

    async def on_input(self, ctx: RunContext, text: str, source: str) -> InputDecision:
        parts = text.strip().split(maxsplit=2)
        if not parts or parts[0] not in {"/remember", "/forget", "/memory", "/learn", "/confirm"}:
            return InputContinue()

        def reply(message):
            return InputHandle(message, intent="memory", local_only=True)

        if not self._enabled(ctx.run):
            return reply("该对话未启用工作区记忆。仅在指定 --memory-scope 的新聊天中可用。")
        user = next(e for e in reversed(ctx.entries) if e.kind == "user")
        if text.strip() != user.content["text"].strip() or redact_text(text) != text:
            return reply("未保存。请移除敏感信息或使用原始指令。")
        command = parts[0]
        if command == "/memory":
            if len(parts) > 2:
                return reply(_USAGE)
            lines = []
            for row in self._items(ctx):
                if len(parts) == 2 and parts[1] != row["key"]:
                    continue
                if not self._valid(ctx, row):
                    lines.append(f"{row['key']} 已停用，可用 /forget 删除")
                    continue
                line = f"{row['key']} = {row['value']}"
                if len(parts) == 2:
                    expires = (
                        datetime.fromtimestamp(row["expires"], UTC).isoformat()
                        if row["expires"]
                        else "长期"
                    )
                    line += f"（来源 {row['source'] or '旧版'}，到期 {expires}）"
                lines.append(line)
            return reply("\n".join(lines) or "暂无记忆。")

        rid, proof, expires, value = ctx.run.run_id, None, None, None
        guard_seq = user.seq
        if command == "/confirm" and len(parts) == 2:
            preview = parts[1]
            if not self._owned(ctx, preview):
                return reply(_DENIED)
            decision = next(
                (e for e in reversed(ctx.store.list_entries(preview)) if e.kind == "input_decision"),
                None,
            )
            if (
                not decision
                or not decision.content.get("local_only")
                or decision.created_at < time.time() - _DAY
            ):
                return reply(_DENIED)
            tokens = decision.content["text"].split()
            if len(tokens) != 3 or tokens[0] != "/learn" or not _KEY.fullmatch(tokens[1]):
                return reply(_DENIED)
            _, key, rid = tokens
            evidence = self._evidence(ctx, rid)
            if not evidence or self._preview(key, rid, preview, evidence) != decision.content["response"]:
                return reply(_DENIED)
            value, proof = evidence
            guard_seq = decision.content["user_seq"]
            expires = user.created_at + 30 * _DAY
        elif command == "/learn" and len(parts) == 3 and _KEY.fullmatch(parts[1]):
            return reply(self._preview(parts[1], parts[2], rid, self._evidence(ctx, parts[2])) or _DENIED)
        elif command == "/remember" and len(parts) == 3:
            key, sep, ttl = parts[1].partition("@")
            if sep:
                if not re.fullmatch(r"[1-9]\d{0,2}d", ttl):
                    return reply(_USAGE)
                expires = user.created_at + int(ttl[:-1]) * _DAY
            value = parts[2]
            if len(value) > 200 or len(value.splitlines()) != 1 or "<" in value or ">" in value:
                return reply("未保存。值限单行 200 字，请移除标记。")
        elif command == "/forget" and len(parts) == 2:
            key = parts[1]
        else:
            return reply(_USAGE)
        if not _KEY.fullmatch(key):
            return reply(_USAGE)
        return reply(self._save(self._scope(ctx.run), key, value, user.seq, guard_seq, expires, rid, proof))

    def _save(self, scope, key, value, seq, guard_seq, expires, rid, proof):
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            prior = self.db.execute(
                "SELECT user_seq FROM chat_memory WHERE scope=? AND key=?", (scope, key)
            ).fetchone()
            if prior and prior["user_seq"] > guard_seq:
                return f"{key} 已有更新的操作，跳过旧指令。"
            if (
                value
                and self.db.execute(
                    """
                SELECT count(*) FROM chat_memory WHERE scope=? AND key<>? AND value IS NOT NULL
                  AND (expires IS NULL OR expires>?)
            """,
                    (scope, key, time.time()),
                ).fetchone()[0]
                >= 12
            ):
                return "记忆已满，请先用 /forget 删除一个键。"
            # Tombstones prevent delayed commands or old previews from restoring forgotten values.
            self.db.execute(
                """
                INSERT INTO chat_memory(scope,key,value,user_seq,expires,source,proof) VALUES (?,?,?,?,?,?,?)
                ON CONFLICT(scope,key) DO UPDATE SET value=excluded.value,user_seq=excluded.user_seq,
                    expires=excluded.expires, source=excluded.source, proof=excluded.proof
                WHERE excluded.user_seq > chat_memory.user_seq
            """,
                (scope, key, value, seq, expires, rid if value else None, proof),
            )
        return f"已保存 {key}" if value else f"已忘记 {key}"
