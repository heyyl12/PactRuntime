"""Minimalist domain-isolated Skill & Knowledge Base extension (SQLite FTS5 + CJK scoring)."""

from __future__ import annotations

import re
import sqlite3
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from pact.access import Access
from pact.catalog import tokenize_mixed
from pact.runtime.projection import request_usage, wire_size
from pact.runtime.types import BaseExtension, RunContext, ToolDef, ToolResult


@dataclass
class SkillDoc:
    name: str
    description: str
    triggers: list[str] = field(default_factory=list)
    body: str = ""
    path: str = ""


@dataclass
class KnowledgeChunk:
    doc_name: str
    section: str
    text: str


def _parse_skill_md(path: Path) -> SkillDoc:
    raw = path.read_text(encoding="utf-8")
    meta: dict[str, Any] = {}
    body = raw
    if raw.startswith("---"):
        parts = raw.split("---", 2)
        if len(parts) == 3:
            fm_text, body = parts[1], parts[2].strip()
            for line in fm_text.splitlines():
                if ":" not in line:
                    continue
                k, v = line.split(":", 1)
                key = k.strip().lower()
                val = v.strip().strip('"').strip("'")
                if key == "triggers":
                    meta[key] = [item.strip() for item in re.split(r"[,，|]", val) if item.strip()]
                else:
                    meta[key] = val
    return SkillDoc(
        name=str(meta.get("name") or path.stem),
        description=str(meta.get("description") or ""),
        triggers=list(meta.get("triggers") or []),
        body=body,
        path=str(path),
    )


def _split_markdown_chunks(path: Path) -> list[KnowledgeChunk]:
    text = path.read_text(encoding="utf-8")
    chunks: list[KnowledgeChunk] = []
    current_title = path.stem
    buf: list[str] = []
    for line in text.splitlines():
        if line.startswith(("## ", "# ")):
            content = "\n".join(buf).strip()
            if content:
                chunks.append(
                    KnowledgeChunk(doc_name=path.name, section=current_title, text=content)
                )
            current_title = line.lstrip("#").strip()
            buf = [line]
        else:
            buf.append(line)
    tail = "\n".join(buf).strip()
    if tail:
        chunks.append(KnowledgeChunk(doc_name=path.name, section=current_title, text=tail))
    return chunks


class KnowledgeExtension(BaseExtension):
    """Domain-isolated Skill injection and SQLite FTS5 knowledge retrieval extension."""

    name = "knowledge"

    def __init__(
        self,
        *,
        domain: str,
        access: Access | None = None,
        skills_dir: str | Path | None = None,
        knowledge_dir: str | Path | None = None,
        max_injected_skills: int = 1,
        catalog_size: int = 5,
        skill_chars: int = 1600,
    ) -> None:
        if catalog_size < 1 or max_injected_skills < 0 or skill_chars < 128:
            raise ValueError("Invalid skill limits")
        self.domain = domain
        self.access = access
        self.catalog_size = catalog_size
        self.skill_chars = skill_chars
        self.max_injected_skills = max_injected_skills
        self.skills: dict[str, SkillDoc] = {}
        self.chunks: list[KnowledgeChunk] = []
        self._fts_conn: sqlite3.Connection | None = None
        self._fts_available = False

        if skills_dir:
            sdir = Path(skills_dir)
            if sdir.exists():
                for p in sorted(sdir.glob("*.md")):
                    doc = _parse_skill_md(p)
                    self.skills[doc.name] = doc

        if knowledge_dir:
            kdir = Path(knowledge_dir)
            if kdir.exists():
                for p in sorted(kdir.glob("*.md")):
                    self.chunks.extend(_split_markdown_chunks(p))

        self._init_index()
        self.tools = [
            ToolDef(
                name="search_knowledge",
                description=(
                    f"Search the {self.domain} business handbook and compliance rules before making decisions."
                ),
                input_schema={
                    "type": "object",
                    "properties": {
                        "query": {"type": "string"},
                        "top_k": {"type": "integer"},
                    },
                    "required": ["query"],
                },
                handler=self._handle_search_knowledge,
                replay="safe",
                risk_hint="L0",
            ),
            ToolDef(
                name="load_skill",
                description=f"Find {self.domain} SOPs by query, or read a skill_name page at offset.",
                input_schema={
                    "type": "object",
                    "properties": {
                        "skill_name": {"type": "string"},
                        "query": {"type": "string", "maxLength": 256},
                        "offset": {"type": "integer", "minimum": 0},
                    },
                },
                handler=self._handle_load_skill,
                replay="safe",
                risk_hint="L0",
            ),
        ]

    def _init_index(self) -> None:
        if not self.chunks:
            return
        # Created on the service thread and read on its dedicated worker loop.
        conn = sqlite3.connect(":memory:", check_same_thread=False)
        self._fts_conn = conn
        try:
            conn.execute(
                "CREATE VIRTUAL TABLE kb_fts USING fts5(chunk_id UNINDEXED, doc_name, section, body, tokens)"
            )
            for idx, ch in enumerate(self.chunks):
                tok_str = " ".join(tokenize_mixed(f"{ch.section} {ch.text}"))
                conn.execute(
                    "INSERT INTO kb_fts(chunk_id, doc_name, section, body, tokens) VALUES (?, ?, ?, ?, ?)",
                    (idx, ch.doc_name, ch.section, ch.text, tok_str),
                )
            self._fts_available = True
        except sqlite3.OperationalError:
            self._fts_available = False

    def close(self) -> None:
        if self._fts_conn is not None:
            self._fts_conn.close()
            self._fts_conn = None

    def _ranked(self, query: str) -> list[tuple[int, SkillDoc]]:
        query = query.lower()
        tokens = {t for t in tokenize_mixed(query) if len(t) >= 2}

        def score(skill: SkillDoc) -> int:
            text = f"{skill.name} {skill.description} {' '.join(skill.triggers)}".lower()
            return (
                1000 * (skill.name.lower() in tokens)
                + 5 * sum(t.lower() in query for t in skill.triggers)
                + sum(t in text for t in tokens)
            )

        ranked = sorted(((score(s), s) for s in self.skills.values()), key=lambda p: -p[0])
        return ranked[: self.catalog_size]

    @staticmethod
    def _catalog(ranked: list[tuple[int, SkillDoc]]) -> str:
        return ", ".join(f"{s.name[:96]} ({s.description[:100]})" for _, s in ranked)

    def prompt_sections(self, ctx: RunContext) -> list[str]:
        if not self.skills and not self.chunks:
            return []
        owner = self.access.owner(ctx.run) if self.access else None
        if self.access and not owner:
            return []
        visible = {t["name"] for t in ctx.view.tools}
        lines: list[str] = [f"[Domain Context: {self.domain}]"]
        if self.chunks and (not owner or "search_knowledge" in visible):
            lines.append(
                "- Use `search_knowledge(query)` to verify domain thresholds, exclusions, and compliance rules when needed."
            )
        if self.skills and (not owner or "load_skill" in visible):
            ranked = self._ranked(ctx.query)
            if owner:
                ranked = [(score, s) for score, s in ranked
                          if owner.allows("load_skill", {"skill_name": s.name})]
                if not ranked:
                    return []
            # Reduce optional material first. Leave room for the input and tool replies.
            budget = None
            if ctx.view.input_limit:
                free = ctx.view.input_limit - request_usage(ctx.view, [])["estimated_input"]
                budget = max(0, min(ctx.view.input_limit // 4, free - wire_size(ctx.query) - 512))
                while ranked and wire_size(self._catalog(ranked)) + 160 > budget:
                    ranked.pop()
                if not ranked:
                    return []
            lines.append(f"- SOPs (use load_skill with query for more): {self._catalog(ranked)}")
            remaining = self.skill_chars
            for score, s in ranked[: self.max_injected_skills]:
                if (not score and len(self.skills) > 1) or remaining <= 0:
                    break
                body = s.body[:remaining]
                remaining -= len(body)
                if len(body) < len(s.body):
                    body += f"\n[Partial SOP. Continue with load_skill(skill_name={s.name}, offset={len(body)})]"
                section = f"\n[Matched SOP Skill: {s.name}]\n{body}"
                if budget is not None and wire_size("\n".join([*lines, section])) > budget:
                    break
                lines.append(section)

        return ["\n".join(lines)] if len(lines) > 1 else []

    def search_chunks(self, query: str, top_k: int = 3) -> list[dict[str, Any]]:
        if not self.chunks:
            return []
        q_tokens = list(dict.fromkeys(tokenize_mixed(query)))
        if not q_tokens:
            return []
        q_lower = query.lower().strip()
        scores: dict[int, float] = {}

        if self._fts_available and self._fts_conn is not None:
            fts_q = " OR ".join(f'"{t}"' for t in q_tokens)
            try:
                rows = self._fts_conn.execute(
                    "SELECT chunk_id, -bm25(kb_fts) AS sc FROM kb_fts WHERE kb_fts MATCH ? ORDER BY bm25(kb_fts) LIMIT ?",
                    (fts_q, max(top_k * 3, 10)),
                ).fetchall()
                for cid, sc in rows:
                    idx = int(cid)
                    ch = self.chunks[idx]
                    hay = f"{ch.section}\n{ch.text}".lower()
                    phrase_bonus = 2.0 if q_lower and q_lower in hay else 0.0
                    scores[idx] = max(0.5, float(sc)) + phrase_bonus
            except sqlite3.OperationalError:
                pass
        else:
            for idx, ch in enumerate(self.chunks):
                hay = f"{ch.section}\n{ch.text}".lower()
                overlap = sum(1 for tok in q_tokens if tok in hay)
                phrase_bonus = 3.0 if q_lower and q_lower in hay else 0.0
                total = overlap + phrase_bonus
                if total > 0:
                    scores[idx] = total

        ranked = sorted(scores.items(), key=lambda x: x[1], reverse=True)[:top_k]
        return [
            {
                "doc_name": self.chunks[idx].doc_name,
                "section": self.chunks[idx].section,
                "score": round(sc, 3),
                "content": self.chunks[idx].text,
            }
            for idx, sc in ranked
        ]

    def _handle_search_knowledge(self, args: dict[str, Any]) -> ToolResult:
        query = str(args["query"])
        top_k = max(1, min(10, int(args.get("top_k") or 3)))
        hits = self.search_chunks(query, top_k=top_k)
        if not hits:
            return ToolResult(
                output=f"No matching handbook sections in domain '{self.domain}' for: {query}",
                structured={"domain": self.domain, "hits": []},
                details={"domain": self.domain, "hit_count": 0},
            )
        rendered = "\n\n".join(f"[{h['doc_name']} · {h['section']}]\n{h['content']}" for h in hits)
        return ToolResult(
            output=rendered,
            structured={"domain": self.domain, "hits": hits},
            details={"domain": self.domain, "hit_count": len(hits)},
        )

    def _handle_load_skill(self, args: dict[str, Any]) -> ToolResult:
        if "query" in args and "skill_name" in args:
            return ToolResult("Specify either query or skill_name", is_error=True)
        if "query" in args:
            matches = [p for p in self._ranked(args["query"]) if p[0]]
            return ToolResult(
                self._catalog(matches) or "No matching SOPs.",
                structured={"matches": [s.name for _, s in matches]},
            )
        name = str(args.get("skill_name", ""))
        skill = self.skills.get(name)
        if skill is None:
            return ToolResult(
                output=f"Skill '{name}' not found in domain '{self.domain}'.",
                is_error=True,
            )
        start = args.get("offset", 0)
        body = skill.body[start : start + self.skill_chars]
        more = start + len(body) if start + len(body) < len(skill.body) else None
        return ToolResult(
            output=body + (f"\n[Next offset={more}]" if more else ""),
            structured={
                "domain": self.domain,
                "name": skill.name,
                "description": skill.description,
                "next_offset": more,
            },
            details={"domain": self.domain, "path": skill.path},
        )
