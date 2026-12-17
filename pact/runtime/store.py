"""SQLite durable store for runs, immutable transcript entries, action ledger, and signals."""
from __future__ import annotations

from contextlib import contextmanager
import json
import sqlite3
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Literal

from .types import Entry, RunRecord, RunStatus, TriggerType

TERMINAL_STATUSES = frozenset({"completed", "failed", "halted", "rolled_back"})

_SCHEMA_SQL = """
PRAGMA journal_mode=WAL;
PRAGMA busy_timeout=5000;

CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    request_id TEXT UNIQUE,
    trigger_type TEXT NOT NULL,
    status TEXT NOT NULL,
    parent_run_id TEXT,
    notify_signal TEXT,
    model TEXT,
    step_count INTEGER NOT NULL DEFAULT 0,
    input_tokens INTEGER NOT NULL DEFAULT 0,
    output_tokens INTEGER NOT NULL DEFAULT 0,
    write_count INTEGER NOT NULL DEFAULT 0,
    parked_signal_key TEXT,
    parked_deadline_ts REAL,
    parked_payload_json TEXT,
    metadata_json TEXT,
    error TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS entries (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    content_json TEXT NOT NULL,
    created_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_entries_run_seq ON entries(run_id, seq);
CREATE INDEX IF NOT EXISTS idx_entries_adaptive ON entries(kind, json_extract(content_json, '$.scope'), seq)
    WHERE kind IN ('adaptive_policy','adaptive_sample');

CREATE TABLE IF NOT EXISTS action_ledger (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    call_id TEXT NOT NULL,
    tool_name TEXT NOT NULL,
    idempotency_key TEXT,
    risk_level TEXT NOT NULL,
    args_json TEXT NOT NULL,
    dry_run_diff_json TEXT,
    before_snapshot_json TEXT,
    status TEXT NOT NULL,
    result_json TEXT,
    comp_tool TEXT,
    comp_args_json TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_ledger_run_id ON action_ledger(run_id, id);
CREATE INDEX IF NOT EXISTS idx_ledger_call_id ON action_ledger(run_id, call_id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_ledger_idem_active_v2
    ON action_ledger(idempotency_key)
    WHERE idempotency_key IS NOT NULL AND status IN ('intent', 'parked', 'approved', 'committed', 'uncertain');
DROP INDEX IF EXISTS idx_ledger_idem_active;

CREATE TABLE IF NOT EXISTS signals (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    signal_key TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    consumed INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL,
    UNIQUE(run_id, signal_key)
);

CREATE TABLE IF NOT EXISTS spans (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    trace_id TEXT NOT NULL,
    span_id TEXT NOT NULL,
    parent_span_id TEXT,
    run_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    name TEXT NOT NULL,
    outcome TEXT NOT NULL DEFAULT 'ok',
    duration_ms REAL NOT NULL DEFAULT 0.0,
    input_tokens INTEGER NOT NULL DEFAULT 0,
    output_tokens INTEGER NOT NULL DEFAULT 0,
    attrs_json TEXT,
    created_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_spans_run ON spans(run_id, id);
CREATE INDEX IF NOT EXISTS idx_spans_trace ON spans(trace_id, id);
"""


def _dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _loads(value: str | None, default: Any = None) -> Any:
    if value is None:
        return default
    return json.loads(value)


class SqliteStore:
    """Thread-safe SQLite store with atomic commits and clean Windows handle disposal."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            str(self.db_path),
            check_same_thread=False,
            isolation_level=None,
        )
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.executescript(_SCHEMA_SQL)

    @contextmanager
    def transaction(self):
        """Compose synchronous store operations. Never await inside this block."""
        with self._lock:
            if self._conn.in_transaction:
                yield
                return
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield
                self._conn.commit()
            except BaseException:
                self._conn.rollback()
                raise

    def bind_workspace(self, workspace: str | None) -> None:
        """Keep personal and shared service data in separate SQLite files."""
        with self.transaction():
            self._conn.execute("CREATE TABLE IF NOT EXISTS service_workspace (name TEXT NOT NULL)")
            row = self._conn.execute("SELECT name FROM service_workspace").fetchone()
            if row is not None:
                if row["name"] != workspace:
                    raise ValueError("Runtime database belongs to another workspace")
            elif workspace:
                if self._conn.execute("SELECT 1 FROM runs LIMIT 1").fetchone():
                    raise ValueError("Use a separate runtime database for a new workspace")
                self._conn.execute("INSERT INTO service_workspace VALUES (?)", (workspace,))

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    def _row_to_run(self, row: sqlite3.Row) -> RunRecord:
        return RunRecord(
            run_id=row["run_id"],
            request_id=row["request_id"],
            trigger_type=row["trigger_type"],
            status=row["status"],
            parent_run_id=row["parent_run_id"],
            notify_signal=row["notify_signal"],
            model=row["model"],
            step_count=row["step_count"],
            input_tokens=row["input_tokens"],
            output_tokens=row["output_tokens"],
            write_count=row["write_count"],
            parked_signal_key=row["parked_signal_key"],
            parked_deadline_ts=row["parked_deadline_ts"],
            parked_payload=_loads(row["parked_payload_json"], None),
            metadata=_loads(row["metadata_json"], {}),
            error=row["error"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
        )

    def _row_to_entry(self, row: sqlite3.Row) -> Entry:
        return Entry(
            seq=row["seq"],
            run_id=row["run_id"],
            kind=row["kind"],
            content=_loads(row["content_json"], {}),
            created_at=row["created_at"],
        )

    def _row_to_action(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "id": row["id"],
            "run_id": row["run_id"],
            "call_id": row["call_id"],
            "tool_name": row["tool_name"],
            "idempotency_key": row["idempotency_key"],
            "risk_level": row["risk_level"],
            "args": _loads(row["args_json"], {}),
            "dry_run_diff": _loads(row["dry_run_diff_json"], None),
            "before_snapshot": _loads(row["before_snapshot_json"], None),
            "status": row["status"],
            "result": _loads(row["result_json"], None),
            "comp_tool": row["comp_tool"],
            "comp_args": _loads(row["comp_args_json"], None),
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def create_or_get_run(
        self,
        *,
        request_id: str | None = None,
        trigger_type: TriggerType = "chat",
        parent_run_id: str | None = None,
        notify_signal: str | None = None,
        model: str | None = None,
        metadata: dict[str, Any] | None = None,
        initial_user_text: str | None = None,
    ) -> tuple[RunRecord, bool]:
        """Atomically create a run (deduplicating by request_id) and optional initial entry."""
        now = time.time()
        with self.transaction():
            if request_id is not None:
                existing = self._conn.execute(
                    "SELECT * FROM runs WHERE request_id = ?", (request_id,)
                ).fetchone()
                if existing is not None:
                    return self._row_to_run(existing), False

            run_id = f"run_{uuid.uuid4().hex[:16]}"
            self._conn.execute(
                """
                INSERT INTO runs (
                    run_id, request_id, trigger_type, status,
                    parent_run_id, notify_signal, model,
                    metadata_json, created_at, updated_at
                ) VALUES (?, ?, ?, 'queued', ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    request_id,
                    trigger_type,
                    parent_run_id,
                    notify_signal,
                    model,
                    _dumps(metadata or {}),
                    now,
                    now,
                ),
            )
            if initial_user_text is not None:
                self._conn.execute(
                    "INSERT INTO entries (run_id, kind, content_json, created_at) VALUES (?, 'user', ?, ?)",
                    (run_id, _dumps({"text": initial_user_text}), now),
                )
            row = self._conn.execute(
                "SELECT * FROM runs WHERE run_id = ?", (run_id,)
            ).fetchone()
            assert row is not None
            return self._row_to_run(row), True

    def get_run(self, run_id: str) -> RunRecord | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM runs WHERE run_id = ?", (run_id,)
            ).fetchone()
            return self._row_to_run(row) if row is not None else None

    def get_run_by_request_id(self, request_id: str) -> RunRecord | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM runs WHERE request_id = ?", (request_id,)
            ).fetchone()
            return self._row_to_run(row) if row is not None else None

    def list_runs(
        self,
        *,
        status: RunStatus | None = None,
        trigger_type: TriggerType | None = None,
        actor: str | None = None,
    ) -> list[RunRecord]:
        clauses: list[str] = []
        params: list[Any] = []
        if actor is not None:
            clauses.append("json_extract(metadata_json, '$.actor') = ?")
            params.append(actor)
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        if trigger_type is not None:
            clauses.append("trigger_type = ?")
            params.append(trigger_type)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM runs {where} ORDER BY created_at DESC",
                tuple(params),
            ).fetchall()
            return [self._row_to_run(r) for r in rows]

    def update_run(self, run_id: str, **fields: Any) -> RunRecord:
        if not fields:
            run = self.get_run(run_id)
            if run is None:
                raise KeyError(f"Unknown run_id: {run_id}")
            return run
        col_map = {
            "parked_payload": ("parked_payload_json", lambda v: None if v is None else _dumps(v)),
            "metadata": ("metadata_json", lambda v: _dumps(v or {})),
        }
        assignments: list[str] = ["updated_at = ?"]
        values: list[Any] = [time.time()]
        for key, val in fields.items():
            if key in col_map:
                col, fn = col_map[key]
                assignments.append(f"{col} = ?")
                values.append(fn(val))
            else:
                assignments.append(f"{key} = ?")
                values.append(val)
        values.append(run_id)
        with self.transaction():
            self._conn.execute(
                f"UPDATE runs SET {', '.join(assignments)} WHERE run_id = ?",
                tuple(values),
            )
            row = self._conn.execute(
                "SELECT * FROM runs WHERE run_id = ?", (run_id,)
            ).fetchone()
            if row is None:
                raise KeyError(f"Unknown run_id: {run_id}")
            return self._row_to_run(row)

    def append_entry(
        self, run_id: str, kind: str, content: dict[str, Any]
    ) -> Entry:
        now = time.time()
        with self.transaction():
            cur = self._conn.execute(
                "INSERT INTO entries (run_id, kind, content_json, created_at) VALUES (?, ?, ?, ?)",
                (run_id, kind, _dumps(content), now),
            )
            self._conn.execute(
                "UPDATE runs SET updated_at = ? WHERE run_id = ?",
                (now, run_id),
            )
            seq = cur.lastrowid
            return Entry(
                seq=seq,
                run_id=run_id,
                kind=kind,
                content=content,
                created_at=now,
            )

    def list_entries(self, run_id: str, *, after: int = 0) -> list[Entry]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM entries WHERE run_id = ? AND seq > ? ORDER BY seq ASC",
                (run_id, after),
            ).fetchall()
            return [self._row_to_entry(r) for r in rows]

    def record_action_intent(
        self,
        run_id: str,
        call_id: str,
        tool_name: str,
        idempotency_key: str | None,
        risk_level: str,
        args: dict[str, Any],
        *,
        dry_run_diff: Any = None,
        before_snapshot: Any = None,
        status: str = "intent",
    ) -> int:
        now = time.time()
        with self.transaction():
            cur = self._conn.execute(
                """
                INSERT INTO action_ledger (
                    run_id, call_id, tool_name, idempotency_key, risk_level,
                    args_json, dry_run_diff_json, before_snapshot_json,
                    status, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    call_id,
                    tool_name,
                    idempotency_key,
                    risk_level,
                    _dumps(args),
                    None if dry_run_diff is None else _dumps(dry_run_diff),
                    None if before_snapshot is None else _dumps(before_snapshot),
                    status,
                    now,
                    now,
                ),
            )
            action_id = int(cur.lastrowid)
            return action_id

    def active_action(self, key: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """SELECT * FROM action_ledger WHERE idempotency_key = ?
                   AND status IN ('intent','parked','approved','committed','uncertain')""",
                (key,),
            ).fetchone()
            return self._row_to_action(row) if row else None

    def find_committed_by_idempotency_key(
        self, idempotency_key: str
    ) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT * FROM action_ledger
                WHERE idempotency_key = ? AND status = 'committed'
                ORDER BY id DESC LIMIT 1
                """,
                (idempotency_key,),
            ).fetchone()
            return self._row_to_action(row) if row is not None else None

    def find_action_by_call_id(
        self, run_id: str, call_id: str
    ) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT * FROM action_ledger
                WHERE run_id = ? AND call_id = ?
                ORDER BY id DESC LIMIT 1
                """,
                (run_id, call_id),
            ).fetchone()
            return self._row_to_action(row) if row is not None else None

    def update_action(
        self,
        action_id: int,
        *,
        status: str,
        result: Any = None,
        dry_run_diff: Any = None,
        before_snapshot: Any = None,
        comp_tool: str | None = None,
        comp_args: Any = None,
    ) -> None:
        now = time.time()
        assignments = ["status = ?", "updated_at = ?"]
        values: list[Any] = [status, now]
        if result is not None:
            assignments.append("result_json = ?")
            values.append(_dumps(result))
        if dry_run_diff is not None:
            assignments.append("dry_run_diff_json = ?")
            values.append(_dumps(dry_run_diff))
        if before_snapshot is not None:
            assignments.append("before_snapshot_json = ?")
            values.append(_dumps(before_snapshot))
        if comp_tool is not None:
            assignments.append("comp_tool = ?")
            values.append(comp_tool)
        if comp_args is not None:
            assignments.append("comp_args_json = ?")
            values.append(_dumps(comp_args))
        values.append(action_id)
        with self.transaction():
            self._conn.execute(
                f"UPDATE action_ledger SET {', '.join(assignments)} WHERE id = ?",
                tuple(values),
            )

    def list_actions(
        self,
        run_id: str,
        *,
        status: str | None = None,
        desc: bool = False,
    ) -> list[dict[str, Any]]:
        order = "DESC" if desc else "ASC"
        with self._lock:
            if status is not None:
                rows = self._conn.execute(
                    f"SELECT * FROM action_ledger WHERE run_id = ? AND status = ? ORDER BY id {order}",
                    (run_id, status),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    f"SELECT * FROM action_ledger WHERE run_id = ? ORDER BY id {order}",
                    (run_id,),
                ).fetchall()
            return [self._row_to_action(r) for r in rows]

    def deliver_signal(
        self, run_id: str, signal_key: str, payload: dict[str, Any]
    ) -> Literal["delivered", "duplicate", "closed", "not_found"]:
        now = time.time()
        with self.transaction():
            run_row = self._conn.execute(
                "SELECT status FROM runs WHERE run_id = ?", (run_id,)
            ).fetchone()
            if run_row is None:
                return "not_found"
            if run_row["status"] in TERMINAL_STATUSES:
                return "closed"
            try:
                self._conn.execute(
                    """
                    INSERT INTO signals (run_id, signal_key, payload_json, consumed, created_at)
                    VALUES (?, ?, ?, 0, ?)
                    """,
                    (run_id, signal_key, _dumps(payload), now),
                )
            except sqlite3.IntegrityError:
                return "duplicate"
            self._conn.execute(
                "UPDATE runs SET updated_at = ? WHERE run_id = ?",
                (now, run_id),
            )
            return "delivered"

    def consume_signal(
        self,
        run_id: str,
        signal_key: str,
        *,
        deadline_ts: float | None = None,
        now_ts: float | None = None,
    ) -> dict[str, Any] | None:
        now = time.time() if now_ts is None else now_ts
        with self.transaction():
            row = self._conn.execute(
                """
                SELECT id, payload_json, created_at FROM signals
                WHERE run_id = ? AND signal_key = ? AND consumed = 0
                LIMIT 1
                """,
                (run_id, signal_key),
            ).fetchone()
            if row is not None and (deadline_ts is None or row["created_at"] <= deadline_ts):
                self._conn.execute(
                    "UPDATE signals SET consumed = 1 WHERE id = ?",
                    (row["id"],),
                )
                return {"kind": "value", "value": _loads(row["payload_json"], {})}
            if deadline_ts is not None and now >= deadline_ts:
                return {"kind": "expired"}
            return None

    def resume_parked_run(self, run_id: str, now_ts: float | None = None) -> RunRecord | None:
        """Consume and apply a decision together, so either both survive or neither does."""
        with self.transaction():
            run = self.get_run(run_id)
            if not run or run.status != "parked" or not run.parked_signal_key:
                return None
            signal = self.consume_signal(run_id, run.parked_signal_key,
                                         deadline_ts=run.parked_deadline_ts, now_ts=now_ts)
            if signal is None:
                return None
            meta = run.parked_payload or {}
            expired = signal["kind"] == "expired"
            value = signal.get("value", {})
            status, error = "running", None
            if meta.get("kind") == "turn_park":
                if expired or value.get("action") == "halt" or value.get("approved") is False:
                    status = "halted"
                    error = "parked_turn_expired" if expired else value.get("reason", "halted_by_reviewer")
                elif instruction := value.get("instruction") or value.get("message"):
                    self.append_entry(run_id, "user", {"text": str(instruction)})
            elif meta.get("reason") == "waiting_for_child":
                self.append_entry(run_id, "child_result", {"expired": expired, "result": value})
            else:
                cid, name = meta["call_id"], meta["tool_name"]
                approved = value.get("approved", value.get("decision") == "approve") is True
                if approved and not expired:
                    decision = "approved"
                    self.append_entry(run_id, "approval_granted", {
                        "call_id": cid, "tool_name": name, "operator": value.get("operator", "anonymous"),
                    })
                else:
                    decision = "expired" if expired else "rejected"
                    reason = value.get("reason") or "Denied by human reviewer"
                    self.append_entry(run_id, "tool_result", {
                        "call_id": cid, "name": name, "is_error": True,
                        "output": "Approval request expired before decision." if expired
                        else f"Action rejected by reviewer: {reason}",
                    })
                row = self.find_action_by_call_id(run_id, cid)
                if row and row["status"] == "parked":
                    self.update_action(row["id"], status=decision)
            return self.update_run(run_id, status=status, error=error, parked_signal_key=None,
                                   parked_deadline_ts=None, parked_payload=None)

    def list_resumable_runs(self, now_ts: float | None = None) -> list[RunRecord]:
        now = time.time() if now_ts is None else now_ts
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT * FROM runs
                WHERE status IN ('queued', 'running')
                   OR (
                        status = 'parked'
                        AND (
                            EXISTS (
                                SELECT 1 FROM signals s
                                WHERE s.run_id = runs.run_id
                                  AND s.signal_key = runs.parked_signal_key
                                  AND s.consumed = 0
                            )
                            OR (runs.parked_deadline_ts IS NOT NULL AND runs.parked_deadline_ts <= ?)
                        )
                   )
                ORDER BY created_at ASC
                """,
                (now,),
            ).fetchall()
            return [self._row_to_run(r) for r in rows]

    def recent_observations(self, kind: str, scope: str, limit: int) -> list[dict]:
        """Use the latest correction per task. A repeated callback cannot grow the sample."""
        with self._lock:
            rows = self._conn.execute("""
                SELECT content_json FROM entries WHERE seq IN (
                    SELECT max(seq) FROM entries WHERE kind IN ('adaptive_policy','adaptive_sample')
                    AND kind=? AND json_extract(content_json, '$.scope')=?
                    GROUP BY run_id ORDER BY max(seq) DESC LIMIT ?
                ) ORDER BY seq DESC
            """, (kind, scope, limit)).fetchall()
        return [json.loads(row[0]) for row in rows]

    def run_revisions(self, workspace: str | None, actor: str | None, since: float = 0):
        """Include late feedback, compensations and trace updates, even after completion."""
        with self._lock:
            return self._conn.execute("""
                SELECT r.run_id, max(r.updated_at,
                    coalesce((SELECT max(updated_at) FROM action_ledger WHERE run_id=r.run_id),0),
                    coalesce((SELECT max(created_at) FROM spans WHERE run_id=r.run_id),0)
                ) AS changed
                FROM runs r WHERE r.status NOT IN ('queued','running')
                AND json_extract(metadata_json,'$.workspace') IS ?
                AND json_extract(metadata_json,'$.actor') IS ?
                AND changed >= ? ORDER BY changed DESC, r.run_id
            """, (workspace, actor, since)).fetchall()

    def get_metrics(self, actor: str | None = None) -> dict[str, Any]:
        def query(sql):
            if actor is None:
                return self._conn.execute(sql)
            return self._conn.execute("""
                WITH runs AS (SELECT * FROM main.runs WHERE json_extract(metadata_json,'$.actor')=?),
                entries AS (SELECT * FROM main.entries WHERE run_id IN (SELECT run_id FROM runs)),
                action_ledger AS (SELECT * FROM main.action_ledger WHERE run_id IN (SELECT run_id FROM runs))
            """ + sql, (actor,))

        with self._lock:
            total_runs = query("SELECT COUNT(*) FROM runs").fetchone()[0]
            status_rows = query(
                "SELECT status, COUNT(*) AS cnt FROM runs GROUP BY status"
            ).fetchall()
            by_status = {r["status"]: r["cnt"] for r in status_rows}
            trigger_rows = query(
                "SELECT trigger_type, COUNT(*) AS cnt FROM runs GROUP BY trigger_type"
            ).fetchall()
            by_trigger = {r["trigger_type"]: r["cnt"] for r in trigger_rows}

            tok_row = query(
                "SELECT COALESCE(SUM(input_tokens), 0) AS inp, COALESCE(SUM(output_tokens), 0) AS out FROM runs"
            ).fetchone()
            policy_blocks = query(
                "SELECT COUNT(*) FROM entries WHERE kind = 'policy_block'"
            ).fetchone()[0]
            breaker_events = query(
                "SELECT COUNT(*) FROM entries WHERE kind = 'breaker'"
            ).fetchone()[0]

            action_rows = query(
                "SELECT status, COUNT(*) AS cnt FROM action_ledger GROUP BY status"
            ).fetchall()
            actions_by_status = {r["status"]: r["cnt"] for r in action_rows}

            auto_closed = query(
                """
                SELECT COUNT(*) FROM runs r
                WHERE r.status = 'completed'
                  AND NOT EXISTS (
                      SELECT 1 FROM entries e WHERE e.run_id = r.run_id AND e.kind = 'park'
                  )
                """
            ).fetchone()[0]

            return {
                "total_runs": total_runs,
                "by_status": by_status,
                "by_trigger": by_trigger,
                "pending_approvals": by_status.get("parked", 0),
                "auto_closed_runs": auto_closed,
                "auto_closed_rate": round(auto_closed / total_runs, 4) if total_runs else 0.0,
                "policy_blocks": policy_blocks,
                "breaker_events": breaker_events,
                "committed_actions": actions_by_status.get("committed", 0),
                "rolled_back_actions": actions_by_status.get("rolled_back", 0),
                "actions_by_status": actions_by_status,
                "total_input_tokens": int(tok_row["inp"]),
                "total_output_tokens": int(tok_row["out"]),
                "total_tokens": int(tok_row["inp"]) + int(tok_row["out"]),
            }

    def ping(self) -> bool:
        """Verify SQLite connection is readable and responsive."""
        try:
            with self._lock:
                self._conn.execute("SELECT 1").fetchone()
            return True
        except Exception:
            return False

    def record_span(
        self,
        *,
        trace_id: str,
        span_id: str,
        run_id: str,
        kind: str,
        name: str,
        outcome: str = "ok",
        duration_ms: float = 0.0,
        parent_span_id: str | None = None,
        input_tokens: int = 0,
        output_tokens: int = 0,
        attrs: dict[str, Any] | None = None,
    ) -> None:
        now = time.time()
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO spans (
                    trace_id, span_id, parent_span_id, run_id, kind, name,
                    outcome, duration_ms, input_tokens, output_tokens, attrs_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    trace_id,
                    span_id,
                    parent_span_id,
                    run_id,
                    kind,
                    name,
                    outcome,
                    round(float(duration_ms), 2),
                    int(input_tokens),
                    int(output_tokens),
                    None if attrs is None else _dumps(attrs),
                    now,
                ),
            )

    def _row_to_span(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "id": int(row["id"]),
            "trace_id": row["trace_id"],
            "span_id": row["span_id"],
            "parent_span_id": row["parent_span_id"],
            "run_id": row["run_id"],
            "kind": row["kind"],
            "name": row["name"],
            "outcome": row["outcome"],
            "duration_ms": float(row["duration_ms"]),
            "input_tokens": int(row["input_tokens"]),
            "output_tokens": int(row["output_tokens"]),
            "attrs": _loads(row["attrs_json"], {}) or {},
            "created_at": float(row["created_at"]),
        }

    def list_spans(self, run_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM spans WHERE run_id = ? ORDER BY id ASC",
                (run_id,),
            ).fetchall()
            return [self._row_to_span(r) for r in rows]

    def list_spans_by_trace(self, trace_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM spans WHERE trace_id = ? ORDER BY id ASC",
                (trace_id,),
            ).fetchall()
            return [self._row_to_span(r) for r in rows]
