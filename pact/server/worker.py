"""Background EventWorkerPool, EventBus (SSE), and thread-safe RuntimeService."""
from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import queue
import re
import sys
import threading
import time
from collections.abc import Sequence
from contextlib import ExitStack
from dataclasses import asdict
from pathlib import Path
from typing import Any

from pact.access import Access, Principal
from pact.extensions.adaptive import AdaptivePolicy
from pact.extensions.badcase import BadcaseExtension
from pact.extensions.breaker import BreakerExtension
from pact.extensions.context import ContextExtension
from pact.extensions.intent import IntentExtension
from pact.extensions.knowledge import KnowledgeExtension
from pact.extensions.memory import MemoryExtension
from pact.extensions.policy import PolicyExtension, load_policy_config
from pact.extensions.saga import SagaExtension, rollback_run
from pact.mcp.client import McpManager
from pact.progress import action_progress
from pact.runtime.engine import PactEngine
from pact.runtime.llm import LLMProvider, build_provider_from_env, resolve_llm_config
from pact.runtime.store import SqliteStore
from pact.runtime.types import Extension, RunRecord

from .demo_llm import EXAMPLES, DemoScenarioLLM

PACKAGE_ROOT = Path(__file__).resolve().parent.parent


def serialize_run(run: RunRecord) -> dict[str, Any]:
    data = asdict(run)
    if run.request_id and (actor := run.metadata.get("actor")):
        data["request_id"] = run.request_id.removeprefix(f"{actor}:{run.trigger_type}:")
    return data


class EventBus:
    """Thread-safe pub/sub fan-out for SSE streams."""

    def __init__(self, max_queue_size: int = 256) -> None:
        self._lock = threading.Lock()
        self._subscribers: set[queue.Queue[tuple[str, dict[str, Any]]]] = set()
        self._max_queue_size = max_queue_size

    def subscribe(self) -> queue.Queue[tuple[str, dict[str, Any]]]:
        q: queue.Queue[tuple[str, dict[str, Any]]] = queue.Queue(
            maxsize=self._max_queue_size
        )
        with self._lock:
            self._subscribers.add(q)
        return q

    def unsubscribe(self, q: queue.Queue[tuple[str, dict[str, Any]]]) -> None:
        with self._lock:
            self._subscribers.discard(q)

    def publish(self, event_type: str, data: dict[str, Any]) -> None:
        with self._lock:
            subs = list(self._subscribers)
        for q in subs:
            try:
                q.put_nowait((event_type, data))
            except queue.Full:
                try:
                    q.get_nowait()
                    q.put_nowait((event_type, data))
                except queue.Empty:
                    pass


class EventWorkerPool:
    """Asyncio worker pool with bounded concurrency and parked-deadline wakeup."""

    def __init__(
        self,
        engine: PactEngine,
        store: SqliteStore,
        bus: EventBus,
        *,
        max_concurrency: int = 4,
        poll_interval: float = 0.5,
        access: Access | None = None,
    ) -> None:
        self.access = access
        self.engine = engine
        self.store = store
        self.bus = bus
        self.max_concurrency = max(1, max_concurrency)
        self.poll_interval = poll_interval
        self._queue: asyncio.Queue[str | None] = asyncio.Queue()
        self._active_or_queued: set[str] = set()
        self._in_flight_count = 0
        self._workers: list[asyncio.Task[None]] = []
        self._watcher_task: asyncio.Task[None] | None = None
        self._stopping = False

    @property
    def active_workers(self) -> int:
        return self._in_flight_count

    async def start(self) -> None:
        self._stopping = False
        for idx in range(self.max_concurrency):
            self._workers.append(
                asyncio.create_task(self._worker_loop(idx), name=f"pact-worker-{idx}")
            )
        self._watcher_task = asyncio.create_task(
            self._deadline_watcher(), name="pact-deadline-watcher"
        )
        for run in self.store.list_resumable_runs():
            self.enqueue(run.run_id)

    def enqueue(self, run_id: str) -> bool:
        if self._stopping or run_id in self._active_or_queued:
            return False
        if self.access:
            owner = self.access.owner(self.store.get_run(run_id))
            if not owner or "submit" not in owner.permissions:
                return False
        self._active_or_queued.add(run_id)
        self._queue.put_nowait(run_id)
        return True

    async def _worker_loop(self, _idx: int) -> None:
        while True:
            run_id = await self._queue.get()
            if run_id is None:
                self._queue.task_done()
                break
            try:
                self._in_flight_count += 1
                try:
                    updated = await self.engine.step_or_run(run_id)
                    self.bus.publish(
                        "run_updated",
                        {"run": serialize_run(updated)},
                    )
                    self.bus.publish(
                        "metrics_updated",
                        {
                            **self.store.get_metrics(),
                            "active_workers": self._in_flight_count - 1,
                        },
                    )
                except Exception as exc:
                    logging.getLogger(__name__).exception("Run %s failed", run_id)
                    self.engine._finalize_terminal(self.store.update_run(run_id, status="failed", error=str(exc)))
                    failed = self.store.get_run(run_id)
                    if failed is not None:
                        self.bus.publish(
                            "run_updated", {"run": serialize_run(failed)}
                        )
                finally:
                    self._in_flight_count -= 1
            finally:
                self._active_or_queued.discard(run_id)
                self._queue.task_done()

    async def _deadline_watcher(self) -> None:
        while not self._stopping:
            try:
                await asyncio.sleep(self.poll_interval)
                if self._stopping:
                    break
                for run in self.store.list_resumable_runs(now_ts=time.time()):
                    self.enqueue(run.run_id)
            except asyncio.CancelledError:
                break
            except Exception:
                logging.getLogger(__name__).exception("Could not scan resumable runs")

    async def stop(self) -> None:
        self._stopping = True
        if self._watcher_task is not None:
            self._watcher_task.cancel()
            await asyncio.gather(self._watcher_task, return_exceptions=True)
            self._watcher_task = None
        for _ in self._workers:
            self._queue.put_nowait(None)
        if self._workers:
            await asyncio.gather(*self._workers, return_exceptions=True)
            self._workers.clear()


class RuntimeService:
    """Thread-safe facade owning the dedicated asyncio loop, SQLiteStore, MCP, and WorkerPool."""

    def __init__(
        self,
        *,
        db_path: str | Path | None = None,
        biz_db_path: str | Path | None = None,
        policy_path: str | Path | None = None,
        mcp_config_path: str | Path | None = None,
        scenario: str = "mock",
        max_concurrency: int = 4,
        demo_mode: bool | None = None,
        llm: LLMProvider | None = None,
        extensions: Sequence[str | Extension | BadcaseExtension] | None = None,
        memory_scope: str | None = None,
        memory_chars: int = 800,
        access_file: str | Path | None = None,
        context_chars: int = 32_000,
        context_target: int | None = None,
        adaptive: bool = False,
        max_tools: int = 12,
        schema_bytes: int = 8192,
        window_tokens: int = 32768,
        output_tokens: int = 4096,
    ) -> None:
        if scenario not in EXAMPLES:
            raise ValueError(f"Unknown scenario preset: {scenario}")
        default_dir = Path(".pact") if scenario == "mock" else Path(".pact") / scenario
        self.db_path = Path(db_path) if db_path else default_dir / "runtime.sqlite"
        self.scenario = scenario
        self.plugin = PACKAGE_ROOT / "plugins" / scenario
        self.biz_db_path = (
            Path(biz_db_path)
            if biz_db_path is not None
            else self.db_path.parent / ("mock_business.sqlite" if scenario == "mock" else f"{scenario}.sqlite")
        )
        self.policy_path = (
            Path(policy_path)
            if policy_path is not None
            else self.plugin / "policy.yaml"
        )
        self.mcp_config_path = Path(mcp_config_path) if mcp_config_path else None
        self.max_concurrency = max_concurrency

        if llm is not None:
            self.llm = llm
            self.mode = "custom"
        elif demo_mode is True:
            self.llm = DemoScenarioLLM(scenario)
            self.mode = "demo"
        elif demo_mode is False:
            self.llm = build_provider_from_env()
            self.mode = "live"
        else:
            cfg = resolve_llm_config()
            if cfg.get("api_key"):
                self.llm = build_provider_from_env()
                self.mode = "live"
            else:
                self.llm = DemoScenarioLLM(scenario)
                self.mode = "demo"

        if access_file is None:
            access_file = os.environ.get("PACT_ACCESS_FILE")
        self.access = Access(load_policy_config(access_file)) if access_file is not None else None
        self.bus = EventBus()
        self.mcp = McpManager(exclude_env={"PACT_API_TOKEN"} | (self.access.token_env if self.access else set()))
        self.badcases: BadcaseExtension | None = None
        self.adaptive = None
        if adaptive and context_target is None:
            context_target = min(context_chars, 16_000)
        memory_domain = scenario
        if self.mcp_config_path:
            memory_domain += "/" + hashlib.sha256(str(self.mcp_config_path.resolve()).encode()).hexdigest()
        builtins = {
            "badcase": BadcaseExtension,
            "memory": lambda: MemoryExtension(self.db_path, scope=memory_scope, max_chars=memory_chars,
                                              domain=memory_domain, access=self.access),
            "policy": lambda: PolicyExtension(self.policy_path, access=self.access),
            "intent": IntentExtension,
            "context": lambda: ContextExtension(
                max_chars=context_chars, target_chars=context_target, max_tools=max_tools, schema_bytes=schema_bytes,
                window_tokens=window_tokens, output_tokens=output_tokens,
            ),
            "saga": SagaExtension,
            "breaker": BreakerExtension,
            "knowledge": lambda: KnowledgeExtension(
                domain=scenario, access=self.access,
                skills_dir=self.plugin / "skills", knowledge_dir=self.plugin / "knowledge",
            ),
        }
        if isinstance(extensions, str):
            raise ValueError("Pass a list of extension names or instances")
        selected = list(builtins if extensions is None else extensions)
        if scenario == "sl_express" and "order_status" in selected:
            from pact.plugins.sl_express.order_status import OrderStatusExtension

            builtins["order_status"] = OrderStatusExtension
        if extensions is None and not any((self.plugin / d).is_dir() for d in ("skills", "knowledge")):
            selected.remove("knowledge")
        names = set()
        for item in selected:
            name = item if isinstance(item, str) else item.name
            if name in names:
                raise ValueError(f"Duplicate extension name: {name}")
            names.add(name)
            if isinstance(item, str):
                if item not in builtins:
                    raise ValueError(f"Unknown extension: {item}")
            elif self.access and (name in {"policy", "knowledge", "memory"} or isinstance(
                item, (PolicyExtension, KnowledgeExtension, MemoryExtension)
            )):
                raise ValueError("Team mode requires selecting policy, knowledge and memory by name")
        if self.access:
            # Run the service's own policy before any custom short-circuit or write preview.
            if "policy" not in names:
                raise ValueError("Team mode requires built-in 'policy'")
            selected.remove("policy")
            selected.insert(0, "policy")

        with ExitStack() as resources:
            self.store = SqliteStore(self.db_path)
            resources.callback(self.store.close)
            mounted = []
            for item in selected:
                if isinstance(item, str):
                    item = builtins[item]()
                    if isinstance(item, (MemoryExtension, KnowledgeExtension)):
                        resources.callback(item.close)
                if isinstance(item, BadcaseExtension):
                    self.badcases = item
                    continue
                mounted.append(item)
            self.store.bind_workspace(self.access.workspace if self.access else None)
            self.engine = PactEngine(
                self.store, self.llm, extensions=mounted,
                base_system_prompt=(
                    "You are a controlled enterprise action agent. Inspect state before mutating, "
                    "respect Policy-as-Code rules, and never attempt to bypass approval gates."
                ),
                on_event=self._on_engine_event,
            )
            if adaptive:
                context = self.engine.get_extension(ContextExtension)
                breaker = self.engine.get_extension(BreakerExtension)
                if not context or not self.badcases:
                    raise ValueError("Adaptive mode needs badcase and context")
                domain = [scenario, str(self.mcp_config_path.resolve()) if self.mcp_config_path else None]
                self.adaptive = AdaptivePolicy(self.store, domain, getattr(self.llm, "model", None),
                                               context, breaker)
                context.adaptive = True
                if breaker:
                    breaker.adaptive = True
            self._resources = resources.pop_all()
        self.pool = EventWorkerPool(
            self.engine,
            self.store,
            self.bus,
            max_concurrency=self.max_concurrency,
            access=self.access,
        )

        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._started = False

    def _on_engine_event(self, event_type: str, data: dict[str, Any]) -> None:
        self.bus.publish(event_type, data)
        if event_type == "run_status":
            run = self.store.get_run(data["run_id"])
            if run is not None:
                self.bus.publish("run_updated", {"run": serialize_run(run)})

    def start(self) -> None:
        if self._started:
            return
        ready = threading.Event()
        init_err: list[BaseException] = []

        def _thread_main() -> None:
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            self._loop = loop
            try:
                loop.run_until_complete(self._async_start())
            except BaseException as exc:
                init_err.append(exc)
                loop.run_until_complete(self.mcp.disconnect_all())
                ready.set()
                loop.close()
                return
            ready.set()
            try:
                loop.run_forever()
            finally:
                pending = asyncio.all_tasks(loop)
                for task in pending:
                    task.cancel()
                if pending:
                    loop.run_until_complete(
                        asyncio.gather(*pending, return_exceptions=True)
                    )
                loop.close()

        self._thread = threading.Thread(
            target=_thread_main, name="pact-runtime-loop", daemon=True
        )
        self._thread.start()
        ready.wait()
        if init_err:
            self.stop()
            raise init_err[0]
        self._started = True

    async def _async_start(self) -> None:
        if self.mcp_config_path is not None:
            if not self.mcp_config_path.is_file():
                raise FileNotFoundError(self.mcp_config_path)
            await self.mcp.load_and_connect(self.mcp_config_path)
        else:
            extra = ["--mode", "sqlite"] if self.scenario == "sl_express" else []
            await self.mcp.connect_server(
                self.scenario,
                sys.executable,
                [str(self.plugin / "server.py"), *extra, "--db", str(self.biz_db_path)],
            )
        for td in self.mcp.to_tool_defs():
            self.engine.register_tool(td)
        await self.pool.start()

    async def _async_stop(self) -> None:
        await self.pool.stop()
        await self.mcp.disconnect_all()

    def stop(self) -> None:
        if self._started and self._loop is not None and self._loop.is_running():
            fut = asyncio.run_coroutine_threadsafe(self._async_stop(), self._loop)
            try:
                fut.result(timeout=10.0)
            finally:
                self._loop.call_soon_threadsafe(self._loop.stop)
        if self._thread is not None:
            self._thread.join(timeout=5.0)
        self._resources.close()
        self._started = False

    def _run_coro(self, coro: Any, timeout: float = 30.0) -> Any:
        assert self._loop is not None
        return asyncio.run_coroutine_threadsafe(coro, self._loop).result(timeout=timeout)

    def _enqueue_on_loop(self, run_id: str) -> None:
        assert self._loop is not None
        self._loop.call_soon_threadsafe(self.pool.enqueue, run_id)

    def _publish_run(self, run: RunRecord | None) -> dict[str, Any]:
        snapshot = {"run": serialize_run(run) if run is not None else None}
        if run is not None:
            self.bus.publish("run_updated", snapshot)
        self.bus.publish("metrics_updated", self.get_metrics())
        return snapshot

    def _admission(self, actor: Principal | None, request_id, metadata, trigger: str) -> dict:
        if not isinstance(metadata, dict) or (request_id is not None and not isinstance(request_id, str)):
            raise ValueError("Expected metadata object and string request_id")
        meta = dict(metadata)
        for key in ("actor", "workspace", "memory_scope", "memory_domain", "session_id", "adaptive"):
            meta.pop(key, None)
        if self.access:
            if not actor or self.access.users.get(actor.name) is not actor:
                raise PermissionError("Identity required")
            actor.require("submit")
            meta.pop("trace_id", None)
            meta.update(actor=actor.name, workspace=self.access.workspace)
            if request_id:
                request_id = f"{actor.name}:{trigger}:{request_id}"
        if trigger == "chat":
            memory = self.engine.get_extension(MemoryExtension)
            meta["memory_scope"] = memory.scope if memory else None
            if memory and memory.scope:
                meta["memory_domain"] = memory.domain
        if self.adaptive:
            meta["adaptive"] = self.adaptive.current(self.adaptive.scope(meta, trigger))
        return dict(request_id=request_id or None, trigger_type=trigger, metadata=meta)

    def owned_run(self, run_id: str, actor: Principal | None) -> RunRecord:
        run = self.store.get_run(run_id)
        if not run or (self.access and (not actor or self.access.owner(run) is not actor)):
            raise KeyError("Run not found")
        return run

    def approvals(self, actor: Principal) -> list[dict]:
        actor.require("approve")
        return [
            {"run_id": r.run_id, "applicant": r.metadata["actor"], "signal_key": r.parked_signal_key,
             **{k: r.parked_payload.get(k) for k in ("tool", "args", "risk", "diff")}}
            for r in self.store.list_runs(status="parked") if self.access.can_review(actor, r)
        ]

    def submit_events(self, events: list[dict[str, Any]], *, actor: Principal | None = None) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        for ev in events:
            text = str(ev.get("text") or ev.get("prompt") or "").strip()
            if not text:
                raise ValueError("Event 'text' is required")
            req_id = ev.get("request_id")
            run, created = self.engine.submit_with_created(
                text,
                **self._admission(actor, req_id, ev.get("metadata") or {"source": ev.get("source", "webhook")}, "event"),
            )
            dedup = bool(req_id) and not created
            if run.status in ("queued", "running"):
                self._enqueue_on_loop(run.run_id)
            results.append({**self._publish_run(run), "deduplicated": dedup})
        return results

    def submit_chat(
        self,
        text: str,
        *,
        request_id: str | None = None,
        session_id: str | None = None,
        metadata: dict[str, Any] | None = None,
        actor: Principal | None = None,
    ) -> dict[str, Any]:
        if not text.strip():
            raise ValueError("'text' is required")
        options = self._admission(actor, request_id, metadata or {"source": "console"}, "chat")
        if session_id is not None:
            if not options["metadata"]["memory_scope"]:
                raise ValueError("Session continuity requires memory and --memory-scope")
            if not isinstance(session_id, str) or not re.fullmatch(r"[\w.-]{1,64}", session_id):
                raise ValueError("Invalid session_id")
            options["metadata"]["session_id"] = session_id
        run = self.engine.submit(text.strip(), **options)
        if session_id != run.metadata.get("session_id"):
            raise ValueError("Request ID already belongs to another session")
        if run.status in ("queued", "running"):
            self._enqueue_on_loop(run.run_id)
        return self._publish_run(run)

    def takeover_run(
        self, run_id: str, text: str, *, operator: str = "anonymous", actor: Principal | None = None
    ) -> dict[str, Any]:
        if not text.strip():
            raise ValueError("'text' is required")
        self.owned_run(run_id, actor)
        if actor:
            actor.require("submit")
            operator = actor.name
        run = self.engine.submit(text.strip(), run_id=run_id)
        self.store.append_entry(
            run_id,
            "operator_audit",
            {"action": "takeover", "operator": operator},
        )
        self._enqueue_on_loop(run.run_id)
        return self._publish_run(run)

    def deliver_signal(
        self,
        run_id: str,
        signal_key: str,
        payload: dict[str, Any] | None = None,
        *,
        operator: str = "anonymous",
        actor: Principal | None = None,
    ) -> dict[str, Any]:
        data = dict(payload or {})
        with self.store.transaction():
            if self.access:
                run = self.store.get_run(run_id)
                if not actor or self.access.users.get(actor.name) is not actor or not run or (
                    run.status != "parked" or run.parked_signal_key != signal_key
                ):
                    raise PermissionError("No matching pending decision")
                if (run.parked_payload or {}).get("kind") == "turn_park":
                    self.owned_run(run_id, actor)
                    actor.require("submit")
                else:
                    if not self.access.can_review(actor, run):
                        raise PermissionError("Independent authorized reviewer required")
                    if type(data.get("approved")) is not bool:
                        raise ValueError("Expected boolean approved")
                    data = {"approved": data["approved"], "applicant": run.metadata["actor"]}
            data["operator"] = actor.name if actor else operator
            outcome = self.engine.signal(run_id, signal_key, data)
        if outcome == "delivered":
            self._enqueue_on_loop(run_id)
        if self.access:
            return {"outcome": outcome}
        return {"outcome": outcome, **self._publish_run(self.store.get_run(run_id))}

    def rollback(
        self,
        run_id: str,
        action_id: int | None = None,
        *,
        operator: str = "anonymous",
        actor: Principal | None = None,
    ) -> dict[str, Any]:
        run = self.owned_run(run_id, actor)
        if self.engine.get_extension(SagaExtension) is None:
            raise ValueError("Rollback requires the saga extension")
        if actor:
            actor.require("rollback")
            operator = actor.name
            if run.status in {"queued", "running", "parked"}:
                raise ValueError("Wait for the run to finish before rolling back")
            for row in self.store.list_actions(run_id):
                if (row["status"] in {"committed", "rollback_failed"}
                        and action_id in (None, row["id"])
                        and not actor.allows(row["tool_name"], row["args"])):
                    raise PermissionError("Rollback outside granted scope")
        self.store.append_entry(
            run_id,
            "operator_audit",
            {"action": "rollback", "action_id": action_id, "operator": operator},
        )
        res = self._run_coro(rollback_run(self.engine, run_id, action_id=action_id))
        return {**res, **self._publish_run(self.store.get_run(run_id))}

    def resume_all(self, actor: Principal | None = None) -> dict[str, Any]:
        if actor:
            actor.require("submit")
        runs = self.store.list_resumable_runs(now_ts=time.time())
        enqueued = []
        for run in runs:
            if self.access and (not actor or self.access.owner(run) is not actor):
                continue
            self._enqueue_on_loop(run.run_id)
            enqueued.append(run.run_id)
        return {"enqueued": enqueued}

    def list_runs(
        self, *, status: str | None = None, trigger_type: str | None = None, actor: Principal | None = None
    ) -> list[dict[str, Any]]:
        runs = self.store.list_runs(status=status, trigger_type=trigger_type, actor=actor.name if actor else None)
        return [serialize_run(r) for r in runs]

    def get_run_detail(self, run_id: str, actor: Principal | None = None) -> dict[str, Any] | None:
        run = self.owned_run(run_id, actor) if self.access else self.store.get_run(run_id)
        if run is None:
            return None
        entries = self.store.list_entries(run_id)
        actions = self.store.list_actions(run_id, desc=False)
        return {
            "run": serialize_run(run),
            "entries": [vars(e) for e in entries],
            "actions": actions,
            "progress": action_progress(actions, entries),
        }

    def get_metrics(self, actor: Principal | None = None) -> dict[str, Any]:
        metrics = self.store.get_metrics(actor.name if actor else None)
        metrics["active_workers"] = metrics["by_status"].get("running", 0) if actor else self.pool.active_workers
        if actor:
            metrics.update(actor=actor.name, workspace=self.access.workspace, permissions=sorted(actor.permissions))
        metrics["mode"] = self.mode
        memory = self.engine.get_extension(MemoryExtension)
        metrics["memory_enabled"] = bool(memory and memory.scope)
        metrics["scenario"] = self.scenario
        metrics["examples"] = EXAMPLES[self.scenario]
        metrics["model"] = getattr(self.llm, "model", "unknown")
        return metrics

    def get_health(self) -> dict[str, Any]:
        db_ok = self.store.ping()
        mcp_health = self.mcp.health_status()
        healthy = db_ok and bool(mcp_health.get("healthy", True))
        return {
            "status": "ok" if healthy else "unhealthy",
            "db": db_ok,
            "mcp": mcp_health,
            "scenario": self.scenario,
            "mode": self.mode,
            "model": getattr(self.llm, "model", "unknown"),
            "active_workers": self.pool.active_workers,
        }

    def get_run_trace(self, run_id: str, actor: Principal | None = None) -> dict[str, Any] | None:
        run = self.owned_run(run_id, actor) if self.access else self.store.get_run(run_id)
        if run is None:
            return None
        trace_id = str(run.metadata.get("trace_id") or run.run_id)
        spans = self.store.list_spans(run_id) if self.access else self.store.list_spans_by_trace(trace_id)
        if not spans:
            spans = self.store.list_spans(run_id)
        child_runs = sorted({s["run_id"] for s in spans if s["run_id"] != run_id})
        return {
            "run_id": run_id,
            "trace_id": trace_id,
            "child_runs": child_runs,
            "span_count": len(spans),
            "spans": spans,
        }
