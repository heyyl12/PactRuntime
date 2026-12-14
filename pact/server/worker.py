"""Background EventWorkerPool, EventBus (SSE), and thread-safe RuntimeService."""
from __future__ import annotations

import asyncio
import queue
import sys
import threading
import time
from dataclasses import asdict
from pathlib import Path
from typing import Any

from pact.extensions.breaker import BreakerExtension
from pact.extensions.knowledge import KnowledgeExtension
from pact.extensions.policy import PolicyExtension
from pact.extensions.saga import SagaExtension, rollback_run
from pact.mcp.client import McpManager
from pact.runtime.engine import PactEngine
from pact.runtime.llm import LLMProvider, build_provider_from_env, resolve_llm_config
from pact.runtime.store import SqliteStore
from pact.runtime.types import RunRecord

from .demo_llm import DemoScenarioLLM

PACKAGE_ROOT = Path(__file__).resolve().parent.parent

SCENARIO_PRESETS: dict[str, dict[str, Any]] = {
    "mock": {
        "server_name": "mock",
        "script": "mock_business_mcp.py",
        "args_extra": [],
        "biz_db": "mock_business.sqlite",
        "policy": "mock_policy.yaml",
    },
}


def serialize_run(run: RunRecord) -> dict[str, Any]:
    return asdict(run)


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
    ) -> None:
        self.engine = engine
        self.store = store
        self.bus = bus
        self.max_concurrency = max(1, max_concurrency)
        self.poll_interval = poll_interval
        self._queue: asyncio.Queue[str | None] = asyncio.Queue()
        self._sem = asyncio.Semaphore(self.max_concurrency)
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
                async with self._sem:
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
                        self.store.update_run(run_id, status="failed", error=str(exc))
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
                pass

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
        db_path: str | Path = ".pact/runtime.sqlite",
        biz_db_path: str | Path | None = None,
        policy_path: str | Path | None = None,
        mcp_config_path: str | Path | None = None,
        scenario: str = "mock",
        max_concurrency: int = 4,
        demo_mode: bool | None = None,
        llm: LLMProvider | None = None,
    ) -> None:
        self.db_path = Path(db_path)
        if scenario not in SCENARIO_PRESETS:
            raise ValueError(f"Unknown scenario preset: {scenario}")
        self.scenario = scenario
        preset = SCENARIO_PRESETS[scenario]
        self.biz_db_path = (
            Path(biz_db_path)
            if biz_db_path is not None
            else self.db_path.parent / preset["biz_db"]
        )
        self.policy_path = (
            Path(policy_path)
            if policy_path is not None
            else PACKAGE_ROOT / "plugins" / preset["policy"]
        )
        self.mcp_config_path = Path(mcp_config_path) if mcp_config_path else None
        self.max_concurrency = max_concurrency

        if llm is not None:
            self.llm = llm
            self.mode = "custom"
        elif demo_mode is True:
            self.llm = DemoScenarioLLM()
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
                self.llm = DemoScenarioLLM()
                self.mode = "demo"

        self.store = SqliteStore(self.db_path)
        self.bus = EventBus()
        self.mcp = McpManager()
        extensions: list[Any] = [
            PolicyExtension(self.policy_path),
            SagaExtension(),
            BreakerExtension(repeat_limit=3, error_streak_limit=4, max_steps=15),
        ]
        self._knowledge_ext: KnowledgeExtension | None = None
        assets_dir = preset.get("assets_dir")
        if assets_dir:
            assets_root = PACKAGE_ROOT / "plugins" / assets_dir
            self._knowledge_ext = KnowledgeExtension(
                domain=preset["server_name"],
                skills_dir=assets_root / "skills",
                knowledge_dir=assets_root / "knowledge",
            )
            extensions.append(self._knowledge_ext)
        self.engine = PactEngine(
            self.store,
            self.llm,
            extensions=extensions,
            base_system_prompt=(
                "You are a controlled enterprise action agent. Inspect state before mutating, "
                "respect Policy-as-Code rules, and never attempt to bypass approval gates."
            ),
            on_event=self._on_engine_event,
        )
        self.pool = EventWorkerPool(
            self.engine,
            self.store,
            self.bus,
            max_concurrency=self.max_concurrency,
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
            self.store.close()
            raise init_err[0]
        self._started = True

    async def _async_start(self) -> None:
        if self.mcp_config_path is not None and self.mcp_config_path.exists():
            await self.mcp.load_and_connect(self.mcp_config_path)
        else:
            preset = SCENARIO_PRESETS[self.scenario]
            server_script = str(PACKAGE_ROOT / "plugins" / preset["script"])
            await self.mcp.connect_server(
                preset["server_name"],
                sys.executable,
                [server_script, *preset["args_extra"], "--db", str(self.biz_db_path)],
            )
        for td in self.mcp.to_tool_defs():
            self.engine.register_tool(td)
        await self.pool.start()

    async def _async_stop(self) -> None:
        await self.pool.stop()
        await self.mcp.disconnect_all()

    def stop(self) -> None:
        if not self._started:
            if self._knowledge_ext is not None:
                self._knowledge_ext.close()
            self.store.close()
            return
        if self._loop is not None and self._loop.is_running():
            fut = asyncio.run_coroutine_threadsafe(self._async_stop(), self._loop)
            try:
                fut.result(timeout=10.0)
            finally:
                self._loop.call_soon_threadsafe(self._loop.stop)
        if self._thread is not None:
            self._thread.join(timeout=5.0)
        if self._knowledge_ext is not None:
            self._knowledge_ext.close()
        self.store.close()
        self._started = False

    def _run_coro(self, coro: Any, timeout: float = 30.0) -> Any:
        assert self._loop is not None
        return asyncio.run_coroutine_threadsafe(coro, self._loop).result(timeout=timeout)

    def _enqueue_on_loop(self, run_id: str) -> None:
        assert self._loop is not None
        self._loop.call_soon_threadsafe(self.pool.enqueue, run_id)

    def submit_events(self, events: list[dict[str, Any]]) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        for ev in events:
            text = str(ev.get("text") or ev.get("prompt") or "").strip()
            if not text:
                raise ValueError("Event 'text' is required")
            req_id = ev.get("request_id")
            run, created = self.engine.submit_with_created(
                text,
                request_id=req_id,
                trigger_type="event",
                metadata=ev.get("metadata") or {"source": ev.get("source", "webhook")},
            )
            dedup = bool(req_id) and not created
            if run.status in ("queued", "running"):
                self._enqueue_on_loop(run.run_id)
            self.bus.publish("run_updated", {"run": serialize_run(run)})
            self.bus.publish("metrics_updated", self.get_metrics())
            results.append({"run": serialize_run(run), "deduplicated": dedup})
        return results

    def submit_chat(
        self,
        text: str,
        *,
        request_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if not text.strip():
            raise ValueError("'text' is required")
        run = self.engine.submit(
            text.strip(),
            request_id=request_id,
            trigger_type="chat",
            metadata=metadata or {"source": "console"},
        )
        if run.status in ("queued", "running"):
            self._enqueue_on_loop(run.run_id)
        self.bus.publish("run_updated", {"run": serialize_run(run)})
        self.bus.publish("metrics_updated", self.get_metrics())
        return {"run": serialize_run(run)}

    def takeover_run(
        self, run_id: str, text: str, *, operator: str = "anonymous"
    ) -> dict[str, Any]:
        if not text.strip():
            raise ValueError("'text' is required")
        run = self.engine.submit(text.strip(), run_id=run_id)
        self.store.append_entry(
            run_id,
            "operator_audit",
            {"action": "takeover", "operator": operator},
        )
        self._enqueue_on_loop(run.run_id)
        self.bus.publish("run_updated", {"run": serialize_run(run)})
        self.bus.publish("metrics_updated", self.get_metrics())
        return {"run": serialize_run(run)}

    def deliver_signal(
        self,
        run_id: str,
        signal_key: str,
        payload: dict[str, Any] | None = None,
        *,
        operator: str = "anonymous",
    ) -> dict[str, Any]:
        data = dict(payload or {})
        data.setdefault("operator", operator)
        outcome = self.engine.signal(run_id, signal_key, data)
        if outcome == "delivered":
            self._enqueue_on_loop(run_id)
        run = self.store.get_run(run_id)
        if run is not None:
            self.bus.publish("run_updated", {"run": serialize_run(run)})
        self.bus.publish("metrics_updated", self.get_metrics())
        return {
            "outcome": outcome,
            "run": serialize_run(run) if run is not None else None,
        }

    def rollback(
        self,
        run_id: str,
        action_id: int | None = None,
        *,
        operator: str = "anonymous",
    ) -> dict[str, Any]:
        self.store.append_entry(
            run_id,
            "operator_audit",
            {"action": "rollback", "action_id": action_id, "operator": operator},
        )
        res = self._run_coro(rollback_run(self.engine, run_id, action_id=action_id))
        run = self.store.get_run(run_id)
        if run is not None:
            self.bus.publish("run_updated", {"run": serialize_run(run)})
        self.bus.publish("metrics_updated", self.get_metrics())
        return {**res, "run": serialize_run(run) if run is not None else None}

    def resume_all(self) -> dict[str, Any]:
        runs = self.store.list_resumable_runs(now_ts=time.time())
        enqueued = []
        for run in runs:
            self._enqueue_on_loop(run.run_id)
            enqueued.append(run.run_id)
        return {"enqueued": enqueued}

    def list_runs(
        self, *, status: str | None = None, trigger_type: str | None = None
    ) -> list[dict[str, Any]]:
        runs = self.store.list_runs(status=status, trigger_type=trigger_type)  # type: ignore[arg-type]
        return [serialize_run(r) for r in runs]

    def get_run_detail(self, run_id: str) -> dict[str, Any] | None:
        run = self.store.get_run(run_id)
        if run is None:
            return None
        entries = [
            {
                "seq": e.seq,
                "run_id": e.run_id,
                "kind": e.kind,
                "content": e.content,
                "created_at": e.created_at,
            }
            for e in self.store.list_entries(run_id)
        ]
        actions = self.store.list_actions(run_id, desc=False)
        return {
            "run": serialize_run(run),
            "entries": entries,
            "actions": actions,
        }

    def get_metrics(self) -> dict[str, Any]:
        metrics = self.store.get_metrics()
        metrics["active_workers"] = self.pool.active_workers
        metrics["mode"] = self.mode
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
            "mode": self.mode,
            "model": getattr(self.llm, "model", "unknown"),
            "active_workers": self.pool.active_workers,
        }

    def get_run_trace(self, run_id: str) -> dict[str, Any] | None:
        run = self.store.get_run(run_id)
        if run is None:
            return None
        trace_id = str(run.metadata.get("trace_id") or run.run_id)
        spans = self.store.list_spans_by_trace(trace_id)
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
