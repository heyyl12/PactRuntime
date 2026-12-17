"""Core types and extension protocol for PactRuntime."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Literal, Protocol, Union

ReplayPolicy = Literal["safe", "idempotent", "once"]
RiskLevel = Literal["L0", "L1", "L2", "L3"]
RunStatus = Literal[
    "queued",
    "running",
    "parked",
    "completed",
    "failed",
    "halted",
    "rolled_back",
]
TriggerType = Literal["event", "chat"]


@dataclass
class ToolResult:
    """Pi-inspired 3-channel tool result: model text, structured program JSON, UI details."""

    output: str
    structured: Any = None
    details: dict[str, Any] | None = None
    is_error: bool = False


ToolHandler = Callable[[dict[str, Any]], Union[Awaitable[ToolResult], ToolResult]]


@dataclass
class ToolDef:
    """Declarative tool definition registered with the runtime."""

    name: str
    description: str
    input_schema: dict[str, Any]
    handler: ToolHandler
    replay: ReplayPolicy = "safe"
    dry_run_supported: bool = False
    compensate_tool: str | None = None
    risk_hint: RiskLevel = "L0"
    keyed_handler: Callable[[dict[str, Any], str], Awaitable[ToolResult]] | None = None

    @property
    def read_only(self) -> bool:
        return (self.replay == "safe" and self.risk_hint == "L0"
                and not self.dry_run_supported and not self.compensate_tool)


@dataclass
class ToolCall:
    call_id: str
    name: str
    args: dict[str, Any]


@dataclass
class Park:
    """Suspension descriptor: persists run state and releases the coroutine."""

    signal_key: str
    reason: str
    payload: dict[str, Any] = field(default_factory=dict)
    deadline_ts: float | None = None


@dataclass
class Allow:
    pass


@dataclass
class Block:
    reason: str
    details: dict[str, Any] | None = None


@dataclass
class ParkDecision:
    park: Park


@dataclass
class ShortCircuit:
    result: ToolResult


HookDecision = Union[Allow, Block, ParkDecision, ShortCircuit]


@dataclass
class Continue:
    pass


@dataclass
class End:
    reason: str = ""
    status: RunStatus = "completed"


@dataclass
class InjectMessage:
    content: str
    as_user: bool = False


@dataclass
class ParkTurn:
    park: Park


TurnDecision = Union[Continue, End, InjectMessage, ParkTurn]


@dataclass
class InputContinue:
    """Pass the input through unchanged (may attach an intent label)."""

    intent: str | None = None


@dataclass
class InputTransform:
    """Rewrite the user input before the model sees it."""

    text: str
    intent: str | None = None


@dataclass
class InputHandle:
    """Answer the input without invoking the model."""

    response: str
    status: RunStatus = "completed"
    error: str | None = None
    intent: str | None = None
    local_only: bool = False


InputDecision = Union[InputContinue, InputTransform, InputHandle]


@dataclass
class Entry:
    seq: int | None
    run_id: str
    kind: str
    content: dict[str, Any]
    created_at: float


@dataclass
class LLMResponse:
    text: str
    tool_calls: list[ToolCall] = field(default_factory=list)
    input_tokens: int = 0
    output_tokens: int = 0
    stop_reason: str = "end_turn"


@dataclass
class RunRecord:
    run_id: str
    request_id: str | None
    trigger_type: TriggerType
    status: RunStatus
    parent_run_id: str | None = None
    notify_signal: str | None = None
    model: str | None = None
    step_count: int = 0
    input_tokens: int = 0
    output_tokens: int = 0
    write_count: int = 0
    parked_signal_key: str | None = None
    parked_deadline_ts: float | None = None
    parked_payload: dict[str, Any] | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    error: str | None = None
    created_at: float = 0.0
    updated_at: float = 0.0


@dataclass
class TurnInfo:
    step: int
    response: LLMResponse
    tool_results: list[tuple[ToolCall, ToolResult]] = field(default_factory=list)


@dataclass
class ToolExecution:
    """Per-attempt plan. Policy runs before budget checks and ledger reservation."""
    risk: RiskLevel = "L0"
    action: str = "allow"
    idempotency_fields: list[str] | None = None
    idempotency_scope: str | None = None
    require_dry_run: bool = False
    action_id: int | None = None
    mutation: bool = False
    approval: Park | None = None


@dataclass
class ModelView:
    """Disposable request data. Never used to grant permission to invoke a tool."""
    tools: list[dict[str, Any]] = field(default_factory=list)
    system: str = ""
    input_limit: int | None = None
    has_memory: bool = False
    history_budget: int | None = None
    history_chars: int = 0
    read_chars: int = 0
    before_compaction: int | None = None
    history_compacted: bool = False


@dataclass
class RunContext:
    run: RunRecord
    entries: list[Entry]
    store: Any
    engine: Any
    state: dict[str, Any] = field(default_factory=dict)
    execution: ToolExecution = field(default_factory=ToolExecution)
    view: ModelView = field(default_factory=ModelView)

    @property
    def query(self) -> str:
        for entry in reversed(self.entries):
            if entry.kind in ("input_decision", "user"):
                return str(entry.content.get("text", ""))
        return ""

    @property
    def intent(self) -> str | None:
        """Latest durable routing decision, including after a worker restart."""
        for entry in reversed(self.entries):
            if entry.kind == "input_decision":
                return entry.content.get("intent")
            if entry.kind == "user":
                break
        return None

    def refresh(self) -> None:
        after = self.entries[-1].seq if self.entries else 0
        self.entries.extend(self.store.list_entries(self.run.run_id, after=after or 0))


class Extension(Protocol):
    """Minimal orthogonal extension protocol (Pi-inspired hooks)."""

    name: str
    tools: list[ToolDef]

    def prompt_sections(self, ctx: RunContext) -> list[str]: ...

    async def on_input(
        self, ctx: RunContext, text: str, source: str
    ) -> InputDecision: ...

    async def context(
        self, ctx: RunContext, messages: list[dict[str, Any]]
    ) -> list[dict[str, Any]]: ...

    def tool_allowed(self, ctx: RunContext, tool: ToolDef) -> bool: ...

    async def before_tool(self, ctx: RunContext, call: ToolCall) -> HookDecision: ...

    async def after_tool(
        self, ctx: RunContext, call: ToolCall, result: ToolResult
    ) -> None: ...

    async def finish_turn(
        self, ctx: RunContext, turn_info: TurnInfo
    ) -> TurnDecision: ...

    async def memory_recall(self, ctx: RunContext) -> list[str]: ...

    async def memory_commit(
        self, ctx: RunContext, turn_info: TurnInfo
    ) -> None: ...


class BaseExtension:
    """Convenience base class with safe no-op defaults for Extension hooks."""

    name: str = "base"
    tools: list[ToolDef] = []

    def prompt_sections(self, ctx: RunContext) -> list[str]:
        return []

    async def on_input(
        self, ctx: RunContext, text: str, source: str
    ) -> InputDecision:
        return InputContinue()

    async def context(
        self, ctx: RunContext, messages: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        return messages

    async def before_model(self, ctx: RunContext) -> TurnDecision:
        """Check persisted state before requesting another model response."""
        return Continue()

    def tool_allowed(self, ctx: RunContext, tool: ToolDef) -> bool:
        """Pure restriction checked both when advertising and invoking a tool."""
        return True

    def before_write(self, ctx: RunContext, call: ToolCall) -> HookDecision:
        """Check the proposed mutation before reserving a ledger entry."""
        return Allow()

    async def prepare_write(self, ctx: RunContext, call: ToolCall) -> HookDecision:
        """Reserve a write after all checks and optionally supply an approval preview."""
        return Allow()

    async def before_tool(self, ctx: RunContext, call: ToolCall) -> HookDecision:
        return Allow()

    async def after_tool(
        self, ctx: RunContext, call: ToolCall, result: ToolResult
    ) -> None:
        return None

    async def finish_turn(
        self, ctx: RunContext, turn_info: TurnInfo
    ) -> TurnDecision:
        return Continue()

    async def memory_recall(self, ctx: RunContext) -> list[str]:
        return []

    async def memory_commit(
        self, ctx: RunContext, turn_info: TurnInfo
    ) -> None:
        return None
