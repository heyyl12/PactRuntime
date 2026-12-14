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


@dataclass
class ParkTurn:
    park: Park


TurnDecision = Union[Continue, End, InjectMessage, ParkTurn]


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
class RunContext:
    run: RunRecord
    entries: list[Entry]
    store: Any
    engine: Any
    state: dict[str, Any] = field(default_factory=dict)


class Extension(Protocol):
    """Minimal orthogonal extension protocol (Pi-inspired hooks)."""

    name: str
    tools: list[ToolDef]

    def prompt_sections(self, ctx: RunContext) -> list[str]: ...

    async def before_tool(self, ctx: RunContext, call: ToolCall) -> HookDecision: ...

    async def after_tool(
        self, ctx: RunContext, call: ToolCall, result: ToolResult
    ) -> None: ...

    async def finish_turn(
        self, ctx: RunContext, turn_info: TurnInfo
    ) -> TurnDecision: ...


class BaseExtension:
    """Convenience base class with safe no-op defaults for Extension hooks."""

    name: str = "base"
    tools: list[ToolDef] = []

    def prompt_sections(self, ctx: RunContext) -> list[str]:
        return []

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
