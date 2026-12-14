"""Minimal standalone stdio JSON-RPC 2.0 MCP client for PactRuntime."""
from __future__ import annotations

import asyncio
import json
import os
import signal
import subprocess
from pathlib import Path
from typing import Any

from pact.runtime.types import ToolDef, ToolResult

MCP_TOOL_TIMEOUT_SECONDS = 30.0
MCP_MAX_MESSAGE_BYTES = 8 * 1024 * 1024


class McpConnection:
    """Manages a single stdio MCP server subprocess and JSON-RPC 2.0 transport."""

    def __init__(
        self,
        server_name: str,
        command: str,
        args: list[str] | None = None,
        env: dict[str, str] | None = None,
    ) -> None:
        self.server_name = server_name
        self.command = command
        self.args = args or []
        self.env = env or {}
        self._process: asyncio.subprocess.Process | None = None
        self._next_id = 1
        self._pending: dict[int, asyncio.Future[Any]] = {}
        self._reader_task: asyncio.Task[None] | None = None
        self._stderr_task: asyncio.Task[None] | None = None
        self._reader_error: Exception | None = None

    async def connect(self) -> None:
        merged_env = {**os.environ, **self.env}
        self._reader_error = None
        self._process = await asyncio.create_subprocess_exec(
            self.command,
            *self.args,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=merged_env,
            start_new_session=os.name != "nt",
            limit=MCP_MAX_MESSAGE_BYTES,
        )
        self._reader_task = asyncio.create_task(self._read_loop())
        self._stderr_task = asyncio.create_task(self._drain_stderr())

    async def _read_loop(self) -> None:
        assert self._process and self._process.stdout
        try:
            while True:
                line = await self._process.stdout.readline()
                if not line:
                    break
                if len(line) > MCP_MAX_MESSAGE_BYTES:
                    raise ValueError(f"MCP message exceeds {MCP_MAX_MESSAGE_BYTES} bytes")
                try:
                    msg = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if not isinstance(msg, dict):
                    continue
                msg_id = msg.get("id")
                if msg_id is not None and msg_id in self._pending:
                    fut = self._pending.pop(msg_id)
                    if "error" in msg:
                        err = msg["error"]
                        if not fut.done():
                            fut.set_exception(
                                RuntimeError(f"MCP error {err.get('code')}: {err.get('message')}")
                            )
                    elif not fut.done():
                        fut.set_result(msg.get("result"))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._reader_error = RuntimeError(f"MCP reader failed: {exc}")
            self._fail_pending(self._reader_error)
        else:
            self._reader_error = RuntimeError(f"MCP server '{self.server_name}' closed")
            self._fail_pending(self._reader_error)

    async def _drain_stderr(self) -> None:
        assert self._process and self._process.stderr
        try:
            while True:
                chunk = await self._process.stderr.read(65536)
                if not chunk:
                    break
        except asyncio.CancelledError:
            raise
        except Exception:
            pass

    def _fail_pending(self, error: Exception) -> None:
        for fut in list(self._pending.values()):
            if not fut.done():
                fut.set_exception(error)
        self._pending.clear()

    async def _send_request(self, method: str, params: dict[str, Any] | None = None) -> Any:
        if self._reader_error is not None:
            raise RuntimeError(str(self._reader_error))
        assert self._process and self._process.stdin
        req_id = self._next_id
        self._next_id += 1
        msg = json.dumps({"jsonrpc": "2.0", "id": req_id, "method": method, "params": params or {}})
        fut: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        self._pending[req_id] = fut
        try:
            self._process.stdin.write((msg + "\n").encode("utf-8"))
            await self._process.stdin.drain()
            return await fut
        except BaseException:
            self._pending.pop(req_id, None)
            if not fut.done():
                fut.cancel()
            raise

    def _send_notification(self, method: str, params: dict[str, Any] | None = None) -> None:
        if not self._process or not self._process.stdin:
            return
        msg = json.dumps({"jsonrpc": "2.0", "method": method, "params": params or {}})
        self._process.stdin.write((msg + "\n").encode("utf-8"))

    async def initialize(self) -> None:
        await self._send_request(
            "initialize",
            {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "pact-runtime", "version": "0.1.0"},
            },
        )
        self._send_notification("notifications/initialized")

    async def list_tools(self) -> list[dict[str, Any]]:
        result = await self._send_request("tools/list")
        if not result or not isinstance(result.get("tools"), list):
            return []
        return [
            {
                "name": t["name"],
                "description": t.get("description", ""),
                "inputSchema": t.get("inputSchema") or {"type": "object", "properties": {}},
                "annotations": t.get("annotations") or {},
                "x-pact-replay": t.get("x-pact-replay"),
                "x-pact-dry-run": t.get("x-pact-dry-run"),
                "x-pact-compensate-tool": t.get("x-pact-compensate-tool"),
                "x-pact-risk": t.get("x-pact-risk"),
                "serverName": self.server_name,
            }
            for t in result["tools"]
        ]

    async def call_tool(self, name: str, args: dict[str, Any]) -> ToolResult:
        result = await self._send_request("tools/call", {"name": name, "arguments": args})
        if not isinstance(result, dict):
            return ToolResult(output=json.dumps(result, ensure_ascii=False))
        is_error = bool(result.get("isError", False))
        content = result.get("content") or []
        text = "\n".join(
            str(item.get("text", ""))
            for item in content
            if isinstance(item, dict) and item.get("type") == "text"
        )
        structured = result.get("structuredContent")
        details = result.get("_meta")
        if details is None and isinstance(structured, dict) and isinstance(structured.get("_meta"), dict):
            details = structured.get("_meta")
        if not text:
            text = (
                json.dumps(structured, ensure_ascii=False)
                if structured is not None
                else json.dumps(result, ensure_ascii=False)
            )
        return ToolResult(
            output=text,
            structured=structured,
            details=details if isinstance(details, dict) else None,
            is_error=is_error,
        )

    def close(self) -> None:
        if self._reader_task:
            self._reader_task.cancel()
            self._reader_task = None
        if self._stderr_task:
            self._stderr_task.cancel()
            self._stderr_task = None
        if self._process:
            try:
                if getattr(self._process, "stdin", None):
                    self._process.stdin.close()
                if hasattr(self._process, "kill") and self._process.returncode is None:
                    if os.name != "nt":
                        os.killpg(self._process.pid, signal.SIGKILL)
                    else:
                        self._process.kill()
            except ProcessLookupError:
                pass
        self._fail_pending(RuntimeError(f"MCP server '{self.server_name}' closed"))

    async def aclose(self) -> None:
        process = self._process
        tasks = [t for t in (self._reader_task, self._stderr_task) if t is not None]
        self.close()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        if process is not None:
            try:
                await asyncio.wait_for(process.wait(), timeout=5.0)
            except Exception:
                pass
        self._process = None

    def is_alive(self) -> bool:
        """Return True when the underlying MCP stdio subprocess is still running."""
        return self._process is not None and self._process.returncode is None


class McpManager:
    """Manages stdio MCP connections and exposes discovered tools as Pact ToolDefs."""

    def __init__(self) -> None:
        self._connections: dict[str, McpConnection] = {}
        self._tools: list[dict[str, Any]] = []

    def health_status(self) -> dict[str, Any]:
        """Return per-server liveness status across all registered MCP servers."""
        servers = {name: conn.is_alive() for name, conn in self._connections.items()}
        return {"healthy": all(servers.values()), "servers": servers}

    async def connect_server(
        self,
        name: str,
        command: str,
        args: list[str] | None = None,
        env: dict[str, str] | None = None,
        timeout: float = 15.0,
    ) -> list[dict[str, Any]]:
        conn = McpConnection(name, command, args, env)
        try:
            await conn.connect()
            await asyncio.wait_for(conn.initialize(), timeout=timeout)
            server_tools = await asyncio.wait_for(conn.list_tools(), timeout=timeout)
            self._connections[name] = conn
            self._tools.extend(server_tools)
            return server_tools
        except BaseException:
            await conn.aclose()
            raise

    async def load_and_connect(self, config_path: str | Path | None = None) -> None:
        paths = [Path(config_path)] if config_path else [Path.cwd() / ".mcp.json", Path.cwd() / ".pact" / "mcp.json"]
        configs: dict[str, dict[str, Any]] = {}
        for p in paths:
            if not p.exists():
                continue
            raw = json.loads(p.read_text(encoding="utf-8"))
            servers = raw.get("mcpServers", raw)
            for name, cfg in servers.items():
                if isinstance(cfg, dict) and "command" in cfg:
                    configs[name] = cfg
        for name, cfg in configs.items():
            await self.connect_server(name, cfg["command"], cfg.get("args"), cfg.get("env"))

    async def call_tool(self, prefixed_name: str, args: dict[str, Any]) -> ToolResult:
        parts = prefixed_name.split("__")
        if len(parts) < 3 or parts[0] != "mcp":
            raise ValueError(f"Invalid MCP tool name: {prefixed_name}")
        server_name = parts[1]
        tool_name = "__".join(parts[2:])
        conn = self._connections.get(server_name)
        if conn is None:
            return ToolResult(output=f"MCP server '{server_name}' not connected", is_error=True)
        return await asyncio.wait_for(
            conn.call_tool(tool_name, args), timeout=MCP_TOOL_TIMEOUT_SECONDS
        )

    def to_tool_defs(self) -> list[ToolDef]:
        defs: list[ToolDef] = []
        for t in self._tools:
            prefixed = f"mcp__{t['serverName']}__{t['name']}"
            ann = t.get("annotations") or {}
            replay = t.get("x-pact-replay") or ann.get("x-pact-replay") or "safe"
            dry_run = bool(
                t.get("x-pact-dry-run")
                if t.get("x-pact-dry-run") is not None
                else ann.get("x-pact-dry-run", False)
            )
            comp_tool = t.get("x-pact-compensate-tool") or ann.get("x-pact-compensate-tool")
            risk_hint = t.get("x-pact-risk") or ann.get("x-pact-risk") or "L0"

            async def _handler(args: dict[str, Any], _name: str = prefixed) -> ToolResult:
                return await self.call_tool(_name, args)

            defs.append(
                ToolDef(
                    name=prefixed,
                    description=t.get("description") or f"MCP tool {t['name']}",
                    input_schema=t.get("inputSchema") or {"type": "object", "properties": {}},
                    handler=_handler,
                    replay=replay,
                    dry_run_supported=dry_run,
                    compensate_tool=comp_tool,
                    risk_hint=risk_hint,
                )
            )
        return defs

    async def disconnect_all(self) -> None:
        await asyncio.gather(*(conn.aclose() for conn in self._connections.values()), return_exceptions=True)
        self._connections.clear()
        self._tools.clear()
