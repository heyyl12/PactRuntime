# PactRuntime

English | [简体中文](README.zh-CN.md)

PactRuntime is a durable execution runtime and governance layer for action-oriented LLM agents. It separates a minimal microkernel (`PactEngine`) from external business capabilities (connected via stdio MCP) and enforces policy gating, pre-execution dry-run approvals, idempotency, reverse Saga compensation, and loop circuit-breaking outside the model prompt.

## Architecture Overview

```text
  Inbound Event Queue (Webhook / Batch)          Interactive Console / Takeover
  POST /api/events -> EventWorkerPool            POST /api/chat & /api/runs/{id}/takeover
                 |                                              |
                 +----------------------+-----------------------+
                                        v
         +--------------------------------------------------------------+
         |            PactEngine Microkernel (pact/runtime/)            |
         |  - Commit-Before-Execute (intents persisted before execution)|
         |  - Non-blocking Park / Signal suspension and crash recovery  |
         |  - Explicit replay semantics: safe / idempotent / once       |
         +--------------+-------------------------------+---------------+
                        | 3 orthogonal hooks            | SQLite WAL store
                        v                               v
         +------------------------------+  +----------------------------+
         |  Governance Extensions       |  | SqliteStore (store.py)     |
         |  - PolicyExtension           |  | - runs                     |
         |  - SagaExtension             |  | - entries (append-only)    |
         |  - BreakerExtension          |  | - action_ledger            |
         |  - KnowledgeExtension        |  | - signals                  |
         +--------------+---------------+  | - spans (execution traces) |
                        |                  +----------------------------+
                        | stdio JSON-RPC 2.0
                        v
         +--------------------------------------------------------------+
         |          External Business Tools (MCP Servers)               |
         |  - Declarative policy.yaml + domain skills & knowledge base  |
         +--------------------------------------------------------------+
```

### Design Principles

1. **Microkernel + Orthogonal Hooks**: The core loop exposes only `before_tool`, `after_tool`, `finish_turn`, and `prompt_sections`. Risk control, ledger accounting, circuit breaking, and domain knowledge remain decoupled in pluggable extensions.
2. **Commit-Before-Execute & Durable Approval**: Model intents (`tool_intent`), action records (`action_ledger`), and human approval grants (`approval_granted` entry + ledger `approved` state) are written to SQLite before execution. Restarting after a mid-turn crash resumes without losing approval state or repeating non-idempotent side effects.
3. **Non-blocking Park / Signal**: Long-running approvals and circuit-breaker escalations release worker coroutines and persist a resume key (`signal_key`) and optional deadline rather than holding threads.
4. **Three-Channel Tool Results & Outbound Filtering**: Tools distinguish model-facing text (`output`), programmatic assertions (`structured`), and UI/ledger metadata (`details`). Before building outbound LLM requests, `convert_to_llm()` masks sensitive credentials and PII while keeping the internal audit log intact.
5. **Intentional Non-Goals**: PactRuntime does not ship built-in shell execution, local file editing, multi-agent DAG planners, or automated prompt mutation. Domain tools are connected strictly through MCP and governed by explicit policy files.

## Core Modules

| Module | Responsibility | Source |
| --- | --- | --- |
| **Runtime Microkernel** | Idempotent `request_id` submission, crash recovery, `Park/Signal`, parent-child notification, LLM protocol adapters, outbound redaction | [types.py](pact/runtime/types.py), [store.py](pact/runtime/store.py), [engine.py](pact/runtime/engine.py), [llm.py](pact/runtime/llm.py), [redaction.py](pact/runtime/redaction.py) |
| **Policy Engine** | Declarative YAML/JSON/TOML rules (`L0`-`L3`), numeric `deny_if` bounds, regex `deny_patterns`, `require_prior_reads`, `auto_approve_if`, fail-closed `require_dry_run` | [policy.py](pact/extensions/policy.py), [mock_policy.yaml](pact/plugins/mock_policy.yaml) |
| **Saga & Ledger** | Canonical SHA-256 idempotency deduplication, pre-approval dry-run Diff capture, per-step or full-run reverse compensation | [saga.py](pact/extensions/saga.py) |
| **Circuit Breaker** | Active-segment repeat/error loop detection (resets after user takeover; soft prompt injection followed by hard park/halt) and step, token, and write-count budgets | [breaker.py](pact/extensions/breaker.py) |
| **Domain Knowledge & Skills** | Domain-isolated Markdown SOP skills (`load_skill`) and SQLite FTS5 BM25 retrieval (`search_knowledge`) indexing both ASCII terms and CJK bi-grams | [knowledge.py](pact/extensions/knowledge.py) |
| **Worker Pool & HTTP/SSE Server** | Concurrent event worker pool, SSE live updates, trace endpoint, bearer auth, health probe, and dependency-free web console | [worker.py](pact/server/worker.py), [app.py](pact/server/app.py), [demo_llm.py](pact/server/demo_llm.py), [web/](pact/server/web/index.html) |

## Repository Layout

```text
PactRuntime/
├── pact/
│   ├── __init__.py
│   ├── runtime/
│   │   ├── types.py                # Core dataclasses, ToolResult, Extension protocol
│   │   ├── store.py                # SQLite WAL persistence (runs, entries, ledger, signals, spans)
│   │   ├── llm.py                  # OpenAI-compatible and Anthropic-compatible clients
│   │   ├── redaction.py            # Outbound API key and PII masking
│   │   └── engine.py               # PactEngine execution loop, crash recovery, Park/Signal
│   ├── extensions/
│   │   ├── policy.py               # Policy-as-Code enforcement hook
│   │   ├── saga.py                 # Idempotency ledger, Dry-Run Diff park, Saga rollback
│   │   ├── breaker.py              # Loop detection and execution budget limits
│   │   └── knowledge.py            # Domain-isolated Skill loader and SQLite FTS5 search
│   ├── mcp/
│   │   └── client.py               # Lightweight stdio JSON-RPC 2.0 MCP client and lifecycle check
│   ├── plugins/
│   │   ├── mock_business_mcp.py    # Reference stdio MCP server with fault injection and dry-run
│   │   └── mock_policy.yaml        # Reference policy ruleset
│   └── server/
│       ├── worker.py               # EventBus, EventWorkerPool, RuntimeService
│       ├── app.py                  # ThreadingHTTPServer, SSE stream, CLI entrypoint
│       ├── demo_llm.py             # Deterministic zero-key demonstration driver
│       └── web/                    # Plain HTML/CSS/JS governance console
│           ├── index.html
│           ├── styles.css
│           └── app.js
├── tests/
│   ├── test_core_durable.py
│   ├── test_governance.py
│   ├── test_knowledge_extension.py
│   ├── test_mcp_e2e.py
│   ├── test_production_readiness.py
│   └── test_server_worker.py
├── .dockerignore
├── .env.example
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```

## Quick Start

### 1. Environment Setup

Python 3.11+ is recommended (verified on Python 3.12):

```bash
pip install -r requirements.txt
```

### 2. Local Demo Console (No API Key Required)

Start the runtime with the built-in `DemoScenarioLLM` and the reference SQLite-backed MCP server:

```bash
python -m pact.server.app --demo --port 8780
```

Open `http://127.0.0.1:8780` in a browser to inject sample events (L1 auto-execution, L2 dry-run Diff approval and reverse rollback, L3 policy block), issue human takeover messages, or inspect ledgers.

### 3. Live LLM & Custom MCP Configuration

Copy `.env.example` to `.env`, configure `OPENAI_API_KEY` (or `ANTHROPIC_API_KEY`) and `MODEL`, and mount any stdio MCP configuration and policy YAML:

```bash
python -m pact.server.app --mcp-config path/to/.mcp.json --policy path/to/policy.yaml --concurrency 4
```

### 4. Container Deployment

```bash
docker compose up -d --build
```

The container exposes port `8780`, persists runtime state to `/data/runtime.sqlite`, configures `HEALTHCHECK` against `GET /api/health`, and handles `SIGTERM` for graceful worker drain.

### 5. Run Tests

```bash
python -m pytest -v
```

## Production Controls

- **Execution Tracing**: Every run generates or inherits a `trace_id` across parent/child runs and persists timed `llm`, `tool`, and `rollback` spans to SQLite. Query via `GET /api/runs/{run_id}/trace`.
- **Outbound Redaction**: `PactEngine(..., redact_pii=True)` masks `sk-...` credentials, platform tokens, mobile numbers, ID numbers, and bank card numbers inside `convert_to_llm()` before sending prompts to external model APIs, while preserving short business identifiers and raw internal logs.
- **API Authentication & Operator Attribution**: Setting `PACT_API_TOKEN` enables constant-time `Authorization: Bearer <token>` enforcement on `/api/*` endpoints (with `?token=` supported for SSE clients; `/api/health` remains open for probes). Control actions (`/signal`, `/takeover`, `/rollback`) record the `X-Operator` header in the audit trail.
- **Health Probes & Shutdown**: `GET /api/health` verifies both SQLite responsiveness (`SELECT 1`) and live stdio MCP subprocess health, returning HTTP `200` when healthy or `503` if any dependency fails. `SIGINT` and `SIGTERM` trigger graceful HTTP and worker pool shutdown.
