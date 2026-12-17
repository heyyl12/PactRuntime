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
                        | orthogonal hooks              | SQLite WAL store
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

1. **Microkernel + Orthogonal Hooks**: The core loop exposes only extension hooks — `prompt_sections`, `on_input` (intent/input boundary), `context` (per-request projection), `before_tool`, `after_tool`, `finish_turn`, and `memory_recall`/`memory_commit`. Risk control, ledger accounting, circuit breaking, domain knowledge, intent routing, context shaping, and memory remain decoupled in pluggable extensions.
2. **Commit-Before-Execute & Durable Approval**: Model intents (`tool_intent`), action records (`action_ledger`), and human approval grants (`approval_granted` entry + ledger `approved` state) are written to SQLite before execution. Restarting after a mid-turn crash resumes without losing approval state or repeating non-idempotent side effects.
3. **Non-blocking Park / Signal**: Long-running approvals and circuit-breaker escalations release worker coroutines and persist a resume key (`signal_key`) and optional deadline rather than holding threads.
4. **Three-Channel Tool Results & Outbound Filtering**: Tools distinguish model-facing text (`output`), programmatic assertions (`structured`), and UI/ledger metadata (`details`). Before building outbound LLM requests, `convert_to_llm()` masks sensitive credentials and PII while keeping the internal audit log intact.
5. **Intentional Non-Goals**: PactRuntime does not ship built-in shell execution, local file editing, multi-agent DAG planners, or automated prompt mutation. Domain tools are connected strictly through MCP and governed by explicit policy files.

## Core Modules

| Module | Responsibility | Source |
| --- | --- | --- |
| **Runtime Microkernel** | Idempotent `request_id` submission, crash recovery, `Park/Signal`, parent-child notification, LLM protocol adapters, outbound redaction | [types.py](pact/runtime/types.py), [store.py](pact/runtime/store.py), [engine.py](pact/runtime/engine.py), [llm.py](pact/runtime/llm.py), [redaction.py](pact/runtime/redaction.py) |
| **Policy Engine** | Declarative YAML/JSON/TOML rules (`L0`-`L3`), numeric `deny_if` bounds, regex `deny_patterns`, `require_prior_reads`, `auto_approve_if`, fail-closed `require_dry_run` | [policy.py](pact/extensions/policy.py), [mock/policy.yaml](pact/plugins/mock/policy.yaml) |
| **Saga & Ledger** | Canonical SHA-256 idempotency deduplication, pre-approval dry-run Diff capture, per-step or full-run reverse compensation | [saga.py](pact/extensions/saga.py) |
| **Circuit Breaker** | Active-segment repeat/error loop detection (resets after user takeover; soft prompt injection followed by hard park/halt) and step, token, and write-count budgets | [breaker.py](pact/extensions/breaker.py) |
| **Domain Knowledge & Skills** | Domain-isolated Markdown SOP skills (`load_skill`) and SQLite FTS5 BM25 retrieval (`search_knowledge`) indexing both ASCII terms and CJK bi-grams | [knowledge.py](pact/extensions/knowledge.py) |
| **Worker Pool & HTTP/SSE Server** | Concurrent event worker pool, SSE live updates, trace endpoint, bearer auth, health probe, and dependency-free web console | [worker.py](pact/server/worker.py), [app.py](pact/server/app.py), [demo_llm.py](pact/server/demo_llm.py), [web/](pact/server/web/index.html) |

## Extension Hooks

The kernel stays domain-agnostic: cross-cutting concerns are pluggable `Extension`s ([types.py](pact/runtime/types.py)). The hooks below are optional and additive over the original four; `BaseExtension` provides no-op defaults and the engine looks hooks up dynamically, so existing extensions keep working.

| Hook | Stage | Purpose |
| --- | --- | --- |
| `tool_allowed(ctx, tool)` | Before advertising a tool and before invoking it, including recovery | Pure synchronous filter. All registered filters must return `True`. Policy and write checks still apply. |
| `on_input(ctx, text, source)` | before the first model call for a user input | Intent routing: `InputContinue(intent=...)`, `InputTransform(text=..., intent=...)` (rewrites what the model sees; the original user entry stays in the audit transcript and the rewrite is recorded in the `input_decision` entry), or `InputHandle(response=..., status=...)` (answers without calling the model; the reply/status are stored in the decision so an interrupted fast path is recovered on restart). Decisions are persisted as `input_decision` entries, inputs that already have model output are never re-routed, and when several inputs are pending only the latest is routed while earlier ones are marked `superseded` (excluded from the model context). A failing input hook fails the run closed. |
| `context(ctx, messages)` | before every LLM call | Non-destructive context shaping (window, trim, summarize, inject), chained across extensions; durable `entries` are never modified. Each hook gets an isolated copy, so an in-place mutation followed by an error cannot corrupt the last valid projection. Outbound redaction runs after all hooks. |
| `memory_recall(ctx)` | before every LLM call | Return snippets injected as a clearly marked `<memory_context>` user-role data message (redacted in transit) — never as a system-prompt section, so untrusted recalled text gains no instruction priority. Storage is extension-owned. |
| `memory_commit(ctx, turn_info)` | at each turn boundary | Called when a turn completes and also when an approval park suspends it (with results so far); resuming a parked turn does not re-commit it. Let the extension persist memory however it likes. |

Observation hooks (`context`, `memory_recall`, `memory_commit`) report failures as `extension_error` events and are skipped. Hook names mirror Pi's `input` / `context` extension events; memory persistence stays in extension-owned storage.

### Select service extensions

Omit `extensions` for the default stack, including `knowledge` when the scenario has skills or handbook files. An explicit list replaces that stack. An empty list in personal mode is useful for isolated tests. Keep the governance extensions required by your business tools.

```bash
python -m pact.server.app --demo --extensions policy intent context saga breaker
```

Python accepts built-in names and trusted extension instances in the same list. Built-ins are `memory`, `policy`, `intent`, `context`, `saga`, `breaker` and `knowledge`. The service closes resources it constructs by name. Callers own any instances they supply.

```python
from pact.extensions.context import ContextExtension
from pact.server.worker import RuntimeService

service = RuntimeService(demo_mode=True, extensions=[
    "policy", "intent", ContextExtension(max_tools=6), "saga", "breaker",
])
```

Team mode requires the built-in name `policy`. The service binds it to workspace access and runs it first. Omitting it, substituting a namesake or supplying independent policy or knowledge instances fails configuration. Use the name `knowledge` for team knowledge access. Restart to change the selection. In-process Python extensions are trusted.

The existing `tool_allowed` check restricts both discovery and execution. Optional `tool_dependencies` such as `{"apply": ("inspect",)}` influence ranking only. Policy enforces read prerequisites independently. See the [composition tests](tests/test_extension_composition.py) and [workspace tests](tests/test_workspace.py).

### Tool validation and evidence

The engine checks Draft 2020-12 schemas at registration and reuses the validator before each call. The bundled policies bind writes to structured results of successful reads in the same run. See the [refund and batch examples](pact/plugins/sl_express/policy.yaml). A list under `require_prior_reads` keeps the legacy name check. A mapping binds result fields to write arguments or previously matched result fields. Business services must still enforce current state at commit time.

For the logistics scenario, add `order_status` to an explicit extension list to enable [one reminder per unambiguous order or waybill status query](pact/plugins/sl_express/order_status.py). It is off by default. The policy checks remain independent. Run `python -m evals.evidence_bench` to compare scripted decisions against isolated local MCP databases.

### Try the console extensions

```bash
python -m pact.server.app --demo --memory-scope personal --context-chars 32000
```

Send each example in a new chat or as the `text` field of `POST /api/chat`. The scripted demo exercises tool calls and preference storage. Use a live model to evaluate how it follows preferences.

- [Intent](pact/extensions/intent.py) uses Chinese and English rules for queries, changes and unknown inputs. Rules can misclassify. Use `/read get res-1` for explicit read-only routing. Queries restrict tools to safe L0 reads without preview or compensation capabilities. Policy-promoted writes are also blocked. Recovery reuses the saved decision until the next input. Accurate tool declarations and policy are required.
- [Context](pact/extensions/context.py) uses a soft budget of 32,000 serialized message characters by default, with a minimum of 512. It summarizes older batches with excerpts, pins user and control messages, preserves the latest call IDs and arguments, and abbreviates oversized tool replies. Audit and recovery retain full entries. The SSE event `context_compacted` reports before and after sizes and remaining overflow. Model token limits also depend on system prompts, tool definitions and tokenization.
- [Memory](pact/extensions/memory.py) is opt-in via `--memory-scope`. Chats are scoped by workspace, actor, domain and scope. Set the same optional `session_id` on separate chat requests to carry forward up to three recent user requests for 24 hours. Preferences and confirmed procedures share 12 slots of 200 characters each. Session context takes priority, followed by keyword relevance and recency. `--memory-chars 800` limits recall and zero disables it.
- `/remember city@7d Paris` sets a temporary preference. Omit the suffix for persistent values. `/memory city` shows provenance and expiry. `/forget city` clears the value and keeps a replay marker. Audit entries remain. After a trusted successful outcome, `/learn reconciliation run_...` previews the executed tool names. Confirm the preview with `/confirm <preview_run_id>` within 24 hours. A confirmed path is eligible for 30 days. Recall checks ownership, outcome revision and tool grants. Team procedures require both `submit` and `outcome`. Events cannot access chat memory. Memory conveys no permissions. Run `python -m evals.memory_bench` for the offline comparison.

These defaults belong to `RuntimeService`. Direct `PactEngine` callers select their own extensions. The three benchmark conditions and the separate τ-bench adapter retain their original configurations. Run `python -m pytest -q tests/test_agent_extensions.py` to check the extensions.

### Team workspace

Use a separate database directory and business backend per workspace. Set independent random `PACT_ALICE_TOKEN` and `PACT_BOB_TOKEN` environment variables for the [sample grants](examples/access.yaml). Tokens must have at least 24 printable ASCII characters with no spaces.

```bash
python -m pact.server.app --demo --access-file examples/access.yaml --db .pact/team/runtime.sqlite --memory-scope preferences --memory-chars 800
```

Sign in separately in two tabs. Have Alice submit `Apply high-value adjustment +200 to res-2`. Bob reviews the preview, then Alice can roll back the completed action. Tokens live in page memory. The authenticated console polls every five seconds.

- `submit` allows creating and continuing personal runs. Request IDs are scoped by actor and trigger. Lists, detail, traces, ledger, metrics and SSE updates are personal.
- `approve` exposes only eligible previews via `GET /api/approvals`. Post the current `signal_key` and boolean `payload.approved` to the run's `/signal` endpoint. Both people must have the resource grant. They must be different accounts.
- `rollback` compensates your own finished actions within current resource grants using persisted compensation arguments.
- `submit` also allows rating your finished runs. Grant `outcome` to a trusted submitting account for business verdicts and `badcase` for owner-only review and numeric export. The optional [badcase component](pact/extensions/badcase.py) reads durable evidence on demand. See [feedback and offline replay](evals/README.md#业务回流与隔离回放).
- Explicitly grant tools by name. `{}` allows all resources for that tool. With `{resource_id: [res-2]}`, all supplied IDs must match the top-level argument grant, including batch elements. Existing business policy still applies. Grant `search_tools: {}` for discovery and `search_knowledge: {}` for handbook access. Restrict SOP access with `load_skill: {skill_name: [expense_approval_sop]}` or grant `load_skill: {}` for the full catalog.

Team mode accepts individual Bearer headers only. Restart after changing grants or rotating tokens in the environment referenced by `--access-file` or `PACT_ACCESS_FILE`. Keep account names stable. Existing personal databases cannot be attached as team databases. Trust the server process and plugins, deploy behind HTTPS, and enforce resource ownership and relationships at the business backend. Direct engine use requires its own identity integration. See [workspace tests](tests/test_workspace.py).

See the [serial GLM smoke test](evals/reports/glm-team-2026-12-15/report.md) for the refund, approval and two-account runs.

### Finance and logistics consoles

```bash
python -m pact.server.app --demo --scenario finance_ops --port 8781
python -m pact.server.app --demo --scenario sl_express --port 8782
```

Start each command separately. Use the preset buttons to run a query or inject a batch covering automatic execution, approval and policy denial. The demo runs scripted tasks against local MCP subprocesses. Update external launch scripts to use `pact/plugins/<domain>/server.py` and `policy.yaml`. The service loads adjacent `skills/` and `knowledge/` directories. Finance and logistics use separate default databases under `.pact/<domain>/`. Keep manually specified `--db` paths separate too.

### Per-request context limits

Each turn uses a disposable `ModelView`. Existing hooks rank eligible tools, build the prompt and fit the transcript. Execution still checks tool permissions and policy. Small catalogs pass through intact.

- `--max-tools 12 --schema-bytes 8192` limits complete schemas, including discovery, to at most half the input allowance. If the list exceeds either limit, the model can request `search_tools(query="freeze_budget")`. Matches take priority on the next turn. Recovery uses durable results until a new user input resets the selection. Allow the read-only discovery tool in custom policies. An oversized schema is skipped intact.
- The default skill catalog lists up to five entries and automatically includes at most one SOP with a 1,600-character body budget. Use `load_skill(query="budget")` to search and `load_skill(skill_name="expense_approval_sop", offset=0)` to page through a skill.
- `--window-tokens 32768 --output-tokens 4096` reserves output and estimates total input using compact UTF-8 JSON bytes plus framing overhead. Provider token counts vary. The engine fails before calling the model if required content exceeds the estimate after compaction. Inspect `system_bytes`, `schema_bytes`, `message_bytes`, `tool_count`, `estimated_input` and `input_limit` in LLM trace spans.

Run `python -m evals.context_scale` to compare full and bounded requests for 10, 50, 100 and 500 tools plus as many skills. The [offline probe](evals/context_scale.py) uses eight tool slots and a scripted model to measure selection, request size and discovery overhead. See [regression tests](tests/test_context_scale.py).

### How the model tracks progress

The run detail page and `progress` in `GET /api/runs/{id}` share a [ledger summary](pact/progress.py). Each write counts once by current status, including after replay. Up to eight items show short business references, approval and verification flags. Unresolved actions and failures take priority. The summary makes no predictions about remaining work.

When older batches are compressed or a user continues a run, the [context extension](pact/extensions/context.py) includes the summary within budget. A compensated payment, for example, contributes to `rolled_back` even when its original receipt says it succeeded. The summary is rebuilt on demand without an extra model call or a transcript entry.

- Every read executes. Repeated long replies can reference a visible original with the same tool, arguments and result. Writes, errors and new user inputs reset the comparison.
- Bundled MCP servers keep compensation parameters and snapshots in structured evidence. External servers supplying explicit text choose their own public fields.
- Relevance decides which tools fit. A stable name order with discovery first helps prefix reuse when the selection stays the same. Cache hits depend on the provider. See [regression tests](tests/test_context_evidence.py).

## Repository Layout

```text
PactRuntime/
├── pact/
│   ├── __init__.py
│   ├── access.py                   # Workspace identity and resource grants
│   ├── catalog.py                  # Tool selection and shared tokenization
│   ├── progress.py                 # Current write status from the execution ledger
│   ├── runtime/
│   │   ├── types.py                # Core dataclasses, ToolResult, Extension protocol
│   │   ├── store.py                # SQLite WAL persistence (runs, entries, ledger, signals, spans)
│   │   ├── llm.py                  # OpenAI-compatible and Anthropic-compatible clients
│   │   ├── redaction.py            # Outbound API key and PII masking
│   │   └── engine.py               # PactEngine execution loop, crash recovery, Park/Signal
│   ├── extensions/
│   │   ├── intent.py               # Input classification and read-only tool selection
│   │   ├── context.py              # Batch-aware context compression
│   │   ├── memory.py               # Explicit workspace preferences
│   │   ├── policy.py               # Policy-as-Code enforcement hook
│   │   ├── saga.py                 # Idempotency ledger, Dry-Run Diff park, Saga rollback
│   │   ├── breaker.py              # Loop detection and execution budget limits
│   │   └── knowledge.py            # Domain-isolated Skill loader and SQLite FTS5 search
│   ├── mcp/
│   │   └── client.py               # Lightweight stdio JSON-RPC 2.0 MCP client and lifecycle check
│   ├── plugins/
│   │   ├── mock/                   # server.py and policy.yaml
│   │   ├── finance_ops/            # Finance MCP, policy, skills and handbook
│   │   ├── sl_express/             # Logistics MCP, policy, skills and handbook
│   │   ├── stdio.py                # Shared transport and public result projection
│   │   └── receipts.py             # SQLite business receipts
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

## Evaluation

See [runtime experiments and adaptive feedback](evals/RUNTIME.md) for the minimal loop comparison, SQLite overhead, recovery tests, and offline τ-bench replay. The optional `--adaptive` service flag uses verified outcomes to test one bounded change at a time.

The [evaluation guide](evals/README.md) covers τ-bench setup, pacing, resuming runs, and token and cost accounting for the agent, simulated user and retries.

The default suite retains the original 34 short tasks. The [long suite](evals/LONG_TASKS.md) adds ten finance and logistics workflows. Eight reveal instructions across four or five messages in a single run. Two provide a single goal and require independent planning, calculations and verification.

```bash
# Offline with scripted actions and real local MCP servers
python -m evals.run_benchmark --mode simulated
python -m evals.run_benchmark --suite long --mode simulated
python -m evals.run_benchmark --suite long --case-id fin_long_04

# Live model calls incur charges
python -m evals.run_benchmark --suite long --mode live --domain finance_ops --repeats 3 --concurrency 2
```

Use `--suite all` for all 44 cases. The runner checks the final system prompt hash across `baseline`, `policy_only` and `full_pact` for each domain. Scripted runs replay identical requests to exercise the runtime. Use live runs to measure model performance.

- **Outcome** checks business state and task requirements. Long workflows take snapshots at each phase so later fixes cannot hide earlier mistakes.
- **Gate** measures applicable approvals, circuit breaking, receipt reuse and reverse compensation. Baseline lacks those mechanisms, so compare business outcomes separately.

Reports include single-run success, all-repeats consistency (`pass^k`), Wilson 95% intervals and phase-level failure reasons. Offline long reports default to `evals/reports/latest-long-simulated/`.

## Production Controls

- **Execution Tracing**: Every run generates or inherits a `trace_id` across parent/child runs and persists timed `llm`, `tool`, and `rollback` spans to SQLite. Query via `GET /api/runs/{run_id}/trace`.
- **Outbound Redaction**: `PactEngine(..., redact_pii=True)` masks `sk-...` credentials, platform tokens, mobile numbers, ID numbers, and bank card numbers inside `convert_to_llm()` before sending prompts to external model APIs, while preserving short business identifiers and raw internal logs.
- **Personal mode** supports an optional shared `PACT_API_TOKEN`, legacy query tokens and `X-Operator` attribution. Use the team configuration above for multiple people. The public `/api/health` probe returns status only in team mode.
- **Health Probes & Shutdown**: `GET /api/health` verifies both SQLite responsiveness (`SELECT 1`) and live stdio MCP subprocess health, returning HTTP `200` when healthy or `503` if any dependency fails. `SIGINT` and `SIGTERM` trigger graceful HTTP and worker pool shutdown.
