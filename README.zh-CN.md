# PactRuntime

[English](README.md) | 简体中文

PactRuntime 是一个面向动作执行型（Action Agent）大模型的持久化运行时与治理层。它将极简微内核（`PactEngine`）与具体业务工具（通过 stdio MCP 接入）解耦，在模型提示词之外以代码和状态机强制约束策略门禁、执行前预演审批、幂等去重、逆序补偿回滚与死循环熔断。

## 系统架构

```text
  入口 1：后台事件队列 (Webhook / 批量触发)       入口 2：控制台交互与人工接管
  POST /api/events -> EventWorkerPool            POST /api/chat & /api/runs/{id}/takeover
                 |                                              |
                 +----------------------+-----------------------+
                                        v
         +--------------------------------------------------------------+
         |            PactEngine 微内核 (pact/runtime/)                 |
         |  - Commit-Before-Execute（所有意图与结果先落盘再执行）       |
         |  - 非阻塞 Park / Signal 挂起唤醒与崩溃恢复                    |
         |  - 显式 replay 语义：safe / idempotent / once                |
         +--------------+-------------------------------+---------------+
                        | 3 个正交生命周期钩子          | SQLite WAL 持久化
                        v                               v
         +------------------------------+  +----------------------------+
         |  可插拔治理扩展层            |  | SqliteStore (store.py)     |
         |  - PolicyExtension           |  | - runs                     |
         |  - SagaExtension             |  | - entries（追加写入）      |
         |  - BreakerExtension          |  | - action_ledger            |
         |  - KnowledgeExtension        |  | - signals                  |
         +--------------+---------------+  | - spans（链路追踪）        |
                        |                  +----------------------------+
                        | stdio JSON-RPC 2.0
                        v
         +--------------------------------------------------------------+
         |              外部业务工具插件 (MCP Servers)                  |
         |  - 声明式 policy.yaml 规则 + 域隔离 Skill 与制度知识库       |
         +--------------------------------------------------------------+
```

### 设计原则与取舍

1. **微内核与正交钩子**：执行主循环仅保留 `before_tool`、`after_tool`、`finish_turn` 与 `prompt_sections` 四个扩展点。风控校验、幂等账本、预算熔断与知识检索均作为独立 `Extension` 挂载，内核不感知具体业务。
2. **先落盘后执行与审批态持久化**：模型输出意图（`tool_intent`）、写操作台账（`action_ledger`）以及审批通过状态（`approval_granted` 事件与账本 `approved` 状态）均先写入 SQLite 再推进执行。即使进程在审批后、工具执行前意外终止，重启恢复也不会丢失已批状态或触发重复副作用。
3. **非阻塞挂起原语（Park / Signal）**：等待人工审批或触发熔断接管时，协程立刻释放并持久化恢复键（`signal_key`）及超时时间，由外部信号驱动续跑，支持早到信号缓存与幂等信号去重。
4. **三通道返回与外发脱敏**：工具返回结构区分模型可见文本（`output`）、结构化校验数据（`structured`）与台账/Diff 详情（`details`）。上下文投影函数 `convert_to_llm()` 在发送给外部模型前自动脱敏密钥与个人敏感字段，同时在本地保留完整审计日志。
5. **明确的边界（Non-Goals）**：内核不内置本地文件编辑、Shell 命令执行、复杂多智能体 DAG 编排器或黑盒自修改提示词逻辑。各类业务能力均通过标准 MCP 接入并受策略文件约束。

## 核心模块

| 模块 | 核心职责 | 源码路径 |
| --- | --- | --- |
| **微内核与存储** | `request_id` 幂等提交、崩溃恢复、`Park/Signal` 调度、父子任务信号回传、OpenAI/Anthropic 双协议客户端、出站脱敏 | [types.py](pact/runtime/types.py)、[store.py](pact/runtime/store.py)、[engine.py](pact/runtime/engine.py)、[llm.py](pact/runtime/llm.py)、[redaction.py](pact/runtime/redaction.py) |
| **策略门禁扩展** | YAML/JSON/TOML 声明式规则（`L0`-`L3` 分级、`deny_if` 阈值、`deny_patterns` 正则、`require_prior_reads` 先查后改、`auto_approve_if` 动态降级、`require_dry_run` 强制预演） | [policy.py](pact/extensions/policy.py)、[mock_policy.yaml](pact/plugins/mock_policy.yaml) |
| **Saga 与账本扩展** | 规范化 SHA-256 幂等键去重、审批前自动 `dry_run` Diff 预览、单步及整单逆序补偿调用 | [saga.py](pact/extensions/saga.py) |
| **熔断与预算扩展** | 按当前交互段统计重复调用及连续报错（人工接管后重置分段；首次注入纠偏提示，二次触发硬挂起或终止），强限制步数、Token 与写操作次数上限 | [breaker.py](pact/extensions/breaker.py) |
| **域知识与 SOP 扩展** | 按业务域隔离加载 Markdown SOP（`load_skill`），基于 SQLite FTS5 BM25 索引中英文混合分词检索制度文档（`search_knowledge`） | [knowledge.py](pact/extensions/knowledge.py) |
| **Worker 与控制台服务** | 并发事件 Worker 池、SSE 实时推送、Trace 查询接口、Token 鉴权、健康探针与零前端构建依赖的治理控制台 | [worker.py](pact/server/worker.py)、[app.py](pact/server/app.py)、[demo_llm.py](pact/server/demo_llm.py)、[web/](pact/server/web/index.html) |

## 目录结构

```text
PactRuntime/
├── pact/
│   ├── __init__.py
│   ├── runtime/
│   │   ├── types.py                # 核心数据结构、ToolResult 三通道、Extension 协议
│   │   ├── store.py                # SQLite WAL 存储（runs / entries / action_ledger / signals / spans）
│   │   ├── llm.py                  # OpenAI / Anthropic 兼容协议适配与重试
│   │   ├── redaction.py            # 发送外部模型前的密钥与 PII 脱敏
│   │   └── engine.py               # PactEngine 主循环、崩溃恢复与 Park/Signal 调度
│   ├── extensions/
│   │   ├── policy.py               # Policy-as-Code 策略门禁
│   │   ├── saga.py                 # 幂等账本、Dry-Run Diff 挂起与逆序 Saga 回滚
│   │   ├── breaker.py              # 死循环检测与步数/Token/写预算熔断
│   │   └── knowledge.py            # 域隔离 Skill 加载与 SQLite FTS5 中英文检索
│   ├── mcp/
│   │   └── client.py               # stdio JSON-RPC 2.0 MCP 客户端与子进程存活性检测
│   ├── plugins/
│   │   ├── mock_business_mcp.py    # 带故障注入与 dry_run 支持的通用参考 MCP 服务
│   │   └── mock_policy.yaml        # 参考策略配置
│   └── server/
│       ├── worker.py               # EventBus、EventWorkerPool 与 RuntimeService
│       ├── app.py                  # ThreadingHTTPServer、SSE 与 CLI 入口
│       ├── demo_llm.py             # 零 API Key 演示驱动模型
│       └── web/                    # 原生 HTML/CSS/JS 治理控制台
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

## 快速开始

### 1. 安装依赖

建议使用 Python 3.11+ 独立环境（当前在 Python 3.12 下验证）：

```bash
pip install -r requirements.txt
```

### 2. 启动本地演示控制台（无需 API Key）

内置演示驱动 `DemoScenarioLLM` 与基于本地 SQLite 的参考 MCP 服务：

```bash
python -m pact.server.app --demo --port 8780
```

浏览器访问 `http://127.0.0.1:8780`，可在控制台测试 L1 自动执行、L2 预演 Diff 审批与逆序回滚、L3 规则拦截及人工接管续跑。

### 3. 连接真实大模型与自定义 MCP 服务

复制 `.env.example` 为 `.env` 并填入 `OPENAI_API_KEY`（或 `ANTHROPIC_API_KEY`）及 `MODEL`，随后挂载外部 `.mcp.json` 与 `policy.yaml`：

```bash
python -m pact.server.app --mcp-config path/to/.mcp.json --policy path/to/policy.yaml --concurrency 4
```

### 4. 容器化部署

```bash
docker compose up -d --build
```

容器默认暴露 `8780` 端口，将持久化数据库挂载至 `/data/runtime.sqlite`，内置 `GET /api/health` 健康检查并响应 `SIGTERM` 优雅停机。

### 5. 运行测试

```bash
python -m pytest -v
```

## 生产治理能力

- **链路追踪（Trace）**：每次提交自动生成或继承父任务的 `trace_id`，在 SQLite `spans` 表记录每次 `llm`、`tool` 与 `rollback` 调用的耗时、结果状态及 Token 用量，可通过 `GET /api/runs/{run_id}/trace` 查询。
- **出站脱敏（Redaction）**：`PactEngine(..., redact_pii=True)` 在投影消息前自动掩码 `sk-...` 密钥、平台令牌、11 位手机号、18 位身份证号与银行卡号，同时保留短业务编号及本地完整审计日志。
- **接口鉴权与操作归因**：配置环境变量 `PACT_API_TOKEN` 后，除 `/api/health` 外的 `/api/*` 接口均强制执行恒定时间 `Authorization: Bearer <token>` 校验（SSE 接入支持 `?token=`）。`/signal`、`/takeover` 与 `/rollback` 接口记录 `X-Operator` 请求头至审计日志。
- **健康探针与优雅停机**：`GET /api/health` 同步校验 SQLite 连通性（`SELECT 1`）与所有已连接 MCP 子进程存活性，正常返回 `200`，异常返回 `503`；收到 `SIGINT` 或 `SIGTERM` 后自动停止接收新请求并等待工作池排水关闭。
