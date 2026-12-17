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
                        | 正交生命周期钩子              | SQLite WAL 持久化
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

1. **微内核与正交钩子**。引擎负责持久化、调度与工具执行。策略、补偿、熔断、域知识、意图识别、上下文压缩与记忆通过独立扩展挂载。
2. **先落盘后执行与审批态持久化**：模型输出意图（`tool_intent`）、写操作台账（`action_ledger`）以及审批通过状态（`approval_granted` 事件与账本 `approved` 状态）均先写入 SQLite 再推进执行。即使进程在审批后、工具执行前意外终止，重启恢复也不会丢失已批状态或触发重复副作用。
3. **非阻塞挂起原语（Park / Signal）**：等待人工审批或触发熔断接管时，协程立刻释放并持久化恢复键（`signal_key`）及超时时间，由外部信号驱动续跑，支持早到信号缓存与幂等信号去重。
4. **三通道返回与外发脱敏**：工具返回结构区分模型可见文本（`output`）、结构化校验数据（`structured`）与台账/Diff 详情（`details`）。上下文投影函数 `convert_to_llm()` 在发送给外部模型前自动脱敏密钥与个人敏感字段，同时在本地保留完整审计日志。
5. **明确的边界（Non-Goals）**：内核不内置本地文件编辑、Shell 命令执行、复杂多智能体 DAG 编排器或黑盒自修改提示词逻辑。各类业务能力均通过标准 MCP 接入并受策略文件约束。

## 核心模块

| 模块 | 核心职责 | 源码路径 |
| --- | --- | --- |
| **微内核与存储** | `request_id` 幂等提交、崩溃恢复、`Park/Signal` 调度、父子任务信号回传、OpenAI/Anthropic 双协议客户端、出站脱敏 | [types.py](pact/runtime/types.py)、[store.py](pact/runtime/store.py)、[engine.py](pact/runtime/engine.py)、[llm.py](pact/runtime/llm.py)、[redaction.py](pact/runtime/redaction.py) |
| **策略门禁扩展** | YAML/JSON/TOML 声明式规则（`L0`-`L3` 分级、`deny_if` 阈值、`deny_patterns` 正则、`require_prior_reads` 先查后改、`auto_approve_if` 动态降级、`require_dry_run` 强制预演） | [policy.py](pact/extensions/policy.py)、[mock/policy.yaml](pact/plugins/mock/policy.yaml) |
| **Saga 与账本扩展** | 规范化 SHA-256 幂等键去重、审批前自动 `dry_run` Diff 预览、单步及整单逆序补偿调用 | [saga.py](pact/extensions/saga.py) |
| **熔断与预算扩展** | 按当前交互段统计重复调用及连续报错（人工接管后重置分段；首次注入纠偏提示，二次触发硬挂起或终止），强限制步数、Token 与写操作次数上限 | [breaker.py](pact/extensions/breaker.py) |
| **域知识与 SOP 扩展** | 按业务域隔离加载 Markdown SOP（`load_skill`），基于 SQLite FTS5 BM25 索引中英文混合分词检索制度文档（`search_knowledge`） | [knowledge.py](pact/extensions/knowledge.py) |
| **Worker 与控制台服务** | 并发事件 Worker 池、SSE 实时推送、Trace 查询接口、Token 鉴权、健康探针与零前端构建依赖的治理控制台 | [worker.py](pact/server/worker.py)、[app.py](pact/server/app.py)、[demo_llm.py](pact/server/demo_llm.py)、[web/](pact/server/web/index.html) |

## 扩展钩子

内核不感知业务：所有横切能力都是 `Extension`（见 [types.py](pact/runtime/types.py)）。下面的钩子都是可选的、在原有四个钩子之上增量提供；`BaseExtension` 提供默认空实现，引擎动态查找钩子，因此只实现旧钩子的扩展仍可工作。

| 钩子 | 触发时机 | 用途 |
| --- | --- | --- |
| `tool_allowed(ctx, tool)` | 生成模型工具列表及实际执行前，含恢复执行 | 同步、无副作用。所有已注册的过滤器都返回 `True` 才可用。仍需通过 `before_tool` 和写入检查。 |
| `on_input(ctx, text, source)` | 用户输入首次进入执行前 | 意图路由：`InputContinue(intent=...)`、`InputTransform(text=..., intent=...)`（改写模型看到的内容；原 user entry 仍保留在审计记录中，改写文本存入 `input_decision` entry）或 `InputHandle(response=..., status=...)`（不调用模型直接作答并结束；回复/状态存入决策，快速路径被中断后重启可恢复）。决策会落盘为 `input_decision` entry；已有模型输出的输入不会在重启后被重新路由；同一任务有多条待处理输入时仅路由最新一条，较早的标记为 `superseded` 并从模型上下文排除；输入钩子抛异常时按 fail-closed 处理（run 置 failed）。 |
| `context(ctx, messages)` | 每次 LLM 调用前 | 非破坏式上下文裁剪/注入（窗口、摘要、改写），跨扩展链式执行；不会修改持久化 `entries`。每个钩子拿到隔离副本，原地修改后抛错不会污染上一份有效投影。出站脱敏在所有钩子之后统一执行。 |
| `memory_recall(ctx)` | 每次 LLM 调用前 | 返回记忆片段，注入为明确标记的 `<memory_context>` user-role 数据消息（传输时脱敏），不再进入系统提示，避免不可信召回文本获得指令优先级；存储在扩展自己手里。 |
| `memory_commit(ctx, turn_info)` | 每个轮次边界 | 轮次完成时调用，审批挂起时也调用（含已完成部分的工具结果）；恢复挂起轮次不会重复提交。让扩展自行持久化记忆（SQLite、文件或外部服务）。 |

观测类钩子（`context`、`memory_recall`、`memory_commit`）抛异常时发出 `extension_error` 事件并跳过。钩子命名对齐 Pi 的 `input` / `context` 扩展事件，记忆存储由扩展自行负责。

### 选择服务扩展

省略 `extensions` 时保留默认组合，业务域存在技能或知识目录时自动挂载 `knowledge`。显式列表完全替换默认组合。单人模式的 `[]` 会关闭全部扩展，适合隔离测试。接入业务写工具时请保留所需的策略、审批、账本和熔断能力。

```bash
python -m pact.server.app --demo --extensions policy intent context saga breaker
```

Python 可混用内置名称与已创建的扩展实例。内置名称包括 `memory`、`policy`、`intent`、`context`、`saga`、`breaker`、`knowledge`、`badcase`。服务负责关闭按名称创建的资源，外部传入的实例由调用方管理。

```python
from pact.extensions.context import ContextExtension
from pact.server.worker import RuntimeService

service = RuntimeService(demo_mode=True, extensions=[
    "policy", "intent", ContextExtension(max_tools=6), "saga", "breaker",
])
```

多人模式必须包含内置名称 `policy`，服务将它绑定到当前工作区并放在首位。缺少策略、用同名实例替换策略或传入独立的策略和知识扩展实例都会导致配置失败。需要知识扩展时使用名称 `knowledge`。组合在创建服务时确定，修改后重启。进程内自定义 Python 扩展须受信任。

静态禁用工具通过现有 `tool_allowed` 同时约束展示和执行。可选的 `tool_dependencies` 字典向工具选择器提示前置工具，例如 `{"apply": ("inspect",)}`，只影响候选顺序。写前读取由策略单独校验。见[组合测试](tests/test_extension_composition.py)和[多人测试](tests/test_workspace.py)。

### 参数校验、写前证据和物流纠偏

工具注册时检查 JSON Schema Draft 2020-12 并保存校验器。MCP 工具必须提供对象形式的 `inputSchema`，无参数工具也应声明。参数错误在 `before_tool` 之前返回给模型。校验依赖缺失会导致启动失败。运行时禁止为解析引用访问远端。

内置业务的 `policy` 使用结构化读取结果校验写入目标。旧版 `require_prior_reads` 名称列表仍可用，只校验是否成功读取。需要核对对象时请使用映射，见[物流策略](pact/plugins/sl_express/policy.yaml)。

```yaml
require_prior_reads:
  mcp__sl_express__get_order: {trading_order_no: trading_order_no}
  mcp__sl_express__query_trading:
    trading_order_no: trading_order_no
    order_id: mcp__sl_express__get_order.order_id
```

左侧为读取结果字段，右侧为写入参数或前面已匹配的读取结果字段。按配置顺序关联，实际查询可乱序。同一条查询结果须满足该工具的全部条件。`tasks.task_id: task_ids` 要求列表覆盖每个待改派的任务。只使用当前运行内按调用编号配对的只读记录，允许跨输入复用。相同查询以最近一次为准，回滚或对账后须重查。审批恢复时重新核对权限与证据。外部适配器须提供相应的 `structuredContent` 字段，缺失时拒绝写入。证据能证明曾查过该对象，实时余额和并发变更仍由业务后端校验。

物流场景可显式启用 [order_status](pact/plugins/sl_express/order_status.py)，默认关闭。以下命令保留默认业务扩展。

```bash
python -m pact.server.app --scenario sl_express --extensions policy intent context saga breaker memory knowledge badcase order_status
```

对于“查询订单 10003 的订单状态”或“查询订单 10003 的运单状态”这类明确的单订单问题，选错接口或查错单号时，`finish_turn` 最多为这次输入追加一条核对提醒。它不替模型调用工具，也不决定写入权限。复合任务和不明确的输入不触发。关闭提醒不影响 `policy` 的强制检查。见[离线对照实验](evals/README.md#工具误选和错单写入)。

### 在控制台试用三个扩展

```bash
python -m pact.server.app --demo --memory-scope personal --context-chars 32000
```

在控制台分别新建聊天，或把下列文本作为 `POST /api/chat` 的 `text`。演示模型按固定脚本执行，可验证工具、审批与记忆读写。验证模型是否遵循记忆偏好需要配置真实模型。

| 输入 | 预期结果 |
| --- | --- |
| `/read 查询 res-1 的余额` | 模型只获得只读工具，账本没有新增写入。时间线显示 `read_only`。 |
| `/remember language 请用中文回答` | 本地保存工作区偏好，不调用模型。 |
| `/memory` | 列出可召回的键值。后续普通聊天会在用户角色的 `<memory_context>` 中收到这些参考数据。 |
| `/forget language` | 后续请求停止召回该键。原始输入和本地回复仍留在审计记录里。 |

- [意图扩展](pact/extensions/intent.py) 默认启用。中英文规则区分 `query`、`mutation`、`unknown`。自然语言识别可能误判，需要确定只读时使用 `/read`。查询仅允许声明为 `safe`、L0 且没有预演或补偿能力的工具。策略将工具判为写入时还会再次拦截。重启沿用持久化决策，新输入重新判断。正确性依赖工具声明与策略。
- [上下文扩展](pact/extensions/context.py) 默认按序列化消息的 32,000 字符软预算压缩，最小 512。按完整的助手与工具结果批次提取旧记录片段，保留用户约束、控制消息、最新批次的调用参数和对应结果，过长结果保留首尾。原始审计和恢复流程读取完整记录。SSE 事件 `context_compacted` 报告前后字符数与是否仍超限。字符预算不含系统提示和工具定义，不能保证符合模型的 token 窗口。
- [记忆](pact/extensions/memory.py) 默认关闭。使用 `--memory-scope personal` 开启，默认共享 800 字符的召回预算，`--memory-chars 0` 暂停模型召回。只有聊天可以读写记忆。多人模式按工作区、账号、业务场景和记忆作用域隔离。

这些默认值属于 `RuntimeService`。直接使用 `PactEngine` 时显式挂载扩展。自建评测沿用原有三组配置，τ-bench 也独立运行。扩展回归可执行 `python -m pytest -q tests/test_agent_extensions.py`。

### 会话与长期记忆

在控制台填写相同的会话 ID，或对两次 `POST /api/chat` 都传入顶层字段 `"session_id": "weekly-42"`。每次创建独立任务，重试同一请求才复用 `request_id`。同一会话最多带入 24 小时内已完成任务的最近三条用户需求，每条最多 160 字。模型回答、工具结果、审批、记忆命令均不转入下一次任务。省略 ID 时独立运行，长期偏好仍可跨会话召回。

| 操作 | 用法 |
| --- | --- |
| 临时偏好 | `/remember city@7d 杭州` 保存 7 天。省略天数长期保留，再次写同一个键会替换原值。 |
| 查看与遗忘 | `/memory` 列出条目，`/memory city` 查看来源和有效期，`/forget city` 清除值并防止旧命令重放。 |
| 预览经验 | 在本人完成的聊天上通过 `POST /api/runs/{run_id}/feedback` 提交 `{"outcome":"passed"}`，然后发送 `/learn 对账 run_...`。需要启用 `badcase` 来接收业务反馈。 |
| 确认经验 | 检查预览中的工具顺序，24 小时内另开聊天发送预览给出的 `/confirm 预览任务ID`。确认后的经验有效期 30 天，只记录工具名，不复制参数、结果或模型回答。 |

同一范围共用 12 个键，单值最多 200 字。会话需求优先，长期条目按中英文关键词匹配排序，键的权重高于值，同分时较新者优先。偏好可以作为通用参考，经验仅在关键词命中时召回。预算不足时跳过放不下的条目。多业务部署请使用不同的作用域，尤其是原地更换 MCP 配置内容时。

多人模式下，普通聊天和个人偏好要求本人有 `submit`。发布业务结果和使用经验还要求 `outcome`，只授予可信账号。确认和召回均复核来源、最新反馈、工具与资源权限。改判、权限收紧或回滚可使经验停用，停用条目可用 `/forget` 清理。记忆没有授权效力，不能替代本次操作的前置读取和审批。过期和遗忘影响后续召回，原始审计记录和已发送内容仍保留。请勿输入敏感数据。

运行 `python -m evals.memory_bench` 可复现[跨会话评测](evals/README.md#跨会话记忆)。

### 多人工作区

一个服务实例对应一个工作区和一套业务数据。使用[示例授权文件](examples/access.yaml)，给两个账号分别设置独立的 `PACT_ALICE_TOKEN`、`PACT_BOB_TOKEN` 环境变量。使用随机生成的令牌，每个至少 24 个可打印 ASCII 字符且不含空格。配置文件里只放变量名。

```bash
python -m pact.server.app --demo --access-file examples/access.yaml --db .pact/team/runtime.sqlite --memory-scope preferences --memory-chars 800
```

在两个浏览器标签页分别输入 Alice、Bob 的令牌。用 Alice 提交 `Apply high-value adjustment +200 to res-2`，Bob 在“待我审批”查看变更并批准。Alice 可在执行完成后回滚。控制台仅在页面内存中保存令牌，登录后每 5 秒刷新。

| 权限 | 范围 |
|---|---|
| `submit` | 提交聊天和事件、接管和恢复自己的任务。请求去重按账号和触发类型隔离。 |
| `approve` | 通过 `GET /api/approvals` 获取其他申请人的授权操作及预览。向对应任务的 `/signal` 提交当前 `signal_key` 和 `payload.approved` 布尔值。申请人和审批人都需有该资源的授权。 |
| `rollback` | 补偿自己已结束任务中仍有资源权限的操作。实际补偿参数来自账本。 |
| `outcome` | 可信业务账号回传自己发起任务的业务结果。 |
| `badcase` | 查询、复核、导出本人任务的异常记录，不授予查看其他成员数据的权限。 |

工具名需在账号的 `tools` 中显式列出。`{}` 允许该工具全部资源，`{resource_id: [res-2]}` 限定顶层参数，批量请求的所有 ID 都须匹配。数值与字符串 ID 分开匹配。业务策略仍会检查写前读取、金额阈值与审批。启用技能和知识查询时也要分别授权 `load_skill`、`search_knowledge`。例如 `load_skill: {skill_name: [expense_approval_sop]}` 只允许按名称读取指定技能。需要全目录搜索时才授予 `load_skill: {}`。工具较多时可授予 `search_tools: {}`。

服务启动时读取 `--access-file` 或 `PACT_ACCESS_FILE`。多人模式仅接受个人 Bearer 请求头，忽略客户端声明的身份。列表、详情、Trace、账本、指标和 SSE 更新按本人过滤，审批人只得到待审操作。权限变更和令牌轮换需重启。不要把旧账号名分配给另一个人。个人库与工作区库分开存放，每个工作区使用独立目录及业务后端。已有个人记录不会自动归属到团队账号。

该模式适用于受信任的服务进程与插件。授权匹配工具参数，业务系统仍需校验真实资源归属、关联关系与返回字段。直接使用 Python 引擎需自行接入可信身份。跨网络部署请在 HTTPS 入口后运行服务。省略授权文件时保留原来的单人模式。可运行 `python -m pytest -q tests/test_workspace.py` 验证。

### 真实业务反馈

[badcase 组件](pact/extensions/badcase.py)随服务默认启用，显式选择 `--extensions` 时需包含 `badcase`。它按需读取已落盘的轨迹、账本和请求统计，不注册引擎 Hook。任务完成后，提交人可向 `POST /api/runs/{run_id}/feedback` 发送 `{"rating":"negative"}`。可信业务方可回传 `{"outcome":"failed"}`。多人模式只接受任务所属账号及其对应权限，审批人无额外访问权。示例授权文件未默认授予新增权限。

用 `GET /api/badcases` 查看异常，用 `GET /api/badcases/export` 导出已确认样本。详见[业务回流与隔离回放](evals/README.md#业务回流与隔离回放)。

见 [GLM 串行实测记录](evals/reports/glm-team-2026-12-15/report.md)，包含小额退款、预算审批及双账号查询的原始结果。

### 财务与物流控制台

分别启动两个本地服务，访问相应端口。顶部显示当前业务域。“快速填充”可单独查询，“注入 3 类示例事件”会运行小额自动执行、大额审批和超限拦截。演示模式使用固定的示例输入和真实的本地 MCP 子进程。

```bash
python -m pact.server.app --demo --scenario finance_ops --port 8781
python -m pact.server.app --demo --scenario sl_express --port 8782
```

每个业务域使用 `pact/plugins/<业务域>/server.py` 和 `policy.yaml`，并自动加载同目录下的 `skills/` 和 `knowledge/`。原有自定义启动脚本中的旧入口路径需要同步更新。默认运行库分别位于 `.pact/finance_ops/` 和 `.pact/sl_express/`，mock 保持原目录。手动传 `--db` 时应给各业务域指定独立文件。

### 单次请求预算与工具发现

注册表保留所有工具。每轮生成独立的 `ModelView`，沿用 `before_model`、`prompt_sections` 和 `context`，不改变执行权限。工具调用仍经过原有权限、审批和写入检查。

| 控制项 | 默认值 | 行为 |
| --- | ---: | --- |
| `--max-tools` | 12 | 小目录原样传入。超限时按名称和中英文关键词排序，优先保留发现工具、最相关动作和前置读取。 |
| `--schema-bytes` | 8192 | 限制工具列表紧凑 JSON 的 UTF-8 字节数，最多使用输入预算的一半。整个 Schema 放不下时跳过该工具。 |
| `KnowledgeExtension` | 5 / 1 / 1600 | 最多列出 5 项，自动注入最多 1 篇 SOP，正文合计最多 1600 字符。空间不足时缩短目录或省略正文。 |
| `--context-chars` | 32000 | 消息历史软上限。压缩不修改原始审计记录。 |
| `--window-tokens` / `--output-tokens` | 32768 / 4096 | 预留输出后统一计算系统提示、工具、记忆和历史。以紧凑 JSON 的 UTF-8 字节数加协议余量保守估算，实际 token 数由模型供应商决定。 |

模型可调用 `search_tools(query="freeze_budget")`。命中项优先进入下一轮，审批恢复和重启后按日志重建，新用户输入重置。自定义拒绝优先策略需显式允许该只读工具。相关性排序不会授权写入。模型可用 `load_skill(query="预算")` 查询目录，再用 `load_skill(skill_name="expense_approval_sop", offset=0)` 按返回的偏移量翻页。

若压缩后仍无法容纳必要信息，本次任务在请求模型前失败。通过 `GET /api/runs/{id}/trace` 查看 LLM span 的 `system_bytes`、`schema_bytes`、`message_bytes`、`tool_count`、`estimated_input` 与 `input_limit`。此限制独立于 Breaker 的整次任务累计预算。

运行 `python -m evals.context_scale` 对比全量与限额请求。每档生成 10、50、100 或 500 个工具和同样数量的 Skill，验证三条有关键词的查询及一条需要主动发现的查询。该实验使用脚本模型和 8 个工具名额，仅测量选择结果、调用次数和序列化大小。详见 [规模实验](evals/context_scale.py) 和 [回归测试](tests/test_context_scale.py)。

### 模型如何知道任务进度

运行详情页和 `GET /api/runs/{id}` 的 `progress` 共用[账本摘要](pact/progress.py)。每条写操作按当前状态计一次，重复回放不会多算。明细最多 8 条，优先展示待核实、回滚失败和待审批等记录。只附上简短业务引用以及审批、核实标记，不推测剩余步骤。

压缩旧批次或用户继续同一任务时，[上下文扩展](pact/extensions/context.py)会在预算内放入摘要。比如一笔已提交的付款经补偿后，追问时会看到 `rolled_back=1`。摘要按需重建，不写回历史，无需额外模型请求。

- 每次查询都真实执行。同一段内只读工具、参数、返回值均相同且原文仍在窗口内时，后续长结果可简写为对首次结果的引用。写入、报错或新输入会中断复用。
- 内置 MCP 将回滚参数与快照留在结构化数据中。外部 MCP 若提供了文本，需要自行选择公开字段。
- 先按相关性选工具，再按名称稳定排列，发现工具置顶。前缀更容易复用，实际缓存命中取决于模型服务。边界用例见[回归测试](tests/test_context_evidence.py)。

## 目录结构

```text
PactRuntime/
├── pact/
│   ├── __init__.py
│   ├── access.py                   # 工作区身份与资源授权
│   ├── catalog.py                  # 工具筛选与共享分词
│   ├── progress.py                 # 从执行账本提取写操作进度
│   ├── runtime/
│   │   ├── types.py                # 核心数据结构、ToolResult 三通道、Extension 协议
│   │   ├── store.py                # SQLite WAL 存储（runs / entries / action_ledger / signals / spans）
│   │   ├── llm.py                  # OpenAI / Anthropic 兼容协议适配与重试
│   │   ├── redaction.py            # 发送外部模型前的密钥与 PII 脱敏
│   │   └── engine.py               # PactEngine 主循环、崩溃恢复与 Park/Signal 调度
│   ├── extensions/
│   │   ├── intent.py               # 输入意图与只读工具筛选
│   │   ├── context.py              # 保留工具配对的上下文压缩
│   │   ├── memory.py               # 显式工作区记忆
│   │   ├── policy.py               # Policy-as-Code 策略门禁
│   │   ├── saga.py                 # 幂等账本、Dry-Run Diff 挂起与逆序 Saga 回滚
│   │   ├── breaker.py              # 死循环检测与步数/Token/写预算熔断
│   │   └── knowledge.py            # 域隔离 Skill 加载与 SQLite FTS5 中英文检索
│   ├── mcp/
│   │   └── client.py               # stdio JSON-RPC 2.0 MCP 客户端与子进程存活性检测
│   ├── plugins/
│   │   ├── mock/                   # server.py 与 policy.yaml
│   │   ├── finance_ops/            # 财务 MCP、策略、技能与制度
│   │   ├── sl_express/             # 物流 MCP、策略、技能与制度
│   │   ├── stdio.py                # 内置 MCP 共用的传输与结果投影
│   │   └── receipts.py             # SQLite 业务回执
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

## 评测

[内核与自适应实验](evals/RUNTIME.md)单独测量最小循环、SQLite 持久化、中断恢复和 τ-bench 固定轨迹回放。服务端可选 `--adaptive`，根据可信业务结果逐项试用、验证与回退。

[评测运行指南](evals/README.md) 包含 τ-bench 安装、自建评测与 τ-bench 的限速和续跑命令，以及 Agent、模拟用户和失败重试的用量与费用口径。

[长任务评测指南](evals/LONG_TASKS.md) 收录 10 个财务和物流任务。8 个任务分 4～5 次下发指令，另有 2 个任务只给一次指令，由模型自行安排查询、计算和写后复核。默认保留原来的 34 个短任务。

```bash
# 无需 API Key，分别运行短任务、长任务和单例
python -m evals.run_benchmark --mode simulated
python -m evals.run_benchmark --suite long --mode simulated
python -m evals.run_benchmark --suite long --case-id fin_long_04

# 真实模型会计费，按业务域选择任务
python -m evals.run_benchmark --suite long --mode live --domain finance_ops --repeats 3 --concurrency 2
```

用 `--suite all` 合并运行 44 个用例。三个条件 `baseline`、`policy_only`、`full_pact` 校验同一业务域的最终系统提示词一致。脚本模式给三组回放相同动作，用来验证执行逻辑。模型能力需要通过真实模型评测衡量。

- **outcome** 检查业务库状态和任务要求。长任务逐阶段比较快照，后续修正无法掩盖之前的错误。
- **gate** 检查适用的审批、熔断、幂等重放和逆序补偿行为。基线没有这些机制，因此只按业务结果比较其任务完成情况。

报告包含单次通过率、同一用例全部重复均通过的比例 `pass^k`、Wilson 95% 置信区间和逐阶段失败原因。长任务离线结果默认保存在 `evals/reports/latest-long-simulated/`。

## 生产治理能力

- **链路追踪（Trace）**：每次提交自动生成或继承父任务的 `trace_id`，在 SQLite `spans` 表记录每次 `llm`、`tool` 与 `rollback` 调用的耗时、结果状态及 Token 用量，可通过 `GET /api/runs/{run_id}/trace` 查询。
- **出站脱敏（Redaction）**：`PactEngine(..., redact_pii=True)` 在投影消息前自动掩码 `sk-...` 密钥、平台令牌、11 位手机号、18 位身份证号与银行卡号，同时保留短业务编号及本地完整审计日志。
- **单人模式**可配置共享 `PACT_API_TOKEN`。保留旧客户端的查询参数与 `X-Operator` 归因兼容性。多人部署使用上面的独立账号配置。`/api/health` 保留公开探针，多人模式仅返回状态。
- **健康探针与优雅停机**：`GET /api/health` 同步校验 SQLite 连通性（`SELECT 1`）与所有已连接 MCP 子进程存活性，正常返回 `200`，异常返回 `503`；收到 `SIGINT` 或 `SIGTERM` 后自动停止接收新请求并等待工作池排水关闭。
