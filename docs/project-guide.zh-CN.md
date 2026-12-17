# PactRuntime 项目研读手册

[面试讲稿](interview.zh-CN.md) · [中文 README](../README.zh-CN.md) · [评测运行指南](../evals/README.md)

读完这份手册，你应该能画出一笔退款从提交到落账的路径，判断崩溃后能不能重试，并用原始数据解释评测结论。以下用当前仓库的物流示例和本地实验讲解，退款、付款等业务写入均在模拟库中完成。

## 先花 5 分钟建立全局认识

把项目想成三个可以分开检查的部分。模型提出下一步动作，运行时决定动作能否执行并记录过程，业务系统决定实际发生了什么。每次排查先问“这个结论该查哪一边？”

```text
控制台 / 事件提交 / 审批信号
        │  HTTP
        ▼
RuntimeService ── EventWorkerPool ── PactEngine ── 模型客户端
        │                                │
   工作区与身份                   输入 → 模型 → 工具 → 轮末决策
                                         │          │
                     运行时 SQLite ◀──────┘          │ stdio MCP
            runs / entries / action_ledger           ▼
                  signals / spans             业务工具子进程
                                              业务 SQLite
                                          交易、退款、操作回执
```

| 你要回答的问题 | 最有用的证据 | 阅读入口 |
|---|---|---|
| 为什么发了请求但还没拿到结果？ | HTTP 返回的任务号、队列、运行状态 | [app.py](../pact/server/app.py) · [worker.py](../pact/server/worker.py) |
| 模型提议了什么，什么被允许执行？ | `assistant`、`policy_block`、`tool_intent`、`tool_result` | [engine.py](../pact/runtime/engine.py) · [policy.py](../pact/extensions/policy.py) |
| 哪笔写入已获批、已提交或已补偿？ | `action_ledger` 和对应 `call_id` | [store.py](../pact/runtime/store.py) · [saga.py](../pact/extensions/saga.py) |
| 钱究竟退了多少？ | 业务库的交易累计退款、退款记录和操作回执 | [物流工具](../pact/plugins/sl_express/server.py) · [回执实现](../pact/plugins/receipts.py) |
| 下一轮模型能看到哪些证据？ | 由原始记录临时生成的消息、工具和系统提示 | [projection.py](../pact/runtime/projection.py) · [context.py](../pact/extensions/context.py) |
| 任务是否真的做对？ | 业务快照、分阶段断言、官方环境奖励 | [oracle.py](../evals/oracle.py) · [tau_bench.py](../evals/tau_bench.py) |

建议先看 [types.py](../pact/runtime/types.py) 的 `RunRecord`、`ToolDef`、`ToolResult`、`RunContext`。再进入 `PactEngine.step_or_run`，只跟一笔退款。最后读恢复、权限和评测。初次阅读可以跳过 Web 样式和两个模型协议的字段转换。

## 1. 亲手跑一笔退款

以下命令在仓库根目录执行，使用 Python 3.11+。如果当前虚拟环境已有依赖，跳过安装。`--demo` 强制使用脚本模型，业务查询、预演和写入仍通过本地 MCP 完成。示例使用单人模式，开始前确认当前终端没有启用团队配置。

```powershell
python -m pip install -r requirements.txt
$demo = Join-Path $env:TEMP ("pact-interview-" + [guid]::NewGuid())
New-Item -ItemType Directory -Path $demo | Out-Null
Write-Output $demo
python -m pact.server.app --demo --scenario sl_express --db "$demo/runtime.sqlite" --port 8780
```

打开 [本机控制台](http://127.0.0.1:8780)，新建聊天。从预设任务选择 **核实订单 10002 并退还运费 260 元**。演示模型按预设文本匹配，先别改写提示。用新目录启动可避开前一次练习留下的退款记录。演示结束用 Ctrl+C 停止服务。

### 先预测，再对照

| 操作 | 应观察到什么 | 如何解释 |
|---|---|---|
| 发送 260 元任务，先不批准 | `parked`，实际退款仍为 0。预演显示 0 → 260，可退余额 260 → 0 | 预演返回差异，尚未提交退款 |
| 批准，等任务结束 | `completed`，账本 `committed`，写入计数 1，累计退款 260 | 审批允许继续，业务工具返回成功后才记提交 |
| 新建聊天，重复同一个 260 元任务 | 第二个任务也可 `completed`，写入计数 0，原交易仍只退了 260 | 命中同一业务键和参数，复用已提交回执。新任务没有新写入账本行 |
| 对**第一笔**任务执行回滚 | 原动作 `rolled_back`，累计退款回到 0，历史写入计数仍为 1 | 补偿保留了原写入的历史 |
| 另开聊天，分别试 38 元和 1,500 元预设 | 38 元满足小额自动放行规则，1,500 元命中策略拒绝 | 被拒绝的工具调用也能返回给模型，整个对话仍可能正常结束 |

这些现象已用独立临时库和 `RuntimeService` 复现。第二个任务的去重依赖本例生成相同的交易号和原因。如果先回滚再试，原动作已经离开有效去重集合，结果会不同。

### 从界面追到源码

1. **受理请求**。`POST /api/chat` 调用 `RuntimeService.submit_chat`。`submit_with_created` 交给 `SqliteStore.create_or_get_run`，新任务和首条输入在一个事务中创建。HTTP 202 表示已受理。若请求有 `request_id`，重复提交可拿到原任务。`POST /api/events` 也可批量提交。
2. **调度**。`EventWorkerPool.enqueue` 使用进程内集合防止同一任务同时排队或执行。后台 asyncio 工作协程取出 `run_id`，调用 `step_or_run`。启动时从持久化状态找回可续跑任务。进程退出会丢失内存队列，仍可从数据库重建待处理集合。
3. **输入与模型**。引擎先处理挂起信号、待处理输入和上一轮未完成调用，再进入模型循环。`before_model` 能提前停止或调整本轮视图，`_generate` 构造提示并调用模型，保存 `assistant` 的工具调用和累计用量。物流演示模型的预设动作见 [demo_llm.py](../pact/server/demo_llm.py)。
4. **工具准入**。`_execute_call` 校验工具和参数，`_prepare_call` 检查工具资格、执行各扩展的 `before_tool`，对于写操作再走 `before_write` 和 `prepare_write`。策略要求先成功调用 `get_order` 和 `query_trading`。金额超过 1,000 元直接拒绝，不超过 50 元可自动放行，260 元需要审批。见 [物流规则](../pact/plugins/sl_express/policy.yaml)。
5. **预演和挂起**。策略创建审批计划。Saga 根据能力调用 `dry_run`，提取变更前后数据，并为本次操作登记 `parked` 账本行。引擎保存挂起键和载荷后返回，工作协程可以接别的任务。此时不需要维持一条等待人工操作的请求。
6. **批准和续跑**。`POST /api/runs/{id}/signal` 写入信号，再次排队。`resume_parked_run` 用同一个事务消费信号、记录 `approval_granted`、更新相关账本状态并清理挂起信息。拒绝分支追加带错误的工具结果，原调用不会作为待执行写入继续。
7. **执行和收尾**。恢复逻辑找到原来的 `call_id`，重新走执行检查，真正调用前落 `tool_intent`。工具成功后 Saga 保存回执与补偿信息，引擎追加 `tool_result`。下一次模型调用基于结果作答。`finish_turn` 可以选择继续、注入消息、挂起或结束。

在上面的演示里，省略早期查询后，时间线的关键部分如下。注意批准、准备写入和提交成功是三个不同的时间点。

```text
assistant 提出退款 → park → signal → approval_granted
→ tool_intent 退款 → tool_result 退款 → assistant 总结
```

### 用数据库验证自己的解释

在另一个终端进入刚才创建的临时目录（启动命令会打印路径），用 SQLite 客户端打开指定库。也可以在控制台查看任务详情、账本和 Trace。业务库和运行时库不能混着查。

```sql
-- runtime.sqlite
SELECT run_id, status, step_count, write_count, parked_signal_key
FROM runs ORDER BY created_at DESC;

SELECT run_id, seq, kind FROM entries ORDER BY seq;

SELECT run_id, call_id, tool_name, status, comp_tool
FROM action_ledger ORDER BY id;

-- sl_express.sqlite
SELECT trading_order_no, refund, trading_amount
FROM sl_trading_records WHERE trading_order_no = 'TR10002';
```

`runs` 是当前状态，`entries` 是可按序追溯的历史，`action_ledger` 记录治理下的写动作，`signals` 记录外部决定，`spans` 用于定位模型、工具和补偿的耗时。控制台展示的数据来自这些记录。SSE 只负责推送更新，重连后应以持久化状态为准。

## 2. 当面试官问“会不会重复退款”

先问重复发生在哪一层。三个键对应的故障来源不同。

| 层次 | 键和存储位置 | 作用与限制 |
|---|---|---|
| 入口重复投递 | `runs.request_id` 唯一约束 | 返回原任务。多人模式拼入账号和触发类型。调用方应保证同一个编号代表同一份请求 |
| 跨调用的业务重复 | `action_ledger.idempotency_key` 的条件唯一索引 | Saga 对作用域、工具名和指定业务参数做规范化哈希。有效状态包含 `intent / parked / approved / committed / uncertain` |
| 一次调用中断后重发 | `run_id:call_id` 经 MCP 的 `_meta["pact/operationId"]` 传递 | 示例后端把操作回执与业务变更放在本地同一事务中。相同操作号配不同请求会报冲突 |

本例策略选择 `trading_order_no + reason` 作为业务字段。两次调用同键且完整参数相同，已提交回执可以复用。同键但金额不同会得到参数冲突。不同账号不能直接读取另一人的回执。**业务键设计本身决定了哪些请求会被当作同一笔业务。** 真实退款最好由上游提供稳定的退款申请号，尤其要支持同一订单的多次合法部分退款。

### 恢复判断表

打开 [recovery.py](../pact/runtime/recovery.py)，从 `find_unresolved_calls` 往下读。它从最后一条助手消息找出还缺 `tool_result` 的调用，再逐个处理。

| 崩溃时留下的证据 | 恢复决策 |
|---|---|
| 模型已经提出调用，还没有执行意图 | 按原参数重新进入工具检查，有审批要求时仍可能挂起 |
| 账本已有终态结果，时间线缺工具结果 | 从已有回执补齐结果，不再请求下游 |
| 存在 `tool_intent`，历史与当前都标为 `safe`，且没有动作账本行 | 可以重新执行，例如查询 |
| 历史与当前均为 `idempotent`，工具支持带键执行，持久化的操作号匹配 | 可携带同一操作号重试，由下游兑现幂等约定 |
| `once`、工具能力变化或缺少可靠的操作号 | 放弃自动重发，记录结果不确定。有对应待执行账本行时标记 `uncertain` |

**为什么会有不确定状态？** 运行时库与业务库的提交彼此独立。连接中断时，工具可能没有收到请求，也可能已经提交而回包丢失。只靠本地状态无法区分。挂载 Saga 且账本存在 `uncertain` 时会阻止继续推进。外部核实后可通过 `SagaExtension.reconcile` 登记确定结果，这个方法本身不调用外部工具。当前仍需业务方提供核实依据。

### 用真实进程退出复现

```powershell
python -m evals.crash_demo
```

[crash_demo.py](../evals/crash_demo.py) 用 mock 资源调账演示。子进程在 MCP 返回成功后、Saga 落本地成功记录前调用 `os._exit(86)`，随后由新运行时恢复。下表记录了这次实跑的结果。

| 观察值 | 中断后 | 恢复后 |
|---|---|---|
| 运行状态 | running | completed |
| 账本 | intent | committed |
| 已记录审批数 | 1 | 1 |
| 运行时写入计数 | 0 | 1 |
| 业务库资源值 | 700 | 700 |
| 业务库操作数 | 1 | 1 |

**关键证据是业务库操作数保持 1。** 只展示最后的 `completed`，无法说明是否重复执行。这个实验覆盖一种具体崩溃窗口，保证依赖 [下游回执事务](../pact/plugins/receipts.py)。接入任意第三方 API 时，不能直接沿用这个结论。

### 如果第二步失败，第一步怎么办

看 [saga.py](../pact/extensions/saga.py) 的 `_commit`、`before_model` 和 `rollback_run`。写成功时保存补偿工具与参数，例如退款成功后用返回的 `refund_no` 调用 `cancel_refund_record`。补偿按账本逆序执行，失败保留 `rollback_failed`，后续可以重试。缺少补偿工具或参数也会显式失败。

服务默认构造 `SagaExtension()`，可人工发起回滚。自建评测的 `full_pact` 显式开启 `compensate_on_failure=True`，在后续模型调用前检查失败的账本行并尝试补偿。不能把这种配置描述成所有部署下的自动行为。

## 3. 为什么能保持一个小内核

想象明天要加“采购付款”。先确定这项改动属于哪一层，再考虑有没有必要动引擎。

| 需求 | 放在哪里 | 原因 |
|---|---|---|
| 查询订单、退款、冻结预算 | 业务插件的 `server.py` | 参数校验、业务不变量和真实数据归业务系统 |
| 超过多少要审批，改之前要先查什么 | 同目录的 `policy.yaml` | 可审查的业务规则，由策略扩展执行 |
| 给模型解释操作步骤、提供制度条款 | `skills/*.md`、`knowledge/*.md` | 这些材料帮助模型决策，不能赋予执行权限 |
| 判断是否需要审批，维护动作键和补偿关系 | `PolicyExtension`、`SagaExtension` | 可跨业务复用的机制 |
| 暂停、恢复、提交工具意图和保存结果 | `PactEngine`、`SqliteStore` | 换一个业务域也必须保持的执行语义 |

### 沿两条注册路径读

**外部工具**。`RuntimeService._async_start` 选择内置插件或 MCP 配置，通过 `McpManager` 建立 stdio 连接。`to_tool_defs` 把工具模式、风险声明、重放方式和调用函数包装成 `ToolDef`，再交给 `engine.register_tool`。例如 `refund_trading` 在引擎内带有 `mcp__sl_express__` 前缀。检查 [MCP 客户端](../pact/mcp/client.py) 和 [插件目录](../pact/plugins/sl_express/)。

**扩展自带工具**。`register_extension` 会收集扩展方法、工具依赖和扩展自己的工具。`ContextExtension` 提供 `search_tools`，`KnowledgeExtension` 提供 `load_skill` 和 `search_knowledge`。Skill 是 Markdown 操作说明，不会自动变成一个可执行函数。复杂扩展可以拆成 Python 包，向服务传入一个扩展实例即可。仅创建目录不会自动挂载。

### 用执行阶段记住扩展

| 时点 | 要问的问题 | 当前做法 |
|---|---|---|
| 收到输入 | 会不会只在本地处理？ | `on_input` 可转换或直接处理。意图规则和显式记忆命令在这里工作，决定写入 `input_decision` |
| 请求模型前 | 哪些工具允许出现？还剩多少空间？ | `tool_allowed` 筛资格，`before_model` 能调整视图或终止。`prompt_sections` 补提示，`context` 处理历史 |
| 模型提出调用 | 能否执行这个具体动作？ | 重新检查资格，`before_tool` 检查实际参数，写前再过 `before_write`，`prepare_write` 负责预演和占用业务键 |
| 工具返回 | 能确认写入结果吗？ | `after_tool` 可记录动作结果。`ToolResult.output` 进入普通模型历史，`structured` 和 `details` 用于程序处理、审批或补偿 |
| 一轮结束 | 继续、暂停还是结束？ | `finish_turn` 按注册顺序执行，首个非 `Continue` 的决定生效。熔断可先提示再挂起或终止 |

**扩展顺序会影响结果。**比如多人模式会要求服务自身构造并优先挂载策略。直接构造 `PactEngine` 则只得到传入的扩展。`RuntimeService` 的显式扩展列表会替换默认组合。不要把 Web 服务、τ-bench 适配器和自建评测当作同一种运行配置。

## 4. 上下文、记忆和权限各管什么

### 模型每轮看到的是临时视图

在 [projection.py](../pact/runtime/projection.py) 里看 `build_messages`。引擎从完整记录投影对话，按需加入偏好，再让上下文扩展处理副本。模型输入可以变短，恢复仍从原记录取证。三种预算分别解决不同问题。

- **工具**。服务默认最多 12 个工具、8,192 字节的工具模式预算。候选都装得下时直接提供。超限时，[catalog.py](../pact/catalog.py) 根据名称、描述、当前请求和前置工具依赖排序，给发现工具留位置。模型可通过 `search_tools` 找下一轮候选。排名影响展示，权限决定实际能不能执行。
- **Skill 与知识**。默认目录最多 5 项、最多注入 1 份匹配的 Skill，正文预算 1,600 字符。篇幅不足时可分页加载。知识文档按段索引，优先使用 SQLite FTS5。见 [knowledge.py](../pact/extensions/knowledge.py)。
- **历史**。服务默认 32,000 字符软上限，另有请求窗口估算，默认窗口配置 32,768、输出预留 4,096。系统提示、工具定义和消息都会占用空间。估算采用 UTF-8 字节及协议开销，与供应商精确 Token 数有差异。压缩后仍超过硬限制时，模型请求会在本地失败。

[ContextExtension](../pact/extensions/context.py) 将助手工具调用及对应结果作为整体处理，优先移除旧批次，保留用户约束和最新批次，必要时裁剪大结果。相同只读查询仍会执行，符合条件且返回相同才折叠展示。出现新用户输入或写入后，不应沿用旧读结果。

[progress.py](../pact/progress.py) 从账本统计状态，优先放入结果不确定、补偿失败等需要处理的条目，再保留近期动作和有限的业务引用。假设退款已经补偿，但历史里还留着最初的成功回执，下一轮如何知道当前状态？答案在 `action_progress` 和 `ledger_note`。这份摘要反映运行时已知事实，仍不能代替查下游实时状态。

### 离线测一次工具膨胀

```powershell
python -m evals.context_scale
```

[探针](../evals/context_scale.py) 生成同等数量的工具和 Skill，分别测 10、50、100、500。500 档本次实跑如下。受限组专门设置了 8 个工具、4,096 字节模式预算，和服务默认值不同。

| 最大观测值或结果 | 全量展示 | 预算筛选 |
|---|---:|---:|
| 工具数量，含辅助工具 | 502 | 8 |
| 工具模式字节 | 91,900 | 1,659 |
| 系统提示、消息与工具合计序列化字节 | 127,206 | 2,623 |
| 4 个脚本任务完成数 | 4 | 4 |
| 无路由线索时新增的发现调用 | 0 | 1 |

测的是适配器输入大小。脚本探针事先知道目标工具名，因此 4/4 不能外推为真实模型检索成功率，也不能把字节降幅当成账单降幅。

### 三个容易混淆的功能

- [意图识别](../pact/extensions/intent.py) 根据规则判断查询或写入倾向。`/read` 明确指定只读。查询会限制候选工具，策略把看似只读的调用升级为写操作时，写前检查还能拦截。自然语言分类可能误判。
- [记忆](../pact/extensions/memory.py) 默认关闭。设置 `--memory-scope` 后，聊天可以用 `session_id` 延续近期用户需求，用 `/remember` 保存偏好，用 `/learn` 和 `/confirm` 审核有可信成功反馈的工具顺序。召回按工作区、账号、业务和作用域隔离。事件任务不读写聊天记忆。过期和遗忘影响后续召回，历史审计仍保留。详见[会话与长期记忆](../README.zh-CN.md#会话与长期记忆)。
- [权限](../pact/access.py) 由服务端身份、操作权限、工具和资源范围决定。多人模式下申请人与审批人必须不同，审批时双方都要有对应资源权限。审批信号必须匹配当前挂起键。服务拒绝缺少内置策略的团队配置。可信进程内 Python 扩展仍需代码审查。

## 5. 读懂评测，避免把数字讲错

以下固定记录已完成的两个实验。原始报告位于本机 `evals/reports/tau/` 下，默认由 Git 忽略。其他人克隆项目时可按 [评测指南](../evals/README.md) 重跑。真实模型的重新采样不保证相同结果。

### A. 自建评测问的是治理改变了什么

[run_benchmark.py](../evals/run_benchmark.py) 在临时目录里启动业务后端，用独立数据库跑每组。34 个短任务和 10 个长任务，分别运行三组，每题一次。每个业务域校验三组的最终系统提示哈希一致。人工审批由测试脚本按用例预设响应。

| DeepSeek 单轮实跑 | 业务结果正确 | 适用控制通过 | 两者同时满足 |
|---|---:|---:|---:|
| baseline，未挂载这三项治理扩展 | 29/44 | 0/28 | 14/44 |
| policy_only，策略 | 35/44 | 13/28 | 27/44 |
| full_pact，策略 + Saga + 熔断 | 38/44 | 23/28 | 37/44 |

- **先说分母**。44 是全部用例，28 是有控制要求的用例。没有适用控制要求时，综合结果取决于业务结果。因此基线控制通过数为零，综合通过数仍可大于零。
- **再说幅度**。治理组业务结果比基础组净多通过 9 题，差约 20.5 个百分点。这个差值来自单轮、多机制组合。不能拆成 Saga 或熔断单独提升了多少。
- **最后说反例**。`fin_long_04` 在故障后完成六步补偿，任务状态为 `rolled_back`，业务和控制均通过。`sl_long_03` 最终业务状态正确，但第四阶段期望观察两次不同的回执复用，实际为零，控制未通过。仅靠结果行不能断言模型漏发、参数变化或去重逻辑错误，需要进一步取证。

建议按顺序查阅 [长任务定义](../evals/cases/long_tasks.py) → [每阶段与最终评分规则](../evals/oracle.py) → `deepseek-ablations-2026-12-15/custom/results.jsonl`。下面的 PowerShell 命令可以定位这两题。

```powershell
$dir = "evals/reports/tau/deepseek-ablations-2026-12-15/custom"
Get-Content "$dir/results.jsonl" -Encoding utf8 | ConvertFrom-Json |
    Where-Object { $_.condition -eq "full_pact" -and $_.case_id -in "fin_long_04","sl_long_03" } |
    Select-Object case_id,status,outcome_ok,gate_ok,rolled_back_count,failure_reasons
```

### B. τ-bench 问的是多轮任务能否完成

原版官方 test 的基础组使用 `deepseek-v4.1-flash-1017` 同时扮演 Agent 和模拟用户，关闭思考，每题一次。Airline 为 26/50，Retail 为 90/115。按题数合并得到 116/165，约 70.3%。原始目录是 `deepseek-v4.1-flash-1017-2026-12-15`。

读[适配器](../evals/tau_bench.py)时，沿着下面四个环节追踪一次任务。

1. `SingleAction` 每轮最多保留一个工具动作，配合官方环境执行。系统提示来自环境规则，隐藏任务指令交给模拟用户。环境状态与会话按题隔离。
2. `Episode` 连接工具调用、用户回复和官方终止判定。一次对话里多轮共享 30 步上限。达到上限仍未完成的任务计零分。这里的 baseline 仍使用 `PactEngine`。
3. 首轮消融的 `context` 用 12,000 字符历史软预算。修订后使用 32,000 字符，整次请求按 65,536 单位估算，保留官方工具集合和顺序。`breaker` 检查重复、连续错误和预算。`full` 组合两者。这里的 `full` 与自建的 `full_pact` 配置不同。
4. [batch.py](../evals/batch.py) 和 [live.py](../evals/live.py) 记录请求和重试，接口失败单列。`valid` 是有效结果数，`scored` 是纳入配对计分的运行数，`completed` 是环境正常结束数。高缓存命中率只能说明部分输入以缓存价计费。

原始消融已经完整配对。基线、上下文、熔断、组合分别通过 116、109、119、107 题。仅熔断组有 1 题触发机制，不能把净增加的 3 题归因于熔断。历史轨迹回放能验证模型可见的证据，不能给出新版本的真实通过率。详见[消融复盘](../evals/ABLATION_NOTES.md)。

## 6. 能力边界和下一步验证

| 追问 | 当前代码能说明什么 | 下一步怎样验证或演进 |
|---|---|---|
| 先查后写能证明查对订单了吗？ | `require_prior_reads` 收集这个 Run 中成功查询的工具名 | 加一题“查 A、改 B”，把资源 ID、查询版本和写入目标绑定 |
| 审批时看到的 Diff 会一直有效吗？ | 示例执行时会重新检查可退金额。通用审批尚未绑定业务快照版本 | 演示审批期间状态变化，出现版本冲突时要求重新预演 |
| 能横向扩容吗？ | SQLite WAL、单进程内队列和活动集合能支撑当前原型 | 多实例先明确任务归属、租约、过期执行者隔离和下游幂等，再评估存储与队列 |
| 给失败请求自动重试安全吗？ | 评测可在独立模拟环境补跑。真实写操作按工具能力和历史证据恢复 | 对每类外部接口建立操作号、查询、对账和人工处理约定 |
| 能保证所有动作可撤销吗？ | 补偿需要有逆操作和参数。服务默认不会承诺全流程原子性 | 给每个写工具定义可逆范围，测中途失败和补偿再次失败 |
| 脱敏能覆盖全部敏感信息吗？ | 出站投影有规则脱敏，本地仍有原始记录，τ-bench 适配器关闭脱敏 | 接真实数据前补字段分级、访问审计、存储保护和保留周期 |

## 7. 一小时复习安排

| 时间 | 动手做什么 | 合上文档后应该能答 |
|---|---|---|
| 0～10 分钟 | 画架构图，找到两个库和两条工具注册路径 | 模型提议、策略允许、业务提交分别由谁负责？ |
| 10～25 分钟 | 跑退款、重复提交、回滚 | 为什么第二次任务成功结束却没有新增账本行？ |
| 25～35 分钟 | 跑崩溃实验，对照恢复判断表 | 假设换成没有幂等契约的接口，会在哪停下？ |
| 35～45 分钟 | 跑目录规模探针，阅读账本摘要 | 为什么折叠了查询结果，真实调用次数仍然不变？ |
| 45～55 分钟 | 复盘两个长任务和四种 τ-bench 配置 | 为什么 `rolled_back` 可以通过，`completed` 却可能失败？ |
| 55～60 分钟 | 不看稿讲三分钟，再回答两道反问 | 能给每个关键主张找到一个函数、测试或结果行吗？ |

### 面试前精选回归命令

```powershell
python -m pytest -q tests/test_execution_boundaries.py tests/test_context_evidence.py tests/test_workspace.py
```

第一遍推荐读 [执行边界测试](../tests/test_execution_boundaries.py) 中的 `test_real_mcp_worker_crash`、`test_unkeyed_interrupted_mutation_is_not_reissued` 和 `test_failed_compensation_can_be_retried_and_is_not_success`。再从 [上下文测试](../tests/test_context_evidence.py) 找出重启后为什么不会把复用的回执重复计数，从 [工作区测试](../tests/test_workspace.py) 找出为什么申请人不能审批自己。

**如果只能展示一个实验，你会选哪一个？**建议选崩溃恢复。它有明确的故障注入点、相互独立的两份证据、可重复的运行命令，以及一个可以坦诚说明的外部依赖条件。
