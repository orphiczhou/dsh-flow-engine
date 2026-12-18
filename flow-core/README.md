# flow-core — 确定性流程引擎内核（MVP）

> 纯 ESM JavaScript，零 npm 依赖（只用 Node 内置模块），不 import 任何 `@deepseek-ai/*`。
> 用可插拔 `SessionExecutor` 证明"会话节点"语义；DSH 真实会话由集成层桥接（`createBridgeExecutor` / `session-executor.js`）。
> 证据：`evidence/mvp/`。测试：`node --test test/*.test.js` → **75/75 全绿**（2026-11-09）。

## 0. 一句话结论

这个内核证明了任务书要求的三件事：

1. **硬代码驱动的 DAG 调度与门禁**：节点输出 JSON Schema、必填变量、预算（节点执行次数 / 重试总次数 / 总耗时）任一违规 → 结构化 `E_*` 错误码 + run 失败，**不静默继续**；
2. **journal 持久化 + 崩溃后 resume 幂等续跑**：append-only JSONL（sha256 链）→ fold 重建 → 新进程 resume；已完成节点不重跑、崩溃时正在执行的节点 attempt+1 重跑（有 sessionId 时优先 adopt）；**真进程 kill 演示见 `evidence/mvp/resume-demo.txt`**；
3. **确定性**：调度顺序只由流程图结构决定（定义顺序 + id 字典序 tie-break），时间/随机经注入；虚拟时钟下同输入两次 run 的事件序列与 journal 记录逐字节一致（有单测）。

## 1. 快速开始

```powershell
$NODE = 'node'
cd 'flow-core/'

# 全量测试（75 项）
& $NODE --test test/*.test.js

# 也可以按目录（Node 24 会把目录参数按模块入口解析 → test/index.js 聚合全部用例）
& $NODE --test test
```

> **测试口径（QA 用）**：标准命令 = `node --test test/*.test.js` → **75/75 pass**
> （schema 12 / scheduler 7 / engine 26 / journal+resume 15 / CLI 5 / 集成 6 / 架构红线 4；
> 原始输出见 `evidence/mvp/test-run.txt`）。`node --test`（**无参数**）= 151 records，
> 因为 `test/index.js` 聚合入口与单文件被同时注册（每用例重复一次 + 夹具 1 项），**不是 75 个独立用例**，请勿用该口径。

```powershell
# demo：3 个 session 串联 + 条件分支 + end 汇总；事件流 JSONL 到 stdout，摘要到 stderr
& $NODE cli.mjs run examples/demo.flow.json --journal .flow-journal --delay-scale 0

# 崩溃后续跑（进程被 kill 后，用同一 journal 目录 + runId；两种写法等价）
& $NODE cli.mjs run examples/demo.flow.json --journal .flow-journal --resume <runId>
& $NODE cli.mjs resume <runId> examples/demo.flow.json --journal .flow-journal

# 只读检查：journal 全文 / hash 链校验 / run 列表
& $NODE cli.mjs inspect <runId> --journal .flow-journal --verify
& $NODE cli.mjs verify <runId>  --journal .flow-journal
& $NODE cli.mjs list            --journal .flow-journal
```

CLI 退出码：`0` succeeded / `2` completed_with_errors / `1` failed 或 cancelled / `3` DSL 校验失败 / `4` 用法错误。

> 注意：`--delay-scale` 只作用于内置 `DemoSessionExecutor`（模拟会话耗时，便于演示/杀进程）；真实执行器不受影响。

## 2. 目录结构

```
flow-core/
├── package.json            { "type": "module" }
├── index.js                公开 API：compile / fold / createEngine（集成工厂）/ 全部子模块导出
├── cli.mjs                 CLI：run / inspect / verify / list
├── src/
│   ├── errors.js           E_XXX 错误码闭集 + FlowError（JSON 可序列化）
│   ├── clock.js            Clock 注入缝：systemClock / VirtualClock
│   ├── util.js             canonicalJson / sha256 / jsonSafe / 路径取值
│   ├── expr.js             受限表达式（无 eval/new Function）+ @引用解析
│   ├── schema.js           DSL 校验（一次列全 violations）+ JSON Schema 子集校验
│   ├── scheduler.js        稳定拓扑排序 / 环检测 / 就绪-跳过判定（纯函数）
│   ├── journal.js          append-only JSONL + hash 链 + fold（replay）+ 内存 journal + owner.lock
│   ├── events.js           EventBus（run/node 生命周期事件，供 CLI / 未来 UI 订阅）
│   ├── executors.js        SessionExecutor 契约 + Fake / Demo 执行器 + DSH 桥接执行器
│   ├── template.js         {{nodes.A.output}} 模板渲染（仅集成桥使用）
│   └── engine.js           FlowEngine：调度循环 / 门禁 / 重试 / 超时 / 取消 / resume / adopt
├── examples/
│   ├── demo.flow.json      3 session 串联 + 条件分支 + end
│   └── invalid-cycle.flow.json  反例（悬挂边/环/不可达，验证一次列全）
└── test/                   75 个用例（node:test）
```

模块依赖方向：`engine → scheduler → (expr|schema) → util/errors`；`journal` 只依赖 `util/errors`。
`src/` 内唯一 import `node:fs` 的是 `journal.js`（文件 journal 端口实现）与 `cli.mjs`/`index.js`（宿主装配层）。

## 3. 内核 DSL

```jsonc
{
  "id": "demo.research-digest",
  "dslVersion": "0.1",
  "title": "演示",
  "variables": { "topic": "DSH", "minLen": 8 },        // 初始变量池
  "budgets": {                                          // 可选，运行期硬上限
    "maxNodes": 64, "maxNodeExecutions": 256, "maxRetriesTotal": 16,
    "maxWallClockMs": 120000, "defaultNodeTimeoutMs": 30000,
    "maxLoopIterations": 20, "maxConcurrency": 4
  },
  "defaults": { "onNoMatch": "fail", "nodeTimeoutMs": 30000 },   // fail|succeed
  "nodes": [
    {
      "id": "draft", "type": "session", "title": "起草",
      "config": {
        "executor": "default",              // 执行器注册名（缺省 default）
        "prompt": "…",                       // 执行器输入（模板渲染由执行器/桥决定）
        "timeoutMs": 30000,
        "retry": { "max": 1, "backoffMs": 0 },   // max = 首轮之外的重试次数
        "onError": "stop",                  // stop | continue-null
        "requireVars": ["topic"],
        "outputSchema": { "type": "object", "required": ["text"], "properties": { "text": { "type": "string", "minLength": 1 } } },
        "simulate": { "delayMs": 800 }       // 仅 DemoSessionExecutor 消费
      },
      "io": {
        "inputs": { "topic": "@vars.topic" },          // 键 → 表达式（执行器 input）
        "outputs": { "text": "@result.text" },          // 导出端口（供下游 @nodes.<id>.outputs.<key>）
        "setVariables": { "draft": "@result" }          // 写入变量池（node/settled 内原子落账）
      }
    }
  ],
  "edges": [
    { "from": "start", "to": "draft" },
    { "from": "check", "to": "polish", "when": "@nodes.check.output.result" }   // 条件边
  ]
}
```

### 3.1 引用与表达式

字符串以 `@` 开头即引用：`@vars.<path>` / `@nodes.<id>.output[.<path>]` / `@nodes.<id>.outputs.<key>` /
`@nodes.<id>.status` / `@result[.<path>]`（当前节点原始输出）/ `@input.<key>` / `@flow.var.<name>`。

表达式对象恰好一个算子键，算子闭集（全部纯函数，**不使用 `eval` / `new Function`**）：
`eq ne gt gte lt lte and or not in contains len concat upper lower trim split join sum arr obj coalesce default exists if number string boolean json literal ref`。
`code` 节点两种写法：`config.expr`（表达式）或 `config.fn: { name, args }`（内置函数，名同算子）。

### 3.2 JSON Schema 子集（自实现，不引 ajv）

支持：`type required properties additionalProperties items enum const minItems maxItems minLength maxLength pattern minimum maximum description title default`。
**未知关键字在装载期即拒绝**（fail-closed）。节点输出违规 → `E_GATE_OUTPUT_SCHEMA` + violations 列表（带 `$.path`）。

## 4. 节点类型与语义

| 类型 |  MVP 执行 | 语义 |
|---|---|---|
| `start` | ✅ 原生 | 唯一起点（in-degree 0）；输出当前变量快照 |
| `session` | ✅ 经执行器 | 核心：调用 `SessionExecutor.run`，输出经 `outputSchema` 门禁后落 journal |
| `code` | ✅ 原生 | 受限表达式 / 内置函数，输出 `{ result }` |
| `condition` | ✅ 原生 | 求值 `config.test`，输出 `{ result: boolean }`；配合条件边做分支 |
| `join` | ✅ 原生 | **all-join**（MVP 唯一策略）：全部入边 taken 才执行，否则 skipped；输出 `{ joined: <inputs> }` |
| `end` | ✅ 原生 | 收口；`config.value` 表达式为 run 结果，缺省输出变量快照 |
| `judge` / `human_gate` / `loop` | ⛔ 预留 | 校验层允许；无按类型注册的执行器时 → `E_NODE_UNSUPPORTED`（fail-closed） |

**分支/合并语义（显式约定）**：

- 普通节点多入边 = **OR 合并**：至少一条入边 taken 即执行，否则 skipped（适合 if/else 汇合）；
- `join` 节点 = **ALL 汇合**：全部入边 taken 才执行（适合并行扇入）；`mode:"any"` 装载期拒绝；
- 节点 skipped → 其所有出边标记 not_taken 并级联；
- 节点出边 `when` 全部不成立且 `defaults.onNoMatch:"fail"`（缺省）→ run 失败 `E_EDGE_NO_MATCH`；
  单个 `when` 求值出错 → journal `expr/error` + 该边视为未选中（软失败，run 置 `completed_with_errors`，不崩溃）。

## 5. 会话执行器接口（关键抽象）

### 5.1 内核契约

```js
/** @type {SessionExecutor} */
executor.run({
  node,            // { id, type, title, config, io }
  input,           // io.inputs 求值结果
  signal,          // AbortSignal（超时/取消/墙钟硬截止统一走这里）
  budget,          // 预算快照 { maxNodeExecutions, maxRetriesTotal, maxWallClockMs, ... }
  runId,
  attempt,         // 1-based（重试递增；崩溃 resume 后继续递增）
  ctx,             // { onSpawned(sessionId), journal, events, clock, variables, nodeViews, resolve(ref), executorContext }
}) → {
  output?,         // 文本或对象（会话原始输出）
  structured?,     // 结构化输出（有 outputSchema 时；优先级高于 output）
  sessionId?,      // 子会话 id（用于 journal node/spawned 与 UI 链接）
  stopReason?,     // 'completed' | 'cancelled' | 'error' | 'max-steps' | 'timeout'（DSH 词汇）
  meta?,
  error?           // { code, message, retryable? } → 节点失败，按 onError 策略处理
}
```

- **stopReason 语义映射**：`completed` = 成功；`cancelled` → `E_NODE_CANCELLED`（run cancelled）；
  `timeout` → `E_NODE_TIMEOUT`；其余（`error` / `max-steps` / 未知名）→ 节点失败（上游 code 透传）；
- `retryable:false` 的上游错误永不重试；其余错误在声明了 `retry.max` 时可重试；
- `ACTIVATION_LIMIT_REACHED` 视为**背压**：不计失败、退避重试（最多补到 3 次尝试）；
- 超时由引擎 AbortController 仲裁：超时 → `E_NODE_TIMEOUT`；外部取消 → `E_RUN_CANCELLED`；
- 资源释放（子会话 dispose）由执行器在自身 `run` 的 finally 内负责（内核不持句柄）。

### 5.2 与 docs/04 `NodeExecutor` 契约的映射（集成适配层用）

架构文档的契约是 `validate(cfg) / start(req) → NodeHandle{settled,cancel,dispose} / adopt?`。
本 MVP 用更简单的 `run(args)` 实现，语义一一对应：

| docs/04 | 本内核 | 说明 |
|---|---|---|
| `validate(cfg, flow)` | `schema.js` 装载期校验 + 节点 `config` 校验 | 校验集中在编译期，执行器只消费已校验配置 |
| `start(req) → NodeHandle` | `executor.run(args)`（单次调用，await 即终态） | 无长驻句柄；取消经 `args.signal` |
| `handle.settled` | `run()` 的返回值 | `{ output/structured/sessionId/stopReason/error/meta }` |
| `handle.cancel()/dispose()` | `args.signal` + 执行器自身 finally | 超时/取消由引擎 abort signal 驱动 |
| `adopt(req)` | 可选 `executor.adopt({node,sessionId,attempt,input,ctx})` | 崩溃点为 node/spawned 之后时，resume 优先 adopt；输出须通过 schema 才认领 |
| `NodeOutcome.status` | 同上 stopReason + 引擎统一映射 | 成功/失败/超时/取消四态 |

### 5.3 DSH 桥接（集成层 `lib/session-executor.js` 形状）

`createEngine({executor})` 接受 docs/04 形状：`executor.run(nodeSpec, input, scope)`，
`scope = { parentAgent, cwd, signal, runId, attempt, label, onSpawn(sessionId) }`；桥接层还负责
`{{nodes.A.output}}` / `{{vars.x}}` / `{{flow.nodeAttempt}}` 提示词模板渲染（`src/template.js`）。
未来 DSH 侧实现（Lead 已核实）：`ctx.subagents.startActivation({provider:'spawn', label, delivery:'caller', signal,
request:{cwd, prompt:[{type:'text',text}], parent, outputSchema?}})` → `await run.result` → `run.dispose()`；
`onSpawn(childId)` 对应 `node/spawned` 落账（供 UI 链接与 adopt）。

## 6. 硬门禁与错误码

| 门禁 | 触发 | 错误码 | 行为 |
|---|---|---|---|
| 输出 schema | 节点输出不符合 `outputSchema` | `E_GATE_OUTPUT_SCHEMA` | 节点失败 → 按 `onError`/retry 处理；run 失败（stop） |
| 必填变量 | `config.requireVars` 缺失/为 null | `E_GATE_REQUIRED_VAR` | 节点失败，不调用执行器 |
| 节点执行预算 | `maxNodeExecutions` 超限 | `E_GATE_BUDGET_NODES` | run 立即失败 |
| 重试预算 | `maxRetriesTotal` 超限 | `E_GATE_BUDGET_RETRIES` | run 立即失败 |
| 总耗时预算 | `maxWallClockMs` 超限（含卡住节点的硬截止 abort） | `E_GATE_BUDGET_DURATION` | run 失败，在跑节点 failed |
| 边条件全不成立 | `defaults.onNoMatch:"fail"` | `E_EDGE_NO_MATCH` | run 失败 |
| 执行器缺失/预留类型 | 未注册执行器 / judge 等 | `E_NODE_EXECUTOR_MISSING` / `E_NODE_UNSUPPORTED` | 节点失败 |
| 调度停滞 | 仍有 pending 但无就绪节点 | `E_SCHEDULER_STALL` | run 失败（G9 收口保护：不把未终态当成功） |
| journal 写失败 | 落盘抛错 | `E_JOURNAL_WRITE_FAILED` | **立即停止 run**（无法保证可恢复） |
| 并发写同 run | owner.lock 存在且持有者存活 | `E_RUN_LOCKED` | 拒绝 resume / 启动 |
| journal 损坏/篡改 | hash 链断 / seq 断裂 | `E_JOURNAL_HASH_MISMATCH` / `E_JOURNAL_CORRUPT` | fail-closed，不重放 |

完整错误码闭集见 `src/errors.js`。

## 7. Journal：格式、事件、修复语义

**行格式**（每行一条，写后 fsync；`evidence/mvp/resume-demo.txt` 有真实样本）：

```json
{"v":1,"seq":12,"ts":1794163993915,"run":"run-…","event":"node/settled",
 "payload":{…},
 "payloadHash":"sha256:…",   // sha256(canonicalJson(payload))
 "prevHash":"sha256:…",      // 上一条的 hash（首条 sha256:genesis）
 "hash":"sha256:…"}          // sha256(canonicalJson({v,seq,ts,run,event,payloadHash,prevHash}))
```

事件类型（对齐 `docs/04 §5.1`，`*` 为文档之外本实现的登记扩展）：

| 事件 | 载荷要点 | 时机 |
|---|---|---|
| `run/created` | flowId / flowHash / engineVersion / inputs / limits / nodes / **dsl 快照** | 启动前（resume 靠它取回 DSL） |
| `run/started` | ownerSessionId | 执行前 |
| `run/resumed` * | fromSeq / resumeCount / interrupted | resume 时 |
| `var/init` / `var/set` * | variables / {name,value} | 初始变量 / 变量写入 |
| `node/start` | nodeId / attempt / inputHash | **先记账后动作**：调用执行器之前落盘 |
| `node/spawned` | sessionId | 执行器回报子会话 id 后立即落盘（adopt 的锚点） |
| `node/adopted` * | nodeId / sessionId / outputSchemaOk | adopt 成功 |
| `node/settled` | status(succeeded/failed/skipped) / output / outputs / varWrites / sessionId / stopReason / durationMs | 节点终态（**一节点一条终态记录**；重试不写 settled，只写 node/retry） |
| `node/retry` * | attempt / nextAttempt / error / backpressure? | 每次重试 |
| `edge/selected` | from / to / selected | 每条边求值后 |
| `expr/error` * | nodeId / expr / reason | 边条件求值失败（软失败） |
| `budget/exceeded` * | budget / limit / actual | 预算门禁 |
| `run/ended` | status / outputs / error / stats | run 收口（成功/失败/取消都用 status 区分） |
| 预留未发出 | `gate/opened` `gate/decided` `supervisor/action` `graph/patched` | v0.2 |

**崩溃恢复语义（诚实表）**：

| 崩溃点 | fold 后状态 | resume 动作 | 会话节点副作用 |
|---|---|---|---|
| run/created 之后、node/start 之前 | PENDING | 直接续跑 | 无 |
| node/start 之后、node/settled 之前，**无 sessionId** | `interrupted`（合成，不落盘） | 重跑 `attempt+1` | **可能重复执行（at-least-once）** |
| node/start 之后、node/settled 之前，**有 sessionId** | `interrupted` | 先调 `executor.adopt()`：输出通过 schema → 记 `node/adopted`，不重跑；否则重跑 `attempt+1` | adopt 成功则不会重复；adopt 由宿主提供"读会话结果"能力 |
| node/settled 之后 | SUCCEEDED/FAILED/SKIPPED | 不重跑（幂等） | 无 |
| run/ended 之后 | 已收口 | 直接返回已记录结果（`alreadyCompleted:true`） | 无 |

> **明确声明**：MVP 保证"不静默重复执行已落账终态的节点"；崩溃瞬间正在执行的会话节点是 **at-least-once**
> 语义（可能被执行两次），除非宿主执行器实现 `adopt` 且输出通过 schema 校验。引擎不假设节点幂等；
> 有副作用的节点如需"恰好一次"，必须依赖执行器 adopt 或业务幂等键。
> 另：owner.lock 持有者进程已死时允许接管（`process.kill(pid,0)` 探测），这覆盖了"kill 后新进程 resume"场景。

## 8. 调度与确定性

- **稳定拓扑序**：Kahn 算法；同层候选按 `(定义顺序 index, 节点 id 字典序)` 排序取第一个（`compareNodes` 单测锁定）；
- **单线程确定性调度**：并行分支是"逻辑并行"（分支间无数据依赖），按定义顺序逐个执行；一次 run 内无并发
  （`maxConcurrency` 仅登记，未实现真并发——见已知限制）；
- **时间/随机可注入**：`clock.now()` / `clock.sleep()` / `runId` 均可注入；确定性单测在同虚拟时钟、同 runId 下
  比对了事件序列（含 ts）与 journal 记录；
- **tie-break**：定义顺序是主键；id 字典序是二级键（Kahn 同层 / 就绪集排序共用同一比较器）；
- **G9 收口保护**：只有全部节点终态才允许 succeeded；有 pending 但无就绪 → `E_SCHEDULER_STALL` 失败，不伪造成功。

## 9. 集成工厂 `createEngine`（集成层 `core-adapter.js` 契约）

```js
import { createEngine } from '<workspace>/flow-core/index.js'
const engine = createEngine({ executor, config: { nodeTimeoutMs, maxNodes, maxRunMs }, log })
// executor := docs/04 形状：run(nodeSpec, input, scope) → {output, structured?, sessionId?, stopReason?, error?}

engine.kind                                  // 'flow-core'
await engine.run({ flow, inputs, runId, parentAgent, cwd, storageDir, signal })
await engine.resume({ runId, parentAgent, cwd, storageDir, signal })
await engine.status({ runId, storageDir })   // 只读 journal + fold，不执行节点
await engine.list({ storageDir, limit })     // → { runs: [...] }
```

- `storageDir` 可注入；journal 落在 `<storageDir>/runs/<runId>.jsonl`（与集成层 builtin 引擎同目录布局，
  但**格式不同**：本内核为带 hash 链的 `{seq,ts,run,event,payload,hash…}`，跨引擎 resume 不支持，见已知限制）；
- `flow` 同时接受内核 DSL 与 docs/04 风格 DSL（`input.prompt` / `output.schema` / `output.var` / `vars` / `limits`）：
  后者经 `adaptLegacyFlow()` 翻译（补 `__start`/`__end` 隐式节点、模板占位、`retry.maxAttempts` 映射），快照中过滤隐式节点；
- RunSnapshot 形状：`{runId, flowId, flowName, dslVersion, graphHash, engine:'flow-core', status,
  startedAt, endedAt, durationMs, journalPath, nodes[{id,type,label,status,attempts,sessionId,output,error}],
  vars, outputs, stats, error, errorCode, alreadyCompleted?}`；
- 已用 `lib/core-adapter.js` **真实加载**验证（`engine: flow-core loaded`，见证据）。

## 10. 测试与 docs/05 验收用例映射

`node --test test/*.test.js` → **75 pass / 0 fail**（`test-run.txt`）。覆盖：
schema（12）/ scheduler（7）/ engine（26）/ journal+resume（15）/ CLI（5）/ 集成（6）/ 架构红线（4）+ 目录聚合入口。

状态口径：**PASS** = 语义与断言均满足（允许状态/编码大小写或 `E_` 前缀差异，见 §11）；
**PARTIAL** = 核心语义成立但个别断言（并发/进度句柄等）MVP 不满足；**N/A** = 明确不在本任务范围。

| 用例 | 状态 | 对应测试 / 说明 |
|---|---|---|
| A1 最小流程编译 + graphHash 稳定 | ✅ PASS | schema.test.js（`compile`） |
| A2 未知 dslVersion 拒绝 | ✅ PASS | violation `DSL_VERSION_UNKNOWN` |
| A3 悬挂边+环+不可达一次列全 ≥3 | ✅ PASS | violation `EDGE_TARGET_MISSING`/`CYCLE`/`UNREACHABLE` |
| A4 maxNodes 预算拒绝 | ✅ PASS | violation `BUDGET_NODES` |
| A5 未声明变量引用 | ✅ PASS | violation `VAR_UNKNOWN` + nodeId |
| A6 join 单入边 | ✅ PASS | violation `JOIN_NEEDS_TWO_INPUTS` |
| A7 线性调度/数据流/收口 | ✅ PASS | 执行序稳定、输入注入、end 收口、journal 序列 |
| A8/A9 条件分支 true/false | ✅ PASS | 未选中分支 `skipped` + `edge/selected` 落账 |
| A10 出边全不匹配 → fail | ✅ PASS | `E_EDGE_NO_MATCH`（`defaults.onNoMatch:'fail'` 缺省） |
| A11 并行 + join all | ⚠️ PARTIAL | join all 语义/时序正确；**无真并发**（单线程确定性调度，见 §8/限制 3） |
| A12 join n_of_m / onPartial | ❌ N/A | MVP 只实现 all-join；`mode:"any"` 装载期拒绝 |
| A13 loop 硬上限 | ✅ PASS | `maxIterations` 缺省 20；`times` 超限编译期拒绝；**loop 运行未实现** → `E_NODE_UNSUPPORTED`（预留类型） |
| A14 表达式错误不静默/不崩溃 | ✅ PASS | `expr/error` + 边视为未选中 + run `completed_with_errors` |
| A15 session 成功 / 输出契约 | ✅ PASS | journal `node/start → node/spawned → node/settled` + varWrites |
| A16 失败不可重试 | ⚠️ PARTIAL | `retryable:false` 只执行 1 次、run failed；**无并发兄弟节点**可取消（单线程） |
| A17 可重试失败→成功 | ✅ PASS | attempts [1,2]、`node/retry` |
| A18 超时 | ⚠️ PARTIAL | `E_NODE_TIMEOUT` 正确；`handle.dispose()` 计数不适用（执行器自身 finally 释放，内核无句柄） |
| A19 输出非法→重试成功 | ✅ PASS | `E_GATE_OUTPUT_SCHEMA` → retry → success；修复提示由执行器负责（内核把 violations 放 error.details） |
| A20' 输出非法耗尽 | ✅ PASS | 执行次数 = 1+max；错误码透传 `E_OUTPUT_INVALID` |
| A21 崩溃后 fold 一致 | ✅ PASS | fold 纯函数对拍 + hash 链校验 |
| A22 续跑不重复执行 | ✅ PASS | 同进程 + **真进程 kill** 双证（CLI 用例 + evidence） |
| A23 interrupted 无 sessionId | ✅ PASS | replay 标 `interrupted`，resume attempt+1 重跑 |
| A24 interrupted 有 sessionId → adopt | ✅ PASS | 可选 `executor.adopt`；journal `node/adopted`；不重跑 |
| A25 adopt 输出非法 → 不 adopt | ✅ PASS | 输出未过 schema → 放弃认领 → 重跑 |
| A26 journal 写失败 fail-closed | ✅ PASS | `E_JOURNAL_WRITE_FAILED`，不再执行新节点 |
| A27 owner.lock 冲突 | ✅ PASS | `E_RUN_LOCKED`；进程死后的 stale lock 可接管 |
| A28/A29/A30 human_gate 挂起/拒绝/超时 | ❌ N/A | 预留类型（`E_NODE_UNSUPPORTED`）；SUSPENDED/signal 属 v0.2 |
| A31 run 墙钟超时 | ✅ PASS | 墙钟定时器硬截止 → abort 在跑节点；run `E_GATE_BUDGET_DURATION`（文档别名 RUN_TIMEOUT） |
| A32 会话容量背压 | ✅ PASS | `ACTIVATION_LIMIT_REACHED` 不计失败，退避重试至成功 |
| A33 supervisor 越界动作 | ❌ N/A | MVP 无 supervisor（接口位预留 `supervisor/action` 事件） |
| A34 G9 收口 | ✅ PASS | 非终态不允许 succeeded；停滞 → `E_SCHEDULER_STALL` |
| A35–A37 DSH 真集成 | — | 不归本任务（集成层任务；本内核仅提供 `createEngine` 与桥接契约） |

汇总：**PASS 26 / PARTIAL 3 / N/A 5**（编号合计 A1–A34；A20' 计入 PASS）。
单测数量 75，远超 task-4 要求的 ≥12。另有 4 项架构红线自检（零 DSH import / 时钟注入 /
无 eval·new Function / 不读 process.env），其中 `node --test` 无参数会把聚合入口与单文件都跑一遍（重复计数），
建议显式传 glob 或目录：`node --test test/*.test.js`、`node --test test`。

## 11. 设计与测试口径（为什么这样改/为什么和 docs/04 不完全一样）

1. **状态枚举小写**：`succeeded/failed/skipped/cancelled/completed_with_errors` 与集成层 builtin 引擎一致
   （`tools.js` 判 `snapshot.status === 'succeeded'`）；docs/05 表里的大写仅作显示，映射一一对应。
2. **错误码带 `E_` 前缀**：`E_GATE_OUTPUT_SCHEMA` ≈ 文档 `OUTPUT_INVALID`、`E_NODE_TIMEOUT` ≈ `TIMEOUT`、
   `E_GATE_BUDGET_DURATION` ≈ `RUN_TIMEOUT`、`E_GATE_BUDGET_NODES` ≈ `BUDGET_EXCEEDED`；**上游执行器错误码透传**
   （A16 `SESSION_FAILED` / A20' `OUTPUT_INVALID`），便于定位真实故障。
3. **节点失败策略**：`stop`（默认）/ `continue-null`（节点 failed 但出边按 null 继续，run 记 `completed_with_errors`）；
   `retry` 由 `retry.max` + 上游 `retryable:false` 共同决定。重试不写 `node/settled`（终态才写），只写 `node/retry`，
   这是对 docs/05 A19 "node/settled{status:'failed'}" 断言的有意差异——避免"一个节点多条终态"破坏 fold 幂等；
   `node/retry` 载荷含 error/violations，可审计。
4. **join 只做 all**（task-4 要求"明确取一种"）：OR 合并交给普通节点多入边，避免 `any` 语义歧义。
5. **job 与 loop**：loop 运行未实现（预留）；但 `maxIterations` 硬上限（缺省 20、`times` 超限编译期拒绝）已落地，
   为 v0.2 展开器留好约束。
6. **无真并发**：确定性优先（task-4 要求"同输入同结果"）；`maxConcurrency` 仅登记。真并发需要 tick/并发准入
   （docs/04 §4.3）+ 确定性 tie-break，留 v0.2。
7. **测试期望修正记录**：环检测原断言只含环内成员 → 实现改为 DFS 提取真实环（不再把环下游一起报）；
   `A23` 原断言执行器 attempts [1,2]，实际崩溃发生在执行器调用前（`afterNodeStart` 钩子），故执行器只见到
   attempt 2，而 journal 中 node/start 为 [1,2]——按 journal 为准修正断言；`A7` 断言补 `edge/selected`（出边落账）。
   以上修正均以"journal 为真源"为准，未放宽任何门禁断言。

## 12. 已知限制（诚实声明）

1. **无真并发**：分支按定义顺序串行执行；`maxConcurrency` 未生效；「并行分支同时 RUNNING」不满足（A11 PARTIAL）。
2. **会话节点 at-least-once**：崩溃时正在执行的节点会被重跑；仅当宿主执行器实现 `adopt()` 且输出通过 schema 才能避免。
3. **loop / judge / human_gate / supervisor 未实现**：校验层预留、执行层 `E_NODE_UNSUPPORTED`；无 SUSPENDED/signal 状态机。
4. **无快照（snapshot）**：resume 每次全量重放 journal；journal 很长时恢复成本线性增长（MVP 规模可接受）。
5. **跨引擎 journal 格式不兼容**：本内核 journal 带 hash 链；与集成层 builtin 引擎的 `{seq,ts,runId,type,payload}` 不同，
   不能互相 resume；引擎选择应保持稳定（`config.engine`）。
6. **单写者**：同一 runId 只允许一个进程（owner.lock）；不支持跨进程并发写。
7. **`outputs`/`varWrites` 求值失败即节点失败**：引用解析到 undefined 视为输出缺失（`E_NODE_OUTPUT_MISSING`），
   不做静默 null（"必填"语义硬约束）；可选值请用 `coalesce/default`。
8. **schema 子集**：不支持 `oneOf/anyOf/$ref/patternProperties` 等；未知关键字装载期直接拒绝（fail-closed）。
9. **模板渲染在集成桥**：内核 DSL 的 `config.prompt` 只是执行器输入；`{{...}}` 渲染由 `createBridgeExecutor` 负责，
   纯内核使用方需自备渲染（或直接用 `io.inputs` 显式注入）。
10. **A38 白名单只在集成工具层生效**（QA 残留）：DSH 原生 outputSchema 的受限 keyword 白名单当前由
    `lib/tools.js` 的 `validateNativeOutputSchemas` 在工具入口拦截；**flow-core 引擎/CLI 直连路径**
    仍会把 `minLength/minimum/maximum/pattern` 等 DSH 不支持的 keyword 拖到运行期（表现为 `E_SESSION_START_FAILED`），
    属防御纵深缺口 —— M2 在 `compile()` 增加 `nativeSchema` 投影或白名单（本实现不改，仅登记）。

## 13. 证据文件（`evidence/mvp/`）

| 文件 | 内容 |
|---|---|
| `test-run.txt` | `node --test test/*.test.js` 原始输出（75/75 pass） |
| `test-dir-arg.txt` | `node --test flow-core/test` 原始输出（目录参数入口同样全绿） |
| `demo-run.stdout.jsonl` / `demo-run.stderr.txt` | demo 流程事件流 + 人类摘要 + 结果（`branch=polish`） |
| `resume-demo.txt` | **真实 kill 进程后新进程 resume**：命令、journal 行数、锁文件、调用次数（draft=1 / expand=2）、verify 输出 |
| `journal-demo/` / `journal-resume-demo/` | 两次演示的 journal、执行器调用日志、最终 verify 样本 |
| `integration-adapter.txt` | 集成工厂 + core-adapter 真实加载 flow-core 的用例输出（6/6 pass） |
