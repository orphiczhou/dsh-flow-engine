# dsh-flow-engine — DSH 动态流程引擎插件

声明式 DAG 流程接进 DSH：流程里每个 `session` 节点都是一个**真实的 DSH 子会话**，调度、注入、
抽取、变量传递、JSONL 账本与恢复由确定性代码承担；对模型暴露 `flow_run` / `flow_status` /
`flow_resume` / `flow_list`（另含 `dag_run` / `dag_status` / `dag_subplan_run` 等编排面工具，见 §4）。

- 形态：Host-only Cordis bundle（`package.json` 的 `dsh.bundle.patch` + `index.js apply()`），
  **零 `@deepseek-ai/*` import**（外部 bundle 解析不到该 scope），运行时只依赖 Node 内置模块。
- 仓库根 = 插件包本身；确定性内核 `flow-core` **vendored 在 `flow-core/` 子目录**，插件按
  `lib/core-adapter.js` 的 `new URL('../flow-core/', import.meta.url)` 定位它——所以任何安装方式
  （git 整仓、git 子目录、tarball、npm）都能拿到自包含的一份内核，不依赖目录外的兄弟路径。
- 真机验证：DSH `0.2.2-rc.1`（desktop profile）下 builtin 与 flow-core 两条引擎均端到端跑通；
  最终验收以 `engine=flow-core` 为准（冻结版 `flow-core/index.js` sha256 `7bb7a913…`）。
- 离线测试：本仓库根一条命令 `npm test` = 插件 698 例 + 内核 857 例 = **1555 例全通过**（零 DSH 依赖）。

> 文中偶尔出现的 `evidence/…`、`docs/…`、`tmp/…` 是开发过程的内部留痕引用，**未随本仓库发布**，
> 不影响加载与使用；发布物只有插件本体与 vendored 内核。

## 1. 这是什么

把**声明式 DAG 流程**接进 DSH：流程里的每个 `session` 节点都是一个**真实的 DSH 子会话**，
会话之间的输入注入、输出抽取/校验、变量传递、持久化与恢复由插件的确定性代码承担（硬约束优先）。
对外暴露 4 个模型可见工具：`flow_run` / `flow_status` / `flow_resume` / `flow_list`。

- 形态：Host-only Cordis bundle（`package.json dsh.bundle.patch` + `index.js apply()`），**零 `@deepseek-ai/*` import**
  （外部 bundle 无法解析该 scope，本机实测 `ERR_MODULE_NOT_FOUND`）。
- 会话节点执行：`ctx.subagents.startActivation({provider:'spawn', label, delivery:'caller', signal,
  request:{cwd, prompt:[{type:'text',text}], parent: exec.agent, outputSchema?, agentOptions?}})`
  → `run.childId` / `await run.result`（`{output, stopReason, structured?}`）/ `finally run.dispose()`。
  证据模板：`@deepseek-ai/dsh-workflow-ptc/lib/index.js` L327–388（本机 asar）。
- 前台语义：`flow_run` 在工具调用内同步跑完（同 DSH `workflow` 工具），不建 runtime root Agent、
  不注册后台 job；`parent` 由工具 execute 的 `exec.agent` 捕获（活 Agent）。

## 2. bundle 结构

```
dsh-flow-engine/                # 仓库根 = 插件包（npm 包名 @local/dsh-flow-engine）
├── package.json                # type:module + dsh.bundle.patch + dsh.client + exports ./locale/*.json ./icon
├── cordis.patch.yml            # insert 行 id=dsh-flow-engine（唯一），config 见 §3
├── index.js                    # apply(ctx, config)：装载期 fail-closed + ctx.effect 注册工具与面板路由
├── client.js                   # 浏览器侧（流程面板 UI，package.json dsh.client）
├── lib/                        # 25 个模块：
│   ├── session-executor.js     #   SessionExecutor 契约 → ctx.subagents.startActivation 的桥
│   ├── core-adapter.js         #   引擎选择：../flow-core 优先（契约见 §6），否则 builtin；不改写引擎逻辑
│   ├── engine-builtin.js       #   内联最小引擎（DSL 校验/Kahn 拓扑/串行执行/journal/resume）
│   ├── journal.js              #   append-only JSONL（真源）+ 读取/列举
│   ├── template.js             #   {{vars.x}} / {{nodes.id.output.field}} 纯函数模板（无 eval）
│   ├── schema.js               #   最小 JSON Schema 校验（节点输出契约）
│   ├── tools.js                #   flow_* 工具定义（标准 JSON Schema 参数 + output.render）
│   ├── panel-view.js           #   运行详情投影（journal → 面板视图，含完整性判定）
│   ├── gate-center.js          #   人工门禁待办中心（只读投影 + 决策通道）
│   ├── human-ui-port.js        #   第二人工通道（浏览器面板里批/驳）
│   ├── orch-*.js               #   模板库 / 编排组包 / 预算守卫（keeper_compose 等工具背后）
│   └── skill-catalog.js        #   节点技能目录装载（交内核 normalizeSkillCatalog 校验）
├── flow-core/                  # vendored 确定性内核（@local/flow-core-mvp，零外部依赖；src/ + index.js + test/）
├── skills/                     # CATALOG.json + reference/*.md（bundled 节点技能与模板正文）
├── locale/{en,zh}.json         # meta.title/description（Plugin Manager 展示用）
├── icon.svg                    # 原创图标
├── examples/                   # minimal-e2e / ure-recur-demo + e2e/ 21 个真实流程 DSL 样例
├── test/                       # 58 个离线用例文件（node:test，零 DSH 依赖）+ fixtures
└── LICENSE                     # MIT
```

内核与插件的边界：`flow-core/` 只做确定性调度与账本（编译、拓扑、预算、journal、resume），
不碰宿主；`lib/` 只做宿主桥接（子会话生成、工具注册、面板、审计 sidecar）。
工具返回的 `engine` 字段（`builtin` / `flow-core@<sha8>`）标明该次 run 用的是哪条引擎。

## 3. 配置项（cordis.patch.yml 的插件行 `config`）

本插件**不导出 `Config`**（无 schemastery；外部 bundle 不能 import `@deepseek-ai/*`）。
DSH loader 会把行 `config` 原样传入 `apply(ctx, config)`（本机 B3 实测），装载期在 `index.js` 手写校验，
非法配置抛 `E_CONFIG_INVALID`（fail-closed，不注册工具）。

| 键 | 类型 | 缺省 | 说明 |
|---|---|---|---|
| `storageDir` | string（绝对路径或相对 cwd） | `<DSH_PROFILE_DIR>/flow-engine-data` | journal/快照根目录；取不到 `DSH_PROFILE_DIR` 时回退 `~/.dsh/profiles/<DSH_PROFILE|desktop>/flow-engine-data` |
| `subagentProvider` | string | `spawn` | 子会话生成机制名（`spawn` / `fork`；**不是 LLM 供应商名**） |
| `engine` | `auto` \| `builtin` \| `flow-core` | `auto` | `auto`：优先加载 `flow-core`，不可用则回退 builtin；`flow-core`：强制，缺失/形状不符 → 工具报 `E_ENGINE_UNAVAILABLE`。**本 bundle 的 `cordis.patch.yml` 在最终验证时把值固定为 `flow-core`**（交付态）；生产可按需改回 `auto` |
| `nodeTimeoutMs` | number | `600000` | 单节点缺省超时（可被节点 `timeoutMs` 覆盖） |
| `maxNodes` | integer 1–256 | `32` | 编译期节点数上限（超出 → `E_DSL_INVALID`） |
| `maxRunMs` | number | `1800000` | 单 run 墙钟上限（超出 → `E_TIMEOUT`） |
| `maxConcurrentRuns` | integer 1–10 | `5` | 同一插件实例内**跨 run** 并发上限（2026-11-12 新增）；超出 FIFO 排队（`exec.signal` abort 可退出、无 journal 副作用）；`SUSPENDED`/已收口不占槽；与单 run 内 `maxConcurrency≤3` 是两层不同上限 |
| `defaultAgentOptions` | object | 无 | 子会话缺省模型路由 `{provider, model, reasoningEffort}`（节点 `input.agentOptions` 优先） |

## 4. 工具契约（共 12 个已注册工具：flow_* 5 + dag_* 4 + keeper_* 3）

### `flow_run`

参数：`flow`（内联 DSL 对象）**或** `flowPath`（JSON 文件绝对/相对 cwd 路径）二选一；
`vars`（run 输入变量）、`runId`（可选，缺省 `R-<ts>-<rand>`）、`cwd`（子会话工作目录，缺省=宿主会话工作目录 `ctx.workingDirectory.get(session)`，与存储根同源；服务缺失退化 `exec.cwd`）。

返回：run 快照（模型可见渲染）：
```
flow_run R-xxx: succeeded (flow name, engine=builtin|flow-core)
- A [session] succeeded session=<childId> 11887ms output={"answer":"2","confidence":0.99}
- B [session] succeeded session=<childId> 20738ms output={...}
outputs: {...}
journal: <绝对路径>
```
canonical 值另含 `runId/status/flowId/flowHash/nodes[{id,type,status,sessionId,durationMs,output,error}]/outputs/journalPath/error`。
失败也是**正常返回**（不抛）：`{ok:false,status:'failed',error:{code,message,violations?},...}`。

### `flow_status`

参数：`runId`。只读折叠 journal（不执行），返回同一快照 + `engine` + `ports:{jobs,timer,sessionQuery}`（降级可见）。

### `flow_resume`

参数：`runId`、可选 `cwd`。重放 journal：**已收口节点（succeeded/failed/skipped）不重跑、保留原结果**，
interrupted/running/pending 节点重置后按拓扑序重试；已成功的 run 返回 `alreadyCompleted:true`（幂等，不做任何事）。

### `flow_list`

参数：可选 `limit`（1–200，缺省 20）。列出 journal 目录中的 run（最近优先）。

### 编排面（另 8 个已注册工具）

- `flow_send` — 向某个 run 的节点子会话投递消息并等待其续轮（`runId` + `nodeId`）；属越界运行，不写 journal、不改 run 状态。
- `dag_run` / `dag_status` / `dag_cancel` — DAG 递归面（`engineFace: dag`）：同样的 session-node 语义，但由内核编译并冻结
  引擎面、返回 plan `tree` 投影、支持 `grants` 工具闭集与嵌套子计划；`dag_status` 另附 `waiting[]` 只读等待表。
- `dag_subplan_run` — 自适应编排：仅活跃 adaptive 节点会话可调用，在同一 run/journal 的子计划帧内递归执行 child plan
  （传 `plan` 或模板库 `template`），阻塞到子计划收口。
- `keeper_compose` / `keeper_learn` / `keeper_guard` — 工具化编排：把意图确定性组装成可执行 flow DSL（three-step /
  critic / fanout / custom / playbook）、从实际跑过的 run journal 固化与查询 playbook、查看工具层硬约束的状态与命中记录。
### 错误码（结构化，出现在 `error.code`）

`E_DSL_INVALID`（DSL/变量/schema 子集违规，含 `violations[]`） · `E_NODE_FAILED` · `E_TIMEOUT` ·
`E_OUTPUT_INVALID`（输出抽取/schema 校验失败） · `E_INPUT_INVALID` · `E_CANCELLED` ·
`E_SESSION_UNAVAILABLE`（无活 parent / provider 未注册） · `E_SESSION_START_FAILED` ·
`E_RUN_NOT_FOUND` · `E_RUN_EXISTS` · `E_RUN_LOCKED` · `E_JOURNAL_CORRUPTED` ·
`E_PREDECESSOR_FAILED` · `E_ENGINE_UNAVAILABLE` · `E_INTERNAL`

## 5. 流程 DSL（MVP 子集）

```jsonc
{
  "dslVersion": "0.1",                    // 可省；出现则必须 "0.1"
  "id": "demo.two-sessions",              // 必填 [A-Za-z0-9._-]{1,64}
  "name": "两个会话节点",
  "vars": { "topic": { "type": "string", "required": true } },
  "outputs": { "final": { "var": "nodes.B.output" } },   // 亦支持 "vars.x"
  "defaults": { "nodeTimeoutMs": 300000 },
  "limits": { "maxNodes": 8 },
  "nodes": [{
    "id": "A",                            // 必填 [A-Za-z0-9_-]{1,48}，run 内唯一
    "type": "session",                    // MVP 仅 session；其他 type 编译期 E_DSL_INVALID
    "label": "写初稿",
    "input": {
      "prompt": "… {{vars.topic}} / {{nodes.<id>.output}} / {{nodes.<id>.output.field}} …",
      "agentOptions": { "provider": "…", "model": "…" },   // 可选
      "timeoutMs": 300000                                  // 可选
    },
    "output": {
      "var": "draft",                     // 写回变量池；null/缺省 = 丢弃
      "schema": { "type": "object", "required": ["text"], "properties": { "text": { "type": "string" } } },
      "extract": "structured"             // structured(默认) | text
    },
    "retry": { "maxAttempts": 2, "on": ["E_OUTPUT_INVALID", "E_TIMEOUT"] }
  }],
  "edges": [{ "from": "A", "to": "B" }]   // 无条件边；条件边 when 未实现（见 §8）
}
```

- **节点输出 schema 必须落在 DSH 原生结构化输出子集内**：`type / oneOf / properties / required /
  additionalProperties / items / enum / const`（+ 注解 `description/title`）。`minLength/minimum/pattern/$ref…`
  **在两条引擎路径上都会被编译期拦截**：builtin 由内核编译期校验；`engine=flow-core` 由适配层
  `lib/tools.js#validateNativeOutputSchemas` 在**加载引擎/创建任何子会话之前**预检（A38），
  统一返回 `E_DSL_INVALID` + 含 `nodeId` 与具体 keyword 的 `violations[]`。
  覆盖两种 DSL 形状：docs/04 旧形 `nodes[].output.schema` 与 flow-core 原生形 `nodes[].config.outputSchema`。
- 输出抽取阶梯（硬优先）：`result.structured` → ```` ```json ```` 围栏块 → `FLOW_RESULT:` 哨兵行 →（`extract:'text'`）全文；
  抽不到 = `E_OUTPUT_INVALID`（可重试），**永不**用 LLM 猜。
- 调度：Kahn 拓扑序（tie-break = 节点定义顺序），MVP **串行**逐节点执行；无环/可达性/端点/悬空边在编译期校验。
- 模板未解析的占位符**原样保留**（便于发现拼写错误）。

## 6. 引擎接口（供 mvp-core 的 flow-core 对接）

`lib/core-adapter.js` 按以下契约加载 `flow-core`（候选路径 `index.js` / `src/index.js` /
`src/engine.js` / `engine.js`）：

```js
// flow-core 入口：
export function createEngine({ executor, config, log }) → {
  kind?: string,
  run({ flow, inputs, runId, parentAgent, cwd, storageDir, signal, engineKind }) → Promise<RunSnapshot>,
  resume({ runId, parentAgent, cwd, storageDir, signal, engineKind })          → Promise<RunSnapshot>,
  status({ runId, storageDir })                                                → Promise<RunSnapshot>,
  list({ storageDir, limit })                                                  → Promise<{runs, count, total}>,
}

// executor（本插件提供）= SessionExecutor：
executor.run(nodeSpec, input, scope) → Promise<{
  output?, structured?, sessionId?, stopReason?, error?: {code, message}
}>
// scope = { parentAgent, cwd, signal, runId, attempt, label, onSpawn(sessionId) }
```

形状不符/加载失败：`engine=auto` 时记录告警并回退 builtin；`engine=flow-core` 时 fail-closed
（工具返回 `E_ENGINE_UNAVAILABLE`）。`flow_run/flow_status/flow_list` 返回值与 journal `run/started`
都会记录 `engine: builtin|flow-core`。

**内核新鲜度（flow-core 加载路径）**：本 profile 的 HMR 不监听本工作区，Node ESM 缓存也不会因插件重装
自动清空外部相对 import。`lib/core-adapter.js` 在加载 flow-core 前会：
1) 若宿主 `hmr` 服务可用，调用 `hmr.evict(<flow-core 目录全部 .js 的文件 URL>)`；
2) 对入口 import 追加 `?v=<时间戳>` 强制重新求值；
3) 导入时计算入口文件 sha256，写入 `engineInfo`（形如 `{kind:'flow-core', entry, sha256, evicted, importedAt}`）。
`flow_run` 渲染首行显示 `engine=flow-core@<sha8>`，与磁盘冻结版 sha256 前缀一致即证明执行的是该版本；
本插件同时在 `<storageDir>/runs/<runId>.adapter.json` 写审计 sidecar（引擎选择/内核 sha256/caller session/cwd，
tmp+rename 原子写；flow-core 自有 journal 格式不被改写）。

## 7. 安装 / 卸载 / 更新

### 7.1 从 DSH 插件市场安装（推荐）

本仓库已作为社区条目登记在 awesome-dsh-plugin 清单里（slug `orphiczhou__dsh-flow-engine`）。
在 DSH 的插件市场页搜索 `dsh-flow-engine` 点安装即可；市场侧对没有 npm 包、也没有 Release tarball 的
条目会走源码安装（dshmarket `lib/sources.js` `installTargetFor` → `github:orphiczhou/dsh-flow-engine`），
安装目标就是本仓库根这个包，内核随包一起落地，无需额外配置。

命令行等价（在 DSH 会话里让 agent 用 dshmarket 工具安装，或在 profile 目录手动加依赖）：

```powershell
# 在 DSH profile 目录（例如 %USERPROFILE%\.dsh\profiles\desktop）
pnpm add github:orphiczhou/dsh-flow-engine
```

然后按 DSH 的插件启用流程把 `cordis.patch.yml` 的 insert 行写进 profile 配置（市场安装会自动完成），
重启会话或触发插件重载即可看到 `flow_*` 工具。

### 7.2 从源码本地安装（开发调试）

```powershell
git clone https://github.com/orphiczhou/dsh-flow-engine.git
# 在 DSH 会话里：plugin_manager action=install_bundle target=<clone 目录>
# → application: applied, warnings: []（profile 依赖写入 @local/dsh-flow-engine link:<bundle>）
```

卸载：

```
plugin_manager action=remove_bundle target=@local/dsh-flow-engine
```

**更新本地 link 包时必须 remove 后再 install**（同版本重装返回 `already-installed`）。若 profile 的
HMR 监听目录不含该工作区，磁盘改动不会自动让已加载模块失效；remove+install 是实测可行的重载路径
（未重启 GUI、未手工改 profile 文件）。journal 目录不会被卸载清除。

### 7.3 启用后的配置

`cordis.patch.yml` 里已带一份可直接用的缺省配置（`engine: flow-core`、`subagentProvider: spawn`、
`nodeTimeoutMs`/`maxNodes`/`maxRunMs` 帽）。要改的话见 §3 的键表；`engine` 改 `auto` 会在内核
形状不符时回退 builtin（`engine: flow-core` 则 fail-closed 报 `E_ENGINE_UNAVAILABLE`）。

## 8. 已验证 / 未验证（诚实清单）

### 已验证（真实 DSH 实例，2026-11-09）

| 项 | 证据 |
|---|---|
| 安装 | `evidence/integration/04-install-bundle.json`（`application: applied`, `warnings: []`） |
| 插件行激活 | `05-plugin-row-after.json`（`include:dsh-flow-engine`, enabled, fiberPhase=active） |
| 工具真实可见 | `05-tool-visibility.json`（Tool.listTools 含 4 个 flow_*，含完整参数 schema） |
| **端到端 flow_run（engine=builtin）** | `06-e2e-flow-run.json`：2 个 session 节点 A→B 均 succeeded；子会话 id `586d42b8-…` / `6f676d9c-…`；32.7s；结构化输出 A=`{answer:"2",confidence:0.99}`、B=`{verdict:"doubt",reason:…}` |
| **端到端 flow_run（engine=flow-core 冻结版，最终验收）** | `10-final-flow-core-e2e.json`：同一流程、同插件、同 profile；`engine=flow-core@7bb7a913`（sha256 与磁盘冻结版一致）；A/B 两个真实子会话 id `68d187f8-…` / `523ba6fe-…`；A 4015ms / B 4210ms；结构化输出按节点 schema 落 journal；journal `journal/R-int-004.jsonl`（18 条事件，flow-core hash 链）+ 本插件审计 sidecar `journal/R-int-004.adapter.json` |
| flow_status / flow_resume（flow-core） | `10-final-flow-core-e2e.json`：status=succeeded；已完成 run 再 resume → `alreadyCompleted`（节点 0ms、sessionId 不变、不重跑；flow-core 仅追加 run/resumed 留痕） |
| 两引擎行为对照（含早期版 vs 冻结版） | `11-comparison.md` |
| **A38 原生 outputSchema 守卫（flow-core 路径）** | `13-a38-native-schema-guard.json`：真机 `flow_run` 含 `minLength` 的 1 节点 flow → **立即** `E_DSL_INVALID`（`nodeId`+keyword 定位），不创建子会话、不写 journal；正常 minimal-e2e 未误伤（R-int-005 succeeded，flow-core@7bb7a913） |
| **B1/B2 安全加固（QA 阻断项）** | `14-b1-b2-hardening.json`：真机穿越 runId（`..\..\...`/`../../...`）→ `E_INVALID_ARGUMENT`、profile 下 0 个越界文件；QA 篡改 journal 副本 → `flow_status`/`flow_list`/`flow_resume` 均 `E_JOURNAL_CORRUPTED`（seq=9 payload hash 不匹配），不显示伪造 output；正常 flow R-int-006 未误伤 |
| journal 落盘 | `journal/R-int-002.jsonl`（builtin 9 条事件）+ `journal/R-int-003.flow-core.jsonl`（flow-core 17 条事件）+ 原子快照 `R-int-002.state.json` |
| flow_status / flow_list | `08-flow-status-list.json`（真实工具调用返回） |
| 离线单测 | `evidence/integration/02-preflight-offline-tests.txt`：5/5 通过（含 resume、fail-closed、schema 校验） |
| 代码重载路径 | `09-reload-and-first-failure.md`（remove+install） |

### 未验证 / 未实现（MVP 明确边界）

- **`engine=flow-core` 已用最终冻结版复跑（R-int-004，sha256 `7bb7a913…`，flow-core tests 全绿）**；
  早期版证据（R-int-003）保留在 `journal/R-int-003.flow-core.jsonl` 供对照。
- **DSH 原生 `outputSchema` 只支持 keyword 子集**：`type / oneOf / properties / required /
  additionalProperties / items / enum / const`（+ `description/title` 注解）。`minLength / minimum /
  maximum / pattern / $ref / allOf` 等**不被接受**——真机踩坑：传这些关键字会在 `startActivation` 时报
  `unsupported JSON schema: schema.properties.x.minLength is not a supported keyword`（见 09 记录）。
  **A38 修复后：两条引擎路径都提前拦截**——builtin 编译期校验；`engine=flow-core` 由适配层
  `lib/tools.js#validateNativeOutputSchemas`（复用 engine-builtin 的同一份白名单）在加载引擎前预检，
  返回 `E_DSL_INVALID` + `nodeId`/keyword 路径，且不创建任何子会话、不写 journal
  （真机证据：`evidence/integration/13-a38-native-schema-guard.json`）。
- **工具返回值必须是 lossless JSON**：`undefined`/function/NaN 等会被宿主拒绝
  （真机症状：`tool "flow_run" returned invalid output: value is not lossless JSON`，见 09）。
  本插件在 `lib/tools.js` 统一做 JSON 归一化；自研工具/扩展时同样要注意。
- builtin 引擎能力边界：仅 `session` 节点、仅串行、条件边/join/loop/judge/human_gate/subflow 未实现
  （`condition` 等 type 编译期拒绝）；无 adopt 探测、无跨进程 run 锁、无 token 预算、无后台 job、无 UI 画布。
- flow-core 引擎的能力边界以其 README/实现为准（本插件只做接口桥接与工具面，不改写内核语义）。
- **`delivery:'caller'` 的本地子会话会登记父会话 `subagent` catalog**（`dsh-subagent/README.md:123`：local creation
  appends a `subagent/catalog` fact **regardless of result delivery**；`manager.js:394-398` 本地无条件 establish；
  QA 在真机会话日志实测到 4 条 `flow:R-int-00x/A#1` 等 catalog fact）。此前"仅 parent 登记"的说法是误引
  `manager.js:434-436`（那是 `startExternal` 外部分支）。→ 节点会话**可在父会话子代理面板被观测**；
  `caller` 的真实差异是：不写父上下文、不要求持久化、无完成通知。
- 节点内多轮会话（`sendMessage`）未做：引擎不是 Agent，不能作消息 sender；MVP 每节点=一次性子会话。
- HMR 边界见 §7（更新需 remove+install）。
- 展示资源（locale/icon）已安装但**渲染效果未目验**（无浏览器控制）；Plugin Manager 中应显示
  “动态流程引擎 / Flow engine” 与原创图标。

## 9. 已知限制（DSH 宿主约束，来自源码/实测）

- **`maxActiveSubagents` 默认 8**（本 profile 配置为 20）：并行 session 节点超过容量会 `ACTIVATION_LIMIT_REACHED`，
  适配层映射为 `E_SESSION_UNAVAILABLE`；MVP 串行执行不受影响。
- **`maxDepth` 默认 1**（本 profile 配置为 3）：子会话不能再派子会话；嵌套流程/更深编排需调高。
- **`startActivation` 返回 `{childId, messageId?, result, dispose}`**；`stopReason ∈ completed|error|cancelled`，
  非 `completed` 映射 `E_NODE_FAILED`，`dispose()` 在 finally 必执行。
- 工具返回必须是 lossless JSON（本插件统一 JSON 归一化后再返回）。
- 节点 output schema 仅支持原生 structured output 子集（见 §5）。
- `flow_run`/`flow_resume` 缺省 `cwd`：2026-11-20 起为宿主会话工作目录（`ctx.workingDirectory.get(session)`，与存储根同源；退化 `exec.cwd`）——修复 desktop host 的 `exec.cwd`=profile 目录导致节点写盘落错位置的问题（发现B，台账 §8.9-2）。显式传 `cwd` 仍优先。
- resume 是“重试未完成节点”语义：不保证有副作用节点恰一次（见 `docs/04 §5.3`；flow-core 以自己的 resume 语义为准）。
- **runId / 路径安全（QA B1 加固）**：`flow_run/flow_status/flow_resume/flow_list` 的工具层校验 `runId`
  必须匹配 `^[A-Za-z0-9._-]{1,64}$`，并对 journal / `.adapter.json` 目标路径 `path.resolve` 后断言仍在
  `<storageDir>/runs` 内；违规返回 `E_INVALID_ARGUMENT` / `E_PATH_ESCAPE`，**不落盘、不读盘**。
  builtin 内核也做同一 runId 兜底。**残差**：flow-core 是冻结内核，其 CLI 直连（`--run-id`）仍有同类风险
  （QA R-01 同源），按计划 M2 修；插件工具层路径已封堵。
- **journal 完整性（QA B2 加固）**：`flow_status` / `flow_list` / `flow_resume` 读取前先做 hash 链校验
  （flow-core journal 用其公开 `verifyJournal(entries)`；由 core-adapter 挂到引擎实例，**不改冻结内核**）。
  篡改/断链 → `status: corrupted` + `E_JOURNAL_CORRUPTED`，**不渲染任何 output**；`flow_resume` 拒绝重放坏 journal。
  **残差**：builtin journal 无 hash 链 → 其篡改检测不覆盖（仅 flow-core 路径有链）；M2 为 builtin 补签名链。
- **journal 格式随引擎不同**：builtin 用本插件 JSONL 事件闭集；flow-core 用其自有 hash 链格式
  （`{v,seq,ts,run,event,payloadHash,prevHash,hash,payload}`，`run/created.payload.engineVersion`）。
  同一 `storageDir/runs/` 混放两种格式时，`flow_status/flow_list` 只能正确解析**当前引擎格式**的记录
  （切换引擎后旧 run 显示为 running/`?`，不是伪造成功）。**建议不同引擎用不同 storageDir。**
- flow-core 的 `engine` 字段：`flow_run` 快照带 `engine:"flow-core"`；其 journal 的 `run/created` 记录
  `engineVersion`（`run/started` 不含 `engine`，与 builtin 不同）。
- flow-core 对 `docs/04` 风格 DSL 会自动补 `__start/__end` 节点（`adaptLegacyFlow` 预期行为），
  因此快照节点数 = DSL 节点数 + 2。
- 外部 bundle 不能 import `@deepseek-ai/*`：本插件只用 node 内置 + 相对 import。

## 10. 测试命令（零 DSH 依赖）

```powershell
npm test                                  # 插件 698 例 + 内核 857 例
node --check index.js
node --test "test/*.test.mjs"             # 只跑插件侧（含真接线用例）
node --test "flow-core/test/*.test.js"    # 只跑内核侧
```

全部用例只依赖 Node 内置模块（`node:test` / `node:assert`），用 fake ctx 与真内核实例跑，
不需要 DSH 宿主、不需要网络。
## 11. builtin 与 flow-core 的行为差异（实测对照）

同一个 `examples/minimal-e2e.flow.json`、同一个已安装插件、同一 profile，只切换 `config.engine`：

| 维度 | builtin（R-int-002） | flow-core 冻结版（R-int-004，最终验收） |
|---|---|---|
| 引擎 | `lib/engine-builtin.js` | `flow-core/index.js`（sha256 `7bb7a913…`，`engineInfo.evicted=true`） |
| run 状态 / 耗时 | succeeded / 32.7s | succeeded / ≈8.2s（A 4015ms / B 4210ms） |
| 节点集合（快照） | A, B | A, B（内部 journal 有 `__start/__end`，快照层过滤） |
| session 节点 | A/B 真实子会话 | A/B 真实子会话（`68d187f8-…` / `523ba6fe-…`） |
| 结构化输出与变量传递 | 通过（模板注入 A→B） | 通过（flow-core legacy 翻译 + template） |
| journal 格式 | 本插件 JSONL（`{seq,ts,runId,type,payload}`） | flow-core 自有 hash 链（`{v,seq,ts,run,event,payloadHash,prevHash,hash,payload}`） |
| engine 审计字段 | `run/started.payload.engine="builtin"` | 快照 `engine=flow-core@<sha8>` + `engineInfo.sha256`；sidecar `<runId>.adapter.json` 记录引擎选择 |
| 状态快照 | `<runId>.state.json`（tmp+rename） | 无（journal+hash 链为真源；本插件写 adapter sidecar） |
| 调度/失败语义 | 串行、fail-fast + retry | 以 flow-core 内核为准（var/edge 事件更细；本次全成功） |

> 完整三组对照（builtin / flow-core 早期版 / flow-core 冻结版）与真实限制见
> `evidence/integration/11-comparison.md`。两者的 `flow_run` 返回值都带 `engine` 字段（flow-core 另带 sha256），
> 可直接审计本次 run 用的是哪个内核版本。
