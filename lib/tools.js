/**
 * 工具面：flow_run / flow_status / flow_resume / flow_list（原生 ToolDefinition 形态）。
 *
 * 形态依据（本机真实插件实测，见 evidence/integration）：
 *   - 外部 bundle 不能 import '@deepseek-ai/*'，只用 node 内置 + 相对 import；
 *   - ctx.tools.register({name, description, parameters(标准 JSON Schema), output:{schema,render}, execute})
 *   - execute(args, exec) 里 exec.agent 是发起本次工具调用的活 Agent（session 节点的 parent）。
 *   - 前台语义：flow_run 在工具调用内同步跑完，不注册后台 job。
 *   - M1/需求2「多流程并发」：同一插件实例内可同时运行多个 run（插件级全局上限 `config.maxConcurrentRuns`，
 *     缺省 5、整数 [1,10]、非法装载期 E_CONFIG_INVALID）；超限按 **FIFO 排队**等槽（排队中调用方 signal
 *     abort → E_RUN_CANCELLED，零副作用）。与内核 HB-7「单 run 内节点并发 maxConcurrency」是两个不同上限。
 *
 * M1/T4（ADR-011 / ADR-018 / docs/04 §18-D7）：
 *   - 存储根 `<runCwd>/.dsh-flow/`；**runCwd 只由宿主解析**（ctx.workingDirectory / exec.cwd），
 *     `flow_run.cwd` 只影响节点子会话 cwd，**不决定存储根**；
 *   - 每次调用前 B1 四层断言（`lib/storage-path.js`）：根来源校验 / runId 白名单 + 大小写折叠 /
 *     runs 与目标 realpath 同根 / 首写 wx + 拒 reparse → 违规不落盘、不创建会话；
 *   - 外部锚点（`lib/anchor-store.js`）：run/created 后 create、run/ended 后 finalize；
 *     读路径 hash 链 + 锚点交叉校验 → `integrity ∈ verified|unfinalized|unverified|corrupted|stale`；
 *     **只能渲染校验后投影**（corrupted / anchored 模式无锚点 → 不渲染 output、不显示 succeeded）。
 *   - 宿主无 storageDomain 服务 → 锚点能力降级（integrity 恒 unverified + `degraded:true` + 告警），
 *     不拒绝 run（用户决策 A，2026-11-09；登记于 evidence/m1/T4/README.md）。
 */
import path from 'node:path'
import { promises as fsp } from 'node:fs'

import { NATIVE_SCHEMA_KEYWORDS, collectUnsupportedSchemaKeywords } from './engine-builtin.js'
import { resolveStorageRoot, resolveRunTarget, resolveFlowPath } from './storage-path.js'
import { compareAnchorWithJournal } from './anchor-store.js'
// M1.2/T-4：flow_send 续接入口（纯函数化，读路径不写 journal；见 lib/continuation.js）。
import { createFlowSend, findSpawnedSessionId, MAX_MESSAGE_CHARS, renderThrown, snapshotHeader } from './continuation.js'
// URE/T-U28-P：节点工具白名单（U-ADR-015 强制点②的工具面接线）——guard registry（归属索引）+ 宿主 guard。
import { createGuardRegistry, shouldRetainGuardEntries } from './tool-allowlist.js'
// URE/T-U22（P-5）：读授权（list/status 归属过滤）纯函数——dag 面 run 只对归属方可读。
import { ownershipOf, canReadRun, readDeniedDetails, redactRunResult, REDACTED_NOTE } from './read-authz.js'
// URE/T-U35（D-08）：自适应节点子计划——模板从 T-U36 同一模板库读取、成功后按 saveAs 原子沉淀。
import { getPlaybook, savePlaybook, isFlowPlaybook } from './orch-playbook.js'

const MAX_OUTPUT_CHARS = 4_000

function isPlainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function truncate(text, limit = MAX_OUTPUT_CHARS) {
  if (typeof text !== 'string') return text
  return text.length > limit ? `${text.slice(0, limit)}… [truncated ${text.length - limit} chars]` : text
}

/** 输出摘要：字符串截断，对象转 JSON 后截断。 */
function outputSummary(value, limit = 600) {
  if (value === undefined) return undefined
  if (typeof value === 'string') return truncate(value, limit)
  try {
    return truncate(JSON.stringify(value), limit)
  } catch {
    return '[unserializable output]'
  }
}

/**
 * A38 预检（engine 无关，flow_run 进入任何引擎前执行）：
 * flow 里任何会被传给 DSH 原生 structured output 的 schema 必须落在
 * NATIVE_SCHEMA_KEYWORDS 白名单内（复用 lib/engine-builtin.js 的同一份常量，避免两份清单漂移）。
 * 覆盖两种 DSL 形状：
 *   - docs/04 旧形：nodes[].output.schema（builtin 与 flow-core legacy 适配器都接受）
 *   - flow-core 原生：nodes[].config.outputSchema（flow-core src/schema.js L526）
 * 失败返回带 nodeId + 路径 + keyword 的 violations；**绝不拖到 startActivation 才报错**。
 * @param {any} flow
 * @returns {string[]} violations（空数组 = 通过）
 */
export function validateNativeOutputSchemas(flow) {
  const violations = []
  const nodes = Array.isArray(flow?.nodes) ? flow.nodes : []
  for (const [index, node] of nodes.entries()) {
    const nodeId = typeof node?.id === 'string' && node.id !== '' ? node.id : `#${index}`
    const candidates = []
    if (node?.output?.schema !== undefined) {
      candidates.push([`nodes[${index}].output.schema (nodeId=${nodeId})`, node.output.schema])
    }
    if (node?.config?.outputSchema !== undefined) {
      candidates.push([`nodes[${index}].config.outputSchema (nodeId=${nodeId})`, node.config.outputSchema])
    }
    if (node?.config?.output?.schema !== undefined) {
      candidates.push([`nodes[${index}].config.output.schema (nodeId=${nodeId})`, node.config.output.schema])
    }
    for (const [schemaPath, schema] of candidates) {
      collectUnsupportedSchemaKeywords(schema, schemaPath, violations)
    }
  }
  return violations
}

function errorResult(code, message, extra = {}) {
  return toLosslessJson({ ok: false, status: 'failed', error: { code, message, ...extra } })
}

// ---------------------------------------------------------------------------
// URE/T-U22（P-5）：读授权（list/status 归属过滤）——dag 面 run 只对归属方可读。
// 判定纯函数在 lib/read-authz.js（ownershipOf / canReadRun / readDeniedDetails）；本节只做
// 工具面接线：调用方身份提取、祖先 run 归属归集（沿 parentRunId 链 best-effort 上溯）、
// 以及三处读工具共用的 authorizeRunRead 门（返回 null = 放行 / errorResult = 拒绝）。
// 读操作零副作用：拒绝路径不调 engine.status、不写 journal（错误经 errorResult 返回）。
// ---------------------------------------------------------------------------

/** 祖先 run 归属上溯上限（防长链 / 环）；超出按已收集部分继续判定（best-effort）。 */
const READ_AUTHZ_MAX_ANCESTORS = 8

/** node/spawned 事件名字面量（read-authz 不写死事件名，由接线处传入；内核哨兵用例锁漂移）。 */
const READ_AUTHZ_NODE_SPAWNED_EVENT = 'node/spawned'

/** node/settled 事件名字面量（fake/adopt 路径可能只落结算键的 sessionId——两键并集）。 */
const READ_AUTHZ_NODE_SETTLED_EVENT = 'node/settled'

/**
 * flow_list 归属过滤的取数放大扫描上限（F1，R1 异族复核 P1-1）：确有 dag 条目被剔除且结果不足 limit 时，
 * 逐次 requested × 2 重取（limit 钳制 ≤ 200，故上限 200 = 一次即达）；达到上限仍不足 → 返回已收集条目。
 */
const READ_AUTHZ_LIST_SCAN_CAP = 200

/**
 * 提取调用方会话 id（exec.agent.session；session.id 优先、header.id 次之——与
 * resolveCallerLineage 同口径）。取不到 → null（无身份：不拦截）。
 * @param {any} exec
 * @returns {string | null}
 */
function callerSessionIdOf(exec) {
  const session = exec?.agent?.session
  const header = isPlainObject(session?.header) ? session.header : null
  const id = firstNonEmptyString(
    typeof session?.id === 'string' ? session.id : null,
    typeof header?.id === 'string' ? header.id : null,
  )
  return id
}

/**
 * 沿 parentRunId 链归集祖先 run 的归属信息（规则 5；最近优先）。
 * 损坏 / 不可读的祖先级**不贡献归属**，但 best-effort 取其 run/created.payload.parentRunId 继续上溯
 * （读路径 inspectRunIntegrity 不写 journal；上限 READ_AUTHZ_MAX_ANCESTORS 级、visited 防环）。
 * 具名导出供契约用例锁定签名。
 * @param {(runId: string) => Promise<any>} inspectRunIntegrity
 * @param {string | null} parentRunId
 * @param {(message: string) => void} [log]
 * @returns {Promise<Array<{ runId: string, engineFace: string|null, initiatorSessionId: string|null, parentRunId: string|null, path: string|null, nodeSessionIds: string[] }>>}
 */
export async function collectAncestorOwnerships(inspectRunIntegrity, parentRunId, log = () => {}) {
  const ancestors = []
  const visited = new Set()
  let current = typeof parentRunId === 'string' && parentRunId.length > 0 ? parentRunId : null
  while (current !== null && ancestors.length < READ_AUTHZ_MAX_ANCESTORS && !visited.has(current)) {
    visited.add(current)
    let inspection = null
    try {
      inspection = await inspectRunIntegrity(current)
    } catch (error) {
      log(`read-authz: 祖先 run「${current}」读取失败（${renderThrown(error)}），该级不贡献归属`)
      inspection = null
    }
    const created = isPlainObject(inspection) && isPlainObject(inspection.created) ? inspection.created : null
    const payload = created !== null && isPlainObject(created.payload) ? created.payload : null
    if (payload !== null) {
      ancestors.push({ runId: current, ...ownershipOf({ createdPayload: payload, entries: Array.isArray(inspection.entries) ? inspection.entries : null, spawnedEvent: READ_AUTHZ_NODE_SPAWNED_EVENT, settledEvent: READ_AUTHZ_NODE_SETTLED_EVENT }) })
    }
    current = payload !== null && typeof payload.parentRunId === 'string' && payload.parentRunId.length > 0 ? payload.parentRunId : null
  }
  return ancestors
}

/**
 * 单 run 读授权门（三处读工具共用；返回 null = 放行 / errorResult 形态拒绝对象）。
 * 判定序（docs/18 §6 短路序 + Lead 裁定）：
 *   1. 目标非 dag 面 → 放行（flow 面 M1 行为零变化）；
 *   2. quick 判定（不动 sessionQuery）：调用方 sessionId 直比目标 initiator / 节点会话集合
 *      （无会话身份 → canReadRun 判 no-caller-identity → 放行，与 T-U20-P/T-U28-P「未提供不拦截」同口径）；
 *   3. quick 未命中 → 惰性解析调用方血缘（lineageMemo：flow_list 每次调用至多解析一次）；
 *      解析失败且规则 3/4 未命中 → 拒 E_SESSION_UNAVAILABLE（message 带 reason/step；T-U20-P 同口径）；
 *   4. 规则 5：沿 parentRunId 链最近优先比祖先 run 归属；
 *   5. 仍不归属 → 拒 E_PATH_ESCAPE（details = readDeniedDetails{attemptedRun, allowedPrefix, reason}）。
 * 零副作用：全程只读（inspectRunIntegrity / resolveCallerLineage 均读路径），拒绝不调 engine.status。
 * 具名导出供契约用例锁定签名。
 * @param {{ inspectRunIntegrity: (runId: string) => Promise<any>, exec: any, sessionQuery: any, inspection: { created?: { payload?: any } | null, entries?: any[] | null }, tool: string, runId: string, lineageMemo?: (() => Promise<{ ok: boolean, lineage?: string[], reason?: string, step?: string }>) | null, log?: (message: string) => void }} input
 * @returns {Promise<null | any>}
 */
export async function authorizeRunRead({ inspectRunIntegrity, exec, sessionQuery, inspection, tool, runId, lineageMemo = null, log = () => {} }) {
  const createdPayload = isPlainObject(inspection) && isPlainObject(inspection.created) ? inspection.created.payload : null
  const target = ownershipOf({
    createdPayload,
    entries: isPlainObject(inspection) && Array.isArray(inspection.entries) ? inspection.entries : null,
    spawnedEvent: READ_AUTHZ_NODE_SPAWNED_EVENT,
    settledEvent: READ_AUTHZ_NODE_SETTLED_EVENT,
  })
  if (target.engineFace !== 'dag') return null
  const sessionId = callerSessionIdOf(exec)
  const quick = canReadRun({ target, caller: { sessionId, chain: null, skipAncestors: true } })
  if (quick.allowed) return null
  // 惰性血缘：quick 未命中才解析（flow_list 用 lineageMemo 复用同一次调用的解析结果）。
  const lineage = lineageMemo !== null && lineageMemo !== undefined ? await lineageMemo() : await resolveCallerLineage(exec, sessionQuery)
  if (lineage === null || lineage === undefined || lineage.ok !== true) {
    const reason = lineage?.reason ?? 'unknown'
    const step = lineage?.step ?? 'unknown'
    return errorResult(
      'E_SESSION_UNAVAILABLE',
      `flow: ${tool} 无法解析调用方会话血缘，无法判定 run「${runId}」归属（read-authz）：${reason}（step: ${step}）`,
    )
  }
  const chain = Array.isArray(lineage.lineage) && lineage.lineage.length > 0 ? lineage.lineage : sessionId !== null ? [sessionId] : []
  const ancestorOwnerships = target.parentRunId !== null ? await collectAncestorOwnerships(inspectRunIntegrity, target.parentRunId, log) : []
  const verdict = canReadRun({ target, caller: { sessionId, chain, ancestorOwnerships } })
  if (verdict.allowed) return null
  return errorResult(
    'E_PATH_ESCAPE',
    `flow: ${tool} 拒绝读取 run「${runId}」：调用方会话不在该 run 的归属范围内（read-authz: ${verdict.reason}）`,
    readDeniedDetails({ runId, target, reason: verdict.reason }),
  )
}

/** 编译类错误一次列全的 violations 上限（防超大流程把工具返回撑爆；超出截断并标记）。 */
const ERROR_DETAILS_MAX_LIST = 200

/**
 * A62（M1/T1）：具名错误直通。
 * 引擎/内核抛出的 FlowError 自带 `code`（如 E_RUN_LOCKED）时，工具层**不得**包装成 E_INTERNAL；
 * 只有无 code 的意外异常才回落 E_INTERNAL。code 形状白名单防止把任意字符串塞进 error.code。
 *
 * 2026-12-03 / A1 线 F-4（台账 §8.22）：FlowError.details 一并透出（具名直通的自然延伸）。
 * 旧实现只取 code/message → 例如 flow_resume 的 E_RUN_NOT_SUSPENDED 丢掉 details.gateId、
 * 编译类 FlowError 丢掉一次列全的 violations。约束：details 永不覆盖 code/message；调用方显式 extra
 * （如 runId）优先；列表类字段截断到 ERROR_DETAILS_MAX_LIST 并标 `truncated`。
 * 注：flow-core 编译失败通常「返回 failed 快照」而非抛错，那条路径见 hoistErrorViolations/renderRunSnapshot。
 */
/**
 * C8/C9：best-effort 读引擎 run 状态（工具路径抛异常后用）。同步/异步返回都兼容；**任何失败 → null**
 * （绝不抛——finally 里调用）。非普通对象 request / 非对象快照 / status 非字符串 → null。status 统一小写
 * （引擎快照状态值为小写）。
 *
 * C9（Lead 验收发现）：真实适配层签名是 `status(request)` 且解构 `{ runId, storageDir }`
 * （`flow-core/index.js` `async status(request = {})`；builtin 兜底 `lib/engine-builtin.js`
 * 同为 `{ runId, storageDir }`）——字符串实参会得到 `runId === undefined` → `{ status: 'unknown' }`，
 * 导致 C8 判定恒「保留」。因此本函数收 request 对象并原样透传，两个调用点
 * （flow_resume / dag_run 的 finally）都传 `{ runId, storageDir: storage.root }`。
 * 具名导出供契约用例（test/ure-tool-allowlist.test.mjs [26]）锁定签名。
 */
export async function readRunStatusQuietly(engine, request) {
  try {
    if (!isPlainObject(request)) return null
    const snapshot = await engine.status(request)
    return isPlainObject(snapshot) && typeof snapshot.status === 'string' ? snapshot.status.toLowerCase() : null
  } catch {
    return null
  }
}

function errorResultFromThrown(error, fallbackCode, messagePrefix, extra = {}) {
  const thrownCode = typeof error?.code === 'string' ? error.code : null
  const code = thrownCode !== null && /^[A-Z][A-Z0-9_]{1,63}$/.test(thrownCode) ? thrownCode : fallbackCode
  const { code: _detailsCode, message: _detailsMessage, ...details } = isPlainObject(error?.details) ? error.details : {}
  for (const key of Object.keys(details)) {
    const value = details[key]
    if (Array.isArray(value) && value.length > ERROR_DETAILS_MAX_LIST) {
      details[key] = value.slice(0, ERROR_DETAILS_MAX_LIST)
      details[`${key}Truncated`] = value.length
    }
  }
  return errorResult(code, `${messagePrefix}: ${error?.message ?? String(error)}`, { ...details, ...extra })
}

/** 把引擎版本信息挂到快照（模型可见 render 会显示 `flow-core@<sha8>`）。 */
function attachEngineInfo(snapshot, engine) {
  if (snapshot === null || typeof snapshot !== 'object') return snapshot
  if (engine?.engineInfo !== undefined) snapshot.engineInfo = engine.engineInfo
  return snapshot
}

// ===================== M1/T8（docs/04 ADR-012）：permTier / callerOrigin ceiling =====================

/**
 * 节点会话索引（插件内存态）：`nodeSessionId → {runId, nodeId, attempt, tier}`。
 *
 * 来源 = 引擎 `onNodeSessionSpawned` 钩子（flow-core `engine.js#_invokeExecutor.onSpawned` 内调用）。
 * 用途 = `flow_run` 入口解析 `callerTier`（节点会话内新起的 run 不得高于父 run 档位，HB-4）；
 * run 收口后清理（SUSPENDED 返回也清理 → 后续嵌套调用保守 safe，不放大）。
 */
export function createNodeSessionRegistry() {
  /** @type {Map<string, { runId: string, nodeId: string, attempt: number, tier: 'safe'|'relaxed' }>} */
  const entries = new Map()
  /** @type {Map<string, Set<string>>} */
  const runSessions = new Map()

  /** 引擎 spawn 钩子（同步、零 I/O；失败不影响 run）。 */
  function onSpawned(info) {
    if (!isPlainObject(info) || typeof info.sessionId !== 'string' || info.sessionId === '') return
    const runId = typeof info.runId === 'string' ? info.runId : ''
    if (runId === '') return
    const tier = info.tier === 'relaxed' ? 'relaxed' : 'safe'
    entries.set(info.sessionId, { runId, nodeId: info.nodeId, attempt: info.attempt, tier })
    if (!runSessions.has(runId)) runSessions.set(runId, new Set())
    runSessions.get(runId).add(info.sessionId)
  }

  /** sessionId → 所属 run 的档位记录（未命中 null）。 */
  function resolve(sessionId) {
    if (typeof sessionId !== 'string' || sessionId === '') return null
    return entries.get(sessionId) ?? null
  }

  /** run 收口/返回时清理该 run 的所有子会话索引（防长期驻留内存膨胀）。 */
  function cleanup(runId) {
    const sessions = runSessions.get(runId)
    if (sessions === undefined) return
    for (const sessionId of sessions) entries.delete(sessionId)
    runSessions.delete(runId)
  }

  return { onSpawned, resolve, cleanup, size: () => entries.size }
}

/**
 * 解析调用方来源/档位上限（ADR-012 规则 2：`callerOrigin` 取自 `exec.agent` 的会话来源）。
 *
 * 来源判定（DSH 0.2.2-rc.1 SessionHeader，`dsh-session/lib/types/index.js`）：
 *   - `header.origin === 'subagent'` 或 `header.delegationDepth > 0` → **subagent**；
 *   - 否则 → user（顶层用户会话，无 ceiling）；
 *   - header 不可读 → 保守按 unknown（无 ceiling，但绝不放宽）。
 * 档位上限：命中本插件节点会话索引 → 父 run 的 flowTier；未命中且 origin=subagent → **保守 safe**。
 *
 * @param {any} exec 工具调用上下文（`exec.agent` 由宿主注入）
 * @param {ReturnType<typeof createNodeSessionRegistry>|null} [registry]
 * @returns {{ origin: 'user'|'subagent'|'unknown', supervisor: boolean, sessionId: string|null, callerTier: 'safe'|'relaxed'|null, owningRunId: string|null }}
 */
export function resolveCallerProvenance(exec, registry = null) {
  const agent = exec?.agent
  const session = agent?.session
  const header = isPlainObject(session?.header) ? session.header : isPlainObject(session) ? session : null
  const sessionId = firstNonEmptyString(
    typeof session?.id === 'string' ? session.id : null,
    typeof header?.id === 'string' ? header.id : null,
  )
  const rawOrigin = typeof header?.origin === 'string' ? header.origin : null
  const delegationDepth = header?.delegationDepth
  const isSubagent = rawOrigin === 'subagent' || (Number.isSafeInteger(delegationDepth) && delegationDepth > 0)
  const isSupervisor = rawOrigin === 'supervisor' || agent?.role === 'supervisor'
  const origin = isSupervisor ? 'supervisor' : isSubagent ? 'subagent' : session === undefined || session === null ? 'unknown' : 'user'
  const record = registry !== null && registry !== undefined ? registry.resolve(sessionId) : null
  let callerTier = record !== null && record !== undefined ? /** @type {'safe'|'relaxed'} */ (record.tier) : null
  // 未解析来源的 subagent → 保守 ceiling=safe（封"节点会话新起 relaxed run"攻击链）
  if (callerTier === null && origin === 'subagent') callerTier = 'safe'
  return {
    origin: /** @type {'user'|'subagent'|'unknown'} */ (origin),
    supervisor: isSupervisor,
    sessionId,
    callerTier,
    owningRunId: record?.runId ?? null,
  }
}

/** 首个非空字符串（trim 后）。 */
function firstNonEmptyString(...values) {
  for (const value of values) {
    if (typeof value === 'string' && value.trim() !== '') return value.trim()
  }
  return null
}

/**
 * 引擎审计 sidecar：`<root>/runs/<runId>.adapter.json`（tmp+rename 原子写）。
 * 调用方必须传入已经 resolveRunTarget() 校验过的绝对 file 路径（B1：不在函数内自行 path.join）。
 * flow-core 的 journal 是其自有格式（hash 链），本插件不改写它；引擎选择与内核 sha256 记在 sidecar 里。
 * 失败不影响 run（审计增强，非主链路）。
 */
async function writeEngineSidecar({ file, runId, engine, tool, callerSessionId, cwd }) {
  if (typeof file !== 'string' || file === '' || typeof runId !== 'string' || runId === '') return
  const tmp = `${file}.tmp-${process.pid}-${Date.now().toString(36)}`
  try {
    await fsp.mkdir(path.dirname(file), { recursive: true })
    await fsp.writeFile(
      tmp,
      `${JSON.stringify(
        {
          runId,
          tool,
          engine: engine?.kind ?? 'unknown',
          engineInfo: engine?.engineInfo ?? null,
          callerSessionId: callerSessionId ?? null,
          cwd: cwd ?? null,
          at: new Date().toISOString(),
        },
        null,
        2,
      )}\n`,
      'utf8',
    )
    await fsp.rename(tmp, file)
  } catch {
    /* sidecar 是审计增强，不阻断 run */
  }
}

/**
 * DSH 工具返回值必须是 `lossless JSON`（无 undefined/function/NaN 等）。
 * 引擎快照内部大量可选字段为 undefined，返回模型前统一做一次 JSON 归一化。
 */
function toLosslessJson(value) {
  try {
    return JSON.parse(JSON.stringify(value === undefined ? null : value))
  } catch {
    return null
  }
}

// ===================== M1/需求2：多流程并发（插件级跨 run 上限 + FIFO 信号量） =====================

/**
 * URE/T-U06（docs/16 U-R20 / docs/17 FR-U16；字段口径 = 内核 T-U02 `queuedAt` 槽位 jsdoc）：
 * run 级排队等待观测——**只读派生，不写 journal**。
 * - `queuedAt`：进入插件执行槽 FIFO 的时刻（毫秒；内核冻结于 `run/created.payload.queuedAt`；未排队 = null）
 * - `startedAt`：起点参考（毫秒或 ISO 字符串）。首选账本 `run/started.ts`（见 queueObservationFromJournal）；本函数的入参形态只做回落——内核快照 `startedAt`（= 引擎 runStart，与 run/started 毫秒级接近（本次观测差 1–3ms，属观测值而非不变量））。
 * - `queuedMs = max(0, startedAt − queuedAt)`；未排队 = 0；`startedAt` 不可得或「确知排队过但时间源失效」= null（未知，不编造）。
 * @param {{ queuedAt?: number | null, startedAt?: number | string | null, queued?: boolean }} observation
 * @returns {{ queuedAt: number | null, queuedMs: number | null }}
 */
export function resolveQueueObservation({ queuedAt, startedAt, queued } = {}) {
  if (!Number.isFinite(queuedAt)) {
    return { queuedAt: null, queuedMs: queued === true ? null : 0 }
  }
  const start = typeof startedAt === 'string' ? Date.parse(startedAt) : startedAt
  if (!Number.isFinite(start)) return { queuedAt, queuedMs: null }
  return { queuedAt, queuedMs: Math.max(0, start - queuedAt) }
}

/** 时间源取值防御：抛错 / 非有限数 → null。 */
function stampOf(now) {
  try {
    const value = now()
    return Number.isFinite(value) ? value : null
  } catch {
    return null
  }
}

/**
 * 账本派生的排队观测（flow_run 排队过之后 / flow_status / flow_resume **三面同源**）：
 * - `queuedAt`：`run/created.payload.queuedAt`（内核 T-U02 槽位；引擎未冻结时回落调用方实测值 `fallback.queuedAt`）
 * - 起点链：首选账本 `run/started.ts`；`run/started` 缺失时以 `run/created.ts` 作**下界兜底**（只会低估、不虚增）；账本无 `queuedAt` 时回落槽位实测值
 * - 读面不用 resume 快照的 `startedAt`（resume 会重置 runStart，会虚增等待时长）。
 */
export function queueObservationFromJournal(entries, fallback = {}) {
  const list = Array.isArray(entries) ? entries : []
  const created = list.find((entry) => journalEntryEvent(entry) === 'run/created')
  const started = list.find((entry) => journalEntryEvent(entry) === 'run/started')
  const recorded = created?.payload?.queuedAt
  return resolveQueueObservation({
    queuedAt: Number.isFinite(recorded) ? recorded : fallback.queuedAt,
    startedAt: Number.isFinite(started?.ts)
      ? started.ts
      : Number.isFinite(created?.ts)
        ? created.ts
        : fallback.startedAt,
    queued: fallback.queued,
  })
}

/** 读面（flow_status / flow_resume）：只认账本（`inspection.entries`）。 */
function queuedObservationOf(inspection) {
  return queueObservationFromJournal(inspection?.entries)
}

/** URE/T-U28-P（R8）：安全读账本（文件缺失/损坏/异常 → null；成功 → entries 数组）。 */
async function safeReadJournal(journalFile) {
  try {
    const read = await readJournalEntries(journalFile)
    if (read.missing === true || read.error !== undefined) return null
    return read.entries ?? []
  } catch {
    return null
  }
}

/** URE/T-U28-P（R8）：从账本 entries 提取 run/created.payload 的 grants / toolsAllowed（读不到 → 空对象，省略两键不伪造）。 */
function grantsFromLedgerRead(entries) {
  const list = Array.isArray(entries) ? entries : []
  const created = list.find((entry) => journalEntryEvent(entry) === 'run/created')
  const payload = isPlainObject(created?.payload) ? created.payload : null
  if (payload === null) return {}
  const info = {}
  if (Array.isArray(payload.grants)) info.grants = payload.grants
  if (Array.isArray(payload.toolsAllowed)) info.toolsAllowed = payload.toolsAllowed
  return info
}

/** 模型可见文本：排队过才渲染一行（未排队不加行，避免噪声）。 */
function renderQueueObservation(snapshot) {
  const queuedAt = snapshot?.queuedAt
  if (!Number.isFinite(queuedAt)) return ''
  let at = String(queuedAt)
  try {
    at = new Date(queuedAt).toISOString()
  } catch {
    /* 超出 Date 值域：退回毫秒原值 */
  }
  const waited = Number.isFinite(snapshot.queuedMs) ? `${snapshot.queuedMs}ms` : 'unknown'
  return `queue: waited ${waited} in run slot queue (queuedAt=${at})`
}

/** 跨 run 并发上限缺省值（用户口径「暂时设置为 5」）。 */
const DEFAULT_MAX_CONCURRENT_RUNS = 5
/** 跨 run 并发上限硬帽（配置越界 fail-closed；与 HB-7 单 run 内节点并发 maxConcurrency 无关）。 */
const MAX_CONCURRENT_RUNS_CAP = 10

/**
 * 归一化 `maxConcurrentRuns`（缺省 5；必须是整数且 ∈[1,10]）。
 * fail-closed：非法配置在 `createFlowTools` 装配期同步抛 `E_CONFIG_INVALID`（不静默钳制）。
 * index.js#normalizeConfig 接线后同规则双保险（本函数在其缺失时兜底，保证不回归）。
 * @param {any} config
 * @returns {number}
 */
function normalizeMaxConcurrentRuns(config) {
  const raw = config?.maxConcurrentRuns
  if (raw === undefined || raw === null) return DEFAULT_MAX_CONCURRENT_RUNS
  if (!Number.isInteger(raw) || raw < 1 || raw > MAX_CONCURRENT_RUNS_CAP) {
    const error = new Error(
      `E_CONFIG_INVALID: maxConcurrentRuns must be an integer in [1, ${MAX_CONCURRENT_RUNS_CAP}] (default ${DEFAULT_MAX_CONCURRENT_RUNS}); got ${JSON.stringify(raw)}`,
    )
    error.code = 'E_CONFIG_INVALID'
    throw error
  }
  return raw
}

/**
 * 插件级并发槽位（FIFO 信号量；同一插件的 flow_run / flow_resume 共享一个实例）。
 *
 * 语义（M1/需求2）：
 *  - 空槽 → 立即授予，返回 `{queued:false, release}`；
 *  - 满槽 → 按到达顺序 **FIFO 排队**，拿到槽后返回 `{queued:true, release}`；
 *  - 排队中调用方 `signal` abort → 出队并以 `E_RUN_CANCELLED` 拒绝（**零副作用**：不建 journal、不跑节点）；
 *  - `release()` 幂等；释放后直接把槽交给队首（不空转），并清理 waiter 的 abort 监听（无泄漏）。
 *
 * URE/T-U06（docs/16 U-R20 / docs/17 FR-U16）：排队过的授予带 `queuedAt`（进入 FIFO 的时刻，毫秒）。
 * 时间源 = 入参 `now`（缺省 `Date.now`；createFlowTools 传引擎时钟域）。**只观测**：不改排队 / 授予 / 取消语义。
 *
 * @param {{ limit: number, log?: (message: string) => void, now?: () => number }} options
 * @returns {{
 *   acquire: (request: { tool: string, runId: string, signal?: AbortSignal | null }) => Promise<{ queued: boolean, queuedAt: number | null, release: () => void }>,
 *   stats: () => { active: number, queued: number, limit: number },
 * }}
 */
export function createRunSlots({ limit, log = () => {}, now = () => Date.now() }) {
  if (!Number.isInteger(limit) || limit < 1 || limit > MAX_CONCURRENT_RUNS_CAP) {
    const error = new Error(`E_CONFIG_INVALID: run slot limit must be an integer in [1, ${MAX_CONCURRENT_RUNS_CAP}]; got ${JSON.stringify(limit)}`)
    error.code = 'E_CONFIG_INVALID'
    throw error
  }
  let active = 0
  /** @type {Array<{ tool: string, runId: string, signal: AbortSignal | null, resolve: Function, reject: Function, onAbort: Function | null }>} */
  const queue = []

  /** 解绑 waiter 的 abort 监听（出队/授予/拒绝时统一清理）。 */
  function detach(waiter) {
    if (waiter.onAbort !== null && waiter.signal !== null) {
      try {
        waiter.signal.removeEventListener('abort', waiter.onAbort)
      } catch {
        /* AbortSignal 形状防御：解绑失败不影响主流程 */
      }
      waiter.onAbort = null
    }
  }

  /** 构造一次授予（release 幂等；释放后交给队首）。 */
  function makeSlot(waiter) {
    let released = false
    return {
      queued: waiter.queued === true,
      // URE/T-U06：只有真的排过队才有入队时刻（直接拿到槽 = null）
      queuedAt: waiter.queued === true && Number.isFinite(waiter.queuedAt) ? waiter.queuedAt : null,
      release: () => {
        if (released) return
        released = true
        active = Math.max(0, active - 1)
        log(`flow slots: release ${waiter.tool} ${waiter.runId} (active=${active}/${limit}, queued=${queue.length})`)
        while (active < limit && queue.length > 0) {
          const next = queue.shift()
          if (next.signal !== null && next.signal.aborted) {
            // 已由 abort 处理器拒绝（防御性二次检查，避免把槽交给已取消的 waiter）
            detach(next)
            continue
          }
          active += 1
          detach(next)
          log(`flow slots: grant ${next.tool} ${next.runId} (active=${active}/${limit}, queued=${queue.length})`)
          next.resolve(makeSlot(next))
          break
        }
      },
    }
  }

  return {
    acquire({ tool, runId, signal = null }) {
      const waiter = { tool, runId, signal, resolve: () => {}, reject: () => {}, onAbort: null, queued: false, queuedAt: null }
      if (active < limit) {
        active += 1
        waiter.queued = false
        log(`flow slots: acquire ${tool} ${runId} (active=${active}/${limit})`)
        return Promise.resolve(makeSlot(waiter))
      }
      waiter.queued = true
      // URE/T-U06：入队时刻；时间源抛错 / 非有限数 → null（不编造，返回体记未知）
      waiter.queuedAt = stampOf(now)
      return new Promise((resolve, reject) => {
        waiter.resolve = resolve
        waiter.reject = reject
        const abort = () => {
          const index = queue.indexOf(waiter)
          if (index < 0) return // 已授予/已拒绝：abort 不再生效
          queue.splice(index, 1)
          detach(waiter)
          const error = new Error(
            `${tool} ${runId} 排队等待执行槽时被调用方取消（maxConcurrentRuns=${limit}，queued=${queue.length}）`,
          )
          error.code = 'E_RUN_CANCELLED'
          error.details = { runId, tool, queued: true, maxConcurrentRuns: limit }
          log(`flow slots: abort queued ${tool} ${runId} (active=${active}/${limit}, queued=${queue.length})`)
          reject(error)
        }
        waiter.onAbort = abort
        if (signal !== null) {
          if (signal.aborted) {
            abort()
            return
          }
          signal.addEventListener('abort', abort, { once: true })
        }
        queue.push(waiter)
        log(`flow slots: queue ${tool} ${runId} (active=${active}/${limit}, queued=${queue.length})`)
      })
    },
    stats: () => ({ active, queued: queue.length, limit }),
  }
}

/**
 * URE/T-U34（D3，R2）：插件级执行槽共享上下文——`createFlowTools` 与 `createDagTools` 可共用**同一个**
 * FIFO 槽位池（同一 `maxConcurrentRuns` 上限、同一引擎时钟域缓存），使 flow_run 与 dag_run 共队列。
 * 不传 `shared` 时 `createFlowTools` 自建一份（既有行为与返回值逐字节不变）；
 * `index.js` 装配时显式创建一份传入两个工厂，实现 D3 共池。纯搬移自 createFlowTools 内部（T-U06 形状）。
 * @param {{ config?: any, log?: (message: string) => void }} [options]
 */
export function createRunSlotContext({ config, log = () => {} } = {}) {
  // M1/需求2（多流程并发）：插件级全局跨 run 并发上限（缺省 5，整数 [1,10]；非法 → 装载期 E_CONFIG_INVALID）。
  const maxConcurrentRuns = normalizeMaxConcurrentRuns(config)
  // URE/T-U06（docs/16 U-R20 / docs/17 FR-U16）：入队时刻取**引擎时钟域**（与 journal ts / 快照 startedAt 同源）。
  // 引擎尚未解析（首个 run 取槽后 engineResolver.get() 未返回的窄窗口）或引擎无 clock（builtin 兜底）→ 回落 Date.now()
  // （生产两侧同为系统时钟）。只读观测，不改排队 / 授予 / 取消语义。
  /** 最近一次解析成功的引擎（由各工厂的 resolveEngine 写入；供 engineNow 取引擎时钟）。 */
  const engineRef = { engine: null }
  const engineNow = () => {
    const clock = engineRef.engine?.clock
    return typeof clock?.now === 'function' ? clock.now() : Date.now()
  }
  const runSlots = createRunSlots({ limit: maxConcurrentRuns, log, now: engineNow })
  // URE/T-U28-P（R3）：dag 面节点会话归属索引——由 `spawnHookFor(face)` 与 provenance registry 同源灌入，
  // 供宿主 `ctx.tools.guard`（`createToolGuard`）做调用方侧/目标侧归属判定。`index.js` 装配时同一份
  // shared 传给 flow/dag 两工厂与 guard，实现「一次登记、三处消费」。SUSPENDED 的 dag run 保留条目（R10）。
  const guardRegistry = createGuardRegistry()
  return { maxConcurrentRuns, engineRef, engineNow, runSlots, guardRegistry }
}

/**
 * URE/T-U34（D3，R2）：调用级共享助手（执行槽获取 / 存储根解析 / 锚点能力 / 读完整性 / finalize 锚点 /
 * requireParent）——原为 `createFlowTools` 闭包私有，本任务**纯搬移**到模块级工厂（不改逻辑、不改错误码与文案），
 * 供 `createFlowTools` 与 `createDagTools` 各自实例化（flow 面与 dag 面同款行为）。
 * @param {{ config: any, log: (message: string) => void, ports: any, runSlots: any, maxConcurrentRuns: number }} options
 */
function createCallHelpers({ config, log, ports, runSlots, maxConcurrentRuns }) {
  /**
   * 获取执行槽（FIFO）。排队中被调用方 `exec.signal` 取消 → 返回可直接 return 的错误结果（E_RUN_CANCELLED）。
   * 必须在创建 journal/run **之前**调用：排队 abort 时零副作用（不落 journal、不建会话）。
   * @param {{ tool: string, runId: string, exec: any }} request
   * @returns {Promise<{ slot?: { queued: boolean, queuedAt: number | null, release: () => void }, error?: any }>}
   */
  async function acquireRunSlot({ tool, runId, exec }) {
    try {
      const slot = await runSlots.acquire({ tool, runId, signal: exec?.signal ?? null })
      return { slot }
    } catch (error) {
      const thrownCode = typeof error?.code === 'string' ? error.code : null
      const code = thrownCode !== null && /^[A-Z][A-Z0-9_]{1,63}$/.test(thrownCode) ? thrownCode : 'E_RUN_CANCELLED'
      log(`${tool} ${runId} aborted while queued: ${error?.message ?? String(error)}`)
      return {
        error: errorResult(code, `${tool} ${runId}: ${error?.message ?? String(error)}`, {
          runId,
          tool,
          queued: true,
          maxConcurrentRuns,
        }),
      }
    }
  }

  /** 本次调用的存储根解析（host 解析 runCwd + ADR-011 三优先级 + 根来源校验）。 */
  function resolveCallStorage(exec) {
    const host = resolveHostCwd(exec, ports.workingDirectory)
    const resolved = resolveStorageRoot({ config, hostCwd: host.cwd, hostCwdSource: host.source })
    if (resolved.ok !== true) return { error: resolved.error }
    return { ...resolved, hostCwd: host.cwd, hostCwdSource: host.source }
  }

  function storageRecord(storage) {
    return {
      root: storage.root,
      rootRealpath: storage.rootRealpath,
      runCwd: storage.runCwd,
      runCwdSource: storage.runCwdSource,
      dirname: storage.dirname,
      configSource: storage.source,
    }
  }

  /** 锚点能力状态（缺失 store → 降级；服务在但 open 失败 → unavailable=fail-closed）。 */
  async function anchorAvailability() {
    if (!ports.anchorStore) {
      return { mode: 'degraded', reason: 'anchor store 未装载（宿主无 storageDomain 服务）' }
    }
    try {
      const state = await ports.anchorStore.availability()
      return state?.mode ? state : { mode: 'degraded', reason: 'anchor availability 形状异常' }
    } catch (error) {
      return { mode: 'unavailable', reason: `anchor availability 探测失败：${error?.message ?? String(error)}` }
    }
  }

  const DEFAULT_DEGRADED_INTEGRITY = Object.freeze({
    state: 'unverified',
    degraded: true,
    reasons: ['宿主未提供 storageDomain（锚点能力降级：integrity 恒 unverified，可见降级）'],
  })

  /**
   * 读路径完整性：B2 hash 链 + entry.run/单 run-created + 外部锚点交叉校验（ADR-011/ADR-018）。
   * 返回 { ok, code?, reason?, integrity, targets, entries, created, journalMissing }。
   */
  async function inspectRunIntegrity(engine, storage, runId) {
    const targets = resolveRunTarget({ root: storage.root, runId, create: false })
    if (targets.ok !== true) {
      return { ok: false, code: targets.error.code, reason: targets.error.message, integrity: { state: 'corrupted', reasons: [targets.error.message] } }
    }
    const read = await readJournalEntries(targets.journalFile)
    if (read.missing === true) {
      return {
        ok: true,
        journalMissing: true,
        targets,
        integrity: { state: 'unverified', reasons: ['journal 缺失（无 run 数据）'] },
      }
    }
    if (read.error !== undefined) {
      return { ok: false, code: 'E_JOURNAL_CORRUPTED', reason: read.error, targets, integrity: { state: 'corrupted', reasons: [read.error] } }
    }
    const entries = read.entries ?? []
    if (entries.length === 0) {
      return { ok: false, code: 'E_JOURNAL_CORRUPTED', reason: 'journal 为空', targets, integrity: { state: 'corrupted', reasons: ['journal 为空'] } }
    }

    // 读路径绑定校验（ADR-011 B1 第 3 层 / HB-6）
    const badRun = entries.find((entry) => journalEntryRun(entry) !== runId)
    if (badRun !== undefined) {
      const reason = `journal entry.run 与 runId 不一致（实际 ${String(journalEntryRun(badRun))}）`
      return { ok: false, code: 'E_JOURNAL_CORRUPTED', reason, targets, entries, integrity: { state: 'corrupted', reasons: [reason] } }
    }
    const createdEntries = entries.filter((entry) => journalEntryEvent(entry) === 'run/created')
    if (createdEntries.length !== 1) {
      const reason = `单 run 必须恰好 1 条 run/created（实际 ${createdEntries.length} 条）`
      return { ok: false, code: 'E_JOURNAL_CORRUPTED', reason, targets, entries, integrity: { state: 'corrupted', reasons: [reason] } }
    }
    const created = createdEntries[0]

    // B2：hash 链校验（flow-core journal 才有；builtin 历史格式无链 → 走降级标记）
    const first = entries[0]
    const hashChain = isPlainObject(first) && typeof first.hash === 'string' && typeof first.payloadHash === 'string'
    if (hashChain) {
      if (typeof engine?.verifyJournal !== 'function') {
        return { ok: false, code: 'E_JOURNAL_CORRUPTED', reason: '引擎未提供 verifyJournal，无法校验 hash 链', targets, entries, integrity: { state: 'corrupted', reasons: ['无法校验 hash 链'] } }
      }
      let verified
      try {
        verified = engine.verifyJournal(entries)
      } catch (error) {
        const reason = `verifyJournal threw: ${error?.message ?? String(error)}`
        return { ok: false, code: 'E_JOURNAL_CORRUPTED', reason, targets, entries, integrity: { state: 'corrupted', reasons: [reason] } }
      }
      if (verified !== null && typeof verified === 'object' && verified.ok === false) {
        const broken = verified.firstBroken
        const reason = broken !== undefined ? `seq=${broken.seq}: ${broken.reason}` : 'hash chain verification failed'
        return {
          ok: false,
          code: 'E_JOURNAL_CORRUPTED',
          reason,
          firstBroken: broken,
          targets,
          entries,
          integrity: { state: 'corrupted', reasons: [reason], verified: false },
        }
      }
    } else {
      return {
        ok: true,
        targets,
        entries,
        created,
        integrity: {
          state: 'unverified',
          degraded: true,
          reasons: ['journal 无 hash 链（builtin 历史格式；非 flow-core 交付路径），无法做 B2 校验'],
        },
      }
    }

    // 外部锚点交叉校验（ADR-018）
    const last = entries[entries.length - 1]
    const ended = [...entries].reverse().find((entry) => journalEntryEvent(entry) === 'run/ended')
    const facts = {
      journalExists: true,
      entries,
      lastSeq: typeof last?.seq === 'number' ? last.seq : null,
      lastHash: typeof last?.hash === 'string' ? last.hash : null,
      status: ended?.payload?.status ?? null,
      flowHash: created?.payload?.flowHash ?? null,
      rootRealpath: created?.payload?.storage?.rootRealpath ?? created?.payload?.storage?.root ?? null,
    }
    const anchorAvailabilityState = await anchorAvailability()
    if (anchorAvailabilityState.mode === 'degraded' || anchorAvailabilityState.mode === 'disabled') {
      return {
        ok: true,
        targets,
        entries,
        created,
        integrity: { ...DEFAULT_DEGRADED_INTEGRITY, reasons: [anchorAvailabilityState.reason ?? DEFAULT_DEGRADED_INTEGRITY.reasons[0]] },
      }
    }
    if (anchorAvailabilityState.mode === 'unavailable') {
      return {
        ok: true,
        targets,
        entries,
        created,
        integrity: { state: 'unverified', anchorUnavailable: true, reasons: [anchorAvailabilityState.reason ?? '锚点不可用'] },
      }
    }
    let anchorRead
    try {
      anchorRead = await ports.anchorStore.read(runId)
    } catch (error) {
      anchorRead = { mode: 'unavailable', anchor: null, reason: `anchor.read 失败：${error?.message ?? String(error)}` }
    }
    const compare = compareAnchorSafely(anchorRead?.anchor ?? null, facts)
    const integrity = {
      state: compare.integrity,
      reasons: compare.reasons ?? [],
      anchorRef: anchorRead?.anchor?.anchorRef ?? created?.payload?.anchorRef ?? null,
      anchorState: anchorRead?.anchor?.state ?? null,
    }
    if (compare.integrity === 'corrupted') {
      return {
        ok: false,
        code: 'E_ANCHOR_MISMATCH',
        reason: compare.reasons.join('; '),
        targets,
        entries,
        created,
        integrity,
      }
    }
    return { ok: true, targets, entries, created, integrity }
  }

  /** compareAnchorWithJournal 的防御性包装（domain 读回来形状异常不抛）。 */
  function compareAnchorSafely(anchor, facts) {
    try {
      // 延迟 import 避免循环：anchor-store 纯函数无副作用，直接静态 import 亦可；此处用模块级函数引用。
      return compareAnchorWithJournal({ anchor, facts })
    } catch (error) {
      return { integrity: 'corrupted', reasons: [`锚点比对异常：${error?.message ?? String(error)}`] }
    }
  }

  /** 收口后写 finalize 锚点；失败 → unverified-tail（不改写 run 结果）。 */
  async function finalizeAnchor(storage, runId, snapshot, targets) {
    const anchorAvailabilityState = await anchorAvailability()
    if (anchorAvailabilityState.mode !== 'anchored') {
      return { state: 'unverified', degraded: anchorAvailabilityState.mode !== 'unavailable', reasons: [anchorAvailabilityState.reason ?? '锚点未启用'] }
    }
    const read = await readJournalEntries(targets.journalFile)
    if (read.missing === true) {
      return { state: 'unverified', degraded: true, reasons: ['journal 缺失，无终态锚'] }
    }
    const entries = read.entries ?? []
    const last = entries[entries.length - 1]
    const finalized = await ports.anchorStore.finalize(runId, {
      lastSeq: typeof last?.seq === 'number' ? last.seq : null,
      lastHash: typeof last?.hash === 'string' ? last.hash : null,
      status: snapshot?.status ?? 'unknown',
    })
    if (finalized?.ok !== true) {
      log(`flow_${snapshot?.runId ?? runId}: anchor.finalize 失败 → unverified-tail（${finalized?.reason ?? 'unknown'}）`)
      return { state: 'unverified-tail', reasons: [`anchor.finalize 失败：${finalized?.reason ?? 'unknown'}`] }
    }
    return { state: 'verified', anchorRef: finalized.anchor?.anchorRef ?? null, anchor: finalized.anchor ?? null }
  }

  function requireParent(exec) {
    if (!exec?.agent) throw new Error('E_SESSION_UNAVAILABLE: flow_* tools require a calling agent (exec.agent is undefined)')
    return exec.agent
  }

  return {
    acquireRunSlot,
    resolveCallStorage,
    storageRecord,
    anchorAvailability,
    inspectRunIntegrity,
    finalizeAnchor,
    requireParent,
    DEFAULT_DEGRADED_INTEGRITY,
  }
}

// ===================== M1/T4：存储根 / B1 / 锚点 =====================

/** 宿主解析 runCwd（ADR-011：ctx.workingDirectory.get(session) 或 exec.cwd；flow_run.cwd 不参与）。 */
function resolveHostCwd(exec, workingDirectory) {
  const session = exec?.agent?.session
  if (workingDirectory) {
    try {
      if (session !== undefined && typeof workingDirectory.get === 'function') {
        const dir = workingDirectory.get(session)
        if (typeof dir === 'string' && dir.trim() !== '') return { cwd: dir, source: 'workingDirectory' }
      }
      if (typeof workingDirectory.defaultDirectory === 'string' && workingDirectory.defaultDirectory !== '') {
        return { cwd: workingDirectory.defaultDirectory, source: 'workingDirectory' }
      }
    } catch {
      /* 服务形状防御：退回 exec.cwd */
    }
  }
  if (typeof exec?.cwd === 'string' && exec.cwd !== '') return { cwd: exec.cwd, source: 'exec.cwd' }
  return { cwd: null, source: null }
}

/** 读 journal 原始 entries（缺失/损坏返回结构化结果，不抛）。 */
async function readJournalEntries(file) {
  let raw
  try {
    raw = await fsp.readFile(file, 'utf8')
  } catch (error) {
    if (error?.code === 'ENOENT') return { missing: true }
    return { error: `read journal failed: ${error?.message ?? String(error)}` }
  }
  const entries = []
  const lines = raw.split('\n')
  for (let index = 0; index < lines.length; index += 1) {
    const line = lines[index].trim()
    if (line === '') continue
    try {
      entries.push(JSON.parse(line))
    } catch {
      return { error: `journal corrupted at line ${index + 1}: not valid JSON` }
    }
  }
  return { entries }
}

/** journal 记录字段兼容：flow-core 用 run/event，builtin 历史格式用 runId/type。 */
function journalEntryRun(entry) {
  return entry?.run ?? entry?.runId
}

function journalEntryEvent(entry) {
  return entry?.event ?? entry?.type
}

/** B2 失败返回：status=corrupted，不带任何 output/nodes output。 */
function corruptedResult(runId, integrity) {
  return toLosslessJson({
    ok: false,
    runId,
    status: 'corrupted',
    error: {
      code: integrity?.code ?? 'E_JOURNAL_CORRUPTED',
      message: `journal/anchor integrity check failed for run ${runId}: ${integrity?.reason ?? (integrity?.reasons ?? []).join('; ') ?? 'unknown'}`,
      journalPath: integrity?.journalFile ?? integrity?.targets?.journalFile ?? null,
      firstBroken: integrity?.firstBroken ?? null,
      integrity: integrity?.integrity ?? null,
    },
    integrity: integrity?.integrity ?? { state: 'corrupted', reasons: integrity?.reason ? [integrity.reason] : [] },
    nodes: [],
    outputs: null,
  })
}

/**
 * A1 线 F-9（2026-12-03，台账 §8.22）：锚点未落的可行动提示——区分「run 刚创建、锚点尚未写入」的启动竞态
 * 与持续性缺失。**错误码与 fail-closed 语义不变**（仍不渲染 output、仍 E_RUN_UNANCHORED），只把"疑似损坏"
 * 的措辞改成可行动的两种情形。
 * @param {object} inspection inspectRunIntegrity 的返回（含 created=run/created 条目，ts 为引擎时钟毫秒）
 */
/** run/created 距今毫秒数；ts 不是真实 epoch（注入时钟的离线夹具）、缺失或时钟非有限 → null。 */
function runAgeMs(inspection) {
  const createdTs = Number(inspection?.created?.ts)
  if (!Number.isFinite(createdTs) || createdTs <= 1e12) return null
  const age = Date.now() - createdTs
  return Number.isFinite(age) ? Math.max(0, age) : null
}

function unverifiedHint(inspection) {
  const reasons = inspection?.integrity?.reasons ?? []
  const ageMs = runAgeMs(inspection)
  const base = `外部锚点缺失或不可校验（${reasons.length > 0 ? reasons.join('; ') : 'anchor missing'}）`
  if (ageMs !== null && ageMs < 10_000) {
    return `${base}；run 创建于 ${ageMs}ms 前——锚点在 run/created 落账之后才写入，属启动竞态：约 1–2 秒后重试即可，无需重建 run`
  }
  return `${base}；run 创建于 ${ageMs === null ? '未知时间' : `${Math.round(ageMs / 1000)}s 前`}——不是启动竞态且不会自愈：检查 anchor 配置 / storageDomain 是否可用、锚点存储是否被清理；需要输出请在新 runId 上重跑`
}

/** anchored 模式无锚点/不可校验时的"不渲染"返回（ADR-018：不显示 succeeded、不渲染 output）。 */
function unverifiedResult(runId, integrity) {
  const snapshot = integrity?.snapshot ?? {}
  const nodes = Array.isArray(snapshot.nodes)
    ? snapshot.nodes.map((node) => ({ ...node, output: undefined, outputs: undefined }))
    : []
  const ageMs = runAgeMs(integrity)
  return toLosslessJson({
    ok: false,
    runId,
    status: 'unverified',
    error: {
      code: integrity?.code ?? 'E_RUN_UNANCHORED',
      message: `run ${runId} 未通过外部锚点校验，不渲染 output。${unverifiedHint(integrity)}`,
      integrity: integrity?.integrity ?? null,
      reasons: integrity?.integrity?.reasons ?? [],
      anchorState: integrity?.integrity?.anchorState ?? null,
      runAgeMs: ageMs,
      ...(ageMs !== null && ageMs < 10_000 ? { retryAfterMs: 1500 } : {}),
    },
    integrity: integrity?.integrity ?? { state: 'unverified' },
    nodes,
    outputs: null,
    journalPath: integrity?.targets?.journalFile ?? null,
  })
}

function runSnapshotForModel(snapshot) {
  if (snapshot === undefined || snapshot === null) return errorResult('E_INTERNAL', 'engine returned no result')
  const result = { ...snapshot, ok: snapshot.status === 'succeeded' }
  // 2026-12-03 / A1 线 F-4（台账 §8.22）：flow-core 编译失败是「返回 failed 快照」而非抛错，
  // 内核一次列全的 violations 藏在 error.details.violations（{path,message,code} 对象数组）里；
  // 提升到 error.violations（与 builtin 引擎同键、同契约：一次列全），details 原样保留不删。
  const hoisted = hoistErrorViolations(result.error)
  if (hoisted !== null) result.error = hoisted
  if (Array.isArray(result.nodes)) {
    result.nodes = result.nodes.map((node) => ({ ...node, output: outputSummary(node.output) }))
  }
  if (result.outputs !== undefined) {
    try {
      const text = JSON.stringify(result.outputs)
      if (text.length > 4_000) result.outputs = { truncated: true, preview: truncate(text, 4_000) }
    } catch {
      result.outputs = '[unserializable outputs]'
    }
  }
  return toLosslessJson(result)
}

/**
 * 失败快照的违规清单一次列全（A1 线 F-4，台账 §8.22）。
 * builtin 引擎：`error.violations` 字符串数组（engine-builtin.js validateFlow）；
 * flow-core：`error.details.violations` 对象数组（内核 validateFlowDefinition 一次列全；旧渲染只读前者
 * → 模型只见首条 message，试错 N 次才凑齐合法流程——A1 线 60 号意见 F-4 现象）。
 * 统一为 `error.violations`（上限 ERROR_DETAILS_MAX_LIST，超出标 violationsTruncated）；无则返回 null。
 * R2 去重（评审 reviewer-regress 2026-12-03）：flow-core 失败快照 details 里 violations 与 errors 是同一清单的两份拷贝，
 * 且 details.violations 不截断——模型面只留一份（`error.violations`，已截断），`details.errors` 与 `details.violations` 同值时移除。
 */
function hoistErrorViolations(error) {
  if (!isPlainObject(error)) return null
  if (Array.isArray(error.violations)) {
    // builtin 引擎（字符串数组）或已提升过的快照（runSnapshotForModel 先处理、render 再渲染）：同样施加列表上限；
    // 已带 violationsTruncated 的原样透传（截断提示不因二次处理丢失）。
    if (error.violations.length <= ERROR_DETAILS_MAX_LIST) {
      return error.violationsTruncated !== undefined ? { ...error, violations: error.violations } : null
    }
    return {
      ...error,
      violations: error.violations.slice(0, ERROR_DETAILS_MAX_LIST),
      violationsTruncated: error.violations.length,
    }
  }
  const details = isPlainObject(error.details) ? error.details : null
  const nested = details !== null && Array.isArray(details.violations) ? details.violations : null
  if (nested === null) return null
  const capped = nested.slice(0, ERROR_DETAILS_MAX_LIST)
  const trimmedDetails = { ...details, violations: capped }
  if (Array.isArray(details.errors) && JSON.stringify(details.errors) === JSON.stringify(details.violations)) delete trimmedDetails.errors
  return {
    ...error,
    details: trimmedDetails,
    violations: capped,
    ...(nested.length > ERROR_DETAILS_MAX_LIST ? { violationsTruncated: nested.length } : {}),
  }
}

/** 单条违规 → 模型可见一行：对象给 `path: message [code]`，字符串原样（builtin）。 */
function renderViolation(violation) {
  if (!isPlainObject(violation)) return `  - ${violation}`
  const where = typeof violation.path === 'string' ? violation.path : typeof violation.nodeId === 'string' ? `node ${violation.nodeId}` : '?'
  const code = typeof violation.code === 'string' ? ` [${violation.code}]` : ''
  return `  - ${where}: ${violation.message ?? JSON.stringify(violation)}${code}`
}

/** 渲染 run 快照（模型可见内容）。 */
/**
 * 读侧快照的模型可见文本（flow_run / flow_status / flow_resume / dag_run / dag_status 共用）。
 * `toolName` 只影响首行标签（2026-11-11 真机发现：flow_status 曾误显示 `flow_run` 标签，纯展示缺陷）。
 * E2E-FIX-1/F-4：`options.markUnexecutedPending === true`（**仅 dag_run / dag_status 传**）时，
 * 终态 run（四值闭集）里的 pending 节点显示为「未执行」——终态后不可能再执行的 pending 行对模型
 * 有误导性（真机 E2E 2026-12-15）。缺省（flow 三面不传）逐字保持旧行为。
 */
const TERMINAL_RENDER_STATUSES = new Set(['succeeded', 'failed', 'completed_with_errors', 'cancelled'])
/**
 * PR-04b（T-C6）：cycles 人类可读渲染（renderRunSnapshot 内联消费；所有 *_run/_status/_resume 渲染同源）。
 * 数据源两形状均兼容：
 * - dag_run 最终结果（engine status() 投影）：{regionId,status,traversals,iteration,backEdge:{maxTraversals},reason?}
 * - dag_status/flow_status（适配层 snapshotFromReplay）：{regionId,status,traversals,iterations?,iteration?,reason?}
 * 非数组/空数组 → []（flow 面与无回环 run 渲染输出零变化）。
 */
export function renderCycleLines(cycles) {
  if (!Array.isArray(cycles) || cycles.length === 0) return []
  return cycles.map((cycle) => {
    if (cycle === null || typeof cycle !== 'object') return ''
    const regionId = cycle.regionId !== undefined && cycle.regionId !== null ? String(cycle.regionId) : '?'
    const status = cycle.status === 'exited' ? 'exited' : 'active'
    const traversals = typeof cycle.traversals === 'number' && Number.isFinite(cycle.traversals) ? cycle.traversals : 0
    const maxTraversals =
      typeof cycle?.backEdge?.maxTraversals === 'number'
        ? cycle.backEdge.maxTraversals
        : typeof cycle.maxTraversals === 'number'
          ? cycle.maxTraversals
          : null
    const capText = maxTraversals !== null ? `/${maxTraversals}` : ''
    const parts = [`- cycle ${regionId} ${status} traversals=${traversals}${capText}`]
    if (status === 'exited' && typeof cycle.iterations === 'number') parts.push(`iterations=${cycle.iterations}`)
    if (typeof cycle.iteration === 'number') parts.push(`iteration=${cycle.iteration}`)
    if (typeof cycle.reason === 'string' && cycle.reason !== '') parts.push(`reason=${cycle.reason}`)
    return parts.join(' ')
  })
}

function renderRunSnapshot(snapshot, toolName = 'flow_run', options = {}) {
  if (snapshot === undefined || snapshot === null) return 'flow: no result'
  // URE/T-U22b（裁决 D6=B）：非归属方的脱敏返回体专用渲染——不含节点输出 / gate prompt / 存储路径；
  // 其余情形（redacted !== true）逐字维持 M1 渲染。
  if (snapshot.redacted === true) {
    const reason = typeof snapshot.readAuthz?.reason === 'string' ? snapshot.readAuthz.reason : 'unknown'
    const lines = [
      `${toolName} ${snapshot.runId ?? '?'}: ${snapshot.status ?? 'unknown'}`,
      `content-hidden: 内容已按归属隐藏（read-authz: ${reason}）`,
    ]
    for (const node of Array.isArray(snapshot.nodes) ? snapshot.nodes : []) {
      lines.push(`- ${node?.id ?? '?'} ${node?.status ?? 'unknown'}`)
    }
    for (const gate of Array.isArray(snapshot.gates) ? snapshot.gates : []) {
      const parts = [`- gate ${gate?.gateId ?? '?'} node=${gate?.nodeId ?? '?'} ${gate?.status ?? 'unknown'}`]
      if (gate?.decision !== undefined && gate?.decision !== null) parts.push(`decision=${gate.decision}`)
      if (typeof gate?.decisionSource === 'string') parts.push(`source=${gate.decisionSource}`)
      if (gate?.expired === true) parts.push('[expired]')
      lines.push(parts.join(' '))
    }
    if (snapshot.error !== undefined && snapshot.error !== null && typeof snapshot.error.code === 'string') {
      lines.push(`error: ${snapshot.error.code}`)
    }
    if (snapshot.alreadyCompleted === true) lines.push('note: run already completed; nothing to resume')
    return lines.join('\n')
  }
  // M1/T8（ADR-012 规则 6）：`flow_run` 模型可见文本首行固定 `[permTier=safe|relaxed]`，
  // relaxed 加 `[RELAXED]` 前缀（R2 M-04）。
  const flowTier =
    isPlainObject(snapshot.permTier) && typeof snapshot.permTier.flowTier === 'string'
      ? snapshot.permTier.flowTier
      : typeof snapshot.permTier === 'string'
        ? snapshot.permTier
        : null
  const permBanner = flowTier === 'relaxed' ? '[RELAXED] [permTier=relaxed]' : flowTier === 'safe' ? '[permTier=safe]' : null
  if (snapshot.error !== undefined && (snapshot.nodes === undefined || snapshot.nodes.length === 0)) {
    const withViolations = hoistErrorViolations(snapshot.error)
    const violations = Array.isArray(withViolations?.violations)
      ? withViolations.violations
      : Array.isArray(snapshot.error.violations)
        ? snapshot.error.violations
        : []
    return [
      ...(permBanner !== null ? [permBanner] : []),
      `flow ${snapshot.runId ?? '?'} failed: ${snapshot.error.code}: ${snapshot.error.message}`,
      ...violations.map(renderViolation),
      ...(withViolations?.violationsTruncated !== undefined ? [`  - … 另有 ${withViolations.violationsTruncated - violations.length} 条未显示（结构化结果同上限）`] : []),
    ].join('\n')
  }
  const engineTag = snapshot.engineInfo?.sha256
    ? `${snapshot.engine ?? '?'}@${String(snapshot.engineInfo.sha256).slice(0, 8)}`
    : snapshot.engine ?? '?'
  const nodeLines = (snapshot.nodes ?? []).map((node) => {
    const session = node.sessionId !== undefined ? ` session=${node.sessionId}` : ''
    const duration = node.durationMs !== undefined ? ` ${node.durationMs}ms` : ''
    const error = node.error !== undefined ? ` error=${node.error.code}` : ''
    const output = node.output !== undefined ? ` output=${outputSummary(node.output, 300)}` : ''
    // E2E-FIX-1/F-4：仅 dag 面（options 开关）+ run 已终态 → pending 节点行显示「未执行」。
    const statusText =
      options?.markUnexecutedPending === true && TERMINAL_RENDER_STATUSES.has(snapshot.status) && node.status === 'pending'
        ? '未执行'
        : node.status
    return `- ${node.id} [${node.type}] ${statusText}${session}${duration}${error}${output}`
  })
  const integrity = snapshot.integrity?.state !== undefined ? ` integrity=${snapshot.integrity.state}` : ''
  const gateLines = (Array.isArray(snapshot.gates) ? snapshot.gates : []).map((gate) => {
    const decision = gate.decision !== null && gate.decision !== undefined ? ` decision=${gate.decision}` : ''
    const source = gate.decisionSource !== null && gate.decisionSource !== undefined ? ` source=${gate.decisionSource}` : ''
    const expired = gate.expired === true ? ' [expired]' : ''
    return `- gate ${gate.gateId} node=${gate.nodeId} ${gate.status}${decision}${source}${expired} prompt=${outputSummary(gate.prompt, 160)}`
  })
  const lines = [
    `${toolName} ${snapshot.runId ?? '?'}: ${snapshot.status ?? '?'} (${snapshot.flowName ?? snapshot.flowId ?? 'flow'}, engine=${engineTag})${integrity}${flowTier !== null ? ` perm=${flowTier}` : ''}`,
    renderQueueObservation(snapshot),
    ...nodeLines,
    ...gateLines,
    // PR-04b（T-C6）：回环摘要行（dag 面含 cycles 时每域一行；flow 面恒无 cycles 键 → 零变化）。
    ...renderCycleLines(snapshot.cycles),
    snapshot.status === 'suspended'
      ? 'note: run is SUSPENDED waiting for human_gate; call flow_resume{runId, gate:{gateId, decision, approvalRef}} (approvalRef comes from the host approval channel)'
      : '',
    snapshot.outputs !== undefined && snapshot.outputs !== null ? `outputs: ${truncate(JSON.stringify(snapshot.outputs), 1500)}` : '',
    snapshot.journalPath !== undefined ? `journal: ${snapshot.journalPath}` : '',
    snapshot.storageRoot !== undefined ? `storage: ${snapshot.storageRoot}` : '',
    snapshot.error !== undefined ? `error: ${snapshot.error.code}: ${snapshot.error.message}` : '',
    snapshot.alreadyCompleted === true ? 'note: run already completed; nothing to resume' : '',
  ].filter((line) => line !== '')
  return [...(permBanner !== null ? [permBanner] : []), ...lines].join('\n')
}

/**
 * 创建 flow_* 工具定义数组。
 * @param {{
 *   engineResolver: {get: () => Promise<object>},
 *   config: { maxConcurrentRuns?: number, [key: string]: any },
 *   log: (message: string) => void,
 *   ports: {
 *     jobs?: boolean, timer?: boolean, sessionQuery?: boolean,
 *     workingDirectory?: any,      // ctx.workingDirectory（可选；缺失退回 exec.cwd）
 *     anchorStore?: any,           // lib/anchor-store.js createAnchorStore()（可选；缺失=降级）
 *     approvalPort?: any,          // lib/approval-port.js createApprovalPort()（M1/T7；缺失 → human_gate fail-closed）
 *   },
 * }} options
 */
export function createFlowTools({ engineResolver, config, log, ports = {}, subagents, sessionQuery, shared = null }) {
  // M1.2/T-4：flow_send 续接执行器（注入宿主 subagents.sendMessage / sessionQuery.readSession；
  // 缺失时工具仍注册，调用期 fail-closed E_SESSION_UNAVAILABLE——不 gate 注册，保持工具面计数稳定）。
  const flowSendExecutor = createFlowSend({ subagents, sessionQuery, log })
  // M1/T8（ADR-012 callerOrigin ceiling）：本 plugin 实例内的节点会话索引（引擎 onNodeSessionSpawned 灌入）。
  const nodeSessionRegistry = createNodeSessionRegistry()
  // URE/T-U34（D3，R2）：执行槽共享上下文。不传 `shared`（既有调用方/全部既有测试）→ 自建一份，
  // 行为与 T-U06 落地时逐字节一致（maxConcurrentRuns 装载期 E_CONFIG_INVALID 校验、engineNow 引擎时钟、
  // createRunSlots 槽位池全都在 createRunSlotContext 内原样发生）；index.js 装配时传入一份与 createDagTools
  // 共池（同一 maxConcurrentRuns 上限、同一 FIFO 队列、同一引擎时钟域）。
  const slotContext = shared ?? createRunSlotContext({ config, log })
  const { maxConcurrentRuns, engineRef, runSlots } = slotContext
  // URE/T-U28-P（R3）：flow 面节点会话灌入 guard registry（face='flow' → guard 只透传不裁决；面隔离 R11）。
  // provenance registry（callerOrigin 语义）既有行为一行不改，两表同一条引擎钩子同源灌入。
  const spawnHookForFlow = (info) => {
    nodeSessionRegistry.onSpawned(info)
    slotContext.guardRegistry.onSpawned(info, 'flow')
  }
  /** 统一的引擎解析入口（缓存最近一次解析成功的引擎，供 engineNow 取时钟）。 */
  async function resolveEngine() {
    const engine = await engineResolver.get()
    if (engine !== null && typeof engine === 'object') engineRef.engine = engine
    return engine
  }

  // URE/T-U34（R2）：以下助手原为本工厂闭包私有，已**纯搬移**至模块级 createCallHelpers（逻辑/错误码/文案
  // 逐字不变）；此处按（共享）槽位池实例化，保持 flow 面行为与既有测试期望完全一致。
  const {
    acquireRunSlot,
    resolveCallStorage,
    storageRecord,
    anchorAvailability,
    inspectRunIntegrity,
    finalizeAnchor,
    requireParent,
  } = createCallHelpers({ config, log, ports, runSlots, maxConcurrentRuns })

  const flowRun = {
    name: 'flow_run',
    description:
      'Run a declarative flow (DAG) in which every "session" node is a real DSH session. ' +
      'Pass an inline flow DSL object or a flowPath to a JSON file. The flow runs synchronously inside this tool call: ' +
      'session nodes are spawned as child sessions of this agent, their structured outputs validate against the node schema, ' +
      'and results flow to downstream node prompts through {{nodes.<id>.output}} templates. ' +
      'A JSONL journal is written under <runCwd>/.dsh-flow/ so a failed/incomplete run can be resumed with flow_resume.',
    parameters: {
      type: 'object',
      additionalProperties: false,
      properties: {
        flow: { type: 'object', additionalProperties: true, description: 'Inline flow DSL object (see README for the schema).' },
        flowPath: { type: 'string', description: 'Absolute or cwd-relative path to a flow DSL JSON file (mutually exclusive with flow).' },
        vars: { type: 'object', additionalProperties: true, description: 'Run input variables (checked against required vars in the flow DSL).' },
        runId: { type: 'string', description: 'Optional caller-chosen run id; defaults to an auto-generated R-<timestamp>-<rand>.' },
        cwd: { type: 'string', description: 'Working directory for child sessions; defaults to the calling session working directory (host workingDirectory service, same source as the storage root; falls back to exec.cwd). NOTE: never determines the storage root.' },
      },
    },
    output: {
      schema: { type: 'object' },
      render: (_args, value) => [{ type: 'text', text: renderRunSnapshot(value) }],
    },
    async execute(args, exec) {
      const storage = resolveCallStorage(exec)
      if (storage.error !== undefined) return errorResult(storage.error.code, storage.error.message, storage.error.details ?? {})
      // 发现B修复（2026-11-20，台账 §8.9-2）：缺省 cwd 不再直接取 exec.cwd/process.cwd()
      // （desktop host 的 exec.cwd 可能是 profile 目录 → v1 dogfood 节点写盘落 profile 的根因），
      // 改为与存储根同源的宿主会话工作目录 storage.runCwd（ctx.workingDirectory.get(session)
      // → defaultDirectory → exec.cwd 的 resolveHostCwd 链，绝对路径）→ journal runCwd 与节点实际 cwd 一致。
      const cwd =
        typeof args?.cwd === 'string' && args.cwd !== ''
          ? path.resolve(args.cwd)
          : storage.runCwd ?? exec?.cwd ?? process.cwd()
      const parentAgent = requireParent(exec)
      // M1/T8（ADR-012）：callerOrigin ceiling —— supervisor 永不能创建 run；subagent 未解析父 run → 保守 safe。
      const provenance = resolveCallerProvenance(exec, nodeSessionRegistry)
      if (provenance.supervisor === true) {
        log(`flow_run rejected: supervisor 不得创建 run（HB-4）session=${provenance.sessionId ?? '?'}`)
        return errorResult('E_PERM_DENIED', 'supervisor 不能创建 run（HB-4：自我提权链；supervisor 只能只读/建议）', {
          runId: typeof args?.runId === 'string' ? args.runId : undefined,
          hb: 'HB-4',
          callerOrigin: 'supervisor',
        })
      }

      // URE/T-U20c（U-30 判据闭合，Lead 裁定 2026-12-08）：单编排根是「活跃 dag 面 run」的性质，不是被调工具的面——
      // flow_run 同样把调用方身份交给内核守卫（调用方位于活跃 dag 面 run 子树内 → E_DAG_NESTED_ROOT，留痕落外层
      // dag 账本；flow 面外层 run / 无身份 / 挂起 / 已收口 → 不拦，M1 嵌套 run 语义不变）。
      // **尽力而为**（不同于 dag_run 的 fail-closed E_SESSION_UNAVAILABLE）：解析成功且血缘非空才传给引擎；
      // 解析失败 / 无身份（调用不来自会话，如测试、脚本）→ 不传、照旧执行（flow 面无会话头调用方行为不变）。
      // 位置 = supervisor 检查之后、任何只读预检 / acquireRunSlot 之前（占槽期间零 readSession；取槽 / 排队 / queuedAt 语义不变）。
      let flowCallerLineage = null
      try {
        const resolvedLineage = await resolveCallerLineage(exec, sessionQuery)
        if (resolvedLineage.ok === true && resolvedLineage.lineage.length > 0) {
          flowCallerLineage = resolvedLineage.lineage
        } else if (resolvedLineage.ok !== true) {
          log(`flow_run: caller lineage unavailable (${resolvedLineage.reason} @ ${resolvedLineage.step}); single-root guard not applied`)
        }
      } catch (error) {
        log(`flow_run: caller lineage resolution threw (${error?.message ?? String(error)}); single-root guard not applied`)
      }

      // flow 输入（inline / flowPath）+ 只读边界（ADR-011 §7）
      let flow = null
      /** @type {any} */
      let flowSource = { kind: 'inline' }
      if (isPlainObject(args.flow)) {
        flow = args.flow
      } else if (typeof args.flowPath === 'string' && args.flowPath !== '') {
        const resolvedPath = resolveFlowPath({
          flowPath: args.flowPath,
          runCwd: storage.runCwd ?? cwd,
          storageRootReal: storage.rootRealpath,
          flowPathRoots: Array.isArray(config?.flowPathRoots) ? config.flowPathRoots : undefined,
          maxBytes: config?.maxFlowPathBytes,
          allowUnc: config?.allowUnc === true,
        })
        if (resolvedPath.ok !== true) return errorResult(resolvedPath.error.code, resolvedPath.error.message)
        let raw
        try {
          raw = await fsp.readFile(resolvedPath.realPath, 'utf8')
        } catch (error) {
          return errorResult('E_FLOW_PATH_INVALID', `cannot read flow file ${resolvedPath.realPath}: ${error?.message ?? String(error)}`)
        }
        try {
          flow = JSON.parse(raw)
        } catch (error) {
          return errorResult('E_DSL_INVALID', `flow file ${resolvedPath.realPath} is not valid JSON: ${error?.message ?? String(error)}`)
        }
        flowSource = { kind: 'file', realPath: resolvedPath.realPath, sha256: resolvedPath.sha256, sizeBytes: resolvedPath.sizeBytes }
      } else {
        return errorResult('E_DSL_INVALID', 'flow_run requires either "flow" (inline JSON DSL) or "flowPath" (JSON file path)')
      }

      const runId =
        typeof args.runId === 'string' && args.runId !== ''
          ? args.runId
          : `R-${new Date().toISOString().replace(/[-:.TZ]/g, '').slice(0, 14)}-${Math.random().toString(36).slice(2, 6)}`

      // B1：runId 白名单 + 大小写折叠 + runs/realpath 同根 + 目标非 reparse；E_RUN_EXISTS 先于任何会话
      const targets = resolveRunTarget({ root: storage.root, runId, create: true })
      if (targets.ok !== true) {
        log(`flow_run rejected (B1 runId/path guard): ${runId} → ${targets.error.code}`)
        return errorResult(targets.error.code, targets.error.message, targets.error)
      }
      if (targets.journalExists === true) {
        return errorResult('E_RUN_EXISTS', `run "${runId}" 已存在 journal（禁止复用；续跑请用 flow_resume）`, {
          runId,
          journalPath: targets.journalFile,
        })
      }

      // A38：DSH 原生 outputSchema 白名单预检（engine 无关；在加载引擎/创建任何子会话之前 fail-closed）
      const schemaViolations = validateNativeOutputSchemas(flow)
      if (schemaViolations.length > 0) {
        log(`flow_run ${runId} rejected before execution (A38 native outputSchema guard): ${schemaViolations.length} violation(s)`)
        return {
          ...errorResult(
            'E_DSL_INVALID',
            'flow rejected before execution: output schema uses keywords DSH native structured output does not support',
            { violations: schemaViolations, rejectedBeforeSessionStart: true },
          ),
          runId,
        }
      }

      // 锚点能力（ADR-018 fails-closed：服务在但 open 失败 → 拒绝启动）
      const anchorAvailabilityState = await anchorAvailability()
      if (anchorAvailabilityState.mode === 'unavailable') {
        return errorResult('E_ANCHOR_UNAVAILABLE', `外部锚点不可用，拒绝启动 run：${anchorAvailabilityState.reason ?? 'storageDomain.open 失败'}`, {
          runId,
        })
      }
      const anchored = anchorAvailabilityState.mode === 'anchored'
      const anchorRef = anchored ? `${ports.anchorStore.domainName ?? 'flow_anchor'}:${runId}` : undefined

      // M1/需求2（多流程并发）：获取插件级执行槽（FIFO；排队中 exec.signal abort → E_RUN_CANCELLED，零副作用）。
      // 位置：只读预检全部通过之后、创建 journal/执行 run 之前（journal 由 engine.run 内部创建）。
      const slotAcquired = await acquireRunSlot({ tool: 'flow_run', runId, exec })
      if (slotAcquired.error !== undefined) return slotAcquired.error
      const slot = /** @type {{ queued: boolean, queuedAt: number | null, release: () => void }} */ (slotAcquired.slot)

      const engine = await resolveEngine()
      log(`flow_run ${runId} (engine=${engine.kind ?? '?'}, flow=${flow?.id ?? '?'}), storage=${storage.root}${anchored ? '' : ' [anchor=degraded]'}${slot.queued ? ' [queued]' : ''}`)
      const storageTrail = storageRecord(storage)
      try {
        const snapshot = await engine.run({
          flow,
          inputs: isPlainObject(args.vars) ? args.vars : {},
          runId,
          parentAgent,
          cwd,
          storageDir: storage.root,
          storage: storageTrail,
          flowSource,
          // URE/T-U06（docs/16 U-R20）：排队过才传——内核 T-U02 槽位冻结进 run/created.payload.queuedAt（未排队 → 内核记 null）
          ...(slot.queuedAt !== null ? { queuedAt: slot.queuedAt } : {}),
          ...(anchorRef !== undefined ? { anchorRef } : {}),
          // M1/T8（ADR-012 callerOrigin ceiling）：传入调用方来源/档位上限 + 节点会话索引钩子；
          // 引擎入口取 min(callerTier, declaredTier) 并冻结（未命中父 run 的 subagent → 保守 safe）。
          callerOrigin: provenance.origin === 'supervisor' ? 'unknown' : provenance.origin,
          ...(provenance.callerTier !== null ? { callerTier: provenance.callerTier } : {}),
          // URE/T-U20c：调用方身份透传（尽力而为——解析成功且血缘非空才传；判定与留痕只在内核，
          // E_DAG_NESTED_ROOT 经既有 errorResultFromThrown 具名直通，不包 E_INTERNAL）。
          ...(flowCallerLineage !== null ? { callerSessionId: flowCallerLineage[0], callerLineage: flowCallerLineage } : {}),
          // URE/T-U28-P（R3）：同一引擎钩子同源灌 provenance registry（callerOrigin 语义不变）+ guard registry（face='flow'）。
          onNodeSessionSpawned: spawnHookForFlow,
          // ADR-018：run/created 落账后、执行任何节点前写入 create 锚点；失败 → run 失败（零节点执行）。
          ...(anchored
            ? {
                onRunCreated: async (/** @type {any} */ info) => {
                  const created = await ports.anchorStore.create({
                    runId,
                    anchorRef,
                    rootRealpath: storage.rootRealpath,
                    runCwd: storage.runCwd,
                    flowHash: info?.flowHash ?? null,
                    flowSource,
                    // M1/T8（ADR-018 §545）：锚点绑定冻结后的 permTier/callerOrigin（防换绑/提权）
                    permTier: info?.permissions?.flowTier ?? null,
                    callerOrigin: info?.permissions?.callerOrigin ?? null,
                    lastSeq: info?.seq ?? null,
                    lastHash: info?.hash ?? null,
                  })
                  if (created.mode === 'unanchored') {
                    log(`flow_run ${runId}: anchor create 降级（${created.reason ?? 'unknown'}）`)
                  }
                },
              }
            : {}),
          signal: exec?.signal,
          engineKind: engine.kind ?? 'unknown',
          // M1/T7（ADR-014）：human_gate 裁决通道（宿主 approval 适配；缺失 → 内核 fail-closed E_APPROVAL_UNAVAILABLE）
          ...(ports.approvalPort !== undefined && ports.approvalPort !== null ? { approvalPort: ports.approvalPort } : {}),
        })
        attachEngineInfo(snapshot, engine)
        await writeEngineSidecar({
          file: targets.sidecarFile,
          runId: snapshot?.runId ?? runId,
          engine,
          tool: 'flow_run',
          callerSessionId: exec?.agent?.session?.id,
          cwd,
        })
        const integrity = await finalizeAnchor(storage, runId, snapshot, targets)
        const response = runSnapshotForModel(snapshot)
        // URE/T-U06：排队观测（返回体恒有 queuedAt / queuedMs 两键；数值自洽 queuedMs = max(0, run/started.ts − run/created.payload.queuedAt)，三面同源）
        let queueObservation = resolveQueueObservation({ queuedAt: slot.queuedAt, startedAt: snapshot?.startedAt, queued: slot.queued })
        if (slot.queuedAt !== null) {
          // 排队过才多读一次账本：与 flow_status / flow_resume 读面同源（run/created.payload.queuedAt + run/started.ts）；
          // 账本暂不可读 / 引擎未冻结 → 回落槽位实测值 + 快照 startedAt。
          try {
            const read = await readJournalEntries(targets.journalFile)
            if (read.missing !== true && read.error === undefined) {
              queueObservation = queueObservationFromJournal(read.entries, { queuedAt: slot.queuedAt, startedAt: snapshot?.startedAt, queued: slot.queued })
            }
          } catch {
            /* 账本暂不可读：回落槽位实测值 */
          }
        }
        return toLosslessJson({
          ...response,
          ...queueObservation,
          storageRoot: storage.root,
          storage: storageTrail,
          flowSource,
          ...(anchorRef !== undefined ? { anchorRef } : {}),
          integrity,
          anchor: anchored ? { state: integrity.state, anchorRef, domain: ports.anchorStore.domainName } : { state: 'degraded', reason: anchorAvailabilityState.reason },
        })
      } catch (error) {
        // URE/T-U06：错误返回不承诺 queuedAt / queuedMs 两键（取消早退与引擎抛错同口径；见 evidence/ure/P0/T-U06/README.md §6）。
        log(`flow_run ${runId} threw: ${error?.message ?? String(error)}`)
        // URE/T-U20c：FlowError.details 已带可用 runId（如 E_DAG_NESTED_ROOT 的**外层** dag run id）时不再用
        // 请求 runId 覆盖——extra 只兜底（同 dag_run 的 T-U20-P 口径，F7：非空字符串才抑制）。
        const thrownDetails = isPlainObject(error?.details) ? error.details : null
        const thrownRunId = thrownDetails !== null && typeof thrownDetails.runId === 'string' && thrownDetails.runId !== '' ? thrownDetails.runId : null
        return errorResultFromThrown(error, 'E_INTERNAL', 'flow_run failed', thrownRunId !== null ? {} : { runId })
      } finally {
        // M1/T8：run 返回/失败后清理节点会话索引（防长期驻留；SUSPENDED 也清理 → 后续嵌套调用保守 safe）。
        nodeSessionRegistry.cleanup(runId)
        // URE/T-U28-P（R10）：flow 面 run 一律清 guard 条目（guard 只透传 flow 面，无保留价值）。
        slotContext.guardRegistry.cleanup(runId)
        // M1/需求2：无论成功/失败/取消/SUSPENDED/异常，都归还跨 run 执行槽（挂起态不占执行槽）。
        slot.release()
      }
    },
  }

  const flowStatus = {
    name: 'flow_status',
    description:
      'Read a flow run snapshot from its JSONL journal without executing anything: run status, per-node status/sessionId/output, ' +
      'outputs, integrity (hash chain + external anchor), storage root and journal path. Reports degraded host ports when unavailable.',
    parameters: {
      type: 'object',
      additionalProperties: false,
      properties: {
        runId: { type: 'string', description: 'Run id returned by flow_run / flow_resume.' },
      },
      required: ['runId'],
    },
    output: {
      schema: { type: 'object' },
      render: (_args, value) => [{ type: 'text', text: renderRunSnapshot(value, 'flow_status') }],
    },
    async execute(args, exec) {
      const storage = resolveCallStorage(exec)
      if (storage.error !== undefined) return errorResult(storage.error.code, storage.error.message, storage.error.details ?? {})
      const engine = await resolveEngine()

      const inspection = await inspectRunIntegrity(engine, storage, args.runId)
      if (inspection.ok !== true) {
        log(`flow_status ${args.runId} rejected (integrity): ${inspection.code}: ${inspection.reason ?? 'unknown'}`)
        return corruptedResult(args.runId, inspection)
      }
      // URE/T-U22（P-5）：dag 面 run 归属过滤（integrity ok 之后、读快照之前；flow 面 / 无会话身份 →
      // authorizeRunRead 判 not-dag-face / no-caller-identity 直接放行，零额外 I/O；拒绝路径零副作用）。
      const readDenied = await authorizeRunRead({ inspectRunIntegrity: (ancestorRunId) => inspectRunIntegrity(engine, storage, ancestorRunId), exec, sessionQuery, inspection, tool: 'flow_status', runId: args.runId, log })
      if (readDenied !== null) {
        log(`flow_status ${args.runId} rejected (read-authz): ${readDenied?.error?.code ?? 'unknown'}: ${readDenied?.error?.reason ?? readDenied?.error?.message ?? 'not-in-scope'}`)
        return readDenied
      }
      const anchorAvailabilityState = await anchorAvailability()
      if (
        inspection.integrity?.state === 'unverified' &&
        inspection.integrity?.degraded !== true &&
        anchorAvailabilityState.mode === 'anchored'
      ) {
        return unverifiedResult(args.runId, inspection)
      }
      const snapshot = await engine.status({ runId: args.runId, storageDir: storage.root })
      attachEngineInfo(snapshot, engine)
      // URE/T-U06：排队观测只读透传（queuedAt 取自 journal run/created.payload；不写 journal）
      const queueObservation = queuedObservationOf(inspection)
      const integrity = inspection.integrity ?? { state: 'unverified' }
      // M1/T7（ADR-014 规则 4）：gates[] 由内核读侧投影（`expired` 为**只读派生标记**，本工具绝不写 journal）。
      const gates = Array.isArray(snapshot.gates) ? snapshot.gates : []
      // M1/T8（ADR-012 规则 6）：`flow_status.permTier` 形状 = {flowTier, effectiveNodes, callerOrigin, judgeRoute?}
      // （judgeRoute 由内核 createEngine 回显；缺失则省略）。读侧缺失/损坏 → 内核已强制 safe + permTierFallback。
      const permTier = isPlainObject(snapshot.permTier)
        ? {
            flowTier: snapshot.permTier.flowTier,
            effectiveNodes: isPlainObject(snapshot.permTier.effectiveNodes) ? snapshot.permTier.effectiveNodes : {},
            callerOrigin: snapshot.permTier.callerOrigin ?? snapshot.callerOrigin ?? 'unknown',
            ...(isPlainObject(snapshot.judgeRoute) ? { judgeRoute: snapshot.judgeRoute } : {}),
          }
        : null
      return toLosslessJson({
        ...runSnapshotForModel(snapshot),
        ...queueObservation,
        engine: snapshot.engine ?? engine.kind ?? 'unknown',
        engineInfo: snapshot.engineInfo ?? engine.engineInfo ?? { kind: engine.kind ?? 'unknown' },
        storageRoot: storage.root,
        journalPath: snapshot.journalPath ?? inspection.targets?.journalFile,
        // M1/T7：SUSPENDED 非终态（不得被当收口）；gates[] 供模型/用户看见待决门禁
        status: snapshot.status,
        suspended: snapshot.status === 'suspended',
        gates,
        // M1/T8 回显：permTier 形状 + callerOrigin（顶部兼容位）+ 冻结 fallback 标记（读侧派生，不写 journal）
        permTier,
        callerOrigin: permTier?.callerOrigin ?? snapshot.callerOrigin ?? null,
        ...(snapshot.permTierFallback !== undefined ? { permTierFallback: snapshot.permTierFallback } : {}),
        integrity,
        anchor: { state: integrity.state, anchorRef: integrity.anchorRef ?? null, mode: anchorAvailabilityState.mode },
        journalIntegrity: {
          verified: integrity.state === 'verified',
          state: integrity.state,
          reasons: integrity.reasons ?? [],
        },
        ports: {
          jobs: ports.jobs === true,
          timer: ports.timer === true,
          sessionQuery: ports.sessionQuery === true,
          approval: ports.approvalPort !== undefined && ports.approvalPort !== null
            ? (typeof ports.approvalPort.available === 'function' ? ports.approvalPort.available() === true : true)
            : false,
        },
      })
    },
  }

  const flowResume = {
    name: 'flow_resume',
    description:
      'Resume a flow run from its JSONL journal: succeeded/failed/skipped nodes keep their recorded outcome and are not re-executed; ' +
      'interrupted/running/pending nodes are retried ' +
      'in deterministic topological order. Verifies hash chain + external anchor before replaying (corrupted → E_JOURNAL_CORRUPTED; ' +
      'missing anchor in anchored mode → E_RUN_UNANCHORED). A run that already succeeded returns alreadyCompleted=true and does nothing. ' +
      'For a SUSPENDED run waiting on a human_gate, pass gate:{gateId, decision:"approve"|"reject"|"amend", approvalRef, rationale?, amendVars?}: ' +
      'approvalRef is mandatory and must come from the host approval channel outcome (E_GATE_APPROVAL_REQUIRED otherwise; models cannot self-approve).',
    parameters: {
      type: 'object',
      additionalProperties: false,
      properties: {
        runId: { type: 'string', description: 'Run id to resume.' },
        cwd: { type: 'string', description: 'Working directory for child sessions; defaults to the calling session working directory (host workingDirectory service, same source as the storage root; falls back to exec.cwd).' },
        gate: {
          type: 'object',
          additionalProperties: false,
          description:
            'human_gate decision (only for run.status=suspended). Recovered/reconciled decision, not a new approval: approvalRef must be a host approval outcome reference.',
          properties: {
            gateId: { type: 'string', description: 'Open gate id from flow_run/flow_status gates[] (mismatch → E_GATE_MISMATCH).' },
            decision: { type: 'string', enum: ['approve', 'reject', 'amend'], description: 'Decision to apply.' },
            approvalRef: {
              type: 'string',
              description: 'Host approval outcome reference issued by the approval channel (required; forged refs are rejected).',
            },
            rationale: { type: 'string', description: 'Optional human rationale (audit only).' },
            amendVars: {
              type: 'object',
              additionalProperties: true,
              description: 'Variables to amend (only decision="amend"; keys must be within the node amendVarWhitelist → else E_GATE_AMEND_DENIED).',
            },
          },
          required: ['gateId', 'decision'],
        },
      },
      required: ['runId'],
    },
    output: {
      schema: { type: 'object' },
      render: (_args, value) => [{ type: 'text', text: renderRunSnapshot(value, 'flow_resume') }],
    },
    async execute(args, exec) {
      const storage = resolveCallStorage(exec)
      if (storage.error !== undefined) return errorResult(storage.error.code, storage.error.message, storage.error.details ?? {})
      // 发现B修复（2026-11-20，台账 §8.9-2）：与 flow_run 同语义——缺省 cwd = 宿主会话工作目录
      // （storage.runCwd，与存储根同源），不再直接取 exec.cwd/process.cwd()。
      const cwd =
        typeof args?.cwd === 'string' && args.cwd !== ''
          ? path.resolve(args.cwd)
          : storage.runCwd ?? exec?.cwd ?? process.cwd()
      const parentAgent = requireParent(exec)
      const engine = await resolveEngine()

      const targets = resolveRunTarget({ root: storage.root, runId: args.runId, create: false })
      if (targets.ok !== true) return errorResult(targets.error.code, targets.error.message, targets.error)

      const inspection = await inspectRunIntegrity(engine, storage, args.runId)
      const anchorAvailabilityState = await anchorAvailability()
      if (inspection.ok !== true) {
        log(`flow_resume ${args.runId} rejected (integrity): ${inspection.code}: ${inspection.reason ?? 'unknown'}`)
        return corruptedResult(args.runId, inspection)
      }
      if (
        inspection.integrity?.state === 'unverified' &&
        inspection.integrity?.degraded !== true &&
        anchorAvailabilityState.mode === 'anchored'
      ) {
        log(`flow_resume ${args.runId} rejected: E_RUN_UNANCHORED（anchored 模式无锚点，不重放）`)
        return unverifiedResult(args.runId, inspection)
      }
      // 跨 root 不 resume（ADR-011 §8）；journal 缺失时仍交给引擎按既有语义返回（A62 兼容）
      if (inspection.created?.payload?.storage?.rootRealpath !== undefined) {
        const recordedRoot = inspection.created.payload.storage.rootRealpath
        const currentRoot = storage.rootRealpath
        const sameRoot =
          typeof recordedRoot === 'string' &&
          (process.platform === 'win32' ? recordedRoot.toLowerCase() === currentRoot.toLowerCase() : recordedRoot === currentRoot)
        if (!sameRoot) {
          return errorResult('E_STORAGE_ROOT_MISMATCH', `跨 storage 根 resume 被拒绝：journal root=${recordedRoot}，当前 root=${currentRoot}`, {
            runId: args.runId,
            recordedRoot,
            currentRoot,
          })
        }
      }
      log(`flow_resume ${args.runId} (engine=${engine.kind ?? '?'}), storage=${storage.root}`)
      // M1/T7（ADR-014）：gate 参数形状防御（详细语义/预检由内核 fail-closed：E_GATE_APPROVAL_REQUIRED 等）
      const gateArg = args.gate
      if (gateArg !== undefined && gateArg !== null && !isPlainObject(gateArg)) {
        return errorResult('E_GATE_MISMATCH', 'flow_resume.gate 必须是对象 { gateId, decision, approvalRef?, rationale?, amendVars? }', {
          runId: args.runId,
        })
      }
      // M1/需求2（多流程并发）：获取插件级执行槽（FIFO；排队中 exec.signal abort → E_RUN_CANCELLED，零副作用）。
      // 位置：只读预检（完整性/锚点/跨根/gate 形状）全部通过之后、engine.resume 之前。
      const slotAcquired = await acquireRunSlot({ tool: 'flow_resume', runId: args.runId, exec })
      if (slotAcquired.error !== undefined) return slotAcquired.error
      const slot = /** @type {{ queued: boolean, release: () => void }} */ (slotAcquired.slot)
      // URE/T-U28-P（R3/R8）：resume 的新节点会话灌 guard registry——face 以账本 run/created.payload.engineFace
      // 为源（读不到 → 'flow'；面隔离 R11：flow 面 run 恢复出的会话 guard 只透传）。
      const ledgerFace = inspection.created?.payload?.engineFace === 'dag' ? 'dag' : 'flow'
      // URE/T-U22b（裁决 D6=B）：非归属方的返回体脱敏——只动返回体，操作本身不拦（D4）。
      // 判定时机：账本面算出之后、engine.resume 之前（只读；零 journal 写入；仅 dag 面；flow 面零调用）。
      // 血缘解析失败 / 判定异常 → 按非归属脱敏，但绝不中断 resume。
      let redactReadResult = false
      let redactReason = 'unknown'
      if (ledgerFace === 'dag') {
        try {
          const readDenial = await authorizeRunRead({
            inspectRunIntegrity: (ancestorRunId) => inspectRunIntegrity(engine, storage, ancestorRunId),
            exec,
            sessionQuery,
            inspection,
            tool: 'flow_resume',
            log,
          })
          if (readDenial !== null && readDenial !== undefined) {
            redactReadResult = true
            // authorizeRunRead 的拒绝对象由 errorResult(code, message, extra) 产生：extra 平铺在 error 下。
            const denialReason = readDenial?.error?.reason
              ?? readDenial?.error?.details?.reason
              ?? readDenial?.details?.reason
            redactReason = typeof denialReason === 'string' && denialReason.length > 0 ? denialReason : 'unknown'
          }
        } catch (error) {
          redactReadResult = true
          // URE/T-U22b（R4）：判定异常日志只留 runId + 错误码，不打印 error.message（可能含内容）。
          const anomalyCode = typeof error?.code === 'string' && error.code.length > 0 ? error.code : 'unknown'
          log(`flow_resume ${args.runId}: read-authz 判定异常（code=${anomalyCode}），按非归属脱敏`)
        }
      }
      let resumeFinalStatus = null
      try {
        const snapshot = await engine.resume({
          runId: args.runId,
          parentAgent,
          cwd,
          storageDir: storage.root,
          storage: storageRecord(storage),
          signal: exec?.signal,
          engineKind: engine.kind ?? 'unknown',
          ...(gateArg !== undefined && gateArg !== null ? { gate: gateArg } : {}),
          // M1/T7：approvalRef 校验唯一入口（宿主 approval 适配；缺失 → 内核 E_APPROVAL_UNAVAILABLE）
          ...(ports.approvalPort !== undefined && ports.approvalPort !== null ? { approvalPort: ports.approvalPort } : {}),
          // M1/T8（ADR-012）：resume 期间新 spawn 的节点会话同样进索引（callerOrigin ceiling 一致性）；
          // URE/T-U28-P（R3）：同一条钩子同源灌 guard registry（账本面）。
          onNodeSessionSpawned: (info) => {
            nodeSessionRegistry.onSpawned(info)
            slotContext.guardRegistry.onSpawned(info, ledgerFace)
          },
        })
        attachEngineInfo(snapshot, engine)
        // URE/T-U28-P（R10）：suspended（非终态）保留 guard 条目，终态才清（引擎快照状态值为小写）。
        resumeFinalStatus = typeof snapshot?.status === 'string' ? snapshot.status.toLowerCase() : null
        await writeEngineSidecar({
          file: targets.sidecarFile,
          runId: snapshot?.runId ?? args.runId,
          engine,
          tool: 'flow_resume',
          callerSessionId: exec?.agent?.session?.id,
          cwd,
        })
        const integrity = await finalizeAnchor(storage, args.runId, snapshot, targets)
        const fullResult = toLosslessJson({
          ...runSnapshotForModel(snapshot),
          // URE/T-U06：只读透传 run 创建时的排队观测；flow_resume 自身取槽的排队不入账（无 run/created 槽位）
          ...queuedObservationOf(inspection),
          storageRoot: storage.root,
          integrity,
          anchor: { state: integrity.state, anchorRef: integrity.anchorRef ?? null, mode: anchorAvailabilityState.mode },
        })
        if (redactReadResult) {
          log(`flow_resume ${args.runId}: result redacted for non-owner (read-authz: ${redactReason})`)
          return redactRunResult(fullResult, { reason: redactReason })
        }
        return fullResult
      } catch (error) {
        // URE/T-U22b（R3 防御）：非归属方的错误体只留错误码，不带 message / details 内容；
        // 日志也不打印 error.message（可能含内容）。归属方、flow 面、无身份路径逐字不变。
        if (redactReadResult) {
          const thrownCode = typeof error?.code === 'string' && error.code.length > 0 ? error.code : 'unknown'
          log(`flow_resume ${args.runId} threw: code=${thrownCode} (result redacted for non-owner)`)
          const code = thrownCode.startsWith('E_') ? thrownCode : 'E_INTERNAL'
          // errorResult 的 extra 落在 error 内；redacted / readAuthz 与成功体同款放在顶层。
          return toLosslessJson({
            ...errorResult(code, 'flow_resume 失败（内容已按归属隐藏）', { runId: args.runId }),
            redacted: true,
            readAuthz: { reason: redactReason, note: REDACTED_NOTE },
          })
        }
        log(`flow_resume ${args.runId} threw: ${error?.message ?? String(error)}`)
        // A62：E_RUN_LOCKED / E_JOURNAL_* 等具名错误必须原样透出（不被吞成 E_INTERNAL）
        return errorResultFromThrown(error, 'E_INTERNAL', 'flow_resume failed', { runId: args.runId })
      } finally {
        nodeSessionRegistry.cleanup(typeof args?.runId === 'string' ? args.runId : '')
        // URE/T-U28-P（R10 + C8）：SUSPENDED 的 dag run 保留 guard 条目（挂起态节点会话调用 → 引擎回
        // run-not-active 零账本；R8 恢复后新 spawn 会重新登记）。**只有确知终态才清理**：工具路径抛异常
        // （resumeFinalStatus=null）时 best-effort 读引擎状态——仍是挂起/读不到 → 保留（fail-closed：误清会让
        // 仍活着的节点会话 guard passthrough 逃逸；保留只会多收 run-not-active 拒、零账本）。
        // flow 面行为不变（恒清理）。整段自身绝不再抛。
        try {
          let guardLedgerStatus = null
          if (ledgerFace === 'dag' && resumeFinalStatus === null) {
            guardLedgerStatus = await readRunStatusQuietly(engine, { runId: args.runId, storageDir: storage.root })
          }
          const retainGuard =
            ledgerFace !== 'dag' ? false : shouldRetainGuardEntries({ finalStatus: resumeFinalStatus, ledgerStatus: guardLedgerStatus })
          if (!retainGuard) {
            slotContext.guardRegistry.cleanup(typeof args?.runId === 'string' ? args.runId : '')
          } else if (ledgerFace === 'dag' && resumeFinalStatus === null && guardLedgerStatus === null) {
            log(`flow_resume ${args.runId}: guard registry entries retained (run status unreadable after thrown error; fail-closed)`)
          }
        } catch {
          /* 保守：读不到就不清理 */
        }
        // M1/需求2：无论成功/失败/取消/已收口/异常，都归还跨 run 执行槽。
        slot.release()
      }
    },
  }

  const flowList = {
    name: 'flow_list',
    description:
      'List flow runs found under <runCwd>/.dsh-flow/runs/ (most recent first) with status, node counts, journal paths and integrity state. ' +
      'URE/T-U34：可选 engineFace 过滤（\'flow\'|\'dag\'；不传 = 不过滤，M1 行为不变）；每条目带 engineFace（旧 journal 无该字段视为 \'flow\'）；' +
      '返回体带 queue:{active,queued,limit}（插件级执行槽排队计数，只读）。',
    parameters: {
      type: 'object',
      additionalProperties: false,
      properties: {
        limit: { type: 'number', description: 'Maximum runs to return (default 20, max 200).' },
        engineFace: {
          type: 'string',
          enum: ['flow', 'dag'],
          description: "Optional engine-face filter: 'flow' lists only flow-face runs, 'dag' only dag-face (dag_run) runs; omit to list all (M1 behavior).",
        },
      },
    },
    output: {
      schema: { type: 'object' },
      render: (_args, value) => {
        if (!Array.isArray(value?.runs) || value.runs.length === 0) return [{ type: 'text', text: 'flow_list: no runs found' }]
        const lines = value.runs.map((run) => {
          const nodes = Number.isFinite(run.nodesSucceeded) ? ` nodes=${run.nodesSucceeded}/${run.nodesTotal ?? '?'}` : ''
          const seq = Number.isFinite(run.lastSeq) ? ` seq=${run.lastSeq}` : ''
          const error = run.errorCode !== undefined ? ` error=${run.errorCode}` : ''
          const integrity = run.integrity?.state !== undefined ? ` integrity=${run.integrity.state}` : ''
          // M1/T7：SUSPENDED 的 gate 摘要（`expired` 只读派生；本工具不写 journal）
          const gates = Array.isArray(run.gates) && run.gates.length > 0
            ? ` gates=${run.gates.map((gate) => `${gate.gateId}${gate.expired === true ? '[expired]' : ''}`).join(',')}`
            : ''
          const face = run.engineFace !== undefined ? ` face=${run.engineFace}` : ''
          return `- ${run.runId} ${run.status} engine=${run.engine ?? '?'}${face} flow=${run.flowId ?? '?'}${nodes}${seq}${error}${integrity}${gates} ${run.journalPath ?? ''}`
        })
        // URE/T-U34（D5）：排队计数读面（runSlots.stats()，只读；queued>0 表示有 run 在等执行槽）
        const queue = isPlainObject(value.queue) ? ` (queue: active=${value.queue.active ?? '?'}/${value.queue.limit ?? '?'}, queued=${value.queue.queued ?? 0})` : ''
        return [{ type: 'text', text: [`flow_list: ${value.runs.length}/${value.total ?? value.runs.length} runs${queue}`, ...lines].join('\n') }]
      },
    },
    async execute(args, exec) {
      const storage = resolveCallStorage(exec)
      if (storage.error !== undefined) return errorResult(storage.error.code, storage.error.message, storage.error.details ?? {})
      const engine = await resolveEngine()
      const limit = Number.isFinite(args.limit) ? Math.max(1, Math.min(200, Math.trunc(args.limit))) : 20
      // URE/T-U22 R1（F1，异族复核 P1-1）：engine.list 先按 limit 取数、归属过滤剔除 dag 条目后，归属方自己的
      // 条目可能被别人的 dag 条目挤掉（复核探针 [Q-B]：limit=2 → count=0）。修法：仅当本次调用**确有** dag 条目
      // 被剔除、已收条目不足 limit、且引擎返回条数 = 请求数（可能还有更早条目）、未达扫描上限时，放大取数重跑
      // （requested × 2，上限 READ_AUTHZ_LIST_SCAN_CAP = 200，防全库扫描）；最后统一 slice(0, limit)，
      // count / total 公式不变、作用于最终列表。**没有任何 dag 条目被剔除时，取数与返回体逐字不变**
      // （单次 engine.list、入参相同——flow 面零行为变化）。放大后仍不足（达扫描上限）→ 返回已收集条目（如实，
      // README 残留登记）。
      let requested = limit
      let listed = null
      let runs = []
      // URE/T-U22（P-5）：本次 flow_list 调用至多解析一次调用方血缘（惰性 memo：首个 quick 判定未命中的
      // dag 条目才触发 resolveCallerLineage；其余条目复用同一结果；放大重取也复用，不重复上溯）。
      let lineagePromise = null
      const lineageMemo = () => {
        if (lineagePromise === null) lineagePromise = resolveCallerLineage(exec, sessionQuery)
        return lineagePromise
      }
      for (;;) {
        listed = await engine.list({ storageDir: storage.root, limit: requested })
        const rawRuns = Array.isArray(listed?.runs) ? listed.runs : []
        runs = []
        let dagRemoved = 0
        for (const raw of rawRuns) {
          const run = { ...raw, engine: raw.engine ?? engine.kind ?? 'unknown' }
          const inspection = await inspectRunIntegrity(engine, storage, run.runId)
          if (inspection.ok !== true) {
            runs.push({
              runId: run.runId,
              status: 'corrupted',
              engine: run.engine,
              // URE/T-U34（R4 裁定）：corrupted 条目读不出 run/created → engineFace=null（不做任何猜测）
              engineFace: null,
              errorCode: inspection.code ?? 'E_JOURNAL_CORRUPTED',
              journalPath: run.journalPath,
              integrity: inspection.integrity,
              integrityError: inspection.reason ?? null,
            })
            continue
          }
          // URE/T-U34（D5/AI-9）：engineFace 取自 journal run/created.payload（入口工具铸造、取锁前冻结、只读）；
          // 旧 journal（M1 及更早）无该字段 → 视为 'flow'（面概念引入前的唯一面）。
          const engineFace = inspection.created?.payload?.engineFace
          // URE/T-U22（P-5）：dag 面 run 归属过滤——不可读的 dag 条目直接剔除（不可见；corrupted 条目
          // 读不出面 → engineFace=null，保持原样不猜测、不过滤）；面过滤之前执行；剔除零副作用。
          // 血缘解析失败（E_SESSION_UNAVAILABLE）同按不可读处理：剔除该 dag 条目（fail-closed）。
          if (engineFace === 'dag') {
            const readDenied = await authorizeRunRead({ inspectRunIntegrity: (ancestorRunId) => inspectRunIntegrity(engine, storage, ancestorRunId), exec, sessionQuery, inspection, tool: 'flow_list', runId: run.runId, lineageMemo, log })
            if (readDenied !== null) {
              log(`flow_list 剔除不可读 dag run「${run.runId}」(read-authz): ${readDenied?.error?.code ?? 'unknown'}: ${readDenied?.error?.reason ?? readDenied?.error?.message ?? 'not-in-scope'}`)
              dagRemoved += 1
              continue
            }
          }
          runs.push({
            ...run,
            engineFace: engineFace === 'dag' ? 'dag' : 'flow',
            integrity: inspection.integrity ?? { state: 'unverified' },
          })
        }
        // F1 放大条件（缺一即止）：无剔除 / 已收够 limit / 引擎返回数 < 请求数（更早条目已取尽） / 达扫描上限。
        if (dagRemoved === 0 || runs.length >= limit || rawRuns.length < requested || requested >= READ_AUTHZ_LIST_SCAN_CAP) break
        requested = Math.min(READ_AUTHZ_LIST_SCAN_CAP, requested * 2)
      }
      const capped = runs.slice(0, limit)
      // URE/T-U34（D5）：可选面过滤——不传 = 不过滤（M1 行为不变）；过滤发生在 limit 切片之后的返回面上
      //（total 仍报告未过滤总数，count=过滤后条数；T-U22 R1/F1 后两者均作用于最终列表）。
      const filtered = args.engineFace === 'flow' || args.engineFace === 'dag' ? capped.filter((run) => run.engineFace === args.engineFace) : capped
      return toLosslessJson({
        ...listed,
        runs: filtered,
        count: filtered.length,
        total: Number.isFinite(listed?.total) ? listed.total : capped.length,
        queue: runSlots.stats(),
        storageDir: storage.root,
        storageRoot: storage.root,
      })
    },
  }

  // ===================== M1.2/T-4：flow_send（续接入口，run 外行为） =====================

  /** 渲染输出首行 `[flow_send] run=<runId> node=<nodeId> session=<sid8> attempt=<attempt>` + 摘要。 */
  function renderFlowSend(value) {
    if (!isPlainObject(value)) return [{ type: 'text', text: 'flow_send: unexpected output shape' }]
    // 台账 §8.6 #7（2026-11-15 真机发现）：execute 的 errorResult 形状 {ok:false,status:'failed',error:{code,message,…}}
    // 也走本渲染器——原先落入成功分支，错误码/消息被吞成 `?` 占位符（真机 E_CONTINUE_TIMEOUT 返回一度无法判读）。
    // 错误形状必须显式呈现 code/message（A62 具名直通口径）；messageId 等 extra 平铺在 error 内，随行带出。
    if (value.ok === false && isPlainObject(value.error)) {
      const code = typeof value.error.code === 'string' && value.error.code !== '' ? value.error.code : 'E_INTERNAL'
      const message = typeof value.error.message === 'string' ? value.error.message : ''
      const extras = typeof value.error.messageId === 'string' ? ` messageId=${value.error.messageId}` : ''
      return [{ type: 'text', text: `[flow_send] error ${code}: ${message}${extras}` }]
    }
    const sid8 = typeof value.sessionId === 'string' ? value.sessionId.slice(0, 8) : '?'
    const lines = [
      `[flow_send] run=${value.runId ?? '?'} node=${value.nodeId ?? '?'} session=${sid8} attempt=${value.attempt ?? '?'} stopReason=${value.stopReason ?? '?'}`,
    ]
    if (typeof value.messageId === 'string' && value.messageId !== '') lines.push(`messageId=${value.messageId}`)
    if (typeof value.output === 'string' && value.output !== '') lines.push(outputSummary(value.output, 1600))
    else if (value.output === null || value.output === undefined) lines.push('(no assistant text in continuation turn)')
    else lines.push(outputSummary(value.output, 1600))
    return [{ type: 'text', text: lines.join('\n') }]
  }

  const flowSend = {
    name: 'flow_send',
    description:
      'Send a message to a flow node session (child session of a flow_run) and wait for its continuation turn. ' +
      'Resolves the target session id from the run journal node/spawned entries via runId + nodeId (optionally attempt, defaults to the latest attempt). ' +
      'The caller must be the direct parent session of the target (header.parentSession === caller session); cross-session relay is rejected. ' +
      'The target session is cold-resumed by the host sendMessage and a new turn is polled via readSession until a new turn/end appears. ' +
      'This is an out-of-run operation: it never writes the journal, never changes run status, and provides no gate/approval ability. ' +
      'Returns { runId, nodeId, attempt, sessionId, messageId, stopReason, output }.',
    parameters: {
      type: 'object',
      additionalProperties: false,
      properties: {
        runId: { type: 'string', description: 'Run id returned by flow_run / flow_resume.' },
        nodeId: { type: 'string', description: 'Node id whose spawned session should be continued.' },
        attempt: { type: 'number', description: 'Optional node attempt to continue (defaults to the latest spawned attempt for the node).' },
        message: { type: 'string', description: 'Text to send to the node session (content [{type:"text",text}]).' },
        waitMs: { type: 'number', description: 'Optional max wait for the continuation turn (default 60000, clamped [1000, 300000]).' },
      },
      required: ['runId', 'nodeId', 'message'],
    },
    output: {
      schema: { type: 'object' },
      render: (_args, value) => renderFlowSend(value),
    },
    async execute(args, exec) {
      const storage = resolveCallStorage(exec)
      if (storage.error !== undefined) return errorResult(storage.error.code, storage.error.message, storage.error.details ?? {})

      const runId = args?.runId
      const nodeId = args?.nodeId

      // 身份：exec.agent 必须存在（fail-closed；缺失 → 具名错误，不抛）。
      const callerAgent = exec?.agent
      if (!callerAgent || typeof callerAgent !== 'object' || !callerAgent.session || typeof callerAgent.session !== 'object') {
        return errorResult('E_SESSION_UNAVAILABLE', 'flow_send requires a calling agent (exec.agent with .session is undefined)', { runId, nodeId })
      }
      const callerSessionId = callerAgent.session.id
      if (typeof callerSessionId !== 'string' || callerSessionId === '') {
        return errorResult('E_SESSION_UNAVAILABLE', 'flow_send requires exec.agent.session.id', { runId, nodeId })
      }
      if (typeof args?.message !== 'string' || args.message.trim() === '') {
        return errorResult('E_INVALID_ARGUMENT', 'flow_send.message must be a non-empty string', { runId, nodeId })
      }
      if (args.message.length > MAX_MESSAGE_CHARS) {
        return errorResult('E_INVALID_ARGUMENT', `flow_send.message too large (${args.message.length} chars > ${MAX_MESSAGE_CHARS})`, {
          runId,
          nodeId,
          maxMessageChars: MAX_MESSAGE_CHARS,
        })
      }

      const engine = await resolveEngine()

      // 读路径：resolveRunTarget（create:false）→ inspectRunIntegrity（B2 hash 链 + entry.run + 单 run/created + 锚点）。
      // 只读，不写 journal、不改 run 终态。
      const targets = resolveRunTarget({ root: storage.root, runId, create: false })
      if (targets.ok !== true) return errorResult(targets.error.code, targets.error.message, targets.error.details ?? {})
      const inspection = await inspectRunIntegrity(engine, storage, runId)
      if (inspection.ok !== true) {
        return errorResult(inspection.code ?? 'E_JOURNAL_CORRUPTED', inspection.reason ?? 'journal integrity check failed', {
          runId,
          nodeId,
        })
      }
      if (inspection.journalMissing === true) {
        return errorResult('E_JOURNAL_MISSING', `run "${runId}" 无 journal（无法解析 node/spawned sessionId）`, { runId, nodeId })
      }
      const entries = inspection.entries ?? []

      // 从 node/spawned 解析 sessionId（不让调用方直接传任意 sessionId，避免跳转任意会话）。
      const spawned = findSpawnedSessionId(entries, { nodeId, attempt: args?.attempt })
      if (spawned === undefined) {
        const attemptHint = Number.isInteger(args?.attempt) && args.attempt > 0 ? `#${args.attempt}` : ''
        return errorResult(
          'E_INVALID_ARGUMENT',
          `run "${runId}" 的 journal 无 node/spawned for nodeId="${nodeId}"${attemptHint}`,
          { runId, nodeId, attempt: args?.attempt ?? null },
        )
      }

      const result = await flowSendExecutor({
        runId,
        nodeId,
        attempt: spawned.attempt,
        message: args.message,
        waitMs: args?.waitMs,
        callerAgent,
        callerSessionId,
        sessionId: spawned.sessionId,
        signal: exec?.signal,
      })
      if (result.ok !== true) return errorResult(result.error.code, result.error.message, result.error.details ?? {})
      return toLosslessJson(result)
    },
  }

  // URE/T-U34（R2）：requireParent 已纯搬移至模块级 createCallHelpers（见工厂头部解构）。

  return [flowRun, flowStatus, flowResume, flowList, flowSend]
}

// ===================== URE/T-U34：dag_run / dag_status / dag_cancel 最小工具面 =====================
// docs/19:74（P，1 人日）：lib/tools.js 新增 `createDagTools`（独立工厂，不并进 createFlowTools——既有
// 5 件套断言禁改）；engineFace:"dag" 由入口工具铸造（docs/20 AI-9：取锁前冻结、运行期只读）；
// `config.subplan` 原样透传（dag 面的编译期校验与递归执行归内核 T-U07a / T-U07b；插件不剥离、不解释）；dag_status 只读透传内核 waiting[]；
// dag_cancel 委托适配层 cancelRun（T-U03/T-U30）；存储根沿用插件 storageDir 同根、文件名仍 <runId>.jsonl。
// D6（docs/18 §7 面隔离）：dag_* 只作用于 dag 面 run；目标是 flow 面 run → 明确拒绝并指引用 flow_*，零副作用；
// 引擎能力不足（kind !== 'flow-core' 或缺所需方法）→ E_FLOW_CONFIG 明确报错，**不静默降级 builtin 兜底**。
// `subagents` / `sessionQuery` 入参与 createFlowTools 对称（dag 面节点会话由引擎经 executor 派发，不经 flow_send；
// 仅为装配端可传同一 options 袋而保留，本工厂不消费）。

/**
 * dag 面引擎能力检查（D6/R3）：要求 flow-core 内核且具备 dag 工具所需方法。
 * @returns {null | { ok: false, error: {code, message, details} }} 通过返回 null；否则返回可 errorResult 的错误体。
 */
function dagEngineRequirementError(engine) {
  const kind = engine?.kind ?? 'unknown'
  if (kind !== 'flow-core') {
    return {
      code: 'E_FLOW_CONFIG',
      message: `dag_* 工具要求 flow-core 引擎（收到 kind=${JSON.stringify(kind)}；dag 面新语义 builtin 不支持，不静默降级）`,
      details: { kind, required: 'flow-core' },
    }
  }
  const missing = ['run', 'status', 'cancelRun'].filter((method) => typeof engine?.[method] !== 'function')
  if (missing.length > 0) {
    return {
      code: 'E_FLOW_CONFIG',
      message: `dag_* 工具要求 flow-core 引擎提供 ${missing.join('|')}（缺失；不静默降级）`,
      details: { kind, required: 'flow-core', missing },
    }
  }
  return null
}

/** dag_* 面检查（D6）：目标 run 必须是 dag 面（run/created.payload.engineFace==='dag'，AI-9 取锁前冻结）。 */
function dagFaceError({ tool, runId, engineFace }) {
  const guidance =
    tool === 'dag_cancel'
      ? '请改用 flow_run 侧取消（调用方 exec.signal 中止；flow 面无独立取消工具）'
      : '请改用 flow_status / flow_resume 查询（或 flow_run 重跑）'
  return errorResult(
    'E_USAGE',
    `${tool} 只作用于 dag 面 run（"${runId}" 的 engineFace=${JSON.stringify(engineFace)}）；${guidance}`,
    { runId, tool, engineFace, ...(engineFace === 'flow' ? { hint: guidance } : {}) },
  )
}

/** dag_status 渲染：flow_status 同款快照渲染 + 等待者行（waiting[] 只读透传，零映射）。 */
function renderDagStatus(value) {
  // URE/T-U22（P-5）：错误形状（errorResult 形态 {ok:false,error:{code,message,…}}）显式渲染 code——
  // 归属过滤拒绝（E_PATH_ESCAPE）必须对模型可见（A62 具名直通；参照 renderDagCancel / renderFlowSend 同款）。
  // K-17 补充：失败 run 的**快照**也带 ok:false + error（runSnapshotForModel），但它有 status + nodes——
  // 那是快照不是错误结果，必须走下方整段渲染（节点行 + error 行，与 flow_status 同款），否则失败 run 只剩一行错误。
  // 判据取「status 是字符串 且 nodes 非空」：真 run 至少有节点；未知 / 损坏 / 不可验的 run 读回 nodes 为空 → 仍走错误行。
  // 钉住前提（复核-2 P2）：本判据安全 = 所有错误体构造点都不带「非空 nodes」——errorResult / dagFaceError / 读授权拒绝体
  // 没有 nodes 键；corruptedResult 的 nodes 恒 []；unverifiedResult 的 nodes 取自 integrity.snapshot，而
  // inspectRunIntegrity 的各返回分支从不带 snapshot 键。**日后若给 inspectRunIntegrity 加 snapshot 字段，必须同步收紧这里**
  // （例如追加 `value.integrity?.state === 'anchored'` 一类条件），否则不可验 run 的节点元数据行会被整段渲染给模型。
  const isRunSnapshot = typeof value?.status === 'string' && Array.isArray(value?.nodes) && value.nodes.length > 0
  if (value?.ok === false && isPlainObject(value.error) && !isRunSnapshot) {
    const code = typeof value.error.code === 'string' && value.error.code !== '' ? value.error.code : 'E_INTERNAL'
    return [{ type: 'text', text: `dag_status error ${code}: ${value.error.message ?? ''}` }]
  }
  // K-17（2026-12-13 真机发现）：renderRunSnapshot 返回的是**字符串**（同 :1278 / :1523 / :1642 三处调用点），
  // 旧写法把它当内容数组取 `base[0]?.text` → 恒 undefined → 状态行整段丢失，模型只看得到 waiting / toolsAllowed。
  // 只修取值，不改渲染格式；保留数组形态的兼容分支以防 renderRunSnapshot 日后改为返回内容数组。
  const base = renderRunSnapshot(value, 'dag_status', { markUnexecutedPending: true })
  const text =
    typeof base === 'string'
      ? base
      : Array.isArray(base) && base[0] !== null && typeof base[0] === 'object' && typeof base[0].text === 'string'
        ? base[0].text
        : ''
  const waiting = Array.isArray(value?.waiting) ? value.waiting : []
  const waitingLines = waiting.map((item) => {
    const since = typeof item?.sinceMs === 'number' ? ` sinceMs=${item.sinceMs}` : ''
    const gateId = typeof item?.gateId === 'string' ? ` gateId=${item.gateId}` : ''
    const nodeId = typeof item?.nodeId === 'string' ? ` node=${item.nodeId}` : ''
    const attempt = Number.isInteger(item?.attempt) ? ` attempt=${item.attempt}` : ''
    return `- waiting: path=${item?.path ?? '/'} kind=${item?.kind ?? '?'}${since}${gateId}${nodeId}${attempt}${item?.protected === true ? ' [protected]' : ''}`
  })
  const header = `waiting: ${waiting.length} item(s)`
  // URE/T-U28-P（R8）：toolsAllowed 渲染行（grants/toolsAllowed 缺省不渲染——账本不可读时读面省略两键）。
  const toolsAllowed = Array.isArray(value?.toolsAllowed) ? value.toolsAllowed : null
  const allowlistLine =
    toolsAllowed === null
      ? ''
      : `toolsAllowed: ${toolsAllowed.length} item(s)${toolsAllowed.length === 0 ? ' [fail-closed: node sessions may call no tools]' : ''}`
  return [{ type: 'text', text: [text, header, ...waitingLines, allowlistLine].filter((line) => line !== '').join('\n') }]
}

/** dag_cancel 渲染：回执六键摘要。 */
function renderDagCancel(value) {
  if (!isPlainObject(value)) return [{ type: 'text', text: 'dag_cancel: unexpected output shape' }]
  if (value.ok === false && isPlainObject(value.error)) {
    const code = typeof value.error.code === 'string' && value.error.code !== '' ? value.error.code : 'E_INTERNAL'
    return [{ type: 'text', text: `dag_cancel error ${code}: ${value.error.message ?? ''}` }]
  }
  const lines = [
    `dag_cancel ${value.runId ?? '?'}: ${value.status ?? '?'} (mode=${value.mode ?? '?'}, requested=${value.requested === true})`,
  ]
  if (value.reason !== undefined && value.reason !== null) lines.push(`reason: ${value.reason}`)
  if (typeof value.path === 'string' && value.path !== '') lines.push(`path: ${value.path}`)
  return [{ type: 'text', text: lines.join('\n') }]
}

/**
 * URE/T-U20-P（R2）：调用方血缘解析（纯函数，不触碰引擎/账本/槽位）。
 *
 * 规则（任务书 R2 / `docs/18:118-119`）：
 *  - `callerSessionId` 取法与 `resolveCallerProvenance` 同源（`exec.agent.session.id` / `header.id` 双位容错）；
 *  - `callerLineage[0] = callerSessionId`；当前环 header 的 `parentSession` 为非空字符串才上溯：
 *    `sessionQuery.readSession(parentId)`（双键容错：返回 `{ session: header }` 或 `{ header }`，
 *    同 `lib/continuation.js` 范式）取父 header 的 `parentSession` 继续；无 `parentSession` → 到顶层停止；
 *  - 上限链长 ≤ 32（低于内核 64）；visited 集合防环；
 *  - 调用方自身是顶层（header 无 parentSession）→ `{ ok: true, lineage: [callerSessionId] }`，**不触碰 sessionQuery**。
 *
 * @param {any} exec 工具调用上下文（`exec.agent` 由宿主注入）
 * @param {{ readSession?: (sessionId: string) => Promise<any> } | null | undefined} sessionQuery 宿主会话查询服务
 * @param {{ maxDepth?: number }} [limits] 链长上限（缺省 32）
 * @returns {Promise<{ ok: true, lineage: string[] } | { ok: false, reason: 'session-query-missing' | 'read-failed' | 'malformed' | 'cycle' | 'depth-cap', step: string, detail?: string }>}
 */
export async function resolveCallerLineage(exec, sessionQuery, limits) {
  const maxDepth = Number.isSafeInteger(limits?.maxDepth) && /** @type {any} */ (limits).maxDepth > 0 ? limits.maxDepth : 32
  const agent = exec?.agent
  const session = agent?.session
  const header = isPlainObject(session?.header) ? session.header : isPlainObject(session) ? session : null
  const callerSessionId = firstNonEmptyString(
    typeof session?.id === 'string' ? session.id : null,
    typeof header?.id === 'string' ? header.id : null,
  )
  // 调用方无会话 id（exec.agent 缺失等）：不接身份、不拦截（内核「未提供不拦截」同口径）。
  if (callerSessionId === null) return { ok: true, lineage: [] }
  const lineage = [callerSessionId]
  const visited = new Set([callerSessionId])
  let parentSession = typeof header?.parentSession === 'string' && header.parentSession.trim() !== '' ? header.parentSession.trim() : null
  while (parentSession !== null) {
    if (visited.has(parentSession)) {
      return { ok: false, reason: 'cycle', step: parentSession }
    }
    if (lineage.length >= maxDepth) {
      return { ok: false, reason: 'depth-cap', step: parentSession }
    }
    if (sessionQuery === null || sessionQuery === undefined || typeof sessionQuery.readSession !== 'function') {
      return { ok: false, reason: 'session-query-missing', step: parentSession }
    }
    let snapshot
    try {
      snapshot = await sessionQuery.readSession(parentSession)
    } catch (error) {
      return { ok: false, reason: 'read-failed', step: parentSession, detail: renderThrown(error) }
    }
    // F1（异族复核采纳）：父快照取头与 continuation.js#snapshotHeader 同口径（双键 + 事件流 `type:'session'` 回退）——复用，不自造第二套。
    const parentHeader = snapshotHeader(snapshot, Array.isArray(snapshot?.events) ? snapshot.events : [])
    if (parentHeader === null || parentHeader === undefined) {
      return { ok: false, reason: 'malformed', step: parentSession }
    }
    // F6（异族复核采纳）：快照 header 的 id 必须与请求的 parentId 一致；缺 id / 不一致 = 无法核实 → malformed（fail-closed）。
    if (typeof parentHeader.id !== 'string' || parentHeader.id !== parentSession) {
      return { ok: false, reason: 'malformed', step: parentSession }
    }
    visited.add(parentSession)
    lineage.push(parentSession)
    parentSession =
      typeof parentHeader.parentSession === 'string' && parentHeader.parentSession.trim() !== ''
        ? parentHeader.parentSession.trim()
        : null
  }
  return { ok: true, lineage }
}

// renderThrown 复用自 lib/continuation.js（F5：不在本文件自造第二份）。

/**
 * URE/T-U34（D2）：dag 面最小工具面工厂（dag_run / dag_status / dag_cancel）。
 * `createFlowTools` 的返回值与既有行为完全不变（仍是 5 件套）——本工厂独立导出，index.js 在
 * `dagToolsEnabled`（缺省 false）开启时才注册。`shared`（D3）：与 createFlowTools 共用同一执行槽池
 * （同一 maxConcurrentRuns 上限、同一 FIFO 队列、同一引擎时钟域）；缺省自建一份（离线测试直调用）。
 * URE/T-U28-P（R9）：新增可选 `toolGuardMode` ——`index.js` 装配时按「宿主 `ctx.tools.guard` 是否可用」
 * 传 `'enforced'`（guard 已注册）或 `'unavailable'`（宿主无 guard：装载不抛，但 `dag_run` 入口
 * fail-closed `E_FLOW_CONFIG`，零副作用）；`undefined` = 直调离线路径（既有测试兼容，不检查）。
 * @param {{ engineResolver: any, config?: any, log?: (message: string) => void, ports?: any, subagents?: any, sessionQuery?: any, shared?: any, toolGuardMode?: 'enforced' | 'unavailable' | undefined, toolGuardReason?: string }} options
 */
export function createDagTools({ engineResolver, config, log = () => {}, ports = {}, subagents, sessionQuery, shared = null, toolGuardMode = undefined, toolGuardReason = undefined }) {
  // M1/T8（ADR-012 callerOrigin ceiling）：本工厂自己的节点会话索引（dag_run 供 provenance 解析 + 引擎钩子）。
  const nodeSessionRegistry = createNodeSessionRegistry()
  // URE/T-U34（D3）：执行槽共享上下文（同 createFlowTools 口径）。
  const slotContext = shared ?? createRunSlotContext({ config, log })
  const { maxConcurrentRuns, engineRef, runSlots } = slotContext
  // URE/T-U28-P（R3）：dag 面节点会话灌 guard registry（face='dag' → guard 调用方侧/目标侧裁决）。
  // provenance registry（callerOrigin 语义）既有行为一行不改，两表同一条引擎钩子同源灌入。
  const spawnHookForDag = (info) => {
    nodeSessionRegistry.onSpawned(info)
    slotContext.guardRegistry.onSpawned(info, 'dag')
  }
  /** 统一的引擎解析入口（缓存最近一次解析成功的引擎，供 engineNow 取时钟；与 flow 面共池时同一引擎引用）。 */
  async function resolveEngine() {
    const engine = await engineResolver.get()
    if (engine !== null && typeof engine === 'object') engineRef.engine = engine
    return engine
  }
  const { acquireRunSlot, resolveCallStorage, storageRecord, anchorAvailability, inspectRunIntegrity, finalizeAnchor, requireParent } =
    createCallHelpers({ config, log, ports, runSlots, maxConcurrentRuns })

  const dagRun = {
    name: 'dag_run',
    description:
      'URE dag-face run: start a DAG-recursive run in which every "session" node is a real DSH session (same synchronous semantics, ' +
      'journal under <runCwd>/.dsh-flow/runs/<runId>.jsonl as flow_run). Differences from flow_run: the engine compiles and freezes ' +
      'engineFace:"dag" into the journal (audit fields path/planId/attempt/actor/deadline, per-node verify self-report events, tool allowlist snapshot), ' +
      'the run result carries a plan `tree` projection, and nested orchestration roots are rejected (E_DAG_NESTED_ROOT) while an outer dag run is active. ' +
      'A "session" node may carry `config.subplan` ({ mode:"declared", planId, share, onChildFailed, nodes:[...] }): a nested plan validated by the dag compiler and executed recursively inside this run under the same root journal ' +
      '(nested depth is capped and the budget is split by `share`; a subplan that hits its own wall-clock share ends with E_SCOPE_EXHAUSTED). Inside a subplan `{{parent.<path>}}` reads the parent plan scope. Queue observation (queuedAt/queuedMs) follows U-R20. ' +
      'URE/T-U28 (U-ADR-015): optional `grants` names the ONLY tools node sessions of this run may call (closure; default = empty = all denied). ' +
      'Orchestration (dag_*/flow_*/tree_*), ask-human (ask_user_question) and external-send / cross-session tools (feishu_send, send_message, tree_send, ' +
      'session_handoff, schedule_create) are never granted even if listed; delegate-relevant spawns (subagent/workflow/ralph) stay bounded by the engine allowlist, ' +
      'so their spawned sessions remain under the same constraints.',
    parameters: {
      type: 'object',
      additionalProperties: false,
      properties: {
        flow: { type: 'object', additionalProperties: true, description: 'Inline DAG DSL object (dag-face schema; same as flow_run input).' },
        flowPath: { type: 'string', description: 'Absolute or cwd-relative path to a DAG DSL JSON file (mutually exclusive with flow).' },
        vars: { type: 'object', additionalProperties: true, description: 'Run input variables (checked against required vars in the DSL).' },
        runId: { type: 'string', description: 'Optional caller-chosen run id; defaults to an auto-generated R-<timestamp>-<rand>.' },
        cwd: { type: 'string', description: 'Working directory for child sessions; defaults to the calling session working directory (same resolution as flow_run; never determines the storage root).' },
        // URE/T-U28-P（R7）：节点工具授权闭包（U-ADR-015）。未声明 = 空闭集 = 节点会话全部工具被拒（fail-closed）。
        grants: {
          type: 'array',
          items: { type: 'string' },
          description:
            'Tools the node sessions of this run may call (authorization closure; default = empty = all denied). ' +
            'Orchestration / ask-human / external-send / cross-session tools are stripped even if listed; the derived allowlist is frozen into run/created.payload.toolsAllowed.',
        },
      },
    },
    output: {
      schema: { type: 'object' },
      // K-17 补充：首行标签用 dag_run（此前沿用缺省 flow_run——与 2026-11-11「flow_status 误显示 flow_run 标签」同类纯展示缺陷）。
      render: (_args, value) => [{ type: 'text', text: renderRunSnapshot(value, 'dag_run', { markUnexecutedPending: true }) }],
    },
    async execute(args, exec) {
      // URE/T-U28-P（R9）：宿主无 ctx.tools.guard 时 index.js 传 toolGuardMode='unavailable'——
      // 工具面白名单无法强制（U-ADR-015 强制点②缺席）→ dag_run 入口 fail-closed E_FLOW_CONFIG（零副作用）。
      // undefined（离线直调/既有测试）不检查，保持 T-U34 行为不变。
      if (toolGuardMode === 'unavailable') {
        return errorResult(
          'E_FLOW_CONFIG',
          'dag_run 不可用：宿主未提供 ctx.tools.guard，节点工具白名单无法强制（U-ADR-015 强制点②缺席）' +
            (typeof toolGuardReason === 'string' && toolGuardReason !== '' ? `：${toolGuardReason}` : ''),
          { toolGuard: 'unavailable' },
        )
      }
      const storage = resolveCallStorage(exec)
      if (storage.error !== undefined) return errorResult(storage.error.code, storage.error.message, storage.error.details ?? {})
      const cwd =
        typeof args?.cwd === 'string' && args.cwd !== ''
          ? path.resolve(args.cwd)
          : storage.runCwd ?? exec?.cwd ?? process.cwd()
      const parentAgent = requireParent(exec)
      // M1/T8（ADR-012）：callerOrigin ceiling——supervisor 永不能创建 run（与 flow_run 同口径）。
      const provenance = resolveCallerProvenance(exec, nodeSessionRegistry)
      if (provenance.supervisor === true) {
        log(`dag_run rejected: supervisor 不得创建 run（HB-4）session=${provenance.sessionId ?? '?'}`)
        return errorResult('E_PERM_DENIED', 'supervisor 不能创建 run（HB-4：自我提权链；supervisor 只能只读/建议）', {
          runId: typeof args?.runId === 'string' ? args.runId : undefined,
          hb: 'HB-4',
          callerOrigin: 'supervisor',
        })
      }

      // URE/T-U20-P（R2/R3/R5）：单编排根——调用方身份解析 + fail-closed 检查。
      // 位置 = storage 解析（只读、无 mkdir）与 supervisor 检查之后、任何只读预检 / E_RUN_EXISTS / acquireRunSlot
      // 之前（R5：占槽期间零 readSession；失败零副作用：不占槽、不建 journal、不进引擎、外层账本不新增条目）。
      // 顶层调用方（header 无 parentSession）不触碰 sessionQuery、永不被 fail-closed 所拒。
      const callerIdentity = await resolveCallerLineage(exec, sessionQuery)
      if (callerIdentity.ok !== true) {
        const callerId =
          typeof provenance.sessionId === 'string' && provenance.sessionId !== '' ? provenance.sessionId : '?'
        log(
          `dag_run rejected (fail-closed): 调用方会话 ${callerId} 的血缘无法解析（${callerIdentity.reason} @ ${callerIdentity.step}）${
            typeof callerIdentity.detail === 'string' && callerIdentity.detail !== '' ? ` detail: ${callerIdentity.detail}` : ''
          }`,
        )
        return errorResult(
          'E_SESSION_UNAVAILABLE',
          `调用方会话 ${callerId} 的血缘无法解析（${callerIdentity.reason} @ ${callerIdentity.step}）：单编排根判定无从做起（fail-closed）`,
          { callerSessionId: callerId, reason: callerIdentity.reason, step: callerIdentity.step },
        )
      }
      // Lead 口径 1（2026-12-07）：调用方没有会话 id（exec.agent / session.id / header.id 都取不到）→
      // 不拦截（内核契约：未提供身份不拦截），但打一行 log 留观测痕迹。这不算 R3 的「解析失败」
      // ——R3 只管「有 parentSession 而上溯失败」。
      if (callerIdentity.lineage.length === 0) {
        log(`dag_run: caller identity unavailable; single-root guard not applied`)
      }

      // flow 输入（inline / flowPath）+ 只读边界（ADR-011 §7；与 flow_run 同链）
      let flow = null
      /** @type {any} */
      let flowSource = { kind: 'inline' }
      if (isPlainObject(args.flow)) {
        flow = args.flow
      } else if (typeof args.flowPath === 'string' && args.flowPath !== '') {
        const resolvedPath = resolveFlowPath({
          flowPath: args.flowPath,
          runCwd: storage.runCwd ?? cwd,
          storageRootReal: storage.rootRealpath,
          flowPathRoots: Array.isArray(config?.flowPathRoots) ? config.flowPathRoots : undefined,
          maxBytes: config?.maxFlowPathBytes,
          allowUnc: config?.allowUnc === true,
        })
        if (resolvedPath.ok !== true) return errorResult(resolvedPath.error.code, resolvedPath.error.message)
        let raw
        try {
          raw = await fsp.readFile(resolvedPath.realPath, 'utf8')
        } catch (error) {
          return errorResult('E_FLOW_PATH_INVALID', `cannot read flow file ${resolvedPath.realPath}: ${error?.message ?? String(error)}`)
        }
        try {
          flow = JSON.parse(raw)
        } catch (error) {
          return errorResult('E_DSL_INVALID', `flow file ${resolvedPath.realPath} is not valid JSON: ${error?.message ?? String(error)}`)
        }
        flowSource = { kind: 'file', realPath: resolvedPath.realPath, sha256: resolvedPath.sha256, sizeBytes: resolvedPath.sizeBytes }
      } else {
        return errorResult('E_DSL_INVALID', 'dag_run requires either "flow" (inline JSON DSL) or "flowPath" (JSON file path)')
      }

      const runId =
        typeof args.runId === 'string' && args.runId !== ''
          ? args.runId
          : `R-${new Date().toISOString().replace(/[-:.TZ]/g, '').slice(0, 14)}-${Math.random().toString(36).slice(2, 6)}`

      // B1：runId 白名单 + runs/realpath 同根（与 flow_run 同链）
      const targets = resolveRunTarget({ root: storage.root, runId, create: true })
      if (targets.ok !== true) {
        log(`dag_run rejected (B1 runId/path guard): ${runId} → ${targets.error.code}`)
        return errorResult(targets.error.code, targets.error.message, targets.error)
      }
      if (targets.journalExists === true) {
        return errorResult('E_RUN_EXISTS', `run "${runId}" 已存在 journal（禁止复用）`, {
          runId,
          journalPath: targets.journalFile,
        })
      }

      // A38：DSH 原生 outputSchema 白名单预检（engine 无关；在任何子会话之前 fail-closed）
      const schemaViolations = validateNativeOutputSchemas(flow)
      if (schemaViolations.length > 0) {
        log(`dag_run ${runId} rejected before execution (A38 native outputSchema guard): ${schemaViolations.length} violation(s)`)
        return {
          ...errorResult(
            'E_DSL_INVALID',
            'flow rejected before execution: output schema uses keywords DSH native structured output does not support',
            { violations: schemaViolations, rejectedBeforeSessionStart: true },
          ),
          runId,
        }
      }

      // 锚点能力（fail-closed；与 flow_run 同链）
      const anchorAvailabilityState = await anchorAvailability()
      if (anchorAvailabilityState.mode === 'unavailable') {
        return errorResult('E_ANCHOR_UNAVAILABLE', `外部锚点不可用，拒绝启动 run：${anchorAvailabilityState.reason ?? 'storageDomain.open 失败'}`, {
          runId,
        })
      }
      const anchored = anchorAvailabilityState.mode === 'anchored'
      const anchorRef = anchored ? `${ports.anchorStore.domainName ?? 'flow_anchor'}:${runId}` : undefined

      // D6：引擎能力检查在取槽之前（能力不足 → E_FLOW_CONFIG，零副作用、不占槽）
      const engine = await resolveEngine()
      const requirement = dagEngineRequirementError(engine)
      if (requirement !== null) {
        log(`dag_run ${runId} rejected (engine capability): ${requirement.code}: ${requirement.message}`)
        return errorResult(requirement.code, requirement.message, requirement.details)
      }

      // D3：获取共享执行槽（FIFO；与 flow_run 同池同队列）
      const slotAcquired = await acquireRunSlot({ tool: 'dag_run', runId, exec })
      if (slotAcquired.error !== undefined) return slotAcquired.error
      const slot = /** @type {{ queued: boolean, queuedAt: number | null, release: () => void }} */ (slotAcquired.slot)

      log(`dag_run ${runId} (engine=${engine.kind ?? '?'}, flow=${flow?.id ?? '?'}), storage=${storage.root}${anchored ? '' : ' [anchor=degraded]'}${slot.queued ? ' [queued]' : ''}`)
      const storageTrail = storageRecord(storage)
      // URE/T-U28-P（R10）：终态快照提外层（SUSPENDED 保留 guard registry 条目，终态才清）。
      let dagRunFinalStatus = null
      try {
        const snapshot = await engine.run({
          flow,
          inputs: isPlainObject(args.vars) ? args.vars : {},
          runId,
          parentAgent,
          cwd,
          storageDir: storage.root,
          storage: storageTrail,
          flowSource,
          ...(slot.queuedAt !== null ? { queuedAt: slot.queuedAt } : {}),
          ...(anchorRef !== undefined ? { anchorRef } : {}),
          callerOrigin: provenance.origin === 'supervisor' ? 'unknown' : provenance.origin,
          ...(provenance.callerTier !== null ? { callerTier: provenance.callerTier } : {}),
          onNodeSessionSpawned: spawnHookForDag,
          // URE/T-U28-P（R7）：节点工具授权闭包交给内核（run/created 时内核派生 toolsAllowed = 闭包 − 拒绝表
          // 并冻结；非数组不传 = 未声明 = 空闭集）。拒绝表唯一事实源在 flow-core src/tool-allowlist.js。
          ...(Array.isArray(args.grants) ? { grants: args.grants } : {}),
          ...(anchored
            ? {
                onRunCreated: async (/** @type {any} */ info) => {
                  const created = await ports.anchorStore.create({
                    runId,
                    anchorRef,
                    rootRealpath: storage.rootRealpath,
                    runCwd: storage.runCwd,
                    flowHash: info?.flowHash ?? null,
                    flowSource,
                    permTier: info?.permissions?.flowTier ?? null,
                    callerOrigin: info?.permissions?.callerOrigin ?? null,
                    lastSeq: info?.seq ?? null,
                    lastHash: info?.hash ?? null,
                  })
                  if (created.mode === 'unanchored') {
                    log(`dag_run ${runId}: anchor create 降级（${created.reason ?? 'unknown'}）`)
                  }
                },
              }
            : {}),
          signal: exec?.signal,
          engineKind: engine.kind ?? 'unknown',
          ...(ports.approvalPort !== undefined && ports.approvalPort !== null ? { approvalPort: ports.approvalPort } : {}),
          // ===== T-U34 本任务新增（K 侧适配层补丁消费）=====
          // D7/AI-9：入口工具铸造 engineFace（缺省 flow；dag_run 恒 'dag'）→ 适配层按面编译并透传内核冻结。
          engineFace: 'dag',
          // D1：调用方身份透传（T-U20 单编排根守卫的插件侧接线——内核 _resolveCallerIdentity 仅 dag 面读取；
          // 未提供不拦截）。callerSessionId = 发起 dag_run 的会话；callerLineage[0] 必须等于它。
          // URE/T-U20-P（Lead 裁定 D1，2026-12-07）：血缘**一律走 sessionQuery 上溯**（resolveCallerLineage），
          // 不读 exec.agent.session.lineage——宿主 rc.5 SessionHeader 是闭集（version/id/createdAt/cwd?/parentSession?/
          // isSeeded/origin?/delegationDepth?/agentPreset?），无 lineage 键；单编排根判定只走一条确定性可测路径。
          // 判定与 dag_run/rejected 留痕只在内核（R4）；E_DAG_NESTED_ROOT 经既有 errorResultFromThrown 具名直通。
          ...(callerIdentity.lineage.length > 0
            ? { callerSessionId: callerIdentity.lineage[0], callerLineage: callerIdentity.lineage }
            : {}),
        })
        attachEngineInfo(snapshot, engine)
        // URE/T-U28-P（R10）：终态快照（suspended 非终态，保留 guard registry 条目；引擎快照状态值为小写）。
        dagRunFinalStatus = typeof snapshot?.status === 'string' ? snapshot.status.toLowerCase() : null
        await writeEngineSidecar({
          file: targets.sidecarFile,
          runId: snapshot?.runId ?? runId,
          engine,
          tool: 'dag_run',
          callerSessionId: exec?.agent?.session?.id,
          cwd,
        })
        const integrity = await finalizeAnchor(storage, runId, snapshot, targets)
        const response = runSnapshotForModel(snapshot)
        // URE/T-U06 口径（T-U34 复核修正）：返回体 **键恒在**（恒有 queuedAt / queuedMs 两键）；
        // 未排队时 queuedAt=null、queuedMs=0（不是"恒有值"）；排队过才多读一次账本同源对齐。
        let queueObservation = resolveQueueObservation({ queuedAt: slot.queuedAt, startedAt: snapshot?.startedAt, queued: slot.queued })
        if (slot.queuedAt !== null) {
          try {
            const read = await readJournalEntries(targets.journalFile)
            if (read.missing !== true && read.error === undefined) {
              queueObservation = queueObservationFromJournal(read.entries, { queuedAt: slot.queuedAt, startedAt: snapshot?.startedAt, queued: slot.queued })
            }
          } catch {
            /* 账本暂不可读：回落槽位实测值 */
          }
        }
        // URE/T-U28-P（R8）：grants / toolsAllowed 以账本 run/created.payload 为源透出（读不到省略两键，不伪造）。
        const grantsInfo = grantsFromLedgerRead(await safeReadJournal(targets.journalFile))
        return toLosslessJson({
          ...response,
          ...queueObservation,
          ...grantsInfo,
          // D7：dag_run 返回体固定回显面值（tree 经内核 toRunSnapshot 条件投影，flow 面无 tree 键）
          engineFace: 'dag',
          storageRoot: storage.root,
          storage: storageTrail,
          flowSource,
          ...(anchorRef !== undefined ? { anchorRef } : {}),
          integrity,
          anchor: anchored ? { state: integrity.state, anchorRef, domain: ports.anchorStore.domainName } : { state: 'degraded', reason: anchorAvailabilityState.reason },
        })
      } catch (error) {
        log(`dag_run ${runId} threw: ${error?.message ?? String(error)}`)
        // URE/T-U20-P：FlowError.details 已带可用 runId（如 E_DAG_NESTED_ROOT 的**外层** run id）时不再用
        // 请求 runId 覆盖——extra 只兜底（details 优先级见 errorResultFromThrown 注释第 3 行；
        // F7：抑制条件收紧为「非空字符串」）。
        const thrownDetails = isPlainObject(error?.details) ? error.details : null
        const thrownRunId = thrownDetails !== null && typeof thrownDetails.runId === 'string' && thrownDetails.runId !== '' ? thrownDetails.runId : null
        return errorResultFromThrown(error, 'E_INTERNAL', 'dag_run failed', thrownRunId !== null ? {} : { runId })
      } finally {
        nodeSessionRegistry.cleanup(runId)
        // URE/T-U28-P（R10 + C8）：SUSPENDED（非终态）保留 guard 条目（挂起态节点会话调用 → 引擎回
        // run-not-active 零账本；flow_resume{gate} 恢复后新 spawn 会重新登记）。**只有确知终态才清理**：
        // engine.run 抛异常（dagRunFinalStatus=null）时 best-effort 读引擎状态——仍挂起/读不到 → 保留
        // （fail-closed，理由同 flow_resume 处注释）。整段自身绝不再抛。
        try {
          let guardLedgerStatus = null
          if (dagRunFinalStatus === null) {
            guardLedgerStatus = await readRunStatusQuietly(engine, { runId, storageDir: storage.root })
          }
          if (!shouldRetainGuardEntries({ finalStatus: dagRunFinalStatus, ledgerStatus: guardLedgerStatus })) {
            slotContext.guardRegistry.cleanup(runId)
          } else if (dagRunFinalStatus === null && guardLedgerStatus === null) {
            log(`dag_run ${runId}: guard registry entries retained (run status unreadable after thrown error; fail-closed)`)
          }
        } catch {
          /* 保守：读不到就不清理 */
        }
        slot.release()
      }
    },
  }

  const dagStatus = {
    name: 'dag_status',
    description:
      'Read a dag-face run snapshot from its JSONL journal without executing anything (same fields as flow_status: status, per-node ' +
      'status/sessionId/output, outputs, integrity, storage root, journal path, queue observation) plus the waiting table `waiting[]` ' +
      'read-only passthrough (docs/17 AC-FR-U04-1: per-waiter path/kind/sinceMs/waitingOn/protected; engine also supplies gateId/nodeId/attempt) ' +
      'and engineFace:"dag". URE/T-U28: also exposes `grants` (authorization closure) and `toolsAllowed` (derived allowlist = closure minus ' +
      'the engine rejection table, frozen at run/created). Only dag-face runs are addressable: a flow-face runId is rejected (E_USAGE) — use flow_status for those.',
    parameters: {
      type: 'object',
      additionalProperties: false,
      properties: {
        runId: { type: 'string', description: 'Run id returned by dag_run.' },
      },
      required: ['runId'],
    },
    output: {
      schema: { type: 'object' },
      render: (_args, value) => renderDagStatus(value),
    },
    async execute(args, exec) {
      const storage = resolveCallStorage(exec)
      if (storage.error !== undefined) return errorResult(storage.error.code, storage.error.message, storage.error.details ?? {})
      const engine = await resolveEngine()
      const requirement = dagEngineRequirementError(engine)
      if (requirement !== null) {
        log(`dag_status ${args.runId} rejected (engine capability): ${requirement.code}: ${requirement.message}`)
        return errorResult(requirement.code, requirement.message, requirement.details)
      }

      const inspection = await inspectRunIntegrity(engine, storage, args.runId)
      if (inspection.ok !== true) {
        log(`dag_status ${args.runId} rejected (integrity): ${inspection.code}: ${inspection.reason ?? 'unknown'}`)
        return corruptedResult(args.runId, inspection)
      }
      // D6 面检查：journal 可读且面不是 dag → 明确拒绝（零副作用：不调 engine.status）
      if (inspection.journalMissing !== true) {
        const engineFace = inspection.created?.payload?.engineFace
        if (engineFace !== 'dag') return dagFaceError({ tool: 'dag_status', runId: args.runId, engineFace: engineFace === 'flow' ? 'flow' : engineFace ?? undefined })
      }
      // URE/T-U22（P-5）：dag 面 run 归属过滤（面检查之后、快照/锚点之前；非归属 → E_PATH_ESCAPE，
      // 拒绝路径零副作用：不调 engine.status、不写 journal）。
      const readDenied = await authorizeRunRead({ inspectRunIntegrity: (ancestorRunId) => inspectRunIntegrity(engine, storage, ancestorRunId), exec, sessionQuery, inspection, tool: 'dag_status', runId: args.runId, log })
      if (readDenied !== null) {
        log(`dag_status ${args.runId} rejected (read-authz): ${readDenied?.error?.code ?? 'unknown'}: ${readDenied?.error?.reason ?? readDenied?.error?.message ?? 'not-in-scope'}`)
        return readDenied
      }
      const anchorAvailabilityState = await anchorAvailability()
      if (
        inspection.integrity?.state === 'unverified' &&
        inspection.integrity?.degraded !== true &&
        anchorAvailabilityState.mode === 'anchored'
      ) {
        return unverifiedResult(args.runId, inspection)
      }
      const snapshot = await engine.status({ runId: args.runId, storageDir: storage.root })
      attachEngineInfo(snapshot, engine)
      const queueObservation = queuedObservationOf(inspection)
      // URE/T-U28-P（R8）：grants / toolsAllowed 以账本 run/created.payload 为源（journalMissing → 省略两键）。
      const grantsInfo = inspection.journalMissing === true ? {} : grantsFromLedgerRead(inspection.entries ?? null)
      const integrity = inspection.integrity ?? { state: 'unverified' }
      const gates = Array.isArray(snapshot.gates) ? snapshot.gates : []
      const permTier = isPlainObject(snapshot.permTier)
        ? {
            flowTier: snapshot.permTier.flowTier,
            effectiveNodes: isPlainObject(snapshot.permTier.effectiveNodes) ? snapshot.permTier.effectiveNodes : {},
            callerOrigin: snapshot.permTier.callerOrigin ?? snapshot.callerOrigin ?? 'unknown',
            ...(isPlainObject(snapshot.judgeRoute) ? { judgeRoute: snapshot.judgeRoute } : {}),
          }
        : null
      // D8/R7：waiting[] 零映射原样透传（内核 attachWaiting 只对 dag 面 run 挂载；终态恒 []；
      // 引擎条目形状是 PRD AC-FR-U04-1 四字段的超集——gateId/nodeId/attempt 信息性保留、sinceMs=null 不编造）。
      const waiting = Array.isArray(snapshot.waiting) ? snapshot.waiting : []
      return toLosslessJson({
        ...runSnapshotForModel(snapshot),
        ...queueObservation,
        ...grantsInfo,
        engineFace: 'dag',
        waiting,
        engine: snapshot.engine ?? engine.kind ?? 'unknown',
        engineInfo: snapshot.engineInfo ?? engine.engineInfo ?? { kind: engine.kind ?? 'unknown' },
        storageRoot: storage.root,
        journalPath: snapshot.journalPath ?? inspection.targets?.journalFile,
        status: snapshot.status,
        suspended: snapshot.status === 'suspended',
        gates,
        permTier,
        callerOrigin: permTier?.callerOrigin ?? snapshot.callerOrigin ?? null,
        ...(snapshot.permTierFallback !== undefined ? { permTierFallback: snapshot.permTierFallback } : {}),
        integrity,
        anchor: { state: integrity.state, anchorRef: integrity.anchorRef ?? null, mode: anchorAvailabilityState.mode },
        journalIntegrity: {
          verified: integrity.state === 'verified',
          state: integrity.state,
          reasons: integrity.reasons ?? [],
        },
        ports: {
          jobs: ports.jobs === true,
          timer: ports.timer === true,
          sessionQuery: ports.sessionQuery === true,
          approval: ports.approvalPort !== undefined && ports.approvalPort !== null
            ? (typeof ports.approvalPort.available === 'function' ? ports.approvalPort.available() === true : true)
            : false,
        },
      })
    },
  }

  const dagCancel = {
    name: 'dag_cancel',
    description:
      'Request cancellation of a dag-face run (engine control face cancelRun: T-U03 root-level by runId / T-U30 optional plan `path`). ' +
      'Returns the six-key receipt {runId, path, mode:"run"|"path", requested, status:"requested"|"not-active", reason}; the engine cancels ' +
      'cascading (node AbortControllers) asynchronously — poll dag_status for the CANCELLED terminal state. Unknown runId → status "not-active". ' +
      'Only dag-face runs are addressable: a flow-face runId is rejected (E_USAGE) — use flow-side cancellation (flow_run abort via exec.signal).',
    parameters: {
      type: 'object',
      additionalProperties: false,
      properties: {
        runId: { type: 'string', description: 'Run id to cancel (dag-face).' },
        reason: { type: 'string', description: 'Optional cancellation reason (audited in the receipt).' },
        path: { type: 'string', description: 'Optional plan path (P0: run root "/" only; non-root subtree cancellation is not wired and fails closed with E_USAGE).' },
      },
      required: ['runId'],
    },
    output: {
      schema: { type: 'object' },
      render: (_args, value) => renderDagCancel(value),
    },
    async execute(args, exec) {
      const storage = resolveCallStorage(exec)
      if (storage.error !== undefined) return errorResult(storage.error.code, storage.error.message, storage.error.details ?? {})
      const engine = await resolveEngine()
      const requirement = dagEngineRequirementError(engine)
      if (requirement !== null) {
        log(`dag_cancel ${args.runId} rejected (engine capability): ${requirement.code}: ${requirement.message}`)
        return errorResult(requirement.code, requirement.message, requirement.details)
      }

      const inspection = await inspectRunIntegrity(engine, storage, args.runId)
      if (inspection.ok !== true) {
        log(`dag_cancel ${args.runId} rejected (integrity): ${inspection.code}: ${inspection.reason ?? 'unknown'}`)
        return corruptedResult(args.runId, inspection)
      }
      // D6 面检查：journal 可读且面不是 dag → 明确拒绝（零副作用：不调 cancelRun）
      if (inspection.journalMissing !== true) {
        const engineFace = inspection.created?.payload?.engineFace
        if (engineFace !== 'dag') return dagFaceError({ tool: 'dag_cancel', runId: args.runId, engineFace: engineFace === 'flow' ? 'flow' : engineFace ?? undefined })
      }

      // D9：委托适配层 cancelRun（内核 T-U03/T-U30；入参非法 → E_USAGE 零副作用，直接透传）
      const options = {}
      if (typeof args.reason === 'string' && args.reason !== '') options.reason = args.reason
      if (typeof args.path === 'string' && args.path !== '') options.path = args.path
      try {
        const receipt = await engine.cancelRun(args.runId, options)
        return toLosslessJson({ ...receipt, engineFace: 'dag' })
      } catch (error) {
        log(`dag_cancel ${args.runId} threw: ${error?.message ?? String(error)}`)
        return errorResultFromThrown(error, 'E_INTERNAL', 'dag_cancel failed', { runId: args.runId })
      }
    },
  }

  const dagSubplanRun = {
    name: 'dag_subplan_run',
    description:
      'D-08 adaptive orchestration: callable ONLY by an active adaptive node session of a dag-face run. Runs a child plan in the SAME run/journal ' +
      '(subplan frame) and blocks until it settles, returning the child plan end-node output to the calling session. Supply exactly one of `plan` ' +
      '(a complete flow DSL with start/end, compiled by the dag compiler) or `template` (a playbook id from the orchestration template library). ' +
      'The caller run and session are resolved from the plugin session registry, not from arguments.',
    parameters: {
      type: 'object',
      additionalProperties: false,
      properties: {
        plan: { type: 'object', additionalProperties: true, description: 'Complete flow DSL (id/title/nodes/edges with start/end) for the child plan.' },
        template: { type: 'string', description: 'Playbook id to load as the child plan flow (mutually exclusive with plan).' },
        vars: { type: 'object', additionalProperties: true, description: 'Run values for variables declared by the child plan.' },
        saveAs: { type: 'string', description: 'Optional playbook id; saves the child plan flow after a SUCCEEDED settle (never overwrites an existing id).' },
        title: { type: 'string', description: 'Optional display name used with saveAs.' },
      },
    },
    output: {
      schema: { type: 'object' },
      render: (_args, value) => {
        const ok = value?.ok === true
        const status = typeof value?.status === 'string' ? value.status : ok ? 'SUCCEEDED' : 'FAILED'
        const head = `dag_subplan_run: ${status}${value?.planId ? ` planId=${value.planId}` : ''}${value?.path ? ` path=${value.path}` : ''}`
        const extra = ok
          ? value?.output !== undefined && value?.output !== null ? `\n${outputSummary(value.output, 600) ?? ''}` : ''
          : value?.error?.code ? `\n${value.error.code}: ${value.error.message ?? ''}` : ''
        const saved = typeof value?.saved === 'boolean' && value.saved ? `\nsaved template ${_args?.saveAs ?? ''}` : ''
        return [{ type: 'text', text: `${head}${saved}${extra}` }]
      },
    },
    async execute(args, exec) {
      if (toolGuardMode === 'unavailable') {
        return errorResult(
          'E_FLOW_CONFIG',
          'dag_subplan_run 不可用：宿主未提供 ctx.tools.guard，节点工具白名单无法强制（U-ADR-015 强制点②缺席）' +
            (typeof toolGuardReason === 'string' && toolGuardReason !== '' ? `：${toolGuardReason}` : ''),
          { toolGuard: 'unavailable' },
        )
      }
      const parentAgent = requireParent(exec)
      const provenance = resolveCallerProvenance(exec, nodeSessionRegistry)
      const callerSessionId = provenance.sessionId
      if (typeof callerSessionId !== 'string' || callerSessionId === '') {
        return errorResult('E_USAGE', 'dag_subplan_run 需要调用方会话 id', { tool: 'dag_subplan_run' })
      }
      const record = slotContext.guardRegistry.resolve(callerSessionId)
      if (record === null || record === undefined || record.engineFace !== 'dag' || typeof record.runId !== 'string') {
        return errorResult('E_USAGE', 'dag_subplan_run 只能在 dag run 的节点会话内调用（会话归属未登记）', {
          tool: 'dag_subplan_run',
          callerSessionId,
        })
      }
      const hasPlan = isPlainObject(args?.plan)
      const hasTemplate = typeof args?.template === 'string' && args.template.trim() !== ''
      if (hasPlan === hasTemplate) {
        return errorResult('E_USAGE', 'dag_subplan_run 需要 plan 与 template 二选一（互斥）', { tool: 'dag_subplan_run' })
      }
      if (args?.vars !== undefined && !isPlainObject(args.vars)) {
        return errorResult('E_USAGE', 'dag_subplan_run 的 vars 必须是对象', { tool: 'dag_subplan_run' })
      }
      const orchConfig = config?.orchestration
      let plan = args.plan
      let templateId
      if (hasTemplate) {
        if (orchConfig === null || typeof orchConfig !== 'object' || typeof orchConfig.playbookDir !== 'string') {
          return errorResult('E_FLOW_CONFIG', 'dag_subplan_run 需要 orchestration.playbookDir 才能加载模板', { tool: 'dag_subplan_run' })
        }
        const loaded = getPlaybook(orchConfig, args.template)
        if (loaded.ok !== true) {
          return errorResult(loaded.code, loaded.message, { tool: 'dag_subplan_run', templateId: args.template })
        }
        if (!isFlowPlaybook(loaded.record)) {
          return errorResult('E_PLAYBOOK_INVALID', `模板不是 flow playbook：${args.template}`, { tool: 'dag_subplan_run', templateId: args.template })
        }
        plan = loaded.record.flow
        templateId = args.template
      }
      const engine = await resolveEngine()
      const requirement = dagEngineRequirementError(engine)
      if (requirement !== null) {
        log(`dag_subplan_run ${record.runId} rejected (engine capability): ${requirement.code}: ${requirement.message}`)
        return errorResult(requirement.code, requirement.message, requirement.details)
      }
      if (typeof engine.runAdaptiveSubplan !== 'function') {
        return errorResult('E_FLOW_CONFIG', 'dag_subplan_run 要求 flow-core 引擎提供 runAdaptiveSubplan（缺失；不静默降级）', {
          tool: 'dag_subplan_run',
          required: 'flow-core',
          missing: ['runAdaptiveSubplan'],
        })
      }
      try {
        const result = await engine.runAdaptiveSubplan(record.runId, {
          callerSessionId,
          plan,
          ...(templateId !== undefined ? { templateId } : {}),
          ...(args?.vars !== undefined ? { vars: args.vars } : {}),
          parentAgent,
          ...(exec?.signal !== undefined ? { signal: exec.signal } : {}),
        })
        let saved
        let saveError
        if (typeof args?.saveAs === 'string' && args.saveAs !== '') {
          if (result?.ok === true && String(result.status ?? '').toLowerCase() === 'succeeded') {
            const saveId = args.saveAs
            const name = typeof args?.title === 'string' && args.title !== '' ? args.title : saveId
            const savedRes = savePlaybook(
              orchConfig,
              {
                id: saveId,
                name,
                flow: plan,
                pattern: 'custom',
                flowId: typeof plan?.id === 'string' ? plan.id : undefined,
                nodeCount: Array.isArray(plan?.nodes) ? plan.nodes.length : undefined,
                source: 'dag_subplan_run',
                notes: '',
              },
              { overwrite: false },
            )
            if (savedRes.ok === true) saved = true
            else {
              saved = false
              saveError = { code: savedRes.code, message: savedRes.message }
            }
          } else {
            saved = false
          }
        }
        const out = {
          ...result,
          engineFace: 'dag',
          ...(saved !== undefined ? { saved } : {}),
          ...(saveError !== undefined ? { saveError } : {}),
        }
        return toLosslessJson(out)
      } catch (error) {
        log(`dag_subplan_run ${record.runId} threw: ${error?.message ?? String(error)}`)
        return errorResultFromThrown(error, 'E_INTERNAL', 'dag_subplan_run failed', {
          tool: 'dag_subplan_run',
          runId: record.runId,
          callerSessionId,
        })
      }
    },
  }

  return [dagRun, dagStatus, dagCancel, dagSubplanRun]
}
