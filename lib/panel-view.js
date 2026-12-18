/**
 * M1 只读运行面板 · Host 侧投影（ADR-013 / docs/04 §18-D8 / ADR-018，M1/T12）。
 *
 * 定位：面板路由（Phase-1 `index.js`）与 `flow_status` / `flow_list` **同源**的只读数据层——
 *   - 数据源唯一：`engine.status()` / `engine.list()`（flow_status / flow_list 用的**同一引擎函数**）；
 *   - 读前完整校验：B2 hash 链（`engine.verifyJournal`，flow-core 唯一实现）+ 外部锚点
 *     （`anchor-store.compareAnchorWithJournal`，纯函数）+ B1 路径围栏（`storage-path.resolveRunTarget`）；
 *   - **不复制第二套 fold / verifier**，也不改 `lib/tools.js`（他人写域）——插件侧只做投影与校验编排。
 *
 * 口径说明（登记于 evidence/m1/panel/README-T12.md）：
 *   docs/04 §18-D8 的接口写作 `projectRun(journalEntries, integrity)`；本实现让 `projectRun({snapshot, integrity, ...})`
 *   接收 `engine.status()` 的 fold 快照（**与 flow_status 完全同一个函数**，等价于 journalEntries 的唯一 fold 投影），
 *   `entries` 仅用于事件流/门禁/权限留痕等**非状态**投影与 `sessionId` 同 run 校验。这样避免在插件侧再造一套 fold
 *   （单一真源），并避免对 flow-core 的静态构建期依赖。
 *
 * 安全口径（ADR-013 §5 / §16-X4）：
 *   - `corrupted` → `nodes: []`、`outputsPreview: null`（同 flow_status 的 corruptedResult：绝不渲染 output）；
 *   - `unverified`（anchored 模式无锚点）/ `unverified-tail` / `stale` → 不渲染 output、**不显示 succeeded**；
 *   - `unverified` + `degraded: true`（宿主无 storageDomain，用户决策 A 2026-11-09）→ 可见降级、正常渲染；
 *   - `unfinalized`（create 锚在、finalize 缺）→ 正常渲染，但若 journal 已有 `run/ended` 则派生 `unverified-tail`
 *     （ADR-018 决策 4：finalize 失败不得显示 succeeded）；
 *   - `sessionId` 只在本 run 的 `node/spawned` 集合内且是 UUID 形状时展示（防任意会话跳转）；
 *   - output/payload 摘要上限 2 KiB（UTF-8 字节截断）；`journalPath` 只展示、不提供打开动作。
 */

import { promises as fsp } from 'node:fs'

import { resolveRunTarget, resolveStorageRoot, RUN_ID_RE } from './storage-path.js'
import { compareAnchorWithJournal } from './anchor-store.js'

/** 面板投影上限（ADR-013 §4/§6：事件尾部 200 条、摘要 2 KiB）。 */
export const PANEL_LIMITS = Object.freeze({
  runsDefault: 20,
  runsMax: 200,
  eventsDefault: 200,
  eventsMax: 200,
  outputPreviewBytes: 2048,
  payloadPreviewBytes: 2048,
})

/** sessionId 展示格式：UUID 形状（8-4-4-4-12）。是否属于本 run 另由 node/spawned 集合判定。 */
export const SESSION_ID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i

/** 视为"失败节点"的状态闭集（RunView.failedNodeId 取值依据）。 */
const FAILED_NODE_STATUSES = Object.freeze(['failed', 'timeout', 'cancelled'])

/** 宿主无 storageDomain 时的可见降级完整性（与 lib/tools.js 同口径）。 */
const DEGRADED_INTEGRITY = Object.freeze({
  state: 'unverified',
  degraded: true,
  reasons: ['宿主未提供 storageDomain（锚点能力降级：integrity 恒 unverified，可见降级）'],
})

/** 非 verified 的完整性状态（这些状态不得渲染 output / 不得显示 succeeded）。 */
const UNTRUSTED_STATES = Object.freeze(['unverified', 'unverified-tail', 'corrupted', 'stale'])

// ===================== 基础工具 =====================

function isPlainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function asString(value) {
  return typeof value === 'string' ? value : null
}

function clampInt(value, min, max, fallback) {
  if (!Number.isFinite(value)) return fallback
  const number = Math.trunc(value)
  if (number < min) return min
  if (number > max) return max
  return number
}

/** UTF-8 字节安全截断（不切断多字节字符）。 */
export function truncateUtf8(text, maxBytes) {
  const source = String(text ?? '')
  const limit = Number.isFinite(maxBytes) && maxBytes > 0 ? Math.trunc(maxBytes) : 0
  if (limit === 0) return ''
  const totalBytes = Buffer.byteLength(source, 'utf8')
  if (totalBytes <= limit) return source
  let slice = Buffer.from(source, 'utf8').subarray(0, limit).toString('utf8')
  // 截断点可能落在多字节序列中间 → 去掉尾部替换字符。
  while (slice.length > 0 && slice.endsWith('\uFFFD')) slice = slice.slice(0, -1)
  return slice
}

/**
 * 任意值 → 有界文本预览（对象走 JSON；不可序列化时降级为占位文本）。
 * 超过 maxBytes 时截断并附 `… [truncated N bytes]` 标记（标记本身不计入 2 KiB 内容上限）。
 * @param {unknown} value
 * @param {number} [maxBytes]
 * @returns {string | null}
 */
export function previewValue(value, maxBytes = PANEL_LIMITS.outputPreviewBytes) {
  if (value === undefined || value === null) return null
  let text
  if (typeof value === 'string') text = value
  else {
    try {
      text = JSON.stringify(value)
    } catch {
      return '[unserializable]'
    }
  }
  if (typeof text !== 'string') return '[unserializable]'
  const limit = clampInt(maxBytes, 1, 1024 * 1024, PANEL_LIMITS.outputPreviewBytes)
  const bytes = Buffer.byteLength(text, 'utf8')
  if (bytes <= limit) return text
  return `${truncateUtf8(text, limit)}… [truncated ${bytes - limit} bytes]`
}

/** runId 白名单（B1 同源正则；路由入参校验复用）。 */
export function isValidRunId(runId) {
  return typeof runId === 'string' && RUN_ID_RE.test(runId)
}

/** sessionId 形状校验（UUID）。 */
export function isValidSessionId(value) {
  return typeof value === 'string' && SESSION_ID_RE.test(value)
}

// ===================== journal 读取（与 lib/tools.js 同口径） =====================

/**
 * 读 journal 原始 entries（缺失/损坏返回结构化结果，不抛）。
 * 与 `lib/tools.js` 的读路径同口径：任何一行非 JSON（含末行不完整）→ corrupted；
 * 不在这里做完整校验（hash 链/entry.run/单 run-created 由 verifyRunIntegrity 统一做）。
 * @param {string} file
 * @returns {Promise<{ entries?: any[], missing?: true, error?: string }>}
 */
async function readJournalEntries(file) {
  let raw
  try {
    raw = await fsp.readFile(file, 'utf8')
  } catch (error) {
    if (/** @type {any} */ (error)?.code === 'ENOENT') return { missing: true }
    return { error: `read journal failed: ${/** @type {any} */ (error)?.message ?? String(error)}` }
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

/** 取本 run 的 `node/spawned` sessionId 集合（sessionId 展示的同 run 校验源）。 */
function collectSpawnedSessionIds(entries) {
  const ids = new Set()
  for (const entry of entries) {
    if (journalEntryEvent(entry) !== 'node/spawned') continue
    const sessionId = entry?.payload?.sessionId
    if (typeof sessionId === 'string' && sessionId !== '') ids.add(sessionId)
  }
  return ids
}

// ===================== 完整性判定（B2 + ADR-018） =====================

/**
 * 完整性 → 信任判定（渲染规则单点）。开发导出供测试与路由复用。
 * @param {any} integrity
 * @returns {{ trusted: boolean, displayStatus: string | null, outputRedacted: boolean }}
 */
export function panelTrust(integrity) {
  const state = typeof integrity?.state === 'string' ? integrity.state : 'unverified'
  if (state === 'unverified' && integrity?.degraded === true) {
    // 用户决策 A：宿主无 storageDomain → 可见降级（integrity 恒 unverified + degraded），正常渲染。
    return { trusted: true, displayStatus: null, outputRedacted: false }
  }
  if (UNTRUSTED_STATES.includes(state)) {
    return { trusted: false, displayStatus: state, outputRedacted: true }
  }
  return { trusted: true, displayStatus: null, outputRedacted: false }
}

/** 派生 unverified-tail：create 锚在、finalize 缺，但 journal 已有 run/ended（finalize 失败）。 */
function deriveUnverifiedTail(state, entries) {
  if (state !== 'unfinalized') return state
  const ended = entries.some((entry) => journalEntryEvent(entry) === 'run/ended')
  return ended ? 'unverified-tail' : state
}

/** 权限留痕投影：run/created.payload 优先，其次 perm/tier-resolved 事件最新一条。 */
function projectPermFacts(entries, created) {
  const createdPayload = created?.payload ?? {}
  let permTier = asString(createdPayload.permTier) ?? asString(createdPayload.permissions?.tier)
  let callerOrigin = asString(createdPayload.callerOrigin)
  let denied = 0
  for (const entry of entries) {
    const type = journalEntryEvent(entry)
    const payload = isPlainObject(entry?.payload) ? entry.payload : {}
    if (type === 'perm/tier-resolved' && payload.scope === 'flow') {
      permTier = asString(payload.effectiveTier) ?? asString(payload.tier) ?? permTier
      callerOrigin = asString(payload.callerOrigin) ?? callerOrigin
    }
    if (type === 'perm/denied') denied += 1
  }
  return { permTier: permTier ?? null, callerOrigin: callerOrigin ?? null, permDeniedCount: denied }
}

/**
 * 图结构投影（M1/T12-fix-2：只读流程图所需的最小结构，不含任何 output/变量值）。
 * 结构来源优先级：`run/created.payload.dsl.edges`（引擎启动时落账的 DSL）> `payload.edges`；
 * `selected` 由 `edge/selected` 事件折叠（from→to 布尔）。不含节点 output、不含模板变量，安全可渲染。
 *
 * T-U14b2（A1）：作用域过滤——`edge/selected` 事件只有「`payload.path` 缺失（flow 面账本）
 * **或**等于 `scope.path`」才计入本图。子计划层事件（`path:"/lead"` 等）不再漏进根图。
 * flow 面输出逐字不变（flow 账本事件无 `path` 键 → 恒计入）。
 * @param {any[]} entries
 * @param {Record<string, any>} createdPayload
 * @param {any} snapshot engine.status() 快照（可能含 edges；旧内核可能没有）
 * @param {{ path?: string }} [scope] 作用域（根图传 `{ path: 根路径 }`；缺省 `'/'`）
 * @returns {Array<{from: string, to: string, selected: boolean}>}
 */
function projectEdges(entries, createdPayload, snapshot, scope = {}) {
  const scopePath = typeof scope?.path === 'string' && scope.path !== '' ? scope.path : '/'
  const states = new Map()
  for (const entry of entries) {
    if (journalEntryEvent(entry) !== 'edge/selected') continue
    const payload = isPlainObject(entry?.payload) ? entry.payload : {}
    // A1 作用域闸：payload.path 缺失（或空串）→ 计入（flow 面零变化）；非本作用域 → 丢弃。
    const eventPath = asString(payload.path)
    if (eventPath !== null && eventPath !== '' && eventPath !== scopePath) continue
    const from = asString(payload.from)
    const to = asString(payload.to)
    if (from === null || to === null) continue
    states.set(`${from}->${to}`, payload.selected === true)
  }
  const declared = []
  const dslEdges = createdPayload?.dsl?.edges
  if (Array.isArray(dslEdges)) {
    for (const edge of dslEdges) {
      const from = asString(edge?.from)
      const to = asString(edge?.to)
      if (from !== null && to !== null) declared.push({ from, to })
    }
  } else if (Array.isArray(snapshot?.edges)) {
    for (const edge of snapshot.edges) {
      const from = asString(edge?.from)
      const to = asString(edge?.to)
      if (from !== null && to !== null) declared.push({ from, to })
    }
  }
  const merged = []
  const seen = new Set()
  for (const edge of declared) {
    const key = `${edge.from}->${edge.to}`
    if (seen.has(key)) continue
    seen.add(key)
    merged.push({ from: edge.from, to: edge.to, selected: states.get(key) === true })
  }
  for (const [key, selected] of states) {
    if (seen.has(key)) continue
    const [from, to] = key.split('->')
    seen.add(key)
    merged.push({ from, to, selected })
  }
  return merged
}

/** 门禁投影（T7 起产生 gate/opened|gate/decided；M1 无 gate 时为空数组）。 */
function projectGates(entries) {
  const gates = new Map()
  for (const entry of entries) {
    const type = journalEntryEvent(entry)
    const payload = isPlainObject(entry?.payload) ? entry.payload : {}
    if (type === 'gate/opened') {
      const gateId = String(payload.gateId ?? payload.nodeId ?? `#${entry?.seq ?? '?'}`)
      gates.set(gateId, {
        gateId,
        nodeId: asString(payload.nodeId),
        promptPreview: previewValue(payload.prompt ?? payload.question ?? null, 512),
        expired: false,
        decision: null,
        decisionSource: null,
      })
    } else if (type === 'gate/decided') {
      const gateId = String(payload.gateId ?? payload.nodeId ?? '')
      const existing = gates.get(gateId) ?? {
        gateId,
        nodeId: asString(payload.nodeId),
        promptPreview: null,
        expired: false,
        decision: null,
        decisionSource: null,
      }
      existing.decision = payload.decision ?? null
      existing.decisionSource = payload.decisionSource ?? payload.decision_source ?? null
      existing.expired = payload.decision === 'timeout' || payload.expired === true
      gates.set(gateId, existing)
    }
  }
  return [...gates.values()]
}

// ===================== 纯投影 =====================

/**
 * 单节点投影（纯函数）。
 * @param {any} node engine.status() 的节点快照
 * @param {{ trusted: boolean, spawnedSessionIds: Set<string> }} options
 */
function projectNode(node, options) {
  const spawned = options.spawnedSessionIds instanceof Set ? options.spawnedSessionIds : new Set()
  const rawSessionId = asString(node?.sessionId)
  const sessionId = rawSessionId !== null && isValidSessionId(rawSessionId) && spawned.has(rawSessionId) ? rawSessionId : null
  const errorCode = asString(node?.error?.code) ?? asString(node?.errorCode)
  const errorMessage = asString(node?.error?.message)
  /** @type {Record<string, any>} */
  const projected = {
    id: asString(node?.id) ?? '?',
    type: asString(node?.type) ?? 'unknown',
    label: asString(node?.label) ?? asString(node?.title) ?? null,
    status: asString(node?.status) ?? 'unknown',
    attempts: Number.isInteger(node?.attempts) ? node.attempts : 0,
    sessionId,
    durationMs: Number.isFinite(node?.durationMs) ? node.durationMs : null,
    errorCode,
    errorMessage: errorMessage !== null ? truncateUtf8(errorMessage, 512) : null,
  }
  if (options.trusted) {
    const outputPreview = previewValue(node?.output, PANEL_LIMITS.outputPreviewBytes)
    if (outputPreview !== null) projected.outputPreview = outputPreview
  }
  return projected
}

/**
 * 子计划节点行投影（T-U14b 阶段 2）：与 projectNode 输出同键同名，便于 client.js 复用同一行组件。
 * 事件源 = 子层 node/start | node/settled | node/spawned（归属过滤后的桶）。
 * status：有 settled → 其 status；只有 start → 'running'；都没有 → 'pending'。
 * @param {any} declaredEntry plan/opened.payload.planNodes 里的声明条目（可为 null = 未声明节点）
 * @param {string} nodeId 节点 id
 * @param {{ start: Map<string, any[]>, settled: Map<string, any[]>, spawned: Map<string, any[]> } | undefined} bucket
 * @param {{ trusted: boolean, spawned: Set<string> }} options
 */
function subplanNodeRow(declaredEntry, nodeId, bucket, options) {
  const declared = isPlainObject(declaredEntry) ? declaredEntry : {}
  const starts = bucket !== undefined && bucket.start instanceof Map ? bucket.start.get(nodeId) ?? [] : []
  const settles = bucket !== undefined && bucket.settled instanceof Map ? bucket.settled.get(nodeId) ?? [] : []
  const spawneds = bucket !== undefined && bucket.spawned instanceof Map ? bucket.spawned.get(nodeId) ?? [] : []
  let attempts = 0
  for (const item of starts) if (Number.isInteger(item?.attempt) && item.attempt > attempts) attempts = item.attempt
  for (const item of settles) if (Number.isInteger(item?.attempt) && item.attempt > attempts) attempts = item.attempt
  // 同节点多 attempt：取 attempt 最大的一条（同 attempt 取账本序靠后 = 最新）。
  let settled = null
  for (const item of settles) {
    const attempt = Number.isInteger(item?.attempt) ? item.attempt : 0
    const best = settled === null ? -1 : Number.isInteger(settled.attempt) ? settled.attempt : 0
    if (settled === null || attempt >= best) settled = item
  }
  let spawnedLatest = null
  for (const item of spawneds) {
    const attempt = Number.isInteger(item?.attempt) ? item.attempt : 0
    const best = spawnedLatest === null ? -1 : Number.isInteger(spawnedLatest.attempt) ? spawnedLatest.attempt : 0
    if (spawnedLatest === null || attempt >= best) spawnedLatest = item
  }
  const status = settled !== null ? asString(settled.status) ?? 'unknown' : starts.length > 0 ? 'running' : 'pending'
  // sessionId 与 projectNode 同规则：合法且在 spawnedSessionIds 里才透出；settled 优先，其次 spawned 事件。
  const candidates = []
  const settledSession = settled !== null ? asString(settled.sessionId) : null
  if (settledSession !== null) candidates.push(settledSession)
  const spawnedSession = spawnedLatest !== null ? asString(spawnedLatest.sessionId) : null
  if (spawnedSession !== null && !candidates.includes(spawnedSession)) candidates.push(spawnedSession)
  let sessionId = null
  for (const candidate of candidates) {
    if (isValidSessionId(candidate) && options.spawned.has(candidate)) {
      sessionId = candidate
      break
    }
  }
  const errorCode = settled !== null ? asString(settled.error?.code) ?? asString(settled.errorCode) : null
  const errorMessage = settled !== null ? asString(settled.error?.message) : null
  /** @type {Record<string, any>} */
  const projected = {
    id: nodeId,
    type: asString(declared.type) ?? 'unknown',
    label: asString(declared.title) ?? null,
    status,
    attempts,
    sessionId,
    durationMs: settled !== null && Number.isFinite(settled.durationMs) ? settled.durationMs : null,
    errorCode,
    errorMessage: errorMessage !== null ? truncateUtf8(errorMessage, 512) : null,
  }
  if (options.trusted && settled !== null) {
    const outputPreview = previewValue(settled.output, PANEL_LIMITS.outputPreviewBytes)
    if (outputPreview !== null) projected.outputPreview = outputPreview
  }
  return projected
}

/** 子计划声明边上限（T-U14b2 A2：超出丢弃 + `edgesTruncated:true`）。 */
const SUBPLAN_EDGE_LIMIT = 64

/**
 * T-U14b2（A2）：按计划 `path` 逐段下钻 DSL 取子计划声明边。
 * 从 `dsl.nodes` 起，对 `path` 的每个非空段找 `id === 段` 的节点，取其 `config.subplan.{nodes,edges}`——
 * 找不到（动态计划 / DSL 缺失）→ 声明边为空（不报错）。
 * @param {any[]} dslNodes
 * @param {string} planPath
 * @returns {Array<{from: string, to: string}>}
 */
function declaredSubplanEdges(dslNodes, planPath) {
  if (!Array.isArray(dslNodes)) return []
  const segments = typeof planPath === 'string' ? planPath.split('/').filter((segment) => segment !== '') : []
  if (segments.length === 0) return []
  let nodes = dslNodes
  let subplan = null
  for (const segment of segments) {
    const node = nodes.find((item) => isPlainObject(item) && item.id === segment)
    if (node === undefined) return []
    subplan = isPlainObject(node?.config?.subplan) ? node.config.subplan : null
    if (subplan === null) return []
    nodes = Array.isArray(subplan.nodes) ? subplan.nodes : []
  }
  const edges = Array.isArray(subplan?.edges) ? subplan.edges : []
  const out = []
  for (const edge of edges) {
    const from = asString(edge?.from)
    const to = asString(edge?.to)
    if (from !== null && to !== null) out.push({ from, to })
  }
  return out
}

/**
 * URE T-U14b（阶段 2）：dag run 子计划投影（纯函数）。
 * 源 = `plan/opened` / `plan/closed` + 子层 `node/*` 事件（payload.path 非空、非 '/'）。
 * 归属过滤：子层 / closed 事件只有其 path 已被某条 `plan/opened` 打开时才计入（planId 同时给出时
 * 须与该 opened 的 planId 一致）；孤立事件丢弃。子层事件归属到同 path 的最新 opened 声明。
 * 输出按 `plan/opened` 的 seq 升序，一条 opened 一个 subplan；corrupted 的 run 不进本函数
 * （projectRun 负责置 []）。
 *
 * T-U14b2（A2）：每个子计划加 `edges`（声明边在前〔DSL 序〕→ 事件边；按 `from->to` 去重；上限 64 +
 * `edgesTruncated`）与 `edgesTruncated`；声明边经 `options.dsl` 逐段下钻，缺失 → 只取事件边。
 * @param {any[]} entries
 * @param {{ trusted?: boolean, spawnedSessionIds?: Set<string>, dsl?: any }} options
 * @returns {Array<Record<string, any>>} subplans[]
 */
export function projectSubplans(entries, options = {}) {
  if (!Array.isArray(entries)) return []
  const trusted = options.trusted === true
  const spawned = options.spawnedSessionIds instanceof Set ? options.spawnedSessionIds : new Set()

  // 第一遍：登记全部 plan/opened（seq 升序）；同 path 重复 opened 时子层事件归属最新一条。
  const opens = []
  for (let index = 0; index < entries.length; index += 1) {
    const entry = entries[index]
    if (journalEntryEvent(entry) !== 'plan/opened') continue
    const payload = isPlainObject(entry?.payload) ? entry.payload : {}
    const path = asString(payload.path)
    if (path === null || path === '/') continue
    opens.push({
      path,
      parentPath: asString(payload.parentPath),
      planId: asString(payload.planId),
      parentNodeId: asString(payload.parentNodeId),
      attempt: Number.isInteger(payload.attempt) ? payload.attempt : 0,
      depth: Number.isInteger(payload.depth) ? payload.depth : 0,
      origin: asString(payload.origin),
      planNodes: Array.isArray(payload.planNodes) ? payload.planNodes.filter(isPlainObject) : [],
      seq: Number.isFinite(entry?.seq) ? entry.seq : index,
    })
  }
  if (opens.length === 0) return []

  // 复核二 P-1（F-1）：显式按 seq 升序稳定排序——不信任账本数组序（乱序账本仍 seq 升序输出）。
  // 必须在依赖 opens 下标的 closed/子层归属遍历之前完成；Array.prototype.sort 稳定（ES2019+）。
  opens.sort(function (a, b) {
    return a.seq - b.seq
  })

  /** 事件 → 归属的 opens 下标；未打开 / planId 不一致 → -1（丢弃）。 */
  function openIndexOf(path, planId) {
    if (path === null || path === '/') return -1
    for (let i = opens.length - 1; i >= 0; i -= 1) {
      const candidate = opens[i]
      if (candidate.path !== path) continue
      if (planId !== null && candidate.planId !== null && candidate.planId !== planId) continue
      return i
    }
    return -1
  }

  // 第二遍：plan/closed 按 (path, planId) 记到对应 opened（最新 closed 生效）。
  const closedByOpen = new Map()
  for (const entry of entries) {
    if (journalEntryEvent(entry) !== 'plan/closed') continue
    const payload = isPlainObject(entry?.payload) ? entry.payload : {}
    const openIndex = openIndexOf(asString(payload.path), asString(payload.planId))
    if (openIndex < 0) continue
    closedByOpen.set(openIndex, payload)
  }

  // 第三遍：子层 node/start|settled|spawned 按 (path, planId) 分桶。
  const childByOpen = new Map()
  for (let index = 0; index < entries.length; index += 1) {
    const entry = entries[index]
    const type = journalEntryEvent(entry)
    if (type !== 'node/start' && type !== 'node/settled' && type !== 'node/spawned') continue
    const payload = isPlainObject(entry?.payload) ? entry.payload : {}
    const openIndex = openIndexOf(asString(payload.path), asString(payload.planId))
    if (openIndex < 0) continue
    let bucket = childByOpen.get(openIndex)
    if (bucket === undefined) {
      bucket = { start: new Map(), settled: new Map(), spawned: new Map() }
      childByOpen.set(openIndex, bucket)
    }
    const nodeId = asString(payload.nodeId) ?? '?'
    const listName = type === 'node/start' ? 'start' : type === 'node/settled' ? 'settled' : 'spawned'
    const list = bucket[listName].get(nodeId)
    if (list === undefined) bucket[listName].set(nodeId, [payload])
    else list.push(payload)
  }

  // 第三遍之二（T-U14b2 A2）：子层 edge/selected 按 (path, planId) 分桶（from→to 状态折叠，后写覆盖）。
  const dslNodes = isPlainObject(options.dsl) && Array.isArray(options.dsl.nodes) ? options.dsl.nodes : []
  const edgeByOpen = new Map()
  for (const entry of entries) {
    if (journalEntryEvent(entry) !== 'edge/selected') continue
    const payload = isPlainObject(entry?.payload) ? entry.payload : {}
    const openIndex = openIndexOf(asString(payload.path), asString(payload.planId))
    if (openIndex < 0) continue
    const from = asString(payload.from)
    const to = asString(payload.to)
    if (from === null || to === null) continue
    let states = edgeByOpen.get(openIndex)
    if (states === undefined) {
      states = new Map()
      edgeByOpen.set(openIndex, states)
    }
    states.set(`${from}->${to}`, payload.selected === true)
  }

  // 第四遍：逐 opened 组装 subplan。
  const subplans = []
  for (let i = 0; i < opens.length; i += 1) {
    const open = opens[i]
    const closedPayload = closedByOpen.get(i) ?? null
    const bucket = childByOpen.get(i)
    const spentRaw = closedPayload !== null && isPlainObject(closedPayload.spent) ? closedPayload.spent : null
    const spent =
      spentRaw === null
        ? null
        : {
            maxNodes: Number.isFinite(spentRaw.maxNodes) ? spentRaw.maxNodes : null,
            maxWallClockMs: Number.isFinite(spentRaw.maxWallClockMs) ? spentRaw.maxWallClockMs : null,
            maxRetriesTotal: Number.isFinite(spentRaw.maxRetriesTotal) ? spentRaw.maxRetriesTotal : null,
          }
    const closedStatus =
      closedPayload !== null && typeof closedPayload.status === 'string' && closedPayload.status !== ''
        ? closedPayload.status
        : null
    const childPaths = []
    if (closedPayload !== null && Array.isArray(closedPayload.childPaths)) {
      for (const item of closedPayload.childPaths) {
        const value = asString(item)
        if (value !== null) childPaths.push(value)
      }
    }
    const nodes = []
    const emitted = new Set()
    for (const declaredEntry of open.planNodes) {
      const nodeId = asString(declaredEntry.id) ?? '?'
      if (emitted.has(nodeId)) continue
      emitted.add(nodeId)
      nodes.push(subplanNodeRow(declaredEntry, nodeId, bucket, { trusted, spawned }))
    }
    // 未声明但有事例的节点 → type:'unknown'、label:null（Map 迭代序 = 账本首现序）。
    if (bucket !== undefined) {
      for (const listName of ['start', 'settled', 'spawned']) {
        for (const nodeId of bucket[listName].keys()) {
          if (emitted.has(nodeId)) continue
          emitted.add(nodeId)
          nodes.push(subplanNodeRow(null, nodeId, bucket, { trusted, spawned }))
        }
      }
    }
    // T-U14b2 A2：声明边（DSL 下钻，DSL 序在前）→ 事件边；按 from->to 去重；上限 64 截断。
    const declaredEdges = declaredSubplanEdges(dslNodes, open.path)
    const edgeStates = edgeByOpen.get(i) ?? new Map()
    const edges = []
    const edgeKeys = new Set()
    for (const edge of declaredEdges) {
      const key = `${edge.from}->${edge.to}`
      if (edgeKeys.has(key)) continue
      edgeKeys.add(key)
      edges.push({ from: edge.from, to: edge.to, selected: edgeStates.get(key) === true })
    }
    for (const [key, selected] of edgeStates) {
      if (edgeKeys.has(key)) continue
      edgeKeys.add(key)
      const [from, to] = key.split('->')
      edges.push({ from, to, selected })
    }
    const edgesTruncated = edges.length > SUBPLAN_EDGE_LIMIT
    if (edgesTruncated) edges.length = SUBPLAN_EDGE_LIMIT
    subplans.push({
      path: open.path,
      parentPath: open.parentPath,
      planId: open.planId,
      parentNodeId: open.parentNodeId,
      attempt: open.attempt,
      depth: open.depth,
      origin: open.origin,
      status: closedStatus ?? 'open',
      closedReason: closedPayload !== null ? asString(closedPayload.closedReason) : null,
      spent,
      childPaths,
      nodes,
      edges,
      edgesTruncated,
    })
  }
  return subplans
}

/**
 * 纯函数：单 run 投影（ADR-013 / §18-D8 RunView）。
 *
 * @param {{
 *   runId: string,
 *   snapshot?: any,               // engine.status() 快照（与 flow_status 同一函数；corrupted 时可省）
 *   integrity?: any,              // verifyRunIntegrity() 的 integrity
 *   entries?: any[],              // journal entries（事件/门禁/权限留痕/sessionId 同 run 校验）
 *   spawnedSessionIds?: Set<string>,
 *   storageRoot?: string | null,
 *   journalPath?: string | null,
 *   error?: { code?: string, message?: string } | null,
 *   events?: any[] | null,        // 可选：attach 事件尾部投影（routes 分开返回时省略）
 * }} input
 * @returns {Record<string, any>} RunView
 */
export function projectRun(input = {}) {
  const runId = asString(input.runId) ?? '?'
  const integrity = isPlainObject(input.integrity) ? input.integrity : { state: 'unverified' }
  const entries = Array.isArray(input.entries) ? input.entries : []
  const created = entries.find((entry) => journalEntryEvent(entry) === 'run/created')
  const createdPayload = isPlainObject(created?.payload) ? created.payload : {}
  const snapshot = isPlainObject(input.snapshot) ? input.snapshot : null
  const trust = panelTrust(integrity)
  const state = typeof integrity.state === 'string' ? integrity.state : 'unverified'
  const corrupted = state === 'corrupted'
  const spawnedSessionIds =
    input.spawnedSessionIds instanceof Set ? input.spawnedSessionIds : collectSpawnedSessionIds(entries)
  // URE T-U14b（阶段 1）：引擎面投影（`run/created.payload.engineFace` 为源；旧账本无该键 → 'flow'）。
  const engineFace = createdPayload.engineFace === 'dag' ? 'dag' : 'flow'

  const snapshotNodes = Array.isArray(snapshot?.nodes) ? snapshot.nodes : []
  // corrupted：绝不渲染任何节点（同 flow_status corruptedResult.nodes = []）。
  const nodes = corrupted ? [] : snapshotNodes.map((node) => projectNode(node, { trusted: trust.trusted, spawnedSessionIds }))
  // M1/T12-fix-2：只读流程图用的结构边（不含量值）；corrupted 同样不渲染。
  // T-U14b2 A1：根图作用域 = createdPayload.path（字符串且非空）否则 '/'——子层 edge/selected 不进根图。
  const rootPath = asString(createdPayload.path)
  const edges = corrupted ? [] : projectEdges(entries, createdPayload, snapshot, { path: rootPath !== null && rootPath !== '' ? rootPath : '/' })

  const failedNode = nodes.find((node) => FAILED_NODE_STATUSES.includes(node.status)) ?? null
  const fallbackErrorCode = state === 'corrupted' ? 'E_JOURNAL_CORRUPTED' : state === 'unverified-tail' ? 'E_RUN_UNANCHORED' : null
  const runErrorCode =
    asString(snapshot?.errorCode) ?? asString(snapshot?.error?.code) ?? asString(input.error?.code) ?? failedNode?.errorCode ?? null
  const runErrorMessage =
    asString(snapshot?.error?.message) ?? asString(input.error?.message) ?? failedNode?.errorMessage ?? null
  const permFacts = projectPermFacts(entries, created)
  const lastEntry = entries.length > 0 ? entries[entries.length - 1] : null

  /** @type {Record<string, any>} */
  const view = {
    runId,
    status: trust.trusted ? asString(snapshot?.status) ?? (input.journalMissing === true ? 'unknown' : 'unknown') : trust.displayStatus,
    flowId: asString(snapshot?.flowId) ?? asString(createdPayload.flowId),
    flowName: asString(snapshot?.flowName) ?? asString(createdPayload.flowName),
    graphHash: asString(snapshot?.graphHash) ?? asString(snapshot?.flowHash) ?? asString(createdPayload.flowHash),
    engine: asString(snapshot?.engine) ?? asString(input.engine),
    // URE T-U14b（阶段 1）：引擎面投影（`run/created.payload.engineFace` 为源；旧账本无该键 → 'flow'）。
    engineFace,
    permTier: permFacts.permTier,
    callerOrigin: permFacts.callerOrigin,
    permDeniedCount: permFacts.permDeniedCount,
    startedAt: asString(snapshot?.startedAt),
    endedAt: asString(snapshot?.endedAt),
    durationMs: Number.isFinite(snapshot?.durationMs) ? snapshot.durationMs : Number.isFinite(snapshot?.stats?.durationMs) ? snapshot.stats.durationMs : null,
    lastSeq: Number.isFinite(snapshot?.lastSeq) ? snapshot.lastSeq : Number.isFinite(lastEntry?.seq) ? lastEntry.seq : null,
    storageRoot: asString(input.storageRoot) ?? asString(createdPayload.storage?.root) ?? null,
    journalPath: asString(input.journalPath) ?? asString(snapshot?.journalPath) ?? null,
    integrity: {
      state,
      degraded: integrity.degraded === true,
      anchorUnavailable: integrity.anchorUnavailable === true,
      reasons: Array.isArray(integrity.reasons) ? integrity.reasons.map((reason) => truncateUtf8(String(reason), 512)) : [],
      anchorRef: asString(integrity.anchorRef),
      anchorState: asString(integrity.anchorState),
      anchorMode: asString(integrity.anchorMode),
    },
    trusted: trust.trusted,
    outputRedacted: trust.outputRedacted,
    errorCode: runErrorCode ?? fallbackErrorCode,
    errorMessage: runErrorMessage !== null ? truncateUtf8(runErrorMessage, 512) : null,
    failedNodeId: failedNode !== null ? failedNode.id : null,
    nodes,
    edges,
    // URE T-U14b（阶段 2）：dag 面子计划投影（corrupted 恒 []；flow 面不加键——键集保持阶段 1 原样）。
    // T-U14b2 A2：附 dsl 供子计划声明边下钻。
    ...(engineFace === 'dag'
      ? { subplans: corrupted ? [] : projectSubplans(entries, { trusted: trust.trusted, spawnedSessionIds, dsl: createdPayload.dsl }) }
      : {}),
    gates: projectGates(entries),
    stats: isPlainObject(snapshot?.stats)
      ? {
          durationMs: Number.isFinite(snapshot.stats.durationMs) ? snapshot.stats.durationMs : null,
          nodeExecutions: Number.isFinite(snapshot.stats.nodeExecutions) ? snapshot.stats.nodeExecutions : null,
          retries: Number.isFinite(snapshot.stats.retries) ? snapshot.stats.retries : null,
          maxObservedConcurrency: Number.isFinite(snapshot.stats.maxObservedConcurrency) ? snapshot.stats.maxObservedConcurrency : null,
        }
      : null,
    outputsPreview: trust.trusted ? previewValue(snapshot?.outputs, PANEL_LIMITS.outputPreviewBytes) : null,
    eventCount: entries.length,
    updatedAt: null,
  }
  return view
}

/** 纯函数：RunView → 列表摘要（GET /flow-panel/runs 的 RunSummary）。 */
export function projectRunSummary(view) {
  const source = isPlainObject(view) ? view : {}
  return {
    runId: asString(source.runId) ?? '?',
    status: asString(source.status) ?? 'unknown',
    flowId: asString(source.flowId),
    flowName: asString(source.flowName),
    engine: asString(source.engine),
    engineFace: source.engineFace === 'dag' ? 'dag' : 'flow',
    errorCode: asString(source.errorCode),
    failedNodeId: asString(source.failedNodeId),
    startedAt: asString(source.startedAt),
    endedAt: asString(source.endedAt),
    durationMs: Number.isFinite(source.durationMs) ? source.durationMs : null,
    lastSeq: Number.isFinite(source.lastSeq) ? source.lastSeq : null,
    journalPath: asString(source.journalPath),
    integrity: isPlainObject(source.integrity)
      ? { state: asString(source.integrity.state) ?? 'unverified', degraded: source.integrity.degraded === true }
      : { state: 'unverified', degraded: false },
    trusted: source.trusted === true,
    outputRedacted: source.outputRedacted !== false,
  }
}

/**
 * 纯函数：run 列表投影（GET /flow-panel/runs）。
 *
 * @param {{ runs?: any[], items?: any[], storageRoot?: string | null, updatedAt?: string | null, total?: number }} input
 * @returns {{ runs: any[], count: number, total: number, storageRoot: string | null, updatedAt: string | null }}
 */
export function projectRuns(input = {}) {
  const items = Array.isArray(input.runs) ? input.runs : Array.isArray(input.items) ? input.items : []
  const runs = items.map((item) => projectRunSummary(item))
  return {
    runs,
    count: runs.length,
    total: Number.isFinite(input.total) ? input.total : runs.length,
    storageRoot: asString(input.storageRoot),
    updatedAt: asString(input.updatedAt),
  }
}

/**
 * 纯函数：单事件投影（尾部事件流用；payload 摘要 2 KiB）。
 * @param {any} entry
 */
function projectEvent(entry) {
  const type = journalEntryEvent(entry)
  const payload = isPlainObject(entry?.payload) ? entry.payload : entry?.payload
  const payloadPreview = previewValue(payload, PANEL_LIMITS.payloadPreviewBytes)
  return {
    seq: Number.isFinite(entry?.seq) ? entry.seq : null,
    ts: Number.isFinite(entry?.ts) ? entry.ts : null,
    type: typeof type === 'string' ? type : 'unknown',
    nodeId: asString(entry?.payload?.nodeId),
    payloadPreview,
  }
}

/**
 * 纯函数：事件尾部投影（GET /flow-panel/runs/:runId/events；since 增量 + limit 尾部截断）。
 *
 * @param {any[]} entries
 * @param {{ since?: number, limit?: number }} [options]
 * @returns {{ events: any[], lastSeq: number | null, returned: number, total: number }}
 */
export function projectEvents(entries, options = {}) {
  const list = Array.isArray(entries) ? entries : []
  const limit = clampInt(options.limit, 1, PANEL_LIMITS.eventsMax, PANEL_LIMITS.eventsDefault)
  const since = Number.isFinite(options.since) ? Math.trunc(options.since) : 0
  const filtered = list.filter((entry) => (Number.isFinite(entry?.seq) ? entry.seq > since : true))
  const tail = filtered.slice(-limit)
  const lastSeq = list.length > 0 && Number.isFinite(list[list.length - 1]?.seq) ? list[list.length - 1].seq : null
  return { events: tail.map((entry) => projectEvent(entry)), lastSeq, returned: tail.length, total: list.length }
}

// ===================== 存储根解析（面板用） =====================

/**
 * 面板存储根：config.storageDir > env DSH_FLOW_ENGINE_DIR > <hostCwd>/.dsh-flow（与工具面同一 ADR-011 解析器）。
 * 面板是 root 级 UI，没有调用方会话 → hostCwd 用宿主默认工作目录（workingDirectory.defaultDirectory）。
 * @param {{ config?: any, hostCwd?: string | null, hostCwdSource?: string | null, env?: any, home?: string, protectedRoots?: string[] }} [options]
 */
export function resolvePanelStorage(options = {}) {
  return resolveStorageRoot({
    config: isPlainObject(options.config) ? options.config : {},
    hostCwd: typeof options.hostCwd === 'string' && options.hostCwd !== '' ? options.hostCwd : null,
    hostCwdSource: typeof options.hostCwdSource === 'string' ? options.hostCwdSource : 'workingDirectory',
    ...(options.env !== undefined ? { env: options.env } : {}),
    ...(options.home !== undefined ? { home: options.home } : {}),
    ...(options.protectedRoots !== undefined ? { protectedRoots: options.protectedRoots } : {}),
  })
}

// ===================== 面板数据层（含 IO 编排） =====================

/**
 * 创建面板只读数据层（Phase-1 路由的唯一数据来源）。
 *
 * @param {{
 *   engine?: any,                      // 直接注入引擎（测试用）
 *   getEngine?: () => Promise<any>,    // 惰性解析（Phase-1 index.js 传 () => engineResolver.get()）
 *   config?: any,
 *   log?: (message: string) => void,
 *   anchorStore?: any,                 // lib/anchor-store.js 实例（缺失 → 可见降级）
 * }} [options]
 */
export function createPanelView(options = {}) {
  const log = typeof options.log === 'function' ? options.log : () => {}
  const anchorStore = options.anchorStore ?? null
  const config = isPlainObject(options.config) ? options.config : {}
  const getEngine =
    typeof options.getEngine === 'function'
      ? options.getEngine
      : options.engine !== undefined
        ? async () => options.engine
        : async () => {
            throw new Error('E_PANEL_UNAVAILABLE: panel view 需要 engine / getEngine 注入')
          }

  /** 锚点能力状态（缺失 store → 降级；服务在但 open 失败 → unavailable=fail-closed，与工具面同口径）。 */
  async function anchorAvailability() {
    if (!anchorStore) return { mode: 'degraded', reason: 'anchor store 未装载（宿主无 storageDomain 服务）' }
    try {
      const state = await anchorStore.availability()
      return state?.mode ? state : { mode: 'degraded', reason: 'anchor availability 形状异常' }
    } catch (error) {
      return { mode: 'unavailable', reason: `anchor availability 探测失败：${error?.message ?? String(error)}` }
    }
  }

  /**
   * 读路径完整性（B2 hash 链 + entry.run/单 run-created + 外部锚点），与 lib/tools.js 同口径。
   * @returns {Promise<any>} `{ ok: false, code, reason }` 仅用于 B1 路径错误；其余情况 `ok: true` + `integrity`
   */
  async function verifyRunIntegrity({ storage, runId, engine }) {
    if (!isPlainObject(storage) || typeof storage.root !== 'string' || storage.root === '') {
      return { ok: false, code: 'E_PANEL_UNAVAILABLE', reason: 'storage 根未解析', statusCode: 503 }
    }
    const targets = resolveRunTarget({ root: storage.root, runId, create: false })
    if (targets.ok !== true) {
      return {
        ok: false,
        code: targets.error.code,
        reason: targets.error.message,
        statusCode: 400,
        integrity: { state: 'corrupted', reasons: [targets.error.message] },
      }
    }
    const read = await readJournalEntries(targets.journalFile)
    const availability = await anchorAvailability()

    if (read.missing === true) {
      // journal 缺失：锚点仍在 → stale（ADR-018 决策 5：删 root ≠ 删锚点，不报 succeeded）。
      let staleAnchor = null
      if (availability.mode === 'anchored') {
        try {
          const anchorRead = await anchorStore.read(runId)
          staleAnchor = anchorRead?.anchor ?? null
        } catch {
          staleAnchor = null
        }
      }
      if (staleAnchor !== null) {
        return {
          ok: true,
          journalMissing: true,
          targets,
          entries: [],
          spawnedSessionIds: new Set(),
          integrity: {
            state: 'stale',
            reasons: ['锚点存在但 journal 缺失（storage 根可能已被删除）'],
            anchorRef: staleAnchor.anchorRef ?? null,
            anchorState: staleAnchor.state ?? null,
          },
        }
      }
      return {
        ok: true,
        journalMissing: true,
        targets,
        entries: [],
        spawnedSessionIds: new Set(),
        integrity: { state: 'unverified', reasons: ['journal 缺失（无 run 数据）'] },
      }
    }
    if (read.error !== undefined) {
      return {
        ok: true,
        targets,
        entries: [],
        spawnedSessionIds: new Set(),
        integrity: { state: 'corrupted', reasons: [read.error] },
        error: { code: 'E_JOURNAL_CORRUPTED', message: read.error },
      }
    }
    const entries = read.entries ?? []
    if (entries.length === 0) {
      return {
        ok: true,
        targets,
        entries: [],
        spawnedSessionIds: new Set(),
        integrity: { state: 'corrupted', reasons: ['journal 为空'] },
        error: { code: 'E_JOURNAL_CORRUPTED', message: 'journal 为空' },
      }
    }
    // B1 第 3 层：entry.run 必须等于 runId（HB-6）。
    const badRun = entries.find((entry) => journalEntryRun(entry) !== runId)
    if (badRun !== undefined) {
      const reason = `journal entry.run 与 runId 不一致（实际 ${String(journalEntryRun(badRun))}）`
      return {
        ok: true,
        targets,
        entries,
        spawnedSessionIds: collectSpawnedSessionIds(entries),
        integrity: { state: 'corrupted', reasons: [reason] },
        error: { code: 'E_JOURNAL_CORRUPTED', message: reason },
      }
    }
    // 单 run 只允许 1 条 run/created（防 append 复用/伪造）。
    const createdEntries = entries.filter((entry) => journalEntryEvent(entry) === 'run/created')
    if (createdEntries.length !== 1) {
      const reason = `单 run 必须恰好 1 条 run/created（实际 ${createdEntries.length} 条）`
      return {
        ok: true,
        targets,
        entries,
        spawnedSessionIds: collectSpawnedSessionIds(entries),
        integrity: { state: 'corrupted', reasons: [reason] },
        error: { code: 'E_JOURNAL_CORRUPTED', message: reason },
      }
    }
    const created = createdEntries[0]
    const spawnedSessionIds = collectSpawnedSessionIds(entries)

    // B2：hash 链校验（flow-core journal 才有；builtin 历史格式无链 → 可见降级）。
    const first = entries[0]
    const hashChain = isPlainObject(first) && typeof first.hash === 'string' && typeof first.payloadHash === 'string'
    if (!hashChain) {
      return {
        ok: true,
        targets,
        entries,
        created,
        spawnedSessionIds,
        integrity: {
          state: 'unverified',
          degraded: true,
          reasons: ['journal 无 hash 链（builtin 历史格式；非 flow-core 交付路径），无法做 B2 校验'],
        },
      }
    }
    if (typeof engine?.verifyJournal !== 'function') {
      const reason = '引擎未提供 verifyJournal，无法校验 hash 链'
      return {
        ok: true,
        targets,
        entries,
        created,
        spawnedSessionIds,
        integrity: { state: 'corrupted', reasons: [reason] },
        error: { code: 'E_JOURNAL_CORRUPTED', message: reason },
      }
    }
    let verified
    try {
      verified = engine.verifyJournal(entries)
    } catch (error) {
      const reason = `verifyJournal threw: ${error?.message ?? String(error)}`
      return {
        ok: true,
        targets,
        entries,
        created,
        spawnedSessionIds,
        integrity: { state: 'corrupted', reasons: [reason] },
        error: { code: 'E_JOURNAL_CORRUPTED', message: reason },
      }
    }
    if (verified !== null && typeof verified === 'object' && verified.ok === false) {
      const broken = verified.firstBroken
      const reason = broken !== undefined ? `seq=${broken.seq}: ${broken.reason}` : 'hash chain verification failed'
      return {
        ok: true,
        targets,
        entries,
        created,
        spawnedSessionIds,
        firstBroken: broken,
        integrity: { state: 'corrupted', reasons: [reason], verified: false },
        error: { code: 'E_JOURNAL_CORRUPTED', message: reason },
      }
    }

    // 外部锚点交叉校验（ADR-018）。
    const last = entries[entries.length - 1]
    const ended = [...entries].reverse().find((entry) => journalEntryEvent(entry) === 'run/ended')
    const facts = {
      journalExists: true,
      entries,
      lastSeq: Number.isFinite(last?.seq) ? last.seq : null,
      lastHash: typeof last?.hash === 'string' ? last.hash : null,
      status: ended?.payload?.status ?? null,
      flowHash: created?.payload?.flowHash ?? null,
      rootRealpath: created?.payload?.storage?.rootRealpath ?? created?.payload?.storage?.root ?? null,
    }
    if (availability.mode === 'degraded' || availability.mode === 'disabled') {
      return {
        ok: true,
        targets,
        entries,
        created,
        spawnedSessionIds,
        integrity: { ...DEGRADED_INTEGRITY, reasons: [availability.reason ?? DEGRADED_INTEGRITY.reasons[0]] },
      }
    }
    if (availability.mode === 'unavailable') {
      return {
        ok: true,
        targets,
        entries,
        created,
        spawnedSessionIds,
        integrity: { state: 'unverified', anchorUnavailable: true, reasons: [availability.reason ?? '锚点不可用'] },
      }
    }
    let anchorRead
    try {
      anchorRead = await anchorStore.read(runId)
    } catch (error) {
      anchorRead = { mode: 'unavailable', anchor: null, reason: `anchor.read 失败：${error?.message ?? String(error)}` }
    }
    let compare
    try {
      compare = compareAnchorWithJournal({ anchor: anchorRead?.anchor ?? null, facts })
    } catch (error) {
      compare = { integrity: 'corrupted', reasons: [`锚点比对异常：${error?.message ?? String(error)}`] }
    }
    const integrityState = deriveUnverifiedTail(compare.integrity, entries)
    const reasons = [...(compare.reasons ?? [])]
    if (integrityState === 'unverified-tail') {
      reasons.push('run 已结束但终态锚缺失/不一致（anchor.finalize 未落账）→ 不显示 succeeded')
    }
    const integrity = {
      state: integrityState,
      reasons,
      anchorRef: anchorRead?.anchor?.anchorRef ?? created?.payload?.anchorRef ?? null,
      anchorState: anchorRead?.anchor?.state ?? null,
      anchorMode: availability.mode,
    }
    if (integrityState === 'corrupted') {
      return {
        ok: true,
        targets,
        entries,
        created,
        spawnedSessionIds,
        integrity,
        error: { code: 'E_ANCHOR_MISMATCH', message: reasons.join('; ') },
      }
    }
    return { ok: true, targets, entries, created, spawnedSessionIds, integrity }
  }

  /** 组装 corrupted 视图（无 snapshot；nodes=[]、无 output）。 */
  function corruptedView({ runId, storage, inspection }) {
    return projectRun({
      runId,
      snapshot: null,
      integrity: inspection.integrity,
      entries: inspection.entries ?? [],
      spawnedSessionIds: inspection.spawnedSessionIds ?? new Set(),
      storageRoot: storage?.root ?? null,
      journalPath: inspection.targets?.journalFile ?? null,
      error: inspection.error ?? null,
    })
  }

  /**
   * 读单 run（GET /flow-panel/runs/:runId 的数据）。
   * 语义：B1 错误/缺失 → `{ ok:false, statusCode:400|404 }`；数据完整性失败 → `{ ok:true, view }`（视图自带宽高错误态）。
   */
  async function readRun({ storage, runId }) {
    const engine = await getEngine()
    const inspection = await verifyRunIntegrity({ storage, runId, engine })
    if (inspection.ok !== true) {
      return { ok: false, code: inspection.code ?? 'E_INVALID_ARGUMENT', message: inspection.reason ?? 'invalid run request', statusCode: inspection.statusCode ?? 400 }
    }
    if (inspection.journalMissing === true) {
      const stale = inspection.integrity?.state === 'stale'
      if (stale) {
        return {
          ok: true,
          view: projectRun({
            runId,
            snapshot: null,
            integrity: inspection.integrity,
            entries: [],
            storageRoot: storage?.root ?? null,
            journalPath: inspection.targets?.journalFile ?? null,
            error: { code: 'E_ANCHOR_STALE', message: '锚点存在但 journal 缺失（storage 根可能已被删除）' },
            journalMissing: true,
          }),
        }
      }
      return {
        ok: false,
        code: 'E_JOURNAL_MISSING',
        message: `找不到 run ${runId} 的 journal`,
        statusCode: 404,
        integrity: inspection.integrity,
      }
    }
    const state = inspection.integrity?.state
    // corrupted：不读引擎快照、不渲染节点/output（单点 fail-closed）。
    if (state === 'corrupted') {
      return { ok: true, view: corruptedView({ runId, storage, inspection }) }
    }
    let snapshot
    try {
      snapshot = await engine.status({ runId, storageDir: storage.root })
    } catch (error) {
      const message = `engine.status 失败：${error?.message ?? String(error)}`
      log(`panel-view ${runId}: ${message}`)
      return {
        ok: true,
        view: corruptedView({
          runId,
          storage,
          inspection: { ...inspection, integrity: { state: 'corrupted', reasons: [message] }, error: { code: 'E_PANEL_UNAVAILABLE', message } },
        }),
      }
    }
    if (snapshot?.status === 'unknown' && snapshot?.errorCode === 'E_JOURNAL_MISSING') {
      return { ok: false, code: 'E_JOURNAL_MISSING', message: `找不到 run ${runId} 的 journal`, statusCode: 404, integrity: inspection.integrity }
    }
    const view = projectRun({
      runId,
      snapshot,
      integrity: inspection.integrity,
      entries: inspection.entries,
      spawnedSessionIds: inspection.spawnedSessionIds,
      storageRoot: storage.root,
      journalPath: inspection.targets?.journalFile ?? snapshot?.journalPath ?? null,
      engine: engine?.kind ?? null,
    })
    return { ok: true, view, integrity: inspection.integrity }
  }

  /**
   * run 列表（GET /flow-panel/runs）：engine.list + 每条 run 的完整性校验（与 flow_list 同口径）。
   */
  async function listRuns({ storage, limit }) {
    const engine = await getEngine()
    const safeLimit = clampInt(limit, 1, PANEL_LIMITS.runsMax, PANEL_LIMITS.runsDefault)
    let listed
    try {
      listed = await engine.list({ storageDir: storage.root, limit: safeLimit })
    } catch (error) {
      const message = `run 列表读取失败：${error?.message ?? String(error)}`
      log(`panel-view list: ${message}`)
      return { ok: false, code: 'E_PANEL_UNAVAILABLE', message, statusCode: 503 }
    }
    const rawRuns = Array.isArray(listed?.runs) ? listed.runs : []
    const summaries = []
    for (const raw of rawRuns) {
      const runId = asString(raw?.runId)
      if (runId === null) continue
      const inspection = await verifyRunIntegrity({ storage, runId, engine })
      if (inspection.ok !== true) {
        summaries.push({
          runId,
          status: 'corrupted',
          flowId: asString(raw?.flowId),
          flowName: asString(raw?.flowName),
          engine: asString(raw?.engine) ?? engine?.kind ?? null,
          // T-U14b 复核 F-01：列表摘要与详情同源；读不到 / 不可信分支落 'flow'。
          engineFace: inspection.ok === true && inspection.created?.payload?.engineFace === 'dag' ? 'dag' : 'flow',
          errorCode: inspection.code ?? 'E_JOURNAL_CORRUPTED',
          failedNodeId: null,
          startedAt: asString(raw?.startedAt),
          endedAt: asString(raw?.endedAt),
          durationMs: Number.isFinite(raw?.durationMs) ? raw.durationMs : null,
          lastSeq: Number.isFinite(raw?.lastSeq) ? raw.lastSeq : null,
          journalPath: asString(raw?.journalPath),
          integrity: inspection.integrity ?? { state: 'corrupted' },
          trusted: false,
          outputRedacted: true,
        })
        continue
      }
      const trust = panelTrust(inspection.integrity)
      summaries.push({
        runId,
        status: trust.trusted ? asString(raw?.status) ?? 'unknown' : trust.displayStatus,
        flowId: asString(raw?.flowId),
        flowName: asString(raw?.flowName),
        engine: asString(raw?.engine) ?? engine?.kind ?? null,
        // T-U14b 复核 F-01：列表摘要与详情同源（run/created.payload.engineFace；旧账本无键 → 'flow'）。
        engineFace: inspection.ok === true && inspection.created?.payload?.engineFace === 'dag' ? 'dag' : 'flow',
        errorCode: asString(raw?.errorCode),
        failedNodeId: null,
        startedAt: asString(raw?.startedAt),
        endedAt: asString(raw?.endedAt),
        durationMs: Number.isFinite(raw?.durationMs) ? raw.durationMs : null,
        lastSeq: Number.isFinite(raw?.lastSeq) ? raw.lastSeq : null,
        journalPath: inspection.targets?.journalFile ?? asString(raw?.journalPath),
        integrity: inspection.integrity,
        trusted: trust.trusted,
        outputRedacted: trust.outputRedacted,
      })
    }
    return {
      ok: true,
      ...projectRuns({
        runs: summaries,
        storageRoot: storage.root,
        updatedAt: new Date().toISOString(),
        total: Number.isFinite(listed?.total) ? listed.total : summaries.length,
      }),
    }
  }

  /**
   * journal 事件流尾部（GET /flow-panel/runs/:runId/events）。
   * 完整性不通过（corrupted/unverified/unverified-tail/stale）→ 空事件 + error 态，不泄漏 payload。
   */
  async function readEvents({ storage, runId, since, limit }) {
    const engine = await getEngine()
    const inspection = await verifyRunIntegrity({ storage, runId, engine })
    if (inspection.ok !== true) {
      return { ok: false, code: inspection.code ?? 'E_INVALID_ARGUMENT', message: inspection.reason ?? 'invalid run request', statusCode: inspection.statusCode ?? 400 }
    }
    if (inspection.journalMissing === true) {
      if (inspection.integrity?.state === 'stale') {
        return {
          ok: true,
          events: [],
          lastSeq: null,
          returned: 0,
          total: 0,
          redacted: true,
          integrity: inspection.integrity,
          journalPath: inspection.targets?.journalFile ?? null,
        }
      }
      return {
        ok: false,
        code: 'E_JOURNAL_MISSING',
        message: `找不到 run ${runId} 的 journal 事件`,
        statusCode: 404,
        integrity: inspection.integrity,
        events: [],
        lastSeq: null,
      }
    }
    const trust = panelTrust(inspection.integrity)
    if (!trust.trusted) {
      return {
        ok: true,
        events: [],
        lastSeq: null,
        returned: 0,
        total: inspection.entries.length,
        redacted: true,
        integrity: inspection.integrity,
        journalPath: inspection.targets?.journalFile ?? null,
      }
    }
    const projected = projectEvents(inspection.entries, { since, limit })
    return {
      ok: true,
      ...projected,
      redacted: false,
      integrity: inspection.integrity,
      journalPath: inspection.targets?.journalFile ?? null,
    }
  }

  return {
    config,
    verifyRunIntegrity,
    readRun,
    listRuns,
    readEvents,
    resolvePanelStorage,
  }
}
