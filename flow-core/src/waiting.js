/**
 * URE / T-U05（K-9）：等待表派生与中断注入判定——纯函数，零 journal 写、零引擎状态、时钟由调用方注入。
 *
 * 规格锚点：
 * - `docs/16` U-R06（等待子 run / 等待人工门的会话受保护，竹节接力与定时收割不得中断）+ UB-10（引擎拒绝并留痕）；
 * - `docs/17` AC-FR-U04-1（`waiting[]` 读面）/ AC-FR-U04-2（注入端口 `engine.injectInterrupt`，仅测试/离线构建可用）；
 * - `docs/18` §6「等待态」「injectInterrupt」四条加固；
 * - `docs/20` AI-20（等待态被请求中断 → `interrupt/rejected{reason:"waiting-protected"}`）。
 *
 * 口径：
 * - **账本是等待表的唯一事实源**：等待项只从账本派生（活跃 run 用 `c.entryLog`，挂起 run 用 journal 读出），
 *   引擎不另持内存等待表——挂起态跨进程可读，且不会出现「内存表与账本不一致」。
 * - 登记 = `gate/waiting{gateId}`；释放 = 同 gateId 的 `gate/decided | gate/cancelled | gate/expired`（无独立释放事件）；
 *   `run/ended` 之后恒空。
 * - 读侧兼容：本任务之前挂起的旧 journal 没有 `gate/waiting` → 以 replay 的 pendingGates 合成等待项。
 * - 账本事件名（登记 / 释放 / 收口）由**写入方**随账本一起给入（`events` 词表，engine.js 拥有）——本模块不自行解释
 *   `JOURNAL_EVENT`（HB-1 结构断言：src/ 中只有 engine.js 引用 `JOURNAL_EVENT`；状态写入唯一入口 = engine._record）。
 * - 中断注入：`source` 闭集 → `actor` 由 source 派生（调用方不自报，`docs/18` §6 加固③）。
 * - `child` 类等待（等待子 run）由子计划接线任务落地；本任务只落 `gate` 类，读面形状一次到位。
 *
 * 纪律：零 `@deepseek-ai/*` import、零 `process.env` 直读、零 `eval/new Function`（`architecture.test.js` 红线）。
 */
import { EVENT_CLS, buildOrder, isValidPathShape } from './journal.js'
import { ERROR_CODES, flowError } from './errors.js'
import { isSameOrAncestorPath } from './scope.js'
import { compareStrings } from './util.js'

/** 等待对象种类闭集（AC-FR-U04-1）。 */
export const WAITING_KINDS = Object.freeze(['child', 'gate'])

/**
 * 中断来源闭集（`docs/18` §6 加固③：由调用方类型枚举派生，不由调用方自报）。
 * - `relay-sweep`：外观层竹节接力 / 定时收割；
 * - `dispatch-cancel`：取消通道（树仓 `dispatchCancel → ports.interrupt` 并入取消通道，`docs/18` 等待态条）；
 * - `host-timer`：宿主定时器。
 */
export const INTERRUPT_SOURCES = Object.freeze(['relay-sweep', 'dispatch-cancel', 'host-timer'])

/** source → actor 派生表（账本 `interrupt/*` 的 `actor` 字段）。 */
export const INTERRUPT_ACTORS = Object.freeze({
  'relay-sweep': 'adapter',
  'dispatch-cancel': 'cancel-channel',
  'host-timer': 'engine',
})

/** 拒绝原因闭集。 */
export const INTERRUPT_REJECTION_REASONS = Object.freeze(['waiting-protected', 'capability-denied'])

/** 根计划路径。 */
const ROOT_PATH = '/'

/** @returns {string | null} */
function nonEmptyString(value) {
  return typeof value === 'string' && value !== '' ? value : null
}

/**
 * 等待表词表（由写入方 engine.js 提供）：`register` 登记事件、`release` 释放事件（与 gateId 配对）、`end` 收口事件。
 * 形状不合法 → `E_FLOW_CONFIG`（fail-closed：没有词表就不解读账本）。
 * @param {{ register?: string, release?: string[], end?: string }} events
 * @returns {{ register: string, release: Set<string>, end: string }}
 */
export function resolveWaitingEvents(events) {
  const register = events?.register
  const end = events?.end
  const release = events?.release
  const releaseOk = Array.isArray(release) && release.every((event) => typeof event === 'string' && event !== '')
  if (typeof register !== 'string' || register === '' || typeof end !== 'string' || end === '' || !releaseOk) {
    throw flowError(ERROR_CODES.E_FLOW_CONFIG, '等待表缺少词表 { register, release[], end }（由写入方 engine.js 提供）', { field: 'events' })
  }
  return { register, release: new Set(release), end }
}

/** 单个等待项的对外形状（AC-FR-U04-1 四字段 + 可定位的补充字段）。 */
function waitingItem({ path, kind, sinceMs, waitingOn, gateId = null, nodeId = null, attempt = null }) {
  return { path, kind, sinceMs, waitingOn, protected: true, gateId, nodeId, attempt }
}

/**
 * 从账本派生等待表。
 * @param {Array<{event?: string, payload?: object}>} entries 账本条目（活跃 run 的 `entryLog` 或 journal 读出）
 * @param {{ events: { register: string, release: string[], end: string }, pendingGates?: Array<{gateId: string, nodeId?: string, attempt?: number, openedAt?: number}>, path?: string }} [options]
 *   `events`：词表（必给）；`pendingGates`：replay 得到的 open gate（读侧兼容旧账本）；`path`：合成等待项所用的计划路径。
 * @returns {Array<{path: string, kind: 'child'|'gate', sinceMs: number|null, waitingOn: string, protected: true, gateId: string|null, nodeId: string|null, attempt: number|null}>}
 */
export function deriveWaiting(entries, options = {}) {
  const events = resolveWaitingEvents(options?.events)
  const list = Array.isArray(entries) ? entries : []
  /** @type {Map<string, object>} */
  const open = new Map()
  let ended = false
  for (const entry of list) {
    const event = entry?.event
    const payload = entry?.payload ?? {}
    if (event === events.end) {
      ended = true
      continue
    }
    const gateId = nonEmptyString(payload?.gateId)
    if (event === events.register && gateId !== null) {
      open.set(`gate:${gateId}`, waitingItem({
        path: isValidPathShape(payload.path) ? payload.path : ROOT_PATH,
        kind: 'gate',
        sinceMs: Number.isFinite(payload.since) ? payload.since : null,
        waitingOn: gateId,
        gateId,
        nodeId: nonEmptyString(payload.nodeId),
        attempt: Number.isInteger(payload.attempt) ? payload.attempt : null,
      }))
      continue
    }
    if (events.release.has(event) && gateId !== null) open.delete(`gate:${gateId}`)
  }
  if (ended) return []
  const pendingGates = Array.isArray(options?.pendingGates) ? options.pendingGates : []
  const fallbackPath = isValidPathShape(options?.path) ? options.path : ROOT_PATH
  for (const gate of pendingGates) {
    const gateId = nonEmptyString(gate?.gateId)
    if (gateId === null) continue
    const key = `gate:${gateId}`
    if (open.has(key)) continue
    open.set(key, waitingItem({
      path: fallbackPath,
      kind: 'gate',
      sinceMs: Number.isFinite(gate?.openedAt) ? gate.openedAt : null,
      waitingOn: gateId,
      gateId,
      nodeId: nonEmptyString(gate?.nodeId),
      attempt: Number.isInteger(gate?.attempt) ? gate.attempt : null,
    }))
  }
  return [...open.values()].sort(
    (left, right) => compareStrings(left.path, right.path) || compareStrings(left.waitingOn, right.waitingOn),
  )
}

/**
 * 目标 `path` 自身或其子树内的等待者（按路径段比较：`/plan-a` 命中 `/plan-a/sub`，不命中 `/plan-ab`）。
 * @param {Array<{path: string}>} waiting
 * @param {string} path
 * @returns {Array<object>}
 */
export function waitingInSubtree(waiting, path) {
  if (!isValidPathShape(path)) return []
  return (Array.isArray(waiting) ? waiting : []).filter((item) => isSameOrAncestorPath(path, item.path))
}

/**
 * run 账本里出现过的计划路径（任何带 `payload.path` 的事件——`plan/opened` 亦在其内）。
 * 「属于该 run 的会话子树」以账本为据——根 run 的 path 是 `/`，它语法上是一切路径的祖先，
 * 所以归属判定不能只看前缀，还要求目标 path 是这个 run 真实打开过的计划。
 * @param {Array<{event?: string, payload?: object}>} entries
 * @returns {Set<string>}
 */
export function knownPlanPaths(entries) {
  /** @type {Set<string>} */
  const paths = new Set()
  for (const entry of Array.isArray(entries) ? entries : []) {
    const path = entry?.payload?.path
    if (isValidPathShape(path)) paths.add(path)
  }
  return paths
}

/**
 * 中断目标是否属于该 run 的会话子树（docs/18 §6 加固②）：目标须是 run 自身 path 或其子树，
 * 且是该 run 账本里出现过的计划路径。不满足 → 调用方以 `E_PATH_OUT_OF_SCOPE` 拒绝（零账本）。
 * @param {Array<{event?: string, payload?: object}>} entries 该 run 的账本条目
 * @param {string} runPath
 * @param {string} path
 * @returns {boolean}
 */
export function targetInRunSubtree(entries, runPath, path) {
  if (!isValidPathShape(path) || !isValidPathShape(runPath)) return false
  if (path === runPath) return true
  return isSameOrAncestorPath(runPath, path) && knownPlanPaths(entries).has(path)
}

/**
 * 中断请求的形状校验与派生（不读账本、不写账本）。非法 → `E_USAGE`。
 * @param {string} runId
 * @param {string} path
 * @param {{ source?: string, capability?: unknown, [key: string]: unknown }} [options]
 * @returns {{ runId: string, path: string, source: string, actor: string, capability: unknown }}
 */
export function resolveInterruptRequest(runId, path, options = {}) {
  if (nonEmptyString(runId) === null) {
    throw flowError(ERROR_CODES.E_USAGE, 'injectInterrupt：runId 必须是非空字符串', { field: 'runId' })
  }
  if (!isValidPathShape(path)) {
    throw flowError(ERROR_CODES.E_USAGE, 'injectInterrupt：path 必须是 `/` 或 `/a/b` 形状的计划路径', {
      field: 'path',
      path: typeof path === 'string' ? path : null,
    })
  }
  const source = options?.source
  if (!INTERRUPT_SOURCES.includes(source)) {
    throw flowError(ERROR_CODES.E_USAGE, `injectInterrupt：source 必须是 ${INTERRUPT_SOURCES.join(' | ')} 之一`, {
      field: 'source',
      source: nonEmptyString(source),
      allowed: [...INTERRUPT_SOURCES],
    })
  }
  // actor 由 source 派生：调用方即使带了 `actor` 也一律忽略（docs/18 §6 加固③）。
  return {
    runId,
    path,
    source,
    actor: INTERRUPT_ACTORS[source],
    capability: options?.capability ?? null,
  }
}

/**
 * 给「非活跃 run」的账本追加一条事件时使用的 order（与引擎 resume 追加同式：epoch = 账本最大 epoch，
 * rank 0 / 无节点 / attempt 0，`sub` = 同键既有条目数）。
 * @param {Array<{order?: {epoch?: number, rank?: number, nodeId?: string, attempt?: number, cls?: number}}>} entries
 * @param {string} event
 * @returns {object | null} v1 账本（无 order）返回 null——调用方决定是否支持
 */
export function nextExternalOrder(entries, event) {
  const cls = EVENT_CLS[event]
  if (cls === undefined) {
    throw flowError(ERROR_CODES.E_JOURNAL_WRITE_FAILED, `事件 ${event} 没有 order cls 映射`, { event })
  }
  const list = Array.isArray(entries) ? entries : []
  let epoch = 0
  for (const entry of list) {
    const orderEpoch = entry?.order?.epoch
    if (Number.isInteger(orderEpoch) && orderEpoch > epoch) epoch = orderEpoch
  }
  if (epoch < 1) return null
  let sub = 0
  for (const entry of list) {
    const order = entry?.order
    if (
      order?.epoch === epoch && order.rank === 0 && order.nodeId === '' &&
      order.attempt === 0 && order.cls === cls
    ) {
      sub += 1
    }
  }
  return buildOrder({ epoch, rank: 0, nodeId: '', attempt: 0, cls, sub })
}
