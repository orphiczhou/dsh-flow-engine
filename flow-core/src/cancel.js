/**
 * URE/T-U17（K-3）取消终态：纯函数模块（U-R05a / AI-17 / U-20）。
 *
 * 口径（docs/18 §6「RunHandle 与取消」、docs/20 AI-17）：
 * - 取消锚点 = `cancel/requested`（不是 ack）；锚点之后到 `run/ended` 之前只允许白名单事件：
 *   `cancel/*`、`gate/stray`、`late/resultDropped`、`interrupt/rejected`、`artifact/written`；
 *   `node/spawned`、`plan/opened`、`verify/result`、`gate/applied{resumed}` 一律禁止。
 * - 取消后迟到的节点结果**不静默丢弃**：以 `late/resultDropped{path, kind, seq, reason}` 留痕
 *   （`seq` = 该 attempt 的 `node/start` 序号；`kind` = `settled|failed`）。
 * - 每个 await 之后复查取消（`assertRunActive(c, phase)`），取消后拒绝 spawn / adopt / verify / apply /
 *   plan 打开与关闭；取消是终态：`resume` 不得复活已 CANCELLED 的 run（M1 既有口径不变）。
 *
 * 引擎面隔离（docs/19 §4）：本模块的新语义**只对 `engineFace:"dag"` 生效**；`flow_*` 面保持 M1 行为
 * （无 `cancel/requested` 锚点、无 `late/resultDropped`、`run/ended` 不带 `reason/cancelledBy`）。
 * 调用方（engine.js）负责按 `c.engineFace` 取舍；本模块不读 journal、不写账（HB-1 结构断言：
 * 除 engine.js / journal.js 外的 src 文件不得出现 JOURNAL_EVENT 或 .append(）。
 */
import { ERROR_CODES, FlowError } from './errors.js'
import { isValidPathShape } from './journal.js'
import { isSameOrAncestorPath, ROOT_PATH } from './scope.js'
import { canonicalJson, sha256Hex } from './util.js'

/** `assertRunActive` 的受保护阶段闭集（U-18：取消后这些动作一律被拒）。 */
export const CANCEL_PHASES = Object.freeze([
  'spawn',
  'adopt',
  'verify',
  'apply',
  'plan-open',
  'plan-close',
  'settle',
  'resume',
])

/** 取消锚点之后、终态之前允许出现的事件名闭集（AI-17 白名单）。 */
export const AFTER_CANCEL_ANCHOR_ALLOWLIST = Object.freeze([
  'cancel/requested',
  'cancel/propagated',
  'cancel/ack',
  'gate/stray',
  'late/resultDropped',
  'interrupt/rejected',
  'artifact/written',
  // URE/T-U31：取消结算顺序 ③「最后 path/ended / run/ended」（docs/18 §6）——path 收口记录紧跟终态。
  'path/ended',
])

/** 节点级取消错误码（M1 既有）：迟到结果里出现这些码说明是「取消本身」，不是迟到的业务结果。 */
const CANCEL_ERROR_CODES = new Set([ERROR_CODES.E_RUN_CANCELLED, ERROR_CODES.E_NODE_CANCELLED])

/**
 * 是否已请求取消（外部 cancel / 兄弟失败传播 / 墙钟到点都体现为 run 级 signal abort）。
 * @param {{ signal: { aborted: boolean }, wallClockExceeded?: boolean }} c
 */
export function isCancelRequested(c) {
  return c?.signal?.aborted === true || c?.wallClockExceeded === true
}

/**
 * 取消错误的确定性形状（与 engine `_cancelledError` 同口径：墙钟到点 = E_GATE_BUDGET_DURATION，
 * 其余 = E_RUN_CANCELLED；details 带 reason/budget、节点与路径）。
 * @param {any} c
 * @param {{ node?: any, attempt?: number, phase?: string }} [ctx]
 */
export function cancelErrorInfo(c, ctx = {}) {
  const node = ctx.node ?? null
  const extra = {
    ...(node ? { nodeId: node.id, attempt: ctx.attempt ?? null } : {}),
    ...(c?.runPath !== undefined ? { path: c.runPath } : {}),
    ...(ctx.phase ? { phase: ctx.phase } : {}),
  }
  if (c?.wallClockExceeded === true) {
    const limit = c?.budgets?.maxWallClockMs
    return {
      code: ERROR_CODES.E_GATE_BUDGET_DURATION,
      message: `run 总耗时超过预算 maxWallClockMs=${limit}`,
      details: { budget: 'maxWallClockMs', limit, ...extra },
    }
  }
  const reason = String(c?.signal?.reason ?? '')
  return {
    code: ERROR_CODES.E_RUN_CANCELLED,
    message: `run 被取消：${reason}`,
    details: { reason, ...extra },
  }
}

/**
 * 每个 await 之后的取消复查（U-18）：已取消 → 抛确定性取消错误（FlowError，具名码直通）。
 * @param {any} c
 * @param {string} phase CANCEL_PHASES 之一（未知阶段 = 编程错误，抛普通 Error，不占用运行错误码）
 * @param {{ node?: any, attempt?: number }} [ctx]
 */
export function assertRunActive(c, phase, ctx = {}) {
  if (!CANCEL_PHASES.includes(phase)) {
    // 编程错误（不是运行期故障）：不占用任何 E_* 运行错误码。
    throw new Error(`assertRunActive：未知阶段 "${String(phase)}"`)
  }
  if (!isCancelRequested(c)) return
  // 阶段名随错误落账（details.phase）：审计可从 node/settled.error 直接看出「取消复查拦在哪一步」。
  const info = cancelErrorInfo(c, { ...ctx, phase })
  throw new FlowError(info.code, info.message, info.details)
}

/** 取消标识：`c-` + 16 位十六进制；同一 (runId, reason, 时刻) 确定性可重算（`sha256Hex` 带 `sha256:` 前缀，此处只取十六进制摘要）。 */
export function deriveCancelId(runId, reason, at) {
  const digest = sha256Hex(canonicalJson({ runId, reason: String(reason ?? ''), at }))
  const hex = digest.startsWith('sha256:') ? digest.slice('sha256:'.length) : digest
  return 'c-' + hex.slice(0, 16)
}

/**
 * `cancel/requested` 负荷（AI-17：`cancelId, mode, targetPath, targetSessionIds[], reason`）。
 * @param {any} c
 * @param {{ reason: string, at: number, sessionIds?: string[] }} input
 */
export function buildCancelRequestedPayload(c, { reason, at, sessionIds }) {
  return {
    cancelId: deriveCancelId(c.runId, reason, at),
    mode: 'run',
    targetPath: c.runPath ?? '/',
    targetSessionIds: [...new Set((sessionIds ?? []).filter((id) => typeof id === 'string' && id !== ''))].sort(),
    reason: String(reason ?? ''),
    requestedAt: at,
  }
}

/**
 * 迟到结果负荷：`late/resultDropped{path, kind, seq, reason}`（`seq` = 该 attempt 的 node/start 序号）。
 * @param {any} c
 * @param {{ nodeId: string, attempt?: number|null, startSeq?: number|null, outcomeKind?: string|null, errorCode?: string|null }} item
 */
export function buildLateDroppedPayload(c, item) {
  return {
    path: c.runPath ?? '/',
    kind: item.errorCode ? 'failed' : 'settled',
    seq: Number.isInteger(item.startSeq) ? item.startSeq : null,
    reason: 'run-cancelled',
    nodeId: item.nodeId,
    attempt: item.attempt ?? null,
    outcomeKind: item.outcomeKind ?? null,
    ...(item.errorCode ? { errorCode: item.errorCode } : {}),
  }
}

/**
 * 从 settle 队列挑出「迟到的真实结果」并按逻辑序（rank,nodeId,attempt）排序。
 * 取消本身产生的错误项（E_RUN_CANCELLED / E_NODE_CANCELLED）不算迟到结果，跳过。
 * @param {any} c
 * @param {Array<{ nodeId: string, outcome?: any, error?: any }>} queue
 */
export function selectLateSettles(c, queue) {
  const items = []
  for (const item of queue ?? []) {
    const state = c.nodeStates.get(item.nodeId)
    const attempt = item.outcome?.attempt ?? item.error?.attempt ?? state?.attempts ?? 0
    const errorCode = item.outcome ? null : String(item.error?.code ?? '')
    if (item.outcome == null && CANCEL_ERROR_CODES.has(errorCode)) continue
    if (item.outcome == null && errorCode === '') continue
    items.push({
      nodeId: item.nodeId,
      attempt,
      startSeq: state?.lastStartSeq ?? null,
      outcomeKind: item.outcome ? String(item.outcome.kind ?? 'settled') : null,
      errorCode: item.outcome ? null : errorCode,
    })
  }
  items.sort((left, right) => {
    const rankLeft = c.ranks?.get(left.nodeId) ?? 0
    const rankRight = c.ranks?.get(right.nodeId) ?? 0
    if (rankLeft !== rankRight) return rankLeft - rankRight
    if (left.nodeId !== right.nodeId) return left.nodeId < right.nodeId ? -1 : 1
    return (left.attempt ?? 0) - (right.attempt ?? 0)
  })
  return items
}

/**
 * 执行器迟到结果的分类（T-U17 钩子用）：run 级取消后执行器才返回的真实结果。
 * - 取消本身产生的错误（E_RUN_CANCELLED / E_NODE_CANCELLED）与空返回 → `null`（不算迟到结果）；
 * - 其余 → `{ kind: 'settled' | 'failed', errorCode }`。
 * @param {any} late
 */
export function classifyLateExecutorResult(late) {
  if (late === null || late === undefined) return null
  const errorCode = late && typeof late === 'object' && late.error ? String(late.error.code ?? '') : ''
  if (CANCEL_ERROR_CODES.has(errorCode)) return null
  return { kind: errorCode === '' ? 'settled' : 'failed', errorCode: errorCode === '' ? null : errorCode }
}

/** 取消锚点之后是否允许出现某事件（离线序校验器 T-U29/T-U33 与运行期共用同一白名单）。 */
export function isAllowedAfterCancelAnchor(eventName) {
  if (typeof eventName !== 'string') return false
  if (eventName.startsWith('cancel/')) return true
  return AFTER_CANCEL_ANCHOR_ALLOWLIST.includes(eventName)
}

/** URE/T-U03：根级取消的缺省原因（与 M1 `cancel()` 缺省一致）。 */
export const CANCEL_RUN_DEFAULT_REASON = 'cancelled by caller'

/** URE/T-U03：`cancelRun(runId, options)` 的 options 键闭集（T-U30 起含 `path`）。 */
export const CANCEL_RUN_OPTION_KEYS = Object.freeze(['reason', 'path'])

/** URE/T-U03：取消回执的状态闭集。 */
export const CANCEL_RUN_STATUSES = Object.freeze(['requested', 'not-active'])

/** URE/T-U30：取消目标解析结果闭集（与账本 `cancel/*{mode}` 同名同义：`run` = 覆盖 run 根路径；`path` = 子路径）。 */
export const CANCEL_RUN_MODES = Object.freeze(['run', 'path'])

/**
 * URE/T-U30：path 级取消的目标路径归一（docs/18 §6「path 级取消」）。
 * 形状与 `engine.injectInterrupt` 的 path 口径一致（`/` 或 `/a/b`；UB-14：路径只由引擎派生，调用方不得自造 `.`/`..`/空段）。
 * 非法形状 → `E_USAGE`（校验先于任何 abort，零副作用）。
 * @param {unknown} path
 * @returns {string}
 */
export function normalizeCancelPath(path) {
  if (!isValidPathShape(path)) {
    throw new FlowError(ERROR_CODES.E_USAGE, 'cancelRun：path 必须是 `/` 或 `/a/b` 形状的计划路径', { path: path ?? null })
  }
  return path
}

/**
 * URE/T-U30：前缀匹配（按路径段，不做字符串前缀误判：`/a` 不命中 `/ab`）。
 * 返回 `paths` 中落在 `prefixPath` 子树内（含自身）的路径，保持输入顺序（输入应无重复）。
 * @param {unknown} paths
 * @param {string} prefixPath
 * @returns {string[]}
 */
export function selectPathsInSubtree(paths, prefixPath) {
  const list = Array.isArray(paths) ? paths : []
  return list.filter((path) => typeof path === 'string' && isSameOrAncestorPath(prefixPath, path))
}

/**
 * URE/T-U30：取消目标解析（纯函数；「开着的子路径」由调用方从账本派生后给入——账本是唯一事实源）。
 * - `path` 覆盖 run 根路径（自身或祖先）→ `{ mode: 'run', paths: [runPath] }`（根级取消，T-U03 链路）；
 * - 否则取开着的子路径中落在 `path` 子树内者 → `{ mode: 'path', paths }`（`paths` 为空 = 该路径下无活跃对象）。
 * @param {{ runPath: string, openPaths: string[], path: string }} args
 * @returns {{ mode: 'run' | 'path', paths: string[] }}
 */
export function resolveCancelTarget({ runPath, openPaths, path }) {
  if (isSameOrAncestorPath(path, runPath)) return { mode: 'run', paths: [runPath] }
  return { mode: 'path', paths: selectPathsInSubtree(openPaths, path) }
}

/**
 * URE/T-U03（K-12）取消入口的入参归一（docs/16 U-R05：`cancel(runId, path?)`）。
 * - `runId`：非空字符串；
 * - `options`：缺省 `{}`（`undefined`）；须为非数组对象（`null` 亦拒）；键闭集 `{ reason, path }`；
 * - `reason`：缺省 `'cancelled by caller'`；须为非空字符串；
 * - `path`（T-U30）：缺省根路径 `/`；给出时须为 `/` 或 `/a/b` 形状（不得静默纠正）。
 * 非法入参一律 `E_USAGE`；校验先于任何 abort（零副作用）。
 * @param {unknown} runId
 * @param {unknown} options
 * @returns {{ runId: string, reason: string, path: string }}
 */
export function normalizeCancelRunArgs(runId, options) {
  if (typeof runId !== 'string' || runId.trim() === '') {
    throw new FlowError(ERROR_CODES.E_USAGE, 'cancelRun：runId 必须是非空字符串', { runId: runId ?? null })
  }
  if (options !== undefined && (typeof options !== 'object' || Array.isArray(options) || options === null)) {
    throw new FlowError(ERROR_CODES.E_USAGE, 'cancelRun：options 必须是对象', { optionsType: Array.isArray(options) ? 'array' : options === null ? 'null' : typeof options })
  }
  const opts = options === undefined ? {} : options
  const keys = Object.keys(opts)
  const unknown = keys.filter((key) => !CANCEL_RUN_OPTION_KEYS.includes(key))
  if (unknown.length > 0) {
    throw new FlowError(ERROR_CODES.E_USAGE, `cancelRun：options 不支持的键：${unknown.join(', ')}`, { unknown })
  }
  const reason = opts.reason === undefined ? CANCEL_RUN_DEFAULT_REASON : opts.reason
  if (typeof reason !== 'string' || reason.trim() === '') {
    throw new FlowError(ERROR_CODES.E_USAGE, 'cancelRun：reason 必须是非空字符串', { reasonType: typeof reason })
  }
  const path = opts.path === undefined ? ROOT_PATH : normalizeCancelPath(opts.path)
  return { runId, reason, path }
}

/**
 * URE/T-U03：取消入口的同步回执（T-U30 起统一带 `path` / `mode`）。
 * - 形状 `{ runId, path, mode, requested, status, reason }`：`path` = 归一后的目标路径（缺省 `/`）；
 *   `mode` = 目标解析结果（`run` = 覆盖 run 根路径；`path` = 子路径）；
 * - 命中 → `requested: true`、`status: 'requested'`、`reason` = 首次取消原因（重复调用不覆盖）；
 * - 未命中 → `requested: false`、`status: 'not-active'`、`reason: null`。
 * 回执只表示「取消信号已发出」；级联（子会话 abort / dispose）与终态以账本 `run/ended` 为准。
 * @param {string} runId
 * @param {{ reason?: string } | null} handle
 * @param {boolean} requested
 * @param {{ mode?: string, path?: string }} [target] 解析结果（`mode` + 调用方请求的目标路径）
 */
export function buildCancelRunResult(runId, handle, requested, target) {
  const reason = requested && handle !== null && typeof handle?.reason === 'string' ? handle.reason : null
  return {
    runId,
    path: typeof target?.path === 'string' ? target.path : ROOT_PATH,
    mode: target?.mode === 'path' ? 'path' : 'run',
    requested,
    status: requested ? 'requested' : 'not-active',
    reason,
  }
}
