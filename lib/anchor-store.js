/**
 * journal 外部锚点（ADR-018 / D16，"最小锚点"）：用宿主 `ctx.storageDomain` 在**工作区之外**
 * 维护每个 run 的摘要链锚点，检测工作区 journal 的伪造/替换/前缀截断/回滚。
 *
 * 数据模型（domain `flow_anchor` v1，表 `anchors`，主键 runId；<1KB/run，不含 outputs/prompt）：
 *   create（run/created 落账后、执行任何节点前）：
 *     { runId, anchorRef, state:'open', rootRealpath, runCwd, flowHash, flowSource,
 *       permTier, callerOrigin, lastSeq, lastHash, createdAt }
 *   finalize（run/ended 落账后）：
 *     { ...create, state:'finalized', lastSeq, lastHash, status, updatedAt }
 *
 * 读侧状态（compareAnchorWithJournal，纯函数）：
 *   verified    —— 两锚齐全且本地链/状态/根/流程哈希全部一致；
 *   unfinalized —— create 锚在、finalize 缺失，且本地链在 create 点仍与锚一致（崩溃中断，合法，允许 resume）；
 *   corrupted   —— 换绑/替换/回滚/截断/追加/状态不符（**不渲染 output**）；
 *   unverified  —— 无锚点（anchored 模式下，fail-closed 不渲染）；或能力降级（degraded，可见降级但正常渲染）；
 *   stale       —— 锚点在而 journal/root 已删除。
 *
 * 写失败语义（ADR-018）：create 失败 → `E_ANCHOR_UNAVAILABLE`（fail-closed，run 不执行任何节点）；
 * finalize 失败 → 由调用方标 `unverified-tail`（不改写 run 结果）。
 *
 * 宿主能力降级（用户决策 A，2026-11-09）：宿主**根本没有 storageDomain 服务**时不做 fail-closed，
 * 而是 `degraded` 模式（integrity 恒 unverified + 回显 `degraded:true` + 高声告警）；
 * 服务在但 `open()` 失败 → `unavailable`（写路径 fail-closed）。
 */

import path from 'node:path'
/** domain 名称/版本（plain spec；外部插件不 import 宿主包）。 */
export const FLOW_ANCHOR_DOMAIN = 'flow_anchor'
export const FLOW_ANCHOR_VERSION = 1
export const FLOW_ANCHOR_TABLE = 'anchors'

/** pass-through valueSchema（鸭子类型：storageDomain 只要求 `.parse()`）。 */
const PASS_THROUGH_SCHEMA = Object.freeze({
  parse: (value) => value,
  safeParse: (value) => ({ success: true, data: value }),
})

/** 手写 plain spec（对齐 `@deepseek-ai/dsh-storage-domain` 的 open 校验面）。 */
export const FLOW_ANCHOR_SPEC = Object.freeze({
  name: FLOW_ANCHOR_DOMAIN,
  version: FLOW_ANCHOR_VERSION,
  layout: 'single',
  tables: {
    [FLOW_ANCHOR_TABLE]: { valueSchema: PASS_THROUGH_SCHEMA },
  },
})

/** 路径文本等值（Windows 大小写不敏感）。 */
function samePathText(left, right) {
  if (typeof left !== 'string' || typeof right !== 'string') return false
  if (process.platform === 'win32') return left.toLowerCase() === right.toLowerCase()
  return left === right
}

function cloneValue(value) {
  if (value === undefined || value === null) return null
  try {
    return JSON.parse(JSON.stringify(value))
  } catch {
    return null
  }
}

function anchorFailure(code, message, details = {}) {
  const error = new Error(message)
  error.code = code
  error.details = details
  return error
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

/**
 * 创建锚点存储（惰性 open；供 `lib/tools.js` 使用）。
 *
 * @param {{
 *   getDomain?: () => any,          // () => ctx.storageDomain / ctx.get('storageDomain')
 *   enabled?: boolean,              // config.anchorEnabled（false = 排障模式：恒 unverified）
 *   log?: (message: string) => void,
 *   maxOpenRetries?: number,        // already-open 重试（HMR 重载）
 *   openRetryDelayMs?: number,
 *   now?: () => number,
 * }} [options]
 */
export function createAnchorStore(options = {}) {
  const getDomain = typeof options.getDomain === 'function' ? options.getDomain : () => undefined
  const enabled = options.enabled !== false
  const log = options.log ?? (() => {})
  const maxOpenRetries = Number.isInteger(options.maxOpenRetries) ? options.maxOpenRetries : 5
  const openRetryDelayMs = Number.isFinite(options.openRetryDelayMs) ? options.openRetryDelayMs : 40
  const now = options.now ?? (() => Date.now())

  /** @type {'disabled' | 'idle' | 'anchored' | 'degraded' | 'unavailable'} */
  let mode = enabled ? 'idle' : 'disabled'
  /** @type {any} */
  let domain = null
  /** @type {Promise<any> | null} */
  let opening = null
  let closed = false

  /** 探测/打开 domain；服务缺失 → degraded（不 memoize，允许晚挂载后重试）。 */
  async function ensureDomain() {
    if (!enabled || closed) return null
    if (domain !== null) return domain
    /** @type {any} */
    let facility
    try {
      facility = getDomain()
    } catch {
      facility = undefined
    }
    if (!facility || typeof facility.open !== 'function') {
      if (mode !== 'degraded') log('anchor: host service storageDomain 不可用 → 锚点降级（integrity 恒 unverified，回显 degraded）')
      mode = 'degraded'
      return null
    }
    if (opening === null) {
      opening = (async () => {
        for (let attempt = 0; ; attempt += 1) {
          try {
            const opened = await facility.open(FLOW_ANCHOR_SPEC)
            domain = opened
            mode = 'anchored'
            return opened
          } catch (error) {
            const message = String(/** @type {any} */ (error)?.message ?? error)
            const alreadyOpen = /already[\s_-]?open/i.test(message) || /** @type {any} */ (error)?.code === 'ALREADY_OPEN'
            if (alreadyOpen && attempt < maxOpenRetries) {
              await sleep(openRetryDelayMs)
              continue
            }
            mode = 'unavailable'
            log(`anchor: storageDomain.open 失败（锚点写路径 fail-closed）：${message}`)
            return null
          }
        }
      })()
    }
    const opened = await opening
    if (opened === null) opening = null // 允许后续重新尝试
    return opened
  }

  /** 当前能力状态（供工具层决定 fail-closed/降级）。 */
  async function availability() {
    if (!enabled) return { mode: 'disabled', reason: 'anchorEnabled=false（排障模式：integrity 恒 unverified）' }
    if (closed) return { mode: 'disabled', reason: 'anchor store closed' }
    const opened = await ensureDomain()
    if (opened !== null) return { mode: 'anchored', domain: FLOW_ANCHOR_DOMAIN }
    return {
      mode,
      reason:
        mode === 'unavailable'
          ? 'storageDomain 服务存在但 open 失败（锚点写路径 fail-closed）'
          : '宿主未提供 storageDomain 服务（锚点能力降级，integrity 恒 unverified）',
    }
  }

  /** @returns {any} */
  function table() {
    if (domain === null) return null
    try {
      return domain.table(FLOW_ANCHOR_TABLE)
    } catch (error) {
      log(`anchor: domain.table('${FLOW_ANCHOR_TABLE}') 失败：${String(/** @type {any} */ (error)?.message ?? error)}`)
      return null
    }
  }

  /**
   * 写入 create 锚点（run/created 落账后调用）。
   * - degraded/disabled → 不写、不抛（可见降级）；
   * - unavailable / 写失败 → 抛 E_ANCHOR_UNAVAILABLE（fail-closed，run 不得执行节点）。
   * @param {Record<string, any>} record
   * @returns {Promise<{ mode: string, anchor?: object, reason?: string }>}
   */
  async function create(record) {
    const availabilityState = await availability()
    if (availabilityState.mode === 'degraded' || availabilityState.mode === 'disabled') {
      return { mode: availabilityState.mode, reason: availabilityState.reason }
    }
    if (availabilityState.mode === 'unavailable') {
      throw anchorFailure('E_ANCHOR_UNAVAILABLE', `anchor.create 不可用：${availabilityState.reason}`, {
        runId: record?.runId,
        anchorMode: availabilityState.mode,
      })
    }
    const anchorTable = table()
    if (anchorTable === null) {
      throw anchorFailure('E_ANCHOR_UNAVAILABLE', 'anchor.create 失败：domain table 不可用', { runId: record?.runId })
    }
    const anchor = {
      runId: record.runId,
      anchorRef: record.anchorRef ?? `${FLOW_ANCHOR_DOMAIN}:${record.runId}`,
      state: 'open',
      rootRealpath: record.rootRealpath ?? null,
      runCwd: record.runCwd ?? null,
      flowHash: record.flowHash ?? null,
      flowSource: record.flowSource ?? null,
      permTier: record.permTier ?? null,
      callerOrigin: record.callerOrigin ?? null,
      lastSeq: record.lastSeq ?? null,
      lastHash: record.lastHash ?? null,
      createdAt: record.createdAt ?? now(),
    }
    try {
      await anchorTable.put(anchor.runId, anchor)
    } catch (error) {
      throw anchorFailure('E_ANCHOR_UNAVAILABLE', `anchor.create 写入失败：${String(/** @type {any} */ (error)?.message ?? error)}`, {
        runId: record.runId,
      })
    }
    return { mode: 'anchored', anchor }
  }

  /**
   * 写入/更新 finalize 锚点（run/ended 落账后调用）；失败返回结构化结果（调用方标 unverified-tail）。
   * @param {string} runId
   * @param {{ lastSeq: number | null, lastHash: string | null, status: string, decidedSources?: unknown }} facts
   */
  async function finalize(runId, facts = {}) {
    const availabilityState = await availability()
    if (availabilityState.mode === 'degraded' || availabilityState.mode === 'disabled') {
      return { ok: false, mode: availabilityState.mode, reason: availabilityState.reason }
    }
    if (availabilityState.mode === 'unavailable') {
      return { ok: false, mode: 'unavailable', reason: availabilityState.reason }
    }
    const anchorTable = table()
    if (anchorTable === null) return { ok: false, mode: 'unavailable', reason: 'domain table 不可用' }
    try {
      const existing = cloneValue(anchorTable.get(runId))
      const anchor = {
        ...(existing ?? { runId }),
        runId,
        state: 'finalized',
        lastSeq: facts.lastSeq ?? null,
        lastHash: facts.lastHash ?? null,
        status: facts.status ?? 'unknown',
        ...(facts.decidedSources !== undefined ? { decidedSources: facts.decidedSources } : {}),
        updatedAt: now(),
      }
      await anchorTable.put(runId, anchor)
      return { ok: true, mode: 'anchored', anchor }
    } catch (error) {
      return { ok: false, mode: 'unavailable', reason: `anchor.finalize 失败：${String(/** @type {any} */ (error)?.message ?? error)}` }
    }
  }

  /**
   * 读锚点；anchored 模式下读失败也返回 { ok:false }（调用方按不可用处理）。
   * @param {string} runId
   * @returns {Promise<{ mode: string, anchor?: object | null, reason?: string }>}
   */
  async function read(runId) {
    const availabilityState = await availability()
    if (availabilityState.mode === 'degraded' || availabilityState.mode === 'disabled') {
      return { mode: availabilityState.mode, anchor: null, reason: availabilityState.reason }
    }
    if (availabilityState.mode === 'unavailable') {
      return { mode: 'unavailable', anchor: null, reason: availabilityState.reason }
    }
    const anchorTable = table()
    if (anchorTable === null) return { mode: 'unavailable', anchor: null, reason: 'domain table 不可用' }
    try {
      const value = anchorTable.get(runId)
      return { mode: 'anchored', anchor: cloneValue(value) }
    } catch (error) {
      return { mode: 'unavailable', anchor: null, reason: `anchor.read 失败：${String(/** @type {any} */ (error)?.message ?? error)}` }
    }
  }

  /** 关闭 domain（插件 disposer 调用；幂等）。 */
  async function close() {
    if (closed) return
    closed = true
    const target = domain
    domain = null
    opening = null
    if (target && typeof target.close === 'function') {
      try {
        await target.close()
      } catch (error) {
        log(`anchor: domain.close 失败（忽略）：${String(/** @type {any} */ (error)?.message ?? error)}`)
      }
    }
  }

  return {
    domainName: FLOW_ANCHOR_DOMAIN,
    availability,
    create,
    finalize,
    read,
    close,
    get mode() {
      return mode
    },
  }
}

/**
 * 锚点 ↔ 本地 journal 事实比对（纯函数；ADR-018 读路径校验 + PRD FR-6.2 崩溃三态）。
 *
 * @param {{
 *   anchor: object | null,
 *   facts: {
 *     journalExists: boolean,
 *     entries?: any[],
 *     lastSeq: number | null,
 *     lastHash: string | null,
 *     status: string | null,
 *     flowHash: string | null,
 *     rootRealpath: string | null,
 *   },
 * }} input
 * @returns {{ integrity: 'verified'|'unfinalized'|'unverified'|'corrupted'|'stale', reasons: string[] }}
 */
export function compareAnchorWithJournal(input) {
  const anchor = input?.anchor ?? null
  const facts = input?.facts ?? {}
  /** @type {string[]} */
  const reasons = []
  if (!facts.journalExists) {
    if (anchor !== null) return { integrity: 'stale', reasons: ['锚点存在但 journal 缺失（storage 根可能已被删除）'] }
    return { integrity: 'unverified', reasons: ['journal 缺失，无锚点可校验'] }
  }
  if (anchor === null) return { integrity: 'unverified', reasons: ['E_RUN_UNANCHORED（无 create 锚点）'] }

  if (typeof anchor.rootRealpath === 'string' && anchor.rootRealpath !== '' && typeof facts.rootRealpath === 'string' && facts.rootRealpath !== '') {
    if (!samePathText(anchor.rootRealpath, facts.rootRealpath)) {
      reasons.push(`锚点 rootRealpath 不匹配（anchor=${anchor.rootRealpath}，journal=${facts.rootRealpath}）`)
    }
  }
  if (typeof anchor.flowHash === 'string' && anchor.flowHash !== '' && typeof facts.flowHash === 'string' && facts.flowHash !== '') {
    if (anchor.flowHash !== facts.flowHash) reasons.push('锚点 flowHash 不匹配（流程定义被替换）')
  }

  if (anchor.state === 'finalized') {
    if (anchor.lastSeq !== facts.lastSeq) reasons.push(`终态锚点 lastSeq 不匹配（anchor=${anchor.lastSeq}，journal=${facts.lastSeq}）：截断/回滚/追加`)
    if (anchor.lastHash !== facts.lastHash) reasons.push('终态锚点 lastHash 不匹配：journal 被替换/改写')
    if (anchor.status !== facts.status) reasons.push(`终态锚点 status 不匹配（anchor=${anchor.status}，journal=${facts.status}）`)
    if (reasons.length > 0) return { integrity: 'corrupted', reasons }
    return { integrity: 'verified', reasons: [] }
  }

  // 非终态（open）：本地链必须覆盖 create 锚点且该 seq 的 hash 一致（否则是截断/替换）。
  if (typeof anchor.lastSeq === 'number') {
    if (typeof facts.lastSeq !== 'number' || facts.lastSeq < anchor.lastSeq) {
      reasons.push(`journal 长度 ${facts.lastSeq} 小于 create 锚点 lastSeq=${anchor.lastSeq}（前缀截断）`)
    } else if (Array.isArray(facts.entries)) {
      const atSeq = facts.entries.find((entry) => /** @type {any} */ (entry)?.seq === anchor.lastSeq)
      if (atSeq !== undefined && anchor.lastHash !== null && /** @type {any} */ (atSeq).hash !== anchor.lastHash) {
        reasons.push(`create 锚点 seq=${anchor.lastSeq} 的 hash 与 journal 不一致（替换攻击）`)
      }
    }
  }
  if (reasons.length > 0) return { integrity: 'corrupted', reasons }
  return { integrity: 'unfinalized', reasons: ['create 锚点在、finalize 缺（崩溃中断，合法；允许 resume）'] }
}
