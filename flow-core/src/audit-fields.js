/**
 * URE/T-U31（K-11）：审计字段读侧纯函数（docs/20 §5 事件模型 / AI-7a / AI-8 / AI-14）。
 *
 * - 账本是唯一事实源：这里只读账本、不持有内存态、不写 journal。
 * - 事件名的唯一解释者是写入方（`engine.js` 导出的 `AUDIT_EVENTS`）——本模块**不引用 `JOURNAL_EVENT`**
 *   （HB-1 结构断言：`src/` 下只有 engine.js / journal.js 解释账本事件名），词表由调用方随账本一起给入。
 * - 不抛错（除词表形状非法 → `E_FLOW_CONFIG`，fail-closed）：返回 `{ ok, violations[] }`。
 */
import { ERROR_CODES, flowError } from './errors.js'
import { clockCheck, sumPausedMs } from './scope.js'

/** `actor{kind,id}` 的 kind 闭集（docs/20 §5）。 */
export const AUDIT_ACTOR_KINDS = Object.freeze(['engine', 'session', 'center', 'human', 'policy', 'timeout'])
/** `node/spawned` 必须携带的生效路由键（AI-14 / U-54）。 */
export const SPAWNED_ROUTE_KEYS = Object.freeze(['provider', 'model', 'reasoningEffort', 'maxTokens', 'subagentDepth'])
/** 带预算快照的事件（AI-8 / U-52）。 */
export const BUDGET_SNAPSHOT_KEYS = Object.freeze(['nodes', 'retries', 'wallMs', 'activeMs', 'spent'])

const PATH_SHAPE = /^\/(?:[^\s/]+(?:\/[^\s/]+)*)?$/

/**
 * 校验审计词表形状（fail-closed：缺项即拒，不猜事件名）。
 * @param {{ runCreated?: string, runResumed?: string, runEnded?: string, nodeSpawned?: string, nodeRetried?: string,
 *           nodeAdopted?: string, scopeCheck?: string, gatePrefix?: string, gateWaiting?: string, gateDecided?: string,
 *           gateExpired?: string, gateCancelled?: string } | undefined} events
 * @returns {NonNullable<typeof events>}
 */
export function resolveAuditEvents(events) {
  if (events === null || events === undefined || typeof events !== 'object') {
    throw flowError(ERROR_CODES.E_FLOW_CONFIG, 'audit-fields：缺少审计词表（events）——账本事件名的解释者只能由写入方给入')
  }
  for (const key of [
    'runCreated',
    'runResumed',
    'runEnded',
    'nodeSpawned',
    'nodeRetried',
    'nodeAdopted',
    'scopeCheck',
    'gatePrefix',
    'gateWaiting',
    'gateDecided',
    'gateExpired',
    'gateCancelled',
  ]) {
    if (typeof events[key] !== 'string' || events[key] === '') {
      throw flowError(ERROR_CODES.E_FLOW_CONFIG, `audit-fields：审计词表缺项或非法：${key}`)
    }
  }
  return /** @type {NonNullable<typeof events>} */ (events)
}

/**
 * U-ADR-017 两式时钟快照（引擎写侧 `scope/check` / `budgetSnapshot` 与审计读侧重算共用同一实现）。
 *
 * - `runStart` = `run/created.ts`；
 * - `wallMs` = `now − runStart`（绝对墙钟）；
 * - 门禁等待窗口 = `gate/waiting{gateId, since}` → 同 gateId 的首条释放事件
 *   （`gate/decided.at` / `gate/cancelled.at` / `gate/expired.expiredAt`；仍等待 = 截至此刻 `now`）；
 *   窗口对不齐（at < since，如跨重启时钟回拨）→ `pausedUnverified`；
 * - `pausedMs` = Σ 窗口；`activeMs = max(0, wallMs − pausedMs)`。
 *
 * 账本派生 → 跨重启后此前已裁决的门禁窗口仍按裁决时刻收口（不随 now 增长）。
 *
 * @param {Array<{ seq?: number, event: string, payload?: Record<string, any> }>} entries 按 seq 升序
 * @param {{ events: Parameters<typeof resolveAuditEvents>[0], now: number }} options
 * @returns {{ now: number, runStart: number | null, wallMs: number, pausedMs: number, pausedUnverified: boolean, activeMs: number }}
 */
export function scopeClockSnapshot(entries, options) {
  const ev = resolveAuditEvents(options?.events)
  const now = Number.isFinite(options?.now) ? /** @type {number} */ (options.now) : 0
  const list = Array.isArray(entries) ? entries : []
  let runStart = null
  /** @type {Map<string, { since: number }>} */
  const waiting = new Map()
  /** @type {{ since: number, at: number }[]} */
  const windows = []
  const releaseAtOf = (event, payload) => {
    if (event === ev.gateExpired) return Number.isFinite(payload?.expiredAt) ? payload.expiredAt : Number.isFinite(payload?.at) ? payload.at : null
    return Number.isFinite(payload?.at) ? payload.at : null
  }
  for (const entry of list) {
    const event = entry?.event
    const payload = entry?.payload ?? {}
    if (event === ev.runCreated && runStart === null && Number.isFinite(entry?.ts)) runStart = entry.ts
    if (event === ev.gateWaiting && typeof payload?.gateId === 'string') {
      waiting.set(payload.gateId, { since: Number.isFinite(payload?.since) ? payload.since : 0 })
      continue
    }
    if (event === ev.gateDecided || event === ev.gateCancelled || event === ev.gateExpired) {
      const gateId = typeof payload?.gateId === 'string' ? payload.gateId : null
      if (gateId !== null && waiting.has(gateId)) {
        const item = /** @type {{ since: number }} */ (waiting.get(gateId))
        const at = releaseAtOf(event, payload)
        windows.push({ since: item.since, at: at ?? now })
        waiting.delete(gateId)
      }
    }
  }
  for (const item of waiting.values()) windows.push({ since: item.since, at: now })
  const { pausedMs, pausedUnverified } = sumPausedMs(windows)
  const wallMs = runStart === null ? 0 : Math.max(0, now - runStart)
  const { activeMs } = clockCheck({ runStart: 0, now: wallMs, pausedMs })
  return { now, runStart, wallMs, pausedMs, pausedUnverified, activeMs }
}

/**
 * U-03：每条事件 payload 带通用审计字段——`path`（/a/b 形状）、`planId`（键在）、`attempt`（正整数）、
 * `actor`（`{kind,id}` 或事件级字符串）、`deadline`（键在；`gate/*` 不要求——门禁自身截止归 T-U13）。
 * @param {Array<{ seq?: number, event: string, payload?: Record<string, any> }>} entries
 * @param {{ events?: Parameters<typeof resolveAuditEvents>[0] }} [options]
 * @returns {{ ok: boolean, violations: Array<Record<string, any>> }}
 */
export function auditCommonFields(entries, options = {}) {
  const ev = resolveAuditEvents(options.events)
  /** @type {Array<Record<string, any>>} */
  const violations = []
  const list = Array.isArray(entries) ? entries : []
  list.forEach((entry, index) => {
    const seq = Number.isInteger(entry?.seq) ? entry.seq : index
    const event = entry?.event
    const payload = entry?.payload ?? {}
    const miss = (code, message) => violations.push({ code, seq, event, message })
    if (typeof payload.path !== 'string' || !PATH_SHAPE.test(payload.path)) {
      miss('FIELD_INVALID', `事件 ${event}(seq ${seq}) 缺 path 或 path 形状非法：${JSON.stringify(payload.path)}`)
    }
    if (!('planId' in payload)) miss('FIELD_MISSING', `事件 ${event}(seq ${seq}) 缺 planId`)
    if (!Number.isInteger(payload.attempt) || payload.attempt < 1) {
      miss('FIELD_INVALID', `事件 ${event}(seq ${seq}) 缺 attempt 或非正整数：${JSON.stringify(payload.attempt)}`)
    }
    if (!('actor' in payload)) {
      miss('FIELD_MISSING', `事件 ${event}(seq ${seq}) 缺 actor`)
    } else if (payload.actor !== null && typeof payload.actor === 'object') {
      if (!AUDIT_ACTOR_KINDS.includes(payload.actor.kind) || typeof payload.actor.id !== 'string') {
        miss('FIELD_INVALID', `事件 ${event}(seq ${seq}) 的 actor 形状非法：${JSON.stringify(payload.actor)}`)
      }
    }
    if (typeof event === 'string' && !event.startsWith(ev.gatePrefix) && !('deadline' in payload)) {
      miss('FIELD_MISSING', `事件 ${event}(seq ${seq}) 缺 deadline`)
    }
  })
  return { ok: violations.length === 0, violations }
}

/**
 * U-50：按账本重算每条 `scope/check` 的 `pausedMs / activeMs / pausedUnverified`（AI-7a）。
 * 篡改等待窗口或暂停时长 → 与账本重算值不符 = 缺陷；`pausedUnverified:true` 本身即判缺陷（按 0 计，不隐藏）。
 * @param {Array<{ seq?: number, event: string, payload?: Record<string, any> }>} entries
 * @param {{ events?: Parameters<typeof resolveAuditEvents>[0] }} [options]
 * @returns {{ ok: boolean, violations: Array<Record<string, any>> }}
 */
export function auditScopeChecks(entries, options = {}) {
  const ev = resolveAuditEvents(options.events)
  /** @type {Array<Record<string, any>>} */
  const violations = []
  const list = Array.isArray(entries) ? entries : []
  let previousWallMs = null
  list.forEach((entry, index) => {
    const seq = Number.isInteger(entry?.seq) ? entry.seq : index
    if (entry?.event !== ev.scopeCheck) return
    const payload = entry?.payload ?? {}
    const miss = (code, message) => violations.push({ code, seq, event: entry.event, message })
    const wallMs = payload.wallMs
    if (!Number.isFinite(wallMs) || wallMs < 0) {
      miss('FIELD_INVALID', `scope/check(seq ${seq}) 的 wallMs 非法：${JSON.stringify(wallMs)}`)
      return
    }
    if (previousWallMs !== null && wallMs < previousWallMs) {
      miss('WALL_MS_REGRESSED', `scope/check(seq ${seq}) 的 wallMs 回退：${previousWallMs} → ${wallMs}`)
    }
    previousWallMs = wallMs
    if (payload.pausedUnverified === true) {
      miss('PAUSED_UNVERIFIED', `scope/check(seq ${seq}) 存在对不齐的等待窗口（pausedUnverified）：暂停时长按 0 计并判缺陷`)
    }
    // 以该条之前（含本条）的账本重算：此刻 = runStart + 记录的 wallMs。
    const head = list.slice(0, index + 1)
    const runStart = scopeClockSnapshot(head, { events: ev, now: 0 }).runStart
    if (runStart === null) {
      miss('FIELD_MISSING', `scope/check(seq ${seq}) 之前账本无 run/created.ts，无法重算时钟`)
      return
    }
    const expected = scopeClockSnapshot(head, { events: ev, now: runStart + wallMs })
    if (expected.pausedMs !== payload.pausedMs) {
      miss('PAUSED_MS_MISMATCH', `scope/check(seq ${seq}) 的 pausedMs=${JSON.stringify(payload.pausedMs)} 与账本重算不符（应为 ${expected.pausedMs}）`)
    }
    if (expected.activeMs !== payload.activeMs) {
      miss('ACTIVE_MS_MISMATCH', `scope/check(seq ${seq}) 的 activeMs=${JSON.stringify(payload.activeMs)} 与账本重算不符（应为 ${expected.activeMs}）`)
    }
    if (expected.pausedUnverified && payload.pausedUnverified !== true) {
      miss('PAUSED_UNVERIFIED', `scope/check(seq ${seq}) 的等待窗口对不齐但未标 pausedUnverified`)
    }
  })
  return { ok: violations.length === 0, violations }
}

/**
 * U-54（AI-14）：`node/spawned` 必须携带生效路由 provider / model / reasoningEffort / maxTokens / subagentDepth、
 * 宿主会话深度 depth、relayChain。缺键 = `SPAWNED_FIELD_MISSING`；键在但为 null（未声明、未实测）= `SPAWNED_FIELD_NULL`
 * ——审计报警而非引擎静默丢弃。
 * @param {Array<{ seq?: number, event: string, payload?: Record<string, any> }>} entries
 * @param {{ events?: Parameters<typeof resolveAuditEvents>[0] }} [options]
 * @returns {{ ok: boolean, violations: Array<Record<string, any>> }}
 */
export function auditSpawnedFields(entries, options = {}) {
  const ev = resolveAuditEvents(options.events)
  /** @type {Array<Record<string, any>>} */
  const violations = []
  const list = Array.isArray(entries) ? entries : []
  list.forEach((entry, index) => {
    const seq = Number.isInteger(entry?.seq) ? entry.seq : index
    if (entry?.event !== ev.nodeSpawned) return
    const payload = entry?.payload ?? {}
    const miss = (code, message) => violations.push({ code, seq, event: entry.event, message })
    for (const key of SPAWNED_ROUTE_KEYS) {
      if (!(key in payload)) miss('SPAWNED_FIELD_MISSING', `node/spawned(seq ${seq}) 缺 ${key}`)
      else if (payload[key] === null || payload[key] === undefined) miss('SPAWNED_FIELD_NULL', `node/spawned(seq ${seq}) 的 ${key} 为 null（未声明、未实测）`)
    }
    if (!Number.isInteger(payload.depth) || payload.depth < 1) miss('SPAWNED_FIELD_INVALID', `node/spawned(seq ${seq}) 缺 depth 或非正整数：${JSON.stringify(payload.depth)}`)
    if (!Array.isArray(payload.relayChain) || payload.relayChain.length === 0 || payload.relayChain.some((id) => typeof id !== 'string' || id === '')) {
      miss('SPAWNED_FIELD_INVALID', `node/spawned(seq ${seq}) 的 relayChain 缺失或非非空字符串数组：${JSON.stringify(payload.relayChain)}`)
    }
  })
  return { ok: violations.length === 0, violations }
}

/**
 * U-52（AI-8）：`node/retry | node/adopted | run/resumed` 必须带预算快照 `budgetSnapshot{nodes, retries, wallMs, activeMs, spent}`，
 * 且累计消耗（nodes / retries）按账本序单调不减（跨 retry×N + adopt + resume）。
 * @param {Array<{ seq?: number, event: string, payload?: Record<string, any> }>} entries
 * @param {{ events?: Parameters<typeof resolveAuditEvents>[0] }} [options]
 * @returns {{ ok: boolean, violations: Array<Record<string, any>> }}
 */
export function auditBudgetMonotonic(entries, options = {}) {
  const ev = resolveAuditEvents(options.events)
  /** @type {Array<Record<string, any>>} */
  const violations = []
  const list = Array.isArray(entries) ? entries : []
  let previousNodes = null
  let previousRetries = null
  list.forEach((entry, index) => {
    const seq = Number.isInteger(entry?.seq) ? entry.seq : index
    const event = entry?.event
    if (event !== ev.nodeRetried && event !== ev.nodeAdopted && event !== ev.runResumed) return
    const payload = entry?.payload ?? {}
    const miss = (code, message) => violations.push({ code, seq, event, message })
    const snapshot = payload.budgetSnapshot
    if (snapshot === null || snapshot === undefined || typeof snapshot !== 'object') {
      miss('BUDGET_SNAPSHOT_MISSING', `事件 ${event}(seq ${seq}) 缺 budgetSnapshot`)
      return
    }
    for (const key of BUDGET_SNAPSHOT_KEYS) {
      if (!(key in snapshot)) miss('BUDGET_SNAPSHOT_MISSING', `事件 ${event}(seq ${seq}) 的 budgetSnapshot 缺 ${key}`)
    }
    if (previousNodes !== null && snapshot.nodes < previousNodes) {
      miss('BUDGET_REGRESSED', `事件 ${event}(seq ${seq}) 的累计节点数回退：${previousNodes} → ${snapshot.nodes}`)
    }
    if (previousRetries !== null && snapshot.retries < previousRetries) {
      miss('BUDGET_REGRESSED', `事件 ${event}(seq ${seq}) 的累计重试数回退：${previousRetries} → ${snapshot.retries}`)
    }
    if (Number.isInteger(snapshot.nodes)) previousNodes = snapshot.nodes
    if (Number.isInteger(snapshot.retries)) previousRetries = snapshot.retries
  })
  return { ok: violations.length === 0, violations }
}

/**
 * 汇总审计（U-03 + U-50 + U-52 + U-54）。各项独立判定，违规合并后按 seq 排序。
 * @param {Array<{ seq?: number, event: string, payload?: Record<string, any> }>} entries
 * @param {{ events?: Parameters<typeof resolveAuditEvents>[0] }} [options]
 * @returns {{ ok: boolean, violations: Array<Record<string, any>>, byCheck: Record<string, { ok: boolean, count: number }> }}
 */
export function auditLedgerFields(entries, options = {}) {
  const checks = {
    common: auditCommonFields(entries, options),
    scope: auditScopeChecks(entries, options),
    spawned: auditSpawnedFields(entries, options),
    budget: auditBudgetMonotonic(entries, options),
  }
  const violations = []
  const byCheck = {}
  for (const [name, result] of Object.entries(checks)) {
    byCheck[name] = { ok: result.ok, count: result.violations.length }
    violations.push(...result.violations)
  }
  violations.sort((a, b) => Number(a.seq) - Number(b.seq) || String(a.code).localeCompare(String(b.code)))
  return { ok: violations.length === 0, violations, byCheck }
}
