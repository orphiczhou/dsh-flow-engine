/**
 * Journal 持久化与 resume 重放（append-only JSONL，唯一真源）。
 *
 * 事件命名对齐 `docs/04-架构设计.md` §5.1（run/*、node/*、var/*）：
 *   run/created → run/started → (var/init) → node/start → node/spawned →
 *   node/settled → edge/selected → ... → run/ended
 * 本人补充的扩展事件（在文档 §5.1 之外、已在 README 登记）：
 *   run/resumed、node/retry、node/adopted、expr/error、budget/exceeded、var/set。
 * 预留但本 MVP 不发出：gate/opened、gate/decided、supervisor/action、graph/patched。
 *
 * 行格式：
 * {
 *   "v": 1, "seq": 12, "ts": 1730000000000, "run": "run-...",
 *   "event": "node/settled",
 *   "payload": { "nodeId": "n1", "status": "succeeded", ... },
 *   "payloadHash": "sha256:...",   // sha256(canonicalJson(payload))
 *   "prevHash": "sha256:...",       // 上一条的 hash（首条为 sha256:genesis）
 *   "hash": "sha256:..."            // sha256(canonicalJson({v,seq,ts,run,event,payloadHash,prevHash}))
 * }
 *
 * 崩溃语义（对齐 docs/04 §5.3）：
 * - 每行一次 write + fsync，最多丢失"正在写的那一行"；读取时容忍末行不完整（truncatedTail）；
 * - 有 node/start 但无 node/settled → replay 合成 status='interrupted'（不落盘）；
 * - 有 node/spawned（记录 sessionId）→ resume 可尝试 adopt 探测；无 sessionId → 重跑 attempt+1；
 * - 完整行解析失败 / hash 链断 / seq 断裂 → fail-closed（E_JOURNAL_*）。
 */

import fs from 'node:fs'
import path from 'node:path'
import { ERROR_CODES, FlowError, flowError } from './errors.js'
import { canonicalJson, compareStrings, isPlainObject, sha256Hex } from './util.js'
// M1/T7（ADR-014）：gate 生命周期读侧折叠（与写侧共用同一套纯函数，禁止第二套口径）。
import {
  NODE_STATUS_WAITING,
  foldGateCancelled,
  foldGateDecided,
  foldGateOpened,
  pendingGates,
} from './gates.js'
// M1/T8（ADR-012 规则 3③）：冻结 permTier 载荷读侧解析（缺失/损坏 → 强制 safe + fallback 原因）。
import { forcedSafePermissions, readFrozenPermissions } from './permissions.js'
import { URE_P0_EVENT, URE_CYCLE_EVENT } from './event-names.js'

/** Journal 记录版本（ADR-010）：v:1 = 旧串行格式（无 order）；v:2 = 双序格式（order 参与 hash 链）。 */
export const JOURNAL_VERSION = Object.freeze({ LEGACY: 1, DUAL_ORDER: 2 })

/** Journal 事件类型闭集（与 EventBus 同名：一份真源，两种消费）。 */
export const JOURNAL_EVENT = Object.freeze({
  RUN_CREATED: 'run/created',
  RUN_STARTED: 'run/started',
  RUN_RESUMED: 'run/resumed',
  RUN_ENDED: 'run/ended',
  VAR_INIT: 'var/init',
  VAR_SET: 'var/set',
  NODE_START: 'node/start',
  NODE_SPAWNED: 'node/spawned',
  NODE_ADOPTED: 'node/adopted',
  // M1/T5（ADR-015 / §18-D4）：adopt 认领未成立时的审计事件（读侧 default 分支 fail-open，不参与重放状态）。
  NODE_ADOPT_SKIPPED: 'node/adopt-skipped',
  NODE_SETTLED: 'node/settled',
  NODE_RETRY: 'node/retry',
  EDGE_SELECTED: 'edge/selected',
  EXPR_ERROR: 'expr/error',
  BUDGET_EXCEEDED: 'budget/exceeded',
  // —— M1/T7（docs/04 ADR-014 / §5.1）：human_gate 生命周期（gate/opened 先记账 → 挂起 → gate/decided）——
  GATE_OPENED: 'gate/opened',
  GATE_DECIDED: 'gate/decided',
  /** gate pending 时 run 取消（ADR-014 规则 6）：节点 settled failed(E_RUN_CANCELLED) + run/ended cancelled。 */
  GATE_CANCELLED: 'gate/cancelled',
  // —— M1/T8（docs/04 ADR-012 规则 6）：permTier 留痕（cls=9 PERM）——
  /** run 启动时批量落账：流程级 1 条 + 每个受控节点 1 条（judge/human_gate/supervisor）。 */
  PERM_TIER_RESOLVED: 'perm/tier-resolved',
  /** fold 侧冻结载荷缺失/损坏 → 强制 safe 的留痕（写路径由持锁引擎/resume 落账）。 */
  PERM_TIER_FALLBACK: 'perm/tier-fallback',
  /** HB-1..7 违规拒绝留痕：`{action, hb, tier, nodeId?}`（**永不随档位放开**）。 */
  PERM_DENIED: 'perm/denied',
  // —— 预留（MVP 不发出）——
  SUPERVISOR_ACTION: 'supervisor/action',
  GRAPH_PATCHED: 'graph/patched',
  // —— URE P0（T-U02 预登记；docs/04 §5.5 后 2026-12-03 注记①：不扩 cls 闭集，path/planId/attempt 只落 payload）——
  // 名字的单一真源在 `src/event-names.js`（events.js 的总线订阅面也从那里取值；本文件与 events.js 互不 import）。
  // 本任务只登记名字与 cls 映射（写侧闭集 fail-closed：未登记事件写不进 journal）；各事件的发出方与字段见
  // docs/18 §6 / docs/20 §3，由后续任务（T-U05/T-U13/T-U17/T-U19/T-U21a/T-U28/T-U31 …）落实现与负例。
  ...URE_P0_EVENT,
  // —— PR-04（D-14 有环 DAG 回边 + 条件门限；单一真源同上）：cycle/*（仅 dag 面回边生效）——
  ...URE_CYCLE_EVENT,
})

/** 首条事件 prevHash 占位。 */
export const GENESIS_HASH = 'sha256:genesis'

/**
 * `order.cls` 闭集（ADR-010 规则 1 / docs/04 §5.5）。
 * `99` = `run/ended` 专用尾哨兵（不在 0..13 连续闭集内；恒为每 epoch 最后一条）。
 */
export const ORDER_CLS = Object.freeze({
  RUN: 0,
  VAR: 1,
  NODE_START: 2,
  NODE_SPAWNED: 3,
  NODE_TERMINAL: 4,
  NODE_RETRY: 5,
  EDGE_SELECTED: 6,
  GATE: 7,
  ADOPT: 8,
  PERM: 9,
  SUPERVISOR: 10,
  BUDGET: 11,
  EXPR_ERROR: 12,
  ANCHOR: 13,
  RUN_ENDED: 99,
})

/** 整 run 级事件（除 `run/ended`）的 rank（ADR-010 规则 1）。 */
export const RUN_LEVEL_RANK = 0

/** `run/ended` 尾哨兵 rank（`0x7FFFFFFF`，每 epoch 最后一条；ADR-010 规则 1）。 */
export const RUN_ENDED_RANK = 0x7fffffff

/** 事件类型 → `order.cls`（闭集映射；未知事件返回 null，写侧由 buildOrder 校验）。 */
export const EVENT_CLS = Object.freeze({
  [JOURNAL_EVENT.RUN_CREATED]: ORDER_CLS.RUN,
  [JOURNAL_EVENT.RUN_STARTED]: ORDER_CLS.RUN,
  [JOURNAL_EVENT.RUN_RESUMED]: ORDER_CLS.RUN,
  [JOURNAL_EVENT.VAR_INIT]: ORDER_CLS.VAR,
  [JOURNAL_EVENT.VAR_SET]: ORDER_CLS.VAR,
  [JOURNAL_EVENT.NODE_START]: ORDER_CLS.NODE_START,
  [JOURNAL_EVENT.NODE_SPAWNED]: ORDER_CLS.NODE_SPAWNED,
  [JOURNAL_EVENT.NODE_ADOPTED]: ORDER_CLS.ADOPT,
  [JOURNAL_EVENT.NODE_ADOPT_SKIPPED]: ORDER_CLS.ADOPT,
  [JOURNAL_EVENT.NODE_SETTLED]: ORDER_CLS.NODE_TERMINAL,
  [JOURNAL_EVENT.NODE_RETRY]: ORDER_CLS.NODE_RETRY,
  [JOURNAL_EVENT.EDGE_SELECTED]: ORDER_CLS.EDGE_SELECTED,
  [JOURNAL_EVENT.EXPR_ERROR]: ORDER_CLS.EXPR_ERROR,
  [JOURNAL_EVENT.BUDGET_EXCEEDED]: ORDER_CLS.BUDGET,
  [JOURNAL_EVENT.GATE_OPENED]: ORDER_CLS.GATE,
  [JOURNAL_EVENT.GATE_DECIDED]: ORDER_CLS.GATE,
  [JOURNAL_EVENT.GATE_CANCELLED]: ORDER_CLS.GATE,
  // M1/T8（ADR-012 规则 6）：permTier 留痕事件归 cls=9（PERM；与 ADR-010 闭集一致）。
  [JOURNAL_EVENT.PERM_TIER_RESOLVED]: ORDER_CLS.PERM,
  [JOURNAL_EVENT.PERM_TIER_FALLBACK]: ORDER_CLS.PERM,
  [JOURNAL_EVENT.PERM_DENIED]: ORDER_CLS.PERM,
  [JOURNAL_EVENT.SUPERVISOR_ACTION]: ORDER_CLS.SUPERVISOR,
  // —— URE P0（T-U02 预登记；docs/04 §5.5 后 2026-12-03 注记①：不扩 cls 闭集）——
  // run 级新事件复用 cls=0（与 run/*、var/* 同序，靠 order.sub 与 seq 定序）：
  [JOURNAL_EVENT.PLAN_OPENED]: ORDER_CLS.RUN,
  [JOURNAL_EVENT.PLAN_CLOSED]: ORDER_CLS.RUN,
  [JOURNAL_EVENT.PATH_ENDED]: ORDER_CLS.RUN,
  [JOURNAL_EVENT.INTERRUPT_ACCEPTED]: ORDER_CLS.RUN,
  [JOURNAL_EVENT.INTERRUPT_REJECTED]: ORDER_CLS.RUN,
  [JOURNAL_EVENT.CANCEL_REQUESTED]: ORDER_CLS.RUN,
  [JOURNAL_EVENT.CANCEL_PROPAGATED]: ORDER_CLS.RUN,
  [JOURNAL_EVENT.CANCEL_ACK]: ORDER_CLS.RUN,
  [JOURNAL_EVENT.LATE_RESULT_DROPPED]: ORDER_CLS.RUN,
  [JOURNAL_EVENT.SCOPE_CHECK]: ORDER_CLS.RUN,
  [JOURNAL_EVENT.TOOL_REJECTED]: ORDER_CLS.RUN,
  [JOURNAL_EVENT.WRITE_REJECTED]: ORDER_CLS.RUN,
  [JOURNAL_EVENT.DAG_RUN_REJECTED]: ORDER_CLS.RUN,
  // PR-04（D-14）：cycle/rearm|exit → cls=0（run 级，epoch bump 之后落账；详见 event-names.js 注记）。
  [JOURNAL_EVENT.CYCLE_REARM]: ORDER_CLS.RUN,
  [JOURNAL_EVENT.CYCLE_EXIT]: ORDER_CLS.RUN,
  // gate/* → cls=7（与 gate/opened|decided|cancelled 同类）：
  [JOURNAL_EVENT.GATE_REQUESTED]: ORDER_CLS.GATE,
  [JOURNAL_EVENT.GATE_WAITING]: ORDER_CLS.GATE,
  [JOURNAL_EVENT.GATE_PRESENTED]: ORDER_CLS.GATE,
  [JOURNAL_EVENT.GATE_APPLIED]: ORDER_CLS.GATE,
  [JOURNAL_EVENT.GATE_EXPIRED]: ORDER_CLS.GATE,
  [JOURNAL_EVENT.GATE_STRAY]: ORDER_CLS.GATE,
  [JOURNAL_EVENT.GATE_AMEND_REJECTED]: ORDER_CLS.GATE,
  // verify/* → cls=8（与 adopt 同类：结果采信）：
  [JOURNAL_EVENT.VERIFY_STARTED]: ORDER_CLS.ADOPT,
  [JOURNAL_EVENT.VERIFY_RESULT]: ORDER_CLS.ADOPT,
  // artifact/* → cls=13：
  [JOURNAL_EVENT.ARTIFACT_WRITTEN]: ORDER_CLS.ANCHOR,
  [JOURNAL_EVENT.ARTIFACT_READ]: ORDER_CLS.ANCHOR,
  [JOURNAL_EVENT.RUN_ENDED]: ORDER_CLS.RUN_ENDED,
})

/** `order.cls` 合法值集合（闭集校验用）。 */
const ORDER_CLS_VALUES = new Set(Object.values(ORDER_CLS))

/** URE 引擎面闭集（docs/20 AI-9：`run/created.payload.engineFace ∈ {"flow","dag"}`，由入口工具 mint、取锁前冻结、运行期只读）。 */
export const ENGINE_FACES = Object.freeze(['flow', 'dag'])

/**
 * URE P0 预登记事件名清单（T-U02；审计/测试的枚举真源——与 `JOURNAL_EVENT` / `EVENT_CLS` 同源，禁止第二份手抄表）。
 * 分组即 cls 归属：`run`（cls 0）/ `gate`（7）/ `verify`（8）/ `artifact`（13）。
 */
export const URE_P0_EVENTS = Object.freeze({
  run: Object.freeze([
    JOURNAL_EVENT.PLAN_OPENED,
    JOURNAL_EVENT.PLAN_CLOSED,
    JOURNAL_EVENT.PATH_ENDED,
    JOURNAL_EVENT.INTERRUPT_ACCEPTED,
    JOURNAL_EVENT.INTERRUPT_REJECTED,
    JOURNAL_EVENT.CANCEL_REQUESTED,
    JOURNAL_EVENT.CANCEL_PROPAGATED,
    JOURNAL_EVENT.CANCEL_ACK,
    JOURNAL_EVENT.LATE_RESULT_DROPPED,
    JOURNAL_EVENT.SCOPE_CHECK,
    JOURNAL_EVENT.TOOL_REJECTED,
    JOURNAL_EVENT.WRITE_REJECTED,
    JOURNAL_EVENT.DAG_RUN_REJECTED,
    // PR-04（D-14）：cycle/* 同归 run 组（cls 0——分域重臂/出口是 run 级决策事件）。
    JOURNAL_EVENT.CYCLE_REARM,
    JOURNAL_EVENT.CYCLE_EXIT,
  ]),
  gate: Object.freeze([
    JOURNAL_EVENT.GATE_REQUESTED,
    JOURNAL_EVENT.GATE_WAITING,
    JOURNAL_EVENT.GATE_PRESENTED,
    JOURNAL_EVENT.GATE_APPLIED,
    JOURNAL_EVENT.GATE_EXPIRED,
    JOURNAL_EVENT.GATE_STRAY,
    JOURNAL_EVENT.GATE_AMEND_REJECTED,
  ]),
  verify: Object.freeze([JOURNAL_EVENT.VERIFY_STARTED, JOURNAL_EVENT.VERIFY_RESULT]),
  artifact: Object.freeze([JOURNAL_EVENT.ARTIFACT_WRITTEN, JOURNAL_EVENT.ARTIFACT_READ]),
})

/** URE 递归 path 的合法形状：以 `/` 开头；段非空；无 `.`/`..`；根 path 恰为 `/`（UB-14：path 只由引擎派生）。 */
export function isValidPathShape(path) {
  if (typeof path !== 'string' || path.length === 0) return false
  if (path === '/') return true
  if (!path.startsWith('/') || path.endsWith('/')) return false
  return path.slice(1).split('/').every((segment) => segment !== '' && segment !== '.' && segment !== '..')
}

/** 父 path（根 `/` 的父为 null）。 */
export function parentPathOf(path) {
  if (!isValidPathShape(path) || path === '/') return null
  const index = path.lastIndexOf('/')
  return index === 0 ? '/' : path.slice(0, index)
}

/** 允许出现在 path 关闭之后、且必须带 `payload.triggerEventRef` 的事件（docs/20 AI-4 ②例外）。 */
const AFTER_CLOSE_ALLOWED = new Set([
  JOURNAL_EVENT.CANCEL_REQUESTED,
  JOURNAL_EVENT.CANCEL_PROPAGATED,
  JOURNAL_EVENT.CANCEL_ACK,
  JOURNAL_EVENT.LATE_RESULT_DROPPED,
  JOURNAL_EVENT.GATE_STRAY,
  JOURNAL_EVENT.INTERRUPT_REJECTED,
])

/**
 * 账本 path 合法序离线校验（docs/20 AI-4「路径单调」；T-U02 交付纯函数，接线到审计脚本 = T-U29/T-U33）。
 * 只读、确定性、不抛错：返回 `{ ok, violations[] }`。
 *
 * 判定式（对每个携带 `payload.path` 的 path p；根 `/` 视为恒打开）：
 *  ① `open(p)` = p 的首条 `plan/opened.seq`，`close(p)` = p 的首条 `plan/closed|path/ended.seq`；`open(p) < close(p)`；
 *  ② p 的任一事件 seq 须满足 `open(p) < seq < close(p)`；例外 = `cancel/*`、`late/resultDropped`、`gate/stray`、
 *     `interrupt/rejected`（允许在 close 后，但必须带 `triggerEventRef`）；
 *  ③ 同「path + 节点归属（payload.nodeId ?? order.nodeId）」的 `payload.attempt` 非降（仅比较携带 attempt 的事件；
 *     URE/T-U31：attempt 是节点级尝试号，节点 A 重试到 2 后节点 B 首跑 = 1 是诚实账本）；run/ended 是尾哨兵，允许在 close 之后；
 *  ⑤ 父 close 前全部子已 close（子 path 的 close 必须早于父 close；父已 close 而子未 close = 缺陷）。
 * 另：path 形状非法（非 `/a/b`）= 缺陷 `PATH Malformed`；事件携带 path 但该 path 从未 `plan/opened`（非根）= 缺陷。
 *
 * @param {Array<{ seq?: number, event: string, payload?: Record<string, unknown> }>} entries 按 seq 升序的账本条目
 * @returns {{ ok: boolean, violations: Array<{ code: string, path: string, seq: number, event: string, message: string }> }}
 */
export function validateLedgerPathOrder(entries) {
  /** @type {Array<{ code: string, path: string, seq: number, event: string, message: string }>} */
  const violations = []
  const list = Array.isArray(entries) ? entries : []
  const seqOf = (entry, index) => (Number.isInteger(entry?.seq) ? /** @type {number} */ (entry.seq) : index)
  const pathOf = (entry) => {
    const value = entry?.payload?.path
    return typeof value === 'string' ? value : null
  }
  const keyed = list.map((entry, index) => ({ entry, index, seq: seqOf(entry, index), path: pathOf(entry) }))

  // 0) 形状
  for (const item of keyed) {
    if (item.path !== null && !isValidPathShape(item.path)) {
      violations.push({ code: 'PATH_MALFORMED', path: item.path, seq: item.seq, event: item.entry.event, message: `path 形状非法：${JSON.stringify(item.path)}（须为 /a/b，段非空且无 . 或 ..）` })
    }
  }
  const valid = keyed.filter((item) => item.path !== null && isValidPathShape(item.path))

  // ① open/close
  /** @type {Map<string, { open: number, close: number | null }>} */
  const windows = new Map()
  for (const item of valid) {
    if (!windows.has(item.path)) windows.set(item.path, { open: item.path === '/' ? -1 : Number.POSITIVE_INFINITY, close: null })
    const window = /** @type {{ open: number, close: number | null }} */ (windows.get(item.path))
    if (item.entry.event === JOURNAL_EVENT.PLAN_OPENED) window.open = Math.min(window.open, item.seq)
    if (item.entry.event === JOURNAL_EVENT.PLAN_CLOSED || item.entry.event === JOURNAL_EVENT.PATH_ENDED) {
      if (window.close === null) window.close = item.seq
    }
  }
  for (const [path, window] of windows) {
    if (path !== '/' && !Number.isFinite(window.open)) {
      violations.push({ code: 'PATH_NOT_OPENED', path, seq: -1, event: JOURNAL_EVENT.PLAN_OPENED, message: `path ${path} 有事件但没有 plan/opened` })
    }
    if (window.close !== null && path !== '/' && window.open >= window.close) {
      violations.push({ code: 'OPEN_AFTER_CLOSE', path, seq: window.close, event: JOURNAL_EVENT.PLAN_CLOSED, message: `path ${path} 的 plan/opened.seq(${window.open}) 不早于 close.seq(${window.close})` })
    }
  }

  // ② 事件须落在窗口内；③ attempt 非降（URE/T-U31：按「path + 节点归属」判——URE 账本每条事件都带 attempt
  //    （docs/20 §5 通用字段），而 attempt 是节点级尝试号：节点 A 重试到 2 之后节点 B 首跑 = 1 是诚实账本，
  //    按 path 整体比较会把诚实账本误判为回退。节点归属 = payload.nodeId ?? order.nodeId；无归属（计划级事件）= 空键。）
  /** @type {Map<string, number>} */
  const lastAttempt = new Map()
  for (const item of valid) {
    const window = windows.get(item.path)
    if (window === undefined) continue
    const isOpen = item.path === '/' || Number.isFinite(window.open)
    const beforeOpen = isOpen && item.path !== '/' && item.seq < window.open && item.entry.event !== JOURNAL_EVENT.PLAN_OPENED
    const afterClose = window.close !== null && item.seq > window.close
    if (beforeOpen) {
      violations.push({ code: 'EVENT_BEFORE_OPEN', path: item.path, seq: item.seq, event: item.entry.event, message: `path ${item.path} 的事件 ${item.entry.event}(seq ${item.seq}) 早于 plan/opened(seq ${window.open})` })
    }
    // URE/T-U31：run 终态记录（run/ended）天然在 path 收口（path/ended）之后——order 空间里它是尾哨兵，不算越窗；
    //   已收口 run 的幂等重读回执 run/resumed{alreadyCompleted:true} 是只读确认、非状态转移，同样不算越窗。
    const idempotentReread = item.entry.event === JOURNAL_EVENT.RUN_RESUMED && item.entry.payload?.alreadyCompleted === true
    if (afterClose && item.entry.event !== JOURNAL_EVENT.RUN_ENDED && !idempotentReread && !(AFTER_CLOSE_ALLOWED.has(item.entry.event) && typeof item.entry.payload?.triggerEventRef !== 'undefined')) {
      const code = AFTER_CLOSE_ALLOWED.has(item.entry.event) ? 'AFTER_CLOSE_WITHOUT_TRIGGER' : 'EVENT_AFTER_CLOSE'
      violations.push({ code, path: item.path, seq: item.seq, event: item.entry.event, message: `path ${item.path} 关闭(seq ${window.close}) 后出现 ${item.entry.event}(seq ${item.seq})${code === 'AFTER_CLOSE_WITHOUT_TRIGGER' ? '，且缺 triggerEventRef' : ''}` })
    }
    const attempt = item.entry.payload?.attempt
    if (Number.isInteger(attempt)) {
      const nodeId = item.entry.payload?.nodeId ?? item.entry.order?.nodeId
      const attemptKey = `${item.path}|${typeof nodeId === 'string' ? nodeId : ''}`
      const previous = lastAttempt.get(attemptKey)
      if (previous !== undefined && /** @type {number} */ (attempt) < previous) {
        violations.push({ code: 'ATTEMPT_REGRESSED', path: item.path, seq: item.seq, event: item.entry.event, message: `path ${item.path} 的 attempt 回退：${previous} → ${String(attempt)}（seq ${item.seq}）` })
      }
      lastAttempt.set(attemptKey, /** @type {number} */ (attempt))
    }
  }

  // ⑤ 父 close 前全部子已 close
  for (const [path, window] of windows) {
    if (window.close === null) continue
    for (const [child, childWindow] of windows) {
      if (child === path || parentPathOf(child) !== path) continue
      if (childWindow.close === null || childWindow.close > window.close) {
        violations.push({ code: 'PARENT_CLOSED_BEFORE_CHILD', path: child, seq: window.close, event: JOURNAL_EVENT.PLAN_CLOSED, message: `父 path ${path} 关闭(seq ${window.close}) 时子 path ${child} 尚未关闭（子 close=${childWindow.close === null ? '缺失' : childWindow.close}）` })
      }
    }
  }

  violations.sort((a, b) => a.seq - b.seq || compareStrings(a.code, b.code) || compareStrings(a.path, b.path))
  return { ok: violations.length === 0, violations }
}

/**
 * 是否为合法 `order` 对象（形状 + 闭集；fail-closed 校验的唯一真源）。
 * @param {unknown} order
 * @returns {boolean}
 */
export function isValidOrder(order) {
  if (!isPlainObject(order)) return false
  const value = /** @type {Record<string, unknown>} */ (order)
  if (!Number.isInteger(value.epoch) || /** @type {number} */ (value.epoch) < 1) return false
  if (!Number.isInteger(value.rank) || /** @type {number} */ (value.rank) < 0 || /** @type {number} */ (value.rank) > RUN_ENDED_RANK) return false
  if (typeof value.nodeId !== 'string') return false
  if (!Number.isInteger(value.attempt) || /** @type {number} */ (value.attempt) < 0) return false
  if (!Number.isInteger(value.cls) || !ORDER_CLS_VALUES.has(/** @type {number} */ (value.cls))) return false
  if (!Number.isInteger(value.sub) || /** @type {number} */ (value.sub) < 0) return false
  return true
}

/**
 * 规范化并校验一条 `order`（ADR-010 规则 1）。非法 → `E_JOURNAL_WRITE_FAILED`（fail-closed，不静默写脏记录）。
 *
 * @param {{ epoch: number, rank?: number, nodeId?: string, attempt?: number, cls: number, sub?: number }} input
 * @returns {{ epoch: number, rank: number, nodeId: string, attempt: number, cls: number, sub: number }}
 */
export function buildOrder(input) {
  const order = {
    epoch: input?.epoch,
    rank: input?.rank ?? RUN_LEVEL_RANK,
    nodeId: input?.nodeId ?? '',
    attempt: input?.attempt ?? 0,
    cls: input?.cls,
    sub: input?.sub ?? 0,
  }
  if (!isValidOrder(order)) {
    flowError(ERROR_CODES.E_JOURNAL_WRITE_FAILED, `order 非法（违反 ADR-010 闭集/形状）：${JSON.stringify(order)}`, { order })
  }
  return /** @type {{ epoch: number, rank: number, nodeId: string, attempt: number, cls: number, sub: number }} */ (order)
}

/**
 * `order` 全序比较器（ADR-010 规则 1）：`(epoch asc, rank asc, nodeId asc, attempt asc, cls asc, sub asc)`。
 * 任意两条合法 order 必定可比、传递、反对称；同键由调用方用 `seq` 兜底。
 *
 * @param {{ epoch: number, rank: number, nodeId: string, attempt: number, cls: number, sub: number }} a
 * @param {{ epoch: number, rank: number, nodeId: string, attempt: number, cls: number, sub: number }} b
 * @returns {number}
 */
export function compareOrder(a, b) {
  if (a.epoch !== b.epoch) return a.epoch < b.epoch ? -1 : 1
  if (a.rank !== b.rank) return a.rank < b.rank ? -1 : 1
  if (a.nodeId !== b.nodeId) return compareStrings(a.nodeId, b.nodeId)
  if (a.attempt !== b.attempt) return a.attempt < b.attempt ? -1 : 1
  if (a.cls !== b.cls) return a.cls < b.cls ? -1 : 1
  if (a.sub !== b.sub) return a.sub < b.sub ? -1 : 1
  return 0
}

/**
 * 判定 journal 记录集合的版本（v1 / v2 / 混合）。
 * 混合（部分记录有 order、部分没有）→ `version:null, mixed:true`（读侧 fail-closed）。
 *
 * @param {object[]} entries
 * @returns {{ version: 1 | 2 | null, mixed: boolean, counts: { v1: number, v2: number } }}
 */
export function journalVersionOf(entries) {
  let v1 = 0
  let v2 = 0
  for (const entry of entries ?? []) {
    const value = /** @type {any} */ (entry)
    if (value && value.order !== undefined) v2 += 1
    else v1 += 1
  }
  if (v1 > 0 && v2 > 0) return { version: null, mixed: true, counts: { v1, v2 } }
  return { version: v2 > 0 ? 2 : 1, mixed: false, counts: { v1, v2 } }
}

/**
 * 按 `order` 稳定排序（两段式的第二段；ADR-010 规则 3）：
 * - 全 v2：按全序比较器排序，同键用物理 `seq` 兜底；
 * - 全 v1（旧 journal）：保持物理 seq 顺序（等价旧串行语义）；
 * - 混合版本：`E_JOURNAL_CORRUPT`（fail-closed，A56）。
 *
 * @param {object[]} entries
 * @returns {object[]}
 */
export function sortEntriesByOrder(entries) {
  const info = journalVersionOf(entries)
  if (info.mixed) {
    flowError(
      ERROR_CODES.E_JOURNAL_CORRUPT,
      `journal 混合版本（${info.counts.v2} 条带 order、${info.counts.v1} 条无 order；v1/v2 不得混写）：疑似伪造/拼接`,
      { counts: info.counts, ...(entries.length > 0 ? { firstSeq: /** @type {any} */ (entries[0]).seq } : {}) },
    )
  }
  if (info.version === 1) return [...entries]
  return entries
    .map((entry, index) => ({ entry, index }))
    .sort((left, right) => {
      const cmp = compareOrder(/** @type {any} */ (left.entry).order, /** @type {any} */ (right.entry).order)
      if (cmp !== 0) return cmp
      // 同键记录由物理 seq 兜底（仅实现写入重复键时的告警路径；不参与正常语义）
      return /** @type {any} */ (left.entry).seq - /** @type {any} */ (right.entry).seq
    })
    .map((item) => item.entry)
}

/** permutationDigest 投影剔除的顶层/嵌套键（非确定来源：墙钟/会话标识/审计上下文）。 */
export const PERMUTATION_IGNORED_KEYS = Object.freeze([
  'durationMs',
  'sessionId',
  'ts',
  'at',
  'meta',
  'startedAt',
  'endedAt',
  'openedAt',
  'expiresAt',
  'approvalRequestId',
  // 外部锚点状态（宿主 storageDomain 可缺省 → unverified/degraded 会随环境变化）
  'integrity',
])

/** 不参与 permutationDigest 的事件（终态记录携带 digest 自身 → 自指；其 stats 另有断言）。 */
const PERMUTATION_EXCLUDED_EVENTS = new Set([JOURNAL_EVENT.RUN_ENDED])

/** 语义投影：递归剔除 non-deterministic 键（同值同串，供多重集比较/digest 共用）。 */
function semanticPayload(value) {
  if (Array.isArray(value)) return value.map((item) => semanticPayload(item))
  if (!isPlainObject(value)) return value
  /** @type {Record<string, unknown>} */
  const out = {}
  for (const [key, item] of Object.entries(/** @type {Record<string, unknown>} */ (value))) {
    if (PERMUTATION_IGNORED_KEYS.includes(key)) continue
    out[key] = semanticPayload(item)
  }
  return out
}

/**
 * 事件多重集（A51/E3 与 permutationDigest 的**唯一**投影口径）：
 * `(event, payload 语义字段)` 的 canonical 串列表，排序后返回；不含 seq/ts/物理交错。
 * `run/ended` 排除（防自指，且其 stats 含 digest 自身）；非确定字段按 `PERMUTATION_IGNORED_KEYS` 剔除。
 *
 * @param {object[]} entries
 * @returns {string[]}
 */
export function eventMultiset(entries) {
  /** @type {string[]} */
  const items = []
  for (const entry of entries ?? []) {
    const value = /** @type {any} */ (entry)
    if (!value || PERMUTATION_EXCLUDED_EVENTS.has(value.event)) continue
    items.push(canonicalJson({ event: value.event, payload: semanticPayload(value.payload ?? {}) }))
  }
  items.sort()
  return items
}

/**
 * 确定性摘要：`sha256(canonical(事件多重集投影))`（ADR-010 规则 7；写入 `run/ended.stats.permutationDigest`）。
 * @param {object[]} entries
 * @returns {string}
 */
export function permutationDigest(entries) {
  return sha256Hex(canonicalJson(eventMultiset(entries)))
}

/**
 * journal 记录的 hash 输入（body）——生产写路径（`buildEntry`）与校验路径（`verifyJournal`）共用的**唯一实现**。
 *
 * v2（ADR-010）：记录带 `order` 时 order 进入 hash body（篡改 order → hash 不匹配 fail-closed）；
 * v1 旧记录无 order，body 与 v0.1 完全一致。
 *
 * 供伪造/篡改类测试与插件读路径按同一口径重算链（禁止复制第二套 hash body 逻辑）。
 *
 * @param {{ v: number, seq: number, ts: number, run: string, event: string, payloadHash?: string, payload?: unknown, prevHash: string, order?: object }} entry
 * @returns {{ v: number, seq: number, ts: number, run: string, event: string, payloadHash: string, prevHash: string, order?: object }}
 */
export function journalHashBody(entry) {
  const payloadHash =
    typeof entry.payloadHash === 'string' && entry.payloadHash !== ''
      ? entry.payloadHash
      : sha256Hex(canonicalJson(entry.payload ?? {}))
  return {
    v: entry.v,
    seq: entry.seq,
    ts: entry.ts,
    run: entry.run,
    event: entry.event,
    payloadHash,
    prevHash: entry.prevHash,
    ...(entry.order !== undefined && entry.order !== null ? { order: entry.order } : {}),
  }
}

/**
 * 一条 journal 记录的链式 hash（`sha256(canonicalJson(journalHashBody(entry)))`）——生产写/校验同一实现。
 * @param {object} entry
 * @returns {string}
 */
export function hashJournalEntry(entry) {
  return sha256Hex(canonicalJson(journalHashBody(/** @type {any} */ (entry))))
}

/**
 * 构造一条 journal entry（含链式 hash）。fs 与内存两种实现共用，保证重放/校验同口径。
 *
 * 版本（ADR-010）：带 `order` → `v:2`（order 进入 hash body）；无 `order` → `v:1`（旧串行格式，兼容写）。
 *
 * @param {{
 *   seq: number, ts: number, runId: string, event: string,
 *   payload: Record<string, unknown>, prevHash: string,
 *   version?: 1 | 2,
 *   order?: { epoch: number, rank?: number, nodeId?: string, attempt?: number, cls: number, sub?: number },
 * }} input
 * @returns {object}
 */
export function buildEntry(input) {
  const hasOrder = input.order !== undefined && input.order !== null
  const version = input.version ?? (hasOrder ? JOURNAL_VERSION.DUAL_ORDER : JOURNAL_VERSION.LEGACY)
  if (version === JOURNAL_VERSION.DUAL_ORDER && !hasOrder) {
    flowError(ERROR_CODES.E_JOURNAL_WRITE_FAILED, 'v2 journal 记录必须携带 order（ADR-010 双序）', { event: input.event })
  }
  if (version === JOURNAL_VERSION.LEGACY && hasOrder) {
    flowError(ERROR_CODES.E_JOURNAL_WRITE_FAILED, 'v1 journal 记录不接受 order（旧串行格式）', { event: input.event })
  }
  const order = hasOrder ? buildOrder(/** @type {any} */ (input.order)) : undefined
  if (order !== undefined) {
    if (order.cls === ORDER_CLS.RUN_ENDED && input.event !== JOURNAL_EVENT.RUN_ENDED) {
      flowError(ERROR_CODES.E_JOURNAL_WRITE_FAILED, `cls=99 只允许 run/ended（实际 ${input.event}）`, { event: input.event })
    }
    if (input.event === JOURNAL_EVENT.RUN_ENDED && (order.cls !== ORDER_CLS.RUN_ENDED || order.rank !== RUN_ENDED_RANK)) {
      flowError(
        ERROR_CODES.E_JOURNAL_WRITE_FAILED,
        `run/ended 必须是尾哨兵 order（cls=99, rank=0x7FFFFFFF；实际 cls=${order.cls}, rank=${order.rank}）`,
        { order },
      )
    }
  }
  const payloadHash = sha256Hex(canonicalJson(input.payload))
  const body = {
    v: version,
    seq: input.seq,
    ts: input.ts,
    run: input.runId,
    event: input.event,
    payloadHash,
    prevHash: input.prevHash,
    ...(order !== undefined ? { order } : {}),
  }
  // 生产写路径复用 hashJournalEntry（唯一实现：写/校验/伪造测试同口径）
  const hash = hashJournalEntry(body)
  return { ...body, hash, payload: input.payload }
}

/**
 * 计算流程定义指纹（resume 时校验"同一流程"；compile 的 graphHash 同源）。
 * @param {object} flow 规范化后的流程定义
 * @returns {string}
 */
export function hashFlow(flow) {
  const relevant = {
    id: flow.id,
    version: flow.version,
    variables: flow.variables ?? {},
    budgets: flow.budgets ?? {},
    nodes: flow.nodes,
    edges: flow.edges,
  }
  return sha256Hex(canonicalJson(relevant))
}

/**
 * journal 文件路径。
 * @param {string} dir
 * @param {string} runId
 * @returns {string}
 */
export function journalFilePath(dir, runId) {
  return path.join(dir, `${runId}.jsonl`)
}

/**
 * 生成 runId（可读时间戳 + 短随机；确定性场景可显式注入 runId）。
 * @param {number} [timestamp]
 * @returns {string}
 */
export function generateRunId(timestamp = Date.now()) {
  const d = new Date(timestamp)
  const pad = (/** @type {number} */ n) => String(n).padStart(2, '0')
  const stamp = `${d.getUTCFullYear()}${pad(d.getUTCMonth() + 1)}${pad(d.getUTCDate())}-${pad(d.getUTCHours())}${pad(d.getUTCMinutes())}${pad(d.getUTCSeconds())}`
  const random = Math.floor(Math.random() * 0xffffff).toString(16).padStart(6, '0')
  return `run-${stamp}-${random}`
}

/**
 * append-only 文件 Journal（生产实现；带 owner.lock 防同 run 并发）。
 *
 * 用法：
 * ```js
 * const journal = new JournalWriter({ dir: './.flow-journal', runId, recordVersion: 2 })
 * journal.append(JOURNAL_EVENT.RUN_CREATED, { flowId: 'demo' }, { epoch: 1, cls: 0 })
 * journal.close()
 * ```
 *
 * `recordVersion`（ADR-010）：2 = 双序 v2（每次 append 必须带 order，引擎缺省）；1 = 旧串行 v1（缺省，兼容直写用例）。
 */
export class JournalWriter {
  /**
   * @param {{
   *   dir: string, runId: string, now?: () => number, durable?: boolean, lock?: boolean,
   *   startSeq?: number, prevHash?: string,
   *   mode?: 'create' | 'resume',
   *   recordVersion?: 1 | 2,
   * }} options
   *   mode='create'（M1/T4，ADR-011）：首次创建 run，目标 journal 已存在 → `E_RUN_EXISTS`（禁止 append 复用）；
   *     首写用 `'wx'`（不跟随既有 symlink/reparse）。mode='resume'（缺省）：接管既有 journal 续写（resume 路径）。
   */
  constructor(options) {
    if (!options || typeof options.dir !== 'string' || options.dir === '') {
      flowError(ERROR_CODES.E_JOURNAL_MISSING, 'JournalWriter 需要 dir')
    }
    if (typeof options.runId !== 'string' || options.runId === '') {
      flowError(ERROR_CODES.E_JOURNAL_MISSING, 'JournalWriter 需要 runId')
    }
    this.kind = 'file'
    this.dir = options.dir
    this.runId = options.runId
    this.mode = options.mode === 'create' ? 'create' : 'resume'
    this.now = options.now ?? (() => Date.now())
    this.durable = options.durable ?? true
    this.file = journalFilePath(this.dir, this.runId)
    this.seq = options.startSeq ?? 0
    this.prevHash = options.prevHash ?? GENESIS_HASH
    this.closed = false
    this.recordVersion = options.recordVersion === 2 ? 2 : 1
    /** @type {object[]} 进程内记录镜像（permutationDigest / 调试用；journal 文件仍是唯一真源）。 */
    this.records = []
    /** @type {number | null} */
    this.fd = null
    this.lockFile = path.join(this.dir, `${this.runId}.lock`)
    this.locked = false
    this._ensureDir()
    if (options.lock ?? true) this._acquireLock()
    try {
      this._openFile()
    } catch (error) {
      // 打开失败不得泄漏 owner.lock（fail-closed 且不留脏状态）
      this.close()
      throw error
    }
    const resumedFromExisting =
      options.startSeq === undefined && options.prevHash === undefined && fs.existsSync(this.file)
    // 已有 journal（同 runId 接管 / resume）：自动从末条记录续上 seq 与 hash 链
    if (options.startSeq === undefined && options.prevHash === undefined && fs.existsSync(this.file)) {
      const text = fs.readFileSync(this.file, 'utf8')
      const lines = text.split('\n').filter((line) => line.trim() !== '')
      if (lines.length > 0) {
        try {
          const last = JSON.parse(lines[lines.length - 1])
          if (Number.isInteger(last.seq) && typeof last.hash === 'string') {
            this.seq = last.seq
            this.prevHash = last.hash
          }
        } catch {
          /* 末行可能是不完整写入；交给 readJournal 的 truncatedTail 语义处理 */
        }
      }
    }
    // resume 接管既有 journal：自动跟随该 journal 的记录版本（旧 v1 journal 续写必须保持 v1 = 旧串行语义，
    // 否则会产生混合版本；A56 要求混合版本 fail-closed，不允许静默拼版本）。
    if (resumedFromExisting && options.recordVersion === undefined && this.seq > 0) {
      try {
        const text = fs.readFileSync(this.file, 'utf8')
        const firstLine = text.split('\n').find((line) => line.trim() !== '')
        if (firstLine !== undefined) {
          const first = JSON.parse(firstLine)
          this.recordVersion = first?.order !== undefined ? 2 : 1
        }
      } catch {
        /* 首行不可解析：保留调用方声明的缺省（后续读取会 fail-closed） */
      }
    }
  }

  /** 目录必须是真实目录（拒 symlink/junction；不存在则 0700 创建）——ADR-011 B1 第 2 层。 */
  _ensureDir() {
    /** @type {import('node:fs').Stats | null} */
    let stat = null
    try {
      stat = fs.lstatSync(this.dir)
    } catch (error) {
      if (/** @type {any} */ (error).code !== 'ENOENT') throw error
    }
    if (stat === null) {
      fs.mkdirSync(this.dir, { recursive: true, mode: 0o700 })
      stat = fs.lstatSync(this.dir)
    }
    if (!stat.isDirectory() || stat.isSymbolicLink()) {
      flowError(ERROR_CODES.E_PATH_ESCAPE, `journal 目录必须是真实目录（拒 symlink/junction）：${this.dir}`, {
        path: this.dir,
      })
    }
  }

  /**
   * 打开 journal 文件（M1/T4，ADR-011 B1 第 3/4 层）：
   * - 已存在目标必须 lstat 为常规文件（拒 symlink/reparse/目录）；
   * - mode='create' 且已存在 → `E_RUN_EXISTS`；首写 `'wx'`（原子地拒绝并发/复用）；
   * - mode='resume' 用 append 打开（续写）。
   */
  _openFile() {
    /** @type {import('node:fs').Stats | null} */
    let stat = null
    try {
      stat = fs.lstatSync(this.file)
    } catch (error) {
      if (/** @type {any} */ (error).code !== 'ENOENT') throw error
    }
    if (stat !== null && (!stat.isFile() || stat.isSymbolicLink())) {
      flowError(ERROR_CODES.E_PATH_ESCAPE, `journal 目标必须是常规文件（拒 symlink/junction/目录）：${this.file}`, {
        path: this.file,
      })
    }
    if (this.mode === 'create') {
      if (stat !== null) {
        flowError(ERROR_CODES.E_RUN_EXISTS, `run ${this.runId} 已存在 journal（禁止 append 复用；续跑请走 resume）`, {
          path: this.file,
          runId: this.runId,
        })
      }
      try {
        this.fd = fs.openSync(this.file, 'wx', 0o600)
      } catch (error) {
        const code = /** @type {any} */ (error)?.code
        if (code === 'EEXIST') {
          flowError(ERROR_CODES.E_RUN_EXISTS, `run ${this.runId} 已存在 journal（禁止 append 复用；续跑请走 resume）`, {
            path: this.file,
            runId: this.runId,
          })
        }
        flowError(ERROR_CODES.E_JOURNAL_WRITE_FAILED, `journal 创建失败：${/** @type {Error} */ (error).message}`, {
          path: this.file,
          causeCode: code,
        })
      }
      try {
        fs.fchmodSync(this.fd, 0o600)
      } catch {
        /* POSIX 权限位尽力而为（Windows 无意义） */
      }
      return
    }
    this.fd = fs.openSync(this.file, 'a')
    try {
      fs.fchmodSync(this.fd, 0o600)
    } catch {
      /* POSIX 权限位尽力而为 */
    }
  }

  /** 独占锁（A27：同一 journal 目录的第二个引擎必须被拒，不得破坏第一个）。 */
  _acquireLock() {
    // 防 lock 本身是 symlink/junction（写穿/读取混淆）：存在即先 lstat 校验。
    /** @type {import('node:fs').Stats | null} */
    let lockStat = null
    try {
      lockStat = fs.lstatSync(this.lockFile)
    } catch (error) {
      if (/** @type {any} */ (error).code !== 'ENOENT') throw error
    }
    if (lockStat !== null && (!lockStat.isFile() || lockStat.isSymbolicLink())) {
      flowError(ERROR_CODES.E_PATH_ESCAPE, `owner.lock 必须是常规文件（拒 symlink/junction）：${this.lockFile}`, {
        path: this.lockFile,
      })
    }
    try {
      const fd = fs.openSync(this.lockFile, 'wx')
      fs.writeSync(fd, JSON.stringify({ pid: process.pid, runId: this.runId, at: this.now() }))
      fs.closeSync(fd)
      this.locked = true
    } catch (err) {
      if (/** @type {any} */ (err).code !== 'EEXIST') throw err
      // 崩溃遗留锁：pid 已死 → 允许接管（进程内崩溃模拟/被 kill 后的正常 resume 路径）
      let stale = false
      try {
        const holder = JSON.parse(fs.readFileSync(this.lockFile, 'utf8'))
        if (typeof holder.pid === 'number') {
          try {
            process.kill(holder.pid, 0)
          } catch (probeError) {
            stale = /** @type {any} */ (probeError).code === 'ESRCH'
          }
        }
      } catch {
        stale = true
      }
      if (stale) {
        try {
          fs.unlinkSync(this.lockFile)
        } catch {
          /* 竞态：另一进程已接管 */
        }
        return this._acquireLock()
      }
      flowError(ERROR_CODES.E_RUN_LOCKED, `run ${this.runId} 已被占用（owner.lock 存在）`, {
        lockFile: this.lockFile,
      })
    }
  }

  /**
   * 追加一条事件；返回写入的 entry。
   * 写盘失败 → E_JOURNAL_WRITE_FAILED（fail-closed，引擎必须立即停止）。
   *
   * @param {string} event
   * @param {Record<string, unknown>} [payload]
   * @param {{ epoch: number, rank?: number, nodeId?: string, attempt?: number, cls: number, sub?: number }} [order]
   *   v2 journal 的必填逻辑序（ADR-010）；v1 journal 传 order 视为错误（不静默丢弃）。
   * @returns {object}
   */
  append(event, payload = {}, order) {
    if (this.closed) flowError(ERROR_CODES.E_RUN_INVALID_STATE, 'JournalWriter 已关闭，不能再写入')
    try {
      const entry = buildEntry({
        seq: this.seq + 1,
        ts: this.now(),
        runId: this.runId,
        event,
        payload,
        prevHash: this.prevHash,
        version: this.recordVersion,
        ...(order !== undefined ? { order } : {}),
      })
      const line = JSON.stringify(entry) + '\n'
      fs.writeSync(this.fd, line, null, 'utf8')
      if (this.durable) fs.fsyncSync(this.fd)
      this.seq = entry.seq
      this.prevHash = entry.hash
      this.records.push(entry)
      return entry
    } catch (err) {
      if (err instanceof FlowError) throw err
      flowError(ERROR_CODES.E_JOURNAL_WRITE_FAILED, `journal 写入失败：${/** @type {Error} */ (err).message}`, {
        path: this.file,
        causeCode: /** @type {any} */ (err)?.code,
      })
    }
  }

  /** 关闭句柄并释放 owner.lock（幂等）。 */
  close() {
    if (this.closed) return
    this.closed = true
    if (this.fd !== null) {
      try {
        fs.fsyncSync(this.fd)
      } catch {
        /* 崩溃场景：不掩盖原始错误 */
      }
      fs.closeSync(this.fd)
      this.fd = null
    }
    if (this.locked && fs.existsSync(this.lockFile)) {
      try {
        fs.unlinkSync(this.lockFile)
      } catch {
        /* 幂等释放 */
      }
      this.locked = false
    }
  }

  /** journal 绝对路径。 */
  get filePath() {
    return this.file
  }

  /** 进程内记录快照（浅拷贝；permutationDigest / 调试用。journal 文件仍是唯一真源）。 @returns {object[]} */
  snapshot() {
    return [...this.records]
  }
}

/**
 * 内存 Journal（测试 / 进程内 crash 模拟用；同一 hash 链口径，可直接被 replay/verify）。
 *
 * `crashAfter(n)`：第 n 条之后的写入抛 E_JOURNAL_WRITE_FAILED（模拟"下一次落盘即崩溃/写失败"）。
 * `recordVersion`（ADR-010）：2 = 双序 v2（append 必须带 order）；1 = 旧串行 v1（缺省，兼容既有用例）。
 */
export class MemoryJournal {
  /**
   * @param {{ runId?: string, now?: () => number, records?: object[], crashAfter?: number | null, startSeq?: number, prevHash?: string, recordVersion?: 1 | 2 }} [options]
   */
  constructor(options = {}) {
    this.kind = 'memory'
    this.runId = options.runId ?? 'mem-run'
    this.now = options.now ?? (() => Date.now())
    /** @type {object[]} */
    this.records = options.records ? [...options.records] : []
    this.crashAfter = options.crashAfter ?? null
    this.seq = options.startSeq ?? this.records.length
    this.prevHash = options.prevHash ?? (this.records.length > 0 ? /** @type {any} */ (this.records[this.records.length - 1]).hash : GENESIS_HASH)
    this.closed = false
    // 缺省跟随既有记录版本（reload / 注入旧记录）；空 journal 缺省 v1 兼容。
    this.recordVersion =
      options.recordVersion === 2 ? 2 : options.recordVersion === 1 ? 1 : journalVersionOf(this.records).version === 2 ? 2 : 1
  }

  /**
   * @param {string} event
   * @param {Record<string, unknown>} [payload]
   * @param {{ epoch: number, rank?: number, nodeId?: string, attempt?: number, cls: number, sub?: number }} [order]
   * @returns {object}
   */
  append(event, payload = {}, order) {
    if (this.closed) flowError(ERROR_CODES.E_RUN_INVALID_STATE, 'MemoryJournal 已关闭')
    if (this.crashAfter !== null && this.records.length >= this.crashAfter) {
      flowError(ERROR_CODES.E_JOURNAL_WRITE_FAILED, `模拟 journal 写失败（crashAfter=${this.crashAfter}）`, {
        crashAfter: this.crashAfter,
      })
    }
    const entry = buildEntry({
      seq: this.seq + 1,
      ts: this.now(),
      runId: this.runId,
      event,
      payload,
      prevHash: this.prevHash,
      version: this.recordVersion,
      ...(order !== undefined ? { order } : {}),
    })
    this.records.push(entry)
    this.seq = entry.seq
    this.prevHash = entry.hash
    return entry
  }

  /** 快照（浅拷贝数组）。 @returns {object[]} */
  snapshot() {
    return [...this.records]
  }

  /** 从既有记录重建一个"新进程"的 journal。 */
  reload() {
    return new MemoryJournal({
      runId: this.runId,
      now: this.now,
      records: this.records,
      crashAfter: null,
      recordVersion: this.recordVersion,
    })
  }

  close() {
    this.closed = true
  }

  get filePath() {
    return `<memory:${this.runId}>`
  }
}

/**
 * 创建内存 journal。
 * @param {{ runId?: string, now?: () => number, records?: object[], crashAfter?: number | null, recordVersion?: 1 | 2 }} [options]
 * @returns {MemoryJournal}
 */
export function createMemoryJournal(options = {}) {
  return new MemoryJournal(options)
}

/**
 * 读取 journal 文件。
 * @param {{ dir: string, runId: string }} options
 * @returns {{ path: string, runId: string, entries: object[], truncatedTail: boolean }}
 */
export function readJournal(options) {
  const file = journalFilePath(options.dir, options.runId)
  if (!fs.existsSync(file)) {
    flowError(ERROR_CODES.E_JOURNAL_MISSING, `找不到 journal：${file}`, { path: file, runId: options.runId })
  }
  const text = fs.readFileSync(file, 'utf8')
  const lines = text.split('\n')
  const hadTrailingNewline = lines.length > 0 && lines[lines.length - 1] === ''
  if (hadTrailingNewline) lines.pop()

  /** @type {object[]} */
  const entries = []
  let truncatedTail = false
  lines.forEach((line, index) => {
    if (line.trim() === '') return
    try {
      entries.push(JSON.parse(line))
    } catch (err) {
      const isLast = index === lines.length - 1
      if (isLast && !hadTrailingNewline) {
        truncatedTail = true
        return
      }
      flowError(ERROR_CODES.E_JOURNAL_PARSE, `journal 第 ${index + 1} 行不是合法 JSON：${/** @type {Error} */ (err).message}`, {
        path: file,
        line: index + 1,
      })
    }
  })

  entries.forEach((entry, index) => {
    if (/** @type {any} */ (entry).seq !== index + 1) {
      flowError(ERROR_CODES.E_JOURNAL_CORRUPT, `journal seq 不连续：期望 ${index + 1}，实际 ${/** @type {any} */ (entry).seq}`, {
        path: file,
        line: index + 1,
      })
    }
  })
  // M1/T4（ADR-011 B1 第 3 层）：读路径校验 `entry.run === runId`（替换攻击 EXP4 → corrupted）。
  if (options.runId !== undefined) {
    entries.forEach((entry, index) => {
      if (/** @type {any} */ (entry).run !== options.runId) {
        flowError(
          ERROR_CODES.E_JOURNAL_CORRUPT,
          `journal 第 ${index + 1} 条 entry.run 与 runId 不一致（期望 ${options.runId}，实际 ${String(/** @type {any} */ (entry).run)}）`,
          { path: file, line: index + 1, expectedRun: options.runId, actualRun: /** @type {any} */ (entry).run },
        )
      }
    })
  }
  return { path: file, runId: options.runId, entries, truncatedTail }
}

/**
 * 校验 hash 链（audit 用；resume 默认也走这里）。
 *
 * 版本兼容（ADR-010）：
 * - v:1 旧记录无 `order`，hash body 与 v0.1 完全一致（旧 journal 仍可校验）；
 * - v:2 记录带 `order`，hash body 含 order（order 篡改 → hash 不匹配 fail-closed）；
 * - `v` 与 `order` 存在性不一致（v1 带 order / v2 无 order / 非法 order）→ 视为损坏。
 *
 * @param {object[]} entries
 * @returns {{ ok: boolean, checked: number, firstBroken: null | { seq: number, reason: string, expected?: string, actual?: string } }}
 */
export function verifyJournal(entries) {
  let prevHash = GENESIS_HASH
  let checked = 0
  for (let index = 0; index < entries.length; index += 1) {
    const entry = /** @type {any} */ (entries[index])
    const expectedSeq = index + 1
    if (entry.seq !== expectedSeq) {
      return { ok: false, checked, firstBroken: { seq: expectedSeq, reason: `seq 不连续：期望 ${expectedSeq}，实际 ${entry.seq}` } }
    }
    const hasOrder = entry.order !== undefined && entry.order !== null
    const versionConsistent = hasOrder
      ? entry.v === JOURNAL_VERSION.DUAL_ORDER && isValidOrder(entry.order)
      : entry.v === JOURNAL_VERSION.LEGACY
    if (!versionConsistent) {
      return {
        ok: false,
        checked,
        firstBroken: {
          seq: entry.seq,
          reason: hasOrder
            ? `v:${String(entry.v)} 记录带 order 但形状/版本非法（期望 v:2 + ADR-010 order 闭集）`
            : `v:${String(entry.v)} 记录缺少 order（v2 应为双序；v1 应为旧串行格式——疑似混合版本/伪造）`,
        },
      }
    }
    const payloadHash = sha256Hex(canonicalJson(entry.payload))
    // 校验路径与生产写路径同一实现（journalHashBody/hashJournalEntry）
    const body = journalHashBody({ ...entry, payloadHash })
    const expectedHash = hashJournalEntry(body)
    if (payloadHash !== entry.payloadHash) {
      return {
        ok: false,
        checked,
        firstBroken: { seq: entry.seq, reason: 'payload hash 不匹配（内容被改写？）', expected: entry.payloadHash, actual: payloadHash },
      }
    }
    if (entry.prevHash !== prevHash) {
      return { ok: false, checked, firstBroken: { seq: entry.seq, reason: 'prevHash 链断裂', expected: prevHash, actual: entry.prevHash } }
    }
    if (expectedHash !== entry.hash) {
      return { ok: false, checked, firstBroken: { seq: entry.seq, reason: 'entry hash 不匹配', expected: entry.hash, actual: expectedHash } }
    }
    prevHash = entry.hash
    checked += 1
  }
  return { ok: true, checked, firstBroken: null }
}

/**
 * fold / replay：journal 记录 → RunState（纯函数，可对拍：同一 journal 两次 fold 深相等）。
 *
 * @param {object[]} entries
 * @param {{ verify?: boolean }} [options]
 * @returns {{
 *   runId: string,
 *   flowId: string | null,
 *   flowHash: string | null,
 *   engineVersion: string | null,
 *   variables: Record<string, unknown>,
 *   nodeStates: Map<string, any>,
 *   edgeStates: Map<string, string>,
 *   attempts: Map<string, number>,
 *   sessionIds: Map<string, string>,
 *   gates: Map<string, any>,
 *   pendingGates: any[],
 *   pendingGate: any | null,
 *   interrupted: string[],
 *   exprErrors: object[],
 *   budgetEvents: object[],
 *   final: null | { status: string, result?: unknown, error?: any, reason?: string, durationMs?: number, stats?: object },
 *   resumeCount: number,
 *   nodeExecutionCount: number,
 *   retryCount: number,
 *   durationMsSoFar: number,
 *   lastSeq: number,
 *   journalVersion: 1 | 2,
 *   orderEpoch: number,
 *   permissions: any,
 *   permTierFallback: string | null,
 *   permFallbackRecorded: boolean,
 *   permDenied: object[],
 * }}
 */
export function replayJournal(entries, options = {}) {
  const verify = options.verify ?? true
  if (verify) {
    const result = verifyJournal(entries)
    if (!result.ok) {
      const broken = /** @type {any} */ (result.firstBroken)
      flowError(ERROR_CODES.E_JOURNAL_HASH_MISMATCH, `journal hash 链校验失败（seq ${broken.seq}）：${broken.reason}`, {
        firstBroken: broken,
      })
    }
  }

  // —— 两段式第二段（ADR-010 规则 3）：先定版本 → 再按 order（v2）/ seq（v1 回退）应用 ——
  const versionInfo = journalVersionOf(entries)
  if (versionInfo.mixed) {
    flowError(
      ERROR_CODES.E_JOURNAL_CORRUPT,
      `journal 混合版本（${versionInfo.counts.v2} 条带 order、${versionInfo.counts.v1} 条无 order；v1/v2 不得混写）：疑似伪造/拼接`,
      { counts: versionInfo.counts, ...(entries.length > 0 ? { firstSeq: /** @type {any} */ (entries[0]).seq } : {}) },
    )
  }
  const orderedEntries = sortEntriesByOrder(entries)
  let orderEpoch = 0
  for (const entry of orderedEntries) {
    const order = /** @type {any} */ (entry).order
    if (order !== undefined && Number.isInteger(order.epoch) && order.epoch > orderEpoch) orderEpoch = order.epoch
  }

  // PR-04 复核 P1-1（帧隔离，读侧同口径）：根帧路径 = run/created.payload.path（缺省 '/'；U-30 根 run
  // 可带非根 path）。cycle 域折叠只认根帧事件——regionId 是帧内局部编号（classifyCycles 每帧 cycle-0 起），
  // 子计划帧（D8 声明子计划内环）的 cycle/rearm|exit 带自己的 payload.path，其 reArmed/edgesReset 不得
  // 并入本折叠的 nodeStates/edgeStates/cycles（与 engine._rebuildCycleRuntime 的帧过滤、
  // snapshotFromReplay 的根层隔离同口径）。缺 path 的 cycle 事件（手工构造/合成记录）按根帧处理（宽容）。
  const createdEntry = orderedEntries.find((entry) => /** @type {any} */ (entry).event === JOURNAL_EVENT.RUN_CREATED)
  const foldRootPath =
    typeof /** @type {any} */ (createdEntry)?.payload?.path === 'string' && /** @type {any} */ (createdEntry).payload.path !== ''
      ? /** @type {any} */ (createdEntry).payload.path
      : '/'
  const foldCyclePathOf = (payload) => (typeof payload.path === 'string' && payload.path !== '' ? payload.path : '/')

  /** @type {any} */
  const state = {
    runId: entries.length > 0 ? /** @type {any} */ (entries[0]).run ?? null : null,
    flowId: null,
    flowHash: null,
    engineVersion: null,
    variables: {},
    nodeStates: new Map(),
    edgeStates: new Map(),
    // PR-04（D-14）：cycle 域运行时视图（regionId → {status, traversals, iterations, reason}）；
    // cycle/rearm|exit 事件折叠驱动（仅 dag 面回边 run 会产生这些事件；旧 journal 无此 case = 空表）。
    cycles: new Map(),
    attempts: new Map(),
    sessionIds: new Map(),
    // M1/T7（ADR-014）：gate 生命周期（gate/opened→decided/cancelled）读侧折叠；`pendingGates` 为 opened 且未裁决者。
    gates: new Map(),
    pendingGates: [],
    exprErrors: [],
    budgetEvents: [],
    final: null,
    resumeCount: 0,
    nodeExecutionCount: 0,
    retryCount: 0,
    durationMsSoFar: 0,
    /** 物理序末条（用于 resume 续写 seq / fromSeq）——与逻辑序应用无关。 */
    lastSeq: entries.length > 0 ? Math.max(...entries.map((entry) => /** @type {any} */ (entry).seq ?? 0)) : 0,
    /** 记录版本（1=旧串行，2=双序）；引擎 resume 据此决定 epoch/order 写入与并发度。 */
    journalVersion: versionInfo.version,
    /** 已见最大 epoch（v2；v1 恒 0）。resume 以 epoch+1 续写（ADR-010 规则 5）。 */
    orderEpoch,
    // M1/T8（ADR-012）：冻结 permTier（run/created.payload.permissions）→ 读侧强制 safe 兜底。
    permissions: forcedSafePermissions(),
    permTierFallback: 'frozen-payload-missing',
    permFallbackRecorded: false,
    permDenied: [],
  }

  for (const rawEntry of orderedEntries) {
    const entry = /** @type {any} */ (rawEntry)
    const payload = entry.payload ?? {}
    switch (entry.event) {
      case JOURNAL_EVENT.RUN_CREATED: {
        state.flowId = payload.flowId ?? null
        state.flowHash = payload.flowHash ?? null
        state.engineVersion = payload.engineVersion ?? null
        // M1/T8（ADR-012 规则 3③）：冻结 permTier 载荷；缺失/损坏 → 读侧强制 safe + fallback 原因（不写 journal）。
        const frozenPermissions = readFrozenPermissions(payload.permissions)
        state.permissions = frozenPermissions.permissions
        state.permTierFallback = frozenPermissions.reason
        if (payload.inputs && typeof payload.inputs === 'object') state.variables = { ...payload.inputs }
        for (const nodeInfo of payload.nodes ?? []) {
          state.nodeStates.set(nodeInfo.id, {
            nodeId: nodeInfo.id,
            status: 'pending',
            attempts: 0,
            output: null,
            outputs: {},
            error: null,
          })
        }
        break
      }
      case JOURNAL_EVENT.RUN_RESUMED: {
        state.resumeCount += 1
        break
      }
      case JOURNAL_EVENT.VAR_INIT: {
        state.variables = { ...(payload.variables ?? {}) }
        break
      }
      case JOURNAL_EVENT.VAR_SET: {
        if (typeof payload.name === 'string') state.variables[payload.name] = payload.value ?? null
        break
      }
      case JOURNAL_EVENT.NODE_START: {
        state.attempts.set(payload.nodeId, payload.attempt ?? 1)
        state.nodeExecutionCount += 1
        state.nodeStates.set(payload.nodeId, {
          nodeId: payload.nodeId,
          status: 'running',
          attempts: payload.attempt ?? 1,
          output: null,
          outputs: {},
          error: null,
        })
        break
      }
      case JOURNAL_EVENT.NODE_SPAWNED: {
        if (typeof payload.sessionId === 'string' && payload.sessionId !== '') {
          state.sessionIds.set(payload.nodeId, payload.sessionId)
        }
        break
      }
      case JOURNAL_EVENT.NODE_SETTLED: {
        const status = payload.status ?? 'succeeded'
        state.nodeStates.set(payload.nodeId, {
          nodeId: payload.nodeId,
          status,
          attempts: payload.attempt ?? 1,
          output: payload.output ?? null,
          outputs: payload.outputs ?? {},
          error: payload.error ?? null,
          policy: payload.policy ?? null,
          sessionId: payload.sessionId ?? null,
          stopReason: payload.stopReason ?? null,
          durationMs: payload.durationMs ?? 0,
        })
        state.durationMsSoFar += payload.durationMs ?? 0
        // 变量写入随 node/settled 原子落账（docs/04 §5.1 varWrites）
        if (payload.varWrites && typeof payload.varWrites === 'object') {
          for (const [name, value] of Object.entries(payload.varWrites)) state.variables[name] = value ?? null
        }
        break
      }
      case JOURNAL_EVENT.NODE_ADOPTED: {
        const existing = state.nodeStates.get(payload.nodeId)
        const alreadyTerminal =
          existing !== undefined &&
          (existing.status === 'succeeded' || existing.status === 'failed' || existing.status === 'skipped')
        if (alreadyTerminal) {
          // v2 全序下 node/adopted（cls=8）排在 node/settled（cls=4）之后：认领事实已由 settled 载荷承载，
          // 此处只补审计位，不得把已终态回退为 running（否则 interrupted 合成会误判，A56/adopt 不回归）。
          existing.adopted = true
          if (typeof payload.sessionId === 'string' && payload.sessionId !== '') existing.sessionId = payload.sessionId
          break
        }
        state.nodeStates.set(payload.nodeId, {
          nodeId: payload.nodeId,
          status: 'running',
          attempts: payload.attempt ?? 1,
          output: null,
          outputs: {},
          error: null,
          adopted: true,
          sessionId: payload.sessionId ?? null,
        })
        break
      }
      case JOURNAL_EVENT.NODE_RETRY: {
        state.retryCount += 1
        state.nodeStates.set(payload.nodeId, {
          nodeId: payload.nodeId,
          status: 'pending',
          attempts: payload.attempt ?? 1,
          output: null,
          outputs: {},
          error: null,
        })
        break
      }
      case JOURNAL_EVENT.EDGE_SELECTED: {
        state.edgeStates.set(`${payload.from}->${payload.to}`, payload.selected ? 'taken' : 'not_taken')
        break
      }
      // —— PR-04（D-14）：cycle 域折叠（回边第 k 次选中 → 重臂；出口 → 收口）——
      case JOURNAL_EVENT.CYCLE_REARM: {
        if (foldCyclePathOf(payload) !== foldRootPath) break // 帧隔离（复核 P1-1）：子帧 cycle 事件不入根折叠。
        // 域内节点全部重臂 pending（attempts 保留——设计 §3.2：重跑自然 attempt+1，session label 区分轮次）；
        // 输出清空（新一轮重新执行，nodes 读侧不再露出上一轮 output）。
        for (const nodeId of payload.reArmed ?? []) {
          if (typeof nodeId !== 'string') continue
          const existing = state.nodeStates.get(nodeId)
          state.nodeStates.set(nodeId, {
            nodeId,
            status: 'pending',
            attempts: existing?.attempts ?? 0,
            output: null,
            outputs: {},
            error: null,
          })
        }
        // 域内非回边边重置 PENDING（entry 的域外入边与回边不在 edgesReset 集；fold 自包含不依赖 DSL）。
        for (const edge of payload.edgesReset ?? []) {
          if (isPlainObject(edge) && typeof edge.from === 'string' && typeof edge.to === 'string') {
            state.edgeStates.set(`${edge.from}->${edge.to}`, 'pending')
          }
        }
        state.cycles.set(payload.regionId, {
          regionId: payload.regionId,
          status: 'active',
          traversals: payload.traversals ?? 0,
          iteration: payload.iteration ?? 0,
        })
        break
      }
      case JOURNAL_EVENT.CYCLE_EXIT: {
        if (foldCyclePathOf(payload) !== foldRootPath) break // 帧隔离（复核 P1-1）：子帧 cycle 事件不入根折叠。
        const previous = state.cycles.get(payload.regionId)
        state.cycles.set(payload.regionId, {
          regionId: payload.regionId,
          status: 'exited',
          traversals: previous?.traversals ?? 0,
          iterations: payload.iterations ?? 0,
          ...(payload.reason !== undefined ? { reason: payload.reason } : {}),
        })
        break
      }
      case JOURNAL_EVENT.EXPR_ERROR: {
        state.exprErrors.push({ ...payload, seq: entry.seq })
        break
      }
      case JOURNAL_EVENT.BUDGET_EXCEEDED: {
        state.budgetEvents.push({ ...payload, seq: entry.seq })
        break
      }
      // —— M1/T7（ADR-014）：gate 生命周期折叠（纯函数在 gates.js；读侧不写 journal、不落 expiry） ——
      case JOURNAL_EVENT.GATE_OPENED: {
        foldGateOpened(state.gates, payload)
        break
      }
      case JOURNAL_EVENT.GATE_DECIDED: {
        foldGateDecided(state.gates, payload)
        break
      }
      case JOURNAL_EVENT.GATE_CANCELLED: {
        foldGateCancelled(state.gates, payload)
        break
      }
      // —— M1/T8（ADR-012）：permTier 读侧（tier-resolved 只审计；fallback/denied 参与投影） ——
      case JOURNAL_EVENT.PERM_TIER_RESOLVED: {
        // 写侧已批量落账；读侧以 run/created.payload.permissions 为唯一权威（不重复解析，防双口径）。
        break
      }
      case JOURNAL_EVENT.PERM_TIER_FALLBACK: {
        state.permissions = forcedSafePermissions()
        state.permTierFallback = typeof payload.reason === 'string' && payload.reason !== '' ? payload.reason : 'frozen-payload-corrupt'
        state.permFallbackRecorded = true
        break
      }
      case JOURNAL_EVENT.PERM_DENIED: {
        state.permDenied.push({ ...payload, seq: entry.seq })
        break
      }
      case JOURNAL_EVENT.RUN_ENDED: {
        state.final = {
          status: payload.status ?? 'succeeded',
          result: payload.outputs ?? null,
          error: payload.error ?? null,
          reason: payload.reason ?? null,
          durationMs: payload.stats?.durationMs ?? 0,
          stats: payload.stats ?? {},
        }
        break
      }
      default:
        // 未知/预留事件不影响重放状态（fail-open 读侧；写侧闭集由 journal 常量约束）
        break
    }
  }

  // 崩溃现场合成：有 node/start 无 node/settled 的节点 → interrupted（对齐 docs/04 §5.3，不落盘）。
  // M1/T7（ADR-014）：gate 仍 open 的节点（等待裁决）是**非终态挂起**，不是崩溃现场 →
  // status='waiting'（NODE_STATUS_WAITING 引擎级扩展）且不进 interrupted；resume 见 pendingGates 走 gate 语义。
  state.pendingGates = pendingGates(state.gates)
  state.pendingGate = state.pendingGates.length > 0 ? state.pendingGates[state.pendingGates.length - 1] : null
  const openGateNodeIds = new Set(state.pendingGates.map((gate) => gate.nodeId))
  /** @type {string[]} */
  const interrupted = []
  for (const [nodeId, nodeState] of state.nodeStates) {
    if (nodeState.status !== 'running') continue
    if (openGateNodeIds.has(nodeId)) {
      nodeState.status = NODE_STATUS_WAITING
      continue
    }
    nodeState.status = 'interrupted'
    interrupted.push(nodeId)
  }
  state.interrupted = interrupted
  // M1/T4（ADR-011 B1 / HB-6）：单 run 单 `run/created`；≥2 条 → E_JOURNAL_CORRUPT（append 复用/伪造）。
  const createdCount = entries.reduce(
    (count, entry) => count + (/** @type {any} */ (entry).event === JOURNAL_EVENT.RUN_CREATED ? 1 : 0),
    0,
  )
  if (createdCount > 1) {
    flowError(ERROR_CODES.E_JOURNAL_CORRUPT, `journal 含 ${createdCount} 条 run/created（单 run 只允许 1 条；疑似 append 复用/伪造）`, {
      createdCount,
      runId: state.runId,
    })
  }
  return state
}

export { FlowError }
