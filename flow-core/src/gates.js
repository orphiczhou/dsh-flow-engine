/**
 * G8 人类门禁（human_gate）纯逻辑（M1/T7；docs/04 ADR-014 / §18-D5 / §6.8 / ADR-012）。
 *
 * 设计定位：
 * - **零副作用纯函数**：不写 journal、不发事件、不读时钟（时间由调用方传入）、不 import DSH；
 *   引擎（写侧生命周期）、journal 读侧重放、schema 编译期校验三方共用同一套判定口径；
 * - **裁决通道 = 宿主 approval outcome**（ADR-014）：approve/reject/amend 只能来自 approval 通道
 *   outcome（经 `approvalRef` 校验，HB-5）；`decision_source ∈ {human, policy_auto, timeout}` 映射表在此；
 * - **超时是惰性判定**（ADR-014 规则 4）：`gateExpired()` 只回答"是否过期"，不落账；
 *   `gate/decided{decision:'timeout'}` 由持锁的引擎/resume 写；
 * - **T8 衔接**：`resolveMinimalTier()` 只是 T7 最小档位判定（safe 缺省 + flow 声明 relaxed），
 *   T8 接管完整 permTier/effectiveTier/callerOrigin（`src/permissions.js`）时替换本函数即可。
 */

import { ERROR_CODES, flowError } from './errors.js'
import { compareStrings, isPlainObject } from './util.js'

/** gate 决策闭集（approval outcome / flow_resume.gate.decision 同一闭集）。 */
export const GATE_DECISIONS = Object.freeze(['approve', 'reject', 'amend'])

/** `decision_source` 闭集（ADR-014 唯一映射表；**永不写"必人工"**）。 */
export const GATE_DECISION_SOURCES = Object.freeze(['human', 'policy_auto', 'timeout'])

/** `onTimeout` 闭集（safe 档只允许 `fail`；relaxed 允许全部，ADR-012 能力矩阵）。 */
export const GATE_ON_TIMEOUT = Object.freeze(['fail', 'approve', 'reject', 'default-branch'])

/** gate 选项缺省闭集（§6.8 示例 choices：approve/reject/amend）。 */
export const GATE_CHOICES_DEFAULT = Object.freeze(['approve', 'reject', 'amend'])

/** gate 缺省超时（§6.8 示例 86_400_000；节点未声明 timeoutMs 时使用，不继承 nodeTimeoutMs）。 */
export const GATE_DEFAULT_TIMEOUT_MS = 86_400_000

/**
 * HB-5 硬下限：`policy_auto` 自动裁决的 timeoutMs 不得低于 10_000ms
 * （ADR-012 规则 5 / docs/04 §20.2；插件可配置下限但**不得低于**本值）。
 */
export const GATE_MIN_TIMEOUT_MS = 10_000

/** HB-5 插件缺省下限（默认 60_000ms；T8 接管 config 后可下调，但恒 ≥ GATE_MIN_TIMEOUT_MS）。 */
export const GATE_POLICY_AUTO_MIN_TIMEOUT_MS = 60_000

/**
 * 挂起节点状态（引擎级扩展）：node 状态闭集在 `scheduler.NODE_STATUS`（pending/running/succeeded/failed/skipped）；
 * T7 写域不含 `scheduler.js`，故以本常量表达"等待裁决"的非终态，并在 journal 读侧重放合成同值。
 * **登记**：evidence/m1/T7/README.md「口径偏离」；后续若收编进 scheduler.NODE_STATUS 需同步迁移。
 */
export const NODE_STATUS_WAITING = 'waiting'

/** gate 生命周期状态闭集。 */
export const GATE_STATUS = Object.freeze({
  OPEN: 'open',
  DECIDED: 'decided',
  CANCELLED: 'cancelled',
})

/** 变量名（amendVarWhitelist 归一后）：与 schema 的 VAR_NAME_RE 同口径。 */
const VAR_NAME_RE = /^[A-Za-z_][A-Za-z0-9_]*$/

/**
 * 确定性 gateId（同一 run 同一节点同一 attempt 重放时保持稳定；不依赖随机/时钟）。
 * @param {{ runId: string, nodeId: string, attempt?: number }} input
 * @returns {string}
 */
export function makeGateId({ runId, nodeId, attempt = 1 }) {
  if (typeof runId !== 'string' || runId === '') flowError(ERROR_CODES.E_GATE_MISMATCH, 'makeGateId 需要非空 runId', { runId })
  if (typeof nodeId !== 'string' || nodeId === '') flowError(ERROR_CODES.E_GATE_MISMATCH, 'makeGateId 需要非空 nodeId', { nodeId })
  const safeAttempt = Number.isInteger(attempt) && attempt > 0 ? attempt : 1
  return `G-${runId}-${nodeId}-${safeAttempt}`
}

/**
 * 打开一个 gate（纯构造；不落账）。`openedAt/expiresAt` 由调用方时钟给出。
 * @param {{ gateId: string, nodeId: string, prompt: string, choices?: string[], timeoutMs: number, now: number, attempt?: number }} input
 * @returns {any}
 */
export function openGate({ gateId, nodeId, prompt, choices, timeoutMs, now, attempt = 1 }) {
  if (typeof gateId !== 'string' || gateId === '') flowError(ERROR_CODES.E_GATE_MISMATCH, 'openGate 需要非空 gateId', { gateId })
  if (typeof nodeId !== 'string' || nodeId === '') flowError(ERROR_CODES.E_GATE_MISMATCH, 'openGate 需要非空 nodeId', { nodeId })
  if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) {
    flowError(ERROR_CODES.E_FLOW_CONFIG, `human_gate timeoutMs 必须是正数（实际 ${String(timeoutMs)}）`, { nodeId, timeoutMs })
  }
  const effectiveChoices = normalizeGateChoices(choices)
  return {
    gateId,
    nodeId,
    attempt: Number.isInteger(attempt) && attempt > 0 ? attempt : 1,
    prompt: typeof prompt === 'string' ? prompt : '',
    choices: effectiveChoices,
    timeoutMs,
    openedAt: now,
    expiresAt: now + timeoutMs,
    status: GATE_STATUS.OPEN,
    decision: null,
    decisionSource: null,
    approvalRef: null,
    approvalRequestId: null,
    // M1.1（D19）：插件人工通道来源（缺省 null=宿主 approval 通道；决策时由 gate/decided 折叠）
    approvalChannel: null,
    rationale: null,
    amendVars: null,
    timeoutPolicy: null,
    decidedAt: null,
    cancelledReason: null,
  }
}

/**
 * 归一 choices（缺省 approve/reject/amend；闭集子集、去重、保序）。
 * 非法形状抛 `E_FLOW_CONFIG`（编译期 schema 已先校验；此处为运行期二道防线）。
 * @param {unknown} choices
 * @returns {string[]}
 */
export function normalizeGateChoices(choices) {
  if (choices === undefined || choices === null) return [...GATE_CHOICES_DEFAULT]
  if (!Array.isArray(choices) || choices.length === 0) {
    flowError(ERROR_CODES.E_FLOW_CONFIG, 'human_gate choices 必须是非空数组', { choices })
  }
  /** @type {string[]} */
  const out = []
  for (const item of choices) {
    if (typeof item !== 'string' || !GATE_DECISIONS.includes(item)) {
      flowError(ERROR_CODES.E_FLOW_CONFIG, `human_gate choices 只能是 ${GATE_DECISIONS.join(' | ')}（实际 ${JSON.stringify(item)}）`, {
        choices,
        item,
      })
    }
    if (!out.includes(item)) out.push(item)
  }
  return out
}

/**
 * 是否已过期（**惰性判定，不落账**）：`now >= expiresAt` 视为过期。
 * @param {any} gate
 * @param {number} now
 * @returns {boolean}
 */
export function gateExpired(gate, now) {
  if (!isPlainObject(gate) || gate.status !== GATE_STATUS.OPEN) return false
  return Number.isFinite(gate.expiresAt) && Number.isFinite(now) && now >= gate.expiresAt
}

/**
 * 读侧视图（flow_status/flow_list/run 快照共用）：**只读投影**，`expired` 是纯派生标记（不写 journal）。
 * @param {any} gate
 * @param {number} now
 * @returns {{ gateId: string, nodeId: string, prompt: string, choices: string[], openedAt: number, expiresAt: number, expired: boolean, status: string, decision: string | null, decisionSource: string | null, approvalRef: string | null, approvalRequestId: string | null, approvalChannel: 'plugin-ui' | null, rationale: string | null, amendVars: object | null, timeoutPolicy: string | null }}
 */
export function gateView(gate, now) {
  return {
    gateId: gate.gateId,
    nodeId: gate.nodeId,
    prompt: typeof gate.prompt === 'string' ? gate.prompt : '',
    choices: Array.isArray(gate.choices) ? [...gate.choices] : [...GATE_CHOICES_DEFAULT],
    openedAt: gate.openedAt,
    expiresAt: gate.expiresAt,
    expired: gateExpired(gate, now),
    status: gate.status,
    decision: gate.decision ?? null,
    decisionSource: gate.decisionSource ?? null,
    approvalRef: gate.approvalRef ?? null,
    approvalRequestId: gate.approvalRequestId ?? null,
    // M1.1（D19）："plugin-ui" = 插件自有人工通道；null = 宿主 approval 通道/未决/超时/旧 journal
    approvalChannel: gate.approvalChannel === 'plugin-ui' ? 'plugin-ui' : null,
    rationale: gate.rationale ?? null,
    amendVars: isPlainObject(gate.amendVars) ? { ...gate.amendVars } : null,
    timeoutPolicy: gate.timeoutPolicy ?? null,
  }
}

/**
 * 宿主 approval outcome 的"作答者语义" → `decision_source`（ADR-014 §2 唯一映射表）。
 *
 * 只接受闭集内的显式语义键（`outcome.source`/`answerer`/`decidedBy`）：
 * - `human` / `answerer` / `user` / `human-answerer` → `human`（"经宿主人工通道"，**不承诺一定弹真人**：会话策略可自动回答）
 * - `policy_auto` / `policy` / `auto` / `timeout` → `policy_auto`（宿主策略/超时自动作答；引擎自身超时才是 `timeout`）
 * - 其余/不可判定 → `null`（调用方 fail-closed `E_APPROVAL_UNAVAILABLE`，**不得默认成 human**）
 * @param {unknown} rawSource
 * @returns {'human' | 'policy_auto' | null}
 */
export function mapOutcomeToDecisionSource(rawSource) {
  if (typeof rawSource !== 'string') return null
  const value = rawSource.trim().toLowerCase()
  if (value === 'human' || value === 'answerer' || value === 'user' || value === 'human-answerer') return 'human'
  if (value === 'policy_auto' || value === 'policy' || value === 'auto' || value === 'timeout') return 'policy_auto'
  return null
}

/**
 * 超时动作解析（onTimeout → 引擎执行语义；relaxed 才允许非 fail，编译期已校验）。
 * - `fail` → 失败（`E_GATE_TIMEOUT`）
 * - `approve` → 按 approve 继续
 * - `reject` / `default-branch` → 按 onReject.route 回退分支；未声明 route 时 fail-closed（E_GATE_TIMEOUT）
 * @param {{ onTimeout?: string, onReject?: any }} input
 * @returns {{ kind: 'fail' | 'approve' | 'reject' | 'route', policy: string, routeTo: string | null }}
 */
export function resolveTimeoutAction({ onTimeout, onReject }) {
  const policy = typeof onTimeout === 'string' && GATE_ON_TIMEOUT.includes(onTimeout) ? onTimeout : 'fail'
  const routeTo =
    isPlainObject(onReject) && onReject.policy === 'route' && typeof onReject.to === 'string' && onReject.to !== ''
      ? onReject.to
      : null
  if (policy === 'approve') return { kind: 'approve', policy, routeTo }
  if (policy === 'reject') return routeTo === null ? { kind: 'fail', policy, routeTo: null } : { kind: 'route', policy, routeTo }
  if (policy === 'default-branch') return routeTo === null ? { kind: 'fail', policy, routeTo: null } : { kind: 'route', policy, routeTo }
  return { kind: 'fail', policy, routeTo: null }
}

/**
 * amendVarWhitelist 归一：接受 `vars.draft`（ADR-014 示例）与 `draft` 两种写法，输出变量名。
 * 非法条目 → `E_DSL_INVALID`（编译期 schema 已先校验；运行期为二道防线）。
 * @param {unknown} whitelist
 * @returns {string[]}
 */
export function normalizeAmendWhitelist(whitelist) {
  if (whitelist === undefined || whitelist === null) return []
  if (!Array.isArray(whitelist)) {
    flowError(ERROR_CODES.E_DSL_INVALID, 'human_gate amendVarWhitelist 必须是数组', { whitelist })
  }
  /** @type {string[]} */
  const names = []
  for (const rawEntry of whitelist) {
    if (typeof rawEntry !== 'string' || rawEntry.trim() === '') {
      flowError(ERROR_CODES.E_DSL_INVALID, `human_gate amendVarWhitelist 条目必须是非空字符串（实际 ${JSON.stringify(rawEntry)}）`, {
        whitelist,
      })
    }
    const text = rawEntry.trim()
    const name = text.startsWith('vars.') ? text.slice('vars.'.length) : text
    if (!VAR_NAME_RE.test(name)) {
      flowError(ERROR_CODES.E_DSL_INVALID, `human_gate amendVarWhitelist 条目非法（期望 vars.<name> 或 <name>，实际 "${rawEntry}"）`, {
        whitelist,
        entry: rawEntry,
      })
    }
    if (!names.includes(name)) names.push(name)
  }
  return names
}

/**
 * amend 白名单校验 + 写入列表（ADR-014 规则 3：仅在节点声明 amendVarWhitelist 且键在名单内时写入
 * `var/set{by:'approval-channel'}`；越界 → `E_GATE_AMEND_DENIED`）。
 *
 * @param {{ amendVars?: unknown, whitelist?: unknown }} input
 * @returns {{ ok: true, writes: Array<{ name: string, value: unknown }>, names: string[] } | { ok: false, code: string, denied: string[], allowed: string[], message: string }}
 */
export function validateAmendVars({ amendVars, whitelist }) {
  const allowed = normalizeAmendWhitelist(whitelist)
  /** @type {string[]} */
  const denied = []
  /** @type {Array<{ name: string, value: unknown }>} */
  const writes = []
  if (amendVars === undefined || amendVars === null) {
    return { ok: true, writes, names: allowed }
  }
  if (!isPlainObject(amendVars)) {
    return { ok: false, code: ERROR_CODES.E_GATE_AMEND_DENIED, denied: [], allowed, message: 'amendVars 必须是对象 { <name>: <value> }' }
  }
  for (const [name, value] of Object.entries(/** @type {Record<string, unknown>} */ (amendVars))) {
    if (!allowed.includes(name)) {
      denied.push(name)
      continue
    }
    writes.push({ name, value })
  }
  if (denied.length > 0) {
    return {
      ok: false,
      code: ERROR_CODES.E_GATE_AMEND_DENIED,
      denied,
      allowed,
      message: `amendVars 键不在 amendVarWhitelist 内：${denied.join(', ')}（允许：${allowed.length > 0 ? allowed.join(', ') : '<空>'}）`,
    }
  }
  if (writes.length === 0) {
    return { ok: true, writes, names: allowed }
  }
  return { ok: true, writes, names: allowed }
}

/**
 * HB-5 `policy_auto` 四条件（ADR-012 规则 5；T7 最小实现，T8 接管完整 permTier）：
 * ①档位=relaxed ②gate 显式声明 onTimeout ③timeoutMs ≥ 插件下限（且恒 ≥ GATE_MIN_TIMEOUT_MS）
 * ④节点未声明 sideEffects:true。
 *
 * @param {{ effectiveTier?: string, onTimeout?: string, timeoutMs?: number, sideEffects?: boolean, policyAutoMinTimeoutMs?: number }} input
 * @returns {{ ok: boolean, violated: string[] }}
 */
export function checkPolicyAutoAllowed({ effectiveTier, onTimeout, timeoutMs, sideEffects, policyAutoMinTimeoutMs }) {
  const floor = Math.max(
    GATE_MIN_TIMEOUT_MS,
    Number.isFinite(policyAutoMinTimeoutMs) ? /** @type {number} */ (policyAutoMinTimeoutMs) : GATE_POLICY_AUTO_MIN_TIMEOUT_MS,
  )
  /** @type {string[]} */
  const violated = []
  if (effectiveTier !== 'relaxed') violated.push('TIER_NOT_RELAXED')
  if (typeof onTimeout !== 'string' || !GATE_ON_TIMEOUT.includes(onTimeout)) violated.push('ON_TIMEOUT_UNDECLARED')
  if (!Number.isFinite(timeoutMs) || /** @type {number} */ (timeoutMs) < floor) violated.push('TIMEOUT_BELOW_MIN')
  if (sideEffects === true) violated.push('SIDE_EFFECTS')
  return { ok: violated.length === 0, violated }
}

/**
 * T7 最小档位判定（T8 接管完整 permTier/effectiveTier/callerOrigin 后替换）：
 * - 只认精确 `'safe' | 'relaxed'`（`===`；大小写/空白/未知值 → safe，fail-closed）；
 * - `effectiveTier = min(callerTier, declaredTier)`（safe < relaxed；未给 callerTier 时取 declared，缺省 safe）。
 *
 * @param {{ declaredTier?: unknown, callerTier?: unknown }} [input]
 * @returns {'safe' | 'relaxed'}
 */
export function resolveMinimalTier({ declaredTier, callerTier } = /** @type {any} */ ({})) {
  const declared = declaredTier === 'relaxed' ? 'relaxed' : 'safe'
  if (callerTier === undefined || callerTier === null) return declared
  const caller = callerTier === 'relaxed' ? 'relaxed' : 'safe'
  return declared === 'relaxed' && caller === 'relaxed' ? 'relaxed' : 'safe'
}

// ===================== journal 读侧重放折叠（纯函数；供 journal.replayJournal 复用） =====================

/**
 * 折叠 `gate/opened`：登记（同 gateId 重复 open → 覆盖为空态，保持幂等；append-only journal 正常不会重复）。
 * @param {Map<string, any>} gates
 * @param {Record<string, any>} payload
 * @returns {any}
 */
export function foldGateOpened(gates, payload) {
  const gate = {
    gateId: payload.gateId,
    nodeId: payload.nodeId,
    attempt: Number.isInteger(payload.attempt) && /** @type {number} */ (payload.attempt) > 0 ? payload.attempt : 1,
    prompt: typeof payload.prompt === 'string' ? payload.prompt : '',
    choices: normalizeGateChoices(payload.choices),
    timeoutMs: payload.timeoutMs,
    openedAt: payload.openedAt,
    expiresAt: payload.expiresAt,
    status: GATE_STATUS.OPEN,
    decision: null,
    decisionSource: null,
    approvalRef: null,
    approvalRequestId: typeof payload.approvalRequestId === 'string' ? payload.approvalRequestId : null,
    approvalChannel: null,
    rationale: null,
    amendVars: null,
    timeoutPolicy: null,
    decidedAt: null,
    cancelledReason: null,
  }
  gates.set(gate.gateId, gate)
  return gate
}

/**
 * 折叠 `gate/decided`（补记裁决；幂等：重复 applied 载荷只覆盖同值）。
 * @param {Map<string, any>} gates
 * @param {Record<string, any>} payload
 * @returns {any | null}
 */
export function foldGateDecided(gates, payload) {
  const existing = gates.get(payload.gateId)
  if (existing === undefined) {
    // 读侧 fail-open：无 opened 的 decided（旧/伪造 journal）不构造伪 gate，仅忽略（T10 审计走事件原文）。
    return null
  }
  existing.status = GATE_STATUS.DECIDED
  existing.decision = typeof payload.decision === 'string' ? payload.decision : null
  existing.decisionSource = typeof payload.decisionSource === 'string' ? payload.decisionSource : null
  existing.approvalRef = typeof payload.approvalRef === 'string' ? payload.approvalRef : null
  existing.rationale = typeof payload.rationale === 'string' ? payload.rationale : null
  existing.amendVars = isPlainObject(payload.amendVars) ? { ...payload.amendVars } : null
  existing.timeoutPolicy = typeof payload.timeoutPolicy === 'string' ? payload.timeoutPolicy : null
  // M1.1（D19）：闭环字段；非 "plugin-ui"（含旧 journal/宿主通道）→ null（不伪造来源）
  existing.approvalChannel = payload.approvalChannel === 'plugin-ui' ? 'plugin-ui' : null
  existing.decidedAt = Number.isFinite(payload.at) ? payload.at : existing.decidedAt
  return existing
}

/**
 * 折叠 `gate/cancelled`。
 * @param {Map<string, any>} gates
 * @param {Record<string, any>} payload
 * @returns {any | null}
 */
export function foldGateCancelled(gates, payload) {
  const existing = gates.get(payload.gateId)
  if (existing === undefined) return null
  if (existing.status !== GATE_STATUS.OPEN) return existing
  existing.status = GATE_STATUS.CANCELLED
  existing.cancelledReason = typeof payload.reason === 'string' ? payload.reason : null
  return existing
}

/**
 * 待决 gate 列表（status=open，按插入序 = 打开序；M1 单 gate 不变式：引擎同一时刻只挂起一个 gate）。
 * @param {Map<string, any>} gates
 * @returns {any[]}
 */
export function pendingGates(gates) {
  /** @type {any[]} */
  const out = []
  for (const gate of gates.values()) {
    if (gate.status === GATE_STATUS.OPEN) out.push(gate)
  }
  return out
}

/**
 * 最近一次决策（读侧"decided 后崩溃补账"判定用）：返回 status=decided 且 `appliesNodeSettlement` 未完成的 gate。
 * 判定不做 journal 写；补账由持锁 resume 完成。
 * @param {Map<string, any>} gates
 * @returns {any[]}
 */
export function decidedGates(gates) {
  /** @type {any[]} */
  const out = []
  for (const gate of gates.values()) {
    if (gate.status === GATE_STATUS.DECIDED) out.push(gate)
  }
  return out
}

/**
 * 确定性 gate 排序（gateId 字典序；读侧投影稳定）。
 * @param {any[]} gates
 * @returns {any[]}
 */
export function sortGates(gates) {
  return [...gates].sort((left, right) => compareStrings(String(left.gateId ?? ''), String(right.gateId ?? '')))
}
