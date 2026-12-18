/**
 * URE/T-U19：能力令牌（writer / publish / settle 三拆）+ 结算 envelope 校验。
 *
 * 冻结件依据：`docs/16` U-R11a/U-R11b/U-R11c/U-R12b、`docs/18` §4 gateId 派生 / §5 令牌三拆 / §6 applySettlement /
 * U-ADR-013、`docs/20` AI-5 / AI-9 / AI-10 / AI-11、`docs/21` §2.1 / §2.4 / §3。
 *
 * 口径：
 * - 令牌**进程内**：由根引擎在 `run/created` 时 mint；不入 journal 明文、不下发节点会话、不进模型工具面；
 *   跨重启随进程丢失（跨重启凭据模型 = CR-2026-12-03-01 的后续工作，P0 缺失即 fail-closed）。
 * - 账本只落令牌**指纹**（`sha256(capability)`），永不落明文。
 * - `settleCapability = HMAC(runKey, gateId)`：按门禁一次性；`payloadDigest = HMAC(settleCapability, canonicalJSON(envelope 载荷))`
 *   ——不做中心签名（R12-S-10），用一次性 settle 令牌对载荷做完整性绑定。
 * - 证据两轴：`evidenceClass` 由引擎从 `(source, channel)` **派生**，不信 envelope 自报；
 *   强度序按冻结件「`TIMEOUT < PLATFORM_POLICY ≈ AUTHENTICATED_BROWSER < HOST_APPROVAL`」实现
 *   （同档 ≈ 视为同秩：policy_auto / 面板回执都过不了要求 `HOST_APPROVAL` 的门禁）。
 * - 本模块是纯函数：不读 journal、不写账本（账本写入方唯一 = `engine.js`）。
 */

import { createHmac, randomBytes, timingSafeEqual } from 'node:crypto'

import { ERROR_CODES, flowError } from './errors.js'
import { canonicalJson, sha256Hex } from './util.js'

/** 令牌种类闭集。 */
export const CAPABILITY_KINDS = Object.freeze(['writer', 'publish', 'settle'])

/** 证据强度闭集（`docs/16` U-R11c）。 */
export const EVIDENCE_CLASSES = Object.freeze(['TIMEOUT', 'PLATFORM_POLICY', 'AUTHENTICATED_BROWSER', 'HOST_APPROVAL'])

/** 门禁可声明的最低证据强度（`docs/21` §3；只有根计划可声明 `HOST_APPROVAL`）。 */
export const EVIDENCE_CLASS_REQUIRED_VALUES = Object.freeze(['AUTHENTICATED_BROWSER', 'HOST_APPROVAL'])

/** 门禁未声明时的缺省最低证据强度。 */
export const DEFAULT_EVIDENCE_CLASS_REQUIRED = 'AUTHENTICATED_BROWSER'

/** 证据强度秩（「≈」= 同秩）。 */
export const EVIDENCE_CLASS_RANK = Object.freeze({
  TIMEOUT: 0,
  PLATFORM_POLICY: 1,
  AUTHENTICATED_BROWSER: 1,
  HOST_APPROVAL: 2,
})

/** 结算来源闭集（= `decision_source` 闭集）。 */
export const SETTLEMENT_SOURCES = Object.freeze(['human', 'policy_auto', 'timeout'])

/** 结算决策闭集。 */
export const SETTLEMENT_DECISIONS = Object.freeze(['approve', 'reject', 'amend'])

/** 人工结算通道闭集（policy_auto / timeout 无通道）。 */
export const SETTLEMENT_CHANNELS = Object.freeze(['host-approval', 'panel'])

/** `gate/stray.reason` 闭集（`docs/20` AI-9）。 */
export const STRAY_REASONS = Object.freeze([
  'evidence-below-required',
  'late-after-cancel',
  'gate-mismatch',
  'unavailable',
  'duplicate',
])

/** `gate/stray.detail` 闭集（`docs/21` §2.4 五步细目）。 */
export const STRAY_DETAILS = Object.freeze([
  'bad-envelope',
  'not-found',
  'attempt-mismatch',
  'digest-mismatch',
  'evidence-below-required',
  'duplicate',
  'run-terminal',
])

/** `gate/applied.result` 闭集（`docs/18` §4）。 */
export const APPLIED_RESULTS = Object.freeze(['resumed', 'rejected', 'stray', 'cancelled', 'orphaned'])

const RUN_KEY_RE = /^[0-9a-f]{64}$/

/** HMAC-SHA256（hex，无前缀）。 */
function hmacHex(key, text) {
  return createHmac('sha256', key).update(text, 'utf8').digest('hex')
}

/** 常量时间文本比较（长度不同直接 false）。 */
export function timingSafeEqualText(left, right) {
  const a = Buffer.from(typeof left === 'string' ? left : '', 'utf8')
  const b = Buffer.from(typeof right === 'string' ? right : '', 'utf8')
  return a.length === b.length && a.length > 0 && timingSafeEqual(a, b)
}

function requireRunId(runId) {
  if (typeof runId !== 'string' || runId === '') {
    flowError(ERROR_CODES.E_USAGE, '能力令牌需要非空 runId', { runId })
  }
  return runId
}

function requireGateId(gateId) {
  if (typeof gateId !== 'string' || gateId === '') {
    flowError(ERROR_CODES.E_GATE_MISMATCH, 'settle 令牌需要非空 gateId', { gateId })
  }
  return gateId
}

/**
 * mint 一个根 run 的进程内令牌：`runKey`（随机 32 字节，可注入以便测试确定性）→ `writer` / `publish`。
 * `settle` 按门禁派生（`deriveSettleCapability`），不在此处生成。
 * @param {{ runId: string, runKey?: string }} input
 * @returns {{ runId: string, runKey: string, writer: string, publish: string }}
 */
export function mintRunCapabilities({ runId, runKey } = {}) {
  const id = requireRunId(runId)
  const key = typeof runKey === 'string' && RUN_KEY_RE.test(runKey) ? runKey : randomBytes(32).toString('hex')
  return Object.freeze({
    runId: id,
    runKey: key,
    writer: 'wrt1-' + hmacHex(key, 'writer:' + id),
    publish: 'pub1-' + hmacHex(key, 'publish:' + id),
  })
}

/** 按门禁一次性派生的 settle 令牌（`docs/18` §5：`HMAC(runKey, gateId)`）。 */
export function deriveSettleCapability(runKey, gateId) {
  if (typeof runKey !== 'string' || runKey === '') {
    flowError(ERROR_CODES.E_USAGE, '派生 settle 令牌需要 runKey', {})
  }
  return 'stl1-' + hmacHex(runKey, 'settle:' + requireGateId(gateId))
}

/** 令牌指纹（账本可落的唯一形态；不含明文）。 */
export function capabilityFingerprint(capability) {
  return sha256Hex(typeof capability === 'string' ? capability : '')
}

export function verifyWriterCapability(caps, runId, presented) {
  return isCaps(caps) && caps.runId === runId && timingSafeEqualText(caps.writer, presented)
}

export function verifyPublishCapability(caps, runId, presented) {
  return isCaps(caps) && caps.runId === runId && timingSafeEqualText(caps.publish, presented)
}

/** settle 令牌校验：对「该 run 的 runKey + 该 gateId」重派生后常量时间比较。 */
export function verifySettleCapability(caps, gateId, presented) {
  return isCaps(caps) && timingSafeEqualText(deriveSettleCapability(caps.runKey, gateId), presented)
}

function isCaps(caps) {
  return caps !== null && typeof caps === 'object' && typeof caps.runId === 'string' && typeof caps.runKey === 'string'
}

/**
 * 对外视图（宿主侧取用；**不进模型工具面**）：不含 `runKey`，settle 令牌按 gateId 现算。
 * @param {{ runId: string, runKey: string, writer: string, publish: string } | null} caps
 */
export function capabilityView(caps) {
  if (!isCaps(caps)) return null
  const runKey = caps.runKey
  return Object.freeze({
    runId: caps.runId,
    writer: caps.writer,
    publish: caps.publish,
    settleCapabilityOf: (gateId) => deriveSettleCapability(runKey, gateId),
  })
}

// ———————————————————— gateId / requestDigest 派生 ————————————————————

/** `sha256:` 摘要：字符串原样、其它值取 canonicalJSON。 */
export function digestOf(value) {
  return sha256Hex(typeof value === 'string' ? value : canonicalJson(value))
}

/**
 * URE gateId（仅 `dag` 面；`docs/18` §4）：
 * `"g-" + sha256(canonicalJSON({ runId, path, planId, attempt, questionDigest, choicesDigest }))[0:32]`
 */
export function deriveGateId({ runId, path, planId = null, attempt, questionDigest, choicesDigest }) {
  const digest = digestOf({
    runId: requireRunId(runId),
    path: typeof path === 'string' && path !== '' ? path : '/',
    planId: typeof planId === 'string' && planId !== '' ? planId : null,
    attempt: normalizeAttempt(attempt),
    questionDigest,
    choicesDigest,
  })
  return 'g-' + digest.slice('sha256:'.length, 'sha256:'.length + 32)
}

/** `questionDigest` = 问题文本（规范 JSON 字符串形态：NFC、不 trim）的 sha256（`docs/18` §4「规范 JSON 的 sha256」）。 */
export function questionDigestOf(prompt) {
  return sha256Hex(canonicalJson(typeof prompt === 'string' ? prompt : ''))
}

export function choicesDigestOf(choices) {
  return digestOf(Array.isArray(choices) ? choices : [])
}

/** `requestDigest`：绑定 gateId + attempt + 问题摘要 + 选项摘要（结算校验第 ② 步用）。 */
export function requestDigestOf({ gateId, attempt, questionDigest, choicesDigest }) {
  return digestOf({
    gateId: requireGateId(gateId),
    attempt: normalizeAttempt(attempt),
    questionDigest,
    choicesDigest,
  })
}

function normalizeAttempt(attempt) {
  return Number.isInteger(attempt) && attempt > 0 ? attempt : 1
}

// ———————————————————— 证据两轴 ————————————————————

/**
 * 由 `(source, channel)` 派生证据强度（`docs/20` AI-10 合法组合）；非法组合 → null。
 */
export function evidenceClassOf(source, channel) {
  if (source === 'timeout') return channel === null || channel === undefined ? 'TIMEOUT' : null
  if (source === 'policy_auto') return channel === null || channel === undefined ? 'PLATFORM_POLICY' : null
  if (source === 'human' && channel === 'panel') return 'AUTHENTICATED_BROWSER'
  if (source === 'human' && channel === 'host-approval') return 'HOST_APPROVAL'
  return null
}

/** 是否满足门禁声明的最低证据强度（U-ADR-013）。 */
export function evidenceSatisfies(evidenceClass, requiredClass) {
  const required = EVIDENCE_CLASS_REQUIRED_VALUES.includes(requiredClass) ? requiredClass : DEFAULT_EVIDENCE_CLASS_REQUIRED
  return (EVIDENCE_CLASS_RANK[evidenceClass] ?? -1) >= EVIDENCE_CLASS_RANK[required]
}

// ———————————————————— 结算 envelope ————————————————————

/**
 * 归一结算 envelope。`gateId` 缺失/非字符串 → `E_USAGE`（无法定位留痕对象，零账本）；
 * 其它形状问题不抛错，收集到 `problems[]`，由校验第 ① 步判为 `bad-envelope`。
 * @param {unknown} raw
 * @returns {{ eventId: string|null, gateId: string, attempt: number|null, decision: string|null, source: string|null,
 *            channel: string|null, evidenceClass: string|null, actor: unknown, receipt: any, requestDigest: string|null,
 *            rationale: string|null, payloadDigest: string|null, problems: string[] }}
 */
export function normalizeSettlementEnvelope(raw) {
  if (raw === null || typeof raw !== 'object' || Array.isArray(raw)) {
    flowError(ERROR_CODES.E_USAGE, '结算 envelope 必须是对象', {})
  }
  const env = /** @type {Record<string, any>} */ (raw)
  const gateId = typeof env.gateId === 'string' ? env.gateId.trim() : ''
  if (gateId === '') {
    flowError(ERROR_CODES.E_USAGE, '结算 envelope 缺少 gateId（无法定位门禁；零账本）', {})
  }
  /** @type {string[]} */
  const problems = []
  const text = (key) => (typeof env[key] === 'string' && env[key].trim() !== '' ? env[key].trim() : null)
  const eventId = text('eventId')
  if (eventId === null) problems.push('eventId')
  const attempt = Number.isInteger(env.attempt) && env.attempt > 0 ? env.attempt : null
  if (attempt === null) problems.push('attempt')
  const decision = SETTLEMENT_DECISIONS.includes(env.decision) ? env.decision : null
  if (decision === null) problems.push('decision')
  const source = SETTLEMENT_SOURCES.includes(env.source) ? env.source : null
  if (source === null) problems.push('source')
  let channel = null
  if (env.channel === null || env.channel === undefined) {
    if (source === 'human') problems.push('channel')
  } else if (SETTLEMENT_CHANNELS.includes(env.channel)) {
    channel = env.channel
    if (source !== null && source !== 'human') problems.push('channel')
  } else {
    problems.push('channel')
  }
  const evidenceClass = typeof env.evidenceClass === 'string' ? env.evidenceClass : null
  if (evidenceClass === null || !EVIDENCE_CLASSES.includes(evidenceClass)) problems.push('evidenceClass')
  // 裁决者主体与回执：human 结算必须带与通道匹配的回执（`docs/20` AI-10）。
  const receipt = env.receipt !== null && typeof env.receipt === 'object' && !Array.isArray(env.receipt) ? env.receipt : null
  if (source === 'human') {
    if (receipt === null) problems.push('receipt')
    else if (channel === 'host-approval' && typeof receipt.hostApprovalRef !== 'string') problems.push('receipt.hostApprovalRef')
    else if (channel === 'panel' && typeof receipt.panelReceiptId !== 'string') problems.push('receipt.panelReceiptId')
  }
  const requestDigest = text('requestDigest')
  if (requestDigest === null) problems.push('requestDigest')
  const payloadDigest = text('payloadDigest')
  if (payloadDigest === null) problems.push('payloadDigest')
  if (env.actor !== null && env.actor !== undefined && typeof env.actor !== 'string') problems.push('actor')
  // amend 载荷：只有 decision='amend' 可携带（与 gate 通道同口径）；其它决策携带 → 形状问题。
  const amendVars = env.amendVars === undefined || env.amendVars === null ? null : isPlainObjectValue(env.amendVars) ? env.amendVars : undefined
  if (amendVars === undefined) problems.push('amendVars')
  else if (decision !== 'amend' && amendVars !== null) problems.push('amendVars')
  return {
    eventId,
    gateId,
    attempt,
    decision,
    source,
    channel,
    evidenceClass,
    actor: typeof env.actor === 'string' ? env.actor : null,
    receipt,
    requestDigest,
    rationale: typeof env.rationale === 'string' ? env.rationale : null,
    payloadDigest,
    amendVars: amendVars ?? null,
    problems,
  }
}

function isPlainObjectValue(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

/** 参与 `payloadDigest` 的载荷字段（固定白名单；`payloadDigest` 自身与引擎派生的 `evidenceClass` 不参与）。 */
function settlementPayloadOf(envelope) {
  return {
    eventId: envelope.eventId,
    gateId: envelope.gateId,
    attempt: envelope.attempt,
    decision: envelope.decision,
    source: envelope.source,
    channel: envelope.channel,
    requestDigest: envelope.requestDigest,
    actor: envelope.actor,
    receipt: envelope.receipt,
    rationale: envelope.rationale,
  }
}

/** `payloadDigest = HMAC(settleCapability, canonicalJSON(载荷))`。 */
export function settlementPayloadDigest(settleCapability, envelope) {
  if (typeof settleCapability !== 'string' || settleCapability === '') {
    flowError(ERROR_CODES.E_USAGE, '计算 payloadDigest 需要 settle 令牌', {})
  }
  return 'dg1-' + hmacHex(settleCapability, canonicalJson(settlementPayloadOf(envelope)))
}

/** 幂等键（`docs/20` AI-11：`canonicalJSON([gateId, attempt])`）。 */
export function settlementIdempotencyKey(gateId, attempt) {
  return canonicalJson([requireGateId(gateId), normalizeAttempt(attempt)])
}

function stray(reason, detail) {
  return { ok: false, reason, detail }
}

/**
 * `applySettlement` 五步校验（`docs/21` §2.4；纯判定，不写账本）。任一步失败即返回 stray 描述，门禁状态不变。
 * 顺序：① 令牌与载荷摘要 → ② 门禁归属 / attempt / requestDigest → ③ 证据强度 → ④ 未结算（幂等）→ ⑤ run 未终态。 * @param {{ envelope: any, expectedSettle: string, presentedSettle: string, gate: any, openRecord: any, requiredClass: string, runFinalStatus: string|null }} input
 *   - `expectedSettle`：引擎由 runKey 派生的该门禁 settle 令牌（秘密，只在引擎内存）
 *   - `presentedSettle`：调用方呈现的 settle 令牌（须与派生值常量时间相等）
 *   - `gate`：账本重放出的门禁对象（未知 gateId → undefined）
 *   - `openRecord`：`gate/opened` 记账载荷（取记录时的 requestDigest；缺失则由 gate 现算）
 * @returns {{ ok: true, evidenceClass: string } | { ok: false, reason: string, detail: string }}
 */
export function validateSettlement({ envelope, expectedSettle, presentedSettle, gate, openRecord, requiredClass, runFinalStatus }) {
  // ① settle 令牌与 payloadDigest 匹配（令牌错 / 载荷被改 / 形状不合法 → bad-envelope）
  if (envelope.problems.length > 0) return stray('gate-mismatch', 'bad-envelope')
  if (typeof presentedSettle !== 'string' || !timingSafeEqualText(expectedSettle, presentedSettle)) {
    return stray('gate-mismatch', 'bad-envelope')
  }
  if (!timingSafeEqualText(settlementPayloadDigest(expectedSettle, envelope), envelope.payloadDigest)) {
    return stray('gate-mismatch', 'bad-envelope')
  }
  // ② gateId ∈ registry / attempt 一致 / requestDigest 一致
  if (gate === undefined || gate === null) return stray('gate-mismatch', 'not-found')
  if (envelope.attempt !== normalizeAttempt(gate.attempt)) return stray('gate-mismatch', 'attempt-mismatch')
  const recordedDigest =
    typeof openRecord?.requestDigest === 'string'
      ? openRecord.requestDigest
      : requestDigestOf({
          gateId: gate.gateId,
          attempt: gate.attempt,
          questionDigest: questionDigestOf(gate.prompt),
          choicesDigest: choicesDigestOf(gate.choices),
        })
  if (envelope.requestDigest !== recordedDigest) return stray('gate-mismatch', 'digest-mismatch')
  if (Array.isArray(gate.choices) && !gate.choices.includes(envelope.decision)) return stray('gate-mismatch', 'digest-mismatch')
  // ③ 证据强度：evidenceClass 由引擎派生（不信自报），且不低于门禁声明
  const derived = evidenceClassOf(envelope.source, envelope.channel)
  if (derived === null || derived !== envelope.evidenceClass) return stray('gate-mismatch', 'digest-mismatch')
  if (!evidenceSatisfies(derived, requiredClass)) return stray('evidence-below-required', 'evidence-below-required')
  // ④ 未结算（幂等）：已 DECIDED 的门禁重复结算 → duplicate（U-22）
  if (gate.status === 'decided') return stray('duplicate', 'duplicate')
  // ⑤ run 未终态：已 CANCELLED → late-after-cancel（U-26）；其它终态 → unavailable
  if (runFinalStatus !== null && runFinalStatus !== undefined) {
    return stray(runFinalStatus === 'cancelled' ? 'late-after-cancel' : 'unavailable', 'run-terminal')
  }
  // run 未终态但门禁已不是 open（如被取消作废）→ 无可结算对象
  if (gate.status !== 'open') return stray('unavailable', 'duplicate')
  return { ok: true, evidenceClass: derived }
}
