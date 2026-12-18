/**
 * 审计独立性·登记与自派拒绝（URE P0 / T-U21a，K-16）——纯函数 + 审计登记表。
 *
 * 依据（冻结件）：
 *   - `docs/18` §6 审计独立性五要素（U-R16a；U-ADR-016）：① 审计登记表 `auditor → targetRunIds`
 *     （`audit/session/registered`）；② 派发审计会话时调用方属于目标 run 的**会话子树** → `E_AUDIT_SELF_ASSIGN`；
 *     ③ 只读 grant（来源 = 登记表，范围 = `targetRunIds` 子树）；④ preset 只读工具白名单；⑤ 结论写独立审计账本。
 *   - `docs/20` §5.2-1（`dag_audit_open{targetRunIds, preset, reason, authorizedBy}` 三件事）、§5.4（异族）、
 *     AI-15（M 类）、`docs/20` §5.4 独立审计账本事件集（`audit/session/registered`）。
 *   - `docs/16` U-R16a：目标 run 的子树不得派出审计者（P0 = 机制）。
 *
 * 边界（P0 内核侧只交付「登记 + 拒绝」）：
 *   - 本模块**不派发**审计会话、不实现独立审计账本的存储——账本由调用方以端口（`append(event, payload)`）给入，
 *     写入点在 `engine.js` 的控制面 `openAudit`；`audit/*` 事件名属于**独立审计账本的命名空间**，不是引擎 journal 事件。
 *   - 判定只看引擎账本（`node/spawned{sessionId}` 投影 + 调用方血缘），不看模型自报；
 *     调用方会话身份由宿主从会话 header 解析后传入，内核不自查宿主。
 *   - 本机制只保证「审计会话的**直接派发者**不在目标 run 会话子树内」（`docs/20` §1 边界），不排除转派（AI-15 H）。
 *
 * 纪律：零 `@deepseek-ai/*` import、零 `process.env`、零 `eval`（architecture.test.js 红线）；
 * 本文件不引用引擎账本事件表、不直接写 journal（HB-1 结构断言）——事件名由 `engine.js` 给入。
 */

import { ERROR_CODES, FlowError } from './errors.js'
import { canonicalJson, isPlainObject, sha256Hex } from './util.js'

/** 审计 preset 闭集（P0 仅一项：只读工具 + 报告沙箱；`docs/20` §5.2-1 ③）。 */
export const AUDIT_PRESETS = Object.freeze(['audit-readonly+report-sandbox'])

/** 缺省 preset（P0 = 闭集唯一项）。 */
export const DEFAULT_AUDIT_PRESET = AUDIT_PRESETS[0]

/**
 * 独立审计账本事件名（`docs/20` §5.4 事件集的 P0 子集）。
 * **不是引擎 journal 事件**——登记记录写独立审计账本（五要素 ⑤），不进被审 run 的账本。
 */
export const AUDIT_LEDGER_EVENTS = Object.freeze({
  SESSION_REGISTERED: 'audit/session/registered',
})

/** `openAudit` 请求字段闭集（镜像 `audit/session/registered` 的字段 + 调用方身份）。 */
export const AUDIT_OPEN_REQUEST_KEYS = Object.freeze([
  'auditor',
  'authorizedBy',
  'provider',
  'model',
  'modelFamily',
  'targetRunIds',
  'preset',
  'reason',
  'callerSessionId',
  'callerLineage',
])

/** `openAudit` 选项字段闭集。 */
export const AUDIT_OPEN_OPTION_KEYS = Object.freeze(['auditLedger', 'ledgers'])

/** 审计授权登记的字段闭集。 */
export const AUDIT_AUTHORIZATION_KEYS = Object.freeze(['by', 'note'])

/** 模型族比对结论闭集（`docs/20` §5.4 异族）。 */
export const MODEL_FAMILY_CHECKS = Object.freeze(['DISTINCT', 'UNVERIFIED'])

/** 单次审计登记的目标 run 数上限（与 HB-7 `maxNodes` 同量级〔2026-12-15 D-07 起硬帽 64；本常量独立、不随硬帽联动〕；防滥用）。 */
export const MAX_AUDIT_TARGETS = 32

/** `reason` 长度上限（字符）。 */
export const MAX_AUDIT_REASON_CHARS = 2000

/** 审计登记 id 前缀（独立于 gateId / artifactId / verify policyId 的命名空间）。 */
const AUDIT_ID_PREFIX = 'aud1-'

/** @param {unknown} value */
function describe(value) {
  if (value === undefined) return '缺省'
  const text = JSON.stringify(value)
  return text === undefined ? String(value) : text
}

/** @param {string} message @param {object} [details] */
function usageError(message, details = {}) {
  return new FlowError(ERROR_CODES.E_USAGE, message, details)
}

/** @param {unknown} object @param {readonly string[]} allowed */
function unknownKeysOf(object, allowed) {
  return Object.keys(object).filter((key) => !allowed.includes(key))
}

/**
 * 归一 `openAudit` 请求（闭集 + 形状；非法即 `E_USAGE`，零副作用）。
 * `callerSessionId` / `callerLineage` 不在这里判——由引擎的身份解析负责（与单编排根同一实现）。
 * @param {unknown} raw
 * @returns {{
 *   auditor: string, authorizedBy: string, provider: string, modelFamily: string, model: string | null,
 *   targetRunIds: string[], preset: string, reason: string | null,
 *   callerSessionId: unknown, callerLineage: unknown,
 * }}
 */
export function normalizeAuditOpenRequest(raw) {
  if (!isPlainObject(raw)) {
    throw usageError(`openAudit：请求必须是对象（收到 ${describe(raw)}）`, {})
  }
  const unknown = unknownKeysOf(raw, AUDIT_OPEN_REQUEST_KEYS)
  if (unknown.length > 0) {
    throw usageError(
      `openAudit：未知字段 ${unknown.map((key) => JSON.stringify(key)).join('、')}（闭集：${AUDIT_OPEN_REQUEST_KEYS.join(' | ')}）`,
      { unknownKeys: unknown },
    )
  }
  /** @type {string[]} */
  const targetRunIds = []
  if (!Array.isArray(raw.targetRunIds) || raw.targetRunIds.length === 0) {
    throw usageError('openAudit：targetRunIds 必须是非空数组（至少一个目标 run）', { targetRunIds: raw.targetRunIds ?? null })
  }
  for (const [index, runId] of raw.targetRunIds.entries()) {
    if (typeof runId !== 'string' || runId === '') {
      throw usageError(`openAudit：targetRunIds[${index}] 必须是非空字符串（收到 ${describe(runId)}）`, { index })
    }
    if (!targetRunIds.includes(runId)) targetRunIds.push(runId)
  }
  if (targetRunIds.length > MAX_AUDIT_TARGETS) {
    throw usageError(`openAudit：targetRunIds 最多 ${MAX_AUDIT_TARGETS} 个（去重后 ${targetRunIds.length} 个）`, {
      count: targetRunIds.length,
    })
  }
  const preset = raw.preset === undefined ? DEFAULT_AUDIT_PRESET : raw.preset
  if (typeof preset !== 'string' || !AUDIT_PRESETS.includes(preset)) {
    throw usageError(`openAudit：preset 必须是闭集内取值（${AUDIT_PRESETS.join(' | ')}；收到 ${describe(raw.preset)}）`, {
      preset: raw.preset ?? null,
    })
  }
  /** @type {string | null} */
  let model = null
  if (raw.model !== undefined && raw.model !== null) {
    if (typeof raw.model !== 'string' || raw.model === '') {
      throw usageError(`openAudit：model 必须是非空字符串或省略（收到 ${describe(raw.model)}）`, {})
    }
    model = raw.model
  }
  /** @type {string | null} */
  let reason = null
  if (raw.reason !== undefined && raw.reason !== null) {
    if (typeof raw.reason !== 'string') {
      throw usageError(`openAudit：reason 必须是字符串或省略（收到 ${describe(raw.reason)}）`, {})
    }
    if (raw.reason.length > MAX_AUDIT_REASON_CHARS) {
      throw usageError(`openAudit：reason 不得超过 ${MAX_AUDIT_REASON_CHARS} 字符（收到 ${raw.reason.length}）`, {
        length: raw.reason.length,
      })
    }
    reason = raw.reason
  }
  /** @type {(value: unknown, key: string) => string} */
  const requireText = (value, key) => {
    if (typeof value !== 'string' || value === '') {
      throw usageError(`openAudit：${key} 必须是非空字符串（收到 ${describe(value)}）`, { field: key })
    }
    return value
  }
  return {
    auditor: requireText(raw.auditor, 'auditor'),
    authorizedBy: requireText(raw.authorizedBy, 'authorizedBy'),
    provider: requireText(raw.provider, 'provider'),
    modelFamily: requireText(raw.modelFamily, 'modelFamily'),
    model,
    targetRunIds,
    preset,
    reason,
    callerSessionId: raw.callerSessionId,
    callerLineage: raw.callerLineage,
  }
}

/**
 * 归一 `openAudit` 选项（闭集；非法即 `E_USAGE`）。
 * @param {unknown} raw
 * @returns {{ auditLedger: object | null, ledgers: Record<string, unknown> | null }}
 */
export function normalizeAuditOpenOptions(raw) {
  if (raw === undefined || raw === null) return { auditLedger: null, ledgers: null }
  if (!isPlainObject(raw)) {
    throw usageError(`openAudit：选项必须是对象（收到 ${describe(raw)}）`, {})
  }
  const unknown = unknownKeysOf(raw, AUDIT_OPEN_OPTION_KEYS)
  if (unknown.length > 0) {
    throw usageError(
      `openAudit：未知选项 ${unknown.map((key) => JSON.stringify(key)).join('、')}（闭集：${AUDIT_OPEN_OPTION_KEYS.join(' | ')}）`,
      { unknownKeys: unknown },
    )
  }
  const auditLedger = raw.auditLedger ?? null
  if (auditLedger !== null && !isPlainObject(auditLedger)) {
    throw usageError(`openAudit：auditLedger 必须是带 append(event, payload) 的对象（收到 ${describe(auditLedger)}）`, {})
  }
  const ledgers = raw.ledgers ?? null
  if (ledgers !== null && !isPlainObject(ledgers)) {
    throw usageError(`openAudit：ledgers 必须是 { runId: 账本条目数组 } 的对象（收到 ${describe(ledgers)}）`, {})
  }
  return { auditLedger, ledgers }
}

/**
 * 归一审计授权登记的字段。
 * @param {unknown} authorizationId
 * @param {unknown} meta `{ by, note? }`
 * @returns {{ authorizationId: string, by: string, note: string | null }}
 */
export function normalizeAuditAuthorization(authorizationId, meta = {}) {
  if (typeof authorizationId !== 'string' || authorizationId === '') {
    throw usageError(`审计授权 id 必须是非空字符串（收到 ${describe(authorizationId)}）`, {})
  }
  if (!isPlainObject(meta)) {
    throw usageError(`审计授权登记必须是对象 { by, note? }（收到 ${describe(meta)}）`, { authorizationId })
  }
  const unknown = unknownKeysOf(meta, AUDIT_AUTHORIZATION_KEYS)
  if (unknown.length > 0) {
    throw usageError(
      `审计授权登记：未知字段 ${unknown.map((key) => JSON.stringify(key)).join('、')}（闭集：${AUDIT_AUTHORIZATION_KEYS.join(' | ')}）`,
      { authorizationId, unknownKeys: unknown },
    )
  }
  const by = meta.by
  if (typeof by !== 'string' || by === '') {
    throw usageError(`审计授权登记：by 必须是非空字符串（授权人；收到 ${describe(by)}）`, { authorizationId })
  }
  const note = meta.note === undefined || meta.note === null ? null : meta.note
  if (note !== null && typeof note !== 'string') {
    throw usageError(`审计授权登记：note 必须是字符串或省略（收到 ${describe(note)}）`, { authorizationId })
  }
  return { authorizationId, by, note }
}

/**
 * 取一条 `node/spawned` 记录可用的模型族标识：`modelFamily`（显式族名）优先，否则 `provider`，都没有 → null（不可比）。
 * @param {{ modelFamily?: unknown, provider?: unknown } | null | undefined} payload
 * @returns {{ modelFamily: string | null, provider: string | null }}
 */
export function spawnedFamilyOf(payload) {
  const record = isPlainObject(payload) ? payload : {}
  const modelFamily = typeof record.modelFamily === 'string' && record.modelFamily !== '' ? record.modelFamily : null
  const provider = typeof record.provider === 'string' && record.provider !== '' ? record.provider : null
  return { modelFamily, provider }
}

/**
 * 模型族冲突判定（`docs/20` §5.4 异族）：被审 run 的节点会话有显式 `modelFamily` → 与审计者的 `modelFamily` 比；
 * 只有 `provider` → 以 `provider` 作族代理与审计者的 `provider` 比；两者都没有 → 不可比，不判冲突。
 * @param {{ modelFamily?: unknown, provider?: unknown }} spawned 被审 run 的节点会话（投影）
 * @param {{ modelFamily?: unknown, provider?: unknown }} auditor 审计者
 * @returns {boolean}
 */
export function familyConflict(spawned, auditor) {
  const left = spawnedFamilyOf(spawned)
  const right = spawnedFamilyOf(auditor)
  if (left.modelFamily !== null) return left.modelFamily === right.modelFamily
  if (left.provider !== null) return left.provider === right.provider
  return false
}

/**
 * 对一个 run 的节点会话投影做模型族比对。
 * @param {ReadonlyMap<string, { nodeId?: string | null, attempt?: number | null, modelFamily?: unknown, provider?: unknown }>} index
 * @param {{ modelFamily?: unknown, provider?: unknown }} auditor
 * @returns {{ conflicts: Array<{ sessionId: string, nodeId: string | null, attempt: number | null, modelFamily: string | null, provider: string | null }>, comparable: number }}
 */
export function familyConflictsOf(index, auditor) {
  /** @type {Array<{ sessionId: string, nodeId: string | null, attempt: number | null, modelFamily: string | null, provider: string | null }>} */
  const conflicts = []
  let comparable = 0
  for (const [sessionId, session] of index) {
    const spawned = spawnedFamilyOf(session)
    if (spawned.modelFamily === null && spawned.provider === null) continue
    comparable += 1
    if (familyConflict(spawned, auditor)) {
      conflicts.push({
        sessionId,
        nodeId: session.nodeId ?? null,
        attempt: session.attempt ?? null,
        modelFamily: spawned.modelFamily,
        provider: spawned.provider,
      })
    }
  }
  return { conflicts, comparable }
}

/** 拒绝 / 通过的统一返回形态。 */
function deny(code, message, details) {
  return { ok: false, code, message, details }
}

/**
 * 审计登记决策（纯函数；固定顺序 = `docs/20` §5.2-1 ①→②→§5.4）：
 *   1. 授权：`authorizedBy` 未预先登记 → `E_AUDIT_SELF_ASSIGN`（「越权登记」与「自派」同码，见 `errors.js` 注释）；
 *   2. 目标可达：目标 run 既不活跃、也无账本 → `E_USAGE`（判定无从做起，fail-closed）；
 *   3. 自派：调用方血缘任一环命中任一目标的节点会话 → `E_AUDIT_SELF_ASSIGN`；
 *   4. 异族：审计者与任一目标的节点会话同族 → `E_AUDIT_NOT_HETEROGENEOUS`；
 *   通过 → `modelFamilyCheck`（有可比会话且无冲突 = `DISTINCT`；无可比会话 = `UNVERIFIED`——不拒，留给派发侧收紧）。
 * @param {{
 *   request: { auditor: string, authorizedBy: string, provider: string, modelFamily: string, targetRunIds: string[] },
 *   authorizationKnown: boolean,
 *   callerSession: string,
 *   callerLineage: string[],
 *   targets: Array<{ runId: string, reachable: boolean, hit: null | { sessionId: string, nodeId: string | null, attempt: number | null }, family: { conflicts: object[], comparable: number } }>,
 * }} input
 * @returns {{ ok: true, modelFamilyCheck: { verdict: string, compared: number } } | { ok: false, code: string, message: string, details: object }}
 */
export function evaluateAuditRegistration({ request, authorizationKnown, callerSession, callerLineage, targets }) {
  if (authorizationKnown !== true) {
    return deny(
      ERROR_CODES.E_AUDIT_SELF_ASSIGN,
      `审计登记越权：authorizedBy "${request.authorizedBy}" 未预先登记（授权 id 只能由人工/Lead 经控制面登记；模型工具面无登记权——docs/20 §5.2-1 ①）`,
      { authorizedBy: request.authorizedBy, targetRunIds: [...request.targetRunIds], callerSession },
    )
  }
  const unreachable = targets.filter((target) => target.reachable !== true)
  if (unreachable.length > 0) {
    const runIds = unreachable.map((target) => target.runId)
    return deny(
      ERROR_CODES.E_USAGE,
      `openAudit：目标 run ${runIds.join('、')} 既不活跃、也未提供账本——无法做会话子树与模型族判定（fail-closed）`,
      { targetRunIds: runIds },
    )
  }
  const selfAssigned = targets.find((target) => target.hit !== null && target.hit !== undefined)
  if (selfAssigned !== undefined) {
    const hit = selfAssigned.hit
    return deny(
      ERROR_CODES.E_AUDIT_SELF_ASSIGN,
      `审计自派被拒：调用方会话 ${callerSession} 属于目标 run ${selfAssigned.runId} 的会话子树（节点 ${hit.nodeId}#${hit.attempt} 的会话 ${hit.sessionId}）——目标 run 的子树不得派出审计者（docs/20 §5.2-1 ②）`,
      {
        runId: selfAssigned.runId,
        targetRunIds: [...request.targetRunIds],
        callerSession,
        callerLineage: [...callerLineage],
        sessionId: hit.sessionId,
        nodeId: hit.nodeId,
        attempt: hit.attempt,
      },
    )
  }
  const sameFamily = targets.find((target) => target.family.conflicts.length > 0)
  if (sameFamily !== undefined) {
    return deny(
      ERROR_CODES.E_AUDIT_NOT_HETEROGENEOUS,
      `审计登记被拒：审计者（${request.modelFamily} / ${request.provider}）与目标 run ${sameFamily.runId} 的节点会话同模型族（${sameFamily.family.conflicts
        .map((conflict) => conflict.sessionId)
        .join('、')}）——报告不计入 G-URE（docs/20 §5.4 异族）`,
      {
        runId: sameFamily.runId,
        modelFamily: request.modelFamily,
        provider: request.provider,
        conflicts: sameFamily.family.conflicts,
      },
    )
  }
  const compared = targets.reduce((sum, target) => sum + target.family.comparable, 0)
  return { ok: true, modelFamilyCheck: { verdict: compared > 0 ? 'DISTINCT' : 'UNVERIFIED', compared } }
}

/**
 * 审计登记 id（内容派生，与 gateId / artifactId 同风格：前缀 + sha256 前 32 位 hex）。
 * 输入 = 登记记录的全部内容（审计者 / 授权 / 路由 / 目标 / preset / 理由 / 直接派发者 / 登记时刻）：
 * 同一调用方对同一目标、同一毫秒的**同内容**重复登记得到同一 id（登记前置查重 → `E_USAGE`，账本不重复写）；内容不同 → 不同 id。
 * @param {{ request: { auditor: string, authorizedBy: string, provider: string, modelFamily: string, model: string | null, targetRunIds: string[], preset: string, reason: string | null }, callerSession: string, registeredAt: number }} input
 * @returns {string}
 */
export function deriveAuditId({ request, callerSession, registeredAt }) {
  return (
    AUDIT_ID_PREFIX +
    sha256Hex(
      canonicalJson({
        auditor: request.auditor,
        authorizedBy: request.authorizedBy,
        provider: request.provider,
        modelFamily: request.modelFamily,
        model: request.model,
        targetRunIds: request.targetRunIds,
        preset: request.preset,
        reason: request.reason,
        callerSession,
        registeredAt,
      }),
    ).slice(7, 39)
  )
}

/**
 * 组装审计登记记录（`audit/session/registered{auditor, authorizedBy, modelFamily, provider, model, targetRunIds, preset, registeredAt}`
 * + 追溯字段：`auditId` / `reason` / `callerSession` / `callerLineage` / `modelFamilyCheck` / `readonlyRunIds`〔五要素 ③ 只读 grant 的来源〕）。
 * @param {{
 *   request: { auditor: string, authorizedBy: string, provider: string, modelFamily: string, model: string | null, targetRunIds: string[], preset: string, reason: string | null },
 *   callerSession: string, callerLineage: string[], registeredAt: number,
 *   modelFamilyCheck: { verdict: string, compared: number },
 * }} input
 */
export function buildAuditRegistration({ request, callerSession, callerLineage, registeredAt, modelFamilyCheck }) {
  const auditId = deriveAuditId({ request, callerSession, registeredAt })
  return {
    auditId,
    auditor: request.auditor,
    authorizedBy: request.authorizedBy,
    modelFamily: request.modelFamily,
    provider: request.provider,
    model: request.model,
    targetRunIds: [...request.targetRunIds],
    preset: request.preset,
    registeredAt,
    reason: request.reason,
    callerSession,
    callerLineage: [...callerLineage],
    modelFamilyCheck: { verdict: modelFamilyCheck.verdict, compared: modelFamilyCheck.compared },
    readonlyRunIds: [...request.targetRunIds],
  }
}

/**
 * 审计登记表（五要素 ①③ 的来源；进程内）。
 *   - `authorizations`：人工/Lead 预先登记的授权 id（`authorizedBy` 只接受这里的 id；模型工具面无登记权）；
 *   - `entries`：已登记的审计会话（`auditId → 登记记录`），只读 grant 从这里派生（范围 = `targetRunIds`）。
 */
export class AuditRegistry {
  constructor() {
    /** @type {Map<string, { authorizationId: string, by: string, note: string | null, registeredAt: number | null }>} */
    this.authorizations = new Map()
    /** @type {Map<string, object>} */
    this.entries = new Map()
  }

  /**
   * 登记审计授权（控制面；`engine.registerAuditAuthorization` 的唯一落点）。
   * 同一 id 重复登记不静默覆盖——`E_USAGE`（撤销后可重新登记）。
   * @param {unknown} authorizationId
   * @param {unknown} meta `{ by, note? }`
   * @param {number | null} [registeredAt]
   * @returns {{ authorizationId: string, by: string, note: string | null, registeredAt: number | null }}
   */
  registerAuthorization(authorizationId, meta = {}, registeredAt = null) {
    const record = normalizeAuditAuthorization(authorizationId, meta)
    if (this.authorizations.has(record.authorizationId)) {
      throw usageError(`审计授权 id "${record.authorizationId}" 已登记（授权表只增不覆盖；撤销后可重新登记）`, {
        authorizationId: record.authorizationId,
      })
    }
    const entry = Object.freeze({ ...record, registeredAt })
    this.authorizations.set(record.authorizationId, entry)
    return entry
  }

  /**
   * 撤销审计授权（之后以其为 `authorizedBy` 的登记一律拒）。
   * @param {string} authorizationId
   * @returns {boolean} 是否存在并撤销
   */
  revokeAuthorization(authorizationId) {
    return this.authorizations.delete(authorizationId)
  }

  /** @param {unknown} authorizationId @returns {boolean} */
  hasAuthorization(authorizationId) {
    return typeof authorizationId === 'string' && this.authorizations.has(authorizationId)
  }

  /** @returns {object[]} 全部有效授权（登记顺序）。 */
  listAuthorizations() {
    return [...this.authorizations.values()]
  }

  /**
   * 登记审计会话（账本写入成功**之后**才调用——账本写入失败不得留下登记）。
   * @param {object} record `buildAuditRegistration` 的结果
   * @returns {object}
   */
  register(record) {
    if (!isPlainObject(record) || typeof record.auditId !== 'string' || record.auditId === '') {
      throw usageError('审计登记记录必须是带非空 auditId 的对象', {})
    }
    if (this.entries.has(record.auditId)) {
      throw usageError(`审计登记 ${record.auditId} 已存在（登记表只增不覆盖）`, { auditId: record.auditId })
    }
    const frozen = Object.freeze({ ...record, targetRunIds: [...record.targetRunIds], readonlyRunIds: [...record.readonlyRunIds] })
    this.entries.set(record.auditId, frozen)
    return frozen
  }

  /** @param {string} auditId @returns {object | null} */
  get(auditId) {
    return this.entries.get(auditId) ?? null
  }

  /** @param {string} runId @returns {object[]} 以该 run 为目标的全部登记（登记顺序）。 */
  ofTarget(runId) {
    return [...this.entries.values()].filter((record) => record.targetRunIds.includes(runId))
  }

  /** @returns {object[]} 全部登记（登记顺序）。 */
  list() {
    return [...this.entries.values()]
  }

  /**
   * 审计角色对目标 run 子树的只读 grant（五要素 ③：来源 = 登记表，范围 = `targetRunIds` 子树）。
   * @param {string} auditId
   * @returns {{ auditId: string, mode: 'readonly', runIds: string[] } | null}
   */
  grantsOf(auditId) {
    const record = this.get(auditId)
    if (record === null) return null
    return { auditId, mode: 'readonly', runIds: [...record.readonlyRunIds] }
  }
}
