/**
 * approval 通道适配（M1/T7；docs/04 ADR-014 / §18-D5 / §6.8；docs/11 T7）。
 *
 * 职责（**唯一**允许 mint approvalRef 的入口）：
 *  1) 把宿主 `approval.request(req)` 适配为内核约定的 outcome：
 *       `{kind:'decision', decision:'approve'|'reject'|'amend', source:'human'|'policy_auto', ref, amendVars?, rationale?}`
 *       `{kind:'pending', ref}`（宿主异步待答 → 引擎挂起，后续 flow_resume 补账）
 *       `{kind:'timeout'}`（宿主侧超时 → 引擎按 onTimeout 执行，decision_source='timeout'）
 *  2) `decision_source` 映射（ADR-014 §2 唯一映射表）：
 *       answerer/人/人类代理会话 → `human`；会话策略自动作答（含宿主 timeout 自动回答）→ `policy_auto`；
 *       **不可判定 → fail-closed**（不默认成 human，不伪造）；
 *  3) 记录本进程 mint 过的 outcome ref（`issued` 表）供 `flow_resume{gate.approvalRef}` 校验：
 *       - approve/amend/reject 的 approvalRef 必须能在此表命中（模型无法凭空构造/伪造 ref 通过校验，HB-5）；
 *       - **残留（如实登记）**：重启/跨进程后 issued 表丢失 → pending gate 的 resume 校验 fail-closed；
 *         M1 不提供 outcome 持久化查询（UNVERIFIED-11；T13 复核，M2 若宿主 approval 提供 outcome 查询再放宽）；
 *  4) approval 服务缺失/形状不符/请求失败 → 抛 `E_APPROVAL_UNAVAILABLE`（fail-closed，**绝不降级为调用方自批**）。
 *
 * 形状防御（ADR-009 / UNVERIFIED-11）：`ApprovalRequest/ApprovalOutcome` 真机形状未验证，
 * 本适配层只接受可判定的最小闭集；未知形状一律 fail-closed（不猜、不静默）。
 * 不写 Session 自定义事件（H4）：宿主 approval 服务自己记 ask/outcome 日志，本插件只写 journal。
 */

import { randomUUID } from 'node:crypto'

const GATE_DECISIONS = Object.freeze(['approve', 'reject', 'amend'])
const GATE_DECISION_SOURCES = Object.freeze(['human', 'policy_auto'])

/**
 * 真实宿主（DSH 0.2.2 desktop / `@deepseek-ai/dsh-user-approval`）的 outcome 闭集：
 * `allowed-once`（唯一授予）| `rejected` | `cancelled` | `unavailable`。
 * 真机 R-m1-05b（2026-11-11）证实：宿主把 outcome 作为**字符串**返回，且**不返回审批 id**
 * （内部 randomUUID 只 append 到 session 的 `approval/asked`），旧适配假设 `{decision,source,ref}`
 * 对象形状（UNVERIFIED-11）在真机上不可达 → 必须按真实闭集映射。
 */
const HOST_APPROVAL_OUTCOMES = Object.freeze(['allowed-once', 'rejected', 'cancelled', 'unavailable'])


function isPlainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

/** 具名错误（A62：code 直通到工具层，不包 E_INTERNAL）。 */
export function approvalUnavailable(message, details = {}) {
  const error = new Error(message)
  error.code = 'E_APPROVAL_UNAVAILABLE'
  error.details = details
  return error
}

/** 宿主 outcome 的作答者语义 → decision_source（不可判定返回 null）。 */
export function mapOutcomeToDecisionSource(outcome) {
  const candidates = [
    outcome?.source,
    outcome?.answerer,
    outcome?.decidedBy,
    outcome?.answeredBy,
    isPlainObject(outcome?.answerer) ? outcome.answerer.kind ?? outcome.answerer.type : undefined,
  ]
  for (const candidate of candidates) {
    if (typeof candidate !== 'string') continue
    const value = candidate.trim().toLowerCase()
    if (value === 'human' || value === 'answerer' || value === 'user' || value === 'human-answerer') return 'human'
    if (value === 'policy_auto' || value === 'policy' || value === 'auto' || value === 'timeout') return 'policy_auto'
  }
  return null
}

/** 非空字符串（trim 后）。 */
function nonEmptyString(value) {
  return typeof value === 'string' && value.trim() !== '' ? value.trim() : null
}

/**
 * 创建 approval 端口。
 *
 * @param {{
 *   getService: () => any,          // 每次调用时探测宿主 approval 服务（支持晚挂载）
 *   log?: (message: string) => void,
 * }} options
 * @returns {{
 *   kind: 'approval-port',
 *   available: () => boolean,
 *   request: (request: any) => Promise<any>,
 *   verifyRef: (query: {ref: string, gateId: string, nodeId?: string, decision: string}) => {valid: boolean, source?: string, decision?: string, reason?: string},
 *   issuedCount: () => number,
 * }}
 */
export function createApprovalPort({ getService, log = () => {} } = {}) {
  /** @type {Map<string, {gateId: string, nodeId: string, decision: string, source: string, at: number}>} */
  const issued = new Map()

  function service() {
    try {
      const found = typeof getService === 'function' ? getService() : null
      return found ?? null
    } catch {
      return null
    }
  }

  function available() {
    const found = service()
    return found !== null && found !== undefined && typeof found.request === 'function'
  }

  /**
   * 宿主字符串 outcome → 内核规范 outcome（真实宿主闭集；M1/T7-fix 真机 R-m1-05b）。
   * - `allowed-once` → 决策 approve / source=human（唯一授予；policy=never 永不授予）；
   * - `rejected` → 决策 reject；`policy=never` 的自动拒绝 → policy_auto，否则视为真人拒绝 human；
   * - `cancelled` → 视作宿主侧超时（引擎按 onTimeout 处理，decision_source=timeout）；
   * - `unavailable` → fail-closed E_APPROVAL_UNAVAILABLE（缺失 answerer，不降级自批）。
   * 宿主不返回审批 id → 由本适配层 mint 不可猜 ref 并记 issued 表（HB-5：模型无法凭空校验通过）。
   */
  function normalizeHostStringOutcome(outcome, request, service) {
    const value = outcome.trim().toLowerCase()
    if (!HOST_APPROVAL_OUTCOMES.includes(value)) {
      throw approvalUnavailable(`approval outcome 字符串不可识别："${outcome}"（宿主闭集 ${HOST_APPROVAL_OUTCOMES.join('|')}）`, {
        gateId: request.gateId,
      })
    }
    if (value === 'unavailable') {
      throw approvalUnavailable('宿主 approval answerer 不可用（outcome=unavailable）→ fail-closed（不降级为调用方自批）', {
        gateId: request.gateId,
      })
    }
    if (value === 'cancelled') return { kind: 'timeout' }
    const ref = `apr:${request.gateId}:${randomUUID()}`
    if (value === 'allowed-once') {
      issued.set(ref, { gateId: request.gateId, nodeId: request.nodeId, decision: 'approve', source: 'human', at: Date.now() })
      return { kind: 'decision', decision: 'approve', source: 'human', ref }
    }
    // rejected：policy=never → 宿主自动拒绝（policy_auto）；否则为真人拒绝（human）。
    const source = rejectDecisionSource(service, request)
    issued.set(ref, { gateId: request.gateId, nodeId: request.nodeId, decision: 'reject', source, at: Date.now() })
    return { kind: 'decision', decision: 'reject', source, ref }
  }

  /** rejected 的作答来源判定（宿主 outcome 不含来源；按会话策略区分自动拒绝/真人拒绝）。 */
  function rejectDecisionSource(service, request) {
    try {
      const session = request?.agent?.session
      if (session !== undefined && session !== null && typeof service?.overrideOf === 'function') {
        return service.overrideOf(session) === 'never' ? 'policy_auto' : 'human'
      }
    } catch {
      /* 形状防御：无法判定时不猜 policy_auto（默认真人拒绝 human；两者皆非伪造） */
    }
    return 'human'
  }

  /** 宿主 outcome → 内核规范 outcome（形状防御；未知 → E_APPROVAL_UNAVAILABLE）。 */
  function normalizeOutcome(outcome, request, service) {
    // 真实宿主（DSH 0.2.2）：outcome 是闭集字符串（M1/T7-fix 真机 R-m1-05b 实证）。
    if (typeof outcome === 'string') return normalizeHostStringOutcome(outcome, request, service)
    if (!isPlainObject(outcome)) {
      throw approvalUnavailable('approval outcome 形状不可识别（不是对象；UNVERIFIED-11）', {
        gateId: request.gateId,
        receivedType: typeof outcome,
      })
    }
    // pending 扩展：宿主异步待答（工具调用先返回 SUSPENDED，后续 flow_resume 补账）
    if (outcome.pending === true || outcome.kind === 'pending') {
      const ref = nonEmptyString(outcome.ref) ?? nonEmptyString(outcome.id) ?? nonEmptyString(outcome.approvalRequestId)
      if (ref === null) {
        throw approvalUnavailable('pending outcome 缺少宿主引用 ref（无法审计/恢复；fail-closed）', { gateId: request.gateId })
      }
      return { kind: 'pending', ref }
    }
    if (outcome.kind === 'timeout' || outcome.timedOut === true || outcome.timeout === true) {
      return { kind: 'timeout' }
    }
    const decision = typeof outcome.decision === 'string' ? outcome.decision.trim().toLowerCase() : null
    if (!GATE_DECISIONS.includes(decision)) {
      throw approvalUnavailable(`approval outcome 的 decision 不可识别（期望 ${GATE_DECISIONS.join('|')}；UNVERIFIED-11）`, {
        gateId: request.gateId,
        receivedDecision: outcome.decision ?? null,
        shape: Object.keys(outcome).sort(),
      })
    }
    const source = mapOutcomeToDecisionSource(outcome)
    if (!GATE_DECISION_SOURCES.includes(source)) {
      // 不伪造 human：作答来源不可判定 → fail-closed（HB-5）
      throw approvalUnavailable('approval outcome 缺少可判定的作答来源（human/policy_auto；不得默认成 human，HB-5）', {
        gateId: request.gateId,
        shape: Object.keys(outcome).sort(),
      })
    }
    const ref =
      nonEmptyString(outcome.ref) ??
      nonEmptyString(outcome.id) ??
      nonEmptyString(outcome.approvalId) ??
      nonEmptyString(outcome.outcomeId) ??
      nonEmptyString(outcome.requestId)
    if (ref === null) {
      throw approvalUnavailable('approval outcome 缺少宿主引用 ref（无 ref 无法满足 HB-5 审计/幂等；fail-closed）', {
        gateId: request.gateId,
      })
    }
    // 唯一 mint 入口：记录 ref（供 flow_resume 校验；模型无法绕过）
    issued.set(ref, {
      gateId: request.gateId,
      nodeId: request.nodeId,
      decision,
      source,
      at: Date.now(),
    })
    return {
      kind: 'decision',
      decision,
      source,
      ref,
      ...(isPlainObject(outcome.amendVars) ? { amendVars: outcome.amendVars } : {}),
      ...(typeof outcome.rationale === 'string' ? { rationale: outcome.rationale } : {}),
    }
  }

  /** 发起 approval 请求并等待宿主 outcome（同一工具调用内 await；AbortSignal 透传取消）。 */
  async function request(requestInput) {
    const found = service()
    if (found === null || found === undefined || typeof found.request !== 'function') {
      throw approvalUnavailable('宿主 approval 服务不可用（未注入/形状不符）→ human_gate fail-closed（不降级为调用方自批）', {
        gateId: requestInput?.gateId ?? null,
      })
    }
    if (!isPlainObject(requestInput) || typeof requestInput.gateId !== 'string' || requestInput.gateId === '') {
      throw approvalUnavailable('approval request 形状非法（缺少 gateId）', { received: typeof requestInput })
    }
    const approvalRequest = {
      // M1/T7-fix（2026-11-11 真机 R-m1-05b P0）：宿主 approval.request 必填 `agent`
      //（服务按 req.agent.session 取策略并记 approval/asked 审计；缺 agent → 真机
      // `Cannot read properties of undefined (reading 'session')` → fail-closed）。
      // agent 由内核从 executorContext.parentAgent 透传（插件 tools 层注入调用方 Agent）。
      ...(requestInput.agent !== undefined && requestInput.agent !== null ? { agent: requestInput.agent } : {}),
      // 宿主审批卡片标题/审计使用 toolName + reason；human_gate 的 reason = 裁决问题文本。
      toolName: typeof requestInput.toolName === 'string' && requestInput.toolName !== '' ? requestInput.toolName : 'flow_human_gate',
      ...(typeof requestInput.prompt === 'string' && requestInput.prompt !== '' ? { reason: requestInput.prompt } : {}),
      gateId: requestInput.gateId,
      nodeId: requestInput.nodeId,
      attempt: requestInput.attempt,
      prompt: requestInput.prompt,
      choices: Array.isArray(requestInput.choices) ? [...requestInput.choices] : ['approve', 'reject', 'amend'],
      timeoutMs: requestInput.timeoutMs,
      openedAt: requestInput.openedAt,
      expiresAt: requestInput.expiresAt,
      ...(requestInput.signal !== undefined ? { signal: requestInput.signal } : {}),
    }
    let outcome
    try {
      outcome = await found.request(approvalRequest)
    } catch (error) {
      throw approvalUnavailable(`宿主 approval.request 失败：${error?.message ?? String(error)}（fail-closed）`, {
        gateId: requestInput.gateId,
        causeCode: typeof error?.code === 'string' ? error.code : null,
      })
    }
    const normalized = normalizeOutcome(outcome, requestInput, found)
    log(`approval: gate=${requestInput.gateId} → ${normalized.kind}${normalized.kind === 'decision' ? ` ${normalized.decision}/${normalized.source} ref=${normalized.ref}` : ''}`)
    return normalized
  }

  /**
   * 校验 flow_resume 携带的 approvalRef（HB-5：approve/amend/reject 均须来自 approval 通道 outcome）。
   * 只认本进程 mint 过的 ref（模型无法伪造）；ref↔gate↔决策三元一致才通过。
   */
  function verifyRef({ ref, gateId, nodeId, decision } = /** @type {any} */ ({})) {
    const key = nonEmptyString(ref)
    if (key === null) return { valid: false, reason: 'approvalRef 为空' }
    const found = issued.get(key)
    if (found === undefined) {
      return { valid: false, reason: 'approvalRef 未由本进程 approval 通道 mint（伪造 ref 或跨进程/重启后 issued 表丢失）' }
    }
    if (found.gateId !== gateId) return { valid: false, reason: `approvalRef 属于 gate ${found.gateId}（≠ ${String(gateId)}）` }
    if (nodeId !== undefined && found.nodeId !== undefined && found.nodeId !== nodeId) {
      return { valid: false, reason: `approvalRef 属于节点 ${found.nodeId}（≠ ${String(nodeId)}）` }
    }
    if (typeof decision === 'string' && found.decision !== decision) {
      return { valid: false, reason: `approvalRef 记录的决策是 ${found.decision}（≠ ${decision}）` }
    }
    return { valid: true, source: found.source, decision: found.decision }
  }

  return {
    kind: 'approval-port',
    available,
    request,
    verifyRef,
    issuedCount: () => issued.size,
  }
}
