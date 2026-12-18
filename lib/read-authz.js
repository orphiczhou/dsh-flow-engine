// URE P0 / T-U22（P-5）：读授权（list/status 归属过滤）· 插件侧纯函数库。
// 任务书：docs/19 §4.1 T-U22；需求 U-R17 / docs/16 §4.6；口径：docs/18 §6（读授权按 run 归属过滤）。
// 纯函数约定：零 I/O、不 import 宿主/内核模块、全部函数永不抛（返回结构化结果）。journal 事件名由调用方显式
// 传入（spawnedEvent / settledEvent / settled fallback）；文件内保留缺省兜底字面量 'node/spawned' /
// 'node/settled'（仅兜底，不承担漂移防护——漂移由内核 test/ure-tu22-adapter-read-authz.test.js 的哨兵用例锁住）。

const DAG_FACE = 'dag'
const NODE_SPAWNED_EVENT = 'node/spawned'

/**
 * 从目标 run 的账本条目中提取归属信息。
 * 节点会话集合（nodeSessionIds）来自两类事件：`node/spawned`（真实 spawn 留痕，payload.sessionId）
 * 与 `node/settled`（结算留痕，payload.sessionId；fake/adopt 路径可能只落此键）——两者都非空字符串、去重。
 * @param {{ createdPayload?: object|null, entries?: Array<{event?: string, type?: string, payload?: object}|null>|null, spawnedEvent?: string, settledEvent?: string }} journal
 *   - createdPayload：run/created.payload（engineFace / initiatorSessionId / parentRunId / path）；
 *   - entries：目标 run 全量账本条目（读取节点会话集合）；
 *   - spawnedEvent / settledEvent：事件名（调用方传字面量，防写死；缺省 'node/spawned' / 'node/settled'）。
 * @returns {{ engineFace: string|null, initiatorSessionId: string|null, parentRunId: string|null, path: string|null, nodeSessionIds: Array<string> }}
 */
export function ownershipOf(journal) {
  const created = journal?.createdPayload ?? null
  const entries = Array.isArray(journal?.entries) ? journal.entries : []
  const spawned = typeof journal?.spawnedEvent === 'string' ? journal.spawnedEvent : NODE_SPAWNED_EVENT
  const settled = typeof journal?.settledEvent === 'string' ? journal.settledEvent : 'node/settled'
  const nodeSessionIds = []
  for (const entry of entries) {
    if (entry === null || entry === undefined) continue
    const kind = typeof entry.event === 'string' ? entry.event : typeof entry.type === 'string' ? entry.type : null
    if (kind !== spawned && kind !== settled) continue
    const sessionId = entry.payload?.sessionId
    if (typeof sessionId === 'string' && sessionId.length > 0 && !nodeSessionIds.includes(sessionId)) {
      nodeSessionIds.push(sessionId)
    }
  }
  return {
    engineFace: typeof created?.engineFace === 'string' ? created.engineFace : null,
    initiatorSessionId: typeof created?.initiatorSessionId === 'string' ? created.initiatorSessionId : null,
    parentRunId: typeof created?.parentRunId === 'string' ? created.parentRunId : null,
    path: typeof created?.path === 'string' ? created.path : null,
    nodeSessionIds,
  }
}

/**
 * 读授权判定（docs/18 §6 短路序）。链 = [调用方自身, ...祖先会话]（chain[0] = 调用方）。
 * 规则 5 的祖先 run 归属由调用方以 ancestorOwnerships 数组给入（最近优先、已归一）。
 * @param {{ engineFace?: string|null, initiatorSessionId?: string|null, nodeSessionIds?: Array<string>, parentRunId?: string|null }} target
 * @param {{ sessionId?: string|null, chain?: Array<string>|null, ancestorOwnerships?: Array<{runId?: string|null, engineFace?: string|null, initiatorSessionId?: string|null, nodeSessionIds?: Array<string>}>, skipAncestors?: boolean }} caller
 * @returns {{ allowed: boolean, reason: string, via?: string }}
 */
export function canReadRun(input) {
  try {
    const { target, caller } = input ?? {}
    const engineFace = target?.engineFace ?? null
    if (engineFace !== DAG_FACE) return { allowed: true, reason: 'not-dag-face' }
    const sessionId = typeof caller?.sessionId === 'string' && caller.sessionId.length > 0 ? caller.sessionId : null
    const rawChain = Array.isArray(caller?.chain) ? caller.chain : null
    const chain = sessionId === null ? [] : (rawChain ?? [sessionId])
    if (sessionId === null && chain.length === 0) return { allowed: true, reason: 'no-caller-identity' }

    // 规则 3：链上任一环 = 目标 initiator（initiator 是链上会话的常见形态：直接发起 or 节点会话升格）
    const initiator = target?.initiatorSessionId ?? null
    if (initiator !== null && chain.includes(initiator)) {
      return { allowed: true, reason: 'initiator', via: initiator === sessionId ? 'self' : 'lineage' }
    }
    // 规则 4：链上任一环 ∈ 目标节点会话集合
    const nodeSessionIds = Array.isArray(target?.nodeSessionIds) ? target.nodeSessionIds : []
    for (const link of chain) {
      if (nodeSessionIds.includes(link)) {
        return { allowed: true, reason: 'node-session', via: link }
      }
    }
    // 规则 5：沿 parentRunId 链的祖先 run 归属（最近优先）
    if (!caller?.skipAncestors && Array.isArray(caller?.ancestorOwnerships)) {
      for (const ancestor of caller.ancestorOwnerships) {
        if (ancestor?.engineFace !== DAG_FACE) continue
        const ancestorInitiator = ancestor.initiatorSessionId ?? null
        if (ancestorInitiator !== null && chain.includes(ancestorInitiator)) {
          return { allowed: true, reason: 'ancestor', via: String(ancestor.runId) }
        }
        const ancestorNodes = Array.isArray(ancestor.nodeSessionIds) ? ancestor.nodeSessionIds : []
        for (const link of chain) {
          if (ancestorNodes.includes(link)) {
            return { allowed: true, reason: 'ancestor', via: String(ancestor.runId) }
          }
        }
      }
    }
    return { allowed: false, reason: 'not-in-scope' }
  } catch {
    // 永不抛：结构异常按最保守处理（不归属 → 拒）
    return { allowed: false, reason: 'not-in-scope' }
  }
}

/**
 * 拒绝错误的 details 载荷（E_PATH_ESCAPE 专属，不新增错误码）。
 * @param {{ runId: string, target?: { path?: string|null, reason?: string }|null, reason?: string }} input
 * @returns {{ attemptedRun: string, allowedPrefix: string, reason: string }}
 */
export function readDeniedDetails({ runId, target, reason }) {
  const path = typeof target?.path === 'string' ? target.path : '/'
  const finalReason = typeof reason === 'string' ? reason : 'not-in-scope'
  return {
    attemptedRun: String(runId),
    allowedPrefix: path.length > 0 ? path : '/',
    reason: finalReason,
  }
}

// ---------------------------------------------------------------------------
// T-U22b（裁决 D6=B）：flow_resume 返回体对非归属方脱敏。
// 白名单逐键；未知键默认丢弃；永不抛（畸形入参返回最小脱敏体）。纯函数、零 I/O。
// ---------------------------------------------------------------------------

export const REDACTED_NOTE = '内容已按归属隐藏（read-authz）'
const GATE_METADATA_KEYS = ['gateId', 'nodeId', 'status', 'decision', 'decisionSource', 'expired']

function presentString(value) {
  return typeof value === 'string' && value.length > 0 ? value : null
}

function minimalRedacted(runId, status, reason) {
  return {
    runId,
    status,
    ok: status === 'succeeded',
    redacted: true,
    readAuthz: { reason, note: REDACTED_NOTE },
  }
}

/**
 * 非归属方看到的 flow_resume 返回体（白名单脱敏）。
 * @param {object|null} value 完整返回体（runSnapshotForModel + queued + storageRoot + integrity + anchor）
 * @param {{ reason?: string }|null} meta reason 来自 authorizeRunRead 拒绝对象（缺省 'unknown'）
 * @returns {object} 全新对象：runId/status/ok/redacted/readAuthz/nodes/gates/error/alreadyCompleted/queuedAt/queuedMs
 */
export function redactRunResult(value, meta) {
  let runId = '?'
  let status = 'unknown'
  let reason = 'unknown'
  try {
    const source = value !== null && typeof value === 'object' && !Array.isArray(value) ? value : {}
    runId = source.runId === undefined || source.runId === null ? '?' : String(source.runId)
    status = presentString(source.status) ?? 'unknown'
    reason = presentString(meta?.reason) ?? 'unknown'

    const result = {
      runId,
      status,
      ok: status === 'succeeded',
      redacted: true,
      readAuthz: { reason, note: REDACTED_NOTE },
    }

    if (Array.isArray(source.nodes)) {
      result.nodes = source.nodes.map((node) => ({
        id: presentString(node?.id) ?? presentString(node?.nodeId) ?? '?',
        status: presentString(node?.status) ?? 'unknown',
      }))
    }

    if (Array.isArray(source.gates) && source.gates.length > 0) {
      const gates = []
      for (const gate of source.gates) {
        if (gate === null || typeof gate !== 'object' || Array.isArray(gate)) continue
        const view = {}
        for (const key of GATE_METADATA_KEYS) {
          if (Object.prototype.hasOwnProperty.call(gate, key)) view[key] = gate[key] ?? null
        }
        if (view.status === undefined) view.status = 'unknown'
        gates.push(view)
      }
      if (gates.length > 0) result.gates = gates
    }

    const errorCode = presentString(source.error?.code)
    if (errorCode !== null) result.error = { code: errorCode }

    if (source.alreadyCompleted === true) result.alreadyCompleted = true

    if (Object.prototype.hasOwnProperty.call(source, 'queuedAt')
      && (source.queuedAt === null || Number.isFinite(source.queuedAt))) {
      result.queuedAt = source.queuedAt
    }
    if (Object.prototype.hasOwnProperty.call(source, 'queuedMs')
      && (source.queuedMs === null || Number.isFinite(source.queuedMs))) {
      result.queuedMs = source.queuedMs
    }

    return result
  } catch {
    return minimalRedacted(runId, status, reason)
  }
}
