/**
 * M1.1（D19）插件人工决策 UI 通道 —— Host 半边（docs/11 §15 M1.1-1）。
 *
 * 依据：用户 2026-11-12 CR 裁决 D19（docs/08 §0 D19、docs/04 ADR-014 注、docs/10 FR-14）；
 *       design：evidence/m1/M1.1/00-DESIGN.md（§2 架构决策 / §3 冻结契约）；
 *       安全评审：evidence/m1/M1.1/01-SECURITY-REVIEW.md。
 *
 * 职责（**不写 journal、不调用引擎**——只 resolve 一个 live run 正在等待的裁决 promise）：
 *
 *  1) `createHumanUiPort`：pending-gates 内存表（gateId → {runId,nodeId,prompt,choices,deadline,resolve}）；
 *     - `request()` 返回 pending promise；人类在面板 decide → resolve 为引擎规范 outcome
 *       `{kind:'decision', decision, source:'human', ref:'pui:…', approvalChannel:'plugin-ui'}`；
 *     - deadline 到期 → resolve `{kind:'timeout'}`（引擎按 onTimeout 结算，decision_source=timeout）；
 *     - `exec.signal` abort / 插件卸载 → 清理条目（引擎 abort 收尾，不写决定）；
 *     - 决策一次性：首个决策赢；重放返回 `E_GATE_ALREADY_DECIDED`（journal 只可能落一条）。
 *  2) `createUiAuth`：面板令牌 —— 无 Cookie 一次性令牌（身份 = 宿主签名 Cookie `requestRejection`；
 *     令牌只随 GET /flow-panel/gates 下发到页面 JS 内存，绑定当前待办 gateId，一次性/防重放/防跨 gate）+ 指纹（审计用）。
 *  3) `createChannelApprovalPort`：**第二通道**语义 —— 宿主 approval 可用且策略非 never 时优先宿主通道
 *     （M1 行为不变）；宿主不可用 / 策略 never / 宿主 policy_auto 自动拒绝 → 落插件 UI 通道；
 *     两条通道都不可用 → `E_APPROVAL_UNAVAILABLE` fail-closed（**绝不**降级为调用方自批，HB-5 不变）。
 *
 * 诚实边界（必须与文档一致，不得写成"只有真人能批"）：本通道证明的是「持有该浏览器会话凭据的本地
 * 客户端点了按钮」；在模型拥有任意本地 HTTP/文件/进程能力的威胁模型下，这不是密码学意义的 human-only
 * 证明（与 GUI 自动化同级）。它阻断的是：模型工具面没有 decide 工具、裸 POST 被拒、ref 不可伪造、
 * 重放/一次性校验 —— 见 01-SECURITY-REVIEW.md §4。
 *
 * 跨重启待办持久化 = M2 二期（D19/§15 明确不承诺）：pending 表是内存态，重启后丢失（如实降级）。
 */

import { createHash, randomBytes, randomUUID, timingSafeEqual } from 'node:crypto'

import { approvalUnavailable } from './approval-port.js'

/** 面板路由前缀（与 index.js 的 PANEL_ROUTE_PREFIX 同口径；此处避免循环 import 只用于审计文案）。 */
export const HUMAN_UI_COOKIE = 'flow_pui_sid'
export const HUMAN_UI_CSRF_HEADER = 'x-flow-pui-csrf'
export const HUMAN_UI_GATE_ID_RE = /^G-[A-Za-z0-9._-]{1,200}$/
export const HUMAN_UI_BODY_MAX_BYTES = 64 * 1024
export const HUMAN_UI_TOKEN_TTL_MS = 120_000
export const HUMAN_UI_TOKEN_MAX = 64
export const HUMAN_UI_PENDING_MAX = 32
export const HUMAN_UI_RECENT_MAX = 64
export const HUMAN_UI_DECISIONS = Object.freeze(['approve', 'reject', 'amend'])

function isPlainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function nonEmptyString(value) {
  return typeof value === 'string' && value.trim() !== '' ? value.trim() : null
}

/** 定长 hex 前缀指纹（审计用；不可逆，不泄漏 token 原文）。 */
function hexPrefix8(text) {
  return createHash('sha256').update(String(text), 'utf8').digest('hex').slice(0, 8)
}

/** 常时比较（长度不同直接 false；不同长度不泄长度差分信息量可忽略）。 */
function safeEqual(left, right) {
  const a = Buffer.from(String(left ?? ''), 'utf8')
  const b = Buffer.from(String(right ?? ''), 'utf8')
  if (a.length === 0 || a.length !== b.length) return false
  try {
    return timingSafeEqual(a, b)
  } catch {
    return false
  }
}

// =================================================================== pending-gates 表

/**
 * 创建插件人工决策端口（Host 侧内存 pending 表）。
 *
 * @param {{ config?: any, log?: (message: string) => void, now?: () => number }} [options]
 */
export function createHumanUiPort({ config, log = () => {}, now = () => Date.now() } = {}) {
  const enabled = config === undefined || config === null || config.humanUiEnabled !== false
  /** @type {Map<string, any>} gateId → 待决条目 */
  const pending = new Map()
  /** @type {Map<string, any>} gateId → 最近已决/已过期条目（仅用于幂等重放响应与审计；有界） */
  const recent = new Map()
  const counters = { opened: 0, decided: 0, expired: 0, cancelled: 0, forwarded: 0 }
  let routeReady = false

  function ready() {
    return enabled === true && routeReady === true
  }

  function setRouteReady(value) {
    routeReady = value === true
    log(`human-ui: 面板决策路由${routeReady ? '已就绪' : '未就绪'}（channel=${ready() ? 'plugin-ui' : 'host-only/degraded'}）`)
    return routeReady
  }

  /** 公开条目（只读投影；**不含** resolve/signal 等内部字段）。 */
  function publicView(entry) {
    const remainingMs = Number.isFinite(entry.expiresAt) ? Math.max(0, entry.expiresAt - now()) : 0
    return {
      gateId: entry.gateId,
      runId: entry.runId,
      flowId: entry.flowId,
      flowTitle: entry.flowTitle,
      nodeId: entry.nodeId,
      attempt: entry.attempt,
      prompt: entry.prompt,
      choices: [...entry.choices],
      amendVarWhitelist: [...entry.amendVarWhitelist],
      openedAt: entry.openedAt,
      expiresAt: entry.expiresAt,
      timeoutMs: entry.timeoutMs,
      remainingMs,
      status: entry.status,
      nonce: entry.nonce,
      timeoutHint: {
        onTimeout: entry.onTimeout,
        onRejectTo: entry.onRejectTo,
        sideEffects: entry.sideEffects,
        effectiveTier: entry.effectiveTier,
      },
    }
  }

  function list() {
    return [...pending.values()]
      .filter((entry) => entry.status === 'pending')
      .sort((left, right) => (left.openedAt ?? 0) - (right.openedAt ?? 0) || String(left.gateId).localeCompare(String(right.gateId)))
      .map(publicView)
  }

  function remember(entry) {
    recent.set(entry.gateId, entry)
    while (recent.size > HUMAN_UI_RECENT_MAX) {
      const oldest = recent.keys().next()
      if (oldest.done === true) break
      recent.delete(oldest.value)
    }
  }

  /** 条目收尾（清 timer / abort 监听；幂等）。 */
  function cleanupEntry(entry) {
    if (entry.timer !== null) {
      try {
        clearTimeout(entry.timer)
      } catch {
        /* 已清理 */
      }
      entry.timer = null
    }
    if (entry.signal !== null && typeof entry.signal.removeEventListener === 'function' && typeof entry.onAbort === 'function') {
      try {
        entry.signal.removeEventListener('abort', entry.onAbort)
      } catch {
        /* 已移除 */
      }
    }
    entry.onAbort = null
  }

  function forgetPending(gateId) {
    pending.delete(gateId)
  }

  function settleExpired(entry) {
    if (entry.status !== 'pending') return false
    entry.status = 'expired'
    entry.decidedAt = now()
    cleanupEntry(entry)
    forgetPending(entry.gateId)
    remember(entry)
    counters.expired += 1
    log(`human-ui: gate=${entry.gateId} 超时未决 → outcome=timeout（引擎按 onTimeout 结算）`)
    entry.resolve({ kind: 'timeout' })
    return true
  }

  /**
   * 引擎侧 `approvalPort.request` 契约（同一工具调用内 await；返回引擎规范 outcome）。
   * @param {any} request 引擎 ApprovalRequest（含 M1.1 additive 字段）
   * @returns {Promise<any>}
   */
  function request(request) {
    if (!isPlainObject(request) || nonEmptyString(request.gateId) === null) {
      return Promise.reject(approvalUnavailable('human-ui request 形状非法（缺少 gateId）', { received: typeof request }))
    }
    if (!ready()) {
      return Promise.reject(
        approvalUnavailable('插件人工决策 UI 通道未就绪（humanUiEnabled=false 或面板路由未注册）→ fail-closed', {
          gateId: request.gateId,
        }),
      )
    }
    const gateId = /** @type {string} */ (request.gateId)
    if (pending.has(gateId)) {
      // 单 open gate 不变式下不应发生；重复注册 = 复用既有等待（幂等，不建第二个 promise）
      log(`human-ui: gate=${gateId} 重复 request → 复用既有 pending 条目`)
      counters.forwarded += 1
      return pending.get(gateId).promise
    }
    if (pending.size >= HUMAN_UI_PENDING_MAX) {
      return Promise.reject(
        approvalUnavailable(`插件人工决策 UI 待办已满（${HUMAN_UI_PENDING_MAX}）→ fail-closed（不丢事件、不静默排队）`, { gateId }),
      )
    }
    const openedAt = Number.isFinite(request.openedAt) ? request.openedAt : now()
    const timeoutMs = Number.isFinite(request.timeoutMs) && request.timeoutMs > 0 ? request.timeoutMs : 24 * 60 * 60 * 1000
    const expiresAt = Number.isFinite(request.expiresAt) ? request.expiresAt : openedAt + timeoutMs
    /** @type {any} */
    const entry = {
      gateId,
      runId: typeof request.runId === 'string' ? request.runId : null,
      flowId: typeof request.flowId === 'string' ? request.flowId : null,
      flowTitle: typeof request.flowTitle === 'string' ? request.flowTitle : null,
      nodeId: typeof request.nodeId === 'string' ? request.nodeId : null,
      attempt: Number.isInteger(request.attempt) && request.attempt > 0 ? request.attempt : 1,
      prompt: typeof request.prompt === 'string' ? request.prompt : '',
      choices: Array.isArray(request.choices) && request.choices.length > 0 ? [...request.choices] : [...HUMAN_UI_DECISIONS],
      amendVarWhitelist: Array.isArray(request.amendVarWhitelist)
        ? request.amendVarWhitelist.filter((name) => typeof name === 'string' && name.trim() !== '')
        : [],
      timeoutMs,
      openedAt,
      expiresAt,
      onTimeout: typeof request.onTimeout === 'string' ? request.onTimeout : null,
      onRejectTo: typeof request.onRejectTo === 'string' ? request.onRejectTo : null,
      sideEffects: request.sideEffects === true,
      effectiveTier: typeof request.effectiveTier === 'string' ? request.effectiveTier : 'safe',
      nonce: randomBytes(16).toString('hex'),
      status: 'pending',
      createdAt: now(),
      decidedAt: null,
      decision: null,
      resolve: null,
      promise: null,
      timer: null,
      signal: request.signal ?? null,
      onAbort: null,
    }
    entry.promise = new Promise((resolve) => {
      entry.resolve = resolve
    })
    // 防未消费时 unhandledRejection（引擎总会消费；防御性挂空 catch 不影响正常 await）
    entry.promise.catch(() => {})
    pending.set(gateId, entry)
    counters.opened += 1
    const remainingMs = Math.max(0, expiresAt - now())
    if (typeof setTimeout === 'function') {
      entry.timer = setTimeout(() => settleExpired(entry), remainingMs)
      if (entry.timer !== null && typeof entry.timer.unref === 'function') entry.timer.unref()
    }
    if (entry.signal !== null && typeof entry.signal.addEventListener === 'function') {
      if (entry.signal.aborted === true) {
        entry.status = 'cancelled'
        cleanupEntry(entry)
        forgetPending(gateId)
        counters.cancelled += 1
      } else {
        entry.onAbort = () => {
          if (entry.status !== 'pending') return
          entry.status = 'cancelled'
          cleanupEntry(entry)
          forgetPending(gateId)
          counters.cancelled += 1
          log(`human-ui: gate=${gateId} run 取消/中断 → 待办撤回（不写决定）`)
        }
        entry.signal.addEventListener('abort', entry.onAbort, { once: true })
      }
    }
    log(
      `human-ui: gate=${gateId} 已登记待办（run=${entry.runId ?? '?'} node=${entry.nodeId ?? '?'} expiresIn=${remainingMs}ms）`,
    )
    return entry.promise
  }

  /**
   * 人类决策（**唯一**入口 = 面板 POST decide 路由；模型工具面无此入口）。
   * @param {{ gateId: string, decision: string, rationale?: string, amendVars?: any, nonce: string, tokenFingerprint?: string }} input
   * @returns {{ ok: true, gateId: string, decision: string, decidedAt: number, ref: string } | { ok: false, code: string, message: string, details?: any }}
   */
  function decide(input) {
    const gateId = nonEmptyString(input?.gateId)
    if (gateId === null) return { ok: false, code: 'E_GATE_NOT_FOUND', message: 'gateId 为空' }
    const entry = pending.get(gateId)
    if (entry === undefined) {
      const prior = recent.get(gateId)
      if (prior !== undefined && prior.status === 'decided') {
        return {
          ok: false,
          code: 'E_GATE_ALREADY_DECIDED',
          message: `gate ${gateId} 已被裁决（${prior.decision}）：重复提交被忽略（幂等，首个决策赢）`,
          details: { decision: prior.decision, decidedAt: prior.decidedAt },
        }
      }
      if (prior !== undefined && prior.status === 'expired') {
        return { ok: false, code: 'E_GATE_EXPIRED', message: `gate ${gateId} 已超时，拒绝迟到决策` }
      }
      return { ok: false, code: 'E_GATE_NOT_FOUND', message: `没有待决 gate：${gateId}（未登记/已撤回）` }
    }
    if (entry.status !== 'pending') {
      return { ok: false, code: 'E_GATE_NOT_PENDING', message: `gate ${gateId} 当前状态=${entry.status}，不可决策` }
    }
    const decision = nonEmptyString(input?.decision)
    if (decision === null || !HUMAN_UI_DECISIONS.includes(decision) || !entry.choices.includes(decision)) {
      return {
        ok: false,
        code: 'E_GATE_INVALID_DECISION',
        message: `decision 必须是该 gate choices 之一：${entry.choices.join('|')}（实际 ${JSON.stringify(input?.decision ?? null)}）`,
        details: { choices: [...entry.choices] },
      }
    }
    const nonce = nonEmptyString(input?.nonce)
    if (nonce === null || safeEqual(nonce, entry.nonce) !== true) {
      return { ok: false, code: 'E_GATE_NONCE_MISMATCH', message: '一次性 nonce 不匹配（防重放/防跨 gate 提交）' }
    }
    if (now() >= entry.expiresAt) {
      settleExpired(entry)
      return { ok: false, code: 'E_GATE_EXPIRED', message: `gate ${gateId} 已超时（expiresAt=${entry.expiresAt}），拒绝迟到决策` }
    }
    // amend 白名单预校验（给人类快速反馈；引擎 validateAmendVars 仍是唯一权威，不因此放宽）
    const amendVars = input?.amendVars
    if (decision === 'amend') {
      if (!isPlainObject(amendVars)) {
        return { ok: false, code: 'E_GATE_AMEND_DENIED', message: 'decision=amend 必须提供 amendVars 对象' }
      }
      const denied = Object.keys(amendVars).filter((name) => !entry.amendVarWhitelist.includes(name))
      if (denied.length > 0) {
        return {
          ok: false,
          code: 'E_GATE_AMEND_DENIED',
          message: `amendVars 键不在 amendVarWhitelist 内：${denied.join(', ')}（允许：${entry.amendVarWhitelist.join(', ') || '<空>'}）`,
          details: { denied, allowed: [...entry.amendVarWhitelist] },
        }
      }
    } else if (amendVars !== undefined && amendVars !== null) {
      return { ok: false, code: 'E_GATE_AMEND_DENIED', message: 'amendVars 只在 decision="amend" 时允许' }
    }
    const rationale = typeof input?.rationale === 'string' && input.rationale.trim() !== '' ? input.rationale.trim().slice(0, 2000) : null
    const fingerprint =
      typeof input?.tokenFingerprint === 'string' && /^[0-9a-f]{8}$/.test(input.tokenFingerprint) ? input.tokenFingerprint : 'anon'
    const ref = `pui:${gateId}:${fingerprint}:${randomUUID().slice(0, 8)}`
    const at = now()
    entry.status = 'decided'
    entry.decision = decision
    entry.decidedAt = at
    entry.approvalRef = ref
    cleanupEntry(entry)
    forgetPending(gateId)
    remember(entry)
    counters.decided += 1
    log(`human-ui: gate=${entry.gateId} decision=${decision}（插件 UI 人工通道 ref=${ref}）`)
    entry.resolve({
      kind: 'decision',
      decision,
      source: 'human',
      ref,
      approvalChannel: 'plugin-ui',
      ...(rationale !== null ? { rationale } : {}),
      ...(decision === 'amend' && isPlainObject(amendVars) ? { amendVars: { ...amendVars } } : {}),
    })
    return { ok: true, gateId: entry.gateId, decision, decidedAt: at, ref }
  }

  /** 插件卸载：pending 全部按 timeout 收尾（等待方不悬挂；引擎在卸载时由宿主 abort 收尾）。 */
  function dispose(reason = 'plugin-dispose') {
    const ids = [...pending.keys()]
    for (const gateId of ids) {
      const entry = pending.get(gateId)
      if (entry === undefined || entry.status !== 'pending') continue
      entry.status = 'cancelled'
      cleanupEntry(entry)
      forgetPending(gateId)
      counters.cancelled += 1
      log(`human-ui: gate=${gateId} 插件卸载（${reason}）→ outcome=timeout（不写决定）`)
      entry.resolve({ kind: 'timeout' })
    }
    return ids.length
  }

  return {
    kind: 'human-ui-port',
    enabled,
    ready,
    setRouteReady,
    request,
    list,
    decide,
    dispose,
    stats: () => ({ ...counters, pending: pending.size, recent: recent.size }),
  }
}

// =================================================================== 一次性令牌（无 Cookie）

/**
 * 创建面板令牌管理（面板 GET /gates 下发一次性令牌；POST decide 校验）。
 *
 * **M1.1-fix3（2026-11-13 真机）**：身份 = 宿主签名 Cookie（`ctx.connection.requestRejection`，唯一模型
 * 不可伪造的凭据，壳独占注入的 HMAC Cookie）。本层**不再假设 Cookie 可往返**（桌面壳 `protocol.handle('dsh-app')`
 * 的 `forwardWebRequest` 主动删除 Origin/Sec-Fetch-Site/Host/Cookie 头，且 `set-cookie` 在
 * `WITHHELD_RESPONSE_HEADERS` → 渲染层永远拿不到 Set-Cookie），改用**无 Cookie 的一次性令牌**做
 * 防重放/防跨 gate/防跨站：
 *   - `issueToken(gateIds)`：随机 32 字节 hex，绑定当前待办 gateId 列表（空列表可发，但绑定空集 → 不能用于
 *     任何当前 gate 的 decide）；
 *   - `authorizeDecide({req, gateId})`：① hostGate 先过（401/403/503 原样 fail-closed）→ ② 读 `x-flow-pui-csrf`
 *     头 → 令牌存在/未过期/未使用/绑定该 gateId（或 '*'）→ 通过并标记 used（一次性）；
 *   - 指纹 = 令牌前 8 hex（审计用）。
 *
 * 残余 = 模型取得宿主 owner 级凭据（启动 token / 凭据库签名密钥 / GUI 自动化）→ 属宿主信任边界
 * （与盗用 GUI 会话同级），见 evidence/m1/M1.1/07-PANEL-TOKEN-FIX.md。
 *
 * @param {{ config?: any, log?: (message: string) => void, now?: () => number, ttlMs?: number, hostAuth?: { available?: () => boolean, reject?: (req: any) => number | undefined } }} [options]
 */
export function createUiAuth({ config, log = () => {}, now = () => Date.now(), ttlMs = HUMAN_UI_TOKEN_TTL_MS, hostAuth = null } = {}) {
  /** @type {Map<string, { gateIds: string[]|'*', issuedAt: number, used: boolean }>} */
  const tokens = new Map()
  const counters = { issued: 0, pruned: 0, hostRejected: 0, used: 0, expired: 0, invalid: 0, mismatched: 0 }

  function hostAuthAvailable() {
    try {
      return hostAuth !== null && hostAuth !== undefined && typeof hostAuth.available === 'function' && hostAuth.available() === true
    } catch {
      return false
    }
  }

  /**
   * 宿主浏览器会话闸门（M1.1-fix）：返回 undefined=通过；数字=拒绝状态码（401 未认证/403 不受信/503 服务不可用）。
   * 不可用/异常 → fail-closed（503）。
   */
  function hostGate(req) {
    if (hostAuth === null || hostAuth === undefined || typeof hostAuth.reject !== 'function') {
      return {
        ok: false,
        status: 503,
        reason: 'E_PUI_HOST_AUTH_UNAVAILABLE',
        message: '宿主浏览器会话鉴权服务不可用（connection.requestRejection）→ 插件 UI 通道 fail-closed',
      }
    }
    let rejection
    try {
      rejection = hostAuth.reject(req)
    } catch {
      rejection = 401
    }
    if (rejection === undefined || rejection === null) return { ok: true }
    counters.hostRejected += 1
    const status = rejection === 403 ? 403 : rejection === 503 ? 503 : 401
    return {
      ok: false,
      status,
      reason: status === 403 ? 'E_FORBIDDEN' : status === 503 ? 'E_PUI_HOST_AUTH_UNAVAILABLE' : 'E_PUI_HOST_UNAUTHENTICATED',
      message:
        status === 403
          ? '宿主 Host/Origin 栅栏拒绝（请求不是本监听器的同源浏览器）'
          : status === 503
            ? '宿主浏览器会话鉴权服务不可用 → 通道 fail-closed'
            : '未通过宿主浏览器会话鉴权（decide 只接受已认证浏览器页；模型裸 HTTP 自建会话不再被接受）',
    }
  }

  /** 惰性清理：删除已过期/已使用的令牌；超上限按 issuedAt 淘汰最旧。 */
  function prune() {
    for (const [token, entry] of tokens) {
      if (entry.used === true || now() - entry.issuedAt > ttlMs) tokens.delete(token)
    }
    if (tokens.size < HUMAN_UI_TOKEN_MAX) return
    const ordered = [...tokens.entries()].sort((left, right) => left[1].issuedAt - right[1].issuedAt)
    while (tokens.size >= HUMAN_UI_TOKEN_MAX && ordered.length > 0) {
      const victim = ordered.shift()
      if (victim !== undefined) {
        tokens.delete(victim[0])
        counters.pruned += 1
      }
    }
  }

  /**
   * 签发一次性令牌（仅 GET /gates 调用；无 Cookie，桌面壳 set-cookie 屏蔽下仍可往返）。
   * 绑定当前待办 gateId 列表：空列表可发，但绑定空集 → 不能用于任何当前 gate 的 decide。
   * @param {string[]} gateIds
   * @returns {string} 32 字节 hex 令牌
   */
  function issueToken(gateIds) {
    prune()
    const token = randomBytes(32).toString('hex')
    const bound = Array.isArray(gateIds)
      ? gateIds.filter((id) => typeof id === 'string' && id !== '')
      : gateIds === '*'
        ? '*'
        : []
    tokens.set(token, { gateIds: bound, issuedAt: now(), used: false })
    counters.issued += 1
    return token
  }

  /**
   * POST decide 授权：① 宿主浏览器会话鉴权 → ② 无 Cookie 一次性令牌校验（存在/未过期/未使用/绑定该 gateId）。
   * 通过即标记 used（一次性）；任一不满足 → 具名错误（E_PUI_UNAUTHORIZED / E_PUI_TOKEN_INVALID / E_PUI_TOKEN_GATE_MISMATCH）。
   * @param {{ req: any, gateId: string }} input
   * @returns {{ ok: true, token: string, fingerprint: string } | { ok: false, status: number, reason: string, message: string }}
   */
  function authorizeDecide({ req, gateId }) {
    const gate = hostGate(req)
    if (gate.ok !== true) {
      log(`human-ui: decide 拒绝（${gate.reason}）`)
      return gate
    }
    const provided = headerValue(req, HUMAN_UI_CSRF_HEADER)
    if (provided === undefined || provided === '') {
      return { ok: false, status: 401, reason: 'E_PUI_UNAUTHORIZED', message: '缺少一次性令牌（x-flow-pui-csrf 头缺失；decide 只接受持有面板令牌的浏览器）' }
    }
    const entry = tokens.get(provided)
    if (entry === undefined) {
      counters.invalid += 1
      return { ok: false, status: 403, reason: 'E_PUI_TOKEN_INVALID', message: '令牌不存在/已过期/已使用（一次性）' }
    }
    if (entry.used === true) {
      counters.invalid += 1
      return { ok: false, status: 403, reason: 'E_PUI_TOKEN_INVALID', message: '令牌已使用（一次性，防重放）' }
    }
    if (now() - entry.issuedAt > ttlMs) {
      tokens.delete(provided)
      counters.expired += 1
      return { ok: false, status: 403, reason: 'E_PUI_TOKEN_INVALID', message: '令牌已过期' }
    }
    const matches = entry.gateIds === '*' || entry.gateIds.includes(gateId)
    if (matches !== true) {
      counters.mismatched += 1
      return { ok: false, status: 403, reason: 'E_PUI_TOKEN_GATE_MISMATCH', message: `令牌绑定其他 gate（不能用于 ${gateId}）` }
    }
    entry.used = true
    counters.used += 1
    return { ok: true, token: provided, fingerprint: provided.slice(0, 8) }
  }

  /** 令牌前 8 hex 指纹（审计用；不泄漏令牌原文）。 */
  function fingerprintOf(value) {
    const text = typeof value === 'string' ? value : value?.fingerprint ?? value?.token ?? ''
    const str = String(text ?? '')
    return /^[0-9a-f]{8}/i.test(str) ? str.slice(0, 8) : hexPrefix8(str)
  }

  return {
    kind: 'ui-auth',
    hostGate,
    issueToken,
    authorizeDecide,
    hostAuthAvailable,
    fingerprint: fingerprintOf,
    counts: () => ({ ...counters, tokens: tokens.size }),
    _reset: () => tokens.clear(),
  }
}

/** 大小写无关请求头读取（兼容裸 headers 对象与 Node getHeader）。 */
function headerValue(req, name) {
  try {
    const headers = req?.headers
    if (headers && typeof headers === 'object') {
      const direct = headers[name] ?? headers[String(name).toLowerCase()]
      if (Array.isArray(direct)) return direct.length > 0 ? String(direct[0]) : undefined
      if (direct !== undefined && direct !== null) return String(direct)
    }
    if (typeof req?.getHeader === 'function') {
      const viaNode = req.getHeader(name)
      return viaNode === undefined || viaNode === null ? undefined : String(viaNode)
    }
  } catch {
    /* 头读取失败按缺失处理 */
  }
  return undefined
}

// =================================================================== 通道组合（第二通道语义）

/**
 * 通道组合：宿主 approval 优先（M1 行为不变），插件 UI 作为第二通道（D19）。
 *
 * 选择规则（evidence/m1/M1.1/00-DESIGN.md §2.2）：
 *  - 两条通道都不可用 → `E_APPROVAL_UNAVAILABLE`（fail-closed，**不降级自批**）；
 *  - 宿主策略明确 `never`（delegated/子会话，宿主会自动拒绝）→ 直接插件 UI 通道；
 *  - 宿主通道抛错 / 返回 `policy_auto` 自动拒绝 → 有 UI 通道则落 UI（第二通道的本意）；
 *  - 其余（宿主策略 ask/full/未知）→ 宿主优先（R-m1-05c 真机路径不回归）。
 *
 * `verifyRef` **只转发宿主端口**：`pui:*` ref 不进入宿主 issued 表 → 模型用 pui ref 调
 * `flow_resume{gate}` 必被拒（HB-5 不变；插件 UI 决策不经过 resume 通道）。
 *
 * @param {{ hostPort?: any, uiPort: any, getHostApprovalService?: () => any, log?: (message: string) => void }} options
 */
export function createChannelApprovalPort({ hostPort = null, uiPort, getHostApprovalService, log = () => {} } = {}) {
  function hostAvailable() {
    try {
      return hostPort !== null && hostPort !== undefined && typeof hostPort.available === 'function' && hostPort.available() === true
    } catch {
      return false
    }
  }

  function uiReady() {
    try {
      return typeof uiPort?.ready === 'function' && uiPort.ready() === true
    } catch {
      return false
    }
  }

  /** 宿主会话审批策略探测（`approval.overrideOf(session)`；形状不符 → null，不猜）。 */
  function probeHostPolicy(agent) {
    try {
      const service = typeof getHostApprovalService === 'function' ? getHostApprovalService() : null
      const session = agent?.session
      if (service !== null && service !== undefined && session !== undefined && session !== null && typeof service.overrideOf === 'function') {
        const value = service.overrideOf(session)
        return typeof value === 'string' ? value.trim().toLowerCase() : null
      }
    } catch {
      return null
    }
    return null
  }

  function isPolicyAutoReject(outcome) {
    return isPlainObject(outcome) && outcome.kind === 'decision' && outcome.source === 'policy_auto' && outcome.decision === 'reject'
  }

  async function request(req) {
    const hasHost = hostAvailable()
    const hasUi = uiReady()
    if (!hasHost && !hasUi) {
      throw approvalUnavailable(
        'human_gate 无可用人工通道（宿主 approval 不可用且插件人工决策 UI 未就绪）→ fail-closed（不降级为调用方自批）',
        { gateId: req?.gateId ?? null },
      )
    }
    const policy = probeHostPolicy(req?.agent)
    if (hasUi && (!hasHost || policy === 'never')) {
      log(`human-ui: gate=${req?.gateId ?? '?'} 走插件 UI 通道（host=${hasHost ? 'available' : 'down'}, policy=${policy ?? 'unknown'}）`)
      return uiPort.request(req)
    }
    if (!hasHost) return uiPort.request(req)
    let outcome
    try {
      outcome = await hostPort.request(req)
    } catch (error) {
      if (hasUi) {
        log(`human-ui: gate=${req?.gateId ?? '?'} 宿主 approval 通道失败（${error?.code ?? error?.message ?? 'unknown'}）→ 落插件 UI 第二通道`)
        return uiPort.request(req)
      }
      throw error
    }
    if (hasUi && isPolicyAutoReject(outcome)) {
      log(`human-ui: gate=${req?.gateId ?? '?'} 宿主策略自动拒绝（policy_auto reject）→ 落插件 UI 第二通道（真人可批）`)
      return uiPort.request(req)
    }
    return outcome
  }

  function verifyRef(query) {
    if (hostPort === null || hostPort === undefined || typeof hostPort.verifyRef !== 'function') {
      return { valid: false, reason: '宿主 approval 端口不可用：无法校验 approvalRef（fail-closed）' }
    }
    return hostPort.verifyRef(query)
  }

  function available() {
    return hostAvailable() || uiReady()
  }

  return {
    kind: 'approval-channel',
    available,
    request,
    verifyRef,
    issuedCount: () => (typeof hostPort?.issuedCount === 'function' ? hostPort.issuedCount() : 0),
    hostAvailable,
    uiReady,
  }
}
