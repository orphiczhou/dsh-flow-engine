/**
 * M1.1 · D19 插件人工决策 UI 通道 —— 插件侧离线用例（host 端口 + 面板路由 + 通道组合 + 端到端）。
 *
 * 依据：docs/11 §15；evidence/m1/M1.1/00-DESIGN.md（§2 架构 / §3 契约 / §5 测试计划）；
 *       安全评审 evidence/m1/M1.1/01-SECURITY-REVIEW.md（负例矩阵）。
 *
 * 覆盖：
 *  ① pending 表：request 注册/list 投影（含 nonce、不泄漏内部字段）/decide 成功与幂等/nonce/choices/amend 白名单/超时/取消/dispose；
 *  ② 浏览器凭据：Cookie 会话复用 + HttpOnly/SameSite 属性 + CSRF 校验 + TTL 过期；
 *  ③ 通道组合（第二通道）：宿主 ask→宿主优先 / policy never→UI / 宿主 throw→UI / policy_auto reject→UI / 双通道不可用→fail-closed / verifyRef 只转发宿主（HB-5）；
 *  ④ 面板路由：GET /gates（下发 cookie+csrf、disabled 降级）；POST decide 安全负例（无 cookie/无 csrf/错 nonce/跨源/缺 Origin/非 JSON/未知字段/超大/非法 gateId/405）；
 *  ⑤ 端到端（真 flow-core 内核）：flow_run 的 human_gate → 插件 UI 待办 → decide(approve) → run succeeded + journal gate/decided{decisionSource:human, approvalChannel:plugin-ui}；
 *     reject（无 onReject → FAILED）/ 超时（timeout outcome）/ 取消（abort 撤回待办）；
 *  ⑥ apply 装配：4 件套工具不变 + 路由注册 + humanUi on/disabled 日志口径。
 *
 * 不依赖浏览器；不写宿主 journal（除 ⑤ 的临时 storage 由工具/引擎写）。
 */

import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { EventEmitter } from 'node:events'

import { apply, createPanelRequestHandler, PANEL_ROUTE_PATH } from '../index.js'
import {
  HUMAN_UI_BODY_MAX_BYTES,
  HUMAN_UI_CSRF_HEADER,
  createChannelApprovalPort,
  createHumanUiPort,
  createUiAuth,
} from '../lib/human-ui-port.js'
import * as flowCore from '../flow-core/index.js'
// 真机校验脚本（只读 journal；本文件 ⑧ 用它校验离线演练生成的真 journal —— 与真机同一套判据）

// ===================== HTTP 夹具 =====================

function makeReq(options = {}) {
  const {
    method = 'GET',
    url = '/flow-panel/gates',
    host = '127.0.0.1:10721',
    origin,
    secFetchSite = 'same-origin',
    cookie,
    csrf,
    contentType,
    body,
    contentLength,
    omitHost = false,
    extraHeaders,
  } = options
  const req = new EventEmitter()
  req.method = method
  req.url = url
  req.headers = {}
  if (omitHost !== true) req.headers.host = host
  if (origin !== undefined) req.headers.origin = origin
  if (secFetchSite !== undefined && secFetchSite !== null) req.headers['sec-fetch-site'] = secFetchSite
  if (cookie !== undefined) req.headers.cookie = cookie
  if (csrf !== undefined) req.headers[HUMAN_UI_CSRF_HEADER] = csrf
  if (contentType !== undefined) req.headers['content-type'] = contentType
  if (contentLength !== undefined) req.headers['content-length'] = String(contentLength)
  if (extraHeaders !== undefined && extraHeaders !== null) {
    for (const [key, value] of Object.entries(extraHeaders)) req.headers[String(key).toLowerCase()] = String(value)
  }
  req.destroy = () => {}
  if (body !== undefined) {
    const text = typeof body === 'string' ? body : JSON.stringify(body)
    // handler 在首个 await 前同步挂好 data/end 监听（见 readRequestBody），setTimeout(0) 安全
    setTimeout(() => {
      req.emit('data', Buffer.from(text, 'utf8'))
      req.emit('end')
    }, 0)
  }
  return req
}

function makeRes() {
  const record = { statusCode: null, headers: {}, body: '' }
  const res = {
    statusCode: 200,
    setHeader(key, value) {
      record.headers[String(key).toLowerCase()] = value
    },
    end(body) {
      record.statusCode = res.statusCode
      record.body = body === undefined ? '' : String(body)
    },
  }
  return { res, record }
}

async function call(handler, reqOptions) {
  const { res, record } = makeRes()
  await handler(makeReq(reqOptions), res)
  let json = null
  try {
    json = record.body === '' ? null : JSON.parse(record.body)
  } catch {
    json = null
  }
  return { statusCode: record.statusCode, headers: record.headers, body: record.body, json }
}

/** 32 字节 hex（64 字符）一次性令牌格式。 */
const TOKEN_RE = /^[0-9a-f]{64}$/

// ===================== 引擎/流程夹具 =====================

const startNode = () => ({ id: 'start', type: 'start', title: 'start' })
const endNode = () => ({ id: 'end', type: 'end', title: 'end', config: { value: { literal: 'done' } } })

/** 最小 gate 流程：start → g(human_gate) → end。 */
function gateFlow(options = {}) {
  const config = { prompt: options.prompt ?? '是否批准 M1.1 插件 UI 决策？', timeoutMs: options.timeoutMs ?? 3_600_000 }
  if (options.permissions !== undefined) config.permissions = options.permissions
  if (options.onTimeout !== undefined) config.onTimeout = options.onTimeout
  if (options.amendVarWhitelist !== undefined) config.amendVarWhitelist = options.amendVarWhitelist
  return {
    id: 'm11-plugin-gate-flow',
    title: 'M1.1 插件 UI 审批流程',
    dslVersion: '0.1',
    ...(options.permissions !== undefined ? { permissions: options.permissions } : {}),
    nodes: [startNode(), { id: 'g', type: 'human_gate', title: 'g', config }, endNode()],
    edges: [
      { from: 'start', to: 'g' },
      { from: 'g', to: 'end' },
    ],
  }
}

function fakeExecutor() {
  return {
    async run(nodeSpec) {
      return { output: { node: nodeSpec.id }, sessionId: `fake:${nodeSpec.id}`, stopReason: 'completed' }
    },
  }
}

/** 真 flow-core 引擎（与插件工具层同源用法：docs/04 风格 DSL 由 createEngine 归一）。 */
function makeCoreEngine() {
  const engine = flowCore.createEngine({ executor: fakeExecutor(), config: {} })
  return { ...engine, kind: 'flow-core', verifyJournal: flowCore.verifyJournal }
}

function compiled(def) {
  const { flow, graph } = flowCore.validateFlowDefinition(def)
  return { flow, graph, rawDsl: def }
}

/** 建面板 handler（真实 human-ui-port/ui-auth + 桩 panel-view：gates/decide 路由不触达存储）。 */
function makePanel({ config = {}, uiPort, uiAuth, log = () => {} } = {}) {
  const handler = createPanelRequestHandler({
    config: { panelPollMs: 1500, ...config },
    log,
    panelView: {
      listRuns: async () => ({ ok: false, statusCode: 503, code: 'E_STUB', message: 'stub' }),
      readRun: async () => ({ ok: false, statusCode: 503, code: 'E_STUB', message: 'stub' }),
      readEvents: async () => ({ ok: false, statusCode: 503, code: 'E_STUB', message: 'stub' }),
    },
    getHostCwd: async () => ({ cwd: null, source: null }),
    humanUiPort: uiPort,
    uiAuth,
  })
  return handler
}

async function waitFor(predicate, { timeoutMs = 3000, intervalMs = 5, label = 'waitFor' } = {}) {
  const startedAt = Date.now()
  for (;;) {
    if (predicate()) return
    if (Date.now() - startedAt > timeoutMs) throw new Error(`[M1.1] ${label} 超时（${timeoutMs}ms）`)
    await new Promise((resolve) => setTimeout(resolve, intervalMs))
  }
}

// ===================== ① pending 表单元 =====================

test('[M1.1/port] request 注册待办：list 投影含 nonce/上下文，不泄漏内部字段；decide 成功 → human/plugin-ui outcome', async () => {
  const uiPort = createHumanUiPort({ config: { humanUiEnabled: true }, now: () => 1000 })
  assert.equal(uiPort.ready(), false, '路由未注册 → 不 ready')
  assert.deepEqual(uiPort.list(), [])
  // 未 ready 时 fail-closed
  await assert.rejects(
    uiPort.request({ gateId: 'G-R-1-g-1', nodeId: 'g', prompt: 'p', choices: ['approve'], timeoutMs: 1000 }),
    (error) => {
      assert.equal(error.code, 'E_APPROVAL_UNAVAILABLE')
      return true
    },
  )
  uiPort.setRouteReady(true)
  assert.equal(uiPort.ready(), true)
  const pending = uiPort.request({
    gateId: 'G-R-1-g-1',
    runId: 'R-1',
    flowId: 'flow-1',
    flowTitle: '审批流',
    nodeId: 'g',
    attempt: 1,
    prompt: '是否批准？',
    choices: ['approve', 'reject', 'amend'],
    amendVarWhitelist: ['draft'],
    timeoutMs: 60_000,
    openedAt: 1000,
    expiresAt: 61_000,
    onTimeout: 'fail',
    onRejectTo: null,
    sideEffects: false,
    effectiveTier: 'safe',
  })
  await waitFor(() => uiPort.list().length === 1, { label: 'pending 登记' })
  const view = uiPort.list()[0]
  assert.equal(view.gateId, 'G-R-1-g-1')
  assert.equal(view.runId, 'R-1')
  assert.equal(view.flowId, 'flow-1')
  assert.equal(view.flowTitle, '审批流')
  assert.equal(view.prompt, '是否批准？')
  assert.deepEqual(view.choices, ['approve', 'reject', 'amend'])
  assert.deepEqual(view.amendVarWhitelist, ['draft'])
  assert.equal(typeof view.nonce, 'string')
  assert.match(view.nonce, /^[0-9a-f]{32}$/)
  assert.equal(view.status, 'pending')
  assert.equal(view.remainingMs, 60_000)
  assert.deepEqual(view.timeoutHint, { onTimeout: 'fail', onRejectTo: null, sideEffects: false, effectiveTier: 'safe' })
  // 内部字段不外泄
  assert.equal('resolve' in view, false)
  assert.equal('promise' in view, false)
  assert.equal('signal' in view, false)
  assert.equal('approvalRef' in view, false)

  const decided = uiPort.decide({
    gateId: 'G-R-1-g-1',
    decision: 'approve',
    nonce: view.nonce,
    tokenFingerprint: 'abcdef12',
  })
  assert.equal(decided.ok, true)
  assert.equal(decided.decision, 'approve')
  assert.match(decided.ref, /^pui:G-R-1-g-1:[0-9a-f]{8}:[0-9a-f]{8}$/)
  const outcome = await pending
  assert.equal(outcome.kind, 'decision')
  assert.equal(outcome.decision, 'approve')
  assert.equal(outcome.source, 'human')
  assert.equal(outcome.approvalChannel, 'plugin-ui')
  assert.equal(outcome.ref, decided.ref)
  assert.deepEqual(uiPort.list(), [], '决策后从待办移除')
  // 一次性：重复提交 → already-decided（不重复生效）
  const replay = uiPort.decide({ gateId: 'G-R-1-g-1', decision: 'approve', nonce: view.nonce })
  assert.equal(replay.ok, false)
  assert.equal(replay.code, 'E_GATE_ALREADY_DECIDED')
  assert.equal(uiPort.stats().decided, 1)
})

test('[M1.1/port] 决策校验：未知 gate / nonce 不符 / 非法 decision / amend 白名单 / 非 amend 携带 amendVars', async () => {
  const uiPort = createHumanUiPort({ config: { humanUiEnabled: true } })
  uiPort.setRouteReady(true)
  assert.equal(uiPort.decide({ gateId: 'G-none', decision: 'approve', nonce: 'x' }).code, 'E_GATE_NOT_FOUND')
  const pending = uiPort.request({
    gateId: 'G-R-2-g-1',
    nodeId: 'g',
    prompt: 'p',
    choices: ['approve', 'amend'],
    amendVarWhitelist: ['draft', 'answer'],
    timeoutMs: 60_000,
    expiresAt: Date.now() + 60_000,
    onTimeout: 'fail',
  })
  await waitFor(() => uiPort.list().length === 1)
  const nonce = uiPort.list()[0].nonce
  assert.equal(uiPort.decide({ gateId: 'G-R-2-g-1', decision: 'approve', nonce: 'deadbeef' }).code, 'E_GATE_NONCE_MISMATCH')
  assert.equal(uiPort.decide({ gateId: 'G-R-2-g-1', decision: 'reject', nonce }).code, 'E_GATE_INVALID_DECISION')
  assert.equal(uiPort.decide({ gateId: 'G-R-2-g-1', decision: 'amend', nonce, amendVars: { other: 1 } }).code, 'E_GATE_AMEND_DENIED')
  assert.equal(uiPort.decide({ gateId: 'G-R-2-g-1', decision: 'approve', nonce, amendVars: { draft: 1 } }).code, 'E_GATE_AMEND_DENIED')
  const ok = uiPort.decide({ gateId: 'G-R-2-g-1', decision: 'amend', nonce, amendVars: { draft: 2, answer: 'yes' }, rationale: '  调参  ' })
  assert.equal(ok.ok, true)
  const outcome = await pending
  assert.equal(outcome.decision, 'amend')
  assert.deepEqual(outcome.amendVars, { draft: 2, answer: 'yes' })
  assert.equal(outcome.rationale, '调参')
})

test('[M1.1/port] 超时：deadline 到 → outcome=timeout（引擎按 onTimeout 结算，不落 human）', async () => {
  const uiPort = createHumanUiPort({ config: { humanUiEnabled: true }, now: () => 5000 })
  uiPort.setRouteReady(true)
  const pending = uiPort.request({
    gateId: 'G-R-3-g-1',
    nodeId: 'g',
    prompt: 'p',
    choices: ['approve'],
    timeoutMs: 30,
    openedAt: 5000,
    expiresAt: 5_030,
    onTimeout: 'fail',
  })
  assert.equal(uiPort.list()[0].remainingMs, 30)
  const outcome = await pending
  assert.deepEqual(outcome, { kind: 'timeout' })
  assert.equal(uiPort.stats().expired, 1)
  assert.deepEqual(uiPort.list(), [])
  assert.equal(uiPort.decide({ gateId: 'G-R-3-g-1', decision: 'approve', nonce: 'x' }).code, 'E_GATE_EXPIRED')
})

test('[M1.1/port] 取消：AbortSignal abort → 待办撤回（不写决定）；dispose 清空 pending', async () => {
  const uiPort = createHumanUiPort({ config: { humanUiEnabled: true } })
  uiPort.setRouteReady(true)
  const controller = new AbortController()
  uiPort.request({
    gateId: 'G-R-4-g-1',
    nodeId: 'g',
    prompt: 'p',
    choices: ['approve'],
    timeoutMs: 60_000,
    expiresAt: Date.now() + 60_000,
    signal: controller.signal,
  })
  await waitFor(() => uiPort.list().length === 1)
  controller.abort()
  await waitFor(() => uiPort.list().length === 0, { label: 'abort 撤回' })
  assert.equal(uiPort.stats().cancelled, 1)
  assert.equal(uiPort.decide({ gateId: 'G-R-4-g-1', decision: 'approve', nonce: 'x' }).code, 'E_GATE_NOT_FOUND')

  // dispose：未决条目按 timeout 收尾（等待方不悬挂）
  const pending = uiPort.request({
    gateId: 'G-R-4-g-2',
    nodeId: 'g',
    prompt: 'p',
    choices: ['approve'],
    timeoutMs: 60_000,
    expiresAt: Date.now() + 60_000,
  })
  uiPort.dispose('test')
  assert.deepEqual(await pending, { kind: 'timeout' })
  assert.deepEqual(uiPort.list(), [])
})

// ===================== ② 浏览器凭据 =====================

test('[M1.1/auth] 无 Cookie 一次性令牌：issueToken 绑定 gateIds + authorizeDecide 校验（缺失/无效/一次性/过期/跨 gate）', () => {
  let clock = 1_000_000
  const auth = createUiAuth({ now: () => clock, ttlMs: 1000, hostAuth: fakeHostAuth() })

  // 绑定 gate 列表签发：32 字节 hex（64 字符）；空列表可发（绑定空集）
  const bound = auth.issueToken(['G-A', 'G-B'])
  assert.match(bound, TOKEN_RE)
  assert.match(auth.issueToken([]), TOKEN_RE)

  // 无令牌头 → 401 E_PUI_UNAUTHORIZED
  assert.equal(auth.authorizeDecide({ req: makeReq({}), gateId: 'G-A' }).reason, 'E_PUI_UNAUTHORIZED')
  // 令牌不存在 → 403 E_PUI_TOKEN_INVALID
  assert.equal(auth.authorizeDecide({ req: makeReq({ csrf: 'f'.repeat(64) }), gateId: 'G-A' }).reason, 'E_PUI_TOKEN_INVALID')
  // 绑定 gate → 通过并标记 used；指纹 = 前 8 hex
  const first = auth.authorizeDecide({ req: makeReq({ csrf: bound }), gateId: 'G-A' })
  assert.equal(first.ok, true)
  assert.equal(first.fingerprint, bound.slice(0, 8))
  assert.match(auth.fingerprint(first), /^[0-9a-f]{8}$/)
  // 重放（同 token 再 decide）→ 403 E_PUI_TOKEN_INVALID
  assert.equal(auth.authorizeDecide({ req: makeReq({ csrf: bound }), gateId: 'G-A' }).reason, 'E_PUI_TOKEN_INVALID')
  // 跨 gate（token 绑 G-A/G-B，去 decide G-C）→ 403 E_PUI_TOKEN_GATE_MISMATCH
  const cross = auth.issueToken(['G-A', 'G-B'])
  assert.equal(auth.authorizeDecide({ req: makeReq({ csrf: cross }), gateId: 'G-C' }).reason, 'E_PUI_TOKEN_GATE_MISMATCH')
  // 过期 → 403 E_PUI_TOKEN_INVALID
  const expiring = auth.issueToken(['G-A'])
  clock += 2000
  assert.equal(auth.authorizeDecide({ req: makeReq({ csrf: expiring }), gateId: 'G-A' }).reason, 'E_PUI_TOKEN_INVALID')
})

// ===================== ②b 宿主浏览器会话鉴权（M1.1-fix，独立复核 P0） =====================

test('[M1.1/host-auth] 必须通过宿主浏览器会话鉴权：未认证 GET 401 不下发令牌；已持合法令牌的未认证 POST 仍 401（身份优先）', async () => {
  const { uiPort, handler, hostAuth } = uiHarness()
  const pending = uiPort.request(gateRequest({ gateId: 'G-R-HA-g-1', runId: 'R-HA' }))
  await waitFor(() => uiPort.list().length === 1)
  const nonce = uiPort.list()[0].nonce
  const session = await browserSession(handler)
  // 切成"模型裸 HTTP"（无宿主签名 Cookie）= 宿主鉴权拒绝
  hostAuth.state.ok = false
  hostAuth.state.status = 401
  const gates = await call(handler, { url: '/flow-panel/gates' })
  assert.equal(gates.statusCode, 401, gates.body)
  assert.equal(gates.json.error.code, 'E_PUI_HOST_UNAUTHENTICATED')
  assert.equal(gates.headers['set-cookie'], undefined, '未认证请求不得下发任何凭据（P0 修复的核心断言）')
  assert.equal(gates.json.csrfToken, undefined, '未认证请求不得下发令牌')
  const decided = await call(handler, {
    method: 'POST',
    url: '/flow-panel/gates/G-R-HA-g-1/decide',
    origin: 'http://127.0.0.1:10721',
    csrf: session.token,
    contentType: 'application/json',
    body: { decision: 'approve', nonce },
  })
  assert.equal(decided.statusCode, 401, decided.body)
  assert.equal(decided.json.error.code, 'E_PUI_HOST_UNAUTHENTICATED')
  assert.equal(uiPort.list().length, 1, '未认证请求不得消耗待办（不产生决策）')
  // 恢复宿主鉴权 → 同一令牌可正常决策（证明确实是宿主鉴权在拦截）
  hostAuth.state.ok = true
  const ok = await call(handler, {
    method: 'POST',
    url: '/flow-panel/gates/G-R-HA-g-1/decide',
    origin: 'http://127.0.0.1:10721',
    csrf: session.token,
    contentType: 'application/json',
    body: { decision: 'approve', nonce },
  })
  assert.equal(ok.statusCode, 200, ok.body)
  const outcome = await pending
  assert.equal(outcome.approvalChannel, 'plugin-ui')
})

test('[M1.1/host-auth] 宿主鉴权服务不可用 → 503 fail-closed（不留"无鉴权 UI"降级）', () => {
  const unavailable = createUiAuth({ hostAuth: { available: () => false } })
  const gated = unavailable.hostGate(makeReq({}))
  assert.equal(gated.ok, false)
  assert.equal(gated.status, 503)
  assert.equal(gated.reason, 'E_PUI_HOST_AUTH_UNAVAILABLE')
  const none = createUiAuth({})
  const authorized = none.authorizeDecide({ req: makeReq({ csrf: none.issueToken([]) }), gateId: 'G-X' })
  assert.equal(authorized.ok, false)
  assert.equal(authorized.status, 503)
  assert.equal(authorized.reason, 'E_PUI_HOST_AUTH_UNAVAILABLE')
})

// ===================== ③ 通道组合（第二通道） =====================

function fakeHostPort({ available = true, response, calls } = {}) {
  const recorded = calls ?? []
  const port = {
    calls: recorded,
    available: () => available,
    async request(request) {
      recorded.push(request)
      if (typeof response === 'function') return response(request)
      return response ?? { kind: 'decision', decision: 'approve', source: 'human', ref: 'apr:host-1' }
    },
    verifyRef({ ref }) {
      if (ref === 'apr:host-valid') return { valid: true, source: 'human', decision: 'approve' }
      return { valid: false, reason: 'unknown ref' }
    },
    issuedCount: () => 1,
  }
  return port
}

function gateRequest(overrides = {}) {
  return {
    gateId: 'G-R-CH-g-1',
    runId: 'R-CH',
    nodeId: 'g',
    attempt: 1,
    prompt: '是否批准？',
    choices: ['approve', 'reject', 'amend'],
    timeoutMs: 60_000,
    openedAt: Date.now(),
    expiresAt: Date.now() + 60_000,
    // 宿主会话（策略探测用；delegated 子会话 overrideOf='never'）
    agent: { session: { id: 'S-m11-channel' } },
    ...overrides,
  }
}

test('[M1.1/channel] 宿主 ask 优先：宿主 outcome 原样返回，插件 UI 不介入', async () => {
  const uiPort = createHumanUiPort({ config: { humanUiEnabled: true } })
  uiPort.setRouteReady(true)
  const hostPort = fakeHostPort({ response: { kind: 'decision', decision: 'approve', source: 'human', ref: 'apr:host-1' } })
  const channel = createChannelApprovalPort({
    hostPort,
    uiPort,
    getHostApprovalService: () => ({ overrideOf: () => 'ask' }),
  })
  assert.equal(channel.available(), true)
  const outcome = await channel.request(gateRequest())
  assert.equal(outcome.ref, 'apr:host-1')
  assert.equal(hostPort.calls.length, 1)
  assert.deepEqual(uiPort.list(), [], '宿主优先时不得登记插件 UI 待办')
})

test('[M1.1/channel] 宿主策略 never（delegated）→ 直接插件 UI 通道（不向宿主发请求）', async () => {
  const uiPort = createHumanUiPort({ config: { humanUiEnabled: true } })
  uiPort.setRouteReady(true)
  const hostPort = fakeHostPort()
  const channel = createChannelApprovalPort({
    hostPort,
    uiPort,
    getHostApprovalService: () => ({ overrideOf: () => 'never' }),
  })
  const pending = channel.request(gateRequest(), undefined, undefined)
  await waitFor(() => uiPort.list().length === 1, { label: 'UI 待办' })
  assert.equal(hostPort.calls.length, 0, '策略 never 时不调用宿主通道（避免无意义的宿主自动拒绝）')
  const decided = uiPort.decide({ gateId: 'G-R-CH-g-1', decision: 'approve', nonce: uiPort.list()[0].nonce })
  assert.equal(decided.ok, true)
  const outcome = await pending
  assert.equal(outcome.source, 'human')
  assert.equal(outcome.approvalChannel, 'plugin-ui')
})

test('[M1.1/channel] 宿主 policy_auto 自动拒绝 → 落插件 UI 第二通道；宿主抛错 → 同样落 UI', async () => {
  // (a) policy_auto reject（策略不可探测时的兜底路径）
  const uiPortA = createHumanUiPort({ config: { humanUiEnabled: true } })
  uiPortA.setRouteReady(true)
  const hostAutoReject = fakeHostPort({ response: { kind: 'decision', decision: 'reject', source: 'policy_auto', ref: 'apr:auto' } })
  const channelA = createChannelApprovalPort({ hostPort: hostAutoReject, uiPort: uiPortA, getHostApprovalService: () => ({}) })
  const pendingA = channelA.request(gateRequest({ gateId: 'G-R-CH-g-A' }))
  await waitFor(() => uiPortA.list().length === 1)
  assert.equal(hostAutoReject.calls.length, 1, '先尝试宿主通道')
  uiPortA.decide({ gateId: 'G-R-CH-g-A', decision: 'approve', nonce: uiPortA.list()[0].nonce })
  const outcomeA = await pendingA
  assert.equal(outcomeA.approvalChannel, 'plugin-ui')
  assert.equal(outcomeA.decision, 'approve')

  // (b) 宿主通道抛错 → UI 第二通道
  const uiPortB = createHumanUiPort({ config: { humanUiEnabled: true } })
  uiPortB.setRouteReady(true)
  const hostThrows = fakeHostPort({
    response: () => {
      throw Object.assign(new Error('approval down'), { code: 'E_APPROVAL_UNAVAILABLE' })
    },
  })
  const channelB = createChannelApprovalPort({ hostPort: hostThrows, uiPort: uiPortB, getHostApprovalService: () => ({ overrideOf: () => 'ask' }) })
  const pendingB = channelB.request(gateRequest({ gateId: 'G-R-CH-g-B' }))
  await waitFor(() => uiPortB.list().length === 1)
  uiPortB.decide({ gateId: 'G-R-CH-g-B', decision: 'reject', nonce: uiPortB.list()[0].nonce })
  const outcomeB = await pendingB
  assert.equal(outcomeB.decision, 'reject')
  assert.equal(outcomeB.approvalChannel, 'plugin-ui')
})

test('[M1.1/channel] 双通道都不可用 → E_APPROVAL_UNAVAILABLE fail-closed（不降级自批）', async () => {
  const uiPort = createHumanUiPort({ config: { humanUiEnabled: true } })
  uiPort.setRouteReady(false)
  const channel = createChannelApprovalPort({
    hostPort: fakeHostPort({ available: false }),
    uiPort,
    getHostApprovalService: () => null,
  })
  assert.equal(channel.available(), false)
  await assert.rejects(channel.request(gateRequest()), (error) => {
    assert.equal(error.code, 'E_APPROVAL_UNAVAILABLE')
    return true
  })
})

test('[M1.1/channel] verifyRef 只转发宿主端口：pui ref 不可用于 flow_resume（HB-5 不变）', async () => {
  const uiPort = createHumanUiPort({ config: { humanUiEnabled: true } })
  uiPort.setRouteReady(true)
  const hostPort = fakeHostPort()
  const channel = createChannelApprovalPort({ hostPort, uiPort, getHostApprovalService: () => ({ overrideOf: () => 'ask' }) })
  assert.equal(channel.verifyRef({ ref: 'pui:G-R-X-g-1:abcdef12:12345678', gateId: 'G-R-X-g-1', decision: 'approve' }).valid, false)
  assert.equal(channel.verifyRef({ ref: 'apr:host-valid', gateId: 'G-R-X-g-1', decision: 'approve' }).valid, true)
  assert.equal(channel.issuedCount(), 1)
})

// ===================== ④ 面板路由（GET /gates + POST decide） =====================

/** M1.1-fix：假宿主浏览器会话鉴权（`ctx.connection.requestRejection` 语义）。 */
function fakeHostAuth({ ok = true, status = 401 } = {}) {
  const state = { ok, status, calls: 0 }
  return {
    state,
    available: () => true,
    reject: () => {
      state.calls += 1
      return state.ok === true ? undefined : state.status
    },
  }
}

function uiHarness(hostAuthOptions) {
  const uiPort = createHumanUiPort({ config: { humanUiEnabled: true } })
  uiPort.setRouteReady(true)
  const hostAuth = fakeHostAuth(hostAuthOptions)
  const uiAuth = createUiAuth({ hostAuth })
  const handler = makePanel({ uiPort, uiAuth })
  return { uiPort, uiAuth, handler, hostAuth }
}

/** 通过 HTTP 取一次性令牌：GET /gates → token（无 Set-Cookie）。 */
async function browserSession(handler) {
  const first = await call(handler, { url: '/flow-panel/gates' })
  assert.equal(first.statusCode, 200, first.body)
  assert.equal(first.headers['set-cookie'], undefined, 'GET /gates 不得下发 Set-Cookie（桌面壳屏蔽 set-cookie）')
  assert.match(first.json.csrfToken, TOKEN_RE, 'GET /gates 必须下发 32 字节 hex 一次性令牌')
  return { token: first.json.csrfToken, json: first.json }
}

test('[M1.1/route] GET /gates：200 + 无 Set-Cookie + 一次性令牌（32 字节 hex）+ 待办投影（不含内部字段）', async () => {
  const { uiPort, handler } = uiHarness()
  const session = await browserSession(handler)
  assert.equal(session.json.ok, true)
  assert.equal(session.json.channel, 'plugin-ui')
  assert.deepEqual(session.json.gates, [])
  assert.match(session.json.csrfToken, TOKEN_RE)
  assert.equal(typeof session.json.updatedAt, 'string')
  // 登记一个待办 → 投影出现
  uiPort.request(gateRequest({ gateId: 'G-R-ROUTE-g-1', runId: 'R-ROUTE' }))
  await waitFor(() => uiPort.list().length === 1)
  const again = await call(handler, { url: '/flow-panel/gates' })
  assert.equal(again.statusCode, 200)
  assert.equal(again.headers['set-cookie'], undefined, '无 Set-Cookie')
  assert.equal(again.json.gates.length, 1)
  assert.equal(again.json.gates[0].gateId, 'G-R-ROUTE-g-1')
  assert.equal(again.json.gates[0].runId, 'R-ROUTE')
  assert.equal(typeof again.json.gates[0].nonce, 'string')
  assert.equal('resolve' in again.json.gates[0], false)
})

test('[M1.1/route] 壳路径正例：无 Origin/Cookie/Sec-Fetch-Site/Host + requestRejection 通过 → GET token + POST token+nonce → 200', async () => {
  const { uiPort, handler } = uiHarness()
  const pending = uiPort.request(gateRequest({ gateId: 'G-R-SHELL-g-1', runId: 'R-SHELL' }))
  await waitFor(() => uiPort.list().length === 1)
  const nonce = uiPort.list()[0].nonce
  // 壳请求：forwardWebRequest 已删 Origin/Sec-Fetch-Site/Host/Cookie；宿主 requestRejection 通过
  const gates = await call(handler, { url: '/flow-panel/gates', omitHost: true, secFetchSite: null })
  assert.equal(gates.statusCode, 200, gates.body)
  assert.equal(gates.headers['set-cookie'], undefined, '无 Set-Cookie')
  assert.match(gates.json.csrfToken, TOKEN_RE)
  const decided = await call(handler, {
    method: 'POST',
    url: '/flow-panel/gates/G-R-SHELL-g-1/decide',
    omitHost: true,
    secFetchSite: null,
    csrf: gates.json.csrfToken,
    contentType: 'application/json',
    body: { decision: 'approve', nonce },
  })
  assert.equal(decided.statusCode, 200, decided.body)
  const outcome = await pending
  assert.equal(outcome.approvalChannel, 'plugin-ui')
})

test('[M1.1/route] decide 安全负例：无 token / 无效 token / 错 nonce / 跨源 Origin / Origin:null / 跨站 / 非 JSON / 未知字段 / 超大 / 非法 gateId', async () => {
  const { uiPort, handler } = uiHarness()
  const pending = uiPort.request(gateRequest({ gateId: 'G-R-SEC-g-1', runId: 'R-SEC' }))
  await waitFor(() => uiPort.list().length === 1)
  const nonce = uiPort.list()[0].nonce
  const url = '/flow-panel/gates/G-R-SEC-g-1/decide'
  const good = { decision: 'approve', nonce }
  const freshToken = async () => (await call(handler, { url: '/flow-panel/gates' })).json.csrfToken

  // 无 token（宿主鉴权已过，但令牌缺失）→ 401 E_PUI_UNAUTHORIZED
  let result = await call(handler, { method: 'POST', url, origin: 'http://127.0.0.1:10721', contentType: 'application/json', body: good })
  assert.equal(result.statusCode, 401, result.body)
  assert.equal(result.json.error.code, 'E_PUI_UNAUTHORIZED')
  // 无效 token → 403 E_PUI_TOKEN_INVALID
  result = await call(handler, { method: 'POST', url, origin: 'http://127.0.0.1:10721', csrf: 'deadbeef', contentType: 'application/json', body: good })
  assert.equal(result.statusCode, 403)
  assert.equal(result.json.error.code, 'E_PUI_TOKEN_INVALID')
  // 跨源 Origin（含有效 token）→ 拒（纵深仍在）
  result = await call(handler, {
    method: 'POST',
    url,
    origin: 'http://evil.example.com',
    csrf: await freshToken(),
    contentType: 'application/json',
    body: good,
  })
  assert.equal(result.statusCode, 403)
  assert.equal(result.json.error.code, 'E_FORBIDDEN')
  // Origin: null（不透明来源）→ 403
  result = await call(handler, {
    method: 'POST',
    url,
    origin: 'null',
    csrf: await freshToken(),
    contentType: 'application/json',
    body: good,
  })
  assert.equal(result.statusCode, 403)
  assert.equal(result.json.error.code, 'E_FORBIDDEN')
  // Sec-Fetch-Site: cross-site → 403
  result = await call(handler, {
    method: 'POST',
    url,
    origin: 'http://127.0.0.1:10721',
    secFetchSite: 'cross-site',
    csrf: await freshToken(),
    contentType: 'application/json',
    body: good,
  })
  assert.equal(result.statusCode, 403)
  assert.equal(result.json.error.code, 'E_FORBIDDEN')
  // nonce 错 → 409（需有效 token 先过 authorizeDecide）
  result = await call(handler, {
    method: 'POST',
    url,
    origin: 'http://127.0.0.1:10721',
    csrf: await freshToken(),
    contentType: 'application/json',
    body: { decision: 'approve', nonce: 'deadbeef' },
  })
  assert.equal(result.statusCode, 409)
  assert.equal(result.json.error.code, 'E_GATE_NONCE_MISMATCH')
  // 非 JSON content-type → 415
  result = await call(handler, {
    method: 'POST',
    url,
    origin: 'http://127.0.0.1:10721',
    csrf: await freshToken(),
    contentType: 'text/plain',
    body: good,
  })
  assert.equal(result.statusCode, 415)
  // 非法 JSON → 400
  result = await call(handler, {
    method: 'POST',
    url,
    origin: 'http://127.0.0.1:10721',
    csrf: await freshToken(),
    contentType: 'application/json',
    body: '{not-json',
  })
  assert.equal(result.statusCode, 400)
  // 未知字段 → 400
  result = await call(handler, {
    method: 'POST',
    url,
    origin: 'http://127.0.0.1:10721',
    csrf: await freshToken(),
    contentType: 'application/json',
    body: { ...good, extra: 1 },
  })
  assert.equal(result.statusCode, 400)
  // 超大 body（content-length 预检）→ 413
  result = await call(handler, {
    method: 'POST',
    url,
    origin: 'http://127.0.0.1:10721',
    csrf: await freshToken(),
    contentType: 'application/json',
    contentLength: HUMAN_UI_BODY_MAX_BYTES + 1,
    body: good,
  })
  assert.equal(result.statusCode, 413)
  // 非法 gateId（路径穿越 → 方法闸拦住；形状合法但 gateId 白名单不过 → 400）
  for (const badUrl of ['/flow-panel/gates/..%2F..%2Fetc/decide', '/flow-panel/gates/G-/decide']) {
    result = await call(handler, {
      method: 'POST',
      url: badUrl,
      origin: 'http://127.0.0.1:10721',
      csrf: await freshToken(),
      contentType: 'application/json',
      body: good,
    })
    assert.ok([400, 404, 405].includes(result.statusCode), `${badUrl} → ${result.statusCode}`)
  }
  // decide 只接受 POST / 其余路由仍只读
  result = await call(handler, { method: 'GET', url, csrf: await freshToken() })
  assert.equal(result.statusCode, 405)
  assert.equal(result.headers.allow, 'POST')
  result = await call(handler, { method: 'POST', url: '/flow-panel/runs' })
  assert.equal(result.statusCode, 405)
  assert.equal(result.headers.allow, 'GET')
  // 未决 gate 仍 pending（负例未消耗）
  assert.equal(uiPort.list().length, 1)
  pending.catch(() => {})
  uiPort.dispose('test-cleanup')
})

test('[M1.1/route] token 重放：同一 token 二次 decide → 403 E_PUI_TOKEN_INVALID', async () => {
  const { uiPort, handler } = uiHarness()
  const pending = uiPort.request(gateRequest({ gateId: 'G-R-REPLAY-g-1', runId: 'R-REPLAY' }))
  await waitFor(() => uiPort.list().length === 1)
  const nonce = uiPort.list()[0].nonce
  const token = (await call(handler, { url: '/flow-panel/gates' })).json.csrfToken
  const url = '/flow-panel/gates/G-R-REPLAY-g-1/decide'
  const first = await call(handler, {
    method: 'POST',
    url,
    origin: 'http://127.0.0.1:10721',
    csrf: token,
    contentType: 'application/json',
    body: { decision: 'approve', nonce },
  })
  assert.equal(first.statusCode, 200, first.body)
  await pending
  const replay = await call(handler, {
    method: 'POST',
    url,
    origin: 'http://127.0.0.1:10721',
    csrf: token,
    contentType: 'application/json',
    body: { decision: 'approve', nonce },
  })
  assert.equal(replay.statusCode, 403)
  assert.equal(replay.json.error.code, 'E_PUI_TOKEN_INVALID')
})

test('[M1.1/route] token 跨 gate：绑定 gateA 的 token 去 decide gateB → 403 E_PUI_TOKEN_GATE_MISMATCH', async () => {
  const { uiPort, handler } = uiHarness()
  uiPort.request(gateRequest({ gateId: 'G-R-CROSS-a-1', runId: 'R-CROSS' }))
  await waitFor(() => uiPort.list().length === 1)
  const tokenA = (await call(handler, { url: '/flow-panel/gates' })).json.csrfToken
  uiPort.request(gateRequest({ gateId: 'G-R-CROSS-b-1', runId: 'R-CROSS' }))
  await waitFor(() => uiPort.list().length === 2)
  const nonceB = uiPort.list().find((g) => g.gateId === 'G-R-CROSS-b-1').nonce
  const result = await call(handler, {
    method: 'POST',
    url: '/flow-panel/gates/G-R-CROSS-b-1/decide',
    origin: 'http://127.0.0.1:10721',
    csrf: tokenA,
    contentType: 'application/json',
    body: { decision: 'approve', nonce: nonceB },
  })
  assert.equal(result.statusCode, 403)
  assert.equal(result.json.error.code, 'E_PUI_TOKEN_GATE_MISMATCH')
  uiPort.dispose('test-cleanup')
})

test('[M1.1/route] token 过期：注入 now 前进 TTL+1 → 403 E_PUI_TOKEN_INVALID', async () => {
  let clock = 1_000_000
  const uiPort = createHumanUiPort({ config: { humanUiEnabled: true } })
  uiPort.setRouteReady(true)
  const uiAuth = createUiAuth({ now: () => clock, ttlMs: 1000, hostAuth: fakeHostAuth() })
  const handler = makePanel({ uiPort, uiAuth })
  uiPort.request(gateRequest({ gateId: 'G-R-EXP-g-1', runId: 'R-EXP' }))
  await waitFor(() => uiPort.list().length === 1)
  const nonce = uiPort.list()[0].nonce
  const token = (await call(handler, { url: '/flow-panel/gates' })).json.csrfToken
  clock += 2000
  const result = await call(handler, {
    method: 'POST',
    url: '/flow-panel/gates/G-R-EXP-g-1/decide',
    origin: 'http://127.0.0.1:10721',
    csrf: token,
    contentType: 'application/json',
    body: { decision: 'approve', nonce },
  })
  assert.equal(result.statusCode, 403)
  assert.equal(result.json.error.code, 'E_PUI_TOKEN_INVALID')
  uiPort.dispose('test-cleanup')
})

test('[M1.1/route] 未知/已决 gate → 404/409（token 绑 gate 但 gate 已被直接裁决/撤回）+ disabled 通道 → 200 channel=disabled', async () => {
  const { uiPort, handler } = uiHarness()
  // 已决重放：token 绑 gateA，直接裁决 gateA（不消费 token）→ route decide 撞 E_GATE_ALREADY_DECIDED → 409
  uiPort.request(gateRequest({ gateId: 'G-R-DUP-g-1', runId: 'R-DUP' }))
  await waitFor(() => uiPort.list().length === 1)
  const dupNonce = uiPort.list()[0].nonce
  const dupToken = (await call(handler, { url: '/flow-panel/gates' })).json.csrfToken
  uiPort.decide({ gateId: 'G-R-DUP-g-1', decision: 'approve', nonce: dupNonce })
  const replay = await call(handler, {
    method: 'POST',
    url: '/flow-panel/gates/G-R-DUP-g-1/decide',
    origin: 'http://127.0.0.1:10721',
    csrf: dupToken,
    contentType: 'application/json',
    body: { decision: 'approve', nonce: dupNonce },
  })
  assert.equal(replay.statusCode, 409)
  assert.equal(replay.json.error.code, 'E_GATE_ALREADY_DECIDED')

  // 未知 gate：token 绑 gateB，abort 撤回 gateB（不落 recent）→ route decide 撞 E_GATE_NOT_FOUND → 404
  const controller = new AbortController()
  uiPort.request(gateRequest({ gateId: 'G-R-NONE-g-1', runId: 'R-NONE', signal: controller.signal }))
  await waitFor(() => uiPort.list().length === 1)
  const noneToken = (await call(handler, { url: '/flow-panel/gates' })).json.csrfToken
  controller.abort()
  await waitFor(() => uiPort.list().length === 0)
  const missing = await call(handler, {
    method: 'POST',
    url: '/flow-panel/gates/G-R-NONE-g-1/decide',
    origin: 'http://127.0.0.1:10721',
    csrf: noneToken,
    contentType: 'application/json',
    body: { decision: 'approve', nonce: 'x' },
  })
  assert.equal(missing.statusCode, 404)
  assert.equal(missing.json.error.code, 'E_GATE_NOT_FOUND')

  // disabled：humanUiPort 未 ready → channel disabled（GET 不下发令牌）；decide → 503
  const uiPortOff = createHumanUiPort({ config: { humanUiEnabled: false } })
  const handlerOff = makePanel({ uiPort: uiPortOff, uiAuth: createUiAuth({}) })
  const offList = await call(handlerOff, { url: '/flow-panel/gates' })
  assert.equal(offList.statusCode, 200)
  assert.equal(offList.json.channel, 'disabled')
  assert.deepEqual(offList.json.gates, [])
  assert.equal(offList.json.csrfToken, null)
  assert.equal(offList.headers['set-cookie'], undefined, 'disabled 通道不得下发凭据')
  const offDecide = await call(handlerOff, {
    method: 'POST',
    url: '/flow-panel/gates/G-R-X-g-1/decide',
    origin: 'http://127.0.0.1:10721',
    contentType: 'application/json',
    body: { decision: 'approve', nonce: 'x' },
  })
  assert.equal(offDecide.statusCode, 503)
})

// ===================== ⑤ 端到端（真 flow-core 内核 + 插件 UI 通道） =====================

/** 临时 storage（真 journal 落盘；engine.run 走 createEngine 集成语义）。 */
async function makeStorage(prefix = 'm11-plugin-e2e-') {
  const workspace = await fs.promises.mkdtemp(path.join(os.tmpdir(), prefix))
  return {
    workspace,
    storageDir: path.join(workspace, '.dsh-flow'),
    cleanup: () => fs.promises.rm(workspace, { recursive: true, force: true }),
  }
}

function journalEntries(storageDir, runId) {
  const read = flowCore.readJournal({ dir: path.join(storageDir, 'runs'), runId })
  return read.entries
}

function lastEntry(entries, event) {
  const found = entries.filter((entry) => entry.event === event)
  return found.length > 0 ? found[found.length - 1] : null
}

test('[M1.1/e2e] human_gate → 插件 UI 待办 → decide(approve) → run succeeded + journal approvalChannel=plugin-ui', async () => {
  const store = await makeStorage()
  try {
    const { uiPort, handler } = uiHarness()
    const engine = makeCoreEngine()
    const runId = 'R-M11-E2E-APPROVE'
    const channel = createChannelApprovalPort({ hostPort: null, uiPort, getHostApprovalService: () => null })
    const runPromise = engine.run({ flow: gateFlow(), runId, storageDir: store.storageDir, approvalPort: channel })
    await waitFor(() => uiPort.list().length === 1, { label: 'gate 登记待办' })
    const gate = uiPort.list()[0]
    assert.equal(gate.gateId, `G-${runId}-g-1`)
    assert.equal(gate.runId, runId)
    assert.equal(gate.nodeId, 'g')
    assert.equal(gate.flowId, 'm11-plugin-gate-flow')
    assert.equal(gate.flowTitle, 'M1.1 插件 UI 审批流程')
    assert.equal(gate.prompt, '是否批准 M1.1 插件 UI 决策？')
    assert.deepEqual(gate.choices, ['approve', 'reject', 'amend'])

    const session = await browserSession(handler)
    const decided = await call(handler, {
      method: 'POST',
      url: `/flow-panel/gates/${encodeURIComponent(gate.gateId)}/decide`,
      origin: 'http://127.0.0.1:10721',
      csrf: session.token,
      contentType: 'application/json',
      body: { decision: 'approve', nonce: gate.nonce, rationale: '真人点了批准' },
    })
    assert.equal(decided.statusCode, 200, decided.body)
    const result = await runPromise
    assert.equal(result.status, 'succeeded')
    const entries = journalEntries(store.storageDir, runId)
    const decidedEvent = lastEntry(entries, flowCore.JOURNAL_EVENT.GATE_DECIDED)
    assert.ok(decidedEvent, '必须落 gate/decided')
    assert.equal(decidedEvent.payload.decision, 'approve')
    assert.equal(decidedEvent.payload.decisionSource, 'human')
    assert.equal(decidedEvent.payload.approvalChannel, 'plugin-ui')
    assert.match(decidedEvent.payload.approvalRef, /^pui:G-R-M11-E2E-APPROVE-g-1:[0-9a-f]{8}:[0-9a-f]{8}$/)
    assert.equal(decidedEvent.payload.rationale, '真人点了批准')
    const status = await engine.status({ runId, storageDir: store.storageDir })
    assert.equal(status.gates[0].approvalChannel, 'plugin-ui')
    assert.equal(status.gates[0].decision, 'approve')
    assert.deepEqual(uiPort.list(), [])
  } finally {
    await store.cleanup()
  }
})

test('[M1.1/e2e] reject（无 onReject）→ run FAILED E_GATE_REJECTED；超时 outcome → decision_source=timeout', async () => {
  const rejectStore = await makeStorage('m11-plugin-e2e-reject-')
  try {
    const { uiPort, handler } = uiHarness()
    const engine = makeCoreEngine()
    const runId = 'R-M11-E2E-REJECT'
    const channel = createChannelApprovalPort({ hostPort: null, uiPort, getHostApprovalService: () => null })
    const runPromise = engine.run({ flow: gateFlow(), runId, storageDir: rejectStore.storageDir, approvalPort: channel })
    await waitFor(() => uiPort.list().length === 1)
    const gate = uiPort.list()[0]
    const session = await browserSession(handler)
    const decided = await call(handler, {
      method: 'POST',
      url: `/flow-panel/gates/${encodeURIComponent(gate.gateId)}/decide`,
      origin: 'http://127.0.0.1:10721',
      csrf: session.token,
      contentType: 'application/json',
      body: { decision: 'reject', nonce: gate.nonce },
    })
    assert.equal(decided.statusCode, 200, decided.body)
    const result = await runPromise
    assert.equal(result.status, 'failed')
    const entries = journalEntries(rejectStore.storageDir, runId)
    const decidedEvent = lastEntry(entries, flowCore.JOURNAL_EVENT.GATE_DECIDED)
    assert.equal(decidedEvent.payload.decision, 'reject')
    assert.equal(decidedEvent.payload.decisionSource, 'human')
    assert.equal(decidedEvent.payload.approvalChannel, 'plugin-ui')
    const ended = lastEntry(entries, flowCore.JOURNAL_EVENT.RUN_ENDED)
    assert.equal(ended.payload.status, 'failed')
    assert.equal(ended.payload.error.code, flowCore.ERROR_CODES.E_GATE_REJECTED)
  } finally {
    await rejectStore.cleanup()
  }

  // 超时：safe 档 onTimeout=fail → deadline 到期 → decision_source=timeout（非 human）
  const timeoutStore = await makeStorage('m11-plugin-e2e-timeout-')
  try {
    const engine = makeCoreEngine()
    const runId = 'R-M11-E2E-TIMEOUT'
    const uiPort = createHumanUiPort({ config: { humanUiEnabled: true } })
    uiPort.setRouteReady(true)
    const channel = createChannelApprovalPort({ hostPort: null, uiPort, getHostApprovalService: () => null })
    const startedAt = Date.now()
    const result = await engine.run({
      flow: gateFlow({ timeoutMs: 40 }),
      runId,
      storageDir: timeoutStore.storageDir,
      approvalPort: channel,
    })
    assert.equal(result.status, 'failed')
    assert.ok(Date.now() - startedAt >= 30, '必须真实等到 deadline 才超时')
    const entries = journalEntries(timeoutStore.storageDir, runId)
    const timeoutEvent = lastEntry(entries, flowCore.JOURNAL_EVENT.GATE_DECIDED)
    assert.equal(timeoutEvent.payload.decision, 'timeout')
    assert.equal(timeoutEvent.payload.decisionSource, 'timeout')
    assert.equal('approvalChannel' in timeoutEvent.payload, false, '超时不得伪造人工通道')
    const ended = lastEntry(entries, flowCore.JOURNAL_EVENT.RUN_ENDED)
    assert.equal(ended.payload.error.code, flowCore.ERROR_CODES.E_GATE_TIMEOUT)
  } finally {
    await timeoutStore.cleanup()
  }
})

test('[M1.1/e2e] 取消：run abort → 待办撤回 + run cancelled（不写人工决策）', async () => {
  const store = await makeStorage('m11-plugin-e2e-cancel-')
  try {
    const { uiPort, handler } = uiHarness()
    const engine = makeCoreEngine()
    const runId = 'R-M11-E2E-CANCEL'
    const channel = createChannelApprovalPort({ hostPort: null, uiPort, getHostApprovalService: () => null })
    const controller = new AbortController()
    const runPromise = engine.run({
      flow: gateFlow(),
      runId,
      storageDir: store.storageDir,
      approvalPort: channel,
      signal: controller.signal,
    })
    await waitFor(() => uiPort.list().length === 1)
    controller.abort('test cancel')
    const result = await runPromise
    assert.equal(result.status, 'cancelled')
    await waitFor(() => uiPort.list().length === 0, { label: '取消后待办撤回' })
    const entries = journalEntries(store.storageDir, runId)
    assert.equal(entries.filter((entry) => entry.event === flowCore.JOURNAL_EVENT.GATE_DECIDED).length, 0, '取消不得落人工决策')
    assert.equal(entries.filter((entry) => entry.event === flowCore.JOURNAL_EVENT.GATE_CANCELLED).length, 1)
  } finally {
    await store.cleanup()
  }
})

// ===================== ⑥ apply 装配 =====================

function makeApplyCtx({ webServer, panelConfig = {}, withApprovalService = false, includeHumanUi = true, withConnection = true, connectionViaInject = false } = {}) {
  const tools = new Map()
  const logs = []
  const routes = []
  const ctx = {
    tools: {
      register(definition) {
        tools.set(definition.name, definition)
        return () => tools.delete(definition.name)
      },
    },
    subagents: {
      list: () => ['spawn'],
      getProvider: (name) => (name === 'spawn' ? { name: 'spawn' } : undefined),
      startActivation: async () => ({ childId: 'child-m11', result: Promise.resolve({ output: '{}' }), dispose: async () => {} }),
    },
    agents: { get: () => undefined },
    sessionQuery: { readSession: async () => ({}) },
    // M1.1-fix：宿主浏览器会话鉴权（connection.requestRejection 语义的假实现）
    ...(withConnection === true ? { connection: { requestRejection: () => undefined } } : {}),
    get: (key) => (key === 'approval' && withApprovalService === true ? { request: async () => 'rejected', overrideOf: () => 'never' } : undefined),
    effect: (fn) => fn(),
    logger: { info: (message) => logs.push(String(message)), warn: (message) => logs.push(String(message)) },
    inject: (dependencies, callback) => {
      if (Array.isArray(dependencies) && dependencies.includes('webServer') && webServer !== undefined) {
        callback({ webServer, effect: (fn) => fn() })
      } else if (Array.isArray(dependencies) && dependencies.includes('connection') && connectionViaInject === true) {
        // M1.1-fix2：模拟 Cordis「未静态注入的服务经动态 inject 提供」（真机回归：`ctx.connection` 直接读不到）
        callback({ connection: { requestRejection: () => undefined }, effect: (fn) => fn() })
      }
      return () => {}
    },
    ...(webServer !== undefined ? { webServer } : {}),
  }
  // M1.1 默认开启（2026-11-13 用户裁决 B'；宿主鉴权绑定版本）；需要验证通道行为的用例显式开启。
  // 显式 humanUiEnabled=false 的用例走 panelConfig（回到 M1 host-only）。
  apply(ctx, {
    engine: 'flow-core',
    nodeTimeoutMs: 5000,
    anchorEnabled: false,
    ...(includeHumanUi === true ? { humanUiEnabled: true } : {}),
    ...panelConfig,
  })
  return { tools, logs, routes }
}

function makeFakeWebServer(routes) {
  return {
    register(route) {
      routes.push(route)
      return () => {
        routes.length = 0
      }
    },
  }
}

test('[M1.1/apply] 装配：4 件套工具不变 + 路由注册 + GET /gates 就绪（channel=plugin-ui）', async () => {
  const routes = []
  const { tools, logs } = makeApplyCtx({ webServer: makeFakeWebServer(routes) })
  assert.ok(tools.has('flow_run') && tools.has('flow_status') && tools.has('flow_resume') && tools.has('flow_list'), '工具面必须仍是 4 件套')
  assert.equal(routes.length, 1)
  assert.equal(routes[0].path, PANEL_ROUTE_PATH)
  assert.equal(typeof routes[0].handler, 'function')
  const result = await call(routes[0].handler, { url: '/flow-panel/gates' })
  assert.equal(result.statusCode, 200, result.body)
  assert.equal(result.json.channel, 'plugin-ui')
  assert.deepEqual(result.json.gates, [])
  assert.equal(result.headers['set-cookie'], undefined, 'GET /gates 不得下发 Set-Cookie（无 Cookie 令牌模型）')
  assert.match(result.json.csrfToken, TOKEN_RE)
  assert.ok(logs.some((line) => line.includes('humanUi=on')), `日志应含 humanUi=on：${logs.join(' | ')}`)
})

test('[M1.1/apply] humanUiEnabled=false → channel=disabled（回 M1 host-only，可见降级）', async () => {
  const routes = []
  const { logs } = makeApplyCtx({ webServer: makeFakeWebServer(routes), panelConfig: { humanUiEnabled: false } })
  const result = await call(routes[0].handler, { url: '/flow-panel/gates' })
  assert.equal(result.statusCode, 200)
  assert.equal(result.json.channel, 'disabled')
  assert.ok(logs.some((line) => line.includes('humanUi=disabled')), `日志应含 humanUi=disabled：${logs.join(' | ')}`)
})

test("[M1.1/apply] 默认开启（B' 裁决）：未显式配置 humanUiEnabled + 宿主鉴权可用 → channel=plugin-ui", async () => {
  const routes = []
  const { logs } = makeApplyCtx({ webServer: makeFakeWebServer(routes), includeHumanUi: false })
  const result = await call(routes[0].handler, { url: '/flow-panel/gates' })
  assert.equal(result.statusCode, 200)
  assert.equal(result.json.channel, 'plugin-ui', "B' 裁决：修复后版本默认开启（宿主鉴权绑定）")
  assert.equal(result.headers['set-cookie'], undefined, '默认开启时已认证浏览器会话取得一次性令牌（无 Set-Cookie）')
  assert.match(result.json.csrfToken, TOKEN_RE)
  assert.ok(logs.some((line) => line.includes('humanUi=on')), `日志应含 humanUi=on：${logs.join(' | ')}`)
})

test("[M1.1/apply] 默认开启（B' 裁决）但宿主鉴权缺失 → 通道禁用（fail-closed，默认开启不削弱安全姿态）", async () => {
  const routes = []
  const { logs } = makeApplyCtx({ webServer: makeFakeWebServer(routes), includeHumanUi: false, withConnection: false })
  const result = await call(routes[0].handler, { url: '/flow-panel/gates' })
  assert.equal(result.statusCode, 200)
  assert.equal(result.json.channel, 'disabled', '无宿主浏览器会话鉴权 → 必须禁用（绝不降级为无鉴权 UI）')
  assert.equal(result.json.csrfToken, null)
  assert.equal(result.headers['set-cookie'], undefined, '禁用时不得下发任何浏览器凭据')
  assert.ok(
    logs.some((line) => line.includes('humanUi=disabled(no-host-auth)') || line.includes('requestRejection 不可用') || line.includes('connection 服务当前未就绪')),
    `日志应说明宿主鉴权缺失：${logs.join(' | ')}`,
  )
})

test('[M1.1/apply/fix2] 宿主 connection 仅经动态 ctx.inject 提供（Cordis 静态未注入，真机回归）→ 通道就绪', async () => {
  const routes = []
  // 真机失败模式：ctx 上**直接读不到** connection（未静态 inject），只能靠 ctx.inject(['connection']) 拿到。
  const { logs } = makeApplyCtx({ webServer: makeFakeWebServer(routes), withConnection: false, connectionViaInject: true })
  const result = await call(routes[0].handler, { url: '/flow-panel/gates' })
  assert.equal(result.statusCode, 200, result.body)
  assert.equal(result.json.channel, 'plugin-ui', '动态注入到 connection 后通道必须就绪（否则真机恒 disabled）')
  assert.equal(result.headers['set-cookie'], undefined, '无 Set-Cookie（无 Cookie 令牌模型）')
  assert.match(result.json.csrfToken, TOKEN_RE)
  assert.ok(logs.some((line) => line.includes('动态注入')), `日志应记录动态注入就绪：${logs.join(' | ')}`)
})

test('[M1.1/apply] 宿主 connection 缺失 + humanUiEnabled=true → 通道禁用（fail-closed，不静默降级为无鉴权 UI）', async () => {
  const routes = []
  const { logs } = makeApplyCtx({ webServer: makeFakeWebServer(routes), includeHumanUi: true, withConnection: false })
  const result = await call(routes[0].handler, { url: '/flow-panel/gates' })
  assert.equal(result.statusCode, 200)
  assert.equal(result.json.channel, 'disabled', '无宿主浏览器会话鉴权 → 插件 UI 通道必须禁用（M1.1-fix）')
  assert.equal(result.headers['set-cookie'], undefined)
  assert.ok(
    logs.some((line) => line.includes('humanUi=disabled(no-host-auth)') || line.includes('requestRejection 不可用')),
    `日志应说明宿主鉴权缺失：${logs.join(' | ')}`,
  )
})

// ===================== ⑦ client.js 契约（源码级；渲染真机验证另列） =====================

test('[M1.1/client] client.js：唯一 decide POST（带 CSRF）+ 待办/badge/模态锚点 + 无危险渲染', () => {
  const source = fs.readFileSync(new URL('../client.js', import.meta.url), 'utf8')
  // 唯一写请求：decide POST（与 A65 同口径；A65 在 panel 测试中锁定）
  const postSites = source.match(/method:\s*['"]POST['"]/g) ?? []
  assert.equal(postSites.length, 1, `唯一写请求只允许 1 处 POST（实际 ${postSites.length}）`)
  assert.match(source, /\/flow-panel\/gates\//, 'POST 目标必须是 /flow-panel/gates/<gateId>/decide')
  assert.match(source, /x-flow-pui-csrf/i, 'decide 必须携带 CSRF 头')
  assert.match(source, /credentials:\s*'same-origin'/, '凭据必须同源携带 Cookie')
  // M1.1 UI 契约锚点（缺一即 UI 功能不完整）
  assert.match(source, /GATES_PATH/, '必须有待办列表路径常量')
  assert.match(source, /refreshGates/, '必须有待办刷新')
  assert.match(source, /startGatesWatch/, '必须有入口 badge 轮询')
  assert.match(source, /pendingGateCount/, '必须有待办数量（badge）')
  assert.match(source, /待办（/, '右栏必须有待办区标题')
  assert.match(source, /prompt 全文/, '模态必须显示 prompt 全文')
  assert.match(source, /amendVarWhitelist/, '模态必须按 amendVarWhitelist 渲染 amend 输入')
  assert.match(source, /remainingMs/, '模态必须显示剩余时间/倒计时')
  assert.match(source, /timeoutHint|onTimeout/, '模态必须显示超时后果')
  assert.match(source, /csrfToken/, '必须保存 GET /gates 下发的 CSRF token')
  assert.match(source, /nonce/, 'decide 请求体必须携带一次性 nonce')
  assert.match(source, /E_GATE_ALREADY_DECIDED/, '重复提交必须按"已裁决"提示处理（不崩溃）')
  assert.match(source, /gatesChannel/, '必须处理 channel=disabled 降级')
  // 危险渲染/执行仍禁止
  for (const forbidden of [
    /dangerouslySetInnerHTML/,
    /\binnerHTML\b/,
    /insertAdjacentHTML/,
    /\beval\s*\(/,
    /\bnew\s+Function\b/,
    /\bflow_run\b/,
    /\bflow_resume\b/,
    /\bbuildEntry\b/,
    /appendPluginRecord/,
  ]) {
    assert.equal(forbidden.test(source), false, `client.js 不得包含 ${forbidden}`)
  }
})

// ===================== ⑧ 真机前半程离线演练（真实 apply + flow_run 工具面 + 真机夹具 + 真机校验脚本） =====================

/** 离线演练 ctx：真实 apply 装配 + 宿主鉴权（header 模拟签名 Cookie 校验）+ 可跑 session 节点的假 subagents。 */
function makeDryRunCtx({ workspace, routes, storageDir, logs }) {
  const tools = new Map()
  const subagentCalls = []
  const ctx = {
    tools: {
      register(definition) {
        tools.set(definition.name, definition)
        return () => tools.delete(definition.name)
      },
    },
    subagents: {
      list: () => ['spawn'],
      getProvider: (name) => (name === 'spawn' ? { name: 'spawn' } : undefined),
      async startActivation(request) {
        const text = Array.isArray(request?.prompt)
          ? request.prompt.map((block) => (block && typeof block.text === 'string' ? block.text : '')).join('\n')
          : ''
        subagentCalls.push({ label: request?.label, text })
        const structured = /preview/i.test(text) ? { preview: 'm11-upstream-ok' } : { done: true }
        return {
          childId: `child-m11-dry-${subagentCalls.length}`,
          result: Promise.resolve({ output: JSON.stringify(structured), structured, stopReason: 'completed' }),
          dispose: async () => {},
        }
      },
    },
    agents: { get: () => undefined },
    sessionQuery: { readSession: async () => ({}) },
    // 模拟宿主 `connection.requestRejection`：仅带"已认证浏览器"标记的请求通过（模型裸 HTTP 无此标记）
    connection: { requestRejection: (req) => (req?.headers?.['x-test-host-auth'] === 'ok' ? undefined : 401) },
    effect: (fn) => fn(),
    logger: { info: (message) => logs.push(String(message)), warn: (message) => logs.push(String(message)) },
    inject: (dependencies, callback) => {
      if (Array.isArray(dependencies) && dependencies.includes('webServer')) {
        callback({ webServer: makeFakeWebServer(routes), effect: (fn) => fn() })
      }
      return () => {}
    },
    webServer: makeFakeWebServer(routes),
    workingDirectory: { get: () => workspace, defaultDirectory: workspace },
  }
  apply(ctx, {
    engine: 'flow-core',
    storageDir,
    anchorEnabled: false,
    humanUiEnabled: true,
    nodeTimeoutMs: 30_000,
  })
  return { tools, subagentCalls }
}

// 注：真机账本校验用例（依赖内部 evidence/m1/M1.1/realmachine/ 校验脚本与真机夹具）不随本仓库发布。
