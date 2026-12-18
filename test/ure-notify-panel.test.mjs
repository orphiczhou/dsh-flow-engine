/**
 * URE T-U14a（P0）· 通知区只读列表（Host 路由 + 右栏卡片）——插件离线用例。
 *
 * 依据：`docs/19` §4 P-8（任务行）、§4 T-U14a 用例映射 U-14-a/b/c、U-401-a/b/c、R1/R3/R6；
 * `docs/21` §2（通知中心读面）、§6（插件人工决策 UI 通道）；`docs/16` U-R14/U-R14a（卡片字段
 * 白名单与反钓鱼边界）；任务书 `tmp/ure-t-u14a/lead-brief.md` §4。
 *
 * 分四段：
 *   ① 路由与卡片投影（假中心 + 真 createUiAuth）：R3 排序 / 空列表 / settled 过滤 / 401/403/503 /
 *      白名单（令牌类键不透出）/ 截断 / 只读方法闸 / 永不抛 / R6 冒烟（真 createGateCenter.items() 形状）；
 *   ② R1 挂载演练：真 createPanelRequestHandler（不改 index.js）+ 本模块子分发 —— 401 不进中心、
 *      放行 200、面板既有路由不受影响；
 *   ③ U-29-a 注入样本全链路（假中心 → listPayload → client.js noticeCardView）：
 *      元素树无 script/img/svg、无原始标记 props、文本节点逐字相等、序列化（转义后）无未转义危险片段；
 *   ④ U-29-b 静态契约（client.js 源码，镜像 A65 关键行 + 通知段新增行）+ exports.__noticeArea 测试缝。
 *
 * 口径：本文件不改 lib/gate-center.js / index.js / lib/human-ui-port.js（只读引用）；真机渲染未验。
 */
import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { EventEmitter } from 'node:events'

import {
  GATE_CENTER_ROUTES,
  createGateCenterRoutes,
  noticeCardOf,
  orderCards,
} from '../lib/gate-center-routes.js'
import { createUiAuth } from '../lib/human-ui-port.js'
import { createPanelRequestHandler } from '../index.js'
import { createGateCenter } from '../lib/gate-center.js'

const TEST_DIR = path.dirname(fileURLToPath(import.meta.url))
const CLIENT_PATH = path.join(TEST_DIR, '..', 'client.js')
const ROUTES_PATH = path.join(TEST_DIR, '..', 'lib', 'gate-center-routes.js')

/** 注入时钟（确定性：remainingMs/updatedAt 都从它派生）。 */
const BASE_NOW = 1_700_000_000_000
const nowOf = () => BASE_NOW

/** A65 同款 14 个 live 主题 token（client.js TOKENS 表；静态段④复用）。 */
const LIVE_THEME_TOKENS = [
  '--dsw-alias-bg-base',
  '--dsw-alias-bg-layer-1',
  '--dsw-alias-bg-layer-2',
  '--dsw-alias-bg-overlay',
  '--dsw-alias-border-l1',
  '--dsw-alias-border-l2',
  '--dsw-alias-brand-primary',
  '--dsw-alias-label-primary',
  '--dsw-alias-label-secondary',
  '--dsw-alias-state-error-primary',
  '--dsw-alias-state-idle-primary',
  '--dsw-alias-state-success-primary',
  '--dsw-alias-state-warn-primary',
  '--dsw-specific-sidebar-fill',
]

// ===================== HTTP 夹具（m1-human-ui-port.test.mjs 同款形状） =====================

function makeReq(options = {}) {
  const req = new EventEmitter()
  req.method = options.method ?? 'GET'
  req.url = options.url ?? '/flow-panel/gate-center/items'
  req.headers = { host: options.host ?? '127.0.0.1:10721' }
  if (options.secFetchSite !== undefined && options.secFetchSite !== null) {
    req.headers['sec-fetch-site'] = options.secFetchSite
  }
  req.destroy = () => {}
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

// ===================== 中心 / 鉴权夹具 =====================

/** 假宿主浏览器会话鉴权（`ctx.connection.requestRejection` 语义；m1-human-ui-port 同款）。 */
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

/**
 * 假中心：只提供 items() 读面（深拷贝，模仿真中心语义），可计数、可抛错。
 * 记录里预埋「不应泄漏」的令牌/digest 类字段——真实中心构造期即不存令牌，这里是防御性负例。
 */
function fakeCenter(records, options = {}) {
  const state = { itemsCalls: 0 }
  const center = {
    items() {
      state.itemsCalls += 1
      if (options.throwOnItems) throw new Error('E_TEST_CENTER_BROKEN')
      return structuredClone(records)
    },
  }
  return { center, state }
}

function pendingRecord(overrides = {}) {
  return {
    eventId: 'EVT-001',
    kind: 'approval',
    title: '标题一',
    body: '正文一',
    urgency: 'normal',
    deadline: BASE_NOW + 120_000,
    ttl: 3_600_000,
    choices: [
      { id: 'approve', label: '批准', intent: 'approve' },
      { id: 'reject', label: '驳回', intent: 'reject' },
    ],
    payload: { gateId: 'G-R-0001-g-1', attempt: 1 },
    replyTo: 'R-0001/g-1',
    source: { engine: 'dag', runId: 'R-0001', nodeId: 'g-1', path: 'R-0001/g-1' },
    dedupKey: 'DK-001',
    publishedAt: BASE_NOW - 1000,
    status: 'pending',
    // 白名单负例：这些键绝不允许出现在响应里（真实中心不存令牌；防御投影过滤）。
    capability: 'pub-LEAK-should-not-appear',
    settleCapability: 'stl-LEAK-should-not-appear',
    writerCapability: 'wrt-LEAK-should-not-appear',
    payloadDigest: 'dg-LEAK-should-not-appear',
    requestDigest: 'dg-LEAK-should-not-appear',
    settleFingerprint: 'fp-LEAK-should-not-appear',
    sessionId: '11111111-1111-4111-8111-111111111111',
    ...overrides,
  }
}

/** 卡片白名单键集（任务书 R6 契约；逐键断言「不缺也不多」）。 */
const CARD_KEYS = [
  'body',
  'choices',
  'consequence',
  'deadline',
  'eventId',
  'gateId',
  'kind',
  'publishedAt',
  'replyTo',
  'remainingMs',
  'source',
  'title',
  'truncated',
  'ttl',
  'urgency',
]

function makeRoutes(records, { hostAuthOptions = {}, centerOptions = {}, routeOptions = {} } = {}) {
  const hostAuth = fakeHostAuth(hostAuthOptions)
  const uiAuth = createUiAuth({ hostAuth })
  const { center, state } = fakeCenter(records, centerOptions)
  const routes = createGateCenterRoutes({ center, uiAuth, now: nowOf, ...routeOptions })
  return { routes, hostAuth, uiAuth, center, centerState: state }
}

// ===================== ① 路由与卡片投影 =====================

test('[T-U14a] GATE_CENTER_ROUTES：单条 GET /flow-panel/gate-center/items，冻结', () => {
  assert.equal(Object.isFrozen(GATE_CENTER_ROUTES), true)
  assert.equal(GATE_CENTER_ROUTES.length, 1)
  assert.equal(GATE_CENTER_ROUTES[0].method, 'GET')
  assert.equal(GATE_CENTER_ROUTES[0].path, '/flow-panel/gate-center/items')
  assert.equal(Object.isFrozen(GATE_CENTER_ROUTES[0]), true)
})

test('[U-14-a] 3 条待办 → 200：字段齐全（键集恰好为白名单）、排序 high→deadline 近→publishedAt 早、count/channel/updatedAt/remainingMs、响应头', async () => {
  const a = pendingRecord({ eventId: 'EVT-A', deadline: BASE_NOW + 120_000, publishedAt: BASE_NOW - 3000 })
  const b = pendingRecord({ eventId: 'EVT-B', urgency: 'high', deadline: BASE_NOW + 300_000, publishedAt: BASE_NOW - 2000 })
  const c = pendingRecord({ eventId: 'EVT-C', deadline: BASE_NOW + 60_000, publishedAt: BASE_NOW - 1000 })
  const { routes } = makeRoutes([a, b, c])
  const result = await call(routes.handleItems, {})
  assert.equal(result.statusCode, 200, result.body)
  assert.equal(result.json.ok, true)
  assert.equal(result.json.channel, 'plugin-ui')
  assert.equal(result.json.count, 3)
  assert.equal(result.json.updatedAt, new Date(BASE_NOW).toISOString())
  // 排序：B(high) → C(deadline 60s) → A(deadline 120s)
  assert.deepEqual(
    result.json.items.map((item) => item.eventId),
    ['EVT-B', 'EVT-C', 'EVT-A'],
  )
  const card = result.json.items[0]
  assert.deepEqual(Object.keys(card).sort(), CARD_KEYS.slice().sort())
  assert.deepEqual(Object.keys(card.source).sort(), ['engine', 'nodeId', 'path', 'runId'])
  assert.deepEqual(Object.keys(card.choices[0]).sort(), ['id', 'intent', 'label'])
  assert.equal(card.eventId, 'EVT-B')
  assert.equal(card.urgency, 'high')
  assert.equal(card.deadline, BASE_NOW + 300_000)
  assert.equal(card.remainingMs, 300_000)
  assert.equal(card.gateId, 'G-R-0001-g-1')
  assert.equal(card.source.runId, 'R-0001')
  assert.equal(card.source.engine, 'dag')
  assert.equal(card.truncated, false)
  assert.equal(card.consequence, '可选：批准 / 驳回')
  // 响应头：JSON + no-store + nosniff；无 ACAO、无 Set-Cookie
  assert.match(result.headers['content-type'], /^application\/json/)
  assert.equal(result.headers['cache-control'], 'no-store')
  assert.equal(result.headers['x-content-type-options'], 'nosniff')
  assert.equal(result.headers['access-control-allow-origin'], undefined)
  assert.equal(result.headers['set-cookie'], undefined)
})

test('[U-14-b] 空通知 → 200 items=[] count=0', async () => {
  const { routes } = makeRoutes([])
  const result = await call(routes.handleItems, {})
  assert.equal(result.statusCode, 200, result.body)
  assert.equal(result.json.ok, true)
  assert.deepEqual(result.json.items, [])
  assert.equal(result.json.count, 0)
})

test('[U-14-c] settled / 无 status / 非对象混入 → 只含 pending', async () => {
  const settled = pendingRecord({ eventId: 'EVT-SETTLED', status: 'settled' })
  const noStatus = pendingRecord({ eventId: 'EVT-NOSTATUS' })
  delete noStatus.status
  const records = [pendingRecord({ eventId: 'EVT-1' }), settled, noStatus, 42, null]
  const { routes } = makeRoutes(records)
  const result = await call(routes.handleItems, {})
  assert.equal(result.statusCode, 200)
  assert.deepEqual(
    result.json.items.map((item) => item.eventId),
    ['EVT-1'],
  )
  assert.equal(result.json.count, 1)
})

test('[U-401-a] hostGate 401 → 401 {ok:false,error}；无条目/无令牌类字段；中心读面零调用；无 Set-Cookie', async () => {
  const { routes, centerState } = makeRoutes([pendingRecord()], { hostAuthOptions: { ok: false, status: 401 } })
  const result = await call(routes.handleItems, {})
  assert.equal(result.statusCode, 401)
  assert.equal(result.json.ok, false)
  assert.equal(result.json.error.code, 'E_PUI_HOST_UNAUTHENTICATED')
  assert.equal(typeof result.json.error.message, 'string')
  assert.equal(result.json.items, undefined)
  assert.equal(result.json.csrfToken, undefined)
  assert.equal(result.json.token, undefined)
  assert.equal(result.headers['set-cookie'], undefined)
  assert.equal(centerState.itemsCalls, 0, '401 时中心读面必须零调用')
})

test('[U-401-b] uiAuth 缺失 / hostGate 非函数 → 503 且零中心访问', async () => {
  const { center, state } = fakeCenter([pendingRecord()])
  const missing = createGateCenterRoutes({ center, now: nowOf })
  const resultMissing = await call(missing.handleItems, {})
  assert.equal(resultMissing.statusCode, 503)
  assert.equal(resultMissing.json.error.code, 'E_PUI_UNAVAILABLE')
  assert.equal(resultMissing.json.items, undefined)
  assert.equal(state.itemsCalls, 0)

  const broken = createGateCenterRoutes({ center, uiAuth: {}, now: nowOf })
  const resultBroken = await call(broken.handleItems, {})
  assert.equal(resultBroken.statusCode, 503)
  assert.equal(resultBroken.json.error.code, 'E_PUI_UNAVAILABLE')
  assert.equal(state.itemsCalls, 0, 'uiAuth 非法时中心读面必须零调用')
})

test('[U-401-c] 403 / 503 原样透出（E_FORBIDDEN / E_PUI_HOST_AUTH_UNAVAILABLE），均零中心访问', async () => {
  const forbidden = makeRoutes([pendingRecord()], { hostAuthOptions: { ok: false, status: 403 } })
  const resultForbidden = await call(forbidden.routes.handleItems, {})
  assert.equal(resultForbidden.statusCode, 403)
  assert.equal(resultForbidden.json.error.code, 'E_FORBIDDEN')
  assert.equal(forbidden.centerState.itemsCalls, 0)

  const unavailable = makeRoutes([pendingRecord()], { hostAuthOptions: { ok: false, status: 503 } })
  const resultUnavailable = await call(unavailable.routes.handleItems, {})
  assert.equal(resultUnavailable.statusCode, 503)
  assert.equal(resultUnavailable.json.error.code, 'E_PUI_HOST_AUTH_UNAVAILABLE')
  assert.equal(unavailable.centerState.itemsCalls, 0)
})

test('[R6 白名单] 能力令牌/digest/sessionId/payload 其余字段一律不出现在响应', async () => {
  const secretRecord = pendingRecord({
    payload: { gateId: 'G-R-SECRET-g-1', attempt: 1, nodeOutput: 'payload-extra-secret' },
  })
  const { routes } = makeRoutes([secretRecord])
  const result = await call(routes.handleItems, {})
  assert.equal(result.statusCode, 200)
  const text = JSON.stringify(result.json)
  for (const leak of [
    'LEAK-should-not-appear',
    'capability',
    'settleFingerprint',
    'payloadDigest',
    'requestDigest',
    'sessionId',
    'payload-extra-secret',
  ]) {
    assert.equal(text.includes(leak), false, `响应不得包含 ${leak}`)
  }
  assert.equal(result.json.items[0].gateId, 'G-R-SECRET-g-1')
  assert.equal('status' in result.json.items[0], false, '记录内部 status 不在卡片白名单')
})

test('[R6 截断] title 500 → 200+…；body 5000 → 2000+…；truncated:true；consequence 同步截断', async () => {
  const long = pendingRecord({
    eventId: 'EVT-LONG',
    title: '标'.repeat(500),
    body: '文'.repeat(5000),
    consequence: '果'.repeat(5000),
    choices: [],
  })
  const { routes } = makeRoutes([long])
  const result = await call(routes.handleItems, {})
  assert.equal(result.statusCode, 200)
  const card = result.json.items[0]
  assert.equal(card.title.length, 201, 'title = 200 字符 + …')
  assert.ok(card.title.endsWith('…'))
  assert.equal(card.body.length, 2001, 'body = 2000 字符 + …')
  assert.ok(card.body.endsWith('…'))
  assert.equal(card.consequence.length, 2001)
  assert.equal(card.truncated, true)
})

test('[R3 只读] POST/PUT/HEAD → 405 E_METHOD_NOT_ALLOWED + Allow: GET 头；源码无 issueToken/authorizeDecide/publish/settle 调用', async () => {
  const { routes, centerState } = makeRoutes([pendingRecord()])
  for (const method of ['POST', 'PUT', 'HEAD']) {
    const result = await call(routes.handleItems, { method })
    assert.equal(result.statusCode, 405, `${method} 必须 405`)
    assert.equal(result.json.error.code, 'E_METHOD_NOT_ALLOWED')
    // RFC 7231 §6.5.5：405 响应必须携带 Allow 头；夹具按大小写不敏感（键归一小写）断言，值恰为 'GET'。
    assert.equal(result.headers.allow, 'GET', `${method} 405 响应须带 Allow: GET 头`)
  }
  assert.equal(centerState.itemsCalls, 0, '非 GET 不得触达中心')

  const source = fs.readFileSync(ROUTES_PATH, 'utf8')
  for (const forbiddenCall of [/\.issueToken\s*\(/, /\.authorizeDecide\s*\(/, /\.publish\s*\(/, /\.settle\s*\(/]) {
    assert.equal(forbiddenCall.test(source), false, `路由模块不得调用 ${forbiddenCall}`)
  }
  assert.equal(
    /['"](?:POST|PUT|DELETE|PATCH)['"]/.test(source),
    false,
    '路由模块不得出现写方法字面量（POST/PUT/DELETE/PATCH）',
  )
})

test('[永不抛] center.items() 抛异常 → 500 E_INTERNAL（无堆栈、无内部细节）；hostGate 抛异常 → 503', async () => {
  const boom = makeRoutes([pendingRecord()], { centerOptions: { throwOnItems: true } })
  const resultBoom = await call(boom.routes.handleItems, {})
  assert.equal(resultBoom.statusCode, 500)
  assert.equal(resultBoom.json.error.code, 'E_INTERNAL')
  assert.equal(resultBoom.json.error.message, '通知区暂不可用')
  assert.equal(resultBoom.body.includes('E_TEST_CENTER_BROKEN'), false, '不得泄漏内部异常细节')
  assert.equal(resultBoom.body.includes('stack'), false)

  const logs = []
  const { center } = fakeCenter([pendingRecord()])
  const throwing = createGateCenterRoutes({
    center,
    uiAuth: {
      hostGate() {
        throw new Error('E_TEST_AUTH_BOOM')
      },
    },
    log: (message) => logs.push(message),
    now: nowOf,
  })
  const resultAuth = await call(throwing.handleItems, {})
  assert.equal(resultAuth.statusCode, 503)
  assert.equal(resultAuth.json.error.code, 'E_PUI_UNAVAILABLE')
  assert.equal(resultAuth.body.includes('E_TEST_AUTH_BOOM'), false)
  assert.ok(logs.some((message) => message.includes('E_TEST_AUTH_BOOM')), '异常只进日志，不进响应')
})

test('[R6 冒烟] 真 createGateCenter.items() 输出形状 → 卡片投影齐（不 import 其内部实现，只读面契约）', async () => {
  const publishToken = 'pub-smoke-0001'
  const engine = { capabilitiesOf: () => ({ publish: publishToken }) }
  const center = createGateCenter({ engineResolver: () => engine, channels: {} })
  center.publish({
    eventId: 'EVT-SMOKE-1',
    source: { engine: 'dag', runId: 'R-SMOKE', nodeId: 'g-1', path: 'R-SMOKE/g-1' },
    payload: { gateId: 'G-R-SMOKE-g-1', attempt: 1 },
    dedupKey: 'DK-SMOKE-1',
    capability: publishToken,
    kind: 'approval',
    title: '真中心冒烟标题',
    body: '真中心冒烟正文',
    urgency: 'high',
    deadline: BASE_NOW + 60_000,
    choices: [{ id: 'approve', label: '批准', intent: 'approve' }],
  })
  const hostAuth = fakeHostAuth()
  const uiAuth = createUiAuth({ hostAuth })
  const routes = createGateCenterRoutes({ center, uiAuth, now: nowOf })
  const result = await call(routes.handleItems, {})
  assert.equal(result.statusCode, 200, result.body)
  assert.equal(result.json.count, 1)
  const card = result.json.items[0]
  assert.deepEqual(Object.keys(card).sort(), CARD_KEYS.slice().sort())
  assert.equal(card.eventId, 'EVT-SMOKE-1')
  assert.equal(card.kind, 'approval')
  assert.equal(card.title, '真中心冒烟标题')
  assert.equal(card.urgency, 'high')
  assert.equal(card.remainingMs, 60_000)
  assert.equal(card.source.runId, 'R-SMOKE')
  assert.equal(card.gateId, 'G-R-SMOKE-g-1')
  assert.equal('status' in card, false)
  assert.equal('dedupKey' in card, false)
  assert.equal('capability' in card, false)
})

test('[R6 缺省] noticeCardOf 缺省值与类型防御：?/unknown/normal/null/[]；orderCards 纯函数不 mutate', () => {
  for (const empty of [{}, null, 42, 'text']) {
    const card = noticeCardOf(empty, { now: nowOf })
    assert.equal(card.eventId, '?')
    assert.equal(card.kind, 'unknown')
    assert.equal(card.urgency, 'normal')
    assert.equal(card.title, '')
    assert.equal(card.body, '')
    assert.equal(card.truncated, false)
    assert.equal(card.deadline, null)
    assert.equal(card.publishedAt, null)
    assert.equal(card.ttl, null)
    assert.equal(card.remainingMs, null)
    assert.deepEqual(card.source, { engine: null, runId: null, nodeId: null, path: null })
    assert.deepEqual(card.choices, [])
    assert.equal(card.consequence, null)
    assert.equal(card.replyTo, null)
    assert.equal(card.gateId, null)
  }
  // 类型防御：非字符串 deadline/urgency 归 null/normal；choices 非数组 → []；非对象条目丢弃。
  const fuzzed = noticeCardOf(
    {
      eventId: 'EVT-FUZZ',
      deadline: 'soon',
      urgency: 42,
      choices: 'nope',
      payload: { gateId: 42, attempt: 1 },
    },
    { now: nowOf },
  )
  assert.equal(fuzzed.deadline, null)
  assert.equal(fuzzed.remainingMs, null)
  assert.equal(fuzzed.urgency, 'normal')
  assert.deepEqual(fuzzed.choices, [])
  assert.equal(fuzzed.gateId, null, 'gateId 非字符串 → null')
  const mixed = noticeCardOf(
    { eventId: 'EVT-MIX', choices: [42, { id: 'a' }, null, { label: 'x' }] },
    { now: nowOf },
  )
  assert.deepEqual(mixed.choices, [
    { id: 'a', label: null, intent: null },
    { id: null, label: 'x', intent: null },
  ])
  assert.equal(mixed.consequence, '可选：x')

  // orderCards：完全相等 → eventId 字典序；返回新数组、不改输入。
  const input = [
    { eventId: 'Z', urgency: 'normal', deadline: null, publishedAt: null },
    { eventId: 'A', urgency: 'normal', deadline: null, publishedAt: null },
  ]
  const ordered = orderCards(input)
  assert.deepEqual(ordered.map((item) => item.eventId), ['A', 'Z'])
  assert.deepEqual(input.map((item) => item.eventId), ['Z', 'A'], 'orderCards 不得 mutate 输入')
})

// ===================== ② R1 挂载演练（不改 index.js：子分发模式 = T-U13 的挂载形状） =====================

test('[R1 挂载演练] 真 createPanelRequestHandler + 真 uiAuth：401 不进中心；放行 → 200；面板既有路由不受影响', async () => {
  const hostAuth = fakeHostAuth({ ok: false, status: 401 })
  const uiAuth = createUiAuth({ hostAuth })
  const { center, state } = fakeCenter([pendingRecord()])
  const routes = createGateCenterRoutes({ center, uiAuth, now: nowOf })
  const panel = createPanelRequestHandler({
    config: { panelPollMs: 1500 },
    log: () => {},
    panelView: {
      listRuns: async () => ({ ok: false, statusCode: 503, code: 'E_STUB', message: 'stub' }),
      readRun: async () => ({ ok: false, statusCode: 503, code: 'E_STUB', message: 'stub' }),
      readEvents: async () => ({ ok: false, statusCode: 503, code: 'E_STUB', message: 'stub' }),
    },
    getHostCwd: async () => ({ cwd: null, source: null }),
    humanUiPort: null,
    uiAuth,
  })
  /** 模拟 index.js 的面板处理器把通知路由挂在前（T-U13 落 index.js 时的同形状）。 */
  async function dispatcher(req, res) {
    const pathname = String(req.url ?? '').split('?')[0]
    if (pathname === '/flow-panel/gate-center/items') return routes.handleItems(req, res)
    return panel(req, res)
  }

  const denied = await call(dispatcher, { url: '/flow-panel/gate-center/items' })
  assert.equal(denied.statusCode, 401)
  assert.equal(denied.json.error.code, 'E_PUI_HOST_UNAUTHENTICATED')
  assert.equal(state.itemsCalls, 0, '未认证 → 中心零访问')

  hostAuth.state.ok = true
  const allowed = await call(dispatcher, { url: '/flow-panel/gate-center/items' })
  assert.equal(allowed.statusCode, 200, allowed.body)
  assert.equal(allowed.json.count, 1)
  assert.equal(allowed.json.channel, 'plugin-ui')
  assert.equal(state.itemsCalls, 1)

  // 面板既有路由不受影响：/gates 在 humanUiPort=null 时按面板自身语义降级（channel disabled），不经通知路由。
  const gates = await call(dispatcher, { url: '/flow-panel/gates' })
  assert.equal(gates.statusCode, 200)
  assert.equal(gates.json.ok, true)
  assert.equal(gates.json.channel, 'disabled')
  assert.equal(gates.json.items, undefined, '面板路由不得返回通知载荷')
  assert.equal(state.itemsCalls, 1, '面板路由不触达通知中心')
})

// ===================== ③ U-29-a 注入样本全链路（client.js 通知区视图） =====================

/** 注入样本（任务书 §4）：覆盖 <img>/<script>/<svg>/<iframe>/javascript: URL 五类。 */
const INJECT_TITLE = '<img src=x onerror=alert(1)>'
const INJECT_BODY = '"><script>alert(2)</script>'
const INJECT_LABEL = 'javascript:alert(3)'
const INJECT_PATH = "'</a><svg/onload=alert(4)>'"
const INJECT_RUNID = '<iframe src=x onload=alert(5)>'

const HTML_ESCAPES = { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }
const escapeHtmlText = (text) => String(text).replace(/[&<>"]/g, (char) => HTML_ESCAPES[char])

function makeFakeH() {
  return function h(tag, props) {
    const children = []
    for (let index = 2; index < arguments.length; index += 1) children.push(arguments[index])
    return { tag, props: props === null || props === undefined ? {} : props, children }
  }
}

function walkTree(node, visit) {
  if (node === null || node === undefined || typeof node !== 'object') return
  if (Array.isArray(node)) {
    for (const child of node) walkTree(child, visit)
    return
  }
  visit(node)
  for (const child of node.children) walkTree(child, visit)
}

function serializeTree(node) {
  if (node === null || node === undefined || node === false) return ''
  if (Array.isArray(node)) return node.map(serializeTree).join('')
  if (typeof node === 'string' || typeof node === 'number') return escapeHtmlText(node)
  const attrs = Object.entries(node.props)
    .filter(([, value]) => value !== undefined && value !== null)
    .map(([key, value]) => {
      const text = typeof value === 'object' ? escapeHtmlText(JSON.stringify(value)) : escapeHtmlText(String(value))
      return ` ${key}="${text}"`
    })
    .join('')
  return `<${node.tag}${attrs}>${node.children.map(serializeTree).join('')}</${node.tag}>`
}

function collectText(node, out) {
  if (node === null || node === undefined || typeof node !== 'object') return
  if (Array.isArray(node)) {
    for (const child of node) collectText(child, out)
    return
  }
  for (const child of node.children) {
    if (typeof child === 'string' || typeof child === 'number') out.push(String(child))
    else collectText(child, out)
  }
}

/** 加载 client.js bundle（零构建 factory；不依赖浏览器/React）。 */
function loadClientExports() {
  const source = fs.readFileSync(CLIENT_PATH, 'utf8')
  const defs = []
  const fakeWindow = { __ModuleLoader__: { load(def) { defs.push(def) } } }
  new Function('window', source)(fakeWindow)
  assert.equal(defs.length, 1)
  assert.equal(defs[0].id, '@local/dsh-flow-engine')
  const exports = defs[0].factory(() => null)
  assert.equal(typeof exports.apply, 'function')
  return exports
}

test('[U-29-a] 注入样本全链路（假中心 → listPayload → noticeCardView）：树无 script/img/svg 元素、无原始标记 props、文本节点逐字相等', async () => {
  const injection = pendingRecord({
    eventId: 'EVT-INJECT',
    title: INJECT_TITLE,
    body: INJECT_BODY,
    choices: [{ id: 'c1', label: INJECT_LABEL, intent: 'approve' }],
    source: { engine: 'dag', runId: INJECT_RUNID, nodeId: 'g-1', path: INJECT_PATH },
  })
  const { routes } = makeRoutes([injection])
  const result = await call(routes.handleItems, {})
  assert.equal(result.statusCode, 200)
  assert.equal(result.json.count, 1)
  const card = result.json.items[0]

  const exports = loadClientExports()
  assert.equal(typeof exports.__noticeArea?.noticeCardView, 'function')
  const h = makeFakeH()
  const tree = exports.__noticeArea.noticeCardView(card, h, {}, 'k-inject')

  // ① 元素树：标签闭集 {div, span}——永不创建 script/img/svg/iframe/button（卡片无提交语义）。
  const tags = []
  walkTree(tree, (node) => tags.push(node.tag))
  for (const tag of tags) {
    assert.ok(
      tag === 'div' || tag === 'span',
      `通知卡片只允许 div/span 元素，实际出现 <${tag}>`,
    )
  }

  // ② props：无原始标记类 prop、无事件 prop、无 URL prop；字符串 prop 值不含 javascript: 协议。
  walkTree(tree, (node) => {
    for (const [key, value] of Object.entries(node.props)) {
      assert.equal(
        ['innerHTML', 'dangerouslySetInnerHTML', 'outerHTML', 'insertAdjacentHTML'].includes(key),
        false,
        `不得出现原始标记 prop：${key}`,
      )
      assert.equal(/^on[A-Z]/.test(key), false, `通知卡片不得带事件 prop：${key}`)
      assert.equal(key === 'href' || key === 'src', false, `通知卡片不得带 URL prop：${key}`)
      if (typeof value === 'string') {
        assert.equal(/javascript:/i.test(value), false, `prop 值不得含 javascript: 协议：${value}`)
      }
    }
  })

  // ③ 文本节点逐字相等（不丢字符、不转义、不拼接进标记串）。
  const texts = []
  collectText(tree, texts)
  const joined = texts.join('\u0000')
  for (const sample of [INJECT_TITLE, INJECT_BODY, INJECT_LABEL, INJECT_PATH, INJECT_RUNID]) {
    assert.equal(joined.includes(sample), true, `注入样本必须逐字保留在文本节点中：${sample}`)
  }

  // ④ 序列化（文本子节点按 DOM textContent→序列化语义转义）：不得出现未转义的 <script/<img/<svg/<iframe。
  const html = serializeTree(tree)
  for (const raw of ['<script', '<img', '<svg', '<iframe']) {
    assert.equal(html.includes(raw), false, `序列化输出不得出现未转义的 ${raw}`)
  }
  // 序列化里只允许 div/span 标签（onerror=/onload= 只可能出现在标签属性位——标签闭集排除之）。
  assert.doesNotMatch(html, /<(?!\/?(?:div|span)\b)[a-zA-Z]/, '序列化输出不得出现 div/span 之外的标签')
  assert.ok(html.includes('&lt;img src=x onerror=alert(1)&gt;'), '注入样本以转义形态出现在文本中')

  // ⑤ 引擎来源字段（engine）也经文本子节点逐字可见。
  assert.equal(joined.includes('dag'), true)
})

// ===================== ④ U-29-b 静态契约（client.js 源码） =====================

test('[U-29-b] client.js 静态：无危险渲染字面量；唯一 POST 不变；通知取数只 GET；14 token；可解析；通知段与生产路径同款', () => {
  const source = fs.readFileSync(CLIENT_PATH, 'utf8')
  assert.doesNotThrow(() => new Function(source), 'client.js 必须是可解析的纯 JS')

  // 镜像 A65 关键行（含注释级红线）。
  for (const forbidden of [
    /dangerouslySetInnerHTML/,
    /\binnerHTML\b/,
    /insertAdjacentHTML/,
    /\bouterHTML\b/,
    /document\.body/,
    /document\.head/,
    /\beval\s*\(/,
    /\bnew\s+Function\b/,
    /createElement\(\s*['"]script/,
  ]) {
    assert.equal(forbidden.test(source), false, `client.js 不得包含 ${forbidden}`)
  }
  assert.equal(/method:\s*['"](?:PUT|DELETE|PATCH)/i.test(source), false)
  const postSites = source.match(/method:\s*['"]POST['"]/g) ?? []
  assert.equal(postSites.length, 1, `唯一写请求仍只允许 1 处 decide POST（实际 ${postSites.length} 处）`)
  assert.equal(/^\s*export\s/m.test(source), false, '零构建 bundle 不得使用 ESM export')
  assert.equal(/\bimport\s+.*from\s+/.test(source), false, '不得 import 任何模块')

  // 通知段新增行：取数路径字面量 + 只经 jsonGet（GET）；测试缝存在。
  assert.ok(source.includes('/flow-panel/gate-center/items'), '通知取数路径必须是冻结字面量')
  assert.match(source, /jsonGet\(NOTICE_PATH, signal\)/, '通知取数只走 jsonGet（GET + same-origin + abort）')
  assert.match(source, /refreshNotices/, '控制器必须暴露 refreshNotices')
  assert.match(source, /noticeCardView\(card, h, styles, 'notice-' \+ index\)/, '生产渲染路径必须使用 noticeCardView 同款函数')
  assert.match(source, /exports\.__noticeArea\s*=\s*\{/, '测试缝 exports.__noticeArea 必须存在')

  // 主题 token：只用登记的 14 个 live token。
  const used = new Set(source.match(/--dsw-[a-z0-9-]+/g) ?? [])
  for (const token of used) {
    assert.ok(LIVE_THEME_TOKENS.includes(token), `未登记的自造/过期 token：${token}`)
  }
})

test('[U-29-b] exports.__noticeArea 测试缝：错误文案映射（401/403 → 已认证会话；503 → 鉴权未就绪；其它 → 加载失败）', () => {
  const exports = loadClientExports()
  const { noticeAreaErrorText } = exports.__noticeArea
  assert.equal(noticeAreaErrorText({ status: 401 }), '通知区需要已认证的浏览器会话')
  assert.equal(noticeAreaErrorText({ status: 403 }), '通知区需要已认证的浏览器会话')
  assert.equal(noticeAreaErrorText({ status: 503 }), '通知区暂不可用（宿主鉴权未就绪）')
  assert.equal(noticeAreaErrorText({ status: 500 }), '通知区加载失败')
  assert.equal(noticeAreaErrorText(null), '通知区加载失败')
  assert.equal(noticeAreaErrorText(new Error('boom')), '通知区加载失败')
})
