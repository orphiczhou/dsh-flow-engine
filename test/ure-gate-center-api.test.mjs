// URE/T-U19-P（P-6）插件侧测试：通知中心接口面 lib/gate-center.js
// 契约源：任务书 tmp/ure-t-u19p/lead-brief.md §1.1/§1.2/§4/§5（U-21 / U-26 用例族）
// + Lead 2026-12-08 验收反馈 C1–C6（通道适配器 / settle 新形状 / 返回体收窄 / rejects 上限）。
//
// 用例映射（任务书 §4 + Lead C4）：
//   U-21-x0 配置负例（engineResolver 非函数 → E_USAGE）
//   U-21-a  无令牌 / 空令牌 → E_CAPABILITY_DENIED，items() 空，rejects() 留痕且无令牌明文
//   U-21-b  错令牌（前缀对值错）/ 跨 run 令牌 → E_CAPABILITY_DENIED + rejects
//   U-21-c  合法发布 → 记录副本 pending；items()/rejects() 序列化不含任何令牌明文；副本与中心隔离
//   U-21-d  引擎无 capabilitiesOf（builtin 兜底形状）→ fail-closed E_CAPABILITY_DENIED
//   U-21-e  形状非法（缺 dedupKey / attempt 非正整 / eventId 非串）→ E_USAGE 零记录零留痕
//   U-21-f  同 dedupKey 二次发布 → 返回既有记录，不新建
//   U-21-g  flow 面挂起 run（无能力视图）→ E_CAPABILITY_DENIED + rejects 一条
//   U-21-h  dedup 不得在鉴权之前：先合法发布，再错令牌同 dedupKey → 仍 E_CAPABILITY_DENIED（非既有记录）
//   U-21-i  channels 配置负例（缺失 / 非对象 / 值非函数 → 构造 E_USAGE；空对象合法）
//   U-21-j  rejects 留痕环形上限 1024（丢最旧保最新）
//   U-26-a  全链：publish → settle(via host-approval, approve) → {ok,resumed,run:{runId,status:succeeded}}；账本 gate/decided + gate/applied；记录 settled
//   U-26-b  重复结算 → stray duplicate；账本零新增
//   U-26-c  取消后结算 → stray（第④步 capabilitiesOf=null 短路 → unavailable；内核 late-after-cancel 由内核用例覆盖）
//   U-26-d  HOST_APPROVAL 门禁收 panel 回执 → stray evidence-below-required；随后宿主回执可恢复
//   U-26-e  未发布 gateId → stray not-found；引擎 applySettlement 零调用
//   U-26-f  伪造载荷（questionDigest 篡改）发布成功 → settle → stray gate-mismatch/digest-mismatch；run 仍挂起
//   U-26-g  flow 面挂起 run 无记录 → stray not-found；引擎零调用
//   U-26-h  settle 形状非法（缺 via / via 未登记 / decision 不在闭集）→ E_USAGE 零副作用零引擎调用
//   U-26-i  通道自证：panel 适配器出具 channel:'host' → E_USAGE{problems:['channel']}，run 仍挂起
//   U-26-j  伪造人证不可达：只登记 panel 适配器——HOST_APPROVAL 门禁 → stray evidence-below-required；
//           缺省门禁 → 成功且 gate/decided.evidenceClass === 'AUTHENTICATED_BROWSER'、approvalRef = panelReceiptId
//   U-26-k  成功返回体收窄：deepEqual {ok,result,run:{runId,status}}，JSON.stringify 不含节点输出哨兵串
//
// 引擎装配：真实 flow-core 适配层（测试静态 import 允许；运行时 lib/gate-center.js 不 import 内核，
// 引擎经 engineResolver() 注入——与 lib/core-adapter.js 的解析契约一致）。

import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import * as flowCore from '../flow-core/index.js'
import { createGateCenter } from '../lib/gate-center.js'

const { GATE_OPENED, GATE_DECIDED, GATE_APPLIED, RUN_ENDED } = flowCore.JOURNAL_EVENT

// ───────────────────────── 夹具 ─────────────────────────

function tempDir(prefix) {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix))
}

/** 即答执行器（桥形状：executor.run(nodeSpec, input, scope)）。节点输出带哨兵串（U-26-k 返回体收窄断言用）。 */
const NODE_OUTPUT_SENTINEL = 'SENTINEL-TU19P-NODE-OUTPUT'
/** rejects 留痕环形上限（Lead C3；与 lib/gate-center.js REJECTS_CAP 同值）。 */
const REJECTS_CAP = 1024
function makeExecutor() {
  return {
    async run(nodeSpec, _input, scope) {
      return { output: { ok: true, node: nodeSpec.id, sentinel: NODE_OUTPUT_SENTINEL }, sessionId: `sess:${scope.runId}:${nodeSpec.id}`, stopReason: 'completed' }
    },
  }
}

/** 永远 pending 的审批端口（run 以 suspended 返回）。 */
function pendingPort() {
  return {
    available: () => true,
    async request() {
      return { kind: 'pending', ref: 'APR-PENDING' }
    },
    mint() {},
    verifyRef() {
      return { valid: false, reason: 'unknown approvalRef' }
    },
  }
}

/** 单门禁 DSL（start → g(human_gate) → s2(session) → end；两面均合法）。 */
function gateFlowOf(id, gateConfig = {}) {
  return {
    id,
    dslVersion: '0.1',
    nodes: [
      { id: 'start', type: 'start' },
      { id: 'g', type: 'human_gate', config: { prompt: '是否批准发布？', timeoutMs: 3_600_000, ...gateConfig } },
      { id: 's2', type: 'session', config: { prompt: 'do s2' } },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'g' },
      { from: 'g', to: 's2' },
      { from: 's2', to: 'end' },
    ],
  }
}

function journalFileOf(dir, runId) {
  return path.join(dir, 'runs', `${runId}.jsonl`)
}

function readEntries(dir, runId) {
  const file = journalFileOf(dir, runId)
  if (!fs.existsSync(file)) return null
  const parsed = []
  for (const line of fs.readFileSync(file, 'utf8').split('\n')) {
    if (line.trim() === '') continue
    try {
      parsed.push(JSON.parse(line))
    } catch {
      // 半行（并发写盘窗口）：跳过。
    }
  }
  return parsed
}

function entryOf(entries, event) {
  return entries?.find((item) => item.event === event) ?? null
}

function payloadOf(entries, event) {
  const found = entryOf(entries, event)
  return found ? found.payload : null
}

/** 请求永不返回的审批端口（run 停在等待审批——内核 ure-settlement.test.js [U-26] 同款夹具）。 */
function hangPort() {
  return {
    available: () => true,
    request: () => new Promise(() => {}),
    mint() {},
    verifyRef() {
      return { valid: false, reason: 'unknown approvalRef' }
    },
  }
}

/** 活跃等待审批的 run（hangPort：run promise 不落定）：轮询等 gate/opened 落账后返回。 */
async function liveWaitingRun(runId) {
  const dir = tempDir(`ure-tu19p-${runId.toLowerCase()}-`)
  const adapter = flowCore.createEngine({ executor: makeExecutor() })
  const flow = gateFlowOf(`ure-tu19p-${runId}`)
  const running = adapter.run({ flow, runId, storageDir: dir, engineFace: 'dag', approvalPort: hangPort() })
  const deadline = Date.now() + 10_000
  let opened = null
  while (opened === null) {
    const entries = readEntries(dir, runId)
    if (entries !== null) opened = payloadOf(entries, GATE_OPENED)
    if (opened !== null) break
    if (Date.now() > deadline) throw new Error(`gate/opened 未在 10s 内落账：${runId}`)
    await new Promise((resolve) => setTimeout(resolve, 25))
  }
  return { adapter, dir, flow, running, opened, gateId: opened.gateId, runId }
}

/** 挂起 run：适配层 run → suspended；读出 gate/opened 载荷。 */
async function suspendedRun(runId, { face = 'dag', gateConfig = {} } = {}) {
  const dir = tempDir(`ure-tu19p-${runId.toLowerCase()}-`)
  const adapter = flowCore.createEngine({ executor: makeExecutor() })
  const flow = gateFlowOf(`ure-tu19p-${runId}`, gateConfig)
  const request = { flow, runId, storageDir: dir, approvalPort: pendingPort() }
  if (face === 'dag') request.engineFace = 'dag'
  const result = await adapter.run(request)
  assert.equal(result.status, 'suspended', `run 必须挂起：${JSON.stringify(result.error ?? result)}`)
  const entries = readEntries(dir, runId)
  const opened = payloadOf(entries, GATE_OPENED)
  assert.ok(opened !== null, '必须落 gate/opened')
  return { adapter, dir, flow, result, entries, opened, gateId: opened.gateId, runId }
}

/** 从 gate/opened 载荷构造中心发布载荷（payload 与账本同源）。 */
function publishInputOf(runId, opened, capability, overrides = {}) {
  return {
    capability,
    eventId: `ev-${runId}`,
    source: { engine: 'ure', runId, path: null, nodeId: 'g', sessionId: null, label: null },
    kind: 'approval_request',
    title: `待审批 ${runId}`,
    body: '是否批准发布？',
    urgency: 'normal',
    deadline: null,
    ttl: 3_600_000,
    choices: [
      { id: 'approve', label: '批准' },
      { id: 'reject', label: '驳回' },
    ],
    payload: {
      gateId: opened.gateId,
      planId: null,
      attempt: opened.attempt,
      questionDigest: opened.questionDigest,
      choicesDigest: opened.choicesDigest,
    },
    replyTo: { kind: 'gate', ref: opened.gateId },
    dedupKey: `${runId}:${opened.gateId}:${opened.attempt}`,
    ...overrides,
  }
}

/**
 * 通道适配器登记表（Lead C1：证据唯一出具者 = 构造期登记的适配器，且只能出具自己通道）。
 * host-approval 适配器出具 {source:'human', channel:'host-approval', receipt:{hostApprovalRef}}；
 * panel 适配器出具 {source:'human', channel:'panel', receipt:{panelReceiptId}}。
 * 适配器入参（runId / gateId / record / context）原样可用（U-26-j 断言 record 透传）。
 */
function channelRegistry({ hostApprovalRef = 'APR-TU19P-1', panelReceiptId = 'pr-1' } = {}) {
  return {
    'host-approval': ({ runId, gateId, record, context }) => {
      assert.ok(nonEmpty(runId) && nonEmpty(gateId), '适配器收到 runId/gateId')
      assert.ok(record?.payload?.gateId === gateId, '适配器收到中心记录副本')
      assert.equal(context, 'ctx-tu19p', 'context 原样透传')
      return { source: 'human', channel: 'host-approval', actor: 'user-1', receipt: { hostApprovalRef } }
    },
    panel: ({ runId, record }) => {
      assert.ok(nonEmpty(runId) && record?.status === 'pending', '适配器收到 runId/记录副本')
      return { source: 'human', channel: 'panel', actor: 'user-panel', receipt: { panelReceiptId } }
    },
  }
}

function nonEmpty(value) {
  return typeof value === 'string' && value.length > 0
}

/** settle 入参（Lead C1 新形状：via + decision；证据由通道适配器出具，调用方不能自带 draft）。 */
function settleArgsOf(runId, gateId, overrides = {}) {
  return {
    runId,
    gateId,
    via: 'host-approval',
    decision: 'approve',
    rationale: '同意发布',
    context: 'ctx-tu19p',
    ...overrides,
  }
}

/**
 * settle options：原样透传给 applySettlement（须含 flowInput）。
 * `engineFace:'dag'` 镜像适配层 resume 的账本面透传（index.js `ledgerFace==='dag'` 时带引擎面）：
 * resume 会按 options.engineFace 重新校验 DSL——dag 专属键（evidenceClassRequired / verify 等）
 * 不带面会被 flow 面校验拒绝（E_DSL_INVALID）。
 */
function settleOptionsOf(flow, dir, face = 'dag') {
  return {
    flowInput: flow,
    journalDir: path.join(dir, 'runs'),
    ...(face === 'dag' ? { engineFace: 'dag' } : {}),
  }
}

/** 引擎调用计数包装（U-26-e/g：断言不触引擎）。 */
function countingEngine(engine) {
  const calls = { capabilitiesOf: 0, prepareSettlement: 0, applySettlement: 0 }
  return {
    calls,
    engine: {
      capabilitiesOf(runId) {
        calls.capabilitiesOf += 1
        return engine.capabilitiesOf(runId)
      },
      prepareSettlement(runId, gateId, payload, draft) {
        calls.prepareSettlement += 1
        return engine.prepareSettlement(runId, gateId, payload, draft)
      },
      async applySettlement(runId, settleCapability, envelope, options) {
        calls.applySettlement += 1
        return engine.applySettlement(runId, settleCapability, envelope, options)
      },
    },
  }
}

async function capture(promise) {
  try {
    return { ok: true, value: await promise }
  } catch (error) {
    return { ok: false, error }
  }
}

function captureSync(fn) {
  try {
    return { ok: true, value: fn() }
  } catch (error) {
    return { ok: false, error }
  }
}

function rmDir(dir) {
  fs.rmSync(dir, { recursive: true, force: true })
}

// ───────────────────────── U-21：publish ─────────────────────────

test('[U-21-x0] 配置负例：engineResolver 缺失 / 非函数 → E_USAGE', () => {
  for (const config of [undefined, {}, { engineResolver: 'not-a-function' }]) {
    const caught = captureSync(() => createGateCenter(config))
    assert.equal(caught.ok, false, `必须抛：${JSON.stringify(config)}`)
    assert.equal(caught.error.code, 'E_USAGE')
    assert.ok(Array.isArray(caught.error.details?.problems))
  }
})

test('[U-21-a] 无令牌 / 空令牌 → E_CAPABILITY_DENIED；items() 空；rejects() 留痕且无令牌明文', { timeout: 60_000 }, async () => {
  const h = await suspendedRun('R-TU19P-U21A')
  try {
    const center = createGateCenter({ engineResolver: () => h.adapter, channels: channelRegistry() })
    const view = h.adapter.capabilitiesOf(h.runId)
    assert.ok(view !== null, 'dag 面挂起 run 有能力视图')
    const journalBefore = readEntries(h.dir, h.runId).length

    // 无令牌（capability 缺失）。
    const noToken = publishInputOf(h.runId, h.opened, undefined)
    const denied1 = captureSync(() => center.publish(noToken))
    assert.equal(denied1.ok, false)
    assert.equal(denied1.error.code, 'E_CAPABILITY_DENIED')
    assert.equal(center.items().length, 0, '零记录')
    assert.equal(center.rejects().length, 1, '留痕一条')

    // 空令牌（capability 空串）。
    const emptyToken = publishInputOf(h.runId, h.opened, '')
    const denied2 = captureSync(() => center.publish(emptyToken))
    assert.equal(denied2.ok, false)
    assert.equal(denied2.error.code, 'E_CAPABILITY_DENIED')
    assert.equal(center.items().length, 0, '零记录')
    assert.equal(center.rejects().length, 2, '累计留痕两条')

    // 留痕不含令牌明文（U-21-a + U-21-c 令牌红线）。
    const dump = JSON.stringify(center.rejects()) + JSON.stringify(center.items())
    assert.equal(dump.includes(view.publish), false, 'rejects/items 不含 publish 令牌明文')
    assert.equal(dump.includes(view.writer), false, 'rejects/items 不含 writer 令牌明文')
    assert.equal(dump.includes(view.settleCapabilityOf(h.gateId)), false, 'rejects/items 不含 settle 令牌明文')
    for (const entry of center.rejects()) {
      assert.deepEqual(Object.keys(entry).sort(), ['at', 'gateId', 'reason', 'runId'], '留痕字段闭集')
      assert.equal(entry.reason, 'capability-denied')
    }
    // 中心零 I/O：账本零新增。
    assert.equal(readEntries(h.dir, h.runId).length, journalBefore, 'journal 零新增')
  } finally {
    rmDir(h.dir)
  }
})

test('[U-21-b] 错令牌（前缀对值错）与跨 run 令牌 → E_CAPABILITY_DENIED + rejects', { timeout: 60_000 }, async () => {
  const h1 = await suspendedRun('R-TU19P-U21B1')
  const h2 = await suspendedRun('R-TU19P-U21B2')
  try {
    const center = createGateCenter({ engineResolver: () => h1.adapter, channels: channelRegistry() })
    // 前缀对但值错（sha256 定长伪造）。
    const wrongValue = `pub1-${'f'.repeat(64)}`
    const denied = captureSync(() => center.publish(publishInputOf(h1.runId, h1.opened, wrongValue)))
    assert.equal(denied.ok, false)
    assert.equal(denied.error.code, 'E_CAPABILITY_DENIED')
    assert.equal(center.rejects().length, 1)

    // 跨 run 令牌（R2 的 publish 令牌用于 R1 的发布）。
    const view2 = h2.adapter.capabilitiesOf(h2.runId)
    const cross = captureSync(() => center.publish(publishInputOf(h1.runId, h1.opened, view2.publish)))
    assert.equal(cross.ok, false)
    assert.equal(cross.error.code, 'E_CAPABILITY_DENIED')
    assert.equal(center.items().length, 0, '零记录')
    assert.equal(center.rejects().length, 2)
  } finally {
    rmDir(h1.dir)
    rmDir(h2.dir)
  }
})

test('[U-21-c] 合法发布 → 记录副本 pending；items()/rejects() 序列化不含任何令牌明文；副本与中心隔离', { timeout: 60_000 }, async () => {
  const h = await suspendedRun('R-TU19P-U21C')
  try {
    const center = createGateCenter({ engineResolver: () => h.adapter, channels: channelRegistry() })
    const view = h.adapter.capabilitiesOf(h.runId)
    const input = publishInputOf(h.runId, h.opened, view.publish)
    const record = center.publish(input)
    assert.equal(record.status, 'pending')
    assert.equal(record.eventId, input.eventId)
    assert.equal(record.dedupKey, input.dedupKey)
    assert.equal(record.payload.gateId, h.gateId)
    assert.equal(record.payload.attempt, h.opened.attempt)
    assert.ok(Number.isInteger(record.publishedAt))
    assert.equal(center.items().length, 1)
    assert.equal(center.rejects().length, 0)

    // 令牌红线：所有读面序列化后不含任何令牌前缀明文。
    const dump = JSON.stringify(center.items()) + JSON.stringify(center.rejects())
    for (const prefix of ['pub1-', 'stl1-', 'wrt1-', 'dg1-']) {
      assert.equal(dump.includes(prefix), false, `读面不得含 ${prefix} 令牌明文`)
    }

    // 记录副本与中心隔离：篡改返回副本不影响中心存储。
    record.status = 'tampered'
    assert.equal(center.items()[0].status, 'pending', '返回副本是深拷贝')

    // items({runId}) 过滤。
    assert.equal(center.items({ runId: h.runId }).length, 1)
    assert.equal(center.items({ runId: 'R-TU19P-OTHER' }).length, 0)
  } finally {
    rmDir(h.dir)
  }
})

test('[U-21-d] 引擎无 capabilitiesOf（builtin 兜底形状）→ fail-closed E_CAPABILITY_DENIED', { timeout: 60_000 }, async () => {
  const h = await suspendedRun('R-TU19P-U21D')
  try {
    const center = createGateCenter({ engineResolver: () => ({ run: () => {} }), channels: channelRegistry() })
    const denied = captureSync(() => center.publish(publishInputOf(h.runId, h.opened, `pub1-${'0'.repeat(64)}`)))
    assert.equal(denied.ok, false)
    assert.equal(denied.error.code, 'E_CAPABILITY_DENIED')
    assert.equal(denied.error.details?.reason, 'no-capability')
    assert.equal(center.items().length, 0, '零记录')
    assert.equal(center.rejects().length, 0, '无 capabilitiesOf 分支不写留痕（§1.2 ② 分支结构）')
  } finally {
    rmDir(h.dir)
  }
})

test('[U-21-e] 形状非法（缺 dedupKey / attempt 非正整 / eventId 非串）→ E_USAGE 零记录零留痕', { timeout: 60_000 }, async () => {
  const h = await suspendedRun('R-TU19P-U21E')
  try {
    const center = createGateCenter({ engineResolver: () => h.adapter, channels: channelRegistry() })
    const view = h.adapter.capabilitiesOf(h.runId)
    const base = publishInputOf(h.runId, h.opened, view.publish)
    const cases = [
      { ...base, dedupKey: undefined },
      { ...base, payload: { ...base.payload, attempt: 0 }, eventId: 'ev-e2', dedupKey: 'dk-e2' },
      { ...base, eventId: 123, dedupKey: 'dk-e3' },
    ]
    for (const input of cases) {
      const caught = captureSync(() => center.publish(input))
      assert.equal(caught.ok, false, `必须抛：${JSON.stringify(input).slice(0, 120)}`)
      assert.equal(caught.error.code, 'E_USAGE')
      assert.ok(Array.isArray(caught.error.details?.problems))
    }
    assert.equal(center.items().length, 0, '零记录')
    assert.equal(center.rejects().length, 0, '零留痕')
  } finally {
    rmDir(h.dir)
  }
})

test('[U-21-f] 同 dedupKey 二次发布 → 返回既有记录（不新建不改）', { timeout: 60_000 }, async () => {
  const h = await suspendedRun('R-TU19P-U21F')
  try {
    const center = createGateCenter({ engineResolver: () => h.adapter, channels: channelRegistry() })
    const view = h.adapter.capabilitiesOf(h.runId)
    const input = publishInputOf(h.runId, h.opened, view.publish)
    const first = center.publish(input)
    const second = center.publish({ ...input, title: '重复发布不应改标题' })
    assert.equal(second.eventId, first.eventId, '返回既有记录')
    assert.equal(second.title, first.title, '不新建不改')
    assert.equal(second.status, 'pending')
    assert.equal(center.items().length, 1, '仍只有一条记录')
  } finally {
    rmDir(h.dir)
  }
})

test('[U-21-g] flow 面挂起 run（无能力视图）→ E_CAPABILITY_DENIED + rejects 一条', { timeout: 60_000 }, async () => {
  const h = await suspendedRun('R-TU19P-U21G', { face: 'flow' })
  try {
    assert.equal(h.adapter.capabilitiesOf(h.runId), null, 'flow 面不铸造令牌')
    const center = createGateCenter({ engineResolver: () => h.adapter, channels: channelRegistry() })
    const denied = captureSync(() => center.publish(publishInputOf(h.runId, h.opened, `pub1-${'0'.repeat(64)}`)))
    assert.equal(denied.ok, false)
    assert.equal(denied.error.code, 'E_CAPABILITY_DENIED')
    assert.equal(center.items().length, 0)
    assert.equal(center.rejects().length, 1, 'view null 分支留痕一条')
  } finally {
    rmDir(h.dir)
  }
})

// ───────────── Lead 2026-12-08 验收 C4：U-21-h / U-21-i / U-21-j ─────────────

test('[U-21-h] dedup 在鉴权之后：先合法发布，再错令牌同 dedupKey → 仍 E_CAPABILITY_DENIED（非既有记录）', { timeout: 60_000 }, async () => {
  const h = await suspendedRun('R-TU19P-U21H')
  try {
    const center = createGateCenter({ engineResolver: () => h.adapter, channels: channelRegistry() })
    const view = h.adapter.capabilitiesOf(h.runId)
    const input = publishInputOf(h.runId, h.opened, view.publish)
    const first = center.publish(input)
    assert.equal(first.status, 'pending')
    const journalBefore = readEntries(h.dir, h.runId).length

    // 同 dedupKey、错误令牌：鉴权必须先于 dedup 命中——不得返回既有记录。
    const wrong = captureSync(() => center.publish({ ...input, capability: `pub1-${'e'.repeat(64)}` }))
    assert.equal(wrong.ok, false)
    assert.equal(wrong.error.code, 'E_CAPABILITY_DENIED')
    assert.equal(center.items().length, 1, '仍只有一条记录')
    assert.equal(center.items({ runId: h.runId })[0].status, 'pending', '既有记录未被改动')
    assert.equal(center.items({ runId: h.runId })[0].eventId, input.eventId, '未新建（eventId 不变）')
    assert.equal(center.rejects().length, 1, '留痕一条')
    assert.equal(readEntries(h.dir, h.runId).length, journalBefore, 'journal 零新增')
  } finally {
    rmDir(h.dir)
  }
})

test('[U-21-i] channels 配置负例（缺失 / 非对象 / 值非函数 → 构造 E_USAGE；空对象合法）', async () => {
  const resolver = () => ({})
  const bad = [
    { engineResolver: resolver },
    { engineResolver: resolver, channels: 'x' },
    { engineResolver: resolver, channels: { panel: 'not-a-function' } },
    { engineResolver: resolver, channels: ['panel'] },
  ]
  for (const config of bad) {
    const caught = captureSync(() => createGateCenter(config))
    assert.equal(caught.ok, false, `必须抛：${JSON.stringify(config)}`)
    assert.equal(caught.error.code, 'E_USAGE')
    assert.ok(Array.isArray(caught.error.details?.problems))
    assert.ok(caught.error.details.problems.some((p) => p === 'channels' || String(p).startsWith('channels.')), `problems 点名 channels：${JSON.stringify(caught.error.details.problems)}`)
  }

  // 空对象合法 = 任何 via 都未登记（fail-closed：settle 一律 E_USAGE，未登记通道不可用）。
  const empty = captureSync(() => createGateCenter({ engineResolver: resolver, channels: {} }))
  assert.equal(empty.ok, true)
  const settled = await capture(empty.value.settle({ runId: 'r-any', gateId: 'g-any', via: 'panel', decision: 'approve' }))
  assert.equal(settled.ok, false, '未登记通道的 settle 必须拒')
  assert.equal(settled.error.code, 'E_USAGE')
  assert.deepEqual(settled.error.details?.problems, ['via'])
})

test('[U-21-j] rejects 留痕环形上限 1024：丢最旧保最新', { timeout: 120_000 }, async () => {
  const h = await suspendedRun('R-TU19P-U21J')
  try {
    const center = createGateCenter({ engineResolver: () => h.adapter, channels: channelRegistry() })
    const wrong = `pub1-${'d'.repeat(64)}`
    for (let i = 1; i <= REJECTS_CAP + 1; i += 1) {
      const denied = captureSync(() => center.publish(
        publishInputOf(h.runId, h.opened, wrong, {
          eventId: `ev-j-${i}`,
          dedupKey: `dk-j-${i}`,
          payload: { ...h.opened, gateId: `g-j-${i}`, attempt: 1 },
        }),
      ))
      assert.equal(denied.ok, false, `第 ${i} 次错误令牌发布必须拒`)
    }
    const rejected = center.rejects()
    assert.equal(rejected.length, REJECTS_CAP, `留痕恒 ${REJECTS_CAP} 条`)
    assert.equal(rejected[0].gateId, 'g-j-2', '最旧（第 1 次）被淘汰')
    assert.equal(rejected[rejected.length - 1].gateId, `g-j-${REJECTS_CAP + 1}`, '最新（第 1025 次）保留')
    assert.equal(center.items().length, 0, '全部被拒，零记录')
  } finally {
    rmDir(h.dir)
  }
})

// ───────────────────────── U-26：settle ─────────────────────────

test('[U-26-a] 全链：publish → settle(host-approve) → ok/resumed；账本 gate/decided + gate/applied；记录 settled', { timeout: 120_000 }, async () => {
  const h = await suspendedRun('R-TU19P-U26A')
  try {
    const center = createGateCenter({ engineResolver: () => h.adapter, channels: channelRegistry() })
    const view = h.adapter.capabilitiesOf(h.runId)
    center.publish(publishInputOf(h.runId, h.opened, view.publish))

    const outcome = await center.settle({
      ...settleArgsOf(h.runId, h.gateId),
      options: settleOptionsOf(h.flow, h.dir),
    })
    assert.equal(outcome.ok, true, JSON.stringify(outcome.error ?? outcome).slice(0, 300))
    assert.equal(outcome.result, 'resumed')
    // C2：成功返回体收窄——run 只有 runId / status 两键。
    assert.deepStrictEqual(outcome, { ok: true, result: 'resumed', run: { runId: h.runId, status: 'succeeded' } })

    const entries = readEntries(h.dir, h.runId)
    const decided = payloadOf(entries, GATE_DECIDED)
    assert.equal(decided.decision, 'approve')
    assert.equal(decided.decisionSource, 'human')
    const applied = payloadOf(entries, GATE_APPLIED)
    assert.equal(applied.result, 'resumed')
    assert.equal(applied.gateId, h.gateId)
    assert.equal(applied.attempt, h.opened.attempt)
    // draft.eventId 由中心从记录组装（不再取调用方 draft）。
    assert.equal(applied.centerEventId, `ev-${h.runId}`)
    assert.equal(payloadOf(entries, RUN_ENDED).status, 'succeeded')

    // 记录收口（§1.2 ⑥）。
    const record = center.items({ runId: h.runId })[0]
    assert.equal(record.status, 'settled')
    assert.equal(record.decision, 'approve')
    assert.ok(Number.isInteger(record.settledAt))
    // 结算成功后内核能力视图清零。
    assert.equal(h.adapter.capabilitiesOf(h.runId), null)
  } finally {
    rmDir(h.dir)
  }
})

test('[U-26-b] 重复结算 → stray duplicate；账本零新增', { timeout: 120_000 }, async () => {
  const h = await suspendedRun('R-TU19P-U26B')
  try {
    const center = createGateCenter({ engineResolver: () => h.adapter, channels: channelRegistry() })
    const view = h.adapter.capabilitiesOf(h.runId)
    center.publish(publishInputOf(h.runId, h.opened, view.publish))
    const first = await center.settle({ ...settleArgsOf(h.runId, h.gateId), options: settleOptionsOf(h.flow, h.dir) })
    assert.equal(first.ok, true)

    const before = readEntries(h.dir, h.runId).length
    const again = await center.settle({
      ...settleArgsOf(h.runId, h.gateId, { rationale: '重复结算不应到达适配器之后的链路' }),
      options: settleOptionsOf(h.flow, h.dir),
    })
    assert.equal(again.ok, false)
    assert.equal(again.result, 'stray')
    assert.equal(again.reason, 'duplicate')
    assert.equal(readEntries(h.dir, h.runId).length, before, '账本零新增（不调引擎）')
  } finally {
    rmDir(h.dir)
  }
})

test('[U-26-c] 取消后结算 → stray（第③步 capabilitiesOf=null 短路 → unavailable）；run 终态 cancelled 不复活', { timeout: 120_000 }, async () => {
  // 挂起态 run 的取消在 P0 内核归 T-U13（中心；engine.js cancelRun JSDoc），capabilitiesOf 清零发生在
  // run 收口 teardown。故用 hangPort 活跃等待审批的 run（内核 [U-26] 同款夹具）：cancelRun 级联收口为
  // cancelled 后令牌清零，本面按任务书 U-26-c 验证 settle 第③步短路口径（stray/unavailable；
  // 内核 late-after-cancel 路径由 ure-settlement.test.js 覆盖，两者都必须是 stray、不得 resumed）。
  const h = await liveWaitingRun('R-TU19P-U26C')
  try {
    const center = createGateCenter({ engineResolver: () => h.adapter, channels: channelRegistry() })
    const view = h.adapter.capabilitiesOf(h.runId)
    assert.ok(view !== null, '等待中的 run 持能力视图')
    center.publish(publishInputOf(h.runId, h.opened, view.publish))

    // 先取消（根级取消入口，T-U03）：同步回执 requested，级联异步收口。
    const receipt = h.adapter.cancelRun(h.runId)
    assert.equal(receipt.status, 'requested')
    const cancelled = await Promise.race([
      h.running,
      new Promise((_resolve, reject) => setTimeout(() => reject(new Error('cancel 未收口')), 15_000)),
    ])
    assert.equal(cancelled.status, 'cancelled', JSON.stringify(cancelled.error ?? cancelled).slice(0, 200))
    assert.equal(h.adapter.capabilitiesOf(h.runId), null, '取消收口后能力视图清零')

    const outcome = await center.settle({
      ...settleArgsOf(h.runId, h.gateId),
      options: settleOptionsOf(h.flow, h.dir),
    })
    assert.equal(outcome.ok, false)
    assert.equal(outcome.result, 'stray')
    // 任务书 U-26-c：stray / late-after-cancel。本面被 settle 第④步（capabilitiesOf=null）先短路为
    // unavailable（"run 不在本进程"）；内核 late-after-cancel 路径已由内核 ure-settlement.test.js 覆盖。
    // 两者都必须是 stray、不得 resumed。
    assert.equal(outcome.reason, 'unavailable')

    const entries = readEntries(h.dir, h.runId)
    assert.equal(payloadOf(entries, GATE_DECIDED), null, '无 gate/decided')
    assert.equal(payloadOf(entries, GATE_APPLIED), null, '无 gate/applied')
    assert.equal(payloadOf(entries, RUN_ENDED).status, 'cancelled', 'run 终态 cancelled')
    assert.equal(center.items({ runId: h.runId })[0].status, 'pending', 'stray 不改记录')
  } finally {
    rmDir(h.dir)
  }
})

test('[U-26-d] HOST_APPROVAL 门禁收 panel 回执 → stray evidence-below-required；随后宿主回执可恢复', { timeout: 120_000 }, async () => {
  const h = await suspendedRun('R-TU19P-U26D', { gateConfig: { evidenceClassRequired: 'HOST_APPROVAL' } })
  try {
    assert.equal(h.opened.evidenceClassRequired, 'HOST_APPROVAL')
    const center = createGateCenter({ engineResolver: () => h.adapter, channels: channelRegistry() })
    const view = h.adapter.capabilitiesOf(h.runId)
    center.publish(publishInputOf(h.runId, h.opened, view.publish))

    // 通道适配器出具 panel 证据（panelReceiptId=pr-7）；调用方只给 via，不带 draft。
    const panel = await center.settle({
      ...settleArgsOf(h.runId, h.gateId, { via: 'panel' }),
      options: settleOptionsOf(h.flow, h.dir),
    })
    assert.equal(panel.ok, false)
    assert.equal(panel.result, 'stray')
    assert.equal(panel.reason, 'evidence-below-required')
    assert.equal(panel.detail, 'evidence-below-required')
    assert.equal(panel.error.code, 'E_GATE_STRAY')

    let entries = readEntries(h.dir, h.runId)
    assert.equal(payloadOf(entries, GATE_DECIDED), null, 'run 仍挂起')
    assert.equal(payloadOf(entries, GATE_APPLIED), null)
    assert.equal(center.items({ runId: h.runId })[0].status, 'pending', 'stray 不改记录')

    // 随后合法人工结算（宿主回执通道）仍可恢复（CR-2026-12-03-01：仅 HOST_APPROVAL 计人证）。
    const healed = await center.settle({
      ...settleArgsOf(h.runId, h.gateId),
      options: settleOptionsOf(h.flow, h.dir),
    })
    assert.equal(healed.ok, true, JSON.stringify(healed.error ?? healed).slice(0, 300))
    assert.equal(healed.result, 'resumed')
    assert.equal(healed.run.status, 'succeeded')
    entries = readEntries(h.dir, h.runId)
    assert.equal(payloadOf(entries, GATE_APPLIED).result, 'resumed')
    assert.equal(center.items({ runId: h.runId })[0].status, 'settled')
  } finally {
    rmDir(h.dir)
  }
})

test('[U-26-e] 未发布 gateId → stray not-found；引擎零调用', { timeout: 60_000 }, async () => {
  const h = await suspendedRun('R-TU19P-U26E')
  try {
    const counted = countingEngine(h.adapter)
    const center = createGateCenter({ engineResolver: () => counted.engine, channels: channelRegistry() })
    const outcome = await center.settle({
      ...settleArgsOf(h.runId, `g-${'0'.repeat(32)}`),
      options: settleOptionsOf(h.flow, h.dir),
    })
    assert.equal(outcome.ok, false)
    assert.equal(outcome.result, 'stray')
    assert.equal(outcome.reason, 'not-found')
    assert.deepEqual(counted.calls, { capabilitiesOf: 0, prepareSettlement: 0, applySettlement: 0 }, '不触引擎')
  } finally {
    rmDir(h.dir)
  }
})

test('[U-26-f] 伪造载荷（questionDigest 篡改）发布成功 → settle → stray gate-mismatch/digest-mismatch；run 仍挂起', { timeout: 120_000 }, async () => {
  const h = await suspendedRun('R-TU19P-U26F')
  try {
    const center = createGateCenter({ engineResolver: () => h.adapter, channels: channelRegistry() })
    const view = h.adapter.capabilitiesOf(h.runId)
    const forged = publishInputOf(h.runId, { ...h.opened, questionDigest: `q1-${'a'.repeat(64)}` }, view.publish)
    center.publish(forged)

    const outcome = await center.settle({
      ...settleArgsOf(h.runId, h.gateId),
      options: settleOptionsOf(h.flow, h.dir),
    })
    assert.equal(outcome.ok, false)
    assert.equal(outcome.result, 'stray')
    assert.equal(outcome.reason, 'gate-mismatch')
    assert.equal(outcome.detail, 'digest-mismatch')
    assert.equal(outcome.error.code, 'E_GATE_STRAY')

    const entries = readEntries(h.dir, h.runId)
    assert.equal(payloadOf(entries, GATE_DECIDED), null, 'run 仍挂起')
    assert.equal(payloadOf(entries, GATE_APPLIED), null)
    assert.equal(center.items({ runId: h.runId })[0].status, 'pending', 'stray 不改记录')
  } finally {
    rmDir(h.dir)
  }
})

test('[U-26-g] flow 面挂起 run 无记录 → stray not-found；引擎零调用', { timeout: 60_000 }, async () => {
  const h = await suspendedRun('R-TU19P-U26G', { face: 'flow' })
  try {
    const counted = countingEngine(h.adapter)
    const center = createGateCenter({ engineResolver: () => counted.engine, channels: channelRegistry() })
    const outcome = await center.settle({
      ...settleArgsOf(h.runId, h.gateId),
      options: settleOptionsOf(h.flow, h.dir),
    })
    assert.equal(outcome.ok, false)
    assert.equal(outcome.result, 'stray')
    assert.equal(outcome.reason, 'not-found')
    assert.deepEqual(counted.calls, { capabilitiesOf: 0, prepareSettlement: 0, applySettlement: 0 }, '不触引擎')
  } finally {
    rmDir(h.dir)
  }
})

// ───────────── Lead 2026-12-08 验收 C4：U-26-h / U-26-i / U-26-j / U-26-k ─────────────

test('[U-26-h] settle 形状非法（缺 via / via 未登记 / decision 不在闭集）→ E_USAGE 零副作用零引擎调用', { timeout: 60_000 }, async () => {
  const h = await suspendedRun('R-TU19P-U26H')
  try {
    const counted = countingEngine(h.adapter)
    const center = createGateCenter({ engineResolver: () => counted.engine, channels: channelRegistry() })
    const view = h.adapter.capabilitiesOf(h.runId)
    center.publish(publishInputOf(h.runId, h.opened, view.publish))
    const before = readEntries(h.dir, h.runId).length
    // publish 鉴权本身会调一次 capabilitiesOf——形状非法断言以此为基线。
    const baseline = { ...counted.calls }

    const cases = [
      [{ ...settleArgsOf(h.runId, h.gateId), via: undefined }, ['via']],
      [{ ...settleArgsOf(h.runId, h.gateId), via: 'nope' }, ['via']],
      [{ ...settleArgsOf(h.runId, h.gateId), decision: 'yolo' }, ['decision']],
    ]
    for (const [input, problems] of cases) {
      const caught = await capture(center.settle(input))
      assert.equal(caught.ok, false, `必须抛：${JSON.stringify(input)}`)
      assert.equal(caught.error.code, 'E_USAGE')
      assert.deepEqual(caught.error.details?.problems, problems)
    }
    assert.equal(center.items({ runId: h.runId })[0].status, 'pending', '记录仍 pending')
    assert.deepEqual(counted.calls, baseline, '形状非法不触引擎（相对 publish 基线零新增）')
    assert.equal(readEntries(h.dir, h.runId).length, before, '账本零新增')
  } finally {
    rmDir(h.dir)
  }
})

test('[U-26-i] 通道自证：panel 适配器出具 channel:host → E_USAGE{problems:["channel"]}；run 仍挂起', { timeout: 60_000 }, async () => {
  const h = await suspendedRun('R-TU19P-U26I')
  try {
    const counted = countingEngine(h.adapter)
    // 只登记一个「自称 panel 却出具 host 证据」的伪适配器（复核 F15 防线）。
    const center = createGateCenter({
      engineResolver: () => counted.engine,
      channels: {
        panel: () => ({ source: 'human', channel: 'host', receipt: { hostApprovalRef: 'FORGED' }, actor: 'evil' }),
      },
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    center.publish(publishInputOf(h.runId, h.opened, view.publish))
    const before = readEntries(h.dir, h.runId).length

    const caught = await capture(center.settle({
      ...settleArgsOf(h.runId, h.gateId, { via: 'panel' }),
      options: settleOptionsOf(h.flow, h.dir),
    }))
    assert.equal(caught.ok, false)
    assert.equal(caught.error.code, 'E_USAGE')
    assert.deepEqual(caught.error.details?.problems, ['channel'])

    const entries = readEntries(h.dir, h.runId)
    assert.equal(payloadOf(entries, GATE_DECIDED), null, 'run 仍挂起（不落 gate/decided）')
    assert.equal(payloadOf(entries, GATE_APPLIED), null, '不落 gate/applied')
    assert.equal(readEntries(h.dir, h.runId).length, before, '账本零新增')
    assert.equal(center.items({ runId: h.runId })[0].status, 'pending', '记录仍 pending')
    assert.equal(center.rejects().length, 0, '非 publish 拒绝，零留痕')
    assert.equal(counted.calls.prepareSettlement, 0, '通道自证失败不进 prepareSettlement')
    assert.equal(counted.calls.applySettlement, 0, '通道自证失败不进 applySettlement')
  } finally {
    rmDir(h.dir)
  }
})

test('[U-26-j] 伪造人证不可达：只登记 panel 适配器——HOST_APPROVAL 门禁 stray；缺省门禁成功且 evidenceClass=AUTHENTICATED_BROWSER', { timeout: 120_000 }, async () => {
  const ha = await suspendedRun('R-TU19P-U26J1', { gateConfig: { evidenceClassRequired: 'HOST_APPROVAL' } })
  const hb = await suspendedRun('R-TU19P-U26J2')
  try {
    // 证据边界 = 只登记 panel 适配器（panelReceiptId=pr-j）：没有 host-approval 出具者。
    const panelOnly = {
      panel: () => ({ source: 'human', channel: 'panel', actor: 'panel-user', receipt: { panelReceiptId: 'pr-j' } }),
    }
    const center = createGateCenter({ engineResolver: () => ha.adapter, channels: panelOnly })
    const viewA = ha.adapter.capabilitiesOf(ha.runId)
    center.publish(publishInputOf(ha.runId, ha.opened, viewA.publish))

    // HOST_APPROVAL 门禁收 panel 回执 → 证据强度不足，stray；run 仍挂起。
    assert.equal(ha.opened.evidenceClassRequired, 'HOST_APPROVAL')
    const denied = await center.settle({
      ...settleArgsOf(ha.runId, ha.gateId, { via: 'panel' }),
      options: settleOptionsOf(ha.flow, ha.dir),
    })
    assert.equal(denied.ok, false)
    assert.equal(denied.result, 'stray')
    assert.equal(denied.reason, 'evidence-below-required')
    let entriesA = readEntries(ha.dir, ha.runId)
    assert.equal(payloadOf(entriesA, GATE_DECIDED), null, 'HOST_APPROVAL 门禁不被 panel 回执打开')
    assert.equal(center.items({ runId: ha.runId })[0].status, 'pending')

    // 缺省门禁（无 evidenceClassRequired）：panel 回执 → AUTHENTICATED_BROWSER 计入账本。
    const centerB = createGateCenter({ engineResolver: () => hb.adapter, channels: panelOnly })
    const viewB = hb.adapter.capabilitiesOf(hb.runId)
    centerB.publish(publishInputOf(hb.runId, hb.opened, viewB.publish))
    const outcome = await centerB.settle({
      ...settleArgsOf(hb.runId, hb.gateId, { via: 'panel' }),
      options: settleOptionsOf(hb.flow, hb.dir),
    })
    assert.equal(outcome.ok, true, JSON.stringify(outcome.error ?? outcome).slice(0, 300))
    assert.equal(outcome.result, 'resumed')
    assert.deepStrictEqual(outcome, { ok: true, result: 'resumed', run: { runId: hb.runId, status: 'succeeded' } })

    const entriesB = readEntries(hb.dir, hb.runId)
    const decided = payloadOf(entriesB, GATE_DECIDED)
    assert.equal(decided.evidenceClass, 'AUTHENTICATED_BROWSER', 'panel 通道人证强度只到 AUTHENTICATED_BROWSER')
    assert.equal(decided.channel, 'panel')
    assert.equal(decided.approvalRef, 'pr-j', 'approvalRef = panelReceiptId')
    assert.equal(decided.decisionSource, 'human')
    assert.equal(centerB.items({ runId: hb.runId })[0].status, 'settled')
  } finally {
    rmDir(ha.dir)
    rmDir(hb.dir)
  }
})

test('[U-26-k] 成功返回体收窄：deepEqual {ok,result,run:{runId,status}}；JSON.stringify 不含节点输出哨兵串', { timeout: 120_000 }, async () => {
  const h = await suspendedRun('R-TU19P-U26K')
  try {
    const center = createGateCenter({ engineResolver: () => h.adapter, channels: channelRegistry() })
    const view = h.adapter.capabilitiesOf(h.runId)
    center.publish(publishInputOf(h.runId, h.opened, view.publish))

    const outcome = await center.settle({
      ...settleArgsOf(h.runId, h.gateId),
      options: settleOptionsOf(h.flow, h.dir),
    })
    assert.equal(outcome.ok, true, JSON.stringify(outcome.error ?? outcome).slice(0, 300))

    // 键闭集：顶层恰 {ok, result, run}；run 恰 {runId, status}。
    assert.deepEqual(Object.keys(outcome).sort(), ['ok', 'result', 'run'])
    assert.deepEqual(Object.keys(outcome.run).sort(), ['runId', 'status'])
    assert.deepStrictEqual(outcome, { ok: true, result: 'resumed', run: { runId: h.runId, status: 'succeeded' } })

    // 节点输出 / 会话标识不进返回体（C2：applySettlement 返回的完整快照被收窄）。
    const dump = JSON.stringify(outcome)
    assert.equal(dump.includes(NODE_OUTPUT_SENTINEL), false, '不含节点输出哨兵串')
    assert.equal(dump.includes('sess:'), false, '不含节点会话标识')
    assert.equal(dump.includes('"nodes"'), false, '不含 nodes 键')
    assert.equal(dump.includes('"outputs"'), false, '不含 outputs 键')
  } finally {
    rmDir(h.dir)
  }
})
