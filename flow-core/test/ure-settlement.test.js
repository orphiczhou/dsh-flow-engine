/**
 * URE T-U19（K-10）——能力令牌 + gateId 派生 + 结算 envelope（内核侧）。
 *
 * 覆盖：
 *   U-21（docs/19 §7）令牌发布与校验：无 settle 令牌不得发布成功；
 *   U-22 幂等（重复结算 → stray{duplicate}）；
 *   U-23 归属（gateId / attempt / requestDigest 派生与匹配）；
 *   U-24 跨进程 fail-closed（令牌丢失 → E_GATE_RESUME_UNSUPPORTED，零账本）；
 *   U-26 取消后迟到的结算不得复活 run；
 *   U-45 证据强度下限（evidenceClass 引擎派生；两轴分记）。
 * 规格锚点：docs/16 U-R13a/U-R13b、docs/18 §5/§6（U-ADR-013/014）、docs/21 §2.4、docs/20 AI-9..AI-12。
 *
 * 仅 `dag` 引擎面；`flow` 面保持 M1 行为（隔离用例在 A2 / A3 / C1）。
 */
import test from 'node:test'
import assert from 'node:assert/strict'

import { FlowEngine, JOURNAL_EVENT, createMemoryJournal, validateFlowDefinition, verifyJournal } from '../index.js'
import { FakeSessionExecutor } from '../src/executors.js'
import { VirtualClock } from '../src/clock.js'
import { validateLedgerPathOrder } from '../src/journal.js'
import { canonicalJson, sha256Hex } from '../src/util.js'
import {
  DEFAULT_EVIDENCE_CLASS_REQUIRED,
  capabilityFingerprint,
  capabilityView,
  choicesDigestOf,
  deriveGateId,
  deriveSettleCapability,
  evidenceClassOf,
  evidenceSatisfies,
  mintRunCapabilities,
  normalizeSettlementEnvelope,
  questionDigestOf,
  requestDigestOf,
  settlementIdempotencyKey,
  settlementPayloadDigest,
  validateSettlement,
} from '../src/capability.js'
import { entriesOf, flowDef, sessionNode, waitFor } from './m1-helpers.mjs'
// URE/T-U31：dag 面每条事件带通用审计字段（planId / attempt / actor / deadline）——整份 payload 相等断言改经该助手。
import { assertPayloadWithAudit } from './ure-audit-helpers.mjs'

const t = (name, fn) => test(name, { timeout: 60_000 }, fn)

const {
  GATE_OPENED,
  GATE_WAITING,
  GATE_DECIDED,
  GATE_APPLIED,
  GATE_STRAY,
  GATE_CANCELLED,
  RUN_CREATED,
  RUN_ENDED,
  RUN_RESUMED,
} = JOURNAL_EVENT

// ───────────────────────── 夹具 ─────────────────────────

function gateDef(id, gateConfig = {}, extra = {}) {
  const def = flowDef({
    id,
    nodes: [
      { id: 'start', type: 'start' },
      { id: 'g', type: 'human_gate', config: { prompt: '是否批准发布？', timeoutMs: 3_600_000, ...gateConfig } },
      sessionNode('s2'),
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'g' },
      { from: 'g', to: 's2' },
      { from: 's2', to: 'end' },
    ],
    ...extra,
  })
  // flowDef 只挑固定键（variables/budgets/defaults…），`permissions` 等顶层键须在结果上补回。
  return { ...def, ...extra }
}

/** 永远 pending 的审批端口（run 以 `suspended` 返回）；`verifyRef` 认 `mint` 过的 ref（宿主 approvalRef 通道）。 */
function approvalPort() {
  const issued = new Map()
  return {
    available: () => true,
    async request() {
      return { kind: 'pending', ref: 'APR-PENDING' }
    },
    mint(ref, value) {
      issued.set(ref, value)
    },
    verifyRef({ ref }) {
      const found = issued.get(ref)
      return found ? { valid: true, source: found.source, decision: found.decision } : { valid: false, reason: 'unknown approvalRef' }
    },
  }
}

const pendingPort = approvalPort

/** 预先 mint 好 approvalRef 的宿主通道端口（resume{gate} 用）。 */
function mintRefPort(ref) {
  const port = approvalPort()
  port.mint(ref, { gateId: 'g', decision: 'approve', source: 'human' })
  return port
}

/** 同调用内裁决端口（M1.1 插件 UI 通道 = AUTHENTICATED_BROWSER；宿主通道 = HOST_APPROVAL）。 */
function inlinePort(outcome) {
  return {
    ...approvalPort(),
    request: async () => outcome,
  }
}

/** 请求永不返回的审批端口：门禁只能被取消或（虚拟时钟推进后）超时收口。 */
function hangPort() {
  return {
    ...approvalPort(),
    request: () => new Promise(() => {}),
  }
}

function makeHarness(def, executor, runId, engineOptions = {}, face = 'dag') {
  const validated = validateFlowDefinition(def, face === 'dag' ? { engineFace: 'dag' } : undefined)
  const clock = new VirtualClock(0)
  const engine = new FlowEngine({ executors: { default: executor, session: executor }, clock, ...engineOptions })
  const journal = createMemoryJournal({ runId, recordVersion: 2 })
  return { engine, clock, journal, compiled: { flow: validated.flow, graph: validated.graph, rawDsl: def }, runId }
}

function runDag(h, extra = {}) {
  return h.engine.run(h.compiled, { runId: h.runId, journal: h.journal, engineFace: 'dag', ...extra })
}

async function suspendedRun(runId, { gateConfig = {}, extra = {}, runOptions = {} } = {}) {
  const executor = new FakeSessionExecutor()
  const h = makeHarness(gateDef(`ure-settlement-${runId}`, gateConfig, extra), executor, runId)
  const first = await runDag(h, { approvalPort: pendingPort(), ...runOptions })
  const records = h.journal.snapshot()
  const opened = entriesOf(records, GATE_OPENED)[0]
  const gateId = opened.payload.gateId
  return { ...h, executor, first, records, opened, gateId, caps: h.engine.capabilitiesOf(runId) }
}

/** 结算包：测试侧扮演「中心」——用 settle 令牌对载荷做 HMAC。 */
function buildEnvelope(caps, opened, overrides = {}) {
  const gateId = overrides.gateId ?? opened.payload.gateId
  const settle = overrides.settle ?? caps.settleCapabilityOf(gateId)
  const base = normalizeSettlementEnvelope({
    eventId: 'ce-1',
    gateId,
    attempt: opened.payload.attempt,
    decision: 'approve',
    source: 'human',
    channel: 'host-approval',
    evidenceClass: 'HOST_APPROVAL',
    requestDigest: opened.payload.requestDigest,
    receipt: { hostApprovalRef: 'APR-SETTLE' },
    actor: 'user-1',
    rationale: '同意发布',
    ...overrides,
  })
  // 补上 payloadDigest 后重新归一：调用方递交给引擎的 envelope 是「已含摘要」的完整形态。
  return { envelope: normalizeSettlementEnvelope({ ...base, payloadDigest: settlementPayloadDigest(settle, base) }), settle }
}

function settle(h, packet) {
  return h.engine.applySettlement(h.runId, packet.settle, packet.envelope, { flowInput: h.compiled, journal: h.journal })
}

async function capture(promise) {
  try {
    return { ok: true, value: await promise }
  } catch (error) {
    return { ok: false, error }
  }
}

const straysOf = (records) => entriesOf(records, GATE_STRAY).map((entry) => entry.payload)
const appliedOf = (records) => entriesOf(records, GATE_APPLIED).map((entry) => entry.payload)
const decidedOf = (records) => entriesOf(records, GATE_DECIDED).map((entry) => entry.payload)

function assertSettledLedger(records, runId) {
  assert.equal(verifyJournal(records).ok, true, '账本 hash 链完好')
  const pathOrder = validateLedgerPathOrder(records)
  assert.equal(pathOrder.ok, true, `路径序合法：${JSON.stringify(pathOrder.violations ?? pathOrder)}`)
  assert.equal(entriesOf(records, RUN_CREATED).length, 1)
  assert.equal(entriesOf(records, RUN_CREATED)[0].run, runId, '单 run 账本（entry.run）')
}

// ───────────────────────── A. 令牌与 gateId 派生 ─────────────────────────

t('[U-21] 能力令牌：run/created 只落 writer 指纹；挂起后可取 settle 令牌；明文不入账本与返回值；收口后清零', async () => {
  const h = await suspendedRun('R-U19-CAP')
  assert.equal(h.first.status, 'suspended')
  assert.ok(h.caps && typeof h.caps === 'object', '挂起 run 可取能力视图')
  assert.equal(h.caps.runId, h.runId)
  assert.match(h.caps.writer, /^wrt1-[0-9a-f]{64}$/)
  assert.match(h.caps.publish, /^pub1-[0-9a-f]{64}$/)
  assert.equal('runKey' in h.caps, false, '能力视图不含 runKey')
  const settleToken = h.caps.settleCapabilityOf(h.gateId)
  assert.match(settleToken, /^stl1-[0-9a-f]{64}$/)
  assert.equal(settleToken, h.caps.settleCapabilityOf(h.gateId), '派生稳定')
  assert.notEqual(settleToken, h.caps.settleCapabilityOf('g-' + '0'.repeat(32)), '按门禁派生')

  const created = entriesOf(h.records, RUN_CREATED)[0]
  assert.equal(created.payload.writerFingerprint, sha256Hex(h.caps.writer), '账本只落 writer 指纹')
  const text = JSON.stringify(h.records) + JSON.stringify(h.first)
  for (const secret of [h.caps.writer, h.caps.publish, settleToken]) {
    assert.equal(text.includes(secret), false, '令牌明文不入账本/返回值')
  }

  const result = await settle(h, buildEnvelope(h.caps, h.opened))
  assert.equal(result.status, 'succeeded')
  assert.equal(h.engine.capabilitiesOf(h.runId), null, 'run 收口后令牌清零')
  assertSettledLedger(h.journal.snapshot(), h.runId)
})

t('[U-21] capabilityRunKey 测试注入：同 key 同 runId → 同令牌；缺省取随机；非法 key → E_USAGE 零账本；flow 面不铸造', async () => {
  const key = 'a'.repeat(64)
  const a1 = await suspendedRun('R-U19-KEY-A', { runOptions: { capabilityRunKey: key } })
  const a2 = await suspendedRun('R-U19-KEY-A', { runOptions: { capabilityRunKey: key } })
  const b = await suspendedRun('R-U19-KEY-B', { runOptions: { capabilityRunKey: key } })
  assert.equal(a1.caps.writer, a2.caps.writer, '同 key 同 runId → 同 writer')
  assert.notEqual(a1.caps.writer, b.caps.writer, '不同 runId → 不同 writer')
  assert.equal(deriveSettleCapability(key, a1.gateId), a1.caps.settleCapabilityOf(a1.gateId), 'settle = HMAC(runKey, gateId)')
  assert.equal(a1.opened.payload.gateId, a2.opened.payload.gateId, '同 runId 同题 → 同 gateId')

  const r1 = mintRunCapabilities({ runId: 'R' })
  const r2 = mintRunCapabilities({ runId: 'R' })
  assert.notEqual(r1.runKey, r2.runKey, '缺省 runKey 取密码学随机')
  assert.notEqual(r1.writer, mintRunCapabilities({ runId: 'R', runKey: key }).writer, '随机 runKey 与注入 runKey 派生不同令牌')
  assert.throws(() => mintRunCapabilities({ runId: '' }), (error) => error.code === 'E_USAGE')

  const executor = new FakeSessionExecutor()
  const bad = makeHarness(gateDef('ure-settlement-bad-key'), executor, 'R-U19-KEY-BAD')
  const rejected = await capture(runDag(bad, { approvalPort: pendingPort(), capabilityRunKey: 'nothex' }))
  assert.equal(rejected.ok, false)
  assert.equal(rejected.error.code, 'E_USAGE')
  assert.equal(bad.journal.snapshot().length, 0, '非法 runKey 在取锁/建账本之前拒绝（零副作用）')

  const flowHarness = makeHarness(gateDef('ure-settlement-flow-key'), new FakeSessionExecutor(), 'R-U19-KEY-FLOW', {}, 'flow')
  const flowRun = await flowHarness.engine.run(flowHarness.compiled, {
    runId: flowHarness.runId,
    journal: flowHarness.journal,
    approvalPort: pendingPort(),
    capabilityRunKey: 'nothex',
  })
  assert.equal(flowRun.status, 'suspended', 'flow 面不读取 capabilityRunKey（非法值也不报错）')
  assert.equal(flowHarness.engine.capabilitiesOf(flowHarness.runId), null, 'flow 面不铸造令牌')
  const flowCreated = entriesOf(flowHarness.journal.snapshot(), RUN_CREATED)[0]
  assert.equal('writerFingerprint' in flowCreated.payload, false)
})

t('[U-23] gateId 派生分面：dag = g-<32hex>（runId/path/attempt/题目/选项），gate/opened 带摘要四字段；flow 面不变', async () => {
  const h = await suspendedRun('R-U19-GID-A')
  const opened = h.opened.payload
  assert.match(h.gateId, /^g-[0-9a-f]{32}$/)
  assert.equal(opened.questionDigest, questionDigestOf(opened.prompt))
  assert.equal(opened.choicesDigest, choicesDigestOf(opened.choices))
  assert.equal(
    h.gateId,
    deriveGateId({
      runId: h.runId,
      path: '/',
      planId: null,
      attempt: 1,
      questionDigest: opened.questionDigest,
      choicesDigest: opened.choicesDigest,
    }),
  )
  assert.equal(opened.requestDigest, requestDigestOf({ gateId: h.gateId, attempt: 1, questionDigest: opened.questionDigest, choicesDigest: opened.choicesDigest }))
  assert.equal(opened.evidenceClassRequired, DEFAULT_EVIDENCE_CLASS_REQUIRED, '未声明 → 引擎缺省 AUTHENTICATED_BROWSER')

  const other = await suspendedRun('R-U19-GID-B')
  assert.notEqual(other.gateId, h.gateId, '跨 run 同题不同 gateId')
  assert.equal(
    deriveGateId({ runId: h.runId, path: '/', planId: null, attempt: 1, questionDigest: questionDigestOf('改过的题目'), choicesDigest: opened.choicesDigest }) === h.gateId,
    false,
    '改题 → 不同 gateId',
  )

  const flowHarness = makeHarness(gateDef('ure-settlement-flow-gid'), new FakeSessionExecutor(), 'R-U19-GID-FLOW', {}, 'flow')
  await flowHarness.engine.run(flowHarness.compiled, { runId: flowHarness.runId, journal: flowHarness.journal, approvalPort: pendingPort() })
  const flowOpened = entriesOf(flowHarness.journal.snapshot(), GATE_OPENED)[0].payload
  assert.ok(!flowOpened.gateId.startsWith('g-'), `flow 面 gateId 仍是 M1 形态：${flowOpened.gateId}`)
  for (const field of ['questionDigest', 'choicesDigest', 'requestDigest', 'evidenceClassRequired']) {
    assert.equal(field in flowOpened, false, `flow 面 gate/opened 无 ${field}`)
  }
})

// ───────────────────────── B. 结算五步校验 ─────────────────────────

t('[U-21 正] 合法结算：gate/decided 两轴入账 + gate/applied{resumed} + 续跑 SUCCEEDED', async () => {
  const h = await suspendedRun('R-U19-OK')
  const packet = buildEnvelope(h.caps, h.opened, { eventId: 'ce-ok-1' })
  const result = await settle(h, packet)
  assert.equal(result.status, 'succeeded')
  const records = h.journal.snapshot()
  assertSettledLedger(records, h.runId)

  const resumedIdx = records.findIndex((entry) => entry.event === RUN_RESUMED)
  const decidedIdx = records.findIndex((entry) => entry.event === GATE_DECIDED)
  const appliedIdx = records.findIndex((entry) => entry.event === GATE_APPLIED)
  const endedIdx = records.findIndex((entry) => entry.event === RUN_ENDED)
  assert.ok(resumedIdx > -1 && decidedIdx > resumedIdx, 'run/resumed 先于 gate/decided')
  assert.equal(appliedIdx, decidedIdx + 1, 'gate/applied 紧随 gate/decided')
  assert.ok(endedIdx > appliedIdx, 'run/ended 在 gate/applied 之后')

  const decidedEntry = records[decidedIdx]
  assert.equal(decidedEntry.order.nodeId, 'g')
  assert.equal(decidedEntry.order.attempt, 1)
  assert.deepEqual(decidedEntry.payload, {
    gateId: h.gateId,
    nodeId: 'g',
    attempt: 1,
    decision: 'approve',
    decisionSource: 'human',
    at: decidedEntry.payload.at,
    path: '/',
    planId: null,
    source: 'human',
    evidenceClass: 'HOST_APPROVAL',
    channel: 'host-approval',
    centerEventId: 'ce-ok-1',
    requestDigest: h.opened.payload.requestDigest,
    actor: 'user-1',
    settledBy: 'engine',
    settleCapabilityFingerprint: sha256Hex(packet.settle),
    receipt: {
      nonce: decidedEntry.payload.receipt.nonce,
      oneShot: true,
      settledAt: decidedEntry.payload.receipt.settledAt,
      hostApprovalRef: 'APR-SETTLE',
    },
    approvalRef: 'APR-SETTLE',
    rationale: '同意发布',
  })
  assert.equal('amendVars' in decidedEntry.payload, false, '无 amend 时不落 amendVars 键')
  assert.match(decidedEntry.payload.receipt.nonce, /^[0-9a-f]{32}$/)

  const applied = appliedOf(records)
  assert.equal(applied.length, 1)
  assertPayloadWithAudit(applied[0], {
    gateId: h.gateId,
    nodeId: 'g',
    path: '/',
    planId: null,
    attempt: 1,
    centerEventId: 'ce-ok-1',
    idempotencyKey: settlementIdempotencyKey(h.gateId, 1),
    result: 'resumed',
  }, 'gate/applied 字段', { gate: true })
  assert.equal(applied[0].idempotencyKey, canonicalJson([h.gateId, 1]))
  assert.equal(entriesOf(records, GATE_STRAY).length, 0)
  assert.equal(JSON.stringify(records).includes(packet.settle), false, 'settle 令牌明文不入账本')
})

t('[U-21 负] 无令牌 / 错令牌 / 载荷被改 → stray{gate-mismatch/bad-envelope}，门禁保持等待；之后合法结算成功', async () => {
  const h = await suspendedRun('R-U19-TOKEN')
  const good = buildEnvelope(h.caps, h.opened)
  const before = h.journal.snapshot().length

  const a = await capture(settle(h, { settle: undefined, envelope: good.envelope }))
  assert.equal(a.ok, false)
  assert.equal(a.error.code, 'E_GATE_STRAY')
  assert.equal(a.error.details.reason, 'gate-mismatch')
  assert.equal(a.error.details.detail, 'bad-envelope')
  assert.equal(a.error.details.gateId, h.gateId)

  const wrongToken = deriveSettleCapability('b'.repeat(64), h.gateId)
  const b = await capture(settle(h, buildEnvelope(h.caps, h.opened, { settle: wrongToken })))
  assert.equal(b.ok, false)
  assert.equal(b.error.code, 'E_GATE_STRAY')
  assert.equal(b.error.details.detail, 'bad-envelope')

  const tampered = await capture(settle(h, { settle: good.settle, envelope: { ...good.envelope, decision: 'reject' } }))
  assert.equal(tampered.ok, false)
  assert.equal(tampered.error.code, 'E_GATE_STRAY')

  const records = h.journal.snapshot()
  const strays = straysOf(records)
  assert.equal(strays.length, 3, '每次拒绝都留痕')
  assert.deepEqual(Object.keys(strays[0]).sort(), [
    'actor',
    'attempt',
    'channel',
    'detail',
    'envelopeDigest',
    'evidenceClass',
    'evidenceClassRequired',
    'gateId',
    'nodeId',
    'path',
    'planId',
    'reason',
    'settleCapabilityFingerprint',
    'source',
    'triggerEventRef',
  ].sort())
  assertPayloadWithAudit(
    { ...strays[0], triggerEventRef: undefined, envelopeDigest: undefined },
    {
      gateId: h.gateId,
      nodeId: 'g',
      path: '/',
      planId: null,
      attempt: 1,
      reason: 'gate-mismatch',
      detail: 'bad-envelope',
      triggerEventRef: undefined,
      envelopeDigest: undefined,
      source: 'human',
      channel: 'host-approval',
      evidenceClass: 'HOST_APPROVAL',
      evidenceClassRequired: 'AUTHENTICATED_BROWSER',
      settleCapabilityFingerprint: sha256Hex(good.settle),
    },
    'gate/stray 字段',
    { gate: true },
  )
  const openedEntry = records.find((entry) => entry.event === GATE_OPENED)
  assert.deepEqual(strays[0].triggerEventRef, { runId: h.runId, seq: openedEntry.seq, eventHash: openedEntry.hash })
  assert.equal(strays[1].settleCapabilityFingerprint, sha256Hex(good.settle), '指纹是引擎派生令牌的指纹，不是呈现令牌的')
  assert.equal(entriesOf(records, GATE_DECIDED).length, 0)
  assert.equal(entriesOf(records, GATE_APPLIED).length, 0)
  assert.equal(entriesOf(records, RUN_ENDED).length, 0)
  assert.equal(h.engine.capabilitiesOf(h.runId) !== null, true, 'run 仍挂起、令牌仍有效')
  assert.equal(verifyJournal(records).ok, true)

  const stillPending = await capture(h.engine.resume(h.compiled, h.runId, { journal: h.journal }))
  assert.equal(stillPending.ok, false)
  assert.equal(stillPending.error.code, 'E_GATE_PENDING', '门禁未被拒绝的结算改变状态')
  assert.ok(h.journal.snapshot().length >= before + 3)

  const result = await settle(h, good)
  assert.equal(result.status, 'succeeded')
  const after = h.journal.snapshot()
  assert.equal(straysOf(after).length, 3, '成功结算不再新增 stray')
  assert.equal(decidedOf(after).length, 1)
  assertSettledLedger(after, h.runId)
})

t('[U-22] 幂等：已结算门禁重复结算 → stray{duplicate}，不产生第二个 decided', async () => {
  const h = await suspendedRun('R-U19-DUP')
  const packet = buildEnvelope(h.caps, h.opened)
  const first = await settle(h, packet)
  assert.equal(first.status, 'succeeded')

  const again = await capture(settle(h, packet))
  assert.equal(again.ok, false)
  assert.equal(again.error.code, 'E_GATE_STRAY')
  assert.equal(again.error.details.reason, 'duplicate')
  assert.equal(again.error.details.detail, 'duplicate')

  const records = h.journal.snapshot()
  assert.equal(decidedOf(records).length, 1, 'decided 只有一条')
  const strays = straysOf(records)
  assert.equal(strays.length, 1)
  assert.equal(strays[0].reason, 'duplicate')
  assert.equal(strays[0].detail, 'duplicate')
  assert.equal(strays[0].settleCapabilityFingerprint, null, '已结算门禁无需秘密即可判定，不留令牌指纹')
  const decidedEntry = records.find((entry) => entry.event === GATE_DECIDED)
  assert.deepEqual(strays[0].triggerEventRef, { runId: h.runId, seq: decidedEntry.seq, eventHash: decidedEntry.hash }, '触发引用指向 decided')
  assert.equal(appliedOf(records).length, 1)
  assert.equal(entriesOf(records, RUN_ENDED).length, 1, 'run 不被二次收口')
  assertSettledLedger(records, h.runId)
})

t('[U-23] 归属：未知 gateId → not-found；attempt 错 → attempt-mismatch；requestDigest 错/改题/越权 decision/自报证据类 → digest-mismatch', async () => {
  const h = await suspendedRun('R-U19-OWN')
  const other = await suspendedRun('R-U19-OWN-OTHER')

  const notFound = buildEnvelope(h.caps, h.opened, { gateId: 'g-' + '0'.repeat(32) })
  const a = await capture(settle(h, notFound))
  assert.equal(a.error.code, 'E_GATE_STRAY')
  assert.equal(a.error.details.reason, 'gate-mismatch')
  assert.equal(a.error.details.detail, 'not-found')

  const badAttempt = await capture(settle(h, buildEnvelope(h.caps, h.opened, { attempt: 2 })))
  assert.equal(badAttempt.error.details.detail, 'attempt-mismatch')

  const badDigest = await capture(settle(h, buildEnvelope(h.caps, h.opened, { requestDigest: 'sha256:' + '0'.repeat(64) })))
  assert.equal(badDigest.error.details.reason, 'gate-mismatch')
  assert.equal(badDigest.error.details.detail, 'digest-mismatch')

  const foreignDigest = await capture(settle(h, buildEnvelope(h.caps, h.opened, { requestDigest: other.opened.payload.requestDigest })))
  assert.equal(foreignDigest.error.details.detail, 'digest-mismatch', '别的门禁的题目摘要不被接受')

  const selfReported = await capture(settle(h, buildEnvelope(h.caps, h.opened, { evidenceClass: 'AUTHENTICATED_BROWSER' })))
  assert.equal(selfReported.error.details.detail, 'digest-mismatch', 'evidenceClass 由引擎派生，不信自报')

  const strays = straysOf(h.journal.snapshot())
  assert.equal(strays.length, 5)
  assert.equal(strays[0].nodeId, null, '未知 gateId 无归属节点')
  assert.equal(strays[0].attempt, 1)
  const createdEntry = entriesOf(h.records, RUN_CREATED)[0]
  assert.deepEqual(strays[0].triggerEventRef, { runId: h.runId, seq: createdEntry.seq, eventHash: createdEntry.hash }, '未知 gateId 的触发引用退回 run/created')
  assert.equal(strays[1].attempt, 1, 'attempt 取账本记录的门禁 attempt，不取自报')
  assert.equal(strays[4].evidenceClass, 'AUTHENTICATED_BROWSER', 'stray 原样留痕自报的证据类，供审计比对')

  const narrowed = await suspendedRun('R-U19-OWN-CHOICES', { gateConfig: { choices: ['approve', 'reject'] } })
  const amend = await capture(settle(narrowed, buildEnvelope(narrowed.caps, narrowed.opened, { decision: 'amend' })))
  assert.equal(amend.error.code, 'E_GATE_STRAY')
  assert.equal(amend.error.details.detail, 'digest-mismatch', 'decision 不在 choices 内')
  assert.equal(decidedOf(narrowed.journal.snapshot()).length, 0)
})

t('[U-24] 跨进程：新引擎实例无进程内令牌 → E_GATE_RESUME_UNSUPPORTED（零账本）；宿主 approvalRef 通道在新进程仍可用', async () => {
  const h = await suspendedRun('R-U19-XPROC')
  const packet = buildEnvelope(h.caps, h.opened)
  const other = new FlowEngine({ executors: { default: h.executor, session: h.executor }, clock: new VirtualClock(0) })
  assert.equal(other.capabilitiesOf(h.runId), null, '令牌是进程内的')

  const before = h.journal.snapshot().length
  const rejected = await capture(other.applySettlement(h.runId, packet.settle, packet.envelope, { flowInput: h.compiled, journal: h.journal }))
  assert.equal(rejected.ok, false)
  assert.equal(rejected.error.code, 'E_GATE_RESUME_UNSUPPORTED')
  assert.equal(rejected.error.details.reason, 'capability-lost')
  assert.equal(h.journal.snapshot().length, before, '零账本：不写 stray、不改门禁状态')

  const resumed = await other.resume(h.compiled, h.runId, {
    journal: h.journal,
    approvalPort: mintRefPort('APR-HOST-1'),
    gate: { gateId: h.gateId, decision: 'approve', approvalRef: 'APR-HOST-1' },
  })
  assert.equal(resumed.status, 'succeeded', '宿主 approvalRef 通道不依赖进程内令牌')
  const decided = decidedOf(h.journal.snapshot())[0]
  assert.equal(decided.evidenceClass, 'HOST_APPROVAL')
  assert.equal(decided.channel, 'host-approval')
  assert.equal(decided.settledBy, 'in-call')
})

t('[U-26] run 已 CANCELLED 后迟到的结算 → stray{late-after-cancel}，run 不复活', async () => {
  const executor = new FakeSessionExecutor()
  const h = makeHarness(gateDef('ure-settlement-R-U19-LATE'), executor, 'R-U19-LATE')
  const running = runDag(h, { approvalPort: hangPort() })
  await waitFor(() => entriesOf(h.journal.snapshot(), GATE_OPENED).length === 1, { timeoutMs: 10_000 })
  const openedEntry = entriesOf(h.journal.snapshot(), GATE_OPENED)[0]
  const packet = buildEnvelope(h.engine.capabilitiesOf(h.runId), { payload: openedEntry.payload })
  h.engine.cancel('by test', h.runId)
  const first = await Promise.race([running, new Promise((_resolve, reject) => setTimeout(() => reject(new Error('cancel 未收口')), 10_000))])
  assert.equal(first.status, 'cancelled')
  assert.equal(h.engine.capabilitiesOf(h.runId), null, '取消收口后令牌清零')
  const before = h.journal.snapshot().length

  const late = await capture(settle(h, packet))
  assert.equal(late.ok, false)
  assert.equal(late.error.code, 'E_GATE_STRAY')
  assert.equal(late.error.details.reason, 'late-after-cancel')

  const records = h.journal.snapshot()
  assert.equal(records.length, before + 1)
  const strays = straysOf(records)
  assert.equal(strays.length, 1)
  assert.equal(strays[0].reason, 'late-after-cancel')
  assert.equal(strays[0].detail, 'run-terminal')
  assert.equal(strays[0].runStatus, 'cancelled')
  assert.equal(strays[0].settleCapabilityFingerprint, null)
  assert.equal(entriesOf(records, RUN_ENDED).length, 1, 'run 不被二次收口')
  assert.equal(entriesOf(records, GATE_DECIDED).length, 0, '已取消的门禁不被结算')
  assert.equal(entriesOf(records, GATE_CANCELLED).length, 1)
  assert.equal(entriesOf(records, RUN_RESUMED).length, 0)
  assertSettledLedger(records, h.runId)
})

t('[U-26 对照] 已 CANCELLED 的 run 经宿主 approvalRef 通道 resume → E_RUN_CANCELLED（不复活、零新增账本）——例外只对结算通道开放', async () => {
  const executor = new FakeSessionExecutor()
  const h = makeHarness(gateDef('ure-settlement-R-U19-NOREVIVE'), executor, 'R-U19-NOREVIVE')
  const running = runDag(h, { approvalPort: hangPort() })
  await waitFor(() => entriesOf(h.journal.snapshot(), GATE_OPENED).length === 1, { timeoutMs: 10_000 })
  const gateId = entriesOf(h.journal.snapshot(), GATE_OPENED)[0].payload.gateId
  h.engine.cancel('by test', h.runId)
  const first = await Promise.race([running, new Promise((_resolve, reject) => setTimeout(() => reject(new Error('cancel 未收口')), 10_000))])
  assert.equal(first.status, 'cancelled')
  const before = h.journal.snapshot().length

  const revived = await capture(
    h.engine.resume(h.compiled, h.runId, {
      journal: h.journal,
      approvalPort: mintRefPort('APR-NOREVIVE'),
      gate: { gateId, decision: 'approve', approvalRef: 'APR-NOREVIVE' },
    }),
  )
  assert.equal(revived.ok, false)
  assert.equal(revived.error.code, 'E_RUN_CANCELLED')
  const records = h.journal.snapshot()
  assert.equal(records.length, before, '宿主通道拒绝是零账本')
  assert.equal(entriesOf(records, GATE_DECIDED).length, 0)
  assert.equal(entriesOf(records, RUN_RESUMED).length, 0)
  assert.equal(entriesOf(records, RUN_ENDED).length, 1, 'run 不被二次收口')
})

t('[U-45] 证据下限：HOST_APPROVAL 门禁收到面板回执（AUTHENTICATED_BROWSER）→ stray{evidence-below-required}；宿主回执放行', async () => {
  const h = await suspendedRun('R-U19-HA', { gateConfig: { evidenceClassRequired: 'HOST_APPROVAL' } })
  assert.equal(h.opened.payload.evidenceClassRequired, 'HOST_APPROVAL')
  const panel = buildEnvelope(h.caps, h.opened, {
    eventId: 'ce-panel-1',
    channel: 'panel',
    evidenceClass: 'AUTHENTICATED_BROWSER',
    receipt: { panelReceiptId: 'pr-7' },
    actor: 'user-panel',
  })
  const rejected = await capture(settle(h, panel))
  assert.equal(rejected.ok, false)
  assert.equal(rejected.error.code, 'E_GATE_STRAY')
  assert.equal(rejected.error.details.reason, 'evidence-below-required')
  assert.equal(rejected.error.details.detail, 'evidence-below-required')
  const stray = straysOf(h.journal.snapshot())[0]
  assert.equal(stray.evidenceClass, 'AUTHENTICATED_BROWSER')
  assert.equal(stray.evidenceClassRequired, 'HOST_APPROVAL')
  assert.equal(stray.channel, 'panel')
  assert.equal(stray.reason, 'evidence-below-required')
  assert.equal(decidedOf(h.journal.snapshot()).length, 0)

  const result = await settle(h, buildEnvelope(h.caps, h.opened, { eventId: 'ce-host-1' }))
  assert.equal(result.status, 'succeeded')
  const decided = decidedOf(h.journal.snapshot())[0]
  assert.equal(decided.evidenceClass, 'HOST_APPROVAL')
  assert.equal(decided.channel, 'host-approval')
  assert.equal(decided.centerEventId, 'ce-host-1')
  assert.equal(straysOf(h.journal.snapshot()).length, 1)
})

t('[U-45] 缺省门禁（AUTHENTICATED_BROWSER）：TIMEOUT 结算 → 证据不足；面板回执放行并如实记两轴；policy_auto 结算受 HB-5 约束', async () => {
  const h = await suspendedRun('R-U19-DEFAULT')
  const timeout = await capture(
    settle(h, buildEnvelope(h.caps, h.opened, { eventId: 'ce-to-1', source: 'timeout', channel: null, evidenceClass: 'TIMEOUT', receipt: null, actor: 'engine' })),
  )
  assert.equal(timeout.error.code, 'E_GATE_STRAY')
  assert.equal(timeout.error.details.reason, 'evidence-below-required')
  assert.equal(straysOf(h.journal.snapshot())[0].evidenceClass, 'TIMEOUT')

  const result = await settle(
    h,
    buildEnvelope(h.caps, h.opened, {
      eventId: 'ce-panel-8',
      channel: 'panel',
      evidenceClass: 'AUTHENTICATED_BROWSER',
      receipt: { panelReceiptId: 'pr-8' },
      actor: 'user-panel',
    }),
  )
  assert.equal(result.status, 'succeeded')
  const decided = decidedOf(h.journal.snapshot())[0]
  assert.equal(decided.decisionSource, 'human')
  assert.equal(decided.evidenceClass, 'AUTHENTICATED_BROWSER', '证据类由通道派生，不冒充 HOST_APPROVAL')
  assert.equal(decided.channel, 'panel')
  assert.equal(decided.receipt.panelReceiptId, 'pr-8')
  assert.equal(decided.receipt.hostApprovalRef, undefined)
  assert.equal(decided.receipt.oneShot, true)
  assert.equal(appliedOf(h.journal.snapshot())[0].centerEventId, 'ce-panel-8')

  const auto = await suspendedRun('R-U19-AUTO')
  const before = auto.journal.snapshot().length
  const policy = await capture(
    settle(auto, buildEnvelope(auto.caps, auto.opened, { eventId: 'ce-auto-1', source: 'policy_auto', channel: null, evidenceClass: 'PLATFORM_POLICY', receipt: null, actor: 'engine' })),
  )
  assert.equal(policy.ok, false)
  assert.equal(policy.error.code, 'E_GATE_APPROVAL_REQUIRED', 'safe 档 policy_auto 不满足 HB-5')
  assert.equal(auto.journal.snapshot().length, before, '零账本')
})

t('[结算] reject → gate/applied{rejected}，run FAILED（E_GATE_REJECTED）', async () => {
  const h = await suspendedRun('R-U19-REJECT')
  const result = await settle(h, buildEnvelope(h.caps, h.opened, { decision: 'reject', rationale: '不同意' }))
  assert.equal(result.status, 'failed')
  assert.ok(JSON.stringify(result.error ?? result).includes('E_GATE_REJECTED'))
  const records = h.journal.snapshot()
  const decided = decidedOf(records)[0]
  assert.equal(decided.decision, 'reject')
  assert.equal(decided.rationale, '不同意')
  assertPayloadWithAudit(appliedOf(records)[0], {
    gateId: h.gateId,
    nodeId: 'g',
    path: '/',
    planId: null,
    attempt: 1,
    centerEventId: 'ce-1',
    idempotencyKey: settlementIdempotencyKey(h.gateId, 1),
    result: 'rejected',
  }, 'gate/applied 字段', { gate: true })
  assert.equal(entriesOf(records, RUN_ENDED)[0].payload.status, 'failed')
  assertSettledLedger(records, h.runId)
})

t('[结算] amend：无白名单 → E_GATE_AMEND_DENIED（零账本）；approve 携带 amendVars → bad-envelope；白名单内 → 写入并续跑', async () => {
  const h = await suspendedRun('R-U19-AMEND')
  const before = h.journal.snapshot().length
  const denied = await capture(settle(h, buildEnvelope(h.caps, h.opened, { decision: 'amend', amendVars: { tone: 'warm' } })))
  assert.equal(denied.ok, false)
  assert.equal(denied.error.code, 'E_GATE_AMEND_DENIED')
  assert.equal(h.journal.snapshot().length, before, '零账本')

  const smuggled = await capture(settle(h, buildEnvelope(h.caps, h.opened, { amendVars: { tone: 'warm' } })))
  assert.equal(smuggled.error.code, 'E_GATE_STRAY')
  assert.equal(smuggled.error.details.detail, 'bad-envelope', '非 amend 决策携带 amendVars')
  assert.equal(decidedOf(h.journal.snapshot()).length, 0)

  const ok = await suspendedRun('R-U19-AMEND-OK', {
    gateConfig: { amendVarWhitelist: ['vars.tone'] },
    extra: { variables: { tone: 'neutral' } },
  })
  const result = await settle(ok, buildEnvelope(ok.caps, ok.opened, { decision: 'amend', amendVars: { tone: 'warm' } }))
  assert.equal(result.status, 'succeeded')
  const decided = decidedOf(ok.journal.snapshot())[0]
  assert.equal(decided.decision, 'amend')
  assert.deepEqual(decided.amendVars, { tone: 'warm' })
  const varSet = ok.journal.snapshot().filter((entry) => entry.event === 'var/set')
  assert.equal(varSet.length, 1)
  assert.equal(varSet[0].payload.name, 'tone')
  assert.equal(varSet[0].payload.value, 'warm')
  assert.equal(varSet[0].payload.by, 'approval-channel')
  assert.equal(appliedOf(ok.journal.snapshot())[0].result, 'resumed')
})

// ───────────────────────── C. 通道互斥与引擎面隔离 ─────────────────────────

t('[隔离] settlement 与 gate 互斥；applySettlement 不得自带 settlement/gate；flow 面不开放；envelope 缺 gateId → E_USAGE', async () => {
  const h = await suspendedRun('R-U19-EXCL')
  const packet = buildEnvelope(h.caps, h.opened)
  const before = h.journal.snapshot().length

  const both = await capture(
    h.engine.resume(h.compiled, h.runId, {
      journal: h.journal,
      settlement: { settleCapability: packet.settle, envelope: packet.envelope },
      gate: { gateId: h.gateId, decision: 'approve', approvalRef: 'APR-1' },
    }),
  )
  assert.equal(both.ok, false)
  assert.equal(both.error.code, 'E_USAGE')
  assert.match(both.error.message, /互斥/)

  const nested = await capture(
    h.engine.applySettlement(h.runId, packet.settle, packet.envelope, { flowInput: h.compiled, journal: h.journal, settlement: { settleCapability: 'x', envelope: packet.envelope } }),
  )
  assert.equal(nested.error.code, 'E_USAGE')
  const withGate = await capture(h.engine.applySettlement(h.runId, packet.settle, packet.envelope, { flowInput: h.compiled, journal: h.journal, gate: {} }))
  assert.equal(withGate.error.code, 'E_USAGE')

  const noGateId = await capture(h.engine.applySettlement(h.runId, packet.settle, { ...packet.envelope, gateId: undefined }, { flowInput: h.compiled, journal: h.journal }))
  assert.equal(noGateId.error.code, 'E_USAGE')

  const flowHarness = makeHarness(gateDef('ure-settlement-flow-excl'), new FakeSessionExecutor(), 'R-U19-EXCL-FLOW', {}, 'flow')
  await flowHarness.engine.run(flowHarness.compiled, { runId: flowHarness.runId, journal: flowHarness.journal, approvalPort: pendingPort() })
  const flowBefore = flowHarness.journal.snapshot().length
  const flowRejected = await capture(
    flowHarness.engine.applySettlement(flowHarness.runId, 'stl1-x', packet.envelope, { flowInput: flowHarness.compiled, journal: flowHarness.journal }),
  )
  assert.equal(flowRejected.error.code, 'E_USAGE')
  assert.equal(flowHarness.journal.snapshot().length, flowBefore, 'flow 面零账本')
  assert.equal(h.journal.snapshot().length, before, '以上拒绝全部零账本')
  assert.equal(entriesOf(h.journal.snapshot(), GATE_STRAY).length, 0)
})

t('[宿主通道] dag 面 resume{gate} 同样落 gate/applied；decided 两轴 = HOST_APPROVAL / host-approval', async () => {
  const h = await suspendedRun('R-U19-HOSTCH')
  const result = await h.engine.resume(h.compiled, h.runId, {
    journal: h.journal,
    approvalPort: mintRefPort('APR-HOST-2'),
    gate: { gateId: h.gateId, decision: 'approve', approvalRef: 'APR-HOST-2' },
  })
  assert.equal(result.status, 'succeeded')
  const records = h.journal.snapshot()
  const decided = decidedOf(records)[0]
  assert.equal(decided.decisionSource, 'human')
  assert.equal(decided.evidenceClass, 'HOST_APPROVAL')
  assert.equal(decided.channel, 'host-approval')
  assert.equal(decided.settledBy, 'in-call')
  assert.equal(decided.centerEventId, null)
  assertPayloadWithAudit(appliedOf(records)[0], {
    gateId: h.gateId,
    nodeId: 'g',
    path: '/',
    planId: null,
    attempt: 1,
    centerEventId: null,
    idempotencyKey: settlementIdempotencyKey(h.gateId, 1),
    result: 'resumed',
  }, 'gate/applied 字段', { gate: true })
  assertSettledLedger(records, h.runId)
})

t('[宿主通道] policy_auto 裁决（HB-5 四条件满足）对缺省门禁 = 同秩 → 放行：decided 记 PLATFORM_POLICY、无 stray', async () => {
  // PLATFORM_POLICY ≈ AUTHENTICATED_BROWSER 同秩 → 满足缺省门禁；对 HOST_APPROVAL 门禁则不足（下一用例）。
  // 构造：relaxed + 显式 onTimeout=fail + timeoutMs ≥ 下限 60_000（HB-5 正例条件），否则会先被 HB-5 以零账本拒绝。
  const h = await suspendedRun('R-U19-HOSTCH-PA', {
    gateConfig: { timeoutMs: 60_000, onTimeout: 'fail' },
    extra: { permissions: { tier: 'relaxed' } },
  })
  const port = approvalPort()
  port.mint('APR-PA-RESUME', { gateId: h.gateId, decision: 'approve', source: 'policy_auto' })
  const result = await h.engine.resume(h.compiled, h.runId, {
    journal: h.journal,
    approvalPort: port,
    gate: { gateId: h.gateId, decision: 'approve', approvalRef: 'APR-PA-RESUME' },
  })
  // 缺省门禁要求 AUTHENTICATED_BROWSER；PLATFORM_POLICY 与之同秩 → 放行（「≈」= 同秩，不弱化）
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error ?? null))
  const decided = decidedOf(h.journal.snapshot())[0]
  assert.equal(decided.decisionSource, 'policy_auto')
  assert.equal(decided.evidenceClass, 'PLATFORM_POLICY')
  assert.equal(decided.channel, null)
  assert.equal(decided.settledBy, 'in-call')
  assert.equal(straysOf(h.journal.snapshot()).length, 0, '同秩证据满足缺省门禁：无 stray')
  assert.equal(appliedOf(h.journal.snapshot()).length, 1, 'gate/applied 恰一条')
})

t('[宿主通道 负] 同上但对 HOST_APPROVAL 门禁 → evidence-below-required；随后合法人工结算仍可恢复', async () => {
  const h = await suspendedRun('R-U19-HOSTCH-PA-HA', {
    gateConfig: { timeoutMs: 60_000, onTimeout: 'fail', evidenceClassRequired: 'HOST_APPROVAL' },
    extra: { permissions: { tier: 'relaxed' } },
  })
  const port = approvalPort()
  port.mint('APR-PA-RESUME-2', { gateId: h.gateId, decision: 'approve', source: 'policy_auto' })
  const before = h.journal.snapshot().length
  const rejected = await capture(
    h.engine.resume(h.compiled, h.runId, { journal: h.journal, approvalPort: port, gate: { gateId: h.gateId, decision: 'approve', approvalRef: 'APR-PA-RESUME-2' } }),
  )
  assert.equal(rejected.ok, false, JSON.stringify(rejected.value ?? null))
  assert.equal(rejected.error.code, 'E_GATE_STRAY')
  const records = h.journal.snapshot()
  assert.equal(records.length, before + 1, '只多一条 gate/stray')
  assert.equal(decidedOf(records).length, 0, '零 decided')
  const stray = straysOf(records)[0]
  assert.equal(stray.gateId, h.gateId)
  assert.equal(stray.reason, 'evidence-below-required')
  assert.equal(stray.detail, 'evidence-below-required')
  assert.equal(stray.source, 'policy_auto')
  assert.equal(stray.channel, null, 'policy_auto 无通道')
  assert.equal(stray.evidenceClass, 'PLATFORM_POLICY')
  assert.equal(stray.evidenceClassRequired, 'HOST_APPROVAL')
  assertSettledLedger(records, h.runId)
  // 门禁状态不变：随后合法的 HOST_APPROVAL 结算仍可恢复
  const resumed = await settle(h, buildEnvelope(h.caps, h.opened, { eventId: 'ce-after-stray' }))
  assert.equal(resumed.status, 'succeeded')
})

t('[同调用内] 插件 UI 裁决对 HOST_APPROVAL 门禁 → gate/stray + 节点失败；对缺省门禁 → decided 记 AUTHENTICATED_BROWSER / panel', async () => {
  const strict = makeHarness(gateDef('ure-settlement-inline-strict', { evidenceClassRequired: 'HOST_APPROVAL' }), new FakeSessionExecutor(), 'R-U19-INLINE-STRICT')
  const failed = await runDag(strict, {
    approvalPort: inlinePort({ kind: 'decision', decision: 'approve', source: 'human', ref: 'PUI-1', approvalChannel: 'plugin-ui' }),
  })
  assert.equal(failed.status, 'failed')
  assert.ok(JSON.stringify(failed.error ?? failed).includes('E_GATE_STRAY'))
  const strictRecords = strict.journal.snapshot()
  const stray = straysOf(strictRecords)[0]
  assert.equal(stray.reason, 'evidence-below-required')
  assert.equal(stray.evidenceClass, 'AUTHENTICATED_BROWSER')
  assert.equal(stray.evidenceClassRequired, 'HOST_APPROVAL')
  assert.equal(entriesOf(strictRecords, GATE_DECIDED).length, 0, '证据不足的裁决不计入结算')
  assert.equal(entriesOf(strictRecords, GATE_CANCELLED).length, 1)
  assert.equal(verifyJournal(strictRecords).ok, true)

  const lenient = makeHarness(gateDef('ure-settlement-inline-lenient'), new FakeSessionExecutor(), 'R-U19-INLINE-LENIENT')
  const passed = await runDag(lenient, {
    approvalPort: inlinePort({ kind: 'decision', decision: 'approve', source: 'human', ref: 'PUI-2', approvalChannel: 'plugin-ui' }),
  })
  assert.equal(passed.status, 'succeeded')
  const decided = decidedOf(lenient.journal.snapshot())[0]
  assert.equal(decided.evidenceClass, 'AUTHENTICATED_BROWSER')
  assert.equal(decided.channel, 'panel')
  assert.equal(decided.approvalChannel, 'plugin-ui')
  assert.equal(decided.settledBy, 'in-call')
  assert.equal(decided.receipt.panelReceiptId, 'PUI-2')
  assert.equal(decided.receipt.oneShot, true)
})

t('[同调用内] 宿主通道 → HOST_APPROVAL；超时 → TIMEOUT（如实记录，不冒充 human）', async () => {
  const host = makeHarness(gateDef('ure-settlement-inline-host'), new FakeSessionExecutor(), 'R-U19-INLINE-HOST')
  const passed = await runDag(host, { approvalPort: inlinePort({ kind: 'decision', decision: 'approve', source: 'human', ref: 'APR-IN-1' }) })
  assert.equal(passed.status, 'succeeded')
  const decided = decidedOf(host.journal.snapshot())[0]
  assert.equal(decided.evidenceClass, 'HOST_APPROVAL')
  assert.equal(decided.channel, 'host-approval')
  assert.equal(decided.receipt.hostApprovalRef, 'APR-IN-1')
  assert.equal('approvalChannel' in decided, false)

  const expiring = makeHarness(gateDef('ure-settlement-inline-timeout'), new FakeSessionExecutor(), 'R-U19-INLINE-TO')
  // 门禁超时由审批端口判定并返回 {kind:'timeout'}（M1 既有口径：引擎不另设计时器）
  const failed = await runDag(expiring, { approvalPort: inlinePort({ kind: 'timeout' }) })
  assert.equal(failed.status, 'failed')
  assert.ok(JSON.stringify(failed.error ?? failed).includes('E_GATE_TIMEOUT'))
  const timedOut = decidedOf(expiring.journal.snapshot())[0]
  assert.equal(timedOut.decision, 'timeout')
  assert.equal(timedOut.decisionSource, 'timeout')
  assert.equal(timedOut.evidenceClass, 'TIMEOUT')
  assert.equal(timedOut.channel, null)
  assert.equal(timedOut.receipt, null)
  assert.equal(timedOut.actor, 'engine')
})

// ───────────────────────── D. injectInterrupt 与令牌（T-U05 接口） ─────────────────────────

t('[T-U05 接口] closed 端口 + 原生 writer 令牌 → 放行到等待保护；伪造令牌 → E_CAPABILITY_DENIED', async () => {
  const h = await suspendedRun('R-U19-INTERRUPT')
  const forged = await capture(h.engine.injectInterrupt(h.runId, '/', { source: 'host-timer', capability: 'wrt1-' + 'f'.repeat(64), journal: h.journal }))
  assert.equal(forged.ok, false)
  assert.equal(forged.error.code, 'E_CAPABILITY_DENIED')

  const outcome = await h.engine.injectInterrupt(h.runId, '/', { source: 'host-timer', capability: h.caps.writer, journal: h.journal })
  assert.equal(outcome.accepted, false)
  assert.equal(outcome.reason, 'waiting-protected')
  const rejectedEntries = h.journal.snapshot().filter((entry) => entry.event === 'interrupt/rejected')
  assert.equal(rejectedEntries.length, 2)
  assertPayloadWithAudit(
    { ...rejectedEntries[1].payload, waiting: undefined },
    { path: '/', source: 'host-timer', actor: 'engine', reason: 'waiting-protected', waiting: undefined },
    'interrupt/rejected 字段',
  )
  assert.equal(verifyJournal(h.journal.snapshot()).ok, true)
})

// ───────────────────────── E. 纯函数与 DSL ─────────────────────────

t('[RFC 8785] canonicalJson：官方样例向量 + 码元键序（含整数形态键）+ 字符串原样；摘要互相一致', () => {
  // §3.2.2 官方样例（经 ECMAScript 序列化后的规范形态）
  assert.equal(
    canonicalJson({
      numbers: [333333333.33333329, 1e30, 4.5, 2e-3, 1e-27],
      string: '\u20ac$\u000F\u000aA\u0027\u0042\u0022\u005c\\"/',
      literals: [null, true, false],
    }),
    '{"literals":[null,true,false],"numbers":[333333333.3333333,1e+30,4.5,0.002,1e-27],"string":"€$\\u000f\\nA\'B\\"\\\\\\\\\\"/"}',
  )
  // §3.2.3 排序样例：期望顺序 = \r, "1", \u0080, ö, €, 😀, דּ
  assert.equal(
    canonicalJson({ '\u20ac': 'Euro Sign', '\r': 'Carriage Return', '\ufb33': 'Hebrew', 1: 'One', '\ud83d\ude00': 'Emoji', '\u0080': 'Control', '\u00f6': 'Latin' }),
    '{"\\r":"Carriage Return","1":"One","\u0080":"Control","ö":"Latin","€":"Euro Sign","😀":"Emoji","דּ":"Hebrew"}',
  )
  const ordered = {}
  for (const key of ['d', 'a', '', '1', '😀', '\u0000', 'zz']) ordered[key] = 1
  assert.equal(canonicalJson(ordered), '{"":1,"\\u0000":1,"1":1,"a":1,"d":1,"zz":1,"😀":1}', '整数形态键不被提到最前（纯码元序）')
  // §3.1：JCS 不做 Unicode 归一化——字符串原样（摘要对任何字节变化敏感）
  assert.equal(canonicalJson('e\u0301'), '"e\u0301"')
  assert.notEqual(canonicalJson('e\u0301'), canonicalJson('é'))
  assert.equal(canonicalJson(' a '), '" a "')
  assert.notEqual(questionDigestOf('e\u0301是否批准发布？'), questionDigestOf('é是否批准发布？'), '改题（哪怕只是归一化形态）→ 摘要不同')
  // 与 JSON.stringify 的兼容语义：undefined 丢弃 / 数组内转 null / 嵌套递归排序
  assert.equal(canonicalJson({ b: { d: 1, c: [2, { z: 1, y: undefined, x: 3 }] }, a: undefined }), '{"b":{"c":[2,{"x":3,"z":1}],"d":1}}')
  assert.equal(canonicalJson([undefined, 1]), '[null,1]')
  assert.equal(canonicalJson(-0), '0')
  assert.equal(requestDigestOf({ gateId: 'g', attempt: 1, questionDigest: 'q', choicesDigest: 'c' }), requestDigestOf({ choicesDigest: 'c', gateId: 'g', questionDigest: 'q', attempt: 1 }))
  assert.notEqual(
    requestDigestOf({ gateId: 'g', attempt: 1, questionDigest: 'q', choicesDigest: 'c' }),
    requestDigestOf({ gateId: 'g', attempt: 2, questionDigest: 'q', choicesDigest: 'c' }),
  )
})

t('[纯函数] validateSettlement 五步矩阵（判定顺序：令牌/摘要 → 归属 → 强度 → 幂等 → 终态）', () => {
  const runKey = 'c'.repeat(64)
  const gateId = 'g-' + '1'.repeat(32)
  const settle = deriveSettleCapability(runKey, gateId)
  const questionDigest = questionDigestOf('题目')
  const choicesDigest = choicesDigestOf(['approve', 'reject', 'amend'])
  const requestDigest = requestDigestOf({ gateId, attempt: 1, questionDigest, choicesDigest })
  const openGate = { gateId, nodeId: 'g', attempt: 1, prompt: '题目', choices: ['approve', 'reject', 'amend'], status: 'open' }
  const openRecord = { requestDigest }
  const mk = (overrides = {}) => {
    const base = normalizeSettlementEnvelope({
      eventId: 'ce-x',
      gateId,
      attempt: 1,
      decision: 'approve',
      source: 'human',
      channel: 'host-approval',
      evidenceClass: 'HOST_APPROVAL',
      requestDigest,
      receipt: { hostApprovalRef: 'r1' },
      actor: 'u',
      rationale: null,
      ...overrides,
    })
    return normalizeSettlementEnvelope({ ...base, payloadDigest: settlementPayloadDigest(settle, base) })
  }
  const check = (envelope, extra = {}) =>
    validateSettlement({
      envelope,
      expectedSettle: settle,
      presentedSettle: settle,
      gate: openGate,
      openRecord,
      requiredClass: 'AUTHENTICATED_BROWSER',
      runFinalStatus: null,
      ...extra,
    })

  assert.deepEqual(check(mk()), { ok: true, evidenceClass: 'HOST_APPROVAL' })
  // ① 令牌 / 摘要
  assert.deepEqual(check(mk(), { presentedSettle: '' }), { ok: false, reason: 'gate-mismatch', detail: 'bad-envelope' })
  assert.deepEqual(check(mk(), { presentedSettle: 'stl1-' + '0'.repeat(64) }), { ok: false, reason: 'gate-mismatch', detail: 'bad-envelope' })
  assert.deepEqual(check({ ...mk(), rationale: '被改' }), { ok: false, reason: 'gate-mismatch', detail: 'bad-envelope' })
  // ① 先于 ②：未知 gateId + 错令牌 → bad-envelope（不泄露门禁是否存在）
  assert.deepEqual(check(mk(), { presentedSettle: 'wrong', gate: null }), { ok: false, reason: 'gate-mismatch', detail: 'bad-envelope' })
  // ② 归属
  assert.deepEqual(check(mk(), { gate: null }), { ok: false, reason: 'gate-mismatch', detail: 'not-found' })
  assert.deepEqual(check(mk({ attempt: 2 })), { ok: false, reason: 'gate-mismatch', detail: 'attempt-mismatch' })
  assert.deepEqual(check(mk({ requestDigest: 'sha256:' + '0'.repeat(64) })), { ok: false, reason: 'gate-mismatch', detail: 'digest-mismatch' })
  assert.deepEqual(check(mk({ decision: 'amend' }), { gate: { ...openGate, choices: ['approve', 'reject'] } }), { ok: false, reason: 'gate-mismatch', detail: 'digest-mismatch' })
  assert.deepEqual(check(mk({ evidenceClass: 'TIMEOUT' })), { ok: false, reason: 'gate-mismatch', detail: 'digest-mismatch' })
  // ③ 强度
  const panel = mk({ channel: 'panel', evidenceClass: 'AUTHENTICATED_BROWSER', receipt: { panelReceiptId: 'p' } })
  assert.deepEqual(check(panel, { requiredClass: 'HOST_APPROVAL' }), { ok: false, reason: 'evidence-below-required', detail: 'evidence-below-required' })
  assert.deepEqual(check(panel), { ok: true, evidenceClass: 'AUTHENTICATED_BROWSER' }, '缺省下限面板回执可接受')
  // ③ 先于 ④：证据不足的重复结算 → evidence-below-required
  assert.deepEqual(check(panel, { requiredClass: 'HOST_APPROVAL', gate: { ...openGate, status: 'decided' } }), { ok: false, reason: 'evidence-below-required', detail: 'evidence-below-required' })
  // ④ 幂等
  assert.deepEqual(check(mk(), { gate: { ...openGate, status: 'decided' } }), { ok: false, reason: 'duplicate', detail: 'duplicate' })
  // ④ 先于 ⑤
  assert.deepEqual(check(mk(), { gate: { ...openGate, status: 'decided' }, runFinalStatus: 'cancelled' }), { ok: false, reason: 'duplicate', detail: 'duplicate' })
  // ⑤ 终态
  assert.deepEqual(check(mk(), { runFinalStatus: 'cancelled' }), { ok: false, reason: 'late-after-cancel', detail: 'run-terminal' })
  assert.deepEqual(check(mk(), { runFinalStatus: 'succeeded' }), { ok: false, reason: 'unavailable', detail: 'run-terminal' })
  assert.deepEqual(check(mk(), { gate: { ...openGate, status: 'cancelled' } }), { ok: false, reason: 'unavailable', detail: 'duplicate' })
})

t('[纯函数] 证据强度序与 evidenceClassOf 合法组合', () => {
  assert.equal(evidenceSatisfies('HOST_APPROVAL', 'HOST_APPROVAL'), true)
  assert.equal(evidenceSatisfies('AUTHENTICATED_BROWSER', 'AUTHENTICATED_BROWSER'), true)
  assert.equal(evidenceSatisfies('PLATFORM_POLICY', 'AUTHENTICATED_BROWSER'), true, '同秩 ≈（下限为浏览器回执时策略裁决不弱于它）')
  assert.equal(evidenceSatisfies('AUTHENTICATED_BROWSER', 'HOST_APPROVAL'), false)
  assert.equal(evidenceSatisfies('TIMEOUT', 'AUTHENTICATED_BROWSER'), false)
  assert.equal(evidenceSatisfies('TIMEOUT', 'HOST_APPROVAL'), false)
  assert.equal(evidenceClassOf('timeout', null), 'TIMEOUT')
  assert.equal(evidenceClassOf('timeout', 'host-approval'), null, '超时不得携带人证通道')
  assert.equal(evidenceClassOf('policy_auto', null), 'PLATFORM_POLICY')
  assert.equal(evidenceClassOf('human', 'panel'), 'AUTHENTICATED_BROWSER')
  assert.equal(evidenceClassOf('human', 'host-approval'), 'HOST_APPROVAL')
  assert.equal(evidenceClassOf('human', null), null, 'human 必须带通道')
  assert.equal(evidenceClassOf('model', 'host-approval'), null, '闭集外的 source')
})

t('[纯函数] mintRunCapabilities / capabilityView / 指纹', () => {
  const key = 'd'.repeat(64)
  const caps = mintRunCapabilities({ runId: 'R', runKey: key })
  const view = capabilityView(caps)
  assert.match(caps.writer, /^wrt1-[0-9a-f]{64}$/)
  assert.match(caps.publish, /^pub1-[0-9a-f]{64}$/)
  assert.equal(caps.writer, mintRunCapabilities({ runId: 'R', runKey: key }).writer)
  assert.notEqual(caps.writer, mintRunCapabilities({ runId: 'R2', runKey: key }).writer, '绑定 runId')
  assert.notEqual(caps.writer, caps.publish, 'writer 与 publish 分离')
  assert.equal(caps.settleCapabilityOf, undefined, '秘密 caps 不带取令牌的方法（经 capabilityView 取）')
  assert.equal(view.runId, 'R')
  assert.equal(view.writer, caps.writer)
  assert.equal('runKey' in view, false, '视图不含 runKey')
  assert.equal(view.settleCapabilityOf('g1'), deriveSettleCapability(key, 'g1'))
  assert.throws(() => deriveSettleCapability(key, ''), (error) => error.code === 'E_GATE_MISMATCH', '空 gateId 不派生')
  assert.equal(capabilityFingerprint(caps.writer), sha256Hex(caps.writer))
  assert.equal(capabilityFingerprint(caps.writer).startsWith('sha256:'), true)
})

t('[DSL] evidenceClassRequired：flow 面 CONFIG_UNKNOWN_KEY；dag 面合法 / 非法值 / 非 human_gate 节点', () => {
  const def = gateDef('ure-settlement-dsl', { evidenceClassRequired: 'HOST_APPROVAL' })
  const withSessionKey = flowDef({
    ...def,
    nodes: def.nodes.map((node) => (node.id === 's2' ? sessionNode('s2', { config: { executor: 'default', evidenceClassRequired: 'HOST_APPROVAL' } }) : node)),
  })
  // flow 面：M1 行为不变——未知 config 键 → CONFIG_UNKNOWN_KEY（引擎面隔离，夹具基线不受影响）
  for (const flowFaceInput of [def, withSessionKey]) {
    assert.throws(
      () => validateFlowDefinition(flowFaceInput),
      (error) => {
        assert.equal(error.code, 'E_DSL_INVALID')
        assert.ok(error.details.errors.some((item) => item.code === 'CONFIG_UNKNOWN_KEY' && item.path.endsWith('.config.evidenceClassRequired')))
        return true
      },
    )
  }
  const withBadValue = flowDef({
    ...def,
    nodes: def.nodes.map((node) => (node.id === 'g' ? { ...node, config: { ...node.config, evidenceClassRequired: 'TIMEOUT' } } : node)),
  })
  assert.throws(
    () => validateFlowDefinition(withBadValue, { engineFace: 'dag' }),
    (error) => {
      assert.equal(error.code, 'E_DSL_INVALID')
      const codes = error.details.errors.map((item) => item.code)
      assert.ok(codes.includes('EVIDENCE_CLASS_UNKNOWN'), codes.join(','))
      return true
    },
  )
  assert.throws(
    () => validateFlowDefinition(withSessionKey, { engineFace: 'dag' }),
    (error) => {
      assert.equal(error.code, 'E_DSL_INVALID')
      assert.ok(error.details.errors.some((item) => item.code === 'EVIDENCE_CLASS_NODE_TYPE_UNSUPPORTED'))
      return true
    },
  )
  const dagFace = validateFlowDefinition(def, { engineFace: 'dag' })
  assert.equal(dagFace.flow.nodes.find((node) => node.id === 'g').config.evidenceClassRequired, 'HOST_APPROVAL')
})
