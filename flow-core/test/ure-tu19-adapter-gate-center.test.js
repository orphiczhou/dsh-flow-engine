/**
 * URE/T-U19-P（P-6，K 侧适配层补丁）测试：`createEngine()` 追加的通知中心接口面三方法——
 * `capabilitiesOf` / `prepareSettlement` / `applySettlement`（全部直委托内核，
 * 不重实现校验；判定与落账唯一实现在 `src/capability.js` + `src/engine.js`）。
 *
 * 覆盖任务书 §4 内核组（K1–K5）：
 * - K1 `capabilitiesOf` 与 `engine.capabilitiesOf` 逐字段等价（活跃 run 有 view；
 *      未 mint / 已终态 / 未知 runId → null）。适配层 run 不透传 capabilityRunKey
 *      → runKey 恒随机，跨引擎令牌**值**不可逐值比较；本用例断言字段集 / runId 值 /
 *      令牌格式 / null 行为等价（README 口径注记如实登记）。
 * - K2 `prepareSettlement` 的 envelope 过内核 `validateSettlement` 第 ① 步
 *      （settle 令牌相等 + payloadDigest 相等）且 requestDigest 与账本
 *      gate/opened.payload.requestDigest 一致；伪造 questionDigest → E_GATE_STRAY
 *      (gate-mismatch / digest-mismatch)，run 仍挂起。
 * - K3 `prepareSettlement` 负例：run 无 capability（未知 runId / 已终态）→
 *      E_CAPABILITY_DENIED 且账本零新增；非法 source×channel → E_USAGE；
 *      缺必填 → E_USAGE{problems}。
 * - K4 `applySettlement` 与 `engine.applySettlement` 等价（同一形状入参 → 同一 run 终态
 *      与同一条 gate/applied）；options 携带 settlement → E_USAGE（内核 engine.js:6656）。
 * - K5 flow 面恒 null：`capabilitiesOf` 返回 null、`prepareSettlement` → E_CAPABILITY_DENIED
 *      （flow 面不铸造令牌，M1 行为不变）。
 *
 * 模板：test/ure-tu28-adapter-allowlist.test.js（适配层桥执行器 + mkdtemp storageDir +
 * waitForEvent）+ test/ure-settlement.test.js（裸 FlowEngine + createMemoryJournal 对照路线）。
 */
import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import {
  FlowEngine,
  JOURNAL_EVENT,
  createEngine,
  createMemoryJournal,
  validateFlowDefinition,
  verifyJournal,
  default as flowCoreDefault,
} from '../index.js'
import { FakeSessionExecutor } from '../src/executors.js'
import { VirtualClock } from '../src/clock.js'
import { normalizeSettlementEnvelope, settlementIdempotencyKey, settlementPayloadDigest } from '../src/capability.js'
import { flowDef, sessionNode } from './m1-helpers.mjs'

const { GATE_OPENED, GATE_DECIDED, GATE_APPLIED, GATE_STRAY, RUN_CREATED, RUN_ENDED } = JOURNAL_EVENT

// ───────────────────────── 适配层路线夹具（文件 journal） ─────────────────────────

/** 一次性临时工作区（journal 落 <dir>/runs/<runId>.jsonl）。 */
function tempDir(prefix = 'ure-tu19p-') {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix))
}

/** 即答执行器（桥形状：executor.run(nodeSpec, input, scope)）。 */
function makeExecutor() {
  return {
    async run(nodeSpec, _input, scope) {
      return { output: { ok: true, node: nodeSpec.id }, sessionId: `sess:${scope.runId}:${nodeSpec.id}`, stopReason: 'completed' }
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
  return flowDef({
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
  })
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

/** 适配层挂起 run：run → suspended；读出 gate/opened 载荷与能力视图。 */
async function adapterSuspendedRun(adapter, runId, dir, { face = 'dag', gateConfig = {} } = {}) {
  const request = {
    flow: gateFlowOf(`ure-tu19p-${runId}`, gateConfig),
    runId,
    storageDir: dir,
    approvalPort: pendingPort(),
  }
  if (face === 'dag') request.engineFace = 'dag'
  const result = await adapter.run(request)
  assert.equal(result.status, 'suspended', `run 必须挂起：${JSON.stringify(result.error ?? result)}`)
  const entries = readEntries(dir, runId)
  const opened = payloadOf(entries, GATE_OPENED)
  assert.ok(opened !== null, '必须落 gate/opened')
  return { result, entries, opened, gateId: opened.gateId }
}

/** 从 gate/opened 载荷构造中心发布载荷（payload 与账本同源）。 */
function payloadFromOpened(opened, overrides = {}) {
  return {
    gateId: opened.gateId,
    planId: null,
    attempt: opened.attempt,
    questionDigest: opened.questionDigest,
    choicesDigest: opened.choicesDigest,
    ...overrides,
  }
}

/** 中心结算草案（human × host-approval；receipt 匹配通道）。 */
function draftOf(overrides = {}) {
  return {
    eventId: 'ce-adapter-1',
    decision: 'approve',
    source: 'human',
    channel: 'host-approval',
    actor: 'user-1',
    receipt: { hostApprovalRef: 'APR-ADP-1' },
    rationale: '同意发布',
    ...overrides,
  }
}

async function capture(promise) {
  try {
    return { ok: true, value: await promise }
  } catch (error) {
    return { ok: false, error }
  }
}

/** 同步捕获（prepareSettlement 是同步方法，负例抛 FlowError 不走 Promise）。 */
function captureSync(fn) {
  try {
    return { ok: true, value: fn() }
  } catch (error) {
    return { ok: false, error }
  }
}

// ───────────────────────── 裸内核对照路线夹具（内存 journal） ─────────────────────────

function makeHarness(def, runId, engineOptions = {}) {
  const validated = validateFlowDefinition(def, { engineFace: 'dag' })
  const clock = new VirtualClock(0)
  const engine = new FlowEngine({ executors: { default: new FakeSessionExecutor(), session: new FakeSessionExecutor() }, clock, ...engineOptions })
  const journal = createMemoryJournal({ runId, recordVersion: 2 })
  return { engine, journal, compiled: { flow: validated.flow, graph: validated.graph, rawDsl: def }, runId }
}

// ───────────────────────── K1 ─────────────────────────

test('[K1] capabilitiesOf：与 engine.capabilitiesOf 逐字段等价；未 mint / 已终态 / 未知 runId → null', { timeout: 60_000 }, async () => {
  const dir = tempDir('ure-tu19p-k1-')
  try {
    const adapter = createEngine({ executor: makeExecutor() })
    const runId = 'R-TU19P-K1'
    const { entries, opened, gateId } = await adapterSuspendedRun(adapter, runId, dir)

    // ① 适配层视图（= 内核 engine.capabilitiesOf 返回的同一对象，直委托）。
    const view = adapter.capabilitiesOf(runId)
    assert.ok(view !== null, '挂起 run 必须有能力视图')
    assert.equal(view.runId, runId)
    assert.deepEqual(Object.keys(view).sort(), ['publish', 'runId', 'settleCapabilityOf', 'writer'], '视图字段集与内核一致')
    assert.match(view.writer, /^wrt1-[0-9a-f]{64}$/)
    assert.match(view.publish, /^pub1-[0-9a-f]{64}$/)
    assert.match(view.settleCapabilityOf(gateId), /^stl1-[0-9a-f]{64}$/)
    assert.equal('runKey' in view, false, '能力视图不含 runKey')
    const settleToken = view.settleCapabilityOf(gateId)
    assert.equal(adapter.capabilitiesOf(runId).settleCapabilityOf(gateId), settleToken, '派生稳定（逐次调用等值）')
    assert.notEqual(view.settleCapabilityOf('g-' + '0'.repeat(32)), settleToken, '按门禁派生')

    // 令牌明文不入账本（HB：明文令牌只在进程内）。
    assert.equal(JSON.stringify(entries).includes(settleToken), false, 'settle 令牌明文不入账本')

    // ② 裸内核对照（同 runId 同题）：字段集 / runId 值 / 令牌格式逐字段等价。
    // 适配层 run 不透传 capabilityRunKey（runKey 恒随机）→ 令牌值跨引擎不可比，如实登记。
    const raw = makeHarness(gateFlowOf('ure-tu19p-raw-k1'), runId)
    await raw.engine.run(raw.compiled, { runId, journal: raw.journal, engineFace: 'dag', approvalPort: pendingPort() })
    const rawView = raw.engine.capabilitiesOf(runId)
    assert.ok(rawView !== null)
    assert.deepEqual(Object.keys(rawView).sort(), Object.keys(view).sort(), '字段集与内核逐字段一致')
    assert.equal(rawView.runId, view.runId, 'runId 字段逐字段相等')
    assert.match(rawView.writer, /^wrt1-[0-9a-f]{64}$/)
    assert.match(rawView.publish, /^pub1-[0-9a-f]{64}$/)
    const rawGateOpened = [...raw.journal.snapshot()].find((item) => item.event === GATE_OPENED)
    assert.match(rawView.settleCapabilityOf(rawGateOpened.payload.gateId), /^stl1-[0-9a-f]{64}$/)
    assert.equal('runKey' in rawView, false)

    // ③ 收口后清零（terminal → null）：结算成功 → capabilitiesOf → null。
    const packet = adapter.prepareSettlement(runId, gateId, payloadFromOpened(opened), draftOf())
    const settled = await adapter.applySettlement(runId, packet.settleCapability, packet.envelope, {
      flowInput: gateFlowOf('ure-tu19p-R-TU19P-K1'),
      journalDir: path.join(dir, 'runs'),
    })
    assert.equal(settled.status, 'succeeded')
    assert.equal(adapter.capabilitiesOf(runId), null, 'run 收口后令牌清零')

    // ④ 未 mint（未知 runId）→ null。
    assert.equal(adapter.capabilitiesOf('R-TU19P-K1-UNKNOWN'), null, '未知 runId → null')
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

// ───────────────────────── K2 ─────────────────────────

test('[K2] prepareSettlement：envelope 过 validateSettlement 第①步（令牌相等+payloadDigest 相等）；requestDigest 与账本一致；伪造载荷 → E_GATE_STRAY', { timeout: 60_000 }, async () => {
  const dir = tempDir('ure-tu19p-k2-')
  try {
    const adapter = createEngine({ executor: makeExecutor() })
    const runId = 'R-TU19P-K2'
    const { opened, gateId } = await adapterSuspendedRun(adapter, runId, dir)
    const view = adapter.capabilitiesOf(runId)

    const packet = adapter.prepareSettlement(runId, gateId, payloadFromOpened(opened), draftOf())
    // ① settle 令牌与引擎派生相等（prepareSettlement 的令牌来自视图本身）。
    assert.equal(packet.settleCapability, view.settleCapabilityOf(gateId), 'settle 令牌 = 引擎派生值')
    // ② requestDigest 与账本 gate/opened.requestDigest 一致（payload 取账本同源字段时）。
    assert.equal(packet.envelope.requestDigest, opened.requestDigest, 'requestDigest 与账本 gate/opened 一致')
    assert.match(packet.envelope.payloadDigest, /^dg1-[0-9a-f]{64}$/)
    assert.equal(packet.envelope.evidenceClass, 'HOST_APPROVAL', 'evidenceClass 引擎派生（human × host-approval）')

    // ③ envelope 确实过内核第①步（令牌+payloadDigest 相等）→ applySettlement 成功应用。
    const settled = await adapter.applySettlement(runId, packet.settleCapability, packet.envelope, {
      flowInput: gateFlowOf('ure-tu19p-R-TU19P-K2'),
      journalDir: path.join(dir, 'runs'),
    })
    assert.equal(settled.status, 'succeeded', '结算通道应用成功（validateSettlement ①② 全过）')
    const applied = payloadOf(readEntries(dir, runId), GATE_APPLIED)
    assert.ok(applied !== null, '必须落 gate/applied')
    assert.equal(applied.result, 'resumed')
    assert.equal(applied.idempotencyKey, settlementIdempotencyKey(gateId, opened.attempt))

    // ④ 伪造发布载荷（questionDigest 改动）→ requestDigest 派生偏离账本 → 内核 stray。
    const dir2 = tempDir('ure-tu19p-k2b-')
    try {
      const runId2 = 'R-TU19P-K2B'
      const { opened: opened2, gateId: gateId2 } = await adapterSuspendedRun(adapter, runId2, dir2)
      const forged = adapter.prepareSettlement(
        runId2,
        gateId2,
        payloadFromOpened(opened2, { questionDigest: 'q-' + '9'.repeat(40) }),
        draftOf({ eventId: 'ce-forged' }),
      )
      assert.notEqual(forged.envelope.requestDigest, opened2.requestDigest, '伪造载荷 → requestDigest 偏离账本')
      const rejected = await capture(
        adapter.applySettlement(runId2, forged.settleCapability, forged.envelope, {
          flowInput: gateFlowOf('ure-tu19p-R-TU19P-K2B'),
          journalDir: path.join(dir2, 'runs'),
        }),
      )
      assert.equal(rejected.ok, false, '伪造载荷必须被拒')
      assert.equal(rejected.error.code, 'E_GATE_STRAY')
      assert.equal(rejected.error.details.reason, 'gate-mismatch')
      assert.equal(rejected.error.details.detail, 'digest-mismatch')
      const entries2 = readEntries(dir2, runId2)
      assert.ok(payloadOf(entries2, GATE_APPLIED) === null, 'run 仍挂起（零 gate/applied）')
      assert.equal(verifyJournal(entries2).ok, true, 'stray 落账后 hash 链完好')
    } finally {
      fs.rmSync(dir2, { recursive: true, force: true })
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

// ───────────────────────── K3 ─────────────────────────

test('[K3] prepareSettlement 负例：无 capability / 非法 source×channel / 缺必填 → E_CAPABILITY_DENIED / E_USAGE{problems}，账本零新增', { timeout: 60_000 }, async () => {
  const dir = tempDir('ure-tu19p-k3-')
  try {
    const adapter = createEngine({ executor: makeExecutor() })
    const runId = 'R-TU19P-K3'
    const { opened, gateId } = await adapterSuspendedRun(adapter, runId, dir)

    // ① run 无 capability（未知 runId）→ E_CAPABILITY_DENIED，零账本。
    const before = readEntries(dir, 'R-TU19P-K3').length
    const noCap = captureSync(() => adapter.prepareSettlement('R-TU19P-K3-NOPE', gateId, payloadFromOpened(opened), draftOf()))
    assert.equal(noCap.ok, false)
    assert.equal(noCap.error.code, 'E_CAPABILITY_DENIED')
    assert.equal(noCap.error.details.reason, 'no-capability')
    assert.equal(fs.existsSync(journalFileOf(dir, 'R-TU19P-K3-NOPE')), false, '被拒调用零账本')

    // ② 已终态 run（无 live view）→ E_CAPABILITY_DENIED，账本零新增。
    const packet = adapter.prepareSettlement(runId, gateId, payloadFromOpened(opened), draftOf())
    await adapter.applySettlement(runId, packet.settleCapability, packet.envelope, {
      flowInput: gateFlowOf('ure-tu19p-R-TU19P-K3'),
      journalDir: path.join(dir, 'runs'),
    })
    const terminalCount = readEntries(dir, runId).length
    const terminal = captureSync(() => adapter.prepareSettlement(runId, gateId, payloadFromOpened(opened), draftOf()))
    assert.equal(terminal.ok, false)
    assert.equal(terminal.error.code, 'E_CAPABILITY_DENIED', '终态 run 无能力视图 → E_CAPABILITY_DENIED')
    assert.equal(readEntries(dir, runId).length, terminalCount, '账本零新增')

    // ③ 非法 source×channel → E_USAGE（evidenceClass 引擎派生，null → 拒）。
    const dir3 = tempDir('ure-tu19p-k3b-')
    try {
      const runId3 = 'R-TU19P-K3B'
      const { opened: opened3, gateId: gateId3 } = await adapterSuspendedRun(adapter, runId3, dir3)
      const badChannel = captureSync(() =>
        adapter.prepareSettlement(runId3, gateId3, payloadFromOpened(opened3), draftOf({ channel: 'email' })),
      )
      assert.equal(badChannel.ok, false)
      assert.equal(badChannel.error.code, 'E_USAGE')
      const countBefore = readEntries(dir3, runId3).length

      // ④ 缺必填 → E_USAGE{problems}（problems 列出缺失字段）。
      const missingActor = captureSync(() => adapter.prepareSettlement(runId3, gateId3, payloadFromOpened(opened3), draftOf({ actor: undefined })))
      assert.equal(missingActor.ok, false)
      assert.equal(missingActor.error.code, 'E_USAGE')
      assert.ok(Array.isArray(missingActor.error.details.problems), 'E_USAGE 带 problems 清单')
      assert.ok(missingActor.error.details.problems.some((item) => String(item).includes('actor')), 'problems 指出缺失 actor')

      const missingAttempt = captureSync(() =>
        adapter.prepareSettlement(runId3, gateId3, payloadFromOpened(opened3, { attempt: undefined }), draftOf()),
      )
      assert.equal(missingAttempt.ok, false)
      assert.equal(missingAttempt.error.code, 'E_USAGE')
      assert.ok(missingAttempt.error.details.problems.some((item) => String(item).includes('attempt')), 'problems 指出缺失 attempt')

      const badDecision = captureSync(() =>
        adapter.prepareSettlement(runId3, gateId3, payloadFromOpened(opened3), draftOf({ decision: 'nonsense' })),
      )
      assert.equal(badDecision.ok, false, '非法 decision 必须被内核归一器拒绝')
      assert.equal(badDecision.error.code, 'E_USAGE')

      assert.equal(readEntries(dir3, runId3).length, countBefore, '全部负例账本零新增')
    } finally {
      fs.rmSync(dir3, { recursive: true, force: true })
    }
    assert.equal(before > 0, true, '基线条目数已读取')
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

// ───────────────────────── K4 ─────────────────────────

test('[K4] applySettlement 与 engine.applySettlement 等价（同形状入参 → 同 run 终态 + 同一条 gate/applied）；options 带 settlement → E_USAGE', { timeout: 60_000 }, async () => {
  const dir = tempDir('ure-tu19p-k4-')
  try {
    // 路线 A：适配层 run + 适配层 prepare/apply（文件 journal）。
    const adapter = createEngine({ executor: makeExecutor() })
    const runIdA = 'R-TU19P-K4A'
    const defA = gateFlowOf('ure-tu19p-R-TU19P-K4A')
    const { opened: openedA, gateId: gateIdA } = await adapterSuspendedRun(adapter, runIdA, dir)
    const packetA = adapter.prepareSettlement(runIdA, gateIdA, payloadFromOpened(openedA), draftOf({ eventId: 'ce-adapter-k4' }))
    const resultA = await adapter.applySettlement(runIdA, packetA.settleCapability, packetA.envelope, {
      flowInput: defA,
      journalDir: path.join(dir, 'runs'),
    })
    assert.equal(resultA.status, 'succeeded')
    const entriesA = readEntries(dir, runIdA)
    const appliedA = entriesA.filter((item) => item.event === GATE_APPLIED)
    assert.equal(appliedA.length, 1, '恰好一条 gate/applied')
    assert.equal(appliedA[0].payload.result, 'resumed')
    assert.equal(appliedA[0].payload.gateId, gateIdA)
    assert.equal(appliedA[0].payload.attempt, openedA.attempt)
    assert.equal(appliedA[0].payload.idempotencyKey, settlementIdempotencyKey(gateIdA, openedA.attempt))
    assert.equal(appliedA[0].payload.centerEventId, 'ce-adapter-k4')
    assert.equal(verifyJournal(entriesA).ok, true, '路线 A 账本 hash 链完好')
    assert.ok(entryOf(entriesA, RUN_ENDED) !== null, '路线 A run 收口')

    // 路线 B：裸 FlowEngine + createMemoryJournal + 内核原生 applySettlement（同形状入参）。
    const runIdB = 'R-TU19P-K4B'
    const defB = gateFlowOf('ure-tu19p-R-TU19P-K4B')
    const harness = makeHarness(defB, runIdB)
    await harness.engine.run(harness.compiled, { runId: runIdB, journal: harness.journal, engineFace: 'dag', approvalPort: pendingPort() })
    const recordsB = harness.journal.snapshot()
    const openedB = recordsB.find((item) => item.event === GATE_OPENED).payload
    const rawView = harness.engine.capabilitiesOf(runIdB)
    const settleB = rawView.settleCapabilityOf(openedB.gateId)
    const baseB = normalizeSettlementEnvelope({
      eventId: 'ce-k4b',
      gateId: openedB.gateId,
      attempt: openedB.attempt,
      decision: 'approve',
      source: 'human',
      channel: 'host-approval',
      evidenceClass: 'HOST_APPROVAL',
      requestDigest: openedB.requestDigest,
      receipt: { hostApprovalRef: 'APR-K4B' },
      actor: 'user-1',
      rationale: '同意发布',
    })
    const envelopeB = normalizeSettlementEnvelope({ ...baseB, payloadDigest: settlementPayloadDigest(settleB, baseB) })
    const resultB = await harness.engine.applySettlement(runIdB, settleB, envelopeB, { flowInput: harness.compiled, journal: harness.journal })
    assert.equal(resultB.status, 'succeeded')
    const recordsB2 = harness.journal.snapshot()
    const appliedB = recordsB2.filter((item) => item.event === GATE_APPLIED)
    assert.equal(appliedB.length, 1, '恰好一条 gate/applied')

    // 等价断言：同一形状入参 → 同 run 终态 + 同一条 gate/applied 的可比字段。
    assert.equal(resultA.status, resultB.status, 'run 终态等价（succeeded）')
    assert.equal(appliedA[0].payload.result, appliedB[0].payload.result, 'gate/applied.result 等价（resumed）')
    assert.equal(appliedA[0].payload.nodeId, appliedB[0].payload.nodeId, 'nodeId 等价（g）')
    assert.equal(appliedA[0].payload.attempt, appliedB[0].payload.attempt, 'attempt 等价')
    assert.equal(
      appliedA[0].payload.idempotencyKey === settlementIdempotencyKey(gateIdA, openedA.attempt),
      appliedB[0].payload.idempotencyKey === settlementIdempotencyKey(openedB.gateId, openedB.attempt),
      'idempotencyKey 同一派生公式',
    )
    assert.equal(appliedB[0].payload.centerEventId, 'ce-k4b', '路线 B centerEventId = envelope.eventId')

    // options 携带 settlement → E_USAGE（内核 engine.js applySettlement 入口守卫，适配层透传即触发）。
    const dirC = tempDir('ure-tu19p-k4c-')
    try {
      const runIdC = 'R-TU19P-K4C'
      const { opened: openedC, gateId: gateIdC } = await adapterSuspendedRun(adapter, runIdC, dirC)
      const packetC = adapter.prepareSettlement(runIdC, gateIdC, payloadFromOpened(openedC), draftOf())
      const smuggled = await capture(
        adapter.applySettlement(runIdC, packetC.settleCapability, packetC.envelope, {
          flowInput: gateFlowOf('ure-tu19p-R-TU19P-K4C'),
          journalDir: path.join(dirC, 'runs'),
          settlement: { envelope: packetC.envelope },
        }),
      )
      assert.equal(smuggled.ok, false, 'options.settlement 必须被拒')
      assert.equal(smuggled.error.code, 'E_USAGE')
      assert.ok(String(smuggled.error.message).includes('settlement'), '错误消息指明 settlement')
      const entriesC = readEntries(dirC, runIdC)
      assert.ok(payloadOf(entriesC, GATE_APPLIED) === null, '被拒调用零 gate/applied（run 仍挂起）')
      assert.ok(entryOf(entriesC, RUN_ENDED) === null, '被拒调用 run 未收口')
    } finally {
      fs.rmSync(dirC, { recursive: true, force: true })
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

// ───────────────────────── K5 ─────────────────────────

test('[K5] flow 面恒 null：capabilitiesOf → null；prepareSettlement → E_CAPABILITY_DENIED（M1 行为不变）', { timeout: 60_000 }, async () => {
  const dir = tempDir('ure-tu19p-k5-')
  try {
    const adapter = createEngine({ executor: makeExecutor() })
    const runId = 'R-TU19P-K5'
    const { opened, gateId } = await adapterSuspendedRun(adapter, runId, dir, { face: 'flow' })
    assert.ok(opened !== null, 'flow 面也落 gate/opened（M1 行为）')

    assert.equal(adapter.capabilitiesOf(runId), null, 'flow 面不铸造令牌 → null')
    const denied = captureSync(() => adapter.prepareSettlement(runId, gateId, payloadFromOpened(opened), draftOf()))
    assert.equal(denied.ok, false)
    assert.equal(denied.error.code, 'E_CAPABILITY_DENIED', 'flow 面 prepareSettlement → E_CAPABILITY_DENIED')
    assert.equal(denied.error.details.reason, 'no-capability')

    // 导出面纪律：三方法不进 default 导出（仅适配层实例方法）。
    assert.equal(typeof flowCoreDefault.prepareSettlement, 'undefined', 'prepareSettlement 不进 default 导出')
    assert.equal(typeof flowCoreDefault.applySettlement, 'undefined', 'applySettlement 不进 default 导出')
    assert.equal(typeof flowCoreDefault.capabilitiesOf, 'undefined', 'capabilitiesOf 不进 default 导出')
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})
