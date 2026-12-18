/**
 * URE/T-U05（K-9）等待态免接力（flow 侧单边）——U-06 / U-46 / AI-20 / AC-FR-U04-1 / AC-FR-U04-2。
 *
 * 口径（docs/16 U-R06 / UB-10；docs/17 AC-FR-U04-1/-2；docs/18 §6 等待态与 injectInterrupt；docs/20 AI-20）：
 *   - 账本是等待表的唯一事实源：`gate/waiting{gateId, nodeId, path, planId, attempt, since}` 紧随 `gate/opened` 登记，
 *     同 gateId 的 `gate/decided | gate/cancelled | gate/expired` 释放；`dag_status.waiting[]` 从账本派生；
 *   - 等待子 run / 等待人工门的会话受保护：注入中断 → `interrupt/rejected{reason:'waiting-protected'}`，等待者存活；
 *   - 对照组：非等待态在跑节点被注入 → `interrupt/accepted` + 走既有取消通道；
 *   - `source` 闭集 → `actor` 由引擎派生（调用方不自报）；子树外 → `E_PATH_OUT_OF_SCOPE`（零账本）；
 *     无 writer capability → `E_CAPABILITY_DENIED`（缺省 `closed` 端口下 fail-closed；`test` 端口仅供离线/测试）。
 *
 * engineFace 隔离（docs/19 §4 抬头）：新语义只对 `dag` 面生效；`flow` 面（缺省）保持 M1 行为。
 * P0 验收口径 = flow 侧单边用例（U-R06）；与 tree-engine sweep 的互操作验收挂 P3。
 */
import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'

import {
  FlowEngine,
  JOURNAL_EVENT,
  SimulatedCrash,
  createEngine,
  createMemoryJournal,
  validateFlowDefinition,
} from '../index.js'
import { FakeSessionExecutor } from '../src/executors.js'
import { VirtualClock } from '../src/clock.js'
import { FlowError } from '../src/errors.js'
import { EVENT_CLS, JournalWriter, buildOrder, readJournal, validateLedgerPathOrder, verifyJournal } from '../src/journal.js'
import {
  INTERRUPT_ACTORS,
  INTERRUPT_SOURCES,
  INTERRUPT_REJECTION_REASONS,
  WAITING_KINDS,
  deriveWaiting,
  knownPlanPaths,
  nextExternalOrder,
  resolveInterruptRequest,
  resolveWaitingEvents,
  targetInRunSubtree,
  waitingInSubtree,
} from '../src/waiting.js'
import { WAITING_EVENTS } from '../src/engine.js'
import { Deferred, entriesOf, flowDef, sessionNode, waitFor } from './m1-helpers.mjs'
// URE/T-U31：dag 面每条事件带通用审计字段（planId / attempt / actor / deadline）——整份 payload 相等断言改经该助手。
import { assertPayloadWithAudit } from './ure-audit-helpers.mjs'

const t = (name, fn) => test(name, { timeout: 60_000 }, fn)

// ---------------------------------------------------------------- 夹具

/** start → g（人工门）→ s2 → end。 */
function gateDef(id = 'ure-waiting-gate') {
  return flowDef({
    id,
    nodes: [
      { id: 'start', type: 'start' },
      { id: 'g', type: 'human_gate', title: 'g', config: { prompt: '是否批准？', timeoutMs: 3_600_000 } },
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

/** start → s1（挂住）→ end。 */
function hangDef() {
  return flowDef({
    id: 'ure-waiting-hang',
    nodes: [{ id: 'start', type: 'start' }, sessionNode('s1'), { id: 'end', type: 'end' }],
    edges: [
      { from: 'start', to: 's1' },
      { from: 's1', to: 'end' },
    ],
  })
}

/** 永远 pending 的审批端口（run 以 `suspended` 返回）。 */
function pendingPort() {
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

function makeHarness(def, executor, runId, engineOptions = {}) {
  const { flow, graph } = validateFlowDefinition(def)
  const clock = new VirtualClock(0)
  const engine = new FlowEngine({ executors: { default: executor, session: executor }, clock, ...engineOptions })
  const journal = createMemoryJournal({ runId, recordVersion: 2 })
  return { engine, clock, journal, compiled: { flow, graph, rawDsl: def }, runId }
}

const runDag = (harness, extra = {}) =>
  harness.engine.run(harness.compiled, { runId: harness.runId, journal: harness.journal, engineFace: 'dag', ...extra })

/** 以 `interruptPort:'test'` 构造并跑到挂起（人工门 pending）。 */
async function suspendedHarness(runId, engineOptions = {}) {
  const harness = makeHarness(gateDef(`ure-waiting-${runId}`), new FakeSessionExecutor(), runId, { interruptPort: 'test', ...engineOptions })
  const result = await runDag(harness, { approvalPort: pendingPort() })
  assert.equal(result.status, 'suspended', JSON.stringify(result.error))
  const records = harness.journal.snapshot()
  const opened = entriesOf(records, JOURNAL_EVENT.GATE_OPENED)[0]
  return { harness, records, gateId: opened.payload.gateId, openedAt: opened.payload.openedAt }
}

/** resume 并批准该门禁（等待者存活的证明：挂起态未被中断破坏）。 */
async function resumeApprove(harness, gateId) {
  const port = pendingPort()
  port.mint('APR-OK', { gateId, decision: 'approve', source: 'human' })
  return harness.engine.resume(harness.compiled, harness.runId, {
    journal: harness.journal,
    approvalPort: port,
    gate: { gateId, decision: 'approve', approvalRef: 'APR-OK' },
  })
}

const eventsOf = (records) => records.map((entry) => entry.event)
const seqOf = (records, event) => entriesOf(records, event)[0]?.seq ?? null

function assertRejected(error, code, checker = () => true) {
  assert.ok(error instanceof FlowError, `应抛 FlowError，实得 ${error?.constructor?.name}：${error?.message}`)
  assert.equal(error.code, code)
  checker(error)
  return true
}

function captureCode(fn, code) {
  try {
    fn()
  } catch (error) {
    assert.ok(error instanceof FlowError, `应抛 FlowError，实得 ${error?.constructor?.name}：${error?.message}`)
    assert.equal(error.code, code)
    return error
  }
  return assert.fail(`应抛 ${code}，实际未抛`)
}

function tempDir() {
  return fs.mkdtempSync(path.join(os.tmpdir(), 'ure-waiting-'))
}

// ================================================================ A. 账本与读面

t('[U-06] dag 面门禁挂起：gate/waiting 紧随 gate/opened 入账（gateId/nodeId/path/planId/attempt/since）；status().waiting[] 逐字段（AC-FR-U04-1）', async () => {
  const dir = tempDir()
  try {
    const journalDir = path.join(dir, 'runs')
    const runId = 'R-U05-STATUS'
    const executor = new FakeSessionExecutor()
    const engine = new FlowEngine({ executors: { default: executor, session: executor }, clock: new VirtualClock(0) })
    const { flow, graph } = validateFlowDefinition(gateDef())
    const result = await engine.run({ flow, graph, rawDsl: undefined }, { runId, journalDir, engineFace: 'dag', approvalPort: pendingPort() })
    assert.equal(result.status, 'suspended', JSON.stringify(result.error))

    const read = readJournal({ dir: journalDir, runId })
    const openedIndex = read.entries.findIndex((entry) => entry.event === JOURNAL_EVENT.GATE_OPENED)
    assert.ok(openedIndex >= 0, '应有 gate/opened')
    const opened = read.entries[openedIndex]
    const waiting = read.entries[openedIndex + 1]
    assert.equal(waiting.event, JOURNAL_EVENT.GATE_WAITING, 'gate/waiting 必须紧随 gate/opened')
    assertPayloadWithAudit(
      waiting.payload,
      {
        gateId: opened.payload.gateId,
        nodeId: 'g',
        path: '/',
        planId: null,
        attempt: 1,
        since: opened.payload.openedAt,
      },
      'gate/waiting 字段',
      { gate: true },
    )
    assert.equal(waiting.order.nodeId, 'g')
    assert.equal(waiting.order.attempt, 1)
    assert.equal(waiting.order.cls, 7, 'gate/* 事件归 gate 槽位')
    assert.equal(verifyJournal(read.entries).ok, true, '含 gate/waiting 的账本 hash 链完好')
    assert.equal(validateLedgerPathOrder(read.entries).ok, true)

    const snapshot = await createEngine({ executor }).status({ runId, storageDir: dir })
    assert.equal(snapshot.status, 'suspended')
    assert.deepEqual(snapshot.waiting, [
      {
        path: '/',
        kind: 'gate',
        sinceMs: opened.payload.openedAt,
        waitingOn: opened.payload.gateId,
        protected: true,
        gateId: opened.payload.gateId,
        nodeId: 'g',
        attempt: 1,
      },
    ])
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

t('[U-06] 同调用内裁决：gate/waiting 由 gate/decided 释放；收口后 waiting[] 恒空', async () => {
  const harness = makeHarness(gateDef(), new FakeSessionExecutor(), 'R-U05-INLINE', { interruptPort: 'test' })
  const port = {
    available: () => true,
    async request() {
      return { kind: 'decision', decision: 'approve', source: 'human', ref: 'APR-INLINE' }
    },
    mint() {},
    verifyRef() {
      return { valid: false, reason: 'unused' }
    },
  }
  const result = await runDag(harness, { approvalPort: port })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))

  const records = harness.journal.snapshot()
  const events = eventsOf(records)
  const openedIndex = events.indexOf(JOURNAL_EVENT.GATE_OPENED)
  assert.equal(events[openedIndex + 1], JOURNAL_EVENT.GATE_WAITING)
  assert.ok(events.indexOf(JOURNAL_EVENT.GATE_DECIDED) > openedIndex + 1, 'gate/decided 在 gate/waiting 之后')
  assert.deepEqual(deriveWaiting(records, { events: WAITING_EVENTS }), [], '裁决后等待表为空')
  assert.equal(verifyJournal(records).ok, true)
  assert.equal(validateLedgerPathOrder(records).ok, true)
})

t('[隔离] flow 面（缺省）门禁挂起不写 gate/waiting；status() 返回形状不带 waiting 键', async () => {
  const dir = tempDir()
  try {
    const journalDir = path.join(dir, 'runs')
    const runId = 'R-U05-FLOW-FACE'
    const executor = new FakeSessionExecutor()
    const engine = new FlowEngine({ executors: { default: executor, session: executor }, clock: new VirtualClock(0) })
    const { flow, graph } = validateFlowDefinition(gateDef())
    const result = await engine.run({ flow, graph }, { runId, journalDir, approvalPort: pendingPort() })
    assert.equal(result.status, 'suspended', JSON.stringify(result.error))

    const read = readJournal({ dir: journalDir, runId })
    assert.equal(entriesOf(read.entries, JOURNAL_EVENT.GATE_OPENED).length, 1)
    assert.equal(entriesOf(read.entries, JOURNAL_EVENT.GATE_WAITING).length, 0, 'flow 面不得写 gate/waiting')
    assert.equal(entriesOf(read.entries, JOURNAL_EVENT.INTERRUPT_ACCEPTED).length, 0)
    assert.equal(entriesOf(read.entries, JOURNAL_EVENT.INTERRUPT_REJECTED).length, 0)

    const snapshot = await createEngine({ executor }).status({ runId, storageDir: dir })
    assert.equal(snapshot.status, 'suspended')
    assert.equal(Object.prototype.hasOwnProperty.call(snapshot, 'waiting'), false, 'flow 面快照不带 waiting 键')
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

// ================================================================ B. U-06：等待态受保护

t('[U-06] 挂起 run 被注入中断 → 拒绝 waiting-protected 并留痕；等待者存活（resume approve → SUCCEEDED）；actor 由 source 派生', async () => {
  const { harness, gateId, openedAt } = await suspendedHarness('R-U05-PROTECT')
  // 调用方即使自报 `actor` 也一律忽略（docs/18 §6 加固③）。
  const outcome = await harness.engine.injectInterrupt(harness.runId, '/', { source: 'relay-sweep', journal: harness.journal, actor: 'human' })
  assert.equal(outcome.accepted, false)
  assert.equal(outcome.reason, 'waiting-protected')
  assert.deepEqual(outcome.waiting, [
    { path: '/', kind: 'gate', sinceMs: openedAt, waitingOn: gateId, protected: true, gateId, nodeId: 'g', attempt: 1 },
  ])

  const records = harness.journal.snapshot()
  const rejected = entriesOf(records, JOURNAL_EVENT.INTERRUPT_REJECTED)
  assert.equal(rejected.length, 1)
  assertPayloadWithAudit(
    rejected[0].payload,
    { path: '/', source: 'relay-sweep', actor: 'adapter', reason: 'waiting-protected', waiting: outcome.waiting },
    '挂起 run 追加的 interrupt/rejected 字段',
  )
  assert.equal(entriesOf(records, JOURNAL_EVENT.INTERRUPT_ACCEPTED).length, 0, '等待态不得 accepted')
  assert.equal(entriesOf(records, JOURNAL_EVENT.CANCEL_REQUESTED).length, 0, '等待态不得落取消锚点')
  assert.equal(entriesOf(records, JOURNAL_EVENT.RUN_ENDED).length, 0, '挂起是非终态')
  assert.equal(verifyJournal(records).ok, true, '追加 interrupt/rejected 后 hash 链完好')
  assert.equal(validateLedgerPathOrder(records).ok, true)

  // 等待者存活：挂起态未被破坏，批准后正常走完。
  const resumed = await resumeApprove(harness, gateId)
  assert.equal(resumed.status, 'succeeded', JSON.stringify(resumed.error))
  const final = harness.journal.snapshot()
  assert.equal(entriesOf(final, JOURNAL_EVENT.INTERRUPT_REJECTED).length, 1)
  assert.deepEqual(deriveWaiting(final, { events: WAITING_EVENTS }), [])
})

t('[U-06] 活跃 run 等待中被注入 → 拒绝（不落取消锚点）；裁决到达后 run SUCCEEDED', async () => {
  const harness = makeHarness(gateDef(), new FakeSessionExecutor(), 'R-U05-LIVE-WAIT', { interruptPort: 'test' })
  const decision = new Deferred()
  const port = {
    available: () => true,
    request: () => decision.promise,
    mint() {},
    verifyRef() {
      return { valid: false, reason: 'unused' }
    },
  }
  const running = runDag(harness, { approvalPort: port })
  const first = await Promise.race([
    waitFor(() => entriesOf(harness.journal.snapshot(), JOURNAL_EVENT.GATE_WAITING).length === 1, { timeoutMs: 10_000, label: 'gate/waiting 入账' }),
    running.then(() => 'run-finished'),
  ])
  assert.notEqual(first, 'run-finished', '审批未决时 run 不得先行收口')

  const outcome = await harness.engine.injectInterrupt(harness.runId, '/', { source: 'relay-sweep' })
  assert.equal(outcome.accepted, false)
  assert.equal(outcome.reason, 'waiting-protected')
  assert.equal(entriesOf(harness.journal.snapshot(), JOURNAL_EVENT.CANCEL_REQUESTED).length, 0)

  decision.resolve({ kind: 'decision', decision: 'approve', source: 'human', ref: 'APR-LATE' })
  const result = await running
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  const records = harness.journal.snapshot()
  assert.equal(entriesOf(records, JOURNAL_EVENT.INTERRUPT_ACCEPTED).length, 0)
  assert.equal(entriesOf(records, JOURNAL_EVENT.INTERRUPT_REJECTED).length, 1)
  assert.equal(verifyJournal(records).ok, true)
})

t('[U-06] 对照组：非等待态在跑节点被注入 → interrupt/accepted + 走既有取消通道（run CANCELLED、取消锚点 reason=interrupt:<source>）', async () => {
  const executor = new FakeSessionExecutor({ behaviors: { s1: { kind: 'hang' } } })
  const harness = makeHarness(hangDef(), executor, 'R-U05-CONTROL', { interruptPort: 'test' })
  const started = new Deferred()
  const running = runDag(harness, {
    hooks: {
      afterNodeStart: (nodeId) => {
        if (nodeId === 's1') started.resolve()
      },
    },
  })
  await Promise.race([started.promise, running])

  const outcome = await harness.engine.injectInterrupt(harness.runId, '/', { source: 'host-timer' })
  assert.deepEqual(outcome, { runId: harness.runId, accepted: true, reason: null, waiting: [] })
  const result = await running
  assert.equal(result.status, 'cancelled', JSON.stringify(result.error))

  const records = harness.journal.snapshot()
  const accepted = entriesOf(records, JOURNAL_EVENT.INTERRUPT_ACCEPTED)
  assert.equal(accepted.length, 1)
  assertPayloadWithAudit(accepted[0].payload, { path: '/', source: 'host-timer', actor: 'engine' })
  assert.equal(entriesOf(records, JOURNAL_EVENT.INTERRUPT_REJECTED).length, 0)
  const anchors = entriesOf(records, JOURNAL_EVENT.CANCEL_REQUESTED)
  assert.equal(anchors.length, 1, 'accepted 恰产生一条取消锚点')
  assert.equal(anchors[0].payload.reason, 'interrupt:host-timer')
  assert.ok(accepted[0].seq < anchors[0].seq, '先记 interrupt/accepted，再落取消锚点')
  assert.equal(runEndedPayloadOf(records).status, 'cancelled')
  assert.equal(verifyJournal(records).ok, true)
})

t('[U-06] dispatch-cancel 来源：actor 派生为 cancel-channel；取消通道并入同一注入端口', async () => {
  const executor = new FakeSessionExecutor({ behaviors: { s1: { kind: 'hang' } } })
  const harness = makeHarness(hangDef(), executor, 'R-U05-DISPATCH', { interruptPort: 'test' })
  const started = new Deferred()
  const running = runDag(harness, { hooks: { afterNodeStart: (nodeId) => { if (nodeId === 's1') started.resolve() } } })
  await Promise.race([started.promise, running])
  const outcome = await harness.engine.injectInterrupt(harness.runId, '/', { source: 'dispatch-cancel' })
  assert.equal(outcome.accepted, true)
  const result = await running
  assert.equal(result.status, 'cancelled')
  const accepted = entriesOf(harness.journal.snapshot(), JOURNAL_EVENT.INTERRUPT_ACCEPTED)[0]
  assertPayloadWithAudit(accepted.payload, { path: '/', source: 'dispatch-cancel', actor: 'cancel-channel' })
})

function runEndedPayloadOf(records) {
  return entriesOf(records, JOURNAL_EVENT.RUN_ENDED)[0]?.payload ?? {}
}

// ================================================================ C. U-46：调用准入与子树归属

t('[U-46] 子树外注入 → E_PATH_OUT_OF_SCOPE（details 带 runPath），零账本条目（挂起与活跃各一）', async () => {
  const { harness } = await suspendedHarness('R-U05-SCOPE-SUSPENDED')
  const before = harness.journal.snapshot().length
  await assert.rejects(
    harness.engine.injectInterrupt(harness.runId, '/other/plan', { source: 'relay-sweep', journal: harness.journal }),
    (error) => assertRejected(error, 'E_PATH_OUT_OF_SCOPE', (err) => assert.deepEqual(err.details, { runId: harness.runId, path: '/other/plan', runPath: '/' })),
  )
  assert.equal(harness.journal.snapshot().length, before, '越界请求不得产生任何账本条目')
  await resumeApprove(harness, entriesOf(harness.journal.snapshot(), JOURNAL_EVENT.GATE_OPENED)[0].payload.gateId)

  const live = makeHarness(hangDef(), new FakeSessionExecutor({ behaviors: { s1: { kind: 'hang' } } }), 'R-U05-SCOPE-LIVE', { interruptPort: 'test' })
  const started = new Deferred()
  const running = runDag(live, { hooks: { afterNodeStart: (nodeId) => { if (nodeId === 's1') started.resolve() } } })
  await Promise.race([started.promise, running])
  const liveBefore = live.journal.snapshot().length
  await assert.rejects(
    live.engine.injectInterrupt(live.runId, '/plan-a', { source: 'host-timer' }),
    (error) => assertRejected(error, 'E_PATH_OUT_OF_SCOPE', (err) => assert.equal(err.details.runPath, '/')),
  )
  assert.equal(live.journal.snapshot().length, liveBefore)
  // 收尾：对根路径的合法注入走取消通道。
  await live.engine.injectInterrupt(live.runId, '/', { source: 'host-timer' })
  assert.equal((await running).status, 'cancelled')
})

t('[U-46] 缺省 closed 端口：不带 writer capability 的注入被拒（E_CAPABILITY_DENIED）并留痕 capability-denied；不落取消锚点', async () => {
  const harness = makeHarness(gateDef(), new FakeSessionExecutor(), 'R-U05-CLOSED') // 缺省 interruptPort:'closed'
  const result = await runDag(harness, { approvalPort: pendingPort() })
  assert.equal(result.status, 'suspended')

  const before = harness.journal.snapshot().length
  await assert.rejects(
    harness.engine.injectInterrupt(harness.runId, '/', { source: 'relay-sweep', journal: harness.journal }),
    (error) => assertRejected(error, 'E_CAPABILITY_DENIED'),
  )
  const records = harness.journal.snapshot()
  assert.equal(records.length, before + 1, '能力拒绝恰追加一条 interrupt/rejected')
  assertPayloadWithAudit(records[records.length - 1].payload, { path: '/', source: 'relay-sweep', actor: 'adapter', reason: 'capability-denied' })
  assert.equal(entriesOf(records, JOURNAL_EVENT.CANCEL_REQUESTED).length, 0)
  assert.equal(entriesOf(records, JOURNAL_EVENT.INTERRUPT_ACCEPTED).length, 0)
  assert.equal(verifyJournal(records).ok, true)

  // 活跃 run 同样 fail-closed。
  const live = makeHarness(hangDef(), new FakeSessionExecutor({ behaviors: { s1: { kind: 'hang' } } }), 'R-U05-CLOSED-LIVE')
  const started = new Deferred()
  const running = runDag(live, { hooks: { afterNodeStart: (nodeId) => { if (nodeId === 's1') started.resolve() } } })
  await Promise.race([started.promise, running])
  await assert.rejects(live.engine.injectInterrupt(live.runId, '/', { source: 'host-timer' }), (error) => assertRejected(error, 'E_CAPABILITY_DENIED'))
  assert.equal(entriesOf(live.journal.snapshot(), JOURNAL_EVENT.CANCEL_REQUESTED).length, 0, '拒绝不得中断在跑会话')
  live.engine.cancel('cleanup', live.runId)
  assert.equal((await running).status, 'cancelled')
})

t('[U-46] capabilityVerifier：有效 writer capability 放行到等待保护判定；伪造 capability 拒（校验入参 {kind, runId, path}）', async () => {
  const verifierCalls = []
  const { harness } = await suspendedHarness('R-U05-VERIFIER', {
    capabilityVerifier: async (capability, scope) => {
      verifierCalls.push({ capability, scope })
      return capability === 'WRITER-OK'
    },
  })
  const outcome = await harness.engine.injectInterrupt(harness.runId, '/', { source: 'relay-sweep', journal: harness.journal, capability: 'WRITER-OK' })
  assert.equal(outcome.accepted, false)
  assert.equal(outcome.reason, 'waiting-protected', '有效 capability → 进入等待保护判定（而非能力拒绝）')

  const before = harness.journal.snapshot().length
  await assert.rejects(
    harness.engine.injectInterrupt(harness.runId, '/', { source: 'relay-sweep', journal: harness.journal, capability: 'WRITER-FORGED' }),
    (error) => assertRejected(error, 'E_CAPABILITY_DENIED'),
  )
  const records = harness.journal.snapshot()
  assert.equal(records.length, before + 1)
  assert.equal(records[records.length - 1].payload.reason, 'capability-denied')
  assert.deepEqual(verifierCalls, [
    { capability: 'WRITER-OK', scope: { kind: 'writer', runId: harness.runId, path: '/' } },
    { capability: 'WRITER-FORGED', scope: { kind: 'writer', runId: harness.runId, path: '/' } },
  ])
})

t('[U-46] test 端口：不带 capability 放行；带了 capability 就必须经校验（无校验器 → 拒）', async () => {
  const { harness } = await suspendedHarness('R-U05-TESTPORT')
  const outcome = await harness.engine.injectInterrupt(harness.runId, '/', { source: 'host-timer', journal: harness.journal })
  assert.equal(outcome.reason, 'waiting-protected')

  const before = harness.journal.snapshot().length
  await assert.rejects(
    harness.engine.injectInterrupt(harness.runId, '/', { source: 'host-timer', journal: harness.journal, capability: 'ANYTHING' }),
    (error) => assertRejected(error, 'E_CAPABILITY_DENIED'),
  )
  assert.equal(harness.journal.snapshot()[before].payload.reason, 'capability-denied')

  const throwing = await suspendedHarness('R-U05-TESTPORT-THROW', {
    capabilityVerifier: async () => {
      throw new Error('verifier down')
    },
  })
  await assert.rejects(
    throwing.harness.engine.injectInterrupt(throwing.harness.runId, '/', { source: 'relay-sweep', journal: throwing.harness.journal, capability: 'WRITER-OK' }),
    (error) => assertRejected(error, 'E_CAPABILITY_DENIED'),
  )
})

t('[U-46] 非法请求（source 闭集外 / path 形状 / runId）→ E_USAGE，零账本', async () => {
  const { harness } = await suspendedHarness('R-U05-USAGE')
  const before = harness.journal.snapshot().length
  for (const [runId, path, options] of [
    [harness.runId, '/', { source: 'sweep' }],
    [harness.runId, '/', { source: undefined }],
    [harness.runId, '/', {}],
    [harness.runId, '/a/', { source: 'relay-sweep' }],
    [harness.runId, 'a', { source: 'relay-sweep' }],
    [harness.runId, '', { source: 'relay-sweep' }],
    [harness.runId, '/../x', { source: 'relay-sweep' }],
    ['', '/', { source: 'relay-sweep' }],
  ]) {
    await assert.rejects(
      harness.engine.injectInterrupt(runId, path, { journal: harness.journal, ...options }),
      (error) => assertRejected(error, 'E_USAGE'),
      `(${runId}, ${path}, ${JSON.stringify(options)}) 应 E_USAGE`,
    )
  }
  assert.equal(harness.journal.snapshot().length, before, '形状非法的请求零账本')
})

t('[U-46] flow 面挂起 run 不接受注入（端口对 flow 面不存在）→ E_USAGE，零账本', async () => {
  const harness = makeHarness(gateDef(), new FakeSessionExecutor(), 'R-U05-FLOW-INJECT', { interruptPort: 'test' })
  const result = await harness.engine.run(harness.compiled, { runId: harness.runId, journal: harness.journal, approvalPort: pendingPort() })
  assert.equal(result.status, 'suspended')
  const before = harness.journal.snapshot().length
  await assert.rejects(
    harness.engine.injectInterrupt(harness.runId, '/', { source: 'relay-sweep', journal: harness.journal }),
    (error) => assertRejected(error, 'E_USAGE', (err) => assert.equal(err.details.engineFace, 'flow')),
  )
  assert.equal(harness.journal.snapshot().length, before)
})

t('[U-46] 非活跃 run 三态：已收口 → RUN_TERMINATED；崩溃未收口 → RUN_NOT_ACTIVE；不存在 → E_JOURNAL_MISSING；均零账本', async () => {
  const done = makeHarness(gateDef(), new FakeSessionExecutor(), 'R-U05-TERMINATED', { interruptPort: 'test' })
  const ok = await runDag(done, {
    approvalPort: {
      available: () => true,
      async request() {
        return { kind: 'decision', decision: 'approve', source: 'human', ref: 'APR-1' }
      },
      mint() {},
      verifyRef() {
        return { valid: false }
      },
    },
  })
  assert.equal(ok.status, 'succeeded')
  const doneBefore = done.journal.snapshot().length
  await assert.rejects(
    done.engine.injectInterrupt(done.runId, '/', { source: 'relay-sweep', journal: done.journal }),
    (error) => assertRejected(error, 'E_RUN_INVALID_STATE', (err) => {
      assert.equal(err.details.reason, 'RUN_TERMINATED')
      assert.equal(err.details.status, 'succeeded')
    }),
  )
  assert.equal(done.journal.snapshot().length, doneBefore)

  const crashed = makeHarness(
    flowDef({
      id: 'ure-waiting-crash',
      nodes: [{ id: 'start', type: 'start' }, sessionNode('s1'), { id: 'end', type: 'end' }],
      edges: [{ from: 'start', to: 's1' }, { from: 's1', to: 'end' }],
    }),
    new FakeSessionExecutor(),
    'R-U05-CRASHED',
    { interruptPort: 'test' },
  )
  await assert.rejects(
    runDag(crashed, { hooks: { afterNodeSpawned: () => { throw new SimulatedCrash() } } }),
    SimulatedCrash,
  )
  const crashedBefore = crashed.journal.snapshot().length
  await assert.rejects(
    crashed.engine.injectInterrupt(crashed.runId, '/', { source: 'relay-sweep', journal: crashed.journal }),
    (error) => assertRejected(error, 'E_RUN_INVALID_STATE', (err) => assert.equal(err.details.reason, 'RUN_NOT_ACTIVE')),
  )
  assert.equal(crashed.journal.snapshot().length, crashedBefore)

  await assert.rejects(
    crashed.engine.injectInterrupt('R-U05-NOPE', '/', { source: 'relay-sweep' }),
    (error) => assertRejected(error, 'E_JOURNAL_MISSING'),
  )
})

t('[U-46] 挂起 run 跨引擎注入（文件 journal）：持锁追加 interrupt/rejected，链完好、order 顺延，之后 resume 不受影响', async () => {
  const dir = tempDir()
  try {
    const journalDir = path.join(dir, 'runs')
    const runId = 'R-U05-CROSS'
    const executor = new FakeSessionExecutor()
    const first = new FlowEngine({ executors: { default: executor, session: executor }, clock: new VirtualClock(0) })
    const { flow, graph } = validateFlowDefinition(gateDef())
    const result = await first.run({ flow, graph }, { runId, journalDir, engineFace: 'dag', approvalPort: pendingPort() })
    assert.equal(result.status, 'suspended', JSON.stringify(result.error))

    // 第二个引擎实例：无活跃上下文，只能读账本判定（挂起态跨进程可注入）。
    const second = new FlowEngine({ executors: { default: executor, session: executor }, clock: new VirtualClock(0), journalDir, interruptPort: 'test' })
    const outcome = await second.injectInterrupt(runId, '/', { source: 'relay-sweep' })
    assert.equal(outcome.accepted, false)
    assert.equal(outcome.reason, 'waiting-protected')

    const read = readJournal({ dir: journalDir, runId })
    const last = read.entries[read.entries.length - 1]
    assert.equal(last.event, JOURNAL_EVENT.INTERRUPT_REJECTED)
    assertPayloadWithAudit(last.payload, { path: '/', source: 'relay-sweep', actor: 'adapter', reason: 'waiting-protected', waiting: outcome.waiting })
    assert.equal(verifyJournal(read.entries).ok, true, '外部追加后 hash 链完好')
    assert.equal(validateLedgerPathOrder(read.entries).ok, true)
    assert.deepEqual(
      { epoch: last.order.epoch, rank: last.order.rank, nodeId: last.order.nodeId, attempt: last.order.attempt, cls: last.order.cls },
      { epoch: 1, rank: 0, nodeId: '', attempt: 0, cls: 0 },
    )
    const sameKey = read.entries.slice(0, -1).filter((entry) => entry.order.epoch === 1 && entry.order.rank === 0 && entry.order.nodeId === '' && entry.order.attempt === 0 && entry.order.cls === 0)
    assert.equal(last.order.sub, sameKey.length, 'sub = 同键既有条目数（顺延）')

    const statusApi = createEngine({ executor })
    const snapshot = await statusApi.status({ runId, storageDir: dir })
    assert.equal(snapshot.waiting.length, 1, '追加后等待表仍可见')

    // resume 不受外部追加条目影响。
    const gateId = entriesOf(read.entries, JOURNAL_EVENT.GATE_OPENED)[0].payload.gateId
    const port = pendingPort()
    port.mint('APR-OK', { gateId, decision: 'approve', source: 'human' })
    const resumed = await second.resume({ flow, graph }, runId, { journalDir, approvalPort: port, gate: { gateId, decision: 'approve', approvalRef: 'APR-OK' } })
    assert.equal(resumed.status, 'succeeded', JSON.stringify(resumed.error))
    const after = readJournal({ dir: journalDir, runId })
    assert.equal(entriesOf(after.entries, JOURNAL_EVENT.INTERRUPT_REJECTED).length, 1)
    assert.equal(verifyJournal(after.entries).ok, true)
    const finalSnapshot = await statusApi.status({ runId, storageDir: dir })
    assert.deepEqual(finalSnapshot.waiting, [], '收口后 waiting[] 恒空')
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

t('[U-06] 等待保护按子树判定：等待者在祖先 path，对账本已知子计划 path 的注入同样被拒（不是只保护完全同路径）', async () => {
  const dir = tempDir()
  try {
    const journalDir = path.join(dir, 'runs')
    const runId = 'R-U05-SUBTREE'
    const executor = new FakeSessionExecutor()
    const { flow, graph } = validateFlowDefinition(gateDef())
    const clock = new VirtualClock(0)
    const first = new FlowEngine({ executors: { default: executor, session: executor }, clock })
    const result = await first.run({ flow, graph }, { runId, journalDir, engineFace: 'dag', approvalPort: pendingPort() })
    assert.equal(result.status, 'suspended', JSON.stringify(result.error))

    const second = new FlowEngine({ executors: { default: executor, session: executor }, clock: new VirtualClock(0), journalDir, interruptPort: 'test' })

    // 账本尚未出现该计划 path：归属以账本为据 → 子树外（零账本）。
    const before = readJournal({ dir: journalDir, runId })
    await assert.rejects(
      second.injectInterrupt(runId, '/plan-a', { source: 'relay-sweep' }),
      (error) => assertRejected(error, 'E_PATH_OUT_OF_SCOPE'),
    )
    assert.equal(readJournal({ dir: journalDir, runId }).entries.length, before.entries.length, '越界注入零账本')

    // P0 只有根计划：用账本条目造出「子计划已入账」的形态——`/plan-a` → `/plan-a/sub`（其上有一个等待人工门的节点）与兄弟 `/plan-b`。
    const last = before.entries[before.entries.length - 1]
    const writer = new JournalWriter({
      dir: journalDir,
      runId,
      now: () => clock.now(),
      lock: true,
      startSeq: last.seq,
      prevHash: last.hash,
      mode: 'resume',
      recordVersion: 2,
    })
    const external = (cls) => buildOrder({ epoch: last.order.epoch, rank: 0, nodeId: '', attempt: 0, cls, sub: 0 })
    writer.append(JOURNAL_EVENT.PLAN_OPENED, { path: '/plan-a', planId: 'plan-a#1', nodeId: 's2', attempt: 1 }, external(EVENT_CLS[JOURNAL_EVENT.PLAN_OPENED]))
    writer.append(JOURNAL_EVENT.PLAN_OPENED, { path: '/plan-a/sub', planId: 'plan-a/sub#1', nodeId: 's3', attempt: 1 }, external(EVENT_CLS[JOURNAL_EVENT.PLAN_OPENED]))
    writer.append(
      JOURNAL_EVENT.GATE_WAITING,
      { gateId: 'g-seeded-sub', nodeId: 's9', path: '/plan-a/sub', planId: 'plan-a/sub#1', attempt: 1, since: clock.now() },
      buildOrder({ epoch: last.order.epoch, rank: 0, nodeId: 's9', attempt: 1, cls: EVENT_CLS[JOURNAL_EVENT.GATE_WAITING], sub: 0 }),
    )
    writer.append(JOURNAL_EVENT.PLAN_OPENED, { path: '/plan-b', planId: 'plan-b#1', nodeId: 's4', attempt: 1 }, external(EVENT_CLS[JOURNAL_EVENT.PLAN_OPENED]))
    writer.close()
    const seeded = readJournal({ dir: journalDir, runId })
    assert.equal(verifyJournal(seeded.entries).ok, true)
    assert.equal(validateLedgerPathOrder(seeded.entries).ok, true)
    assert.deepEqual(deriveWaiting(seeded.entries, { events: WAITING_EVENTS }).map((item) => item.path), ['/', '/plan-a/sub'])

    // 目标计划的子树内有等待者（`/plan-a/sub`）→ 对 `/plan-a` 的注入按子树判定为受保护（不是只保护完全同路径）。
    const outcome = await second.injectInterrupt(runId, '/plan-a', { source: 'relay-sweep' })
    assert.equal(outcome.accepted, false)
    assert.equal(outcome.reason, 'waiting-protected')
    assert.deepEqual(outcome.waiting.map((item) => [item.path, item.kind, item.waitingOn]), [['/plan-a/sub', 'gate', 'g-seeded-sub']])

    const after = readJournal({ dir: journalDir, runId })
    const rejected = after.entries[after.entries.length - 1]
    assert.equal(rejected.event, JOURNAL_EVENT.INTERRUPT_REJECTED)
    assert.equal(rejected.payload.path, '/plan-a')
    assert.equal(rejected.payload.reason, 'waiting-protected')
    assert.equal(verifyJournal(after.entries).ok, true, '追加后 hash 链完好')
    assert.equal(validateLedgerPathOrder(after.entries).ok, true)
    assert.equal(entriesOf(after.entries, JOURNAL_EVENT.CANCEL_REQUESTED).length, 0, '受保护：不落取消锚点')

    // 兄弟计划 `/plan-b`：子树内没有等待者（`/` 上的等待者不在它之内）→ 非活跃 run 上无可中断会话，零账本。
    const countBefore = after.entries.length
    await assert.rejects(
      second.injectInterrupt(runId, '/plan-b', { source: 'relay-sweep' }),
      (error) => assertRejected(error, 'E_RUN_INVALID_STATE', (err) => assert.equal(err.details.reason, 'RUN_NOT_ACTIVE')),
    )
    assert.equal(readJournal({ dir: journalDir, runId }).entries.length, countBefore, '不受保护的兄弟计划：零账本')

    // 根路径 `/`：子树内的等待者全部命中（`/` 自身的门 + `/plan-a/sub`）。
    const rootOutcome = await second.injectInterrupt(runId, '/', { source: 'relay-sweep' })
    assert.equal(rootOutcome.accepted, false)
    assert.deepEqual(rootOutcome.waiting.map((item) => item.path), ['/', '/plan-a/sub'])
    const finalRead = readJournal({ dir: journalDir, runId })
    assert.equal(verifyJournal(finalRead.entries).ok, true)
    assert.equal(validateLedgerPathOrder(finalRead.entries).ok, true)

    // 等待者存活：resume approve 仍能收口（外部条目不影响门禁恢复）。
    const gateId = entriesOf(finalRead.entries, JOURNAL_EVENT.GATE_OPENED)[0].payload.gateId
    const port = pendingPort()
    port.mint('APR-OK', { gateId, decision: 'approve', source: 'human' })
    const resumed = await second.resume({ flow, graph }, runId, { journalDir, approvalPort: port, gate: { gateId, decision: 'approve', approvalRef: 'APR-OK' } })
    assert.equal(resumed.status, 'succeeded', JSON.stringify(resumed.error))
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

t('[U-46] 构造选项非法：interruptPort 非 closed|test、capabilityVerifier 非函数 → E_FLOW_CONFIG', () => {
  const executor = new FakeSessionExecutor()
  const portError = captureCode(() => new FlowEngine({ executors: { default: executor, session: executor }, interruptPort: 'open' }), 'E_FLOW_CONFIG')
  assert.equal(portError.details.option, 'interruptPort')
  const verifierError = captureCode(() => new FlowEngine({ executors: { default: executor, session: executor }, capabilityVerifier: 'yes' }), 'E_FLOW_CONFIG')
  assert.equal(verifierError.details.option, 'capabilityVerifier')
})

// ================================================================ D. 纯函数

const waitingEntry = (gateId, extra = {}) => ({ event: JOURNAL_EVENT.GATE_WAITING, payload: { gateId, path: '/plan-a', nodeId: 'g', attempt: 1, since: 5, ...extra } })
const releaseEntry = (event, gateId) => ({ event, payload: { gateId } })
/** 词表由写入方 engine.js 拥有（HB-1 结构断言：src/ 中只有 engine.js 引用 JOURNAL_EVENT）。 */
const dw = (entries, options = {}) => deriveWaiting(entries, { ...options, events: options.events ?? WAITING_EVENTS })

t('deriveWaiting：登记 / 三种释放配对 / 幂等 / run/ended 恒空 / pendingGates 兜底 / 排序', () => {
  assert.deepEqual(dw([]), [])
  assert.deepEqual(dw(null), [])

  const two = dw([waitingEntry('g1'), waitingEntry('g2')])
  assert.deepEqual(two.map((item) => item.waitingOn), ['g1', 'g2'])
  assert.deepEqual(two[0], { path: '/plan-a', kind: 'gate', sinceMs: 5, waitingOn: 'g1', protected: true, gateId: 'g1', nodeId: 'g', attempt: 1 })

  for (const event of [JOURNAL_EVENT.GATE_DECIDED, JOURNAL_EVENT.GATE_CANCELLED, JOURNAL_EVENT.GATE_EXPIRED]) {
    assert.deepEqual(dw([waitingEntry('g1'), waitingEntry('g2'), releaseEntry(event, 'g1')]).map((item) => item.waitingOn), ['g2'], `${event} 释放同 gateId 的等待项`)
  }
  // gate/stray 不是释放事件（迟到裁决不改变等待表）。
  assert.equal(dw([waitingEntry('g1'), releaseEntry(JOURNAL_EVENT.GATE_STRAY, 'g1')]).length, 1)

  assert.deepEqual(dw([waitingEntry('g1'), waitingEntry('g1', { since: 9 })]).map((item) => item.sinceMs), [9], '同 gateId 重复登记幂等（后者覆盖）')
  assert.deepEqual(dw([waitingEntry('g1'), { event: JOURNAL_EVENT.RUN_ENDED, payload: {} }]), [], 'run/ended 之后恒空')

  const synthesized = dw([], { pendingGates: [{ gateId: 'g9', nodeId: 'g', attempt: 2, openedAt: 7 }], path: '/plan-b' })
  assert.deepEqual(synthesized, [{ path: '/plan-b', kind: 'gate', sinceMs: 7, waitingOn: 'g9', protected: true, gateId: 'g9', nodeId: 'g', attempt: 2 }])
  assert.equal(dw([waitingEntry('g1')], { pendingGates: [{ gateId: 'g1', nodeId: 'other', attempt: 9 }] })[0].attempt, 1, '账本已有的等待项不被兜底覆盖')

  const sorted = dw([waitingEntry('g2', { path: '/plan-b' }), waitingEntry('g1', { path: '/plan-a' }), waitingEntry('g0', { path: '/plan-b' })])
  assert.deepEqual(sorted.map((item) => `${item.path}:${item.waitingOn}`), ['/plan-a:g1', '/plan-b:g0', '/plan-b:g2'])
})

t('等待表词表：由写入方 engine.js 提供（登记/释放/收口与 gate 生命周期一致）；缺词表或形状不合法 → E_FLOW_CONFIG（fail-closed，不解读账本）', () => {
  assert.deepEqual(
    { register: WAITING_EVENTS.register, release: [...WAITING_EVENTS.release], end: WAITING_EVENTS.end },
    { register: JOURNAL_EVENT.GATE_WAITING, release: [JOURNAL_EVENT.GATE_DECIDED, JOURNAL_EVENT.GATE_CANCELLED, JOURNAL_EVENT.GATE_EXPIRED], end: JOURNAL_EVENT.RUN_ENDED },
    '登记 = gate/waiting；释放 = decided / cancelled / expired；收口 = run/ended',
  )
  // 词表决定解读方式：同一账本，换一套词表就按新词表解读（纯函数不自解释事件名）。
  const other = { register: JOURNAL_EVENT.GATE_OPENED, release: [JOURNAL_EVENT.GATE_APPLIED], end: JOURNAL_EVENT.RUN_ENDED }
  const openedEntry = (gateId) => ({ event: JOURNAL_EVENT.GATE_OPENED, payload: { gateId, path: '/plan-a', since: 3 } })
  assert.deepEqual(deriveWaiting([waitingEntry('g1')], { events: other }), [], '不在词表登记位的事件不产生等待项')
  assert.deepEqual(deriveWaiting([openedEntry('g1'), releaseEntry(JOURNAL_EVENT.GATE_DECIDED, 'g1')], { events: other }).map((item) => item.waitingOn), ['g1'], '不在词表释放位的事件不释放')
  assert.deepEqual(deriveWaiting([openedEntry('g1'), releaseEntry(JOURNAL_EVENT.GATE_APPLIED, 'g1')], { events: other }), [], '在词表释放位的事件释放')

  captureCode(() => deriveWaiting([waitingEntry('g1')]), 'E_FLOW_CONFIG')
  captureCode(() => deriveWaiting([waitingEntry('g1')], { events: undefined }), 'E_FLOW_CONFIG')
  captureCode(() => deriveWaiting([waitingEntry('g1')], { events: { ...WAITING_EVENTS, release: 'gate/decided' } }), 'E_FLOW_CONFIG')
  captureCode(() => deriveWaiting([waitingEntry('g1')], { events: { ...WAITING_EVENTS, release: [JOURNAL_EVENT.GATE_DECIDED, ''] } }), 'E_FLOW_CONFIG')
  captureCode(() => deriveWaiting([waitingEntry('g1')], { events: { ...WAITING_EVENTS, end: null } }), 'E_FLOW_CONFIG')
  assert.deepEqual(resolveWaitingEvents(WAITING_EVENTS).release instanceof Set, true)
})

t('waitingInSubtree：自身 / 子树命中；段前缀不误判（/plan-a 不是 /plan-ab 的祖先）；非法 path 恒空', () => {
  const waiting = [{ path: '/plan-a' }, { path: '/plan-a/sub' }, { path: '/plan-ab' }, { path: '/plan-c' }]
  assert.deepEqual(waitingInSubtree(waiting, '/').map((item) => item.path), ['/plan-a', '/plan-a/sub', '/plan-ab', '/plan-c'])
  assert.deepEqual(waitingInSubtree(waiting, '/plan-a').map((item) => item.path), ['/plan-a', '/plan-a/sub'])
  assert.deepEqual(waitingInSubtree(waiting, '/plan-a/sub').map((item) => item.path), ['/plan-a/sub'])
  assert.deepEqual(waitingInSubtree(waiting, '/plan-a/sub/deeper'), [], '更深的调用方读不到祖先 / 兄弟的等待项')
  assert.deepEqual(waitingInSubtree(waiting, '/plan-c'), ['/plan-c'].map((path) => ({ path })))
  assert.deepEqual(waitingInSubtree(waiting, 'plan-a'), [])
  assert.deepEqual(waitingInSubtree(waiting, '/a/'), [])
  assert.deepEqual(waitingInSubtree(null, '/'), [])
})

t('resolveInterruptRequest / nextExternalOrder：source 闭集与 actor 派生；外部追加 order 与引擎同式顺延', () => {
  assert.deepEqual([...WAITING_KINDS], ['child', 'gate'])
  assert.deepEqual([...INTERRUPT_REJECTION_REASONS], ['waiting-protected', 'capability-denied'])
  for (const source of INTERRUPT_SOURCES) {
    const request = resolveInterruptRequest('R-1', '/', { source, actor: 'self-reported' })
    assert.equal(request.actor, INTERRUPT_ACTORS[source])
    assert.equal(request.capability, null)
  }
  assert.equal(resolveInterruptRequest('R-1', '/', { source: 'relay-sweep', capability: 'CAP-1' }).capability, 'CAP-1')
  captureCode(() => resolveInterruptRequest('R-1', '/', { source: 'model-call' }), 'E_USAGE')
  captureCode(() => resolveInterruptRequest('R-1', '/a/', { source: 'relay-sweep' }), 'E_USAGE')
  captureCode(() => resolveInterruptRequest('', '/', { source: 'relay-sweep' }), 'E_USAGE')

  const event = JOURNAL_EVENT.INTERRUPT_REJECTED
  assert.equal(nextExternalOrder([], event), null, '无 order 的账本 → null（调用方决定是否支持）')
  const entries = [
    { order: { epoch: 1, rank: 0, nodeId: '', attempt: 0, cls: 0, sub: 0 } },
    { order: { epoch: 1, rank: 1, nodeId: 's1', attempt: 1, cls: 1, sub: 0 } },
    { order: { epoch: 1, rank: 0, nodeId: '', attempt: 0, cls: 0, sub: 1 } },
    { order: { epoch: 2, rank: 0, nodeId: '', attempt: 0, cls: 7, sub: 0 } },
  ]
  assert.deepEqual(nextExternalOrder(entries, event), { epoch: 2, rank: 0, nodeId: '', attempt: 0, cls: 0, sub: 0 }, 'epoch 取账本最大值')
  assert.deepEqual(nextExternalOrder(entries.slice(0, 3), event), { epoch: 1, rank: 0, nodeId: '', attempt: 0, cls: 0, sub: 2 }, 'sub = 同键既有条目数')
  captureCode(() => nextExternalOrder(entries, 'not/an-event'), 'E_JOURNAL_WRITE_FAILED')
})

t('knownPlanPaths / targetInRunSubtree：归属以账本为据——根 path 是全路径祖先不构成放行理由；须是 run 自身 path 或账本已知计划', () => {
  // 根 run：账本里没有任何子计划 → 只有 '/' 属于该 run 的会话子树。
  const rootOnly = [{ event: JOURNAL_EVENT.RUN_CREATED, payload: { engineFace: 'dag' } }]
  assert.deepEqual([...knownPlanPaths(rootOnly)], [])
  assert.equal(targetInRunSubtree(rootOnly, '/', '/'), true)
  assert.equal(targetInRunSubtree(rootOnly, '/', '/plan-a'), false, '根 path 语法上是祖先，但账本未出现该计划 → 不属于本 run')
  assert.equal(targetInRunSubtree(rootOnly, '/', '/other/plan'), false)

  // 账本出现 plan/opened（或任何带 payload.path 的事件）后，该计划及其子树才属于本 run。
  const withPlan = [
    ...rootOnly,
    { event: JOURNAL_EVENT.PLAN_OPENED, payload: { path: '/plan-a', planId: 'P1' } },
    { event: JOURNAL_EVENT.GATE_WAITING, payload: { path: '/plan-a/sub', gateId: 'G1' } },
  ]
  assert.deepEqual([...knownPlanPaths(withPlan)].sort(), ['/plan-a', '/plan-a/sub'])
  assert.equal(targetInRunSubtree(withPlan, '/', '/plan-a'), true)
  assert.equal(targetInRunSubtree(withPlan, '/', '/plan-a/sub'), true)
  assert.equal(targetInRunSubtree(withPlan, '/', '/plan-a/sub/deeper'), false, '祖先计划已知不等于任意后代已知')
  assert.equal(targetInRunSubtree(withPlan, '/', '/plan-ab'), false, '段前缀：/plan-a 不是 /plan-ab 的祖先')

  // 子 run（runPath 非根）：只认自身 path 与自身子树内的已知计划；兄弟分支即使账本里出现过也不属于本 run。
  const childRun = withPlan.map((entry) => ({ ...entry, payload: { ...entry.payload } }))
  assert.equal(targetInRunSubtree(childRun, '/plan-a', '/plan-a'), true)
  assert.equal(targetInRunSubtree(childRun, '/plan-a', '/plan-a/sub'), true)
  assert.equal(targetInRunSubtree(childRun, '/plan-a/sub', '/plan-a/sub'), true)
  assert.equal(targetInRunSubtree(childRun, '/plan-a/sub', '/plan-a'), false, '子 run 不得向祖先发起')

  // 形状防御。
  assert.equal(targetInRunSubtree(withPlan, '/', 'plan-a'), false)
  assert.equal(targetInRunSubtree(withPlan, '', '/'), false)
  assert.equal(targetInRunSubtree(withPlan, undefined, '/'), false)
  assert.equal(targetInRunSubtree(null, '/', '/'), true, '无账本时 run 自身 path 仍成立')
  assert.deepEqual([...knownPlanPaths(null)], [])
  assert.deepEqual([...knownPlanPaths([{ event: JOURNAL_EVENT.PLAN_OPENED, payload: { path: 'bad/' } }, { payload: { path: 7 } }])], [])
})
