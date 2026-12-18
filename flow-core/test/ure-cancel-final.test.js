/**
 * URE/T-U17（K-3）取消终态——U-18 / U-52 / AI-17 / AI-20。
 *
 * 口径（docs/16 §2 U-R05a、docs/18 §6、docs/20 AI-17）：
 *   - 每个 await 之后复查取消：取消后不再 spawn / adopt / verify / apply；
 *   - `cancel/requested` 是取消锚点（run 级，恰一条，落 run/created 之后）；run/ended 带 reason / cancelledBy；
 *   - 取消后执行器迟到的真实结果不静默丢弃：留痕 `late/resultDropped`（kind/settled|failed，seq = 该 attempt 的 node/start）；
 *   - 取消本身产生的错误（E_RUN_CANCELLED / E_NODE_CANCELLED）不算迟到结果；
 *   - 根账本累计消耗（重试计数）不因取消 / 重试 / resume 回零（U-52）。
 *
 * engineFace 隔离（docs/19 §4 抬头）：以上新语义只对 `dag` 面生效；`flow` 面（缺省）保持 M1 行为。
 */
import test from 'node:test'
import assert from 'node:assert/strict'

import { FlowEngine, JOURNAL_EVENT, createMemoryJournal, validateFlowDefinition, verifyJournal } from '../index.js'
import { FakeSessionExecutor } from '../src/executors.js'
import { VirtualClock } from '../src/clock.js'
import { FlowError, isFlowError } from '../src/errors.js'
import {
  assertRunActive,
  classifyLateExecutorResult,
  deriveCancelId,
  isAllowedAfterCancelAnchor,
  selectLateSettles,
} from '../src/cancel.js'
import { ControlledExecutor, Deferred, entriesOf, flowDef, runEndedPayload, sessionNode, waitFor } from './m1-helpers.mjs'
// URE/T-U31：dag 面每条事件带通用审计字段（planId / attempt / actor / deadline）——整份 payload 相等断言改经该助手。
import { assertPayloadWithAudit } from './ure-audit-helpers.mjs'

const M1_CANCEL_RECORD_EVENTS = new Set(['node/settled', 'node/skipped', 'run/ended', 'budget/exceeded', 'gate/cancelled'])

function linearDef({ id = 'ure-cancel-linear', retry } = {}) {
  return flowDef({
    id,
    nodes: [
      { id: 'start', type: 'start' },
      sessionNode('s1', retry ? { config: { retry } } : {}),
      sessionNode('s2'),
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 's1' },
      { from: 's1', to: 's2' },
      { from: 's2', to: 'end' },
    ],
  })
}

/** 3 分支并行（maxConcurrency=3）：start → p1..p3 → merge(join) → end。 */
function parallelDef() {
  const nodes = [{ id: 'start', type: 'start' }, sessionNode('p1'), sessionNode('p2'), sessionNode('p3'), { id: 'merge', type: 'join' }, { id: 'end', type: 'end' }]
  const edges = [
    { from: 'start', to: 'p1' },
    { from: 'start', to: 'p2' },
    { from: 'start', to: 'p3' },
    { from: 'p1', to: 'merge' },
    { from: 'p2', to: 'merge' },
    { from: 'p3', to: 'merge' },
    { from: 'merge', to: 'end' },
  ]
  return flowDef({ id: 'ure-cancel-parallel', budgets: { maxConcurrency: 3 }, nodes, edges })
}

/** start → s1（可重试）→ g（人工门）→ end。 */
function gateAfterRetryDef() {
  return flowDef({
    id: 'ure-cancel-gate-retry',
    nodes: [
      { id: 'start', type: 'start' },
      sessionNode('s1', { config: { retry: { max: 1 } } }),
      { id: 'g', type: 'human_gate', title: 'g', config: { prompt: '是否批准？', timeoutMs: 3_600_000 } },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 's1' },
      { from: 's1', to: 'g' },
      { from: 'g', to: 'end' },
    ],
  })
}

/** start → g（人工门）→ s2 → end。 */
function gateFirstDef() {
  return flowDef({
    id: 'ure-cancel-gate-first',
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

/**
 * 执行器：挂起直到 run 级取消到达节点 signal，然后**同步返回一个真实成功结果**
 * （模拟「会话在取消后才完成」——runPromise 稍后正常返回，race 已按取消收口）。
 */
class LateOnAbortExecutor {
  constructor() {
    this.calls = []
    this.active = new Map()
  }

  async waitForActive(n) {
    return waitFor(() => this.active.size >= n, { label: `late-executor active>=${n}` })
  }

  async run(args) {
    const nodeId = args.node.id
    const call = { nodeId, attempt: args.attempt, deferred: new Deferred(), mode: 'pending' }
    this.calls.push(call)
    this.active.set(nodeId, call)
    const onAbort = () => {
      call.mode = 'late-resolved'
      call.deferred.resolve({ output: { late: true, node: nodeId, attempt: args.attempt }, sessionId: `late:${nodeId}`, stopReason: 'completed' })
    }
    if (args.signal?.aborted) onAbort()
    else args.signal?.addEventListener('abort', onAbort, { once: true })
    try {
      return await call.deferred.promise
    } finally {
      args.signal?.removeEventListener?.('abort', onAbort)
      if (this.active.get(nodeId) === call) this.active.delete(nodeId)
    }
  }
}

function pendingApprovalPort(pendingRef = 'APR-PENDING') {
  const issued = new Map()
  return {
    available: () => true,
    async request() {
      return { kind: 'pending', ref: pendingRef }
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

function makeHarness(def, executor, runId) {
  const { flow, graph } = validateFlowDefinition(def)
  const clock = new VirtualClock(0)
  const engine = new FlowEngine({ executors: { default: executor, session: executor }, clock })
  const journal = createMemoryJournal({ runId, recordVersion: 2 })
  return { engine, clock, journal, compiled: { flow, graph, rawDsl: def }, runId }
}

const seqOf = (entry) => entry.seq
const eventsOf = (records) => records.map((entry) => entry.event)
const seq = (records, event, predicate = () => true) => entriesOf(records, event).find((entry) => predicate(entry.payload))?.seq ?? null

/** 取消锚点之后的事件必须 ⊆ AI-17 白名单 ∪ M1 既有取消记录。 */
function assertEventsAfterAnchor(records, anchor, label) {
  const after = records.filter((entry) => entry.seq > anchor.seq)
  const illegal = after.filter((entry) => !isAllowedAfterCancelAnchor(entry.event) && !M1_CANCEL_RECORD_EVENTS.has(entry.event))
  assert.deepEqual(illegal.map((entry) => `${entry.event}@${entry.seq}`), [], `${label}：锚点后出现非白名单事件`)
  for (const entry of after) {
    if (entry.event === 'node/start' || entry.event === 'node/spawned') {
      assert.fail(`${label}：取消后仍派生 ${entry.event}@${entry.seq}（nodeId=${entry.payload?.nodeId}）`)
    }
  }
}

function assertCancelAnchor(records, { reason, label }) {
  const anchors = entriesOf(records, JOURNAL_EVENT.CANCEL_REQUESTED)
  assert.equal(anchors.length, 1, `${label}：cancel/requested 须恰一条（实得 ${anchors.length}）`)
  const anchor = anchors[0]
  const created = entriesOf(records, JOURNAL_EVENT.RUN_CREATED)[0]
  assert.ok(anchor.seq > created.seq, `${label}：锚点须在 run/created 之后`)
  assert.match(String(anchor.payload.cancelId), /^c-[0-9a-f]{16}$/)
  assert.equal(anchor.payload.mode, 'run')
  assert.equal(anchor.payload.targetPath, '/')
  assert.ok(Array.isArray(anchor.payload.targetSessionIds))
  assert.equal(anchor.payload.reason, reason)
  assert.equal(typeof anchor.payload.requestedAt, 'number')
  return anchor
}

// ---------------------------------------------------------------- U-18：取消后不再 spawn

test('[U-18] dag 面：run 级取消后不再 spawn 后续节点；cancel/requested 恰一条锚点；run/ended 带 reason / cancelledBy', async () => {
  const harness = makeHarness(linearDef(), new FakeSessionExecutor(), 'R-U17-1')
  const result = await harness.engine.run(harness.compiled, {
    runId: harness.runId,
    journal: harness.journal,
    engineFace: 'dag',
    hooks: {
      afterNodeStart: (nodeId) => {
        if (nodeId === 's1') harness.engine.cancel('user-cancel-1', harness.runId)
      },
    },
  })
  const records = harness.journal.snapshot()

  assert.equal(result.status, 'cancelled', JSON.stringify(result.error))
  const anchor = assertCancelAnchor(records, { reason: 'user-cancel-1', label: 'U-18' })

  // s1：已 node/start → 落 failed（取消码）；s2 / end：不得 node/start
  const s1Settled = entriesOf(records, JOURNAL_EVENT.NODE_SETTLED).find((entry) => entry.payload?.nodeId === 's1')
  assert.equal(s1Settled?.payload?.status, 'failed')
  assert.equal(s1Settled?.payload?.error?.code, 'E_RUN_CANCELLED')
  for (const nodeId of ['s2', 'end']) {
    assert.equal(seq(records, JOURNAL_EVENT.NODE_START, (payload) => payload.nodeId === nodeId), null, `U-18：${nodeId} 不得 node/start`)
  }
  assertEventsAfterAnchor(records, anchor, 'U-18')

  const ended = runEndedPayload(records)
  assert.equal(ended.status, 'cancelled')
  assert.equal(ended.reason, 'user-cancel-1')
  assert.equal(ended.cancelledBy, anchor.payload.cancelId)
  assert.equal(verifyJournal(records).ok, true, '含取消锚点的账本 hash 链完好')
})

test('[U-18] flow 面（缺省）：保持 M1 行为——无 cancel/requested、无 late/*、run/ended 不带 reason / cancelledBy', async () => {
  const harness = makeHarness(linearDef({ id: 'ure-cancel-linear-flow' }), new FakeSessionExecutor(), 'R-U17-1F')
  const result = await harness.engine.run(harness.compiled, {
    runId: harness.runId,
    journal: harness.journal,
    hooks: {
      afterNodeStart: (nodeId) => {
        if (nodeId === 's1') harness.engine.cancel('user-cancel-1', harness.runId)
      },
    },
  })
  const records = harness.journal.snapshot()

  assert.equal(result.status, 'cancelled', JSON.stringify(result.error))
  assert.equal(entriesOf(records, JOURNAL_EVENT.CANCEL_REQUESTED).length, 0)
  assert.equal(entriesOf(records, JOURNAL_EVENT.LATE_RESULT_DROPPED).length, 0)
  const ended = runEndedPayload(records)
  assert.equal(ended.status, 'cancelled')
  assert.equal('reason' in ended, false, 'flow 面 run/ended 不得新增 reason 键')
  assert.equal('cancelledBy' in ended, false, 'flow 面 run/ended 不得新增 cancelledBy 键')
  assert.equal(seq(records, JOURNAL_EVENT.NODE_START, (payload) => payload.nodeId === 's2'), null)
  assert.equal(verifyJournal(records).ok, true)
})

// ---------------------------------------------------------------- U-18：迟到结果留痕

test('[U-18] dag 面：执行器在取消后才返回的真实结果 → late/resultDropped（settled，seq = 该 attempt 的 node/start），不应用', async () => {
  const executor = new LateOnAbortExecutor()
  const harness = makeHarness(linearDef({ id: 'ure-cancel-late' }), executor, 'R-U17-2')
  const running = harness.engine.run(harness.compiled, { runId: harness.runId, journal: harness.journal, engineFace: 'dag' })
  await executor.waitForActive(1)
  harness.engine.cancel('user-cancel-2', harness.runId)
  const result = await running
  const records = harness.journal.snapshot()

  assert.equal(result.status, 'cancelled', JSON.stringify(result.error))
  assertCancelAnchor(records, { reason: 'user-cancel-2', label: 'U-18 迟到' })

  const s1Start = seq(records, JOURNAL_EVENT.NODE_START, (payload) => payload.nodeId === 's1')
  const late = entriesOf(records, JOURNAL_EVENT.LATE_RESULT_DROPPED)
  assert.equal(late.length, 1, `迟到结果须恰留痕一条（实得 ${late.length}）`)
  assertPayloadWithAudit(late[0].payload, {
    path: '/',
    kind: 'settled',
    seq: s1Start,
    reason: 'run-cancelled',
    nodeId: 's1',
    attempt: 1,
    outcomeKind: 'succeeded',
  })
  assert.ok(late[0].seq < seqOf(entriesOf(records, JOURNAL_EVENT.RUN_ENDED)[0]), '留痕须落在 run/ended 之前')
  // 迟到结果不得被应用：s1 无 outputs 落账、下游 s2 未启动
  const s1Settled = entriesOf(records, JOURNAL_EVENT.NODE_SETTLED).find((entry) => entry.payload?.nodeId === 's1')
  assert.equal(s1Settled?.payload?.status, 'failed')
  assert.equal(seq(records, JOURNAL_EVENT.NODE_START, (payload) => payload.nodeId === 's2'), null)
  assert.equal(verifyJournal(records).ok, true)
  assert.equal(executor.calls.length, 1)
})

test('[U-18] dag 面（并发路径）：取消后三个在跑节点的迟到结果逐节点留痕、按逻辑序；兄弟/下游不再 spawn', async () => {
  const executor = new LateOnAbortExecutor()
  const harness = makeHarness(parallelDef(), executor, 'R-U17-3')
  const running = harness.engine.run(harness.compiled, { runId: harness.runId, journal: harness.journal, engineFace: 'dag' })
  await executor.waitForActive(3)
  harness.engine.cancel('user-cancel-3', harness.runId)
  const result = await running
  const records = harness.journal.snapshot()

  assert.equal(result.status, 'cancelled', JSON.stringify(result.error))
  const anchor = assertCancelAnchor(records, { reason: 'user-cancel-3', label: 'U-18 并发' })
  assert.deepEqual(anchor.payload.targetSessionIds, [], '迟到执行器未上报 sessionId 时 targetSessionIds 为空数组')
  assertEventsAfterAnchor(records, anchor, 'U-18 并发')

  const late = entriesOf(records, JOURNAL_EVENT.LATE_RESULT_DROPPED)
  assert.deepEqual(late.map((entry) => entry.payload.nodeId), ['p1', 'p2', 'p3'], '三节点各一条、按逻辑序')
  for (const entry of late) {
    assert.equal(entry.payload.kind, 'settled')
    assert.equal(entry.payload.seq, seq(records, JOURNAL_EVENT.NODE_START, (payload) => payload.nodeId === entry.payload.nodeId))
  }
  for (const nodeId of ['merge', 'end']) {
    assert.equal(seq(records, JOURNAL_EVENT.NODE_START, (payload) => payload.nodeId === nodeId), null, `${nodeId} 不得 node/start`)
  }
  assert.equal(verifyJournal(records).ok, true)
})

test('[AI-17] 锚点白名单与迟到结果分类（纯函数）：取消错误本身不算迟到结果', () => {
  for (const name of ['cancel/requested', 'cancel/propagated', 'cancel/ack', 'late/resultDropped', 'gate/stray', 'interrupt/rejected', 'artifact/written']) {
    assert.equal(isAllowedAfterCancelAnchor(name), true, name)
  }
  for (const name of ['node/start', 'node/spawned', 'plan/opened', 'gate/applied', 'verify/result', 'var/set', 'run/resumed', '']) {
    assert.equal(isAllowedAfterCancelAnchor(name), false, name)
  }
  assert.equal(isAllowedAfterCancelAnchor(null), false)

  assert.equal(classifyLateExecutorResult(null), null)
  assert.equal(classifyLateExecutorResult(undefined), null)
  assert.equal(classifyLateExecutorResult({ error: { code: 'E_NODE_CANCELLED', message: 'x' } }), null)
  assert.equal(classifyLateExecutorResult({ error: { code: 'E_RUN_CANCELLED', message: 'x' } }), null)
  assert.deepEqual(classifyLateExecutorResult({ output: { a: 1 }, stopReason: 'completed' }), { kind: 'settled', errorCode: null })
  assert.deepEqual(classifyLateExecutorResult({ error: { code: 'E_SESSION_FAILED', message: 'x' } }), { kind: 'failed', errorCode: 'E_SESSION_FAILED' })

  const c = {
    engineFace: 'dag',
    runPath: '/',
    ranks: new Map([
      ['p2', 2],
      ['p1', 1],
    ]),
    nodeStates: new Map([
      ['p1', { lastStartSeq: 11, attempts: 1 }],
      ['p2', { lastStartSeq: 12, attempts: 2 }],
    ]),
  }
  assert.deepEqual(selectLateSettles(c, [
    { nodeId: 'p2', outcome: null, error: { code: 'E_NODE_CANCELLED' } },
    { nodeId: 'p2', outcome: { kind: 'succeeded', attempt: 2 }, error: null },
    { nodeId: 'p1', outcome: null, error: { code: 'E_RUN_CANCELLED' } },
    { nodeId: 'p1', outcome: null, error: {} },
  ]), [
    // 取消错误项（E_NODE_CANCELLED / E_RUN_CANCELLED）与「无结果的空错误」（error.code 缺失 = 引擎兜底的取消标记）都不是迟到的真实结果。
    { nodeId: 'p2', attempt: 2, startSeq: 12, outcomeKind: 'succeeded', errorCode: null },
  ])
})

test('[AI-17] _dropLateSettles：结算队列里取消后才到的真实结果逐条落 late/resultDropped（取消错误项跳过，不应用）', () => {
  // 运行期交错里，队列项几乎总是「取消错误」（race 已让执行器迟到结果走 _recordLateExecutorResult 留痕），
  // 这条路径是纵深防御——直接驱动引擎方法验证其契约，保证它不会被静默改坏。
  const engine = new FlowEngine({ executors: { default: new FakeSessionExecutor(), session: new FakeSessionExecutor() } })
  const recorded = []
  const originalRecord = engine._record
  engine._record = (ctx, event, payload) => {
    recorded.push({ event, payload })
    return { seq: 90 + recorded.length }
  }
  const c = {
    engineFace: 'dag',
    runPath: '/',
    ranks: new Map([['p1', 1], ['p2', 2]]),
    nodeStates: new Map([
      ['p1', { lastStartSeq: 7, attempts: 1 }],
      ['p2', { lastStartSeq: 8, attempts: 2 }],
    ]),
    settleQueue: [
      { nodeId: 'p2', outcome: null, error: { code: 'E_NODE_CANCELLED' } },
      { nodeId: 'p2', outcome: { kind: 'succeeded', attempt: 2 }, error: null },
      { nodeId: 'p1', outcome: null, error: { code: 'E_SESSION_FAILED' } },
      { nodeId: 'p1', outcome: null, error: { code: 'E_RUN_CANCELLED' } },
    ],
  }
  try {
    assert.equal(engine._dropLateSettles(c), 2, '两条真实结果留痕；两条取消错误项跳过')
  } finally {
    engine._record = originalRecord
  }
  assert.deepEqual(recorded.map((item) => [item.event, item.payload.nodeId, item.payload.kind, item.payload.seq, item.payload.errorCode]), [
    // 逻辑序 (rank, nodeId, attempt)：p1 先于 p2；成功项不带 errorCode 键（不写 undefined/null 进账本）
    [JOURNAL_EVENT.LATE_RESULT_DROPPED, 'p1', 'failed', 7, 'E_SESSION_FAILED'],
    [JOURNAL_EVENT.LATE_RESULT_DROPPED, 'p2', 'settled', 8, undefined],
  ])
  assert.equal(Object.hasOwn(recorded[1].payload, 'errorCode'), false)
  assert.equal(recorded[0].payload.path, '/')
  assert.equal(recorded[0].payload.reason, 'run-cancelled')
})

test('[AI-17] assertRunActive：未知阶段是程序错误（普通 Error）；已取消 → E_RUN_CANCELLED；墙钟到点 → E_GATE_BUDGET_DURATION', () => {
  assert.doesNotThrow(() => assertRunActive({ signal: { aborted: false } }, 'spawn', { node: { id: 'n' }, attempt: 1 }))
  assert.throws(
    () => assertRunActive({ signal: { aborted: false } }, 'teleport'),
    (error) => error instanceof Error && !isFlowError(error) && /teleport/.test(error.message),
    '未知阶段不得伪装成取消',
  )
  const cancelled = { runId: 'R-X', runPath: '/p', signal: { aborted: true, reason: 'stop-it' } }
  assert.throws(
    () => assertRunActive(cancelled, 'spawn', { node: { id: 'n' }, attempt: 2 }),
    (error) => isFlowError(error) && error.code === 'E_RUN_CANCELLED' && error.details.phase === 'spawn' && error.details.path === '/p' && error.details.attempt === 2,
  )
  assert.throws(
    () => assertRunActive({ runId: 'R-X', runPath: '/', signal: { aborted: false }, wallClockExceeded: true, budgets: { maxWallClockMs: 120_000 } }, 'adopt', { node: { id: 'n' }, attempt: 1 }),
    (error) => isFlowError(error) && error.code === 'E_GATE_BUDGET_DURATION' && error.details.phase === 'adopt' && error.details.limit === 120_000,
  )
  assert.match(deriveCancelId('R-X', 'stop-it', 5), /^c-[0-9a-f]{16}$/, 'cancelId 形态')
  assert.equal(deriveCancelId('R-X', 'stop-it', 5), deriveCancelId('R-X', 'stop-it', 5), 'cancelId 可复现')
  assert.notEqual(deriveCancelId('R-X', 'stop-it', 5), deriveCancelId('R-X', 'other', 5))
  assert.ok(deriveCancelId('R-X', 'stop-it', 5) instanceof FlowError === false)
})

// ---------------------------------------------------------------- U-52：累计消耗不回零

test('[U-52] 重试计数落账：首败重试成功 → run/ended.stats.retries=1；重试途中取消 → 仍为 1（不回零）且带取消锚点', async () => {
  // (a) attempt 1 失败 → attempt 2 成功
  const okExec = new ControlledExecutor({ behavior: (args) => (args.node.id === 's1' && args.attempt === 1 ? { error: { code: 'E_SESSION_FAILED', retryable: true } } : {}) })
  const okHarness = makeHarness(linearDef({ id: 'ure-cancel-retry-ok', retry: { max: 2 } }), okExec, 'R-U52-A')
  const okResult = await okHarness.engine.run(okHarness.compiled, { runId: okHarness.runId, journal: okHarness.journal, engineFace: 'dag' })
  assert.equal(okResult.status, 'succeeded', JSON.stringify(okResult.error))
  assert.equal(runEndedPayload(okHarness.journal.snapshot()).stats.retries, 1)

  // (b) attempt 1 失败 → attempt 2 在跑时取消
  const cancelExec = new ControlledExecutor({ behavior: (args) => (args.node.id !== 's1' ? {} : args.attempt === 1 ? { error: { code: 'E_SESSION_FAILED', retryable: true } } : { hold: true }) })
  const cancelHarness = makeHarness(linearDef({ id: 'ure-cancel-retry-cancel', retry: { max: 2 } }), cancelExec, 'R-U52-B')
  const running = cancelHarness.engine.run(cancelHarness.compiled, { runId: cancelHarness.runId, journal: cancelHarness.journal, engineFace: 'dag' })
  await waitFor(() => cancelExec.call('s1')?.attempt === 2 && cancelExec.call('s1')?.mode === 'hold', { label: 'attempt 2 hold' })
  cancelHarness.engine.cancel('user-cancel-52', cancelHarness.runId)
  const cancelResult = await running
  const records = cancelHarness.journal.snapshot()
  assert.equal(cancelResult.status, 'cancelled', JSON.stringify(cancelResult.error))
  const ended = runEndedPayload(records)
  assert.equal(ended.status, 'cancelled')
  assert.equal(ended.stats.retries, 1, '取消不得让已消耗的重试回零')
  assert.equal(ended.stats.nodeExecutions, entriesOf(records, JOURNAL_EVENT.NODE_START).length, '累计消耗 = 已启动的节点执行数（start 节点计入；取消不得回滚计数）')
  assertCancelAnchor(records, { reason: 'user-cancel-52', label: 'U-52' })
  assert.deepEqual(entriesOf(records, JOURNAL_EVENT.LATE_RESULT_DROPPED).map((entry) => entry.payload.kind), [], '受控执行器按取消拒绝 → 无迟到真实结果')
})

test('[U-52] SUSPENDED → resume：重试计数跨 resume 保持；resume 期间取消同样落锚点并以 cancelled 收口', async () => {
  // (a) s1 重试一次后成功 → gate pending → SUSPENDED；resume 批准 → succeeded，retries 仍为 1
  const port = pendingApprovalPort('APR-U52')
  const exec = new ControlledExecutor({ behavior: (args) => (args.node.id === 's1' && args.attempt === 1 ? { error: { code: 'E_SESSION_FAILED', retryable: true } } : {}) })
  const harness = makeHarness(gateAfterRetryDef(), exec, 'R-U52-C')
  const first = await harness.engine.run(harness.compiled, { runId: harness.runId, journal: harness.journal, engineFace: 'dag', approvalPort: port })
  assert.equal(first.status, 'suspended', JSON.stringify(first.error))
  const gateId = entriesOf(harness.journal.snapshot(), JOURNAL_EVENT.GATE_OPENED)[0].payload.gateId
  port.mint('APR-U52', { gateId, decision: 'approve', source: 'human' })
  const resumed = await harness.engine.resume(harness.compiled, harness.runId, {
    journal: harness.journal,
    approvalPort: port,
    gate: { gateId, decision: 'approve', approvalRef: 'APR-U52' },
  })
  assert.equal(resumed.status, 'succeeded', JSON.stringify(resumed.error))
  const records = harness.journal.snapshot()
  assert.equal(runEndedPayload(records).stats.retries, 1, 'resume 不得重置累计消耗')
  assert.equal(entriesOf(records, JOURNAL_EVENT.CANCEL_REQUESTED).length, 0)
  assert.equal(verifyJournal(records).ok, true)

  // (b) gate 之后的 s2 在 resume 期间被取消
  const port2 = pendingApprovalPort('APR-U17-R')
  const harness2 = makeHarness(gateFirstDef(), new FakeSessionExecutor(), 'R-U17-R')
  const first2 = await harness2.engine.run(harness2.compiled, { runId: harness2.runId, journal: harness2.journal, engineFace: 'dag', approvalPort: port2 })
  assert.equal(first2.status, 'suspended', JSON.stringify(first2.error))
  const gateId2 = entriesOf(harness2.journal.snapshot(), JOURNAL_EVENT.GATE_OPENED)[0].payload.gateId
  port2.mint('APR-U17-R', { gateId: gateId2, decision: 'approve', source: 'human' })
  const resumed2 = await harness2.engine.resume(harness2.compiled, harness2.runId, {
    journal: harness2.journal,
    approvalPort: port2,
    gate: { gateId: gateId2, decision: 'approve', approvalRef: 'APR-U17-R' },
    hooks: {
      afterNodeStart: (nodeId) => {
        if (nodeId === 's2') harness2.engine.cancel('user-cancel-resume', harness2.runId)
      },
    },
  })
  const records2 = harness2.journal.snapshot()
  assert.equal(resumed2.status, 'cancelled', JSON.stringify(resumed2.error))
  const anchor = assertCancelAnchor(records2, { reason: 'user-cancel-resume', label: 'resume 取消' })
  assert.ok(anchor.seq > seq(records2, JOURNAL_EVENT.GATE_DECIDED), '锚点在 gate/decided 之后')
  assertEventsAfterAnchor(records2, anchor, 'resume 取消')
  const ended = runEndedPayload(records2)
  assert.equal(ended.status, 'cancelled')
  assert.equal(ended.cancelledBy, anchor.payload.cancelId)
  assert.equal(seq(records2, JOURNAL_EVENT.NODE_START, (payload) => payload.nodeId === 'end'), null)
  assert.equal(verifyJournal(records2).ok, true)
})
