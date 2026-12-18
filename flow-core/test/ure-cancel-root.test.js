// URE P0 · K-12 · T-U03 根级取消入口 `cancelRun(runId, { reason })`（内核侧；U-05）。
// 口径（docs/16 U-R05 / docs/16 §退出条件 3 / docs/18 §6「RunHandle 与取消」）：
//   - 不给 path → 级联到该 run 的全部在跑路径与子会话：run 级 abort → 节点级 AbortController + `executor.dispose`
//     （沿用既有取消传播）；`dag` 面账本 `cancel/requested → propagated → ack → path/ended → run/ended{cancelled}`；
//   - 多根 run 并存：按 runId 精确取消，其它 run 不受影响；取消是终态（取消后重入被拒）；
//   - 未命中（未知 / 已终态 / 挂起态）→ `not-active`，不抛错、零账本；入参非法 → `E_USAGE`（先校验后动手）。
// engineFace 隔离（docs/19 §4）：入口与代码路径两面同一；新语义（cancel/* 留痕、run/ended 取消字段）只对 `dag` 面生效。
// 与 M1 `cancel(reason, runId)` 并存（签名与语义保持不变）。
import assert from 'node:assert/strict'
import test from 'node:test'

import { FlowEngine, JOURNAL_EVENT, createMemoryJournal, validateFlowDefinition, verifyJournal } from '../index.js'
import { FakeSessionExecutor } from '../src/executors.js'
import { VirtualClock } from '../src/clock.js'
import { validateLedgerPathOrder } from '../src/journal.js'
import { AUDIT_EVENTS } from '../src/engine.js'
import { auditCommonFields } from '../src/audit-fields.js'
import {
  CANCEL_RUN_DEFAULT_REASON,
  CANCEL_RUN_OPTION_KEYS,
  CANCEL_RUN_STATUSES,
  buildCancelRunResult,
  isAllowedAfterCancelAnchor,
  normalizeCancelRunArgs,
} from '../src/cancel.js'
import { ControlledExecutor, entriesOf, flowDef, runEndedPayload, sessionNode, waitFor } from './m1-helpers.mjs'
// URE/T-U31：dag 面每条事件带通用审计字段——整份 payload 相等断言经该助手（剥离审计字段后比较业务键）。
import { assertPayloadWithAudit } from './ure-audit-helpers.mjs'

const t = (name, fn) => test(name, { timeout: 60_000 }, fn)

const byEvent = (records, event) => entriesOf(records, event)
const eventsOf = (records) => records.map((entry) => entry.event)
const sorted = (items) => [...items].sort()
/** M1 既有的取消收口记录（dag 面锚点之后同样允许出现）。 */
const M1_CANCEL_RECORD_EVENTS = new Set(['node/settled', 'node/skipped', 'run/ended', 'budget/exceeded', 'gate/cancelled'])
// 回执形状自 T-U30 起统一带 `path` / `mode`（目标路径缺省 `/` → 覆盖 run 根路径 = `run`）；本文件期望同步为超集，断言不削弱。
const NOT_ACTIVE = (runId) => ({ runId, path: '/', mode: 'run', requested: false, status: 'not-active', reason: null })
const REQUESTED = (runId, reason) => ({ runId, path: '/', mode: 'run', requested: true, status: 'requested', reason })

// ---------------------------------------------------------------- 夹具

/** start → a1 ∥ a2 → merge(join) → end（两个在跑子会话）。 */
function parallelTwoDef(id) {
  return flowDef({
    id,
    budgets: { maxNodes: 8 },
    nodes: [{ id: 'start', type: 'start' }, sessionNode('a1'), sessionNode('a2'), { id: 'merge', type: 'join' }, { id: 'end', type: 'end' }],
    edges: [
      { from: 'start', to: 'a1' },
      { from: 'start', to: 'a2' },
      { from: 'a1', to: 'merge' },
      { from: 'a2', to: 'merge' },
      { from: 'merge', to: 'end' },
    ],
  })
}

/** start → s1 → end（一个在跑子会话）。 */
function linearDef(id, nodeId = 's1') {
  return flowDef({
    id,
    budgets: { maxNodes: 4 },
    nodes: [{ id: 'start', type: 'start' }, sessionNode(nodeId), { id: 'end', type: 'end' }],
    edges: [
      { from: 'start', to: nodeId },
      { from: nodeId, to: 'end' },
    ],
  })
}

/** start → g（人工门）→ s1 → end（run 阶段即挂起）。 */
function gateFirstDef(id) {
  return flowDef({
    id,
    budgets: { maxNodes: 6 },
    nodes: [
      { id: 'start', type: 'start' },
      { id: 'g', type: 'human_gate', config: { prompt: '是否继续？', timeoutMs: 3_600_000 } },
      sessionNode('s1'),
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'g' },
      { from: 'g', to: 's1' },
      { from: 's1', to: 'end' },
    ],
  })
}

function makeEngine(clock, executor) {
  return new FlowEngine({ executors: { default: executor, session: executor }, clock })
}

/** face = 'dag'（缺省）走 dag 面编译；'flow' 走 M1 编译（run 时不传 engineFace）。 */
function makeRun(engine, def, runId, face = 'dag') {
  const compiled = face === 'dag' ? validateFlowDefinition(def, { engineFace: 'dag' }) : validateFlowDefinition(def)
  return { engine, compiled, journal: createMemoryJournal({ runId, recordVersion: 2 }), runId, face }
}

const runOptions = (run, extra = {}) =>
  run.face === 'dag' ? { runId: run.runId, journal: run.journal, engineFace: 'dag', ...extra } : { runId: run.runId, journal: run.journal, ...extra }

/** 在跑会话执行器：先报会话 id，再挂起直到被取消（abort）或显式释放。 */
function holdingExecutor() {
  return new ControlledExecutor({
    behavior: async (args) => {
      await args.ctx.onSpawned(`sess:${args.node.id}#1`)
      return { hold: true }
    },
  })
}

const pendingPort = () => ({
  available: () => true,
  request: async () => ({ kind: 'pending', ref: 'APR-PENDING' }),
  mint: () => {},
  verifyRef: ({ ref }) => ({ valid: ref === 'APR-PENDING', source: 'human', decision: 'approve' }),
})

/** 等待收口，超时即红（变异下「级联被去掉」表现为子会话悬挂——必须失败而不是挂死）。 */
function within(promise, ms, label) {
  let timer = null
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`${label}：${ms}ms 内未收口（疑似取消级联未生效 / 子会话悬挂）`)), ms)
  })
  return Promise.race([
    promise.finally(() => {
      if (timer !== null) clearTimeout(timer)
    }),
    timeout,
  ])
}

/** 收尾：释放仍挂起的受控执行，避免用例失败后遗留未决的 run。 */
function releaseHolds(executor) {
  for (const call of executor.calls) {
    if (call.mode === 'hold' && call.settledAt === null) {
      try {
        executor.release(call.nodeId, { output: { released: true } })
      } catch {
        // 已结束的调用：无需处理
      }
    }
  }
}

async function waitSpawned(run, count) {
  await waitFor(() => byEvent(run.journal.snapshot(), JOURNAL_EVENT.NODE_SPAWNED).length >= count, { timeoutMs: 10_000, label: `node/spawned ×${count}` })
}

// ---------------------------------------------------------------- U-05 正：多根并存 + 级联到子会话

t('[U-05 正] 多根 run 并存：cancelRun(A) 级联到 A 的全部在跑子会话（abort + dispose + 传播/确认留痕）→ A CANCELLED；B 不受影响 → SUCCEEDED', async () => {
  const clock = new VirtualClock(0, { autoAdvance: false })
  const executor = holdingExecutor()
  const engine = makeEngine(clock, executor)
  const runA = makeRun(engine, parallelTwoDef('ure-cancel-root-a'), 'R-U03-A')
  const runB = makeRun(engine, linearDef('ure-cancel-root-b', 'b1'), 'R-U03-B')
  const runningA = engine.run(runA.compiled, runOptions(runA))
  const runningB = engine.run(runB.compiled, runOptions(runB))
  try {
    await executor.waitForActive(3, { timeoutMs: 10_000, label: 'a1 / a2 / b1 全部在跑' })
    await waitSpawned(runA, 2)
    await waitSpawned(runB, 1)
    assert.equal(engine.runRegistry.size, 2, '两个根 run 并存登记')

    const receipt = engine.cancelRun('R-U03-A', { reason: 'user abort A' })
    assert.deepEqual(receipt, REQUESTED('R-U03-A', 'user abort A'), '回执 = 同步确认（不等待级联）')

    // 同步可见：B 的句柄未被触碰（按 runId 精确取消）。
    const handleB = engine.runRegistry.get('R-U03-B')
    assert.ok(handleB, 'B 仍在登记表')
    assert.equal(handleB.controller.signal.aborted, false, 'B 的 run 级 signal 未 abort')
    assert.equal(handleB.reason, undefined, 'B 的取消原因为空')
    assert.equal(executor.call('b1').aborted, 0, 'B 的子会话未被 abort')

    const resultA = await within(runningA, 10_000, 'A 收口')
    assert.equal(resultA.status, 'cancelled', JSON.stringify(resultA.error))

    // 子会话级联：A 的 a1 / a2 各恰一次 abort + dispose；b1 无。
    assert.deepEqual(sorted(executor.abortLog.map((item) => `${item.nodeId}#${item.attempt}`)), ['a1#1', 'a2#1'], 'abort 只落在 A 的子会话')
    assert.equal(executor.call('a1').aborted, 1, 'a1 恰一次 abort')
    assert.equal(executor.call('a2').aborted, 1, 'a2 恰一次 abort')
    assert.deepEqual(
      executor.disposeCalls
        .filter((item) => item.nodeId !== 'b1')
        .map((item) => `${item.nodeId}#${item.attempt}`)
        .sort(),
      ['a1#1', 'a2#1'],
      'dispose 只落在 A 的子会话（恰一次）',
    )
    assert.equal(executor.disposeCalls.some((item) => item.nodeId === 'b1'), false, 'B 的子会话未被 dispose')

    // A 账本：cancel/requested → cancel/propagated → cancel/ack ×2 → path/ended{cancelled} → run/ended{cancelled}
    const recordsA = runA.journal.snapshot()
    const anchors = byEvent(recordsA, JOURNAL_EVENT.CANCEL_REQUESTED)
    assert.equal(anchors.length, 1, 'cancel/requested 恰一条锚点')
    const cancelId = anchors[0].payload.cancelId
    assert.match(String(cancelId), /^c-[0-9a-f]{16}$/)
    assert.equal(anchors[0].payload.reason, 'user abort A')
    assert.equal(anchors[0].payload.mode, 'run')
    assert.equal(anchors[0].payload.targetPath, '/')

    const propagated = byEvent(recordsA, JOURNAL_EVENT.CANCEL_PROPAGATED)
    assert.equal(propagated.length, 1, '恰一条 cancel/propagated')
    const propagatedSessions = [...propagated[0].payload.targetSessionIds].sort()
    assertPayloadWithAudit(
      propagated[0].payload,
      { cancelId, mode: 'run', targetPath: '/', targetSessionIds: propagatedSessions, reason: 'user abort A' },
      'cancel/propagated',
    )
    assert.deepEqual(propagatedSessions, ['sess:a1#1', 'sess:a2#1'], '传播目标 = A 的全部在跑子会话')

    const acks = byEvent(recordsA, JOURNAL_EVENT.CANCEL_ACK)
    assert.equal(acks.length, 2, '每个在跑会话恰一条 cancel/ack')
    for (const entry of acks) {
      assert.equal(entry.payload.cancelId, cancelId)
      assert.equal(entry.payload.mode, 'run')
      assert.equal(entry.payload.attempt, 1)
      assert.equal(entry.payload.reason, 'user abort A')
      // ack 的 targetSessionIds = 该节点自己那一个在跑会话（逐节点确认，不是传播清单的全量）。
      assert.deepEqual(entry.payload.targetSessionIds, [`sess:${entry.payload.nodeId}#1`], `${entry.payload.nodeId} 的 ack 指向自己的会话`)
    }
    assert.deepEqual(
      acks.map((entry) => entry.payload.nodeId).sort(),
      ['a1', 'a2'],
      'ack 逐节点留痕',
    )

    // 在跑节点落 failed（取消码）；下游 merge / end 不得 node/start。
    for (const nodeId of ['a1', 'a2']) {
      const settled = byEvent(recordsA, JOURNAL_EVENT.NODE_SETTLED).find((entry) => entry.payload.nodeId === nodeId)
      assert.equal(settled?.payload?.status, 'failed', `${nodeId}：failed`)
      assert.equal(settled?.payload?.error?.code, 'E_RUN_CANCELLED', `${nodeId}：取消码`)
    }
    for (const nodeId of ['merge', 'end']) {
      assert.equal(
        byEvent(recordsA, JOURNAL_EVENT.NODE_START).some((entry) => entry.payload.nodeId === nodeId),
        false,
        `${nodeId}：取消后不得 node/start`,
      )
    }

    // 顺序 + 锚点之后只允许白名单 ∪ M1 取消记录。
    const order = eventsOf(recordsA)
    const first = (event) => order.indexOf(event)
    const last = (event) => order.lastIndexOf(event)
    assert.ok(first(JOURNAL_EVENT.CANCEL_REQUESTED) < first(JOURNAL_EVENT.CANCEL_PROPAGATED), 'propagated 在锚点之后')
    assert.ok(last(JOURNAL_EVENT.CANCEL_PROPAGATED) < first(JOURNAL_EVENT.CANCEL_ACK), 'ack 在传播之后')
    assert.ok(last(JOURNAL_EVENT.CANCEL_ACK) < first(JOURNAL_EVENT.PATH_ENDED), 'ack 在 path/ended 之前')
    assert.ok(last(JOURNAL_EVENT.PATH_ENDED) < last(JOURNAL_EVENT.RUN_ENDED), 'path/ended 在 run/ended 之前')
    const after = recordsA.filter((entry) => entry.seq > anchors[0].seq)
    assert.deepEqual(
      after.filter((entry) => !isAllowedAfterCancelAnchor(entry.event) && !M1_CANCEL_RECORD_EVENTS.has(entry.event)).map((entry) => `${entry.event}@${entry.seq}`),
      [],
      '锚点之后无非白名单事件',
    )

    const pathEnded = byEvent(recordsA, JOURNAL_EVENT.PATH_ENDED)
    assert.equal(pathEnded.length, 1)
    assert.equal(pathEnded[0].payload.path, '/')
    assert.equal(pathEnded[0].payload.status, 'cancelled')
    assert.equal(pathEnded[0].payload.reason, 'user abort A')
    const endedA = runEndedPayload(recordsA)
    assert.equal(endedA.status, 'cancelled')
    assert.equal(endedA.reason, 'user abort A')
    assert.equal(endedA.cancelledBy, cancelId, 'cancelledBy 指向取消锚点')
    assert.equal(recordsA.some((entry) => entry.event.startsWith('late/')), false, '取消本身不算迟到结果')
    assert.equal(verifyJournal(recordsA).ok, true, 'hash 链完整')
    assert.equal(validateLedgerPathOrder(recordsA).ok, true, '路径序合法')
    assert.deepEqual(auditCommonFields(recordsA, { events: AUDIT_EVENTS }), { ok: true, violations: [] }, '通用审计字段齐全')
    assert.equal(engine.runRegistry.has('R-U03-A'), false, 'A 收口后注销')

    // 取消是终态：重入被拒；终态后 cancelRun → not-active；M1 cancel 同样不命中。
    const lenA = recordsA.length
    await assert.rejects(engine.resume(runA.compiled, runA.runId, { journal: runA.journal }), (err) => err?.code === 'E_RUN_CANCELLED', 'resume 不得复活已 CANCELLED 的 run')
    assert.equal(runA.journal.snapshot().length, lenA, '被拒的 resume 零账本')
    assert.deepEqual(engine.cancelRun('R-U03-A', { reason: 'again' }), NOT_ACTIVE('R-U03-A'), '终态后 cancelRun → not-active')
    assert.equal(engine.cancel('again', 'R-U03-A'), false, 'M1 cancel 对已结束 run 返回 false')

    // B 继续：正常完成，账本无任何 cancel/*。
    executor.release('b1', { output: { ok: true } })
    const resultB = await within(runningB, 10_000, 'B 收口')
    assert.equal(resultB.status, 'succeeded', JSON.stringify(resultB.error))
    const recordsB = runB.journal.snapshot()
    assert.equal(recordsB.some((entry) => entry.event.startsWith('cancel/')), false, 'B 的账本无 cancel/*')
    assert.equal(recordsB.some((entry) => entry.event.startsWith('late/')), false, 'B 的账本无 late/*')
    assert.equal(verifyJournal(recordsB).ok, true)
    assert.equal(engine.runRegistry.size, 0, '全部收口后登记表为空')
  } finally {
    releaseHolds(executor)
    await Promise.allSettled([runningA, runningB])
  }
})

// ---------------------------------------------------------------- U-05：重复取消幂等

t('[U-05] 重复取消幂等：二次 cancelRun 仍命中但首个原因保留；锚点恰一条；每个在跑会话恰一次 abort / dispose；与 M1 cancel 并存', async () => {
  const clock = new VirtualClock(0, { autoAdvance: false })
  const executor = holdingExecutor()
  const engine = makeEngine(clock, executor)
  const run = makeRun(engine, linearDef('ure-cancel-root-idem'), 'R-U03-IDEM')
  const running = engine.run(run.compiled, runOptions(run))
  try {
    await waitSpawned(run, 1)
    const first = engine.cancelRun(run.runId, { reason: 'first-reason' })
    assert.deepEqual(first, REQUESTED(run.runId, 'first-reason'))
    // 级联尚未收口（run 仍在途）：重复调用命中同一句柄，原因不被覆盖。
    const second = engine.cancelRun(run.runId, { reason: 'second-reason' })
    assert.deepEqual(second, REQUESTED(run.runId, 'first-reason'), '首个原因保留')
    const third = engine.cancelRun(run.runId)
    assert.deepEqual(third, REQUESTED(run.runId, 'first-reason'), '缺省 reason 同样不覆盖')
    assert.equal(engine.cancel('m1-reason', run.runId), true, 'M1 cancel 命中同一 run')

    const result = await within(running, 10_000, 'run 收口')
    assert.equal(result.status, 'cancelled', JSON.stringify(result.error))
    assert.equal(executor.call('s1').aborted, 1, 's1 恰一次 abort')
    assert.equal(executor.abortLog.length, 1)
    assert.deepEqual(
      executor.disposeCalls.map((item) => `${item.nodeId}#${item.attempt}`),
      ['s1#1'],
      'dispose 恰一次',
    )
    const records = run.journal.snapshot()
    const anchors = byEvent(records, JOURNAL_EVENT.CANCEL_REQUESTED)
    assert.equal(anchors.length, 1, '锚点恰一条')
    assert.equal(anchors[0].payload.reason, 'first-reason')
    assert.equal(byEvent(records, JOURNAL_EVENT.CANCEL_PROPAGATED).length, 1)
    assert.equal(byEvent(records, JOURNAL_EVENT.CANCEL_ACK).length, 1)
    const ended = runEndedPayload(records)
    assert.equal(ended.reason, 'first-reason', 'run/ended.reason = 首次取消原因')
    assert.equal(ended.cancelledBy, anchors[0].payload.cancelId)
    assert.equal(verifyJournal(records).ok, true)
    assert.equal(validateLedgerPathOrder(records).ok, true)
  } finally {
    releaseHolds(executor)
    await Promise.allSettled([running])
  }
})

// ---------------------------------------------------------------- U-05 负：未命中

t('[U-05 负] 未知 / 已终态 / 挂起态的 runId → not-active（不抛错、零账本）；挂起态的门禁不被本入口取消（归 T-U13 / T-U30）', async () => {
  const clock = new VirtualClock(0, { autoAdvance: false })
  const engine = makeEngine(clock, new FakeSessionExecutor())

  // 未知 runId
  assert.deepEqual(engine.cancelRun('R-U03-UNKNOWN'), NOT_ACTIVE('R-U03-UNKNOWN'))
  assert.deepEqual(engine.cancelRun('R-U03-UNKNOWN', { reason: 'x' }), NOT_ACTIVE('R-U03-UNKNOWN'), '带 reason 同样 not-active')
  assert.equal(engine.runRegistry.size, 0)

  // 已终态
  const done = makeRun(engine, linearDef('ure-cancel-root-done'), 'R-U03-DONE')
  const doneResult = await engine.run(done.compiled, runOptions(done))
  assert.equal(doneResult.status, 'succeeded', JSON.stringify(doneResult.error))
  const lenDone = done.journal.snapshot().length
  assert.deepEqual(engine.cancelRun('R-U03-DONE', { reason: 'late' }), NOT_ACTIVE('R-U03-DONE'))
  assert.equal(done.journal.snapshot().length, lenDone, '已终态：零账本')
  assert.equal(engine.cancel('late', 'R-U03-DONE'), false, 'M1 cancel 语义一致（不命中 → false）')

  // 挂起态（人工门等待中）：引擎内无活跃句柄——不取消、不留痕；门禁仍在等待表。
  const waiting = makeRun(engine, gateFirstDef('ure-cancel-root-waiting'), 'R-U03-WAIT')
  const suspended = await engine.run(waiting.compiled, runOptions(waiting, { approvalPort: pendingPort() }))
  assert.equal(suspended.status, 'suspended', JSON.stringify(suspended.error))
  const lenWait = waiting.journal.snapshot().length
  assert.deepEqual(engine.cancelRun('R-U03-WAIT', { reason: 'stop waiting' }), NOT_ACTIVE('R-U03-WAIT'))
  const records = waiting.journal.snapshot()
  assert.equal(records.length, lenWait, '挂起态：零账本')
  assert.equal(records.some((entry) => entry.event.startsWith('cancel/')), false, '无 cancel/*')
  assert.equal(byEvent(records, JOURNAL_EVENT.GATE_WAITING).length, 1, '门禁仍在等待（等待中的门禁请求由中心结算 cancelled）')
  assert.equal(byEvent(records, JOURNAL_EVENT.RUN_ENDED).length, 0, '挂起态 run 未收口')
})

// ---------------------------------------------------------------- U-05 负：入参

t('[U-05 负] 入参校验先于动手（零副作用）：非法 runId / options / path / reason → E_USAGE，目标 run 不受影响并正常完成', async () => {
  const clock = new VirtualClock(0, { autoAdvance: false })
  const executor = holdingExecutor()
  const engine = makeEngine(clock, executor)
  const run = makeRun(engine, linearDef('ure-cancel-root-args'), 'R-U03-ARGS')
  const running = engine.run(run.compiled, runOptions(run))
  try {
    await waitSpawned(run, 1)
    const runId = run.runId
    const handle = engine.runRegistry.get(runId)
    const lenBefore = run.journal.snapshot().length
    const cases = [
      ['空 runId', () => engine.cancelRun(''), /runId/],
      ['纯空白 runId', () => engine.cancelRun('   '), /runId/],
      ['undefined runId', () => engine.cancelRun(undefined), /runId/],
      ['数字 runId', () => engine.cancelRun(42), /runId/],
      ['数组 runId', () => engine.cancelRun([runId]), /runId/],
      ['null options', () => engine.cancelRun(runId, null), /options/],
      ['字符串 options', () => engine.cancelRun(runId, 'x'), /options/],
      ['数组 options', () => engine.cancelRun(runId, []), /options/],
      ['非法 path 形状（尾斜杠）', () => engine.cancelRun(runId, { path: '/a/' }), /path/],
      ['未知键', () => engine.cancelRun(runId, { why: 1 }), /不支持的键/],
      ['空 reason', () => engine.cancelRun(runId, { reason: '' }), /reason/],
      ['非字符串 reason', () => engine.cancelRun(runId, { reason: 7 }), /reason/],
    ]
    for (const [label, call, pattern] of cases) {
      assert.throws(call, (err) => err?.code === 'E_USAGE' && pattern.test(err.message), `${label}：应为 E_USAGE`)
    }
    assert.equal(handle.controller.signal.aborted, false, '目标 run 未被 abort')
    assert.equal(handle.reason, undefined, '目标 run 未被标记取消原因')
    assert.equal(executor.call('s1').aborted, 0, '子会话未被 abort')
    assert.equal(run.journal.snapshot().length, lenBefore, '零账本')

    executor.release('s1', { output: { ok: true } })
    const result = await within(running, 10_000, 'run 收口')
    assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
    const records = run.journal.snapshot()
    assert.equal(records.some((entry) => entry.event.startsWith('cancel/')), false)
    assert.equal(verifyJournal(records).ok, true)
  } finally {
    releaseHolds(executor)
    await Promise.allSettled([running])
  }
})

// ---------------------------------------------------------------- U-55：flow 面对照

t('[U-55] flow 面：cancelRun 同一入口可用（run CANCELLED），账本保持 M1 形状（无 cancel/*、run/ended 无 reason / cancelledBy）；M1 cancel(reason, runId) 语义不变', async () => {
  const clock = new VirtualClock(0, { autoAdvance: false })
  const executor = holdingExecutor()
  const engine = makeEngine(clock, executor)
  const flowRun = makeRun(engine, linearDef('ure-cancel-root-flow'), 'R-U03-FLOW', 'flow')
  const running = engine.run(flowRun.compiled, runOptions(flowRun))
  try {
    await waitSpawned(flowRun, 1)
    const receipt = engine.cancelRun('R-U03-FLOW', { reason: 'flow-cancel' })
    assert.deepEqual(receipt, REQUESTED('R-U03-FLOW', 'flow-cancel'), '入口与代码路径两面同一')
    const result = await within(running, 10_000, 'flow 面 run 收口')
    assert.equal(result.status, 'cancelled', JSON.stringify(result.error))
    assert.equal(executor.call('s1').aborted, 1, '子会话被 abort')
    const records = flowRun.journal.snapshot()
    assert.equal(records.some((entry) => entry.event.startsWith('cancel/')), false, 'flow 面：无 cancel/*')
    assert.equal(records.some((entry) => entry.event.startsWith('late/')), false, 'flow 面：无 late/*')
    const ended = runEndedPayload(records)
    assert.equal(ended.status, 'cancelled')
    assert.equal('reason' in ended, false, 'flow 面：run/ended 不带 reason')
    assert.equal('cancelledBy' in ended, false, 'flow 面：run/ended 不带 cancelledBy')
    assert.equal(verifyJournal(records).ok, true)
  } finally {
    releaseHolds(executor)
    await Promise.allSettled([running])
  }

  // M1 cancel(reason, runId)：签名与语义不变（命中 → true；未命中 → false）。
  const executor2 = holdingExecutor()
  const engine2 = makeEngine(new VirtualClock(0, { autoAdvance: false }), executor2)
  const flowRun2 = makeRun(engine2, linearDef('ure-cancel-root-flow2'), 'R-U03-FLOW2', 'flow')
  const running2 = engine2.run(flowRun2.compiled, runOptions(flowRun2))
  try {
    await waitSpawned(flowRun2, 1)
    assert.equal(engine2.cancel('m1-miss', 'R-NOPE'), false, 'M1 cancel：未命中 → false')
    assert.equal(engine2.cancel('m1-cancel', 'R-U03-FLOW2'), true, 'M1 cancel：命中 → true')
    const result2 = await within(running2, 10_000, 'M1 cancel 收口')
    assert.equal(result2.status, 'cancelled', JSON.stringify(result2.error))
    const ended2 = runEndedPayload(flowRun2.journal.snapshot())
    assert.equal('cancelledBy' in ended2, false)
  } finally {
    releaseHolds(executor2)
    await Promise.allSettled([running2])
  }
})

// ---------------------------------------------------------------- 纯函数

t('[纯函数] normalizeCancelRunArgs / buildCancelRunResult：缺省原因与 M1 一致、未知键即拒、path 归一（T-U30 起接受）、闭集常量', () => {
  assert.equal(CANCEL_RUN_DEFAULT_REASON, 'cancelled by caller', '缺省原因 = M1 cancel() 缺省')
  assert.deepEqual([...CANCEL_RUN_OPTION_KEYS], ['reason', 'path'])
  assert.deepEqual([...CANCEL_RUN_STATUSES], ['requested', 'not-active'])

  assert.deepEqual(normalizeCancelRunArgs('R-1', undefined), { runId: 'R-1', reason: 'cancelled by caller', path: '/' }, '未给 path → 根路径')
  assert.deepEqual(normalizeCancelRunArgs('R-1', {}), { runId: 'R-1', reason: 'cancelled by caller', path: '/' })
  assert.deepEqual(normalizeCancelRunArgs('R-1', { reason: 'x' }), { runId: 'R-1', reason: 'x', path: '/' })
  assert.deepEqual(normalizeCancelRunArgs('R-1', { path: '/a/b', reason: 'x' }), { runId: 'R-1', reason: 'x', path: '/a/b' }, '给出 path → 原样采用')
  assert.deepEqual(normalizeCancelRunArgs(' R-1 ', undefined), { runId: ' R-1 ', reason: 'cancelled by caller', path: '/' }, 'runId 原样保留（不 trim 改写）')

  for (const bad of ['', '  ', undefined, null, 0, 1, {}, [], { length: 2 }]) {
    assert.throws(() => normalizeCancelRunArgs(bad, {}), (err) => err?.code === 'E_USAGE', `runId=${String(bad)} 应拒`)
  }
  for (const bad of [null, 'x', 7, [], () => {}]) {
    assert.throws(() => normalizeCancelRunArgs('R-1', bad), (err) => err?.code === 'E_USAGE', `options=${String(bad)} 应拒`)
  }
  for (const bad of ['', 'a', 'a/b', '/a/', '//a', '/a//b', '/./a', '/a/../b', 7, null, {}, []]) {
    assert.throws(() => normalizeCancelRunArgs('R-1', { path: bad }), (err) => err?.code === 'E_USAGE' && /path/.test(err.message), `path=${String(bad)} 应拒（不静默纠正）`)
  }
  assert.throws(() => normalizeCancelRunArgs('R-1', { why: 1, who: 2 }), (err) => err?.code === 'E_USAGE' && /why, who/.test(err.message))
  for (const bad of ['', ' ', 0, 7, null, {}, []]) {
    assert.throws(() => normalizeCancelRunArgs('R-1', { reason: bad }), (err) => err?.code === 'E_USAGE', `reason=${String(bad)} 应拒`)
  }

  assert.deepEqual(buildCancelRunResult('R-1', null, false), NOT_ACTIVE('R-1'), '未给目标 → 缺省根路径 / run')
  assert.deepEqual(buildCancelRunResult('R-1', { reason: 'first' }, true), REQUESTED('R-1', 'first'))
  assert.deepEqual(buildCancelRunResult('R-1', { reason: undefined }, true), REQUESTED('R-1', null), '句柄无原因 → null')
  assert.deepEqual(buildCancelRunResult('R-1', undefined, false), NOT_ACTIVE('R-1'))
  assert.deepEqual(buildCancelRunResult('R-1', null, false, { mode: 'path', path: '/a' }), { runId: 'R-1', path: '/a', mode: 'path', requested: false, status: 'not-active', reason: null }, '子路径目标 → mode=path、回执带请求路径')
})
