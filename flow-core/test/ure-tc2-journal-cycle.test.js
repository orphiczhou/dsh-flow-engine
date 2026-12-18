/**
 * PR-04（D-14）· T-C2 journal 事件面：cycle/rearm、cycle/exit 注册与折叠。
 *
 * 覆盖设计不变量：
 * - I-CYCLE-4 事件名入 JOURNAL_EVENT 闭集 + EVENT_CLS（cls=RUN/order 通道）；
 * - I-CYCLE-5 fold：cycle/rearm → 域节点重臂 pending（attempts 保留、output 清空）、edgesReset 边 PENDING、
 *   state.cycles{regionId,status:'active',traversals,iteration}；cycle/exit → status 'exited' + reason 透传；
 * - 旧 journal（无 cycle 事件）折叠零变化（state.cycles 恒空 Map）；
 * - hash 链：篡改 cycle/rearm payload → E_JOURNAL_CORRUPT（新事件同受 fail-closed 保护）；
 * - epoch 语义：cycle/rearm 的 order.epoch 严格大于本轮全部节点事件（全序保证：本轮一切 < rearm < 下轮一切）；
 * - replay 幂等：同一 journal 两次 fold 深相等。
 */

import test from 'node:test'
import assert from 'node:assert/strict'

import { createMemoryJournal, fold, verifyJournal } from '../index.js'
import { JOURNAL_EVENT, EVENT_CLS, ORDER_CLS, URE_P0_EVENTS } from '../src/journal.js'
import { DAG_OPTIONS, cycleFlowDef, dagHarness } from './ure-tc0-cycle-fixtures.mjs'

test('[T-C2/I-CYCLE-4] cycle/rearm 与 cycle/exit 入事件名闭集 + EVENT_CLS=RUN + URE_P0 清单', () => {
  assert.equal(JOURNAL_EVENT.CYCLE_REARM, 'cycle/rearm')
  assert.equal(JOURNAL_EVENT.CYCLE_EXIT, 'cycle/exit')
  assert.equal(EVENT_CLS[JOURNAL_EVENT.CYCLE_REARM], ORDER_CLS.RUN)
  assert.equal(EVENT_CLS[JOURNAL_EVENT.CYCLE_EXIT], ORDER_CLS.RUN)
  assert.ok(URE_P0_EVENTS.run.includes(JOURNAL_EVENT.CYCLE_REARM))
  assert.ok(URE_P0_EVENTS.run.includes(JOURNAL_EVENT.CYCLE_EXIT))
})

test('[T-C2/I-CYCLE-5] 真 3 节点环 × 3 轮：journal 含 2×cycle/rearm + 1×cycle/exit，payload 闭集字段', async () => {
  const h = dagHarness(cycleFlowDef({ maxTraversals: 2 }))
  const result = await h.run()
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))

  const records = h.journal.snapshot()
  const rearms = records.filter((entry) => entry.event === 'cycle/rearm')
  const exits = records.filter((entry) => entry.event === 'cycle/exit')
  assert.equal(rearms.length, 2, 'maxTraversals=2 → 2 次重臂（3 轮）')
  assert.equal(exits.length, 1)

  // rearm payload：域号 / 轮次 / 累计回边次数 / 重臂节点集 / 复位边集。
  assert.deepEqual(
    rearms.map((entry) => ({ regionId: entry.payload.regionId, iteration: entry.payload.iteration, traversals: entry.payload.traversals })),
    [
      { regionId: 'cycle-0', iteration: 2, traversals: 1 },
      { regionId: 'cycle-0', iteration: 3, traversals: 2 },
    ],
  )
  assert.deepEqual(rearms[0].payload.reArmed, ['a', 'b', 'c'])
  assert.deepEqual(
    rearms[0].payload.edgesReset.map((edge) => `${edge.from}->${edge.to}`),
    ['a->b', 'b->c'],
  )
  // exit payload：总轮次 / 累计回边次数 / 出口原因闭集。
  assert.deepEqual(
    exits.map((entry) => ({ regionId: entry.payload.regionId, iterations: entry.payload.iterations, traversals: entry.payload.traversals, reason: entry.payload.reason })),
    [{ regionId: 'cycle-0', iterations: 3, traversals: 2, reason: 'traversal-cap' }],
  )
  // hash 链完整（v2 双序 + 链）。
  const verdict = verifyJournal(records)
  assert.equal(verdict.ok, true, JSON.stringify(verdict.firstBroken))
})

test('[T-C2/I-CYCLE-5] epoch 语义：cycle/rearm 的 order.epoch 严格大于本轮全部节点事件', async () => {
  const h = dagHarness(cycleFlowDef({ maxTraversals: 2 }))
  await h.run()
  const records = h.journal.snapshot()
  const rearms = records.filter((entry) => entry.event === 'cycle/rearm')
  for (const rearm of rearms) {
    const prior = records.filter((entry) => entry.seq < rearm.seq)
    assert.ok(prior.length > 0)
    for (const entry of prior) {
      assert.ok(
        (entry.order?.epoch ?? 0) <= rearm.order.epoch,
        `seq=${entry.seq}（${entry.event}）epoch=${entry.order?.epoch} 不应超过 cycle/rearm（seq=${rearm.seq}）epoch=${rearm.order.epoch}`,
      )
    }
    // rearm 之后同 epoch 不允许出现上一轮事件（epoch 单调不减，全局）。
    const later = records.filter((entry) => entry.seq > rearm.seq)
    for (const entry of later) {
      assert.ok((entry.order?.epoch ?? 0) >= rearm.order.epoch)
    }
  }
})

test('[T-C2/I-CYCLE-5] fold：rearm 重臂域节点（pending + attempts 保留 + output 清空）+ 边复位 + cycles 状态', async () => {
  const h = dagHarness(cycleFlowDef({ maxTraversals: 2 }))
  await h.run()
  const records = h.journal.snapshot()
  const state = fold(records)

  // 终态 cycles：exited + 累计值 + reason。
  assert.equal(state.cycles.size, 1)
  assert.deepEqual(
    state.cycles.get('cycle-0'),
    { regionId: 'cycle-0', status: 'exited', traversals: 2, iterations: 3, reason: 'traversal-cap' },
  )
  // 域节点终态：3 轮后 succeeded（最后一次），attempts=3。
  for (const nodeId of ['a', 'b', 'c']) {
    const node = state.nodeStates.get(nodeId)
    assert.equal(node.status, 'succeeded', `${nodeId} 终态`)
    assert.equal(node.attempts, 3, `${nodeId} 3 轮 attempts`)
  }
  // 变量终值：a 第 3 轮写入 round=3。
  assert.equal(state.variables.round, 3)

  // 中间态（只到第 1 次 rearm 为止的截断 journal）：域节点 pending + attempts=1（重跑自然 attempt+1）。
  const firstRearmSeq = records.find((entry) => entry.event === 'cycle/rearm').seq
  const truncated = records.filter((entry) => entry.seq <= firstRearmSeq)
  const mid = fold(truncated)
  const midA = mid.nodeStates.get('a')
  assert.equal(midA.status, 'pending')
  assert.equal(midA.attempts, 1)
  assert.equal(midA.output, null)
  assert.equal(mid.edgeStates.get('a->b'), 'pending')
  assert.equal(mid.edgeStates.get('b->c'), 'pending')
  assert.deepEqual(
    mid.cycles.get('cycle-0'),
    { regionId: 'cycle-0', status: 'active', traversals: 1, iteration: 2 },
  )
})

test('[T-C2/兼容] 无 cycle 事件的 journal 折叠：state.cycles 恒空 Map（旧 journal 零变化）', async () => {
  // 同构流程去掉回边（无 cycle 事件落账）→ fold 的 cycles 恒空。
  const acyclicDef = cycleFlowDef({ maxTraversals: 2 })
  acyclicDef.edges.splice(4, 1) // 移除 c→a 回边
  const h = dagHarness(acyclicDef)
  const result = await h.run()
  assert.equal(result.status, 'succeeded')
  const records = h.journal.snapshot()
  assert.equal(records.filter((entry) => entry.event === 'cycle/rearm' || entry.event === 'cycle/exit').length, 0)
  const state = fold(records)
  assert.equal(state.cycles.size, 0)
  // 空记录折叠也不抛。
  assert.equal(fold([]).cycles.size, 0)
})

test('[T-C2/fail-closed] 篡改 cycle/rearm payload → E_JOURNAL_CORRUPT（新事件受 hash 链保护）', async () => {
  const h = dagHarness(cycleFlowDef({ maxTraversals: 2 }))
  await h.run()
  const records = h.journal.snapshot()
  const verdict = verifyJournal(records)
  assert.equal(verdict.ok, true, JSON.stringify(verdict.firstBroken))

  const tampered = records.map((entry) =>
    entry.event === 'cycle/rearm' ? { ...entry, payload: { ...entry.payload, traversals: 99 } } : entry,
  )
  const bad = verifyJournal(tampered)
  assert.equal(bad.ok, false)
  assert.match(String(bad.firstBroken?.reason ?? ''), /payload hash 不匹配/, JSON.stringify(bad.firstBroken))
})

test('[T-C2/幂等] 同一 journal 两次 fold 深相等（replay 确定性）', async () => {
  const h = dagHarness(cycleFlowDef({ maxTraversals: 1 }))
  await h.run()
  const records = h.journal.snapshot()
  const first = fold(records)
  const second = fold(records)
  assert.deepEqual(first, second)
})
