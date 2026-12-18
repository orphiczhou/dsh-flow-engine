/**
 * ure-tc6-cycle-audit-fields · PR-04a 返工第 2 轮：cycle 事件审计口径与崩溃收口窗口
 *
 * 真源：tmp/pr-04-cycle/CYCLE-DESIGN-DRAFT.md §2.3/§2.4/§3.3/§3.6 + tmp/pr-04-kernel/REVIEW.md P2-②/③/⑦。
 * 覆盖（复核 P2 余项的内核侧补测，与 ure-tc5 帧隔离用例互补、不重复）：
 * - [P2-②] edge/selected 的 traversal 口径：回边带（1-based，selected:true=即将开启的第 k 次、
 *   selected:false=被拒的第 k 次）；非回边（前向/边界）不带该键（M1 事件形状零变化）——
 *   engine.js L5165-5179 / L5389-5401。返工第 2 轮定案：原「回边终收口 region-exited」分支在
 *   预封设计（initialEdgeStates 回边种子=taken，scheduler.js L469-477）下恒不可达，已删
 *   （engine.js L5421 注释登记）；判定源被跳过时回边零事件，审计真值由 cycle/exit 承载——
 *   行为由本文件 [P2-②/回边预封口径] 用例锁定。
 * - [P2-③] cycle/rearm 与 cycle/exit 的 attempt 统一口径 = 1（与 T-U31 计划级事件族 plan/opened、
 *   plan/closed 归一；草案 §2.3 表的 attempt:0 未采纳——口径已在 engine.js L5305/L5345 注释与
 *   IMPL-REPORT 登记，本用例锁行为）。
 * - [P2-⑦] 崩溃截断在域协议事件之间（engine 钩子面只有 afterNodeSettled，事件间窗口用
 *   journal 截断通道构造——与 ure-tc5 crash 用例同法）：
 *   W1 = 回边 traversal-cap 拒绝已落账、cycle/exit 未落账 → resume 收口只补一条 exit；
 *   W2 = 回边 loop 选中已落账、cycle/rearm 未落账 → resume 靠 drain 补写 rearm（engine.js
 *   L5500 注释路径），语义载荷与完整参照逐字段等值。
 *
 * 命名 ure-tc6-*（Lead 返工单允许新增；不改既有测试文件）。
 */

import test from 'node:test'
import assert from 'node:assert/strict'

import { createMemoryJournal, verifyJournal } from '../index.js'
import { flowDef, sessionNode } from './helpers.mjs'
import { cycleExecutor, dagHarness } from './ure-tc0-cycle-fixtures.mjs'

// ===================== 共享拓扑：纯根环（无子计划、无 gate），maxT=2 =====================

function auditFlowDef(id, options = {}) {
  return flowDef({
    id,
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('a', { outputs: { out: '@result' } }),
      sessionNode('c', { outputs: { out: '@result' } }),
      { id: 'end', type: 'end', title: 'end', config: { value: { literal: 'done' } } },
    ],
    edges: [
      { from: 'start', to: 'a' },
      { from: 'a', to: 'c' },
      { from: 'c', to: 'end' },
      { from: 'c', to: 'a', back: true, maxTraversals: options.maxTraversals ?? 2 },
    ],
  })
}

/** cycle 事件语义投影（全帧——本文件只用单帧拓扑）。 */
function cycleSemantic(journal) {
  return journal
    .snapshot()
    .filter((entry) => entry.event === 'cycle/rearm' || entry.event === 'cycle/exit')
    .map((entry) => {
      const { regionId, reason, iteration, iterations, traversals, reArmed, edgesReset } = entry.payload
      return {
        event: entry.event,
        payload:
          entry.event === 'cycle/rearm'
            ? { regionId, iteration, traversals, reArmed, edgesReset }
            : { regionId, iterations, traversals, reason },
      }
    })
}

async function fullRun(runId, id) {
  const h = dagHarness(auditFlowDef(id), { runId, executor: cycleExecutor() })
  const result = await h.run()
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  return { h, result }
}

// ===================== P2-②：edge/selected traversal 口径 =====================

test('[P2-②] 回边 edge/selected 带 1-based traversal；前向/边界边不带该键', async () => {
  const { h } = await fullRun('tc6-traversal', 'pr04-tc6-t')
  const records = h.journal.snapshot()
  // 回边 c→a：两条 loop 选中（traversal 1、2）+ 一条 traversal-cap 拒绝（traversal 3=被拒的第 3 次）。
  const back = records
    .filter((entry) => entry.event === 'edge/selected' && entry.payload.from === 'c' && entry.payload.to === 'a')
    .map((entry) => ({
      selected: entry.payload.selected,
      reason: entry.payload.reason,
      traversal: entry.payload.traversal,
    }))
  assert.deepEqual(back, [
    { selected: true, reason: 'loop', traversal: 1 },
    { selected: true, reason: 'loop', traversal: 2 },
    { selected: false, reason: 'traversal-cap', traversal: 3 },
  ])
  // 非回边（start→a、a→c、c→end 边界）事件对象里不得出现 traversal 键（M1 形状零变化——键缺失而非 undefined）。
  for (const entry of records.filter((e) => e.event === 'edge/selected')) {
    if (entry.payload.from === 'c' && entry.payload.to === 'a') continue
    assert.ok(!('traversal' in entry.payload), `${entry.payload.from}->${entry.payload.to} 不应带 traversal 键`)
  }
  // 边界出口边：selected=true + reason='region-exit'（正常成功轮出口）。
  const boundary = records.filter(
    (entry) => entry.event === 'edge/selected' && entry.payload.from === 'c' && entry.payload.to === 'end',
  )
  assert.equal(boundary.length, 1)
  assert.deepEqual(
    { selected: boundary[0].payload.selected, reason: boundary[0].payload.reason },
    { selected: true, reason: 'region-exit' },
  )
})

test('[P2-②/回边预封口径] 判定源被跳过 → 回边零事件；读面 selected=true 为预封事实，审计真值由 cycle/exit 承载', async () => {
  // 返工第 2 轮定案（原「region-exited 终收口事件」用例改写——该分支在预封设计下恒不可达，
  // engine.js L5421 注释登记，勿再造预期）：initialEdgeStates 把回边种子置 TAKEN（D-14 轮次
  // 就绪语义），判定源 c 被跳过时回边永不被求值 → journal 无一条 c→a edge/selected；
  // 出口审计 = cycle/exit{reason:'skipped', iterations:0, traversals:0}（事件形状由 ure-tc5
  // [P2-①/skipped] 锁定，本用例只补**读面/fold 一致性口径**，拓扑复用）。
  const h = dagHarness(
    flowDef({
      id: 'pr04-tc6-pre',
      variables: { go: 'no' },
      defaults: { onNoMatch: 'succeed' },
      nodes: [
        { id: 'start', type: 'start', title: 'start' },
        sessionNode('a', { outputs: { out: '@result' } }),
        sessionNode('b', { outputs: { out: '@result' } }),
        sessionNode('c', { outputs: { out: '@result' } }),
        { id: 'end', type: 'end', title: 'end', config: { value: { literal: 'done' } } },
      ],
      edges: [
        { from: 'start', to: 'a' },
        { from: 'a', to: 'b' },
        { from: 'b', to: 'c', when: { eq: ['@vars.go', 'yes'] } },
        { from: 'c', to: 'end' },
        { from: 'c', to: 'a', back: true, maxTraversals: 2 },
      ],
    }),
    { runId: 'tc6-preseal', executor: cycleExecutor() },
  )
  const result = await h.run()
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  const records = h.journal.snapshot()
  // ① 回边零事件（无任何 reason 的 c→a edge/selected；也即不存在 region-exited 伪事件）。
  assert.deepEqual(
    records.filter((entry) => entry.event === 'edge/selected' && entry.payload.from === 'c' && entry.payload.to === 'a'),
    [],
    '预封设计下判定源跳过 = 回边不落任何 edge/selected',
  )
  // ② cycle/exit 承载审计真值（reason 口径与 tc5 一致，此处锁读面投影同源）。
  assert.deepEqual(result.cycles, [
    // iteration=1：出口轮的轮号（第 1 轮直接出口；traversals=0=回边从未走过——与 tc5 exit 事件 iterations:1/traversals:0 同源）。
    { regionId: 'cycle-0', entryId: 'a', backEdge: { from: 'c', to: 'a', maxTraversals: 2 }, traversals: 0, iteration: 1, status: 'exited', reason: 'skipped' },
  ])
  // ③ 读面 edges：c→a selected=true = 预封事实（D-14 轮次就绪语义，非「实际走过」）——
  //    已在 IMPL-REPORT 口径节登记；如需改为 false 需 CR（影响 entry 就绪判定本身）。
  const backRow = result.edges.find((edge) => edge.from === 'c' && edge.to === 'a')
  assert.equal(backRow.selected, true)
  // ④ fold==live：账本重放（无 c→a 事件 + 同 initialEdgeStates 再预封）边表终态与活跑一致，
  //    不产生也不丢失回边事件（事件=事实 纪律）。
  const { ok } = verifyJournal(records)
  assert.equal(ok, true)
})

// ===================== P2-③：attempt 统一口径 = 1 =====================

test('[P2-③] cycle/rearm 与 cycle/exit 全部 attempt=1（与 plan 级事件族归一，草案 attempt:0 未采纳）', async () => {
  const { h } = await fullRun('tc6-attempt', 'pr04-tc6-a')
  const cycleEvents = h.journal
    .snapshot()
    .filter((entry) => entry.event === 'cycle/rearm' || entry.event === 'cycle/exit')
  assert.equal(cycleEvents.length, 3, '2 rearm + 1 exit')
  for (const entry of cycleEvents) {
    assert.equal(entry.payload.attempt, 1, `${entry.event} attempt 统一为 1（_withAuditFields 缺省）`)
  }
})

// ===================== P2-⑦：崩溃截断在域协议事件之间的两个窗口 =====================

test('[P2-⑦/W1] traversal-cap 拒绝已落账、cycle/exit 未落账 → resume 只补一条 exit 并正常收口', async () => {
  const { h: ref, result: refResult } = await fullRun('tc6-w1-ref', 'pr04-tc6-w1r')
  const reference = cycleSemantic(ref.journal)

  const { h } = await fullRun('tc6-w1-full', 'pr04-tc6-w1')
  const records = h.journal.snapshot()
  // 截断点 = 回边 traversal-cap 拒绝事件（含）；其后 cycle/exit 与边界边事件全部滤除。
  const capIdx = records.findLastIndex(
    (entry) =>
      entry.event === 'edge/selected' &&
      entry.payload.from === 'c' &&
      entry.payload.to === 'a' &&
      entry.payload.reason === 'traversal-cap',
  )
  assert.ok(capIdx >= 0)
  const truncated = records.slice(0, capIdx + 1)
  assert.equal(truncated.filter((entry) => entry.event === 'cycle/exit').length, 0)
  assert.equal(truncated.filter((entry) => entry.event === 'cycle/rearm').length, 2)

  const resumedJournal = createMemoryJournal({
    runId: 'tc6-w1-full',
    recordVersion: 2,
    now: () => h.clock.now(),
    records: truncated,
  })
  const result = await h.engine.resume(h.pack, 'tc6-w1-full', {
    journal: resumedJournal,
    engineFace: 'dag',
  })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  const after = resumedJournal.snapshot()
  assert.equal(
    cycleSemantic(resumedJournal).length,
    3,
    'rearm×2 + exit×1（只补一条，无重复域事件）',
  )
  assert.deepEqual(cycleSemantic(resumedJournal), reference, '域事件语义载荷与完整参照逐字段等值')
  // 回边不重演：c→a 仍恰 3 条（2 选中 + 1 拒绝），无新增。
  assert.equal(
    after.filter((e) => e.event === 'edge/selected' && e.payload.from === 'c' && e.payload.to === 'a').length,
    3,
  )
  assert.deepEqual(result.cycles, refResult.cycles, '读面 cycles 与完整参照逐字段等值')
  const verdict = verifyJournal(after)
  assert.equal(verdict.ok, true, JSON.stringify(verdict.firstBroken))
})

test('[P2-⑦/W2] 回边 loop 选中已落账、cycle/rearm 未落账 → resume 靠 drain 补写 rearm，续跑与参照逐字段等值', async () => {
  const { h: ref, result: refResult } = await fullRun('tc6-w2-ref', 'pr04-tc6-w2r')
  const reference = cycleSemantic(ref.journal)

  const { h } = await fullRun('tc6-w2-full', 'pr04-tc6-w2')
  const records = h.journal.snapshot()
  // 截断点 = 第 1 条回边 loop 选中事件（含）；其后 cycle/rearm#1 与全部第 2 轮事件滤除。
  const loop1Idx = records.findIndex(
    (entry) =>
      entry.event === 'edge/selected' &&
      entry.payload.from === 'c' &&
      entry.payload.to === 'a' &&
      entry.payload.reason === 'loop',
  )
  assert.ok(loop1Idx >= 0)
  const truncated = records.slice(0, loop1Idx + 1)
  assert.equal(truncated.filter((entry) => entry.event === 'cycle/rearm').length, 0)
  assert.equal(truncated.filter((entry) => entry.event === 'cycle/exit').length, 0)

  const resumedJournal = createMemoryJournal({
    runId: 'tc6-w2-full',
    recordVersion: 2,
    now: () => h.clock.now(),
    records: truncated,
  })
  const result = await h.engine.resume(h.pack, 'tc6-w2-full', {
    journal: resumedJournal,
    engineFace: 'dag',
  })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  const after = cycleSemantic(resumedJournal)
  assert.equal(
    after.filter((item) => item.event === 'cycle/rearm').length,
    2,
    'rearm 补写后共 2 条（无重复）',
  )
  assert.deepEqual(after, reference, '续跑域事件语义与完整参照逐字段等值')
  assert.equal(result.cycles[0].traversals, 2, '读面 traversals 与声明 maxTraversals 一致')
  assert.deepEqual(result.cycles, refResult.cycles, '读面 cycles 与完整参照逐字段等值')
  const verdict = verifyJournal(resumedJournal.snapshot())
  assert.equal(verdict.ok, true, JSON.stringify(verdict.firstBroken))
})
