/**
 * PR-04（D-14）· T-C3 引擎执行面：有环 DAG 回边 + 条件门限。
 *
 * 覆盖设计不变量（CYCLE-DESIGN-DRAFT §T-C3 / I-CYCLE-1..8）：
 * - I-CYCLE-1/2：真 3 节点环 × 3 轮（maxTraversals=2）；跨轮重臂（attempts 保留累加、输出清空）；
 * - D6 判定顺序：门限（traversal-cap）先于 when 条件（condition）；when 异常沿用既有条件软失败（expr/error）；
 * - I-CYCLE-3 边界延迟：域边界边迭代期间挂起（条件为真也不提前选中），出口轮才用源节点终态求值；
 * - I-CYCLE-6 varWrites 终值：每轮写变量，终值 = 最后一轮；
 * - 取消：迭代中途 abort → CANCELLED（不重臂不出口）；预算帽：maxWallClockMs 运行期耗尽 → E_GATE_BUDGET_DURATION
 *   （maxNodeExecutions 因 T-C1 静态上界对 cycle 结构性不可达，运行期轴用墙钟）；
 * - D5：迭代轮次不计入 maxRetriesTotal（独立轴）；
 * - gate 环内挂起 → resume 裁决 → 下一轮再次挂起（每轮新 gateId）→ 最终 SUCCEEDED；
 * - 「回边已选中未重臂」崩溃窗口：journal 截断于 edge/selected(selected=true) 之后、cycle/rearm 之前 →
 *   resume 重建域相位并补完 rearm（载荷与未截断 run 逐字段一致）；
 * - D8 子计划内环（同码路径 declared subplan）；
 * - D1 flow 面拒绝（引擎级：手工 pack + 裸 DSL 两条入口，零副作用）；
 * - D7 域内写集两两不相交（concurrency>1 时编译期 CONCURRENCY_WRITE_CONFLICT）；
 * - E_EDGE_NO_MATCH 只对已求值出边统计（存在挂起边界边时不触发）；
 * - 无环流程 dag 面与 flow 面行为对照（节点状态/调用序列一致）。
 */

import test from 'node:test'
import assert from 'node:assert/strict'

import {
  FakeSessionExecutor,
  FlowEngine,
  VirtualClock,
  createMemoryJournal,
  validateFlowDefinition,
} from '../index.js'
import { flowDef, sessionNode } from './helpers.mjs'
import { DAG_OPTIONS, cycleFlowDef, cycleExecutor, dagHarness, cycleEventsOf, violationOf } from './ure-tc0-cycle-fixtures.mjs'

/** 3 节点环执行调用序列（按轮分组）。 */
function callRounds(executor, nodeIds = ['a', 'b', 'c']) {
  return executor
    .calls()
    .filter((call) => nodeIds.includes(call.nodeId))
    .map((call) => call.nodeId)
    .join(',')
}

// ===================== I-CYCLE-1/2：真 3 节点环 × 3 轮 =====================

test('[T-C3/I-CYCLE-1] 3 节点环 maxTraversals=2 → 3 轮串行执行 + 终态 SUCCEEDED', async () => {
  const h = dagHarness(cycleFlowDef({ maxTraversals: 2 }), { runId: 'tc3-ring3' })
  const result = await h.run()
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  // 3 轮 × (a,b,c)——每轮按 epoch 隔离串行推进，无跨轮交错。
  assert.equal(callRounds(h.executor), 'a,b,c,a,b,c,a,b,c')
  assert.deepEqual(
    ['a', 'b', 'c'].map((id) => result.nodes[id].attempts),
    [3, 3, 3],
    '每节点 3 轮 attempts',
  )
  // I-CYCLE-6：varWrites 终值 = 最后一轮 a 的写入。
  assert.equal(result.variables.round, 3)
  // 运行无错误（E_EDGE_NO_MATCH 不误触：出口轮 c 的已求值出边唯一未选中，但边界边挂起）。
  assert.equal(result.error, null)
})

test('[T-C3/I-CYCLE-2] 重臂语义：跨轮 attempts 保留 + 输出清空重跑 + 轮内事件序完整', async () => {
  const h = dagHarness(cycleFlowDef({ maxTraversals: 1 }), { runId: 'tc3-rearm' })
  const result = await h.run()
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.deepEqual(
    ['a', 'b', 'c'].map((id) => result.nodes[id].attempts),
    [2, 2, 2],
  )
  // 每轮 a→b→c 边序完整（fold 中间态已由 T-C2 覆盖；此处断言 journal 每轮三轮 node/settled）。
  const settled = h.journal
    .snapshot()
    .filter((entry) => entry.event === 'node/settled' && ['a', 'b', 'c'].includes(entry.payload.nodeId))
  assert.equal(settled.length, 6, '2 轮 × 3 节点')
})

// ===================== D6：门限/条件判定顺序 =====================

test('[T-C3/D6] 门限先于条件：门限已到且 when 同时为 false → reason=traversal-cap（不求值 when）', async () => {
  // maxT=2：第 3 轮入口 traversals=2 ≥ 2（门限已到）且 backWhen {lt: round,3} 此时也为 false。
  // 注意 when 语法 = 表达式对象（单算子键 + 参数数组；字符串模板会被当作插值文本——非比较）。
  const h = dagHarness(cycleFlowDef({ maxTraversals: 2, backWhen: { lt: ['@vars.round', 3] } }), { runId: 'tc3-d6-cap' })
  const result = await h.run()
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  const exits = cycleEventsOf(h.journal, 'cycle/exit')
  assert.equal(exits.length, 1)
  assert.equal(exits[0].reason, 'traversal-cap', '门限判定先于条件（D6 顺序）')
  assert.equal(exits[0].iterations, 3)
  // 出口轮的门限路径不应产生 expr 求值留痕以外的事件差异——但不得以 condition 收口。
  const rearms = cycleEventsOf(h.journal, 'cycle/rearm')
  assert.equal(rearms.length, 2)
})

test('[T-C3/D6] 条件出口：门限未到（maxT=5）而 when 为 false → reason=condition', async () => {
  const h = dagHarness(cycleFlowDef({ maxTraversals: 5, backWhen: { lt: ['@vars.round', 3] } }), { runId: 'tc3-d6-cond' })
  const result = await h.run()
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  const exits = cycleEventsOf(h.journal, 'cycle/exit')
  assert.deepEqual(
    exits.map((payload) => ({ reason: payload.reason, iterations: payload.iterations, traversals: payload.traversals })),
    [{ reason: 'condition', iterations: 3, traversals: 2 }],
  )
  assert.equal(result.nodes.a.attempts, 3)
})

test('[T-C3/D6] when 求值异常 → 既有条件软失败路径（expr/error 留痕 + 视为未选中 + condition 收口）', async () => {
  // backWhen 用 in 算子把数字当容器（运行期 E_EXPR_INVALID）：模板深路径缺失只解析为 undefined（不抛），
  // 真正的运行期表达式错误走既有 expr/error 软失败留痕。
  const h = dagHarness(cycleFlowDef({ maxTraversals: 5, backWhen: { in: ['@vars.round', '@vars.round'] } }), { runId: 'tc3-d6-expr' })
  const result = await h.run()
  // 软失败（expr/error 计入 softFailures）→ COMPLETED_WITH_ERRORS（M1 既有口径，非 run 失败）。
  assert.equal(result.status, 'completed_with_errors', JSON.stringify(result.error))
  const exprErrors = h.journal.snapshot().filter((entry) => entry.event === 'expr/error')
  assert.ok(exprErrors.length >= 1, 'when 求值异常走既有 expr/error 软失败留痕')
  assert.equal(exprErrors[0].payload.edge.to, 'a', '异常留痕指向回边 c->a')
  const exits = cycleEventsOf(h.journal, 'cycle/exit')
  assert.equal(exits[0].reason, 'condition')
  assert.equal(result.nodes.a.attempts, 1, '第 1 轮后即因软失败未选中而出口')
})

// ===================== I-CYCLE-3：边界延迟（出口轮求值） =====================

test('[T-C3/I-CYCLE-3] 边界边迭代期间挂起：when 为真也不提前选中，出口轮才求值且只执行一次 end', async () => {
  // boundaryWhen 恒真（{gte: round,1} 自第 1 轮起成立）：若中途求值并选中，end 将提前执行/多次执行。
  const h = dagHarness(
    cycleFlowDef({ maxTraversals: 5, backWhen: { lt: ['@vars.round', 3] }, boundaryWhen: { gte: ['@vars.round', 1] } }),
    { runId: 'tc3-boundary-hold' },
  )
  const result = await h.run()
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  // 3 轮完整执行（若边界边中途选中，c 将在第 1 轮即拥有 taken 出边 → 提前出口 → a 只跑 1 次）。
  assert.equal(result.nodes.a.attempts, 3)
  assert.equal(result.nodes.end.status, 'succeeded')
  // end 只执行一次，且其 node/start 晚于 cycle/exit（出口轮才放行边界）。
  const records = h.journal.snapshot()
  const exitSeq = records.find((entry) => entry.event === 'cycle/exit').seq
  const endStarted = records.filter(
    (entry) => entry.event === 'node/start' && entry.payload.nodeId === 'end',
  )
  assert.equal(endStarted.length, 1, 'end 恰好执行一次')
  assert.ok(endStarted[0].seq > exitSeq, 'end 在 cycle/exit 之后才启动（边界延迟）')
  // 出口轮边界求值用源节点（c）第 3 轮终态：round=3 → 条件成立 → taken。
  const boundarySelected = records.find(
    (entry) => entry.event === 'edge/selected' && entry.payload.from === 'c' && entry.payload.to === 'end',
  )
  assert.ok(boundarySelected, '出口轮落账边界边求值')
  assert.equal(boundarySelected.payload.selected, true)
})

// ===================== 取消 / 预算 / D5 独立轴 =====================

test('[T-C3/取消] 迭代中途外部 abort → CANCELLED：不重臂、不出口、不再推进下轮', async () => {
  const controller = new AbortController()
  const h = dagHarness(cycleFlowDef({ maxTraversals: 5 }), { runId: 'tc3-cancel' })
  let bSettles = 0
  const result = await h.run({
    signal: controller.signal,
    hooks: {
      afterNodeSettled: (nodeId) => {
        // 第 2 轮 b 落定后取消（第 1 次 b 结算属第 1 轮）。
        if (nodeId === 'b') {
          bSettles += 1
          if (bSettles === 2) controller.abort('test-cancel')
        }
      },
    },
  })
  assert.equal(result.status, 'cancelled')
  assert.equal(result.error.code, 'E_RUN_CANCELLED')
  assert.equal(result.nodes.a.attempts, 2, '取消发生在第 2 轮中途')
  const rearms = cycleEventsOf(h.journal, 'cycle/rearm')
  assert.equal(rearms.length, 1, '只完成 1 次重臂（第 2 轮后不再重臂）')
  assert.equal(cycleEventsOf(h.journal, 'cycle/exit').length, 0, '取消优先于出口')
  // c 第 2 轮未执行（b 结算即取消，c 不再启动）。
  assert.equal(result.nodes.c.attempts, 1)
})

test('[T-C3/预算帽] maxWallClockMs 运行期预算：第 2 轮中途 E_GATE_BUDGET_DURATION（run FAILED，不重臂不出口）', async () => {
  // maxNodeExecutions 的静态上界（T-C1：最坏轮数 × 域节点 + 域外）使运行期节点预算对 cycle
  // 结构性不可达（编译期即拒）；运行期预算轴 = maxWallClockMs：VirtualClock 确定性步进，
  // 110ms 预算恰在第 2 轮中途耗尽（已 1 次重臂、a 已进入第 2 轮）→ E_GATE_BUDGET_DURATION
  // （预算失败先于域重臂/出口）。
  const h = dagHarness(
    cycleFlowDef({ maxTraversals: 3, budgets: { maxWallClockMs: 110 } }),
    { runId: 'tc3-budget' },
  )
  const result = await h.run()
  assert.equal(result.status, 'failed')
  assert.equal(result.error.code, 'E_GATE_BUDGET_DURATION')
  assert.equal(result.error.details.budget, 'maxWallClockMs')
  assert.ok(result.nodes.a.attempts >= 2, `预算在第 2 轮中途耗尽（a 已进入第 2 轮，attempts=${result.nodes.a.attempts}）`)
  assert.equal(cycleEventsOf(h.journal, 'cycle/rearm').length, 1, '只完成 1 次重臂')
  assert.equal(cycleEventsOf(h.journal, 'cycle/exit').length, 0, '预算失败先于域出口')
})

test('[T-C3/D5] 迭代轮次不计入 maxRetriesTotal：3 轮 0 重试 + 重试预算=2 → 照常 SUCCEEDED', async () => {
  const h = dagHarness(
    cycleFlowDef({ maxTraversals: 2, budgets: { maxRetriesTotal: 2 } }),
    { runId: 'tc3-d5-retries' },
  )
  const result = await h.run()
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(result.nodes.a.attempts, 3, '3 轮迭代正常完成')
  assert.equal(cycleEventsOf(h.journal, 'cycle/exit')[0].reason, 'traversal-cap')
  // 重试计数为 0（迭代不占用重试轴）。
  assert.equal(result.stats?.retries ?? 0, 0, '迭代轮次不是重试')
})

// ===================== gate 环内挂起 + resume =====================

/** human_gate 环流程：start → a → g(human_gate) → c → end，回边 c → a。 */
function gateCycleFlowDef(options = {}) {
  const nodes = [
    { id: 'start', type: 'start', title: 'start' },
    sessionNode('a', { outputs: { out: '@result' }, setVariables: { round: '@result.round' } }),
    { id: 'g', type: 'human_gate', title: 'g', config: { prompt: '批准进入 c 吗？', timeoutMs: 3_600_000 } },
    sessionNode('c', { outputs: { out: '@result' } }),
    { id: 'end', type: 'end', title: 'end', config: { value: { literal: 'done' } } },
  ]
  const edges = [
    { from: 'start', to: 'a' },
    { from: 'a', to: 'g' },
    { from: 'g', to: 'c' },
    { from: 'c', to: 'end' },
    { from: 'c', to: 'a', back: true, maxTraversals: options.maxTraversals ?? 1 },
  ]
  return flowDef({ id: 'pr04-gate-cycle', variables: { round: 0 }, nodes, edges })
}

/**
 * 假 approval 端口（形状仿 m1-gate.test.js：pending 模式挂起；mint 预铸 ref；verifyRef 校验）。
 */
function pendingApprovalPort() {
  const state = { calls: [], issued: new Map() }
  return {
    available: () => true,
    calls: state.calls,
    async request(request) {
      state.calls.push(request)
      return { kind: 'pending', ref: `PEND-${state.calls.length}` }
    },
    mint(ref, value) {
      state.issued.set(ref, value)
    },
    verifyRef({ ref, gateId }) {
      const found = state.issued.get(ref)
      if (!found) return { valid: false, reason: 'unknown approvalRef（伪造/非 approval 通道 mint）' }
      if (found.gateId !== gateId) return { valid: false, reason: 'gateId 不匹配' }
      return { valid: true, source: found.source ?? 'human', decision: found.decision ?? 'approve' }
    },
  }
}

test('[T-C3/gate] 环内 human_gate 每轮挂起 → resume 裁决 → 下轮新 gateId 再挂起 → 最终 SUCCEEDED', async () => {
  const port = pendingApprovalPort()
  const h = dagHarness(gateCycleFlowDef({ maxTraversals: 1 }), { runId: 'tc3-gate-cycle', executor: cycleExecutor() })
  const first = await h.run({ approvalPort: port })
  assert.equal(first.status, 'suspended', '第 1 轮在 gate 挂起')
  const openGates = first.gates.filter((gate) => gate.status === 'open')
  assert.equal(openGates.length, 1)
  const gateId1 = openGates[0].gateId

  // resume #1：approve → 第 1 轮完成 → 重臂 → 第 2 轮 gate 再次挂起（新 gateId）。
  port.mint('APR-G1', { gateId: gateId1, decision: 'approve', source: 'human' })
  const second = await h.resume({ approvalPort: port, gate: { gateId: gateId1, decision: 'approve', approvalRef: 'APR-G1' } })
  assert.equal(second.status, 'suspended', '第 2 轮在 gate 再次挂起')
  const open2 = second.gates.filter((gate) => gate.status === 'open')
  assert.equal(open2.length, 1)
  const gateId2 = open2[0].gateId
  assert.notEqual(gateId2, gateId1, '第 2 轮 gate 为新实例（attempt 派生 gateId）')

  // resume #2：approve → 第 2 轮完成 → 门限（maxT=1）→ traversal-cap 出口 → end。
  port.mint('APR-G2', { gateId: gateId2, decision: 'approve', source: 'human' })
  const final = await h.resume({ approvalPort: port, gate: { gateId: gateId2, decision: 'approve', approvalRef: 'APR-G2' } })
  assert.equal(final.status, 'succeeded', JSON.stringify(final.error))
  assert.equal(final.nodes.a.attempts, 2, '2 轮')
  assert.equal(final.nodes.g.attempts, 2, 'gate 节点随域重臂')
  // 两次裁决 + 一次出口（traversal-cap）。
  const decided = h.journal.snapshot().filter((entry) => entry.event === 'gate/decided')
  assert.equal(decided.length, 2)
  const exits = cycleEventsOf(h.journal, 'cycle/exit')
  assert.deepEqual(
    exits.map((payload) => ({ reason: payload.reason, iterations: payload.iterations, traversals: payload.traversals })),
    [{ reason: 'traversal-cap', iterations: 2, traversals: 1 }],
  )
})

// ===================== 崩溃窗口：回边已选中未重臂 → resume =====================

test('[T-C3/崩溃窗口] journal 截断于回边选中之后、cycle/rearm 之前 → resume 重建域相位并补完（载荷逐字段一致）', async () => {
  // 参照：完整跑一遍（maxT=2 → 3 轮）。
  const full = dagHarness(cycleFlowDef({ maxTraversals: 2 }), { runId: 'tc3-crash-full' })
  await full.run()
  /** cycle 语义投影：剥离审计字段（path/planId/attempt/actor/deadline 随 journal 长度漂移，非 cycle 不变量）。 */
  const cycleSemanticEvents = (journal) =>
    journal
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
  const fullCycleEvents = cycleSemanticEvents(full.journal)

  // 崩溃窗口：截断到第 1 轮回边 edge/selected(selected=true) 之后、首次 cycle/rearm 之前
  // （进程死亡 = run/ended 等后续记录一并不存在；abort 仅用于在注入点停止推进）。
  const h = dagHarness(cycleFlowDef({ maxTraversals: 2 }), { runId: 'tc3-crash-resume' })
  const scratch = createMemoryJournal({ runId: 'tc3-crash-resume', recordVersion: 2, now: () => h.clock.now() })
  const simJournal = scratch
  let crashed = false
  const controller = new AbortController()
  await h.engine.run(h.pack, {
    runId: 'tc3-crash-resume',
    journal: simJournal,
    engineFace: 'dag',
    signal: controller.signal,
    hooks: {
      afterNodeSettled: (nodeId, attempt) => {
        if (nodeId === 'c' && attempt === 1 && !crashed) {
          // c 第 1 轮落定（回边已求值选中）之后、drain 重臂之前注入崩溃。
          crashed = true
          controller.abort('simulated-crash-after-backedge-selected')
        }
      },
    },
  })
  assert.ok(crashed, '前置：崩溃注入点已到达')
  const simRecords = simJournal.snapshot()
  const selectedIdx = simRecords.findLastIndex(
    (entry) =>
      entry.event === 'edge/selected' &&
      entry.payload.from === 'c' &&
      entry.payload.to === 'a' &&
      entry.payload.selected === true,
  )
  assert.ok(selectedIdx >= 0, '模拟 journal 含已选中的回边求值')
  const truncated = simRecords.slice(0, selectedIdx + 1)
  assert.equal(
    truncated.filter((entry) => entry.event === 'cycle/rearm').length,
    0,
    '截断点在 cycle/rearm 之前（崩溃窗口）',
  )
  assert.notEqual(truncated[truncated.length - 1].event, 'run/ended', '截断不含 run/ended（崩溃 = 无收口记录）')

  // resume：新建 journal 预置截断记录（同 runId；hash 链从截断尾接续）→ 引擎按账本面还原并补完。
  const resumedJournal = createMemoryJournal({
    runId: 'tc3-crash-resume',
    recordVersion: 2,
    now: () => h.clock.now(),
    records: truncated,
  })
  const result = await h.engine.resume(h.pack, 'tc3-crash-resume', {
    journal: resumedJournal,
    engineFace: 'dag',
  })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(result.nodes.a.attempts, 3, '补完剩余 2 轮')
  // 补完后 cycle 事件语义载荷与完整 run 逐字段一致（重臂/出口语义无漂移）。
  const resumedCycleEvents = cycleSemanticEvents(resumedJournal)
  assert.deepEqual(resumedCycleEvents, fullCycleEvents)
  // 全 journal hash 链完好（补跑事件接续截断链）。
  const { verifyJournal } = await import('../index.js')
  const verdict = verifyJournal(resumedJournal.snapshot())
  assert.equal(verdict.ok, true, JSON.stringify(verdict.firstBroken))
})

// ===================== D8：子计划内环 =====================

test('[T-C3/D8] declared 子计划内允许环：子帧独立成域重臂，父 run SUCCEEDED', async () => {
  const subplan = {
    mode: 'declared',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('w', { outputs: { out: '@result' }, setVariables: { inner: '@result.round' } }),
      sessionNode('w2', { outputs: { out: '@result' } }),
      { id: 'end', type: 'end', title: 'end', config: { value: { literal: 'sub-done' } } },
    ],
    edges: [
      { from: 'start', to: 'w' },
      { from: 'w', to: 'w2' },
      { from: 'w2', to: 'end' },
      { from: 'w2', to: 'w', back: true, maxTraversals: 1 },
    ],
  }
  const def = flowDef({
    id: 'pr04-subplan-cycle',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('lead', { config: { subplan } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'lead' },
      { from: 'lead', to: 'end' },
    ],
  })
  const executor = new FakeSessionExecutor({
    behaviors: {
      w: (args) => ({ kind: 'ok', output: { round: args.attempt } }),
      w2: () => ({ kind: 'ok', output: { node: 'w2' } }),
      lead: () => ({ kind: 'ok', output: { node: 'lead' } }),
    },
  })
  const h = dagHarness(def, { runId: 'tc3-subplan-cycle', executor })
  const result = await h.run()
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(result.nodes.lead.status, 'succeeded')
  // 子帧内 2 轮（w 两次执行；同码路径——父帧无环）。
  const wCalls = executor.calls().filter((call) => call.nodeId === 'w')
  assert.equal(wCalls.length, 2, '子计划内 2 轮')
  // 子帧 cycle 事件落同一 journal（1 次重臂 + 1 次出口）。
  assert.equal(cycleEventsOf(h.journal, 'cycle/rearm').length, 1)
  const exits = cycleEventsOf(h.journal, 'cycle/exit')
  assert.deepEqual(
    exits.map((payload) => ({ reason: payload.reason, iterations: payload.iterations, traversals: payload.traversals })),
    [{ reason: 'traversal-cap', iterations: 2, traversals: 1 }],
  )
})

// ===================== D1：flow 面拒绝（引擎级） =====================

test('[T-C3/D1] 引擎级 flow 面拒绝：dag 编译 pack 以 flow 面运行 → E_CYCLE_CONFIG{kind:"face"}，零副作用', async () => {
  const h = dagHarness(cycleFlowDef({ maxTraversals: 1 }), { runId: 'tc3-face-pack' })
  const journal = createMemoryJournal({ runId: 'tc3-face-pack', recordVersion: 2, now: () => h.clock.now() })
  await assert.rejects(
    h.engine.run(h.pack, { runId: 'tc3-face-pack', journal, engineFace: 'flow' }),
    (error) => {
      assert.equal(error.code, 'E_CYCLE_CONFIG')
      assert.equal(error.details.kind, 'face')
      return true
    },
  )
  assert.equal(journal.snapshot().length, 0, '拒绝发生在 journal 创建之前（零副作用）')
})

test('[T-C3/D1] 引擎级 flow 面拒绝：裸回边 DSL 以 flow 面直跑 → 编译面 E_CYCLE_CONFIG（face 语义，零副作用）', async () => {
  const engine = new FlowEngine({ executors: { default: cycleExecutor(), session: cycleExecutor() }, clock: new VirtualClock(0) })
  const journal = createMemoryJournal({ runId: 'tc3-face-dsl', recordVersion: 2 })
  await assert.rejects(
    engine.run(cycleFlowDef({ maxTraversals: 1 }), { runId: 'tc3-face-dsl', journal }),
    (error) => {
      // 裸 DSL 路径经 validateFlowDefinition：面拒绝以首个 violation 形态抛出（E_CYCLE_CONFIG）；
      // 手工 pack 路径由引擎面守卫直接抛 details.kind:'face'（上一用例）。
      assert.equal(error.code, 'E_CYCLE_CONFIG')
      const violations = error.details?.violations ?? []
      assert.ok(
        error.details?.kind === 'face' || violations.some((item) => item.code === 'E_CYCLE_CONFIG'),
        'face 语义拒绝（schema 违规闭集或引擎面守卫）',
      )
      return true
    },
  )
  assert.equal(journal.snapshot().length, 0, '零副作用')
})

// ===================== D7：域内写集闭包 =====================

test('[T-C3/D7] 域内写集两两不相交（concurrency>1）：a/b 同写 round → CONCURRENCY_WRITE_CONFLICT', () => {
  const def = cycleFlowDef({ maxTraversals: 1 })
  // b 也写 round（与 a 冲突；两者同域）。
  def.nodes.find((node) => node.id === 'b').io.setVariables = { round: '@result.round' }
  def.budgets = { maxConcurrency: 2 }
  // validateFlowDefinition 收到违规直接抛 E_DSL_INVALID（details.violations 保留 nodeIds/key 全字段）。
  assert.throws(
    () => validateFlowDefinition(def, DAG_OPTIONS),
    (error) => {
      const conflicts = (error.details?.violations ?? []).filter(
        (item) => String(item.code).includes('CONCURRENCY'),
      )
      assert.ok(conflicts.length >= 1, `violations=${JSON.stringify(error.details?.violations)}`)
      const conflict = conflicts.find((item) => item.nodeIds?.includes('a') && item.nodeIds?.includes('b'))
      assert.ok(conflict, '冲突对覆盖 a/b（域内）')
      assert.equal(conflict.key, 'round')
      return true
    },
  )
})

// ===================== 无环行为对照（I-CYCLE-8 兼容） =====================

test('[T-C3/I-CYCLE-8] 无环流程：dag 面与 flow 面节点终态/调用序列一致（零变化）', async () => {
  const def = flowDef({
    id: 'tc3-acyclic-parity',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('a', { outputs: { out: '@result' } }),
      sessionNode('b', { outputs: { out: '@result' } }),
      { id: 'end', type: 'end', title: 'end', config: { value: { literal: 'done' } } },
    ],
    edges: [
      { from: 'start', to: 'a' },
      { from: 'a', to: 'b' },
      { from: 'b', to: 'end' },
    ],
  })
  const outcomes = []
  for (const engineFace of ['flow', 'dag']) {
    const executor = cycleExecutor()
    const compiled = validateFlowDefinition(def, engineFace === 'dag' ? DAG_OPTIONS : {})
    const clock = new VirtualClock(0)
    const engine = new FlowEngine({ executors: { default: executor, session: executor }, clock })
    const journal = createMemoryJournal({ runId: `tc3-parity-${engineFace}`, recordVersion: 2, now: () => clock.now() })
    const result = await engine.run(
      { flow: compiled.flow, graph: compiled.graph, rawDsl: def },
      { runId: `tc3-parity-${engineFace}`, journal, ...(engineFace === 'dag' ? { engineFace: 'dag' } : {}) },
    )
    outcomes.push({
      status: result.status,
      nodeStatuses: Object.fromEntries(['a', 'b', 'end'].map((id) => [id, result.nodes[id].status])),
      calls: executor.calls().map((call) => call.nodeId),
    })
  }
  assert.deepEqual(outcomes[0], outcomes[1], '无环流程两面行为一致')
})
