/**
 * PR-04（D-14）· 复核 P1-1 回归：cycle 域重建/折叠的帧隔离（cycle/exit、cycle/rearm 帧内局部 regionId）。
 *
 * 病灶（异族复核 FAIL 项；返工第 2 轮补全为两重污染面）：
 * ① `_rebuildCycleRuntime` 与 journal fold 的 cycle 两 case 曾只按 `payload.regionId` 匹配——regionId
 *   是帧内局部编号（classifyCycles 每帧 cycle-0 起），子帧 cycle/exit 会把根 region 误标 exited、
 *   子帧 rearm 覆盖根 traversals。修复 = 两处均加 payload.path 帧过滤（前一轮已落，本轮保留并做
 *   mutation 靶）。
 * ② resume 状态重建五键（nodeStates / sessionIds / edgeStates / variables / interrupted）来自
 *   replayJournal 的扁平折叠——折叠键是「nodeId / from->to」，不认帧。根/子帧同 nodeId 时子帧已
 *   落定的节点与边被误标为根帧已执行/已相位（gate/crash resume 与无子环对照不一致的直接根因）。
 *   修复 = resume() 侧另折「仅本帧」stateReplay（engine.js `replayJournal(entries)` 行后；与
 *   snapshotFromReplay 根表隔离同口径；flow 面事件无 path 键 → 过滤器恒等，行为逐字不变）。
 *
 * 覆盖：
 * - [P1-1/gate-resume] 根环（域内 gate，SCC={a,g,c} 每轮重臂挂起）+ 子计划同 nodeId/同 regionId 环
 *   （子环先收口）→ 三轮 resume 后根 cycles 与「无子环对照 run」逐字段等值；子帧 cycle 事件带
 *   path='/sub' 留痕且不入根视图；
 * - [P1-1/crash-resume] 同拓扑（无 gate）：崩溃于根第 2 轮 a 出边落账后（子环已收口、根已重臂 1 次、
 *   c 已就绪未开跑——真实 append 边界，afterNodeSettled 钩子在出边提交之后触发，engine.js L6816）→
 *   journal 截断 → resume 续跑 → 根帧 cycle 事件语义载荷与完整参照 run 逐字段一致 + hash 链完好；
 * - [P2-①/skipped] 回边判定源被跳过（相位列缺）→ 防御性收口 reason='skipped'；
 * - [P2-①/failed-continue] continue-null 失败源照常求值回边（设计 §5 出边语义——失败≠回边未求值），
 *   循环照常跑满门限 → reason='traversal-cap' + 回边 traversal 序列；
 * - [P2-①/failed window] 'failed' 分支唯一真实可达 = 崩溃截断在源 settled{failed} 与回边
 *   edge/selected 之间 → resume 防御性收口 reason='failed'。
 *
 * 命名 ure-tc5-*（Lead 返工单指定；不改既有测试文件）。
 */

import test from 'node:test'
import assert from 'node:assert/strict'

import { createMemoryJournal, verifyJournal } from '../index.js'
import { flowDef, sessionNode } from './helpers.mjs'
import { cycleExecutor, dagHarness } from './ure-tc0-cycle-fixtures.mjs'

// ===================== 共享拓扑：根环 + D8 子计划环（同 nodeId / 同 regionId 空间） =====================

/**
 * 子计划内环：inner start → a → c → end，回边 c → a（maxT=1）。
 * 节点 id 刻意与根环节点（a、c）相同——regionId 空间同为 cycle-0，构造最大冲突面（复核 P1-1 场景）。
 * @param {{ back?: boolean }} [options] back=false → 对照组（线性子计划，无环）。
 */
function collidingSubplan(options = {}) {
  const back = options.back ?? true
  return {
    mode: 'declared',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('a', { outputs: { out: '@result' } }),
      sessionNode('c', { outputs: { out: '@result' } }),
      { id: 'end', type: 'end', title: 'end', config: { value: { literal: 'sub-done' } } },
    ],
    edges: [
      { from: 'start', to: 'a' },
      { from: 'a', to: 'c' },
      { from: 'c', to: 'end' },
      ...(back ? [{ from: 'c', to: 'a', back: true, maxTraversals: 1 }] : []),
    ],
  }
}

/**
 * 根流程：start → sub(声明子计划) → a → [g →] c → end，回边 c → a（maxT=2）。
 * gate 时 g 置于域内（a→g→c）→ SCC={a,g,c}，gate 每轮随重臂再现（设计 §5「gate in-region：
 * 迭代中途挂起 → SUSPENDED → resume 后走完本轮」——原拓扑 sub→g→a 使 g 落在域外线性位，只执行
 * 一次，与「每轮挂起」用例意图不符，返工第 2 轮修正）。子计划 host 在环外（只执行一次，其内环
 * 在根第 1 轮 a 开跑前已收口）。
 */
function frameCollisionFlowDef(options = {}) {
  const nodes = [
    { id: 'start', type: 'start', title: 'start' },
    sessionNode('sub', { config: { subplan: collidingSubplan({ back: options.subplanBack ?? true }) } }),
    sessionNode('a', { outputs: { out: '@result' } }),
    ...(options.gate
      ? [{ id: 'g', type: 'human_gate', title: 'g', config: { prompt: '批准进入下一轮吗？', timeoutMs: 3_600_000 } }]
      : []),
    sessionNode('c', { outputs: { out: '@result' } }),
    { id: 'end', type: 'end', title: 'end', config: { value: { literal: 'done' } } },
  ]
  const edges = [
    { from: 'start', to: 'sub' },
    { from: 'sub', to: 'a' },
    ...(options.gate ? [{ from: 'a', to: 'g' }, { from: 'g', to: 'c' }] : [{ from: 'a', to: 'c' }]),
    { from: 'c', to: 'end' },
    { from: 'c', to: 'a', back: true, maxTraversals: options.maxTraversals ?? 2 },
  ]
  return flowDef({ id: options.id ?? 'pr04-tc5-frame', nodes, edges })
}

/** 根帧 cycle 语义投影：只取 path==='/' 的 cycle/rearm|exit，剥离审计字段（随 journal 长度漂移）。 */
function rootFrameCycleSemantic(journal) {
  return journal
    .snapshot()
    .filter(
      (entry) =>
        (entry.event === 'cycle/rearm' || entry.event === 'cycle/exit') && entry.payload.path === '/',
    )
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

/** 假 approval 端口（与 ure-tc3 同形状：pending 挂起；mint 预铸 ref；verifyRef 校验）。 */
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
      if (!found) return { valid: false, reason: 'unknown approvalRef' }
      if (found.gateId !== gateId) return { valid: false, reason: 'gateId 不匹配' }
      return { valid: true, source: found.source ?? 'human', decision: found.decision ?? 'approve' }
    },
  }
}

/** 挂起 → mint+resume(approve) 直至终态；返回最终结果（gate 每轮新实例）。 */
async function runWithGateApprovals(h, port) {
  const resumes = []
  // tc3 同模式：裁决 resume 的返回体即下一挂起态（gates[] 同源），不得先无 gate 裸 resume（引擎拒推进）。
  let result = await h.run({ approvalPort: port })
  while (result.status === 'suspended') {
    const open = result.gates.filter((gate) => gate.status === 'open')
    assert.equal(open.length, 1, `第 ${resumes.length + 1} 轮恰一个 open gate`)
    const gateId = open[0].gateId
    const approvalRef = `APR-${resumes.length + 1}`
    port.mint(approvalRef, { gateId, decision: 'approve', source: 'human' })
    resumes.push({ gateId, approvalRef })
    result = await h.resume({ approvalPort: port, gate: { gateId, decision: 'approve', approvalRef } })
  }
  return { result, resumes }
}

// ===================== P1-1：gate 挂起 resume（帧隔离 A/B 对照） =====================

test('[P1-1/gate-resume] 子计划同 id/同 regionId 环已收口 + 根 gate 三轮挂起 resume → 根 cycles 与无子环对照逐字段等值', async () => {
  // A（冲突面）：子计划内环（节点 a、c 与根同 id；regionId 同为 cycle-0）先收口，根环随后跑满 3 轮。
  const collide = dagHarness(frameCollisionFlowDef({ gate: true, id: 'pr04-tc5-collide' }), {
    runId: 'tc5-collide-gate',
    executor: cycleExecutor({ behaviors: { sub: () => ({ kind: 'ok', output: { node: 'sub' } }) } }),
  })
  const portA = pendingApprovalPort()
  const { result: collideResult } = await runWithGateApprovals(collide, portA)
  assert.equal(collideResult.status, 'succeeded', JSON.stringify(collideResult.error))

  // B（对照组）：同拓扑但子计划为线性（无内环）——根环的 gate 序列/轮数完全一致。
  const control = dagHarness(frameCollisionFlowDef({ gate: true, subplanBack: false, id: 'pr04-tc5-control' }), {
    runId: 'tc5-control-gate',
    executor: cycleExecutor({ behaviors: { sub: () => ({ kind: 'ok', output: { node: 'sub' } }) } }),
  })
  const portB = pendingApprovalPort()
  const { result: controlResult } = await runWithGateApprovals(control, portB)
  assert.equal(controlResult.status, 'succeeded', JSON.stringify(controlResult.error))

  // ① 根帧 cycle 事件语义载荷逐字段等值（子帧环的存在不得改变根环语义）。
  assert.deepEqual(
    rootFrameCycleSemantic(collide.journal),
    rootFrameCycleSemantic(control.journal),
    '子帧 cycle 事件不得污染根帧 cycles 语义',
  )
  // ② 根环收口不变量：maxT=2 → 3 轮、traversal-cap 出口（traversals=2）。
  assert.deepEqual(
    rootFrameCycleSemantic(collide.journal).map((item) => item.payload),
    [
      // reArmed=域成员 Tarjan 序（['a','c','g']）；edgesReset=域内两条前向边（回边 c→a 由 traversal 计数独立门控，不在重置列）。
      { regionId: 'cycle-0', iteration: 2, traversals: 1, reArmed: ['a', 'c', 'g'], edgesReset: [{ from: 'a', to: 'g' }, { from: 'g', to: 'c' }] },
      { regionId: 'cycle-0', iteration: 3, traversals: 2, reArmed: ['a', 'c', 'g'], edgesReset: [{ from: 'a', to: 'g' }, { from: 'g', to: 'c' }] },
      { regionId: 'cycle-0', iterations: 3, traversals: 2, reason: 'traversal-cap' },
    ],
  )
  // ③ 读面 cycles 投影：两 run 逐字段等值且与声明 maxTraversals 一致（未被子帧事件抬高）。
  assert.deepEqual(collideResult.cycles, controlResult.cycles)
  assert.deepEqual(collideResult.cycles, [
    {
      regionId: 'cycle-0',
      entryId: 'a',
      backEdge: { from: 'c', to: 'a', maxTraversals: 2 },
      traversals: 2,
      iteration: 3,
      status: 'exited',
      reason: 'traversal-cap',
    },
  ])
  // ④ 前置材料确证：子帧 cycle 事件确实存在且带自己的帧路径（path='/sub'，域内 1 次重臂 + 1 次出口）。
  const subFrameCycle = collide.journal
    .snapshot()
    .filter((entry) => entry.event === 'cycle/rearm' || entry.event === 'cycle/exit')
    .filter((entry) => entry.payload.path === '/sub')
  assert.equal(subFrameCycle.length, 2, '子帧内环留痕：1 rearm + 1 exit（path=/sub）')
  assert.equal(subFrameCycle.filter((entry) => entry.event === 'cycle/exit')[0].payload.reason, 'traversal-cap')
  // ⑤ 三轮裁决（每轮新 gateId）。
  assert.equal(collide.journal.snapshot().filter((entry) => entry.event === 'gate/decided').length, 3)
})

// ===================== P1-1：崩溃续跑（子环已收口 + 根已重臂） =====================

test('[P1-1/crash-resume] 子环已收口、根已重臂 1 次后崩溃 → 截断恢复续跑 → 根帧 cycle 事件与完整参照逐字段一致', async () => {
  // 参照：完整跑一遍（无崩溃、无 gate；maxT=2 → 3 轮）。
  const reference = dagHarness(frameCollisionFlowDef({ id: 'pr04-tc5-ref' }), {
    runId: 'tc5-crash-reference',
    executor: cycleExecutor({ behaviors: { sub: () => ({ kind: 'ok', output: { node: 'sub' } }) } }),
  })
  const referenceResult = await reference.run()
  assert.equal(referenceResult.status, 'succeeded', JSON.stringify(referenceResult.error))
  const referenceCycleEvents = rootFrameCycleSemantic(reference.journal)

  // 崩溃侧：同拓扑。注入点 = 根第 2 轮 a 落定（子帧 a 恰落定 2 次 + 根第 1 轮 a 落定 1 次 → 第 4 次
  // afterNodeSettled）；截断点 = 该轮 a→c 出边事件之后（钩子在出边提交后触发 → 截断窗 = c 已就绪
  // 未开跑，真实 append 边界；若截在 node/settled 与 edge/selected 之间是引擎不产生的拼接态——
  // 成功节点出边永不落账无补偿通道，属既有 resume 面残留，见 IMPL-REPORT 口径段）。
  const h = dagHarness(frameCollisionFlowDef({ id: 'pr04-tc5-crash' }), {
    runId: 'tc5-crash-resume',
    executor: cycleExecutor({ behaviors: { sub: () => ({ kind: 'ok', output: { node: 'sub' } }) } }),
  })
  const scratch = createMemoryJournal({ runId: 'tc5-crash-resume', recordVersion: 2, now: () => h.clock.now() })
  let aSettles = 0
  let crashed = false
  const controller = new AbortController()
  const crashedRun = await h.engine.run(
    h.pack,
    {
      runId: 'tc5-crash-resume',
      journal: scratch,
      engineFace: 'dag',
      signal: controller.signal,
      hooks: {
        afterNodeSettled: (nodeId) => {
          if (nodeId === 'a') {
            aSettles += 1
            if (aSettles === 4 && !crashed) {
              // 根第 2 轮 a 落定（子环已收口、根已 rearm#1）之后注入崩溃。
              crashed = true
              controller.abort('simulated-crash-after-root-rearm')
            }
          }
        },
      },
    },
  )
  assert.ok(crashed, '前置：崩溃注入点已到达（根第 2 轮 a 落定）')
  assert.equal(crashedRun.status, 'cancelled', 'abort 后 run 以 CANCELLED 收口（非异常抛出）')

  const simRecords = scratch.snapshot()
  // 截断点：最后一条根帧 edge/selected(a→c)（崩溃窗口 = 无 run/ended 等收口记录）。
  const lastRootAEdge = simRecords.findLastIndex(
    (entry) =>
      entry.event === 'edge/selected' &&
      entry.payload.path === '/' &&
      entry.payload.from === 'a' &&
      entry.payload.to === 'c',
  )
  assert.ok(lastRootAEdge >= 0, '模拟 journal 含根帧 a→c 出边落账记录')
  const truncated = simRecords.slice(0, lastRootAEdge + 1)
  assert.notEqual(truncated[truncated.length - 1].event, 'run/ended', '截断不含 run/ended（崩溃 = 无收口记录）')
  assert.equal(truncated[truncated.length - 1].event, 'edge/selected', '截断点即根 a→c 出边事件尾')
  assert.equal(
    truncated.filter(
      (entry) => entry.event === 'edge/selected' && entry.payload.path === '/' && entry.payload.from === 'a',
    ).length,
    2,
    '根两轮 a→c 均已落账（r1+r2——窗口 = 第 2 轮 c 开跑前）',
  )
  // 前置材料确证：截断账本同时含子帧 cycle 事件（path='/sub'：1 rearm + 1 exit）与根帧 rearm#1（path='/'）。
  const truncatedSubCycle = truncated.filter(
    (entry) => (entry.event === 'cycle/rearm' || entry.event === 'cycle/exit') && entry.payload.path === '/sub',
  )
  assert.equal(truncatedSubCycle.length, 2, '截断点子帧内环已收口（污染材料在场）')
  const truncatedRootRearm = truncated.filter(
    (entry) => entry.event === 'cycle/rearm' && entry.payload.path === '/',
  )
  assert.equal(truncatedRootRearm.length, 1, '截断点根已重臂恰好 1 次（域 active）')
  assert.equal(
    truncated.filter((entry) => entry.event === 'cycle/exit' && entry.payload.path === '/').length,
    0,
    '根环未出口（region 仍 active——resume 重建必须不把根 region 误标 exited）',
  )

  // resume：新建 journal 预置截断记录（同 runId；hash 链从截断尾接续）→ 引擎按账本面还原并补完。
  const resumedJournal = createMemoryJournal({
    runId: 'tc5-crash-resume',
    recordVersion: 2,
    now: () => h.clock.now(),
    records: truncated,
  })
  const result = await h.engine.resume(h.pack, 'tc5-crash-resume', {
    journal: resumedJournal,
    engineFace: 'dag',
  })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  // 补完后根帧 cycle 事件语义载荷与完整参照 run 逐字段一致（重建不吸子帧事件、轮数不漂移）。
  assert.deepEqual(rootFrameCycleSemantic(resumedJournal), referenceCycleEvents)
  // 全 journal hash 链完好（补跑事件接续截断链）。
  const verdict = verifyJournal(resumedJournal.snapshot())
  assert.equal(verdict.ok, true, JSON.stringify(verdict.firstBroken))
  // 读面投影与参照一致（traversals=2 = 声明 maxTraversals，未被子帧事件抬高）。
  assert.deepEqual(result.cycles, referenceResult.cycles)
})

// ===================== P2-①：exit reason 防御性分支（skipped / failed） =====================

test("[P2-①/skipped] 回边判定源被跳过（唯一入边条件恒 false）→ cycle/exit reason='skipped'", async () => {
  // 域 {a,b,c}：a→b 恒真、b→c 恒假（c 的唯一入边）→ c 每轮被跳过，回边从未求值（decision=null）
  // → 域静默后出口 reason='skipped'（iterations=1、traversals=0）。
  // defaults.onNoMatch='succeed'：b 出边全不成立时静默跳过（默认 fail 会 E_EDGE_NO_MATCH 提前失败）。
  const def = flowDef({
    id: 'pr04-tc5-skip',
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
  })
  const h = dagHarness(def, { runId: 'tc5-skip' })
  const result = await h.run()
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  const exits = h.journal.snapshot().filter((entry) => entry.event === 'cycle/exit')
  assert.equal(exits.length, 1)
  assert.deepEqual(
    { reason: exits[0].payload.reason, iterations: exits[0].payload.iterations, traversals: exits[0].payload.traversals },
    { reason: 'skipped', iterations: 1, traversals: 0 },
    '回边判定源被跳过 → 防御性收口 reason=skipped（0 次遍历）',
  )
  // 出口时边界边（c→end，源被跳过）→ not_taken + reason='node_skipped'。
  const boundarySelection = h.journal
    .snapshot()
    .filter((entry) => entry.event === 'edge/selected' && entry.payload.from === 'c' && entry.payload.to === 'end')
  assert.equal(boundarySelection.length, 1)
  assert.equal(boundarySelection[0].payload.selected, false)
  assert.equal(boundarySelection[0].payload.reason, 'node_skipped')
})

// continue-null 失败与 'failed' 防御分支的**真源口径**（返工第 2 轮裁决，前版用例前提有误）：
// engine.js `_settleNodeFailure` 对 continue-null 明确「出边按 null 结果照常求值」——失败 ≠ 回边
// 未求值：无 when 的回边照常选中，循环继续跑满门限（设计 §5 同向：终止性优先，门限与条件解耦）。
// 故主路径收口 reason='traversal-cap'（[failed-continue] 锁该语义）；'failed' 仅在「回边相位列缺」
// 时可达 = 崩溃截断于 node/settled{failed} 与回边 edge/selected 之间（[failed window] 用截断构造
// 该窗口——journal fold 后 decision=null + 域内 FAILED）。

function failFlowDef(id) {
  // 域 {a,c}（SCC：a→c、c→a）：a→b 恒假（b 域外死路，跳过）、c 恒失败（continue-null）。
  return flowDef({
    id,
    variables: { go: 'no' },
    defaults: { onNoMatch: 'succeed' },
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('a', { outputs: { out: '@result' } }),
      sessionNode('b', { outputs: { out: '@result' } }),
      sessionNode('c', { outputs: { out: '@result' }, config: { onError: 'continue-null' } }),
      { id: 'end', type: 'end', title: 'end', config: { value: { literal: 'done' } } },
    ],
    edges: [
      { from: 'start', to: 'a' },
      { from: 'a', to: 'b', when: { eq: ['@vars.go', 'yes'] } },
      { from: 'a', to: 'c' },
      { from: 'c', to: 'end' },
      { from: 'c', to: 'a', back: true, maxTraversals: 2 },
    ],
  })
}

const failingExecutor = () =>
  cycleExecutor({
    behaviors: { c: () => ({ kind: 'error', error: { code: 'E_TEST_FAIL', message: 'boom' } }) },
  })

test("[P2-①/failed-continue] continue-null 失败照常求值回边 → 循环跑满门限 reason='traversal-cap'（回边 traversal 序列）", async () => {
  const h = dagHarness(failFlowDef('pr04-tc5-failc'), { runId: 'tc5-failc', executor: failingExecutor() })
  const result = await h.run()
  assert.equal(result.status, 'completed_with_errors', JSON.stringify(result.error))
  const exits = h.journal.snapshot().filter((entry) => entry.event === 'cycle/exit')
  assert.equal(exits.length, 1)
  assert.deepEqual(
    { reason: exits[0].payload.reason, iterations: exits[0].payload.iterations, traversals: exits[0].payload.traversals },
    { reason: 'traversal-cap', iterations: 3, traversals: 2 },
    'continue-null 失败不豁免回边求值——3 轮跑满 maxTraversals=2 收口（前版用例前提有误，已按设计 §5 修正）',
  )
  // 回边 edge/selected 审计序列（P2-② 同口径）：两条 loop 选中 + 一条 traversal-cap 拒绝，traversal 1-based。
  const backSelections = h.journal
    .snapshot()
    .filter((entry) => entry.event === 'edge/selected' && entry.payload.from === 'c' && entry.payload.to === 'a')
    .map((entry) => ({
      selected: entry.payload.selected,
      reason: entry.payload.reason,
      traversal: entry.payload.traversal,
    }))
  assert.deepEqual(backSelections, [
    { selected: true, reason: 'loop', traversal: 1 },
    { selected: true, reason: 'loop', traversal: 2 },
    { selected: false, reason: 'traversal-cap', traversal: 3 },
  ])
  // 出口时边界边（c 最终轮 failed）→ not_taken + reason='node_skipped'，end 跳过。
  const boundarySelection = h.journal
    .snapshot()
    .filter((entry) => entry.event === 'edge/selected' && entry.payload.from === 'c' && entry.payload.to === 'end')
  assert.equal(boundarySelection.length, 1)
  assert.equal(boundarySelection[0].payload.selected, false)
  assert.equal(boundarySelection[0].payload.reason, 'node_skipped')
})

test('[P2-①/failed window] 崩溃截断于 settled{failed} 与回边 edge/selected 之间 → resume 防御收口 reason=\'failed\'', async () => {
  const h = dagHarness(failFlowDef('pr04-tc5-failw'), { runId: 'tc5-failw', executor: failingExecutor() })
  await h.run() // 完整跑一遍取材料（continue-null 循环收口，见 [failed-continue]）
  const records = h.journal.snapshot()
  // 截断点 = 第 1 条根帧 node/settled{c, failed}（其后紧邻的 c→a edge/selected 被滤除 → 相位列缺窗口）。
  const firstFailIdx = records.findIndex(
    (entry) =>
      entry.event === 'node/settled' &&
      entry.payload.nodeId === 'c' &&
      entry.payload.status === 'failed' &&
      entry.payload.path === '/',
  )
  assert.ok(firstFailIdx >= 0, '材料确证：根帧存在 c failed 落定记录')
  const truncated = records.slice(0, firstFailIdx + 1)
  assert.equal(
    truncated.filter((entry) => entry.event === 'edge/selected' && entry.payload.from === 'c').length,
    0,
    '截断内 c 出边均未落账（相位列缺——防御分支唯一真实可达窗口）',
  )
  assert.equal(
    truncated.filter((entry) => entry.event === 'cycle/rearm' || entry.event === 'cycle/exit').length,
    0,
  )
  const resumedJournal = createMemoryJournal({
    runId: 'tc5-failw',
    recordVersion: 2,
    now: () => h.clock.now(),
    records: truncated,
  })
  const result = await h.engine.resume(h.pack, 'tc5-failw', { journal: resumedJournal, engineFace: 'dag' })
  assert.ok(
    result.status === 'succeeded' || result.status === 'completed_with_errors',
    `run 正常收口（status=${result.status}）：软失败清单不跨 resume 回填属既有 M1 resume 面口径，见 IMPL-REPORT 残留`,
  )
  const exits = resumedJournal
    .snapshot()
    .filter((entry) => entry.event === 'cycle/exit' && entry.payload.path === '/')
  assert.equal(exits.length, 1)
  assert.deepEqual(
    { reason: exits[0].payload.reason, iterations: exits[0].payload.iterations, traversals: exits[0].payload.traversals },
    { reason: 'failed', iterations: 1, traversals: 0 },
    "回边相位列缺 + 域内 FAILED → 防御性收口 reason='failed'（0 次遍历）",
  )
  const verdict = verifyJournal(resumedJournal.snapshot())
  assert.equal(verdict.ok, true, JSON.stringify(verdict.firstBroken))
})
