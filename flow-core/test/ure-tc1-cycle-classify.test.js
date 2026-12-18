/**
 * PR-04（D-14）· T-C1 回边静态分类与编译期校验（scheduler.classifyCycles / schema 闭集与静态预算上界）。
 *
 * 覆盖设计不变量：
 * - I-CYCLE-1 无回边流程：analyzeFlow 输出与 M1 行为逐字节一致（cycleRegions 恒空集、骨架 topo 不变）；
 * - I-CYCLE-2 flow 面回边拒绝（E_CYCLE_CONFIG）；back 非布尔 / maxTraversals 缺省/越界（1..64）/非回边携带 → E_CYCLE_CONFIG；
 * - I-CYCLE-3 回边两端不在同一 SCC / 去掉回边仍有环 / 一个 SCC 多条回边 → E_CYCLE_CONFIG（kind 语义）；
 * - I-CYCLE-8 静态预算上界：最坏情况 maxNodeExecutions 超限 → 编译期拒绝（E_FLOW_BUDGET_INVALID violation）。
 */

import test from 'node:test'
import assert from 'node:assert/strict'

import { compile, validateFlowDefinition } from '../index.js'
import { analyzeFlow, initialEdgeStates } from '../src/scheduler.js'
import { flowDef, sessionNode } from './helpers.mjs'
import { DAG_OPTIONS, cycleFlowDef, violationOf } from './ure-tc0-cycle-fixtures.mjs'

/** 无环线性流程（对照组）。 */
function acyclicFlow() {
  return flowDef({
    id: 'acyclic',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('n1'),
      sessionNode('n2'),
      { id: 'end', type: 'end', title: 'end', config: { value: { literal: 'done' } } },
    ],
    edges: [
      { from: 'start', to: 'n1' },
      { from: 'n1', to: 'n2' },
      { from: 'n2', to: 'end' },
    ],
  })
}

test('[T-C1/I-CYCLE-1] 无回边流程：dag 面编译零变化（cycleRegions 空集 + analyzeFlow 逐字段深相等）', () => {
  const flow = acyclicFlow()
  const legacy = analyzeFlow(flow)
  const dag = analyzeFlow(flow, { dagFace: true })
  // dag 面与 flow 面（M1）分析结果逐字段深相等（无回边时 cycle 键恒为空集，图零变化）。
  assert.deepEqual(dag, legacy)
  assert.deepEqual(legacy.cycleRegions, [])
  // validateFlowDefinition（dag 面）图同源；flow 面无回边 → 编译照常通过（既有行为）。
  const compiled = validateFlowDefinition(flow, DAG_OPTIONS)
  assert.deepEqual(compiled.graph.cycleRegions, [])
  const flowFace = compile(flow)
  assert.equal(flowFace.ok, true, JSON.stringify(flowFace.violations))
})

test('[T-C1/I-CYCLE-2] flow 面回边拒绝：back:true → E_CYCLE_CONFIG violation（flow 面保持 M1 无环语义）', () => {
  const result = compile(cycleFlowDef({ maxTraversals: 2 }))
  assert.equal(result.ok, false)
  const hits = violationOf(result, 'E_CYCLE_CONFIG')
  assert.equal(hits.length, 1, JSON.stringify(result.violations))
  assert.match(hits[0].message, /只在 dag 引擎面可用/)
  // 同一定义换 dag 面即可编译通过（面切换即放行，字段本身合法）。
  const dagFace = compile(cycleFlowDef({ maxTraversals: 2 }), DAG_OPTIONS)
  assert.equal(dagFace.ok, true, JSON.stringify(dagFace.violations))
})

test('[T-C1/I-CYCLE-2] back 非布尔 → E_CYCLE_CONFIG', () => {
  const flow = cycleFlowDef({ maxTraversals: 2 })
  flow.edges[4].back = 'yes'
  const result = compile(flow, DAG_OPTIONS)
  assert.equal(result.ok, false)
  assert.ok(violationOf(result, 'E_CYCLE_CONFIG').some((item) => /必须是布尔值/.test(item.message)), JSON.stringify(result.violations))
})

test('[T-C1/I-CYCLE-2] maxTraversals：缺省 / 0 / 65 / 1.5 / 非数 → E_CYCLE_CONFIG（闭集整数 1..64）', () => {
  for (const bad of [undefined, 0, 65, 1.5, '3']) {
    const flow = cycleFlowDef({})
    if (bad === undefined) delete flow.edges[4].maxTraversals
    else flow.edges[4].maxTraversals = bad
    const result = compile(flow, DAG_OPTIONS)
    assert.equal(result.ok, false, `maxTraversals=${JSON.stringify(bad)} 应拒绝`)
    const hits = violationOf(result, 'E_CYCLE_CONFIG')
    assert.ok(hits.some((item) => /maxTraversals/.test(item.message)), `maxTraversals=${JSON.stringify(bad)}：${JSON.stringify(result.violations)}`)
  }
  // 上界 64 合法（D10 硬帽闭合）。
  const capped = compile(cycleFlowDef({ maxTraversals: 64 }), DAG_OPTIONS)
  assert.equal(capped.ok, true, JSON.stringify(capped.violations))
})

test('[T-C1/I-CYCLE-2] 非回边携带 maxTraversals → E_CYCLE_CONFIG（该字段只对 back:true 有意义）', () => {
  const flow = cycleFlowDef({ maxTraversals: 2 })
  flow.edges[0].maxTraversals = 3
  const result = compile(flow, DAG_OPTIONS)
  assert.equal(result.ok, false)
  assert.ok(
    violationOf(result, 'E_CYCLE_CONFIG').some((item) => /不允许携带 maxTraversals/.test(item.message)),
    JSON.stringify(result.violations),
  )
})

test('[T-C1/I-CYCLE-3] 回边两端不在同一环上 → E_CYCLE_CONFIG（not-in-cycle）', () => {
  // 双分支：start→x→y→end 与 start→p→q→end；回边 q→x 跨 SCC（x 无法回到 q）——不在任何环上。
  const flow = flowDef({
    id: 'back-not-in-cycle',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('x'),
      sessionNode('y'),
      sessionNode('p'),
      sessionNode('q'),
      { id: 'end', type: 'end', title: 'end', config: { value: { literal: 'done' } } },
    ],
    edges: [
      { from: 'start', to: 'x' },
      { from: 'x', to: 'y' },
      { from: 'y', to: 'end' },
      { from: 'start', to: 'p' },
      { from: 'p', to: 'q' },
      { from: 'q', to: 'end' },
      { from: 'q', to: 'x', back: true, maxTraversals: 2 },
    ],
  })
  const result = compile(flow, DAG_OPTIONS)
  assert.equal(result.ok, false)
  const hit = result.violations.find((item) => item.code === 'E_CYCLE_CONFIG')
  assert.ok(hit, JSON.stringify(result.violations))
  assert.match(hit.message, /不在任何环上/)
  // 直连 scheduler：classify 层同判（defense-in-depth 路径一致）。
  assert.throws(
    () => analyzeFlow(flow, { dagFace: true }),
    (err) => err.code === 'E_CYCLE_CONFIG' && /不在任何环上/.test(err.message) && err.details.kind === 'not-in-cycle',
  )
})

test('[T-C1/I-CYCLE-3] 去掉全部回边仍成环 → 拒绝（schema 骨架 Kahn 报 E_FLOW_CYCLE；scheduler classify 防线报 not-in-cycle）', () => {
  // 回边 c→a 去掉后 b→c→d→b 仍是环（d→b 补了一条普通边）——骨架不无环，整体拒绝。
  const flow = flowDef({
    id: 'still-cyclic',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('a'),
      sessionNode('b'),
      sessionNode('c'),
      sessionNode('d'),
      { id: 'end', type: 'end', title: 'end', config: { value: { literal: 'done' } } },
    ],
    edges: [
      { from: 'start', to: 'a' },
      { from: 'a', to: 'b' },
      { from: 'b', to: 'c' },
      { from: 'c', to: 'a', back: true, maxTraversals: 2 },
      { from: 'c', to: 'd' },
      { from: 'd', to: 'b' },
      { from: 'd', to: 'end' },
    ],
  })
  // compile 路径：schema 层骨架环检测（回边已豁免）先报既有 E_FLOW_CYCLE。
  const result = compile(flow, DAG_OPTIONS)
  assert.equal(result.ok, false)
  assert.ok(
    result.violations.some((item) => item.code === 'CYCLE' && /流程存在环路/.test(item.message)),
    JSON.stringify(result.violations),
  )
  // 直连 scheduler 路径：classifyCycles 子骨架防线报 E_CYCLE_CONFIG{kind:'not-in-cycle'}。
  assert.throws(
    () => analyzeFlow(flow, { dagFace: true }),
    (err) => err.code === 'E_CYCLE_CONFIG' && /域内仍有环/.test(err.message) && err.details.kind === 'not-in-cycle',
  )
})

test('[T-C1/I-CYCLE-3] 同一 SCC 两条回边 → E_CYCLE_CONFIG（multi-backedge）', () => {
  const flow = flowDef({
    id: 'multi-backedge',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('a'),
      sessionNode('b'),
      sessionNode('c'),
      { id: 'end', type: 'end', title: 'end', config: { value: { literal: 'done' } } },
    ],
    edges: [
      { from: 'start', to: 'a' },
      { from: 'a', to: 'b' },
      { from: 'b', to: 'c' },
      { from: 'c', to: 'a', back: true, maxTraversals: 2 },
      { from: 'c', to: 'b', back: true, maxTraversals: 2 },
      { from: 'c', to: 'end' },
    ],
  })
  const result = compile(flow, DAG_OPTIONS)
  assert.equal(result.ok, false)
  const hit = result.violations.find((item) => item.code === 'E_CYCLE_CONFIG')
  assert.ok(hit, JSON.stringify(result.violations))
  assert.match(hit.message, /多条回边/)
})

test('[T-C1/I-CYCLE-1] 合法环分类：regionId/entry/backEdge/边界边/骨架 topo（3 节点环）', () => {
  const flow = cycleFlowDef({ maxTraversals: 2 })
  const compiled = validateFlowDefinition(flow, DAG_OPTIONS)
  const regions = compiled.graph.cycleRegions
  assert.equal(regions.length, 1)
  const region = regions[0]
  assert.equal(region.regionId, 'cycle-0')
  assert.deepEqual(region.nodes, ['a', 'b', 'c'])
  assert.equal(region.entryId, 'a')
  assert.deepEqual(region.backEdge, { from: 'c', to: 'a', back: true, maxTraversals: 2, index: 4 })
  // 边界边 = 域内 → 域外：只有 c→end。
  assert.deepEqual(region.boundaryEdges.map((edge) => ({ from: edge.from, to: edge.to })), [{ from: 'c', to: 'end' }])
  // 域内非回边边 = a→b、b→c。
  assert.deepEqual(region.innerEdges.map((edge) => edgeKeyOf(edge)), ['a->b', 'b->c'])
  // 骨架（去回边）仍是合法 DAG：start→a→b→c→end 拓扑可达。
  assert.deepEqual(compiled.graph.topologicalOrder, ['start', 'a', 'b', 'c', 'end'])
  // 回边初始 edgeState 种子 = taken（entry 立即就绪）。
  assert.equal(initialEdgeStates(compiled.graph).get('c->a'), 'taken')
})

/** 边键（与 scheduler.edgeKey 同构）。 */
function edgeKeyOf(edge) {
  return `${edge.from}->${edge.to}`
}

test('[T-C1/I-CYCLE-8] 静态预算上界：最坏情况超 maxNodeExecutions → E_FLOW_BUDGET_INVALID', () => {
  // 3 节点域 × (maxTraversals=2 → 3 轮) = 9 + 域外 start/end = 11（start/end 不执行也不占计数，
  // 但上界公式按全节点保守计数；上限 10 → 拒绝）。
  const tooLow = compile(cycleFlowDef({ maxTraversals: 2, budgets: { maxNodeExecutions: 10 } }), DAG_OPTIONS)
  assert.equal(tooLow.ok, false)
  assert.ok(
    violationOf(tooLow, 'BUDGET_INVALID').some((item) => /静态预算上界超限/.test(item.message)),
    JSON.stringify(tooLow.violations),
  )
  // 恰好达上界（11）→ 放行（边界合法：最坏情况不超预算）。
  const exact = compile(cycleFlowDef({ maxTraversals: 2, budgets: { maxNodeExecutions: 11 } }), DAG_OPTIONS)
  assert.equal(exact.ok, true, JSON.stringify(exact.violations))
})

test('[T-C1/D8] 声明式子计划内的环合法（同码路径：subplan 递归走 dag 面）', () => {
  const flow = flowDef({
    id: 'subplan-cycle',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('lead', {
        config: {
          subplan: {
            mode: 'declared',
            nodes: [
              { id: 'start', type: 'start', title: 'start' },
              sessionNode('w'),
              sessionNode('w2'),
              { id: 'end', type: 'end', title: 'end', config: { value: { literal: 'done' } } },
            ],
            edges: [
              { from: 'start', to: 'w' },
              { from: 'w', to: 'w2' },
              { from: 'w2', to: 'end' },
              { from: 'w2', to: 'w', back: true, maxTraversals: 1 },
            ],
          },
        },
      }),
      { id: 'end', type: 'end', title: 'end', config: { value: { literal: 'done' } } },
    ],
    edges: [
      { from: 'start', to: 'lead' },
      { from: 'lead', to: 'end' },
    ],
  })
  const result = compile(flow, DAG_OPTIONS)
  assert.equal(result.ok, true, JSON.stringify(result.violations))
  // 根层无环（cycleRegions 只在子帧图里），根图恒无回边。
  assert.deepEqual(result.graph.cycleRegions, [])
})
