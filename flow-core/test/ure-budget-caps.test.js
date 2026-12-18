/**
 * URE/P1 · E2E-CAPS（D-07，2026-12-15 用户指令；docs/22 D-07）：上调单流程额度上限后的
 * 边界与缺省用例（独立新文件，AGENTS §7-4 URE 例外命名）。
 *
 * 用户原话（docs/22 D-07）：「单流程总节点64个，并发5个。总时间长度4小时，单节点20分钟超时。」
 * Lead 裁定（任务书 §1）：maxNodes 32→64 / maxConcurrency 3→5 / maxRunMs 1_800_000→14_400_000（4h）/
 * nodeTimeoutMs 600_000→1_200_000（20min）；maxRetriesTotal 16 不变。
 * B2′：时间**缺省**保持 maxWallClockMs 120_000 / defaultNodeTimeoutMs 30_000 不动（未声明 limits 的
 * 流程保留快速失败；4h/20min 是硬帽，声明即可达）。
 *
 * 用例映射（任务书 §2 第 7 条 C1–C5）：
 *  - [C1] 64 节点链过 / 65 拒（E_FLOW_BUDGET_NODES 总量路径 + budgets 声明超帽 E_FLOW_BUDGET_INVALID）；
 *         dag 面根总量含嵌套子计划：根 61 + 嵌套 3 = 64 恰达放行、根 62 + 嵌套 3 = 65 拒；
 *  - [C2] 并发 5 编译过且运行期 effective == 5（executor.maxActive === 5，hostMaxActiveSubagents=24）；
 *         并发 6 编译拒（E_FLOW_BUDGET_INVALID）；缺省 DEFAULT_BUDGETS.maxConcurrency === 5；
 *  - [C3] maxRunMs 14_400_000 过 / 14_400_001 拒；nodeTimeoutMs 1_200_000 过 / 1_200_001 拒；
 *         session 节点 config.timeoutMs 1_200_000 恰达过；human_gate 裁决等待窗豁免正控（24h）；
 *  - [C4] 缺省 == 硬帽（maxNodes 64 / maxConcurrency 5）；时间缺省仍 120_000 / 30_000；maxRetriesTotal 16 不变；
 *  - [C5] 运行期高水位：6 分支声明 maxConcurrency 5 → 在跑恰 5、第 6 分支不被同时准入（maxActive === 5）。
 *
 * mutation 锚（任务书 §2 第 8 条，只在 tmp/ure-caps/mut/ 沙箱做）：
 *  - M1：HB7_HARD_CAPS.maxNodes 回 32 → [C1] 红；
 *  - M2：HB7_HARD_CAPS.maxConcurrency 回 3 → [C2] 红；
 *  - M3：DEFAULT_BUDGETS.maxNodes 回 32 → [C1]/[C4] 红。
 *
 * 错误形状（对齐 validateFlowDefinition 实际约定）：首个违规的 code 直通为 error.code
 * （schema.js `flowError(first.topCode ?? first.code, ...)`），details.violations 携带
 * path/message/code 列表——本文件按此断言，与 m1-perm.test.js `expectBudgetInvalid` 同构。
 *
 * 纪律：本文件只读既有实现；内核测试必须在 flow-core 目录跑（AGENTS §9-1）。
 */

import test from 'node:test'
import assert from 'node:assert/strict'

import {
  DEFAULT_BUDGETS,
  HB7_HARD_CAPS,
  HB7_MAX_CONCURRENCY,
  VirtualClock,
  validateFlowDefinition,
} from '../index.js'
import { parallelFlow, sessionNode, createRunHarness, ControlledExecutor } from './m1-helpers.mjs'

// ===================== 夹具 =====================

const startNode = () => ({ id: 'start', type: 'start', title: 'start' })
const endNode = () => ({ id: 'end', type: 'end', title: 'end', config: { value: { literal: 'done' } } })
const codeNode = (id, value) => ({ id, type: 'code', title: id, config: { expr: { literal: value } } })
const gateNode = (id, config = {}) => ({ id, type: 'human_gate', title: id, config: { prompt: `批准 ${id}？`, ...config } })

/** start → c1 → … → cN → end 的 N+2 节点线性链（不声明 budgets，走 DEFAULT_BUDGETS）。 */
function chainFlow(codeCount, options = {}) {
  const nodes = [startNode()]
  const edges = []
  for (let index = 1; index <= codeCount; index += 1) {
    nodes.push(codeNode(`c${index}`, index))
    edges.push({ from: index === 1 ? 'start' : `c${index - 1}`, to: `c${index}` })
  }
  nodes.push(endNode())
  edges.push({ from: `c${codeCount}`, to: 'end' })
  return {
    id: options.id ?? `caps-chain-${codeCount}`,
    title: options.id ?? `caps-chain-${codeCount}`,
    dslVersion: '0.1',
    ...(options.defaults !== undefined ? { defaults: options.defaults } : {}),
    nodes,
    edges,
  }
}

/** 最小合法子计划（3 节点，同 ure-subplan-schema 夹具形状）。 */
function childPlan() {
  return {
    mode: 'declared',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('w'),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'w' },
      { from: 'w', to: 'end' },
    ],
  }
}

/** dag 面根计划：start → r1…rN → lead(subplan) → end；根总量 = 根层节点数 + 嵌套子计划节点数。 */
function rootWithSubplan(rootSessionCount) {
  const nodes = [startNode()]
  for (let index = 1; index <= rootSessionCount; index += 1) nodes.push(sessionNode(`r${index}`))
  nodes.push(sessionNode('lead', { config: { subplan: childPlan() } }))
  nodes.push(endNode())
  const ids = nodes.map((n) => n.id)
  return {
    id: 'caps-subplan-root',
    title: 'caps-subplan-root',
    dslVersion: '0.1',
    variables: {},
    nodes,
    edges: ids.slice(0, -1).map((id, i) => ({ from: id, to: ids[i + 1] })),
  }
}

/** 编译期声明超帽负例：E_FLOW_BUDGET_INVALID 直通 + violations 定位路径（与 m1-perm 同构）。 */
function expectBudgetInvalid(fn, keyPath) {
  assert.throws(fn, (error) => {
    assert.equal(error.code, 'E_FLOW_BUDGET_INVALID', `声明超帽直通码（${keyPath}）`)
    const violations = error.details?.violations ?? []
    const hit = violations.find((v) => v.code === 'E_FLOW_BUDGET_INVALID')
    assert.ok(hit, `violations 须含 E_FLOW_BUDGET_INVALID（收到 ${JSON.stringify(violations.map((v) => v.code))}）`)
    assert.ok(hit.path === keyPath, `路径定位（期望 ${keyPath}，收到 ${hit.path}）`)
    return true
  })
}

/** 总量超缺省负例：E_FLOW_BUDGET_NODES 直通 + 消息含总量数字（可选含嵌套拆分）。 */
function expectBudgetNodes(fn, totalText) {
  assert.throws(fn, (error) => {
    assert.equal(error.code, 'E_FLOW_BUDGET_NODES', '总量超缺省直通码')
    const violations = error.details?.violations ?? []
    const hit = violations.find((v) => v.code === 'E_FLOW_BUDGET_NODES')
    assert.ok(hit, `violations 须含 E_FLOW_BUDGET_NODES（收到 ${JSON.stringify(violations.map((v) => v.code))}）`)
    assert.ok(hit.message.includes(totalText), `消息须含「${totalText}」（收到：${hit.message}）`)
    return true
  })
}

// ===================== [C1] maxNodes 64 边界 =====================

test('[C1] D-07 maxNodes=64：62 code 节点链（总 64，不声明 budgets 走缺省）编译过；63 code（总 65）→ E_FLOW_BUDGET_NODES；声明 65 → E_FLOW_BUDGET_INVALID', () => {
  // 64 节点 = start + 62 code + end，恰达缺省（= 硬帽 64）
  assert.doesNotThrow(() => validateFlowDefinition(chainFlow(62)), '总 64 节点须放行（恰达新硬帽）')
  // 65 节点（不声明 budgets）→ 总量超缺省 64 → E_FLOW_BUDGET_NODES（总量路径）
  expectBudgetNodes(() => validateFlowDefinition(chainFlow(63)), '65')
  // 声明 budgets.maxNodes=65（超硬帽）→ E_FLOW_BUDGET_INVALID（声明路径，不静默钳）
  expectBudgetInvalid(
    () => validateFlowDefinition({ ...chainFlow(1), budgets: { maxNodes: 65 } }),
    'budgets.maxNodes',
  )
})

test('[C1] D-07 dag 面根总量含嵌套子计划：根 61 + 嵌套 3 = 64 恰达放行；根 62 + 嵌套 3 = 65 拒（E_FLOW_BUDGET_NODES，消息含根/嵌套拆分）', () => {
  // 根层 = start + r*58 + lead + end = 61；总量 = 61 + 3 = 64 恰达
  const passing = rootWithSubplan(58)
  assert.doesNotThrow(
    () => validateFlowDefinition(passing, { engineFace: 'dag' }),
    '根总量 64（根 61 + 嵌套 3）恰达放行',
  )
  // 根层 = start + r*59 + lead + end = 62；总量 = 62 + 3 = 65 超
  const failing = rootWithSubplan(59)
  assert.throws(() => validateFlowDefinition(failing, { engineFace: 'dag' }), (error) => {
    assert.equal(error.code, 'E_FLOW_BUDGET_NODES', 'dag 面根总量直通码')
    const violations = error.details?.violations ?? []
    const hit = violations.find((v) => v.code === 'E_FLOW_BUDGET_NODES')
    assert.ok(hit, `violations 须含 E_FLOW_BUDGET_NODES（收到 ${JSON.stringify(violations.map((v) => v.code))}）`)
    assert.ok(hit.message.includes('节点总数 65'), `消息须含总量 65（收到：${hit.message}）`)
    assert.ok(hit.message.includes('嵌套子计划 3'), `消息须含嵌套计数（收到：${hit.message}）`)
    return true
  })
  assert.equal(passing.nodes.length, 61, '对照：放行形态根层 61 节点（+ 嵌套 3 = 64）')
  assert.equal(failing.nodes.length, 62, '对照：拒绝形态根层 62 节点（+ 嵌套 3 = 65）')
})

// ===================== [C2] maxConcurrency 5 =====================

test('[C2] D-07 并发 5：缺省 DEFAULT_BUDGETS.maxConcurrency === 5；声明 5 编译过；声明 6 → E_FLOW_BUDGET_INVALID', () => {
  assert.equal(DEFAULT_BUDGETS.maxConcurrency, 5, '缺省并发 = 5（D-07）')
  assert.doesNotThrow(() => validateFlowDefinition(parallelFlow({ branches: 5, budgets: { maxConcurrency: 5 } })))
  expectBudgetInvalid(
    () => validateFlowDefinition(parallelFlow({ branches: 2, budgets: { maxConcurrency: 6 } })),
    'budgets.maxConcurrency',
  )
})

test('[C2] D-07 运行期 effective 并发 = 5：hostMaxActiveSubagents=24 注入下 5 分支真并行（executor.maxActive === 5）', { timeout: 60_000 }, async () => {
  const executor = new ControlledExecutor({ behavior: () => ({ hold: true }) })
  const harness = createRunHarness({
    flow: parallelFlow({ branches: 5, budgets: { maxConcurrency: 5 } }),
    executor,
    runId: 'caps-c2-run',
    clock: new VirtualClock(0),
    engineOptions: { hostMaxActiveSubagents: 24 },
  })
  const runPromise = harness.run()
  await executor.waitForActive(5)
  assert.equal(executor.active.size, 5, '任一 settle 前 5 个分支同时在跑（运行期 effective = 5）')
  assert.equal(executor.maxActive, 5, '执行器层面 5 分支同时在跑')
  for (const nodeId of ['p1', 'p2', 'p3', 'p4', 'p5']) executor.release(nodeId)
  const result = await runPromise
  assert.equal(result.status, 'succeeded', '5 分支 + join 全部成功')
  assert.equal(executor.maxActive, 5, '全程 maxActive 恰为 5（第 6 分支不存在，本用例只有 5 分支）')
})

// ===================== [C3] 时间两帽边界（B2′：缺省不动，声明即可达） =====================

test('[C3] D-07 maxRunMs 4h 帽：14_400_000 恰达过；14_400_001 → E_FLOW_BUDGET_INVALID；缺省 maxWallClockMs 仍 120_000（B2′）', () => {
  assert.doesNotThrow(
    () => validateFlowDefinition({ ...chainFlow(1), budgets: { maxRunMs: 14_400_000 } }),
    '恰达 4h 放行',
  )
  expectBudgetInvalid(
    () => validateFlowDefinition({ ...chainFlow(1), budgets: { maxRunMs: 14_400_001 } }),
    'budgets.maxRunMs',
  )
  assert.equal(DEFAULT_BUDGETS.maxWallClockMs, 120_000, 'B2′：时间缺省保持 120_000（快速失败语义不变）')
})

test('[C3] D-07 nodeTimeoutMs 20min 帽：1_200_000 恰达过；1_200_001 → E_FLOW_BUDGET_INVALID；缺省 defaultNodeTimeoutMs 仍 30_000（B2′）', () => {
  assert.doesNotThrow(
    () => validateFlowDefinition({ ...chainFlow(1), budgets: { nodeTimeoutMs: 1_200_000 } }),
    '恰达 20min 放行',
  )
  expectBudgetInvalid(
    () => validateFlowDefinition({ ...chainFlow(1), budgets: { nodeTimeoutMs: 1_200_001 } }),
    'budgets.nodeTimeoutMs',
  )
  assert.equal(DEFAULT_BUDGETS.defaultNodeTimeoutMs, 30_000, 'B2′：单节点超时缺省保持 30_000')
  // defaults 声明路径同帽
  assert.doesNotThrow(() => validateFlowDefinition(chainFlow(1, { defaults: { nodeTimeoutMs: 1_200_000 } })))
})

test('[C3] D-07 节点级 config.timeoutMs=1_200_000 恰达过（session 执行超时帽）；human_gate 裁决等待窗仍豁免（24h 放行）', () => {
  const withTimeout = chainFlow(1)
  withTimeout.nodes[1] = {
    ...sessionNode('c1'),
    config: { executor: 'default', timeoutMs: 1_200_000 },
  }
  assert.doesNotThrow(() => validateFlowDefinition(withTimeout), 'session 节点 timeoutMs 恰达 20min 放行')
  const gateFlow = {
    id: 'caps-gate-window',
    title: 'caps-gate-window',
    dslVersion: '0.1',
    nodes: [startNode(), gateNode('g', { timeoutMs: 24 * 60 * 60 * 1000 }), endNode()],
    edges: [
      { from: 'start', to: 'g' },
      { from: 'g', to: 'end' },
    ],
  }
  assert.doesNotThrow(() => validateFlowDefinition(gateFlow), 'human_gate timeoutMs 是裁决等待窗（24h），不受执行超时硬帽约束')
})

// ===================== [C4] 缺省 == 硬帽等式（mutation M3 锚） =====================

test('[C4] D-07 等式：DEFAULT_BUDGETS.maxNodes === HB7_HARD_CAPS.maxNodes === 64；DEFAULT_BUDGETS.maxConcurrency === HB7_HARD_CAPS.maxConcurrency === HB7_MAX_CONCURRENCY === 5；maxRetriesTotal 16 不变', () => {
  assert.equal(HB7_HARD_CAPS.maxNodes, 64, 'HB-7 硬帽 maxNodes = 64（D-07）')
  assert.equal(HB7_HARD_CAPS.maxWallClockMs, 14_400_000, 'HB-7 硬帽 maxWallClockMs = 4h（D-07）')
  assert.equal(HB7_HARD_CAPS.defaultNodeTimeoutMs, 1_200_000, 'HB-7 硬帽 defaultNodeTimeoutMs = 20min（D-07）')
  assert.equal(HB7_HARD_CAPS.maxRetriesTotal, 16, 'maxRetriesTotal 16 不变（D-07 明确不动）')
  assert.equal(HB7_MAX_CONCURRENCY, 5, 'HB7_MAX_CONCURRENCY = 5（D-07）')
  assert.equal(HB7_HARD_CAPS.maxConcurrency, 5)
  assert.equal(DEFAULT_BUDGETS.maxNodes, HB7_HARD_CAPS.maxNodes, '缺省 maxNodes 与硬帽同值（测试强制缺省==帽）')
  assert.equal(DEFAULT_BUDGETS.maxConcurrency, HB7_HARD_CAPS.maxConcurrency, '缺省 maxConcurrency 与硬帽同值')
})

// ===================== [C5] 运行期高水位/上限 =====================

test('[C5] D-07 上限不突破：6 分支声明 maxConcurrency=5 → 前 5 个 hold 时在跑恰 5、第 6 分支未被准入；全程 maxActive === 5；最终 6 分支全部完成', { timeout: 60_000 }, async () => {
  // p1..p5 hold 住；p6 一旦被准入立即成功返回（行为只在被准入后才调用）
  const executor = new ControlledExecutor({
    behavior: (args) => (args.node.id === 'p6' ? { output: { branch: 6 } } : { hold: true }),
  })
  const harness = createRunHarness({
    flow: parallelFlow({ branches: 6, budgets: { maxConcurrency: 5 } }),
    executor,
    runId: 'caps-c5-run',
    clock: new VirtualClock(0),
    engineOptions: { hostMaxActiveSubagents: 24 },
  })
  const runPromise = harness.run()
  // 前 5 个分支 hold 住后：第 6 个不得被准入（在跑数恰 5，不涨到 6）
  await executor.waitForActive(5)
  assert.equal(executor.active.size, 5, '5 个分支 hold 时在跑恰 5（第 6 分支须排队）')
  assert.equal(executor.call('p6'), null, 'p6 尚未被调度（调用记录为空 = 未准入）')
  assert.ok(executor.maxActive <= 5, `maxActive 不得超 5（收到 ${executor.maxActive}）`)
  // 释放前 5 个 → 第 6 个被准入并立即完成 → join → end
  for (const nodeId of ['p1', 'p2', 'p3', 'p4', 'p5']) executor.release(nodeId)
  const result = await runPromise
  assert.equal(result.status, 'succeeded', '6 分支 + join 最终全部成功（上限只限同时在跑，不限总量）')
  assert.ok(executor.maxActive <= 5, `全程 maxActive ≤ 5（收到 ${executor.maxActive}）`)
  assert.ok(executor.startLog.some((entry) => entry.nodeId === 'p6'), '第 6 分支最终确实被执行（排队后准入）')
})
