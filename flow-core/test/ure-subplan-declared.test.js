/**
 * URE/T-U07b 阶段 1（声明式子计划引擎递归执行——成功路径回归锁）。
 *
 * 范围（阶段 1，lead-brief-resume.md §2）：只锁「父节点 await 子计划成功」的最小闭环与账本事实：
 *   [U-01] 成功路径：plan/opened 载荷（D5）→ 子层事件携带 path/planId → plan/closed → path/ended →
 *          父 node/settled.output = combine 合成结果 → run/ended；账本全序（plan/opened < 子 node/start <
 *          plan/closed < 父 node/settled < run/ended）+ validateLedgerPathOrder 离线校验通过。
 *   [U-02] 声明期隔离（dag 面）：无 subplan 的 dag 面 run 不落任何 plan/* 事件、tree.children 为空、
 *          事件名序列去掉 dag 专属观测事件（scope/check、verify/*、path/ended）后与 flow 面 run
 *          逐字一致（`flow_*` 面行为零变化由既有 662 基线锁住）。
 *   [U-35] 返回契约三键（`docs/16` U-R01a）：returnContractOf(dag 结果) = 恰 {runId,status,tree}；
 *          tree.children[0].result = 子计划 end 值（path 寻址结果）。
 *   [U-36] 嵌套两层：孙计划 '/lead/mid' 先于父计划 '/lead' 收口（plan/closed 序），
 *          父树 children[0].children[0] 逐层可达；depth 递增。
 *   [U-37] combine:'child'：父节点输出 = 子计划 end 值（契约里 result 字段）。
 *
 * 阶段 2（Lead 裁定 2026-12-13，本文件追加）：F-1 裁定 a 落地（子计划路径唯一收口事件 = plan/closed，
 *   删 path/ended 双写与测试豁免；全部用例零违例断言）+ 子失败三形状（U-36b/c/d/e：fail / degrade /
 *   ask 同调用内 approve→degrade、reject→fail / ask 拿不到裁决 → 父 waiting + run SUSPENDED +
 *   resume() → E_GATE_RESUME_UNSUPPORTED）+ run 级取消（D12 单层/嵌套：子 plan/closed{cancelled}
 *   先于父 node/settled，孙先父后）+ 作用域拒绝（D8-a/b/c：allot 划拨为零 / maxNodes 不足 →
 *   不落 plan/opened 按 onChildFailed 收口 E_SCOPE_EXHAUSTED；depthLimit 耗尽 → E_SCOPE_DEPTH）。
 *
 * 阶段 3a（Lead 派发 2026-12-13；本文件追加 [P-1]–[P-6]）：{{parent.*}} 端到端（bridge prompt 渲染）、
 *   墙钟 / 卡死收口（closedReason 归因 + 错误码分判）、plan/closed.spent 如实、子帧审计字段、
 *   根表隔离同名节点 id 回归。阶段 3b 不做（见 tmp/ure-t-u07b/impl/PROGRESS.md）：flow_* 面对拍脚本、
 *   沙箱副本 mutation、证据 README。
 */
import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { FlowEngine, SimulatedCrash, createEngine, validateFlowDefinition } from '../index.js'
import { createMemoryJournal } from '../src/journal.js'
import { validateLedgerPathOrder } from '../src/journal.js'
import { JOURNAL_EVENT } from '../src/journal.js'
import { FakeSessionExecutor, createBridgeExecutor } from '../src/executors.js'
import { FlowError } from '../src/errors.js'
import { VirtualClock } from '../src/clock.js'
import { flowDef, sessionNode } from './m1-helpers.mjs'

/** @typedef {import('../src/engine.js').FlowEngine} FlowEngine */

/** 单一自足节点 id 表：root 层 `lead`，外层计划 `mid`，内层计划 `w`。 */
function childPlan({ workerId = 'w', endValue } = {}) {
  return {
    mode: 'declared',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode(workerId),
      { id: 'end', type: 'end', title: 'end', ...(endValue !== undefined ? { config: { value: endValue } } : {}) },
    ],
    edges: [
      { from: 'start', to: workerId },
      { from: workerId, to: 'end' },
    ],
  }
}

function rootDef(subplan, leadConfig = {}) {
  return flowDef({
    id: 'ure-subplan-declared',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('lead', { config: { subplan, ...leadConfig } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'lead' },
      { from: 'lead', to: 'end' },
    ],
  })
}

function makeHarness(def, { engineFace = 'dag', runId = 'r-subplan', behaviors = {}, runOptions = {} } = {}) {
  const compiled = validateFlowDefinition(def, { engineFace })
  const journal = createMemoryJournal({ runId, recordVersion: 2 })
  const exec = new FakeSessionExecutor({ behaviors })
  const engine = new FlowEngine({ executors: { default: exec, session: exec }, clock: new VirtualClock(0, 10) })
  return { compiled, journal, engine, runId }
}

const entryEvent = (entry) => entry.event
const seqOf = (entry) => entry.seq
const findEntry = (entries, event, predicate = () => true) =>
  entries.find((entry) => entry.event === event && predicate(entry)) ?? null

// ---------------------------------------------------------------------------
// [U-01] 成功路径：父节点 await 子计划；账本时序 + 计划生命周期 + 父输出合成（combine:'own' 缺省）。
// ---------------------------------------------------------------------------
test('[U-01] 声明式子计划成功路径：父节点 await 子计划，账本按 plan/opened → 子层 → plan/closed（唯一收口）→ 父 settled → 根 path/ended 收口', { timeout: 60_000 }, async () => {
  const def = rootDef(childPlan({ endValue: 'W-DONE' }))
  const { compiled, journal, engine, runId } = makeHarness(def, {
    behaviors: {
      lead: { kind: 'ok', output: { note: 'own-lead' } },
      w: { kind: 'ok', output: { text: 'W-DONE' } },
    },
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded')
  assert.equal(result.nodes.lead.status, 'succeeded')
  assert.equal(result.nodes.w, undefined, '子计划节点不进父层 nodes 投影')

  const entries = journal.snapshot()
  // —— 计划生命周期存在性与载荷（设计 §2-3 D5；F-1 裁定 a：子计划路径恰一个收口事件 = plan/closed）——
  const planOpened = findEntry(entries, JOURNAL_EVENT.PLAN_OPENED)
  const planClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED)
  const rootPathEnded = findEntry(entries, JOURNAL_EVENT.PATH_ENDED, (e) => e.payload?.path === '/')
  const runEnded = findEntry(entries, JOURNAL_EVENT.RUN_ENDED)
  assert.ok(planOpened, '须落 plan/opened')
  assert.ok(planClosed, '须落 plan/closed')
  assert.ok(rootPathEnded, '根路径 / 的 path/ended 须落账（run/ended 之前的 T-U31 收口，保持不变）')
  assert.ok(runEnded, '须落 run/ended')
  assert.equal(
    findEntry(entries, JOURNAL_EVENT.PATH_ENDED, (e) => e.payload?.path === '/lead'),
    null,
    'F-1 裁定 a（Lead 2026-12-13）：子计划路径不写 path/ended——validateLedgerPathOrder 把 close(p) 定为首条 plan/closed|path/ended，双写第二条必报 EVENT_AFTER_CLOSE',
  )
  assert.equal(rootPathEnded.payload.status, 'succeeded')

  assert.equal(planOpened.payload.path, '/lead')
  assert.equal(planOpened.payload.parentPath, '/')
  assert.equal(planOpened.payload.planId, 'lead#1')
  assert.equal(planOpened.payload.parentNodeId, 'lead')
  assert.equal(planOpened.payload.attempt, 1)
  assert.equal(planOpened.payload.origin, 'declared')
  assert.equal(planOpened.payload.depth, 1)
  assert.equal(typeof planOpened.payload.planDigest, 'string')
  assert.notEqual(planOpened.payload.planDigest, '')
  assert.equal(planOpened.payload.share, 1)
  assert.deepEqual(planOpened.payload.ownOutput, { note: 'own-lead' })
  assert.deepEqual(planOpened.payload.toolsAllowed, [], 'dag 面未声明 grants → 派生白名单 = 空数组（T-U28 语义：空闭集）')
  assert.ok('scopeSnapshot' in planOpened.payload)

  // —— A2（Lead 裁定）：planNodes 子计划节点清单（声明顺序、恰三键、不含 prompt/模板原文）——
  assert.deepEqual(
    planOpened.payload.planNodes,
    [
      { id: 'start', type: 'start', title: 'start' },
      { id: 'w', type: 'session', title: 'w' },
      { id: 'end', type: 'end', title: 'end' },
    ],
  )
  for (const planNode of planOpened.payload.planNodes) {
    assert.deepEqual(Object.keys(planNode).sort(), ['id', 'title', 'type'])
    assert.equal('prompt' in planNode, false, 'planNodes 不得含 prompt')
  }

  assert.equal(planClosed.payload.path, '/lead')
  assert.equal(planClosed.payload.planId, 'lead#1')
  assert.equal(planClosed.payload.status, 'succeeded')
  assert.deepEqual(planClosed.payload.childPaths, [])
  assert.equal(planClosed.payload.closedReason, 'completed')

  assert.equal(rootPathEnded.payload.status, 'succeeded')

  // —— 全序（设计 §2 时序；F-1 后：plan/opened < 子 node/start < plan/closed < 父 node/settled
  //    < 根 path/ended < run/ended）——
  const childStart = findEntry(entries, JOURNAL_EVENT.NODE_START, (e) => e.payload?.nodeId === 'w')
  const leadSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'lead')
  assert.ok(childStart, '子层节点须有 node/start')
  assert.ok(leadSettled, '父节点须有 node/settled')
  assert.ok(seqOf(planOpened) < seqOf(childStart), 'plan/opened 必须先于子层 node/start')
  assert.ok(seqOf(childStart) < seqOf(planClosed), '子层 node/start 必须先于 plan/closed')
  assert.ok(seqOf(planClosed) < seqOf(leadSettled), 'plan/closed 必须先于父 node/settled')
  assert.ok(seqOf(leadSettled) < seqOf(runEnded), '父 node/settled 必须先于 run/ended')
  assert.ok(seqOf(leadSettled) < seqOf(rootPathEnded), '父 node/settled 必须先于根 path/ended')
  assert.ok(seqOf(rootPathEnded) < seqOf(runEnded), '根 path/ended 必须先于 run/ended（T-U31 收口序）')

  // —— URE 审计字段（T-U31）：子层事件带 path/planId；根层事件 planId 为 null ——
  assert.equal(childStart.payload.path, '/lead')
  assert.equal(childStart.payload.planId, 'lead#1')
  const leadStart = findEntry(entries, JOURNAL_EVENT.NODE_START, (e) => e.payload?.nodeId === 'lead')
  assert.equal(leadStart.payload.path, '/')
  assert.equal(leadStart.payload.planId, null)

  // —— 父节点收口输出 = combine('own') 合成结果（子契约进 child 键）——
  assert.deepEqual(Object.keys(leadSettled.payload.output).sort(), ['child', 'note'])
  assert.equal(leadSettled.payload.output.note, 'own-lead')
  assert.deepEqual(Object.keys(leadSettled.payload.output.child).sort(), ['runId', 'status', 'tree'])
  assert.equal(leadSettled.payload.output.child.runId, runId)
  assert.equal(leadSettled.payload.output.child.status, 'succeeded')

  // —— 计划树条目（9 键；docs/16 U-R01c）——
  const childTree = result.tree.children[0]
  assert.deepEqual(Object.keys(childTree).sort(), ['children', 'depth', 'nodeCount', 'path', 'result', 'runId', 'status', 'terminalCounts', 'unreached'])
  assert.equal(childTree.runId, runId)
  assert.equal(childTree.path, '/lead')
  assert.equal(childTree.depth, 1)
  assert.equal(childTree.status, 'succeeded')
  assert.equal(childTree.nodeCount, 3)
  assert.deepEqual(childTree.terminalCounts, { succeeded: 3, failed: 0, skipped: 0 })
  assert.equal(childTree.unreached, 0)
  assert.deepEqual(childTree.children, [])
  assert.equal(childTree.result, 'W-DONE')

  // —— 账本 path 合法序离线校验（docs/20 AI-4；T-U02 交付的纯函数）——
  // F-1 裁定 a 落地后无任何豁免：子计划路径恰一个收口事件（plan/closed），全部违规必须为零。
  const ledger = validateLedgerPathOrder(entries)
  assert.equal(ledger.ok, true, `path 序校验须通过：${JSON.stringify(ledger.violations)}`)
  assert.equal(ledger.violations.length, 0, `path 序违规必须为零：${JSON.stringify(ledger.violations)}`)
})

// ---------------------------------------------------------------------------
// [U-02] 声明期隔离：无 subplan 的 dag 面 run 与 flow 面事件序列逐字一致（零新语义泄漏）。
// ---------------------------------------------------------------------------
test('[U-02] 无 subplan 的 dag 面 run：事件名序列与 flow 面完全一致，零 plan/* 事件，tree.children 空', { timeout: 60_000 }, async () => {
  const def = rootDef(undefined)
  const nodes = [
    { id: 'start', type: 'start', title: 'start' },
    sessionNode('a', { config: { prompt: 'A' } }),
    { id: 'end', type: 'end', title: 'end' },
  ]
  const linear = flowDef({ id: 'ure-subplan-plain', nodes, edges: [{ from: 'start', to: 'a' }, { from: 'a', to: 'end' }] })

  const flowFace = makeHarness(linear, { engineFace: 'flow', runId: 'r-flow-face', behaviors: { a: { kind: 'ok', output: { text: 'A' } } } })
  const flowResult = await flowFace.engine.run(flowFace.compiled, { runId: flowFace.runId, journal: flowFace.journal, engineFace: 'flow' })
  assert.equal(flowResult.status, 'succeeded')

  const dagFace = makeHarness(linear, { engineFace: 'dag', runId: 'r-dag-face', behaviors: { a: { kind: 'ok', output: { text: 'A' } } } })
  const dagResult = await dagFace.engine.run(dagFace.compiled, { runId: dagFace.runId, journal: dagFace.journal, engineFace: 'dag' })
  assert.equal(dagResult.status, 'succeeded')

  const flowEvents = flowFace.journal.snapshot().map(entryEvent)
  const dagEvents = dagFace.journal.snapshot().map(entryEvent)
  // dag 面既有 T-U16/U18/U31 观测事件（scope/check、verify/started、verify/result、path/ended）
  // 是设计内新增语义，不算「新语义泄漏」；去掉后生命周期序列必须与 flow 面逐字一致。
  const DAG_ONLY_EVENT_NAMES = new Set(['scope/check', 'verify/started', 'verify/result', 'path/ended'])
  const dagCoreEvents = dagEvents.filter((name) => !DAG_ONLY_EVENT_NAMES.has(name))
  assert.deepEqual(dagCoreEvents, flowEvents, '无 subplan 的 dag 面（去 dag 专属观测事件后）与 flow 面事件名序列必须逐字一致')
  // plan/*（计划生命周期）必须为零；path/ended 是 T-U31 根路径收口事件，dag 面无 subplan 也合法落账。
  assert.equal(dagEvents.some((name) => name === JOURNAL_EVENT.PLAN_OPENED || name === JOURNAL_EVENT.PLAN_CLOSED), false)
  assert.deepEqual(dagResult.tree.children, [])
  assert.equal(dagResult.tree.nodeCount, 3)
  assert.ok(dagResult.tree, 'dag 面结果带 tree（flow 面不带）')
  assert.equal(flowResult.tree, undefined)
})

// ---------------------------------------------------------------------------
// [U-35] 返回契约三键（docs/16 U-R01a）：returnContractOf 恰 {runId,status,tree}；子层 result 可寻址。
// ---------------------------------------------------------------------------
test('[U-35] 返回契约：returnContractOf(dag 结果) 恰三键 {runId,status,tree}，tree.children[0].result 为子计划 end 值', { timeout: 60_000 }, async () => {
  const { returnContractOf } = await import('../src/engine.js')
  const def = rootDef(childPlan({ endValue: 'CHILD-END' }))
  const { compiled, journal, engine, runId } = makeHarness(def, {
    behaviors: {
      lead: { kind: 'ok', output: { note: 'own-lead' } },
      w: { kind: 'ok', output: { text: 'W-DONE' } },
    },
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded')
  const contract = returnContractOf(result)
  assert.deepEqual(Object.keys(contract).sort(), ['runId', 'status', 'tree'])
  assert.equal(contract.runId, runId)
  assert.equal(contract.status, 'succeeded')
  assert.equal(contract.tree.children[0].path, '/lead')
  assert.equal(contract.tree.children[0].result, 'CHILD-END')
})

// ---------------------------------------------------------------------------
// [U-36] 嵌套两层：孙计划先于父计划收口；父树 children 逐层可达；depth 递增；path 序校验通过。
// ---------------------------------------------------------------------------
test('[U-36] 嵌套两层递归：孙计划 /lead/mid 先于父计划 /lead 收口，父树 children[0].children[0] 可达', { timeout: 60_000 }, async () => {
  const inner = childPlan({ workerId: 'w', endValue: 'INNER-END' })
  const outer = {
    mode: 'declared',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('mid', { config: { subplan: inner } }),
      { id: 'end', type: 'end', title: 'end', config: { value: 'OUTER-END' } },
    ],
    edges: [
      { from: 'start', to: 'mid' },
      { from: 'mid', to: 'end' },
    ],
  }
  const def = rootDef(outer)
  const { compiled, journal, engine, runId } = makeHarness(def, {
    behaviors: {
      lead: { kind: 'ok', output: { note: 'own-root' } },
      mid: { kind: 'ok', output: { note: 'own-mid' } },
      w: { kind: 'ok', output: { text: 'W-DONE' } },
    },
    runOptions: { maxSessionDepth: 5 },
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag', maxSessionDepth: 5 })
  assert.equal(result.status, 'succeeded')

  const entries = journal.snapshot()
  const innerClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED, (e) => e.payload?.path === '/lead/mid')
  const outerClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED, (e) => e.payload?.path === '/lead')
  assert.ok(innerClosed, '孙计划须有 plan/closed')
  assert.ok(outerClosed, '父计划须有 plan/closed')
  assert.ok(seqOf(innerClosed) < seqOf(outerClosed), '孙计划必须先于父计划收口')
  assert.deepEqual(outerClosed.payload.childPaths, ['/lead/mid'])

  const outerTree = result.tree.children[0]
  assert.equal(outerTree.path, '/lead')
  assert.equal(outerTree.depth, 1)
  assert.equal(outerTree.children.length, 1)
  const innerTree = outerTree.children[0]
  assert.equal(innerTree.path, '/lead/mid')
  assert.equal(innerTree.depth, 2)
  assert.equal(innerTree.result, 'INNER-END')
  assert.equal(outerTree.result, 'OUTER-END')

  // 嵌套账本 path 序离线校验（F-1 裁定 a 落地后无任何豁免）。
  const ledger = validateLedgerPathOrder(entries)
  assert.equal(ledger.ok, true, `path 序校验须通过：${JSON.stringify(ledger.violations)}`)
  assert.equal(ledger.violations.length, 0, `path 序违规必须为零：${JSON.stringify(ledger.violations)}`)
})

// ---------------------------------------------------------------------------
// [U-37] combine:'child'：父节点最终输出 = 子计划 end 值。
// ---------------------------------------------------------------------------
test('[U-37] combine child：父节点 node/settled.output = 子计划 end 值（不包 own/child 键）', { timeout: 60_000 }, async () => {
  const def = rootDef(childPlan({ endValue: 'CHILD-DIRECT' }), { outputPolicy: { combine: 'child' } })
  const { compiled, journal, engine, runId } = makeHarness(def, {
    behaviors: {
      lead: { kind: 'ok', output: { note: 'own-lead' } },
      w: { kind: 'ok', output: { text: 'W-DONE' } },
    },
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded')
  const leadSettled = findEntry(journal.snapshot(), JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'lead')
  assert.equal(leadSettled.payload.output, 'CHILD-DIRECT')
})

// ---------------------------------------------------------------------------
// [A1] 根表隔离（Lead 裁定，阶段 1 追加）：status() 的根层 nodes 只由根层事件构成——
// 子层 start/end 同名节点不污染根表（凭空节点 / 状态改写 / stats 计数）；
// 根层 nodes 形状与「同一流程去掉 subplan」一致。附带 A3：真实账本样本落盘。
// ---------------------------------------------------------------------------
const nodeShape = (nodes) => nodes.map((n) => ({ id: n.id, type: n.type, label: n.label, status: n.status, attempts: n.attempts }))

test('[A1] 根表隔离：status() 根 nodes 只含根层节点，根 start 不被子层同名节点改写，形状与无 subplan 流程一致；并落真实账本样本（A3）', { timeout: 60_000 }, async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ure-subplan-a1-'))
  const plainDir = fs.mkdtempSync(path.join(os.tmpdir(), 'ure-subplan-a1-plain-'))
  try {
    const journalDir = path.join(dir, 'runs')
    const runId = 'R-U07B-A1'
    const executor = new FakeSessionExecutor({
      behaviors: {
        lead: { kind: 'ok', output: { note: 'own-lead' } },
        w: { kind: 'ok', output: { text: 'W-DONE' } },
      },
    })
    const engine = new FlowEngine({ executors: { default: executor, session: executor }, clock: new VirtualClock(0, 10) })
    const compiled = validateFlowDefinition(rootDef(childPlan({ endValue: 'W-DONE' })), { engineFace: 'dag' })
    const result = await engine.run(compiled, { runId, journalDir, engineFace: 'dag' })
    assert.equal(result.status, 'succeeded')

    // —— 子层事件确实在同一本账本里（前提成立：不隔离就必然污染根表）——
    const rawLines = fs.readFileSync(path.join(journalDir, `${runId}.jsonl`), 'utf8')
    const allEntries = rawLines.trim().split('\n').map((line) => JSON.parse(line))
    assert.ok(allEntries.some((e) => e.event === 'node/start' && e.payload?.path === '/lead'), '子层 node/start 须在账本中')
    assert.ok(allEntries.some((e) => e.event === 'node/start' && e.payload?.nodeId === 'w'), '子层 w 须有 node/start')

    // —— 根表隔离后的 status() 读面 ——
    const adapter = createEngine({ executor })
    const snapshot = await adapter.status({ runId, storageDir: dir })
    assert.equal(snapshot.status, 'succeeded')
    assert.deepEqual(snapshot.nodes.map((n) => n.id), ['start', 'lead', 'end'], '根表只含根层节点（子层 w 不出现）')
    const rootNode = snapshot.nodes.find((n) => n.id === 'start')
    assert.equal(rootNode.attempts, 1, '根 start 不被子层同名 node/start 改写 attempt')
    assert.equal(rootNode.status, 'succeeded', '根 start 状态不被子层同名节点改写')
    assert.equal(snapshot.stats.nodeExecutions, 6, 'stats.nodeExecutions 用整本账本（根 3 + 子层 start/w/end 3）——dag 面预算为根总量口径 U-R04a')
    assert.equal(snapshot.lastSeq, allEntries[allEntries.length - 1].seq, 'lastSeq = 账本尾序号（完整性/新鲜度读面，整本口径）')

    // —— 对照组：同一流程去掉 subplan，根 nodes 形状一致（id/type/label/status/attempts）——
    const plainRunId = 'R-U07B-A1-PLAIN'
    const plainExecutor = new FakeSessionExecutor({ behaviors: { lead: { kind: 'ok', output: { note: 'own-lead' } } } })
    const plainEngine = new FlowEngine({ executors: { default: plainExecutor, session: plainExecutor }, clock: new VirtualClock(0, 10) })
    const plainCompiled = validateFlowDefinition(rootDef(undefined), { engineFace: 'dag' })
    const plainResult = await plainEngine.run(plainCompiled, { runId: plainRunId, journalDir: path.join(plainDir, 'runs'), engineFace: 'dag' })
    assert.equal(plainResult.status, 'succeeded')
    const plainSnapshot = await adapter.status({ runId: plainRunId, storageDir: plainDir })
    assert.deepEqual(nodeShape(snapshot.nodes), nodeShape(plainSnapshot.nodes), '递归 run 与无 subplan run 的根 nodes 形状一致')

    // —— A3：真实账本样本落盘（面板节点树任务的夹具源；成功路径 + planNodes 载荷）——
    const implDir = path.resolve(process.cwd(), '..', '..', 'tmp', 'ure-t-u07b', 'impl')
    fs.mkdirSync(implDir, { recursive: true })
    fs.copyFileSync(path.join(journalDir, `${runId}.jsonl`), path.join(implDir, 'sample-journal.jsonl'))
    assert.ok(fs.statSync(path.join(implDir, 'sample-journal.jsonl')).size > 0, '样本账本非空')
    assert.ok(fs.readFileSync(path.join(implDir, 'sample-journal.jsonl'), 'utf8').includes('plan/opened'))
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
    fs.rmSync(plainDir, { recursive: true, force: true })
  }
})

// ---------------------------------------------------------------------------
// [A1b] Lead 读码修正（2026-12-13）：run 级读面用整本账本——只有子层门 pending 时
// status() 必须算 suspended、gates 必须能看到子层门；lastSeq 恒为账本尾序号。
// ---------------------------------------------------------------------------
/** 永远 pending 的审批端口（子层门挂起，run 以 suspended 返回）。仿 ure-return-contract.test.js。 */
function pendingApprovalPort() {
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

/** 子计划带人工门：start → g(human_gate) → end。 */
function gateChildPlan() {
  return {
    mode: 'declared',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      { id: 'g', type: 'human_gate', title: 'g', config: { prompt: '是否批准子计划？', timeoutMs: 3_600_000 } },
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'g' },
      { from: 'g', to: 'end' },
    ],
  }
}

test('[A1b] 子层门挂起：status() = suspended（任一层 pending gate）、gates 可见子层门、lastSeq = 账本尾序号', { timeout: 60_000 }, async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ure-subplan-a1b-'))
  try {
    const journalDir = path.join(dir, 'runs')
    const runId = 'R-U07B-A1B'
    const executor = new FakeSessionExecutor({
      behaviors: { lead: { kind: 'ok', output: { note: 'own-lead' } } },
    })
    const engine = new FlowEngine({ executors: { default: executor, session: executor }, clock: new VirtualClock(0, 10) })
    const compiled = validateFlowDefinition(rootDef(gateChildPlan()), { engineFace: 'dag' })
    const result = await engine.run(compiled, {
      runId,
      journalDir,
      engineFace: 'dag',
      approvalPort: pendingApprovalPort(),
    })
    assert.equal(result.status, 'suspended', `前置：子层门挂起（收到 ${JSON.stringify(result.error ?? null)}）`)

    const rawLines = fs.readFileSync(path.join(journalDir, `${runId}.jsonl`), 'utf8')
    const allEntries = rawLines.trim().split('\n').map((line) => JSON.parse(line))
    assert.ok(allEntries.some((e) => e.event === 'gate/opened' && e.payload?.path === '/lead'), '子层门事件带子 path 落账')
    const childGateWaiting = allEntries.filter((e) => e.payload?.path === '/lead')
    assert.ok(childGateWaiting.length > 0, '子层事件存在于账本')

    const adapter = createEngine({ executor })
    const snapshot = await adapter.status({ runId, storageDir: dir })
    assert.equal(snapshot.status, 'suspended', '只有子层门 pending 时 status 必须判 suspended（挂起判定看全部层）')
    assert.ok(Array.isArray(snapshot.gates) && snapshot.gates.length === 1, `gates 须能看到子层待办门（收到 ${JSON.stringify(snapshot.gates ?? null)}）`)
    assert.equal(snapshot.gates[0].nodeId, 'g')
    assert.equal(snapshot.lastSeq, allEntries[allEntries.length - 1].seq, 'lastSeq = 账本尾序号（含子层事件在末尾的情形）')
    assert.ok(snapshot.lastSeq >= Math.max(...childGateWaiting.map((e) => e.seq)), 'lastSeq 不得被根层过滤截断')
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

// ---------------------------------------------------------------------------
// 阶段 2（Lead 2026-12-11 裁定后任务书）：F-1 裁定 a 落地后的 子失败三形状（U-36）/
// run 级取消（D12）/ 作用域拒绝（D8）。
// ---------------------------------------------------------------------------

/** 同调用内即裁决的审批端口（ask 门裁决用；decision ∈ approve|reject）。 */
function decidedApprovalPort(decision) {
  return {
    available: () => true,
    async request() {
      return { kind: 'decision', decision, source: 'human', ref: `APR-ASK-${decision}` }
    },
    mint() {},
    verifyRef() {
      return { valid: false, reason: 'unknown approvalRef' }
    },
  }
}

const assertLedgerClean = (entries, label) => {
  const ledger = validateLedgerPathOrder(entries)
  assert.equal(ledger.ok, true, `${label}：path 序校验须通过：${JSON.stringify(ledger.violations)}`)
  assert.equal(ledger.violations.length, 0, `${label}：path 序违规必须为零：${JSON.stringify(ledger.violations)}`)
}

test('[U-36b] 子失败 fail 形状：plan/closed{failed,node-failed} 唯一收口（无子 path/ended）→ 父 node/settled failed，error.details 带 childFailure/policy/statusDetail', { timeout: 60_000 }, async () => {
  const def = rootDef(childPlan())
  const { compiled, journal, engine, runId } = makeHarness(def, {
    behaviors: {
      lead: { kind: 'ok', output: { note: 'own-lead' } },
      w: { kind: 'error', code: 'E_SESSION_FAILED', message: 'w 会话失败' },
    },
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'failed')
  assert.equal(result.nodes.lead.status, 'failed')

  const entries = journal.snapshot()
  const planClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED)
  assert.ok(planClosed, '须落 plan/closed')
  assert.equal(planClosed.payload.path, '/lead')
  assert.equal(planClosed.payload.status, 'failed')
  assert.equal(planClosed.payload.closedReason, 'node-failed')
  assert.equal(planClosed.payload.error.code, 'E_SESSION_FAILED')
  assert.equal(findEntry(entries, JOURNAL_EVENT.PATH_ENDED, (e) => e.payload?.path === '/lead'), null, 'F-1：子计划路径不写 path/ended')
  assert.equal(findEntry(entries, JOURNAL_EVENT.PLAN_OPENED) === null, false, '前置：plan/opened 已落（失败发生在子层执行期，非开计划前）')

  const leadSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'lead')
  assert.equal(leadSettled.payload.status, 'failed')
  assert.equal(leadSettled.payload.error.code, 'E_SESSION_FAILED', '子错误码经 resolveChildFailure 唯一实现透传到父收口')
  assert.equal(leadSettled.payload.error.details.childFailure.code, 'E_SESSION_FAILED')
  assert.equal(leadSettled.payload.error.details.childFailure.childPath, '/lead')
  assert.equal(leadSettled.payload.error.details.childFailure.childStatus, 'failed')
  assert.equal(leadSettled.payload.error.details.childFailure.childRunId, runId)
  assert.equal(leadSettled.payload.error.details.policy, 'fail')
  assert.equal(leadSettled.payload.error.details.statusDetail, 'child-failed')

  assertLedgerClean(entries, 'U-36b')
})

test('[U-36c] 子失败 degrade 形状：父 node/settled succeeded + statusDetail degraded + childFailure 留痕；run 终态如实断言（soft-failure 机制不改）', { timeout: 60_000 }, async () => {
  const def = rootDef(childPlan(), { onChildFailed: 'degrade' })
  const { compiled, journal, engine } = makeHarness(def, {
    behaviors: {
      lead: { kind: 'ok', output: { note: 'own-lead' } },
      w: { kind: 'error', code: 'E_SESSION_FAILED', message: 'w 会话失败' },
    },
    runId: 'r-degrade',
  })
  const result = await engine.run(compiled, { runId: 'r-degrade', journal, engineFace: 'dag' })

  const entries = journal.snapshot()
  const leadSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'lead')
  assert.equal(leadSettled.payload.status, 'succeeded', 'degrade：父节点按成功收口')
  assert.equal(leadSettled.payload.statusDetail, 'degraded')
  assert.equal(leadSettled.payload.childFailure.childPath, '/lead')
  assert.equal(leadSettled.payload.childFailure.childStatus, 'failed')
  assert.equal(leadSettled.payload.childFailure.code, 'E_SESSION_FAILED')
  // run 终态：降级走既有 soft-failure 留痕（c.softFailures）→ run 落 COMPLETED_WITH_ERRORS（如实断言，不为观感改机制）。
  assert.equal(result.status, 'completed_with_errors', '如实断言：降级经既有 soft-failure 机制 → run = COMPLETED_WITH_ERRORS')
  assert.equal(result.nodes.lead.status, 'succeeded')
  assert.equal(result.error, null)

  const planClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED)
  assert.equal(planClosed.payload.status, 'failed')
  assert.equal(planClosed.payload.closedReason, 'node-failed')
  assertLedgerClean(entries, 'U-36c')
})

test('[U-36d] ask 同调用内裁决：approve → degrade 形状 / reject → fail 形状；plan/closed 先于 gate/opened，gate/opened 载荷带 subplanAsk 标记', { timeout: 60_000 }, async () => {
  for (const decision of ['approve', 'reject']) {
    const def = rootDef(childPlan(), { onChildFailed: 'ask' })
    const runId = `r-ask-${decision}`
    const { compiled, journal, engine } = makeHarness(def, {
      behaviors: {
        lead: { kind: 'ok', output: { note: 'own-lead' } },
        w: { kind: 'error', code: 'E_SESSION_FAILED', message: 'w 会话失败' },
      },
      runId,
    })
    const result = await engine.run(compiled, { runId, journal, engineFace: 'dag', approvalPort: decidedApprovalPort(decision) })
    const entries = journal.snapshot()

    const planClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED)
    const gateOpened = findEntry(entries, JOURNAL_EVENT.GATE_OPENED)
    const gateDecided = findEntry(entries, JOURNAL_EVENT.GATE_DECIDED)
    assert.ok(planClosed, `${decision}：须落 plan/closed`)
    assert.ok(gateOpened, `${decision}：ask 门须落 gate/opened`)
    assert.ok(gateDecided, `${decision}：同调用内裁决须落 gate/decided`)
    assert.ok(seqOf(planClosed) < seqOf(gateOpened), `${decision}：plan/closed 必须先于 gate/opened（先收口再问）`)
    assert.deepEqual(
      gateOpened.payload.subplanAsk,
      { childPath: '/lead', planId: 'lead#1' },
      `${decision}：gate/opened 载荷带 subplanAsk 标记（resume 预检 fail-closed 的判据）`,
    )
    assert.equal(gateDecided.payload.decision, decision)
    assert.equal(gateDecided.payload.decisionSource, 'human')

    const leadSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'lead')
    if (decision === 'approve') {
      assert.equal(result.status, 'completed_with_errors', 'approve → degrade 形状（同 U-36c：soft-failure → CWE）')
      assert.equal(leadSettled.payload.status, 'succeeded')
      assert.equal(leadSettled.payload.statusDetail, 'degraded')
      assert.equal(leadSettled.payload.childFailure.childStatus, 'failed')
    } else {
      assert.equal(result.status, 'failed', 'reject → fail 形状')
      assert.equal(leadSettled.payload.status, 'failed')
      assert.equal(leadSettled.payload.error.details.policy, 'ask', '声明策略 ask 与裁决 reject 均留痕')
      assert.equal(leadSettled.payload.error.details.childFailure.childPath, '/lead')
    }
    assertLedgerClean(entries, `U-36d-${decision}`)
  }
})

test('[U-36e] ask 拿不到裁决：父 node/settled waiting + run SUSPENDED（无 run/ended），plan 已收口；resume() → E_GATE_RESUME_UNSUPPORTED（零账本）', { timeout: 60_000 }, async () => {
  const def = rootDef(childPlan(), { onChildFailed: 'ask' })
  const { compiled, journal, engine, runId } = makeHarness(def, {
    behaviors: {
      lead: { kind: 'ok', output: { note: 'own-lead' } },
      w: { kind: 'error', code: 'E_SESSION_FAILED', message: 'w 会话失败' },
    },
    runId: 'r-ask-hold',
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag', approvalPort: pendingApprovalPort() })
  assert.equal(result.status, 'suspended', `run 须 SUSPENDED（收到 ${JSON.stringify(result.error ?? null)}）`)

  const entries = journal.snapshot()
  assert.equal(findEntry(entries, JOURNAL_EVENT.RUN_ENDED), null, '挂起非终态：无 run/ended')
  const planClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED)
  assert.ok(planClosed, 'ask 前子计划已收口（fail 事实先落账）')
  assert.equal(planClosed.payload.status, 'failed')
  const gateOpened = findEntry(entries, JOURNAL_EVENT.GATE_OPENED)
  assert.deepEqual(gateOpened.payload.subplanAsk, { childPath: '/lead', planId: 'lead#1' })

  const leadSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'lead')
  assert.equal(leadSettled.payload.status, 'waiting')
  assert.equal(leadSettled.payload.statusDetail, 'waiting-gate')
  assert.equal(leadSettled.payload.childFailure.childPath, '/lead')
  assertLedgerClean(entries, 'U-36e')

  // resume fail-closed：D11 ③ ask 门无 b 段恢复通道——预检在取锁/写事件之前拒绝，账本零新增。
  const seqBefore = journal.snapshot().length
  await assert.rejects(
    engine.resume(compiled, runId, { journal }),
    (err) => err.code === 'E_GATE_RESUME_UNSUPPORTED' && /ask/.test(err.message),
    'resume 对 ask 门挂起必须以 E_GATE_RESUME_UNSUPPORTED fail-closed',
  )
  assert.equal(journal.snapshot().length, seqBefore, 'resume 拒绝零账本写入')
})

test('[D12] run 级取消（单层）：子 plan/closed{cancelled} 早于父 node/settled，全部早于根 path/ended 与 run/ended', { timeout: 60_000 }, async () => {
  const def = rootDef(childPlan())
  const { compiled, journal, engine, runId } = makeHarness(def, {
    behaviors: {
      lead: { kind: 'ok', output: { note: 'own-lead' } },
      w: { kind: 'ok', output: { text: 'W-DONE' } },
    },
    runId: 'r-d12',
  })
  const result = await engine.run(compiled, {
    runId,
    journal,
    engineFace: 'dag',
    hooks: {
      afterNodeStart: (nodeId) => {
        if (nodeId === 'w') engine.cancel('stage2-d12', runId)
      },
    },
  })
  assert.equal(result.status, 'cancelled', `run 须 cancelled（收到 ${JSON.stringify(result.error ?? null)}）`)

  const entries = journal.snapshot()
  const planClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED)
  const leadSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'lead')
  const rootPathEnded = findEntry(entries, JOURNAL_EVENT.PATH_ENDED, (e) => e.payload?.path === '/')
  const runEnded = findEntry(entries, JOURNAL_EVENT.RUN_ENDED)
  assert.ok(planClosed && leadSettled && rootPathEnded && runEnded, 'D12 四个锚点须齐')
  assert.equal(planClosed.payload.path, '/lead')
  assert.equal(planClosed.payload.status, 'cancelled')
  assert.equal(planClosed.payload.closedReason, 'cancelled')
  assert.equal(leadSettled.payload.error.code, 'E_RUN_CANCELLED')
  assert.ok(seqOf(planClosed) < seqOf(leadSettled), '子 plan/closed 必须早于父 node/settled')
  assert.ok(seqOf(leadSettled) < seqOf(rootPathEnded), '父 node/settled 必须早于根 path/ended')
  assert.ok(seqOf(rootPathEnded) < seqOf(runEnded), '根 path/ended 必须早于 run/ended')
  assertLedgerClean(entries, 'D12')
})

test('[D12] run 级取消（嵌套两层）：孙计划 plan/closed 先于父计划，父计划先于根节点 settle', { timeout: 60_000 }, async () => {
  const inner = childPlan({ workerId: 'w', endValue: 'INNER-END' })
  const outer = {
    mode: 'declared',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('mid', { config: { subplan: inner } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'mid' },
      { from: 'mid', to: 'end' },
    ],
  }
  const def = rootDef(outer)
  const runId = 'r-d12-nested'
  const { compiled, journal, engine } = makeHarness(def, {
    behaviors: {
      lead: { kind: 'ok', output: { note: 'own-root' } },
      mid: { kind: 'ok', output: { note: 'own-mid' } },
      w: { kind: 'ok', output: { text: 'W-DONE' } },
    },
    runId,
  })
  const result = await engine.run(compiled, {
    runId,
    journal,
    engineFace: 'dag',
    maxSessionDepth: 5,
    hooks: {
      afterNodeStart: (nodeId) => {
        if (nodeId === 'w') engine.cancel('stage2-d12-nested', runId)
      },
    },
  })
  assert.equal(result.status, 'cancelled')

  const entries = journal.snapshot()
  const innerClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED, (e) => e.payload?.path === '/lead/mid')
  const outerClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED, (e) => e.payload?.path === '/lead')
  const leadSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'lead')
  const runEnded = findEntry(entries, JOURNAL_EVENT.RUN_ENDED)
  assert.ok(innerClosed && outerClosed && leadSettled && runEnded, '嵌套取消四锚点须齐')
  assert.equal(innerClosed.payload.status, 'cancelled')
  assert.equal(outerClosed.payload.status, 'cancelled')
  assert.ok(seqOf(innerClosed) < seqOf(outerClosed), '孙计划必须先于父计划收口')
  assert.ok(seqOf(outerClosed) < seqOf(leadSettled), '父计划收口必须早于根节点 settle')
  assert.ok(seqOf(leadSettled) < seqOf(runEnded), '根节点 settle 必须早于 run/ended')
  assertLedgerClean(entries, 'D12-nested')
})

test('[D8-a] allot 划拨为零拒绝：不落 plan/opened，按 onChildFailed 形状收口（默认 fail）→ 父 failed / run failed / E_SCOPE_EXHAUSTED', { timeout: 60_000 }, async () => {
  const tinyShare = { ...childPlan(), share: 0.01 }
  const def = rootDef(tinyShare)
  const { compiled, journal, engine, runId } = makeHarness(def, {
    behaviors: {
      lead: { kind: 'ok', output: { note: 'own-lead' } },
      w: { kind: 'ok', output: { text: 'W-DONE' } },
    },
    runId: 'r-d8a',
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'failed')
  const entries = journal.snapshot()
  assert.equal(findEntry(entries, JOURNAL_EVENT.PLAN_OPENED), null, 'D8：allot 拒绝不落 plan/opened')
  assert.equal(findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED), null, '无 plan/opened 即无 plan/closed')
  const leadSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'lead')
  assert.equal(leadSettled.payload.status, 'failed')
  assert.equal(leadSettled.payload.error.code, 'E_SCOPE_EXHAUSTED')
  assert.equal(leadSettled.payload.error.details.childFailure.childPath, '/lead', '拒绝路径 childFailure 仍指向子计划路径')
  assert.equal(leadSettled.payload.error.details.statusDetail, 'child-failed')
  assertLedgerClean(entries, 'D8-a')
})

test('[D8-b] E2E-FIX-4：share 不再压制 maxNodes——4 节点子计划按声明定额开得出计划（旧行为=份额 3 < 4 开计划前拒；maxNodes 拒绝通道改由 [Q6] P≤0 与 [D8-a] maxRetriesTotal 份额承接）', { timeout: 60_000 }, async () => {
  const fourNodes = {
    mode: 'declared',
    share: 0.1,
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('w1'),
      sessionNode('w2'),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'w1' },
      { from: 'w1', to: 'w2' },
      { from: 'w2', to: 'end' },
    ],
  }
  const def = rootDef(fourNodes)
  const { compiled, journal, engine, runId } = makeHarness(def, {
    behaviors: { lead: { kind: 'ok', output: { note: 'own-lead' } } },
    runId: 'r-d8b',
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded', 'E2E-FIX-4（2026-12-15，K-27 (a)）：declaredNodes 定额 → share 0.1 不再拒绝')
  const entries = journal.snapshot()
  const planOpened = findEntry(entries, JOURNAL_EVENT.PLAN_OPENED)
  assert.ok(planOpened, 'E2E-FIX-4：计划开得出（旧行为=份额 3 < 4 不落 plan/opened）')
  assert.equal(planOpened.payload.scopeSnapshot.budgetAllotted.maxNodes, 4, '划拨 = 声明节点数 4')
  const leadSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'lead')
  assert.equal(leadSettled.payload.status, 'succeeded')
  assertLedgerClean(entries, 'D8-b')
})

test('[D8-c] 深度预算耗尽（E_SCOPE_DEPTH）：3 层声明合法，压低 maxSessionDepth=2 → run 启动预检即拒（零 plan/*、零 node/*，run/created → path/ended → run/ended）', { timeout: 60_000 }, async () => {
  // 结构：root → lead[A] → m1[B] → m2[C] → w；根预检按「节点会话 + 子图最深链」累计 required=4 > maxSessionDepth=2。
  // 注（构造性观察，供 Lead 备案）：「内层 allot 才拒」在声明模式不可构造——根预检先按累计深度拦截（本用例即证）；
  // allot 的 childDepth > depthLimit(3) 通道被静态深度门（T-U07a，同为 3）先行拦截；checkDepthBudget 为累计口径
  //（父 allot 通过 ⇒ 子 allot 同值通过）。若需「运行中内层才拒」，需 adaptive 动态加深或 depthLimit 可配（两者都超出本任务范围）。
  const leafPlan = { mode: 'declared', nodes: [
    { id: 'start', type: 'start', title: 'start' },
    sessionNode('w'),
    { id: 'end', type: 'end', title: 'end' },
  ], edges: [{ from: 'start', to: 'w' }, { from: 'w', to: 'end' }] }
  const wrap = (hostId, inner) => ({
    mode: 'declared',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode(hostId, { config: { subplan: inner } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [{ from: 'start', to: hostId }, { from: hostId, to: 'end' }],
  })
  const def = rootDef(wrap('m1', wrap('m2', leafPlan)))
  const runId = 'r-d8c'
  const { compiled, journal, engine } = makeHarness(def, {
    behaviors: {
      lead: { kind: 'ok', output: { note: 'own-root' } },
      m1: { kind: 'ok', output: { note: 'own-m1' } },
      m2: { kind: 'ok', output: { note: 'own-m2' } },
      w: { kind: 'ok', output: { text: 'W-DONE' } },
    },
    runId,
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag', maxSessionDepth: 2 })
  assert.equal(result.status, 'failed')
  assert.equal(result.error.code, 'E_SCOPE_DEPTH', `深度预算错误码须透传到 run（收到 ${JSON.stringify(result.error ?? null)}）`)
  assert.match(result.error.message, /深度预算不足/)
  assert.equal(result.error.details.requiredSessionDepth, 4, 'required = 节点会话 + 子图最深链（累计口径）')
  assert.equal(result.error.details.maxSessionDepth, 2)
  assert.equal(result.nodes.lead.status, 'pending', '预检拒绝发生在任何节点启动之前：lead 保持 pending')

  const entries = journal.snapshot()
  assert.equal(findEntry(entries, JOURNAL_EVENT.PLAN_OPENED), null, '零 plan/opened')
  assert.equal(findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED), null, '零 plan/closed')
  assert.equal(findEntry(entries, JOURNAL_EVENT.NODE_START), null, '零 node/start（含子层）')
  assert.equal(findEntry(entries, JOURNAL_EVENT.NODE_SETTLED), null, '零 node/settled（含子层）')
  const rootPathEnded = findEntry(entries, JOURNAL_EVENT.PATH_ENDED, (e) => e.payload?.path === '/')
  const runEnded = findEntry(entries, JOURNAL_EVENT.RUN_ENDED)
  assert.ok(rootPathEnded && runEnded, '预检拒绝仍须收口：根 path/ended + run/ended')
  assert.equal(rootPathEnded.payload.status, 'failed')
  assert.equal(rootPathEnded.payload.reason, 'E_SCOPE_DEPTH')
  assert.ok(seqOf(rootPathEnded) < seqOf(runEnded), '根 path/ended 先于 run/ended')
  assert.equal(entries[0].event, JOURNAL_EVENT.RUN_CREATED, '账本第一条 = run/created')
  assertLedgerClean(entries, 'D8-c')
})

// ---------------------------------------------------------------------------
// 阶段 3a（Lead 派发 2026-12-13 12:0x；任务 2–6）：{{parent.*}} 端到端、墙钟 / 卡死收口、
// plan/closed.spent 如实、子帧审计字段、根表隔离同名节点回归。
// ---------------------------------------------------------------------------

test('[P-1] {{parent.*}} 端到端（bridge）：子帧渲染父节点 ownOutput 视图；根帧引用 {{parent.*}} 编译期即拒（T-U07a 契约）', { timeout: 60_000 }, async () => {
  /** 记录 prompt 的假 DSH 执行器（bridge 形状：run(nodeSpec, input, scope) → {output, sessionId}）。 */
  const prompts = []
  const fakeDSH = {
    async run(nodeSpec, input) {
      prompts.push({ id: nodeSpec.id, prompt: input.prompt })
      return {
        output: nodeSpec.id === 'lead' ? { note: 'own-lead' } : { done: true },
        sessionId: `sess-${nodeSpec.id}`,
        stopReason: 'completed',
      }
    },
  }
  const bridge = createBridgeExecutor({ executor: fakeDSH })
  const childWithPrompt = {
    mode: 'declared',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('w', { config: { prompt: 'CHILD={{parent.note}}' } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'w' },
      { from: 'w', to: 'end' },
    ],
  }
  const def = rootDef(childWithPrompt, { prompt: 'ROOT-LEAD' })
  // 根帧（无 subplan 的根计划节点）引用 {{parent.*}} → T-U07a 编译期契约即拒（E_DSL_INVALID），不进入运行期。
  assert.throws(
    () => validateFlowDefinition(rootDef(childWithPrompt, { prompt: 'ROOT={{parent.note}}' }), { engineFace: 'dag' }),
    (err) => err.code === 'E_DSL_INVALID',
    '根计划节点 {{parent.*}} 引用编译期拒绝（T-U07a：无父可取）',
  )
  const compiled = validateFlowDefinition(def, { engineFace: 'dag' })
  const journal = createMemoryJournal({ runId: 'r-parent', recordVersion: 2 })
  const engine = new FlowEngine({ executors: { default: bridge, session: bridge }, clock: new VirtualClock(0, 10) })
  const result = await engine.run(compiled, { runId: 'r-parent', journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded')

  const leadPrompt = prompts.find((p) => p.id === 'lead')
  const wPrompt = prompts.find((p) => p.id === 'w')
  assert.ok(leadPrompt, '根帧 lead 须经过 bridge（prompt 已渲染）')
  assert.ok(wPrompt, '子帧 w 须经过 bridge（prompt 已渲染）')
  assert.equal(leadPrompt.prompt, 'ROOT-LEAD', '根帧 lead 模板原样渲染（根帧无 parent 视图可引用——编译期已拒）')
  assert.equal(wPrompt.prompt, 'CHILD=own-lead', '子帧 {{parent.note}} = 父节点自身阶段输出（ownOutput 视图）')
  assertLedgerClean(journal.snapshot(), 'P-1')
})

test('[P-2] 子计划撞墙钟（maxWallClockMs 份额）：plan/closed{closedReason:"wall-clock"}，对外错误码 E_SCOPE_EXHAUSTED（R1 翻译，非 E_NODE_TIMEOUT）', { timeout: 60_000 }, async () => {
  // share 0.2 × 根 maxRunMs 10_000 → 子 maxWallClockMs 份额 2_000；share 0.2 × maxNodes 64（2026-12-15 D-07 起缺省）→ 份额 12（子计划 6 节点；本用例只断言墙钟收口，不依赖 maxNodes 份额）。
  // Fake 执行器与引擎共享 VirtualClock：worker delayMs 800 的虚拟睡眠推进子帧墙钟 → 第 4 个 worker 准入前超份额
  // → 子帧 _checkWallClock 抛 E_GATE_BUDGET_DURATION（子帧内部码）。
  // R1（Lead 裁定 2026-12-13，docs/18:48）：作用域触顶·截止 → 对外统一 E_SCOPE_EXHAUSTED（E_GATE_BUDGET_DURATION
  // 是 M1 根 run 墙钟码）；closedReason 仍 'wall-clock'（按原码归因，不落 'scope-exhausted'）。
  const childMulti = {
    mode: 'declared',
    share: 0.2,
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('w1'), sessionNode('w2'), sessionNode('w3'), sessionNode('w4'),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'w1' },
      { from: 'w1', to: 'w2' }, { from: 'w2', to: 'w3' }, { from: 'w3', to: 'w4' },
      { from: 'w4', to: 'end' },
    ],
  }
  const def = flowDef({
    id: 'ure-subplan-wallclock',
    budgets: { maxRunMs: 10_000 },
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('lead', { config: { subplan: childMulti } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'lead' },
      { from: 'lead', to: 'end' },
    ],
  })
  const compiled = validateFlowDefinition(def, { engineFace: 'dag' })
  const journal = createMemoryJournal({ runId: 'r-wallclock', recordVersion: 2 })
  const clock = new VirtualClock(0, 10)
  const behaviors = {
    lead: { kind: 'ok', output: { note: 'own-lead' } },
    w1: { kind: 'ok', output: {}, delayMs: 800 }, w2: { kind: 'ok', output: {}, delayMs: 800 },
    w3: { kind: 'ok', output: {}, delayMs: 800 }, w4: { kind: 'ok', output: {}, delayMs: 800 },
  }
  const exec = new FakeSessionExecutor({ behaviors, clock })
  const engine = new FlowEngine({ executors: { default: exec, session: exec }, clock })
  const result = await engine.run(compiled, { runId: 'r-wallclock', journal, engineFace: 'dag' })
  assert.equal(result.status, 'failed', 'onChildFailed 缺省 fail → run failed')

  const entries = journal.snapshot()
  const planClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED)
  assert.ok(planClosed, '须落 plan/closed（子计划路径唯一收口事件）')
  assert.equal(planClosed.payload.path, '/lead')
  assert.equal(planClosed.payload.status, 'failed')
  assert.equal(planClosed.payload.closedReason, 'wall-clock', '墙钟收口归因（非 stalled / 非 node-failed）')
  assert.equal(planClosed.payload.error.code, 'E_SCOPE_EXHAUSTED', 'R1 翻译：对外码 = 作用域触顶·截止（E_SCOPE_EXHAUSTED）')
  assert.equal(planClosed.payload.error.details?.scope, 'wall-clock', '翻译后 details 带 scope 归因')
  assert.equal(planClosed.payload.error.details?.origin, 'E_GATE_BUDGET_DURATION', 'details.origin 记录子帧内部原码')
  assert.equal(planClosed.payload.error.details?.limit, 2000, 'details.limit = 子计划墙钟份额')
  assert.ok(
    Number.isFinite(planClosed.payload.error.details?.elapsedMs) && planClosed.payload.error.details.elapsedMs > 2000,
    `details.elapsedMs 须如实 > 份额 2000（收到 ${JSON.stringify(planClosed.payload.error.details?.elapsedMs)}）`,
  )
  assert.notEqual(planClosed.payload.error.code, 'E_NODE_TIMEOUT', '不得误报节点超时')
  assert.notEqual(planClosed.payload.error.code, 'E_GATE_BUDGET_DURATION', '对外码不再是根 run 墙钟码')

  const leadSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'lead')
  assert.ok(leadSettled, '父节点须落 node/settled')
  assert.equal(leadSettled.payload.status, 'failed')
  assert.equal(leadSettled.payload.error.code, 'E_SCOPE_EXHAUSTED', 'R1：父 settle 透传翻译后码（非 E_NODE_TIMEOUT / 非根墙钟码）')
  // spent 如实：中断前已执行若干子节点（≥1 = start），非零谎报。
  assert.ok(
    Number.isFinite(planClosed.payload.spent?.maxNodes) && planClosed.payload.spent.maxNodes >= 1,
    `spent.maxNodes 须如实 ≥1（收到 ${JSON.stringify(planClosed.payload.spent ?? null)}）`,
  )
  assertLedgerClean(entries, 'P-2')
})

test('[R2] run 级预算耗尽（根总量 E_GATE_BUDGET_NODES 抛自子帧）不被 onChildFailed:degrade 吞掉：plan 先收口、原码上抛、run FAILED', { timeout: 60_000 }, async () => {
  // nodeExecutions 是根总量口径（U-R04a）：根 maxNodeExecutions 4；根 start(1)+lead(2)+子 start(3)+w(4)
  // → 子 end 准入第 5 次 > 4 → 子帧 _checkNodeExecutionBudget 抛 E_GATE_BUDGET_NODES = **根 run 预算耗尽**（HB-7 硬停）。
  // onChildFailed:'degrade' 也不得吞掉：plan/closed{closedReason:'scope-exhausted'} 先落账、原码原样上抛 → run FAILED。
  const child3 = {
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
  const def = flowDef({
    id: 'ure-subplan-rootbudget',
    budgets: { maxNodeExecutions: 4 },
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('lead', { config: { subplan: child3, onChildFailed: 'degrade' } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'lead' },
      { from: 'lead', to: 'end' },
    ],
  })
  const compiled = validateFlowDefinition(def, { engineFace: 'dag' })
  const journal = createMemoryJournal({ runId: 'r-rootbudget', recordVersion: 2 })
  const clock = new VirtualClock(0, 10)
  const behaviors = {
    lead: { kind: 'ok', output: { note: 'own-lead' } },
    w: { kind: 'ok', output: { done: true } },
  }
  const exec = new FakeSessionExecutor({ behaviors, clock })
  const engine = new FlowEngine({ executors: { default: exec, session: exec }, clock })
  const result = await engine.run(compiled, { runId: 'r-rootbudget', journal, engineFace: 'dag' })

  // run 级硬停：FAILED（不是 COMPLETED_WITH_ERRORS —— degrade 没吞），错误码原样。
  assert.equal(result.status, 'failed', 'R2：根预算耗尽是 run 级硬停，degrade 不适用 → run FAILED')
  assert.equal(result.error?.code, 'E_GATE_BUDGET_NODES', '对外错误码 = 根预算原码（不翻译为 E_SCOPE_EXHAUSTED）')

  const entries = journal.snapshot()
  const planClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED)
  assert.ok(planClosed, '须落 plan/closed')
  assert.equal(planClosed.payload.path, '/lead')
  assert.equal(planClosed.payload.status, 'failed')
  assert.equal(planClosed.payload.closedReason, 'scope-exhausted', 'closedReason = scope-exhausted（run 级预算，非 wall-clock）')
  assert.equal(planClosed.payload.error.code, 'E_GATE_BUDGET_NODES', 'plan/closed.error.code = 原码')

  // plan/closed 早于父节点 node/settled（收口序：子先父后）。
  const leadSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'lead')
  assert.ok(leadSettled, '父节点须落 node/settled')
  assert.ok(
    planClosed.seq < leadSettled.seq,
    `plan/closed(seq=${planClosed.seq}) 须早于 lead node/settled(seq=${leadSettled.seq})`,
  )
  // 无降级输出：父节点 failed（degrade 形状应为 succeeded + degraded——此处显式不发生）。
  assert.equal(leadSettled.payload.status, 'failed', '父节点 failed：无降级输出（degrade 未吞 run 级预算错误）')
  assert.notEqual(leadSettled.payload.statusDetail, 'degraded', '不得出现 degraded 状态注记')
  assertLedgerClean(entries, 'R2')
})

test('[R2b] P1-1 修复：run 级硬停带 runLevel 标记——宿主节点 onError:continue-null 吞不掉（run FAILED、下游零执行）', { timeout: 60_000 }, async () => {
  // 异族复核 P1-1：R2 rethrow 原错误（无 runLevel）时，节点失败处理会走 _settleNodeFailure 的节点级
  // onError 策略——continue-null 把根 run 预算耗尽吞成 completed_with_errors（U-R04a / UB-8 违例）。
  // 修复后 rethrow 带 details.runLevel:true → engine.js 节点 catch 在 retry 判定与 onError 之前直接上抛
  // → run() 级收口（_markRunningFailed 落宿主节点 failed + run/ended{failed}），onError 永不被咨询。
  const child3 = {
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
  const def = flowDef({
    id: 'ure-subplan-onerror-swallow',
    budgets: { maxNodeExecutions: 4 },
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      // 双吞口都在场：onError:continue-null（节点级）+ onChildFailed:degrade（子计划级）——均不得吞 run 级硬停。
      sessionNode('lead', { config: { subplan: child3, onChildFailed: 'degrade', onError: 'continue-null' } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'lead' },
      { from: 'lead', to: 'end' },
    ],
  })
  const compiled = validateFlowDefinition(def, { engineFace: 'dag' })
  const journal = createMemoryJournal({ runId: 'r-onerror-swallow', recordVersion: 2 })
  const exec = new FakeSessionExecutor({
    behaviors: { lead: { kind: 'ok', output: { note: 'own-lead' } }, w: { kind: 'ok', output: { done: true } } },
  })
  const engine = new FlowEngine({ executors: { default: exec, session: exec }, clock: new VirtualClock(0, 10) })
  const result = await engine.run(compiled, { runId: 'r-onerror-swallow', journal, engineFace: 'dag' })

  // run 级硬停：FAILED（不是 continue-null 吞成的 completed_with_errors）、错误码原样、error 非空。
  assert.equal(result.status, 'failed', 'P1-1：continue-null 不得吞 run 级预算耗尽 → run FAILED')
  assert.notEqual(result.status, 'completed_with_errors', '不得落成 completed_with_errors（软失败形状）')
  assert.equal(result.error?.code, 'E_GATE_BUDGET_NODES', '对外错误码 = 根预算原码')

  const entries = journal.snapshot()
  // plan/closed 恰一条、scope-exhausted（收口先于 run 级失败处理）。
  const planClosedAll = entries.filter((e) => e.event === JOURNAL_EVENT.PLAN_CLOSED)
  assert.equal(planClosedAll.length, 1, 'plan/closed 恰一条')
  assert.equal(planClosedAll[0].payload.path, '/lead')
  assert.equal(planClosedAll[0].payload.closedReason, 'scope-exhausted')
  // 硬停后零继续执行：子 end 的准入即耗尽点（串行子帧原码逃逸、零 settle），根 end 从未到达。
  // 双吞口在场的退化形状（批提交把 runLevel 错误当节点级失败消化）会多出两样调度残留——
  // lead 的出边被选中、根 end 被 _commitFailure 兜底 settle（无 node/start）——这里一并断死。
  const endStarted = entries.filter((e) => e.event === JOURNAL_EVENT.NODE_START && e.payload?.nodeId === 'end')
  assert.equal(endStarted.length, 0, '下游 end 节点零执行（run/ended 之外无继续痕迹）')
  const leadEdgeSelected = entries.filter((e) => e.event === JOURNAL_EVENT.EDGE_SELECTED && e.payload?.from === 'lead')
  assert.equal(leadEdgeSelected.length, 0, '硬停后零调度：lead 出边不得再被选中')
  const endSettled = entries.filter((e) => e.event === JOURNAL_EVENT.NODE_SETTLED && e.payload?.nodeId === 'end')
  assert.equal(endSettled.length, 0, 'end 不得有任何 settle 痕迹（含根 end 的准入失败兜底 settle）')
  const runEnded = findEntry(entries, JOURNAL_EVENT.RUN_ENDED)
  assert.ok(runEnded, 'run/ended 须落账（FAILED 收口）')
  assert.equal(runEnded.payload.status, 'failed')
  assertLedgerClean(entries, 'R2b')
})

test('[R2c] P1-1 修复：run 级硬停带 runLevel 标记——宿主节点 retry 不重试（执行器 1 次调用、零 node/retry）', { timeout: 60_000 }, async () => {
  // P1-1 的 retry 侧面：无 runLevel 标记时 E_GATE_BUDGET_NODES 不在 NON_RETRYABLE_CODES → retryable
  // → 节点级 retry 判定会记 node/retry（预算错误被当成可重试的执行失败）。
  // 修复后 runLevel 标记在 retry 判定之前直接上抛 → 零 node/retry、执行器恰好 1 次调用、run FAILED 同码。
  const child3 = {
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
  const def = flowDef({
    id: 'ure-subplan-retry-guard',
    budgets: { maxNodeExecutions: 4 },
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('lead', { config: { subplan: child3, retry: { max: 3, backoffMs: 0 } } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'lead' },
      { from: 'lead', to: 'end' },
    ],
  })
  const compiled = validateFlowDefinition(def, { engineFace: 'dag' })
  const journal = createMemoryJournal({ runId: 'r-retry-guard', recordVersion: 2 })
  const exec = new FakeSessionExecutor({
    behaviors: { lead: { kind: 'ok', output: { note: 'own-lead' } }, w: { kind: 'ok', output: { done: true } } },
  })
  const engine = new FlowEngine({ executors: { default: exec, session: exec }, clock: new VirtualClock(0, 10) })
  const result = await engine.run(compiled, { runId: 'r-retry-guard', journal, engineFace: 'dag' })

  assert.equal(result.status, 'failed', 'P1-1：预算硬停不被 retry 循环消化 → run FAILED')
  assert.equal(result.error?.code, 'E_GATE_BUDGET_NODES', '对外错误码 = 根预算原码')

  const entries = journal.snapshot()
  // retry 判定永不被咨询：零 node/retry、宿主节点恰 1 个 attempt、执行器恰 1 次调用。
  const retryEvents = entries.filter((e) => e.event === JOURNAL_EVENT.NODE_RETRY)
  assert.equal(retryEvents.length, 0, 'run 级硬停不得触发 node/retry（runLevel 上抛在 retry 判定之前）')
  const leadStarts = entries.filter((e) => e.event === JOURNAL_EVENT.NODE_START && e.payload?.nodeId === 'lead')
  assert.equal(leadStarts.length, 1, '宿主节点恰 1 次 node/start（无第二次 attempt）')
  const leadCalls = exec.calls().filter((call) => call.nodeId === 'lead')
  assert.equal(leadCalls.length, 1, '执行器对宿主节点恰 1 次调用（不重派）')
  // plan/opened / plan/closed 各恰一条。
  assert.equal(entries.filter((e) => e.event === JOURNAL_EVENT.PLAN_OPENED).length, 1, 'plan/opened 恰一条')
  const planClosedAll = entries.filter((e) => e.event === JOURNAL_EVENT.PLAN_CLOSED)
  assert.equal(planClosedAll.length, 1, 'plan/closed 恰一条')
  assert.equal(planClosedAll[0].payload.closedReason, 'scope-exhausted')
  assertLedgerClean(entries, 'R2c')
})

test('[R2d] P1-1 修复三层传播：孙帧耗尽根总量 → 每层恰一条 plan/closed{scope-exhausted}、run FAILED 原码、中间层 degrade 不吞', { timeout: 60_000 }, async () => {
  // 根 → lead（子计划 /lead）→ m（孙计划 /lead/m）：孙帧 start 准入第 5 次耗尽根总量。
  // runLevel 标记逐层上抛：每层 _runChildPlan catch 的 R2 分支先收口本层 plan（孙先父后），
  // 中间层 onChildFailed:degrade 不适用（run 级硬停不受子计划策略管辖）；m（孙层宿主）不收口
  // ——run() 级 _markRunningFailed 只落根帧在跑节点 lead。
  const leaf = {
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
  const mid = {
    mode: 'declared',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('m', { config: { subplan: leaf, onChildFailed: 'degrade' } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'm' },
      { from: 'm', to: 'end' },
    ],
  }
  const def = flowDef({
    id: 'ure-subplan-3layer-hardstop',
    budgets: { maxNodeExecutions: 4 },
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('lead', { config: { subplan: mid, onChildFailed: 'degrade' } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'lead' },
      { from: 'lead', to: 'end' },
    ],
  })
  const compiled = validateFlowDefinition(def, { engineFace: 'dag' })
  const journal = createMemoryJournal({ runId: 'r-3layer-hardstop', recordVersion: 2 })
  const exec = new FakeSessionExecutor({
    behaviors: { lead: { kind: 'ok', output: { note: 'own-lead' } }, m: { kind: 'ok', output: { note: 'own-m' } }, w: { kind: 'ok', output: { done: true } } },
  })
  const engine = new FlowEngine({ executors: { default: exec, session: exec }, clock: new VirtualClock(0, 10) })
  const result = await engine.run(compiled, { runId: 'r-3layer-hardstop', journal, engineFace: 'dag' })

  assert.equal(result.status, 'failed', '三层传播：run 级硬停 → run FAILED')
  assert.equal(result.error?.code, 'E_GATE_BUDGET_NODES', '对外错误码 = 根预算原码（逐层不翻译不吞）')

  const entries = journal.snapshot()
  // 每层恰一条 plan/closed{scope-exhausted}：孙 /lead/m 先于子 /lead（收口序：孙先父后）。
  const planClosedAll = entries.filter((e) => e.event === JOURNAL_EVENT.PLAN_CLOSED)
  assert.equal(planClosedAll.length, 2, '两层子计划各恰一条 plan/closed')
  const grandClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED, (e) => e.payload?.path === '/lead/m')
  const childClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED, (e) => e.payload?.path === '/lead')
  assert.ok(grandClosed && childClosed, '孙计划 /lead/m 与子计划 /lead 均须收口')
  assert.equal(grandClosed.payload.closedReason, 'scope-exhausted')
  assert.equal(childClosed.payload.closedReason, 'scope-exhausted')
  assert.ok(grandClosed.seq < childClosed.seq, `孙收口(seq=${grandClosed.seq}) 先于父收口(seq=${childClosed.seq})`)
  // 中间层 degrade 不吞：无 degraded 注记、无降级输出、孙层宿主 m 不收口（runLevel 上抛，子帧在跑节点不落 settle）。
  const degradedSettles = entries.filter(
    (e) => e.event === JOURNAL_EVENT.NODE_SETTLED && (e.payload?.statusDetail === 'degraded' || e.payload?.status === 'succeeded' && e.payload?.nodeId === 'm'),
  )
  assert.equal(degradedSettles.length, 0, '中间层 degrade 形状不出现（run 级硬停不受 onChildFailed 管辖）')
  const mSettled = entries.filter((e) => e.event === JOURNAL_EVENT.NODE_SETTLED && e.payload?.nodeId === 'm')
  assert.equal(mSettled.length, 0, '孙层宿主 m 不收口（runLevel 直接上抛）')
  // 根帧在跑节点 lead 由 run() 级 _markRunningFailed 落 failed（错误码原样）。
  const leadSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'lead')
  assert.ok(leadSettled, '根帧宿主 lead 须落 node/settled（run 级收口 _markRunningFailed）')
  assert.equal(leadSettled.payload.status, 'failed')
  assert.equal(leadSettled.payload.error?.code, 'E_GATE_BUDGET_NODES')
  // 下游零执行：三层 end 均未准入。
  assert.equal(entries.filter((e) => e.event === JOURNAL_EVENT.NODE_START && e.payload?.nodeId === 'end').length, 0, '三层 end 零执行')
  assertLedgerClean(entries, 'R2d')
})

test('[R3] 子帧墙钟公式剔除开计划前 durationMsSoFar 基线：份额不被根恢复时长预扣（三处同式 _childWallElapsedMs）', () => {
  // 单元级公式锁（_checkWallClock / scope 采样 / _subplanSpentOf 三处共用 _childWallElapsedMs）：
  // 根 run 经历 resume 后 stats.durationMsSoFar 携带恢复前时长且与子帧共享——若照加，子计划份额被预扣。
  // 共享 stats.durationMsSoFar = 50_000（根已耗）、子帧自 runStart(60_000) 到 now(60_100) 真实耗时 100ms。
  const { engine } = makeHarness(
    rootDef({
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
    }),
    { runId: 'r-r3-formula' },
  )
  const clock = { now: () => 60_100 }
  const base = { stats: { durationMsSoFar: 50_000, nodeExecutions: 9, retries: 0 }, clock, runStart: 60_000 }

  // 根帧（无 planBaseline）：elapsed = 50_000 + 100 = 50_100 —— M1 公式逐字不变（含恢复前时长）。
  assert.equal(engine._childWallElapsedMs(base), 50_100, '根帧公式不变：durationMsSoFar + now − runStart')

  // 子帧：planBaseline 记开计划时点的 durationMsSoFar=50_000 → 剔除后 elapsed=100（不含那 50 秒）。
  const childFrame = {
    ...base,
    planBaseline: { nodes: 9, retries: 0, durationMsSoFar: 50_000 },
    scope: { spent: { maxNodes: 0, maxRetriesTotal: 0, maxWallClockMs: 0 } },
  }
  assert.equal(engine._childWallElapsedMs(childFrame), 100, '子帧墙钟 = 真实耗时（剔除根已耗 50_000）')

  // 份额不被预扣：maxWallClockMs 2_000 —— 子帧不抛；同数字根帧（无基线，50_100 > 2_000）必抛。
  engine._checkWallClock({ ...childFrame, budgets: { maxWallClockMs: 2_000 } })
  assert.throws(
    () => engine._checkWallClock({ ...base, budgets: { maxWallClockMs: 2_000 } }),
    /maxWallClockMs/,
    '根帧（无基线）同数字仍撞根墙钟（公式不变量）',
  )

  // spent 投影同式：_subplanSpentOf 子帧 spent.maxWallClockMs = 100。
  assert.equal(engine._subplanSpentOf(childFrame).maxWallClockMs, 100, 'spent.maxWallClockMs 同式剔除基线')
})

test('[P-3] 子节点卡死走既有 E_NODE_TIMEOUT 路径：plan/closed{closedReason:"node-failed"}，子计划随后正常收口（不误报 wall-clock）', { timeout: 60_000 }, async () => {
  const childWithHang = {
    mode: 'declared',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('w', { config: { timeoutMs: 40 } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'w' },
      { from: 'w', to: 'end' },
    ],
  }
  const def = rootDef(childWithHang)
  const { compiled, journal, engine, runId } = makeHarness(def, {
    runId: 'r-hang',
    behaviors: { lead: { kind: 'ok', output: { note: 'own-lead' } }, w: { kind: 'hang' } },
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'failed')

  const entries = journal.snapshot()
  const planClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED)
  assert.ok(planClosed, '须落 plan/closed')
  assert.equal(planClosed.payload.path, '/lead')
  assert.equal(planClosed.payload.status, 'failed')
  assert.equal(planClosed.payload.closedReason, 'node-failed', '节点超时归因 node-failed（非 wall-clock）')
  assert.equal(planClosed.payload.error.code, 'E_NODE_TIMEOUT', '卡死节点错误码 = 既有节点超时码')
  const leadSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'lead')
  assert.equal(leadSettled.payload.error.code, 'E_NODE_TIMEOUT')
  assertLedgerClean(entries, 'P-3')
})

test('[P-4] plan/closed.spent 账面如实：成功路径子层用量 = 子层 node/start 计数、retries=0、墙钟有限且非零', { timeout: 60_000 }, async () => {
  const def = rootDef(childPlan({ endValue: 'W-DONE' }))
  const { compiled, journal, engine, runId } = makeHarness(def, {
    runId: 'r-spent',
    behaviors: {
      lead: { kind: 'ok', output: { note: 'own-lead' } },
      w: { kind: 'ok', output: { text: 'W-DONE' } },
    },
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded')

  const entries = journal.snapshot()
  const planClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED)
  const spent = planClosed.payload.spent
  const childNodeStarts = entries.filter(
    (e) => e.event === JOURNAL_EVENT.NODE_START && e.payload?.path === '/lead',
  ).length
  assert.ok(spent, 'plan/closed 须带 spent')
  assert.equal(spent.maxNodes, childNodeStarts, `spent.maxNodes = 子层 node/start 计数（收到 ${spent.maxNodes}，账本 ${childNodeStarts}）——不得谎报零`)
  assert.equal(spent.maxRetriesTotal, 0, '无重试')
  assert.ok(Number.isFinite(spent.maxWallClockMs) && spent.maxWallClockMs > 0, '墙钟用量有限且非零（虚拟时钟已推进）')
  assertLedgerClean(entries, 'P-4')
})

test('[P-5] 子帧审计字段：子层 node/* 与 plan/* 事件逐条携带 path/planId/attempt/actor/deadline；根层 planId 恒 null', { timeout: 60_000 }, async () => {
  const def = rootDef(childPlan({ endValue: 'W-DONE' }))
  const { compiled, journal, engine, runId } = makeHarness(def, {
    runId: 'r-audit',
    behaviors: {
      lead: { kind: 'ok', output: { note: 'own-lead' } },
      w: { kind: 'ok', output: { text: 'W-DONE' } },
    },
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded')

  const entries = journal.snapshot()
  const childLayer = entries.filter(
    (e) => (e.event.startsWith('node/') || e.event.startsWith('plan/')) && e.payload?.path === '/lead',
  )
  assert.ok(childLayer.length >= 6, `子层 node/* + plan/* 事件须成组出现（收到 ${childLayer.length}）`)
  for (const entry of childLayer) {
    const label = `${entry.event}@${entry.seq}`
    assert.equal(typeof entry.payload.path, 'string', `${label} path 为字符串`)
    assert.equal(entry.payload.planId, 'lead#1', `${label} planId = 帧计划 id`)
    assert.ok(Number.isInteger(entry.payload.attempt) && entry.payload.attempt >= 1, `${label} attempt 为正整数`)
    assert.ok(
      entry.payload.actor && typeof entry.payload.actor === 'object' && 'kind' in entry.payload.actor && 'id' in entry.payload.actor,
      `${label} actor{kind,id}`,
    )
    assert.ok(
      typeof entry.payload.deadline === 'number' && Number.isFinite(entry.payload.deadline),
      `${label} deadline 为有限数（作用域截止）`,
    )
  }
  // 根层事件（path '/' 的 node/*）：planId 恒 null（根帧无计划语义——T-U07b 帧级 planId 口径）。
  for (const entry of entries.filter((e) => e.event.startsWith('node/') && e.payload?.path === '/')) {
    assert.equal(entry.payload.planId, null, `根层 ${entry.event}@${entry.seq} planId 恒 null`)
  }
  assertLedgerClean(entries, 'P-5')
})

test('[P-6] 根表隔离（同名节点 id）：根 w 与子层 w 并存，status() 只认根层 w 的 sessionId/attempts；stats 根总量', { timeout: 60_000 }, async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ure-subplan-p6-'))
  try {
    const journalDir = path.join(dir, 'runs')
    const runId = 'R-U07B-P6'
    // 根：start → lead(子计划含 w) → w → end；子计划：start → w → end。两层同名 'w'，config.sessionId 区分。
    const def = flowDef({
      id: 'ure-subplan-isolation',
      nodes: [
        { id: 'start', type: 'start', title: 'start' },
        sessionNode('lead', { config: { subplan: childPlan({ endValue: 'W-CHILD' }) } }),
        sessionNode('w', { config: { sessionId: 'root-w-sess' } }),
        { id: 'end', type: 'end', title: 'end' },
      ],
      edges: [
        { from: 'start', to: 'lead' },
        { from: 'lead', to: 'w' },
        { from: 'w', to: 'end' },
      ],
    })
    // childPlan 的 w 用 config.sessionId 'child-w-sess' 区分（children plan helper 不带 config，改手工构造）。
    def.nodes[1].config.subplan = {
      mode: 'declared',
      nodes: [
        { id: 'start', type: 'start', title: 'start' },
        sessionNode('w', { config: { sessionId: 'child-w-sess' } }),
        { id: 'end', type: 'end', title: 'end' },
      ],
      edges: [
        { from: 'start', to: 'w' },
        { from: 'w', to: 'end' },
      ],
    }
    const executor = new FakeSessionExecutor({
      behaviors: { lead: { kind: 'ok', output: { note: 'own-lead' } }, w: { kind: 'ok', output: { which: 'w' } } },
    })
    const engine = new FlowEngine({ executors: { default: executor, session: executor }, clock: new VirtualClock(0, 10) })
    const compiled = validateFlowDefinition(def, { engineFace: 'dag' })
    const result = await engine.run(compiled, { runId, journalDir, engineFace: 'dag' })
    assert.equal(result.status, 'succeeded')

    // 账本事实：两层各有一条 w 的 node/spawned（sessionId 不同）。
    const rawLines = fs.readFileSync(path.join(journalDir, `${runId}.jsonl`), 'utf8')
    const allEntries = rawLines.trim().split('\n').map((line) => JSON.parse(line))
    const childSpawned = allEntries.find((e) => e.event === 'node/spawned' && e.payload?.nodeId === 'w' && e.payload?.path === '/lead')
    const rootSpawned = allEntries.find((e) => e.event === 'node/spawned' && e.payload?.nodeId === 'w' && e.payload?.path === '/')
    assert.ok(childSpawned && childSpawned.payload.sessionId === 'child-w-sess', '子层 w 有自己的 node/spawned')
    assert.ok(rootSpawned && rootSpawned.payload.sessionId === 'root-w-sess', '根层 w 有自己的 node/spawned')
    assert.ok(allEntries[allEntries.length - 1].seq > rootSpawned.seq, '根 w 在子计划收口后执行（序大于子层）')

    // status() 根表：只认根层 w。
    const adapter = createEngine({ executor })
    const snapshot = await adapter.status({ runId, storageDir: dir })
    assert.equal(snapshot.status, 'succeeded')
    assert.deepEqual(snapshot.nodes.map((n) => n.id), ['start', 'lead', 'w', 'end'], '根表只含根层节点')
    const wNode = snapshot.nodes.find((n) => n.id === 'w')
    assert.equal(wNode.sessionId, 'root-w-sess', '根表 w 的 sessionId = 根层执行（不被子层同名事件改写）')
    assert.equal(wNode.attempts, 1, '根表 w attempts = 1（子层同名 node/start 不累计）')
    assert.equal(wNode.status, 'succeeded')
    assert.equal(snapshot.stats.nodeExecutions, 7, 'stats.nodeExecutions 根总量口径（根 4 + 子层 3）')
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

test('[R5] 3d 面隔离钉住：flow 面并发 lane 的 runLevel 标记错误仍走 8100335 原通道（onError:continue-null 吞 → COMPLETED_WITH_ERRORS、error=null）', { timeout: 60_000 }, async () => {
  // Lead 13:18 指定（阶段 3d「先量后写」）：8100335 上实测 flow 面 + 并发 lane（默认 maxConcurrency=3）
  // + 执行器抛 FlowError('E_GATE_REJECTED', details{runLevel:true}) + 节点 onError:'continue-null'
  // → status=completed_with_errors / error=null / nodes.a=failed。
  // P1-1 消费侧直通（engine.js _commitSettleBatch）必须仅 dag 面生效：加面判定后本用例保持绿
  // = flow_* 面零变化（探针实测记录见 tmp/ure-t-u07b/impl/probe-m8.mjs 与 evidence README）。
  const throwingExec = {
    calls: 0,
    async run() {
      this.calls += 1
      throw new FlowError('E_GATE_REJECTED', 'x', { runLevel: true })
    },
  }
  const def = flowDef({
    id: 'ure-subplan-flow-face-runlevel',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('a', { config: { onError: 'continue-null' } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'a' },
      { from: 'a', to: 'end' },
    ],
  })
  const compiled = validateFlowDefinition(def)
  const journal = createMemoryJournal({ runId: 'r-flow-face-runlevel', recordVersion: 2 })
  const engine = new FlowEngine({ executors: { default: throwingExec, session: throwingExec }, clock: new VirtualClock(0, 10) })
  const result = await engine.run(compiled, { runId: 'r-flow-face-runlevel', journal })

  // 与 8100335 探针实测逐字一致（零 engineFace 选项 = flow 面）。
  assert.equal(result.status, 'completed_with_errors', 'flow 面现状：runLevel 错误被 onError:continue-null 吞成软失败')
  assert.equal(result.error, null, 'flow 面现状：run 级 error 为 null（不是 E_GATE_REJECTED 上抛）')
  assert.equal(result.nodes.a.status, 'failed')
  assert.equal(result.nodes.a.error?.code, 'E_GATE_REJECTED')
  assert.equal(throwingExec.calls, 1, '无 runLevel 拦截时零重试（E_GATE_REJECTED 非 retryable）')
  assertLedgerClean(journal.snapshot(), 'R5')
})

test('[P3-a] 3e 回归修复：dag 面根 run 带非根 path（U-30 路径级语义）→ 适配层 status() 读回完整根表（不再滤空）', { timeout: 60_000 }, async () => {
  // 回归钉（Lead 13:39 指定）：ure-read-authz [T11] 形状——根 run 以 {parentRunId, path:'/P/child'} 启动，
  // 全部事件（含 run/created、run/ended）都带 payload.path='/P/child'。旧过滤（path!=='/' 即子层）把整本
  // 账本滤空 → 快照 status running、节点全 pending、permTierFallback frozen-payload-missing。
  // 修复：rootPath 取 run/created.payload.path。经适配层 createEngine().status()（消费方同款读面）断言。
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ure-subplan-p3a-'))
  try {
    const journalDir = path.join(dir, 'runs')
    const runId = 'R-U07B-P3A'
    const def = flowDef({
      id: 'ure-subplan-rootpath',
      nodes: [
        { id: 'start', type: 'start', title: 'start' },
        sessionNode('a', { config: { sessionId: 'p3a-sess' } }),
        { id: 'end', type: 'end', title: 'end' },
      ],
      edges: [
        { from: 'start', to: 'a' },
        { from: 'a', to: 'end' },
      ],
    })
    const executor = new FakeSessionExecutor({ behaviors: { a: { kind: 'ok', output: { ok: true } } } })
    const engine = new FlowEngine({ executors: { default: executor, session: executor }, clock: new VirtualClock(0, 10) })
    const compiled = validateFlowDefinition(def, { engineFace: 'dag' })
    const result = await engine.run(compiled, {
      runId, journalDir, engineFace: 'dag',
      parentRunId: 'R-P3-PARENT', path: '/R-P3-PARENT/child',
    })
    assert.equal(result.status, 'succeeded')

    const adapter = createEngine({ executor })
    const snapshot = await adapter.status({ runId, storageDir: dir })
    assert.equal(snapshot.status, 'succeeded', '3e 修复：根 run 带非根 path 时快照不再 running（旧过滤滤空整本账本）')
    const aNode = snapshot.nodes.find((n) => n.id === 'a')
    assert.equal(aNode.status, 'succeeded', '节点已 settled（不再全 pending）')
    assert.equal(aNode.attempts, 1, 'attempts 正确（不再 0）')
    assert.equal(aNode.sessionId, 'p3a-sess')
    assert.equal(snapshot.permTierFallback, undefined, 'permTier 不再 frozen-payload-missing（空 fold 假象消除）')
    const rawLines = fs.readFileSync(path.join(journalDir, `${runId}.jsonl`), 'utf8')
    const allEntries = rawLines.trim().split('\n').map((line) => JSON.parse(line))
    // 不 assertLedgerClean：T-U02 冻结校验器只对 path==='/' 豁免 plan/opened（journal.js:277/285），
    // 根 run 带非根 path 的独立账本按该冻结件天然 PATH_NOT_OPENED（U-30 模型：本 path 由父 run 的
    // plan/opened 打开，父账本不在本 journal）。此处钉「根表读回」这一回归事实本身。
    const created = allEntries.find((e) => e.event === JOURNAL_EVENT.RUN_CREATED)
    assert.equal(created.payload.path, '/R-P3-PARENT/child', 'run/created.path = 根 run path（rootPath 取值源）')
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

test('[P3-b] 3e 根 run 带非根 path + 子计划：根表只含根层节点；子层路径以根 path 为前缀；plan/* 恰一对', { timeout: 60_000 }, async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ure-subplan-p3b-'))
  try {
    const journalDir = path.join(dir, 'runs')
    const runId = 'R-U07B-P3B'
    const rootRunPath = '/R-P3B-PARENT/child'
    const def = flowDef({
      id: 'ure-subplan-rootpath-nested',
      nodes: [
        { id: 'start', type: 'start', title: 'start' },
        sessionNode('lead', { config: { subplan: null } }),
        sessionNode('w', { config: { sessionId: 'p3b-root-w' } }),
        { id: 'end', type: 'end', title: 'end' },
      ],
      edges: [
        { from: 'start', to: 'lead' },
        { from: 'lead', to: 'w' },
        { from: 'w', to: 'end' },
      ],
    })
    def.nodes[1].config.subplan = {
      mode: 'declared',
      nodes: [
        { id: 'start', type: 'start', title: 'start' },
        sessionNode('w', { config: { sessionId: 'p3b-child-w' } }),
        { id: 'end', type: 'end', title: 'end' },
      ],
      edges: [
        { from: 'start', to: 'w' },
        { from: 'w', to: 'end' },
      ],
    }
    const executor = new FakeSessionExecutor({
      behaviors: { lead: { kind: 'ok', output: { note: 'own-lead' } }, w: { kind: 'ok', output: { which: 'w' } } },
    })
    const engine = new FlowEngine({ executors: { default: executor, session: executor }, clock: new VirtualClock(0, 10) })
    const compiled = validateFlowDefinition(def, { engineFace: 'dag' })
    const result = await engine.run(compiled, {
      runId, journalDir, engineFace: 'dag',
      parentRunId: 'R-P3B-PARENT', path: rootRunPath,
    })
    assert.equal(result.status, 'succeeded')

    const rawLines = fs.readFileSync(path.join(journalDir, `${runId}.jsonl`), 'utf8')
    const allEntries = rawLines.trim().split('\n').map((line) => JSON.parse(line))
    // 子层路径以「根 run path + '/lead'」派生（不以 '/' 为基准）——U-30 路径级语义与 T-U07b 子计划路径
    // 组合的正确形状；旧过滤把根帧全部事件也判成子层（滤空）。
    const planOpened = allEntries.filter((e) => e.event === JOURNAL_EVENT.PLAN_OPENED)
    const planClosed = allEntries.filter((e) => e.event === JOURNAL_EVENT.PLAN_CLOSED)
    assert.equal(planOpened.length, 1, 'plan/opened 恰一条')
    assert.equal(planClosed.length, 1, 'plan/closed 恰一条')
    assert.equal(planOpened[0].payload.path, `${rootRunPath}/lead`, '子计划路径 = 根 run path + /lead（非 /lead）')
    assert.equal(planClosed[0].payload.path, `${rootRunPath}/lead`)
    // 子帧 node 事件与 plan 路径同源（engine.js:3238 修复：runPath=childPath(c.runPath,node.id)，
    // 不再取 scope 树的 '/lead'——否则 plan/opened 在 '/R…/lead' 而节点事件在 '/lead'，路径分歧）。
    const childFrameEvents = allEntries.filter((e) => e.payload?.path === `${rootRunPath}/lead`)
    assert.ok(childFrameEvents.some((e) => e.event === JOURNAL_EVENT.NODE_START && e.payload?.nodeId === 'start'), '子帧节点事件挂在计划路径下')
    assert.equal(allEntries.filter((e) => e.payload?.path === '/lead').length, 0, '不得再出现以 / 为基准的子帧路径（旧缺陷）')
    // 不 assertLedgerClean（同 P3-a：冻结校验器 '/' 豁免 vs 根带路径 = 独立账本 expected-dirty）。

    const adapter = createEngine({ executor })
    const snapshot = await adapter.status({ runId, storageDir: dir })
    assert.equal(snapshot.status, 'succeeded')
    assert.deepEqual(snapshot.nodes.map((n) => n.id), ['start', 'lead', 'w', 'end'], '根表只含根层节点（子层同名 w 不入根表）')
    const wNode = snapshot.nodes.find((n) => n.id === 'w')
    assert.equal(wNode.sessionId, 'p3b-root-w', '根表 w = 根层执行（子层同名节点不污染）')
    assert.equal(wNode.attempts, 1)
    assert.equal(snapshot.stats.nodeExecutions, 7, 'stats.nodeExecutions 根总量口径（根 4 + 子层 3）')
    assert.equal(snapshot.permTierFallback, undefined)
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

test('[P3-c] 3e 回归钉：run/created 无 path 的普通根 run（path '/'）读回行为与改前一致', { timeout: 60_000 }, async () => {
  // 修复的另一半（零退化）：rootPath 回落 '/' 时过滤语义与旧实现逐字一致——
  // 根层事件（path '/' 或无 path）进根表、子层事件（'/…' 前缀）滤出。
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ure-subplan-p3c-'))
  try {
    const journalDir = path.join(dir, 'runs')
    const runId = 'R-U07B-P3C'
    const def = flowDef({
      id: 'ure-subplan-plainroot',
      nodes: [
        { id: 'start', type: 'start', title: 'start' },
        sessionNode('lead', { config: { subplan: childPlan({ endValue: 'C-CHILD' }) } }),
        { id: 'end', type: 'end', title: 'end' },
      ],
      edges: [
        { from: 'start', to: 'lead' },
        { from: 'lead', to: 'end' },
      ],
    })
    const executor = new FakeSessionExecutor({ behaviors: { lead: { kind: 'ok', output: { note: 'own-lead' } }, w: { kind: 'ok', output: { done: true } } } })
    const engine = new FlowEngine({ executors: { default: executor, session: executor }, clock: new VirtualClock(0, 10) })
    const compiled = validateFlowDefinition(def, { engineFace: 'dag' })
    const result = await engine.run(compiled, { runId, journalDir, engineFace: 'dag' })
    assert.equal(result.status, 'succeeded')

    const rawLines = fs.readFileSync(path.join(journalDir, `${runId}.jsonl`), 'utf8')
    const allEntries = rawLines.trim().split('\n').map((line) => JSON.parse(line))
    const created = allEntries.find((e) => e.event === JOURNAL_EVENT.RUN_CREATED)
    assert.equal(created.payload.path, '/', '普通根 run：run/created.path = /（rootPath 回落 /）')
    assertLedgerClean(allEntries, 'P3-c')

    const adapter = createEngine({ executor })
    const snapshot = await adapter.status({ runId, storageDir: dir })
    assert.equal(snapshot.status, 'succeeded')
    assert.deepEqual(snapshot.nodes.map((n) => n.id), ['start', 'lead', 'end'], '根表只含根层节点（旧语义不变）')
    assert.equal(snapshot.permTierFallback, undefined)
    assert.equal(snapshot.stats.nodeExecutions, 6, '根 3 + 子层 3')
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})
