/**
 * E2E-FIX-2（2026-12-15）：兄弟子计划的份额记账——收口释放回归锁。
 *
 * 缺陷（真机 E2E-20261215 / e2e-7-nested3 实证）：同一父帧下，第二个带子计划的兄弟节点开不了计划——
 * `E_SCOPE_EXHAUSTED`（`子计划 beta 预算不足：maxNodes: 划拨 -2 ≤ 0（P=15 share=0.5 按份额=7 预留=5 已划拨=12）`）。
 * 根因：子计划实际用量已随根计数器计入父帧 `spent`（T-U07b「子层共享根计数器」），而它占的份额
 * （`allotted`）在计划收口后不释放 → 同一份额度在 `spent` 与 `allotted` 里各算一次（双计）。
 * 同一根因也破坏「子计划失败后重试」：第二次 attempt 的 allot 因首次份额仍占着而拒绝。
 *
 * 修复（Lead 裁定，tmp/ure-fix2/lead-brief.md）：`_closeChildPlan`（全部收口路径的单一汇合点）把该
 * 子计划的份额还给父帧；纯函数 `releaseAllot(parent, childLimit)`（scope.js）逐可分键 `max(0, …)` 钳制；
 * `plan/closed` 载荷新增观测键 `budgetReleased`。allot 公式 / share 语义 / 预留下限 / 错误码不变。
 *
 * 用例清单（lead-brief.md §3 K1–K8）：
 *   [K1] 同父帧两个兄弟子计划（share 编译期缺省 0.4 各一——E2E-FIX-5 后 = (1−0.2)/2）都开得了计划且成功；
 *   [K2] 三个兄弟子计划（share 编译期缺省 0.8/3 各一——E2E-FIX-5 后 = (1−0.2)/3）都开得了计划且成功；
 *   [K3] 真机样例结构镜像（e2e-7-nested3：lead→alpha→a1 / beta→b1 三层嵌套 + 无子计划兄弟 gamma）：
 *        恰 5 条 plan/opened（路径序 = 先深后广）、恰 5 条 plan/closed、内层先于外层收口、全部 succeeded；
 *   [K4] plan/closed.payload.budgetReleased == 该计划 plan/opened 的 scopeSnapshot.budgetAllotted；
 *        第二个兄弟的划拨额反映释放后的父帧 allotted（父帧 allotted 相应下降）；
 *   [K5] 预算紧张边界：已收口兄弟的实际用量 + 新兄弟份额 ≤ limit − reserve_floor 时新兄弟仍可开；
 *        真不足时仍 fail-closed（E_SCOPE_EXHAUSTED，开计划前拒绝、不落 plan/opened）；
 *   [K6] 子计划失败后节点重试：第二次 attempt 开得出计划（planId `…#2`）；
 *   [K7] releaseAllot 纯函数：钳制不产生负值、非可分键不动、坏形状 E_FLOW_CONFIG、不改入参；
 *   [K8] 独子子计划（share 1）行为与 ure-subplan-declared.test.js 既有断言一致（不回归）。
 *
 * 既有用例零改动：本文件为新增独立文件；ure-subplan-declared.test.js 一个字不改（基线 31 用例另行跑）。
 */
import test from 'node:test'
import assert from 'node:assert/strict'
import { FlowEngine, validateFlowDefinition } from '../index.js'
import { createMemoryJournal, validateLedgerPathOrder, JOURNAL_EVENT } from '../src/journal.js'
import { FakeSessionExecutor } from '../src/executors.js'
import { FlowError } from '../src/errors.js'
import { VirtualClock } from '../src/clock.js'
import { releaseAllot, allot, createRootScope, DIVISIBLE_BUDGET_KEYS, CLAMPED_BUDGET_KEYS } from '../src/scope.js'
import { flowDef, sessionNode } from './m1-helpers.mjs'

// ---------------------------------------------------------------------------
// 公共夹具（与 ure-subplan-declared.test.js 同风格）
// ---------------------------------------------------------------------------

/** 最小子计划：start → worker → end（3 节点）。 */
function miniPlan(workerId, { endValue } = {}) {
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

/** 4 节点子计划：start → w1 → w2 → end（K5-B 真不足边界用）。 */
function fourNodePlan({ w1 = 'w1', w2 = 'w2' } = {}) {
  return {
    mode: 'declared',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode(w1),
      sessionNode(w2),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: w1 },
      { from: w1, to: w2 },
      { from: w2, to: 'end' },
    ],
  }
}

/** 根流程：start → lead（带 L1 子计划）→ end；L1 兄弟链 start → …siblings → end。 */
function rootDef(l1Nodes, l1Edges, { budgets } = {}) {
  return flowDef({
    id: 'ure-subplan-siblings',
    ...(budgets ? { budgets } : {}),
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('lead', { config: { subplan: { mode: 'declared', nodes: l1Nodes, edges: l1Edges } } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'lead' },
      { from: 'lead', to: 'end' },
    ],
  })
}

/** L1 层兄弟会话节点（每个带自己的子计划；onChildFailed 显式 fail——失败必须显形为 run 失败）。 */
function siblingNode(id, workerId, { onChildFailed = 'fail', plan } = {}) {
  return sessionNode(id, { config: { subplan: plan ?? miniPlan(workerId), onChildFailed } })
}

function makeHarness(def, { runId = 'r-sib', behaviors = {} } = {}) {
  const compiled = validateFlowDefinition(def, { engineFace: 'dag' })
  const journal = createMemoryJournal({ runId, recordVersion: 2 })
  const exec = new FakeSessionExecutor({ behaviors })
  const engine = new FlowEngine({ executors: { default: exec, session: exec }, clock: new VirtualClock(0, 10) })
  return { compiled, journal, engine, runId }
}

const seqOf = (entry) => entry.seq
const findEntry = (entries, event, predicate = () => true) =>
  entries.find((entry) => entry.event === event && predicate(entry)) ?? null
const entriesOf = (entries, event, predicate = () => true) =>
  entries.filter((entry) => entry.event === event && predicate(entry))

const assertLedgerClean = (entries, label) => {
  const ledger = validateLedgerPathOrder(entries)
  assert.equal(ledger.ok, true, `${label}：path 序校验须通过：${JSON.stringify(ledger.violations)}`)
  assert.equal(ledger.violations.length, 0, `${label}：path 序违规必须为零：${JSON.stringify(ledger.violations)}`)
}

// ---------------------------------------------------------------------------
// [K1] 同父帧两个兄弟子计划（share 0.4 各一，编译期缺省——E2E-FIX-5 后 (1−0.2)/2）：都开得了计划且成功。
// 预算算术（budgets.maxNodes=20；nodesStarted 计入每个 start/end 与父节点本身）：
// lead 划拨 = min(P=18, 18−预留4) = 14（L1 limit）；
// alpha 开计划时 L1 spent=2（nodesStarted 4 − baseline 2）→ P=12，byShare=6，A=0 → 划拨 6；
// alpha 收口释放 6 → beta 开计划时 L1 spent=6 → P=8，byShare=4，A=0 → 划拨 4（≥3 节点）。
// 修复前：alpha 的 6 永占 allotted → beta 划拨 min(4, 8−2−6)=0 → E_SCOPE_EXHAUSTED（本用例红）。
// ---------------------------------------------------------------------------
test('[K1] 两个兄弟子计划（share 0.4 各一，编译期缺省——E2E-FIX-5 后 (1−0.2)/2）都开计划且成功：第二个兄弟不再被首个兄弟的已收口份额挤死', { timeout: 60_000 }, async () => {
  const l1Nodes = [
    { id: 'start', type: 'start', title: 'start' },
    siblingNode('alpha', 'w1'),
    siblingNode('beta', 'w2'),
    { id: 'end', type: 'end', title: 'end' },
  ]
  const l1Edges = [
    { from: 'start', to: 'alpha' },
    { from: 'alpha', to: 'beta' },
    { from: 'beta', to: 'end' },
  ]
  const def = rootDef(l1Nodes, l1Edges, { budgets: { maxNodes: 20 } })
  const { compiled, journal, engine, runId } = makeHarness(def, {
    runId: 'r-k1',
    behaviors: {
      lead: { kind: 'ok', output: { note: 'own-lead' } },
      alpha: { kind: 'ok', output: { note: 'own-alpha' } },
      beta: { kind: 'ok', output: { note: 'own-beta' } },
      w1: { kind: 'ok', output: { text: 'W1' } },
      w2: { kind: 'ok', output: { text: 'W2' } },
    },
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })

  assert.equal(result.status, 'succeeded', '修复后整 run 必须成功（修复前 beta 开不了计划 → run failed）')

  const entries = journal.snapshot()
  for (const nodeId of ['alpha', 'beta']) {
    const settled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === nodeId && e.payload?.path === '/lead')
    assert.ok(settled, `${nodeId} 须在 L1 帧落 node/settled（subplan 节点不进根 nodes 投影——[U-01] 口径）`)
    assert.equal(settled.payload.status, 'succeeded')
    assert.notEqual(settled.payload.statusDetail, 'degraded', '兄弟节点不得被降级收口')
  }
  const alphaOpened = findEntry(entries, JOURNAL_EVENT.PLAN_OPENED, (e) => e.payload?.path === '/lead/alpha')
  const betaOpened = findEntry(entries, JOURNAL_EVENT.PLAN_OPENED, (e) => e.payload?.path === '/lead/beta')
  const alphaClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED, (e) => e.payload?.path === '/lead/alpha')
  const betaClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED, (e) => e.payload?.path === '/lead/beta')
  assert.ok(alphaOpened, 'alpha 须落 plan/opened')
  assert.ok(betaOpened, 'beta 须落 plan/opened（缺陷症状：修复前这里没有）')
  assert.ok(alphaClosed, 'alpha 须落 plan/closed')
  assert.ok(betaClosed, 'beta 须落 plan/closed')
  // E2E-FIX-5（原值 → 新值：0.5 → 0.4）
  assert.equal(alphaOpened.payload.share, 0.4, '编译期缺省：两个兄弟子计划 share = (1−0.2)/2（镜像真机样例）')
  assert.equal(betaOpened.payload.share, 0.4)
  assert.equal(alphaClosed.payload.status, 'succeeded')
  assert.equal(betaClosed.payload.status, 'succeeded')
  assert.equal(alphaClosed.payload.closedReason, 'completed')
  assert.equal(betaClosed.payload.closedReason, 'completed')
  assertLedgerClean(entries, 'K1')
})

// ---------------------------------------------------------------------------
// [K2] 三个兄弟子计划（share 0.8/3 各一——E2E-FIX-5 缺省）：全都能开计划且成功。
// 算术（budgets.maxNodes=30）：lead 划拨 = min(P=28, 28−预留6) = 22（L1 limit）；
// s1：P=20 → byShare=6；s2：P=16 → byShare=5；s3：P=13 → byShare=4（≥3 节点，A=0）。
// 修复前 s3 拒绝（A=11 已被 s1+s2 永占 → 划拨 −2）。
// ---------------------------------------------------------------------------
test('[K2] 三个兄弟子计划（share 0.8/3 各一——E2E-FIX-5 编译期缺省）都开计划且成功', { timeout: 60_000 }, async () => {
  const l1Nodes = [
    { id: 'start', type: 'start', title: 'start' },
    siblingNode('s1', 'w1'),
    siblingNode('s2', 'w2'),
    siblingNode('s3', 'w3'),
    { id: 'end', type: 'end', title: 'end' },
  ]
  const l1Edges = [
    { from: 'start', to: 's1' },
    { from: 's1', to: 's2' },
    { from: 's2', to: 's3' },
    { from: 's3', to: 'end' },
  ]
  const def = rootDef(l1Nodes, l1Edges, { budgets: { maxNodes: 30 } })
  const { compiled, journal, engine, runId } = makeHarness(def, {
    runId: 'r-k2',
    behaviors: {
      lead: { kind: 'ok', output: { note: 'own-lead' } },
      s1: { kind: 'ok', output: { note: 'own-s1' } },
      s2: { kind: 'ok', output: { note: 'own-s2' } },
      s3: { kind: 'ok', output: { note: 'own-s3' } },
      w1: { kind: 'ok', output: { text: 'W1' } },
      w2: { kind: 'ok', output: { text: 'W2' } },
      w3: { kind: 'ok', output: { text: 'W3' } },
    },
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded', '修复后整 run 必须成功（修复前 s3 开不了计划 → run failed）')

  const entries = journal.snapshot()
  const opened = entriesOf(entries, JOURNAL_EVENT.PLAN_OPENED)
  const closed = entriesOf(entries, JOURNAL_EVENT.PLAN_CLOSED)
  assert.deepEqual(
    opened.map((e) => e.payload.path),
    ['/lead', '/lead/s1', '/lead/s2', '/lead/s3'],
    'plan/opened 路径序：父计划 + 三个兄弟（依执行序）',
  )
  assert.equal(closed.length, 4, '父计划 + 三个兄弟各恰一条收口')
  for (const entry of opened) {
    if (entry.payload.path === '/lead') continue
    // E2E-FIX-5（原值 → 新值：1/3 → 0.8/3）
    assert.equal(entry.payload.share, 0.8 / 3, '编译期缺省：三个兄弟 share = (1−0.2)/3')
  }
  for (const entry of closed) {
    assert.equal(entry.payload.status, 'succeeded')
    assert.equal(entry.payload.closedReason, 'completed')
  }
  assertLedgerClean(entries, 'K2')
})

// ---------------------------------------------------------------------------
// [K3] 真机样例结构镜像（e2e-7-nested3，examples/e2e/）：
// root: start → lead → end；L1: start → {alpha, beta, gamma} → end（fan-out，镜像真机边）；
// alpha L2: start → {a1, a2} → end；a1 L3: start → {leaf_a1, leaf_a2} → end；
// beta  L2: start → {b1} → end；     b1  L3: start → {leaf_b1} → end；gamma 无子计划（share 分母=2）。
// 缺陷真机症状即在此结构：beta 永远开不了计划（P=15 share=0.5 按份额=7 预留=5 已划拨=12）。
// ---------------------------------------------------------------------------
test('[K3] 真机样例结构镜像（三层嵌套 + 双兄弟 + 无子计划兄弟）：恰 5 条 plan/opened（先深后广）、恰 5 条 plan/closed、内层先收口、全部 succeeded', { timeout: 60_000 }, async () => {
  const subplanOf = (nodes, edges) => ({ mode: 'declared', nodes, edges })
  const l1 = subplanOf(
    [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('alpha', {
        config: {
          onChildFailed: 'fail',
          subplan: subplanOf(
            [
              { id: 'start', type: 'start', title: 'start' },
              sessionNode('a1', {
                config: {
                  onChildFailed: 'fail',
                  subplan: subplanOf(
                    [
                      { id: 'start', type: 'start', title: 'start' },
                      sessionNode('leaf_a1'),
                      sessionNode('leaf_a2'),
                      { id: 'end', type: 'end', title: 'end' },
                    ],
                    [
                      { from: 'start', to: 'leaf_a1' },
                      { from: 'start', to: 'leaf_a2' },
                      { from: 'leaf_a1', to: 'end' },
                      { from: 'leaf_a2', to: 'end' },
                    ],
                  ),
                },
              }),
              sessionNode('a2'),
              { id: 'end', type: 'end', title: 'end' },
            ],
            [
              { from: 'start', to: 'a1' },
              { from: 'start', to: 'a2' },
              { from: 'a1', to: 'end' },
              { from: 'a2', to: 'end' },
            ],
          ),
        },
      }),
      sessionNode('beta', {
        config: {
          onChildFailed: 'fail',
          subplan: subplanOf(
            [
              { id: 'start', type: 'start', title: 'start' },
              sessionNode('b1', {
                config: {
                  onChildFailed: 'fail',
                  subplan: subplanOf(
                    [
                      { id: 'start', type: 'start', title: 'start' },
                      sessionNode('leaf_b1'),
                      { id: 'end', type: 'end', title: 'end' },
                    ],
                    [
                      { from: 'start', to: 'leaf_b1' },
                      { from: 'leaf_b1', to: 'end' },
                    ],
                  ),
                },
              }),
              { id: 'end', type: 'end', title: 'end' },
            ],
            [
              { from: 'start', to: 'b1' },
              { from: 'b1', to: 'end' },
            ],
          ),
        },
      }),
      sessionNode('gamma'),
      { id: 'end', type: 'end', title: 'end' },
    ],
    [
      { from: 'start', to: 'alpha' },
      { from: 'start', to: 'beta' },
      { from: 'start', to: 'gamma' },
      { from: 'alpha', to: 'end' },
      { from: 'beta', to: 'end' },
      { from: 'gamma', to: 'end' },
    ],
  )
  const def = flowDef({
    id: 'ure-subplan-siblings-k3',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('lead', { config: { onChildFailed: 'fail', subplan: l1 } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'lead' },
      { from: 'lead', to: 'end' },
    ],
  })
  const behaviors = {
    lead: { kind: 'ok', output: { note: 'own-lead' } },
    alpha: { kind: 'ok', output: { note: 'own-alpha' } },
    beta: { kind: 'ok', output: { note: 'own-beta' } },
    gamma: { kind: 'ok', output: { note: 'own-gamma' } },
    a1: { kind: 'ok', output: { note: 'own-a1' } },
    a2: { kind: 'ok', output: { note: 'own-a2' } },
    b1: { kind: 'ok', output: { note: 'own-b1' } },
    leaf_a1: { kind: 'ok', output: { text: 'LA1' } },
    leaf_a2: { kind: 'ok', output: { text: 'LA2' } },
    leaf_b1: { kind: 'ok', output: { text: 'LB1' } },
  }
  const { compiled, journal, engine, runId } = makeHarness(def, { runId: 'r-k3', behaviors })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag', maxSessionDepth: 5 })

  assert.equal(result.status, 'succeeded', '镜像真机结构：修复后整 run 必须成功（修复前 beta 开不了计划 → run failed）')

  const entries = journal.snapshot()
  const betaSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'beta' && e.payload?.path === '/lead')
  assert.ok(betaSettled, 'beta 须在 L1 帧落 node/settled（subplan 节点不进根 nodes 投影——[U-01] 口径）')
  assert.equal(betaSettled.payload.status, 'succeeded')

  const opened = entriesOf(entries, JOURNAL_EVENT.PLAN_OPENED)
  const closed = entriesOf(entries, JOURNAL_EVENT.PLAN_CLOSED)
  assert.equal(opened.length, 5, '恰 5 条 plan/opened（5 个父节点各一：lead / alpha / beta / a1 / b1）')
  assert.equal(closed.length, 5, '恰 5 条 plan/closed')
  assert.deepEqual(
    opened.map((e) => e.payload.path),
    ['/lead', '/lead/alpha', '/lead/alpha/a1', '/lead/beta', '/lead/beta/b1'],
    'plan/opened 路径序 = 先深后广（与 tmp/ure-e2e-1215/nested3-offline.mjs 的 EXPECT_PATHS 一致）',
  )
  const closeSeq = Object.fromEntries(closed.map((e) => [e.payload.path, seqOf(e)]))
  assert.ok(
    closeSeq['/lead/alpha/a1'] < closeSeq['/lead/alpha'] && closeSeq['/lead/alpha'] < closeSeq['/lead'],
    '内层先收口：a1 < alpha < lead',
  )
  assert.ok(
    closeSeq['/lead/beta/b1'] < closeSeq['/lead/beta'] && closeSeq['/lead/beta'] < closeSeq['/lead'],
    '内层先收口：b1 < beta < lead',
  )
  for (const entry of closed) {
    assert.equal(entry.payload.status, 'succeeded', `计划 ${entry.payload.path} 收口状态 succeeded`)
    assert.equal(entry.payload.closedReason, 'completed')
  }
  const betaOpened = findEntry(entries, JOURNAL_EVENT.PLAN_OPENED, (e) => e.payload?.path === '/lead/beta')
  assert.ok(betaOpened, '缺陷症状（真机 E2E）：beta 必须开得出计划')
  // E2E-FIX-5（原值 → 新值：0.5 → 0.4）
  assert.equal(betaOpened.payload.share, 0.4, 'L1 两个带子计划的兄弟（alpha/beta）缺省 share=(1−0.2)/2；gamma 不入分母')
  assertLedgerClean(entries, 'K3')
})

// ---------------------------------------------------------------------------
// [K4] plan/closed.payload.budgetReleased == 该计划 plan/opened 的 scopeSnapshot.budgetAllotted。
// E2E-FIX-4（2026-12-15，K-27 (a)）：maxNodes 按声明子树定额——lead 声明子树 = 自身 4 + alpha 3 + beta 3 = 10
// （budgets.maxNodes=30，P=28 > 0 → 划拨 10，L1 limit）；alpha/beta 各划拨声明节点数 3。
// 注：maxNodes 划拨不再随兄弟/释放变化（确定性）；释放观测的份额敏感通道只剩墙钟键（本用例不锁），
// budgetReleased == budgetAllotted 的记账不变量（E2E-FIX-2）在定额口径下继续成立。
// ---------------------------------------------------------------------------
test('[K4] budgetReleased 观测键：恰等于 plan/opened 的 scopeSnapshot.budgetAllotted；第二兄弟划拨额证明父帧 allotted 已下降', { timeout: 60_000 }, async () => {
  const l1Nodes = [
    { id: 'start', type: 'start', title: 'start' },
    siblingNode('alpha', 'w1'),
    siblingNode('beta', 'w2'),
    { id: 'end', type: 'end', title: 'end' },
  ]
  const l1Edges = [
    { from: 'start', to: 'alpha' },
    { from: 'alpha', to: 'beta' },
    { from: 'beta', to: 'end' },
  ]
  const def = rootDef(l1Nodes, l1Edges, { budgets: { maxNodes: 30 } })
  const { compiled, journal, engine, runId } = makeHarness(def, {
    runId: 'r-k4',
    behaviors: {
      lead: { kind: 'ok', output: { note: 'own-lead' } },
      alpha: { kind: 'ok', output: { note: 'own-alpha' } },
      beta: { kind: 'ok', output: { note: 'own-beta' } },
      w1: { kind: 'ok', output: { text: 'W1' } },
      w2: { kind: 'ok', output: { text: 'W2' } },
    },
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded')

  const entries = journal.snapshot()
  for (const sibling of ['alpha', 'beta']) {
    const opened = findEntry(entries, JOURNAL_EVENT.PLAN_OPENED, (e) => e.payload?.path === `/lead/${sibling}`)
    const closed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED, (e) => e.payload?.path === `/lead/${sibling}`)
    assert.ok(opened && closed)
    assert.ok('budgetReleased' in closed.payload, `plan/closed 必须带观测键 budgetReleased（${sibling}）`)
    assert.deepEqual(
      closed.payload.budgetReleased,
      opened.payload.scopeSnapshot.budgetAllotted,
      `budgetReleased == scopeSnapshot.budgetAllotted（${sibling}；含 maxNodes / maxWallClockMs / maxRetriesTotal 三可分键）`,
    )
    assert.deepEqual(
      Object.keys(closed.payload.budgetReleased).sort(),
      [...DIVISIBLE_BUDGET_KEYS].slice().sort(),
      'budgetReleased 只含可分键（非可分键不参与划拨记账）',
    )
  }
  const alphaOpened = findEntry(entries, JOURNAL_EVENT.PLAN_OPENED, (e) => e.payload?.path === '/lead/alpha')
  const betaOpened = findEntry(entries, JOURNAL_EVENT.PLAN_OPENED, (e) => e.payload?.path === '/lead/beta')
  const alphaClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED, (e) => e.payload?.path === '/lead/alpha')
  assert.equal(alphaOpened.payload.scopeSnapshot.budgetAllotted.maxNodes, 3, 'alpha 划拨 = 声明节点数 3（E2E-FIX-4 定额）')
  assert.equal(alphaClosed.payload.budgetReleased.maxNodes, 3)
  assert.equal(
    betaOpened.payload.scopeSnapshot.budgetAllotted.maxNodes,
    3,
    'beta 划拨 = 声明节点数 3（E2E-FIX-4 定额；旧行为=份额 byShare 8，修复前 A=10 → 划拨 2 < 3 节点被拒）',
  )
  assertLedgerClean(entries, 'K4')
})

// ---------------------------------------------------------------------------
// [K5] 预算边界（E2E-FIX-4 后语义更新）：
//  A（紧张但容得下）：声明子树定额下 beta 仍开得出计划；
//  B（原「真不足」通道已被 E2E-FIX-4 移除）：编译期已保证总声明节点数 ≤ maxNodes（任务书 §1），
//    maxNodes 的引擎级拒绝在定额口径下不可构造（3332 检查成为恒成立不变量）；fail-closed 残留通道
//    = 父剩余 P ≤ 0（ure-subplan-declared-quota.test.js [Q6]）与 maxRetriesTotal 份额（D8-a）。
// B 算术（budgets.maxNodes=16，两个 4 节点子计划）：lead 声明子树 = 4 + 4 + 4 = 12 → 划拨 12（L1 limit，
// P=14 > 0）；alpha 划拨 4；alpha 子树 4 节点跑完（L1 spent=7）→ beta：P = 12 − 7 = 5 > 0 → 划拨 4 → 开得出计划。
// ---------------------------------------------------------------------------
test('[K5-A] 预算紧张但容得下：已收口兄弟用量 + 新兄弟份额 ≤ limit − reserve_floor → 新兄弟仍开得了计划', { timeout: 60_000 }, async () => {
  const l1Nodes = [
    { id: 'start', type: 'start', title: 'start' },
    siblingNode('alpha', 'w1'),
    siblingNode('beta', 'w2'),
    { id: 'end', type: 'end', title: 'end' },
  ]
  const l1Edges = [
    { from: 'start', to: 'alpha' },
    { from: 'alpha', to: 'beta' },
    { from: 'beta', to: 'end' },
  ]
  const def = rootDef(l1Nodes, l1Edges, { budgets: { maxNodes: 20 } })
  const { compiled, journal, engine, runId } = makeHarness(def, {
    runId: 'r-k5a',
    behaviors: {
      lead: { kind: 'ok', output: { note: 'own-lead' } },
      alpha: { kind: 'ok', output: { note: 'own-alpha' } },
      beta: { kind: 'ok', output: { note: 'own-beta' } },
      w1: { kind: 'ok', output: { text: 'W1' } },
      w2: { kind: 'ok', output: { text: 'W2' } },
    },
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded', '紧张但容得下：两个兄弟都必须成功（= K1 同算术的另一面）')
  const betaOpened = findEntry(journal.snapshot(), JOURNAL_EVENT.PLAN_OPENED, (e) => e.payload?.path === '/lead/beta')
  assert.ok(betaOpened, 'beta 开得了计划')
  assert.equal(betaOpened.payload.scopeSnapshot.budgetAllotted.maxNodes, 3, 'beta 划拨 = 声明节点数 3（E2E-FIX-4 定额；旧行为= min(byShare=4, P=8 − 预留 2 − A=0)）')
  assertLedgerClean(journal.snapshot(), 'K5-A')
})

test('[K5-B] E2E-FIX-4：份额真不足的旧拒绝通道已移除——4 节点子计划按声明定额开得出计划（fail-closed 残留通道见 [Q6]/[D8-a]）', { timeout: 60_000 }, async () => {
  const l1Nodes = [
    { id: 'start', type: 'start', title: 'start' },
    siblingNode('alpha', 'w1', { plan: fourNodePlan({ w1: 'wa', w2: 'wb' }) }),
    siblingNode('beta', 'w2', { plan: fourNodePlan({ w1: 'wc', w2: 'wd' }) }),
    { id: 'end', type: 'end', title: 'end' },
  ]
  const l1Edges = [
    { from: 'start', to: 'alpha' },
    { from: 'alpha', to: 'beta' },
    { from: 'beta', to: 'end' },
  ]
  const def = rootDef(l1Nodes, l1Edges, { budgets: { maxNodes: 16 } })
  const { compiled, journal, engine, runId } = makeHarness(def, {
    runId: 'r-k5b',
    behaviors: {
      lead: { kind: 'ok', output: { note: 'own-lead' } },
      alpha: { kind: 'ok', output: { note: 'own-alpha' } },
      beta: { kind: 'ok', output: { note: 'own-beta' } },
      wa: { kind: 'ok', output: { text: 'WA' } },
      wb: { kind: 'ok', output: { text: 'WB' } },
      wc: { kind: 'ok', output: { text: 'WC' } },
      wd: { kind: 'ok', output: { text: 'WD' } },
    },
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded', 'E2E-FIX-4（2026-12-15，K-27 (a)）：声明定额 → 两个兄弟都开得出计划')
  const entries = journal.snapshot()
  const betaOpened = findEntry(entries, JOURNAL_EVENT.PLAN_OPENED, (e) => e.payload?.path === '/lead/beta')
  assert.ok(betaOpened, 'beta 开得出计划（旧行为=byShare 2 < 4 开计划前拒）')
  assert.equal(betaOpened.payload.scopeSnapshot.budgetAllotted.maxNodes, 4, 'beta 划拨 = 声明节点数 4')
  const betaSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'beta')
  assert.equal(betaSettled.payload.status, 'succeeded')
  const alphaClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED, (e) => e.payload?.path === '/lead/alpha')
  assert.ok(alphaClosed, 'alpha 已正常收口（其份额已归还——定额口径下收口归还继续生效）')
  assert.equal(alphaClosed.payload.status, 'succeeded')
  assertLedgerClean(entries, 'K5-B')
})

// ---------------------------------------------------------------------------
// [K6] 子计划失败后节点重试：第二次 attempt 开得出计划（planId `…#2`）。
// 根层 alpha 节点（retry.max=1）带子计划；worker w 第 1 次执行失败 → 计划收口（份额归还）→
// 节点重试 → attempt 2 重新 allot → plan/opened{planId:'alpha#2'} → w 第 2 次成功。
// E2E-FIX-4（2026-12-15，K-27 (a)）：maxNodes 按声明定额（alpha 子计划 3 节点）→ 两次 attempt 各划拨 3
//（旧行为 #1=min(P=30, 30−预留6)=24、#2=min(27, 27−6−0)=21；修复前 A=24 → #2 划拨 −3 → 重试失败）。
// 重试不再被首次份额卡死的关键 = 收口归还（E2E-FIX-2）+ 声明定额（E2E-FIX-4）双保险。
// w 的「先败后成」用函数行为（FakeSessionExecutor 支持 `(args) => behavior`）：子计划重开会重置 w 的
// attempt 计数（数组行为按 attempt 索引会两次都取第 1 项），故用闭包计数区分两次子计划运行。
// ---------------------------------------------------------------------------
test('[K6] 子计划失败后重试：第二次 attempt 开得出计划（planId alpha#2）——重试不再被首次份额卡死', { timeout: 60_000 }, async () => {
  const def = flowDef({
    id: 'ure-subplan-siblings-k6',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('alpha', {
        config: {
          retry: { max: 1, backoffMs: 0 },
          onChildFailed: 'fail',
          subplan: miniPlan('w'),
        },
      }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'alpha' },
      { from: 'alpha', to: 'end' },
    ],
  })
  let wCalls = 0
  const { compiled, journal, engine, runId } = makeHarness(def, {
    runId: 'r-k6',
    behaviors: {
      alpha: { kind: 'ok', output: { note: 'own-alpha' } },
      w: () => {
        wCalls += 1
        return wCalls === 1
          ? { kind: 'error', message: 'k6 第一次子计划运行失败（fake）' }
          : { kind: 'ok', output: { text: 'W-RETRY-OK' } }
      },
    },
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded', '修复后：重试的第二次 attempt 必须成功（修复前 #2 allot 被拒 → run failed）')
  assert.equal(result.nodes.alpha.status, 'succeeded')
  assert.equal(result.nodes.alpha.attempts, 2, 'alpha 重试了一次')

  const entries = journal.snapshot()
  const opened = entriesOf(entries, JOURNAL_EVENT.PLAN_OPENED)
  const closed = entriesOf(entries, JOURNAL_EVENT.PLAN_CLOSED)
  assert.deepEqual(
    opened.map((e) => e.payload.planId),
    ['alpha#1', 'alpha#2'],
    '两次 attempt 各开一次计划（planId 带 attempt 后缀）',
  )
  assert.equal(closed.length, 2, '两次计划各恰一条收口')
  const firstClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED, (e) => e.payload?.planId === 'alpha#1')
  const secondOpened = findEntry(entries, JOURNAL_EVENT.PLAN_OPENED, (e) => e.payload?.planId === 'alpha#2')
  const secondClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED, (e) => e.payload?.planId === 'alpha#2')
  assert.equal(firstClosed.payload.status, 'failed', '第一次计划按子失败收口')
  assert.equal(firstClosed.payload.closedReason, 'node-failed')
  assert.ok('budgetReleased' in firstClosed.payload, '失败收口路径同样归还份额（全部收口路径的单一汇合点）')
  assert.equal(firstClosed.payload.budgetReleased.maxNodes, 3, '#1 释放它划拨到的 3（声明节点数）')
  assert.equal(
    secondOpened.payload.scopeSnapshot.budgetAllotted.maxNodes,
    3,
    '#2 划拨 = 声明节点数 3（旧行为=min(P=27, 27−预留6−A=0)=21：#1 的 24 已归还才取得到）',
  )
  assert.equal(secondClosed.payload.status, 'succeeded')
  assert.equal(secondClosed.payload.closedReason, 'completed')
  assert.equal(secondClosed.payload.budgetReleased.maxNodes, 3, '#2 收口同样归还它划拨到的 3')
  const retried = findEntry(entries, JOURNAL_EVENT.NODE_RETRY, (e) => e.payload?.nodeId === 'alpha')
  assert.ok(retried, '须落 node/retry（alpha 重试）')
  assert.ok(
    seqOf(firstClosed) < seqOf(secondOpened) && seqOf(secondOpened) < seqOf(secondClosed),
    '窗口序：#1 收口 < #2 开计划 < #2 收口（重开序合法）',
  )
  const alphaAttemptSeqs = entriesOf(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'alpha' && e.payload?.path === '/')
    .map((e) => e.payload.attempt)
  assert.deepEqual(alphaAttemptSeqs, [2], 'alpha 节点终局 attempt=2（重试后收口；attempt 非回退）')
  // 口径注记：validateLedgerPathOrder 的窗口模型取首个 plan/opened 与首个 plan/closed，
  // 无法表达「父节点 attempt 重开同一 path」（引擎合法模式，见 engine.js _openPlansOf 注释
  // 「同一 path 可因父节点 attempt 重开，只看末态」）；故本用例不整本校验，改用上面的窗口序断言。
})

// ---------------------------------------------------------------------------
// [K7] releaseAllot 纯函数（scope.js）：钳制 / 非可分键不动 / 坏形状 E_FLOW_CONFIG / 不改入参 /
//      allot → releaseAllot 往返（allotted 回到划拨前）。
// ---------------------------------------------------------------------------
test('[K7] releaseAllot 纯函数：max(0,·) 钳制不产生负值、非可分键原样保留、坏形状 E_FLOW_CONFIG、不修改入参、allot 往返还原', { timeout: 30_000 }, () => {
  const makeParent = () => ({
    path: '/',
    depth: 0,
    limit: { maxNodes: 24, maxWallClockMs: 100_000, maxRetriesTotal: 13, maxConcurrency: 3, maxLoopIterations: 20, maxNodeExecutions: 256, defaultNodeTimeoutMs: 30_000 },
    spent: { maxNodes: 2, maxWallClockMs: 0, maxRetriesTotal: 0, maxConcurrency: 0, maxLoopIterations: 0, maxNodeExecutions: 0, defaultNodeTimeoutMs: 0 },
    allotted: { maxNodes: 12, maxWallClockMs: 50_000, maxRetriesTotal: 6, maxConcurrency: 0, maxLoopIterations: 0, maxNodeExecutions: 0, defaultNodeTimeoutMs: 0 },
    grants: [],
    deadline: 100_000,
    depthLimit: 3,
    maxSessionDepth: 5,
    reserveRatio: 0.2,
    noProgressLimit: 3,
    parentAvailable: null,
  })
  const childLimit = { maxNodes: 7, maxWallClockMs: 30_000, maxRetriesTotal: 4, maxConcurrency: 3, maxLoopIterations: 20, maxNodeExecutions: 256, defaultNodeTimeoutMs: 30_000 }

  const parent = makeParent()
  const parentSnapshot = JSON.parse(JSON.stringify(parent))
  const released = releaseAllot(parent, childLimit)
  assert.notEqual(released, parent, '返回新对象（纯函数）')
  assert.deepEqual(parent, parentSnapshot, '不修改入参')
  assert.equal(released.allotted.maxNodes, 12 - 7, '可分键按份额归还')
  assert.equal(released.allotted.maxWallClockMs, 50_000 - 30_000)
  assert.equal(released.allotted.maxRetriesTotal, 6 - 4)
  assert.equal(released.allotted.maxConcurrency, 0, '非可分键不参与划拨记账，原样保留')
  assert.equal(released.allotted.maxLoopIterations, 0)
  assert.equal(released.allotted.maxNodeExecutions, 0)
  assert.equal(released.limit.maxNodes, 24, 'limit 不动')
  assert.equal(released.spent.maxNodes, 2, 'spent 不动（用量已计入父帧，不得因归还而抹掉）')

  // 钳制：childLimit 大于剩余 allotted → 0（不产生负值）。
  const clamped = releaseAllot(makeParent(), { ...childLimit, maxNodes: 99 })
  assert.equal(clamped.allotted.maxNodes, 0, 'max(0, 12 − 99) = 0（钳制）')

  // 坏形状 → E_FLOW_CONFIG（fail-closed，与文件内其它函数同风格）。
  const expectFlowConfig = (fn, label) => {
    assert.throws(fn, (error) => error instanceof FlowError && error.code === 'E_FLOW_CONFIG', label)
  }
  expectFlowConfig(() => releaseAllot(null, childLimit), 'parent=null → E_FLOW_CONFIG')
  expectFlowConfig(() => releaseAllot({ limit: {}, spent: {} }, childLimit), '缺 allotted → E_FLOW_CONFIG')
  expectFlowConfig(() => releaseAllot(makeParent(), 'nope'), 'childLimit 非对象 → E_FLOW_CONFIG')
  expectFlowConfig(() => releaseAllot(makeParent(), { ...childLimit, maxNodes: -1 }), 'childLimit.maxNodes 负数 → E_FLOW_CONFIG')
  expectFlowConfig(() => releaseAllot(makeParent(), { ...childLimit, maxWallClockMs: 'x' }), 'childLimit.maxWallClockMs 非数值 → E_FLOW_CONFIG')

  // allot → releaseAllot 往返：allotted 回到划拨前（逐键还原）。
  const root = createRootScope({
    limits: { maxNodes: 24, maxWallClockMs: 100_000, maxRetriesTotal: 13, maxConcurrency: 3, maxLoopIterations: 20, maxNodeExecutions: 256, defaultNodeTimeoutMs: 30_000 },
    now: 0,
  })
  const allotResult = allot(root, { planId: 'p1', now: 0, share: 0.5, requiredSessionDepth: 1 })
  const afterGrant = allotResult.parent
  const afterRelease = releaseAllot(afterGrant, allotResult.child.limit)
  for (const key of DIVISIBLE_BUDGET_KEYS) {
    assert.equal(afterRelease.allotted[key], root.allotted[key], `allot → releaseAllot 往返：allotted.${key} 回到划拨前`)
  }
  for (const key of CLAMPED_BUDGET_KEYS) {
    assert.equal(afterRelease.allotted[key], root.allotted[key], `非可分键 ${key} 不参与记账`)
  }
})

// ---------------------------------------------------------------------------
// [K8] 独子子计划（share 1）不回归：行为与 ure-subplan-declared.test.js 既有断言一致。
// ---------------------------------------------------------------------------
test('[K8] 独子子计划（share 1）不回归：恰一对 plan/opened + plan/closed、budgetReleased == budgetAllotted、combine 输出形状不变', { timeout: 60_000 }, async () => {
  const def = flowDef({
    id: 'ure-subplan-siblings-k8',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('lead', { config: { subplan: miniPlan('w', { endValue: 'W-END' }) } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'lead' },
      { from: 'lead', to: 'end' },
    ],
  })
  const { compiled, journal, engine, runId } = makeHarness(def, {
    runId: 'r-k8',
    behaviors: {
      lead: { kind: 'ok', output: { note: 'own-lead' } },
      w: { kind: 'ok', output: { text: 'W-DONE' } },
    },
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded')
  assert.equal(result.nodes.lead.status, 'succeeded')
  assert.equal(result.tree.children.length, 1)
  assert.equal(result.tree.children[0].path, '/lead')
  assert.equal(result.tree.children[0].result, 'W-END')

  const entries = journal.snapshot()
  const opened = entriesOf(entries, JOURNAL_EVENT.PLAN_OPENED)
  const closed = entriesOf(entries, JOURNAL_EVENT.PLAN_CLOSED)
  assert.equal(opened.length, 1, '独子：恰一条 plan/opened')
  assert.equal(closed.length, 1, '独子：恰一条 plan/closed')
  assert.equal(opened[0].payload.share, 1, '独子 share = 1')
  assert.deepEqual(closed[0].payload.budgetReleased, opened[0].payload.scopeSnapshot.budgetAllotted, '独子同样归还并观测')
  const leadSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'lead')
  assert.deepEqual(
    leadSettled.payload.output,
    { note: 'own-lead', child: { runId: 'r-k8', status: 'succeeded', tree: result.tree.children[0] } },
    'combine own（缺省）：ownOutput 展开 + child 契约（与 combineChildSuccess 语义一致）',
  )
  assertLedgerClean(entries, 'K8')
})
