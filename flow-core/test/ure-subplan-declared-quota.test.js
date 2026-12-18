/**
 * E2E-FIX-4（2026-12-15）：子计划节点额度按声明规模定额。
 *
 * 依据：用户 20:18 裁决 `docs/22` §5 K-27 的 (a)（原话「a，完成后重测宽树」）；任务书
 * `tmp/ure-fix4/lead-brief.md` §3。
 *
 * 规则锁定（scope.js allot + engine.js _runChildPlan 的 declaredNodes 通道）：
 *   [Q1] allot 单元：declaredNodes 在场 → maxNodes granted = 声明值（不乘 share、不扣预留与
 *        已划拨、不做 granted<=0 拒绝）；snapshotAvailable 仍记真实 P；墙钟键仍走旧公式
 *        min(⌊P×share⌋, P−reserve−A)。
 *   [Q2] 校验：declaredNodes = 0 / -1 / 1.5 / '3' → E_FLOW_CONFIG（信息带收到值）。
 *   [Q3] 不传 declaredNodes 逐字不变：旧公式期望值直接写进断言；同一输入传/不传只差 maxNodes 一键。
 *   [Q4] 引擎级 22 节点宽树（4 个并行父节点 × 各 2 叶 + 根层 start/end，真机饿死形状复现）：
 *        受控执行器让第 4 个父节点等前三个子计划的叶子都启动后才结束自己的会话段 → 它开子计划时
 *        根层已启动 17 个节点（P=15，旧公式 ⌊15×0.25⌋=3 < 4 必拒）；声明定额后 4 个 plan/opened
 *        全落账、budgetAllotted.maxNodes = 各自声明节点数、run succeeded。
 *        两个变体：子计划声明 share 0.25 / 不声明（缺省——E2E-FIX-5 后 = (1−0.2)/4 = 0.2）。
 *   [Q5] 32 节点形状离线跑通：深树 32（2 父 × 各 2 分支 × 各 5 节点第三层）与宽树 32
 *        （5 父 × 各 3 叶）→ succeeded，且每个子计划 budgetAllotted.maxNodes = 声明节点数。
 *   [Q6] 根额度真用尽仍拒：父 spent.maxNodes = limit → P=0，传 declaredNodes 仍
 *        E_SCOPE_EXHAUSTED（「父剩余 0 ≤ 0，不得开子计划」——fail-closed 不放宽）。
 *
 * 宽树 32 的 share 注记（离线 vs 真机）：5 个并行兄弟的墙钟份额 Σ 约束
 * Σ granted ≤ P − reserve（E2E-FIX-2 归还发生在计划收口、真机上先于后续父节点开计划）；
 * 离线假执行器节点即时完成、5 个计划可同时开着不收口 → 旧缺省 1/5（Σ=1.0）会让第 5 个父节点墙钟
 * 划拨 ≈ 0 被拒（墙钟键算法本任务一行不改）。E2E-FIX-5 后缺省 = (1−0.2)/5 = 0.16（Σ=0.8 ≤ 0.8
 * 恰合规）；本用例仍显式声明 share 0.15——既作「显式 share 不受缺省改动影响」的回归锚，
 * 也不依赖收口释放时序；maxNodes 断言不受 share 值影响（declaredNodes 定额）。
 */
import test from 'node:test'
import assert from 'node:assert/strict'
import { FlowEngine, validateFlowDefinition } from '../index.js'
import { createMemoryJournal, validateLedgerPathOrder, JOURNAL_EVENT } from '../src/journal.js'
import { FakeSessionExecutor } from '../src/executors.js'
import { VirtualClock } from '../src/clock.js'
import { createRootScope, allot } from '../src/scope.js'
import { flowDef, sessionNode, ControlledExecutor } from './m1-helpers.mjs'

// ---------------------------------------------------------------------------
// 单元（allot 纯函数）
// ---------------------------------------------------------------------------

/** 单元测试根作用域：7 键齐备（与 schema 缺省同量级，避免 CLAMPED 键 undefined）。 */
const UNIT_LIMITS = {
  maxNodes: 32,
  maxWallClockMs: 10_000,
  maxRetriesTotal: 16,
  maxConcurrency: 3,
  maxLoopIterations: 20,
  maxNodeExecutions: 256,
  defaultNodeTimeoutMs: 30_000,
}

function makeParent({ spent = {}, allotted = {} } = {}) {
  const root = createRootScope({ limits: UNIT_LIMITS, now: 0 })
  return { ...root, spent: { ...root.spent, ...spent }, allotted: { ...root.allotted, ...allotted } }
}

test('[Q1] allot 单元：declaredNodes 在场 → maxNodes granted = 声明值；墙钟键仍走旧公式 min(⌊P×share⌋, P−reserve−A)', () => {
  // 旧公式明显不够的父作用域：P = 32−26 = 6；byShare = ⌊6×0.25⌋ = 1；headroom−A = (6−6)−5 = −5。
  const parent = makeParent({
    spent: { maxNodes: 26, maxWallClockMs: 4_000 },
    allotted: { maxNodes: 5, maxWallClockMs: 1_000 },
  })
  const { child, parent: parentNext, snapshot } = allot(parent, {
    planId: 'a1',
    now: 0,
    share: 0.25,
    declaredNodes: 4,
    timeoutMs: 5_000,
  })
  assert.equal(child.limit.maxNodes, 4, 'limit.maxNodes = declaredNodes（不乘 share / 不扣预留与已划拨）')
  assert.equal(parentNext.allotted.maxNodes, 5 + 4, 'nextAllotted.maxNodes = A + declaredNodes')
  assert.equal(snapshot.budgetAllotted.maxNodes, 4)
  assert.equal(snapshot.budgetAvailable.maxNodes, 6, 'snapshotAvailable 仍记真实 P = 32 − 26 = 6（审计可见父当时剩多少）')
  assert.equal(snapshot.reserveFloor.maxNodes, 6, 'snapshotReserve 照旧 = ⌊32×0.2⌋')
  // 墙钟键（其它键算法一行不改）：P = 10 000 − 4 000 = 6 000 → byShare = ⌊6 000×0.25⌋ = 1 500；
  // headroom − A = (6 000 − 2 000) − 1 000 = 3 000 → granted = 1 500。
  assert.equal(child.limit.maxWallClockMs, 1_500, 'maxWallClockMs 仍 = min(⌊P×share⌋, P − reserve − A)')
  assert.equal(snapshot.budgetAllotted.maxWallClockMs, 1_500)
  // maxRetriesTotal：P = 16 → ⌊16×0.25⌋ = 4；headroom − A = (16−3) − 0 = 13 → granted = 4。
  assert.equal(child.limit.maxRetriesTotal, 4, 'maxRetriesTotal 仍按旧公式（share 只继续作用于墙钟/重试原状）')
  assert.equal(child.path, '/a1')
  assert.equal(child.depth, 1)
  assert.equal(snapshot.share, 0.25)
  // 同输入若不传 declaredNodes → 旧公式 granted = min(1, −5) = −5 ≤ 0 → E_SCOPE_EXHAUSTED（[Q3] 锁逐字不变）。
})

test('[Q2] declaredNodes 校验：0 / -1 / 1.5 / \'3\' → E_FLOW_CONFIG（信息里带收到的值）', () => {
  const parent = makeParent()
  for (const bad of [0, -1, 1.5, '3']) {
    assert.throws(
      () => allot(parent, { planId: 'q2', now: 0, share: 0.5, declaredNodes: bad, timeoutMs: 5_000 }),
      (err) => {
        assert.equal(err.code, 'E_FLOW_CONFIG', `declaredNodes=${JSON.stringify(bad)} 须 E_FLOW_CONFIG`)
        assert.ok(
          err.message.includes(JSON.stringify(bad)),
          `信息须带收到的值（收到 ${err.message}）`,
        )
        return true
      },
      `declaredNodes = ${JSON.stringify(bad)} 必须拒绝`,
    )
  }
  // 对照：正整数字符串以外的合法值不拒（1 与 32）。
  for (const good of [1, 32]) {
    const { child } = allot(parent, { planId: 'q2ok', now: 0, share: 0.5, declaredNodes: good, timeoutMs: 5_000 })
    assert.equal(child.limit.maxNodes, good)
  }
})

test('[Q3] 不传 declaredNodes 逐字不变：旧公式期望值直接断言；同一输入传/不传只差 maxNodes 一键', () => {
  const parent = makeParent({ spent: { maxNodes: 8 }, allotted: { maxNodes: 4 } })
  // —— 不传（改动前手算）：maxNodes：P = 24 → byShare = ⌊24×0.25⌋ = 6；headroom − A = (24−6) − 4 = 14 → granted = 6 ——
  const legacy = allot(parent, { planId: 'b1', now: 0, share: 0.25, timeoutMs: 5_000 })
  assert.equal(legacy.child.limit.maxNodes, 6, '旧公式 min(⌊P×share⌋, P − reserve − A) = 6')
  assert.equal(legacy.snapshot.budgetAllotted.maxNodes, 6)
  assert.equal(legacy.parent.allotted.maxNodes, 4 + 6, '不传时 nextAllotted = A + granted（旧口径）')
  // 墙钟旧公式：P = 10 000 → byShare = 2 500；headroom − A = 8 000 − 0 = 8 000 → granted = 2 500。
  assert.equal(legacy.child.limit.maxWallClockMs, 2_500)
  assert.equal(legacy.child.limit.maxRetriesTotal, 4, 'P = 16 → ⌊16×0.25⌋ = 4')

  // —— 同一输入 + declaredNodes = 4：只有 maxNodes 换成声明值（4 ≠ 6：声明值替换份额值，不是下限）——
  const declared = allot(parent, { planId: 'b2', now: 0, share: 0.25, declaredNodes: 4, timeoutMs: 5_000 })
  assert.equal(declared.child.limit.maxNodes, 4)
  assert.equal(declared.child.limit.maxWallClockMs, legacy.child.limit.maxWallClockMs, '墙钟两番一致')
  assert.equal(declared.child.limit.maxRetriesTotal, legacy.child.limit.maxRetriesTotal, '重试两番一致')
  assert.equal(declared.snapshot.budgetAvailable.maxNodes, legacy.snapshot.budgetAvailable.maxNodes, 'budgetAvailable 都记真实 P')
  assert.equal(declared.parent.allotted.maxNodes, 4 + 4, '传 declaredNodes 时 nextAllotted = A + declaredNodes')

  // —— 旧公式的拒绝路径也逐字不变（granted ≤ 0 → E_SCOPE_EXHAUSTED；declaredNodes 缺席时仍拒）——
  const starved = makeParent({
    spent: { maxNodes: 26, maxWallClockMs: 4_000 },
    allotted: { maxNodes: 5, maxWallClockMs: 1_000 },
  })
  assert.throws(
    () => allot(starved, { planId: 'b3', now: 0, share: 0.25, timeoutMs: 5_000 }),
    (err) => {
      assert.equal(err.code, 'E_SCOPE_EXHAUSTED')
      assert.ok(
        err.message.includes('maxNodes: 划拨 -5 ≤ 0'),
        `旧拒绝原文逐字不变（byShare=1、headroom−A=−5；收到 ${err.message}）`,
      )
      assert.ok(err.message.includes('已划拨=5'))
      return true
    },
    '不传 declaredNodes 的饿死输入必须仍拒（flow 面与既有调用方零变化）',
  )
})

test('[Q6] 根额度真用尽仍拒：父 spent.maxNodes = limit → P = 0，传 declaredNodes 仍 E_SCOPE_EXHAUSTED（父剩余 ≤ 0）', () => {
  const parent = makeParent({ spent: { maxNodes: 32 } })
  assert.throws(
    () => allot(parent, { planId: 'c1', now: 0, share: 1, declaredNodes: 4, timeoutMs: 5_000 }),
    (err) => {
      assert.equal(err.code, 'E_SCOPE_EXHAUSTED', 'P ≤ 0 拒绝保留（哪怕 declaredNodes 在场）')
      assert.ok(
        err.message.includes('maxNodes: 父剩余 0 ≤ 0，不得开子计划'),
        `拒绝消息点名「父剩余 0 ≤ 0，不得开子计划」（收到 ${err.message}）`,
      )
      assert.equal(err.details.available.maxNodes, 0)
      return true
    },
    '根额度真用尽时必须 fail-closed',
  )
})

// ---------------------------------------------------------------------------
// 引擎级（_runChildPlan 的 allot 调用带 declaredNodes: childNodeCount）
// ---------------------------------------------------------------------------

function assertLedgerClean(entries, label) {
  const ledger = validateLedgerPathOrder(entries)
  assert.equal(ledger.ok, true, `${label}：path 序校验须通过：${JSON.stringify(ledger.violations)}`)
  assert.equal(ledger.violations.length, 0, `${label}：path 序违规必须为零：${JSON.stringify(ledger.violations)}`)
}

/** 4 节点子计划：start → k1 ‖ k2 → end（Q4 的「各 2 个叶子」）。 */
function twinLeafSubplan({ declareShare } = {}) {
  return {
    mode: 'declared',
    ...(declareShare ? { share: 0.25 } : {}),
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('k1'),
      sessionNode('k2'),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'k1' },
      { from: 'start', to: 'k2' },
      { from: 'k1', to: 'end' },
      { from: 'k2', to: 'end' },
    ],
  }
}

/** 22 节点宽树：根层 start → p1‖p2‖p3‖p4 → end（6）+ 4 个 4 节点子计划（16）。 */
function wideTree22({ declareShare } = {}) {
  return flowDef({
    id: 'ure-fix4-wide22',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('p1', { config: { subplan: twinLeafSubplan({ declareShare }) } }),
      sessionNode('p2', { config: { subplan: twinLeafSubplan({ declareShare }) } }),
      sessionNode('p3', { config: { subplan: twinLeafSubplan({ declareShare }) } }),
      sessionNode('p4', { config: { subplan: twinLeafSubplan({ declareShare }) } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'p1' },
      { from: 'start', to: 'p2' },
      { from: 'start', to: 'p3' },
      { from: 'start', to: 'p4' },
      { from: 'p1', to: 'end' },
      { from: 'p2', to: 'end' },
      { from: 'p3', to: 'end' },
      { from: 'p4', to: 'end' },
    ],
  })
}

/**
 * [Q4] 受控执行：p1..p3 的会话段立即完成（其子计划照常跑）；p4 的会话段 hold 到
 * 前三个子计划的 6 个叶子（k1/k2）全部启动之后才放行——于是 p4 开子计划时根层已启动
 * 17 个节点（start + p1..p3 own 3 + 3×4 子计划节点 + p4 own），P = 15。
 */
async function runWide22({ declareShare, runId }) {
  const def = wideTree22({ declareShare })
  const compiled = validateFlowDefinition(def, { engineFace: 'dag' })
  const journal = createMemoryJournal({ runId, recordVersion: 2 })
  const exec = new ControlledExecutor({
    behavior: (args) => (args.node.id === 'p4' ? { hold: true } : undefined),
  })
  const engine = new FlowEngine({ executors: { default: exec, session: exec }, clock: new VirtualClock(0, 10) })
  const runPromise = engine.run(compiled, { runId, journal, engineFace: 'dag' })
  await exec.waitFor(
    () => exec.startLog.filter((entry) => /^k[12]$/.test(entry.nodeId)).length >= 6 && exec.call('p4') !== null,
    { timeoutMs: 30_000, label: 'wide22：6 个叶子已启动且 p4 会话段已被调度' },
  )
  exec.release('p4', { output: { note: 'own-p4' } })
  const result = await runPromise
  return { result, entries: journal.snapshot() }
}

test('[Q4] 22 节点宽树（真机饿死形状复现）：4 个 plan/opened 全落账、budgetAllotted.maxNodes = 声明节点数、run succeeded——变体 A：子计划声明 share 0.25', { timeout: 60_000 }, async () => {
  const { result, entries } = await runWide22({ declareShare: true, runId: 'r-q4a' })
  assert.equal(result.status, 'succeeded', '第 4 个父节点不再被份额饿死（真机修复前 completed_with_errors/failed）')
  for (const p of ['p1', 'p2', 'p3', 'p4']) {
    assert.equal(result.nodes[p].status, 'succeeded', `${p} 须 succeeded`)
  }
  const opened = entries.filter((entry) => entry.event === JOURNAL_EVENT.PLAN_OPENED)
  assert.equal(opened.length, 4, '恰 4 条 plan/opened（含真机饿死位 /p4）')
  for (const entry of opened) {
    assert.equal(entry.payload.planNodes.length, 4)
    assert.equal(
      entry.payload.scopeSnapshot.budgetAllotted.maxNodes,
      4,
      `${entry.payload.path} 划拨 = 声明节点数 4（share 0.25 / P=15 时旧公式只给 3）`,
    )
    assert.equal(entry.payload.share, 0.25, '声明的 share 原样入账（share 继续作用于墙钟键）')
  }
  assert.equal(opened[3].payload.path, '/p4', '第 4 个父（最后放行）的计划也开得出')
  assertLedgerClean(entries, 'Q4-A')
})

test('[Q4] 22 节点宽树——变体 B：不声明 share（编译期缺省 0.2——E2E-FIX-5 后 (1−0.2)/4）', { timeout: 60_000 }, async () => {
  const { result, entries } = await runWide22({ declareShare: false, runId: 'r-q4b' })
  assert.equal(result.status, 'succeeded')
  const opened = entries.filter((entry) => entry.event === JOURNAL_EVENT.PLAN_OPENED)
  assert.equal(opened.length, 4)
  for (const entry of opened) {
    assert.equal(entry.payload.scopeSnapshot.budgetAllotted.maxNodes, 4, `${entry.payload.path} 划拨 = 声明节点数（与 share 声明与否无关）`)
    assert.equal(entry.payload.share, 0.2, '缺省 0.2（原值 → 新值：0.25 → 0.2，E2E-FIX-5）原样入账')
  }
  assertLedgerClean(entries, 'Q4-B')
})

// ---------------------------------------------------------------------------
// [Q5] 32 节点形状（深树 / 宽树）
// ---------------------------------------------------------------------------

/** 5 节点子计划：start → k1 ‖ k2 ‖ k3 → end。 */
function fiveNodeSubplan({ share } = {}) {
  return {
    mode: 'declared',
    ...(share !== undefined ? { share } : {}),
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('k1'),
      sessionNode('k2'),
      sessionNode('k3'),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'k1' },
      { from: 'start', to: 'k2' },
      { from: 'start', to: 'k3' },
      { from: 'k1', to: 'end' },
      { from: 'k2', to: 'end' },
      { from: 'k3', to: 'end' },
    ],
  }
}

/** 深树 32：根 4（start + p1‖p2 + end）+ 父帧 2×4（start + c1‖c2 + end）+ 分支帧 4×5 = 32。 */
function deepTree32() {
  const branch = (id) => sessionNode(id, { config: { subplan: fiveNodeSubplan() } })
  const parentPlan = () => ({
    mode: 'declared',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      branch('c1'),
      branch('c2'),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'c1' },
      { from: 'start', to: 'c2' },
      { from: 'c1', to: 'end' },
      { from: 'c2', to: 'end' },
    ],
  })
  return flowDef({
    id: 'ure-fix4-deep32',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('p1', { config: { subplan: parentPlan() } }),
      sessionNode('p2', { config: { subplan: parentPlan() } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'p1' },
      { from: 'start', to: 'p2' },
      { from: 'p1', to: 'end' },
      { from: 'p2', to: 'end' },
    ],
  })
}

/** 宽树 32：根 7（start + w1..w5 + end）+ 5 个 5 节点子计划 = 32；share 0.15（见文件头注记）。 */
function wideTree32() {
  const leader = (id) => sessionNode(id, { config: { subplan: fiveNodeSubplan({ share: 0.15 }) } })
  return flowDef({
    id: 'ure-fix4-wide32',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      leader('w1'),
      leader('w2'),
      leader('w3'),
      leader('w4'),
      leader('w5'),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'w1' },
      { from: 'start', to: 'w2' },
      { from: 'start', to: 'w3' },
      { from: 'start', to: 'w4' },
      { from: 'start', to: 'w5' },
      { from: 'w1', to: 'end' },
      { from: 'w2', to: 'end' },
      { from: 'w3', to: 'end' },
      { from: 'w4', to: 'end' },
      { from: 'w5', to: 'end' },
    ],
  })
}

function makeFakeHarness(def, { runId }) {
  const compiled = validateFlowDefinition(def, { engineFace: 'dag' })
  const journal = createMemoryJournal({ runId, recordVersion: 2 })
  const exec = new FakeSessionExecutor({})
  const engine = new FlowEngine({ executors: { default: exec, session: exec }, clock: new VirtualClock(0, 10) })
  return { compiled, journal, engine, runId }
}

test('[Q5] 深树 32（2 父 × 各 2 分支 × 各 5 节点第三层）：succeeded；每个 plan/opened 的 budgetAllotted.maxNodes = 声明节点数', { timeout: 60_000 }, async () => {
  const { compiled, journal, engine, runId } = makeFakeHarness(deepTree32(), { runId: 'r-q5-deep' })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded', '32 节点深树离线整 run 成功（真机修复前稳定失败）')
  const entries = journal.snapshot()
  const opened = entries.filter((entry) => entry.event === JOURNAL_EVENT.PLAN_OPENED)
  assert.equal(opened.length, 6, '恰 6 条 plan/opened（2 个 L1 + 4 个 L2）')
  for (const entry of opened) {
    // 定额口径 = 声明子树总节点数（含嵌套）：L1 计划 = 自身 4 + 2 × 分支子树 5 = 14；L2 分支计划（无嵌套）= 5。
    // 帧内 spent 按子树计数（E2E-FIX-3），定额与之同构内层 allot 的 P 才不为负。
    const expected = entry.payload.path === '/p1' || entry.payload.path === '/p2' ? 14 : 5
    assert.equal(entry.payload.planNodes.length, expected === 14 ? 4 : 5, `${entry.payload.path} 自身声明 ${expected === 14 ? 4 : 5} 节点`)
    assert.equal(
      entry.payload.scopeSnapshot.budgetAllotted.maxNodes,
      expected,
      `${entry.payload.path} 划拨 = 声明子树节点数 ${expected}（不再随兄弟推进缩水）`,
    )
  }
  for (const p of ['p1', 'p2']) {
    assert.equal(result.nodes[p].status, 'succeeded')
  }
  assertLedgerClean(entries, 'Q5-deep')
})

test('[Q5] 宽树 32（5 父 × 各 3 叶，share 0.15 见文件头注记）：succeeded；每个 plan/opened 的 budgetAllotted.maxNodes = 声明节点数', { timeout: 60_000 }, async () => {
  const { compiled, journal, engine, runId } = makeFakeHarness(wideTree32(), { runId: 'r-q5-wide' })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded', '32 节点宽树离线整 run 成功（真机修复前稳定失败）')
  const entries = journal.snapshot()
  const opened = entries.filter((entry) => entry.event === JOURNAL_EVENT.PLAN_OPENED)
  assert.equal(opened.length, 5, '恰 5 条 plan/opened（w1..w5）')
  for (const entry of opened) {
    assert.equal(entry.payload.planNodes.length, 5)
    assert.equal(
      entry.payload.scopeSnapshot.budgetAllotted.maxNodes,
      5,
      `${entry.payload.path} 划拨 = 声明节点数 5（旧缺省 share 1/5 时旧公式给 ⌊P×0.2⌋ 且 Σ 受 headroom 钳）`,
    )
  }
  for (const w of ['w1', 'w2', 'w3', 'w4', 'w5']) {
    assert.equal(result.nodes[w].status, 'succeeded')
  }
  assertLedgerClean(entries, 'Q5-wide')
})
