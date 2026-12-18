/**
 * E2E-FIX-3（2026-12-15）：子计划「已用量」按子树计数——并行污染回归锁。
 *
 * 缺陷（真机 E2E-20261215 / e2e-9-maxdepth 实证）：子计划帧的 spent =「run 级共享计数器 −
 * 开计划基线」。串行时该差值恰好等于子树用量；但并行兄弟子计划 / 父帧其它节点一旦在窗口内执行，
 * 差值就把**别人的**执行算进本子计划——真机 e2e-9-maxdepth 中 /p1 的 P 被算成负数（「父剩余 -5」），
 * 后开的兄弟 c12/c22 被 E_SCOPE_EXHAUSTED 错误降级，run 收口 completed_with_errors。
 *
 * 修复（tmp/ure-fix3/lead-brief.md，按子树计数）：spent(cc) = own(cc) + Σ 直接下级子计划帧；
 * own = 本帧 nodeStates 各节点 attempts 现算之和（含在跑；重试一次 = attempts 2）。
 * docs/18 §4 份额公式、scope.js 的 allot/releaseAllot、常量、错误码、事件名一律不动。
 *
 * 用例清单（lead-brief.md §5 S1–S8）：
 *   [S1] 根帧两个并行兄弟子计划（fan-out + 信号交错加固）各自 spent.maxNodes === 3（不含对方子树）；
 *   [S2] 子计划开着时父帧普通节点执行并结束（chainA 挂起等待 → peer 尝试落在窗口内）→ spent 不含 peer；
 *   [S3] 三层嵌套：/lead 收口 spent = own(3) + /lead/c spent(3) = 6（下级用量并入父帧子树）；
 *   [S4] 子计划内节点重试 1 次成功：该计划 spent.maxRetriesTotal === 1（attempts−1）、兄弟 === 0；
 *   [S5] 墙钟口径不动：spent.maxWallClockMs 有限且为正（P-2 用例另锁撞份额行为）；
 *   [S6] scope/check 与 plan/closed 数值同源（同一 _subplanUsageOf 实现）；
 *   [S7] 3 父各 1 分支三层（23 节点、默认预算）全部 succeeded、零降级（锁不回退）；
 *   [S8] 2 父 × 2 个带第三层的分支（25 节点）：修复后恢复全绿（真机降级形状的离线镜像；
 *        份额公式在更紧预算下的降级行为由 shape-sweep after 对比佐证，不在本用例断言）。
 *
 * mutation 契约（沙箱副本执行，见 evidence/ure/P1/FIX-20261215-spent-subtree/）：
 *   M1（恢复共享计数器差值）→ S1 / S2 红；M2（去掉下级求和，只算 own）→ S3 红。
 */
import test from 'node:test'
import assert from 'node:assert/strict'
import { FlowEngine, validateFlowDefinition } from '../index.js'
import { createMemoryJournal, validateLedgerPathOrder, JOURNAL_EVENT } from '../src/journal.js'
import { FakeSessionExecutor } from '../src/executors.js'
import { VirtualClock } from '../src/clock.js'
import { flowDef, sessionNode } from './m1-helpers.mjs'

// ---------------------------------------------------------------------------
// 公共夹具（与 ure-subplan-siblings.test.js 同风格）
// ---------------------------------------------------------------------------

/** 最小子计划：start → worker → end（3 节点）。 */
function miniPlan(workerId, { retry } = {}) {
  return {
    mode: 'declared',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode(workerId, retry ? { config: { retry } } : {}),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: workerId },
      { from: workerId, to: 'end' },
    ],
  }
}

/** 根流程：start → 各兄弟（fan-out，根帧可并行）→ end（join 屏障等全部兄弟）。 */
function rootFanoutDef(siblings, { budgets } = {}) {
  return flowDef({
    id: 'ure-subplan-spent-subtree',
    ...(budgets ? { budgets } : {}),
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      ...siblings,
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      ...siblings.map((node) => ({ from: 'start', to: node.id })),
      ...siblings.map((node) => ({ from: node.id, to: 'end' })),
    ],
  })
}

/** 根流程串行链：start → p1 → p2 → … → end（前一父收口归还份额后才开下一位，
 *  份额划拨无 A 递减饿死；shape-sweep 根层串行形状的离线镜像）。 */
function rootChainDef(parents, { budgets } = {}) {
  return flowDef({
    id: 'ure-subplan-spent-subtree',
    ...(budgets ? { budgets } : {}),
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      ...parents,
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: parents[0].id },
      ...parents.slice(1).map((node, i) => ({ from: parents[i].id, to: node.id })),
      { from: parents[parents.length - 1].id, to: 'end' },
    ],
  })
}

/** 带子计划的会话节点（onChildFailed 显式 fail——失败必须显形）。 */
function subplanNode(id, plan, extraConfig = {}) {
  return sessionNode(id, { config: { subplan: plan, onChildFailed: 'fail', ...extraConfig } })
}

function makeHarness(def, { runId = 'r-spent', behaviors = {} } = {}) {
  const compiled = validateFlowDefinition(def, { engineFace: 'dag' })
  const journal = createMemoryJournal({ runId, recordVersion: 2 })
  const exec = new FakeSessionExecutor({ behaviors })
  const engine = new FlowEngine({ executors: { default: exec, session: exec }, clock: new VirtualClock(0, 10) })
  return { compiled, journal, engine, runId }
}

const findEntry = (entries, event, predicate = () => true) =>
  entries.find((entry) => entry.event === event && predicate(entry)) ?? null
const entriesOf = (entries, event, predicate = () => true) =>
  entries.filter((entry) => entry.event === event && predicate(entry))

const assertLedgerClean = (entries, label) => {
  const ledger = validateLedgerPathOrder(entries)
  assert.equal(ledger.ok, true, `${label}：path 序校验须通过：${JSON.stringify(ledger.violations)}`)
  assert.equal(ledger.violations.length, 0, `${label}：path 序违规必须为零：${JSON.stringify(ledger.violations)}`)
}

/** 测试信号（确定性时序加固：async 行为挂起等待，保证跨帧交错必发生）。 */
function defer() {
  let resolve
  const promise = new Promise((r) => {
    resolve = r
  })
  return { promise, resolve }
}

/** 收口 spent 投影（plan/closed.payload.spent）。 */
const spentOfClosed = (entries, path) => {
  const closed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED, (e) => e.payload?.path === path)
  assert.ok(closed, `${path} 须落 plan/closed`)
  return closed.payload.spent
}

// ---------------------------------------------------------------------------
// [S1] 根帧两个并行兄弟子计划：spent 只算自己的子树，不含对方的执行。
// 交错加固：beta 的 wb 挂起等 alpha 子计划内 wa 先跑（alphaGate）——保证 alpha 收口时
// beta 的子帧至少已执行 start（修复前差值 = 3 + ≥1 → 必红；修复后恒 3）。
// 预算算术（默认 maxNodes=64（2026-12-15 D-07））：根 spent=3（start+alpha+beta own）→ P=61、share=0.5、
// 预留=floor(64×0.2)=12 → 各划拨 min(floor(61/2)=30, 61−12)=49→30 ≥ 3 节点。总执行 10 节点。断言只看
// spent 差值，不依赖划拨数值。
// ---------------------------------------------------------------------------
test('[S1] 并行兄弟子计划：各自 plan/closed.spent.maxNodes === 3（run 级共享计数器的差值会把兄弟子树算进来）', { timeout: 60_000 }, async () => {
  const alphaGate = defer()
  const def = rootFanoutDef([
    subplanNode('alpha', miniPlan('wa')),
    subplanNode('beta', miniPlan('wb')),
  ])
  const { compiled, journal, engine, runId } = makeHarness(def, {
    runId: 'r-s1',
    behaviors: {
      alpha: { kind: 'ok', output: { note: 'own-alpha' } },
      beta: { kind: 'ok', output: { note: 'own-beta' } },
      wa: () => {
        alphaGate.resolve()
        return { kind: 'ok', output: { text: 'WA' } }
      },
      wb: async () => {
        await alphaGate.promise
        return { kind: 'ok', output: { text: 'WB' } }
      },
    },
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })

  assert.equal(result.status, 'succeeded', '两个兄弟子计划都必须成功')
  const entries = journal.snapshot()
  for (const nodeId of ['alpha', 'beta']) {
    const opened = findEntry(entries, JOURNAL_EVENT.PLAN_OPENED, (e) => e.payload?.path === `/${nodeId}`)
    assert.ok(opened, `${nodeId} 须落 plan/opened`)
    assert.equal(opened.payload.share, 0.4, '编译期缺省（E2E-FIX-5，原值 0.5 → 新值 0.4）：两个兄弟子计划 share = (1−0.2)/2')
  }
  // —— 修复核心断言：spent 按子树计数，各自只含自己的 3 个节点（start/worker/end）。
  // 修复前（差值实现）：alpha 收口时 beta 子帧已执行 ≥1 节点 → alpha spent ≥ 4 → 本断言红。
  assert.equal(spentOfClosed(entries, '/alpha').maxNodes, 3, 'alpha spent = 自己子树 3 节点（不含 beta 子树）')
  assert.equal(spentOfClosed(entries, '/beta').maxNodes, 3, 'beta spent = 自己子树 3 节点（不含 alpha 子树）')
  assert.equal(spentOfClosed(entries, '/alpha').maxRetriesTotal, 0)
  assert.equal(spentOfClosed(entries, '/beta').maxRetriesTotal, 0)
  // 账面与份额一致：收口时 budgetReleased 恒等于开计划的 budgetAllotted（E2E-FIX-2 不回归）。
  const alphaOpened = findEntry(entries, JOURNAL_EVENT.PLAN_OPENED, (e) => e.payload?.path === '/alpha')
  const alphaClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED, (e) => e.payload?.path === '/alpha')
  assert.equal(alphaClosed.payload.budgetReleased.maxNodes, alphaOpened.payload.scopeSnapshot.budgetAllotted.maxNodes)
  assertLedgerClean(entries, 'S1')
})

// ---------------------------------------------------------------------------
// [S2] 子计划开着时父帧普通会话节点执行并结束 → spent 不含它。
// 时序加固（三信号全序，确定性）：
//   1) sub1 与 chainA 并行启动（各自 +1 在 baseline 前）；
//   2) sub1 子帧 wa 触发 planStarted → chainA 才 settle → peer 尝试开始（+1 落在窗口内）；
//   3) peer 触发 peerDone → sub1 子帧最后一个 worker wc 才放行 → sub1 收口必在 peer 之后。
// 预期：sub1 spent = 子帧 4 节点（start/wa/wc/end）；修复前差值 = 4 + peer(1) = 5 → 红。
// ---------------------------------------------------------------------------
test('[S2] 父帧普通节点在子计划窗口内执行并结束：spent.maxNodes === 4（不含父帧节点的执行）', { timeout: 60_000 }, async () => {
  const planStarted = defer()
  const peerDone = defer()
  const plan = {
    mode: 'declared',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('wa'),
      sessionNode('wc'),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'wa' },
      { from: 'wa', to: 'wc' },
      { from: 'wc', to: 'end' },
    ],
  }
  const def = flowDef({
    id: 'ure-subplan-spent-subtree-s2',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      subplanNode('sub1', plan),
      sessionNode('chainA'),
      sessionNode('peer'),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'sub1' },
      { from: 'start', to: 'chainA' },
      { from: 'chainA', to: 'peer' },
      { from: 'sub1', to: 'end' },
      { from: 'chainA', to: 'end' },
      { from: 'peer', to: 'end' },
    ],
  })
  const { compiled, journal, engine, runId } = makeHarness(def, {
    runId: 'r-s2',
    behaviors: {
      sub1: { kind: 'ok', output: { note: 'own-sub1' } },
      chainA: async () => {
        await planStarted.promise
        return { kind: 'ok', output: { note: 'chainA-after-plan-started' } }
      },
      peer: () => {
        peerDone.resolve()
        return { kind: 'ok', output: { note: 'peer-in-window' } }
      },
      wa: () => {
        planStarted.resolve()
        return { kind: 'ok', output: { text: 'WA' } }
      },
      wc: async () => {
        await peerDone.promise
        return { kind: 'ok', output: { text: 'WC' } }
      },
    },
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })

  assert.equal(result.status, 'succeeded')
  const entries = journal.snapshot()
  // 窗口佐证：peer 的尝试开始（node/start）确实落在 sub1 计划窗口（plan/opened 之后、plan/closed 之前）。
  const sub1Opened = findEntry(entries, JOURNAL_EVENT.PLAN_OPENED, (e) => e.payload?.path === '/sub1')
  const sub1Closed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED, (e) => e.payload?.path === '/sub1')
  const peerStart = findEntry(entries, JOURNAL_EVENT.NODE_START, (e) => e.payload?.nodeId === 'peer' && e.payload?.path === '/')
  assert.ok(peerStart, 'peer 须落 node/start（根帧）')
  assert.ok(
    sub1Opened.seq < peerStart.seq && peerStart.seq < sub1Closed.seq,
    'peer 的尝试开始须在 sub1 计划窗口内（时序加固前提）',
  )
  // —— 修复核心断言：sub1 子树 4 节点，不含 peer 的执行（修复前差值 = 5 → 红）。
  assert.equal(spentOfClosed(entries, '/sub1').maxNodes, 4, 'sub1 spent = 子帧 4 节点（不含父帧 peer）')
  assertLedgerClean(entries, 'S2')
})

// ---------------------------------------------------------------------------
// [S3] 三层嵌套：父计划收口的 spent 并入下级子计划用量（含已收口的下级帧）。
// 结构：根 start → lead[L1: start → c[L2: start → w → end] → end] → end（全串行）。
// /lead/c spent = 3（自己子树）；/lead spent = own(3：start/c/end) + /lead/c(3) = 6。
// 注：串行下差值实现数值相同（K1–K8 全绿的原因）；本用例锁「下级并入」——mutation M2
//（去掉下级求和、只算 own）时 /lead = 3 ≠ 6 → 红。
// ---------------------------------------------------------------------------
test('[S3] 三层嵌套：/lead 收口 spent = own(3) + /lead/c spent(3) = 6（下级子计划用量并入父帧）', { timeout: 60_000 }, async () => {
  const def = flowDef({
    id: 'ure-subplan-spent-subtree-s3',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      subplanNode('lead', {
        mode: 'declared',
        nodes: [
          { id: 'start', type: 'start', title: 'start' },
          subplanNode('c', miniPlan('w')),
          { id: 'end', type: 'end', title: 'end' },
        ],
        edges: [
          { from: 'start', to: 'c' },
          { from: 'c', to: 'end' },
        ],
      }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'lead' },
      { from: 'lead', to: 'end' },
    ],
  })
  const { compiled, journal, engine, runId } = makeHarness(def, {
    runId: 'r-s3',
    behaviors: {
      lead: { kind: 'ok', output: { note: 'own-lead' } },
      c: { kind: 'ok', output: { note: 'own-c' } },
      w: { kind: 'ok', output: { text: 'W' } },
    },
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })

  assert.equal(result.status, 'succeeded')
  const entries = journal.snapshot()
  const innerClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED, (e) => e.payload?.path === '/lead/c')
  const outerClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED, (e) => e.payload?.path === '/lead')
  assert.ok(innerClosed && outerClosed, '内层与外层计划都须收口')
  assert.ok(innerClosed.seq < outerClosed.seq, '内层 /lead/c 先于外层 /lead 收口')
  assert.equal(spentOfClosed(entries, '/lead/c').maxNodes, 3, '内层 spent = 自己子树 3 节点')
  // —— 修复核心断言：父帧 spent = own + Σ 直接下级（含已收口的下级帧——childPlanFrames 不摘除）。
  assert.equal(spentOfClosed(entries, '/lead').maxNodes, 6, '/lead spent = own(3) + /lead/c(3)')
  assert.equal(result.nodes.lead.attempts, 1)
  assertLedgerClean(entries, 'S3')
})

// ---------------------------------------------------------------------------
// [S4] 子计划内节点失败重试 1 次成功：spent 按已启动的不同节点数现算（重试不重复计节点），
// 重试计数 maxRetriesTotal = Σ max(0, attempts−1) 只归发生重试的那个子计划，兄弟为零。
// 交错加固：beta 的 wb 挂起等 alpha 的 w 第二次尝试先跑（wRetry2 信号）。
// 口径变更（E2E-FIX-6，2026-12-15）：maxNodes 由「attempts 求和」改为「不同节点数」——
// 断言原值 4 → 新值 3；依据 = 定额口径（E2E-FIX-4 declaredNodes）下重试不再消耗节点额度。
// ---------------------------------------------------------------------------
test('[S4] 子计划内节点重试：alpha spent.maxNodes=3 / maxRetriesTotal=1；兄弟 beta = 3 / 0', { timeout: 60_000 }, async () => {
  const wRetry2 = defer()
  let wCalls = 0
  const def = rootFanoutDef([
    subplanNode('alpha', miniPlan('w', { retry: { max: 1, backoffMs: 0 } })),
    subplanNode('beta', miniPlan('wb')),
  ])
  const { compiled, journal, engine, runId } = makeHarness(def, {
    runId: 'r-s4',
    behaviors: {
      alpha: { kind: 'ok', output: { note: 'own-alpha' } },
      beta: { kind: 'ok', output: { note: 'own-beta' } },
      w: () => {
        wCalls += 1
        if (wCalls === 2) wRetry2.resolve()
        return wCalls === 1
          ? { kind: 'error', message: 's4 第一次 w 失败（fake，retryable）' }
          : { kind: 'ok', output: { text: 'W-RETRY-OK' } }
      },
      wb: async () => {
        await wRetry2.promise
        return { kind: 'ok', output: { text: 'WB' } }
      },
    },
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })

  assert.equal(result.status, 'succeeded', '重试成功后 run 必须成功')
  assert.equal(wCalls, 2, 'w 恰好执行两次（失败 + 重试）')
  const entries = journal.snapshot()
  // alpha 子树：start + w + end = 3 个不同节点（w 重试 1 次不重复计）；重试 1 次（E2E-FIX-6：原值 4 → 3）。
  assert.equal(spentOfClosed(entries, '/alpha').maxNodes, 3, 'alpha spent = start + w + end = 3（不同节点数，重试不重复计）')
  assert.equal(spentOfClosed(entries, '/alpha').maxRetriesTotal, 1, 'alpha 重试 1 次')
  // beta 子树 3 节点、零重试——修复前差值实现下 alpha 窗口内的 retry（共享 stats.retries）会算进 beta。
  assert.equal(spentOfClosed(entries, '/beta').maxNodes, 3)
  assert.equal(spentOfClosed(entries, '/beta').maxRetriesTotal, 0, 'beta 零重试（兄弟的重试不进本子计划）')
  assertLedgerClean(entries, 'S4')
})

// ---------------------------------------------------------------------------
// [S5] 墙钟口径不动：spent.maxWallClockMs 与 _childWallElapsedMs 同式（有限正数；
// 撞份额行为由 ure-subplan-declared.test.js [P-2] 另行锁定，此处只锁「窗口观测键仍在、
// 不因本修复把子层墙钟算成 0 / NaN」）。
// ---------------------------------------------------------------------------
test('[S5] 墙钟观测键不回归：子计划 spent.maxWallClockMs 为有限正数（VirtualClock 步进）', { timeout: 60_000 }, async () => {
  const def = flowDef({
    id: 'ure-subplan-spent-subtree-s5',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      subplanNode('lead', miniPlan('w')),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'lead' },
      { from: 'lead', to: 'end' },
    ],
  })
  const { compiled, journal, engine, runId } = makeHarness(def, {
    runId: 'r-s5',
    behaviors: {
      lead: { kind: 'ok', output: { note: 'own-lead' } },
      w: { kind: 'ok', output: { text: 'W' } },
    },
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded')

  const entries = journal.snapshot()
  const spent = spentOfClosed(entries, '/lead')
  assert.ok(
    typeof spent.maxWallClockMs === 'number' && Number.isFinite(spent.maxWallClockMs) && spent.maxWallClockMs > 0,
    `maxWallClockMs 须为有限正数（收到 ${JSON.stringify(spent.maxWallClockMs)}）`,
  )
  assertLedgerClean(entries, 'S5')
})

// ---------------------------------------------------------------------------
// [S6] scope/check 与 plan/closed 数值同源：二者共用 _subplanUsageOf（同一实现），
// 子帧末条 scope/check 的 budgetSpent.maxNodes == 同帧 plan/closed.spent.maxNodes
//（采样点在最后节点终态之后，attempts 已定格）。
// ---------------------------------------------------------------------------
test('[S6] 同源一致性：子帧末条 scope/check.budgetSpent == plan/closed.spent（含父帧并下级）', { timeout: 60_000 }, async () => {
  const def = flowDef({
    id: 'ure-subplan-spent-subtree-s6',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      subplanNode('lead', {
        mode: 'declared',
        nodes: [
          { id: 'start', type: 'start', title: 'start' },
          subplanNode('c', miniPlan('w')),
          { id: 'end', type: 'end', title: 'end' },
        ],
        edges: [
          { from: 'start', to: 'c' },
          { from: 'c', to: 'end' },
        ],
      }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'lead' },
      { from: 'lead', to: 'end' },
    ],
  })
  const { compiled, journal, engine, runId } = makeHarness(def, {
    runId: 'r-s6',
    behaviors: {
      lead: { kind: 'ok', output: { note: 'own-lead' } },
      c: { kind: 'ok', output: { note: 'own-c' } },
      w: { kind: 'ok', output: { text: 'W' } },
    },
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded')

  const entries = journal.snapshot()
  for (const path of ['/lead/c', '/lead']) {
    const checks = entriesOf(entries, JOURNAL_EVENT.SCOPE_CHECK, (e) => e.payload?.path === path)
    assert.ok(checks.length > 0, `${path} 须落 scope/check 采样`)
    const lastCheck = checks[checks.length - 1]
    const closed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED, (e) => e.payload?.path === path)
    assert.ok(closed, `${path} 须落 plan/closed`)
    assert.equal(
      lastCheck.payload.budgetSpent.maxNodes,
      closed.payload.spent.maxNodes,
      `${path}：scope/check 与 plan/closed 数值同源（同一 _subplanUsageOf）`,
    )
    assert.equal(lastCheck.payload.budgetSpent.maxRetriesTotal, closed.payload.spent.maxRetriesTotal, `${path}：retries 同源`)
  }
  // 父帧末条采样并入了下级（3+3=6），不是 own-only（mutation M2 的另一红点）。
  const leadChecks = entriesOf(entries, JOURNAL_EVENT.SCOPE_CHECK, (e) => e.payload?.path === '/lead')
  assert.equal(leadChecks[leadChecks.length - 1].payload.budgetSpent.maxNodes, 6)
})

// ---------------------------------------------------------------------------
// [S7] 真机样例结构镜像（e2e-9-maxdepth 离线版）：2 父各 1 分支带第三层（16 节点、
// 根层串行链）。任务书原拟 3 父（23 节点）在默认 32 预算下数学不可行：并行版第三父
// 划拨 min(9, 28−6−18)=4（份额公式 A 递减）、串行版第三父 P 被根帧 run 级累计挤压到
// 16、划拨 5，均容不下分支所需的 6（份额公式残留、与 spent 修复正交；真机 e2e-9 即
// 2 组长结构且全过——granted 15/10）。本用例按 e2e-9 忠实镜像锁「不再因 spent 污染回退」：
// 全部 succeeded、零降级。
// 预算算术（原缺省 32，串行；2026-12-15 D-07 起缺省 maxNodes=64，P/划拨数值按 64 放大、更宽松，断言只锁
// succeeded/计划计数/spent 子树值，不含划拨数值）：p1 derive 时 spent=2 → P=62、share 0.5 → 划拨 31；
// 分支：P=62−2=60、独子 share=1、reserve=12 → 划拨 48 ≥ 6。p2 derive 时 spent=9
//（start+p1 子树 7+p2 own）→ P=55、A=0（已归还）→ 划拨 27 ≥ 7。总执行 16 ≤ 64。
// ---------------------------------------------------------------------------
test('[S7] 2 父各 1 分支三层（16 节点，根层串行，e2e-9 镜像）：4 条计划全部开成并 succeeded、零降级', { timeout: 60_000 }, async () => {
  const siblings = ['p1', 'p2'].map((p) =>
    subplanNode(p, {
      mode: 'declared',
      nodes: [
        { id: 'start', type: 'start', title: 'start' },
        subplanNode('c', miniPlan('w')),
        { id: 'end', type: 'end', title: 'end' },
      ],
      edges: [
        { from: 'start', to: 'c' },
        { from: 'c', to: 'end' },
      ],
    }),
  )
  const def = rootChainDef(siblings)
  const behaviors = {
    p1: { kind: 'ok', output: { note: 'own-p1' } },
    p2: { kind: 'ok', output: { note: 'own-p2' } },
    c: { kind: 'ok', output: { note: 'own-c' } },
    w: { kind: 'ok', output: { text: 'W' } },
  }
  const { compiled, journal, engine, runId } = makeHarness(def, { runId: 'r-s7', behaviors })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })

  assert.equal(result.status, 'succeeded', '修复后整 run 必须成功（真机修复前 completed_with_errors）')
  const entries = journal.snapshot()
  const opened = entriesOf(entries, JOURNAL_EVENT.PLAN_OPENED)
  const closed = entriesOf(entries, JOURNAL_EVENT.PLAN_CLOSED)
  assert.equal(opened.length, 4, '恰 4 条 plan/opened（2 个 L1 + 2 个 L2）')
  assert.equal(closed.length, 4, '恰 4 条 plan/closed')
  for (const closedEntry of closed) {
    assert.equal(closedEntry.payload.status, 'succeeded', `计划 ${closedEntry.payload.path} 须 succeeded`)
    assert.equal(closedEntry.payload.closedReason, 'completed')
  }
  const degraded = entriesOf(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.statusDetail === 'degraded')
  assert.equal(degraded.length, 0, '零降级（真机修复前 c12/c22 被错误降级）')
  // 每个子计划的 spent 都是自己的子树（L1 = own 3 + 下级 3 = 6；L2 = 3）。
  for (const p of ['p1', 'p2']) {
    assert.equal(spentOfClosed(entries, `/${p}`).maxNodes, 6, `/${p} spent = own(3)+分支(3)`)
    assert.equal(spentOfClosed(entries, `/${p}/c`).maxNodes, 3)
  }
  assertLedgerClean(entries, 'S7')
})

// ---------------------------------------------------------------------------
// [S8] 任务书原形状：2 父并行 × 各 2 个带第三层的分支（22 节点，默认预算 32）。
// E2E-FIX-4（2026-12-15，用户裁决 K-27 (a)）：maxNodes 按声明子树定额——本形状不再饿死：
//   /p1 /p2 各划拨声明子树 10（自身 4 + 2×分支 3）；四个分支各划拨声明 3；
//   6 条 plan/opened 全落账、run succeeded、零降级。
// 旧口径手算（修复前如实饿死，留档）：root spent=3 → P=29；/p2 = min(⌊29×0.5⌋=14, 29−6−14)=9；
//   /p2 内 c2：P=3、min(⌊3×0.5⌋=1, 3−1)=1 < 申请 3 → E_SCOPE_EXHAUSTED「申请 3 个节点，超出份额内
//   maxNodes=1」——正是 K-27 修复目标（前置红记录：evidence/ure/P1/FIX-20261215-declared-quota/）。
// spent 断言（子树计数口径不变）：/p1 = own(4)+c1(3)+c2(3) = 10；/p2 = own(3)+c1(3)+c2(3) = 9。
// ---------------------------------------------------------------------------
test('[S8] 2 父 × 2 个带第三层的分支（并行，任务书原形状）：E2E-FIX-4 后不再饿死——6 计划全开、run succeeded、零降级', { timeout: 60_000 }, async () => {
  const parent = (id, wA, wB) =>
    subplanNode(id, {
      mode: 'declared',
      nodes: [
        { id: 'start', type: 'start', title: 'start' },
        subplanNode('c1', miniPlan(wA)),
        subplanNode('c2', miniPlan(wB)),
        { id: 'end', type: 'end', title: 'end' },
      ],
      edges: [
        { from: 'start', to: 'c1' },
        { from: 'start', to: 'c2' },
        { from: 'c1', to: 'end' },
        { from: 'c2', to: 'end' },
      ],
    })
  const def = rootFanoutDef([parent('p1', 'w1', 'w2'), parent('p2', 'w3', 'w4')])
  const behaviors = {
    p1: { kind: 'ok', output: { note: 'own-p1' } },
    p2: { kind: 'ok', output: { note: 'own-p2' } },
    c1: { kind: 'ok', output: { note: 'own-c1' } },
    c2: { kind: 'ok', output: { note: 'own-c2' } },
    w1: { kind: 'ok', output: { text: 'W1' } },
    w2: { kind: 'ok', output: { text: 'W2' } },
    w3: { kind: 'ok', output: { text: 'W3' } },
    w4: { kind: 'ok', output: { text: 'W4' } },
  }
  const { compiled, journal, engine, runId } = makeHarness(def, { runId: 'r-s8', behaviors })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })

  assert.equal(result.status, 'succeeded', 'E2E-FIX-4：声明定额后 22 节点宽树不再饿死')
  const entries = journal.snapshot()
  const opened = entriesOf(entries, JOURNAL_EVENT.PLAN_OPENED)
  const closed = entriesOf(entries, JOURNAL_EVENT.PLAN_CLOSED)
  assert.equal(opened.length, 6, '恰 6 条 plan/opened（2 个 L1 + 4 个 L2；/p2/c2 不再饿死）')
  assert.equal(closed.length, 6, '恰 6 条 plan/closed')
  assert.equal(entriesOf(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.statusDetail === 'degraded').length, 0, '零降级')
  // 定额断言：L1 划拨 = 声明子树 10；L2 分支划拨 = 声明 3。
  for (const e of opened) {
    const expected = e.payload.path === '/p1' || e.payload.path === '/p2' ? 10 : 3
    assert.equal(e.payload.scopeSnapshot.budgetAllotted.maxNodes, expected, `${e.payload.path} 划拨 = 声明${expected === 10 ? '子树' : ''}节点数`)
  }
  // 子树用量断言：/p1 = own(4) + c1(3) + c2(3) = 10；/p2 同形 = 10（旧口径 end 不执行 own=3，c2 修复后 end 也计入）。
  assert.equal(spentOfClosed(entries, '/p1').maxNodes, 10, '/p1 spent = own(4)+c1(3)+c2(3)')
  assert.equal(spentOfClosed(entries, '/p2').maxNodes, 10, '/p2 spent = own(4)+c1(3)+c2(3)（c2 修复后 end 也执行）')
  assert.equal(spentOfClosed(entries, '/p1/c1').maxNodes, 3)
  assert.equal(spentOfClosed(entries, '/p1/c2').maxNodes, 3)
  assert.equal(spentOfClosed(entries, '/p2/c1').maxNodes, 3)
  assert.equal(spentOfClosed(entries, '/p2/c2').maxNodes, 3, '/p2/c2 已开：子树 3 计入')
  assert.equal(entriesOf(entries, JOURNAL_EVENT.PLAN_CLOSED, (e) => e.payload.path === '/p2')[0]
    .payload.status, 'succeeded', '/p2 收口 succeeded')
  assertLedgerClean(entries, 'S8')
})
