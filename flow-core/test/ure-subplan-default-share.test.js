/**
 * URE/P1 · E2E-FIX-5（用户 2026-12-15 20:53 裁决「一并修」）：子计划缺省墙钟份额饿死。
 *
 * 缺陷：schema.js `normalizeSubplanShare` 未声明 share → 1 / siblings；而 docs/18 §4 冻结公式要求
 * Σ(兄弟 share × parent.available) ≤ parent.available − reserve_floor（reserve_floor 缺省 20% =
 * scope.js `DEFAULT_RESERVE_RATIO`）。N ≥ 2 时缺省合计 = 100% > 80%：5 个父节点同时开子计划，
 * 第 5 个 granted = 0 被拒（E_SCOPE_EXHAUSTED）；4 个时第 4 个只剩 5%（真机 e2e-11-wide32 /
 * e2e-10-wide 失败根因）。修复：缺省 = (1 − DEFAULT_RESERVE_RATIO) / siblings（siblings ≥ 2；
 * siblings ≤ 1 独子仍取 1）；显式 share 行为不变；siblingCount 分母口径不变（同层声明 config.subplan
 * 的 session 节点数）。schema.js 新增 `import { DEFAULT_RESERVE_RATIO } from './scope.js'`
 * （scope.js 只 import errors.js，无循环依赖——architecture 红线照过）。
 *
 * 用例映射（Lead 续做指令 §5 W1–W6）：
 *   [W1] 纯函数：N=1 → 1（defaulted）；N=2 → 0.4；N=5 → 0.16；N=3 ≈ 0.8/3（容差）；
 *        显式 share 不走缺省；Σ(N × 缺省) ≈ 1 − reserveRatio（对齐 docs/18 §4）。
 *   [W2] 编译：5 个并行父节点、都不声明 share → 编译产物 5 个 subplan 的 share 均为 0.16；
 *        flowHash 稳定（同输入两次编译 deepEqual + hashFlow 相等）。
 *   [W3] 引擎离线：复现饿死形状——5 个父节点并行、各带子计划（27 节点 ≤ 64〔2026-12-15 D-07 起缺省；原 32〕）、都不声明 share
 *        → 5 个 plan/opened 全部落账、run 成功、每份墙钟划拨 > 0。
 *   [W4] 4 个兄弟（e2e-10 形状镜像）不声明 share → 四份墙钟划拨都 > 0 且逐条 ≤ 该次 available − reserve
 *        （原「Σ 划拨 ≤ 首帧 headroom」静态约束已按 E2E-FIX-6 · B 活账口径退役——Lead 裁定 2026-12-15；
 *        活账数值口径正例见 ure-subplan-default-share-live.test.js [V1]–[V7]）。
 *   [W5] 对照：显式 share 0.5/0.5 仍为 0.5/0.5（defaulted:false，缺省改动零影响）。
 *   [W6] 回归：单个父节点（N ≤ 1）缺省仍为 1；语义与「显式 share:1」一致——编译产物仅多内部标记
 *        shareDefaulted:true（Lead 裁定 2026-12-15 选 A：标记进 flowHash、是引擎活账开关，不可撤；
 *        去标记后两产物逐字一致，hash 因标记而不同）。
 *
 * 账本字段口径（以源码为准，scope.js `allot` 返回的 snapshot：engine.js plan/opened 载荷
 * `scopeSnapshot`）：墙钟划拨 = `plan/opened.payload.scopeSnapshot.budgetAllotted.maxWallClockMs`；
 * 可用 / 预留 = 同级 `budgetAvailable` / `reserveFloor`（注意：`budgetAllotted` 在 scopeSnapshot
 * 之下，不在载荷顶层——Lead 指令里自注的顶层猜测作废）。
 */
import test from 'node:test'
import assert from 'node:assert/strict'

import { FlowEngine, validateFlowDefinition } from '../index.js'
import { normalizeSubplanShare } from '../src/schema.js'
import { DEFAULT_RESERVE_RATIO } from '../src/scope.js'
import { hashFlow, createMemoryJournal, validateLedgerPathOrder, JOURNAL_EVENT } from '../src/journal.js'
import { FakeSessionExecutor } from '../src/executors.js'
import { VirtualClock } from '../src/clock.js'
import { flowDef, sessionNode } from './m1-helpers.mjs'

const APPROX = 1e-12

function assertApprox(actual, expected, label) {
  assert.ok(Math.abs(actual - expected) < APPROX, `${label}：${actual} ≉ ${expected}`)
}

function assertLedgerClean(entries, label) {
  const ledger = validateLedgerPathOrder(entries)
  assert.equal(ledger.ok, true, `${label}：path 序校验须通过：${JSON.stringify(ledger.violations)}`)
}

/** 双叶四节点子计划（可选显式 share）：start → k1 ‖ k2 → end。 */
function twinLeafSubplan({ share } = {}) {
  return {
    mode: 'declared',
    ...(share !== undefined ? { share } : {}),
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

/** 宽树：根层 start → p1..pN → end，每个父节点带一个不声明 share 的双叶子计划。 */
function wideTree(n, { id = 'ure-fix5-wide' } = {}) {
  const parents = Array.from({ length: n }, (_, i) => sessionNode(`p${i + 1}`, { config: { subplan: twinLeafSubplan() } }))
  return flowDef({
    id,
    nodes: [{ id: 'start', type: 'start', title: 'start' }, ...parents, { id: 'end', type: 'end', title: 'end' }],
    edges: [
      ...parents.map((p) => ({ from: 'start', to: p.id })),
      ...parents.map((p) => ({ from: p.id, to: 'end' })),
    ],
  })
}

async function runOffline(def, { runId }) {
  const compiled = validateFlowDefinition(def, { engineFace: 'dag' })
  const journal = createMemoryJournal({ runId, recordVersion: 2 })
  const exec = new FakeSessionExecutor({})
  const engine = new FlowEngine({ executors: { default: exec, session: exec }, clock: new VirtualClock(0, 10) })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  return { result, entries: journal.snapshot() }
}

// ---------------------------------------------------------------------------
// [W1] 纯函数（normalizeSubplanShare）
// ---------------------------------------------------------------------------

test('[W1] 缺省 share = (1 − DEFAULT_RESERVE_RATIO) / N（N ≥ 2）；N ≤ 1 独子仍 1；显式不走缺省', () => {
  assert.deepEqual(normalizeSubplanShare(undefined, 1), { share: 1, defaulted: true }, 'N=1 独子 → 1')
  assertApprox(normalizeSubplanShare(undefined, 2).share, 0.4, 'N=2 → 0.4')
  assert.equal(normalizeSubplanShare(undefined, 2).defaulted, true)
  assertApprox(normalizeSubplanShare(undefined, 5).share, 0.16, 'N=5 → 0.16')
  assertApprox(normalizeSubplanShare(undefined, 3).share, 0.8 / 3, 'N=3 ≈ 0.8/3（容差）')
  // Σ 缺省 ≤ 可取额度比例：N × 缺省 ≈ 1 − reserveRatio（docs/18 §4 冻结公式对齐——修复动机本体）。
  for (const n of [2, 3, 4, 5, 7]) {
    assert.ok(
      Math.abs(n * normalizeSubplanShare(undefined, n).share - (1 - DEFAULT_RESERVE_RATIO)) < 1e-9,
      `N=${n}：Σ 缺省 ≈ 1 − reserveRatio = ${1 - DEFAULT_RESERVE_RATIO}`,
    )
  }
  // 缺省来源 = 根作用域同一常量（不另造第二个常量）。
  assert.equal(DEFAULT_RESERVE_RATIO, 0.2, 'reserveRatio 常量本身锁定（scope.js 根作用域缺省）')
  // 显式 share 不走缺省（含取值域谓词不变）。
  assert.deepEqual(normalizeSubplanShare(0.5, 2), { share: 0.5, defaulted: false })
  assert.deepEqual(normalizeSubplanShare(0.25, 5), { share: 0.25, defaulted: false })
  for (const bad of [0, -1, 1.5, NaN, Infinity, 'half', null]) {
    assert.throws(() => normalizeSubplanShare(bad, 2), (err) => err.code === 'E_SUBPLAN_INVALID', `显式 ${JSON.stringify(bad)} 仍 fail-closed`)
  }
})

// ---------------------------------------------------------------------------
// [W2] 编译期物化 + flowHash 稳定
// ---------------------------------------------------------------------------

test('[W2] 5 个并行父节点不声明 share → 编译产物 share 均为 0.16；同输入两次编译 deepEqual + hash 相等', () => {
  const def = wideTree(5, { id: 'ure-fix5-w2' })
  const first = validateFlowDefinition(def, { engineFace: 'dag' })
  const second = validateFlowDefinition(def, { engineFace: 'dag' })
  const shares = ['p1', 'p2', 'p3', 'p4', 'p5'].map((id) => first.flow.nodes.find((n) => n.id === id).config.subplan.share)
  for (const share of shares) assertApprox(share, 0.16, '编译期缺省物化 = (1−0.2)/5')
  assert.deepEqual(first.flow, second.flow, '同输入两次编译产物 deepEqual（缺省物化确定 → flowHash 稳定）')
  assert.equal(hashFlow(first.flow), hashFlow(second.flow))
})

// ---------------------------------------------------------------------------
// [W3] 引擎离线：5 父宽树（27 节点 ≤ 64〔2026-12-15 D-07 起缺省；原 32〕）饿死形状复现 → 5 个 plan/opened 全落账、run 成功
// ---------------------------------------------------------------------------

test('[W3] 5 个并行父节点（各带子计划、都不声明 share）：不再因份额被拒——5 个 plan/opened 全落账、run succeeded、每份墙钟划拨 > 0', { timeout: 60_000 }, async () => {
  const def = wideTree(5, { id: 'ure-fix5-w3' })
  const { result, entries } = await runOffline(def, { runId: 'r-w3' })
  assert.equal(result.status, 'succeeded', '修复前第 5 个父节点墙钟 granted = 0 → E_SCOPE_EXHAUSTED（真机 e2e-11 形状）')
  const opened = entries.filter((entry) => entry.event === JOURNAL_EVENT.PLAN_OPENED)
  assert.equal(opened.length, 5, '5 个子计划全部开得出（p1..p5）')
  for (const entry of opened) {
    assertApprox(entry.payload.share, 0.16, `${entry.payload.path} 缺省 share = 0.16 入账`)
    assert.ok(
      entry.payload.scopeSnapshot.budgetAllotted.maxWallClockMs > 0,
      `${entry.payload.path} 墙钟划拨 > 0（收到 ${entry.payload.scopeSnapshot.budgetAllotted.maxWallClockMs}）`,
    )
    assert.equal(entry.payload.scopeSnapshot.budgetAllotted.maxNodes, 4, 'maxNodes 划拨 = 声明节点数（E2E-FIX-4 定额口径，与本修复正交）')
  }
  for (const p of ['p1', 'p2', 'p3', 'p4', 'p5']) {
    assert.equal(result.nodes[p].status, 'succeeded', `${p} 节点成功`)
  }
  assertLedgerClean(entries, 'W3')
})

// ---------------------------------------------------------------------------
// [W4] e2e-10 形状镜像：4 兄弟不声明 share → 四份墙钟划拨都 > 0
// ---------------------------------------------------------------------------

test('[W4] 4 个兄弟（e2e-10 形状）不声明 share → share 0.2、四份墙钟划拨都 > 0 且逐条 ≤ 该次 available − reserve（原 Σ ≤ 首帧 headroom 约束已退役）', { timeout: 60_000 }, async () => {
  const def = wideTree(4, { id: 'ure-fix5-w4' })
  const { result, entries } = await runOffline(def, { runId: 'r-w4' })
  assert.equal(result.status, 'succeeded', '修复前第 4 个父节点墙钟只剩 5% 余量可挤（0.2+0.2+0.2+0.2=0.8→0.8 恰满，1/4 旧缺省 Σ=1.0 溢出）')
  const opened = entries.filter((entry) => entry.event === JOURNAL_EVENT.PLAN_OPENED)
  assert.equal(opened.length, 4, '4 个子计划全部开得出')
  for (const entry of opened) {
    const snap = entry.payload.scopeSnapshot
    assertApprox(entry.payload.share, 0.2, `${entry.payload.path} 缺省 share = (1−0.2)/4`)
    assert.ok(snap.budgetAllotted.maxWallClockMs > 0, `${entry.payload.path} 墙钟划拨 > 0（收到 ${snap.budgetAllotted.maxWallClockMs}）`)
    assert.ok(
      snap.budgetAllotted.maxWallClockMs <= snap.budgetAvailable.maxWallClockMs - snap.reserveFloor.maxWallClockMs,
      `${entry.payload.path} 划拨 ≤ available − reserve（allot 不变量）`,
    )
  }
  // 逐条不变量（Lead 裁定 2026-12-15）：原「Σ 全部开过的划拨 ≤ 首帧 headroom」静态约束已按 E2E-FIX-6 · B
  // 退役——活账口径下已收口兄弟释放的头寸会被再分配给后开者（这正是修复目标；docs/18 §4 Σ 约束随
  // FIX-6 B 失效）。活账数值口径的正例与 mutation 杀手见 ure-subplan-default-share-live.test.js [V1]–[V7]。
  assertLedgerClean(entries, 'W4')
})

// ---------------------------------------------------------------------------
// [W5] 对照：显式 share 不受缺省改动影响
// ---------------------------------------------------------------------------

test('[W5] 显式 share 0.5/0.5 仍为 0.5/0.5（defaulted 语义与物化值都不变）', () => {
  const parents = ['a', 'b'].map((id) => sessionNode(id, { config: { subplan: twinLeafSubplan({ share: 0.5 }) } }))
  const def = flowDef({
    id: 'ure-fix5-w5',
    nodes: [{ id: 'start', type: 'start', title: 'start' }, ...parents, { id: 'end', type: 'end', title: 'end' }],
    edges: [
      { from: 'start', to: 'a' },
      { from: 'start', to: 'b' },
      { from: 'a', to: 'end' },
      { from: 'b', to: 'end' },
    ],
  })
  const { flow } = validateFlowDefinition(def, { engineFace: 'dag' })
  const shares = ['a', 'b'].map((id) => flow.nodes.find((n) => n.id === id).config.subplan.share)
  assert.deepEqual(shares, [0.5, 0.5], '显式 0.5/0.5 原样物化（缺省公式只作用于未声明者）')
  assert.deepEqual(normalizeSubplanShare(0.5, 2), { share: 0.5, defaulted: false })
})

// ---------------------------------------------------------------------------
// [W6] 回归：独子（N ≤ 1）缺省仍 1，编译产物与「显式 share:1」逐字一致
// ---------------------------------------------------------------------------

test('[W6] 单个父节点缺省 share = 1；语义与显式 share:1 一致，编译产物仅多内部标记 shareDefaulted:true（hash 因标记而不同）', () => {
  const mk = (share) => flowDef({
    id: 'ure-fix5-w6',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('only', { config: { subplan: twinLeafSubplan({ share }) } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'only' },
      { from: 'only', to: 'end' },
    ],
  })
  const defaulted = validateFlowDefinition(mk(undefined), { engineFace: 'dag' })
  const explicit = validateFlowDefinition(mk(1), { engineFace: 'dag' })
  assert.equal(defaulted.flow.nodes.find((n) => n.id === 'only').config.subplan.share, 1, '独子缺省 = 1（无兄弟竞争）')
  // Lead 裁定（2026-12-15，选 A）：shareDefaulted:true 是 B1 必需的内部物化标记（进 flowHash、
  // 引擎活账份额开关——E2E-FIX-6 · B），不可撤。故「逐字一致」收窄为「语义一致 + 仅多内部标记」：
  // 缺省侧带 shareDefaulted、显式侧无该键；去掉该键后两产物逐字全等；hash 因标记存在而不同。
  const defaultedSubplan = defaulted.flow.nodes.find((n) => n.id === 'only').config.subplan
  const explicitSubplan = explicit.flow.nodes.find((n) => n.id === 'only').config.subplan
  assert.equal(defaultedSubplan.shareDefaulted, true, '缺省侧带内部标记 shareDefaulted:true')
  assert.equal('shareDefaulted' in explicitSubplan, false, '显式 share:1 侧无 shareDefaulted 键')
  const markerStripped = structuredClone(defaulted.flow)
  const markerStrippedSubplan = markerStripped.nodes.find((n) => n.id === 'only').config.subplan
  delete markerStrippedSubplan.shareDefaulted
  assert.deepEqual(markerStripped, explicit.flow, '去掉内部标记后 ≡ 显式 share:1（规范化产物逐字一致）')
  assert.notEqual(
    hashFlow(defaulted.flow), hashFlow(explicit.flow),
    'hash 因内部标记 shareDefaulted 而不同（标记进 flowHash——含旧 defaulted 子计划的挂起 run 升级后 resume 拒 E_JOURNAL_FLOW_MISMATCH，fail-closed）',
  )
  assert.deepEqual(normalizeSubplanShare(undefined, 1), { share: 1, defaulted: true })
  // siblingCount 分母口径不变：非整数 / ≤1 一律按独子（不区分拓扑并行）。
  assert.deepEqual(normalizeSubplanShare(undefined, 0), { share: 1, defaulted: true })
  assert.deepEqual(normalizeSubplanShare(undefined, 1.5), { share: 1, defaulted: true })
})
