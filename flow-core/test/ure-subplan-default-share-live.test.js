/**
 * E2E-FIX-6 · B（2026-12-15，复核 P1-2）：子计划缺省墙钟份额改「剩余头寸均分」活账。
 *
 * 旧公式双重计入：granted = min(⌊P×share⌋, headroom − A)——P 已扣「父已耗墙钟」、
 * headroom − A 再扣「运行中兄弟的全额划拨」（覆盖同一时段），多兄弟时后开者被挤到 ≤ 0
 * （P1-2 饿死形状：根已耗大半、前序兄弟仍在跑时，后开兄弟的可划头寸被算两遍）。
 * 活账口径（仅 maxWallClockMs 且 shareDefaulted 路径）：
 *   A_eff = runningAllottedWallMs（运行中兄弟「尚未用完」的划拨）；
 *   distributable = headroom − A_eff；granted = min(⌊distributable ÷ remainingToOpen⌋, P)。
 * 其余键（含显式 share 的 maxWallClockMs）与未传 defaultedShare 的调用逐字走旧公式。
 *
 * 用例映射（任务书 §2 [V1]–[V7]）：
 *   [V1] 纯函数：L=600000、reserve 0.2、N=5、父已耗 300000、无运行中兄弟、
 *        remainingToOpen=1 → granted=180000；三入参形状守卫（非法值 E_FLOW_CONFIG）。
 *   [V2] 纯函数：父已耗 80000、两个运行中兄弟共剩 32000（A_eff）、remainingToOpen=3
 *        → granted=156000（L=725000：P=645000、reserve=145000、headroom=500000、
 *        distributable=468000、⌊468000/3⌋=156000）。
 *   [V3] 不传 defaultedShare（显式 share 与旧调用）：limit / snapshotAllotted /
 *        nextAllotted 与改前逐字相同（显式 0.5、1/3 各锁一组数值；defaultedShare:false ≡ 缺省）。
 *   [V4] distributable ≤ 0（父已耗 90%；及 A_eff 压满 headroom 两形状）→ 仍拒
 *        E_SCOPE_EXHAUSTED，文案带「可均分头寸 / runningAllottedWallMs」。
 *   [V5] 编译产物：未声明 share → config.subplan.shareDefaulted===true（嵌套子计划同样物化）；
 *        显式 share → 无该键；无 subplan 流程产物不含 shareDefaulted。
 *   [V6] 引擎级：5 并行父节点不声明 share（其中两个子计划运行到一半时开第 5 个）→
 *        5 个 plan/opened 全落账、run succeeded、每份 maxWallClockMs > 0 且逐条 ≤ P−reserve；
 *        第 5 份 > P×share（活账 vs 旧公式）且 > headroom − Σ(运行中兄弟全额划拨)（A_eff < A）。
 *   [V7] 引擎级：根已耗约 50%（burn 节点 880000ms）后再开缺省份额兄弟 → 仍 > 0
 *        （P1-2 形状复核）；两份划拨与活账公式逐值一致（remainingToOpen 5→1 的收尾行为）。
 *
 * mutation 契约（tmp/ure-fix6/mut 沙箱，任务书 §4）：
 *   - M-B1：allot 活账不用 runningAllottedWallMs（退回 A）→ [V2]、[V6] 红；
 *   - M-B2：引擎 _defaultShareLiveInputs 恒用兄弟总数 → [V6]、[V7] 红（注：任务书写 [V1] 红，
 *     但 [V1] 是纯函数直传 remainingToOpen=1，scope.js 无兄弟总数入参可「恒用」，引擎侧
 *     mutation 触不到纯函数路径——按引擎侧实现，实测红名单如实回报）；
 *   - M-B3：distributable ≤ 0 的「可均分头寸」拒绝分支删除 → [V4] 红；
 *   - M-B4：引擎不传三入参（defaultedShare 不展开）→ [V6]、[V7] 红。
 *
 * 既有 [W1]–[W6]（ure-subplan-default-share.test.js）：[W4]/[W6] 两处断言已按 Lead 裁定
 * （2026-12-15，E2E-FIX-6 补丁轮）按活账语义更新——W4 的「Σ 划拨 ≤ 首帧 headroom」静态
 * 约束退役（已收口兄弟释放的头寸会被再分配给后开者）；W6 改为「语义一致 + 仅多内部标记
 * shareDefaulted:true」。其余 [W1]/[W2]/[W3]/[W5] 语义不变，本文件不碰。
 */
import test from 'node:test'
import assert from 'node:assert/strict'

import { FlowEngine, validateFlowDefinition } from '../index.js'
import { createRootScope, allot, DEFAULT_RESERVE_RATIO } from '../src/scope.js'
import { createMemoryJournal, validateLedgerPathOrder, JOURNAL_EVENT } from '../src/journal.js'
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

// ---------------------------------------------------------------------------
// 纯函数夹具（与 ure-subplan-declared-quota.test.js 同构；limits 可覆写）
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

function makeParent({ limits, spent = {}, allotted = {} } = {}) {
  const root = createRootScope({ limits: limits ?? UNIT_LIMITS, now: 0 })
  return { ...root, spent: { ...root.spent, ...spent }, allotted: { ...root.allotted, ...allotted } }
}

/** 活账路径三入参打包（默认形状与引擎 _defaultShareLiveInputs 产出一致）。 */
function liveInputs(overrides = {}) {
  // spread 形状：显式传 undefined 也要透传（guard 用例需要 key 存在且值为 undefined）。
  return { defaultedShare: true, remainingToOpen: 1, runningAllottedWallMs: 0, ...overrides }
}

// ---------------------------------------------------------------------------
// [V1] 纯函数：活账均分——独占剩余头寸
// ---------------------------------------------------------------------------

test('[V1] allot 活账：L=600000、父已耗 300000、无运行中兄弟、remainingToOpen=1 → granted=180000', () => {
  const parent = makeParent({
    limits: { ...UNIT_LIMITS, maxWallClockMs: 600_000 },
    spent: { maxWallClockMs: 300_000 },
  })
  // P = 600000 − 300000 = 300000；reserve = ⌊600000×0.2⌋ = 120000；headroom = 180000；
  // A_eff = 0 → distributable = 180000；remainingToOpen = 1 → granted = min(⌊180000/1⌋, 300000) = 180000。
  // 旧公式（share 0.16）：min(⌊300000×0.16⌋=48000, 180000−0) = 48000 ≠ 180000——本用例锁活账口径。
  const { child, parent: parentNext, snapshot } = allot(parent, {
    planId: 'v1',
    now: 0,
    share: 0.16,
    declaredNodes: 4,
    ...liveInputs({ remainingToOpen: 1, runningAllottedWallMs: 0 }),
    timeoutMs: 60_000,
  })
  assert.equal(child.limit.maxWallClockMs, 180_000, 'granted = ⌊distributable/remainingToOpen⌋ = 180000')
  assert.equal(snapshot.budgetAllotted.maxWallClockMs, 180_000)
  assert.equal(snapshot.budgetAvailable.maxWallClockMs, 300_000, 'P = limit − spent = 300000')
  assert.equal(snapshot.reserveFloor.maxWallClockMs, 120_000, 'reserve = ⌊limit×0.2⌋')
  assert.equal(parentNext.allotted.maxWallClockMs, 180_000, 'nextAllotted = 0 + 180000')
  assert.equal(child.limit.maxNodes, 4, 'maxNodes 仍走 declaredNodes 定额（E2E-FIX-4，与本修复正交）')
  assert.equal(child.limit.maxRetriesTotal, 2, 'maxRetriesTotal 仍走旧公式 ⌊16×0.16⌋ = 2')
  // 三入参形状守卫（fail-closed，防 NaN/非整数渗进 limit）。
  for (const bad of [0, -1, 1.5, NaN, Infinity, '3', null, undefined]) {
    assert.throws(
      () => allot(parent, { planId: 'v1-guard', now: 0, share: 0.16, declaredNodes: 4, ...liveInputs({ remainingToOpen: bad }), timeoutMs: 60_000 }),
      (err) => err.code === 'E_FLOW_CONFIG' && /remainingToOpen 必须是正整数/.test(err.message),
      `remainingToOpen=${JSON.stringify(bad)} → E_FLOW_CONFIG`,
    )
  }
  for (const bad of [-5, NaN, Infinity, '3000', null, undefined]) {
    assert.throws(
      () => allot(parent, { planId: 'v1-guard', now: 0, share: 0.16, declaredNodes: 4, ...liveInputs({ runningAllottedWallMs: bad }), timeoutMs: 60_000 }),
      (err) => err.code === 'E_FLOW_CONFIG' && /runningAllottedWallMs 必须是非负有限数/.test(err.message),
      `runningAllottedWallMs=${JSON.stringify(bad)} → E_FLOW_CONFIG`,
    )
  }
  // runningAllottedWallMs = 0 合法（无运行中兄弟）。
  assert.doesNotThrow(() => allot(parent, { planId: 'v1-zero', now: 0, share: 0.16, declaredNodes: 4, ...liveInputs({ remainingToOpen: 1, runningAllottedWallMs: 0 }), timeoutMs: 60_000 }))
})

// ---------------------------------------------------------------------------
// [V2] 纯函数：运行中兄弟只冻结「尚未用完」的划拨（A_eff < A）
// ---------------------------------------------------------------------------

test('[V2] allot 活账：父已耗 80000、运行中兄弟共剩 32000、remainingToOpen=3 → granted=156000', () => {
  // L=725000（任务书数值反推）：P = 645000；reserve = ⌊725000×0.2⌋ = 145000；headroom = 500000；
  // distributable = 500000 − 32000 = 468000；⌊468000/3⌋ = 156000。
  // allotted 40000 = 两个运行中兄弟的原划拨（各 20000、各剩 16000——已用 4000）。
  // M-B1（退回 A=40000）验证：min(⌊(500000−40000)/3⌋, P) = 153333 ≠ 156000 → 本用例必红。
  const parent = makeParent({
    limits: { ...UNIT_LIMITS, maxWallClockMs: 725_000 },
    spent: { maxWallClockMs: 80_000 },
    allotted: { maxWallClockMs: 40_000 },
  })
  const { child, parent: parentNext, snapshot } = allot(parent, {
    planId: 'v2',
    now: 0,
    share: 0.16,
    declaredNodes: 4,
    ...liveInputs({ remainingToOpen: 3, runningAllottedWallMs: 32_000 }),
    timeoutMs: 60_000,
  })
  assert.equal(child.limit.maxWallClockMs, 156_000, 'granted = ⌊(headroom − A_eff)/remainingToOpen⌋ = 156000')
  assert.equal(snapshot.budgetAllotted.maxWallClockMs, 156_000)
  assert.equal(snapshot.budgetAvailable.maxWallClockMs, 645_000, 'P = 725000 − 80000')
  assert.equal(snapshot.reserveFloor.maxWallClockMs, 145_000, 'reserve = ⌊725000×0.2⌋')
  assert.equal(parentNext.allotted.maxWallClockMs, 40_000 + 156_000, 'nextAllotted = 40000 + 156000（Σ 划拨记账照旧）')
  assert.equal(child.limit.maxNodes, 4)
  assert.equal(child.limit.maxRetriesTotal, 2, 'maxRetriesTotal 旧公式 ⌊16×0.16⌋（活账只改墙钟键）')
})

// ---------------------------------------------------------------------------
// [V3] 不传 defaultedShare：显式 share 与旧调用逐字不变
// ---------------------------------------------------------------------------

test('[V3] 不传三入参（显式 share 0.5 与 1/3）：limit/snapshotAllotted/nextAllotted 与改前逐字相同；defaultedShare:false ≡ 缺省', () => {
  const parent = makeParent({
    limits: { ...UNIT_LIMITS, maxWallClockMs: 600_000 },
    spent: { maxWallClockMs: 100_000 },
    allotted: { maxWallClockMs: 50_000 },
  })
  const expectLegacy = (share) => {
    // 墙钟：P=500000、reserve=120000、headroom=380000；byShare=⌊500000×share⌋；
    // headroom−A = 380000−50000 = 330000 → granted = min(byShare, 330000)。
    // maxNodes：P=32、reserve=6、headroom=26、A=0 → granted = min(⌊32×share⌋, 26)。
    // maxRetriesTotal：P=16、reserve=3、headroom=13、A=0 → granted = min(⌊16×share⌋, 13)。
    const wall = Math.min(Math.floor(500_000 * share), 330_000)
    const nodes = Math.min(Math.floor(32 * share), 26)
    const retries = Math.min(Math.floor(16 * share), 13)
    return { wall, nodes, retries, nextWall: 50_000 + wall }
  }
  for (const share of [0.5, 1 / 3]) {
    const expected = expectLegacy(share)
    const { child, parent: parentNext, snapshot } = allot(parent, {
      planId: share === 0.5 ? 'v3-half' : 'v3-third',
      now: 0,
      share,
      timeoutMs: 60_000,
    })
    assert.equal(child.limit.maxWallClockMs, expected.wall, `share=${share} 墙钟旧公式逐字不变（${expected.wall}）`)
    assert.equal(child.limit.maxNodes, expected.nodes, `share=${share} maxNodes 旧公式`)
    assert.equal(child.limit.maxRetriesTotal, expected.retries, `share=${share} maxRetriesTotal 旧公式`)
    assert.equal(snapshot.budgetAllotted.maxWallClockMs, expected.wall)
    assert.equal(parentNext.allotted.maxWallClockMs, expected.nextWall, `share=${share} nextAllotted 旧公式`)
  }
  // 锁显式数值（任务书「各锁一组数值」）：0.5 → 250000/16/8；1/3 → 166666/10/5。
  const half = expectLegacy(0.5)
  assert.deepEqual(half, { wall: 250_000, nodes: 16, retries: 8, nextWall: 300_000 })
  const third = expectLegacy(1 / 3)
  assert.deepEqual(third, { wall: 166_666, nodes: 10, retries: 5, nextWall: 216_666 })
  // defaultedShare: false 显式传入 ≡ 缺省（三入参守卫只在 === true 时启用）。
  const explicitFalse = allot(parent, { planId: 'v3-false', now: 0, share: 0.5, defaultedShare: false, timeoutMs: 60_000 })
  assert.equal(explicitFalse.child.limit.maxWallClockMs, 250_000, 'defaultedShare:false 走旧公式')
})

// ---------------------------------------------------------------------------
// [V4] distributable ≤ 0 → 仍拒 E_SCOPE_EXHAUSTED（文案带活账诊断字段）
// ---------------------------------------------------------------------------

test('[V4] 活账可均分头寸 ≤ 0（父已耗 90% / 运行中兄弟压满 headroom）→ 仍拒 E_SCOPE_EXHAUSTED', () => {
  // 形状 A：L=600000、父已耗 540000（90%）→ P=60000、headroom=60000−120000=−60000 ≤ 0。
  const burned = makeParent({
    limits: { ...UNIT_LIMITS, maxWallClockMs: 600_000 },
    spent: { maxWallClockMs: 540_000 },
  })
  assert.throws(
    () => allot(burned, {
      planId: 'v4-a', now: 0, share: 0.16, declaredNodes: 4,
      ...liveInputs({ remainingToOpen: 1, runningAllottedWallMs: 0 }), timeoutMs: 60_000,
    }),
    (err) =>
      err.code === 'E_SCOPE_EXHAUSTED'
      && /可均分头寸 -60000 ≤ 0/.test(err.message)
      && /runningAllottedWallMs=0/.test(err.message)
      && /P=60000/.test(err.message),
    '父已耗 90%：headroom 为负 → 活账拒绝（fail-closed 不放宽）',
  )
  // 形状 B：headroom=480000 但运行中兄弟未用完划拨 490000 ≥ headroom → distributable=−10000 ≤ 0。
  const squeezed = makeParent({
    limits: { ...UNIT_LIMITS, maxWallClockMs: 600_000 },
    spent: { maxWallClockMs: 0 },
    allotted: { maxWallClockMs: 490_000 },
  })
  assert.throws(
    () => allot(squeezed, {
      planId: 'v4-b', now: 0, share: 0.16, declaredNodes: 4,
      ...liveInputs({ remainingToOpen: 2, runningAllottedWallMs: 490_000 }), timeoutMs: 60_000,
    }),
    (err) =>
      err.code === 'E_SCOPE_EXHAUSTED'
      && /可均分头寸 -10000 ≤ 0/.test(err.message)
      && /runningAllottedWallMs=490000/.test(err.message),
    '运行中兄弟未用完划拨压满 headroom → 活账拒绝',
  )
})

// ---------------------------------------------------------------------------
// [V5] 编译产物：shareDefaulted 物化（缺省者带键；显式者无键；无 subplan 不受扰）
// ---------------------------------------------------------------------------

test('[V5] 编译产物：未声明 share → shareDefaulted===true（嵌套同样物化）；显式 share → 无该键；无 subplan 流程产物不含 shareDefaulted', () => {
  const defaulted = flowDef({
    id: 'ure-fix6-v5-defaulted',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('a', { config: { subplan: twinSubplan() } }),
      sessionNode('b', { config: { subplan: twinSubplan() } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'a' }, { from: 'start', to: 'b' },
      { from: 'a', to: 'end' }, { from: 'b', to: 'end' },
    ],
  })
  const compiledDefaulted = validateFlowDefinition(defaulted, { engineFace: 'dag' })
  for (const id of ['a', 'b']) {
    const subplan = compiledDefaulted.flow.nodes.find((n) => n.id === id).config.subplan
    assert.equal(subplan.shareDefaulted, true, `${id} 未声明 share → shareDefaulted 物化（活账路径开关）`)
    assertApprox(subplan.share, 0.4, `${id} 缺省 share = (1−0.2)/2`)
  }
  // 显式 share：无 shareDefaulted 键（永不走活账路径）。
  const explicit = flowDef({
    id: 'ure-fix6-v5-explicit',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('a', { config: { subplan: twinSubplan({ share: 0.5 }) } }),
      sessionNode('b', { config: { subplan: twinSubplan({ share: 0.5 }) } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'a' }, { from: 'start', to: 'b' },
      { from: 'a', to: 'end' }, { from: 'b', to: 'end' },
    ],
  })
  const compiledExplicit = validateFlowDefinition(explicit, { engineFace: 'dag' })
  for (const id of ['a', 'b']) {
    const subplan = compiledExplicit.flow.nodes.find((n) => n.id === id).config.subplan
    assert.equal(subplan.shareDefaulted, undefined, `${id} 显式 share → 无 shareDefaulted 键`)
    assert.equal(subplan.share, 0.5)
  }
  // 嵌套子计划：内层同样物化（编译递归归一）。
  const nested = flowDef({
    id: 'ure-fix6-v5-nested',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('outer', { config: { subplan: {
        mode: 'declared',
        nodes: [
          { id: 'start', type: 'start', title: 'start' },
          sessionNode('inner', { config: { subplan: twinSubplan() } }),
          { id: 'end', type: 'end', title: 'end' },
        ],
        edges: [
          { from: 'start', to: 'inner' },
          { from: 'inner', to: 'end' },
        ],
      } } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'outer' },
      { from: 'outer', to: 'end' },
    ],
  })
  const compiledNested = validateFlowDefinition(nested, { engineFace: 'dag' })
  const outer = compiledNested.flow.nodes.find((n) => n.id === 'outer').config.subplan
  assert.equal(outer.shareDefaulted, true, '外层未声明 share → 物化')
  const inner = outer.nodes.find((n) => n.id === 'inner').config.subplan
  assert.equal(inner.shareDefaulted, true, '内层嵌套子计划未声明 share → 同样物化（独子 share 1）')
  assert.equal(inner.share, 1)
  // 无 subplan 的流程：产物 JSON 不含 shareDefaulted（B.1 对非 subplan 产物零扰动）。
  const plain = flowDef({
    id: 'ure-fix6-v5-plain',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('solo'),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'solo' },
      { from: 'solo', to: 'end' },
    ],
  })
  const compiledPlain = validateFlowDefinition(plain, { engineFace: 'dag' })
  assert.equal(JSON.stringify(compiledPlain.flow).includes('shareDefaulted'), false, '无 subplan 产物不含 shareDefaulted')
})

// ---------------------------------------------------------------------------
// 引擎级（Fake + VirtualClock：虚拟墙钟瞬时跳，交错确定性可复现）
// ---------------------------------------------------------------------------

/** 双叶四节点子计划（可选显式 share）：start → k1 ‖ k2 → end。 */
function twinSubplan({ share } = {}) {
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
      { from: 'start', to: 'k1' }, { from: 'start', to: 'k2' },
      { from: 'k1', to: 'end' }, { from: 'k2', to: 'end' },
    ],
  }
}

/** 串行子计划（帧存活期更长，便于制造「运行到一半」）：start → w1 → w2 → … → end。 */
function serialSubplan({ prefix, workers = 2 }) {
  const wIds = Array.from({ length: workers }, (_, i) => `${prefix}-w${i + 1}`)
  return {
    mode: 'declared',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      ...wIds.map((id) => sessionNode(id)),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: wIds[0] },
      ...wIds.slice(1).map((id, i) => ({ from: wIds[i], to: id })),
      { from: wIds[wIds.length - 1], to: 'end' },
    ],
  }
}

async function runOffline(def, { runId, behaviors = {} }) {
  const compiled = validateFlowDefinition(def, { engineFace: 'dag' })
  const clock = new VirtualClock(0, { stepMs: 10 })
  // journal 的 ts 也必须走同一虚拟时钟（与 m1-helpers.runFlowHarness 同口径）：
  // 否则 run/created.ts 用 journal 缺省时钟（真实 epoch）→ wallMs = max(0, now−runStart) 恒 0，根 spent 不含 burn。
  const journal = createMemoryJournal({ runId, recordVersion: 2, now: () => clock.now() })
  // clock 必须同时喂引擎与 Fake 执行器：delayMs 走虚拟墙钟（瞬时跳），否则真实 20s 等待且根 spent 不含 burn。
  const exec = new FakeSessionExecutor({ behaviors, clock })
  const engine = new FlowEngine({ executors: { default: exec, session: exec }, clock })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  return { result, entries: journal.snapshot() }
}

/** plan/opened（或 plan/closed）载荷 → 父节点 id（path 末段）。 */
function parentOf(entry) {
  return String(entry.payload.path).split('/').filter(Boolean).pop()
}

function grantOf(entry) {
  return entry.payload.scopeSnapshot.budgetAllotted.maxWallClockMs
}

function headroomOf(entry) {
  const snap = entry.payload.scopeSnapshot
  return snap.budgetAvailable.maxWallClockMs - snap.reserveFloor.maxWallClockMs
}

// ---------------------------------------------------------------------------
// [V6] 5 并行父节点（两个子计划运行到一半时开第 5 个）→ 全部落账、活账划拨全 > 0
// ---------------------------------------------------------------------------

test('[V6] 4 父节点不声明 share、p3 运行到一半时开末位 p4：4 个 plan/opened、run succeeded、每份 > 0 且逐条 ≤ P−reserve；末位 p4 划拨 > P×share 且 > headroom − Σ(运行中兄弟全额划拨)', { timeout: 60_000 }, async () => {
  // 根层 6 + 子计划 6+4+5+4 = 19 ≤ 64（2026-12-15 D-07 起缺省 maxNodes=64；原 32）：p1 4 workers（w1 烧 60000 虚拟墙）、p2 2、p3 3（w1 烧 5000）、p4 2。
  // 触发结构：start → p1‖p2；p2 → p3（触发者短，先收口）；p1 → p4（触发者长，后收口）→ p4 是**末位**开计划者。
  // p2 收口 → p3 开计划（r=2）；p1 收口 → p4 开计划（r=1、收尾拿剩余头寸）——此刻 p3 帧（5 节点、
  // w1 已烧 5000）仍开着 =「子计划运行到一半」现场。末位 r=1 下 killer2 ⟺ A_eff < A ⟺ 运行中兄弟已耗 > 0：
  // g4 = ⌊H4 − A_eff⌋（A_eff = p3 全额划拨 − 已烧 5000）同时越过两个旧公式上界：
  // ⌊P×share⌋（杀 M-B4：不传三入参走旧公式）与 H4 − A（杀 M-B1：A_eff 退回全额 A）。
  const parents = ['p1', 'p2', 'p3', 'p4']
  const workersOf = { p1: 4, p2: 2, p3: 3, p4: 2 }
  const def = flowDef({
    id: 'ure-fix6-v6',
    budgets: { maxWallClockMs: 600_000 },
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      ...parents.map((id) => sessionNode(id, {
        config: { subplan: serialSubplan({ prefix: id, workers: workersOf[id] }) },
      })),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'p1' },
      { from: 'start', to: 'p2' },
      { from: 'p2', to: 'p3' },
      { from: 'p1', to: 'p4' },
      ...parents.map((p) => ({ from: p, to: 'end' })),
    ],
  })
  const { result, entries } = await runOffline(def, {
    runId: 'r-v6',
    behaviors: {
      'p1-w1': { kind: 'ok', output: {}, delayMs: 60_000 },
      'p3-w1': { kind: 'ok', output: {}, delayMs: 5_000 },
    },
  })
  assert.equal(result.status, 'succeeded', '活账下 4 个父节点全部开得出子计划（P1-2 饿死形状消除）')
  for (const p of parents) assert.equal(result.nodes[p].status, 'succeeded', `${p} 节点成功`)
  const opened = entries.filter((entry) => entry.event === JOURNAL_EVENT.PLAN_OPENED)
  assert.equal(opened.length, 4, '4 个 plan/opened 全部落账')
  // 逐条不变量（任务书「每 budgetAllotted.maxWallClockMs > 0 且 ≤ P−reserve」——按每次 open 的
  // 同帧快照口径）：grant ≤ headroom 恒真（⌊(H−A_eff)/r⌋ ≤ H ≤ P−reserve）。
  for (const entry of opened) {
    const g = grantOf(entry)
    assert.ok(g > 0, `${entry.payload.path} 划拨 > 0（收到 ${g}）`)
    assert.ok(
      g <= headroomOf(entry),
      `${entry.payload.path} 划拨 ${g} ≤ P−reserve = ${headroomOf(entry)}（allot 不变量）`,
    )
    assertApprox(entry.payload.share, 0.2, `${entry.payload.path} 缺省 share = 0.2 入账（(1−0.2)/4）`)
    assert.equal(entry.payload.scopeSnapshot.budgetAllotted.maxNodes, workersOf[parentOf(entry)] + 2, 'maxNodes = 声明节点数（定额口径不变）')
  }
  // 末位 p4 的活账判定（两个 mutation 杀手）：
  const p4Open = opened.find((entry) => parentOf(entry) === 'p4')
  const g4 = grantOf(p4Open)
  const P4 = p4Open.payload.scopeSnapshot.budgetAvailable.maxWallClockMs
  const share4 = p4Open.payload.share
  assert.ok(
    g4 > P4 * share4,
    `p4 活账划拨 ${g4} > 旧公式上界 ⌊P×share⌋ ≤ ${P4 * share4}（杀 M-B4：不传三入参 → 旧公式）`,
  )
  // 运行中兄弟 = p4 开计划**之前**已开（opened.seq < p4Open.seq）、且收口晚于 p4 开计划或未收口的帧。
  const closed = entries.filter((entry) => entry.event === JOURNAL_EVENT.PLAN_CLOSED)
  const running = opened
    .filter((entry) => entry.seq < p4Open.seq)
    .map(parentOf)
    .filter((id) => !closed.some((c) => parentOf(c) === id && c.seq < p4Open.seq))
  const A4 = opened
    .filter((entry) => running.includes(parentOf(entry)))
    .reduce((sum, entry) => sum + grantOf(entry), 0)
  assert.ok(
    running.length >= 1,
    `p4 开计划时至少一个兄弟子计划运行中（实测 ${JSON.stringify(running)}——「运行到一半」现场）`,
  )
  assert.ok(
    g4 > headroomOf(p4Open) - A4,
    `p4 活账划拨 ${g4} > headroom − Σ(运行中兄弟全额划拨) = ${headroomOf(p4Open) - A4}（杀 M-B1：A_eff 只冻结未用完部分，运行中兄弟 ${JSON.stringify(running)} 已烧墙钟使 A_eff < A）`,
  )
  // 杀 M-B3（runningAllottedWallMs 恒 0 → A_eff = 0）：运行中兄弟 p3 已烧 > 0 墙钟，
  // 末位 g4 = min(⌊(H4 − A_eff)/1⌋, P4) = H4 − A_eff 必须严格小于无 A_eff 时的 ⌊H4⌋。
  assert.ok(
    g4 < headroomOf(p4Open),
    `p4 活账划拨 ${g4} < ⌊H4⌋ = ${headroomOf(p4Open)}（运行中兄弟已烧墙钟使 A_eff > 0）`,
  )
  assertLedgerClean(entries, 'V6')
})

// ---------------------------------------------------------------------------
// [V7] 根已耗约 50% 后再开缺省份额的兄弟 → 仍 > 0（P1-2 形状复核）
// ---------------------------------------------------------------------------

test('[V7] 根已耗约 50%（burn 880000ms）后开缺省份额兄弟：两份划拨仍 > 0，且与活账公式逐值一致（remainingToOpen 2→1）', { timeout: 60_000 }, async () => {
  // 串行链 start → burn1(450000) → burn2(430000) → p1 → p2 → end（N=2、缺省 share 0.4、根墙钟 1.8M）：
  // 单节点 config.timeoutMs 当时受 HB-7 硬帽 600_000 约束 → 880000 拆两个 burn 节点（450000+430000，
  // 各带 timeoutMs 460000/440000）；D-07（2026-12-15）硬帽 600_000→1_200_000 后单节点 880000 本可行，
  // 本用例拆分结构原样保留（拆后各值仍在新帽内、行为不变）。虚拟墙钟下 burn 瞬时入 spent。
  // p1 开计划时无已开帧 → remainingToOpen=2、A_eff=0 → g1 = min(⌊H1/2⌋, P1)；
  // p1 收口释放后 p2 开 → remainingToOpen=1、A_eff=0 → g2 = min(⌊H2/1⌋, P2) = H2（收尾拿剩余头寸）。
  // M-B4（不传三入参）：g' = min(⌊P×0.4⌋, headroom−A)——g1 数值恰同（首开 ≡ 均分），g2 必不同；
  // M-B2（remainingToOpen 恒 2）：g2 = ⌊H2/2⌋ ≠ H2。
  const def = flowDef({
    id: 'ure-fix6-v7',
    budgets: { maxWallClockMs: 1_800_000 },
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('burn1', { config: { timeoutMs: 460_000 } }),
      sessionNode('burn2', { config: { timeoutMs: 440_000 } }),
      sessionNode('p1', { config: { subplan: twinSubplan() } }),
      sessionNode('p2', { config: { subplan: twinSubplan() } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'burn1' },
      { from: 'burn1', to: 'burn2' },
      { from: 'burn2', to: 'p1' },
      { from: 'p1', to: 'p2' },
      { from: 'p2', to: 'end' },
    ],
  })
  const { result, entries } = await runOffline(def, {
    runId: 'r-v7',
    behaviors: {
      burn1: { kind: 'ok', output: {}, delayMs: 450_000 },
      burn2: { kind: 'ok', output: {}, delayMs: 430_000 },
    },
  })
  assert.equal(result.status, 'succeeded', '根已耗约 50% 后缺省份额兄弟仍开得出（P1-2 形状复核——仍 > 0）')
  const opened = entries.filter((entry) => entry.event === JOURNAL_EVENT.PLAN_OPENED)
  assert.equal(opened.length, 2, 'p1/p2 两个子计划都开计划')
  const byParent = Object.fromEntries(opened.map((entry) => [parentOf(entry), entry]))
  for (const p of ['p1', 'p2']) {
    const g = grantOf(byParent[p])
    assert.ok(g > 0, `${p} 划拨 > 0（收到 ${g}）`)
    assert.equal(result.nodes[p].status, 'succeeded', `${p} 节点成功`)
  }
  // 活账公式逐值一致（journal 派生，不依赖常量猜测）。
  const p1 = byParent.p1
  const p2 = byParent.p2
  assert.equal(grantOf(p1), Math.min(Math.floor(headroomOf(p1) / 2), p1.payload.scopeSnapshot.budgetAvailable.maxWallClockMs), 'g1 = min(⌊H1/remainingToOpen=2⌋, P1)')
  assert.equal(grantOf(p2), Math.min(Math.floor(headroomOf(p2) / 1), p2.payload.scopeSnapshot.budgetAvailable.maxWallClockMs), 'g2 = min(⌊H2/remainingToOpen=1⌋, P2)（收尾拿剩余头寸）')
  // 根已耗约 50% 的现场复核：p1 开计划时 P1 ≈ 1.8M − 880000（P1 < 1.8M × 0.6）。
  const P1 = p1.payload.scopeSnapshot.budgetAvailable.maxWallClockMs
  assert.ok(P1 < 1_800_000 * 0.6 && P1 > 1_800_000 * 0.4, `p1 开计划时根剩余 P1=${P1}（已耗约 50%）`)
  assertLedgerClean(entries, 'V7')
})
