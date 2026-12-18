/**
 * T-U16（K-4）作用域算术与无进展 —— U-16 / U-17。
 *
 * 口径：`docs/16` U-R04a / U-R04b；`docs/18` §3（requiredSessionDepth）、§4（衰减公式、暂停语义）；
 *       `docs/20` AI-6 / AI-6b / AI-7a；`docs/19` 用例 U-16 / U-17。
 * 纯函数单测（合成 scope，不起引擎）；引擎接线归 T-U04 / T-U08 / T-U09 / T-U31。
 */
import test from 'node:test'
import assert from 'node:assert/strict'

import {
  CLAMPED_BUDGET_KEYS,
  DIVISIBLE_BUDGET_KEYS,
  SCOPE_BUDGET_KEYS,
  allot,
  budgetAvailable,
  checkDepthBudget,
  childPath,
  clockCheck,
  createNoProgressTracker,
  createRootScope,
  isExhausted,
  noProgressError,
  recordNoProgress,
  recordSpend,
  remainingMs,
  requiredSessionDepth,
  reserveFloor,
  sumPausedMs,
} from '../src/scope.js'
import { ERROR_CODES, FlowError } from '../src/errors.js'

const NOW = 1_000_000

/** 根预算：整数便于核对（maxNodes 1000、墙钟 1000ms、重试 100）。 */
function rootLimits() {
  return { maxNodes: 1000, maxWallClockMs: 1000, maxRetriesTotal: 100, maxConcurrency: 3, maxLoopIterations: 20, maxNodeExecutions: 256, defaultNodeTimeoutMs: 100 }
}

function root(overrides = {}) {
  return createRootScope({ limits: rootLimits(), now: NOW, ...overrides })
}

function expectCode(fn, code, detailsCheck) {
  assert.throws(fn, (err) => {
    assert.ok(err instanceof FlowError, `应抛 FlowError，实得 ${err && err.constructor && err.constructor.name}`)
    assert.equal(err.code, code)
    if (detailsCheck) detailsCheck(err.details)
    return true
  })
}

// ───────────────────────── 根作用域 ─────────────────────────

test('[U-16] 根作用域：available = limit − spent，deadline = now + maxWallClockMs', () => {
  const scope = root()
  assert.equal(scope.path, '/')
  assert.equal(scope.depth, 0)
  assert.equal(budgetAvailable(scope, 'maxNodes'), 1000)
  assert.equal(budgetAvailable(scope, 'maxWallClockMs'), 1000)
  assert.equal(scope.deadline, NOW + 1000)
  assert.equal(remainingMs(scope, NOW + 250), 750)
  for (const key of SCOPE_BUDGET_KEYS) {
    assert.equal(scope.spent[key], 0)
    assert.equal(scope.allotted[key], 0)
  }
  // 默认值：深度 3 / 宿主 5 / 预留 20% / 无进展 3
  assert.equal(scope.depthLimit, 3)
  assert.equal(scope.maxSessionDepth, 5)
  assert.equal(scope.reserveRatio, 0.2)
  assert.equal(scope.noProgressLimit, 3)
  assert.equal(reserveFloor(scope, 'maxNodes'), 200)
  assert.deepEqual(scope.grants, [])
})

test('[U-16] 根预算形状：缺可划拨键 / 未知键 / 非正整数 / 非对象 分别 fail-closed', () => {
  const { maxNodes, ...noNodes } = rootLimits()
  expectCode(() => createRootScope({ limits: noNodes, now: NOW }), ERROR_CODES.E_FLOW_BUDGET_INVALID)
  expectCode(() => createRootScope({ limits: { ...rootLimits(), extra: 1 }, now: NOW }), ERROR_CODES.E_FLOW_CONFIG)
  expectCode(() => createRootScope({ limits: { ...rootLimits(), maxNodes: 0 }, now: NOW }), ERROR_CODES.E_FLOW_BUDGET_INVALID)
  expectCode(() => createRootScope({ limits: { ...rootLimits(), maxNodes: 1.5 }, now: NOW }), ERROR_CODES.E_FLOW_BUDGET_INVALID)
  expectCode(() => createRootScope({ limits: null, now: NOW }), ERROR_CODES.E_FLOW_BUDGET_INVALID)
  expectCode(() => createRootScope({ limits: rootLimits(), now: -1 }), ERROR_CODES.E_FLOW_CONFIG)
  expectCode(() => createRootScope({ limits: rootLimits(), now: NOW, depthLimit: 0 }), ERROR_CODES.E_FLOW_CONFIG)
  expectCode(() => createRootScope({ limits: rootLimits(), now: NOW, reserveRatio: 1 }), ERROR_CODES.E_FLOW_CONFIG)
})

test('grants 闭集：去重排序、禁通配、非字符串拒', () => {
  const scope = root({ grants: ['spawn', 'gate', 'spawn'] })
  assert.deepEqual(scope.grants, ['gate', 'spawn'])
  expectCode(() => root({ grants: ['*'] }), ERROR_CODES.E_FLOW_CONFIG)
  expectCode(() => root({ grants: ['re*'] }), ERROR_CODES.E_FLOW_CONFIG)
  expectCode(() => root({ grants: [1] }), ERROR_CODES.E_FLOW_CONFIG)
  expectCode(() => root({ grants: 'spawn' }), ERROR_CODES.E_FLOW_CONFIG)
})

// ───────────────────────── 划拨 ─────────────────────────

test('划拨基本式：budget = min(floor(P × share), P − reserve_floor)', () => {
  const parent = root()
  const { child } = allot(parent, { planId: 'sub', now: NOW, share: 0.5 })
  // P = 1000，floor(1000 × .5) = 500；上限 = 1000 − 200 = 800 → 500
  assert.equal(child.limit.maxNodes, 500)
  assert.equal(child.limit.maxWallClockMs, 500)
  assert.equal(child.limit.maxRetriesTotal, 50)
  // share 很大时被预留上限截住：min(900, 800) = 800
  const big = allot(parent, { planId: 'sub', now: NOW, share: 0.9 }).child
  assert.equal(big.limit.maxNodes, 800)
  assert.equal(big.limit.maxRetriesTotal, 80)
})

test('划拨纯函数：父作用域对象不被修改，返回的 parent 视图只多出 allotted', () => {
  const parent = root()
  const before = JSON.stringify(parent)
  const { child, parent: parentNext } = allot(parent, { planId: 'sub', now: NOW, share: 0.5 })
  assert.equal(JSON.stringify(parent), before)
  assert.equal(parentNext.allotted.maxNodes, child.limit.maxNodes)
  assert.equal(parent.allotted.maxNodes, 0)
  assert.notEqual(parentNext, parent)
  // 子从零消耗开始
  assert.equal(child.spent.maxNodes, 0)
  assert.equal(child.depth, 1)
  assert.equal(child.path, '/sub')
  assert.equal(child.depthLimit, parent.depthLimit)
  assert.equal(child.reserveRatio, parent.reserveRatio)
})

test('[U-16] 兄弟 Σ ≤ P − reserve_floor（含等号合法），再开一个即 E_SCOPE_EXHAUSTED', () => {
  let parent = root()
  const first = allot(parent, { planId: 'a', now: NOW, share: 0.5 }) // 500
  parent = first.parent
  const second = allot(parent, { planId: 'b', now: NOW, share: 0.3 }) // 300 → Σ = 800 = 1000 − 200（含等号）
  parent = second.parent
  assert.equal(first.child.limit.maxNodes, 500)
  assert.equal(second.child.limit.maxNodes, 300)
  assert.equal(parent.allotted.maxNodes, 800)
  // 第三个哪怕只要 1%：min(floor(1000×.01)=10, 800 − 800 = 0) = 0 → 拒绝
  expectCode(() => allot(parent, { planId: 'c', now: NOW, share: 0.01 }), ERROR_CODES.E_SCOPE_EXHAUSTED, (details) => {
    assert.equal(details.path, '/')
    assert.equal(details.planId, 'c')
    assert.equal(details.available.maxNodes, 1000)
    assert.equal(details.reserveFloor.maxNodes, 200)
    assert.equal(details.share, 0.01)
  })
  // 父未被污染（失败不留半截）
  assert.equal(parent.allotted.maxNodes, 800)
})

test('[U-16] 父已消耗后 P 取划拨时刻的剩余，不是初始值', () => {
  const parent = recordSpend(root(), { maxNodes: 400, maxWallClockMs: 400, maxRetriesTotal: 40 }) // P = 600
  const { child, snapshot } = allot(parent, { planId: 'sub', now: NOW, share: 0.5 })
  // min(floor(600 × .5) = 300, 600 − 120 = 480) = 300
  assert.equal(child.limit.maxNodes, 300)
  assert.equal(snapshot.budgetAvailable.maxNodes, 600)
})

test('[U-16] available ≤ 0 时不得开子计划 → E_SCOPE_EXHAUSTED（任一可划拨键耗尽即拒）', () => {
  // maxNodes 耗尽，其它键仍有余量
  const drained = recordSpend(root(), { maxNodes: 1000 })
  expectCode(() => allot(drained, { planId: 'sub', now: NOW }), ERROR_CODES.E_SCOPE_EXHAUSTED)
  const over = recordSpend(root(), { maxNodes: 1001 })
  expectCode(() => allot(over, { planId: 'sub', now: NOW }), ERROR_CODES.E_SCOPE_EXHAUSTED)
  // 单键恰好为 0 也拒
  const exactly = recordSpend(root(), { maxRetriesTotal: 100 })
  expectCode(() => allot(exactly, { planId: 'sub', now: NOW }), ERROR_CODES.E_SCOPE_EXHAUSTED)
})

test('[U-16] 申请制：effective = min(申请, 划拨)；申请 > P 即拒绝，不静默钳制', () => {
  const parent = root()
  // 申请 300 ≤ 划拨 500 → 生效 300
  const small = allot(parent, { planId: 's', now: NOW, share: 0.5, limits: { maxNodes: 300 } }).child
  assert.equal(small.limit.maxNodes, 300)
  // 未申请的键取划拨值
  assert.equal(small.limit.maxWallClockMs, 500)
  // 申请 600 在划拨 500 与 P 1000 之间 → 生效 = 划拨 500（不是 600）
  const mid = allot(parent, { planId: 'm', now: NOW, share: 0.5, limits: { maxNodes: 600 } }).child
  assert.equal(mid.limit.maxNodes, 500)
  // 申请 1200 > P 1000 → E_SCOPE_EXHAUSTED
  expectCode(() => allot(parent, { planId: 'x', now: NOW, limits: { maxNodes: 1200 } }), ERROR_CODES.E_SCOPE_EXHAUSTED, (details) => {
    assert.equal(details.requested.maxNodes, 1200)
    assert.ok(details.rejections.some((line) => line.includes('maxNodes')))
  })
  // 申请 0 / 负数 / 非整数 → 预算形状错误
  expectCode(() => allot(parent, { planId: 'x', now: NOW, limits: { maxNodes: 0 } }), ERROR_CODES.E_FLOW_BUDGET_INVALID)
  expectCode(() => allot(parent, { planId: 'x', now: NOW, limits: { bogus: 5 } }), ERROR_CODES.E_FLOW_CONFIG)
})

test('[U-16] 非可划拨键只做上限钳制：子 ≤ 父，子不得抬高', () => {
  const parent = root() // maxConcurrency 3、maxLoopIterations 20
  const raised = allot(parent, { planId: 's', now: NOW, limits: { maxConcurrency: 8, maxLoopIterations: 50 } }).child
  assert.equal(raised.limit.maxConcurrency, 3)
  assert.equal(raised.limit.maxLoopIterations, 20)
  const lowered = allot(parent, { planId: 's', now: NOW, limits: { maxConcurrency: 1 } }).child
  assert.equal(lowered.limit.maxConcurrency, 1)
  const dflt = allot(parent, { planId: 's', now: NOW }).child
  for (const key of CLAMPED_BUDGET_KEYS) assert.equal(dflt.limit[key], parent.limit[key])
  assert.equal(dflt.limit.defaultNodeTimeoutMs, 100)
})

test('[U-16] 深度上限：depth + 1 > depthLimit → E_SCOPE_DEPTH（与预算错误码分判）', () => {
  let scope = root() // depth 0
  scope = allot(scope, { planId: 'l1', now: NOW }).child // depth 1
  scope = allot(scope, { planId: 'l2', now: NOW }).child // depth 2
  scope = allot(scope, { planId: 'l3', now: NOW }).child // depth 3 = 上限
  assert.equal(scope.path, '/l1/l2/l3')
  expectCode(() => allot(scope, { planId: 'l4', now: NOW }), ERROR_CODES.E_SCOPE_DEPTH, (details) => {
    assert.equal(details.path, '/l1/l2/l3')
    assert.equal(details.depth, 3)
    assert.equal(details.depthLimit, 3)
  })
  // 同一个父：若预算先耗尽则报预算码；深度优先于预算判（深度超限时报深度码）
  const drainedL3 = recordSpend(scope, { maxNodes: 800 }) // maxNodes 800 → P = 0
  expectCode(() => allot(drainedL3, { planId: 'l4', now: NOW }), ERROR_CODES.E_SCOPE_DEPTH)
})

test('[U-16] requiredSessionDepth：子图所需层数超过剩余会话深度 → E_SCOPE_DEPTH', () => {
  const parent = root()
  // depth 0 + 子图需要 5 层 = 宿主上限 5 → 合法
  assert.doesNotThrow(() => allot(parent, { planId: 'deep', now: NOW, requiredSessionDepth: 5 }))
  // 需要 6 层 → 超
  expectCode(() => allot(parent, { planId: 'deep', now: NOW, requiredSessionDepth: 6 }), ERROR_CODES.E_SCOPE_DEPTH, (details) => {
    assert.equal(details.requiredSessionDepth, 6)
    assert.equal(details.maxSessionDepth, 5)
  })
  // 递归上限放宽到 5 后，在 depth 3 处只剩 2 层会话深度：需要 3 层 → 超（纯代码子计划同样受约束）
  let scope = root({ depthLimit: 5 })
  for (const id of ['a', 'b', 'c']) scope = allot(scope, { planId: id, now: NOW }).child
  assert.equal(scope.depth, 3)
  expectCode(() => allot(scope, { planId: 'd', now: NOW, requiredSessionDepth: 3 }), ERROR_CODES.E_SCOPE_DEPTH)
  const { snapshot } = allot(scope, { planId: 'd', now: NOW, requiredSessionDepth: 2 })
  // remaining = 宿主上限 − 父计划深度（从拥有该子计划的节点所在计划起算）
  assert.deepEqual(snapshot.depthBudget, { remaining: 2, required: 2 })
  expectCode(() => allot(parent, { planId: 'd', now: NOW, requiredSessionDepth: 0 }), ERROR_CODES.E_FLOW_CONFIG)
})

test('requiredSessionDepth 表：A=1；B=1+子图最深；C=2 起；D 取大；verify/judge +1', () => {
  assert.equal(requiredSessionDepth({ kind: 'leaf' }), 1)
  assert.equal(requiredSessionDepth({ kind: 'leaf', session: false }), 0)
  // B 静态子图：父节点无会话，子图最深 = 叶子 1 → 1
  assert.equal(requiredSessionDepth({ kind: 'declared', children: [{ kind: 'leaf' }, { kind: 'leaf' }] }), 1)
  // B：子图里含 adaptive（2） → 2
  assert.equal(requiredSessionDepth({ kind: 'declared', children: [{ kind: 'leaf' }, { kind: 'adaptive' }] }), 2)
  // B：父节点自己也要会话 → 1 + 1
  assert.equal(requiredSessionDepth({ kind: 'declared', session: true, children: [{ kind: 'leaf' }] }), 2)
  // 嵌套：B → B → leaf（无自身会话）= 1
  assert.equal(requiredSessionDepth({ kind: 'declared', children: [{ kind: 'declared', children: [{ kind: 'leaf' }] }] }), 1)
  // 嵌套且两层都有自身会话：节点会话 1 + 内层节点会话 1 + 叶子 1 = 3
  assert.equal(requiredSessionDepth({ kind: 'declared', session: true, children: [{ kind: 'declared', session: true, children: [{ kind: 'leaf' }] }] }), 3)
  // C 动态子计划：2 起
  assert.equal(requiredSessionDepth({ kind: 'adaptive' }), 2)
  assert.equal(requiredSessionDepth({ kind: 'adaptive', session: false }), 2)
  // D 混合：max(B, C)
  assert.equal(requiredSessionDepth({ kind: 'mixed' }), 2)
  assert.equal(requiredSessionDepth({ kind: 'mixed', children: [{ kind: 'adaptive' }] }), 4)
  // 独立 verify / judge 会话 +1
  assert.equal(requiredSessionDepth({ kind: 'leaf', verify: 'llm-judge' }), 2)
  assert.equal(requiredSessionDepth({ kind: 'leaf', verify: 'composite' }), 2)
  assert.equal(requiredSessionDepth({ kind: 'leaf', verify: 'artifact' }), 1)
  assert.equal(requiredSessionDepth({ kind: 'leaf', judge: true }), 2)
  expectCode(() => requiredSessionDepth(null), ERROR_CODES.E_FLOW_CONFIG)
  // checkDepthBudget 直调
  assert.deepEqual(checkDepthBudget({ depth: 2, requiredSessionDepth: 3, maxSessionDepth: 5 }), { remaining: 3, required: 3 })
})

test('截止只能更早：child.deadline = min(now + timeout, parent.deadline)；绝对墙钟不顺延', () => {
  const parent = root() // deadline = NOW + 1000
  const late = allot(parent, { planId: 's', now: NOW + 600, timeoutMs: 5000 }).child
  assert.equal(late.deadline, NOW + 1000)
  const early = allot(parent, { planId: 's', now: NOW, timeoutMs: 300 }).child
  assert.equal(early.deadline, NOW + 300)
  // 缺省 timeout = 子的 defaultNodeTimeoutMs（继承父钳制值 100）
  assert.equal(allot(parent, { planId: 's', now: NOW }).child.deadline, NOW + 100)
  // 孙辈不得晚于子
  const grand = allot(early, { planId: 'g', now: NOW + 50, timeoutMs: 9999 }).child
  assert.equal(grand.deadline, NOW + 300)
  expectCode(() => allot(parent, { planId: 's', now: NOW, timeoutMs: 0 }), ERROR_CODES.E_FLOW_CONFIG)
})

test('grants 子集：子 ⊆ 父；越界 → E_PERM_DENIED；父 grants 为空时子不得凭空获得', () => {
  const parent = root({ grants: ['spawn', 'gate', 'write'] })
  assert.deepEqual(allot(parent, { planId: 's', now: NOW }).child.grants, ['gate', 'spawn', 'write'])
  assert.deepEqual(allot(parent, { planId: 's', now: NOW, grants: ['gate', 'spawn'] }).child.grants, ['gate', 'spawn'])
  expectCode(() => allot(parent, { planId: 's', now: NOW, grants: ['gate', 'escalate'] }), ERROR_CODES.E_PERM_DENIED)
  const bare = root()
  assert.deepEqual(allot(bare, { planId: 's', now: NOW }).child.grants, [])
  expectCode(() => allot(bare, { planId: 's', now: NOW, grants: ['spawn'] }), ERROR_CODES.E_PERM_DENIED)
  // 孙辈不得反超子
  const child = allot(parent, { planId: 's', now: NOW, grants: ['gate'] }).child
  expectCode(() => allot(child, { planId: 'g', now: NOW, grants: ['spawn'] }), ERROR_CODES.E_PERM_DENIED)
})

test('plan/opened 快照：budgetAllotted / budgetAvailable / reserveFloor / depthBudget / concurrencyAllotted', () => {
  const parent = recordSpend(root(), { maxNodes: 200 })
  const { snapshot } = allot(parent, { planId: 's', now: NOW, share: 0.25 })
  assert.equal(snapshot.path, '/s')
  assert.equal(snapshot.parentPath, '/')
  assert.equal(snapshot.depth, 1)
  assert.equal(snapshot.share, 0.25)
  assert.equal(snapshot.budgetAllotted.maxNodes, 200)
  assert.equal(snapshot.budgetAvailable.maxNodes, 800)
  assert.equal(snapshot.reserveFloor.maxNodes, 200)
  assert.equal(snapshot.concurrencyAllotted, 3)
  // 根计划深度 0：宿主 5 层全部可用
  assert.deepEqual(snapshot.depthBudget, { remaining: 5, required: 1 })
  assert.deepEqual(snapshot.grants, [])
  assert.equal(snapshot.deadline, NOW + 100)
})

test('记账与耗尽：spent 只增；isExhausted；形状错误拒', () => {
  const base = root()
  const s1 = recordSpend(base, { maxNodes: 600 })
  assert.equal(s1.spent.maxNodes, 600)
  assert.equal(base.spent.maxNodes, 0)
  assert.equal(isExhausted(s1, 'maxNodes'), false)
  const s2 = recordSpend(s1, { maxNodes: 400 })
  assert.equal(s2.spent.maxNodes, 1000)
  assert.equal(isExhausted(s2, 'maxNodes'), true)
  expectCode(() => recordSpend(base, { bogus: 1 }), ERROR_CODES.E_FLOW_CONFIG)
  expectCode(() => recordSpend(base, { maxNodes: -1 }), ERROR_CODES.E_FLOW_CONFIG)
  expectCode(() => recordSpend(base, null), ERROR_CODES.E_FLOW_CONFIG)
})

test('请求形状：share ∈ (0,1]；planId 闭集；now 非负', () => {
  const parent = root()
  expectCode(() => allot(parent, { planId: 's', now: NOW, share: 0 }), ERROR_CODES.E_FLOW_CONFIG)
  expectCode(() => allot(parent, { planId: 's', now: NOW, share: 1.2 }), ERROR_CODES.E_FLOW_CONFIG)
  expectCode(() => allot(parent, { planId: 's', now: -1 }), ERROR_CODES.E_FLOW_CONFIG)
  expectCode(() => allot(parent, { planId: 'bad/path', now: NOW }), ERROR_CODES.E_FLOW_CONFIG)
  expectCode(() => allot(parent, { planId: 'x y', now: NOW }), ERROR_CODES.E_FLOW_CONFIG)
  expectCode(() => allot(null, { planId: 's', now: NOW }), ERROR_CODES.E_FLOW_CONFIG)
  assert.equal(childPath('/', 'a_b-1'), '/a_b-1')
  assert.equal(childPath('/a', 'b'), '/a/b')
})

// ───────────────────────── 暂停与墙钟（AI-7a） ─────────────────────────

test('[AI-7a] 暂停窗口：pausedMs = Σ(decided − since)；对不齐窗口计 0 并标 pausedUnverified', () => {
  const ok = sumPausedMs([
    { since: 100, at: 250 }, // 150
    { since: 300, at: 400 }, // 100
  ])
  assert.deepEqual(ok, { pausedMs: 250, pausedUnverified: false })
  const broken = sumPausedMs([
    { since: 100, at: 250 },
    { since: 500 }, // 缺 at（仍在等待）
    { since: 900, at: 800 }, // at 早于 since（账本错乱）
  ])
  assert.equal(broken.pausedMs, 150)
  assert.equal(broken.pausedUnverified, true)
  assert.deepEqual(sumPausedMs([]), { pausedMs: 0, pausedUnverified: false })
  expectCode(() => sumPausedMs([{ since: -1, at: 5 }]), ERROR_CODES.E_FLOW_CONFIG)
  expectCode(() => sumPausedMs('x'), ERROR_CODES.E_FLOW_CONFIG)
})

test('[AI-7a] 两式并记：activeMs = (now − runStart) − pausedMs（不为负）；deadline 按绝对墙钟', () => {
  assert.deepEqual(clockCheck({ runStart: 1000, now: 4000, pausedMs: 1000 }), { activeMs: 2000, wallMs: 3000 })
  assert.deepEqual(clockCheck({ runStart: 1000, now: 4000, pausedMs: 5000 }), { activeMs: 0, wallMs: 3000 })
  // deadline 绝对不顺延：暂停很久之后 deadline 不变
  const parent = root()
  const child = allot(parent, { planId: 's', now: NOW, timeoutMs: 100 }).child
  assert.equal(remainingMs(child, NOW + 100), 0)
  assert.ok(remainingMs(child, NOW + 5000) < 0)
})

// ───────────────────────── 无进展（U-17 / AI-6b） ─────────────────────────

test('[U-17] 连续 3 次无有效产出 → 终止该路径并记账 E_SCOPE_NO_PROGRESS', () => {
  let tracker = createNoProgressTracker()
  assert.equal(tracker.limit, 3)
  tracker = recordNoProgress(tracker, { produced: false })
  assert.equal(tracker.consecutive, 1)
  tracker = recordNoProgress(tracker, { produced: false })
  assert.equal(tracker.consecutive, 2)
  assert.equal(tracker.terminated, false)
  tracker = recordNoProgress(tracker, { produced: false })
  // 第三次：纯函数只给出终态，不抛错（调用方据 terminated 记账/终止）
  assert.equal(tracker.terminated, true)
  assert.equal(tracker.consecutive, 3)
  assert.equal(tracker.unproductive, 3)
  assert.equal(tracker.total, 3)
  // 错误对象由调用方按需构造
  assert.throws(
    () => { throw noProgressError(tracker) },
    (err) => err instanceof FlowError && err.code === ERROR_CODES.E_SCOPE_NO_PROGRESS && err.details.consecutive === 3 && err.details.limit === 3 && err.details.unproductive === 3,
  )
  // 终态计数器冻结：再记既不抛也不再累加，返回同一对象
  const frozen = recordNoProgress(tracker, { produced: false })
  assert.equal(frozen, tracker)
  assert.equal(frozen.total, 3)
  assert.equal(frozen.consecutive, 3)
  // 记账所需的全部字段齐备（plan/closed 写账本用）
  assert.deepEqual(
    { path: '/', limit: frozen.limit, consecutive: frozen.consecutive, total: frozen.total, unproductive: frozen.unproductive, terminated: frozen.terminated },
    { path: '/', limit: 3, consecutive: 3, total: 3, unproductive: 3, terminated: true },
  )
})

test('[U-17] 有产出即清零连续计数；累计计数单调不减', () => {
  let tracker = createNoProgressTracker()
  tracker = recordNoProgress(tracker, { produced: false })
  tracker = recordNoProgress(tracker, { produced: false })
  tracker = recordNoProgress(tracker, { produced: true })
  assert.equal(tracker.consecutive, 0)
  assert.equal(tracker.total, 3)
  assert.equal(tracker.unproductive, 2)
  assert.equal(tracker.terminated, false)
  tracker = recordNoProgress(tracker, { produced: false })
  tracker = recordNoProgress(tracker, { produced: false })
  tracker = recordNoProgress(tracker, { produced: true }) // 再次清零，不终止
  assert.equal(tracker.consecutive, 0)
  assert.equal(tracker.terminated, false)
  assert.equal(tracker.total, 6)
  // 缺省 produced 视为有产出（保守：不因漏报而误终止）
  assert.equal(recordNoProgress(tracker, {}).consecutive, 0)
  expectCode(() => createNoProgressTracker(0), ERROR_CODES.E_FLOW_CONFIG)
})

test('纯模块红线：scope.js 零 process.env 直读、零计时器、零 eval', async () => {
  const { readFileSync } = await import('node:fs')
  const src = readFileSync(new URL('../src/scope.js', import.meta.url), 'utf8')
  assert.doesNotMatch(src, /process\.env/)
  assert.doesNotMatch(src, /\bDate\.now\b/)
  assert.doesNotMatch(src, /\bsetTimeout\b|\bsetInterval\b/)
  assert.doesNotMatch(src, /\beval\b|new Function/)
  assert.doesNotMatch(src, /@deepseek-ai\//)
  // 可划拨键与钳制键互斥且并集 = 全部预算键
  for (const key of DIVISIBLE_BUDGET_KEYS) assert.ok(!CLAMPED_BUDGET_KEYS.includes(key))
  assert.equal(SCOPE_BUDGET_KEYS.length, DIVISIBLE_BUDGET_KEYS.length + CLAMPED_BUDGET_KEYS.length)
})
