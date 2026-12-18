/**
 * E2E-FIX-6 · A 部分（2026-12-15，复核 P1-1）：子计划 maxNodes 用量 = 已启动的「不同节点数」。
 *
 * 缺陷（P1-1）：`_subplanUsageOf` 的 maxNodes 按 Σ attempts 计——重试把同一节点当新节点消耗。
 * E2E-FIX-4 已把 maxNodes 定额改为 declaredNodes（声明子树节点数）；attempts 口径下嵌套子计划的
 * 父帧 spent 被内层节点的重试虚抬（重试 ×N → 同一节点计 N），后开的内层子计划 P 被错打成 ≤0，
 * E_SCOPE_EXHAUSTED 错拒（真机 e2e-12-deep32 类形状）。修复：nodeStates 条目（attempts > 0）
 * 每条计 1；maxRetriesTotal 仍按 Σ max(0, attempts−1)（尝试次数，逐键独立）。
 *
 * 用例清单（lead-brief.md §5）：
 *   [Q7] 嵌套 + 内层父节点重试：Q（start → inner[retry.max=4，自带子计划 S：3 节点] → end），
 *        inner 自身会话前 4 次失败第 5 次成功 → S 能开并收口（修复前：第 5 次开 S 时 Q 帧
 *        spent.maxNodes = start(1)+inner(5)=6 = 定额 6 → P=0 错拒，run FAILED）；
 *        Q 的 plan/closed.spent.maxNodes = 不同节点数（own 3 + S 3 = 6，非 attempts 和 10）。
 *   [Q8] 对照锁：maxRetriesTotal 仍按尝试次数——单层子计划 worker 重试 4 次（5 attempts）
 *        → spent.maxRetriesTotal = 4（A 部分不得把重试计数也折算成「不同节点」）。
 *
 * mutation 契约（沙箱副本 tmp/ure-fix6/mut/，见 evidence/ure/P1/FIX-20261215-quota-retry-live-share/）：
 *   M-A（恢复按 attempts 计）→ [Q7] 红（S 开不出 + run failed）；[S4] 红（maxNodes 4≠3）；
 *   [Q8] 红（maxNodes 7≠3）——其中 [Q8] 的 maxRetriesTotal=4 两版同值：该键仍按尝试次数计，
 *   [Q8] 是「不把重试口径折叠成不同节点数」的对照锁。
 */
import test from 'node:test'
import assert from 'node:assert/strict'
import { FlowEngine, validateFlowDefinition } from '../index.js'
import { createMemoryJournal, validateLedgerPathOrder, JOURNAL_EVENT } from '../src/journal.js'
import { FakeSessionExecutor } from '../src/executors.js'
import { VirtualClock } from '../src/clock.js'
import { flowDef, sessionNode } from './m1-helpers.mjs'

// ---------------------------------------------------------------------------
// 公共夹具（与 ure-subplan-spent-subtree.test.js 同风格）
// ---------------------------------------------------------------------------

/** 最小子计划：start → worker → end（3 节点，可选 retry）。 */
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

/** 带子计划的会话节点（onChildFailed 显式 fail——失败必须显形）。 */
function subplanNode(id, plan, extraConfig = {}) {
  return sessionNode(id, { config: { subplan: plan, onChildFailed: 'fail', ...extraConfig } })
}

function makeHarness(def, { runId = 'r-quota-retry', behaviors = {} } = {}) {
  const compiled = validateFlowDefinition(def, { engineFace: 'dag' })
  const journal = createMemoryJournal({ runId, recordVersion: 2 })
  const exec = new FakeSessionExecutor({ behaviors })
  const engine = new FlowEngine({ executors: { default: exec, session: exec }, clock: new VirtualClock(0, 10) })
  return { compiled, journal, engine, runId }
}

const findEntry = (entries, event, predicate = () => true) =>
  entries.find((entry) => entry.event === event && predicate(entry)) ?? null

const assertLedgerClean = (entries, label) => {
  const ledger = validateLedgerPathOrder(entries)
  assert.equal(ledger.ok, true, `${label}：path 序校验须通过：${JSON.stringify(ledger.violations)}`)
  assert.equal(ledger.violations.length, 0, `${label}：path 序违规必须为零：${JSON.stringify(ledger.violations)}`)
}

/** 收口 spent 投影（plan/closed.payload.spent）。 */
const spentOfClosed = (entries, path) => {
  const closed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED, (e) => e.payload?.path === path)
  assert.ok(closed, `${path} 须落 plan/closed`)
  return closed.payload.spent
}

// ---------------------------------------------------------------------------
// [Q7] 嵌套子计划 + 内层父节点重试：重试不再消耗节点额度，S 能开并收口
// ---------------------------------------------------------------------------

test('[Q7] 嵌套+内层重试：inner 前 4 失败第 5 成功后子计划 S 仍能开（P=定额−不同节点数>0）；Q spent.maxNodes=6（非 attempts 和）', { timeout: 60_000 }, async () => {
  let innerCalls = 0
  // 根：start → Q[ start → inner(retry.max=4，自带 S=miniPlan('s1')) → end ] → end。
  const def = flowDef({
    id: 'ure-fix6-q7',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      subplanNode('Q', {
        mode: 'declared',
        nodes: [
          { id: 'start', type: 'start', title: 'start' },
          subplanNode('inner', miniPlan('s1'), { retry: { max: 4, backoffMs: 0 } }),
          { id: 'end', type: 'end', title: 'end' },
        ],
        edges: [
          { from: 'start', to: 'inner' },
          { from: 'inner', to: 'end' },
        ],
      }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'Q' },
      { from: 'Q', to: 'end' },
    ],
  })
  const { compiled, journal, engine, runId } = makeHarness(def, {
    runId: 'r-q7',
    behaviors: {
      Q: { kind: 'ok', output: { note: 'own-Q' } },
      inner: () => {
        innerCalls += 1
        return innerCalls <= 4
          ? { kind: 'error', message: 'q7 inner 前置会话失败（fake，走重试）' }
          : { kind: 'ok', output: { note: 'inner-own-ok' } }
      },
      s1: { kind: 'ok', output: { text: 'S1' } },
    },
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })

  // 修复前（attempts 口径）：inner 第 5 次成功后开 S 时 Q 帧 spent.maxNodes = start(1)+inner(5)=6
  // = Q 定额 6 → P=0 → S 被 E_SCOPE_EXHAUSTED 错拒 → onChildFailed=fail → run FAILED。
  assert.equal(result.status, 'succeeded', '重试耗尽定额的形状必须恢复成功（P1-1 修复本体）')
  assert.equal(innerCalls, 5, 'inner 自身会话恰好 5 次（4 失败 + 第 5 成功）')
  const entries = journal.snapshot()
  const sOpened = findEntry(entries, JOURNAL_EVENT.PLAN_OPENED, (e) => e.payload?.path === '/Q/inner')
  assert.ok(sOpened, '/Q/inner 子计划 S 须落 plan/opened（修复前 P=0 错拒）')
  const sClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED, (e) => e.payload?.path === '/Q/inner')
  assert.ok(sClosed, '/Q/inner 子计划 S 须落 plan/closed')
  assert.equal(sClosed.payload.status, 'succeeded', 'S 收口成功')
  // Q 帧 spent.maxNodes = own 不同节点数（start+inner+end = 3）+ S 子树（3）= 6；
  // 修复前 attempts 口径 = start(1)+inner(5)+end(1)+S(3) = 10。
  assert.equal(spentOfClosed(entries, '/Q').maxNodes, 6, 'Q spent = 不同节点数 own(3) + S(3) = 6（重试不重复计）')
  assert.equal(spentOfClosed(entries, '/Q/inner').maxNodes, 3, 'S 自身子树 3 个不同节点')
  assert.equal(result.nodes.Q.status, 'succeeded', 'Q 节点成功')
  assertLedgerClean(entries, 'Q7')
})

// ---------------------------------------------------------------------------
// [Q8] 对照锁：maxRetriesTotal 仍按尝试次数（重试 4 次 → 4），不随「不同节点数」口径折叠
// ---------------------------------------------------------------------------

test('[Q8] maxRetriesTotal 仍按尝试次数：worker 5 attempts（重试 4）→ spent.maxRetriesTotal=4、maxNodes=3', { timeout: 60_000 }, async () => {
  let wCalls = 0
  const def = flowDef({
    id: 'ure-fix6-q8',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      subplanNode('alpha', miniPlan('w', { retry: { max: 4, backoffMs: 0 } })),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'alpha' },
      { from: 'alpha', to: 'end' },
    ],
  })
  const { compiled, journal, engine, runId } = makeHarness(def, {
    runId: 'r-q8',
    behaviors: {
      alpha: { kind: 'ok', output: { note: 'own-alpha' } },
      w: () => {
        wCalls += 1
        return wCalls <= 4
          ? { kind: 'error', message: 'q8 w 失败（fake，走重试）' }
          : { kind: 'ok', output: { text: 'W-OK' } }
      },
    },
  })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })

  assert.equal(result.status, 'succeeded')
  assert.equal(wCalls, 5, 'w 恰好 5 次（4 失败 + 第 5 成功）')
  const entries = journal.snapshot()
  const spent = spentOfClosed(entries, '/alpha')
  assert.equal(spent.maxNodes, 3, 'alpha spent.maxNodes = start + w + end = 3（不同节点数）')
  assert.equal(spent.maxRetriesTotal, 4, 'maxRetriesTotal = Σ(attempts−1) = 4（仍按尝试次数，A 部分不得折叠此键）')
  assertLedgerClean(entries, 'Q8')
})
