/**
 * [A56.5/limits-alias] docs/04 `limits` 预算别名（2026-11-11 真机发现）。
 *
 * 真机事实：核心 DSL（显式 start/end）声明 `limits:{maxRunMs:600000}` 被**静默忽略**，
 * 实际用 DEFAULT_BUDGETS.maxWallClockMs=120000 → 长流程在 120s 处 `E_GATE_BUDGET_DURATION`。
 * 根因：`limits → budgets` 映射只在 legacy adapter（index.js）做；核心 DSL 走 schema.compile 不读 limits。
 * 修复：compile 在 budgets 之后合并 limits（budgets 显式键优先；maxSessions legacy 忽略；
 * 未知键/非正数 → E_FLOW_BUDGET_INVALID，不静默）。
 */
import test from 'node:test'
import assert from 'node:assert/strict'

import { compile } from '../index.js'

/** 最小核心 DSL（start → code → end，显式 start/end 走核心路径）。 */
function flowWith(extra = {}) {
  return {
    dslVersion: '0.1',
    id: 'limits-fixture',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      { id: 'c', type: 'code', title: 'c', config: { expr: { literal: 1 } } },
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'c' },
      { from: 'c', to: 'end' },
    ],
    ...extra,
  }
}

test('[A56.5/limits] limits.maxRunMs 映射到 budgets.maxWallClockMs（核心 DSL 不再静默忽略）', () => {
  const { flow } = compile(flowWith({ limits: { maxRunMs: 600_000, maxNodes: 8 } }))
  assert.equal(flow.budgets.maxWallClockMs, 600_000)
  assert.equal(flow.budgets.maxNodes, 8, 'limits.maxNodes 生效')
})

test('[A56.5/limits] limits.maxConcurrency / maxLoopIterations 生效', () => {
  const { flow } = compile(flowWith({ limits: { maxConcurrency: 2, maxLoopIterations: 5 } }))
  assert.equal(flow.budgets.maxConcurrency, 2)
  assert.equal(flow.budgets.maxLoopIterations, 5)
})

test('[A56.5/limits] budgets 显式键优先于 limits 别名（budgets 权威）', () => {
  const { flow } = compile(
    flowWith({ budgets: { maxWallClockMs: 90_000, maxConcurrency: 2 }, limits: { maxRunMs: 600_000, maxConcurrency: 3 } }),
  )
  assert.equal(flow.budgets.maxWallClockMs, 90_000, 'budgets 声明优先')
  assert.equal(flow.budgets.maxConcurrency, 2, 'budgets.maxConcurrency 声明优先')
})

test('[A56.5/limits] legacy 键 maxSessions 显式接受并忽略（不报错）', () => {
  const { flow } = compile(flowWith({ limits: { maxSessions: 4, maxRunMs: 120_000 } }))
  assert.equal(flow.budgets.maxWallClockMs, 120_000)
  assert.equal('maxSessions' in flow.budgets, false, '不得把 legacy 键写进 budgets')
})

test('[A56.5/limits] 未知 limits 键 → E_FLOW_BUDGET_INVALID（不静默忽略）', () => {
  const result = compile(flowWith({ limits: { noSuchBudget: 1 } }))
  assert.equal(result.ok, false, '未知 limits 键必须编译失败（compile 以 violations 返回，不抛）')
  const violation = (result.violations ?? []).find((item) => item.path === 'limits.noSuchBudget')
  assert.ok(violation, JSON.stringify(result.violations).slice(0, 300))
  assert.equal(violation.code, 'BUDGET_INVALID')
})

test('[A56.5/limits] limits 非正数 → E_FLOW_BUDGET_INVALID（不静默）', () => {
  const result = compile(flowWith({ limits: { maxRunMs: 0 } }))
  assert.equal(result.ok, false)
  const violation = (result.violations ?? []).find((item) => item.path === 'limits.maxRunMs')
  assert.ok(violation, JSON.stringify(result.violations).slice(0, 300))
  assert.equal(violation.code, 'BUDGET_INVALID')
})
