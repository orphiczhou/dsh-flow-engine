/**
 * A1 线 F-10（2026-12-03，台账 §8.22）· limits 键名对照：文档名与预算规范名等价
 *
 * 现象（A1 线 60 号意见 F-10）：流程写 `limits.maxRunMs`（文档名，docs/04 §3.6）能过；照 journal
 * `run/created.limits` 回显写 `limits.maxWallClockMs`（预算规范名）却被判 E_FLOW_BUDGET_INVALID——
 * 同一预算两套名字，文档没有对照表。修复 = flow-core/src/schema.js LIMIT_ALIASES 同时接受
 * `maxRunMs ≡ maxWallClockMs`、`nodeTimeoutMs ≡ defaultNodeTimeoutMs`，报错文案动态列出全部可用键。
 *
 * 口径：只扩别名、不改预算语义（HB-7 硬帽仍对别名路径生效，不静默钳）。
 *
 * 纪律：不改既有测试；mutation = 删掉新别名 → F10.1/F10.2 变红。
 */

import test from 'node:test'
import assert from 'node:assert/strict'

import { compile, validateFlowDefinition, DEFAULT_BUDGETS, HB7_HARD_CAPS } from '../index.js'
import { flowDef, sessionNode } from './helpers.mjs'

function linearFlow(limits) {
  return {
    ...flowDef({
      id: 'f10-limits',
      nodes: [
        { id: 'start', type: 'start' },
        sessionNode('n1'),
        { id: 'end', type: 'end' },
      ],
      edges: [
        { from: 'start', to: 'n1' },
        { from: 'n1', to: 'end' },
      ],
    }),
    limits,
  }
}

test('[F10.1] limits.maxWallClockMs（journal 规范名）≡ limits.maxRunMs（文档名）', () => {
  const canonical = validateFlowDefinition(linearFlow({ maxWallClockMs: 600_000 })).flow
  assert.equal(canonical.budgets.maxWallClockMs, 600_000)
  const documented = validateFlowDefinition(linearFlow({ maxRunMs: 600_000 })).flow
  assert.equal(documented.budgets.maxWallClockMs, 600_000)
  assert.equal(canonical.budgets.maxWallClockMs, documented.budgets.maxWallClockMs)
})

test('[F10.2] limits.defaultNodeTimeoutMs ≡ limits.nodeTimeoutMs', () => {
  const canonical = validateFlowDefinition(linearFlow({ defaultNodeTimeoutMs: 90_000 })).flow
  assert.equal(canonical.budgets.defaultNodeTimeoutMs, 90_000)
  const documented = validateFlowDefinition(linearFlow({ nodeTimeoutMs: 90_000 })).flow
  assert.equal(documented.budgets.defaultNodeTimeoutMs, 90_000)
  // 节点生效超时随之变化（schema.js 规范化：config.timeoutMs ?? defaultNodeTimeoutMs）
  assert.equal(documented.nodes.find((node) => node.id === 'n1').config.timeoutMs, 90_000)
})

test('[F10.3] 别名路径同样受 HB-7 硬帽约束（不静默钳制）', () => {
  const over = HB7_HARD_CAPS.maxWallClockMs + 1
  assert.throws(
    () => validateFlowDefinition(linearFlow({ maxWallClockMs: over })),
    (error) => error.code === 'E_FLOW_BUDGET_INVALID' && /limits\.maxWallClockMs/.test(error.message),
  )
  assert.throws(
    () => validateFlowDefinition(linearFlow({ defaultNodeTimeoutMs: HB7_HARD_CAPS.defaultNodeTimeoutMs + 1 })),
    (error) => error.code === 'E_FLOW_BUDGET_INVALID',
  )
})

test('[F10.4] 未声明任何 limits 时缺省预算不变（别名不引入新缺省）', () => {
  const flow = validateFlowDefinition(linearFlow(undefined)).flow
  assert.equal(flow.budgets.maxWallClockMs, DEFAULT_BUDGETS.maxWallClockMs)
  assert.equal(flow.budgets.defaultNodeTimeoutMs, DEFAULT_BUDGETS.defaultNodeTimeoutMs)
})

test('[F10.5] 未知 limits 键：报错文案列出全部可用键 + 等价关系', () => {
  const flow = linearFlow({ maxWallclockMs: 1000 })
  const compiled = compile(flow)
  assert.equal(compiled.ok, false)
  const violation = compiled.violations.find((item) => item.path === 'limits.maxWallclockMs')
  assert.ok(violation, JSON.stringify(compiled.violations))
  assert.equal(violation.code, 'BUDGET_INVALID', 'compile() 预检面的 code 经 VIOLATION_CODE_MAP 去掉 E_FLOW_ 前缀（既有口径）')
  // 真正编译（validateFlowDefinition）抛 E_FLOW_BUDGET_INVALID，path 指向违规键
  assert.throws(() => validateFlowDefinition(flow), (error) => error.code === 'E_FLOW_BUDGET_INVALID' && error.details?.violations?.some((item) => item.path === 'limits.maxWallclockMs'))
  for (const key of ['maxNodes', 'maxRunMs', 'maxWallClockMs', 'nodeTimeoutMs', 'defaultNodeTimeoutMs', 'maxConcurrency', 'maxLoopIterations']) {
    assert.ok(violation.message.includes(key), `文案应列出 ${key}：${violation.message}`)
  }
  assert.match(violation.message, /maxRunMs≡maxWallClockMs/)
  assert.match(violation.message, /nodeTimeoutMs≡defaultNodeTimeoutMs/)
})
