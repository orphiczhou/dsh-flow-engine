/**
 * M1.2/T-2 · 深度封口（docs/08 D20 / 台账 CR-2026-11-13-02）。
 *
 * 背景：宿主 resolveChildDepth 只在 request.maxDepth !== undefined 时比较（不传=无上限）；
 * flow 构造的 request 无该键（历史）。profile 实配 subagent.maxDepth=5；spawn/fork provider 声明
 * capabilities.depthLimit:true，外进程 provider 不声明 → 传了会 UNSUPPORTED_CAPABILITY。
 *
 * 本文件只用假 subagents（不连真宿主），锁定执行器侧口径：
 *   ① provider 有 depthLimit + resolveMaxDepth=5 → startActivation 收到顶层 maxDepth===5（rc.3 扁平 spec）；
 *   ② resolveMaxDepth 缺失 / 抛错 → spec 无 maxDepth（不崩）；
 *   ③ provider 无 depthLimit → spec 无 maxDepth + 有可见降级告警日志；
 *   ④ startActivation 抛 name='SubagentDepthError'（无 .code，带 attemptedDepth/maxDepth）→ E_SESSION_DEPTH_EXCEEDED；
 *   ⑤ 其他错误仍映射 E_SESSION_START_FAILED（回归，映射不变）。
 */
import test from 'node:test'
import assert from 'node:assert/strict'

import { createSessionExecutor } from '../lib/session-executor.js'

function makeParent() {
  return { session: { id: 'ses-depth-parent' } }
}

/**
 * 假 subagents：捕获 startActivation spec；可配置 resolveMaxDepth / getProvider / startActivation 覆写。
 * @param {{
 *   resolveMaxDepth?: () => number | undefined,
 *   getProvider?: (provider: string) => any,
 *   startActivation?: (spec: any, calls: any[]) => any,
 * }} [options]
 */
function makeSubagents(options = {}) {
  const calls = []
  const service = {
    async startActivation(spec) {
      calls.push(spec)
      if (typeof options.startActivation === 'function') return options.startActivation(spec, calls)
      return {
        childId: `child-${calls.length}`,
        result: Promise.resolve({ output: 'ok', stopReason: 'completed' }),
        dispose: async () => {},
      }
    },
  }
  if (options.resolveMaxDepth !== undefined) service.resolveMaxDepth = options.resolveMaxDepth
  if (options.getProvider !== undefined) service.getProvider = options.getProvider
  return { calls, service }
}

function makeExecutor(subagents, log = () => {}) {
  return createSessionExecutor({ subagents: subagents.service, provider: 'spawn', log })
}

const NODE = { id: 'n1', type: 'session', config: {} }
const INPUT = { prompt: 'hi' }
const SCOPE = { parentAgent: makeParent(), runId: 'R-depth', attempt: 1 }

test('[T-2/depth] ① provider 有 depthLimit + resolveMaxDepth=5 → startActivation 收到顶层 maxDepth===5', async () => {
  const subagents = makeSubagents({
    resolveMaxDepth: () => 5,
    getProvider: () => ({ capabilities: { depthLimit: true } }),
  })
  const result = await makeExecutor(subagents).run(NODE, INPUT, SCOPE)
  assert.equal(result.error, undefined, JSON.stringify(result))
  assert.equal(subagents.calls.length, 1)
  assert.equal(subagents.calls[0].maxDepth, 5, '有能力守卫时应注入 profile 深度（rc.3 顶层 maxDepth）')
  assert.equal(subagents.calls[0].parent, SCOPE.parentAgent, 'rc.3 扁平 spec：parent 必须在顶层')
})

test('[T-2/depth] ② resolveMaxDepth 缺失 → spec 无 maxDepth（不崩）', async () => {
  const subagents = makeSubagents({ getProvider: () => ({ capabilities: { depthLimit: true } }) })
  const result = await makeExecutor(subagents).run(NODE, INPUT, SCOPE)
  assert.equal(result.error, undefined, JSON.stringify(result))
  assert.equal(subagents.calls.length, 1)
  assert.equal('maxDepth' in subagents.calls[0], false, '无 profile 深度时不得注入 maxDepth')
})

test('[T-2/depth] ② resolveMaxDepth 抛错 → spec 无 maxDepth（不崩，容错）', async () => {
  const subagents = makeSubagents({
    resolveMaxDepth: () => {
      throw new Error('profile resolveMaxDepth boom')
    },
    getProvider: () => ({ capabilities: { depthLimit: true } }),
  })
  const result = await makeExecutor(subagents).run(NODE, INPUT, SCOPE)
  assert.equal(result.error, undefined, JSON.stringify(result))
  assert.equal(subagents.calls.length, 1)
  assert.equal('maxDepth' in subagents.calls[0], false, 'resolveMaxDepth 抛错须容错为 undefined')
})

test('[T-2/depth] ③ provider 无 depthLimit → spec 无 maxDepth + 可见降级告警日志', async () => {
  const logs = []
  const subagents = makeSubagents({
    resolveMaxDepth: () => 5,
    getProvider: () => ({ capabilities: {} }),
  })
  const result = await makeExecutor(subagents, (message) => logs.push(message)).run(NODE, INPUT, SCOPE)
  assert.equal(result.error, undefined, JSON.stringify(result))
  assert.equal(subagents.calls.length, 1)
  assert.equal('maxDepth' in subagents.calls[0], false, '无 depthLimit 能力时不得注入 maxDepth（否则 UNSUPPORTED_CAPABILITY）')
  assert.ok(
    logs.some((message) => message.includes('未注入') && message.includes('depthLimit')),
    `必须有可见降级日志（非静默）：${JSON.stringify(logs)}`,
  )
})

// —— GLM 复核补强：getProvider 缺失 → 保守不传（契约 T-2.5）——

test('[T-2/depth] ③ getProvider 缺失 → 保守不注入 maxDepth（不崩、可见降级日志）', async () => {
  const logs = []
  const subagents = makeSubagents({ resolveMaxDepth: () => 5 }) // 不提供 getProvider
  const result = await makeExecutor(subagents, (message) => logs.push(message)).run(NODE, INPUT, SCOPE)
  assert.equal(result.error, undefined, JSON.stringify(result))
  assert.equal(subagents.calls.length, 1)
  assert.equal('maxDepth' in subagents.calls[0], false, 'getProvider 缺失时保守不注入 maxDepth')
  assert.ok(
    logs.some((message) => message.includes('未注入')),
    `必须有可见降级日志（非静默）：${JSON.stringify(logs)}`,
  )
})

test('[T-2/depth] ④ startActivation 抛 SubagentDepthError → E_SESSION_DEPTH_EXCEEDED（含 attemptedDepth/maxDepth）', async () => {
  const subagents = makeSubagents({
    resolveMaxDepth: () => 5,
    getProvider: () => ({ capabilities: { depthLimit: true } }),
    startActivation: () => {
      const error = new Error('max depth exceeded')
      error.name = 'SubagentDepthError'
      error.attemptedDepth = 6
      error.maxDepth = 5
      throw error
    },
  })
  const result = await makeExecutor(subagents).run(NODE, INPUT, SCOPE)
  assert.equal(result.error?.code, 'E_SESSION_DEPTH_EXCEEDED', JSON.stringify(result))
  assert.ok(result.error.message.includes('attemptedDepth=6'), 'message 必须含 attemptedDepth')
  assert.ok(result.error.message.includes('maxDepth=5'), 'message 必须含 maxDepth')
})

test('[T-2/depth] ⑤ 其他错误仍映射 E_SESSION_START_FAILED（回归，映射不变）', async () => {
  const subagents = makeSubagents({
    resolveMaxDepth: () => 5,
    getProvider: () => ({ capabilities: { depthLimit: true } }),
    startActivation: () => {
      throw new Error('some unrelated activation failure')
    },
  })
  const result = await makeExecutor(subagents).run(NODE, INPUT, SCOPE)
  assert.equal(result.error?.code, 'E_SESSION_START_FAILED')
})

test('[T-2/depth] ⑤ ACTIVATION_LIMIT_REACHED 仍映射 E_SESSION_UNAVAILABLE（回归，映射不变）', async () => {
  const subagents = makeSubagents({
    resolveMaxDepth: () => 5,
    getProvider: () => ({ capabilities: { depthLimit: true } }),
    startActivation: () => {
      const error = new Error('activation limit reached')
      error.code = 'ACTIVATION_LIMIT_REACHED'
      throw error
    },
  })
  const result = await makeExecutor(subagents).run(NODE, INPUT, SCOPE)
  assert.equal(result.error?.code, 'E_SESSION_UNAVAILABLE')
})
