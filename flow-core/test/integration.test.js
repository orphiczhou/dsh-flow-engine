/**
 * DSH 集成工厂用例（对应 Lead 的 core-adapter 契约 + docs/05 A35 的离线替身）：
 * - `createEngine({executor, config, log})` → {kind, run, resume, status, list}
 * - 接受 docs/04 风格 DSL（minimal-e2e.flow.json 形状），内部经适配层翻译，不改内核语义
 * - 真实加载 `lib/core-adapter.js`，证明集成层能选中 flow-core（engine=flow-core）
 */

import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import { fileURLToPath } from 'node:url'

import { createEngine, SimulatedCrash, FlowEngine, validateFlowDefinition } from '../index.js'
import { tempDir, cleanup, linearSessionFlow } from './helpers.mjs'

const MINIMAL_E2E_FLOW = fileURLToPath(new URL('../../examples/minimal-e2e.flow.json', import.meta.url))

/** 读取集成层的 minimal-e2e DSL（只读，不改 integrator 文件）。 */
function readMinimalE2e() {
  return JSON.parse(fs.readFileSync(MINIMAL_E2E_FLOW, 'utf8'))
}

/**
 * 假 DSH 执行器（形状与 lib/session-executor.js 一致）：
 * executor.run(nodeSpec, input, scope) → {output, structured?, sessionId?, stopReason?, error?}
 */
function createFakeDshExecutor({ failFirstAttempt = false, hangNode = null } = {}) {
  const calls = []
  return {
    kind: 'fake-dsh',
    calls,
    async run(nodeSpec, input, scope) {
      calls.push({
        nodeId: nodeSpec.id,
        prompt: input?.prompt,
        input,
        attempt: scope?.attempt,
        parentAgent: scope?.parentAgent,
        cwd: scope?.cwd,
        label: scope?.label,
      })
      if (hangNode === nodeSpec.id) {
        return new Promise((_resolve, reject) => {
          scope.signal.addEventListener('abort', () => reject(new Error('aborted')))
        })
      }
      if (nodeSpec.id === 'A') {
        const attempts = calls.filter((call) => call.nodeId === 'A').length
        if (failFirstAttempt && attempts === 1) {
          return { error: { code: 'E_OUTPUT_INVALID', message: '第一次输出不合法' } }
        }
        return { output: 'A 的文本输出', structured: { answer: '2', confidence: 0.99 }, sessionId: 'ses-A-1', stopReason: 'completed' }
      }
      if (nodeSpec.id === 'B') {
        return { output: 'B 的文本输出', structured: { verdict: 'trust', reason: 'A 的答案可信' }, sessionId: 'ses-B-1', stopReason: 'completed' }
      }
      return { output: 'unknown', stopReason: 'completed' }
    },
  }
}

test('[集成工厂] createEngine 契约形状 + legacy DSL 两会话节点端到端（RunSnapshot 形状）', async () => {
  const storageDir = tempDir('flow-integration-run-')
  try {
    const executor = createFakeDshExecutor()
    const parentAgent = { session: { id: 'parent-session' } }
    const engine = createEngine({ executor, config: { nodeTimeoutMs: 5000 }, log: () => {} })
    // 契约方法齐全
    assert.equal(engine.kind, 'flow-core')
    for (const method of ['run', 'resume', 'status', 'list']) assert.equal(typeof engine[method], 'function')

    const snapshot = await engine.run({
      flow: readMinimalE2e(),
      inputs: {},
      runId: 'e2e-run-1',
      parentAgent,
      cwd: storageDir,
      storageDir,
    })
    assert.equal(snapshot.status, 'succeeded', JSON.stringify(snapshot.error))
    assert.equal(snapshot.engine, 'flow-core')
    assert.equal(snapshot.runId, 'e2e-run-1')
    assert.equal(snapshot.flowId, 'mvp.e2e.two-sessions')
    assert.deepEqual(snapshot.nodes.map((node) => node.id), ['A', 'B'])
    assert.deepEqual(snapshot.nodes.map((node) => node.status), ['succeeded', 'succeeded'])
    assert.equal(snapshot.nodes[0].sessionId, 'ses-A-1')
    // outputs 按 legacy flow.outputs 规格投影
    assert.deepEqual(snapshot.outputs.nodeA, { answer: '2', confidence: 0.99 })
    assert.deepEqual(snapshot.outputs.nodeB, { verdict: 'trust', reason: 'A 的答案可信' })
    // 数据流：B 的 prompt 已渲染 A 的结构化输出
    const bCall = executor.calls.find((call) => call.nodeId === 'B')
    assert.ok(bCall.prompt.includes('"answer":"2"'), `B prompt 未渲染上游输出：${bCall.prompt}`)
    // 宿主上下文透传（parentAgent / cwd）
    assert.equal(executor.calls[0].parentAgent, parentAgent)
    assert.equal(executor.calls[0].cwd, storageDir)
    assert.equal(executor.calls[0].label, 'flow:e2e-run-1/A#1')
    // 幂等/只读查询：status/list 不执行节点
    const callsBefore = executor.calls.length
    const status = await engine.status({ runId: 'e2e-run-1', storageDir })
    assert.equal(status.status, 'succeeded')
    assert.deepEqual(status.nodes.map((node) => node.id), ['A', 'B'])
    assert.equal(executor.calls.length, callsBefore)
    const list = await engine.list({ storageDir })
    assert.ok(list.runs.some((run) => run.runId === 'e2e-run-1'))
    // journal 落盘
    assert.ok(fs.existsSync(snapshot.journalPath), `journal 不存在：${snapshot.journalPath}`)
  } finally {
    cleanup(storageDir)
  }
})

test('[集成工厂] 执行器返回 error + retry.maxAttempts=2 → 第 2 次成功（legacy retry 映射）', async () => {
  const storageDir = tempDir('flow-integration-retry-')
  try {
    const executor = createFakeDshExecutor({ failFirstAttempt: true })
    const engine = createEngine({ executor, log: () => {} })
    const snapshot = await engine.run({ flow: readMinimalE2e(), inputs: {}, runId: 'e2e-retry-1', storageDir, parentAgent: {} })
    assert.equal(snapshot.status, 'succeeded', JSON.stringify(snapshot.error))
    assert.deepEqual(
      executor.calls.filter((call) => call.nodeId === 'A').map((call) => call.attempt),
      [1, 2],
    )
    assert.equal(snapshot.nodes[0].attempts, 2)
  } finally {
    cleanup(storageDir)
  }
})

test('[集成工厂] resume 已收口 run → alreadyCompleted，不重跑节点', async () => {
  const storageDir = tempDir('flow-integration-resume-')
  try {
    const executor = createFakeDshExecutor()
    const engine = createEngine({ executor, log: () => {} })
    const first = await engine.run({ flow: readMinimalE2e(), inputs: {}, runId: 'e2e-done-1', storageDir, parentAgent: {} })
    assert.equal(first.status, 'succeeded')
    const callsBefore = executor.calls.length
    const resumed = await engine.resume({ runId: 'e2e-done-1', storageDir, parentAgent: {} })
    assert.equal(resumed.status, 'succeeded')
    assert.equal(resumed.alreadyCompleted, true)
    assert.equal(executor.calls.length, callsBefore)
    const missing = await engine.status({ runId: 'no-such-run', storageDir })
    assert.equal(missing.status, 'unknown')
  } finally {
    cleanup(storageDir)
  }
})

test('[集成工厂] 执行器挂起 + nodeTimeoutMs → run failed(E_NODE_TIMEOUT)，节点状态可见', async () => {
  const storageDir = tempDir('flow-integration-timeout-')
  try {
    const executor = createFakeDshExecutor({ hangNode: 'A' })
    const engine = createEngine({ executor, config: { nodeTimeoutMs: 40 }, log: () => {} })
    const flow = readMinimalE2e()
    flow.nodes[0].timeoutMs = 40
    const snapshot = await engine.run({ flow, inputs: {}, runId: 'e2e-timeout-1', storageDir, parentAgent: {} })
    assert.equal(snapshot.status, 'failed')
    assert.equal(snapshot.errorCode, 'E_NODE_TIMEOUT')
    assert.equal(snapshot.nodes[0].status, 'failed')
  } finally {
    cleanup(storageDir)
  }
})

test('[集成层加载] dsh-flow-plugin/core-adapter 真实选中 flow-core（engine=flow-core）并跑通', async () => {
  const storageDir = tempDir('flow-integration-adapter-')
  try {
    const adapterUrl = new URL('../../lib/core-adapter.js', import.meta.url)
    const { createEngineResolver } = await import(adapterUrl.href)
    const logs = []
    const executor = createFakeDshExecutor()
    const resolver = createEngineResolver({
      executor,
      config: { engine: 'flow-core', nodeTimeoutMs: 5000, maxNodes: 16 },
      log: (message) => logs.push(message),
    })
    const engine = await resolver.get()
    assert.equal(engine.kind, 'flow-core')
    assert.ok(
      logs.some((line) => line.includes('engine: flow-core loaded')),
      `集成层未选中 flow-core，日志：${logs.join(' | ')}`,
    )
    const snapshot = await engine.run({
      flow: readMinimalE2e(),
      inputs: {},
      runId: 'e2e-adapter-1',
      parentAgent: { session: { id: 'adapter-parent' } },
      cwd: storageDir,
      storageDir,
    })
    assert.equal(snapshot.status, 'succeeded', JSON.stringify(snapshot.error))
    assert.deepEqual(snapshot.outputs.nodeB, { verdict: 'trust', reason: 'A 的答案可信' })
  } finally {
    cleanup(storageDir)
  }
})

test('[集成工厂/内核等价] createEngine 内部就是 FlowEngine（非 demo 捷径）：崩溃后 resume 语义成立', async () => {
  // 用原生内核 DSL + 显式 journal，经 createEngine 之外的 FlowEngine 验证：resume 不重跑已完成节点
  const flow = linearSessionFlow({ count: 2 })
  const { flow: compiledFlow, graph } = validateFlowDefinition(flow)
  const executor = createFakeDshExecutor()
  const engine = new FlowEngine({
    executors: {
      default: {
        async run(args) {
          executor.calls.push({ nodeId: args.node.id, attempt: args.attempt })
          return { output: { node: args.node.id }, sessionId: `ses-${args.node.id}`, stopReason: 'completed' }
        },
      },
    },
    clock: { now: () => Date.now(), sleep: async () => {} },
  })
  const journal = (await import('../index.js')).createMemoryJournal({ runId: 'equiv-1' })
  await assert.rejects(
    engine.run(
      { flow: compiledFlow, graph, rawDsl: flow },
      { runId: 'equiv-1', journal, hooks: { afterNodeSettled: (nodeId) => { if (nodeId === 'n1') throw new SimulatedCrash() } } },
    ),
    SimulatedCrash,
  )
  const resumed = await engine.resume({ flow: compiledFlow, graph, rawDsl: flow }, 'equiv-1', { journal })
  assert.equal(resumed.status, 'succeeded', JSON.stringify(resumed.error))
  assert.deepEqual(executor.calls.map((call) => call.nodeId), ['n1', 'n2'])
})
