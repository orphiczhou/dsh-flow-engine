/**
 * 引擎核心用例：调度 / 数据流 / 分支 / join / 门禁 / 失败策略 / 超时取消 / 预算 / 确定性 / loop 预留。
 * 对应 docs/05 验收表：A7–A20'（纯内核部分，状态枚举为小写，映射见 README）。
 */

import test from 'node:test'
import assert from 'node:assert/strict'

import {
  FakeSessionExecutor,
  FlowEngine,
  VirtualClock,
  createMemoryJournal,
  validateFlowDefinition,
} from '../index.js'
import {
  flowDef,
  sessionNode,
  linearSessionFlow,
  branchFlow,
  parallelJoinFlow,
  runFlow,
  eventTypes,
  nodeEventTypes,
} from './helpers.mjs'

test('[A7] 线性 3 节点：执行顺序稳定、数据流注入、end 收口', async () => {
  const fake = new FakeSessionExecutor({
    defaultBehavior: (args) => ({
      kind: 'ok',
      output: { node: args.node.id, got: args.input },
    }),
  })
  const flow = linearSessionFlow({ count: 3 })
  // n2 读取 n1 的原始输出（输入注入语义）
  flow.nodes[2].io.inputs = { previous: '@nodes.n1.output.node' }
  const { result } = await runFlow(flow, { executor: fake, runId: 'linear-1' })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.deepEqual(fake.calls().map((call) => call.nodeId), ['n1', 'n2', 'n3'])
  assert.equal(result.nodes.n1.status, 'succeeded')
  assert.equal(result.nodes.n2.attempts, 1)
  // n2 的输入确实来自 n1 输出
  const n2Call = fake.calls().find((call) => call.nodeId === 'n2')
  assert.equal(n2Call.input.previous, 'n1')
  // end 收口到 n3 的输出
  assert.equal(result.result.lastNode, 'n3')
  assert.equal(result.result.final.node, 'n3')
  // journal 序列：node/start → node/spawned → node/settled → 出边 edge/selected 成对出现
  assert.deepEqual(nodeEventTypes(result, 'n1'), ['node/start', 'node/spawned', 'node/settled', 'edge/selected'])
  assert.ok(eventTypes(result).includes('run/ended'))
  assert.deepEqual(nodeEventTypes(result, 'end'), ['node/start', 'node/settled'])
})

test('[A8] 条件分支 true：只执行 b1，b2 skipped，edge/selected 落账', async () => {
  const flow = branchFlow({ test: { gt: ['@vars.x', 0] } })
  const fake = new FakeSessionExecutor({ defaultBehavior: (args) => ({ kind: 'ok', output: { node: args.node.id } }) })
  const { result } = await runFlow(flow, { executor: fake, variables: { x: 1 } })
  assert.equal(result.status, 'succeeded')
  assert.equal(result.nodes.b1.status, 'succeeded')
  assert.equal(result.nodes.b2.status, 'skipped')
  assert.deepEqual(fake.calls().map((call) => call.nodeId), ['b1'])
  const selected = result.events.filter((event) => event.type === 'edge/selected').map((event) => event.payload)
  assert.ok(selected.some((item) => item.from === 'check' && item.to === 'b1' && item.selected === true))
  assert.ok(selected.some((item) => item.from === 'check' && item.to === 'b2' && item.selected === false))
  assert.equal(result.result.branch, 'b1')
})

test('[A9] 条件分支 false：只执行 b2，b1 skipped', async () => {
  const flow = branchFlow({ test: { gt: ['@vars.x', 0] } })
  const fake = new FakeSessionExecutor({ defaultBehavior: (args) => ({ kind: 'ok', output: { node: args.node.id } }) })
  const { result } = await runFlow(flow, { executor: fake, variables: { x: -1 } })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(result.nodes.b2.status, 'succeeded')
  assert.equal(result.nodes.b1.status, 'skipped')
  assert.deepEqual(fake.calls().map((call) => call.nodeId), ['b2'])
  assert.equal(result.result.branch, 'b2')
})

test('[A10] 出边 when 全不成立 + onNoMatch=fail → run FAILED E_EDGE_NO_MATCH', async () => {
  const flow = flowDef({
    id: 'no-match',
    variables: { x: 0 },
    defaults: { onNoMatch: 'fail' },
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      { id: 'check', type: 'condition', title: 'check', config: { test: { gt: ['@vars.x', 100] } } },
      sessionNode('a'),
      sessionNode('b'),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'check' },
      { from: 'check', to: 'a', when: '@nodes.check.output.result' },
      { from: 'check', to: 'b', when: '@nodes.check.output.result' },
      { from: 'a', to: 'end' },
      { from: 'b', to: 'end' },
    ],
  })
  const { result } = await runFlow(flow, { variables: { x: 0 } })
  assert.equal(result.status, 'failed')
  assert.equal(result.error.code, 'E_EDGE_NO_MATCH')
  assert.equal(result.nodes.check.status, 'succeeded') // 节点本身已成功，失败属 run 级
  assert.equal(result.nodes.a.status, 'pending')
})

test('[A15] 输出 schema 校验失败 → 节点失败、run FAILED、下游不执行', async () => {
  const flow = linearSessionFlow({ count: 2 })
  flow.nodes[1].config.outputSchema = {
    type: 'object',
    required: ['text'],
    properties: { text: { type: 'string' } },
  }
  const fake = new FakeSessionExecutor({ defaultBehavior: { kind: 'ok', output: { wrong: true } } })
  const { result } = await runFlow(flow, { executor: fake })
  assert.equal(result.status, 'failed')
  assert.equal(result.error.code, 'E_GATE_OUTPUT_SCHEMA')
  assert.equal(result.nodes.n1.status, 'failed')
  assert.equal(result.nodes.n2.status, 'pending')
  assert.equal(fake.calls().length, 1)
  const violations = result.error.details?.violations ?? []
  assert.ok(violations.some((item) => item.keyword === 'required'))
})

test('[A17] 可重试失败 → 第 2 次成功：attempt 序列 [1,2]、run SUCCEEDED', async () => {
  const flow = linearSessionFlow({ count: 1 })
  flow.nodes[1].config.retry = { max: 1, backoffMs: 0 }
  const fake = new FakeSessionExecutor({
    behaviors: {
      n1: [
        { kind: 'error', code: 'E_OUTPUT_INVALID', message: '第一次输出不合法' },
        { kind: 'ok', output: { text: 'ok' } },
      ],
    },
  })
  const { result } = await runFlow(flow, { executor: fake })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.deepEqual(fake.calls().map((call) => call.attempt), [1, 2])
  assert.equal(result.nodes.n1.attempts, 2)
  assert.ok(eventTypes(result).includes('node/retry'))
  const retries = result.events.filter((event) => event.type === 'node/retry')
  assert.equal(retries.length, 1)
})

test('[A20\'] 重试耗尽 → run FAILED，错误码透传 OUTPUT_INVALID，执行次数 = 1 + max', async () => {
  const flow = linearSessionFlow({ count: 1 })
  flow.nodes[1].config.retry = { max: 1, backoffMs: 0 }
  const fake = new FakeSessionExecutor({ defaultBehavior: { kind: 'error', code: 'E_OUTPUT_INVALID', message: '始终非法' } })
  const { result } = await runFlow(flow, { executor: fake })
  assert.equal(result.status, 'failed')
  assert.equal(result.error.code, 'E_OUTPUT_INVALID')
  assert.equal(fake.calls().length, 2)
  assert.equal(result.nodes.n1.attempts, 2)
})

test('[A16] 失败标记 retryable:false → 只执行 1 次（即使声明了 retry）', async () => {
  const flow = linearSessionFlow({ count: 1 })
  flow.nodes[1].config.retry = { max: 2, backoffMs: 0 }
  const fake = new FakeSessionExecutor({
    defaultBehavior: { kind: 'error', code: 'E_SESSION_FAILED', message: '不可重试', retryable: false },
  })
  const { result } = await runFlow(flow, { executor: fake })
  assert.equal(result.status, 'failed')
  assert.equal(result.error.code, 'E_SESSION_FAILED')
  assert.equal(fake.calls().length, 1, 'retryable:false 不得重试')
})

test('[A32] 背压 ACTIVATION_LIMIT_REACHED：前 2 次失败不算失败，退避后重试成功', async () => {
  const flow = linearSessionFlow({ count: 1 })
  const fake = new FakeSessionExecutor({
    behaviors: {
      n1: [
        { kind: 'throw', code: 'ACTIVATION_LIMIT_REACHED', message: '会话容量不足' },
        { kind: 'throw', code: 'ACTIVATION_LIMIT_REACHED', message: '会话容量不足' },
        { kind: 'ok', output: { text: 'ok' } },
      ],
    },
  })
  const { result } = await runFlow(flow, { executor: fake })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(fake.calls().length, 3)
  assert.equal(result.nodes.n1.attempts, 3)
  // 背压不写 node/settled failed（不算失败），只有 node/retry
  const settledEvents = result.events.filter((event) => event.type === 'node/settled' && event.nodeId === 'n1')
  assert.equal(settledEvents.length, 1)
  assert.equal(settledEvents[0].payload.status, 'succeeded')
})

test('[A31] run 墙钟硬截止：节点卡住时 abort → run FAILED(E_GATE_BUDGET_DURATION)，节点 failed', async () => {
  const flow = flowDef({
    id: 'run-timeout',
    variables: {},
    budgets: { maxWallClockMs: 60 },
    nodes: [
      { id: 'start', type: 'start' },
      {
        id: 'stuck',
        type: 'session',
        config: { executor: 'default', timeoutMs: 5000 },
        io: { inputs: {}, outputs: {}, setVariables: {} },
      },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'stuck' },
      { from: 'stuck', to: 'end' },
    ],
  })
  const fake = new FakeSessionExecutor({ defaultBehavior: { kind: 'hang' } })
  const { result } = await runFlow(flow, {
    executor: fake,
    engineOptions: { clock: { now: () => Date.now(), sleep: async () => {} } },
  })
  assert.equal(result.status, 'failed')
  assert.equal(result.error.code, 'E_GATE_BUDGET_DURATION')
  assert.equal(result.nodes.stuck.status, 'failed')
  assert.equal(result.nodes.stuck.error.code, 'E_GATE_BUDGET_DURATION')
})

test('失败策略 continue-null：节点 failed 但 run 继续（completed_with_errors），下游拿到 null', async () => {
  const flow = linearSessionFlow({ count: 2 })
  flow.nodes[1].config.onError = 'continue-null'
  const fake = new FakeSessionExecutor({
    behaviors: {
      n1: { kind: 'throw', code: 'E_SESSION_BOOM', message: '会话炸了' },
      n2: { kind: 'ok', output: { text: 'downstream' } },
    },
  })
  const { result } = await runFlow(flow, { executor: fake })
  assert.equal(result.status, 'completed_with_errors')
  assert.equal(result.nodes.n1.status, 'failed')
  // 上游执行器错误码透传（与 docs/05 A16 一致：run.error.code 保留 SESSION_FAILED 一类上游码）
  assert.equal(result.nodes.n1.error.code, 'E_SESSION_BOOM')
  assert.equal(result.nodes.n2.status, 'succeeded')
  assert.deepEqual(fake.calls().map((call) => call.nodeId), ['n1', 'n2'])
})

test('[A18] 执行器永不 settle → E_NODE_TIMEOUT，run FAILED', async () => {
  const flow = linearSessionFlow({ count: 1 })
  flow.nodes[1].config.timeoutMs = 20
  const fake = new FakeSessionExecutor({ defaultBehavior: { kind: 'hang' } })
  const { result } = await runFlow(flow, { executor: fake })
  assert.equal(result.status, 'failed')
  assert.equal(result.error.code, 'E_NODE_TIMEOUT')
  assert.equal(result.nodes.n1.status, 'failed')
})

test('外部 AbortSignal 取消 → run CANCELLED，不再执行后续节点', async () => {
  const flow = linearSessionFlow({ count: 3 })
  const controller = new AbortController()
  const fake = new FakeSessionExecutor({
    defaultBehavior: (args) => ({ kind: 'ok', output: { node: args.node.id } }),
  })
  const { result } = await runFlow(flow, {
    executor: fake,
    signal: controller.signal,
    hooks: {
      afterNodeSettled: (nodeId) => {
        if (nodeId === 'n1') controller.abort('test-cancel')
      },
    },
  })
  assert.equal(result.status, 'cancelled')
  assert.equal(result.error.code, 'E_RUN_CANCELLED')
  assert.deepEqual(fake.calls().map((call) => call.nodeId), ['n1'])
})

test('engine.cancel() 中断在跑节点 → run CANCELLED', async () => {
  const flow = linearSessionFlow({ count: 2 })
  const fake = new FakeSessionExecutor({ defaultBehavior: { kind: 'hang' } })
  const { flow: compiledFlow, graph } = validateFlowDefinition(flow)
  const engine = new FlowEngine({ executors: { default: fake, session: fake }, clock: new VirtualClock(0) })
  const journal = createMemoryJournal({ runId: 'cancel-run' })
  setTimeout(() => engine.cancel('外部取消'), 15)
  const result = await engine.run({ flow: compiledFlow, graph, rawDsl: flow }, { runId: 'cancel-run', journal })
  assert.equal(result.status, 'cancelled')
  assert.equal(result.error.code, 'E_RUN_CANCELLED')
})

test('[A5/门禁] 必填变量缺失 → E_GATE_REQUIRED_VAR，节点不执行', async () => {
  const flow = flowDef({
    id: 'required-var',
    variables: {},
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('x', { config: { requireVars: ['topic'] } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'x' },
      { from: 'x', to: 'end' },
    ],
  })
  const fake = new FakeSessionExecutor()
  const { result } = await runFlow(flow, { executor: fake })
  assert.equal(result.status, 'failed')
  assert.equal(result.error.code, 'E_GATE_REQUIRED_VAR')
  assert.equal(fake.calls().length, 0)
})

test('[A4/预算] 节点执行次数超预算 → E_GATE_BUDGET_NODES，立即停止', async () => {
  const flow = linearSessionFlow({ count: 3 })
  flow.budgets = { maxNodeExecutions: 2 }
  const fake = new FakeSessionExecutor({ defaultBehavior: (args) => ({ kind: 'ok', output: { node: args.node.id } }) })
  const { result } = await runFlow(flow, { executor: fake })
  assert.equal(result.status, 'failed')
  assert.equal(result.error.code, 'E_GATE_BUDGET_NODES')
  assert.ok(fake.calls().length <= 2)
})

test('重试次数超预算 → E_GATE_BUDGET_RETRIES', async () => {
  const flow = linearSessionFlow({ count: 1 })
  flow.budgets = { maxRetriesTotal: 1 }
  flow.nodes[1].config.retry = { max: 5, backoffMs: 0 }
  const fake = new FakeSessionExecutor({ defaultBehavior: { kind: 'error', code: 'E_OUTPUT_INVALID', message: '总是失败' } })
  const { result } = await runFlow(flow, { executor: fake })
  assert.equal(result.status, 'failed')
  assert.equal(result.error.code, 'E_GATE_BUDGET_RETRIES')
  assert.equal(fake.calls().length, 2)
})

test('[A31/预算] 总耗时超预算 → E_GATE_BUDGET_DURATION', async () => {
  const flow = linearSessionFlow({ count: 2 })
  flow.budgets = { maxWallClockMs: 50 }
  const clock = new VirtualClock(0, { stepMs: 100 })
  const fake = new FakeSessionExecutor({ defaultBehavior: { kind: 'ok', output: {} } })
  const { result } = await runFlow(flow, { executor: fake, clock })
  assert.equal(result.status, 'failed')
  assert.equal(result.error.code, 'E_GATE_BUDGET_DURATION')
})

test('[A13/loop] loop 节点：maxIterations 默认 20，声明 times 超限 → 编译期拒绝；执行 → UNSUPPORTED', async () => {
  const baseLoopFlow = (loopConfig) =>
    flowDef({
      id: 'loop-flow',
      nodes: [
        { id: 'start', type: 'start', title: 'start' },
        { id: 'loop', type: 'loop', title: 'loop', config: loopConfig },
        { id: 'end', type: 'end', title: 'end' },
      ],
      edges: [
        { from: 'start', to: 'loop' },
        { from: 'loop', to: 'end' },
      ],
    })
  const { compile } = await import('../index.js')
  const tooMany = compile(baseLoopFlow({ times: 25 }))
  assert.equal(tooMany.ok, false)
  assert.ok(tooMany.violations.some((item) => item.message.includes('LOOP_LIMIT') || item.code === 'CONFIG_INVALID'))
  const okCompile = compile(baseLoopFlow({ times: 3 }))
  assert.equal(okCompile.ok, true)
  assert.equal(okCompile.flow.nodes[1].config.maxIterations, 20)
  const fake = new FakeSessionExecutor()
  const { result } = await runFlow(baseLoopFlow({}), { executor: fake })
  assert.equal(result.status, 'failed')
  assert.equal(result.error.code, 'E_NODE_UNSUPPORTED')
})

test('未注册执行器 → E_NODE_EXECUTOR_MISSING', async () => {
  const flow = flowDef({
    id: 'missing-executor',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('s', { config: { executor: 'dsh-session' } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 's' },
      { from: 's', to: 'end' },
    ],
  })
  const { result } = await runFlow(flow, {})
  assert.equal(result.status, 'failed')
  assert.equal(result.error.code, 'E_NODE_EXECUTOR_MISSING')
})

test('[A11/join] 并行分支 + all-join：两个分支都完成后 join 才执行', async () => {
  const flow = parallelJoinFlow()
  const fake = new FakeSessionExecutor({
    defaultBehavior: (args) => ({ kind: 'ok', output: { node: args.node.id } }),
  })
  const { result } = await runFlow(flow, { executor: fake })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.deepEqual(fake.calls().map((call) => call.nodeId), ['p1', 'p2'])
  assert.equal(result.nodes.merge.status, 'succeeded')
  assert.deepEqual(result.result.joined, { left: { node: 'p1' }, right: { node: 'p2' } })
  const mergeStartIndex = result.events.findIndex((event) => event.type === 'node/start' && event.nodeId === 'merge')
  const lastBranchSettle = Math.max(
    result.events.findIndex((event) => event.type === 'node/settled' && event.nodeId === 'p1'),
    result.events.findIndex((event) => event.type === 'node/settled' && event.nodeId === 'p2'),
  )
  assert.ok(mergeStartIndex > lastBranchSettle, 'join 必须在全部分支终态之后才开始')
})

test('all-join 有入边未选中 → join skipped（strict all 语义）', async () => {
  const flow = flowDef({
    id: 'join-skip',
    variables: { x: 1 },
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      { id: 'check', type: 'condition', title: 'check', config: { test: { gt: ['@vars.x', 0] } } },
      sessionNode('yes', { outputs: { out: '@result' } }),
      sessionNode('no', { outputs: { out: '@result' } }),
      { id: 'merge', type: 'join', title: 'merge', config: { mode: 'all' }, io: { inputs: { yes: '@nodes.yes.outputs.out', no: '@nodes.no.outputs.out' } } },
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'check' },
      { from: 'check', to: 'yes', when: '@nodes.check.output.result' },
      { from: 'check', to: 'no', when: { not: '@nodes.check.output.result' } },
      { from: 'yes', to: 'merge' },
      { from: 'no', to: 'merge' },
      { from: 'merge', to: 'end' },
    ],
  })
  const fake = new FakeSessionExecutor({ defaultBehavior: (args) => ({ kind: 'ok', output: { node: args.node.id } }) })
  const { result } = await runFlow(flow, { executor: fake })
  assert.equal(result.nodes.yes.status, 'succeeded')
  assert.equal(result.nodes.no.status, 'skipped')
  assert.equal(result.nodes.merge.status, 'skipped')
  assert.equal(result.nodes.end.status, 'skipped')
  assert.equal(result.status, 'succeeded')
})

test('code 节点：受限表达式与内置函数，未知函数 fail-closed', async () => {
  const flow = flowDef({
    id: 'code-flow',
    variables: { topic: 'abc' },
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      {
        id: 'upper',
        type: 'code',
        title: 'upper',
        config: { fn: { name: 'upper', args: ['@vars.topic'] } },
        io: { outputs: { text: '@result.result' } },
      },
      {
        id: 'end',
        type: 'end',
        title: 'end',
        config: { value: { obj: { text: '@nodes.upper.outputs.text' } } },
      },
    ],
    edges: [
      { from: 'start', to: 'upper' },
      { from: 'upper', to: 'end' },
    ],
  })
  const { result } = await runFlow(flow)
  assert.equal(result.status, 'succeeded')
  assert.equal(result.result.text, 'ABC')

  flow.nodes[1].config = { fn: { name: 'no_such_fn', args: [] } }
  const { result: failed } = await runFlow(flow)
  assert.equal(failed.status, 'failed')
  assert.equal(failed.error.code, 'E_EXPR_UNKNOWN_FN')
})

test('[确定性] 同输入同结果：事件序列与 journal 记录逐字节一致', async () => {
  const flow = parallelJoinFlow()
  const runOnce = async () => {
    const fake = new FakeSessionExecutor({
      defaultBehavior: (args) => ({ kind: 'ok', output: { node: args.node.id, attempt: args.attempt } }),
    })
    const clock = new VirtualClock(1000, { stepMs: 1 })
    const { result } = await runFlow(flow, { executor: fake, clock, runId: 'same-run-id' })
    return result
  }
  const first = await runOnce()
  const second = await runOnce()
  const normalize = (result) =>
    result.events.map((event) => ({ type: event.type, nodeId: event.nodeId, payload: event.payload, ts: event.ts }))
  assert.deepEqual(normalize(first), normalize(second), '事件序列（含虚拟时钟时间戳）必须一致')
  assert.equal(first.status, second.status)
  assert.deepEqual(first.result, second.result)
})

test('[A14] 边条件求值失败不崩溃：journal expr/error + 视为未选中 + run 软失败', async () => {
  const flow = flowDef({
    id: 'expr-error',
    variables: { container: 123 },
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      { id: 'a', type: 'code', title: 'a', config: { expr: { literal: 1 } } },
      sessionNode('b'),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'a' },
      // in 的第二参数期望数组/字符串/对象，运行期给数字 → 求值抛 E_EXPR_INVALID
      { from: 'a', to: 'b', when: { in: ['@nodes.a.output.result', '@vars.container'] } },
      // 默认路径：无条件边，保证 run 不因 onNoMatch 而整体失败
      { from: 'a', to: 'end' },
      { from: 'b', to: 'end' },
    ],
  })
  // 变量 container 已声明，但运行期值不是数组/字符串/对象 → in 算子求值抛错
  const fake = new FakeSessionExecutor()
  const { result } = await runFlow(flow, { executor: fake })
  assert.equal(result.status, 'completed_with_errors')
  assert.equal(result.nodes.a.status, 'succeeded')
  assert.equal(result.nodes.b.status, 'skipped')
  assert.ok(eventTypes(result).includes('expr/error'))
  const exprEvents = result.events.filter((event) => event.type === 'expr/error')
  assert.equal(exprEvents.length, 1)
  assert.ok(exprEvents[0].payload.reason.length > 0)
})

test('事件可订阅：onAny 收到完整生命周期序列', async () => {
  const flow = linearSessionFlow({ count: 1 })
  const fake = new FakeSessionExecutor({ defaultBehavior: (args) => ({ kind: 'ok', output: { node: args.node.id } }) })
  const engine = new FlowEngine({ executors: { default: fake, session: fake }, clock: new VirtualClock(0) })
  const seen = []
  engine.onAny((event) => seen.push(event.type))
  const journal = createMemoryJournal({ runId: 'events-run' })
  await engine.run(flow, { runId: 'events-run', journal })
  assert.ok(seen.length > 0)
  assert.ok(seen.includes('run/created'))
  assert.ok(seen.includes('node/start'))
  assert.ok(seen.includes('node/settled'))
  assert.ok(seen.includes('run/ended'))
})
