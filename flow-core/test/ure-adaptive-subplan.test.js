/**
 * D-08（T-U35）自适应子计划（adaptive / dag_subplan_run）内核回归。
 *
 * 覆盖：
 *   [D-08-1] 成功路径：节点会话内 runAdaptiveSubplan → plan/opened{origin:'adaptive'} → 子帧执行 →
 *            plan/closed → 返回 {ok:true,status,planId,path,output}；run 仍成功；tree 带子计划条目。
 *   [D-08-2] 同节点会话连续两次调用 → seq 递增（planId `auto#1-1` / `auto#1-2`，path `/auto-1` / `/auto-2`）。
 *   [D-08-3] 计划校验失败（无 start/end 的 fragment）→ E_SUBPLAN_INVALID，且不落 plan/opened。
 *   [D-08-4] 子计划未声明变量 → E_SUBPLAN_INVALID（不落 plan/opened）。
 *   [D-08-5] 子计划失败 → 工具返回 {ok:false,status,error}，父节点 run 仍可成功。
 *   [D-08-6] 同一节点会话并发调用被拒绝（adaptiveInFlight 互斥）。
 *   [D-08-7] run 结束后调用方会话不再是活跃节点 → E_USAGE；非 adaptive 节点无该权限（由活跃上下文判定）。
 *
 * 夹具：真实 FlowEngine 内核 + 自定义执行器（节点内调用引擎控制面方法，不真起 DSH 会话）。
 */
import test from 'node:test'
import assert from 'node:assert/strict'
import { FlowEngine, validateFlowDefinition } from '../index.js'
import { createMemoryJournal } from '../src/journal.js'
import { JOURNAL_EVENT } from '../src/journal.js'
import { VirtualClock } from '../src/clock.js'
import { flowDef, sessionNode } from './m1-helpers.mjs'

const startNode = () => ({ id: 'start', type: 'start', title: 'start' })
const endNode = () => ({ id: 'end', type: 'end', title: 'end' })

function adaptiveChildPlan({ workerId = 'w', endValue, variables } = {}) {
  return flowDef({
    id: 'adaptive-child',
    ...(variables !== undefined ? { variables } : {}),
    nodes: [
      startNode(),
      sessionNode(workerId),
      { id: 'end', type: 'end', title: 'end', ...(endValue !== undefined ? { config: { value: endValue } } : {}) },
    ],
    edges: [
      { from: 'start', to: workerId },
      { from: workerId, to: 'end' },
    ],
  })
}

function rootDef({ nodeId = 'auto', share, timeoutMs, variables } = {}) {
  return flowDef({
    id: 'ure-adaptive-root',
    ...(variables !== undefined ? { variables } : {}),
    nodes: [
      startNode(),
      sessionNode(nodeId, {
        config: {
          subplan: { mode: 'adaptive', ...(share !== undefined ? { share } : {}) },
          ...(timeoutMs !== undefined ? { timeoutMs } : {}),
        },
      }),
      endNode(),
    ],
    edges: [
      { from: 'start', to: nodeId },
      { from: nodeId, to: 'end' },
    ],
  })
}

/** 可在节点内调用 runAdaptiveSubplan 的执行器。 */
class AdaptiveExecutor {
  constructor() {
    this.engine = null
    this.mode = 'ok'
    this.calls = []
    this.childGate = null
    this.childStarted = null
  }

  setEngine(engine) {
    this.engine = engine
  }

  reset(mode) {
    this.mode = mode
    this.calls = []
    this.childGate = null
    this.childStarted = null
  }

  async run(args) {
    const nodeId = args.node.id
    this.calls.push({
      nodeId,
      attempt: args.attempt,
      sessionId: args.ctx?.runId,
      parentAgent: args.ctx?.executorContext?.parentAgent ?? null,
      variables: args.ctx?.variables ?? null,
    })
    if (nodeId === 'w') {
      if (this.mode === 'child-fail') {
        return {
          sessionId: 'sess-w',
          stopReason: 'error',
          error: { code: 'E_SESSION_FAILED', message: 'child boom' },
        }
      }
      if (this.mode === 'hang-child') {
        return await new Promise((resolve) => {
          const finish = () => {
            resolve({
              sessionId: 'sess-w',
              stopReason: 'error',
              error: { code: 'E_NODE_CANCELLED', message: 'child aborted' },
            })
          }
          if (args.signal?.aborted) return finish()
          args.signal?.addEventListener('abort', finish, { once: true })
        })
      }
      if (this.mode === 'in-flight') {
        this.childStarted?.resolve()
        await this.childGate.promise
      }
      return { output: { from: 'w' }, sessionId: 'sess-w', stopReason: 'completed' }
    }
    if (nodeId === 'auto') {
      const sessionId = 'sess-auto'
      await args.ctx.onSpawned(sessionId)
      const request = {
        callerSessionId: sessionId,
        plan: adaptiveChildPlan(),
        vars: {},
        parentAgent: { session: { id: 'caller-parent' } },
      }
      if (this.mode === 'invalid-plan') {
        const fragment = { id: 'frag', dslVersion: '0.1', nodes: [sessionNode('only')], edges: [] }
        try {
          await this.engine.runAdaptiveSubplan(args.ctx.runId, { ...request, plan: fragment })
          return { output: { unexpected: true }, sessionId, stopReason: 'completed' }
        } catch (error) {
          return { output: { error: { code: error?.code, message: error?.message } }, sessionId, stopReason: 'completed' }
        }
      }
      if (this.mode === 'unknown-vars') {
        try {
          await this.engine.runAdaptiveSubplan(args.ctx.runId, { ...request, vars: { notDeclared: 1 } })
          return { output: { unexpected: true }, sessionId, stopReason: 'completed' }
        } catch (error) {
          return { output: { error: { code: error?.code, message: error?.message } }, sessionId, stopReason: 'completed' }
        }
      }
      if (this.mode === 'in-flight') {
        const first = this.engine.runAdaptiveSubplan(args.ctx.runId, request)
        await this.childStarted.promise
        let secondError = null
        try {
          await this.engine.runAdaptiveSubplan(args.ctx.runId, request)
        } catch (error) {
          secondError = { code: error?.code, message: error?.message }
        }
        this.childGate.resolve()
        const firstResult = await first
        return { output: { firstResult, secondError }, sessionId, stopReason: 'completed' }
      }
      if (this.mode === 'merged-vars') {
        const plan = adaptiveChildPlan({ variables: { inherited: 'd', override: 'd' } })
        const result = await this.engine.runAdaptiveSubplan(args.ctx.runId, { ...request, plan, vars: { override: 'r' } })
        return { output: { result }, sessionId, stopReason: 'completed' }
      }
      const verdict = this.engine.authorizeToolCall(args.ctx.runId, { tool: 'dag_subplan_run', sessionId })
      const result = await this.engine.runAdaptiveSubplan(args.ctx.runId, request)
      return { output: { result, verdict }, sessionId, stopReason: 'completed' }
    }
    // 其它节点（root end/未知）直接成功。
    return { output: { from: nodeId }, sessionId: `sess-${nodeId}`, stopReason: 'completed' }
  }
}

function makeHarness(def, { runId = 'r-adaptive' } = {}) {
  const compiled = validateFlowDefinition(def, { engineFace: 'dag' })
  const journal = createMemoryJournal({ runId, recordVersion: 2 })
  const exec = new AdaptiveExecutor()
  const engine = new FlowEngine({ executors: { default: exec, session: exec }, clock: new VirtualClock(0, 10) })
  exec.setEngine(engine)
  return { compiled, journal, engine, exec, runId }
}

const findEntry = (entries, event, predicate = () => true) =>
  entries.find((entry) => entry.event === event && predicate(entry)) ?? null
const allEntries = (entries, event) => entries.filter((entry) => entry.event === event)

// ---------------------------------------------------------------------------
// [D-08-1] 成功路径
// ---------------------------------------------------------------------------
test('[D-08-1] adaptive 节点调用 runAdaptiveSubplan 成功：plan/opened origin=adaptive、子帧收口、结果返回、tree 含子计划', { timeout: 60_000 }, async () => {
  const { compiled, journal, engine, exec, runId } = makeHarness(rootDef({ share: 0.5 }))
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded')
  assert.equal(result.nodes.auto.status, 'succeeded')

  const entries = journal.snapshot()
  const opened = findEntry(entries, JOURNAL_EVENT.PLAN_OPENED)
  const closed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED)
  assert.ok(opened, '须落 plan/opened')
  assert.ok(closed, '须落 plan/closed')
  assert.equal(opened.payload.origin, 'adaptive')
  assert.equal(opened.payload.path, '/auto-1')
  assert.equal(opened.payload.planId, 'auto#1-1')
  assert.equal(opened.payload.parentPath, '/')
  assert.equal(opened.payload.parentNodeId, 'auto')
  assert.equal(opened.payload.attempt, 1)
  assert.equal(opened.payload.share, 0.5)
  assert.deepEqual(opened.payload.toolsAllowed, [])
  assert.ok(Array.isArray(opened.payload.planNodes))
  assert.ok(opened.payload.planNodes.some((node) => node.id === 'w'))
  assert.equal(opened.payload.scopeSnapshot.share, 0.5)
  assert.equal(closed.payload.status, 'succeeded')
  assert.equal(closed.payload.path, '/auto-1')
  assert.equal(closed.payload.planId, 'auto#1-1')
  assert.equal(closed.payload.closedReason, 'completed')

  // 子层事件带 path/planId，父层节点也可读 tool 返回
  const autoSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'auto')
  assert.ok(autoSettled)
  assert.equal(autoSettled.payload.output.result.ok, true)
  assert.equal(autoSettled.payload.output.result.status, 'succeeded')
  assert.equal(autoSettled.payload.output.result.planId, 'auto#1-1')
  assert.equal(autoSettled.payload.output.result.path, '/auto-1')
  assert.ok(autoSettled.payload.output.result.output !== undefined, '子计划 end 值应返回给父节点')

  // 返回契约 tree 带子计划条目（origin adaptive 与 declared 同一树形状）
  assert.ok(Array.isArray(result.tree?.children))
  assert.equal(result.tree.children.length, 1)
  assert.equal(result.tree.children[0].path, '/auto-1')
  assert.equal(result.tree.children[0].status, 'succeeded')
  assert.deepEqual(result.tree.children[0].result, autoSettled.payload.output.result.output)
  assert.equal(autoSettled.payload.output.verdict.allowed, true, '活跃 adaptive 节点会话调用 dag_subplan_run 获豁免')
  const childWorkerCall = exec.calls.find((call) => call.nodeId === 'w')
  assert.ok(childWorkerCall, '子计划节点 w 应被执行')
  assert.deepEqual(childWorkerCall.parentAgent, { session: { id: 'caller-parent' } }, '子帧 parentAgent 改成调用节点会话 agent')
})

// ---------------------------------------------------------------------------
// [D-08-2] 同一节点连续两次调用 → seq 递增
// ---------------------------------------------------------------------------
test('[D-08-2] 同一节点两次 runAdaptiveSubplan：seq 递增，planId/path 各自唯一', { timeout: 60_000 }, async () => {
  const { compiled, journal, engine, exec, runId } = makeHarness(rootDef({ nodeId: 'auto', share: 0.5 }))
  // 用 mode 让 auto 调两次；这里复用 ok 分支执行两次需要在 executor 内部做，额外通过一个自定义 class 覆盖。
  class TwiceExecutor extends AdaptiveExecutor {
    async run(args) {
      if (args.node.id !== 'auto') return super.run(args)
      const sessionId = 'sess-auto'
      await args.ctx.onSpawned(sessionId)
      const request = {
        callerSessionId: sessionId,
        plan: adaptiveChildPlan(),
        vars: {},
        parentAgent: { session: { id: 'caller-parent' } },
      }
      const first = await this.engine.runAdaptiveSubplan(args.ctx.runId, request)
      const second = await this.engine.runAdaptiveSubplan(args.ctx.runId, request)
      return { output: { first, second }, sessionId, stopReason: 'completed' }
    }
  }
  const twice = new TwiceExecutor()
  const engine2 = new FlowEngine({ executors: { default: twice, session: twice }, clock: new VirtualClock(0, 10) })
  twice.setEngine(engine2)
  const result = await engine2.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded')
  const entries = journal.snapshot()
  const opened = allEntries(entries, JOURNAL_EVENT.PLAN_OPENED)
  assert.equal(opened.length, 2)
  assert.deepEqual(opened.map((e) => e.payload.planId), ['auto#1-1', 'auto#1-2'])
  assert.deepEqual(opened.map((e) => e.payload.path), ['/auto-1', '/auto-2'])
  const settled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'auto')
  assert.equal(settled.payload.output.first.planId, 'auto#1-1')
  assert.equal(settled.payload.output.second.planId, 'auto#1-2')
  assert.ok(exec.calls.length >= 0)
})

// ---------------------------------------------------------------------------
// [D-08-3] plan 校验失败 → E_SUBPLAN_INVALID，不落 plan/opened
// ---------------------------------------------------------------------------
test('[D-08-3] adaptive 子计划 fragment（无 start/end）→ E_SUBPLAN_INVALID 且零 plan/opened', { timeout: 60_000 }, async () => {
  const { compiled, journal, engine, exec, runId } = makeHarness(rootDef())
  exec.reset('invalid-plan')
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded')
  const entries = journal.snapshot()
  assert.equal(allEntries(entries, JOURNAL_EVENT.PLAN_OPENED).length, 0)
  const settled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'auto')
  assert.equal(settled.payload.output.error.code, 'E_SUBPLAN_INVALID')
  assert.match(settled.payload.output.error.message, /adaptive 子计划定义无效/)
})

// ---------------------------------------------------------------------------
// [D-08-4] 未声明变量 → E_SUBPLAN_INVALID
// ---------------------------------------------------------------------------
test('[D-08-4] adaptive 子计划传入未声明变量 → E_SUBPLAN_INVALID 且零 plan/opened', { timeout: 60_000 }, async () => {
  const { compiled, journal, engine, exec, runId } = makeHarness(rootDef())
  exec.reset('unknown-vars')
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded')
  const entries = journal.snapshot()
  assert.equal(allEntries(entries, JOURNAL_EVENT.PLAN_OPENED).length, 0)
  const settled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'auto')
  assert.equal(settled.payload.output.error.code, 'E_SUBPLAN_INVALID')
  assert.match(settled.payload.output.error.message, /未声明变量/)
})

// ---------------------------------------------------------------------------
// [D-08-5] 子计划失败：错误返回工具、父节点可继续
// ---------------------------------------------------------------------------
test('[D-08-5] adaptive 子计划失败返回 {ok:false,status,error}，不自动杀父 run', { timeout: 60_000 }, async () => {
  const { compiled, journal, engine, exec, runId } = makeHarness(rootDef())
  exec.reset('child-fail')
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded')
  const entries = journal.snapshot()
  const opened = findEntry(entries, JOURNAL_EVENT.PLAN_OPENED)
  const closed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED)
  assert.ok(opened)
  assert.ok(closed)
  assert.equal(closed.payload.status, 'failed')
  const settled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'auto')
  const toolResult = settled.payload.output.result
  assert.equal(toolResult.ok, false)
  assert.equal(toolResult.status, 'failed')
  assert.equal(toolResult.planId, 'auto#1-1')
  assert.equal(toolResult.path, '/auto-1')
  assert.ok(toolResult.error && typeof toolResult.error.code === 'string')
})

// ---------------------------------------------------------------------------
// [D-08-6] 并发调用被拒绝
// ---------------------------------------------------------------------------
test('[D-08-6] 同一节点会话并发两次调用：第二次 E_USAGE（adaptiveInFlight 互斥），第一次仍成功', { timeout: 60_000 }, async () => {
  const { compiled, journal, engine, exec, runId } = makeHarness(rootDef())
  exec.reset('in-flight')
  exec.childGate = Promise.withResolvers ? Promise.withResolvers() : (() => {
    let resolve
    const promise = new Promise((r) => { resolve = r })
    return { promise, resolve }
  })()
  exec.childStarted = Promise.withResolvers ? Promise.withResolvers() : (() => {
    let resolve
    const promise = new Promise((r) => { resolve = r })
    return { promise, resolve }
  })()
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded')
  const entries = journal.snapshot()
  assert.equal(allEntries(entries, JOURNAL_EVENT.PLAN_OPENED).length, 1)
  const settled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'auto')
  assert.equal(settled.payload.output.secondError.code, 'E_USAGE')
  assert.match(settled.payload.output.secondError.message, /并发调用被拒绝/)
  assert.equal(settled.payload.output.firstResult.ok, true)
})

// ---------------------------------------------------------------------------
// [D-08-7] run 结束后调用方不再是活跃节点 → E_USAGE
// ---------------------------------------------------------------------------
test('[D-08-7] run 结束后（或非活跃会话）调用 runAdaptiveSubplan → E_USAGE', { timeout: 60_000 }, async () => {
  const { compiled, journal, engine, runId } = makeHarness(rootDef())
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded')
  await assert.rejects(
    () =>
      engine.runAdaptiveSubplan(runId, {
        callerSessionId: 'sess-auto',
        plan: adaptiveChildPlan(),
        parentAgent: { session: { id: 'caller-parent' } },
      }),
    (error) => error?.code === 'E_USAGE' && /活跃的 adaptive 节点会话/.test(String(error.message))
  )
})

// ---------------------------------------------------------------------------
// [D-08-8] schema：adaptive 接受；静态字段拒绝；flow 面拒绝
// ---------------------------------------------------------------------------
test('[D-08-8] schema：adaptive 正例、静态字段拒绝、flow 面拒绝', () => {
  const accepted = validateFlowDefinition(rootDef({ share: 0.5 }), { engineFace: 'dag' })
  const autoNode = accepted.flow.nodes.find((node) => node.id === 'auto')
  assert.equal(autoNode.config.subplan.mode, 'adaptive')
  assert.equal(autoNode.config.subplan.share, 0.5)
  assert.equal('nodes' in autoNode.config.subplan, false, 'adaptive 物化产物不携带静态 nodes')

  const staticPlan = flowDef({
    id: 'ure-adaptive-static',
    nodes: [
      startNode(),
      sessionNode('auto', { config: { subplan: { mode: 'adaptive', nodes: [sessionNode('w')] } } }),
      endNode(),
    ],
    edges: [
      { from: 'start', to: 'auto' },
      { from: 'auto', to: 'end' },
    ],
  })
  assert.throws(
    () => validateFlowDefinition(staticPlan, { engineFace: 'dag' }),
    (error) =>
      error?.code === 'E_SUBPLAN_INVALID' &&
      Array.isArray(error.details?.errors) &&
      error.details.errors.some((violation) => violation.code === 'SUBPLAN_ADAPTIVE_STATIC_FIELD')
  )

  const onChildFailedPlan = flowDef({
    id: 'ure-adaptive-ocf',
    nodes: [
      startNode(),
      sessionNode('auto', { config: { subplan: { mode: 'adaptive' }, onChildFailed: 'fail' } }),
      endNode(),
    ],
    edges: [
      { from: 'start', to: 'auto' },
      { from: 'auto', to: 'end' },
    ],
  })
  assert.throws(
    () => validateFlowDefinition(onChildFailedPlan, { engineFace: 'dag' }),
    (error) =>
      error?.code === 'E_SUBPLAN_INVALID' &&
      error.details.errors.some((violation) => violation.code === 'SUBPLAN_ADAPTIVE_STATIC_FIELD')
  )

  assert.throws(
    () => validateFlowDefinition(rootDef(), { engineFace: 'flow' }),
    (error) => error?.code === 'E_SUBPLAN_INVALID' || error?.code === 'E_DSL_INVALID' || /subplan/i.test(String(error?.message))
  )
})

// ---------------------------------------------------------------------------
// [D-08-9] 非 adaptive 节点调用授权：拒绝并落 tool/rejected
// ---------------------------------------------------------------------------
test('[D-08-9] 普通节点会话调用 authorizeToolCall(dag_subplan_run) → 拒 + tool/rejected', { timeout: 60_000 }, async () => {
  class PlainCallerExecutor {
    constructor() {
      this.engine = null
    }
    async run(args) {
      if (args.node.id === 'plain') {
        const sessionId = 'sess-plain'
        await args.ctx.onSpawned(sessionId)
        const verdict = this.engine.authorizeToolCall(args.ctx.runId, { tool: 'dag_subplan_run', sessionId })
        return { output: { verdict }, sessionId, stopReason: 'completed' }
      }
      return { output: {}, sessionId: `sess-${args.node.id}`, stopReason: 'completed' }
    }
  }
  const def = flowDef({
    id: 'ure-adaptive-plain',
    nodes: [startNode(), sessionNode('plain'), endNode()],
    edges: [
      { from: 'start', to: 'plain' },
      { from: 'plain', to: 'end' },
    ],
  })
  const compiled = validateFlowDefinition(def, { engineFace: 'dag' })
  const journal = createMemoryJournal({ runId: 'r-adaptive-plain', recordVersion: 2 })
  const executor = new PlainCallerExecutor()
  const engine = new FlowEngine({ executors: { default: executor, session: executor }, clock: new VirtualClock(0, 10) })
  executor.engine = engine
  const result = await engine.run(compiled, { runId: 'r-adaptive-plain', journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded')
  const entries = journal.snapshot()
  const settled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'plain')
  assert.equal(settled.payload.output.verdict.allowed, false)
  assert.equal(settled.payload.output.verdict.reason, 'not-in-allowlist')
  const rejected = findEntry(entries, JOURNAL_EVENT.TOOL_REJECTED)
  assert.ok(rejected)
  assert.equal(rejected.payload.tool, 'dag_subplan_run')
  assert.equal(rejected.payload.reason, 'not-in-allowlist')
})

// ---------------------------------------------------------------------------
// [D-08-10] 变量合并：父 ⊕ 子计划默认 ⊕ vars
// ---------------------------------------------------------------------------
test('[D-08-10] adaptive 子计划变量合并 = 父 ⊕ 计划默认 ⊕ 调用方 vars', { timeout: 60_000 }, async () => {
  const def = rootDef({ variables: { inherited: 'p', override: 'p' } })
  const { compiled, journal, engine, exec, runId } = makeHarness(def)
  exec.reset('merged-vars')
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded')
  const workerCall = exec.calls.find((call) => call.nodeId === 'w')
  assert.ok(workerCall)
  assert.deepEqual(workerCall.variables, { inherited: 'd', override: 'r' })
})

// ---------------------------------------------------------------------------
// [D-08-11] 父节点超时 → 子帧被取消并收口，父 run 报 E_NODE_TIMEOUT
// ---------------------------------------------------------------------------
test('[D-08-11] 子节点超时：子帧收口并作为工具错误返回，父节点不自动失败', { timeout: 30_000 }, async () => {
  const { compiled, journal, engine, exec, runId } = makeHarness(rootDef({ share: 0.5, timeoutMs: 120 }))
  exec.reset('hang-child')
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded')
  const autoSettled = findEntry(journal.snapshot(), JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'auto')
  const toolResult = autoSettled.payload.output.result
  assert.equal(toolResult.ok, false)
  assert.equal(toolResult.status, 'failed')
  assert.equal(toolResult.error.code, 'E_NODE_TIMEOUT')
  const entries = journal.snapshot()
  assert.ok(findEntry(entries, JOURNAL_EVENT.PLAN_OPENED))
  const closed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED)
  assert.ok(closed, '子计划失败后必须收口')
  assert.ok(['failed', 'cancelled'].includes(closed.payload.status), `unexpected closed status ${closed.payload.status}`)
})

// ---------------------------------------------------------------------------
// [D-08-12] 嵌套 adaptive 深度：运行期按 1 + rootPlanSpec(planFlow) 核算；
//           auto → plan{b(adaptive)} 在 maxSessionDepth=2 时首调即 E_SCOPE_DEPTH，不落 plan/opened。
// ---------------------------------------------------------------------------
test('[D-08-12] 嵌套 adaptive 深度不足 → 首个 allot 即 E_SCOPE_DEPTH，零 plan/opened', { timeout: 30_000 }, async () => {
  const nestedPlan = () =>
    flowDef({
      id: 'adaptive-nested-plan',
      nodes: [startNode(), sessionNode('b', { config: { subplan: { mode: 'adaptive' } } }), endNode()],
      edges: [
        { from: 'start', to: 'b' },
        { from: 'b', to: 'end' },
      ],
    })
  class NestedDepthExecutor {
    constructor() {
      this.engine = null
      this.calls = []
    }
    async run(args) {
      const nodeId = args.node.id
      this.calls.push(nodeId)
      if (nodeId === 'w') return { output: { from: 'w' }, sessionId: 'sess-w', stopReason: 'completed' }
      if (nodeId === 'auto' || nodeId === 'b') {
        const sessionId = `sess-${nodeId}`
        await args.ctx.onSpawned(sessionId)
        const plan = nodeId === 'auto' ? nestedPlan() : adaptiveChildPlan()
        try {
          const result = await this.engine.runAdaptiveSubplan(args.ctx.runId, {
            callerSessionId: sessionId,
            plan,
            vars: {},
            parentAgent: { session: { id: 'caller-parent' } },
          })
          return { output: { result }, sessionId, stopReason: 'completed' }
        } catch (error) {
          return { output: { error: { code: error?.code, message: error?.message } }, sessionId, stopReason: 'completed' }
        }
      }
      return { output: { from: nodeId }, sessionId: `sess-${nodeId}`, stopReason: 'completed' }
    }
  }
  const compiled = validateFlowDefinition(rootDef(), { engineFace: 'dag' })
  const journal = createMemoryJournal({ runId: 'r-adaptive-depth', recordVersion: 2 })
  const executor = new NestedDepthExecutor()
  const engine = new FlowEngine({ executors: { default: executor, session: executor }, clock: new VirtualClock(0, 10) })
  executor.engine = engine
  const result = await engine.run(compiled, { runId: 'r-adaptive-depth', journal, engineFace: 'dag', maxSessionDepth: 2 })
  assert.equal(result.status, 'succeeded')
  const autoSettled = findEntry(journal.snapshot(), JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'auto')
  assert.equal(autoSettled.payload.output.error.code, 'E_SCOPE_DEPTH')
  assert.deepEqual(executor.calls, ['auto'])
  assert.equal(allEntries(journal.snapshot(), JOURNAL_EVENT.PLAN_OPENED).length, 0)
})
