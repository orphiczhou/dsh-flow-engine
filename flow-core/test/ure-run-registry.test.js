/**
 * URE P0 / T-U01（K-1）· Run 注册表门面（docs/19 §4.1 T-U01；docs/18 §6「RunHandle 多槽」）。
 *
 * 覆盖：
 *  U-01a 注册表单元契约：register / get / has / size / list / sole / unregister（未知 runId → null）；
 *  U-05  多根并存：同一引擎 2 个 run 真并行登记 2、取消句柄互不串扰；`cancel(reason, runId)` 只中断目标 run
 *        （级联到该 run 的节点级 signal），另一 run 继续完成；结束后登记清理；
 *  U-05b 恰好一次：重复 cancel 不重复 abort、首次 reason 保留；未知 runId → false；无参 cancel 取消全部；
 *  U-05c 不变量：同一 runId 重复登记 / 缺 AbortController / 空 runId → E_RUN_INVALID_STATE（不静默覆盖）；
 *  门面   `engine.activeRuns === engine.runRegistry.entries`（同一 Map，`.size` 兼容）、`engine.activeRun === sole()`。
 *
 * 兼容口径（不得破坏 M1）：`activeRuns` 是 Map、`activeRun` 恰好 1 个才非 null（test/m1-multi-run.test.js:133-186 锁定）。
 * 纪律：内核测试必须在 flow-core 目录跑（`$NODE --test test/*.test.js`）。
 */

import test from 'node:test'
import assert from 'node:assert/strict'

import { FlowEngine, RunRegistry, VirtualClock, ERROR_CODES } from '../index.js'
import { Deferred, flowDef, sessionNode, waitFor } from './m1-helpers.mjs'

// ===================== 受控执行器（同一执行器被多个 run 同时使用） =====================

class MultiRunExecutor {
  constructor() {
    this.active = 0
    this.maxActive = 0
    /** @type {Array<{ runId: string, nodeId: string, signal: any, aborted: number, reason: any }>} */
    this.calls = []
    this.pending = new Map()
  }

  key(runId, nodeId) {
    return `${runId}:${nodeId}`
  }

  async run(args) {
    const runId = args.runId
    const nodeId = args.node.id
    const call = { runId, nodeId, signal: args.signal, aborted: 0, reason: undefined }
    this.calls.push(call)
    this.active += 1
    this.maxActive = Math.max(this.maxActive, this.active)
    const deferred = new Deferred()
    this.pending.set(this.key(runId, nodeId), { deferred, call })
    const onAbort = () => {
      call.aborted += 1
      call.reason = args.signal?.reason
      const error = new Error(`aborted: ${String(args.signal?.reason ?? '')}`)
      error.code = 'E_CANCELLED'
      deferred.reject(error)
    }
    if (args.signal?.aborted) onAbort()
    else args.signal?.addEventListener('abort', onAbort, { once: true })
    try {
      const outcome = await deferred.promise
      if (outcome?.error !== undefined) return { error: outcome.error }
      return { output: outcome?.output ?? { node: nodeId }, sessionId: `fake:${runId}:${nodeId}`, stopReason: 'completed' }
    } finally {
      args.signal?.removeEventListener?.('abort', onAbort)
      this.active -= 1
      this.pending.delete(this.key(runId, nodeId))
    }
  }

  release(runId, nodeId, output = {}) {
    const entry = this.pending.get(this.key(runId, nodeId))
    assert.ok(entry !== undefined, `release(${runId},${nodeId})：没有挂起中的执行`)
    entry.deferred.resolve({ output })
  }

  callOf(runId, nodeId) {
    return this.calls.find((call) => call.runId === runId && call.nodeId === nodeId)
  }
}

function singleNodeFlow(id, nodeId) {
  return flowDef({
    id,
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode(nodeId, { outputs: { out: '@result' } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: nodeId },
      { from: nodeId, to: 'end' },
    ],
  })
}

function makeEngine() {
  const executor = new MultiRunExecutor()
  const engine = new FlowEngine({ executors: { default: executor, session: executor }, clock: new VirtualClock(0) })
  return { executor, engine, flowA: singleNodeFlow('ure-registry-a', 'a1'), flowB: singleNodeFlow('ure-registry-b', 'b1') }
}

// ===================== U-01a 注册表单元契约 =====================

test('[T-U01/U-01a] RunRegistry：register/get/has/size/list/sole/unregister 契约；sole 只在恰好 1 个时非 null', () => {
  const registry = new RunRegistry()
  assert.ok(registry.entries instanceof Map, 'entries 必须是 Map（兼容 M1 观测面）')
  assert.equal(registry.size, 0)
  assert.equal(registry.sole(), null, '0 个活跃 run → null')
  assert.equal(registry.get('R-X'), undefined)
  assert.equal(registry.has('R-X'), false)
  assert.equal(registry.unregister('R-X'), null, '注销不存在的 runId → null（不是抛错）')
  assert.equal(registry.cancel('noop', 'R-X'), false, '取消不存在的 runId → false')
  assert.equal(registry.cancel('noop'), false, '无活跃 run 时无参 cancel → false')

  const controllerA = new AbortController()
  const handleA = registry.register('R-A', controllerA)
  assert.deepEqual(handleA, { runId: 'R-A', controller: controllerA, reason: undefined })
  assert.equal(registry.size, 1)
  assert.equal(registry.has('R-A'), true)
  assert.equal(registry.get('R-A'), handleA)
  assert.equal(registry.sole(), handleA, '恰好 1 个 → 该句柄')
  assert.deepEqual(registry.list().map((handle) => handle.runId), ['R-A'])

  const handleB = registry.register('R-B', new AbortController())
  assert.equal(registry.size, 2)
  assert.equal(registry.sole(), null, '并发多个 → null（避免歧义）')
  assert.deepEqual(registry.list().map((handle) => handle.runId), ['R-A', 'R-B'], 'list 按登记顺序')

  assert.equal(registry.unregister('R-A'), handleA)
  assert.equal(registry.size, 1)
  assert.equal(registry.sole(), handleB, '注销后剩余唯一 → 可读')
})

// ===================== U-05 多根并存 + 取消隔离 =====================

test('[T-U01/U-05] 同一引擎 2 个 run 真并行：登记 2；cancel(reason, runId) 只中断目标 run 并级联到其节点 signal；另一 run 完成', async () => {
  const { executor, engine, flowA, flowB } = makeEngine()

  // 门面：兼容观测面与注册表同源（引擎不持第二份 Map）。
  assert.ok(engine.activeRuns instanceof Map)
  assert.equal(engine.activeRuns, engine.runRegistry.entries, 'activeRuns 必须就是 runRegistry.entries（同一对象）')
  assert.ok(engine.runRegistry instanceof RunRegistry)
  assert.equal(engine.activeRuns.size, 0)
  assert.equal(engine.activeRun, null)

  const runA = engine.run(flowA, { runId: 'R-URE-A' })
  const runB = engine.run(flowB, { runId: 'R-URE-B' })
  await waitFor(() => executor.active === 2, { label: '两个 run 的节点同时执行' })

  assert.equal(executor.active, 2)
  assert.equal(engine.activeRuns.size, 2, '并发期间登记 2 个 run')
  assert.equal(engine.activeRun, null, '并发多于 1 个时兼容 getter 返回 null')
  assert.equal(engine.activeRun, engine.runRegistry.sole(), 'getter 与 sole() 同口径')
  const handleA = engine.runRegistry.get('R-URE-A')
  const handleB = engine.runRegistry.get('R-URE-B')
  assert.ok(handleA && handleB)
  assert.notEqual(handleA.controller, handleB.controller, '取消句柄按 runId 隔离')

  // 精确取消 A：只有 A 的 controller 被 abort，且传播到 A 的节点级 signal。
  assert.equal(engine.cancel('只取消 A', 'R-URE-A'), true)
  assert.equal(handleA.controller.signal.aborted, true)
  assert.equal(handleA.controller.signal.reason, '只取消 A')
  assert.equal(handleB.controller.signal.aborted, false, 'B 的取消句柄不得被触发')
  const callA = executor.callOf('R-URE-A', 'a1')
  assert.equal(callA.aborted, 1, '取消级联到 A 的节点 signal，且恰好一次')
  assert.equal(callA.reason, '只取消 A', '节点 signal 的 reason 与取消原因一致')

  const resultA = await runA
  assert.equal(resultA.status, 'cancelled', JSON.stringify(resultA.error))
  assert.equal(resultA.error.code, ERROR_CODES.E_RUN_CANCELLED)

  // B 未被误取消：仍在跑，随后正常完成。
  assert.equal(executor.active, 1, 'B 必须仍在执行（取消不得串扰）')
  assert.equal(engine.runRegistry.size, 1)
  assert.ok(engine.activeRun !== null && engine.activeRun.runId === 'R-URE-B', '唯一活跃 run 兼容 getter 可读')
  assert.equal(executor.callOf('R-URE-B', 'b1').aborted, 0)
  executor.release('R-URE-B', 'b1', { ok: 'B' })
  const resultB = await runB
  assert.equal(resultB.status, 'succeeded', JSON.stringify(resultB.error))
  assert.equal(resultB.events.some((event) => event.type === 'run/ended'), true)

  // 结束后登记清理。
  assert.equal(engine.runRegistry.size, 0)
  assert.equal(engine.activeRuns.size, 0)
  assert.equal(engine.activeRun, null)
  assert.equal(engine.runRegistry.has('R-URE-A'), false)
  assert.equal(engine.runRegistry.has('R-URE-B'), false)
})

// ===================== U-05b 恰好一次 / 首次 reason / 取消全部 =====================

test('[T-U01/U-05b] 重复 cancel 不重复 abort 且首次 reason 保留；未知 runId → false；无参 cancel 取消全部活跃 run', async () => {
  const { executor, engine, flowA, flowB } = makeEngine()
  const runA = engine.run(flowA, { runId: 'R-ONCE-A' })
  const runB = engine.run(flowB, { runId: 'R-ONCE-B' })
  await waitFor(() => executor.active === 2, { label: '两 run 同时在跑' })

  assert.equal(engine.cancel('第一次原因', 'R-ONCE-A'), true)
  assert.equal(engine.cancel('第二次原因', 'R-ONCE-A'), true, 'run 仍活跃 → 再次 cancel 仍命中（但不再 abort）')
  const callA = executor.callOf('R-ONCE-A', 'a1')
  assert.equal(callA.aborted, 1, '恰好一次 abort')
  assert.equal(callA.reason, '第一次原因', '首次 reason 保留')
  assert.equal(engine.runRegistry.get('R-ONCE-A').reason, '第一次原因')
  assert.equal(engine.cancel('不存在', 'R-NOPE'), false, '未知 runId → false')

  // 无参 cancel：取消当前全部（这里是 B；A 已被取消但仍活跃直到收口）。
  assert.equal(engine.cancel('全部取消'), true)
  assert.equal(executor.callOf('R-ONCE-B', 'b1').aborted, 1, '无参 cancel 命中 B')
  const [resultA, resultB] = await Promise.all([runA, runB])
  assert.equal(resultA.status, 'cancelled')
  assert.equal(resultB.status, 'cancelled')
  assert.equal(engine.cancel('空转'), false, '无活跃 run → false')
  assert.equal(engine.runRegistry.size, 0)
})

// ===================== U-05c 注册不变量 =====================

test('[T-U01/U-05c] 同一 runId 重复登记 / 缺 AbortController / 空 runId → E_RUN_INVALID_STATE（不静默覆盖）', () => {
  const registry = new RunRegistry()
  const controllerA = new AbortController()
  const handleA = registry.register('R-DUP', controllerA)
  assert.throws(
    () => registry.register('R-DUP', new AbortController()),
    (error) => error.code === ERROR_CODES.E_RUN_INVALID_STATE && error.details?.runId === 'R-DUP',
  )
  assert.equal(registry.get('R-DUP'), handleA, '重复登记被拒后原句柄不变')
  assert.equal(registry.size, 1)

  assert.throws(() => registry.register('R-NOCTRL', undefined), (error) => error.code === ERROR_CODES.E_RUN_INVALID_STATE)
  assert.throws(() => registry.register('R-NOCTRL', {}), (error) => error.code === ERROR_CODES.E_RUN_INVALID_STATE)
  assert.throws(() => registry.register('', new AbortController()), (error) => error.code === ERROR_CODES.E_RUN_INVALID_STATE)
  assert.equal(registry.size, 1, '被拒的登记不得进入注册表')

  // 引擎侧同一入口：直接调用 _registerRun 也走注册表（引擎不自持 Map）。
  const engine = new FlowEngine({ clock: new VirtualClock(0) })
  engine._registerRun('R-ENGINE', controllerA)
  assert.equal(engine.activeRuns.get('R-ENGINE').controller, controllerA)
  assert.throws(() => engine._registerRun('R-ENGINE', new AbortController()), (error) => error.code === ERROR_CODES.E_RUN_INVALID_STATE)
  assert.equal(engine._unregisterRun('R-ENGINE').runId, 'R-ENGINE')
  assert.equal(engine.activeRuns.size, 0)
})
