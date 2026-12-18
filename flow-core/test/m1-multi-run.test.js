/**
 * M1/需求2 · 引擎侧多 run 并发安全（方案 B：activeRun→Map + 每 run 作用域事件总线）。
 *
 * 覆盖（插件侧限流/排队在 test/m1-multi-run.test.mjs）：
 *  §A 同一 FlowEngine 上 2 个 run 真并行：登记为 2、节点执行窗口重叠、事件 run 作用域、广播订阅不变；
 *  §B `cancel(reason, runId)` 精确取消（另一 run 不受影响）+ 无参 `cancel(reason)` 兼容语义（取消全部）；
 *  §C 文件 journal 并发隔离（同 journalDir 不同 runId：seq 各自从 1、entry.run 自绑定、hash 链完整）；
 *  §D 结束后登记清理 / 顺序复用 / cancel 空转返回 false。
 *
 * 纪律：内核测试必须在 flow-core 目录跑（`$NODE --test test/*.test.js`）。
 */

import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'

import { FlowEngine, VirtualClock, readJournal, verifyJournal } from '../index.js'
import { Deferred, flowDef, sessionNode, waitFor } from './m1-helpers.mjs'

// ===================== 夹具 =====================

/**
 * 受控执行器（按 `runId:nodeId` 区分并发 run 的节点调用；`hold` 挂起直到 release/fail）。
 * 与 T9 ControlledExecutor 的区别：这里刻意支持**同一执行器被多个 run 同时使用**（本任务核心场景）。
 */
class MultiRunExecutor {
  constructor() {
    this.active = 0
    this.maxActive = 0
    /** @type {Array<{ runId: string, nodeId: string, signal: any, aborted: number }>} */
    this.calls = []
    /** @type {Map<string, { deferred: Deferred, call: any }>} */
    this.pending = new Map()
  }

  key(runId, nodeId) {
    return `${runId}:${nodeId}`
  }

  async run(args) {
    const runId = args.runId
    const nodeId = args.node.id
    const call = { runId, nodeId, signal: args.signal, aborted: 0 }
    this.calls.push(call)
    this.active += 1
    this.maxActive = Math.max(this.maxActive, this.active)
    const deferred = new Deferred()
    this.pending.set(this.key(runId, nodeId), { deferred, call })
    const onAbort = () => {
      call.aborted += 1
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

  fail(runId, nodeId, error) {
    const entry = this.pending.get(this.key(runId, nodeId))
    assert.ok(entry !== undefined, `fail(${runId},${nodeId})：没有挂起中的执行`)
    entry.deferred.resolve({ error })
  }

  pendingCount() {
    return this.pending.size
  }
}

/** 单 session 节点的合法流程（start → <nodeId> → end）。 */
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

/** 一台共享引擎 + 两个不同节点的流程（并发 run 用不同节点 id，便于执行器按 runId:nodeId 对账）。 */
function makeSharedEngine() {
  const executor = new MultiRunExecutor()
  const engine = new FlowEngine({
    executors: { default: executor, session: executor },
    clock: new VirtualClock(0),
  })
  const flowA = singleNodeFlow('multi-run-a', 'a1')
  const flowB = singleNodeFlow('multi-run-b', 'b1')
  return { executor, engine, flowA, flowB }
}

/** 编译（validateFlowDefinition 由 run 内部完成；这里直接传原始 DSL 即可）。 */
function startRun(engine, flow, runId, extra = {}) {
  return engine.run(flow, { runId, ...extra })
}

// ===================== §A 真并行 + 事件作用域 =====================

test('[multi-run/A] 同一引擎 2 个 run 真并行：登记 2、节点窗口重叠、事件按 run 作用域、广播订阅不变', async () => {
  const { executor, engine, flowA, flowB } = makeSharedEngine()

  // 引擎级订阅者：并发期间仍应看到**全部 run** 的事件（广播语义不变）。
  const broadcastRunIds = []
  const off = engine.onAny((event) => broadcastRunIds.push(event.runId))

  const runA = startRun(engine, flowA, 'R-MULTI-A')
  const runB = startRun(engine, flowB, 'R-MULTI-B')
  await waitFor(() => executor.active === 2, { label: '两个 run 的节点同时执行' })

  // 真并行：两个节点同时在跑，引擎登记为 2（旧实现 activeRun 只能保存 1 个）。
  assert.equal(executor.active, 2)
  assert.equal(engine.activeRuns.size, 2, '并发期间 activeRuns 必须登记 2 个 run')
  assert.equal(engine.activeRun, null, '并发多于 1 个时兼容 getter 返回 null（避免歧义）')

  executor.release('R-MULTI-A', 'a1', { ok: 'A' })
  const resultA = await runA
  executor.release('R-MULTI-B', 'b1', { ok: 'B' })
  const resultB = await runB
  off()

  assert.equal(resultA.status, 'succeeded', JSON.stringify(resultA.error))
  assert.equal(resultB.status, 'succeeded', JSON.stringify(resultB.error))
  assert.equal(executor.maxActive, 2, '节点执行窗口必须真实重叠（峰值并发=2）')

  // 事件 run 作用域（M1/需求2 R2：共享捕获 buffer 会让 result.events 串 run/丢事件）。
  assert.ok(resultA.events.length > 0 && resultB.events.length > 0)
  for (const event of resultA.events) assert.equal(event.runId, 'R-MULTI-A')
  for (const event of resultB.events) assert.equal(event.runId, 'R-MULTI-B')
  // 两种 run 的完整生命周期事件都在自己的结果里（不是被另一 run 偷走）。
  for (const result of [resultA, resultB]) {
    const types = result.events.map((event) => event.type)
    assert.ok(types.includes('run/created'), `缺 run/created：${types.join(',')}`)
    assert.ok(types.includes('node/start'), `缺 node/start：${types.join(',')}`)
    assert.ok(types.includes('node/settled'), `缺 node/settled：${types.join(',')}`)
    assert.ok(types.includes('run/ended'), `缺 run/ended：${types.join(',')}`)
  }
  // 广播订阅者跨 run 可见（onAny 行为不变）。
  assert.ok(broadcastRunIds.includes('R-MULTI-A') && broadcastRunIds.includes('R-MULTI-B'), `广播 runId=${[...new Set(broadcastRunIds)].join(',')}`)

  // 结束后登记清理。
  assert.equal(engine.activeRuns.size, 0)
  assert.equal(engine.activeRun, null)
})

// ===================== §B 取消隔离 =====================

test('[multi-run/B] cancel(reason, runId) 只取消目标 run；另一 run 继续完成；无参 cancel() 取消全部（兼容语义）', async () => {
  const { executor, engine, flowA, flowB } = makeSharedEngine()

  const runA = startRun(engine, flowA, 'R-CANCEL-A')
  const runB = startRun(engine, flowB, 'R-CANCEL-B')
  await waitFor(() => executor.active === 2, { label: '两 run 同时在跑' })

  // 按 runId 精确取消 → 只中断 A（旧实现 activeRun 被 B 覆盖后 A 会丢取消）。
  assert.equal(engine.cancel('只取消 A', 'R-CANCEL-A'), true)
  const resultA = await runA
  assert.equal(resultA.status, 'cancelled', JSON.stringify(resultA.error))
  assert.equal(resultA.error.code, 'E_RUN_CANCELLED')

  // B 未被误取消：仍在跑，随后正常完成。
  assert.equal(executor.active, 1, 'B 必须仍在执行（取消不得串扰）')
  assert.equal(engine.activeRuns.size, 1)
  assert.ok(engine.activeRun !== null && engine.activeRun.runId === 'R-CANCEL-B', '唯一活跃 run 兼容 getter 可读')
  executor.release('R-CANCEL-B', 'b1', { ok: 'B' })
  const resultB = await runB
  assert.equal(resultB.status, 'succeeded', JSON.stringify(resultB.error))
  assert.equal(resultB.events.some((event) => event.type === 'run/ended'), true)
  assert.equal(engine.activeRuns.size, 0)

  // 无参 cancel(reason)：取消当前全部活跃 run（旧单 run 语义兼容；多 run 为「全部」）。
  const runC = startRun(engine, flowA, 'R-CANCEL-C')
  const runD = startRun(engine, flowB, 'R-CANCEL-D')
  await waitFor(() => executor.active === 2, { label: 'C/D 两 run 同时在跑' })
  assert.equal(engine.cancel('全部取消'), true)
  const [resultC, resultD] = await Promise.all([runC, runD])
  assert.equal(resultC.status, 'cancelled')
  assert.equal(resultD.status, 'cancelled')
  assert.equal(engine.activeRuns.size, 0)

  // 无活跃 run 时 cancel 空转（返回 false，不抛）。
  assert.equal(engine.cancel('空转'), false)
})

// ===================== §C journal 并发隔离 =====================

test('[multi-run/C] 文件 journal 并发隔离：同 journalDir 两 run 各自 seq=1..N、entry.run 自绑定、hash 链完整', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'm1-multi-run-'))
  try {
    const executor = new MultiRunExecutor()
    const engine = new FlowEngine({
      executors: { default: executor, session: executor },
      clock: new VirtualClock(0),
    })
    const flowA = singleNodeFlow('multi-journal-a', 'ja')
    const flowB = singleNodeFlow('multi-journal-b', 'jb')

    const runA = startRun(engine, flowA, 'R-JOURNAL-A', { journalDir: dir })
    const runB = startRun(engine, flowB, 'R-JOURNAL-B', { journalDir: dir })
    await waitFor(() => executor.active === 2, { label: '两 run 并发写 journal' })
    executor.release('R-JOURNAL-A', 'ja', { ok: 'A' })
    executor.release('R-JOURNAL-B', 'jb', { ok: 'B' })
    const [resultA, resultB] = await Promise.all([runA, runB])
    assert.equal(resultA.status, 'succeeded', JSON.stringify(resultA.error))
    assert.equal(resultB.status, 'succeeded', JSON.stringify(resultB.error))

    const journalA = readJournal({ dir, runId: 'R-JOURNAL-A' })
    const journalB = readJournal({ dir, runId: 'R-JOURNAL-B' })
    for (const [runId, read] of [
      ['R-JOURNAL-A', journalA],
      ['R-JOURNAL-B', journalB],
    ]) {
      // seq 各自从 1 连续（两条 journal 文件互不共享写入器）。
      assert.equal(read.entries[0].seq, 1)
      assert.equal(read.entries[read.entries.length - 1].seq, read.entries.length)
      for (const entry of read.entries) assert.equal(entry.run, runId)
      // 单 run/created + hash 链完整。
      assert.equal(read.entries.filter((entry) => entry.event === 'run/created').length, 1)
      assert.equal(verifyJournal(read.entries).ok, true, `${runId} hash 链应完整`)
      const ended = read.entries.filter((entry) => entry.event === 'run/ended')
      assert.equal(ended.length, 1)
      assert.equal(ended[0].payload.status, 'succeeded')
    }
    // 各 run 的 journal 不混入对方事件（runId 自绑定已覆盖；再核对节点 id 不交叉）。
    assert.equal(journalA.entries.some((entry) => entry.payload?.nodeId === 'jb'), false)
    assert.equal(journalB.entries.some((entry) => entry.payload?.nodeId === 'ja'), false)
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

// ===================== §D 顺序复用 / 并发失败互不影响 =====================

test('[multi-run/D] 并发失败互不影响 + 同引擎顺序复用（登记清理、activeRun 兼容 getter）', async () => {
  const { executor, engine, flowA, flowB } = makeSharedEngine()

  const runA = startRun(engine, flowA, 'R-MIX-A')
  const runB = startRun(engine, flowB, 'R-MIX-B')
  await waitFor(() => executor.active === 2, { label: 'A/B 同时在跑' })
  executor.fail('R-MIX-B', 'b1', { code: 'E_SESSION_FAILED', message: 'B 失败' })
  const resultB = await runB
  assert.equal(resultB.status, 'failed')
  // A 不受 B 失败影响（不同 run 的节点状态/错误互不串扰）。
  assert.equal(executor.active, 1)
  executor.fail('R-MIX-A', 'a1', { code: 'E_SESSION_FAILED', message: 'A 失败' })
  const resultA = await runA
  assert.equal(resultA.status, 'failed')
  assert.equal(engine.activeRuns.size, 0)

  // 顺序复用：同一引擎跑多次互不污染（activeRun getter 单 run 时可用、结束后归 null）。
  for (const [index, runId] of ['R-SEQ-1', 'R-SEQ-2'].entries()) {
    const nodeId = index === 0 ? 'a1' : 'b1'
    const flow = index === 0 ? flowA : flowB
    const promise = startRun(engine, flow, runId)
    await waitFor(() => executor.pendingCount() === 1, { label: `${runId} 节点启动` })
    assert.ok(engine.activeRun !== null && engine.activeRun.runId === runId, '单 run 时兼容 getter 返回该 run')
    executor.release(runId, nodeId, { ok: runId })
    const result = await promise
    assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
    assert.equal(engine.activeRuns.size, 0)
    assert.equal(engine.activeRun, null)
  }
})
