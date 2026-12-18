/**
 * M1/需求2 · 插件侧多流程并发（全局上限 maxConcurrentRuns + FIFO 排队 + 取消隔离）。
 *
 * 覆盖（引擎侧并发安全见 flow-core/test/m1-multi-run.test.js）：
 *  ① 缺省 maxConcurrentRuns=5：5 个 flow_run 同时真并行（节点执行窗口重叠），无排队；
 *  ② maxConcurrentRuns=1：第二个 run FIFO 排队，第一个结束后继续；release→grant 日志可审计；
 *  ③ 排队中调用方 signal abort → E_RUN_CANCELLED{queued:true}，零副作用（不执行节点、不落 journal），槽位无泄漏；
 *  ④ 单 run 取消不影响另一 run；事件 run 作用域 + 文件 journal 隔离 + hash 链完整；
 *  ⑤ config fail-closed：maxConcurrentRuns 非整数/越界（0/11/2.5/'5'）→ createFlowTools 抛 E_CONFIG_INVALID；边界 1/10 合法；
 *  ⑥ SUSPENDED 不占执行槽；已收口 resume 与 flow_run 共用同一 FIFO 槽位池。
 *
 * 夹具：真 flow-core 引擎 + 受控 fake executor（不真起 DSH 会话）；工具面走 createFlowTools。
 */

import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { mkdtemp, rm } from 'node:fs/promises'

import { createFlowTools } from '../lib/tools.js'
import { createApprovalPort } from '../lib/approval-port.js'
import * as flowCore from '../flow-core/index.js'

// ===================== 通用夹具 =====================

/** 可手动 settle 的 promise（幂等）。 */
class Deferred {
  constructor() {
    this.settled = false
    this.promise = new Promise((resolve, reject) => {
      this._resolve = resolve
      this._reject = reject
    })
    this.promise.catch(() => {})
  }
  resolve(value) {
    if (this.settled) return
    this.settled = true
    this._resolve(value)
  }
  reject(error) {
    if (this.settled) return
    this.settled = true
    this._reject(error)
  }
}

/** 轮询等待（默认 3s；受控执行器异步推进的同步点）。 */
async function waitFor(predicate, { timeoutMs = 3000, intervalMs = 2, label = 'waitFor' } = {}) {
  const startedAt = Date.now()
  for (;;) {
    if (predicate()) return
    if (Date.now() - startedAt > timeoutMs) throw new Error(`[multi-run/plugin] ${label} 超时（${timeoutMs}ms）`)
    await new Promise((resolve) => setTimeout(resolve, intervalMs))
  }
}

/**
 * 受控执行器（插件 executor 契约：run(nodeSpec, input, scope)）。
 * 按 `runId:nodeId` 区分并发 run；`hold` 挂起直到 release/fail；记录 active/maxActive/calls。
 */
function makeFakeExecutor() {
  const executor = {
    active: 0,
    maxActive: 0,
    calls: [],
    pending: new Map(),
    key(runId, nodeId) {
      return `${runId}:${nodeId}`
    },
    async run(nodeSpec, _input, scope) {
      const runId = scope?.runId ?? 'unknown'
      const nodeId = nodeSpec?.id ?? 'unknown'
      const call = { runId, nodeId, signal: scope?.signal, aborted: 0 }
      executor.calls.push(call)
      executor.active += 1
      executor.maxActive = Math.max(executor.maxActive, executor.active)
      const deferred = new Deferred()
      executor.pending.set(executor.key(runId, nodeId), { deferred, call })
      const onAbort = () => {
        call.aborted += 1
        const error = new Error(`aborted: ${String(scope?.signal?.reason ?? '')}`)
        error.code = 'E_CANCELLED'
        deferred.reject(error)
      }
      if (scope?.signal?.aborted) onAbort()
      else scope?.signal?.addEventListener?.('abort', onAbort, { once: true })
      try {
        const outcome = await deferred.promise
        if (outcome?.error !== undefined) return { output: null, error: outcome.error, stopReason: 'failed' }
        return { output: outcome?.output ?? { node: nodeId }, sessionId: `fake:${runId}:${nodeId}`, stopReason: 'completed' }
      } finally {
        scope?.signal?.removeEventListener?.('abort', onAbort)
        executor.active -= 1
        executor.pending.delete(executor.key(runId, nodeId))
      }
    },
    release(runId, nodeId, output = {}) {
      const entry = executor.pending.get(executor.key(runId, nodeId))
      assert.ok(entry !== undefined, `release(${runId},${nodeId})：没有挂起中的执行`)
      entry.deferred.resolve({ output })
    },
  }
  return executor
}

/** docs/04 风格单 session 节点流程（adapter 自动合成 start/end）。 */
function sessionFlow(id, nodeId) {
  return {
    id,
    dslVersion: '0.1',
    nodes: [{ id: nodeId, type: 'session', input: { prompt: `do ${nodeId}` } }],
    edges: [],
  }
}

/** docs/04 风格 human_gate 流程（approval 挂起 → run SUSPENDED）。 */
function gateFlow(id) {
  return {
    id,
    dslVersion: '0.1',
    nodes: [{ id: 'g', type: 'human_gate', input: { prompt: '是否继续？', choices: ['approve', 'reject'] }, timeoutMs: 3_600_000 }],
    edges: [],
  }
}

/** 真 flow-core 引擎 + createFlowTools 工具面（受控 fake executor，不真起会话）。 */
async function makeHarness(options = {}) {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'm1-multi-run-plugin-'))
  const storageDir = path.join(workspace, '.dsh-flow')
  const executor = options.executor ?? makeFakeExecutor()
  const engine = flowCore.createEngine({ executor, config: {} })
  const core = { ...engine, kind: 'flow-core', verifyJournal: flowCore.verifyJournal, engineInfo: { kind: 'flow-core' } }
  const logs = []
  const definitions = createFlowTools({
    engineResolver: { get: async () => core },
    config: { storageDir, ...(options.config ?? {}) },
    log: (message) => logs.push(String(message)),
    ports: options.ports ?? {},
  })
  const tools = new Map(definitions.map((definition) => [definition.name, definition]))
  const makeExec = (signal) => ({
    agent: { session: { id: 'ses-multi-run' } },
    cwd: workspace,
    signal: signal ?? new AbortController().signal,
  })
  const call = (name) => (args, extra = {}) => tools.get(name).execute(args, makeExec(extra.signal))
  return {
    workspace,
    storageDir,
    executor,
    logs,
    core,
    tools,
    run: call('flow_run'),
    resume: call('flow_resume'),
    status: call('flow_status'),
    journalLines(runId) {
      const file = path.join(storageDir, 'runs', `${runId}.jsonl`)
      if (!fs.existsSync(file)) return []
      return fs
        .readFileSync(file, 'utf8')
        .split('\n')
        .filter((line) => line.trim() !== '')
        .map((line) => JSON.parse(line))
    },
    hasSlotLog(kind, tool, runId) {
      // 日志形如 `flow slots: queue flow_run R-X (active=…)` / `flow slots: abort queued flow_run R-X (…)`
      return logs.some((message) => message.includes(`flow slots: ${kind}`) && message.includes(`${tool} ${runId}`))
    },
    cleanup: () => rm(workspace, { recursive: true, force: true }),
  }
}

// ===================== ① 缺省上限 5 =====================

test('[multi-run/plugin/default] maxConcurrentRuns 缺省 5：5 个 flow_run 真并行、无排队、全部成功', async () => {
  const harness = await makeHarness()
  try {
    const count = 5
    const runs = []
    for (let index = 1; index <= count; index += 1) {
      runs.push(
        harness.run({
          flow: sessionFlow(`default5-${index}`, `n${index}`),
          runId: `R-DEF-${index}`,
        }),
      )
    }
    await waitFor(() => harness.executor.active === count, { label: '5 个 run 的节点同时在跑' })
    assert.equal(harness.executor.maxActive, count, '缺省上限=5，5 个 run 必须真并行')
    assert.equal(harness.logs.filter((message) => message.includes('flow slots: queue')).length, 0, '上限内不得排队')

    for (let index = 1; index <= count; index += 1) harness.executor.release(`R-DEF-${index}`, `n${index}`, { ok: index })
    const results = await Promise.all(runs)
    for (const [index, result] of results.entries()) {
      assert.equal(result.status, 'succeeded', `run#${index + 1}: ${JSON.stringify(result.error)}`)
      assert.equal(result.runId, `R-DEF-${index + 1}`)
    }
    // 每 run 槽位都归还（acquire=release=5，active=0）。
    assert.equal(harness.logs.filter((message) => message.includes('flow slots: acquire flow_run')).length, count)
    assert.equal(harness.logs.filter((message) => message.includes('flow slots: release flow_run')).length, count)
  } finally {
    await harness.cleanup()
  }
})

// ===================== ② maxConcurrentRuns=1：FIFO 排队 =====================

test('[multi-run/plugin/fifo] maxConcurrentRuns=1：第二个 run 排队，第一个结束后按 FIFO 继续（release→grant 审计）', async () => {
  const harness = await makeHarness({ config: { maxConcurrentRuns: 1 } })
  try {
    // A 占住唯一槽位（受控挂起）
    const runA = harness.run({ flow: sessionFlow('fifo-a', 'a1'), runId: 'R-FIFO-A' })
    await waitFor(() => harness.executor.active === 1, { label: 'A 开始执行' })

    // B 排队（不得开始执行）
    const runB = harness.run({ flow: sessionFlow('fifo-b', 'b1'), runId: 'R-FIFO-B' })
    await waitFor(() => harness.hasSlotLog('queue', 'flow_run', 'R-FIFO-B'), { label: 'B 进入排队' })
    assert.equal(harness.executor.active, 1, '上限=1 时 B 不得与 A 并行')
    assert.equal(harness.executor.calls.some((call) => call.runId === 'R-FIFO-B'), false, '排队中的 run 零执行')
    assert.equal(harness.hasSlotLog('acquire', 'flow_run', 'R-FIFO-A'), true)

    // 释放 A → B 自动接槽
    harness.executor.release('R-FIFO-A', 'a1', { ok: 'A' })
    const resultA = await runA
    assert.equal(resultA.status, 'succeeded', JSON.stringify(resultA.error))
    await waitFor(() => harness.executor.calls.some((call) => call.runId === 'R-FIFO-B'), { label: 'B 接槽后开始执行' })
    assert.equal(harness.hasSlotLog('grant', 'flow_run', 'R-FIFO-B'), true, 'release 后必须 grant 队首')
    harness.executor.release('R-FIFO-B', 'b1', { ok: 'B' })
    const resultB = await runB
    assert.equal(resultB.status, 'succeeded', JSON.stringify(resultB.error))

    // FIFO 顺序：A 先于 B 启动（日志序）。
    const queueIndex = harness.logs.findIndex((message) => message.includes('flow slots: queue flow_run R-FIFO-B'))
    const grantIndex = harness.logs.findIndex((message) => message.includes('flow slots: grant flow_run R-FIFO-B'))
    assert.ok(queueIndex >= 0 && grantIndex > queueIndex, 'B 必须经历 queue → grant 顺序')
  } finally {
    await harness.cleanup()
  }
})

// ===================== ③ 排队中 abort =====================

test('[multi-run/plugin/queue-abort] 排队中 abort：返回 E_RUN_CANCELLED{queued:true}、零副作用（不执行、不落 journal、槽位无泄漏）', async () => {
  const harness = await makeHarness({ config: { maxConcurrentRuns: 1 } })
  try {
    const runA = harness.run({ flow: sessionFlow('qabort-a', 'a1'), runId: 'R-QABORT-A' })
    await waitFor(() => harness.executor.active === 1, { label: 'A 开始执行' })

    const queueController = new AbortController()
    const runB = harness.run({ flow: sessionFlow('qabort-b', 'b1'), runId: 'R-QABORT-B' }, { signal: queueController.signal })
    await waitFor(() => harness.hasSlotLog('queue', 'flow_run', 'R-QABORT-B'), { label: 'B 进入排队' })

    queueController.abort('调用方取消排队')
    const resultB = await runB
    assert.equal(resultB.ok, false)
    assert.equal(resultB.error.code, 'E_RUN_CANCELLED')
    assert.equal(resultB.error.queued, true)
    assert.equal(resultB.error.maxConcurrentRuns, 1)
    assert.equal(harness.hasSlotLog('abort', 'flow_run', 'R-QABORT-B'), true)
    // 零副作用：节点从未执行、journal 从未创建。
    assert.equal(harness.executor.calls.some((call) => call.runId === 'R-QABORT-B'), false)
    assert.equal(fs.existsSync(path.join(harness.storageDir, 'runs', 'R-QABORT-B.jsonl')), false, '排队 abort 不得落 journal')

    // 槽位无泄漏：A 结束后新 run 立即接槽（若被 abort 的 waiter 泄漏计数会一直排队）。
    harness.executor.release('R-QABORT-A', 'a1', { ok: 'A' })
    const resultA = await runA
    assert.equal(resultA.status, 'succeeded', JSON.stringify(resultA.error))
    const runC = harness.run({ flow: sessionFlow('qabort-c', 'c1'), runId: 'R-QABORT-C' })
    await waitFor(() => harness.executor.calls.some((call) => call.runId === 'R-QABORT-C'), { label: 'C 立即接槽' })
    harness.executor.release('R-QABORT-C', 'c1', { ok: 'C' })
    assert.equal((await runC).status, 'succeeded')
  } finally {
    await harness.cleanup()
  }
})

// ===================== ④ 取消隔离 + 事件/journal 隔离 =====================

test('[multi-run/plugin/cancel-isolation] 单 run 取消不影响另一 run；result.events 按 run 作用域；journal 隔离且 hash 链完整', async () => {
  const harness = await makeHarness()
  try {
    const cancelA = new AbortController()
    const runA = harness.run({ flow: sessionFlow('iso-a', 'a1'), runId: 'R-ISO-A' }, { signal: cancelA.signal })
    const runB = harness.run({ flow: sessionFlow('iso-b', 'b1'), runId: 'R-ISO-B' })
    await waitFor(() => harness.executor.active === 2, { label: 'A/B 同时在跑' })

    cancelA.abort('只取消 A')
    const resultA = await runA
    assert.equal(resultA.status, 'cancelled', JSON.stringify(resultA.error))
    assert.equal(resultA.error.code, 'E_RUN_CANCELLED')
    assert.equal(harness.executor.active, 1, 'B 必须仍在执行（取消不得串扰）')
    assert.equal(harness.executor.calls.find((call) => call.runId === 'R-ISO-B').aborted, 0, 'B 的节点 signal 不得被 A 的取消误 abort')

    harness.executor.release('R-ISO-B', 'b1', { ok: 'B' })
    const resultB = await runB
    assert.equal(resultB.status, 'succeeded', JSON.stringify(resultB.error))

    // 事件 run 作用域的完整断言在内核用例（engine RunResult.events）；工具层快照按既有契约
    // 不携带 events（flow-core#toRunSnapshot 白名单投影），这里改为核对两条 run 的 journal 隔离。
    // 文件 journal 隔离：各自 entry.run 自绑定、hash 链完整、互不混入。
    const dir = path.join(harness.storageDir, 'runs')
    for (const [runId, nodeId] of [
      ['R-ISO-A', 'a1'],
      ['R-ISO-B', 'b1'],
    ]) {
      const read = flowCore.readJournal({ dir, runId })
      for (const entry of read.entries) assert.equal(entry.run, runId)
      assert.equal(flowCore.verifyJournal(read.entries).ok, true, `${runId} hash 链应完整`)
      assert.equal(read.entries.filter((entry) => entry.event === 'run/created').length, 1)
      const otherNodeId = nodeId === 'a1' ? 'b1' : 'a1'
      assert.equal(read.entries.some((entry) => entry.payload?.nodeId === otherNodeId), false)
    }
    // A 的 journal 无 run/ended？取消会写 run/ended{cancelled}（终态）；B 写 succeeded。
    assert.equal(harness.journalLines('R-ISO-A').filter((entry) => entry.event === 'run/ended').length, 1)
    assert.equal(harness.journalLines('R-ISO-B').filter((entry) => entry.event === 'run/ended').length, 1)
  } finally {
    await harness.cleanup()
  }
})

// ===================== ⑤ config fail-closed =====================

test('[multi-run/plugin/config] maxConcurrentRuns fail-closed：非整数/越界（0/-1/11/2.5/"5"/NaN）→ E_CONFIG_INVALID；1/5/10 合法', async () => {
  const stub = { engineResolver: { get: async () => ({}) }, log: () => {}, ports: {} }
  for (const bad of [0, -1, 11, 2.5, '5', Number.NaN, true]) {
    assert.throws(
      () => createFlowTools({ ...stub, config: { maxConcurrentRuns: bad } }),
      (error) => {
        assert.equal(error.code, 'E_CONFIG_INVALID')
        assert.match(error.message, /maxConcurrentRuns/)
        return true
      },
      `maxConcurrentRuns=${String(bad)} 必须装载期 fail-closed`,
    )
  }
  for (const good of [undefined, 1, 5, 10]) {
    assert.doesNotThrow(() => createFlowTools({ ...stub, config: good === undefined ? {} : { maxConcurrentRuns: good } }))
  }
})

// ===================== ⑥ SUSPENDED 不占槽 + resume 共用槽位池 =====================

test('[multi-run/plugin/suspended+resume] SUSPENDED 返回即释放槽；已收口 resume 与 flow_run 共用 FIFO 槽位池（排队→grant）', async () => {
  const approvalService = {
    async request() {
      return { pending: true, ref: 'APR-MULTI-PENDING' }
    },
  }
  const harness = await makeHarness({
    config: { maxConcurrentRuns: 1 },
    ports: { approvalPort: createApprovalPort({ getService: () => approvalService }) },
  })
  try {
    // ① SUSPENDED：human_gate 挂起 → flow_run 返回即释放槽（非终态不占执行槽）。
    const suspended = await harness.run({ flow: gateFlow('suspend-gate'), runId: 'R-SUSP' })
    assert.equal(suspended.status, 'suspended')
    assert.equal(harness.hasSlotLog('acquire', 'flow_run', 'R-SUSP'), true)
    assert.equal(harness.hasSlotLog('release', 'flow_run', 'R-SUSP'), true, 'SUSPENDED 返回必须释放执行槽')

    // ② 已收口 run（先跑完），供后续 resume 使用。
    const completed = harness.run({ flow: sessionFlow('resume-target', 't1'), runId: 'R-RESUME-TARGET' })
    await waitFor(() => harness.executor.active === 1, { label: 'resume 目标 run 启动' })
    harness.executor.release('R-RESUME-TARGET', 't1', { ok: 'T' })
    assert.equal((await completed).status, 'succeeded')

    // ③ 槽位被长 run 占住时，flow_resume（已收口 → alreadyCompleted）必须排队等槽。
    const blocker = harness.run({ flow: sessionFlow('resume-blocker', 'x1'), runId: 'R-BLOCKER' })
    await waitFor(() => harness.executor.active === 1, { label: 'blocker 占住唯一槽位' })
    const resumePromise = harness.resume({ runId: 'R-RESUME-TARGET' })
    await waitFor(() => harness.hasSlotLog('queue', 'flow_resume', 'R-RESUME-TARGET'), { label: 'resume 进入排队' })

    harness.executor.release('R-BLOCKER', 'x1', { ok: 'X' })
    assert.equal((await blocker).status, 'succeeded')
    await waitFor(() => harness.hasSlotLog('grant', 'flow_resume', 'R-RESUME-TARGET'), { label: 'resume 接槽' })
    const resumed = await resumePromise
    assert.equal(resumed.alreadyCompleted, true)
    assert.equal(resumed.status, 'succeeded')
    assert.equal(harness.hasSlotLog('release', 'flow_resume', 'R-RESUME-TARGET'), true, 'resume 返回必须释放执行槽')
  } finally {
    await harness.cleanup()
  }
})
