/**
 * URE/T-U06（docs/16 U-R20 / docs/17 FR-U16 / docs/19 §4.1）：queuedMs 观测（插件侧，只读透传）。
 *
 * 覆盖（K 侧适配层透传见 flow-core/test/ure-tu06-adapter-queued-at.test.js）：
 *  ① [U-39 正] 未排队：flow_run 返回体恒有 queuedAt / queuedMs 两键（null / 0），journal 冻结 null，渲染无 queue 行；
 *  ② [U-39 正] 排队（maxConcurrentRuns=1 FIFO）：queuedAt = 入队时刻；flow_run / flow_status / flow_resume 三面同值；
 *     queuedMs = max(0, run/started.ts − run/created.payload.queuedAt)；渲染一行 queue: waited；
 *  ③ 引擎时钟域：入队时刻取引擎 clock.now()（引擎未暴露 clock → Date.now()）；仅排队过的 run 把 queuedAt 交给引擎；
 *  ④ 时间源失效：引擎 clock 抛错 → 排队照常授予，flow_run 记 queuedMs = null（不编造）；
 *  ⑤ 排队中 abort：既有 E_RUN_CANCELLED{queued:true} 零副作用不变，返回体不带排队观测键；
 *  ⑥⑦⑧ 纯函数：resolveQueueObservation / createRunSlots / queueObservationFromJournal；
 *  ⑨ 引擎不冻结 queuedAt（旧内核 / 无 journal 的引擎）→ 回落槽位实测值 + 快照 startedAt；
 * ⑪ [U-39 正] 门禁挂起 → flow_resume 续跑：排队观测不被 resume 时刻虚增（读面只认账本 run/started.ts）；
 * ⑫ [负] 引擎抛错：错误返回不承诺 queuedAt / queuedMs 两键（取消早退同口径）；finally 已释放执行槽。
 *
 * 夹具：真 flow-core 引擎 + 受控 fake executor（不真起 DSH 会话）；工具面走 createFlowTools。
 */

import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { mkdtemp, rm } from 'node:fs/promises'

import { createFlowTools, createRunSlots, queueObservationFromJournal, resolveQueueObservation } from '../lib/tools.js'
import * as flowCore from '../flow-core/index.js'

// ===================== 通用夹具 =====================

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

async function waitFor(predicate, { timeoutMs = 3000, intervalMs = 2, label = 'waitFor' } = {}) {
  const startedAt = Date.now()
  for (;;) {
    if (predicate()) return
    if (Date.now() - startedAt > timeoutMs) throw new Error(`[ure/queued-ms] ${label} 超时（${timeoutMs}ms）`)
    await new Promise((resolve) => setTimeout(resolve, intervalMs))
  }
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

function makeFakeExecutor() {
  const executor = {
    active: 0,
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

function sessionFlow(id, nodeId) {
  return { id, dslVersion: '0.1', nodes: [{ id: nodeId, type: 'session', input: { prompt: `do ${nodeId}` } }], edges: [] }
}

/**
 * 真 flow-core 引擎 + createFlowTools 工具面。
 * - `clock`：给引擎句柄挂时钟（验证「引擎时钟域优先」）；生产适配层不带 clock → 回落 Date.now()。
 * - `spy`：记录交给 engine.run 的请求对象。
 * - `core`：整体替换引擎句柄（不冻结 queuedAt / 无 journal 的引擎）。
 */
async function makeHarness(options = {}) {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'ure-queued-ms-'))
  const storageDir = path.join(workspace, '.dsh-flow')
  const executor = options.executor ?? makeFakeExecutor()
  const requests = []
  let core
  if (options.core !== undefined) {
    core = options.core
  } else {
    const engine = flowCore.createEngine({ executor, config: {} })
    core = { ...engine, verifyJournal: flowCore.verifyJournal, engineInfo: { kind: 'flow-core' } }
    if (options.spy === true) {
      const original = engine.run.bind(engine)
      core.run = async (request) => {
        requests.push(request)
        return original(request)
      }
    }
  }
  if (options.clock !== undefined) core = { ...core, clock: options.clock }
  const logs = []
  const definitions = createFlowTools({
    engineResolver: { get: async () => core },
    config: { storageDir, ...(options.config ?? {}) },
    log: (message) => logs.push(String(message)),
    ports: options.ports ?? {},
  })
  const tools = new Map(definitions.map((definition) => [definition.name, definition]))
  const makeExec = (signal) => ({
    agent: { session: { id: 'ses-ure-queued-ms' } },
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
    requests,
    run: call('flow_run'),
    resume: call('flow_resume'),
    status: call('flow_status'),
    render: (name, value) => tools.get(name).output.render({}, value).map((item) => item.text).join('\n'),
    journalLines(runId) {
      const file = path.join(storageDir, 'runs', `${runId}.jsonl`)
      if (!fs.existsSync(file)) return []
      return fs
        .readFileSync(file, 'utf8')
        .split('\n')
        .filter((line) => line.trim() !== '')
        .map((line) => JSON.parse(line))
    },
    entryOf(runId, event) {
      return hJournalEntry(this, runId, event)
    },
    hasSlotLog(kind, tool, runId) {
      return logs.some((message) => message.includes(`flow slots: ${kind}`) && message.includes(`${tool} ${runId}`))
    },
    cleanup: () => rm(workspace, { recursive: true, force: true }),
  }
}

function hJournalEntry(harness, runId, event) {
  const entry = harness.journalLines(runId).find((item) => item.event === event)
  assert.ok(entry !== undefined, `journal 缺 ${event}`)
  return entry
}

/** 「A 占槽、B 入队」：返回 B 的入队时刻上下界（wall clock）。 */
async function enqueueSecond(harness, flowB, runIdB) {
  const before = Date.now()
  const runB = harness.run({ flow: flowB, runId: runIdB }, {})
  await waitFor(() => harness.hasSlotLog('queue', 'flow_run', runIdB), { label: `${runIdB} 进入排队` })
  const after = Date.now()
  return { runB, before, after }
}

// ===================== ① 未排队 =====================

test('[U-39 正] 未排队：返回体恒有 queuedAt / queuedMs 两键（null / 0），journal 冻结 null，渲染无 queue 行，flow_status 同值', async () => {
  const harness = await makeHarness()
  try {
    const run = harness.run({ flow: sessionFlow('p1', 'a1'), runId: 'R-P1' })
    await waitFor(() => harness.executor.pending.has('R-P1:a1'), { label: '开始执行' })
    harness.executor.release('R-P1', 'a1', { ok: 'A' })
    const result = await run

    assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
    assert.equal('queuedAt' in result, true, '返回体恒有 queuedAt 键')
    assert.equal('queuedMs' in result, true, '返回体恒有 queuedMs 键')
    assert.equal(result.queuedAt, null)
    assert.equal(result.queuedMs, 0)
    assert.equal(harness.entryOf('R-P1', 'run/created').payload.queuedAt, null, '未排队 → 内核冻结 null')

    const status = await harness.status({ runId: 'R-P1' })
    assert.equal(status.status, 'succeeded')
    assert.equal(status.queuedAt, null)
    assert.equal(status.queuedMs, 0)

    const text = harness.render('flow_run', result)
    assert.equal(text.includes('queue: waited'), false, '未排队不渲染 queue 行')
    assert.equal(harness.hasSlotLog('queue', 'flow_run', 'R-P1'), false, '未排队不得有 queue 日志')
  } finally {
    await harness.cleanup()
  }
})

// ===================== ② 排队 =====================

test('[U-39 正] 排队（maxConcurrentRuns=1 FIFO）：queuedAt=入队时刻；三面同值；queuedMs = max(0, run/started.ts − queuedAt)；journal 同值；渲染一行', async () => {
  const harness = await makeHarness({ config: { maxConcurrentRuns: 1 } })
  try {
    // 对真实适配层句柄断言（半恒真的 harness.core 断言已废弃）：生产适配层句柄不带 clock，
    // 故槽位入队时刻回落 Date.now()（引擎时钟域优先仅在 clock 存在时生效）。
    assert.equal(flowCore.createEngine({ executor: harness.executor, config: {} }).clock, undefined, '生产适配层句柄不带 clock，故槽位入队时刻回落 Date.now()')
    const runA = harness.run({ flow: sessionFlow('p2a', 'a1'), runId: 'R-P2-A' })
    await waitFor(() => harness.executor.pending.has('R-P2-A:a1'), { label: 'A 开始执行' })

    const { runB, before, after } = await enqueueSecond(harness, sessionFlow('p2b', 'b1'), 'R-P2-B')
    assert.equal(harness.executor.calls.some((call) => call.runId === 'R-P2-B'), false, '排队中零执行')

    await sleep(60) // 排队至少 60ms 后才放行（queuedMs 下界）
    harness.executor.release('R-P2-A', 'a1', { ok: 'A' })
    const resultA = await runA
    assert.equal(resultA.status, 'succeeded', JSON.stringify(resultA.error))
    assert.equal(resultA.queuedAt, null, 'A 未排队')
    assert.equal(resultA.queuedMs, 0)

    await waitFor(() => harness.executor.pending.has('R-P2-B:b1'), { label: 'B 接槽开始执行' })
    assert.equal(harness.hasSlotLog('grant', 'flow_run', 'R-P2-B'), true)
    harness.executor.release('R-P2-B', 'b1', { ok: 'B' })
    const resultB = await runB
    assert.equal(resultB.status, 'succeeded', JSON.stringify(resultB.error))

    // 入队时刻 = 进入执行槽 FIFO 的时刻（wall clock 上下界内）
    assert.equal(Number.isFinite(resultB.queuedAt), true, '排队过 → queuedAt 为有限数')
    assert.ok(before <= resultB.queuedAt && resultB.queuedAt <= after, `入队时刻须落在 [before, after]：${resultB.queuedAt}`)

    // 数值自洽：queuedMs = max(0, run/started.ts − run/created.payload.queuedAt)
    const created = harness.entryOf('R-P2-B', 'run/created')
    const started = harness.entryOf('R-P2-B', 'run/started')
    assert.equal(created.payload.queuedAt, resultB.queuedAt, 'journal 冻结值 = 返回体 queuedAt')
    const expected = Math.max(0, started.ts - created.payload.queuedAt)
    assert.equal(resultB.queuedMs, expected, 'queuedMs 以账本两个时间戳为准')
    assert.ok(resultB.queuedMs >= 60, `排队 ≥60ms 才放行：queuedMs=${resultB.queuedMs}`)

    // 与快照 startedAt（引擎 runStart，早于 run/started 1–3ms）的关系：毫秒级接近且不小于
    const bySnapshot = Date.parse(resultB.startedAt) - resultB.queuedAt
    assert.ok(Number.isFinite(bySnapshot) && bySnapshot >= 0, `快照 startedAt 须晚于入队时刻：${bySnapshot}`)
    assert.ok(resultB.queuedMs >= bySnapshot && resultB.queuedMs - bySnapshot < 5000, '与快照 startedAt 毫秒级接近')

    // 三面同值：flow_status / flow_resume 只认账本（resume 不得用 resume 时刻虚增）
    const status = await harness.status({ runId: 'R-P2-B' })
    assert.equal(status.queuedAt, resultB.queuedAt)
    assert.equal(status.queuedMs, resultB.queuedMs)
    const resumed = await harness.resume({ runId: 'R-P2-B' })
    assert.equal(resumed.alreadyCompleted, true)
    assert.equal(resumed.queuedAt, resultB.queuedAt)
    assert.equal(resumed.queuedMs, resultB.queuedMs, 'resume 读面不得用 resume 时刻虚增等待时长')

    // 渲染：排队过才有且仅有一行
    const text = harness.render('flow_run', resultB)
    const expectedLine = `queue: waited ${resultB.queuedMs}ms in run slot queue (queuedAt=${new Date(resultB.queuedAt).toISOString()})`
    assert.ok(text.includes(expectedLine), `渲染须含一行排队观测：\n${text}`)
    assert.equal(text.split('queue: waited').length - 1, 1, '恰一行')

    // 排队日志序：queue → grant
    const queueIndex = harness.logs.findIndex((message) => message.includes('flow slots: queue flow_run R-P2-B'))
    const grantIndex = harness.logs.findIndex((message) => message.includes('flow slots: grant flow_run R-P2-B'))
    assert.ok(queueIndex >= 0 && grantIndex > queueIndex)
  } finally {
    await harness.cleanup()
  }
})

// ===================== ③ 引擎时钟域 =====================

test('[引擎时钟域] 入队时刻取引擎 clock.now()；仅排队过的 run 把 queuedAt 交给引擎（未排队的请求无此键）', async () => {
  const FIXED = 12_345_000
  const harness = await makeHarness({ config: { maxConcurrentRuns: 1 }, clock: { now: () => FIXED }, spy: true })
  try {
    const runA = harness.run({ flow: sessionFlow('p3a', 'a1'), runId: 'R-P3-A' })
    await waitFor(() => harness.executor.pending.has('R-P3-A:a1'), { label: 'A 开始执行' })
    const { runB } = await enqueueSecond(harness, sessionFlow('p3b', 'b1'), 'R-P3-B')
    harness.executor.release('R-P3-A', 'a1', { ok: 'A' })
    await runA
    await waitFor(() => harness.executor.pending.has('R-P3-B:b1'), { label: 'B 接槽开始执行' })
    harness.executor.release('R-P3-B', 'b1', { ok: 'B' })
    const resultB = await runB

    assert.equal(harness.requests.length, 2)
    assert.equal('queuedAt' in harness.requests[0], false, '未排队的 run 不向引擎传 queuedAt')
    assert.equal(harness.requests[1].queuedAt, FIXED, '排队过的 run 把引擎时钟域的入队时刻交给引擎')
    assert.equal(harness.entryOf('R-P3-B', 'run/created').payload.queuedAt, FIXED, '内核冻结引擎时钟域的值')
    assert.equal(resultB.queuedAt, FIXED)
    // 数值自洽公式不随时钟域改变：queuedMs = max(0, run/started.ts − queuedAt)
    const started = harness.entryOf('R-P3-B', 'run/started')
    assert.equal(resultB.queuedMs, Math.max(0, started.ts - FIXED))
  } finally {
    await harness.cleanup()
  }
})

// ===================== ④ 时间源失效 =====================

test('[时间源失效] 引擎 clock 抛错 → 排队照常授予；flow_run 记 queuedMs = null（确知排队过但时刻未知，不编造）；读面 {null, 0}', async () => {
  const harness = await makeHarness({
    config: { maxConcurrentRuns: 1 },
    clock: {
      now() {
        throw new Error('clock down')
      },
    },
  })
  try {
    const runA = harness.run({ flow: sessionFlow('p4a', 'a1'), runId: 'R-P4-A' })
    await waitFor(() => harness.executor.pending.has('R-P4-A:a1'), { label: 'A 开始执行' })
    const { runB } = await enqueueSecond(harness, sessionFlow('p4b', 'b1'), 'R-P4-B')
    harness.executor.release('R-P4-A', 'a1', { ok: 'A' })
    await runA
    await waitFor(() => harness.executor.pending.has('R-P4-B:b1'), { label: 'B 接槽开始执行' })
    harness.executor.release('R-P4-B', 'b1', { ok: 'B' })
    const resultB = await runB

    assert.equal(resultB.status, 'succeeded', JSON.stringify(resultB.error), '时间源失效不影响排队授予')
    assert.equal(resultB.queuedAt, null)
    assert.equal(resultB.queuedMs, null, '未知 = null，不得编造 0')
    assert.equal(harness.entryOf('R-P4-B', 'run/created').payload.queuedAt, null)
    assert.equal(harness.render('flow_run', resultB).includes('queue: waited'), false)
    const status = await harness.status({ runId: 'R-P4-B' })
    assert.deepEqual({ queuedAt: status.queuedAt, queuedMs: status.queuedMs }, { queuedAt: null, queuedMs: 0 }, '读面只认账本：账本无入队时刻')
  } finally {
    await harness.cleanup()
  }
})

// ===================== ⑤ 排队中 abort =====================

test('[取消] 排队中 abort：E_RUN_CANCELLED{queued:true} 零副作用不变（不执行、不落 journal、不落 queuedAt）', async () => {
  const harness = await makeHarness({ config: { maxConcurrentRuns: 1 } })
  try {
    const runA = harness.run({ flow: sessionFlow('p5a', 'a1'), runId: 'R-P5-A' })
    await waitFor(() => harness.executor.pending.has('R-P5-A:a1'), { label: 'A 开始执行' })

    const controller = new AbortController()
    const runB = harness.run({ flow: sessionFlow('p5b', 'b1'), runId: 'R-P5-B' }, { signal: controller.signal })
    await waitFor(() => harness.hasSlotLog('queue', 'flow_run', 'R-P5-B'), { label: 'B 进入排队' })

    controller.abort('调用方取消排队')
    const resultB = await runB
    assert.equal(resultB.ok, false)
    assert.equal(resultB.error.code, 'E_RUN_CANCELLED')
    assert.equal(resultB.error.queued, true)
    assert.equal(resultB.error.maxConcurrentRuns, 1)
    assert.equal('queuedAt' in resultB, false, '排队观测只挂在成功返回体上')
    assert.equal('queuedMs' in resultB, false)
    assert.equal(harness.hasSlotLog('abort', 'flow_run', 'R-P5-B'), true)
    assert.equal(harness.executor.calls.some((call) => call.runId === 'R-P5-B'), false)
    assert.equal(fs.existsSync(path.join(harness.storageDir, 'runs', 'R-P5-B.jsonl')), false, '排队 abort 不得落 journal')

    harness.executor.release('R-P5-A', 'a1', { ok: 'A' })
    const resultA = await runA
    assert.equal(resultA.status, 'succeeded', JSON.stringify(resultA.error))
  } finally {
    await harness.cleanup()
  }
})

// ===================== ⑥ 纯函数：resolveQueueObservation =====================

test('[纯函数] resolveQueueObservation：未排队 0 / 起点不可得 null / 负差钳 0 / ISO 字符串起点 / 非数 queuedAt 视为未排队', () => {
  const cases = [
    [{}, { queuedAt: null, queuedMs: 0 }],
    [{ queuedAt: null }, { queuedAt: null, queuedMs: 0 }],
    [{ queuedAt: undefined, startedAt: 10 }, { queuedAt: null, queuedMs: 0 }],
    [{ queuedAt: 100, startedAt: 350 }, { queuedAt: 100, queuedMs: 250 }],
    [{ queuedAt: 100, startedAt: '1970-01-01T00:00:00.350Z' }, { queuedAt: 100, queuedMs: 250 }],
    [{ queuedAt: 100, startedAt: 50 }, { queuedAt: 100, queuedMs: 0 }],
    [{ queuedAt: 100, startedAt: undefined }, { queuedAt: 100, queuedMs: null }],
    [{ queuedAt: 100, startedAt: 'garbage' }, { queuedAt: 100, queuedMs: null }],
    [{ queuedAt: 100, startedAt: Number.NaN }, { queuedAt: 100, queuedMs: null }],
    [{ queuedAt: null, queued: true }, { queuedAt: null, queuedMs: null }],
    [{ queuedAt: '100', startedAt: 200 }, { queuedAt: null, queuedMs: 0 }],
  ]
  for (const [input, expected] of cases) {
    assert.deepEqual(resolveQueueObservation(input), expected, JSON.stringify(input))
  }
})

// ===================== ⑦ 纯函数：createRunSlots =====================

test('[纯函数] createRunSlots：queuedAt 只在排队过的授予上；now 可注入；时间源抛错 → null；release 幂等', async () => {
  const stamps = [1000, 5000, 9000]
  const slots = createRunSlots({ limit: 1, now: () => stamps.shift() })
  const first = await slots.acquire({ tool: 'flow_run', runId: 'R-S1' })
  assert.deepEqual({ queued: first.queued, queuedAt: first.queuedAt }, { queued: false, queuedAt: null })
  const queued = slots.acquire({ tool: 'flow_run', runId: 'R-S2' })
  assert.deepEqual(slots.stats(), { active: 1, queued: 1, limit: 1 })
  first.release()
  const second = await queued
  assert.deepEqual({ queued: second.queued, queuedAt: second.queuedAt }, { queued: true, queuedAt: 1000 })
  second.release()
  second.release()
  assert.deepEqual(slots.stats(), { active: 0, queued: 0, limit: 1 })

  const broken = createRunSlots({
    limit: 1,
    now() {
      throw new Error('clock down')
    },
  })
  const holder = await broken.acquire({ tool: 'flow_run', runId: 'R-B1' })
  const waiting = broken.acquire({ tool: 'flow_run', runId: 'R-B2' })
  holder.release()
  const granted = await waiting
  assert.deepEqual({ queued: granted.queued, queuedAt: granted.queuedAt }, { queued: true, queuedAt: null }, '时间源失效 → 仍授予，queuedAt 未知')
  granted.release()
})

// ===================== ⑧ 纯函数：queueObservationFromJournal =====================

test('[纯函数] queueObservationFromJournal：queuedAt 取账本、起点 run/started.ts → run/created.ts → 回落值；旧账本（无字段）= 未排队', () => {
  const created = { event: 'run/created', ts: 1000, payload: {} }
  const createdQueued = { event: 'run/created', ts: 1000, payload: { queuedAt: 900 } }
  const createdLate = { event: 'run/created', ts: 5000, payload: {} }
  const started = { event: 'run/started', ts: 1120, payload: { ownerSessionId: null } }

  assert.deepEqual(queueObservationFromJournal([createdQueued, started]), { queuedAt: 900, queuedMs: 220 }, '起点 = run/started.ts')
  assert.deepEqual(queueObservationFromJournal([created, started]), { queuedAt: null, queuedMs: 0 }, '旧账本无 queuedAt 字段 = 未排队')
  assert.deepEqual(queueObservationFromJournal([createdQueued]), { queuedAt: 900, queuedMs: 100 }, '无 run/started → 起点用 run/created.ts')
  // 引擎未冻结（账本无值）→ 回落调用方实测值；起点仍优先账本时间戳（不用回落 startedAt）
  assert.deepEqual(
    queueObservationFromJournal([createdLate], { queuedAt: 4900, startedAt: 9, queued: true }),
    { queuedAt: 4900, queuedMs: 100 },
  )
  assert.deepEqual(queueObservationFromJournal(undefined), { queuedAt: null, queuedMs: 0 })
  assert.deepEqual(queueObservationFromJournal([]), { queuedAt: null, queuedMs: 0 })
  // builtin 历史条目形态（type 而非 event）
  assert.deepEqual(queueObservationFromJournal([{ type: 'run/created', ts: 2000, payload: { queuedAt: 1500 } }]), { queuedAt: 1500, queuedMs: 500 })
})

// ===================== ⑨ 引擎不冻结 queuedAt =====================

test('[引擎兼容] 引擎不冻结 queuedAt（旧内核：账本记 null）→ 回落槽位实测值，queuedMs 仍以 run/started.ts 为起点', async () => {
  const executor = makeFakeExecutor()
  const engine = flowCore.createEngine({ executor, config: {} })
  const core = {
    ...engine,
    kind: 'flow-core',
    verifyJournal: flowCore.verifyJournal,
    engineInfo: { kind: 'flow-core' },
    async run({ queuedAt: _dropped, ...request }) {
      return engine.run(request)
    },
  }
  const harness = await makeHarness({ config: { maxConcurrentRuns: 1 }, core, executor })
  try {
    const runA = harness.run({ flow: sessionFlow('p9a', 'a1'), runId: 'R-P9-A' })
    await waitFor(() => harness.executor.pending.has('R-P9-A:a1'), { label: 'A 开始执行' })
    const { runB, before, after } = await enqueueSecond(harness, sessionFlow('p9b', 'b1'), 'R-P9-B')
    harness.executor.release('R-P9-A', 'a1', { ok: 'A' })
    await runA
    await waitFor(() => harness.executor.pending.has('R-P9-B:b1'), { label: 'B 接槽开始执行' })
    harness.executor.release('R-P9-B', 'b1', { ok: 'B' })
    const resultB = await runB

    assert.equal(resultB.status, 'succeeded', JSON.stringify(resultB.error))
    assert.equal(harness.entryOf('R-P9-B', 'run/created').payload.queuedAt, null, '该引擎不冻结 queuedAt')
    assert.equal(Number.isFinite(resultB.queuedAt), true)
    assert.ok(before <= resultB.queuedAt && resultB.queuedAt <= after, '回落值 = 槽位实测入队时刻')
    const started = harness.entryOf('R-P9-B', 'run/started')
    assert.equal(resultB.queuedMs, Math.max(0, started.ts - resultB.queuedAt))
    const status = await harness.status({ runId: 'R-P9-B' })
    assert.deepEqual({ queuedAt: status.queuedAt, queuedMs: status.queuedMs }, { queuedAt: null, queuedMs: 0 }, '读面只认账本')
  } finally {
    await harness.cleanup()
  }
})

test('[引擎兼容] 无 journal 的引擎（不认 queuedAt）→ 返回体带槽位实测 queuedAt，queuedMs = max(0, 快照 startedAt − queuedAt)，不抛错', async () => {
  const stubRequests = []
  const holds = new Map()
  const stub = {
    kind: 'builtin',
    engineInfo: { kind: 'builtin' },
    run(request) {
      stubRequests.push(request)
      return new Promise((resolve) => holds.set(request.runId, { request, resolve }))
    },
  }
  /** 放行 stub run：startedAt = 放行时刻（受控）。 */
  const releaseStub = (runId) => {
    const releasedAt = Date.now()
    holds.get(runId).resolve({
      runId,
      status: 'succeeded',
      startedAt: new Date(releasedAt).toISOString(),
      endedAt: new Date(releasedAt + 5).toISOString(),
      nodes: [{ id: 's1', status: 'succeeded', output: { ok: true } }],
      outputs: {},
      error: null,
    })
    return releasedAt
  }
  const harness = await makeHarness({ config: { maxConcurrentRuns: 1 }, core: stub })
  try {
    const runA = harness.run({ flow: sessionFlow('p9c', 'a1'), runId: 'R-P9-C' })
    await waitFor(() => holds.has('R-P9-C'), { label: 'C 进入 stub 引擎' })
    assert.equal('queuedAt' in stubRequests[0], false, '未排队不传 queuedAt')

    const { runB, before, after } = await enqueueSecond(harness, sessionFlow('p9d', 'b1'), 'R-P9-D')
    assert.equal(stubRequests.length, 1, '排队中引擎未收到 B')
    const releasedAt = releaseStub('R-P9-C')
    const resultC = await runA
    assert.equal(resultC.status, 'succeeded', JSON.stringify(resultC.error))
    assert.deepEqual({ queuedAt: resultC.queuedAt, queuedMs: resultC.queuedMs }, { queuedAt: null, queuedMs: 0 })

    await waitFor(() => holds.has('R-P9-D'), { label: 'D 接槽进入 stub 引擎' })
    assert.equal('queuedAt' in stubRequests[1], true, '排队过的 run 向引擎传了 queuedAt')
    assert.ok(Number.isFinite(stubRequests[1].queuedAt))
    const startedAt = releaseStub('R-P9-D')
    const resultB = await runB

    assert.equal(resultB.status, 'succeeded', JSON.stringify(resultB.error))
    assert.ok(before <= resultB.queuedAt && resultB.queuedAt <= after, '回落值 = 槽位实测入队时刻')
    assert.equal(resultB.queuedAt, stubRequests[1].queuedAt)
    assert.equal(resultB.queuedMs, Math.max(0, startedAt - resultB.queuedAt), '无 journal → 起点回落快照 startedAt')
    assert.equal(fs.existsSync(path.join(harness.storageDir, 'runs', 'R-P9-D.jsonl')), false, '该引擎不落 journal')
  } finally {
    await harness.cleanup()
  }
})

// ===================== ⑪ 门禁挂起 → resume 续跑 =====================

/** 记录 ref 的假审批端口（沿用 m1-gate.test.mjs 的 fakeMintPort 写法：mint 是唯一 ref 入口）。 */
function fakeMintPort({ pendingRef = 'APR-PENDING' } = {}) {
  const issued = new Map()
  const port = {
    available: () => true,
    calls: [],
    issued,
    async request(request) {
      port.calls.push(request)
      return { kind: 'pending', ref: pendingRef }
    },
    mint(ref, value) {
      issued.set(ref, value)
    },
    verifyRef({ ref, gateId, decision }) {
      const found = issued.get(ref)
      if (found === undefined) return { valid: false, reason: 'forged ref' }
      if (found.gateId !== gateId) return { valid: false, reason: 'gate mismatch' }
      return { valid: true, source: found.source, decision: found.decision ?? decision }
    },
  }
  return port
}

/** human_gate → session 的两节点流程（B 排队后开跑并停在人工门）。 */
function gateThenSessionFlow(id) {
  return {
    id,
    dslVersion: '0.1',
    nodes: [
      { id: 'g', type: 'human_gate', input: { prompt: '是否继续？', choices: ['approve', 'reject'] }, timeoutMs: 3_600_000 },
      { id: 's1', type: 'session', input: { prompt: 'after gate' } },
    ],
    edges: [{ from: 'g', to: 's1' }],
  }
}

test('[U-39 正] 门禁挂起 → flow_resume 续跑：排队观测不被 resume 时刻虚增（读面只认账本 run/started.ts，不用 resume 快照 startedAt）', async () => {
  const port = fakeMintPort({ pendingRef: 'APR-U11-PENDING' })
  const harness = await makeHarness({ config: { maxConcurrentRuns: 1 }, ports: { approvalPort: port } })
  try {
    const runA = harness.run({ flow: sessionFlow('p11a', 'a1'), runId: 'R-P11-A' })
    await waitFor(() => harness.executor.pending.has('R-P11-A:a1'), { label: 'A 开始执行' })

    // B 含 human_gate：A 占槽期间 B 只能排队（queuedAt 在此期间成立）
    const runB = harness.run({ flow: gateThenSessionFlow('p11b'), runId: 'R-P11-B' })
    await waitFor(() => harness.hasSlotLog('queue', 'flow_run', 'R-P11-B'), { label: 'B 进入排队' })
    await sleep(60) // 排队 ≥60ms 后才放行（X.queuedMs 下界）
    harness.executor.release('R-P11-A', 'a1', { ok: 'A' })
    const resultA = await runA
    assert.equal(resultA.status, 'succeeded', JSON.stringify(resultA.error))

    // B 拿到槽（grant）→ 开跑 → 停在人工门（审批端口返回 pending）→ flow_run 返回 suspended
    await waitFor(() => harness.hasSlotLog('grant', 'flow_run', 'R-P11-B'), { label: 'B 接槽' })
    const resultB = await runB
    assert.equal(resultB.status, 'suspended', JSON.stringify(resultB.error))
    assert.equal(Array.isArray(resultB.gates), true)
    assert.equal(resultB.gates.length, 1)
    const gateId = resultB.gates[0].gateId
    const X = { queuedAt: resultB.queuedAt, queuedMs: resultB.queuedMs }
    assert.equal(Number.isFinite(X.queuedAt), true, 'B 排队过 → queuedAt 为有限数')
    assert.ok(X.queuedMs >= 60, `排队 ≥60ms 才放行：queuedMs=${X.queuedMs}`)

    // sleep 之后 resume：内核 resume 会重置 runStart（快照 startedAt 前移），读面不得随之虚增
    await sleep(60)
    port.mint('APR-U11-APPROVE', { gateId, decision: 'approve', source: 'human' })
    const resumePromise = harness.resume({
      runId: 'R-P11-B',
      gate: { gateId, decision: 'approve', approvalRef: 'APR-U11-APPROVE' },
    })
    await waitFor(() => harness.executor.pending.has('R-P11-B:s1'), { label: 'approve 后 gate 后续节点开跑' })
    harness.executor.release('R-P11-B', 's1', { ok: 'after-gate' })
    const resumed = await resumePromise

    assert.equal(resumed.status, 'succeeded', JSON.stringify(resumed.error))
    assert.equal(resumed.queuedAt, X.queuedAt, 'resume 读面 queuedAt 与首次相同（只认账本 run/created.payload.queuedAt）')
    assert.equal(resumed.queuedMs, X.queuedMs, 'resume 读面 queuedMs 不被 resume 时刻虚增（只认账本 run/started.ts）')
    const status = await harness.status({ runId: 'R-P11-B' })
    assert.equal(status.status, 'succeeded')
    assert.equal(status.queuedAt, X.queuedAt)
    assert.equal(status.queuedMs, X.queuedMs)
  } finally {
    await harness.cleanup()
  }
})

// ===================== ⑫ 引擎抛错：错误返回不承诺两键 =====================

test('[负] 引擎抛错：错误返回不承诺 queuedAt / queuedMs 两键；执行槽已释放（finally 归还）', async () => {
  const harness = await makeHarness({ config: { maxConcurrentRuns: 1 } })
  try {
    // 包一层 core.run：B 拿到槽之后抛错（flow_run 先取执行槽再调 engine.run → B 先排队 → 获槽 → 抛错）
    const originalRun = harness.core.run.bind(harness.core)
    let broken = false
    harness.core.run = async (request) => {
      if (broken === true && request?.runId === 'R-P12-B') throw new Error('boom-after-queue')
      return originalRun(request)
    }

    const runA = harness.run({ flow: sessionFlow('p12a', 'a1'), runId: 'R-P12-A' })
    await waitFor(() => harness.executor.pending.has('R-P12-A:a1'), { label: 'A 开始执行' })
    broken = true
    const runB = harness.run({ flow: sessionFlow('p12b', 'b1'), runId: 'R-P12-B' })
    await waitFor(() => harness.hasSlotLog('queue', 'flow_run', 'R-P12-B'), { label: 'B 进入排队' })
    await sleep(60)
    harness.executor.release('R-P12-A', 'a1', { ok: 'A' })
    const resultA = await runA
    assert.equal(resultA.status, 'succeeded', JSON.stringify(resultA.error))

    const resultB = await runB
    assert.equal(resultB.ok, false)
    assert.equal(resultB.error.code, 'E_INTERNAL', JSON.stringify(resultB.error))
    assert.equal('queuedAt' in resultB, false, '错误返回顶层不承诺 queuedAt 键（取消早退同口径）')
    assert.equal('queuedMs' in resultB, false, '错误返回顶层不承诺 queuedMs 键（取消早退同口径）')
    // 错误返回体任何层级都不承诺两键：error 对象内同样不得出现，序列化全文也不得含键名子串
    // （变异若把两键并进 errorResultFromThrown 的 extra，会落在 result.error.* 下 → 此处必红）。
    assert.equal('queuedAt' in resultB.error, false, '错误返回体任何层级都不承诺 queuedAt：result.error 内不得出现')
    assert.equal('queuedMs' in resultB.error, false, '错误返回体任何层级都不承诺 queuedMs：result.error 内不得出现')
    assert.equal(JSON.stringify(resultB).includes('queuedAt'), false, '错误返回体序列化全文不得含 "queuedAt" 子串')
    assert.equal(JSON.stringify(resultB).includes('queuedMs'), false, '错误返回体序列化全文不得含 "queuedMs" 子串')

    // 还原 core.run → 新 run 立即拿到槽（证明 finally 已释放执行槽，无泄漏）
    harness.core.run = originalRun
    const runC = harness.run({ flow: sessionFlow('p12c', 'c1'), runId: 'R-P12-C' })
    await waitFor(() => harness.executor.pending.has('R-P12-C:c1'), { label: 'C 立即接槽' })
    harness.executor.release('R-P12-C', 'c1', { ok: 'C' })
    const resultC = await runC
    assert.equal(resultC.status, 'succeeded', JSON.stringify(resultC.error))
    assert.equal(resultC.queuedAt, null, '槽已释放 → C 未排队')
    assert.equal(resultC.queuedMs, 0)
  } finally {
    await harness.cleanup()
  }
})
