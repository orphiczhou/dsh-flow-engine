/**
 * URE/T-U09（K-5）深度与并发治理（根侧）——U-08 负 / U-51 根侧 / AI-7a / AI-7b / AI-17。
 *
 * 口径：
 *   - 剩余深度校验 API（`18` §3）：`depth + requiredSessionDepth ≤ maxSessionDepth`，不足 → `E_SCOPE_DEPTH`
 *     （与预算耗尽 `E_SCOPE_EXHAUSTED` 两码分判——`20` AI-6）；dag 面根 run 在任何 `node/start` 之前校验；
 *     `maxSessionDepth` = 调用方声明的剩余会话层数（缺省宿主上限 5；非法 → `E_USAGE` 零副作用）。
 *   - 并发按高水位判（`20` AI-7b）：采样点 = 每次 `node/spawned` 与每条节点终态事件之后各落一条 `scope/check`；
 *     高水位 = max(历史高水位, 本层在跑 + 子层占用)，跨 resume 取账本最大值（单调不回零，U-51）；
 *     合并在跑 > 上限 → 留痕后拒绝 `E_SCOPE_EXHAUSTED`。
 *   - 时长两式各自落账（AI-7a / U-ADR-017）：`wallMs` 自创建起；`activeMs = wallMs − pausedMs`（门禁等待窗口）。
 *   - 取消锚点之后不再采样（AI-17 锚点后白名单不含 `scope/check`）。
 *
 * engineFace 隔离（docs/19 §4 抬头）：以上新语义只对 `dag` 面生效；`flow` 面（缺省）保持 M1 行为
 * （不采样、不读取 `maxSessionDepth`）。
 *
 * P0 根侧边界（如实登记，不算已支持）：子层占用恒 0（跨层高水位合并 = T-U08）；根侧
 * `effectiveConcurrency ≤ maxConcurrency` 恒成立，故引擎内的超额拒绝路径不可达（仅纯函数层可测）。
 */
import test from 'node:test'
import assert from 'node:assert/strict'

import { FlowEngine, JOURNAL_EVENT, SimulatedCrash, createMemoryJournal, validateFlowDefinition, verifyJournal } from '../index.js'
import { FakeSessionExecutor } from '../src/executors.js'
import { VirtualClock } from '../src/clock.js'
import { FlowError } from '../src/errors.js'
import {
  HOST_MAX_SESSION_DEPTH,
  assertSessionDepth,
  checkConcurrency,
  concurrencyCapacity,
  createConcurrencyMeter,
  createRootScope,
  remainingSessionDepth,
  sampleConcurrency,
} from '../src/scope.js'
import { ControlledExecutor, entriesOf, flowDef, parallelFlow, runEndedPayload, sessionNode, waitFor } from './m1-helpers.mjs'

// ===================== 纯函数：夹具与助手 =====================

const LIMITS = Object.freeze({
  maxNodes: 10,
  maxWallClockMs: 60_000,
  maxRetriesTotal: 2,
  maxConcurrency: 3,
  maxLoopIterations: 4,
  maxNodeExecutions: 12,
  defaultNodeTimeoutMs: 1_000,
})

/** 根作用域（depth 可改写以模拟子层视角）。 */
function scopeAt({ depth = 0, maxSessionDepth = HOST_MAX_SESSION_DEPTH } = {}) {
  return { ...createRootScope({ limits: LIMITS, now: 0, maxSessionDepth }), depth }
}

/** 断言同步抛出指定错误码的 FlowError，返回该错误。 */
function captureFlowError(fn, code, label) {
  try {
    fn()
  } catch (err) {
    assert.ok(err instanceof FlowError, `${label}：须抛 FlowError（实得 ${String(err)}）`)
    assert.equal(err.code, code, `${label}：错误码（message=${err.message}）`)
    return err
  }
  return assert.fail(`${label}：未抛错（期望 ${code}）`)
}

// ===================== 纯函数：U-08 / U-51 =====================

test('[U-08] remainingSessionDepth / assertSessionDepth：5 − depth；不足 → E_SCOPE_DEPTH（details 带 remaining / required）', () => {
  assert.equal(HOST_MAX_SESSION_DEPTH, 5)
  assert.equal(remainingSessionDepth(scopeAt()), 5, '根：5 − 0')
  assert.equal(remainingSessionDepth(scopeAt({ maxSessionDepth: 3 })), 3, '调用方只余 3 层')
  assert.equal(remainingSessionDepth(scopeAt({ depth: 2 })), 3, '子层：5 − 2')

  // 通过：叶子 1 层；嵌套静态子图（外层无会话 + 内层有会话 + 叶子）= 2 层
  assert.deepEqual(assertSessionDepth(scopeAt(), { kind: 'leaf' }), { remaining: 5, required: 1 })
  const nested = { kind: 'declared', session: false, children: [{ kind: 'declared', session: true, children: [{ kind: 'leaf' }] }] }
  assert.deepEqual(assertSessionDepth(scopeAt({ depth: 2 }), nested), { remaining: 3, required: 2 })

  // 拒绝：depth 4 处动态子计划需 2 层（只有 1 层）；同规格在 depth 3 处通过（边界含等号）
  const rejected = captureFlowError(() => assertSessionDepth(scopeAt({ depth: 4 }), { kind: 'adaptive' }), 'E_SCOPE_DEPTH', 'adaptive@4')
  assert.deepEqual(
    { path: rejected.details.path, depth: rejected.details.depth, requiredSessionDepth: rejected.details.requiredSessionDepth, remaining: rejected.details.remaining },
    { path: '/', depth: 4, requiredSessionDepth: 2, remaining: 1 },
  )
  assert.deepEqual(assertSessionDepth(scopeAt({ depth: 3 }), { kind: 'adaptive' }), { remaining: 2, required: 2 })
  captureFlowError(() => assertSessionDepth(scopeAt({ depth: 4 }), nested), 'E_SCOPE_DEPTH', 'nested@4')

  // 拒绝：调用方声明 0 层（会话已在宿主深度顶）——根 run 连一个节点会话都开不出
  captureFlowError(() => assertSessionDepth(scopeAt({ maxSessionDepth: 0 }), { kind: 'leaf' }), 'E_SCOPE_DEPTH', 'maxSessionDepth=0')
  // 拒绝与预算耗尽两码分离：不得误用 E_SCOPE_EXHAUSTED
  assert.notEqual(rejected.code, 'E_SCOPE_EXHAUSTED')

  // 负例：非对象入参 → E_FLOW_CONFIG
  captureFlowError(() => remainingSessionDepth('scope'), 'E_FLOW_CONFIG', 'remainingSessionDepth(string)')
  captureFlowError(() => assertSessionDepth(null, { kind: 'leaf' }), 'E_FLOW_CONFIG', 'assertSessionDepth(null)')
})

test('[U-51] sampleConcurrency：高水位 = max(历史, 本层在跑 + 子层占用)；单调；纯函数不改入参；入参负例', () => {
  const meter = createConcurrencyMeter(3)
  assert.deepEqual(meter, { limit: 3, highWater: 0, samples: 0 })

  let sample = sampleConcurrency(meter, 2)
  assert.deepEqual(sample, { meter: { limit: 3, highWater: 2, samples: 1 }, running: 2, childResident: 0, merged: 2, highWater: 2, limit: 3 })
  // 回落不降高水位
  sample = sampleConcurrency(sample.meter, 1)
  assert.equal(sample.highWater, 2, '在跑数回落，高水位保持')
  assert.equal(sample.meter.samples, 2)
  // 子层占用合并：本层 1 + 子层 2 = 3
  sample = sampleConcurrency(sample.meter, 1, 2)
  assert.equal(sample.merged, 3)
  assert.equal(sample.highWater, 3)
  assert.deepEqual({ running: sample.running, childResident: sample.childResident }, { running: 1, childResident: 2 })
  // 单调：后续采样不回零
  assert.equal(sampleConcurrency(sample.meter, 0, 0).highWater, 3)
  // 纯函数：入参计量器未被改写
  assert.deepEqual(meter, { limit: 3, highWater: 0, samples: 0 })

  // 负例
  for (const bad of [0, -1, 1.5, '3', null, undefined]) {
    captureFlowError(() => createConcurrencyMeter(bad), 'E_FLOW_CONFIG', `createConcurrencyMeter(${String(bad)})`)
  }
  captureFlowError(() => sampleConcurrency(meter, -1), 'E_FLOW_CONFIG', 'running=-1')
  captureFlowError(() => sampleConcurrency(meter, 1, -1), 'E_FLOW_CONFIG', 'childResident=-1')
  captureFlowError(() => sampleConcurrency(meter, 1.5), 'E_FLOW_CONFIG', 'running=1.5')
  captureFlowError(() => sampleConcurrency('meter', 1), 'E_FLOW_CONFIG', 'meter 非对象')
})

test('[U-51] checkConcurrency / concurrencyCapacity：超额 → E_SCOPE_EXHAUSTED（留痕后拒绝）；等号合法；容量下限 0', () => {
  const meter = createConcurrencyMeter(3)
  // 超额：本层 1 + 子层 3 = 4 > 3 → 拒绝，details 带分项
  const rejected = captureFlowError(() => checkConcurrency(sampleConcurrency(meter, 1, 3), { path: '/' }), 'E_SCOPE_EXHAUSTED', 'merged=4')
  assert.deepEqual(rejected.details, { path: '/', running: 1, childResident: 3, limit: 3, concurrencyHighWater: 4 })
  // 等号合法：2 + 1 = 3
  const equal = checkConcurrency(sampleConcurrency(meter, 2, 1), { path: '/a' })
  assert.equal(equal.merged, 3)
  assert.equal(equal.meter.limit, 3, '计量器上限不被采样改写')

  // 准入容量 = limit − 子层占用，下限 0
  assert.equal(concurrencyCapacity(meter), 3)
  assert.equal(concurrencyCapacity(meter, 2), 1)
  assert.equal(concurrencyCapacity(meter, 5), 0, '子层占满 → 无空位')

  // 负例
  captureFlowError(() => concurrencyCapacity(meter, -1), 'E_FLOW_CONFIG', 'childResident=-1')
  captureFlowError(() => concurrencyCapacity(null), 'E_FLOW_CONFIG', 'meter=null')
  captureFlowError(() => checkConcurrency(null), 'E_FLOW_CONFIG', 'sample=null')
})

// ===================== 引擎：夹具与助手 =====================

function makeHarness(def, executor, runId) {
  const { flow, graph } = validateFlowDefinition(def)
  const clock = new VirtualClock(0, { autoAdvance: false }) // 时间只随测试 advance（wallMs 可精确断言）
  const engine = new FlowEngine({ executors: { default: executor, session: executor }, clock })
  // journal 的 ts 与引擎时钟同源（生产二者同为系统墙钟）：scope/check.wallMs 以 run/created.ts 为起点
  const journal = createMemoryJournal({ runId, recordVersion: 2, now: () => clock.now() })
  return { engine, clock, journal, compiled: { flow, graph, rawDsl: def }, runId }
}

/** start → s1 → s2 → end（线性）。 */
function linearDef({ id = 'ure-depth-linear', budgets, retry } = {}) {
  return flowDef({
    id,
    ...(budgets ? { budgets } : {}),
    nodes: [{ id: 'start', type: 'start' }, sessionNode('s1', retry ? { config: { retry } } : {}), sessionNode('s2'), { id: 'end', type: 'end' }],
    edges: [
      { from: 'start', to: 's1' },
      { from: 's1', to: 's2' },
      { from: 's2', to: 'end' },
    ],
  })
}

/** start → g（人工门）→ s2 → end。 */
function gateFirstDef() {
  return flowDef({
    id: 'ure-depth-gate-first',
    nodes: [
      { id: 'start', type: 'start' },
      { id: 'g', type: 'human_gate', title: 'g', config: { prompt: '是否批准？', timeoutMs: 3_600_000 } },
      sessionNode('s2'),
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'g' },
      { from: 'g', to: 's2' },
      { from: 's2', to: 'end' },
    ],
  })
}

/** 审批端口：request 恒 pending（run → SUSPENDED），ref 由测试 mint 后 resume。 */
function pendingApprovalPort(pendingRef = 'APR-PENDING') {
  const issued = new Map()
  return {
    available: () => true,
    async request() {
      return { kind: 'pending', ref: pendingRef }
    },
    mint(ref, value) {
      issued.set(ref, value)
    },
    verifyRef({ ref }) {
      const found = issued.get(ref)
      return found ? { valid: true, source: found.source, decision: found.decision } : { valid: false, reason: 'unknown approvalRef' }
    },
  }
}

const TRIGGER_EVENTS = new Set([JOURNAL_EVENT.NODE_SPAWNED, JOURNAL_EVENT.NODE_SETTLED])

const isTrigger = (entry) => TRIGGER_EVENTS.has(entry.event)
const samplesOf = (records) => entriesOf(records, JOURNAL_EVENT.SCOPE_CHECK)
const spawnedOf = (records) => entriesOf(records, JOURNAL_EVENT.NODE_SPAWNED).length
const maxHighWaterOf = (records) => samplesOf(records).reduce((max, entry) => Math.max(max, entry.payload.concurrencyHighWater), 0)

/** 采样点纪律：每条 node/spawned 与 node/settled 之后恰一条 scope/check（atSeq = 触发事件 seq），且 scope/check 只出现在触发事件之后。 */
function assertSamplingAdjacency(records, label) {
  const samples = samplesOf(records)
  let triggers = 0
  for (let index = 0; index < records.length; index += 1) {
    const entry = records[index]
    if (isTrigger(entry)) {
      triggers += 1
      const next = records[index + 1]
      assert.ok(next !== undefined && next.event === JOURNAL_EVENT.SCOPE_CHECK, `${label}：${entry.event}@${entry.seq} 之后须紧跟 scope/check`)
      assert.equal(next.payload.atSeq, entry.seq, `${label}：scope/check.atSeq = 触发事件 seq`)
    } else if (entry.event === JOURNAL_EVENT.SCOPE_CHECK) {
      const prev = records[index - 1]
      assert.ok(prev !== undefined && isTrigger(prev), `${label}：scope/check@${entry.seq} 之前须是触发事件（实得 ${String(prev?.event)}）`)
      assert.equal(entry.payload.atSeq, prev.seq, `${label}：scope/check.atSeq 须等于前一触发事件 seq`)
    }
  }
  assert.equal(samples.length, triggers, `${label}：scope/check 条数 = 触发事件条数`)
  return samples
}

/** payload 形状（docs/20 §5）：数值字段齐全、path = 根路径、两式自洽。 */
function assertSampleShape(sample, label) {
  const payload = sample.payload
  assert.equal(payload.path, '/', `${label}：path`)
  for (const key of ['activeMs', 'wallMs', 'pausedMs']) {
    assert.ok(Number.isFinite(payload[key]) && payload[key] >= 0, `${label}：${key} 须为非负有限数（实得 ${String(payload[key])}）`)
  }
  assert.equal(typeof payload.pausedUnverified, 'boolean', `${label}：pausedUnverified`)
  assert.ok(Number.isInteger(payload.concurrencyHighWater) && payload.concurrencyHighWater >= 0, `${label}：concurrencyHighWater`)
  assert.ok(Number.isInteger(payload.concurrencyRunning) && payload.concurrencyRunning >= 0, `${label}：concurrencyRunning`)
  assert.ok(Number.isInteger(payload.nodesStarted) && payload.nodesStarted >= 1, `${label}：nodesStarted`)
  assert.ok(Number.isInteger(payload.retries) && payload.retries >= 0, `${label}：retries`)
  assert.equal(payload.activeMs, Math.max(0, payload.wallMs - payload.pausedMs), `${label}：activeMs = wallMs − pausedMs`)
  assert.deepEqual(
    { maxNodes: payload.budgetSpent.maxNodes, maxRetriesTotal: payload.budgetSpent.maxRetriesTotal, maxWallClockMs: payload.budgetSpent.maxWallClockMs },
    { maxNodes: payload.nodesStarted, maxRetriesTotal: payload.retries, maxWallClockMs: payload.activeMs },
    `${label}：budgetSpent 与计数一致`,
  )
}

/** 高水位非降，且不超过生效 maxConcurrency。 */
function assertHighWaterMonotonic(samples, limit, label) {
  let previous = 0
  for (const sample of samples) {
    const high = sample.payload.concurrencyHighWater
    assert.ok(high >= previous, `${label}：高水位非降（@${sample.seq} ${high} < 前值 ${previous}）`)
    assert.ok(high <= limit, `${label}：高水位 ${high} ≤ maxConcurrency ${limit}（@${sample.seq}）`)
    assert.ok(sample.payload.concurrencyRunning <= high, `${label}：concurrencyRunning ≤ 高水位`)
    previous = high
  }
}

// ===================== 引擎：U-51 根侧 =====================

test('[U-51] dag 面并行：每次 spawn / 每条终态后各一条 scope/check；高水位 ≤ maxConcurrency 且 = run/ended.stats.maxObservedConcurrency', async () => {
  const exec = new ControlledExecutor({
    behavior: async (args) => {
      await args.ctx.onSpawned(`sess:${args.node.id}#${args.attempt}`)
      return { hold: true }
    },
  })
  const harness = makeHarness(parallelFlow({ branches: 6, budgets: { maxConcurrency: 3 } }), exec, 'R-U09-PAR')
  const running = harness.engine.run(harness.compiled, { runId: harness.runId, journal: harness.journal, engineFace: 'dag' })

  // 第一波：p1..p3 在跑
  await waitFor(() => spawnedOf(harness.journal.snapshot()) === 3 && exec.active.size === 3, { label: 'wave 1 spawned' })
  harness.clock.advance(1_000)
  const wave1 = harness.journal.snapshot()
  const wave1SpawnSamples = samplesOf(wave1).filter((entry) => wave1[recordsIndexOf(wave1, entry) - 1]?.event === JOURNAL_EVENT.NODE_SPAWNED)
  assert.equal(wave1SpawnSamples.length, 3, '第一波：3 条 spawn 采样')
  const wave1Running = wave1SpawnSamples.map((entry) => entry.payload.concurrencyRunning)
  assert.deepEqual([...wave1Running].sort((a, b) => a - b), wave1Running, `第一波 spawn 采样在跑数非降（实得 ${JSON.stringify(wave1Running)}）`)
  assert.equal(wave1Running.at(-1), 3, '第一波最后一次 spawn 采样：在跑 3')
  assert.equal(maxHighWaterOf(wave1), 3, '第一波高水位 = 3')
  assert.ok(samplesOf(wave1).every((entry) => entry.payload.wallMs === 0), '推进时钟之前：wallMs = 0')

  // 第二波：逐个释放 → p4..p6 补位（终态采样在跑数先落、补位 spawn 采样回到 3）
  exec.release('p1')
  await waitFor(() => spawnedOf(harness.journal.snapshot()) === 4 && exec.active.size === 3, { label: 'p4 spawned' })
  const afterP1 = harness.journal.snapshot()
  const p1SettledIndex = afterP1.findIndex((entry) => entry.event === JOURNAL_EVENT.NODE_SETTLED && entry.payload.nodeId === 'p1')
  assert.equal(afterP1[p1SettledIndex + 1]?.event, JOURNAL_EVENT.SCOPE_CHECK, 'p1 终态之后紧跟 scope/check')
  assert.equal(afterP1[p1SettledIndex + 1].payload.concurrencyRunning, 2, 'p1 落定、p4 补位之前：在跑 2')
  assert.equal(afterP1[p1SettledIndex + 1].payload.wallMs, 1_000, '终态采样墙钟 = 1000')
  assert.equal(samplesOf(afterP1).at(-1).payload.concurrencyRunning, 3, 'p4 spawn 采样：在跑回到 3（高水位不因回落而下降）')
  assert.equal(samplesOf(afterP1).at(-1).payload.wallMs, 1_000, 'p4 spawn 采样墙钟 = 1000')
  exec.release('p2')
  await waitFor(() => spawnedOf(harness.journal.snapshot()) === 5 && exec.active.size === 3, { label: 'p5 spawned' })
  exec.release('p3')
  await waitFor(() => spawnedOf(harness.journal.snapshot()) === 6 && exec.active.size === 3, { label: 'p6 spawned' })
  harness.clock.advance(500)
  exec.release('p4')
  exec.release('p5')
  exec.release('p6')

  const result = await running
  const records = harness.journal.snapshot()
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(spawnedOf(records), 6)

  const samples = assertSamplingAdjacency(records, 'U-51 并行')
  assert.equal(samples.length, 15, '6 条 spawn + 9 条节点终态（start / p1..p6 / merge / end）')
  assertHighWaterMonotonic(samples, 3, 'U-51 并行')
  for (const sample of samples) assertSampleShape(sample, `U-51 并行@${sample.seq}`)
  const ended = runEndedPayload(records)
  assert.equal(ended.stats.maxObservedConcurrency, 3)
  assert.equal(maxHighWaterOf(records), ended.stats.maxObservedConcurrency, '账本高水位 = 引擎观测峰值')
  assert.equal(samples.at(-1).payload.wallMs, 1_500, '末次采样墙钟 = 1000 + 500')
  assert.equal(samples.at(-1).payload.pausedMs, 0)
  assert.equal(samples.at(-1).payload.pausedUnverified, false)
  assert.equal(samples.at(-1).payload.nodesStarted, entriesOf(records, JOURNAL_EVENT.NODE_START).length)
  assert.equal(verifyJournal(records).ok, true, '含 scope/check 的账本 hash 链完好')
})

test('[U-51] dag 面串行路径（maxConcurrency: 1）同样采样，高水位 1；重试计入 retries / budgetSpent', async () => {
  const exec = new ControlledExecutor({
    behavior: async (args) => {
      await args.ctx.onSpawned(`sess:${args.node.id}#${args.attempt}`)
      return args.node.id === 's1' && args.attempt === 1 ? { error: { code: 'E_SESSION_FAILED', retryable: true } } : {}
    },
  })
  const harness = makeHarness(linearDef({ budgets: { maxConcurrency: 1 }, retry: { max: 1 } }), exec, 'R-U09-SERIAL')
  const result = await harness.engine.run(harness.compiled, { runId: harness.runId, journal: harness.journal, engineFace: 'dag' })
  const records = harness.journal.snapshot()

  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  const samples = assertSamplingAdjacency(records, 'U-51 串行')
  assertHighWaterMonotonic(samples, 1, 'U-51 串行')
  for (const sample of samples) assertSampleShape(sample, `U-51 串行@${sample.seq}`)
  assert.equal(maxHighWaterOf(records), 1)
  assert.equal(runEndedPayload(records).stats.maxObservedConcurrency, 1)
  // 重试：s1 attempt 1 失败 → attempt 2 成功；累计消耗落 budgetSpent
  const last = samples.at(-1).payload
  assert.equal(last.retries, 1)
  assert.equal(last.budgetSpent.maxRetriesTotal, 1)
  assert.equal(last.nodesStarted, entriesOf(records, JOURNAL_EVENT.NODE_START).length)
  assert.equal(entriesOf(records, JOURNAL_EVENT.NODE_START).length, 5, 'start + s1×2 + s2 + end')
  assert.equal(verifyJournal(records).ok, true)
})

test('[U-51] 高水位跨 resume 单调不回零：崩溃前 3 → resume 后串行执行，scope/check 高水位仍为 3', async () => {
  let phase = 'hold'
  const exec = new ControlledExecutor({
    behavior: async (args) => {
      await args.ctx.onSpawned(`sess:${args.node.id}#${args.attempt}`)
      return phase === 'hold' ? { hold: true } : {}
    },
  })
  const harness = makeHarness(parallelFlow({ branches: 4, budgets: { maxConcurrency: 3 } }), exec, 'R-U09-RESUME')
  let spawns = 0
  await assert.rejects(
    harness.engine.run(harness.compiled, {
      runId: harness.runId,
      journal: harness.journal,
      engineFace: 'dag',
      hooks: {
        afterNodeSpawned: () => {
          spawns += 1
          if (spawns === 3) throw new SimulatedCrash('crash after 3rd spawn')
        },
      },
    }),
    SimulatedCrash,
  )
  const preRecords = harness.journal.snapshot()
  assert.equal(spawnedOf(preRecords), 3)
  assert.equal(maxHighWaterOf(preRecords), 3, '崩溃前高水位 = 3')
  const resumedSeq = preRecords.length

  // resume：中断节点重跑（串行）；旧 run 的挂起执行放行（结果无人消费）
  phase = 'run'
  exec.release('p1')
  exec.release('p2')
  const resumed = await harness.engine.resume(harness.compiled, harness.runId, { journal: harness.journal })
  const records = harness.journal.snapshot()

  assert.equal(resumed.status, 'succeeded', JSON.stringify(resumed.error))
  const resumedIndex = records.findIndex((entry) => entry.event === JOURNAL_EVENT.RUN_RESUMED)
  assert.ok(resumedIndex >= resumedSeq - 1, `run/resumed 须在崩溃点之后（index=${resumedIndex}）`)
  const postSamples = samplesOf(records).filter((entry) => entry.seq > records[resumedIndex].seq)
  assert.ok(postSamples.length >= 6, `resume 后须继续采样（实得 ${postSamples.length}）`)
  assert.deepEqual(
    [...new Set(postSamples.map((entry) => entry.payload.concurrencyHighWater))],
    [3],
    'resume 后每次采样高水位仍为 3（取账本最大值，不随串行执行回零）',
  )
  assert.ok(postSamples.every((entry) => entry.payload.concurrencyRunning <= 1), 'resume 后串行：在跑 ≤ 1')
  assertSamplingAdjacency(records, 'U-51 resume')
  assert.equal(runEndedPayload(records).stats.maxObservedConcurrency, 1, '本次续跑内存观测峰值 = 1（与账本高水位 3 分离）')
  assert.equal(verifyJournal(records).ok, true)
})

test('[AI-17] 取消锚点之后不再采样；锚点之前的采样保留', async () => {
  const harness = makeHarness(linearDef(), new FakeSessionExecutor(), 'R-U09-CANCEL')
  const result = await harness.engine.run(harness.compiled, {
    runId: harness.runId,
    journal: harness.journal,
    engineFace: 'dag',
    hooks: {
      afterNodeStart: (nodeId) => {
        if (nodeId === 's1') harness.engine.cancel('user-cancel-u09', harness.runId)
      },
    },
  })
  const records = harness.journal.snapshot()
  assert.equal(result.status, 'cancelled', JSON.stringify(result.error))

  const anchor = entriesOf(records, JOURNAL_EVENT.CANCEL_REQUESTED)[0]
  assert.ok(anchor !== undefined, 'dag 面 run 级取消落取消锚点')
  const before = samplesOf(records).filter((entry) => entry.seq < anchor.seq)
  const after = samplesOf(records).filter((entry) => entry.seq > anchor.seq)
  assert.ok(before.length >= 1, '锚点之前（start 节点终态）已有采样')
  assert.equal(after.length, 0, '取消锚点之后不得再落 scope/check')
  assert.equal(verifyJournal(records).ok, true)
})

test('[AI-7a] dag 面门禁等待计入 pausedMs：activeMs = wallMs − pausedMs；等待中的窗口不计入', async () => {
  const port = pendingApprovalPort('APR-U09')
  const harness = makeHarness(gateFirstDef(), new FakeSessionExecutor(), 'R-U09-GATE')
  const first = await harness.engine.run(harness.compiled, { runId: harness.runId, journal: harness.journal, engineFace: 'dag', approvalPort: port })
  assert.equal(first.status, 'suspended', JSON.stringify(first.error))
  const waiting = entriesOf(harness.journal.snapshot(), JOURNAL_EVENT.SCOPE_CHECK)
  // 挂起态：门已开（gate/opened）但还没有任何触发事件落在等待窗口之内——start 的终态采样在开门之前
  assert.ok(waiting.every((entry) => entry.payload.pausedMs === 0), '开门之前的采样：pausedMs = 0')

  harness.clock.advance(5_000)
  const gateId = entriesOf(harness.journal.snapshot(), JOURNAL_EVENT.GATE_OPENED)[0].payload.gateId
  port.mint('APR-U09', { gateId, decision: 'approve', source: 'human' })
  const resumed = await harness.engine.resume(harness.compiled, harness.runId, {
    journal: harness.journal,
    approvalPort: port,
    gate: { gateId, decision: 'approve', approvalRef: 'APR-U09' },
  })
  const records = harness.journal.snapshot()
  assert.equal(resumed.status, 'succeeded', JSON.stringify(resumed.error))

  const decidedSeq = entriesOf(records, JOURNAL_EVENT.GATE_DECIDED)[0].seq
  const after = samplesOf(records).filter((entry) => entry.seq > decidedSeq)
  assert.ok(after.length >= 3, `裁决之后须有采样（s2 spawn + s2 / end 终态；实得 ${after.length}）`)
  for (const sample of after) {
    assert.equal(sample.payload.wallMs, 5_000, `wallMs 自创建起（@${sample.seq}）`)
    assert.equal(sample.payload.pausedMs, 5_000, `门禁等待窗口计入 pausedMs（@${sample.seq}）`)
    assert.equal(sample.payload.activeMs, 0, `activeMs = wallMs − pausedMs（@${sample.seq}）`)
    assert.equal(sample.payload.pausedUnverified, false)
  }
  assertSamplingAdjacency(records, 'AI-7a')
  assert.equal(verifyJournal(records).ok, true)
})

// ===================== 引擎：U-08 负例 + 隔离 =====================

test('[U-08 负] dag 面 maxSessionDepth: 0 → E_SCOPE_DEPTH，run FAILED，零 node/start，零采样', async () => {
  const harness = makeHarness(linearDef({ id: 'ure-depth-zero' }), new FakeSessionExecutor(), 'R-U09-DEPTH0')
  const result = await harness.engine.run(harness.compiled, { runId: harness.runId, journal: harness.journal, engineFace: 'dag', maxSessionDepth: 0 })
  const records = harness.journal.snapshot()

  assert.equal(result.status, 'failed')
  assert.equal(result.error?.code, 'E_SCOPE_DEPTH', JSON.stringify(result.error))
  assert.equal(entriesOf(records, JOURNAL_EVENT.RUN_CREATED).length, 1, 'run/created 已落（拒绝点在其后）')
  assert.equal(entriesOf(records, JOURNAL_EVENT.NODE_START).length, 0, '任何 node/start 之前拒绝')
  assert.equal(samplesOf(records).length, 0, '无采样')
  const ended = runEndedPayload(records)
  assert.equal(ended.status, 'failed')
  assert.equal(ended.error?.code, 'E_SCOPE_DEPTH')
  assert.equal(ended.stats?.nodeExecutions ?? 0, 0)
  assert.equal(verifyJournal(records).ok, true)
})

test('[U-08 负] dag 面挂起后以 maxSessionDepth: 0 恢复 → E_SCOPE_DEPTH 复拒（运行期同式复校）', async () => {
  const port = pendingApprovalPort('APR-U09-DEPTH')
  const harness = makeHarness(gateFirstDef(), new FakeSessionExecutor(), 'R-U09-DEPTH-RESUME')
  const first = await harness.engine.run(harness.compiled, { runId: harness.runId, journal: harness.journal, engineFace: 'dag', approvalPort: port })
  assert.equal(first.status, 'suspended', JSON.stringify(first.error))
  const recordsBefore = harness.journal.snapshot()
  const startsBefore = entriesOf(recordsBefore, JOURNAL_EVENT.NODE_START).length

  const gateId = entriesOf(recordsBefore, JOURNAL_EVENT.GATE_OPENED)[0].payload.gateId
  port.mint('APR-U09-DEPTH', { gateId, decision: 'approve', source: 'human' })
  const resumed = await harness.engine.resume(harness.compiled, harness.runId, {
    journal: harness.journal,
    approvalPort: port,
    gate: { gateId, decision: 'approve', approvalRef: 'APR-U09-DEPTH' },
    maxSessionDepth: 0,
  })
  const records = harness.journal.snapshot()
  assert.equal(resumed.status, 'failed')
  assert.equal(resumed.error?.code, 'E_SCOPE_DEPTH', JSON.stringify(resumed.error))
  assert.equal(entriesOf(records, JOURNAL_EVENT.NODE_START).length, startsBefore, '复拒之后不得再起任何节点')
  assert.equal(runEndedPayload(records).error?.code, 'E_SCOPE_DEPTH')
  assert.equal(verifyJournal(records).ok, true)
})

test('[U-08] 非法 maxSessionDepth → E_USAGE 零副作用（run 与 resume 同口径；不静默钳）', async () => {
  // (a) run：journal 零条目
  for (const [index, bad] of [-1, 6, 1.5, '3', true].entries()) {
    const harness = makeHarness(linearDef({ id: `ure-depth-bad-${index}` }), new FakeSessionExecutor(), `R-U09-BAD-${index}`)
    await assert.rejects(
      harness.engine.run(harness.compiled, { runId: harness.runId, journal: harness.journal, engineFace: 'dag', maxSessionDepth: bad }),
      (err) => err instanceof FlowError && err.code === 'E_USAGE',
      `maxSessionDepth=${String(bad)} 须 E_USAGE`,
    )
    assert.equal(harness.journal.snapshot().length, 0, `maxSessionDepth=${String(bad)}：零副作用`)
  }

  // (b) resume：已完成的 dag run 传非法值 → E_USAGE，账本不新增事件
  const harness = makeHarness(linearDef({ id: 'ure-depth-resume-bad' }), new FakeSessionExecutor(), 'R-U09-BAD-RESUME')
  const first = await harness.engine.run(harness.compiled, { runId: harness.runId, journal: harness.journal, engineFace: 'dag' })
  assert.equal(first.status, 'succeeded', JSON.stringify(first.error))
  const size = harness.journal.snapshot().length
  await assert.rejects(
    harness.engine.resume(harness.compiled, harness.runId, { journal: harness.journal, maxSessionDepth: 6 }),
    (err) => err instanceof FlowError && err.code === 'E_USAGE',
  )
  assert.equal(harness.journal.snapshot().length, size, 'resume 被拒不写任何事件')
})

test('[隔离] flow 面（缺省）：不采样、不读取 maxSessionDepth（声明 0 层也不拒）', async () => {
  const harness = makeHarness(parallelFlow({ branches: 4, budgets: { maxConcurrency: 3 } }), new FakeSessionExecutor(), 'R-U09-FLOW')
  const result = await harness.engine.run(harness.compiled, { runId: harness.runId, journal: harness.journal, maxSessionDepth: 0 })
  const records = harness.journal.snapshot()

  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(samplesOf(records).length, 0, 'flow 面不得出现 scope/check')
  assert.equal(entriesOf(records, JOURNAL_EVENT.NODE_SPAWNED).length, 4)
  assert.equal(verifyJournal(records).ok, true)

  // 非法声明在 flow 面同样被忽略（flow 面恒用宿主上限，不读取调用方声明）
  const other = makeHarness(parallelFlow({ branches: 2, budgets: { maxConcurrency: 2 } }), new FakeSessionExecutor(), 'R-U09-FLOW-BAD')
  const ignored = await other.engine.run(other.compiled, { runId: other.runId, journal: other.journal, maxSessionDepth: 6 })
  assert.equal(ignored.status, 'succeeded', JSON.stringify(ignored.error))
  assert.equal(samplesOf(other.journal.snapshot()).length, 0)
})

/** 记录在数组中的下标（助手；未命中 → -1）。 */
function recordsIndexOf(records, entry) {
  return records.findIndex((candidate) => candidate.seq === entry.seq)
}
