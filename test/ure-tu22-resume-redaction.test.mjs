/**
 * URE/T-U22b（用户裁决 D6=B）：`flow_resume` 返回体读授权脱敏 · 插件侧。
 *
 * 口径：非归属方调 flow_resume（仅 dag 面 run）→ 返回体白名单脱敏（只留 runId/status/ok/redacted/
 * readAuthz/nodes[{id,status}]/gates 元数据〔无 prompt〕/error{code}/alreadyCompleted/queuedAt/queuedMs）；
 * 操作本身不拦（D4）；归属方 / 无身份（D5）/ flow 面 run 返回体与渲染逐字不变；血缘解析失败 →
 * 按非归属脱敏但 resume 照常；零 journal 写入。
 *
 * 用例映射 R1–R12 见 evidence/ure/P0/T-U22b/README.md §4。
 * 夹具：真 flow-core 引擎 + 受控 fake executor（同 ure-read-authz.test.mjs / ure-dag-tools.test.mjs）；
 * dag run 经 dag_run 工具铸造（callerSessionId 冻结进 run/created.payload.initiatorSessionId）；
 * 祖先 run 用例用 FlowEngine + journalDir 直造子 run（适配层不透传 parentRunId/path）。
 */

import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { mkdtemp, rm } from 'node:fs/promises'

import { createFlowTools, createDagTools, createRunSlotContext } from '../lib/tools.js'
import { redactRunResult } from '../lib/read-authz.js'
import * as flowCore from '../flow-core/index.js'
import { FlowEngine } from '../flow-core/src/engine.js'
import { VirtualClock } from '../flow-core/src/clock.js'
import { FakeSessionExecutor } from '../flow-core/src/executors.js'

const SECRET_OUTPUT = 'SECRET-NODE-OUTPUT-MUST-NOT-LEAK'
const SECRET_GATE_PROMPT = 'SECRET-GATE-PROMPT-MUST-NOT-LEAK'
const REDACTED_NOTE = '内容已按归属隐藏（read-authz）'
const GATE_KEYS = ['gateId', 'nodeId', 'status', 'decision', 'decisionSource', 'expired']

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

async function waitFor(predicate, { timeoutMs = 5000, intervalMs = 2, label = 'waitFor' } = {}) {
  const startedAt = Date.now()
  for (;;) {
    if (predicate()) return
    if (Date.now() - startedAt > timeoutMs) throw new Error(`[ure/tu22b] ${label} 超时（${timeoutMs}ms）`)
    await new Promise((resolve) => setTimeout(resolve, intervalMs))
  }
}

function makeFakeExecutor() {
  const executor = {
    pending: new Map(),
    key(runId, nodeId) {
      return `${runId}:${nodeId}`
    },
    async run(nodeSpec, _input, scope) {
      const runId = scope?.runId ?? 'unknown'
      const nodeId = nodeSpec?.id ?? 'unknown'
      const deferred = new Deferred()
      executor.pending.set(executor.key(runId, nodeId), { deferred })
      const onAbort = () => {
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

/** 单 session 节点流程（同 ure-read-authz.test.mjs）。 */
function sessionFlow(id, nodeId) {
  return { id, dslVersion: '0.1', nodes: [{ id: nodeId, type: 'session', input: { prompt: `do ${nodeId}` } }], edges: [] }
}

/** dag 面：start → s1(session，输出哨兵) → g(human_gate，prompt 哨兵) → s2(session) → end。 */
function gatedDagFlow(id) {
  return {
    id,
    dslVersion: '0.1',
    nodes: [
      { id: 'start', type: 'start' },
      { id: 's1', type: 'session', config: { prompt: 'do s1' } },
      { id: 'g', type: 'human_gate', config: { prompt: SECRET_GATE_PROMPT, timeoutMs: 3_600_000, onTimeout: 'fail' } },
      { id: 's2', type: 'session', config: { prompt: 'do s2' } },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 's1' },
      { from: 's1', to: 'g' },
      { from: 'g', to: 's2' },
      { from: 's2', to: 'end' },
    ],
  }
}

/** dag 面两连门：start → g1 → g2 → s1 → end（R8：恢复后再次挂起仍要能拿到下一个 gateId）。 */
function twoGateDagFlow(id) {
  return {
    id,
    dslVersion: '0.1',
    nodes: [
      { id: 'start', type: 'start' },
      { id: 'g1', type: 'human_gate', config: { prompt: `${SECRET_GATE_PROMPT}-g1`, timeoutMs: 3_600_000, onTimeout: 'fail' } },
      { id: 'g2', type: 'human_gate', config: { prompt: `${SECRET_GATE_PROMPT}-g2`, timeoutMs: 3_600_000, onTimeout: 'fail' } },
      { id: 's1', type: 'session', config: { prompt: 'do s1' } },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'g1' },
      { from: 'g1', to: 'g2' },
      { from: 'g2', to: 's1' },
      { from: 's1', to: 'end' },
    ],
  }
}

/** fakeMintPort（同 ure-dag-tools.test.mjs D5）：request 恒 pending；只有 mint 过的 ref 有效。 */
function fakeMintPort({ pendingRef = 'APR-PENDING' } = {}) {
  const issued = new Map()
  return {
    available: () => true,
    async request() {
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
}

async function makeHarness(options = {}) {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'ure-tu22b-'))
  const storageDir = path.join(workspace, '.dsh-flow')
  const executor = options.executor ?? makeFakeExecutor()
  const core = options.core ?? {
    ...flowCore.createEngine({ executor, config: {} }),
    engineInfo: { kind: 'flow-core' },
    verifyJournal: flowCore.verifyJournal,
  }
  const logs = []
  const log = (message) => logs.push(String(message))
  const engineResolver = { get: async () => core }
  const ports = options.ports ?? {}
  const shared = createRunSlotContext({ config: { storageDir }, log })
  const tools = new Map()
  const factoryOptions = {
    engineResolver,
    config: { storageDir },
    log,
    ports,
    shared,
    sessionQuery: options.sessionQuery,
  }
  for (const definition of createFlowTools(factoryOptions)) tools.set(definition.name, definition)
  for (const definition of createDagTools(factoryOptions)) tools.set(definition.name, definition)
  const makeExec = (session) => ({
    agent: session === null ? {} : { session },
    cwd: workspace,
    signal: new AbortController().signal,
  })
  const call = (name, args, session) => tools.get(name).execute(args, makeExec(session))
  return {
    workspace,
    storageDir,
    executor,
    logs,
    ports,
    run: (args, session) => call('flow_run', args, session),
    dagRun: (args, session) => call('dag_run', args, session),
    resume: (args, session) => call('flow_resume', args, session),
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
      const entry = this.journalLines(runId).find((item) => item.event === event)
      assert.ok(entry !== undefined, `journal 缺 ${event}`)
      return entry
    },
    cleanup: () => rm(workspace, { recursive: true, force: true }),
  }
}

/** dag_run 跑到收口（单 session 节点）。 */
async function runDagCompleted(harness, { runId, initiator, output = { ok: 'A' } }) {
  const session = initiator === null ? null : { id: initiator }
  const promise = harness.dagRun({ flow: sessionFlow(`f-${runId}`, 'a1'), runId }, session)
  await waitFor(() => harness.executor.pending.has(`${runId}:a1`), { label: `dag 节点开始执行 ${runId}` })
  harness.executor.release(runId, 'a1', output)
  const result = await promise
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error ?? null))
  return { result, nodeSessionId: `fake:${runId}:a1` }
}

/** flow_run 跑到收口（flow 面对照）。 */
async function runFlowCompleted(harness, { runId, session, output = { ok: 'F' } }) {
  const promise = harness.run({ flow: sessionFlow(`f-${runId}`, 'a1'), runId }, session ?? null)
  await waitFor(() => harness.executor.pending.has(`${runId}:a1`), { label: `flow 节点开始执行 ${runId}` })
  harness.executor.release(runId, 'a1', output)
  const result = await promise
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error ?? null))
  return result
}

/** 用内核 FlowEngine 直接造子 run（parentRunId 链；FakeSessionExecutor 直收口）。 */
async function runDagChild(harness, { runId, parentRunId, runPath = '/c1' }) {
  const dsl = {
    id: `f-${runId}`,
    dslVersion: '0.1',
    nodes: [
      { id: 'start', type: 'start' },
      { id: 'c1', type: 'session', config: { executor: 'default', prompt: `do ${runId} c1` } },
      { id: 'end', type: 'end', config: { value: { obj: {} } } },
    ],
    edges: [
      { from: 'start', to: 'c1' },
      { from: 'c1', to: 'end' },
    ],
  }
  const { flow, graph } = flowCore.validateFlowDefinition(dsl)
  const engine = new FlowEngine({ executors: { default: new FakeSessionExecutor(), session: new FakeSessionExecutor() }, clock: new VirtualClock(0) })
  const result = await engine.run(
    { flow, graph, rawDsl: dsl },
    {
      journalDir: path.join(harness.storageDir, 'runs'),
      runId,
      engineFace: 'dag',
      parentRunId,
      path: runPath,
    },
  )
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error ?? null))
  return result
}

function eventsOf(harness, runId) {
  return harness.journalLines(runId).map((entry) => entry.event)
}

// ===================== 用例 =====================

test('[R1] 非归属方 flow_resume（dag 挂起 run）：返回体白名单脱敏，节点输出 / gate prompt / 路径零泄漏', async () => {
  const port = fakeMintPort({ pendingRef: 'APR-R1-PENDING' })
  const harness = await makeHarness({ ports: { approvalPort: port } })
  try {
    const runId = 'R1-DAG'
    const running = harness.dagRun({ flow: gatedDagFlow('r1'), runId }, { id: 'ses-init-r1' })
    await waitFor(() => harness.executor.pending.has(`${runId}:s1`), { label: 'r1 s1 执行' })
    harness.executor.release(runId, 's1', { ok: 'S1', secret: SECRET_OUTPUT })
    const suspended = await running
    assert.equal(suspended.status, 'suspended', JSON.stringify(suspended.error ?? null))

    const gateId = harness.entryOf(runId, 'gate/opened').payload.gateId
    port.mint('APR-R1-APPROVE', { gateId, decision: 'approve', source: 'human' })
    const resumePromise = harness.resume(
      { runId, gate: { gateId, decision: 'approve', approvalRef: 'APR-R1-APPROVE' } },
      { id: 'ses-outsider-r1' },
    )
    await waitFor(() => harness.executor.pending.has(`${runId}:s2`), { label: 'r1 s2 执行' })
    harness.executor.release(runId, 's2', { ok: 'S2', secret: SECRET_OUTPUT })
    const result = await resumePromise

    assert.equal(result.status, 'succeeded', JSON.stringify(result.error ?? null))
    assert.equal(result.ok, true)
    assert.equal(result.redacted, true)
    assert.deepEqual(result.readAuthz, { reason: 'not-in-scope', note: REDACTED_NOTE })
    assert.equal(result.error, undefined)

    const serialized = JSON.stringify(result)
    assert.equal(serialized.includes(SECRET_OUTPUT), false, '节点输出不得泄漏')
    assert.equal(serialized.includes(SECRET_GATE_PROMPT), false, 'gate prompt 不得泄漏')
    for (const key of ['outputs', 'vars', 'input', 'storageRoot', 'journalPath', 'integrity', 'anchor', 'engine', 'engineInfo', 'permTier', 'flowName', 'flowId']) {
      assert.equal(Object.hasOwn(result, key), false, `不应包含 ${key}`)
    }
    assert.ok(Array.isArray(result.nodes) && result.nodes.length >= 1)
    for (const node of result.nodes) {
      assert.deepEqual(Object.keys(node).sort(), ['id', 'status'])
      assert.equal(typeof node.id, 'string')
      assert.equal(typeof node.status, 'string')
    }
    assert.ok(Array.isArray(result.gates) && result.gates.length >= 1, '门禁元数据应保留')
    for (const gate of result.gates) {
      assert.equal(Object.hasOwn(gate, 'prompt'), false)
      for (const key of Object.keys(gate)) assert.ok(GATE_KEYS.includes(key), `gate 键越界：${key}`)
    }
    assert.ok(harness.logs.some((line) => line.includes('result redacted for non-owner') && line.includes('read-authz: not-in-scope')))
  } finally {
    await harness.cleanup()
  }
})

test('[R2] 同一 dag run：归属方 resume 逐字现状（含输出、无 redacted 键）；非归属方才脱敏', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R2-DAG'
    await runDagCompleted(harness, { runId, initiator: 'ses-init-r2', output: { ok: 'A', secret: SECRET_OUTPUT } })
    const ownerResult = await harness.resume({ runId }, { id: 'ses-init-r2' })
    assert.equal(ownerResult.redacted, undefined)
    assert.equal(ownerResult.status, 'succeeded')
    assert.equal(JSON.stringify(ownerResult).includes(SECRET_OUTPUT), true, '归属方仍应看到输出')
    assert.equal(typeof ownerResult.storageRoot, 'string')
    assert.ok(ownerResult.outputs !== undefined && JSON.stringify(ownerResult).includes('secret'))

    const outsiderResult = await harness.resume({ runId }, { id: 'ses-outsider-r2' })
    assert.equal(outsiderResult.redacted, true)
    assert.equal(JSON.stringify(outsiderResult).includes(SECRET_OUTPUT), false)
  } finally {
    await harness.cleanup()
  }
})

test('[R3a] 归属方 = 节点会话：不脱敏', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R3A-DAG'
    const { nodeSessionId } = await runDagCompleted(harness, { runId, initiator: 'ses-init-r3a', output: { ok: 'A', secret: SECRET_OUTPUT } })
    const result = await harness.resume({ runId }, { id: nodeSessionId })
    assert.equal(result.redacted, undefined)
    assert.equal(JSON.stringify(result).includes(SECRET_OUTPUT), true)
  } finally {
    await harness.cleanup()
  }
})

test('[R3b] 归属方 = 祖先 run 的 initiator（parentRunId 链）：不脱敏', async () => {
  const harness = await makeHarness()
  try {
    await runDagCompleted(harness, { runId: 'R3B-PARENT', initiator: 'ses-init-r3b', output: { ok: 'P' } })
    await runDagChild(harness, { runId: 'R3B-CHILD', parentRunId: 'R3B-PARENT' })
    const result = await harness.resume({ runId: 'R3B-CHILD' }, { id: 'ses-init-r3b' })
    assert.equal(result.redacted, undefined)
    assert.equal(result.status, 'succeeded')
  } finally {
    await harness.cleanup()
  }
})

test('[R4] flow 面 run：非归属会话 flow_resume 不脱敏（flow 面零变化）', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R4-FLOW'
    await runFlowCompleted(harness, { runId, session: { id: 'ses-flow-owner' }, output: { ok: 'F', secret: SECRET_OUTPUT } })
    const result = await harness.resume({ runId }, { id: 'ses-outsider-r4' })
    assert.equal(result.redacted, undefined)
    assert.equal(JSON.stringify(result).includes(SECRET_OUTPUT), true)
  } finally {
    await harness.cleanup()
  }
})

test('[R5] 无调用方身份（D5）：不脱敏', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R5-DAG'
    await runDagCompleted(harness, { runId, initiator: 'ses-init-r5', output: { ok: 'A', secret: SECRET_OUTPUT } })
    const result = await harness.resume({ runId }, null)
    assert.equal(result.redacted, undefined)
    assert.equal(JSON.stringify(result).includes(SECRET_OUTPUT), true)
  } finally {
    await harness.cleanup()
  }
})

test('[R6] 调用方血缘解析失败（E_SESSION_UNAVAILABLE）：按非归属脱敏，但 resume 照常', async () => {
  const port = fakeMintPort({ pendingRef: 'APR-R6-PENDING' })
  const harness = await makeHarness({ ports: { approvalPort: port } })
  try {
    const runId = 'R6-DAG'
    const running = harness.dagRun({ flow: gatedDagFlow('r6'), runId }, { id: 'ses-init-r6' })
    await waitFor(() => harness.executor.pending.has(`${runId}:s1`), { label: 'r6 s1 执行' })
    harness.executor.release(runId, 's1', { ok: 'S1', secret: SECRET_OUTPUT })
    const suspended = await running
    assert.equal(suspended.status, 'suspended')

    const gateId = harness.entryOf(runId, 'gate/opened').payload.gateId
    port.mint('APR-R6-APPROVE', { gateId, decision: 'approve', source: 'human' })
    const resumePromise = harness.resume(
      { runId, gate: { gateId, decision: 'approve', approvalRef: 'APR-R6-APPROVE' } },
      { id: 'ses-desc-r6', header: { parentSession: 'ses-missing-parent' } },
    )
    await waitFor(() => harness.executor.pending.has(`${runId}:s2`), { label: 'r6 s2 执行' })
    harness.executor.release(runId, 's2', { ok: 'S2' })
    const result = await resumePromise

    assert.equal(result.status, 'succeeded', JSON.stringify(result.error ?? null))
    assert.equal(result.redacted, true)
    assert.equal(result.readAuthz.reason, 'unknown')
    assert.equal(harness.journalLines(runId).some((entry) => entry.event === 'gate/decided'), true, 'gate/decided 必须落账')
    assert.ok(harness.logs.some((line) => line.includes('result redacted for non-owner')))
  } finally {
    await harness.cleanup()
  }
})

test('[R7] 非归属方带合法 gate 决策：操作不被拦（run 恢复、gate/decided 落账），仅返回体脱敏', async () => {
  const port = fakeMintPort({ pendingRef: 'APR-R7-PENDING' })
  const harness = await makeHarness({ ports: { approvalPort: port } })
  try {
    const runId = 'R7-DAG'
    const running = harness.dagRun({ flow: gatedDagFlow('r7'), runId }, { id: 'ses-init-r7' })
    await waitFor(() => harness.executor.pending.has(`${runId}:s1`), { label: 'r7 s1 执行' })
    harness.executor.release(runId, 's1', { ok: 'S1' })
    assert.equal((await running).status, 'suspended')
    const gateId = harness.entryOf(runId, 'gate/opened').payload.gateId
    const linesBefore = harness.journalLines(runId).length
    port.mint('APR-R7-APPROVE', { gateId, decision: 'approve', source: 'human' })
    const resumePromise = harness.resume(
      { runId, gate: { gateId, decision: 'approve', approvalRef: 'APR-R7-APPROVE' } },
      { id: 'ses-outsider-r7' },
    )
    await waitFor(() => harness.executor.pending.has(`${runId}:s2`), { label: 'r7 s2 执行' })
    harness.executor.release(runId, 's2', { ok: 'S2' })
    const result = await resumePromise

    assert.equal(result.status, 'succeeded', JSON.stringify(result.error ?? null))
    assert.equal(result.error, undefined)
    assert.equal(result.redacted, true)
    assert.equal(result.readAuthz.reason, 'not-in-scope')
    const newEvents = harness.journalLines(runId).slice(linesBefore).map((entry) => entry.event)
    assert.ok(newEvents.includes('gate/decided'), 'gate/decided 必须落账')
    assert.ok(newEvents.includes('run/ended'), 'run 必须恢复并收口')
  } finally {
    await harness.cleanup()
  }
})

test('[R8] 脱敏体仍带 queuedAt/queuedMs；再次挂起时 gates[] 元数据在、无 prompt、能拿到下一个 gateId', async () => {
  const port = fakeMintPort({ pendingRef: 'APR-R8-PENDING' })
  const harness = await makeHarness({ ports: { approvalPort: port } })
  try {
    const runId = 'R8-DAG'
    const running = harness.dagRun({ flow: twoGateDagFlow('r8'), runId }, { id: 'ses-init-r8' })
    const firstSuspended = await running
    assert.equal(firstSuspended.status, 'suspended', JSON.stringify(firstSuspended.error ?? null))
    const opened = harness.journalLines(runId).filter((entry) => entry.event === 'gate/opened')
    assert.equal(opened.length, 1)
    const g1 = opened[0].payload.gateId

    port.mint('APR-R8-APPROVE-1', { gateId: g1, decision: 'approve', source: 'human' })
    const result = await harness.resume(
      { runId, gate: { gateId: g1, decision: 'approve', approvalRef: 'APR-R8-APPROVE-1' } },
      { id: 'ses-outsider-r8' },
    )
    assert.equal(result.status, 'suspended', JSON.stringify(result.error ?? null))
    assert.equal(result.redacted, true)
    assert.equal(Object.hasOwn(result, 'queuedAt'), true)
    assert.equal(Object.hasOwn(result, 'queuedMs'), true)
    const openedAfter = harness.journalLines(runId).filter((entry) => entry.event === 'gate/opened')
    assert.equal(openedAfter.length, 2, '应已打开第二个门')
    const g2 = openedAfter[1].payload.gateId
    assert.ok(Array.isArray(result.gates) && result.gates.length >= 2)
    assert.ok(result.gates.some((gate) => gate.gateId === g2 && gate.status === 'open'), '应能拿到下一个 gateId')
    assert.ok(result.gates.some((gate) => gate.decision === 'approve'), '已决门的 decision 元数据保留')
    for (const gate of result.gates) {
      assert.equal(Object.hasOwn(gate, 'prompt'), false)
      for (const key of Object.keys(gate)) assert.ok(GATE_KEYS.includes(key), `gate 键越界：${key}`)
    }
    assert.equal(JSON.stringify(result).includes(SECRET_GATE_PROMPT), false)
  } finally {
    await harness.cleanup()
  }
})

test('[R9] 纯函数 redactRunResult：畸形入参不抛 / 未知键消失 / 返回新对象', () => {
  assert.equal(typeof redactRunResult, 'function')

  const minimal = redactRunResult(null, null)
  assert.equal(minimal.runId, '?')
  assert.equal(minimal.status, 'unknown')
  assert.equal(minimal.ok, false)
  assert.equal(minimal.redacted, true)
  assert.deepEqual(minimal.readAuthz, { reason: 'unknown', note: REDACTED_NOTE })

  const malformed = {
    runId: 'R9',
    status: 'succeeded',
    nodes: [null, { id: 'n1' }, 'oops'],
    gates: [null, { gateId: 'g1', prompt: 'p', extra: 'x', decision: null }],
    error: { code: 'E_X', message: 'secret-message', details: { deep: true } },
    queuedAt: 'not-a-number',
    queuedMs: 5,
    secret: 'must-disappear',
    outputs: { secret: 'x' },
    storageRoot: '/tmp',
  }
  const redacted = redactRunResult(malformed, { reason: 'not-in-scope' })
  assert.notEqual(redacted, malformed)
  assert.equal(redacted.secret, undefined)
  assert.equal(redacted.outputs, undefined)
  assert.equal(redacted.storageRoot, undefined)
  assert.deepEqual(redacted.error, { code: 'E_X' })
  assert.equal(redacted.queuedAt, undefined)
  assert.equal(redacted.queuedMs, 5)
  assert.equal(redacted.nodes.length, 3)
  for (const node of redacted.nodes) assert.deepEqual(Object.keys(node).sort(), ['id', 'status'])
  assert.deepEqual(redacted.gates, [{ gateId: 'g1', decision: null, status: 'unknown' }])
  assert.notEqual(redacted.nodes, malformed.nodes)
  assert.notEqual(redacted.gates, malformed.gates)

  const emptyGates = redactRunResult({ runId: 'R9B', status: 'failed', gates: [] }, { reason: 'r' })
  assert.equal(Object.hasOwn(emptyGates, 'gates'), false)

  const notObject = redactRunResult([1, 2, 3], { reason: 'r' })
  assert.equal(notObject.runId, '?')
  assert.equal(notObject.redacted, true)

  const completed = redactRunResult({ runId: 'R9C', status: 'succeeded', alreadyCompleted: true }, null)
  assert.equal(completed.alreadyCompleted, true)
  assert.equal(redactRunResult({ runId: 'R9D', status: 'succeeded', alreadyCompleted: false }, null).alreadyCompleted, undefined)
})

test('[R10] 渲染：脱敏文本含「内容已按归属隐藏」且无输出/gate prompt；归属方渲染不变', async () => {
  const harness = await makeHarness()
  try {
    const full = {
      runId: 'R10',
      status: 'succeeded',
      nodes: [{ id: 'a1', type: 'session', status: 'succeeded', output: SECRET_OUTPUT }],
      gates: [{ gateId: 'g1', nodeId: 'g', status: 'decided', decision: 'approve', decisionSource: 'human', prompt: SECRET_GATE_PROMPT }],
      outputs: { secret: SECRET_OUTPUT },
      storageRoot: '/tmp/secret-root',
      queuedAt: null,
      queuedMs: 0,
    }
    const redacted = redactRunResult(full, { reason: 'not-in-scope' })
    const text = harness.render('flow_resume', redacted)
    assert.ok(text.includes('内容已按归属隐藏'))
    assert.ok(text.includes('content-hidden:'))
    assert.ok(text.includes('flow_resume R10: succeeded'))
    assert.ok(text.includes('a1 succeeded'))
    assert.equal(text.includes(SECRET_OUTPUT), false)
    assert.equal(text.includes(SECRET_GATE_PROMPT), false)
    assert.equal(text.includes('undefined'), false)
    assert.equal(text.includes('/tmp/secret-root'), false)

    const ownerText = harness.render('flow_resume', full)
    assert.equal(ownerText.includes(SECRET_OUTPUT), true)
    assert.equal(ownerText.includes('content-hidden'), false)
  } finally {
    await harness.cleanup()
  }
})

test('[R11] 零副作用：owner / non-owner 两条等价 run 的 resume 新增事件集合与条数一致，无 read-authz 事件', async () => {
  const harness = await makeHarness()
  try {
    await runDagCompleted(harness, { runId: 'R11-OWNER', initiator: 'ses-init-r11', output: { ok: 'A' } })
    await runDagCompleted(harness, { runId: 'R11-OUTSIDER', initiator: 'ses-init-r11', output: { ok: 'A' } })
    const ownerBefore = eventsOf(harness, 'R11-OWNER').length
    const outsiderBefore = eventsOf(harness, 'R11-OUTSIDER').length

    const ownerResult = await harness.resume({ runId: 'R11-OWNER' }, { id: 'ses-init-r11' })
    const outsiderResult = await harness.resume({ runId: 'R11-OUTSIDER' }, { id: 'ses-outsider-r11' })
    assert.equal(ownerResult.redacted, undefined)
    assert.equal(outsiderResult.redacted, true)

    const ownerDelta = eventsOf(harness, 'R11-OWNER').slice(ownerBefore)
    const outsiderDelta = eventsOf(harness, 'R11-OUTSIDER').slice(outsiderBefore)
    assert.deepEqual(outsiderDelta, ownerDelta)
    assert.ok(ownerDelta.length > 0)
    assert.ok(outsiderDelta.every((name) => !String(name).includes('read-authz')))
    assert.ok(harness.journalLines('R11-OUTSIDER').every((entry) => !JSON.stringify(entry).includes('read-authz')))
  } finally {
    await harness.cleanup()
  }
})

test('[R12] 非归属方 + engine.resume 抛错：错误体只留错误码（无 message/details 内容）；归属方原样', async () => {
  const executor = makeFakeExecutor()
  const baseCore = {
    ...flowCore.createEngine({ executor, config: {} }),
    engineInfo: { kind: 'flow-core' },
    verifyJournal: flowCore.verifyJournal,
  }
  const throwingCore = {
    ...baseCore,
    async resume() {
      const error = new Error(`resume exploded: ${SECRET_OUTPUT}`)
      error.code = 'E_OUTPUT_INVALID'
      error.details = { preview: SECRET_OUTPUT }
      throw error
    },
  }
  const harness = await makeHarness({ executor, core: throwingCore })
  try {
    const runId = 'R12-DAG'
    await runDagCompleted(harness, { runId, initiator: 'ses-init-r12', output: { ok: 'A', secret: SECRET_OUTPUT } })

    const outsider = await harness.resume({ runId }, { id: 'ses-outsider-r12' })
    assert.equal(outsider.redacted, true)
    assert.deepEqual(outsider.readAuthz, { reason: 'not-in-scope', note: REDACTED_NOTE })
    assert.equal(outsider.error.code, 'E_OUTPUT_INVALID')
    assert.equal(outsider.error.message, 'flow_resume 失败（内容已按归属隐藏）')
    assert.equal(outsider.error.details, undefined)
    assert.equal(Object.hasOwn(outsider, 'preview'), false)
    const serialized = JSON.stringify(outsider)
    assert.equal(serialized.includes(SECRET_OUTPUT), false, '错误体不得带哨兵')
    assert.equal(serialized.includes('resume exploded'), false, '错误体不得带 message 原文')
    assert.ok(harness.logs.some((line) => line.includes('threw: code=E_OUTPUT_INVALID')))

    const owner = await harness.resume({ runId }, { id: 'ses-init-r12' })
    assert.equal(owner.redacted, undefined)
    assert.equal(owner.error.code, 'E_OUTPUT_INVALID')
    assert.equal(owner.error.message.includes(SECRET_OUTPUT), true)
    assert.equal(owner.error.preview, SECRET_OUTPUT)
  } finally {
    await harness.cleanup()
  }
})
