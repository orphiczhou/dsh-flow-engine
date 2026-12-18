/**
 * URE/T-U22（docs/19 §4.1 P-5）：读授权（list/status 归属过滤）· 插件侧。
 *
 * 纯函数矩阵（ownershipOf / canReadRun / readDeniedDetails，含畸形输入）+ 工具级 14 条（任务书 §5 表）：
 *  1 发起根会话 dag_status 本 run 可读；2 无关会话拒 E_PATH_ESCAPE{attemptedRun,allowedPrefix,reason}；
 *  3 节点会话读本 run 可读；4 节点会话后代（sessionQuery 桩上溯）可读；5 节点会话读兄弟 run 拒；
 *  6 flow_status 读 dag 面 run：旁路封堵（非归属拒 / 归属可读）；7 flow_list 归属过滤 + count；
 *  8 无身份不过滤；9 血缘解析失败 E_SESSION_UNAVAILABLE；10 flow 面 run 无关会话照常可读（M1 不变）；
 *  11 parentRunId 链：父 run 节点会话读子 run 可读 / 另一根子 run 拒；
 *  12 补丁前 dag run（无 initiatorSessionId）：发起会话拒 / 节点会话可读（fail-closed）；
 *  13 错误渲染含 E_PATH_ESCAPE；14 拒绝路径不调 engine.status（零副作用）。
 *
 * 夹具：真 flow-core 引擎 + 受控 fake executor（同 ure-dag-tools.test.mjs）；dag run 经 dag_run 工具铸造
 * （callerSessionId 冻结进 run/created.payload.initiatorSessionId）；子 run 用 FlowEngine + journalDir 直造
 * （适配层不透传 parentRunId/path——内核直调）；补丁前 journal 用 buildEntry 重链去 initiatorSessionId。
 */

import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { mkdtemp, rm } from 'node:fs/promises'

import { createFlowTools, createDagTools, createRunSlotContext, authorizeRunRead, collectAncestorOwnerships } from '../lib/tools.js'
import { ownershipOf, canReadRun, readDeniedDetails } from '../lib/read-authz.js'
import * as flowCore from '../flow-core/index.js'
import { FlowEngine } from '../flow-core/src/engine.js'
import { buildEntry } from '../flow-core/src/journal.js'
import { VirtualClock } from '../flow-core/src/clock.js'
import { FakeSessionExecutor } from '../flow-core/src/executors.js'

// ===================== 通用夹具（ure-dag-tools.test.mjs 同款） =====================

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
    if (Date.now() - startedAt > timeoutMs) throw new Error(`[ure/read-authz] ${label} 超时（${timeoutMs}ms）`)
    await new Promise((resolve) => setTimeout(resolve, intervalMs))
  }
}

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
 * read-authz 专用夹具：makeExec 可指定会话对象（id / header.parentSession）；sessionQuery 可注入桩；
 * core.status 包装计数（用例 14 零副作用断言）。
 */
async function makeHarness(options = {}) {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'ure-read-authz-'))
  const storageDir = path.join(workspace, '.dsh-flow')
  const executor = options.executor ?? makeFakeExecutor()
  const engineObj = flowCore.createEngine({ executor, config: {} })
  let statusCalls = 0
  const listRequests = []
  const core = {
    ...engineObj,
    engineInfo: { kind: 'flow-core' },
    verifyJournal: flowCore.verifyJournal,
    status: async (request) => {
      statusCalls += 1
      return engineObj.status(request)
    },
    list: async (request) => {
      listRequests.push(request)
      return engineObj.list(request)
    },
  }
  const logs = []
  const log = (message) => logs.push(String(message))
  const engineResolver = { get: async () => core }
  const shared = createRunSlotContext({ config: { storageDir }, log })
  const definitions = createFlowTools({
    engineResolver,
    config: { storageDir },
    log,
    ports: {},
    shared,
    sessionQuery: options.sessionQuery,
  })
  const tools = new Map(definitions.map((definition) => [definition.name, definition]))
  for (const definition of createDagTools({
    engineResolver,
    config: { storageDir },
    log,
    ports: {},
    shared,
    sessionQuery: options.sessionQuery,
  })) {
    tools.set(definition.name, definition)
  }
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
    core,
    tools,
    statusCalls: () => statusCalls,
    listCalls: () => listRequests,
    run: (args, session) => call('flow_run', args, session),
    status: (args, session) => call('flow_status', args, session),
    list: (args, session) => call('flow_list', args, session),
    dagRun: (args, session) => call('dag_run', args, session),
    dagStatus: (args, session) => call('dag_status', args, session),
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

/** 跑一个 dag_run 到收口（单 session 节点）；返回 { result, nodeSessionId }。 */
async function runDag(harness, { runId, initiator }) {
  const session = initiator === null ? null : { id: initiator }
  const promise = harness.dagRun({ flow: sessionFlow(`f-${runId}`, 'a1'), runId }, session)
  await waitFor(() => harness.executor.pending.has(`${runId}:a1`), { label: `dag 节点开始执行 ${runId}` })
  harness.executor.release(runId, 'a1', { ok: 'A' })
  const result = await promise
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  return { result, nodeSessionId: `fake:${runId}:a1` }
}

/** 跑一个 flow_run 到收口（flow 面对照）。 */
async function runFlow(harness, { runId, session }) {
  const promise = harness.run({ flow: sessionFlow(`f-${runId}`, 'a1'), runId }, session ?? null)
  await waitFor(() => harness.executor.pending.has(`${runId}:a1`), { label: `flow 节点开始执行 ${runId}` })
  harness.executor.release(runId, 'a1', { ok: 'A' })
  const result = await promise
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  return result
}

/** 用内核 FlowEngine 直接造子 run（适配层不透传 parentRunId/path，故直调内核；config 形状——内核 validator 拒 input 便捷形状；FakeSessionExecutor 直收口）。 */
async function runDagChild(harness, { runId, parentRunId, path: runPath, initiator }) {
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
      ...(initiator !== undefined && initiator !== null ? { callerSessionId: initiator, callerLineage: [initiator] } : {}),
    },
  )
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  return result
}

/** 补丁前 journal 重写：去掉 run/created.payload.initiatorSessionId，buildEntry 重链。 */
function stripInitiatorAndRelink(harness, runId) {
  const file = path.join(harness.storageDir, 'runs', `${runId}.jsonl`)
  const lines = fs.readFileSync(file, 'utf8').split('\n').filter((line) => line.trim() !== '').map((line) => JSON.parse(line))
  let prevHash = lines[0].prevHash
  const rebuilt = lines.map((line) => {
    const payload = line.event === 'run/created'
      ? Object.fromEntries(Object.entries(line.payload).filter(([key]) => key !== 'initiatorSessionId'))
      : line.payload
    const entry = buildEntry({
      seq: line.seq,
      ts: line.ts,
      runId: line.run,
      event: line.event,
      payload,
      prevHash,
      version: line.v,
      order: line.order ?? null,
    })
    prevHash = entry.hash
    return entry
  })
  fs.writeFileSync(file, rebuilt.map((entry) => JSON.stringify(entry)).join('\n') + '\n')
  return rebuilt
}

// ===================== 纯函数矩阵（≥ 10） =====================

const SPAWNED = 'node/spawned'

test('[P1] canReadRun：目标非 dag 面 → allowed not-dag-face（含 engineFace 缺失 = null）', () => {
  for (const engineFace of ['flow', null, undefined]) {
    const verdict = canReadRun({ target: { engineFace, initiatorSessionId: 'someone' }, caller: { sessionId: 'other' } })
    assert.equal(verdict.allowed, true)
    assert.equal(verdict.reason, 'not-dag-face')
  }
})

test('[P2] canReadRun：调用方无身份（sessionId null 且 chain 空/缺省）→ allowed no-caller-identity', () => {
  for (const caller of [null, {}, { sessionId: null }, { sessionId: null, chain: null }]) {
    const verdict = canReadRun({ target: { engineFace: 'dag' }, caller })
    assert.equal(verdict.allowed, true, JSON.stringify(caller))
    assert.equal(verdict.reason, 'no-caller-identity')
  }
})

test('[P3] canReadRun 规则3：chain 含目标 initiator → allowed initiator（via self / lineage）', () => {
  assert.deepEqual(
    canReadRun({ target: { engineFace: 'dag', initiatorSessionId: 'init-1' }, caller: { sessionId: 'init-1', chain: ['init-1'] } }),
    { allowed: true, reason: 'initiator', via: 'self' },
  )
  assert.deepEqual(
    canReadRun({ target: { engineFace: 'dag', initiatorSessionId: 'node-9' }, caller: { sessionId: 'desc', chain: ['desc', 'node-9'] } }),
    { allowed: true, reason: 'initiator', via: 'lineage' },
  )
})

test('[P4] canReadRun 规则4：chain 任一环 ∈ 目标节点会话集合 → allowed node-session', () => {
  const verdict = canReadRun({
    target: { engineFace: 'dag', initiatorSessionId: 'init-1', nodeSessionIds: ['fake:R:s1'] },
    caller: { sessionId: 'desc', chain: ['desc', 'fake:R:s1'] },
  })
  assert.deepEqual(verdict, { allowed: true, reason: 'node-session', via: 'fake:R:s1' })
})

test('[P5] canReadRun 规则5：祖先 run 归属（initiator / 节点会话）→ allowed ancestor:<runId>（最近优先）', () => {
  const target = { engineFace: 'dag', initiatorSessionId: null, nodeSessionIds: [], parentRunId: 'R-CHILD' }
  // 最近优先：R-NEAR 在数组最前（沿线最靠近目标），命中即返回
  const ancestorOwnerships = [
    { runId: 'R-NEAR', engineFace: 'dag', initiatorSessionId: null, nodeSessionIds: ['fake:R-PARENT:s1'] },
    { runId: 'R-FAR', engineFace: 'dag', initiatorSessionId: 'far-init', nodeSessionIds: [] },
  ]
  const verdict = canReadRun({
    target,
    caller: { sessionId: 'reader', chain: ['reader', 'fake:R-PARENT:s1', 'far-init'], ancestorOwnerships },
  })
  assert.deepEqual(verdict, { allowed: true, reason: 'ancestor', via: 'R-NEAR' })
})

test('[P6] canReadRun：全不命中 → not-in-scope（拒）；祖先引擎面非 dag 的不参与规则5', () => {
  const verdict = canReadRun({
    target: { engineFace: 'dag', initiatorSessionId: 'init-1', nodeSessionIds: ['fake:R:s1'], parentRunId: 'R-P' },
    caller: { sessionId: 'outsider', chain: ['outsider'], ancestorOwnerships: [{ runId: 'R-P', engineFace: 'flow', initiatorSessionId: 'outsider' }] },
  })
  assert.equal(verdict.allowed, false)
  assert.equal(verdict.reason, 'not-in-scope')
})

test('[P7] canReadRun：lineage null 且 sessionId 有值 → chain = [sessionId]（契约：缺省单环）', () => {
  const verdict = canReadRun({ target: { engineFace: 'dag', initiatorSessionId: 'solo' }, caller: { sessionId: 'solo', chain: null } })
  assert.equal(verdict.allowed, true)
  assert.equal(verdict.reason, 'initiator')
})

test('[P8] ownershipOf：畸形输入不抛（null / 缺键 / entries 非法），nodeSessionIds 去重 + entry.type 回退', () => {
  assert.deepEqual(ownershipOf(null), { engineFace: null, initiatorSessionId: null, parentRunId: null, path: null, nodeSessionIds: [] })
  const ownership = ownershipOf({
    createdPayload: { engineFace: 'dag', initiatorSessionId: 42, parentRunId: 'R-P', path: '/R-P/c' },
    entries: [
      null,
      { event: SPAWNED, payload: { sessionId: 'S1' } },
      { type: SPAWNED, payload: { sessionId: 'S1' } },
      { event: SPAWNED, payload: { sessionId: '' } },
      { event: SPAWNED, payload: { sessionId: 7 } },
      { event: 'run/created', payload: { sessionId: 'S9' } },
      'garbage',
    ],
    spawnedEvent: SPAWNED,
  })
  assert.deepEqual(ownership, { engineFace: 'dag', initiatorSessionId: null, parentRunId: 'R-P', path: '/R-P/c', nodeSessionIds: ['S1'] })
})

test('[P9] canReadRun：畸形输入不抛——null / 非对象入参按规则序处理（面不可判定 → not-dag-face 放行）', () => {
  assert.deepEqual(canReadRun(null), { allowed: true, reason: 'not-dag-face' })
  assert.deepEqual(canReadRun('garbage'), { allowed: true, reason: 'not-dag-face' })
  // 非对象 target（如 corrupted 条目已被先行处理）→ 规则序第一条放行，不拦截
  const verdict = canReadRun({ target: 'x', caller: { sessionId: 'someone' } })
  assert.equal(verdict.allowed, true)
  assert.equal(verdict.reason, 'not-dag-face')
})

test('[P10] readDeniedDetails defaults: missing path -> /, missing reason -> not-in-scope', () => {
  assert.deepEqual(readDeniedDetails({ runId: 'R-X' }), { attemptedRun: 'R-X', allowedPrefix: '/', reason: 'not-in-scope' })
  assert.deepEqual(
    readDeniedDetails({ runId: 'R-Y', target: { path: '/R-Y/c' }, reason: 'not-in-scope' }),
    { attemptedRun: 'R-Y', allowedPrefix: '/R-Y/c', reason: 'not-in-scope' },
  )
})

test('[P11] 授权函数签名契约：authorizeRunRead / collectAncestorOwnerships 为导出函数', () => {
  assert.equal(typeof authorizeRunRead, 'function')
  assert.equal(typeof collectAncestorOwnerships, 'function')
})

test('[P12] collectAncestorOwnerships：损坏级不贡献归属但继续上溯 + 上限/防环', async () => {
  const inspections = new Map([
    ['R-MID', { ok: false, created: null }],
    ['R-TOP', { ok: true, created: { payload: { engineFace: 'dag', initiatorSessionId: 'top-init' } }, entries: [] }],
    ['R-LOOP-A', { ok: true, created: { payload: { engineFace: 'dag', parentRunId: 'R-LOOP-B' } }, entries: [] }],
    ['R-LOOP-B', { ok: true, created: { payload: { engineFace: 'dag', parentRunId: 'R-LOOP-A' } }, entries: [] }],
  ])
  const ancestors = await collectAncestorOwnerships(
    async (runId) => inspections.get(runId) ?? { ok: false, created: null },
    'R-MID',
  )
  // R-MID 损坏（无 created）→ 不贡献归属；但无 parentRunId 可读 → 链止于此
  assert.deepEqual(ancestors, [])
  const chain = await collectAncestorOwnerships(
    async (runId) => inspections.get(runId) ?? { ok: false, created: null },
    'R-TOP',
  )
  assert.deepEqual(chain, [{ runId: 'R-TOP', engineFace: 'dag', initiatorSessionId: 'top-init', parentRunId: null, path: null, nodeSessionIds: [] }])
  // 防环：A→B→A 不死循环（返回有限数组）
  const loop = await collectAncestorOwnerships(async (runId) => inspections.get(runId), 'R-LOOP-A')
  assert.ok(Array.isArray(loop) && loop.length <= 2)
})

// ===================== 工具级（任务书 §5 表） =====================

test('[T1] 发起根会话 dag_status 本 run → 可读（快照零改动）', async () => {
  const harness = await makeHarness()
  try {
    const { result } = await runDag(harness, { runId: 'R-T1', initiator: 'ses-init-1' })
    assert.equal(result.engineFace, 'dag')
    const status = await harness.dagStatus({ runId: 'R-T1' }, { id: 'ses-init-1' })
    assert.equal(status.ok !== false, true, JSON.stringify(status.error))
    assert.equal(status.engineFace, 'dag')
    assert.equal(status.status, 'succeeded')
    assert.equal(harness.statusCalls(), 1, '可读路径照常调 engine.status')
  } finally {
    await harness.cleanup()
  }
})

test('[T2] 无关会话 dag_status → E_PATH_ESCAPE + details{attemptedRun, allowedPrefix, reason:not-in-scope}；不调 engine.status', async () => {
  const harness = await makeHarness()
  try {
    await runDag(harness, { runId: 'R-T2', initiator: 'ses-init-2' })
    const status = await harness.dagStatus({ runId: 'R-T2' }, { id: 'ses-outsider-2' })
    assert.equal(status.ok, false)
    assert.equal(status.error.code, 'E_PATH_ESCAPE')
    assert.equal(status.error.attemptedRun, 'R-T2')
    assert.equal(status.error.allowedPrefix, '/')
    assert.equal(status.error.reason, 'not-in-scope')
    assert.equal(harness.statusCalls(), 0, '拒绝路径不得调 engine.status（零副作用）')
    assert.equal(harness.journalLines('R-T2').length > 0, true)
  } finally {
    await harness.cleanup()
  }
})

test('[T3] 节点会话读本 run → 可读（规则4 quick，不动 sessionQuery）', async () => {
  const harness = await makeHarness()
  try {
    const { nodeSessionId } = await runDag(harness, { runId: 'R-T3', initiator: 'ses-init-3' })
    const status = await harness.dagStatus({ runId: 'R-T3' }, { id: nodeSessionId })
    assert.equal(status.ok !== false, true, JSON.stringify(status.error))
    assert.equal(status.status, 'succeeded')
  } finally {
    await harness.cleanup()
  }
})

test('[T4] 节点会话的后代（血缘经 sessionQuery 桩上溯）→ 可读（规则4 全链）', async () => {
  const sessionQuery = {
    readSession: async (sessionId) => ({ session: { id: sessionId, header: { id: sessionId } } }),
  }
  const harness = await makeHarness({ sessionQuery })
  try {
    const { nodeSessionId } = await runDag(harness, { runId: 'R-T4', initiator: 'ses-init-4' })
    const descendant = { id: 'ses-desc-4', header: { id: 'ses-desc-4', parentSession: nodeSessionId } }
    const status = await harness.dagStatus({ runId: 'R-T4' }, descendant)
    assert.equal(status.ok !== false, true, JSON.stringify(status.error))
  } finally {
    await harness.cleanup()
  }
})

test('[T5] 节点会话读兄弟 run → 拒（not-in-scope）', async () => {
  const harness = await makeHarness()
  try {
    const first = await runDag(harness, { runId: 'R-T5-A', initiator: 'ses-init-5a' })
    await runDag(harness, { runId: 'R-T5-B', initiator: 'ses-init-5b' })
    const status = await harness.dagStatus({ runId: 'R-T5-B' }, { id: first.nodeSessionId })
    assert.equal(status.ok, false)
    assert.equal(status.error.code, 'E_PATH_ESCAPE')
    assert.equal(status.error.reason, 'not-in-scope')
    assert.equal(harness.statusCalls(), 0)
  } finally {
    await harness.cleanup()
  }
})

test('[T6] flow_status 读 dag 面 run：非归属拒 / 归属可读（旁路封堵）', async () => {
  const harness = await makeHarness()
  try {
    await runDag(harness, { runId: 'R-T6', initiator: 'ses-init-6' })
    const denied = await harness.status({ runId: 'R-T6' }, { id: 'ses-outsider-6' })
    assert.equal(denied.ok, false)
    assert.equal(denied.error.code, 'E_PATH_ESCAPE')
    assert.equal(denied.error.attemptedRun, 'R-T6')
    const allowed = await harness.status({ runId: 'R-T6' }, { id: 'ses-init-6' })
    assert.equal(allowed.ok !== false, true, JSON.stringify(allowed.error))
  } finally {
    await harness.cleanup()
  }
})

test('[T7] flow_list：非归属方看不到 dag 条目 / 归属方可见 / flow 条目不受影响 / count 正确', async () => {
  const harness = await makeHarness()
  try {
    await runDag(harness, { runId: 'R-T7-DAG', initiator: 'ses-init-7' })
    await runFlow(harness, { runId: 'R-T7-FLOW', session: { id: 'ses-outsider-7' } })
    // 非归属方（顶层会话，无 sessionQuery）：dag 条目剔除、flow 条目保留
    const outsider = await harness.list({}, { id: 'ses-outsider-7' })
    assert.deepEqual(outsider.runs.map((run) => run.runId), ['R-T7-FLOW'])
    assert.equal(outsider.count, 1)
    // 归属方（发起会话）：两条都可见
    const owner = await harness.list({}, { id: 'ses-init-7' })
    assert.deepEqual(owner.runs.map((run) => run.runId).sort(), ['R-T7-DAG', 'R-T7-FLOW'])
    assert.equal(owner.count, 2)
  } finally {
    await harness.cleanup()
  }
})

test('[T8] 无身份（exec.agent 缺失）：dag_status / flow_status / flow_list 照常不过滤', async () => {
  const harness = await makeHarness()
  try {
    await runDag(harness, { runId: 'R-T8-DAG', initiator: 'ses-init-8' })
    await runFlow(harness, { runId: 'R-T8-FLOW', session: null })
    const status = await harness.dagStatus({ runId: 'R-T8-DAG' }, null)
    assert.equal(status.ok !== false, true, JSON.stringify(status.error))
    const flowStatus = await harness.status({ runId: 'R-T8-FLOW' }, null)
    assert.equal(flowStatus.ok !== false, true, JSON.stringify(flowStatus.error))
    const listed = await harness.list({}, null)
    assert.deepEqual(listed.runs.map((run) => run.runId).sort(), ['R-T8-DAG', 'R-T8-FLOW'])
    assert.equal(listed.count, 2)
  } finally {
    await harness.cleanup()
  }
})

test('[T9] 血缘解析失败（无 sessionQuery 且 header 有 parentSession，规则 3/4 未命中）→ E_SESSION_UNAVAILABLE', async () => {
  const harness = await makeHarness()
  try {
    await runDag(harness, { runId: 'R-T9', initiator: 'ses-init-9' })
    const caller = { id: 'ses-child-9', header: { id: 'ses-child-9', parentSession: 'ses-unknown-parent-9' } }
    const status = await harness.dagStatus({ runId: 'R-T9' }, caller)
    assert.equal(status.ok, false)
    assert.equal(status.error.code, 'E_SESSION_UNAVAILABLE')
    assert.match(status.error.message, /read-authz/)
    assert.match(status.error.message, /session-query-missing/)
    assert.equal(harness.statusCalls(), 0)
  } finally {
    await harness.cleanup()
  }
})

test('[T10] flow 面 run：无关会话 flow_status 照常可读（M1 行为不变）', async () => {
  const harness = await makeHarness()
  try {
    await runFlow(harness, { runId: 'R-T10', session: { id: 'ses-owner-10' } })
    const status = await harness.status({ runId: 'R-T10' }, { id: 'ses-unrelated-10' })
    assert.equal(status.ok !== false, true, JSON.stringify(status.error))
    assert.equal(harness.statusCalls(), 1)
  } finally {
    await harness.cleanup()
  }
})

test('[T11] parentRunId 链：父 run 节点会话读子 run 可读 / 另一根的子 run 拒（规则5）', async () => {
  const harness = await makeHarness()
  try {
    const parent = await runDag(harness, { runId: 'R-T11-PARENT', initiator: 'ses-init-11p' })
    await runDagChild(harness, { runId: 'R-T11-CHILD', parentRunId: 'R-T11-PARENT', path: '/R-T11-PARENT/child', initiator: undefined })
    // 父 run 的节点会话读子 run → 规则5 命中（祖先 R-T11-PARENT 的 nodeSessionIds）
    const allowed = await harness.dagStatus({ runId: 'R-T11-CHILD' }, { id: parent.nodeSessionId })
    assert.equal(allowed.ok !== false, true, JSON.stringify(allowed.error))
    // 另一根：节点会话不属于另一根的子 run
    await runDagChild(harness, { runId: 'R-T11-OTHER', parentRunId: 'R-T11-PARENT-OTHER', path: '/R-T11-PARENT-OTHER/child', initiator: undefined })
    const denied = await harness.dagStatus({ runId: 'R-T11-OTHER' }, { id: parent.nodeSessionId })
    assert.equal(denied.ok, false)
    assert.equal(denied.error.code, 'E_PATH_ESCAPE')
    assert.equal(denied.error.reason, 'not-in-scope')
    assert.equal(harness.statusCalls(), 1)
  } finally {
    await harness.cleanup()
  }
})

test('[T12] 补丁前 dag run（账本无 initiatorSessionId）：发起会话拒 / 节点会话可读（fail-closed）', async () => {
  const harness = await makeHarness()
  try {
    const { nodeSessionId } = await runDag(harness, { runId: 'R-T12', initiator: 'ses-init-12' })
    const rebuilt = stripInitiatorAndRelink(harness, 'R-T12')
    assert.equal('initiatorSessionId' in rebuilt.find((entry) => entry.event === 'run/created').payload, false)
    // 发起会话（原 initiator）→ 规则3 失效（账本无锚点）→ 拒（fail-closed）
    const denied = await harness.dagStatus({ runId: 'R-T12' }, { id: 'ses-init-12' })
    assert.equal(denied.ok, false)
    assert.equal(denied.error.code, 'E_PATH_ESCAPE')
    assert.equal(denied.error.reason, 'not-in-scope')
    // 节点会话 → 规则4（node/spawned 账本锚点仍有效）→ 可读
    const allowed = await harness.dagStatus({ runId: 'R-T12' }, { id: nodeSessionId })
    assert.equal(allowed.ok !== false, true, JSON.stringify(allowed.error))
  } finally {
    await harness.cleanup()
  }
})

test('[T13] 错误渲染：flow_status / dag_status 文本显式出现 E_PATH_ESCAPE（A62 具名直通）', async () => {
  const harness = await makeHarness()
  try {
    await runDag(harness, { runId: 'R-T13', initiator: 'ses-init-13' })
    const deniedStatus = await harness.status({ runId: 'R-T13' }, { id: 'ses-outsider-13' })
    assert.equal(deniedStatus.error.code, 'E_PATH_ESCAPE')
    const renderedFlow = harness.render('flow_status', deniedStatus)
    assert.match(renderedFlow, /E_PATH_ESCAPE/)
    const deniedDag = await harness.dagStatus({ runId: 'R-T13' }, { id: 'ses-outsider-13' })
    assert.equal(deniedDag.error.code, 'E_PATH_ESCAPE')
    const renderedDag = harness.render('dag_status', deniedDag)
    assert.match(renderedDag, /E_PATH_ESCAPE/)
  } finally {
    await harness.cleanup()
  }
})

test('[T14] 拒绝路径不调 engine.status / 不写 journal（零副作用，多工具合计）', async () => {
  const harness = await makeHarness()
  try {
    await runDag(harness, { runId: 'R-T14', initiator: 'ses-init-14' })
    const journalCountBefore = harness.journalLines('R-T14').length
    await harness.dagStatus({ runId: 'R-T14' }, { id: 'ses-outsider-14' })
    await harness.status({ runId: 'R-T14' }, { id: 'ses-outsider-14' })
    await harness.list({}, { id: 'ses-outsider-14' })
    assert.equal(harness.statusCalls(), 0, '三处读工具的拒绝/剔除路径都不得调 engine.status')
    assert.equal(harness.journalLines('R-T14').length, journalCountBefore, 'journal 不得有任何新条目')
  } finally {
    await harness.cleanup()
  }
})

// ===================== R1 修复轮（异族复核 PASS_WITH_NOTES 处置） =====================

test('[P13] collectAncestorOwnerships 8 级边界: 第 8 级命中 ancestor / 仅第 9 级 not-in-scope (F3-c)', async () => {
  // 链：A1 → A2 → … → A8 → A9（A9 顶层）。锚点在第 8 级（A8 的 initiator）→ 放行；只在第 9 级（A9）→ 拒。
  const makeInspect = (anchorRun) => async (runId) => {
    const idx = Number(runId.slice(1))
    const parent = idx < 9 ? `A${idx + 1}` : null
    const initiator = runId === anchorRun ? 'own-anchor' : `init-${runId}`
    return { ok: true, created: { payload: { engineFace: 'dag', initiatorSessionId: initiator, parentRunId: parent } }, entries: [] }
  }
  const target = { engineFace: 'dag', initiatorSessionId: 'someone-else', nodeSessionIds: [], parentRunId: 'A1' }
  // 锚点在 A8：上溯收集 A1..A8（8 级封顶），A8 命中
  const ancestors8 = await collectAncestorOwnerships(makeInspect('A8'), 'A1')
  assert.equal(ancestors8.length, 8, '上溯上限 8 级')
  const allowed = canReadRun({ target, caller: { sessionId: 'own-anchor', chain: ['own-anchor'], ancestorOwnerships: ancestors8 } })
  assert.deepEqual(allowed, { allowed: true, reason: 'ancestor', via: 'A8' })
  // 锚点仅在 A9（第 9 级）：收集仍止于 8 级 → A9 不参与判定 → 拒
  const ancestors9 = await collectAncestorOwnerships(makeInspect('A9'), 'A1')
  assert.equal(ancestors9.length, 8)
  const denied = canReadRun({ target, caller: { sessionId: 'own-anchor', chain: ['own-anchor'], ancestorOwnerships: ancestors9 } })
  assert.equal(denied.allowed, false)
  assert.equal(denied.reason, 'not-in-scope')
})

test('[T15] flow_list F1: 他人 dag 条目挤占时放大取数, 归属方自己的 run 仍返回', async () => {
  const harness = await makeHarness()
  try {
    // 复刻复核探针 [Q-B]：先造自己的 flow run，再造 2 个他人的 dag run（更近期，list 前两页被其占据）
    await runFlow(harness, { runId: 'R-T15-FLOW', session: { id: 'ses-self-15' } })
    await runDag(harness, { runId: 'R-T15-DAG-A', initiator: 'ses-other-15a' })
    await runDag(harness, { runId: 'R-T15-DAG-B', initiator: 'ses-other-15b' })
    const listed = await harness.list({ limit: 2 }, { id: 'ses-self-15' })
    assert.deepEqual(listed.runs.map((run) => run.runId), ['R-T15-FLOW'], '自己的条目不得被他人 dag 条目挤掉')
    assert.equal(listed.count, 1)
    // 放大确实发生：engine.list 至少两次；首次入参 limit=2（与现状相同），第二次翻倍
    const calls = harness.listCalls()
    assert.ok(calls.length >= 2, `engine.list 恰 ${calls.length} 次，未放大取数`)
    assert.equal(calls[0].limit, 2)
    assert.equal(calls[1].limit, 4)
  } finally {
    await harness.cleanup()
  }
})

test('[T16] flow_list F1 回归锁: 无 dag 条目剔除时 engine.list 恰一次且入参不变', async () => {
  const harness = await makeHarness()
  try {
    await runDag(harness, { runId: 'R-T16-DAG', initiator: 'ses-init-16' })
    await runFlow(harness, { runId: 'R-T16-FLOW', session: { id: 'ses-init-16' } })
    // 归属方两条都可见（无剔除）→ 单次取数、入参与现状逐字相同
    const owner = await harness.list({ limit: 2 }, { id: 'ses-init-16' })
    assert.equal(owner.count, 2)
    let calls = harness.listCalls()
    assert.equal(calls.length, 1, '无剔除时不得放大取数')
    assert.deepEqual(calls[0], { storageDir: harness.storageDir, limit: 2 })
    // 纯 flow 面（无 dag 条目）同单次
    const nextBase = harness.listCalls().length
    await harness.list({ limit: 20 }, { id: 'ses-init-16' })
    calls = harness.listCalls()
    assert.equal(calls.length, nextBase + 1, 'flow 面单次取数')
    assert.deepEqual(calls[nextBase], { storageDir: harness.storageDir, limit: 20 })
  } finally {
    await harness.cleanup()
  }
})

test('[T17] flow_list 血缘 memo: 有 parentSession 的调用方 + 2 个隐藏 dag 条目 → readSession 仅一轮上溯 (F3-a)', async () => {
  let readCalls = 0
  const sessionQuery = {
    readSession: async (sessionId) => {
      readCalls += 1
      // snapshotHeader 先取 snapshot.header（continuation.js#snapshotHeader 双键容错）
      return { header: { id: sessionId, ...(sessionId === 'ses-mid-17' ? { parentSession: 'ses-top-17' } : {}) } }
    },
  }
  const harness = await makeHarness({ sessionQuery })
  try {
    await runDag(harness, { runId: 'R-T17-DAG-A', initiator: 'ses-other-17a' })
    await runDag(harness, { runId: 'R-T17-DAG-B', initiator: 'ses-other-17b' })
    const caller = { id: 'ses-child-17', header: { id: 'ses-child-17', parentSession: 'ses-mid-17' } }
    const listed = await harness.list({}, caller)
    assert.equal(listed.ok !== false, true, JSON.stringify(listed.error))
    assert.equal(listed.count, 0, '两个 dag 条目都不可读')
    // 一轮上溯 = child→mid→top 共 2 次 readSession；memo 保证第二个条目不再上溯（否则 4 次）
    assert.equal(readCalls, 2, `readSession 恰 ${readCalls} 次（memo 失效会翻倍）`)
  } finally {
    await harness.cleanup()
  }
})

test('[T18] flow_list 血缘解析失败: 静默剔除该条 + log, 不整单报错不放行 (F3-b)', async () => {
  const harness = await makeHarness()
  try {
    await runDag(harness, { runId: 'R-T18-DAG', initiator: 'ses-init-18' })
    await runFlow(harness, { runId: 'R-T18-FLOW', session: { id: 'ses-child-18' } })
    // caller 带 parentSession 但无 sessionQuery → dag_status 整单 E_SESSION_UNAVAILABLE；flow_list 只剔该条
    const caller = { id: 'ses-child-18', header: { id: 'ses-child-18', parentSession: 'ses-unknown-18' } }
    const listed = await harness.list({}, caller)
    assert.equal(listed.ok !== false, true, 'flow_list 不得整单报错')
    assert.deepEqual(listed.runs.map((run) => run.runId), ['R-T18-FLOW'], '血缘失败的 dag 条目剔除（不放行）')
    assert.equal(listed.count, 1)
    assert.equal(harness.listCalls().length, 1, '返回数 < 请求数 → 不放大')
    assert.ok(
      harness.logs.some((line) => line.includes('flow_list 剔除不可读 dag run「R-T18-DAG」') && line.includes('E_SESSION_UNAVAILABLE')),
      '剔除必须留 log（E_SESSION_UNAVAILABLE）',
    )
    // 对照：同 caller 的 dag_status 是整单 E_SESSION_UNAVAILABLE（两种语义并存，锁死差异）
    const status = await harness.dagStatus({ runId: 'R-T18-DAG' }, caller)
    assert.equal(status.ok, false)
    assert.equal(status.error.code, 'E_SESSION_UNAVAILABLE')
  } finally {
    await harness.cleanup()
  }
})

test('[T20] flow_list engineFace=dag 组合归属过滤: 非归属方空 / 归属方可见 (F3-d)', async () => {
  const harness = await makeHarness()
  try {
    await runDag(harness, { runId: 'R-T20-DAG', initiator: 'ses-init-20' })
    await runFlow(harness, { runId: 'R-T20-FLOW', session: { id: 'ses-outsider-20' } })
    const outsider = await harness.list({ engineFace: 'dag' }, { id: 'ses-outsider-20' })
    assert.deepEqual(outsider.runs, [])
    assert.equal(outsider.count, 0)
    const owner = await harness.list({ engineFace: 'dag' }, { id: 'ses-init-20' })
    assert.deepEqual(owner.runs.map((run) => run.runId), ['R-T20-DAG'])
    assert.equal(owner.count, 1)
  } finally {
    await harness.cleanup()
  }
})

test('[T21] 调用方 session.id 缺失回退 header.id: 归属判定同口径 (F3-e)', async () => {
  const harness = await makeHarness()
  try {
    await runDag(harness, { runId: 'R-T21', initiator: 'ses-init-21' })
    // session 对象只有 header.id（无 session.id）
    const ownerByHeader = await harness.dagStatus({ runId: 'R-T21' }, { header: { id: 'ses-init-21' } })
    assert.equal(ownerByHeader.ok !== false, true, JSON.stringify(ownerByHeader.error))
    const outsiderByHeader = await harness.dagStatus({ runId: 'R-T21' }, { header: { id: 'ses-outsider-21' } })
    assert.equal(outsiderByHeader.ok, false)
    assert.equal(outsiderByHeader.error.code, 'E_PATH_ESCAPE')
  } finally {
    await harness.cleanup()
  }
})
