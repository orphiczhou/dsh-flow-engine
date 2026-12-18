/**
 * URE/T-U20-P（docs/19:75，P-3）：单编排根·插件侧接线。
 *
 * 覆盖（任务书 §4 用例 1–10）：
 *  ① 负·直系：外层 dag run 节点会话在跑时同会话再调 dag_run → E_DAG_NESTED_ROOT（details 全字段）+
 *     外层账本恰 +1 条 dag_run/rejected{reason:'nested-root'}；请求 runId 无 journal；外层释放后 succeeded；
 *  ② 负·孙会话：调用方 parent = 节点会话、sessionQuery 上溯到顶层 → lineage 三级 → 拒；
 *  ③ 负·血缘解析失败（五形态）：sessionQuery 缺失 / readSession 抛错 / 形状非法 / 成环 / 触顶 →
 *     E_SESSION_UNAVAILABLE{callerSessionId,reason,step}；零副作用（不占槽、不建 journal、外层账本不变）；
 *  ④ 正·顶层用户会话：header 无 parentSession、不传 sessionQuery → 成功；
 *  ⑤ 负·flow_run 旁路封堵（T-U20c，U-30 在可解析调用方身份的宿主上闭合——sessionQuery 可用且 readSession 成功；
 *     Lead 裁定 2026-12-08）：外层 dag run 节点会话在跑时
 *     同会话调 flow_run → E_DAG_NESTED_ROOT + 外层账本恰 +1 条 dag_run/rejected{requestedEngineFace:'flow'}；
 *     （无身份来源 / 解析失败的宿主上旁路不可检出——尽力而为口径，不拦不误伤；见 [8]/[+1]）；
 *     ⑤b 正·flow 面外层对照：flow 面 run 的节点会话再调 flow_run → 不拦（M1 嵌套 run 语义保留）；
 *  ⑥ 正·挂起态外层：外层 SUSPENDED（gate pending）→ 同身份 dag_run 放行；
 *  ⑦ 正·已收口外层：外层终态后同身份调用放行；
 *  ⑧ 透传形状：dag_run 引擎请求含 callerSessionId + 逐项相等 callerLineage；[8]（本 harness 不给 flow 工具传
 *     sessionQuery——无身份解析来源 → flow_run 不透传两键，属 T-U20c 尽力而为口径）；⑧b（makeFlowRunWithQuery
 *     有 sessionQuery）flow_run 把 callerSessionId / callerLineage 传进引擎 run 选项，形状与 dag_run 一致；
 *  ⑨ 纯函数：resolveCallerLineage 矩阵（顶层 / 三级链 / 双键 / 无会话 id / 五种失败 / 环 / 触顶 / 自定义上限）；
 *  ⑩ 回归：supervisor 调用方仍 E_PERM_DENIED（HB-4），不触碰 sessionQuery。
 *
 * 夹具：真 flow-core 引擎 + 受控 fake executor（插件契约 run(nodeSpec,input,scope)：
 * 先 `await scope.onSpawn(固定会话 id)` 让内核登记 node/spawned，再按需挂起 Deferred——探针
 * tmp/ure-t-u20p/probe1-fake-executor.mjs 实证该报会话方式）；sessionQuery 双键容错抄
 * m1-flow-send.test.mjs makeSnapshot/makeSessionQuery；harness 骨架抄 ure-dag-tools/m1-multi-run。
 */

import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { mkdtemp, rm } from 'node:fs/promises'

import { createFlowTools, createDagTools, createRunSlotContext, resolveCallerLineage } from '../lib/tools.js'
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

async function waitFor(predicate, { timeoutMs = 10_000, intervalMs = 2, label = 'waitFor' } = {}) {
  const startedAt = Date.now()
  for (;;) {
    if (predicate()) return
    if (Date.now() - startedAt > timeoutMs) throw new Error(`[ure/single-root] ${label} 超时（${timeoutMs}ms）`)
    await new Promise((resolve) => setTimeout(resolve, intervalMs))
  }
}

/**
 * 受控执行器（插件契约）。`hold` 中的 runId：节点先 scope.onSpawn(固定会话 id) 再挂 Deferred；
 * 其余自动完成。固定会话 id = `S-<runId>-<nodeId>`（进内核 node/spawned → registry）。
 */
function makeFakeExecutor() {
  const executor = {
    hold: new Set(),
    pending: new Map(),
    calls: [],
    // [T-U20c 夹具修复] onSpawn 完成后的登记表：等「外层节点已被内核登记（node/spawned + registerNodeSession）」
    // 必须等这个而不是 calls——calls 在 scope.onSpawn 之前登记，等 calls 会在内核尚未落账时提前放行（竞态，见
    // evidence/ure/P0/T-U20c/FLAKY-FIX-2026-12-08.md）。calls 仍保留给 run 已结算后只需要 sessionId 的地方。
    spawned: [],
    async run(nodeSpec, _input, scope) {
      const runId = scope?.runId ?? 'unknown'
      const nodeId = nodeSpec?.id ?? 'unknown'
      const sessionId = `S-${runId}-${nodeId}`
      executor.calls.push({ runId, nodeId, sessionId })
      // 关键：先报会话（内核经此落 node/spawned journal + registerNodeSession），再决定是否挂起。
      if (typeof scope?.onSpawn === 'function') await scope.onSpawn(sessionId)
      executor.spawned.push({ runId, nodeId, sessionId })
      if (!executor.hold.has(runId)) {
        return { output: { node: nodeId }, sessionId, stopReason: 'completed' }
      }
      const deferred = new Deferred()
      executor.pending.set(`${runId}:${nodeId}`, deferred)
      const onAbort = () => {
        const error = new Error(`aborted: ${String(scope?.signal?.reason ?? '')}`)
        error.code = 'E_CANCELLED'
        deferred.reject(error)
      }
      if (scope?.signal?.aborted) onAbort()
      else scope?.signal?.addEventListener?.('abort', onAbort, { once: true })
      try {
        await deferred.promise
        return { output: { node: nodeId }, sessionId, stopReason: 'completed' }
      } finally {
        scope?.signal?.removeEventListener?.('abort', onAbort)
        executor.pending.delete(`${runId}:${nodeId}`)
      }
    },
    release(runId) {
      for (const [key, deferred] of executor.pending) {
        if (key.startsWith(`${runId}:`)) deferred.resolve({})
      }
    },
  }
  return executor
}

/** session → gate → session（挂起门禁流：n1 完成后 gate pending → SUSPENDED）。 */
function sessionThenGateFlow(id) {
  return {
    id,
    dslVersion: '0.1',
    nodes: [
      { id: 'n1', type: 'session', input: { prompt: 'do n1' } },
      { id: 'g', type: 'human_gate', input: { prompt: '等待批准', choices: ['approve', 'reject'] }, timeoutMs: 3_600_000 },
    ],
    edges: [{ from: 'n1', to: 'g' }],
  }
}

function sessionFlow(id, nodeId = 'n1') {
  return { id, dslVersion: '0.1', nodes: [{ id: nodeId, type: 'session', input: { prompt: `do ${nodeId}` } }], edges: [] }
}

/** fakeMintPort（ure-dag-tools 同款）：request 恒 pending → run SUSPENDED。 */
function pendingMintPort() {
  const port = {
    available: () => true,
    calls: [],
    async request(request) {
      port.calls.push(request)
      return { kind: 'pending', ref: 'APR-PENDING' }
    },
  }
  return port
}

/** readSession 返回快照（双键：header 或 session；m1-flow-send 范式）。 */
function makeSnapshot({ id, parentSession, headerKey = 'header' } = {}) {
  const header = { type: 'session', version: 4, id, createdAt: 1_000_000 }
  if (parentSession !== undefined) header.parentSession = parentSession
  const snapshot = { inheritedEventCount: 0, events: [] }
  snapshot[headerKey] = header
  return snapshot
}

/** 假 sessionQuery：map（id → 快照 | 'throw' | (id,nth)=>快照）；`map.default` 兜底；记录调用序列。
 *  硬停（Lead 2026-12-13 mutation 反馈）：累计调用超过 1000 次 → 抛错（转 read-failed）——
 *  无界链夹具在「终止性被破坏的变异」下落到断言红 / read-failed，而不是 OOM 挂死。 */
function makeSessionQuery(map = {}) {
  const calls = []
  let invocations = 0
  return {
    calls,
    service: {
      async readSession(sessionId) {
        invocations += 1
        if (invocations > 1000) {
          throw new Error(`chain generator exhausted after 1000 readSession calls (session ${sessionId})`)
        }
        calls.push(sessionId)
        const value = map[sessionId] !== undefined ? map[sessionId] : map.default
        if (value === 'throw') throw new Error(`readSession(${sessionId}) failed`)
        if (typeof value === 'function') return value(sessionId, calls.length)
        return value
      },
    },
  }
}

/** 会话桩：header 闭集形状（rc.5 dsh-session/lib/types）。 */
function session({ id, origin, parentSession }) {
  const header = { type: 'session', version: 4, id, createdAt: 1_000_000 }
  if (origin !== undefined) header.origin = origin
  if (parentSession !== undefined) header.parentSession = parentSession
  return { id, header }
}

const U = () => session({ id: 'U' })
const S1 = () => session({ id: 'S1', origin: 'subagent', parentSession: 'U' })
const G = () => session({ id: 'G', origin: 'subagent', parentSession: 'S1' })
const SUP = () => session({ id: 'SUP', origin: 'supervisor' })

/**
 * 工具面夹具：真 flow-core + createDagTools/createFlowTools 共池；可注入 sessionQuery 与引擎 spy。
 */
async function makeHarness(options = {}) {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'ure-single-root-'))
  const storageDir = path.join(workspace, '.dsh-flow')
  const executor = options.executor ?? makeFakeExecutor()
  const engine = flowCore.createEngine({ executor, config: {} })
  let core = { ...engine, verifyJournal: flowCore.verifyJournal, engineInfo: { kind: 'flow-core' } }
  const engineRequests = []
  if (options.spyEngine === true) {
    const delegate = core
    core = {
      ...delegate,
      async run(request) {
        engineRequests.push({ tool: request.engineFace, request })
        return delegate.run(request)
      },
    }
  }
  const logs = []
  const log = (message) => logs.push(String(message))
  const engineResolver = { get: async () => core }
  const config = { storageDir, ...(options.config ?? {}) }
  const sessionQuery = options.sessionQuery === undefined ? undefined : options.sessionQuery
  const shared = createRunSlotContext({ config, log })
  const flowTools = createFlowTools({ engineResolver, config, log, ports: options.ports ?? {}, shared })
  const dagTools = createDagTools({ engineResolver, config, log, ports: options.ports ?? {}, sessionQuery, shared })
  const tools = new Map([...flowTools, ...dagTools].map((definition) => [definition.name, definition]))
  const makeExec = (agentSession) => ({
    agent: agentSession === undefined ? undefined : { session: agentSession },
    cwd: workspace,
    signal: new AbortController().signal,
  })
  const call = (name, agentSession) => (args) => tools.get(name).execute(args, makeExec(agentSession))
  return {
    workspace,
    storageDir,
    executor,
    logs,
    core,
    engineRequests,
    tools,
    shared,
    makeExec,
    dagRun: (agentSession) => call('dag_run', agentSession),
    flowRun: (agentSession) => call('flow_run', agentSession),
    flowStatus: (agentSession) => call('flow_status', agentSession),
    journalLines(runId) {
      const file = path.join(storageDir, 'runs', `${runId}.jsonl`)
      if (!fs.existsSync(file)) return []
      return fs
        .readFileSync(file, 'utf8')
        .split('\n')
        .filter((line) => line.trim() !== '')
        .map((line) => JSON.parse(line))
    },
    journalExists(runId) {
      return fs.existsSync(path.join(storageDir, 'runs', `${runId}.jsonl`))
    },
    rejectedEntries(runId) {
      return this.journalLines(runId).filter((item) => item.event === 'dag_run/rejected')
    },
    cleanup: () => rm(workspace, { recursive: true, force: true }),
  }
}

/** 启动一个「节点会话在跑」的外层 dag run；返回其节点会话 id。 */
async function startHeldOuter(harness, { runId, flow }) {
  harness.executor.hold.add(runId)
  const runPromise = harness.dagRun(U())({ flow: flow ?? sessionFlow(`${runId}-flow`), runId })
  await waitFor(() => harness.executor.spawned.some((entry) => entry.runId === runId), { label: `外层 ${runId} 节点开始（内核已登记 node/spawned）` })
  const nodeSessionId = harness.executor.spawned.find((entry) => entry.runId === runId).sessionId
  return { runPromise, nodeSessionId }
}

// ===================== ⑨ 纯函数 resolveCallerLineage 矩阵 =====================

test('[9] resolveCallerLineage：顶层（无 parentSession）→ [id]，不触碰 sessionQuery', async () => {
  const query = makeSessionQuery()
  const result = await resolveCallerLineage({ agent: { session: U() } }, query.service)
  assert.deepEqual(result, { ok: true, lineage: ['U'] })
  assert.equal(query.calls.length, 0)
})

test('[9] resolveCallerLineage：三级链（G → S1 → U）经 sessionQuery 上溯', async () => {
  const query = makeSessionQuery({
    S1: makeSnapshot({ id: 'S1', parentSession: 'U' }),
    U: makeSnapshot({ id: 'U' }),
  })
  const result = await resolveCallerLineage({ agent: { session: G() } }, query.service)
  assert.deepEqual(result, { ok: true, lineage: ['G', 'S1', 'U'] })
  assert.deepEqual(query.calls, ['S1', 'U'])
})

test('[9] resolveCallerLineage：`{session: header}` 双键容错（M5 锚点）', async () => {
  const query = makeSessionQuery({
    S1: makeSnapshot({ id: 'S1', parentSession: 'U', headerKey: 'session' }),
    U: makeSnapshot({ id: 'U', headerKey: 'session' }),
  })
  const result = await resolveCallerLineage({ agent: { session: G() } }, query.service)
  assert.deepEqual(result, { ok: true, lineage: ['G', 'S1', 'U'] })
})

test('[9] resolveCallerLineage：id 双位取法（session.id / header.id）', async () => {
  const query = makeSessionQuery()
  // header 里有 id、session 外层无 id（resolveCallerProvenance 同源容错）
  const result = await resolveCallerLineage({ agent: { session: { header: { id: 'X' } } } }, query.service)
  assert.deepEqual(result, { ok: true, lineage: ['X'] })
  assert.equal(query.calls.length, 0)
})

test('[9] resolveCallerLineage：调用方无会话 id → {ok:true, lineage:[]}（不拦截，Lead 口径 1）', async () => {
  assert.deepEqual(await resolveCallerLineage({ agent: undefined }, null), { ok: true, lineage: [] })
  assert.deepEqual(await resolveCallerLineage({ agent: { session: { header: { type: 'session' } } } }, null), { ok: true, lineage: [] })
  assert.deepEqual(await resolveCallerLineage(undefined, undefined), { ok: true, lineage: [] })
})

test('[9] resolveCallerLineage：五种失败形态（session-query-missing / read-failed / malformed / cycle / depth-cap）', async () => {
  const gExec = { agent: { session: G() } }
  // ① sessionQuery 缺失（undefined / null / 无 readSession）
  assert.deepEqual(await resolveCallerLineage(gExec, undefined), { ok: false, reason: 'session-query-missing', step: 'S1' })
  assert.deepEqual(await resolveCallerLineage(gExec, null), { ok: false, reason: 'session-query-missing', step: 'S1' })
  assert.deepEqual(await resolveCallerLineage(gExec, {}), { ok: false, reason: 'session-query-missing', step: 'S1' })
  // ② readSession 抛错
  const throwQuery = makeSessionQuery({ S1: 'throw' })
  const thrown = await resolveCallerLineage(gExec, throwQuery.service)
  assert.equal(thrown.ok, false)
  assert.equal(thrown.reason, 'read-failed')
  assert.equal(thrown.step, 'S1')
  assert.equal(typeof thrown.detail, 'string')
  // ③ 返回形状非法
  const malformedQuery = makeSessionQuery({ S1: 5 })
  assert.deepEqual(await resolveCallerLineage(gExec, malformedQuery.service), { ok: false, reason: 'malformed', step: 'S1' })
  const emptyQuery = makeSessionQuery({ S1: {} })
  assert.deepEqual(await resolveCallerLineage(gExec, emptyQuery.service), { ok: false, reason: 'malformed', step: 'S1' })
  // ④ 成环：S1 的父指回 G
  const cycleQuery = makeSessionQuery({ S1: makeSnapshot({ id: 'S1', parentSession: 'G' }) })
  assert.deepEqual(await resolveCallerLineage(gExec, cycleQuery.service), { ok: false, reason: 'cycle', step: 'G' })
  // 自指：S1 的父是 S1 自己
  const selfCycle = makeSessionQuery({ S1: makeSnapshot({ id: 'S1', parentSession: 'S1' }) })
  assert.deepEqual(await resolveCallerLineage(gExec, selfCycle.service), { ok: false, reason: 'cycle', step: 'S1' })
  // ⑤ 触顶：无限父链（每个 id 的父都是新 id）——经 makeSessionQuery 的 1000 次硬停兜底（无界链防 OOM）
  const infiniteQuery = makeSessionQuery({
    S1: makeSnapshot({ id: 'S1', parentSession: 'P1' }),
    default: (id) => makeSnapshot({ id, parentSession: `${id}x` }),
  })
  const capped = await resolveCallerLineage(gExec, infiniteQuery.service)
  assert.equal(capped.ok, false)
  assert.equal(capped.reason, 'depth-cap')
  // 自定义上限：maxDepth 2 → 第二个父即触顶
  const small = await resolveCallerLineage(gExec, infiniteQuery.service, { maxDepth: 2 })
  assert.equal(small.reason, 'depth-cap')
  assert.equal(small.step, 'P1')
  // F6（异族复核采纳）：快照 header.id 与请求 parentId 不一致 / 缺 id → malformed（fail-closed）
  const mismatchQuery = makeSessionQuery({ S1: makeSnapshot({ id: 'OTHER', parentSession: 'U' }) })
  assert.deepEqual(await resolveCallerLineage(gExec, mismatchQuery.service), { ok: false, reason: 'malformed', step: 'S1' })
  const noIdQuery = makeSessionQuery({ S1: { header: { parentSession: 'U' } } })
  assert.deepEqual(await resolveCallerLineage(gExec, noIdQuery.service), { ok: false, reason: 'malformed', step: 'S1' })
})

test('[9] 默认帽边界（F3，异族复核采纳）：恰好 32 级链 ok；第 33 级 → depth-cap 且 step = 第 33 个 id', async () => {
  /** 链夹具：readSession(P_n) → parent = P_{n+1}，直到 lastParent（其自身无父）。G 的父 = P1（caller header）。 */
  const makeChain = (lastParent) => ({
    async readSession(id) {
      const n = Number(id.slice(1))
      return makeSnapshot({ id, parentSession: n < lastParent ? `P${n + 1}` : undefined })
    },
  })
  /** 链头：G 的父 = P1（caller header），不走 sessionQuery。 */
  const chainCaller = session({ id: 'G', origin: 'subagent', parentSession: 'P1' })
  // 恰好 32 级：lineage = G + P1..P31（32 项），P31 无父 → ok
  const ok32 = await resolveCallerLineage({ agent: { session: chainCaller } }, makeChain(31))
  assert.deepEqual(ok32, { ok: true, lineage: ['G', ...Array.from({ length: 31 }, (_, i) => `P${i + 1}`)] })
  // 第 33 级：P31 的父 = P32（第 33 个 id）→ 默认帽 32 触顶
  const cap33 = await resolveCallerLineage({ agent: { session: chainCaller } }, makeChain(32))
  assert.deepEqual(cap33, { ok: false, reason: 'depth-cap', step: 'P32' })
})

// ===================== ① 负·直系 + ② 负·孙会话 =====================

test('[1] 负·直系：外层节点会话在跑 → E_DAG_NESTED_ROOT + 外层账本恰 +1 条 dag_run/rejected；请求 runId 无 journal；释放后外层 succeeded', async () => {
  const query = makeSessionQuery({ U: makeSnapshot({ id: 'U' }) })
  const harness = await makeHarness({ sessionQuery: query.service })
  try {
    const { runPromise, nodeSessionId } = await startHeldOuter(harness, { runId: 'R1' })
    const journalBefore = harness.journalLines('R1').length
    const rejectedBefore = harness.rejectedEntries('R1').length
    assert.equal(rejectedBefore, 0)
    // 直系节点会话身份（parent = 顶层 U；sessionQuery 只需能读 U）
    const caller = session({ id: nodeSessionId, origin: 'subagent', parentSession: 'U' })
    const nested = await harness.dagRun(caller)({ flow: sessionFlow('nested-1'), runId: 'R1-NEST' })
    assert.equal(nested.ok, false)
    assert.equal(nested.error.code, 'E_DAG_NESTED_ROOT')
    assert.equal(nested.error.runId, 'R1')
    assert.equal(nested.error.requestedRunId, 'R1-NEST')
    assert.equal(nested.error.nodeId, 'n1')
    assert.equal(nested.error.attempt, 1)
    assert.equal(nested.error.callerSession, nodeSessionId)
    // 外层账本恰 +1 条 dag_run/rejected
    const rejected = harness.rejectedEntries('R1')
    assert.equal(rejected.length, 1)
    assert.equal(rejected[0].payload.reason, 'nested-root')
    assert.equal(rejected[0].payload.callerSession, nodeSessionId)
    assert.equal(harness.journalLines('R1').length, journalBefore + 1)
    // 被拒调用零副作用：不建 journal
    assert.equal(harness.journalExists('R1-NEST'), false)
    // 释放后外层照常收口
    harness.executor.release('R1')
    const outer = await runPromise
    assert.equal(outer.status, 'succeeded')
  } finally {
    await harness.cleanup()
  }
})

test('[2] 负·孙会话：G（parent=S1，S1 是外层节点会话）→ lineage [G,S1,U] → 拒 + callerSession=G', async () => {
  // sessionQuery：U 顶层；其余任意 id（= 外层节点会话 S1 语义）的父一律是 U。
  const query = makeSessionQuery({
    U: makeSnapshot({ id: 'U' }),
    default: (id) => makeSnapshot({ id, parentSession: 'U' }),
  })
  const harness = await makeHarness({ sessionQuery: query.service })
  try {
    const { runPromise, nodeSessionId } = await startHeldOuter(harness, { runId: 'R2' })
    const caller = session({ id: 'G', origin: 'subagent', parentSession: nodeSessionId })
    const nested = await harness.dagRun(caller)({ flow: sessionFlow('nested-2'), runId: 'R2-NEST' })
    assert.equal(nested.ok, false)
    assert.equal(nested.error.code, 'E_DAG_NESTED_ROOT')
    assert.equal(nested.error.callerSession, 'G')
    assert.equal(nested.error.runId, 'R2')
    assert.equal(nested.error.sessionId, nodeSessionId)
    assert.equal(nested.error.requestedRunId, 'R2-NEST')
    const rejected = harness.rejectedEntries('R2')
    assert.equal(rejected.length, 1)
    assert.equal(rejected[0].payload.callerSession, 'G')
    assert.equal(rejected[0].payload.requestedRunId, 'R2-NEST')
    assert.deepEqual(nested.error.callerLineage, ['G', nodeSessionId, 'U'])
    assert.equal(harness.journalExists('R2-NEST'), false)
    harness.executor.release('R2')
    const outer = await runPromise
    assert.equal(outer.status, 'succeeded')
  } finally {
    await harness.cleanup()
  }
})

// ===================== ③ 负·血缘解析失败（fail-closed，零副作用） =====================

test('[3] 负·血缘解析失败：五种形态均 E_SESSION_UNAVAILABLE{reason,step}；不占槽、不建 journal、外层账本不变', async () => {
  const cases = [
    { label: 'session-query-missing', sessionQuery: undefined },
    { label: 'read-failed', sessionQuery: makeSessionQuery({ S1: 'throw' }).service },
    { label: 'malformed', sessionQuery: makeSessionQuery({ S1: {} }).service },
    {
      label: 'cycle',
      sessionQuery: makeSessionQuery({ S1: makeSnapshot({ id: 'S1', parentSession: 'G' }) }).service,
    },
    {
      label: 'depth-cap',
      // 无界链经 makeSessionQuery 硬停兜底（>1000 次调用 → read-failed）——防「终止性被破坏的变异」OOM
      sessionQuery: makeSessionQuery({
        S1: makeSnapshot({ id: 'S1', parentSession: 'P1' }),
        default: (id) => makeSnapshot({ id, parentSession: `${id}x` }),
      }).service,
    },
  ]
  for (const item of cases) {
    // maxConcurrentRuns:1 + 外层占槽：解析失败必须发生在 acquireRunSlot 之前（否则会排队而非立即拒）
    const harness = await makeHarness({
      sessionQuery: item.sessionQuery,
      config: { maxConcurrentRuns: 1 },
    })
    try {
      const { runPromise } = await startHeldOuter(harness, { runId: 'R3' })
      const journalBefore = harness.journalLines('R3').length
      const caller = session({ id: 'G', origin: 'subagent', parentSession: 'S1' })
      const nested = await harness.dagRun(caller)({ flow: sessionFlow('nested-3'), runId: 'R3-NEST' })
      assert.equal(nested.ok, false, item.label)
      assert.equal(nested.error.code, 'E_SESSION_UNAVAILABLE', item.label)
      assert.equal(nested.error.reason, item.label, item.label)
      assert.equal(nested.error.callerSessionId, 'G', item.label)
      assert.equal(typeof nested.error.step, 'string', item.label)
      assert.ok(nested.error.step.length > 0, item.label)
      // 零副作用三断言（Lead 口径 2）：不占槽（槽位 stats：外层占 1、无排队）、不建 journal、外层账本不变
      assert.equal(harness.journalExists('R3-NEST'), false, item.label)
      assert.equal(harness.journalLines('R3').length, journalBefore, item.label)
      assert.equal(harness.rejectedEntries('R3').length, 0, item.label)
      // F4（异族复核采纳）：「不占槽」以 runSlots.stats() 为证——外层占 1 / 队列空（被拒调用既不 active 也不 queued）
      assert.deepEqual(harness.shared.runSlots.stats(), { active: 1, queued: 0, limit: 1 }, item.label)
      // 失败后槽位池健康：同调用方再来一次仍是同一错误（证明不是排队超时假象）
      const again = await harness.dagRun(caller)({ flow: sessionFlow('nested-3b'), runId: 'R3-NEST2' })
      assert.equal(again.error.code, 'E_SESSION_UNAVAILABLE', item.label)
      assert.equal(harness.journalExists('R3-NEST2'), false, item.label)
      harness.executor.release('R3')
      const outer = await runPromise
      assert.equal(outer.status, 'succeeded', item.label)
    } finally {
      await harness.cleanup()
    }
  }
})

// ===================== ④ 正·顶层用户会话 =====================

test('[4] 正·顶层：自身 header 无 parentSession、不传 sessionQuery → dag_run 成功', async () => {
  const harness = await makeHarness({ sessionQuery: undefined })
  try {
    const result = await harness.dagRun(U())({ flow: sessionFlow('top-4'), runId: 'R4' })
    assert.equal(result.ok, true)
    assert.equal(result.status, 'succeeded')
    assert.equal(result.engineFace, 'dag')
  } finally {
    await harness.cleanup()
  }
})

// ===================== ⑤ 负·flow_run 旁路封堵（T-U20c，U-30 判据闭合）+ ⑤b flow 面外层对照 =====================

/** T-U20c：给 flow 工具注入 sessionQuery 的入口（makeHarness 只给 dag 工具传 sessionQuery；
 *  生产装配 index.js:1116-1122 本就给 createFlowTools 传 sessionQuery——此处补齐夹具）。 */
function makeFlowRunWithQuery(harness, sessionQuery) {
  const definitions = createFlowTools({
    engineResolver: { get: async () => harness.core },
    config: { storageDir: harness.storageDir },
    log: (message) => harness.logs.push(String(message)),
    ports: {},
    shared: harness.shared,
    sessionQuery,
  })
  const flowRunTool = definitions.find((definition) => definition.name === 'flow_run')
  return (agentSession) => (args) => flowRunTool.execute(args, harness.makeExec(agentSession))
}

/** T-U20c 复核 F6：递归收集 storageDir 下全部文件名（journal / sidecar / lock 等零副作用盘点用）。 */
function filesUnder(dir) {
  const names = []
  const walk = (current) => {
    for (const entry of fs.readdirSync(current, { withFileTypes: true })) {
      const full = path.join(current, entry.name)
      if (entry.isDirectory()) walk(full)
      else names.push(entry.name)
    }
  }
  walk(dir)
  return names
}

test('[5] 负·flow_run 旁路封堵（T-U20c）：外层 dag run 节点会话在跑时同会话调 flow_run → E_DAG_NESTED_ROOT + 外层账本恰 +1 条 dag_run/rejected{requestedEngineFace:"flow"}；请求 runId 无 journal；释放后外层 succeeded', async () => {
  const query = makeSessionQuery({ U: makeSnapshot({ id: 'U' }) })
  const harness = await makeHarness({ sessionQuery: query.service })
  try {
    const flowRunWithQuery = makeFlowRunWithQuery(harness, query.service)
    const { runPromise, nodeSessionId } = await startHeldOuter(harness, { runId: 'R5' })
    const journalBefore = harness.journalLines('R5').length
    // 直系节点会话身份（parent = 顶层 U；sessionQuery 只需能读 U）——与 [1] 同身份，只是被调工具换成 flow_run。
    const caller = session({ id: nodeSessionId, origin: 'subagent', parentSession: 'U' })
    const flowResult = await flowRunWithQuery(caller)({ flow: sessionFlow('flow-5'), runId: 'R5-FLOW' })
    assert.equal(flowResult.ok, false)
    assert.equal(flowResult.error.code, 'E_DAG_NESTED_ROOT')
    assert.equal(flowResult.error.runId, 'R5')
    assert.equal(flowResult.error.requestedRunId, 'R5-FLOW')
    assert.equal(flowResult.error.callerSession, nodeSessionId)
    // 留痕：外层 dag 账本恰 +1 条 dag_run/rejected，requestedEngineFace='flow'
    const rejected = harness.rejectedEntries('R5')
    assert.equal(rejected.length, 1)
    assert.equal(rejected[0].payload.reason, 'nested-root')
    assert.equal(rejected[0].payload.requestedEngineFace, 'flow')
    assert.equal(rejected[0].payload.requestedRunId, 'R5-FLOW')
    assert.equal(harness.journalLines('R5').length, journalBefore + 1)
    // 被拒调用零副作用：不建 journal
    assert.equal(harness.journalExists('R5-FLOW'), false)
    // T-U20c 复核 F6：零副作用全集——执行槽已释放（release 日志；释放后 active 回到外层 dag run 的 1 槽，
    // 被拒调用不再占槽）、storageDir 无任何 R5-FLOW 文件（journal / sidecar / lock 等）、
    // 被拒后顶层 flow_run 立即可跑（槽位未泄漏）
    assert.ok(
      harness.logs.some((line) => line.includes('release flow_run R5-FLOW')),
      `flow_run 槽位已释放（logs: ${harness.logs.filter((line) => line.includes('R5-FLOW')).join(' | ')}）`,
    )
    assert.deepEqual(
      filesUnder(harness.storageDir).filter((name) => name.includes('R5-FLOW')),
      [],
      'storageDir 下无任何 R5-FLOW 文件（journal / sidecar / lock）',
    )
    const immediate = await flowRunWithQuery(U())({ flow: sessionFlow('flow-5-ok'), runId: 'R5-OK' })
    assert.equal(immediate.status, 'succeeded', '被拒后槽位未泄漏：顶层 flow_run 立即可跑')
    // 释放后外层照常收口
    harness.executor.release('R5')
    const outer = await runPromise
    assert.equal(outer.status, 'succeeded')
  } finally {
    await harness.cleanup()
  }
})

test('[5b] 正·flow 面外层对照（M1 嵌套语义保留）：flow 面 run 的节点会话再调 flow_run → 不拦截，内层 succeeded；外层账本无 dag_run/rejected', async () => {
  const query = makeSessionQuery({ U: makeSnapshot({ id: 'U' }) })
  const harness = await makeHarness({ sessionQuery: query.service })
  try {
    const flowRunWithQuery = makeFlowRunWithQuery(harness, query.service)
    // 外层 = flow 面 run（U 顶层身份发起；节点会话挂起）
    harness.executor.hold.add('R5B')
    const outerPromise = flowRunWithQuery(U())({ flow: sessionFlow('R5B-flow'), runId: 'R5B' })
    await waitFor(() => harness.executor.spawned.some((entry) => entry.runId === 'R5B'), { label: '外层 R5B 节点开始（内核已登记 node/spawned）' })
    const nodeSessionId = harness.executor.spawned.find((entry) => entry.runId === 'R5B').sessionId
    const caller = session({ id: nodeSessionId, origin: 'subagent', parentSession: 'U' })
    const nested = await flowRunWithQuery(caller)({ flow: sessionFlow('nested-5b'), runId: 'R5B-NEST' })
    assert.equal(nested.ok, true)
    assert.equal(nested.status, 'succeeded')
    // 外层 flow 账本没有任何 dag_run/rejected；内层已建 journal 并收口
    assert.equal(harness.journalLines('R5B').filter((item) => item.event === 'dag_run/rejected').length, 0)
    assert.equal(harness.journalExists('R5B-NEST'), true)
    // 释放后外层照常收口
    harness.executor.release('R5B')
    const outer = await outerPromise
    assert.equal(outer.status, 'succeeded')
  } finally {
    await harness.cleanup()
  }
})

// ===================== ⑥ 正·挂起态外层 / ⑦ 正·已收口外层 =====================

test('[6] 正·挂起态外层：外层 dag run SUSPENDED（gate pending）→ 其节点会话身份 dag_run 放行', async () => {
  const query = makeSessionQuery({ U: makeSnapshot({ id: 'U' }) })
  const harness = await makeHarness({ sessionQuery: query.service, ports: { approvalPort: pendingMintPort() } })
  try {
    const outerPromise = harness.dagRun(U())({ flow: sessionThenGateFlow('gate-6'), runId: 'R6' })
    const outer = await outerPromise
    assert.equal(outer.status, 'suspended')
    const nodeSessionId = harness.executor.calls.find((call) => call.runId === 'R6').sessionId
    const caller = session({ id: nodeSessionId, origin: 'subagent', parentSession: 'U' })
    const nested = await harness.dagRun(caller)({ flow: sessionFlow('nested-6'), runId: 'R6-NEST' })
    assert.equal(nested.ok, true)
    assert.equal(nested.status, 'succeeded')
    assert.equal(harness.rejectedEntries('R6').length, 0)
  } finally {
    await harness.cleanup()
  }
})

test('[7] 正·已收口外层：外层终态后同身份调用放行', async () => {
  const query = makeSessionQuery({ U: makeSnapshot({ id: 'U' }) })
  const harness = await makeHarness({ sessionQuery: query.service })
  try {
    const outer = await harness.dagRun(U())({ flow: sessionFlow('done-7'), runId: 'R7' })
    assert.equal(outer.status, 'succeeded')
    const nodeSessionId = harness.executor.calls.find((call) => call.runId === 'R7').sessionId
    const caller = session({ id: nodeSessionId, origin: 'subagent', parentSession: 'U' })
    const nested = await harness.dagRun(caller)({ flow: sessionFlow('nested-7'), runId: 'R7-NEST' })
    assert.equal(nested.ok, true)
    assert.equal(nested.status, 'succeeded')
    assert.equal(harness.rejectedEntries('R7').length, 0)
  } finally {
    await harness.cleanup()
  }
})

// ===================== ⑧ 透传形状（M1 / M4 锚点；T-U20c 收尾订正） =====================

// [8]（本 harness 不给 flow 工具传 sessionQuery）：dag_run 透传两键；flow_run 无身份解析来源 → 不透传两键
// （T-U20c 尽力而为口径：解析不了不拦也不传——断言保持原样）。[8b]（makeFlowRunWithQuery 有 sessionQuery）
// 断言 flow_run 把 callerSessionId / callerLineage 传进引擎 run 选项，形状与 dag_run 一致。
test('[8] 透传形状（无 sessionQuery 的 flow 工具）：dag_run 引擎请求含 callerSessionId + 逐项相等 callerLineage；flow_run 无身份解析来源 → 请求两键均 absent（T-U20c 尽力而为口径）', async () => {
  const query = makeSessionQuery({
    S1: makeSnapshot({ id: 'S1', parentSession: 'U' }),
    U: makeSnapshot({ id: 'U' }),
  })
  const harness = await makeHarness({ sessionQuery: query.service, spyEngine: true })
  try {
    const dagResult = await harness.dagRun(G())({ flow: sessionFlow('shape-8d'), runId: 'R8-DAG' })
    assert.equal(dagResult.status, 'succeeded')
    const dagRequest = harness.engineRequests.find((item) => item.request.runId === 'R8-DAG').request
    assert.equal(dagRequest.engineFace, 'dag')
    assert.equal(dagRequest.callerSessionId, 'G')
    assert.deepEqual(dagRequest.callerLineage, ['G', 'S1', 'U'])
    // makeHarness 只给 dag 工具传 sessionQuery（生产装配 index.js:1116-1122 两面都传）——本用例的 flow_run
    // 夹具因此没有身份解析来源：尽力而为 → 不传两键、照旧执行。有 sessionQuery 的形状见 [8b]。
    const flowResult = await harness.flowRun(G())({ flow: sessionFlow('shape-8f'), runId: 'R8-FLOW' })
    assert.equal(flowResult.status, 'succeeded')
    const flowRequest = harness.engineRequests.find((item) => item.request.runId === 'R8-FLOW').request
    assert.equal(flowRequest.engineFace, undefined)
    assert.ok(!('callerSessionId' in flowRequest))
    assert.ok(!('callerLineage' in flowRequest))
  } finally {
    await harness.cleanup()
  }
})

test('[8b] 透传形状（makeFlowRunWithQuery 有 sessionQuery）：flow_run 把 callerSessionId + 逐项相等 callerLineage 传进引擎 run 选项，形状与 dag_run 一致（T-U20c）', async () => {
  const query = makeSessionQuery({
    S1: makeSnapshot({ id: 'S1', parentSession: 'U' }),
    U: makeSnapshot({ id: 'U' }),
  })
  // spy：包裹 harness.core.run 记录请求（makeHarness 的 spyEngine 只包它交给两个工厂的同一个 core，
  // makeFlowRunWithQuery 传 engineResolver {get: async () => harness.core} 同样命中该代理）。
  const harness = await makeHarness({ sessionQuery: query.service, spyEngine: true })
  try {
    const flowRunWithQuery = makeFlowRunWithQuery(harness, query.service)
    const flowResult = await flowRunWithQuery(G())({ flow: sessionFlow('shape-8b'), runId: 'R8B-FLOW' })
    assert.equal(flowResult.status, 'succeeded')
    const flowRequest = harness.engineRequests.find((item) => item.request.runId === 'R8B-FLOW').request
    // 顶层无 parentSession 时 lineage 只有调用方自身；这里 G → S1 → U 三级（G 的 parent = S1）。
    assert.equal(flowRequest.engineFace, undefined)
    assert.equal(flowRequest.callerSessionId, 'G')
    assert.deepEqual(flowRequest.callerLineage, ['G', 'S1', 'U'])
  } finally {
    await harness.cleanup()
  }
})

// ===================== ⑩ 回归：supervisor 调用方（R6） =====================

test('[10] 回归：supervisor 调用方 dag_run → E_PERM_DENIED（HB-4），不触碰 sessionQuery', async () => {
  const query = makeSessionQuery({ U: makeSnapshot({ id: 'U' }) })
  const harness = await makeHarness({ sessionQuery: query.service })
  try {
    const result = await harness.dagRun(SUP())({ flow: sessionFlow('sup-10'), runId: 'R10' })
    assert.equal(result.ok, false)
    assert.equal(result.error.code, 'E_PERM_DENIED')
    assert.equal(result.error.hb, 'HB-4')
    assert.equal(query.calls.length, 0)
    assert.equal(harness.journalExists('R10'), false)
  } finally {
    await harness.cleanup()
  }
})

// ===================== 附加：调用方无会话 id 的观测口径（Lead 口径 1） =====================

test('[+1] 调用方无会话 id（exec.agent 在但 header 无 id）→ 不拦截 + 一行观测日志', async () => {
  const harness = await makeHarness({ sessionQuery: undefined })
  try {
    const agentWithoutId = { header: { type: 'session', version: 4, createdAt: 1_000_000 } }
    const result = await harness.tools
      .get('dag_run')
      .execute({ flow: sessionFlow('no-id'), runId: 'R-NOID' }, { agent: agentWithoutId, cwd: harness.workspace, signal: new AbortController().signal })
    assert.equal(result.ok, true)
    assert.equal(result.status, 'succeeded')
    assert.ok(harness.logs.some((line) => line.includes('caller identity unavailable; single-root guard not applied')))
  } finally {
    await harness.cleanup()
  }
})
