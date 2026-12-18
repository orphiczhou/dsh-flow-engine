/**
 * URE/T-U28-P（P0，P-4）：节点工具白名单·插件侧测试（任务书 §4 用例 1–18）。
 *
 * 覆盖：guard registry（R3）、宿主 guard 调用方侧/目标侧归属（R4/R5/R6）、面隔离（R11）、
 * dag_run{grants} 参数与账本冻结透出（R7/R8）、index.js 装配（R9）、SUSPENDED 保留与终态清理（R10）。
 * 范式参考 test/ure-dag-tools.test.mjs（受控执行器 + fake mint port + fake ctx 装配）。
 */

import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { mkdtemp, rm } from 'node:fs/promises'

import { createFlowTools, createDagTools, createRunSlotContext, readRunStatusQuietly } from '../lib/tools.js'
import { createGuardRegistry, createToolGuard, formatToolDenial, SESSION_TARGET_ARGS, shouldRetainGuardEntries } from '../lib/tool-allowlist.js'
import { apply } from '../index.js'
import * as flowCore from '../flow-core/index.js'

// ===================== 通用夹具（ure-dag-tools.test.mjs 同款范式） =====================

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
    if (Date.now() - startedAt > timeoutMs) throw new Error(`[ure/tu28p] ${label} 超时（${timeoutMs}ms）`)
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
      const sessionId = `fake:${runId}:${nodeId}`
      const call = { runId, nodeId, signal: scope?.signal, aborted: 0 }
      executor.calls.push(call)
      executor.active += 1
      // 关键（ure-single-root 范式）：先报会话——内核经 scope.onSpawn 落 node/spawned 并调
      // onNodeSessionSpawned 钩子（provenance registry + guard registry 都靠这条链灌入）。
      if (typeof scope?.onSpawn === 'function') await scope.onSpawn(sessionId)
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
        return { output: outcome?.output ?? { node: nodeId }, sessionId, stopReason: 'completed' }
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

/** 会话 → 门禁 → 会话：s1 spawn 且成功后挂起（用例 11/16：SUSPENDED 保留与恢复）。 */
function sessionGateSessionFlow(id) {
  return {
    id,
    dslVersion: '0.1',
    nodes: [
      { id: 's1', type: 'session', input: { prompt: 'do s1' } },
      { id: 'g', type: 'human_gate', input: { prompt: '等待批准', choices: ['approve', 'reject'] }, timeoutMs: 3_600_000 },
      { id: 's2', type: 'session', input: { prompt: 'do s2' } },
    ],
    edges: [
      { from: 's1', to: 'g' },
      { from: 'g', to: 's2' },
    ],
  }
}

function fakeMintPort({ mode = 'pending', pendingRef = 'APR-PENDING' } = {}) {
  const issued = new Map()
  const port = {
    available: () => true,
    calls: [],
    issued,
    async request(request) {
      port.calls.push(request)
      if (mode === 'timeout') return { kind: 'timeout' }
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

/**
 * 共池夹具：flow_* + dag_* + guard registry 同一 shared；`guard` 由测试自建（getEngine 指向同一 core）。
 * `adjudications`（可选）包装 authorizeToolCall 计数（用例 5/6 的 spy）。
 */
async function makeHarness(options = {}) {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'ure-tu28p-'))
  const storageDir = path.join(workspace, '.dsh-flow')
  const executor = options.executor ?? makeFakeExecutor()
  let core
  let adjudications = 0
  if (options.core !== undefined) {
    core = options.core
  } else {
    const engine = flowCore.createEngine({ executor, config: {} })
    core = { ...engine, verifyJournal: flowCore.verifyJournal, engineInfo: { kind: 'flow-core' } }
    if (options.adjudications !== undefined) {
      const base = engine.authorizeToolCall
      core.authorizeToolCall = (runId, request) => {
        adjudications += 1
        return base(runId, request)
      }
    }
  }
  const logs = []
  const log = (message) => logs.push(String(message))
  const engineResolver = { get: async () => core }
  const shared = createRunSlotContext({ config: { storageDir, ...(options.config ?? {}) }, log })
  const definitions = createFlowTools({
    engineResolver,
    config: { storageDir, ...(options.config ?? {}) },
    log,
    ports: options.ports ?? {},
    shared,
  })
  const tools = new Map(definitions.map((definition) => [definition.name, definition]))
  if (options.dagTools !== false) {
    const dagDefinitions = createDagTools({
      engineResolver,
      config: { storageDir, ...(options.config ?? {}) },
      log,
      ports: options.ports ?? {},
      shared,
      ...(options.toolGuardMode !== undefined ? { toolGuardMode: options.toolGuardMode } : {}),
      ...(options.toolGuardReason !== undefined ? { toolGuardReason: options.toolGuardReason } : {}),
    })
    for (const definition of dagDefinitions) tools.set(definition.name, definition)
  }
  const guard = createToolGuard({ registry: shared.guardRegistry, getEngine: () => core, log })
  const makeExec = (signal) => ({
    agent: { session: { id: options.execSessionId ?? 'ses-ure-tu28p' } },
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
    shared,
    guard,
    adjudications: () => adjudications,
    run: call('flow_run'),
    status: call('flow_status'),
    resume: call('flow_resume'),
    list: call('flow_list'),
    dagRun: call('dag_run'),
    dagStatus: call('dag_status'),
    dagCancel: call('dag_cancel'),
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
    hasEvent(runId, event) {
      return this.journalLines(runId).some((item) => item.event === event)
    },
    cleanup: () => rm(workspace, { recursive: true, force: true }),
  }
}

function nodeSessionOf(harness, runId, nodeId) {
  return { session: { id: `fake:${runId}:${nodeId}` } }
}

/**
 * C9：fake `engine.status` 收紧器——锁住适配层签名 `status(request)` 解构 `{ runId, storageDir }`：
 * 实参非普通对象 / runId 不符 / storageDir 不符（harness 建好后回填）→ 直接 throw（退回字符串形态即红）。
 * delegate 到真实 adapter status；override 返回值用 `result`。
 */
function strictStatusWrapper({ engine, expectedRunId, result = null }) {
  let expectedStorageDir = null
  return {
    setStorageDir(value) {
      expectedStorageDir = value
    },
    async status(request) {
      if (typeof request !== 'object' || request === null || Array.isArray(request)) {
        throw new Error(`engine.status 必须收普通对象 request（收到 ${JSON.stringify(String(request))}）`)
      }
      if (request.runId !== expectedRunId) {
        throw new Error(`engine.status runId 不符：期望 ${expectedRunId}，收到 ${JSON.stringify(String(request.runId))}`)
      }
      if (expectedStorageDir !== null && request.storageDir !== expectedStorageDir) {
        throw new Error(`engine.status storageDir 不符：期望 ${expectedStorageDir}，收到 ${JSON.stringify(String(request.storageDir))}`)
      }
      if (result !== null) return result
      return engine.status(request)
    },
  }
}

// ===================== 用例 1：数据链（R3/R7/R8：spawn 灌入 + grants 账本冻结 + 读面透出） =====================

test('[1] 活跃 dag run：节点会话登记进 guard registry；grants 冻结进账本并透出 dag_run / dag_status', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-U28P-1'
    const runPromise = harness.dagRun({ flow: sessionFlow('f1', 'a1'), runId, grants: ['ask_user_question', 'write_file'] })
    await waitFor(() => harness.executor.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    // 节点会话已登记（face='dag'）
    assert.ok(harness.shared.guardRegistry.resolve(`fake:${runId}:a1`) !== null, 'guard registry 应有 a1 条目')
    assert.equal(harness.shared.guardRegistry.resolve(`fake:${runId}:a1`).engineFace, 'dag')
    harness.executor.release(runId, 'a1', { ok: 'A' })
    const result = await runPromise
    assert.equal(result.status, 'succeeded')

    // 账本：run/created.payload 冻结授权闭包 + 派生白名单（闭包含 ask_user_question，白名单剥离它）
    const created = harness.entryOf(runId, 'run/created')
    assert.deepEqual(created.payload.grants, ['ask_user_question', 'write_file'])
    assert.deepEqual(created.payload.toolsAllowed, ['write_file'])

    // dag_run 返回体透出两键
    assert.deepEqual(result.grants, ['ask_user_question', 'write_file'])
    assert.deepEqual(result.toolsAllowed, ['write_file'])

    // dag_status 读面同源
    const statusResult = await harness.dagStatus({ runId })
    assert.deepEqual(statusResult.grants, ['ask_user_question', 'write_file'])
    assert.deepEqual(statusResult.toolsAllowed, ['write_file'])
  } finally {
    await harness.cleanup()
  }
})

// ===================== 用例 2：U-29 强制点（节点会话调用未授权工具 → 拒 + tool/rejected 留痕） =====================

test('[2] [U-29] 节点会话调用未授权 ask_user_question → 拒绝文案 + 账本 tool/rejected{callerPath:"/", sessionId}', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-U28P-2'
    const runPromise = harness.dagRun({ flow: sessionFlow('f2', 'a1'), runId, grants: ['write_file'] })
    await waitFor(() => harness.executor.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    const denial = harness.guard({
      name: 'ask_user_question',
      arguments: { questions: [] },
      agent: nodeSessionOf(harness, runId, 'a1'),
    })
    assert.equal(typeof denial, 'string', '未授权工具必须返回拒绝文案')
    assert.ok(denial.includes('ask_user_question'), '文案含工具名')
    assert.ok(denial.includes(runId), '文案含 runId')
    assert.ok(denial.includes('not-in-allowlist'), '文案含内核 reason')
    harness.executor.release(runId, 'a1', { ok: 'A' })
    const result = await runPromise
    assert.equal(result.status, 'succeeded')

    // 引擎侧留痕（拒绝记录在 run 账本：tool/rejected）
    const rejected = harness.entryOf(runId, 'tool/rejected')
    assert.equal(rejected.payload.tool, 'ask_user_question')
    assert.equal(rejected.payload.reason, 'not-in-allowlist')
    assert.equal(rejected.payload.callerPath, '/')
    assert.equal(rejected.payload.sessionId, `fake:${runId}:a1`)
  } finally {
    await harness.cleanup()
  }
})

// ===================== 用例 3：白名单内工具 → 放行、零账本 =====================

test('[3] 白名单内工具（write_file 已授权）→ guard 返回 undefined；账本无 tool/rejected', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-U28P-3'
    const runPromise = harness.dagRun({ flow: sessionFlow('f3', 'a1'), runId, grants: ['write_file'] })
    await waitFor(() => harness.executor.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    const verdict = harness.guard({
      name: 'write_file',
      arguments: { file_path: 'x.txt', content: 'x' },
      agent: nodeSessionOf(harness, runId, 'a1'),
    })
    assert.equal(verdict, undefined, '白名单内工具必须放行')
    harness.executor.release(runId, 'a1', { ok: 'A' })
    const result = await runPromise
    assert.equal(result.status, 'succeeded')
    assert.equal(harness.hasEvent(runId, 'tool/rejected'), false, '白名单内调用零拒绝留痕')
  } finally {
    await harness.cleanup()
  }
})

// ===================== 用例 4：未声明 grants → 空闭集，全部拒 =====================

test('[4] 未声明 grants → toolsAllowed=[]（fail-closed）；节点会话任意工具调用被拒', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-U28P-4'
    const runPromise = harness.dagRun({ flow: sessionFlow('f4', 'a1'), runId })
    await waitFor(() => harness.executor.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    const denial = harness.guard({ name: 'read_file', arguments: {}, agent: nodeSessionOf(harness, runId, 'a1') })
    assert.equal(typeof denial, 'string')
    assert.ok(denial.includes('not-in-allowlist'))
    harness.executor.release(runId, 'a1', { ok: 'A' })
    const result = await runPromise
    assert.equal(result.status, 'succeeded')
    assert.deepEqual(result.toolsAllowed, [], '未声明 grants = 空白名单（fail-closed）')
    assert.ok(!('grants' in result) || result.grants === undefined || Array.isArray(result.grants))
  } finally {
    await harness.cleanup()
  }
})

// ===================== 用例 5：非节点会话 → passthrough、零内核调用 =====================

test('[5] 顶层会话 / 无关 subagent / 无 agent 上下文 → guard undefined 且 authorizeToolCall 零调用', async () => {
  const harness = await makeHarness({ adjudications: true })
  try {
    const runId = 'R-U28P-5'
    const runPromise = harness.dagRun({ flow: sessionFlow('f5', 'a1'), runId, grants: ['write_file'] })
    await waitFor(() => harness.executor.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    // 顶层会话
    assert.equal(harness.guard({ name: 'read_file', arguments: {}, agent: { session: { id: 'ses-top' } } }), undefined)
    // 无关 subagent（parentSession 指向别处）
    assert.equal(
      harness.guard({
        name: 'read_file',
        arguments: {},
        agent: { session: { id: 'ses-other', header: { parentSession: 'ses-elsewhere', origin: 'subagent' } } },
      }),
      undefined,
    )
    // 无 agent 上下文
    assert.equal(harness.guard({ name: 'read_file', arguments: {} }), undefined)
    assert.equal(harness.guard({ name: 'read_file' }), undefined)
    assert.equal(harness.adjudications(), 0, '非归属流量零内核裁决调用')
    harness.executor.release(runId, 'a1', { ok: 'A' })
    const result = await runPromise
    assert.equal(result.status, 'succeeded')
    assert.equal(harness.hasEvent(runId, 'tool/rejected'), false)
  } finally {
    await harness.cleanup()
  }
})

// ===================== 用例 6：flow 面对照（面隔离 R11） =====================

test('[6] flow 面节点会话 → guard 透传（不裁决）；flow journal 无 tool/rejected；零内核裁决', async () => {
  const harness = await makeHarness({ adjudications: true })
  try {
    const runId = 'R-U28P-6'
    const runPromise = harness.run({ flow: sessionFlow('f6', 'a1'), runId })
    await waitFor(() => harness.executor.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    // 登记为 flow 面
    const entry = harness.shared.guardRegistry.resolve(`fake:${runId}:a1`)
    assert.ok(entry !== null, 'flow 面节点会话也进 guard registry')
    assert.equal(entry.engineFace, 'flow')
    const verdict = harness.guard({ name: 'ask_user_question', arguments: {}, agent: nodeSessionOf(harness, runId, 'a1') })
    assert.equal(verdict, undefined, 'flow 面条目 guard 不裁决（面隔离）')
    harness.executor.release(runId, 'a1', { ok: 'A' })
    const result = await runPromise
    assert.equal(result.status, 'succeeded')
    assert.equal(harness.adjudications(), 0, 'flow 面零 authorizeToolCall 调用')
    assert.equal(harness.hasEvent(runId, 'tool/rejected'), false)
  } finally {
    await harness.cleanup()
  }
})

// ===================== 用例 7：直接子会话（header.parentSession = 节点会话）→ 受限 =====================

test('[7] 节点会话的直接子会话调用未授权工具 → 拒（血缘上溯 lineage=[child, nodeSession]）', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-U28P-7'
    const runPromise = harness.dagRun({ flow: sessionFlow('f7', 'a1'), runId, grants: ['write_file'] })
    await waitFor(() => harness.executor.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    const denial = harness.guard({
      name: 'feishu_send',
      arguments: { paths: ['a.txt'] },
      agent: { session: { id: 'child-7', header: { parentSession: `fake:${runId}:a1`, origin: 'subagent' } } },
    })
    assert.equal(typeof denial, 'string', '直接子会话必须受限')
    assert.ok(denial.includes('feishu_send'))
    // 边记忆已建立 child → 节点会话
    assert.equal(harness.shared.guardRegistry.parentOf('child-7'), `fake:${runId}:a1`)
    harness.executor.release(runId, 'a1', { ok: 'A' })
    const result = await runPromise
    assert.equal(result.status, 'succeeded')
    assert.equal(harness.entryOf(runId, 'tool/rejected').payload.tool, 'feishu_send')
  } finally {
    await harness.cleanup()
  }
})

// ===================== 用例 8：孙会话（边记忆）→ 受限 =====================

test('[8] 孙会话经边记忆上溯（lineage=[grandchild, child, nodeSession]）→ 受限；任意会话不牵连', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-U28P-8'
    const runPromise = harness.dagRun({ flow: sessionFlow('f8', 'a1'), runId, grants: ['write_file'] })
    await waitFor(() => harness.executor.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    // 先让子会话调用一次（建立边记忆）
    const childVerdict = harness.guard({
      name: 'write_file',
      arguments: {},
      agent: { session: { id: 'child-8', header: { parentSession: `fake:${runId}:a1` } } },
    })
    assert.equal(childVerdict, undefined, '子会话白名单内工具放行')
    // 孙会话：parentSession=child（不指向节点会话），须经边记忆上溯
    const denial = harness.guard({
      name: 'session_handoff',
      arguments: {},
      agent: { session: { id: 'grandchild-8', header: { parentSession: 'child-8' } } },
    })
    assert.equal(typeof denial, 'string', '孙会话必须受限（边记忆上溯）')
    assert.ok(denial.includes('session_handoff'))
    assert.equal(harness.shared.guardRegistry.parentOf('grandchild-8'), 'child-8')
    harness.executor.release(runId, 'a1', { ok: 'A' })
    const result = await runPromise
    assert.equal(result.status, 'succeeded')
    assert.equal(harness.entryOf(runId, 'tool/rejected').payload.tool, 'session_handoff')
  } finally {
    await harness.cleanup()
  }
})

// ===================== 用例 9：拒绝表工具写进 grants 仍被剥离（闭包含、白名单剥） =====================

test('[9] grants 声明拒绝表工具（session_handoff/tree_send/flow_run/dag_run/tree_plan）→ 闭包含但白名单剥离；调用仍拒', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-U28P-9'
    const runPromise = harness.dagRun({
      flow: sessionFlow('f9', 'a1'),
      runId,
      grants: ['session_handoff', 'tree_send', 'flow_run', 'dag_run', 'tree_plan', 'write_file'],
    })
    await waitFor(() => harness.executor.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    const denial = harness.guard({ name: 'session_handoff', arguments: {}, agent: nodeSessionOf(harness, runId, 'a1') })
    assert.equal(typeof denial, 'string', '拒绝表工具即使写进 grants 也被拒')
    assert.ok(denial.includes('not-in-allowlist'))
    harness.executor.release(runId, 'a1', { ok: 'A' })
    const result = await runPromise
    assert.equal(result.status, 'succeeded')
    // 闭包原样含全部（含拒绝表名；内核归一为字典序）；派生白名单剥离
    assert.deepEqual(result.grants, ['dag_run', 'flow_run', 'session_handoff', 'tree_plan', 'tree_send', 'write_file'])
    assert.deepEqual(result.toolsAllowed, ['write_file'])
  } finally {
    await harness.cleanup()
  }
})

// ===================== 用例 10：目标侧 tree_send{target} 归属（U-46 旁路） =====================

test('[10] 非节点会话 tree_send{target: 节点会话} → 拒；账本 tool/rejected{tool:"tree_send", reason:"caller-not-in-run"}', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-U28P-10'
    const runPromise = harness.dagRun({ flow: sessionFlow('f10', 'a1'), runId, grants: ['write_file'] })
    await waitFor(() => harness.executor.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    const denial = harness.guard({
      name: 'tree_send',
      arguments: { target: `fake:${runId}:a1`, message: 'hi' },
      agent: { session: { id: 'ses-top' } },
    })
    assert.equal(typeof denial, 'string', '目标侧归属必须裁决')
    assert.ok(denial.includes('tree_send'))
    assert.ok(denial.includes('caller-not-in-run'), '调用方不在 run 内 → caller-not-in-run')
    // target 不是节点会话 → 不裁决
    assert.equal(
      harness.guard({ name: 'tree_send', arguments: { target: 'some-other-session' }, agent: { session: { id: 'ses-top' } } }),
      undefined,
    )
    harness.executor.release(runId, 'a1', { ok: 'A' })
    const result = await runPromise
    assert.equal(result.status, 'succeeded')
    const rejected = harness.entryOf(runId, 'tool/rejected')
    assert.equal(rejected.payload.tool, 'tree_send')
    assert.equal(rejected.payload.reason, 'caller-not-in-run')
  } finally {
    await harness.cleanup()
  }
})

// ===================== 用例 11：SUSPENDED 的 dag run → run-not-active、零账本（条目保留 R10） =====================

test('[11] dag run SUSPENDED（gate pending）→ 节点会话调用 → run-not-active 拒绝且零账本；guard 条目保留', async () => {
  const port = fakeMintPort({ mode: 'pending', pendingRef: 'APR-U28P-11' })
  const harness = await makeHarness({ ports: { approvalPort: port } })
  try {
    const runId = 'R-U28P-11'
    const runPromise = harness.dagRun({ flow: sessionGateSessionFlow('f11'), runId, grants: ['write_file'] })
    await waitFor(() => harness.executor.pending.has(`${runId}:s1`), { label: 's1 获得执行' })
    harness.executor.release(runId, 's1', { ok: 'A' })
    const suspended = await runPromise
    assert.equal(suspended.status, 'suspended', JSON.stringify(suspended.error ?? null))
    // R10：SUSPENDED 保留 guard 条目
    assert.ok(harness.shared.guardRegistry.resolve(`fake:${runId}:s1`) !== null, 'SUSPENDED 保留 guard 条目')
    const linesBefore = harness.journalLines(runId)
    const denial = harness.guard({ name: 'ask_user_question', arguments: {}, agent: nodeSessionOf(harness, runId, 's1') })
    assert.equal(typeof denial, 'string', '挂起态节点会话调用仍被拒（fail-closed）')
    assert.ok(denial.includes('run-not-active'), 'reason = run-not-active')
    // 零账本：run-not-active 不落 tool/rejected
    assert.deepEqual(harness.journalLines(runId), linesBefore, '挂起态拒绝零账本')
  } finally {
    await harness.cleanup()
  }
})

// ===================== 用例 12：引擎异常 / authorizeToolCall 缺失 → fail-closed =====================

test('[12a] authorizeToolCall 抛异常 → 已登记归属的调用 fail-closed 拒；未登记会话 passthrough', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-U28P-12A'
    const runPromise = harness.dagRun({ flow: sessionFlow('f12a', 'a1'), runId, grants: ['write_file'] })
    await waitFor(() => harness.executor.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    const base = harness.core.authorizeToolCall
    harness.core.authorizeToolCall = () => {
      throw new Error('boom')
    }
    try {
      const denial = harness.guard({ name: 'write_file', arguments: {}, agent: nodeSessionOf(harness, runId, 'a1') })
      assert.equal(typeof denial, 'string', '引擎裁决异常 → fail-closed 拒')
      assert.ok(denial.includes('authorization check failed'))
      // 未登记会话照常 passthrough（不因引擎异常而扩大拦截面）
      assert.equal(harness.guard({ name: 'write_file', arguments: {}, agent: { session: { id: 'ses-top' } } }), undefined)
    } finally {
      harness.core.authorizeToolCall = base
    }
    harness.executor.release(runId, 'a1', { ok: 'A' })
    const result = await runPromise
    assert.equal(result.status, 'succeeded')
  } finally {
    await harness.cleanup()
  }
})

test('[12b] 引擎缺 authorizeToolCall（旧引擎形状）→ 已登记拒、未登记 passthrough', async () => {
  const executor = makeFakeExecutor()
  const engine = flowCore.createEngine({ executor, config: {} })
  // 旧引擎形状：完整引擎副本，仅抹掉 authorizeToolCall（引擎方法依赖 `this`，须整对象展开而非挑方法摘取）。
  const staleCore = { ...engine, verifyJournal: flowCore.verifyJournal, engineInfo: { kind: 'flow-core' } }
  delete staleCore.authorizeToolCall
  const harness = await makeHarness({ core: staleCore, executor })
  try {
    const runId = 'R-U28P-12B'
    const runPromise = harness.dagRun({ flow: sessionFlow('f12b', 'a1'), runId, grants: ['write_file'] })
    await waitFor(() => harness.executor.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    const denial = harness.guard({ name: 'write_file', arguments: {}, agent: nodeSessionOf(harness, runId, 'a1') })
    assert.equal(typeof denial, 'string', '引擎无 authorizeToolCall → fail-closed 拒')
    assert.ok(denial.includes('authorization check failed'))
    assert.equal(harness.guard({ name: 'write_file', arguments: {}, agent: { session: { id: 'ses-top' } } }), undefined)
    harness.executor.release(runId, 'a1', { ok: 'A' })
    const result = await runPromise
    assert.equal(result.status, 'succeeded')
  } finally {
    await harness.cleanup()
  }
})

// ===================== 用例 13：dagToolsEnabled:false → 不注册 guard（面隔离） =====================

function makeCtx({ startActivation, tools: toolsService } = {}) {
  const tools = new Map()
  const ctx = {
    tools: toolsService ?? {
      register(definition) {
        tools.set(definition.name, definition)
        return () => tools.delete(definition.name)
      },
    },
    subagents: {
      list: () => ['spawn'],
      getProvider: (name) => (name === 'spawn' ? { name: 'spawn' } : undefined),
      startActivation: startActivation ?? (async () => ({ childId: 'c', result: Promise.resolve({ output: '{}', stopReason: 'completed' }), dispose: async () => {} })),
    },
    agents: { get: () => undefined },
    sessionQuery: { readSession: async () => ({}) },
    get: (key) => ({ jobs: { start() {} }, timer: { interval() {} } }[key]),
    effect: (fn) => fn(),
    logger: { info() {}, warn() {} },
  }
  return { ctx, tools }
}

test('[13] dagToolsEnabled:false → 宿主 tools.guard 永不被调用；仅注册 5 件套', async () => {
  const storageDir = await mkdtemp(path.join(os.tmpdir(), 'ure-tu28p-13-'))
  let guardCalls = 0
  try {
    const { ctx, tools } = makeCtx({
      tools: {
        register(definition) {
          tools.set(definition.name, definition)
          return () => tools.delete(definition.name)
        },
        guard(guardFunction) {
          guardCalls += 1
          guardFunction({ name: 'noop' })
          return () => {}
        },
      },
    })
    ctx.tools = {
      register: ctx.tools.register,
      guard: ctx.tools.guard,
    }
    apply(ctx, { storageDir, engine: 'builtin' })
    assert.equal(tools.size, 5, 'dagToolsEnabled 缺省 false → 5 件套')
    assert.equal(guardCalls, 0, '不开 dag 工具面就不注册 guard')
  } finally {
    await rm(storageDir, { recursive: true, force: true })
  }
})

// ===================== 用例 14：宿主无 tools.guard → 装载不抛 + dag_run fail-closed =====================

test('[14] 宿主无 tools.guard + dagToolsEnabled:true → 装载不抛（log 含 E_FLOW_CONFIG）；dag_run → E_FLOW_CONFIG 零副作用', async () => {
  const storageDir = await mkdtemp(path.join(os.tmpdir(), 'ure-tu28p-14-'))
  const logs = []
  try {
    const { ctx, tools } = makeCtx()
    const logger = { info: (m) => logs.push(String(m)), warn: (m) => logs.push(String(m)) }
    ctx.logger = logger
    // 宿主 tools 只有 register（无 guard）
    apply(ctx, { storageDir, engine: 'flow-core', dagToolsEnabled: true })
    assert.equal(tools.size, 9, '9 工具仍注册（装载不抛）')
    assert.ok(logs.some((line) => line.includes('E_FLOW_CONFIG') && line.includes('tools.guard')), 'log 应含 E_FLOW_CONFIG 与 tools.guard')
    assert.ok(logs.some((line) => line.includes('toolGuard=unavailable')), 'dag tools 启用行应含 toolGuard=unavailable')

    // dag_run 入口 fail-closed（引擎能力检查之前的入口检查）
    const exec = { agent: { session: { id: 'ses-14' } }, cwd: storageDir, signal: new AbortController().signal }
    const result = await tools.get('dag_run').execute({ flow: sessionFlow('f14', 'a1'), runId: 'R-U28P-14' }, exec)
    assert.equal(result.ok, false)
    assert.equal(result.error.code, 'E_FLOW_CONFIG')
    // 零副作用：journal 未建
    assert.equal(fs.existsSync(path.join(storageDir, 'runs', 'R-U28P-14.jsonl')), false, 'E_FLOW_CONFIG 零副作用（不建 journal）')
  } finally {
    await rm(storageDir, { recursive: true, force: true })
  }
})

// ===================== 用例 15 + 17：U-53 静态检查 + dag_status 渲染 =====================

test('[15] [U-53] dag_status.toolsAllowed 静态检查：无 dag_/flow_/tree_ 前缀、无控制面与默认排除具名工具', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-U28P-15'
    const runPromise = harness.dagRun({
      flow: sessionFlow('f15', 'a1'),
      runId,
      grants: ['write_file', 'read_file', 'dag_status', 'flow_status', 'tree_plan', 'ask_user_question', 'feishu_send', 'send_message', 'tree_send', 'session_handoff', 'schedule_create', 'subagent', 'workflow', 'ralph'],
    })
    await waitFor(() => harness.executor.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    harness.executor.release(runId, 'a1', { ok: 'A' })
    const result = await runPromise
    assert.equal(result.status, 'succeeded')
    const statusResult = await harness.dagStatus({ runId })
    const toolsAllowed = statusResult.toolsAllowed
    assert.ok(Array.isArray(toolsAllowed))
    for (const tool of toolsAllowed) {
      assert.ok(!/^dag_/.test(tool), `白名单不得含 dag_* 前缀：${tool}`)
      assert.ok(!/^flow_/.test(tool), `白名单不得含 flow_* 前缀：${tool}`)
      assert.ok(!/^tree_/.test(tool), `白名单不得含 tree_* 前缀：${tool}`)
      // 拒绝表内核唯一事实源（flow-core/src/tool-allowlist.js）：三前缀 + 六具名 + 六控制面。
      // subagent/workflow/ralph 不在拒绝表内（非编排/旁路工具）→ 属于合法授权对象，留在白名单是内核正确行为。
      for (const banned of ['ask_user_question', 'feishu_send', 'send_message', 'tree_send', 'session_handoff', 'schedule_create', 'decide', 'answer', 'publish', 'applySettlement', 'dag_resume', 'audit_register']) {
        assert.notEqual(tool, banned, `白名单不得含拒绝表具名工具：${tool}`)
      }
    }
    // 派生授权工具保留（派生会话同受约束）；非拒绝表工具不被误伤
    assert.ok(toolsAllowed.includes('write_file'))
    assert.ok(toolsAllowed.includes('read_file'))
    assert.ok(toolsAllowed.includes('subagent'))
  } finally {
    await harness.cleanup()
  }
})

test('[17] dag_status 渲染：toolsAllowed 行 + 空白名单 fail-closed 提示；U-29 用例渲染含拒绝语义', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-U28P-17'
    const runPromise = harness.dagRun({ flow: sessionFlow('f17', 'a1'), runId, grants: ['write_file'] })
    await waitFor(() => harness.executor.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    harness.executor.release(runId, 'a1', { ok: 'A' })
    await runPromise
    const statusResult = await harness.dagStatus({ runId })
    const rendered = harness.render('dag_status', statusResult)
    assert.ok(rendered.includes('toolsAllowed: 1 item(s)'), JSON.stringify(rendered))
    assert.equal(rendered.includes('fail-closed: node sessions may call no tools'), false)

    // 空白名单渲染
    const runId2 = 'R-U28P-17B'
    const runPromise2 = harness.dagRun({ flow: sessionFlow('f17b', 'a1'), runId: runId2 })
    await waitFor(() => harness.executor.pending.has(`${runId2}:a1`), { label: 'a1 获得执行' })
    harness.executor.release(runId2, 'a1', { ok: 'A' })
    await runPromise2
    const statusResult2 = await harness.dagStatus({ runId: runId2 })
    const rendered2 = harness.render('dag_status', statusResult2)
    assert.ok(rendered2.includes('toolsAllowed: 0 item(s) [fail-closed: node sessions may call no tools]'), JSON.stringify(rendered2))
  } finally {
    await harness.cleanup()
  }
})

// ===================== 用例 16：SUSPENDED → flow_resume{gate} 续跑，新节点会话仍受限；终态清条目 =====================

test('[16] SUSPENDED dag run 经 flow_resume{gate} 恢复：新 spawn 节点会话仍被拒；终态后 guard 条目清空', async () => {
  const port = fakeMintPort({ mode: 'pending', pendingRef: 'APR-U28P-16' })
  const harness = await makeHarness({ ports: { approvalPort: port } })
  try {
    const runId = 'R-U28P-16'
    const runPromise = harness.dagRun({ flow: sessionGateSessionFlow('f16'), runId, grants: ['write_file'] })
    await waitFor(() => harness.executor.pending.has(`${runId}:s1`), { label: 's1 获得执行' })
    harness.executor.release(runId, 's1', { ok: 'A' })
    const suspended = await runPromise
    assert.equal(suspended.status, 'suspended')

    const gateId = harness.entryOf(runId, 'gate/opened').payload.gateId
    port.mint('APR-U28P-16-APPROVE', { gateId, decision: 'approve', source: 'human' })
    const resumedPromise = harness.resume({ runId, gate: { gateId, decision: 'approve', approvalRef: 'APR-U28P-16-APPROVE' } })
    await waitFor(() => harness.executor.pending.has(`${runId}:s2`), { label: 's2 获得执行' })
    // 恢复期新节点会话（账本面 dag）→ 仍受限
    const denial = harness.guard({ name: 'ask_user_question', arguments: {}, agent: nodeSessionOf(harness, runId, 's2') })
    assert.equal(typeof denial, 'string', '恢复期新节点会话必须受限')
    assert.ok(denial.includes('not-in-allowlist'))
    harness.executor.release(runId, 's2', { ok: 'B' })
    const resumed = await resumedPromise
    assert.equal(resumed.status, 'succeeded', JSON.stringify(resumed.error ?? null))
    // 终态：guard 条目清空（s1 + s2）
    assert.equal(harness.shared.guardRegistry.resolve(`fake:${runId}:s1`), null, '终态清 s1 条目')
    assert.equal(harness.shared.guardRegistry.resolve(`fake:${runId}:s2`), null, '终态清 s2 条目')
    // 账本留痕
    assert.equal(harness.entryOf(runId, 'tool/rejected').payload.tool, 'ask_user_question')
  } finally {
    await harness.cleanup()
  }
})

// ===================== 用例 18：畸形 execution 不抛 =====================

test('[18] 畸形 execution（null / 无 name / arguments 非对象 / 非字符串 name / 目标参数非字符串）→ 不抛', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-U28P-18'
    const runPromise = harness.dagRun({ flow: sessionFlow('f18', 'a1'), runId, grants: ['write_file'] })
    await waitFor(() => harness.executor.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    // 直接调 guard 各种畸形形状
    assert.doesNotThrow(() => harness.guard(null))
    assert.doesNotThrow(() => harness.guard(undefined))
    assert.doesNotThrow(() => harness.guard({}))
    assert.doesNotThrow(() => harness.guard({ name: '' }))
    assert.doesNotThrow(() => harness.guard({ name: 123 }))
    assert.doesNotThrow(() => harness.guard({ name: 'tree_send' }))
    assert.doesNotThrow(() => harness.guard({ name: 'tree_send', arguments: null }))
    assert.doesNotThrow(() => harness.guard({ name: 'tree_send', arguments: 'not-an-object' }))
    assert.doesNotThrow(() => harness.guard({ name: 'tree_send', arguments: { target: 42 } }))
    assert.doesNotThrow(() => harness.guard({ name: 'read_file', arguments: null, agent: nodeSessionOf(harness, runId, 'a1') }))
    harness.executor.release(runId, 'a1', { ok: 'A' })
    const result = await runPromise
    assert.equal(result.status, 'succeeded')
  } finally {
    await harness.cleanup()
  }
})

// ===================== 纯函数面（formatToolDenial / SESSION_TARGET_ARGS / registry） =====================

test('formatToolDenial：含工具名/runId/reason/留痕注记；run-not-active 追加等待态说明', () => {
  const text = formatToolDenial({ tool: 'ask_user_question', runId: 'R-X', reason: 'not-in-allowlist', recorded: true })
  assert.ok(text.includes('ask_user_question'))
  assert.ok(text.includes('R-X'))
  assert.ok(text.includes('not-in-allowlist'))
  assert.ok(text.includes('recorded in the run journal'))
  assert.ok(!text.includes('suspended'))
  const unrecorded = formatToolDenial({ tool: 't', runId: 'R-Y', reason: 'run-not-active', recorded: false })
  assert.ok(unrecorded.includes('not recorded in the run journal'))
  assert.ok(unrecorded.includes('suspended or finished'))
})

test('SESSION_TARGET_ARGS：tree_send → target（插件里唯一的工具参数名表）', () => {
  assert.deepEqual({ ...SESSION_TARGET_ARGS }, { tree_send: 'target' })
})

test('createGuardRegistry：resolve/rememberParent/parentOf/cleanup + FIFO 边记忆上限', () => {
  const registry = createGuardRegistry({ maxEdges: 3 })
  registry.onSpawned({ sessionId: 'n1', runId: 'R1', nodeId: 'a', attempt: 1 }, 'dag')
  assert.deepEqual(registry.resolve('n1'), { runId: 'R1', nodeId: 'a', attempt: 1, engineFace: 'dag' })
  assert.equal(registry.resolve('missing'), null)
  registry.rememberParent('c1', 'n1')
  assert.equal(registry.parentOf('c1'), 'n1')
  registry.rememberParent('c2', 'n1')
  registry.rememberParent('c3', 'n1')
  registry.rememberParent('c4', 'n1') // FIFO：淘汰 c1
  assert.equal(registry.parentOf('c1'), null, 'FIFO 上限淘汰最旧边')
  assert.equal(registry.parentOf('c4'), 'n1')
  registry.onSpawned({ sessionId: 'n2', runId: 'R1' }, 'flow')
  assert.equal(registry.resolve('n2').engineFace, 'flow')
  registry.cleanup('R1')
  assert.equal(registry.resolve('n1'), null)
  assert.equal(registry.resolve('n2'), null)
  // 非法形状忽略
  registry.onSpawned(null, 'dag')
  registry.onSpawned({ sessionId: '', runId: '' }, 'dag')
  assert.equal(registry.size(), 0)
})

// ===================== 第二轮（Lead C1–C6 复核反馈）补充用例 =====================

test('createGuardRegistry（C4）：cleanup 传递清理子/孙会话边；自环边忽略', () => {
  const registry = createGuardRegistry()
  registry.onSpawned({ sessionId: 'node', runId: 'R-C4' }, 'dag')
  registry.rememberParent('child', 'node')
  registry.rememberParent('grandchild', 'child')
  registry.rememberParent('loop', 'loop') // 自环忽略
  assert.equal(registry.parentOf('loop'), null, '自环边不得登记')
  registry.cleanup('R-C4')
  assert.equal(registry.resolve('node'), null, '清节点条目')
  assert.equal(registry.parentOf('child'), null, '子会话边随终态传递清理')
  assert.equal(registry.parentOf('grandchild'), null, '孙会话边随终态传递清理')
  assert.equal(registry.size(), 0)
})

test('createGuardRegistry（C4）：maxEdges 缺省 4096（4096 条最旧仍在；第 4097 条淘汰队列最旧）', () => {
  const registry = createGuardRegistry()
  registry.onSpawned({ sessionId: 'n0', runId: 'R-DEF' }, 'dag')
  for (let i = 1; i <= 4096; i++) registry.rememberParent(`c${i}`, 'n0')
  // C11-a 起该断言同时是一次 LRU 触碰：c1 由队首变队尾（最鲜活），淘汰受害者变为队首 c2。
  assert.equal(registry.parentOf('c1'), 'n0', '4096 条时最旧边仍在（上限=4096；探测即 LRU 触碰）')
  registry.rememberParent('c4097', 'n0')
  assert.equal(registry.parentOf('c2'), null, '第 4097 条淘汰队列最旧（c1 已被触碰，队首为 c2）')
  assert.equal(registry.parentOf('c4097'), 'n0')
  assert.equal(registry.parentOf('c1'), 'n0', '被触碰过的边不被淘汰（LRU）')
})

// ===================== 用例 21（C5）：session.id 与 header.id 不一致的归属 =====================

test('[21]（C5）session.id ≠ header.id：header.id 命中已登记节点会话 → 拒；无关 header.id → passthrough', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-U28P-21'
    const runPromise = harness.dagRun({ flow: sessionFlow('f21', 'a1'), runId, grants: ['write_file'] })
    await waitFor(() => harness.executor.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    const nodeSession = `fake:${runId}:a1`
    // header.id 命中节点会话 → 受限（session.id 无关紧要）
    const denial = harness.guard({
      name: 'ask_user_question',
      arguments: {},
      agent: { session: { id: 'ses-mismatch', header: { id: nodeSession } } },
    })
    assert.equal(typeof denial, 'string', 'header.id 命中节点会话必须受限')
    // 内核按报给它的调用方身份（session.id='ses-mismatch'，不在 run 会话子树内）裁决为 caller-not-in-run——
    // 同样是拒绝（fail-closed）；id 不一致的调用拿不到白名单放行。
    assert.ok(denial.includes('caller-not-in-run'), `文案含内核 reason：${JSON.stringify(denial)}`)
    // 无关 header.id + 无关 session.id → passthrough
    assert.equal(
      harness.guard({
        name: 'ask_user_question',
        arguments: {},
        agent: { session: { id: 'ses-mismatch2', header: { id: 'ses-unrelated' } } },
      }),
      undefined,
      '两个候选都不命中 → 不牵连',
    )
    harness.executor.release(runId, 'a1', { ok: 'A' })
    const result = await runPromise
    assert.equal(result.status, 'succeeded')
    assert.equal(harness.entryOf(runId, 'tool/rejected').payload.tool, 'ask_user_question')
  } finally {
    await harness.cleanup()
  }
})

// ===================== 用例 10b（C6）：tree_send 目标 = 节点会话的子会话 =====================

test('[10b]（C6）tree_send 目标为节点会话的子会话（经边记忆归属）→ 拒；无关 target → passthrough', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-U28P-10B'
    const runPromise = harness.dagRun({ flow: sessionFlow('f10b', 'a1'), runId, grants: ['write_file'] })
    await waitFor(() => harness.executor.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    const nodeSession = `fake:${runId}:a1`
    // 先让子会话产生一次白名单内调用（建立边记忆 child-10b → 节点会话）
    const childVerdict = harness.guard({
      name: 'write_file',
      arguments: {},
      agent: { session: { id: 'child-10b', header: { id: 'child-10b', parentSession: nodeSession } } },
    })
    assert.equal(childVerdict, undefined, '子会话白名单内工具放行')
    // 顶层会话 tree_send 指向该子会话 → 目标侧上溯归属到 run → 拒
    const denial = harness.guard({
      name: 'tree_send',
      arguments: { target: 'child-10b' },
      agent: { session: { id: 'ses-top-10b' } },
    })
    assert.equal(typeof denial, 'string', '目标为节点会话子会话的 tree_send 必须拒')
    assert.ok(denial.includes('tree_send'))
    assert.ok(denial.includes(runId))
    // 无关 target → passthrough
    assert.equal(
      harness.guard({ name: 'tree_send', arguments: { target: 'ses-unrelated' }, agent: { session: { id: 'ses-top-10b' } } }),
      undefined,
      '无关 target 不牵连',
    )
    harness.executor.release(runId, 'a1', { ok: 'A' })
    const result = await runPromise
    assert.equal(result.status, 'succeeded')
    assert.equal(harness.entryOf(runId, 'tool/rejected').payload.tool, 'tree_send')
  } finally {
    await harness.cleanup()
  }
})

// ===================== 用例 16b（C3）：两道门禁——resume 后再 SUSPENDED 仍保留；终态清空 =====================

function sessionGateSessionGateSessionFlow(id) {
  return {
    id,
    dslVersion: '0.1',
    nodes: [
      { id: 's1', type: 'session', input: { prompt: 'do s1' } },
      { id: 'g1', type: 'human_gate', input: { prompt: '等待批准 1', choices: ['approve', 'reject'] }, timeoutMs: 3_600_000 },
      { id: 's2', type: 'session', input: { prompt: 'do s2' } },
      { id: 'g2', type: 'human_gate', input: { prompt: '等待批准 2', choices: ['approve', 'reject'] }, timeoutMs: 3_600_000 },
      { id: 's3', type: 'session', input: { prompt: 'do s3' } },
    ],
    edges: [
      { from: 's1', to: 'g1' },
      { from: 'g1', to: 's2' },
      { from: 's2', to: 'g2' },
      { from: 'g2', to: 's3' },
    ],
  }
}

test('[16b]（C3）resume 后再 SUSPENDED：guard 条目仍保留（拒 run-not-active、零账本）；二次恢复终态后清空', async () => {
  const port = fakeMintPort({ mode: 'pending', pendingRef: 'APR-U28P-16B' })
  const harness = await makeHarness({ ports: { approvalPort: port } })
  try {
    const runId = 'R-U28P-16B'
    const runPromise = harness.dagRun({ flow: sessionGateSessionGateSessionFlow('f16b'), runId, grants: ['write_file'] })
    await waitFor(() => harness.executor.pending.has(`${runId}:s1`), { label: 's1 获得执行' })
    harness.executor.release(runId, 's1', { ok: 'A' })
    const suspended1 = await runPromise
    assert.equal(suspended1.status, 'suspended')

    const gate1 = harness.journalLines(runId).find((item) => item.event === 'gate/opened').payload.gateId
    port.mint('APR-U28P-16B-G1', { gateId: gate1, decision: 'approve', source: 'human' })
    const resumed1Promise = harness.resume({ runId, gate: { gateId: gate1, decision: 'approve', approvalRef: 'APR-U28P-16B-G1' } })
    await waitFor(() => harness.executor.pending.has(`${runId}:s2`), { label: 's2 获得执行' })
    harness.executor.release(runId, 's2', { ok: 'B' })
    const suspended2 = await resumed1Promise
    assert.equal(suspended2.status, 'suspended', '第二道门禁挂起')

    // 挂起期 guard：s2 会话 → run-not-active 拒（零账本留痕）
    const linesBefore = harness.journalLines(runId)
    const denial = harness.guard({ name: 'ask_user_question', arguments: {}, agent: nodeSessionOf(harness, runId, 's2') })
    assert.equal(typeof denial, 'string', '二次挂起期仍受限')
    assert.ok(denial.includes('run-not-active'))
    assert.deepEqual(harness.journalLines(runId), linesBefore, 'run-not-active 拒绝零账本写入')
    // 条目保留：s1 + s2
    assert.ok(harness.shared.guardRegistry.resolve(`fake:${runId}:s1`) !== null, 'SUSPENDED 保留 s1 条目')
    assert.ok(harness.shared.guardRegistry.resolve(`fake:${runId}:s2`) !== null, 'SUSPENDED 保留 s2 条目')

    const gate2 = harness.journalLines(runId).filter((item) => item.event === 'gate/opened')[1].payload.gateId
    port.mint('APR-U28P-16B-G2', { gateId: gate2, decision: 'approve', source: 'human' })
    const resumed2Promise = harness.resume({ runId, gate: { gateId: gate2, decision: 'approve', approvalRef: 'APR-U28P-16B-G2' } })
    await waitFor(() => harness.executor.pending.has(`${runId}:s3`), { label: 's3 获得执行' })
    harness.executor.release(runId, 's3', { ok: 'C' })
    const final = await resumed2Promise
    assert.equal(final.status, 'succeeded', JSON.stringify(final.error ?? null))
    // 终态清空（含传递清理）
    assert.equal(harness.shared.guardRegistry.resolve(`fake:${runId}:s1`), null)
    assert.equal(harness.shared.guardRegistry.resolve(`fake:${runId}:s2`), null)
    assert.equal(harness.shared.guardRegistry.resolve(`fake:${runId}:s3`), null)
  } finally {
    await harness.cleanup()
  }
})

// ===================== 用例 19（C2）：装配态端到端（R9 enforced 主路径） =====================

test('[19]（C2）apply 装配态端到端：guard 注册 1 次且 toolGuard=enforced；经捕获 guard 拒未授权/放行授权', async () => {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'ure-tu28p-19-'))
  const storageDir = path.join(workspace, '.dsh-flow')
  const logs = []
  let capturedGuard = null
  let guardRegistrations = 0
  const tools = new Map()
  const releaseActivation = new Deferred()
  try {
    const { ctx } = makeCtx({
      startActivation: async () => ({
        childId: 'ses-19-node-a1',
        result: releaseActivation.promise.then(() => ({ output: '```json\n{"ok":true}\n```', stopReason: 'completed' })),
        dispose: async () => {},
      }),
      tools: {
        register(definition) {
          tools.set(definition.name, definition)
          return () => tools.delete(definition.name)
        },
        guard(guardFunction) {
          guardRegistrations += 1
          capturedGuard = guardFunction
          return () => {}
        },
      },
    })
    const logger = { info: (m) => logs.push(String(m)), warn: (m) => logs.push(String(m)) }
    ctx.logger = logger
    apply(ctx, { storageDir, engine: 'flow-core', dagToolsEnabled: true })
    assert.equal(tools.size, 9, '9 件套（flow_* 5 + dag_* 4）')
    assert.equal(guardRegistrations, 1, 'guard 恰注册 1 次')
    assert.ok(logs.some((line) => line.includes('toolGuard=enforced')), 'log 含 toolGuard=enforced')

    const runId = 'R-U28P-19'
    const exec = { agent: { session: { id: 'ses-19-top' } }, cwd: workspace, signal: new AbortController().signal }
    const runPromise = tools.get('dag_run').execute({ flow: sessionFlow('f19', 'a1'), runId, grants: ['write_file'] }, exec)
    const journalFile = path.join(storageDir, 'runs', `${runId}.jsonl`)
    await waitFor(() => {
      if (!fs.existsSync(journalFile)) return false
      return fs.readFileSync(journalFile, 'utf8').includes('node/spawned')
    }, { label: 'node/spawned 落账' })
    const spawned = fs
      .readFileSync(journalFile, 'utf8')
      .split('\n')
      .filter((line) => line.trim() !== '')
      .map((line) => JSON.parse(line))
      .find((item) => item.event === 'node/spawned')
    const nodeSessionId = spawned?.payload?.sessionId
    assert.equal(typeof nodeSessionId, 'string', `node/spawned 应带 sessionId：${JSON.stringify(spawned)}`)
    assert.ok(nodeSessionId.length > 0)

    // 经宿主注册的 guard 拒未授权工具 / 放行授权工具（真实内核 authorizeToolCall 裁决）
    const denial = capturedGuard({ name: 'ask_user_question', arguments: {}, agent: { session: { id: nodeSessionId } } })
    assert.equal(typeof denial, 'string', '装配态 guard 拒未授权工具')
    assert.ok(denial.includes('ask_user_question'))
    assert.ok(denial.includes(runId))
    assert.ok(denial.includes('not-in-allowlist'))
    assert.equal(
      capturedGuard({ name: 'write_file', arguments: {}, agent: { session: { id: nodeSessionId } } }),
      undefined,
      '装配态 guard 放行授权工具',
    )
    releaseActivation.resolve({ output: '```json\n{"ok":true}\n```', stopReason: 'completed' })
    const result = await runPromise
    assert.equal(result.status, 'succeeded', JSON.stringify(result.error ?? null))
    // 拒绝留痕进真实账本
    assert.equal(
      fs
        .readFileSync(journalFile, 'utf8')
        .split('\n')
        .filter((line) => line.trim() !== '')
        .map((line) => JSON.parse(line))
        .some((item) => item.event === 'tool/rejected' && item.payload?.tool === 'ask_user_question'),
      true,
      'tool/rejected 留痕',
    )
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})

// ===================== 用例 20（C1）：flow_resume sidecar 回归锁 =====================

test('[20]（C1）flow_resume sidecar：runs/<runId>.adapter.json 含 engine/engineInfo（flow 面零变化）', async () => {
  const port = fakeMintPort({ mode: 'pending', pendingRef: 'APR-U28P-20' })
  const harness = await makeHarness({ dagTools: false, ports: { approvalPort: port } })
  try {
    const runId = 'R-U28P-20'
    const runPromise = harness.run({ flow: sessionGateSessionFlow('f20'), runId })
    await waitFor(() => harness.executor.pending.has(`${runId}:s1`), { label: 's1 获得执行' })
    harness.executor.release(runId, 's1', { ok: 'A' })
    const suspended = await runPromise
    assert.equal(suspended.status, 'suspended')

    const gateId = harness.entryOf(runId, 'gate/opened').payload.gateId
    port.mint('APR-U28P-20-APPROVE', { gateId, decision: 'approve', source: 'human' })
    const resumedPromise = harness.resume({ runId, gate: { gateId, decision: 'approve', approvalRef: 'APR-U28P-20-APPROVE' } })
    await waitFor(() => harness.executor.pending.has(`${runId}:s2`), { label: 's2 获得执行' })
    harness.executor.release(runId, 's2', { ok: 'B' })
    const resumed = await resumedPromise
    assert.equal(resumed.status, 'succeeded', JSON.stringify(resumed.error ?? null))

    const sidecarFile = path.join(harness.storageDir, 'runs', `${runId}.adapter.json`)
    assert.ok(fs.existsSync(sidecarFile), 'sidecar 应存在')
    const sidecar = JSON.parse(fs.readFileSync(sidecarFile, 'utf8'))
    assert.equal(sidecar.tool, 'flow_resume')
    assert.equal(sidecar.engine, 'flow-core', 'engine 字段不得为 unknown')
    assert.equal(sidecar.engineInfo?.kind, 'flow-core')
  } finally {
    await harness.cleanup()
  }
})

// ===================== 用例 22（C7）：cleanup 闭包跨 run 止步（fail-open 逃逸修复） =====================

test('createGuardRegistry（C7）：cleanup(A) 闭包遇 B 的节点会话即止——B 条目与边全保留', () => {
  const registry = createGuardRegistry()
  registry.onSpawned({ sessionId: 'a1', runId: 'A', nodeId: 'na' }, 'dag')
  registry.onSpawned({ sessionId: 'b1', runId: 'B', nodeId: 'nb' }, 'dag')
  registry.rememberParent('b1', 'a1') // B 的节点会话借道 A 的（残留）节点会话挂在 A 上
  registry.rememberParent('c1', 'b1') // c1 = b1 的普通子会话（无条目）
  registry.cleanup('A')
  assert.equal(registry.resolve('a1'), null, 'A 的条目照常清理')
  const b1 = registry.resolve('b1')
  assert.ok(b1 !== null, 'B 的条目不得被跨 run 连带删除')
  assert.equal(b1.runId, 'B')
  assert.equal(registry.parentOf('b1'), 'a1', 'b1 → a1 边保留（指向已清条目无妨，归属判定走 b1 自身）')
  assert.equal(registry.parentOf('c1'), 'b1', 'c1 → b1 边保留')
  assert.equal(registry.resolve('c1'), null, 'c1 本就无条目')
})

test('[22]（C7）guard 级：cleanup(A) 后 b1 / c1 仍按 run B 裁决（不逃出白名单）', () => {
  const registry = createGuardRegistry()
  registry.onSpawned({ sessionId: 'a1', runId: 'A' }, 'dag')
  registry.onSpawned({ sessionId: 'b1', runId: 'B' }, 'dag')
  registry.rememberParent('b1', 'a1')
  registry.rememberParent('c1', 'b1')
  registry.cleanup('A')
  const adjudicated = []
  const guard = createToolGuard({
    registry,
    getEngine: () => ({
      authorizeToolCall(runId, request) {
        adjudicated.push({ runId, request })
        return { allowed: false, reason: 'not-in-allowlist', recorded: true }
      },
    }),
    log: () => {},
  })
  // b1 自身（条目仍在）→ 按 run B 拒
  const denialB = guard({ name: 'ask_user_question', arguments: {}, agent: { session: { id: 'b1' } } })
  assert.equal(typeof denialB, 'string', 'b1 不得因 cleanup(A) 逃逸为 passthrough')
  assert.ok(denialB.includes('B'), `文案含 runId B：${JSON.stringify(denialB)}`)
  assert.ok(denialB.includes('not-in-allowlist'))
  // c1 经血缘上溯（c1 → b1 → 条目 B）→ 按 run B 拒
  const denialC = guard({ name: 'ask_user_question', arguments: {}, agent: { session: { id: 'c1' } } })
  assert.equal(typeof denialC, 'string', 'c1 上溯同样不得逃逸')
  assert.ok(denialC.includes('B'))
  assert.deepEqual(adjudicated.map((item) => item.runId), ['B', 'B'], '两次裁决都指向 run B')
  assert.deepEqual(adjudicated[1].request.lineage, ['c1', 'b1'], 'c1 裁决带血缘链')
})

// ===================== 第四轮（Lead C8）：工具路径抛异常时的 guard 条目清理判定 =====================

test('shouldRetainGuardEntries（C8）矩阵：只有确知终态才清理（fail-closed 侧）', () => {
  // finalStatus = 四终态 → 各一 false（清理）
  for (const terminal of ['succeeded', 'failed', 'completed_with_errors', 'cancelled']) {
    assert.equal(shouldRetainGuardEntries({ finalStatus: terminal }), false, `finalStatus=${terminal} → 清理`)
  }
  // finalStatus = suspended / 乱串 → true（保留）
  assert.equal(shouldRetainGuardEntries({ finalStatus: 'suspended' }), true)
  assert.equal(shouldRetainGuardEntries({ finalStatus: 'whatever' }), true)
  // finalStatus = null 时看 ledgerStatus
  for (const terminal of ['succeeded', 'failed', 'completed_with_errors', 'cancelled']) {
    assert.equal(shouldRetainGuardEntries({ finalStatus: null, ledgerStatus: terminal }), false, `ledgerStatus=${terminal} → 清理`)
  }
  assert.equal(shouldRetainGuardEntries({ finalStatus: null, ledgerStatus: 'suspended' }), true, '账本仍挂起 → 保留')
  assert.equal(shouldRetainGuardEntries({ finalStatus: null, ledgerStatus: null }), true, '都读不到 → 保留（fail-closed）')
  assert.equal(shouldRetainGuardEntries({ finalStatus: null, ledgerStatus: 'garbage' }), true, '账本乱串 → 保留')
  assert.equal(shouldRetainGuardEntries({ finalStatus: null }), true, '缺 ledgerStatus → 保留')
})

test('createGuardRegistry（C11）：parentOf 命中即 LRU 触碰——活跃边不被后续无关边淘汰', () => {
  const registry = createGuardRegistry({ maxEdges: 3 })
  // 建边（序：c1, a1, a2）
  registry.rememberParent('c1', 'n1')
  registry.rememberParent('a1', 'p')
  registry.rememberParent('a2', 'p')
  // 触碰 c1（LRU：队序变 a1, a2, c1）
  assert.equal(registry.parentOf('c1'), 'n1', '触碰前命中')
  // 再记 a3 → 淘汰队首 a1（而非 c1）
  registry.rememberParent('a3', 'p')
  assert.equal(registry.parentOf('a1'), null, '未被触碰的 a1 被 FIFO 淘汰')
  assert.equal(registry.parentOf('c1'), 'n1', '被触碰的 c1 存活')
  assert.equal(registry.parentOf('a2'), 'p', 'a2 存活')
  assert.equal(registry.parentOf('a3'), 'p', 'a3 在册')
  // 队尾命中不重复入队：连续两次 parentOf(c1) 后 size 不变，再记 a4 → 淘汰 a2 而非 c1
  assert.equal(registry.parentOf('c1'), 'n1')
  assert.equal(registry.parentOf('c1'), 'n1')
  registry.rememberParent('a4', 'p')
  assert.equal(registry.parentOf('a2'), null, '队尾重复触碰不保 a2（淘汰队首 a2）')
  assert.equal(registry.parentOf('c1'), 'n1', 'c1 仍存活（不重复入队）')
  // 非法 id / 未记忆边行为不变
  assert.equal(registry.parentOf(''), null)
  assert.equal(registry.parentOf('nope'), null)
  assert.equal(registry.parentOf(null), null)
})

test('createGuardRegistry（C11）：同一 sessionId 重登记到新 run 后，旧 run 的 cleanup 不删新条目', () => {
  const registry = createGuardRegistry()
  const info = (runId) => ({ sessionId: 'S', runId, nodeId: 'n1', attempt: 1 })
  // S 先登记到 A，再登记到 B
  registry.onSpawned(info('A'), 'dag')
  assert.equal(registry.resolve('S').runId, 'A')
  registry.onSpawned(info('B'), 'dag')
  assert.equal(registry.resolve('S').runId, 'B', '重登记后归属新 run')
  // 边记忆不受重登记影响
  registry.rememberParent('child', 'S')
  assert.equal(registry.parentOf('child'), 'S')
  // 旧 run A 的 cleanup：不删 B 的新条目、不删边
  registry.cleanup('A')
  assert.notEqual(registry.resolve('S'), null, 'A 收口不误删 B 的条目')
  assert.equal(registry.resolve('S').runId, 'B')
  assert.equal(registry.parentOf('child'), 'S', '边不受 A 收口影响')
  // B 收口 → 条目与传递边一并清理
  registry.cleanup('B')
  assert.equal(registry.resolve('S'), null, 'B 收口后条目清理')
  assert.equal(registry.parentOf('child'), null, 'B 收口后传递边清理')
  // 同 run 重复登记保持幂等
  registry.onSpawned(info('C'), 'dag')
  registry.onSpawned(info('C'), 'dag')
  assert.equal(registry.resolve('S').runId, 'C', '同 run 重复登记幂等')
  registry.cleanup('C')
  assert.equal(registry.resolve('S'), null)
})

test('[23]（C8）resume 抛具名错误（E_RUN_LOCKED）而引擎仍报 suspended → 工具透错、条目保留、拒 run-not-active 零账本', async () => {
  const port = fakeMintPort({ mode: 'pending', pendingRef: 'APR-U28P-23' })
  const executor = makeFakeExecutor()
  const engine = flowCore.createEngine({ executor, config: {} })
  // C9：status 走收紧器（对象 request + runId + storageDir 全断言），真实 adapter 读回 suspended
  const strictStatus = strictStatusWrapper({ engine, expectedRunId: 'R-U28P-23' })
  const core = {
    ...engine,
    resume: async () => {
      const error = new Error('run locked')
      error.code = 'E_RUN_LOCKED'
      error.details = { runId: 'R-U28P-23' }
      throw error
    },
    status: strictStatus.status,
    verifyJournal: flowCore.verifyJournal,
    engineInfo: { kind: 'flow-core' },
  }
  const harness = await makeHarness({ core, executor, ports: { approvalPort: port } })
  strictStatus.setStorageDir(harness.storageDir)
  try {
    const runId = 'R-U28P-23'
    const runPromise = harness.dagRun({ flow: sessionGateSessionFlow('f23'), runId, grants: ['write_file'] })
    await waitFor(() => harness.executor.pending.has(`${runId}:s1`), { label: 's1 获得执行' })
    harness.executor.release(runId, 's1', { ok: 'A' })
    const suspended = await runPromise
    assert.equal(suspended.status, 'suspended')

    // 撞锁式 resume：engine.resume 抛 E_RUN_LOCKED → 工具原样透错
    const resumeResult = await harness.resume({ runId, gate: { gateId: 'g-23', decision: 'approve', approvalRef: 'APR-U28P-23' } })
    assert.equal(resumeResult.ok, false)
    assert.equal(resumeResult.error.code, 'E_RUN_LOCKED')

    // C8：run 实为挂起 → guard 条目保留（不误清）
    assert.ok(harness.shared.guardRegistry.resolve(`fake:${runId}:s1`) !== null, '抛错挂起 run 的条目必须保留')

    // 挂起条目调用 → run-not-active 拒、零账本
    const linesBefore = harness.journalLines(runId)
    const denial = harness.guard({ name: 'ask_user_question', arguments: {}, agent: nodeSessionOf(harness, runId, 's1') })
    assert.equal(typeof denial, 'string', '仍受限')
    assert.ok(denial.includes('run-not-active'))
    assert.deepEqual(harness.journalLines(runId), linesBefore, 'run-not-active 拒绝零账本写入')
  } finally {
    await harness.cleanup()
  }
})

test('[24]（C8）resume 抛错且引擎状态为终态（failed）→ 条目清理', async () => {
  const port = fakeMintPort({ mode: 'pending', pendingRef: 'APR-U28P-24' })
  const executor = makeFakeExecutor()
  const engine = flowCore.createEngine({ executor, config: {} })
  // C9：status 走收紧器（对象 request + runId + storageDir 全断言），固定返回终态 failed
  const strictStatus = strictStatusWrapper({ engine, expectedRunId: 'R-U28P-24', result: { status: 'failed' } })
  const core = {
    ...engine,
    resume: async () => {
      const error = new Error('resume failed')
      error.code = 'E_RUN_LOCKED'
      error.details = { runId: 'R-U28P-24' }
      throw error
    },
    status: strictStatus.status,
    verifyJournal: flowCore.verifyJournal,
    engineInfo: { kind: 'flow-core' },
  }
  const harness = await makeHarness({ core, executor, ports: { approvalPort: port } })
  strictStatus.setStorageDir(harness.storageDir)
  try {
    const runId = 'R-U28P-24'
    const runPromise = harness.dagRun({ flow: sessionGateSessionFlow('f24'), runId, grants: ['write_file'] })
    await waitFor(() => harness.executor.pending.has(`${runId}:s1`), { label: 's1 获得执行' })
    harness.executor.release(runId, 's1', { ok: 'A' })
    const suspended = await runPromise
    assert.equal(suspended.status, 'suspended')

    const resumeResult = await harness.resume({ runId, gate: { gateId: 'g-24', decision: 'approve', approvalRef: 'APR-U28P-24' } })
    assert.equal(resumeResult.ok, false)
    // 引擎状态读为终态 failed → 确知终态才清理
    assert.equal(harness.shared.guardRegistry.resolve(`fake:${runId}:s1`), null, '终态（读账本确认）→ 清理')
  } finally {
    await harness.cleanup()
  }
})

test('[25]（C8）dag_run 路径对称：engine.run 抛错且状态读为 suspended → 保留；状态读取自身抛错 → 保留 + log', async () => {
  const port = fakeMintPort({ mode: 'pending', pendingRef: 'APR-U28P-25' })

  // 场景一：run 抛错、status 仍报 suspended → 保留
  {
    const executor = makeFakeExecutor()
    const engine = flowCore.createEngine({ executor, config: {} })
    const strictStatus = strictStatusWrapper({ engine, expectedRunId: 'R-U28P-25A' })
    const core = {
      ...engine,
      run: async (request) => {
        const snapshot = await engine.run(request) // 先真实跑到挂起（spawn 钩子照灌 guard registry）
        const error = new Error('forced throw after suspension')
        error.code = 'E_RUN_ENGINE_THREW'
        error.details = { runId: request?.runId }
        throw error
      },
      status: strictStatus.status,
    }
    const harness = await makeHarness({ core, executor, ports: { approvalPort: port } })
    strictStatus.setStorageDir(harness.storageDir)
    try {
      const runId = 'R-U28P-25A'
      const runPromise = harness.dagRun({ flow: sessionGateSessionFlow('f25a'), runId, grants: ['write_file'] })
      await waitFor(() => harness.executor.pending.has(`${runId}:s1`), { label: 's1 获得执行' })
      harness.executor.release(runId, 's1', { ok: 'A' })
      const settled = await runPromise
      assert.equal(settled.ok, false, 'engine.run 抛错 → 工具透错')
      assert.equal(harness.shared.guardRegistry.resolve(`fake:${runId}:s1`) !== null, true, '状态读为 suspended → 条目保留')
    } finally {
      await harness.cleanup()
    }
  }

  // 场景二：run 抛错、status 读取自身抛错 → 保留 + log 一行（fail-closed）
  {
    const executor = makeFakeExecutor()
    const engine = flowCore.createEngine({ executor, config: {} })
    const core = {
      ...engine,
      run: async (request) => {
        await engine.run(request)
        const error = new Error('forced throw, status also unreadable')
        error.code = 'E_RUN_ENGINE_THREW'
        error.details = { runId: request?.runId }
        throw error
      },
      status: async (request) => {
        // C9：先锁签名（对象 + runId），再模拟读取失败
        if (typeof request !== 'object' || request === null || request.runId !== 'R-U28P-25B') {
          throw new Error(`engine.status 签名不符：${JSON.stringify(String(request))}`)
        }
        throw new Error('status reader failed')
      },
    }
    const harness = await makeHarness({ core, executor, ports: { approvalPort: port } })
    try {
      const runId = 'R-U28P-25B'
      const runResult = harness.dagRun({ flow: sessionGateSessionFlow('f25b'), runId, grants: ['write_file'] })
      await waitFor(() => harness.executor.pending.has(`${runId}:s1`), { label: 's1 获得执行' })
      harness.executor.release(runId, 's1', { ok: 'A' })
      const settled = await runResult
      assert.equal(settled.ok, false)
      assert.ok(harness.shared.guardRegistry.resolve(`fake:${runId}:s1`) !== null, '状态读不到 → 条目保留（fail-closed）')
      assert.ok(
        harness.logs.some((line) => line.includes('guard registry entries retained') && line.includes(runId)),
        '读不到时应有保留 log 行',
      )
    } finally {
      await harness.cleanup()
    }
  }

  // 场景三（C10）：run 抛错、status 读为终态 failed → 条目清理（堵 dag_run 路径回读 mutation 缺口）
  {
    const executor = makeFakeExecutor()
    const engine = flowCore.createEngine({ executor, config: {} })
    const strictStatus = strictStatusWrapper({ engine, expectedRunId: 'R-U28P-25C', result: { status: 'failed' } })
    let adjudicated = 0
    const core = {
      ...engine,
      run: async (request) => {
        await engine.run(request) // spawn 钩子照灌 guard registry，然后模拟抛错
        const error = new Error('run failed hard')
        error.code = 'E_RUN_ENGINE_THREW'
        error.details = { runId: request?.runId }
        throw error
      },
      status: strictStatus.status,
      authorizeToolCall: (runId, request) => {
        adjudicated += 1
        return engine.authorizeToolCall(runId, request)
      },
    }
    const harness = await makeHarness({ core, executor, ports: { approvalPort: port } })
    strictStatus.setStorageDir(harness.storageDir)
    try {
      const runId = 'R-U28P-25C'
      const runPromise = harness.dagRun({ flow: sessionGateSessionFlow('f25c'), runId, grants: ['write_file'] })
      await waitFor(() => harness.executor.pending.has(`${runId}:s1`), { label: 's1 获得执行' })
      harness.executor.release(runId, 's1', { ok: 'A' })
      const settled = await runPromise
      // ① 工具透出该错误
      assert.equal(settled.ok, false)
      assert.equal(settled.error.code, 'E_RUN_ENGINE_THREW')
      // ② 账本终态 → 条目已清
      assert.equal(harness.shared.guardRegistry.resolve(`fake:${runId}:s1`), null, '终态（读账本确认）→ 清理')
      // ③ 清理后的节点会话调用未授权工具 → guard 返回 undefined（不拦截）且 authorizeToolCall 零调用
      const linesBefore = harness.journalLines(runId)
      const decision = harness.guard({ name: 'ask_user_question', arguments: {}, agent: nodeSessionOf(harness, runId, 's1') })
      assert.equal(decision, undefined, '清理后不再拦截（guard 透传）')
      assert.equal(adjudicated, 0, 'authorizeToolCall 零调用')
      assert.deepEqual(harness.journalLines(runId), linesBefore, '零账本写入')
      // ④ 不打「entries retained」log 行
      assert.ok(
        !harness.logs.some((line) => line.includes('guard registry entries retained') && line.includes(runId)),
        '终态清理不应打保留 log 行',
      )
    } finally {
      await harness.cleanup()
    }
  }
})

// ===================== 第五轮（Lead C9）：readRunStatusQuietly 真实适配层契约 =====================

test('[26]（C9）readRunStatusQuietly 真实适配层契约：对象 request 读到终态；未知 run → unknown；旧字符串写法读不到', async () => {
  const harness = await makeHarness({})
  try {
    const runId = 'R-U28P-26'
    const runPromise = harness.dagRun({ flow: sessionFlow('f26', 'n1'), runId, grants: [] })
    await waitFor(() => harness.executor.pending.has(`${runId}:n1`), { label: 'n1 获得执行' })
    harness.executor.release(runId, 'n1', { ok: 'A' })
    const settled = await runPromise
    assert.equal(settled.status, 'succeeded', '前置：单节点 dag run 成功收口')

    const engine = harness.core // 真实 flow-core 适配层（status(request) 解构 { runId, storageDir }）

    // a. 对象 request（正确形态）→ 读到终态
    const terminal = await readRunStatusQuietly(engine, { runId, storageDir: harness.storageDir })
    assert.equal(terminal, 'succeeded', 'a. 对象 request → succeeded')

    // b. 未知 run → 'unknown'（适配层不抛、返回 unknown 快照）
    const unknown = await readRunStatusQuietly(engine, { runId: 'R-U28P-26-NOPE', storageDir: harness.storageDir })
    assert.equal(unknown, 'unknown', 'b. 未知 run → unknown')

    // c. 旧字符串写法（C9 缺陷回归锁）：runId 丢失 → 读不到终态（null 或 'unknown'，都不等于 succeeded）
    const legacy = await readRunStatusQuietly(engine, runId)
    assert.ok(
      legacy === null || legacy === 'unknown',
      `c. 旧字符串写法读不到终态（实际 ${JSON.stringify(String(legacy))}）`,
    )
    assert.notEqual(legacy, 'succeeded', 'c. 旧写法绝不能读到 succeeded（回归锁）')

    // d. 端到端闭环：a 的回读结果直接喂 C8 判定 → 终态 → 清理（false）
    assert.equal(
      shouldRetainGuardEntries({ finalStatus: null, ledgerStatus: terminal }),
      false,
      'd. 回读 succeeded → shouldRetainGuardEntries=false（清理）',
    )
    // 反向闭环：unknown（从未建成的 run 被拒后回读）→ 保留（fail-closed 侧）
    assert.equal(
      shouldRetainGuardEntries({ finalStatus: null, ledgerStatus: unknown }),
      true,
      'd. 回读 unknown → 保留（fail-closed 侧）',
    )
  } finally {
    await harness.cleanup()
  }
})
