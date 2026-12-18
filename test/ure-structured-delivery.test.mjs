/**
 * E2E-FIX-1（F-1/F-2/F-4）：dag 面「带 outputSchema 的节点被工具白名单拒掉 structured_output」与
 * 「纯文本作答不回退抽取阶梯」修复测试。
 *
 * 覆盖：
 *  - F-1 交付通道豁免（tool-allowlist.js isSchemaDeliveryCall + registry.hasOutputSchema + guard 豁免；
 *    打标由 session-executor.js 经 index.js 透传的 guardRegistry 窄 facade 完成——harness 用真实
 *    createSessionExecutor + 真实 guardRegistry，与 index.js 装配同构）。
 *  - F-2 纯文本作答回退（session-executor.js：dag 面 + outputSchema + stopReason='error' + 无结构化 +
 *    非空文本 → 以 output=文本 stopReason='completed' 交回内核抽取阶梯；flow 面 / 空文本 / 其它
 *    stopReason 逐字旧行为）。抽取与 fullSchema 校验唯一实现在 flow-core（本测试不自造解析）。
 *  - F-4 dag 面终态 run 渲染 pending 节点为「未执行」（renderRunSnapshot options 开关，仅 dag_run /
 *    dag_status 开；flow 三面缺省逐字不变）。
 *
 * 范式参考 test/ure-tool-allowlist.test.mjs（受控执行器 + fake mint + harness）。
 */

import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { mkdtemp, rm } from 'node:fs/promises'

import { createFlowTools, createDagTools, createRunSlotContext } from '../lib/tools.js'
import { createToolGuard, isSchemaDeliveryCall } from '../lib/tool-allowlist.js'
import { createSessionExecutor } from '../lib/session-executor.js'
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

async function waitFor(predicate, { timeoutMs = 5000, intervalMs = 2, label = 'waitFor' } = {}) {
  const startedAt = Date.now()
  for (;;) {
    if (predicate()) return
    if (Date.now() - startedAt > timeoutMs) throw new Error(`[ure/fix1] ${label} 超时（${timeoutMs}ms）`)
    await new Promise((resolve) => setTimeout(resolve, intervalMs))
  }
}

/**
 * fake subagents（供真实 createSessionExecutor 消费）：startActivation 造可控 activation，
 * 从 label（`flow:<runId>/<nodeId>#<attempt>`，两面同形状）解析归属；release 注入 activation.result 结局。
 */
function makeFakeSubagents() {
  const subs = {
    started: [],
    pending: new Map(),
    key(runId, nodeId) {
      return `${runId}:${nodeId}`
    },
    getProvider() {
      return undefined
    },
    async startActivation(spec) {
      subs.started.push(spec)
      const match = /^flow:([^/]+)\/([^#]+)#/.exec(String(spec?.label ?? ''))
      const runId = match?.[1] ?? 'unknown'
      const nodeId = match?.[2] ?? 'unknown'
      const childId = `fake:${runId}:${nodeId}`
      const deferred = new Deferred()
      subs.pending.set(subs.key(runId, nodeId), { deferred, spec })
      return { childId, result: deferred.promise, dispose: async () => {} }
    },
    release(runId, nodeId, outcome) {
      const entry = subs.pending.get(subs.key(runId, nodeId))
      assert.ok(entry !== undefined, `release(${runId},${nodeId})：没有挂起中的 activation`)
      entry.deferred.resolve(outcome)
    },
  }
  return subs
}

const ANSWER_SCHEMA = {
  type: 'object',
  required: ['answer'],
  properties: { answer: { type: 'string' } },
  additionalProperties: false,
}

/**
 * 带 outputSchema 的 session 节点 flow（原生形状：显式 start/end + config.prompt/outputSchema，
 * 与 examples/e2e/*.flow.json 同形状——F-1/F-2 缺陷的发现场景）。end 用 obj 表达式把 a1 输出透出，
 * 供回退成功路径断言抽取阶梯真正取到值。
 */
function schemaFlow(id, nodeId) {
  return {
    id,
    dslVersion: '0.1',
    nodes: [
      { id: 's', type: 'start', title: '开始' },
      {
        id: nodeId,
        type: 'session',
        config: {
          prompt: `do ${nodeId}`,
          outputSchema: ANSWER_SCHEMA,
        },
      },
      { id: 'e', type: 'end', title: '结束', config: { value: { obj: { answer: `@nodes.${nodeId}.output.answer` } } } },
    ],
    edges: [
      { from: 's', to: nodeId },
      { from: nodeId, to: 'e' },
    ],
  }
}

/** 无 outputSchema 的 session 节点 flow（对照组；原生形状）。 */
function plainFlow(id, nodeId) {
  return {
    id,
    dslVersion: '0.1',
    nodes: [
      { id: 's', type: 'start', title: '开始' },
      { id: nodeId, type: 'session', config: { prompt: `do ${nodeId}` } },
      { id: 'e', type: 'end', title: '结束' },
    ],
    edges: [
      { from: 's', to: nodeId },
      { from: nodeId, to: 'e' },
    ],
  }
}

/** 纯文本围栏作答（F-2 真机缺陷形状：模型不调 structured_output，只回 ```json 围栏）。 */
function fencedAnswer(jsonText) {
  return { stopReason: 'error', output: [{ type: 'text', text: '```json\n' + jsonText + '\n```' }] }
}

/** harness：真实 createSessionExecutor（经 guardRegistry 窄 facade，与 index.js 同构）+ 真实引擎 + 两面工具。 */
async function makeHarness(options = {}) {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'ure-fix1-'))
  const storageDir = path.join(workspace, '.dsh-flow')
  const logs = []
  const log = (message) => logs.push(String(message))
  const subs = options.subagents ?? makeFakeSubagents()
  const shared = createRunSlotContext({ config: { storageDir, ...(options.config ?? {}) }, log })
  // E2E-FIX-1：真实执行器 + 与 index.js 逐字相同的窄 facade 接线（F-1 打标 / F-2 面信号同源）。
  const executor = createSessionExecutor({
    subagents: subs,
    schemaDelivery: {
      markSchemaDelivery: (sessionId) => shared.guardRegistry.markSchemaDelivery(sessionId),
      engineFaceOf: (sessionId) => shared.guardRegistry.resolve(sessionId)?.engineFace ?? null,
    },
    log,
  })
  let core
  let adjudications = 0
  const engine = flowCore.createEngine({ executor, config: {} })
  core = { ...engine, verifyJournal: flowCore.verifyJournal, engineInfo: { kind: 'flow-core' } }
  const base = engine.authorizeToolCall
  core.authorizeToolCall = (runId, request) => {
    adjudications += 1
    return base(runId, request)
  }
  const engineResolver = { get: async () => core }
  const definitions = createFlowTools({
    engineResolver,
    config: { storageDir, ...(options.config ?? {}) },
    log,
    ports: options.ports ?? {},
    shared,
  })
  const tools = new Map(definitions.map((definition) => [definition.name, definition]))
  const dagDefinitions = createDagTools({
    engineResolver,
    config: { storageDir, ...(options.config ?? {}) },
    log,
    ports: options.ports ?? {},
    shared,
    toolGuardMode: 'enforced',
    toolGuardReason: null,
  })
  for (const definition of dagDefinitions) tools.set(definition.name, definition)
  const guard = createToolGuard({ registry: shared.guardRegistry, getEngine: () => core, log })
  const makeExec = (signal) => ({
    agent: { session: { id: 'ses-ure-fix1' } },
    cwd: workspace,
    signal: signal ?? new AbortController().signal,
  })
  const call = (name) => (args, extra = {}) => tools.get(name).execute(args, makeExec(extra.signal))
  return {
    workspace,
    storageDir,
    subs,
    executor,
    logs,
    core,
    tools,
    shared,
    guard,
    adjudications: () => adjudications,
    run: call('flow_run'),
    status: call('flow_status'),
    dagRun: call('dag_run'),
    dagStatus: call('dag_status'),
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

/** run 结局归一：内核失败 run 可能 resolve（failed 快照）也可能 reject（具名 FlowError）——两种都接住。 */
async function settleRun(promise) {
  try {
    const result = await promise
    return result
  } catch (error) {
    return { status: 'failed', error: { code: error?.code ?? 'E_REJECTED', message: String(error?.message ?? error) } }
  }
}

// ===================== F-1：交付通道豁免 =====================

test('[1] F-1 dag 带 schema 无 grants：structured_output 豁免放行（零内核裁决、零 tool/rejected、条目 hasOutputSchema=true）', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-FIX1-1'
    const runPromise = harness.dagRun({ flow: schemaFlow('f1', 'a1'), runId })
    await waitFor(() => harness.subs.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    // 执行器已把「节点带 outputSchema」补登进条目（F-1 打标经 index.js 同构 facade）
    const entry = harness.shared.guardRegistry.resolve(`fake:${runId}:a1`)
    assert.ok(entry !== null, 'guard registry 应有 a1 条目')
    assert.equal(entry.engineFace, 'dag')
    assert.equal(entry.hasOutputSchema, true, '条目应带 hasOutputSchema=true（执行器打标）')
    // 交付通道调用 → 豁免放行
    const verdict = harness.guard({
      name: 'structured_output',
      arguments: { value: { answer: 'x' } },
      agent: nodeSessionOf(harness, runId, 'a1'),
    })
    assert.equal(verdict, undefined, 'structured_output 交付通道必须放行')
    assert.equal(harness.adjudications(), 0, '豁免路径零内核 authorizeToolCall 调用')
    assert.equal(harness.hasEvent(runId, 'tool/rejected'), false, '豁免零账本留痕')
    // 未声明 grants = 空闭集：payload.grants / toolsAllowed 仍逐字为 []（豁免只放宽交付通道，
    // 不改变授权闭包派生）。
    const created = harness.entryOf(runId, 'run/created')
    assert.deepEqual(created.payload?.grants, [], '未声明 grants → payload.grants 必须是空数组')
    assert.deepEqual(created.payload?.toolsAllowed, [], '未声明 grants → payload.toolsAllowed 必须是空数组')
    harness.subs.release(runId, 'a1', { stopReason: 'completed', structured: { answer: 'x' } })
    const result = await settleRun(runPromise)
    assert.equal(result.status, 'succeeded')
  } finally {
    await harness.cleanup()
  }
})

test('[2] F-1 同 run 非 structured_output 工具（read_file）仍按白名单拒 + tool/rejected 留痕', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-FIX1-2'
    const runPromise = harness.dagRun({ flow: schemaFlow('f2', 'a1'), runId })
    await waitFor(() => harness.subs.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    const denial = harness.guard({
      name: 'read_file',
      arguments: { path: 'x.txt' },
      agent: nodeSessionOf(harness, runId, 'a1'),
    })
    assert.equal(typeof denial, 'string', '非交付通道工具必须照旧拒绝')
    assert.ok(denial.includes('read_file'))
    assert.ok(denial.includes('not-in-allowlist'))
    const rejected = harness.entryOf(runId, 'tool/rejected')
    assert.equal(rejected.payload.tool, 'read_file')
    assert.equal(rejected.payload.reason, 'not-in-allowlist')
    harness.subs.release(runId, 'a1', { stopReason: 'completed', structured: { answer: 'x' } })
    const result = await settleRun(runPromise)
    assert.equal(result.status, 'succeeded')
  } finally {
    await harness.cleanup()
  }
})

test('[3] F-1 无 schema 节点调 structured_output → 仍拒（fail-closed 不放宽）', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-FIX1-3'
    const runPromise = harness.dagRun({ flow: plainFlow('f3', 'a1'), runId })
    await waitFor(() => harness.subs.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    const entry = harness.shared.guardRegistry.resolve(`fake:${runId}:a1`)
    assert.ok(entry !== null)
    assert.notEqual(entry.hasOutputSchema, true, '无 schema 节点不得打标')
    const denial = harness.guard({
      name: 'structured_output',
      arguments: { value: {} },
      agent: nodeSessionOf(harness, runId, 'a1'),
    })
    assert.equal(typeof denial, 'string', '无 schema 的 structured_output 必须照旧拒绝')
    assert.ok(denial.includes('not-in-allowlist'))
    assert.equal(harness.adjudications() >= 1, true, '未豁免路径走内核裁决')
    harness.subs.release(runId, 'a1', { stopReason: 'completed', structured: { ok: true } })
    const result = await settleRun(runPromise)
    assert.equal(result.status, 'succeeded', `无 schema 节点 structured 交付应成功：${JSON.stringify(result.error ?? result.status)}`)
  } finally {
    await harness.cleanup()
  }
})

test('[4] F-1 归属不到的会话调 structured_output → passthrough（旧行为，零内核裁决）', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-FIX1-4'
    const runPromise = harness.dagRun({ flow: schemaFlow('f4', 'a1'), runId })
    await waitFor(() => harness.subs.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    assert.equal(
      harness.guard({ name: 'structured_output', arguments: {}, agent: { session: { id: 'ses-top-unrelated' } } }),
      undefined,
    )
    assert.equal(harness.guard({ name: 'structured_output', arguments: {} }), undefined)
    assert.equal(harness.adjudications(), 0, '非归属流量零内核裁决')
    harness.subs.release(runId, 'a1', { stopReason: 'completed', structured: { answer: 'x' } })
    const result = await settleRun(runPromise)
    assert.equal(result.status, 'succeeded')
  } finally {
    await harness.cleanup()
  }
})

test('[5] F-1 flow 面带 schema：guard passthrough（面隔离不变，零内核裁决）', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-FIX1-5'
    const runPromise = harness.run({ flow: schemaFlow('f5', 'a1'), runId })
    await waitFor(() => harness.subs.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    const entry = harness.shared.guardRegistry.resolve(`fake:${runId}:a1`)
    assert.ok(entry !== null, 'flow 面节点会话也进 registry')
    assert.equal(entry.engineFace, 'flow')
    assert.equal(entry.hasOutputSchema, true, 'flow 面也照常打标（登记无害；guard 不消费）')
    assert.equal(
      harness.guard({ name: 'structured_output', arguments: {}, agent: nodeSessionOf(harness, runId, 'a1') }),
      undefined,
      'flow 面条目一律 passthrough',
    )
    assert.equal(harness.adjudications(), 0, 'flow 面零内核裁决')
    assert.equal(harness.hasEvent(runId, 'tool/rejected'), false)
    harness.subs.release(runId, 'a1', { stopReason: 'completed', structured: { answer: 'x' } })
    const result = await settleRun(runPromise)
    assert.equal(result.status, 'succeeded')
  } finally {
    await harness.cleanup()
  }
})

test('[6] F-1 grants 含 structured_output → 仍放行；payload.grants/toolsAllowed 逐字 = 调用方声明值', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-FIX1-6'
    const runPromise = harness.dagRun({ flow: schemaFlow('f6', 'a1'), runId, grants: ['structured_output'] })
    await waitFor(() => harness.subs.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    const verdict = harness.guard({
      name: 'structured_output',
      arguments: { value: { answer: 'x' } },
      agent: nodeSessionOf(harness, runId, 'a1'),
    })
    assert.equal(verdict, undefined, '显式授权的 structured_output 仍放行')
    harness.subs.release(runId, 'a1', { stopReason: 'completed', structured: { answer: 'x' } })
    const result = await settleRun(runPromise)
    assert.equal(result.status, 'succeeded')
    const created = harness.entryOf(runId, 'run/created')
    assert.deepEqual(created.payload.grants, ['structured_output'])
    assert.deepEqual(created.payload.toolsAllowed, ['structured_output'])
    assert.deepEqual(result.grants, ['structured_output'])
    assert.deepEqual(result.toolsAllowed, ['structured_output'])
  } finally {
    await harness.cleanup()
  }
})

test('[0] isSchemaDeliveryCall 纯函数真值表（tool/schema 两维缺一不可）', () => {
  assert.equal(isSchemaDeliveryCall('structured_output', true), true)
  assert.equal(isSchemaDeliveryCall('structured_output', false), false)
  assert.equal(isSchemaDeliveryCall('structured_output', undefined), false)
  assert.equal(isSchemaDeliveryCall('read_file', true), false)
  assert.equal(isSchemaDeliveryCall(undefined, true), false)
  assert.equal(isSchemaDeliveryCall('', true), false)
})

// ===================== F-2：纯文本作答回退抽取阶梯 =====================

test('[7] F-2 dag 带 schema + stopReason=error + 合法围栏 JSON → 回退成功（run succeeded；node/settled 有输出；日志一行）', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-FIX1-7'
    const runPromise = harness.dagRun({ flow: schemaFlow('f7', 'a1'), runId })
    await waitFor(() => harness.subs.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    harness.subs.release(runId, 'a1', fencedAnswer('{"answer":"纯文本回退成功"}'))
    const result = await settleRun(runPromise)
    assert.equal(result.status, 'succeeded', `回退后应成功：${JSON.stringify(result.error ?? result.status)}`)
    assert.equal(result.outputs?.answer, '纯文本回退成功', `end 表达式应透出抽取后的值：${JSON.stringify(result.outputs)}`)
    // 日志一行（不写 journal）
    const fallbackLog = harness.logs.find((line) => line.startsWith('[structured-fallback] run='))
    assert.ok(fallbackLog !== undefined, `应有一行 structured-fallback 日志：${JSON.stringify(harness.logs.slice(-5))}`)
    assert.ok(fallbackLog.includes(`node=a1`))
    assert.ok(fallbackLog.includes('chars='))
    // 账本：回退成功 = 普通 node/settled{succeeded}（回退对账本不可见——与正常结构化交付无差别）
    const settled = harness.entryOf(runId, 'node/settled')
    assert.equal(settled.payload?.status, 'succeeded')
    assert.equal(harness.hasEvent(runId, 'tool/rejected'), false)
  } finally {
    await harness.cleanup()
  }
})

test('[8] F-2 dag 带 schema + error + JSON 合法但不符 schema → E_GATE_OUTPUT_SCHEMA（内核既有 schema 收口，非 E_NODE_FAILED）', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-FIX1-8'
    const runPromise = harness.dagRun({ flow: schemaFlow('f8', 'a1'), runId })
    await waitFor(() => harness.subs.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    harness.subs.release(runId, 'a1', fencedAnswer('{"answer": 42}'))
    const result = await settleRun(runPromise)
    assert.equal(result.status, 'failed', `[8] 不符 schema 的回退交付必须失败：${JSON.stringify(result.error ?? { status: result.status, outputs: result.outputs })}`)
    // 内核既有语义：围栏解析成功但 schema 校验不过 → E_GATE_OUTPUT_SCHEMA（policy=stop），
    // 不是 E_NODE_FAILED（回退确实把文本送进了抽取阶梯，卡在 schema 收口这一级）。
    assert.equal(result.error?.code, 'E_GATE_OUTPUT_SCHEMA', `校验失败错误码：${JSON.stringify(result.error)}`)
    assert.ok(JSON.stringify(result.error?.details?.violations ?? []).includes('$.answer'), 'violations 应指到 $.answer')
    const settledA1 = harness
      .journalLines(runId)
      .find((item) => item.event === 'node/settled' && item.payload?.nodeId === 'a1')
    assert.ok(settledA1 !== undefined, 'journal 缺 a1 的 node/settled')
    assert.equal(settledA1.payload?.status, 'failed')
  } finally {
    await harness.cleanup()
  }
})

test('[9] F-2 dag 带 schema + error + 非法 JSON 围栏 → E_OUTPUT_INVALID（fail-closed 不猜）', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-FIX1-9'
    const runPromise = harness.dagRun({ flow: schemaFlow('f9', 'a1'), runId })
    await waitFor(() => harness.subs.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    harness.subs.release(runId, 'a1', fencedAnswer('{bad json'))
    const result = await settleRun(runPromise)
    assert.equal(result.status, 'failed')
    assert.equal(result.error?.code, 'E_OUTPUT_INVALID', `解析失败走抽取阶梯错误码：${JSON.stringify(result.error)}`)
  } finally {
    await harness.cleanup()
  }
})

test('[10] F-2 error + 空文本 → 旧行为 E_NODE_FAILED（不回退）', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-FIX1-10'
    const runPromise = harness.dagRun({ flow: schemaFlow('f10', 'a1'), runId })
    await waitFor(() => harness.subs.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    harness.subs.release(runId, 'a1', { stopReason: 'error', output: [{ type: 'text', text: '   ' }] })
    const result = await settleRun(runPromise)
    assert.equal(result.status, 'failed')
    assert.equal(result.error?.code, 'E_NODE_FAILED', `空文本必须保持旧行为：${JSON.stringify(result.error)}`)
    assert.equal(harness.logs.some((line) => line.startsWith('[structured-fallback]')), false, '空文本零回退日志')
  } finally {
    await harness.cleanup()
  }
})

test('[11] F-2 flow 面 error + 合法围栏 JSON → 旧行为 E_NODE_FAILED（flow 逐字不变，零回退）', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-FIX1-11'
    const runPromise = harness.run({ flow: schemaFlow('f11', 'a1'), runId })
    await waitFor(() => harness.subs.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    harness.subs.release(runId, 'a1', fencedAnswer('{"answer":"flow 面不得回退"}'))
    const result = await settleRun(runPromise)
    assert.equal(result.status, 'failed')
    assert.equal(result.error?.code, 'E_NODE_FAILED', `flow 面 stopReason=error 必须照旧：${JSON.stringify(result.error)}`)
    assert.equal(harness.logs.some((line) => line.startsWith('[structured-fallback]')), false, 'flow 面零回退日志')
  } finally {
    await harness.cleanup()
  }
})

// ===================== F-4：dag 面终态 run 的 pending 节点渲染「未执行」 =====================

const TERMINAL_SNAPSHOT = {
  runId: 'R-FIX1-R',
  status: 'failed',
  flowId: 'f-render',
  engine: 'flow-core',
  nodes: [
    { id: 'done', type: 'session', status: 'succeeded' },
    { id: 'skipped', type: 'session', status: 'pending' },
  ],
  gates: [],
}

test('[12] F-4 渲染断言：dag 两面终态 → 未执行；非终态 → pending；flow_run → pending 逐字不变', async () => {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'ure-fix1-render-'))
  try {
    const logs = []
    const log = (message) => logs.push(String(message))
    const engineResolver = { get: async () => ({}) }
    const flowDefinitions = createFlowTools({ engineResolver, config: {}, log, ports: {} })
    const dagDefinitions = createDagTools({ engineResolver, config: {}, log, ports: {}, toolGuardMode: 'unavailable', toolGuardReason: 'render-only' })
    const renderOf = (definitions, name) => (value) =>
      definitions.find((definition) => definition.name === name).output.render({}, value).map((item) => item.text).join('\n')
    const dagRunRender = renderOf(dagDefinitions, 'dag_run')
    const dagStatusRender = renderOf(dagDefinitions, 'dag_status')
    const flowRunRender = renderOf(flowDefinitions, 'flow_run')

    // 终态（failed）：pending → 未执行
    assert.ok(dagRunRender(TERMINAL_SNAPSHOT).includes('- skipped [session] 未执行'), dagRunRender(TERMINAL_SNAPSHOT))
    assert.ok(dagStatusRender(TERMINAL_SNAPSHOT).includes('- skipped [session] 未执行'))
    assert.ok(dagRunRender(TERMINAL_SNAPSHOT).includes('- done [session] succeeded'))
    // 其余终态也命中
    for (const status of ['succeeded', 'completed_with_errors', 'cancelled']) {
      const snapshot = { ...TERMINAL_SNAPSHOT, status }
      assert.ok(dagRunRender(snapshot).includes('- skipped [session] 未执行'), `终态 ${status} 也应显示未执行`)
    }
    // 非终态：pending 原样
    const running = { ...TERMINAL_SNAPSHOT, status: 'running' }
    assert.ok(dagRunRender(running).includes('- skipped [session] pending'), dagRunRender(running))
    assert.ok(!dagRunRender(running).includes('未执行'))
    const suspended = { ...TERMINAL_SNAPSHOT, status: 'suspended' }
    assert.ok(dagRunRender(suspended).includes('- skipped [session] pending'))
    // flow 面逐字不变：同一终态快照仍显示 pending
    const flowText = flowRunRender(TERMINAL_SNAPSHOT)
    assert.ok(flowText.includes('- skipped [session] pending'), flowText)
    assert.ok(!flowText.includes('未执行'), 'flow 面不得出现「未执行」')
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})

// ===================== Lead 验收补丁：豁免收紧 + 子计划层 =====================

/**
 * 子计划 flow：lead 节点携带 config.subplan（declared），子计划内 writer 节点带 outputSchema
 * （T-U07b 形状，参考 examples/ure-recur-demo.flow.json）。
 */
function subplanSchemaFlow(id) {
  return {
    id,
    dslVersion: '0.1',
    nodes: [
      { id: 's', type: 'start', title: '开始' },
      {
        id: 'lead',
        type: 'session',
        title: '子计划承载',
        config: {
          prompt: 'lead',
          outputPolicy: { combine: 'own' },
          onChildFailed: 'fail',
          subplan: {
            mode: 'declared',
            nodes: [
              { id: 's2', type: 'start', title: '子计划开始' },
              { id: 'writer', type: 'session', title: '执行', config: { prompt: 'write', outputSchema: ANSWER_SCHEMA } },
              { id: 'e2', type: 'end', title: '子计划结束' },
            ],
            edges: [
              { from: 's2', to: 'writer' },
              { from: 'writer', to: 'e2' },
            ],
          },
        },
      },
      { id: 'e', type: 'end', title: '结束' },
    ],
    edges: [
      { from: 's', to: 'lead' },
      { from: 'lead', to: 'e' },
    ],
  }
}

test('[13] F-1 收紧：孙会话（血缘挂在带 schema 节点会话下）调 structured_output → 不豁免，走原裁决（tool/rejected）', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-FIX1-13'
    const runPromise = harness.dagRun({ flow: schemaFlow('f13', 'a1'), runId })
    await waitFor(() => harness.subs.pending.has(`${runId}:a1`), { label: 'a1 获得执行' })
    const nodeSessionId = `fake:${runId}:a1`
    assert.equal(harness.shared.guardRegistry.resolve(nodeSessionId)?.hasOutputSchema, true)
    // 孙会话：只有一条血缘边（child → 节点会话），条目本身不在登记表
    harness.shared.guardRegistry.rememberParent('fake:grandchild-of-a1', nodeSessionId)
    const denial = harness.guard({
      name: 'structured_output',
      arguments: { value: {} },
      agent: { session: { id: 'fake:grandchild-of-a1' } },
    })
    assert.equal(typeof denial, 'string', '孙会话不得豁免，必须被拒')
    assert.ok(denial.includes('structured_output'), `拒因应点名工具：${denial}`)
    assert.equal(harness.adjudications() >= 1, true, '走内核 authorizeToolCall 裁决')
    const rejected = harness.journalLines(runId).find((item) => item.event === 'tool/rejected')
    assert.ok(rejected !== undefined, '孙会话拒绝应有 tool/rejected 留痕')
    assert.equal(rejected.payload?.tool, 'structured_output')
    // 对照：节点会话本身仍豁免（零裁决增量）
    const before = harness.adjudications()
    assert.equal(harness.guard({ name: 'structured_output', arguments: { value: { answer: 'x' } }, agent: { session: { id: nodeSessionId } } }), undefined)
    assert.equal(harness.adjudications(), before, '节点会话本身仍豁免（零内核调用）')
    harness.subs.release(runId, 'a1', { stopReason: 'completed', structured: { answer: 'x' } })
    const result = await settleRun(runPromise)
    assert.equal(result.status, 'succeeded')
  } finally {
    await harness.cleanup()
  }
})

test('[14] F-1 子计划层：subplan 内带 outputSchema 的节点会话交付 structured_output → 同样豁免', async () => {
  const harness = await makeHarness()
  try {
    const runId = 'R-FIX1-14'
    const runPromise = harness.dagRun({ flow: subplanSchemaFlow('f14'), runId })
    // 子计划声明 = lead 承载节点自身会话 1 层 + 子图递归：先等 lead spawn 并 settle，writer 才 spawn。
    await waitFor(() => harness.subs.pending.has(`${runId}:lead`), { label: 'lead 承载节点获得执行' })
    harness.subs.release(runId, 'lead', { stopReason: 'completed', structured: { outline: ['x'] } })
    await waitFor(() => harness.subs.pending.has(`${runId}:writer`), { label: '子计划 writer 节点获得执行' })
    const childSessionId = `fake:${runId}:writer`
    // 登记与打标是两个相邻微任务（onSpawn → markSchemaDelivery）：轮询到「登记且已打标」再断言，
    // 避免恰好落在两步之间的窗口（run 终态 cleanup 只在 settle 之后，此处 run 存活）。
    let entry = null
    for (let i = 0; i < 1000 && (entry === null || entry.hasOutputSchema !== true); i += 1) {
      entry = harness.shared.guardRegistry.resolve(childSessionId)
      if (entry === null || entry.hasOutputSchema !== true) await new Promise((r) => setTimeout(r, 2))
    }
    assert.ok(entry !== null, '子计划节点会话应已登记')
    assert.equal(entry.engineFace, 'dag')
    assert.equal(entry.hasOutputSchema, true, '子计划带 schema 节点同样打标')
    // 交付通道豁免：零内核裁决、零 tool/rejected
    assert.equal(
      harness.guard({ name: 'structured_output', arguments: { value: { answer: '子计划交付' } }, agent: { session: { id: childSessionId } } }),
      undefined,
      '子计划节点会话本身的 structured_output 交付必须豁免',
    )
    assert.equal(harness.adjudications(), 0, '豁免零内核 authorizeToolCall 调用')
    assert.equal(harness.hasEvent(runId, 'tool/rejected'), false, '豁免零账本留痕')
    harness.subs.release(runId, 'writer', { stopReason: 'completed', structured: { answer: '子计划交付' } })
    const result = await settleRun(runPromise)
    assert.equal(result.status, 'succeeded', `子计划 structured 交付应成功：${JSON.stringify(result.error ?? result.status)}`)
  } finally {
    await harness.cleanup()
  }
})
