/**
 * URE/T-U34（docs/19 §4.1 P-2）：dag_run / dag_status / dag_cancel 最小工具面（插件侧）。
 *
 * 覆盖（K 侧适配层补丁见 flow-core/test/ure-tu34-adapter-face.test.js）：
 *  ① [U-55 正] 两面并存：同一存储根下 flow_run（flow 面）+ dag_run（dag 面）各跑一次**超时门禁**流程
 *     （审批端口返回 {kind:'timeout'} + DSL onTimeout:'fail' → 两面均 FAILED E_GATE_TIMEOUT）；
 *     两份 journal 的 run/created.payload.engineFace 分别 'flow'/'dag'；dag 账本含 dag 独有事件/字段、
 *     flow 账本保持 M1 形状；gate/decided 面差异（dag 带 evidenceClass:'TIMEOUT'，flow 无 evidenceClass）；
 *     gate/expired 在两面都不存在（P0 内核未实现超时链闭合——审计判定归 T-U29/T-U13；**N/A 登记，非漏测**）；
 *     收口后 dag_status/flow_status 均可读、waiting=[]；flow_list 三态过滤；
 *  ② [U-34-P1] dag_run 正例：engineFace:'dag' 铸造冻结、tree 投影、queuedAt/queuedMs 恒带、dag 独有事件；
 *     flow_run 同 DSL → M1 形状（无 tree 键、face 'flow'、无 dag 独有事件）；
 *  ③ [U-06 正] dag_status.waiting[]（pending 端口挂起）：PRD AC-FR-U04-1 项形状（内核超集零映射透传）+ 渲染等待者行；
 *  ④ [U-48 地基] dag_cancel：未知 runId → 六键回执 not-active；活跃 dag run → requested + 级联 CANCELLED；
 *  ⑤ [D6] 面隔离：dag_status/dag_cancel 指向 flow 面 run → E_USAGE + 指引 flow_*，零副作用（journal 不变）；
 *  ⑥ [D6] 引擎能力不足（builtin 形状）→ E_FLOW_CONFIG{kind,required:'flow-core'}，不静默降级；flow_* 不受影响；
 *  ⑦ [D2] 工具面计数：createFlowTools 仍 5 件套 / createDagTools 3 件套；
 *  ⑧ [D3] 共享执行槽：dag 占槽 → flow_run 入队（同池同队列）；flow 占槽 → dag_run 入队；
 *  ⑨ [D4] config 开关：缺省 false 只注册 5 工具；dagToolsEnabled:true（engine:auto）注册 8 工具；
 *     非布尔 → E_CONFIG_INVALID；engine:'builtin' + true → 冲突 E_CONFIG_INVALID（R3）；
 *  ⑩ [D5] flow_list：不传不过滤（每条带 engineFace）+ queue:{active,queued,limit}；面过滤；corrupted 条目 face=null；
 *  ⑪ 独立装配：createDagTools 不传 shared 自建槽池照常跑（离线直调用形态）；
 *  ⑫ [D5] dag 面挂起 run（含 dag 专属 config.verify）经 flow_resume{gate} 恢复：succeeded、
 *      新 gate/decided 带 path/planId/attempt/actor 审计字段、verify/started|result 照常、读面仍 dag
 *      （依赖 K 侧适配层 resume 按账本 engineFace 还原——T-U34 复核修复）。
 *
 * 夹具：真 flow-core 引擎 + 受控 fake executor（不真起 DSH 会话）；工具面走 createFlowTools/createDagTools
 * + createRunSlotContext（D3 共池）。index.js 注册路径走 apply（fake ctx）。
 */

import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { mkdtemp, rm, writeFile, appendFile } from 'node:fs/promises'

import { createFlowTools, createDagTools, createRunSlotContext } from '../lib/tools.js'
import { apply } from '../index.js'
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
    if (Date.now() - startedAt > timeoutMs) throw new Error(`[ure/dag-tools] ${label} 超时（${timeoutMs}ms）`)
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

/** 超时门禁流（R5）：human_gate + onTimeout:'fail' → 审批端口返回 {kind:'timeout'} 时 run FAILED E_GATE_TIMEOUT。 */
function gateFailFlow(id) {
  return {
    id,
    dslVersion: '0.1',
    nodes: [
      {
        id: 'g',
        type: 'human_gate',
        input: { prompt: '是否批准？', choices: ['approve', 'reject'] },
        timeoutMs: 3_600_000,
        onTimeout: 'fail',
      },
    ],
    edges: [],
  }
}

/** 挂起门禁流（R6/U-06）：pending 端口 → SUSPENDED，dag_status 可读 waiting[]。 */
function gateThenSessionFlow(id) {
  return {
    id,
    dslVersion: '0.1',
    nodes: [
      { id: 'g', type: 'human_gate', input: { prompt: '等待批准', choices: ['approve', 'reject'] }, timeoutMs: 3_600_000 },
      { id: 's1', type: 'session', input: { prompt: 'do s1' } },
    ],
    edges: [{ from: 'g', to: 's1' }],
  }
}

/** fakeMintPort（m1-gate.test.mjs 同款 mint 形状）：request 恒 pending；mint 过的 ref 才有效；timeout 形态 = request 返回 {kind:'timeout'}。 */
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
 * flow_* + dag_* 共池工具面夹具（D3）：同一 createRunSlotContext 传给两个工厂。
 * dagTools 缺省 true 便于正例；`dagTools:false` 只装配 flow 面。
 */
async function makeHarness(options = {}) {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'ure-dag-tools-'))
  const storageDir = path.join(workspace, '.dsh-flow')
  const executor = options.executor ?? makeFakeExecutor()
  let core
  if (options.core !== undefined) {
    core = options.core
  } else {
    const engine = flowCore.createEngine({ executor, config: {} })
    core = { ...engine, verifyJournal: flowCore.verifyJournal, engineInfo: { kind: 'flow-core' } }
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
    })
    for (const definition of dagDefinitions) tools.set(definition.name, definition)
  }
  const makeExec = (signal) => ({
    agent: { session: { id: 'ses-ure-dag-tools' } },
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
    journalCount(runId) {
      return this.journalLines(runId).length
    },
    entryOf(runId, event) {
      const entry = this.journalLines(runId).find((item) => item.event === event)
      assert.ok(entry !== undefined, `journal 缺 ${event}`)
      return entry
    },
    hasEvent(runId, event) {
      return this.journalLines(runId).some((item) => item.event === event)
    },
    hasSlotLog(kind, tool, runId) {
      return logs.some((message) => message.includes(`flow slots: ${kind}`) && message.includes(`${tool} ${runId}`))
    },
    cleanup: () => rm(workspace, { recursive: true, force: true }),
  }
}

// ===================== ⑦ 工具面计数（D2：createFlowTools 返回值不变） =====================

test('[D2] createFlowTools 仍返回 5 件套；createDagTools 返回 dag 三件套', async () => {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'ure-dag-tools-'))
  try {
    const engineResolver = { get: async () => null }
    const flowDefinitions = createFlowTools({ engineResolver, config: { storageDir: path.join(workspace, '.dsh-flow') }, log: () => {} })
    assert.equal(flowDefinitions.length, 5)
    assert.deepEqual(
      flowDefinitions.map((definition) => definition.name).sort(),
      ['flow_list', 'flow_resume', 'flow_run', 'flow_send', 'flow_status'],
    )
    const dagDefinitions = createDagTools({ engineResolver, config: { storageDir: path.join(workspace, '.dsh-flow') }, log: () =>{} })
    assert.equal(dagDefinitions.length, 4)
    assert.deepEqual(dagDefinitions.map((definition) => definition.name), ['dag_run', 'dag_status', 'dag_cancel', 'dag_subplan_run'])
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})

// ===================== ② dag_run 正例 + flow_run 对照（P1） =====================

test('[U-34-P1] dag_run：engineFace 铸造冻结 + tree 投影 + queuedAt/queuedMs 键恒在（未排队值为 null/0）+ dag 独有事件；flow_run 同 DSL → M1 形状', async () => {
  const harness = await makeHarness()
  try {
    const dagRunPromise = harness.dagRun({ flow: sessionFlow('p1-dag', 'a1'), runId: 'R-P1-DAG' })
    await waitFor(() => harness.executor.pending.has('R-P1-DAG:a1'), { label: 'dag 节点开始执行' })
    harness.executor.release('R-P1-DAG', 'a1', { ok: 'A' })
    const dagResult = await dagRunPromise

    assert.equal(dagResult.status, 'succeeded', JSON.stringify(dagResult.error))
    assert.equal(dagResult.engineFace, 'dag', 'dag_run 返回体固定回显 engineFace')
    // U-R20 排队观测口径（T-U34 复核修正）：键恒在、**未排队时值为 null/0**（不是"恒有值"）。
    assert.equal('queuedAt' in dagResult, true, '返回体恒有 queuedAt 键（U-R20）')
    assert.equal('queuedMs' in dagResult, true, '返回体恒有 queuedMs 键（U-R20）')
    assert.equal(dagResult.queuedAt, null, '未排队 run 的 queuedAt 值为 null（键在、值为 null）')
    assert.equal(dagResult.queuedMs, 0, '未排队 run 的 queuedMs 值为 0')
    assert.ok(dagResult.tree !== undefined, 'dag 面 run 结果带 tree（PRD docs/17:22；K 侧 toRunSnapshot 条件投影）')
    assert.equal(dagResult.tree.path, '/')
    assert.ok(Array.isArray(dagResult.tree.children))

    const created = harness.entryOf('R-P1-DAG', 'run/created')
    assert.equal(created.payload.engineFace, 'dag', '入口工具铸造、取锁前冻结（AI-9）')
    // dag 独有字段（实测：path/grants/toolsAllowed/queuedAt 两面都有〔T-U06/T-U28〕；writerFingerprint/depthBudget/
    // planId/attempt/actor/deadline 仅 dag 面——T-U09/T-U31 审计字段注入只对 dag 面生效）
    for (const key of ['writerFingerprint', 'depthBudget', 'planId', 'attempt', 'actor', 'deadline']) {
      assert.equal(key in created.payload, true, `dag 面 run/created.payload 应含 ${key}`)
    }
    assert.equal(harness.hasEvent('R-P1-DAG', 'verify/started'), true, 'dag 面 session 节点缺省 verify=self-report → verify/started')
    assert.equal(harness.hasEvent('R-P1-DAG', 'verify/result'), true)
    assert.equal(harness.hasEvent('R-P1-DAG', 'path/ended'), true, 'dag 面审计事件 path/ended')
    assert.equal(harness.hasEvent('R-P1-DAG', 'dag_run/rejected'), false)

    // flow 面对照：同一 DSL 经 flow_run → M1 形状
    const flowRunPromise = harness.run({ flow: sessionFlow('p1-flow', 'a1'), runId: 'R-P1-FLOW' })
    await waitFor(() => harness.executor.pending.has('R-P1-FLOW:a1'), { label: 'flow 节点开始执行' })
    harness.executor.release('R-P1-FLOW', 'a1', { ok: 'A' })
    const flowResult = await flowRunPromise

    assert.equal(flowResult.status, 'succeeded')
    assert.equal('tree' in flowResult, false, 'flow 面快照不得出现 tree 键（Lead 裁定 A 边界①）')
    assert.equal('engineFace' in flowResult, false, 'flow_run 返回体保持 M1 形状（不加 engineFace 键）')
    const flowCreated = harness.entryOf('R-P1-FLOW', 'run/created')
    assert.equal(flowCreated.payload.engineFace, 'flow', '内核恒冻结面值')
    for (const dagOnly of ['verify/started', 'verify/result', 'path/ended', 'dag_run/rejected']) {
      assert.equal(harness.hasEvent('R-P1-FLOW', dagOnly), false, `flow 面账本不得出现 dag 独有事件 ${dagOnly}`)
    }
    for (const key of ['writerFingerprint', 'depthBudget', 'planId', 'attempt', 'actor', 'deadline']) {
      assert.equal(key in flowCreated.payload, false, `flow 面 run/created.payload 不得含 dag 独有字段 ${key}`)
    }
  } finally {
    await harness.cleanup()
  }
})

// ===================== ⑩ flow_list：engineFace 过滤 + queue 读面（D5） =====================

test('[D5] flow_list：不传不过滤（每条带 engineFace + queue 计数）；dag/flow 过滤；corrupted 条目 face=null', async () => {
  const harness = await makeHarness({ dagTools: true })
  try {
    // 先造两面各一条 run
    for (const [tool, runId] of [['dagRun', 'R-L-DAG'], ['run', 'R-L-FLOW']]) {
      const promise = harness[tool]({ flow: sessionFlow('l', 'a1'), runId })
      await waitFor(() => harness.executor.pending.has(`${runId}:a1`), { label: `${runId} 开始执行` })
      harness.executor.release(runId, 'a1', { ok: 'A' })
      const result = await promise
      assert.equal(result.status, 'succeeded')
    }
    // 一条损坏 journal（list 读面 corrupted 降级条目）
    await writeFile(path.join(harness.storageDir, 'runs', 'R-L-BAD.jsonl'), 'not json at all\n', 'utf8')

    const all = await harness.list({})
    assert.equal(all.runs.length, 3)
    assert.ok(all.queue && typeof all.queue === 'object', '返回体带 queue 计数（排队观测读面）')
    assert.equal(all.queue.limit, 5, '缺省 maxConcurrentRuns=5')
    assert.equal(all.queue.active, 0)
    assert.equal(all.queue.queued, 0)
    const faces = all.runs.map((item) => item.engineFace)
    assert.ok(faces.includes('dag') && faces.includes('flow'), '不传 = 不过滤（M1 行为不变，两条都在）')
    const corrupted = all.runs.find((item) => item.status === 'corrupted')
    assert.ok(corrupted !== undefined, '损坏 journal → corrupted 条目')
    assert.equal(corrupted.engineFace, null, 'corrupted 条目读不出 run/created → engineFace=null（R4，不猜测）')

    const dagOnly = await harness.list({ engineFace: 'dag' })
    assert.equal(dagOnly.runs.length, 1)
    assert.equal(dagOnly.runs[0].runId, 'R-L-DAG')
    assert.equal(dagOnly.runs[0].engineFace, 'dag')

    const flowOnly = await harness.list({ engineFace: 'flow' })
    assert.equal(flowOnly.runs.length, 1)
    assert.equal(flowOnly.runs[0].runId, 'R-L-FLOW')
    assert.equal(flowOnly.runs[0].engineFace, 'flow')

    // 渲染：face= 与 queue 行
    const rendered = harness.render('flow_list', all)
    assert.ok(rendered.includes('face=dag'), '渲染行含 face=dag')
    assert.ok(rendered.includes('face=flow'), '渲染行含 face=flow')
    assert.ok(rendered.includes('queue:'), '渲染首行含 queue 计数')
  } finally {
    await harness.cleanup()
  }
})

// ===================== ③ [U-06] dag_status.waiting[]（R6） =====================

test('[U-06 正] 门禁挂起 → dag_status.waiting[]：PRD AC-FR-U04-1 项形状（零映射透传）+ 渲染等待者行', async () => {
  const harness = await makeHarness({ ports: { approvalPort: fakeMintPort({ mode: 'pending' }) } })
  try {
    const runPromise = harness.dagRun({ flow: gateThenSessionFlow('p5-gate'), runId: 'R-P5-DAG' })
    const result = await runPromise
    assert.equal(result.status, 'suspended', 'pending 端口 → SUSPENDED 非终态')
    assert.equal(result.engineFace, 'dag')

    const statusResult = await harness.dagStatus({ runId: 'R-P5-DAG' })
    assert.equal(statusResult.engineFace, 'dag')
    assert.ok(Array.isArray(statusResult.waiting), 'dag_status 返回 waiting[]')
    assert.equal(statusResult.waiting.length, 1, '挂起门禁 → 恰 1 个等待者')
    const item = statusResult.waiting[0]
    // PRD AC-FR-U04-1（docs/17:79）：{path, kind, sinceMs, waitingOn, protected}——内核超集（gateId/nodeId/attempt）
    // 信息性保留、sinceMs 可为 null（R7：零映射，不自造）
    assert.equal(item.path, '/')
    assert.equal(item.kind, 'gate', 'P0 只有 gate 等待者（child 待 T-U07，登记非漏测）')
    assert.ok('sinceMs' in item)
    assert.equal(typeof item.waitingOn, 'string')
    assert.equal(item.protected, true)
    assert.equal(typeof item.gateId, 'string')
    assert.equal(item.nodeId, 'g')
    assert.equal(item.gateId, item.waitingOn, 'gate 等待者的 waitingOn = gateId')

    const rendered = harness.render('dag_status', statusResult)
    assert.ok(rendered.includes('waiting: 1 item(s)'), '渲染含等待者计数行')
    assert.ok(rendered.includes('- waiting: path=/ kind=gate'), '渲染含等待者行')
  } finally {
    await harness.cleanup()
  }
})

// ===================== ④ [U-48 地基] dag_cancel =====================

test('[D9] dag_cancel：未知 runId → 六键 not-active 回执；活跃 dag run → requested + 级联 CANCELLED + dag_status 可读', async () => {
  const harness = await makeHarness()
  try {
    // 未知 runId：零副作用（不落 journal）
    const miss = await harness.dagCancel({ runId: 'R-NOPE', reason: 'gone' })
    assert.equal(miss.runId, 'R-NOPE')
    assert.equal(miss.status, 'not-active')
    assert.equal(miss.requested, false)
    assert.equal(miss.mode, 'run')
    assert.equal(miss.path, '/')
    assert.equal(miss.reason, null, '内核口径（src/cancel.js:285）：未命中 not-active → reason=null（不透传调用方 reason）')
    assert.equal(miss.engineFace, 'dag')
    assert.equal(fs.existsSync(path.join(harness.storageDir, 'runs', 'R-NOPE.jsonl')), false, 'not-active 零账本')
    const missRendered = harness.render('dag_cancel', miss)
    assert.ok(missRendered.includes('not-active'), '渲染回执 status')

    // 活跃 dag run：取消 → requested；级联后 run 收口 CANCELLED
    const runPromise = harness.dagRun({ flow: sessionFlow('p4-dag', 'a1'), runId: 'R-P4-DAG' })
    await waitFor(() => harness.executor.pending.has('R-P4-DAG:a1'), { label: 'dag 节点开始执行' })
    const receipt = await harness.dagCancel({ runId: 'R-P4-DAG', reason: '测试取消' })
    assert.equal(receipt.status, 'requested')
    assert.equal(receipt.requested, true)
    assert.equal(receipt.mode, 'run')
    assert.equal(receipt.reason, '测试取消')
    const runResult = await runPromise
    assert.equal(runResult.status, 'cancelled', '级联取消 → URE 取消终态（小写）')

    const statusResult = await harness.dagStatus({ runId: 'R-P4-DAG' })
    assert.equal(statusResult.status, 'cancelled')
    assert.deepEqual(statusResult.waiting, [], '终态 run 的 waiting 恒 []')
  } finally {
    await harness.cleanup()
  }
})

// ===================== ⑤ [D6] 面隔离 =====================

test('[D6] 面隔离：dag_status / dag_cancel 指向 flow 面 run → E_USAGE + 指引 flow_*，零副作用', async () => {
  const harness = await makeHarness()
  try {
    // 造一条 flow 面 run
    const runPromise = harness.run({ flow: sessionFlow('p6-flow', 'a1'), runId: 'R-P6-FLOW' })
    await waitFor(() => harness.executor.pending.has('R-P6-FLOW:a1'), { label: 'flow 节点开始执行' })
    harness.executor.release('R-P6-FLOW', 'a1', { ok: 'A' })
    const result = await runPromise
    assert.equal(result.status, 'succeeded')
    const linesBefore = harness.journalCount('R-P6-FLOW')

    const statusError = await harness.dagStatus({ runId: 'R-P6-FLOW' })
    assert.equal(statusError.ok, false)
    assert.equal(statusError.error.code, 'E_USAGE')
    assert.ok(statusError.error.message.includes('flow_status'), '错误指引改用 flow_status')
    assert.equal(harness.journalCount('R-P6-FLOW'), linesBefore, 'dag_status 拒绝零副作用（journal 不变）')

    const cancelError = await harness.dagCancel({ runId: 'R-P6-FLOW' })
    assert.equal(cancelError.ok, false)
    assert.equal(cancelError.error.code, 'E_USAGE')
    assert.ok(cancelError.error.message.includes('flow_run'), '错误指引 flow 侧取消（flow_run abort）')
    assert.equal(harness.journalCount('R-P6-FLOW'), linesBefore, 'dag_cancel 拒绝零副作用（不调 cancelRun）')

    // 对照：dag 面自身 run 不被拦
    const dagRunPromise = harness.dagRun({ flow: sessionFlow('p6-dag', 'a1'), runId: 'R-P6-DAG' })
    await waitFor(() => harness.executor.pending.has('R-P6-DAG:a1'), { label: 'dag 节点开始执行' })
    harness.executor.release('R-P6-DAG', 'a1', { ok: 'A' })
    const dagStatusOk = await harness.dagStatus({ runId: 'R-P6-DAG' })
    assert.equal(dagStatusOk.ok !== false, true)
    assert.equal(dagStatusOk.engineFace, 'dag')
    await dagRunPromise
  } finally {
    await harness.cleanup()
  }
})

// ===================== ⑥ [D6] 引擎能力不足 → E_FLOW_CONFIG，不静默降级 =====================

test('[D6/R3] builtin 形状引擎 → dag_* 三件套 E_FLOW_CONFIG{kind,required}；flow_run 不受影响（不静默降级）', async () => {
  const fakeBuiltin = {
    kind: 'builtin',
    engineInfo: { kind: 'builtin' },
    async run(request) {
      return { runId: request.runId, flowId: 'f', status: 'succeeded', nodes: [], outputs: {}, engine: 'builtin' }
    },
    async status() {
      return { runId: 'x', status: 'failed', nodes: [], outputs: {}, engine: 'builtin' }
    },
    async list() {
      return { runs: [], total: 0 }
    },
  }
  const harness = await makeHarness({ core: fakeBuiltin })
  try {
    for (const [tool, args] of [
      ['dagRun', { flow: sessionFlow('p7', 'a1'), runId: 'R-P7-DAG' }],
      ['dagStatus', { runId: 'R-P7-DAG' }],
      ['dagCancel', { runId: 'R-P7-DAG' }],
    ]) {
      const rejected = await harness[tool](args)
      assert.equal(rejected.ok, false, `${tool} 应拒绝`)
      assert.equal(rejected.error.code, 'E_FLOW_CONFIG')
      // 插件 errorResult 惯例：details 展平进 error 对象（error.kind / error.required）
      assert.equal(rejected.error.kind, 'builtin')
      assert.equal(rejected.error.required, 'flow-core')
    }
    // flow_run 在同一 resolver 下照常（builtin 是 flow 面合法兜底，不受 dag 面能力检查影响）
    const flowResult = await harness.run({ flow: sessionFlow('p7-flow', 'a1'), runId: 'R-P7-FLOW' })
    assert.equal(flowResult.status, 'succeeded')
    assert.equal(flowResult.engine, 'builtin')
  } finally {
    await harness.cleanup()
  }
})

// ===================== ⑧ [D3] 共享执行槽 =====================

test('[D3] 共池：dag_run 占槽 → flow_run 入队；flow_run 占槽 → dag_run 入队（同一 FIFO 队列）', async () => {
  const harness = await makeHarness({ config: { maxConcurrentRuns: 1 } })
  try {
    // dag 占槽，flow 入队
    const dagPromise = harness.dagRun({ flow: sessionFlow('p8-dag', 'a1'), runId: 'R-P8-DAG' })
    await waitFor(() => harness.executor.pending.has('R-P8-DAG:a1'), { label: 'dag 占槽执行' })
    const flowPromise = harness.run({ flow: sessionFlow('p8-flow', 'a1'), runId: 'R-P8-FLOW' })
    await waitFor(() => harness.hasSlotLog('queue', 'flow_run', 'R-P8-FLOW'), { label: 'flow_run 进入排队（同池）' })
    assert.equal((await harness.list({})).queue.active, 1)
    harness.executor.release('R-P8-DAG', 'a1', { ok: 'A' })
    assert.equal((await dagPromise).status, 'succeeded')
    await waitFor(() => harness.executor.pending.has('R-P8-FLOW:a1'), { label: 'flow_run 获槽执行' })
    harness.executor.release('R-P8-FLOW', 'a1', { ok: 'B' })
    assert.equal((await flowPromise).status, 'succeeded')
    assert.equal((await flowPromise).queuedAt !== null, true, '排队过 → queuedAt 非 null')
    assert.ok((await flowPromise).queuedMs >= 0)

    // flow 占槽，dag 入队
    const flowPromise2 = harness.run({ flow: sessionFlow('p8-flow2', 'a1'), runId: 'R-P8-FLOW2' })
    await waitFor(() => harness.executor.pending.has('R-P8-FLOW2:a1'), { label: 'flow2 占槽执行' })
    const dagPromise2 = harness.dagRun({ flow: sessionFlow('p8-dag2', 'a1'), runId: 'R-P8-DAG2' })
    await waitFor(() => harness.hasSlotLog('queue', 'dag_run', 'R-P8-DAG2'), { label: 'dag_run 进入排队（同池）' })
    harness.executor.release('R-P8-FLOW2', 'a1', { ok: 'B' })
    assert.equal((await flowPromise2).status, 'succeeded')
    await waitFor(() => harness.executor.pending.has('R-P8-DAG2:a1'), { label: 'dag2 获槽执行' })
    harness.executor.release('R-P8-DAG2', 'a1', { ok: 'C' })
    assert.equal((await dagPromise2).status, 'succeeded')
  } finally {
    await harness.cleanup()
  }
})

// ===================== ⑪ 独立装配（不传 shared 自建槽池） =====================

test('[D3] createDagTools 不传 shared → 自建槽池照常跑（离线直调用形态）', async () => {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'ure-dag-tools-'))
  const storageDir = path.join(workspace, '.dsh-flow')
  const executor = makeFakeExecutor()
  const engine = flowCore.createEngine({ executor, config: {} })
  const core = { ...engine, verifyJournal: flowCore.verifyJournal, engineInfo: { kind: 'flow-core' } }
  try {
    const dagTools = createDagTools({ engineResolver: { get: async () => core }, config: { storageDir }, log: () => {} })
    const dagRun = dagTools.find((definition) => definition.name === 'dag_run')
    const runPromise = dagRun.execute({ flow: sessionFlow('p11', 'a1'), runId: 'R-P11' }, { agent: { session: { id: 'ses-standalone' } }, cwd: workspace, signal: new AbortController().signal })
    await waitFor(() => executor.pending.has('R-P11:a1'), { label: '节点开始执行' })
    executor.release('R-P11', 'a1', { ok: 'A' })
    const result = await runPromise
    assert.equal(result.status, 'succeeded')
    assert.equal(result.engineFace, 'dag')
    const created = result && JSON.parse(fs.readFileSync(path.join(storageDir, 'runs', 'R-P11.jsonl'), 'utf8').split('\n')[0])
    assert.equal(created.payload.engineFace, 'dag')
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})

// ===================== ⑨ [D4] config 开关（index.js 注册路径） =====================

function makeCtx({ startActivation } = {}) {
  const tools = new Map()
  const ctx = {
    tools: {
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

test('[D4] index.js 开关：缺省 false 只注册 5 工具；true（engine:auto）注册 8 工具含 dag 三件套', async () => {
  const storageDir = await mkdtemp(path.join(os.tmpdir(), 'dsh-flow-dag-off-'))
  try {
    const off = makeCtx()
    apply(off.ctx, { storageDir, engine: 'builtin' })
    assert.equal(off.tools.size, 5, '缺省 dagToolsEnabled=false → 5 件套（M1 形状）')
    assert.deepEqual([...off.tools.keys()].sort(), ['flow_list', 'flow_resume', 'flow_run', 'flow_send', 'flow_status'])
  } finally {
    await rm(storageDir, { recursive: true, force: true })
  }

  const storageDirOn = await mkdtemp(path.join(os.tmpdir(), 'dsh-flow-dag-on-'))
  try {
    const on = makeCtx()
    apply(on.ctx, { storageDir: storageDirOn, engine: 'auto', dagToolsEnabled: true })
    assert.equal(on.tools.size, 9, 'dagToolsEnabled=true → 5 + 4 = 9 工具')
    const names = [...on.tools.keys()].sort()
    assert.deepEqual(names, ['dag_cancel', 'dag_run', 'dag_status', 'dag_subplan_run', 'flow_list', 'flow_resume', 'flow_run', 'flow_send', 'flow_status'])
  } finally {
    await rm(storageDirOn, { recursive: true, force: true })
  }
})

test('[D4/R3] config 校验：dagToolsEnabled 非布尔 → E_CONFIG_INVALID；engine:builtin + true → 冲突 E_CONFIG_INVALID', async () => {
  const storageDir = await mkdtemp(path.join(os.tmpdir(), 'dsh-flow-dag-bad-'))
  try {
    assert.throws(
      () => apply(makeCtx().ctx, { storageDir, engine: 'builtin', dagToolsEnabled: 'yes' }),
      (error) => String(error.message).includes('E_CONFIG_INVALID') && String(error.message).includes('dagToolsEnabled'),
      '非布尔 → E_CONFIG_INVALID',
    )
    assert.throws(
      () => apply(makeCtx().ctx, { storageDir, engine: 'builtin', dagToolsEnabled: true }),
      (error) => String(error.message).includes('E_CONFIG_INVALID') && String(error.message).includes('dagToolsEnabled'),
      'engine:builtin 与 dagToolsEnabled:true 结构性冲突 → E_CONFIG_INVALID（不静默降级）',
    )
  } finally {
    await rm(storageDir, { recursive: true, force: true })
  }
})

// ===================== ① [U-55] 两面并存（超时门禁） =====================

test('[U-55] 两面并存超时门禁：flow 面 + dag 面各一次；engineFace 分面冻结；dag 独有事件/字段；gate/decided 面差异；gate/expired 两面皆无（N/A）；flow_list 过滤', async () => {
  const harness = await makeHarness({ ports: { approvalPort: fakeMintPort({ mode: 'timeout' }) } })
  try {
    const flowResult = await harness.run({ flow: gateFailFlow('u55-flow'), runId: 'R-U55-FLOW' })
    const dagResult = await harness.dagRun({ flow: gateFailFlow('u55-dag'), runId: 'R-U55-DAG' })
    assert.equal(flowResult.status, 'failed', 'onTimeout:fail + 审批端口 timeout → FAILED')
    assert.equal(flowResult.errorCode, 'E_GATE_TIMEOUT')
    assert.equal(dagResult.status, 'failed')
    assert.equal(dagResult.errorCode, 'E_GATE_TIMEOUT')
    assert.equal(dagResult.engineFace, 'dag')

    // ① engineFace 分面冻结（账本 run/created.payload）
    assert.equal(harness.entryOf('R-U55-FLOW', 'run/created').payload.engineFace, 'flow')
    assert.equal(harness.entryOf('R-U55-DAG', 'run/created').payload.engineFace, 'dag')

    // ② dag 面账本含 dag 独有事件 / flow 面保持 M1 形状
    assert.equal(harness.hasEvent('R-U55-DAG', 'gate/opened'), true)
    assert.equal(harness.hasEvent('R-U55-DAG', 'gate/decided'), true)
    assert.equal(harness.hasEvent('R-U55-FLOW', 'gate/opened'), true)
    assert.equal(harness.hasEvent('R-U55-FLOW', 'gate/decided'), true)
    const dagCreated = harness.entryOf('R-U55-DAG', 'run/created')
    const flowCreated = harness.entryOf('R-U55-FLOW', 'run/created')
    // 实测：path 两面都有（T-U31 注入 path 的键 flow 面也带）；planId/attempt/actor/deadline 仅 dag 面
    for (const key of ['path', 'planId', 'attempt', 'actor', 'deadline']) {
      assert.equal(key in dagCreated.payload, true, `dag 面 run/created.payload 含审计字段 ${key}`)
    }
    for (const key of ['planId', 'attempt', 'actor', 'deadline']) {
      assert.equal(key in flowCreated.payload, false, `flow 面 run/created 不含 ${key}`)
    }

    // ③⑥ gate/decided 面差异：decision='timeout'；dag 带 evidenceClass:'TIMEOUT'；flow 无 evidenceClass
    const flowDecided = harness.entryOf('R-U55-FLOW', 'gate/decided')
    const dagDecided = harness.entryOf('R-U55-DAG', 'gate/decided')
    assert.equal(flowDecided.payload.decision, 'timeout')
    assert.equal(flowDecided.payload.decisionSource, 'timeout')
    assert.equal(dagDecided.payload.decision, 'timeout')
    assert.equal(dagDecided.payload.decisionSource, 'timeout')
    assert.equal(dagDecided.payload.evidenceClass, 'TIMEOUT', 'dag 面证据两轴（T-U19）：超时 → evidenceClass=TIMEOUT')
    assert.equal('evidenceClass' in flowDecided.payload, false, 'flow 面无证据字段（M1 形状）')
    // 实测 dag 面 gate/decided 含 path/planId/actor（无 deadline；deadline 只在 run/created）；
    // flow 面 gate/decided 只有 M1 键（gateId,nodeId,attempt,decision,decisionSource,at,timeoutPolicy）
    for (const key of ['path', 'planId', 'actor']) {
      assert.equal(key in dagDecided.payload, true, `dag 面 gate/decided 含审计字段 ${key}`)
    }
    // M-2（复核残留处置）：deadline 负向断言显式化——flow 面 gate/decided 无 deadline；
    // dag 面 gate/decided 同样无 deadline（deadline 只冻结在 run/created，gate 事件不重复携带）。
    assert.equal('deadline' in flowDecided.payload, false, 'flow 面 gate/decided 不含 deadline')
    assert.equal('deadline' in dagDecided.payload, false, 'dag 面 gate/decided 也不含 deadline（只在 run/created）')
    for (const key of ['path', 'planId', 'actor', 'deadline']) {
      assert.equal(key in flowDecided.payload, false, `flow 面 gate/decided 不含 ${key}`)
    }

    // ⑤ gate/expired 两面都不存在——P0 内核未实现超时链闭合（审计判定归 T-U29 / T-U13）：
    //    这是 **N/A 登记**（显式断言 + 注释），不是漏测。
    assert.equal(harness.hasEvent('R-U55-DAG', 'gate/expired'), false, 'N/A：gate/expired 未实现（T-U29/T-U13）')
    assert.equal(harness.hasEvent('R-U55-FLOW', 'gate/expired'), false, 'N/A：gate/expired 未实现（T-U29/T-U13）')

    // ⑦ 收口后读面：dag_status（dag 条）/ flow_status（flow 条）都能读、waiting=[]
    const dagStatusResult = await harness.dagStatus({ runId: 'R-U55-DAG' })
    assert.equal(dagStatusResult.status, 'failed')
    assert.equal(dagStatusResult.engineFace, 'dag')
    assert.deepEqual(dagStatusResult.waiting, [], '终态 run 的 waiting 恒 []')
    const flowStatusResult = await harness.status({ runId: 'R-U55-FLOW' })
    assert.equal(flowStatusResult.status, 'failed')

    // ⑧ flow_list 三态
    const dagOnly = await harness.list({ engineFace: 'dag' })
    assert.equal(dagOnly.runs.length, 1)
    assert.equal(dagOnly.runs[0].runId, 'R-U55-DAG')
    const flowOnly = await harness.list({ engineFace: 'flow' })
    assert.equal(flowOnly.runs.length, 1)
    assert.equal(flowOnly.runs[0].runId, 'R-U55-FLOW')
    const all = await harness.list({})
    assert.equal(all.runs.length, 2, '不传 = 不过滤')
  } finally {
    await harness.cleanup()
  }
})

// ===================== ⑫ [D5] dag 面挂起 run 经 flow_resume{gate} 恢复 =====================

/** dag 面挂起+verify 流（显式 start/end 原生形状）：g(human_gate) → s1(session, dag 专属 config.verify=self-report)。 */
function dagGateVerifyFlow(id) {
  return {
    id,
    dslVersion: '0.1',
    nodes: [
      { id: 'start', type: 'start' },
      { id: 'g', type: 'human_gate', config: { prompt: '等待批准', timeoutMs: 3_600_000 } },
      { id: 's1', type: 'session', config: { prompt: 'do s1', verify: { policy: 'self-report' } } },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'g' },
      { from: 'g', to: 's1' },
      { from: 's1', to: 'end' },
    ],
  }
}

test('[D5] dag 面（config.verify）挂起 run 经 flow_resume{gate} 恢复：succeeded、新 gate/decided 带审计字段、verify 照常、读面仍 dag', async () => {
  const port = fakeMintPort({ mode: 'pending', pendingRef: 'APR-D5-PENDING' })
  const harness = await makeHarness({ ports: { approvalPort: port } })
  try {
    const runId = 'R-D5-DAG'
    const runResult = await harness.dagRun({ flow: dagGateVerifyFlow('d5-dag'), runId })
    assert.equal(runResult.status, 'suspended', JSON.stringify(runResult.error ?? null))
    assert.equal(runResult.engineFace, 'dag')
    const gateId = harness.entryOf(runId, 'gate/opened').payload.gateId
    const linesBefore = harness.journalLines(runId)
    assert.equal(linesBefore.some((entry) => entry.event === 'verify/started'), false, '挂起时 s1 未执行（无 verify 事件）')

    // flow_resume{gate}（不带 engineFace）恢复——K 侧适配层按账本 engineFace='dag' 还原（T-U34 修复）。
    port.mint('APR-D5-APPROVE', { gateId, decision: 'approve', source: 'human' })
    const resumedPromise = harness.resume({
      runId,
      gate: { gateId, decision: 'approve', approvalRef: 'APR-D5-APPROVE' },
    })
    // fake executor 受控放行 s1（gate 决议后 s1 才开始执行）
    await waitFor(() => harness.executor.pending.has(`${runId}:s1`), { label: 's1 获得执行' })
    harness.executor.release(runId, 's1', { ok: 'A' })
    const resumed = await resumedPromise
    assert.equal(resumed.status, 'succeeded', JSON.stringify(resumed.error ?? null))

    const linesAfter = harness.journalLines(runId)
    const newLines = linesAfter.slice(linesBefore.length)
    // ① 新 gate/decided 带 path/planId/attempt/actor 审计字段（dag 面恢复仍 dag 面）
    const decided = newLines.find((entry) => entry.event === 'gate/decided')
    assert.ok(decided !== undefined, '恢复后必须落 gate/decided')
    for (const key of ['path', 'planId', 'attempt', 'actor']) {
      assert.ok(key in decided.payload, `dag 面 resume 后 gate/decided 缺审计字段 ${key}`)
    }
    // ② s1 的 dag 面 verify 照常落账
    assert.ok(newLines.some((entry) => entry.event === 'verify/started'), '恢复后 verify/started 照常落账')
    assert.ok(newLines.some((entry) => entry.event === 'verify/result'), '恢复后 verify/result 照常落账')
    const ended = newLines.find((entry) => entry.event === 'run/ended')
    assert.ok(ended !== undefined)
    assert.equal(ended.payload.status, 'succeeded')

    // ③ 收口后读面：flow_list 条目 engineFace 仍 'dag'（账本为源）；dag_status 同读面互证。
    //    实测注记：flow_status 对 dag 面 run **无面隔离**（D6 只拦 dag_* 反向），但其返回体不带 engineFace 键
    //    ——判据③的 face 断言以 flow_list / dag_status 为准。
    const flowStatusAfter = await harness.status({ runId })
    assert.equal(flowStatusAfter.ok !== false, true, 'flow_status 读 dag 面 run 不被拦（D6 只拦 dag_* 反向）')
    assert.equal(flowStatusAfter.status, 'succeeded')
    assert.equal('engineFace' in flowStatusAfter, false, 'flow_status 返回体不带 engineFace 键（判据③以 flow_list/dag_status 为准）')
    const listed = await harness.list({ engineFace: 'dag' })
    assert.equal(listed.runs.length, 1)
    assert.equal(listed.runs[0].runId, runId)
    assert.equal(listed.runs[0].engineFace, 'dag')
    assert.equal(listed.runs[0].status, 'succeeded')
    const dagStatusAfter = await harness.dagStatus({ runId })
    assert.equal(dagStatusAfter.status, 'succeeded')
    assert.equal(dagStatusAfter.engineFace, 'dag')
    assert.deepEqual(dagStatusAfter.waiting, [], '终态 run 的 waiting 恒 []')
  } finally {
    await harness.cleanup()
  }
})
