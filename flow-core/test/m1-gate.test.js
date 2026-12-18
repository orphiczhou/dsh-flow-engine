/**
 * M1/T7 · human_gate（SUSPENDED 生命周期 + ctx.approval 裁决通道 + flow_resume{gate} + 锁交接）内核用例。
 *
 * 依据：docs/04 ADR-014 / §18-D5 / §6.8；ADR-012（最小档位，T8 接管完整 permTier）；docs/11 T7。
 * 覆盖：
 *  - A46：safe 档 onTimeout≠fail 编译拒绝 / relaxed 允许；approve、reject（回退分支 + 失败）、
 *    amend（白名单/越界）、timeout（惰性 + 同调用内）三路径；重复/过期决策拒绝；
 *  - A-perm-13：approve/amend/reject 缺 approvalRef → E_GATE_APPROVAL_REQUIRED；伪造 ref 拒绝；
 *  - HB-5：policy_auto 四条件（relaxed/onTimeout 声明/timeoutMs 下限/无 sideEffects）；
 *  - UNVERIFIED-11：approval 端口缺失/抛错/形状不可识别 → E_APPROVAL_UNAVAILABLE fail-closed；
 *  - 锁交接（SUSPENDED 返回后 owner.lock 不存在、resume 重取、占锁 E_RUN_LOCKED）；
 *  - 惰性超时只读标记不落账；取消交互（gate/cancelled + 节点 failed + run CANCELLED + 不得复活）；
 *  - 与 M1/T9 并发交叉：gate 在 join 前/后、同批多 gate（单 open gate 不变式）、在跑兄弟收尾。
 */

import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'

import {
  ERROR_CODES,
  FlowEngine,
  JOURNAL_EVENT,
  NODE_STATUS_WAITING,
  VirtualClock,
  createMemoryJournal,
  gateView,
  replayJournal,
  validateFlowDefinition,
  verifyJournal,
} from '../index.js'

// ===================== 夹具 =====================

function tempDir(prefix = 'm1-t7-gate-') {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix))
}

function cleanup(dir) {
  try {
    fs.rmSync(dir, { recursive: true, force: true })
  } catch {
    /* 尽力而为 */
  }
}

const startNode = () => ({ id: 'start', type: 'start', title: 'start' })
const endNode = () => ({ id: 'end', type: 'end', title: 'end', config: { value: { literal: 'done' } } })
const codeNode = (id, value) => ({ id, type: 'code', title: id, config: { expr: { literal: value } } })
const sessionNode = (id) => ({
  id,
  type: 'session',
  title: id,
  config: { executor: 'default' },
  io: { outputs: { out: '@result' } },
})

/** human_gate 节点（内核 DSL：config.*）。 */
function gateNode(id, config = {}) {
  return { id, type: 'human_gate', title: id, config: { prompt: `是否批准 ${id}？`, ...config } }
}

/** 最小 gate 流程：start → g → end。 */
function gateFlow(options = {}) {
  const { id = 't7-gate-flow', timeoutMs = 3_600_000, variables, permissions, budgets } = options
  const gateConfig = { timeoutMs }
  for (const key of ['choices', 'onReject', 'onTimeout', 'amendVarWhitelist', 'sideEffects']) {
    if (options[key] !== undefined) gateConfig[key] = options[key]
  }
  /** @type {any[]} */
  const edges = [{ from: 'start', to: 'g' }, { from: 'g', to: 'end' }]
  return {
    id,
    title: id,
    dslVersion: '0.1',
    ...(variables !== undefined ? { variables } : {}),
    ...(permissions !== undefined ? { permissions } : {}),
    ...(budgets !== undefined ? { budgets } : {}),
    nodes: [startNode(), gateNode('g', gateConfig), endNode()],
    edges,
  }
}

/** gate 带 onReject 回退分支：start → g →[main]→end / g →[fallback]→end。 */
function routeFlow(options = {}) {
  const timeoutMs = options.timeoutMs ?? 3_600_000
  return {
    id: 't7-gate-route',
    title: 't7-gate-route',
    dslVersion: '0.1',
    nodes: [
      startNode(),
      gateNode('g', { timeoutMs, onReject: { policy: 'route', to: 'fallback' } }),
      codeNode('main', 'main'),
      codeNode('fallback', 'fallback'),
      endNode(),
    ],
    edges: [
      { from: 'start', to: 'g' },
      { from: 'g', to: 'main' },
      { from: 'g', to: 'fallback' },
      { from: 'main', to: 'end' },
      { from: 'fallback', to: 'end' },
    ],
  }
}

/** 快速假执行器（记录调用；输出确定性）。 */
function quickExecutor() {
  const calls = []
  return {
    calls,
    async run(args) {
      calls.push(args.node.id)
      return { output: { node: args.node.id }, sessionId: `fake:${args.node.id}`, stopReason: 'completed' }
    },
  }
}

/**
 * 假 approval 端口（唯一 mint approvalRef 的入口；形状仿 lib/approval-port.js 的规范输出）。
 * mode：
 *  - decision（缺省）：立即回答 {kind:'decision', decision, source, ref}
 *  - pending：返回 {kind:'pending', ref}（宿主异步待答 → 引擎 SUSPENDED）
 *  - timeout：返回 {kind:'timeout'}（宿主侧超时 → 引擎按 onTimeout）
 *  - hang：永不返回（取消交互用例）
 *  - throw：抛错（approval 通道故障）
 *  - invalid：形状不可识别
 */
function approvalPort(options = {}) {
  const mode = options.mode ?? 'decision'
  const decision = options.decision ?? 'approve'
  const source = options.source ?? 'human'
  const ref = options.ref ?? 'APR-1'
  const pendingRef = options.pendingRef ?? 'APR-PENDING'
  const state = { calls: [], issued: new Map() }
  const port = {
    available: () => options.available !== false,
    calls: state.calls,
    issued: state.issued,
    async request(request) {
      state.calls.push(request)
      if (mode === 'throw') {
        throw Object.assign(new Error('approval service down'), { code: 'E_HOST_APPROVAL_DOWN' })
      }
      if (mode === 'hang') return new Promise(() => {})
      if (mode === 'pending') return { kind: 'pending', ref: pendingRef }
      if (mode === 'timeout') return { kind: 'timeout' }
      if (mode === 'invalid') return { unexpected: true }
      state.issued.set(ref, { gateId: request.gateId, decision, source })
      return {
        kind: 'decision',
        decision,
        source,
        ref,
        ...(options.amendVars !== undefined ? { amendVars: options.amendVars } : {}),
      }
    },
    /** 预先 mint 一个 outcome ref（模拟宿主在 run 外产生/回放的 outcome；伪造 ref 无记录 → 拒）。 */
    mint(recordRef, value) {
      state.issued.set(recordRef, value)
    },
    verifyRef({ ref: queried, gateId, decision: queriedDecision }) {
      const found = state.issued.get(queried)
      if (!found) return { valid: false, reason: 'unknown approvalRef（伪造/非 approval 通道 mint）' }
      if (found.gateId !== gateId) return { valid: false, reason: 'gateId 不匹配' }
      return { valid: true, source: found.source, decision: found.decision ?? queriedDecision }
    },
  }
  return port
}

function compiledInput(def) {
  const { flow, graph } = validateFlowDefinition(def)
  return { flow, graph, rawDsl: def }
}

/** 一次性 run 夹具。 */
async function runFlow(def, options = {}) {
  const input = options.engine ? null : compiledInput(def)
  const clock = options.clock ?? new VirtualClock(1000, { stepMs: 0 })
  const executor = options.executor ?? quickExecutor()
  const engine =
    options.engine ??
    new FlowEngine({ executors: { default: executor, session: executor }, clock, ...(options.engineOptions ?? {}) })
  const runId = options.runId ?? 'R-T7-1'
  const request = { runId }
  if (options.journal !== undefined) request.journal = options.journal
  else if (options.journalDir !== undefined) request.journalDir = options.journalDir
  else request.journal = createMemoryJournal({ runId, recordVersion: 2, now: () => clock.now() })
  if (options.port !== undefined) request.approvalPort = options.port
  if (options.executorContext !== undefined) request.executorContext = options.executorContext
  if (options.hooks !== undefined) request.hooks = options.hooks
  if (options.signal !== undefined) request.signal = options.signal
  if (options.variables !== undefined) request.variables = options.variables
  const result = await engine.run(input, request)
  return { result, engine, journal: request.journal ?? null, clock, executor, runId, input }
}

function resumeFlow(harness, options = {}) {
  const request = { journal: harness.journal }
  if (options.gate !== undefined) request.gate = options.gate
  if (options.port !== undefined) request.approvalPort = options.port
  if (options.hooks !== undefined) request.hooks = options.hooks
  if (options.signal !== undefined) request.signal = options.signal
  return harness.engine.resume(harness.input, harness.runId, request)
}

function entries(journal) {
  return journal.snapshot()
}

function entriesOf(journal, event) {
  return entries(journal).filter((entry) => entry.event === event)
}

function eventSequence(journal) {
  return entries(journal).map((entry) => entry.event)
}

function lastPayload(journal, event) {
  const found = entriesOf(journal, event)
  return found.length > 0 ? found[found.length - 1].payload : null
}

/** 让 gate 挂起（pending）并返回 gateId。 */
async function suspendGate(def, options = {}) {
  const port = options.port ?? approvalPort({ mode: 'pending' })
  const harness = await runFlow(def, { ...options, port })
  assert.equal(harness.result.status, 'suspended', '前置：gate 应挂起（SUSPENDED）')
  const openGates = harness.result.gates.filter((gate) => gate.status === 'open')
  assert.equal(openGates.length, 1)
  return { harness, port, gateId: openGates[0].gateId }
}

// ===================== A46：编译期（safe/relaxed + 闭集） =====================

test('[A46/编译] safe 档（缺省）声明 onTimeout: approve|reject|default-branch → E_DSL_INVALID + PERM_RELAXED_BLOCK_IN_SAFE', () => {
  for (const onTimeout of ['approve', 'reject', 'default-branch']) {
    assert.throws(
      () => validateFlowDefinition(gateFlow({ onTimeout })),
      (error) => {
        assert.equal(error.code, ERROR_CODES.E_DSL_INVALID)
        const codes = (error.details?.violations ?? []).map((violation) => violation.code)
        assert.ok(codes.includes('PERM_RELAXED_BLOCK_IN_SAFE'), `violations=${JSON.stringify(codes)}`)
        return true
      },
      `safe + onTimeout=${onTimeout} 应编译拒绝`,
    )
  }
  // safe 只允许 fail（显式声明/不声明均可）；relaxed 允许全部
  assert.doesNotThrow(() => validateFlowDefinition(gateFlow({ onTimeout: 'fail' })))
  assert.doesNotThrow(() => validateFlowDefinition(gateFlow()))
  for (const onTimeout of ['approve', 'reject', 'default-branch', 'fail']) {
    assert.doesNotThrow(
      () => validateFlowDefinition(gateFlow({ onTimeout, permissions: { tier: 'relaxed' } })),
      `relaxed + onTimeout=${onTimeout} 应允许`,
    )
  }
})

test('[A46/编译] permissions.tier 严格闭集（大小写/未知值 → E_DSL_INVALID / E_PERM_TIER_INVALID）', () => {
  for (const tier of ['RELAXED', 'Safe', 'unsafe', 1]) {
    assert.throws(
      () => validateFlowDefinition(gateFlow({ permissions: { tier } })),
      (error) => {
        assert.equal(error.code, ERROR_CODES.E_DSL_INVALID)
        assert.ok((error.details?.violations ?? []).some((violation) => violation.code === 'E_PERM_TIER_INVALID'))
        return true
      },
    )
  }
})

test('[A46/编译] human_gate 闭集：prompt 必填 / choices 闭集 / amendVarWhitelist / onReject 目标须存在且有真实边', () => {
  const badPrompt = { ...gateFlow(), nodes: [{ id: 'start', type: 'start' }, { id: 'g', type: 'human_gate', config: {} }, endNode()] }
  assert.throws(() => validateFlowDefinition(badPrompt), (error) => error.code === ERROR_CODES.E_DSL_INVALID)

  assert.throws(() => validateFlowDefinition(gateFlow({ choices: ['yes'] })), (error) => error.code === ERROR_CODES.E_DSL_INVALID)

  const badRouteMissingEdge = routeFlow()
  badRouteMissingEdge.edges = badRouteMissingEdge.edges.filter((edge) => !(edge.from === 'g' && edge.to === 'fallback'))
  assert.throws(() => validateFlowDefinition(badRouteMissingEdge), (error) => error.code === ERROR_CODES.E_DSL_INVALID)

  const badRouteTarget = routeFlow()
  badRouteTarget.nodes.find((node) => node.id === 'g').config.onReject = { policy: 'route', to: 'ghost' }
  assert.throws(() => validateFlowDefinition(badRouteTarget), (error) => error.code === ERROR_CODES.E_DSL_INVALID)

  assert.doesNotThrow(() =>
    validateFlowDefinition(gateFlow({ amendVarWhitelist: ['vars.draft'], variables: { draft: 'x' } })),
  )
  assert.throws(() => validateFlowDefinition(gateFlow({ amendVarWhitelist: ['bad name!'] })), (error) => error.code === ERROR_CODES.E_DSL_INVALID)
})

// ===================== A46：同调用内裁决（approve/policy_auto/timeout） =====================

test('[A46/approve-in-call] approval outcome=approve(human) → run succeeded；gate/opened 先于 gate/decided；节点输出 decision', async () => {
  const port = approvalPort()
  const { result, journal } = await runFlow(gateFlow(), { port, runId: 'R-T7-APPROVE' })
  assert.equal(result.status, 'succeeded')
  assert.equal(result.nodes.g.status, 'succeeded')
  assert.equal(result.nodes.g.output.decision, 'approve')
  assert.equal(result.nodes.g.output.decisionSource, 'human')
  assert.equal(result.error, null)

  const sequence = eventSequence(journal)
  assert.ok(sequence.indexOf(JOURNAL_EVENT.GATE_OPENED) >= 0)
  assert.ok(sequence.indexOf(JOURNAL_EVENT.GATE_OPENED) < sequence.indexOf(JOURNAL_EVENT.GATE_DECIDED), 'gate/opened 必须先于 gate/decided')
  assert.equal(entriesOf(journal, JOURNAL_EVENT.GATE_DECIDED).length, 1)
  const decided = lastPayload(journal, JOURNAL_EVENT.GATE_DECIDED)
  assert.equal(decided.decision, 'approve')
  assert.equal(decided.decisionSource, 'human')
  assert.equal(decided.approvalRef, 'APR-1')
  assert.equal(entriesOf(journal, JOURNAL_EVENT.RUN_ENDED).length, 1)
  assert.equal(lastPayload(journal, JOURNAL_EVENT.RUN_ENDED).status, 'succeeded')
  // gate/opened 载荷形状（ADR-014：含 openedAt/expiresAt/approvalRequestId 槽位）
  const opened = lastPayload(journal, JOURNAL_EVENT.GATE_OPENED)
  for (const key of ['gateId', 'nodeId', 'prompt', 'choices', 'openedAt', 'expiresAt', 'approvalRequestId']) {
    assert.ok(Object.prototype.hasOwnProperty.call(opened, key), `gate/opened 缺少 ${key}`)
  }
  assert.ok(opened.expiresAt > opened.openedAt)
})

test('[A46/timeout-in-call] 宿主侧 timeout outcome → 引擎按 relaxed onTimeout=approve 自动放行（decision_source=timeout）', async () => {
  const port = approvalPort({ mode: 'timeout' })
  const { result, journal } = await runFlow(
    gateFlow({ permissions: { tier: 'relaxed' }, onTimeout: 'approve', timeoutMs: 60_000 }),
    { port, runId: 'R-T7-IN-CALL-TIMEOUT' },
  )
  assert.equal(result.status, 'succeeded')
  const decided = lastPayload(journal, JOURNAL_EVENT.GATE_DECIDED)
  assert.equal(decided.decision, 'timeout')
  assert.equal(decided.decisionSource, 'timeout')
  assert.equal(decided.timeoutPolicy, 'approve')
  assert.equal(result.nodes.g.output.timeoutPolicy, 'approve')
})

test('[HB-5/policy_auto] 四条件：safe 拒 / sideEffects 拒 / 未声明 onTimeout 拒；relaxed 全满足 → 允许（decision_source=policy_auto）', async () => {
  // ① safe 档（缺省）+ 宿主 policy_auto → 拒（HB-5 四条件不满足）
  const safeCase = await runFlow(gateFlow(), { port: approvalPort({ source: 'policy_auto' }), runId: 'R-HB5-SAFE-2' })
  assert.equal(safeCase.result.status, 'failed')
  assert.equal(safeCase.result.error.code, ERROR_CODES.E_GATE_APPROVAL_REQUIRED)
  assert.equal(entriesOf(safeCase.journal, JOURNAL_EVENT.GATE_CANCELLED).length, 1, '非法 policy_auto → gate 作废留痕')

  // ② relaxed + 声明 onTimeout + timeoutMs≥下限 + 无 sideEffects → 允许
  const allowed = await runFlow(gateFlow({ permissions: { tier: 'relaxed' }, onTimeout: 'fail', timeoutMs: 60_000 }), {
    port: approvalPort({ source: 'policy_auto' }),
    runId: 'R-HB5-OK',
  })
  assert.equal(allowed.result.status, 'succeeded')
  assert.equal(lastPayload(allowed.journal, JOURNAL_EVENT.GATE_DECIDED).decisionSource, 'policy_auto')

  // ③ sideEffects:true → 禁止自动裁决
  const sideEffects = await runFlow(
    gateFlow({ permissions: { tier: 'relaxed' }, onTimeout: 'fail', timeoutMs: 60_000, sideEffects: true }),
    { port: approvalPort({ source: 'policy_auto' }), runId: 'R-HB5-SIDE' },
  )
  assert.equal(sideEffects.result.status, 'failed')
  assert.equal(sideEffects.result.error.code, ERROR_CODES.E_GATE_APPROVAL_REQUIRED)

  // ④ 未声明 onTimeout → 禁止自动裁决
  const noTimeoutDecl = await runFlow(gateFlow({ permissions: { tier: 'relaxed' } }), {
    port: approvalPort({ source: 'policy_auto' }),
    runId: 'R-HB5-NO-TIMEOUT',
  })
  assert.equal(noTimeoutDecl.result.status, 'failed')
  assert.equal(noTimeoutDecl.result.error.code, ERROR_CODES.E_GATE_APPROVAL_REQUIRED)
})

test('[HB-5/resume] resume 通道的 policy_auto ref 同样受四条件约束（safe 拒；relaxed 全满足 → 允许）', async () => {
  const clock = new VirtualClock(1000, { stepMs: 0 })
  // safe 档：policy_auto ref 不满足四条件 → 拒绝（fail-closed，不落 gate/decided）
  const safePort = approvalPort({ mode: 'pending', pendingRef: 'APR-PA-SAFE' })
  const safe = await suspendGate(gateFlow(), { clock, runId: 'R-HB5-RESUME-SAFE', port: safePort })
  safePort.mint('APR-PA-SAFE', { gateId: safe.gateId, decision: 'approve', source: 'policy_auto' })
  await assert.rejects(
    resumeFlow(safe.harness, { gate: { gateId: safe.gateId, decision: 'approve', approvalRef: 'APR-PA-SAFE' }, port: safePort }),
    (error) => error.code === ERROR_CODES.E_GATE_APPROVAL_REQUIRED,
  )
  assert.equal(entriesOf(safe.harness.journal, JOURNAL_EVENT.GATE_DECIDED).length, 0, '拒绝的 policy_auto 不得落账')

  // relaxed + 声明 onTimeout + timeoutMs≥下限 + 无 sideEffects → 允许
  const relaxedPort = approvalPort({ mode: 'pending', pendingRef: 'APR-PA-OK' })
  const relaxed = await suspendGate(gateFlow({ permissions: { tier: 'relaxed' }, onTimeout: 'fail', timeoutMs: 60_000 }), {
    clock,
    runId: 'R-HB5-RESUME-RELAXED',
    port: relaxedPort,
  })
  relaxedPort.mint('APR-PA-OK', { gateId: relaxed.gateId, decision: 'approve', source: 'policy_auto' })
  const resumed = await resumeFlow(relaxed.harness, {
    gate: { gateId: relaxed.gateId, decision: 'approve', approvalRef: 'APR-PA-OK' },
    port: relaxedPort,
  })
  assert.equal(resumed.status, 'succeeded')
  assert.equal(lastPayload(relaxed.harness.journal, JOURNAL_EVENT.GATE_DECIDED).decisionSource, 'policy_auto')
})

// ===================== A46：SUSPENDED 生命周期 + 锁交接 + 惰性超时 =====================

test('[A46/SUSPENDED] gate open → run status=suspended（非终态、不写 run/ended、节点 waiting、gates[] 投影）', async () => {
  const clock = new VirtualClock(1000, { stepMs: 0 })
  const port = approvalPort({ mode: 'pending' })
  const harness = await runFlow(gateFlow({ timeoutMs: 60_000 }), { port, clock, runId: 'R-T7-SUSP' })
  const { result, journal } = harness
  assert.equal(result.status, 'suspended')
  assert.equal(result.error, null)
  assert.equal(result.nodes.g.status, NODE_STATUS_WAITING)
  assert.equal(entriesOf(journal, JOURNAL_EVENT.RUN_ENDED).length, 0, 'SUSPENDED 不得写 run/ended')
  assert.equal(entriesOf(journal, JOURNAL_EVENT.GATE_OPENED).length, 1)
  assert.equal(entriesOf(journal, JOURNAL_EVENT.GATE_DECIDED).length, 0)
  assert.equal(Array.isArray(result.gates), true)
  assert.equal(result.gates.length, 1)
  assert.equal(result.gates[0].status, 'open')
  assert.equal(result.gates[0].nodeId, 'g')
  assert.equal(result.gates[0].expired, false)
  // approval 请求在**同一工具调用内**已发出，且 choices/timeoutMs 透传
  assert.equal(port.calls.length, 1)
  assert.equal(port.calls[0].gateId, result.gates[0].gateId)
  assert.equal(port.calls[0].timeoutMs, 60_000)
  assert.deepEqual(port.calls[0].choices, ['approve', 'reject', 'amend'])
})

test('[A46/锁交接] SUSPENDED 返回前释放 owner.lock；resume 重取锁；另一进程持锁 → E_RUN_LOCKED', async () => {
  const dir = tempDir()
  try {
    const clock = new VirtualClock(1000, { stepMs: 0 })
    const runId = 'R-T7-LOCK'
    const port = approvalPort({ mode: 'pending' })
    const journalDir = path.join(dir, 'runs')
    const harness = await runFlow(gateFlow(), { port, clock, journalDir, runId })
    assert.equal(harness.result.status, 'suspended')
    const lockFile = path.join(journalDir, `${runId}.lock`)
    assert.equal(fs.existsSync(lockFile), false, 'SUSPENDED 返回后 owner.lock 必须已释放')

    // 另一进程持有锁（同 pid 存活 → 不得被判 stale）
    fs.writeFileSync(lockFile, JSON.stringify({ pid: process.pid, runId, at: clock.now() }))
    const gateId = harness.result.gates[0].gateId
    port.mint('APR-LOCK', { gateId, decision: 'approve', source: 'human' })
    await assert.rejects(
      harness.engine.resume(harness.input, runId, {
        journalDir,
        approvalPort: port,
        gate: { gateId, decision: 'approve', approvalRef: 'APR-LOCK' },
      }),
      (error) => error.code === ERROR_CODES.E_RUN_LOCKED,
    )
    fs.unlinkSync(lockFile)

    // 锁释放后 resume 成功重取锁（完成后再释放）
    const resumed = await harness.engine.resume(harness.input, runId, {
      journalDir,
      approvalPort: port,
      gate: { gateId, decision: 'approve', approvalRef: 'APR-LOCK' },
    })
    assert.equal(resumed.status, 'succeeded')
    assert.equal(fs.existsSync(lockFile), false, 'resume 收口后 owner.lock 必须释放')
    const fileEntries = fs
      .readFileSync(path.join(journalDir, `${runId}.jsonl`), 'utf8')
      .split('\n')
      .filter((line) => line.trim() !== '')
      .map((line) => JSON.parse(line))
    assert.equal(verifyJournal(fileEntries).ok, true, 'resume 续写后 hash 链必须完整')
    assert.ok(fileEntries.some((entry) => entry.event === JOURNAL_EVENT.GATE_DECIDED))
  } finally {
    cleanup(dir)
  }
})

test('[A46/惰性超时] 读侧只标记 expired:true 不写 journal；gate/decided{timeout} 只能由持锁 resume 写', async () => {
  const clock = new VirtualClock(1000, { stepMs: 0 })
  const { harness, port, gateId } = await suspendGate(gateFlow({ timeoutMs: 1000 }), {
    clock,
    runId: 'R-T7-LAZY',
    port: approvalPort({ mode: 'pending' }),
  })
  const before = entries(harness.journal).length
  // 推进虚拟时钟越过 expiresAt：重放 + gateView 只派发 expired 标记，不写 journal
  clock.advance(5000)
  const replay = replayJournal(entries(harness.journal))
  assert.equal(replay.pendingGates.length, 1)
  const view = gateView(replay.pendingGates[0], clock.now())
  assert.equal(view.expired, true)
  assert.equal(entries(harness.journal).length, before, '惰性超时读侧不得写 journal')
  assert.equal(entriesOf(harness.journal, JOURNAL_EVENT.GATE_DECIDED).length, 0)

  // 过期后：带显式决策 → E_GATE_TIMEOUT 拒绝（不落账、不取锁）
  port.mint('APR-EXPIRED', { gateId, decision: 'approve', source: 'human' })
  await assert.rejects(
    resumeFlow(harness, { gate: { gateId, decision: 'approve', approvalRef: 'APR-EXPIRED' }, port }),
    (error) => error.code === ERROR_CODES.E_GATE_TIMEOUT,
  )
  assert.equal(entries(harness.journal).length, before, '过期决策拒绝不得写 journal')

  // 无 gate 参数 resume = 惰性超时求值（持锁 resume 写 gate/decided timeout）
  const failed = await resumeFlow(harness, { port })
  assert.equal(failed.status, 'failed')
  assert.equal(failed.error.code, ERROR_CODES.E_GATE_TIMEOUT)
  const decided = lastPayload(harness.journal, JOURNAL_EVENT.GATE_DECIDED)
  assert.equal(decided.decision, 'timeout')
  assert.equal(decided.decisionSource, 'timeout')
  assert.equal(decided.timeoutPolicy, 'fail')
  assert.equal(lastPayload(harness.journal, JOURNAL_EVENT.RUN_ENDED).status, 'failed')
  assert.equal(lastPayload(harness.journal, JOURNAL_EVENT.RUN_ENDED).error.code, ERROR_CODES.E_GATE_TIMEOUT)
})

test('[A46/timeout-relaxed] relaxed + onTimeout=approve：过期后无 gate resume → 自动放行并续跑（decision_source=timeout）', async () => {
  const clock = new VirtualClock(1000, { stepMs: 0 })
  const def = gateFlow({ permissions: { tier: 'relaxed' }, onTimeout: 'approve', timeoutMs: 1000 })
  const port = approvalPort({ mode: 'pending' })
  const harness = await runFlow(def, { port, clock, runId: 'R-T7-TIMEOUT-OK' })
  assert.equal(harness.result.status, 'suspended')
  clock.advance(5000)
  const resumed = await resumeFlow(harness, { port })
  assert.equal(resumed.status, 'succeeded')
  const decided = lastPayload(harness.journal, JOURNAL_EVENT.GATE_DECIDED)
  assert.equal(decided.decision, 'timeout')
  assert.equal(decided.decisionSource, 'timeout')
  assert.equal(decided.timeoutPolicy, 'approve')
  assert.equal(resumed.nodes.g.status, 'succeeded')
  assert.equal(resumed.nodes.g.output.decision, 'timeout')
  // 下游 end 已执行（suspension 后不得半提交）
  assert.equal(resumed.nodes.end.status, 'succeeded')
})

test('[A46/timeout-default-branch] relaxed + onTimeout=reject/default-branch：过期后无 gate resume → 走 onReject 回退分支（decision_source=timeout）', async () => {
  for (const onTimeout of ['reject', 'default-branch']) {
    const clock = new VirtualClock(1000, { stepMs: 0 })
    const def = routeFlow({ timeoutMs: 1000 })
    def.permissions = { tier: 'relaxed' }
    def.nodes.find((node) => node.id === 'g').config.onTimeout = onTimeout
    const port = approvalPort({ mode: 'pending' })
    const harness = await runFlow(def, { port, clock, runId: `R-T7-TIMEOUT-${onTimeout}` })
    assert.equal(harness.result.status, 'suspended')
    clock.advance(5000)
    const resumed = await resumeFlow(harness, { port })
    assert.equal(resumed.status, 'succeeded', `onTimeout=${onTimeout} 应回退到 onReject 分支`)
    assert.equal(resumed.nodes.g.status, 'succeeded')
    assert.equal(resumed.nodes.fallback.status, 'succeeded')
    assert.equal(resumed.nodes.main.status, 'skipped')
    const decided = lastPayload(harness.journal, JOURNAL_EVENT.GATE_DECIDED)
    assert.equal(decided.decision, 'timeout')
    assert.equal(decided.decisionSource, 'timeout')
    assert.equal(decided.timeoutPolicy, onTimeout)
  }
})

// ===================== A46：resume 参数/approvalRef（A-perm-13）与幂等 =====================

test('[A-perm-13] approve/amend/reject 缺 approvalRef → E_GATE_APPROVAL_REQUIRED（不落账）；伪造 ref 同样拒绝', async () => {
  const clock = new VirtualClock(1000, { stepMs: 0 })
  const { harness, port, gateId } = await suspendGate(gateFlow(), {
    clock,
    runId: 'R-T7-REF',
    port: approvalPort({ mode: 'pending' }),
  })
  const before = entries(harness.journal).length
  for (const decision of ['approve', 'reject', 'amend']) {
    await assert.rejects(
      resumeFlow(harness, { gate: { gateId, decision }, port }),
      (error) => error.code === ERROR_CODES.E_GATE_APPROVAL_REQUIRED,
      `${decision} 缺 approvalRef 必须 E_GATE_APPROVAL_REQUIRED`,
    )
  }
  // 伪造 ref（模型凭空构造；未由 approval 端口 mint）→ 拒绝
  for (const forged of ['APR-FORGED', '', '  ']) {
    await assert.rejects(
      resumeFlow(harness, { gate: { gateId, decision: 'approve', approvalRef: forged }, port }),
      (error) => error.code === ERROR_CODES.E_GATE_APPROVAL_REQUIRED,
    )
  }
  // ref 与决策不一致 → 拒绝
  port.mint('APR-APPROVE-ONLY', { gateId, decision: 'approve', source: 'human' })
  await assert.rejects(
    resumeFlow(harness, { gate: { gateId, decision: 'reject', approvalRef: 'APR-APPROVE-ONLY' }, port }),
    (error) => error.code === ERROR_CODES.E_GATE_APPROVAL_REQUIRED,
  )
  assert.equal(entries(harness.journal).length, before, '预检失败不得写 journal')
})

test('[A46/预检] 无 gate 参数且未过期 → E_GATE_PENDING 不推进；gateId 不匹配 → E_GATE_MISMATCH；非挂起 run 带 gate → E_RUN_NOT_SUSPENDED', async () => {
  const clock = new VirtualClock(1000, { stepMs: 0 })
  const { harness, gateId } = await suspendGate(gateFlow(), { clock, runId: 'R-T7-PREFLIGHT' })
  const before = entries(harness.journal).length
  await assert.rejects(resumeFlow(harness, {}), (error) => error.code === ERROR_CODES.E_GATE_PENDING)
  await assert.rejects(
    resumeFlow(harness, { gate: { gateId: 'G-NOT-EXIST', decision: 'approve', approvalRef: 'APR-1' }, port: approvalPort() }),
    (error) => error.code === ERROR_CODES.E_GATE_MISMATCH,
  )
  assert.equal(entries(harness.journal).length, before, 'E_GATE_PENDING/E_GATE_MISMATCH 不得写 journal')

  // 普通流程（无 gate 节点）带 gate 参数 → E_RUN_NOT_SUSPENDED
  const plain = await runFlow(
    {
      id: 'plain',
      dslVersion: '0.1',
      nodes: [startNode(), codeNode('a', 1), endNode()],
      edges: [
        { from: 'start', to: 'a' },
        { from: 'a', to: 'end' },
      ],
    },
    { runId: 'R-T7-PLAIN' },
  )
  await assert.rejects(
    plain.engine.resume(plain.input, plain.runId, {
      journal: plain.journal,
      gate: { gateId: 'G-ANY', decision: 'approve', approvalRef: 'APR-1' },
      approvalPort: approvalPort(),
    }),
    (error) => error.code === ERROR_CODES.E_RUN_NOT_SUSPENDED,
  )
})

test('[A46/approve-resume] 挂起后 flow_resume{gate,approvalRef} → 节点 succeeded + 边求值续跑 + 双序 epoch+1', async () => {
  const clock = new VirtualClock(1000, { stepMs: 0 })
  const port = approvalPort({ mode: 'pending', pendingRef: 'APR-RESUME' })
  const { harness, gateId } = await suspendGate(routeFlow(), { clock, runId: 'R-T7-RESUME-OK', port })
  port.mint('APR-RESUME', { gateId, decision: 'approve', source: 'human' })
  const resumed = await resumeFlow(harness, {
    gate: { gateId, decision: 'approve', approvalRef: 'APR-RESUME', rationale: '看起来可以' },
    port,
  })
  assert.equal(resumed.status, 'succeeded')
  assert.equal(resumed.nodes.g.status, 'succeeded')
  assert.equal(resumed.nodes.g.output.decision, 'approve')
  assert.equal(resumed.nodes.end.status, 'succeeded')
  const decided = lastPayload(harness.journal, JOURNAL_EVENT.GATE_DECIDED)
  assert.equal(decided.approvalRef, 'APR-RESUME')
  assert.equal(decided.rationale, '看起来可以')
  assert.equal(decided.decisionSource, 'human')
  // T9 双序：resume 后新事件 epoch=2；hash 链完整
  const allEntries = entries(harness.journal)
  const resumedEntry = allEntries.find((entry) => entry.event === JOURNAL_EVENT.RUN_RESUMED)
  assert.equal(resumedEntry.order.epoch, 2)
  assert.equal(verifyJournal(allEntries).ok, true)
})

test('[A46/幂等] 同一 gate 重复 resume → alreadyCompleted=true 且不重复推进/不重复 gate 决策事件', async () => {
  const clock = new VirtualClock(1000, { stepMs: 0 })
  const port = approvalPort({ mode: 'pending', pendingRef: 'APR-IDEMP' })
  const { harness, gateId } = await suspendGate(gateFlow(), { clock, runId: 'R-T7-IDEMP', port })
  port.mint('APR-IDEMP', { gateId, decision: 'approve', source: 'human' })
  const first = await resumeFlow(harness, { gate: { gateId, decision: 'approve', approvalRef: 'APR-IDEMP' }, port })
  assert.equal(first.status, 'succeeded')
  const decidedCount = entriesOf(harness.journal, JOURNAL_EVENT.GATE_DECIDED).length
  const second = await resumeFlow(harness, { gate: { gateId, decision: 'approve', approvalRef: 'APR-IDEMP' }, port })
  assert.equal(second.status, 'succeeded')
  assert.equal(second.alreadyCompleted, true)
  assert.equal(entriesOf(harness.journal, JOURNAL_EVENT.GATE_DECIDED).length, decidedCount, '幂等：不得重复写 gate/decided')
})

// ===================== A46：reject / amend =====================

test('[A46/reject-route] onReject.route：只走回退分支，主路径 skipped；run succeeded', async () => {
  const clock = new VirtualClock(1000, { stepMs: 0 })
  const port = approvalPort({ mode: 'pending', pendingRef: 'APR-REJECT' })
  const { harness, gateId } = await suspendGate(routeFlow(), { clock, runId: 'R-T7-REJECT-ROUTE', port })
  port.mint('APR-REJECT', { gateId, decision: 'reject', source: 'human' })
  const resumed = await resumeFlow(harness, { gate: { gateId, decision: 'reject', approvalRef: 'APR-REJECT' }, port })
  assert.equal(resumed.status, 'succeeded')
  assert.equal(resumed.nodes.g.status, 'succeeded')
  assert.equal(resumed.nodes.g.output.decision, 'reject')
  assert.equal(resumed.nodes.fallback.status, 'succeeded')
  assert.equal(resumed.nodes.main.status, 'skipped')
  assert.equal(resumed.nodes.end.status, 'succeeded')
  const decided = lastPayload(harness.journal, JOURNAL_EVENT.GATE_DECIDED)
  assert.equal(decided.decision, 'reject')
  // 边：g→fallback taken、g→main not_taken
  const edgePayloads = entriesOf(harness.journal, JOURNAL_EVENT.EDGE_SELECTED).map((entry) => entry.payload)
  assert.ok(edgePayloads.some((payload) => payload.from === 'g' && payload.to === 'fallback' && payload.selected === true))
  assert.ok(edgePayloads.some((payload) => payload.from === 'g' && payload.to === 'main' && payload.selected === false))
})

test('[A46/reject-fail] 未声明 onReject：reject → run FAILED E_GATE_REJECTED，下游级联 SKIPPED', async () => {
  const clock = new VirtualClock(1000, { stepMs: 0 })
  const port = approvalPort({ mode: 'pending', pendingRef: 'APR-REJECT-FAIL' })
  const { harness, gateId } = await suspendGate(gateFlow(), { clock, runId: 'R-T7-REJECT-FAIL', port })
  port.mint('APR-REJECT-FAIL', { gateId, decision: 'reject', source: 'human' })
  const resumed = await resumeFlow(harness, { gate: { gateId, decision: 'reject', approvalRef: 'APR-REJECT-FAIL' }, port })
  assert.equal(resumed.status, 'failed')
  assert.equal(resumed.error.code, ERROR_CODES.E_GATE_REJECTED)
  assert.equal(resumed.nodes.g.status, 'failed')
  assert.equal(resumed.nodes.g.error.code, ERROR_CODES.E_GATE_REJECTED)
  assert.equal(resumed.nodes.end.status, 'skipped', '下游必须 SKIPPED（A46）')
  const ended = lastPayload(harness.journal, JOURNAL_EVENT.RUN_ENDED)
  assert.equal(ended.status, 'failed')
  assert.equal(ended.error.code, ERROR_CODES.E_GATE_REJECTED)
})

test('[A46/amend] amendVars 白名单内写入 var/set{by:approval-channel}；越界/非 amend 携带 → E_GATE_AMEND_DENIED', async () => {
  const clock = new VirtualClock(1000, { stepMs: 0 })
  const def = gateFlow({ variables: { draft: 'old' }, amendVarWhitelist: ['vars.draft'] })
  const port = approvalPort({ mode: 'pending', pendingRef: 'APR-AMEND' })
  const { harness, gateId } = await suspendGate(def, { clock, runId: 'R-T7-AMEND', port })
  const before = entries(harness.journal).length

  // ① 越界键 → E_GATE_AMEND_DENIED（不落 gate/decided）
  port.mint('APR-AMEND', { gateId, decision: 'amend', source: 'human' })
  await assert.rejects(
    resumeFlow(harness, { gate: { gateId, decision: 'amend', approvalRef: 'APR-AMEND', amendVars: { evil: 1 } }, port }),
    (error) => error.code === ERROR_CODES.E_GATE_AMEND_DENIED,
  )
  // ② approve 携带 amendVars → E_GATE_AMEND_DENIED
  port.mint('APR-APPROVE-AMEND', { gateId, decision: 'approve', source: 'human' })
  await assert.rejects(
    resumeFlow(harness, {
      gate: { gateId, decision: 'approve', approvalRef: 'APR-APPROVE-AMEND', amendVars: { draft: 'x' } },
      port,
    }),
    (error) => error.code === ERROR_CODES.E_GATE_AMEND_DENIED,
  )
  assert.equal(entries(harness.journal).length, before, '非法 amend 不得写 journal')

  // ③ 合法 amend → var/set{by:'approval-channel'} + 节点 succeeded + 变量生效
  const amended = await resumeFlow(harness, {
    gate: { gateId, decision: 'amend', approvalRef: 'APR-AMEND', amendVars: { draft: 'new' } },
    port,
  })
  assert.equal(amended.status, 'succeeded')
  assert.equal(amended.variables.draft, 'new')
  assert.equal(amended.nodes.g.output.decision, 'amend')
  const varSets = entriesOf(harness.journal, JOURNAL_EVENT.VAR_SET).map((entry) => entry.payload)
  assert.ok(varSets.some((payload) => payload.name === 'draft' && payload.value === 'new' && payload.by === 'approval-channel'))
  assert.equal(entriesOf(harness.journal, JOURNAL_EVENT.GATE_DECIDED).length, 1)
})

// ===================== UNVERIFIED-11：approval 通道 fail-closed =====================

test('[UNVERIFIED-11/E_APPROVAL_UNAVAILABLE] approval 端口缺失 → gate 节点前置失败，零 gate/opened、零会话', async () => {
  const executor = quickExecutor()
  const harness = await runFlow(routeFlow(), { executor, runId: 'R-T7-NO-PORT' })
  assert.equal(harness.result.status, 'failed')
  assert.equal(harness.result.error.code, ERROR_CODES.E_APPROVAL_UNAVAILABLE)
  assert.equal(entriesOf(harness.journal, JOURNAL_EVENT.GATE_OPENED).length, 0)
  assert.equal(entriesOf(harness.journal, JOURNAL_EVENT.NODE_START).length, 1, '只允许 start 节点的 node/start；gate 不得进入执行')
  assert.deepEqual(executor.calls, [], 'approval 不可用 → 不得起任何会话（零会话/零进度）')
  assert.equal(harness.result.nodes.g.status, 'failed')
  assert.equal(harness.result.nodes.g.error.code, ERROR_CODES.E_APPROVAL_UNAVAILABLE)
})

test('[UNVERIFIED-11/形状防御] approval 抛错/形状不可识别 → E_APPROVAL_UNAVAILABLE fail-closed（不降级自批、不落 decided）', async () => {
  for (const port of [approvalPort({ mode: 'throw' }), approvalPort({ mode: 'invalid' })]) {
    const harness = await runFlow(gateFlow(), { port, runId: 'R-T7-BAD-PORT' })
    assert.equal(harness.result.status, 'failed')
    assert.equal(harness.result.error.code, ERROR_CODES.E_APPROVAL_UNAVAILABLE)
    assert.equal(entriesOf(harness.journal, JOURNAL_EVENT.GATE_DECIDED).length, 0, '不得落任何 gate/decided')
    assert.equal(entriesOf(harness.journal, JOURNAL_EVENT.GATE_OPENED).length, 1, 'gate 已打开（信道失败留痕）')
    // 不降级为调用方自批：节点状态 failed 而非 succeeded
    assert.equal(harness.result.nodes.g.status, 'failed')
  }
  // 端口 available()===false → 前置失败
  const unavailable = await runFlow(gateFlow(), { port: approvalPort({ available: false }), runId: 'R-T7-PORT-OFF' })
  assert.equal(unavailable.result.error.code, ERROR_CODES.E_APPROVAL_UNAVAILABLE)
  assert.equal(entriesOf(unavailable.journal, JOURNAL_EVENT.GATE_OPENED).length, 0)
})

test('[A46/approval-agent] approval request 透传 executorContext.parentAgent（真机 R-m1-05b P0：宿主 approval 需要 agent.session）', async () => {
  const port = approvalPort({ mode: 'decision', decision: 'approve', source: 'human' })
  const parentAgent = { session: { id: 'S-parent-agent' } }
  const harness = await runFlow(gateFlow(), {
    port,
    executorContext: { parentAgent, cwd: 'C:/tmp/flow-run' },
    runId: 'R-T7-AGENT',
  })
  assert.equal(harness.result.status, 'succeeded')
  assert.equal(port.calls.length, 1)
  assert.equal(
    port.calls[0].agent,
    parentAgent,
    'approval request 必须携带 parentAgent（缺 agent → 真机 approval.request 抛 "Cannot read properties of undefined (reading \'session\')"）',
  )
  assert.equal(typeof port.calls[0].gateId, 'string')
  assert.ok(port.calls[0].gateId !== '')
  // 内核透明：无 executorContext.parentAgent 时字段直接缺席（不伪造 agent）
  const noAgentPort = approvalPort({ mode: 'decision' })
  const bare = await runFlow(gateFlow(), { port: noAgentPort, runId: 'R-T7-AGENT-NONE' })
  assert.equal(bare.result.status, 'succeeded')
  assert.equal('agent' in noAgentPort.calls[0], false)
})

// ===================== 取消交互 =====================

test('[A46/取消] gate pending 时 signal abort → gate/cancelled + 节点 failed(E_RUN_CANCELLED) + run CANCELLED；对 CANCELLED run resume → E_RUN_CANCELLED', async () => {
  const controller = new AbortController()
  const port = approvalPort({ mode: 'hang' })
  const def = gateFlow()
  const clock = new VirtualClock(1000, { stepMs: 0 })
  const executor = quickExecutor()
  const engine = new FlowEngine({ executors: { default: executor, session: executor }, clock })
  const runId = 'R-T7-CANCEL'
  const journal = createMemoryJournal({ runId, recordVersion: 2, now: () => clock.now() })
  const promise = engine.run(compiledInput(def), {
    runId,
    journal,
    approvalPort: port,
    signal: controller.signal,
    hooks: {
      afterNodeStart: (nodeId) => {
        if (nodeId === 'g') setTimeout(() => controller.abort('user-cancel-at-gate'), 0)
      },
    },
  })
  const result = await promise
  assert.equal(result.status, 'cancelled')
  assert.equal(result.error.code, ERROR_CODES.E_RUN_CANCELLED)
  const cancelled = entriesOf(journal, JOURNAL_EVENT.GATE_CANCELLED)
  assert.equal(cancelled.length, 1)
  assert.equal(cancelled[0].payload.gateId, result.gates[0].gateId)
  assert.match(String(cancelled[0].payload.reason), /user-cancel-at-gate/)
  const settled = entriesOf(journal, JOURNAL_EVENT.NODE_SETTLED).filter((entry) => entry.payload.nodeId === 'g')
  assert.equal(settled.length, 1)
  assert.equal(settled[0].payload.status, 'failed')
  assert.equal(settled[0].payload.error.code, ERROR_CODES.E_RUN_CANCELLED)
  assert.equal(lastPayload(journal, JOURNAL_EVENT.RUN_ENDED).status, 'cancelled')

  // 对已取消 run resume → E_RUN_CANCELLED（不得复活）
  const replay = replayJournal(entries(journal))
  const gateId = replay.gates.size > 0 ? [...replay.gates.values()][0].gateId : 'G-X'
  await assert.rejects(
    engine.resume(compiledInput(def), runId, {
      journal,
      approvalPort: approvalPort(),
      gate: { gateId, decision: 'approve', approvalRef: 'APR-1' },
    }),
    (error) => error.code === ERROR_CODES.E_RUN_CANCELLED,
  )
})

// ===================== 与 T9 并发交叉 =====================

test('[T9×gate] gate 在 join 前：在跑兄弟先收尾落盘；resume 后 join/end 续跑（双序链有效）', async () => {
  const clock = new VirtualClock(1000, { stepMs: 0 })
  const def = {
    id: 't7-gate-before-join',
    dslVersion: '0.1',
    budgets: { maxConcurrency: 3 },
    nodes: [
      startNode(),
      sessionNode('a'),
      gateNode('g', { timeoutMs: 3_600_000 }),
      { id: 'merge', type: 'join', title: 'merge', config: { mode: 'all' }, io: { inputs: { left: '@nodes.a.outputs.out', gate: '@nodes.g.output.decision' } } },
      endNode(),
    ],
    edges: [
      { from: 'start', to: 'a' },
      { from: 'start', to: 'g' },
      { from: 'a', to: 'merge' },
      { from: 'g', to: 'merge' },
      { from: 'merge', to: 'end' },
    ],
  }
  const port = approvalPort({ mode: 'pending', pendingRef: 'APR-JOIN' })
  const harness = await runFlow(def, { port, clock, runId: 'R-T7-JOIN' })
  assert.equal(harness.result.status, 'suspended')
  // 在跑兄弟 a 已收尾并落盘；join 未启动
  const settleA = entriesOf(harness.journal, JOURNAL_EVENT.NODE_SETTLED).filter((entry) => entry.payload.nodeId === 'a')
  assert.equal(settleA.length, 1)
  assert.equal(settleA[0].payload.status, 'succeeded')
  assert.equal(harness.result.nodes.merge.status, 'pending')
  assert.equal(
    entriesOf(harness.journal, JOURNAL_EVENT.NODE_START).filter((entry) => entry.payload.nodeId === 'merge').length,
    0,
  )
  assert.ok(harness.result.stats.nodeExecutions >= 2, '兄弟节点与 gate 均已执行（a + g）')

  const gateId = harness.result.gates[0].gateId
  port.mint('APR-JOIN', { gateId, decision: 'approve', source: 'human' })
  const resumed = await resumeFlow(harness, { gate: { gateId, decision: 'approve', approvalRef: 'APR-JOIN' }, port })
  assert.equal(resumed.status, 'succeeded')
  assert.equal(resumed.nodes.merge.status, 'succeeded')
  assert.equal(resumed.nodes.end.status, 'succeeded')
  assert.equal(verifyJournal(entries(harness.journal)).ok, true)
})

test('[T9×gate] gate 在 join 后：join 收齐后才挂起；resume 后 end 续跑', async () => {
  const clock = new VirtualClock(1000, { stepMs: 0 })
  const def = {
    id: 't7-gate-after-join',
    dslVersion: '0.1',
    budgets: { maxConcurrency: 3 },
    nodes: [
      startNode(),
      sessionNode('a'),
      sessionNode('b'),
      { id: 'merge', type: 'join', title: 'merge', config: { mode: 'all' }, io: { inputs: { left: '@nodes.a.outputs.out', right: '@nodes.b.outputs.out' } } },
      gateNode('g', { timeoutMs: 3_600_000 }),
      endNode(),
    ],
    edges: [
      { from: 'start', to: 'a' },
      { from: 'start', to: 'b' },
      { from: 'a', to: 'merge' },
      { from: 'b', to: 'merge' },
      { from: 'merge', to: 'g' },
      { from: 'g', to: 'end' },
    ],
  }
  const port = approvalPort({ mode: 'pending', pendingRef: 'APR-AFTER' })
  const harness = await runFlow(def, { port, clock, runId: 'R-T7-AFTER-JOIN' })
  assert.equal(harness.result.status, 'suspended')
  assert.equal(harness.result.nodes.merge.status, 'succeeded')
  assert.equal(harness.result.nodes.g.status, NODE_STATUS_WAITING)
  const gateId = harness.result.gates[0].gateId
  port.mint('APR-AFTER', { gateId, decision: 'approve', source: 'human' })
  const resumed = await resumeFlow(harness, { gate: { gateId, decision: 'approve', approvalRef: 'APR-AFTER' }, port })
  assert.equal(resumed.status, 'succeeded')
  assert.equal(resumed.nodes.end.status, 'succeeded')
})

test('[T9×gate] 同批多 gate：M1 单 open gate 不变式（逐次挂起/恢复三轮）', async () => {
  const clock = new VirtualClock(1000, { stepMs: 0 })
  const def = {
    id: 't7-multi-gate',
    dslVersion: '0.1',
    budgets: { maxConcurrency: 3 },
    nodes: [startNode(), gateNode('g1'), gateNode('g2'), gateNode('g3'), endNode()],
    edges: [
      { from: 'start', to: 'g1' },
      { from: 'start', to: 'g2' },
      { from: 'start', to: 'g3' },
      { from: 'g1', to: 'end' },
      { from: 'g2', to: 'end' },
      { from: 'g3', to: 'end' },
    ],
  }
  const port = approvalPort({ mode: 'pending', pendingRef: 'APR-MULTI' })
  const harness = await runFlow(def, { port, clock, runId: 'R-T7-MULTI' })
  assert.equal(harness.result.status, 'suspended')
  assert.equal(harness.result.gates.filter((gate) => gate.status === 'open').length, 1, '同批只允许 1 个 open gate')

  const decidedGates = []
  let current = harness
  for (let round = 1; round <= 3; round += 1) {
    const open = current.result.gates.filter((gate) => gate.status === 'open')
    assert.equal(open.length, 1, `第 ${round} 轮应恰有 1 个 open gate`)
    const gateId = open[0].gateId
    const ref = `APR-MULTI-${round}`
    port.mint(ref, { gateId, decision: 'approve', source: 'human' })
    const resumed = await resumeFlow(current, { gate: { gateId, decision: 'approve', approvalRef: ref }, port })
    decidedGates.push(gateId)
    if (round < 3) {
      assert.equal(resumed.status, 'suspended', `第 ${round} 轮后仍有 gate 未决 → 仍 SUSPENDED`)
      current = { ...current, result: resumed }
    } else {
      assert.equal(resumed.status, 'succeeded')
      assert.equal(resumed.nodes.end.status, 'succeeded')
    }
  }
  assert.equal(new Set(decidedGates).size, 3, '三轮必须各裁决不同 gate')
  assert.equal(
    entriesOf(harness.journal, JOURNAL_EVENT.GATE_OPENED).length,
    3,
    '每个 gate 打开恰一次（不得重复弹门禁）',
  )
  assert.equal(entriesOf(harness.journal, JOURNAL_EVENT.GATE_DECIDED).length, 3)
  assert.equal(verifyJournal(entries(harness.journal)).ok, true)
})

// ===================== A46：崩溃补账（decided 后崩溃）与无待决 gate 预检 =====================

/**
 * 构造"gate/decided 已落账但节点未 settle"的崩溃现场 journal（v1 内存 journal 重建链，等价断电窗口）。
 * @returns {{ journal: any, engine: any, input: any, runId: string, gateId: string }}
 */
async function crashJournalAfterGateDecision() {
  const clock = new VirtualClock(1000, { stepMs: 0 })
  const def = gateFlow()
  const input = compiledInput(def)
  const executor = quickExecutor()
  const engine = new FlowEngine({ executors: { default: executor, session: executor }, clock })
  const runId = 'R-T7-CRASH'
  const scratch = createMemoryJournal({ runId, recordVersion: 1, now: () => clock.now() })
  const result = await engine.run(input, { runId, journal: scratch, approvalPort: approvalPort() })
  assert.equal(result.status, 'succeeded', '前置：完整 run 应成功')
  const events = scratch.snapshot()
  const decidedIndex = events.findIndex((entry) => entry.event === JOURNAL_EVENT.GATE_DECIDED)
  assert.ok(decidedIndex >= 0)
  const kept = events.slice(0, decidedIndex + 1)
  const journal = createMemoryJournal({ runId, recordVersion: 1, now: () => clock.now() })
  for (const entry of kept) journal.append(entry.event, entry.payload)
  const gateEntry = kept.find((entry) => entry.event === JOURNAL_EVENT.GATE_DECIDED)
  const engine2 = new FlowEngine({ executors: { default: quickExecutor(), session: quickExecutor() }, clock })
  return { journal, engine: engine2, input, runId, gateId: gateEntry.payload.gateId }
}

test('[A46/补账] gate/decided 已落账但节点未 settle（崩溃窗口）→ resume 无 gate 参数直接补账并续跑（不重复弹门禁）', async () => {
  const { journal, engine, input, runId } = await crashJournalAfterGateDecision()
  const replayBefore = replayJournal(journal.snapshot())
  assert.equal(replayBefore.final, null)
  assert.equal(replayBefore.pendingGates.length, 0, 'gate 已 decided → 无 pending gate')
  assert.equal(replayBefore.interrupted.includes('g'), true, '节点未 settle → interrupted（崩溃现场）')
  const resumed = await engine.resume(input, runId, { journal, approvalPort: approvalPort({ mode: 'hang' }) })
  assert.equal(resumed.status, 'succeeded')
  assert.equal(resumed.nodes.g.status, 'succeeded')
  assert.equal(resumed.nodes.g.output.decision, 'approve')
  assert.equal(resumed.nodes.end.status, 'succeeded')
  assert.equal(
    entriesOf(journal, JOURNAL_EVENT.GATE_DECIDED).length,
    1,
    '补账不得重复写 gate/decided（不重复弹门禁）',
  )
  const replayAfter = replayJournal(journal.snapshot())
  assert.equal(replayAfter.final.status, 'succeeded')
})

test('[A46/预检] gate 已 decided（无 open gate）仍带 gate 参数 → E_GATE_NOT_PENDING（不重复裁决）', async () => {
  const { journal, engine, input, runId, gateId } = await crashJournalAfterGateDecision()
  const before = journal.snapshot().length
  await assert.rejects(
    engine.resume(input, runId, {
      journal,
      approvalPort: approvalPort(),
      gate: { gateId, decision: 'approve', approvalRef: 'APR-1' },
    }),
    (error) => error.code === ERROR_CODES.E_GATE_NOT_PENDING,
  )
  assert.equal(journal.snapshot().length, before, 'E_GATE_NOT_PENDING 不得写 journal')
})

// ===================== 读侧重放投影 =====================

test('[A46/replay] replayJournal 折叠 gate 生命周期（open/decided/cancelled 三态 + pendingGates）', async () => {
  const clock = new VirtualClock(1000, { stepMs: 0 })
  const port = approvalPort({ mode: 'pending', pendingRef: 'APR-REPLAY' })
  const { harness, gateId } = await suspendGate(gateFlow(), { clock, runId: 'R-T7-REPLAY', port })
  let replay = replayJournal(entries(harness.journal))
  assert.equal(replay.pendingGates.length, 1)
  assert.equal(replay.pendingGates[0].gateId, gateId)
  assert.equal(replay.pendingGates[0].status, 'open')
  assert.equal(replay.nodeStates.get('g').status, NODE_STATUS_WAITING)

  port.mint('APR-REPLAY', { gateId, decision: 'approve', source: 'human' })
  await resumeFlow(harness, { gate: { gateId, decision: 'approve', approvalRef: 'APR-REPLAY' }, port })
  replay = replayJournal(entries(harness.journal))
  assert.equal(replay.pendingGates.length, 0)
  const gate = replay.gates.get(gateId)
  assert.equal(gate.status, 'decided')
  assert.equal(gate.decision, 'approve')
  assert.equal(gate.decisionSource, 'human')
  assert.equal(replay.nodeStates.get('g').status, 'succeeded')
  assert.equal(replay.final.status, 'succeeded')
})
