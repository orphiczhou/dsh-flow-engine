/**
 * M1/T7 · 插件侧 gate 接线（lib/approval-port.js + flow_resume{gate} + flow_status gates[] + index 装配）。
 *
 * 覆盖（内核语义矩阵在 flow-core/test/m1-gate.test.js，本文件只验证插件真接线）：
 *  ① approval-port：ctx.approval.request 适配 / outcome→decision_source 映射 / 形状防御 /
 *    fail-closed（不可用 → E_APPROVAL_UNAVAILABLE，不降级自批）/ verifyRef（唯一 mint 入口）；
 *  ② 工具面端到端（真 flow-core 内核）：flow_run human_gate → suspended + gates[]；
 *    flow_resume{gate,approvalRef} → 续跑；缺/伪造 approvalRef → E_GATE_APPROVAL_REQUIRED 透出；
 *  ③ flow_status 投影 gates[]/permTier/approval 端口 + 惰性超时只读标记（不写 journal）；
 *  ④ index.js 装配：approval 服务可选注入；缺失 → human_gate fail-closed（工具面仍 4 件套）；
 *  ⑤ docs/04 风格 DSL 的 human_gate 字段下传（get way：adapter 映射 onReject/onTimeout/amendVarWhitelist）。
 *
 * UNVERIFIED-11：ApprovalRequest/ApprovalOutcome 真机形状未验证 → 本文件用 fake approval service +
 * 形状防御负例覆盖；真机 R-m1-05 归 T13 批次（不在本任务宣称）。
 */

import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { mkdtemp, rm, readFile } from 'node:fs/promises'

import { createApprovalPort, mapOutcomeToDecisionSource } from '../lib/approval-port.js'
import { createFlowTools } from '../lib/tools.js'
import { createPanelView } from '../lib/panel-view.js'
import { apply } from '../index.js'
import * as flowCore from '../flow-core/index.js'

// ===================== 夹具 =====================

/** 假宿主 approval 服务（可配置每次回答；mode 同内核测试）。 */
function fakeApprovalService(options = {}) {
  const mode = options.mode ?? 'pending'
  const calls = []
  const service = {
    calls,
    async request(request) {
      calls.push(request)
      if (mode === 'throw') throw Object.assign(new Error('approval down'), { code: 'E_HOST_DOWN' })
      if (mode === 'pending') return { pending: true, ref: options.pendingRef ?? 'APR-PENDING' }
      if (mode === 'timeout') return { timedOut: true }
      if (mode === 'invalid') return { unexpected: true }
      return {
        decision: options.decision ?? 'approve',
        source: options.source ?? 'human',
        ref: options.ref ?? 'APR-1',
        ...(options.amendVars !== undefined ? { amendVars: options.amendVars } : {}),
      }
    },
  }
  return service
}

/** 记录 ref 的假端口（tools 端到端 resume 用；真实 mint 语义由 approval-port 单测覆盖）。 */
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

/** docs/04 风格 human_gate flow（插件工具面 → 内核 adaptLegacyFlow）。 */
function pluginGateFlow(options = {}) {
  const input = {
    prompt: '是否批准发布？',
    choices: options.choices ?? ['approve', 'reject', 'amend'],
    ...(options.amendVarWhitelist !== undefined ? { amendVarWhitelist: options.amendVarWhitelist } : {}),
  }
  return {
    id: 't7-plugin-gate-flow',
    dslVersion: '0.1',
    ...(options.vars !== undefined ? { vars: options.vars } : {}),
    ...(options.permissions !== undefined ? { permissions: options.permissions } : {}),
    nodes: [
      {
        id: 'g',
        type: 'human_gate',
        input,
        timeoutMs: options.timeoutMs ?? 3_600_000,
        ...(options.onReject !== undefined ? { onReject: options.onReject } : {}),
        ...(options.onTimeout !== undefined ? { onTimeout: options.onTimeout } : {}),
      },
    ],
    edges: [],
  }
}

/** 带回退分支的 docs/04 风格 flow：g → main / g → fallback（adapter 自动合成 start/end）。 */
function pluginRouteFlow(options = {}) {
  return {
    id: 't7-plugin-gate-route',
    dslVersion: '0.1',
    nodes: [
      {
        id: 'g',
        type: 'human_gate',
        input: { prompt: '是否继续？', choices: ['approve', 'reject'] },
        timeoutMs: options.timeoutMs ?? 3_600_000,
        onReject: { policy: 'route', to: 'fallback' },
      },
      { id: 'main', type: 'session', input: { prompt: 'main' } },
      { id: 'fallback', type: 'session', input: { prompt: 'fallback' } },
    ],
    edges: [
      { from: 'g', to: 'main' },
      { from: 'g', to: 'fallback' },
    ],
  }
}

/** 真 flow-core 引擎（工具层同源；带 verifyJournal 供 B2 读路径校验）。 */
async function makeCoreEngine() {
  // 插件 executor 契约：run(nodeSpec, input, scope) → {output, sessionId?, stopReason}
  const executor = {
    async run(nodeSpec) {
      return { output: { node: nodeSpec.id }, sessionId: `fake:${nodeSpec.id}`, stopReason: 'completed' }
    },
  }
  const engine = flowCore.createEngine({ executor, config: {} })
  return { ...engine, kind: 'flow-core', verifyJournal: flowCore.verifyJournal, engineInfo: { kind: 'flow-core' } }
}

/** 工具面夹具（直接 createFlowTools：可控 ports = real approval-port 或 fake port）。 */
async function makeToolsHarness({ ports = {} } = {}) {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'm1-t7-plugin-'))
  const storageDir = path.join(workspace, '.dsh-flow')
  const engine = await makeCoreEngine()
  const definitions = createFlowTools({
    engineResolver: { get: async () => engine },
    config: { storageDir },
    log: () => {},
    ports,
  })
  const tools = new Map(definitions.map((definition) => [definition.name, definition]))
  const exec = { agent: { session: { id: 'ses-t7-gate' } }, cwd: workspace, signal: new AbortController().signal }
  return {
    workspace,
    storageDir,
    engine,
    tools,
    exec,
    run: (args) => tools.get('flow_run').execute(args, exec),
    status: (args) => tools.get('flow_status').execute(args, exec),
    resume: (args) => tools.get('flow_resume').execute(args, exec),
    list: (args) => tools.get('flow_list').execute(args, exec),
    cleanup: () => rm(workspace, { recursive: true, force: true }),
  }
}

/** 读 journal 原始行。 */
function journalLines(storageDir, runId) {
  const file = path.join(storageDir, 'runs', `${runId}.jsonl`)
  if (!fs.existsSync(file)) return []
  return fs
    .readFileSync(file, 'utf8')
    .split('\n')
    .filter((line) => line.trim() !== '')
    .map((line) => JSON.parse(line))
}

// ===================== ① approval-port 单元 =====================

test('[T7/approval-port] 服务缺失/形状不符 → available=false，request → E_APPROVAL_UNAVAILABLE（fail-closed，不降级自批）', async () => {
  for (const getService of [() => null, () => ({}), () => ({ request: 'not-a-function' }), () => { throw new Error('boom') }]) {
    const port = createApprovalPort({ getService })
    assert.equal(port.available(), false)
    await assert.rejects(port.request({ gateId: 'G-1', nodeId: 'g', prompt: '?', choices: ['approve'], timeoutMs: 1000 }), (error) => {
      assert.equal(error.code, 'E_APPROVAL_UNAVAILABLE')
      return true
    })
  }
  // 宿主 request 抛错 → 仍 E_APPROVAL_UNAVAILABLE（保留 causeCode）
  const throwing = createApprovalPort({ getService: () => fakeApprovalService({ mode: 'throw' }) })
  await assert.rejects(throwing.request({ gateId: 'G-1', nodeId: 'g', prompt: '?', choices: ['approve'], timeoutMs: 1000 }), (error) => {
    assert.equal(error.code, 'E_APPROVAL_UNAVAILABLE')
    assert.equal(error.details.causeCode, 'E_HOST_DOWN')
    return true
  })
  assert.equal(throwing.issuedCount(), 0, '失败请求不得 mint ref')
})

test('[T7-fix/approval-port] DSH 宿主请求形状：agent/toolName/reason 透传（真机 R-m1-05b P0 回归）', async () => {
  const calls = []
  const port = createApprovalPort({
    getService: () => ({
      request: async (request) => {
        calls.push(request)
        return { decision: 'approve', source: 'human', ref: 'APR-SHAPE' }
      },
    }),
  })
  const agent = { session: { id: 'S-shape' } }
  const normalized = await port.request({
    gateId: 'G-shape',
    nodeId: 'g',
    attempt: 1,
    prompt: '是否继续执行 publish 步骤？',
    choices: ['approve'],
    timeoutMs: 1000,
    agent,
  })
  assert.equal(normalized.kind, 'decision')
  assert.equal(calls.length, 1)
  assert.equal(calls[0].agent, agent, '宿主 approval.request 必须收到 agent（缺 agent → 真机读 session 抛错）')
  assert.equal(calls[0].toolName, 'flow_human_gate')
  assert.equal(calls[0].reason, '是否继续执行 publish 步骤？')
  assert.equal(calls[0].gateId, 'G-shape')
  assert.deepEqual(calls[0].choices, ['approve'])
  // 显式 toolName 覆盖默认（审计/卡片标题用）
  calls.length = 0
  await port.request({ gateId: 'G-shape-2', prompt: 'p', agent, toolName: 'custom_gate' })
  assert.equal(calls[0].toolName, 'custom_gate')
})

test('[T7-fix/approval-port] 真实宿主字符串 outcome 闭集：allowed-once/rejected/cancelled/unavailable（真机 R-m1-05b P0 回归）', async () => {
  const agent = { session: { id: 'S-1' } }
  // allowed-once → approve/human + 适配层 mint ref（宿主不返回审批 id）
  const allowPort = createApprovalPort({
    getService: () => ({ request: async () => 'allowed-once' }),
  })
  const allowed = await allowPort.request({
    gateId: 'G-host',
    nodeId: 'g',
    prompt: '是否继续？',
    choices: ['approve', 'reject'],
    timeoutMs: 1000,
    agent,
  })
  assert.equal(allowed.kind, 'decision')
  assert.equal(allowed.decision, 'approve')
  assert.equal(allowed.source, 'human')
  assert.equal(typeof allowed.ref, 'string')
  assert.ok(allowed.ref.startsWith('apr:G-host:'), `适配层 mint 的 ref：${allowed.ref}`)
  assert.equal(allowPort.verifyRef({ ref: allowed.ref, gateId: 'G-host', decision: 'approve' }).valid, true)

  // rejected：policy=never → policy_auto；ask → human
  const neverPort = createApprovalPort({
    getService: () => ({ request: async () => 'rejected', overrideOf: () => 'never' }),
  })
  const rejectedAuto = await neverPort.request({ gateId: 'G-never', prompt: '?', agent })
  assert.equal(rejectedAuto.decision, 'reject')
  assert.equal(rejectedAuto.source, 'policy_auto')
  const askPort = createApprovalPort({
    getService: () => ({ request: async () => 'rejected', overrideOf: () => undefined }),
  })
  const rejectedHuman = await askPort.request({ gateId: 'G-ask', prompt: '?', agent })
  assert.equal(rejectedHuman.source, 'human')

  // cancelled → 宿主侧取消/超时（引擎按 onTimeout 处理）
  const cancelPort = createApprovalPort({ getService: () => ({ request: async () => 'cancelled' }) })
  const cancelled = await cancelPort.request({ gateId: 'G-cancel' })
  assert.deepEqual(cancelled, { kind: 'timeout' })

  // unavailable / 未知字符串 → fail-closed（不降级自批、不 mint ref）
  for (const outcome of ['unavailable', 'granted-ish']) {
    const port = createApprovalPort({ getService: () => ({ request: async () => outcome }) })
    await assert.rejects(
      port.request({ gateId: 'G-bad', agent }),
      (error) => error.code === 'E_APPROVAL_UNAVAILABLE',
      `outcome=${outcome} 应 fail-closed`,
    )
    assert.equal(port.issuedCount(), 0)
  }
})

test('[T7/approval-port] outcome→decision_source 映射（human/policy_auto/不可判定 fail-closed）+ ref 必填 + pending/timeout', async () => {
  const cases = [
    [{ source: 'human', decision: 'approve', ref: 'APR-H' }, 'human'],
    [{ answerer: 'human', decision: 'reject', ref: 'APR-H2' }, 'human'],
    [{ decidedBy: 'policy_auto', decision: 'approve', ref: 'APR-P' }, 'policy_auto'],
    [{ source: 'policy', decision: 'approve', ref: 'APR-P2' }, 'policy_auto'],
    [{ source: 'timeout', decision: 'approve', ref: 'APR-P3' }, 'policy_auto'], // 宿主超时 → policy_auto（引擎自身超时才记 timeout）
  ]
  for (const [outcome, expectedSource] of cases) {
    const port = createApprovalPort({ getService: () => ({ request: async () => outcome }) })
    const normalized = await port.request({ gateId: 'G-1', nodeId: 'g', prompt: '?', choices: ['approve', 'reject'], timeoutMs: 1000 })
    assert.equal(normalized.kind, 'decision')
    assert.equal(normalized.source, expectedSource)
    assert.equal(port.issuedCount(), 1)
  }
  // 映射纯函数
  assert.equal(mapOutcomeToDecisionSource({ source: 'answerer' }), 'human')
  assert.equal(mapOutcomeToDecisionSource({ source: 'auto' }), 'policy_auto')
  assert.equal(mapOutcomeToDecisionSource({ source: 'unknown-source' }), null)

  // 不可判定来源/缺 ref/未知 decision/缺 pending ref/非法形状 → E_APPROVAL_UNAVAILABLE
  const badOutcomes = [
    { decision: 'approve', ref: 'APR-X' }, // 缺来源（不得默认 human）
    { decision: 'approve', source: 'human' }, // 缺 ref
    { decision: 'maybe', source: 'human', ref: 'APR-X' }, // 未知 decision
    { pending: true }, // pending 缺 ref
    { kind: 'nonsense' },
    'not-an-object',
  ]
  for (const outcome of badOutcomes) {
    const port = createApprovalPort({ getService: () => ({ request: async () => outcome }) })
    await assert.rejects(
      port.request({ gateId: 'G-1', nodeId: 'g', prompt: '?', choices: ['approve'], timeoutMs: 1000 }),
      (error) => error.code === 'E_APPROVAL_UNAVAILABLE',
      `shape=${JSON.stringify(outcome)} 应 fail-closed`,
    )
    assert.equal(port.issuedCount(), 0, '非法 outcome 不得 mint ref')
  }

  // pending / timeout 规范形
  const pendingPort = createApprovalPort({ getService: () => fakeApprovalService({ mode: 'pending', pendingRef: 'APR-P' }) })
  assert.deepEqual(
    await pendingPort.request({ gateId: 'G-1', nodeId: 'g', prompt: '?', choices: ['approve'], timeoutMs: 1000 }),
    { kind: 'pending', ref: 'APR-P' },
  )
  const timeoutPort = createApprovalPort({ getService: () => fakeApprovalService({ mode: 'timeout' }) })
  assert.deepEqual(
    await timeoutPort.request({ gateId: 'G-1', nodeId: 'g', prompt: '?', choices: ['approve'], timeoutMs: 1000 }),
    { kind: 'timeout' },
  )
})

test('[T7/approval-port/verifyRef] 唯一 mint 入口：minted ref 通过；伪造/gate 不匹配/决策不匹配一律拒', async () => {
  const port = createApprovalPort({ getService: () => ({ request: async () => ({ decision: 'approve', source: 'human', ref: 'APR-OK' }) }) })
  await port.request({ gateId: 'G-1', nodeId: 'g', prompt: '?', choices: ['approve'], timeoutMs: 1000 })

  assert.deepEqual(port.verifyRef({ ref: 'APR-OK', gateId: 'G-1', nodeId: 'g', decision: 'approve' }), {
    valid: true,
    source: 'human',
    decision: 'approve',
  })
  const negatives = [
    { ref: 'APR-FORGED', gateId: 'G-1', decision: 'approve' },
    { ref: '', gateId: 'G-1', decision: 'approve' },
    { ref: 'APR-OK', gateId: 'G-OTHER', decision: 'approve' },
    { ref: 'APR-OK', gateId: 'G-1', decision: 'reject' },
  ]
  for (const query of negatives) {
    const verdict = port.verifyRef(query)
    assert.equal(verdict.valid, false, `伪造/不匹配 ref 不得通过：${JSON.stringify(query)}`)
    assert.equal(typeof verdict.reason, 'string')
  }
})

// ===================== ② 工具面端到端（真 flow-core 内核） =====================

test('[T7/tools] flow_run human_gate → status=suspended + gates[]；flow_status 投影 gates/permTier/approval；读路径不写 journal', async () => {
  const approvalService = fakeApprovalService({ mode: 'pending', pendingRef: 'APR-PLUGIN' })
  const port = createApprovalPort({ getService: () => approvalService })
  assert.equal(port.available(), true)
  const harness = await makeToolsHarness({ ports: { approvalPort: port } })
  try {
    const result = await harness.run({ flow: pluginGateFlow(), runId: 'R-T7-PLUGIN-SUSP' })
    assert.equal(result.status, 'suspended')
    assert.equal(Array.isArray(result.gates), true)
    assert.equal(result.gates.length, 1)
    assert.equal(result.gates[0].nodeId, 'g')
    assert.equal(result.gates[0].status, 'open')
    assert.equal(result.gates[0].expired, false)
    assert.equal(typeof result.gates[0].gateId, 'string')
    assert.equal(result.errorCode, undefined)
    // journal 里无 run/ended（SUSPENDED 非终态）
    const entries = journalLines(harness.storageDir, 'R-T7-PLUGIN-SUSP')
    assert.equal(entries.filter((entry) => entry.event === 'run/ended').length, 0)
    assert.equal(entries.filter((entry) => entry.event === 'gate/opened').length, 1)
    assert.equal(approvalService.calls.length, 1, '同一工具调用内已发出 approval.request')
    assert.equal(approvalService.calls[0].gateId, result.gates[0].gateId)

    // flow_status：gates[]/permTier 回显位/approval 端口
    const journalFile = path.join(harness.storageDir, 'runs', 'R-T7-PLUGIN-SUSP.jsonl')
    const before = await readFile(journalFile)
    const status = await harness.status({ runId: 'R-T7-PLUGIN-SUSP' })
    assert.equal(status.status, 'suspended')
    assert.equal(status.suspended, true)
    assert.deepEqual(status.permTier, { flowTier: 'safe', effectiveNodes: { g: 'safe' }, callerOrigin: 'user' })
    assert.equal(status.ports.approval, true)
    assert.equal(Array.isArray(status.gates), true)
    assert.equal(status.gates.length, 1)
    assert.equal(status.gates[0].expired, false)
    assert.equal(status.gates[0].status, 'open')
    const after = await readFile(journalFile)
    assert.deepEqual(after, before, 'flow_status 读路径不得写 journal（惰性超时只标记）')

    // flow_list：gates 摘要可见
    const listed = await harness.list({})
    assert.equal(listed.runs.length, 1)
    assert.equal(listed.runs[0].status, 'suspended')
    assert.equal(listed.runs[0].gates.length, 1)
    assert.equal(listed.runs[0].gates[0].expired, false)
  } finally {
    await harness.cleanup()
  }
})

test('[T7/tools] flow_resume 缺/伪造 approvalRef → E_GATE_APPROVAL_REQUIRED（工具层原样透出）；gateId 不匹配 → E_GATE_MISMATCH', async () => {
  const port = createApprovalPort({ getService: () => fakeApprovalService({ mode: 'pending' }) })
  const harness = await makeToolsHarness({ ports: { approvalPort: port } })
  try {
    const run = await harness.run({ flow: pluginGateFlow(), runId: 'R-T7-PLUGIN-REF' })
    const gateId = run.gates[0].gateId
    const missing = await harness.resume({ runId: 'R-T7-PLUGIN-REF', gate: { gateId, decision: 'approve' } })
    assert.equal(missing.ok, false)
    assert.equal(missing.error.code, 'E_GATE_APPROVAL_REQUIRED')
    const forged = await harness.resume({ runId: 'R-T7-PLUGIN-REF', gate: { gateId, decision: 'approve', approvalRef: 'APR-FORGED' } })
    assert.equal(forged.ok, false)
    assert.equal(forged.error.code, 'E_GATE_APPROVAL_REQUIRED')
    const mismatch = await harness.resume({ runId: 'R-T7-PLUGIN-REF', gate: { gateId: 'G-NOPE', decision: 'approve', approvalRef: 'APR-X' } })
    assert.equal(mismatch.ok, false)
    assert.equal(mismatch.error.code, 'E_GATE_MISMATCH')
    // 预检失败不落账：仍无 run/ended、gate 仍 open
    const entries = journalLines(harness.storageDir, 'R-T7-PLUGIN-REF')
    assert.equal(entries.filter((entry) => entry.event === 'run/ended').length, 0)
    assert.equal(entries.filter((entry) => entry.event === 'gate/decided').length, 0)
  } finally {
    await harness.cleanup()
  }
})

test('[T7/tools] flow_resume approve/reject-route/amend 三路径（fakeMintPort 提供合法 ref，内核同源）', async () => {
  const port = fakeMintPort({ pendingRef: 'APR-PENDING' })
  const harness = await makeToolsHarness({ ports: { approvalPort: port } })
  try {
    // ① approve → succeeded
    const run1 = await harness.run({ flow: pluginGateFlow(), runId: 'R-T7-PLUGIN-APPROVE' })
    const gateId1 = run1.gates[0].gateId
    port.mint('APR-APPROVE', { gateId: gateId1, decision: 'approve', source: 'human' })
    const approved = await harness.resume({
      runId: 'R-T7-PLUGIN-APPROVE',
      gate: { gateId: gateId1, decision: 'approve', approvalRef: 'APR-APPROVE', rationale: 'ok' },
    })
    assert.equal(approved.status, 'succeeded')
    assert.equal(approved.nodes.find((node) => node.id === 'g').status, 'succeeded')
    const decided = journalLines(harness.storageDir, 'R-T7-PLUGIN-APPROVE').filter((entry) => entry.event === 'gate/decided')
    assert.equal(decided.length, 1)
    assert.equal(decided[0].payload.decisionSource, 'human')
    assert.equal(decided[0].payload.approvalRef, 'APR-APPROVE')
    // 已收口后重复 resume → alreadyCompleted（幂等）
    const repeat = await harness.resume({
      runId: 'R-T7-PLUGIN-APPROVE',
      gate: { gateId: gateId1, decision: 'approve', approvalRef: 'APR-APPROVE' },
    })
    assert.equal(repeat.alreadyCompleted, true)

    // ② reject + onReject route（docs/04 风格节点级 onReject 经 adapter 下传）
    const run2 = await harness.run({ flow: pluginRouteFlow(), runId: 'R-T7-PLUGIN-REJECT' })
    const gateId2 = run2.gates[0].gateId
    port.mint('APR-REJECT', { gateId: gateId2, decision: 'reject', source: 'human' })
    const rejected = await harness.resume({
      runId: 'R-T7-PLUGIN-REJECT',
      gate: { gateId: gateId2, decision: 'reject', approvalRef: 'APR-REJECT' },
    })
    assert.equal(rejected.status, 'succeeded')
    const byId = new Map(rejected.nodes.map((node) => [node.id, node]))
    assert.equal(byId.get('main').status, 'skipped')
    assert.equal(byId.get('fallback').status, 'succeeded')

    // ③ amend + amendVarWhitelist（docs/04 风格 input.amendVarWhitelist / flow.vars）
    const amendFlow = pluginGateFlow({ vars: { draft: 'old' }, amendVarWhitelist: ['vars.draft'] })
    const run3 = await harness.run({ flow: amendFlow, runId: 'R-T7-PLUGIN-AMEND' })
    const gateId3 = run3.gates[0].gateId
    port.mint('APR-AMEND', { gateId: gateId3, decision: 'amend', source: 'human' })
    const amended = await harness.resume({
      runId: 'R-T7-PLUGIN-AMEND',
      gate: { gateId: gateId3, decision: 'amend', approvalRef: 'APR-AMEND', amendVars: { draft: 'new' } },
    })
    assert.equal(amended.status, 'succeeded')
    assert.equal(amended.vars.draft, 'new')
    const varSets = journalLines(harness.storageDir, 'R-T7-PLUGIN-AMEND').filter((entry) => entry.event === 'var/set')
    assert.ok(varSets.some((entry) => entry.payload.name === 'draft' && entry.payload.by === 'approval-channel'))
  } finally {
    await harness.cleanup()
  }
})

test('[T7/tools] 无 approvalPort → human_gate fail-closed E_APPROVAL_UNAVAILABLE（flow_status ports.approval=false）', async () => {
  const harness = await makeToolsHarness({}) // 不注入 approvalPort
  try {
    const result = await harness.run({ flow: pluginGateFlow(), runId: 'R-T7-PLUGIN-NOAPPROVAL' })
    assert.equal(result.status, 'failed')
    assert.equal(result.errorCode, 'E_APPROVAL_UNAVAILABLE')
    const entries = journalLines(harness.storageDir, 'R-T7-PLUGIN-NOAPPROVAL')
    assert.equal(entries.filter((entry) => entry.event === 'gate/opened').length, 0, 'approval 不可用不得打开 gate')
    const status = await harness.status({ runId: 'R-T7-PLUGIN-NOAPPROVAL' })
    assert.equal(status.ports.approval, false)
    assert.equal(status.gates.length, 0)
  } finally {
    await harness.cleanup()
  }
})

test('[T7/tools/惰性超时] gates[].expired 由 flow_status 只读标记（journal 字节不变）；不写 gate/decided', async () => {
  const port = fakeMintPort()
  const harness = await makeToolsHarness({ ports: { approvalPort: port } })
  try {
    const run = await harness.run({ flow: pluginGateFlow({ timeoutMs: 25 }), runId: 'R-T7-PLUGIN-EXPIRED' })
    assert.equal(run.status, 'suspended')
    const journalFile = path.join(harness.storageDir, 'runs', 'R-T7-PLUGIN-EXPIRED.jsonl')
    const before = await readFile(journalFile)
    await new Promise((resolve) => setTimeout(resolve, 80))
    const status = await harness.status({ runId: 'R-T7-PLUGIN-EXPIRED' })
    assert.equal(status.status, 'suspended')
    assert.equal(status.gates[0].expired, true, '读侧应标记 expired:true')
    assert.equal(status.gates[0].status, 'open')
    const after = await readFile(journalFile)
    assert.deepEqual(after, before, '惰性超时读路径不得写 journal')
    const listed = await harness.list({})
    assert.equal(listed.runs[0].gates[0].expired, true, 'flow_list 也只读标记')
    assert.deepEqual(await readFile(journalFile), before, 'flow_list 不得写 journal')
  } finally {
    await harness.cleanup()
  }
})

test('[T7/面板] SUSPENDED 在只读面板投影可见（status=suspended + gates 投影，不被当收口）', async () => {
  const port = fakeMintPort()
  const harness = await makeToolsHarness({ ports: { approvalPort: port } })
  try {
    const run = await harness.run({ flow: pluginGateFlow(), runId: 'R-T7-PANEL' })
    assert.equal(run.status, 'suspended')
    const panelView = createPanelView({
      getEngine: async () => harness.engine,
      config: {},
      log: () => {},
      anchorStore: undefined,
    })
    const storage = {
      root: harness.storageDir,
      rootRealpath: harness.storageDir,
      runCwd: harness.workspace,
      dirname: '.dsh-flow',
      source: 'config',
    }
    const read = await panelView.readRun({ storage, runId: 'R-T7-PANEL' })
    assert.equal(read.ok, true)
    assert.equal(read.view.status, 'suspended', '面板不得把 SUSPENDED 当收口（非 succeeded/failed）')
    assert.equal(read.view.trusted, true, '降级锚点下仍可见（用户决策 A）')
    assert.equal(Array.isArray(read.view.gates), true)
    assert.equal(read.view.gates.length, 1)
    assert.equal(read.view.gates[0].gateId, run.gates[0].gateId)
    assert.equal(read.view.gates[0].nodeId, 'g')
    assert.equal(read.view.gates[0].decision, null)
  } finally {
    await harness.cleanup()
  }
})

// ===================== ③ index.js 装配（approval 服务可选注入） =====================/** 插件装载用的 fake host ctx（与 m1-judge/m1-storage 同形；approval 可选）。 */
function makeHostCtx({ approval } = {}) {
  const tools = new Map()
  const logs = []
  const services = {
    jobs: { start() {} },
    timer: { interval() {} },
  }
  if (approval !== undefined) services.approval = approval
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
      startActivation: async () => {
        throw new Error('unexpected startActivation（gate 流程不应起会话）')
      },
    },
    agents: { get: () => undefined },
    sessionQuery: { readSession: async () => ({}) },
    get: (key) => services[key],
    effect: (fn) => fn(),
    logger: { info: (message) => logs.push(String(message)), warn: (message) => logs.push(String(message)) },
  }
  return { ctx, tools, logs }
}

test('[T7/apply] approval 服务可选注入：有服务 → flow_run gate 流程 SUSPENDED；无服务 → fail-closed；工具面恒 5 件套', async () => {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'm1-t7-apply-'))
  try {
    // ① 有 approval 服务
    {
      const { ctx, tools, logs } = makeHostCtx({ approval: fakeApprovalService({ mode: 'pending', pendingRef: 'APR-APPLY' }) })
      apply(ctx, { engine: 'flow-core', storageDir: path.join(workspace, '.dsh-flow-a'), anchorEnabled: false })
      assert.deepEqual([...tools.keys()].sort(), ['flow_list', 'flow_resume', 'flow_run', 'flow_send', 'flow_status'])
      assert.ok(logs.some((line) => line.includes('approval=on')), '装载日志应回显 approval=on')
      const exec = { agent: { session: { id: 'ses-apply' } }, cwd: workspace, signal: new AbortController().signal }
      const run = await tools.get('flow_run').execute({ flow: pluginGateFlow(), runId: 'R-T7-APPLY-ON' }, exec)
      assert.equal(run.status, 'suspended')
      assert.equal(run.gates.length, 1)
      const status = await tools.get('flow_status').execute({ runId: 'R-T7-APPLY-ON' }, exec)
      assert.equal(status.ports.approval, true)
      assert.equal(status.suspended, true)
    }
    // ② 无 approval 服务 → human_gate fail-closed（工具面不受影响）
    {
      const { ctx, tools, logs } = makeHostCtx({})
      apply(ctx, { engine: 'flow-core', storageDir: path.join(workspace, '.dsh-flow-b'), anchorEnabled: false })
      assert.deepEqual([...tools.keys()].sort(), ['flow_list', 'flow_resume', 'flow_run', 'flow_send', 'flow_status'])
      assert.ok(logs.some((line) => line.includes('approval=off(fail-closed)')), '装载日志应高声告警 fail-closed')
      assert.ok(logs.some((line) => line.includes('human_gate 节点 fail-closed')), '应显式告警不降级自批')
      const exec = { agent: { session: { id: 'ses-apply2' } }, cwd: workspace, signal: new AbortController().signal }
      const run = await tools.get('flow_run').execute({ flow: pluginGateFlow(), runId: 'R-T7-APPLY-OFF' }, exec)
      assert.equal(run.status, 'failed')
      assert.equal(run.errorCode, 'E_APPROVAL_UNAVAILABLE')
      const entries = journalLines(path.join(workspace, '.dsh-flow-b'), 'R-T7-APPLY-OFF')
      assert.equal(entries.filter((entry) => entry.event === 'gate/opened').length, 0)
    }
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})
