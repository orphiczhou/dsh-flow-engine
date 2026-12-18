/**
 * M1/T8 · 插件侧 permTier 接线（docs/04 ADR-012 / docs/08 D7/D7b/D15；docs/11 T8）
 *
 * 覆盖（内核语义矩阵在 flow-core/test/m1-perm.test.js，本文件只验证插件真接线）：
 *  ① flow_run 入口解析 callerOrigin（`exec.agent.session.header`：origin/delegationDepth）；
 *  ② 本插件节点会话索引（`createNodeSessionRegistry` + engine `onNodeSessionSpawned` 钩子）→ callerTier ceiling；
 *  ③ subagent 未解析父 run → 保守 safe；supervisor 不能创建 run（HB-4）；用户会话无 ceiling；
 *  ④ `flow_status.permTier = {flowTier, effectiveNodes, callerOrigin, judgeRoute?}` 回显 + 模型可见首行横幅；
 *  ⑤ run/created.payload.permissions 冻结样例（inline/file source）；E_PERM_DENIED/E_DSL_INVALID 具名直通（A62）；
 *  ⑥ HB-3 路径越界（复用 lib/storage-path.js B1 断言）与 HB-7 工具层直通；E_RUN_EXISTS（A-perm-10）。
 *
 * 纪律：不改既有测试；真机 R-m1-06 不在本任务宣称（归 T13）。
 */

import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { mkdtemp, rm } from 'node:fs/promises'

import { createFlowTools, createNodeSessionRegistry, resolveCallerProvenance } from '../lib/tools.js'
import { resolveRunTarget } from '../lib/storage-path.js'
import * as flowCore from '../flow-core/index.js'

// ===================== 夹具 =====================

const startNode = () => ({ id: 'start', type: 'start', title: 'start' })
const endNode = () => ({ id: 'end', type: 'end', title: 'end', config: { value: { literal: 'done' } } })
const sessionNode = (id) => ({
  id,
  type: 'session',
  title: id,
  config: { executor: 'default' },
  io: { outputs: { out: '@result' } },
})
const gateNode = (id, config = {}) => ({ id, type: 'human_gate', title: id, config: { prompt: `批准 ${id}？`, ...config } })

function linearFlow(options = {}) {
  return {
    id: options.id ?? 't8-plugin-linear',
    title: options.id ?? 't8-plugin-linear',
    dslVersion: '0.1',
    ...(options.permissions !== undefined ? { permissions: options.permissions } : {}),
    ...(options.budgets !== undefined ? { budgets: options.budgets } : {}),
    nodes: [startNode(), sessionNode('s'), endNode()],
    edges: [
      { from: 'start', to: 's' },
      { from: 's', to: 'end' },
    ],
  }
}

function gateFlow(options = {}) {
  const gateConfig = { timeoutMs: options.timeoutMs ?? 3_600_000 }
  for (const key of ['choices', 'onTimeout', 'sideEffects', 'onReject']) {
    if (options[key] !== undefined) gateConfig[key] = options[key]
  }
  return {
    id: options.id ?? 't8-plugin-gate',
    title: options.id ?? 't8-plugin-gate',
    dslVersion: '0.1',
    ...(options.permissions !== undefined ? { permissions: options.permissions } : {}),
    nodes: [startNode(), gateNode('g', gateConfig), endNode()],
    edges: [
      { from: 'start', to: 'g' },
      { from: 'g', to: 'end' },
    ],
  }
}

/** 假 approval 端口（插件 tools 期望内核规范 outcome；唯一 mint 入口语义由 approval-port 单测覆盖）。 */
function fakeApprovalPort(options = {}) {
  const mode = options.mode ?? 'decision'
  const decision = options.decision ?? 'approve'
  const source = options.source ?? 'human'
  const ref = options.ref ?? 'APR-PLUGIN'
  return {
    available: () => true,
    calls: [],
    async request(request) {
      this.calls.push(request)
      if (mode === 'pending') return { kind: 'pending', ref: 'APR-PENDING' }
      return { kind: 'decision', decision, source, ref }
    },
    verifyRef() {
      return { valid: true, source, decision }
    },
  }
}

/**
 * 工具面夹具：真 flow-core 引擎 + createFlowTools（可控 ports/exec session header）。
 */
async function makeHarness(options = {}) {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'm1-t8-plugin-'))
  const storageDir = path.join(workspace, '.dsh-flow')
  const executor = {
    async run(nodeSpec) {
      return { output: { node: nodeSpec.id }, sessionId: `fake:${nodeSpec.id}`, stopReason: 'completed' }
    },
  }
  const coreEngine = flowCore.createEngine({ executor, config: options.engineConfig ?? {} })
  const engine = { ...coreEngine, kind: 'flow-core', verifyJournal: flowCore.verifyJournal, engineInfo: { kind: 'flow-core' } }
  const definitions = createFlowTools({
    engineResolver: { get: async () => engine },
    config: { storageDir, ...(options.config ?? {}) },
    log: () => {},
    ports: options.ports ?? {},
  })
  const tools = new Map(definitions.map((definition) => [definition.name, definition]))
  const session = { id: options.sessionId ?? 'ses-t8', ...(options.sessionHeader !== undefined ? { header: options.sessionHeader } : {}) }
  const exec = { agent: { ...(options.agentExtra ?? {}), session }, cwd: workspace, signal: new AbortController().signal }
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

function journalLines(storageDir, runId) {
  const file = path.join(storageDir, 'runs', `${runId}.jsonl`)
  if (!fs.existsSync(file)) return []
  return fs
    .readFileSync(file, 'utf8')
    .split('\n')
    .filter((line) => line.trim() !== '')
    .map((line) => JSON.parse(line))
}

function runCreatedPayload(storageDir, runId) {
  return journalLines(storageDir, runId).find((entry) => entry.event === 'run/created')?.payload ?? null
}

function firstLine(renderResult) {
  return String(renderResult?.[0]?.text ?? '').split('\n')[0]
}

// ===================== ① 缺省/显式档位回显 =====================

test('[T8/tools] 缺省 safe：flow_run 返回 permTier 对象 + 模型可见首行 [permTier=safe]；run/created 冻结载荷', async () => {
  const harness = await makeHarness()
  try {
    const result = await harness.run({ flow: linearFlow(), runId: 'R-T8-PLUGIN-SAFE' })
    assert.equal(result.ok, true, JSON.stringify(result.error))
    assert.equal(result.status, 'succeeded')
    assert.deepEqual(result.permTier, { flowTier: 'safe', effectiveNodes: {}, callerOrigin: 'user' })
    assert.equal(result.callerOrigin, 'user')
    assert.equal(result.nodes.find((node) => node.id === 's').permTier, 'safe')

    const frozen = runCreatedPayload(harness.storageDir, 'R-T8-PLUGIN-SAFE').permissions
    assert.deepEqual(frozen, {
      flowTier: 'safe',
      effectiveNodes: {},
      relaxed: null,
      tierVersion: 1,
      callerOrigin: 'user',
      source: { kind: 'inline' },
    })

    const rendered = harness.tools.get('flow_run').output.render({}, result)
    assert.equal(firstLine(rendered), '[permTier=safe]', '模型可见文本首行固定档位横幅')
    assert.ok(!rendered[0].text.includes('[object Object]'))
    // flow_status 同源回显
    const status = await harness.status({ runId: 'R-T8-PLUGIN-SAFE' })
    assert.deepEqual(status.permTier, { flowTier: 'safe', effectiveNodes: {}, callerOrigin: 'user' })
  } finally {
    await harness.cleanup()
  }
})

test('[T8/tools] 显式 relaxed + 节点级收紧：flow_status.permTier/nodes[].permTier + [RELAXED] 首行横幅', async () => {
  const harness = await makeHarness({ ports: { approvalPort: fakeApprovalPort({ decision: 'approve', source: 'human' }) } })
  try {
    const flow = gateFlow({
      permissions: { tier: 'relaxed', nodes: { g: { tier: 'safe' } }, relaxed: { retry: { maxMultiplier: 2 } } },
      onTimeout: 'fail',
    })
    const result = await harness.run({ flow, runId: 'R-T8-PLUGIN-RELAXED' })
    assert.equal(result.ok, true, JSON.stringify(result.error))
    assert.deepEqual(result.permTier, { flowTier: 'relaxed', effectiveNodes: { g: 'safe' }, callerOrigin: 'user' })

    const rendered = harness.tools.get('flow_run').output.render({}, result)
    assert.equal(firstLine(rendered), '[RELAXED] [permTier=relaxed]')

    const status = await harness.status({ runId: 'R-T8-PLUGIN-RELAXED' })
    assert.equal(status.permTier.flowTier, 'relaxed')
    assert.deepEqual(status.permTier.effectiveNodes, { g: 'safe' })
    assert.equal(status.callerOrigin, 'user')
    assert.equal(status.nodes.find((node) => node.id === 'g').permTier, 'safe')
    const frozen = runCreatedPayload(harness.storageDir, 'R-T8-PLUGIN-RELAXED').permissions
    assert.equal(frozen.flowTier, 'relaxed')
    assert.deepEqual(frozen.effectiveNodes, { g: 'safe' })
    assert.deepEqual(frozen.relaxed, { retry: { maxMultiplier: 2 } })
  } finally {
    await harness.cleanup()
  }
})

test('[T8/tools] flow_status.permTier 携带 judgeRoute（配置时）；未配置时省略该键', async () => {
  const withRoute = await makeHarness({ engineConfig: { judgeRoute: { model: 'judge-x' } } })
  try {
    const result = await withRoute.run({ flow: linearFlow(), runId: 'R-T8-PLUGIN-ROUTE' })
    assert.equal(result.ok, true, JSON.stringify(result.error))
    const status = await withRoute.status({ runId: 'R-T8-PLUGIN-ROUTE' })
    assert.deepEqual(status.permTier.judgeRoute, { model: 'judge-x' })
  } finally {
    await withRoute.cleanup()
  }
  const without = await makeHarness()
  try {
    await without.run({ flow: linearFlow(), runId: 'R-T8-PLUGIN-NOROUTE' })
    const status = await without.status({ runId: 'R-T8-PLUGIN-NOROUTE' })
    assert.equal(Object.prototype.hasOwnProperty.call(status.permTier, 'judgeRoute'), false)
  } finally {
    await without.cleanup()
  }
})

// ===================== ② callerOrigin ceiling =====================

test('[T8/callerOrigin] 用户会话（header.delegationDepth=0）无 ceiling：声明 relaxed 生效', async () => {
  const harness = await makeHarness({
    sessionHeader: { delegationDepth: 0 },
    ports: { approvalPort: fakeApprovalPort({ decision: 'approve', source: 'human' }) },
  })
  try {
    const result = await harness.run({ flow: gateFlow({ permissions: { tier: 'relaxed' }, onTimeout: 'fail' }), runId: 'R-T8-USER' })
    assert.equal(result.ok, true, JSON.stringify(result.error))
    assert.equal(result.permTier.flowTier, 'relaxed')
    assert.equal(runCreatedPayload(harness.storageDir, 'R-T8-USER').permissions.callerOrigin, 'user')
  } finally {
    await harness.cleanup()
  }
})

test('[T8/callerOrigin/A-perm-12] subagent 未解析父 run → 保守 safe（声明 relaxed 被 min 压到 safe）', async () => {
  const harness = await makeHarness({
    sessionHeader: { origin: 'subagent', delegationDepth: 1 },
    ports: { approvalPort: fakeApprovalPort({ decision: 'approve', source: 'human' }) },
  })
  try {
    const result = await harness.run({ flow: gateFlow({ permissions: { tier: 'relaxed' }, onTimeout: 'fail' }), runId: 'R-T8-SUBAGENT' })
    assert.equal(result.ok, true, JSON.stringify(result.error))
    assert.equal(result.permTier.flowTier, 'safe', 'subagent 未解析父 run 不得 relaxed')
    assert.equal(result.permTier.callerOrigin, 'subagent')
    const frozen = runCreatedPayload(harness.storageDir, 'R-T8-SUBAGENT').permissions
    assert.equal(frozen.flowTier, 'safe')
    assert.equal(frozen.callerOrigin, 'subagent')
    assert.equal(frozen.relaxed, null)
  } finally {
    await harness.cleanup()
  }
})

test('[T8/callerOrigin] supervisor 不能创建 run → E_PERM_DENIED（HB-4，具名直通）；零 journal', async () => {
  const harness = await makeHarness({ sessionHeader: { origin: 'supervisor' } })
  try {
    const result = await harness.run({ flow: linearFlow(), runId: 'R-T8-SUPERVISOR' })
    assert.equal(result.ok, false)
    assert.equal(result.error.code, 'E_PERM_DENIED')
    assert.equal(result.error.hb, 'HB-4')
    assert.equal(fs.existsSync(path.join(harness.storageDir, 'runs', 'R-T8-SUPERVISOR.jsonl')), false, '拒绝发生在任何 journal 之前')
  } finally {
    await harness.cleanup()
  }
})

test('[T8/callerOrigin] 节点会话索引：注册/命中父 run 档位/清理 + 未命中 subagent 保守 safe（unit）', () => {
  const registry = createNodeSessionRegistry()
  const subagentExec = { agent: { session: { id: 'ses-child', header: { origin: 'subagent', delegationDepth: 1 } } } }
  const userExec = { agent: { session: { id: 'ses-user', header: { delegationDepth: 0 } } } }

  // 未注册：subagent → callerTier=safe；user → null（无 ceiling）
  assert.deepEqual(resolveCallerProvenance(subagentExec, registry), {
    origin: 'subagent',
    supervisor: false,
    sessionId: 'ses-child',
    callerTier: 'safe',
    owningRunId: null,
  })
  assert.equal(resolveCallerProvenance(userExec, registry).callerTier, null)

  // 父 run=relaxed 的节点会话注册 → callerTier=relaxed（允许子 run 声明 relaxed）
  registry.onSpawned({ runId: 'R-parent', nodeId: 'n1', attempt: 1, sessionId: 'ses-child', tier: 'relaxed' })
  const hit = resolveCallerProvenance(subagentExec, registry)
  assert.equal(hit.callerTier, 'relaxed')
  assert.equal(hit.owningRunId, 'R-parent')
  assert.equal(registry.resolve('ses-child').runId, 'R-parent')

  // 父 run=safe：即使注册也 safe
  registry.onSpawned({ runId: 'R-parent-safe', nodeId: 'n2', attempt: 1, sessionId: 'ses-child-2', tier: 'safe' })
  const safeHit = resolveCallerProvenance(
    { agent: { session: { id: 'ses-child-2', header: { origin: 'subagent', delegationDepth: 1 } } } },
    registry,
  )
  assert.equal(safeHit.callerTier, 'safe')

  // 清理后回到保守 safe
  registry.cleanup('R-parent')
  assert.equal(registry.resolve('ses-child'), null)
  assert.equal(resolveCallerProvenance(subagentExec, registry).callerTier, 'safe')
})

test('[T8/callerOrigin] 端到端：引擎 onNodeSessionSpawned 钩子携带 runId/父 run 档位（插件索引数据源）', async () => {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'm1-t8-nested-'))
  try {
    /** @type {Array<any>} */
    const spawned = []
    const childSessionId = 'ses-node-child'
    const executor = {
      async run(_nodeSpec, _input, scope) {
        // 模拟 DSH：spawn 出子会话（引擎→插件 onNodeSessionSpawned 钩子的真实来源）
        if (typeof scope?.onSpawn === 'function') await scope.onSpawn(childSessionId)
        return { output: { ok: 1 }, sessionId: childSessionId, stopReason: 'completed' }
      },
    }
    const engine = flowCore.createEngine({ executor, config: { storageDir: path.join(workspace, '.flow-runs') } })
    // 父 run 声明 relaxed + callerOrigin=user → 冻结 relaxed；spawn 钩子逐节点上报父 run 生效档
    const parent = await engine.run({
      flow: linearFlow({ permissions: { tier: 'relaxed' } }),
      runId: 'R-T8-NESTED-PARENT',
      callerOrigin: 'user',
      onNodeSessionSpawned: (info) => spawned.push(info),
    })
    assert.equal(parent.status, 'succeeded', JSON.stringify(parent.error))
    assert.equal(parent.permTier.flowTier, 'relaxed')
    assert.equal(spawned.length, 1, '每个节点会话 spawn 恰一次钩子')
    assert.deepEqual(spawned[0], {
      runId: 'R-T8-NESTED-PARENT',
      nodeId: 's',
      attempt: 1,
      sessionId: childSessionId,
      tier: 'relaxed',
    })
    // 父 run=safe 时钩子上报 safe（索引据此给子 run 保守 ceiling）
    const safeSpawned = []
    const safeParent = await engine.run({
      flow: linearFlow({ permissions: { tier: 'relaxed' } }),
      runId: 'R-T8-NESTED-SAFE-PARENT',
      callerOrigin: 'subagent',
      callerTier: 'safe',
      onNodeSessionSpawned: (info) => safeSpawned.push(info),
    })
    assert.equal(safeParent.permTier.flowTier, 'safe')
    assert.equal(safeSpawned[0].tier, 'safe')
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})

// ===================== ③ 错误码直通 / HB-7 / HB-3 =====================

test('[T8/A62] safe 档声明 onTimeout:approve → E_DSL_INVALID 具名直通（不包 E_INTERNAL）；零 journal', async () => {
  const harness = await makeHarness()
  try {
    const result = await harness.run({ flow: gateFlow({ onTimeout: 'approve' }), runId: 'R-T8-BAD-GATE' })
    assert.equal(result.ok, false)
    assert.equal(result.error.code, 'E_DSL_INVALID')
    assert.ok(Array.isArray(result.error.violations) || Array.isArray(result.error.details?.violations))
    assert.equal(fs.existsSync(path.join(harness.storageDir, 'runs', 'R-T8-BAD-GATE.jsonl')), false)
  } finally {
    await harness.cleanup()
  }
})

test('[T8/HB-7/A-perm-15] 工具层直通 E_FLOW_BUDGET_INVALID（声明超硬帽不静默钳）', async () => {
  const harness = await makeHarness()
  try {
    // 2026-12-15 D-07：硬帽上调后超帽表同步（maxRunMs 3_600_000→14_400_001、maxNodes 64→65、maxConcurrency 4→6）。
    for (const [budgets, runId] of [
      [{ maxRunMs: 14_400_001 }, 'R-T8-HB7-RUN'],
      [{ maxNodes: 65 }, 'R-T8-HB7-NODES'],
      [{ maxRetriesTotal: 20 }, 'R-T8-HB7-RETRY'],
      [{ maxConcurrency: 6 }, 'R-T8-HB7-CONC'],
    ]) {
      const result = await harness.run({ flow: linearFlow({ budgets }), runId })
      assert.equal(result.ok, false, `${runId} 应拒绝`)
      assert.equal(result.error.code, 'E_FLOW_BUDGET_INVALID', `${runId} 错误码`)
    }
  } finally {
    await harness.cleanup()
  }
})

test('[T8/HB-3/A-perm-11] 路径越界：恶意 runId → E_INVALID_ARGUMENT/E_PATH_ESCAPE；大小写折叠冲突拒；目录外 0 文件', async () => {
  const harness = await makeHarness()
  try {
    const root = path.resolve(harness.storageDir)
    // 先落一个合法 run，供大小写折叠冲突断言（NTFS/APFS 语义）
    const seeded = await harness.run({ flow: linearFlow(), runId: 'R-abc' })
    assert.equal(seeded.ok, true, JSON.stringify(seeded.error))
    const malicious = ['../escape', '..\\escape', 'a/b', 'a\\b', '', 'a'.repeat(65), 'R A?B']
    for (const runId of malicious) {
      const targets = resolveRunTarget({ root, runId, create: false })
      assert.equal(targets.ok, false, `恶意 runId ${JSON.stringify(runId)} 应拒绝`)
      assert.ok(['E_INVALID_ARGUMENT', 'E_PATH_ESCAPE'].includes(targets.error.code), `${runId} → ${targets.error.code}`)
    }
    // 大小写折叠冲突（R-abc 已存在 → R-ABC 视为同一 runId）
    const caseConflict = resolveRunTarget({ root, runId: 'R-ABC', create: true })
    assert.equal(caseConflict.ok, false)
    assert.equal(caseConflict.error.code, 'E_RUN_ID_CASE_CONFLICT')
    // 工具层：恶意 runId 直接拒，且不创建 storage 根之外的文件
    const outside = path.join(path.dirname(root), 'escape.jsonl')
    const result = await harness.run({ flow: linearFlow(), runId: '../escape' })
    assert.equal(result.ok, false)
    assert.ok(['E_INVALID_ARGUMENT', 'E_PATH_ESCAPE'].includes(result.error.code))
    assert.equal(fs.existsSync(outside), false)
  } finally {
    await harness.cleanup()
  }
})

test('[T8/A-perm-10] 同 runId 二次 flow_run → E_RUN_EXISTS（禁止 append 复用）', async () => {
  const harness = await makeHarness()
  try {
    const first = await harness.run({ flow: linearFlow(), runId: 'R-T8-EXISTS-PLUGIN' })
    assert.equal(first.ok, true, JSON.stringify(first.error))
    const second = await harness.run({ flow: linearFlow(), runId: 'R-T8-EXISTS-PLUGIN' })
    assert.equal(second.ok, false)
    assert.equal(second.error.code, 'E_RUN_EXISTS')
  } finally {
    await harness.cleanup()
  }
})

// ===================== ④ file source 冻结 / 运行期不变 =====================

test('[T8/A47.2] flowPath（file source）：run/created.payload.permissions.source={kind:file,sha256}', async () => {
  const harness = await makeHarness()
  try {
    const flowFile = path.join(harness.workspace, 'flow.json')
    await fs.promises.writeFile(flowFile, JSON.stringify(linearFlow({ permissions: { tier: 'relaxed' } })), 'utf8')
    const result = await harness.run({ flowPath: flowFile, runId: 'R-T8-FILE' })
    assert.equal(result.ok, true, JSON.stringify(result.error))
    const frozen = runCreatedPayload(harness.storageDir, 'R-T8-FILE').permissions
    assert.equal(frozen.source.kind, 'file')
    assert.equal(frozen.source.sha256.length, 64)
    assert.equal(frozen.flowTier, 'relaxed')
  } finally {
    await harness.cleanup()
  }
})

test('[T8/A47.2] 运行期不可变：resume 已收口 run → permTier 不变；flow_status 读路径不写 journal', async () => {
  const harness = await makeHarness({ ports: { approvalPort: fakeApprovalPort({ decision: 'approve', source: 'human' }) } })
  try {
    const run = await harness.run({
      flow: gateFlow({ permissions: { tier: 'relaxed' }, onTimeout: 'fail' }),
      runId: 'R-T8-IMMUTABLE',
    })
    assert.equal(run.ok, true, JSON.stringify(run.error))
    const before = journalLines(harness.storageDir, 'R-T8-IMMUTABLE').length
    const resumed = await harness.resume({ runId: 'R-T8-IMMUTABLE' })
    assert.equal(resumed.alreadyCompleted, true)
    assert.equal(resumed.permTier.flowTier, 'relaxed')
    const after = journalLines(harness.storageDir, 'R-T8-IMMUTABLE').length
    const status = await harness.status({ runId: 'R-T8-IMMUTABLE' })
    assert.equal(status.permTier.flowTier, 'relaxed')
    const afterStatus = journalLines(harness.storageDir, 'R-T8-IMMUTABLE').length
    assert.equal(afterStatus, after, 'flow_status 读路径不得写 journal')
    assert.ok(after >= before)
  } finally {
    await harness.cleanup()
  }
})

// ===================== ⑤ 事件留痕（插件端 run 级） =====================

test('[T8/A47.2] perm 留痕事件：flow_run 落 perm/tier-resolved（流程级 1 条；显式声明时含受控节点）', async () => {
  const harness = await makeHarness({ ports: { approvalPort: fakeApprovalPort({ decision: 'approve', source: 'human' }) } })
  try {
    await harness.run({ flow: gateFlow({ permissions: { tier: 'relaxed' } }), runId: 'R-T8-EVENTS' })
    const entries = journalLines(harness.storageDir, 'R-T8-EVENTS')
    const resolved = entries.filter((entry) => entry.event === 'perm/tier-resolved')
    assert.equal(resolved.length, 2)
    assert.ok(resolved.some((entry) => entry.payload.scope === 'flow'))
    assert.ok(resolved.some((entry) => entry.payload.scope === 'node' && entry.payload.nodeId === 'g'))
    // 同序（v2）记录：perm 事件 cls=9
    for (const entry of resolved) assert.equal(entry.order?.cls, 9)
  } finally {
    await harness.cleanup()
  }
})
