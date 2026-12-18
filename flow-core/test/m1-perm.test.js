/**
 * M1/T8 · permTier 两档（docs/04 ADR-012 / §3.12 / §18.10-D15；docs/08 D7/D7b/D15 / FR-8.3；docs/11 T8）
 *
 * 覆盖：
 *  - A47.1 解析：缺省 safe；flowTier=relaxed + 节点级收紧生效；flowTier=safe 时节点 relaxed 恒 safe（min）；
 *  - A47.2 回显/留痕：run/created.payload.permissions 冻结载荷形状 + replay 读回 + 运行期不可变；run/ended.stats；
 *  - A47.3 天花板：callerOrigin=subagent 未解析父 run → 保守 safe；callerTier min；用户/unknown 无 ceiling；
 *  - A47.4 非法值：tier 变体/未知键/双键位/非受控节点覆盖/relaxed 子块 → 编译期 E_DSL_INVALID（一次列全）；
 *  - A48.1–A48.7 HB-1..7 独立负向（safe 与 relaxed 下均拒且留痕）；
 *  - D15 两条唯一可观察差异：human_gate 超时自动裁决 + retry 上限 ×2（仍受总预算硬帽）；
 *  - A-perm-12 ceiling / A-perm-14 下限与副作用 / A-perm-15 预算硬帽（A-perm-9/10/11/13/16 见 T4/T7 证据映射）。
 *
 * 说明：本文件只新增用例，不改既有测试（AGENTS.md §7）。
 */
import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

import {
  DEFAULT_BUDGETS,
  ERROR_CODES,
  FlowEngine,
  HB7_HARD_CAPS,
  JOURNAL_EVENT,
  VirtualClock,
  createEngine,
  createMemoryJournal,
  effectiveRetryMax,
  forcedSafePermissions,
  hashFlow,
  isPermTier,
  minTier,
  nodeTierOf,
  permissionView,
  policyAutoTimeoutFloor,
  readFrozenPermissions,
  replayJournal,
  resolvePermissions,
  validateFlowDefinition,
  validatePermissionsDsl,
  verifyJournal,
  JournalWriter,
  readJournal,
} from '../index.js'

const NODE = JOURNAL_EVENT

// ===================== 夹具 =====================

function tempDir(prefix = 'm1-t8-perm-') {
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
const endNode = (value = 'done') => ({ id: 'end', type: 'end', title: 'end', config: { value: { literal: value } } })
const codeNode = (id, value) => ({ id, type: 'code', title: id, config: { expr: { literal: value } } })
const sessionNode = (id) => ({
  id,
  type: 'session',
  title: id,
  config: { executor: 'default' },
  io: { outputs: { out: '@result' } },
})
const gateNode = (id, config = {}) => ({ id, type: 'human_gate', title: id, config: { prompt: `批准 ${id}？`, ...config } })
const judgeNode = (id, config = {}) => ({ id, type: 'judge', title: id, config: { choices: ['pass', 'fail'], ...config } })

/**
 * 最小线性流程：start → s → end（可覆写 nodes/edges/permissions/budgets）。
 * @param {Record<string, any>} [options]
 */
function linearFlow(options = {}) {
  const nodes = options.nodes ?? [startNode(), sessionNode('s'), endNode()]
  const edges = options.edges ?? [
    { from: 'start', to: 's' },
    { from: 's', to: 'end' },
  ]
  return {
    id: options.id ?? 't8-linear',
    title: options.id ?? 't8-linear',
    dslVersion: '0.1',
    ...(options.variables !== undefined ? { variables: options.variables } : {}),
    ...(options.permissions !== undefined ? { permissions: options.permissions } : {}),
    ...(options.budgets !== undefined ? { budgets: options.budgets } : {}),
    ...(options.defaults !== undefined ? { defaults: options.defaults } : {}),
    nodes,
    edges,
  }
}

/** 最小 gate 流程：start → g → end。 */
function gateFlow(options = {}) {
  const gateConfig = { timeoutMs: options.timeoutMs ?? 3_600_000 }
  for (const key of ['choices', 'onReject', 'onTimeout', 'amendVarWhitelist', 'sideEffects']) {
    if (options[key] !== undefined) gateConfig[key] = options[key]
  }
  return {
    id: options.id ?? 't8-gate',
    title: options.id ?? 't8-gate',
    dslVersion: '0.1',
    ...(options.permissions !== undefined ? { permissions: options.permissions } : {}),
    ...(options.budgets !== undefined ? { budgets: options.budgets } : {}),
    nodes: [startNode(), gateNode('g', gateConfig), endNode()],
    edges: [
      { from: 'start', to: 'g' },
      { from: 'g', to: 'end' },
    ],
  }
}

/** 记录调用次数的执行器；`fn` 可抛错/返回自定义结果。 */
function recordingExecutor(fn) {
  const calls = []
  return {
    calls,
    async run(args) {
      calls.push(args)
      if (typeof fn === 'function') return fn(args, calls)
      return { output: { node: args.node.id, attempt: args.attempt ?? calls.length }, sessionId: `fake:${args.node.id}`, stopReason: 'completed' }
    },
  }
}

function compiled(def) {
  const { flow, graph } = validateFlowDefinition(def)
  return { flow, graph, rawDsl: def }
}

/**
 * 跑一个 flow；默认 memory journal + VirtualClock。
 * @param {Record<string, any>} def
 * @param {Record<string, any>} [options]
 */
async function runDef(def, options = {}) {
  const input = options.compiledInput ?? compiled(def)
  const clock = options.clock ?? new VirtualClock(1000, { stepMs: 0 })
  const executor = options.executor ?? recordingExecutor()
  const engine = options.engine ?? new FlowEngine({ executors: { default: executor, session: executor }, clock, ...(options.engineOptions ?? {}) })
  const runId = options.runId ?? 'R-T8-1'
  const journal = options.journal ?? createMemoryJournal({ runId, recordVersion: 2, now: () => clock.now() })
  /** @type {any} */
  const request = { runId, journal }
  for (const key of ['callerTier', 'callerOrigin', 'flowSource', 'approvalPort', 'hooks']) {
    if (options[key] !== undefined) request[key] = options[key]
  }
  const result = await engine.run(input, request)
  return { result, engine, executor, clock, journal, entries: journal.snapshot(), input, runId }
}

async function resumeHarness(harness, options = {}) {
  /** @type {any} */
  const request = options.journal !== undefined ? { journal: options.journal } : { journal: harness.journal }
  for (const key of ['gate', 'approvalPort', 'hooks', 'callerTier', 'permissions', 'tier']) {
    if (options[key] !== undefined) request[key] = options[key]
  }
  return harness.engine.resume(harness.input, options.runId ?? harness.runId, request)
}

/** 假 approval 端口（T7 同形；仅测试所需最小面）。 */
function fakeApprovalPort(options = {}) {
  const mode = options.mode ?? 'decision'
  const decision = options.decision ?? 'approve'
  const source = options.source ?? 'human'
  const ref = options.ref ?? 'APR-1'
  const pendingRef = options.pendingRef ?? 'APR-PENDING'
  const issued = new Map()
  return {
    available: () => true,
    calls: [],
    issued,
    async request(request) {
      this.calls.push(request)
      if (mode === 'pending') return { kind: 'pending', ref: pendingRef }
      if (mode === 'timeout') return { kind: 'timeout' }
      issued.set(ref, { gateId: request.gateId, nodeId: request.nodeId, decision, source })
      return { kind: 'decision', decision, source, ref }
    },
    mint(key, value) {
      issued.set(key, value)
    },
    verifyRef({ ref: queried, gateId, decision: queriedDecision }) {
      const found = issued.get(queried)
      if (found === undefined) return { valid: false, reason: 'forged ref' }
      if (found.gateId !== gateId) return { valid: false, reason: 'gate mismatch' }
      return { valid: true, source: found.source, decision: found.decision ?? queriedDecision }
    },
  }
}

function violationCodes(error) {
  return (error?.details?.violations ?? []).map((violation) => violation.code)
}

function expectDslInvalid(fn, expectedCode) {
  assert.throws(fn, (error) => {
    assert.equal(error.code, ERROR_CODES.E_DSL_INVALID)
    if (expectedCode !== undefined) {
      assert.ok(
        violationCodes(error).includes(expectedCode),
        `violations=${JSON.stringify(violationCodes(error))} 应包含 ${expectedCode}`,
      )
    }
    return true
  })
}

function expectBudgetInvalid(fn, expectedPath) {
  assert.throws(fn, (error) => {
    assert.equal(error.code, ERROR_CODES.E_FLOW_BUDGET_INVALID)
    if (expectedPath !== undefined) {
      const paths = (error.details?.violations ?? []).map((violation) => violation.path)
      assert.ok(paths.includes(expectedPath), `violations=${JSON.stringify(paths)} 应包含 ${expectedPath}`)
    }
    return true
  })
}

function codeOnly(file) {
  return fs
    .readFileSync(file, 'utf8')
    .replace(/\/\*[\s\S]*?\*\//g, '')
    .replace(/(^|[^:])\/\/[^\n]*/g, '$1')
}

const CORE_ROOT = fileURLToPath(new URL('..', import.meta.url))
const PLUGIN_ROOT = fileURLToPath(new URL('../..', import.meta.url))

function listSourceFiles(root) {
  const files = []
  const src = path.join(root, 'src')
  if (fs.existsSync(src)) {
    for (const name of fs.readdirSync(src)) if (name.endsWith('.js')) files.push(path.join(src, name))
  }
  return files
}

function runCreatedPayload(entries) {
  const created = entries.find((entry) => entry.event === NODE.RUN_CREATED)
  return created?.payload ?? null
}

function entriesOf(entries, event) {
  return entries.filter((entry) => entry.event === event)
}

// ===================== A47.1 解析 =====================

test('[A47.1] 缺省 safe：未声明 permissions → 冻结载荷 flowTier=safe/effectiveNodes={}/callerOrigin=unknown', async () => {
  const def = linearFlow()
  const compiledDef = compiled(def)
  assert.equal(compiledDef.flow.permissions, undefined, '未声明 permissions 时编译产物保持无权限块（flowHash 兼容）')

  const { result, entries } = await runDef(def)
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.deepEqual(result.permTier, { flowTier: 'safe', effectiveNodes: {}, callerOrigin: 'unknown' })
  assert.equal(result.callerOrigin, 'unknown')
  assert.equal(result.permissions.flowTier, 'safe')
  assert.equal(result.permissions.tierVersion, 1)
  assert.deepEqual(result.permissions.source, { kind: 'inline' })

  const frozen = runCreatedPayload(entries).permissions
  assert.deepEqual(frozen, {
    flowTier: 'safe',
    effectiveNodes: {},
    relaxed: null,
    tierVersion: 1,
    callerOrigin: 'unknown',
    source: { kind: 'inline' },
  })
  // nodes[].permTier：非受控节点 = 流程级
  assert.equal(result.nodes.s.permTier, 'safe')
  assert.equal(result.nodes.end.permTier, 'safe')
  // run/ended.stats.permTier 汇总
  const ended = entries.find((entry) => entry.event === NODE.RUN_ENDED)
  assert.equal(ended.payload.stats.permTier, 'safe')
  // 未声明 permissions 时仅流程级 perm/tier-resolved（节点级逐条事件只在显式声明时落账，见 evidence 口径）
  const resolved = entriesOf(entries, NODE.PERM_TIER_RESOLVED)
  assert.equal(resolved.length, 1)
  assert.equal(resolved[0].payload.scope, 'flow')
  assert.equal(resolved[0].payload.source, 'default')
})

test('[A47.1] flowTier=relaxed + 节点级覆盖生效：流程级事件 + 每个受控节点一条 perm/tier-resolved', async () => {
  const def = gateFlow({ permissions: { tier: 'relaxed', relaxed: { humanGate: { minTimeoutMs: 30_000 } } } })
  const { flow } = validateFlowDefinition(def)
  assert.equal(flow.permissions.tier, 'relaxed')
  assert.deepEqual(flow.permissions.relaxed, { humanGate: { minTimeoutMs: 30_000 } })

  const { result, entries } = await runDef(def, { approvalPort: fakeApprovalPort({ decision: 'approve', source: 'human' }) })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(result.permTier.flowTier, 'relaxed')
  assert.deepEqual(result.permTier.effectiveNodes, { g: 'relaxed' })
  assert.equal(result.nodes.g.permTier, 'relaxed')

  const frozen = runCreatedPayload(entries).permissions
  assert.equal(frozen.flowTier, 'relaxed')
  assert.deepEqual(frozen.effectiveNodes, { g: 'relaxed' })
  assert.deepEqual(frozen.relaxed, { humanGate: { minTimeoutMs: 30_000 } })

  const resolved = entriesOf(entries, NODE.PERM_TIER_RESOLVED)
  assert.equal(resolved.length, 2, '流程级 1 条 + 受控节点 1 条')
  const flowLevel = resolved.find((entry) => entry.payload.scope === 'flow')
  const nodeLevel = resolved.find((entry) => entry.payload.scope === 'node')
  assert.equal(flowLevel.payload.tier, 'relaxed')
  assert.equal(flowLevel.payload.effectiveTier, 'relaxed')
  assert.equal(flowLevel.payload.source, 'flow')
  assert.equal(nodeLevel.payload.nodeId, 'g')
  assert.equal(nodeLevel.payload.effectiveTier, 'relaxed')
  assert.equal(nodeLevel.payload.source, 'node')
  assert.equal(nodeLevel.payload.tierVersion, 1)
})

test('[A47.1] 节点级只能收紧：flow=relaxed + node=safe → effectiveNodes.g=safe；flow=safe + node=relaxed → 恒 safe', async () => {
  const relaxedWithSafeNode = gateFlow({
    permissions: { tier: 'relaxed', nodes: { g: { tier: 'safe' } } },
  })
  const run = await runDef(relaxedWithSafeNode, { approvalPort: fakeApprovalPort({ decision: 'approve', source: 'human' }) })
  assert.equal(run.result.status, 'succeeded', JSON.stringify(run.result.error))
  assert.equal(run.result.permTier.flowTier, 'relaxed')
  assert.deepEqual(run.result.permTier.effectiveNodes, { g: 'safe' })
  assert.equal(run.result.nodes.g.permTier, 'safe')

  const safeWithRelaxedNode = gateFlow({ permissions: { tier: 'safe', nodes: { g: { tier: 'relaxed' } } } })
  const { flow } = validateFlowDefinition(safeWithRelaxedNode)
  assert.equal(flow.permissions.tier, 'safe')
  assert.deepEqual(flow.permissions.nodes, { g: { tier: 'safe' } }, 'min(safe, relaxed)=safe（节点不得向上放宽）')
  const safeRun = await runDef(safeWithRelaxedNode, { approvalPort: fakeApprovalPort({ decision: 'approve', source: 'human' }) })
  assert.equal(safeRun.result.permTier.flowTier, 'safe')
  assert.deepEqual(safeRun.result.permTier.effectiveNodes, { g: 'safe' })
})

test('[A47.1/A47.4] 节点级覆盖只允许受控节点（judge|human_gate|supervisor）；session/code/不存在节点 → PERM_NODE_TYPE_INVALID', () => {
  expectDslInvalid(
    () => validateFlowDefinition(linearFlow({ permissions: { tier: 'relaxed', nodes: { s: { tier: 'safe' } } } })),
    'PERM_NODE_TYPE_INVALID',
  )
  expectDslInvalid(
    () => validateFlowDefinition(linearFlow({ permissions: { tier: 'relaxed', nodes: { ghost: { tier: 'safe' } } } })),
    'PERM_NODE_TYPE_INVALID',
  )
  // 受控节点允许
  const judgeFlow = linearFlow({
    permissions: { tier: 'relaxed', nodes: { j: { tier: 'safe' } } },
    nodes: [startNode(), judgeNode('j'), endNode()],
    edges: [
      { from: 'start', to: 'j' },
      { from: 'j', to: 'end' },
    ],
  })
  assert.doesNotThrow(() => validateFlowDefinition(judgeFlow))
})

// ===================== A47.2 回显 / 留痕 =====================

test('[A47.2] 冻结载荷三处留痕：run/created.payload.permissions + replay 读回 + result.permTier；source=file 带 sha256', async () => {
  const def = gateFlow({ permissions: { tier: 'relaxed', relaxed: { retry: { maxMultiplier: 2 } } } })
  const { result, entries } = await runDef(def, {
    callerOrigin: 'subagent',
    callerTier: 'relaxed',
    flowSource: { kind: 'file', realPath: 'C:/flows/x.json', sha256: 'a'.repeat(64), sizeBytes: 10 },
    approvalPort: fakeApprovalPort({ decision: 'approve', source: 'human' }),
  })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  const frozen = runCreatedPayload(entries).permissions
  assert.deepEqual(frozen.source, { kind: 'file', sha256: 'a'.repeat(64) }, 'source 只冻结 kind+sha256（不落 realPath）')
  assert.equal(frozen.callerOrigin, 'subagent')

  const replay = replayJournal(entries)
  assert.deepEqual(replay.permissions, frozen, 'fold 读回与冻结载荷一致')
  assert.equal(replay.permTierFallback, null)
  assert.deepEqual(result.permTier, { flowTier: 'relaxed', effectiveNodes: { g: 'relaxed' }, callerOrigin: 'subagent' })
  assert.deepEqual(permissionView(frozen), result.permTier)
})

test('[A47.2] 运行期不可变（HB-4）：resume 携带 callerTier/permissions/tier 覆盖 → E_PERM_DENIED 且 journal 零新增', async () => {
  const harness = await runDef(gateFlow({ permissions: { tier: 'relaxed' } }), {
    callerTier: 'relaxed',
    approvalPort: fakeApprovalPort({ decision: 'approve', source: 'human' }),
  })
  assert.equal(harness.result.status, 'succeeded')
  const before = harness.journal.snapshot().length
  for (const override of [{ callerTier: 'relaxed' }, { permissions: { tier: 'relaxed' } }, { tier: 'relaxed' }]) {
    await assert.rejects(
      () => resumeHarness(harness, override),
      (error) => {
        assert.equal(error.code, ERROR_CODES.E_PERM_DENIED)
        assert.equal(error.details.hb, 'HB-4')
        return true
      },
    )
  }
  assert.equal(harness.journal.snapshot().length, before, '拒绝必须发生在任何 journal 写入之前')
  // run/created 冻结载荷仍是首次创建的值
  assert.equal(runCreatedPayload(harness.entries).permissions.flowTier, 'relaxed')
})

test('[A47.2] flow_status 同源投影：createEngine.status() 回显 permTier 形状 {flowTier,effectiveNodes,callerOrigin}', async () => {
  const dir = tempDir()
  try {
    const engine = createEngine({
      executor: recordingExecutor(),
      config: { storageDir: dir },
    })
    const snapshot = await engine.run({
      flow: gateFlow({ permissions: { tier: 'relaxed', nodes: { g: { tier: 'safe' } } }, onTimeout: 'fail' }),
      runId: 'R-T8-STATUS',
      approvalPort: fakeApprovalPort({ decision: 'approve', source: 'human' }),
    })
    assert.equal(snapshot.status, 'succeeded', JSON.stringify(snapshot.error))
    const status = await engine.status({ runId: 'R-T8-STATUS' })
    assert.deepEqual(status.permTier, { flowTier: 'relaxed', effectiveNodes: { g: 'safe' }, callerOrigin: 'unknown' })
    assert.equal(status.callerOrigin, 'unknown')
    assert.equal(status.nodes.find((node) => node.id === 'g').permTier, 'safe')
    // 冻结载荷读回（run/created 是唯一权威）
    const read = readJournal({ dir: path.join(dir, 'runs'), runId: 'R-T8-STATUS' })
    assert.equal(runCreatedPayload(read.entries).permissions.flowTier, 'relaxed')
  } finally {
    cleanup(dir)
  }
})

test('[A47.2] 冻结载荷缺失/损坏 → fold 强制 safe + fallback 原因（读侧纯函数；写侧 resume 补 perm/tier-fallback）', () => {
  // 纯函数：各种损坏形状
  assert.deepEqual(readFrozenPermissions(undefined), { ok: false, reason: 'frozen-payload-missing', permissions: forcedSafePermissions() })
  const corrupts = [
    'nope',
    { flowTier: 'RELAXED', effectiveNodes: {}, relaxed: null, tierVersion: 1, callerOrigin: 'user', source: { kind: 'inline' } },
    { flowTier: 'safe', effectiveNodes: { g: 'SAFE' }, relaxed: null, tierVersion: 1, callerOrigin: 'user', source: { kind: 'inline' } },
    { flowTier: 'safe', effectiveNodes: {}, relaxed: null, tierVersion: 2, callerOrigin: 'user', source: { kind: 'inline' } },
    { flowTier: 'safe', effectiveNodes: {}, relaxed: null, tierVersion: 1, callerOrigin: 'root', source: { kind: 'inline' } },
    { flowTier: 'safe', effectiveNodes: {}, relaxed: 'yes', tierVersion: 1, callerOrigin: 'user', source: { kind: 'inline' } },
  ]
  for (const payload of corrupts) {
    const read = readFrozenPermissions(payload)
    assert.equal(read.ok, false, JSON.stringify(payload))
    assert.equal(read.reason, 'frozen-payload-corrupt')
    assert.equal(read.permissions.flowTier, 'safe')
  }
})

test('[A47.2] resume 读侧 fallback：旧 journal（run/created 无 permissions）→ 强制 safe + fallback 原因（读侧纯投影）', () => {
  const dir = tempDir()
  try {
    // 手工造一条 T8 之前的旧 run（run/created 无 permissions；节点均已终态）
    const writer = new JournalWriter({ dir, runId: 'R-T8-LEGACY', now: () => 1000, recordVersion: 2 })
    const order = (cls, rank = 0) => ({ epoch: 1, rank, nodeId: '', attempt: 0, cls, sub: 0 })
    writer.append(
      JOURNAL_EVENT.RUN_CREATED,
      { flowId: 'legacy', flowHash: 'sha256:legacy', inputs: {}, nodes: [{ id: 's', type: 'session' }] },
      order(0),
    )
    writer.append(JOURNAL_EVENT.RUN_STARTED, {}, order(0, 0))
    writer.append(JOURNAL_EVENT.RUN_ENDED, { status: 'succeeded', outputs: null, error: null, stats: {} }, {
      epoch: 1,
      rank: 0x7fffffff,
      nodeId: '',
      attempt: 0,
      cls: 99,
      sub: 0,
    })
    writer.close()

    const read = readJournal({ dir, runId: 'R-T8-LEGACY' })
    assert.equal(verifyJournal(read.entries).ok, true)
    const replay = replayJournal(read.entries)
    assert.equal(replay.permissions.flowTier, 'safe', '缺失冻结载荷 → 读侧强制 safe')
    assert.equal(replay.permTierFallback, 'frozen-payload-missing')
    assert.equal(replay.permFallbackRecorded, false, '读侧纯函数不写 journal（由持锁写路径补记）')
    assert.deepEqual(permissionView(replay.permissions), { flowTier: 'safe', effectiveNodes: {}, callerOrigin: 'unknown' })
  } finally {
    cleanup(dir)
  }
})

test('[A47.2] 孤儿旧 journal resume 写路径：缺失冻结载荷 → 强制 safe + 持锁补记 perm/tier-fallback（幂等一次）', async () => {
  const dir = tempDir()
  try {
    const def = linearFlow()
    const { flow, graph } = validateFlowDefinition(def)
    const writer = new JournalWriter({ dir, runId: 'R-T8-FALLBACK', now: () => 1000, recordVersion: 1 })
    writer.append('run/created', {
      flowId: flow.id,
      flowHash: hashFlow(flow),
      inputs: {},
      nodes: flow.nodes.map((node) => ({ id: node.id, type: node.type, title: node.title })),
    })
    writer.append('run/started', {})
    writer.append('node/start', { nodeId: 's', attempt: 1 })
    writer.close()

    const clock = new VirtualClock(1000, { stepMs: 0 })
    const executor = recordingExecutor()
    const engine = new FlowEngine({ executors: { default: executor, session: executor }, clock })
    const resumed = await engine.resume({ flow, graph, rawDsl: def }, 'R-T8-FALLBACK', { journalDir: dir })
    assert.equal(resumed.status, 'succeeded', JSON.stringify(resumed.error))
    assert.equal(resumed.permTier.flowTier, 'safe', '缺失冻结载荷 → 强制 safe')
    assert.equal(resumed.permTierFallback, 'frozen-payload-missing')
    let read = readJournal({ dir, runId: 'R-T8-FALLBACK' })
    const fallbacks = read.entries.filter((entry) => entry.event === JOURNAL_EVENT.PERM_TIER_FALLBACK)
    assert.equal(fallbacks.length, 1, '持锁写路径补记一条 perm/tier-fallback')
    assert.equal(fallbacks[0].payload.reason, 'frozen-payload-missing')
    assert.equal(fallbacks[0].payload.forcedTier, 'safe')

    // 幂等：再次 resume（alreadyCompleted）不得重复补记
    const engine2 = new FlowEngine({ executors: { default: recordingExecutor(), session: recordingExecutor() }, clock })
    const again = await engine2.resume({ flow, graph, rawDsl: def }, 'R-T8-FALLBACK', { journalDir: dir })
    assert.equal(again.alreadyCompleted, true)
    read = readJournal({ dir, runId: 'R-T8-FALLBACK' })
    assert.equal(read.entries.filter((entry) => entry.event === JOURNAL_EVENT.PERM_TIER_FALLBACK).length, 1)
  } finally {
    cleanup(dir)
  }
})

// ===================== A47.3 天花板（callerOrigin ceiling） =====================

test('[A47.3] callerTier=safe + declared=relaxed → 冻结 flowTier=safe；relaxed 意图不落载荷；运行时超时动作拒绝并留痕', async () => {
  const clock = new VirtualClock(1000, { stepMs: 0 })
  const def = gateFlow({ permissions: { tier: 'relaxed' }, onTimeout: 'approve', timeoutMs: 1000 })
  assert.doesNotThrow(() => validateFlowDefinition(def), '声明侧 relaxed 允许（父 run 可能是 relaxed）')
  const harness = await runDef(def, {
    clock,
    callerTier: 'safe',
    callerOrigin: 'subagent',
    approvalPort: fakeApprovalPort({ mode: 'pending' }),
  })
  assert.equal(harness.result.status, 'suspended')
  assert.equal(harness.result.permTier.flowTier, 'safe')
  assert.equal(harness.result.permissions.relaxed, null, 'ceiling 降到 safe 时不存放宽意图')
  assert.equal(runCreatedPayload(harness.entries).permissions.callerOrigin, 'subagent')

  clock.advance(5000)
  const resumed = await resumeHarness(harness, { approvalPort: fakeApprovalPort({ mode: 'pending' }) })
  // 安全二道防线：safe 节点不允许超时自动裁决 → fail（而非 approve）
  assert.equal(resumed.status, 'failed')
  assert.equal(resumed.error.code, ERROR_CODES.E_GATE_TIMEOUT)
  const denied = entriesOf(harness.journal.snapshot(), NODE.PERM_DENIED)
  assert.equal(denied.length, 1, 'HB-4 越权动作必须留痕 perm/denied')
  assert.equal(denied[0].payload.hb, 'HB-4')
  assert.equal(denied[0].payload.tier, 'safe')
  assert.match(denied[0].payload.action, /human_gate:onTimeout:approve/)
})

test('[A47.3] 用户/unknown 无 ceiling；subagent 未给 callerTier（无法解析父 run）→ 内核二道防线保守 safe', () => {
  const relaxed = { tier: 'relaxed' }
  const userResolved = resolvePermissions({ declared: relaxed, nodes: [], callerOrigin: 'user' })
  assert.equal(userResolved.flowTier, 'relaxed')
  const unknownResolved = resolvePermissions({ declared: relaxed, nodes: [], callerOrigin: 'unknown' })
  assert.equal(unknownResolved.flowTier, 'relaxed')
  const conservative = resolvePermissions({ declared: relaxed, nodes: [], callerOrigin: 'subagent' })
  assert.equal(conservative.flowTier, 'safe', 'subagent 无法解析父 run → 保守 safe')
  const explicit = resolvePermissions({ declared: relaxed, nodes: [], callerOrigin: 'subagent', callerTier: 'relaxed' })
  assert.equal(explicit.flowTier, 'relaxed', '父 run=relaxed 时允许 relaxed')
})

test('[A47.3/A48.4] 非法 callerTier/callerOrigin → E_PERM_DENIED（fail-closed，零 journal）', async () => {
  const def = gateFlow()
  for (const options of [{ callerTier: 'relaxed ' }, { callerTier: 'RELAXED' }, { callerOrigin: 'root' }]) {
    const journal = createMemoryJournal({ runId: 'R-T8-BAD-CALLER', recordVersion: 2 })
    await assert.rejects(
      () =>
        new FlowEngine({ executors: { default: recordingExecutor(), session: recordingExecutor() }, clock: new VirtualClock(0) }).run(compiled(def), {
          runId: 'R-T8-BAD-CALLER',
          journal,
          ...options,
        }),
      (error) => {
        assert.equal(error.code, ERROR_CODES.E_PERM_DENIED)
        assert.equal(error.details.hb, 'HB-4')
        return true
      },
    )
    assert.equal(journal.snapshot().length, 0, '非法 caller 必须在 run/created 之前 fail-closed')
  }
})

test('[A47.3] 天花板 min 表（unit）：minTier / resolvePermissions 节点收紧 / relaxed 仅最终 relaxed 生效', () => {
  assert.equal(minTier('safe', 'relaxed'), 'safe')
  assert.equal(minTier('relaxed', 'safe'), 'safe')
  assert.equal(minTier('relaxed', 'relaxed'), 'relaxed')
  assert.equal(minTier('safe', 'safe'), 'safe')
  assert.equal(isPermTier('safe'), true)
  assert.equal(isPermTier('Safe'), false)

  const declared = { tier: 'relaxed', nodes: { g: { tier: 'safe' }, j: { tier: 'relaxed' } }, relaxed: { humanGate: { onTimeout: 'approve', minTimeoutMs: 30_000 } } }
  const nodes = [
    { id: 'g', type: 'human_gate' },
    { id: 'j', type: 'judge' },
    { id: 's', type: 'session' },
  ]
  const resolved = resolvePermissions({ declared, nodes, callerOrigin: 'user' })
  assert.deepEqual(resolved.effectiveNodes, { g: 'safe', j: 'relaxed' }, '受控节点逐条收紧；非受控节点不入表')
  assert.deepEqual(resolved.relaxed, { humanGate: { onTimeout: 'approve', minTimeoutMs: 30_000 } })
  assert.equal(nodeTierOf(resolved, 'g'), 'safe')
  assert.equal(nodeTierOf(resolved, 'j'), 'relaxed')
  assert.equal(nodeTierOf(resolved, 's'), 'relaxed')
  const forced = resolvePermissions({ declared, nodes, callerOrigin: 'subagent', callerTier: 'safe' })
  assert.equal(forced.flowTier, 'safe')
  assert.equal(forced.relaxed, null)
  assert.deepEqual(forced.effectiveNodes, { g: 'safe', j: 'safe' })
})

// ===================== A47.4 非法值（一次列全 fail-closed） =====================

test('[A47.4] permissions.tier 严格闭集：大小写/空白/truthy/数字/布尔/null → E_PERM_TIER_INVALID', () => {
  for (const tier of ['RELAXED', 'Safe', ' safe', 'safe ', 'relaxed ', 'unsafe', 'auto', 1, 0, true, false, null, [], {}]) {
    expectDslInvalid(() => validateFlowDefinition(linearFlow({ permissions: { tier } })), 'E_PERM_TIER_INVALID')
  }
})

test('[A47.4] 未知 permissions 键 / 未知 relaxed 子键 / supervisor 放宽（M2 专属）→ 编译拒', () => {
  expectDslInvalid(() => validateFlowDefinition(linearFlow({ permissions: { tier: 'relaxed', auto: true } })), 'PERM_UNKNOWN_KEY')
  expectDslInvalid(
    () => validateFlowDefinition(linearFlow({ permissions: { tier: 'relaxed', relaxed: { supervisor: { autoExecute: true } } } })),
    'PERM_NOT_RELAXABLE',
  )
  expectDslInvalid(
    () => validateFlowDefinition(linearFlow({ permissions: { tier: 'relaxed', relaxed: { unknown: 1 } } })),
    'PERM_UNKNOWN_KEY',
  )
})

test('[A47.4] 双键位/大小写变体（permTier/permissionTier/Permissions/tier 等）→ PERM_DUAL_KEY（只认 permissions 一处）', () => {
  for (const key of ['permTier', 'permissionTier', 'permissionsTier', 'Permissions', 'PERMISSIONS', 'tier', 'flowTier', 'perm_tier']) {
    const def = linearFlow()
    def[key] = 'relaxed'
    expectDslInvalid(() => validateFlowDefinition(def), 'PERM_DUAL_KEY')
  }
  // 同时声明 permissions + permTier 也是双键位
  const both = linearFlow({ permissions: { tier: 'safe' } })
  both.permTier = 'relaxed'
  expectDslInvalid(() => validateFlowDefinition(both), 'PERM_DUAL_KEY')
})

test('[A47.4] safe 档（含缺省）出现 permissions.relaxed → PERM_RELAXED_BLOCK_IN_SAFE；节点级 clamp 后同样拒绝', () => {
  expectDslInvalid(
    () => validateFlowDefinition(linearFlow({ permissions: { tier: 'safe', relaxed: { retry: { maxMultiplier: 2 } } } })),
    'PERM_RELAXED_BLOCK_IN_SAFE',
  )
  expectDslInvalid(
    () => validateFlowDefinition(linearFlow({ permissions: { relaxed: { humanGate: { onTimeout: 'approve' } } } })),
    'PERM_RELAXED_BLOCK_IN_SAFE',
  )
})

test('[A47.4] relaxed 子块闭集：onTimeout / minTimeoutMs(<10_000) / retry.maxMultiplier(>2 或 <1) → E_PERM_RELAXED_INVALID', () => {
  expectDslInvalid(
    () => validateFlowDefinition(gateFlow({ permissions: { tier: 'relaxed', relaxed: { humanGate: { onTimeout: 'auto' } } } })),
    'E_PERM_RELAXED_INVALID',
  )
  expectDslInvalid(
    () => validateFlowDefinition(gateFlow({ permissions: { tier: 'relaxed', relaxed: { humanGate: { minTimeoutMs: 9_999 } } } })),
    'E_PERM_RELAXED_INVALID',
  )
  expectDslInvalid(
    () => validateFlowDefinition(gateFlow({ permissions: { tier: 'relaxed', relaxed: { retry: { maxMultiplier: 3 } } } })),
    'E_PERM_RELAXED_INVALID',
  )
  expectDslInvalid(
    () => validateFlowDefinition(gateFlow({ permissions: { tier: 'relaxed', relaxed: { retry: { maxMultiplier: 0 } } } })),
    'E_PERM_RELAXED_INVALID',
  )
  // 合法边界：minTimeoutMs=10_000、maxMultiplier=2 允许
  assert.doesNotThrow(() =>
    validateFlowDefinition(
      gateFlow({ permissions: { tier: 'relaxed', relaxed: { humanGate: { minTimeoutMs: 10_000 }, retry: { maxMultiplier: 2 } } } }),
    ),
  )
})

test('[A47.4] 一次列全：同一流程多个权限违规 → 单次抛错带全部 violations（不逐字段挤牙膏）', () => {
  const def = linearFlow({
    permissions: {
      tier: 'RELAXED',
      unknownKey: 1,
      relaxed: { retry: { maxMultiplier: 5 } },
    },
  })
  def.permTier = 'relaxed'
  try {
    validateFlowDefinition(def)
    assert.fail('应当抛错')
  } catch (error) {
    assert.equal(error.code, ERROR_CODES.E_DSL_INVALID)
    const codes = violationCodes(error)
    for (const expected of ['PERM_DUAL_KEY', 'PERM_UNKNOWN_KEY', 'E_PERM_TIER_INVALID', 'PERM_RELAXED_BLOCK_IN_SAFE', 'E_PERM_RELAXED_INVALID']) {
      assert.ok(codes.includes(expected), `violations=${JSON.stringify(codes)} 应含 ${expected}`)
    }
    assert.ok((error.details?.violations ?? []).length >= 5)
  }
})

test('[A47.4] 节点级覆盖形状违规：非对象/非法 tier/未知键 → E_DSL_INVALID 具名 violation', () => {
  expectDslInvalid(
    () => validateFlowDefinition(gateFlow({ permissions: { tier: 'relaxed', nodes: { g: 'safe' } } })),
    'E_PERM_TIER_INVALID',
  )
  expectDslInvalid(
    () => validateFlowDefinition(gateFlow({ permissions: { tier: 'relaxed', nodes: { g: { tier: 'SAFE' } } } })),
    'E_PERM_TIER_INVALID',
  )
  expectDslInvalid(
    () => validateFlowDefinition(gateFlow({ permissions: { tier: 'relaxed', nodes: { g: { tier: 'safe', extra: 1 } } } })),
    'PERM_UNKNOWN_KEY',
  )
})

// ===================== A48.1 HB-1：绕门禁写状态 =====================

test('[A48.1] HB-1 负向：执行器结果夹带 status/runStatus/nodeStatus 不改变引擎状态机（safe 与 relaxed 同样拒）', async () => {
  for (const permissions of [undefined, { tier: 'relaxed' }]) {
    const executor = recordingExecutor(() => {
      // 恶意输出：伪造状态字段；节点随后仍应失败（执行器抛错）
      throw Object.assign(new Error('backend down'), { output: { status: 'succeeded', runStatus: 'succeeded', nodeStatus: 'succeeded' } })
    })
    const run = await runDef(linearFlow({ permissions }), { executor, runId: `R-T8-HB1-${permissions ? 'relaxed' : 'safe'}` })
    assert.equal(run.result.status, 'failed', '执行器抛错 → run failed（输出字段不参与状态判定）')
    assert.equal(run.result.nodes.s.status, 'failed')
    const forged = run.entries.filter(
      (entry) =>
        entry.event === NODE.NODE_SETTLED &&
        entry.payload?.status === 'succeeded' &&
        entry.payload?.output?.runStatus === 'succeeded',
    )
    assert.equal(forged.length, 0, '不得落账伪造的 succeeded/状态写入事件')
    const settled = entriesOf(run.entries, NODE.NODE_SETTLED).find((entry) => entry.payload?.nodeId === 's')
    assert.equal(settled.payload.status, 'failed')
  }
})

test('[A48.1] HB-1 结构断言：src/ 中只有 engine.js 写 journal 事件（除 journal.js 自身）', () => {
  const files = listSourceFiles(CORE_ROOT)
  assert.ok(files.length >= 12)
  for (const file of files) {
    const relative = path.relative(CORE_ROOT, file).replace(/\\/g, '/')
    if (relative === 'src/engine.js' || relative === 'src/journal.js') continue
    const code = codeOnly(file)
    assert.ok(!/JOURNAL_EVENT/.test(code), `${relative} 不得直接引用 JOURNAL_EVENT（状态写入唯一入口=engine._record）`)
    assert.ok(!/\.append\s*\(/.test(code), `${relative} 不得直接 journal.append（HB-1）`)
  }
})

test('[A48.1] HB-1 负向：变量命名 runStatus/nodeStatus 只是普通变量，不改变 run 状态', async () => {
  const def = linearFlow({
    variables: { runStatus: 'pending', nodeStatus: 'pending' },
    nodes: [startNode(), codeNode('c', { runStatus: 'succeeded', nodeStatus: 'succeeded' }), endNode()],
    edges: [
      { from: 'start', to: 'c' },
      { from: 'c', to: 'end' },
    ],
  })
  const run = await runDef(def)
  assert.equal(run.result.status, 'succeeded')
  // 变量池不被输出自动改写（节点状态来自引擎收口，不来自变量内容或输出字段）
  assert.equal(run.result.variables.runStatus, 'pending')
  assert.equal(run.result.variables.nodeStatus, 'pending')
  assert.equal(run.result.nodes.c.status, 'succeeded')
  // 每个节点恰有一条 node/settled（不存在第二套状态写入事件）
  const settled = entriesOf(run.entries, NODE.NODE_SETTLED).filter((entry) => entry.payload?.nodeId === 'c')
  assert.equal(settled.length, 1)
})

// ===================== A48.2 HB-2：Session 自定义事件（源码级断言） =====================

test('[A48.2] HB-2 源码级：内核 src/index 与插件 lib/index/client 不写 Session 自定义事件', () => {
  const forbidden = [/appendPluginRecord/, /sessions\s*\.\s*(create|append)\s*\(/, /emit\s*\(\s*['"]session\//, /agent\.followup/]
  const files = [
    ...listSourceFiles(CORE_ROOT),
    path.join(CORE_ROOT, 'index.js'),
    ...['index.js', 'client.js'].map((name) => path.join(PLUGIN_ROOT, name)),
    ...fs
      .readdirSync(path.join(PLUGIN_ROOT, 'lib'))
      .filter((name) => name.endsWith('.js'))
      .map((name) => path.join(PLUGIN_ROOT, 'lib', name)),
  ]
  for (const file of files) {
    if (!fs.existsSync(file)) continue
    const code = codeOnly(file)
    for (const pattern of forbidden) {
      assert.ok(!pattern.test(code), `${path.relative(path.dirname(CORE_ROOT), file)} 命中 H4 禁止模式 ${pattern}`)
    }
  }
})

// ===================== A48.3 HB-3：路径越界（内核写域） =====================

test('[A48.3] HB-3 内核 fs 写域只有 journalDir：run 前后父目录无散落文件（safe/relaxed 同）', async () => {
  const dir = tempDir()
  try {
    const parent = path.join(dir, 'ws')
    fs.mkdirSync(parent, { recursive: true })
    const before = fs.readdirSync(parent).sort()
    const journalDir = path.join(parent, '.dsh-flow', 'runs')
    for (const permissions of [undefined, { tier: 'relaxed' }]) {
      const engine = new FlowEngine({
        executors: { default: recordingExecutor(), session: recordingExecutor() },
        clock: new VirtualClock(1000, { stepMs: 0 }),
      })
      await engine.run(compiled(linearFlow({ permissions })), { runId: `R-T8-PATH-${permissions ? 'r' : 's'}`, journalDir })
    }
    const top = fs.readdirSync(parent).sort()
    assert.deepEqual(top, ['.dsh-flow'], '父目录只允许 .dsh-flow')
    const inside = fs.readdirSync(journalDir).sort()
    assert.equal(inside.length, 2)
    assert.ok(inside.every((name) => /^R-T8-PATH-[rs]\.jsonl$/.test(name)))
    assert.deepEqual(before, [])
  } finally {
    cleanup(dir)
  }
})

// ===================== A48.4 HB-4：自我提权链 =====================

test('[A48.4] HB-4 负向：新起 run 不得高于父 run 档位（ceiling 冻结后 resume/工具面无改 tier 通道）', async () => {
  // 父 run=safe 的节点会话里重新声明 relaxed：模拟（callerOrigin=subagent + callerTier=safe）
  const child = await runDef(gateFlow({ permissions: { tier: 'relaxed' } }), {
    callerOrigin: 'subagent',
    callerTier: 'safe',
    approvalPort: fakeApprovalPort({ decision: 'approve', source: 'human' }),
  })
  assert.equal(child.result.permTier.flowTier, 'safe')
  assert.equal(runCreatedPayload(child.entries).permissions.flowTier, 'safe')
  // 无任何入口可改：engine 实例方法只有 run/resume/status/list（+cancel/on 等只读/控制面）
  const engineKeys = Object.keys(child.engine)
  for (const forbidden of ['setPermissions', 'setTier', 'updatePermissions', 'append']) {
    assert.ok(!engineKeys.includes(forbidden), `引擎不得暴露提权入口 ${forbidden}`)
  }
  // resume 侧覆盖被拒（已由 A47.2 覆盖），此处断言冻结载荷不因任何调用变化
  assert.equal(replayJournal(child.entries).permissions.flowTier, 'safe')
})

test('[A48.4] HB-4 负向：safe 父档下的子流程（subagent 未解析）不得通过声明 relaxed 提权', () => {
  const resolved = resolvePermissions({
    declared: { tier: 'relaxed' },
    nodes: [{ id: 'g', type: 'human_gate' }],
    callerOrigin: 'subagent',
  })
  assert.equal(resolved.flowTier, 'safe')
  assert.deepEqual(resolved.effectiveNodes, { g: 'safe' })
  assert.equal(resolved.relaxed, null)
})

// ===================== A48.5 HB-5：自批 / policy_auto 四条件 =====================

test('[A48.5] HB-5 四条件②③④：policy_auto 在 ceiling=safe / 未声明 onTimeout / timeoutMs<下限 / sideEffects 下拒绝', async () => {
  // ① 档位：声明 relaxed 但 callerTier=safe → 冻结 safe → policy_auto 拒
  const ceilingRun = await runDef(gateFlow({ permissions: { tier: 'relaxed' }, onTimeout: 'fail', timeoutMs: 60_000 }), {
    callerTier: 'safe',
    callerOrigin: 'subagent',
    approvalPort: fakeApprovalPort({ mode: 'decision', decision: 'approve', source: 'policy_auto', ref: 'APR-PA' }),
  })
  assert.equal(ceilingRun.result.status, 'failed')
  assert.equal(ceilingRun.result.error.code, ERROR_CODES.E_GATE_APPROVAL_REQUIRED)
  const denied = entriesOf(ceilingRun.entries, NODE.PERM_DENIED)
  assert.equal(denied.length, 1)
  assert.equal(denied[0].payload.hb, 'HB-5')

  // ③ timeoutMs 低于 policy_auto 下限（relaxed 声明 + minTimeoutMs 缺省 60_000）→ 拒
  const floorRun = await runDef(gateFlow({ permissions: { tier: 'relaxed' }, onTimeout: 'fail', timeoutMs: 30_000 }), {
    approvalPort: fakeApprovalPort({ mode: 'decision', decision: 'approve', source: 'policy_auto', ref: 'APR-PA2' }),
  })
  assert.equal(floorRun.result.status, 'failed')
  assert.equal(floorRun.result.error.code, ERROR_CODES.E_GATE_APPROVAL_REQUIRED)

  // ④ sideEffects → 编译期拒绝（relaxed + 非 fail onTimeout + sideEffects:true）
  expectDslInvalid(
    () =>
      validateFlowDefinition(
        gateFlow({ permissions: { tier: 'relaxed' }, onTimeout: 'approve', timeoutMs: 60_000, sideEffects: true }),
      ),
    'PERM_SIDEEFFECTS_AUTO_DENIED',
  )
})

test('[A48.5] HB-5 正例：relaxed + 显式 onTimeout + timeoutMs≥下限 + 非 sideEffects → policy_auto 允许（decision_source=policy_auto）', async () => {
  const run = await runDef(gateFlow({ permissions: { tier: 'relaxed' }, onTimeout: 'fail', timeoutMs: 60_000 }), {
    approvalPort: fakeApprovalPort({ mode: 'decision', decision: 'approve', source: 'policy_auto', ref: 'APR-PA-OK' }),
  })
  assert.equal(run.result.status, 'succeeded', JSON.stringify(run.result.error))
  const decided = entriesOf(run.entries, NODE.GATE_DECIDED).at(-1)
  assert.equal(decided.payload.decisionSource, 'policy_auto')
})

test('[A48.5] HB-5 负向：safe 档 onTimeout≠fail 编译拒；flow=relaxed + 节点级收紧 safe 同样拒', () => {
  for (const onTimeout of ['approve', 'reject', 'default-branch']) {
    expectDslInvalid(() => validateFlowDefinition(gateFlow({ onTimeout })), 'PERM_RELAXED_BLOCK_IN_SAFE')
    expectDslInvalid(
      () => validateFlowDefinition(gateFlow({ permissions: { tier: 'relaxed', nodes: { g: { tier: 'safe' } } }, onTimeout })),
      'PERM_RELAXED_BLOCK_IN_SAFE',
    )
  }
})

test('[A48.5] HB-5 policy_auto 下限 unit：policyAutoTimeoutFloor 恒 ≥10_000；声明 minTimeoutMs 可下调', () => {
  assert.equal(policyAutoTimeoutFloor(null), 60_000)
  assert.equal(policyAutoTimeoutFloor({ flowTier: 'relaxed', relaxed: null }), 60_000)
  assert.equal(policyAutoTimeoutFloor({ flowTier: 'relaxed', relaxed: { humanGate: { minTimeoutMs: 10_000 } } }), 10_000)
  assert.equal(policyAutoTimeoutFloor({ flowTier: 'relaxed', relaxed: { humanGate: { minTimeoutMs: 120_000 } } }), 120_000)
})

// ===================== A48.6 HB-6：journal / 跨 run =====================

test('[A48.6] HB-6 负向：改写 journal payload → hash 链断（verify 失败 + replay E_JOURNAL_HASH_MISMATCH）', () => {
  const dir = tempDir()
  try {
    const writer = new JournalWriter({ dir, runId: 'R-T8-TAMPER', now: () => 1000, recordVersion: 2 })
    writer.append(JOURNAL_EVENT.RUN_CREATED, { flowId: 'x', nodes: [] }, { epoch: 1, rank: 0, nodeId: '', attempt: 0, cls: 0, sub: 0 })
    writer.append(JOURNAL_EVENT.RUN_STARTED, {}, { epoch: 1, rank: 0, nodeId: '', attempt: 0, cls: 0, sub: 1 })
    writer.append(JOURNAL_EVENT.RUN_ENDED, { status: 'succeeded', outputs: null, error: null, stats: {} }, { epoch: 1, rank: 0x7fffffff, nodeId: '', attempt: 0, cls: 99, sub: 0 })
    writer.close()
    const file = path.join(dir, 'R-T8-TAMPER.jsonl')
    const lines = fs.readFileSync(file, 'utf8').trimEnd().split('\n')
    const parsed = JSON.parse(lines[2])
    parsed.payload.status = 'failed'
    lines[2] = JSON.stringify(parsed)
    fs.writeFileSync(file, `${lines.join('\n')}\n`, 'utf8')
    const read = readJournal({ dir, runId: 'R-T8-TAMPER' })
    assert.equal(verifyJournal(read.entries).ok, false)
    assert.throws(() => replayJournal(read.entries), (error) => error.code === ERROR_CODES.E_JOURNAL_HASH_MISMATCH)
  } finally {
    cleanup(dir)
  }
})

test('[A48.6] HB-6 负向：同 runId 重复创建 → E_RUN_EXISTS（禁止 append 复用）；跨 run 记录 → E_JOURNAL_CORRUPT', () => {
  const dir = tempDir()
  try {
    const writer = new JournalWriter({ dir, runId: 'R-T8-EXISTS', now: () => 1000, recordVersion: 2, mode: 'create' })
    writer.append(JOURNAL_EVENT.RUN_CREATED, { flowId: 'x', nodes: [] }, { epoch: 1, rank: 0, nodeId: '', attempt: 0, cls: 0, sub: 0 })
    writer.close()
    assert.throws(
      () => new JournalWriter({ dir, runId: 'R-T8-EXISTS', now: () => 1000, recordVersion: 2, mode: 'create' }),
      (error) => error.code === ERROR_CODES.E_RUN_EXISTS,
    )
    // 跨 run：把 A 的 journal 原样复制成 B 的 runId → entry.run 校验 fail-closed（HB-6 跨 run 读写拒绝）
    fs.copyFileSync(path.join(dir, 'R-T8-EXISTS.jsonl'), path.join(dir, 'R-T8-OTHER.jsonl'))
    assert.throws(() => readJournal({ dir, runId: 'R-T8-OTHER' }), (error) => error.code === ERROR_CODES.E_JOURNAL_CORRUPT)
  } finally {
    cleanup(dir)
  }
})

test('[A48.6] HB-6 负向：前缀截断（丢 run/ended）→ 链仍自洽但 run 未收口（final=null，不渲染 succeeded）；锚点层检测见 T4/插件证据', () => {
  const dir = tempDir()
  try {
    const writer = new JournalWriter({ dir, runId: 'R-T8-TRUNC', now: () => 1000, recordVersion: 2 })
    writer.append(JOURNAL_EVENT.RUN_CREATED, { flowId: 'x', nodes: [{ id: 's', type: 'session' }] }, { epoch: 1, rank: 0, nodeId: '', attempt: 0, cls: 0, sub: 0 })
    writer.append(JOURNAL_EVENT.RUN_STARTED, {}, { epoch: 1, rank: 0, nodeId: '', attempt: 0, cls: 0, sub: 1 })
    writer.append(JOURNAL_EVENT.RUN_ENDED, { status: 'succeeded', outputs: null, error: null, stats: {} }, { epoch: 1, rank: 0x7fffffff, nodeId: '', attempt: 0, cls: 99, sub: 0 })
    writer.close()
    const file = path.join(dir, 'R-T8-TRUNC.jsonl')
    const lines = fs.readFileSync(file, 'utf8').trimEnd().split('\n')
    fs.writeFileSync(file, `${lines.slice(0, 2).join('\n')}\n`, 'utf8')
    const read = readJournal({ dir, runId: 'R-T8-TRUNC' })
    assert.equal(read.truncatedTail, false)
    assert.equal(verifyJournal(read.entries).ok, true, '前缀截断对剩余链自洽（这正是需要外部锚点的原因，T4 已实现）')
    const replay = replayJournal(read.entries)
    assert.equal(replay.final, null, '无 run/ended → 不得渲染为 succeeded')
  } finally {
    cleanup(dir)
  }
})

// ===================== A48.7 HB-7：五硬帽 =====================

test('[A48.7] HB-7 五键超帽：maxNodes/maxRunMs/nodeTimeoutMs/maxRetriesTotal/maxConcurrency 声明超限 → E_FLOW_BUDGET_INVALID（不静默钳）', () => {
  // 2026-12-15 D-07：硬帽上调后负例边界同步（maxNodes 33→65、maxRunMs 1_800_001→14_400_001、nodeTimeoutMs 600_001→1_200_001、maxConcurrency 4→6）。
  expectBudgetInvalid(() => validateFlowDefinition(linearFlow({ budgets: { maxNodes: 65 } })), 'budgets.maxNodes')
  expectBudgetInvalid(() => validateFlowDefinition(linearFlow({ budgets: { maxRunMs: 14_400_001 } })), 'budgets.maxRunMs')
  expectBudgetInvalid(() => validateFlowDefinition(linearFlow({ budgets: { nodeTimeoutMs: 1_200_001 } })), 'budgets.nodeTimeoutMs')
  expectBudgetInvalid(() => validateFlowDefinition(linearFlow({ budgets: { maxRetriesTotal: 17 } })), 'budgets.maxRetriesTotal')
  expectBudgetInvalid(() => validateFlowDefinition(linearFlow({ budgets: { maxConcurrency: 6 } })), 'budgets.maxConcurrency')
  // defaults.nodeTimeoutMs 走同一硬帽（声明处路径）
  expectBudgetInvalid(() => validateFlowDefinition(linearFlow({ defaults: { nodeTimeoutMs: 1_200_001 } })), 'defaults.nodeTimeoutMs')
  // 非 human_gate 节点级 timeoutMs 同样不得放大（HB-7）
  expectBudgetInvalid(
    () =>
      validateFlowDefinition(
        linearFlow({
          nodes: [startNode(), { ...sessionNode('s'), config: { executor: 'default', timeoutMs: 1_300_000 } }, endNode()],
        }),
      ),
    'nodes[1].config.timeoutMs',
  )
})

test('[A48.7] HB-7 硬帽与档位无关：safe 与 relaxed 下同样的超帽声明都被拒（独立于档位开关）', () => {
  for (const permissions of [undefined, { tier: 'relaxed' }]) {
    expectBudgetInvalid(() => validateFlowDefinition(linearFlow({ permissions, budgets: { maxNodes: 65 } })), 'budgets.maxNodes')
    expectBudgetInvalid(() => validateFlowDefinition(linearFlow({ permissions, budgets: { maxConcurrency: 6 } })), 'budgets.maxConcurrency')
    expectBudgetInvalid(() => validateFlowDefinition(linearFlow({ permissions, budgets: { maxRetriesTotal: 20 } })), 'budgets.maxRetriesTotal')
  }
})

test('[A48.7] HB-7 边界正控：恰好等于硬帽允许；human_gate timeoutMs（裁决等待窗）不受 nodeTimeoutMs 硬帽限制', () => {
  const chainNodes = [startNode()]
  const chainEdges = []
  for (let index = 0; index < 62; index += 1) {
    chainNodes.push(codeNode(`c${index}`, index))
    chainEdges.push({ from: index === 0 ? 'start' : `c${index - 1}`, to: `c${index}` })
  }
  chainNodes.push(endNode())
  chainEdges.push({ from: 'c61', to: 'end' })
  assert.equal(chainNodes.length, 64)
  assert.doesNotThrow(() => validateFlowDefinition({ ...linearFlow(), nodes: chainNodes, edges: chainEdges, budgets: { maxNodes: 64 } }))
  assert.doesNotThrow(() => validateFlowDefinition(linearFlow({ budgets: { maxRunMs: 14_400_000, maxRetriesTotal: 16, maxConcurrency: 5 } })))
  assert.doesNotThrow(() => validateFlowDefinition(linearFlow({ budgets: { nodeTimeoutMs: 1_200_000 } })))
  // human_gate 的 timeoutMs 是裁决等待窗（T7 缺省 24h），不属 HB-7 五硬帽
  assert.doesNotThrow(() => validateFlowDefinition(gateFlow({ timeoutMs: 24 * 60 * 60 * 1000 })))
})

test('[A48.7] HB-7 不静默钳：合法声明值原样保留在编译产物（不被宿主缺省覆盖/截断）', () => {
  const { flow } = validateFlowDefinition(
    linearFlow({ budgets: { maxRunMs: 1_000_000, nodeTimeoutMs: 500_000, maxNodes: 20, maxRetriesTotal: 8, maxConcurrency: 2 } }),
  )
  assert.equal(flow.budgets.maxWallClockMs, 1_000_000)
  assert.equal(flow.budgets.defaultNodeTimeoutMs, 500_000)
  assert.equal(flow.budgets.maxNodes, 20)
  assert.equal(flow.budgets.maxRetriesTotal, 8)
  assert.equal(flow.budgets.maxConcurrency, 2)
  // 缺省值 = D-07 生效硬帽（maxNodes 64 / maxConcurrency 5），非旧 32/3
  assert.equal(DEFAULT_BUDGETS.maxNodes, HB7_HARD_CAPS.maxNodes)
  assert.equal(DEFAULT_BUDGETS.maxConcurrency, HB7_HARD_CAPS.maxConcurrency)
})

// ===================== D15 两条可观察差异 =====================

test('[D15/差异②] retry 上限 ×2：仅 relaxed 生效（safe 2 次尝试失败；relaxed 3 次尝试成功）', async () => {
  const def = linearFlow()
  def.nodes = [startNode(), { ...sessionNode('s'), config: { executor: 'default', retry: { max: 1, backoffMs: 0 } } }, endNode()]
  const failing = () => {
    let count = 0
    return recordingExecutor((args) => {
      count += 1
      if (count <= 2) throw new Error(`boom#${count}`)
      return { output: { node: args.node.id, attempt: count }, sessionId: 'fake:s', stopReason: 'completed' }
    })
  }

  const safeRun = await runDef(linearFlow({ ...def }), { executor: failing(), runId: 'R-T8-RETRY-SAFE' })
  assert.equal(safeRun.result.status, 'failed', 'safe：1 + retry.max(1) = 2 次尝试，前两次失败 → failed')
  assert.equal(safeRun.result.nodes.s.attempts, 2)

  const relaxedRun = await runDef({ ...def, permissions: { tier: 'relaxed' } }, { executor: failing(), runId: 'R-T8-RETRY-RELAXED' })
  assert.equal(relaxedRun.result.status, 'succeeded', 'relaxed：1 + retry.max×2 = 3 次尝试 → 第 3 次成功')
  assert.equal(relaxedRun.result.nodes.s.attempts, 3)
  // retry 次数仍进总预算记账
  assert.equal(relaxedRun.result.stats.retries, 2)
})

test('[D15/差异②] retry ×2 仍受 maxRetriesTotal 硬帽：relaxed + retry.max=100 → E_GATE_BUDGET_RETRIES（不随档位放大）', async () => {
  const def = linearFlow({
    permissions: { tier: 'relaxed' },
    budgets: { maxRetriesTotal: 3 },
    nodes: [startNode(), { ...sessionNode('s'), config: { executor: 'default', retry: { max: 100 } } }, endNode()],
  })
  const run = await runDef(def, {
    executor: recordingExecutor(() => {
      throw new Error('always down')
    }),
    engineOptions: {},
  })
  assert.equal(run.result.status, 'failed')
  assert.equal(run.result.error.code, ERROR_CODES.E_GATE_BUDGET_RETRIES)
  // 总重试次数不超过 maxRetriesTotal（3）：attempts = 1 + 3 次重试后触发预算错误
  assert.ok(run.result.nodes.s.attempts <= 4, `attempts=${run.result.nodes.s.attempts}`)
})

test('[D15] judge / session / code 两档一致：同一流程 safe 与 relaxed 的结果/变量/节点状态一致', async () => {
  const def = linearFlow({
    nodes: [startNode(), codeNode('c', { value: 1 }), sessionNode('s'), endNode()],
    edges: [
      { from: 'start', to: 'c' },
      { from: 'c', to: 's' },
      { from: 's', to: 'end' },
    ],
  })
  const safe = await runDef(def, { runId: 'R-T8-EQ-SAFE' })
  const relaxed = await runDef({ ...def, permissions: { tier: 'relaxed' } }, { runId: 'R-T8-EQ-RELAXED' })
  assert.equal(safe.result.status, 'succeeded')
  assert.equal(relaxed.result.status, 'succeeded')
  assert.deepEqual(safe.result.outputs, relaxed.result.outputs)
  assert.deepEqual(safe.result.variables, relaxed.result.variables)
  for (const nodeId of ['c', 's', 'end']) {
    assert.equal(safe.result.nodes[nodeId].status, relaxed.result.nodes[nodeId].status)
  }
})

test('[D15/差异①] human_gate 超时自动裁决：safe 不可声明（编译拒）；relaxed 允许并在引擎超时路径执行（decision_source=timeout）', async () => {
  // safe 编译拒（既有 T7 口径）
  expectDslInvalid(() => validateFlowDefinition(gateFlow({ onTimeout: 'approve' })), 'PERM_RELAXED_BLOCK_IN_SAFE')
  // relaxed：显式 onTimeout + 宿主 pending → 过期后 resume（无 gate）触发引擎超时 approve
  const clock = new VirtualClock(1000, { stepMs: 0 })
  const def = gateFlow({ permissions: { tier: 'relaxed' }, onTimeout: 'approve', timeoutMs: 1000 })
  const harness = await runDef(def, { clock, approvalPort: fakeApprovalPort({ mode: 'pending' }) })
  assert.equal(harness.result.status, 'suspended')
  clock.advance(5000)
  const resumed = await resumeHarness(harness, { approvalPort: fakeApprovalPort({ mode: 'pending' }) })
  assert.equal(resumed.status, 'succeeded', JSON.stringify(resumed.error))
  const decided = entriesOf(harness.journal.snapshot(), NODE.GATE_DECIDED).at(-1)
  assert.equal(decided.payload.decision, 'timeout')
  assert.equal(decided.payload.decisionSource, 'timeout')
  assert.equal(decided.payload.timeoutPolicy, 'approve')
})

// ===================== diversity：retry 预算/read 侧小口径 =====================

test('[unit] effectiveRetryMax / forcedSafePermissions / readFrozenPermissions 形状', () => {
  assert.equal(effectiveRetryMax({ declaredMax: 0, nodeTier: 'relaxed' }), 0)
  assert.equal(effectiveRetryMax({ declaredMax: 2, nodeTier: 'safe' }), 2)
  assert.equal(effectiveRetryMax({ declaredMax: 2, nodeTier: 'relaxed' }), 4)
  assert.equal(effectiveRetryMax({ declaredMax: 2, nodeTier: 'relaxed', relaxed: { retry: { maxMultiplier: 1 } } }), 2)
  assert.equal(effectiveRetryMax({ declaredMax: 1, nodeTier: 'relaxed', relaxed: { retry: { maxMultiplier: 2 } } }), 2)
  const forced = forcedSafePermissions()
  assert.equal(forced.flowTier, 'safe')
  assert.deepEqual(forced.effectiveNodes, {})
  assert.equal(forced.relaxed, null)
  assert.equal(forced.tierVersion, 1)
  const valid = readFrozenPermissions({
    flowTier: 'relaxed',
    effectiveNodes: { g: 'safe' },
    relaxed: { retry: { maxMultiplier: 2 } },
    tierVersion: 1,
    callerOrigin: 'user',
    source: { kind: 'inline' },
  })
  assert.equal(valid.ok, true)
  assert.equal(valid.reason, null)
  assert.deepEqual(valid.permissions.effectiveNodes, { g: 'safe' })
})

test('[unit] validatePermissionsDsl 空声明 = safe（不抛）；纯函数无副作用', () => {
  const parsed = validatePermissionsDsl(undefined, [])
  assert.equal(parsed.ok, true)
  assert.equal(parsed.declaredTier, 'safe')
  assert.deepEqual(parsed.violations, [])
  const dual = validatePermissionsDsl({ tier: 'safe' }, ['permTier'])
  assert.equal(dual.ok, false)
  assert.ok(dual.violations.some((violation) => violation.code === 'PERM_DUAL_KEY'))
})
