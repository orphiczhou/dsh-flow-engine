/**
 * URE/T-U34（P0，K 侧适配层补丁）测试：`createEngine().run()` 的 `engineFace` 铸造与透传、
 * 调用方会话身份透传（仅透传不接线）、`cancelRun` 适配层暴露、`tree` 条件投影（Lead 裁定 A）。
 *
 * 覆盖设计稿 §五 K 组（K1–K9）：
 * - K1 dag 面 run：run/created.payload 冻结 engineFace='dag' + dag 面独有字段/事件；快照带 tree；
 * - K2 缺省与 'flow' 面：M1 行为不变（无 engineFace 冻结、无 dag 独有事件、快照无 tree 键）；
 * - K3 非法 engineFace：E_USAGE fail-closed、零副作用（不建 journal）；
 * - K4 dag 面单编排根（经适配层）：外层活跃 run 子树命中 → E_DAG_NESTED_ROOT，内层零 journal，
 *      外层账本落 dag_run/rejected；
 * - K5 callerLineage 与 callerSessionId 不一致 → E_USAGE 零副作用；
 * - K6 适配层暴露 cancelRun（委托引擎本体：requested / not-active 回执六键）+ 导出面不新增 cancelRun；
 * - K7 dag 面 run（含 dag 专属 config.verify）挂起 → 适配层 resume 按账本面恢复：成功且新事件仍带审计字段；
 * - K8 resume 请求 engineFace 与账本不一致 → E_USAGE 零副作用（账本零新增）；闭集外同 E_USAGE；
 * - K9 flow 面 run 的 resume 行为不变（对照：新事件无审计字段、快照无 tree）。
 *
 * 模板：test/ure-tu06-adapter-queued-at.test.js（同款桥形状执行器 + mkdtemp storageDir）。
 */
import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { createEngine, FlowEngine, validateFlowDefinition, default as flowCoreDefault } from '../index.js'
import { createBridgeExecutor } from '../src/executors.js'

/** 一次性临时工作区（journal 落 <dir>/runs/<runId>.jsonl）。 */
function tempDir(prefix = 'ure-tu34-') {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix))
}

/** 即答执行器（桥形状：executor.run(nodeSpec, input, scope)）。 */
function makeExecutor() {
  const calls = []
  return {
    calls,
    async run(nodeSpec, _input, scope) {
      calls.push({ runId: scope.runId, nodeId: nodeSpec.id })
      return { output: { ok: true, node: nodeSpec.id }, sessionId: `sess:${scope.runId}:${nodeSpec.id}`, stopReason: 'completed' }
    },
  }
}

/**
 * 挂起执行器：先经 scope.onSpawn 登记会话，再挂起等待 release() 或 abort。
 * abort → 抛 E_ABORTED（引擎归类 cancelled），保证 cancelRun 后 run 能收口 CANCELLED。
 */
function holdingExecutor(sessionId) {
  let releaseGate = null
  const gate = new Promise((resolve) => { releaseGate = resolve })
  return {
    sessionId,
    release: () => releaseGate(),
    async run(nodeSpec, _input, scope) {
      const sid = sessionId ?? `sess:${scope.runId}:${nodeSpec.id}`
      if (typeof scope.onSpawn === 'function') await scope.onSpawn(sid)
      await new Promise((resolve, reject) => {
        const onAbort = () => {
          const error = new Error('executor aborted')
          error.name = 'AbortError'
          Object.assign(error, { code: 'E_ABORTED' })
          reject(error)
        }
        if (scope.signal?.aborted === true) {
          onAbort()
          return
        }
        scope.signal?.addEventListener('abort', onAbort, { once: true })
        gate.then(
          () => {
            scope.signal?.removeEventListener('abort', onAbort)
            resolve()
          },
          () => { scope.signal?.removeEventListener('abort', onAbort); onAbort() },
        )
      })
      return { output: { ok: true, node: nodeSpec.id }, sessionId: sid, stopReason: 'completed' }
    },
  }
}

/** 单 session 节点 DSL（显式 start/end 原生形状，两面均合法，可直入 validateFlowDefinition）。 */
function flowOf(id) {
  return {
    id,
    dslVersion: '0.1',
    nodes: [
      { id: 'start', type: 'start' },
      { id: 's1', type: 'session', config: { prompt: 'x' } },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 's1' },
      { from: 's1', to: 'end' },
    ],
  }
}

function journalFileOf(dir, runId) {
  return path.join(dir, 'runs', `${runId}.jsonl`)
}

function entriesOf(dir, runId) {
  const file = journalFileOf(dir, runId)
  if (!fs.existsSync(file)) return null
  const parsed = []
  for (const line of fs.readFileSync(file, 'utf8').split('\n')) {
    if (line.trim() === '') continue
    try {
      parsed.push(JSON.parse(line))
    } catch {
      // 并发写盘的半行（waitFor 轮询窗口）：跳过，只取完整条目。
    }
  }
  return parsed
}

function entryOf(entries, event) {
  return entries.find((entry) => entry.event === event) ?? null
}

/** 轮询等待 journal 出现指定事件（适配层异步写盘的同步点）。 */
async function waitForEvent(dir, runId, event, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs
  for (;;) {
    const entries = entriesOf(dir, runId)
    if (entries !== null && entries.some((entry) => entry.event === event)) return entries
    if (Date.now() > deadline) throw new Error(`timeout waiting for ${event} in ${journalFileOf(dir, runId)}`)
    await new Promise((resolve) => setTimeout(resolve, 10))
  }
}

test('[U-34-K1] dag 面 run：run/created 冻结 engineFace="dag" 与 dag 独有字段/事件，快照带 tree', async () => {
  const dir = tempDir('ure-tu34-k1-')
  try {
    const engine = createEngine({ executor: makeExecutor() })
    const result = await engine.run({ flow: flowOf('f-dag'), runId: 'R-TU34-K1', storageDir: dir, engineFace: 'dag' })
    assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
    assert.equal(result.engine, 'flow-core')
    assert.equal(result.nodes.filter((node) => node.id === 's1').length, 1, '快照含 session 节点 s1（合成节点过滤）')

    const entries = entriesOf(dir, 'R-TU34-K1')
    assert.ok(entries !== null, 'dag 面 run 必须落 journal')
    const created = entryOf(entries, 'run/created')
    assert.ok(created !== null, '必须有恰好一条 run/created')
    // AI-9：engineFace 由入口铸造、取锁前冻结进 payload。
    assert.equal(created.payload.engineFace, 'dag')
    // dag 面独有 payload 槽位（键必须在场；值形状属各自内核任务）。
    // 注（实测口径，T-U34 复核修正）：dag 面独有 = writerFingerprint/depthBudget/planId/attempt/actor/deadline；
    // path/grants/toolsAllowed/queuedAt 两面皆有（flow 面 path 落 "/"、grants/toolsAllowed 恒 null、queuedAt 可 null）。
    for (const key of ['path', 'grants', 'toolsAllowed', 'writerFingerprint', 'depthBudget', 'planId', 'attempt', 'actor', 'deadline']) {
      assert.ok(key in created.payload, `run/created.payload 缺 dag 面槽位 ${key}`)
    }
    // dag 面独有事件：session 节点缺省 verify=self-report（T-U18）与 path 级收口（T-U31）。
    assert.ok(entries.some((entry) => entry.event === 'verify/started'), 'dag 面应有 verify/started')
    assert.ok(entries.some((entry) => entry.event === 'verify/result'), 'dag 面应有 verify/result')
    assert.ok(entries.some((entry) => entry.event === 'path/ended'), 'dag 面应有 path/ended')
    // T-U24 + Lead 裁定 A：适配层快照投影引擎本体 tree。
    assert.ok(result.tree !== undefined, 'dag 面适配层快照必须带 tree')
    // 裁定 A 边界 2：与引擎本体结果的 tree 逐项相等（同一 DSL 直跑引擎本体对照；执行器经 bridge 同形状）。
    const { flow, graph } = validateFlowDefinition(flowOf('f-dag'), { engineFace: 'dag' })
    const bridge = createBridgeExecutor({ executor: makeExecutor() })
    const raw = await new FlowEngine({ executors: { default: bridge, session: bridge } }).run(
      { flow, graph },
      { runId: 'R-TU34-K1B', journalDir: path.join(dir, 'runs'), engineFace: 'dag' },
    )
    assert.equal(raw.status, 'succeeded', JSON.stringify(raw.error))
    const { runId: _adapterRunId, ...adapterTree } = result.tree
    const { runId: _bodyRunId, ...bodyTree } = raw.tree
    assert.deepEqual(adapterTree, bodyTree, '适配层快照 tree 必须与引擎本体 tree 逐项相等（runId 归属自身除外）')
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

test('[U-34-K2] 缺省与显式 "flow" 面：M1 行为不变（无 engineFace 冻结、无 dag 独有事件、快照无 tree 键）', async () => {
  const dir = tempDir('ure-tu34-k2-')
  try {
    const engine = createEngine({ executor: makeExecutor() })
    const flow = flowOf('f-flow')
    const defaults = await engine.run({ flow, runId: 'R-TU34-K2A', storageDir: dir })
    const explicit = await engine.run({ flow, runId: 'R-TU34-K2B', storageDir: dir, engineFace: 'flow' })
    for (const [runId, result] of [['R-TU34-K2A', defaults], ['R-TU34-K2B', explicit]]) {
      assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
      assert.equal('tree' in result, false, `${runId} flow 面快照不得出现 tree 键（缺省形状不变）`)
      const entries = entriesOf(dir, runId)
      const created = entryOf(entries, 'run/created')
      // 内核自 T-U02 起把面值恒冻结进 payload（flow 面记录 'flow'；dag 面 'dag'）——AI-9 取锁前冻结。
      assert.equal(created.payload.engineFace, 'flow', `${runId} flow 面冻结 engineFace='flow'（M1 既有行为）`)
      assert.equal(entries.some((entry) => entry.event === 'verify/started'), false, `${runId} flow 面无 verify 事件`)
      assert.equal(entries.some((entry) => entry.event === 'verify/result'), false, `${runId} flow 面无 verify 事件`)
      assert.equal(entries.some((entry) => entry.event === 'path/ended'), false, `${runId} flow 面无 path/ended`)
      assert.equal(entries.some((entry) => entry.event === 'dag_run/rejected'), false, `${runId} flow 面无 dag 独有事件`)
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

test('[U-34-K3] 非法 engineFace：E_USAGE fail-closed、零副作用（不建 journal）', async () => {
  const dir = tempDir('ure-tu34-k3-')
  try {
    const engine = createEngine({ executor: makeExecutor() })
    await assert.rejects(
      engine.run({ flow: flowOf('f-bad'), runId: 'R-TU34-K3', storageDir: dir, engineFace: 'tree' }),
      (error) => {
        assert.equal(error.code, 'E_USAGE')
        assert.equal(error.details.received, 'tree')
        return true
      },
    )
    assert.equal(fs.existsSync(journalFileOf(dir, 'R-TU34-K3')), false, '被拒调用不得创建 journal')
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

test('[U-34-K4] dag 面单编排根（经适配层）：外层活跃 run 子树命中 → E_DAG_NESTED_ROOT，内层零 journal，外层账本落 dag_run/rejected', async () => {
  const dir = tempDir('ure-tu34-k4-')
  try {
    const executor = holdingExecutor('sess:OUTER:s1')
    const engine = createEngine({ executor })
    const outer = engine.run({ flow: flowOf('f-outer'), runId: 'R-TU34-OUTER', storageDir: dir, engineFace: 'dag' })
    // 等外层节点会话入账（node/spawned → runRegistry 子树可查）。
    await waitForEvent(dir, 'R-TU34-OUTER', 'node/spawned')

    await assert.rejects(
      engine.run({
        flow: flowOf('f-inner'),
        runId: 'R-TU34-INNER',
        storageDir: dir,
        engineFace: 'dag',
        callerSessionId: 'sess:OUTER:s1',
        callerLineage: ['sess:OUTER:s1'],
      }),
      (error) => {
        assert.equal(error.code, 'E_DAG_NESTED_ROOT')
        return true
      },
    )
    assert.equal(fs.existsSync(journalFileOf(dir, 'R-TU34-INNER')), false, '嵌套被拒调用不得创建内层 journal')

    const outerEntries = entriesOf(dir, 'R-TU34-OUTER')
    const rejected = outerEntries.filter((entry) => entry.event === 'dag_run/rejected')
    assert.equal(rejected.length, 1, '外层账本必须落一条 dag_run/rejected')
    assert.equal(rejected[0].payload.reason, 'nested-root')

    executor.release()
    const result = await outer
    assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

test('[U-34-K5] callerLineage 首项与 callerSessionId 不一致 → E_USAGE 零副作用', async () => {
  const dir = tempDir('ure-tu34-k5-')
  try {
    const engine = createEngine({ executor: makeExecutor() })
    await assert.rejects(
      engine.run({
        flow: flowOf('f-identity'),
        runId: 'R-TU34-K5',
        storageDir: dir,
        engineFace: 'dag',
        callerSessionId: 'sess-a',
        callerLineage: ['sess-b'],
      }),
      (error) => {
        assert.equal(error.code, 'E_USAGE')
        return true
      },
    )
    assert.equal(fs.existsSync(journalFileOf(dir, 'R-TU34-K5')), false, '身份非法调用不得创建 journal')
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

test('[U-34-K6] 适配层暴露 cancelRun（委托引擎本体）：not-active / requested 回执六键；导出面不新增 cancelRun', async () => {
  const dir = tempDir('ure-tu34-k6-')
  const executor = holdingExecutor('sess:K6:s1')
  const engine = createEngine({ executor })
  try {
    // (a) 未命中 runId → not-active（零账本、不抛错）。
    const missing = engine.cancelRun('R-TU34-NOPE', { reason: 'kernel-test' })
    for (const key of ['runId', 'path', 'mode', 'requested', 'status', 'reason']) {
      assert.ok(key in missing, `cancelRun 回执缺键 ${key}`)
    }
    assert.equal(missing.status, 'not-active')
    assert.equal(missing.requested, false)
    assert.equal(missing.mode, 'run')

    // (b) 活跃 dag run → requested；级联后收口 cancelled（URE 取消终态小写，见 ure-cancel-final.test.js:207）。
    const running = engine.run({ flow: flowOf('f-cancel'), runId: 'R-TU34-C', storageDir: dir, engineFace: 'dag' })
    await waitForEvent(dir, 'R-TU34-C', 'node/spawned')
    const receipt = engine.cancelRun('R-TU34-C', { reason: 'kernel-test-cancel' })
    assert.equal(receipt.status, 'requested')
    assert.equal(receipt.requested, true)
    assert.equal(receipt.mode, 'run')
    assert.equal(receipt.reason, 'kernel-test-cancel')
    assert.equal(receipt.runId, 'R-TU34-C')

    const result = await running
    assert.equal(result.status, 'cancelled', JSON.stringify(result.error))
    assert.equal(result.errorCode, 'E_RUN_CANCELLED')
    const ended = entryOf(entriesOf(dir, 'R-TU34-C'), 'run/ended')
    assert.equal(ended.payload.status, 'cancelled')

    // (c) 导出面纪律：cancelRun 只在 createEngine 实例上，不进 default 导出。
    assert.equal(typeof engine.cancelRun, 'function')
    assert.equal('cancelRun' in flowCoreDefault, false, 'default 导出面不得新增 cancelRun')
    // 同款红线：applySettlement / injectInterrupt / openAudit 也不得进导出面。
    assert.equal('applySettlement' in flowCoreDefault, false)
    assert.equal('injectInterrupt' in flowCoreDefault, false)
    assert.equal('openAudit' in flowCoreDefault, false)
  } finally {
    executor.release()
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

/** 永远 pending 的审批端口（run 挂起在 gate）；verifyRef 只认 mint 过的 ref（HB-5 形状，测试夹具）。 */
function approvalPort() {
  const issued = new Map()
  return {
    available: () => true,
    async request() {
      return { kind: 'pending', ref: 'APR-PENDING' }
    },
    mint(ref, value) {
      issued.set(ref, value)
    },
    verifyRef({ ref }) {
      const found = issued.get(ref)
      return found ? { valid: true, source: found.source, decision: found.decision } : { valid: false, reason: 'unknown approvalRef' }
    },
  }
}

/** 挂起门禁流：start → g(human_gate) → s1(session) → end；withVerify=true 时 s1 带 dag 专属 config.verify。 */
function gateFlowOf(id, withVerify) {
  const sessionConfig = withVerify
    ? { prompt: 'do s1', verify: { policy: 'self-report' } }
    : { prompt: 'do s1' }
  return {
    id,
    dslVersion: '0.1',
    nodes: [
      { id: 'start', type: 'start' },
      { id: 'g', type: 'human_gate', config: { prompt: '是否批准？', timeoutMs: 3_600_000 } },
      { id: 's1', type: 'session', config: sessionConfig },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'g' },
      { from: 'g', to: 's1' },
      { from: 's1', to: 'end' },
    ],
  }
}

test('[U-34-K7] dag 面 run（含 config.verify）挂起 → 适配层 resume 按账本面恢复：成功、新事件仍带审计字段', async () => {
  const dir = tempDir('ure-tu34-k7-')
  try {
    const port = approvalPort()
    const engine = createEngine({ executor: makeExecutor() })
    const runId = 'R-TU34-K7'
    const runResult = await engine.run({
      flow: gateFlowOf('f-k7', true),
      runId,
      storageDir: dir,
      engineFace: 'dag',
      approvalPort: port,
    })
    assert.equal(runResult.status, 'suspended', JSON.stringify(runResult.error))

    const entriesBefore = entriesOf(dir, runId)
    const gateId = entryOf(entriesBefore, 'gate/opened')?.payload?.gateId
    assert.ok(gateId, '挂起前必须有 gate/opened')
    port.mint(`APR-K7-${gateId}`, { gateId, decision: 'approve', source: 'human' })

    // 不带 engineFace → 以账本为准（账本 run/created.payload.engineFace='dag'）。
    const resumed = await engine.resume({
      runId,
      storageDir: dir,
      approvalPort: port,
      gate: { gateId, decision: 'approve', approvalRef: `APR-K7-${gateId}` },
    })
    assert.equal(resumed.status, 'succeeded', JSON.stringify(resumed.error))
    assert.ok(resumed.tree !== undefined, 'dag 面恢复后的快照仍是 dag 面（带 tree）')

    // 恢复后新落账事件仍带审计字段（T-U31）+ dag 面专属事件照常出现。
    const entriesAfter = entriesOf(dir, runId)
    const newEntries = entriesAfter.slice(entriesBefore.length)
    const gateDecided = entryOf(newEntries, 'gate/decided')
    assert.ok(gateDecided !== null, 'resume 后必须落 gate/decided')
    for (const key of ['path', 'planId', 'attempt', 'actor']) {
      assert.ok(key in gateDecided.payload, `dag 面恢复后的 gate/decided 缺审计字段 ${key}`)
    }
    assert.ok(newEntries.some((entry) => entry.event === 'verify/started'), '恢复后 s1 的 dag 面 verify/started 照常落账')
    assert.ok(newEntries.some((entry) => entry.event === 'verify/result'), '恢复后 s1 的 dag 面 verify/result 照常落账')
    const ended = entryOf(newEntries, 'run/ended')
    assert.ok(ended !== null)
    assert.equal(ended.payload.status, 'succeeded')
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

test('[U-34-K8] resume 请求 engineFace 与账本不一致 → E_USAGE 零副作用；闭集外同 E_USAGE', async () => {
  const dir = tempDir('ure-tu34-k8-')
  try {
    const port = approvalPort()
    const engine = createEngine({ executor: makeExecutor() })
    const runId = 'R-TU34-K8'
    const runResult = await engine.run({
      flow: gateFlowOf('f-k8', true),
      runId,
      storageDir: dir,
      engineFace: 'dag',
      approvalPort: port,
    })
    assert.equal(runResult.status, 'suspended', JSON.stringify(runResult.error))
    const entriesBefore = entriesOf(dir, runId)
    const gateId = entryOf(entriesBefore, 'gate/opened')?.payload?.gateId
    port.mint(`APR-K8-${gateId}`, { gateId, decision: 'approve', source: 'human' })

    // (a) 请求 'flow' 与账本 'dag' 不一致 → E_USAGE（取锁前、零副作用）。
    await assert.rejects(
      engine.resume({
        runId,
        storageDir: dir,
        approvalPort: port,
        engineFace: 'flow',
        gate: { gateId, decision: 'approve', approvalRef: `APR-K8-${gateId}` },
      }),
      (error) => {
        assert.equal(error.code, 'E_USAGE')
        assert.equal(error.details.requested, 'flow')
        assert.equal(error.details.ledger, 'dag')
        return true
      },
    )
    assert.equal(entriesOf(dir, runId).length, entriesBefore.length, '被拒 resume 不得新增任何账本事件')

    // (b) 闭集外（'tree'）→ E_USAGE；请求面与账本一致（'dag'）则放行不误伤。
    await assert.rejects(
      engine.resume({
        runId,
        storageDir: dir,
        approvalPort: port,
        engineFace: 'tree',
        gate: { gateId, decision: 'approve', approvalRef: `APR-K8-${gateId}` },
      }),
      (error) => {
        assert.equal(error.code, 'E_USAGE')
        assert.equal(error.details.received, 'tree')
        return true
      },
    )
    assert.equal(entriesOf(dir, runId).length, entriesBefore.length, '闭集外被拒 resume 同样零账本新增')
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

test('[U-34-K9] flow 面 run 的 resume 行为不变（对照：新 gate/decided 无审计字段、快照无 tree 键）', async () => {
  const dir = tempDir('ure-tu34-k9-')
  try {
    const port = approvalPort()
    const engine = createEngine({ executor: makeExecutor() })
    const runId = 'R-TU34-K9'
    const runResult = await engine.run({
      flow: gateFlowOf('f-k9', false),
      runId,
      storageDir: dir,
      approvalPort: port,
    })
    assert.equal(runResult.status, 'suspended', JSON.stringify(runResult.error))
    assert.equal('tree' in runResult, false, 'flow 面挂起快照无 tree 键（M1 形状不变）')

    const entriesBefore = entriesOf(dir, runId)
    const gateId = entryOf(entriesBefore, 'gate/opened')?.payload?.gateId
    port.mint(`APR-K9-${gateId}`, { gateId, decision: 'approve', source: 'human' })
    const resumed = await engine.resume({
      runId,
      storageDir: dir,
      approvalPort: port,
      gate: { gateId, decision: 'approve', approvalRef: `APR-K9-${gateId}` },
    })
    assert.equal(resumed.status, 'succeeded', JSON.stringify(resumed.error))
    assert.equal('tree' in resumed, false, 'flow 面 resume 快照无 tree 键（M1 形状不变）')

    const newEntries = entriesOf(dir, runId).slice(entriesBefore.length)
    const gateDecided = entryOf(newEntries, 'gate/decided')
    assert.ok(gateDecided !== null, 'resume 后必须落 gate/decided')
    // flow 面不注入 dag 专属审计字段（T-U31 仅 dag 面；attempt 为两面共有的 M1 既有字段，不在比对集）。
    for (const key of ['path', 'planId', 'actor', 'deadline']) {
      assert.equal(key in gateDecided.payload, false, `flow 面 gate/decided 不得出现审计字段 ${key}`)
    }
    assert.equal(newEntries.some((entry) => entry.event === 'verify/started'), false, 'flow 面无 verify 事件')
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})
