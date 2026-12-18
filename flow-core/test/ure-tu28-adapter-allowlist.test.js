/**
 * URE/T-U28-P（P0，K 侧适配层补丁）测试：`createEngine().run()` 的 `grants` 原样透传、
 * 适配层暴露 `authorizeToolCall`（同步直委托引擎本体）。
 *
 * 覆盖任务书 §4 内核组（K1–K4）：
 * - K1 dag 面 run 经适配层传 `grants` → run/created.payload 规范闭包（去重字典序）+ 派生 toolsAllowed（剥离拒绝表）；
 * - K2 非法 grants（通配符 / 非数组 / 数字项）→ E_USAGE 具名直通 + 零副作用（journal 文件不创建）；
 * - K3 flow 面传 `grants` → payload 无 grants/toolsAllowed（内核不读取，恒 null，M1 行为不变）；
 * - K4 导出 authorizeToolCall：放行 / 拒绝 + tool/rejected 落账、未知字段 E_USAGE、flow 面 allowed:true；
 *      导出面纪律（不进 default 导出）。
 *
 * 模板：test/ure-tu34-adapter-face.test.js（同款桥形状执行器 + mkdtemp storageDir + waitForEvent）。
 */
import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { createEngine, default as flowCoreDefault } from '../index.js'

/** 一次性临时工作区（journal 落 <dir>/runs/<runId>.jsonl）。 */
function tempDir(prefix = 'ure-tu28p-') {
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

/** 挂起执行器：先经 scope.onSpawn 登记会话，再挂起等待 release()。 */
function holdingExecutor(sessionId) {
  let releaseGate = null
  const gate = new Promise((resolve) => { releaseGate = resolve })
  return {
    sessionId,
    release: () => releaseGate(),
    async run(nodeSpec, _input, scope) {
      const sid = sessionId ?? `sess:${scope.runId}:${nodeSpec.id}`
      if (typeof scope.onSpawn === 'function') await scope.onSpawn(sid)
      await gate
      return { output: { ok: true, node: nodeSpec.id }, sessionId: sid, stopReason: 'completed' }
    },
  }
}

/** 单 session 节点 DSL（显式 start/end 原生形状，两面均合法）。 */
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
      // 半行（并发写盘窗口）：跳过。
    }
  }
  return parsed
}

function entryOf(entries, event) {
  return entries.find((entry) => entry.event === event) ?? null
}

/** 轮询等待 journal 出现指定事件（异步写盘的同步点）。 */
async function waitForEvent(dir, runId, event, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs
  for (;;) {
    const entries = entriesOf(dir, runId)
    if (entries !== null && entries.some((entry) => entry.event === event)) return entries
    if (Date.now() > deadline) throw new Error(`timeout waiting for ${event} in ${journalFileOf(dir, runId)}`)
    await new Promise((resolve) => setTimeout(resolve, 10))
  }
}

test('[U-28P-K1] 适配层透传 grants：run/created.payload 规范闭包 + 派生 toolsAllowed（剥离拒绝表）', async () => {
  const dir = tempDir('ure-tu28p-k1-')
  try {
    const engine = createEngine({ executor: makeExecutor() })
    const result = await engine.run({
      flow: flowOf('f-k1'),
      runId: 'R-TU28P-K1',
      storageDir: dir,
      engineFace: 'dag',
      grants: ['write_file', 'read_file', 'read_file', 'ask_user_question'],
    })
    assert.equal(result.status, 'succeeded', JSON.stringify(result.error))

    const entries = entriesOf(dir, 'R-TU28P-K1')
    assert.ok(entries !== null, 'dag 面 run 必须落 journal')
    const created = entryOf(entries, 'run/created')
    assert.ok(created !== null, '必须有 run/created')
    // 规范闭包：去重 + 字典序（ask_user_question < read_file < write_file）。
    assert.deepEqual(created.payload.grants, ['ask_user_question', 'read_file', 'write_file'])
    // 派生白名单 = 闭包 − 拒绝表（ask_user_question 被剥离）。
    assert.deepEqual(created.payload.toolsAllowed, ['read_file', 'write_file'])
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

test('[U-28P-K2] 非法 grants：E_USAGE 具名直通 + 零副作用（journal 不创建）', async () => {
  const dir = tempDir('ure-tu28p-k2-')
  try {
    const engine = createEngine({ executor: makeExecutor() })
    const cases = [
      { label: '通配符', runId: 'R-TU28P-K2A', grants: ['read_file', 'read*'] },
      { label: '非数组', runId: 'R-TU28P-K2B', grants: 'read_file' },
      { label: '数字项', runId: 'R-TU28P-K2C', grants: ['read_file', 42] },
    ]
    for (const { label, runId, grants } of cases) {
      await assert.rejects(
        engine.run({ flow: flowOf('f-k2'), runId, storageDir: dir, engineFace: 'dag', grants }),
        (error) => {
          assert.equal(error.code, 'E_USAGE', `${label}：错误码必须是 E_USAGE 具名直通`)
          return true
        },
        `${label}：必须以 E_USAGE 拒绝`,
      )
      assert.equal(fs.existsSync(journalFileOf(dir, runId)), false, `${label}：被拒调用不得创建 journal（零副作用）`)
    }
    // 对照：合法 grants 正常落账（同引擎、同目录，证明上面是校验拒绝而非环境问题）。
    const ok = await engine.run({ flow: flowOf('f-k2-ok'), runId: 'R-TU28P-K2OK', storageDir: dir, engineFace: 'dag', grants: ['read_file'] })
    assert.equal(ok.status, 'succeeded', JSON.stringify(ok.error))
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

test('[U-28P-K3] flow 面传 grants：payload grants/toolsAllowed 恒 null（内核不读取，M1 行为不变）', async () => {
  const dir = tempDir('ure-tu28p-k3-')
  try {
    const engine = createEngine({ executor: makeExecutor() })
    const result = await engine.run({
      flow: flowOf('f-k3'),
      runId: 'R-TU28P-K3',
      storageDir: dir,
      grants: ['read_file', 'ask_user_question'],
    })
    assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
    assert.equal('tree' in result, false, 'flow 面快照形状不变（无 tree）')

    const created = entryOf(entriesOf(dir, 'R-TU28P-K3'), 'run/created')
    assert.ok(created !== null)
    // 实测口径（任务书 §4-K3）：flow 面 grants 不被读取——payload 恒 null（不裁剪，R13-E-07）。
    assert.equal(created.payload.grants, null, 'flow 面 payload.grants 恒 null')
    assert.equal(created.payload.toolsAllowed, null, 'flow 面 payload.toolsAllowed 恒 null')
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

test('[U-28P-K4] 适配层暴露 authorizeToolCall：放行/拒绝 + tool/rejected、未知字段 E_USAGE、flow 面 allowed:true；导出面纪律', async () => {
  const dir = tempDir('ure-tu28p-k4-')
  const executor = holdingExecutor('sess:K4:s1')
  const engine = createEngine({ executor })
  try {
    // 活跃 dag run + grants；等节点会话入账（node/spawned → runRegistry 子树可查）。
    const running = engine.run({
      flow: flowOf('f-k4'),
      runId: 'R-TU28P-K4',
      storageDir: dir,
      engineFace: 'dag',
      grants: ['write_file'],
    })
    await waitForEvent(dir, 'R-TU28P-K4', 'node/spawned')

    // (a) 拒绝：白名单外工具 + 节点会话身份 → not-in-allowlist + tool/rejected 落账。
    const denied = engine.authorizeToolCall('R-TU28P-K4', { tool: 'ask_user_question', callerPath: '/', sessionId: 'sess:K4:s1' })
    assert.equal(denied.allowed, false)
    assert.equal(denied.reason, 'not-in-allowlist')
    assert.equal(denied.recorded, true)
    assert.equal(denied.sessionId, 'sess:K4:s1')
    assert.equal(denied.nodeId, 's1')
    const rejected = entriesOf(dir, 'R-TU28P-K4').filter((entry) => entry.event === 'tool/rejected')
    assert.equal(rejected.length, 1, '账本必须落一条 tool/rejected')
    assert.equal(rejected[0].payload.tool, 'ask_user_question')
    assert.equal(rejected[0].payload.reason, 'not-in-allowlist')
    assert.equal(rejected[0].payload.sessionId, 'sess:K4:s1')

    // (b) 放行：白名单内工具 → allowed:true、零账本新增。
    const before = entriesOf(dir, 'R-TU28P-K4').length
    const allowed = engine.authorizeToolCall('R-TU28P-K4', { tool: 'write_file', callerPath: '/', sessionId: 'sess:K4:s1' })
    assert.equal(allowed.allowed, true)
    assert.equal(allowed.reason, null)
    assert.equal(allowed.recorded, false)
    assert.equal(entriesOf(dir, 'R-TU28P-K4').length, before, '放行不留痕')

    // (c) 未知字段 → E_USAGE（同步直委托，抛具名错误）。
    assert.throws(
      () => engine.authorizeToolCall('R-TU28P-K4', { tool: 'write_file', session: 'sess:K4:s1' }),
      (error) => error.code === 'E_USAGE',
    )

    executor.release()
    const result = await running
    assert.equal(result.status, 'succeeded', JSON.stringify(result.error))

    // (d) flow 面对照：活跃 flow run → flow-face-passthrough（allowed:true、零账本）。
    const flowExecutor = holdingExecutor('sess:K4F:s1')
    const flowEngine = createEngine({ executor: flowExecutor })
    const flowRunning = flowEngine.run({ flow: flowOf('f-k4f'), runId: 'R-TU28P-K4F', storageDir: dir, grants: ['write_file'] })
    await waitForEvent(dir, 'R-TU28P-K4F', 'node/spawned')
    const passthrough = flowEngine.authorizeToolCall('R-TU28P-K4F', { tool: 'ask_user_question', callerPath: '/', sessionId: 'sess:K4F:s1' })
    assert.equal(passthrough.allowed, true, 'flow 面 run → flow-face-passthrough')
    assert.equal(passthrough.reason, null)
    assert.equal(passthrough.recorded, false)
    flowExecutor.release()
    await flowRunning

    // (e) 导出面纪律：authorizeToolCall 只在 createEngine 实例上，不进 default 导出。
    assert.equal(typeof engine.authorizeToolCall, 'function')
    assert.equal('authorizeToolCall' in flowCoreDefault, false, 'default 导出面不得新增 authorizeToolCall')
  } finally {
    executor.release()
    fs.rmSync(dir, { recursive: true, force: true })
  }
})
