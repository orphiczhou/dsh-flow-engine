/**
 * 需求1回归用例：**flow 节点会话必须是「管理者会话」的直接下一级**（会话树血缘不变量）。
 *
 * 背景（2026-11-12 实证，见 evidence/m1/tree-link/EVIDENCE.md）：
 * - 会话树（profile 插件 `@orphiczhou/dsh-session-tree`）的子行来自两点：
 *   (a) 客户端 session store 行带 `parentId`；(b) 父会话 projection `subagentCatalog` 条目。
 * - 这两点的**源头**都由本插件决定：节点子会话 spawn 时 `subagents.startActivation` 的
 *   `request.parent`（= 发起 flow_* 的那个活 Agent ⇒ 子会话 header.parentSession = 管理者会话）
 *   与顶层 `label`（= 节点可识别的名字 `flow:<runId>/<nodeId>#<attempt>`，写进父会话 catalog 条目）。
 * - 本文件不重复测宿主/会话树实现，只锁**插件侧数据契约**，防止未来改动把「下一级」关系弄丢：
 *   ① `request.parent` 必须逐次等于调用方 `exec.agent`（身份相等，不是拷贝/别的 agent）；
 *   ② 顶层 `label` 必须是 `flow:<runId>/<nodeId>#<attempt>`（runId/节点/attempt 三元可辨识）；
 *   ③ 节点会话 sessionId 必须经 `onSpawn` → journal `node/spawned`（可据此在树里/审计里定位子会话）；
 *   ④ 多次 spawn（不同 runId / 不同调用方）父子关系与 label 不串。
 *
 * 写域：仅本测试文件；不改既有用例、不改 session-executor.js（当前无缺陷）。
 */
import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { mkdtemp, rm } from 'node:fs/promises'

import { apply } from '../index.js'
import { createSessionExecutor } from '../lib/session-executor.js'

// ===================== 夹具 =====================

/** 2 节点 session flow（A→B），无 outputSchema → 提示词逐字、不走 structured_output 分支。 */
function twoNodeFlow() {
  return {
    dslVersion: '0.1',
    id: 'session-tree-lineage-flow',
    nodes: [
      { id: 'A', type: 'session', input: { prompt: '请输出第一段文本。' }, output: { var: 'aText', extract: 'text' } },
      { id: 'B', type: 'session', input: { prompt: '请总结：{{vars.aText}}' }, output: { var: 'bText', extract: 'text' } },
    ],
    edges: [{ from: 'A', to: 'B' }],
  }
}

/** 工具面测试上下文（fake host services；与 m1-storage/m1-judge 用例同形）。 */
function makeCtx({ startActivation, extraServices = {} } = {}) {
  const tools = new Map()
  const logs = []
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
      startActivation: startActivation ?? (async () => {
        throw new Error('unexpected startActivation')
      }),
    },
    agents: { get: () => undefined },
    sessionQuery: { readSession: async () => ({}) },
    get: (key) => ({ jobs: { start() {} }, timer: { interval() {} } }[key]),
    effect: (fn) => fn(),
    logger: { info: (message) => logs.push(String(message)), warn: (message) => logs.push(String(message)) },
    ...extraServices,
  }
  return { ctx, tools, logs }
}

/** 从 label 派生的确定性 childId（便于断言 journal 映射；解析失败则匿名编号）。 */
function childIdForLabel(label, index) {
  const match = /^flow:([^/]+)\/([^#]+)#(\d+)$/.exec(typeof label === 'string' ? label : '')
  return match ? `ses-${match[1]}-${match[2]}-${match[3]}` : `ses-anon-${index}`
}

/** 记录 startActivation spec 的假子会话（成功文本输出）。 */
function makeSubagents() {
  const calls = []
  return {
    calls,
    async startActivation(spec) {
      calls.push(spec)
      const childId = childIdForLabel(spec?.label, calls.length)
      return { childId, result: Promise.resolve({ output: `[${childId}] ok`, stopReason: 'completed' }), dispose: async () => {} }
    },
  }
}

/** 读 journal 里所有 `node/spawned` 事件（校验血缘写入路径）。 */
function spawnEvents(journalPath) {
  return fs
    .readFileSync(journalPath, 'utf8')
    .trim()
    .split('\n')
    .filter(Boolean)
    .map((line) => JSON.parse(line))
    .filter((entry) => entry.event === 'node/spawned')
}

async function withPlugin(subagents) {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'm1-session-tree-'))
  const storageDir = path.join(workspace, '.dsh-flow')
  const { ctx, tools } = makeCtx({ startActivation: subagents.startActivation })
  apply(ctx, { engine: 'flow-core', storageDir, anchorEnabled: false, nodeTimeoutMs: 5000 })
  return {
    workspace,
    storageDir,
    tools,
    cleanup: () => rm(workspace, { recursive: true, force: true }),
  }
}

/** 管理者会话（工具调用方）的活 Agent 形状：executor 只要求 `agent.session !== undefined`。 */
function managerAgent(id) {
  return { session: { id } }
}

// ===================== ① 工具面：一次 flow_run → 两个节点都是管理者会话的直接下一级 =====================

test('[TREE-1] flow_run 两节点：每个节点子会话 request.parent === 调用方 agent、label=flow:<runId>/<nodeId>#<attempt>、journal node/spawned 记录同一 childId', async (t) => {
  const subagents = makeSubagents()
  const plugin = await withPlugin(subagents)
  t.after(plugin.cleanup)
  const caller = managerAgent('session-manager-tree-1')
  const exec = { agent: caller, cwd: plugin.workspace, signal: new AbortController().signal }

  const result = await plugin.tools.get('flow_run').execute({ flow: twoNodeFlow(), runId: 'R-tree-call' }, exec)
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(subagents.calls.length, 2, 'A/B 各起一个节点子会话')

  // ①② 每个节点子会话的 parent 就是管理者会话的活 Agent（身份相等）＋ label 可辨识
  const byLabel = new Map(subagents.calls.map((call) => [call.label, call]))
  for (const nodeId of ['A', 'B']) {
    const spec = byLabel.get(`flow:R-tree-call/${nodeId}#1`)
    assert.ok(spec, `缺少节点 ${nodeId} 的 startActivation 调用（实际 label=${JSON.stringify([...byLabel.keys()])}）`)
    assert.equal(spec.parent, caller, `节点 ${nodeId}: spec.parent（rc.3 扁平）必须是调用方 agent（管理者会话）`)
    assert.equal(spec.provider, 'spawn')
    assert.equal(spec.delivery, 'caller')
    assert.equal(spec.cwd, plugin.workspace, `节点 ${nodeId}: 子会话 cwd 必须透传（工作区分组依赖它）`)
    assert.ok(Array.isArray(spec.prompt) && spec.prompt[0]?.type === 'text', `节点 ${nodeId}: prompt 形状`)
  }

  // ③ onSpawn → journal node/spawned，sessionId 与 startActivation.childId 对得上（树里能定位到那个子会话）
  const spawned = spawnEvents(result.journalPath)
  assert.equal(spawned.length, 2, `journal 应有 2 条 node/spawned：${JSON.stringify(spawned)}`)
  for (const nodeId of ['A', 'B']) {
    const record = spawned.find((entry) => entry.payload.nodeId === nodeId && entry.payload.attempt === 1)
    assert.ok(record, `journal 缺节点 ${nodeId} attempt=1 的 node/spawned`)
    assert.equal(record.payload.sessionId, childIdForLabel(`flow:R-tree-call/${nodeId}#1`, 0), `节点 ${nodeId}: journal sessionId 必须等于子会话 id`)
    assert.equal(typeof record.payload.sessionId, 'string')
    assert.ok(record.payload.sessionId.length > 0)
  }
})

// ===================== ② 执行器直连：label 缺省 fallback 与「无管理者会话不得 spawn」 =====================

test('[TREE-2] session-executor 直连：scope.label 缺省 → fallback 仍为 flow:<runId>/<nodeId>#<attempt>；无活 parent → E_SESSION_UNAVAILABLE 且零 spawn', async () => {
  const calls = []
  const subagents = {
    async startActivation(spec) {
      calls.push(spec)
      return { childId: 'ses-direct-1', result: Promise.resolve({ output: 'ok', stopReason: 'completed' }), dispose: async () => {} }
    },
  }
  const executor = createSessionExecutor({ subagents })
  const caller = managerAgent('session-manager-tree-2')
  const node = { id: 'A', type: 'session', title: '节点A' }

  const output = await executor.run(node, { prompt: '直连调用' }, {
    parentAgent: caller,
    cwd: 'D:/ws',
    runId: 'R-tree-direct',
    attempt: 3,
  })
  assert.equal(output.stopReason, 'completed')
  assert.equal(calls.length, 1)
  assert.equal(calls[0].label, 'flow:R-tree-direct/A#3', '无 scope.label 时 fallback 仍必须可识别节点')
  assert.equal(calls[0].parent, caller)
  assert.equal(calls[0].cwd, 'D:/ws')

  // 无活 parent（工具调用方缺失/形状非法）→ 拒绝 spawn：节点会话不可能脱离管理者会话存在
  for (const badParent of [undefined, null, {}, { session: undefined }]) {
    const result = await executor.run(node, { prompt: '不应 spawn' }, { parentAgent: badParent, runId: 'R-tree-direct', attempt: 1 })
    assert.equal(result.error?.code, 'E_SESSION_UNAVAILABLE', `parent=${JSON.stringify(badParent)} 应 fail-closed`)
  }
  assert.equal(calls.length, 1, '无管理者会话时不得调用 startActivation')
})

// ===================== ③ 多次 spawn（不同 runId / 不同管理者会话）父子与 label 不串 =====================

test('[TREE-3] 双 run（不同 runId + 不同管理者会话）：parent/label/journal 各自归位，互不串线', async (t) => {
  const subagents = makeSubagents()
  const plugin = await withPlugin(subagents)
  t.after(plugin.cleanup)
  const callerA = managerAgent('session-manager-tree-A')
  const callerB = managerAgent('session-manager-tree-B')

  const resultA = await plugin.tools.get('flow_run').execute(
    { flow: twoNodeFlow(), runId: 'R-tree-a' },
    { agent: callerA, cwd: plugin.workspace, signal: new AbortController().signal },
  )
  const resultB = await plugin.tools.get('flow_run').execute(
    { flow: twoNodeFlow(), runId: 'R-tree-b' },
    { agent: callerB, cwd: plugin.workspace, signal: new AbortController().signal },
  )
  assert.equal(resultA.status, 'succeeded', JSON.stringify(resultA.error))
  assert.equal(resultB.status, 'succeeded', JSON.stringify(resultB.error))
  assert.equal(subagents.calls.length, 4, '两个 run 各 2 个节点子会话')

  // 每个子会话的 parent 只能是自己 run 的调用方；label 只能带自己的 runId
  for (const call of subagents.calls) {
    const label = String(call.label)
    const runId = label.startsWith('flow:R-tree-a/') ? 'R-tree-a' : label.startsWith('flow:R-tree-b/') ? 'R-tree-b' : null
    assert.ok(runId, `label 未带可识别 runId：${label}`)
    const expectedParent = runId === 'R-tree-a' ? callerA : callerB
    assert.equal(call.parent, expectedParent, `${label}: parent 串线`)
  }

  // journal 侧同样按 run 隔离：各自的 node/spawned 只出现自己的节点会话
  for (const [runId, result] of [['R-tree-a', resultA], ['R-tree-b', resultB]]) {
    const spawned = spawnEvents(result.journalPath)
    assert.equal(spawned.length, 2, `${runId}: journal node/spawned 数量`)
    for (const nodeId of ['A', 'B']) {
      const record = spawned.find((entry) => entry.payload.nodeId === nodeId)
      assert.ok(record, `${runId}: 缺节点 ${nodeId} 的 node/spawned`)
      assert.equal(record.payload.sessionId, childIdForLabel(`flow:${runId}/${nodeId}#1`, 0), `${runId}/${nodeId}: journal sessionId 串线`)
    }
  }
})
