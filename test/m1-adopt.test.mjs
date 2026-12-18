/**
 * M1/T5 · A44：插件侧 adopt 接线（ADR-015 / docs/04 §18-D4）。
 *
 * 依据：docs/11 T5、docs/04 ADR-015 / §18-D4、docs/03 §3（readSession 形状）。
 * 三段：
 *   ① `createSessionExecutor().adopt` 认领条件矩阵（终态 / 时间窗 / 输出 / 读失败 / sessionQuery 缺失）；
 *   ② 防御形状（真实 0.2.2-rc.1 事件形状 + 双 header 键 + 未知事件忽略）；
 *   ③ 接线集成：flow-core 桥接 crash→resume（adopt 不重跑）+ 工具面 `apply`/`flow_resume` 端到端。
 *
 * 真实形状取证（tools/session-log-dump.cjs，2026-11-09）：
 *   header `{type:'session', id, createdAt(ms), ...}`；事件 `{type, seq, time(ms), data}`；
 *   `assistant/message.data.message.content[]` 中 `type:'text'` 的 `.text` 拼接；
 *   `turn/end.data.reason.kind ∈ completed|aborted|interrupted|error|max-tokens`；
 *   实测 `readSession` 返回 `{ session: header, inheritedEventCount, events }`（docs/03 写 `header`，双键容错）。
 */

import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { mkdtemp, rm } from 'node:fs/promises'

import { createSessionExecutor } from '../lib/session-executor.js'
import { apply } from '../index.js'
import {
  FlowEngine,
  SimulatedCrash,
  VirtualClock,
  createBridgeExecutor,
  readJournal,
  validateFlowDefinition,
} from '../flow-core/index.js'

// ===================== 夹具 =====================

const NOW = 1_800_000_000_000
const MAX_AGE = 86_400_000
const FENCED_JSON = '```json\n{"text":"adopted"}\n```'

/** 真实事件形状的会话日志（turn/start → assistant/message → turn/end）。 */
function makeEvents({ turns = [{ kind: 'completed', text: FENCED_JSON, assistant: true }], baseTime = NOW - 60_000 } = {}) {
  const events = []
  let seq = 1
  let time = baseTime
  for (const turn of turns) {
    events.push({ type: 'turn/start', seq: seq++, time, data: { turn: seq } })
    if (turn.assistant !== false) {
      events.push({
        type: 'assistant/message',
        seq: seq++,
        time,
        data: {
          turn: seq,
          step: 1,
          message: {
            role: 'assistant',
            content: [{ type: 'reasoning', text: 'ignored reasoning' }, { type: 'text', text: turn.text ?? FENCED_JSON }],
          },
        },
      })
    }
    if (turn.kind !== null) {
      events.push({ type: 'turn/end', seq: seq++, time: time + 1000, data: { turn: seq, reason: { kind: turn.kind ?? 'completed' } } })
    }
    time += 2000
  }
  return events
}

/** readSession 返回值（headerKey 可用于测 `session`/`header` 双键容错）。 */
function makeSnapshot({
  id = 'session-test-1',
  createdAt = NOW - 60_000,
  events = makeEvents(),
  headerKey = 'header',
  omitCreatedAt = false,
  live,
} = {}) {
  const header = { type: 'session', version: 4, id, ...(omitCreatedAt ? {} : { createdAt }) }
  const snapshot = { inheritedEventCount: 0, events }
  if (headerKey !== null) snapshot[headerKey] = header
  if (live !== undefined) snapshot.live = live
  return snapshot
}

/** 假 sessionQuery（记录 readSession 调用；handler 可返回快照 / 抛错 / 返回 null）。 */
function makeSessionQuery(handler) {
  const calls = []
  return {
    calls,
    service: {
      async readSession(sessionId) {
        calls.push(sessionId)
        return typeof handler === 'function' ? handler(sessionId) : handler
      },
    },
  }
}

/** 假 subagents（记录 startActivation 调用；adopt 路径不得触发）。 */
function makeSubagents() {
  const calls = []
  return {
    calls,
    service: {
      list: () => ['spawn'],
      getProvider: () => ({ name: 'spawn' }),
      async startActivation(spec) {
        calls.push(spec)
        return {
          childId: `session-child-${calls.length + 1}`,
          result: Promise.resolve({ output: FENCED_JSON, stopReason: 'completed' }),
          dispose: async () => {},
        }
      },
    },
  }
}

function makeExecutor({ sessionQuery, adoptMaxAgeMs = MAX_AGE, now = () => NOW, subagents } = {}) {
  return createSessionExecutor({
    subagents: subagents ?? makeSubagents().service,
    ...(sessionQuery !== undefined ? { sessionQuery } : {}),
    adoptMaxAgeMs,
    now,
  })
}

function adoptRequest(overrides = {}) {
  return {
    node: { id: 'n1', type: 'session', title: 'n1', config: {}, io: {} },
    sessionId: 'session-test-1',
    attempt: 1,
    input: {},
    ...overrides,
  }
}

async function rejectWithCode(promise, code, label) {
  await assert.rejects(promise, (error) => {
    assert.equal(error.code, code, `${label ?? ''}: 期望 .code=${code}，实际 ${String(error.code)}（${error.message}）`)
    return true
  })
}

// ===================== ① 认领条件矩阵 =====================

test('[A44] adopt 成功：读既有会话 → 返回原始 output（不重发 prompt、不自造抽取）', async () => {
  const subagents = makeSubagents()
  const sessionQuery = makeSessionQuery(makeSnapshot())
  const executor = makeExecutor({ sessionQuery: sessionQuery.service, subagents: subagents.service })

  const result = await executor.adopt(adoptRequest())
  assert.deepEqual(result, { sessionId: 'session-test-1', output: FENCED_JSON, stopReason: 'completed' })
  assert.equal(sessionQuery.calls.length, 1, 'readSession 恰好一次')
  assert.equal(sessionQuery.calls[0], 'session-test-1', '只读 journal 提供的 sessionId')
  assert.equal(subagents.calls.length, 0, 'adopt 只读：不得新建会话/重发 prompt')
})

test('[A44] 非终态（aborted/interrupted/error/max-tokens/无 turn/end/live）→ E_ADOPT_NOT_TERMINAL', async () => {
  const cases = [
    { label: 'aborted', events: makeEvents({ turns: [{ kind: 'aborted', assistant: false }] }) },
    { label: 'interrupted', events: makeEvents({ turns: [{ kind: 'interrupted', assistant: false }] }) },
    { label: 'error', events: makeEvents({ turns: [{ kind: 'error', assistant: false }] }) },
    { label: 'max-tokens', events: makeEvents({ turns: [{ kind: 'max-tokens', assistant: false }] }) },
    { label: '无 turn/end', events: makeEvents({ turns: [{ kind: null }] }) },
    { label: 'live=true', live: true },
  ]
  for (const item of cases) {
    const executor = makeExecutor({ sessionQuery: makeSessionQuery(makeSnapshot({ events: item.events, live: item.live })).service })
    await rejectWithCode(executor.adopt(adoptRequest()), 'E_ADOPT_NOT_TERMINAL', item.label)
  }
})

test('[A44] 超窗（header.createdAt 早于 now-adoptMaxAgeMs）→ E_ADOPT_STALE；边界内可认领', async () => {
  const stale = makeExecutor({
    sessionQuery: makeSessionQuery(makeSnapshot({ createdAt: NOW - MAX_AGE - 1000 })).service,
  })
  await rejectWithCode(stale.adopt(adoptRequest()), 'E_ADOPT_STALE', 'createdAt 超窗')

  const boundary = makeExecutor({
    sessionQuery: makeSessionQuery(makeSnapshot({ createdAt: NOW - MAX_AGE })).service,
  })
  const result = await boundary.adopt(adoptRequest())
  assert.equal(result.stopReason, 'completed', '恰好在窗口边界内应可认领（<= adoptMaxAgeMs）')
})

test('[A44] 时间窗回退：header 缺 createdAt 时用最早事件 time（超窗仍拒 / 窗内可认领）', async () => {
  const staleEvents = makeEvents({ baseTime: NOW - MAX_AGE - 60_000 })
  const stale = makeExecutor({
    sessionQuery: makeSessionQuery(makeSnapshot({ events: staleEvents, omitCreatedAt: true })).service,
  })
  await rejectWithCode(stale.adopt(adoptRequest()), 'E_ADOPT_STALE', '回退事件 time 超窗')

  const freshEvents = makeEvents({ baseTime: NOW - 60_000 })
  const fresh = makeExecutor({
    sessionQuery: makeSessionQuery(makeSnapshot({ events: freshEvents, omitCreatedAt: true })).service,
  })
  const result = await fresh.adopt(adoptRequest())
  assert.equal(result.stopReason, 'completed')
})

test('[A44] 无 assistant 文本输出 → E_ADOPT_NO_OUTPUT', async () => {
  for (const item of [
    { label: '无 assistant/message', events: makeEvents({ turns: [{ kind: 'completed', assistant: false }] }) },
    { label: '只有非 text 块', events: [{ type: 'assistant/message', seq: 1, time: NOW - 1000, data: { message: { content: [{ type: 'tool-call', name: 'x' }] } } }, { type: 'turn/end', seq: 2, time: NOW, data: { reason: { kind: 'completed' } } }] },
  ]) {
    const executor = makeExecutor({ sessionQuery: makeSessionQuery(makeSnapshot({ events: item.events })).service })
    await rejectWithCode(executor.adopt(adoptRequest()), 'E_ADOPT_NO_OUTPUT', item.label)
  }
})

test('[A44] readSession 失败 / 返回形状非法 / sessionId 非法 / 无时间戳 → E_ADOPT_UNREADABLE', async () => {
  const thrower = makeExecutor({
    sessionQuery: makeSessionQuery(() => {
      throw new Error('session-persistence unavailable')
    }).service,
  })
  await rejectWithCode(thrower.adopt(adoptRequest()), 'E_ADOPT_UNREADABLE', 'readSession 抛错')

  for (const [label, snapshot] of [
    ['返回 null', null],
    ['缺 events 数组', { header: { type: 'session', createdAt: NOW } }],
    ['events 非数组', { header: { type: 'session', createdAt: NOW }, events: 'nope' }],
    ['缺 createdAt/事件时间', { header: { type: 'session' }, events: [{ type: 'turn/end', data: { reason: { kind: 'completed' } } }, { type: 'assistant/message', data: { message: { content: [{ type: 'text', text: 'x' }] } } }] }],
  ]) {
    const executor = makeExecutor({ sessionQuery: makeSessionQuery(snapshot).service })
    await rejectWithCode(executor.adopt(adoptRequest()), 'E_ADOPT_UNREADABLE', label)
  }

  const emptySessionId = makeExecutor({ sessionQuery: makeSessionQuery(makeSnapshot()).service })
  await rejectWithCode(emptySessionId.adopt(adoptRequest({ sessionId: '' })), 'E_ADOPT_UNREADABLE', 'sessionId 为空')
})

test('[A44] sessionQuery 缺失/无 readSession → 执行器不挂 adopt（降级重跑，不报错）', async () => {
  const subagents = makeSubagents().service
  for (const [label, options] of [
    ['sessionQuery 未注入', { subagents }],
    ['sessionQuery 为 {}', { subagents, sessionQuery: {} }],
    ['readSession 非函数', { subagents, sessionQuery: { readSession: 'nope' } }],
  ]) {
    const executor = makeExecutor(options)
    assert.equal(typeof executor.adopt, 'undefined', `${label}: 不应提供 adopt`)
    assert.equal(executor.check().length, 0, `${label}: 能力预检不应报错（降级可见，不 fail-closed）`)
  }
})

// ===================== ② 防御形状 =====================

test('[A44] 防御形状：session/header 双键、未知事件忽略、末条含 text 的 assistant、多 text 块拼接、reason 字符串容错', async () => {
  const events = [
    { type: 'turn/start', seq: 1, time: NOW - 5000, data: {} },
    { type: 'assistant/message', seq: 2, time: NOW - 5000, data: { message: { content: [{ type: 'text', text: 'old text' }] } } },
    { type: 'some/unknown-event-type', seq: 3, time: NOW - 4000, data: { ignored: true } },
    { type: 'assistant/message', seq: 4, time: NOW - 3000, data: { message: { content: [{ type: 'tool-call', name: 'x' }] } } },
    { type: 'assistant/message', seq: 5, time: NOW - 2000, message: { content: [{ type: 'text', text: 'part-a' }, { type: 'text', text: 'part-b' }] } },
    { type: 'turn/end', seq: 6, time: NOW - 1000, data: { reason: 'completed' } },
  ]
  const executor = makeExecutor({ sessionQuery: makeSessionQuery(makeSnapshot({ events, headerKey: 'session' })).service })
  const result = await executor.adopt(adoptRequest())
  assert.equal(result.output, 'part-a\npart-b', '取最后一条含 text 块的 assistant/message，多 text 块按 \\n 拼接')
})

// ===================== ③ 接线集成（flow-core 桥接 + 工具面） =====================

/** 单 session 节点流程（与内核测试同构）。 */
function adoptFlow() {
  const dsl = {
    id: 'plugin-adopt-flow',
    title: 'plugin-adopt-flow',
    dslVersion: '0.1',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      {
        id: 'n1',
        type: 'session',
        title: 'n1',
        config: {
          executor: 'default',
          prompt: '执行 n1，输出 {"text": ...} 的 JSON',
          outputSchema: { type: 'object', required: ['text'], properties: { text: { type: 'string' } } },
        },
        io: { inputs: {}, outputs: { out: '@result' }, setVariables: {} },
      },
      { id: 'end', type: 'end', title: 'end', config: { value: { obj: { out: '@nodes.n1.outputs.out' } } } },
    ],
    edges: [
      { from: 'start', to: 'n1' },
      { from: 'n1', to: 'end' },
    ],
  }
  const { flow, graph } = validateFlowDefinition(dsl)
  return { dsl, runInput: { flow, graph, rawDsl: dsl } }
}

/** 初始崩溃：spawn 出 sessionId 后立即抛 SimulatedCrash（journal 留 node/spawned）。 */
function makeCrashExecutor(sessionId = 'session-child-1') {
  return {
    kind: 'crash-once',
    async run(args) {
      if (args.ctx?.onSpawned) await args.ctx.onSpawned(sessionId)
      throw new SimulatedCrash('crashed after spawn')
    },
  }
}

async function crashOnce({ runId }) {
  const journal = (await import('../flow-core/index.js')).createMemoryJournal({ runId })
  const { runInput } = adoptFlow()
  const crashExecutor = makeCrashExecutor()
  const engine = new FlowEngine({ executors: { default: crashExecutor, session: crashExecutor }, clock: new VirtualClock(0) })
  // 插件执行器要求活 parentAgent（bridge 从 executorContext 取）；崩溃 run 本身不用，resume 重跑路径需要。
  const executorContext = { parentAgent: { session: { id: 'ses-parent-t5' } } }
  await assert.rejects(engine.run(runInput, { runId, journal, executorContext }), SimulatedCrash)
  return { journal, runInput, executorContext }
}

test('[A44.1 集成] 插件执行器 + flow-core 桥接：crash→resume adopt 成功，不重跑、不新建会话', async () => {
  const runId = 'plugin-adopt-ok'
  const { journal, runInput, executorContext } = await crashOnce({ runId })
  const crashed = (await import('../flow-core/index.js')).fold(journal.snapshot())
  assert.deepEqual(crashed.interrupted, ['n1'])
  assert.equal(crashed.sessionIds.get('n1'), 'session-child-1')

  const subagents = makeSubagents()
  const sessionQuery = makeSessionQuery(makeSnapshot({ id: 'session-child-1' }))
  const executor = makeExecutor({ sessionQuery: sessionQuery.service, subagents: subagents.service })
  const bridge = createBridgeExecutor({ executor })
  const engine = new FlowEngine({ executors: { default: bridge, session: bridge }, clock: new VirtualClock(0) })
  const result = await engine.resume(runInput, runId, { journal, executorContext })

  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(subagents.calls.length, 0, 'adopt 成功后不得新建会话（不重跑）')
  assert.equal(sessionQuery.calls.length, 1)
  assert.equal(sessionQuery.calls[0], 'session-child-1', 'sessionId 来自同 run journal')
  assert.equal(result.nodes.n1.adopted, true)
  assert.deepEqual(result.nodes.n1.output, { text: 'adopted' })

  const types = journal.snapshot().map((entry) => entry.event)
  assert.ok(types.includes('node/adopted'))
  assert.ok(!types.includes('node/adopt-skipped'))
  const settled = journal
    .snapshot()
    .find((entry) => entry.event === 'node/settled' && entry.payload?.nodeId === 'n1')
  assert.equal(settled.payload.adopted, true)
})

test('[A44.2 集成] 非终态 → node/adopt-skipped(E_ADOPT_NOT_TERMINAL) 落账 + 回退重跑（calls 增）', async () => {
  const runId = 'plugin-adopt-skip'
  const { journal, runInput, executorContext } = await crashOnce({ runId })
  const subagents = makeSubagents()
  const sessionQuery = makeSessionQuery(makeSnapshot({ id: 'session-child-1', events: makeEvents({ turns: [{ kind: 'aborted', assistant: false }] }) }))
  const executor = makeExecutor({ sessionQuery: sessionQuery.service, subagents: subagents.service })
  const bridge = createBridgeExecutor({ executor })
  const engine = new FlowEngine({ executors: { default: bridge, session: bridge }, clock: new VirtualClock(0) })
  const result = await engine.resume(runInput, runId, { journal, executorContext })

  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(sessionQuery.calls.length, 1, '探测一次')
  assert.equal(subagents.calls.length, 1, 'adopt 未成立 → 回退重跑恰好一次')
  const skipped = journal
    .snapshot()
    .filter((entry) => entry.event === 'node/adopt-skipped')
    .map((entry) => entry.payload)
  assert.equal(skipped.length, 1)
  assert.deepEqual(skipped[0], { nodeId: 'n1', attempt: 1, sessionId: 'session-child-1', reason: 'E_ADOPT_NOT_TERMINAL' })
  const types = journal.snapshot().map((entry) => entry.event)
  assert.ok(!types.includes('node/adopted'))
  assert.equal(result.nodes.n1.adopted, false)
})

test('[A44.6 集成] sessionQuery 缺失 → 执行器无 adopt → 不记 skipped、直接重跑', async () => {
  const runId = 'plugin-adopt-nosq'
  const { journal, runInput, executorContext } = await crashOnce({ runId })
  const subagents = makeSubagents()
  const executor = makeExecutor({ subagents: subagents.service }) // 不传 sessionQuery
  assert.equal(typeof executor.adopt, 'undefined')
  const bridge = createBridgeExecutor({ executor })
  const engine = new FlowEngine({ executors: { default: bridge, session: bridge }, clock: new VirtualClock(0) })
  const result = await engine.resume(runInput, runId, { journal, executorContext })

  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(subagents.calls.length, 1, '无 adopt → 重跑')
  const types = journal.snapshot().map((entry) => entry.event)
  assert.ok(!types.includes('node/adopt-skipped'))
  assert.ok(!types.includes('node/adopted'))
})

// ---------- 工具面端到端：apply → flow_resume（证明 index.js 把 sessionQuery 传进执行器） ----------

const FLOW_DSL = adoptFlow().dsl

/** 工具面测试上下文（fake host services；参考 m1-storage.test.mjs 写法）。 */
function makeCtx({ sessionQuery, startActivation } = {}) {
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
      startActivation: startActivation ?? (async () => { throw new Error('unexpected startActivation') }),
    },
    agents: { get: () => undefined },
    sessionQuery: sessionQuery ?? { readSession: async () => ({}) },
    get: (key) => ({ jobs: { start() {} }, timer: { interval() {} } }[key]),
    effect: (fn) => fn(),
    logger: { info: (message) => logs.push(String(message)), warn: (message) => logs.push(String(message)) },
  }
  return { ctx, tools, logs }
}

function execCtx(cwd) {
  return { agent: { session: { id: 'ses-parent-t5' } }, cwd, signal: new AbortController().signal }
}

test('[A44.1 工具面] apply 接线 sessionQuery → flow_resume 认领成功（journal node/adopted、不新建会话）', async () => {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'm1-t5-adopt-'))
  try {
    const root = path.join(workspace, '.dsh-flow')
    const runsDir = path.join(root, 'runs')
    fs.mkdirSync(runsDir, { recursive: true })
    const runId = 'R-t5-adopt-e2e'

    // 1) 预置崩溃现场：node/spawned(session-child-1) 后崩溃，run 未收口
    const { runInput } = adoptFlow()
    const crashExecutor = makeCrashExecutor()
    const crashEngine = new FlowEngine({ executors: { default: crashExecutor, session: crashExecutor }, clock: new VirtualClock(0) })
    await assert.rejects(crashEngine.run(runInput, { runId, journalDir: runsDir }), SimulatedCrash)

    // 2) 插件装载（sessionQuery 有 readSession）→ flow_resume
    const subagents = makeSubagents()
    const sessionQuery = makeSessionQuery(makeSnapshot({ id: 'session-child-1' }))
    const { ctx, tools, logs } = makeCtx({ sessionQuery: sessionQuery.service, startActivation: subagents.service.startActivation })
    apply(ctx, { engine: 'flow-core', nodeTimeoutMs: 5000, storageDir: root, anchorEnabled: false })
    assert.ok(tools.has('flow_resume'), 'flow_resume 应已注册')
    assert.ok(
      logs.some((line) => line.includes('adopt=on')),
      `启动日志应可见 adopt=on：${JSON.stringify(logs)}`,
    )

    const result = await tools.get('flow_resume').execute({ runId }, execCtx(workspace))
    assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
    assert.equal(subagents.calls.length, 0, 'flow_resume adopt 后不得新建会话（不重跑）')
    assert.equal(sessionQuery.calls.length, 1)

    const read = readJournal({ dir: runsDir, runId })
    const types = read.entries.map((entry) => entry.event)
    assert.ok(types.includes('node/adopted'), `journal 应有 node/adopted：${JSON.stringify(types)}`)
    assert.ok(!types.includes('node/adopt-skipped'))
    const settled = read.entries.find((entry) => entry.event === 'node/settled' && entry.payload?.nodeId === 'n1')
    assert.equal(settled.payload.adopted, true)
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})

test('[config] adoptMaxAgeMs：默认 86400000、非法值抛 E_CONFIG_INVALID、缺失 readSession 可见降级', () => {
  assert.throws(() => {
    const { ctx } = makeCtx()
    apply(ctx, { engine: 'flow-core', adoptMaxAgeMs: '24h' })
  }, /E_CONFIG_INVALID/)
  assert.throws(() => {
    const { ctx } = makeCtx()
    apply(ctx, { engine: 'flow-core', adoptMaxAgeMs: -1 })
  }, /E_CONFIG_INVALID/)

  const { ctx, logs } = makeCtx()
  apply(ctx, { engine: 'flow-core' })
  assert.ok(
    logs.some((line) => line.includes('adoptMaxAgeMs=86400000')),
    `默认时间窗应写入启动日志：${JSON.stringify(logs)}`,
  )

  const customCtx = makeCtx()
  apply(customCtx.ctx, { engine: 'flow-core', adoptMaxAgeMs: 1000 })
  assert.ok(customCtx.logs.some((line) => line.includes('adoptMaxAgeMs=1000')))

  // sessionQuery 在但缺 readSession → 不挂 adopt，装载期高告警（不 fail-closed）
  const degraded = makeCtx({ sessionQuery: {} })
  apply(degraded.ctx, { engine: 'flow-core' })
  assert.ok(
    degraded.logs.some((line) => line.includes('缺少 readSession')),
    `应可见降级告警：${JSON.stringify(degraded.logs)}`,
  )
  assert.ok(degraded.logs.some((line) => line.includes('adopt=off')))
})

// 说明：FLOW_DSL 常量保留给后续真机 R-m1-02 复用（当前工具面用例直接使用 adoptFlow().dsl）。
void FLOW_DSL
