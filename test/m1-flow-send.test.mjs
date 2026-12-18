/**
 * M1.2 T-4 · `flow_send` 续接入口（docs/11 §15.2 / 台账 §8.5 CR-2026-11-13-02）。
 *
 * 依据：宿主续接原语 `subagents.sendMessage(senderAgent, targetSessionId, content, { signal })`；
 * 目标 = flow 节点子会话（header.parentSession === 发起 run 的会话）；发送后冷恢复并轮询 readSession
 * 至新 turn/end。**不写 journal / 不改 run 终态 / 不改 gate·permTier**。
 *
 * 三段：
 *   ① `createFlowSend` 纯函数矩阵（正例 / 父会话不匹配 / live 双驱动 / exec.agent 缺失 / 超时 / 不写）；
 *   ② `findSpawnedSessionId` 纯函数（最新 attempt / 精确 attempt / 无匹配）；
 *   ③ 工具面端到端（apply → flow_send.execute：journal 字节不变 + 工具数=5 + 无 node/spawned 拒绝零发送）。
 *
 * 真事件形状（与 m1-adopt 同源）：`turn/end.data.reason.kind`、`assistant/message.data.message.content[]`；
 * readSession 返回 `{ header|session, events, live? }`。
 */

import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { mkdtemp, readFile, rm } from 'node:fs/promises'

import { createFlowSend, findSpawnedSessionId, normalizeWaitMs, DEFAULT_WAIT_MS } from '../lib/continuation.js'
import { apply } from '../index.js'
import { FlowEngine, SimulatedCrash, VirtualClock, validateFlowDefinition } from '../flow-core/index.js'

// ===================== 夹具 =====================

/** 真实事件形状的会话日志（turn/start → assistant/message → turn/end）。 */
function makeEvents({ turns = [{ kind: 'completed', text: 'baseline text' }], baseTime = 1_000_000 } = {}) {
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
        data: { turn: seq, step: 1, message: { role: 'assistant', content: [{ type: 'text', text: turn.text ?? 'baseline text' }] } },
      })
    }
    if (turn.kind !== null) {
      events.push({ type: 'turn/end', seq: seq++, time: time + 1, data: { turn: seq, reason: { kind: turn.kind ?? 'completed' } } })
    }
    time += 2
  }
  return events
}

/** readSession 返回值（header 含 parentSession，供授权校验）。 */
function makeSnapshot({ id = 'session-child-1', parentSession = 'ses-parent', live, events = makeEvents(), headerKey = 'header' } = {}) {
  const header = { type: 'session', version: 4, id, parentSession, createdAt: 1_000_000 }
  const snapshot = { inheritedEventCount: 0, events }
  snapshot[headerKey] = header
  if (live !== undefined) snapshot.live = live
  return snapshot
}

/** 假 subagents（记录 sendMessage；可选抛错）。 */
function makeSendSubagents({ onSend } = {}) {
  const calls = []
  return {
    calls,
    service: {
      list: () => ['spawn'],
      getProvider: (name) => (name === 'spawn' ? { name: 'spawn' } : undefined),
      startActivation: async () => {
        throw new Error('unexpected startActivation')
      },
      async sendMessage(sender, targetSessionId, content, opts) {
        calls.push({ sender, targetSessionId, content, opts })
        if (typeof onSend === 'function') return onSend({ sender, targetSessionId, content, opts })
        return `msg-${calls.length}`
      },
    },
  }
}

/** 假 sessionQuery（按调用次数返回快照；handler 可为函数或固定快照）。 */
function makeSessionQuery(handler) {
  const calls = []
  return {
    calls,
    service: {
      async readSession(sessionId) {
        calls.push(sessionId)
        return typeof handler === 'function' ? handler(sessionId, calls.length) : handler
      },
    },
  }
}

const CALLER_AGENT = { session: { id: 'ses-parent' } }

// ===================== ① createFlowSend 纯函数矩阵 =====================

test('[T-4 正例] 发送正确三元组 + 轮询到新 turn/end → 返回 output', async () => {
  const subagents = makeSendSubagents()
  // 第 1 次 readSession = 基线（1 个 completed turn）；第 2 次 = 新 completed turn + assistant text
  const sessionQuery = makeSessionQuery((id, n) =>
    n === 1
      ? makeSnapshot({ id, parentSession: 'ses-parent', events: makeEvents({ turns: [{ kind: 'completed', text: 'old' }] }) })
      : makeSnapshot({ id, parentSession: 'ses-parent', events: makeEvents({ turns: [{ kind: 'completed', text: 'old' }, { kind: 'completed', text: 'new-answer' }] }) }),
  )
  const flowSend = createFlowSend({ subagents: subagents.service, sessionQuery: sessionQuery.service })

  const result = await flowSend({
    runId: 'R-fs-1', nodeId: 'n1', attempt: 1, message: 'continue please', waitMs: 60_000,
    callerAgent: CALLER_AGENT, callerSessionId: 'ses-parent', sessionId: 'session-child-1',
  })

  assert.equal(result.ok, true, JSON.stringify(result.error))
  assert.equal(result.output, 'new-answer', '抽取末条 completed turn 的末条 assistant text')
  assert.equal(result.stopReason, 'completed')
  assert.equal(result.messageId, 'msg-1')
  assert.equal(result.sessionId, 'session-child-1')

  assert.equal(subagents.calls.length, 1)
  assert.equal(subagents.calls[0].sender, CALLER_AGENT, 'sender 必须是工具调用方 exec.agent')
  assert.equal(subagents.calls[0].targetSessionId, 'session-child-1', 'target 必须是 node/spawned 的 sessionId')
  assert.deepEqual(subagents.calls[0].content, [{ type: 'text', text: 'continue please' }])
  assert.ok(subagents.calls[0].opts && typeof subagents.calls[0].opts === 'object', '第 4 参 opts 应传入（signal）')
})

test('[T-4 拒绝] caller 不是目标 parentSession → E_PERM_DENIED（零发送）', async () => {
  const subagents = makeSendSubagents()
  const sessionQuery = makeSessionQuery(makeSnapshot({ id: 'session-child-1', parentSession: 'ses-OTHER' }))
  const flowSend = createFlowSend({ subagents: subagents.service, sessionQuery: sessionQuery.service })

  const result = await flowSend({
    runId: 'R-fs-2', nodeId: 'n1', attempt: 1, message: 'hi', waitMs: 60_000,
    callerAgent: CALLER_AGENT, callerSessionId: 'ses-parent', sessionId: 'session-child-1',
  })

  assert.equal(result.ok, false)
  assert.equal(result.error.code, 'E_PERM_DENIED')
  assert.equal(subagents.calls.length, 0, '父会话不匹配：零发送')
})

test('[T-4 拒绝] 目标 live=true → E_SESSION_BUSY（零发送，避免双驱动）', async () => {
  const subagents = makeSendSubagents()
  const sessionQuery = makeSessionQuery(makeSnapshot({ id: 'session-child-1', parentSession: 'ses-parent', live: true }))
  const flowSend = createFlowSend({ subagents: subagents.service, sessionQuery: sessionQuery.service })

  const result = await flowSend({
    runId: 'R-fs-4', nodeId: 'n1', attempt: 1, message: 'hi', waitMs: 60_000,
    callerAgent: CALLER_AGENT, callerSessionId: 'ses-parent', sessionId: 'session-child-1',
  })

  assert.equal(result.ok, false)
  assert.equal(result.error.code, 'E_SESSION_BUSY')
  assert.equal(subagents.calls.length, 0, 'live=true：零发送')
})

test('[T-4 拒绝] exec.agent 缺失 → E_SESSION_UNAVAILABLE（零发送）', async () => {
  const subagents = makeSendSubagents()
  const sessionQuery = makeSessionQuery(makeSnapshot())
  const flowSend = createFlowSend({ subagents: subagents.service, sessionQuery: sessionQuery.service })

  const noAgent = await flowSend({
    runId: 'R-fs-5', nodeId: 'n1', message: 'hi',
    callerSessionId: 'ses-parent', sessionId: 'session-child-1',
  })
  assert.equal(noAgent.ok, false)
  assert.equal(noAgent.error.code, 'E_SESSION_UNAVAILABLE')
  assert.equal(subagents.calls.length, 0)
  assert.equal(sessionQuery.calls.length, 0, 'agent 缺失：连 readSession 都不该发生')

  const noSession = await flowSend({
    runId: 'R-fs-5', nodeId: 'n1', message: 'hi',
    callerAgent: {}, callerSessionId: 'ses-parent', sessionId: 'session-child-1',
  })
  assert.equal(noSession.ok, false)
  assert.equal(noSession.error.code, 'E_SESSION_UNAVAILABLE')
  assert.equal(subagents.calls.length, 0)
})

test('[T-4 超时] 永不出新 turn/end → E_CONTINUE_TIMEOUT（消息已投递，返回 messageId）', async () => {
  const subagents = makeSendSubagents()
  const sessionQuery = makeSessionQuery(makeSnapshot({ id: 'session-child-1', parentSession: 'ses-parent' }))
  // 虚拟时钟：每次 sleep 推进 50ms，让 waitMs=1000 在 20 次迭代后到点（确定性、免真实 1s 等待）
  let clock = 0
  const flowSend = createFlowSend({
    subagents: subagents.service,
    sessionQuery: sessionQuery.service,
    now: () => clock,
    sleep: async () => { clock += 50 },
    pollIntervalMs: 1,
  })

  const result = await flowSend({
    runId: 'R-fs-6', nodeId: 'n1', attempt: 1, message: 'hi', waitMs: 1000,
    callerAgent: CALLER_AGENT, callerSessionId: 'ses-parent', sessionId: 'session-child-1',
  })

  assert.equal(result.ok, false)
  assert.equal(result.error.code, 'E_CONTINUE_TIMEOUT')
  assert.equal(result.error.messageId, 'msg-1', '超时仍需如实返回已投递的 messageId')
  assert.equal(result.error.delivered, true)
  assert.equal(subagents.calls.length, 1, '消息必须已发送')
})

test('[T-4] normalizeWaitMs：缺省 60000、钳制 [1000, 300000]', () => {
  assert.equal(normalizeWaitMs(undefined), DEFAULT_WAIT_MS)
  assert.equal(normalizeWaitMs(null), DEFAULT_WAIT_MS)
  assert.equal(normalizeWaitMs('x'), DEFAULT_WAIT_MS)
  assert.equal(normalizeWaitMs(1), 1000)
  assert.equal(normalizeWaitMs(999), 1000)
  assert.equal(normalizeWaitMs(60_000), 60_000)
  assert.equal(normalizeWaitMs(400_000), 300_000)
})

// ===================== ② findSpawnedSessionId 纯函数 =====================

function spawned(nodeId, attempt, sessionId) {
  return { event: 'node/spawned', payload: { nodeId, attempt, sessionId } }
}

test('[T-4] findSpawnedSessionId：缺省取最新 attempt；精确 attempt 匹配；无匹配 undefined', () => {
  const entries = [
    { event: 'run/created', payload: { runId: 'R' } },
    spawned('n1', 1, 'sess-n1-1'),
    spawned('n1', 2, 'sess-n1-2'),
    spawned('n2', 1, 'sess-n2-1'),
    { event: 'node/settled', payload: { nodeId: 'n1' } },
  ]

  assert.deepEqual(findSpawnedSessionId(entries, { nodeId: 'n1' }), { sessionId: 'sess-n1-2', attempt: 2 })
  assert.deepEqual(findSpawnedSessionId(entries, { nodeId: 'n1', attempt: 1 }), { sessionId: 'sess-n1-1', attempt: 1 })
  assert.equal(findSpawnedSessionId(entries, { nodeId: 'n3' }), undefined, '无该 node 的 node/spawned')
  assert.equal(findSpawnedSessionId(entries, { nodeId: 'n1', attempt: 99 }), undefined, '精确 attempt 无匹配')
  assert.equal(findSpawnedSessionId([], { nodeId: 'n1' }), undefined)
  assert.equal(findSpawnedSessionId(entries, { nodeId: '' }), undefined)
})

// ===================== ③ 工具面端到端 =====================

/** 单 session 节点流程（内核原生 DSL；节点无 sessionMode，node/spawned payload 仅 {nodeId, attempt, sessionId}）。 */
function singleNodeFlow() {
  return {
    id: 'flow-send-flow',
    title: 'flow-send-flow',
    dslVersion: '0.1',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      { id: 'n1', type: 'session', title: 'n1', config: { executor: 'default', prompt: 'do n1' }, io: { inputs: {}, outputs: {}, setVariables: {} } },
      { id: 'end', type: 'end', title: 'end', config: { value: { obj: {} } } },
    ],
    edges: [
      { from: 'start', to: 'n1' },
      { from: 'n1', to: 'end' },
    ],
  }
}

/** 崩溃执行器：spawn 出 sessionId 后立即 SimulatedCrash（journal 留 node/spawned，run 未收口）。 */
function makeCrashExecutor(sessionId) {
  return {
    kind: 'crash-once',
    async run(args) {
      if (args.ctx?.onSpawned) await args.ctx.onSpawned(sessionId)
      throw new SimulatedCrash('crashed after spawn')
    },
  }
}

/** 用 flow-core 内核把 node/spawned 写进磁盘 journal（返回 journal 文件绝对路径）。 */
async function seedJournal({ runsDir, runId, nodeId = 'n1', sessionId = 'session-child-flow-send' }) {
  const dsl = singleNodeFlow()
  const { flow, graph } = validateFlowDefinition(dsl)
  const engine = new FlowEngine({
    executors: { default: makeCrashExecutor(sessionId), session: makeCrashExecutor(sessionId) },
    clock: new VirtualClock(0),
  })
  await assert.rejects(engine.run({ flow, graph, rawDsl: dsl }, { runId, journalDir: runsDir }), SimulatedCrash)
  return path.join(runsDir, `${runId}.jsonl`)
}

/** 工具面测试上下文（fake host services；含 sendMessage + readSession）。 */
function makeCtx({ sessionQuery, sendMessage } = {}) {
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
      startActivation: async () => {
        throw new Error('unexpected startActivation')
      },
      sendMessage: sendMessage ?? (async () => 'msg-e2e'),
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
  return { agent: { session: { id: 'ses-parent' } }, cwd, signal: new AbortController().signal }
}

test('[T-4 不写 journal + 工具面] flow_send 执行前后 journal 文件字节不变；正例输出正确', async () => {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'm1-t4-send-'))
  try {
    const root = path.join(workspace, '.dsh-flow')
    const runsDir = path.join(root, 'runs')
    fs.mkdirSync(runsDir, { recursive: true })
    const runId = 'R-T4-SEND-OK'
    const journalFile = await seedJournal({ runsDir, runId, nodeId: 'n1', sessionId: 'session-child-flow-send' })

    const subagents = makeSendSubagents()
    const sessionQuery = makeSessionQuery((id, n) =>
      n === 1
        ? makeSnapshot({ id, parentSession: 'ses-parent', events: makeEvents({ turns: [{ kind: 'completed', text: 'old' }] }) })
        : makeSnapshot({ id, parentSession: 'ses-parent', events: makeEvents({ turns: [{ kind: 'completed', text: 'old' }, { kind: 'completed', text: 'continuation-output' }] }) }),
    )
    const { ctx, tools } = makeCtx({ sessionQuery: sessionQuery.service, sendMessage: subagents.service.sendMessage })
    apply(ctx, { engine: 'flow-core', storageDir: root, anchorEnabled: false })

    assert.ok(tools.has('flow_send'), 'flow_send 应已注册')
    assert.equal(tools.size, 5, '工具面应为 5 件套')

    const before = await readFile(journalFile)
    const result = await tools.get('flow_send').execute({ runId, nodeId: 'n1', message: 'please continue' }, execCtx(workspace))
    const after = await readFile(journalFile)

    assert.equal(result.ok, true, JSON.stringify(result.error))
    assert.equal(result.sessionId, 'session-child-flow-send')
    assert.equal(result.output, 'continuation-output')
    assert.equal(result.stopReason, 'completed')
    assert.equal(subagents.calls.length, 1)
    assert.deepEqual(subagents.calls[0].content, [{ type: 'text', text: 'please continue' }])

    assert.deepEqual(after, before, 'flow_send 不得写 journal（执行前后字节不变）')
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})

test('[T-4 拒绝零发送] nodeId 不在该 run journal（无 node/spawned）→ E_INVALID_ARGUMENT（零发送）', async () => {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'm1-t4-send-'))
  try {
    const root = path.join(workspace, '.dsh-flow')
    const runsDir = path.join(root, 'runs')
    fs.mkdirSync(runsDir, { recursive: true })
    const runId = 'R-T4-SEND-NOSPAWN'
    await seedJournal({ runsDir, runId, nodeId: 'n1', sessionId: 'session-child-flow-send' })

    const subagents = makeSendSubagents()
    const sessionQuery = makeSessionQuery(makeSnapshot({ id: 'session-child-flow-send', parentSession: 'ses-parent' }))
    const { ctx, tools } = makeCtx({ sessionQuery: sessionQuery.service, sendMessage: subagents.service.sendMessage })
    apply(ctx, { engine: 'flow-core', storageDir: root, anchorEnabled: false })

    const result = await tools.get('flow_send').execute({ runId, nodeId: 'n-missing', message: 'hi' }, execCtx(workspace))
    assert.equal(result.ok, false)
    assert.equal(result.error.code, 'E_INVALID_ARGUMENT')
    assert.equal(subagents.calls.length, 0, 'node/spawned 归属校验失败：零发送')
    assert.equal(sessionQuery.calls.length, 0, '未解析到 sessionId：不读会话')
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})

test('[T-4 工具面] apply 后 tools.has(flow_send) 且总数=5', () => {
  const { ctx, tools } = makeCtx()
  apply(ctx, { engine: 'flow-core' })
  assert.ok(tools.has('flow_send'))
  assert.equal(tools.size, 5)
  assert.deepEqual([...tools.keys()].sort(), ['flow_list', 'flow_resume', 'flow_run', 'flow_send', 'flow_status'])
})

// ===================== ④ 对抗复核新增（GLM 接管轮） =====================

test('[T-4 攻D] runId 穿越（../、绝对路径、超长）→ B1 拒绝（零发送、零读会话）', async () => {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'm1-t4-send-'))
  try {
    const root = path.join(workspace, '.dsh-flow')
    const subagents = makeSendSubagents()
    const sessionQuery = makeSessionQuery(makeSnapshot({ id: 'session-child-flow-send', parentSession: 'ses-parent' }))
    const { ctx, tools } = makeCtx({ sessionQuery: sessionQuery.service, sendMessage: subagents.service.sendMessage })
    apply(ctx, { engine: 'flow-core', storageDir: root, anchorEnabled: false })
    const tool = tools.get('flow_send')
    for (const runId of ['../evil', 'R\\..\\..\\evil', 'C:\\absolute\\path', 'a'.repeat(300)]) {
      const result = await tool.execute({ runId, nodeId: 'n1', message: 'hi' }, execCtx(workspace))
      assert.equal(result.ok, false, `runId=${runId.slice(0, 12)}… 必须被拒`)
      assert.match(result.error.code, /^E_(RUN_ID_INVALID|INVALID_ARGUMENT|RUN_NOT_FOUND|RUN_MISSING)/, `runId=${runId.slice(0, 12)}… 错误码=${result.error.code}`)
    }
    assert.equal(subagents.calls.length, 0, 'B1 拒绝：零发送')
    assert.equal(sessionQuery.calls.length, 0, 'B1 拒绝：零读会话')
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})

test('[T-4 攻E] message 超 256KB → E_INVALID_ARGUMENT（零发送、零读会话）', async () => {
  const subagents = makeSendSubagents()
  const sessionQuery = makeSessionQuery(makeSnapshot({ id: 'session-child-1', parentSession: 'ses-parent' }))
  const flowSend = createFlowSend({ subagents: subagents.service, sessionQuery: sessionQuery.service })
  const huge = 'x'.repeat(256 * 1024 + 1)

  const result = await flowSend({
    runId: 'R-fs-E', nodeId: 'n1', attempt: 1, message: huge, waitMs: 60_000,
    callerAgent: CALLER_AGENT, callerSessionId: 'ses-parent', sessionId: 'session-child-1',
  })
  assert.equal(result.ok, false)
  assert.equal(result.error.code, 'E_INVALID_ARGUMENT')
  assert.ok(result.error.message.includes('too large'))
  assert.equal(subagents.calls.length, 0, '超大 message：零发送')
  assert.equal(sessionQuery.calls.length, 0, '超大 message：零读会话')

  // 工具面同样早拒（在解析 journal 之前）
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'm1-t4-send-'))
  try {
    const root = path.join(workspace, '.dsh-flow')
    fs.mkdirSync(path.join(root, 'runs'), { recursive: true })
    const runId = 'R-T4-SEND-BIG'
    await seedJournal({ runsDir: path.join(root, 'runs'), runId })
    const { ctx, tools } = makeCtx({ sessionQuery: sessionQuery.service, sendMessage: subagents.service.sendMessage })
    apply(ctx, { engine: 'flow-core', storageDir: root, anchorEnabled: false })
    const tool = await tools.get('flow_send').execute({ runId, nodeId: 'n1', message: huge }, execCtx(workspace))
    assert.equal(tool.ok, false)
    assert.equal(tool.error.code, 'E_INVALID_ARGUMENT')
    assert.equal(subagents.calls.length, 0)
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})

test('[T-4 攻H] 新 turn 非 completed（error）→ stopReason 透传、output=null（半成品不当结果）', async () => {
  const subagents = makeSendSubagents()
  const sessionQuery = makeSessionQuery((id, n) =>
    n === 1
      ? makeSnapshot({ id, parentSession: 'ses-parent', events: makeEvents({ turns: [{ kind: 'completed', text: 'old' }] }) })
      : makeSnapshot({
          id, parentSession: 'ses-parent',
          events: makeEvents({ turns: [{ kind: 'completed', text: 'old' }, { kind: 'error', text: 'partial half-baked' }] }),
        }),
  )
  const flowSend = createFlowSend({ subagents: subagents.service, sessionQuery: sessionQuery.service })

  const result = await flowSend({
    runId: 'R-fs-H1', nodeId: 'n1', attempt: 1, message: 'go', waitMs: 60_000,
    callerAgent: CALLER_AGENT, callerSessionId: 'ses-parent', sessionId: 'session-child-1',
  })
  assert.equal(result.ok, true)
  assert.equal(result.stopReason, 'error')
  assert.equal(result.output, null, '非 completed 收口：output 必须为 null（不把半成品文本当结果）')
})

test('[T-4 攻H2] 新 turn 无 assistant text（立即中断）→ 不得回读旧 turn 文本（output=null）', async () => {
  const subagents = makeSendSubagents()
  // 基线 1 个 completed turn（text=old）；续接轮只有 turn/start + turn/end(interrupted)，无 assistant/message
  const sessionQuery = makeSessionQuery((id, n) =>
    n === 1
      ? makeSnapshot({ id, parentSession: 'ses-parent', events: makeEvents({ turns: [{ kind: 'completed', text: 'old' }] }) })
      : makeSnapshot({
          id, parentSession: 'ses-parent',
          events: [
            ...makeEvents({ turns: [{ kind: 'completed', text: 'old' }] }),
            { type: 'turn/start', seq: 90, data: { turn: 90 } },
            { type: 'turn/end', seq: 91, data: { turn: 91, reason: { kind: 'interrupted' } } },
          ],
        }),
  )
  const flowSend = createFlowSend({ subagents: subagents.service, sessionQuery: sessionQuery.service })

  const result = await flowSend({
    runId: 'R-fs-H2', nodeId: 'n1', attempt: 1, message: 'go', waitMs: 60_000,
    callerAgent: CALLER_AGENT, callerSessionId: 'ses-parent', sessionId: 'session-child-1',
  })
  assert.equal(result.ok, true)
  assert.equal(result.stopReason, 'interrupted')
  assert.equal(result.output, null, '新 turn 无 assistant text：不得回读基线旧文本充当 output')
})
