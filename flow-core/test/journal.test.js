/**
 * Journal / resume 用例（对应 docs/05 A21–A27；MVP 核心差异点）。
 *
 * 关键语义：
 * - fold(journal) 是纯函数（同一 journal 两次 fold 深相等）；
 * - 崩溃后 resume：已完成节点不重跑、未完成节点 attempt+1、有 sessionId 时优先 adopt；
 * - journal 写失败 / owner.lock 冲突 → fail-closed。
 */

import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'

import {
  FlowEngine,
  FakeSessionExecutor,
  VirtualClock,
  JournalWriter,
  createMemoryJournal,
  readJournal,
  verifyJournal,
  replayJournal,
  fold,
  journalFilePath,
  validateFlowDefinition,
  SimulatedCrash,
  ERROR_CODES,
} from '../index.js'
import { linearSessionFlow, sessionNode, flowDef, runFlow, cleanup, tempDir, readExample } from './helpers.mjs'

/** Map/Set 结构的可比较序列化（fold 对拍用）。 */
function serializeFold(state) {
  return {
    flowId: state.flowId,
    flowHash: state.flowHash,
    variables: state.variables,
    nodeStates: [...state.nodeStates].sort(([a], [b]) => (a < b ? -1 : 1)).map(([id, value]) => ({
      id,
      status: value.status,
      attempts: value.attempts,
      output: value.output,
      outputs: value.outputs,
      error: value.error,
      sessionId: value.sessionId ?? null,
    })),
    edgeStates: [...state.edgeStates].sort(([a], [b]) => (a < b ? -1 : 1)),
    final: state.final,
    interrupted: state.interrupted,
    nodeExecutionCount: state.nodeExecutionCount,
    retryCount: state.retryCount,
    lastSeq: state.lastSeq,
  }
}

test('[A21] 崩溃后 fold(journal) 与崩溃前一致，且两次 fold 深相等（纯函数）', async () => {
  const flow = linearSessionFlow({ count: 3 })
  const fake = new FakeSessionExecutor({ defaultBehavior: (args) => ({ kind: 'ok', output: { node: args.node.id } }) })
  const clock = new VirtualClock(0)
  const journal = createMemoryJournal({ runId: 'crash-run' })
  const { flow: compiledFlow, graph } = validateFlowDefinition(flow)
  const engine = new FlowEngine({ executors: { default: fake, session: fake }, clock })
  await assert.rejects(
    engine.run(
      { flow: compiledFlow, graph, rawDsl: flow },
      { runId: 'crash-run', journal, hooks: { afterNodeSettled: (nodeId) => { if (nodeId === 'n2') throw new SimulatedCrash('crash after n2') } } },
    ),
    SimulatedCrash,
  )
  const records = journal.snapshot()
  const foldFirst = fold(records)
  const foldSecond = fold(records)
  assert.deepEqual(serializeFold(foldFirst), serializeFold(foldSecond))
  assert.equal(foldFirst.final, null)
  assert.equal(foldFirst.nodeStates.get('n1').status, 'succeeded')
  assert.equal(foldFirst.nodeStates.get('n2').status, 'succeeded')
  assert.equal(foldFirst.nodeStates.get('n3').status, 'pending')
  assert.deepEqual(foldFirst.interrupted, [])
  // hash 链完整
  const verified = verifyJournal(records)
  assert.equal(verified.ok, true, JSON.stringify(verified.firstBroken))
})

test('[A22] 崩溃后续跑：已完成节点不重跑，只补跑未完成节点', async () => {
  const flow = linearSessionFlow({ count: 3 })
  const fake = new FakeSessionExecutor({ defaultBehavior: (args) => ({ kind: 'ok', output: { node: args.node.id } }) })
  const clock = new VirtualClock(0)
  const journal = createMemoryJournal({ runId: 'resume-run' })
  const { flow: compiledFlow, graph } = validateFlowDefinition(flow)
  const engine1 = new FlowEngine({ executors: { default: fake, session: fake }, clock })
  await assert.rejects(
    engine1.run(
      { flow: compiledFlow, graph, rawDsl: flow },
      { runId: 'resume-run', journal, hooks: { afterNodeSettled: (nodeId) => { if (nodeId === 'n2') throw new SimulatedCrash() } } },
    ),
    SimulatedCrash,
  )
  assert.deepEqual(fake.calls().map((call) => call.nodeId), ['n1', 'n2'])

  const engine2 = new FlowEngine({ executors: { default: fake, session: fake }, clock })
  const result = await engine2.resume({ flow: compiledFlow, graph, rawDsl: flow }, 'resume-run', { journal })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  // 副作用次数：三个节点各 1 次（n1/n2 未重跑）
  assert.deepEqual(fake.calls().map((call) => call.nodeId), ['n1', 'n2', 'n3'])
  assert.equal(fake.calls().filter((call) => call.nodeId === 'n1').length, 1)
  assert.equal(result.nodes.n3.attempts, 1)
  assert.equal(verifyJournal(journal.snapshot()).ok, true)
})

test('[A23] 崩溃点在 node/start 之后（无 sessionId）：replay 标 interrupted，resume 后 attempt+1 重跑', async () => {
  const flow = linearSessionFlow({ count: 2 })
  const fake = new FakeSessionExecutor({ defaultBehavior: (args) => ({ kind: 'ok', output: { node: args.node.id } }) })
  const clock = new VirtualClock(0)
  const journal = createMemoryJournal({ runId: 'interrupted-run' })
  const { flow: compiledFlow, graph } = validateFlowDefinition(flow)
  const engine1 = new FlowEngine({ executors: { default: fake, session: fake }, clock })
  await assert.rejects(
    engine1.run(
      { flow: compiledFlow, graph, rawDsl: flow },
      { runId: 'interrupted-run', journal, hooks: { afterNodeStart: (nodeId) => { if (nodeId === 'n2') throw new SimulatedCrash() } } },
    ),
    SimulatedCrash,
  )
  const crashed = fold(journal.snapshot())
  assert.equal(crashed.nodeStates.get('n2').status, 'interrupted')
  assert.deepEqual(crashed.interrupted, ['n2'])
  // n1 已 spawn 过（有 sessionId），崩溃的 n2 没有 sessionId → 无法 adopt，只能重跑
  assert.equal(crashed.sessionIds.has('n1'), true)
  assert.equal(crashed.sessionIds.has('n2'), false)

  const engine2 = new FlowEngine({ executors: { default: fake, session: fake }, clock })
  const result = await engine2.resume({ flow: compiledFlow, graph, rawDsl: flow }, 'interrupted-run', { journal })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  // 崩溃发生在 node/start 之后、执行器调用之前 → journal 里有 attempt 1 的 start，resume 以 attempt 2 重跑
  const n2Starts = journal
    .snapshot()
    .filter((entry) => entry.event === 'node/start' && entry.payload.nodeId === 'n2')
    .map((entry) => entry.payload.attempt)
  assert.deepEqual(n2Starts, [1, 2])
  assert.deepEqual(fake.calls().filter((call) => call.nodeId === 'n2').map((call) => call.attempt), [2])
  assert.equal(fake.calls().filter((call) => call.nodeId === 'n1').length, 1)
})

test('[A24] 崩溃点在 node/spawned 之后（有 sessionId）：resume adopt 成功，不重跑', async () => {
  const flow = linearSessionFlow({ count: 1 })
  flow.nodes[1].config.outputSchema = {
    type: 'object',
    required: ['text'],
    properties: { text: { type: 'string' } },
  }
  const fake = new FakeSessionExecutor({
    defaultBehavior: { kind: 'ok', output: { text: 'fresh' } },
    adoptBehavior: { structured: { text: 'adopted-output' } },
  })
  const clock = new VirtualClock(0)
  const journal = createMemoryJournal({ runId: 'adopt-run' })
  const { flow: compiledFlow, graph } = validateFlowDefinition(flow)
  const engine1 = new FlowEngine({ executors: { default: fake, session: fake }, clock })
  await assert.rejects(
    engine1.run(
      { flow: compiledFlow, graph, rawDsl: flow },
      { runId: 'adopt-run', journal, hooks: { afterNodeSpawned: () => { throw new SimulatedCrash() } } },
    ),
    SimulatedCrash,
  )
  const crashed = fold(journal.snapshot())
  assert.deepEqual(crashed.interrupted, ['n1'])
  assert.equal(crashed.sessionIds.get('n1'), 'fake-session:adopt-run:n1:1')
  assert.equal(fake.calls().length, 1)

  const engine2 = new FlowEngine({ executors: { default: fake, session: fake }, clock })
  const result = await engine2.resume({ flow: compiledFlow, graph, rawDsl: flow }, 'adopt-run', { journal })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(fake.calls().length, 1, 'adopt 后不得重跑会话节点')
  assert.equal(result.nodes.n1.adopted, true)
  assert.equal(result.nodes.n1.output.text, 'adopted-output')
  const types = journal.snapshot().map((entry) => entry.event)
  assert.ok(types.includes('node/adopted'))
  assert.equal(fake.adoptLog.length, 1)
})

test('[A25] adopt 输出不合法 → 不 adopt，按策略重跑（不得把非法输出当成功）', async () => {
  const flow = linearSessionFlow({ count: 1 })
  flow.nodes[1].config.outputSchema = {
    type: 'object',
    required: ['text'],
    properties: { text: { type: 'string' } },
  }
  const fake = new FakeSessionExecutor({
    defaultBehavior: { kind: 'ok', output: { text: 'fresh' } },
    adoptBehavior: { structured: { wrong: true } },
  })
  const clock = new VirtualClock(0)
  const journal = createMemoryJournal({ runId: 'adopt-bad-run' })
  const { flow: compiledFlow, graph } = validateFlowDefinition(flow)
  const engine1 = new FlowEngine({ executors: { default: fake, session: fake }, clock })
  await assert.rejects(
    engine1.run(
      { flow: compiledFlow, graph, rawDsl: flow },
      { runId: 'adopt-bad-run', journal, hooks: { afterNodeSpawned: () => { throw new SimulatedCrash() } } },
    ),
    SimulatedCrash,
  )
  const engine2 = new FlowEngine({ executors: { default: fake, session: fake }, clock })
  const result = await engine2.resume({ flow: compiledFlow, graph, rawDsl: flow }, 'adopt-bad-run', { journal })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(fake.calls().length, 2, 'adopt 被拒后必须重跑')
  assert.deepEqual(fake.calls().map((call) => call.attempt), [1, 2])
  assert.equal(result.nodes.n1.adopted, false)
  const types = journal.snapshot().map((entry) => entry.event)
  assert.ok(!types.includes('node/adopted'))
})

test('resume 已收口 run：不再执行、返回 alreadyCompleted', async () => {
  const flow = linearSessionFlow({ count: 2 })
  const fake = new FakeSessionExecutor({ defaultBehavior: (args) => ({ kind: 'ok', output: { node: args.node.id } }) })
  const clock = new VirtualClock(0)
  const journal = createMemoryJournal({ runId: 'done-run' })
  const { flow: compiledFlow, graph } = validateFlowDefinition(flow)
  const engine1 = new FlowEngine({ executors: { default: fake, session: fake }, clock })
  const first = await engine1.run({ flow: compiledFlow, graph, rawDsl: flow }, { runId: 'done-run', journal })
  assert.equal(first.status, 'succeeded')
  const callsBefore = fake.calls().length

  const engine2 = new FlowEngine({ executors: { default: fake, session: fake }, clock })
  const resumed = await engine2.resume({ flow: compiledFlow, graph, rawDsl: flow }, 'done-run', { journal })
  assert.equal(resumed.status, 'succeeded')
  assert.equal(resumed.alreadyCompleted, true)
  assert.equal(fake.calls().length, callsBefore)
  assert.deepEqual(resumed.result, first.result)
})

test('resume 流程定义不一致 → E_JOURNAL_FLOW_MISMATCH', async () => {
  const flow = linearSessionFlow({ count: 1 })
  const fake = new FakeSessionExecutor()
  const clock = new VirtualClock(0)
  const journal = createMemoryJournal({ runId: 'mismatch-run' })
  const { flow: compiledFlow, graph } = validateFlowDefinition(flow)
  const engine1 = new FlowEngine({ executors: { default: fake, session: fake }, clock })
  await assert.rejects(
    engine1.run(
      { flow: compiledFlow, graph, rawDsl: flow },
      { runId: 'mismatch-run', journal, hooks: { afterNodeSettled: (nodeId) => { if (nodeId === 'n1') throw new SimulatedCrash() } } },
    ),
    SimulatedCrash,
  )
  const changed = linearSessionFlow({ count: 1 })
  changed.variables = { added: true }
  const { flow: changedFlow, graph: changedGraph } = validateFlowDefinition(changed)
  const engine2 = new FlowEngine({ executors: { default: fake, session: fake }, clock })
  await assert.rejects(
    engine2.resume({ flow: changedFlow, graph: changedGraph, rawDsl: changed }, 'mismatch-run', { journal }),
    (error) => error.code === 'E_JOURNAL_FLOW_MISMATCH',
  )
})

test('resume 恢复变量写入（varWrites）：下游读取崩溃前已写入的变量', async () => {
  const flow = flowDef({
    id: 'vars-resume',
    variables: {},
    nodes: [
      { id: 'start', type: 'start' },
      sessionNode('n1', { setVariables: { memo: '@result.value' } }),
      sessionNode('n2', { inputs: { memo: '@vars.memo' } }),
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'n1' },
      { from: 'n1', to: 'n2' },
      { from: 'n2', to: 'end' },
    ],
  })
  const fake = new FakeSessionExecutor({
    defaultBehavior: (args) => ({ kind: 'ok', output: { value: `from-${args.node.id}`, got: args.input } }),
  })
  const clock = new VirtualClock(0)
  const journal = createMemoryJournal({ runId: 'vars-run' })
  const { flow: compiledFlow, graph } = validateFlowDefinition(flow)
  const engine1 = new FlowEngine({ executors: { default: fake, session: fake }, clock })
  await assert.rejects(
    engine1.run(
      { flow: compiledFlow, graph, rawDsl: flow },
      { runId: 'vars-run', journal, hooks: { afterNodeSettled: (nodeId) => { if (nodeId === 'n1') throw new SimulatedCrash() } } },
    ),
    SimulatedCrash,
  )
  assert.equal(fold(journal.snapshot()).variables.memo, 'from-n1')
  const engine2 = new FlowEngine({ executors: { default: fake, session: fake }, clock })
  const result = await engine2.resume({ flow: compiledFlow, graph, rawDsl: flow }, 'vars-run', { journal })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  const n2Call = fake.calls().find((call) => call.nodeId === 'n2')
  assert.equal(n2Call.input.memo, 'from-n1')
  assert.equal(result.variables.memo, 'from-n1')
})

// ---------------- journal 文件实现 ----------------

test('文件 journal：append-only + hash 链 + 读取/校验；seq 从 1 连续', () => {
  const dir = tempDir()
  try {
    const writer = new JournalWriter({ dir, runId: 'file-run', now: () => 1000 })
    writer.append('run/created', { flowId: 'x' })
    writer.append('run/started', { ownerSessionId: null })
    writer.append('run/ended', { status: 'succeeded', outputs: { ok: true } })
    writer.close()
    const file = journalFilePath(dir, 'file-run')
    assert.ok(fs.existsSync(file))
    const read = readJournal({ dir, runId: 'file-run' })
    assert.equal(read.entries.length, 3)
    assert.deepEqual(read.entries.map((entry) => entry.seq), [1, 2, 3])
    assert.equal(read.truncatedTail, false)
    assert.equal(verifyJournal(read.entries).ok, true)
    const state = replayJournal(read.entries)
    assert.equal(state.final.status, 'succeeded')
    assert.deepEqual(state.final.result, { ok: true })
  } finally {
    cleanup(dir)
  }
})

test('崩溃末行容忍：截断最后一行 → truncatedTail=true，前序记录仍可重放', () => {
  const dir = tempDir()
  try {
    const writer = new JournalWriter({ dir, runId: 'trunc-run', now: () => 1000 })
    writer.append('run/created', { flowId: 'x' })
    writer.append('run/started', {})
    writer.close()
    const file = journalFilePath(dir, 'trunc-run')
    const lines = fs.readFileSync(file, 'utf8').trimEnd().split('\n')
    fs.writeFileSync(file, `${lines[0]}\n${lines[1].slice(0, 40)}`, 'utf8')
    const read = readJournal({ dir, runId: 'trunc-run' })
    assert.equal(read.truncatedTail, true)
    assert.equal(read.entries.length, 1)
    assert.equal(replayJournal(read.entries).flowId, 'x')
  } finally {
    cleanup(dir)
  }
})

test('journal 被篡改 → verify 失败；replay 抛 E_JOURNAL_HASH_MISMATCH（fail-closed）', () => {
  const dir = tempDir()
  try {
    const writer = new JournalWriter({ dir, runId: 'tamper-run', now: () => 1000 })
    writer.append('run/created', { flowId: 'x' })
    writer.append('node/settled', { nodeId: 'a', status: 'succeeded' })
    writer.close()
    const file = journalFilePath(dir, 'tamper-run')
    const lines = fs.readFileSync(file, 'utf8').trimEnd().split('\n')
    const parsed = JSON.parse(lines[1])
    parsed.payload.status = 'failed'
    lines[1] = JSON.stringify(parsed)
    fs.writeFileSync(file, `${lines.join('\n')}\n`, 'utf8')
    const read = readJournal({ dir, runId: 'tamper-run' })
    const verified = verifyJournal(read.entries)
    assert.equal(verified.ok, false)
    assert.equal(verified.firstBroken.seq, 2)
    assert.throws(() => replayJournal(read.entries), (error) => error.code === 'E_JOURNAL_HASH_MISMATCH')
  } finally {
    cleanup(dir)
  }
})

test('[A26] journal 写失败 fail-closed：run FAILED / E_JOURNAL_WRITE_FAILED，不再执行新节点', async () => {
  const flow = linearSessionFlow({ count: 2 })
  const fake = new FakeSessionExecutor()
  const journal = createMemoryJournal({ runId: 'journal-fail-run', crashAfter: 3 })
  const clock = new VirtualClock(0)
  const { flow: compiledFlow, graph } = validateFlowDefinition(flow)
  const engine = new FlowEngine({ executors: { default: fake, session: fake }, clock })
  const result = await engine.run({ flow: compiledFlow, graph, rawDsl: flow }, { runId: 'journal-fail-run', journal })
  assert.equal(result.status, 'failed')
  assert.equal(result.error.code, 'E_JOURNAL_WRITE_FAILED')
  assert.equal(fake.calls().length, 0)
  assert.equal(journal.snapshot().length, 3)
})

test('[A27] owner.lock：第二个写入者被拒（E_RUN_LOCKED），关闭后可接管', () => {
  const dir = tempDir()
  try {
    const first = new JournalWriter({ dir, runId: 'lock-run' })
    first.append('run/created', { flowId: 'x' })
    assert.throws(
      () => new JournalWriter({ dir, runId: 'lock-run' }),
      (error) => error.code === 'E_RUN_LOCKED',
    )
    const recordsBefore = readJournal({ dir, runId: 'lock-run' }).entries.length
    first.close()
    assert.equal(readJournal({ dir, runId: 'lock-run' }).entries.length, recordsBefore)
    const second = new JournalWriter({ dir, runId: 'lock-run' })
    second.append('run/started', {})
    second.close()
    assert.equal(readJournal({ dir, runId: 'lock-run' }).entries.length, recordsBefore + 1)
  } finally {
    cleanup(dir)
  }
})

test('崩溃遗留 owner.lock（pid 已死）可被新进程接管', () => {
  const dir = tempDir()
  try {
    fs.mkdirSync(dir, { recursive: true })
    fs.writeFileSync(path.join(dir, 'stale-lock.lock'), JSON.stringify({ pid: 999999, runId: 'stale-lock' }), 'utf8')
    const writer = new JournalWriter({ dir, runId: 'stale-lock' })
    writer.append('run/created', { flowId: 'x' })
    writer.close()
    assert.equal(readJournal({ dir, runId: 'stale-lock' }).entries.length, 1)
  } finally {
    cleanup(dir)
  }
})

test('文件 journal 全链路：run → 崩溃 → 新引擎 resume（journalDir 路径 + hash 链续写）', async () => {
  const dir = tempDir()
  try {
    const flow = linearSessionFlow({ count: 2 })
    const fake = new FakeSessionExecutor({ defaultBehavior: (args) => ({ kind: 'ok', output: { node: args.node.id } }) })
    const clock = new VirtualClock(0)
    const { flow: compiledFlow, graph } = validateFlowDefinition(flow)
    const engine1 = new FlowEngine({ executors: { default: fake, session: fake }, clock })
    await assert.rejects(
      engine1.run(
        { flow: compiledFlow, graph, rawDsl: flow },
        {
          runId: 'file-resume',
          journalDir: dir,
          hooks: { afterNodeSettled: (nodeId) => { if (nodeId === 'n1') throw new SimulatedCrash() } },
        },
      ),
      SimulatedCrash,
    )
    const engine2 = new FlowEngine({ executors: { default: fake, session: fake }, clock })
    const result = await engine2.resume({ flow: compiledFlow, graph, rawDsl: flow }, 'file-resume', { journalDir: dir })
    assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
    assert.deepEqual(fake.calls().map((call) => call.nodeId), ['n1', 'n2'])
    const read = readJournal({ dir, runId: 'file-resume' })
    assert.equal(verifyJournal(read.entries).ok, true)
    const state = replayJournal(read.entries)
    assert.equal(state.final.status, 'succeeded')
    assert.ok(read.entries.some((entry) => entry.event === 'run/resumed'))
  } finally {
    cleanup(dir)
  }
})
