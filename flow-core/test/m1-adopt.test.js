/**
 * M1/T5 · A44：adopt 认领接线（ADR-015 / docs/04 §18-D4；docs/11 T5）。
 *
 * 验收映射（任务书 T5【验收】A44 1–6）：
 *   A44.1 认领成功 → journal 有 node/adopted、执行器 calls 不增、node/settled(adopted:true)、run 终态不变；
 *   A44.2 条件不满足（非终态/超窗/读失败/无输出）→ node/adopt-skipped 落账（reason 闭集正确）+ 回退重跑（calls 增）；
 *   A44.3 无 sessionId → 不调用 adopt（不探测、不记 skipped）；
 *   A44.4 探测异常 → fail-closed 但不阻断 resume（run 仍能收口）；
 *   A44.5 输出非法（抽取失败 / fullSchema 不过）→ 记 E_ADOPT_SCHEMA_MISMATCH + 重跑，不伪造成功；
 *   A44.6 执行器无 adopt 能力（插件 sessionQuery 缺失时的降级形态）→ 无 adopt、走重跑。
 * 另测：SimulatedCrash 测试钩子重抛；node/adopt-skipped 读侧 fail-open（fold 不抛、收口不受影响）。
 *
 * 说明：本文件只覆盖内核侧 adopt 决策与账本；插件执行器的 readSession/终态/时间窗判定见
 * `test/m1-adopt.test.mjs`。
 */

import test from 'node:test'
import assert from 'node:assert/strict'

import {
  JOURNAL_EVENT,
  FakeSessionExecutor,
  FlowEngine,
  SimulatedCrash,
  VirtualClock,
  createMemoryJournal,
  fold,
  validateFlowDefinition,
} from '../index.js'
import { flowDef, sessionNode } from './helpers.mjs'

const OUTPUT_SCHEMA = Object.freeze({
  type: 'object',
  required: ['text'],
  properties: { text: { type: 'string' } },
})

/** start → n1(session, outputSchema) → end（单节点，崩溃点即 n1）。 */
function adoptableFlow({ outputs = { out: '@result' }, setVariables } = {}) {
  const def = flowDef({
    id: 'm1-adopt',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('n1', {
        outputs,
        config: { outputSchema: OUTPUT_SCHEMA },
        ...(setVariables !== undefined ? { setVariables } : {}),
      }),
      { id: 'end', type: 'end', title: 'end', config: { value: { obj: { out: '@nodes.n1.outputs.out' } } } },
    ],
    edges: [
      { from: 'start', to: 'n1' },
      { from: 'n1', to: 'end' },
    ],
  })
  const { flow, graph } = validateFlowDefinition(def)
  return { def, runInput: { flow, graph, rawDsl: def } }
}

/** 同一 fake 执行器先跑、后 resume（内核以 journal 为真源，内存态丢弃）。 */
function makeEngine(fake) {
  return new FlowEngine({ executors: { default: fake, session: fake }, clock: new VirtualClock(0) })
}

/** 初始 run：n1 已 node/spawned 后立即"崩溃"（journal 留有 sessionId）。 */
async function crashAfterSpawn({ fake, runInput, runId, journal }) {
  await assert.rejects(
    makeEngine(fake).run(runInput, {
      runId,
      journal,
      hooks: {
        afterNodeSpawned: () => {
          throw new SimulatedCrash()
        },
      },
    }),
    SimulatedCrash,
  )
}

/** 从 journal 续跑（同一 fake）。 */
function resume({ fake, runInput, runId, journal }) {
  return makeEngine(fake).resume(runInput, runId, { journal })
}

const eventTypes = (journal) => journal.snapshot().map((entry) => entry.event)

/** node/adopt-skipped payload 列表（只取该事件）。 */
const adoptSkippedPayloads = (journal) =>
  journal
    .snapshot()
    .filter((entry) => entry.event === JOURNAL_EVENT.NODE_ADOPT_SKIPPED)
    .map((entry) => entry.payload)

const sessionIdFor = (runId) => `fake-session:${runId}:n1:1`

// ===================== A44.1 认领成功 =====================

test('[A44.1] adopt 成功：node/adopted + node/settled(adopted:true)，执行器 calls 不增、run 终态不变', async () => {
  const runId = 'adopt-ok'
  const journal = createMemoryJournal({ runId })
  const { runInput } = adoptableFlow()
  const fake = new FakeSessionExecutor({
    defaultBehavior: { kind: 'ok', output: { text: 'fresh' } },
    adoptBehavior: { structured: { text: 'adopted-output' } },
  })

  await crashAfterSpawn({ fake, runInput, runId, journal })
  assert.equal(fake.calls().length, 1, '初始 run 已执行一次')
  const crashed = fold(journal.snapshot())
  assert.deepEqual(crashed.interrupted, ['n1'])
  assert.equal(crashed.sessionIds.get('n1'), sessionIdFor(runId))

  const result = await resume({ fake, runInput, runId, journal })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(fake.calls().length, 1, 'adopt 成功后不得重跑会话节点（calls 不增）')
  assert.equal(fake.adoptLog.length, 1, 'adopt 探测恰好一次')
  assert.equal(fake.adoptLog[0].sessionId, sessionIdFor(runId))
  assert.equal(fake.adoptLog[0].attempt, 1)
  assert.equal(result.nodes.n1.adopted, true)
  assert.deepEqual(result.nodes.n1.output, { text: 'adopted-output' })

  const types = eventTypes(journal)
  assert.ok(types.includes('node/adopted'), 'journal 必须有 node/adopted')
  assert.ok(!types.includes('node/adopt-skipped'), '认领成功不得记 adopt-skipped')
  const settled = journal.snapshot().find((entry) => entry.event === 'node/settled' && entry.payload?.nodeId === 'n1')
  assert.equal(settled.payload.adopted, true, 'node/settled 必须标记 adopted:true')
  assert.equal(settled.payload.status, 'succeeded')

  // 读侧 fail-open：账本里的扩展事件不影响重放收口
  const replay = fold(journal.snapshot())
  assert.equal(replay.final?.status, 'succeeded', JSON.stringify(replay.final))
  assert.deepEqual(replay.interrupted, [])
})

// ===================== A44.2 条件不满足 → skipped 落账 + 回退重跑 =====================

/**
 * 统一断言：adopt 未成立 → 恰好 1 条 node/adopt-skipped（reason 正确）+ 回退 attempt+1 重跑 + run 收口。
 * @param {{ adoptBehavior: any, reason: string, runId: string }} options
 */
async function expectAdoptSkipped({ adoptBehavior, reason, runId }) {
  const journal = createMemoryJournal({ runId })
  const { runInput } = adoptableFlow()
  const fake = new FakeSessionExecutor({
    defaultBehavior: { kind: 'ok', output: { text: 'fresh' } },
    adoptBehavior,
  })
  await crashAfterSpawn({ fake, runInput, runId, journal })
  assert.equal(fake.calls().length, 1)

  const result = await resume({ fake, runInput, runId, journal })
  assert.equal(result.status, 'succeeded', `adopt 失败不得阻断收口：${JSON.stringify(result.error)}`)
  assert.equal(fake.calls().length, 2, 'adopt 未成立必须回退重跑（calls 增）')
  deepEqualAttempts(fake.calls().map((call) => call.attempt))
  const skipped = adoptSkippedPayloads(journal)
  assert.equal(skipped.length, 1, `应恰好 1 条 node/adopt-skipped，实际 ${skipped.length}`)
  assert.deepEqual(skipped[0], { nodeId: 'n1', attempt: 1, sessionId: sessionIdFor(runId), reason })
  assert.equal(result.nodes.n1.adopted, false)
  assert.ok(!eventTypes(journal).includes('node/adopted'), '未认领不得记 node/adopted')
  // 读侧 fail-open：扩展审计事件不参与重放状态
  const replay = fold(journal.snapshot())
  assert.equal(replay.final?.status, 'succeeded', JSON.stringify(replay.final))
  assert.deepEqual(replay.interrupted, [])
  return { result, journal, fake }
}

/** attempts 序列断言（[1,2]：初次执行 + resume 重跑）。 */
function deepEqualAttempts(attempts) {
  assert.deepEqual(attempts, [1, 2])
}

test('[A44.2] 非终态（E_ADOPT_NOT_TERMINAL）→ node/adopt-skipped + 回退重跑', async () => {
  await expectAdoptSkipped({
    runId: 'adopt-skip-not-terminal',
    adoptBehavior: { kind: 'throw', code: 'E_ADOPT_NOT_TERMINAL', message: 'session still running / not completed' },
    reason: 'E_ADOPT_NOT_TERMINAL',
  })
})

test('[A44.2] 超窗（E_ADOPT_STALE）→ node/adopt-skipped + 回退重跑', async () => {
  await expectAdoptSkipped({
    runId: 'adopt-skip-stale',
    adoptBehavior: { kind: 'throw', code: 'E_ADOPT_STALE', message: 'session older than adoptMaxAgeMs' },
    reason: 'E_ADOPT_STALE',
  })
})

test('[A44.2/A44.4] 读失败（E_ADOPT_UNREADABLE）→ skipped 落账，但不阻断 resume', async () => {
  const { result } = await expectAdoptSkipped({
    runId: 'adopt-skip-unreadable',
    adoptBehavior: { kind: 'throw', code: 'E_ADOPT_UNREADABLE', message: 'readSession failed' },
    reason: 'E_ADOPT_UNREADABLE',
  })
  assert.equal(result.status, 'succeeded', '探测异常 fail-closed 但 resume 仍必须收口')
})

test('[A44.2] adopt 返回 null → 按 E_ADOPT_NO_OUTPUT 兜底落账 + 回退重跑', async () => {
  await expectAdoptSkipped({
    runId: 'adopt-skip-null',
    adoptBehavior: null,
    reason: 'E_ADOPT_NO_OUTPUT',
  })
})

test('[A44.2] 未知异常码 → 归 E_ADOPT_UNREADABLE（reason 闭集不收外部码）', async () => {
  await expectAdoptSkipped({
    runId: 'adopt-skip-unknown-code',
    adoptBehavior: { kind: 'throw', code: 'E_SOMETHING_UNEXPECTED', message: 'unexpected adopt failure' },
    reason: 'E_ADOPT_UNREADABLE',
  })
})

// ===================== A44.5 输出非法 → E_ADOPT_SCHEMA_MISMATCH =====================

test('[A44.5] adopt 输出过不了 fullSchema → 记 E_ADOPT_SCHEMA_MISMATCH 并重跑，不伪造成功', async () => {
  const { journal } = await expectAdoptSkipped({
    runId: 'adopt-skip-schema',
    adoptBehavior: { structured: { wrong: true } },
    reason: 'E_ADOPT_SCHEMA_MISMATCH',
  })
  // 不伪造成功：重跑用的是 defaultBehavior 的合法输出
  const settled = journal.snapshot().find((entry) => entry.event === 'node/settled' && entry.payload?.nodeId === 'n1')
  assert.deepEqual(settled.payload.output, { text: 'fresh' })
})

test('[A44.5] adopt 输出过不了抽取阶梯 → 记 E_ADOPT_SCHEMA_MISMATCH（不静默当文本）', async () => {
  await expectAdoptSkipped({
    runId: 'adopt-skip-extract',
    adoptBehavior: { output: 'plain text without fence/sentinel and text extract not declared' },
    reason: 'E_ADOPT_SCHEMA_MISMATCH',
  })
})

test('[A44.5b] adopt 通过 fullSchema 但 io.setVariables 求值失败 → 记 skipped + 回退重跑（不使 run 失败）', async () => {
  const runId = 'adopt-skip-varwrites'
  const journal = createMemoryJournal({ runId })
  const { runInput } = adoptableFlow({
    outputs: { out: '@result.text' },
    setVariables: { flag: '@result.flag' },
  })
  const fake = new FakeSessionExecutor({
    // 重跑输出带 flag → 变量求值成功；adopt 输出缺 flag → 变量求值失败
    defaultBehavior: { kind: 'ok', structured: { text: 'fresh', flag: 'yes' } },
    adoptBehavior: { structured: { text: 'adopted-output' } },
  })
  await crashAfterSpawn({ fake, runInput, runId, journal })

  const result = await resume({ fake, runInput, runId, journal })
  assert.equal(result.status, 'succeeded', `输出映射/变量求值失败不得使 run 失败：${JSON.stringify(result.error)}`)
  assert.equal(fake.calls().length, 2, '必须回退重跑（calls 增）')
  assert.equal(result.variables.flag, 'yes', '重跑输出应写入变量')
  const skipped = adoptSkippedPayloads(journal)
  assert.equal(skipped.length, 1)
  assert.equal(skipped[0].reason, 'E_ADOPT_SCHEMA_MISMATCH')
  assert.ok(!eventTypes(journal).includes('node/adopted'))
  assert.equal(fold(journal.snapshot()).final?.status, 'succeeded')
})

// ===================== A44.3 无 sessionId → 不探测 =====================

test('[A44.3] 无 sessionId（崩溃早于 spawn）→ 不调用 adopt、不记 skipped，按 attempt+1 重跑', async () => {
  const runId = 'adopt-no-session'
  const journal = createMemoryJournal({ runId })
  const { runInput } = adoptableFlow()
  const fake = new FakeSessionExecutor({
    defaultBehavior: { kind: 'ok', output: { text: 'fresh' } },
    adoptBehavior: { structured: { text: 'should-not-be-used' } },
  })

  // 崩溃点：node/start 之后、spawn 之前（journal 无 sessionId）
  await assert.rejects(
    makeEngine(fake).run(runInput, {
      runId,
      journal,
      hooks: {
        afterNodeStart: (nodeId) => {
          if (nodeId === 'n1') throw new SimulatedCrash()
        },
      },
    }),
    SimulatedCrash,
  )
  assert.equal(fake.adoptLog.length, 0)

  const result = await resume({ fake, runInput, runId, journal })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(fake.adoptLog.length, 0, '无 sessionId 不得调用 adopt')
  assert.deepEqual(adoptSkippedPayloads(journal), [], '无 sessionId 不记 adopt-skipped')
  assert.deepEqual(fake.calls().map((call) => call.attempt), [2])
  assert.equal(fake.calls().length, 1)
})

// ===================== A44.4 钩子重抛 =====================

test('[A44.4/hook] adopt 探测抛 SimulatedCrash → 重抛（测试钩子不得被吞），不记 skipped', async () => {
  const runId = 'adopt-simulated-crash'
  const journal = createMemoryJournal({ runId })
  const { runInput } = adoptableFlow()
  const fake = new FakeSessionExecutor({
    defaultBehavior: { kind: 'ok', output: { text: 'fresh' } },
    adoptBehavior: { structured: { text: 'adopted-output' } },
  })
  await crashAfterSpawn({ fake, runInput, runId, journal })

  fake.adopt = async () => {
    throw new SimulatedCrash('adopt probe crash')
  }
  await assert.rejects(resume({ fake, runInput, runId, journal }), SimulatedCrash)
  assert.deepEqual(adoptSkippedPayloads(journal), [], '钩子重抛前不得记 adopt-skipped')
})

// ===================== A44.6 执行器无 adopt 能力 → 走重跑 =====================

test('[A44.6] 执行器不实现 adopt → 不探测、不记 skipped，直接按 attempt+1 重跑', async () => {
  const runId = 'adopt-no-capability'
  const journal = createMemoryJournal({ runId })
  const { runInput } = adoptableFlow()
  const inner = new FakeSessionExecutor({ defaultBehavior: { kind: 'ok', output: { text: 'fresh' } } })
  // 只暴露 run，不暴露 adopt（模拟插件 sessionQuery 缺失 → 执行器不挂 adopt 的降级形态）
  const noAdoptExecutor = { kind: 'no-adopt', run: (nodeSpec, input, scope) => inner.run(nodeSpec, input, scope) }

  await assert.rejects(
    makeEngine(noAdoptExecutor).run(runInput, {
      runId,
      journal,
      hooks: {
        afterNodeSpawned: () => {
          throw new SimulatedCrash()
        },
      },
    }),
    SimulatedCrash,
  )

  const result = await makeEngine(noAdoptExecutor).resume(runInput, runId, { journal })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(inner.adoptLog.length, 0, '无 adopt 能力不得探测')
  assert.deepEqual(adoptSkippedPayloads(journal), [])
  assert.deepEqual(inner.calls().map((call) => call.attempt), [1, 2])
})
