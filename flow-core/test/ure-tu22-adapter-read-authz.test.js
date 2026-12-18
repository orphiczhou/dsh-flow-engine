// URE P0 / T-U22（P-5）：K 侧适配层补丁——run/created.payload.initiatorSessionId（读授权归属锚点）。
// 任务书：docs/19 §4.1 T-U22 / docs/16:111 U-R17 / docs/18:120；命名例外（AGENTS §7-4）：ure-<任务>-<主题>.test.js。
import test from 'node:test'
import assert from 'node:assert/strict'

import { JOURNAL_EVENT, createMemoryJournal, validateFlowDefinition } from '../index.js'
import { FlowEngine } from '../src/engine.js'
import { FakeSessionExecutor } from '../src/executors.js'
import { VirtualClock } from '../src/clock.js'
import { flowDef, sessionNode } from './helpers.mjs'

function linearDef() {
  return flowDef({
    id: 'ure-tu22-initiator',
    nodes: [
      { id: 'start', type: 'start' },
      sessionNode('s1'),
      { id: 'end', type: 'end', config: { value: { obj: { out: '@nodes.s1.outputs.out' } } } },
    ],
    edges: [
      { from: 'start', to: 's1' },
      { from: 's1', to: 'end' },
    ],
  })
}

function newEngine() {
  return new FlowEngine({ executors: { default: new FakeSessionExecutor(), session: new FakeSessionExecutor() }, clock: new VirtualClock(0) })
}

async function runWith(options) {
  const { flow, graph } = validateFlowDefinition(linearDef())
  const engine = newEngine()
  const runId = options.runId ?? 'R-URE-TU22'
  const journal = createMemoryJournal({ runId, recordVersion: 2 })
  const result = await engine.run({ flow, graph, rawDsl: linearDef() }, { journal, runId, ...options })
  const records = journal.snapshot()
  const created = records.find((entry) => entry.event === JOURNAL_EVENT.RUN_CREATED)
  return { result, records, created, journal }
}

test('[T-U22-K1] dag 面 + callerSessionId → run/created.payload.initiatorSessionId = 该值', async () => {
  const { created } = await runWith({ engineFace: 'dag', callerSessionId: 'SES-INIT-1', callerLineage: ['SES-INIT-1'] })
  assert.ok(created !== undefined, 'journal 缺 run/created')
  assert.equal(created.payload.initiatorSessionId, 'SES-INIT-1')
})

test('[T-U22-K2] dag 面仅 callerLineage → initiatorSessionId = lineage[0]', async () => {
  const { created } = await runWith({ engineFace: 'dag', callerLineage: ['SES-NODE-2', 'SES-ROOT-2'] })
  assert.equal(created.payload.initiatorSessionId, 'SES-NODE-2')
})

test('[T-U22-K3] dag 面无身份 → initiatorSessionId = null（键恒在）', async () => {
  const { created } = await runWith({ engineFace: 'dag' })
  assert.equal('initiatorSessionId' in created.payload, true, 'dag 面键恒在（无身份 = null）')
  assert.equal(created.payload.initiatorSessionId, null)
})

test('[T-U22-K4] flow 面 → 键不存在（M1 journal 形状不变）', async () => {
  const { created } = await runWith({ engineFace: 'flow', callerSessionId: 'SES-INIT-4', callerLineage: ['SES-INIT-4'] })
  assert.equal('initiatorSessionId' in created.payload, false, 'flow 面不得落 initiatorSessionId 键')
  // 缺省面（不传 engineFace）同为 flow 面
  const { created: defaultFace } = await runWith({ callerSessionId: 'SES-INIT-4', callerLineage: ['SES-INIT-4'] })
  assert.equal('initiatorSessionId' in defaultFace.payload, false)
})

test('[T-U22-K5/负例] 非法调用方身份仍 E_USAGE，取锁前零副作用（首报错误次序不变）', async () => {
  const cases = [
    { name: 'callerSessionId 空串', options: { engineFace: 'dag', callerSessionId: '' } },
    { name: 'callerSessionId 非字符串', options: { engineFace: 'dag', callerSessionId: 42 } },
    { name: 'callerLineage[0] ≠ callerSessionId', options: { engineFace: 'dag', callerSessionId: 'A', callerLineage: ['B'] } },
    { name: 'callerLineage 含空串', options: { engineFace: 'dag', callerLineage: ['A', ''] } },
  ]
  for (const testCase of cases) {
    const { flow, graph } = validateFlowDefinition(linearDef())
    const engine = newEngine()
    const journal = createMemoryJournal({ runId: 'R-URE-TU22-BAD', recordVersion: 2 })
    await assert.rejects(
      () => engine.run({ flow, graph, rawDsl: linearDef() }, { journal, runId: 'R-URE-TU22-BAD', ...testCase.options }),
      (error) => error.code === 'E_USAGE',
      testCase.name,
    )
    assert.equal(journal.snapshot().length, 0, `${testCase.name}：不得落任何账本条目`)
  }
})

test('[T-U22-K6/漂移哨兵] JOURNAL_EVENT.NODE_SPAWNED === "node/spawned"（插件 read-authz 用字面量，漂移即红）', () => {
  assert.equal(JOURNAL_EVENT.NODE_SPAWNED, 'node/spawned')
})

test('[T-U22-K7/负例首报次序] 非法调用方身份 + 非法 grants → 首报错误仍是 grants（次序不变，零副作用）', async () => {
  // R1/F3-f：run 入口先校验 grants/toolsAllowed（T-U28）再校验调用方身份（T-U22）——两者同时非法时首报 grants，
  // 锁死负例首报次序不被后续改动颠倒。
  const { flow, graph } = validateFlowDefinition(linearDef())
  const engine = newEngine()
  const journal = createMemoryJournal({ runId: 'R-URE-TU22-BAD7', recordVersion: 2 })
  await assert.rejects(
    () =>
      engine.run({ flow, graph, rawDsl: linearDef() }, {
        journal,
        runId: 'R-URE-TU22-BAD7',
        engineFace: 'dag',
        callerSessionId: 42,
        grants: 42,
      }),
    (error) => error.code === 'E_USAGE' && /grants/.test(String(error.message)),
    '首报错误应为 grants 归一失败（E_USAGE 且 message 含 grants）',
  )
  assert.equal(journal.snapshot().length, 0, '取锁前零副作用')
})
