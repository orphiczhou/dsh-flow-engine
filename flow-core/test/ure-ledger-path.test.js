// URE P0 / T-U02（K-2）：账本 path / parentRunId / plan/* 槽位 + AI-4 离线重放校验。
// 任务书：docs/19 §4.1 T-U02；需求 U-R03（一本根账本，条目带 path，子层不写）；不变量 docs/20 AI-4（路径单调）/ UB-14。
// 命名例外（AGENTS §7-4）：ure-<任务>-<主题>.test.js。
import test from 'node:test'
import assert from 'node:assert/strict'

import {
  JOURNAL_EVENT,
  createMemoryJournal,
  replayJournal,
  validateFlowDefinition,
  validateLedgerPathOrder,
  verifyJournal,
} from '../index.js'
import { EVENT_CLS, ORDER_CLS, RUN_ENDED_RANK, buildOrder } from '../src/journal.js'
import { FlowEngine } from '../src/engine.js'
import { FakeSessionExecutor } from '../src/executors.js'
import { VirtualClock } from '../src/clock.js'
import { flowDef, sessionNode } from './helpers.mjs'

function linearDef() {
  return flowDef({
    id: 'ure-ledger-path',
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

async function run(def, runOptions = {}) {
  const { flow, graph } = validateFlowDefinition(def)
  const engine = newEngine()
  const journal = createMemoryJournal({ runId: runOptions.runId ?? 'R-URE-PATH', recordVersion: 2 })
  const result = await engine.run({ flow, graph, rawDsl: def }, { journal, runId: runOptions.runId ?? 'R-URE-PATH', ...runOptions })
  return { result, engine, journal, records: journal.snapshot() }
}

test('[U-03] flow 面（缺省）：run/created.payload 带 engineFace/path/parentRunId/coreSha256/queuedAt/toolsAllowed 槽位，M1 节点事件零语义变化', async () => {
  const { result, records } = await run(linearDef())
  assert.equal(result.status, 'succeeded')
  const created = records.find((entry) => entry.event === JOURNAL_EVENT.RUN_CREATED)
  assert.ok(created)
  assert.equal(created.payload.engineFace, 'flow')
  assert.equal(created.payload.path, '/')
  assert.equal(created.payload.parentRunId, null)
  assert.equal(created.payload.coreSha256, null)
  assert.equal(created.payload.queuedAt, null)
  assert.equal(created.payload.toolsAllowed, null)
  // flow 面：M1 既有事件不新增 path/planId 字段（flow_* 读写路径不变）
  for (const entry of records) {
    if (entry.event === JOURNAL_EVENT.RUN_CREATED) continue
    assert.equal('path' in entry.payload, false, `${entry.event} 不应带 path`)
    assert.equal('planId' in entry.payload, false, `${entry.event} 不应带 planId`)
  }
  assert.deepEqual(records.map((entry) => entry.event), [
    'run/created', 'perm/tier-resolved', 'run/started', 'var/init', 'node/start', 'node/settled', 'edge/selected',
    'node/start', 'node/spawned', 'node/settled', 'edge/selected', 'node/start', 'node/settled', 'run/ended',
  ])
  assert.equal(verifyJournal(records).ok, true, 'hash 链不受新增 payload 字段影响')
})

test('[U-03] 槽位透传：engineFace=dag / coreSha256 / queuedAt / toolsAllowed 原样冻结进 run/created（取锁前冻结、运行期只读）', async () => {
  const { records } = await run(linearDef(), {
    engineFace: 'dag',
    coreSha256: 'sha256:abcdef',
    queuedAt: 1234,
    toolsAllowed: ['read_file', '', 42, 'write_file'],
  })
  const created = records.find((entry) => entry.event === JOURNAL_EVENT.RUN_CREATED)
  assert.equal(created.payload.engineFace, 'dag')
  assert.equal(created.payload.coreSha256, 'sha256:abcdef')
  assert.equal(created.payload.queuedAt, 1234)
  assert.deepEqual(created.payload.toolsAllowed, ['read_file', 'write_file'])
  assert.equal(created.payload.path, '/')
  assert.equal(created.payload.parentRunId, null)
})

test('[U-03/负例] 非法 engineFace / path 形状 / 根带 parentRunId / 子路径缺 parentRunId → E_USAGE，取锁前零副作用', async () => {
  const cases = [
    { name: 'engineFace 闭集外', options: { engineFace: 'tree' } },
    { name: 'path 缺前导斜杠', options: { path: 'a' } },
    { name: 'path 尾斜杠', options: { path: '/a/' } },
    { name: 'path 含 ..', options: { path: '/a/../b' } },
    { name: 'path 含空段', options: { path: '/a//b' } },
    { name: '根 run 带 parentRunId', options: { parentRunId: 'R-PARENT' } },
    { name: '子路径缺 parentRunId', options: { path: '/child' } },
  ]
  for (const testCase of cases) {
    const { flow, graph } = validateFlowDefinition(linearDef())
    const engine = newEngine()
    const journal = createMemoryJournal({ runId: 'R-URE-BAD', recordVersion: 2 })
    await assert.rejects(
      () => engine.run({ flow, graph, rawDsl: linearDef() }, { journal, runId: 'R-URE-BAD', ...testCase.options }),
      (error) => error.code === 'E_USAGE',
      testCase.name,
    )
    assert.equal(journal.snapshot().length, 0, `${testCase.name}：不得落任何账本条目`)
    assert.equal(engine.runRegistry.size, 0, `${testCase.name}：不得遗留 run 登记或锁`)
  }
})

/** 手工构造一条带递归 path 的合法账本（两层：根 / → 子 /a → 孙 /a/b），全部经 buildOrder + createMemoryJournal 真实写路径。 */
function buildNestedLedger() {
  const journal = createMemoryJournal({ runId: 'R-NESTED', recordVersion: 2 })
  const o = (event, extra = {}) => buildOrder({ epoch: 1, rank: 0, nodeId: '', attempt: 0, cls: EVENT_CLS[event], ...extra })
  journal.append(JOURNAL_EVENT.RUN_CREATED, { flowId: 'f', nodes: [], engineFace: 'dag', path: '/' }, o(JOURNAL_EVENT.RUN_CREATED, { sub: 0 }))
  journal.append(JOURNAL_EVENT.PLAN_OPENED, { path: '/a', parentPath: '/', planId: 'p-a', attempt: 1, depth: 1 }, o(JOURNAL_EVENT.PLAN_OPENED))
  journal.append(JOURNAL_EVENT.SCOPE_CHECK, { path: '/a', atSeq: 3, activeMs: 1 }, o(JOURNAL_EVENT.SCOPE_CHECK))
  journal.append(JOURNAL_EVENT.PLAN_OPENED, { path: '/a/b', parentPath: '/a', planId: 'p-ab', attempt: 1, depth: 2 }, o(JOURNAL_EVENT.PLAN_OPENED))
  journal.append(JOURNAL_EVENT.GATE_REQUESTED, { gateId: 'g1', path: '/a/b', planId: 'p-ab', attempt: 1 }, o(JOURNAL_EVENT.GATE_REQUESTED))
  journal.append(JOURNAL_EVENT.GATE_WAITING, { gateId: 'g1', path: '/a/b', planId: 'p-ab', attempt: 1, since: 6 }, o(JOURNAL_EVENT.GATE_WAITING))
  journal.append(JOURNAL_EVENT.PATH_ENDED, { path: '/a/b', status: 'succeeded' }, o(JOURNAL_EVENT.PATH_ENDED))
  journal.append(JOURNAL_EVENT.PLAN_CLOSED, { path: '/a', status: 'succeeded', childPaths: ['/a/b'] }, o(JOURNAL_EVENT.PLAN_CLOSED))
  // 关闭后的例外事件：必须带 triggerEventRef（AI-4 ②）
  journal.append(JOURNAL_EVENT.LATE_RESULT_DROPPED, { path: '/a/b', kind: 'node', seq: 7, reason: 'closed', triggerEventRef: 8 }, o(JOURNAL_EVENT.LATE_RESULT_DROPPED))
  journal.append(JOURNAL_EVENT.RUN_ENDED, { status: 'succeeded', outputs: null, error: null, stats: {} }, o(JOURNAL_EVENT.RUN_ENDED, { rank: RUN_ENDED_RANK, cls: ORDER_CLS.RUN_ENDED }))
  return journal.snapshot()
}

test('[AI-4] 合法嵌套账本：validateLedgerPathOrder ok；hash 链可校验、可重放（path/planId/attempt 只落 payload）', () => {
  const records = buildNestedLedger()
  assert.equal(verifyJournal(records).ok, true)
  assert.equal(replayJournal(records).final.status, 'succeeded')
  for (const record of records) assert.equal('path' in record, false, 'path 不得成为条目顶层字段')
  const report = validateLedgerPathOrder(records)
  assert.deepEqual(report, { ok: true, violations: [] })
  // M1 账本（无 path 事件）恒 ok——校验器对旧账本零影响
  assert.deepEqual(validateLedgerPathOrder([]), { ok: true, violations: [] })
})

test('[AI-4/负例] 七类路径缺陷逐一被离线校验器抓住（docs/20 AI-4 ①②③⑤ + 形状）', () => {
  const seq = (event, payload, s) => ({ event, payload, seq: s, v: 2, run: 'R', ts: s, payloadHash: 'x', prevHash: 'x', hash: 'x' })
  const base = () => [
    seq(JOURNAL_EVENT.RUN_CREATED, { path: '/' }, 1),
    seq(JOURNAL_EVENT.PLAN_OPENED, { path: '/a', attempt: 1 }, 2),
    seq(JOURNAL_EVENT.PLAN_CLOSED, { path: '/a' }, 4),
  ]
  const codes = (entries) => validateLedgerPathOrder(entries).violations.map((violation) => violation.code)

  // 形状非法
  assert.deepEqual(codes([seq(JOURNAL_EVENT.PLAN_OPENED, { path: '/a/' }, 1)]), ['PATH_MALFORMED'])
  assert.deepEqual(codes([seq(JOURNAL_EVENT.PLAN_OPENED, { path: '/a/../b' }, 1)]), ['PATH_MALFORMED'])
  assert.deepEqual(codes([seq(JOURNAL_EVENT.PLAN_OPENED, { path: 'a' }, 1)]), ['PATH_MALFORMED'])
  // 有事件但从未 plan/opened
  assert.deepEqual(codes([seq(JOURNAL_EVENT.RUN_CREATED, { path: '/' }, 1), seq(JOURNAL_EVENT.SCOPE_CHECK, { path: '/x', atSeq: 2 }, 2)]), ['PATH_NOT_OPENED'])
  // open 不早于 close
  assert.deepEqual(codes([
    seq(JOURNAL_EVENT.RUN_CREATED, { path: '/' }, 1),
    seq(JOURNAL_EVENT.PATH_ENDED, { path: '/a' }, 2),
    seq(JOURNAL_EVENT.PLAN_OPENED, { path: '/a' }, 3),
  ]), ['EVENT_BEFORE_OPEN', 'OPEN_AFTER_CLOSE', 'EVENT_AFTER_CLOSE'])
  // 事件早于 open
  assert.deepEqual(codes([
    seq(JOURNAL_EVENT.RUN_CREATED, { path: '/' }, 1),
    seq(JOURNAL_EVENT.SCOPE_CHECK, { path: '/a' }, 2),
    seq(JOURNAL_EVENT.PLAN_OPENED, { path: '/a' }, 3),
  ]), ['EVENT_BEFORE_OPEN'])
  // 关闭后出现非例外事件
  const afterClose = base()
  afterClose.push(seq(JOURNAL_EVENT.VERIFY_RESULT, { path: '/a' }, 5))
  assert.deepEqual(codes(afterClose), ['EVENT_AFTER_CLOSE'])
  // 例外事件缺 triggerEventRef
  const noTrigger = base()
  noTrigger.push(seq(JOURNAL_EVENT.LATE_RESULT_DROPPED, { path: '/a' }, 5))
  assert.deepEqual(codes(noTrigger), ['AFTER_CLOSE_WITHOUT_TRIGGER'])
  // attempt 回退
  const regressed = base()
  regressed.splice(2, 0, seq(JOURNAL_EVENT.GATE_REQUESTED, { path: '/a', attempt: 2 }, 3), seq(JOURNAL_EVENT.GATE_WAITING, { path: '/a', attempt: 1 }, 3.5))
  assert.ok(codes(regressed).includes('ATTEMPT_REGRESSED'))
  // 父先于子关闭
  assert.deepEqual(codes([
    seq(JOURNAL_EVENT.RUN_CREATED, { path: '/' }, 1),
    seq(JOURNAL_EVENT.PLAN_OPENED, { path: '/a', attempt: 1 }, 2),
    seq(JOURNAL_EVENT.PLAN_OPENED, { path: '/a/b', attempt: 1 }, 3),
    seq(JOURNAL_EVENT.PLAN_CLOSED, { path: '/a' }, 4),
    seq(JOURNAL_EVENT.PLAN_CLOSED, { path: '/a/b' }, 5),
  ]), ['PARENT_CLOSED_BEFORE_CHILD'])
  // 父已关、子从未关
  assert.deepEqual(codes([
    seq(JOURNAL_EVENT.RUN_CREATED, { path: '/' }, 1),
    seq(JOURNAL_EVENT.PLAN_OPENED, { path: '/a', attempt: 1 }, 2),
    seq(JOURNAL_EVENT.PLAN_OPENED, { path: '/a/b', attempt: 1 }, 3),
    seq(JOURNAL_EVENT.PLAN_CLOSED, { path: '/a' }, 4),
  ]), ['PARENT_CLOSED_BEFORE_CHILD'])
})
