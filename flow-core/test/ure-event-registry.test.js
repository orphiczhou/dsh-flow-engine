// URE P0 / T-U02（K-2）：新事件与错误码预登记——写侧闭集 fail-closed 的「登记面」用例。
// 任务书：docs/19 §4.1 T-U02；口径：docs/04 §5.5 后 2026-12-03 注记①（不扩 cls 闭集）、docs/20 §2 AI-9 / §3。
// 命名例外（AGENTS §7-4）：ure-<任务>-<主题>.test.js。
import test from 'node:test'
import assert from 'node:assert/strict'

import {
  ERROR_CODES,
  ENGINE_FACES,
  EVENT_TYPE,
  JOURNAL_EVENT,
  URE_P0_EVENTS,
  URE_P0_ERROR_CODES,
  createMemoryJournal,
  hashJournalEntry,
  journalHashBody,
  replayJournal,
  verifyJournal,
} from '../index.js'
import { EVENT_CLS, ORDER_CLS, RUN_ENDED_RANK, buildOrder } from '../src/journal.js'

const GROUP_CLS = Object.freeze({ run: ORDER_CLS.RUN, gate: ORDER_CLS.GATE, verify: ORDER_CLS.ADOPT, artifact: ORDER_CLS.ANCHOR })
const allUreEvents = Object.values(URE_P0_EVENTS).flat()

test('[T-U02/登记] URE P0 预登记事件：每个名字都在 JOURNAL_EVENT 与 EVENT_CLS，且 cls 按注记①分组（run→0 / gate→7 / verify→8 / artifact→13）', () => {
  const journalNames = new Set(Object.values(JOURNAL_EVENT))
  assert.equal(new Set(allUreEvents).size, allUreEvents.length, '预登记事件名不得重复')
  for (const [group, names] of Object.entries(URE_P0_EVENTS)) {
    assert.ok(group in GROUP_CLS, `未知分组 ${group}`)
    for (const name of names) {
      assert.ok(journalNames.has(name), `${name} 必须是 JOURNAL_EVENT 成员`)
      assert.equal(EVENT_CLS[name], GROUP_CLS[group], `${name} 的 cls 应为 ${GROUP_CLS[group]}（${group}）`)
    }
  }
  // 任务书点名的 P0 事件一个不漏
  const required = [
    'plan/opened', 'plan/closed',
    'gate/waiting', 'gate/requested', 'gate/presented', 'gate/applied', 'gate/expired', 'gate/stray', 'gate/amend-rejected',
    'interrupt/accepted', 'interrupt/rejected',
    'late/resultDropped', 'tool/rejected', 'write/rejected', 'dag_run/rejected', 'path/ended',
    'cancel/requested', 'cancel/propagated', 'cancel/ack', 'scope/check',
    'verify/started', 'verify/result', 'artifact/written', 'artifact/read',
  ]
  for (const name of required) assert.ok(allUreEvents.includes(name), `缺少预登记：${name}`)
})

test('[T-U02/闭集] cls 闭集不扩：ORDER_CLS 仍是 M1 的 0..13 + 99 尾哨兵；预登记没有引入任何新 cls 值', () => {
  assert.deepEqual(
    [...new Set(Object.values(ORDER_CLS))].sort((a, b) => a - b),
    [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 99],
  )
  const usedCls = new Set(allUreEvents.map((name) => EVENT_CLS[name]))
  for (const cls of usedCls) assert.ok(Object.values(ORDER_CLS).includes(cls), `cls ${cls} 不在闭集`)
  // M1 既有事件的 cls 映射原样（只加不改）
  assert.equal(EVENT_CLS[JOURNAL_EVENT.NODE_START], ORDER_CLS.NODE_START)
  assert.equal(EVENT_CLS[JOURNAL_EVENT.GATE_OPENED], ORDER_CLS.GATE)
  assert.equal(EVENT_CLS[JOURNAL_EVENT.NODE_ADOPTED], ORDER_CLS.ADOPT)
  assert.equal(EVENT_CLS[JOURNAL_EVENT.RUN_ENDED], ORDER_CLS.RUN_ENDED)
})

test('[T-U02/总线] events.js 订阅面包含全部 URE P0 事件名，且与 journal 名字同源（无手抄漂移）', () => {
  const busNames = new Set(Object.values(EVENT_TYPE))
  for (const name of allUreEvents) {
    assert.ok(busNames.has(name), `EVENT_TYPE 缺 ${name}`)
    assert.equal(busNames.has(name), true)
  }
  // 同名同值：EVENT_TYPE 里每个 URE 名字都等于 JOURNAL_EVENT 的某个值（单一真源）
  const journalValues = new Set(Object.values(JOURNAL_EVENT))
  for (const [key, value] of Object.entries(EVENT_TYPE)) {
    if (allUreEvents.includes(value)) assert.ok(journalValues.has(value), `EVENT_TYPE.${key} 与 JOURNAL_EVENT 漂移`)
  }
})

test('[T-U02/写侧] 预登记事件可按映射 cls 写入 v2 journal，hash 链可校验、可重放（path/planId/attempt 只落 payload）', () => {
  const journal = createMemoryJournal({ runId: 'R-URE-EVT', recordVersion: 2 })
  const order = (extra) => buildOrder({ epoch: 1, rank: 0, nodeId: '', attempt: 0, ...extra })
  journal.append(JOURNAL_EVENT.RUN_CREATED, { flowId: 'f', nodes: [], engineFace: 'dag', path: '/' }, order({ cls: ORDER_CLS.RUN, sub: 0 }))
  journal.append(JOURNAL_EVENT.PLAN_OPENED, { path: '/a', planId: 'p1', attempt: 1, depth: 1 }, order({ cls: EVENT_CLS[JOURNAL_EVENT.PLAN_OPENED] }))
  journal.append(JOURNAL_EVENT.SCOPE_CHECK, { path: '/a', atSeq: 3, activeMs: 10, concurrencyHighWater: 1 }, order({ cls: EVENT_CLS[JOURNAL_EVENT.SCOPE_CHECK] }))
  journal.append(JOURNAL_EVENT.GATE_WAITING, { gateId: 'g1', path: '/a', planId: 'p1', attempt: 1, since: 5 }, order({ cls: EVENT_CLS[JOURNAL_EVENT.GATE_WAITING] }))
  journal.append(JOURNAL_EVENT.GATE_REQUESTED, { gateId: 'g1', path: '/a', attempt: 1 }, order({ cls: EVENT_CLS[JOURNAL_EVENT.GATE_REQUESTED] }))
  journal.append(JOURNAL_EVENT.VERIFY_STARTED, { path: '/a', policyId: 'composite' }, order({ cls: EVENT_CLS[JOURNAL_EVENT.VERIFY_STARTED] }))
  journal.append(JOURNAL_EVENT.ARTIFACT_WRITTEN, { path: '/a', resolvedPath: 'x/y.json', sha256: 'ab' }, order({ cls: EVENT_CLS[JOURNAL_EVENT.ARTIFACT_WRITTEN] }))
  journal.append(JOURNAL_EVENT.PATH_ENDED, { path: '/a', status: 'succeeded' }, order({ cls: EVENT_CLS[JOURNAL_EVENT.PATH_ENDED] }))
  journal.append(JOURNAL_EVENT.RUN_ENDED, { status: 'succeeded', outputs: null, error: null, stats: {} }, order({ rank: RUN_ENDED_RANK, cls: ORDER_CLS.RUN_ENDED }))
  const records = journal.snapshot()

  // hash body 字段集不变（path 等只在 payload）
  for (const record of records) {
    assert.deepEqual(
      Object.keys(journalHashBody(record)).sort(),
      ['event', 'order', 'payloadHash', 'prevHash', 'run', 'seq', 'ts', 'v'],
      'hash body 字段集必须是 ADR-010 原集',
    )
    assert.equal(record.path, undefined, 'path 不得成为条目顶层字段')
    assert.equal(hashJournalEntry(record), record.hash)
  }
  assert.equal(verifyJournal(records).ok, true)
  // 读侧对 URE 事件 fail-open（default 分支不参与状态），但不得抛错；run 终态仍由 run/ended 决定
  const state = replayJournal(records)
  assert.equal(state.final.status, 'succeeded', '含 URE 事件的账本仍可重放')
})

test('[T-U02/写侧闭集] 未登记事件名没有 cls 映射 → 写侧 fail-closed（E_JOURNAL_WRITE_FAILED），不得静默落账', () => {
  assert.equal(EVENT_CLS['plan/started'], undefined)
  const journal = createMemoryJournal({ runId: 'R-URE-UNKNOWN', recordVersion: 2 })
  journal.append(JOURNAL_EVENT.RUN_CREATED, { flowId: 'f', nodes: [] }, buildOrder({ epoch: 1, cls: ORDER_CLS.RUN }))
  // 模拟引擎写侧：cls 来自 EVENT_CLS，未登记 → 不得构造 order（buildOrder 收到 undefined cls 即拒）
  assert.throws(
    () => journal.append('plan/started', { path: '/a' }, { epoch: 1, cls: EVENT_CLS['plan/started'] }),
    (error) => error.code === 'E_JOURNAL_WRITE_FAILED',
  )
})

test('[T-U02/错误码] URE P0 新错误码全部已登记、唯一、符合 E_* 形状；E_PATH_ESCAPE 复用既有码不重复登记', () => {
  const all = new Set(Object.values(ERROR_CODES))
  assert.equal(new Set(URE_P0_ERROR_CODES).size, URE_P0_ERROR_CODES.length, '新错误码不得重复')
  for (const code of URE_P0_ERROR_CODES) {
    assert.ok(all.has(code), `${code} 未登记到 ERROR_CODES`)
    assert.match(code, /^E_[A-Z][A-Z0-9_]+$/)
  }
  const required = [
    'E_SCOPE_DEPTH', 'E_SCOPE_EXHAUSTED', 'E_SCOPE_NO_PROGRESS', 'E_PATH_OUT_OF_SCOPE', 'E_DAG_NESTED_ROOT',
    'E_AUDIT_SELF_ASSIGN', 'E_AUDIT_NOT_HETEROGENEOUS', 'E_AUDIT_EXPORT_DENIED', 'E_GATE_RESUME_UNSUPPORTED',
    'E_GATE_STRAY', 'E_CAPABILITY_DENIED', 'E_CORE_HASH_MISMATCH',
  ]
  for (const code of required) assert.ok(URE_P0_ERROR_CODES.includes(code), `缺少登记：${code}`)
  assert.ok(all.has('E_PATH_ESCAPE'), 'E_PATH_ESCAPE 是 M1/T4 既有码')
  assert.ok(!URE_P0_ERROR_CODES.includes('E_PATH_ESCAPE'), 'E_PATH_ESCAPE 复用，不重复登记')
})

test('[T-U02/引擎面] ENGINE_FACES 闭集 = flow | dag（docs/20 AI-9；flow_run→flow、dag_run→dag）', () => {
  assert.deepEqual([...ENGINE_FACES], ['flow', 'dag'])
})
