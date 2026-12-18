/**
 * M1/T9 · 小并发（现行缺省/硬帽 ≤5；旧 T9 口径 ≤3）+ 确定性 journal 双序 + join/失败/取消（A49–A56）。
 *
 * 结构：
 *  - §A 双序 journal 纯函数（order 全序 / 版本兼容 / 两段式 fold / 置换对拍 / 事件多重集与 digest）
 *  - §B 并发调度纯函数（topoRank / parallelSiblings / 写集冲突 G14 / HB-7）
 *  - §C 引擎真并发（A49 真并行 / A50 上限与背压 / A51 确定性对拍 / A52 编译正控 /
 *       A53 取消传播 / A54 失败传播 / A55 join 屏障 / A56 旧 journal 兼容 / maxConcurrency=1 退化）
 *
 * 纪律：本文件只读既有实现，不改产品代码以外的任何文件；内核测试必须在 flow-core 目录跑。
 */

import test from 'node:test'
import assert from 'node:assert/strict'

import {
  DEFAULT_BUDGETS,
  FlowEngine,
  JOURNAL_EVENT,
  SimulatedCrash,
  VirtualClock,
  createMemoryJournal,
  hashJournalEntry as indexHashJournalEntry,
  validateFlowDefinition,
} from '../index.js'
import {
  GENESIS_HASH,
  JOURNAL_VERSION,
  ORDER_CLS,
  RUN_ENDED_RANK,
  buildEntry,
  compareOrder,
  eventMultiset,
  hashJournalEntry,
  journalHashBody,
  verifyJournal,
} from '../src/journal.js'
import {
  compareOrder as compareOrderRef,
  fold,
  journalEntries,
  entriesOf,
  runEndedPayload,
  normalizeRunState,
  normalizeFoldState,
  multisetOf,
  parallelFlow,
  flowDef,
  sessionNode,
  createRunHarness,
  ControlledExecutor,
  Deferred,
  waitFor,
  findWriteConflicts,
  nodeWriteSet,
  parallelSiblings,
  permutationDigest,
  topoRank,
} from './m1-helpers.mjs'

const entryTypes = (entries) => entries.map((entry) => entry.event)
const nodeStarts = (entries) => entries.filter((entry) => entry.event === JOURNAL_EVENT.NODE_START)
const nodeSettled = (entries, nodeId) =>
  entries.filter((entry) => entry.event === JOURNAL_EVENT.NODE_SETTLED && entry.payload?.nodeId === nodeId)

/** 构造一个 v2 order（缺省 epoch=1/rank=1/nodeId='a'/attempt=1/cls=0/sub=0）。 */
function order(patch = {}) {
  return { epoch: 1, rank: 1, nodeId: 'a', attempt: 1, cls: 0, sub: 0, ...patch }
}

/** 线性 session 链（start → n1 → ... → end），T9 兼容性/epoch 用例用。 */
function linearFlow(count = 2) {
  /** @type {any[]} */
  const nodes = [{ id: 'start', type: 'start', title: 'start' }]
  for (let index = 1; index <= count; index += 1) nodes.push(sessionNode(`n${index}`, { outputs: { out: '@result' } }))
  nodes.push({ id: 'end', type: 'end', title: 'end' })
  /** @type {any[]} */
  const edges = [{ from: 'start', to: 'n1' }]
  for (let index = 1; index < count; index += 1) edges.push({ from: `n${index}`, to: `n${index + 1}` })
  edges.push({ from: `n${count}`, to: 'end' })
  return flowDef({ id: `t9-linear-${count}`, nodes, edges })
}

// ===================== §A 双序 journal 纯函数 =====================

test('[A56/order] order 全序比较器：同 rank 同 node 多事件 / 跨 epoch / 99 尾哨兵 / 同键可比', () => {
  assert.equal(compareOrderRef, compareOrder, 'helpers 复导出必须同一实现（单一真源）')
  const base = order()
  // 同 rank/node/attempt：cls 决定 node/start(2) < node/terminal(4) < edge(6) < adopt(8)
  assert.ok(compareOrder(base, order({ cls: ORDER_CLS.NODE_TERMINAL })) < 0)
  assert.ok(compareOrder(order({ cls: ORDER_CLS.ADOPT }), order({ cls: ORDER_CLS.NODE_TERMINAL })) > 0)
  // 同 (rank,node,attempt,cls)：sub 决定先后
  assert.ok(compareOrder(order({ sub: 1 }), order({ sub: 0 })) > 0)
  // nodeId 字典序 / attempt / rank / epoch
  assert.ok(compareOrder(order({ nodeId: 'a' }), order({ nodeId: 'b' })) < 0)
  assert.ok(compareOrder(order({ attempt: 2 }), order({ attempt: 1 })) > 0)
  assert.ok(compareOrder(order({ rank: 2 }), order({ rank: 1 })) > 0)
  assert.ok(compareOrder(order({ epoch: 2 }), order({ epoch: 1 })) > 0)
  // 99 尾哨兵恒在最后（rank=0x7FFFFFFF）
  const tail = order({ rank: RUN_ENDED_RANK, nodeId: '', attempt: 0, cls: ORDER_CLS.RUN_ENDED })
  assert.ok(compareOrder(base, tail) < 0)
  // 任意两条合法 order 必可比 + 传递 + 反对称
  const samples = [
    order(),
    order({ cls: ORDER_CLS.NODE_TERMINAL }),
    order({ attempt: 2 }),
    order({ nodeId: 'z' }),
    order({ rank: 9 }),
    order({ epoch: 2 }),
    tail,
  ]
  for (const left of samples) for (const right of samples) {
    const forwardSign = Math.sign(compareOrder(left, right)) + 0
    const backwardSign = -Math.sign(compareOrder(right, left)) + 0
    assert.equal(forwardSign, backwardSign, `反对称性：${JSON.stringify(left)} vs ${JSON.stringify(right)}`)
  }
  const sorted = [...samples].reverse().sort(compareOrder)
  for (let index = 1; index < sorted.length; index += 1) assert.ok(compareOrder(sorted[index - 1], sorted[index]) <= 0)
})

test('[A56/order] buildEntry：v2 必须带 order；v1 拒收 order；run/ended 尾哨兵强制；cls 闭集', () => {
  const common = { seq: 1, ts: 1000, runId: 'r-order', event: 'node/start', payload: {} }
  const v2 = buildEntry({ ...common, prevHash: GENESIS_HASH, order: order({ cls: ORDER_CLS.NODE_START }) })
  assert.equal(v2.v, JOURNAL_VERSION.DUAL_ORDER)
  assert.deepEqual(v2.order, order({ cls: ORDER_CLS.NODE_START }))
  const v1 = buildEntry({ ...common, event: 'run/started', prevHash: GENESIS_HASH })
  assert.equal(v1.v, JOURNAL_VERSION.LEGACY)
  assert.equal(v1.order, undefined)
  assert.throws(() => buildEntry({ ...common, prevHash: GENESIS_HASH, version: 2 }), (error) => error.code === 'E_JOURNAL_WRITE_FAILED')
  assert.throws(() => buildEntry({ ...common, prevHash: GENESIS_HASH, version: 1, order: order() }), (error) => error.code === 'E_JOURNAL_WRITE_FAILED')
  // run/ended 必须 cls=99 + rank=0x7FFFFFFF
  assert.throws(
    () => buildEntry({ seq: 1, ts: 1, runId: 'r', event: 'run/ended', payload: {}, prevHash: GENESIS_HASH, order: order({ cls: ORDER_CLS.RUN }) }),
    (error) => error.code === 'E_JOURNAL_WRITE_FAILED',
  )
  const ended = buildEntry({
    seq: 1,
    ts: 1,
    runId: 'r',
    event: 'run/ended',
    payload: {},
    prevHash: GENESIS_HASH,
    order: order({ rank: RUN_ENDED_RANK, nodeId: '', attempt: 0, cls: ORDER_CLS.RUN_ENDED }),
  })
  assert.equal(ended.order.cls, 99)
  // 非闭集 cls / 非法 epoch 一律拒（fail-closed）
  assert.throws(() => buildEntry({ ...common, prevHash: GENESIS_HASH, order: order({ cls: 14 }) }), (error) => error.code === 'E_JOURNAL_WRITE_FAILED')
  assert.throws(() => buildEntry({ ...common, prevHash: GENESIS_HASH, order: order({ epoch: 0 }) }), (error) => error.code === 'E_JOURNAL_WRITE_FAILED')
})

test('[A56/verify] v2 hash 链含 order：链可校验；篡改 order → 校验失败（fail-closed）', () => {
  const journal = createMemoryJournal({ runId: 'r-verify', recordVersion: 2 })
  journal.append('run/created', { flowId: 'x' }, order({ rank: 0, nodeId: '', attempt: 0, cls: ORDER_CLS.RUN, sub: 0 }))
  journal.append('node/start', { nodeId: 'a', attempt: 1 }, order({ cls: ORDER_CLS.NODE_START }))
  journal.append('node/settled', { nodeId: 'a', attempt: 1, status: 'succeeded' }, order({ cls: ORDER_CLS.NODE_TERMINAL }))
  const records = journal.snapshot()
  assert.equal(verifyJournal(records).ok, true)
  const tampered = JSON.parse(JSON.stringify(records))
  tampered[1].order.rank = 99
  const broken = verifyJournal(tampered)
  assert.equal(broken.ok, false, 'order 篡改必须被 hash 链发现')
  // 旧 v1 journal（无 order）链仍可校验
  const legacy = createMemoryJournal({ runId: 'r-verify-v1' })
  legacy.append('run/created', { flowId: 'x' })
  legacy.append('run/ended', { status: 'succeeded' })
  assert.equal(verifyJournal(legacy.snapshot()).ok, true)
})

test('[A56/forge] hashJournalEntry 是写/校验同口径的伪造重算入口（插件 A63/A60 forge 助手复用同一实现）', () => {
  // 生产写路径产出的链，用 hashJournalEntry 逐步重算必须逐条相等（唯一实现，禁止测试复制 hash body）
  const journal = createMemoryJournal({ runId: 'r-forge', recordVersion: 2 })
  journal.append('run/created', { flowId: 'f', nodes: [{ id: 'a' }] }, order({ rank: 0, nodeId: '', attempt: 0, cls: ORDER_CLS.RUN, sub: 0 }))
  journal.append('node/start', { nodeId: 'a', attempt: 1 }, order({ nodeId: 'a', cls: ORDER_CLS.NODE_START }))
  journal.append('node/settled', { nodeId: 'a', attempt: 1, status: 'succeeded', output: { v: 1 } }, order({ nodeId: 'a', cls: ORDER_CLS.NODE_TERMINAL }))
  const records = journal.snapshot()
  let prevHash = GENESIS_HASH
  for (const entry of records) {
    assert.equal(journalHashBody(entry).prevHash, prevHash)
    assert.equal(hashJournalEntry(entry), entry.hash, '生产 write hash 必须可由同一导出函数重算')
    prevHash = entry.hash
  }
  // 伪造场景：改 payload 后用同一函数重算 payloadHash 与链 → 链"自洽"（供锚点比对类用例构造合法伪造件）
  const forged = JSON.parse(JSON.stringify(records))
  forged[2].payload.status = 'succeeded'
  let prev = GENESIS_HASH
  for (const entry of forged) {
    entry.prevHash = prev
    const body = journalHashBody({ ...entry, payloadHash: undefined })
    entry.payloadHash = body.payloadHash
    entry.hash = hashJournalEntry(body)
    prev = entry.hash
  }
  assert.equal(verifyJournal(forged).ok, true, '用唯一实现重算的伪造链应自洽（锚点/交叉校验用例的前提）')
  // 公开导出面（插件/其它 lane 经 flow-core/index.js 静态 import 使用）：与源码实现同一函数
  assert.equal(indexHashJournalEntry, hashJournalEntry, 'index.js 必须导出同一 hash 实现（禁止第二套）')
})

test('[A56] 旧 v1 journal：fold 按 seq 回退（旧串行语义）；混合版本 → E_JOURNAL_CORRUPT', () => {
  // v1：p1 已终态、p2 只有 start → fold 按物理 seq 应用，p2 = interrupted
  const legacy = createMemoryJournal({ runId: 'r-legacy' })
  legacy.append('run/created', { flowId: 'legacy', flowHash: 'sha256:legacy', inputs: { v: 1 }, nodes: [{ id: 'p1' }, { id: 'p2' }] })
  legacy.append('node/start', { nodeId: 'p1', attempt: 1 })
  legacy.append('node/settled', { nodeId: 'p1', attempt: 1, status: 'succeeded', output: { ok: 1 } })
  legacy.append('node/start', { nodeId: 'p2', attempt: 1 })
  const state = fold(legacy.snapshot())
  assert.equal(state.journalVersion, 1, 'v1 journal 必须回退旧串行语义')
  assert.equal(state.orderEpoch, 0)
  assert.equal(state.nodeStates.get('p1').status, 'succeeded')
  assert.equal(state.nodeStates.get('p2').status, 'interrupted')
  assert.deepEqual(state.interrupted, ['p2'])

  // 混合版本（前 v1 后 v2，链各自合法）→ fail-closed E_JOURNAL_CORRUPT（具名错误码）
  let seq = 0
  let prevHash = GENESIS_HASH
  const mixed = []
  const push = (event, payload, orderValue) => {
    const entry = buildEntry({ seq: seq + 1, ts: 1000 + seq, runId: 'r-mixed', event, payload, prevHash, order: orderValue })
    mixed.push(entry)
    seq = entry.seq
    prevHash = entry.hash
  }
  push('run/created', { flowId: 'mix' }, undefined)
  push('run/started', {}, order({ rank: 0, nodeId: '', attempt: 0, cls: ORDER_CLS.RUN, sub: 1 }))
  assert.throws(
    () => fold(mixed, { verify: true }),
    (error) => error.code === 'E_JOURNAL_CORRUPT' && /混合版本/.test(error.message),
  )
})

test('[A51/E2+E3] 同一逻辑记录集合的 3 种物理置换 → fold 深相等 + 事件多重集/digest 相等', () => {
  /** @type {any[]} */
  const logical = [
    { event: 'run/created', payload: { flowId: 'perm', flowHash: 'sha256:perm', inputs: {}, nodes: [{ id: 'p1' }, { id: 'p2' }, { id: 'p3' }] }, order: order({ rank: 0, nodeId: '', attempt: 0, cls: ORDER_CLS.RUN, sub: 0 }) },
    { event: 'run/started', payload: {}, order: order({ rank: 0, nodeId: '', attempt: 0, cls: ORDER_CLS.RUN, sub: 1 }) },
    { event: 'var/init', payload: { variables: {} }, order: order({ rank: 0, nodeId: '', attempt: 0, cls: ORDER_CLS.VAR, sub: 0 }) },
    { event: 'node/start', payload: { nodeId: 'p1', attempt: 1, inputHash: 'h1' }, order: order({ rank: 1, nodeId: 'p1', cls: ORDER_CLS.NODE_START }) },
    { event: 'node/start', payload: { nodeId: 'p2', attempt: 1, inputHash: 'h2' }, order: order({ rank: 2, nodeId: 'p2', cls: ORDER_CLS.NODE_START }) },
    { event: 'node/start', payload: { nodeId: 'p3', attempt: 1, inputHash: 'h3' }, order: order({ rank: 3, nodeId: 'p3', cls: ORDER_CLS.NODE_START }) },
    { event: 'node/spawned', payload: { nodeId: 'p1', attempt: 1, sessionId: 's1' }, order: order({ rank: 1, nodeId: 'p1', cls: ORDER_CLS.NODE_SPAWNED, sub: 0 }) },
    { event: 'node/spawned', payload: { nodeId: 'p2', attempt: 1, sessionId: 's2' }, order: order({ rank: 2, nodeId: 'p2', cls: ORDER_CLS.NODE_SPAWNED, sub: 0 }) },
    { event: 'node/spawned', payload: { nodeId: 'p3', attempt: 1, sessionId: 's3' }, order: order({ rank: 3, nodeId: 'p3', cls: ORDER_CLS.NODE_SPAWNED, sub: 0 }) },
    { event: 'node/settled', payload: { nodeId: 'p1', attempt: 1, status: 'succeeded', output: { node: 'p1' }, outputs: { out: { node: 'p1' } }, varWrites: { a: 1 }, sessionId: 's1', durationMs: 9 }, order: order({ rank: 1, nodeId: 'p1', cls: ORDER_CLS.NODE_TERMINAL }) },
    { event: 'node/settled', payload: { nodeId: 'p2', attempt: 1, status: 'succeeded', output: { node: 'p2' }, outputs: { out: { node: 'p2' } }, varWrites: { b: 2 }, sessionId: 's2', durationMs: 7 }, order: order({ rank: 2, nodeId: 'p2', cls: ORDER_CLS.NODE_TERMINAL }) },
    { event: 'node/settled', payload: { nodeId: 'p3', attempt: 1, status: 'succeeded', output: { node: 'p3' }, outputs: { out: { node: 'p3' } }, varWrites: { c: 3 }, sessionId: 's3', durationMs: 5 }, order: order({ rank: 3, nodeId: 'p3', cls: ORDER_CLS.NODE_TERMINAL }) },
    { event: 'edge/selected', payload: { from: 'p1', to: 'merge', selected: true }, order: order({ rank: 1, nodeId: 'p1', cls: ORDER_CLS.EDGE_SELECTED, sub: 0 }) },
    { event: 'edge/selected', payload: { from: 'p2', to: 'merge', selected: true }, order: order({ rank: 2, nodeId: 'p2', cls: ORDER_CLS.EDGE_SELECTED, sub: 0 }) },
    { event: 'edge/selected', payload: { from: 'p3', to: 'merge', selected: true }, order: order({ rank: 3, nodeId: 'p3', cls: ORDER_CLS.EDGE_SELECTED, sub: 0 }) },
    { event: 'run/ended', payload: { status: 'succeeded', outputs: null, error: null, stats: { nodeExecutions: 3, retries: 0, durationMs: 0, maxObservedConcurrency: 3, permutationDigest: 'sha256:x' } }, order: order({ rank: RUN_ENDED_RANK, nodeId: '', attempt: 0, cls: ORDER_CLS.RUN_ENDED, sub: 0 }) },
  ]
  const idx = (nodeId) => logical.findIndex((item) => item.payload?.nodeId === nodeId && item.event === 'node/settled')
  const permutations = [
    logical,
    [...logical.slice(0, 3), ...logical.slice(12), ...logical.slice(3, 12)],
    [logical[0], ...logical.slice(1).reverse()],
  ]
  const results = permutations.map((records) => {
    const journal = createMemoryJournal({ runId: 'r-perm', recordVersion: 2 })
    for (const item of records) journal.append(item.event, item.payload, item.order)
    const entries = journal.snapshot()
    assert.equal(verifyJournal(entries).ok, true)
    return {
      state: normalizeFoldState(fold(entries)),
      multiset: eventMultiset(entries),
      digest: permutationDigest(entries),
      physical: entries.map((entry) => `${entry.event}:${entry.payload?.nodeId ?? ''}`),
    }
  })
  assert.deepEqual(results[0].state, results[1].state)
  assert.deepEqual(results[0].state, results[2].state)
  assert.deepEqual(results[0].multiset, results[1].multiset)
  assert.deepEqual(results[0].multiset, results[2].multiset)
  assert.equal(results[0].digest, results[1].digest)
  assert.equal(results[0].digest, results[2].digest)
  // 物理序确实不同（双序存在意义：物理 seq 可变，逻辑 fold 不变）
  assert.notDeepEqual(results[0].physical, results[2].physical)
  // v2 fold 的状态与物理置换无关（apply 后按 order 全序）
  assert.deepEqual(Object.keys(results[0].state.nodeStates).sort(), ['p1', 'p2', 'p3'])
  assert.deepEqual(results[0].state.variables, { a: 1, b: 2, c: 3 })
  void idx
})

test('[A51/digest] permutationDigest 投影口径：仅剔除墙钟/会话/时长；与真源 entryLog 一致', () => {
  const journal = createMemoryJournal({ runId: 'r-digest', recordVersion: 2 })
  journal.append('run/created', { flowId: 'd', flowHash: 'sha256:d', inputs: {}, nodes: [] }, order({ rank: 0, nodeId: '', attempt: 0, cls: ORDER_CLS.RUN }))
  journal.append('node/start', { nodeId: 'a', attempt: 1, inputHash: 'h' }, order({ nodeId: 'a', cls: ORDER_CLS.NODE_START }))
  journal.append(
    'node/settled',
    { nodeId: 'a', attempt: 1, status: 'succeeded', output: { v: 1 }, sessionId: 's-1', durationMs: 123 },
    order({ nodeId: 'a', cls: ORDER_CLS.NODE_TERMINAL }),
  )
  const entries = journal.snapshot()
  // 同语义不同 sessionId/durationMs → digest 相等（剔除口径）
  const clone = JSON.parse(JSON.stringify(entries))
  clone[2].payload.sessionId = 's-2'
  clone[2].payload.durationMs = 999
  assert.deepEqual(eventMultiset(clone), eventMultiset(entries))
  assert.equal(permutationDigest(clone), permutationDigest(entries))
  // 语义字段（output）变化 → digest 变化
  const changed = JSON.parse(JSON.stringify(entries))
  changed[2].payload.output.v = 2
  assert.notEqual(permutationDigest(changed), permutationDigest(entries))
})

// ===================== §B 调度纯函数 / G14 / HB-7 =====================

test('[A55/A49/rank] topoRank：稳定拓扑序 1-based；与 run 级 rank=0 不冲突；deterministic', () => {
  const { graph } = validateFlowDefinition(parallelFlow({ branches: 3 }))
  const ranks = topoRank(graph)
  const lower = topoRank({ ...graph, topologicalOrder: [...graph.topologicalOrder].reverse() })
  // 同一图两次计算相等（纯函数）
  assert.deepEqual([...ranks.entries()].sort(), [...topoRank(graph).entries()].sort())
  assert.equal(Math.min(...ranks.values()), 1, '节点 rank 从 1 开始（run 级 rank=0 保留）')
  assert.equal(new Set(ranks.values()).size, graph.nodes.length, '每个节点 rank 唯一')
  // rank 单调于稳定拓扑序
  const sequence = graph.topologicalOrder.map((nodeId) => ranks.get(nodeId))
  for (let index = 1; index < sequence.length; index += 1) assert.ok(sequence[index] > sequence[index - 1])
  // reverse 只验证函数本身按传入 topologicalOrder 计算（不是结构推断）
  assert.equal(lower.get(graph.topologicalOrder[0]), graph.nodes.length)
})

test('[A52/纯函数] parallelSiblings + 写集冲突：并行兄弟同写 → CONCURRENCY_WRITE_CONFLICT（含 nodeId/key）', () => {
  const conflict = flowDef({
    id: 'write-conflict',
    nodes: [
      { id: 'start', type: 'start' },
      sessionNode('p1', { setVariables: { x: '@result' } }),
      sessionNode('p2', { setVariables: { x: '@result' } }),
      { id: 'merge', type: 'join', config: { mode: 'all' }, io: { inputs: { a: '@nodes.p1.outputs.out', b: '@nodes.p2.outputs.out' } } },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'p1' },
      { from: 'start', to: 'p2' },
      { from: 'p1', to: 'merge' },
      { from: 'p2', to: 'merge' },
      { from: 'merge', to: 'end' },
    ],
  })
  const { graph } = validateFlowDefinition({ ...conflict, budgets: { maxConcurrency: 1 } })
  const pairs = parallelSiblings(graph)
  assert.ok(pairs.some(([a, b]) => (a === 'p1' && b === 'p2') || (a === 'p2' && b === 'p1')), 'p1/p2 必须是并行兄弟')
  const violations = findWriteConflicts(graph, { concurrency: 3 })
  assert.equal(violations.length, 1)
  assert.equal(violations[0].code, 'CONCURRENCY_WRITE_CONFLICT')
  assert.deepEqual([...violations[0].nodeIds].sort(), ['p1', 'p2'])
  assert.equal(violations[0].key, 'x')
  // 并发度 1 → 无写序竞争，不检查
  assert.deepEqual(findWriteConflicts(graph, { concurrency: 1 }), [])
  // 写集推导：setVariables ∪ judge fallbackVar ∪ code config.set
  assert.deepEqual(nodeWriteSet({ io: { setVariables: { b: 1, a: 2 } } }), ['a', 'b'])
  assert.deepEqual(nodeWriteSet({ type: 'judge', config: { fallbackVar: 'fb' }, io: { setVariables: { v: 1 } } }), ['fb', 'v'])
})

test('[A52/编译] 两并行兄弟写同一 vars.x → E_DSL_INVALID + violation CONCURRENCY_WRITE_CONFLICT；join.compute 正控通过', () => {
  const conflictFlow = flowDef({
    id: 'compile-write-conflict',
    nodes: [
      { id: 'start', type: 'start' },
      sessionNode('p1', { setVariables: { x: '@result' } }),
      sessionNode('p2', { setVariables: { x: '@result' } }),
      { id: 'merge', type: 'join', config: { mode: 'all' }, io: { inputs: { a: '@nodes.p1.outputs.out', b: '@nodes.p2.outputs.out' } } },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'p1' },
      { from: 'start', to: 'p2' },
      { from: 'p1', to: 'merge' },
      { from: 'p2', to: 'merge' },
      { from: 'merge', to: 'end' },
    ],
  })
  assert.throws(
    () => validateFlowDefinition(conflictFlow),
    (error) => {
      assert.equal(error.code, 'E_DSL_INVALID')
      const violation = (error.details?.violations ?? []).find((item) => item.code === 'CONCURRENCY_WRITE_CONFLICT')
      assert.ok(violation, `缺少 CONCURRENCY_WRITE_CONFLICT 违规项：${JSON.stringify(error.details)}`)
      assert.deepEqual([...violation.nodeIds].sort(), ['p1', 'p2'])
      assert.equal(violation.key, 'x')
      return true
    },
  )
  // 正控 A：显式 maxConcurrency=1（串行）时允许（无写序竞争）
  assert.doesNotThrow(() => validateFlowDefinition({ ...conflictFlow, budgets: { maxConcurrency: 1 } }))
  // 正控 B：join.compute 串行写同一变量 → 合法（join 是下游汇合点，与分支不是并行兄弟）
  const joinFlow = flowDef({
    id: 'join-compute',
    variables: { x: 0 },
    nodes: [
      { id: 'start', type: 'start' },
      sessionNode('p1', { setVariables: { y: '@result' } }),
      sessionNode('p2', { setVariables: { z: '@result' } }),
      {
        id: 'merge',
        type: 'join',
        config: { mode: 'all' },
        io: { inputs: { a: '@nodes.p1.outputs.out', b: '@nodes.p2.outputs.out' }, outputs: { joined: '@result.joined' }, setVariables: { x: '@result.joined' } },
      },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'p1' },
      { from: 'start', to: 'p2' },
      { from: 'p1', to: 'merge' },
      { from: 'p2', to: 'merge' },
      { from: 'merge', to: 'end' },
    ],
  })
  assert.doesNotThrow(() => validateFlowDefinition(joinFlow))
})

test('[A50/HB-7] DEFAULT_BUDGETS.maxConcurrency=5（2026-12-15 D-07：3→5）；声明 >5 → E_FLOW_BUDGET_INVALID（不得静默钳）', () => {
  assert.equal(DEFAULT_BUDGETS.maxConcurrency, 5)
  const flow = parallelFlow({ branches: 2 })
  assert.throws(
    () => validateFlowDefinition({ ...flow, budgets: { maxConcurrency: 6 } }),
    (error) => error.code === 'E_FLOW_BUDGET_INVALID' && /HB-7/.test(error.message),
  )
  assert.doesNotThrow(() => validateFlowDefinition({ ...flow, budgets: { maxConcurrency: 5 } }))
})

// ===================== §C 引擎真并发 =====================

test('[A49] 3 分支真并行：任一 settle 前 ≥3 个 node/start；maxObservedConcurrency===3；join 晚于全分支终态', async () => {
  const executor = new ControlledExecutor({ behavior: () => ({ hold: true }) })
  const harness = createRunHarness({ flow: parallelFlow({ branches: 3 }), executor, runId: 'a49-run', clock: new VirtualClock(0) })
  const runPromise = harness.run()
  await executor.waitForActive(3)
  const midEntries = journalEntries(harness.journal)
  const branchIds = new Set(['p1', 'p2', 'p3'])
  const branchStarts = (entries) => entries.filter((entry) => entry.event === JOURNAL_EVENT.NODE_START && branchIds.has(entry.payload?.nodeId))
  assert.equal(branchStarts(midEntries).length, 3, '任一 settle 前必须有 3 个 node/start')
  assert.equal(
    midEntries.filter((entry) => entry.event === JOURNAL_EVENT.NODE_SETTLED && branchIds.has(entry.payload?.nodeId)).length,
    0,
    '此时不应有任何分支 node/settled',
  )
  assert.equal(executor.maxActive, 3, '执行器层面 3 分支同时在跑')
  for (const nodeId of ['p1', 'p2', 'p3']) executor.release(nodeId)
  const result = await runPromise
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(result.stats.maxObservedConcurrency, 3)
  const entries = journalEntries(harness.journal)
  const ended = runEndedPayload(entries)
  assert.equal(ended.stats.maxObservedConcurrency, 3)
  const lastBranchSettle = Math.max(
    ...['p1', 'p2', 'p3'].map((nodeId) =>
      entries.findIndex((entry) => entry.event === JOURNAL_EVENT.NODE_SETTLED && entry.payload?.nodeId === nodeId),
    ),
  )
  const mergeStart = entries.findIndex((entry) => entry.event === JOURNAL_EVENT.NODE_START && entry.payload?.nodeId === 'merge')
  assert.ok(mergeStart > lastBranchSettle, 'join(all) 必须在全部分支终态之后才开始（A55）')
  assert.equal(result.stats.permutationDigest, permutationDigest(entries), 'stats.permutationDigest 必须可由 journal 重算')
})

test('[A55] join 屏障：分支未全部终态时 join 不得 node/start；全部终态后才触发', async () => {
  const executor = new ControlledExecutor({ behavior: () => ({ hold: true }) })
  const harness = createRunHarness({ flow: parallelFlow({ branches: 3 }), executor, runId: 'a55-run', clock: new VirtualClock(0) })
  const runPromise = harness.run()
  await executor.waitForActive(3)
  executor.release('p1')
  executor.release('p2')
  // 等待 p1/p2 settle 被提交（journal 出现 node/settled），p3 仍挂起
  await waitFor(() => nodeSettled(journalEntries(harness.journal), 'p1').length === 1 && nodeSettled(journalEntries(harness.journal), 'p2').length === 1)
  assert.equal(nodeStarts(journalEntries(harness.journal)).filter((entry) => entry.payload?.nodeId === 'merge').length, 0, '提前触发 join 必须被拒')
  executor.release('p3')
  const result = await runPromise
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  const entries = journalEntries(harness.journal)
  const mergeStartIndex = entries.findIndex((entry) => entry.event === JOURNAL_EVENT.NODE_START && entry.payload?.nodeId === 'merge')
  assert.ok(mergeStartIndex > 0)
  for (const nodeId of ['p1', 'p2', 'p3']) {
    const settledIndex = entries.findIndex((entry) => entry.event === JOURNAL_EVENT.NODE_SETTLED && entry.payload?.nodeId === nodeId)
    assert.ok(mergeStartIndex > settledIndex, `join 必须晚于 ${nodeId} 的 node/settled`)
  }
})

// 2026-12-15 D-07：单流程并发缺省/硬帽 3→5；本用例保原意「分支数 > 上限的前缀准入补位」，
// 分支数随之 5→6（若仍用 5 分支则无排队、用例失效）；上限语义与断言形状不变。
test('[A50] 6 分支并发上限 ≤5（任意时刻 inFlight ≤5）；前缀准入补位', async () => {
  const executor = new ControlledExecutor({ behavior: () => ({ hold: true }) })
  const harness = createRunHarness({ flow: parallelFlow({ branches: 6 }), executor, runId: 'a50-cap', clock: new VirtualClock(0) })
  const runPromise = harness.run()
  await executor.waitForActive(5)
  assert.equal(executor.active.size, 5, '第一波恰好 5 个在跑')
  assert.ok(executor.maxActive <= 5)
  for (const nodeId of ['p1', 'p2', 'p3', 'p4', 'p5']) executor.release(nodeId)
  await executor.waitFor(() => executor.active.size === 1, { label: '第二波补位 1 个（p6）' })
  assert.ok(executor.active.size <= 5)
  executor.release('p6')
  const result = await runPromise
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.ok(executor.maxActive <= 5, `任意前缀 inFlight 必须 ≤5，实际 ${executor.maxActive}`)
  assert.equal(result.stats.maxObservedConcurrency, 5)
  const branchIds = new Set(['p1', 'p2', 'p3', 'p4', 'p5', 'p6'])
  assert.equal(
    journalEntries(harness.journal).filter((entry) => entry.event === JOURNAL_EVENT.NODE_START && branchIds.has(entry.payload?.nodeId)).length,
    6,
  )
})

test('[A50] 背压 ACTIVATION_LIMIT_REACHED：退避后成功、不判失败、不计重试预算', async () => {
  const executor = new ControlledExecutor({
    behavior: (args) =>
      args.node.id === 'p1' && args.attempt < 3 ? { error: { code: 'ACTIVATION_LIMIT_REACHED', message: '会话容量不足' } } : { output: { node: args.node.id } },
  })
  const harness = createRunHarness({ flow: parallelFlow({ branches: 2 }), executor, runId: 'a50-backpressure', clock: new VirtualClock(0) })
  const result = await harness.run()
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.deepEqual(
    executor.calls.filter((call) => call.nodeId === 'p1').map((call) => call.attempt),
    [1, 2, 3],
    '背压应重试到成功（attempt 递增）',
  )
  assert.equal(result.stats.retries, 0, '背压不计重试预算')
  assert.equal(result.nodes.p1.attempts, 3)
  const entries = journalEntries(harness.journal)
  const retries = entriesOf(entries, JOURNAL_EVENT.NODE_RETRY).filter((entry) => entry.payload?.nodeId === 'p1')
  assert.equal(retries.length, 2)
  assert.ok(retries.every((entry) => entry.payload?.backpressure === true), '背压重试必须落 backpressure:true 审计')
  assert.equal(nodeSettled(entries, 'p1').length, 1, '背压不得写 failed 终态')
  assert.equal(nodeSettled(entries, 'p1')[0].payload.status, 'succeeded')
})

test('[A51] 确定性对拍：3 种受控交错 → E1 RunState / E2 fold / E3 事件多重集 / E4 graphHash / digest 全等', async () => {
  /** @param {string[]} releaseOrder */
  async function runInterleaved(releaseOrder) {
    const executor = new ControlledExecutor({ behavior: () => ({ hold: true }) })
    const harness = createRunHarness({
      flow: parallelFlow({ branches: 3 }),
      executor,
      runId: 'a51-run',
      clock: new VirtualClock(1000),
    })
    const runPromise = harness.run()
    await executor.waitForActive(3)
    for (const nodeId of releaseOrder) {
      executor.release(nodeId)
      await waitFor(
        () => nodeSettled(journalEntries(harness.journal), nodeId).length === 1,
        { label: `settle 提交 ${nodeId}` },
      )
    }
    const result = await runPromise
    const entries = journalEntries(harness.journal)
    return { result, entries, state: fold(entries) }
  }
  const first = await runInterleaved(['p1', 'p2', 'p3'])
  const second = await runInterleaved(['p3', 'p1', 'p2'])
  const third = await runInterleaved(['p2', 'p3', 'p1'])
  // E1 RunState 深相等（剔除墙钟/时长）
  assert.deepEqual(normalizeRunState(first.result), normalizeRunState(second.result))
  assert.deepEqual(normalizeRunState(first.result), normalizeRunState(third.result))
  // E2 fold 深相等
  assert.deepEqual(normalizeFoldState(first.state), normalizeFoldState(second.state))
  assert.deepEqual(normalizeFoldState(first.state), normalizeFoldState(third.state))
  // E3 事件多重集相等（与 permutationDigest 同一投影口径 —— 同一个 helper）
  assert.deepEqual(multisetOf(first.entries), multisetOf(second.entries))
  assert.deepEqual(multisetOf(first.entries), multisetOf(third.entries))
  // E4 graphHash 相等
  assert.equal(first.result.flowHash, second.result.flowHash)
  assert.equal(first.result.flowHash, third.result.flowHash)
  // permutationDigest 相等（run/ended.stats）且 == 重算
  const digests = [first, second, third].map(({ entries }) => runEndedPayload(entries).stats.permutationDigest)
  assert.equal(new Set(digests).size, 1)
  for (const { entries } of [first, second, third]) assert.equal(runEndedPayload(entries).stats.permutationDigest, permutationDigest(entries))
  // 物理写序（seq）允许不同：三种交错的 node/settled 物理先后至少有一对不同（证明双序吸收物理交错）
  const physicalOrders = [first, second, third].map(({ entries }) =>
    entries.filter((entry) => entry.event === JOURNAL_EVENT.NODE_SETTLED).map((entry) => entry.payload.nodeId).join(','),
  )
  assert.notEqual(new Set(physicalOrders).size, 1, `三种交错的物理 settle 序应至少不同：${physicalOrders.join(' | ')}`)
})

test('[A51/退化] maxConcurrency=1：退化串行（v0.1 语义），maxObservedConcurrency===1，状态与并发版一致', async () => {
  const serialExecutor = new ControlledExecutor({ behavior: (args) => ({ output: { node: args.node.id } }) })
  const serial = createRunHarness({
    flow: parallelFlow({ branches: 3 }),
    executor: serialExecutor,
    runId: 'a51-serial',
    engineOptions: { maxConcurrency: 1 },
    clock: new VirtualClock(0),
  })
  const serialResult = await serial.run()
  assert.equal(serialResult.status, 'succeeded', JSON.stringify(serialResult.error))
  assert.equal(serialResult.stats.maxObservedConcurrency, 1)
  assert.equal(serialExecutor.maxActive, 1, 'maxConcurrency=1 必须真串行（同一时刻 only 1 in flight）')
  const concurrentExecutor = new ControlledExecutor({ behavior: (args) => ({ output: { node: args.node.id } }) })
  const concurrent = createRunHarness({ flow: parallelFlow({ branches: 3 }), executor: concurrentExecutor, runId: 'a51-serial' })
  const concurrentResult = await concurrent.run()
  assert.deepEqual(normalizeRunState(serialResult), normalizeRunState(concurrentResult), 'v0.1 串行语义与并发语义最终状态一致')
})

test('[A53] 取消传播：run 取消 → 每在跑节点 signal abort 恰 1 次 + dispose=在跑数 + 无新 node/start + 终态 cancelled', async () => {
  const executor = new ControlledExecutor({ behavior: () => ({ hold: true }) })
  const harness = createRunHarness({ flow: parallelFlow({ branches: 3 }), executor, runId: 'a53-run', clock: new VirtualClock(0) })
  const runPromise = harness.run()
  await executor.waitForActive(3)
  harness.engine.cancel('T9 取消用例')
  const result = await runPromise
  assert.equal(result.status, 'cancelled')
  assert.equal(result.error.code, 'E_RUN_CANCELLED')
  // 每在跑节点 abort 恰 1 次
  assert.equal(executor.abortLog.length, 3, `abort 次数=${executor.abortLog.length}（应=在跑数 3）`)
  for (const nodeId of ['p1', 'p2', 'p3']) assert.equal(executor.calls.filter((call) => call.nodeId === nodeId && call.aborted === 1).length, 1)
  // dispose 次数=取消时在跑数
  assert.equal(executor.disposeCalls.length, 3, `dispose 次数=${executor.disposeCalls.length}（应=在跑数 3）`)
  const entries = journalEntries(harness.journal)
  const branchIds = new Set(['p1', 'p2', 'p3'])
  assert.equal(
    entries.filter((entry) => entry.event === JOURNAL_EVENT.NODE_START && branchIds.has(entry.payload?.nodeId)).length,
    3,
    '取消后不得有新 node/start',
  )
  assert.equal(entries.filter((entry) => entry.event === JOURNAL_EVENT.NODE_START && ['merge', 'end'].includes(entry.payload?.nodeId)).length, 0)
  const ended = runEndedPayload(entries)
  assert.equal(ended.status, 'cancelled')
  const state = fold(entries)
  assert.equal(state.final?.status, 'cancelled')
  for (const nodeId of ['p1', 'p2', 'p3']) assert.equal(state.nodeStates.get(nodeId).status, 'failed')
  assert.deepEqual(state.interrupted, [], '取消收尾后不应残留 interrupted')
})

test('[A54] 失败传播 stop：多分支同时失败 → 主错误按逻辑序；兄弟被取消；join 不 hang', async () => {
  async function runStop(releaseOrder) {
    const executor = new ControlledExecutor({ behavior: () => ({ hold: true }) })
    const harness = createRunHarness({ flow: parallelFlow({ branches: 3 }), executor, runId: 'a54-stop', clock: new VirtualClock(0) })
    const runPromise = harness.run()
    await executor.waitForActive(3)
    // 同一同步块内先 p1 后 p2（或相反）放失败，p3 保持挂起 → 同批失败按 order 取主错误
    for (const nodeId of releaseOrder) {
      executor.fail(nodeId, { code: `E_BOOM_${nodeId.toUpperCase()}`, message: `${nodeId} 失败` })
    }
    const result = await runPromise
    return { result, entries: journalEntries(harness.journal), executor }
  }
  const forward = await runStop(['p1', 'p2'])
  assert.equal(forward.result.status, 'failed')
  assert.equal(forward.result.error.code, 'E_BOOM_P1', `主错误必须按逻辑序（p1 rank 更小），实际 ${forward.result.error.code}`)
  const backward = await runStop(['p2', 'p1'])
  assert.equal(backward.result.status, 'failed')
  assert.equal(backward.result.error.code, 'E_BOOM_P1', `物理完成序颠倒时主错误仍须按逻辑序，实际 ${backward.result.error.code}`)
  // 兄弟取消：p3 被 abort 1 次 + dispose 1 次 + 落 failed 终态；join 从未启动（不 hang）
  for (const run of [forward, backward]) {
    assert.equal(run.executor.abortLog.length, 1, '仅剩的在跑兄弟被取消 1 次')
    assert.equal(run.executor.disposeCalls.length, 1)
    const p1Settled = nodeSettled(run.entries, 'p1')
    const p2Settled = nodeSettled(run.entries, 'p2')
    assert.equal(p1Settled.length, 1)
    assert.equal(p2Settled.length, 1)
    assert.equal(p1Settled[0].payload.status, 'failed')
    assert.equal(p2Settled[0].payload.status, 'failed')
    const p3Settled = nodeSettled(run.entries, 'p3')
    assert.equal(p3Settled.length, 1)
    assert.equal(p3Settled[0].payload.error.code, 'E_RUN_CANCELLED')
    assert.equal(
      run.entries.filter((entry) => entry.event === JOURNAL_EVENT.NODE_START && ['merge', 'end'].includes(entry.payload?.nodeId)).length,
      0,
      'join 不得在被取消的 run 中启动',
    )
    assert.equal(runEndedPayload(run.entries).status, 'failed')
  }
})

test('[A54] 失败传播 continue-null：失败节点记 null 继续，join 正常执行（不 hang）', async () => {
  const executor = new ControlledExecutor({
    behavior: (args) =>
      args.node.id === 'p1'
        ? { error: { code: 'E_BOOM', message: 'p1 continue-null' } }
        : { output: { node: args.node.id } },
  })
  const harness = createRunHarness({
    flow: parallelFlow({ branches: 2, onError: 'continue-null' }),
    executor,
    runId: 'a54-continue',
    clock: new VirtualClock(0),
  })
  const result = await harness.run()
  assert.equal(result.status, 'completed_with_errors')
  assert.equal(result.nodes.p1.status, 'failed')
  assert.equal(result.nodes.p2.status, 'succeeded')
  assert.equal(result.nodes.merge.status, 'succeeded', 'join 必须继续执行（不 hang）')
  const entries = journalEntries(harness.journal)
  assert.equal(nodeSettled(entries, 'p1')[0].payload.status, 'failed')
  assert.equal(entries.filter((entry) => entry.event === JOURNAL_EVENT.NODE_START && entry.payload?.nodeId === 'merge').length, 1)
  assert.equal(runEndedPayload(entries).status, 'completed_with_errors')
})

test('[A52/引擎] 并行分支写集不相交 + join.compute 串行写同名变量 → 编译通过且执行成功', async () => {
  const executor = new ControlledExecutor({ behavior: (args) => ({ output: { node: args.node.id } }) })
  const joinFlow = flowDef({
    id: 'join-compute-run',
    variables: { x: 0 },
    nodes: [
      { id: 'start', type: 'start' },
      sessionNode('p1', { setVariables: { y: '@result' } }),
      sessionNode('p2', { setVariables: { z: '@result' } }),
      {
        id: 'merge',
        type: 'join',
        config: { mode: 'all' },
        io: {
          inputs: { a: '@nodes.p1.outputs.out', b: '@nodes.p2.outputs.out' },
          outputs: { joined: '@result.joined' },
          setVariables: { x: '@result.joined' },
        },
      },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'p1' },
      { from: 'start', to: 'p2' },
      { from: 'p1', to: 'merge' },
      { from: 'p2', to: 'merge' },
      { from: 'merge', to: 'end' },
    ],
  })
  const harness = createRunHarness({ flow: joinFlow, executor, runId: 'a52-positive', clock: new VirtualClock(0) })
  const result = await harness.run()
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.ok(result.variables.x !== undefined, 'join.compute 串行写变量必须生效')
  assert.equal(result.variables.y.node, 'p1')
  assert.equal(result.variables.z.node, 'p2')
})

test('[A56/引擎] v2 journal：崩溃后 resume 递增 epoch/续写 order，fold 与 hash 链保持有效', async () => {
  const runId = 'a56-v2-resume'
  const journal = createMemoryJournal({ runId, recordVersion: 2 })
  const executor = new ControlledExecutor({ behavior: (args) => ({ output: { node: args.node.id } }) })
  const clock = new VirtualClock(0)
  const engine = new FlowEngine({ executors: { default: executor, session: executor }, clock })
  const compiled = validateFlowDefinition(linearFlow(2))
  await assert.rejects(
    () =>
      engine.run(compiled, {
        runId,
        journal,
        hooks: {
          afterNodeSettled: (nodeId) => {
            if (nodeId === 'n1') throw new SimulatedCrash()
          },
        },
      }),
    SimulatedCrash,
  )
  const crashedEntries = journal.snapshot()
  assert.ok(crashedEntries.every((entry) => entry.v === 2 && entry.order), 'v2 journal 每条记录都必须带 order')
  const firstEpochs = [...new Set(crashedEntries.map((entry) => entry.order.epoch))]
  assert.deepEqual(firstEpochs, [1])
  const resumed = await engine.resume(compiled, runId, { journal })
  assert.equal(resumed.status, 'succeeded', JSON.stringify(resumed.error))
  const entries = journal.snapshot()
  const resumedEntry = entries.find((entry) => entry.event === JOURNAL_EVENT.RUN_RESUMED)
  assert.ok(resumedEntry, '缺 run/resumed')
  assert.equal(resumedEntry.order.epoch, 2, 'resume 必须递增 epoch')
  assert.equal(verifyJournal(entries).ok, true, '续写后 hash 链必须有效')
  const state = fold(entries)
  assert.equal(state.final?.status, 'succeeded')
  assert.equal(state.orderEpoch, 2)
  assert.deepEqual(state.interrupted, [])
  // 跨 epoch 的 digest 仍可由整 run journal 重算（run/ended 排除防自指）
  const endedPayload = runEndedPayload(entries)
  assert.equal(endedPayload.stats.permutationDigest, permutationDigest(entries))
  assert.ok(endedPayload.stats.maxObservedConcurrency >= 1)
})

test('[A56/引擎] v1 旧 journal：fold/status/resume 通过（等价旧串行语义），续写仍为 v1（不混版本）', async () => {
  const runId = 'a56-v1-resume'
  const journal = createMemoryJournal({ runId }) // 缺省 v1（旧格式）
  assert.equal(journal.recordVersion, 1)
  const executor = new ControlledExecutor({ behavior: (args) => ({ output: { node: args.node.id } }) })
  const engine = new FlowEngine({ executors: { default: executor, session: executor }, clock: new VirtualClock(0) })
  const compiled = validateFlowDefinition(linearFlow(2))
  await assert.rejects(
    () =>
      engine.run(compiled, {
        runId,
        journal,
        hooks: {
          afterNodeSettled: (nodeId) => {
            if (nodeId === 'n1') throw new SimulatedCrash()
          },
        },
      }),
    SimulatedCrash,
  )
  const crashed = fold(journal.snapshot())
  assert.equal(crashed.journalVersion, 1)
  const resumed = await engine.resume(compiled, runId, { journal })
  assert.equal(resumed.status, 'succeeded', JSON.stringify(resumed.error))
  const entries = journal.snapshot()
  assert.ok(entries.every((entry) => entry.v === 1 && entry.order === undefined), 'v1 journal 续写必须仍是 v1（禁止混合版本）')
  assert.equal(verifyJournal(entries).ok, true)
  const state = fold(entries)
  assert.equal(state.final?.status, 'succeeded')
  assert.equal(state.journalVersion, 1)
})

test('[A50/HB-7] DSL 声明 3（≤ 硬帽 5）但超过宿主并发余量 → 运行前置 E_FLOW_BUDGET_INVALID（不得静默钳）', async () => {
  const journal = createMemoryJournal({ runId: 'a50-host', recordVersion: 2 })
  const executor = new ControlledExecutor({ behavior: (args) => ({ output: { node: args.node.id } }) })
  const engine = new FlowEngine({
    executors: { default: executor, session: executor },
    clock: new VirtualClock(0),
    hostMaxActiveSubagents: 3,
    concurrencySafetyMargin: 2, // 可用余量 = 1 < 声明 3
  })
  const compiled = validateFlowDefinition(parallelFlow({ branches: 3 }))
  await assert.rejects(
    () => engine.run(compiled, { runId: 'a50-host', journal }),
    (error) => error.code === 'E_FLOW_BUDGET_INVALID' && /宿主并发余量/.test(error.message),
  )
  assert.equal(journal.snapshot().length, 0, '前置拒绝必须发生在 run/created 之前（节点零执行）')
  assert.equal(executor.calls.length, 0)
})

test('[A53/超时] 节点超时：节点级 abort + dispose（异常终止在跑节点），run failed 且不 hang', async () => {
  const executor = new ControlledExecutor({ behavior: () => ({ hold: true }) })
  const flow = flowDef({
    id: 'a53-timeout',
    nodes: [
      { id: 'start', type: 'start' },
      { ...sessionNode('hang'), config: { executor: 'default', timeoutMs: 5 } },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'hang' },
      { from: 'hang', to: 'end' },
    ],
  })
  const harness = createRunHarness({
    flow,
    executor,
    runId: 'a53-timeout',
    clock: new VirtualClock(0),
    engineOptions: { clock: { now: () => Date.now(), sleep: async () => {} } },
    journal: createMemoryJournal({ runId: 'a53-timeout', recordVersion: 2 }),
  })
  const result = await harness.run()
  assert.equal(result.status, 'failed')
  assert.equal(result.error.code, 'E_NODE_TIMEOUT')
  await waitFor(() => executor.disposeCalls.length >= 1, { label: '超时 dispose' })
  assert.ok(executor.disposeCalls.length >= 1, '超时节点必须 dispose')
  assert.equal(executor.calls[0].aborted, 1, '节点级 signal 必须 abort 恰一次')
  void Deferred
})
