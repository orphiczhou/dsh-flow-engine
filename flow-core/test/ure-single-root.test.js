// URE P0 · K-14 · T-U20 单编排根（内核侧；U-30 负 + flow 面对照）。
// 口径（docs/16 U-R15a / UB-12；docs/18 §6「会话子树判定算法」「单编排根」；docs/19 §4.1 T-U20；docs/20 AI-16）：
//   - 会话子树判定只看引擎账本：run 的节点会话集合 = `node/spawned{sessionId}` 的进程内投影（运行期登记）
//     + 恢复/重启后由账本重建；调用方会话及其血缘上溯（含 subagent → subagent 的孙会话）任一环命中即属于该 run 的子树；
//   - 仅 `dag` 面的新起 run 被拦截（R13-E-07：flow 面保持 M1 行为）——命中 → 在**外层活跃 run** 的账本落
//     `dag_run/rejected{reason:'nested-root', callerSession}` 后拒 `E_DAG_NESTED_ROOT`；被拒调用零副作用（不建 journal）；
//   - 「活跃」= 已登记未收口的 run；已收口 / 挂起的 run 不构成嵌套；**外层 run 的引擎面不影响判定**（两面都登记节点会话）；
//   - 调用方身份（`callerSessionId` / `callerLineage`）由宿主解析后传入；未提供 = 身份未知，内核不拦截（工具面强制由插件侧承担）。
import assert from 'node:assert/strict'
import test from 'node:test'

import { FlowEngine, JOURNAL_EVENT, createMemoryJournal, validateFlowDefinition, verifyJournal } from '../index.js'
import { VirtualClock } from '../src/clock.js'
import { FakeSessionExecutor } from '../src/executors.js'
import { validateLedgerPathOrder } from '../src/journal.js'
import { MAX_SESSION_LINEAGE, RunRegistry, normalizeSessionLineage } from '../src/run-registry.js'
import { ControlledExecutor, entriesOf, flowDef, sessionNode, waitFor } from './m1-helpers.mjs'
// URE/T-U31：dag 面每条事件带通用审计字段——整份 payload 相等断言经该助手（剥离审计字段后比较业务键）。
import { ENGINE_ACTOR, assertPayloadWithAudit } from './ure-audit-helpers.mjs'

const t = (name, fn) => test(name, { timeout: 60_000 }, fn)

const NESTED_RUN_ID = 'R-NESTED'
const ctl = () => new AbortController()

// ---------------------------------------------------------------- 夹具

/** start → s1 → end（一个会话节点）。 */
function linearDef(id, executorName = 'default') {
  return flowDef({
    id,
    budgets: { maxNodes: 4 },
    nodes: [{ id: 'start', type: 'start' }, sessionNode('s1', { config: { executor: executorName } }), { id: 'end', type: 'end' }],
    edges: [
      { from: 'start', to: 's1' },
      { from: 's1', to: 'end' },
    ],
  })
}

/** start → s1 → g（人工门）→ s2 → end。 */
function lifecycleDef(id) {
  return flowDef({
    id,
    budgets: { maxNodes: 12 },
    nodes: [
      { id: 'start', type: 'start' },
      sessionNode('s1'),
      { id: 'g', type: 'human_gate', config: { prompt: '是否继续？', timeoutMs: 3_600_000 } },
      sessionNode('s2'),
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 's1' },
      { from: 's1', to: 'g' },
      { from: 'g', to: 's2' },
      { from: 's2', to: 'end' },
    ],
  })
}

/** 在跑会话执行器：报会话 id `<prefix>:<nodeId>#1`，挂起直到被取消或显式释放。 */
function holdingExecutor(prefix = 'sess') {
  return new ControlledExecutor({
    behavior: async (args) => {
      await args.ctx.onSpawned(`${prefix}:${args.node.id}#1`)
      return { hold: true }
    },
  })
}

/** 生命周期执行器：s1 立刻成功（会话 sess:s1#1）；s2 挂起（会话 sess:s2#1）。 */
function lifecycleExecutor() {
  return new ControlledExecutor({
    behavior: async (args) => {
      if (args.node.id === 's1') {
        await args.ctx.onSpawned('sess:s1#1')
        return { output: { step: 's1' } }
      }
      await args.ctx.onSpawned('sess:s2#1')
      return { hold: true }
    },
  })
}

function makeEngine(clock, executors) {
  return new FlowEngine({ executors, clock })
}

/** 缺省执行器名：`default` / `session` = 主执行器；`quick` = 立刻成功的假执行器（被放行的嵌套 run 用）。 */
function engineWith(clock, executor, extra = {}) {
  const quick = new FakeSessionExecutor()
  const engine = makeEngine(clock, { default: executor, session: executor, quick, ...extra.executors })
  return { engine, quick }
}

/** face = 'dag'（缺省）走 dag 面编译；'flow' 走 M1 编译（run 时不传 engineFace）。 */
function makeRun(engine, def, runId, face = 'dag') {
  const compiled = face === 'dag' ? validateFlowDefinition(def, { engineFace: 'dag' }) : validateFlowDefinition(def)
  return { engine, compiled, journal: createMemoryJournal({ runId, recordVersion: 2 }), runId, face }
}

const runOptions = (run, extra = {}) =>
  run.face === 'dag' ? { runId: run.runId, journal: run.journal, engineFace: 'dag', ...extra } : { runId: run.runId, journal: run.journal, ...extra }

/** 立刻收口的嵌套 run 定义（走 quick 执行器）——被放行时用于证明「嵌套调用确实起来了」。 */
const nestedDef = () => linearDef('ure-single-root-nested', 'quick')

/** 在给定引擎上以调用方身份再起一个 run；返回错误（被拒）或 null（放行并收口）。 */
async function attemptNested(engine, caller, { face = 'dag', def = nestedDef() } = {}) {
  const nested = makeRun(engine, def, NESTED_RUN_ID, face)
  const error = await engine.run(nested.compiled, runOptions(nested, caller)).then(
    (result) => (result.status === 'succeeded' ? null : new Error(`嵌套 run 未成功：${JSON.stringify(result.error)}`)),
    (err) => err,
  )
  return { error, nested }
}

/** 跑到 s1 会话在跑（已有 node/spawned）；返回现场。 */
async function atHold(runId, { executor, face = 'dag', def } = {}) {
  const clock = new VirtualClock(0, { autoAdvance: false })
  const exec = executor ?? holdingExecutor()
  const { engine, quick } = engineWith(clock, exec)
  const run = makeRun(engine, def ?? linearDef(`ure-single-root-${runId.toLowerCase()}`), runId, face)
  const running = engine.run(run.compiled, runOptions(run))
  await waitFor(() => entriesOf(run.journal.snapshot(), JOURNAL_EVENT.NODE_SPAWNED).length >= 1, { timeoutMs: 10_000, label: 'node/spawned ×1' })
  return { clock, executor: exec, engine, quick, run, running }
}

/** 等待收口，超时即红（变异下「守卫被去掉」表现为嵌套 run 悬挂——必须失败而不是挂死）。 */
function within(promise, ms, label) {
  let timer = null
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`${label}：${ms}ms 内未收口`)), ms)
  })
  return Promise.race([
    promise.finally(() => {
      if (timer !== null) clearTimeout(timer)
    }),
    timeout,
  ])
}

/** 收尾：释放仍挂起的受控执行，避免用例失败后遗留未决的 run。 */
function releaseHolds(executor) {
  for (const call of executor.calls) {
    if (call.mode === 'hold' && call.settledAt === null) {
      try {
        executor.release(call.nodeId, { output: { released: true } })
      } catch {
        // 已结束的调用：无需处理
      }
    }
  }
}

/** 被拒断言：错误码 + details，且嵌套调用零副作用（不建 journal、不登记 run）。 */
async function assertRejected(engine, error, expected) {
  assert.ok(error instanceof Error, `嵌套 dag run 必须被拒（got ${JSON.stringify(error)}）`)
  assert.equal(error.code, 'E_DAG_NESTED_ROOT')
  assert.deepEqual(error.details, expected, '错误 details 指向外层 run 与命中环节')
  assert.match(error.message, /单编排根/)
  assert.equal(engine.runRegistry.has(NESTED_RUN_ID), false, '被拒调用不登记 run')
  assert.equal(engine.liveContexts.has(NESTED_RUN_ID), false, '被拒调用不建运行上下文')
}

const rejectionPayload = (callerSession, lineage, hit) => ({
  reason: 'nested-root',
  callerSession,
  callerLineage: lineage,
  hit,
  requestedEngineFace: 'dag',
  requestedRunId: NESTED_RUN_ID,
})

// ---------------------------------------------------------------- 注册表 / 纯函数

t('[注册表] registerNodeSession / nodeSessionsOf：登记、同会话覆盖、非法入参不抛错；unregister 一并清除', () => {
  const registry = new RunRegistry()
  registry.register('R-1', ctl())
  assert.equal(registry.registerNodeSession('R-1', 'sess:a#1', { nodeId: 'a', attempt: 1 }), true)
  assert.equal(registry.registerNodeSession('R-1', 'sess:a#1', { nodeId: 'a', attempt: 2 }), true, '同一会话重复登记以最后一次为准')
  registry.registerNodeSession('R-1', 'sess:b#1', { nodeId: 'b', attempt: 1 })
  assert.deepEqual(registry.nodeSessionsOf('R-1'), ['sess:a#1', 'sess:b#1'], '登记顺序')
  assert.deepEqual(registry.nodeSessionsOf('R-2'), [], '未登记的 run → 空')
  assert.deepEqual(registry.subtreeHitInRun('R-1', ['sess:a#1']), { sessionId: 'sess:a#1', nodeId: 'a', attempt: 2 })
  assert.equal(registry.subtreeHitInRun('R-1', ['sess:zz#1']), null)
  assert.equal(registry.subtreeHitInRun('R-1', 'not-array'), null)

  assert.equal(registry.registerNodeSession('R-1', '', { nodeId: 'a', attempt: 1 }), false, '空会话 id 不登记')
  assert.equal(registry.registerNodeSession('R-1', 42, {}), false)
  assert.equal(registry.registerNodeSession('', 'sess:x#1', {}), false, '空 runId 不登记')
  assert.deepEqual(registry.nodeSessionsOf('R-1'), ['sess:a#1', 'sess:b#1'], '非法入参不改变登记')

  registry.register('R-2', ctl())
  registry.registerNodeSession('R-2', 'sess:c#1', { nodeId: 'c', attempt: 1 })
  // 有节点会话登记但 run 未活跃（从未 register / 已 unregister）：不构成「活跃 run 的会话子树」
  registry.registerNodeSession('R-GHOST', 'sess:ghost#1', { nodeId: 'g', attempt: 1 })
  assert.equal(registry.isSessionInActiveRunSubtree('sess:ghost#1', 'R-GHOST'), false, 'run 未活跃 → 恒 false')
  assert.equal(registry.findSubtreeHit(['sess:ghost#1']), null, '未活跃 run 不参与全局命中查找')
  assert.deepEqual(registry.subtreeHitInRun('R-GHOST', ['sess:ghost#1']), { sessionId: 'sess:ghost#1', nodeId: 'g', attempt: 1 }, '登记本身与活跃无关（只读投影）')
  registry.unregister('R-1')
  assert.deepEqual(registry.nodeSessionsOf('R-1'), [], 'unregister 一并清除该 run 的节点会话')
  assert.deepEqual(registry.nodeSessionsOf('R-2'), ['sess:c#1'], '不影响其他 run')
  assert.equal(registry.unregister('R-UNKNOWN'), null, '未登记的 runId：不抛错')
  registry.registerNodeSession('R-3', 'sess:d#1', { nodeId: 'd', attempt: 1 })
  registry.unregister('R-3')
  assert.deepEqual(registry.nodeSessionsOf('R-3'), [], '从未活跃过的 runId：注销同样清节点会话')
})

t('[注册表] isSessionInActiveRunSubtree：只认活跃 run；直接命中 / 祖先命中 / 未命中 / 未给血缘只判调用方自身', () => {
  const registry = new RunRegistry()
  registry.register('R-A', ctl())
  registry.registerNodeSession('R-A', 'sess:node#1', { nodeId: 'n', attempt: 1 })
  assert.equal(registry.isSessionInActiveRunSubtree('sess:node#1', 'R-A'), true, '调用方自身即节点会话')
  assert.equal(registry.isSessionInActiveRunSubtree('sess:child#1', 'R-A'), false, '未给血缘：只判调用方自身')
  assert.equal(registry.isSessionInActiveRunSubtree('sess:child#1', 'R-A', ['sess:child#1']), false)
  assert.equal(registry.isSessionInActiveRunSubtree('sess:child#1', 'R-A', ['sess:child#1', 'sess:node#1']), true, '父会话是节点会话')
  assert.equal(registry.isSessionInActiveRunSubtree('sess:grand#1', 'R-A', ['sess:grand#1', 'sess:child#1', 'sess:node#1', 'root']), true, '孙会话上溯命中')
  assert.equal(registry.isSessionInActiveRunSubtree('sess:grand#1', 'R-A', ['sess:grand#1', 'sess:child#1', 'other-root']), false, '血缘不经过节点会话')
  assert.equal(registry.isSessionInActiveRunSubtree('sess:node#1', 'R-B'), false, 'runId 未登记')

  registry.register('R-B', ctl())
  registry.registerNodeSession('R-B', 'sess:node#1', { nodeId: 'n', attempt: 1 })
  registry.unregister('R-A')
  assert.equal(registry.isSessionInActiveRunSubtree('sess:node#1', 'R-A'), false, 'run 不再活跃 → 恒 false')
  assert.equal(registry.isSessionInActiveRunSubtree('sess:node#1', 'R-B'), true)
})

t('[注册表] rebuildNodeSessions：从账本 node/spawned 重建、先清后建、同会话以最后一条为准、其它条目忽略、幂等', () => {
  const registry = new RunRegistry()
  registry.register('R-1', ctl())
  registry.registerNodeSession('R-1', 'sess:stale#1', { nodeId: 'stale', attempt: 1 })
  const entries = [
    { event: 'run/created', payload: { sessionId: 'sess:not-node#1' } },
    { event: 'node/settled', payload: { nodeId: 'a', attempt: 1 } },
    { event: 'node/spawned', payload: { nodeId: 'a', attempt: 1, sessionId: 'sess:a#1' } },
    { event: 'node/spawned', payload: { nodeId: 'a', attempt: 2, sessionId: 'sess:a#2' } },
    { event: 'node/spawned', payload: { nodeId: 'b', attempt: 1, sessionId: 'sess:b#1' } },
    { event: 'node/spawned', payload: { nodeId: 'b', attempt: 3, sessionId: 'sess:b#1' } },
    { event: 'node/spawned', payload: { nodeId: 'c', attempt: 1 } },
    { event: 'node/spawned', payload: { nodeId: 'd', attempt: 1, sessionId: '' } },
    { event: 'node/spawned', payload: 'not-an-object' },
    null,
  ]
  assert.equal(registry.rebuildNodeSessions('R-1', entries, 'node/spawned'), 4, '只认带非空 sessionId 的 node/spawned 条目')
  assert.deepEqual(registry.nodeSessionsOf('R-1'), ['sess:a#1', 'sess:a#2', 'sess:b#1'], '先清后建：运行期残留被清掉')
  assert.deepEqual(registry.subtreeHitInRun('R-1', ['sess:b#1']), { sessionId: 'sess:b#1', nodeId: 'b', attempt: 3 }, '同会话以账本最后一条为准')
  assert.equal(registry.rebuildNodeSessions('R-1', entries, 'node/spawned'), 4, '重复重建幂等')
  assert.deepEqual(registry.nodeSessionsOf('R-1'), ['sess:a#1', 'sess:a#2', 'sess:b#1'])
  assert.equal(registry.rebuildNodeSessions('R-1', null, 'node/spawned'), 0)
  assert.deepEqual(registry.nodeSessionsOf('R-1'), [], '非数组 entries：只清不建')
  assert.equal(registry.rebuildNodeSessions('R-1', entries, undefined), 0, '事件名缺失：只清不建')
})

t('[注册表] findSubtreeHit：全部活跃 run 中取离调用方最近的一环；同一环命中多个 run 取先登记者', () => {
  const registry = new RunRegistry()
  registry.register('R-A', ctl())
  registry.register('R-B', ctl())
  registry.registerNodeSession('R-A', 'sess:a#1', { nodeId: 'a', attempt: 1 })
  registry.registerNodeSession('R-B', 'sess:b#1', { nodeId: 'b', attempt: 2 })
  registry.registerNodeSession('R-B', 'sess:b#0', { nodeId: 'b0', attempt: 1 })
  assert.equal(registry.findSubtreeHit([]), null)
  assert.equal(registry.findSubtreeHit('not-array'), null)
  assert.equal(registry.findSubtreeHit(['sess:x#1']), null, '血缘不经过任何节点会话')
  assert.deepEqual(registry.findSubtreeHit(['sess:x#1', 'sess:b#1']), { runId: 'R-B', sessionId: 'sess:b#1', nodeId: 'b', attempt: 2 })
  assert.deepEqual(
    registry.findSubtreeHit(['sess:x#1', 'sess:b#1', 'sess:b#0']),
    { runId: 'R-B', sessionId: 'sess:b#1', nodeId: 'b', attempt: 2 },
    '同一 run 内取离调用方最近的一环',
  )
  assert.deepEqual(
    registry.findSubtreeHit(['sess:x#1', 'sess:a#1', 'sess:b#0']),
    { runId: 'R-A', sessionId: 'sess:a#1', nodeId: 'a', attempt: 1 },
    '较近一环优先于较远的（即便较远的属于先登记的 run）',
  )
  registry.unregister('R-A')
  assert.deepEqual(registry.findSubtreeHit(['sess:a#1']), null, '已注销的 run 不参与')
})

t('[纯函数] normalizeSessionLineage：缺省退化、去重、丢弃非法项、长度截断（MAX_SESSION_LINEAGE = 64）', () => {
  assert.equal(MAX_SESSION_LINEAGE, 64)
  assert.deepEqual(normalizeSessionLineage('sess:a#1'), ['sess:a#1'])
  assert.deepEqual(normalizeSessionLineage('sess:a#1', undefined), ['sess:a#1'])
  assert.deepEqual(normalizeSessionLineage('sess:a#1', []), ['sess:a#1'], '空数组 = 未给')
  assert.deepEqual(
    normalizeSessionLineage('sess:a#1', ['sess:a#1', 'sess:b#1', 'sess:a#1', 42, '', null, undefined, 'sess:c#1']),
    ['sess:a#1', 'sess:b#1', 'sess:c#1'],
  )
  assert.deepEqual(normalizeSessionLineage(undefined, ['sess:b#1']), ['sess:b#1'])
  assert.deepEqual(normalizeSessionLineage('', ''), [])
  assert.deepEqual(normalizeSessionLineage(null, null), [])
  assert.deepEqual(normalizeSessionLineage('x', 'not-array'), ['x'])
  const long = Array.from({ length: 80 }, (_, index) => `sess:${index}`)
  assert.equal(normalizeSessionLineage('sess:0', long).length, 64, '截断到上限')
})

// ---------------------------------------------------------------- U-30 负：dag 面入口守卫

t('[U-30 负·dag 面] 活跃 dag run 的节点会话内再起 dag run → E_DAG_NESTED_ROOT；留痕落外层账本 dag_run/rejected；嵌套调用零副作用；外层 run 不受影响', async () => {
  const live = await atHold('R-OUTER-1')
  const { engine, run, executor, quick, running } = live
  try {
    const nested = makeRun(engine, nestedDef(), NESTED_RUN_ID)
    const error = await engine.run(nested.compiled, runOptions(nested, { callerSessionId: 'sess:s1#1' })).then(
      () => null,
      (err) => err,
    )
    await assertRejected(engine, error, {
      runId: 'R-OUTER-1',
      callerSession: 'sess:s1#1',
      callerLineage: ['sess:s1#1'],
      sessionId: 'sess:s1#1',
      nodeId: 's1',
      attempt: 1,
      requestedRunId: NESTED_RUN_ID,
    })
    assert.deepEqual(nested.journal.snapshot(), [], '被拒调用不建 journal（零账本）')
    assert.deepEqual(quick.callLog, [], '被拒调用不启动任何会话')

    const rejected = entriesOf(run.journal.snapshot(), JOURNAL_EVENT.DAG_RUN_REJECTED)
    assert.equal(rejected.length, 1, '外层账本恰一条 dag_run/rejected')
    assert.equal(rejected[0].run, 'R-OUTER-1', '留痕属于外层 run')
    assertPayloadWithAudit(
      rejected[0].payload,
      rejectionPayload('sess:s1#1', ['sess:s1#1'], { sessionId: 'sess:s1#1', nodeId: 's1', attempt: 1 }),
      'dag_run/rejected',
    )
    assert.equal(rejected[0].payload.path, '/', '通用审计字段：外层 run 的 path')
    assert.equal(rejected[0].payload.planId, null)
    assert.equal(rejected[0].payload.attempt, 1)
    assert.deepEqual(rejected[0].payload.actor, { ...ENGINE_ACTOR }, '拒绝由引擎判定：actor = engine')

    executor.release('s1', { output: { ok: true } })
    const result = await within(running, 10_000, '外层 run 收口')
    assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
    assert.equal(engine.liveContexts.has('R-OUTER-1'), false, '收口后运行上下文索引清空')
    const records = run.journal.snapshot()
    assert.equal(entriesOf(records, JOURNAL_EVENT.DAG_RUN_REJECTED).length, 1)
    assert.equal(verifyJournal(records).ok, true, 'hash 链完好')
    assert.equal(validateLedgerPathOrder(records).ok, true, JSON.stringify(validateLedgerPathOrder(records).violations?.slice(0, 3)))
  } finally {
    releaseHolds(executor)
    await Promise.allSettled([running])
  }
})

t('[U-30 负·孙会话] callerLineage 上溯：节点会话 → subagent → subagent → dag_run 必拒（命中离调用方最近的节点会话）', async () => {
  const live = await atHold('R-OUTER-2')
  const { engine, run, executor, running } = live
  try {
    const lineage = ['sess:grand#1', 'sess:child#1', 'sess:s1#1']
    const { error, nested } = await attemptNested(engine, { callerSessionId: 'sess:grand#1', callerLineage: lineage })
    await assertRejected(engine, error, {
      runId: 'R-OUTER-2',
      callerSession: 'sess:grand#1',
      callerLineage: lineage,
      sessionId: 'sess:s1#1',
      nodeId: 's1',
      attempt: 1,
      requestedRunId: NESTED_RUN_ID,
    })
    assert.deepEqual(nested.journal.snapshot(), [])
    const rejected = entriesOf(run.journal.snapshot(), JOURNAL_EVENT.DAG_RUN_REJECTED)
    assert.equal(rejected.length, 1)
    assertPayloadWithAudit(
      rejected[0].payload,
      rejectionPayload('sess:grand#1', lineage, { sessionId: 'sess:s1#1', nodeId: 's1', attempt: 1 }),
      'dag_run/rejected（孙会话）',
    )
  } finally {
    releaseHolds(executor)
    await Promise.allSettled([running])
  }
})

t('[U-30 对照] 调用方会话不在任何活跃 run 的子树内 → 放行；挂起态 / 已收口的 run 不构成嵌套', async () => {
  // ① 活跃 run 存在，但调用方与它无关；未提供调用方身份（内核无从判定）同样放行——工具面强制提供身份由插件侧承担
  const live = await atHold('R-OUTER-3')
  const { executor, running } = live
  try {
    const anonymous = await attemptNested(live.engine, {})
    assert.equal(anonymous.error, null, '未提供调用方身份：内核不拦截（身份未知）')
    assert.deepEqual(entriesOf(live.run.journal.snapshot(), JOURNAL_EVENT.DAG_RUN_REJECTED), [], '未提供身份：零留痕')
    const { error } = await attemptNested(live.engine, { callerSessionId: 'sess:unrelated#1', callerLineage: ['sess:unrelated#1', 'root'] })
    assert.equal(error, null, '无关调用方：嵌套 run 正常收口')
    assert.deepEqual(entriesOf(live.run.journal.snapshot(), JOURNAL_EVENT.DAG_RUN_REJECTED), [], '外层账本无留痕')
    assert.equal(live.engine.runRegistry.has(NESTED_RUN_ID), false, '放行的嵌套 run 收口后已注销')
  } finally {
    releaseHolds(executor)
    await Promise.allSettled([running])
  }

  // ② 已收口的 run：其节点会话再起 dag run → 放行
  const clockDone = new VirtualClock(0, { autoAdvance: false })
  const { engine: engineDone, quick: quickDone } = engineWith(clockDone, new FakeSessionExecutor())
  const done = makeRun(engineDone, linearDef('ure-single-root-r-done'), 'R-DONE')
  const first = await engineDone.run(done.compiled, runOptions(done))
  assert.equal(first.status, 'succeeded', JSON.stringify(first.error))
  const doneSession = `fake-session:R-DONE:s1:1`
  assert.deepEqual(engineDone.runRegistry.nodeSessionsOf('R-DONE'), [], '收口后节点会话登记已清')
  const after = await attemptNested(engineDone, { callerSessionId: doneSession })
  assert.equal(after.error, null, 'run 已收口：同一会话再起 dag run 放行')
  assert.deepEqual(entriesOf(done.journal.snapshot(), JOURNAL_EVENT.DAG_RUN_REJECTED), [])
  assert.equal(quickDone.callLog.length, 1, '放行的嵌套 run 实际执行了一次')

  // ③ 挂起态 run（人工门停泊等待）：未活跃 → 放行，零留痕
  const clockSusp = new VirtualClock(0, { autoAdvance: false })
  const { engine: engineSusp, quick: quickSusp } = engineWith(clockSusp, new FakeSessionExecutor())
  const susp = makeRun(engineSusp, lifecycleDef('ure-single-root-r-susp'), 'R-SUSP')
  const suspended = await engineSusp.run(susp.compiled, runOptions(susp, { approvalPort: pendingPort() }))
  assert.equal(suspended.status, 'suspended', JSON.stringify(suspended.error))
  assert.equal(engineSusp.runRegistry.has('R-SUSP'), false, '挂起 = 未活跃')
  const fromSusp = await attemptNested(engineSusp, { callerSessionId: 'fake-session:R-SUSP:s1:1' })
  assert.equal(fromSusp.error, null, '挂起态 run 的节点会话再起 dag run：按「活跃 run」口径放行')
  assert.deepEqual(entriesOf(susp.journal.snapshot(), JOURNAL_EVENT.DAG_RUN_REJECTED), [])
  assert.equal(quickSusp.callLog.length, 1)
})

const pendingPort = () => ({
  available: () => true,
  request: async () => ({ kind: 'pending', ref: 'APR-PENDING' }),
  mint: () => {},
  verifyRef: ({ ref }) => ({ valid: ref === 'APR-PENDING', source: 'human', decision: 'approve' }),
})

t('[重启重建] 挂起前 spawn 的节点会话：新进程 resume 续跑期间仍构成活跃 run 的会话子树（账本 node/spawned 投影重建）', async () => {
  const runId = 'R-RESTART'
  const firstClock = new VirtualClock(0, { autoAdvance: false })
  const firstExecutor = lifecycleExecutor()
  const { engine: firstEngine } = engineWith(firstClock, firstExecutor)
  const def = lifecycleDef('ure-single-root-r-restart')
  const compiled = validateFlowDefinition(def, { engineFace: 'dag' })
  const journal = createMemoryJournal({ runId, recordVersion: 2 })
  const suspended = await firstEngine.run(compiled, { runId, journal, engineFace: 'dag', approvalPort: pendingPort() })
  assert.equal(suspended.status, 'suspended', JSON.stringify(suspended.error))
  assert.deepEqual(entriesOf(journal.snapshot(), JOURNAL_EVENT.NODE_SPAWNED).map((entry) => entry.payload.sessionId), ['sess:s1#1'], '挂起前账本已有 s1 的会话')

  // 新进程：另一个引擎实例 + 另一个执行器（原进程内的登记表不存在）。
  const secondClock = new VirtualClock(5_000, { autoAdvance: false })
  const secondExecutor = lifecycleExecutor()
  const { engine: secondEngine, quick } = engineWith(secondClock, secondExecutor)
  assert.deepEqual(secondEngine.runRegistry.nodeSessionsOf(runId), [], 'resume 之前：新进程对该 run 一无所知')
  const resumed = secondEngine.resume(compiled, runId, {
    journal,
    approvalPort: pendingPort(),
    gate: { gateId: suspended.gates[0].gateId, decision: 'approve', approvalRef: 'APR-PENDING' },
  })
  try {
    await waitFor(() => secondExecutor.call('s2') !== null, { timeoutMs: 10_000, label: '续跑进入 s2' })
    assert.ok(secondEngine.runRegistry.has(runId), 'resume 续跑期间 run 活跃')
    assert.deepEqual([...secondEngine.runRegistry.nodeSessionsOf(runId)].sort(), ['sess:s1#1', 'sess:s2#1'], '节点会话登记 = 账本重建（s1）+ 运行期登记（s2）')

    const { error, nested } = await attemptNested(secondEngine, { callerSessionId: 'sess:s1#1' })
    await assertRejected(secondEngine, error, {
      runId,
      callerSession: 'sess:s1#1',
      callerLineage: ['sess:s1#1'],
      sessionId: 'sess:s1#1',
      nodeId: 's1',
      attempt: 1,
      requestedRunId: NESTED_RUN_ID,
    })
    assert.deepEqual(nested.journal.snapshot(), [])
    assert.deepEqual(quick.callLog, [])
    const rejected = entriesOf(journal.snapshot(), JOURNAL_EVENT.DAG_RUN_REJECTED)
    assert.equal(rejected.length, 1)
    assertPayloadWithAudit(
      rejected[0].payload,
      rejectionPayload('sess:s1#1', ['sess:s1#1'], { sessionId: 'sess:s1#1', nodeId: 's1', attempt: 1 }),
      'dag_run/rejected（重启重建）',
    )
    assert.ok(rejected[0].seq > entriesOf(journal.snapshot(), JOURNAL_EVENT.RUN_RESUMED)[0].seq, '留痕在续跑的账本尾部')
  } finally {
    releaseHolds(secondExecutor)
    const result = await within(resumed, 10_000, '续跑收口')
    assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  }
  assert.deepEqual(secondEngine.runRegistry.nodeSessionsOf(runId), [], '收口后登记清空')
  assert.equal(secondEngine.liveContexts.has(runId), false, '续跑收口后运行上下文索引清空')
  const records = journal.snapshot()
  assert.equal(verifyJournal(records).ok, true)
  assert.equal(validateLedgerPathOrder(records).ok, true, JSON.stringify(validateLedgerPathOrder(records).violations?.slice(0, 3)))
})

t('[多活跃 run] 调用方命中 B → 拒且留痕只落 B（A 账本无）；与两者都无关的调用方 → 放行', async () => {
  const clock = new VirtualClock(0, { autoAdvance: false })
  const executorA = holdingExecutor('a')
  const executorB = holdingExecutor('b')
  const { engine, quick } = engineWith(clock, executorA, { executors: { teamB: executorB } })
  const runA = makeRun(engine, linearDef('ure-single-root-r-a'), 'R-OUTER-A')
  const runB = makeRun(engine, linearDef('ure-single-root-r-b', 'teamB'), 'R-OUTER-B')
  const runningA = engine.run(runA.compiled, runOptions(runA))
  const runningB = engine.run(runB.compiled, runOptions(runB))
  try {
    await waitFor(() => executorA.call('s1') !== null && executorB.call('s1') !== null, { timeoutMs: 10_000, label: 'A/B 均已 spawn' })
    const { error } = await attemptNested(engine, { callerSessionId: 'b:s1#1' })
    await assertRejected(engine, error, {
      runId: 'R-OUTER-B',
      callerSession: 'b:s1#1',
      callerLineage: ['b:s1#1'],
      sessionId: 'b:s1#1',
      nodeId: 's1',
      attempt: 1,
      requestedRunId: NESTED_RUN_ID,
    })
    assert.equal(entriesOf(runB.journal.snapshot(), JOURNAL_EVENT.DAG_RUN_REJECTED).length, 1, '留痕落 B')
    assert.deepEqual(entriesOf(runA.journal.snapshot(), JOURNAL_EVENT.DAG_RUN_REJECTED), [], 'A 账本无留痕')
    assert.equal(quick.callLog.length, 0)

    const unrelated = await attemptNested(engine, { callerSessionId: 'a:s9#9', callerLineage: ['a:s9#9', 'b:s9#9'] })
    assert.equal(unrelated.error, null, '血缘不经过任何节点会话：放行')
    assert.equal(quick.callLog.length, 1)
  } finally {
    releaseHolds(executorA)
    releaseHolds(executorB)
    await Promise.allSettled([runningA, runningB])
  }
})

t('[外层为 flow 面] 活跃 flow 面 run 的节点会话内再起 dag run → 同样被拒；留痕落 flow 面外层账本（M1 账本形状：无审计通用字段）', async () => {
  const live = await atHold('R-OUTER-FLOW', { executor: holdingExecutor('fs'), face: 'flow' })
  const { engine, run, executor, running } = live
  try {
    const { error } = await attemptNested(engine, { callerSessionId: 'fs:s1#1' })
    await assertRejected(engine, error, {
      runId: 'R-OUTER-FLOW',
      callerSession: 'fs:s1#1',
      callerLineage: ['fs:s1#1'],
      sessionId: 'fs:s1#1',
      nodeId: 's1',
      attempt: 1,
      requestedRunId: NESTED_RUN_ID,
    })
    const rejected = entriesOf(run.journal.snapshot(), JOURNAL_EVENT.DAG_RUN_REJECTED)
    assert.equal(rejected.length, 1)
    assert.deepEqual(
      rejected[0].payload,
      rejectionPayload('fs:s1#1', ['fs:s1#1'], { sessionId: 'fs:s1#1', nodeId: 's1', attempt: 1 }),
      'flow 面外层账本：留痕不带通用审计字段',
    )

    executor.release('s1', { output: { ok: true } })
    const result = await within(running, 10_000, 'flow 面外层 run 收口')
    assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
    assert.equal(verifyJournal(run.journal.snapshot()).ok, true)
  } finally {
    releaseHolds(executor)
    await Promise.allSettled([running])
  }
})

t('[flow 面对照·T-U20c] 活跃 dag 面 run 子树内再起 flow 面 run → 同样被拒（requestedEngineFace:flow 落账）；flow 面外层 / 无身份 / 身份非法 / 已收口 → 不拦', async () => {
  // ① 调用方在活跃 dag 面 run 的节点会话内，改起 flow 面 run → 拒（U-30 判据：flow_run / dag_run 一律）
  const live = await atHold('R-OUTER-4')
  const { engine, run, executor, quick, running } = live
  try {
    const { error, nested } = await attemptNested(engine, { callerSessionId: 'sess:s1#1', callerLineage: ['sess:s1#1'] }, { face: 'flow' })
    await assertRejected(engine, error, {
      runId: 'R-OUTER-4',
      callerSession: 'sess:s1#1',
      callerLineage: ['sess:s1#1'],
      sessionId: 'sess:s1#1',
      nodeId: 's1',
      attempt: 1,
      requestedRunId: NESTED_RUN_ID,
    })
    assert.deepEqual(nested.journal.snapshot(), [], '被拒调用不建 journal（零账本）')
    assert.deepEqual(quick.callLog, [], '被拒调用不启动任何会话')
    const rejected = entriesOf(run.journal.snapshot(), JOURNAL_EVENT.DAG_RUN_REJECTED)
    assert.equal(rejected.length, 1, '外层账本恰一条 dag_run/rejected')
    assertPayloadWithAudit(
      rejected[0].payload,
      { ...rejectionPayload('sess:s1#1', ['sess:s1#1'], { sessionId: 'sess:s1#1', nodeId: 's1', attempt: 1 }), requestedEngineFace: 'flow' },
      'dag_run/rejected（flow 面调用）',
    )

    // ② flow 面身份取值非法：尽力而为——不报错、不拦截（dag 面分支不变，非法仍 E_USAGE）
    const bad = await attemptNested(engine, { callerSessionId: 42, callerLineage: 'not-an-array' }, { face: 'flow' })
    assert.equal(bad.error, null, 'flow 面身份非法：不报错不拦截')
    assert.equal(quick.callLog.length, 1, '嵌套 run 实际执行了一次')
    assert.equal(entriesOf(run.journal.snapshot(), JOURNAL_EVENT.DAG_RUN_REJECTED).length, 1, '非法身份零新留痕')

    // ③ 无调用方身份（不传 callerSessionId / callerLineage）：不拦、零留痕
    const anon = await attemptNested(engine, {}, { face: 'flow' })
    assert.equal(anon.error, null, '无身份：内核不拦截')
    assert.equal(entriesOf(run.journal.snapshot(), JOURNAL_EVENT.DAG_RUN_REJECTED).length, 1, '无身份零新留痕')
  } finally {
    releaseHolds(executor)
    await Promise.allSettled([running])
  }

  // ④ 外层为活跃 flow 面 run：其节点会话内再起 flow 面 run → 不拦（M1 嵌套 run 语义不变）
  const flowLive = await atHold('R-OUTER-FLOW-2', { executor: holdingExecutor('fs2'), face: 'flow' })
  try {
    const { error } = await attemptNested(flowLive.engine, { callerSessionId: 'fs2:s1#1', callerLineage: ['fs2:s1#1'] }, { face: 'flow' })
    assert.equal(error, null, 'flow 面外层 run 的节点会话内起 flow 面 run：不拦（M1 嵌套）')
    assert.deepEqual(entriesOf(flowLive.run.journal.snapshot(), JOURNAL_EVENT.DAG_RUN_REJECTED), [], '外层账本无留痕')
    assert.equal(flowLive.quick.callLog.length, 1)
  } finally {
    releaseHolds(flowLive.executor)
    await Promise.allSettled([flowLive.running])
  }

  // ⑤ 外层 dag 面 run 已收口：其节点会话再起 flow 面 run → 不拦（挂起 / 已收口不构成嵌套）
  const clockDone = new VirtualClock(0, { autoAdvance: false })
  const { engine: engineDone, quick: quickDone } = engineWith(clockDone, new FakeSessionExecutor())
  const done = makeRun(engineDone, linearDef('ure-single-root-r-done-flow'), 'R-DONE-FLOW')
  const first = await engineDone.run(done.compiled, runOptions(done))
  assert.equal(first.status, 'succeeded', JSON.stringify(first.error))
  const after = await attemptNested(engineDone, { callerSessionId: `fake-session:R-DONE-FLOW:s1:1` }, { face: 'flow' })
  assert.equal(after.error, null, '外层已收口：flow 面 run 放行')
  assert.deepEqual(entriesOf(done.journal.snapshot(), JOURNAL_EVENT.DAG_RUN_REJECTED), [])
  assert.equal(quickDone.callLog.length, 1, '放行的嵌套 run 实际执行了一次')
})

t('[入参校验] callerSessionId / callerLineage 非法 → E_USAGE，零副作用；恰好上限长度合法', async () => {
  const clock = new VirtualClock(0, { autoAdvance: false })
  const { engine, quick } = engineWith(clock, new FakeSessionExecutor())
  const badCallers = [
    { callerSessionId: '' },
    { callerSessionId: 42 },
    { callerSessionId: null },
    { callerLineage: 'sess:a#1' },
    { callerLineage: [] },
    { callerLineage: null },
    { callerLineage: ['sess:a#1', 42] },
    { callerLineage: ['sess:a#1', ''] },
    { callerSessionId: 'sess:a#1', callerLineage: ['sess:b#1'] },
    { callerLineage: Array.from({ length: MAX_SESSION_LINEAGE + 1 }, (_, index) => `sess:${index}`) },
  ]
  for (const caller of badCallers) {
    const nested = makeRun(engine, nestedDef(), NESTED_RUN_ID)
    const error = await engine.run(nested.compiled, runOptions(nested, caller)).then(
      () => null,
      (err) => err,
    )
    assert.ok(error instanceof Error, `非法入参必须被拒：${JSON.stringify(caller)}`)
    assert.equal(error.code, 'E_USAGE', `非法入参 → E_USAGE（got ${error.code}）：${JSON.stringify(caller)}`)
    assert.deepEqual(nested.journal.snapshot(), [], '零账本')
    assert.equal(engine.runRegistry.size, 0, '零 run 登记')
  }
  assert.deepEqual(quick.callLog, [], '零会话启动')
  assert.throws(() => engine.recordNestedRootRejection(null), (err) => err?.code === 'E_USAGE', 'recordNestedRootRejection：非对象请求 → E_USAGE')

  // 恰好上限长度：合法（1..64 个非空字符串）
  const atLimit = Array.from({ length: MAX_SESSION_LINEAGE }, (_, index) => `sess:${index}`)
  const nested = makeRun(engine, nestedDef(), NESTED_RUN_ID)
  const result = await engine.run(nested.compiled, runOptions(nested, { callerSessionId: atLimit[0], callerLineage: atLimit }))
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(quick.callLog.length, 1)
})

t('[统一入口] recordNestedRootRejection：未命中 → null 零账本；命中 → 落账并返回命中信息（不抛错）', async () => {
  const live = await atHold('R-OUTER-5')
  const { engine, run, executor, running } = live
  try {
    assert.equal(engine.recordNestedRootRejection({ callerSessionId: 'sess:zz#1' }), null, '未命中 → null')
    assert.deepEqual(entriesOf(run.journal.snapshot(), JOURNAL_EVENT.DAG_RUN_REJECTED), [], '未命中零账本')
    assert.equal(engine.recordNestedRootRejection({}), null, '未提供调用方身份 → null')
    const hit = engine.recordNestedRootRejection({ callerSessionId: 'sess:s1#1', requestedEngineFace: 'flow', requestedRunId: 'R-PLUGIN-ATTEMPT' })
    assert.deepEqual(hit, { runId: 'R-OUTER-5', sessionId: 'sess:s1#1', nodeId: 's1', attempt: 1 })
    const rejected = entriesOf(run.journal.snapshot(), JOURNAL_EVENT.DAG_RUN_REJECTED)
    assert.equal(rejected.length, 1)
    assert.equal(rejected[0].payload.requestedEngineFace, 'flow', '插件工具面可登记被拒的是 flow 面调用')
    assert.equal(rejected[0].payload.requestedRunId, 'R-PLUGIN-ATTEMPT')

    executor.release('s1', { output: { ok: true } })
    const result = await within(running, 10_000, '外层 run 收口')
    assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
    assert.equal(verifyJournal(run.journal.snapshot()).ok, true)
  } finally {
    releaseHolds(executor)
    await Promise.allSettled([running])
  }
})

t('[同一 runId 再起] 上一次活跃期的节点会话不构成新活跃 run 的会话子树', async () => {
  const clock = new VirtualClock(0, { autoAdvance: false })
  const oldExecutor = holdingExecutor('old')
  const newExecutor = holdingExecutor('new')
  const runId = 'R-AGAIN'
  // ① 第一次活跃期：old 执行器
  const { engine, quick } = engineWith(clock, oldExecutor, { executors: { teamNew: newExecutor } })
  const first = makeRun(engine, linearDef('ure-single-root-r-again'), runId)
  const runningFirst = engine.run(first.compiled, runOptions(first))
  await waitFor(() => oldExecutor.call('s1') !== null, { timeoutMs: 10_000, label: '第一次活跃期 spawn' })
  assert.deepEqual(engine.runRegistry.nodeSessionsOf(runId), ['old:s1#1'])
  oldExecutor.release('s1', { output: { round: 1 } })
  const firstResult = await within(runningFirst, 10_000, '第一次活跃期收口')
  assert.equal(firstResult.status, 'succeeded', JSON.stringify(firstResult.error))
  assert.deepEqual(engine.runRegistry.nodeSessionsOf(runId), [], '收口后登记清空')

  // ② 同一 runId 再起（新账本、新执行器）：旧会话不得被算进来
  const second = makeRun(engine, linearDef('ure-single-root-r-again', 'teamNew'), runId)
  const runningSecond = engine.run(second.compiled, runOptions(second))
  try {
    await waitFor(() => newExecutor.call('s1') !== null, { timeoutMs: 10_000, label: '第二次活跃期 spawn' })
    assert.deepEqual(engine.runRegistry.nodeSessionsOf(runId), ['new:s1#1'])
    const stale = await attemptNested(engine, { callerSessionId: 'old:s1#1' })
    assert.equal(stale.error, null, '上一次活跃期的会话：放行')
    assert.deepEqual(entriesOf(second.journal.snapshot(), JOURNAL_EVENT.DAG_RUN_REJECTED), [])
    const current = await attemptNested(engine, { callerSessionId: 'new:s1#1' })
    await assertRejected(engine, current.error, {
      runId,
      callerSession: 'new:s1#1',
      callerLineage: ['new:s1#1'],
      sessionId: 'new:s1#1',
      nodeId: 's1',
      attempt: 1,
      requestedRunId: NESTED_RUN_ID,
    })
    assert.equal(entriesOf(second.journal.snapshot(), JOURNAL_EVENT.DAG_RUN_REJECTED).length, 1)
    assert.equal(quick.callLog.length, 1, '只有被放行的那次嵌套调用真正执行')
  } finally {
    releaseHolds(newExecutor)
    await Promise.allSettled([runningSecond])
  }
})
