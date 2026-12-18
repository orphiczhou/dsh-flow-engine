// URE P0 · T-U20c 单编排根·flow 面旁路封堵（U-30：在可解析调用方身份的宿主上闭合——sessionQuery 可用且
//   readSession 成功；Lead 裁定 2026-12-08）。
// 口径：单编排根是「活跃 dag 面 run」的性质，不是被调工具的面——调用方会话位于活跃 `dag` 面 run 的会话子树内时，
//   无论再起 `dag_run` 还是 `flow_run`（引擎面 `flow`）都拒 `E_DAG_NESTED_ROOT`，并在外层 dag run 的账本落
//   `dag_run/rejected{reason:'nested-root', requestedEngineFace:'flow'}`；被拒调用零副作用（不建 journal、不取锁、不登记 run）。
//   调用方位于活跃 flow 面 run 子树内 / 不在任何活跃 run 内 / 所在 run 已挂起或已收口 → 不拦（flow 面保持 M1 嵌套 run 语义）。
//   flow 面身份解析不了（含非法取值 E_USAGE；宿主无 sessionQuery / readSession 失败同理）→ 尽力而为：不报错、不拦截
//   （无身份来源 / 解析失败的宿主上 flow_run 旁路不可检出——Lead 裁定的尽力而为口径，不拦不误伤；dag 面非法仍 E_USAGE）。
// 用例 F1–F5（F6 = 既有 `ure-single-root.test.js` 全绿，含 Lead 授权改写的 [flow 面对照]）。
import assert from 'node:assert/strict'
import test from 'node:test'

import { FlowEngine, JOURNAL_EVENT, createMemoryJournal, validateFlowDefinition, verifyJournal } from '../index.js'
import { VirtualClock } from '../src/clock.js'
import { FakeSessionExecutor } from '../src/executors.js'
import { validateLedgerPathOrder } from '../src/journal.js'
import { ControlledExecutor, entriesOf, flowDef, sessionNode, waitFor } from './m1-helpers.mjs'
import { ENGINE_ACTOR, assertPayloadWithAudit } from './ure-audit-helpers.mjs'

const t = (name, fn) => test(name, { timeout: 60_000 }, fn)

const NESTED_RUN_ID = 'R-NESTED-FLOW'

// ---------------------------------------------------------------- 夹具（与 ure-single-root.test.js 同构）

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

/** 在跑会话执行器：报会话 id `<prefix>:<nodeId>#1`，挂起直到被释放。 */
function holdingExecutor(prefix = 'sess') {
  return new ControlledExecutor({
    behavior: async (args) => {
      await args.ctx.onSpawned(`${prefix}:${args.node.id}#1`)
      return { hold: true }
    },
  })
}

/** 生命周期执行器：s1 立刻成功；s2 挂起（供挂起态用例）。 */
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

function makeEngine(clock, executors, log) {
  return new FlowEngine({ executors, clock, ...(log !== undefined ? { log } : {}) })
}

function engineWith(clock, executor, extra = {}) {
  const quick = new FakeSessionExecutor()
  const engine = makeEngine(clock, { default: executor, session: executor, quick, ...extra.executors }, extra.log)
  return { engine, quick }
}

/** face = 'dag'（缺省）走 dag 面编译；'flow' 走 M1 编译。 */
function makeRun(engine, def, runId, face = 'dag') {
  const compiled = face === 'dag' ? validateFlowDefinition(def, { engineFace: 'dag' }) : validateFlowDefinition(def)
  return { engine, compiled, journal: createMemoryJournal({ runId, recordVersion: 2 }), runId, face }
}

const runOptions = (run, extra = {}) =>
  run.face === 'dag' ? { runId: run.runId, journal: run.journal, engineFace: 'dag', ...extra } : { runId: run.runId, journal: run.journal, ...extra }

/** 立刻收口的嵌套 flow 面 run 定义（quick 执行器）——被放行时证明「嵌套调用确实起来了」。 */
const nestedDef = () => linearDef('ure-tu20c-nested', 'quick')

/** 以调用方身份再起一个 flow 面 run；返回错误（被拒）或 null（放行并收口）。 */
async function attemptFlowNested(engine, caller, { def = nestedDef() } = {}) {
  const nested = makeRun(engine, def, NESTED_RUN_ID, 'flow')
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
  const run = makeRun(engine, def ?? linearDef(`ure-tu20c-${runId.toLowerCase()}`), runId, face)
  const running = engine.run(run.compiled, runOptions(run))
  await waitFor(() => entriesOf(run.journal.snapshot(), JOURNAL_EVENT.NODE_SPAWNED).length >= 1, { timeoutMs: 10_000, label: 'node/spawned ×1' })
  return { clock, executor: exec, engine, quick, run, running }
}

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

/** 被拒断言（flow 面）：错误码 + details + 零副作用（无 journal / 不登记 run / 无运行上下文残留）。 */
async function assertFlowRejected(engine, error, expected) {
  assert.ok(error instanceof Error, `嵌套 flow 面 run 必须被拒（got ${JSON.stringify(error)}）`)
  assert.equal(error.code, 'E_DAG_NESTED_ROOT')
  assert.deepEqual(error.details, expected, '错误 details 指向外层 run 与命中环节')
  assert.match(error.message, /单编排根/)
  // T-U20c 复核 F8：flow 面拒绝文案按被调面选词——前缀 flow_run、不得写「dag_run 被拒」
  // （文案尾部引用账本事件名 dag_run/rejected 是事实陈述，不属工具面误称，故只断言「dag_run 被拒」不出现）。
  assert.match(error.message, /^flow_run 被拒/, 'flow 面文案前缀 = flow_run 被拒')
  assert.ok(!error.message.includes('dag_run 被拒'), 'flow 面文案不得写「dag_run 被拒」')
  assert.equal(engine.runRegistry.has(NESTED_RUN_ID), false, '被拒调用不登记 run')
  assert.equal(engine.liveContexts.has(NESTED_RUN_ID), false, '被拒调用不建运行上下文')
}

const flowRejectionPayload = (callerSession, lineage, hit) => ({
  reason: 'nested-root',
  callerSession,
  callerLineage: lineage,
  hit,
  requestedEngineFace: 'flow',
  requestedRunId: NESTED_RUN_ID,
})

// ---------------------------------------------------------------- U-30 判据闭合：flow 面入口守卫

t('[F1·直系] 活跃 dag run 的节点会话内再起 flow 面 run → E_DAG_NESTED_ROOT；外层账本恰一条 dag_run/rejected{requestedEngineFace:flow}；零副作用；外层 run 不受影响', async () => {
  const live = await atHold('R-TU20C-1')
  const { engine, run, executor, quick, running } = live
  try {
    const { error, nested } = await attemptFlowNested(engine, { callerSessionId: 'sess:s1#1' })
    await assertFlowRejected(engine, error, {
      runId: 'R-TU20C-1',
      callerSession: 'sess:s1#1',
      callerLineage: ['sess:s1#1'],
      sessionId: 'sess:s1#1',
      nodeId: 's1',
      attempt: 1,
      requestedRunId: NESTED_RUN_ID,
    })
    assert.deepEqual(nested.journal.snapshot(), [], '被拒调用不建 journal（零账本）')
    assert.deepEqual(quick.callLog, [], '被拒调用不启动任何会话')
    assert.equal(engine.runRegistry.size, 1, '不新增 run 登记（只剩外层）')

    const rejected = entriesOf(run.journal.snapshot(), JOURNAL_EVENT.DAG_RUN_REJECTED)
    assert.equal(rejected.length, 1, '外层账本恰一条 dag_run/rejected')
    assert.equal(rejected[0].run, 'R-TU20C-1', '留痕属于外层 run')
    assertPayloadWithAudit(
      rejected[0].payload,
      flowRejectionPayload('sess:s1#1', ['sess:s1#1'], { sessionId: 'sess:s1#1', nodeId: 's1', attempt: 1 }),
      'dag_run/rejected（flow 面调用）',
    )
    assert.equal(rejected[0].payload.path, '/', '通用审计字段：外层 run 的 path')
    assert.deepEqual(rejected[0].payload.actor, { ...ENGINE_ACTOR }, '拒绝由引擎判定：actor = engine')

    executor.release('s1', { output: { ok: true } })
    const result = await within(running, 10_000, '外层 run 收口')
    assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
    assert.equal(engine.liveContexts.has('R-TU20C-1'), false, '收口后运行上下文索引清空')
    const records = run.journal.snapshot()
    assert.equal(entriesOf(records, JOURNAL_EVENT.DAG_RUN_REJECTED).length, 1)
    assert.equal(verifyJournal(records).ok, true, 'hash 链完好')
    assert.equal(validateLedgerPathOrder(records).ok, true, JSON.stringify(validateLedgerPathOrder(records).violations?.slice(0, 3)))
  } finally {
    releaseHolds(executor)
    await Promise.allSettled([running])
  }
})

t('[F2·孙会话] callerLineage 上溯：节点会话 → subagent → subagent → flow 面 run 必拒（命中离调用方最近的节点会话）', async () => {
  const live = await atHold('R-TU20C-2')
  const { engine, run, executor, running } = live
  try {
    const lineage = ['sess:grand#1', 'sess:child#1', 'sess:s1#1']
    const { error, nested } = await attemptFlowNested(engine, { callerSessionId: 'sess:grand#1', callerLineage: lineage })
    await assertFlowRejected(engine, error, {
      runId: 'R-TU20C-2',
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
      flowRejectionPayload('sess:grand#1', lineage, { sessionId: 'sess:s1#1', nodeId: 's1', attempt: 1 }),
      'dag_run/rejected（flow 面调用·孙会话）',
    )
  } finally {
    releaseHolds(executor)
    await Promise.allSettled([running])
  }
})

t('[F3·对照] 活跃 flow 面 run 的节点会话内再起 flow 面 run → 不拦（M1 嵌套 run 语义不变）；外层账本无 dag_run/rejected', async () => {
  const live = await atHold('R-TU20C-F', { executor: holdingExecutor('fs'), face: 'flow' })
  const { engine, run, executor, quick, running } = live
  try {
    const { error } = await attemptFlowNested(engine, { callerSessionId: 'fs:s1#1', callerLineage: ['fs:s1#1'] })
    assert.equal(error, null, 'flow 面外层 run：嵌套 flow run 正常收口（M1 行为）')
    assert.deepEqual(entriesOf(run.journal.snapshot(), JOURNAL_EVENT.DAG_RUN_REJECTED), [], '外层账本无留痕')
    assert.equal(quick.callLog.length, 1, '嵌套 run 实际执行了一次')
  } finally {
    releaseHolds(executor)
    await Promise.allSettled([running])
  }
})

t('[F4·对照] 无调用方身份（不传 callerSessionId / callerLineage）起 flow 面 run → 不拦、零留痕', async () => {
  const live = await atHold('R-TU20C-3')
  const { engine, run, executor, quick, running } = live
  try {
    const { error } = await attemptFlowNested(engine, {})
    assert.equal(error, null, '未提供调用方身份：内核不拦截（身份未知）')
    assert.deepEqual(entriesOf(run.journal.snapshot(), JOURNAL_EVENT.DAG_RUN_REJECTED), [], '零留痕')
    assert.equal(quick.callLog.length, 1)
  } finally {
    releaseHolds(executor)
    await Promise.allSettled([running])
  }
})

const pendingPort = () => ({
  available: () => true,
  request: async () => ({ kind: 'pending', ref: 'APR-PENDING' }),
  mint: () => {},
  verifyRef: ({ ref }) => ({ valid: ref === 'APR-PENDING', source: 'human', decision: 'approve' }),
})

t('[F5·对照] 调用方所在 dag run 已挂起 / 已收口 → 不拦（挂起态 / 已收口不构成嵌套，与 dag 面规则对齐）', async () => {
  // ① 已收口
  const clockDone = new VirtualClock(0, { autoAdvance: false })
  const { engine: engineDone, quick: quickDone } = engineWith(clockDone, new FakeSessionExecutor())
  const done = makeRun(engineDone, linearDef('ure-tu20c-r-done'), 'R-TU20C-DONE')
  const first = await engineDone.run(done.compiled, runOptions(done))
  assert.equal(first.status, 'succeeded', JSON.stringify(first.error))
  const doneSession = `fake-session:R-TU20C-DONE:s1:1`
  const after = await attemptFlowNested(engineDone, { callerSessionId: doneSession })
  assert.equal(after.error, null, 'run 已收口：同一会话再起 flow 面 run 放行')
  assert.deepEqual(entriesOf(done.journal.snapshot(), JOURNAL_EVENT.DAG_RUN_REJECTED), [])
  assert.equal(quickDone.callLog.length, 1, '放行的嵌套 run 实际执行了一次')

  // ② 挂起态（人工门停泊等待）：未活跃 → 放行，零留痕
  const clockSusp = new VirtualClock(0, { autoAdvance: false })
  const { engine: engineSusp, quick: quickSusp } = engineWith(clockSusp, new FakeSessionExecutor())
  const susp = makeRun(engineSusp, lifecycleDef('ure-tu20c-r-susp'), 'R-TU20C-SUSP')
  const suspended = await engineSusp.run(susp.compiled, runOptions(susp, { approvalPort: pendingPort() }))
  assert.equal(suspended.status, 'suspended', JSON.stringify(suspended.error))
  assert.equal(engineSusp.runRegistry.has('R-TU20C-SUSP'), false, '挂起 = 未活跃')
  const fromSusp = await attemptFlowNested(engineSusp, { callerSessionId: 'fake-session:R-TU20C-SUSP:s1:1' })
  assert.equal(fromSusp.error, null, '挂起态 run 的节点会话再起 flow 面 run：按「活跃 run」口径放行')
  assert.deepEqual(entriesOf(susp.journal.snapshot(), JOURNAL_EVENT.DAG_RUN_REJECTED), [])
  assert.equal(quickSusp.callLog.length, 1)
})

t('[身份非法] flow 面调用方身份取值非法 → 尽力而为：不报错、不拦截；dag 面同入参仍 E_USAGE（零副作用）', async () => {
  // T-U20c 复核 F3：显式注入 log 收集器——身份解析异常时守卫留一行观测日志，且 run 照常执行。
  const clock = new VirtualClock(0, { autoAdvance: false })
  const executor = holdingExecutor()
  const logs = []
  const { engine, quick } = engineWith(clock, executor, { log: (message) => logs.push(String(message)) })
  const run = makeRun(engine, linearDef('ure-tu20c-r-inv'), 'R-TU20C-4')
  const running = engine.run(run.compiled, runOptions(run))
  await waitFor(() => entriesOf(run.journal.snapshot(), JOURNAL_EVENT.NODE_SPAWNED).length >= 1, { timeoutMs: 10_000, label: 'node/spawned ×1' })
  try {
    const badCallers = [
      { callerSessionId: 42, callerLineage: 'not-an-array' },
      { callerSessionId: 42 },
      { callerSessionId: '', callerLineage: [''] },
    ]
    for (const caller of badCallers) {
      const { error } = await attemptFlowNested(engine, caller)
      assert.equal(error, null, `flow 面身份非法不报错不拦截：${JSON.stringify(caller)}`)
    }
    assert.equal(quick.callLog.length, badCallers.length, '每次调用都实际执行')
    assert.deepEqual(entriesOf(run.journal.snapshot(), JOURNAL_EVENT.DAG_RUN_REJECTED), [], '零留痕')
    // F3：每次解析失败恰一行观测日志（runId + 原因码），不打印血缘原文
    const guardLogs = logs.filter((line) => line.includes('单编排根守卫未生效'))
    assert.equal(guardLogs.length, badCallers.length, `身份解析失败留痕次数 = 调用次数（got ${guardLogs.length}）`)
    assert.ok(guardLogs.every((line) => line.includes('R-NESTED-FLOW')), '日志记 runId（被拒调用本应使用的 runId）')
    assert.ok(guardLogs.every((line) => !line.includes('callerLineage')), '不打印血缘原文')

    // dag 面分支不变：同入参非法仍 E_USAGE fail-closed（既有 [入参校验] 用例钉死，这里同引擎复核一次）
    const nestedDag = makeRun(engine, nestedDef(), NESTED_RUN_ID)
    const dagError = await engine.run(nestedDag.compiled, runOptions(nestedDag, { callerSessionId: 42 })).then(
      () => null,
      (err) => err,
    )
    assert.ok(dagError instanceof Error, 'dag 面非法身份必须被拒')
    assert.equal(dagError.code, 'E_USAGE')
    assert.deepEqual(nestedDag.journal.snapshot(), [], '零账本')
  } finally {
    releaseHolds(executor)
    await Promise.allSettled([running])
  }
})
