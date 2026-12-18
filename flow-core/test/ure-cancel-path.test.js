// URE P0 · K-13 · T-U30 path 级取消 `cancelRun(runId, { path })`（内核侧；U-48 正 / 取消后重入负例）。
// 口径（docs/16 U-R05 / docs/18 §6「path 级取消」「取消结算顺序」/ docs/19 §4.1 T-U30）：
//   - 目标路径做**段边界前缀匹配**（`/a` 不命中 `/ab`）：覆盖 run 根路径（缺省 `/`）→ 根级取消（T-U03 链路）；
//     子路径 → 取**账本派生**的开着的子路径（`plan/opened` 减 `plan/closed`）中落在该子树内者；
//   - **P0 现实**：子计划接线归 P1（T-U07）→ dag 根 run 的 path 恒为 `/`、账本无 `plan/opened` →
//     非根路径下无活跃对象 → `not-active`、零账本、run 不受影响；若存在开着的非根子路径而子树取消尚未接线 → 显式拒绝
//     （不静默降级为根级取消）。「兄弟路径继续 / 子树 path/ended」须随 P1 T-U07 落地复验（本文件只锁地基）。
//   - 取消结算顺序（docs/18 §6）：`cancel/requested` → `cancel/propagated` →（等待中的门禁结算 `cancelled`）→ `path/ended` → `run/ended`；
//     **取消不受等待表保护**（中断注入被 `waiting-protected` 拒绝时，取消仍级联）；
//   - 取消是终态：取消后重入（resume / 注入 / 再次取消）被拒；迟到的裁决 → `gate/stray{late-after-cancel}`。
// 回执形状自本任务起统一为 `{ runId, path, mode, requested, status, reason }`（T-U03 用例期望同步为超集）。
// engineFace 隔离（docs/19 §4）：入口两面同一；新语义（cancel/* 留痕、run/ended 取消字段）只对 `dag` 面生效。
import assert from 'node:assert/strict'
import test from 'node:test'

import { FlowEngine, JOURNAL_EVENT, createMemoryJournal, validateFlowDefinition, verifyJournal } from '../index.js'
import { VirtualClock } from '../src/clock.js'
import { validateLedgerPathOrder } from '../src/journal.js'
import { AUDIT_EVENTS } from '../src/engine.js'
import { auditCommonFields } from '../src/audit-fields.js'
import {
  CANCEL_RUN_DEFAULT_REASON,
  CANCEL_RUN_MODES,
  CANCEL_RUN_OPTION_KEYS,
  CANCEL_RUN_STATUSES,
  isAllowedAfterCancelAnchor,
  normalizeCancelPath,
  normalizeCancelRunArgs,
  resolveCancelTarget,
  selectPathsInSubtree,
} from '../src/cancel.js'
import { ControlledExecutor, entriesOf, flowDef, runEndedPayload, sessionNode, waitFor } from './m1-helpers.mjs'
// URE/T-U31：dag 面每条事件带通用审计字段——整份 payload 相等断言经该助手（剥离审计字段后比较业务键）。
import { assertPayloadWithAudit } from './ure-audit-helpers.mjs'

const t = (name, fn) => test(name, { timeout: 60_000 }, fn)

const byEvent = (records, event) => entriesOf(records, event)
const eventsOf = (records) => records.map((entry) => entry.event)
/** M1 既有的取消收口记录（dag 面锚点之后同样允许出现）。 */
const M1_CANCEL_RECORD_EVENTS = new Set(['node/settled', 'node/skipped', 'run/ended', 'budget/exceeded', 'gate/cancelled'])
const NOT_ACTIVE_ROOT = (runId) => ({ runId, path: '/', mode: 'run', requested: false, status: 'not-active', reason: null })
const NOT_ACTIVE_PATH = (runId, path) => ({ runId, path, mode: 'path', requested: false, status: 'not-active', reason: null })

// ---------------------------------------------------------------- 夹具

/** start → s1 → end（一个在跑子会话）。 */
function linearDef(id, nodeId = 's1') {
  return flowDef({
    id,
    budgets: { maxNodes: 4 },
    nodes: [{ id: 'start', type: 'start' }, sessionNode(nodeId), { id: 'end', type: 'end' }],
    edges: [
      { from: 'start', to: nodeId },
      { from: nodeId, to: 'end' },
    ],
  })
}

/** start → g（人工门）∥ s1（在跑会话）→ merge(join) → end——**双重等待**：等待人工门 + 在跑子会话并存。 */
function gateAndSessionDef(id) {
  return flowDef({
    id,
    budgets: { maxNodes: 8 },
    nodes: [
      { id: 'start', type: 'start' },
      { id: 'g', type: 'human_gate', config: { prompt: '是否继续？', timeoutMs: 3_600_000 } },
      sessionNode('s1'),
      { id: 'merge', type: 'join' },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'g' },
      { from: 'start', to: 's1' },
      { from: 'g', to: 'merge' },
      { from: 's1', to: 'merge' },
      { from: 'merge', to: 'end' },
    ],
  })
}

function makeEngine(clock, executor, extra = {}) {
  return new FlowEngine({ executors: { default: executor, session: executor }, clock, ...extra })
}

/** face = 'dag'（缺省）走 dag 面编译；'flow' 走 M1 编译（run 时不传 engineFace）。 */
function makeRun(engine, def, runId, face = 'dag') {
  const compiled = face === 'dag' ? validateFlowDefinition(def, { engineFace: 'dag' }) : validateFlowDefinition(def)
  return { engine, compiled, journal: createMemoryJournal({ runId, recordVersion: 2 }), runId, face }
}

const runOptions = (run, extra = {}) =>
  run.face === 'dag' ? { runId: run.runId, journal: run.journal, engineFace: 'dag', ...extra } : { runId: run.runId, journal: run.journal, ...extra }

/** 在跑会话执行器：先报会话 id，再挂起直到被取消（abort）或显式释放。 */
function holdingExecutor() {
  return new ControlledExecutor({
    behavior: async (args) => {
      await args.ctx.onSpawned(`sess:${args.node.id}#1`)
      return { hold: true }
    },
  })
}

const pendingPort = () => ({
  available: () => true,
  request: async () => ({ kind: 'pending', ref: 'APR-PENDING' }),
  mint: () => {},
  verifyRef: ({ ref }) => ({ valid: ref === 'APR-PENDING', source: 'human', decision: 'approve' }),
})

/**
 * 同调用内等待的审批端口：request() 的 promise 永不落定（宿主审批挂起中）。
 * 与 pendingPort（端口立即返回 pending → 门禁停泊等待 resume）是两条不同的等待路径。
 */
const hangApprovalPort = () => ({
  available: () => true,
  request: () => new Promise(() => {}),
  mint: () => {},
  verifyRef: () => ({ valid: false, reason: 'unsupported' }),
})

/** 等待收口，超时即红（变异下「级联被去掉」表现为子会话悬挂——必须失败而不是挂死）。 */
function within(promise, ms, label) {
  let timer = null
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`${label}：${ms}ms 内未收口（疑似取消级联未生效 / 子会话悬挂）`)), ms)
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

async function waitSpawned(run, count) {
  await waitFor(() => byEvent(run.journal.snapshot(), JOURNAL_EVENT.NODE_SPAWNED).length >= count, { timeoutMs: 10_000, label: `node/spawned ×${count}` })
}

/** 跑到「人工门等待 + 在跑会话」并存（未取消）；由用例决定此刻注入 / 取消。 */
async function atDoubleWait(runId, port = pendingPort()) {
  const clock = new VirtualClock(0, { autoAdvance: false })
  const executor = holdingExecutor()
  const engine = makeEngine(clock, executor, { interruptPort: 'test' })
  const run = makeRun(engine, gateAndSessionDef(`ure-cancel-path-${runId.toLowerCase()}`), runId)
  const running = engine.run(run.compiled, runOptions(run, { approvalPort: port }))
  await waitFor(
    () => byEvent(run.journal.snapshot(), JOURNAL_EVENT.GATE_OPENED).length === 1 && byEvent(run.journal.snapshot(), JOURNAL_EVENT.NODE_SPAWNED).length === 1,
    { timeoutMs: 10_000, label: '人工门等待 + 在跑会话 并存' },
  )
  return { clock, executor, engine, run, running }
}

/** 在双重等待现场以 path 级取消收口；返回取消后的现场。 */
async function cancelledAtDoubleWait(runId, reason) {
  const live = await atDoubleWait(runId)
  const receipt = live.engine.cancelRun(runId, { path: '/', reason })
  const result = await within(live.running, 10_000, `${runId} 收口`)
  return { ...live, receipt, result, records: live.run.journal.snapshot() }
}

// ---------------------------------------------------------------- U-48 正：根路径

t('[U-48 正·根路径] cancelRun(runId, { path: "/" }) ≡ 根级取消：回执带 path / mode，取消链同 T-U03（requested → propagated → ack → path/ended → run/ended）', async () => {
  const clock = new VirtualClock(0, { autoAdvance: false })
  const executor = holdingExecutor()
  const engine = makeEngine(clock, executor)
  const run = makeRun(engine, linearDef('ure-cancel-path-root'), 'R-U30-ROOT')
  const running = engine.run(run.compiled, runOptions(run))
  try {
    await waitSpawned(run, 1)
    assert.deepEqual(engine._openSubPaths(engine.artifactLeads.get('R-U30-ROOT')), [], 'P0：账本无 plan/opened → 开着的子路径为空')

    const receipt = engine.cancelRun('R-U30-ROOT', { path: '/', reason: 'cancel by path' })
    assert.deepEqual(receipt, { runId: 'R-U30-ROOT', path: '/', mode: 'run', requested: true, status: 'requested', reason: 'cancel by path' }, '目标覆盖 run 根路径 → mode=run')
    const result = await within(running, 10_000, '根路径取消收口')
    assert.equal(result.status, 'cancelled', JSON.stringify(result.error))

    const records = run.journal.snapshot()
    const anchors = byEvent(records, JOURNAL_EVENT.CANCEL_REQUESTED)
    assert.equal(anchors.length, 1, 'cancel/requested 恰一条锚点')
    const cancelId = anchors[0].payload.cancelId
    assert.equal(anchors[0].payload.mode, 'run')
    assert.equal(anchors[0].payload.targetPath, '/')
    assert.equal(anchors[0].payload.reason, 'cancel by path')

    const propagated = byEvent(records, JOURNAL_EVENT.CANCEL_PROPAGATED)
    assert.equal(propagated.length, 1)
    assertPayloadWithAudit(propagated[0].payload, { cancelId, mode: 'run', targetPath: '/', targetSessionIds: ['sess:s1#1'], reason: 'cancel by path' }, 'cancel/propagated')
    const acks = byEvent(records, JOURNAL_EVENT.CANCEL_ACK)
    assert.equal(acks.length, 1)
    assert.deepEqual(acks[0].payload.targetSessionIds, ['sess:s1#1'], 'ack 指向该节点自己的会话')

    const order = eventsOf(records)
    const first = (event) => order.indexOf(event)
    const last = (event) => order.lastIndexOf(event)
    assert.ok(first(JOURNAL_EVENT.CANCEL_REQUESTED) < first(JOURNAL_EVENT.CANCEL_PROPAGATED), 'propagated 在锚点之后')
    assert.ok(last(JOURNAL_EVENT.CANCEL_PROPAGATED) < first(JOURNAL_EVENT.CANCEL_ACK), 'ack 在传播之后')
    assert.ok(last(JOURNAL_EVENT.CANCEL_ACK) < first(JOURNAL_EVENT.PATH_ENDED), 'path/ended 在 ack 之后')
    assert.ok(last(JOURNAL_EVENT.PATH_ENDED) < last(JOURNAL_EVENT.RUN_ENDED), 'run/ended 最后')

    const pathEnded = byEvent(records, JOURNAL_EVENT.PATH_ENDED)
    assert.equal(pathEnded.length, 1)
    assert.equal(pathEnded[0].payload.path, '/')
    assert.equal(pathEnded[0].payload.status, 'cancelled')
    const ended = runEndedPayload(records)
    assert.equal(ended.status, 'cancelled')
    assert.equal(ended.reason, 'cancel by path')
    assert.equal(ended.cancelledBy, cancelId, 'cancelledBy 指向取消锚点')
    assert.equal(executor.call('s1').aborted, 1, 's1 恰一次 abort')
    assert.deepEqual(executor.disposeCalls.map((item) => `${item.nodeId}#${item.attempt}`), ['s1#1'], 'dispose 恰一次')

    const after = records.filter((entry) => entry.seq > anchors[0].seq)
    assert.deepEqual(
      after.filter((entry) => !isAllowedAfterCancelAnchor(entry.event) && !M1_CANCEL_RECORD_EVENTS.has(entry.event)).map((entry) => `${entry.event}@${entry.seq}`),
      [],
      '锚点之后无非白名单事件',
    )
    assert.equal(verifyJournal(records).ok, true)
    assert.equal(validateLedgerPathOrder(records).ok, true, JSON.stringify(validateLedgerPathOrder(records).violations?.slice(0, 3)))
    assert.deepEqual(auditCommonFields(records, { events: AUDIT_EVENTS }), { ok: true, violations: [] }, '通用审计字段齐全')
  } finally {
    releaseHolds(executor)
    await Promise.allSettled([running])
  }
})

// ---------------------------------------------------------------- 取消结算顺序（双重等待）

t('[取消结算顺序] 人工门等待 ∥ 在跑会话并存：中断注入被 waiting-protected 拒绝，但取消不受等待表保护——requested → propagated → gate/cancelled → path/ended → run/ended', async () => {
  const { executor, engine, run, running } = await atDoubleWait('R-U30-ORDER')
  try {
    // 对照（取消之前、同一现场）：等待态下的中断注入被拒（docs/18 §6「等待态」）——门禁在自己的 path 上等待。
    const lenBeforeInject = run.journal.snapshot().length
    const injected = await engine.injectInterrupt('R-U30-ORDER', '/', { source: 'relay-sweep', journal: run.journal })
    assert.equal(injected.reason, 'waiting-protected', '等待态：中断注入受等待表保护')
    const rejected = byEvent(run.journal.snapshot(), 'interrupt/rejected')
    assert.equal(rejected.length, 1, '注入被拒留痕恰一条')
    assert.equal(rejected[0].payload.reason, 'waiting-protected')
    assert.equal(run.journal.snapshot().length, lenBeforeInject + 1, '注入只留痕、不推进 run')
    assert.equal(executor.call('s1').aborted, 0, '被拒的注入不 abort 在跑会话')

    // 取消不受等待表保护：同一现场，取消照常级联。
    const receipt = engine.cancelRun('R-U30-ORDER', { path: '/', reason: 'path cancel' })
    assert.equal(receipt.requested, true)
    assert.equal(receipt.mode, 'run')
    const result = await within(running, 10_000, 'R-U30-ORDER 收口')
    assert.equal(result.status, 'cancelled', JSON.stringify(result.error))

    const records = run.journal.snapshot()
    const order = eventsOf(records)
    const first = (event) => order.indexOf(event)
    const last = (event) => order.lastIndexOf(event)
    assert.equal(byEvent(records, JOURNAL_EVENT.CANCEL_REQUESTED).length, 1, '锚点恰一条')
    assert.ok(first(JOURNAL_EVENT.CANCEL_REQUESTED) < first(JOURNAL_EVENT.CANCEL_PROPAGATED), '① 先传播（propagated 在锚点之后）')
    const propagated = byEvent(records, JOURNAL_EVENT.CANCEL_PROPAGATED)
    assert.equal(propagated.length, 1)
    assert.deepEqual([...propagated[0].payload.targetSessionIds].sort(), ['sess:s1#1'], '传播目标 = 在跑子会话（人工门不是会话）')

    const gateCancelled = byEvent(records, JOURNAL_EVENT.GATE_CANCELLED)
    assert.equal(gateCancelled.length, 1, '等待中的门禁结算为 cancelled（恰一条）')
    // 停泊等待（端口已返回 pending）的门禁不经 `_runGateAttempt` 的取消分支，由 run 收尾兜底结算：
    // reason = `run-failed:<run 终态错误码>`（M1 收尾形状）；同调用内等待的对照见下一例。
    assert.equal(gateCancelled[0].payload.reason, 'run-failed:E_RUN_CANCELLED', '停泊等待的门禁由收尾兜底结算（reason 为 run 失败码）')
    const opened = byEvent(records, JOURNAL_EVENT.GATE_OPENED)[0]
    assert.equal(gateCancelled[0].payload.gateId, opened.payload.gateId, '结算的是那个等待中的门禁')
    assert.ok(last(JOURNAL_EVENT.CANCEL_PROPAGATED) < first(JOURNAL_EVENT.GATE_CANCELLED), '② 门禁结算在传播之后')
    assert.ok(last(JOURNAL_EVENT.CANCEL_ACK) < first(JOURNAL_EVENT.PATH_ENDED), 'ack 在 path/ended 之前')
    assert.ok(first(JOURNAL_EVENT.GATE_CANCELLED) < first(JOURNAL_EVENT.PATH_ENDED), '③ path/ended 在门禁结算之后')
    assert.ok(last(JOURNAL_EVENT.PATH_ENDED) < last(JOURNAL_EVENT.RUN_ENDED), '③ run/ended 最后')

    const acks = byEvent(records, JOURNAL_EVENT.CANCEL_ACK)
    assert.deepEqual(acks.map((entry) => entry.payload.nodeId), ['s1'], 'ack 只落在在跑会话节点（人工门无会话、无 ack）')
    assert.equal(byEvent(records, JOURNAL_EVENT.GATE_DECIDED).length, 0, '门禁未被裁决为 approve / reject')
    assert.equal(executor.call('s1').aborted, 1, '在跑会话被 abort')
    for (const nodeId of ['merge', 'end']) {
      assert.equal(byEvent(records, JOURNAL_EVENT.NODE_START).some((entry) => entry.payload.nodeId === nodeId), false, `${nodeId}：取消后不得 node/start`)
    }
    const pathEnded = byEvent(records, JOURNAL_EVENT.PATH_ENDED)
    assert.equal(pathEnded.length, 1)
    assert.equal(pathEnded[0].payload.status, 'cancelled')
    assert.equal(pathEnded[0].payload.reason, 'path cancel')
    const ended = runEndedPayload(records)
    assert.equal(ended.status, 'cancelled')
    assert.equal(ended.cancelledBy, byEvent(records, JOURNAL_EVENT.CANCEL_REQUESTED)[0].payload.cancelId)
    assert.equal(verifyJournal(records).ok, true)
    assert.equal(validateLedgerPathOrder(records).ok, true, JSON.stringify(validateLedgerPathOrder(records).violations?.slice(0, 3)))
  } finally {
    releaseHolds(executor)
  }
})

t('[取消结算顺序·同调用内等待] 审批端口挂起中（request 未落定）被取消：门禁经取消分支就地结算——gate/cancelled{reason = 取消原因}，仍早于 path/ended → run/ended', async () => {
  const { executor, run, engine, running } = await atDoubleWait('R-U30-ORDER2', hangApprovalPort())
  try {
    const receipt = engine.cancelRun('R-U30-ORDER2', { path: '/', reason: 'path cancel in-call' })
    assert.equal(receipt.requested, true)
    const result = await within(running, 10_000, 'R-U30-ORDER2 收口')
    assert.equal(result.status, 'cancelled', JSON.stringify(result.error))

    const records = run.journal.snapshot()
    const order = eventsOf(records)
    const first = (event) => order.indexOf(event)
    const last = (event) => order.lastIndexOf(event)
    assert.equal(byEvent(records, JOURNAL_EVENT.CANCEL_REQUESTED).length, 1, '锚点恰一条')
    const gateCancelled = byEvent(records, JOURNAL_EVENT.GATE_CANCELLED)
    assert.equal(gateCancelled.length, 1, '恰一条 gate/cancelled（就地结算后收尾兜底不重复记账）')
    assert.equal(gateCancelled[0].payload.nodeId, 'g')
    assert.equal(gateCancelled[0].payload.reason, 'path cancel in-call', '同调用内等待：取消分支以取消原因就地结算')
    assert.ok(last(JOURNAL_EVENT.CANCEL_PROPAGATED) < first(JOURNAL_EVENT.GATE_CANCELLED), '① 门禁结算在传播之后')
    assert.ok(first(JOURNAL_EVENT.GATE_CANCELLED) < first(JOURNAL_EVENT.PATH_ENDED), '② path/ended 在门禁结算之后')
    assert.ok(last(JOURNAL_EVENT.PATH_ENDED) < last(JOURNAL_EVENT.RUN_ENDED), '③ run/ended 最后')

    const gateSettled = byEvent(records, JOURNAL_EVENT.NODE_SETTLED).filter((entry) => entry.payload.nodeId === 'g')
    assert.equal(gateSettled.length, 1, '人工门节点落定恰一条')
    assert.equal(gateSettled[0].payload.status, 'failed')
    const gateError = gateSettled[0].payload.error
    assert.equal(typeof gateError === 'string' ? gateError : gateError?.code, 'E_RUN_CANCELLED', '人工门节点以取消错误落定')
    assert.equal(byEvent(records, JOURNAL_EVENT.GATE_DECIDED).length, 0, '门禁未被裁决为 approve / reject')
    assert.equal(executor.call('s1').aborted, 1, '在跑会话被 abort')
    assert.equal(runEndedPayload(records).status, 'cancelled')
    assert.equal(verifyJournal(records).ok, true)
    assert.equal(validateLedgerPathOrder(records).ok, true, JSON.stringify(validateLedgerPathOrder(records).violations?.slice(0, 3)))
    assert.deepEqual(auditCommonFields(records, { events: AUDIT_EVENTS }), { ok: true, violations: [] })
  } finally {
    releaseHolds(executor)
  }
})

// ---------------------------------------------------------------- 重入负例

t('[U-48 负·重入] 取消后：再次取消 → not-active；resume → E_RUN_CANCELLED；中断注入 → RUN_TERMINATED；迟到的裁决 → gate/stray{late-after-cancel}（run 不复活）', async () => {
  const { executor, engine, run, result, records } = await cancelledAtDoubleWait('R-U30-REENTER', 'stop it')
  try {
    assert.equal(result.status, 'cancelled', JSON.stringify(result.error))
    assert.equal(byEvent(records, JOURNAL_EVENT.RUN_ENDED).length, 1)
    const lenBefore = records.length

    assert.deepEqual(engine.cancelRun('R-U30-REENTER', { path: '/' }), NOT_ACTIVE_ROOT('R-U30-REENTER'), '终态后再次取消 → not-active')
    assert.deepEqual(engine.cancelRun('R-U30-REENTER', { path: '/a' }), NOT_ACTIVE_PATH('R-U30-REENTER', '/a'))
    assert.equal(run.journal.snapshot().length, lenBefore, 'not-active：零账本')

    await assert.rejects(
      engine.resume(run.compiled, 'R-U30-REENTER', { flowInput: run.compiled, journal: run.journal }),
      (error) => error?.code === 'E_RUN_CANCELLED' && /不得 resume 复活/.test(error.message),
      '取消是终态：不得 resume 复活',
    )
    await assert.rejects(
      engine.injectInterrupt('R-U30-REENTER', '/', { source: 'relay-sweep', journal: run.journal }),
      (error) => error?.code === 'E_RUN_INVALID_STATE' && error.details?.reason === 'RUN_TERMINATED',
      '已收口：无会话可中断',
    )
    assert.equal(run.journal.snapshot().length, lenBefore, '被拒的重入零账本')

    // 迟到的裁决（人工门在取消前已打开）：不复活 run、不改写门禁 → stray 留痕。
    const opened = byEvent(records, JOURNAL_EVENT.GATE_OPENED)[0]
    const envelope = {
      eventId: 'ce-late',
      gateId: opened.payload.gateId,
      attempt: opened.payload.attempt,
      decision: 'approve',
      source: 'human',
      channel: 'host-approval',
      evidenceClass: 'HOST_APPROVAL',
      requestDigest: opened.payload.requestDigest,
      receipt: { hostApprovalRef: 'APR-LATE' },
      actor: 'user-1',
      rationale: '迟到的人工裁决',
    }
    await assert.rejects(
      engine.applySettlement('R-U30-REENTER', 'stl1-bogus', envelope, { flowInput: run.compiled, journal: run.journal }),
      (error) => error?.code === 'E_GATE_STRAY' && error.details?.reason === 'late-after-cancel' && error.details?.detail === 'run-terminal',
      '迟到裁决 → stray（late-after-cancel）',
    )
    const strays = byEvent(run.journal.snapshot(), JOURNAL_EVENT.GATE_STRAY)
    assert.equal(strays.length, 1, '恰一条 gate/stray')
    assert.equal(strays[0].payload.gateId, opened.payload.gateId)
    assert.equal(strays[0].payload.reason, 'late-after-cancel')
    assert.equal(strays[0].payload.detail, 'run-terminal')
    assert.equal(strays[0].payload.runStatus, 'cancelled')
    assert.equal(strays[0].payload.settleCapabilityFingerprint, null, 'run 已收口：无能力令牌可比对')
    assert.deepEqual(strays[0].payload.triggerEventRef, { runId: 'R-U30-REENTER', seq: opened.seq, eventHash: opened.hash }, '触发事件引用 = 该门禁的 gate/opened')
    assert.equal(byEvent(run.journal.snapshot(), JOURNAL_EVENT.GATE_DECIDED).length, 0, 'stray 不改写门禁')
    assert.equal(byEvent(run.journal.snapshot(), JOURNAL_EVENT.RUN_ENDED).length, 1, 'run 不复活（run/ended 仍恰一条）')
    assert.equal(verifyJournal(run.journal.snapshot()).ok, true)
  } finally {
    releaseHolds(executor)
  }
})

// ---------------------------------------------------------------- U-48 负：非根路径（P0 无子计划）

t('[U-48 负] 非根路径（/a、/a/b）在 P0 下无活跃对象 → not-active、零账本、run 不受影响并正常完成；未知 runId 同样 not-active（零账本）', async () => {
  const clock = new VirtualClock(0, { autoAdvance: false })
  const executor = holdingExecutor()
  const engine = makeEngine(clock, executor)
  const run = makeRun(engine, linearDef('ure-cancel-path-sub'), 'R-U30-SUB')
  const running = engine.run(run.compiled, runOptions(run))
  try {
    await waitSpawned(run, 1)
    const handle = engine.runRegistry.get('R-U30-SUB')
    const lenBefore = run.journal.snapshot().length

    assert.deepEqual(engine.cancelRun('R-U30-SUB', { path: '/a' }), NOT_ACTIVE_PATH('R-U30-SUB', '/a'), '段边界：/a 不是 / 的覆盖路径')
    assert.deepEqual(engine.cancelRun('R-U30-SUB', { path: '/a/b', reason: 'x' }), NOT_ACTIVE_PATH('R-U30-SUB', '/a/b'))
    assert.equal(run.journal.snapshot().length, lenBefore, 'not-active：零账本')
    assert.equal(handle.controller.signal.aborted, false, 'run 未被 abort')
    assert.equal(handle.reason, undefined, '未标记取消原因')
    assert.equal(executor.call('s1').aborted, 0, '子会话未被 abort')

    assert.deepEqual(engine.cancelRun('R-U30-NOPE', { path: '/a' }), NOT_ACTIVE_PATH('R-U30-NOPE', '/a'), '未知 runId + 子路径 → mode=path')
    assert.deepEqual(engine.cancelRun('R-U30-NOPE', { path: '/' }), NOT_ACTIVE_ROOT('R-U30-NOPE'), '未知 runId + 根路径 → mode=run')
    assert.equal(engine.runRegistry.size, 1, '未命中的调用不改变登记表')

    executor.release('s1', { output: { ok: true } })
    const result = await within(running, 10_000, 'run 正常完成')
    assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
    const records = run.journal.snapshot()
    assert.equal(records.some((entry) => entry.event.startsWith('cancel/')), false, '全程无 cancel/*')
    assert.equal(verifyJournal(records).ok, true)
  } finally {
    releaseHolds(executor)
    await Promise.allSettled([running])
  }
})

t('[U-55] flow 面：cancelRun(runId, { path }) 同一入口可用——子路径 not-active、根路径取消生效（回执同形），账本保持 M1 形状', async () => {
  const clock = new VirtualClock(0, { autoAdvance: false })
  const executor = holdingExecutor()
  const engine = makeEngine(clock, executor)
  const flowRun = makeRun(engine, linearDef('ure-cancel-path-flow'), 'R-U30-FLOW', 'flow')
  const running = engine.run(flowRun.compiled, runOptions(flowRun))
  try {
    await waitSpawned(flowRun, 1)
    const lenBefore = flowRun.journal.snapshot().length
    assert.deepEqual(engine.cancelRun('R-U30-FLOW', { path: '/x' }), NOT_ACTIVE_PATH('R-U30-FLOW', '/x'), 'flow 面无子路径语义：子路径 not-active')
    assert.equal(flowRun.journal.snapshot().length, lenBefore, '零账本')
    assert.equal(executor.call('s1').aborted, 0)

    assert.deepEqual(
      engine.cancelRun('R-U30-FLOW', { path: '/', reason: 'flow-by-path' }),
      { runId: 'R-U30-FLOW', path: '/', mode: 'run', requested: true, status: 'requested', reason: 'flow-by-path' },
      '根路径 → 根级取消，回执同形',
    )
    const result = await within(running, 10_000, 'flow 面 run 收口')
    assert.equal(result.status, 'cancelled', JSON.stringify(result.error))
    const records = flowRun.journal.snapshot()
    assert.equal(records.some((entry) => entry.event.startsWith('cancel/')), false, 'flow 面：无 cancel/*')
    assert.equal(records.some((entry) => entry.event.startsWith('late/')), false, 'flow 面：无 late/*')
    const ended = runEndedPayload(records)
    assert.equal(ended.status, 'cancelled')
    assert.equal('reason' in ended, false, 'flow 面：run/ended 不带 reason')
    assert.equal('cancelledBy' in ended, false, 'flow 面：run/ended 不带 cancelledBy')
    assert.equal(verifyJournal(records).ok, true)
  } finally {
    releaseHolds(executor)
    await Promise.allSettled([running])
  }
})

// ---------------------------------------------------------------- 入参：path 形状

t('[负] path 形状校验先于动手（零副作用）：非 / 或 /a/b 形状 → E_USAGE，不静默纠正；目标 run 不受影响并正常完成', async () => {
  const clock = new VirtualClock(0, { autoAdvance: false })
  const executor = holdingExecutor()
  const engine = makeEngine(clock, executor)
  const run = makeRun(engine, linearDef('ure-cancel-path-shape'), 'R-U30-SHAPE')
  const running = engine.run(run.compiled, runOptions(run))
  try {
    await waitSpawned(run, 1)
    const handle = engine.runRegistry.get('R-U30-SHAPE')
    const lenBefore = run.journal.snapshot().length
    const bad = ['', 'a', 'a/b', '/a/', '//a', '/a//b', '/./a', '/a/../b', '/.', 7, null, true, {}, []]
    for (const path of bad) {
      assert.throws(
        () => engine.cancelRun('R-U30-SHAPE', { path }),
        (error) => error?.code === 'E_USAGE' && /path/.test(error.message),
        `path=${JSON.stringify(path) ?? String(path)} 应拒`,
      )
    }
    assert.equal(run.journal.snapshot().length, lenBefore, '零账本')
    assert.equal(handle.controller.signal.aborted, false, '目标 run 未被 abort')
    assert.equal(executor.call('s1').aborted, 0, '子会话未被 abort')

    executor.release('s1', { output: { ok: true } })
    const result = await within(running, 10_000, 'run 正常完成')
    assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
    assert.equal(run.journal.snapshot().some((entry) => entry.event.startsWith('cancel/')), false)
  } finally {
    releaseHolds(executor)
    await Promise.allSettled([running])
  }
})

// ---------------------------------------------------------------- guard：开着的非根子路径（P1 情形）

t('[guard] 目标路径下存在开着的非根子路径（P1 情形，以桩注入）→ 显式拒绝（不静默降级为根级取消），零账本、run 不受影响；_openSubPaths 以账本 plan/opened − plan/closed 派生', async () => {
  // 账本派生（真实实现，合成条目）：开着的子路径 = plan/opened 减去其后同路径的 plan/closed。
  const derive = (entries) => FlowEngine.prototype._openSubPaths.call(null, { entryLog: entries })
  assert.deepEqual(derive([]), [], '空账本 → 空')
  assert.deepEqual(
    derive([
      { event: JOURNAL_EVENT.PLAN_OPENED, payload: { path: '/a' } },
      { event: JOURNAL_EVENT.PLAN_OPENED, payload: { path: '/a/b' } },
      { event: JOURNAL_EVENT.PLAN_CLOSED, payload: { path: '/a' } },
      { event: 'node/start', payload: { path: '/zz' } },
    ]),
    ['/a/b'],
    '已关闭的 /a 不在列；非 plan/* 事件不参与',
  )

  const clock = new VirtualClock(0, { autoAdvance: false })
  const executor = holdingExecutor()
  const engine = makeEngine(clock, executor)
  const run = makeRun(engine, linearDef('ure-cancel-path-guard'), 'R-U30-GUARD')
  const running = engine.run(run.compiled, runOptions(run))
  try {
    await waitSpawned(run, 1)
    const handle = engine.runRegistry.get('R-U30-GUARD')
    const lenBefore = run.journal.snapshot().length
    engine._openSubPaths = () => ['/a', '/ab']

    for (const [path, openPaths] of [
      ['/a', ['/a']],
      ['/ab', ['/ab']],
    ]) {
      assert.throws(
        () => engine.cancelRun('R-U30-GUARD', { path }),
        (error) =>
          error?.code === 'E_USAGE' &&
          /子树取消尚未接线/.test(error.message) &&
          error.details?.runId === 'R-U30-GUARD' &&
          error.details?.path === path &&
          JSON.stringify(error.details?.openPaths) === JSON.stringify(openPaths),
        `path=${path}：目标下的开着的子路径应逐条列明（段边界：/a 不收 /ab）`,
      )
    }
    assert.deepEqual(engine.cancelRun('R-U30-GUARD', { path: '/a/b' }), NOT_ACTIVE_PATH('R-U30-GUARD', '/a/b'), '/a/b 是 /a 的后代：其下无开着的子路径')
    assert.deepEqual(engine.cancelRun('R-U30-GUARD', { path: '/zz' }), NOT_ACTIVE_PATH('R-U30-GUARD', '/zz'))
    assert.equal(run.journal.snapshot().length, lenBefore, '被拒 / 未命中：零账本')
    assert.equal(handle.controller.signal.aborted, false, 'run 未被静默降级为根级取消')
    assert.equal(executor.call('s1').aborted, 0)

    delete engine._openSubPaths // 还原桩
    executor.release('s1', { output: { ok: true } })
    const result = await within(running, 10_000, 'run 正常完成')
    assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
    assert.equal(run.journal.snapshot().some((entry) => entry.event.startsWith('cancel/')), false)
  } finally {
    releaseHolds(executor)
    await Promise.allSettled([running])
  }
})

// ---------------------------------------------------------------- 纯函数

t('[纯函数] normalizeCancelPath / selectPathsInSubtree / resolveCancelTarget：段边界前缀匹配（/a 不收 /ab）、三态解析、闭集常量', () => {
  assert.deepEqual([...CANCEL_RUN_MODES], ['run', 'path'])
  assert.deepEqual([...CANCEL_RUN_OPTION_KEYS], ['reason', 'path'])
  assert.deepEqual([...CANCEL_RUN_STATUSES], ['requested', 'not-active'])

  // path 归一：只认 / 或 /a/b；原样采用（不纠正）。
  assert.equal(normalizeCancelPath('/'), '/')
  assert.equal(normalizeCancelPath('/a/b'), '/a/b')
  for (const bad of ['', 'a', 'a/b', '/a/', '//a', '/a//b', '/./a', '/a/../b', 7, null, {}, []]) {
    assert.throws(() => normalizeCancelPath(bad), (error) => error?.code === 'E_USAGE' && error.details?.path !== undefined, `path=${String(bad)} 应拒`)
  }
  assert.deepEqual(normalizeCancelRunArgs('R-1', { path: '/a' }), { runId: 'R-1', reason: CANCEL_RUN_DEFAULT_REASON, path: '/a' })
  assert.deepEqual(normalizeCancelRunArgs('R-1', { path: '/' }), { runId: 'R-1', reason: CANCEL_RUN_DEFAULT_REASON, path: '/' })

  // 前缀匹配：按路径段，/a 命中自身与后代，不命中兄弟 /ab。
  const paths = ['/a', '/ab', '/a/x', '/', '/b']
  assert.deepEqual(selectPathsInSubtree(paths, '/a'), ['/a', '/a/x'])
  assert.deepEqual(selectPathsInSubtree(paths, '/ab'), ['/ab'], '/ab 只命中自身（不被 /a 误收）')
  assert.deepEqual(selectPathsInSubtree(paths, '/a/x'), ['/a/x'])
  assert.deepEqual(selectPathsInSubtree(paths, '/'), paths, '根路径覆盖全部')
  assert.deepEqual(selectPathsInSubtree(paths, '/zz'), [])
  assert.deepEqual(selectPathsInSubtree(['/a', 7, null, '/ab'], '/a'), ['/a'], '非字符串项忽略')
  assert.deepEqual(selectPathsInSubtree(null, '/a'), [], '非数组 → 空')
  assert.deepEqual(selectPathsInSubtree(paths, '/A'), [], '大小写敏感')

  // 目标解析：三态。
  assert.deepEqual(resolveCancelTarget({ runPath: '/', openPaths: ['/a', '/ab'], path: '/' }), { mode: 'run', paths: ['/'] }, '目标覆盖 run 根路径 → run')
  assert.deepEqual(resolveCancelTarget({ runPath: '/', openPaths: ['/a', '/ab'], path: '/a' }), { mode: 'path', paths: ['/a'] }, '子路径 → 只取该子树内开着的子路径（/ab 不收）')
  assert.deepEqual(resolveCancelTarget({ runPath: '/', openPaths: ['/a', '/ab'], path: '/zz' }), { mode: 'path', paths: [] }, '子路径下无活跃对象')
  assert.deepEqual(resolveCancelTarget({ runPath: '/', openPaths: [], path: '/' }), { mode: 'run', paths: ['/'] }, 'P0 现实：无子计划、目标 = 根路径')
  assert.deepEqual(resolveCancelTarget({ runPath: '/p', openPaths: [], path: '/' }), { mode: 'run', paths: ['/p'] }, '祖先路径覆盖 run 根路径 → run')
  assert.deepEqual(resolveCancelTarget({ runPath: '/p', openPaths: ['/q'], path: '/p' }), { mode: 'run', paths: ['/p'] }, '目标 = run 根路径 → run')
  assert.deepEqual(resolveCancelTarget({ runPath: '/p', openPaths: ['/q'], path: '/q' }), { mode: 'path', paths: ['/q'] })
  assert.deepEqual(resolveCancelTarget({ runPath: '/p', openPaths: ['/p/child'], path: '/p' }), { mode: 'run', paths: ['/p'] }, '目标覆盖 run 根路径时整 run 取消（含其子计划）')
})
