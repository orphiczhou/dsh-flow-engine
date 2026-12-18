// URE P0 · K-11 · T-U31 审计事件与账本字段补齐（仅 `dag` 面；`flow` 面账本逐字节不变）。
// 用例映射（docs/19 §7）：U-03（全事件通用审计字段）/ U-50（墙钟双式与暂停抵扣）/ U-51（根侧并发高水位）/
// U-52（预算快照与累计消耗单调）/ U-54（node/spawned 生效路由字段）。
// 审计读面 = `src/audit-fields.js`（纯函数；事件词表由写入方 `engine.js` 的 `AUDIT_EVENTS` 给入——HB-1 结构断言范式）。
import assert from 'node:assert/strict'
import test from 'node:test'

import { FlowEngine, JOURNAL_EVENT, SimulatedCrash, createMemoryJournal, validateFlowDefinition, verifyJournal } from '../index.js'
import { FakeSessionExecutor } from '../src/executors.js'
import { VirtualClock } from '../src/clock.js'
import { replayJournal, validateLedgerPathOrder } from '../src/journal.js'
import { AUDIT_EVENTS } from '../src/engine.js'
import {
  AUDIT_ACTOR_KINDS,
  auditBudgetMonotonic,
  auditCommonFields,
  auditLedgerFields,
  auditScopeChecks,
  auditSpawnedFields,
} from '../src/audit-fields.js'
import { ControlledExecutor, entriesOf, parallelFlow, waitFor } from './m1-helpers.mjs'
import { ENGINE_ACTOR, assertPayloadWithAudit } from './ure-audit-helpers.mjs'

const t = (name, fn) => test(name, { timeout: 60_000 }, fn)
const AUDIT = { events: AUDIT_EVENTS }
const GATE_PREFIX = 'gate/'
const isGateEvent = (event) => typeof event === 'string' && event.startsWith(GATE_PREFIX)
const byEvent = (records, event) => records.filter((entry) => entry.event === event)
const scopeChecksOf = (records) => byEvent(records, JOURNAL_EVENT.SCOPE_CHECK)

/** start → s1（可重试）→ g（人工门）→ s2 → end。 */
function lifecycleDef(id, { s1 = {}, gate = {} } = {}) {
  return {
    id,
    budgets: { maxNodes: 20, maxWallClockMs: 600_000, maxRetriesTotal: 5, maxConcurrency: 2 },
    nodes: [
      { id: 'start', type: 'start' },
      { id: 's1', type: 'session', config: { executor: 'default', retry: { max: 1 }, ...s1.config }, io: { inputs: {} } },
      { id: 'g', type: 'human_gate', config: { prompt: '是否继续？', timeoutMs: 3_600_000, ...gate } },
      { id: 's2', type: 'session', config: { executor: 'default' }, io: { inputs: {} } },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 's1' },
      { from: 's1', to: 'g' },
      { from: 'g', to: 's2' },
      { from: 's2', to: 'end' },
    ],
  }
}

/** 审批端口：run 阶段挂起（pending），resume 阶段认可宿主 approvalRef（= HOST_APPROVAL 证据）。 */
function approvalPort() {
  return {
    available: () => true,
    request: async () => ({ kind: 'pending', ref: 'APR-PENDING' }),
    mint: () => {},
    verifyRef: ({ ref }) => ({ valid: ref === 'APR-PENDING', source: 'human', decision: 'approve' }),
  }
}

/** journal 时间戳与引擎虚拟时钟同源（否则 wallMs / activeMs 无意义）。 */
// 虚拟时钟关闭 autoAdvance（缺省每次 now() 自增 1ms → 墙钟抖动）：时间只随 advance() 变，墙钟断言才可精确。
function makeHarness(def, runId, executor, { face = 'dag', startAt = 0 } = {}) {
  const clock = new VirtualClock(startAt, { autoAdvance: false })
  const engine = new FlowEngine({ executors: { default: executor, session: executor }, clock })
  const journal = createMemoryJournal({ runId, recordVersion: 2, now: () => clock.now() })
  const compiled = face === 'dag' ? validateFlowDefinition(def, { engineFace: 'dag' }) : validateFlowDefinition(def)
  return { engine, clock, journal, compiled, runId }
}

/** s1 首跑失败一次（触发 node/retry），之后成功。 */
function retryOnceExecutor(extra = {}) {
  let calls = 0
  return new FakeSessionExecutor({
    ...extra,
    behaviors: {
      s1: () => {
        calls += 1
        return calls === 1 ? { kind: 'error', message: 'boom' } : { kind: 'ok', output: { text: 'fine' } }
      },
    },
  })
}

/** 跑到人工门挂起 → 推进时钟 → resume 批准。返回完整账本。 */
async function runLifecycle(runId, { startAt = 0, resumeStartAt = null, s1 = {} } = {}) {
  const first = makeHarness(lifecycleDef(runId, { s1 }), runId, retryOnceExecutor(), { startAt })
  const suspended = await first.engine.run(first.compiled, { runId, journal: first.journal, engineFace: 'dag', approvalPort: approvalPort() })
  assert.equal(suspended.status, 'suspended', JSON.stringify(suspended.error))
  first.clock.advance(1_000)
  // resumeStartAt：用另一个引擎实例（时钟回拨）续跑——模拟跨重启时钟对不齐。
  const second = resumeStartAt === null
    ? first
    : makeHarness(lifecycleDef(runId, { s1 }), runId, new FakeSessionExecutor(), { startAt: resumeStartAt })
  const port = approvalPort()
  const result = await second.engine.resume(second.compiled, runId, {
    journal: first.journal,
    approvalPort: port,
    gate: { gateId: suspended.gates[0].gateId, decision: 'approve', approvalRef: 'APR-PENDING' },
  })
  return { records: first.journal.snapshot(), result, suspended, first, second }
}

// ===================== A. U-03：通用审计字段 =====================

t('[U-03] dag 面：全生命周期账本（run + retry + 挂起 + resume + 收口）每条事件带 path / planId / attempt / actor / deadline', async () => {
  const { records, result } = await runLifecycle('R-U31-COMMON')
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.ok(records.length >= 40, `账本条数（实得 ${records.length}）`)

  const common = auditCommonFields(records, AUDIT)
  assert.deepEqual(common, { ok: true, violations: [] })
  assert.equal(auditLedgerFields(records, AUDIT).byCheck.common.ok, true)

  for (const entry of records) {
    const { payload } = entry
    assert.equal(payload.path, '/', `${entry.event}(seq ${entry.seq})：根 run 的 path`)
    assert.equal(payload.planId, null, `${entry.event}(seq ${entry.seq})：P0 根计划 planId = null`)
    assert.ok(Number.isInteger(payload.attempt) && payload.attempt >= 1, `${entry.event}(seq ${entry.seq})：attempt 正整数`)
    assert.ok('actor' in payload, `${entry.event}(seq ${entry.seq})：actor 键在`)
    if (isGateEvent(entry.event)) {
      assert.equal('deadline' in payload, false, `${entry.event}：门禁自身截止归 gate/requested（T-U13），不落 run 级 deadline`)
    } else {
      assert.equal(typeof payload.deadline, 'number', `${entry.event}(seq ${entry.seq})：deadline 键在`)
    }
  }

  // deadline = run/created.ts + limits.maxWallClockMs（绝对墙钟）；挂起 1000ms 不顺延。
  const created = byEvent(records, JOURNAL_EVENT.RUN_CREATED)[0]
  assert.equal(created.payload.deadline, created.ts + 600_000)
  const deadlines = new Set(records.filter((entry) => !isGateEvent(entry.event)).map((entry) => entry.payload.deadline))
  assert.deepEqual([...deadlines], [created.ts + 600_000], '全账本 deadline 恒为同一绝对时刻')

  // actor：node/spawned 的执行者是节点会话；其余为引擎；verify/result 为执行验证的会话。
  const spawned = byEvent(records, JOURNAL_EVENT.NODE_SPAWNED)
  assert.ok(spawned.length >= 2)
  for (const entry of spawned) {
    assert.deepEqual({ ...entry.payload.actor }, { kind: 'session', id: entry.payload.sessionId })
    // 本用例的节点未声明 agentOptions → 路由五键键在、值 null（U-54 由审计器报警，不静默）。
    assertPayloadWithAudit(
      entry.payload,
      { nodeId: entry.payload.nodeId, sessionId: entry.payload.sessionId, actor: { kind: 'session', id: entry.payload.sessionId }, provider: null, model: null, reasoningEffort: null, maxTokens: null, subagentDepth: null, depth: 1, relayChain: [entry.payload.sessionId] },
      `node/spawned(seq ${entry.seq})`,
    )
  }
  // 事件级 actor：interrupt/* 的发起方为字符串（T-U05 口径，勘误候选）；gate/decided 按裁决来源派生——
  // 本账本走宿主 approvalRef 通道（人工）→ human；结算 envelope 的 actor 字符串与 timeout / policy 见 T-U19 用例。
  const EVENT_LEVEL_ACTOR = (event) => event.startsWith('interrupt/')
  assert.deepEqual({ ...byEvent(records, JOURNAL_EVENT.GATE_DECIDED)[0].payload.actor }, { kind: 'human', id: 'APR-PENDING' }, 'gate/decided.actor = 人工裁决（宿主 approvalRef）')
  for (const entry of records) {
    if (entry.event === JOURNAL_EVENT.NODE_SPAWNED || EVENT_LEVEL_ACTOR(entry.event)) continue
    assert.ok(AUDIT_ACTOR_KINDS.includes(entry.payload.actor?.kind), `${entry.event}：actor.kind 属闭集`)
  }
  assert.deepEqual(ENGINE_ACTOR, { kind: 'engine', id: 'flow-core' })

  // attempt：节点归属事件 = 该节点尝试号；计划级事件 = 1。
  const retried = byEvent(records, JOURNAL_EVENT.NODE_RETRY)
  assert.equal(retried.length, 1)
  assert.equal(retried[0].payload.attempt, 1, 'node/retry.attempt = 失败的那次尝试')
  assert.equal(byEvent(records, JOURNAL_EVENT.RUN_CREATED)[0].payload.attempt, 1)
  assert.equal(byEvent(records, JOURNAL_EVENT.RUN_RESUMED)[0].payload.attempt, 1)
})

t('[U-03] flow 面隔离：账本无 planId / actor / deadline 通用字段、无 path/ended、无 depthBudget（M1 账本形状不变）', async () => {
  const h = makeHarness(lifecycleDef('ure-flow-face'), 'R-U31-FLOW', new FakeSessionExecutor(), { face: 'flow' })
  const running = h.engine.run(h.compiled, { runId: h.runId, journal: h.journal, approvalPort: approvalPort() })
  await waitFor(() => h.journal.snapshot().some((entry) => entry.event === JOURNAL_EVENT.GATE_OPENED), { label: 'gate opened' })
  // flow 面挂起后用宿主 approvalRef 续跑（flow 面既有通道）。
  const suspended = await running
  assert.equal(suspended.status, 'suspended')
  const result = await h.engine.resume(h.compiled, h.runId, {
    journal: h.journal,
    approvalPort: {
      available: () => true,
      request: async () => ({ kind: 'pending', ref: 'APR-PENDING' }),
      mint: () => {},
      verifyRef: () => ({ valid: true, source: 'human', decision: 'approve' }),
    },
    gate: { gateId: suspended.gates[0].gateId, decision: 'approve', approvalRef: 'APR-PENDING' },
  })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))

  const records = h.journal.snapshot()
  for (const entry of records) {
    assert.equal('planId' in entry.payload, false, `${entry.event}：flow 面不落 planId`)
    assert.equal('actor' in entry.payload, false, `${entry.event}：flow 面不落通用 actor`)
    if (!isGateEvent(entry.event)) assert.equal('deadline' in entry.payload, false, `${entry.event}：flow 面不落通用 deadline`)
  }
  assert.equal(byEvent(records, JOURNAL_EVENT.PATH_ENDED).length, 0)
  assert.equal('depthBudget' in byEvent(records, JOURNAL_EVENT.RUN_CREATED)[0].payload, false)
  assert.equal('budgetSnapshot' in byEvent(records, JOURNAL_EVENT.RUN_RESUMED)[0].payload, false)
  const spawned = byEvent(records, JOURNAL_EVENT.NODE_SPAWNED)[0].payload
  for (const key of ['provider', 'model', 'reasoningEffort', 'maxTokens', 'subagentDepth', 'depth', 'relayChain']) {
    assert.equal(key in spawned, false, `flow 面 node/spawned 不带 ${key}`)
  }
  assert.equal(auditCommonFields(records, AUDIT).ok, false, 'flow 面账本不满足 URE 审计字段（隔离的反向证据）')
})

t('[U-03] 账本合法性：verifyJournal + replayJournal + validateLedgerPathOrder 全绿；attempt 按「path + 节点归属」判（节点重试后的后续节点不误判回退）', async () => {
  const { records, result } = await runLifecycle('R-U31-VALID')
  assert.equal(result.status, 'succeeded')
  assert.equal(verifyJournal(records).ok, true, 'hash 链完好')
  assert.deepEqual(validateLedgerPathOrder(records), { ok: true, violations: [] })
  assert.equal(replayJournal(records).final?.status, 'succeeded', '读侧容忍 run/ended 之后的 path/ended 顺序（path/ended 在前）')

  // 手工最小账本：节点 a 已到 attempt 2，之后节点 b 首跑 attempt 1 —— 诚实账本，不是回退。
  const entry = (seq, event, payload) => ({ seq, event, payload })
  const honest = [
    entry(1, 'run/created', { path: '/' }),
    entry(2, 'node/start', { path: '/', nodeId: 'a', attempt: 1 }),
    entry(3, 'node/settled', { path: '/', nodeId: 'a', attempt: 2 }),
    entry(4, 'node/start', { path: '/', nodeId: 'b', attempt: 1 }),
    entry(5, 'path/ended', { path: '/' }),
    entry(6, 'run/ended', { path: '/' }),
  ]
  assert.equal(validateLedgerPathOrder(honest).ok, true, '按 path + 节点归属判：b 的 attempt 1 不算回退')

  // 同一节点 attempt 回退仍是违规；归属也可由 order.nodeId 给出。
  const regressed = [
    entry(1, 'run/created', { path: '/' }),
    entry(2, 'node/settled', { path: '/', nodeId: 'a', attempt: 2 }),
    entry(3, 'node/start', { path: '/', attempt: 1, order: undefined }),
  ]
  regressed[2].order = { nodeId: 'a' }
  const regressedVerdict = validateLedgerPathOrder(regressed)
  assert.equal(regressedVerdict.ok, false)
  assert.ok(regressedVerdict.violations.some((item) => item.code === 'ATTEMPT_REGRESSED'), JSON.stringify(regressedVerdict.violations))

  // 关闭后出现带 path 的一般事件 → 违规；幂等重读回执 run/resumed{alreadyCompleted:true} 例外。
  const afterClose = [...honest.slice(0, 6), entry(7, 'run/resumed', { path: '/', attempt: 1, alreadyCompleted: false })]
  assert.ok(validateLedgerPathOrder(afterClose).violations.some((item) => item.code === 'EVENT_AFTER_CLOSE'))
  const reread = [...honest.slice(0, 6), entry(7, 'run/resumed', { path: '/', attempt: 1, alreadyCompleted: true })]
  assert.equal(validateLedgerPathOrder(reread).ok, true)
})

// ===================== C. depthBudget =====================

t('[U-03] run/created.payload.depthBudget{maxSessionDepth, remaining, required}：根 run 剩余 = 上限；llm-judge 节点 required +1', async () => {
  const plain = makeHarness(lifecycleDef('ure-depth-plain'), 'R-U31-DEPTH-PLAIN', new FakeSessionExecutor())
  const first = await plain.engine.run(plain.compiled, { runId: plain.runId, journal: plain.journal, engineFace: 'dag', maxSessionDepth: 3, approvalPort: approvalPort() })
  const plainBudget = byEvent(plain.journal.snapshot(), JOURNAL_EVENT.RUN_CREATED)[0].payload.depthBudget
  assert.deepEqual(plainBudget, { maxSessionDepth: 3, remaining: 3, required: 1 })
  assert.equal(first.status, 'suspended')

  const judged = lifecycleDef('ure-depth-judge', { s1: { config: { verify: { policy: 'llm-judge' } } } })
  const h = makeHarness(judged, 'R-U31-DEPTH-JUDGE', new FakeSessionExecutor())
  await h.engine.run(h.compiled, {
    runId: h.runId,
    journal: h.journal,
    engineFace: 'dag',
    maxSessionDepth: 3,
    approvalPort: approvalPort(),
    verifyPort: { run: async () => ({ verdict: 'pass' }) },
  })
  const budget = byEvent(h.journal.snapshot(), JOURNAL_EVENT.RUN_CREATED)[0].payload.depthBudget
  assert.deepEqual(budget, { maxSessionDepth: 3, remaining: 3, required: 2 }, 'verify 层数计入会话深度预算（scope.js requiredSessionDepth）')
})

// ===================== D. path/ended 与 run 终态 =====================

t('[U-03] path/ended 紧邻 run 终态（收口顺序 ③）：succeeded reason=null / cancelled reason=取消原因 / failed reason=错误码', async () => {
  const { records } = await runLifecycle('R-U31-ENDED-OK')
  const last = records[records.length - 1]
  const pathEnded = records[records.length - 2]
  assert.equal(last.event, JOURNAL_EVENT.RUN_ENDED, 'run/ended 是账本最后一条（order 尾哨兵）')
  assert.equal(pathEnded.event, JOURNAL_EVENT.PATH_ENDED)
  assertPayloadWithAudit(pathEnded.payload, { path: '/', status: 'succeeded', reason: null }, 'path/ended（succeeded）')
  // run/ended 同样带通用字段（U-03：每条事件带 path；validateLedgerPathOrder 对尾哨兵豁免越窗）。
  assertPayloadWithAudit(last.payload, { path: '/', status: 'succeeded', reason: null, cancelledBy: null, error: null, outputs: null, stats: last.payload.stats }, 'run/ended')

  // cancelled：在跑节点（有会话身份）被取消。
  const hangDef = {
    id: 'ure-ended-cancel',
    budgets: { maxNodes: 5 },
    nodes: [{ id: 'start', type: 'start' }, { id: 's1', type: 'session', config: { executor: 'default' }, io: { inputs: {} } }, { id: 'end', type: 'end' }],
    edges: [{ from: 'start', to: 's1' }, { from: 's1', to: 'end' }],
  }
  const cancelled = makeHarness(
    hangDef,
    'R-U31-ENDED-CANCEL',
    new ControlledExecutor({ behavior: async (args) => { await args.ctx.onSpawned('sess:s1#1'); return { hold: true } } }),
  )
  const running = cancelled.engine.run(cancelled.compiled, { runId: cancelled.runId, journal: cancelled.journal, engineFace: 'dag' })
  await waitFor(() => byEvent(cancelled.journal.snapshot(), JOURNAL_EVENT.NODE_SPAWNED).length === 1, { label: 's1 spawned' })
  cancelled.engine.cancel('audit-cancel', cancelled.runId)
  const cancelledResult = await running
  assert.equal(cancelledResult.status, 'cancelled')
  const cancelledRecords = cancelled.journal.snapshot()
  assertPayloadWithAudit(
    byEvent(cancelledRecords, JOURNAL_EVENT.PATH_ENDED)[0].payload,
    { path: '/', status: 'cancelled', reason: 'audit-cancel' },
    'path/ended（cancelled）',
  )
  assert.equal(cancelledRecords.at(-2).event, JOURNAL_EVENT.PATH_ENDED)
  assert.equal(cancelledRecords.at(-1).event, JOURNAL_EVENT.RUN_ENDED)
  assert.equal(auditCommonFields(cancelledRecords, AUDIT).ok, true, '取消链账本同样满足通用字段')

  // failed：节点失败（无重试）。
  const failDef = {
    id: 'ure-ended-fail',
    budgets: { maxNodes: 5 },
    nodes: [{ id: 'start', type: 'start' }, { id: 's1', type: 'session', config: { executor: 'default' }, io: { inputs: {} } }, { id: 'end', type: 'end' }],
    edges: [{ from: 'start', to: 's1' }, { from: 's1', to: 'end' }],
  }
  const failed = makeHarness(failDef, 'R-U31-ENDED-FAIL', new FakeSessionExecutor({ defaultBehavior: { kind: 'error', message: 'nope' } }))
  const failedResult = await failed.engine.run(failed.compiled, { runId: failed.runId, journal: failed.journal, engineFace: 'dag' })
  assert.equal(failedResult.status, 'failed')
  const failedRecords = failed.journal.snapshot()
  const failedEnded = byEvent(failedRecords, JOURNAL_EVENT.RUN_ENDED)[0].payload
  const failedPath = byEvent(failedRecords, JOURNAL_EVENT.PATH_ENDED)[0].payload
  assert.equal(failedPath.status, 'failed')
  assert.equal(failedPath.reason, failedEnded.error.code, 'path/ended.reason = run/ended.error.code')
  assert.equal(typeof failedPath.reason, 'string')
})

// ===================== E/F. U-54：node/spawned 生效路由 =====================

t('[U-54 正] node/spawned 携带生效路由 provider / model / reasoningEffort / maxTokens / subagentDepth、depth、relayChain', async () => {
  const full = { provider: 'p1', model: 'm1', reasoningEffort: 'low', maxTokens: 4096, subagentDepth: 2 }
  const h = makeHarness(lifecycleDef('ure-spawn-full', { s1: { config: { agentOptions: full } } }), 'R-U31-SPAWN-FULL', new FakeSessionExecutor())
  await h.engine.run(h.compiled, { runId: h.runId, journal: h.journal, engineFace: 'dag', approvalPort: approvalPort() })
  const spawned = byEvent(h.journal.snapshot(), JOURNAL_EVENT.NODE_SPAWNED).find((entry) => entry.payload.nodeId === 's1')
  assert.ok(spawned)
  assertPayloadWithAudit(
    spawned.payload,
    { nodeId: 's1', sessionId: `fake-session:${h.runId}:s1:1`, ...(spawned.payload.sessionMode !== undefined ? { sessionMode: spawned.payload.sessionMode } : {}), actor: { kind: 'session', id: `fake-session:${h.runId}:s1:1` }, ...full, depth: 1, relayChain: [`fake-session:${h.runId}:s1:1`] },
    'node/spawned 字段',
  )
  assert.equal(spawned.payload.depth, 1, '根 run 的节点会话深度 = 1')
  const spawnedAudit = auditSpawnedFields(h.journal.snapshot(), AUDIT)
  const s1Violations = spawnedAudit.violations.filter((item) => item.event === JOURNAL_EVENT.NODE_SPAWNED)
  assert.equal(s1Violations.length, 0, JSON.stringify(s1Violations))

  // 执行器追加自报（同 attempt 第二个会话 = 接力承接）：每调一次 onSpawned 记一条 node/spawned；
  // 第二条带执行器实测路由（覆盖节点声明），relayChain = 本 attempt 依序承接的会话 id 链。
  const probed = new FakeSessionExecutor()
  const original = probed.run.bind(probed)
  probed.run = async (args) => {
    const outcome = await original(args)
    if (args.node.id === 's1') await args.ctx.onSpawned(`probe-session:${args.attempt}`, { provider: 'real-p', model: 'real-m' })
    return outcome
  }
  const h2 = makeHarness(lifecycleDef('ure-spawn-probe', { s1: { config: { agentOptions: full } } }), 'R-U31-SPAWN-PROBE', probed)
  await h2.engine.run(h2.compiled, { runId: h2.runId, journal: h2.journal, engineFace: 'dag', approvalPort: approvalPort() })
  const s1Spawns = byEvent(h2.journal.snapshot(), JOURNAL_EVENT.NODE_SPAWNED).filter((entry) => entry.payload.nodeId === 's1')
  assert.equal(s1Spawns.length, 2, '首个会话 + 承接会话各一条')
  assert.equal(s1Spawns[0].payload.provider, 'p1', '首条取节点声明路由')
  assert.equal(s1Spawns[1].payload.provider, 'real-p', '承接会话取执行器实测路由')
  assert.equal(s1Spawns[1].payload.model, 'real-m')
  assert.equal(s1Spawns[1].payload.reasoningEffort, 'low', '未实测的键回落节点声明')
  assert.deepEqual(s1Spawns[1].payload.relayChain, [`fake-session:${h2.runId}:s1:1`, 'probe-session:1'], 'relayChain 依序承接')
  assert.equal(s1Spawns[1].payload.actor.id, 'probe-session:1')
})

t('[U-54 负] 审计器：node/spawned 缺键 → SPAWNED_FIELD_MISSING；未声明 → SPAWNED_FIELD_NULL；depth / relayChain 非法 → SPAWNED_FIELD_INVALID', async () => {
  // 未声明 agentOptions 的节点：键在但为 null —— 审计报警（不静默）。
  const bare = makeHarness(lifecycleDef('ure-spawn-bare'), 'R-U31-SPAWN-BARE', new FakeSessionExecutor())
  await bare.engine.run(bare.compiled, { runId: bare.runId, journal: bare.journal, engineFace: 'dag', approvalPort: approvalPort() })
  const bareAudit = auditSpawnedFields(bare.journal.snapshot(), AUDIT)
  assert.equal(bareAudit.ok, false)
  const nullKeys = bareAudit.violations.filter((item) => item.code === 'SPAWNED_FIELD_NULL').map((item) => item.message)
  assert.equal(nullKeys.length, 5, JSON.stringify(bareAudit.violations))
  for (const key of ['provider', 'model', 'reasoningEffort', 'maxTokens', 'subagentDepth']) {
    assert.ok(nullKeys.some((message) => message.includes(` ${key} `)), `报警点名 ${key}`)
  }

  // 手工坏样本：缺键 / depth 非正整数 / relayChain 空数组。
  const bad = [{ seq: 3, event: JOURNAL_EVENT.NODE_SPAWNED, payload: { nodeId: 'x', sessionId: 's', path: '/', planId: null, attempt: 1, depth: 0, relayChain: [] } }]
  const verdict = auditSpawnedFields(bad, AUDIT)
  assert.deepEqual(
    [...new Set(verdict.violations.map((item) => item.code))].sort(),
    ['SPAWNED_FIELD_INVALID', 'SPAWNED_FIELD_MISSING'],
  )
  assert.equal(verdict.violations.filter((item) => item.code === 'SPAWNED_FIELD_MISSING').length, 5)
})

// ===================== G. U-50：墙钟双式 =====================

t('[U-50 正] 等待人工门期间：activeMs 暂停抵扣、deadline 不顺延；resume 后 scope/check 与账本重算一致（auditScopeChecks ok）', async () => {
  const { records, result } = await runLifecycle('R-U50-OK')
  assert.equal(result.status, 'succeeded')
  const checks = scopeChecksOf(records)
  assert.ok(checks.length >= 6)
  const postResume = checks.filter((entry) => entry.seq > byEvent(records, JOURNAL_EVENT.RUN_RESUMED)[0].seq)
  assert.ok(postResume.length >= 2, 'resume 之后仍有采样')
  for (const entry of postResume) {
    assert.equal(entry.payload.wallMs, 1_000, '墙钟含等待的 1000ms')
    assert.equal(entry.payload.pausedMs, 1_000, '暂停时长 = 门禁等待窗口')
    assert.equal(entry.payload.activeMs, 0, '活跃时长不含等待')
    assert.equal(entry.payload.pausedUnverified, false)
    assert.equal(entry.payload.deadline, 600_000, 'deadline 不顺延')
  }
  const before = checks.filter((entry) => entry.seq < byEvent(records, JOURNAL_EVENT.GATE_WAITING)[0].seq)
  assert.ok(before.length >= 2)
  for (const entry of before) {
    assert.equal(entry.payload.pausedMs, 0)
    assert.equal(entry.payload.activeMs, 0)
  }
  assert.deepEqual(auditScopeChecks(records, AUDIT), { ok: true, violations: [] })
  assert.equal(auditCommonFields(records, AUDIT).ok, true, '全账本通用字段合规（U-03；node/spawned 路由字段由 U-54 用例单独判）')
})

t('[U-50 负] 篡改等待窗口 / 暂停时长 / 活跃时长 / 墙钟回退 → 审计判缺陷（PAUSED_MS_MISMATCH / ACTIVE_MS_MISMATCH / WALL_MS_REGRESSED）', async () => {
  const { records } = await runLifecycle('R-U50-TAMPER')
  const clone = () => structuredClone(records)
  const postResumeSeq = byEvent(records, JOURNAL_EVENT.RUN_RESUMED)[0].seq
  const targetIndex = records.findIndex((entry) => entry.event === JOURNAL_EVENT.SCOPE_CHECK && entry.seq > postResumeSeq)

  const tamperPaused = clone()
  tamperPaused[targetIndex].payload.pausedMs = 999
  const pausedVerdict = auditScopeChecks(tamperPaused, AUDIT)
  assert.ok(pausedVerdict.violations.some((item) => item.code === 'PAUSED_MS_MISMATCH' && item.seq === records[targetIndex].seq), JSON.stringify(pausedVerdict.violations))

  const tamperWindow = clone()
  const waitingIndex = tamperWindow.findIndex((entry) => entry.event === JOURNAL_EVENT.GATE_WAITING)
  tamperWindow[waitingIndex].payload.since = 500 // 伪造：等待窗口被缩短 500ms
  const windowVerdict = auditScopeChecks(tamperWindow, AUDIT)
  assert.ok(windowVerdict.violations.some((item) => item.code === 'PAUSED_MS_MISMATCH'), JSON.stringify(windowVerdict.violations))

  const tamperWall = clone()
  const checks = scopeChecksOf(tamperWall)
  checks[0].payload.wallMs = 5_000 // 伪造：首条采样墙钟被抬高
  const wallVerdict = auditScopeChecks(tamperWall, AUDIT)
  assert.ok(wallVerdict.violations.some((item) => item.code === 'WALL_MS_REGRESSED'), JSON.stringify(wallVerdict.violations))

  const tamperActive = clone()
  tamperActive[targetIndex].payload.activeMs += 1 // 伪造：活跃时长被改小/改大（pausedMs 不动）
  const activeVerdict = auditScopeChecks(tamperActive, AUDIT)
  assert.ok(activeVerdict.violations.some((item) => item.code === 'ACTIVE_MS_MISMATCH' && item.seq === records[targetIndex].seq), JSON.stringify(activeVerdict.violations))
  assert.equal(auditScopeChecks(records, AUDIT).ok, true, '原账本仍无违规')
})

t('[U-50 负] 跨重启时钟回拨（等待窗口对不齐）→ 引擎如实记 pausedUnverified:true，审计判缺陷 PAUSED_UNVERIFIED（按 0 计、不隐藏）', async () => {
  const { records, result } = await runLifecycle('R-U50-ROLLBACK', { startAt: 5_000, resumeStartAt: 0 })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  const decided = byEvent(records, JOURNAL_EVENT.GATE_DECIDED)[0]
  const waiting = byEvent(records, JOURNAL_EVENT.GATE_WAITING)[0]
  assert.ok(decided.payload.at < waiting.payload.since, `裁决时刻(${decided.payload.at}) 早于等待起点(${waiting.payload.since})`)
  const postResume = scopeChecksOf(records).filter((entry) => entry.seq > byEvent(records, JOURNAL_EVENT.RUN_RESUMED)[0].seq)
  assert.ok(postResume.length >= 1)
  for (const entry of postResume) {
    assert.equal(entry.payload.pausedUnverified, true, '引擎如实标记')
    assert.equal(entry.payload.pausedMs, 0, '对不齐的窗口按 0 计')
  }
  const verdict = auditScopeChecks(records, AUDIT)
  assert.equal(verdict.ok, false)
  const unverified = verdict.violations.filter((item) => item.code === 'PAUSED_UNVERIFIED')
  assert.ok(unverified.length >= postResume.length, JSON.stringify(verdict.violations))
  const others = verdict.violations.filter((item) => item.code !== 'PAUSED_UNVERIFIED')
  assert.deepEqual(others, [], '除「对不齐」外无其它不一致')
})

// ===================== H. U-52：预算快照 =====================

t('[U-52] node/retry / node/adopted / run/resumed 带 budgetSnapshot{nodes, retries, wallMs, activeMs, spent}；retry + 崩溃认领 + resume 后累计消耗单调不减', async () => {
  const def = {
    id: 'ure-budget',
    budgets: { maxNodes: 20, maxWallClockMs: 600_000, maxRetriesTotal: 5, maxConcurrency: 1 },
    nodes: [
      { id: 'start', type: 'start' },
      { id: 's1', type: 'session', config: { executor: 'default', retry: { max: 1 } }, io: { inputs: {} } },
      { id: 's2', type: 'session', config: { executor: 'default' }, io: { inputs: {} } },
      { id: 'end', type: 'end' },
    ],
    edges: [{ from: 'start', to: 's1' }, { from: 's1', to: 's2' }, { from: 's2', to: 'end' }],
  }
  const fake = new FakeSessionExecutor({
    adoptBehavior: { structured: { text: 'adopted-output' } },
    behaviors: {
      s1: (() => {
        let calls = 0
        return () => {
          calls += 1
          return calls === 1 ? { kind: 'error', message: 'boom' } : { kind: 'ok', output: { text: 'fine' } }
        }
      })(),
    },
  })
  const h = makeHarness(def, 'R-U52-BUDGET', fake)
  await assert.rejects(
    h.engine.run(h.compiled, {
      runId: h.runId,
      journal: h.journal,
      engineFace: 'dag',
      hooks: {
        afterNodeSpawned: (nodeId) => {
          if (nodeId === 's2') throw new SimulatedCrash()
        },
      },
    }),
    SimulatedCrash,
  )
  const result = await h.engine.resume(h.compiled, h.runId, { journal: h.journal })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(result.nodes.s2.adopted, true, 's2 由崩溃前会话认领')
  assert.equal(fake.calls().length, 3, 's1 两次（含重试）+ s2 崩溃前一次；adopt 认领不重跑')

  const records = h.journal.snapshot()
  const retried = byEvent(records, JOURNAL_EVENT.NODE_RETRY)[0].payload
  const resumed = byEvent(records, JOURNAL_EVENT.RUN_RESUMED)[0].payload
  const adopted = byEvent(records, JOURNAL_EVENT.NODE_ADOPTED)[0].payload
  for (const [label, snapshot] of [['node/retry', retried.budgetSnapshot], ['run/resumed', resumed.budgetSnapshot], ['node/adopted', adopted.budgetSnapshot]]) {
    for (const key of ['nodes', 'retries', 'wallMs', 'activeMs', 'spent']) assert.ok(key in snapshot, `${label}.budgetSnapshot.${key}（docs/20 AI-8）`)
    assert.equal(typeof snapshot.spent, 'object')
    for (const key of ['nodes', 'retries', 'wallMs', 'activeMs']) assert.ok(Number.isInteger(snapshot[key]) && snapshot[key] >= 0, `${label}.budgetSnapshot.${key}`)
  }
  assert.equal(retried.budgetSnapshot.retries, 1, 'node/retry 时刻的累计重试 = 1')
  assert.equal(resumed.budgetSnapshot.retries, 1, 'resume 从账本还原累计重试（U-52：重试计数不回零）')
  assert.equal(adopted.budgetSnapshot.nodes, resumed.budgetSnapshot.nodes, '认领不新起会话：累计节点执行数不变')
  assert.deepEqual(auditBudgetMonotonic(records, AUDIT), { ok: true, violations: [] })

  // 篡改：resume 快照的累计重试被改小 → BUDGET_REGRESSED；去掉快照 → BUDGET_SNAPSHOT_MISSING。
  const tampered = structuredClone(records)
  byEvent(tampered, JOURNAL_EVENT.RUN_RESUMED)[0].payload.budgetSnapshot.retries = 0
  assert.ok(auditBudgetMonotonic(tampered, AUDIT).violations.some((item) => item.code === 'BUDGET_REGRESSED'))
  const stripped = structuredClone(records)
  delete byEvent(stripped, JOURNAL_EVENT.NODE_ADOPTED)[0].payload.budgetSnapshot
  assert.ok(auditBudgetMonotonic(stripped, AUDIT).violations.some((item) => item.code === 'BUDGET_SNAPSHOT_MISSING'))
})

// ===================== I. 取消传播链 =====================

t('[U-17 × U-03] 取消传播链：cancel/requested → cancel/propagated{targetSessionIds} → cancel/ack{nodeId, attempt} → path/ended{cancelled}', async () => {
  const def = {
    id: 'ure-cancel-chain',
    budgets: { maxNodes: 5 },
    nodes: [{ id: 'start', type: 'start' }, { id: 's1', type: 'session', config: { executor: 'default' }, io: { inputs: {} } }, { id: 'end', type: 'end' }],
    edges: [{ from: 'start', to: 's1' }, { from: 's1', to: 'end' }],
  }
  const h = makeHarness(
    def,
    'R-U31-CANCEL',
    new ControlledExecutor({ behavior: async (args) => { await args.ctx.onSpawned('sess:s1#1'); return { hold: true } } }),
  )
  const running = h.engine.run(h.compiled, { runId: h.runId, journal: h.journal, engineFace: 'dag' })
  await waitFor(() => byEvent(h.journal.snapshot(), JOURNAL_EVENT.NODE_SPAWNED).length === 1, { label: 's1 spawned' })
  h.engine.cancel('audit-cancel', h.runId)
  const result = await running
  assert.equal(result.status, 'cancelled')

  const records = h.journal.snapshot()
  const sessionId = 'sess:s1#1'
  const requested = byEvent(records, JOURNAL_EVENT.CANCEL_REQUESTED)[0].payload
  const propagated = byEvent(records, JOURNAL_EVENT.CANCEL_PROPAGATED)
  const acks = byEvent(records, JOURNAL_EVENT.CANCEL_ACK)
  assert.equal(propagated.length, 1, '恰一条 cancel/propagated')
  assert.equal(acks.length, 1, '恰一条 cancel/ack')
  assertPayloadWithAudit(propagated[0].payload, { cancelId: requested.cancelId, mode: 'run', targetPath: '/', targetSessionIds: [sessionId], reason: 'audit-cancel' }, 'cancel/propagated')
  assertPayloadWithAudit(acks[0].payload, { cancelId: requested.cancelId, mode: 'run', targetPath: '/', targetSessionIds: [sessionId], reason: 'audit-cancel', nodeId: 's1', attempt: 1 }, 'cancel/ack')
  assert.equal(requested.cancelId, byEvent(records, JOURNAL_EVENT.CANCEL_REQUESTED)[0].payload.cancelId)
  const order = records.map((entry) => entry.event)
  assert.ok(order.indexOf(JOURNAL_EVENT.CANCEL_REQUESTED) < order.indexOf(JOURNAL_EVENT.CANCEL_PROPAGATED), 'propagated 在锚点之后')
  assert.ok(order.indexOf(JOURNAL_EVENT.CANCEL_PROPAGATED) < order.indexOf(JOURNAL_EVENT.CANCEL_ACK), 'ack 在传播之后')
  assert.ok(order.indexOf(JOURNAL_EVENT.CANCEL_ACK) < order.indexOf(JOURNAL_EVENT.PATH_ENDED), 'ack 在 path/ended 之前')
  assert.equal(byEvent(records, JOURNAL_EVENT.PATH_ENDED)[0].payload.reason, 'audit-cancel')
  assert.equal(verifyJournal(records).ok, true)
  assert.equal(validateLedgerPathOrder(records).ok, true)
  assert.equal(auditCommonFields(records, AUDIT).ok, true)

  // 对照：在人工门等待（无在跑会话）时取消 → 无 propagated / ack，仍有 cancel/requested 与 path/ended{cancelled}。
  const gateDef = lifecycleDef('ure-cancel-gate')
  const waiting = makeHarness(gateDef, 'R-U31-CANCEL-GATE', new FakeSessionExecutor(), {})
  const active = waiting.engine.run(waiting.compiled, {
    runId: waiting.runId,
    journal: waiting.journal,
    engineFace: 'dag',
    approvalPort: { ...approvalPort(), request: () => new Promise(() => {}) },
  })
  await waitFor(() => byEvent(waiting.journal.snapshot(), JOURNAL_EVENT.GATE_WAITING).length === 1, { label: 'gate waiting' })
  waiting.engine.cancel('audit-cancel-gate', waiting.runId)
  const gateResult = await Promise.race([active, waitFor(() => false, { timeoutMs: 10_000 }).then(() => null)])
  assert.ok(gateResult, 'run 在取消后收口')
  assert.equal(gateResult.status, 'cancelled')
  const gateRecords = waiting.journal.snapshot()
  assert.equal(byEvent(gateRecords, JOURNAL_EVENT.CANCEL_PROPAGATED).length, 0, '无在跑会话不记 propagated')
  assert.equal(byEvent(gateRecords, JOURNAL_EVENT.CANCEL_ACK).length, 0)
  assert.equal(byEvent(gateRecords, JOURNAL_EVENT.CANCEL_REQUESTED).length, 1)
  assert.equal(byEvent(gateRecords, JOURNAL_EVENT.PATH_ENDED)[0].payload.status, 'cancelled')
})

// ===================== J. U-51 + 幂等重读 =====================

t('[U-51] 根 run 并发高水位 = 全部 scope/check 采样的最大值 = run/ended.stats.maxObservedConcurrency；且 ≤ maxConcurrency', async () => {
  const exec = new ControlledExecutor({
    behavior: async (args) => {
      await args.ctx.onSpawned(`sess:${args.node.id}#${args.attempt}`)
      return { hold: true }
    },
  })
  const def = parallelFlow({ branches: 5, budgets: { maxNodes: 20, maxConcurrency: 3 } })
  const h = makeHarness(def, 'R-U31-HIGHWATER', exec)
  const running = h.engine.run(h.compiled, { runId: h.runId, journal: h.journal, engineFace: 'dag' })
  await waitFor(() => exec.active.size === 3, { label: 'wave 1', timeoutMs: 10_000 })
  h.clock.advance(700)
  for (let round = 0; round < 12 && exec.active.size > 0; round += 1) {
    for (const nodeId of [...exec.active.keys()]) exec.release(nodeId)
    await Promise.race([running, new Promise((resolve) => setImmediate(resolve))])
  }
  const result = await running
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  const records = h.journal.snapshot()
  const samples = scopeChecksOf(records)
  const highWaters = samples.map((entry) => entry.payload.concurrencyHighWater)
  assert.equal(Math.max(...highWaters), 3, '高水位 = maxConcurrency')
  assert.equal(samples.at(-1).payload.concurrencyHighWater, Math.max(...highWaters), '末次采样 = 全部采样的最大值（不因在跑数回落而下降）')
  for (let index = 1; index < highWaters.length; index += 1) assert.ok(highWaters[index] >= highWaters[index - 1], '高水位单调不减')
  assert.equal(byEvent(records, JOURNAL_EVENT.RUN_ENDED)[0].payload.stats.maxObservedConcurrency, 3)
  const runDeadline = byEvent(records, JOURNAL_EVENT.RUN_CREATED)[0].payload.deadline
  assert.ok(Number.isFinite(runDeadline) && runDeadline > 0, 'run 级绝对截止已落账')
  for (const entry of samples) assert.equal(entry.payload.deadline, runDeadline, 'deadline 不随时钟推进改变')
})

t('[U-03] 已收口 run 的幂等重读：run/resumed{alreadyCompleted:true} 同样带通用字段与预算快照；账本仍合法', async () => {
  const { records, second, runId } = await runLifecycle('R-U31-REREAD')
  const before = records.length
  const again = await second.engine.resume(second.compiled, runId, { journal: second.journal })
  assert.equal(again.alreadyCompleted, true)
  const after = second.journal.snapshot()
  assert.equal(after.length, before + 1)
  const reread = after.at(-1)
  assert.equal(reread.event, JOURNAL_EVENT.RUN_RESUMED)
  assert.equal(reread.payload.alreadyCompleted, true)
  assert.equal(reread.payload.path, '/')
  assert.equal(reread.payload.planId, null)
  assert.ok(Number.isInteger(reread.payload.budgetSnapshot?.nodes), '幂等重读回执带预算快照')
  assert.equal(reread.payload.budgetSnapshot.retries, byEvent(records, JOURNAL_EVENT.RUN_RESUMED)[0].payload.budgetSnapshot.retries, '累计重试不回零')
  assert.equal(verifyJournal(after).ok, true)
  assert.equal(validateLedgerPathOrder(after).ok, true, '幂等重读回执不算越窗')
  assert.equal(auditCommonFields(after, AUDIT).ok, true)
  assert.equal(auditBudgetMonotonic(after, AUDIT).ok, true)
})

// ===================== K. 纯函数边界 =====================

t('[纯函数] 词表校验 fail-closed；resolveAuditEvents 缺项 → E_FLOW_CONFIG；汇总审计逐项独立判定', () => {
  for (const broken of [undefined, {}, { ...AUDIT_EVENTS, scopeCheck: undefined }]) {
    assert.throws(() => auditCommonFields([], { events: broken }), (error) => error?.code === 'E_FLOW_CONFIG')
  }
  const ledger = [
    { seq: 1, event: JOURNAL_EVENT.RUN_CREATED, ts: 0, payload: { path: '/', planId: null, attempt: 1, actor: ENGINE_ACTOR, deadline: 600_000, limits: { maxWallClockMs: 600_000 } } },
    { seq: 2, event: JOURNAL_EVENT.SCOPE_CHECK, payload: { path: '/', planId: null, attempt: 1, actor: ENGINE_ACTOR, deadline: 600_000, wallMs: 0, pausedMs: 0, activeMs: 0, pausedUnverified: false } },
    { seq: 3, event: JOURNAL_EVENT.NODE_SPAWNED, payload: { path: '/', planId: null, attempt: 1, actor: { kind: 'session', id: 's' }, deadline: 600_000, sessionId: 's' } },
  ]
  const summary = auditLedgerFields(ledger, AUDIT)
  assert.equal(summary.byCheck.common.ok, true)
  assert.equal(summary.byCheck.scope.ok, true)
  assert.equal(summary.byCheck.budget.ok, true)
  assert.equal(summary.byCheck.spawned.ok, false, 'node/spawned 缺生效路由字段 → 报警')
  assert.equal(summary.ok, false)
  assert.equal(summary.violations[0].seq <= summary.violations.at(-1).seq, true, '违规按 seq 排序')

  // 通用字段：缺键 = FIELD_MISSING；actor.kind 在闭集外 = FIELD_INVALID（审计器逐项独立判定，不静默补缺省）。
  const missing = [{ seq: 1, event: JOURNAL_EVENT.RUN_CREATED, payload: { path: '/', attempt: 1, actor: ENGINE_ACTOR, deadline: 600_000 } }]
  const missingVerdict = auditCommonFields(missing, AUDIT)
  assert.equal(missingVerdict.ok, false)
  assert.ok(missingVerdict.violations.some((item) => item.code === 'FIELD_MISSING' && item.message.includes('planId')), JSON.stringify(missingVerdict.violations))
  const badActor = [{ seq: 1, event: JOURNAL_EVENT.RUN_CREATED, payload: { path: '/', planId: null, attempt: 1, actor: { kind: 'root', id: 'x' }, deadline: 600_000 } }]
  assert.ok(auditCommonFields(badActor, AUDIT).violations.some((item) => item.code === 'FIELD_INVALID' && item.message.includes('actor')), 'actor.kind 闭集外判非法')
  assert.equal(auditCommonFields([], AUDIT).ok, true, '空账本无违规')
})
