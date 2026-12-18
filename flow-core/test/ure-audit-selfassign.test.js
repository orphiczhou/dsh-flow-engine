// URE P0 · K-16 · T-U21a 审计独立性·登记与自派拒绝（内核侧；U-32 负）。
// 口径（docs/16 U-R16a；docs/18 §6 审计独立性五要素 ①②③〔U-ADR-016〕；docs/19 §4.1 T-U21a；docs/20 §5.2-1 / §5.4 / AI-15）：
//   - 审计登记（`dag_audit_open` 的内核侧 = 控制面 `openAudit`）在登记前按固定顺序判定：授权 → 目标可达 → 自派 → 异族；
//   - 自派：调用方会话及其血缘上溯任一环命中目标 run 的节点会话集合（账本 `node/spawned{sessionId}` 投影）→ `E_AUDIT_SELF_ASSIGN`；
//     被审 run 不必活跃——已收口 / 挂起 / 重启前用调用方给入的账本重建（账本须过 hash 链与 `entry.run` 校验）；
//   - `authorizedBy` 只接受人工/Lead 预先登记的授权 id，未登记 / 已撤销 → `E_AUDIT_SELF_ASSIGN`（「越权登记」同码，errors.js 注释）；
//   - 异族：审计者与目标 run 的节点会话同模型族（`modelFamily`；只有 `provider` 时以 provider 作族代理）→ `E_AUDIT_NOT_HETEROGENEOUS`；
//     无可比会话 → `UNVERIFIED`（不拒，留给派发侧收紧）；
//   - 拒绝 = 零写入（独立审计账本无 rejected 事件；也不写被审 run 的 journal）；通过 → 独立审计账本落
//     `audit/session/registered{…}` 后才进登记表（只读 grant 的来源）；
//   - 控制面不进 `index.js` 导出面、不进模型工具面。
import assert from 'node:assert/strict'
import test from 'node:test'

import * as indexModule from '../index.js'
import { FlowEngine, JOURNAL_EVENT, createMemoryJournal, validateFlowDefinition, verifyJournal } from '../index.js'
import {
  AUDIT_LEDGER_EVENTS,
  AUDIT_OPEN_OPTION_KEYS,
  AUDIT_OPEN_REQUEST_KEYS,
  AuditRegistry,
  buildAuditRegistration,
  evaluateAuditRegistration,
  familyConflict,
  familyConflictsOf,
  normalizeAuditOpenOptions,
  normalizeAuditOpenRequest,
} from '../src/audit-registry.js'
import { VirtualClock } from '../src/clock.js'
import { FlowError } from '../src/errors.js'
import { RunRegistry, projectNodeSessions, subtreeHitOf } from '../src/run-registry.js'
import { ControlledExecutor, entriesOf, flowDef, sessionNode, waitFor } from './m1-helpers.mjs'

const t = (name, fn) => test(name, { timeout: 60_000 }, fn)

// ---------------------------------------------------------------- 夹具

/** start → s1 → end（一个会话节点）。 */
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

/** 在跑会话执行器：报会话 id `<prefix>:<nodeId>#1`（可带实测路由 info），挂起直到被取消或显式释放。 */
function holdingExecutor(prefix = 'sess', info = undefined) {
  return new ControlledExecutor({
    behavior: async (args) => {
      await args.ctx.onSpawned(`${prefix}:${args.node.id}#1`, info)
      return { hold: true }
    },
  })
}

/** 立刻成功的会话执行器：报会话 id `sess:<nodeId>#1`（带实测路由 info）后返回输出。 */
function quickExecutor(info) {
  return new ControlledExecutor({
    behavior: async (args) => {
      await args.ctx.onSpawned(`sess:${args.node.id}#1`, info)
      return { output: { ok: true } }
    },
  })
}

/** 永远 pending 的审批端口（run 以 `suspended` 返回）。 */
function pendingApprovalPort() {
  return {
    available: () => true,
    async request() {
      return { kind: 'pending', ref: 'APR-PENDING' }
    },
    verifyRef() {
      return { valid: false, reason: 'unknown approvalRef' }
    },
  }
}

/** start → s1（会话节点）→ g（人工门）→ end：人工门等待时 run 挂起，s1 的会话已入账。 */
function gateThenEndDef(id) {
  return flowDef({
    id,
    budgets: { maxNodes: 5 },
    nodes: [
      { id: 'start', type: 'start' },
      sessionNode('s1'),
      { id: 'g', type: 'human_gate', config: { prompt: '是否继续？', timeoutMs: 3_600_000 } },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 's1' },
      { from: 's1', to: 'g' },
      { from: 'g', to: 'end' },
    ],
  })
}

function makeEngine(clock, executors, extra = {}) {
  return new FlowEngine({ executors, clock, ...extra })
}

/** face = 'dag'（缺省）走 dag 面编译；'flow' 走 M1 编译（run 时不传 engineFace）。 */
function makeRun(engine, def, runId, face = 'dag') {
  const compiled = face === 'dag' ? validateFlowDefinition(def, { engineFace: 'dag' }) : validateFlowDefinition(def)
  return { engine, compiled, journal: createMemoryJournal({ runId, recordVersion: 2 }), runId, face }
}

const runOptions = (run, extra = {}) =>
  run.face === 'dag' ? { runId: run.runId, journal: run.journal, engineFace: 'dag', ...extra } : { runId: run.runId, journal: run.journal, ...extra }

/** 独立审计账本的内存端口：记录每次写入，返回条目引用。 */
function memoryLedger() {
  const writes = []
  return {
    writes,
    append: async (event, payload) => {
      const seq = writes.length + 1
      writes.push({ seq, event, payload })
      return { seq, hash: `ledger-hash-${seq}` }
    },
  }
}

const AUTH_ID = 'auth-lead-1'

/** 根会话发起的合法登记请求（审计者 = 异族 zhipu/glm）。 */
const baseRequest = (targetRunIds, overrides = {}) => ({
  auditor: 'auditor:glm-4.6',
  authorizedBy: AUTH_ID,
  provider: 'zhipu',
  modelFamily: 'glm',
  model: 'glm-4.6',
  targetRunIds,
  callerSessionId: 'root-session',
  ...overrides,
})

/** 跑到会话节点在跑（已有 node/spawned）；返回现场。 */
async function atHold(runId, { executor, face = 'dag', def, nodeId = 's1', extra = {} } = {}) {
  const clock = new VirtualClock(0, { autoAdvance: false })
  const exec = executor ?? holdingExecutor()
  const engine = makeEngine(clock, { default: exec, session: exec }, extra)
  const run = makeRun(engine, def ?? linearDef(`ure-audit-selfassign-${runId.toLowerCase()}`, nodeId), runId, face)
  const running = engine.run(run.compiled, runOptions(run))
  await waitFor(() => entriesOf(run.journal.snapshot(), JOURNAL_EVENT.NODE_SPAWNED).length >= 1, { timeoutMs: 10_000, label: 'node/spawned ×1' })
  return { clock, executor: exec, engine, run, running }
}

/** 等待收口，超时即红（变异下表现为悬挂——必须失败而不是挂死）。 */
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
        // 已释放 / 已取消：忽略
      }
    }
  }
}

const capture = (promise) =>
  promise.then(
    (value) => ({ ok: true, value }),
    (error) => ({ ok: false, error }),
  )

const isCode = (code) => (error) => error instanceof FlowError && error.code === code

/** 被审 run 的账本自取证后不再增长（审计登记不写被审 run 的 journal）。 */
const journalSize = (run) => run.journal.snapshot().length

/** 账本条目里的 `node/spawned`（dag 面带实测路由）。 */
const spawnedOf = (records) => entriesOf(records, JOURNAL_EVENT.NODE_SPAWNED)

/** 独立审计账本 `audit/session/registered` 的载荷键闭集（docs/20 §5.4 八字段 + 追溯字段）。 */
const REGISTERED_KEYS = [
  'auditor',
  'authorizedBy',
  'modelFamily',
  'provider',
  'model',
  'targetRunIds',
  'preset',
  'registeredAt',
  'auditId',
  'reason',
  'callerSession',
  'callerLineage',
  'modelFamilyCheck',
]

// ---------------------------------------------------------------- A 纯函数

t('[闭集] openAudit 请求字段与归一：未知字段 / 缺字段 / 空目标 / 超量 / preset 越界一律 E_USAGE', () => {
  assert.deepEqual([...AUDIT_OPEN_REQUEST_KEYS], [
    'auditor',
    'authorizedBy',
    'provider',
    'model',
    'modelFamily',
    'targetRunIds',
    'preset',
    'reason',
    'callerSessionId',
    'callerLineage',
  ])
  assert.deepEqual([...AUDIT_OPEN_OPTION_KEYS], ['auditLedger', 'ledgers'])

  const ok = normalizeAuditOpenRequest(baseRequest(['R-1', 'R-1', 'R-2']))
  assert.deepEqual(ok.targetRunIds, ['R-1', 'R-2'], '目标去重且保序')
  assert.equal(ok.preset, 'audit-readonly+report-sandbox', 'preset 缺省 = 闭集唯一项')
  assert.equal(ok.model, 'glm-4.6')
  assert.equal(ok.reason, null, 'reason 可省略')
  assert.equal(ok.callerSessionId, 'root-session', '调用方身份原样透传给引擎身份解析')

  assert.throws(() => normalizeAuditOpenRequest(baseRequest(['R-1'], { foo: 1 })), (error) => isCode('E_USAGE')(error) && /未知字段 "foo"/.test(error.message))
  assert.throws(() => normalizeAuditOpenRequest(null), (error) => isCode('E_USAGE')(error) && /请求必须是对象/.test(error.message))
  for (const key of ['auditor', 'authorizedBy', 'provider', 'modelFamily']) {
    const { [key]: _dropped, ...rest } = baseRequest(['R-1'])
    assert.throws(() => normalizeAuditOpenRequest(rest), (error) => isCode('E_USAGE')(error) && error.message.includes(`${key} 必须是非空字符串`), key)
    assert.throws(() => normalizeAuditOpenRequest(baseRequest(['R-1'], { [key]: '' })), isCode('E_USAGE'), `${key} 空串`)
  }
  assert.throws(() => normalizeAuditOpenRequest(baseRequest([])), (error) => isCode('E_USAGE')(error) && /targetRunIds 必须是非空数组/.test(error.message))
  assert.throws(() => normalizeAuditOpenRequest(baseRequest(['R-1', ''])), /targetRunIds\[1\] 必须是非空字符串/)
  assert.throws(() => normalizeAuditOpenRequest(baseRequest(['R-1'], { model: 7 })), (error) => isCode('E_USAGE')(error) && /model 必须是非空字符串或省略/.test(error.message))
  assert.equal(normalizeAuditOpenRequest(baseRequest(['R-1'], { model: null })).model, null, 'model 可显式为 null')
  assert.throws(
    () => normalizeAuditOpenRequest(baseRequest(['R-1'], { preset: 'audit-full-access' })),
    (error) => isCode('E_USAGE')(error) && /preset 必须是闭集内取值/.test(error.message),
  )
  assert.throws(() => normalizeAuditOpenRequest(baseRequest(['R-1'], { reason: 'x'.repeat(2001) })), /reason 不得超过 2000 字符/)
  assert.throws(() => normalizeAuditOpenRequest(baseRequest(['R-1'], { reason: {} })), /reason 必须是字符串或省略/)
  const many = Array.from({ length: 33 }, (_, index) => `R-${index}`)
  assert.throws(() => normalizeAuditOpenRequest(baseRequest(many)), /targetRunIds 最多 32 个/)

  assert.deepEqual(normalizeAuditOpenOptions(undefined), { auditLedger: null, ledgers: null })
  assert.throws(() => normalizeAuditOpenOptions({ zzz: 1 }), (error) => isCode('E_USAGE')(error) && /未知选项 "zzz"/.test(error.message))
  assert.throws(() => normalizeAuditOpenOptions({ auditLedger: 5 }), /auditLedger 必须是带 append\(event, payload\) 的对象/)
  assert.throws(() => normalizeAuditOpenOptions({ ledgers: [] }), /ledgers 必须是 \{ runId: 账本条目数组 \} 的对象/)
})

t('[授权表与登记表] AuditRegistry.registerAuthorization / revoke：只增不覆盖、by 必填、撤销后可重登记；登记表只增不覆盖、记录冻结', () => {
  const registry = new AuditRegistry()
  assert.equal(registry.hasAuthorization(AUTH_ID), false)
  const entry = registry.registerAuthorization(AUTH_ID, { by: 'lead', note: '首次独立审计' }, 123)
  assert.deepEqual(entry, { authorizationId: AUTH_ID, by: 'lead', note: '首次独立审计', registeredAt: 123 })
  assert.equal(registry.hasAuthorization(AUTH_ID), true)
  assert.throws(() => registry.registerAuthorization(AUTH_ID, { by: 'lead' }), (error) => isCode('E_USAGE')(error) && /已登记/.test(error.message))
  assert.throws(() => registry.registerAuthorization('', { by: 'lead' }), /审计授权 id 必须是非空字符串/)
  assert.throws(() => registry.registerAuthorization('auth-2', {}), (error) => isCode('E_USAGE')(error) && /by 必须是非空字符串/.test(error.message))
  assert.throws(() => registry.registerAuthorization('auth-2', { by: 'lead', extra: 1 }), /未知字段 "extra"/)
  assert.throws(() => registry.registerAuthorization('auth-2', { by: 'lead', note: 5 }), /note 必须是字符串或省略/)
  registry.registerAuthorization('auth-2', { by: 'lead' })
  assert.deepEqual(
    registry.listAuthorizations().map((item) => item.authorizationId),
    [AUTH_ID, 'auth-2'],
    '授权表按登记顺序',
  )
  assert.equal(registry.revokeAuthorization('auth-2'), true)
  assert.equal(registry.revokeAuthorization('auth-2'), false, '重复撤销返回 false')
  assert.equal(registry.hasAuthorization('auth-2'), false)
  registry.registerAuthorization('auth-2', { by: 'lead' })
  assert.equal(registry.hasAuthorization('auth-2'), true, '撤销后可重新登记')

  // 登记表（五要素 ①③ 的来源）：账本写入成功之后才登记；只增不覆盖；记录冻结且数组拷贝
  const record = buildAuditRegistration({
    request: {
      auditor: 'auditor:glm-4.6',
      authorizedBy: AUTH_ID,
      provider: 'zhipu',
      modelFamily: 'glm',
      model: 'glm-4.6',
      targetRunIds: ['R-1'],
      preset: 'audit-readonly+report-sandbox',
      reason: null,
    },
    callerSession: 'root-session',
    callerLineage: ['root-session'],
    registeredAt: 5,
    modelFamilyCheck: { verdict: 'UNVERIFIED', compared: 0 },
  })
  assert.match(record.auditId, /^aud1-[0-9a-f]{32}$/)
  const frozen = registry.register(record)
  assert.equal(frozen.auditId, record.auditId)
  assert.throws(() => registry.register(record), (error) => isCode('E_USAGE')(error) && /已存在/.test(error.message), '登记表只增不覆盖')
  assert.throws(() => registry.register({ auditor: 'x' }), /必须是带非空 auditId 的对象/)
  record.targetRunIds.push('R-2')
  assert.deepEqual(registry.get(record.auditId).targetRunIds, ['R-1'], '登记记录冻结且数组拷贝（与入参不共享引用）')
  assert.deepEqual(
    registry.ofTarget('R-1').map((item) => item.auditId),
    [record.auditId],
  )
  assert.deepEqual(registry.ofTarget('R-9'), [])
  assert.equal(registry.list().length, 1)
  assert.deepEqual(registry.grantsOf(record.auditId), { auditId: record.auditId, mode: 'readonly', runIds: ['R-1'] })
  assert.equal(registry.grantsOf('aud1-none'), null)
  // auditId 由登记内容派生：内容不同 → 不同 id（同一毫秒的两个不同登记不互相挤占）
  const otherReason = buildAuditRegistration({
    request: { ...record, auditId: undefined, reason: 'second look' },
    callerSession: 'root-session',
    callerLineage: ['root-session'],
    registeredAt: 5,
    modelFamilyCheck: { verdict: 'UNVERIFIED', compared: 0 },
  })
  assert.notEqual(otherReason.auditId, record.auditId)
})

t('[投影] projectNodeSessions + subtreeHitOf + RunRegistry.subtreeOf（活跃 / 账本 / 无来源）', () => {
  const spawned = JOURNAL_EVENT.NODE_SPAWNED
  const entries = [
    { event: 'run/created', payload: { sessionId: 'sess:bogus#0' } },
    { event: spawned, payload: { nodeId: 's1', attempt: 1, sessionId: 'sess:s1#1', provider: 'deepseek' } },
    { event: spawned, payload: { nodeId: 's1', attempt: 1, sessionId: '' }, },
    { event: spawned, payload: { nodeId: 's1', attempt: 2, sessionId: 'sess:s1#2', modelFamily: 'deepseek-v4', provider: 'deepseek' } },
    { event: spawned, payload: { nodeId: 's2', attempt: 1, sessionId: 'sess:s2#1' } },
    { event: 'node/settled', payload: { sessionId: 'sess:ghost#9' } },
  ]
  const index = projectNodeSessions(entries, spawned)
  assert.deepEqual([...index.keys()], ['sess:s1#1', 'sess:s1#2', 'sess:s2#1'], '只取 node/spawned 且 sessionId 非空')
  assert.deepEqual(index.get('sess:s1#1'), { nodeId: 's1', attempt: 1, modelFamily: null, provider: 'deepseek' })
  assert.deepEqual(index.get('sess:s1#2'), { nodeId: 's1', attempt: 2, modelFamily: 'deepseek-v4', provider: 'deepseek' })
  assert.deepEqual(index.get('sess:s2#1'), { nodeId: 's2', attempt: 1, modelFamily: null, provider: null }, '缺省位 = null')
  // 同一会话多条 node/spawned（接力 / 恢复）：最后一条为准
  const relayed = projectNodeSessions(
    [
      { event: spawned, payload: { nodeId: 's1', attempt: 1, sessionId: 'sess:s1#1', relay: 1 } },
      { event: spawned, payload: { nodeId: 's1', attempt: 1, sessionId: 'sess:s1#1', relay: 2 } },
    ],
    spawned,
  )
  assert.equal(relayed.size, 1)
  assert.equal(projectNodeSessions(null, spawned).size, 0)
  assert.equal(projectNodeSessions(entries, undefined).size, 0)

  assert.deepEqual(subtreeHitOf(index, ['sess:gc#1', 'sess:s1#1']), { sessionId: 'sess:s1#1', nodeId: 's1', attempt: 1 }, '取离调用方最近的一环')
  assert.equal(subtreeHitOf(index, ['sess:other#1', 'root-session']), null)
  assert.equal(subtreeHitOf(index, 'not-an-array'), null)
  assert.equal(subtreeHitOf(undefined, ['sess:s1#1']), null)

  const registry = new RunRegistry()
  const none = registry.subtreeOf('sess:s1#1', 'R-CLOSED')
  assert.deepEqual(none, { inSubtree: false, hit: null, source: 'none' }, 'run 不活跃且未给账本 → 不判为真')
  const viaLedger = registry.subtreeOf('sess:s1#1', 'R-CLOSED', { entries, spawnedEvent: spawned })
  assert.deepEqual(viaLedger, { inSubtree: true, hit: { sessionId: 'sess:s1#1', nodeId: 's1', attempt: 1 }, source: 'ledger' })
  assert.equal(registry.subtreeOf('root-session', 'R-CLOSED', { entries, spawnedEvent: spawned }).inSubtree, false)
  assert.equal(registry.subtreeOf('sess:s1#1', 'R-CLOSED', { lineage: ['sess:s1#1'], entries, spawnedEvent: spawned }).source, 'ledger')

  registry.register('R-LIVE', new AbortController())
  registry.registerNodeSession('R-LIVE', 'sess:live#1', { nodeId: 's1', attempt: 1 })
  const viaActive = registry.subtreeOf('sess:gc#1', 'R-LIVE', { lineage: ['sess:gc#1', 'sess:live#1'], entries, spawnedEvent: spawned })
  assert.deepEqual(viaActive, { inSubtree: true, hit: { sessionId: 'sess:live#1', nodeId: 's1', attempt: 1 }, source: 'active' }, '活跃 run 优先用进程内登记')
  assert.equal(registry.subtreeOf('sess:s1#1', 'R-LIVE').inSubtree, false, '账本里有、活跃登记里没有 → 以活跃登记为准')
})

t('[异族] familyConflict / familyConflictsOf：显式族名优先，否则以 provider 作族代理，都无则不可比', () => {
  assert.equal(familyConflict({ modelFamily: 'deepseek' }, { modelFamily: 'deepseek', provider: 'x' }), true)
  assert.equal(familyConflict({ modelFamily: 'deepseek' }, { modelFamily: 'glm', provider: 'deepseek' }), false, '有显式族名时不看 provider')
  assert.equal(familyConflict({ provider: 'deepseek' }, { modelFamily: 'glm', provider: 'deepseek' }), true, '节点会话只有 provider → 与审计者 provider 比')
  assert.equal(familyConflict({ provider: 'deepseek' }, { modelFamily: 'glm', provider: 'zhipu' }), false)
  assert.equal(familyConflict({}, { modelFamily: 'glm', provider: 'zhipu' }), false, '节点会话无族信息 → 不可比')
  assert.equal(familyConflict(null, { provider: 'zhipu' }), false)
  assert.equal(familyConflict({ provider: '' }, { provider: 'zhipu' }), false, '空串不算族信息')

  const index = new Map([
    ['sess:a#1', { nodeId: 'a', attempt: 1, modelFamily: null, provider: null }],
    ['sess:b#1', { nodeId: 'b', attempt: 1, modelFamily: null, provider: 'deepseek' }],
    ['sess:c#1', { nodeId: 'c', attempt: 2, modelFamily: 'glm', provider: 'zhipu' }],
  ])
  const auditor = { modelFamily: 'glm', provider: 'deepseek' }
  const result = familyConflictsOf(index, auditor)
  assert.equal(result.comparable, 2, 'a 无族信息不参与比对')
  assert.deepEqual(result.conflicts, [
    { sessionId: 'sess:b#1', nodeId: 'b', attempt: 1, modelFamily: null, provider: 'deepseek' },
    { sessionId: 'sess:c#1', nodeId: 'c', attempt: 2, modelFamily: 'glm', provider: 'zhipu' },
  ])
  assert.deepEqual(familyConflictsOf(new Map(), auditor), { conflicts: [], comparable: 0 })
})

t('[决策] evaluateAuditRegistration 固定顺序：授权 → 目标可达 → 自派 → 异族 → 通过', () => {
  const request = { auditor: 'a', authorizedBy: AUTH_ID, provider: 'zhipu', modelFamily: 'glm', targetRunIds: ['R-1', 'R-2'] }
  const reachable = (runId, overrides = {}) => ({ runId, reachable: true, hit: null, family: { conflicts: [], comparable: 0 }, ...overrides })
  const hit = { sessionId: 'sess:s1#1', nodeId: 's1', attempt: 1 }
  const conflicts = [{ sessionId: 'sess:b#1', nodeId: 'b', attempt: 1, modelFamily: null, provider: 'zhipu' }]

  const unauthorized = evaluateAuditRegistration({
    request,
    authorizationKnown: false,
    callerSession: 'sess:s1#1',
    callerLineage: ['sess:s1#1'],
    targets: [reachable('R-1', { hit }), reachable('R-2', { family: { conflicts, comparable: 1 } })],
  })
  assert.equal(unauthorized.ok, false)
  assert.equal(unauthorized.code, 'E_AUDIT_SELF_ASSIGN', '越权登记与自派同码')
  assert.match(unauthorized.message, /审计登记越权：authorizedBy "auth-lead-1" 未预先登记/)
  assert.deepEqual(unauthorized.details, { authorizedBy: AUTH_ID, targetRunIds: ['R-1', 'R-2'], callerSession: 'sess:s1#1' })

  const unreachable = evaluateAuditRegistration({
    request,
    authorizationKnown: true,
    callerSession: 'root-session',
    callerLineage: ['root-session'],
    targets: [reachable('R-1'), { runId: 'R-2', reachable: false, hit: null, family: { conflicts: [], comparable: 0 } }],
  })
  assert.equal(unreachable.code, 'E_USAGE')
  assert.match(unreachable.message, /目标 run R-2 既不活跃、也未提供账本/)
  assert.deepEqual(unreachable.details, { targetRunIds: ['R-2'] })

  const selfAssigned = evaluateAuditRegistration({
    request,
    authorizationKnown: true,
    callerSession: 'sess:gc#1',
    callerLineage: ['sess:gc#1', 'sess:s1#1'],
    targets: [reachable('R-1'), reachable('R-2', { hit, family: { conflicts, comparable: 1 } })],
  })
  assert.equal(selfAssigned.code, 'E_AUDIT_SELF_ASSIGN', '自派先于异族')
  assert.match(selfAssigned.message, /调用方会话 sess:gc#1 属于目标 run R-2 的会话子树（节点 s1#1 的会话 sess:s1#1）/)
  assert.deepEqual(selfAssigned.details, {
    runId: 'R-2',
    targetRunIds: ['R-1', 'R-2'],
    callerSession: 'sess:gc#1',
    callerLineage: ['sess:gc#1', 'sess:s1#1'],
    sessionId: 'sess:s1#1',
    nodeId: 's1',
    attempt: 1,
  })

  const sameFamily = evaluateAuditRegistration({
    request,
    authorizationKnown: true,
    callerSession: 'root-session',
    callerLineage: ['root-session'],
    targets: [reachable('R-1'), reachable('R-2', { family: { conflicts, comparable: 1 } })],
  })
  assert.equal(sameFamily.code, 'E_AUDIT_NOT_HETEROGENEOUS')
  assert.match(sameFamily.message, /审计者（glm \/ zhipu）与目标 run R-2 的节点会话同模型族（sess:b#1）/)
  assert.deepEqual(sameFamily.details, { runId: 'R-2', modelFamily: 'glm', provider: 'zhipu', conflicts })

  const distinct = evaluateAuditRegistration({
    request,
    authorizationKnown: true,
    callerSession: 'root-session',
    callerLineage: ['root-session'],
    targets: [reachable('R-1', { family: { conflicts: [], comparable: 2 } }), reachable('R-2', { family: { conflicts: [], comparable: 1 } })],
  })
  assert.deepEqual(distinct, { ok: true, modelFamilyCheck: { verdict: 'DISTINCT', compared: 3 } }, '有可比会话且无冲突 = DISTINCT（合计）')
  const unverified = evaluateAuditRegistration({
    request,
    authorizationKnown: true,
    callerSession: 'root-session',
    callerLineage: ['root-session'],
    targets: [reachable('R-1')],
  })
  assert.deepEqual(unverified, { ok: true, modelFamilyCheck: { verdict: 'UNVERIFIED', compared: 0 } }, '无可比会话 = UNVERIFIED，不拒')
})

// ---------------------------------------------------------------- B 引擎

t('[U-32 负] 被审 run 的直接节点会话自派审计 → E_AUDIT_SELF_ASSIGN，零写入、被审 run 不受影响', async () => {
  const ledger = memoryLedger()
  const live = await atHold('R-SELF-1', { extra: { auditLedger: ledger } })
  try {
    live.engine.registerAuditAuthorization(AUTH_ID, { by: 'lead' })
    const before = journalSize(live.run)
    const outcome = await capture(live.engine.openAudit(baseRequest(['R-SELF-1'], { callerSessionId: 'sess:s1#1' })))
    assert.equal(outcome.ok, false)
    assert.ok(outcome.error instanceof FlowError)
    assert.equal(outcome.error.code, 'E_AUDIT_SELF_ASSIGN')
    assert.match(outcome.error.message, /审计自派被拒：调用方会话 sess:s1#1 属于目标 run R-SELF-1 的会话子树（节点 s1#1 的会话 sess:s1#1）/)
    assert.deepEqual(
      {
        runId: outcome.error.details.runId,
        sessionId: outcome.error.details.sessionId,
        nodeId: outcome.error.details.nodeId,
        attempt: outcome.error.details.attempt,
      },
      { runId: 'R-SELF-1', sessionId: 'sess:s1#1', nodeId: 's1', attempt: 1 },
    )
    assert.equal(ledger.writes.length, 0, '拒绝 = 独立审计账本零写入')
    assert.deepEqual(live.engine.auditsOfTarget('R-SELF-1'), [], '登记表零登记')
    assert.equal(journalSize(live.run), before, '被审 run 的 journal 不因审计登记增长')
    assert.equal(live.engine.runRegistry.has('R-SELF-1'), true, '被审 run 仍在跑（未取消）')
  } finally {
    releaseHolds(live.executor)
    const result = await within(live.running, 10_000, '被审 run 收口')
    assert.equal(result.status, 'succeeded')
  }
})

t('[U-32 负] 孙会话（subagent → subagent）经血缘上溯仍属目标 run 子树 → 拒；命中环 = 节点会话', async () => {
  const ledger = memoryLedger()
  const live = await atHold('R-SELF-2', { extra: { auditLedger: ledger } })
  try {
    live.engine.registerAuditAuthorization(AUTH_ID, { by: 'lead' })
    const outcome = await capture(
      live.engine.openAudit(
        baseRequest(['R-SELF-2'], { callerSessionId: 'sess:grandchild#1', callerLineage: ['sess:grandchild#1', 'sess:child#1', 'sess:s1#1'] }),
      ),
    )
    assert.equal(outcome.ok, false)
    assert.equal(outcome.error.code, 'E_AUDIT_SELF_ASSIGN')
    assert.equal(outcome.error.details.sessionId, 'sess:s1#1', '命中的是血缘上的节点会话，不是孙会话自身')
    assert.equal(outcome.error.details.callerSession, 'sess:grandchild#1')
    assert.deepEqual(outcome.error.details.callerLineage, ['sess:grandchild#1', 'sess:child#1', 'sess:s1#1'])
    assert.equal(ledger.writes.length, 0)
  } finally {
    releaseHolds(live.executor)
    await within(live.running, 10_000, '被审 run 收口')
  }
})

t('[U-32 正] 根会话发起 → 独立审计账本落 audit/session/registered 后进登记表；只读 grant 指向目标 run', async () => {
  const ledger = memoryLedger()
  const live = await atHold('R-AUD-OK', { extra: { auditLedger: ledger } })
  try {
    const registered = live.engine.registerAuditAuthorization(AUTH_ID, { by: 'lead', note: 'P0 首次独立审计' })
    assert.equal(registered.registeredAt, 0, '授权登记时间取引擎时钟')
    const before = journalSize(live.run)
    const result = await live.engine.openAudit({
      ...baseRequest(['R-AUD-OK']),
      reason: 'P0 出口审计',
    })
    assert.match(result.auditId, /^aud1-[0-9a-f]{32}$/)
    assert.equal(result.auditor, 'auditor:glm-4.6')
    assert.equal(result.authorizedBy, AUTH_ID)
    assert.equal(result.modelFamily, 'glm')
    assert.equal(result.provider, 'zhipu')
    assert.equal(result.model, 'glm-4.6')
    assert.deepEqual(result.targetRunIds, ['R-AUD-OK'])
    assert.equal(result.preset, 'audit-readonly+report-sandbox')
    assert.equal(result.registeredAt, 0)
    assert.equal(result.reason, 'P0 出口审计')
    assert.equal(result.callerSession, 'root-session')
    assert.deepEqual(result.callerLineage, ['root-session'])
    assert.deepEqual(result.modelFamilyCheck, { verdict: 'UNVERIFIED', compared: 0 }, '在跑会话未报实测路由 → 无可比会话')
    assert.deepEqual(result.readonlyRunIds, ['R-AUD-OK'])
    assert.deepEqual(result.entryRef, { seq: 1, hash: 'ledger-hash-1' })

    assert.equal(ledger.writes.length, 1)
    assert.equal(ledger.writes[0].event, AUDIT_LEDGER_EVENTS.SESSION_REGISTERED)
    assert.equal(ledger.writes[0].event, 'audit/session/registered')
    assert.deepEqual(Object.keys(ledger.writes[0].payload), REGISTERED_KEYS, '账本载荷 = docs/20 §5.4 八字段 + 追溯字段')
    assert.deepEqual(ledger.writes[0].payload.targetRunIds, ['R-AUD-OK'])
    assert.equal(ledger.writes[0].payload.auditId, result.auditId)
    assert.equal(ledger.writes[0].payload.callerSession, 'root-session')

    // 读面 + 只读 grant（来源 = 登记表）
    assert.equal(live.engine.auditOf(result.auditId).auditId, result.auditId)
    assert.equal(live.engine.auditOf('aud1-missing'), null)
    assert.deepEqual(
      live.engine.auditsOfTarget('R-AUD-OK').map((item) => item.auditId),
      [result.auditId],
    )
    assert.deepEqual(live.engine.auditsOfTarget('R-OTHER'), [])
    assert.deepEqual(live.engine.auditRegistry.grantsOf(result.auditId), { auditId: result.auditId, mode: 'readonly', runIds: ['R-AUD-OK'] })
    assert.equal(live.engine.auditRegistry.grantsOf('aud1-missing'), null)

    // 审计登记不写被审 run 的 journal；引擎 journal 从不出现 audit/* 事件
    assert.equal(journalSize(live.run), before)
    const events = new Set(live.run.journal.snapshot().map((entry) => entry.event))
    assert.equal(events.has('audit/session/registered'), false)
  } finally {
    releaseHolds(live.executor)
    const done = await within(live.running, 10_000, '被审 run 收口')
    assert.equal(done.status, 'succeeded')
  }
})

t('[越权] authorizedBy 未预先登记 / 已撤销 → E_AUDIT_SELF_ASSIGN，零写入；重新登记后放行', async () => {
  const ledger = memoryLedger()
  const live = await atHold('R-AUD-AUTH', { extra: { auditLedger: ledger } })
  try {
    const unknown = await capture(live.engine.openAudit(baseRequest(['R-AUD-AUTH'], { authorizedBy: 'auth-nobody' })))
    assert.equal(unknown.ok, false)
    assert.equal(unknown.error.code, 'E_AUDIT_SELF_ASSIGN')
    assert.match(unknown.error.message, /审计登记越权：authorizedBy "auth-nobody" 未预先登记/)
    assert.equal(ledger.writes.length, 0)

    live.engine.registerAuditAuthorization(AUTH_ID, { by: 'lead' })
    live.engine.revokeAuditAuthorization(AUTH_ID)
    const revoked = await capture(live.engine.openAudit(baseRequest(['R-AUD-AUTH'])))
    assert.equal(revoked.error.code, 'E_AUDIT_SELF_ASSIGN', '已撤销的授权不再有效')
    assert.equal(ledger.writes.length, 0)
    assert.deepEqual(live.engine.auditAuthorizations(), [], '授权读面只列有效授权')

    live.engine.registerAuditAuthorization(AUTH_ID, { by: 'lead' })
    assert.deepEqual(
      live.engine.auditAuthorizations().map((item) => [item.authorizationId, item.by]),
      [[AUTH_ID, 'lead']],
    )
    const allowed = await live.engine.openAudit(baseRequest(['R-AUD-AUTH']))
    assert.match(allowed.auditId, /^aud1-[0-9a-f]{32}$/)
    assert.equal(ledger.writes.length, 1)
  } finally {
    releaseHolds(live.executor)
    await within(live.running, 10_000, '被审 run 收口')
  }
})

t('[异族] 审计者与目标 run 节点会话同 provider → E_AUDIT_NOT_HETEROGENEOUS；异族通过且 DISTINCT', async () => {
  const ledger = memoryLedger()
  const live = await atHold('R-AUD-FAM', {
    executor: holdingExecutor('sess', { provider: 'deepseek', model: 'deepseek-v4-flash' }),
    extra: { auditLedger: ledger },
  })
  try {
    live.engine.registerAuditAuthorization(AUTH_ID, { by: 'lead' })
    const spawned = spawnedOf(live.run.journal.snapshot())
    assert.equal(spawned.length, 1)
    assert.equal(spawned[0].payload.provider, 'deepseek', '前置：dag 面 node/spawned 落实测路由（T-U31）')

    const same = await capture(live.engine.openAudit(baseRequest(['R-AUD-FAM'], { provider: 'deepseek', modelFamily: 'deepseek', model: 'deepseek-v4-pro' })))
    assert.equal(same.ok, false)
    assert.equal(same.error.code, 'E_AUDIT_NOT_HETEROGENEOUS')
    assert.match(same.error.message, /审计者（deepseek \/ deepseek）与目标 run R-AUD-FAM 的节点会话同模型族（sess:s1#1）/)
    assert.deepEqual(same.error.details, {
      runId: 'R-AUD-FAM',
      modelFamily: 'deepseek',
      provider: 'deepseek',
      conflicts: [{ sessionId: 'sess:s1#1', nodeId: 's1', attempt: 1, modelFamily: null, provider: 'deepseek' }],
    })
    assert.equal(ledger.writes.length, 0)

    const distinct = await live.engine.openAudit(baseRequest(['R-AUD-FAM']))
    assert.deepEqual(distinct.modelFamilyCheck, { verdict: 'DISTINCT', compared: 1 })
    assert.deepEqual(ledger.writes[0].payload.modelFamilyCheck, { verdict: 'DISTINCT', compared: 1 })
  } finally {
    releaseHolds(live.executor)
    await within(live.running, 10_000, '被审 run 收口')
  }
})

t('[挂起态目标] 被审 run 挂起在人工门（不在活跃索引）：无账本 → E_USAGE；给账本 → 已完成节点的会话仍构成会话子树（自派拒、异族放行）', async () => {
  const clock = new VirtualClock(0, { autoAdvance: false })
  const ledger = memoryLedger()
  const exec = quickExecutor()
  const engine = makeEngine(clock, { default: exec, session: exec }, { auditLedger: ledger })
  const run = makeRun(engine, gateThenEndDef('ure-audit-selfassign-suspended'), 'R-SUSPENDED')
  const result = await engine.run(run.compiled, runOptions(run, { approvalPort: pendingApprovalPort() }))
  assert.equal(result.status, 'suspended')
  assert.equal(engine.runRegistry.has('R-SUSPENDED'), false, '前置：挂起态 run 不占活跃登记')
  const records = run.journal.snapshot()
  assert.equal(verifyJournal(records).ok, true)
  assert.equal(spawnedOf(records).length, 1)

  engine.registerAuditAuthorization(AUTH_ID, { by: 'lead' })
  const noLedger = await capture(engine.openAudit(baseRequest(['R-SUSPENDED'])))
  assert.equal(noLedger.error.code, 'E_USAGE', '挂起态 run 与已收口 run 同样需要调用方给账本')
  assert.match(noLedger.error.message, /目标 run R-SUSPENDED 既不活跃、也未提供账本/)

  const ledgers = { 'R-SUSPENDED': records }
  const selfAssigned = await capture(engine.openAudit(baseRequest(['R-SUSPENDED'], { callerSessionId: 'sess:s1#1' }), { ledgers }))
  assert.equal(selfAssigned.error.code, 'E_AUDIT_SELF_ASSIGN')
  assert.equal(selfAssigned.error.details.nodeId, 's1', '命中的是挂起前已完成节点的会话')
  assert.equal(ledger.writes.length, 0, '被拒的登记不唤醒、不写入被审 run（挂起态保持）')

  const registered = await engine.openAudit(baseRequest(['R-SUSPENDED']), { ledgers })
  assert.deepEqual(registered.targetRunIds, ['R-SUSPENDED'])
  assert.equal(ledger.writes.length, 1)
  assert.equal(run.journal.snapshot().length, records.length, '审计登记不写被审 run 的 journal')
})

t('[幂等] 同一毫秒的同内容重复登记 → E_USAGE，独立审计账本不重复写、登记表不重复；内容不同 → 新登记', async () => {
  const ledger = memoryLedger()
  const live = await atHold('R-AUD-DUP', { extra: { auditLedger: ledger } })
  try {
    live.engine.registerAuditAuthorization(AUTH_ID, { by: 'lead' })
    const first = await live.engine.openAudit(baseRequest(['R-AUD-DUP']))
    assert.equal(ledger.writes.length, 1)

    const again = await capture(live.engine.openAudit(baseRequest(['R-AUD-DUP'])))
    assert.equal(again.ok, false)
    assert.equal(again.error.code, 'E_USAGE')
    assert.match(again.error.message, /审计登记 aud1-[0-9a-f]{32} 已存在/)
    assert.equal(again.error.details.auditId, first.auditId)
    assert.equal(ledger.writes.length, 1, '重复登记不写账本（账本前置查重）')
    assert.equal(live.engine.auditsOfTarget('R-AUD-DUP').length, 1)

    const other = await live.engine.openAudit(baseRequest(['R-AUD-DUP'], { reason: 'second look' }))
    assert.notEqual(other.auditId, first.auditId, '内容不同（理由不同）→ 不同 auditId')
    assert.equal(ledger.writes.length, 2)
    assert.equal(live.engine.auditsOfTarget('R-AUD-DUP').length, 2)
  } finally {
    releaseHolds(live.executor)
    await within(live.running, 10_000, '被审 run 收口')
  }
})

t('[已收口 run] 被审 run 不必活跃：无账本 → E_USAGE；给账本 → 由账本重建判定（自派仍拒、同族仍拒、异族通过）', async () => {
  const clock = new VirtualClock(0, { autoAdvance: false })
  const ledger = memoryLedger()
  const exec = quickExecutor({ provider: 'deepseek', model: 'deepseek-v4-flash' })
  const engine = makeEngine(clock, { default: exec, session: exec }, { auditLedger: ledger })
  const run = makeRun(engine, linearDef('ure-audit-selfassign-closed'), 'R-CLOSED')
  const result = await engine.run(run.compiled, runOptions(run))
  assert.equal(result.status, 'succeeded')
  const records = run.journal.snapshot()
  assert.equal(verifyJournal(records).ok, true)
  assert.equal(engine.runRegistry.has('R-CLOSED'), false, '前置：run 已收口')

  engine.registerAuditAuthorization(AUTH_ID, { by: 'lead' })
  const noLedger = await capture(engine.openAudit(baseRequest(['R-CLOSED'])))
  assert.equal(noLedger.error.code, 'E_USAGE')
  assert.match(noLedger.error.message, /目标 run R-CLOSED 既不活跃、也未提供账本/)
  assert.equal(ledger.writes.length, 0)

  const selfAssigned = await capture(
    engine.openAudit(baseRequest(['R-CLOSED'], { callerSessionId: 'sess:s1#1' }), { ledgers: { 'R-CLOSED': records } }),
  )
  assert.equal(selfAssigned.error.code, 'E_AUDIT_SELF_ASSIGN', '已收口 run 的节点会话仍是其会话子树（账本重建）')
  assert.equal(selfAssigned.error.details.sessionId, 'sess:s1#1')
  assert.equal(selfAssigned.error.details.nodeId, 's1')

  const sameFamily = await capture(
    engine.openAudit(baseRequest(['R-CLOSED'], { provider: 'deepseek', modelFamily: 'deepseek' }), { ledgers: { 'R-CLOSED': records } }),
  )
  assert.equal(sameFamily.error.code, 'E_AUDIT_NOT_HETEROGENEOUS')
  assert.equal(ledger.writes.length, 0)

  const distinct = await engine.openAudit(baseRequest(['R-CLOSED']), { ledgers: { 'R-CLOSED': records } })
  assert.deepEqual(distinct.modelFamilyCheck, { verdict: 'DISTINCT', compared: 1 })
  assert.equal(ledger.writes.length, 1)
  assert.equal(
    engine.runRegistry.subtreeOf('sess:s1#1', 'R-CLOSED', { entries: records, spawnedEvent: JOURNAL_EVENT.NODE_SPAWNED }).source,
    'ledger',
    '已收口 run 的会话子树判定来源 = 给入的账本',
  )
})

t('[账本校验] 给入的账本被篡改 / 混入他 run / 空数组 → 拒且零写入（不据未通过校验的账本做判定）', async () => {
  const clock = new VirtualClock(0, { autoAdvance: false })
  const ledger = memoryLedger()
  const exec = quickExecutor()
  const engine = makeEngine(clock, { default: exec, session: exec }, { auditLedger: ledger })
  const run = makeRun(engine, linearDef('ure-audit-selfassign-verify'), 'R-VERIFY')
  assert.equal((await engine.run(run.compiled, runOptions(run))).status, 'succeeded')
  const records = run.journal.snapshot()
  const spawnedSeq = spawnedOf(records)[0].seq
  engine.registerAuditAuthorization(AUTH_ID, { by: 'lead' })

  const tampered = records.map((entry) =>
    entry.event === JOURNAL_EVENT.NODE_SPAWNED ? { ...entry, payload: { ...entry.payload, sessionId: 'sess:hidden#9' } } : entry,
  )
  const broken = await capture(engine.openAudit(baseRequest(['R-VERIFY']), { ledgers: { 'R-VERIFY': tampered } }))
  assert.equal(broken.error.code, 'E_JOURNAL_CORRUPT')
  assert.match(broken.error.message, /目标 run R-VERIFY 的账本 hash 链校验失败（seq \d+：/)
  assert.equal(broken.error.details.firstBroken.seq, spawnedSeq, '断点 = 被改的那条 node/spawned')

  const foreign = await capture(engine.openAudit(baseRequest(['R-OTHER-TARGET']), { ledgers: { 'R-OTHER-TARGET': records } }))
  assert.equal(foreign.error.code, 'E_JOURNAL_CORRUPT')
  assert.match(foreign.error.message, /混入其它 run 的条目（entry\.run 不一致）/)

  const empty = await capture(engine.openAudit(baseRequest(['R-VERIFY']), { ledgers: { 'R-VERIFY': [] } }))
  assert.equal(empty.error.code, 'E_USAGE')
  assert.match(empty.error.message, /账本必须是非空条目数组/)
  const notArray = await capture(engine.openAudit(baseRequest(['R-VERIFY']), { ledgers: { 'R-VERIFY': 'nope' } }))
  assert.equal(notArray.error.code, 'E_USAGE')
  assert.equal(ledger.writes.length, 0, '三类坏账本全部零写入')
  assert.deepEqual(engine.auditRegistry.list(), [])
})

t('[账本端口] 无端口 / append 抛错 / 返回非对象 → 不登记；构造期非法端口 → E_FLOW_CONFIG；调用可覆盖缺省端口', async () => {
  assert.throws(() => new FlowEngine({ auditLedger: { write() {} } }), (error) => error.code === 'E_FLOW_CONFIG' && /auditLedger 必须是带 append\(event, payload\) 的对象/.test(error.message))
  assert.throws(() => new FlowEngine({ auditLedger: [] }), (error) => error.code === 'E_FLOW_CONFIG')

  const noPort = await atHold('R-AUD-PORT')
  try {
    noPort.engine.registerAuditAuthorization(AUTH_ID, { by: 'lead' })
    const rejected = await capture(noPort.engine.openAudit(baseRequest(['R-AUD-PORT'])))
    assert.equal(rejected.error.code, 'E_USAGE')
    assert.match(rejected.error.message, /需要独立审计账本写入端口（auditLedger\.append）/)
    assert.deepEqual(noPort.engine.auditsOfTarget('R-AUD-PORT'), [])

    // 调用期端口覆盖缺省（无缺省 → 用调用给的）
    const override = memoryLedger()
    const viaOverride = await noPort.engine.openAudit(baseRequest(['R-AUD-PORT']), { auditLedger: override })
    assert.equal(override.writes.length, 1)
  } finally {
    releaseHolds(noPort.executor)
    await within(noPort.running, 10_000, '收口')
  }

  const defaultLedger = memoryLedger()
  const live = await atHold('R-AUD-PORT2', { extra: { auditLedger: defaultLedger } })
  try {
    live.engine.registerAuditAuthorization(AUTH_ID, { by: 'lead' })
    const throwing = { append: async () => { throw new Error('disk full') } }
    const failed = await capture(live.engine.openAudit(baseRequest(['R-AUD-PORT2']), { auditLedger: throwing }))
    assert.equal(failed.ok, false)
    assert.equal(failed.error.message, 'disk full', '账本写入抛错原样透出')
    assert.deepEqual(live.engine.auditsOfTarget('R-AUD-PORT2'), [], '写入失败不登记')

    const bogus = await capture(live.engine.openAudit(baseRequest(['R-AUD-PORT2']), { auditLedger: { append: async () => 42 } }))
    assert.equal(bogus.error.code, 'E_USAGE')
    assert.match(bogus.error.message, /auditLedger\.append 未返回条目引用/)
    assert.equal(defaultLedger.writes.length, 0, '覆盖端口生效：缺省端口未被写入')
    assert.deepEqual(live.engine.auditsOfTarget('R-AUD-PORT2'), [])

    const viaDefault = await live.engine.openAudit(baseRequest(['R-AUD-PORT2']))
    assert.equal(defaultLedger.writes.length, 1, '不覆盖 → 用构造期缺省端口')
    assert.equal(viaDefault.entryRef.seq, 1)
  } finally {
    releaseHolds(live.executor)
    await within(live.running, 10_000, '收口')
  }
})

t('[入参] 缺调用方身份 → E_USAGE（无身份不做登记）；身份非法沿用 T-U20 文案；选项闭集', async () => {
  const ledger = memoryLedger()
  const live = await atHold('R-AUD-INPUT', { extra: { auditLedger: ledger } })
  try {
    live.engine.registerAuditAuthorization(AUTH_ID, { by: 'lead' })
    const { callerSessionId: _dropped, ...anonymous } = baseRequest(['R-AUD-INPUT'])
    const noIdentity = await capture(live.engine.openAudit(anonymous))
    assert.equal(noIdentity.error.code, 'E_USAGE')
    assert.match(noIdentity.error.message, /必须提供调用方会话身份（callerSessionId \/ callerLineage）/)
    const lineageOnly = live.engine.openAudit(baseRequest(['R-AUD-INPUT'], { callerSessionId: undefined, callerLineage: ['root-session'] }))
    assert.equal((await capture(lineageOnly)).ok, true, '只给血缘也可以（索引 0 = 调用方自身）')
    assert.deepEqual(ledger.writes[0].payload.callerSession, 'root-session')

    const mismatched = await capture(live.engine.openAudit(baseRequest(['R-AUD-INPUT'], { callerLineage: ['sess:other#1'] })))
    assert.equal(mismatched.error.code, 'E_USAGE')
    assert.match(mismatched.error.message, /callerLineage\[0\] 必须等于 callerSessionId/)

    const badSession = await capture(live.engine.openAudit(baseRequest(['R-AUD-INPUT'], { callerSessionId: '' })))
    assert.equal(badSession.error.code, 'E_USAGE')
    const unknownOption = await capture(live.engine.openAudit(baseRequest(['R-AUD-INPUT']), { nope: 1 }))
    assert.equal(unknownOption.error.code, 'E_USAGE')
    assert.match(unknownOption.error.message, /未知选项 "nope"/)
    const badLedgers = await capture(live.engine.openAudit(baseRequest(['R-AUD-INPUT']), { ledgers: 'x' }))
    assert.equal(badLedgers.error.code, 'E_USAGE')
    const unknownField = await capture(live.engine.openAudit(baseRequest(['R-AUD-INPUT', 'R-AUD-INPUT'], { preset: 'root' })))
    assert.equal(unknownField.error.code, 'E_USAGE')
    assert.equal(ledger.writes.length, 1, '以上非法入参全部零写入')
  } finally {
    releaseHolds(live.executor)
    await within(live.running, 10_000, '收口')
  }
})

t('[多目标] 任一目标自派 / 同族即拒（定位到具体目标）；全部通过才登记，只读 grant 覆盖全部目标', async () => {
  const ledger = memoryLedger()
  const clock = new VirtualClock(0, { autoAdvance: false })
  const exec = holdingExecutor()
  const engine = makeEngine(clock, { default: exec, session: exec }, { auditLedger: ledger })
  const runA = makeRun(engine, linearDef('ure-audit-selfassign-multi-a', 'a1'), 'R-MULTI-A')
  const runB = makeRun(engine, linearDef('ure-audit-selfassign-multi-b', 'b1'), 'R-MULTI-B')
  const runningA = engine.run(runA.compiled, runOptions(runA))
  const runningB = engine.run(runB.compiled, runOptions(runB))
  await waitFor(() => spawnedOf(runA.journal.snapshot()).length >= 1 && spawnedOf(runB.journal.snapshot()).length >= 1, {
    timeoutMs: 10_000,
    label: '两个目标 run 各有 node/spawned',
  })
  try {
    engine.registerAuditAuthorization(AUTH_ID, { by: 'lead' })
    const secondTarget = await capture(engine.openAudit(baseRequest(['R-MULTI-A', 'R-MULTI-B'], { callerSessionId: 'sess:b1#1' })))
    assert.equal(secondTarget.error.code, 'E_AUDIT_SELF_ASSIGN')
    assert.equal(secondTarget.error.details.runId, 'R-MULTI-B', '定位到命中的那个目标')
    assert.deepEqual(secondTarget.error.details.targetRunIds, ['R-MULTI-A', 'R-MULTI-B'])
    assert.equal(ledger.writes.length, 0)

    const registered = await engine.openAudit(baseRequest(['R-MULTI-A', 'R-MULTI-B']))
    assert.deepEqual(registered.targetRunIds, ['R-MULTI-A', 'R-MULTI-B'])
    assert.deepEqual(engine.auditRegistry.grantsOf(registered.auditId).runIds, ['R-MULTI-A', 'R-MULTI-B'])
    assert.equal(engine.auditsOfTarget('R-MULTI-A').length, 1)
    assert.equal(engine.auditsOfTarget('R-MULTI-B').length, 1)
    assert.equal(ledger.writes.length, 1)

    // 其中一个目标不可达 → 整次拒（不部分登记）
    const partial = await capture(engine.openAudit(baseRequest(['R-MULTI-A', 'R-NOWHERE'])))
    assert.equal(partial.error.code, 'E_USAGE')
    assert.deepEqual(partial.error.details.targetRunIds, ['R-NOWHERE'])
    assert.equal(ledger.writes.length, 1)
  } finally {
    releaseHolds(exec)
    await within(runningA, 10_000, 'run A 收口')
    await within(runningB, 10_000, 'run B 收口')
  }
})

t('[flow 面目标] 登记面与引擎面无关：flow 面的 run 同样可被审、其节点会话同样构成会话子树', async () => {
  const ledger = memoryLedger()
  const live = await atHold('R-AUD-FLOW', { face: 'flow', extra: { auditLedger: ledger } })
  try {
    live.engine.registerAuditAuthorization(AUTH_ID, { by: 'lead' })
    const selfAssigned = await capture(live.engine.openAudit(baseRequest(['R-AUD-FLOW'], { callerSessionId: 'sess:s1#1' })))
    assert.equal(selfAssigned.error.code, 'E_AUDIT_SELF_ASSIGN')
    const registered = await live.engine.openAudit(baseRequest(['R-AUD-FLOW']))
    assert.equal(ledger.writes.length, 1)
    assert.deepEqual(registered.targetRunIds, ['R-AUD-FLOW'])
  } finally {
    releaseHolds(live.executor)
    await within(live.running, 10_000, '收口')
  }
})

t('[导出面] 控制面不进 index.js 导出面（registerAuditAuthorization / revokeAuditAuthorization / openAudit / auditOf / auditsOfTarget）', () => {
  const exported = new Set(Object.keys(indexModule))
  for (const name of ['registerAuditAuthorization', 'revokeAuditAuthorization', 'auditAuthorizations', 'openAudit', 'auditOf', 'auditsOfTarget']) {
    assert.equal(exported.has(name), false, `index.js 不得导出 ${name}`)
    assert.equal(typeof FlowEngine.prototype[name], 'function', `控制面挂在 FlowEngine 原型上`)
  }
  assert.equal(AUDIT_LEDGER_EVENTS.SESSION_REGISTERED, 'audit/session/registered')
  assert.equal(Object.values(JOURNAL_EVENT).includes('audit/session/registered'), false, 'audit/* 不是引擎 journal 事件')
})
