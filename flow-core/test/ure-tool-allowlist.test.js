// URE P0 · K-15 · T-U28 节点工具白名单（内核侧；U-29 / U-46 的内核件 + U-53 静态检查）。
// 口径（U-ADR-015 `docs/18` §10 / §6「节点工具白名单」/ `docs/20` AI-12 / `docs/19` §4.1 T-U28-K）：
//   - **计算点** = 根 run `run/created` 时由根 `grants`（扁平闭集字符串数组，无通配）派生 `toolsAllowed[]`：
//     规范闭包（去重、字典序）− 拒绝表（`dag_*`/`flow_*`/`tree_*` 前缀 + 问人 / 外部发送 / 跨树消息 / 自交接 / 定时任务
//     具名工具 + 控制面类 decide/answer/publish/applySettlement/dag_resume/audit_register）。**拒绝表恒优先**：显式 grant 换不来被拒工具；
//   - **强制点 ①**（内核件）= 派生白名单经执行器 `ctx.toolsAllowed` 交给桥做启动前 preset 裁剪（裁剪本体归插件侧 T-U28-P）；
//   - **强制点 ②** = 引擎控制面 `authorizeToolCall(runId, { tool, callerPath, sessionId })`：不在白名单 → 拒绝并落
//     `tool/rejected{tool, callerPath, reason}`（放行不留痕）；不进 `index.js` 导出面、不进模型工具面；
//   - 根作用域 `grants` = 同一派生白名单（作用域内任何子层都不可能经 ⊆ 规则重新拿到被拒工具）；resume 从账本还原并**重新派生**；
//   - engineFace 隔离（`docs/19` §4）：新语义仅 `dag` 面；`flow` 面两者恒 null、不拦截（M1 行为不变）；
//   - dag 面未声明 = 空闭集（fail-closed）；`grants` 非法（非数组 / 非法工具名 / 通配 / 与旧选项并给）→ `E_USAGE`，零副作用。
import assert from 'node:assert/strict'
import test from 'node:test'

import { FlowEngine, JOURNAL_EVENT, createMemoryJournal, validateFlowDefinition, validateLedgerPathOrder, verifyJournal } from '../index.js'
import { VirtualClock } from '../src/clock.js'
import { AUDIT_EVENTS } from '../src/engine.js'
import { auditCommonFields } from '../src/audit-fields.js'
import {
  CONTROL_PLANE_TOOL_NAMES,
  DENIAL_RULES,
  DENIED_TOOL_NAMES,
  DENIED_TOOL_PREFIXES,
  TOOL_CALL_REJECTION_REASONS,
  TOOL_NAME_PATTERN,
  allowlistDigest,
  auditNodeToolAllowlist,
  denialRuleOf,
  deriveToolsAllowed,
  isDeniedTool,
  isToolAllowed,
  normalizeGrantClosure,
  normalizeLegacyToolList,
} from '../src/tool-allowlist.js'
import { allot } from '../src/scope.js'
import { ControlledExecutor, entriesOf, flowDef, sessionNode, waitFor } from './m1-helpers.mjs'
// URE/T-U31：dag 面每条事件带通用审计字段——整份 payload 相等断言经该助手（剥离审计字段后比较业务键）。
import { assertPayloadWithAudit } from './ure-audit-helpers.mjs'

const t = (name, fn) => test(name, { timeout: 60_000 }, fn)

const AUDIT = { events: AUDIT_EVENTS }
const byEvent = (records, event) => entriesOf(records, event)

/** 根会话的完整授权闭包：可用工具 + 拒绝表全量（根会话自己持有被拒工具，节点会话只拿派生子集）。 */
const GRANTS_FULL = [
  'write_file',
  'read_file',
  'mcp__lark-kb__bitable_v1_app_create',
  'bash',
  'grep',
  'dag_run',
  'flow_run',
  'tree_plan',
  'dag_audit_open',
  'ask_user_question',
  'feishu_send',
  'send_message',
  'tree_send',
  'session_handoff',
  'schedule_create',
  'decide',
  'answer',
  'publish',
  'applySettlement',
  'dag_resume',
  'audit_register',
]
/** GRANTS_FULL 的派生白名单（规范闭包 = 去重 + 字典序，再剥离拒绝表）。 */
const ALLOWED_FULL = ['bash', 'grep', 'mcp__lark-kb__bitable_v1_app_create', 'read_file', 'write_file']

// ---------------------------------------------------------------- 夹具

/** start → s1 → end（一个节点会话）。 */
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

/** start → g（人工门）→ s1 → end（先挂起在门禁，resume 后 s1 才启动）。 */
function gateDef(id) {
  return flowDef({
    id,
    budgets: { maxNodes: 6 },
    nodes: [
      { id: 'start', type: 'start' },
      { id: 'g', type: 'human_gate', config: { prompt: '是否继续？', timeoutMs: 3_600_000 } },
      sessionNode('s1'),
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'g' },
      { from: 'g', to: 's1' },
      { from: 's1', to: 'end' },
    ],
  })
}

/** start → g（人工门）∥ s1（在跑会话）→ merge(join) → end——取消锚点用例需要「门禁等待 + 在跑会话」并存。 */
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

/** 在跑会话执行器：报会话 id 后挂起，直到被释放 / 取消；ctx 留存供断言（桥接通道）。 */
function holdingExecutor(seenCtx = []) {
  return new ControlledExecutor({
    behavior: async (args) => {
      seenCtx.push(args.ctx)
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

/** 预先 mint 好 approvalRef 的宿主通道端口（resume{gate} 用）。 */
function approvingPort(ref) {
  return {
    available: () => true,
    request: async () => ({ kind: 'pending', ref }),
    mint: () => {},
    verifyRef: ({ ref: asked }) => ({ valid: asked === ref, source: 'human', decision: 'approve' }),
  }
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

/** 跑到节点会话在跑（已报会话 id、挂起等待释放）。 */
async function atLiveSession(runId, options = {}) {
  const clock = new VirtualClock(0, { autoAdvance: false })
  const seenCtx = []
  const executor = holdingExecutor(seenCtx)
  const engine = makeEngine(clock, executor)
  const def = (options.def ?? linearDef)(`ure-tool-allowlist-${runId.toLowerCase()}`)
  const run = makeRun(engine, def, runId, options.face ?? 'dag')
  const running = engine.run(run.compiled, runOptions(run, { ...(options.runOptions ?? {}), approvalPort: options.approvalPort ?? pendingPort() }))
  await waitFor(() => byEvent(run.journal.snapshot(), JOURNAL_EVENT.NODE_SPAWNED).length >= 1 && seenCtx.length >= 1, {
    timeoutMs: 10_000,
    label: '节点会话在跑',
  })
  return { clock, executor, engine, run, running, ctx: seenCtx[seenCtx.length - 1] }
}

/** 释放全部挂起执行并等待收口。 */
async function finish(live) {
  for (const call of live.executor.calls) {
    if (call.mode === 'hold' && call.settledAt === null) {
      try {
        live.executor.release(call.nodeId, { output: { released: true } })
      } catch {
        // 已结束的调用：无需处理
      }
    }
  }
  return within(live.running, 10_000, `${live.run.runId} 收口`)
}

function createdPayload(records) {
  const created = byEvent(records, JOURNAL_EVENT.RUN_CREATED)[0]
  assert.ok(created, 'run/created 存在')
  return created.payload
}

function assertLedgerIntact(records, label) {
  assert.equal(verifyJournal(records).ok, true, `${label}：hash 链完整`)
  assert.equal(validateLedgerPathOrder(records).ok, true, `${label}：路径序合规`)
}

const isUsage = (pattern) => (error) => error?.code === 'E_USAGE' && pattern.test(error.message)

// ---------------------------------------------------------------- A. 纯函数：拒绝表与派生

t('[U-53] 拒绝表闭集 = 单编排根前缀 + 默认排除具名工具 + 控制面类；普通工具不命中', () => {
  assert.deepEqual([...DENIED_TOOL_PREFIXES], ['dag_', 'flow_', 'tree_'])
  assert.deepEqual([...DENIED_TOOL_NAMES], ['ask_user_question', 'feishu_send', 'send_message', 'tree_send', 'session_handoff', 'schedule_create'])
  assert.deepEqual([...CONTROL_PLANE_TOOL_NAMES], ['decide', 'answer', 'publish', 'applySettlement', 'dag_resume', 'audit_register'])
  assert.deepEqual([...DENIAL_RULES], ['prefix', 'denied-name', 'control-plane'])
  assert.deepEqual([...TOOL_CALL_REJECTION_REASONS], ['not-in-allowlist', 'caller-not-in-run', 'run-not-active'])
  for (const tool of GRANTS_FULL) {
    if (ALLOWED_FULL.includes(tool)) continue
    assert.equal(isDeniedTool(tool), true, `${tool} 必须被拒`)
  }
  assert.deepEqual(denialRuleOf('dag_run'), { rule: 'prefix', matched: 'dag_' })
  assert.deepEqual(denialRuleOf('tree_send'), { rule: 'prefix', matched: 'tree_' }, '前缀规则先于具名（同一工具只归一条规则）')
  assert.deepEqual(denialRuleOf('ask_user_question'), { rule: 'denied-name', matched: 'ask_user_question' })
  assert.deepEqual(denialRuleOf('applySettlement'), { rule: 'control-plane', matched: 'applySettlement' })
  for (const tool of ALLOWED_FULL) assert.equal(denialRuleOf(tool), null, `${tool} 不在拒绝表`)
  for (const bad of ['', null, undefined, 42, {}]) assert.equal(denialRuleOf(bad), null)
})

t('normalizeGrantClosure：严格闭包（非法项 → E_USAGE，不静默）；去重 + 字典序', () => {
  assert.deepEqual(normalizeGrantClosure(['write_file', 'read_file', 'write_file', 'bash']), ['bash', 'read_file', 'write_file'])
  assert.deepEqual(normalizeGrantClosure([]), [])
  assert.throws(() => normalizeGrantClosure('read_file'), isUsage(/grants 必须是字符串数组/))
  assert.throws(() => normalizeGrantClosure(null), isUsage(/grants 必须是字符串数组/))
  const index = GRANTS_FULL.indexOf('write_file')
  for (const [item, label] of [
    [42, '非字符串'],
    ['', '空串'],
    ['read file', '含空白'],
    ['* ', '通配符加空白'],
  ]) {
    assert.throws(() => normalizeGrantClosure(['write_file', item]), (error) => isUsage(/grants\[1\] 非法/)(error), label)
  }
  for (const item of ['*', 'dag_*', 'read_?ile']) {
    assert.throws(
      () => normalizeGrantClosure([...GRANTS_FULL.slice(0, index), item]),
      (error) => isUsage(/闭集、无通配——U-ADR-015/)(error),
      `通配符 ${item} 必须被拒且点名「闭集、无通配」`,
    )
  }
  assert.equal(TOOL_NAME_PATTERN.test('mcp__lark-kb__bitable_v1_app_create'), true, 'MCP 工具名合法')
  assert.equal(TOOL_NAME_PATTERN.test('flow.status:read-1'), true, '点 / 冒号 / 连字符 合法')
})

t('normalizeLegacyToolList：保留 T-U02 宽容口径（非字符串 / 空项静默丢弃）；通配符 → E_USAGE', () => {
  assert.deepEqual(normalizeLegacyToolList(['read_file', '', 42, 'write_file']), ['read_file', 'write_file'])
  assert.deepEqual(normalizeLegacyToolList(['b', 'a', 'b', null, undefined, {}, 'a b']), ['b', 'a'])
  assert.deepEqual(normalizeLegacyToolList('not-an-array'), [])
  assert.throws(() => normalizeLegacyToolList(['read_file', '*']), isUsage(/toolsAllowed\[1\] 非法.*闭集、无通配/))
})

t('deriveToolsAllowed：由 grants 派生（剥离拒绝表）；未声明 → null；grants 与 toolsAllowed 并给 → E_USAGE', () => {
  const derived = deriveToolsAllowed({ grants: GRANTS_FULL })
  assert.deepEqual(derived.grants, [...GRANTS_FULL].sort())
  assert.deepEqual(derived.toolsAllowed, ALLOWED_FULL)
  assert.deepEqual(
    [...derived.excluded].sort(),
    GRANTS_FULL.filter((tool) => !ALLOWED_FULL.includes(tool)).sort(),
  )
  assert.equal(deriveToolsAllowed({}), null)
  assert.equal(deriveToolsAllowed({ grants: undefined, toolsAllowed: null }), null)
  assert.throws(() => deriveToolsAllowed({ grants: ['read_file'], toolsAllowed: ['read_file'] }), isUsage(/不得同时提供/))
  assert.throws(() => deriveToolsAllowed(null), isUsage(/入参必须是对象/))
  // 拒绝表恒优先：整份闭包都是被拒工具 → 空白名单（不是 null）
  assert.deepEqual(deriveToolsAllowed({ grants: ['dag_run', 'ask_user_question', 'decide'] }), {
    grants: ['ask_user_question', 'dag_run', 'decide'],
    toolsAllowed: [],
    excluded: ['ask_user_question', 'dag_run', 'decide'],
  })
})

t('isToolAllowed：精确匹配（大小写敏感）；未声明 / 非法入参一律不放行（fail-closed）', () => {
  assert.equal(isToolAllowed(ALLOWED_FULL, 'read_file'), true)
  assert.equal(isToolAllowed(ALLOWED_FULL, 'READ_FILE'), false, '大小写敏感')
  assert.equal(isToolAllowed(ALLOWED_FULL, 'read_file '), false, '不做 trim')
  assert.equal(isToolAllowed(ALLOWED_FULL, 'dag_run'), false)
  assert.equal(isToolAllowed([], 'read_file'), false)
  assert.equal(isToolAllowed(null, 'read_file'), false, '未声明不放行')
  assert.equal(isToolAllowed(undefined, 'read_file'), false)
  assert.equal(isToolAllowed(ALLOWED_FULL, 42), false)
})

t('U-53 静态检查 auditNodeToolAllowlist + 快照哈希 allowlistDigest（AI-12）', () => {
  assert.deepEqual(auditNodeToolAllowlist(ALLOWED_FULL), { ok: true, count: ALLOWED_FULL.length, violations: [] })
  assert.deepEqual(auditNodeToolAllowlist([]), { ok: true, count: 0, violations: [] })
  assert.deepEqual(auditNodeToolAllowlist(null), { ok: true, count: 0, violations: [] })
  assert.deepEqual(auditNodeToolAllowlist(['read_file', 'dag_run', 'decide', 'ask_user_question']), {
    ok: false,
    count: 4,
    violations: [
      { tool: 'dag_run', rule: 'prefix', matched: 'dag_' },
      { tool: 'decide', rule: 'control-plane', matched: 'decide' },
      { tool: 'ask_user_question', rule: 'denied-name', matched: 'ask_user_question' },
    ],
  })
  assert.equal(auditNodeToolAllowlist([...GRANTS_FULL].sort()).ok, false, '未派生的原始闭包通不过静态检查（U-53 红的形态）')
  const digest = allowlistDigest(ALLOWED_FULL)
  assert.match(digest, /^tal1-sha256:[0-9a-f]{64}$/, '`tal1-` + `util.js` `sha256Hex`（带 `sha256:` 前缀，与 art1-/vfy1- 同约定）')
  assert.equal(allowlistDigest([...ALLOWED_FULL]), digest, '内容相同 → 哈希相同')
  assert.notEqual(allowlistDigest([...ALLOWED_FULL, 'extra_tool']), digest)
  assert.notEqual(allowlistDigest([...ALLOWED_FULL].reverse()), digest, '顺序是快照的一部分（规范闭包已定序）')
  assert.match(allowlistDigest([]), /^tal1-sha256:[0-9a-f]{64}$/)
  assert.equal(allowlistDigest(null), allowlistDigest([]))
})

// ---------------------------------------------------------------- B. run 入口：grants 派生与落账

t('[U-53] dag 面：run/created.payload.grants = 规范闭包、toolsAllowed = 派生白名单（拒绝表全量剥离，静态检查零违例）', async () => {
  const live = await atLiveSession('R-U28-DERIVE', { runOptions: { grants: GRANTS_FULL } })
  const result = await finish(live)
  assert.equal(result.status, 'succeeded')
  const records = live.run.journal.snapshot()
  const payload = createdPayload(records)
  assert.equal(payload.engineFace, 'dag')
  assert.deepEqual(payload.grants, [...GRANTS_FULL].sort(), 'grants 原样入账（规范闭包：被拒工具保留在闭包里，供审计重算）')
  assert.deepEqual(payload.toolsAllowed, ALLOWED_FULL, 'toolsAllowed = grants − 拒绝表')
  assert.deepEqual(deriveToolsAllowed({ grants: payload.grants }).toolsAllowed, payload.toolsAllowed, '审计读侧可由 grants 离线重算')
  assert.deepEqual(auditNodeToolAllowlist(payload.toolsAllowed).violations, [], 'U-53：节点工具面无控制面类 / 默认排除工具')
  assert.equal(byEvent(records, JOURNAL_EVENT.TOOL_REJECTED).length, 0, '派生阶段不落 tool/rejected（剥离不是「拒绝一次调用」）')
  assertLedgerIntact(records, '派生 run')
  assert.equal(auditCommonFields(records, AUDIT).ok, true, '全账本通用审计字段合规')
})

t('dag 面：旧选项 toolsAllowed 显式列表 = 授权闭包（保留 T-U02 宽容过滤）；拒绝表同样剥离', async () => {
  const live = await atLiveSession('R-U28-LEGACY', {
    runOptions: { toolsAllowed: ['write_file', '', 42, 'dag_run', 'read_file', 'read_file', 'ask_user_question'] },
  })
  await finish(live)
  const payload = createdPayload(live.run.journal.snapshot())
  assert.deepEqual(payload.grants, ['ask_user_question', 'dag_run', 'read_file', 'write_file'], '规范闭包 = 宽容过滤后的去重 + 字典序')
  assert.deepEqual(payload.toolsAllowed, ['read_file', 'write_file'])
  assert.deepEqual(live.ctx.toolsAllowed, ['read_file', 'write_file'])
})

t('dag 面：未声明 → 空闭集（grants [] / toolsAllowed []，fail-closed）；flow 面：两者恒 null、grants 被忽略、不拦截', async () => {
  const dag = await atLiveSession('R-U28-UNDECLARED')
  await finish(dag)
  const dagPayload = createdPayload(dag.run.journal.snapshot())
  assert.deepEqual(dagPayload.grants, [])
  assert.deepEqual(dagPayload.toolsAllowed, [])
  assert.deepEqual(dag.ctx.toolsAllowed, [], '桥拿到空表 → 子会话零工具')
  assert.equal(isToolAllowed(dag.ctx.toolsAllowed, 'read_file'), false)

  const flow = await atLiveSession('R-U28-FLOWFACE', { face: 'flow', runOptions: { grants: GRANTS_FULL } })
  const allowedOnFlow = flow.engine.authorizeToolCall(flow.run.runId, { tool: 'dag_run', sessionId: 'sess:s1#1' })
  assert.deepEqual(
    { allowed: allowedOnFlow.allowed, recorded: allowedOnFlow.recorded, reason: allowedOnFlow.reason, detail: allowedOnFlow.detail },
    { allowed: true, recorded: false, reason: null, detail: 'flow-face-passthrough' },
    'flow 面不裁剪：编排类工具调用也不拦（M1 行为）',
  )
  await finish(flow)
  const flowRecords = flow.run.journal.snapshot()
  const flowPayload = createdPayload(flowRecords)
  assert.equal(flowPayload.engineFace, 'flow')
  assert.equal(flowPayload.grants, null)
  assert.equal(flowPayload.toolsAllowed, null, 'flow 面：显式 grants 不被读取')
  assert.equal(flow.ctx.toolsAllowed, null)
  assert.equal(byEvent(flowRecords, JOURNAL_EVENT.TOOL_REJECTED).length, 0, 'flow 面零 tool/rejected')
  for (const entry of flowRecords) {
    if (entry.event === JOURNAL_EVENT.RUN_CREATED) continue
    assert.equal('path' in entry.payload, false, `${entry.event} 不应带 path（flow 面账本形状不变）`)
  }
})

t('grants 非法 → E_USAGE 零副作用（不建账本、不登记 run；取锁前拒绝）', async () => {
  const clock = new VirtualClock(0, { autoAdvance: false })
  const executor = new ControlledExecutor()
  const engine = makeEngine(clock, executor)
  const cases = [
    ['非数组', 'read_file', /grants 必须是字符串数组/],
    ['非字符串项', ['read_file', 42], /grants\[1\] 非法.*42/],
    ['空串', ['read_file', ''], /grants\[1\] 非法/],
    ['含空白', ['read file'], /grants\[0\] 非法/],
    ['通配符 *', ['read_file', '*'], /闭集、无通配/],
    ['通配符 前缀模式', ['dag_*'], /闭集、无通配/],
  ]
  for (const [label, grants, pattern] of cases) {
    const run = makeRun(engine, linearDef('ure-tool-allowlist-invalid'), 'R-U28-INVALID')
    await assert.rejects(engine.run(run.compiled, runOptions(run, { grants })), isUsage(pattern), label)
    assert.equal(run.journal.snapshot().length, 0, `${label}：零账本条目`)
    assert.equal(engine.runRegistry.has(run.runId), false, `${label}：run 未登记`)
    assert.equal(engine.liveContexts.has(run.runId), false, `${label}：无运行上下文`)
  }
  const both = makeRun(engine, linearDef('ure-tool-allowlist-invalid'), 'R-U28-INVALID')
  await assert.rejects(
    engine.run(both.compiled, runOptions(both, { grants: ['read_file'], toolsAllowed: ['read_file'] })),
    isUsage(/不得同时提供/),
    'grants 与 toolsAllowed 并给',
  )
  const legacyWildcard = makeRun(engine, linearDef('ure-tool-allowlist-invalid'), 'R-U28-INVALID')
  await assert.rejects(engine.run(legacyWildcard.compiled, runOptions(legacyWildcard, { toolsAllowed: ['read_file', '*'] })), isUsage(/闭集、无通配/), '旧选项通配符')
  assert.equal(legacyWildcard.journal.snapshot().length, 0)
  assert.equal(executor.calls.length, 0, '没有任何节点会话被启动')
})

t('强制点 ①（内核件）：执行器 ctx.toolsAllowed = 派生白名单；根作用域 grants = 同一白名单', async () => {
  const live = await atLiveSession('R-U28-CTX', { runOptions: { grants: GRANTS_FULL } })
  assert.deepEqual(live.ctx.toolsAllowed, ALLOWED_FULL, '桥据此在子会话启动前裁剪 preset')
  assert.deepEqual(live.engine.liveContexts.get(live.run.runId).scope.grants, ALLOWED_FULL, '根作用域 grants 不含被拒工具')
  // 根作用域是子层 grants 的上界：子层申请被拒工具必被拒（闭集子集规则 T-U16）。
  const scope = live.engine.liveContexts.get(live.run.runId).scope
  // 根作用域是子层 grants 的上界：子层申请被拒工具必被拒（闭集子集规则 T-U16）。
  assert.throws(
    () => allot(scope, { planId: 'p-denied', now: live.clock.now(), grants: ['ask_user_question'] }),
    (error) => error?.code === 'E_PERM_DENIED' && error?.details?.grant === 'ask_user_question',
    '子计划拿不到根 grants 里有、但被拒绝表剥离的工具',
  )
  const granted = allot(scope, { planId: 'p-ok', now: live.clock.now(), grants: ['read_file'] })
  assert.deepEqual(granted.child.grants, ['read_file'])
  await finish(live)
})

// ---------------------------------------------------------------- C. 强制点 ②：引擎拦截

t('[强制点②] authorizeToolCall：白名单内放行不留痕；不在白名单 → 拒绝并落 tool/rejected{tool, callerPath, reason}（actor = 发起调用的节点会话）', async () => {
  const live = await atLiveSession('R-U28-AUTHZ', { runOptions: { grants: GRANTS_FULL } })
  const { engine, run } = live
  const allowed = engine.authorizeToolCall(run.runId, { tool: 'read_file', sessionId: 'sess:s1#1' })
  assert.deepEqual(allowed, {
    runId: run.runId,
    tool: 'read_file',
    callerPath: '/',
    sessionId: 'sess:s1#1',
    allowed: true,
    reason: null,
    recorded: false,
    detail: null,
    entryRef: null,
    nodeId: null,
    attempt: null,
  })
  assert.equal(byEvent(run.journal.snapshot(), JOURNAL_EVENT.TOOL_REJECTED).length, 0, '放行不留痕')

  const verdicts = []
  for (const tool of ['ask_user_question', 'dag_run', 'applySettlement', 'tree_send', 'READ_FILE']) {
    const denied = engine.authorizeToolCall(run.runId, { tool, callerPath: '/', sessionId: 'sess:s1#1' })
    verdicts.push(denied)
    assert.equal(denied.allowed, false, `${tool} 必须被拒`)
    assert.equal(denied.recorded, true)
    assert.equal(denied.reason, 'not-in-allowlist')
    assert.equal(denied.detail, null)
    assert.deepEqual(denied.nodeId, 's1')
    assert.equal(denied.attempt, 1)
    assert.deepEqual(Object.keys(denied.entryRef).sort(), ['eventHash', 'runId', 'seq'])
    assert.equal(denied.entryRef.runId, run.runId)
  }
  const records = run.journal.snapshot()
  const rejected = byEvent(records, JOURNAL_EVENT.TOOL_REJECTED)
  assert.equal(rejected.length, 5)
  for (const entry of rejected) {
    assert.equal(entry.run, run.runId)
    assert.equal(entry.order.nodeId, 's1', '拒绝条目归属发起调用的节点会话所在节点')
    assert.equal(entry.order.attempt, 1)
    assert.deepEqual(entry.payload.actor, { kind: 'session', id: 'sess:s1#1' }, 'actor = 发起调用的节点会话')
    assert.equal(entry.payload.allowlistDigest, allowlistDigest(ALLOWED_FULL), '拒绝条目带当时生效白名单的快照哈希')
    assert.equal(entry.payload.callerPath, '/')
    assert.equal(entry.payload.reason, 'not-in-allowlist')
    assert.equal(entry.payload.sessionId, 'sess:s1#1')
  }
  assert.deepEqual(
    rejected.map((entry) => entry.payload.tool),
    ['ask_user_question', 'dag_run', 'applySettlement', 'tree_send', 'READ_FILE'],
  )
  assert.deepEqual(
    rejected.map((entry) => ({ eventHash: entry.hash, runId: entry.run, seq: entry.seq })),
    verdicts.map((verdict) => ({ ...verdict.entryRef })),
    '回执 entryRef 逐条指向账本里的拒绝条目',
  )
  assertLedgerIntact(records, '拦截 run')
  assert.equal(auditCommonFields(records, AUDIT).ok, true, 'tool/rejected 同样满足通用审计字段')
  const result = await finish(live)
  assert.equal(result.status, 'succeeded', '被拒的调用不影响 run（拒绝的是工具调用，不是节点）')
})

t('sessionId 不属于本 run → caller-not-in-run + tool/rejected（工具在白名单内也拒；归属为 run 级、actor = 引擎）', async () => {
  const live = await atLiveSession('R-U28-FOREIGN', { runOptions: { grants: ['read_file', 'write_file'] } })
  const verdict = live.engine.authorizeToolCall(live.run.runId, { tool: 'read_file', sessionId: 'sess:other#1' })
  assert.equal(verdict.allowed, false)
  assert.equal(verdict.reason, 'caller-not-in-run')
  assert.equal(verdict.recorded, true)
  assert.deepEqual({ nodeId: verdict.nodeId, attempt: verdict.attempt }, { nodeId: null, attempt: null })
  const rejected = byEvent(live.run.journal.snapshot(), JOURNAL_EVENT.TOOL_REJECTED)
  assert.equal(rejected.length, 1)
  assert.equal(rejected[0].order.nodeId, '', '无法归属到节点 → run 级')
  assert.equal(rejected[0].payload.actor.kind, 'engine')
  assertPayloadWithAudit(
    rejected[0].payload,
    { tool: 'read_file', callerPath: '/', reason: 'caller-not-in-run', sessionId: 'sess:other#1', allowlistDigest: allowlistDigest(['read_file', 'write_file']) },
    'caller-not-in-run 条目',
  )
  await finish(live)
})

t('血缘归属：节点 → subagent → 工具调用 仍归属到节点（actor = 发起调用的会话）；血缘全未命中 → caller-not-in-run', async () => {
  const live = await atLiveSession('R-U28-LINEAGE', { runOptions: { grants: GRANTS_FULL } })
  const { engine, run } = live
  // 孙会话发起的调用：血缘任一环（这里是 sess:s1#1）命中本 run 登记的节点会话 → 归属成立。
  const viaChild = engine.authorizeToolCall(run.runId, { tool: 'read_file', lineage: ['sess:grandchild#1', 'sess:sub#1', 'sess:s1#1'] })
  assert.deepEqual({ allowed: viaChild.allowed, recorded: viaChild.recorded, nodeId: viaChild.nodeId, attempt: viaChild.attempt }, { allowed: true, recorded: false, nodeId: null, attempt: null })
  assert.equal(viaChild.sessionId, 'sess:grandchild#1', '回执 sessionId = 发起调用的会话（血缘索引 0）')
  const deniedViaChild = engine.authorizeToolCall(run.runId, { tool: 'ask_user_question', lineage: ['sess:grandchild#1', 'sess:sub#1', 'sess:s1#1'] })
  assert.equal(deniedViaChild.allowed, false, '归属成立 ≠ 放行：被拒工具经孙会话调用同样被拒（UB-12「节点 → subagent → 必拒」的同一判定）')
  assert.equal(deniedViaChild.reason, 'not-in-allowlist')
  assert.deepEqual({ nodeId: deniedViaChild.nodeId, attempt: deniedViaChild.attempt }, { nodeId: 's1', attempt: 1 }, '归属到节点会话所在的节点')
  const foreign = engine.authorizeToolCall(run.runId, { tool: 'read_file', lineage: ['sess:outsider#1', 'sess:stranger#1'] })
  assert.deepEqual(
    { allowed: foreign.allowed, reason: foreign.reason, recorded: foreign.recorded },
    { allowed: false, reason: 'caller-not-in-run', recorded: true },
    '血缘全未命中：调用方声称与本 run 有关、账本不认',
  )
  const rejected = byEvent(run.journal.snapshot(), JOURNAL_EVENT.TOOL_REJECTED)
  assert.equal(rejected.length, 2)
  const attributed = rejected[0]
  assert.equal(attributed.order.nodeId, 's1')
  assert.equal(attributed.payload.sessionId, 'sess:grandchild#1')
  assert.deepEqual(attributed.payload.actor, { kind: 'session', id: 'sess:grandchild#1' }, 'actor = 发起调用的会话（归属经账本核实）')
  const unverified = rejected[1]
  assert.equal(unverified.order.nodeId, '', '未核实的归属不进 order')
  assert.equal(unverified.payload.sessionId, 'sess:outsider#1', '声称的会话 id 原样留痕')
  assert.deepEqual(unverified.payload.actor, { kind: 'engine', id: 'flow-core' }, '未核实的会话不作 actor（账本只认事实）')
  assert.equal(auditCommonFields(run.journal.snapshot(), AUDIT).ok, true)
  await finish(live)
})

t('不带 sessionId：仅按白名单裁决；拒绝条目 sessionId = null、actor = 引擎', async () => {
  const live = await atLiveSession('R-U28-NOSESSION', { runOptions: { grants: ['read_file'] } })
  assert.equal(live.engine.authorizeToolCall(live.run.runId, { tool: 'read_file' }).allowed, true)
  const verdict = live.engine.authorizeToolCall(live.run.runId, { tool: 'feishu_send' })
  assert.equal(verdict.allowed, false)
  assert.equal(verdict.reason, 'not-in-allowlist')
  assert.equal(verdict.sessionId, null)
  const rejected = byEvent(live.run.journal.snapshot(), JOURNAL_EVENT.TOOL_REJECTED)
  assert.equal(rejected.length, 1)
  assertPayloadWithAudit(
    rejected[0].payload,
    { tool: 'feishu_send', callerPath: '/', reason: 'not-in-allowlist', sessionId: null, allowlistDigest: allowlistDigest(['read_file']) },
    '无会话归属的拒绝条目',
  )
  assert.equal(rejected[0].order.nodeId, '')
  assert.equal(rejected[0].payload.actor.kind, 'engine')
  await finish(live)
})

t('run 不活跃（未知 / 已收口 / 已请求取消）→ 拒绝且零账本', async () => {
  const live = await atLiveSession('R-U28-INACTIVE', { runOptions: { grants: ['read_file'] } })
  const { engine, run } = live
  const unknown = engine.authorizeToolCall('R-U28-NOPE', { tool: 'read_file' })
  assert.deepEqual(
    { allowed: unknown.allowed, reason: unknown.reason, recorded: unknown.recorded, detail: unknown.detail, entryRef: unknown.entryRef },
    { allowed: false, reason: 'run-not-active', recorded: false, detail: 'not-registered', entryRef: null },
    '未知 runId：不放行（即使工具名合法）',
  )
  await finish(live)
  const ended = engine.authorizeToolCall(run.runId, { tool: 'read_file', sessionId: 'sess:s1#1' })
  assert.equal(ended.allowed, false, '已收口的 run：其会话不得继续调工具')
  assert.equal(ended.reason, 'run-not-active')
  assert.equal(ended.detail, 'not-registered')
  assert.equal(byEvent(run.journal.snapshot(), JOURNAL_EVENT.TOOL_REJECTED).length, 0, '不活跃不留痕')

  // 取消锚点之后（同一同步段内：cancelRun 同步落 cancel/requested，run 尚未收口）→ 拒绝且不留痕（AI-17 锚点后白名单）。
  const cancellingRun = makeRun(
    makeEngine(new VirtualClock(0, { autoAdvance: false }), holdingExecutor()),
    gateAndSessionDef('ure-tool-allowlist-r-u28-cancelling'),
    'R-U28-CANCELLING',
  )
  const engine2 = cancellingRun.engine
  const running = engine2.run(cancellingRun.compiled, runOptions(cancellingRun, { grants: ['read_file'], approvalPort: pendingPort() }))
  await waitFor(
    () => byEvent(cancellingRun.journal.snapshot(), JOURNAL_EVENT.GATE_OPENED).length === 1 && byEvent(cancellingRun.journal.snapshot(), JOURNAL_EVENT.NODE_SPAWNED).length === 1,
    { timeoutMs: 10_000, label: '人工门等待 + 在跑会话' },
  )
  engine2.cancelRun(cancellingRun.runId, { reason: 'anchor test' })
  const afterAnchor = engine2.authorizeToolCall(cancellingRun.runId, { tool: 'read_file', sessionId: 'sess:s1#1' })
  assert.equal(afterAnchor.allowed, false)
  assert.equal(afterAnchor.reason, 'run-not-active')
  assert.equal(afterAnchor.detail, 'cancel-requested')
  assert.equal(afterAnchor.recorded, false)
  const cancelled = await within(running, 10_000, '取消收口')
  assert.equal(cancelled.status, 'cancelled')
  const cancelledRecords = cancellingRun.journal.snapshot()
  assert.equal(byEvent(cancelledRecords, JOURNAL_EVENT.TOOL_REJECTED).length, 0, '取消锚点后零 tool/rejected')
  assert.equal(byEvent(cancelledRecords, JOURNAL_EVENT.CANCEL_REQUESTED).length, 1, '前提成立：锚点已落')
})

t('入参非法 → E_USAGE 零账本（runId / tool / callerPath 形状 / callerPath 越出 run 子树 / sessionId）', async () => {
  const live = await atLiveSession('R-U28-BADARGS', { runOptions: { grants: ['read_file'] } })
  const { engine, run } = live
  const before = run.journal.snapshot().length
  assert.throws(() => engine.authorizeToolCall('', { tool: 'read_file' }), isUsage(/runId 必须是非空字符串/))
  assert.throws(() => engine.authorizeToolCall(undefined, { tool: 'read_file' }), isUsage(/runId 必须是非空字符串/))
  assert.throws(() => engine.authorizeToolCall(run.runId, null), isUsage(/请求必须是对象/))
  assert.throws(() => engine.authorizeToolCall(run.runId, ['read_file']), isUsage(/请求必须是对象/))
  for (const tool of ['', undefined, 42, null]) {
    assert.throws(() => engine.authorizeToolCall(run.runId, { tool }), isUsage(/tool 必须是非空字符串/), `tool=${String(tool)}`)
  }
  for (const callerPath of ['/a/', 'a/b', '/a//b', '/a/../b', 7]) {
    assert.throws(() => engine.authorizeToolCall(run.runId, { tool: 'dag_run', callerPath }), isUsage(/callerPath 形状非法/), `callerPath=${String(callerPath)}`)
  }
  assert.throws(() => engine.authorizeToolCall(run.runId, { tool: 'read_file', sessionId: 42 }), isUsage(/callerSessionId 必须是非空字符串/), 'sessionId 非字符串')
  assert.throws(() => engine.authorizeToolCall(run.runId, { tool: 'read_file', sessionId: '' }), isUsage(/callerSessionId 必须是非空字符串/), 'sessionId 空串')
  assert.throws(
    () => engine.authorizeToolCall(run.runId, { tool: 'read_file', callerPath: '/other-plan' }),
    (error) => isUsage(/不是 run R-U28-BADARGS 账本中已知的计划路径/)(error) && error.details?.openPaths?.length === 0,
    '根 run 的 `/` 是全路径祖先：只判前缀会放行越界——归属必须以账本为据（P0 无子计划 → 只有 `/`）',
  )
  assert.throws(() => engine.authorizeToolCall(run.runId, { tool: 'read_file', sessionid: 'sess:s1#1' }), isUsage(/未知字段 sessionid/), '请求字段闭集')
  assert.throws(() => engine.authorizeToolCall(run.runId, { tool: 'read_file', lineage: 'sess:s1#1' }), isUsage(/callerLineage 必须是 1\.\.64 个非空字符串的数组/))
  assert.throws(() => engine.authorizeToolCall(run.runId, { tool: 'read_file', lineage: [] }), isUsage(/callerLineage 必须是 1\.\.64/))
  assert.throws(
    () => engine.authorizeToolCall(run.runId, { tool: 'read_file', lineage: new Array(65).fill('sess:x#1') }),
    isUsage(/callerLineage 必须是 1\.\.64/),
    '血缘上界 64（同 T-U20）',
  )
  assert.throws(() => engine.authorizeToolCall(run.runId, { tool: 'read_file', lineage: ['sess:s1#1', 42] }), isUsage(/callerLineage 必须是 1\.\.64/))
  assert.throws(
    () => engine.authorizeToolCall(run.runId, { tool: 'read_file', sessionId: 'sess:s1#1', lineage: ['sess:other#1', 'sess:s1#1'] }),
    isUsage(/callerLineage\[0\] 必须等于 callerSessionId/),
  )
  assert.equal(run.journal.snapshot().length, before, '入参非法零账本')
  await finish(live)
})

t('resume 后白名单按账本还原并重新派生：ctx.toolsAllowed 同值，被拒工具不会随恢复回流', async () => {
  const clock = new VirtualClock(0, { autoAdvance: false })
  const seenCtx = []
  const executor = new ControlledExecutor({
    behavior: async (args) => {
      seenCtx.push(args.ctx)
      await args.ctx.onSpawned(`sess:${args.node.id}#1`)
      return { output: { ok: true } }
    },
  })
  const engine = makeEngine(clock, executor)
  const run = makeRun(engine, gateDef('ure-tool-allowlist-r-u28-resume'), 'R-U28-RESUME')
  const first = await engine.run(run.compiled, runOptions(run, { grants: GRANTS_FULL, approvalPort: pendingPort() }))
  assert.equal(first.status, 'suspended')
  const gateId = byEvent(run.journal.snapshot(), JOURNAL_EVENT.GATE_OPENED)[0].payload.gateId
  const result = await engine.resume(run.compiled, run.runId, {
    journal: run.journal,
    approvalPort: approvingPort('APR-RESUME-1'),
    gate: { gateId, decision: 'approve', approvalRef: 'APR-RESUME-1' },
  })
  assert.equal(result.status, 'succeeded')
  assert.equal(seenCtx.length, 1)
  assert.deepEqual(seenCtx[0].toolsAllowed, ALLOWED_FULL, '恢复后的节点会话拿到同一派生白名单')
  const records = run.journal.snapshot()
  assert.deepEqual(createdPayload(records).grants, [...GRANTS_FULL].sort())
  assert.equal(byEvent(records, JOURNAL_EVENT.RUN_CREATED).length, 1, 'resume 不重写 run/created')
  assertLedgerIntact(records, 'resume run')
})

t('闭集自洽：tool/rejected 的 reason ⊆ TOOL_CALL_REJECTION_REASONS；控制面类工具永不出现在任何派生白名单', async () => {
  const live = await atLiveSession('R-U28-CLOSED', { runOptions: { grants: [...CONTROL_PLANE_TOOL_NAMES, 'read_file'] } })
  for (const tool of CONTROL_PLANE_TOOL_NAMES) {
    const verdict = live.engine.authorizeToolCall(live.run.runId, { tool, sessionId: 'sess:s1#1' })
    assert.equal(verdict.allowed, false, `${tool} 不可被 grant`)
    assert.ok(TOOL_CALL_REJECTION_REASONS.includes(verdict.reason))
  }
  await finish(live)
  const rejected = byEvent(live.run.journal.snapshot(), JOURNAL_EVENT.TOOL_REJECTED)
  assert.equal(rejected.length, CONTROL_PLANE_TOOL_NAMES.length)
  for (const entry of rejected) assert.ok(TOOL_CALL_REJECTION_REASONS.includes(entry.payload.reason), `reason=${entry.payload.reason} 在闭集内`)
  for (const name of CONTROL_PLANE_TOOL_NAMES) {
    assert.equal(deriveToolsAllowed({ grants: [name] }).toolsAllowed.includes(name), false)
    assert.equal(deriveToolsAllowed({ toolsAllowed: [name] }).toolsAllowed.includes(name), false)
  }
})
