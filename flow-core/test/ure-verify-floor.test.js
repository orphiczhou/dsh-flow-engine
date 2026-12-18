/**
 * URE/P0 · T-U18：verify 不可弱化（docs/19 §4.1 K-7；`docs/16` U-R10 / U-R10a；`docs/17` AC-FR-U07-1/-2；
 * `docs/18` §3；`docs/20` AI-13）。
 *
 * 用例映射（任务书 `docs/19` §9）：
 *   U-10 正  verify 结论与执行者身份入账（verify/started → verify/result，字段逐项）；
 *   U-43 负  子层 verify 策略弱于父层默认 → 拒绝（零会话、不重试）；
 *   U-20      关键节点 self-report 被拒（P0 只认显式 critical:true）。
 * 另覆盖：policySource 三态、偏序矩阵、adversarial 独立维、执行器缺失/抛错/非法结论 fail-closed、
 * artifact 策略重读复核、flow 面隔离与防绕过、深度预算、取消、resume（已验不重验 / 未验补验）。
 *
 * 隔离口径：新语义只对 `engineFace:"dag"` 生效；`flow_*` 面保持 M1 行为（`config.verify` = CONFIG_UNKNOWN_KEY）。
 */

import test from 'node:test'
import assert from 'node:assert/strict'

import {
  FlowEngine,
  JOURNAL_EVENT,
  SimulatedCrash,
  compile,
  createMemoryJournal,
  validateFlowDefinition,
  verifyJournal,
} from '../index.js'
import { FakeSessionExecutor } from '../src/executors.js'
import { VirtualClock } from '../src/clock.js'
import { DEFAULT_VERIFY_POLICY } from '../src/engine.js'
import { VERIFY_POLICIES, comparePolicies, normalizeVerifyConfig } from '../src/schema.js'
import { canonicalJson, sha256Hex } from '../src/util.js'
import { Deferred, entriesOf, flowDef, runEndedPayload, sessionNode } from './m1-helpers.mjs'
// URE/T-U31：dag 面每条事件带通用审计字段（planId / attempt / actor / deadline）——整份 payload 相等断言改经该助手。
import { assertPayloadWithAudit } from './ure-audit-helpers.mjs'

const t = (name, fn) => test(name, { timeout: 60_000 }, fn)

/** start → s(session) [→ s2(session)] → end。`verify2` 省略 = 单节点。 */
function verifyFlow({ id = 'ure-verify-flow', verify = undefined, verify2 = undefined, agentOptions, retry } = {}) {
  const nodes = [{ id: 'start', type: 'start', title: 'start' }]
  const edges = []
  const nodeConfig = {}
  if (verify !== undefined) nodeConfig.verify = verify
  if (agentOptions !== undefined) nodeConfig.agentOptions = agentOptions
  if (retry !== undefined) nodeConfig.retry = retry
  nodes.push(sessionNode('s', { config: nodeConfig }))
  edges.push({ from: 'start', to: 's' })
  let last = 's'
  if (verify2 !== undefined) {
    nodes.push(sessionNode('s2', { config: { verify: verify2 } }))
    edges.push({ from: 's', to: 's2' })
    last = 's2'
  }
  nodes.push({ id: 'end', type: 'end', title: 'end' })
  edges.push({ from: last, to: 'end' })
  return flowDef({ id, nodes, edges })
}

/** 一次 run 的夹具：编译（缺省 dag 面）+ 引擎 + v2 内存账本。 */
function makeHarness(def, executor, runId, { engineOptions = {}, face = 'dag' } = {}) {
  const { flow, graph } = validateFlowDefinition(def, face === 'dag' ? { engineFace: 'dag' } : undefined)
  const clock = new VirtualClock(0)
  const engine = new FlowEngine({ executors: { default: executor, session: executor }, clock, ...engineOptions })
  const journal = createMemoryJournal({ runId, recordVersion: 2 })
  const compiled = { flow, graph, rawDsl: def }
  const run = (extra = {}) => engine.run(compiled, { runId, journal, engineFace: face, ...extra })
  const resume = (extra = {}) => engine.resume(compiled, runId, { journal, ...extra })
  return { engine, clock, journal, compiled, run, resume }
}

/** 注入式独立验证执行器：记录每次调用，按 behavior 回结论（缺省 pass）。 */
function makePort(behavior) {
  const port = {
    calls: [],
    async run(request) {
      port.calls.push(request)
      return behavior ? behavior(request, port.calls.length) : { verdict: 'pass' }
    },
  }
  return port
}

/** 内存 artifact 存储（T-U04 契约：write 回执 resolvedPath 以声明路径结尾；read 按声明路径取）。 */
function memoryStore() {
  const files = new Map()
  return {
    files,
    async write(info) {
      files.set(info.declaredPath, info.data)
      return { resolvedPath: `C:/store/${info.declaredPath}` }
    },
    async read(info) {
      return files.get(info.declaredPath) ?? null
    },
  }
}

const startedOf = (records) => entriesOf(records, JOURNAL_EVENT.VERIFY_STARTED)
const resultsOf = (records) => entriesOf(records, JOURNAL_EVENT.VERIFY_RESULT)
const eventTypes = (records) => records.map((entry) => entry.event)
const violationsOf = (err) => err.details?.errors ?? err.details?.violations ?? []
/** FakeSessionExecutor 缺省输出（`executors.js`：`output = { echo: input }`；节点无输入 → `{ echo: {} }`）。 */
const NODE_OUTPUT = { echo: {} }
/** 某节点的某类事件（start / end 等原生节点也记 node/start、node/settled，断言必须按节点过滤）。 */
const nodeEventsOf = (records, event, nodeId) => entriesOf(records, event).filter((entry) => entry.order.nodeId === nodeId)

// ===================== A. 编译：flow 面不变、dag 面闭集 =====================

t('[编译·flow 面] session 节点 config.verify → CONFIG_UNKNOWN_KEY（M1 行为不变；validate 与 compile 两入口）', () => {
  const def = verifyFlow({ verify: { policy: 'llm-judge' } })
  assert.throws(
    () => validateFlowDefinition(def),
    (err) => err.code === 'E_DSL_INVALID' && violationsOf(err).some((item) => item.code === 'CONFIG_UNKNOWN_KEY' && /config\.verify$/.test(item.path)),
  )
  const outcome = compile(def)
  assert.equal(outcome.ok, false)
  assert.ok(outcome.violations.some((item) => item.code === 'CONFIG_UNKNOWN_KEY' && /config\.verify$/.test(item.path)))
})

t('[编译·dag 面] verify 合法形状通过且产物保留；非法形状 / 未知策略 / 未知键一次列全', () => {
  const verify = { policy: 'llm-judge', adversarial: true, critical: true, rubric: '提纲覆盖主题' }
  const { flow } = validateFlowDefinition(verifyFlow({ verify }), { engineFace: 'dag' })
  assert.deepEqual(flow.nodes.find((node) => node.id === 's').config.verify, verify)

  assert.throws(
    () => validateFlowDefinition(verifyFlow({ verify: { policy: 'vibes', extra: 1, adversarial: 'yes', rubric: '' } }), { engineFace: 'dag' }),
    (err) => {
      if (err.code !== 'E_DSL_INVALID') return false
      const codeAt = (suffix) => violationsOf(err).find((item) => String(item.path ?? '').endsWith(suffix))?.code
      assert.equal(codeAt('.policy'), 'VERIFY_POLICY_UNKNOWN')
      assert.equal(codeAt('.extra'), 'VERIFY_SHAPE')
      assert.equal(codeAt('.adversarial'), 'VERIFY_SHAPE')
      assert.equal(codeAt('.rubric'), 'VERIFY_SHAPE')
      return true
    },
  )
  assert.deepEqual(normalizeVerifyConfig(null), null)
  assert.deepEqual(normalizeVerifyConfig({ policy: 'command' }), { policy: 'command', adversarial: false, critical: false, rubric: null })
})

t('[编译·dag 面] 非 session 节点声明 verify → VERIFY_NODE_TYPE_UNSUPPORTED；非法 engineFace → E_FLOW_CONFIG', () => {
  const def = flowDef({
    id: 'ure-verify-code',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      { id: 'k', type: 'code', title: 'k', config: { expr: { literal: 1 }, verify: { policy: 'self-report' } } },
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'k' },
      { from: 'k', to: 'end' },
    ],
  })
  assert.throws(
    () => validateFlowDefinition(def, { engineFace: 'dag' }),
    (err) =>
      err.code === 'E_DSL_INVALID' &&
      violationsOf(err).some((item) => item.code === 'VERIFY_NODE_TYPE_UNSUPPORTED' && /config\.verify$/.test(item.path)),
  )
  assert.throws(
    () => validateFlowDefinition(def),
    (err) => err.code === 'E_DSL_INVALID' && violationsOf(err).some((item) => item.code === 'CONFIG_UNKNOWN_KEY'),
  )
  assert.throws(() => validateFlowDefinition(verifyFlow(), { engineFace: 'grid' }), (err) => err.code === 'E_FLOW_CONFIG')
})

// ===================== B. 账本：结论与执行者身份入账（U-10 正） =====================

t('[U-10] dag 面：未声明 verify 的节点取引擎缺省 self-report——verify/started 与 verify/result 逐字段，执行者身份入账', async () => {
  const runId = 'verify-default'
  const fake = new FakeSessionExecutor()
  const h = makeHarness(verifyFlow({ agentOptions: { provider: 'p1', model: 'm1' } }), fake, runId)
  const result = await h.run()
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))

  const records = h.journal.snapshot()
  const started = startedOf(records)
  const results = resultsOf(records)
  assert.equal(started.length, 1)
  assert.equal(results.length, 1)

  const plan = { policy: 'self-report', adversarial: false, critical: false, rubric: null }
  const { policyId, ...restStarted } = started[0].payload
  assert.match(policyId, /^vfy1-[0-9a-f]{32}$/)
  assertPayloadWithAudit(restStarted, {
    path: '/',
    policy: 'self-report',
    policyDigest: sha256Hex(canonicalJson(plan)),
    policySource: 'engine-default',
    declaredIn: 'engine-default',
    criticality: 'normal',
    verifierKind: 'self-report',
    targetPath: '/',
    targetAttempt: 1,
    parentPolicyId: null,
    adversarial: false,
  })
  assert.deepEqual(results[0].payload, {
    ...started[0].payload,
    // URE/T-U31：verify/started 由引擎发起（actor = engine）；verify/result 的执行者是节点会话（self-report）→ actor = session。
    actor: { kind: 'session', id: `fake-session:${runId}:s:1` },
    executor: { sessionId: `fake-session:${runId}:s:1`, provider: 'p1', model: 'm1' },
    adversarialRounds: [],
    evidenceRefs: [],
    verdict: 'pass',
  })
  assert.equal(started[0].order.nodeId, 's')
  assert.equal(results[0].order.attempt, 1)

  const types = eventTypes(records)
  assert.ok(types.indexOf('node/spawned') < types.indexOf('verify/started'), 'verify/started 在会话派生之后')
  const settledAt = nodeEventsOf(records, 'node/settled', 's')[0].seq
  assert.ok(results[0].seq < settledAt, 'verify/result 在节点落定之前')
  assert.equal(verifyJournal(records).ok, true, 'hash 链完好')
  assert.deepEqual(result.nodes.s.output, { echo: {} }, '验证不改动节点输出')
})

t('[U-10] policySource 三态：节点声明 / 计划选项（入 run/created）/ 引擎缺省', async () => {
  const cases = [
    { runId: 'verify-src-node', verify: { policy: 'command' }, options: {}, expected: ['plan', 'node'] },
    { runId: 'verify-src-plan', verify: undefined, options: { verifyPolicy: 'artifact' }, expected: ['plan', 'plan'] },
  ]
  for (const item of cases) {
    const port = makePort()
    const h = makeHarness(verifyFlow({ verify: item.verify }), new FakeSessionExecutor(), item.runId)
    const result = await h.run({ verifyPort: port, ...item.options })
    assert.equal(result.status, 'succeeded', `${item.runId}: ${JSON.stringify(result.error)}`)
    const records = h.journal.snapshot()
    const started = startedOf(records)[0].payload
    assert.deepEqual([started.policySource, started.declaredIn], item.expected, item.runId)
    assert.equal(started.verifierKind, 'heterogeneous', item.runId)
    assert.equal(port.calls[0].policy, item.verify?.policy ?? 'artifact', item.runId)
    assert.deepEqual(port.calls[0].output, NODE_OUTPUT, '端口拿到的是节点输出')
    const created = entriesOf(records, 'run/created')[0].payload
    if (item.options.verifyPolicy) assert.equal(created.verifyPolicy, item.options.verifyPolicy)
    else assert.ok(!('verifyPolicy' in created), '未显式声明时不写 run/created.verifyPolicy')
  }
  const h3 = makeHarness(verifyFlow(), new FakeSessionExecutor(), 'verify-src-engine')
  await h3.run()
  assert.deepEqual([startedOf(h3.journal.snapshot())[0].payload.policySource, 'engine-default'], ['engine-default', 'engine-default'])
  assert.ok(!('verifyPolicy' in entriesOf(h3.journal.snapshot(), 'run/created')[0].payload))
})

t('[隔离] flow 面运行：零 verify/* 事件（即便传入 verifyPort / verifyPolicy 也不生效、不报错）', async () => {
  const port = makePort()
  const h = makeHarness(verifyFlow(), new FakeSessionExecutor(), 'verify-flow-face', { face: 'flow' })
  const result = await h.run({ verifyPort: port, verifyPolicy: 'vibes', verifyAdversarial: true })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  const records = h.journal.snapshot()
  assert.equal(startedOf(records).length, 0)
  assert.equal(resultsOf(records).length, 0)
  assert.equal(port.calls.length, 0)
  assert.equal(runEndedPayload(records).status, 'succeeded')
})

// ===================== C. 不可弱化（U-43 负 / U-20） =====================

t('[U-43] 子层声明 self-report 弱于计划缺省 llm-judge → E_VERIFY_WEAKENED：零会话、带 retry 也不重试、零 verify 事件', async () => {
  const fake = new FakeSessionExecutor()
  const port = makePort()
  const h = makeHarness(verifyFlow({ verify: { policy: 'self-report' }, retry: { max: 2 } }), fake, 'verify-weakened')
  const result = await h.run({ verifyPolicy: 'llm-judge', verifyPort: port })
  assert.equal(result.status, 'failed')
  assert.equal(result.nodes.s.error.code, 'E_VERIFY_WEAKENED')
  assert.deepEqual(
    (({ reason, dimension, policy, planPolicy }) => ({ reason, dimension, policy, planPolicy }))(result.nodes.s.error.details),
    { reason: 'policy-below-plan-floor', dimension: 'policy', policy: 'self-report', planPolicy: 'llm-judge' },
  )
  const records = h.journal.snapshot()
  assert.equal(nodeEventsOf(records, 'node/start', 's').length, 0, '执行器启动之前即拒')
  assert.equal(nodeEventsOf(records, 'node/spawned', 's').length, 0)
  assert.equal(nodeEventsOf(records, 'node/settled', 's').length, 1, '节点以失败落定一次（不重试）')
  assert.equal(startedOf(records).length, 0)
  assert.equal(fake.calls().length, 0)
  assert.equal(port.calls.length, 0)
  assert.equal(runEndedPayload(records).status, 'failed')
  assert.equal(verifyJournal(records).ok, true)
})

t('节点自选 none 而计划缺省非 none → 拒；根计划显式 verifyPolicy:"none" → 放行且 verdict=skipped（executor null）', async () => {
  const h1 = makeHarness(verifyFlow({ verify: { policy: 'none' } }), new FakeSessionExecutor(), 'verify-none-weak')
  const r1 = await h1.run()
  assert.equal(r1.nodes.s.error.code, 'E_VERIFY_WEAKENED')
  assert.equal(r1.nodes.s.error.details.planPolicy, 'self-report')
  assert.equal(startedOf(h1.journal.snapshot()).length, 0)

  const h2 = makeHarness(verifyFlow({ verify: { policy: 'none' } }), new FakeSessionExecutor(), 'verify-none-ok')
  const r2 = await h2.run({ verifyPolicy: 'none' })
  assert.equal(r2.status, 'succeeded', JSON.stringify(r2.error))
  const records = h2.journal.snapshot()
  const started = startedOf(records)[0].payload
  assert.deepEqual([started.policy, started.verifierKind, started.policySource, started.declaredIn], ['none', 'none', 'plan', 'node'])
  const settled = resultsOf(records)[0].payload
  assert.equal(settled.verdict, 'skipped')
  assert.equal(settled.executor, null)
})

t('critical:true + self-report（含继承计划缺省）→ 拒；critical:true + command + 端口 pass → 放行且 criticality=critical', async () => {
  const h1 = makeHarness(verifyFlow({ verify: { policy: 'self-report', critical: true } }), new FakeSessionExecutor(), 'verify-crit-1')
  const r1 = await h1.run()
  assert.equal(r1.nodes.s.error.code, 'E_VERIFY_WEAKENED')
  assert.equal(r1.nodes.s.error.details.reason, 'critical-requires-independent-verification')
  assert.equal(r1.nodes.s.error.details.dimension, 'criticality')

  // 与计划缺省同档（不算弱化），但关键节点仍禁 self-report
  const h2 = makeHarness(verifyFlow({ verify: { policy: 'self-report', critical: true } }), new FakeSessionExecutor(), 'verify-crit-2')
  const r2 = await h2.run({ verifyPolicy: 'self-report' })
  assert.equal(r2.nodes.s.error.code, 'E_VERIFY_WEAKENED')
  assert.equal(r2.nodes.s.error.details.reason, 'critical-requires-independent-verification')

  const port = makePort()
  const h3 = makeHarness(verifyFlow({ verify: { policy: 'command', critical: true } }), new FakeSessionExecutor(), 'verify-crit-3')
  const r3 = await h3.run({ verifyPolicy: 'self-report', verifyPort: port })
  assert.equal(r3.status, 'succeeded', JSON.stringify(r3.error))
  assert.equal(startedOf(h3.journal.snapshot())[0].payload.criticality, 'critical')
  assert.equal(port.calls[0].policy, 'command')
})

t('adversarial 独立维：计划层开启而节点显式关闭 → 拒；未写该键 → 继承并跑对抗步；节点自开 → 允许；对抗步判 fail → E_VERIFY_FAILED', async () => {
  const h1 = makeHarness(verifyFlow({ verify: { policy: 'command', adversarial: false } }), new FakeSessionExecutor(), 'verify-adv-off')
  const r1 = await h1.run({ verifyPolicy: 'command', verifyAdversarial: true, verifyPort: makePort() })
  assert.equal(r1.nodes.s.error.code, 'E_VERIFY_WEAKENED')
  assert.deepEqual(
    (({ reason, dimension }) => ({ reason, dimension }))(r1.nodes.s.error.details),
    { reason: 'adversarial-disabled', dimension: 'adversarial' },
  )

  const adversarialOutcome = { verdict: 'pass', attacker: 'red-team', findingsRef: 'art1-findings' }
  const h2 = makeHarness(verifyFlow({ verify: { policy: 'command' } }), new FakeSessionExecutor(), 'verify-adv-inherit')
  const port2 = makePort((request, index) => (index === 2 ? adversarialOutcome : { verdict: 'pass' }))
  const r2 = await h2.run({ verifyPolicy: 'command', verifyAdversarial: true, verifyPort: port2 })
  assert.equal(r2.status, 'succeeded', JSON.stringify(r2.error))
  assert.deepEqual(port2.calls.map((call) => [call.policy, call.adversarial]), [
    ['command', false],
    ['adversarial', true],
  ])
  const settled2 = resultsOf(h2.journal.snapshot())[0].payload
  assert.deepEqual(settled2.adversarialRounds, [{ round: 1, attacker: 'red-team', verdict: 'pass', findingsRef: 'art1-findings' }])
  assert.equal(settled2.verdict, 'pass')
  assert.equal(startedOf(h2.journal.snapshot())[0].payload.adversarial, true)

  const port3 = makePort()
  const h3 = makeHarness(verifyFlow({ verify: { policy: 'command', adversarial: true } }), new FakeSessionExecutor(), 'verify-adv-self')
  const r3 = await h3.run({ verifyPort: port3 })
  assert.equal(r3.status, 'succeeded', JSON.stringify(r3.error))
  assert.equal(port3.calls.length, 2)

  const port4 = makePort((request, index) => (index === 1 ? { verdict: 'pass' } : { verdict: 'fail' }))
  const h4 = makeHarness(verifyFlow({ verify: { policy: 'command' } }), new FakeSessionExecutor(), 'verify-adv-fail')
  const r4 = await h4.run({ verifyPolicy: 'command', verifyAdversarial: true, verifyPort: port4 })
  assert.equal(r4.nodes.s.error.code, 'E_VERIFY_FAILED')
  const settled4 = resultsOf(h4.journal.snapshot())[0].payload
  assert.deepEqual([settled4.verdict, settled4.failReason], ['fail', 'adversarial-fail'])
})

t('[偏序] comparePolicies：none < self-report < artifact ≈ command < llm-judge < composite；human 单列不可比', () => {
  const chain = ['none', 'self-report', 'artifact', 'llm-judge', 'composite']
  for (let i = 0; i < chain.length; i += 1) {
    for (let j = 0; j < chain.length; j += 1) {
      const expected = i === j ? 'equal' : i < j ? 'weaker' : 'stronger'
      assert.equal(comparePolicies(chain[i], chain[j]), expected, `${chain[i]} vs ${chain[j]}`)
    }
  }
  assert.equal(comparePolicies('artifact', 'command'), 'equal')
  assert.equal(comparePolicies('command', 'artifact'), 'equal')
  assert.equal(comparePolicies('command', 'llm-judge'), 'weaker')
  assert.equal(comparePolicies('command', 'composite'), 'weaker')
  for (const policy of chain) {
    assert.equal(comparePolicies('human', policy), 'incomparable', `human vs ${policy}`)
    assert.equal(comparePolicies(policy, 'human'), 'incomparable', `${policy} vs human`)
  }
  assert.equal(comparePolicies('human', 'human'), 'equal')
  assert.deepEqual([...VERIFY_POLICIES], ['none', 'self-report', 'artifact', 'command', 'llm-judge', 'composite', 'human'])
  assert.throws(() => comparePolicies('vibes', 'none'), (err) => err.code === 'E_FLOW_CONFIG')
})

// ===================== D. 执行：独立验证执行器 fail-closed =====================

t('端口判 fail → verify/result{verdict:fail, failReason} 先落账，再 E_VERIFY_FAILED；按节点 retry 重跑（每次 attempt 各有 started/result）', async () => {
  const fake = new FakeSessionExecutor()
  const port = makePort((request, index) => (index === 1 ? { verdict: 'fail' } : { verdict: 'pass' }))
  const h = makeHarness(verifyFlow({ verify: { policy: 'llm-judge' }, retry: { max: 1 } }), fake, 'verify-fail-retry')
  const result = await h.run({ verifyPort: port })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  const records = h.journal.snapshot()
  const results = resultsOf(records)
  assert.deepEqual(
    results.map((entry) => [entry.order.attempt, entry.payload.verdict]),
    [
      [1, 'fail'],
      [2, 'pass'],
    ],
  )
  assert.equal(results[0].payload.failReason, 'verdict-fail')
  assert.ok(!('failReason' in results[1].payload))
  assert.deepEqual(
    startedOf(records).map((entry) => entry.order.attempt),
    [1, 2],
  )
  assert.equal(fake.calls().length, 2)
  assert.deepEqual(
    port.calls.map((call) => call.output),
    [NODE_OUTPUT, NODE_OUTPUT],
  )
  assert.equal(verifyJournal(records).ok, true)
})

t('需要独立验证执行器的策略而 verifyPort 缺失 → E_VERIFY_EXECUTOR_UNAVAILABLE：会话启动之前即拒、不重试、零 verify 事件', async () => {
  const fake = new FakeSessionExecutor()
  const h = makeHarness(verifyFlow({ verify: { policy: 'llm-judge' }, retry: { max: 2 } }), fake, 'verify-no-port')
  const result = await h.run()
  assert.equal(result.status, 'failed')
  assert.equal(result.nodes.s.error.code, 'E_VERIFY_EXECUTOR_UNAVAILABLE')
  assert.deepEqual(
    (({ reason, policy }) => ({ reason, policy }))(result.nodes.s.error.details),
    { reason: 'missing', policy: 'llm-judge' },
  )
  const records = h.journal.snapshot()
  assert.equal(nodeEventsOf(records, 'node/start', 's').length, 0, '不白跑会话')
  assert.equal(startedOf(records).length, 0, '不落悬空的 verify/started')
  assert.equal(fake.calls().length, 0)
})

t('端口抛错 → reason:threw；返回非法结论 → reason:invalid-outcome（均 E_VERIFY_EXECUTOR_UNAVAILABLE、不重试）', async () => {
  const cases = [
    ['threw', () => { throw new Error('judge backend down') }, 'threw'],
    ['invalid-verdict', () => ({ verdict: 'maybe' }), 'invalid-outcome'],
    ['not-object', () => 'pass', 'invalid-outcome'],
    ['bad-evidence', () => ({ verdict: 'pass', evidenceRefs: 'art1' }), 'invalid-outcome'],
  ]
  for (const [label, behavior, reason] of cases) {
    const fake = new FakeSessionExecutor()
    const h = makeHarness(verifyFlow({ verify: { policy: 'llm-judge' }, retry: { max: 1 } }), fake, `verify-port-${label}`)
    const result = await h.run({ verifyPort: makePort(behavior) })
    assert.equal(result.status, 'failed', label)
    assert.equal(result.nodes.s.error.code, 'E_VERIFY_EXECUTOR_UNAVAILABLE', label)
    assert.equal(result.nodes.s.error.details.reason, reason, label)
    assert.equal(fake.calls().length, 1, `${label}：不重试`)
    const results = resultsOf(h.journal.snapshot())
    assert.equal(results.length, 0, `${label}：执行器故障不伪造 verify/result`)
  }
})

t('human 策略：与计划缺省 composite 不可比 → 不算弱化；端口回传的执行者身份与证据引用原样入账', async () => {
  const evidence = [{ artifactId: 'art1-x', sha256: `sha256:${'b'.repeat(64)}` }]
  const port = makePort(() => ({ verdict: 'pass', executor: { sessionId: 'human-panel-1', provider: null, model: null }, evidenceRefs: evidence }))
  const h = makeHarness(verifyFlow({ verify: { policy: 'human' } }), new FakeSessionExecutor(), 'verify-human')
  const result = await h.run({ verifyPolicy: 'composite', verifyPort: port })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  const records = h.journal.snapshot()
  assert.equal(startedOf(records)[0].payload.verifierKind, 'human')
  const settled = resultsOf(records)[0].payload
  assert.deepEqual(settled.executor, { sessionId: 'human-panel-1', provider: null, model: null })
  assert.deepEqual(settled.evidenceRefs, evidence)
  assert.equal(port.calls[0].policy, 'human')
})

t('artifact 策略：输出为 artifact 引用 → 引擎重读复核 sha256，不调端口，evidenceRefs 指向该 artifact', async () => {
  const store = memoryStore()
  const fake = new FakeSessionExecutor({ defaultBehavior: { kind: 'ok', output: { rows: ['x'.repeat(40_000)] } } })
  const port = makePort()
  const h = makeHarness(verifyFlow({ verify: { policy: 'artifact' } }), fake, 'verify-artifact')
  const result = await h.run({ artifactStore: store, verifyPort: port })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  const records = h.journal.snapshot()
  const written = entriesOf(records, JOURNAL_EVENT.ARTIFACT_WRITTEN)[0].payload
  const settled = resultsOf(records)[0].payload
  assert.deepEqual(settled.evidenceRefs, [{ artifactId: written.artifactId, sha256: written.sha256 }])
  assert.deepEqual([settled.verifierKind, settled.verdict], ['heterogeneous', 'pass'])
  assert.deepEqual(settled.executor, { sessionId: null, provider: null, model: null })
  assert.equal(port.calls.length, 0)
  assert.equal(entriesOf(records, JOURNAL_EVENT.ARTIFACT_READ).length, 1, '复核留痕 artifact/read')
})

t('artifact 策略：存储内容与账本 sha256 不符 → 复核失败 → verify/result{fail, failReason:E_ARTIFACT_CORRUPT} + E_VERIFY_FAILED', async () => {
  const base = memoryStore()
  const store = { ...base, async read(info) { return `${base.files.get(info.declaredPath) ?? ''}!` } }
  const fake = new FakeSessionExecutor({ defaultBehavior: { kind: 'ok', output: { rows: ['x'.repeat(40_000)] } } })
  const h = makeHarness(verifyFlow({ verify: { policy: 'artifact' } }), fake, 'verify-artifact-corrupt')
  const result = await h.run({ artifactStore: store })
  assert.equal(result.status, 'failed')
  assert.equal(result.nodes.s.error.code, 'E_VERIFY_FAILED')
  assert.equal(result.nodes.s.error.details.failReason, 'E_ARTIFACT_CORRUPT')
  const settled = resultsOf(h.journal.snapshot())[0].payload
  assert.deepEqual([settled.verdict, settled.failReason], ['fail', 'E_ARTIFACT_CORRUPT'])
})

t('artifact 策略：输出不是引用（小输出）→ 走端口 policy:"artifact"', async () => {
  const port = makePort()
  const h = makeHarness(verifyFlow({ verify: { policy: 'artifact' } }), new FakeSessionExecutor(), 'verify-artifact-small')
  const result = await h.run({ artifactStore: memoryStore(), verifyPort: port })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.deepEqual(port.calls.map((call) => call.policy), ['artifact'])
  assert.equal(resultsOf(h.journal.snapshot())[0].payload.verdict, 'pass')
})

// ===================== E. 隔离与防绕过 =====================

t('[防绕过] flow 面运行含 config.verify 的编译产物 → run/created 之后、run/started 之前拒 E_DSL_INVALID', async () => {
  const { flow, graph } = validateFlowDefinition(verifyFlow({ verify: { policy: 'llm-judge' } }), { engineFace: 'dag' })
  const runId = 'verify-bypass'
  const fake = new FakeSessionExecutor()
  const engine = new FlowEngine({ executors: { default: fake, session: fake }, clock: new VirtualClock(0) })
  const journal = createMemoryJournal({ runId, recordVersion: 2 })
  const result = await engine.run({ flow, graph }, { runId, journal })
  assert.equal(result.status, 'failed')
  assert.equal((result.error ?? result.nodes?.s?.error)?.code, 'E_DSL_INVALID')
  const types = eventTypes(journal.snapshot())
  assert.ok(types.includes('run/created'))
  assert.ok(!types.includes('run/started'))
  assert.ok(types.includes('run/ended'))
  assert.equal(fake.calls().length, 0)
})

t('原始 DSL + engineFace:"dag" 可直接运行；手工拼装 {flow, graph} 带非法 verify → 节点前置失败 E_DSL_INVALID（运行期防御）', async () => {
  const runId = 'verify-raw-dag'
  const port = makePort()
  const fake = new FakeSessionExecutor()
  const engine = new FlowEngine({ executors: { default: fake, session: fake }, clock: new VirtualClock(0) })
  const result = await engine.run(verifyFlow({ verify: { policy: 'command' } }), {
    runId,
    journal: createMemoryJournal({ runId, recordVersion: 2 }),
    engineFace: 'dag',
    verifyPort: port,
  })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(port.calls.length, 1)

  const runId2 = 'verify-handmade'
  const { flow, graph } = validateFlowDefinition(verifyFlow(), { engineFace: 'dag' })
  // 引擎以 graph.nodes 的节点对象为执行来源（与 flow.nodes 可能不是同一对象）：两者都被就地改写（绕过编译期校验）。
  const targets = [...flow.nodes, ...graph.nodes].filter((node) => node?.id === 's')
  assert.ok(targets.length >= 1)
  for (const node of targets) node.config = { ...node.config, verify: { policy: 'vibes' } }
  const fake2 = new FakeSessionExecutor()
  const engine2 = new FlowEngine({ executors: { default: fake2, session: fake2 }, clock: new VirtualClock(0) })
  const journal2 = createMemoryJournal({ runId: runId2, recordVersion: 2 })
  const result2 = await engine2.run({ flow, graph }, { runId: runId2, journal: journal2, engineFace: 'dag' })
  assert.equal(result2.status, 'failed')
  assert.equal(result2.nodes.s.error.code, 'E_DSL_INVALID')
  assert.ok(result2.nodes.s.error.details.errors.some((item) => item.code === 'VERIFY_POLICY_UNKNOWN'))
  assert.equal(nodeEventsOf(journal2.snapshot(), 'node/start', 's').length, 0)
  assert.equal(fake2.calls().length, 0)
})

t('run 选项 verifyPolicy 非法 / verifyAdversarial 非布尔 → E_USAGE 零副作用；构造选项 verifyPolicy 为 none 或非法 → E_FLOW_CONFIG', async () => {
  for (const [label, extra] of [
    ['policy', { verifyPolicy: 'vibes' }],
    ['adversarial', { verifyAdversarial: 'yes' }],
  ]) {
    const h = makeHarness(verifyFlow(), new FakeSessionExecutor(), `verify-usage-${label}`)
    await assert.rejects(h.run(extra), (err) => err.code === 'E_USAGE', label)
    assert.equal(h.journal.snapshot().length, 0, `${label}：零副作用`)
  }
  for (const bad of ['none', 'vibes']) {
    assert.throws(
      () => new FlowEngine({ executors: { default: new FakeSessionExecutor() }, clock: new VirtualClock(0), verifyPolicy: bad }),
      (err) => err.code === 'E_FLOW_CONFIG',
      bad,
    )
  }
  assert.equal(DEFAULT_VERIFY_POLICY, 'self-report')
})

// ===================== F. 深度预算 / 取消 / resume =====================

t('深度：llm-judge 节点占 2 层会话——maxSessionDepth:1 → E_SCOPE_DEPTH（run/started 之前）；command 节点 1 层通过', async () => {
  const h1 = makeHarness(verifyFlow({ verify: { policy: 'llm-judge' } }), new FakeSessionExecutor(), 'verify-depth-judge')
  const r1 = await h1.run({ maxSessionDepth: 1, verifyPort: makePort() })
  assert.equal(r1.status, 'failed')
  assert.equal(r1.error.code, 'E_SCOPE_DEPTH')
  assert.equal(entriesOf(h1.journal.snapshot(), 'run/started').length, 0)

  const h2 = makeHarness(verifyFlow({ verify: { policy: 'command' } }), new FakeSessionExecutor(), 'verify-depth-command')
  const r2 = await h2.run({ maxSessionDepth: 1, verifyPort: makePort() })
  assert.equal(r2.status, 'succeeded', JSON.stringify(r2.error))
})

t('取消：verify 端口挂起期间取消 → run CANCELLED；verify/started 已落但不落 verify/result', async () => {
  const runId = 'verify-cancel'
  const entered = new Deferred()
  let release = () => {}
  const port = {
    async run() {
      entered.resolve()
      return new Promise((resolve) => {
        release = resolve
      })
    },
  }
  const h = makeHarness(verifyFlow({ verify: { policy: 'llm-judge' } }), new FakeSessionExecutor(), runId)
  const running = h.run({ verifyPort: port })
  const first = await Promise.race([entered.promise.then(() => 'entered'), running.then(() => 'finished')])
  assert.equal(first, 'entered')
  h.engine.cancel('by test', runId)
  release({ verdict: 'pass' })
  const result = await running
  assert.equal(result.status, 'cancelled')
  const records = h.journal.snapshot()
  assert.equal(startedOf(records).length, 1)
  assert.equal(resultsOf(records).length, 0)
  assert.equal(
    nodeEventsOf(records, 'node/settled', 's').filter((entry) => entry.payload.status === 'succeeded').length,
    0,
  )
})

/** 首跑：s1 验证通过；s2 的验证执行器抛 SimulatedCrash（崩溃在「输出之后、verify 落定之前」）。 */
async function crashAtSecondVerify(runId, fake) {
  const port = makePort((request) => {
    if (request.node.id === 's2') throw new SimulatedCrash()
    return { verdict: 'pass' }
  })
  const h = makeHarness(verifyFlow({ verify: { policy: 'llm-judge' }, verify2: { policy: 'llm-judge' } }), fake, runId)
  await assert.rejects(h.run({ verifyPort: port }), SimulatedCrash)
  return h
}

const verifyTriples = (records) =>
  resultsOf(records).map((entry) => [entry.order.nodeId, entry.order.attempt, entry.payload.verdict])

t('resume：已 pass 的 attempt 不重验；未验的 attempt 在认领前补验（执行器不重跑）', async () => {
  const runId = 'verify-resume-ok'
  const fake = new FakeSessionExecutor({ adoptBehavior: { structured: { text: 'adopted' } } })
  const h = await crashAtSecondVerify(runId, fake)
  assert.deepEqual(verifyTriples(h.journal.snapshot()), [['s', 1, 'pass']])
  const startedBefore = startedOf(h.journal.snapshot()).length
  const calls = fake.calls().length
  assert.equal(calls, 2)

  const port = makePort()
  const result = await h.resume({ verifyPort: port })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(fake.calls().length, calls, '两个节点都不重跑会话')
  assert.deepEqual(port.calls.map((call) => call.node.id), ['s2'], '只补验未验的 s2')
  assert.deepEqual(verifyTriples(h.journal.snapshot()), [
    ['s', 1, 'pass'],
    ['s2', 1, 'pass'],
  ])
  assert.equal(startedOf(h.journal.snapshot()).length, startedBefore + 1, 's1 不再有新的 verify/started')
  assert.equal(fake.adoptLog.length, 1)
  assert.equal(result.nodes.s2.adopted, true)
  const types = eventTypes(h.journal.snapshot())
  assert.ok(types.lastIndexOf('verify/result') < types.lastIndexOf('node/adopted'), '先补验、后认领')
  assert.equal(verifyJournal(h.journal.snapshot()).ok, true)
})

t('resume：认领前补验未通过 → node/adopt-skipped{E_ADOPT_SCHEMA_MISMATCH} + 回退重跑（新 attempt 重新验证）', async () => {
  const runId = 'verify-resume-refail'
  const fake = new FakeSessionExecutor({ adoptBehavior: { structured: { text: 'adopted' } } })
  const h = await crashAtSecondVerify(runId, fake)
  const calls = fake.calls().length

  const port = makePort((request, index) => (index === 1 ? { verdict: 'fail' } : { verdict: 'pass' }))
  const result = await h.resume({ verifyPort: port })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(fake.calls().length, calls + 1, 's2 回退重跑一次')
  assert.equal(result.nodes.s2.adopted, false, '认领被放弃，s2 是重跑出来的')
  const skipped = entriesOf(h.journal.snapshot(), JOURNAL_EVENT.NODE_ADOPT_SKIPPED)
  assert.equal(skipped.length, 1)
  assert.equal(skipped[0].payload.reason, 'E_ADOPT_SCHEMA_MISMATCH')
  assert.deepEqual(verifyTriples(h.journal.snapshot()), [
    ['s', 1, 'pass'],
    ['s2', 1, 'fail'],
    ['s2', 2, 'pass'],
  ])
})

t('resume：未验的 attempt 而 verifyPort 缺失 → 节点前置失败 E_VERIFY_EXECUTOR_UNAVAILABLE（不认领、不白跑会话）', async () => {
  const runId = 'verify-resume-noport'
  const fake = new FakeSessionExecutor({ adoptBehavior: { structured: { text: 'adopted' } } })
  const h = await crashAtSecondVerify(runId, fake)
  const calls = fake.calls().length
  const result = await h.resume()
  assert.equal(result.status, 'failed')
  assert.equal(result.nodes.s2.error.code, 'E_VERIFY_EXECUTOR_UNAVAILABLE')
  assert.equal(fake.calls().length, calls)
  assert.equal(fake.adoptLog.length, 0)
  assert.deepEqual(verifyTriples(h.journal.snapshot()), [['s', 1, 'pass']], '未验输出既不被认领、也不被采信')
})
