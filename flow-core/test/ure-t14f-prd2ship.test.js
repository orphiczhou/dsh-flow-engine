/**
 * URE/T14F — 高阶 E2E 模板 1：e2e-15-prd2ship（PRD→UX→架构→实现→签字→终局裁决）。
 *
 * 模板资产：examples/e2e/e2e-15-prd2ship.flow.json（dag 面、
 * 四个声明式子计划阶段 + 嵌套 L2 评审 + human_gate 签字 + judge 终局三出口）。
 *
 * 断言面（离线、FakeSessionExecutor 行为表 + VirtualClock + memory journal）：
 *   [15-1] 编译与结构：dag 面编译通过；limits 落 D-07 帽内；4 个根级 subplan、
 *          arch 内嵌 L2 嵌套；human_gate onReject 路由目标为真实边；judge 闭集合法。
 *   [15-2] 全绿路径：approve + judge deliver → SUCCEEDED；12 个 session 全 spawned/settled；
 *          终点值合成（跨层引用 @nodes.*.output.*）。
 *   [15-3] 账本全序：plan/opened×5 / plan/closed×5（含 /arch/arch-design 嵌套先父后收口）；
 *          validateLedgerPathOrder 零违例。
 *   [15-4] gate 拒绝：onReject route → end-rework；verdict 与其三出边零 node/spawned（跳过）。
 *   [15-5] 子计划失败降级：prd-check 失败 + onChildFailed=degrade → run 继续，prd 节点仍
 *          succeeded（输出为父自身 session 输出）；plan/closed 载荷如实记录失败原因。
 *   [15-6] 子计划失败即停：impl-code 失败 + onChildFailed=fail → run FAILED；
 *          gate/judge 未执行。
 *   [15-7] judge 分支矩阵：rework → end-rework；escalate → end-escalate（其余节点零重跑）。
 *   [15-8] 配置守卫：session 节点非法 config 键被拒（CONFIG_KEYS_BY_TYPE 闭集）；end 值引用
 *          未声明变量 → E_FLOW_VAR_UNKNOWN（占位符静态校验）。
 *   [15-9] judge onInvalid=fallback：越权 choice → judgeFallback=true 落变量池、不写
 *          shipVerdict、verdict 节点 succeeded/output=null、fallback 边路由 end-escalate。
 */
import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

import { FlowEngine, validateFlowDefinition, createJudgeExecutor } from '../index.js'
import { createMemoryJournal, validateLedgerPathOrder, JOURNAL_EVENT } from '../src/journal.js'
import { FakeSessionExecutor } from '../src/executors.js'
import { VirtualClock } from '../src/clock.js'

const HERE = path.dirname(fileURLToPath(import.meta.url))
const TEMPLATE_PATH = path.resolve(HERE, '../../examples/e2e/e2e-15-prd2ship.flow.json')

/** 载入模板 JSON（资产即用例输入，改动模板必须先过编译）。 */
function loadTemplate() {
  return JSON.parse(fs.readFileSync(TEMPLATE_PATH, 'utf8'))
}

/** 全绿行为表（与模板 outputSchema 逐字段一致）。 */
function greenBehaviors() {
  return {
    prd: { kind: 'ok', output: { theme: '为忙碌人群自动排期', headline: '智能日程助手 PRD' } },
    'prd-draft': { kind: 'ok', output: { draft: '草案：围绕自动排期给出三项验收。', accepts: ['验收A', '验收B', '验收C'] } },
    'prd-check': { kind: 'ok', output: { pass: true, note: '建议补充边界场景。' } },
    ux: { kind: 'ok', output: { task: '设计自动排期的用户流程' } },
    'ux-flows': { kind: 'ok', output: { flows: ['流程1：一键生成日程', '流程2：冲突时手动调档'] } },
    arch: { kind: 'ok', output: { task: '划分调度与存储边界' } },
    'arch-design': { kind: 'ok', output: { component: '调度器', duty: '统一分配时段与冲突裁决' } },
    'arch-review': { kind: 'ok', output: { sound: true, advice: '调度器保持无状态。' } },
    'arch-notes': { kind: 'ok', output: { note: '调度器可独立部署。' } },
    impl: { kind: 'ok', output: { task: '按架构实现编码与质检' } },
    'impl-code': { kind: 'ok', output: { ready: true, summary: '完成调度器实现与单测。' } },
    'impl-qa': { kind: 'ok', output: { pass: true, findings: 0 } },
    verdict: { kind: 'ok', structured: { choice: 'deliver', rationale: '实现就绪且质检零发现。', confidence: 0.9 } },
  }
}

/** 假 approvalPort（m1-gate 同形态）：decision 模式立即裁决。 */
function approvalPort({ decision = 'approve', ref = 'APR-T14F-15' } = {}) {
  const state = { calls: [], issued: new Map() }
  return {
    available: () => true,
    calls: state.calls,
    issued: state.issued,
    async request(request) {
      state.calls.push(request)
      state.issued.set(ref, { gateId: request.gateId, decision, source: 'human' })
      return { kind: 'decision', decision, source: 'human', ref }
    },
    verifyRef({ ref: queried, gateId }) {
      const found = state.issued.get(queried)
      if (!found || found.gateId !== gateId) return { valid: false, reason: 'unknown approvalRef' }
      return { valid: true, source: found.source, decision: found.decision }
    },
  }
}

/** dag 面单次 run 夹具。 */
async function runTemplate(def, { behaviors, gate, runId = 'R-T14F-15' } = {}) {
  const compiled = validateFlowDefinition(def, { engineFace: 'dag' })
  const clock = new VirtualClock(0, 10)
  const executor = new FakeSessionExecutor({ behaviors: behaviors ?? {} })
  const engine = new FlowEngine({
    executors: { default: executor, session: executor, judge: createJudgeExecutor({ executor }) },
    clock,
  })
  const journal = createMemoryJournal({ runId, recordVersion: 2, now: () => clock.now() })
  const request = { runId, journal, engineFace: 'dag' }
  if (gate !== undefined) request.approvalPort = gate
  const result = await engine.run(compiled, request)
  const entries = journal.snapshot()
  return { result, engine, journal, entries, executor, clock, runId }
}

const SESSION_IDS = [
  'prd', 'prd-draft', 'prd-check',
  'ux', 'ux-flows',
  'arch', 'arch-design', 'arch-review', 'arch-notes',
  'impl', 'impl-code', 'impl-qa',
]
const PLAN_PATHS = ['/prd', '/ux', '/arch', '/arch/arch-design', '/impl']

const findEntry = (entries, event, predicate = () => true) =>
  entries.find((entry) => entry.event === event && predicate(entry)) ?? null
const countEvent = (entries, event, predicate = () => true) =>
  entries.filter((entry) => entry.event === event && predicate(entry)).length

// ---------------------------------------------------------------------------
// [15-1] 编译与结构
// ---------------------------------------------------------------------------
test('[15-1] e2e-15 dag 面编译通过：limits 在 D-07 帽内、4 个根级子计划 + arch 嵌套 L2、gate onReject 有真实边、judge 闭集合法', () => {
  const def = loadTemplate()

  // flow 面应拒绝（subplan 仅 dag 面）——双面编译语义由 [17-x] 系列锁；此处只锁本模板的 dag 面。
  assert.throws(() => validateFlowDefinition(def, { engineFace: 'flow' }), (error) => error.code === 'E_DSL_INVALID')

  const compiled = validateFlowDefinition(def, { engineFace: 'dag' })
  assert.ok(compiled.flow, 'dag 面应编译通过')

  // P1-1（复核）：异族路由在 DSL 显形——终局 judge 与实现 session 不同 provider（METHODS M4）
  const verdictJudge = def.nodes.find((node) => node.id === 'verdict')
  const implWorker = def.nodes.find((node) => node.id === 'impl')
  assert.ok(verdictJudge?.config?.agentOptions?.provider && verdictJudge.config.agentOptions.model, '终局 judge 必须携带 agentOptions')
  assert.ok(implWorker?.config?.agentOptions?.provider, 'impl session 必须携带 agentOptions')
  assert.notEqual(verdictJudge.config.agentOptions.provider, implWorker.config.agentOptions.provider, '终局 judge 与实现 worker 必须异构')

  // limits 落在 D-07 帽内（maxNodes≤64 / maxConcurrency≤5 / maxRunMs≤14_400_000 / nodeTimeoutMs≤1_200_000）
  assert.equal(def.limits.maxNodes, 40)
  assert.equal(def.limits.maxConcurrency, 3)
  assert.equal(def.limits.maxRunMs, 7_200_000)
  assert.equal(def.limits.nodeTimeoutMs, 900_000)

  // 结构：根层 4 个 subplan 父节点；arch 的子节点 arch-design 再嵌一层
  const rootSessions = def.nodes.filter((node) => node.type === 'session')
  const parents = rootSessions.filter((node) => node.config.subplan)
  assert.deepEqual(parents.map((node) => node.id).sort(), ['arch', 'impl', 'prd', 'ux'])
  const archSub = def.nodes.find((node) => node.id === 'arch').config.subplan
  const archDesign = archSub.nodes.find((node) => node.id === 'arch-design')
  assert.equal(archDesign.config.subplan.mode, 'declared', 'arch-design 应内嵌 L2 子计划（两层嵌套）')
  assert.equal(archDesign.config.subplan.share, 0.6)

  // 失败策略：prd=degrade，其余=fail；份额齐备
  assert.equal(def.nodes.find((node) => node.id === 'prd').config.onChildFailed, 'degrade')
  for (const id of ['ux', 'arch', 'impl']) {
    assert.equal(def.nodes.find((node) => node.id === id).config.onChildFailed, 'fail')
  }
  assert.deepEqual(parents.map((node) => node.config.subplan.share).sort(), [0.15, 0.2, 0.3, 0.35])

  // gate onReject 路由目标必须是真实防边目标
  const gate = def.nodes.find((node) => node.id === 'gate-sign')
  assert.equal(gate.config.onReject.policy, 'route')
  assert.ok(def.edges.some((edge) => edge.from === 'gate-sign' && edge.to === gate.config.onReject.to), 'onReject 目标必须有真实 gate→to 边')

  // judge：闭集 / minConfidence / onInvalid=fallback + fallbackVar（P2a：不再在 variables 预置开关）
  const judge = def.nodes.find((node) => node.id === 'verdict')
  assert.deepEqual(judge.config.choices, ['deliver', 'rework', 'escalate'])
  assert.equal(judge.config.minConfidence, 0.6)
  assert.equal(judge.config.onInvalid, 'fallback')
  assert.equal(judge.config.fallbackVar, 'judgeFallback')
  assert.equal(def.variables.judgeFallback, undefined, 'judgeFallback 不再预置在 variables（fallback 触发时才写入，默认路径零污染）')
  // fallback 路由条件并入 escalate 出边（同节点对只允许一条边）：when = or(choice=escalate, @vars.judgeFallback)
  const escalateEdge = def.edges.find((edge) => edge.from === 'verdict' && edge.to === 'end-escalate')
  assert.ok(escalateEdge, 'verdict→end-escalate 边应存在')
  assert.deepEqual(
    escalateEdge.when,
    { or: [{ eq: ['@nodes.verdict.output.choice', 'escalate'] }, { eq: ['@vars.judgeFallback', true] }] },
    'escalate 出边应为 or(choice=escalate, judgeFallback) 复合条件',
  )
})

// ---------------------------------------------------------------------------
// [15-2] 全绿路径
// ---------------------------------------------------------------------------
test('[15-2] 全绿路径：approve + judge deliver → SUCCEEDED；12 个 session 全部 spawned/settled；终点值跨层合成', { timeout: 60_000 }, async () => {
  const { result, entries, executor } = await runTemplate(loadTemplate(), {
    behaviors: greenBehaviors(),
    gate: approvalPort({ decision: 'approve' }),
  })

  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  // 12 个业务 session + judge 会话全部被驱动（FakeSessionExecutor 零 default 兜底）
  for (const id of SESSION_IDS) {
    assert.ok(executor.calls().some((call) => call.nodeId === id), `会话 ${id} 应被执行`)
  }
  const verdictSpawned = countEvent(entries, JOURNAL_EVENT.NODE_SPAWNED, (e) => e.payload?.nodeId === 'verdict')
  assert.ok(verdictSpawned >= 1, 'judge 节点应有 node/spawned')

  // 终点值：end-deliver 合成跨层引用
  const delivered = result.nodes['end-deliver']
  assert.equal(delivered.status, 'succeeded')
  assert.deepEqual(delivered.output, {
    result: {
      shipped: true,
      verdict: 'deliver',
      prd_theme: '为忙碌人群自动排期',
      impl_summary: '完成调度器实现与单测。',
    },
  })

  // gate 决策链路：approve 走向 verdict；end-rework 的 route 边带 when（decision=reject 才放行），
  // 因此 approve 路径下 end-rework 仅以 skipped 收口（无第二次终局执行）
  const gateDecided = findEntry(entries, 'gate/decided')
  assert.ok(gateDecided, '应有 gate/decided')
  assert.equal(gateDecided.payload.decision, 'approve')
  const reworkSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'end-rework')
  assert.equal(reworkSettled?.payload.status ?? 'not-settled', 'skipped', 'approve 路径 end-rework 应 skipped（route 边受 when 约束）')

  // P1/P2：judge 正常路径的变量落账——shipVerdict 写入（io.setVariables @result.choice）；
  // fallback 未触发 → judgeFallback 不应出现在变量池（变量污染断言）
  const verdictSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'verdict')
  assert.equal(verdictSettled?.payload.status, 'succeeded')
  assert.deepEqual(verdictSettled?.payload.varWrites, { shipVerdict: 'deliver' }, 'judge 正常路径 varWrites 应只含 shipVerdict')
  assert.equal(result.variables?.shipVerdict, 'deliver')
  assert.equal(result.variables?.judgeFallback, undefined, '正常路径 fallback 不应写 judgeFallback')
  assert.equal(verdictSettled?.payload.fallback ?? false, false)
})

// ---------------------------------------------------------------------------
// [15-3] 账本全序
// ---------------------------------------------------------------------------
test('[15-3] 账本全序：plan/opened×5、plan/closed×5；嵌套 /arch/arch-design 先于 /arch 收口；validateLedgerPathOrder 零违例', { timeout: 60_000 }, async () => {
  const { entries } = await runTemplate(loadTemplate(), {
    behaviors: greenBehaviors(),
    gate: approvalPort({ decision: 'approve' }),
  })

  const opened = entries.filter((entry) => entry.event === JOURNAL_EVENT.PLAN_OPENED).map((entry) => entry.payload.path)
  const closed = entries.filter((entry) => entry.event === JOURNAL_EVENT.PLAN_CLOSED).map((entry) => entry.payload.path)
  assert.equal(opened.length, 5, `plan/opened 应恰 5 条（4 根级 + 1 嵌套）：${JSON.stringify(opened)}`)
  assert.equal(closed.length, 5, `plan/closed 应恰 5 条：${JSON.stringify(closed)}`)
  for (const planPath of PLAN_PATHS) {
    assert.ok(opened.includes(planPath), `子计划 ${planPath} 应有 plan/opened`)
    assert.ok(closed.includes(planPath), `子计划 ${planPath} 应有 plan/closed`)
    const openSeq = entries.find((entry) => entry.event === JOURNAL_EVENT.PLAN_OPENED && entry.payload.path === planPath).seq
    const closeSeq = entries.find((entry) => entry.event === JOURNAL_EVENT.PLAN_CLOSED && entry.payload.path === planPath).seq
    assert.ok(openSeq < closeSeq, `${planPath} opened(${openSeq}) 应早于 closed(${closeSeq})`)
  }

  // 嵌套先父收口：/arch/arch-design 的 closed 序 < /arch 的 closed 序
  const archClosed = entries.find((entry) => entry.event === JOURNAL_EVENT.PLAN_CLOSED && entry.payload.path === '/arch').seq
  const nestedClosed = entries.find((entry) => entry.event === JOURNAL_EVENT.PLAN_CLOSED && entry.payload.path === '/arch/arch-design').seq
  assert.ok(nestedClosed < archClosed, `嵌套子计划(${nestedClosed}) 应先于父计划(${archClosed})收口`)

  // 全序校验器零违例
  const ledger = validateLedgerPathOrder(entries)
  assert.deepEqual(ledger.violations, [], JSON.stringify(ledger.violations))

  // run 首尾
  assert.equal(entries[0].event, JOURNAL_EVENT.RUN_CREATED)
  assert.equal(entries[entries.length - 1].event, JOURNAL_EVENT.RUN_ENDED)
})

// ---------------------------------------------------------------------------
// [15-4] gate 拒绝短路
// ---------------------------------------------------------------------------
test('[15-4] gate 拒绝：onReject route → end-rework；verdict 及其三分支零 node/spawned、end-deliver/end-escalate 零 settled', { timeout: 60_000 }, async () => {
  const { result, entries } = await runTemplate(loadTemplate(), {
    behaviors: greenBehaviors(),
    gate: approvalPort({ decision: 'reject' }),
  })

  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  const rework = result.nodes['end-rework']
  assert.equal(rework.status, 'succeeded')
  // verdict 未执行（gate 短路）→ if 算子落到常量分支
  assert.deepEqual(rework.output, { result: { shipped: false, verdict: 'gate-rejected' } })

  const verdictSpawned = countEvent(entries, JOURNAL_EVENT.NODE_SPAWNED, (e) => e.payload?.nodeId === 'verdict')
  assert.equal(verdictSpawned, 0, 'gate 拒绝后 judge 不得被 spawn')
  for (const id of ['end-deliver', 'end-escalate']) {
    const settled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === id)
    assert.ok(settled, `${id} 应作为未选分支被收口（skipped）`)
    assert.equal(settled.payload.status, 'skipped', `未选出口应为 skipped 而非成功：${JSON.stringify(settled.payload)}`)
    assert.equal(countEvent(entries, JOURNAL_EVENT.NODE_SPAWNED, (e) => e.payload?.nodeId === id), 0, `${id} 是原生节点无会话，但以 skipped 收口`)
  }
  const gateDecided = findEntry(entries, 'gate/decided')
  assert.equal(gateDecided.payload.decision, 'reject')

  // 已完成的前置阶段（12 会话中的 prd/ux/arch/impl 生产线）仍在账上——拒绝不回滚已完成工作
  for (const id of SESSION_IDS) {
    if (id === 'verdict') continue
    assert.ok(entries.some((entry) => entry.payload?.nodeId === id && entry.event === JOURNAL_EVENT.NODE_SETTLED), `${id} 应已 settle（拒绝不回滚前置阶段）`)
  }
})

// ---------------------------------------------------------------------------
// [15-5] 子计划失败降级（degrade）
// ---------------------------------------------------------------------------
test('[15-5] 子失败降级：prd-check 失败 + onChildFailed=degrade → 流水线继续；prd 父节点 succeeded、输出为父自身会话输出；plan/closed 载荷如实', { timeout: 60_000 }, async () => {
  const behaviors = greenBehaviors()
  behaviors['prd-check'] = { kind: 'error', code: 'E_FAKE_REVIEW', message: '评审通道故障' }
  const { result, entries } = await runTemplate(loadTemplate(), {
    behaviors,
    gate: approvalPort({ decision: 'approve' }),
  })

  assert.equal(result.status, 'completed_with_errors', 'degrade：子计划有失败但流水线走完 → 终态 completed_with_errors（如实记账而非伪成功）')
  // 父节点最终 succeeded，且输出 = 父自身 session 输出 + child 子树契约（combine own：ownOutput 为普通对象 → {...own, child}）
  const prdNode = result.nodes.prd
  assert.equal(prdNode.status, 'succeeded')
  assert.equal(prdNode.output.theme, '为忙碌人群自动排期')
  assert.equal(prdNode.output.headline, '智能日程助手 PRD')
  assert.equal(prdNode.output.child.status, 'failed', 'child 契约应如实记录子计划失败终态')
  assert.equal(prdNode.output.child.error.childPath, '/prd', 'child 契约 error.childPath 应指向失败子计划')
  assert.equal(prdNode.output.child.error.code, 'E_FAKE_REVIEW', 'child 契约应携带子计划错误码')
  // 后续阶段照常执行
  for (const id of ['ux-flows', 'arch-review', 'impl-qa']) {
    assert.ok(entries.some((entry) => entry.payload?.nodeId === id && entry.event === JOURNAL_EVENT.NODE_SETTLED), `${id} 应照常执行`)
  }
  // /prd 子计划 closed 且载荷记录失败归因（closedReason 携带错误码）
  const prdClosed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED, (e) => e.payload.path === '/prd')
  assert.ok(prdClosed, '/prd 应有 plan/closed')
  assert.ok(
    JSON.stringify(prdClosed.payload).includes('E_FAKE_REVIEW') || prdClosed.payload.status === 'degraded',
    `plan/closed 载荷应如实记录降级原因：${JSON.stringify(prdClosed.payload)}`,
  )
  assert.deepEqual(validateLedgerPathOrder(entries).violations, [])
})

// ---------------------------------------------------------------------------
// [15-6] 子计划失败即停（fail）
// ---------------------------------------------------------------------------
test('[15-6] 子失败即停：impl-code 失败 + onChildFailed=fail → run FAILED；gate/judge 零执行', { timeout: 60_000 }, async () => {
  const behaviors = greenBehaviors()
  behaviors['impl-code'] = { kind: 'error', code: 'E_FAKE_BUILD', message: '编码会话故障' }
  const { result, entries } = await runTemplate(loadTemplate(), {
    behaviors,
    gate: approvalPort({ decision: 'approve' }),
  })

  assert.equal(result.status, 'failed')
  assert.equal(result.error.code, 'E_FAKE_BUILD', `错误码应透传：${JSON.stringify(result.error)}`)
  assert.equal(countEvent(entries, JOURNAL_EVENT.NODE_SPAWNED, (e) => e.payload?.nodeId === 'gate-sign'), 0, 'impl 失败后 gate 不应执行')
  assert.equal(countEvent(entries, JOURNAL_EVENT.NODE_SPAWNED, (e) => e.payload?.nodeId === 'verdict'), 0, 'impl 失败后 judge 不应执行')
  assert.equal(countEvent(entries, JOURNAL_EVENT.NODE_SPAWNED, (e) => e.payload?.nodeId === 'impl-qa'), 0, 'impl-code 失败后同计划后续节点不应执行')
  // 前置阶段已完成——失败不回滚
  for (const id of ['prd-draft', 'ux-flows', 'arch-notes']) {
    assert.ok(entries.some((entry) => entry.payload?.nodeId === id && entry.event === JOURNAL_EVENT.NODE_SETTLED), `${id} 应已 settle`)
  }
  assert.deepEqual(validateLedgerPathOrder(entries).violations, [])
})

// ---------------------------------------------------------------------------
// [15-7] judge 分支矩阵
// ---------------------------------------------------------------------------
test('[15-7] judge 分支矩阵：rework → end-rework（verdict 字段透传）；escalate → end-escalate', { timeout: 60_000 }, async () => {
  for (const choice of ['rework', 'escalate']) {
    const behaviors = greenBehaviors()
    behaviors.verdict = { kind: 'ok', structured: { choice, rationale: '裁决理由。', confidence: 0.8 } }
    const { result, entries } = await runTemplate(loadTemplate(), {
      behaviors,
      gate: approvalPort({ decision: 'approve' }),
    })

    assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
    const target = result.nodes[`end-${choice}`]
    assert.equal(target.status, 'succeeded', `choice=${choice} 应走 end-${choice}`)
    assert.equal(target.output.result.verdict, choice)
    assert.equal(target.output.result.shipped, false)
    // 未选中的出口以 skipped 收口（不是成功）；全部业务会话只跑一遍（零重跑）
    const otherChoice = choice === 'rework' ? 'end-escalate' : 'end-rework'
    const otherSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === otherChoice)
    assert.equal(otherSettled?.payload.status, 'skipped', `未选出口 ${otherChoice} 应 skipped`)
    for (const id of SESSION_IDS) {
      assert.equal(countEvent(entries, JOURNAL_EVENT.NODE_SPAWNED, (e) => e.payload?.nodeId === id), 1, `${id} 恰一次 spawn`)
    }
  }
})

// ---------------------------------------------------------------------------
// [15-8] 变量/配置守卫（编译期闭集）
// ---------------------------------------------------------------------------
test('[15-8] 配置守卫：session 节点非法 config 键被拒（CONFIG_KEYS_BY_TYPE 闭集）；占位符静态校验拒绝未声明变量引用', () => {
  // 配置闭集守卫：session 节点非法 config 键 → E_DSL_INVALID（schema 层 CONFIG_KEYS_BY_TYPE）
  const def = loadTemplate()
  const mutated = structuredClone(def)
  const prdNode = mutated.nodes.find((node) => node.id === 'prd')
  prdNode.config.unknownExtraKey = 'x'
  assert.throws(
    () => validateFlowDefinition(mutated, { engineFace: 'dag' }),
    (error) => {
      assert.equal(error.code, 'E_DSL_INVALID')
      assert.ok(error.details.violations.some((item) => String(item.path ?? '').includes('unknownExtraKey')), JSON.stringify(error.details.violations))
      return true
    },
  )

  // @vars 静态守卫（A5）：end 值引用未声明变量 → E_FLOW_VAR_UNKNOWN（prompt 的 {{vars.*}} 是渲染期宽容，不算编译错误）
  const mutatedVars = structuredClone(def)
  const deliverNode = mutatedVars.nodes.find((node) => node.id === 'end-deliver')
  deliverNode.config.value = { obj: { shipped: '@vars.missingProduct' } }
  assert.throws(
    () => validateFlowDefinition(mutatedVars, { engineFace: 'dag' }),
    (error) => {
      assert.ok(error.code === 'E_FLOW_VAR_UNKNOWN' || (error.code === 'E_DSL_INVALID' && error.details?.violations?.some((item) => item.code === 'E_FLOW_VAR_UNKNOWN')), `顶层码应为 E_FLOW_VAR_UNKNOWN：${error.code}`)
      return true
    },
  )
})

// ---------------------------------------------------------------------------
// [15-9] judge onInvalid=fallback 路径（P2a）
// ---------------------------------------------------------------------------
test('[15-9] judge 输出无效（choice 越权）→ onInvalid=fallback 落 judgeFallback=true：不写 shipVerdict、verdict 节点 succeeded/output=null、路由到 end-escalate（judgeFallback 分支）', { timeout: 60_000 }, async () => {
  // 越权 choice（不在 choices 闭集）→ judge 结构校验失败 → E_OUTPUT_INVALID → onInvalid='fallback'
  const behaviors = greenBehaviors()
  behaviors.verdict = { kind: 'ok', structured: { choice: 'nope', rationale: '越权选择。', confidence: 0.9 } }
  const { result, entries } = await runTemplate(loadTemplate(), {
    behaviors,
    gate: approvalPort({ decision: 'approve' }),
  })

  // fallback 是显式降级：run 与 judge 节点均 succeeded（不是失败）
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(result.nodes.verdict.status, 'succeeded')
  assert.equal(result.nodes.verdict.output, null, 'fallback 无判定 output')

  // 变量池：只写 fallbackVar=true；不写 io.setVariables 的 shipVerdict
  assert.equal(result.variables?.judgeFallback, true)
  assert.equal(result.variables?.shipVerdict, undefined, 'fallback 路径不写 shipVerdict')
  const verdictSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'verdict')
  assert.equal(verdictSettled?.payload.status, 'succeeded')
  assert.equal(verdictSettled?.payload.output, null)
  assert.equal(verdictSettled?.payload.fallback, true)
  assert.equal(verdictSettled?.payload.fallbackVar, 'judgeFallback')
  assert.equal(verdictSettled?.payload.fallbackReason, 'E_OUTPUT_INVALID')
  assert.deepEqual(verdictSettled?.payload.varWrites, { judgeFallback: true })

  // 路由：fallback 边（when @vars.judgeFallback）→ end-escalate，值走 if 分支一
  assert.equal(result.nodes['end-escalate'].status, 'succeeded')
  assert.deepEqual(result.nodes['end-escalate'].output, { result: { shipped: false, escalated: true, judgeFallback: true } })
  // 正常出口 skipped；end-rework 仍 skipped（gate approve）
  for (const id of ['end-deliver', 'end-rework']) {
    const settled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === id)
    assert.equal(settled?.payload.status ?? 'not-settled', 'skipped', `${id} 应 skipped`)
  }
  assert.deepEqual(validateLedgerPathOrder(entries).violations, [])
})
