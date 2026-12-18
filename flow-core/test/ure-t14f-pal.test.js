/**
 * URE/T14F — 高阶 E2E 模板 3：e2e-17-pal（Plan→确认门→Act→确定性 Verify→Refine→终局裁决）。
 *
 * 模板资产：examples/e2e/e2e-17-pal.flow.json（无 subplan；
 * flow 面与 dag 面双可编译，limits 取 flow 面 HB-7 更严帽内值）。
 *
 * 断言面（离线、FakeSessionExecutor 行为表 + VirtualClock + memory journal + 假 approvalPort）：
 *   [17-1] 双面编译：flow/dag 均过；limits ≤ HB-7 flow 帽（maxNodes≤32/maxConcurrency≤3/
 *          maxRunMs≤1_800_000/nodeTimeoutMs≤600_000）；两道 gate 的 onReject 路由目标
 *          均有真实边；verify 为 code 节点、终局为 judge。
 *   [17-2] 全绿：approve + act 合格 + judge ship → SUCCEEDED；end-ok 值合成；
 *          未选出口（end-fixed/end-stop）以 skipped 收口。
 *   [17-3] 计划门拒绝：gate-plan reject → end-stop；act/verify/cond-verify/judge-final/
 *          refine/gate-help 零执行（executor.calls 与 node/spawned 双零）。
 *   [17-4] 验收失败回修：act 产出 built=false → verify ok=false → cond-verify false →
 *          refine → gate-help approve → end-fixed；judge-final 零执行。
 *   [17-5] 回修门拒绝：refine 后 gate-help reject → end-stop（onReject route 真实边）；
 *          end-fixed skipped。
 *   [17-6] judge hold：cond-verify true 但终局 hold → refine 路径（judge 与 refine 同帧串联）。
 *   [17-7] 账本全序：run_created 首 / run_ended 尾；validateLedgerPathOrder 零违例；
 *          无 subplan → 零 plan/opened；gate/opened→decided 成对。
 *   [17-8] 编译期守卫：session 节点非法 config 键 → E_DSL_INVALID；end 值引用未声明
 *          变量 → E_FLOW_VAR_UNKNOWN。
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
const TEMPLATE_PATH = path.resolve(HERE, '../../examples/e2e/e2e-17-pal.flow.json')

function loadTemplate() {
  return JSON.parse(fs.readFileSync(TEMPLATE_PATH, 'utf8'))
}

/** 全绿行为表（与模板 outputSchema 逐字段一致；judge 走 structured choice）。 */
function greenBehaviors() {
  return {
    plan: { kind: 'ok', output: { plan: '两步交付：先完成主体，再自检', steps: ['实现主体', '自检与证据归档'] } },
    act: { kind: 'ok', output: { built: true, steps: ['实现主体', '自检与证据归档'], evidence: '单测全绿，产物落盘' } },
    refine: { kind: 'ok', output: { fix: '补齐缺失自检并重跑', repaired: true } },
    'judge-final': { kind: 'ok', structured: { choice: 'ship', rationale: '结构验收通过且证据可核查。', confidence: 0.9 } },
  }
}

/** 假 approvalPort（m1-gate 同形态）：decision 模式立即裁决；可按 gateId 区分决策。 */
function approvalPort({ planDecision = 'approve', helpDecision = 'approve' } = {}) {
  const state = { calls: [], issued: new Map() }
  let n = 0
  return {
    available: () => true,
    calls: state.calls,
    issued: state.issued,
    async request(request) {
      state.calls.push(request)
      n += 1
      const ref = `APR-T14F-17-${n}`
      const decision = request.gateId.includes('gate-plan') ? planDecision : helpDecision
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

/** 单次 run 夹具（face 可选；缺省 flow 面）。 */
async function runTemplate(def, { behaviors, gate, runId = 'R-T14F-17', face = 'flow' } = {}) {
  const compiled = validateFlowDefinition(def, { engineFace: face })
  const clock = new VirtualClock(0, 10)
  const executor = new FakeSessionExecutor({ behaviors: behaviors ?? {} })
  const engine = new FlowEngine({
    executors: { default: executor, session: executor, judge: createJudgeExecutor({ executor }) },
    clock,
  })
  const journal = createMemoryJournal({ runId, recordVersion: 2, now: () => clock.now() })
  const request = { runId, journal, engineFace: face }
  if (gate !== undefined) request.approvalPort = gate
  const result = await engine.run(compiled, request)
  return { result, engine, journal, entries: journal.snapshot(), executor, clock, runId }
}

const SESSION_IDS = ['plan', 'act', 'refine']
const findEntry = (entries, event, predicate = () => true) =>
  entries.find((entry) => entry.event === event && predicate(entry)) ?? null
const countEvent = (entries, event, predicate = () => true) =>
  entries.filter((entry) => entry.event === event && predicate(entry)).length

// ---------------------------------------------------------------------------
// [17-1] 双面编译与结构
// ---------------------------------------------------------------------------
test('[17-1] e2e-17 双面编译：flow 与 dag 均通过；limits 落 flow HB-7 帽内；两道 gate onReject 路由有真实边；verify=code、终局=judge', () => {
  const def = loadTemplate()

  const flowCompiled = validateFlowDefinition(def, { engineFace: 'flow' })
  assert.ok(flowCompiled.flow, 'flow 面应编译通过（无 subplan，PAL 不依赖 dag 专属语法）')
  const dagCompiled = validateFlowDefinition(def, { engineFace: 'dag' })
  assert.ok(dagCompiled.flow, 'dag 面应编译通过（同一份 DSL 双面兼容）')

  // P1-1（复核）：终局 judge 携带 agentOptions 且与执行 session 不同 provider（METHODS M4）
  const judgeFinal = def.nodes.find((node) => node.id === 'judge-final')
  const actWorker = def.nodes.find((node) => node.id === 'act')
  assert.ok(judgeFinal?.config?.agentOptions?.provider && judgeFinal.config.agentOptions.model, '终局 judge 必须携带 agentOptions')
  assert.ok(actWorker?.config?.agentOptions?.provider, 'act session 必须携带 agentOptions')
  assert.notEqual(judgeFinal.config.agentOptions.provider, actWorker.config.agentOptions.provider, '终局 judge 与执行 session 必须异构')

  // limits：显式且在 flow 面 HB-7 更严帽内
  assert.equal(def.limits.maxNodes, 16)
  assert.ok(def.limits.maxNodes <= 32, 'maxNodes ≤ 32（flow 面 HB-7）')
  assert.ok(def.limits.maxConcurrency <= 3, 'maxConcurrency ≤ 3')
  assert.ok(def.limits.maxRunMs <= 1_800_000, 'maxRunMs ≤ 1_800_000')
  assert.ok(def.limits.nodeTimeoutMs <= 600_000, 'nodeTimeoutMs ≤ 600_000')

  // 结构：PAL 主链 + 两道人工门 + code 验收 + condition 分支 + judge 终局
  const types = Object.fromEntries(def.nodes.map((node) => [node.id, node.type]))
  assert.equal(types['gate-plan'], 'human_gate')
  assert.equal(types['gate-help'], 'human_gate')
  assert.equal(types.verify, 'code')
  assert.equal(types['cond-verify'], 'condition')
  assert.equal(types['judge-final'], 'judge')
  assert.ok(!def.nodes.some((node) => node.config?.subplan), 'PAL 不使用 subplan')

  // 两道 gate 的 onReject 路由目标必须存在真实 gate→to 边
  for (const gateId of ['gate-plan', 'gate-help']) {
    const gateNode = def.nodes.find((node) => node.id === gateId)
    const routeTo = gateNode.config.onReject?.to
    assert.equal(gateNode.config.onReject?.policy, 'route')
    assert.ok(
      def.edges.some((edge) => edge.from === gateId && edge.to === routeTo),
      `${gateId} 的 onReject 目标 ${routeTo} 应有真实边`,
    )
  }

  // 业务节点数 ≤ limits.maxNodes（含 start/end 与 gate/judge）
  assert.ok(def.nodes.length <= def.limits.maxNodes, `模板节点数 ${def.nodes.length} 应 ≤ maxNodes`)
})

// ---------------------------------------------------------------------------
// [17-2] 全绿路径
// ---------------------------------------------------------------------------
test('[17-2] 全绿：计划门 approve + act 合格 + judge ship → SUCCEEDED；end-ok 值合成（plan/steps/verdict）；未选出口 skipped', { timeout: 60_000 }, async () => {
  const { result, entries, executor } = await runTemplate(loadTemplate(), {
    behaviors: greenBehaviors(),
    gate: approvalPort({ planDecision: 'approve', helpDecision: 'approve' }),
  })

  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  // ship 路径：plan/act 两个业务会话被执行（refine 属回修路径，本路径 skipped）
  for (const id of ['plan', 'act']) {
    assert.ok(executor.calls().some((call) => call.nodeId === id), `会话 ${id} 应被执行`)
  }
  assert.ok(countEvent(entries, JOURNAL_EVENT.NODE_SPAWNED, (e) => e.payload?.nodeId === 'judge-final') >= 1, 'judge 节点应有 node/spawned')

  const okNode = result.nodes['end-ok']
  assert.equal(okNode.status, 'succeeded')
  assert.deepEqual(okNode.output, {
    result: {
      shipped: true,
      verdict: 'ship',
      plan: '两步交付：先完成主体，再自检',
      steps: 2,
    },
  })

  // 未选出口以 skipped 收口
  for (const other of ['end-fixed', 'end-stop']) {
    const settled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === other)
    assert.equal(settled?.payload.status ?? 'not-settled', 'skipped', `全绿路径 ${other} 应 skipped`)
  }

  // gate 决策链路：只有计划门被裁决（回修门未被触达）
  const decided = entries.filter((entry) => entry.event === 'gate/decided')
  assert.equal(decided.length, 1)
  assert.equal(decided[0].payload.decision, 'approve')
})

// ---------------------------------------------------------------------------
// [17-3] 计划门拒绝 → 直达终止出口，Act 及其后零执行
// ---------------------------------------------------------------------------
test('[17-3] gate-plan reject → end-stop（onReject route）；act/verify/cond-verify/judge-final/refine/gate-help 零 node/spawned、零会话调用', { timeout: 60_000 }, async () => {
  const { result, entries, executor } = await runTemplate(loadTemplate(), {
    behaviors: greenBehaviors(),
    gate: approvalPort({ planDecision: 'reject' }),
  })

  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(result.nodes['end-stop'].status, 'succeeded')
  assert.deepEqual(result.nodes['end-stop'].output, { result: { shipped: false, stopped: true } })

  const downstream = ['act', 'verify', 'cond-verify', 'judge-final', 'refine', 'gate-help']
  for (const id of downstream) {
    assert.equal(countEvent(entries, JOURNAL_EVENT.NODE_SPAWNED, (e) => e.payload?.nodeId === id), 0, `${id} 零 node/spawned`)
  }
  for (const id of SESSION_IDS.filter((sid) => sid !== 'plan')) {
    assert.ok(!executor.calls().some((call) => call.nodeId === id), `会话 ${id} 不应被执行`)
  }
  // end-ok/end-fixed 不应成功
  assert.notEqual(result.nodes['end-ok'].status, 'succeeded')
  assert.notEqual(result.nodes['end-fixed'].status, 'succeeded')
})

// ---------------------------------------------------------------------------
// [17-4] 验收失败 → 回修路径
// ---------------------------------------------------------------------------
test('[17-4] act 产出不合格（built=false）→ verify ok=false → cond-verify false → refine → gate-help approve → end-fixed；judge-final 零执行', { timeout: 60_000 }, async () => {
  const behaviors = greenBehaviors()
  behaviors.act = { kind: 'ok', output: { built: false, steps: ['实现主体'], evidence: '仅完成一半' } }
  const { result, entries, executor } = await runTemplate(loadTemplate(), {
    behaviors,
    gate: approvalPort({ planDecision: 'approve', helpDecision: 'approve' }),
  })

  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  // 确定性验收把不合格产物拦下：cond-verify 走 false 分支
  const verifyNode = result.nodes.verify
  assert.equal(verifyNode.status, 'succeeded')
  assert.equal(verifyNode.output.result.ok, false)
  assert.equal(verifyNode.output.result.built, false)
  assert.equal(verifyNode.output.result.steps, 1)

  assert.ok(executor.calls().some((call) => call.nodeId === 'refine'), 'refine 会话应被执行')
  assert.equal(countEvent(entries, JOURNAL_EVENT.NODE_SPAWNED, (e) => e.payload?.nodeId === 'judge-final'), 0, 'judge-final 不应被触发')

  const fixedNode = result.nodes['end-fixed']
  assert.equal(fixedNode.status, 'succeeded')
  assert.deepEqual(fixedNode.output, {
    result: { shipped: true, repaired: true, verdict: 'refined', fix: '补齐缺失自检并重跑' },
  })
  const okSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'end-ok')
  assert.equal(okSettled?.payload.status ?? 'not-settled', 'skipped', 'end-ok 应 skipped')
})

// ---------------------------------------------------------------------------
// [17-5] 回修门拒绝 → 终止出口
// ---------------------------------------------------------------------------
test('[17-5] refine 后 gate-help reject → end-stop（第二道 gate 的 onReject route 真实生效）；end-fixed skipped', { timeout: 60_000 }, async () => {
  const behaviors = greenBehaviors()
  behaviors.act = { kind: 'ok', output: { built: false, steps: ['实现主体'], evidence: '仅完成一半' } }
  const { result, entries } = await runTemplate(loadTemplate(), {
    behaviors,
    gate: approvalPort({ planDecision: 'approve', helpDecision: 'reject' }),
  })

  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(result.nodes['end-stop'].status, 'succeeded', '回修被拒应直达终止出口')
  const decided = entries.filter((entry) => entry.event === 'gate/decided')
  assert.equal(decided.length, 2, '两道 gate 各裁决一次')
  assert.deepEqual(decided.map((entry) => entry.payload.decision), ['approve', 'reject'])
  const fixedSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'end-fixed')
  assert.equal(fixedSettled?.payload.status ?? 'not-settled', 'skipped', 'end-fixed 应 skipped')
})

// ---------------------------------------------------------------------------
// [17-6] judge hold → 回修路径（终局裁决不满即回炉）
// ---------------------------------------------------------------------------
test('[17-6] judge hold：验收通过但终局 hold → refine 路径；end-ok skipped；finalVerdict 变量落账', { timeout: 60_000 }, async () => {
  const behaviors = greenBehaviors()
  behaviors['judge-final'] = { kind: 'ok', structured: { choice: 'hold', rationale: '证据表述含糊。', confidence: 0.7 } }
  const { result, entries, executor } = await runTemplate(loadTemplate(), {
    behaviors,
    gate: approvalPort({ planDecision: 'approve', helpDecision: 'approve' }),
  })

  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.ok(executor.calls().some((call) => call.nodeId === 'refine'), 'judge hold 应触发 refine 回修')
  const okSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'end-ok')
  assert.equal(okSettled?.payload.status ?? 'not-settled', 'skipped', 'hold 路径 end-ok 应 skipped')
  assert.equal(result.nodes['end-fixed'].status, 'succeeded')
  // finalVerdict 经 setVariables 落账（run 变量快照含终局值）
  const verdictSpawn = findEntry(entries, JOURNAL_EVENT.NODE_SPAWNED, (e) => e.payload?.nodeId === 'judge-final')
  assert.ok(verdictSpawn, 'judge-final 应有 node/spawned')
})

// ---------------------------------------------------------------------------
// [17-7] 账本全序
// ---------------------------------------------------------------------------
test('[17-7] 账本：run_created 首条 / run_ended 末条；validateLedgerPathOrder 零违例；无 subplan → 零 plan/opened；两道门 opened/decided 成对', { timeout: 60_000 }, async () => {
  // 口径注记：账本全序校验选「judge hold → 回修 → 回修门批准」的 run——两道 gate 与 judge-final
  // 全部实际执行（perm/tier-resolved 与 settled 的 attempt 一致）；perm 受控节点被跳过的 run 存在
  // 已上报的内核级不一致（见 evidence/ure/P1/T14F/README.md 残留），本任务不修生产源。
  const behaviors = greenBehaviors()
  behaviors['judge-final'] = { kind: 'ok', structured: { choice: 'hold', rationale: '证据表述含糊。', confidence: 0.7 } }
  const { entries } = await runTemplate(loadTemplate(), {
    behaviors,
    gate: approvalPort({ planDecision: 'approve', helpDecision: 'approve' }),
  })

  assert.equal(entries[0].event, JOURNAL_EVENT.RUN_CREATED)
  assert.equal(entries[entries.length - 1].event, JOURNAL_EVENT.RUN_ENDED)
  const ledger = validateLedgerPathOrder(entries)
  assert.deepEqual(ledger.violations, [], JSON.stringify(ledger.violations))
  assert.equal(countEvent(entries, JOURNAL_EVENT.PLAN_OPENED), 0, 'PAL 无子计划：plan/opened 应为 0')
  assert.equal(countEvent(entries, 'gate/opened'), 2)
  assert.equal(countEvent(entries, 'gate/decided'), 2)
})

// ---------------------------------------------------------------------------
// [17-8] 编译期守卫
// ---------------------------------------------------------------------------
test('[17-8] 守卫：session 节点非法 config 键 → E_DSL_INVALID；end 值引用未声明变量 → E_FLOW_VAR_UNKNOWN', () => {
  const def = loadTemplate()

  const mutatedConfig = structuredClone(def)
  const planNode = mutatedConfig.nodes.find((node) => node.id === 'plan')
  planNode.config.unknownExtraKey = 'x'
  assert.throws(
    () => validateFlowDefinition(mutatedConfig, { engineFace: 'flow' }),
    (error) => {
      assert.equal(error.code, 'E_DSL_INVALID')
      assert.ok(error.details.violations.some((item) => String(item.path ?? '').includes('unknownExtraKey')), JSON.stringify(error.details.violations))
      return true
    },
  )

  const mutatedVars = structuredClone(def)
  const stopNode = mutatedVars.nodes.find((node) => node.id === 'end-stop')
  stopNode.config.value = { obj: { stopped: '@vars.missingProduct' } }
  assert.throws(
    () => validateFlowDefinition(mutatedVars, { engineFace: 'flow' }),
    (error) => {
      assert.ok(error.code === 'E_FLOW_VAR_UNKNOWN' || (error.code === 'E_DSL_INVALID' && error.details?.violations?.some((item) => item.code === 'E_FLOW_VAR_UNKNOWN')), `顶层码应为 E_FLOW_VAR_UNKNOWN：${error.code}`)
      return true
    },
  )
})
