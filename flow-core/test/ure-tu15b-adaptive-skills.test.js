/**
 * D-08 / T-U15b（PR-05）：adaptive 动态子计划运行期校验的技能目录透传回归。
 *
 * 缺口（GAP-1）：runAdaptiveSubplan 裸 DSL 分支的 validateFlowDefinition 此前未透传引擎
 * skillCatalog → 动态子计划内 session 节点声明静态 config.skills 时恒 E_SKILL_CATALOG_MISSING
 * （被包成 E_SUBPLAN_INVALID）。修复 = 校验时解包引擎目录传入（与 executors.js 组装侧同式：
 * {catalog, sha256} 包装 → 取 .catalog；直构造裸记录原样透传）。
 *
 * 覆盖：
 *   [SK-1] 配置目录（{catalog, sha256} 包装、normalize 后）+ 裸 DSL 动态子计划静态 skills：
 *          编译+执行成功；子帧执行器 ctx 继承目录（经 createBridgeExecutor 组装的提示词验证：
 *          基座 + '\n\n' + brief 正文、NODE_ID 已替换——组装只消费 ctx.skillCatalog）。
 *   [SK-2] 未配置目录（null）+ 同样静态 skills：fail-closed E_SUBPLAN_INVALID
 *          （reason=plan-invalid、causeCode=E_DSL_INVALID、causeDetails.violations 含
 *          E_SKILL_CATALOG_MISSING），且不落 plan/opened（校验失败零副作用）。
 *   [SK-3] 预编译 {flow, graph} 直传形状（无 skills）：跳过重校验、执行成功——既有 D-08 行为不变。
 *   [SK-4] 裸 DSL 动态子计划无 skills 且未配目录：不受影响（不因缺目录而收紧无 skills 计划）。
 *   [SK-5] 预编译 {flow, graph} 带静态 skills（适配层 bare-DSL 路径经 compileForEngine 已带目录编译
 *          的产物形状）：内核不重做静态校验（信任编译产物），运行期组装与裸 DSL 分支同源消费
 *          ctx 目录——两分支语义一致。
 *   [SK-6] 预编译产物的目录分歧（D5 同场景在 adaptive 路径）：产物用「含 ghost 的目录」编译
 *          （内核不重校验故放行到执行）→ 运行期组装对「部署目录」fail-closed E_SKILL_UNKNOWN
 *          （子计划 failed、{ok:false} 返回、父 run 仍成功）——预编译分支的技能防线 = 运行期
 *          compose，非编译期。
 *   [SK-7] 同构缺口收口（engine._prepare 裸 DSL dag 面）：engine.run 直收裸 DSL 且根层节点
 *          声明静态 skills——配目录成功（_prepare 校验透传 + 运行期组装）；无目录 fail-closed
 *          E_DSL_INVALID（violations 含 E_SKILL_CATALOG_MISSING）。预编译 {flow, graph} 走
 *          _prepare 原样透传分支、不经校验路径——插件/适配层先编译不受影响（SK-3/SK-5 同证）。
 *
 * 夹具：真实 FlowEngine 内核 + createBridgeExecutor 桥接的自定义适配执行器
 * （节点内调用引擎控制面 runAdaptiveSubplan，不真起 DSH 会话——同 ure-adaptive-subplan.test.js）。
 */
import test from 'node:test'
import assert from 'node:assert/strict'

import {
  FlowEngine,
  JOURNAL_EVENT,
  VirtualClock,
  createBridgeExecutor,
  createMemoryJournal,
  normalizeSkillCatalog,
  validateFlowDefinition,
} from '../index.js'
import { flowDef, sessionNode } from './helpers.mjs'

const t = (name, fn) => test(name, { timeout: 60_000 }, fn)

const startNode = () => ({ id: 'start', type: 'start', title: 'start' })
const endNode = () => ({ id: 'end', type: 'end', title: 'end' })

/** 测试用目录记录（brief 无 params、用 NODE_ID 内置占位——同 ure-tu15a-skills.test.js 夹具）。 */
function catalogRecord(...extraTemplates) {
  return {
    catalogId: 'dsh-core-skill-catalog',
    version: '2026-12-17',
    description: 'T-U15b 测试目录',
    templates: [
      {
        id: 'brief',
        version: '1.0',
        name: '极简简报',
        promptTemplate: '只输出三行以内的结论简报（技能：brief，节点 <<NODE_ID>>）。',
      },
      ...extraTemplates,
    ],
  }
}

/** 引擎选项形状的目录（createEngine normalize 后的 { catalog, sha256 } 包装）。 */
function engineSkillCatalog() {
  return { catalog: normalizeSkillCatalog(catalogRecord()), sha256: 'a'.repeat(64) }
}

/** schema 消费形状（normalize 后的目录记录）。 */
function skillCatalogRecord() {
  return normalizeSkillCatalog(catalogRecord())
}

/** 子计划：session 节点 w 声明静态 config.skills（append 模式、真实模板 id）。 */
function skillsChildPlan(skillId = 'brief') {
  return flowDef({
    id: 'adaptive-skills-child',
    nodes: [
      startNode(),
      sessionNode('w', { config: { prompt: 'w 的基座。', skills: [{ id: skillId, mode: 'append' }] } }),
      endNode(),
    ],
    edges: [
      { from: 'start', to: 'w' },
      { from: 'w', to: 'end' },
    ],
  })
}

/** 子计划：无 skills（回归基线）。 */
function noSkillsChildPlan() {
  return flowDef({
    id: 'adaptive-noskills-child',
    nodes: [
      startNode(),
      sessionNode('w', { config: { prompt: 'w 的基座。' } }),
      endNode(),
    ],
    edges: [
      { from: 'start', to: 'w' },
      { from: 'w', to: 'end' },
    ],
  })
}

function rootDef() {
  return flowDef({
    id: 'ure-tu15b-adaptive-skills-root',
    nodes: [
      startNode(),
      sessionNode('auto', { config: { subplan: { mode: 'adaptive', share: 0.5 } } }),
      endNode(),
    ],
    edges: [
      { from: 'start', to: 'auto' },
      { from: 'auto', to: 'end' },
    ],
  })
}

/**
 * 适配层形状执行器（createBridgeExecutor 的内层）：auto 节点在会话内调
 * runAdaptiveSubplan（记录完整错误形状带回 output）；w 节点记录组装后的提示词。
 */
class AdaptiveInnerExecutor {
  constructor() {
    this.engine = null
    this.plan = null
    this.calls = []
    this.caught = null
    this.subplanResult = null
  }

  setEngine(engine) {
    this.engine = engine
  }

  setPlan(plan) {
    this.plan = plan
  }

  async run(nodeSpec, input, scope) {
    this.calls.push({ nodeId: nodeSpec.id, prompt: input.prompt })
    if (nodeSpec.id === 'auto') {
      const sessionId = 'sess-auto'
      await scope.onSpawn(sessionId)
      try {
        const result = await this.engine.runAdaptiveSubplan(scope.runId, {
          callerSessionId: sessionId,
          plan: this.plan,
          vars: {},
          parentAgent: { session: { id: 'caller-parent' } },
        })
        this.subplanResult = result
        return { output: { result }, sessionId, stopReason: 'completed' }
      } catch (error) {
        // fail-closed 场景：把完整错误形状带回节点输出（工具面语义：错误是返回的一部分）
        this.caught = { code: error?.code, details: error?.details }
        return { output: { error: this.caught }, sessionId, stopReason: 'completed' }
      }
    }
    return { output: { text: 'done' }, sessionId: `sess:${scope.runId}:${nodeSpec.id}`, stopReason: 'completed' }
  }
}

function makeHarness({ runId = 'r-adaptive-skills', skillCatalog = null } = {}) {
  const compiled = validateFlowDefinition(rootDef(), { engineFace: 'dag' })
  const journal = createMemoryJournal({ runId, recordVersion: 2 })
  const inner = new AdaptiveInnerExecutor()
  const bridge = createBridgeExecutor({ executor: inner })
  const engine = new FlowEngine({
    executors: { default: bridge, session: bridge },
    clock: new VirtualClock(0, 10),
    ...(skillCatalog !== null ? { skillCatalog } : {}),
  })
  inner.setEngine(engine)
  return { compiled, journal, engine, inner, runId }
}

const findEntry = (entries, event, predicate = () => true) =>
  entries.find((entry) => entry.event === event && predicate(entry)) ?? null
const allEntries = (entries, event) => entries.filter((entry) => entry.event === event)

// ---------------------------------------------------------------------------
// [SK-1] 配置目录 + 裸 DSL 动态子计划静态 skills：成功 + 子帧 ctx 继承目录
// ---------------------------------------------------------------------------
t('[SK-1] 引擎配置 skillCatalog 时，adaptive 动态子计划内静态 config.skills 编译+执行成功；子帧执行器组装提示词证明 ctx 继承目录', async () => {
  const { compiled, journal, engine, inner, runId } = makeHarness({ skillCatalog: engineSkillCatalog() })
  inner.setPlan(skillsChildPlan())
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })

  // 改动前（未透传目录）：runAdaptiveSubplan 恒 E_SUBPLAN_INVALID → caught 非空 → 本用例红
  assert.equal(inner.caught, null, `动态子计划应成功：${JSON.stringify(inner.caught)}`)
  assert.equal(result.status, 'succeeded')
  assert.equal(result.nodes.auto.status, 'succeeded')

  const entries = journal.snapshot()
  const opened = findEntry(entries, JOURNAL_EVENT.PLAN_OPENED)
  const closed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED)
  assert.ok(opened, '须落 plan/opened')
  assert.ok(closed, '须落 plan/closed')
  assert.equal(opened.payload.origin, 'adaptive')
  assert.equal(opened.payload.path, '/auto-1')
  assert.equal(opened.payload.planId, 'auto#1-1')
  assert.ok(opened.payload.planNodes.some((node) => node.id === 'w'))
  assert.equal(closed.payload.status, 'succeeded')
  assert.equal(closed.payload.closedReason, 'completed')

  // 子帧执行器 ctx 继承目录的判据：createBridgeExecutor 只从 ctx.skillCatalog 解包组装
  //（executors.js 与本修复同一形状）；组装结果 = 基座 + '\n\n' + brief 正文（NODE_ID → w）
  const wCall = inner.calls.find((call) => call.nodeId === 'w')
  assert.ok(wCall, '子计划节点 w 应被执行')
  assert.equal(wCall.prompt, 'w 的基座。\n\n只输出三行以内的结论简报（技能：brief，节点 w）。')

  const autoSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'auto')
  assert.ok(autoSettled)
  assert.equal(autoSettled.payload.output.result.ok, true)
  assert.equal(autoSettled.payload.output.result.status, 'succeeded')
})

// ---------------------------------------------------------------------------
// [SK-2] 未配置目录 + 静态 skills：fail-closed E_SUBPLAN_INVALID（causeCode/details 可见
//        E_SKILL_CATALOG_MISSING）且零副作用
// ---------------------------------------------------------------------------
t('[SK-2] 引擎未配置 skillCatalog 时，同样动态子计划静态 skills fail-closed：E_SUBPLAN_INVALID 包 E_DSL_INVALID/E_SKILL_CATALOG_MISSING，不落 plan/opened', async () => {
  const { compiled, journal, engine, inner, runId } = makeHarness({ skillCatalog: null })
  inner.setPlan(skillsChildPlan())
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })

  assert.ok(inner.caught, 'runAdaptiveSubplan 应 fail-closed 拒绝')
  assert.equal(inner.caught.code, 'E_SUBPLAN_INVALID')
  assert.equal(inner.caught.details?.reason, 'plan-invalid')
  assert.equal(inner.caught.details?.causeCode, 'E_DSL_INVALID')
  // 不硬编码文案：按既有错误包装形状断言（violations/errors 逐条码）
  const violationLists = [inner.caught.details?.causeDetails?.violations, inner.caught.details?.causeDetails?.errors]
  assert.ok(
    violationLists.some((list) => Array.isArray(list) && list.some((item) => item.code === 'E_SKILL_CATALOG_MISSING')),
    `causeDetails 须含 E_SKILL_CATALOG_MISSING 违规：${JSON.stringify(inner.caught.details)}`,
  )
  // 校验失败零副作用：不落 plan/opened
  assert.equal(allEntries(journal.snapshot(), JOURNAL_EVENT.PLAN_OPENED).length, 0)
  // 父节点把错误作为工具返回记录（run 仍成功——与 D-08-3 同语义）
  assert.equal(result.status, 'succeeded')
  assert.equal(result.nodes.auto.status, 'succeeded')
  assert.equal(inner.calls.filter((call) => call.nodeId === 'w').length, 0, '子计划不应执行')
})

// ---------------------------------------------------------------------------
// [SK-3] 预编译 {flow, graph} 直传形状（无 skills）：既有 D-08 行为不变
// ---------------------------------------------------------------------------
t('[SK-3] 预编译 {flow, graph} 直传 + 无 skills 子计划：跳过重校验、执行成功（既有 D-08 行为不变）', async () => {
  const { compiled, journal, engine, inner, runId } = makeHarness({ skillCatalog: engineSkillCatalog() })
  const childCompiled = validateFlowDefinition(noSkillsChildPlan(), { engineFace: 'dag' })
  inner.setPlan({ flow: childCompiled.flow, graph: childCompiled.graph })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })

  assert.equal(inner.caught, null, `预编译直传应成功：${JSON.stringify(inner.caught)}`)
  assert.equal(result.status, 'succeeded')
  const entries = journal.snapshot()
  const opened = findEntry(entries, JOURNAL_EVENT.PLAN_OPENED)
  assert.ok(opened, '须落 plan/opened')
  assert.equal(opened.payload.origin, 'adaptive')
  assert.equal(closedStatus(entries), 'succeeded')
  const wCall = inner.calls.find((call) => call.nodeId === 'w')
  assert.ok(wCall, '子计划节点 w 应被执行')
  assert.equal(wCall.prompt, 'w 的基座。', '无 skills 节点不应被组装')
})

// ---------------------------------------------------------------------------
// [SK-4] 裸 DSL 无 skills + 未配目录：不因缺目录收紧
// ---------------------------------------------------------------------------
t('[SK-4] 裸 DSL 动态子计划无 skills 且未配目录：执行成功（缺目录不收紧无 skills 计划）', async () => {
  const { compiled, journal, engine, inner, runId } = makeHarness({ skillCatalog: null })
  inner.setPlan(noSkillsChildPlan())
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })

  assert.equal(inner.caught, null, `无 skills 子计划应成功：${JSON.stringify(inner.caught)}`)
  assert.equal(result.status, 'succeeded')
  const opened = findEntry(journal.snapshot(), JOURNAL_EVENT.PLAN_OPENED)
  assert.ok(opened, '须落 plan/opened')
  assert.equal(opened.payload.origin, 'adaptive')
  assert.ok(inner.calls.some((call) => call.nodeId === 'w'), '子计划节点 w 应被执行')
})

// ---------------------------------------------------------------------------
// [SK-5] 预编译 {flow, graph} 带静态 skills：内核不重做静态校验（信任编译产物），
//        运行期组装与裸 DSL 分支同源消费 ctx 目录——两分支语义一致
// ---------------------------------------------------------------------------
t('[SK-5] 预编译 {flow, graph} 带静态 skills（适配层编译产物形状）：执行成功且组装与裸 DSL 分支一致', async () => {
  const { compiled, journal, engine, inner, runId } = makeHarness({ skillCatalog: engineSkillCatalog() })
  // 适配层 bare-DSL 路径等价形状：compileForEngine 在直传前已带目录完成编译（index.js）
  const childCompiled = validateFlowDefinition(skillsChildPlan(), {
    engineFace: 'dag',
    skillCatalog: skillCatalogRecord(),
  })
  inner.setPlan({ flow: childCompiled.flow, graph: childCompiled.graph })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })

  assert.equal(inner.caught, null, `预编译带 skills 子计划应成功：${JSON.stringify(inner.caught)}`)
  assert.equal(result.status, 'succeeded')
  const entries = journal.snapshot()
  const opened = findEntry(entries, JOURNAL_EVENT.PLAN_OPENED)
  assert.ok(opened, '须落 plan/opened')
  assert.equal(opened.payload.origin, 'adaptive')
  assert.equal(closedStatus(entries), 'succeeded')
  const wCall = inner.calls.find((call) => call.nodeId === 'w')
  assert.ok(wCall, '子计划节点 w 应被执行')
  assert.equal(
    wCall.prompt,
    'w 的基座。\n\n只输出三行以内的结论简报（技能：brief，节点 w）。',
    '运行期组装应消费子帧 ctx 目录（与裸 DSL 分支同源）',
  )
})

// ---------------------------------------------------------------------------
// [SK-6] 预编译产物的目录分歧（D5 同场景在 adaptive 路径）：产物用「含 ghost 的目录」
//        编译（内核不重校验、放行到执行）→ 运行期组装对「部署目录」fail-closed
//        E_SKILL_UNKNOWN——预编译分支的技能防线 = 运行期 compose
// ---------------------------------------------------------------------------
t('[SK-6] 预编译产物引用部署目录不存在的技能 id：运行期组装 fail-closed E_SKILL_UNKNOWN，子计划 {ok:false} 返回、父 run 仍成功', async () => {
  const { compiled, journal, engine, inner, runId } = makeHarness({ skillCatalog: engineSkillCatalog() })
  // 编译期目录：额外含 ghost 模板（部署目录不含）——产物合法通过编译
  const compileCatalog = normalizeSkillCatalog(
    catalogRecord({ id: 'ghost', version: '1.0', name: '幽灵', promptTemplate: 'ghost' }),
  )
  const childCompiled = validateFlowDefinition(skillsChildPlan('ghost'), {
    engineFace: 'dag',
    skillCatalog: compileCatalog,
  })
  inner.setPlan({ flow: childCompiled.flow, graph: childCompiled.graph })
  const result = await engine.run(compiled, { runId, journal, engineFace: 'dag' })

  assert.equal(inner.caught, null, 'runAdaptiveSubplan 不应在编译期抛（预编译形状不重校验）')
  // 父 run 与 auto 节点仍成功（D-08-5：子计划失败不自动杀父 run）
  assert.equal(result.status, 'succeeded')
  assert.equal(result.nodes.auto.status, 'succeeded')
  // 子计划失败以 {ok:false} 返回：错误码为运行期组装的 fail-closed 码
  assert.ok(inner.subplanResult, 'auto 节点应收到子计划返回')
  assert.equal(inner.subplanResult.ok, false)
  assert.equal(inner.subplanResult.status, 'failed')
  assert.equal(
    inner.subplanResult.error?.code,
    'E_SKILL_UNKNOWN',
    `运行期组装应 fail-closed 拒绝部署目录不存在的技能 id：${JSON.stringify(inner.subplanResult.error)}`,
  )
  assert.equal(closedStatus(journal.snapshot()), 'failed')
})

// ---------------------------------------------------------------------------
// [SK-7] 同构缺口收口（engine._prepare 裸 DSL dag 面，engine.js:1900）：engine.run
//        直收裸 DSL + 根层静态 skills——配目录成功且组装注入；无目录编译期拦截
// ---------------------------------------------------------------------------
t('[SK-7] engine.run 裸 DSL（dag 面）带根层静态 skills：配目录成功且组装注入；无目录 E_DSL_INVALID（violations 含 E_SKILL_CATALOG_MISSING）', async () => {
  // 成功腿：根 DSL 直收（不经测试侧预编译）——_prepare 校验须透传引擎目录
  {
    const inner = new AdaptiveInnerExecutor()
    const bridge = createBridgeExecutor({ executor: inner })
    const journal = createMemoryJournal({ runId: 'r-sk7-has', recordVersion: 2 })
    const engine = new FlowEngine({
      executors: { default: bridge, session: bridge },
      clock: new VirtualClock(0, 10),
      skillCatalog: engineSkillCatalog(),
    })
    const result = await engine.run(skillsChildPlan(), { runId: 'r-sk7-has', journal, engineFace: 'dag' })
    assert.equal(result.status, 'succeeded')
    const wCall = inner.calls.find((call) => call.nodeId === 'w')
    assert.ok(wCall, '根层节点 w 应被执行')
    assert.equal(
      wCall.prompt,
      'w 的基座。\n\n只输出三行以内的结论简报（技能：brief，节点 w）。',
      '运行期组装应注入技能正文',
    )
  }
  // fail-closed 腿：未配目录 → 编译期拦截（信封 E_DSL_INVALID + 逐条码；与 T-U15a/D4 同语义）
  {
    const inner = new AdaptiveInnerExecutor()
    const bridge = createBridgeExecutor({ executor: inner })
    const journal = createMemoryJournal({ runId: 'r-sk7-null', recordVersion: 2 })
    const engine = new FlowEngine({ executors: { default: bridge, session: bridge }, clock: new VirtualClock(0, 10) })
    await assert.rejects(
      () => engine.run(skillsChildPlan(), { runId: 'r-sk7-null', journal, engineFace: 'dag' }),
      (error) => {
        assert.equal(error?.code, 'E_DSL_INVALID', `错误码应为编译期信封码：${JSON.stringify(error?.code)}`)
        const violationLists = [error?.details?.violations, error?.details?.errors]
        return violationLists.some(
          (list) => Array.isArray(list) && list.some((item) => item.code === 'E_SKILL_CATALOG_MISSING'),
        )
      },
    )
    assert.equal(inner.calls.length, 0, '校验失败零副作用（不执行任何节点）')
  }
})

function closedStatus(entries) {
  const closed = findEntry(entries, JOURNAL_EVENT.PLAN_CLOSED)
  return closed?.payload?.status ?? null
}
