/**
 * URE / PR-05（T-U15b 子项）：固定主干 + 节点自主动态子计划（adaptive）+ 节点自排 todo 的
 * 技能模板与离线示例测试（纯静态/编译期断言，不启动真实会话、不调用模型）。
 *
 * 覆盖：
 *  P1 CATALOG 版本 1.1.0，含 sk.lead-adaptive / sk.adaptive-worker，经内核 normalizeSkillCatalog 归一；
 *  P2 模板正文含 todo_write / dag_subplan_run / 待办初始 2–4 步 / in-flight 串行 / 失败先读错 /
 *     禁止原样重试 / 重试上限 2 次 / 收敛输出结构；人读镜像 md 同步；
 *  P3 e2e-18 可解析、dag 面 compile 通过、结构为 start→{lead-a, lead-b}（均 adaptive）→join(session)→end；
 *     主干节点内嵌的子计划也能解析且在 dag 面 compile 通过、无 human_gate；内嵌子计划不得使用模板占位符
 *     （e2e-14 先例），其 variables 完整声明被 vars 传入的键，若出现 {{vars.X}} 则 X 必在 plan.variables 中；
 *  P4 e2e-19 可解析、dag 面 compile（带 bundled skillCatalog）通过；lead-adaptive 绑定 sk.lead-adaptive；
 *     prompt 中 [CHILD_PLAN_JSON_BEGIN]..[CHILD_PLAN_JSON_END] 是完整子计划，worker 节点声明
 *     config.skills = sk.adaptive-worker（version/mode 齐备）；该子计划带目录 compile 通过；
 *     内嵌子计划无模板占位符、variables.topic 与 vars 传参键一致。
 *
 * 注：CATALOG 现为 version 1.1.0 / 14 模板；既有 ure-tu15a-skill-catalog.test.mjs 已同步到 1.1.0/14
 *     与新的 EXPECTED_TEMPLATE_IDS，并在本批含 [P8]（模板校验/保存通道与运行期装配同源）；
 *     两文件均绿（tu15a 8 例 + 本文件 5 例 = 13 例）。
 */

import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'

import { compile, normalizeSkillCatalog } from '../flow-core/index.js'
import { loadBundledSkillCatalog, catalogSummary } from '../lib/skill-catalog.js'

const readText = (rel) => readFileSync(new URL(rel, import.meta.url), 'utf8')
const readJson = (rel) => JSON.parse(readText(rel))

const EXAMPLE_18 = '../examples/e2e/e2e-18-adaptive-modes.flow.json'
const EXAMPLE_19 = '../examples/e2e/e2e-19-adaptive-todo-skills.flow.json'

function skillCatalogRef() {
  const entry = loadBundledSkillCatalog()
  assert.equal(entry.ok, true, `bundled skill catalog 装载失败：${entry.ok === false ? entry.reason : ''}`)
  return { catalog: entry.record, sha256: entry.sha256 }
}

/** 从文本中找到第一个平衡的 JSON 对象并 JSON.parse（用于抽取 e2e-18 prompt 内嵌子计划）。 */
function extractFirstJsonObject(text) {
  const start = text.indexOf('{')
  assert.ok(start >= 0, '文本中未找到 JSON 对象起点')
  let depth = 0
  let inString = false
  let escaped = false
  for (let i = start; i < text.length; i += 1) {
    const ch = text[i]
    if (inString) {
      if (escaped) escaped = false
      else if (ch === '\\') escaped = true
      else if (ch === '"') inString = false
      continue
    }
    if (ch === '"') inString = true
    else if (ch === '{') depth += 1
    else if (ch === '}') {
      depth -= 1
      if (depth === 0) return JSON.parse(text.slice(start, i + 1))
    }
  }
  throw new Error('未找到平衡的 JSON 对象')
}

function compileDag(dsl) {
  const ref = skillCatalogRef()
  return compile(dsl, { engineFace: 'dag', skillCatalog: { catalog: ref.catalog, sha256: ref.sha256 } })
}

function assertCompiledOk(result, label) {
  assert.equal(result.ok, true, `${label} 编译失败：${JSON.stringify(result.violations)}`)
  assert.deepEqual(result.violations, [], `${label} 不应有 violations`)
}

function collectNodeTypes(flow) {
  return new Set((flow.nodes ?? []).map((node) => node.type))
}

// ===================== P1 CATALOG 版本与新增模板归一 =====================

test('[P1] CATALOG version=1.1.0 且含 sk.lead-adaptive / sk.adaptive-worker，经内核归一（零占位符）', () => {
  const entry = loadBundledSkillCatalog()
  assert.equal(entry.ok, true, JSON.stringify(entry.ok === false ? entry.reason : ''))
  assert.equal(entry.record.catalogId, 'dsh-node-skill-catalog')
  assert.equal(entry.record.version, '1.1.0')

  const normalized = normalizeSkillCatalog(entry.record)
  assert.equal(normalized.version, '1.1.0')
  const lead = normalized.templateMap.get('sk.lead-adaptive')
  assert.ok(lead, '归一后 templateMap 必须含 sk.lead-adaptive')
  assert.equal(lead.version, '1.0.0')
  assert.deepEqual(lead.placeholders, [], 'sk.lead-adaptive 正文不含 <<NAME>>，零占位符无需 params')
  assert.ok(Array.isArray(lead.roles) && lead.roles.includes('adaptive-lead'))
  assert.ok(lead.promptTemplate.trim().length > 0)

  const worker = normalized.templateMap.get('sk.adaptive-worker')
  assert.ok(worker, '归一后 templateMap 必须含 sk.adaptive-worker')
  assert.equal(worker.version, '1.0.0')
  assert.deepEqual(worker.placeholders, [], 'sk.adaptive-worker 零占位符')
  assert.ok(worker.roles.includes('adaptive-worker'))

  // 摘要投影（面板/路由消费）：版本与 id 可见、不含正文。
  const summary = catalogSummary()
  assert.equal(summary.ok, true)
  assert.equal(summary.version, '1.1.0')
  assert.ok(summary.templates.some((template) => template.id === 'sk.lead-adaptive'))
  assert.ok(summary.templates.some((template) => template.id === 'sk.adaptive-worker'))
  assert.equal(JSON.stringify(summary).includes('promptTemplate'), false)

  // 正文不出现双花括号占位符（技能正文不被模板引擎二次替换；避免与基座 {{vars.*}} 混淆）。
  assert.equal(/\{\{/.test(lead.promptTemplate), false, 'sk.lead-adaptive 正文不得含 {{ 字面');
  assert.equal(/\{\{/.test(worker.promptTemplate), false, 'sk.adaptive-worker 正文不得含 {{ 字面')
})

// ===================== P2 模板正文约束关键词 =====================

test('[P2] sk.lead-adaptive 正文含 todo_write / dag_subplan_run / 待办判据 / 串行 / 失败重试上限 / 收敛输出约束', () => {
  const lead = normalizeSkillCatalog(loadBundledSkillCatalog().record).templateMap.get('sk.lead-adaptive')
  const body = lead.promptTemplate
  const required = [
    'todo_write',
    '2–4 步待办',
    '完成判据',
    'in_progress',
    'completed',
    'dag_subplan_run',
    'in-flight',
    '同一时刻只允许一个 in-flight',
    'parent',
    'vars',
    'variables',
    'human_gate',
    '错误码',
    '收敛',
    '禁止不做任何变化的原样重试',
    '重试上限 2 次',
    'todos',
    'summary',
    'artifacts',
    'JSON 围栏代码块',
  ]
  for (const keyword of required) {
    assert.ok(body.includes(keyword), `sk.lead-adaptive 正文缺少约束关键词：${keyword}`)
  }
  // 行为语义断言：待办 → 子计划 → 失败收敛 → 最终状态输出 的顺序。
  const idxTodo = body.indexOf('todo_write')
  const idxSubplan = body.indexOf('dag_subplan_run')
  const idxRetry = body.indexOf('重试上限 2 次')
  const idxFinal = body.indexOf('todos（每项含 content 与最终 status）')
  assert.ok(idxTodo >= 0 && idxSubplan > idxTodo, '先 todo_write 再 dag_subplan_run')
  assert.ok(idxRetry > idxSubplan, '失败重试约束在动态子计划之后')
  assert.ok(idxFinal > idxRetry, '收敛输出在失败处理之后')

  // 人读镜像同步存在且含关键约束。
  const md = readText('../skills/reference/sk.lead-adaptive.md')
  assert.ok(md.startsWith('<!-- skill-template:sk.lead-adaptive version:1.0.0 catalog:dsh-node-skill-catalog@1.1.0 -->'))
  for (const keyword of ['todo_write', 'dag_subplan_run', '完成判据', 'in-flight', '原样重试', '重试上限 2 次', 'human_gate', 'todos', 'summary']) {
    assert.ok(md.includes(keyword), `sk.lead-adaptive.md 缺少：${keyword}`)
  }

  const worker = normalizeSkillCatalog(loadBundledSkillCatalog().record).templateMap.get('sk.adaptive-worker')
  for (const keyword of ['sk.adaptive-worker', 'JSON 围栏代码块', '收敛', '重试上限 2 次', '不再重复调用工具']) {
    assert.ok(worker.promptTemplate.includes(keyword), `sk.adaptive-worker 正文缺少：${keyword}`)
  }
  const workerMd = readText('../skills/reference/sk.adaptive-worker.md')
  assert.ok(workerMd.startsWith('<!-- skill-template:sk.adaptive-worker version:1.0.0 catalog:dsh-node-skill-catalog@1.1.0 -->'))
})

// ===================== P3 e2e-18：主干并行 + 各自 adaptive + join(session) =====================

test('[P3] e2e-18 JSON 可解析、dag 面 compile 通过：start→两个并行 adaptive→join(session)→end', () => {
  const flow = readJson(EXAMPLE_18)
  assert.equal(flow.id, 'e2e-18-adaptive-modes')
  const compiled = compileDag(flow)
  assertCompiledOk(compiled, 'e2e-18')

  const byId = new Map(flow.nodes.map((node) => [node.id, node]))
  assert.deepEqual([...byId.keys()], ['start', 'lead-a', 'lead-b', 'join', 'end'])
  assert.equal(byId.get('start').type, 'start')
  assert.equal(byId.get('end').type, 'end')
  for (const id of ['lead-a', 'lead-b', 'join']) assert.equal(byId.get(id).type, 'session', `${id} 是 session 节点`)
  for (const id of ['lead-a', 'lead-b']) {
    assert.equal(byId.get(id).config.subplan.mode, 'adaptive', `${id} 声明 adaptive 子计划`)
    assert.ok(byId.get(id).config.prompt.includes('dag_subplan_run'), `${id} prompt 教调用 dag_subplan_run`)
  }
  // join 是普通 session（非 type=join 节点），有两条入边、一条出边到 end。
  assert.notEqual(byId.get('join').type, 'join')
  const edges = flow.edges.map((edge) => `${edge.from}->${edge.to}`)
  assert.deepEqual(new Set(edges), new Set([
    'start->lead-a',
    'start->lead-b',
    'lead-a->join',
    'lead-b->join',
    'join->end',
  ]))
  assert.equal(edges.length, 5)
  // 固定主干：只有 start / end / session，无 human_gate（动态子计划里也不得放）。
  assert.deepEqual([...collectNodeTypes(flow)].sort(), ['end', 'session', 'start'])
  assert.equal(flow.nodes.some((node) => node.type === 'human_gate'), false, 'e2e-18 不应出现 human_gate 节点')
  // join prompt 汇总两条分支的结构化输出。
  for (const ref of ['{{nodes.lead-a.output.answer}}', '{{nodes.lead-b.output.answer}}', '{{nodes.lead-a.output.subplan_ok}}', '{{nodes.lead-b.output.subplan_ok}}']) {
    assert.ok(byId.get('join').config.prompt.includes(ref), `join prompt 缺少 ${ref}`)
  }
  // 主干根 variables 仍声明 topic / topicRisk 两个键。
  assert.deepEqual(Object.keys(flow.variables).sort(), ['topic', 'topicRisk'])
  assert.equal(typeof flow.variables.topic, 'string')
  assert.equal(typeof flow.variables.topicRisk, 'string')

  // 两条分支的 prompt 内嵌子计划：解析 → 各自带目录在 dag 面 compile 通过 → 简单 start→worker→end。
  for (const [id, expectedPlanId, expectedVarKey] of [['lead-a', 'adaptive-benefit-sub', 'topic'], ['lead-b', 'adaptive-risk-sub', 'topicRisk']]) {
    const leadPrompt = byId.get(id).config.prompt
    // prompt 前面先出现 vars 示例对象 {\"topic\": ...}；子计划对象是紧跟换行、以 "id" 开头的那个对象。
    const idMarker = leadPrompt.indexOf('\n  "id":')
    assert.ok(idMarker >= 0, `${id} prompt 应内嵌完整 plan（含换行缩进的 \"id\" 字段）`)
    const planStart = leadPrompt.lastIndexOf('{', idMarker)
    const plan = extractFirstJsonObject(leadPrompt.slice(planStart))
    assert.equal(plan.id, expectedPlanId)

    // 调用时 vars 传 {...} 的键必须全部已在子计划 variables 中声明（否则运行期 unknownVars fail-closed）。
    const varsLabel = 'vars 传 '
    const varsAt = leadPrompt.indexOf(varsLabel)
    assert.ok(varsAt >= 0, `${id} prompt 应写明 vars 传 {...}`)
    const varsArg = extractFirstJsonObject(leadPrompt.slice(varsAt + varsLabel.length))
    assert.ok(plan.variables && typeof plan.variables === 'object' && !Array.isArray(plan.variables), `${id} 子计划应声明 variables 对象`)
    assert.deepEqual(Object.keys(plan.variables).sort(), [expectedVarKey], `${id} 子计划 variables 仅声明本分支配对的 ${expectedVarKey}`)
    assert.equal(typeof plan.variables[expectedVarKey], 'string', `${id} 子计划声明 variables.${expectedVarKey}`)
    assert.deepEqual(Object.keys(varsArg).sort(), Object.keys(plan.variables).sort(), `${id} vars 传参键恰为子计划 variables 声明键`)
    for (const key of Object.keys(varsArg)) {
      assert.ok(Object.prototype.hasOwnProperty.call(plan.variables, key), `${id} vars 传参键 ${key} 必须在 plan.variables 中声明`)
    }
    assert.equal(varsArg[expectedVarKey], plan.variables[expectedVarKey], `${id} vars 传参与子计划 variables 取值一致`)

    // 内嵌子计划（等价最终 DSL）不得使用模板占位符（e2e-14 先例）：worker prompt 写死主题文字。
    const childJsonText = JSON.stringify(plan)
    assert.equal(childJsonText.includes('{{'), false, `${id} 内嵌子计划不得含任何模板占位符`)
    const usedVars = [...childJsonText.matchAll(/\{\{vars\.([A-Za-z0-9_]+)\}\}/g)].map((match) => match[1])
    assert.deepEqual(usedVars, [], `${id} 内嵌子计划不得借助 {{vars.X}} 占位符`)
    for (const used of usedVars) {
      assert.ok(Object.prototype.hasOwnProperty.call(plan.variables, used), `${id} 子计划占位符 vars.${used} 必须在 plan.variables 中声明`)
    }

    assert.deepEqual(plan.nodes.map((node) => node.id), ['start', 'worker', 'end'])
    assert.deepEqual(plan.nodes.map((node) => node.type), ['start', 'session', 'end'])
    assert.deepEqual(plan.edges, [
      { from: 'start', to: 'worker' },
      { from: 'worker', to: 'end' },
    ])
    assert.equal(plan.nodes.some((node) => node.type === 'human_gate'), false, `${id} 子计划不得含 human_gate 节点`)
    assert.equal(childJsonText.includes('{{parent.'), false, `${id} 子计划不得引用 parent 占位符`)
    const childCompiled = compileDag(plan)
    assertCompiledOk(childCompiled, `e2e-18/${id} 内嵌子计划`)
    assert.equal(typeof plan.nodes[1].config.prompt, 'string')
    assert.equal(plan.nodes[1].config.prompt.includes('{{'), false, `${id} 子计划 worker prompt 不得含未声明/任何模板占位符`)
  }
})

// ===================== P4 e2e-19：技能绑定 + todo + 动态子计划内声明 config.skills =====================

test('[P4] e2e-19 JSON 可解析、带目录 compile 通过；lead 绑定 sk.lead-adaptive；内嵌子计划 worker 声明 sk.adaptive-worker', () => {
  const flow = readJson(EXAMPLE_19)
  assert.equal(flow.id, 'e2e-19-adaptive-todo-skills')
  const compiled = compileDag(flow)
  assertCompiledOk(compiled, 'e2e-19')

  const nodes = new Map(flow.nodes.map((node) => [node.id, node]))
  assert.deepEqual([...nodes.keys()], ['start', 'lead-adaptive', 'end'])
  const lead = nodes.get('lead-adaptive')
  assert.equal(lead.type, 'session')
  assert.equal(lead.config.subplan.mode, 'adaptive')
  // 新技能经 config.skills 绑定（append），版本与目录一致。
  assert.deepEqual(lead.config.skills, [{ id: 'sk.lead-adaptive', version: '1.0.0', mode: 'append' }])
  assert.ok(lead.config.prompt.includes('todo_write'), 'lead prompt 教 todo_write')
  assert.ok(lead.config.prompt.includes('dag_subplan_run'), 'lead prompt 教 dag_subplan_run')
  assert.ok(lead.config.prompt.includes('重试上限 2 次'), 'lead prompt 重申重试上限')
  assert.ok(lead.config.prompt.includes('原样重试'), 'lead prompt 禁止无变化原样重试')
  for (const field of ['todos', 'summary', 'subplan_ok', 'answer', 'skills_declared']) {
    assert.ok(lead.config.outputSchema.required.includes(field), `lead outputSchema 必填 ${field}`)
  }
  assert.ok(lead.config.prompt.includes('todos') && lead.config.prompt.includes('summary'), 'lead prompt 要求输出 todos 与 summary')

  // 动态子计划在 prompt 中的结构化嵌入（不是模型偶然文本）：标记之间必须是可解析的完整 plan。
  const prompt = lead.config.prompt
  const begin = prompt.indexOf('[CHILD_PLAN_JSON_BEGIN]')
  const end = prompt.indexOf('[CHILD_PLAN_JSON_END]')
  assert.ok(begin >= 0 && end > begin, 'lead prompt 必须带子计划边界标记')
  const childText = prompt.slice(begin + '[CHILD_PLAN_JSON_BEGIN]'.length, end).trim()
  const child = JSON.parse(childText)
  assert.equal(child.id, 'adaptive-todo-child')
  assert.equal(typeof child.variables?.topic, 'string', '子计划 variables.topic 已声明（vars 合并契约）')
  // 内嵌子计划（等价最终 DSL）不得使用模板占位符（e2e-14 先例）：worker prompt 写死主题文字。
  const childJsonText = JSON.stringify(child)
  assert.equal(childJsonText.includes('{{'), false, 'e2e-19 内嵌子计划不得含任何模板占位符')
  const usedChildVars = [...childJsonText.matchAll(/\{\{vars\.([A-Za-z0-9_]+)\}\}/g)].map((match) => match[1])
  assert.deepEqual(usedChildVars, [], 'e2e-19 内嵌子计划不得借助 {{vars.X}} 占位符')
  for (const used of usedChildVars) {
    assert.ok(Object.prototype.hasOwnProperty.call(child.variables ?? {}, used), `e2e-19 占位符 vars.${used} 必须在 child.variables 中声明`)
  }
  // 调用时 vars 传 {...} 的键必须全部在子计划 variables 中声明（否则运行期 unknownVars fail-closed）。
  const varsLabel19 = 'vars 传 '
  const varsAt19 = prompt.indexOf(varsLabel19)
  assert.ok(varsAt19 >= 0, 'e2e-19 lead prompt 应写明 vars 传 {...}')
  const varsArg19 = extractFirstJsonObject(prompt.slice(varsAt19 + varsLabel19.length))
  assert.deepEqual(Object.keys(varsArg19).sort(), Object.keys(child.variables ?? {}).sort(), 'e2e-19 vars 传参键恰为子计划 variables 声明键')
  for (const key of Object.keys(varsArg19)) {
    assert.ok(Object.prototype.hasOwnProperty.call(child.variables ?? {}, key), `e2e-19 vars 传参键 ${key} 必须在 child.variables 中声明`)
  }
  assert.equal(child.nodes.some((node) => node.type === 'human_gate'), false, '动态子计划内不得放 human_gate')
  assert.deepEqual(child.nodes.map((node) => node.id), ['start', 'worker', 'end'])
  assert.deepEqual(child.edges, [
    { from: 'start', to: 'worker' },
    { from: 'worker', to: 'end' },
  ])

  // GAP-1 修复对象：动态子计划内的 session worker 节点声明 config.skills 关键字段。
  const worker = child.nodes.find((node) => node.id === 'worker')
  assert.equal(worker.type, 'session')
  assert.ok(Array.isArray(worker.config.skills) && worker.config.skills.length > 0, 'worker 必须声明 config.skills')
  const decl = worker.config.skills[0]
  assert.equal(decl.id, 'sk.adaptive-worker')
  assert.equal(decl.version, '1.0.0')
  assert.equal(decl.mode, 'append')
  // 声明的技能确实在 bundled 目录里，并且零 params 也能静态校验通过（无占位符）。
  const normalized = normalizeSkillCatalog(loadBundledSkillCatalog().record)
  assert.ok(normalized.templateMap.has(decl.id), `${decl.id} 必须在目录中`)
  assert.deepEqual(normalized.templateMap.get(decl.id).placeholders, [])
  assert.equal(worker.config.prompt.includes('{{'), false, 'e2e-19 worker prompt 不得含模板占位符（主题文字写死）')
  assert.ok(worker.config.prompt.includes('节点自主动态子计划为什么要声明技能'), 'e2e-19 worker prompt 写死主题文字')
  assert.equal(typeof worker.config.outputSchema?.properties?.answer?.type, 'string', 'worker 要求 JSON answer')

  // 该内嵌子计划带目录在 dag 面 compile 通过 —— 即 GAP-1 修复后运行期编译应走的路径。
  const childCompiled = compileDag(child)
  assertCompiledOk(childCompiled, 'e2e-19 内嵌子计划')
  // 固定主干 end 透出 todos/summary 等字段。
  assert.deepEqual(Object.keys(nodes.get('end').config.value.obj).sort(), ['answer', 'skills_declared', 'subplan_ok', 'summary', 'todos'])
  assert.equal(nodes.get('end').config.value.obj.todos, '@nodes.lead-adaptive.output.todos')
})

// ===================== P5 示例说明文件存在 =====================

test('[P5] 示例说明文件存在并写明 grants 是 dag_run 参数与最小 grants 集', () => {
  const readme = readText('../examples/e2e/e2e-18-19.adaptive.readme.md')
  assert.ok(readme.includes('grants'))
  assert.ok(readme.includes('不在 flow JSON 里') || readme.includes('不在 flow JSON 中'))
  assert.ok(readme.includes('dagToolsEnabled: true'))
  assert.ok(readme.includes('["todo_write", "dag_subplan_run"]'))
  assert.ok(readme.includes('["dag_subplan_run"]'))
})
