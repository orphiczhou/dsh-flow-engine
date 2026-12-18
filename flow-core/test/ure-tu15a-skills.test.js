/**
 * URE/T-U15a（PR-03a）· 节点技能模板（config.skills）——内核侧契约测试。
 *
 * 覆盖（对齐任务书 §验收）：
 *   A. normalizeSkillCatalog：正常归一（templateMap/占位符提取、内建 NODE_ID 豁免）与非法记录 fail-closed
 *      （E_SKILL_CATALOG_INVALID；violations 一次列全）；
 *   B. 编译期静态校验（两面同源）：静态 id 的存在性/版本/占位符覆盖；声明形状闭集；非 session 节点
 *      E_SKILL_NOT_ALLOWED；目录缺失 + 静态 id → E_SKILL_CATALOG_MISSING；公开 compile() 违规透传；
 *   C. createEngine：config.skillCatalog 形状校验（非法 → E_FLOW_CONFIG）；
 *   D. 运行期组装（适配层 createEngine + 捕获执行器；D5 走 FlowEngine+bridge 防手工拼装产物）：
 *      append/replace/多技能顺序/NODE_ID 内建/动态 id/fail-closed 错误码；
 *      复核修复：D7 params 字符串值按同一模板 scope 渲染（P1-2）；D8 同节点混用 append/replace
 *      编译期 E_SKILL_MODE_MIXED 拒绝（P1-3）+ 运行期防御式同判；D9 declared 子计划内技能声明
 *      编译期递归同源（P1-1）+ 运行期注入；技能块间分隔符 '\n\n---\n\n'（P2-1，D2 钉）；
 *   E. 账本锚点：run/created.payload.skillCatalog 指纹——仅节点声明 skills 的 run 落键（无声明 DSL payload 形状不变）。
 *      复核修复：E2 仅 declared 子计划节点声明 skills 也落锚点（P2-3 递归扫描）。
 * 组装点注记：技能正文组装在 createBridgeExecutor（executorInput.prompt）——引擎级 FakeSessionExecutor
 * 不经过桥，故运行期用例走适配层执行器契约（executor.run(nodeSpec, input, scope)）。
 */
import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'

import {
  FakeSessionExecutor,
  FlowEngine,
  JOURNAL_EVENT,
  VirtualClock,
  createBridgeExecutor,
  createEngine,
  createMemoryJournal,
  compile,
  hashFlow,
  normalizeSkillCatalog,
  validateFlowDefinition,
} from '../index.js'
import { flowDef, sessionNode } from './helpers.mjs'
import { composeSkillPrompt, flowDeclaresSkills } from '../src/skills.js'

const t = (name, fn) => test(name, { timeout: 60_000 }, fn)

/** 测试用目录记录（两模板：REPORT 带 params；BRIEF 无 params、用 NODE_ID）。 */
function catalogRecord({ reportVersion = '1.0', briefVersion = '1.0', catalogVersion = '2026-12-17' } = {}) {
  return {
    catalogId: 'dsh-core-skill-catalog',
    version: catalogVersion,
    description: 'T-U15a 测试目录',
    templates: [
      {
        id: 'report',
        version: reportVersion,
        name: '结构化报告',
        description: '让节点按小节输出结构化报告',
        whenToUse: '需要分节报告时',
        necessity: 'optional',
        priority: 10,
        promptTemplate:
          '## 输出格式要求（技能：report）\n请按以下小节组织输出：\n- 节点：<<NODE_ID>>\n- 结论：<<CONCLUSION_HINT>>\n- 证据：<<EVIDENCE_RULE>>',
      },
      {
        id: 'brief',
        version: briefVersion,
        name: '极简简报',
        promptTemplate: '只输出三行以内的结论简报（技能：brief，节点 <<NODE_ID>>）。',
      },
    ],
  }
}

/** API 路径目录引用包装（PR-03a 复核修复 P2-2：compile/createEngine 只接受 { catalog, sha256 }）。 */
function catalogRef(record = catalogRecord()) {
  return { catalog: record, sha256: 'a'.repeat(64) }
}

/** declared 子计划流程：start → root(session, config.subplan 声明子层) → end；子层 = start → sub1(session) → end。 */
function subplanSkillsFlow({ subSkills, subPrompt = '子节点。' } = {}) {
  return flowDef({
    id: 'ure-tu15a-subplan-skills',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('root', {
        outputs: { out: '@result' },
        config: {
          prompt: '根节点。',
          subplan: {
            mode: 'declared',
            nodes: [
              { id: 'start', type: 'start', title: 'start' },
              sessionNode('sub1', {
                outputs: { out: '@result' },
                config: { prompt: subPrompt, ...(subSkills !== undefined ? { skills: subSkills } : {}) },
              }),
              { id: 'end', type: 'end', title: 'end', config: { value: { obj: { out: '@nodes.sub1.outputs.out' } } } },
            ],
            edges: [
              { from: 'start', to: 'sub1' },
              { from: 'sub1', to: 'end' },
            ],
          },
        },
      }),
      { id: 'end', type: 'end', title: 'end', config: { value: { obj: { out: '@nodes.root.outputs.out' } } } },
    ],
    edges: [
      { from: 'start', to: 'root' },
      { from: 'root', to: 'end' },
    ],
  })
}

/** 最小线性流程：start → n1(session, 可带 config.skills) → end。（session 基座 prompt 在 config.prompt） */
function skillsFlow({ skills, prompt = '你是测试节点。' } = {}) {
  return flowDef({
    id: 'ure-tu15a-skills',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('n1', {
        outputs: { out: '@result' },
        config: {
          prompt,
          ...(skills !== undefined ? { skills } : {}),
        },
      }),
      { id: 'end', type: 'end', title: 'end', config: { value: { obj: { out: '@nodes.n1.outputs.out' } } } },
    ],
    edges: [
      { from: 'start', to: 'n1' },
      { from: 'n1', to: 'end' },
    ],
  })
}

// ===================== A. normalizeSkillCatalog =====================

test('[T-U15a/normalize] A1 正常记录 → templateMap + 占位符提取（内建 NODE_ID 豁免、按出现序）', () => {
  const catalog = normalizeSkillCatalog(catalogRecord())
  assert.equal(catalog.catalogId, 'dsh-core-skill-catalog')
  assert.equal(catalog.version, '2026-12-17')
  assert.equal(catalog.templateMap.size, 2)
  const report = catalog.templateMap.get('report')
  assert.deepEqual(report.placeholders, ['CONCLUSION_HINT', 'EVIDENCE_RULE'], '占位符提取须排除内建 NODE_ID')
  const brief = catalog.templateMap.get('brief')
  assert.deepEqual(brief.placeholders, [], 'brief 只有 NODE_ID → 占位符清单为空')
})

test('[T-U15a/normalize] A2 非法记录 → E_SKILL_CATALOG_INVALID（violations 一次列全：缺 catalogId/重复 id/未知键/空 promptTemplate）', () => {
  const bad = {
    catalogId: '',
    version: 'v1',
    bogus: true,
    templates: [
      { id: 'dup', version: '1.0', promptTemplate: 'x' },
      { id: 'dup', version: '1.0', promptTemplate: '' },
      { id: 'broken' }, // 缺 promptTemplate
    ],
  }
  assert.throws(
    () => normalizeSkillCatalog(bad),
    (error) => {
      assert.equal(error.code, 'E_SKILL_CATALOG_INVALID', `实际 ${error.code}`)
      const errors = error.details?.errors ?? []
      assert.ok(errors.some((item) => item.path === 'catalogId'), `缺 catalogId 违规缺失：${JSON.stringify(errors)}`)
      assert.ok(errors.some((item) => item.code === 'SKILL_CATALOG_UNKNOWN_KEY'), '未知顶层键违规缺失')
      assert.ok(errors.some((item) => item.message.includes('重复')), '重复 id 违规缺失')
      assert.ok(errors.some((item) => item.path?.includes('promptTemplate')), '空 promptTemplate 违规缺失')
      return true
    },
  )
})

test('[T-U15a/normalize] A2b roles 键：字符串数组合法（缺省归一 []）；非数组/非字符串元素 → E_SKILL_CATALOG_INVALID', () => {
  const ok = normalizeSkillCatalog({
    catalogId: 'c',
    version: 'v1',
    templates: [
      { id: 'a', version: '1.0', roles: ['planner', 'reviewer'], promptTemplate: 'x' },
      { id: 'b', version: '1.0', promptTemplate: 'y' },
    ],
  })
  assert.deepEqual(ok.templateMap.get('a').roles, ['planner', 'reviewer'])
  assert.deepEqual(ok.templateMap.get('b').roles, [], 'roles 缺省归一为空数组')
  assert.throws(
    () =>
      normalizeSkillCatalog({
        catalogId: 'c',
        version: 'v1',
        templates: [{ id: 'a', version: '1.0', roles: 'planner', promptTemplate: 'x' }],
      }),
    (error) => error.code === 'E_SKILL_CATALOG_INVALID' && (error.details?.errors ?? []).some((item) => item.path?.includes('roles')),
  )
  assert.throws(
    () =>
      normalizeSkillCatalog({
        catalogId: 'c',
        version: 'v1',
        templates: [{ id: 'a', version: '1.0', roles: ['ok', ''], promptTemplate: 'x' }],
      }),
    (error) => error.code === 'E_SKILL_CATALOG_INVALID',
  )
})

// ===================== B. 编译期静态校验 =====================

test('[T-U15a/compile] B1 未配目录 + 静态 id → E_SKILL_CATALOG_MISSING（动态 id 放行到运行期）', () => {
  assert.throws(
    () => validateFlowDefinition(skillsFlow({ skills: [{ id: 'report', params: { CONCLUSION_HINT: 'x', EVIDENCE_RULE: 'y' } }] })),
    (error) => {
      assert.equal(error.code, 'E_DSL_INVALID', `实际 ${error.code}`)
      const violation = error.details?.violations?.find((item) => item.path?.includes('config.skills') && item.nodeId === 'n1')
      assert.ok(violation, `须有具名 violation：${JSON.stringify(error.details?.violations)}`)
      assert.equal(violation.code, 'E_SKILL_CATALOG_MISSING')
      return true
    },
  )
  // 动态 id（{{vars.k}}）不在编译期判目录 → 编译通过
  const { flow } = validateFlowDefinition(skillsFlow({ skills: [{ id: '{{vars.skillId}}' }] }))
  assert.ok(Array.isArray(flow.nodes.find((node) => node.id === 'n1').config.skills))
})

test('[T-U15a/compile] B2 配目录 → 编译通过；skills 进入编译产物（hashFlow 随之改变）', () => {
  const catalog = normalizeSkillCatalog(catalogRecord())
  const withSkills = skillsFlow({ skills: [{ id: 'report', params: { CONCLUSION_HINT: '一句话', EVIDENCE_RULE: '逐条列' } }] })
  const { flow } = validateFlowDefinition(withSkills, { skillCatalog: catalog })
  assert.deepEqual(flow.nodes.find((node) => node.id === 'n1').config.skills, [
    { id: 'report', params: { CONCLUSION_HINT: '一句话', EVIDENCE_RULE: '逐条列' } },
  ])
  const withoutSkills = skillsFlow({ prompt: '你是测试节点。' })
  assert.notEqual(hashFlow(flow), hashFlow(validateFlowDefinition(withoutSkills).flow), 'skills 必须参与 hashFlow')
})

test('[T-U15a/compile] B3 未知 id / 版本不符 / 占位符缺口 → 各具名错误码（一次列全）', () => {
  const catalog = normalizeSkillCatalog(catalogRecord())
  assert.throws(
    () =>
      validateFlowDefinition(
        skillsFlow({
          skills: [
            { id: 'nope', params: {} },
            { id: 'report', version: '9.9', params: { CONCLUSION_HINT: 'x' } }, // 缺 EVIDENCE_RULE
          ],
        }),
        { skillCatalog: catalog },
      ),
    (error) => {
      assert.equal(error.code, 'E_DSL_INVALID')
      const codes = (error.details?.violations ?? []).filter((item) => item.path?.includes('config.skills')).map((item) => item.code)
      assert.ok(codes.includes('E_SKILL_UNKNOWN'), `E_SKILL_UNKNOWN 缺失：${JSON.stringify(codes)}`)
      assert.ok(codes.includes('E_SKILL_VERSION_MISMATCH'), `E_SKILL_VERSION_MISMATCH 缺失：${JSON.stringify(codes)}`)
      assert.ok(codes.includes('E_SKILL_PARAM_MISSING'), `E_SKILL_PARAM_MISSING 缺失：${JSON.stringify(codes)}`)
      return true
    },
  )
})

test('[T-U15a/compile] B4 声明形状闭集 → SKILLS_ENTRY_SHAPE（空数组/非数组/未知键/mode 闭集外/params 值类型/重复 id/超帽）', () => {
  const catalog = normalizeSkillCatalog(catalogRecord())
  const cases = [
    { skills: [], why: '空数组' },
    { skills: 'report', why: '非数组' },
    { skills: [{ id: 'report', params: {}, bogus: 1 }], why: '未知键' },
    { skills: [{ id: 'report', mode: 'prepend', params: { CONCLUSION_HINT: 'x', EVIDENCE_RULE: 'y' } }], why: 'mode 闭集外' },
    { skills: [{ id: 'report', params: { CONCLUSION_HINT: { nested: true }, EVIDENCE_RULE: 'y' } }], why: 'params 值对象' },
    {
      skills: [
        { id: 'brief' },
        { id: 'brief' },
      ],
      why: '同节点重复 id',
    },
    {
      skills: [
        { id: 'brief' },
        { id: 'report', params: { CONCLUSION_HINT: 'a', EVIDENCE_RULE: 'b' } },
        { id: 'report', version: '1.0', params: { CONCLUSION_HINT: 'a', EVIDENCE_RULE: 'b' } },
        { id: 'brief' },
        { id: 'brief' },
      ],
      why: '条数超帽（5 > 4）',
    },
  ]
  for (const { skills, why } of cases) {
    assert.throws(
      () => validateFlowDefinition(skillsFlow({ skills }), { skillCatalog: catalog }),
      (error) => {
        assert.equal(error.code, 'E_DSL_INVALID', `${why}：实际 ${error.code}`)
        const violation = (error.details?.violations ?? []).find((item) => item.path?.includes('config.skills'))
        assert.ok(violation, `${why}：须有具名 violation`)
        assert.equal(violation.code, 'SKILLS_ENTRY_SHAPE', `${why}：code=${violation.code}`)
        return true
      },
      `${why} 应被拒绝`,
    )
  }
  // PR-03a 复核修复 P1-3：同节点混用 append/replace（含缺省 append 与显式 replace 混用）→ E_SKILL_MODE_MIXED
  assert.throws(
    () => validateFlowDefinition(
      skillsFlow({ skills: [{ id: 'brief' }, { id: 'report', mode: 'replace', params: { CONCLUSION_HINT: 'x', EVIDENCE_RULE: 'y' } }] }),
      { skillCatalog: catalog },
    ),
    (error) => {
      assert.equal(error.code, 'E_DSL_INVALID', `混用 mode：实际 ${error.code}`)
      const violation = error.details?.violations?.find((item) => item.path?.includes('config.skills'))
      assert.ok(violation, '混用 mode：须有具名 violation')
      assert.equal(violation.code, 'E_SKILL_MODE_MIXED')
      assert.ok(violation.message.includes('append + replace'), `details 须含生效模式集合：${violation.message}`)
      return true
    },
    '同节点混用 append/replace 应被编译期拒绝',
  )
})

test('[T-U15a/compile] B5 非 session 节点声明 skills → E_SKILL_NOT_ALLOWED（flow 与 dag 两面同源）', () => {
  for (const engineFace of [undefined, 'dag']) {
    const def = skillsFlow({ skills: undefined })
    def.nodes[def.nodes.findIndex((node) => node.id === 'end')].config.skills = [{ id: 'brief' }]
    assert.throws(
      () => validateFlowDefinition(def, engineFace === 'dag' ? { engineFace: 'dag' } : {}),
      (error) => {
        assert.equal(error.code, 'E_DSL_INVALID', `face=${engineFace ?? 'flow'}：实际 ${error.code}`)
        const violation = error.details?.violations?.find((item) => item.path?.includes('config.skills') && item.nodeId === 'end')
        assert.ok(violation, `face=${engineFace ?? 'flow'}：须有具名 violation`)
        assert.equal(violation.code, 'E_SKILL_NOT_ALLOWED')
        return true
      },
      `face=${engineFace ?? 'flow'} 应拒绝非 session 节点的 skills`,
    )
  }
})

test('[T-U15a/compile] B6 公开 compile()：skillCatalog 只接受 { catalog, sha256 } 包装；违规以 violations 透传（E_SKILL_* 码保留）；目录记录非法同样 ok:false', () => {
  const withCatalog = compile(skillsFlow({ skills: [{ id: 'ghost', params: {} }] }), {
    skillCatalog: catalogRef(),
  })
  assert.equal(withCatalog.ok, false)
  assert.ok(withCatalog.violations.some((item) => item.code === 'E_SKILL_UNKNOWN'), JSON.stringify(withCatalog.violations))

  // P2-2：API 路径裸记录/缺 sha256/非法 sha256 → E_SKILL_CATALOG_INVALID 违规（fail-closed）
  const badRefs = [
    { ref: catalogRecord(), why: '裸记录（缺 sha256）' },
    { ref: { catalog: catalogRecord() }, why: '缺 sha256' },
    { ref: { catalog: catalogRecord(), sha256: 'zz' }, why: 'sha256 非 64 位十六进制' },
    { ref: { catalog: catalogRecord(), sha256: 'A'.repeat(64) }, why: 'sha256 大写' },
  ]
  for (const { ref, why } of badRefs) {
    const rejected = compile(skillsFlow(), { skillCatalog: ref })
    assert.equal(rejected.ok, false, `${why} 应拒绝`)
    assert.ok(rejected.violations.some((item) => item.code === 'E_SKILL_CATALOG_INVALID'), `${why}：须有 E_SKILL_CATALOG_INVALID（${JSON.stringify(rejected.violations)}）`)
  }

  const badCatalog = compile(skillsFlow(), {
    skillCatalog: catalogRef({
      catalogId: 'x',
      version: 'v',
      templates: [
        { id: 'dup', version: '1', promptTemplate: 'p' },
        { id: 'dup', version: '1', promptTemplate: 'q' },
      ],
    }),
  })
  assert.equal(badCatalog.ok, false)
  assert.ok(badCatalog.violations.length > 0, '目录记录非法必须产生违规')
})

test('[T-U15a/compile] B8 declared 子计划内 session 节点静态 config.skills：递归校验与根层同源（复核修复 P1-1）', () => {
  const catalog = normalizeSkillCatalog(catalogRecord())
  // ① 目录透传进子计划递归：合法 id 编译通过
  const okCompiled = validateFlowDefinition(subplanSkillsFlow({ subSkills: [{ id: 'brief' }] }), { engineFace: 'dag', skillCatalog: catalog })
  const sub1 = okCompiled.flow.nodes.find((node) => node.id === 'root').config.subplan.nodes.find((node) => node.id === 'sub1')
  assert.deepEqual(sub1.config.skills, [{ id: 'brief' }])
  // ② 子计划内未知 id → 具名违规（证明 catalog 确实参与递归校验；修复前此处恒 CATALOG_MISSING）。
  // 信封：declared 子计划递归违规统一包 E_SUBPLAN_INVALID（内层 violations 保留具名码）。
  assert.throws(
    () => validateFlowDefinition(subplanSkillsFlow({ subSkills: [{ id: 'ghost' }] }), { engineFace: 'dag', skillCatalog: catalog }),
    (error) => {
      assert.equal(error.code, 'E_SUBPLAN_INVALID', `实际 ${error.code}`)
      const violation = (error.details?.violations ?? []).find((item) => item.path?.includes('config.skills'))
      assert.ok(violation, '子计划内须有具名 violation')
      assert.equal(violation.code, 'E_SKILL_UNKNOWN')
      return true
    },
    'declared 子计划内未知技能 id 应被拒绝',
  )
})

test('[T-U15a/compile] B7 dag 面编译同源通过（面隔离：skills 不是 dag 专属键）', () => {
  const catalog = normalizeSkillCatalog(catalogRecord())
  const { flow } = validateFlowDefinition(
    skillsFlow({ skills: [{ id: 'brief' }] }),
    { engineFace: 'dag', skillCatalog: catalog },
  )
  assert.deepEqual(flow.nodes.find((node) => node.id === 'n1').config.skills, [{ id: 'brief' }])
})

// ===================== C. createEngine 配置校验 =====================

test('[T-U15a/engine] C1 createEngine config.skillCatalog 非法 → E_FLOW_CONFIG fail-closed', () => {
  const executor = { run: async () => ({ kind: 'ok', output: { text: 'x' } }) }
  // P2-2：config.skillCatalog 只接受 { catalog, sha256 } 包装（裸记录/缺 sha/非法 sha/未知包装键 → E_FLOW_CONFIG）
  const badCases = [
    { config: { skillCatalog: catalogRecord() }, why: '裸记录（缺 sha256）' },
    { config: { skillCatalog: { catalog: catalogRecord() } }, why: '缺 sha256' },
    { config: { skillCatalog: { catalog: catalogRecord(), sha256: 'abc' } }, why: 'sha256 非 64 位十六进制' },
    { config: { skillCatalog: { catalog: catalogRecord(), sha256: 'A'.repeat(64) } }, why: 'sha256 大写' },
    { config: { skillCatalog: { catalog: catalogRecord(), sha256: 'a'.repeat(64), note: 'x' } }, why: '未知包装键' },
    { config: { skillCatalog: { catalogId: '', version: '', templates: [] } }, why: '裸非法记录' },
  ]
  for (const { config, why } of badCases) {
    assert.throws(
      () => createEngine({ executor, config }),
      (error) => {
        assert.equal(error.code, 'E_FLOW_CONFIG', `${why}：实际 ${error.code}`)
        assert.ok((error.details?.errors ?? []).length > 0, `${why}：逐条违规保留在 details.errors`)
        return true
      },
      `${why} 应 fail-closed`,
    )
  }
  // 合法包装 → 构造成功
  const engine = createEngine({ executor, config: { skillCatalog: catalogRef() } })
  assert.equal(engine.kind, 'flow-core')
})

// ===================== D. 运行期组装（适配层；组装点 = createBridgeExecutor） =====================

/** 适配层执行器契约：捕获 executorInput（含组装后的 prompt）。 */
function makeAdapterExecutor(calls = []) {
  return {
    async run(nodeSpec, input, scope) {
      calls.push({ nodeId: nodeSpec.id, input, runId: scope.runId })
      return { output: { text: 'done' }, sessionId: `sess:${scope.runId}:${nodeSpec.id}`, stopReason: 'completed' }
    },
  }
}

function makeWorkspace() {
  const storageDir = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'ure-tu15a-')), '.dsh-flow')
  fs.mkdirSync(storageDir, { recursive: true })
  return storageDir
}

/** 适配层直跑：createEngine（config.skillCatalog = {catalog,sha256} 包装）；engineFace 缺省 flow。 */
async function runViaAdapter({ def, configSkillCatalog, inputs, runId = 'R-TU15A', engineFace } = {}) {
  const storageDir = makeWorkspace()
  const calls = []
  const engine = createEngine({
    executor: makeAdapterExecutor(calls),
    config: configSkillCatalog === undefined ? {} : { skillCatalog: configSkillCatalog },
  })
  const result = await engine.run({
    flow: def,
    runId,
    storageDir,
    ...(inputs !== undefined ? { inputs } : {}),
    ...(engineFace !== undefined ? { engineFace } : {}),
  })
  return { result, calls, storageDir }
}

function entriesOf(storageDir, runId) {
  const filePath = path.join(storageDir, 'runs', `${runId}.jsonl`)
  return fs
    .readFileSync(filePath, 'utf8')
    .split(/\r?\n/)
    .filter((line) => line.trim() !== '')
    .map((line) => JSON.parse(line))
}

t('[T-U15a/runtime] D1 append：基座 prompt 后拼接技能正文，<<NODE_ID>> 渲染为节点 id', async () => {
  const def = skillsFlow({
    prompt: '你是测试节点。',
    skills: [{ id: 'report', params: { CONCLUSION_HINT: '一句话', EVIDENCE_RULE: '逐条列' } }],
  })
  const { result, calls } = await runViaAdapter({ def, configSkillCatalog: catalogRef() })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(
    calls[0].input.prompt,
    '你是测试节点。\n\n## 输出格式要求（技能：report）\n请按以下小节组织输出：\n- 节点：n1\n- 结论：一句话\n- 证据：逐条列',
    `实际 prompt=${JSON.stringify(calls[0].input.prompt)}`,
  )
})

t('[T-U15a/runtime] D2 replace + 多技能：按声明序拼接、整体替换基座 prompt', async () => {
  const def = skillsFlow({
    prompt: '这个基座应当被替换掉。',
    skills: [
      { id: 'brief', mode: 'replace' },
      // E_SKILL_MODE_MIXED 后同节点条目 mode 必须一致：多技能 replace 场景每条都显式声明。
      { id: 'report', mode: 'replace', params: { CONCLUSION_HINT: '一句话', EVIDENCE_RULE: '逐条列' } },
    ],
  })
  const { result, calls } = await runViaAdapter({ def, configSkillCatalog: catalogRef() })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(
    calls[0].input.prompt,
    '只输出三行以内的结论简报（技能：brief，节点 n1）。\n\n---\n\n## 输出格式要求（技能：report）\n请按以下小节组织输出：\n- 节点：n1\n- 结论：一句话\n- 证据：逐条列',
    `实际 prompt=${JSON.stringify(calls[0].input.prompt)}`,
  )
})

t('[T-U15a/runtime] D3 动态 id（{{vars.skillId}}）运行期解析命中；无 skills 的节点 prompt 不变', async () => {
  const def = skillsFlow({ skills: [{ id: '{{vars.skillId}}', version: '1.0' }] })
  const { result, calls } = await runViaAdapter({ def, configSkillCatalog: catalogRef(), inputs: { skillId: 'brief' } })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  // mode 缺省 = append：基座 prompt + 技能正文
  assert.equal(calls[0].input.prompt, '你是测试节点。\n\n只输出三行以内的结论简报（技能：brief，节点 n1）。')

  const plain = skillsFlow({ prompt: '基座。' })
  const plainRun = await runViaAdapter({ def: plain, configSkillCatalog: catalogRef() })
  assert.equal(plainRun.result.status, 'succeeded')
  assert.equal(plainRun.calls[0].input.prompt, '基座。', '未声明 skills 的节点不得被改动')
})

t('[T-U15a/runtime] D4 fail-closed：动态 id 渲染为空/未命中 → E_SKILL_UNKNOWN；引擎未配目录 + 动态 id → 运行期 E_SKILL_CATALOG_MISSING；静态 id + 未配目录 → 编译期拦截（信封 E_DSL_INVALID）', async () => {
  const emptyId = skillsFlow({ skills: [{ id: '{{vars.missing}}' }] })
  const emptyRun = await runViaAdapter({ def: emptyId, configSkillCatalog: catalogRef() })
  assert.equal(emptyRun.result.status, 'failed')
  assert.equal(emptyRun.result.errorCode, 'E_SKILL_UNKNOWN', JSON.stringify(emptyRun.result.error))

  // 动态 id 渲染成不在目录里的 id → 运行期 E_SKILL_UNKNOWN（动态 id 编译期放行、运行期拦截）
  const ghostDynamic = skillsFlow({ skills: [{ id: '{{vars.ghostId}}' }] })
  const ghostRun = await runViaAdapter({ def: ghostDynamic, configSkillCatalog: catalogRef(), inputs: { ghostId: 'ghost' } })
  assert.equal(ghostRun.result.status, 'failed')
  assert.equal(ghostRun.result.errorCode, 'E_SKILL_UNKNOWN', JSON.stringify(ghostRun.result.error))

  // 引擎未配目录 + 动态 id（编译期不可判）→ 运行期 E_SKILL_CATALOG_MISSING
  const noCatalog = skillsFlow({ skills: [{ id: '{{vars.skillId}}' }] })
  const noCatalogRun = await runViaAdapter({ def: noCatalog, configSkillCatalog: undefined, inputs: { skillId: 'brief' } })
  assert.equal(noCatalogRun.result.status, 'failed')
  assert.equal(noCatalogRun.result.errorCode, 'E_SKILL_CATALOG_MISSING', JSON.stringify(noCatalogRun.result.error))

  // 引擎未配目录 + 静态 id → 编译期具名违规（信封 E_DSL_INVALID；逐条码 E_SKILL_CATALOG_MISSING）
  const staticNoCatalog = skillsFlow({ skills: [{ id: 'brief' }] })
  const staticNoCatalogRun = await runViaAdapter({ def: staticNoCatalog, configSkillCatalog: undefined })
  assert.equal(staticNoCatalogRun.result.status, 'failed')
  assert.equal(staticNoCatalogRun.result.errorCode, 'E_DSL_INVALID', JSON.stringify(staticNoCatalogRun.result.error))
  assert.ok(
    (staticNoCatalogRun.result.error?.details?.violations ?? []).some((item) => item.code === 'E_SKILL_CATALOG_MISSING'),
    '编译期须有 E_SKILL_CATALOG_MISSING 违规',
  )
})

t('[T-U15a/runtime] D5 防手工拼装产物/目录换版：编译与部署目录分歧 → 运行期 E_SKILL_VERSION_MISMATCH / E_SKILL_PARAM_MISSING', async () => {
  const catalogV1 = normalizeSkillCatalog(catalogRecord())
  // ① 编译用 v1 目录、引擎部署 v2 目录（编译期校验只对 v1；运行期对 v2 → 版本不符在运行期暴露）
  const defVersioned = skillsFlow({ skills: [{ id: 'brief', version: '1.0' }] })
  const compiledV1 = validateFlowDefinition(defVersioned, { skillCatalog: catalogV1 })
  const callsA = []
  const bridgeA = createBridgeExecutor({ executor: makeAdapterExecutor(callsA) })
  const engineA = new FlowEngine({
    executors: { default: bridgeA, session: bridgeA },
    clock: new VirtualClock(0),
    skillCatalog: { catalog: normalizeSkillCatalog(catalogRecord({ briefVersion: '2.0' })), sha256: 'a'.repeat(64) },
  })
  const journalA = createMemoryJournal({ runId: 'R-TU15A-D5A' })
  const resultA = await engineA.run({ flow: compiledV1.flow, graph: compiledV1.graph, rawDsl: defVersioned }, { runId: 'R-TU15A-D5A', journal: journalA })
  assert.equal(resultA.status, 'failed')
  assert.equal(resultA.error?.code, 'E_SKILL_VERSION_MISMATCH', JSON.stringify(resultA.error))

  // ② 防手工拼装产物：编译期 params 齐、产物被篡改缺 EVIDENCE_RULE → 运行期 E_SKILL_PARAM_MISSING
  const def = skillsFlow({ skills: [{ id: 'report', params: { CONCLUSION_HINT: 'x', EVIDENCE_RULE: 'y' } }] })
  const compiled = validateFlowDefinition(def, { skillCatalog: catalogV1 })
  compiled.flow.nodes.find((node) => node.id === 'n1').config.skills = [{ id: 'report', params: { CONCLUSION_HINT: 'x' } }]
  const calls = []
  const bridge = createBridgeExecutor({ executor: makeAdapterExecutor(calls) })
  const engine = new FlowEngine({
    executors: { default: bridge, session: bridge },
    clock: new VirtualClock(0),
    skillCatalog: { catalog: catalogV1, sha256: 'a'.repeat(64) },
  })
  const journal = createMemoryJournal({ runId: 'R-TU15A-D5B' })
  const result = await engine.run({ flow: compiled.flow, graph: compiled.graph, rawDsl: def }, { runId: 'R-TU15A-D5B', journal })
  assert.equal(result.status, 'failed')
  assert.equal(result.error?.code, 'E_SKILL_PARAM_MISSING', JSON.stringify(result.error))
})

t('[T-U15a/runtime] D6 引擎级执行器（不经桥）声明 skills → 不受影响（组装只在桥内；守护既有执行器面）', async () => {
  // FakeSessionExecutor 直接接引擎（历史执行器面）：skills 声明不经过桥 → prompt 组装不发生、不误伤
  const catalog = normalizeSkillCatalog(catalogRecord())
  const def = skillsFlow({ skills: [{ id: 'brief' }] })
  const compiled = validateFlowDefinition(def, { skillCatalog: catalog })
  const journal = createMemoryJournal({ runId: 'R-TU15A-D6' })
  const fake = new FakeSessionExecutor({ defaultBehavior: { kind: 'ok', output: { text: 'hi' } } })
  const engine = new FlowEngine({ executors: { default: fake, session: fake }, clock: new VirtualClock(0) })
  const result = await engine.run({ flow: compiled.flow, graph: compiled.graph, rawDsl: def }, { runId: 'R-TU15A-D6', journal })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
})

// ===================== E. 账本锚点（run/created.payload.skillCatalog） =====================

t('[T-U15a/journal] E1 声明 skills 的 run → run/created.payload.skillCatalog = {catalogId,version,sha256}；无声明 DSL 不落键', async () => {
  const withSkills = skillsFlow({ skills: [{ id: 'brief' }] })
  const withRun = await runViaAdapter({
    def: withSkills,
    configSkillCatalog: { catalog: catalogRecord(), sha256: 'b'.repeat(64) },
    runId: 'R-TU15A-E1A',
  })
  assert.equal(withRun.result.status, 'succeeded', JSON.stringify(withRun.result.error))
  const createdWith = entriesOf(withRun.storageDir, 'R-TU15A-E1A').find((entry) => entry.event === JOURNAL_EVENT.RUN_CREATED)
  assert.deepEqual(createdWith.payload.skillCatalog, {
    catalogId: 'dsh-core-skill-catalog',
    version: '2026-12-17',
    sha256: 'b'.repeat(64),
  })

  const withoutSkills = skillsFlow({ prompt: '你是测试节点。' })
  const withoutRun = await runViaAdapter({ def: withoutSkills, configSkillCatalog: catalogRef(), runId: 'R-TU15A-E1B' })
  assert.equal(withoutRun.result.status, 'succeeded')
  const createdWithout = entriesOf(withoutRun.storageDir, 'R-TU15A-E1B').find((entry) => entry.event === JOURNAL_EVENT.RUN_CREATED)
  assert.equal('skillCatalog' in createdWithout.payload, false, '无 skills 声明的 payload 不得新增键（形状不变）')
})

t('[T-U15a/runtime] D7 params 字符串值按同一模板 scope 渲染（{{vars.*}}/{{flow.*}}）；number/boolean 参数按原值（复核修复 P1-2）', async () => {
  // ① 字符串参数：{{vars.*}} 与 {{flow.*}} 与动态 id 同一 scope 渲染
  const defStr = skillsFlow({
    skills: [{ id: 'report', params: { CONCLUSION_HINT: '{{vars.topic}}', EVIDENCE_RULE: '{{flow.id}}' } }],
  })
  const strRun = await runViaAdapter({ def: defStr, configSkillCatalog: catalogRef(), inputs: { topic: '缓存漂移' } })
  assert.equal(strRun.result.status, 'succeeded', JSON.stringify(strRun.result.error))
  assert.ok(
    strRun.calls[0].input.prompt.includes('- 结论：缓存漂移'),
    `vars 渲染缺失：${JSON.stringify(strRun.calls[0].input.prompt)}`,
  )
  assert.ok(
    strRun.calls[0].input.prompt.includes('- 证据：ure-tu15a-skills'),
    `flow 渲染缺失：${JSON.stringify(strRun.calls[0].input.prompt)}`,
  )

  // ② number/boolean 参数按原值 String() 化（不经模板渲染）
  const calcRecord = catalogRecord()
  calcRecord.templates.push({ id: 'calc', version: '1.0', name: '数值清单', promptTemplate: '系数：<<FACTOR>> 开关：<<FLAG>>' })
  const defNum = skillsFlow({ skills: [{ id: 'calc', params: { FACTOR: 3, FLAG: false } }] })
  const numRun = await runViaAdapter({ def: defNum, configSkillCatalog: catalogRef(calcRecord), runId: 'R-TU15A-D7B' })
  assert.equal(numRun.result.status, 'succeeded', JSON.stringify(numRun.result.error))
  assert.ok(numRun.calls[0].input.prompt.includes('系数：3 开关：false'), `实际=${JSON.stringify(numRun.calls[0].input.prompt)}`)
})

t('[T-U15a/runtime] D8 运行期组装防御式同判混用 mode → E_SKILL_MODE_MIXED；显式 append + 缺省 append 不误伤（复核修复 P1-3）', () => {
  const catalog = normalizeSkillCatalog(catalogRecord())
  // ① 显式 append + 缺省 append 同义 → 编译通过（不误伤）
  const okCompiled = validateFlowDefinition(
    skillsFlow({ skills: [{ id: 'brief', mode: 'append' }, { id: 'report', params: { CONCLUSION_HINT: 'x', EVIDENCE_RULE: 'y' } }] }),
    { skillCatalog: catalog },
  )
  assert.equal(okCompiled.flow.nodes.find((node) => node.id === 'n1').config.skills.length, 2)
  // ② 运行期防御：绕过编译直接调 composeSkillPrompt（invariant breach 不静默取首条 mode）
  const mixedNode = { id: 'n1', config: { skills: [{ id: 'brief', mode: 'append' }, { id: 'report', mode: 'replace', params: { CONCLUSION_HINT: 'x', EVIDENCE_RULE: 'y' } }] } }
  assert.throws(
    () => composeSkillPrompt({ node: mixedNode, catalog, basePrompt: '基座。', scope: {} }),
    (error) => error.code === 'E_SKILL_MODE_MIXED',
  )
})

t('[T-U15a/runtime] D9 declared 子计划内技能声明：运行期 prompt 注入（复核修复 P1-1 运行面）', async () => {
  const def = subplanSkillsFlow({ subSkills: [{ id: 'brief' }] })
  const { result, calls } = await runViaAdapter({ def, configSkillCatalog: catalogRef(), engineFace: 'dag', runId: 'R-TU15A-D9' })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  const sub1Call = calls.find((item) => item.nodeId === 'sub1')
  assert.ok(sub1Call, `子计划节点须被执行（calls=${JSON.stringify(calls.map((item) => item.nodeId))}）`)
  assert.equal(sub1Call.input.prompt, '子节点。\n\n只输出三行以内的结论简报（技能：brief，节点 sub1）。')
})

t('[T-U15a/journal] E2 仅 declared 子计划节点声明 skills → payload.skillCatalog 照常落锚点；flowDeclaresSkills 递归判定（复核修复 P2-3）', async () => {
  // ① 纯函数判定：多层子计划内声明 → true；子计划内无声明 → false
  assert.equal(flowDeclaresSkills({ nodes: [{ config: { subplan: { nodes: [{ config: { skills: [{ id: 'x' }] } }] } } }] }), true)
  assert.equal(flowDeclaresSkills({ nodes: [{ config: { subplan: { nodes: [{ config: {} }] } } }] }), false)
  // ② 真实 run：根层无 skills、仅子计划 sub1 声明 → run/created.payload.skillCatalog 落键
  const def = subplanSkillsFlow({ subSkills: [{ id: 'brief' }] })
  const run = await runViaAdapter({ def, configSkillCatalog: catalogRef(), engineFace: 'dag', runId: 'R-TU15A-E2' })
  assert.equal(run.result.status, 'succeeded', JSON.stringify(run.result.error))
  const created = entriesOf(run.storageDir, 'R-TU15A-E2').find((entry) => entry.event === JOURNAL_EVENT.RUN_CREATED)
  assert.deepEqual(created.payload.skillCatalog, { catalogId: 'dsh-core-skill-catalog', version: '2026-12-17', sha256: 'a'.repeat(64) })
})
