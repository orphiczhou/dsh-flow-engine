/**
 * URE/T-U15a（PR-03a）插件侧：bundled 节点技能目录（skills/CATALOG.json）装载与只读目录路由。
 *
 * 对应内核用例 test/ure-tu15a-skills.test.js（合成/校验/缺失 fail-closed 在内核唯一实现，
 * 本文件只覆盖插件侧薄层）：
 *  ① loader：读 bundled CATALOG.json + sha256（原始字节）+ 无永久缓存（每次读盘返回新对象且 sha 一致）；
 *  ② 内核 normalizeSkillCatalog 校验 bundled 记录通过（插件不自造第二套校验）；
 *  ③ catalogSummary 摘要投影：无 promptTemplate 正文、mode='append'、占位符提取（排除内建 NODE_ID）；
 *  ④ catalogSummary fail-closed 分支：装载失败 → E_SKILL_CATALOG_UNAVAILABLE（不抛、不含绝对路径）；
 *  ⑤ parsePanelPath：/flow-panel/skill-catalog（含尾斜杠）→ route 'skillCatalog'；
 *  ⑥ 只读路由：POST → 405；GET → 200 摘要（14 模板、无正文、无 ACAO、no-store）；
 *  ⑦ apply() 注入（fail-open 装配，engine:auto 真内核）：flow_run 带 skills 的 session 节点 →
 *     startActivation 收到「基座 prompt + 技能正文（占位符替换）」；journal run/created.payload.skillCatalog
 *     = {catalogId, version, sha256}；无 skills 的 flow → payload 无 skillCatalog 键；
 *  ⑧ [P8] 模板校验/保存通道与运行期装配同源：装配目录 → POST /templates/validate 对静态 skills
 *     valid:true、保存后 config.skills 原样读回（不剥离）；未装配目录 → 同码 fail-closed
 *     E_SKILL_CATALOG_MISSING（不静默放行）。
 */

import test from 'node:test'
import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import { mkdtemp, rm } from 'node:fs/promises'
import { EventEmitter } from 'node:events'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

import { normalizeSkillCatalog } from '../flow-core/index.js'
import { apply, createPanelRequestHandler, parsePanelPath } from '../index.js'
import { loadBundledSkillCatalog, catalogSummary, SKILL_CATALOG_DEFAULT_MODE } from '../lib/skill-catalog.js'

const EXPECTED_CATALOG_ID = 'dsh-node-skill-catalog'
const EXPECTED_TEMPLATE_IDS = [
  'sk.root-plan', 'sk.plan-audit', 'sk.mid-plan', 'sk.research', 'sk.build', 'sk.document',
  'sk.review', 'sk.judge', 'sk.integrate', 'sk.fix', 'sk.acceptance', 'sk.retro',
  'sk.lead-adaptive', 'sk.adaptive-worker',
]

// ===================== ① loader =====================

test('[P1] loadBundledSkillCatalog：无永久缓存：每次读盘返回新对象且 sha 一致', () => {
  const first = loadBundledSkillCatalog()
  assert.equal(first.ok, true, JSON.stringify(first))
  assert.equal(first.record.catalogId, EXPECTED_CATALOG_ID)
  assert.equal(first.record.version, '1.1.0')
  assert.equal(first.record.templates.length, 14)
  assert.match(first.sha256, /^[0-9a-f]{64}$/, 'sha256 = 原始字节 hex')

  const bytes = readFileSync(path.join(path.dirname(fileURLToPath(import.meta.url)), '..', 'skills', 'CATALOG.json'))
  assert.equal(first.sha256, createHash('sha256').update(bytes).digest('hex'), 'sha256 与磁盘原始字节一致')

  const second = loadBundledSkillCatalog()
  assert.equal(second.ok, true, JSON.stringify(second))
  assert.equal(second.sha256, first.sha256)
  assert.deepStrictEqual(second.record, first.record, 'record 内容一致')
  assert.notStrictEqual(second, first, '无永久引用缓存：每次读盘返回新对象')
})

// ===================== ② 内核唯一校验 =====================

test('[P2] bundled 记录经内核 normalizeSkillCatalog 校验通过（插件不自造校验）', () => {
  const entry = loadBundledSkillCatalog()
  assert.equal(entry.ok, true)
  const normalized = normalizeSkillCatalog(entry.record)
  assert.equal(normalized.templateMap.size, 14)
})

// ===================== ③ catalogSummary 摘要投影 =====================

test('[P3] catalogSummary：无 promptTemplate 正文；模板字段齐备；mode=append；占位符提取排除 NODE_ID', () => {
  const summary = catalogSummary()
  assert.equal(summary.ok, true, JSON.stringify(summary))
  assert.equal(summary.catalogId, EXPECTED_CATALOG_ID)
  assert.equal(summary.version, '1.1.0')
  assert.equal(summary.sha256, loadBundledSkillCatalog().sha256)
  assert.equal(summary.templates.length, 14)
  assert.deepEqual(summary.templates.map((template) => template.id), EXPECTED_TEMPLATE_IDS)

  assert.equal(JSON.stringify(summary).includes('promptTemplate'), false, '摘要永不携带 promptTemplate 正文')
  for (const template of summary.templates) {
    assert.equal(typeof template.version, 'string')
    assert.ok(template.name.length > 0)
    assert.ok(Array.isArray(template.roles), 'roles 数组')
    assert.equal(template.mode, SKILL_CATALOG_DEFAULT_MODE)
    assert.equal(template.mode, 'append')
    assert.ok(!template.placeholders.includes('NODE_ID'), '内建 NODE_ID 不进展示占位符清单')
  }
  const research = summary.templates.find((template) => template.id === 'sk.research')
  assert.deepEqual(research.placeholders, ['PLAN_PATH', 'TEMPLATE_PATH', 'FINDINGS_PATH', 'FINDINGS_MD_PATH'])
})

// ===================== ④ fail-closed 分支 =====================

test('[P4] catalogSummary(装载失败) → E_SKILL_CATALOG_UNAVAILABLE（不抛、不含绝对路径）', () => {
  const summary = catalogSummary({ ok: false, reason: 'skills/CATALOG.json 不可读（缺失或 IO 失败）' })
  assert.deepEqual(summary, { ok: false, error: { code: 'E_SKILL_CATALOG_UNAVAILABLE', message: 'skills/CATALOG.json 不可读（缺失或 IO 失败）' } })
  assert.equal(JSON.stringify(summary).includes('D:\\'), false, '失败分支不泄漏绝对路径')
})

// ===================== ⑤⑥ 只读目录路由 =====================

test('[P5] parsePanelPath：/flow-panel/skill-catalog（含尾斜杠）→ route skillCatalog', () => {
  assert.equal(parsePanelPath('/flow-panel/skill-catalog').route, 'skillCatalog')
  assert.equal(parsePanelPath('/flow-panel/skill-catalog/').route, 'skillCatalog')
  // 既有路由不受影响
  assert.equal(parsePanelPath('/flow-panel/templates').route, 'templates')
})

function makeReq(options = {}) {
  const req = new EventEmitter()
  req.method = options.method ?? 'GET'
  req.url = options.url ?? '/flow-panel/skill-catalog'
  req.headers = { host: options.host ?? '127.0.0.1:10721' }
  req.destroy = () => {}
  return req
}

function makeRes() {
  const record = { statusCode: null, headers: {}, body: '' }
  const res = {
    statusCode: 200,
    setHeader(key, value) {
      record.headers[String(key).toLowerCase()] = value
    },
    end(body) {
      record.statusCode = res.statusCode
      record.body = body === undefined ? '' : String(body)
    },
  }
  return { res, record }
}

async function call(handler, options = {}) {
  const { res, record } = makeRes()
  const req = makeReq(options)
  if (options.body !== undefined) {
    const payload = Buffer.from(typeof options.body === 'string' ? options.body : JSON.stringify(options.body), 'utf8')
    process.nextTick(() => {
      req.emit('data', payload)
      req.emit('end')
    })
  }
  await handler(req, res)
  let json = null
  try {
    json = record.body === '' ? null : JSON.parse(record.body)
  } catch {
    json = null
  }
  return { statusCode: record.statusCode, body: record.body, json, headers: record.headers }
}

function makePanelHandler() {
  return createPanelRequestHandler({
    config: {},
    log: () => {},
    panelView: { listRuns: () => [], readRun: () => null, readEvents: () => [] },
    getHostCwd: async () => ({ cwd: null, source: null }),
  })
}

test('[P6] GET /flow-panel/skill-catalog → 200 摘要（无正文、无 ACAO）；POST → 405', async () => {
  const handler = makePanelHandler()
  const ok = await call(handler, { method: 'GET', url: '/flow-panel/skill-catalog' })
  assert.equal(ok.statusCode, 200)
  assert.equal(ok.json.ok, true)
  assert.equal(ok.json.catalogId, EXPECTED_CATALOG_ID)
  assert.equal(ok.json.version, '1.1.0')
  assert.match(ok.json.sha256, /^[0-9a-f]{64}$/)
  assert.equal(ok.json.templates.length, 14)
  assert.equal(JSON.stringify(ok.json).includes('promptTemplate'), false, '响应体不携带 promptTemplate 正文')
  assert.equal(ok.headers['access-control-allow-origin'], undefined, '无 CORS 通配头')
  assert.equal(ok.headers['cache-control'], 'no-store')

  const okSlash = await call(handler, { method: 'GET', url: '/flow-panel/skill-catalog/' })
  assert.equal(okSlash.statusCode, 200)

  const denied = await call(handler, { method: 'POST', url: '/flow-panel/skill-catalog' })
  assert.equal(denied.statusCode, 405, '目录只读：POST 405')
})

// ===================== ⑦ apply() 注入 E2E（fail-open 装配 + 真内核编译/注入） =====================

function makeCtx({ startActivation } = {}) {
  const tools = new Map()
  const ctx = {
    tools: {
      register(definition) {
        tools.set(definition.name, definition)
        return () => tools.delete(definition.name)
      },
    },
    subagents: {
      list: () => ['spawn'],
      getProvider: (name) => (name === 'spawn' ? { name: 'spawn' } : undefined),
      startActivation:
        startActivation ??
        (async () => ({ childId: 'c', result: Promise.resolve({ output: '{}', stopReason: 'completed' }), dispose: async () => {} })),
    },
    agents: { get: () => undefined },
    sessionQuery: { readSession: async () => ({}) },
    get: (key) => ({ jobs: { start() {} }, timer: { interval() {} } }[key]),
    effect: (fn) => fn(),
    logger: { info() {}, warn() {} },
  }
  return { ctx, tools }
}

test('[P7] apply() 注入 bundled catalog → skills 节点注入技能 prompt + run/created.payload.skillCatalog 冻结；无 skills 不落键', async () => {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'ure-tu15a-catalog-'))
  const storageDir = path.join(workspace, '.dsh-flow')
  const activations = []
  const startActivation = async (spec) => {
    activations.push(spec)
    return { childId: 'c', result: Promise.resolve({ output: '{}', stopReason: 'completed' }), dispose: async () => {} }
  }
  const { ctx, tools } = makeCtx({ startActivation })
  apply(ctx, { storageDir, engine: 'auto' })
  try {
    const exec = { agent: { session: { id: 'ses-tu15a-catalog' } }, cwd: workspace, signal: new AbortController().signal }
    const result = await tools.get('flow_run').execute(
      {
        flow: {
          id: 'ure-tu15a-plugin-skills',
          dslVersion: '0.1',
          nodes: [
            { id: 'start', type: 'start' },
            {
              id: 'n1',
              type: 'session',
              config: {
                prompt: '基座提示。',
                outputExtract: 'text',
                skills: [
                  {
                    id: 'sk.research',
                    params: { PLAN_PATH: '/tmp/plan.md', TEMPLATE_PATH: '/tmp/tpl.md', FINDINGS_PATH: '/tmp/f.json', FINDINGS_MD_PATH: '/tmp/f.md' },
                  },
                ],
              },
            },
            { id: 'end', type: 'end' },
          ],
          edges: [{ from: 'start', to: 'n1' }, { from: 'n1', to: 'end' }],
        },
        runId: 'R-TU15A-SKILLS',
      },
      exec,
    )
    assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
    assert.equal(activations.length, 1)
    const text = activations[0].prompt?.[0]?.text ?? ''
    const entry = loadBundledSkillCatalog()
    const research = entry.record.templates.find((template) => template.id === 'sk.research')
    const bodyHead = research.promptTemplate.split('<<')[0]
    assert.ok(text.startsWith('基座提示。'), '基座 prompt 在前（append 语义）')
    assert.ok(text.includes(bodyHead), '技能正文已注入')
    assert.ok(text.includes('/tmp/plan.md'), 'PLAN_PATH 参数已替换')
    assert.ok(!text.includes('<<'), '所有占位符已替换')
    assert.ok(text.includes('n1'), 'NODE_ID 已替换为节点 id')

    const journalPath = path.join(storageDir, 'runs', 'R-TU15A-SKILLS.jsonl')
    const entries = readFileSync(journalPath, 'utf8').split('\n').filter((line) => line.trim() !== '').map((line) => JSON.parse(line))
    const created = entries.find((item) => item.event === 'run/created')
    assert.deepEqual(created.payload.skillCatalog, { catalogId: EXPECTED_CATALOG_ID, version: '1.1.0', sha256: entry.sha256 })

    // 对照：无 skills 的 flow → run/created.payload 无 skillCatalog 键
    const plain = await tools.get('flow_run').execute(
      {
        flow: {
          id: 'ure-tu15a-plain',
          dslVersion: '0.1',
          nodes: [{ id: 'start', type: 'start' }, { id: 'p1', type: 'session', config: { prompt: 'plain', outputExtract: 'text' } }, { id: 'end', type: 'end' }],
          edges: [{ from: 'start', to: 'p1' }, { from: 'p1', to: 'end' }],
        },
        runId: 'R-TU15A-PLAIN',
      },
      exec,
    )
    assert.equal(plain.status, 'succeeded', JSON.stringify(plain.error))
    const plainEntries = readFileSync(path.join(storageDir, 'runs', 'R-TU15A-PLAIN.jsonl'), 'utf8')
      .split('\n')
      .filter((line) => line.trim() !== '')
      .map((line) => JSON.parse(line))
    assert.equal('skillCatalog' in plainEntries.find((item) => item.event === 'run/created').payload, false, '无 skills → 不落 skillCatalog 键')
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})

// ===================== ⑧ 模板校验/保存通道与运行期装配同源（PR-03 实机修复回归） =====================
//
// 实机缺陷：模板页给 session 节点添加静态技能 → 「保存模板」/「校验模板」报
// E_SKILL_CATALOG_MISSING，而引擎运行期装配已带目录。根因 = validateTemplateFlow →
// compileWithFlowCore 未透传装配期注入的 config.skillCatalog。回归锁三点：
// ① 装配目录时：模板校验通道对静态 skills → valid:true（与 run 面同一判定）；
// ② 未装配目录时：同码 fail-closed E_SKILL_CATALOG_MISSING（不静默放行）；
// ③ 保存后读回：flow.nodes[*].config.skills 原样保留（不被剥离）。

function skillsTemplateFlow() {
  return {
    id: 'tpl-skills-demo',
    dslVersion: '0.1',
    nodes: [
      { id: 'start', type: 'start' },
      {
        id: 'n1',
        type: 'session',
        config: {
          prompt: '基座提示。',
          outputExtract: 'text',
          skills: [
            {
              id: 'sk.research',
              params: { PLAN_PATH: '/tmp/plan.md', TEMPLATE_PATH: '/tmp/tpl.md', FINDINGS_PATH: '/tmp/f.json', FINDINGS_MD_PATH: '/tmp/f.md' },
            },
          ],
        },
      },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'n1' },
      { from: 'n1', to: 'end' },
    ],
  }
}

function makePanelHandlerWithConfig(config) {
  return createPanelRequestHandler({
    config,
    log: () => {},
    panelView: { listRuns: () => [], readRun: () => null, readEvents: () => [] },
    getHostCwd: async () => ({ cwd: null, source: null }),
  })
}

test('[P8] 模板校验/保存通道与运行期装配同源：装配目录 → 静态 skills 校验通过且保存不剥离；未装配 → 同码 fail-closed', async () => {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'ure-tu15a-tpl-'))
  try {
    const entry = loadBundledSkillCatalog()
    const playbookDir = path.join(workspace, 'playbooks')
    const withCatalog = makePanelHandlerWithConfig({
      skillCatalog: { catalog: entry.record, sha256: entry.sha256 },
      orchestration: { toolsEnabled: false, playbookDir },
    })
    const withoutCatalog = makePanelHandlerWithConfig({
      orchestration: { toolsEnabled: false, playbookDir },
    })

    // ① 装配目录：/templates/validate 对静态 skills → valid:true
    const checked = await call(withCatalog, { method: 'POST', url: '/flow-panel/templates/validate', body: { flow: skillsTemplateFlow() } })
    assert.equal(checked.statusCode, 200, checked.body)
    assert.equal(checked.json.ok, true)
    assert.equal(checked.json.valid, true, `修复后模板校验应通过：${JSON.stringify(checked.json.violations)}`)
    assert.equal(checked.json.engineFace, 'flow')

    // ② 未装配目录：同码 fail-closed（与运行期 E_SKILL_CATALOG_MISSING 一致；不静默放行）
    const denied = await call(withoutCatalog, { method: 'POST', url: '/flow-panel/templates/validate', body: { flow: skillsTemplateFlow() } })
    assert.equal(denied.statusCode, 200)
    assert.equal(denied.json.ok, true)
    assert.equal(denied.json.valid, false, '无目录时静态 skills 不得通过')
    const missing = (denied.json.violations ?? []).find((item) => item.code === 'E_SKILL_CATALOG_MISSING')
    assert.ok(missing, `无目录 → E_SKILL_CATALOG_MISSING：${JSON.stringify(denied.json.violations)}`)

    // ③ 装配目录：保存模板 → 201；读回 flow.nodes[*].config.skills 原样保留
    const saved = await call(withCatalog, {
      method: 'POST',
      url: '/flow-panel/templates',
      body: { id: 'tpl-skills-demo', name: '技能模板回归', flow: skillsTemplateFlow() },
    })
    assert.equal(saved.statusCode, 201, saved.body)
    assert.equal(saved.json.ok, true)
    const readBack = await call(withCatalog, { method: 'GET', url: '/flow-panel/templates/tpl-skills-demo' })
    assert.equal(readBack.statusCode, 200, readBack.body)
    const node = readBack.json.template.flow.nodes.find((item) => item.id === 'n1')
    assert.deepEqual(node.config.skills, skillsTemplateFlow().nodes[1].config.skills, '保存后 config.skills 不被剥离')
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})
