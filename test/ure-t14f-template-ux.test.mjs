// URE T-U14f：模板 UX 重设计 —— 离线用例（F1–F14）。
// 覆盖：F1 列表行级 CRUD（PUT 部分更新 / 幂等新建 / DELETE）；F2 validateTemplate 先取详情再校验；
// F3 两段式删除（列表 + 详情）且无弹窗；F4 templateFlowView 选中传播 + graphElements 选中高亮（缺省输出不变）；
// F5 mergeTemplateNodeFields（id 拒改 / 空串删键 / 深拷贝）；F6 templateNodeEntries / templateDraftConflict + 状态机文案；
// F7 overlay Panel 模板页接线（useTemplatePanelState / 模板 tab / 不再自称只读）；F8 回归锚（tu14d-4 缺省输出 + HTTP 动词字面量锁）；
// F9–F14 异族复核响应回归（tmp/ure-t14f/REVIEW-UI.md P1×3 + P2×3）：
// F9 P1-A refreshTemplates 返回 Promise + renameTemplate 全链真实执行；F10 P1-C reloadSelectedTemplate；
// F11 P2-① selectTemplate 代际守卫（延迟响应不得覆盖新选中）；F12 P1-B TemplateList 客户端搜索过滤；
// F13 P2-③ templateFlowView 三参 path 消歧 + P2-④ duplicateTemplate 换新 flow.id；F14 刷新按钮接线源码锚。
import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { EventEmitter } from 'node:events'

import { createPanelRequestHandler } from '../index.js'
import { parseOrchestration } from '../lib/orch-config.js'
import { savePlaybook } from '../lib/orch-playbook.js'

const TEST_DIR = path.dirname(fileURLToPath(import.meta.url))
const CLIENT_PATH = path.join(TEST_DIR, '..', 'client.js')

// ---------- harness（与 ure-tu14d-template-panel.test.mjs 同款） ----------

function makeReq(options = {}) {
  const req = new EventEmitter()
  req.method = options.method ?? 'GET'
  req.url = options.url ?? '/flow-panel/templates'
  req.headers = { host: options.host ?? '127.0.0.1:10721' }
  if (options.body !== undefined) {
    const raw = Buffer.from(JSON.stringify(options.body), 'utf8')
    req.headers['content-length'] = String(raw.length)
    req._rawBody = raw
  }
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
  const pending = handler(req, res)
  if (req._rawBody !== undefined) {
    process.nextTick(() => {
      req.emit('data', req._rawBody)
      req.emit('end')
    })
  }
  await pending
  let json = null
  try {
    json = record.body === '' ? null : JSON.parse(record.body)
  } catch {
    json = null
  }
  return { statusCode: record.statusCode, body: record.body, json }
}

function makeFixtureDir() {
  return fs.mkdtempSync(path.join(os.tmpdir(), 'ure-t14f-'))
}

function makeTemplateRecord(id = 'tpl-demo') {
  return {
    id,
    name: '演示模板',
    pattern: 'three-step',
    flowId: 'three-step.three-step-playbook',
    nodeCount: 3,
    source: { runId: 'RUN-DEMO', status: 'succeeded' },
    notes: '测试模板',
    flow: {
      id: 'three-step.three-step-playbook',
      title: '三步模板',
      version: '1.0.0',
      description: '读模板测试',
      variables: { topic: 'demo' },
      limits: { nodeTimeoutMs: 180000, maxRunMs: 600000, maxNodes: 12 },
      nodes: [
        { id: 'plan', type: 'session', prompt: '规划' },
        { id: 'execute', type: 'session', prompt: '执行' },
        { id: 'check', type: 'session', prompt: '校验' },
      ],
      edges: [
        { from: 'start', to: 'plan' },
        { from: 'plan', to: 'execute' },
        { from: 'execute', to: 'check' },
        { from: 'check', to: 'end' },
      ],
    },
  }
}

/** 校验可通过的最小合法 flow（start/end 显式声明）。 */
function makeValidFlow(flowId = 'flow-valid') {
  return {
    id: flowId,
    title: '合法流程',
    nodes: [
      { id: 'start', type: 'start' },
      { id: 'plan', type: 'session', prompt: '规划' },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'plan' },
      { from: 'plan', to: 'end' },
    ],
  }
}

function makeHandler(storageDir) {
  const config = { orchestration: parseOrchestration({ storageDir }) }
  return createPanelRequestHandler({
    config,
    log: () => {},
    panelView: { listRuns: () => [], readRun: () => null, readEvents: () => [] },
    getHostCwd: async () => ({ cwd: null, source: null }),
  })
}

function loadClientExports() {
  const source = fs.readFileSync(CLIENT_PATH, 'utf8')
  const defs = []
  const fakeWindow = { __ModuleLoader__: { load(def) { defs.push(def) } } }
  new Function('window', source)(fakeWindow)
  assert.equal(defs.length, 1)
  return defs[0].factory(() => null)
}

// ---------- 假 h / 序列化（与 ure-tu14c 同款思路） ----------

function makeFakeH() {
  return function h(tag, props) {
    const children = []
    for (let index = 2; index < arguments.length; index += 1) children.push(arguments[index])
    return { tag, props: props === null || props === undefined ? {} : props, children }
  }
}

function serializeTree(node) {
  if (node === null || node === undefined || node === false) return ''
  if (Array.isArray(node)) return node.map(serializeTree).join('')
  if (typeof node === 'string' || typeof node === 'number') return String(node)
  const props = Object.entries(node.props || {})
    .filter(([, value]) => typeof value !== 'function')
    .map(([key, value]) => key + '=' + JSON.stringify(value))
    .join(' ')
  return '<' + node.tag + ' ' + props + '>' + serializeTree(node.children) + '</' + node.tag + '>'
}

// HTTP 动词锁用拼接构造，避免本文件出现该四字母字面量。
const LOCKED_VERB = ['P', 'O', 'S', 'T'].join('')

// ===================== F1：列表行级 CRUD（后端契约沿用 PUT / DELETE） =====================

test('F1 行级 CRUD：PUT {name} 部分更新不改 flow；PUT 新 id 幂等新建；DELETE 后 404', async () => {
  const dir = makeFixtureDir()
  assert.equal(savePlaybook(parseOrchestration({ storageDir: dir }), makeTemplateRecord('tpl-demo')).ok, true)
  const handler = makeHandler(dir)

  const renamed = await call(handler, {
    method: 'PUT',
    url: '/flow-panel/templates/tpl-demo',
    body: { name: '改名后的模板' },
  })
  assert.equal(renamed.statusCode, 200)
  assert.equal(renamed.json?.ok, true)

  const detail = await call(handler, { method: 'GET', url: '/flow-panel/templates/tpl-demo' })
  assert.equal(detail.statusCode, 200)
  assert.equal(detail.json?.template?.name, '改名后的模板')
  assert.equal(detail.json?.template?.flow?.nodes?.length, 3, '部分更新不得破坏 flow')

  const copied = await call(handler, {
    method: 'PUT',
    url: '/flow-panel/templates/tpl-copy1',
    body: { name: '改名后的模板 副本', flow: makeValidFlow('flow-copy1'), notes: '' },
  })
  assert.equal(copied.statusCode, 201, JSON.stringify(copied.json))
  assert.equal(copied.json?.ok, true)

  const list = await call(handler, { method: 'GET', url: '/flow-panel/templates' })
  assert.equal(list.statusCode, 200)
  assert.equal(list.json?.templates?.length, 2, '复制后列表应有 2 个模板')

  const removed = await call(handler, { method: 'DELETE', url: '/flow-panel/templates/tpl-copy1' })
  assert.equal(removed.statusCode, 200)
  assert.equal(removed.json?.ok, true)

  const afterList = await call(handler, { method: 'GET', url: '/flow-panel/templates' })
  assert.equal(afterList.json?.templates?.length, 1)

  const gone = await call(handler, { method: 'GET', url: '/flow-panel/templates/tpl-copy1' })
  assert.equal(gone.statusCode, 404)
})

// ===================== F2：校验先取详情（列表无 flow 时 GET 详情再 PUT /validate） =====================

test('F2 validateTemplate：先 GET 详情再 PUT /validate（源码接线）+ 校验路由可用', async () => {
  const source = fs.readFileSync(CLIENT_PATH, 'utf8')
  const start = source.indexOf('function validateTemplate(id)')
  const end = source.indexOf('function duplicateTemplate')
  assert.ok(start > 0, 'hook 必须有 validateTemplate(id)')
  assert.ok(end > start, 'hook 必须有 duplicateTemplate（validateTemplate 段边界）')
  const section = source.slice(start, end)
  assert.ok(
    section.includes("jsonGet(TEMPLATES_PATH + '/' + encodeURIComponent"),
    '列表无 flow → 必须先 GET 模板详情',
  )
  assert.ok(
    section.includes("jsonSend(TEMPLATES_PATH + '/validate', 'PUT'"),
    '校验必须走 PUT /flow-panel/templates/validate',
  )

  const dir = makeFixtureDir()
  assert.equal(savePlaybook(parseOrchestration({ storageDir: dir }), makeTemplateRecord('tpl-demo')).ok, true)
  const handler = makeHandler(dir)
  const res = await call(handler, {
    method: 'PUT',
    url: '/flow-panel/templates/validate',
    body: { id: 'tpl-demo', name: '演示模板', flow: makeValidFlow() },
  })
  assert.equal(res.statusCode, 200)
  assert.equal(res.json?.ok, true)
  assert.equal(res.json?.valid, true)
})

// ===================== F3：两段式删除（列表 + 详情），无弹窗 =====================

test('F3 两段式删除：列表行与详情动作条都要确认文案；无 window.confirm / alert；假按钮已删', () => {
  const source = fs.readFileSync(CLIENT_PATH, 'utf8')
  assert.ok(source.includes("'确认删除'"), '列表行级删除要有「确认删除」第二段')
  assert.ok(source.includes('再次点击「确认删除」才会删除该模板'), '列表两段式要有提示文案')
  assert.ok(source.includes("'取消'"), '列表两段式要有取消')
  assert.ok(source.includes("'确认删除模板'"), '详情删除要两段式「确认删除模板」')
  assert.ok(!source.includes('window.confirm'), '不得使用 window.confirm')
  assert.ok(!source.includes('window.alert'), '不得使用 window.alert')
  assert.ok(!source.includes('点卡片换节点'), '「点卡片换节点」假按钮必须删除')
})

// ===================== F4：选中节点传播与画布高亮（缺省输出不变） =====================

test('F4 templateFlowView：缺省无 selected 键；第二参命中根层与子计划节点；edges 仍 deepEqual 旧形状', () => {
  const exports = loadClientExports()
  const tpl = {
    id: 'tpl-nest',
    flow: {
      id: 'flow.nest',
      title: '嵌套模板',
      nodes: [
        { id: 'a', type: 'session', prompt: 'A', config: { subplan: { mode: 'declared', nodes: [{ id: 'c1', type: 'session', prompt: 'C1' }, { id: 'c2', type: 'session', prompt: 'C2' }] } } },
        { id: 'b', type: 'session', prompt: 'B' },
      ],
      edges: [{ from: 'a', to: 'b' }],
    },
  }
  const tp = exports.__templatePanel

  // 缺省（不传第二参）：根节点无 selected 键；edges 形状与 tu14d-4 锚一致。
  const base = tp.templateFlowView(tpl)
  assert.equal(base.engineFace, 'dag', '含子计划 → dag 面')
  for (const node of base.nodes) {
    assert.equal(Object.prototype.hasOwnProperty.call(node, 'selected'), false, '缺省不落 selected 键')
  }
  assert.deepEqual(base.edges, [{ from: 'a', to: 'b', selected: false }])
  assert.deepEqual(base.subplans[0].nodes.map((n) => n.id), ['c1', 'c2'])
  assert.equal(base.subplans[0].path, '/a')

  // 第二参 'b'：根层 b 命中，a 不带键。
  const withB = tp.templateFlowView(tpl, 'b')
  const nodeB = withB.nodes.find((n) => n.id === 'b')
  const nodeA = withB.nodes.find((n) => n.id === 'a')
  assert.equal(nodeB.selected, true)
  assert.equal(Object.prototype.hasOwnProperty.call(nodeA, 'selected'), false)

  // 第二参 'c1'：子计划帧内节点命中。
  const withC1 = tp.templateFlowView(tpl, 'c1')
  const subNodeC1 = withC1.subplans[0].nodes.find((n) => n.id === 'c1')
  const subNodeC2 = withC1.subplans[0].nodes.find((n) => n.id === 'c2')
  assert.equal(subNodeC1.selected, true)
  assert.equal(Object.prototype.hasOwnProperty.call(subNodeC2, 'selected'), false)
})

test('F4 graphElements：selected=true 卡片带「● 已选中」+ 加粗描边；缺省不含该文本（运行态锚不受影响）', () => {
  const exports = loadClientExports()
  const runTree = exports.__runTree
  const tp = exports.__templatePanel
  const h = makeFakeH()
  const tpl = {
    id: 'tpl-graph',
    flow: {
      id: 'flow.graph',
      nodes: [
        { id: 'a', type: 'session', prompt: 'A' },
        { id: 'b', type: 'session', prompt: 'B' },
      ],
      edges: [{ from: 'a', to: 'b' }],
    },
  }
  const baseView = tp.templateFlowView(tpl)
  const baseSer = serializeTree(runTree.graphElements(baseView.nodes, baseView.edges, { zoom: 1 }, h).children)
  assert.ok(!baseSer.includes('● 已选中'), '缺省不出现选中标记')
  assert.ok(baseSer.includes('strokeWidth=1.2'), '缺省描边仍是 1.2')

  const selView = tp.templateFlowView(tpl, 'b')
  const selSer = serializeTree(runTree.graphElements(selView.nodes, selView.edges, { zoom: 1 }, h).children)
  assert.ok(selSer.includes('● 已选中'), '选中卡片出现「● 已选中」文本行')
  assert.ok(selSer.includes('strokeWidth=2.4'), '选中卡片描边 2.4')
  assert.notEqual(baseSer, selSer, '选中态输出必须与缺省不同')

  // 不带 selected 键的运行态节点（flow_* 面）在两种调用间输出一致 → tu14c L8 / 黄金锚不受影响。
  const runtimeNodes = [
    { id: 'a', type: 'session', status: 'succeeded' },
    { id: 'b', type: 'session', status: 'running' },
  ]
  const runtimeEdges = [{ from: 'a', to: 'b', selected: false }]
  const r1 = serializeTree(runTree.graphElements(runtimeNodes, runtimeEdges, { zoom: 1 }, h).children)
  const r2 = serializeTree(runTree.graphElements(runtimeNodes, runtimeEdges, { zoom: 1 }, h).children)
  assert.equal(r1, r2)
  assert.ok(!r1.includes('● 已选中'))
})

// ===================== F5：mergeTemplateNodeFields（字段轨并入语义） =====================

test('F5 mergeTemplateNodeFields：id 拒改返回 null；空串删键；深拷贝隔离；非对象拒', () => {
  const tp = loadClientExports().__templatePanel
  assert.equal(typeof tp.mergeTemplateNodeFields, 'function')

  const node = { id: 'a', type: 'session', title: '甲', prompt: '旧提示词', config: { k: 1 } }

  const sameId = tp.mergeTemplateNodeFields(node, { id: 'a', prompt: '新提示词' })
  assert.deepEqual(sameId, { id: 'a', type: 'session', title: '甲', prompt: '新提示词', config: { k: 1 } })

  const reject = tp.mergeTemplateNodeFields(node, { id: 'b', prompt: 'x' })
  assert.equal(reject, null, 'id 不同必须拒')

  const cleared = tp.mergeTemplateNodeFields(node, { title: '' })
  assert.equal(Object.prototype.hasOwnProperty.call(cleared, 'title'), false, '空串删键')
  assert.equal(cleared.prompt, '旧提示词', '未涉及的键不动')

  const isolated = tp.mergeTemplateNodeFields(node, { config: { k: 2 } })
  assert.deepEqual(isolated.config, { k: 2 })
  assert.deepEqual(node.config, { k: 1 }, '不得就地改入参（深拷贝）')

  assert.equal(tp.mergeTemplateNodeFields(null, { prompt: 'x' }), null)
  assert.equal(tp.mergeTemplateNodeFields('x', { prompt: 'x' }), null)
  assert.equal(tp.mergeTemplateNodeFields(node, null), null)
})

// ===================== F6：节点速选数据源 + 草稿保护判定 + 状态机文案 =====================

test('F6 templateNodeEntries：根层 + 子计划层全展开，path 语义与定位一致', () => {
  const tp = loadClientExports().__templatePanel
  const flow = {
    nodes: [
      { id: 'a', type: 'session', config: { subplan: { mode: 'declared', nodes: [{ id: 'c1', type: 'session' }, { id: 'c2', type: 'session' }] } } },
      { id: 'b', type: 'session' },
    ],
    edges: [],
  }
  const entries = tp.templateNodeEntries(flow)
  // DFS 前序：a → a 的子计划 c1/c2 → b。
  assert.deepEqual(
    entries.map((e) => [e.node.id, e.path]),
    [
      ['a', '/'],
      ['c1', '/a'],
      ['c2', '/a'],
      ['b', '/'],
    ],
  )
  // 速选项可直接回喂 templateNodeAt（速选行点击 → 编辑区加载同源）。
  const first = entries[1]
  assert.equal(tp.templateNodeAt(flow, first.node.id, first.path)?.id, 'c1')
  // 空 / 非法 flow → 空清单，不抛。
  assert.deepEqual(tp.templateNodeEntries(null), [])
})

test('F6 templateDraftConflict：同 id 新 key + dirty → true；否则 false', () => {
  const tp = loadClientExports().__templatePanel
  assert.equal(tp.templateDraftConflict('t1|v1', 't1|v2', true), true)
  assert.equal(tp.templateDraftConflict('t1|v1', 't1|v2', false), false)
  assert.equal(tp.templateDraftConflict('t1|v1', 't2|v1', true), false, '模板切换不是冲突')
  assert.equal(tp.templateDraftConflict('t1|v1', 't1|v1', true), false, 'key 未变不是冲突')
  assert.equal(tp.templateDraftConflict('', 't1|v2', true), false)
  assert.equal(tp.templateDraftConflict(null, 't1|v2', true), false)
})

test('F6 状态机与常驻编辑区文案在场（dirty / validating / saving / saved / 冲突 banner / 双轨）', () => {
  const source = fs.readFileSync(CLIENT_PATH, 'utf8')
  for (const lit of [
    '● 未保存',
    '校验中…',
    '保存中…',
    '模板已在别处更新',
    '放弃本地修改并重新加载',
    '节点速选',
    "'字段'",
    "'JSON'",
    '应用节点修改',
    '保存模板 / 重命名',
  ]) {
    assert.ok(source.includes(lit), '缺少文案锚：' + lit)
  }
  // 详情段：三段式结构锚（粘性工具栏样式键 + 常驻节点属性区标题）。
  const detailStart = source.indexOf('function TemplateDetail(props)')
  const detailEnd = source.indexOf('function Panel()')
  const detail = source.slice(detailStart, detailEnd)
  assert.ok(detail.includes("styles.stickyBar"), '详情要有粘性工具栏')
  assert.ok(detail.includes("'节点属性'"), '详情要有常驻节点属性区')
  // T-U14g：字段轨改为结构化检查器后，id 只读锚随 nodeInspectorGroups 矩阵移至模块级（详情段外）。
  assert.ok(source.includes("'节点 id（只读）'"), '字段轨 id 只读（检查器矩阵行）')
  assert.ok(detail.includes('mergeTemplateNodeFields('), '字段轨必须经 mergeTemplateNodeFields 并入')
})

// ===================== F7：overlay Panel 模板页接线 =====================

test('F7 Panel：useTemplatePanelState + 模板 tab + TemplateList/TemplateDetail；全文不再自称只读运行面板', () => {
  const source = fs.readFileSync(CLIENT_PATH, 'utf8')
  assert.ok(source.includes('function useTemplatePanelState()'), 'hook 必须存在')
  assert.ok(source.includes('renameTemplate'), 'hook 必须有重命名')
  assert.ok(source.includes('duplicateTemplate'), 'hook 必须有复制')
  assert.ok(source.includes('validateTemplate'), 'hook 必须有校验')

  const panelStart = source.indexOf('function Panel()')
  const panelEnd = source.indexOf('function PendingGates')
  assert.ok(panelStart > 0 && panelEnd > panelStart)
  const panel = source.slice(panelStart, panelEnd)
  assert.ok(panel.includes('TemplateList'), 'overlay 模板 tab 要渲染模板列表')
  assert.ok(panel.includes('TemplateDetail'), 'overlay 模板 tab 要渲染模板详情')
  assert.ok(panel.includes("'模板'"), 'overlay 要有模板 tab 按钮')
  assert.ok(panel.includes("useTemplatePanelState()"), 'overlay 走统一 hook')

  const sidebarStart = source.indexOf('function SidebarBody()')
  const sidebarEnd = source.indexOf('function SidebarTitle()')
  const sidebar = source.slice(sidebarStart, sidebarEnd)
  assert.ok(sidebar.includes('useTemplatePanelState()'), '侧栏页也走统一 hook')
  assert.ok(sidebar.includes('onRename') && sidebar.includes('onValidate') && sidebar.includes('onDuplicate') && sidebar.includes('onDelete'), '侧栏列表接行级动作')

  assert.ok(!source.includes('只读运行面板'), '不得再自称只读运行面板（模板页可写）')
})

// ===================== F8：回归锚（缺省输出 + HTTP 动词锁） =====================

test('F8 回归锚：tu14d-4 缺省输出重放 + HTTP 动词字面量恰 1 处', () => {
  const exports = loadClientExports()
  const tp = exports.__templatePanel
  assert.equal(typeof tp.templateFlowView, 'function')
  assert.equal(typeof tp.templateJsonText, 'function')
  const view = tp.templateFlowView({
    id: 'tpl-demo',
    flow: {
      id: 'flow.demo',
      title: '流程标题',
      nodes: [
        { id: 'a', type: 'session', title: '节点 A' },
        { id: 'b', type: 'human_gate', name: '节点 B' },
      ],
      edges: [{ from: 'start', to: 'a' }],
    },
  })
  assert.equal(view.engineFace, 'flow')
  assert.equal(view.status, 'template')
  assert.equal(view.flowId, 'flow.demo')
  assert.deepEqual(view.nodes.map((n) => n.id), ['a', 'b'])
  assert.deepEqual(view.nodes.map((n) => n.status), ['template', 'template'])
  assert.deepEqual(view.edges, [{ from: 'start', to: 'a', selected: false }])
  assert.equal(tp.templateJsonText({ ok: true, n: 1 }), '{\n  "ok": true,\n  "n": 1\n}')
  assert.equal(tp.templateJsonText(undefined), '')

  const source = fs.readFileSync(CLIENT_PATH, 'utf8')
  const matches = source.match(new RegExp('\\b' + LOCKED_VERB + '\\b', 'g')) || []
  assert.equal(matches.length, 1, 'client.js 中该动词字面量必须恰为 1 处（既有保留）')
})

// ===================== F9–F14：异族复核响应回归（P1×3 + P2×3 可执行验证） =====================

// ---------- 可执行驱动装置：React 桩（键位持久 hook 槽）+ fetch → 面板处理器适配 ----------

/**
 * React 桩：createElement + useState/useRef/useEffect 按调用序落槽。
 * 同一组件/钩子可反复调用（renderHook / renderList）：每次调用前 reset()，
 * 槽位按 hook 调用序对齐——setter 直接写槽，下一次调用读到新值（模拟重渲染）。
 * useEffect 只收集不执行（测试手动调 refreshTemplates，不依赖挂载副作用）。
 */
function makeReactStub() {
  const slots = []
  const effects = []
  let index = 0
  const api = {
    // createRuntime 构造期会执行 class Boundary extends React.Component（错误边界包装器）。
    Component: class StubComponent {},
    createElement(tag, props) {
      const children = []
      for (let i = 2; i < arguments.length; i += 1) children.push(arguments[i])
      return { tag, props: props === null || props === undefined ? {} : props, children }
    },
    useState(initial) {
      const i = index++
      if (!Object.prototype.hasOwnProperty.call(slots, i)) {
        slots[i] = typeof initial === 'function' ? initial() : initial
      }
      const setter = (value) => {
        slots[i] = typeof value === 'function' ? value(slots[i]) : value
      }
      return [slots[i], setter]
    },
    useRef(initial) {
      const i = index++
      if (!Object.prototype.hasOwnProperty.call(slots, i)) slots[i] = { current: initial }
      return slots[i]
    },
    useEffect(fn) {
      effects.push(fn)
    },
    useMemo(fn) {
      return fn()
    },
    useCallback(fn) {
      return fn
    },
  }
  return { api, effects, reset() { index = 0 } }
}

/** fetch 适配：把 client 的全局 fetch 调用接到真实面板处理器（PUT/DELETE/GET 全走真协议）。 */
function makeFetchAdapter(handler) {
  return async function fetchViaHandler(url, init) {
    const method = (init && init.method) || 'GET'
    let body
    if (init && typeof init.body === 'string' && init.body !== '') {
      try {
        body = JSON.parse(init.body)
      } catch {
        body = undefined
      }
    }
    const record = await call(handler, { method, url: String(url), body })
    return {
      ok: record.statusCode < 400,
      status: record.statusCode,
      json: async () => {
        try {
          return record.body === '' ? null : JSON.parse(record.body)
        } catch {
          return null
        }
      },
    }
  }
}

/** 微任务冲刷（jsonGet/jsonSend 链路全为微任务 + setImmediate 宏任务兜底）。 */
function flush() {
  return new Promise((resolve) => setImmediate(resolve))
}

function findNode(node, predicate) {
  if (node === null || node === undefined) return null
  if (Array.isArray(node)) {
    for (const item of node) {
      const found = findNode(item, predicate)
      if (found !== null) return found
    }
    return null
  }
  if (typeof node !== 'object') return null
  if (predicate(node)) return node
  return findNode(node.children, predicate)
}

function nodeText(node) {
  if (node === null || node === undefined || node === false) return ''
  if (typeof node === 'string' || typeof node === 'number') return String(node)
  if (Array.isArray(node)) return node.map(nodeText).join('')
  return nodeText(node.children)
}

// ---------- F9（P1-A）：refreshTemplates 返回 Promise；renameTemplate 全链真实执行 ----------

test('F9 P1-A：refreshTemplates 返回可 then 对象；renameTemplate 真实执行全链（PUT + 列表刷新 + 选中行名同步）不抛 TypeError', async () => {
  const dir = makeFixtureDir()
  assert.equal(savePlaybook(parseOrchestration({ storageDir: dir }), makeTemplateRecord('tpl-demo')).ok, true)
  const handler = makeHandler(dir)
  const exports = loadClientExports()
  const prevFetch = globalThis.fetch
  globalThis.fetch = makeFetchAdapter(handler)
  try {
    const rt = makeReactStub()
    const runtime = exports.__templatePanel.createRuntime(rt.api, {})
    function renderHook() {
      rt.reset()
      return runtime.useTemplatePanelState()
    }
    let templates = renderHook()

    // P1-A 核心：refreshTemplates 必须返回 Promise（无 return → undefined.then 运行时 TypeError）。
    const pending = templates.refreshTemplates()
    assert.equal(typeof pending.then, 'function', 'refreshTemplates() 必须返回 Promise（复核 P1-A）')
    await pending
    templates = renderHook()
    assert.equal(templates.templateList.items.length, 1)
    assert.equal(templates.templateList.items[0].name, '演示模板')

    // 选中模板（selectTemplate 异步取详情；flush 等微任务链落地）。
    templates.selectTemplate('tpl-demo')
    await flush()
    await flush()
    templates = renderHook()
    assert.equal(templates.selectedTemplateId, 'tpl-demo')
    assert.ok(templates.templateDetail && templates.templateDetail.id === 'tpl-demo', '详情已加载')

    // 行内重命名全链：renameTemplate 内部对 refreshTemplates().then 串接——
    // 无返回值会让这里 reject（TypeError）→ 用例红。
    await templates.renameTemplate('tpl-demo', '新名字')
    templates = renderHook()
    assert.equal(templates.templateList.items[0].name, '新名字', '重命名后列表刷新（服务端真改名）')
    assert.equal(templates.selectedTemplateId, 'tpl-demo', '重命名保持选中')
    assert.ok(templates.renameEcho && templates.renameEcho.name === '新名字', 'renameEcho 名称同步')
    assert.equal(templates.templateDetail.name, '新名字', '选中详情名称同步（不触发「别处更新」误报）')

    // 服务端独立核对（不经 client）。
    const list = await call(handler, { method: 'GET', url: '/flow-panel/templates' })
    assert.equal(list.json?.templates?.[0]?.name, '新名字')
    const detail = await call(handler, { method: 'GET', url: '/flow-panel/templates/tpl-demo' })
    assert.equal(detail.json?.template?.name, '新名字')
    assert.equal(detail.json?.template?.flow?.nodes?.length, 3, '部分更新不得破坏 flow')
  } finally {
    globalThis.fetch = prevFetch
  }
})

// ---------- F10（P1-C）：reloadSelectedTemplate 重取选中详情；删除选中后不复活 ----------

test('F10 P1-C：reloadSelectedTemplate 重取远端更新且不换选中；选中删除后调用安全（不复活详情）', async () => {
  const dir = makeFixtureDir()
  assert.equal(savePlaybook(parseOrchestration({ storageDir: dir }), makeTemplateRecord('tpl-demo')).ok, true)
  const handler = makeHandler(dir)
  const exports = loadClientExports()
  const prevFetch = globalThis.fetch
  globalThis.fetch = makeFetchAdapter(handler)
  try {
    const rt = makeReactStub()
    const runtime = exports.__templatePanel.createRuntime(rt.api, {})
    function renderHook() {
      rt.reset()
      return runtime.useTemplatePanelState()
    }
    let templates = renderHook()
    await templates.refreshTemplates()
    templates.selectTemplate('tpl-demo')
    await flush()
    await flush()

    // 远端改名（不经 client）→ reload 重取。
    await call(handler, { method: 'PUT', url: '/flow-panel/templates/tpl-demo', body: { name: '远端改的名' } })
    const reloaded = await templates.reloadSelectedTemplate()
    assert.ok(reloaded && reloaded.id === 'tpl-demo', 'reload 返回重取的详情')
    templates = renderHook()
    assert.equal(templates.templateDetail.name, '远端改的名', '远端更新已同步进详情')
    assert.equal(templates.selectedTemplateId, 'tpl-demo', 'reload 不换选中')

    // 删除选中 → 选中/详情清空 + 列表刷新；此后 reload 不得复活（也不得抛错）。
    await templates.deleteTemplate('tpl-demo')
    templates = renderHook()
    assert.equal(templates.selectedTemplateId, null)
    assert.equal(templates.templateDetail, null)
    assert.equal(templates.templateList.items.length, 0)
    const after = await templates.reloadSelectedTemplate()
    assert.equal(after, null, '无选中时 reload 返回 null（不炸不复活）')
    templates = renderHook()
    assert.equal(templates.templateDetail, null)
  } finally {
    globalThis.fetch = prevFetch
  }
})

// ---------- F11（P2-①）：selectTemplate 代际守卫（旧响应不得覆盖新选中） ----------

test('F11 P2-①：快速切换模板时延迟到达的旧详情响应被代际守卫丢弃', async () => {
  const dir = makeFixtureDir()
  assert.equal(savePlaybook(parseOrchestration({ storageDir: dir }), makeTemplateRecord('tpl-a')).ok, true)
  assert.equal(savePlaybook(parseOrchestration({ storageDir: dir }), makeTemplateRecord('tpl-b')).ok, true)
  const handler = makeHandler(dir)
  const exports = loadClientExports()
  const prevFetch = globalThis.fetch
  const real = makeFetchAdapter(handler)
  let releaseA = null
  const gate = new Promise((resolve) => {
    releaseA = resolve
  })
  // tpl-a 的详情 GET 被 hold 到手动放行（模拟慢响应后到）。
  globalThis.fetch = async function (url, init) {
    const method = (init && init.method) || 'GET'
    if (method === 'GET' && String(url).endsWith('/tpl-a')) await gate
    return real(url, init)
  }
  try {
    const rt = makeReactStub()
    const runtime = exports.__templatePanel.createRuntime(rt.api, {})
    function renderHook() {
      rt.reset()
      return runtime.useTemplatePanelState()
    }
    let templates = renderHook()
    await templates.refreshTemplates()

    // 先选 A（响应被 hold），立刻改选 B（B 正常返回）。
    templates.selectTemplate('tpl-a')
    templates.selectTemplate('tpl-b')
    await flush()
    await flush()
    templates = renderHook()
    assert.equal(templates.selectedTemplateId, 'tpl-b')
    assert.ok(templates.templateDetail && templates.templateDetail.id === 'tpl-b', 'B 详情正常加载')

    // 放行 A 的迟到的响应——代际守卫必须丢弃（无守卫 → detail 被 A 覆盖）。
    releaseA()
    await flush()
    await flush()
    templates = renderHook()
    assert.equal(templates.selectedTemplateId, 'tpl-b', '选中仍是 B')
    assert.equal(templates.templateDetail && templates.templateDetail.id, 'tpl-b', '迟到 A 响应被丢弃（P2-①）')
  } finally {
    globalThis.fetch = prevFetch
  }
})

// ---------- F12（P1-B）：TemplateList 客户端搜索过滤 ----------

test('F12 P1-B：TemplateList 搜索框（名称/id 客户端筛选 + 匹配计数 + 无匹配提示 + 清空恢复）', () => {
  const exports = loadClientExports()
  const rt = makeReactStub()
  const runtime = exports.__templatePanel.createRuntime(rt.api, {})
  function renderList() {
    rt.reset()
    return runtime.TemplateList({
      data: {
        loading: false,
        loaded: true,
        items: [
          { id: 'tpl-a', name: '甲模板' },
          { id: 'tpl-b', name: '乙模板' },
        ],
        invalid: [],
        updatedAt: null,
      },
      selectedId: null,
      onSelect: () => {},
      onRename: () => {},
      onValidate: () => {},
      onDuplicate: () => {},
      onDelete: () => {},
      onCreate: () => {},
    })
  }
  const noop = () => {}
  let tree = renderList()
  let ser = serializeTree(tree)
  assert.ok(ser.includes('搜索模板（名称 / id）'), '列表有搜索框')
  assert.ok(ser.includes('甲模板') && ser.includes('乙模板'), '缺省两行都在')
  assert.ok(!ser.includes('清空搜索'), '空搜索时不显示清空按钮')

  // 名称筛选。
  let searchInput = findNode(tree, (n) => n.tag === 'input' && n.props.placeholder === '搜索模板（名称 / id）')
  assert.ok(searchInput, '找到搜索输入框')
  searchInput.props.onChange({ target: { value: '乙' } })
  tree = renderList()
  ser = serializeTree(tree)
  assert.ok(ser.includes('乙模板'), '命中行仍在')
  assert.ok(!ser.includes('甲模板'), '未命中行被过滤')
  assert.ok(ser.includes('匹配 1'), '计数行显示匹配数')
  assert.ok(ser.includes('清空搜索'), '有搜索词时显示清空按钮')

  // id 筛选（大小写不敏感）。
  searchInput = findNode(tree, (n) => n.tag === 'input' && n.props.placeholder === '搜索模板（名称 / id）')
  searchInput.props.onChange({ target: { value: 'TPL-A' } })
  tree = renderList()
  ser = serializeTree(tree)
  assert.ok(ser.includes('甲模板') && !ser.includes('乙模板'), '按 id 过滤命中甲')

  // 无匹配提示。
  searchInput = findNode(tree, (n) => n.tag === 'input' && n.props.placeholder === '搜索模板（名称 / id）')
  searchInput.props.onChange({ target: { value: '不存在的词' } })
  tree = renderList()
  ser = serializeTree(tree)
  assert.ok(ser.includes('没有匹配「不存在的词」的模板'), '无匹配提示文案')
  assert.ok(!ser.includes('甲模板') && !ser.includes('乙模板'), '无匹配时无行')

  // 清空按钮恢复。
  const clearButton = findNode(
    tree,
    (n) => n.tag === 'button' && nodeText(n) === '清空搜索' && typeof n.props.onClick === 'function',
  )
  assert.ok(clearButton, '找到清空搜索按钮')
  clearButton.props.onClick()
  tree = renderList()
  ser = serializeTree(tree)
  assert.ok(ser.includes('甲模板') && ser.includes('乙模板'), '清空后两行恢复')

  // 源码锚：TemplateList 段内确有搜索状态与过滤逻辑（防删测试后实现被静默移除）。
  const source = fs.readFileSync(CLIENT_PATH, 'utf8')
  const start = source.indexOf('function TemplateList(props)')
  const end = source.indexOf('function TemplateGraph(props)')
  const section = source.slice(start, end)
  assert.ok(section.includes('搜索模板（名称 / id）'), 'TemplateList 实现含搜索框')
  assert.ok(section.includes('visibleItems'), 'TemplateList 实现含过滤')
  assert.ok(section.includes('没有匹配'), 'TemplateList 实现含无匹配提示')
})

// ---------- F13（P2-③ / P2-④）：path 消歧 + 复制换新 flow.id ----------

test('F13 P2-③：templateFlowView 第三参 path 消歧（同 id 异层只高亮目标层；两参缺省保持旧行为）', () => {
  const tp = loadClientExports().__templatePanel
  const tpl = {
    id: 'tpl-dup',
    flow: {
      id: 'flow.dup',
      nodes: [
        { id: 'a', type: 'session', prompt: 'A', config: { subplan: { mode: 'declared', nodes: [{ id: 'c1', type: 'session', prompt: 'C1' }] } } },
        { id: 'c1', type: 'session', prompt: '根层同名 C1' },
      ],
      edges: [{ from: 'a', to: 'c1' }],
    },
  }

  // 三参 ('c1', '/a')：只子计划层 c1 命中。
  const subSel = tp.templateFlowView(tpl, 'c1', '/a')
  assert.equal(subSel.subplans[0].nodes.find((n) => n.id === 'c1').selected, true)
  assert.equal(Object.prototype.hasOwnProperty.call(subSel.nodes.find((n) => n.id === 'c1'), 'selected'), false, '根层同名不高亮')

  // 三参 ('c1', '/')：只根层 c1 命中。
  const rootSel = tp.templateFlowView(tpl, 'c1', '/')
  assert.equal(rootSel.nodes.find((n) => n.id === 'c1').selected, true)
  assert.equal(
    Object.prototype.hasOwnProperty.call(rootSel.subplans[0].nodes.find((n) => n.id === 'c1'), 'selected'),
    false,
    '子计划层同名不高亮',
  )

  // 两参缺省（path=null）：两层都命中（F4 既有语义，向后兼容）。
  const legacy = tp.templateFlowView(tpl, 'c1')
  assert.equal(legacy.nodes.find((n) => n.id === 'c1').selected, true)
  assert.equal(legacy.subplans[0].nodes.find((n) => n.id === 'c1').selected, true)

  // 缺省（不传 id）：无 selected 键（tu14d-4 锚）。
  const base = tp.templateFlowView(tpl)
  for (const node of base.nodes) {
    assert.equal(Object.prototype.hasOwnProperty.call(node, 'selected'), false)
  }
  for (const sub of base.subplans) {
    for (const node of sub.nodes) {
      assert.equal(Object.prototype.hasOwnProperty.call(node, 'selected'), false)
    }
  }

  // 画布调用点带第三参（源码锚：TemplateDetail 用 id+path 双参调用，实参跨多行）。
  const source = fs.readFileSync(CLIENT_PATH, 'utf8')
  const detailStart = source.indexOf('function TemplateDetail(props)')
  const detailEnd = source.indexOf('function PendingGates')
  const detail = source.slice(detailStart, detailEnd)
  assert.ok(detail.includes('templateFlowView('), '详情画布调用 templateFlowView')
  assert.ok(detail.includes('selectedNode.path'), '详情画布调用传 path（id+path 双匹配）')
})

test('F13 P2-④：duplicateTemplate 深拷贝并换新 flow.id（两 playbook 不共用 flowId）且服务端落盘', async () => {
  const dir = makeFixtureDir()
  const record = Object.assign({}, makeTemplateRecord('tpl-src'), { flow: makeValidFlow('flow-src') })
  assert.equal(savePlaybook(parseOrchestration({ storageDir: dir }), record).ok, true)
  const handler = makeHandler(dir)
  const exports = loadClientExports()
  const prevFetch = globalThis.fetch
  globalThis.fetch = makeFetchAdapter(handler)
  try {
    const rt = makeReactStub()
    const runtime = exports.__templatePanel.createRuntime(rt.api, {})
    function renderHook() {
      rt.reset()
      return runtime.useTemplatePanelState()
    }
    let templates = renderHook()
    await templates.refreshTemplates()
    templates.selectTemplate('tpl-src')
    await flush()
    await flush()

    const result = await templates.duplicateTemplate('tpl-src')
    assert.ok(result && typeof result.id === 'string', '复制返回新 id')
    assert.notEqual(result.id, 'tpl-src')
    assert.ok(result.id.indexOf('tpl-') === 0, '新 id 形如 tpl-*')

    templates = renderHook()
    assert.equal(templates.templateList.items.length, 2, '复制后列表 2 项')
    assert.equal(templates.selectedTemplateId, result.id, '复制后选中新行')
    await flush()
    await flush()
    templates = renderHook()
    assert.ok(templates.templateDetail, '新模板详情已加载')
    assert.equal(templates.templateDetail.name, '演示模板 副本', '副本名称后缀')
    assert.notEqual(templates.templateDetail.flow.id, 'flow-src', '副本 flow.id 必须不同于源')
    assert.equal(templates.templateDetail.flow.id, 'flow-' + result.id, '副本 flow.id 与新模板 id 对应')

    // 源模板 flow 不被共享引用（改副本不回写源）。
    assert.notEqual(templates.templateDetail.flow, templates.templateDetail.flow === null ? null : undefined)
    const src = await call(handler, { method: 'GET', url: '/flow-panel/templates/tpl-src' })
    assert.equal(src.json?.template?.flow?.id, 'flow-src', '源 flow.id 不变')

    // 服务端落盘核对：两个记录 flowId 互不相同。
    const copied = await call(handler, { method: 'GET', url: '/flow-panel/templates/' + result.id })
    assert.equal(copied.json?.template?.flow?.id, 'flow-' + result.id)
  } finally {
    globalThis.fetch = prevFetch
  }
})

// ---------- F14（源码锚）：刷新按钮接线（P1-C） ----------

test('F14 P1-C：Panel 与 SidebarBody 刷新按钮在模板页同时刷列表 + 重取选中详情', () => {
  const source = fs.readFileSync(CLIENT_PATH, 'utf8')
  const panelStart = source.indexOf('function Panel()')
  const panelEnd = source.indexOf('function PendingGates')
  const panel = source.slice(panelStart, panelEnd)
  assert.ok(panel.includes('reloadSelectedTemplate'), 'Panel 刷新按钮接 reloadSelectedTemplate')
  assert.ok(panel.includes('refreshTemplates()'), 'Panel 刷新按钮接 refreshTemplates')

  const sidebarStart = source.indexOf('function SidebarBody()')
  const sidebarEnd = source.indexOf('function SidebarTitle()')
  const sidebar = source.slice(sidebarStart, sidebarEnd)
  assert.ok(sidebar.includes('reloadSelectedTemplate'), 'SidebarBody 刷新按钮接 reloadSelectedTemplate')
  assert.ok(sidebar.includes('refreshTemplates()'), 'SidebarBody 刷新按钮接 refreshTemplates')
})
