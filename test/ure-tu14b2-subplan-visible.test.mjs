// URE T-U14b2：面板递归可见性修正 —— 离线用例。
// 夹具 = test/fixtures/tu14b2/realmachine-s9d.jsonl（真机账本 URE-P0-DAG-20261213-S9D 原样复制，SHA256=B546D6FC…3AC5）。
// C1/C2 投影层（panel-view.js）；C3–C5 客户端层（client.js，仿 ure-tu14b-node-tree.test.mjs 的假 h 写法）；
// C6/C7 成环守卫（BUG-2：畸形账本不得栈溢出）；C8 子计划边 64 上限截断（复核 F-3）；
// C9 同 path 不同父节点（畸形账本）兄弟 key 不冲突（复核 F-2）。
// 子图 svg 的 aria-label 是静态串「子计划只读流程图」（复核 F-1：动态串只进文本子节点）。
import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

import { projectRun, projectSubplans } from '../lib/panel-view.js'

const TEST_DIR = path.dirname(fileURLToPath(import.meta.url))
const FIXTURE_PATH = path.join(TEST_DIR, 'fixtures', 'tu14b2', 'realmachine-s9d.jsonl')

function loadFixtureEntries(filePath = FIXTURE_PATH) {
  const lines = fs.readFileSync(filePath, 'utf8').split(/\r?\n/).filter((line) => line.trim() !== '')
  return lines.map((line) => JSON.parse(line))
}

/** 把账本条目投影成 RunView（snapshot.nodes 给空——C1/C2 只看 edges / subplans）。 */
function projectFixtureView(entries) {
  return projectRun({
    runId: 'URE-P0-DAG-20261213-S9D',
    snapshot: { runId: 'URE-P0-DAG-20261213-S9D', status: 'succeeded', nodes: [] },
    integrity: { state: 'anchored' },
    entries,
  })
}

const edgeKeys = (edges) => edges.map((edge) => `${edge.from}->${edge.to}`)

// ===================== client.js 视图断言辅助（仿 ure-tu14b-node-tree.test.mjs） =====================

const CLIENT_PATH = path.join(TEST_DIR, '..', 'client.js')
const STAGE1_CLIENT = path.join(TEST_DIR, 'fixtures', 'tu14b', 'stage1-client.js')

function makeFakeH() {
  return function h(tag, props) {
    const children = []
    for (let index = 2; index < arguments.length; index += 1) children.push(arguments[index])
    return { tag, props: props === null || props === undefined ? {} : props, children }
  }
}

function walkTree(node, visit) {
  if (node === null || node === undefined || typeof node !== 'object') return
  if (Array.isArray(node)) {
    for (const child of node) walkTree(child, visit)
    return
  }
  visit(node)
  for (const child of node.children) walkTree(child, visit)
}

function collectText(node, out) {
  if (node === null || node === undefined || typeof node !== 'object') return
  if (Array.isArray(node)) {
    for (const child of node) collectText(child, out)
    return
  }
  for (const child of node.children) {
    if (typeof child === 'string' || typeof child === 'number') out.push(String(child))
    else collectText(child, out)
  }
}

function textsOf(tree) {
  const texts = []
  collectText(tree, texts)
  return texts
}

function textJoined(tree) {
  return textsOf(tree).join('\u0000')
}

const HTML_ESCAPES = { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }

function escapeHtmlText(text) {
  return text.replace(/[&<>"']/g, (ch) => HTML_ESCAPES[ch])
}

/** 树序列化（黄金比对口径同 ure-tu14b-node-tree.test.mjs）。 */
function serializeTree(node) {
  if (node === null || node === undefined || node === false) return ''
  if (Array.isArray(node)) return node.map(serializeTree).join('')
  if (typeof node === 'string') return escapeHtmlText(node)
  if (typeof node === 'number') return String(node)
  const attrs = Object.entries(node.props)
    .filter(([key]) => key !== 'key')
    .map(([key, value]) => {
      const text = typeof value === 'object' ? JSON.stringify(value) : String(value)
      return ` ${key}="${escapeHtmlText(text)}"`
    })
    .join('')
  return `<${node.tag}${attrs}>${node.children.map(serializeTree).join('')}</${node.tag}>`
}

function loadClientExports(clientPath = CLIENT_PATH) {
  const source = fs.readFileSync(clientPath, 'utf8')
  const defs = []
  const fakeWindow = { __ModuleLoader__: { load(def) { defs.push(def) } } }
  new Function('window', source)(fakeWindow)
  assert.equal(defs.length, 1)
  assert.equal(defs[0].id, '@local/dsh-flow-engine')
  const exports = defs[0].factory(() => null)
  assert.equal(typeof exports.apply, 'function')
  return exports
}

/** 收集满足谓词的 vdom 节点。 */
function findNodes(tree, pred) {
  const out = []
  walkTree(tree, (node) => {
    if (pred(node)) out.push(node)
  })
  return out
}

/** 某 svg（按 aria-label 定位）内 `n-*` 卡片组数。 */
function cardCountInSvg(tree, ariaLabel) {
  const svgs = findNodes(tree, (node) => node.tag === 'svg' && node.props['aria-label'] === ariaLabel)
  assert.equal(svgs.length, 1, `应恰有一个 aria-label=${ariaLabel} 的 svg`)
  const cards = findNodes(svgs[0], (node) => node.tag === 'g' && typeof node.props.key === 'string' && node.props.key.startsWith('n-'))
  return cards.length
}

/** 造一个带 3 根节点的 S9D RunView（根图 3 卡 / 2 边 + 子计划 lead#1）。 */
function s9dGraphView() {
  const entries = loadFixtureEntries()
  const view = projectFixtureView(entries)
  view.nodes = [
    { id: 'start', type: 'start', status: 'succeeded', attempts: 1 },
    { id: 'lead', type: 'session', status: 'succeeded', attempts: 1 },
    { id: 'end', type: 'end', status: 'succeeded', attempts: 1 },
  ]
  return view
}

// ===================== C1：根图只含根层边；子计划 edges 3 条全 selected =====================

test('[T-U14b2-C1] S9D 真机账本：根图恰 2 条根层边；subplans[0].edges 恰 3 条且 selected 全 true', () => {
  const entries = loadFixtureEntries()
  assert.equal(entries.length, 44, '夹具必须是真机账本原样 44 条（防拷贝截断）')
  const view = projectFixtureView(entries)
  assert.equal(view.engineFace, 'dag')
  // 根图：只有 dsl.edges 的 2 条根层边；子计划的 3 条不得漏进。
  assert.deepEqual(edgeKeys(view.edges), ['start->lead', 'lead->end'], '根图恰 2 条根层边（DSL 序）')
  assert.deepEqual(view.edges.map((edge) => edge.selected), [true, true], '根层边 selected 折叠自 edge/selected')
  // 子计划：1 组，edges 3 条（DSL 声明序）且全部 selected:true。
  assert.equal(view.subplans.length, 1)
  const plan = view.subplans[0]
  assert.equal(plan.path, '/lead')
  assert.equal(plan.planId, 'lead#1')
  assert.deepEqual(edgeKeys(plan.edges), ['start->writer', 'writer->checker', 'checker->end'], '子计划声明边 3 条（DSL 序）')
  assert.deepEqual(plan.edges.map((edge) => edge.selected), [true, true, true], '子层 edge/selected 全 true')
  assert.equal(plan.edgesTruncated, false, '3 条 < 64 → 不截断')
})

// ===================== C2：跨层不串扰（子层事件不得进根图） =====================

test('[T-U14b2-C2] 跨层不串扰：子层 edge/selected{start->end,path:/lead} 不得进根图；子计划 edges 收下它', () => {
  const entries = loadFixtureEntries()
  // 夹具副本里追加一条子层边事件（唯一 key start->end）。
  entries.push({
    seq: 999,
    event: 'edge/selected',
    payload: { from: 'start', to: 'end', selected: true, path: '/lead', planId: 'lead#1', attempt: 1 },
  })
  const view = projectFixtureView(entries)
  assert.equal(
    view.edges.some((edge) => edge.from === 'start' && edge.to === 'end'),
    false,
    '根图不得出现 start->end（该事件属于子计划层）',
  )
  assert.deepEqual(edgeKeys(view.edges), ['start->lead', 'lead->end'], '根图仍恰 2 条根层边')
  // 事件边落到子计划（声明 3 条 + 事件独有 1 条 = 4 条；事件边在声明边之后）。
  const plan = view.subplans[0]
  assert.deepEqual(
    edgeKeys(plan.edges),
    ['start->writer', 'writer->checker', 'checker->end', 'start->end'],
    '子计划 edges = 声明边在前 + 事件独有边在后',
  )
  assert.equal(plan.edges[3].selected, true)
})

// ===================== 投影层附：flow 面逐字不变（无 path 事件仍计入根图） =====================

test('[T-U14b2-C3-flow-guard] flow 面账本（事件无 path 键）根图边投影不受作用域过滤影响', () => {
  const entries = [
    { seq: 1, event: 'run/created', payload: { flowId: 'f', engineFace: 'flow', dsl: { edges: [{ from: 'start', to: 'worker' }, { from: 'worker', to: 'end' }] } } },
    { seq: 2, event: 'run/started', payload: {} },
    { seq: 3, event: 'edge/selected', payload: { from: 'start', to: 'worker', selected: true } },
  ]
  const view = projectRun({
    runId: 'R-flow-guard',
    snapshot: { runId: 'R-flow-guard', status: 'running', nodes: [] },
    integrity: { state: 'anchored' },
    entries,
  })
  assert.equal(view.engineFace, 'flow')
  assert.deepEqual(edgeKeys(view.edges), ['start->worker', 'worker->end'], 'flow 面边投影逐字不变')
  assert.equal(view.edges[0].selected, true, '无 path 的 edge/selected 仍计入')
  assert.equal(Object.hasOwn(view, 'subplans'), false, 'flow 面无 subplans 键')
})

// ===================== C3：客户端图区——真渲 flowGraphView vdom =====================

test('[T-U14b2-C3] flowGraphView 真渲 vdom：子计划子图可见 + 主图仍 3 卡 + 标题数字一致 + 主图无子层内容', () => {
  const exports = loadClientExports()
  assert.equal(typeof exports.__runTree.flowGraphView, 'function', '测试缝须导出 flowGraphView')
  const h = makeFakeH()
  const view = s9dGraphView()
  const tree = exports.__runTree.flowGraphView(view, 1, h, {})
  assert.ok(tree !== null && typeof tree === 'object', '必须真正渲染出 vdom（不是只断言函数存在）')
  const text = textJoined(tree)
  // T-U14c 重写（例外登记 #1）：dag 面子图改为单画布内嵌框——不再有第二个 svg。
  // 主图标题数字 = 主图卡片数 = 3（标题文本沿用根图口径）。
  assert.ok(text.includes('流程图（只读 · 3 节点 / 2 边 · 缩放 100%）'), '主图标题须含 3 节点 / 2 边')
  // 画布恰一个 svg（新静态 aria-label）；直系根卡片 = start/lead/end 3 张。
  const svg = findNodes(tree, (node) => node.tag === 'svg' && node.props['aria-label'] === '子计划画布图')[0]
  assert.ok(svg, 'dag 面新画布应产出单 svg（子计划画布图）')
  const flatChildren = []
  for (const child of svg.children) {
    if (Array.isArray(child)) flatChildren.push(...child)
    else flatChildren.push(child)
  }
  const rootCards = flatChildren.filter(
    (n) => n && n.tag === 'g' && typeof n.props.key === 'string' && n.props.key.startsWith('n-'),
  )
  assert.equal(rootCards.length, 3, '画布根卡片恰 3 张（start/lead/end）')
  // B1：子计划框标题与框内卡片可见（框 = 嵌套 g，框内 4 张卡）。
  assert.ok(text.includes('子计划 lead#1 · succeeded（lead 名下 · 4 节点 / 3 边）'), '子图标题按约定格式可见')
  const frameGroup = findNodes(svg, (n) => n.tag === 'g' && n.props.key === 'frame-/lead|lead')[0]
  assert.ok(frameGroup, '子计划框 frame-/lead|lead 在画布内')
  const frameCards = findNodes(frameGroup, (n) => n.tag === 'g' && typeof n.props.key === 'string' && n.props.key.startsWith('n-'))
  assert.equal(frameCards.length, 4, '子计划框内恰 4 张卡（start/writer/checker/end）')
  const mainText = textJoined({ children: rootCards })
  assert.ok(mainText.includes('lead'), '主图含 lead 卡')
  assert.ok(!mainText.includes('writer'), '主图根卡片不得混入子计划节点（writer 只在子计划框内）')
  // 子图卡片：writer / checker 及其 label（动态串只进文本子节点——此处只验可见性）。
  const subText = textJoined(frameGroup)
  assert.ok(subText.includes('writer') && subText.includes('执行者：逐点展开'), '子图含 writer 卡与 label')
  assert.ok(subText.includes('checker') && subText.includes('复核者：检查草稿'), '子图含 checker 卡与 label')
  // flow 面默认输出逐字不变：无 subplans 的视图不得长出任何子图内容。
  const flowView = {
    runId: 'R-tu14b2-flow',
    engineFace: 'flow',
    status: 'succeeded',
    integrity: { state: 'anchored' },
    nodes: [
      { id: 'start', type: 'start', status: 'succeeded', attempts: 1 },
      { id: 'lead', type: 'session', status: 'succeeded', attempts: 1 },
      { id: 'end', type: 'end', status: 'succeeded', attempts: 1 },
    ],
    edges: [
      { from: 'start', to: 'lead', selected: true },
      { from: 'lead', to: 'end', selected: true },
    ],
  }
  const flowTree = exports.__runTree.flowGraphView(flowView, 1, h, {})
  const flowText = textJoined(flowTree)
  assert.ok(!flowText.includes('子计划'), 'flow 面不得出现子计划子图文本')
  assert.equal(cardCountInSvg(flowTree, '只读流程图'), 3, 'flow 面主图仍 3 卡')
  assert.ok(flowText.includes('流程图（只读 · 3 节点 / 2 边 · 缩放 100%）'), 'flow 面主图标题逐字不变')
})

// ===================== C4：NodeTree 默认展开 + flow 面节点树黄金比对 =====================

test('[T-U14b2-C4] initialPlanExpansion 默认展开 lead#1；writer/checker 行无需点击可见；flow 面输出与阶段 1 逐字一致', (t) => {
  const exports = loadClientExports()
  assert.equal(typeof exports.__runTree.initialPlanExpansion, 'function', '测试缝须导出 initialPlanExpansion')
  const view = s9dGraphView()
  // B2 纯函数：dag run 首次渲染默认展开「挂根节点名下最新 attempt 子计划」。
  assert.deepEqual(exports.__runTree.initialPlanExpansion(view), ['/lead'], '默认展开初值 = [/lead]')
  // 按初值渲染节点树：writer/checker 行无需任何 toggle 调用即可见。
  const h = makeFakeH()
  let toggled = 0
  const plansState = { expanded: exports.__runTree.initialPlanExpansion(view), toggle: () => { toggled += 1 } }
  const tree = exports.__runTree.nodeTreeView(view, [], h, {}, null, () => {}, plansState)
  const text = textJoined(tree)
  assert.ok(text.includes('writer') && text.includes('checker'), '默认展开后子计划节点行可见（无需点击）')
  assert.equal(toggled, 0, '可见性不得依赖 toggle 调用')
  // flow 面黄金比对（沿用 ure-tu14b-node-tree.test.mjs S2-9 方式）：与阶段 1 快照逐字一致。
  if (!fs.existsSync(STAGE1_CLIENT)) {
    t.skip(`阶段 1 快照缺失（${STAGE1_CLIENT}）——重跑快照脚本后可用`)
    return
  }
  const stage1 = loadClientExports(STAGE1_CLIENT)
  const flowView = {
    runId: 'R-tu14b2-flow-golden',
    engineFace: 'flow',
    status: 'succeeded',
    integrity: { state: 'anchored' },
    nodes: [
      { id: 'start', type: 'start', status: 'succeeded', attempts: 1 },
      { id: 'worker', type: 'session', status: 'succeeded', attempts: 1, label: '干活' },
      { id: 'gate', type: 'human_gate', status: 'running', attempts: 1 },
      { id: 'end', type: 'end', status: 'pending', attempts: 0 },
    ],
    edges: [
      { from: 'start', to: 'worker', selected: true },
      { from: 'worker', to: 'gate', selected: true },
      { from: 'gate', to: 'end', selected: false },
    ],
    gates: [{ gateId: 'g1', nodeId: 'gate', status: 'pending' }],
  }
  const currentOut = serializeTree(exports.__runTree.nodeTreeView(flowView, [], h, {}, null, () => {}))
  const stage1Out = serializeTree(stage1.__runTree.nodeTreeView(flowView, [], h, {}, null, () => {}))
  assert.equal(currentOut, stage1Out, 'flow 面节点树输出与阶段 1 快照逐字一致（B2 只许影响 dag 面）')
})

// ===================== C5：子图深度帽——4 层路径出「…更深子计划未展开」 =====================

test('[T-U14b2-C5] flowGraphView 嵌套 4 层：渲染 3 层 + 「…更深子计划未展开」占位（第 4 层不出图）', () => {
  const exports = loadClientExports()
  const h = makeFakeH()
  const planNode = (id) => ({ id, type: 'session', status: 'succeeded', attempts: 1 })
  const view = {
    runId: 'R-tu14b2-deep',
    engineFace: 'dag',
    status: 'succeeded',
    integrity: { state: 'anchored' },
    nodes: [planNode('n1')],
    edges: [],
    subplans: [
      { path: '/n1', parentPath: '/', parentNodeId: 'n1', planId: 'n1#1', status: 'succeeded', attempt: 1, nodes: [planNode('n2')], edges: [] },
      { path: '/n1/n2', parentPath: '/n1', parentNodeId: 'n2', planId: 'n2#1', status: 'succeeded', attempt: 1, nodes: [planNode('n3')], edges: [] },
      { path: '/n1/n2/n3', parentPath: '/n1/n2', parentNodeId: 'n3', planId: 'n3#1', status: 'succeeded', attempt: 1, nodes: [planNode('n4')], edges: [] },
      { path: '/n1/n2/n3/n4', parentPath: '/n1/n2/n3', parentNodeId: 'n4', planId: 'n4#1', status: 'succeeded', attempt: 1, nodes: [planNode('n5')], edges: [] },
    ],
  }
  const tree = exports.__runTree.flowGraphView(view, 1, h, {})
  const text = textJoined(tree)
  assert.ok(text.includes('子计划 n1#1'), '第 1 层子图渲染')
  assert.ok(text.includes('子计划 n2#1'), '第 2 层子图渲染')
  assert.ok(text.includes('子计划 n3#1'), '第 3 层子图渲染（帽内）')
  assert.ok(text.includes('…更深子计划未展开'), '第 4 层出深度帽占位行')
  assert.ok(!text.includes('子计划 n4#1'), '第 4 层子图不得渲染')
  // 复核 F-1 / F-2（T-U14c 重写，例外登记 #2）：新画布单 svg，aria-label 为静态串（动态 planId 不进属性）；
  // 嵌套子计划框 key 由 path+parentNodeId 构成（同一兄弟数组内 key 不得重复）。
  const frameKeys = findNodes(tree, (n) => n.tag === 'g' && typeof n.props.key === 'string' && n.props.key.startsWith('frame-/')).map((n) => n.props.key)
  assert.equal(frameKeys.length, 3, '3 层子计划框（第 4 层被帽）')
  assert.deepEqual(
    frameKeys,
    ['frame-/n1|n1', 'frame-/n1/n2|n2', 'frame-/n1/n2/n3|n3'],
    '三层框的 key 按 path+parentNodeId 逐层嵌套',
  )
  const deepgraphNodes = findNodes(tree, (n) => typeof n.props.key === 'string' && n.props.key.startsWith('deepgraph-'))
  assert.equal(deepgraphNodes.length, 1, '恰一个深度帽占位帧')
  assert.equal(
    findNodes(tree, (node) => node.tag === 'svg' && typeof node.props['aria-label'] === 'string' && node.props['aria-label'].includes('n1#1')).length,
    0,
    '任何 svg 的 aria-label 都不得拼入动态 planId',
  )
  assert.equal(
    findNodes(tree, (node) => node.tag === 'svg' && node.props['aria-label'] === '子计划画布图').length,
    1,
    '全树恰一个画布 svg',
  )
  assert.deepEqual(siblingKeyDupes(tree), [], '同一兄弟数组内 key 无重复')
})

// ===================== C6：节点树成环守卫（自指子计划不得栈溢出） =====================

const sessionNode = (id) => ({ id, type: 'session', status: 'succeeded', attempts: 1 })

/** 同一兄弟数组内的重复 key（复核 F-2）：返回重复的 key 列表（空 = 无重复）。 */
function siblingKeyDupes(node, out = []) {
  if (node === null || node === undefined || typeof node !== 'object') return out
  if (Array.isArray(node)) {
    const seen = new Set()
    for (const child of node) {
      const key = child !== null && typeof child === 'object' && !Array.isArray(child) ? child.props?.key : undefined
      if (typeof key === 'string') {
        if (seen.has(key)) out.push(key)
        seen.add(key)
      }
      siblingKeyDupes(child, out)
    }
    return out
  }
  for (const child of node.children) siblingKeyDupes(child, out)
  return out
}

test('[T-U14b2-C6] 节点树：自指子计划（plan/opened.parentPath 指回自己）不抛、输出有界、出「…子计划引用成环，已停止展开」', () => {
  const exports = loadClientExports()
  const h = makeFakeH()
  const view = {
    runId: 'R-tu14b2-cycle-tree',
    engineFace: 'dag',
    status: 'succeeded',
    integrity: { state: 'anchored' },
    nodes: [sessionNode('lead')],
    edges: [],
    subplans: [
      { path: '/lead', parentPath: '/', parentNodeId: 'lead', planId: 'lead#1', status: 'succeeded', attempt: 1, nodes: [sessionNode('writer')], edges: [] },
      // 畸形：path 仍是 /lead（段数不变 → 深度帽触发不到），父节点落在自己的 nodes 里。
      { path: '/lead', parentPath: '/lead', parentNodeId: 'writer', planId: 'lead#9', status: 'succeeded', attempt: 9, nodes: [sessionNode('writer')], edges: [] },
    ],
  }
  const tree = exports.__runTree.nodeTreeView(view, [], h, {}, null, () => {}, { expanded: ['/lead'], toggle: () => {} })
  const text = textJoined(tree)
  assert.ok(text.includes('…子计划引用成环，已停止展开'), '成环处出停止展开标记')
  assert.equal(text.split('子计划 lead#1 · ').length - 1, 1, 'lead#1 组只渲染一次')
  assert.equal(text.split('子计划 lead#9').length - 1, 0, '回到栈上的计划不再展开')
  assert.ok(serializeTree(tree).length < 20000, '输出有界')
  assert.deepEqual(siblingKeyDupes(tree), [], '同一兄弟数组内 key 无重复')
  // 正常账本（S9D）不受守卫影响：默认展开后 writer / checker 行照常可见、无成环标记。
  const normal = exports.__runTree.nodeTreeView(s9dGraphView(), [], h, {}, null, () => {}, {
    expanded: exports.__runTree.initialPlanExpansion(s9dGraphView()),
    toggle: () => {},
  })
  const normalText = textJoined(normal)
  assert.ok(normalText.includes('writer') && normalText.includes('checker'), '正常账本：子计划节点行可见')
  assert.ok(!normalText.includes('子计划引用成环'), '正常账本：无成环标记')
})

// ===================== C7：流程图成环守卫（两个子计划互指不得栈溢出） =====================

test('[T-U14b2-C7] flowGraphView：互指子计划（/a → /b → /a）不抛、输出有界、出「…子计划引用成环，已停止展开」', () => {
  const exports = loadClientExports()
  const h = makeFakeH()
  const plan = (path, parentPath, parentNodeId, planId, childId) => ({
    path, parentPath, parentNodeId, planId, status: 'succeeded', attempt: 1, nodes: [sessionNode(childId)], edges: [],
  })
  const view = {
    runId: 'R-tu14b2-cycle-graph',
    engineFace: 'dag',
    status: 'succeeded',
    integrity: { state: 'anchored' },
    nodes: [sessionNode('n1')],
    edges: [],
    subplans: [
      plan('/a', '/', 'n1', 'a#1', 'x'),
      plan('/b', '/a', 'x', 'b#1', 'y'),
      // 畸形：/a 又挂在 /b 的子节点名下 → a → b → a。
      plan('/a', '/b', 'y', 'a#2', 'x'),
    ],
  }
  const tree = exports.__runTree.flowGraphView(view, 1, h, {})
  const text = textJoined(tree)
  assert.ok(text.includes('…子计划引用成环，已停止展开'), '成环处出停止展开标记')
  assert.equal(text.split('子计划 a#1 · ').length - 1, 1, 'a#1 子图只画一次')
  assert.equal(text.split('子计划 b#1 · ').length - 1, 1, 'b#1 子图画一次')
  assert.equal(text.split('子计划 a#2').length - 1, 0, '回到栈上的计划不再出图')
  // T-U14c 重写（例外登记 #3）：新画布单 svg 内两框 + 一个成环停止帧。
  assert.equal(
    findNodes(tree, (n) => n.tag === 'g' && typeof n.props.key === 'string' && n.props.key.startsWith('frame-/')).length,
    2,
    '恰 2 个子计划框',
  )
  assert.equal(
    findNodes(tree, (n) => typeof n.props.key === 'string' && n.props.key.startsWith('cyclegraph-')).length,
    1,
    '恰一个成环停止帧',
  )
  assert.ok(serializeTree(tree).length < 40000, '输出有界')
  assert.deepEqual(siblingKeyDupes(tree), [], '同一兄弟数组内 key 无重复')
})

// ===================== C8：子计划声明边 64 上限截断（复核 F-3） =====================

test('[T-U14b2-C8] 子计划声明边 > 64：只留 64 条（DSL 序）且 edgesTruncated:true', () => {
  const subNodes = []
  for (let index = 0; index < 14; index += 1) subNodes.push({ id: 'n' + index, type: 'session' })
  const subEdges = []
  for (let from = 0; from < 14 && subEdges.length < 70; from += 1) {
    for (let to = from + 1; to < 14 && subEdges.length < 70; to += 1) subEdges.push({ from: 'n' + from, to: 'n' + to })
  }
  assert.equal(subEdges.length, 70, '夹具自检：声明边 70 条')
  const entries = [
    {
      seq: 1,
      event: 'run/created',
      payload: {
        flowId: 'recur-limit',
        engineFace: 'dag',
        dsl: {
          nodes: [{ id: 'lead', type: 'session', config: { subplan: { mode: 'declared', nodes: subNodes, edges: subEdges } } }],
          edges: [],
        },
      },
    },
    {
      seq: 2,
      event: 'plan/opened',
      payload: { path: '/lead', parentPath: '/', parentNodeId: 'lead', planId: 'lead#1', attempt: 1, planNodes: subNodes },
    },
  ]
  const view = projectRun({
    runId: 'R-tu14b2-edge-limit',
    snapshot: { runId: 'R-tu14b2-edge-limit', status: 'running', nodes: [] },
    integrity: { state: 'anchored' },
    entries,
  })
  const plan = view.subplans[0]
  assert.equal(plan.edges.length, 64, '截断到上限 64')
  assert.equal(plan.edgesTruncated, true, 'edgesTruncated:true')
  assert.deepEqual(edgeKeys(plan.edges).slice(0, 2), ['n0->n1', 'n0->n2'], '保留的是 DSL 序最前的边')
})

// ===================== C9：同路径挂在不同父节点下（畸形账本）兄弟 key 不冲突 =====================

test('[T-U14b2-C9] 同 path 不同父节点的两份子计划：节点树与流程图都渲染、同一兄弟数组内 key 无重复', () => {
  const exports = loadClientExports()
  const h = makeFakeH()
  const plan = (parentNodeId, planId, childId) => ({
    path: '/x', parentPath: '/', parentNodeId, planId, status: 'succeeded', attempt: 1, nodes: [sessionNode(childId)], edges: [],
  })
  const view = {
    runId: 'R-tu14b2-same-path',
    engineFace: 'dag',
    status: 'succeeded',
    integrity: { state: 'anchored' },
    nodes: [sessionNode('n1'), sessionNode('n2')],
    edges: [],
    // 畸形：两份子计划自报同一个 path、同一批子节点 id，但分别挂在 n1 / n2 名下（复核-2 P3：
    // 子节点行 key 只由 <path>/<nodeId> 构成时会撞）。
    subplans: [plan('n1', 'a#1', 'c'), plan('n2', 'a#2', 'c')],
  }
  const tree = exports.__runTree.nodeTreeView(view, [], h, {}, null, () => {}, { expanded: ['/x'], toggle: () => {} })
  const treeText = textJoined(tree)
  assert.ok(treeText.includes('子计划 a#1 · '), '节点树渲染 a#1')
  assert.ok(treeText.includes('子计划 a#2 · '), '节点树渲染 a#2')
  assert.equal(
    findNodes(tree, (node) => node.tag === 'span' && Array.isArray(node.children) && node.children.length === 1 && node.children[0] === 'c').length,
    2,
    '两份子计划的子节点行 c 都渲染',
  )
  assert.deepEqual(siblingKeyDupes(tree), [], '节点树：同一兄弟数组内 key 无重复')

  const graph = exports.__runTree.flowGraphView(view, 1, h, {})
  const graphText = textJoined(graph)
  assert.ok(graphText.includes('子计划 a#1 · '), '流程图渲染 a#1')
  assert.ok(graphText.includes('子计划 a#2 · '), '流程图渲染 a#2')
  // T-U14c 重写（例外登记 #4）：新画布单 svg 内两框——key 按 path+parentNodeId 区分不冲突。
  assert.equal(
    findNodes(graph, (n) => n.tag === 'g' && typeof n.props.key === 'string' && n.props.key.startsWith('frame-/')).length,
    2,
    '恰 2 个子计划框',
  )
  assert.deepEqual(siblingKeyDupes(graph), [], '流程图：同一兄弟数组内 key 无重复')
})
