// URE T-U14c：面板子图可视化 —— 离线用例（阶段 1：布局与导航纯函数 + flow 面黄金回放）。
// 阶段 1 覆盖：L1 单层框形状 / L2 三层嵌套 / L3 深度帽与成环守卫 / L4 同层排开 / L5 同列挤开 /
// L6 flow 面零变化（黄金逐字比对）/ L9 导航纯函数（drillTargetOf / focusPlanOf / breadcrumbItems）。
// 阶段 2（渲染与交互：L7 动态串红线 / L8 点击下钻 / L9 焦点视图渲染 / L10 事件口径）见本文件后半。
// 模型：仿真 h（同 ure-tu14b-node-tree.test.mjs 的假 h 写法）；黄金 = test/fixtures/tu14c/flow-face-graph.golden.txt。
import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

import { projectRun } from '../lib/panel-view.js'

const TEST_DIR = path.dirname(fileURLToPath(import.meta.url))
const GOLDEN_PATH = path.join(TEST_DIR, 'fixtures', 'tu14c', 'flow-face-graph.golden.txt')
const FLOW_VIEW_PATH = path.join(TEST_DIR, 'fixtures', 'tu14c', 'flow-face-view.json')

const GRAPH_BOX_W = 168
const GRAPH_BOX_H = 56
const GRAPH_PAD = 12
const FRAME_TITLE_H = 22
const FRAME_GAP = 28
const FRAME_NOTE_W = 190
const FRAME_NOTE_H = 20

const CLIENT_PATH = path.join(TEST_DIR, '..', 'client.js')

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

function findNodes(tree, pred) {
  const out = []
  walkTree(tree, (node) => {
    if (pred(node)) out.push(node)
  })
  return out
}

const exports0 = loadClientExports()
const runTree = exports0.__runTree
assert.ok(runTree, '__runTree 测试缝应存在')
assert.equal(typeof runTree.subplanFrames, 'function')
assert.equal(typeof runTree.drillTargetOf, 'function')
assert.equal(typeof runTree.focusPlanOf, 'function')
assert.equal(typeof runTree.breadcrumbItems, 'function')

// ===================== 夹具构造 =====================

/** 子计划条目（projectSubplans 口径的字段子集）。 */
function subplan(planId, parentPath, parentNodeId, nodeIds, attempt = 1, extra = {}) {
  const nodes = nodeIds.map((id) => ({ id, label: '节点 ' + id }))
  const edges = []
  for (let i = 0; i + 1 < nodeIds.length; i += 1) edges.push({ from: nodeIds[i], to: nodeIds[i + 1] })
  return Object.assign(
    {
      planId,
      parentPath,
      parentNodeId,
      path: parentPath === '/' ? '/' + parentNodeId : parentPath + '/' + parentNodeId,
      status: 'succeeded',
      attempt,
      nodes,
      edges,
    },
    extra,
  )
}

/** 根图 view：nodes 直给（id/label），edges 线性。 */
function runViewWith(nodes, edges, subplans, extra = {}) {
  return Object.assign(
    {
      runId: 'R-TEST-TU14C',
      engineFace: 'dag',
      status: 'succeeded',
      nodes: nodes.map((id) => ({ id, label: '节点 ' + id })),
      edges: edges.map(([from, to]) => ({ from, to })),
      subplans,
    },
    extra,
  )
}

// L1（S9D 形状）：根 3 节点 start→lead→end，lead 名下 1 个子计划（3 节点）。
function s9dView() {
  return runViewWith(
    ['start', 'lead', 'end'],
    [
      ['start', 'lead'],
      ['lead', 'end'],
    ],
    [subplan('lead#1', '/', 'lead', ['a', 'b', 'c'])],
  )
}

// ===================== L1：单层框形状与从属箭头 =====================

test('L1 单子计划：恰一框一箭头，箭头起于父卡片底边中点、止于框顶边中点', () => {
  const geometry = runTree.subplanFrames(s9dView())
  assert.equal(geometry.frames.length, 1)
  const frame = geometry.frames[0]
  assert.equal(frame.planId, 'lead#1')
  assert.equal(frame.capped, false)
  assert.equal(frame.cycled, false)
  assert.equal(frame.children.length, 0)
  // 框尺寸 = 标题条 + 内边距 + 子图高 + 内边距（无嵌套带）；子图 3 节点线性 = 3 列 1 行。
  assert.equal(frame.graphH, GRAPH_PAD * 2 + GRAPH_BOX_H)
  assert.equal(frame.h, FRAME_TITLE_H + GRAPH_PAD + frame.graphH + GRAPH_PAD)
  // 框内子图宽 = 3 列盒 + 2 间隙 + 2 内边距。
  assert.equal(frame.graphW, GRAPH_PAD * 2 + 3 * GRAPH_BOX_W + 2 * 76)
  // 顶层框 y = 主图高 + FRAME_GAP；主图 1 行。
  const rootGraphH = GRAPH_PAD * 2 + GRAPH_BOX_H
  assert.equal(frame.y, rootGraphH + FRAME_GAP)
  // 箭头恰一条：root 域 lead 卡片 → 框。
  assert.equal(geometry.arrows.length, 1)
  const arrow = geometry.arrows[0]
  const leadPos = geometry.root.positions.lead
  assert.equal(arrow.fromPath, '/')
  assert.equal(arrow.fromNodeId, 'lead')
  assert.equal(arrow.toPath, '/lead')
  assert.equal(arrow.x1, leadPos.x + GRAPH_BOX_W / 2)
  assert.equal(arrow.y1, leadPos.y + GRAPH_BOX_H)
  assert.equal(arrow.x2, frame.x + frame.w / 2)
  assert.equal(arrow.y2, frame.y)
  // parents 只含 lead。
  assert.deepEqual(Object.keys(geometry.parents).sort(), ['lead'])
  // 画布尺寸：高 = 主图高 + 框带（FRAME_GAP + bandH）；宽 = max(主图宽, 框右边界)。
  assert.equal(geometry.height, rootGraphH + FRAME_GAP + frame.h)
  assert.ok(geometry.width >= frame.x + frame.w)
  // 渲染层：从属箭头 path 的 d 以「M x1 y1 C」开头（起点=父卡片底边中点）且用品牌色箭头 marker。
  const inter = { setZoom: () => {}, wrapRef: () => {}, dragRef: () => {} }
  const canvasTree = runTree.subplanCanvasView(s9dView(), 1, makeFakeH(), {}, inter)
  const arrowPaths = findNodes(canvasTree, (n) => n.tag === 'path' && typeof n.props.key === 'string' && n.props.key.startsWith('sa-'))
  assert.equal(arrowPaths.length, 1, '渲染恰一条从属箭头')
  const sa = arrowPaths[0]
  assert.equal(sa.props.key, 'sa-/|lead->/lead', '箭头 key = 起点 path|父节点 -> 目标 path')
  assert.ok(sa.props.d.startsWith('M' + arrow.x1 + ' ' + arrow.y1 + ' C'), 'd 起点必须是父卡片底边中点')
  assert.ok(sa.props.d.endsWith(arrow.x2 + ' ' + arrow.y2), 'd 终点必须是框顶边中点')
  assert.equal(sa.props.markerEnd, 'url(#flow-panel-arrow-on)', '从属箭头用品牌色实心箭头')
})

test('L1 最新 attempt 才画：同 (parentPath, parentNodeId) 两次 attempt 只保留 attempt=2', () => {
  const view = runViewWith(
    ['start', 'lead', 'end'],
    [
      ['start', 'lead'],
      ['lead', 'end'],
    ],
    [subplan('lead#1', '/', 'lead', ['a', 'b'], 1), subplan('lead#2', '/', 'lead', ['a', 'b', 'c'], 2)],
  )
  const geometry = runTree.subplanFrames(view)
  assert.equal(geometry.frames.length, 1)
  assert.equal(geometry.frames[0].planId, 'lead#2')
  assert.equal(geometry.frames[0].plan.nodes.length, 3)
})

// ===================== L2：三层嵌套 =====================

test('L2 三层嵌套：第 2 层框在第 1 层框内不越界，两层各一条箭头，第 3 层可见', () => {
  // 根 start→lead→end；/lead（节点 n1→mid→n3）名下 mid 挂 /lead/mid（节点 m1→m2→m3）。
  const view = runViewWith(
    ['start', 'lead', 'end'],
    [
      ['start', 'lead'],
      ['lead', 'end'],
    ],
    [
      subplan('lead#1', '/', 'lead', ['n1', 'mid', 'n3']),
      subplan('mid#1', '/lead', 'mid', ['m1', 'm2', 'm3']),
    ],
  )
  const geometry = runTree.subplanFrames(view)
  assert.equal(geometry.frames.length, 1)
  const outer = geometry.frames[0]
  assert.equal(outer.children.length, 1)
  const inner = outer.children[0]
  assert.equal(inner.path, '/lead/mid')
  assert.equal(inner.planId, 'mid#1')
  // 嵌套框在第 1 层框内（绝对坐标不越界）。
  assert.ok(inner.x >= outer.x + GRAPH_PAD, '内框 x 应在框内左边距之后')
  assert.ok(inner.x + inner.w <= outer.x + outer.w + 0.001, '内框右边界不得越出外框')
  assert.ok(inner.y >= outer.y + FRAME_TITLE_H + GRAPH_PAD + outer.graphH, '内框应在子图下方')
  assert.ok(inner.y + inner.h <= outer.y + outer.h + 0.001, '内框底不得越出外框底')
  // 箭头两条：根→外框、外框内 mid 卡片→内框。
  assert.equal(geometry.arrows.length, 2)
  const rootArrow = geometry.arrows.find((a) => a.fromPath === '/')
  const innerArrow = geometry.arrows.find((a) => a.fromPath === '/lead')
  assert.ok(rootArrow, '应有根域箭头')
  assert.ok(innerArrow, '应有 /lead 域箭头')
  assert.equal(innerArrow.fromNodeId, 'mid')
  // 第 3 层可见（深度 2 未被帽）。
  assert.equal(inner.capped, false)
  assert.equal(inner.cycled, false)
})

// ===================== L3：深度帽与成环守卫 =====================

test('L3 深度帽：4 段 path 的子计划只出占位帧（FRAME_NOTE 尺寸，无标题条无子图）', () => {
  // /lead/mid/deep/last = 4 段 > 3。
  const view = runViewWith(
    ['start', 'lead', 'end'],
    [
      ['start', 'lead'],
      ['lead', 'end'],
    ],
    [
      subplan('lead#1', '/', 'lead', ['n1', 'mid', 'n3']),
      subplan('mid#1', '/lead', 'mid', ['m1', 'm2']),
      subplan('deep#1', '/lead/mid', 'm2', ['d1', 'd2']),
      subplan('last#1', '/lead/mid/m2', 'd1', ['x1', 'x2']),
    ],
  )
  const geometry = runTree.subplanFrames(view)
  const outer = geometry.frames[0]
  const midFrame = outer.children.find((f) => f.path === '/lead/mid')
  const deepFrame = midFrame.children.find((f) => f.path === '/lead/mid/m2')
  const lastFrame = deepFrame.children.find((f) => f.path === '/lead/mid/m2/d1')
  assert.ok(deepFrame, '/lead/mid/m2 框应存在（深度 3，未被帽）')
  assert.ok(lastFrame, '第 4 层帧应存在')
  assert.equal(lastFrame.capped, true, '第 4 层（段数 4 > 3）应被帽')
  assert.equal(lastFrame.w, FRAME_NOTE_W)
  assert.equal(lastFrame.h, FRAME_NOTE_H)
  assert.equal(lastFrame.children.length, 0)
  assert.equal(lastFrame.positions, null)
  assert.ok(geometry.height > 0, '几何仍能完整返回')
})

test('L3 成环守卫：子计划 path 指回递归栈上的路径 → 只出停止帧，函数能返回', () => {
  // '/a'（名下节点 n2 挂 '/b'）；'/b'（名下节点 nx）又指回 path '/a' → 构造环。
  const view = runViewWith(['s', 'n1', 'e'], [['s', 'n1'], ['n1', 'e']], [
    subplan('a#1', '/', 'n1', ['na', 'n2']),
    subplan('b#1', '/a', 'n2', ['nb', 'nx']),
    subplan('loop#1', '/b', 'nx', ['la', 'lb']),
  ])
  // 显式改写 path：a#1 → '/a'、b#1 → '/b'、loop#1 指回 '/a'（path 与 (parentPath, parentNodeId) 解耦的畸形夹具）。
  view.subplans[0].path = '/a'
  view.subplans[1].path = '/b'
  view.subplans[2].path = '/a'
  const geometry = runTree.subplanFrames(view)
  const frameA = geometry.frames[0]
  assert.equal(frameA.path, '/a')
  const frameB = frameA.children.find((f) => f.path === '/b')
  assert.ok(frameB, '/b 框应存在')
  const loopFrame = frameB.children[0]
  assert.equal(loopFrame.path, '/a')
  assert.equal(loopFrame.cycled, true, '指回栈上路径的子计划应停止展开')
  assert.equal(loopFrame.capped, false)
  assert.equal(loopFrame.w, FRAME_NOTE_W)
  assert.equal(loopFrame.h, FRAME_NOTE_H)
})

// ===================== L4：同层排开不重叠 =====================

test('L4 两父各一子计划：按父中心 x 左→右排开，frame[i].x ≥ 前框右边 + FRAME_GAP', () => {
  // start 分叉到 p1 / p2（同列两行，中心 x 相同——同时验证 L5 的挤开），各挂一个子计划。
  const view = runViewWith(
    ['s', 'p1', 'p2', 'e'],
    [
      ['s', 'p1'],
      ['s', 'p2'],
      ['p1', 'e'],
      ['p2', 'e'],
    ],
    [subplan('a#1', '/', 'p1', ['a1', 'a2']), subplan('b#1', '/', 'p2', ['b1', 'b2'])],
  )
  const geometry = runTree.subplanFrames(view)
  assert.equal(geometry.frames.length, 2)
  const [first, second] = geometry.frames
  // 排序按父中心 x（同列同行间距相同——p1 在上行、p2 在下行，中心 x 相同 → 谁前谁后由挤开规则决定）。
  const firstCenter = geometry.root.positions[first.parentNodeId].x + GRAPH_BOX_W / 2
  const secondCenter = geometry.root.positions[second.parentNodeId].x + GRAPH_BOX_W / 2
  assert.equal(firstCenter, secondCenter, 'p1/p2 同列 → 中心 x 相同（夹具前提）')
  // 不重叠：第二框在第一框右边至少 FRAME_GAP。
  assert.ok(
    second.x >= first.x + first.w + FRAME_GAP - 0.001,
    `第二框 ${second.x} 应 ≥ 第一框右边 + FRAME_GAP = ${first.x + first.w + FRAME_GAP}`,
  )
  // 箭头各自起于父卡片底边中点（y 按行错开）。
  assert.equal(geometry.arrows.length, 2)
  for (const arrow of geometry.arrows) {
    const pos = geometry.root.positions[arrow.fromNodeId]
    assert.equal(arrow.x1, pos.x + GRAPH_BOX_W / 2)
    assert.equal(arrow.y1, pos.y + GRAPH_BOX_H)
    const target = geometry.frames.find((f) => f.path === arrow.toPath)
    assert.equal(arrow.x2, target.x + target.w / 2)
    assert.equal(arrow.y2, target.y)
  }
})

// ===================== L5：同列挤开 =====================
// （同列两父的挤开已并入 L4 夹具：p1/p2 中心 x 相同，第二框被挤右，箭头起点仍是各自父卡片底边中点。）

// ===================== L9：导航纯函数 =====================

test('L9 drillTargetOf：名下有子计划 → 最新 attempt 的 path；没有 → null', () => {
  const view = runViewWith(
    ['start', 'lead', 'end'],
    [
      ['start', 'lead'],
      ['lead', 'end'],
    ],
    [subplan('lead#1', '/', 'lead', ['a', 'b'], 1), subplan('lead#2', '/', 'lead', ['c'], 2)],
  )
  assert.equal(runTree.drillTargetOf(view, 'lead', ''), '/lead')
  assert.equal(runTree.drillTargetOf(view, 'lead', '/'), '/lead')
  assert.equal(runTree.drillTargetOf(view, 'start', ''), null)
  assert.equal(runTree.drillTargetOf(view, 'nope', ''), null)
  // 域切换：/lead 域名下的 mid。
  view.subplans.push(subplan('mid#1', '/lead', 'mid', ['m1']))
  assert.equal(runTree.drillTargetOf(view, 'mid', '/lead'), '/lead/mid')
  assert.equal(runTree.drillTargetOf(view, 'mid', '/nope'), null)
  // 空入参防御。
  assert.equal(runTree.drillTargetOf(null, 'lead', ''), null)
  assert.equal(runTree.drillTargetOf({}, 'lead', ''), null)
})

test('L9 focusPlanOf：焦点计划本体（同 path 最新 attempt）；根域 / 不存在 → null', () => {
  const view = runViewWith(['start', 'lead', 'end'], [['start', 'lead'], ['lead', 'end']], [
    subplan('lead#1', '/', 'lead', ['a'], 1),
    subplan('lead#2', '/', 'lead', ['b'], 2),
  ])
  assert.equal(runTree.focusPlanOf(view, ''), null)
  assert.equal(runTree.focusPlanOf(view, '/'), null)
  assert.equal(runTree.focusPlanOf(view, '/nope'), null)
  const plan = runTree.focusPlanOf(view, '/lead')
  assert.ok(plan, '/lead 应有焦点计划')
  assert.equal(plan.planId, 'lead#2')
  assert.equal(runTree.focusPlanOf(null, '/lead'), null)
})

test('L9 breadcrumbItems：根图 + 逐段 path；label = 段名', () => {
  const view = s9dView()
  view.subplans.push(subplan('mid#1', '/lead', 'mid', ['m1']))
  assert.deepEqual(runTree.breadcrumbItems(view, ''), [{ path: '', label: '根图' }])
  assert.deepEqual(runTree.breadcrumbItems(view, '/'), [{ path: '', label: '根图' }])
  assert.deepEqual(runTree.breadcrumbItems(view, '/lead'), [
    { path: '', label: '根图' },
    { path: '/lead', label: 'lead' },
  ])
  assert.deepEqual(runTree.breadcrumbItems(view, '/lead/mid'), [
    { path: '', label: '根图' },
    { path: '/lead', label: 'lead' },
    { path: '/lead/mid', label: 'mid' },
  ])
})

// ===================== L6：flow 面零变化（黄金逐字比对） =====================

test('L6 flow 面流程图逐字节不变（黄金回放：flowGraphView 与 nodeTreeView 双段）', () => {
  const golden = fs.readFileSync(GOLDEN_PATH, 'utf8')
  const spec = JSON.parse(fs.readFileSync(FLOW_VIEW_PATH, 'utf8'))
  const h = makeFakeH()
  const flowGraph = serializeTree(runTree.flowGraphView(spec.view, spec.zoom, h, {}))
  const nodeTree = serializeTree(runTree.nodeTreeView(spec.view, spec.expandedIds, h, {}, null, () => {}, {}))
  const graphSection = golden.split('=== nodeTreeView ===\n')[0].replace('=== flowGraphView ===\n', '').replace(/\n$/, '')
  const treeSection = golden.split('=== nodeTreeView ===\n')[1].replace(/\n$/, '')
  assert.equal(flowGraph, graphSection, 'flowGraphView(flow 面) 输出应与黄金逐字节一致')
  assert.equal(nodeTree, treeSection, 'nodeTreeView 输出应与黄金逐字节一致')
})

// ===================== 以下为阶段 2（渲染与交互）用例（subplanCanvasView 接线后生效） =====================

function s9dViewFull() {
  return Object.assign(s9dView(), {
    runId: 'URE-P0-DAG-20261213-S9D',
    engineFace: 'dag',
  })
}

/** dag 面 view（graphView 分流测试）。 */
function dagView() {
  return Object.assign(s9dView(), { engineFace: 'dag' })
}

/** 含子计划 id 'writer'/'checker' 的多子计划 dag view（L7 动态串红线 / L8 下钻）。 */
function subgraphHeavyView() {
  return runViewWith(
    ['start', 'writer', 'checker', 'end'],
    [
      ['start', 'writer'],
      ['writer', 'checker'],
      ['checker', 'end'],
    ],
    [
      subplan('writer#1', '/', 'writer', ['w1', 'w2', 'w3']),
      subplan('checker#1', '/', 'checker', ['c1', 'c2']),
      subplan('inner#1', '/writer', 'w2', ['i1', 'i2']),
    ],
  )
}

// ===================== 阶段 2 测试缝硬断言（异族复核建议采纳） =====================
// 实现回退、导出缺失时整文件必须红——不得静默跳过（原 skip 门改为硬断言）。
assert.equal(
  typeof runTree.subplanCanvasView,
  'function',
  'subplanCanvasView 必须导出（阶段 2 测试缝；缺失 = 实现回退 = 红）',
)

// graphElements 必须支持 subplanParents/onDrill 下钻卡片（双入参在场才生效；缺任一 → 输出不变）。
;(() => {
  const h = makeFakeH()
  const nodes = [{ id: 'a' }, { id: 'b' }]
  const edges = [{ from: 'a', to: 'b' }]
  const base = serializeTree(runTree.graphElements(nodes, edges, { zoom: 1 }, h).children)
  const drilled = serializeTree(
    runTree.graphElements(nodes, edges, { zoom: 1, subplanParents: { a: true }, onDrill: () => {} }, h).children,
  )
  assert.equal(
    base !== drilled,
    true,
    'graphElements 必须支持 subplanParents/onDrill 下钻卡片（缺失 = 实现回退 = 红）',
  )
})()

// ===================== L7：动态串只进文本子节点（安全红线） =====================

test('L7 动态串只进文本子节点：dag 面新画布输出树中无任何属性值含节点 id / planId', () => {
  const h = makeFakeH()
  const tree = runTree.subplanCanvasView(subgraphHeavyView(), 1, h, {}, { setZoom: () => {}, wrapRef: () => {}, dragRef: () => {}, focusPath: '', onFocus: () => {}, onDrill: () => {} })
  assert.ok(tree, 'dag 面带子计划的 view 应产出新画布')
  const forbidden = ['writer', 'checker', 'w1', 'c1', 'inner', 'writer#1', 'inner#1', 'start', 'end']
  walkTree(tree, (node) => {
    for (const [key, value] of Object.entries(node.props)) {
      if (key === 'key') continue
      const text = typeof value === 'object' ? JSON.stringify(value) : String(value)
      for (const needle of forbidden) {
        assert.ok(!text.includes(needle), `属性 ${key} 值含动态串 ${needle}：${text}`)
      }
    }
  })
  // 文本子节点里应能看到节点 id（卡名副标题等）。
  const joined = textJoined(tree)
  assert.ok(joined.includes('writer'), '文本子节点应含节点 id（副标题）')
})

// ===================== L8：点击下钻 =====================

test('L8 名下有子计划的卡片：外层 g 带 role=button + onClick + onKeyDown；其余卡片无事件属性', () => {
  const h = makeFakeH()
  const tree = runTree.subplanCanvasView(subgraphHeavyView(), 1, h, {}, { setZoom: () => {}, wrapRef: () => {}, dragRef: () => {}, focusPath: '', onFocus: () => {}, onDrill: () => {} })
  const cards = findNodes(tree, (node) => node.tag === 'g' && typeof node.props.key === 'string' && node.props.key.startsWith('n-'))
  const writerCard = cards.find((c) => c.props.key === 'n-writer')
  const checkerCard = cards.find((c) => c.props.key === 'n-checker')
  const startCard = cards.find((c) => c.props.key === 'n-start')
  assert.ok(writerCard && checkerCard && startCard, '根图三张卡片都在')
  assert.equal(writerCard.props.role, 'button')
  assert.equal(typeof writerCard.props.onClick, 'function')
  assert.equal(typeof writerCard.props.onKeyDown, 'function')
  assert.equal(checkerCard.props.role, 'button')
  assert.equal(startCard.props.role, undefined)
  assert.equal(startCard.props.onClick, undefined)
  assert.equal(startCard.props.onKeyDown, undefined)
})

test('L8 下钻触发：onClick 调用即触发 onDrill(nodeId)；Enter / 空格同样触发', () => {
  const h = makeFakeH()
  const calls = []
  const tree = runTree.subplanCanvasView(subgraphHeavyView(), 1, h, {}, {
    setZoom: () => {},
    wrapRef: () => {},
    dragRef: () => {},
    focusPath: '',
    onFocus: () => {},
    onDrill: (nodeId) => calls.push(nodeId),
  })
  const cards = findNodes(tree, (node) => node.tag === 'g' && typeof node.props.key === 'string' && node.props.key.startsWith('n-'))
  const writerCard = cards.find((c) => c.props.key === 'n-writer')
  writerCard.props.onClick()
  assert.deepEqual(calls, ['writer'])
  writerCard.props.onKeyDown({ key: 'Enter' })
  assert.deepEqual(calls, ['writer', 'writer'])
  writerCard.props.onKeyDown({ key: ' ', preventDefault: () => {} })
  assert.deepEqual(calls, ['writer', 'writer', 'writer'])
  writerCard.props.onKeyDown({ key: 'Escape' })
  assert.deepEqual(calls, ['writer', 'writer', 'writer'])
})

test('L8 graphElements 不带 subplanParents/onDrill 新入参 → 输出与旧口径逐字节一致', () => {
  const h = makeFakeH()
  const view = subgraphHeavyView()
  const ser = (opts) => serializeTree(runTree.graphElements(view.nodes, view.edges, opts, h).children)
  const baseline = ser({ zoom: 1 })
  const withDrill = ser({ zoom: 1, subplanParents: { writer: true }, onDrill: () => {} })
  const withoutParents = ser({ zoom: 1, onDrill: () => {} })
  const withoutDrill = ser({ zoom: 1, subplanParents: { writer: true } })
  assert.notEqual(baseline, withDrill, '带双入参时输出应变化（卡片可下钻）')
  assert.equal(baseline, withoutParents, '缺 subplanParents → 逐字节一致')
  assert.equal(baseline, withoutDrill, '缺 onDrill → 逐字节一致')
})

// ===================== L9：焦点视图（渲染） =====================

test('L9 焦点视图：focusPath 指向子计划 → 只画该子计划 + 面包屑；焦点不存在 → 与根图一致', () => {
  const h = makeFakeH()
  const view = subgraphHeavyView()
  const inter = { setZoom: () => {}, wrapRef: () => {}, dragRef: () => {}, focusPath: '', onFocus: () => {}, onDrill: () => {} }
  const rootTree = runTree.subplanCanvasView(view, 1, h, {}, inter)
  const focusedTree = runTree.subplanCanvasView(view, 1, h, {}, Object.assign({}, inter, { focusPath: '/writer' }))
  const missingTree = runTree.subplanCanvasView(view, 1, h, {}, Object.assign({}, inter, { focusPath: '/nope' }))
  assert.ok(rootTree && focusedTree && missingTree)
  // 焦点视图：面包屑含「根图」与「writer」。
  const focusedText = textJoined(focusedTree)
  assert.ok(focusedText.includes('根图'), '面包屑应含「根图」')
  assert.ok(focusedText.includes('writer'), '面包屑应含段名 writer')
  // 焦点不存在 → 回根图（与根图输出一致）。
  assert.equal(serializeTree(missingTree), serializeTree(rootTree))
  // 焦点视图的画布根卡片集 = 焦点子计划自己的 3 节点（svg 直系 'n-*' 组；嵌套框里的卡片在 'frame-*' 组内，不算）。
  const svg = findNodes(focusedTree, (n) => n.tag === 'svg')[0]
  const svgChildren = []
  for (const child of svg.children) {
    if (Array.isArray(child)) svgChildren.push(...child)
    else svgChildren.push(child)
  }
  const directCards = svgChildren.filter(
    (n) => n && n.tag === 'g' && typeof n.props.key === 'string' && n.props.key.startsWith('n-'),
  )
  const cardIds = directCards.map((c) => c.props.key.slice(2)).sort()
  assert.deepEqual(cardIds, ['w1', 'w2', 'w3'], '焦点视图画布根应只画 /writer 子计划的 3 节点')
  // 嵌套框（/writer 域名下 w2 的子计划，path '/writer/w2'）仍在（更深层以框呈现）。
  const frameKeys = findNodes(focusedTree, (n) => n.tag === 'g' && typeof n.props.key === 'string' && n.props.key.startsWith('frame-'))
  assert.ok(frameKeys.some((n) => n.props.key === 'frame-/writer/w2|w2'), '嵌套框 /writer/w2|w2 应在焦点视图中')
})

// ===================== L10：事件口径 =====================

test('L10 带事件的元素必须 role=button 或原生 button 标签', () => {
  const h = makeFakeH()
  const view = subgraphHeavyView()
  const trees = [
    runTree.subplanCanvasView(view, 1, h, {}, { setZoom: () => {}, wrapRef: () => {}, dragRef: () => {}, focusPath: '', onFocus: () => {}, onDrill: () => {} }),
    runTree.subplanCanvasView(view, 1, h, {}, { setZoom: () => {}, wrapRef: () => {}, dragRef: () => {}, focusPath: '/writer', onFocus: () => {}, onDrill: () => {} }),
  ]
  for (const tree of trees) {
    walkTree(tree, (node) => {
      const hasEvent = typeof node.props.onClick === 'function' || typeof node.props.onKeyDown === 'function'
      if (!hasEvent) return
      assert.ok(
        node.props.role === 'button' || node.tag === 'button',
        `带事件属性的 ${node.tag} 应有 role=button 或为原生 button`,
      )
    })
  }
})

// ===================== flow 面不进新画布（L6 的补充：分流只在 dag 面） =====================

test('L6 补充：flow 面 view（engineFace 非 dag 或无 subplans）仍走旧路径', () => {
  const h = makeFakeH()
  const spec = JSON.parse(fs.readFileSync(FLOW_VIEW_PATH, 'utf8'))
  // flow-face-view.json 的 view 无 engineFace 字段（flow 面）——旧路径渲染。
  const tree = runTree.flowGraphView(spec.view, 1, h, {})
  assert.ok(tree, 'flow 面 view 应有输出')
  const svgs = findNodes(tree, (n) => n.tag === 'svg')
  assert.ok(svgs.length >= 1, 'flow 面至少有主图 svg')
  const dagNoSub = Object.assign(s9dViewFull(), { engineFace: 'dag', subplans: [] })
  const tree2 = runTree.flowGraphView(dagNoSub, 1, h, {})
  assert.ok(tree2, 'dag 面无 subplans 也应有输出（旧路径）')
  const texts = textJoined(tree2)
  assert.ok(texts.includes('流程图（只读 · 3 节点 / 2 边 · 缩放 100%）'), '无子计划 dag 面应走旧标题口径')
  // dag 面 + 非空 subplans → 必须分流进新画布（单 svg、静态 aria-label、无第二个只读流程图 svg）。
  const dagTree = runTree.flowGraphView(s9dViewFull(), 1, h, {})
  const canvasSvgs = findNodes(dagTree, (n) => n.tag === 'svg' && n.props['aria-label'] === '子计划画布图')
  assert.equal(canvasSvgs.length, 1, 'dag 面（带 subplans）flowGraphView 应分流进子计划画布')
  assert.equal(findNodes(dagTree, (n) => n.tag === 'svg' && n.props['aria-label'] === '只读流程图').length, 0, '不得再走旧只读流程图 svg')
})

// ===================== s9dViewFull 供阶段 2 复用（防未用告警的显式导出检查） =====================

test('L0 夹具自检：s9dViewFull 产出 dag 面 view 且 subplans 非空', () => {
  const view = s9dViewFull()
  assert.equal(view.engineFace, 'dag')
  assert.equal(view.subplans.length, 1)
})

// ===================== X1–X4：承接 T-U14b2 例外断言（Lead 2026-12-15 指令） =====================
// 背景：任务书第 2 节原允许在 ure-tu14b2-subplan-visible.test.mjs 内改写 C3/C5/C7/C9 四处
// 旧结构断言（数「只读流程图 / 子计划只读流程图」svg 的口径）；Lead 收回该例外，指示把改写后的
// 等价断言搬到本文件（被测函数与夹具同源），tu14b2 原文件恢复 HEAD。以下 X1–X4 = 那次改写的
// 断言原样承接（等价理由：旧断言数的是旧 UI 的 svg 张数；新画布把子图收进单 svg 内嵌框，
// 等价结构判据 = 单画布 svg + frame-<path>|<parentNodeId> 框组数与嵌套关系）。
// 夹具 = test/fixtures/tu14b2/realmachine-s9d.jsonl（真机账本 URE-P0-DAG-20261213-S9D 原样，只读复用）。

const S9D_FIXTURE_PATH = path.join(TEST_DIR, 'fixtures', 'tu14b2', 'realmachine-s9d.jsonl')

function loadS9dEntries() {
  const lines = fs.readFileSync(S9D_FIXTURE_PATH, 'utf8').split(/\r?\n/).filter((line) => line.trim() !== '')
  return lines.map((line) => JSON.parse(line))
}

/** S9D 真机账本投影（projectRun 口径；根图 3 节点 start/lead/end + lead#1 子计划 4 节点）。 */
function s9dLedgerView() {
  const view = projectRun({
    runId: 'URE-P0-DAG-20261213-S9D',
    snapshot: { runId: 'URE-P0-DAG-20261213-S9D', status: 'succeeded', nodes: [] },
    integrity: { state: 'anchored' },
    entries: loadS9dEntries(),
  })
  view.nodes = [
    { id: 'start', type: 'start', status: 'succeeded', attempts: 1 },
    { id: 'lead', type: 'session', status: 'succeeded', attempts: 1 },
    { id: 'end', type: 'end', status: 'succeeded', attempts: 1 },
  ]
  return view
}

/** 某标签下（aria-label）的 svg 内 `n-*` 卡片组数（flow 面旧口径辅助）。 */
function cardCountInSvg(tree, ariaLabel) {
  const svgs = findNodes(tree, (node) => node.tag === 'svg' && node.props['aria-label'] === ariaLabel)
  assert.equal(svgs.length, 1, `应恰有一个 aria-label=${ariaLabel} 的 svg`)
  const cards = findNodes(svgs[0], (node) => node.tag === 'g' && typeof node.props.key === 'string' && node.props.key.startsWith('n-'))
  return cards.length
}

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

// X1（承接 T-U14b2-C3 dag 面）：S9D 真机账本 → 单画布 svg + lead#1 框内 4 卡。
test('X1 承接 C3：dag 面新画布——单 svg、直系根卡 3 张、frame-/lead|lead 框内 4 卡、主图无子层内容', () => {
  const h = makeFakeH()
  const view = s9dLedgerView()
  const tree = runTree.flowGraphView(view, 1, h, {})
  assert.ok(tree !== null && typeof tree === 'object', '必须真正渲染出 vdom（不是只断言函数存在）')
  const text = textJoined(tree)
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
  const flowTree = runTree.flowGraphView(flowView, 1, h, {})
  const flowText = textJoined(flowTree)
  assert.ok(!flowText.includes('子计划'), 'flow 面不得出现子计划子图文本')
  assert.equal(cardCountInSvg(flowTree, '只读流程图'), 3, 'flow 面主图仍 3 卡')
  assert.ok(flowText.includes('流程图（只读 · 3 节点 / 2 边 · 缩放 100%）'), 'flow 面主图标题逐字不变')
})

// X2（承接 T-U14b2-C5 结构断言）：4 层路径 → 3 框嵌套 + 1 深度帽占位帧。
test('X2 承接 C5：嵌套 4 层 → 三层框 key 逐层嵌套 + 恰一个 deepgraph 占位 + 全树单画布 svg', () => {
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
  const tree = runTree.flowGraphView(view, 1, h, {})
  const text = textJoined(tree)
  assert.ok(text.includes('子计划 n1#1'), '第 1 层子图渲染')
  assert.ok(text.includes('子计划 n2#1'), '第 2 层子图渲染')
  assert.ok(text.includes('子计划 n3#1'), '第 3 层子图渲染（帽内）')
  assert.ok(text.includes('…更深子计划未展开'), '第 4 层出深度帽占位行')
  assert.ok(!text.includes('子计划 n4#1'), '第 4 层子图不得渲染')
  // 复核 F-1 / F-2（等价承接）：新画布单 svg，aria-label 为静态串（动态 planId 不进属性）；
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

// X3（承接 T-U14b2-C7 结构断言）：互指子计划成环 → 两框 + 一个成环停止帧。
test('X3 承接 C7：互指子计划（/a → /b → /a）不抛、出成环标记、恰 2 框 + 1 cyclegraph 占位', () => {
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
  const tree = runTree.flowGraphView(view, 1, h, {})
  const text = textJoined(tree)
  assert.ok(text.includes('…子计划引用成环，已停止展开'), '成环处出停止展开标记')
  assert.equal(text.split('子计划 a#1 · ').length - 1, 1, 'a#1 子图只画一次')
  assert.equal(text.split('子计划 b#1 · ').length - 1, 1, 'b#1 子图画一次')
  assert.equal(text.split('子计划 a#2').length - 1, 0, '回到栈上的计划不再出图')
  // 等价承接：新画布单 svg 内两框 + 一个成环停止帧。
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

// X4（承接 T-U14b2-C9 结构断言）：同 path 不同父节点两份子计划 → 两框 key 不冲突。
test('X4 承接 C9：同 path 不同父节点两份子计划：节点树与流程图都渲染、两框、兄弟 key 无重复', () => {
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
  const tree = runTree.nodeTreeView(view, [], h, {}, null, () => {}, { expanded: ['/x'], toggle: () => {} })
  const treeText = textJoined(tree)
  assert.ok(treeText.includes('子计划 a#1 · '), '节点树渲染 a#1')
  assert.ok(treeText.includes('子计划 a#2 · '), '节点树渲染 a#2')
  assert.equal(
    findNodes(tree, (node) => node.tag === 'span' && Array.isArray(node.children) && node.children.length === 1 && node.children[0] === 'c').length,
    2,
    '两份子计划的子节点行 c 都渲染',
  )
  assert.deepEqual(siblingKeyDupes(tree), [], '节点树：同一兄弟数组内 key 无重复')

  const graph = runTree.flowGraphView(view, 1, h, {})
  const graphText = textJoined(graph)
  assert.ok(graphText.includes('子计划 a#1 · '), '流程图渲染 a#1')
  assert.ok(graphText.includes('子计划 a#2 · '), '流程图渲染 a#2')
  // 等价承接：新画布单 svg 内两框——key 按 path+parentNodeId 区分不冲突。
  assert.equal(
    findNodes(graph, (n) => n.tag === 'g' && typeof n.props.key === 'string' && n.props.key.startsWith('frame-/')).length,
    2,
    '恰 2 个子计划框',
  )
  assert.deepEqual(siblingKeyDupes(graph), [], '流程图：同一兄弟数组内 key 无重复')
})

// ===================== P2-①（异族复核）：焦点失效自愈 =====================
// 场景：用户已下钻到某子计划（focusPath 已设）→ 刷新后该计划从数据消失（run 重投 / 账本滚动）。
// 修复前症状：渲染回根图但 focusPath 状态未复位 → 根图卡片仍带「子计划 ▸」却点击全部静默无效
// （drillTargetOf 按陈旧父域取值返回 null）。修复口径：渲染 / 面包屑 / 下钻三处同用
// effectiveFocusOf 求出的有效焦点（计划仍存在 ? focusPath : 根域）。

test('P2-① 焦点失效自愈：焦点计划消失 → 渲染回根图、无面包屑、根卡下钻用有效焦点解析到新计划', () => {
  const h = makeFakeH()
  const view = subgraphHeavyView() // 含 writer#1 / checker#1 / inner#1（/writer 名下）
  // 设定焦点 /writer（当时有效）。
  assert.equal(runTree.effectiveFocusOf(view, '/writer'), '/writer', '计划存在时有效焦点 = 原焦点')
  assert.equal(runTree.effectiveFocusOf(view, ''), '', '根域 → 有效焦点 = 根域')
  assert.equal(runTree.effectiveFocusOf(null, '/writer'), '', '无 view → 有效焦点 = 根域（防御）')
  // 刷新后：/writer 计划从数据消失；新计划 fresh#1 挂到 start 名下。
  view.subplans = view.subplans.filter((p) => p.path !== '/writer')
  view.subplans.push(subplan('fresh#1', '/', 'start', ['f1', 'f2']))
  // 有效焦点归零（焦点计划不存在 → 根域）。
  assert.equal(runTree.effectiveFocusOf(view, '/writer'), '', '焦点计划消失 → 有效焦点 = 根域')
  // 渲染：陈旧 focusPath 的输出与根图逐字节一致（subplanCanvasView 靠 focusPlanOf 取不到计划而回落根域）。
  const inter = { setZoom: () => {}, wrapRef: () => {}, dragRef: () => {}, focusPath: '/writer', onFocus: () => {}, onDrill: () => {} }
  const staleTree = runTree.subplanCanvasView(view, 1, h, {}, inter)
  const rootTree = runTree.subplanCanvasView(view, 1, h, {}, Object.assign({}, inter, { focusPath: '' }))
  assert.equal(serializeTree(staleTree), serializeTree(rootTree), '陈旧焦点 → 渲染回根图（与 focusPath=\'\' 一致）')
  const staleText = textJoined(staleTree)
  assert.ok(!staleText.includes('子计划图（'), '无焦点标题（未画焦点子计划图）')
  assert.ok(!staleText.includes(' › '), '无面包屑（面包屑只在有效焦点时出现）')
  assert.ok(!staleText.includes('根图'), '面包屑第一项「根图」不出现')
  // 根图卡片：start 卡（fresh#1 父）带下钻态；点击链路完整可用。
  const startCard = findNodes(staleTree, (n) => n.tag === 'g' && n.props.key === 'n-start')[0]
  assert.ok(startCard, 'start 卡在根图')
  assert.equal(startCard.props.role, 'button', 'start 卡（新计划父）可下钻')
  const calls = []
  const drillTree = runTree.subplanCanvasView(view, 1, h, {}, Object.assign({}, inter, { onDrill: (nodeId) => calls.push(nodeId) }))
  findNodes(drillTree, (n) => n.tag === 'g' && n.props.key === 'n-start')[0].props.onClick()
  assert.deepEqual(calls, ['start'], '点击 start 卡 → onDrill(\'start\')')
  // 组件侧同款口径（FlowGraph 用 effectiveFocusOf 求域再 drillTargetOf）：
  // 有效焦点 = 根域 → start 下钻解析到 fresh#1 的 path（修复前此处 = null = 点击静默无效）。
  const effective = runTree.effectiveFocusOf(view, '/writer')
  assert.equal(runTree.drillTargetOf(view, 'start', effective), '/start', '有效焦点（根域）→ start 下钻解析到新计划 /start')
  assert.equal(runTree.drillTargetOf(view, 'start', '/writer'), null, '（反证）陈旧父域下 start 无计划——这正是修复前的静默无效来源')
})

// ===================== P2-① 接线守卫（异族复核「补丁轮」建议 ①，Lead 接手补） =====================
// 上一条用例模拟的是「组件侧同款口径」，并不渲染 FlowGraph：若有人把 FlowGraph 的接线改回裸 focusPath
// （渲染域 / 下钻域不再走 effectiveFocusOf），上一条仍绿。这里直接锁源码接线。

test('P2-① 接线守卫：FlowGraph 渲染域与下钻域同用 effectiveFocusOf 的结果（源码级）', () => {
  const src = fs.readFileSync(CLIENT_PATH, 'utf8')
  const start = src.indexOf('function FlowGraph(props) {')
  assert.ok(start >= 0, '找到 FlowGraph 定义')
  const next = src.indexOf('\n      function ', start + 1)
  assert.ok(next > start, 'FlowGraph 函数体有结束边界（下一个组件函数）')
  const body = src.slice(start, next)
  assert.ok(body.includes('var effectiveFocus = effectiveFocusOf(props.run, focusPath)'), 'FlowGraph 用 effectiveFocusOf 求有效焦点')
  assert.equal(body.split('effectiveFocusOf(').length - 1, 1, 'effectiveFocusOf 在 FlowGraph 内恰调用一次（三处同源）')
  assert.ok(body.includes('focusPath: effectiveFocus'), '渲染 / 面包屑域 = 有效焦点')
  assert.ok(body.includes('drillTargetOf(props.run, nodeId, effectiveFocus)'), '下钻域 = 有效焦点')
  assert.ok(!body.includes('focusPath: focusPath'), '渲染域不得回退为裸 focusPath')
  assert.ok(!body.includes('drillTargetOf(props.run, nodeId, focusPath)'), '下钻域不得回退为裸 focusPath')
})
