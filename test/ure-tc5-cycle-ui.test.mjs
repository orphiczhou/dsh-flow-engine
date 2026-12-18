/**
 * PR-04b（T-C5/T-C6）· 有环 DAG 回边 UI：回边布局忽略 / 回边渲染样式与标签 /
 * cycles 摘要派生与运行详情行 / tools renderCycleLines 两形状。
 *
 * 断言口径（与内核 PR-04a 读面同源，见 tmp/pr-04-kernel/IMPL-REPORT.md）：
 * - 布局：flowLayout 把 back:true 剔出松弛（无环布局不变）；layout.backEdges 专列；
 * - 渲染：回边 = 底部弧线 path 'be-<from>-<to>'（8/4 虚线 + #flow-panel-arrow-back）+
 *   标签 'bel-<from>-<to>'（backEdgeLabelText 四态）；graphH 含弧带；
 * - 摘要：deriveCycleFacts 从事件尾（EventRow{type,payloadPreview}）派生 regions/backEdges，
 *   path 分帧隔离；attachBackEdgeFacts 富化（无回环 run 输出与旧视图同引用零变化）；
 * - tools：renderCycleLines 兼容 run 结果形状（backEdge.maxTraversals）与 status 快照形状
 *   （iterations/reason，无上限），空/非数组 → []（旧 run / flow 面零变化）。
 * 风格参照 ure-t14i-canvas-interaction.test.mjs / ure-t14j-drag-live.test.mjs（fake h 驱动生产纯函数）。
 */
import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { renderCycleLines } from '../lib/tools.js'

const TEST_DIR = path.dirname(fileURLToPath(import.meta.url))
const CLIENT_PATH = path.join(TEST_DIR, '..', 'client.js')
const TOOLS_PATH = path.join(TEST_DIR, '..', 'lib', 'tools.js')

function makeFakeH() {
  return function h(tag, props) {
    const children = []
    for (let index = 2; index < arguments.length; index += 1) children.push(arguments[index])
    return { tag, props: props === null || props === undefined ? {} : props, children }
  }
}

function loadClientExports() {
  const source = fs.readFileSync(CLIENT_PATH, 'utf8')
  const defs = []
  const fakeWindow = { __ModuleLoader__: { load(def) { defs.push(def) } } }
  new Function('window', source)(fakeWindow)
  assert.equal(defs.length, 1)
  return defs[0].factory(() => null)
}

function walkTree(node, visit) {
  if (node === null || node === undefined || typeof node !== 'object') return
  if (Array.isArray(node)) {
    for (const child of node) walkTree(child, visit)
    return
  }
  visit(node)
  if (Array.isArray(node.children)) for (const child of node.children) walkTree(child, visit)
}

function findNode(tree, predicate) {
  let found = null
  walkTree(tree, (node) => {
    if (found === null && predicate(node)) found = node
  })
  return found
}

function collectKeys(tree, tag) {
  const keys = []
  walkTree(tree, (node) => {
    if (node.tag === tag && typeof node.props?.key === 'string') keys.push(node.props.key)
  })
  return keys
}

const exports = loadClientExports()
const runTree = exports.__runTree
const h = makeFakeH()
// PR-04b 纯函数面在 __runTree 测试缝内（生产路径 graphElements/Detail 调用的同款）。
const {
  backEdgeLabelText,
  edgeKeyOf,
  classifyBackEdges,
  hasBackEdges,
  deriveCycleFacts,
  attachBackEdgeFacts,
  cycleRegionLine,
  cycleExitReasonText,
} = runTree

/** 事件 EventRow 构造（与 panel-view projectEvent 同形状：type + payloadPreview JSON 字符串）。 */
function ev(type, payload) {
  return { seq: 0, ts: 0, type, nodeId: null, payloadPreview: JSON.stringify(payload) }
}

// 环样例（对齐 examples/e2e/e2e-20-cycle-back.flow.json）：start→warmup→check→exit + check→warmup 回边。
function cycleView(backTagged) {
  const nodes = [
    { id: 'start', type: 'start', status: 'succeeded' },
    { id: 'warmup', type: 'code', status: 'succeeded', attempts: 3 },
    { id: 'check', type: 'condition', status: 'succeeded', attempts: 3 },
    { id: 'exit', type: 'end', status: 'succeeded' },
  ]
  const edges = [
    { from: 'start', to: 'warmup', selected: true },
    { from: 'warmup', to: 'check', selected: true },
    { from: 'check', to: 'exit', selected: true },
  ]
  const back = { from: 'check', to: 'warmup', selected: false }
  if (backTagged) {
    back.back = true
    back.traversals = 2
    back.maxTraversals = 2
    edges.push(back)
  } else {
    edges.push({ from: 'check', to: 'warmup', selected: false })
  }
  return { nodes, edges }
}

// ===================== G1：布局忽略 back:true =====================

test('G1-a flowLayout 剔除 back:true：layout.backEdges 专列、edges 不含回边、无环图 backEdges=[]', () => {
  const placed = runTree.layoutPositions(cycleView(true).nodes, cycleView(true).edges)
  assert.equal(placed.layout.backEdges.length, 1, 'back:true 边进 backEdges')
  assert.equal(placed.layout.backEdges[0].from, 'check')
  assert.equal(placed.layout.backEdges[0].to, 'warmup')
  assert.ok(
    !placed.layout.edges.some((e) => e.from === 'check' && e.to === 'warmup'),
    '松弛边集 realEdges 不含回边',
  )
  const acyclic = runTree.layoutPositions(
    [{ id: 'a', type: 'start' }, { id: 'b', type: 'end' }],
    [{ from: 'a', to: 'b' }],
  )
  assert.deepEqual(acyclic.layout.backEdges, [], '无环视图 backEdges 空数组（键恒在）')
})

test('G1-b 布局不变量：back:true 环视图的位置 == 纯无环链（回边零影响分层）', () => {
  const tagged = cycleView(true)
  const plain = cycleView(true)
  plain.edges = plain.edges.filter((e) => e.back !== true)
  const a = runTree.layoutPositions(tagged.nodes, tagged.edges)
  const b = runTree.layoutPositions(plain.nodes, plain.edges)
  assert.deepEqual(a.positions, b.positions, 'back:true 视图布局与无回边视图逐字节一致')
  assert.deepEqual(a.layout.maxLevel, b.layout.maxLevel)
})

test('G1-c 反面对照：back 未标记的成环边会改变分层（说明 back:true 是布局忽略的唯一开关）', () => {
  const untagged = cycleView(false)
  const tagged = cycleView(true)
  const a = runTree.layoutPositions(untagged.nodes, untagged.edges)
  const b = runTree.layoutPositions(tagged.nodes, tagged.edges)
  assert.notDeepEqual(a.positions.warmup, b.positions.warmup, '未标记回边参与松弛（warmup 层级被抬高）')
})

// ===================== G2：classifyBackEdges 结构兜底 =====================

test('G2 classifyBackEdges：声明序成环边判回边 / 自环 / 显式 back 种子 / 无环空集 / 脏输入容错', () => {
  // 前向边先声明、回边最后（内核夹具约定）→ 只标 c->a。
  assert.deepEqual(classifyBackEdges([
    { from: 'a', to: 'b' },
    { from: 'b', to: 'c' },
    { from: 'c', to: 'a' },
  ]), { 'c->a': true })
  // 自环。
  assert.deepEqual(classifyBackEdges([{ from: 'x', to: 'x' }]), { 'x->x': true })
  // 显式 back:true 直接进集（即使不构成环——模板面金标准）。
  assert.deepEqual(classifyBackEdges([
    { from: 's', to: 't', back: true },
    { from: 't', to: 'u' },
  ]), { 's->t': true })
  // 无环（菱形）→ 空集。
  assert.deepEqual(classifyBackEdges([
    { from: 'a', to: 'b' },
    { from: 'a', to: 'c' },
    { from: 'b', to: 'd' },
    { from: 'c', to: 'd' },
  ]), {})
  // 脏输入：null / 非数组不抛。
  assert.deepEqual(classifyBackEdges(null), {})
  assert.deepEqual(classifyBackEdges([null, undefined, 5]), {})
})

test('G2-b backEdgeLabelText 四态 + edgeKeyOf', () => {
  assert.equal(backEdgeLabelText({ traversals: 2, maxTraversals: 2 }), '回边 ×2/≤2')
  assert.equal(backEdgeLabelText({ traversals: 1 }), '回边 ×1')
  assert.equal(backEdgeLabelText({ maxTraversals: 3 }), '回边 ≤3')
  assert.equal(backEdgeLabelText({}), '回边')
  assert.equal(backEdgeLabelText(null), '回边')
  // maxTraversals=0（非法下限）视为未知，不显示 ≤。
  assert.equal(backEdgeLabelText({ traversals: 2, maxTraversals: 0 }), '回边 ×2')
  assert.equal(edgeKeyOf({ from: 'check', to: 'warmup' }), 'check->warmup')
  assert.equal(edgeKeyOf(null), 'null->null')
})

// ===================== G3：graphElements 回边渲染 =====================

test('G3-a 回边弧线渲染：be-/bel- 键 + 8/4 虚线 + 专用 marker + ×N/≤N 标签；正向循环不画回边', () => {
  const view = cycleView(true)
  const graph = runTree.graphElements(view.nodes, view.edges, { zoom: 1 }, h)
  const arc = findNode(graph, (n) => n.tag === 'path' && n.props?.key === 'be-check-warmup')
  assert.ok(arc !== null, '回边弧线 path 存在')
  assert.match(String(arc.props.strokeDasharray), /^8(\.0+)? 4(\.0+)?$/, '8/4 虚线')
  assert.equal(arc.props.markerEnd, 'url(#flow-panel-arrow-back)')
  assert.equal(arc.props.fill, 'none')
  assert.ok(typeof arc.props.stroke === 'string' && arc.props.stroke !== '', '琥珀 warn 色（tv 解析）')
  const label = findNode(graph, (n) => n.tag === 'text' && n.props?.key === 'bel-check-warmup')
  assert.ok(label !== null, '回边标签存在')
  assert.equal(label.children[0], '回边 ×2/≤2')
  // 正向边循环不得重复画该边。
  assert.ok(!collectKeys(graph, 'path').includes('e-check-warmup'), '回边不进正向边循环')
  // 正向边正常。
  assert.ok(collectKeys(graph, 'path').includes('e-start-warmup'))
})

test('G3-b 已走（selected）回边加粗提亮；graphH 含弧带（无回边图不受影响）', () => {
  const taken = cycleView(true)
  taken.edges[3].selected = true
  const g1 = runTree.graphElements(taken.nodes, taken.edges, { zoom: 1 }, h)
  const arc1 = findNode(g1, (n) => n.tag === 'path' && n.props?.key === 'be-check-warmup')
  assert.equal(arc1.props.opacity, 1, '已走回边 opacity=1')

  const plain = cycleView(true)
  plain.edges = plain.edges.filter((e) => e.back !== true)
  const g0 = runTree.graphElements(plain.nodes, plain.edges, { zoom: 1 }, h)
  const g2 = runTree.graphElements(cycleView(true).nodes, cycleView(true).edges, { zoom: 1 }, h)
  assert.ok(g2.graphH > g0.graphH, '回边弧带抬高画布高度')
  assert.deepEqual(
    collectKeys(g0, 'path').filter((k) => k.startsWith('be-')),
    [],
    '无回边视图零 be- 路径（渲染零变化前提）',
  )
})

test('G3-c hasBackEdges：根层/子计划层 edges 命中才为真（图例行按需）', () => {
  assert.equal(hasBackEdges(cycleView(true)), true)
  assert.equal(hasBackEdges(cycleView(false)), false, '未标记不算（结构兜底由 attach 富化后才有 back）')
  assert.equal(hasBackEdges({ nodes: [], edges: [], subplans: [{ path: '/p1', edges: [{ from: 'a', to: 'b', back: true }] }] }), true)
  assert.equal(hasBackEdges(null), false)
})

// ===================== G4：deriveCycleFacts 事件尾派生 =====================

test('G4-a 完整生命周期：回边 selected 计数 / rearm 置活 / exit 收口（traversal-cap 推断上限）', () => {
  const facts = deriveCycleFacts([
    ev('edge/selected', { from: 'check', to: 'warmup', selected: true, traversal: 1, reason: 'loop', path: '/' }),
    ev('cycle/rearm', { regionId: 'cycle-0', iteration: 2, traversals: 1, path: '/' }),
    ev('edge/selected', { from: 'check', to: 'warmup', selected: true, traversal: 2, reason: 'loop', path: '/' }),
    ev('cycle/rearm', { regionId: 'cycle-0', iteration: 3, traversals: 2, path: '/' }),
    ev('edge/selected', { from: 'check', to: 'warmup', selected: false, traversal: 3, reason: 'traversal-cap', path: '/' }),
    ev('cycle/exit', { regionId: 'cycle-0', iterations: 3, traversals: 2, reason: 'traversal-cap', path: '/' }),
  ])
  assert.equal(facts.hasCycles, true)
  const root = facts.byPath['/']
  assert.equal(root.regions.length, 1)
  const region = root.regions[0]
  assert.equal(region.regionId, 'cycle-0')
  assert.equal(region.status, 'exited')
  assert.equal(region.traversals, 2, '只计 selected:true 的 traversal')
  assert.equal(region.iterations, 3)
  assert.equal(region.reason, 'traversal-cap')
  assert.equal(region.maxTraversals, 2, 'traversal-cap 退出 → 上限=已走次数推知')
  assert.equal(root.backEdges['check->warmup'].traversed, 2, 'selected:false 收口行不加计数')
  assert.equal(root.backEdges['check->warmup'].traversals, 2)
})

test('G4-b 运行中断面：仅 rearm → region active + 当前轮 iteration；无 exit 不带 reason/iterations', () => {
  const facts = deriveCycleFacts([
    ev('edge/selected', { from: 'check', to: 'warmup', selected: true, traversal: 1, reason: 'loop', path: '/' }),
    ev('cycle/rearm', { regionId: 'cycle-0', iteration: 2, traversals: 1, path: '/' }),
  ])
  const region = facts.byPath['/'].regions[0]
  assert.equal(region.status, 'active')
  assert.equal(region.iteration, 2)
  assert.equal(region.reason, undefined)
  assert.equal(region.iterations, undefined)
})

test('G4-c 帧隔离与容错：子计划 path 不污染根层 / 非回边 edge/selected 忽略 / 坏 JSON 跳过 / 空输入零变化', () => {
  const facts = deriveCycleFacts([
    ev('edge/selected', { from: 'a', to: 'b', selected: true, reason: 'condition', path: '/' }), // 普通条件边：无 traversal、reason 非回边闭集 → 忽略
    ev('edge/selected', { from: 'c', to: 'd', selected: true, traversal: 1, reason: 'loop', path: '/p1' }),
    ev('cycle/exit', { regionId: 'cycle-9', iterations: 1, traversals: 1, reason: 'condition', path: '/p1' }),
    { seq: 9, type: 'cycle/rearm', payloadPreview: '{oops' }, // 坏 JSON → 容错跳过
    { seq: 10, type: 'cycle/exit', payloadPreview: null }, // 空 payload → 跳过
    ev('node/settled', { regionId: 'nope' }), // 类型不在采集面
  ])
  assert.equal(facts.byPath['/'].regions.length, 0, '根层无 region')
  assert.deepEqual(facts.byPath['/'].backEdges, {}, '根层无回边计数')
  assert.equal(facts.byPath['/p1'].regions[0].status, 'exited')
  assert.equal(facts.byPath['/p1'].backEdges['c->d'].traversed, 1)
  assert.equal(facts.hasCycles, true)
  const empty = deriveCycleFacts([])
  assert.equal(empty.hasCycles, false)
  assert.deepEqual(deriveCycleFacts(null).byPath, {})
})

// ===================== G5：attachBackEdgeFacts 富化 + 零变化 =====================

test('G5-a 事件派生命中：边富化 back/traversals；run.cycles 挂根层 regions；原对象不被改动', () => {
  const facts = deriveCycleFacts([
    ev('edge/selected', { from: 'check', to: 'warmup', selected: true, traversal: 1, reason: 'loop', path: '/' }),
    ev('cycle/exit', { regionId: 'cycle-0', iterations: 2, traversals: 1, reason: 'condition', path: '/' }),
  ])
  const run = { runId: 'r1', nodes: [], edges: cycleView(false).edges, subplans: [] }
  const before = JSON.stringify(run)
  const out = attachBackEdgeFacts(run, facts)
  assert.equal(JSON.stringify(run), before, '原 run 逐字节不动（浅拷贝富化）')
  const backEdge = out.edges.find((e) => e.from === 'check' && e.to === 'warmup')
  assert.equal(backEdge.back, true)
  assert.equal(backEdge.traversals, 1)
  assert.ok(Array.isArray(out.cycles) && out.cycles.length === 1)
  assert.equal(out.cycles[0].status, 'exited')
  assert.equal(out.cycles[0].reason, 'condition')
})

test('G5-b 结构兜底：无事件时成环声明序回边也标 back（运行早期/模板未跑）', () => {
  const run = { nodes: [], edges: cycleView(false).edges }
  const out = attachBackEdgeFacts(run, deriveCycleFacts([]))
  const backEdge = out.edges.find((e) => e.from === 'check' && e.to === 'warmup')
  assert.equal(backEdge.back, true, 'classifyBackEdges 兜底标注')
  assert.equal(out.cycles, undefined, '无事件 → 不挂 cycles 键（摘要宁缺毋滥，上限标签退化为“回边”）')
})

test('G5-c 无回环 run 零变化：edges 同引用、无 cycles 键、子计划层不动', () => {
  const run = {
    runId: 'r0',
    nodes: [],
    edges: [
      { from: 'start', to: 'a', selected: true },
      { from: 'a', to: 'end', selected: false },
    ],
    subplans: [{ path: '/p1', nodes: [], edges: [{ from: 'x', to: 'y', selected: true }] }],
  }
  const out = attachBackEdgeFacts(run, deriveCycleFacts([]))
  assert.equal(out.edges, run.edges, 'edges 数组原引用（零拷贝零变化）')
  assert.equal(out.subplans[0].edges, run.subplans[0].edges, '子计划 edges 原引用')
  assert.equal('cycles' in out, false)
  assert.equal(out.runId, 'r0')
})

test('G5-d 子计划帧内回环：只富化该层 edges，根层不挂 cycles', () => {
  const facts = deriveCycleFacts([
    ev('edge/selected', { from: 'c', to: 'd', selected: true, traversal: 1, reason: 'loop', path: '/p1' }),
    ev('cycle/exit', { regionId: 'cycle-0', iterations: 2, traversals: 1, reason: 'condition', path: '/p1' }),
  ])
  const run = {
    nodes: [],
    edges: [{ from: 'a', to: 'b', selected: true }],
    subplans: [{ path: '/p1', nodes: [], edges: [{ from: 'c', to: 'd', selected: false }] }],
  }
  const out = attachBackEdgeFacts(run, facts)
  assert.equal(out.cycles, undefined, '根层无 region → 不挂 cycles')
  assert.equal(out.subplans[0].edges[0].back, true, '帧层回边富化')
  assert.equal(out.subplans[0].edges[0].traversals, 1)
  assert.equal(out.edges, run.edges, '根层 edges 不动')
})

// ===================== G6：cycleRegionLine / 退出原因映射 =====================

test('G6 cycleRegionLine 活动/出口两态与 reason 中文映射', () => {
  assert.equal(
    cycleRegionLine({ regionId: 'cycle-0', status: 'active', traversals: 1, iteration: 2 }),
    'cycle-0 · 回环中 · 已走 1 次 · 第 2 轮',
  )
  assert.equal(
    cycleRegionLine({ regionId: 'cycle-0', status: 'exited', traversals: 2, iterations: 3, reason: 'traversal-cap', maxTraversals: 2 }),
    'cycle-0 · 已出口 · 已走 2 次（上限 2） · 共 3 轮 · 达到次数上限',
  )
  assert.equal(cycleExitReasonText('condition'), '回边条件不成立')
  assert.equal(cycleExitReasonText('skipped'), '判定源被跳过')
  assert.equal(cycleExitReasonText('failed'), '判定源失败')
  assert.equal(cycleExitReasonText('weird'), 'weird', '未知 reason 原样透出')
  assert.equal(cycleRegionLine(null), '')
})

// ===================== G7：tools renderCycleLines 两形状 + 接线 =====================

test('G7-a renderCycleLines：run 结果形状（backEdge.maxTraversals + iteration）', () => {
  const lines = renderCycleLines([
    { regionId: 'cycle-0', entryId: 'warmup', status: 'active', traversals: 1, iteration: 2, backEdge: { from: 'check', to: 'warmup', maxTraversals: 2 } },
  ])
  assert.deepEqual(lines, ['- cycle cycle-0 active traversals=1/2 iteration=2'])
})

test('G7-b renderCycleLines：status 快照形状（iterations/reason，无上限键）', () => {
  const lines = renderCycleLines([
    { regionId: 'cycle-0', status: 'exited', traversals: 2, iterations: 3, reason: 'traversal-cap' },
  ])
  assert.deepEqual(lines, ['- cycle cycle-0 exited traversals=2 iterations=3 reason=traversal-cap'])
})

test('G7-c renderCycleLines：扁平 maxTraversals 兜底 + 非数组/空数组/null 元素零输出', () => {
  const lines = renderCycleLines([
    { regionId: 'cycle-1', status: 'exited', traversals: 2, maxTraversals: 3, reason: 'condition' },
    null,
  ])
  assert.deepEqual(lines, ['- cycle cycle-1 exited traversals=2/3 reason=condition', ''])
  assert.deepEqual(renderCycleLines(undefined), [])
  assert.deepEqual(renderCycleLines(null), [])
  assert.deepEqual(renderCycleLines([]), [])
  assert.deepEqual(renderCycleLines('cycles'), [])
})

test('G7-d 接线钉：renderRunSnapshot 内联消费 snapshot.cycles（*_run/_status/_resume 同源渲染）', () => {
  const source = fs.readFileSync(TOOLS_PATH, 'utf8')
  const start = source.indexOf('function renderRunSnapshot(')
  assert.ok(start >= 0, 'renderRunSnapshot 存在')
  const end = source.indexOf('\nfunction ', start + 10)
  const body = source.slice(start, end === -1 ? source.length : end)
  assert.ok(body.includes('...renderCycleLines(snapshot.cycles)'), '主渲染路径消费 cycles')
})

// ===================== G8：e2e-20 样例回边形状（离线契约）=====================

test('G8 e2e-20 样例：dag 面回边声明合法形状（back:true + maxTraversals=2，前向边先声明）', () => {
  const examplePath = path.join(TEST_DIR, '..', 'examples', 'e2e', 'e2e-20-cycle-back.flow.json')
  const def = JSON.parse(fs.readFileSync(examplePath, 'utf8'))
  assert.ok(Array.isArray(def.nodes) && def.nodes.length >= 4)
  const back = def.edges.filter((e) => e.back === true)
  assert.equal(back.length, 1, '恰一条回边')
  assert.equal(back[0].maxTraversals, 2)
  // 去掉回边后前向边集必须无环（classifyBackEdges 空集）。
  const forward = def.edges.filter((e) => e.back !== true)
  assert.deepEqual(classifyBackEdges(forward), {}, '去回边后无环（内核编译前提）')
  // 样例可被 templateFlowView 透传成带 back 的视图（模板面弧线/≤N 标签数据源）。
  const view = exports.__templatePanel.templateFlowView({ id: 'e2e20', flow: def })
  const backView = view.edges.find((e) => e.from === 'check' && e.to === 'warmup')
  assert.equal(backView.back, true, '模板视图透传 back')
  assert.equal(backView.maxTraversals, 2, '模板视图透传 maxTraversals（标签 ≤N）')
  assert.equal(backEdgeLabelText(backView), '回边 ≤2')
  const graph = runTree.graphElements(view.nodes, view.edges, { zoom: 1, templateVisual: true }, h)
  assert.ok(collectKeys(graph, 'path').includes('be-check-warmup'), '模板画布画出回边弧')
})
