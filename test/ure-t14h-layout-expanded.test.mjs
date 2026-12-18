// 2026-12-17 T-U14h 后续：模板/运行画布全部展开子计划 + 长流程换带间距 + 节点列表 id+标题。
// 用户反馈：子计划不再通过点击父节点切换显示模式；长流程箭头间距可读；列表要显示 id 与人类可读标题。
import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

const TEST_DIR = path.dirname(fileURLToPath(import.meta.url))
const CLIENT_PATH = path.join(TEST_DIR, '..', 'client.js')

function loadClientExports() {
  const source = fs.readFileSync(CLIENT_PATH, 'utf8')
  const defs = []
  const fakeWindow = { __ModuleLoader__: { load(def) { defs.push(def) } } }
  new Function('window', source)(fakeWindow)
  assert.equal(defs.length, 1)
  return defs[0].factory(() => null)
}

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

function chain(count) {
  const nodes = []
  const edges = []
  for (let index = 0; index < count; index += 1) {
    nodes.push({ id: 'n' + index, type: index === 0 ? 'start' : index === count - 1 ? 'end' : 'session' })
    if (index > 0) edges.push({ from: 'n' + (index - 1), to: 'n' + index })
  }
  return { nodes, edges }
}

const clientExports = loadClientExports()
const runTree = clientExports.__runTree

test('长流程自动换带：≤5 层保持原几何；>5 层折成多行带，宽度受控、垂直间距加宽', () => {
  const short = chain(5)
  const shortFrames = runTree.subplanFrames({ nodes: short.nodes, edges: short.edges })
  assert.equal(shortFrames.root.graphW, 1168, '5 层旧图宽逐字不变（168×5 + 76×4 + 12×2）')
  assert.equal(shortFrames.root.positions.n0.y, 12, '≤5 层不换带，首行 y=12')
  assert.equal(shortFrames.root.positions.n4.y, 12, '≤5 层所有列同一行')

  const long = chain(8)
  const longFrames = runTree.subplanFrames({ nodes: long.nodes, edges: long.edges })
  const pos = longFrames.root.positions
  assert.ok(longFrames.root.graphW < 1000, '8 层流程换带后宽度受控（不拉成 8 列长条）')
  assert.ok(pos.n5.y > pos.n0.y + 56, '第 2 带换到下一行（垂直间距留出箭头空间）')
  assert.ok(pos.n1.x - pos.n0.x >= 268, '换带后列距 ≥ 列宽+100（旧列距 76 → 100）')
  assert.ok(pos.n3.x > pos.n4.x, '奇数带从右向左蛇形，避免箭头横跨全宽回绕')
})

test('模板画布全部展开：根卡片带子计划徽标，子计划框与从属箭头同屏渲染（不切焦点模式）', () => {
  const template = {
    flow: {
      nodes: [
        { id: 'start', type: 'start', title: '开始' },
        { id: 'arch', type: 'session', title: '架构负责人', config: { subplan: { mode: 'declared', nodes: [{ id: 'sub1', type: 'session', title: '子任务' }], edges: [] } } },
      ],
      edges: [{ from: 'start', to: 'arch' }],
    },
  }
  const view = clientExports.__templatePanel.templateFlowView(template, null, null)
  assert.equal(view.engineFace, 'dag')
  assert.equal(view.subplans.length, 1, '模板子计划被识别')
  assert.equal(view.nodes.find((node) => node.id === 'arch').label, '架构负责人')
  assert.equal(view.nodes.find((node) => node.id === 'arch').subplanNodeCount, 1)
  const inter = { setZoom: () => {}, onDrill: () => {}, onNodeClick: () => {}, focusPath: '' }
  const styles = { section: {}, sectionTitle: {}, graphToolbar: {}, graphBtn: {}, graphViewport: {}, dim: {}, graphLegend: {} }
  const canvas = runTree.subplanCanvasView(view, 1, makeFakeH(), styles, inter)
  const serialized = serializeTree(canvas)
  assert.ok(serialized.indexOf('子计划 arch#1') !== -1, '模板态子计划框同屏渲染')
  assert.ok(serialized.indexOf('frame-/arch|arch') !== -1, '嵌套框 key 存在')

  const h = makeFakeH()
  const graph = runTree.graphElements(
    [{ id: 'a', type: 'start' }, { id: 'b', type: 'session' }],
    [{ from: 'a', to: 'b' }],
    { zoom: 1, templateVisual: true },
    h,
  )
  const graphText = serializeTree(graph)
  assert.ok(graphText.indexOf('x=214') !== -1, '模板紧凑卡宽 140 + 列距 48（旧 108+22 太挤）')
})

test('模板节点清单保留 id + 标题：templateNodeEntries 可给出人类可读标题', () => {
  const flow = {
    nodes: [
      { id: 'start', type: 'start', title: '开始' },
      { id: 'prd', type: 'session', title: 'PRD 负责人', config: { subplan: { mode: 'declared', nodes: [{ id: 'draft', type: 'session', title: '起草子节点' }], edges: [] } } },
    ],
    edges: [],
  }
  const entries = clientExports.__templatePanel.templateNodeEntries(flow)
  const prd = entries.find((entry) => entry.node.id === 'prd')
  assert.ok(prd, '根节点存在')
  assert.equal(prd.node.title, 'PRD 负责人', '清单节点保留标题')
  assert.ok(entries.some((entry) => entry.node.id === 'draft' && entry.node.title === '起草子节点'), '子计划节点也带标题')
})
