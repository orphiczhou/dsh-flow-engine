// 2026-12-17 真机缺陷回归：流程图节点点击被视口 pointer capture 劫持。
// 根因：pointerdown 无条件 setPointerCapture(viewport) 会把后续 pointerup/click 重定向到视口 div，
// 内部 SVG 节点卡片 <g role="button" onClick> 永远收不到 click；用户只能退回文字速选列表。
// 修复契约：pointerdown 不捕获；pointermove 位移 <4px 视为点击候选不捕获；≥4px 才捕获并平移；
// pointerup 释放。覆盖 flowGraphView（模板/运行面主图）与 subplanCanvasView（子图画布）两个同源入口。
import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

const TEST_DIR = path.dirname(fileURLToPath(import.meta.url))
const CLIENT_PATH = path.join(TEST_DIR, '..', 'client.js')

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
  for (const child of node.children) walkTree(child, visit)
}

function findNode(tree, predicate) {
  let found = null
  walkTree(tree, (node) => {
    if (found === null && predicate(node)) found = node
  })
  return found
}

/** 视口拖拽目标：记录 pointer capture 调用与滚动位置。 */
function makePointerTarget() {
  return {
    scrollLeft: 0,
    scrollTop: 0,
    clientWidth: 800,
    captureCalls: [],
    releaseCalls: [],
    setPointerCapture(pointerId) {
      this.captureCalls.push(pointerId)
    },
    releasePointerCapture(pointerId) {
      this.releaseCalls.push(pointerId)
    },
    getBoundingClientRect() {
      return { left: 0, top: 0, width: 800, height: 500 }
    },
  }
}

function findViewport(tree) {
  return findNode(tree, (node) => {
    return node.tag === 'div' && node.props && typeof node.props.onPointerDown === 'function' && typeof node.props.onPointerMove === 'function'
  })
}

function makeInter(target, dragRef, extra) {
  return Object.assign(
    {
      setZoom() {},
      wrapRef: { current: target },
      dragRef: dragRef,
      focusPath: '',
      onFocus() {},
      onDrill() {},
    },
    extra,
  )
}

const exports = loadClientExports()
const runTree = exports.__runTree
const h = makeFakeH()

function flowView() {
  return {
    runId: 'R-T14H-CLICK',
    engineFace: 'flow',
    status: 'succeeded',
    nodes: [
      { id: 'a', type: 'session', status: 'succeeded', attempts: 1 },
      { id: 'b', type: 'end', status: 'succeeded', attempts: 1 },
    ],
    edges: [{ from: 'a', to: 'b', selected: true }],
  }
}

function dagSubplanView() {
  return {
    runId: 'R-T14H-CLICK-DAG',
    engineFace: 'dag',
    status: 'succeeded',
    nodes: [
      { id: 'start', label: 'start' },
      { id: 'lead', label: 'lead' },
      { id: 'end', label: 'end' },
    ],
    edges: [
      { from: 'start', to: 'lead' },
      { from: 'lead', to: 'end' },
    ],
    subplans: [
      {
        planId: 'lead#1',
        parentPath: '/',
        parentNodeId: 'lead',
        path: '/lead',
        status: 'succeeded',
        attempt: 1,
        nodes: [
          { id: 'c1', label: 'c1' },
          { id: 'c2', label: 'c2' },
        ],
        edges: [{ from: 'c1', to: 'c2' }],
      },
    ],
  }
}

/**
 * 模拟真实指针序列并断言契约：pointerdown 不捕获；2px 微动不捕获；
 * 10px 拖动才捕获并滚动；pointerup 释放。
 */
function assertDeferredCapture(viewport, target, dragRef) {
  viewport.props.onPointerDown({
    button: 0,
    clientX: 100,
    clientY: 100,
    pointerId: 7,
    currentTarget: target,
  })
  assert.equal(target.captureCalls.length, 0, 'pointerdown 不得调用 setPointerCapture（否则节点 click 被视口劫持）')
  assert.ok(dragRef.current !== null, 'pointerdown 仍记录起点以支持拖拽')

  viewport.props.onPointerMove({
    clientX: 102,
    clientY: 101,
    pointerId: 7,
    currentTarget: target,
  })
  assert.equal(target.captureCalls.length, 0, '<4px 微动仍属点击，不得捕获')
  assert.equal(target.scrollLeft, 0, '<4px 微动不滚动')
  assert.equal(target.scrollTop, 0, '<4px 微动不滚动')

  viewport.props.onPointerMove({
    clientX: 80,
    clientY: 90,
    pointerId: 7,
    currentTarget: target,
  })
  assert.deepEqual(target.captureCalls, [7], '确认拖拽（≥4px）后才捕获指针')
  assert.equal(target.scrollLeft, 20, '拖拽横向平移量正确')
  assert.equal(target.scrollTop, 10, '拖拽纵向平移量正确')

  viewport.props.onPointerUp({ pointerId: 7, currentTarget: target })
  assert.deepEqual(target.releaseCalls, [7], 'pointerup 释放捕获')
  assert.equal(dragRef.current, null, 'pointerup 清零拖拽状态')
}

test('H1 flowGraphView 主图：pointerdown 不抢 pointer capture；拖拽 ≥4px 才捕获；节点卡片 click 回调可用', () => {
  const target = makePointerTarget()
  const dragRef = { current: null }
  const clicks = []
  const tree = runTree.flowGraphView(flowView(), 1, h, {}, makeInter(target, dragRef, {
    onNodeClick(nodeId, nodePath) {
      clicks.push([nodeId, nodePath])
    },
  }))
  const viewport = findViewport(tree)
  assert.ok(viewport, '主图应渲染带拖拽 handler 的视口 div')
  assertDeferredCapture(viewport, target, dragRef)

  // click 候选：pointerdown 后无拖动，pointerup，然后卡片 click 必须能到达 onNodeClick。
  viewport.props.onPointerDown({ button: 0, clientX: 50, clientY: 50, pointerId: 7, currentTarget: target })
  viewport.props.onPointerUp({ pointerId: 7, currentTarget: target })
  const card = findNode(tree, (node) => node.tag === 'g' && node.props && node.props.role === 'button' && node.props['aria-label'] === '查看节点属性')
  assert.ok(card, '节点卡片 <g role=button aria-label=查看节点属性> 应存在')
  assert.equal(typeof card.props.onClick, 'function')
  card.props.onClick()
  assert.deepEqual(clicks, [['a', '/']], '点击第一张卡片应回调 onNodeClick(a, /)')
})

test('H2 subplanCanvasView 子图画布（dag 子计划）：同一修复契约生效（不提前捕获）', () => {
  const target = makePointerTarget()
  const dragRef = { current: null }
  const clicks = []
  const tree = runTree.subplanCanvasView(dagSubplanView(), 1, h, {}, makeInter(target, dragRef, {
    onNodeClick(nodeId, nodePath) {
      clicks.push([nodeId, nodePath])
    },
  }))
  const viewport = findViewport(tree)
  assert.ok(viewport, '子图画布应渲染带拖拽 handler 的视口 div')
  assertDeferredCapture(viewport, target, dragRef)

  const card = findNode(tree, (node) => node.tag === 'g' && node.props && node.props.role === 'button' && node.props['aria-label'] === '查看节点属性')
  assert.ok(card, '子图画布根层节点卡片应可点击')
  card.props.onClick()
  assert.deepEqual(clicks, [['start', '/']], '子图画布根层卡片 click 应回调 onNodeClick(start, /)')
})

test('H3 两处拖拽 handler 的源码契约：pointerdown 不再无条件 setPointerCapture，捕获移到 pointermove（≥4px）', () => {
  const source = fs.readFileSync(CLIENT_PATH, 'utf8')
  const flowStart = source.indexOf('function flowGraphView(')
  const flowEnd = source.indexOf('function templateFlowView(')
  assert.ok(flowStart >= 0 && flowEnd > flowStart, 'flowGraphView 函数边界存在')
  const flowSlice = source.slice(flowStart, flowEnd)
  const subStart = source.indexOf('function subplanCanvasView(')
  const subEnd = source.indexOf('function createRuntime(')
  assert.ok(subStart >= 0 && subEnd > subStart, 'subplanCanvasView 函数边界存在')
  const subSlice = source.slice(subStart, subEnd)
  for (const [label, slice] of [['flowGraphView', flowSlice], ['subplanCanvasView', subSlice]]) {
    assert.ok(slice.includes('moved: false'), label + ' pointerdown 记录 moved:false')
    const downStart = slice.indexOf('function onPointerDown(event)')
    const moveStart = slice.indexOf('function onPointerMove(event)', downStart)
    const upStart = slice.indexOf('function onPointerUp(event)', moveStart)
    assert.ok(downStart >= 0 && moveStart > downStart && upStart > moveStart, label + ' 三个 handler 顺序存在')
    const downBody = slice.slice(downStart, moveStart)
    assert.equal(downBody.includes('setPointerCapture('), false, label + ' pointerdown 不得调用 setPointerCapture')
    const moveBody = slice.slice(moveStart, upStart)
    assert.ok(moveBody.includes('setPointerCapture('), label + ' pointermove 确认拖拽后捕获')
    assert.ok(moveBody.includes('Math.abs(dx) < 4 && Math.abs(dy) < 4'), label + ' 拖拽阈值 4px')
  }
})
