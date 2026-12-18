// T-U14j-live（PR-01 回归，2026-12-17 17:36 用户反馈）：重载后版本角标正确（r2026-12-17b）但节点
// 仍无法拖动（运行记录与模板画布皆然）。
//
// 根因（Lead 定位，本文件行为级复现）：createNodeDragController 在**构造期**捕获 bindings 的
// getScale/onMove/onEnd 函数引用（`var onMove = typeof opts.onMove === 'function' ? ... : noop`）；
// 生产组件 TemplateGraph / Detail 的 FlowGraph 首渲染用 stub `{getScale:()=>1,onMove:()=>{},onEnd:()=>{}}`
// 构造 controller，之后每渲染才把 `nodeDragBindingsRef.current` 上的字段替换成最新渲染闭包——
// 构造期已捕获的 stub 永远是 no-op → 拖动无位移、无持久化。修复 = controller 改为调用时动态读取
// bindings 字段（对象引用稳定、字段可换）。测试盲区 = 既有用例一次性传完整 bindings，未覆盖
// 「先 stub 构造、后改字段」的生产形态。
//
// 红面口径（对 HEAD `cbcc454` 含 bug 旧码实跑）：本文件 4 例全部红——L1/L2/L3 直接命中根因；
// L4 的「字段删缺」半例在旧码同样红（构造期捕获不受构造后 delete 影响，被捕获的旧回调仍被调用）、
// 仅「bindings=null」半例旧码亦绿。修复后（动态读取）4/4 全绿。
import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

const TEST_DIR = path.dirname(fileURLToPath(import.meta.url))
const CLIENT_PATH = path.join(TEST_DIR, '..', 'client.js')
const clientSource = fs.readFileSync(CLIENT_PATH, 'utf8')

function loadClientExports(windowExtra) {
  const defs = []
  const fakeWindow = windowExtra !== null && windowExtra !== undefined ? windowExtra : {}
  fakeWindow.__ModuleLoader__ = { load(def) { defs.push(def) } }
  new Function('window', fs.readFileSync(CLIENT_PATH, 'utf8'))(fakeWindow)
  assert.equal(defs.length, 1)
  return defs[0].factory(() => null)
}

function pointerEvent(fields) {
  return Object.assign(
    { button: 0, pointerId: 1, currentTarget: { setPointerCapture() {} }, stopPropagation() {} },
    fields,
  )
}

// ===================== L：生产形态（stub 构造 → 每渲染换字段） =====================

test('L1 生产形态：stub 构造 controller → 替换 bindings 字段 → 拖动驱动最新回调与最新缩放（构造期捕获会把 stub 冻死 → 旧码必红）', () => {
  const tree = loadClientExports(null).__runTree
  // 首渲染：生产组件先用 stub 构造（TemplateGraph L7131-7139 / Detail FlowGraph L8491-8499 同款）。
  const bindings = {
    getScale: function () { return 1 },
    onMove: function () {},
    onEnd: function () {},
  }
  const ctrl = tree.createNodeDragController(bindings)
  // 后续渲染：组件把 ref 上的字段替换成最新渲染闭包（nodeDragBindingsRef.current.onMove = ...）。
  const moves = []
  const ends = []
  bindings.getScale = function () { return 2 }
  bindings.onMove = function (positionKey, nodePath, x, y) { moves.push({ positionKey, nodePath, x, y }) }
  bindings.onEnd = function (positionKey, nodePath, moved) { ends.push({ positionKey, nodePath, moved }) }
  const card = ctrl.cardProps('n0', '/', null, { x: 100, y: 40 })
  card.onPointerDown(pointerEvent({ clientX: 0, clientY: 0 }))
  card.onPointerMove(pointerEvent({ clientX: 20, clientY: 10, buttons: 1 }))
  // 位移 (+20,+10) / getScale=2 → (+10,+5)；起点 (100,40) → (110,45)。
  assert.deepEqual(moves, [{ positionKey: 'n0', nodePath: '/', x: 110, y: 45 }], '最新 onMove 收到按最新 getScale 换算的绝对坐标')
  card.onPointerUp(pointerEvent({}))
  assert.deepEqual(ends, [{ positionKey: 'n0', nodePath: '/', moved: true }], '最新 onEnd 收到 moved=true')
})

test('L2 拖动中途重渲染换绑定：pointerdown 之后替换 onMove/onEnd（字段级热替换），后续 move/end 走新回调', () => {
  const tree = loadClientExports(null).__runTree
  const bindings = {
    getScale: function () { return 1 },
    onMove: function () {},
    onEnd: function () {},
  }
  const ctrl = tree.createNodeDragController(bindings)
  const card = ctrl.cardProps('n0', '/', null, { x: 0, y: 0 })
  card.onPointerDown(pointerEvent({ clientX: 0, clientY: 0 }))
  // 拖动进行中组件重渲染（state 更新触发）：ref 字段被替换成新的渲染闭包。
  const moves = []
  const ends = []
  bindings.onMove = function (positionKey, nodePath, x, y) { moves.push({ positionKey, x, y }) }
  bindings.onEnd = function (positionKey, nodePath, moved) { ends.push(moved) }
  card.onPointerMove(pointerEvent({ clientX: 9, clientY: 0, buttons: 1 }))
  assert.deepEqual(moves, [{ positionKey: 'n0', x: 9, y: 0 }], '拖动中途换绑后 move 走新回调')
  card.onPointerUp(pointerEvent({}))
  assert.deepEqual(ends, [true], '拖动中途换绑后 end 走新回调')
})

test('L3 源码契约：controller 不再构造期捕获函数引用；两个生产组件站点都以稳定 ref 对象构造并每渲染替换字段', () => {
  // ① 构造期捕获写法已移除（旧码 L3224-3227 的三行 var 捕获即 bug 根因）。
  assert.equal(clientSource.includes('var onMove = typeof opts.onMove'), false, '构造期捕获 onMove 的写法已移除')
  assert.equal(clientSource.includes('var getScale = typeof opts.getScale'), false, '构造期捕获 getScale 的写法已移除')
  assert.equal(clientSource.includes('var onEnd = typeof opts.onEnd'), false, '构造期捕获 onEnd 的写法已移除')
  // ② 调用时动态读取存在。
  assert.ok(clientSource.includes("readBinding('getScale'"), 'track 动态读取 getScale')
  assert.ok(clientSource.includes("readBinding('onMove'"), 'track 动态读取 onMove')
  assert.ok(clientSource.includes("readBinding('onEnd'"), 'end 动态读取 onEnd')
  // ③ 两个生产站点（TemplateGraph ≈L7131-7147 / Detail FlowGraph ≈L8491-8507）：
  //    stub 首渲染建 ref 对象 → controller 以该 ref 对象构造 → 每渲染替换字段 → graphInter.nodeDrag 透传。
  assert.equal(
    clientSource.split('createNodeDragController(nodeDragBindingsRef.current)').length - 1,
    2,
    '两处生产站点都以稳定 ref 对象构造 controller（不是每次渲染新建对象/闭包）',
  )
  assert.equal(
    clientSource.split('nodeDragBindingsRef.current.onMove = function (positionKey, nodePath, x, y)').length - 1,
    2,
    '两处生产站点每渲染替换 onMove 字段',
  )
  assert.equal(
    clientSource.split('nodeDragBindingsRef.current.getScale = function').length - 1,
    2,
    '两处生产站点每渲染替换 getScale 字段（缩放取当次渲染值）',
  )
  assert.equal(
    clientSource.split('nodeDrag: nodeDragRef.current').length - 1,
    2,
    '两处生产站点把 controller 透传进 flowGraphView / subplanCanvasView',
  )
})

test('L4 防御护栏：bindings 为 null 或字段被删缺时动态读取回落缺省（scale 1 / no-op 回调），全程不抛错', () => {
  const tree = loadClientExports(null).__runTree
  // bindings = null：旧行为 = 缺省 scale 1 + no-op 回调；修复后动态读取同样回落。
  const ctrlNull = tree.createNodeDragController(null)
  const cardNull = ctrlNull.cardProps('n0', '/', null, { x: 0, y: 0 })
  cardNull.onPointerDown(pointerEvent({ clientX: 0, clientY: 0 }))
  cardNull.onPointerMove(pointerEvent({ clientX: 50, clientY: 0, buttons: 1 }))
  cardNull.onPointerUp(pointerEvent({}))
  // 走到 end 且不抛错（位移 50 / scale 1 → onMove 回落 no-op）。
  assert.equal(cardNull.style.cursor, 'grab', '收尾后视觉恢复（收尾链路完整）')
  // 字段中途删缺（非函数）：回落 no-op，不抛错。
  const bindings = {
    getScale: function () { return 1 },
    onMove: function () { throw new Error('不应被调用') },
    onEnd: function () { throw new Error('不应被调用') },
  }
  const ctrl = tree.createNodeDragController(bindings)
  const card = ctrl.cardProps('n1', '/', null, { x: 0, y: 0 })
  delete bindings.onMove
  delete bindings.onEnd
  card.onPointerDown(pointerEvent({ clientX: 0, clientY: 0 }))
  card.onPointerMove(pointerEvent({ clientX: 30, clientY: 0, buttons: 1 }))
  card.onPointerUp(pointerEvent({}))
  assert.equal(card.style.cursor, 'grab', '删缺字段时拖动收尾链路完整、不抛错')
})
