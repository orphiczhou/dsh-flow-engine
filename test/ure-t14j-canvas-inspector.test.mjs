// T-U14j（PR-01）：真机拖动补强 + 检查器内容自适应。只加不改：既有 ure-t14i / ure-t14h / ure-t14g
// 契约零触碰。红面口径（对 HEAD 4f04ea2 旧 client.js 实跑）：12 例中 9 红 3 绿——J-A7 镜像模式演示
// （模式可行性；生产接线由 J-A5 源码契约锁定，旧代码同样通过）、J-A4 点击抑制回归、J-B4 既有 t14g
// 契约守护三例按设计是护栏断言（旧代码亦绿，验证「本轮不破坏既有语义」），不计入红面；其余 9 例
// 锁定本轮新增行为与源码契约（window 兜底 / buttons 守卫 / 视觉态+跨层匹配键 / ref 镜像 / 版本角标 /
// autoHeightRows 宽度加权 / 只读块放宽），旧代码必红。
//
// 分组：
//  A 节点拖动补强：J-A1 window 级原生监听兜底（挂载/驱动/卸载）；J-A2 buttons===0 丢失恢复；
//    J-A3 拖动中视觉态（grabbing）；J-A4 点击抑制回归；J-A5 运行态 ref 镜像写源码契约；
//    J-A6 版本角标（真机自检新旧代码）；J-A7 运行态镜像模式演示（模式可行性；生产接线由 J-A5 锁）；
//    J-A8 兜底守卫（无 addEventListener 的 window 跳过，不抛错）。
//  B 检查器自适应：J-B1 autoHeightRows 纯函数（硬换行/软换行/钳制/防御）；
//    J-B2 模板面四处 textarea 自适应源码契约；J-B3 只读 pre 上限放宽 + 网格卡块独立高度；
//    J-B4 t14g 既有契约不受 B 改动影响（runPreErr 渲染形状 / textarea 占位符）。
import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

const TEST_DIR = path.dirname(fileURLToPath(import.meta.url))
const CLIENT_PATH = path.join(TEST_DIR, '..', 'client.js')
const clientSource = fs.readFileSync(CLIENT_PATH, 'utf8')

function makeFakeH() {
  return function h(tag, props) {
    const children = []
    for (let index = 2; index < arguments.length; index += 1) children.push(arguments[index])
    return { tag, props: props === null || props === undefined ? {} : props, children }
  }
}

/** 按需注入带 addEventListener 的 fake window（默认无——与既有 t14i 加载口径一致）。 */
function loadClientExports(windowExtra) {
  const source = fs.readFileSync(CLIENT_PATH, 'utf8')
  const defs = []
  const fakeWindow = windowExtra !== null && windowExtra !== undefined ? windowExtra : {}
  fakeWindow.__ModuleLoader__ = { load(def) { defs.push(def) } }
  new Function('window', source)(fakeWindow)
  assert.equal(defs.length, 1)
  return defs[0].factory(() => null)
}

function fakeMemoryStorage() {
  const map = new Map()
  return {
    getItem(key) { return map.has(key) ? map.get(key) : null },
    setItem(key, value) { map.set(String(key), String(value)) },
    removeItem(key) { map.delete(key) },
  }
}

const h = makeFakeH()
const BOX_W = 168
const BOX_H = 56

// ===================== A：节点拖动补强（真机链路） =====================

test('J-A1 window 级原生监听兜底：begin 挂 3 个 capture 监听，React 合成链失效时仍能驱动拖动并收尾卸载', () => {
  const attached = []
  const removed = []
  const win = {
    addEventListener(type, fn, capture) { attached.push({ type, fn, capture }) },
    removeEventListener(type, fn, capture) { removed.push({ type, fn, capture }) },
  }
  const tree = loadClientExports(win).__runTree
  const moves = []
  const ends = []
  const ctrl = tree.createNodeDragController({
    getScale: () => 1,
    onMove: (key, nodePath, x, y) => moves.push({ key, nodePath, x, y }),
    onEnd: (key, nodePath, moved) => ends.push(moved),
  })
  const card = ctrl.cardProps('n0', '/', null, { x: 100, y: 50 })
  card.onPointerDown({
    button: 0, pointerId: 7, clientX: 200, clientY: 100,
    currentTarget: { setPointerCapture() {} }, stopPropagation() {},
  })
  // begin 即挂 window 兜底：pointermove / pointerup / pointercancel，capture 阶段（旧代码无此项 → 红）
  assert.equal(attached.length, 3, 'begin 挂 3 个 window 监听')
  const types = attached.map((a) => a.type).sort()
  assert.deepEqual(types, ['pointercancel', 'pointermove', 'pointerup'], '三类事件齐全')
  for (const entry of attached) assert.equal(entry.capture, true, 'capture 阶段（先于 React 根监听）')

  // 模拟卡片上的合成 move/up 链失效（down 已成功、begin 已挂兜底）：卡片事件不再触发，只有 window 兜底收到事件。
  const moveEntry = attached.find((a) => a.type === 'pointermove')
  moveEntry.fn({ clientX: 240, clientY: 120, buttons: 1 }) // +40/+20 → 过 4px 阈值
  assert.equal(moves.length, 1, '兜底 move 驱动了一次 onMove')
  assert.equal(moves[0].key, 'n0')
  assert.equal(moves[0].x, 140, '绝对位置 = 起点 100 + 位移 40')
  assert.equal(moves[0].y, 70, '绝对位置 = 起点 50 + 位移 20')

  const upEntry = attached.find((a) => a.type === 'pointerup')
  upEntry.fn({})
  assert.deepEqual(ends, [true], '兜底 up 收尾并回调 onEnd(moved=true)')
  assert.equal(removed.length, 3, 'end 卸载全部 window 监听')
})

test('J-A2 buttons===0 丢失恢复：拖动中收到无按键的 move → 立即收尾，不留挂起态（后续 move 不再响应）', () => {
  const tree = loadClientExports(null).__runTree
  const moves = []
  const ends = []
  const ctrl = tree.createNodeDragController({
    getScale: () => 1,
    onMove: (key, nodePath, x, y) => moves.push({ x, y }),
    onEnd: (key, nodePath, moved) => ends.push(moved),
  })
  const card = ctrl.cardProps('n0', '/', null, { x: 0, y: 0 })
  card.onPointerDown({ button: 0, pointerId: 1, clientX: 10, clientY: 10, currentTarget: { setPointerCapture() {} }, stopPropagation() {} })
  card.onPointerMove({ clientX: 30, clientY: 10, buttons: 1 }) // 过阈值，进入拖动
  assert.equal(moves.length, 1, '正常拖动位移')
  // 左键已在别处释放（捕获丢失、up 未送达）：buttons===0 的 move 到达
  card.onPointerMove({ clientX: 40, clientY: 10, buttons: 0 })
  assert.deepEqual(ends, [true], 'buttons=0 → 立即 end（旧代码不 end → 红）')
  assert.equal(moves.length, 1, 'buttons=0 的位移不被采纳')
  // 挂起态已清：后续 move 静默（不再挂 onMove，也不抛错）
  card.onPointerMove({ clientX: 90, clientY: 10, buttons: 1 })
  assert.equal(moves.length, 1, '收尾后 move 空转')
})

test('J-A3 拖动中视觉态：grabbing 光标 + 下沉透明度（仅拖动中的那张卡）；空闲时保持 grab/pointer 合并语义', () => {
  const tree = loadClientExports(null).__runTree
  const ctrl = tree.createNodeDragController({ getScale: () => 1, onMove: () => {}, onEnd: () => {} })
  const card = ctrl.cardProps('n0', '/', null, { x: 0, y: 0 })
  assert.equal(card.style.cursor, 'grab', '空闲卡片 grab（无 base style 时）')

  card.onPointerDown({ button: 0, pointerId: 1, clientX: 0, clientY: 0, currentTarget: { setPointerCapture() {} }, stopPropagation() {} })
  card.onPointerMove({ clientX: 12, clientY: 0, buttons: 1 })
  const during = ctrl.cardProps('n0', '/', null, { x: 0, y: 0 })
  assert.equal(during.style.cursor, 'grabbing', '拖动中光标 grabbing（旧代码恒 grab → 红）')
  assert.equal(during.style.opacity, '0.85', '拖动中下沉透明度')
  const other = ctrl.cardProps('n1', '/', null, { x: 0, y: 0 })
  assert.equal(other.style.cursor, 'grab', '其它卡不受影响')
  // P2-2 回归：主图与子计划框共用同一 controller 时，跨层同名节点（主图 n0 vs 子计划层 n0）不得同时 grabbing——
  // 视觉匹配键 = path|nodeId（同构 manualPositionKey；旧代码按裸 key 匹配 → 此处 grabbing → 红）。
  const crossLayer = ctrl.cardProps('n0', '/arch', null, { x: 0, y: 0 })
  assert.equal(crossLayer.style.cursor, 'grab', '跨层同名节点不误染 grabbing（匹配键带层路径）')
  assert.equal(crossLayer.style.opacity, undefined, '跨层同名节点无透明度覆盖')
  card.onPointerUp({})
  const after = ctrl.cardProps('n0', '/', null, { x: 0, y: 0 })
  assert.equal(after.style.cursor, 'grab', '收尾后恢复')
  assert.equal(after.style.opacity, undefined, '收尾后无透明度覆盖')
})

test('J-A4 点击抑制回归：真实拖动后的首个 click 被吞；未拖动的 click 照常透传（不动既有语义）', () => {
  const tree = loadClientExports(null).__runTree
  const clicks = []
  const ctrl = tree.createNodeDragController({
    getScale: () => 1,
    onMove: () => {},
    onEnd: () => {},
  })
  const card = ctrl.cardProps('n0', '/', { onClick: () => clicks.push('n0') }, { x: 0, y: 0 })
  card.onPointerDown({ button: 0, pointerId: 1, clientX: 0, clientY: 0, currentTarget: { setPointerCapture() {} }, stopPropagation() {} })
  card.onPointerMove({ clientX: 9, clientY: 9, buttons: 1 })
  card.onPointerUp({})
  card.onClick({})
  assert.deepEqual(clicks, [], '拖动后的 click 被吞')
  // 未拖动（位移 < 4px）→ click 透传
  card.onPointerDown({ button: 0, pointerId: 2, clientX: 0, clientY: 0, currentTarget: { setPointerCapture() {} }, stopPropagation() {} })
  card.onPointerUp({})
  card.onClick({})
  assert.deepEqual(clicks, ['n0'], '纯点击透传')
})

test('J-A5 运行态 ref 镜像写源码契约：onEnd 写 runPositionsRef.current（不吃渲染闭包旧 state）', () => {
  assert.ok(clientSource.includes('runPositionsRef = React.useRef(null)'), 'ref 镜像声明存在')
  assert.ok(clientSource.includes('runPositionsRef.current = next'), 'onMove 同步镜像（setState 未 flush 也拿得到）')
  assert.ok(clientSource.includes('runLayoutStore.write(runPositionsRef.current)'), 'onEnd 写镜像值')
  assert.equal(clientSource.includes('runLayoutStore.write(runPositionsPair[0]'), false, '旧写法（闭包旧 state）已移除')
  // 切 run 恢复也走镜像
  assert.ok(clientSource.includes('runPositionsRef.current = restored'), 'run 切换重读同步镜像')
})

test('J-A6 版本角标：CLIENT_REV 已 bump，角标渲染含 rev 与刷新指引，模板/运行两处工具栏都带', () => {
  assert.ok(clientSource.includes("var CLIENT_REV = '2026-12-17d'"), 'CLIENT_REV bump 到 2026-12-17d（PR-03b 技能面板）')
  const tree = loadClientExports(null).__runTree
  const chip = tree.canvasRevChipNodes(h, { dim: {} })
  assert.equal(chip.tag, 'span')
  assert.ok(String(chip.children[0]).indexOf('面板 r2026-12-17') === 0, '角标文本含构建版本：' + chip.children[0])
  assert.ok(String(chip.props.title).indexOf('整页刷新') !== -1, 'title 带刷新指引')
  const all = clientSource.split('canvasRevChipNodes(h, styles)').length - 1
  const def = clientSource.includes('function canvasRevChipNodes(h, styles)') ? 1 : 0
  assert.equal(all - def, 2, '模板面 + 运行面两处工具栏都挂角标（找到 ' + (all - def) + ' 处调用）')
})

test('J-A7 运行态镜像模式演示（模式可行性；生产接线由 J-A5 源码契约锁定，本用例不区分新旧代码、不计入红面）', () => {
  const tree = loadClientExports(null).__runTree
  const storage = fakeMemoryStorage()
  const store = tree.createRunLayoutStore('R-j7', storage)
  // 演示 Detail 的镜像模式：onMove 只写镜像（React setState 未 flush、不重渲染），onEnd 写镜像。
  // 生产代码是否真按此接线由 J-A5 的源码契约断言锁定；本用例的 controller/store 均为测试自建对象。
  const mirror = {}
  const ctrl = tree.createNodeDragController({
    getScale: () => 1,
    onMove: (key, nodePath, x, y) => {
      mirror[tree.manualPositionKey(nodePath, key)] = { x: Math.round(x), y: Math.round(y) }
    },
    onEnd: () => { store.write(mirror) },
  })
  const card = ctrl.cardProps('n0', '/', null, { x: 10, y: 20 })
  card.onPointerDown({ button: 0, pointerId: 1, clientX: 0, clientY: 0, currentTarget: { setPointerCapture() {} }, stopPropagation() {} })
  card.onPointerMove({ clientX: 10, clientY: 0, buttons: 1 }) // → x=20
  card.onPointerMove({ clientX: 30, clientY: 0, buttons: 1 }) // → x=40（末次）
  card.onPointerUp({})
  const read = store.read()
  assert.deepEqual(read['|n0'], { x: 40, y: 20 }, '落盘为末次位移（x=40），不是拖前值')
  // 按 runId 隔离：另一 run 的 store 读不到
  const other = tree.createRunLayoutStore('R-other', storage).read()
  assert.equal(other === null || other['|n0'] === undefined, true, 'runId 隔离')
})

test('J-A8 兜底守卫：window 无 addEventListener（离线 fake）时跳过挂载，控制器行为不受影响', () => {
  // 默认 loadClientExports 的 fake window 无 addEventListener —— begin/track/end 全程不抛错。
  const tree = loadClientExports(null).__runTree
  const moves = []
  const ctrl = tree.createNodeDragController({ getScale: () => 1, onMove: (k, p, x, y) => moves.push(x), onEnd: () => {} })
  const card = ctrl.cardProps('n0', '/', null, { x: 0, y: 0 })
  card.onPointerDown({ button: 0, pointerId: 1, clientX: 0, clientY: 0, currentTarget: { setPointerCapture() {} }, stopPropagation() {} })
  card.onPointerMove({ clientX: 20, clientY: 0, buttons: 1 })
  card.onPointerUp({})
  assert.deepEqual(moves, [20], '无 window 环境下合成事件链照常驱动')
  // 源码守卫存在（防真实页面外抛）
  assert.ok(clientSource.includes('typeof window.addEventListener !== \'function\''), '挂载前守卫存在')
})

// ===================== B：检查器内容自适应 =====================

test('J-B1 autoHeightRows 纯函数：空/短文本取下限、硬换行计数、软换行估算、上限钳制、防御参数', () => {
  const tree = loadClientExports(null).__runTree
  const rows = tree.autoHeightRows
  assert.equal(rows(null, 3, 20), 3, 'null → 下限')
  assert.equal(rows(undefined, 3, 20), 3, 'undefined → 下限')
  assert.equal(rows('短文本', 3, 20), 3, '短文本 → 下限')
  assert.equal(rows('', 3, 20), 3, '空串 → 下限')
  assert.equal(rows('a\nb\nc\nd\ne\nf', 3, 20), 6, '硬换行 6 行')
  assert.equal(rows('x'.repeat(200), 3, 20), 5, '200 ASCII 单行 → 200 宽度单位 → ceil(200/40)=5 行软换行')
  assert.equal(
    rows('y'.repeat(70) + '\n' + 'y'.repeat(70) + '\n' + 'y'.repeat(70), 3, 20),
    6,
    '3 行 70 ASCII → 每行 ceil(70/40)=2 → 6',
  )
  assert.equal(rows('汉'.repeat(150), 3, 20), 8, '150 个汉字 → 300 宽度单位（每字 2 单位）→ ceil(300/40)=8')
  assert.equal(rows('汉'.repeat(20), 1, 20), 1, '20 个汉字 → 40 单位 → 恰好 1 行（容量边界，min=1 不钳）')
  assert.equal(rows('汉'.repeat(21), 1, 20), 2, '21 个汉字 → 42 单位 → 折 2 行（刚过容量边界）')
  assert.equal(rows('🙂'.repeat(30), 1, 20), 2, '30 emoji → 60 单位 → 2 行（代理对按 1 code point 计量）')
  assert.equal(rows(Array(11).join('\n'), 3, 8), 8, '11 空行 → 钳到上限 8')
  assert.equal(rows('a', 5, 2), 5, 'maxRows < minRows 防御 → 取 min')
  assert.equal(rows(12345, 3, 20), 3, '非字符串安全 String() 化')
})

test('J-B2 模板面 textarea 自适应源码契约：字段轨 / JSON 轨 / 高级组整节点 JSON / JSON 编辑器四处全接 autoHeightRows', () => {
  assert.ok(clientSource.includes('var promptRows = autoHeightRows('), '字段轨 rows 来自 autoHeightRows')
  assert.ok(
    clientSource.includes("Object.assign({}, styles.textarea, { maxHeight: '420px', overflowY: 'auto' })"),
    '字段轨超限内部滚动（maxHeight 420）',
  )
  assert.ok(clientSource.includes('rows: autoHeightRows(rowText, 3, 24)'), 'JSON 轨行数自适应（旧行为无 rows → 2 行）')
  assert.ok(clientSource.includes('rows: autoHeightRows(advancedJsonText, 8, 24)'), '高级组整节点 JSON 预览自适应')
  assert.ok(clientSource.includes('var advancedJsonText = templateJsonText('), '高级组文本单次求值（避免重复 stringify）')
  assert.ok(clientSource.includes('rows: autoHeightRows(nodeJson, 10, 30)'), 'JSON 轨编辑器自适应（最小 10 行）')
  assert.ok(
    clientSource.includes("maxHeight: '560px', overflowY: 'auto', margin: '10px 12px'"),
    'JSON 轨编辑器上限 560 + 内部滚动',
  )
  // autoHeightRows 已导出供离线断言
  assert.ok(clientSource.includes('autoHeightRows: autoHeightRows,'), '__runTree 导出')
})

test('J-B3 只读块与网格：runPre/runPreErr/通用 pre 上限 180→360；insGridProto 卡块独立高度（alignItems start）', () => {
  const count360 = clientSource.split("maxHeight: '360px'").length - 1
  assert.equal(count360, 3, 'runPre + runPreErr + 通用 pre（输出预览/事件载荷）三处上限 360px（找到 ' + count360 + ' 处）')
  assert.equal(clientSource.includes("maxHeight: '180px'"), false, '旧 180px 上限已全部替换')
  const gridSlice = clientSource.slice(
    clientSource.indexOf('insGridProto: {'),
    clientSource.indexOf('}', clientSource.indexOf('insGridProto: {')),
  )
  assert.ok(gridSlice.includes("alignItems: 'start'"), '网格卡块不等高拉伸（独立按内容）')
  // runPre/runPreErr 仍保持 overflow auto（不截断文字）
  assert.ok(clientSource.includes('maxHeight: \'360px\',\n          overflow: \'auto\',\n        },'), 'pre 超限滚动不隐藏')
})

test('J-B4 t14g 既有契约不受 B 改动影响：runPreErr 渲染形状 / textarea 占位符语义原样', () => {
  assert.match(
    clientSource,
    /textOf\(node\.errorMessage\) !== ''\s*\?\s*h\('pre', \{ style: styles\.runPreErr \}/,
    'errorMessage 有值才渲染（红边多行 pre）——t14g L669 同款正则',
  )
  assert.match(
    clientSource,
    /placeholder: inspectorRowHasValue\(row\.value\) \? '' : '（未设置）'/,
    'textarea 占位符——t14g L776 同款正则',
  )
  assert.match(
    clientSource,
    /inspectorPlaceholderNames\(groupRows\[inputIndex\]\.value\)/,
    'chips 数据源=输入组 textarea 值——t14g L635 同款正则',
  )
})
