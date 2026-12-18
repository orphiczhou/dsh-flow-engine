// T-U14i（D-16）：URE 面板画布交互改造——蛇形换带边端口路由 / 节点手动拖动与自动保存 /
// 画布窗口分隔条 / 上下-左右布局切换。本文件只加不改：既有 ure-t14h-* / ure-tu14c-* 契约零触碰。
// E4 事件级：无 jsdom，用 fake h + 合成 pointer 事件直接驱动真实控制器与 graphElements 卡片 props。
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

function fakeMemoryStorage() {
  const map = new Map()
  return {
    getItem(key) { return map.has(key) ? map.get(key) : null },
    setItem(key, value) { map.set(String(key), String(value)) },
    removeItem(key) { map.delete(key) },
    _dump() { return map },
  }
}

const exports = loadClientExports()
const runTree = exports.__runTree
const h = makeFakeH()

const BOX_W = 168
const BOX_H = 56

function chainView(count) {
  const nodes = []
  const edges = []
  for (let i = 0; i < count; i += 1) {
    nodes.push({ id: 'n' + i, type: i === 0 ? 'start' : i === count - 1 ? 'end' : 'session' })
    if (i > 0) edges.push({ from: 'n' + (i - 1), to: 'n' + i })
  }
  return { nodes, edges }
}

/** 从 graphElements 输出里按 key 捉边 path（d 属性）。 */
function edgePathOf(graph, key) {
  const node = findNode({ children: graph.children }, (n) => n.tag === 'path' && n.props && n.props.key === key)
  return node === null ? null : node.props.d
}

// ===================== E1：8 层蛇形换带布局的边端口路由（A） =====================

test('E1-a selectEdgeRoute：四端口选择（drop/reverse/forward）纯函数闭集', () => {
  // 纵向跨带且水平重叠（|dx 中心| < 0.55 boxW）→ 源底 → 目标顶
  assert.equal(runTree.selectEdgeRoute({ x: 0, y: 0 }, { x: 10, y: 300 }, BOX_W, BOX_H, true), 'drop')
  assert.equal(runTree.selectEdgeRoute({ x: 0, y: 0 }, { x: 90, y: 300 }, BOX_W, BOX_H, true), 'drop')
  // 奇数反向带：目标完全在源左侧 → 源左 → 目标右
  assert.equal(runTree.selectEdgeRoute({ x: 500, y: 0 }, { x: 0, y: 0 }, BOX_W, BOX_H, true), 'reverse')
  // 同层正向 → 源右 → 目标左
  assert.equal(runTree.selectEdgeRoute({ x: 0, y: 0 }, { x: 500, y: 0 }, BOX_W, BOX_H, true), 'forward')
  // 跨带但水平不重叠且目标在右侧 → 仍 forward（不硬造竖边）
  assert.equal(runTree.selectEdgeRoute({ x: 0, y: 0 }, { x: 500, y: 300 }, BOX_W, BOX_H, true), 'forward')
  // 非换带图（wrapped=false）恒 forward（ure-tu14c 黄金路径逐字节不变的前提）
  assert.equal(runTree.selectEdgeRoute({ x: 500, y: 0 }, { x: 0, y: 0 }, BOX_W, BOX_H, false), 'forward')
  assert.equal(runTree.selectEdgeRoute({ x: 0, y: 0 }, { x: 10, y: 300 }, BOX_W, BOX_H, false), 'forward')
  // 容错：空坐标不抛
  assert.equal(runTree.selectEdgeRoute(null, null, BOX_W, BOX_H, true), 'forward')
})

test('E1-b layoutPositions 8 层蛇形：带内 x 走向交替（偶数带左→右、奇数带右→左）', () => {
  const view = chainView(8)
  const placed = runTree.layoutPositions(view.nodes, view.edges)
  assert.equal(placed.wrapped, true, '8 层（>3 列/带）触发换带')
  const p = placed.positions
  // band0（levels 0..2）：x 递增
  assert.ok(p.n0.x < p.n1.x && p.n1.x < p.n2.x, 'band0 左→右')
  // band1（levels 3..5）：x 递减（反向带）
  assert.ok(p.n3.x > p.n4.x && p.n4.x > p.n5.x, 'band1 右→左（反向带）')
  // band2（levels 6..7）：x 递增
  assert.ok(p.n6.x < p.n7.x, 'band2 左→右')
  // 带间纵向错层：跨带目标在源下方（跨带边具备 drop 条件）
  assert.ok(p.n3.y > p.n2.y + BOX_H, 'band1 顶在 band0 底之下')
})

test('E1-c graphElements 换带边：反向带边 = 源左端口→目标右端口；跨带重叠 = 源底→目标顶；与旧默认不同', () => {
  const view = chainView(8)
  const placed = runTree.layoutPositions(view.nodes, view.edges)
  const p = placed.positions
  const graph = runTree.graphElements(view.nodes, view.edges, { zoom: 1 }, h)

  // 跨带 + 水平重叠（n2→n3 同 slot）：源底边中点 → 目标顶边中点（箭头 marker 落目标顶端口，切线竖直）
  const dropD = edgePathOf(graph, 'e-n2-n3')
  assert.ok(dropD, '跨带边存在')
  const dropStart = 'M' + (p.n2.x + BOX_W / 2) + ' ' + (p.n2.y + BOX_H)
  assert.ok(dropD.indexOf(dropStart) === 0, '跨带边起点 = 源底边中点：' + dropD.slice(0, 40))
  assert.ok(
    dropD.endsWith(' ' + (p.n3.x + BOX_W / 2) + ' ' + (p.n3.y - 8)),
    '跨带边终点 = 目标顶边中点（-8px 箭头留位）',
  )

  // 反向带（n3→n4 目标在源左侧）：源左缘中点 → 目标右缘中点
  const revD = edgePathOf(graph, 'e-n3-n4')
  assert.ok(revD, '反向带边存在')
  const revStart = 'M' + p.n3.x + ' ' + (p.n3.y + BOX_H / 2)
  assert.ok(revD.indexOf(revStart) === 0, '反向带边起点 = 源左端口：' + revD.slice(0, 40))
  assert.ok(
    revD.endsWith(' ' + (p.n4.x + BOX_W + 8) + ' ' + (p.n4.y + BOX_H / 2)),
    '反向带边终点 = 目标右端口（+8px 箭头留位）',
  )

  // 同层正向（n0→n1）：源右 → 目标左（旧几何保持）
  const fwdD = edgePathOf(graph, 'e-n0-n1')
  const fwdStart = 'M' + (p.n0.x + BOX_W) + ' ' + (p.n0.y + BOX_H / 2)
  assert.ok(fwdD.indexOf(fwdStart) === 0, '正向边起点 = 源右端口')
  assert.ok(fwdD.endsWith(' ' + (p.n1.x - 8) + ' ' + (p.n1.y + BOX_H / 2)), '正向边终点 = 目标左端口')

  // 与旧默认不同：同一对坐标下 drop 路由 ≠ forward 旧默认路由（证明换带专用路由确实接管）
  const forwardDefault = runTree.edgeRoutePath('forward', p.n2, p.n3, BOX_W, BOX_H, 0)
  const dropRoute = runTree.edgeRoutePath('drop', p.n2, p.n3, BOX_W, BOX_H, 0)
  assert.notEqual(dropRoute.d, forwardDefault.d, 'drop 路由与 forward 旧默认不同')
  assert.equal(dropRoute.d, dropD, 'graphElements 实际 d = edgeRoutePath(drop) 的输出（统一 helper 主/子图共用）')

  // 切线与端口法向一致：drop 控制点在起下方/终点上方；reverse 控制点在源左/目标右
  const dropGeom = runTree.edgeRoutePath('drop', p.n2, p.n3, BOX_W, BOX_H, 0)
  assert.ok(dropGeom.c1y > dropGeom.y1, 'drop 起点切线竖直向下')
  assert.ok(dropGeom.c2y < dropGeom.y2, 'drop 终点切线竖直向上（对准目标顶端口）')
  const revGeom = runTree.edgeRoutePath('reverse', p.n3, p.n4, BOX_W, BOX_H, 0)
  assert.ok(revGeom.c1x < revGeom.x1, 'reverse 起点切线水平向左')
  assert.ok(revGeom.c2x > revGeom.x2, 'reverse 终点切线水平向右（对准目标右端口）')
})

// ===================== E2：手动位置叠加 + 模板自动保存 + 运行态 localStorage（B） =====================

test('E2-a manualPositionKey / applyManualPositions：path|nodeId 键 + 本层过滤 + 画布扩张 + 负值钳制', () => {
  assert.equal(runTree.manualPositionKey('/', 'a'), '|a')
  assert.equal(runTree.manualPositionKey('', 'a'), '|a')
  assert.equal(runTree.manualPositionKey('/arch', 'n1'), '/arch|n1')

  const view = chainView(4)
  const placed = runTree.layoutPositions(view.nodes, view.edges)
  const auto = placed.positions
  const next = runTree.applyManualPositions(placed, { '|n0': { x: 600, y: 400 } }, '/', null)
  assert.deepEqual(next.positions.n0, { x: 600, y: 400 }, '手动位置覆盖 n0')
  assert.deepEqual(next.positions.n1, auto.n1, '未手动节点保持自动位置')
  assert.ok(next.graphW >= 600 + BOX_W + 24, '画布宽度随手动最右扩张（padX*2 + boxW）')
  assert.ok(next.graphH >= 400 + BOX_H + 24, '画布高度随手动最下扩张')
  assert.equal(next.wrapped, placed.wrapped, '换带标记透传（边路由语义不变）')

  // 非本层键忽略（'/arch|n1' 不落在根层）
  const scoped = runTree.applyManualPositions(placed, { '/arch|n1': { x: 900, y: 900 } }, '/', null)
  assert.deepEqual(scoped.positions.n1, auto.n1, '其它层的手动键不误伤本层')
  assert.equal(scoped.graphW, placed.graphW, '无命中 → 尺寸不变')

  // 负值钳 0 / 非法值忽略 / null 原样返回
  const clamped = runTree.applyManualPositions(placed, { '|n0': { x: -50, y: 0 } }, '/', null)
  assert.equal(clamped.positions.n0.x, 0, '负 x 钳 0')
  const invalid = runTree.applyManualPositions(placed, { '|n0': { y: 0 } }, '/', null)
  assert.deepEqual(invalid.positions.n0, auto.n0, '缺 x 的手动值忽略')
  assert.equal(runTree.applyManualPositions(placed, null, '/', null), placed, 'manual=null 原样返回')
})

test('E2-b graphElements + nodeDrag：卡片吃手动位置、带 pointer 事件、拖动即时重算连线坐标', () => {
  const view = chainView(3)
  const moves = []
  const ctrl = runTree.createNodeDragController({
    getScale: () => 1,
    onMove: (key, nodePath, x, y) => moves.push({ key, nodePath, x, y }),
    onEnd: () => {},
  })
  const graph = runTree.graphElements(
    view.nodes,
    view.edges,
    { zoom: 1, manualPositions: { '|n0': { x: 600, y: 400 } }, nodeDrag: ctrl },
    h,
  )
  const card = findNode({ children: graph.children }, (n) => n.tag === 'g' && n.props && n.props.key === 'n-n0')
  assert.ok(card, 'n0 卡片存在')
  assert.equal(typeof card.props.onPointerDown, 'function', '卡片带 onPointerDown（拖动入口）')
  assert.equal(typeof card.props.onPointerMove, 'function', '卡片带 onPointerMove')
  assert.equal(typeof card.props.onPointerUp, 'function', '卡片带 onPointerUp')
  const rect = findNode(card, (n) => n.tag === 'rect')
  assert.equal(rect.props.x, 600, '卡片 rect 落在手动 x=600')
  assert.ok(graph.graphW >= 600 + BOX_W + 24, '画布宽度吃手动扩张')

  // 事件级：从手动起点拖 30px → onMove 收到 630（绝对位置 = 起点 + 位移）
  const stopped = { count: 0 }
  const captured = []
  const target = { setPointerCapture(pid) { captured.push(pid) } }
  const ev = (x, y) => ({ clientX: x, clientY: y, button: 0, pointerId: 5, currentTarget: target, stopPropagation() { stopped.count += 1 } })
  card.props.onPointerDown(ev(100, 100))
  assert.deepEqual(captured, [5], '卡片 pointerdown 立即捕获指针（不打断视口延迟捕获契约）')
  assert.equal(stopped.count, 1, 'pointerdown 阻断冒泡（画布平移 handler 不触发）')
  card.props.onPointerMove(ev(103, 101))
  assert.equal(moves.length, 0, '位移 <4px 不算拖动')
  card.props.onPointerMove(ev(130, 100))
  assert.deepEqual(moves, [{ key: 'n0', nodePath: '/', x: 630, y: 400 }], '≥4px 触发 onMove（630 = 600 + 30/缩放1）')
  card.props.onPointerUp(ev(130, 100))
  // 换 getScale=2：位移除以缩放
  const ctrl2 = runTree.createNodeDragController({
    getScale: () => 2,
    onMove: (key, nodePath, x, y) => moves.push({ key, nodePath, x, y }),
    onEnd: () => {},
  })
  const card2 = ctrl2.cardProps('n0', '/', null, { x: 10, y: 20 })
  card2.onPointerDown(ev(0, 0))
  card2.onPointerMove(ev(30, 0))
  assert.equal(moves[moves.length - 1].x, 25, '缩放 2 下位移减半（30/2 + 10）')
})

test('E2-c createLayoutAutosave：600ms 防抖（重置计时）/ 到点保存 / cancel 静默', () => {
  let saved = 0
  let queued = null
  const cleared = []
  const autosave = runTree.createLayoutAutosave({
    delay: 600,
    save: () => { saved += 1 },
    setTimeout: (fn, ms) => { queued = { fn, ms }; return 7 },
    clearTimeout: (id) => { cleared.push(id); queued = null },
  })
  autosave.schedule()
  assert.equal(saved, 0, '调度不立即保存')
  assert.equal(queued.ms, 600, '600ms 防抖')
  autosave.schedule()
  assert.deepEqual(cleared, [7], '连拖重置计时（清旧计时）')
  const fire = queued.fn
  fire()
  assert.equal(saved, 1, '到点保存一次')
  autosave.cancel()
  assert.equal(saved, 1, 'cancel 不再保存')
})

test('E2-d createRunLayoutStore：runId 键隔离 / 取整持久化 / 无 storage 降级内存 / 坏 JSON 容错', () => {
  assert.equal(runTree.runLayoutStorageKey('R1'), 'flow-panel:canvas-layout:run:R1', '键含 runId')
  const storage = fakeMemoryStorage()
  const storeA = runTree.createRunLayoutStore('R1', storage)
  assert.equal(storeA.write({ '|n0': { x: 10.6, y: 20.2 } }), true, '写成功')
  assert.deepEqual(storeA.read(), { '|n0': { x: 11, y: 20 } }, '读回取整（10.6→11）')
  const storeB = runTree.createRunLayoutStore('R2', storage)
  assert.equal(storeB.read(), null, 'R2 读不到 R1 的位置（runId 隔离）')
  storeB.write({ '|n0': { x: 1, y: 2 } })
  assert.deepEqual(storeA.read(), { '|n0': { x: 11, y: 20 } }, 'R2 写入不影响 R1')
  storeA.clear()
  assert.equal(storeA.read(), null, 'clear 后读空')

  // 无 storage：静默降级（不抛、write false、read null——内存态由调用方 React state 承载）
  const memoryOnly = runTree.createRunLayoutStore('R1', null)
  assert.equal(memoryOnly.write({ '|n0': { x: 1, y: 1 } }), false)
  assert.equal(memoryOnly.read(), null)
  memoryOnly.clear()

  // 坏 JSON / 非对象 / 数组容错
  const broken = fakeMemoryStorage()
  broken.setItem('flow-panel:canvas-layout:run:R9', 'not-json')
  assert.equal(runTree.createRunLayoutStore('R9', broken).read(), null, '坏 JSON → null')
  broken.setItem('flow-panel:canvas-layout:run:R9', '[1,2]')
  assert.equal(runTree.createRunLayoutStore('R9', broken).read(), null, '数组顶层数据 → null')
  broken.setItem('flow-panel:canvas-layout:run:R9', JSON.stringify({ '|a': { x: 1 } }))
  assert.deepEqual(runTree.createRunLayoutStore('R9', broken).read(), {}, '缺 y 的条目被剔除（保留空对象）')
})

test('E2-e 模板自动保存源码契约：flowDraft.layout.positions / 防抖 / PUT 走既有通道 / 重置按钮', () => {
  // 位置写 flow.layout.positions（path|nodeId 稳定键，取整）
  assert.match(clientSource, /next\.layout\.positions\[positionKey\] = \{ x: Math\.round\(x\), y: Math\.round\(y\) \}/)
  // 防抖 600ms + trackTimer 登记（面板卸载统一清理）
  assert.match(clientSource, /delay: 600/)
  assert.match(clientSource, /setTimeout: function \(fn, ms\) \{ return trackTimer\(setTimeout\(fn, ms\)\) \}/)
  // PUT 走既有模板保存通道（jsonSend + TEMPLATES_PATH/<id>），不新增请求面
  assert.match(
    clientSource,
    /jsonSend\(TEMPLATES_PATH \+ '\/' \+ encodeURIComponent\(String\(bundle\.template\.id\)\), 'PUT', \{/,
  )
  // 失败标未保存（warn 文案），不丢位置（草稿保留）
  assert.match(clientSource, /布局自动保存失败：/)
  assert.match(clientSource, /（节点位置保留在草稿，可手动「保存模板」）/)
  // 重置布局小按钮 + 清空 positions + 安排自动保存
  assert.match(clientSource, /'重置布局'/)
  assert.match(clientSource, /清除手动拖动的节点位置，恢复自动布局（并自动保存）/)
  assert.match(clientSource, /next\.layout\.positions = \{\}/)
  // 拖动结束 → schedule（防抖入口被接线）
  assert.match(clientSource, /handleTemplateNodeDragEnd\(\)/)
  // P0-1（t14i-review2）：写侧组合 `path|nodeId` 稳定键——控制器出参是裸 nodeId，
  // 读侧 applyManualPositions 只认带层前缀键（裸键拖动无位移、跨层同名节点互踩）。
  assert.match(clientSource, /setNodeCanvasPosition\(manualPositionKey\(nodePath, positionKey\), x, y\)/)
  // P1-1（t14i-review2）：模板切换取消未到点的防抖自动保存（pending 计时不得在新模板上落 PUT）。
  // 注：cancel 是独立语句——既有 t14g G13 锁的单语句 `if (prevKey !== templateKey) subplanFocusPair[1]('')` 字面量不动。
  assert.match(
    clientSource,
    /if \(prevKey !== templateKey && layoutSaveRef\.current !== null\) layoutSaveRef\.current\.cancel\(\)/,
  )
  // 安全红线不回归：全文件仍然恰 1 处 method: 'POST'（新建模板）；无 innerHTML / eval
  assert.equal(clientSource.split("method: 'POST'").length - 1, 1, '恰 1 处 POST 字面量（安全门 G9 语义）')
  assert.equal(clientSource.indexOf('innerHTML'), -1, '无 innerHTML')
})

test('E2-f 运行态 localStorage 契约（源码级）：journal 只读、不写后端、不新增 POST', () => {
  const detailStart = clientSource.indexOf('function Detail(')
  const detailSlice = clientSource.slice(detailStart, clientSource.indexOf('function Panel()'))
  // Detail 只把位置写进 runLayoutStore（localStorage 按 runId 隔离），不触碰 journal / 新增请求
  // Lead 2026-12-17 批准（PR-01/T-U14j）：运行态写侧由闭包旧 state 改为 ref 镜像（runPositionsRef.current），
  // 契约本意不变（仅写 localStorage、不碰 journal）；E2-f 此处同步内部变量名。
  assert.match(clientSource, /runLayoutStore\.write\(runPositionsRef\.current\)/)
  assert.match(clientSource, /var runLayoutStore = createRunLayoutStore\(runIdText, safePanelStorage\(\)\)/)
  // 切换 run 重读（runId 隔离的读通道）
  assert.match(clientSource, /createRunLayoutStore\(run === null \? '' : String\(run\.runId\), safePanelStorage\(\)\)\.read\(\)/)
  // 拖动即时连线更新：onNodeDragMove 写 React state → 重渲染重算相连边（事件级见 E4）
  assert.match(clientSource, /onNodeDragMove: function \(positionKey, nodePath, x, y\) \{[\s\S]{0,400}runPositionsPair\[1\]\(next\)/)
  // P0-1（t14i-review2）：运行态写侧同样组合 `path|nodeId` 稳定键（与读侧 applyManualPositions 对称）。
  assert.match(
    detailSlice,
    /next\[manualPositionKey\(nodePath, positionKey\)\] = \{ x: Math\.round\(x\), y: Math\.round\(y\) \}/,
  )
  // 不给运行态加「写模板 layout」通道（模板 saveLayoutNow 只在 TemplateDetail）
  assert.equal(detailSlice.indexOf('saveLayoutNow'), -1, '运行详情不落模板自动保存')
})

test('E2-g 拖动键闭环（P0-1 回归）：onMove 出参 → manualPositionKey 组合 → applyManualPositions 命中本层不串层', () => {
  const view = chainView(3)
  const placed = runTree.layoutPositions(view.nodes, view.edges)

  // 写侧模拟（TemplateDetail / Detail 同一组合通道）：根层拖 n1 → 键 '|n1'
  const rootWritten = {}
  rootWritten[runTree.manualPositionKey('/', 'n1')] = { x: 520, y: 96 }
  assert.deepEqual(
    runTree.applyManualPositions(placed, rootWritten, '/', null).positions.n1,
    { x: 520, y: 96 },
    '根层组合键命中本层',
  )

  // 子计划层 '/arch' 拖同名节点 n1 → 键 '/arch|n1'：子层命中、根层自动位置不受影响（不互踩）
  const archWritten = {}
  archWritten[runTree.manualPositionKey('/arch', 'n1')] = { x: 64, y: 48 }
  assert.deepEqual(
    runTree.applyManualPositions(placed, archWritten, '/arch', null).positions.n1,
    { x: 64, y: 48 },
    '子计划层组合键命中',
  )
  assert.deepEqual(
    runTree.applyManualPositions(placed, archWritten, '/', null).positions.n1,
    placed.positions.n1,
    '跨层键不误伤根层自动位置',
  )
  // 裸键（修复前的错误写法）读侧不认：拖动位移不生效（负对照，锁死读侧语义）
  assert.deepEqual(
    runTree.applyManualPositions(placed, { n1: { x: 999, y: 999 } }, '/', null).positions.n1,
    placed.positions.n1,
    '裸键不进读侧（防止写侧退化回裸 nodeId）',
  )

  // 事件级闭环：真实 createNodeDragController.onMove 出参（裸 nodeId + nodePath）→ 写侧组合 → 读回命中
  const written = {}
  const ctrl = runTree.createNodeDragController({
    getScale: () => 1,
    onMove: (key, nodePath, x, y) => {
      written[runTree.manualPositionKey(nodePath, key)] = { x: Math.round(x), y: Math.round(y) }
    },
    onEnd: () => {},
  })
  const target = { setPointerCapture() {} }
  const ev = (x, y) => ({ clientX: x, clientY: y, button: 0, pointerId: 5, currentTarget: target, stopPropagation() {} })
  const card = ctrl.cardProps('n1', '/arch', null, placed.positions.n1)
  card.onPointerDown(ev(100, 100))
  card.onPointerMove(ev(160, 140))
  card.onPointerUp(ev(160, 140))
  assert.deepEqual(
    written['/arch|n1'],
    { x: placed.positions.n1.x + 60, y: placed.positions.n1.y + 40 },
    '控制器出参经写侧组合写入稳定键',
  )
  assert.deepEqual(
    runTree.applyManualPositions(placed, written, '/arch', null).positions.n1,
    { x: placed.positions.n1.x + 60, y: placed.positions.n1.y + 40 },
    '组合后读回命中（拖动位移端到端生效）',
  )
})

// ===================== E3：布局方向切换 + 分隔尺寸钳制 + 既有 H1–H3 契约不破（C/D） =====================

test('E3-a 画布布局方向偏好：缺省上下 / 读写持久化 / 非法值回退 / 无 storage 降级', () => {
  assert.equal(runTree.readCanvasLayoutPref(null), 'vertical', '无 storage → 默认上下')
  const storage = fakeMemoryStorage()
  assert.equal(runTree.readCanvasLayoutPref(storage), 'vertical', '未写过 → 默认上下')
  storage.setItem('flow-panel:canvas-layout-dir', 'horizontal')
  assert.equal(runTree.readCanvasLayoutPref(storage), 'horizontal', '写过 horizontal → 读回')
  storage.setItem('flow-panel:canvas-layout-dir', 'diagonal')
  assert.equal(runTree.readCanvasLayoutPref(storage), 'vertical', '非法值回退 vertical')
  assert.equal(runTree.writeCanvasLayoutPref(null, 'horizontal'), false, '无 storage 写失败不抛')
  assert.equal(runTree.writeCanvasLayoutPref(storage, 'vertical'), true)
  assert.equal(storage.getItem('flow-panel:canvas-layout-dir'), 'vertical')

  // 分隔尺寸按方向分键持久化
  assert.equal(runTree.readCanvasSplitPref(null, 'vertical'), null)
  assert.equal(runTree.writeCanvasSplitPref(storage, 'vertical', 520), true)
  assert.equal(runTree.readCanvasSplitPref(storage, 'vertical'), 520)
  assert.equal(runTree.readCanvasSplitPref(storage, 'horizontal'), null, '左右分键独立')
  assert.equal(runTree.writeCanvasSplitPref(storage, 'horizontal', 480.6), true)
  assert.equal(runTree.readCanvasSplitPref(storage, 'horizontal'), 481, '写入取整')
  storage.setItem('flow-panel:canvas-split:vertical', 'abc')
  assert.equal(runTree.readCanvasSplitPref(storage, 'vertical'), null, '坏值 → null（用缺省）')
})

test('E3-b clampCanvasSplit：上下 ≥240 ≤1400；左右 ≥360 ≤容器-260；未知容器兜底', () => {
  assert.equal(runTree.clampCanvasSplit('vertical', 100, 0), 240, '画布高最小 240')
  assert.equal(runTree.clampCanvasSplit('vertical', 99999, 0), 1400, '画布高上限 1400')
  assert.equal(runTree.clampCanvasSplit('vertical', 520.4, 0), 520, '四舍五入')
  assert.equal(runTree.clampCanvasSplit('vertical', NaN, 0), 240, '非数值回最小')
  assert.equal(runTree.clampCanvasSplit('horizontal', 100, 0), 360, '画布宽最小 360')
  assert.equal(runTree.clampCanvasSplit('horizontal', 99999, 800), 540, '容器 800 → 最大 800-260')
  assert.equal(runTree.clampCanvasSplit('horizontal', 99999, 0), 2000, '容器未知 → 2000 兜底（外层横向滚动）')
  assert.equal(runTree.clampCanvasSplit('horizontal', 500, 800), 500, '合法值直通')
})

test('E3-c canvasLayoutToggleNodes / canvasSplitBarView / canvasDetailRow：分段按钮 + 分隔条 + 两种排布', () => {
  const styles = {
    miniBtnPrimary: { border: '1px solid brand' },
    graphBtn: { border: '1px solid l1' },
    canvasLayoutSeg: { display: 'inline-flex' },
    canvasResizerV: { cursor: 'ns-resize' },
    canvasResizerH: { cursor: 'ew-resize' },
  }
  const picked = []
  const seg = runTree.canvasLayoutToggleNodes(h, styles, 'vertical', (dir) => picked.push(dir))
  assert.equal(seg.children.length, 2, '两个分段按钮')
  assert.equal(seg.children[0].children[0], '上下布局')
  assert.equal(seg.children[1].children[0], '左右布局')
  seg.children[1].props.onClick()
  assert.deepEqual(picked, ['horizontal'], '点左右 → onPick(horizontal)')
  // 受控组件切换后重建（direction='horizontal'），再点上下 → onPick(vertical)
  const segSwapped = runTree.canvasLayoutToggleNodes(h, styles, 'horizontal', (dir) => picked.push(dir))
  segSwapped.children[0].props.onClick()
  assert.deepEqual(picked, ['horizontal', 'vertical'], '切换后点上下 → onPick(vertical)')
  // 当前方向按钮重复点击不重复触发
  const segActive = runTree.canvasLayoutToggleNodes(h, styles, 'vertical', (dir) => picked.push(dir))
  segActive.children[0].props.onClick()
  assert.equal(picked.length, 2, '当前方向（上下）重复点击不触发')

  // 分隔条：role=separator + pointer 事件 + 上下/左右各自光标样式
  const resizer = runTree.createSplitResizer({ direction: () => 'vertical', getSize: () => 520, setSize: () => {} })
  const bar = runTree.canvasSplitBarView(h, styles, 'vertical', resizer)
  assert.equal(bar.tag, 'div')
  assert.equal(bar.props.role, 'separator')
  assert.equal(bar.props.style, styles.canvasResizerV, '上下模式 = 横向分隔条（ns-resize）')
  assert.equal(typeof bar.props.onPointerDown, 'function', '分隔条带 pointer 拖动事件')
  const barH = runTree.canvasSplitBarView(h, styles, 'horizontal', resizer)
  assert.equal(barH.props.style, styles.canvasResizerH, '左右模式 = 竖向分隔条（ew-resize）')

  // 上下排布：数组 [画布, 分隔条, 检查器]（平铺进既有 children，顺序=现状）
  const graphNode = { tag: 'div', props: {}, children: ['G'] }
  const inspectorNode = { tag: 'div', props: {}, children: ['I'] }
  const resizerBar = { tag: 'div', props: {}, children: [] }
  const verticalRow = runTree.canvasDetailRow(h, styles, 'vertical', 520, graphNode, inspectorNode, resizerBar, { current: null })
  assert.ok(Array.isArray(verticalRow), '上下模式返回数组')
  assert.equal(verticalRow[0], graphNode)
  assert.equal(verticalRow[1], resizerBar)
  assert.equal(verticalRow[2], inspectorNode)

  // 左右排布：单行 flex，画布列宽 = 分隔值（≥360），检查器列 minWidth 260
  const horizontalRow = runTree.canvasDetailRow(h, styles, 'horizontal', 480, graphNode, inspectorNode, resizerBar, { current: 'row' })
  assert.equal(horizontalRow.tag, 'div')
  assert.equal(horizontalRow.props.ref.current, 'row', 'rowRef 挂行容器（量容器宽钳制左右宽度）')
  assert.equal(horizontalRow.children[0].children[0], graphNode, '左列 = 画布')
  assert.equal(horizontalRow.children[0].props.style.width, '480px')
  assert.equal(horizontalRow.children[1], resizerBar)
  assert.equal(horizontalRow.children[2].children[0], inspectorNode, '右列 = 检查器')
  assert.equal(horizontalRow.children[2].props.style.minWidth, '260px', '检查器列 minWidth 260（窄面板可滚动）')
})

test('E3-d 两个详情页接线（源码级）：方向切换分段按钮进画布工具栏 + 偏好持久化 + 画布尺寸钳制透传', () => {
  // TemplateDetail 与 Detail 都接 canvasLayoutToggleNodes（画布工具栏 toolbarExtra 通道）
  const tplStart = clientSource.indexOf('function TemplateDetail(')
  const tplSlice = clientSource.slice(tplStart, clientSource.indexOf('function FlowGraph('))
  assert.ok(tplSlice.indexOf('canvasLayoutToggleNodes(h, styles, canvasDir') !== -1, 'TemplateDetail 工具栏接分段按钮')
  assert.ok(tplSlice.indexOf('writeCanvasLayoutPref(safePanelStorage(), nextDir)') !== -1, '方向切换写全局偏好')
  assert.ok(tplSlice.indexOf('canvasDetailRow(') !== -1, 'TemplateDetail 用 canvasDetailRow 排布')
  assert.ok(tplSlice.indexOf('canvasSplitBarView(h, styles, canvasDir, canvasSplitBarRef.current)') !== -1, '模板详情接分隔条')

  const detailStart = clientSource.indexOf('function Detail(')
  const detailSlice = clientSource.slice(detailStart, clientSource.indexOf('function Panel()'))
  assert.ok(detailSlice.indexOf('canvasLayoutToggleNodes(h, styles, canvasDir') !== -1, 'Detail 工具栏接分段按钮')
  assert.ok(detailSlice.indexOf('canvasDetailRow(') !== -1, 'Detail 用 canvasDetailRow 排布')
  assert.ok(detailSlice.indexOf('canvasSplitBarView(h, styles, canvasDir, canvasSplitBarRef.current)') !== -1, '运行详情接分隔条')
  assert.ok(detailSlice.indexOf("viewportStyle:\n                canvasDir === 'horizontal'\n                  ? { maxHeight: '70vh' }\n                  : { maxHeight: String(clampCanvasSplit('vertical', canvasSplit, 0)) + 'px' }") !== -1, '上下钳制高度/左右放宽')

  // 工具栏附加节点通道（flowGraphView 主路径 + subplanCanvasView 两画布）
  assert.ok(clientSource.indexOf('inter.toolbarExtra !== null && inter.toolbarExtra !== undefined ? inter.toolbarExtra : null') !== -1)
  // 两处详情页都持久化分隔尺寸（commit 相位才写）
  assert.equal(clientSource.split("if (phase === 'commit') writeCanvasSplitPref(safePanelStorage(), canvasDir, clamped)").length - 1, 2, '两个详情页各一处 commit 持久化')
})

// ===================== E4：事件级——节点拖动 / 点击抑制 / resizer 拖动 =====================

test('E4-a 节点拖动控制器：4px 阈值 / 捕获与阻断冒泡 / click 抑制 / 右键忽略', () => {
  const clicks = []
  const ended = []
  const ctrl = runTree.createNodeDragController({
    getScale: () => 1,
    onMove: () => {},
    onEnd: (key, nodePath, moved) => ended.push({ key, nodePath, moved }),
  })
  const card = ctrl.cardProps('n1', '/arch', { onClick: () => clicks.push('n1'), 'aria-label': '查看节点属性' }, { x: 40, y: 60 })
  assert.equal(card['aria-label'], '查看节点属性', '基础 props 保留（选中/下钻语义不变）')

  const captured = []
  const target = { setPointerCapture(pid) { captured.push(pid) } }
  let stopped = 0
  const ev = (x, y) => ({ clientX: x, clientY: y, button: 0, pointerId: 3, currentTarget: target, stopPropagation() { stopped += 1 } })

  // 一次完整拖动：down（捕获+阻断）→ move<4px（无动作）→ move≥4px → up → click 被吞
  card.onPointerDown(ev(500, 300))
  assert.deepEqual(captured, [3], 'pointerdown 即捕获卡片（视口平移 handler 收不到后续事件）')
  assert.equal(stopped, 1, 'pointerdown stopPropagation（视口 dragRef 不留残影）')
  card.onPointerMove(ev(502, 301))
  card.onPointerMove(ev(540, 300))
  card.onPointerUp(ev(540, 300))
  assert.deepEqual(ended, [{ key: 'n1', nodePath: '/arch', moved: true }], 'pointerup 回调 onEnd(moved=true)')
  card.onClick()
  assert.equal(clicks.length, 0, '拖动后的首个 click 被吞（不误触节点选中/下钻）')
  card.onClick()
  assert.deepEqual(clicks, ['n1'], '抑制一次性：第二个 click 正常选中')
  assert.equal(card.style.cursor, 'grab', '可拖卡片 grab 光标')

  // 纯点击（无位移）：click 直通
  const clicks2 = []
  const ctrl2 = runTree.createNodeDragController({ getScale: () => 1, onMove: () => {}, onEnd: () => {} })
  const card2 = ctrl2.cardProps('n1', '/', { onClick: () => clicks2.push(1) }, { x: 0, y: 0 })
  card2.onPointerDown(ev(100, 100))
  card2.onPointerMove(ev(102, 100))
  card2.onPointerUp(ev(102, 100))
  card2.onClick()
  assert.deepEqual(clicks2, [1], '无位移点击 → onClick 正常（节点检查器选中可用）')

  // 右键（button=2）忽略：不捕获不拖
  const right = { clientX: 0, clientY: 0, button: 2, pointerId: 8, currentTarget: target, stopPropagation() {} }
  const before = captured.length
  card2.onPointerDown(right)
  assert.equal(captured.length, before, '非主键不捕获')
  card2.onPointerMove({ clientX: 50, clientY: 50 })
  card2.onPointerUp({ clientX: 50, clientY: 50 })
})

test('E4-b graphElements 真路径拖卡片：位置回调 + 无 nodeDrag 输出与旧默认逐字节一致', () => {
  const view = chainView(2)
  // 无 nodeDrag：卡片 g 与旧 push 变体同构（key 保留、无 pointer props）
  const plain = runTree.graphElements(view.nodes, view.edges, { zoom: 1 }, h)
  const plainCard = findNode({ children: plain.children }, (n) => n.tag === 'g' && n.props && n.props.key === 'n-n0')
  assert.equal(plainCard.props.onPointerDown, undefined, '无控制器 → 不注入 pointer 事件（旧输出不变）')
  assert.equal(plainCard.props.key, 'n-n0', 'key 结构不变')

  // 有 nodeDrag + onNodeClick：卡片走 nodeClickCardProps 基础上叠加拖动（选中仍可用）
  const clicks = []
  const moves = []
  const ctrl = runTree.createNodeDragController({
    getScale: () => 1,
    onMove: (key, nodePath, x, y) => moves.push([key, nodePath, x, y]),
    onEnd: () => {},
  })
  const graph = runTree.graphElements(
    view.nodes,
    view.edges,
    { zoom: 1, nodeDrag: ctrl, onNodeClick: (nodeId, nodePath) => clicks.push([nodeId, nodePath]) },
    h,
  )
  const card = findNode({ children: graph.children }, (n) => n.tag === 'g' && n.props && n.props.key === 'n-n0')
  assert.equal(card.props['aria-label'], '查看节点属性', 'nodeClickCardProps 基础 props 不丢')
  const target = { setPointerCapture() {} }
  const ev = (x, y) => ({ clientX: x, clientY: y, button: 0, pointerId: 1, currentTarget: target, stopPropagation() {} })
  const placed = runTree.layoutPositions(view.nodes, view.edges)
  card.props.onPointerDown(ev(0, 0))
  card.props.onPointerMove(ev(25, 0))
  assert.deepEqual(moves, [['n0', '/', placed.positions.n0.x + 25, placed.positions.n0.y]], '主图卡片拖动回调绝对位置')
  card.props.onPointerUp(ev(25, 0))
  card.props.onClick()
  assert.deepEqual(clicks, [], '拖动后的首个 click 被吞（抑制不误触选中）')
  card.props.onClick()
  assert.deepEqual(clicks, [['n0', '/']], '抑制一次性：第二个 click 正常选中（检查器联动保持）')
})

test('E4-c resizer 拖动：live 即时回调 + commit 落持久化相位 + 无位移不提交', () => {
  const calls = []
  const resizer = runTree.createSplitResizer({
    direction: () => 'horizontal',
    getSize: () => 400,
    setSize: (px, phase) => calls.push([px, phase]),
  })
  const target = { setPointerCapture() {} }
  const ev = (x, y) => ({ clientX: x, clientY: y, button: 0, pointerId: 9, currentTarget: target, stopPropagation() {} })
  const bar = resizer.barProps()
  assert.equal(typeof bar.onPointerDown, 'function', 'barProps 出四个 pointer 事件')
  bar.onPointerDown(ev(200, 50))
  bar.onPointerMove(ev(260, 50))
  assert.deepEqual(calls, [[460, 'live']], '左右模式按 clientX 位移回调 live（400 + 60）')
  bar.onPointerUp(ev(260, 50))
  assert.deepEqual(calls, [[460, 'live'], [460, 'commit']], 'up 时 commit（组件落 localStorage）')

  // 上下模式按 clientY
  const callsV = []
  const resizerV = runTree.createSplitResizer({
    direction: () => 'vertical',
    getSize: () => 520,
    setSize: (px, phase) => callsV.push([px, phase]),
  })
  const barV = resizerV.barProps()
  barV.onPointerDown(ev(10, 100))
  barV.onPointerMove(ev(10, 160))
  assert.deepEqual(callsV, [[580, 'live']], '上下模式按 clientY 位移（520 + 60）')
  barV.onPointerUp(ev(10, 160))
  assert.deepEqual(callsV, [[580, 'live'], [580, 'commit']])

  // 只点不拖：无 live / 无 commit
  const callsIdle = []
  const resizerIdle = runTree.createSplitResizer({ direction: () => 'vertical', getSize: () => 520, setSize: (px, phase) => callsIdle.push([px, phase]) })
  const barIdle = resizerIdle.barProps()
  barIdle.onPointerDown(ev(0, 0))
  barIdle.onPointerUp(ev(0, 0))
  assert.deepEqual(callsIdle, [], '无位移不提交（不误写偏好）')
})

// ===================== E5：既有 H1–H3 拖拽契约不破（源码级） =====================

test('E5 画布平移 handler 源码契约保持：pointerdown 不抢捕获 / ≥4px 才捕获 / up 释放（H1–H3 字面）', () => {
  // flowGraphView 主路径
  const flowStart = clientSource.indexOf('function flowGraphView(')
  const flowSlice = clientSource.slice(flowStart, clientSource.indexOf('function templateFlowView('))
  const downAt = flowSlice.indexOf('function onPointerDown(event)')
  const moveAt = flowSlice.indexOf('function onPointerMove(event)')
  const upAt = flowSlice.indexOf('function onPointerUp(event)')
  assert.ok(downAt !== -1 && moveAt !== -1 && upAt !== -1, '三个平移 handler 存在')
  const downBody = flowSlice.slice(downAt, moveAt)
  assert.equal(downBody.indexOf('setPointerCapture('), -1, 'H3：主图 pointerdown 仍不无条件捕获')
  const moveBody = flowSlice.slice(moveAt, upAt)
  assert.ok(moveBody.indexOf('setPointerCapture') !== -1, 'H3：主图捕获仍在 pointermove（≥4px）')
  assert.ok(moveBody.indexOf('Math.abs(dx) < 4 && Math.abs(dy) < 4') !== -1, 'H3：主图 4px 阈值字面保持')
  assert.ok(flowSlice.slice(upAt).indexOf('releasePointerCapture') !== -1, 'H3：主图 up 释放捕获')

  // subplanCanvasView（模板/子计划画布）
  const subStart = clientSource.indexOf('function subplanCanvasView(')
  const subSlice = clientSource.slice(subStart, clientSource.indexOf('function createRuntime('))
  const subDown = subSlice.indexOf('function onPointerDown(event)')
  const subMove = subSlice.indexOf('function onPointerMove(event)')
  const subUp = subSlice.indexOf('function onPointerUp(event)')
  assert.ok(subDown !== -1 && subMove !== -1 && subUp !== -1, '子图画布三个平移 handler 存在')
  assert.equal(subSlice.slice(subDown, subMove).indexOf('setPointerCapture('), -1, 'H3：子图画布 pointerdown 不抢捕获')
  const subMoveBody = subSlice.slice(subMove, subUp)
  assert.ok(subMoveBody.indexOf('setPointerCapture') !== -1, 'H3：子图画布捕获在 move')
  assert.ok(subMoveBody.indexOf('Math.abs(dx) < 4 && Math.abs(dy) < 4') !== -1, 'H3：子图画布 4px 阈值保持')
  assert.ok(subSlice.slice(subUp).indexOf('releasePointerCapture') !== -1, 'H3：子图画布 up 释放')

  // 卡片拖动是独立事件族（createNodeDragController 在视口 handler 之外，不改动上述文本）
  const ctrlStart = clientSource.indexOf('function createNodeDragController(')
  assert.ok(ctrlStart !== -1, '拖动控制器存在')
  assert.ok(ctrlStart < flowStart, '控制器在视图函数之前（视口 handler 文本零触碰）')
  assert.match(clientSource, /props\.onPointerDown = function \(event\) \{ begin\(key, nodePath, position, event\) \}/, '卡片 pointerdown 接 begin')
  assert.match(clientSource, /props\.onPointerUp = function \(event\) \{ end\(event\) \}/, '卡片 pointerup 接 end')
})
