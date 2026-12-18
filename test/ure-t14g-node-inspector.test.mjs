// URE T-U14g：面板节点检查器 + 模板页/运行详情信息架构重设计 —— 离线用例（G1–G20）。
// 覆盖：G1 模板检查器五组分组（nodeInspectorGroups 行矩阵）；G2 未知 config/顶层键保留（高级组原文兜底）；
// G3 矩阵行恒出现（值缺省行仍在）；G4 runFlowSelectionView 选中语义与缺省等值（不写 selected:false）；
// G5 runNodeAt 取值（根层 / 子计划层 / 未命中）；G6 运行图点选接线（graphElements onNodeClick 传参 + ● 已选中高亮 + Detail/FlowGraph 源锚）；
// G7 折叠区默认收起 / 标题锚（模板四区 + 运行五区）；G8 列表行级 CRUD 动作常显（含危险色与状态标记）；
// G9 安全扫描（动态串只进文本子节点 / 事件 props 白名单 / POST 唯一 / 新样式键登记）；
// G19/G20 r4 编辑正确性：onChildFailed 节点级真键（编辑后 validateFlowDefinition 通过、旧落点被拒）、outputPolicy 对象 JSON 轨往返无损。
import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import * as flowCore from '../flow-core/index.js'

const TEST_DIR = path.dirname(fileURLToPath(import.meta.url))
const CLIENT_PATH = path.join(TEST_DIR, '..', 'client.js')

// ---------- harness（与 ure-t14f-template-ux.test.mjs 同款） ----------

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

/** 递归收集带 onClick 的节点 props（用于功能级驱动卡片点击）。 */
function collectClickProps(node, out = []) {
  if (node === null || node === undefined || node === false) return out
  if (Array.isArray(node)) {
    for (const child of node) collectClickProps(child, out)
    return out
  }
  if (typeof node !== 'object') return out
  if (node.props && typeof node.props.onClick === 'function') out.push(node.props)
  collectClickProps(node.children, out)
  return out
}

const clientExports = loadClientExports()
const clientSource = fs.readFileSync(CLIENT_PATH, 'utf8')
const detailStart = clientSource.indexOf('function TemplateDetail(props)')
const detailEnd = clientSource.indexOf('function FlowGraph(props)')
const templateDetailSource = clientSource.slice(detailStart, detailEnd)
const runDetailStart = clientSource.indexOf('function Detail(props)')
const runDetailEnd = clientSource.indexOf('function Panel(')
const runDetailSource = clientSource.slice(runDetailStart, runDetailEnd)

function rowsByPath(view) {
  const map = {}
  for (const group of view.groups) {
    for (const row of group.rows) map[row.path] = row
  }
  return map
}

// ===================== G1：模板检查器五组分组 =====================

test('G1 nodeInspectorGroups：session 节点 → 五组分组、行 kind 与取值（顶层 prompt 形状）', () => {
  const node = {
    id: 'plan',
    type: 'session',
    title: '规划',
    prompt: '请输出计划',
    config: { requireVars: ['topic'], timeoutMs: 120000, cwd: 'D:/tmp', sessionMode: 'caller' },
    agentOptions: {
      provider: 'deepseek',
      model: 'flash',
      reasoningEffort: 'high',
      maxTokens: 4096,
      subagentDepth: 3,
    },
    outputSchema: { type: 'object' },
    unknownTop: { keep: true },
    config2Ignored: undefined,
  }
  node.config.unknownCfg = 'x'
  const view = clientExports.__templatePanel.nodeInspectorGroups(node, '/')
  assert.deepEqual(
    view.groups.map((group) => group.id),
    ['basic', 'input', 'execution', 'output', 'advanced'],
    '五组分组顺序固定（含未知键时高级组在最后）',
  )
  assert.deepEqual(
    view.groups.map((group) => group.title),
    ['基础信息', '提示词与输入', '模型与执行', '输出与抽取', '高级（JSON 原文 · 折叠）'],
  )
  const rows = rowsByPath(view)
  assert.equal(view.type, 'session')
  assert.equal(view.labelKey, 'title')
  assert.equal(rows.id.kind, 'readonly')
  assert.equal(rows.id.label, '节点 id（只读）')
  assert.equal(rows.id.value, 'plan')
  assert.equal(rows.__path.kind, 'readonly')
  assert.equal(rows.__path.value, '/')
  assert.equal(rows.prompt.kind, 'textarea')
  assert.equal(rows.prompt.value, '请输出计划')
  assert.equal(rows['config.requireVars'].kind, 'json')
  assert.deepEqual(rows['config.requireVars'].value, ['topic'])
  assert.equal(rows['config.sessionMode'].kind, 'select')
  assert.deepEqual(rows['config.sessionMode'].options, ['', 'caller', 'continuable'])
  assert.equal(rows['agentOptions.provider'].kind, 'text')
  assert.equal(rows['agentOptions.provider'].value, 'deepseek')
  assert.equal(rows['agentOptions.reasoningEffort'].kind, 'select')
  assert.deepEqual(rows['agentOptions.reasoningEffort'].options, ['', 'off', 'low', 'high', 'max'])
  assert.equal(rows['agentOptions.reasoningEffort'].value, 'high')
  assert.equal(rows['agentOptions.maxTokens'].kind, 'number')
  assert.equal(rows['agentOptions.subagentDepth'].kind, 'number')
  assert.equal(rows.outputSchema.kind, 'json')
  assert.deepEqual(rows.outputSchema.value, { type: 'object' })
  // P0-2（视觉复核）：executor/retry/onError/timeoutMs/maxResultBytes 折叠进「模型与执行」组
  // commonRows 小节（默认收起不常显空占位），不再散落 rows——已设值仍可断言取值。
  const executionGroup = view.groups.find((group) => group.id === 'execution')
  const commonMap = {}
  for (const row of executionGroup.commonRows) commonMap[row.path] = row
  assert.equal(commonMap['config.timeoutMs'].kind, 'number')
  assert.equal(commonMap['config.timeoutMs'].value, 120000)
  assert.equal(commonMap['config.retry'].kind, 'number')
})

test('G1b nodeInspectorGroups：config.prompt 形状（内核原生节点）与 name 标题键', () => {
  const native = {
    id: 'judge-1',
    type: 'judge',
    name: '评审',
    config: {
      prompt: '按标准评审',
      rubric: ['准确性'],
      onInvalid: 'fail',
      minConfidence: 0.7,
    },
  }
  const view = clientExports.__templatePanel.nodeInspectorGroups(native, '/judge-1')
  assert.equal(view.labelKey, 'name')
  const rows = rowsByPath(view)
  assert.equal(rows['config.prompt'].kind, 'textarea')
  assert.equal(rows['config.prompt'].value, '按标准评审')
  assert.equal(rows.name.label, '标题（name）')
  assert.equal(rows['config.onInvalid'].kind, 'select')
  assert.deepEqual(rows['config.onInvalid'].options, ['', 'fallback', 'retry-once', 'fail'])
  assert.equal(rows['config.minConfidence'].kind, 'number')
  assert.deepEqual(rows['config.rubric'].value, ['准确性'])
  // P0-2：值缺省的 agentOptions 矩阵行默认不渲染（收进 hiddenRows），includeEmpty 全显。
  assert.equal('agentOptions.provider' in rows, false, 'judge 无 agentOptions 值时默认不渲染空行')
  const judgeExecution = view.groups.find((group) => group.id === 'execution')
  assert.ok(
    judgeExecution.hiddenRows.some((row) => row.path === 'agentOptions.provider'),
    '空 agentOptions 行收进 hiddenRows（「显示全部已知键」可展开，不丢）',
  )
  const fullView = clientExports.__templatePanel.nodeInspectorGroups(native, '/judge-1', { includeEmpty: true })
  const fullRows = rowsByPath(fullView)
  assert.equal(fullRows['agentOptions.provider'].value, undefined, 'includeEmpty → 矩阵行全显（值 undefined 不丢行）')
  assert.equal(view.groups.some((group) => group.id === 'input'), true)
})

// ===================== G2：未知键保留（高级组原文兜底） =====================

test('G2 未知 config 键 / 顶层未知键 → 高级组原文 JSON 行保留，不丢键；无未知键 → 无高级组', () => {
  const node = {
    id: 'plan',
    type: 'session',
    title: '规划',
    prompt: 'p',
    config: { timeoutMs: 1000, customA: { x: 1 } },
    topB: [1, 2],
  }
  const view = clientExports.__templatePanel.nodeInspectorGroups(node, '/')
  const advanced = view.groups.find((group) => group.id === 'advanced')
  assert.ok(advanced, '存在未知键时必须出现高级组')
  const rows = rowsByPath(view)
  assert.equal(rows['config.customA'].kind, 'json')
  assert.deepEqual(rows['config.customA'].value, { x: 1 })
  assert.equal(rows['config.customA'].label, 'config.customA（未知键 JSON）')
  assert.equal(rows.topB.kind, 'json')
  assert.deepEqual(rows.topB.value, [1, 2])
  // 已知键不得落入高级组。
  assert.equal(advanced.rows.some((row) => row.path === 'config.timeoutMs'), false)
  assert.equal(advanced.rows.some((row) => row.path === 'prompt'), false)

  const clean = { id: 'plan', type: 'session', title: '规划', prompt: 'p', config: { timeoutMs: 1000 } }
  const cleanView = clientExports.__templatePanel.nodeInspectorGroups(clean, '/')
  // P0-2：高级组恒存在（空态文案兜底）；无未知键时 rows 为空。
  const cleanAdvanced = cleanView.groups.find((group) => group.id === 'advanced')
  assert.ok(cleanAdvanced, '高级组恒存在（整节点 JSON 轨入口语义）')
  assert.equal(cleanAdvanced.rows.length, 0, '无未知键时高级组无行')
  assert.ok(cleanAdvanced.emptyText.indexOf('无未知键') !== -1, '高级组空态文案')
})

// ===================== G3：默认值行 + hiddenRows + includeEmpty 全矩阵 =====================

test('G3 最小 session 节点 → 默认只显有值/恒显行，空键收 hiddenRows；includeEmpty → 全矩阵行', () => {
  const view = clientExports.__templatePanel.nodeInspectorGroups({ id: 'n', type: 'session' }, '/')
  const rows = rowsByPath(view)
  assert.ok('config.prompt' in rows, 'prompt 行恒出现（无顶层 prompt 时走 config.prompt 形状）')
  assert.equal(rows['config.prompt'].value, undefined)
  assert.equal(view.groups.length, 5, '五组恒存在（高级组兜底）')
  // P0-2：无值行默认不渲染（不铺空占位），收进各组 hiddenRows。
  assert.equal('agentOptions.model' in rows, false)
  assert.equal('outputSchema' in rows, false)
  assert.equal('io' in rows, false)
  const inputGroup = view.groups.find((group) => group.id === 'input')
  const executionGroup = view.groups.find((group) => group.id === 'execution')
  const outputGroup = view.groups.find((group) => group.id === 'output')
  assert.ok(inputGroup.hiddenRows.some((row) => row.path === 'config.requireVars'))
  assert.ok(executionGroup.hiddenRows.some((row) => row.path === 'agentOptions.model'))
  assert.ok(outputGroup.hiddenRows.some((row) => row.path === 'outputSchema'))
  assert.ok(outputGroup.hiddenRows.some((row) => row.path === 'io'))
  // 通用执行键小节恒可访问（commonRows，与 hiddenRows 分离）。
  assert.ok(executionGroup.commonRows.some((row) => row.path === 'config.timeoutMs'))

  const fullView = clientExports.__templatePanel.nodeInspectorGroups({ id: 'n', type: 'session' }, '/', { includeEmpty: true })
  const fullRows = rowsByPath(fullView)
  assert.ok('agentOptions.model' in fullRows, 'includeEmpty → 矩阵行恒出现')
  assert.ok('outputSchema' in fullRows)
  assert.ok('io' in fullRows)
  assert.ok('config.requireVars' in fullRows)
})

// ===================== G4：runFlowSelectionView 选中语义与缺省等值 =====================

function makeRunView() {
  return {
    runId: 'R1',
    status: 'succeeded',
    trusted: true,
    nodes: [
      { id: 'lead', type: 'session', status: 'succeeded' },
      { id: 'w', type: 'session', status: 'running' },
    ],
    subplans: [
      { path: '/lead', nodes: [{ id: 'w', type: 'session', status: 'running' }, { id: 'x', type: 'session', status: 'pending' }] },
      { path: '/w', nodes: [{ id: 'w', type: 'session', status: 'pending' }] },
    ],
    gates: [],
  }
}

test('G4 runFlowSelectionView：缺省（nodeId 空）→ nodes/subplans 引用不变、字段等值', () => {
  const run = makeRunView()
  const view = clientExports.__runTree.runFlowSelectionView(run, null, null)
  assert.notEqual(view, run, '返回浅拷贝（不原地改 run）')
  assert.equal(view.nodes, run.nodes, '缺省时 nodes 原引用（flow_* 面未选中行为逐字节不变）')
  assert.equal(view.subplans, run.subplans, '缺省时 subplans 原引用')
  assert.equal(view.runId, 'R1')
  assert.equal(view.status, 'succeeded')
  assert.equal(view.trusted, true)
  assert.equal(view.gates, run.gates)
})

test('G4b runFlowSelectionView：path "/" → 仅根层匹配节点 selected:true，不写 selected:false，输入不突变', () => {
  const run = makeRunView()
  const view = clientExports.__runTree.runFlowSelectionView(run, 'w', '/')
  assert.equal(view.nodes[1].selected, true)
  assert.equal('selected' in view.nodes[0], false, '其余节点不写 selected 键')
  assert.equal(view.nodes[0], run.nodes[0], '未匹配节点保持原引用')
  assert.equal(view.subplans[0], run.subplans[0], "path='/' 不动子计划层")
  assert.equal(view.subplans[1], run.subplans[1])
  // 输入 run 不被突变。
  assert.equal('selected' in run.nodes[1], false)
  assert.equal('selected' in run.subplans[0].nodes[0], false)
  assert.equal(view.nodes[1].id, 'w')
})

test('G4c runFlowSelectionView：子计划 path → 只该层选中；path 空 → id-only 全层同名选中', () => {
  const run = makeRunView()
  const layered = clientExports.__runTree.runFlowSelectionView(run, 'w', '/lead')
  assert.equal(layered.nodes[1].selected, undefined, '根层同名节点不选中（id+path 双匹配）')
  assert.equal('selected' in layered.nodes[1], false)
  assert.equal(layered.subplans[0].nodes[0].selected, true, '/lead 层 w 选中')
  assert.equal('selected' in layered.subplans[0].nodes[1], false)
  assert.equal('selected' in layered.subplans[1].nodes[0], false, '/w 层同名不选中')

  const idOnly = clientExports.__runTree.runFlowSelectionView(run, 'w', null)
  assert.equal(idOnly.nodes[1].selected, true)
  assert.equal(idOnly.subplans[0].nodes[0].selected, true)
  assert.equal(idOnly.subplans[1].nodes[0].selected, true, 'path 空 → 全部子计划层同名都选中')
})

// ===================== G5：runNodeAt 取值 =====================

test('G5 runNodeAt：根层 / 子计划层取值与未命中', () => {
  const run = makeRunView()
  assert.equal(clientExports.__runTree.runNodeAt(run, 'lead', '/'), run.nodes[0])
  assert.equal(clientExports.__runTree.runNodeAt(run, 'w', '/'), run.nodes[1])
  assert.equal(clientExports.__runTree.runNodeAt(run, 'w', '/lead'), run.subplans[0].nodes[0])
  assert.equal(clientExports.__runTree.runNodeAt(run, 'x', '/lead'), run.subplans[0].nodes[1])
  assert.equal(clientExports.__runTree.runNodeAt(run, 'w', '/nope'), null)
  assert.equal(clientExports.__runTree.runNodeAt(run, 'ghost', '/'), null)
  // 缺省 path 视为根层。
  assert.equal(clientExports.__runTree.runNodeAt(run, 'lead', undefined), run.nodes[0])
})

// ===================== G6：运行图点选接线（功能级 + 源锚） =====================

test('G6 graphElements：onNodeClick 卡片 onClick(nodeId, path) 传参 + aria-label 安全口径', () => {
  const h = makeFakeH()
  const nodes = [
    { id: 'start', type: 'start', status: 'pending' },
    { id: 'plan', type: 'session', status: 'succeeded' },
    { id: 'end', type: 'end', status: 'pending' },
  ]
  const edges = [
    { from: 'start', to: 'plan' },
    { from: 'plan', to: 'end' },
  ]
  const clicks = []
  const tree = clientExports.__runTree.graphElements(nodes, edges, {
    onNodeClick: function (nodeId, path) {
      clicks.push([nodeId, path])
    },
    nodePath: '/sub/plan',
  }, h)
  const clickProps = collectClickProps(tree)
  assert.ok(clickProps.length >= 3, '非下钻卡片均挂 onClick（' + clickProps.length + ' 张）')
  for (const props of clickProps) {
    assert.equal(typeof props.onKeyDown, 'function', '卡片键盘可达（onKeyDown 同口径）')
    assert.equal(props['aria-label'], '查看节点属性')
    assert.equal(props.role, 'button')
  }
  clickProps[1].onClick()
  assert.deepEqual(clicks[0], ['plan', '/sub/plan'], 'onClick 透传 (nodeId, nodePath) 双参')
  clickProps[0].onClick()
  assert.deepEqual(clicks[1], ['start', '/sub/plan'])
})

test('G6b graphElements：selected:true → ● 已选中 高亮恰一处；缺省零处（flow_* 面行为不变）', () => {
  const h = makeFakeH()
  const nodes = [
    { id: 'start', type: 'start', status: 'pending' },
    { id: 'plan', type: 'session', status: 'succeeded', selected: true },
    { id: 'end', type: 'end', status: 'pending' },
  ]
  const edges = [
    { from: 'start', to: 'plan' },
    { from: 'plan', to: 'end' },
  ]
  const selectedTree = serializeTree(clientExports.__runTree.graphElements(nodes, edges, {}, h))
  assert.equal(selectedTree.split('● 已选中').length - 1, 1, '恰一个选中徽标')
  const plain = nodes.map(function (node) {
    const copy = Object.assign({}, node)
    delete copy.selected
    return copy
  })
  const plainTree = serializeTree(clientExports.__runTree.graphElements(plain, edges, {}, h))
  assert.equal(plainTree.split('● 已选中').length - 1, 0, '未选中输出无徽标（缺省行为不变）')
})

test('G6c Detail 运行面接线源锚：FlowGraph onNodeSelect → graphElements onNodeClick；Detail 持选中 + runFlowSelectionView', () => {
  assert.match(
    clientSource,
    /onNodeClick: typeof props\.onNodeSelect === 'function' \? props\.onNodeSelect : undefined/,
    'FlowGraph 必须把 props.onNodeSelect 透传为绘制层 onNodeClick',
  )
  assert.match(
    runDetailSource,
    /run: runFlowSelectionView\(run, selectedRunNode !== null \? selectedRunNode\.id : null, selectedRunNode !== null \? selectedRunNode\.path : null\)/,
    'Detail 必须用 runFlowSelectionView 标注选中（缺省传 null 保持未选中行为）',
  )
  assert.match(
    runDetailSource,
    /onNodeSelect: function \(nodeId, path\) \{\s*selectRunNode\(nodeId, path\)\s*\}/,
    'Detail → FlowGraph 选中回调接线',
  )
  assert.match(
    runDetailSource,
    /function selectRunNode\(nodeId, path\) \{\s*selectionPair\[1\]\(\{ id: String\(nodeId\), path: typeof path === 'string' && path !== '' \? path : '\/' \}\)\s*inspectorScrollIntoView\(inspectorRef\)/,
    'selectRunNode 记录 {id,path} 并滚动定位检查器',
  )
  // T-U14h r2（P0-05）：flow/dag 共用同一紧凑节点表；每行点击按 (id, path) 联动选中，不再在 Detail 内分流旧 NodeTree/mini 行。
  assert.match(runDetailSource, /return function \(\) \{ selectRunNode\(id, path\) \}/, 'flow/dag 共用紧凑表行点击选中（带所属 path）')
  assert.match(runDetailSource, /nodeTableRows\.push\(/, '节点表行由统一构造器产出')
  assert.equal(runDetailSource.includes('h(NodeTree'), false, 'Detail 不再分流旧 NodeTree')
  assert.equal(runDetailSource.includes('nodeMiniRows'), false, 'Detail 不再渲染旧五槽 mini 行')
  assert.match(
    runDetailSource,
    /h\(RunNodeInspector, \{\s*node: nodeInspectionSource,\s*run: run,\s*path: selectedRunNode !== null \? selPathNorm : '\/',/,
    '检查器消费 runNodeAt 取值节点',
  )
})

test('G6d RunNodeInspector：空态提示 + 复制节点 JSON（clipboard 可选 + try/catch）+ gate 联动渲染', () => {
  assert.match(
    clientSource,
    /点击上方流程图节点（或下方节点表），在此查看该节点的运行属性。/,
    '运行面检查器空态提示文案',
  )
  const inspectorStart = clientSource.indexOf('function RunNodeInspector(')
  assert.ok(inspectorStart > 0)
  const inspectorSlice = clientSource.slice(inspectorStart, inspectorStart + 4000)
  // T-U14h r2（P0-04）：复制节点 JSON 移入检查器头部；统一走 copyText（navigator/clipboard 缺失时安全返回 false）。
  assert.match(clientSource, /function copyText\(value\) \{[\s\S]{0,260}typeof navigator !== 'undefined'/, '无 navigator 环境直接安全返回（jsdom 容错）')
  assert.match(clientSource, /function copySelectedNodeJson\(\) \{[\s\S]{0,220}copyText\(templateJsonText\(nodeInspectionSource\)\)/, '复制内容为节点 JSON 安全序列化（copyText 包装）')
  assert.match(inspectorSlice, /String\(gate\.nodeId\) === String\(node\.id\)/, '按 nodeId 聚合该节点相关 gate 信息')
})

// ===================== G7：折叠区默认收起 / 标题锚 =====================

test('G7 模板详情折叠区：四个默认收起区 + 收起语义（openSections[sectionKey] === true）', () => {
  assert.match(templateDetailSource, /collapseSection\('info', '模板信息', 'meta · 备注', \[/)
  assert.match(
    templateDetailSource,
    /'流程级配置',\s*'variables · limits · 8 键',/,
    'T-U14h：流程级配置副标题对齐原型（variables · limits · 8 键）',
  )
  assert.match(templateDetailSource, /'边（' \+ edges\.length \+ '）',\s*'含条件出边 ' \+ conditionalEdgeCount,/)
  assert.match(templateDetailSource, /collapseSection\('json', '完整模板 JSON', '仅调试 \/ 复制 · 默认折叠', \[/)
  assert.match(templateDetailSource, /var open = openSections\[sectionKey\] === true/, '默认收起（未点开不渲染正文）')
  assert.match(templateDetailSource, /open \? h\('div', \{ style: styles\.collapseCardBodyProto \}, bodyNodes\) : null/, 'T-U14h：点开后才渲染正文（原型折叠卡 body 样式）')
  assert.match(templateDetailSource, /next\[sectionKey\] = next\[sectionKey\] !== true/, '再次点击收起')
  // 常驻平铺移除锚：节点配置/边配置全量平铺不再出现（字段走检查器；JSON 折叠兜底唯一）。
  assert.equal(templateDetailSource.includes('节点配置（'), false, '「节点配置（N）」常驻平铺必须移除')
  assert.equal(templateDetailSource.includes('边配置（'), false, '「边配置（E）」常驻平铺必须移除')
  assert.equal(templateDetailSource.includes('rowNodes.map'), false)
})

test('G7b 运行详情折叠区：Run 元信息 / 节点区 / 门禁 / outputs / 事件默认收起 + 检查器常驻', () => {
  assert.match(runDetailSource, /collapseSection\('run', 'Run 元信息', \[/)
  // T-U14h r2（P0-05）：flow/dag 共用节点紧凑表（不再有 dag「节点树」分流）。
  assert.match(runDetailSource, /collapseSection\('nodes', '节点（' \+ nodes\.length \+ '）' \+ \(latestPlans\.length > 0 \? ' · 含子计划 ' \+ latestPlans\.length \+ ' 组' : ''\), \[/)
  // 顺序（原型）：节点表 → 门禁 → 事件 → outputs → Run 元信息。
  assert.ok(runDetailSource.indexOf("collapseSection('nodes'") < runDetailSource.indexOf("collapseSection('gates'"), '节点表在门禁之前')
  assert.ok(runDetailSource.indexOf("collapseSection('gates'") < runDetailSource.indexOf("collapseSection('events'"), '门禁在事件之前')
  assert.ok(runDetailSource.indexOf("collapseSection('events'") < runDetailSource.indexOf("collapseSection('run'"), '事件在 Run 元信息之前')
  assert.match(runDetailSource, /collapseSection\('gates', '门禁（' \+ gates\.length \+ '）', \[/)
  assert.match(runDetailSource, /collapseSection\('outputs', 'outputs 摘要（2 KiB 上限）', \[/)
  assert.match(runDetailSource, /collapseSection\('events', '事件（尾部，' \+ state\.events\.length/, )
  assert.match(runDetailSource, /var open = openSections\[sectionKey\] === true/)
  // 检查器（节点属性）不折叠——画布正下方常驻。
  // T-U14h：对齐原型运行详情——检查器标题为「节点详情（只读）」，画布正下方常驻。
  assert.match(runDetailSource, /'节点详情（只读）'/)
  assert.match(runDetailSource, /selectedRunNode !== null\s*\?\s*h\('span'/)
})

// ===================== G8：列表行级 CRUD 动作常显 =====================

test('G8 TemplateList 行级动作常显：重命名/校验/复制/删除（两段式）+ 危险色 + 状态标记', () => {
  const listStart = clientSource.indexOf('function TemplateList(props)')
  const listSlice = clientSource.slice(listStart, clientSource.indexOf('function TemplateGraph('))
  // T-U14g 视觉修正轮：补「打开」显性主动作（与主行点击同语义 props.onSelect）。
  for (const label of ['打开', '重命名', '校验', '复制', '删除', '确认删除']) {
    assert.ok(listSlice.includes("'" + label + "'"), '行级动作「' + label + '」常显')
  }
  // T-U14h（对齐原型）：行内动作统一 mini 尺寸；打开=蓝色链接按钮（listBtnOpen），删除=miniBtnDanger。
  assert.match(listSlice, /rowBusyDisabled \? styles\.buttonDisabled : styles\.listBtnOpen/, 'T-U14h：打开用品牌色链接按钮（原型 button.link）')
  assert.match(listSlice, /style: styles\.miniBtnDanger, onClick: deleteRow \}, '确认删除'\)/, 'T-U14h：确认删除用危险实底样式')
  assert.match(listSlice, /rowBusyDisabled \? styles\.buttonDisabled : styles\.miniBtnDanger/, 'T-U14h：删除未确认态用危险描边样式')
  assert.match(listSlice, /再次点击「确认删除」才会删除该模板/, '两段式删除提示')
  assert.match(listSlice, /✕ /, '行状态失败标记 ✕（不只靠颜色）')
  assert.match(listSlice, /✓ /, '行状态成功标记 ✓')
  assert.match(listSlice, /⚠ /, '行状态警示标记 ⚠')
  // 主行选中态高亮（打开模板=点击主行）。
  assert.match(listSlice, /style: active \? styles\.tplRowProtoActive : styles\.tplRowProto/, 'T-U14h：选中行高亮（原型左侧 3px 品牌色条 + bgLayer2）')
  assert.equal(
    listSlice.split('if (typeof props.onSelect === \'function\') props.onSelect(id)').length - 1,
    2,
    '打开语义两处同源（主行 + 行级打开按钮）',
  )
})

test('G8b TemplateDetail 顶部工具栏动作与校验违规定位按钮', () => {
  assert.match(templateDetailSource, /'校验模板'\)/)
  assert.ok(templateDetailSource.includes("'保存模板 / 重命名'"))
  assert.match(templateDetailSource, /'确认删除模板'\)/)
  assert.match(templateDetailSource, /'再次点击「确认删除模板」才会删除该模板'/, '详情两段式删除')
  // 校验违规含 nodeId → 红描边卡（P2b）内可点「定位」按钮（selectNode + 检查器滚动定位）。
  assert.match(
    templateDetailSource,
    /violation\.nodeId !== null && violation\.nodeId !== undefined[\s\S]{0,900}selectNode\(violation\.nodeId, '\/'\)[\s\S]{0,300}inspectorScrollIntoView\(inspectorRef\)/,
    '违规 nodeId 条目渲染定位按钮并联动选中',
  )
  assert.match(templateDetailSource, /h\(\s*'div',\s*\{ style: styles\.violationProto \}/, 'T-U14h：违规区对齐原型红框卡（violationProto）')
  assert.match(templateDetailSource, /style: styles\.violationJump,[\s\S]{0,400}textOf\(violation\.nodeId\)/, 'T-U14h：违规条目节点名=蓝色下划线定位按钮')
  assert.match(templateDetailSource, /'点击上方流程图卡片（或下方速选按钮）选中节点，属性将在此分组显示并编辑：'/, 'T-U14h：模板面检查器空态提示对齐原型')
})

// ===================== G9：安全扫描 =====================

test('G9 安全扫描：无 innerHTML/dangerouslySetInnerHTML/eval/new Function/javascript:；POST 唯一；新样式键已登记', () => {
  assert.equal(clientSource.includes('dangerouslySetInnerHTML'), false)
  assert.equal(clientSource.includes('innerHTML'), false)
  assert.equal(clientSource.includes('javascript:'), false)
  assert.equal(/(^|[^.\w])eval\(/.test(clientSource), false, '不得出现 eval(')
  assert.equal(clientSource.includes('new Function('), false, 'client.js 自身不得出现 new Function(')
  const lockedVerb = ['P', 'O', 'S', 'T'].join('')
  assert.equal(
    clientSource.split("method: '" + lockedVerb + "'").length - 1,
    1,
    '全文件保持恰 1 处新建模板 POST 字面量',
  )
  // T-U14g 新增样式键必须登记在 createStyles（不得引用未登记键）。
  const createStylesStart = clientSource.indexOf('function createStyles(')
  const createStylesSlice = clientSource.slice(createStylesStart, clientSource.indexOf('function useStore(', createStylesStart))
  for (const key of [
    'inspectorGrid',
    'inspectorCard',
    'inspectorCardTitle',
    'inspectorRow',
    'inspectorLabel',
    'inspectorBar',
    'collapseHead',
    'collapseBody',
    'nodeMiniRow',
    'nodeMiniRowActive',
    'nodeMiniDot',
    'edgeMiniRow',
    'rowDangerBtn',
    'rowDangerGhost',
    'inspectorInput',
    'rowOpenBtn',
    'primaryBtn',
    'violationBox',
  ]) {
    assert.ok(createStylesSlice.includes(key + ': {'), '样式键 ' + key + ' 必须登记于 createStyles')
  }
  // 事件属性白名单：新增交互元素仅 onClick/onKeyDown 且为原生 button。
  const eventProps = clientSource.match(/\son[A-Z][A-Za-z]+(?==)/g) || []
  for (const prop of new Set(eventProps)) {
    assert.ok(
      prop === 'onClick' || prop === 'onKeyDown' || prop === 'onChange' || prop === 'onInput' || prop === 'onSubmit',
      '事件属性越界：' + prop,
    )
  }
})

// ===================== G10：视觉修正轮（lead 真机截图复核） =====================

test('G10 检查器分组网格：auto-fit 280px 列（1440 视口 3 列、窄容器单列）+ 卡片/输入不溢出', () => {
  assert.match(
    clientSource,
    /gridTemplateColumns: 'repeat\(auto-fit, minmax\(280px, 1fr\)\)'/,
    'inspectorGrid auto-fit 280px（列不窄于 280px，1440 视口 3 列 / <640px 单列）',
  )
  assert.match(
    clientSource,
    /inspectorCard: \{[\s\S]{0,400}minWidth: '0'/,
    'inspectorCard minWidth:0（网格卡片可收缩，内容不撑破列）',
  )
  assert.match(
    clientSource,
    /inspectorInput: \{\s*\/\/[^\n]*\n\s*\/\/[^\n]*\n\s*width: '100%'/,
    'inspectorInput 宽度占满列（解决 4 列窄卡挤压/截断）',
  )
  assert.match(
    clientSource,
    /inspectorInput: \{[\s\S]{0,300}boxSizing: 'border-box'/,
    'inspectorInput boxSizing:border-box',
  )
  // 检查器行内输入使用 inspectorInput（不再用表单行语义的 styles.input）。
  assert.match(templateDetailSource, /style: styles\.inspectorInput,/)
})

test('G10b agentOptions 行可视 label 用短名（provider/model/…），路径仍 agentOptions.*', () => {
  const view = clientExports.__templatePanel.nodeInspectorGroups(
    {
      id: 'n1',
      type: 'session',
      title: '架构',
      prompt: '做架构',
      agentOptions: {
        provider: 'deepseek',
        model: 'flash',
        reasoningEffort: 'high',
        maxTokens: 4096,
        subagentDepth: 3,
      },
    },
    '/',
  )
  const rows = rowsByPath(view)
  // 路径不变（applyInspectorSet 写入落点 / JSON 轨 / 既有取值断言全部以 path 为键）。
  assert.equal(rows['agentOptions.provider'].path, 'agentOptions.provider')
  // 可视 label 短名：不再拼 'agentOptions.' 前缀。
  assert.equal(rows['agentOptions.provider'].label, 'provider')
  assert.equal(rows['agentOptions.reasoningEffort'].label, 'reasoningEffort')
  assert.equal(rows['agentOptions.maxTokens'].label, 'maxTokens')
  assert.equal(rows['agentOptions.subagentDepth'].label, 'subagentDepth')
  assert.equal(rows['agentOptions.model'].label, 'model')
  assert.equal(
    clientSource.includes("inspectorRow(node, agentPath, 'agentOptions.' + agentKey"),
    false,
    '不再用 agentOptions. 前缀拼可视 label',
  )
})

test('G10c 模板画布限高：TemplateGraph 透传 viewportStyle（maxHeight 320px），未透传路径输出不变', () => {
  const templateGraphStart = clientSource.indexOf('function TemplateGraph(props)')
  const templateGraphSlice = clientSource.slice(templateGraphStart, clientSource.indexOf('function TemplateDetail('))
  assert.match(templateGraphSlice, /viewportStyle: \{ maxHeight: '320px' \}/, '模板画布视口限高 320px')
  // flowGraphView 与 subplanCanvasView 两个视口合并点同语义；未透传时保持原 styles.graphViewport。
  assert.equal(
    clientSource.split('Object.assign({}, styles.graphViewport, inter.viewportStyle)').length - 1,
    2,
    'flowGraphView 主视口与 subplanCanvasView 视口各一处 viewportStyle 合并点',
  )
  assert.match(
    clientSource,
    /\? Object\.assign\(\{\}, styles\.graphViewport, inter\.viewportStyle\)\s*\n\s*: styles\.graphViewport/,
    '未透传 viewportStyle 时回退原样式（flow_*/run 面输出不变）',
  )
})

// ===================== G11：占位符静态分析 / 通用执行键小节 / 显示全部键（视觉复核轮） =====================

test('G11 inspectorPlaceholderNames：prompt 占位符去重提取（静态分析，双大括号内键名）', () => {
  const names = clientExports.__templatePanel.inspectorPlaceholderNames('分析 {{topic}} 并引用 {{nodes.plan.id}}，再回 {{topic}}')
  assert.deepEqual(names, ['topic', 'nodes.plan.id'], '去重保序')
  assert.deepEqual(clientExports.__templatePanel.inspectorPlaceholderNames('无占位符 {{ }} {{}}'), [])
  assert.deepEqual(clientExports.__templatePanel.inspectorPlaceholderNames(null), [])
  assert.deepEqual(clientExports.__templatePanel.inspectorPlaceholderNames(42), [])
})

test('G11b 检查器小节源锚：占位符 chips / 通用执行键折叠小节 / 显示全部已知键开关 / 换节点复位', () => {
  // T-U14h（对齐 prototype）：占位符行改为「模板占位符」+ chip 胶囊；移除了原型的「显示全部已知键」「通用执行键」附加折叠。
  assert.match(clientSource, /inspectorPlaceholderNames\(groupRows\[inputIndex\]\.value\)/, 'chips 数据源=输入组 textarea 值')
  assert.match(templateDetailSource, /'模板占位符'/, 'T-U14h：占位符行标签对齐原型')
  assert.match(templateDetailSource, /Object\.assign\(\{\}, styles\.chipProto,/, 'T-U14h：占位符用 chipProto 胶囊样式')
  assert.equal(templateDetailSource.includes("' 通用执行键（'"), false, 'T-U14h：移除原型不存在的通用执行键折叠小节')
  assert.equal(templateDetailSource.includes("'显示全部已知键（'"), false, 'T-U14h：移除原型不存在的显示全部已知键开关')
  assert.match(clientSource, /function toggleGroupAllKeys\(groupId\)/, '组内开关切换函数')
  // 换节点复位组内开关（P0-2 默认口径不跨节点残留）。
  assert.match(templateDetailSource, /showAllKeysPair\[1\]\(\{\}\)[\s\S]{0,80}commonExecOpenPair\[1\]\(false\)/, 'selectNode 复位两组开关')
})

// ===================== G12：运行面检查器有值才渲染（概览/诊断不铺空行） =====================

test('G12 RunNodeInspector 概览/诊断：有值才渲染 + 诊断空态一行（不铺「—」占位）', () => {
  const inspectorStart = clientSource.indexOf('function RunNodeInspector(')
  const inspectorSlice = clientSource.slice(inspectorStart, inspectorStart + 8000)
  // T-U14h r2（P0-04）：概览并入头部（无独立「概览」卡）；四卡 = 运行状态 / 诊断 / 会话 / 输出预览。
  assert.equal(inspectorSlice.includes("'概览'"), false, '无独立概览卡（并入头部）')
  for (const title of ['运行状态', '诊断', '会话', '输出预览']) {
    assert.ok(inspectorSlice.includes(title), '检查器四卡含「' + title + '」')
  }
  assert.equal(inspectorSlice.includes('运行状态 / 诊断'), false, '不再合并运行状态与诊断')
  assert.match(
    inspectorSlice,
    /typeof node\.attempts === 'number' && node\.attempts > 0\s*\?\s*kvRow\(/,
    'attempts 仅 >0 时渲染',
  )
  assert.match(inspectorSlice, /typeof node\.durationMs === 'number'\s*\?\s*kvRow\(/, 'durationMs 仅数值时渲染')
  // T-U14h：会话独立成卡（对齐原型三列检查器）——无 sessionId 显式「无会话」，有值才渲染 SessionCell。
  assert.match(
    inspectorSlice,
    /node\.sessionId === null \|\| node\.sessionId === undefined \|\| node\.sessionId === ''\s*\?/,
    'sessionId 有值才渲染（无值显式无会话）',
  )
  assert.match(inspectorSlice, /textOf\(node\.errorCode\) !== ''\s*\?\s*kvRow\(/, 'errorCode 有值才渲染')
  assert.match(inspectorSlice, /textOf\(node\.errorMessage\) !== ''\s*\?\s*h\('pre', \{ style: styles\.runPreErr \}/, 'errorMessage 有值才渲染（红边多行 pre）')
  assert.match(
    inspectorSlice,
    /nodeGates\.length === 0 && textOf\(node\.errorCode\) === '' && textOf\(node\.errorMessage\) === ''\s*\?\s*h\('div', \{ style: styles\.dim \}, '（无诊断信息）'\)/,
    '诊断全空时一行 dim 空态',
  )
  // 注释里允许提及「—」历史语义；断言收敛为渲染层不产出「—」文本值（空值行直接不渲染）。
  assert.equal(inspectorSlice.includes(", '—')"), false, '概览/诊断不渲染「—」占位行')
})

// ===================== G13：模板子计划下钻接线（P1-2） =====================

test('G13 模板子计划下钻：默认 100% 无自动缩放（r2 P1-a）+ focusPath/onFocus + ⤓ 下钻按钮 + 焦点复位', () => {
  const templateGraphStart = clientSource.indexOf('function TemplateGraph(props)')
  const templateGraphSlice = clientSource.slice(templateGraphStart, clientSource.indexOf('function TemplateDetail('))
  // r2（P1-a）：取消首挂自动 fit——默认 100%；「适应宽度」仅按钮触发；工具栏常显缩放%。
  assert.equal(/React\.useEffect/.test(templateGraphSlice), false, 'TemplateGraph 无挂载自动缩放副作用')
  assert.match(templateGraphSlice, /var zoomPair = React\.useState\(1\)/, '初始缩放 100%')
  assert.match(
    templateGraphSlice,
    /取消首挂自动 fit——默认 100% 展示/,
    '默认 100% 展示注释锚（fitWidth 语义不变）',
  )
  assert.equal(
    clientSource.split(/view\.templateMode === true\s*\n\s*\? h\('span', \{ style: styles\.dim \}, '缩放 ' \+ Math\.round\(zoom \* 100\) \+ '%'\)/).length - 1,
    2,
    '模板画布两处（主图/子图画布）工具栏常显当前缩放%',
  )
  assert.match(templateGraphSlice, /focusPath: typeof props\.focusPath === 'string' \? props\.focusPath : ''/, '焦点透传')
  assert.match(
    templateGraphSlice,
    /onFocus: typeof props\.onFocus === 'function' \? props\.onFocus : null/,
    '焦点回调透传（面包屑回到该层）',
  )
  // 检查器标题行「⤓ 下钻子计划」→ subplanFocus。
  assert.match(templateDetailSource, /function drillIntoSubplan\(\)/, '下钻函数')
  assert.match(
    templateDetailSource,
    /subplanFocusPair\[1\]\(targetPath\)/,
    '下钻写焦点 = targetPath（basePath + 节点 id）',
  )
  assert.match(templateDetailSource, /var targetPath = basePath \+ '\/' \+ String\(selectedNode\.id\)/, 'targetPath = basePath + 节点 id')
  assert.match(templateDetailSource, /firstTemplateNodeIdAtPath\(flow, targetPath\)/, '下钻同时定位子层首节点')
  assert.match(templateDetailSource, /if \(firstNodeId !== ''\) selectNode\(firstNodeId, targetPath\)/, '一次下钻同步选中 + 检查器到子层')
  assert.match(templateDetailSource, /'⤓ 下钻子计划'/, '下钻按钮文案')
  assert.match(templateDetailSource, /var selectedNodeHasSubplan =/, '有子计划才显示下钻按钮')
  // 画布渲染接线 + 模板切换复位焦点（不跨模板残留）。
  assert.match(templateDetailSource, /focusPath: subplanFocus,/, 'TemplateGraph 焦点接线')
  // T-U14h：画布下钻卡片 onDrill 交回 nodeId（无前导 '/'），onFocus 必须归一成 '/<id>' 才能命中 subplans[].path。
  assert.match(
    templateDetailSource,
    /text !== '' && text\.charAt\(0\) !== '\/' \? '\/' \+ text : text/,
    '画布下钻 nodeId 补前导斜杠（否则 focusPlanOf 落空：面包屑变了、画布仍在根层）',
  )
  assert.match(templateDetailSource, /if \(prevKey !== templateKey\) subplanFocusPair\[1\]\(''\)/, '模板切换复位下钻焦点')
  // 子图画布模板态标题（模板模式文案，不带运行态语义）。
  assert.match(
    clientSource,
    /'模板流程图（子计划 ' \+ textOf\(focusPlan\.planId\) \+ ' · ' \+ scopedNodes\.length \+ ' 节点 \/ ' \+ scopedEdges\.length \+ ' 边）'/,
    '子图画布焦点层标题',
  )
  assert.match(clientSource, /: '模板流程图（' \+ nodes\.length \+ ' 节点 \/ ' \+ edges\.length \+ ' 边）'/, '子图画布根层标题')
})

// ===================== G14：模板模式标题/图例口径（视觉复核轮） =====================

test('G14 模板模式图面：标题不带「只读/缩放」+ 运行图例隐藏 + 提示文案切换', () => {
  assert.match(
    clientSource,
    /\? '模板流程图（' \+ nodes\.length \+ ' 节点 \/ ' \+ edges\.length \+ ' 边）'\s*\n\s*: '流程图（只读 ·/,
    '主图标题模板态分支',
  )
  assert.match(
    clientSource,
    /view\.templateMode === true\s*\n\s*\? null\s*\n\s*: h\(\s*'div',\s*\{ style: styles\.graphLegend \}/,
    '模板模式隐藏运行图例',
  )
  assert.match(clientSource, /\? 'Ctrl\/⌘\+滚轮 缩放 · 点节点查看\/编辑属性'/, '模板态工具栏提示')
})

// ===================== G15：列表动作顺序 / 危险两段式 / 速选折叠 / 占位语义 =====================

test('G15 TemplateList 动作顺序（打开→复制→重命名→校验→删除）+ 详情两段删除危险样式 + 速选折叠 + 占位提示', () => {
  const listStart = clientSource.indexOf('function TemplateList(props)')
  const listSlice = clientSource.slice(listStart, clientSource.indexOf('function TemplateGraph('))
  const order = [
    listSlice.indexOf("'打开'"),
    listSlice.indexOf("'复制'"),
    listSlice.indexOf("'重命名'"),
    listSlice.indexOf("'校验'"),
    listSlice.indexOf("'删除'"),
  ]
  for (const at of order) assert.ok(at > 0, '动作存在')
  assert.ok(order.every((at, index) => index === 0 || at > order[index - 1]), '动作顺序：打开→复制→重命名→校验→删除')
  assert.ok(listSlice.indexOf("'确认删除'") > 0, '两段式确认按钮存在（确认分支先渲染，不参与顺序断言）')

  // 详情页 stickyBar 两段删除同样用危险样式（视觉一致）。
  // T-U14h：详情删除两段式样式对齐原型（确认态红实底 miniBtnDanger + inline；未确认态 miniBtnDanger 红描边）。
  assert.match(templateDetailSource, /Object\.assign\(\{\}, styles\.miniBtnDanger, \{ background: tv\(TOKENS\.error\), color: '#0b0c10', fontWeight: '600', height: '24px' \}\), onClick: deleteTemplate \}, '确认删除模板'\)/)
  assert.match(templateDetailSource, /style: busyOn \? styles\.buttonDisabled : styles\.miniBtnDanger,\s*disabled: busyOn,\s*onClick: function \(\) \{\s*deleteConfirmPair\[1\]\(true\)/s, 'T-U14h：详情删除未确认态红描边 + busy 防重')

  // T-U14h（对齐原型）：未选中时才显示根节点速选胶囊；选中后不再常驻速选折叠开关。
  assert.equal(templateDetailSource.includes('节点速选（键盘可达后备）'), false, 'T-U14h：移除原型不存在的节点速选折叠开关')
  assert.match(templateDetailSource, /selectedNode === null\s*\n\s*\? h\(\s*\n\s*'div',\s*\n\s*\{ style: styles\.hintLine \}/, 'T-U14h：空态提示对齐原型')

  // 检查器占位语义（值缺省行不常显，编辑控件的占位提示替代「—」占位）。
  assert.match(clientSource, /placeholder: rowHasValue \? '' : '（留空 = 不设置）'/, '文本/数字输入占位')
  assert.match(clientSource, /placeholder: inspectorRowHasValue\(row\.value\) \? '' : '（未设置）'/, 'textarea 占位')
  assert.match(clientSource, /placeholder: '（JSON，空 = 删除）'/, 'JSON 轨占位（空串删键语义）')
})

// ===================== G16：r2 P1-b 模板画布单层渲染 + ▣ 徽标 =====================

test('G16 subplanParentsAt + 模板画布全部展开（嵌套框 + 从属箭头）+ ▣ 含子计划徽标', () => {
  const template = {
    flow: {
      nodes: [
        { id: 'start', type: 'start' },
        { id: 'arch', type: 'session', config: { subplan: { mode: 'declared', nodes: [{ id: 'sub1', type: 'session' }], edges: [] } } },
      ],
      edges: [{ from: 'start', to: 'arch' }],
    },
  }
  const view = clientExports.__templatePanel.templateFlowView(template, null, null)
  // 当前层（根）带子计划的节点集：只有 arch（sub1 属 '/arch' 层）。
  const parents = clientExports.__templatePanel.subplanParentsAt(view, '/')
  assert.deepEqual(Object.keys(parents), ['arch'], '根层 ▣ 徽标集 = {arch}')
  const parentsDeep = clientExports.__templatePanel.subplanParentsAt(view, '/arch')
  assert.deepEqual(parentsDeep, {}, '/arch 层无更深层子计划 → 空集')
  assert.deepEqual(clientExports.__templatePanel.subplanParentsAt(null, '/'), {}, '空输入容错')

  // 模板态 subplanCanvasView：与运行面同口径全部展开（嵌套框 + 从属箭头），不再切焦点才看子计划。
  const inter = {
    setZoom: () => {},
    onDrill: () => {},
    onNodeClick: () => {},
    focusPath: '',
  }
  const stylesStub = {
    section: { display: 'block' },
    sectionTitle: {},
    graphToolbar: {},
    graphBtn: {},
    graphViewport: {},
    dim: {},
    graphLegend: {},
  }
  const canvas = clientExports.__runTree.subplanCanvasView(view, 1, makeFakeH(), stylesStub, inter)
  assert.ok(canvas, '模板态子图画布可渲染')
  const serialized = serializeTree(canvas)
  assert.ok(serialized.indexOf('子计划 arch#1') !== -1, '模板态根视图直接画出子计划框（全部展开）')
  assert.ok(serialized.indexOf('▣ 含子计划') !== -1 || serialized.indexOf('⤳1') !== -1, '模板态根卡片带子计划徽标')
  const subplanCanvasStart = clientSource.indexOf('function subplanCanvasView(')
  const subplanCanvasSlice = clientSource.slice(subplanCanvasStart, clientSource.indexOf('function FlowGraph(props)'))
  assert.match(
    subplanCanvasSlice,
    /subplanFramesGeometry\(scopedNodes, scopedEdges, view\.subplans, originPath, canvasMetrics\)/,
    '模板态 geometry 走 subplanFramesGeometry（全部展开）',
  )
  assert.equal(subplanCanvasSlice.indexOf('宽度为 0 的单层分支'), -1, '不得回退到单层分支')
  assert.match(subplanCanvasSlice, /if \(view\.templateMode === true\) \{[\s\S]{0,160}mainOpts\.subplanBadge = '▣ 含子计划'/, 'T-U14h：模板态 mainOpts 注入（含 templateVisual）')
  assert.match(subplanCanvasSlice, /点卡片查看属性 · ▣ 卡片下钻子计划/, '模板态画布提示')
  assert.match(clientSource, /var badgeWide = subplanBadge !== null/, '徽标宽度按文案分档（宽徽标 72px）')
  assert.match(clientSource, /var badgeText = badgeWide \? subplanBadge : '子计划 ▸'/, 'run 面缺省徽标不变')

  // 运行面（templateMode 缺省）仍走 subplanFramesGeometry 嵌套框语义。
  const runView = {
    engineFace: 'dag',
    nodes: [{ id: 'arch', type: 'session' }],
    edges: [],
    subplans: [{ planId: 'arch#1', parentPath: '/', parentNodeId: 'arch', path: '/arch', nodes: [{ id: 'sub1', type: 'session' }], edges: [] }],
  }
  const runCanvas = clientExports.__runTree.subplanCanvasView(runView, 1, makeFakeH(), stylesStub, { setZoom: () => {} })
  const runSerialized = serializeTree(runCanvas)
  assert.ok(runSerialized.indexOf('子计划框') !== -1, 'run 面嵌套子计划框语义不变（T-U14c 锚）')
})

// ===================== G17：r2 P2a 检查器 subplan 摘要 + r4 onChildFailed 节点级真键 + outputPolicy JSON 轨 =====================

test('G17 nodeInspectorGroups：subplanSummary 紧凑摘要 + onChildFailed select 写节点级真键 + outputPolicy JSON 轨入通用执行键', () => {
  const node = {
    id: 'arch',
    type: 'session',
    title: '架构',
    config: {
      subplan: { mode: 'declared', share: 0.3, nodes: [{ id: 'sub1' }, { id: 'sub2' }], edges: [{ from: 'sub1', to: 'sub2' }] },
      onChildFailed: 'fail',
      outputPolicy: { combine: 'own' },
    },
  }
  const view = clientExports.__templatePanel.nodeInspectorGroups(node, '/')
  const rows = rowsByPath(view)
  const summaryRow = rows['config.subplan']
  assert.equal(summaryRow.kind, 'subplanSummary', 'subplan 行 = 紧凑只读摘要（不再是大 JSON textarea）')
  assert.ok(
    summaryRow.value.indexOf('mode=declared') !== -1 && summaryRow.value.indexOf('2 节点') !== -1 && summaryRow.value.indexOf('share=0.3') !== -1,
    '摘要含 mode/节点数/share',
  )
  assert.equal(summaryRow.value.indexOf('JSON 轨可全量编辑'), -1, '摘要为紧凑 chips 文案（不再长句）')
  // r4：onChildFailed 是节点级 config 键（schema SUBPLAN_KEYS 闭集仅 mode/share/nodes/edges）。
  assert.equal(rows['config.onChildFailed'].kind, 'select', 'onChildFailed = select 三形状')
  assert.deepEqual(rows['config.onChildFailed'].options, ['', 'fail', 'degrade', 'ask'])
  assert.equal(rows['config.onChildFailed'].value, 'fail')
  assert.equal(
    rows['config.onChildFailed'] !== undefined && view.groups.find((group) => group.id === 'advanced').rows.some((row) => row.path === 'config.onChildFailed'),
    false,
    'onChildFailed 声明 subplan 时为已知键，不落高级未知键',
  )
  // outputPolicy 归入通用执行键（不落高级未知键）；r4：值是对象 → JSON 轨。
  const executionGroup = view.groups.find((group) => group.id === 'execution')
  const outputPolicyRow = executionGroup.commonRows.find((row) => row.path === 'config.outputPolicy')
  assert.ok(outputPolicyRow, 'outputPolicy 入通用执行键')
  assert.equal(outputPolicyRow.kind, 'json', 'r4：outputPolicy 对象值走 JSON 轨（text 会显示 [object Object]）')
  assert.deepEqual(outputPolicyRow.value, { combine: 'own' })
  assert.equal(
    view.groups.find((group) => group.id === 'advanced').rows.some((row) => row.path === 'config.outputPolicy'),
    false,
    'outputPolicy 不落高级未知键',
  )
  // subplanSummaryText 纯函数直测（空形状容错）。
  assert.equal(clientExports.__templatePanel.subplanSummaryText(null), '（subplan 非 object）')
})

// ===================== G18：r2 P2b 保存按钮 dirty 主动作 + 违规红框卡 =====================

test('G18 保存按钮 dirty 转主动作（primaryBtn）+ 违规条目红描边卡（violationBox）', () => {
  assert.match(
    templateDetailSource,
    /style: busyOn \? styles\.buttonDisabled : draftDirty \? styles\.miniBtnPrimary : styles\.protoBtn,\s*disabled: busyOn,\s*onClick: saveTemplate/s,
    'T-U14h：保存按钮 dirty → 品牌实底主动作（miniBtnPrimary），否则 protoBtn',
  )
  assert.match(clientSource, /primaryBtn: \{[\s\S]{0,400}background: tv\(TOKENS\.brand\)/, 'primaryBtn 实底品牌色登记')
  assert.match(clientSource, /violationBox: \{[\s\S]{0,400}border: '1px solid ' \+ tv\(TOKENS\.error\)/, 'violationBox 红描边卡登记')
})

// ===================== G19：r4 编辑正确性——onChildFailed 写节点级真键，编辑后内核校验通过 =====================

test('G19 onChildFailed 编辑正确性：select 写 config.onChildFailed（节点级真键）→ validateFlowDefinition 通过；旧落点 config.subplan.onChildFailed 被内核拒绝', () => {
  const makeFlow = () => ({
    id: 'flow-onchildfailed',
    title: '子计划失败策略',
    nodes: [
      { id: 'start', type: 'start' },
      {
        id: 'arch',
        type: 'session',
        title: '父节点',
        config: {
          prompt: '父节点任务',
          subplan: {
            mode: 'declared',
            nodes: [
              { id: 'sub-start', type: 'start' },
              { id: 'w', type: 'session', title: '叶子', config: { prompt: '叶子任务' } },
              { id: 'sub-end', type: 'end' },
            ],
            edges: [
              { from: 'sub-start', to: 'w' },
              { from: 'w', to: 'sub-end' },
            ],
          },
        },
      },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'arch' },
      { from: 'arch', to: 'end' },
    ],
  })

  // ① 检查器 select 行存在且落点是节点级真键（includeEmpty 全矩阵：未设值行收 hiddenRows）。
  const view = clientExports.__templatePanel.nodeInspectorGroups(makeFlow().nodes[1], '/', { includeEmpty: true })
  const row = view.groups.find((group) => group.id === 'execution').rows.find((r) => r.path === 'config.onChildFailed')
  assert.ok(row, 'execution 组有 config.onChildFailed select 行')
  assert.equal(row.kind, 'select')

  // ② 模拟 select 编辑（fields 轨）：draft 副本上 applyInspectorSet 写 'degrade'。
  const draft = JSON.parse(JSON.stringify(makeFlow().nodes[1]))
  clientExports.__templatePanel.applyInspectorSet(draft, 'config.onChildFailed', 'degrade')
  assert.equal(draft.config.onChildFailed, 'degrade', '写入节点级 config.onChildFailed')
  assert.equal(draft.config.subplan.onChildFailed, undefined, '不再写入非法的 config.subplan.onChildFailed')

  // ③ 回灌 flow 后内核校验通过（dag 面；onChildFailed 与 subplan 同用合法）。
  const flowEdited = makeFlow()
  flowEdited.nodes[1] = draft
  const compiled = flowCore.validateFlowDefinition(flowEdited, { engineFace: 'dag' })
  assert.ok(compiled && compiled.flow, 'validateFlowDefinition 编译通过（不抛、产物存在）')

  // ④ 对照：旧 r2 落点（config.subplan.onChildFailed）写入后内核必须拒绝——锁死回归。
  const draftBad = JSON.parse(JSON.stringify(makeFlow().nodes[1]))
  clientExports.__templatePanel.applyInspectorSet(draftBad, 'config.subplan.onChildFailed', 'degrade')
  assert.equal(draftBad.config.subplan.onChildFailed, 'degrade')
  const flowBad = makeFlow()
  flowBad.nodes[1] = draftBad
  let bad = null
  try {
    flowCore.validateFlowDefinition(flowBad, { engineFace: 'dag' })
  } catch (error) {
    bad = error
  }
  assert.ok(bad !== null, 'config.subplan.onChildFailed（非法键）被内核 fail-closed 拒绝')
  assert.match(String(bad && bad.message), /subplan|SUBPLAN|E_DSL/i, '拒绝信息指向 subplan 键闭集')

  // ⑤ 基线：未声明 subplan 的节点写 onChildFailed → ORPHAN 拒绝（select 只在声明 subplan 时登记/展示的依据）。
  const flowOrphan = makeFlow()
  flowOrphan.nodes[1] = { id: 'arch', type: 'session', title: '父节点', config: { prompt: '父节点任务', onChildFailed: 'fail' } }
  let orphan = null
  try {
    flowCore.validateFlowDefinition(flowOrphan, { engineFace: 'dag' })
  } catch (error) {
    orphan = error
  }
  assert.ok(orphan !== null, '无 subplan 的 onChildFailed 被内核 ORPHAN 拒绝')
  assert.match(String(orphan && orphan.message), /onChildFailed|SUBPLAN_ORPHAN/i)
})

// ===================== G20：r4 编辑正确性——outputPolicy 对象 JSON 轨往返无损 =====================

test('G20 outputPolicy JSON 轨对象往返无损：JSON.parse(templateJsonText(value)) 深等 + applyInspectorSet 回写不破坏形状', () => {
  const node = {
    id: 'arch',
    type: 'session',
    title: '架构',
    config: {
      subplan: { mode: 'declared', nodes: [{ id: 'sub1' }], edges: [] },
      outputPolicy: { combine: 'own' },
    },
  }
  const view = clientExports.__templatePanel.nodeInspectorGroups(node, '/')
  const row = view.groups.find((group) => group.id === 'execution').commonRows.find((r) => r.path === 'config.outputPolicy')
  assert.ok(row, 'outputPolicy 行在通用执行键')
  assert.equal(row.kind, 'json', 'r4：对象值走 JSON 轨')

  // ① 显示文本 = 序列化 JSON（不是 [object Object]）。
  const text = clientExports.__templatePanel.templateJsonText(row.value)
  assert.match(text, /"combine"\s*:\s*"own"/, 'textarea 显示合法 JSON 文本')
  assert.equal(text.indexOf('[object Object]'), -1)

  // ② 模拟 JSON 轨编辑：用户改 combine → child，解析回写（buildNodeFromFields 同路径）。
  const editedText = text.replace('"own"', '"child"')
  const parsed = JSON.parse(editedText)
  const draft = JSON.parse(JSON.stringify(node))
  clientExports.__templatePanel.applyInspectorSet(draft, 'config.outputPolicy', parsed)
  assert.deepEqual(draft.config.outputPolicy, { combine: 'child' }, '对象回写保持对象形状')

  // ③ 回灌 flow 后内核校验通过（SUBPLAN_OUTPUT_POLICY_KEYS：combine ∈ own|child）。
  const flow = {
    id: 'flow-outputpolicy',
    title: '输出策略',
    nodes: [
      { id: 'start', type: 'start' },
      {
        id: 'arch',
        type: 'session',
        title: '父节点',
        config: {
          prompt: '父节点任务',
          subplan: {
            mode: 'declared',
            nodes: [
              { id: 'sub-start', type: 'start' },
              { id: 'w', type: 'session', title: '叶子', config: { prompt: '叶子任务' } },
              { id: 'sub-end', type: 'end' },
            ],
            edges: [
              { from: 'sub-start', to: 'w' },
              { from: 'w', to: 'sub-end' },
            ],
          },
          outputPolicy: { combine: 'child' },
        },
      },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'arch' },
      { from: 'arch', to: 'end' },
    ],
  }
  const compiled = flowCore.validateFlowDefinition(flow, { engineFace: 'dag' })
  assert.ok(compiled && compiled.flow, 'validateFlowDefinition 编译通过（outputPolicy {combine:"child"} 合法）')

  // ④ 空文本 = 删键（JSON 轨空语义）。
  const draftDelete = JSON.parse(JSON.stringify(node))
  clientExports.__templatePanel.applyInspectorSet(draftDelete, 'config.outputPolicy', '')
  assert.equal(draftDelete.config.outputPolicy, undefined, '空值删键')
})
