// URE T-U14b（阶段 1）：面板 dag run 节点树 —— 离线用例。
// 运行时断言仿 test/ure-notify-panel.test.mjs（loadClientExports + 假 h + walkTree）；
// panel-view 夹具仿 test/m1-panel-view.test.mjs（真实 JournalWriter + 真实引擎 + readRun）。
// 不改任何既有测试文件；既有面板契约（A65 / 通知区）由其原文件继续把守。
import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { mkdir, mkdtemp } from 'node:fs/promises'

import { createEngine, JournalWriter, JOURNAL_EVENT, verifyJournal } from '../flow-core/index.js'
import { createPanelView, projectRun, projectRunSummary, projectSubplans } from '../lib/panel-view.js'
import { createAnchorStore } from '../lib/anchor-store.js'

const TEST_DIR = path.dirname(fileURLToPath(import.meta.url))
const CLIENT_PATH = path.join(TEST_DIR, '..', 'client.js')
const FLOW_HASH = 'a'.repeat(64)

// ===================== client.js 视图断言辅助（仿 ure-notify-panel.test.mjs） =====================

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

/** 树序列化：文本/数字子节点按 HTML 文本转义——据此断言「动态串只进文本子节点，无未转义标记」。 */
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

/** 加载 client.js bundle（零构建 factory；不依赖浏览器/React；同 ure-notify-panel.test.mjs 口径）。 */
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

/** 阶段 2-⑨ 黄金比对：加载指定路径（阶段 1 快照）的 bundle。 */
function loadClientExportsFrom(clientPath) {
  return loadClientExports(clientPath)
}

function readClientSource() {
  return fs.readFileSync(CLIENT_PATH, 'utf8')
}

/** dag run 视图夹具（projectRun RunView 形状；outputPreview 仅 trusted 时由服务端给出）。 */
function makeDagRunView(overrides = {}) {
  return {
    runId: 'R-tu14b-dag',
    status: 'running',
    engineFace: 'dag',
    nodes: [
      { id: 'a', type: 'session', status: 'succeeded', outputPreview: 'OUTPUT-A-TEXT' },
      { id: 'b', type: 'judge', status: 'failed', outputPreview: 'OUTPUT-B-TEXT' },
    ],
    ...overrides,
  }
}

// ===================== ① dag 视图渲染节点树 =====================

test('[T-U14b-1] dag 视图渲染节点树：根行（runId+状态）+ 每节点一行（id/状态/type）+ 「节点树」标题', () => {
  const exports = loadClientExports()
  assert.equal(typeof exports.__runTree?.nodeTreeView, 'function', '测试缝 exports.__runTree.nodeTreeView 必须存在')
  const h = makeFakeH()
  const tree = exports.__runTree.nodeTreeView(makeDagRunView(), [], h, {})
  const texts = textsOf(tree)
  for (const expected of ['节点树（2）', 'R-tu14b-dag', 'running', 'a', 'succeeded', 'session', 'b', 'failed', 'judge']) {
    assert.ok(
      texts.some((text) => text === expected),
      `必须出现独立文本节点「${expected}」，实际文本节点：${JSON.stringify(texts)}`,
    )
  }
  // 未展开：展开箭头为 ▸
  assert.ok(texts.some((text) => text === '▸'), '收起态出现 ▸ 箭头')
})

// ===================== ② 展开才渲染 output =====================

test('[T-U14b-2] 展开才渲染 output：expandedIds=[] 无任何 output 文本；=[b] 只有 b 的 outputPreview 逐字出现', () => {
  const exports = loadClientExports()
  const h = makeFakeH()
  const collapsed = exports.__runTree.nodeTreeView(makeDagRunView(), [], h, {})
  const collapsedText = textJoined(collapsed)
  assert.equal(collapsedText.includes('OUTPUT-A-TEXT'), false, '未展开时 a 的 output 不得出现')
  assert.equal(collapsedText.includes('OUTPUT-B-TEXT'), false, '未展开时 b 的 output 不得出现')

  const expandedB = exports.__runTree.nodeTreeView(makeDagRunView(), ['b'], h, {})
  const expandedText = textJoined(expandedB)
  assert.equal(expandedText.includes('OUTPUT-B-TEXT'), true, '展开 b 后 outputPreview 必须逐字出现')
  assert.equal(expandedText.includes('OUTPUT-A-TEXT'), false, '展开 b 时 a 的 output 仍不得出现')
  assert.ok(textsOf(expandedB).some((text) => text === '▾'), '展开态出现 ▾ 箭头')
})

// ===================== ③ 无输出节点 + 不从别的字段兜底 =====================

test('[T-U14b-3] 展开后无 outputPreview → 「该节点无输出预览」；不从 outputs/事件文本兜底渲染', () => {
  const exports = loadClientExports()
  const h = makeFakeH()
  const runView = makeDagRunView({
    nodes: [
      {
        id: 'c',
        type: 'session',
        status: 'succeeded',
        // 恶意/兜底形状：服务端投影永不给出的字段——客户端不得据此渲染输出。
        outputs: { answer: 'LEAK-FROM-OUTPUTS' },
        payloadPreview: 'LEAK-FROM-PAYLOAD-PREVIEW',
        error: { message: 'LEAK-FROM-ERROR' },
      },
    ],
  })
  const tree = exports.__runTree.nodeTreeView(runView, ['c'], h, {})
  const joined = textJoined(tree)
  assert.ok(
    textsOf(tree).some((text) => text === '该节点无输出预览'),
    '展开后无 outputPreview 必须显示该节点无输出预览',
  )
  for (const leak of ['LEAK-FROM-OUTPUTS', 'LEAK-FROM-PAYLOAD-PREVIEW', 'LEAK-FROM-ERROR', 'answer']) {
    assert.equal(joined.includes(leak), false, `不得从别的字段兜底渲染输出：${leak}`)
  }
})

// ===================== ④ 不可信视图（trusted:false 形状，无 outputPreview 键） =====================

test('[T-U14b-4] 不可信视图：节点无 outputPreview（服务端 trusted 闸已收掉）时任何 expandedIds 都渲染不出 output', () => {
  const exports = loadClientExports()
  const h = makeFakeH()
  // trusted:false 形状：服务端 projectNode 仅 trusted 才投影 outputPreview——这里连原始 output 键都在节点上，
  // 但形状严格等于服务端投影（无 outputPreview 键）→ 客户端必须渲染不出任何 output 文本。
  const runView = makeDagRunView({
    status: 'corrupted',
    trusted: false,
    nodes: [{ id: 'x', type: 'session', status: 'succeeded', output: { secret: 'OUTPUT-X-SECRET' } }],
  })
  for (const expandedIds of [[], ['x']]) {
    const tree = exports.__runTree.nodeTreeView(runView, expandedIds, h, {})
    const joined = textJoined(tree)
    assert.equal(joined.includes('OUTPUT-X-SECRET'), false, `不可信视图不得渲染 output（expandedIds=${JSON.stringify(expandedIds)}）`)
    assert.equal(joined.includes('secret'), false, '不可信视图不得出现原始 output 键文本')
  }
})

// ===================== ⑤ Detail 按 engineFace 分流（T-U14g 后：dag=节点树联动 / flow=紧凑表+检查器） =====================

test('[T-U14b-5] Detail 按 engineFace 分流：dag → 节点树（onSelect 联动）；flow → 紧凑节点表 + 检查器（outputPreview 仅检查器按信任态显示）', () => {
  const source = readClientSource()
  // T-U14h r2（P0-05）：Detail 不再按 engineFace 分流旧 NodeTree —— flow/dag 共用同一紧凑节点表
  // （折叠区键 nodes；行点击按 id+path 联动；不再全量平铺 NodeRow/outputPreview）。
  const detailIndex = source.indexOf('function Detail(props)')
  const detailEnd = source.indexOf('function Panel(', detailIndex)
  const detailSource = source.slice(detailIndex, detailEnd > detailIndex ? detailEnd : detailIndex + 20000)
  assert.equal(detailSource.includes('h(NodeTree'), false, 'Detail 不再渲染旧 NodeTree（dag 亦走统一紧凑表）')
  assert.equal(/run\.engineFace === 'dag'\s*\?\s*collapseSection\('nodes'/.test(detailSource), false, '不再按 face 分流节点区')
  assert.match(
    detailSource,
    /collapseSection\('nodes', '节点（' \+ nodes\.length \+ '）'/,
    'flow/dag 共用节点表折叠区标题保留「节点（N）」前缀',
  )
  assert.match(detailSource, /return function \(\) \{ selectRunNode\(id, path\) \}/, 'flow/dag 紧凑表行点击选中（与图上点选联动，带 path）')
  assert.equal(source.includes('function NodeRow('), false, 'NodeRow 全量平铺组件随 T-U14g 移除（输出预览移入检查器，不再逐节点平铺）')
  const constantOutputLine =
    "typeof node.outputPreview === 'string' ? h('pre', { style: styles.pre }, node.outputPreview) : null,"
  assert.equal(source.includes(constantOutputLine), false, '旧 NodeRow 恒显示 output 行必须移除（改由检查器按信任态显示）')
  const inspectorStart = source.indexOf('function RunNodeInspector(')
  const inspectorEnd = source.indexOf('function Detail(props)')
  assert.ok(inspectorStart > 0 && inspectorEnd > inspectorStart, 'RunNodeInspector 定义存在')
  assert.match(
    source.slice(inspectorStart, inspectorEnd),
    /var previewText = typeof node\.outputPreview === 'string' \? node\.outputPreview : ''/,
    '检查器输出预览只读取节点投影的字符串 outputPreview（不可信 run 的节点无 outputPreview 字段 → 空串）',
  )
  assert.match(
    source.slice(inspectorStart, inspectorEnd),
    /previewText !== ''\s*\?\s*h\('pre'/,
    '检查器内 outputPreview 仅在非空时渲染（不可信 run 不渲染）',
  )
  // T-U14h r2：详情字段区「面」flow/dag 两面都渲染（`dag` / `flow`）；run 列表 dag 文字标记保留。
  assert.match(source, /h\(Field, \{ label: '面', value: run\.engineFace === 'dag' \? 'dag' : 'flow' \}\)/, '详情字段区必须渲染「面」字段（flow/dag）')
  assert.match(source, /run\.engineFace === 'dag' \? ' · dag' : ''/, 'run 列表必须为 dag 条目加文字标记')
})

// ===================== ⑥ 标签与 props =====================

test('[T-U14b-6] 标签闭集 {div,span,pre}；事件 props 仅节点行上的 onClick/onKeyDown；无 URL prop；序列化无未转义标记', () => {
  const exports = loadClientExports()
  const h = makeFakeH()
  const toggled = []
  const tree = exports.__runTree.nodeTreeView(
    makeDagRunView({ nodes: [{ id: 'a<script>', type: 'session', status: 'succeeded', outputPreview: '<img src=x onerror=alert(1)>' }] }),
    ['a<script>'],
    h,
    {},
    null,
    function (nodeId) {
      toggled.push(nodeId)
    },
  )
  const tags = []
  walkTree(tree, (node) => tags.push(node.tag))
  for (const tag of tags) {
    assert.ok(tag === 'div' || tag === 'span' || tag === 'pre', `节点树只允许 div/span/pre 元素，实际出现 <${tag}>`)
  }
  walkTree(tree, (node) => {
    for (const [key, value] of Object.entries(node.props)) {
      assert.equal(
        ['innerHTML', 'dangerouslySetInnerHTML', 'outerHTML', 'insertAdjacentHTML'].includes(key),
        false,
        `不得出现原始标记 prop：${key}`,
      )
      assert.equal(key === 'href' || key === 'src', false, `不得出现 URL prop：${key}`)
      if (/^on[A-Z]/.test(key)) {
        assert.ok(key === 'onClick' || key === 'onKeyDown', `事件 prop 只允许 onClick/onKeyDown，实际：${key}`)
        assert.equal(node.props.role, 'button', '事件 prop 只允许出现在节点行（role=button）上')
      }
      if (typeof value === 'string') {
        assert.equal(/javascript:/i.test(value), false, `prop 值不得含 javascript: 协议：${value}`)
      }
    }
  })
  const html = serializeTree(tree)
  for (const raw of ['<script', '<img', '<svg', '<iframe']) {
    assert.equal(html.includes(raw), false, `序列化输出不得出现未转义的 ${raw}`)
  }
  assert.doesNotMatch(html, /<(?!\/?(?:div|span|pre)\b)[a-zA-Z]/, '序列化输出不得出现 div/span/pre 之外的标签')
  // 注入样本必须以转义后的文本形态逐字保留（动态字符串只进文本子节点）。
  assert.equal(html.includes('&lt;img src=x onerror=alert(1)&gt;'), true, 'outputPreview 注入样本须以转义文本保留')

  // 复核 F-05：键盘/点击回调实际触发——Enter 与 Space 调 toggle(node.id)，其它键不调；只有 Space preventDefault。
  let clickRow = null
  walkTree(tree, (node) => {
    if (clickRow === null && node.props && node.props.role === 'button') clickRow = node
  })
  assert.ok(clickRow, '必须找到节点行（role=button）')
  assert.equal(clickRow.props['aria-expanded'], true, '展开态节点行必须有 aria-expanded=true（复核 F-03）')
  clickRow.props.onClick()
  assert.deepEqual(toggled, ['a<script>'], 'onClick 必须调 toggle(node.id)')
  clickRow.props.onKeyDown({ key: 'Enter' })
  clickRow.props.onKeyDown({ key: ' ' })
  assert.deepEqual(toggled, ['a<script>', 'a<script>', 'a<script>'], 'Enter 与 Space 都必须调 toggle(node.id)')
  let prevented = 0
  clickRow.props.onKeyDown({ key: 'Tab', preventDefault() { prevented += 1 } })
  clickRow.props.onKeyDown({ key: 'Escape', preventDefault() { prevented += 1 } })
  assert.deepEqual(toggled.length, 3, '其它键不得触发 toggle')
  assert.equal(prevented, 0, '非 Space 键不得调 preventDefault')
  clickRow.props.onKeyDown({ key: ' ', preventDefault() { prevented += 1 } })
  assert.equal(prevented, 1, 'Space 必须调 preventDefault()（防止页面滚动）')
  assert.deepEqual(toggled.length, 4, 'Space 仍须触发 toggle')
})

// ===================== ⑦ 静态契约（client.js 源码，与既有 A65 同款口径） =====================

test('[T-U14b-7] client.js 静态：无危险渲染字面量；POST 计数不变（=1）；无 flow_run 字样；可解析', () => {
  const source = readClientSource()
  assert.doesNotThrow(() => new Function(source), 'client.js 必须是可解析的纯 JS')
  for (const forbidden of [
    /dangerouslySetInnerHTML/,
    /\binnerHTML\b/,
    /\bouterHTML\b/,
    /\beval\s*\(/,
    /\bnew\s+Function\b/,
  ]) {
    assert.equal(forbidden.test(source), false, `client.js 不得包含 ${forbidden}`)
  }
  const postSites = source.match(/method:\s*['"]POST['"]/g) ?? []
  assert.equal(postSites.length, 1, `唯一写请求只允许 1 处 decide POST（实际 ${postSites.length} 处）`)
  assert.equal(/\bflow_run\b/.test(source), false, 'client.js 不得出现 flow_run 字样')
  // 复核二 P-5（F-5 精化，替换弱断言 tokens.size>0）：主题 token 集合冻结断言——--dsw-*
  // 必须与本任务开工前逐字一致（增/删/换任何一个 token 都红）；nodeTreeView 本任务新增区域
  // 只允许复用既有 8 个 styles 键（不得自造样式属性名）。
  const ALLOWED_TOKENS = [
    '--dsw-alias-bg-base',
    '--dsw-alias-bg-layer-1',
    '--dsw-alias-bg-layer-2',
    '--dsw-alias-bg-overlay',
    '--dsw-alias-border-l1',
    '--dsw-alias-border-l2',
    '--dsw-alias-brand-primary',
    '--dsw-alias-label-primary',
    '--dsw-alias-label-secondary',
    '--dsw-alias-state-error-primary',
    '--dsw-alias-state-idle-primary',
    '--dsw-alias-state-success-primary',
    '--dsw-alias-state-warn-primary',
    '--dsw-specific-sidebar-fill',
  ]
  const tokens = new Set(source.match(/--dsw-[a-z0-9-]+/g) ?? [])
  assert.deepEqual(
    [...tokens].sort(),
    ALLOWED_TOKENS,
    'client.js 主题 token 集合不得增删改（新代码只复用既有 styles 键）',
  )
  const nodeTreeStart = source.indexOf('function nodeTreeView')
  const nodeTreeEnd = source.indexOf('function copyText')
  assert.ok(nodeTreeStart >= 0 && nodeTreeEnd > nodeTreeStart, 'nodeTreeView/copyText 标记定位失败')
  const styleKeys = new Set(source.slice(nodeTreeStart, nodeTreeEnd).match(/styles\.[a-zA-Z]+/g) ?? [])
  assert.deepEqual(
    [...styleKeys].sort(),
    [
      'styles.dim',
      'styles.mono',
      'styles.nodeHead',
      'styles.nodeMeta',
      'styles.nodeRow',
      'styles.pre',
      'styles.section',
      'styles.sectionTitle',
    ],
    'nodeTreeView 区域只允许复用既有 8 个 styles 键',
  )
})

// ===================== ⑧ panel-view 投影（engineFace） =====================

test('[T-U14b-8a] projectRun/projectRunSummary 投影：dag → dag；flow → flow；旧账本无键 → flow', () => {
  const dagEntries = [
    { seq: 1, event: JOURNAL_EVENT.RUN_CREATED, payload: { flowId: 'fixture-flow', flowName: '夹具', engineFace: 'dag' } },
    { seq: 2, event: JOURNAL_EVENT.RUN_STARTED, payload: {} },
  ]
  const dagView = projectRun({
    runId: 'R-unit-dag',
    snapshot: { runId: 'R-unit-dag', status: 'running', nodes: [{ id: 'a', type: 'session', status: 'running' }] },
    integrity: { state: 'anchored' },
    entries: dagEntries,
  })
  assert.equal(dagView.engineFace, 'dag', 'run/created.payload.engineFace=dag → 视图 engineFace=dag')
  assert.equal(projectRunSummary(dagView).engineFace, 'dag', '列表摘要同源 → dag')

  const flowEntries = [
    { seq: 1, event: JOURNAL_EVENT.RUN_CREATED, payload: { flowId: 'fixture-flow', flowName: '夹具', engineFace: 'flow' } },
    { seq: 2, event: JOURNAL_EVENT.RUN_STARTED, payload: {} },
  ]
  const flowView = projectRun({
    runId: 'R-unit-flow',
    snapshot: { runId: 'R-unit-flow', status: 'running', nodes: [{ id: 'a', type: 'session', status: 'running' }] },
    integrity: { state: 'anchored' },
    entries: flowEntries,
  })
  assert.equal(flowView.engineFace, 'flow', 'engineFace=flow（或无键）→ 视图 engineFace=flow')
  assert.equal(projectRunSummary(flowView).engineFace, 'flow', '列表摘要同源 → flow')

  const legacyEntries = [{ seq: 1, event: JOURNAL_EVENT.RUN_CREATED, payload: { flowId: 'legacy' } }]
  const legacyView = projectRun({ runId: 'R-unit-legacy', integrity: { state: 'anchored' }, entries: legacyEntries })
  assert.equal(legacyView.engineFace, 'flow', '旧账本无 engineFace 键 → flow（向后兼容）')
  assert.equal(projectRunSummary(legacyView).engineFace, 'flow', '旧账本列表摘要 → flow')
})

// ===================== ⑧（续）readRun 集成：真实 journal + 真实引擎 =====================

async function tempWorkspace(prefix = 'ure-tu14b-') {
  return mkdtemp(path.join(os.tmpdir(), prefix))
}

async function ensureStorage(workspace) {
  const root = path.join(workspace, '.dsh-flow')
  await mkdir(path.join(root, 'runs'), { recursive: true, mode: 0o700 })
  return { root, rootRealpath: fs.realpathSync(root), runCwd: workspace, dirname: '.dsh-flow', source: 'default' }
}

/** degraded 锚点仓（getDomain 恒 undefined）→ integrity.degraded=true 且 trusted=true（降级可见，同 m1-panel-view A63）。 */
function degradedAnchorStore() {
  return createAnchorStore({ getDomain: () => undefined, log: () => {} })
}

function runCreatedPayload(storage, nodeSpecs, engineFace) {
  return {
    flowId: 'fixture-flow',
    flowName: '夹具流程',
    flowHash: FLOW_HASH,
    dslVersion: '0.1',
    engineVersion: 'flow-core@test',
    ...(engineFace === undefined ? {} : { engineFace }),
    nodes: nodeSpecs.map((node) => ({ id: node.id, type: node.type ?? 'session', title: node.label ?? node.id })),
    inputs: {},
    storage: {
      root: storage.root,
      rootRealpath: storage.rootRealpath,
      runCwd: storage.runCwd,
      dirname: '.dsh-flow',
      configSource: 'default',
    },
  }
}

function writeJournal(storage, runId, events) {
  const writer = new JournalWriter({
    dir: path.join(storage.root, 'runs'),
    runId,
    durable: false,
    lock: false,
    mode: 'create',
  })
  try {
    for (const [event, payload] of events) writer.append(event, payload)
  } finally {
    writer.close()
  }
}

function makeEngine() {
  const engine = createEngine({ executor: { run: async () => ({}) }, config: {} })
  engine.verifyJournal = verifyJournal
  return engine
}

function makePanel(engine, anchorStore) {
  return createPanelView({ getEngine: async () => engine, config: {}, log: () => {}, anchorStore })
}

test('[T-U14b-8b] readRun 集成：dag journal → view.engineFace=dag；无键旧账本 → flow；列表摘要同源；trusted 视图 outputPreview 投影不变', async () => {
  const workspace = await tempWorkspace()
  try {
    const storage = await ensureStorage(workspace)
    const createdPayload = runCreatedPayload(storage, [{ id: 'a' }, { id: 'b' }], 'dag')
    writeJournal(storage, 'R-tu14b-dag', [
      [JOURNAL_EVENT.RUN_CREATED, createdPayload],
      [JOURNAL_EVENT.RUN_STARTED, {}],
      [JOURNAL_EVENT.NODE_START, { nodeId: 'a', attempt: 1 }],
      [JOURNAL_EVENT.NODE_SETTLED, { nodeId: 'a', attempt: 1, status: 'succeeded', output: { answer: 'ok' }, outputs: {}, durationMs: 5 }],
      [JOURNAL_EVENT.RUN_ENDED, { status: 'succeeded', outputs: {}, stats: { durationMs: 5, nodeExecutions: 1, retries: 0 } }],
    ])
    const panel = makePanel(makeEngine(), degradedAnchorStore())
    const result = await panel.readRun({ storage, runId: 'R-tu14b-dag' })
    assert.equal(result.ok, true, JSON.stringify(result))
    assert.equal(result.view.engineFace, 'dag', 'readRun 视图 engineFace 必须为 dag')
    assert.equal(projectRunSummary(result.view).engineFace, 'dag', '列表摘要同源 → dag')
    // trusted 视图（degraded 降级可见）：节点 outputPreview 仍在（不受本次改动影响）。
    const nodeA = result.view.nodes.find((node) => node.id === 'a')
    assert.ok(nodeA, '视图应含节点 a')
    assert.match(String(nodeA.outputPreview), /answer/, 'outputPreview 投影行为不变')

    // flow journal（无 engineFace 键的旧账本形状）→ flow。
    writeJournal(storage, 'R-tu14b-legacy', [
      [JOURNAL_EVENT.RUN_CREATED, runCreatedPayload(storage, [{ id: 'a' }])],
      [JOURNAL_EVENT.RUN_STARTED, {}],
      [JOURNAL_EVENT.RUN_ENDED, { status: 'succeeded', outputs: {}, stats: { durationMs: 1, nodeExecutions: 0, retries: 0 } }],
    ])
    const legacy = await panel.readRun({ storage, runId: 'R-tu14b-legacy' })
    assert.equal(legacy.ok, true, JSON.stringify(legacy))
    assert.equal(legacy.view.engineFace, 'flow', '旧账本无 engineFace 键 → flow')
    assert.equal(projectRunSummary(legacy.view).engineFace, 'flow', '旧账本列表摘要 → flow')

    // 复核 F-01：真实入口 listRuns 的摘要必须带 engineFace（dag → dag；旧账本 → flow）。
    // 只调 readRun 再手工喂 projectRunSummary 不算覆盖——这里走 panel.listRuns 真实链路。
    const listResult = await panel.listRuns({ storage })
    assert.equal(listResult.ok, true, JSON.stringify(listResult))
    const runsList = Array.isArray(listResult.runs) ? listResult.runs : []
    const dagSummary = runsList.find((run) => run.runId === 'R-tu14b-dag')
    const legacySummary = runsList.find((run) => run.runId === 'R-tu14b-legacy')
    assert.ok(dagSummary, 'listRuns 必须包含 dag run')
    assert.equal(dagSummary.engineFace, 'dag', 'listRuns 摘要 engineFace 必须为 dag（真实链路）')
    assert.ok(legacySummary, 'listRuns 必须包含 legacy run')
    assert.equal(legacySummary.engineFace, 'flow', 'listRuns 摘要 engineFace 必须为 flow（旧账本无键）')
  } finally {
    fs.rmSync(workspace, { recursive: true, force: true })
  }
})

// =====================================================================================
// URE T-U14b（阶段 2）：子计划（subplan）投影与渲染 —— 不可信不渲染 output 闸、corrupted 闸、
// flow 面无 subplans 键、嵌套归属、多 attempt、客户端渲染契约（组头/缩进/depth 帽/旧 attempt 行）。
// 固定夹具 = test/fixtures/tu14b/**（纳入跟踪；复核二 P-2：不再依赖仓库级未跟踪 tmp/ ——
// 干净 checkout 直接全绿）。subplan-ledger.jsonl = 真实引擎产出的 dag run 账本（36 条）；
// stage1-client.js = 阶段 1 收口时的 client.js 快照（S2-9 黄金逐字比对基准）。
// =====================================================================================

const FIXTURE_PATH = path.join(TEST_DIR, 'fixtures', 'tu14b', 'subplan-ledger.jsonl')
const STAGE1_CLIENT = path.join(TEST_DIR, 'fixtures', 'tu14b', 'stage1-client.js')

function loadFixtureSubplanEntries() {
  const lines = fs.readFileSync(FIXTURE_PATH, 'utf8').split(/\r?\n/).filter((line) => line.trim() !== '')
  return lines.map((line) => JSON.parse(line))
}

function fixtureSpawnedSessionIds() {
  return new Set(['fake-session:R-U07B-A1:lead:1', 'fake-session:R-U07B-A1:w:1'])
}

// ===================== 阶段 2-①：夹具投影形状（plan/opened → subplan 12 键 + 子节点行） =====================

test('[T-U14b-S2-1] projectSubplans 夹具投影：plan/opened(declared) → 1 组 subplan；子节点 start/w/end 与账本一致；trusted 才有 outputPreview', () => {
  const entries = loadFixtureSubplanEntries()
  const subplans = projectSubplans(entries, { trusted: true, spawnedSessionIds: fixtureSpawnedSessionIds() })
  assert.equal(subplans.length, 1, '夹具只有一条 plan/opened → 恰好 1 组')
  const plan = subplans[0]
  assert.equal(plan.path, '/lead')
  assert.equal(plan.parentPath, '/')
  assert.equal(plan.planId, 'lead#1')
  assert.equal(plan.parentNodeId, 'lead')
  assert.equal(plan.attempt, 1)
  assert.equal(plan.depth, 1)
  assert.equal(plan.origin, 'declared')
  assert.equal(plan.status, 'succeeded', 'plan/closed status=succeeded → subplan.status')
  assert.equal(plan.closedReason, 'completed')
  assert.deepEqual(plan.spent, { maxNodes: 5, maxWallClockMs: 85, maxRetriesTotal: 0 }, 'spent 只取三闭合键')
  assert.deepEqual(plan.childPaths, [])
  assert.deepEqual(
    plan.nodes.map((node) => node.id),
    ['start', 'w', 'end'],
    '子节点行 = planNodes 声明序',
  )
  assert.deepEqual(plan.nodes.map((node) => node.type), ['start', 'session', 'end'], 'type 来自 planNodes 声明')
  assert.deepEqual(plan.nodes.map((node) => node.label), ['start', 'w', 'end'], 'label = planNodes.title')
  for (const node of plan.nodes) assert.equal(node.status, 'succeeded', `${node.id} settled succeeded`)
  assert.deepEqual(
    plan.nodes.map((node) => node.durationMs),
    [3, 14, 3],
    'durationMs = settled.durationMs',
  )
  // 夹具的 fake-session:* 形状不满足 UUID 校验（与根节点 projectNode 同一条 isValidSessionId 规则）→ 不透出；
  // 「合法 UUID 且在 spawnedSessionIds 集合内才透出 + settled 优先」由 S2-5 的合成 UUID 用例覆盖。
  assert.equal(plan.nodes[1].sessionId, null, 'w 的 fake-session:* 非 UUID → 不透出（与根节点同规则）')
  assert.equal(plan.nodes[0].sessionId, null, 'start（引擎节点）→ null')
  assert.equal(plan.nodes[1].attempts, 1)
  assert.equal(typeof plan.nodes[1].outputPreview, 'string', 'trusted 视图子节点行才有 outputPreview')
  assert.ok(plan.nodes[1].outputPreview.includes('W-DONE'), 'w 的 outputPreview 含 W-DONE')
})

// ===================== 阶段 2-②：不可信闸（trusted:false → 子节点行无 outputPreview 键） =====================

test('[T-U14b-S2-2] trusted:false → 子节点行不投影 outputPreview（连键都不出现），sessionId 照常透出', () => {
  const entries = loadFixtureSubplanEntries()
  const subplans = projectSubplans(entries, { trusted: false, spawnedSessionIds: fixtureSpawnedSessionIds() })
  assert.equal(subplans.length, 1)
  const joined = JSON.stringify(subplans)
  assert.equal(joined.includes('outputPreview'), false, '不可信视图的子计划投影不得出现 outputPreview 键')
  assert.equal(joined.includes('W-DONE'), false, '不可信视图不得泄漏 W-DONE 输出文本')
  // sessionId 透出与 trusted 闸无关（受 UUID + 调用方集合双闸管，正例在 S2-5）；本夹具无合法 UUID → 全 null。
  assert.equal(subplans[0].nodes[1].sessionId, null)
})

// ===================== 阶段 2-③：corrupted 闸（projectRun：corrupted → subplans 空数组） =====================

test('[T-U14b-S2-3] projectRun corrupted → view.subplans = []（不进投影）；同一账本 anchored → 1 组', () => {
  const entries = loadFixtureSubplanEntries()
  const corruptedView = projectRun({
    runId: 'R-U07B-A1',
    snapshot: { runId: 'R-U07B-A1', status: 'succeeded', nodes: [] },
    integrity: { state: 'corrupted' },
    entries,
  })
  assert.equal(corruptedView.engineFace, 'dag')
  assert.deepEqual(corruptedView.subplans, [], 'corrupted 的 dag 视图 subplans 必须是空数组（不可信账本不渲染）')

  const anchoredView = projectRun({
    runId: 'R-U07B-A1',
    snapshot: { runId: 'R-U07B-A1', status: 'succeeded', nodes: [] },
    integrity: { state: 'anchored' },
    entries,
  })
  assert.equal(anchoredView.subplans.length, 1, 'anchored 视图 subplans 正常投影')
})

// ===================== 阶段 2-④：flow 面无 subplans 键；dag 无 plan 事件 → 空数组；孤立事件丢弃 =====================

test('[T-U14b-S2-4] flow 账本即使带 plan 事件也无 subplans 键；dag 无 plan 事件 → hasOwn=true 且 []；无 opened 的孤立子事件丢弃', () => {
  const flowEntriesWithPlan = [
    { seq: 1, event: JOURNAL_EVENT.RUN_CREATED, payload: { flowId: 'f', engineFace: 'flow' } },
    { seq: 2, event: JOURNAL_EVENT.RUN_STARTED, payload: {} },
    {
      seq: 3,
      event: JOURNAL_EVENT.PLAN_OPENED,
      payload: { path: '/lead', parentPath: '/', planId: 'lead#1', parentNodeId: 'lead', attempt: 1, depth: 1, origin: 'declared', planNodes: [] },
    },
  ]
  const flowView = projectRun({
    runId: 'R-flow-orphan-plan',
    snapshot: { runId: 'R-flow-orphan-plan', status: 'running', nodes: [] },
    integrity: { state: 'anchored' },
    entries: flowEntriesWithPlan,
  })
  assert.equal(flowView.engineFace, 'flow')
  assert.equal(Object.hasOwn(flowView, 'subplans'), false, 'flow 视图不得出现 subplans 键（即使账本有孤儿 plan 事件）')

  const dagEntriesNoPlan = [
    { seq: 1, event: JOURNAL_EVENT.RUN_CREATED, payload: { flowId: 'd', engineFace: 'dag' } },
    { seq: 2, event: JOURNAL_EVENT.RUN_STARTED, payload: {} },
  ]
  const dagView = projectRun({
    runId: 'R-dag-no-plan',
    snapshot: { runId: 'R-dag-no-plan', status: 'running', nodes: [] },
    integrity: { state: 'anchored' },
    entries: dagEntriesNoPlan,
  })
  assert.equal(Object.hasOwn(dagView, 'subplans'), true, 'dag 视图恒有 subplans 键')
  assert.deepEqual(dagView.subplans, [], '无 plan/opened → 空数组')

  // 投影函数级负例：没有 plan/opened 的孤立 node/settled（path=/ghost）→ 空数组。
  const orphans = projectSubplans(
    [{ seq: 1, event: 'node/settled', payload: { nodeId: 'orphanX', attempt: 1, status: 'succeeded', path: '/ghost', planId: 'ghost#1' } }],
    { trusted: true },
  )
  assert.deepEqual(orphans, [], '无 opened 的孤立子事件必须整体丢弃')
})

// ===================== 阶段 2-⑤：嵌套子计划归属 + sessionId 白名单集合语义 =====================

test('[T-U14b-S2-5] 嵌套：/lead 与 /lead/w2 两级投影按 seq 升序；sessionId 只在调用方给的集合内透出（settled 优先 spawned 次之）', () => {
  const entries = [
    { seq: 1, event: JOURNAL_EVENT.RUN_CREATED, payload: { flowId: 'n', engineFace: 'dag' } },
    { seq: 2, event: JOURNAL_EVENT.RUN_STARTED, payload: {} },
    {
      seq: 3,
      event: JOURNAL_EVENT.PLAN_OPENED,
      payload: { path: '/lead', parentPath: '/', planId: 'lead#1', parentNodeId: 'lead', attempt: 1, depth: 1, origin: 'declared', planNodes: [{ id: 'w2', type: 'session', title: 'w2' }] },
    },
    {
      seq: 4,
      event: JOURNAL_EVENT.PLAN_OPENED,
      payload: { path: '/lead/w2', parentPath: '/lead', planId: 'w2#1', parentNodeId: 'w2', attempt: 1, depth: 2, origin: 'declared', planNodes: [] },
    },
    { seq: 5, event: 'node/spawned', payload: { nodeId: 'w2', attempt: 1, sessionId: '550e8400-e29b-41d4-a716-446655440001', path: '/lead', planId: 'lead#1' } },
    { seq: 6, event: 'node/settled', payload: { nodeId: 'w2', attempt: 1, status: 'succeeded', output: { ok: true }, durationMs: 7, sessionId: '550e8400-e29b-41d4-a716-446655440001', path: '/lead', planId: 'lead#1' } },
    { seq: 7, event: 'node/spawned', payload: { nodeId: 'p', attempt: 1, sessionId: '550e8400-e29b-41d4-a716-446655440003', path: '/lead', planId: 'lead#1' } },
    { seq: 8, event: 'node/settled', payload: { nodeId: 'p', attempt: 1, status: 'succeeded', sessionId: '550e8400-e29b-41d4-a716-446655440002', path: '/lead', planId: 'lead#1' } },
  ]
  const withSet = projectSubplans(entries, {
    trusted: true,
    spawnedSessionIds: new Set(['550e8400-e29b-41d4-a716-446655440001', '550e8400-e29b-41d4-a716-446655440002', '550e8400-e29b-41d4-a716-446655440003']),
  })
  assert.equal(withSet.length, 2, '两条 plan/opened → 两个 subplan（seq 升序）')
  assert.deepEqual(withSet.map((plan) => plan.path), ['/lead', '/lead/w2'])
  assert.equal(withSet[1].parentPath, '/lead', '嵌套计划的 parentPath 指向父计划 path')
  assert.equal(withSet[1].depth, 2)
  const w2row = withSet[0].nodes.find((node) => node.id === 'w2')
  const prow = withSet[0].nodes.find((node) => node.id === 'p')
  assert.equal(w2row.sessionId, '550e8400-e29b-41d4-a716-446655440001', '合法 UUID 且在集合内 → 透出')
  assert.equal(w2row.durationMs, 7)
  assert.equal(prow.sessionId, '550e8400-e29b-41d4-a716-446655440002', 'settled.sessionId 优先于 spawned.sessionId')

  const withoutSet = projectSubplans(entries, { trusted: true, spawnedSessionIds: new Set() })
  assert.equal(withoutSet[0].nodes.find((node) => node.id === 'w2').sessionId, null, '不在集合 → null（调用方白名单语义，与 projectNode 同源）')
})

// ===================== 阶段 2-⑥：同 path 多 attempt 分开投影 + 孤立节点不入任何 subplan =====================

test('[T-U14b-S2-6] 同 path 多 attempt：lead#0(failed) 与 lead#2(open) 各自成组、事件按 (path,planId) 互不串桶；orphan 节点不出现', () => {
  const entries = [
    { seq: 1, event: JOURNAL_EVENT.RUN_CREATED, payload: { flowId: 'm', engineFace: 'dag' } },
    { seq: 2, event: JOURNAL_EVENT.RUN_STARTED, payload: {} },
    {
      seq: 3,
      event: JOURNAL_EVENT.PLAN_OPENED,
      payload: { path: '/lead', parentPath: '/', planId: 'lead#0', parentNodeId: 'lead', attempt: 1, depth: 1, origin: 'declared', planNodes: [{ id: 'x', type: 'session', title: 'x' }] },
    },
    { seq: 4, event: JOURNAL_EVENT.PLAN_CLOSED, payload: { path: '/lead', planId: 'lead#0', attempt: 1, status: 'failed', closedReason: 'node-failed', spent: { maxNodes: 1, maxWallClockMs: 5, maxRetriesTotal: 0 }, childPaths: [] } },
    {
      seq: 5,
      event: JOURNAL_EVENT.PLAN_OPENED,
      payload: { path: '/lead', parentPath: '/', planId: 'lead#2', parentNodeId: 'lead', attempt: 2, depth: 1, origin: 'declared', planNodes: [{ id: 'y', type: 'session', title: 'y' }] },
    },
    { seq: 6, event: 'node/settled', payload: { nodeId: 'x', attempt: 1, status: 'failed', path: '/lead', planId: 'lead#0' } },
    { seq: 7, event: 'node/settled', payload: { nodeId: 'y', attempt: 2, status: 'succeeded', output: { fine: 1 }, path: '/lead', planId: 'lead#2' } },
    { seq: 8, event: 'node/settled', payload: { nodeId: 'orphanX', attempt: 1, status: 'succeeded', path: '/ghost', planId: 'ghost#1' } },
  ]
  const subplans = projectSubplans(entries, { trusted: true })
  assert.equal(subplans.length, 2)
  const attempt0 = subplans.find((plan) => plan.planId === 'lead#0')
  const attempt2 = subplans.find((plan) => plan.planId === 'lead#2')
  assert.ok(attempt0 && attempt2, '两条 opened 各自成组')
  assert.equal(attempt0.status, 'failed', 'plan/closed status=failed')
  assert.equal(attempt0.closedReason, 'node-failed')
  assert.deepEqual(attempt0.nodes.map((node) => [node.id, node.status]), [['x', 'failed']], 'attempt0 只含自己的事件')
  assert.deepEqual(attempt2.nodes.map((node) => [node.id, node.status]), [['y', 'succeeded']], 'attempt2 只含自己的事件（planId 不匹配的不串桶）')
  assert.equal(attempt2.status, 'open', '无 closed → open')
  const joined = JSON.stringify(subplans)
  assert.equal(joined.includes('orphanX'), false, '孤立节点事件（无 opened）不得进入任何 subplan')

  // 客户端层：最新 attempt 渲染成可展开组，旧 attempt 收为「上一尝试」行（收起态也显示）。
  const exports = loadClientExports()
  const h = makeFakeH()
  const view = makeDagRunView({
    status: 'succeeded',
    nodes: [{ id: 'lead', type: 'session', status: 'succeeded' }],
    subplans,
  })
  const toggledPlans = []
  const expandedTree = exports.__runTree.nodeTreeView(view, [], h, {}, null, () => {}, {
    expanded: ['/lead'],
    toggle: (path) => toggledPlans.push(path),
  })
  const expandedJoined = textJoined(expandedTree)
  assert.ok(expandedJoined.includes('子计划 lead#2'), '最新 attempt 渲染成组头')
  assert.ok(expandedJoined.includes('上一尝试 lead#0 · failed'), '旧 attempt 收为一行')
  assert.equal(expandedJoined.includes('子计划 lead#0'), false, '旧 attempt 不得渲染成组')
  // 收起态（plansState 省略 = expanded []）：组头行本身仍显示（▸，同根节点行语义），但组内子节点行不渲染。
  const collapsedTree = exports.__runTree.nodeTreeView(view, [], h, {})
  const collapsedJoined = textJoined(collapsedTree)
  assert.ok(collapsedJoined.includes('上一尝试 lead#0 · failed'), '旧 attempt 行收起态也显示')
  assert.ok(collapsedJoined.includes('子计划 lead#2'), '收起态仍显示组头行（▸）')
  assert.equal(collapsedJoined.includes('y'), false, '收起态不渲染组内子行')
})

// ===================== 阶段 2-⑦：子节点状态阶梯（settled / 仅 start / 无事件） =====================

test('[T-U14b-S2-7] 子节点状态：settled→其值；仅 start→running；无事件→pending（planNodes 全声明也出 pending 行）', () => {
  const entries = [
    { seq: 1, event: JOURNAL_EVENT.RUN_CREATED, payload: { flowId: 'p', engineFace: 'dag' } },
    { seq: 2, event: JOURNAL_EVENT.RUN_STARTED, payload: {} },
    {
      seq: 3,
      event: JOURNAL_EVENT.PLAN_OPENED,
      payload: {
        path: '/lead',
        parentPath: '/',
        planId: 'lead#1',
        parentNodeId: 'lead',
        attempt: 1,
        depth: 1,
        origin: 'declared',
        planNodes: [
          { id: 'a', type: 'session', title: 'a' },
          { id: 'b', type: 'session', title: 'b' },
          { id: 'c', type: 'session', title: 'c' },
        ],
      },
    },
    { seq: 4, event: 'node/start', payload: { nodeId: 'a', attempt: 1, path: '/lead', planId: 'lead#1' } },
    { seq: 5, event: 'node/settled', payload: { nodeId: 'a', attempt: 1, status: 'succeeded', path: '/lead', planId: 'lead#1' } },
    { seq: 6, event: 'node/start', payload: { nodeId: 'b', attempt: 1, path: '/lead', planId: 'lead#1' } },
  ]
  const subplans = projectSubplans(entries, { trusted: true })
  assert.equal(subplans.length, 1)
  assert.deepEqual(
    subplans[0].nodes.map((node) => [node.id, node.status]),
    [
      ['a', 'succeeded'],
      ['b', 'running'],
      ['c', 'pending'],
    ],
    '三态阶梯 settled/running/pending',
  )
})

// ===================== 阶段 2-⑧：客户端渲染契约（组头文本/缩进/展开才见子行/输出闸/depth 帽/回调） =====================

test('[T-U14b-S2-8] 渲染契约：组头「子计划 … · 节点预算 n」、缩进 16/32、子行展开才渲染、组内节点输出仍须展开该节点、depth>3 帽、toggle(path)', () => {
  const entries = loadFixtureSubplanEntries()
  const subplans = projectSubplans(entries, { trusted: true, spawnedSessionIds: fixtureSpawnedSessionIds() })
  const exports = loadClientExports()
  const h = makeFakeH()
  const view = makeDagRunView({
    status: 'succeeded',
    nodes: [
      { id: 'lead', type: 'session', status: 'succeeded' },
      { id: 'end', type: 'end', status: 'succeeded' },
    ],
    subplans,
  })

  // 收起组（plansState 省略 = 全收起）：组头行显示（▸ + aria-expanded=false），子行不渲染、无输出。
  const collapsed = exports.__runTree.nodeTreeView(view, [], h, {})
  const collapsedJoined = textJoined(collapsed)
  assert.ok(collapsedJoined.includes('子计划 lead#1 · succeeded · 节点 3 · 节点预算 5'), '收起态组头行仍显示（同根节点行语义）')
  const collapsedIndent32 = []
  walkTree(collapsed, (node) => {
    if (node.props?.style?.paddingLeft === 32) collapsedIndent32.push(node)
  })
  assert.equal(collapsedIndent32.length, 0, '收起态不渲染组内子节点行')
  assert.equal(collapsedJoined.includes('W-DONE'), false, '收起态无任何输出')

  // 展开组：组头文本 + 缩进 + 三个子行；子行自身未展开 → 无输出。
  const toggledPlans = []
  const opened = exports.__runTree.nodeTreeView(view, [], h, {}, null, () => {}, {
    expanded: ['/lead'],
    toggle: (path) => toggledPlans.push(path),
  })
  const openedJoined = textJoined(opened)
  assert.ok(
    openedJoined.includes('子计划 lead#1 · succeeded · 节点 3 · 节点预算 5'),
    `组头文本必须含计划 id/状态/节点数/预算（偏离：spent.maxNodes 单值），实际：${JSON.stringify(textsOf(opened))}`,
  )
  const indent16 = []
  const indent32 = []
  walkTree(opened, (node) => {
    if (node.props && typeof node.props.style?.paddingLeft === 'number') {
      if (node.props.style.paddingLeft === 16) indent16.push(node)
      if (node.props.style.paddingLeft === 32) indent32.push(node)
    }
  })
  assert.equal(indent16.length, 1, '组头包装行缩进 16')
  assert.ok(textsOf(indent16[0]).includes('子计划 lead#1 · succeeded · 节点 3 · 节点预算 5'))
  assert.equal(indent32.length, 3, '三个子节点行缩进 32')
  assert.deepEqual(
    indent32.map((row) => textsOf(row).some((text) => text === 'start' || text === 'w' || text === 'end')),
    [true, true, true],
  )
  assert.equal(openedJoined.includes('W-DONE'), false, '组展开 ≠ 子节点输出展开（输出仍须展开对应节点行）')
  const headerButton = []
  walkTree(opened, (node) => {
    if (node.props?.role === 'button' && textsOf(node).some((text) => text.includes('子计划 lead#1'))) headerButton.push(node)
  })
  assert.equal(headerButton.length, 1)
  assert.equal(headerButton[0].props['aria-expanded'], true, '展开组 aria-expanded=true')
  headerButton[0].props.onClick()
  headerButton[0].props.onKeyDown({ key: 'Enter' })
  assert.deepEqual(toggledPlans, ['/lead', '/lead'], '组头点击/回车 → toggle(计划 path)')

  // 组 + 子节点行都展开 → w 的输出可见（scopedId = <path>/<nodeId>）。
  const withOutput = exports.__runTree.nodeTreeView(view, ['/lead/w'], h, {}, null, () => {}, { expanded: ['/lead'], toggle: () => {} })
  assert.ok(textJoined(withOutput).includes('W-DONE'), '展开组 + 展开子节点行 → outputPreview 逐字出现')

  // depth 帽：复核二 P-4 后按 path 祖先链推导——账本 payload.depth 自报小值（1）也帽在 3 层 → 一行占位。
  const deepView = makeDagRunView({
    status: 'succeeded',
    nodes: [{ id: 'lead', type: 'session', status: 'succeeded' }],
    subplans: [
      {
        path: '/a/b/c/d',
        parentPath: '/',
        planId: 'deep',
        parentNodeId: 'lead',
        attempt: 1,
        depth: 1, // 自报偏小值——判定不参与，path 4 段 = 真实第 4 层
        origin: 'declared',
        status: 'open',
        closedReason: null,
        spent: null,
        childPaths: [],
        nodes: [{ id: 'deepnode', type: 'session', status: 'succeeded' }],
      },
    ],
  })
  const deepTree = exports.__runTree.nodeTreeView(deepView, [], h, {}, null, () => {}, { expanded: ['/x'], toggle: () => {} })
  const deepJoined = textJoined(deepTree)
  assert.ok(deepJoined.includes('…更深子计划未展开'), 'depth>3 → 占位行')
  assert.equal(deepJoined.includes('子计划 deep'), false, '超深计划不渲染组头')
  assert.equal(deepJoined.includes('deepnode'), false, '超深计划不渲染子行')
})

// ===================== 阶段 2-⑨：flow 输出与阶段 1 逐字一致（阶段 1 快照黄金比对） =====================

test('[T-U14b-S2-9] flow 视图输出与阶段 1 快照逐字一致（快照黄金：tmp/ure-t-u14b/impl/stage1/client.js）；dag 无子计划视图同样一致', (t) => {
  if (!fs.existsSync(STAGE1_CLIENT)) return t.skip(`阶段 1 快照缺失（${STAGE1_CLIENT}）——重跑快照脚本后可用`)
  const current = loadClientExports()
  const stage1 = loadClientExportsFrom(STAGE1_CLIENT)
  const h = makeFakeH()
  // flow 视图：两代 bundle 对同一视图渲染出的序列化树必须逐字相同（flow 零变化）。
  const flowView = {
    runId: 'R-tu14b-flow',
    status: 'succeeded',
    engineFace: 'flow',
    nodes: [
      { id: 'a', type: 'session', status: 'succeeded', outputPreview: 'FLOW-OUTPUT-A' },
      { id: 'b', type: 'judge', status: 'failed' },
    ],
  }
  const flowNow = serializeTree(current.__runTree.nodeTreeView(flowView, ['a'], makeFakeH(), {}))
  const flowStage1 = serializeTree(stage1.__runTree.nodeTreeView(flowView, ['a'], makeFakeH(), {}))
  assert.equal(flowNow, flowStage1, 'flow 视图渲染与阶段 1 逐字一致')
  assert.equal(flowNow.includes('子计划'), false, 'flow 视图不得出现子计划元素')
  // dag 视图（无 subplans 键）：同样逐字一致。
  for (const expandedIds of [[], ['a', 'b']]) {
    const dagNow = serializeTree(current.__runTree.nodeTreeView(makeDagRunView(), expandedIds, makeFakeH(), {}))
    const dagStage1 = serializeTree(stage1.__runTree.nodeTreeView(makeDagRunView(), expandedIds, makeFakeH(), {}))
    assert.equal(dagNow, dagStage1, `dag 视图（无子计划）渲染与阶段 1 逐字一致（expandedIds=${JSON.stringify(expandedIds)}）`)
  }
})

// ===================== 复核二新增：P-1 seq 升序 / P-3 根行 sessionId 闸 / P-4 真实深度帽 =====================

test('[T-U14b-S2-10] 复核二 P-1：乱序账本（数组序≠seq 序）→ subplans 仍按 plan/opened seq 升序输出，closed 与子层事件在 opened 之前出现也能归属', () => {
  // 数组序故意与 seq 序相反：closed(seq1) 在最前、openedB(seq3) 在 openedA(seq2) 之前、子层事件(seq4) 居中。
  const entries = [
    {
      seq: 1,
      event: 'plan/closed',
      payload: {
        path: '/a',
        planId: 'a#1',
        status: 'succeeded',
        closedReason: 'completed',
        spent: { maxNodes: 2, maxWallClockMs: 10, maxRetriesTotal: 0 },
      },
    },
    {
      seq: 3,
      event: 'plan/opened',
      payload: { path: '/b', parentPath: '/', planId: 'b#1', parentNodeId: 'lead', attempt: 1, depth: 1, origin: 'declared', planNodes: [] },
    },
    { seq: 4, event: 'node/settled', payload: { nodeId: 'bx', attempt: 1, status: 'succeeded', path: '/b', planId: 'b#1' } },
    {
      seq: 2,
      event: 'plan/opened',
      payload: { path: '/a', parentPath: '/', planId: 'a#1', parentNodeId: 'lead', attempt: 1, depth: 1, origin: 'declared', planNodes: [] },
    },
  ]
  const subplans = projectSubplans(entries, { trusted: true })
  assert.equal(subplans.length, 2)
  assert.deepEqual(
    subplans.map((plan) => plan.path),
    ['/a', '/b'],
    '输出按 opened 的 seq 升序（/a seq2 在 /b seq3 之前），不按账本数组序',
  )
  assert.equal(subplans[0].status, 'succeeded', 'closed(seq1，数组最前) 也能归属到 opened(seq2)')
  assert.equal(
    subplans[1].nodes.some((node) => node.id === 'bx'),
    true,
    '子层 node/settled（数组位 3）归属到 opened /b 的桶',
  )
})

test('[T-U14b-S2-11] 复核二 P-4：深度帽按 path 祖先链推导——payload.depth 全写小值时，4 段路径仍帽在 3 层；3 段路径（边界）不帽', () => {
  const exports = loadClientExports()
  const h = makeFakeH()
  const subplan = (pathSegments, planId, parentPath, parentNodeId, planNodes) => ({
    path: '/' + pathSegments.join('/'),
    parentPath,
    planId,
    parentNodeId,
    attempt: 1,
    depth: 1, // 账本自报偏小值——不得参与帽判定
    origin: 'declared',
    status: 'open',
    closedReason: null,
    spent: null,
    childPaths: [],
    nodes: planNodes.map((node) => ({ ...node, status: 'succeeded' })),
  })
  const view = makeDagRunView({
    status: 'succeeded',
    // 同一父槽（parentPath+parentNodeId）只渲染最新 attempt 组——三个计划须各占独立父槽。
    nodes: [
      { id: 'lead', type: 'session', status: 'succeeded' },
      { id: 'lead2', type: 'session', status: 'succeeded' },
    ],
    subplans: [
      // 边界：真实第 3 层（3 段路径）→ 不帽，组头正常渲染。
      subplan(['a', 'b', 'c'], 'three', '/', 'lead', [{ id: 'c2', type: 'session', title: 'c2' }]),
      // 根层独立槽直挂的 4 段路径（账本谎报 depth:1）→ 帽成一行占位。
      subplan(['a', 'b', 'c', 'd'], 'liar', '/', 'lead2', []),
      // 结构正确的第 4 层（挂在三层组 c2 下）→ 帽成一行占位。
      subplan(['a', 'b', 'c', 'd'], 'four', '/a/b/c', 'c2', []),
    ],
  })
  const tree = exports.__runTree.nodeTreeView(view, ['/a/b/c'], h, {}, null, () => {}, { expanded: ['/a/b/c'], toggle: () => {} })
  const joined = textJoined(tree)
  assert.ok(joined.includes('子计划 three'), '3 段路径 = 真实第 3 层，不帽（边界正确）')
  assert.ok(joined.includes('…更深子计划未展开'), '4 段路径（含谎报 depth 的）帽成一行占位')
  assert.equal(joined.includes('子计划 four'), false, '嵌套第 4 层组头不渲染')
  assert.equal(joined.includes('子计划 liar'), false, '根层直挂的第 4 层组头不渲染（payload.depth=1 不放行）')
})

test('[T-U14b-S2-12] 复核二 P-3：根层节点行 sessionId 双闸——非 UUID 不透出（即使账本 spawned 集合里有它）；合法 UUID 且在集合内才透出', () => {
  const fake = 'fake-session:R-X:a:1'
  const real = '550e8400-e29b-41d4-a716-446655440009'
  const entries = [
    { seq: 1, event: JOURNAL_EVENT.RUN_CREATED, payload: { flowId: 'p', engineFace: 'dag' } },
    { seq: 2, event: JOURNAL_EVENT.RUN_STARTED, payload: {} },
    { seq: 3, event: 'node/spawned', payload: { nodeId: 'a', attempt: 1, sessionId: fake } },
    { seq: 4, event: 'node/spawned', payload: { nodeId: 'b', attempt: 1, sessionId: real } },
  ]
  const view = projectRun({
    runId: 'R-X',
    snapshot: {
      runId: 'R-X',
      status: 'succeeded',
      nodes: [
        { id: 'a', type: 'session', status: 'succeeded', sessionId: fake },
        { id: 'b', type: 'session', status: 'succeeded', sessionId: real },
      ],
    },
    integrity: { state: 'anchored' },
    entries,
  })
  assert.equal(view.nodes.length, 2)
  assert.equal(
    view.nodes[0].sessionId,
    null,
    '非 UUID（fake-session:*）即使进了 spawned 集合也不透出——isValidSessionId 闸兜底',
  )
  assert.equal(view.nodes[1].sessionId, real, '合法 UUID 且在 spawned 集合内 → 透出')
})
