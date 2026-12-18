#!/usr/bin/env node
/**
 * URE T-U15a-b（PR-03b）：面板节点技能/模板选择器（client.js TemplateDetail 技能分区）。
 *
 * 红面口径：旧代码（无 SKILL_CATALOG_PATH / 技能分区 / normalizeSkillEntries 等纯函数）
 * 在本文件必红；既有契约护栏归 ure-t14g/t14i/t14j/t14j-drag-live/tu14e 各自回归。
 *
 * 装置：与 ure-t14f-template-ux.test.mjs 同款——React 桩（useState/useRef/useEffect 按调用序落槽，
 * useEffect 只收集、测试手动执行）+ 全局 fetch 假适配器（路由表驱动，可中途改路由模拟失败/恢复），
 * 经 exports.__templatePanel.createRuntime(rt.api, {}) 拿真实 TemplateDetail 组件离线渲染。
 */
import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { test } from 'node:test'

const TEST_DIR = path.dirname(fileURLToPath(import.meta.url))
const CLIENT_PATH = path.join(TEST_DIR, '..', 'client.js')

// ---------- harness（与 ure-t14f 同款） ----------

function loadClientExports() {
  const source = fs.readFileSync(CLIENT_PATH, 'utf8')
  const defs = []
  const fakeWindow = { __ModuleLoader__: { load(def) { defs.push(def) } } }
  new Function('window', source)(fakeWindow)
  assert.equal(defs.length, 1)
  return defs[0].factory(() => null)
}

/** React 桩：槽位按调用序对齐；setter 直接写槽，下一次渲染读到新值（模拟重渲染）。 */
function makeReactStub() {
  const slots = []
  const effects = []
  let index = 0
  const api = {
    Component: class StubComponent {},
    createElement(tag, props) {
      const children = []
      for (let i = 2; i < arguments.length; i += 1) children.push(arguments[i])
      return { tag, props: props === null || props === undefined ? {} : props, children }
    },
    useState(initial) {
      const i = index++
      if (!Object.prototype.hasOwnProperty.call(slots, i)) {
        slots[i] = typeof initial === 'function' ? initial() : initial
      }
      const setter = (value) => {
        slots[i] = typeof value === 'function' ? value(slots[i]) : value
      }
      return [slots[i], setter]
    },
    useRef(initial) {
      const i = index++
      if (!Object.prototype.hasOwnProperty.call(slots, i)) slots[i] = { current: initial }
      return slots[i]
    },
    useEffect(fn) {
      effects.push(fn)
    },
    useMemo(fn) {
      return fn()
    },
    useCallback(fn) {
      return fn
    },
  }
  return { api, effects, reset() { index = 0 } }
}

/** fetch 假适配器：路由表 'METHOD url' → body（可带 {status,body} 模拟失败）；记录全部调用。 */
function makeFetchFake(routes) {
  const calls = []
  const impl = async function fakeFetch(url, init) {
    const method = (init && init.method) || 'GET'
    const record = { method, url: String(url) }
    if (init && typeof init.body === 'string' && init.body !== '') {
      try {
        record.body = JSON.parse(init.body)
      } catch {
        record.body = undefined
      }
    }
    calls.push(record)
    const route = routes[record.method + ' ' + record.url]
    if (route === undefined) {
      return {
        ok: false,
        status: 404,
        json: async () => ({ error: { code: 'E_TEST_NO_ROUTE', message: 'no route: ' + method + ' ' + url } }),
      }
    }
    const response = typeof route === 'function' ? route(record) : route
    if (response !== null && typeof response === 'object' && typeof response.status === 'number') {
      return {
        ok: response.status < 400,
        status: response.status,
        json: async () => (response.body === undefined ? null : response.body),
      }
    }
    return { ok: true, status: 200, json: async () => response }
  }
  return { fetch: impl, calls, routes }
}

/** 微任务冲刷（jsonGet/jsonSend 全为 promise 链）。 */
function flush() {
  return new Promise((resolve) => setImmediate(resolve))
}

function findNode(node, predicate) {
  if (node === null || node === undefined) return null
  if (Array.isArray(node)) {
    for (const item of node) {
      const found = findNode(item, predicate)
      if (found !== null) return found
    }
    return null
  }
  if (typeof node !== 'object') return null
  if (predicate(node)) return node
  return findNode(node.children, predicate)
}

function collectNodes(node, predicate, out = []) {
  if (node === null || node === undefined) return out
  if (Array.isArray(node)) {
    for (const item of node) collectNodes(item, predicate, out)
    return out
  }
  if (typeof node !== 'object') return out
  if (predicate(node)) out.push(node)
  collectNodes(node.children, predicate, out)
  return out
}

function nodeText(node) {
  if (node === null || node === undefined || node === false) return ''
  if (typeof node === 'string' || typeof node === 'number') return String(node)
  if (Array.isArray(node)) return node.map(nodeText).join('')
  return nodeText(node.children)
}

function clickButton(tree, label) {
  const node = findNode(tree, (n) => n.tag === 'button' && nodeText(n) === label)
  assert.ok(node, '未找到按钮：' + label)
  node.props.onClick()
}

// ---------- 夹具 ----------

const CATALOG_BODY = {
  ok: true,
  catalogId: 'dsh-skill-catalog',
  version: 'v1',
  sha256: 'a'.repeat(64),
  templates: [
    {
      id: 'sk.research',
      version: 'v1',
      name: '研究检索',
      description: '联网检索并汇总要点',
      roles: ['research'],
      placeholders: ['NODE_ID', 'TOPIC'],
    },
    {
      id: 'sk.critique',
      version: 'v2',
      name: '批判审查',
      description: '',
      roles: [],
      placeholders: ['NODE_ID'],
    },
  ],
}

function makeTemplate(overrides) {
  const base = {
    id: 'tpl-skills-demo',
    name: '技能演示模板',
    notes: '',
    updatedAt: '2026-12-17T10:00:00.000Z',
    flow: {
      nodes: [
        {
          id: 'N1',
          type: 'session',
          title: '研究节点',
          prompt: '请研究 {{TOPIC}}',
          agentOptions: { provider: 'deepseek-official', model: 'deepseek-v4.1-flash' },
        },
        { id: 'J1', type: 'judge', title: '评审节点', config: { prompt: '评审输出' } },
      ],
      edges: [{ from: 'N1', to: 'J1' }],
    },
    source: {},
  }
  return overrides !== undefined ? Object.assign(base, overrides) : base
}

function makeProps(template) {
  return {
    template,
    selectedId: template.id,
    loading: false,
    error: null,
    onChanged: () => {},
    onDeleted: () => {},
    renameEcho: null,
  }
}

function makeSaveRoute() {
  return (call) => ({
    ok: true,
    template: {
      id: 'tpl-skills-demo',
      name: call.body.name,
      notes: call.body.notes,
      flow: call.body.flow,
      updatedAt: '2026-12-17T11:00:00.000Z',
      source: {},
    },
  })
}

/** 渲染 + 手动执行挂载效果（含技能目录加载）+ 冲刷 promise + 再渲染（只执行一轮效果，避免目录重复拉取）。 */
async function openDetail(rt, runtime, props) {
  rt.reset()
  runtime.TemplateDetail(props)
  const pending = rt.effects.splice(0, rt.effects.length)
  for (const effect of pending) effect()
  await flush()
  await flush()
  rt.reset()
  return runtime.TemplateDetail(props)
}

/** 交互后再渲染一次（handler 已同步改槽位，不吃闭包）。 */
function rerender(rt, runtime, props) {
  rt.reset()
  return runtime.TemplateDetail(props)
}

function selectQuickNode(tree, nodeId) {
  const pill = findNode(tree, (n) => n.tag === 'button' && typeof nodeText(n) === 'string' && nodeText(n).indexOf(nodeId + ' ') === 0)
  assert.ok(pill, '未找到速选节点：' + nodeId)
  pill.props.onClick()
}

// ---------- 纯函数面 ----------

test('TU15 纯函数：normalizeSkillEntries 防御性归一（非法条目丢弃、mode 缺省 append、非标量参数剔除）', () => {
  const pure = loadClientExports().__templatePanel
  assert.deepEqual(pure.normalizeSkillEntries(undefined), [])
  assert.deepEqual(pure.normalizeSkillEntries('nope'), [])
  assert.deepEqual(pure.normalizeSkillEntries([null, {}, { mode: 'append' }]), [])
  const entries = pure.normalizeSkillEntries([
    { id: 'sk.a', version: 'v1', mode: 'replace', params: { NODE_ID: 'n-1', OK: true, N: 3, BAD: { x: 1 } } },
    { id: 'sk.b' },
    { id: 'sk.c', mode: 'weird', params: 'nope' },
  ])
  assert.equal(entries.length, 3)
  assert.deepEqual(entries[0], { id: 'sk.a', version: 'v1', mode: 'replace', params: { NODE_ID: 'n-1', OK: true, N: 3 } })
  assert.deepEqual(entries[1], { id: 'sk.b', mode: 'append' })
  assert.deepEqual(entries[2], { id: 'sk.c', mode: 'append' })
})

test('TU15 纯函数：skillCatalogIndex 归一（无 id 过滤、去重、占位符过滤、name 兜底 id、不假设响应含正文）', () => {
  const pure = loadClientExports().__templatePanel
  assert.deepEqual(pure.skillCatalogIndex(null), { templates: [], byId: {} })
  assert.deepEqual(pure.skillCatalogIndex({}), { templates: [], byId: {} })
  const index = pure.skillCatalogIndex({
    templates: [
      CATALOG_BODY.templates[0],
      { id: 'sk.research' }, // 重复 id → 丢弃
      { name: '没有 id' }, // 无 id → 丢弃
      { id: 'sk.empty', placeholders: ['OK', '', 3, null] },
    ],
  })
  assert.equal(index.templates.length, 2)
  assert.equal(index.byId['sk.research'].name, '研究检索')
  assert.equal(index.byId['sk.research'].roles, 'research')
  assert.deepEqual(index.byId['sk.research'].placeholders, ['NODE_ID', 'TOPIC'])
  assert.deepEqual(index.byId['sk.empty'].placeholders, ['OK'])
  assert.equal(index.byId['sk.empty'].name, 'sk.empty')
})

test('TU15 纯函数：skillEntryAdd 添加 {id,version,mode:\'append\',params:{}} 且不改原节点；重复 id 拒绝', () => {
  const pure = loadClientExports().__templatePanel
  const node = { id: 'N1', type: 'session', title: '研究', prompt: 'p' }
  const before = JSON.stringify(node)
  const result = pure.skillEntryAdd(node, CATALOG_BODY.templates[0])
  assert.equal(result.ok, true)
  assert.deepEqual(result.node.config.skills, [{ id: 'sk.research', version: 'v1', mode: 'append', params: {} }])
  assert.equal(JSON.stringify(node), before, '原节点不得被污染')
  const dup = pure.skillEntryAdd(result.node, CATALOG_BODY.templates[0])
  assert.equal(dup.ok, false)
  assert.equal(dup.error, '该技能已添加：sk.research')
  // 无 version 的目录记录 → 不写 version 键
  const noVersion = pure.skillEntryAdd(node, { id: 'sk.plain' })
  assert.deepEqual(noVersion.node.config.skills, [{ id: 'sk.plain', mode: 'append', params: {} }])
})

test('TU15 纯函数：skillEntryRemove 移除最后一项 → 删 config.skills 与空 config 容器；保留其它 config 键', () => {
  const pure = loadClientExports().__templatePanel
  const solo = { id: 'N1', type: 'session', config: { skills: [{ id: 'sk.research', mode: 'append', params: {} }] } }
  const emptied = pure.skillEntryRemove(solo, 0)
  assert.equal(emptied.ok, true)
  assert.equal(emptied.node.config, undefined, '最后一项移除后 config.skills 删除；skills-only config 空容器一并清理')
  const mixed = { id: 'N1', type: 'session', config: { timeoutMs: 5000, skills: [{ id: 'sk.a', mode: 'append' }, { id: 'sk.b', mode: 'append' }] } }
  const kept = pure.skillEntryRemove(mixed, 0)
  assert.deepEqual(kept.node.config, { timeoutMs: 5000, skills: [{ id: 'sk.b', mode: 'append' }] })
  const bad = pure.skillEntryRemove(solo, 5)
  assert.equal(bad.ok, false)
})

test('TU15 纯函数：skillEntrySetMode 闭集 append|replace；skillEntrySetParam NODE_ID 留空不写/填了写入、空 params 键删除', () => {
  const pure = loadClientExports().__templatePanel
  const node = { id: 'N1', type: 'session', config: { skills: [{ id: 'sk.research', version: 'v1', mode: 'append', params: {} }] } }
  const replaced = pure.skillEntrySetMode(node, 0, 'replace')
  assert.equal(replaced.ok, true)
  assert.deepEqual(
    replaced.node.config.skills[0],
    { id: 'sk.research', version: 'v1', mode: 'replace', params: {} },
    'mode 切换不丢未填写参数的空 params 容器（round-trip 保真）',
  )
  assert.equal(pure.skillEntrySetMode(node, 0, 'nope').ok, false)
  const written = pure.skillEntrySetParam(replaced.node, 0, 'NODE_ID', 'node-x')
  assert.deepEqual(written.node.config.skills[0].params, { NODE_ID: 'node-x' })
  const cleared = pure.skillEntrySetParam(written.node, 0, 'NODE_ID', '')
  assert.equal(cleared.node.config.skills[0].params, undefined, '参数清空后 params 键整体删除')
  const blank = pure.skillEntrySetParam(node, 0, 'NODE_ID', '')
  assert.deepEqual(
    blank.node.config.skills[0],
    { id: 'sk.research', version: 'v1', mode: 'append' },
    '清空未写入的参数键 → params 空容器一并删除（不落空对象）',
  )
  assert.equal(pure.skillEntrySetParam(node, 9, 'NODE_ID', 'x').ok, false)
  assert.equal(pure.skillEntrySetParam(node, 0, 'NODE_ID', { obj: 1 }).ok, false)
})

test('TU15 纯函数：skillEntrySetMode node-level 统一——切换任一条 → 全部条目同 mode（version/params 保留）', () => {
  const pure = loadClientExports().__templatePanel
  const node = {
    id: 'N1',
    type: 'session',
    config: {
      timeoutMs: 5000,
      skills: [
        { id: 'sk.a', version: 'v1', mode: 'append', params: { NODE_ID: 'a' } },
        { id: 'sk.b', mode: 'append' },
      ],
    },
  }
  const before = JSON.stringify(node)
  const replaced = pure.skillEntrySetMode(node, 1, 'replace')
  assert.equal(replaced.ok, true)
  assert.deepEqual(
    replaced.node.config.skills,
    [
      { id: 'sk.a', version: 'v1', mode: 'replace', params: { NODE_ID: 'a' } },
      { id: 'sk.b', mode: 'replace' },
    ],
    '切换 index=1 → 全部条目同步为 replace；各条目 version/params 逐字保留',
  )
  assert.equal(replaced.node.config.timeoutMs, 5000, '其它 config 键不动')
  assert.equal(JSON.stringify(node), before, '原节点不得被污染')
  // 外部模板带入的混合列表：切换任一条后归一
  const mixed = {
    id: 'N1',
    type: 'session',
    config: { skills: [{ id: 'sk.a', mode: 'append' }, { id: 'sk.b', mode: 'replace' }] },
  }
  const unified = pure.skillEntrySetMode(mixed, 0, 'append')
  assert.deepEqual(
    unified.node.config.skills,
    [{ id: 'sk.a', mode: 'append' }, { id: 'sk.b', mode: 'append' }],
    '混合列表切换 → 全部归一为所选 mode（UI 无法产出混合 mode）',
  )
  // 闭集与越界不变
  assert.equal(pure.skillEntrySetMode(node, 1, 'nope').ok, false)
  assert.equal(pure.skillEntrySetMode(node, 5, 'append').ok, false)
})

test('TU15 纯函数：skillEntryAdd 继承统一 mode；外部混合列表添加 → 全列表统一（UI 永不产出混合 mode）', () => {
  const pure = loadClientExports().__templatePanel
  // 既有条目统一 replace → 新条目继承 replace
  const replaceNode = {
    id: 'N1',
    type: 'session',
    config: { skills: [{ id: 'sk.a', mode: 'replace', params: { X: '1' } }] },
  }
  const inherited = pure.skillEntryAdd(replaceNode, { id: 'sk.b' })
  assert.deepEqual(
    inherited.node.config.skills,
    [{ id: 'sk.a', mode: 'replace', params: { X: '1' } }, { id: 'sk.b', mode: 'replace', params: {} }],
    '新条目继承既有统一 mode',
  )
  // 外部混合列表添加 → 全列表统一为缺省 append
  const mixedNode = {
    id: 'N1',
    type: 'session',
    config: { skills: [{ id: 'sk.a', mode: 'append', params: { A: 1 } }, { id: 'sk.b', mode: 'replace' }] },
  }
  const repaired = pure.skillEntryAdd(mixedNode, { id: 'sk.c', version: 'v9' })
  assert.deepEqual(
    repaired.node.config.skills,
    [
      { id: 'sk.a', mode: 'append', params: { A: 1 } },
      { id: 'sk.b', mode: 'append' },
      { id: 'sk.c', version: 'v9', mode: 'append', params: {} },
    ],
    '混合列表添加 → 归一为 append（缺省语义）并保持 version/params',
  )
})

// ---------- UI 级（React 桩驱动真实 TemplateDetail） ----------

test('TU15 UI：目录加载→下拉选项/描述正确；添加 sk.research → 应用+保存走既有 PUT，body 含 {id,version,mode,params}', async () => {
  const exports = loadClientExports()
  const rt = makeReactStub()
  const runtime = exports.__templatePanel.createRuntime(rt.api, {})
  const template = makeTemplate()
  const props = makeProps(template)
  const fake = makeFetchFake({
    'GET /flow-panel/skill-catalog': CATALOG_BODY,
    'PUT /flow-panel/templates/tpl-skills-demo': makeSaveRoute(),
  })
  const prevFetch = globalThis.fetch
  globalThis.fetch = fake.fetch
  try {
    let tree = await openDetail(rt, runtime, props)
    // 目录已就绪：下拉在（选中 session 节点前技能分区不出现——先选节点）
    selectQuickNode(tree, 'N1')
    tree = rerender(rt, runtime, props)
    assert.ok(nodeText(tree).includes('技能模板（Skills）'), 'session 节点应显示技能分区')
    const select = findNode(tree, (n) => n.tag === 'select')
    assert.ok(select, '应有技能模板下拉')
    // React 桩不展平嵌套 children 数组（真 React 会展平），用 collectNodes 收集 option。
    const optionTexts = collectNodes(select, (n) => n.tag === 'option')
      .map((option) => nodeText(option))
      .filter((text) => text !== '')
    assert.deepEqual(optionTexts, ['选择技能模板…', '研究检索（sk.research）', '批判审查（sk.critique）'])
    assert.equal(select.props.value, '', '下拉初始未选中')
    assert.equal(nodeText(tree).includes('联网检索并汇总要点'), false, '描述仅在添加后随条目显示（下拉阶段只列名称+id）')

    select.props.onChange({ target: { value: 'sk.research' } })
    tree = rerender(rt, runtime, props)
    clickButton(tree, '添加技能')
    tree = rerender(rt, runtime, props)
    const sectionText = nodeText(findNode(tree, (n) => n.props !== undefined && n.props['data-skills-section'] === 'true'))
    assert.ok(sectionText.includes('研究检索'), '条目标题用目录 name')
    assert.ok(sectionText.includes('sk.research'), '条目 id 可见')
    assert.ok(sectionText.includes('NODE_ID') && sectionText.includes('TOPIC'), '占位符自动生成参数行')
    assert.equal(sectionText.includes('该模板无需参数'), false)

    // 应用节点修改 → 保存模板（既有 PUT 通道）
    clickButton(tree, '应用节点修改')
    tree = rerender(rt, runtime, props)
    clickButton(tree, '保存模板 / 重命名')
    await flush()
    await flush()
    tree = rerender(rt, runtime, props)
    const puts = fake.calls.filter((call) => call.method === 'PUT' && call.url === '/flow-panel/templates/tpl-skills-demo')
    assert.equal(puts.length, 1, '保存恰一次 PUT')
    const savedNode = puts[0].body.flow.nodes[0]
    assert.deepEqual(savedNode.config.skills, [{ id: 'sk.research', version: 'v1', mode: 'append', params: {} }])
    // 既有字段逐字不变
    assert.equal(savedNode.prompt, '请研究 {{TOPIC}}')
    assert.deepEqual(savedNode.agentOptions, { provider: 'deepseek-official', model: 'deepseek-v4.1-flash' })
    // 通道守卫：只允许 GET 目录 + PUT 模板保存，无 POST、无新路由
    for (const call of fake.calls) {
      assert.ok(call.url.indexOf('/flow-panel/') === 0, '请求都落在面板路由内: ' + call.url)
      assert.ok(call.method === 'GET' || call.method === 'PUT', '不得出现新写动词: ' + call.method)
    }
    assert.ok(fake.calls.some((call) => call.method === 'GET' && call.url === '/flow-panel/skill-catalog'))
    assert.equal(fake.calls.some((call) => call.method === 'POST'), false, '不得新增 POST 通道')
  } finally {
    globalThis.fetch = prevFetch
  }
})

test('TU15 UI：参数行 NODE_ID 留空不写入 / 填了写入；TOPIC 填写写入；mode→replace 持久化', async () => {
  const exports = loadClientExports()
  const rt = makeReactStub()
  const runtime = exports.__templatePanel.createRuntime(rt.api, {})
  const props = makeProps(makeTemplate())
  const fake = makeFetchFake({
    'GET /flow-panel/skill-catalog': CATALOG_BODY,
    'PUT /flow-panel/templates/tpl-skills-demo': makeSaveRoute(),
  })
  const prevFetch = globalThis.fetch
  globalThis.fetch = fake.fetch
  try {
    let tree = await openDetail(rt, runtime, props)
    selectQuickNode(tree, 'N1')
    tree = rerender(rt, runtime, props)
    const select = findNode(tree, (n) => n.tag === 'select')
    select.props.onChange({ target: { value: 'sk.research' } })
    tree = rerender(rt, runtime, props)
    clickButton(tree, '添加技能')
    tree = rerender(rt, runtime, props)

    // NODE_ID 填写、TOPIC 留空
    const nodeIdInput = findNode(tree, (n) => n.tag === 'input' && n.props.placeholder === '（留空自动取节点 ID）')
    assert.ok(nodeIdInput, 'NODE_ID 参数行带「留空自动取节点 ID」提示')
    nodeIdInput.props.onChange({ target: { value: 'node-custom' } })
    tree = rerender(rt, runtime, props)
    // mode 切替换
    clickButton(tree, '替换')
    tree = rerender(rt, runtime, props)
    clickButton(tree, '应用节点修改')
    tree = rerender(rt, runtime, props)
    clickButton(tree, '保存模板 / 重命名')
    await flush()
    await flush()
    tree = rerender(rt, runtime, props)
    const put = fake.calls.find((call) => call.method === 'PUT' && call.url === '/flow-panel/templates/tpl-skills-demo')
    const entry = put.body.flow.nodes[0].config.skills[0]
    assert.deepEqual(entry, { id: 'sk.research', version: 'v1', mode: 'replace', params: { NODE_ID: 'node-custom' } })
    assert.equal(Object.prototype.hasOwnProperty.call(entry.params, 'TOPIC'), false, 'TOPIC 留空不写入')
  } finally {
    globalThis.fetch = prevFetch
  }
})

test('TU15 UI：两条技能切换任一条「替换」→ 全部条目 mode 同步，保存 payload mode 一致；切回「追加」同理', async () => {
  const exports = loadClientExports()
  const rt = makeReactStub()
  const runtime = exports.__templatePanel.createRuntime(rt.api, {})
  const props = makeProps(makeTemplate())
  const fake = makeFetchFake({
    'GET /flow-panel/skill-catalog': CATALOG_BODY,
    'PUT /flow-panel/templates/tpl-skills-demo': makeSaveRoute(),
  })
  const prevFetch = globalThis.fetch
  globalThis.fetch = fake.fetch
  try {
    let tree = await openDetail(rt, runtime, props)
    selectQuickNode(tree, 'N1')
    tree = rerender(rt, runtime, props)
    const select = findNode(tree, (n) => n.tag === 'select')
    select.props.onChange({ target: { value: 'sk.research' } })
    tree = rerender(rt, runtime, props)
    clickButton(tree, '添加技能')
    tree = rerender(rt, runtime, props)
    select.props.onChange({ target: { value: 'sk.critique' } })
    tree = rerender(rt, runtime, props)
    clickButton(tree, '添加技能')
    tree = rerender(rt, runtime, props)

    // 切换第一条为替换 → 全部条目同步
    clickButton(tree, '替换')
    tree = rerender(rt, runtime, props)
    clickButton(tree, '应用节点修改')
    tree = rerender(rt, runtime, props)
    clickButton(tree, '保存模板 / 重命名')
    await flush()
    await flush()
    tree = rerender(rt, runtime, props)
    const puts = fake.calls.filter((call) => call.method === 'PUT' && call.url === '/flow-panel/templates/tpl-skills-demo')
    assert.equal(puts.length, 1)
    assert.deepEqual(
      puts[0].body.flow.nodes[0].config.skills,
      [
        { id: 'sk.research', version: 'v1', mode: 'replace', params: {} },
        { id: 'sk.critique', version: 'v2', mode: 'replace', params: {} },
      ],
      '保存 payload：两条目 mode 一致（replace），version 逐字保留',
    )

    // 切回追加 → 再次保存，全部条目同步回 append
    clickButton(tree, '追加')
    tree = rerender(rt, runtime, props)
    clickButton(tree, '应用节点修改')
    tree = rerender(rt, runtime, props)
    clickButton(tree, '保存模板 / 重命名')
    await flush()
    await flush()
    const putsAfter = fake.calls.filter((call) => call.method === 'PUT' && call.url === '/flow-panel/templates/tpl-skills-demo')
    assert.equal(putsAfter.length, 2)
    assert.deepEqual(
      putsAfter[1].body.flow.nodes[0].config.skills.map((entry) => entry.mode),
      ['append', 'append'],
      '切回追加后 payload mode 一致（append）',
    )
  } finally {
    globalThis.fetch = prevFetch
  }
})
test('TU15 UI：移除最后一项 → 保存后 config.skills 不存在（不落空数组）；重复添加阻止并提示', async () => {
  const exports = loadClientExports()
  const rt = makeReactStub()
  const runtime = exports.__templatePanel.createRuntime(rt.api, {})
  const props = makeProps(makeTemplate())
  const fake = makeFetchFake({
    'GET /flow-panel/skill-catalog': CATALOG_BODY,
    'PUT /flow-panel/templates/tpl-skills-demo': makeSaveRoute(),
  })
  const prevFetch = globalThis.fetch
  globalThis.fetch = fake.fetch
  try {
    let tree = await openDetail(rt, runtime, props)
    selectQuickNode(tree, 'N1')
    tree = rerender(rt, runtime, props)
    findNode(tree, (n) => n.tag === 'select').props.onChange({ target: { value: 'sk.research' } })
    tree = rerender(rt, runtime, props)
    clickButton(tree, '添加技能')
    tree = rerender(rt, runtime, props)
    assert.equal(findNode(tree, (n) => n.tag === 'select').props.value, '', '添加成功后下拉选中清空（防手滑重复添加）')
    // 重新选择同一技能再点添加 → 明确的重复提示，条目不重复
    findNode(tree, (n) => n.tag === 'select').props.onChange({ target: { value: 'sk.research' } })
    tree = rerender(rt, runtime, props)
    clickButton(tree, '添加技能')
    tree = rerender(rt, runtime, props)
    assert.ok(nodeText(tree).includes('该技能已添加：sk.research'), '重复添加须提示且不加入')
    clickButton(tree, '应用节点修改')
    tree = rerender(rt, runtime, props)
    clickButton(tree, '保存模板 / 重命名')
    await flush()
    await flush()
    tree = rerender(rt, runtime, props)
    let put = fake.calls.find((call) => call.method === 'PUT')
    assert.equal(put.body.flow.nodes[0].config.skills.length, 1, '重复添加未生效')

    // 移除最后一项 → 应用 → 保存：config.skills 不存在
    clickButton(tree, '移除')
    tree = rerender(rt, runtime, props)
    clickButton(tree, '应用节点修改')
    tree = rerender(rt, runtime, props)
    clickButton(tree, '保存模板 / 重命名')
    await flush()
    await flush()
    tree = rerender(rt, runtime, props)
    const puts = fake.calls.filter((call) => call.method === 'PUT')
    const lastPut = puts[puts.length - 1]
    const savedNode = lastPut.body.flow.nodes[0]
    assert.equal(
      JSON.stringify(savedNode).indexOf('skills') !== -1,
      false,
      '移除最后一项后保存 payload 不含 skills（不落空数组）',
    )
    assert.deepEqual(savedNode, {
      id: 'N1',
      type: 'session',
      title: '研究节点',
      prompt: '请研究 {{TOPIC}}',
      agentOptions: { provider: 'deepseek-official', model: 'deepseek-v4.1-flash' },
    })
  } finally {
    globalThis.fetch = prevFetch
  }
})

test('TU15 UI：目录失败只落局部错误（不阻塞其它编辑）+ 手动重试成功；未就绪时「添加技能」禁用', async () => {
  const exports = loadClientExports()
  const rt = makeReactStub()
  const runtime = exports.__templatePanel.createRuntime(rt.api, {})
  const props = makeProps(makeTemplate())
  const fake = makeFetchFake({
    'GET /flow-panel/skill-catalog': { status: 500, body: { error: { code: 'E_X', message: 'boom' } } },
    'PUT /flow-panel/templates/tpl-skills-demo': makeSaveRoute(),
  })
  const prevFetch = globalThis.fetch
  globalThis.fetch = fake.fetch
  try {
    let tree = await openDetail(rt, runtime, props)
    selectQuickNode(tree, 'N1')
    tree = rerender(rt, runtime, props)
    assert.ok(nodeText(tree).includes('技能目录加载失败：boom'), '失败落局部错误提示')
    const addButton = findNode(tree, (n) => n.tag === 'button' && nodeText(n) === '添加技能')
    assert.equal(addButton.props.disabled, true, '目录未就绪时添加禁用')
    // 不阻塞其它编辑：prompt 检查器行仍在，标题行可编辑
    assert.ok(findNode(tree, (n) => n.tag === 'textarea' && typeof n.props.value === 'string' && n.props.value.indexOf('请研究') === 0), '字段轨其它编辑不受目录失败影响')

    // 手动重试 → 恢复
    fake.routes['GET /flow-panel/skill-catalog'] = CATALOG_BODY
    clickButton(tree, '重试')
    await flush()
    await flush()
    tree = rerender(rt, runtime, props)
    assert.equal(nodeText(tree).includes('技能目录加载失败'), false, '重试成功后错误消失')
    const select = findNode(tree, (n) => n.tag === 'select')
    assert.ok(select, '重试成功后下拉可用')
    const addAfter = findNode(tree, (n) => n.tag === 'button' && nodeText(n) === '添加技能')
    assert.equal(addAfter.props.disabled, false, '目录就绪后添加可用')
  } finally {
    globalThis.fetch = prevFetch
  }
})

test('TU15 UI：非 session 节点无技能分区；目录中不存在的 id 显示原 id + 「目录中不存在」且参数仍可编辑', async () => {
  const exports = loadClientExports()
  const rt = makeReactStub()
  const runtime = exports.__templatePanel.createRuntime(rt.api, {})
  const template = makeTemplate()
  template.flow.nodes[0] = Object.assign(template.flow.nodes[0], {
    config: { skills: [{ id: 'sk.ghost', mode: 'append', params: { NODE_ID: 'kept' } }] },
  })
  const props = makeProps(template)
  const fake = makeFetchFake({ 'GET /flow-panel/skill-catalog': CATALOG_BODY })
  const prevFetch = globalThis.fetch
  globalThis.fetch = fake.fetch
  try {
    // 速选行只在未选中节点时显示（选中后检查器切节点编辑器），节点切换用两个独立渲染轮验证。
    // 第一轮：选中 N1 → 未知 id（sk.ghost）显示原 id + 「目录中不存在」，参数仍可编辑。
    let tree = await openDetail(rt, runtime, props)
    selectQuickNode(tree, 'N1')
    tree = rerender(rt, runtime, props)
    const sectionText = nodeText(findNode(tree, (n) => n.props !== undefined && n.props['data-skills-section'] === 'true'))
    assert.ok(sectionText.includes('sk.ghost'), '未知 id 显示原 id')
    assert.ok(sectionText.includes('目录中不存在'), '未知 id 红字提示')
    assert.ok(sectionText.includes('NODE_ID'), '目录不可用时已有参数键仍渲染')
    const ghostInput = findNode(tree, (n) => n.tag === 'input' && n.props.placeholder === '（留空自动取节点 ID）')
    assert.equal(ghostInput.props.value, 'kept', '已有参数值保留可编辑')

    // 第二轮（全新渲染实例）：选中 J1（judge）→ 不显示技能分区
    const rt2 = makeReactStub()
    const runtime2 = exports.__templatePanel.createRuntime(rt2.api, {})
    const props2 = makeProps(makeTemplate())
    let tree2 = await openDetail(rt2, runtime2, props2)
    selectQuickNode(tree2, 'J1')
    tree2 = rerender(rt2, runtime2, props2)
    assert.equal(nodeText(tree2).includes('技能模板（Skills）'), false, 'judge 节点不显示技能分区')
  } finally {
    globalThis.fetch = prevFetch
  }
})

test('TU15 UI：未选技能时保存 payload 与原模板一致（无 skills 键、无空 config）', async () => {
  const exports = loadClientExports()
  const rt = makeReactStub()
  const runtime = exports.__templatePanel.createRuntime(rt.api, {})
  const template = makeTemplate()
  const pristineFlow = JSON.parse(JSON.stringify(template.flow))
  const props = makeProps(template)
  const fake = makeFetchFake({
    'GET /flow-panel/skill-catalog': CATALOG_BODY,
    'PUT /flow-panel/templates/tpl-skills-demo': makeSaveRoute(),
  })
  const prevFetch = globalThis.fetch
  globalThis.fetch = fake.fetch
  try {
    let tree = await openDetail(rt, runtime, props)
    selectQuickNode(tree, 'N1')
    tree = rerender(rt, runtime, props)
    clickButton(tree, '应用节点修改')
    tree = rerender(rt, runtime, props)
    clickButton(tree, '保存模板 / 重命名')
    await flush()
    await flush()
    const put = fake.calls.find((call) => call.method === 'PUT')
    assert.deepEqual(put.body.flow, pristineFlow, '未添加技能时保存 payload 与原模板逐字一致')
  } finally {
    globalThis.fetch = prevFetch
  }
})

// ---------- 源码面守卫（锁住安全面与版本位） ----------

test('TU15 守卫：CLIENT_REV 升至 2026-12-17d；SKILL_CATALOG_PATH 只读 GET；无 innerHTML；新样式键登记 createStyles', () => {
  const source = fs.readFileSync(CLIENT_PATH, 'utf8')
  assert.match(source, /var CLIENT_REV = '2026-12-17d'/)
  assert.match(source, /var SKILL_CATALOG_PATH = '\/flow-panel\/skill-catalog'/)
  assert.equal(/javascript:/i.test(source), false)
  assert.equal(source.includes('dangerouslySetInnerHTML'), false)
  assert.equal(source.includes('innerHTML'), false)
  // G9 安全面不回退：POST 字面量恰 1（M1.1 decide 专用）
  const postCount = (source.match(/method: 'POST'/g) || []).length
  assert.equal(postCount, 1)
  const stylesStart = source.indexOf('function createStyles(')
  const stylesEnd = source.indexOf('function useStore(')
  const stylesSlice = source.slice(stylesStart, stylesEnd)
  for (const key of [
    'skillEntryProto',
    'skillEntryHeadProto',
    'skillParamGridProto',
    'skillParamRowProto',
    'skillKeyLabelProto',
    'skillSelectProto',
    'skillMissingChipProto',
  ]) {
    assert.match(stylesSlice, new RegExp('(^|\\n)\\s*' + key + ': \\{'), '样式键须登记在 createStyles：' + key)
  }
})
