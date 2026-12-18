// URE D-10：模板 CRUD（新建/重命名/编辑/删除/校验）+ 多层声明式子计划模板保存与重放 + 节点属性编辑纯函数。
import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { EventEmitter } from 'node:events'
import { fileURLToPath } from 'node:url'

import { createPanelRequestHandler } from '../index.js'
import { parseOrchestration } from '../lib/orch-config.js'
import { FlowEngine, FakeSessionExecutor, createMemoryJournal, VirtualClock, validateFlowDefinition, validateLedgerPathOrder } from '../flow-core/index.js'

const TEST_DIR = path.dirname(fileURLToPath(import.meta.url))
const CLIENT_PATH = path.join(TEST_DIR, '..', 'client.js')

function makeReq(options = {}) {
  const req = new EventEmitter()
  req.method = options.method ?? 'GET'
  req.url = options.url ?? '/flow-panel/templates'
  req.headers = { host: options.host ?? '127.0.0.1:10731' }
  if (options.body !== undefined) {
    const raw = Buffer.from(JSON.stringify(options.body), 'utf8')
    req.headers['content-length'] = String(raw.length)
    req._rawBody = raw
  }
  req.destroy = () => {}
  return req
}

function makeRes() {
  const record = { statusCode: null, headers: {}, body: '' }
  const res = {
    statusCode: 200,
    setHeader(key, value) {
      record.headers[String(key).toLowerCase()] = value
    },
    end(body) {
      record.statusCode = res.statusCode
      record.body = body === undefined ? '' : String(body)
    },
  }
  return { res, record }
}

async function call(handler, options = {}) {
  const { res, record } = makeRes()
  const req = makeReq(options)
  const pending = handler(req, res)
  if (req._rawBody !== undefined) {
    process.nextTick(() => {
      req.emit('data', req._rawBody)
      req.emit('end')
    })
  }
  await pending
  let json = null
  try {
    json = record.body === '' ? null : JSON.parse(record.body)
  } catch {
    json = null
  }
  return { statusCode: record.statusCode, body: record.body, json }
}

function makeHandler(dir) {
  const config = { orchestration: parseOrchestration({ storageDir: dir }) }
  return createPanelRequestHandler({
    config,
    log: () => {},
    panelView: { listRuns: () => [], readRun: () => null, readEvents: () => [] },
    getHostCwd: async () => ({ cwd: null, source: null }),
  })
}

function makeNestedFlow() {
  return {
    id: 'flow-nested-template',
    title: '多层嵌套模板',
    nodes: [
      { id: 'start', type: 'start' },
      {
        id: 'lead',
        type: 'session',
        title: '父节点',
        config: {
          prompt: '父节点任务',
          subplan: {
            mode: 'declared',
            nodes: [
              { id: 'sub-start', type: 'start' },
              {
                id: 'mid',
                type: 'session',
                title: '中间节点',
                config: {
                  prompt: '中间节点任务',
                  subplan: {
                    mode: 'declared',
                    nodes: [
                      { id: 'inner-start', type: 'start' },
                      { id: 'w', type: 'session', title: '叶子', config: { prompt: '叶子任务' } },
                      { id: 'inner-end', type: 'end' },
                    ],
                    edges: [
                      { from: 'inner-start', to: 'w' },
                      { from: 'w', to: 'inner-end' },
                    ],
                  },
                },
              },
              { id: 'sub-end', type: 'end' },
            ],
            edges: [
              { from: 'sub-start', to: 'mid' },
              { from: 'mid', to: 'sub-end' },
            ],
          },
        },
      },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'lead' },
      { from: 'lead', to: 'end' },
    ],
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

test('[D-10-1] PUT /templates/<id> 新建嵌套声明式模板 → 201；列表出现且可读取完整 flow', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ure-tu14e-'))
  const handler = makeHandler(dir)
  const flow = makeNestedFlow()
  const created = await call(handler, {
    method: 'PUT',
    url: '/flow-panel/templates/tpl-nested',
    body: { name: '嵌套模板', flow, notes: '多层' },
  })
  assert.equal(created.statusCode, 201, JSON.stringify(created.json))
  assert.equal(created.json.ok, true)
  assert.equal(created.json.template.id, 'tpl-nested')
  assert.equal(created.json.template.name, '嵌套模板')
  assert.equal(created.json.engineFace, 'dag')

  const listed = await call(handler, { url: '/flow-panel/templates' })
  assert.equal(listed.statusCode, 200)
  assert.equal(listed.json.count, 1)
  assert.equal(listed.json.templates[0].id, 'tpl-nested')

  const detail = await call(handler, { url: '/flow-panel/templates/tpl-nested' })
  assert.equal(detail.statusCode, 200)
  assert.equal(detail.json.template.flow.nodes[1].config.subplan.nodes[1].config.subplan.nodes[1].id, 'w')
})

test('[D-10-2] PUT 重命名/编辑节点；id 不可改；DELETE 删除后 404', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ure-tu14e-'))
  const handler = makeHandler(dir)
  const flow = makeNestedFlow()
  const created = await call(handler, {
    method: 'PUT',
    url: '/flow-panel/templates/tpl-edit',
    body: { name: '旧名', flow },
  })
  assert.equal(created.statusCode, 201)

  const changed = JSON.parse(JSON.stringify(flow))
  changed.nodes[1].config.prompt = '改过的父节点任务'
  const updated = await call(handler, {
    method: 'PUT',
    url: '/flow-panel/templates/tpl-edit',
    body: { name: '新名字', notes: '已重命名', flow: changed },
  })
  assert.equal(updated.statusCode, 200, JSON.stringify(updated.json))
  assert.equal(updated.json.template.name, '新名字')
  assert.equal(updated.json.template.flow.nodes[1].config.prompt, '改过的父节点任务')

  const withId = await call(handler, {
    method: 'PUT',
    url: '/flow-panel/templates/tpl-edit',
    body: { name: 'x', id: 'other', flow: changed },
  })
  assert.equal(withId.statusCode, 400, 'id 不可改')

  const removed = await call(handler, { method: 'DELETE', url: '/flow-panel/templates/tpl-edit' })
  assert.equal(removed.statusCode, 200)
  assert.equal(removed.json.ok, true)
  const gone = await call(handler, { url: '/flow-panel/templates/tpl-edit' })
  assert.equal(gone.statusCode, 404)
})

test('[D-10-3] PUT /templates/validate：合法嵌套 flow → valid=true；非法 flow → 200 valid=false violations 非空', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ure-tu14e-'))
  const handler = makeHandler(dir)
  const valid = await call(handler, {
    method: 'PUT',
    url: '/flow-panel/templates/validate',
    body: { flow: makeNestedFlow() },
  })
  assert.equal(valid.statusCode, 200)
  assert.equal(valid.json.ok, true)
  assert.equal(valid.json.valid, true)
  assert.equal(valid.json.engineFace, 'dag')
  assert.ok(Array.isArray(valid.json.violations))

  const invalid = await call(handler, {
    method: 'PUT',
    url: '/flow-panel/templates/validate',
    body: { flow: { id: 'bad-flow', nodes: [{ id: 'start', type: 'start' }], edges: [] } },
  })
  assert.equal(invalid.statusCode, 200)
  assert.equal(invalid.json.ok, true)
  assert.equal(invalid.json.valid, false)
  assert.ok(invalid.json.violations.length > 0)
})

test('[D-10-4] 多层模板保存→读取→重放：内核 validateFlowDefinition + FlowEngine（Fake 执行器）跑通嵌套子计划，账本顺序合法', { timeout: 60_000 }, async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ure-tu14e-'))
  const handler = makeHandler(dir)
  const saved = await call(handler, {
    method: 'PUT',
    url: '/flow-panel/templates/tpl-replay',
    body: { name: '重放模板', flow: makeNestedFlow() },
  })
  assert.equal(saved.statusCode, 201, JSON.stringify(saved.json))
  const detail = await call(handler, { url: '/flow-panel/templates/tpl-replay' })
  assert.equal(detail.statusCode, 200)
  const flow = detail.json.template.flow

  const compiled = validateFlowDefinition(flow, { engineFace: 'dag' })
  const journal = createMemoryJournal({ runId: 'tpl-replay-run', recordVersion: 2 })
  const exec = new FakeSessionExecutor({
    behaviors: {
      lead: { kind: 'ok', output: { note: 'lead-own' } },
      mid: { kind: 'ok', output: { note: 'mid-own' } },
      w: { kind: 'ok', output: { text: 'LEAF-OK' } },
    },
  })
  const engine = new FlowEngine({ executors: { default: exec, session: exec }, clock: new VirtualClock(0, 10) })
  const result = await engine.run(compiled, { runId: 'tpl-replay-run', journal, engineFace: 'dag' })
  assert.equal(result.status, 'succeeded')
  const entries = journal.snapshot()
  const opened = entries.filter((entry) => entry.event === 'plan/opened')
  const closed = entries.filter((entry) => entry.event === 'plan/closed')
  assert.equal(opened.length, 2, '两层子计划都开启')
  assert.equal(closed.length, 2, '两层子计划都收口')
  assert.deepEqual(closed.map((entry) => entry.payload?.path).sort(), ['/lead', '/lead/mid'])
  const order = validateLedgerPathOrder(entries)
  assert.equal(order.ok, true, JSON.stringify(order.violations || []))
})

test('[D-10-5] client 模板纯函数：嵌套 templateFlowView / templateNodeAt / replaceTemplateNode（深拷贝不污染原 flow）', () => {
  const exports = loadClientExports()
  const tp = exports.__templatePanel
  const flow = makeNestedFlow()
  const view = tp.templateFlowView({ id: 'tpl-nested', flow })
  assert.equal(view.engineFace, 'dag')
  assert.equal(view.templateMode, true)
  assert.deepEqual(view.subplans.map((s) => s.path), ['/lead', '/lead/mid'])
  assert.equal(view.subplans[1].parentPath, '/lead')
  assert.equal(view.subplans[1].parentNodeId, 'mid')

  const leaf = tp.templateNodeAt(flow, 'w', '/lead/mid')
  assert.equal(leaf.id, 'w')
  assert.equal(leaf.config.prompt, '叶子任务')
  assert.equal(tp.templateNodeAt(flow, 'missing', '/lead/mid'), null)

  const next = tp.replaceTemplateNode(flow, 'w', '/lead/mid', Object.assign({}, leaf, { config: { prompt: '新叶子任务' } }))
  assert.ok(next)
  assert.equal(tp.templateNodeAt(next, 'w', '/lead/mid').config.prompt, '新叶子任务')
  assert.equal(tp.templateNodeAt(flow, 'w', '/lead/mid').config.prompt, '叶子任务', '原 flow 不被修改')
})

test('[D-10-6] client 模板编辑接线：模板页可新建/编辑/校验/保存/删除 + 点击节点编辑；不新增 POST 字面量', () => {
  const source = fs.readFileSync(CLIENT_PATH, 'utf8')
  assert.ok(source.includes('function jsonSend('))
  // T-U14g 视觉复核：模板图标题带节点/边计数（『模板流程图（N 节点 / E 边）』），行为不变、锚点更精确。
  assert.ok(source.includes("'模板流程图（'"))
  assert.ok(source.includes('onNodeClick'))
  assert.ok(source.includes('新建模板'))
  assert.ok(source.includes('保存模板 / 重命名'))
  assert.ok(source.includes('校验模板'))
  assert.ok(source.includes('删除模板'))
  assert.ok(source.includes('应用节点修改'))
  assert.ok(source.includes('templateNodeAt'))
  assert.ok(source.includes('replaceTemplateNode'))
  assert.ok(source.includes("TEMPLATES_PATH + '/validate'"))
  assert.equal((source.match(/\bPOST\b/g) || []).length, 1, 'client.js 仍只保留既有 1 处 POST（模板写入走 PUT/DELETE）')
})
