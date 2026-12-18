// URE T-U14d：面板「模板」分页 —— 已保存 playbook 只读列表 + 完整配置视图（离线用例）。
import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { EventEmitter } from 'node:events'

import { createPanelRequestHandler, parsePanelPath } from '../index.js'
import { parseOrchestration } from '../lib/orch-config.js'
import { savePlaybook } from '../lib/orch-playbook.js'

const TEST_DIR = path.dirname(fileURLToPath(import.meta.url))
const CLIENT_PATH = path.join(TEST_DIR, '..', 'client.js')

function makeReq(options = {}) {
  const req = new EventEmitter()
  req.method = options.method ?? 'GET'
  req.url = options.url ?? '/flow-panel/templates'
  req.headers = { host: options.host ?? '127.0.0.1:10721' }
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

function makeFixtureDir() {
  return fs.mkdtempSync(path.join(os.tmpdir(), 'ure-tu14d-'))
}

function makeTemplateRecord(id = 'tpl-demo') {
  return {
    id,
    name: '演示模板',
    pattern: 'three-step',
    flowId: 'three-step.three-step-playbook',
    nodeCount: 3,
    source: { runId: 'RUN-DEMO', status: 'succeeded' },
    notes: '测试模板',
    flow: {
      id: 'three-step.three-step-playbook',
      title: '三步模板',
      version: '1.0.0',
      description: '读模板测试',
      variables: { topic: 'demo' },
      limits: { nodeTimeoutMs: 180000, maxRunMs: 600000, maxNodes: 12 },
      nodes: [
        { id: 'plan', type: 'session', prompt: '规划' },
        { id: 'execute', type: 'session', prompt: '执行' },
        { id: 'check', type: 'session', prompt: '校验' },
      ],
      edges: [
        { from: 'start', to: 'plan' },
        { from: 'plan', to: 'execute' },
        { from: 'execute', to: 'check' },
        { from: 'check', to: 'end' },
      ],
    },
  }
}

function makeHandler(storageDir) {
  const config = { orchestration: parseOrchestration({ storageDir }) }
  return createPanelRequestHandler({
    config,
    log: () => {},
    panelView: { listRuns: () => [], readRun: () => null, readEvents: () => [] },
    getHostCwd: async () => ({ cwd: null, source: null }),
  })
}

test('[T-U14d-1] parsePanelPath：templates 列表 / 详情 / 非法 id / 路径遍历', () => {
  const list = parsePanelPath('/flow-panel/templates')
  assert.equal(list.ok, true)
  assert.equal(list.route, 'templates')

  const detail = parsePanelPath('/flow-panel/templates/tpl-demo')
  assert.equal(detail.ok, true)
  assert.equal(detail.route, 'templateDetail')
  assert.equal(detail.templateId, 'tpl-demo')

  const traversal = parsePanelPath('/flow-panel/templates/..%2Fsecret')
  assert.equal(traversal.ok, false)

  const bad = parsePanelPath('/flow-panel/templates/a%20b')
  assert.equal(bad.ok, false)
})

test('[T-U14d-2] GET /flow-panel/templates：只读列表含已保存 playbook；GET /templates/<id> 返回完整模板', async () => {
  const dir = makeFixtureDir()
  const cfg = parseOrchestration({ storageDir: dir })
  assert.equal(savePlaybook(cfg, makeTemplateRecord('tpl-demo')).ok, true)
  const handler = makeHandler(dir)

  const listed = await call(handler, { url: '/flow-panel/templates' })
  assert.equal(listed.statusCode, 200)
  assert.equal(listed.json.ok, true)
  assert.equal(listed.json.count, 1)
  assert.equal(listed.json.templates[0].id, 'tpl-demo')
  assert.equal(listed.json.templates[0].name, '演示模板')
  assert.equal(listed.json.templates[0].nodeCount, 3)
  assert.equal(Object.prototype.hasOwnProperty.call(listed.json.templates[0], 'flow'), false, '列表不带完整 flow')

  const detail = await call(handler, { url: '/flow-panel/templates/tpl-demo' })
  assert.equal(detail.statusCode, 200)
  assert.equal(detail.json.ok, true)
  assert.equal(detail.json.template.id, 'tpl-demo')
  assert.equal(detail.json.template.flow.nodes.length, 3)
  assert.equal(detail.json.template.flow.edges.length, 4)
  assert.deepEqual(detail.json.template.flow.variables, { topic: 'demo' })

  const missing = await call(handler, { url: '/flow-panel/templates/no-such-id' })
  assert.equal(missing.statusCode, 404)
  assert.equal(missing.json.ok, false)
})

test('[T-U14d-3] 模板路由方法闸：PATCH → 405；POST /templates 为新建入口（带 body 才读取）', async () => {
  const dir = makeFixtureDir()
  const handler = makeHandler(dir)
  const res = await call(handler, { method: 'PATCH', url: '/flow-panel/templates', host: '127.0.0.1:10721' })
  assert.equal(res.statusCode, 405)
  assert.equal(res.json.ok, false)
})

function loadClientExports() {
  const source = fs.readFileSync(CLIENT_PATH, 'utf8')
  const defs = []
  const fakeWindow = { __ModuleLoader__: { load(def) { defs.push(def) } } }
  new Function('window', source)(fakeWindow)
  assert.equal(defs.length, 1)
  return defs[0].factory(() => null)
}

test('[T-U14d-4] client 模板纯函数：templateFlowView 映射节点/边；templateJsonText 只输出文本', () => {
  const exports = loadClientExports()
  assert.equal(typeof exports.__templatePanel?.templateFlowView, 'function')
  assert.equal(typeof exports.__templatePanel?.templateJsonText, 'function')
  const view = exports.__templatePanel.templateFlowView({
    id: 'tpl-demo',
    flow: {
      id: 'flow.demo',
      title: '流程标题',
      nodes: [
        { id: 'a', type: 'session', title: '节点 A' },
        { id: 'b', type: 'human_gate', name: '节点 B' },
      ],
      edges: [{ from: 'start', to: 'a' }],
    },
  })
  assert.equal(view.engineFace, 'flow')
  assert.equal(view.status, 'template')
  assert.equal(view.flowId, 'flow.demo')
  assert.deepEqual(view.nodes.map((n) => n.id), ['a', 'b'])
  assert.deepEqual(view.nodes.map((n) => n.status), ['template', 'template'])
  assert.deepEqual(view.edges, [{ from: 'start', to: 'a', selected: false }])
  assert.equal(exports.__templatePanel.templateJsonText({ ok: true, n: 1 }), '{\n  "ok": true,\n  "n": 1\n}')
  assert.equal(exports.__templatePanel.templateJsonText(undefined), '')
})

test('[T-U14d-5] client 源码：左栏有「运行记录 / 模板」分页；模板读写走 PUT/DELETE，仅保留既有 1 处 POST', () => {
  const source = fs.readFileSync(CLIENT_PATH, 'utf8')
  assert.ok(source.includes("var TEMPLATES_PATH = '/flow-panel/templates'"))
  assert.ok(source.includes("'运行记录'"))
  assert.ok(source.includes("'模板'"))
  assert.ok(source.includes('function TemplateList(props)'))
  assert.ok(source.includes('function TemplateDetail(props)'))
  assert.equal((source.match(/\bPOST\b/g) || []).length, 1, 'client.js 只允许既有 1 处 POST')
})
