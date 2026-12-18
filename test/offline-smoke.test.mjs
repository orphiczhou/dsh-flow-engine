/**
 * 离线冒烟测试（不依赖 DSH 运行时）：
 *   - fake ctx（tools 注册表 + subagents 假实现）import index.js 并 apply；
 *   - 证明工具面注册、session 节点执行、模板传递、journal 落盘、status/list、resume 语义；
 *   - 证明装载期 fail-closed（spawn provider 缺失 → 0 工具注册）。
 *
 * 注意：测试显式 `engine: 'builtin'`，避免本机 flow-core 存在时 auto 模式加载 flow-core
 * 导致断言口径漂移（flow-core 的真实链路由 evidence/integration/10-flow-core-e2e.* 覆盖）。
 *
 * 运行：<node> --test test/offline-smoke.test.mjs
 */
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

import { apply } from '../index.js'
import { renderTemplate } from '../lib/template.js'
import { validateJsonSchema } from '../lib/schema.js'

const here = path.dirname(fileURLToPath(import.meta.url))
const exampleFlowPath = path.join(here, '..', 'examples', 'minimal-e2e.flow.json')
const exampleFlow = JSON.parse(await readFile(exampleFlowPath, 'utf8'))

function makeCtx({ startActivation, extraServices = {} } = {}) {
  const tools = new Map()
  const ctx = {
    tools: {
      register(definition) {
        tools.set(definition.name, definition)
        return () => tools.delete(definition.name)
      },
    },
    subagents: {
      list: () => ['spawn'],
      getProvider: (name) => (name === 'spawn' ? { name: 'spawn' } : undefined),
      startActivation,
    },
    agents: { get: () => undefined },
    sessionQuery: { readSession: async () => ({}) },
    get: (key) => ({ jobs: { start() {} }, timer: { interval() {} } }[key]),
    effect: (fn) => fn(),
    logger: { info() {}, warn() {} },
    ...extraServices,
  }
  return { ctx, tools }
}

function fakeActivation(childId, result) {
  return { childId, result: Promise.resolve(result), dispose: async () => {} }
}

function execCtx() {
  return { agent: { session: { id: 'ses-parent-test' } }, cwd: process.cwd(), signal: new AbortController().signal }
}

function isNodeA(promptText) {
  // 注意：B 的 prompt 里也会出现"上游节点 A"字样，必须用 A 的首句前缀区分
  return promptText.includes('你是流程节点 A')
}

test('flow_run 端到端：2 个 session 节点 + journal + status/list + 已完成 resume', async () => {
  const storageDir = await mkdtemp(path.join(os.tmpdir(), 'dsh-flow-'))
  const activated = []
  const startActivation = async (spec) => {
    activated.push(spec)
    const text = spec.prompt[0].text // rc.3 扁平 spec（prompt 顶层）
    if (isNodeA(text)) {
      return fakeActivation(`child-A-${activated.length}`, {
        output: '{"answer":"2","confidence":0.99}',
        stopReason: 'completed',
        structured: { answer: '2', confidence: 0.99 },
      })
    }
    return fakeActivation(`child-B-${activated.length}`, {
      output: '{"verdict":"trust","reason":"A 的回答正确"}',
      stopReason: 'completed',
      structured: { verdict: 'trust', reason: 'A 的回答正确' },
    })
  }
  try {
    const { ctx, tools } = makeCtx({ startActivation })
    apply(ctx, { storageDir, engine: 'builtin' })
    assert.equal(tools.size, 5, '应注册 5 个 flow_* 工具')
    assert.deepEqual([...tools.keys()].sort(), ['flow_list', 'flow_resume', 'flow_run', 'flow_send', 'flow_status'])

    const exec = execCtx()
    const inline = await tools.get('flow_run').execute({ flow: exampleFlow, runId: 'R-test-1' }, exec)
    assert.equal(inline.status, 'succeeded')
    assert.equal(inline.ok, true)
    assert.equal(inline.engine, 'builtin')
    assert.equal(inline.nodes.length, 2)
    assert.equal(inline.nodes[0].status, 'succeeded')
    assert.equal(inline.nodes[1].status, 'succeeded')
    assert.match(String(inline.nodes[0].sessionId), /^child-A-/)
    // 工具返回给模型的节点 output 是截断摘要（字符串）；结构化值本身在 journal 与 outputs 里
    assert.deepEqual(JSON.parse(inline.nodes[1].output), { verdict: 'trust', reason: 'A 的回答正确' })
    assert.deepEqual(inline.outputs.nodeB, { verdict: 'trust', reason: 'A 的回答正确' })
    assert.equal(activated.length, 2)
    // 节点 B 的 prompt 注入了节点 A 的结构化输出
    assert.ok(activated[1].prompt[0].text.includes('0.99'))
    assert.equal(activated[0].provider, 'spawn')
    assert.equal(activated[0].delivery, 'caller')

    const journal = await readFile(inline.journalPath, 'utf8')
    const records = journal.trim().split('\n').map((line) => JSON.parse(line))
    const types = records.map((record) => record.type)
    assert.deepEqual(types, [
      'run/created',
      'run/started',
      'node/start',
      'node/spawned',
      'node/settled',
      'node/start',
      'node/spawned',
      'node/settled',
      'run/ended',
    ])
    assert.equal(records.find((record) => record.type === 'run/started').payload.engine, 'builtin')

    const status = await tools.get('flow_status').execute({ runId: 'R-test-1' }, exec)
    assert.equal(status.status, 'succeeded')
    assert.equal(status.ports.jobs, true)
    assert.equal(status.ports.timer, true)

    const listed = await tools.get('flow_list').execute({}, exec)
    assert.equal(listed.count, 1)
    assert.equal(listed.runs[0].runId, 'R-test-1')
    assert.equal(listed.runs[0].nodesSucceeded, 2)

    const resumed = await tools.get('flow_resume').execute({ runId: 'R-test-1' }, exec)
    assert.equal(resumed.alreadyCompleted, true)
    assert.equal(activated.length, 2, '已完成的 run 不应重跑任何节点')

    // flowPath 通道
    const fromFile = await tools.get('flow_run').execute({ flowPath: exampleFlowPath, runId: 'R-test-2' }, exec)
    assert.equal(fromFile.status, 'succeeded')
    assert.equal(activated.length, 4)
  } finally {
    await rm(storageDir, { recursive: true, force: true })
  }
})

test('flow_resume：失败节点重跑、已完成节点不重跑（含模板/变量回放）', async () => {
  const storageDir = await mkdtemp(path.join(os.tmpdir(), 'dsh-flow-'))
  const calls = []
  let failB = true
  const startActivation = async (spec) => {
    const text = spec.prompt[0].text // rc.3 扁平 spec（prompt 顶层）
    calls.push(text)
    if (isNodeA(text)) {
      return fakeActivation(`child-A-${calls.length}`, {
        output: '{"answer":"2","confidence":1}',
        stopReason: 'completed',
        structured: { answer: '2', confidence: 1 },
      })
    }
    if (failB) {
      // 不返回结构化输出 → E_OUTPUT_INVALID（节点 B 无 retry）
      return fakeActivation(`child-B-${calls.length}`, { output: '抱歉，我不太确定。', stopReason: 'completed' })
    }
    return fakeActivation(`child-B2-${calls.length}`, {
      output: '{"verdict":"trust","reason":"ok"}',
      stopReason: 'completed',
      structured: { verdict: 'trust', reason: 'ok' },
    })
  }
  const flow = {
    ...exampleFlow,
    id: 'mvp.resume.test',
    nodes: [
      exampleFlow.nodes[0],
      { ...exampleFlow.nodes[1], retry: undefined },
    ],
  }
  try {
    const { ctx, tools } = makeCtx({ startActivation })
    apply(ctx, { storageDir, engine: 'builtin' })
    const exec = execCtx()

    const first = await tools.get('flow_run').execute({ flow, runId: 'R-resume-1' }, exec)
    assert.equal(first.status, 'failed')
    assert.equal(first.error.code, 'E_OUTPUT_INVALID')
    assert.equal(first.nodes[0].status, 'succeeded')
    assert.equal(first.nodes[1].status, 'failed')
    const aCallsBefore = calls.filter(isNodeA).length
    assert.equal(aCallsBefore, 1)

    failB = false
    const second = await tools.get('flow_resume').execute({ runId: 'R-resume-1' }, exec)
    assert.equal(second.status, 'succeeded')
    assert.equal(second.nodes[0].status, 'succeeded')
    assert.equal(second.nodes[1].status, 'succeeded')
    assert.equal(calls.filter(isNodeA).length, 1, 'resume 不得重跑已成功的节点 A')
    assert.ok(calls[calls.length - 1].includes('0.99') || calls[calls.length - 1].includes('"confidence":1'), 'B 的 prompt 应回放 A 的输出')

    const journal = (await readFile(second.journalPath, 'utf8')).trim().split('\n').map((line) => JSON.parse(line))
    assert.ok(journal.some((record) => record.type === 'run/resumed'))
    assert.ok(journal.filter((record) => record.type === 'run/ended').length === 2, '应有第一次失败的 run/ended 与恢复后的 run/ended')
  } finally {
    await rm(storageDir, { recursive: true, force: true })
  }
})

test('flow_run 的 DSL 校验 fail-closed：不支持节点类型 → E_DSL_INVALID', async () => {
  const storageDir = await mkdtemp(path.join(os.tmpdir(), 'dsh-flow-'))
  try {
    const { ctx, tools } = makeCtx({ startActivation: async () => fakeActivation('x', { output: '', stopReason: 'completed' }) })
    apply(ctx, { storageDir, engine: 'builtin' })
    const exec = execCtx()
    const result = await tools.get('flow_run').execute(
      { flow: { dslVersion: '0.1', id: 'bad.flow', nodes: [{ id: 'x', type: 'condition' }], edges: [] } },
      exec,
    )
    assert.equal(result.ok, false)
    assert.equal(result.error.code, 'E_DSL_INVALID')
    assert.ok(result.error.violations.length > 0)
    assert.ok(result.error.violations.some((violation) => violation.includes('unsupported node type')))

    // native structured-output schema 子集：minLength 等 keyword 必须编译期拒绝（否则建会话时才失败）
    const badSchema = await tools.get('flow_run').execute(
      {
        flow: {
          dslVersion: '0.1',
          id: 'bad.schema',
          nodes: [
            {
              id: 'A',
              type: 'session',
              input: { prompt: 'hi' },
              output: { schema: { type: 'object', properties: { answer: { type: 'string', minLength: 1 } } } },
            },
          ],
          edges: [],
        },
      },
      exec,
    )
    assert.equal(badSchema.error.code, 'E_DSL_INVALID')
    assert.ok(badSchema.error.violations.some((violation) => violation.includes('minLength')))
  } finally {
    await rm(storageDir, { recursive: true, force: true })
  }
})

test('装载期 fail-closed：spawn provider 未注册 → 一个工具都不注册', () => {
  let registerCount = 0
  const ctx = {
    tools: { register() { registerCount += 1 } },
    subagents: { list: () => ['fork'], getProvider: () => undefined, startActivation: async () => ({}) },
    agents: {},
    sessionQuery: {},
    get: () => undefined,
    effect: (fn) => fn(),
    logger: { info() {} },
  }
  apply(ctx, {})
  assert.equal(registerCount, 0)
})

test('A38 预检：engine=flow-core 配置下含 minLength 的 flow → E_DSL_INVALID 且不创建任何会话', async () => {
  const storageDir = await mkdtemp(path.join(os.tmpdir(), 'dsh-flow-'))
  let activations = 0
  try {
    const { ctx, tools } = makeCtx({
      startActivation: async () => {
        activations += 1
        return fakeActivation('should-not-happen', { output: '{}', stopReason: 'completed' })
      },
    })
    // engine=flow-core：A38 守卫必须发生在引擎加载/子会话创建之前（否则会拖到 startActivation 才报错）
    apply(ctx, { storageDir, engine: 'flow-core' })
    const exec = execCtx()

    // ① docs/04 旧形 nodes[].output.schema
    const legacy = await tools.get('flow_run').execute(
      {
        flow: {
          dslVersion: '0.1',
          id: 'bad.a38.legacy',
          nodes: [
            {
              id: 'only',
              type: 'session',
              input: { prompt: 'hi' },
              output: { schema: { type: 'object', properties: { answer: { type: 'string', minLength: 1 } } } },
            },
          ],
          edges: [],
        },
        runId: 'R-a38-legacy',
      },
      exec,
    )
    assert.equal(legacy.ok, false)
    assert.equal(legacy.error.code, 'E_DSL_INVALID')
    assert.equal(legacy.error.rejectedBeforeSessionStart, true)
    assert.ok(legacy.error.violations.some((violation) => violation.includes('nodeId=only') && violation.includes('minLength')))
    assert.equal(activations, 0, 'A38 预检不得创建任何子会话（旧形）')
    await assert.rejects(readFile(path.join(storageDir, 'runs', 'R-a38-legacy.jsonl')), (error) => error.code === 'ENOENT')

    // ② flow-core 原生形 nodes[].config.outputSchema
    const nativeForm = await tools.get('flow_run').execute(
      {
        flow: {
          dslVersion: '0.2',
          id: 'bad.a38.native',
          nodes: [
            {
              id: 'native',
              type: 'session',
              title: 'native node',
              config: { prompt: 'hi', outputSchema: { type: 'object', properties: { score: { type: 'number', minimum: 0 } } } },
            },
          ],
          edges: [],
        },
        runId: 'R-a38-native',
      },
      exec,
    )
    assert.equal(nativeForm.error.code, 'E_DSL_INVALID')
    assert.ok(nativeForm.error.violations.some((violation) => violation.includes('nodeId=native') && violation.includes('minimum')))
    assert.equal(activations, 0, 'A38 预检不得创建任何子会话（flow-core 原生形）')
  } finally {
    await rm(storageDir, { recursive: true, force: true })
  }
})

test('B1 加固：非法/穿越 runId 在工具层被拒绝（flow_run/flow_status/flow_resume），不落盘', async () => {
  const storageDir = await mkdtemp(path.join(os.tmpdir(), 'dsh-flow-'))
  const escapedTargets = [
    path.resolve(storageDir, '..', 'escape-b1.jsonl'),
    path.resolve(storageDir, '..', 'escape-b1.adapter.json'),
    path.resolve(storageDir, '..', '..', 'escape-b1.jsonl'),
  ]
  let activations = 0
  try {
    const { ctx, tools } = makeCtx({
      startActivation: async () => {
        activations += 1
        return fakeActivation('should-not-happen', { output: '{}', stopReason: 'completed' })
      },
    })
    apply(ctx, { storageDir, engine: 'builtin' })
    const exec = execCtx()
    const oneNodeFlow = {
      dslVersion: '0.1',
      id: 'b1.guard.test',
      nodes: [{ id: 'only', type: 'session', input: { prompt: 'hi' } }],
      edges: [],
    }
    // 注：runId === ''（空串）语义 = 未提供 → 自动生成，不视为非法
    const badRunIds = ['../../escape-b1', '..\\..\\escape-b1', 'a/b', 'x'.repeat(65), '.hidden/evil', 'a b']
    for (const badRunId of badRunIds) {
      const run = await tools.get('flow_run').execute({ flow: oneNodeFlow, runId: badRunId }, exec)
      assert.equal(run.ok, false, `flow_run 应拒绝 runId=${JSON.stringify(badRunId)}`)
      assert.equal(run.error.code, 'E_INVALID_ARGUMENT', `flow_run code for ${JSON.stringify(badRunId)}`)
      const status = await tools.get('flow_status').execute({ runId: badRunId }, exec)
      assert.equal(status.error.code, 'E_INVALID_ARGUMENT')
      const resume = await tools.get('flow_resume').execute({ runId: badRunId }, exec)
      assert.equal(resume.error.code, 'E_INVALID_ARGUMENT')
    }
    assert.equal(activations, 0, 'B1 拒绝必须发生在创建任何会话之前')
    for (const target of escapedTargets) {
      await assert.rejects(readFile(target), (error) => error.code === 'ENOENT', `越界文件不应存在: ${target}`)
    }
    // 合法 runId：sidecar 必须落在 storageDir/runs 内（路径围栏正例）
    const okRun = await tools.get('flow_run').execute({ flow: oneNodeFlow, runId: 'R-safe-1' }, exec)
    assert.equal(okRun.status, 'succeeded')
    assert.ok(path.resolve(okRun.journalPath).startsWith(path.resolve(storageDir, 'runs') + path.sep))
    const sidecar = JSON.parse(await readFile(path.join(storageDir, 'runs', 'R-safe-1.adapter.json'), 'utf8'))
    assert.equal(sidecar.runId, 'R-safe-1')
  } finally {
    await rm(storageDir, { recursive: true, force: true })
  }
})

test('B2 加固：flow-core hash 链 journal 被篡改 → flow_status/list/resume 返回 corrupted 且不显示伪造 output', async () => {
  const storageDir = await mkdtemp(path.join(os.tmpdir(), 'dsh-flow-'))
  try {
    const { ctx, tools } = makeCtx({
      startActivation: async (spec) =>
        fakeActivation(`child-${Math.random().toString(36).slice(2, 8)}`, {
          output: '{"answer":"ORIGINAL"}',
          stopReason: 'completed',
          structured: { answer: 'ORIGINAL' },
        }),
    })
    // 用 flow-core 引擎（hash 链 journal）：预检 A38 通过后由真实 flow-core 内核执行
    apply(ctx, { storageDir, engine: 'flow-core' })
    const exec = execCtx()
    const flow = {
      dslVersion: '0.1',
      id: 'b2.tamper.test',
      nodes: [
        {
          id: 'A',
          type: 'session',
          input: { prompt: 'answer' },
          output: { schema: { type: 'object', required: ['answer'], properties: { answer: { type: 'string' } } } },
        },
      ],
      edges: [],
    }
    const run = await tools.get('flow_run').execute({ flow, runId: 'R-tamper-1' }, exec)
    assert.equal(run.status, 'succeeded', `前置 flow-core run 应成功：${JSON.stringify(run.error ?? null)}`)
    assert.equal(run.engine, 'flow-core')
    const journalFile = run.journalPath
    const lines = (await readFile(journalFile, 'utf8')).trim().split('\n').map((line) => JSON.parse(line))
    // 篡改一条 node/settled 的 payload.output（不更新 payloadHash/hash → 应被 hash 链校验发现）
    let tampered = 0
    for (const entry of lines) {
      if (entry.event === 'node/settled' && entry.payload?.nodeId === 'A' && entry.payload?.output?.answer === 'ORIGINAL') {
        entry.payload.output = { answer: 'FORGED-BY-TEST' }
        tampered += 1
      }
    }
    assert.equal(tampered, 1, '应恰好篡改 1 条 node/settled')
    await writeFile(journalFile, `${lines.map((entry) => JSON.stringify(entry)).join('\n')}\n`, 'utf8')

    const status = await tools.get('flow_status').execute({ runId: 'R-tamper-1' }, exec)
    assert.equal(status.ok, false)
    assert.equal(status.error.code, 'E_JOURNAL_CORRUPTED')
    assert.equal(status.status, 'corrupted')
    assert.ok(!JSON.stringify(status).includes('FORGED-BY-TEST'), 'corrupted 返回不得显示伪造 output')

    const listed = await tools.get('flow_list').execute({}, exec)
    const listedRun = listed.runs.find((item) => item.runId === 'R-tamper-1')
    assert.equal(listedRun.status, 'corrupted')
    assert.equal(listedRun.errorCode, 'E_JOURNAL_CORRUPTED')

    const resumed = await tools.get('flow_resume').execute({ runId: 'R-tamper-1' }, exec)
    assert.equal(resumed.error.code, 'E_JOURNAL_CORRUPTED')
    assert.ok(!JSON.stringify(resumed).includes('FORGED-BY-TEST'))
  } finally {
    await rm(storageDir, { recursive: true, force: true })
  }
})

test('模板渲染与 JSON Schema 子集：缺失占位符保留、required 违规可定位', () => {
  assert.equal(
    renderTemplate('a={{vars.a}} b={{nodes.N.output.f}} c={{nodes.N.output}}', {
      vars: { a: 1 },
      nodes: { N: { output: { f: 'ok' } } },
    }),
    'a=1 b=ok c={"f":"ok"}',
  )
  assert.equal(renderTemplate('{{vars.missing}}', { vars: {} }), '{{vars.missing}}')
  const violations = validateJsonSchema({ answer: '2' }, {
    type: 'object',
    required: ['answer', 'confidence'],
    properties: { answer: { type: 'string' }, confidence: { type: 'number' } },
    additionalProperties: false,
  })
  assert.equal(violations.length, 1)
  assert.ok(violations[0].includes('confidence'))
})
