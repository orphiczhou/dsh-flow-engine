/**
 * A1 线 F-4（2026-12-03，台账 §8.22）· 编译失败一次列全：flow-core 失败快照的 violations 提升 + 渲染列全
 *
 * 现象（A1 线 60 号意见 F-4）：flow-core 路径下 DSL 有多处违规时，flow_run 只回第一条；模型要试错 N 次
 * 才能凑齐合法流程。根因 = flow-core 编译失败「返回 failed 快照」（nodes=[]，error.details.violations 对象数组
 * 一次列全），而 lib/tools.js `renderRunSnapshot` 失败分支只读 `error.violations`
 * （builtin 引擎的字符串数组）→ flow-core 渲染只剩首条 message；结构化结果里 violations 也埋在 details 里。
 * 修复 = `hoistErrorViolations`（details.violations → error.violations，同键同契约）+ 渲染逐条列全。
 * 同批：`errorResultFromThrown` 透传抛出型 FlowError.details（旧实现丢 details，如 E_RUN_NOT_SUSPENDED.gateId）。
 *
 * 覆盖：
 *  ① 真 flow-core：三处独立违规 → 结构化 error.violations 一次列全（path/message/code）+ details 原样保留
 *     + 模型可见文本逐条列出三处 path；flow_status 同源；
 *  ② details 永不覆盖 code/message（伪造 details.code/message 的异常）；
 *  ③ 超长列表截断（>200 条 → 截到 200 并标 violationsTruncated）；
 *  ④ 无 code 的意外异常仍回落 E_INTERNAL，且不带 violations；
 *  ⑤ flow_resume：已收口 run 带 gate 参数 → E_RUN_NOT_SUSPENDED + details.gateId 透传。
 *  ⑥ R2 去重（details.errors 与 violations 同值只留一份）；⑦ builtin 字符串列表同样截断。
 *
 * A1 线 F-9（同批）：anchored 模式锚点未落 → 错误码/不渲染语义不变，message 区分
 *  ⑧a run 刚创建（启动竞态，retryAfterMs） / ⑧b run 已旧（不会自愈） / ⑧c 注入时钟非 epoch（runAgeMs=null）。
 *
 * 纪律：不改既有测试；mutation = 关掉 hoistErrorViolations/details 透传 → ①②③⑤ 变红；关掉 unverifiedHint → ⑧ 变红。
 */

import { test } from 'node:test'
import assert from 'node:assert/strict'
import os from 'node:os'
import path from 'node:path'
import { mkdtemp, rm } from 'node:fs/promises'

import { createFlowTools } from '../lib/tools.js'
import * as flowCore from '../flow-core/index.js'

/** 三处互不相关的违规（condition 缺 test / code 同时给 expr 与 fn / 未知节点类型）。 */
function brokenFlow() {
  return {
    id: 'a1-f4-broken',
    dslVersion: '0.1',
    nodes: [
      { id: 'start', type: 'start' },
      { id: 'c1', type: 'condition' },
      { id: 'k', type: 'code', config: { expr: { literal: 1 }, fn: { name: 'len' } } },
      { id: 'zz', type: 'nope' },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'c1' },
      { from: 'c1', to: 'k' },
      { from: 'k', to: 'end' },
    ],
  }
}

async function makeHarness(engineFactory) {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'm1-a1-f4-'))
  const storageDir = path.join(workspace, '.dsh-flow')
  const executor = {
    async run(nodeSpec) {
      return { output: { node: nodeSpec.id }, sessionId: `fake:${nodeSpec.id}`, stopReason: 'completed' }
    },
  }
  const coreEngine = flowCore.createEngine({ executor })
  const realEngine = { ...coreEngine, kind: 'flow-core', verifyJournal: flowCore.verifyJournal, engineInfo: { kind: 'flow-core' } }
  const engine = engineFactory ? engineFactory(realEngine) : realEngine
  const definitions = createFlowTools({
    engineResolver: { get: async () => engine },
    config: { storageDir, anchorEnabled: false },
    log: () => {},
    ports: {},
  })
  const tools = new Map(definitions.map((definition) => [definition.name, definition]))
  const exec = { agent: { session: { id: 'ses-a1-f4' } }, cwd: workspace, signal: new AbortController().signal }
  return {
    storageDir,
    tools,
    run: (args) => tools.get('flow_run').execute(args, exec),
    status: (args) => tools.get('flow_status').execute(args, exec),
    resume: (args) => tools.get('flow_resume').execute(args, exec),
    cleanup: () => rm(workspace, { recursive: true, force: true }),
  }
}

test('[A1-F4 ①] flow-core 三处违规一次列全：error.violations 提升 + details 保留 + 渲染逐条列出 + flow_status 同源', async () => {
  const harness = await makeHarness()
  try {
    const result = await harness.run({ flow: brokenFlow(), runId: 'R-A1-F4' })
    assert.equal(result.ok, false)
    assert.equal(result.status, 'failed')
    assert.equal(result.error.code, 'E_FLOW_NODE_TYPE', '首条违规仍是首行 code（内核 first.topCode）')
    const violations = result.error.violations
    assert.ok(Array.isArray(violations), 'error.violations 必须是数组（从 details 提升）')
    assert.ok(violations.length >= 3, `应一次列全 ≥3 条，实际 ${violations.length}`)
    const paths = violations.map((violation) => violation.path)
    assert.ok(paths.includes('nodes[1].config.test'), `缺 condition test：${JSON.stringify(paths)}`)
    assert.ok(paths.includes('nodes[2].config'), `code expr/fn 并存：${JSON.stringify(paths)}`)
    assert.ok(paths.includes('nodes[3].type'), `未知节点类型：${JSON.stringify(paths)}`)
    for (const violation of violations) {
      assert.equal(typeof violation.message, 'string')
      assert.equal(typeof violation.code, 'string')
    }
    assert.equal(result.error.details.source, '<flow>', '内核 details 原样保留（inline 流程 sourcePath=<flow>）')
    assert.equal(result.error.details.violations.length, violations.length)
    assert.equal(result.runId, 'R-A1-F4')

    // 模型可见文本：逐条列出（旧实现只有首行 message）
    const rendered = harness.tools.get('flow_run').output.render({}, result)
    const text = rendered.map((item) => item.text ?? '').join('\n')
    const lines = text.split('\n')
    assert.ok(lines[0].startsWith('flow R-A1-F4 failed: E_FLOW_NODE_TYPE: '), lines[0])
    assert.ok(text.includes('nodes[1].config.test: condition 节点必须提供 config.test 表达式 [E_FLOW_CONFIG]'), text)
    assert.ok(text.includes('nodes[2].config: code 节点必须且只能提供 config.expr 或 config.fn 之一 [E_FLOW_CONFIG]'), text)
    assert.ok(text.includes('nodes[3].type: 未知节点类型 "nope"'), text)
    assert.equal(lines.filter((line) => line.startsWith('  - ')).length, violations.length, '渲染行数 = violations 数')

    // 编译失败发生在 run/created 之前 → 不落 journal；flow_status 如实报 E_JOURNAL_MISSING（既有契约，非本次改动面）
    const status = await harness.status({ runId: 'R-A1-F4' })
    assert.equal(status.ok, false)
    assert.equal(status.error.code, 'E_JOURNAL_MISSING')
  } finally {
    await harness.cleanup()
  }
})

test('[A1-F4 ①b] builtin 引擎字符串 violations 渲染不变（既有契约零退化）', async () => {
  const harness = await makeHarness()
  try {
    const rendered = harness.tools.get('flow_run').output.render(
      {},
      { runId: 'R-B', status: 'failed', nodes: [], error: { code: 'E_DSL_INVALID', message: 'x', violations: ['a: bad', 'b: worse'] } },
    )
    assert.equal(rendered.map((item) => item.text ?? '').join('\n'), 'flow R-B failed: E_DSL_INVALID: x\n  - a: bad\n  - b: worse')
  } finally {
    await harness.cleanup()
  }
})

test('[A1-F4 ②] details 永不覆盖 code/message（伪造 details.code/message 的异常被忽略）', async () => {
  const harness = await makeHarness((real) => ({
    ...real,
    async run() {
      const error = new Error('schema says no')
      error.code = 'E_FLOW_SCHEMA'
      error.details = { code: 'E_INTERNAL', message: 'evil override', violations: [{ path: 'nodes[0]', message: 'bad', code: 'E_FLOW_CONFIG' }] }
      throw error
    },
  }))
  try {
    const result = await harness.run({ flow: brokenFlow(), runId: 'R-A1-F4-OVERRIDE' })
    assert.equal(result.error.code, 'E_FLOW_SCHEMA')
    assert.ok(result.error.message.startsWith('flow_run failed: schema says no'), result.error.message)
    assert.equal(result.error.violations.length, 1)
    assert.equal(result.error.violations[0].path, 'nodes[0]')
  } finally {
    await harness.cleanup()
  }
})

test('[A1-F4 ③] 超长列表截断：>200 条 → 截到 200 并标 violationsTruncated', async () => {
  const harness = await makeHarness((real) => ({
    ...real,
    async run() {
      const error = new Error('too many')
      error.code = 'E_DSL_INVALID'
      error.details = { violations: Array.from({ length: 250 }, (_, index) => ({ path: `nodes[${index}]`, message: `v${index}`, code: 'X' })) }
      throw error
    },
  }))
  try {
    const result = await harness.run({ flow: brokenFlow(), runId: 'R-A1-F4-TRUNC' })
    assert.equal(result.error.violations.length, 200)
    assert.equal(result.error.violationsTruncated, 250)
    assert.equal(result.error.code, 'E_DSL_INVALID')
  } finally {
    await harness.cleanup()
  }
})

test('[A1-F4 ④] 无 code 的意外异常仍回落 E_INTERNAL，且不带 violations', async () => {
  const harness = await makeHarness((real) => ({
    ...real,
    async run() {
      throw new Error('boom')
    },
  }))
  try {
    const result = await harness.run({ flow: brokenFlow(), runId: 'R-A1-F4-INTERNAL' })
    assert.equal(result.ok, false)
    assert.equal(result.error.code, 'E_INTERNAL')
    assert.ok(result.error.message.includes('boom'))
    assert.equal(result.error.violations, undefined)
    assert.equal(result.error.runId, 'R-A1-F4-INTERNAL')
  } finally {
    await harness.cleanup()
  }
})

test('[A1-F4 ⑤] flow_resume 同一函数：已收口 run 带 gate 参数 → E_RUN_NOT_SUSPENDED + details.gateId 透传', async () => {
  const harness = await makeHarness()
  try {
    const flow = {
      id: 'a1-f4-linear',
      dslVersion: '0.1',
      nodes: [
        { id: 'start', type: 'start' },
        { id: 's', type: 'session', config: { executor: 'default' }, io: { outputs: { out: '@result' } } },
        { id: 'end', type: 'end' },
      ],
      edges: [
        { from: 'start', to: 's' },
        { from: 's', to: 'end' },
      ],
    }
    const first = await harness.run({ flow, runId: 'R-A1-F4-OK' })
    assert.equal(first.status, 'succeeded', JSON.stringify(first.error))
    const result = await harness.resume({ runId: 'R-A1-F4-OK', gate: { gateId: 'nope', decision: 'approve', approvalRef: 'ref-1' } })
    assert.equal(result.ok, false)
    assert.equal(result.error.code, 'E_RUN_NOT_SUSPENDED')
    assert.ok(result.error.message.startsWith('flow_resume failed:'), result.error.message)
    assert.equal(result.error.runId, 'R-A1-F4-OK')
    assert.equal(result.error.gateId, 'nope', 'details.gateId 必须透出（旧实现被丢）')
  } finally {
    await harness.cleanup()
  }
})

test('[A1-F4 ⑥] R2 去重：flow-core 的 details.errors 与 details.violations 同值时只留一份（且同为截断后的清单）', async () => {
  const harness = await makeHarness()
  try {
    const result = await harness.run({ flow: brokenFlow(), runId: 'R-A1-F4-DEDUPE' })
    assert.equal(result.ok, false)
    assert.equal(result.error.details.errors, undefined, '重复的 errors 拷贝不应进模型面')
    assert.deepEqual(result.error.details.violations, result.error.violations, 'details.violations 与提升后的 violations 同一份')
    assert.equal(result.error.details.source, '<flow>', '其余 details 字段保留')
  } finally {
    await harness.cleanup()
  }
})

test('[A1-F4 ⑦] builtin 字符串 violations 超长同样截断（>200 → 200 + violationsTruncated）', async () => {
  const longList = Array.from({ length: 250 }, (_, index) => `n${index}: bad`)
  const harness = await makeHarness(() => ({
    kind: 'builtin',
    engineInfo: { kind: 'builtin' },
    async run() {
      return { runId: 'R-A1-F4-LONG', flowId: 'f', status: 'failed', nodes: [], error: { code: 'E_DSL_INVALID', message: 'many', violations: longList } }
    },
    async status() {
      return { runId: 'R-A1-F4-LONG', flowId: 'f', status: 'failed', nodes: [], error: { code: 'E_DSL_INVALID', message: 'many', violations: longList } }
    },
    list: () => [],
  }))
  try {
    const result = await harness.run({ flow: brokenFlow(), runId: 'R-A1-F4-LONG' })
    assert.equal(result.error.violations.length, 200)
    assert.equal(result.error.violationsTruncated, 250)
    const text = harness.tools
      .get('flow_run')
      .output.render({}, result)
      .map((item) => item.text ?? '')
      .join('\n')
    const lines = text.split('\n')
    assert.equal(lines.filter((line) => line.startsWith('  - ') && !line.startsWith('  - …')).length, 200)
    assert.ok(text.includes('另有 50 条未显示'), text.slice(-200))
  } finally {
    await harness.cleanup()
  }
})

// —— A1 线 F-9：锚点未落（E_RUN_UNANCHORED）的启动竞态提示 ——

/**
 * anchored 模式 + 锚点"丢失"的 harness：availability=anchored，create/finalize 正常，但 read 回 null。
 * 用 Date.now 替身模拟「run 已创建很久」（工具层用 Date.now 算 run 年龄；内核 journal ts 为真实 epoch）。
 */
async function withMockedDateNow(mockNow, body) {
  const realNow = Date.now
  Date.now = mockNow
  try {
    return await body()
  } finally {
    Date.now = realNow
  }
}

async function makeUnanchoredHarness() {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'm1-a1-f9-'))
  const storageDir = path.join(workspace, '.dsh-flow')
  const executor = {
    async run(nodeSpec) {
      return { output: { node: nodeSpec.id }, sessionId: `fake:${nodeSpec.id}`, stopReason: 'completed' }
    },
  }
  const coreEngine = flowCore.createEngine({ executor })
  const engine = { ...coreEngine, kind: 'flow-core', verifyJournal: flowCore.verifyJournal, engineInfo: { kind: 'flow-core' } }
  const definitions = createFlowTools({
    engineResolver: { get: async () => engine },
    config: { storageDir, anchorEnabled: true },
    log: () => {},
    ports: {
      anchorStore: {
        availability: async () => ({ mode: 'anchored' }),
        create: async () => ({ mode: 'ok', anchorRef: 'ref-f9' }),
        finalize: async () => ({ ok: true, anchor: { anchorRef: 'ref-f9', state: 'finalized' } }),
        read: async () => ({ mode: 'ok', anchor: null }),
      },
    },
  })
  const tools = new Map(definitions.map((definition) => [definition.name, definition]))
  const exec = { agent: { session: { id: 'ses-a1-f9' } }, cwd: workspace, signal: new AbortController().signal }
  return {
    tools,
    status: (args) => tools.get('flow_status').execute(args, exec),
    cleanup: () => rm(workspace, { recursive: true, force: true }),
  }
}

const linearFlow = {
  id: 'a1-f9-linear',
  dslVersion: '0.1',
  nodes: [
    { id: 'start', type: 'start' },
    { id: 's', type: 'session', config: { executor: 'default' }, io: { outputs: { out: '@result' } } },
    { id: 'end', type: 'end' },
  ],
  edges: [
    { from: 'start', to: 's' },
    { from: 's', to: 'end' },
  ],
}

test('[A1-F9 ⑧a] run 刚创建锚点未落 → 仍 E_RUN_UNANCHORED / 不渲染 output，但提示"启动竞态，稍后重试" + retryAfterMs', async () => {
  const harness = await makeUnanchoredHarness()
  try {
    const run = await harness.tools.get('flow_run').execute({ flow: linearFlow, runId: 'R-A1-F9-FRESH' }, { agent: { session: { id: 'x' } }, cwd: os.tmpdir(), signal: new AbortController().signal })
    assert.equal(run.status, 'succeeded', JSON.stringify(run.error))
    const result = await harness.status({ runId: 'R-A1-F9-FRESH' })
    assert.equal(result.ok, false)
    assert.equal(result.status, 'unverified')
    assert.equal(result.error.code, 'E_RUN_UNANCHORED', '错误码不变（fail-closed 不变）')
    assert.equal(result.outputs, null, '仍不渲染 output')
    assert.equal(result.error.retryAfterMs, 1500)
    assert.ok(Number.isFinite(result.error.runAgeMs) && result.error.runAgeMs < 10_000, `runAgeMs=${result.error.runAgeMs}`)
    assert.match(result.error.message, /启动竞态/)
    assert.match(result.error.message, /重试/)
    assert.ok(Array.isArray(result.error.reasons) && result.error.reasons.some((reason) => reason.includes('E_RUN_UNANCHORED')))
    const text = harness.tools.get('flow_status').output.render({}, result).map((item) => item.text ?? '').join('\n')
    assert.ok(text.includes('E_RUN_UNANCHORED') && text.includes('启动竞态'), text)
  } finally {
    await harness.cleanup()
  }
})

test('[A1-F9 ⑧b] run 已存在很久仍无锚点 → 提示"不是启动竞态、不会自愈"，无 retryAfterMs', async () => {
  const harness = await makeUnanchoredHarness()
  try {
    const run = await harness.tools.get('flow_run').execute({ flow: linearFlow, runId: 'R-A1-F9-OLD' }, { agent: { session: { id: 'x' } }, cwd: os.tmpdir(), signal: new AbortController().signal })
    assert.equal(run.status, 'succeeded', JSON.stringify(run.error))
    // 时钟前进 2 分钟后再查（内核 journal 的 run/created.ts 是真实 epoch）
    const base = Date.now()
    const result = await withMockedDateNow(() => base + 120_000, () => harness.status({ runId: 'R-A1-F9-OLD' }))
    assert.equal(result.error.code, 'E_RUN_UNANCHORED')
    assert.ok(result.error.runAgeMs >= 119_000, `runAgeMs=${result.error.runAgeMs}`)
    assert.equal(result.error.retryAfterMs, undefined)
    assert.match(result.error.message, /不是启动竞态/)
    assert.match(result.error.message, /不会自愈/)
    assert.match(result.error.message, /120s 前/)
  } finally {
    await harness.cleanup()
  }
})

test('[A1-F9 ⑧c] run 年龄算不出（时钟非有限 / ts 非真实 epoch）→ runAgeMs=null，走"未知时间/不是启动竞态"分支', async () => {
  const harness = await makeUnanchoredHarness()
  try {
    const run = await harness.tools.get('flow_run').execute({ flow: linearFlow, runId: 'R-A1-F9-VCLK' }, { agent: { session: { id: 'x' } }, cwd: os.tmpdir(), signal: new AbortController().signal })
    assert.equal(run.status, 'succeeded', JSON.stringify(run.error))
    const result = await withMockedDateNow(() => Number.NaN, () => harness.status({ runId: 'R-A1-F9-VCLK' }))
    assert.equal(result.error.code, 'E_RUN_UNANCHORED')
    assert.equal(result.error.runAgeMs, null)
    assert.equal(result.error.retryAfterMs, undefined)
    assert.match(result.error.message, /未知时间/)
    assert.match(result.error.message, /不是启动竞态/)
    assert.ok(!/NaN/.test(result.error.message), `不得出现 NaN：${result.error.message}`)
  } finally {
    await harness.cleanup()
  }
})
