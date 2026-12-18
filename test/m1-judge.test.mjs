/**
 * M1/T6 Phase-2 · 插件侧 judge 接线（docs/04 §6.3 / §18-D5、docs/11 T6）。
 *
 * 覆盖（严格限定 Phase-2 范围，不改既有离线用例）：
 *   ① `config.judgeRoute` 形状校验（fail-closed `E_CONFIG_INVALID`）+ 合法配置装载日志；
 *   ② 工具面端到端：`flow_run` 跑 judge 节点 → judgeRoute 合并进子会话 agentOptions、
 *      传给 DSH 的 outputSchema 仅为 nativeSchema（无 minimum/maximum）、judge 输出写判定变量；
 *   ③ `flow_status` 回显 judgeRoute（内核 RunSnapshot 字段经工具层透出）；
 *   ④ judge fallback 端到端（Phase-2 engine.js judge 段）：fallbackVar=true 落变量、不写 output.var、run succeeded。
 *
 * 说明：judge 判定/闭集/置信度语义的完整矩阵在内核 `flow-core/test/m1-judge.test.js`（A45）；
 * 本文件只验证插件「config → 内核 → 工具面」的真接线，不重复内核用例。
 */

import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { mkdtemp, rm } from 'node:fs/promises'

import { apply } from '../index.js'

// ===================== 夹具 =====================

/** 工具面测试上下文（fake host services；与 m1-storage/m1-adopt 测试同形）。 */
function makeCtx({ startActivation } = {}) {
  const tools = new Map()
  const logs = []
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
      startActivation: startActivation ?? (async () => { throw new Error('unexpected startActivation') }),
    },
    agents: { get: () => undefined },
    sessionQuery: { readSession: async () => ({}) },
    get: (key) => ({ jobs: { start() {} }, timer: { interval() {} } }[key]),
    effect: (fn) => fn(),
    logger: { info: (message) => logs.push(String(message)), warn: (message) => logs.push(String(message)) },
  }
  return { ctx, tools, logs }
}

function fakeActivation(childId, result) {
  return { childId, result: Promise.resolve(result), dispose: async () => {} }
}

function execCtx(cwd) {
  return { agent: { session: { id: 'ses-parent-t6' } }, cwd, signal: new AbortController().signal }
}

const JUDGEMENT = { choice: 'pass', rationale: '论点自洽', confidence: 0.9 }

/** docs/04 §6.3 风格 judge flow（plugin 工具面 → 内核 adaptLegacyFlow）。 */
function judgeFlow({ onInvalid = 'fallback', fallbackVar = 'judgeFallback' } = {}) {
  return {
    id: 'plugin-judge-flow',
    dslVersion: '0.1',
    nodes: [
      {
        id: 'j',
        type: 'judge',
        input: {
          prompt: '请判定候选答案是否符合发布标准。',
          rubric: ['论点是否自洽', '是否有明显事实错误'],
          choices: ['pass', 'fail'],
          minConfidence: 0.6,
          onInvalid,
          ...(fallbackVar !== null ? { fallbackVar } : {}),
        },
        output: { var: 'verdict' },
      },
    ],
    edges: [],
  }
}

/** 记录 startActivation spec 的假子会话（按结构化输出返回）。 */
function makeJudgeSubagents(structured) {
  const calls = []
  return {
    calls,
    async startActivation(spec) {
      calls.push(spec)
      return fakeActivation(`session-judge-${calls.length}`, {
        output: JSON.stringify(structured),
        structured,
        stopReason: 'completed',
      })
    },
  }
}

/** 在临时工作区装载插件（engine=flow-core / anchor 降级），返回工具面与清理函数。 */
async function withPlugin({ config = {}, subagents }) {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'm1-t6-judge-'))
  const storageDir = path.join(workspace, '.dsh-flow')
  const { ctx, tools, logs } = makeCtx({ startActivation: subagents.startActivation })
  apply(ctx, { engine: 'flow-core', storageDir, anchorEnabled: false, ...config })
  return {
    tools,
    logs,
    exec: execCtx(workspace),
    cleanup: () => rm(workspace, { recursive: true, force: true }),
  }
}

// ===================== ① config.judgeRoute 形状校验 =====================

test('[T6/config] judgeRoute：非法形状 → 装载期 E_CONFIG_INVALID（fail-closed）；合法配置写入启动日志', () => {
  const badConfigs = [
    'not-an-object',
    ['provider'],
    { provider: 5 },
    { model: '' },
    { model: '   ' },
    { unknownKey: 'x' },
  ]
  for (const judgeRoute of badConfigs) {
    assert.throws(
      () => {
        const { ctx } = makeCtx()
        apply(ctx, { engine: 'flow-core', judgeRoute })
      },
      /E_CONFIG_INVALID/,
      `judgeRoute=${JSON.stringify(judgeRoute)} 应 fail-closed`,
    )
  }

  // 合法配置：装载成功 + 启动日志回显（便于真机排查"同族/异族"）
  const { ctx, logs, tools } = makeCtx()
  apply(ctx, { engine: 'flow-core', judgeRoute: { provider: 'deepseek-official', model: 'judge-other-family' } })
  assert.deepEqual([...tools.keys()].sort(), ['flow_list', 'flow_resume', 'flow_run', 'flow_send', 'flow_status'])
  assert.ok(
    logs.some((line) => line.includes('judgeRoute=') && line.includes('judge-other-family')),
    `启动日志应回显 judgeRoute：${JSON.stringify(logs)}`,
  )
})

// ===================== ② 工具面端到端：flow_run judge =====================

test('[A45 插件] flow_run judge 端到端：judgeRoute 透传 agentOptions、仅 nativeSchema 下传、写判定变量', async () => {
  const subagents = makeJudgeSubagents(JUDGEMENT)
  const judgeRoute = { provider: 'deepseek-official', model: 'judge-other-family' }
  const plugin = await withPlugin({ config: { judgeRoute }, subagents })
  try {
    const result = await plugin.tools.get('flow_run').execute({ flow: judgeFlow(), runId: 'R-t6-judge-ok' }, plugin.exec)
    assert.equal(result.ok, true, JSON.stringify(result.error))
    assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
    assert.deepEqual(result.vars.verdict, JUDGEMENT, 'judge 输出必须写入 output.var（判定变量）')
    assert.deepEqual(result.judgeRoute, judgeRoute, 'run 快照应回显 judgeRoute')

    assert.equal(subagents.calls.length, 1, 'judge 节点恰好一次子会话（合法输出不重试）')
    const spec = subagents.calls[0]
    // ②-1 judgeRoute → 子会话 agentOptions
    assert.deepEqual(spec.agentOptions, judgeRoute, 'judgeRoute 必须作为缺省 agentOptions 下传子会话')
    // ②-2 传给 DSH 的 outputSchema 只能是 nativeSchema（minimum/maximum 已被内核投影剥离）
    assert.ok(spec.outputSchema, 'judge 节点必须把合成 schema 投影后传给子会话')
    const serializedSchema = JSON.stringify(spec.outputSchema)
    assert.ok(!serializedSchema.includes('minimum'), `nativeSchema 不得含 minimum：${serializedSchema}`)
    assert.ok(!serializedSchema.includes('maximum'), `nativeSchema 不得含 maximum：${serializedSchema}`)
    assert.deepEqual(spec.outputSchema.properties.choice.enum, ['pass', 'fail'])
    // ②-3 判定提示词：rubric 逐条 + 闭集 + 严格 JSON 契约
    const promptText = spec.prompt[0].text
    assert.ok(promptText.includes('论点是否自洽'), '提示词应逐条列出 rubric')
    assert.ok(promptText.includes('"pass"') && promptText.includes('"fail"'), '提示词应列出判定闭集')
    assert.ok(promptText.includes('{"choice"'), '提示词应包含严格 JSON 输出契约')

    // ③ flow_status 回显 judgeRoute（内核快照字段经工具层透出）
    const status = await plugin.tools.get('flow_status').execute({ runId: 'R-t6-judge-ok' }, plugin.exec)
    assert.equal(status.status, 'succeeded')
    assert.deepEqual(status.judgeRoute, judgeRoute, 'flow_status 应回显 judgeRoute（§6.3 同族可见要求）')
    assert.deepEqual(status.vars.verdict, JUDGEMENT)
  } finally {
    await plugin.cleanup()
  }
})

// ===================== ③ judge fallback 端到端（Phase-2 engine.js judge 段）=====================

test('[A45.3 插件] flow_run judge fallback 端到端：fallbackVar=true 落变量、不写 output.var、flow_status 可见', async () => {
  // 非法判定（choice 越界）→ onInvalid=fallback → 显式降级（不是 run 失败）
  const subagents = makeJudgeSubagents({ choice: 'nope', rationale: 'x', confidence: 0.9 })
  const plugin = await withPlugin({ subagents })
  try {
    const result = await plugin.tools.get('flow_run').execute(
      { flow: judgeFlow({ onInvalid: 'fallback', fallbackVar: 'judgeFallback' }), runId: 'R-t6-judge-fallback' },
      plugin.exec,
    )
    assert.equal(result.ok, true, JSON.stringify(result.error))
    assert.equal(result.status, 'succeeded', 'fallback 是显式降级：run 仍 succeeded，不是 failed')
    assert.deepEqual(result.vars, { judgeFallback: true }, '只写 fallbackVar=true；不写 output.var（verdict）')
    assert.equal(Object.prototype.hasOwnProperty.call(result.vars, 'verdict'), false)

    const status = await plugin.tools.get('flow_status').execute({ runId: 'R-t6-judge-fallback' }, plugin.exec)
    assert.equal(status.status, 'succeeded')
    assert.equal(status.vars.judgeFallback, true, 'flow_status 应可见 fallbackVar（边条件消费依据）')

    // journal 落定字段：node/settled 标 fallback（审计可见）
    const journalFile = path.join(plugin.exec.cwd, '.dsh-flow', 'runs', 'R-t6-judge-fallback.jsonl')
    assert.equal(fs.existsSync(journalFile), true, `journal 应存在：${journalFile}`)
    const settled = fs
      .readFileSync(journalFile, 'utf8')
      .split('\n')
      .filter((line) => line.trim() !== '')
      .map((line) => JSON.parse(line))
      .find((entry) => entry.event === 'node/settled' && entry.payload?.nodeId === 'j')
    assert.equal(settled.payload.fallback, true)
    assert.equal(settled.payload.fallbackVar, 'judgeFallback')
    assert.equal(settled.payload.fallbackReason, 'E_OUTPUT_INVALID')
    assert.deepEqual(settled.payload.varWrites, { judgeFallback: true })
  } finally {
    await plugin.cleanup()
  }
})
