/**
 * M1/T6 · A45：judge 节点（docs/04 §6.3 / §18-D5、ADR-012、docs/11 T6）。
 *
 * 覆盖：
 *  - 编译期（E_DSL_INVALID，一次列全，带 nodeId/path）：choices XOR labels 闭集非空、
 *    minConfidence∈[0,1]、onInvalid 闭集、fallbackVar 合法变量名、legacy output.var 必填（可为 null）、
 *    禁止 judge 自定义 output.schema（由引擎自动合成）；
 *  - 自动合成 schema：fullSchema 含 minimum/maximum；nativeSchema 白名单投影剥离这些 keyword；
 *    确定性（同 DSL 两次编译投影深相等）；传给执行器的 outputSchema 只含白名单；
 *  - judge 执行器（createJudgeExecutor）：合法输出 → 闭集值；choice 越界 / confidence 低于阈值 /
 *    夹带状态字段 / 非对象 → E_OUTPUT_INVALID（details 带原因）；retry-once 内部重试一次；
 *    fail → 具名错误；fallback → 显式 fallback 标记（无 output 字段，不伪造成功）；
 *  - 只建议不写状态（HB-1）：judge 路径不产生任何状态写入事件；变量池只出现约定 output.var；
 *    judge 执行器不触碰 journal/events。
 */

import test from 'node:test'
import assert from 'node:assert/strict'
import path from 'node:path'

import {
  compile,
  createEngine,
  createJudgeExecutor,
  buildJudgePrompt,
  JOURNAL_EVENT,
  JUDGE_ON_INVALID,
  JUDGE_OUTPUT_FIELDS,
  readJournal,
  synthesizeJudgeOutputSchema,
  validateFlowDefinition,
} from '../index.js'
import { cleanup, tempDir } from './helpers.mjs'

// ===================== 夹具 =====================

/** docs/04 §6.3 风格 judge flow（legacy DSL：input/output 形态，由 adaptLegacyFlow 翻译）。 */
function legacyJudgeFlow({ judgeInput = {}, outputVar = 'logicScore', variables } = {}) {
  return {
    id: 'judge-flow',
    dslVersion: '0.1',
    ...(variables !== undefined ? { vars: variables } : {}),
    nodes: [
      {
        id: 'j',
        type: 'judge',
        input: {
          prompt: '请判定候选答案的逻辑质量。',
          rubric: ['论点是否自洽', '是否有明显事实错误'],
          choices: [0, 0.5, 1],
          minConfidence: 0.6,
          ...judgeInput,
        },
        output: { var: outputVar },
      },
    ],
    edges: [],
  }
}

/** 内核 DSL 形态 judge flow（nodes[].config / io）。 */
function kernelJudgeFlow({ judgeConfig = {}, variables = {}, extraNodes = [], extraEdges = [] } = {}) {
  return {
    id: 'judge-kernel-flow',
    dslVersion: '0.1',
    variables,
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      {
        id: 'j',
        type: 'judge',
        title: 'j',
        config: {
          prompt: '请判定。',
          rubric: ['自洽'],
          choices: ['pass', 'fail'],
          onInvalid: 'fallback',
          fallbackVar: 'judgeFallback',
          ...judgeConfig,
        },
        io: { inputs: {}, outputs: {}, setVariables: { verdict: '@result' } },
      },
      ...extraNodes,
      { id: 'end', type: 'end', title: 'end', config: { value: { obj: {} } } },
    ],
    edges: [{ from: 'start', to: 'j' }, ...extraEdges, { from: 'j', to: 'end' }],
  }
}

/** DSH 侧假执行器（bridge 下游）：按脚本返回 structured/output；记录 nodeSpec/input/scope。 */
function makeFakeDsh(script) {
  /** @type {Array<{ nodeSpec: any, input: any, scope: any }>} */
  const calls = []
  return {
    calls,
    async run(nodeSpec, input, scope) {
      const index = calls.length
      calls.push({ nodeSpec, input, scope })
      const sessionId = `fake-session:${nodeSpec.id}:${index + 1}`
      await scope?.onSpawn?.(sessionId)
      const behavior = typeof script === 'function' ? script({ index, nodeSpec, input }) : script[Math.min(index, script.length - 1)]
      if (behavior?.error !== undefined) return { sessionId, stopReason: 'error', error: behavior.error }
      return {
        ...(behavior?.structured !== undefined ? { structured: behavior.structured } : {}),
        ...(behavior?.output !== undefined ? { output: behavior.output } : {}),
        sessionId,
        stopReason: behavior?.stopReason ?? 'completed',
      }
    },
  }
}

/** 通过 createEngine 跑一个 flow（临时 storageDir 落 journal；读回 journal 后清理）。 */
async function runJudgeFlow(flow, dsh, { config = {}, inputs = {}, runId = 'judge-run' } = {}) {
  const dir = tempDir('flow-core-judge-')
  try {
    const engine = createEngine({ executor: dsh, config })
    const snapshot = await engine.run({ flow, inputs, runId, storageDir: dir })
    const read = readJournal({ dir: path.join(dir, 'runs'), runId })
    return { snapshot, entries: read.entries, engine }
  } finally {
    cleanup(dir)
  }
}

const VALID_JUDGEMENT = { choice: 0.5, rationale: '基本自洽，无事实错误', confidence: 0.9 }

/** 内置假 bridge（judge 执行器单元测试用）：返回预设结果并记录调用。 */
function makeFakeBridge(script) {
  /** @type {Array<any>} */
  const calls = []
  return {
    calls,
    async run(args) {
      const index = calls.length
      calls.push(args)
      const behavior = typeof script === 'function' ? script({ index, args }) : script[Math.min(index, script.length - 1)]
      if (behavior?.error !== undefined) return { sessionId: `s-${index + 1}`, stopReason: 'error', error: behavior.error }
      return {
        ...(behavior?.structured !== undefined ? { structured: behavior.structured } : {}),
        ...(behavior?.output !== undefined ? { output: behavior.output } : {}),
        sessionId: `s-${index + 1}`,
        stopReason: behavior?.stopReason ?? 'completed',
      }
    },
  }
}

/** judge 执行器入参（模拟引擎侧形状：node 已编译 + nativeSchema）。 */
function judgeArgs(judgeConfig, { nativeSchema } = {}) {
  const node = {
    id: 'j',
    type: 'judge',
    title: 'j',
    config: {
      executor: 'default',
      prompt: '请判定候选答案。',
      rubric: ['自洽'],
      choices: ['pass', 'fail'],
      minConfidence: 0.6,
      onInvalid: 'fail',
      ...judgeConfig,
    },
    io: { inputs: {}, outputs: {}, setVariables: {} },
    ...(nativeSchema !== undefined ? { nativeSchema } : {}),
  }
  return { node, input: {}, signal: new AbortController().signal, budget: {}, runId: 'r1', attempt: 1, ctx: {} }
}

// ===================== 编译期：judge DSL 校验（A45.4）=====================

test('[A45.4] 编译期：choices/labels 缺失或空 → E_DSL_INVALID（violations 带 nodeId/path）', () => {
  const missing = legacyJudgeFlow({ judgeInput: { choices: undefined, labels: undefined } })
  assert.throws(
    () => validateFlowDefinition(missing, { adaptedFromLegacy: false }),
    (error) => {
      assert.equal(error.code, 'E_DSL_INVALID')
      const hit = error.details.violations.find((item) => item.path.includes('config.choices'))
      assert.ok(hit, `应定位到 config.choices：${JSON.stringify(error.details.violations)}`)
      assert.equal(hit.code, 'E_DSL_INVALID')
      assert.equal(hit.nodeId, 'j')
      return true
    },
  )
  // 空数组同样拒绝
  const empty = legacyJudgeFlow({ judgeInput: { choices: [] } })
  const compiled = compile(empty)
  assert.equal(compiled.ok, false)
  assert.ok(compiled.violations.some((item) => item.code === 'E_DSL_INVALID' && item.path.includes('config.choices')))
})

test('[A45.4] 编译期：choices 与 labels 同给 / 闭集条目非法 / 重复 → E_DSL_INVALID（一次列全）', () => {
  const both = legacyJudgeFlow({ judgeInput: { labels: ['pass', 'fail'] } })
  const compiledBoth = compile(both)
  assert.equal(compiledBoth.ok, false)
  assert.ok(compiledBoth.violations.some((item) => item.code === 'E_DSL_INVALID' && item.path.includes('config.choices')))

  const badItems = legacyJudgeFlow({
    judgeInput: { choices: [{ x: 1 }, null, 1, 1] },
  })
  const compiledBad = compile(badItems)
  assert.equal(compiledBad.ok, false)
  const paths = compiledBad.violations.map((item) => item.path)
  assert.ok(paths.some((item) => item.includes('config.choices[0]')), `非标量条目应定位：${JSON.stringify(paths)}`)
  assert.ok(paths.some((item) => item.includes('config.choices[1]')), `null 条目应定位：${JSON.stringify(paths)}`)
  assert.ok(paths.some((item) => item.includes('config.choices[3]')), `重复条目应定位：${JSON.stringify(paths)}`)

  const badLabels = legacyJudgeFlow({ judgeInput: { choices: undefined, labels: ['pass', ''] } })
  const compiledLabels = compile(badLabels)
  assert.equal(compiledLabels.ok, false)
  assert.ok(compiledLabels.violations.some((item) => item.path.includes('config.labels[1]')))
})

test('[A45.4] 编译期：minConfidence 越界 / onInvalid 非法 / fallbackVar 非法名 / rubric 非法 → E_DSL_INVALID', () => {
  for (const minConfidence of [-0.1, 1.1, '0.6', Number.NaN]) {
    const compiled = compile(legacyJudgeFlow({ judgeInput: { minConfidence } }))
    assert.equal(compiled.ok, false, `minConfidence=${String(minConfidence)} 应编译拒绝`)
    assert.ok(compiled.violations.some((item) => item.code === 'E_DSL_INVALID' && item.path.includes('config.minConfidence')))
  }
  for (const onInvalid of ['ignore', 'retry', 1]) {
    const compiled = compile(legacyJudgeFlow({ judgeInput: { onInvalid } }))
    assert.equal(compiled.ok, false, `onInvalid=${String(onInvalid)} 应编译拒绝`)
    assert.ok(compiled.violations.some((item) => item.code === 'E_DSL_INVALID' && item.path.includes('config.onInvalid')))
  }
  for (const fallbackVar of ['', '1abc', 'bad-name', 42]) {
    const compiled = compile(legacyJudgeFlow({ judgeInput: { fallbackVar } }))
    assert.equal(compiled.ok, false, `fallbackVar=${String(fallbackVar)} 应编译拒绝`)
    assert.ok(compiled.violations.some((item) => item.code === 'E_DSL_INVALID' && item.path.includes('config.fallbackVar')))
  }
  const compiledRubric = compile(legacyJudgeFlow({ judgeInput: { rubric: ['ok', 3] } }))
  assert.equal(compiledRubric.ok, false)
  assert.ok(compiledRubric.violations.some((item) => item.path.includes('config.rubric[1]')))
})

test('[A45.4] 编译期：legacy output.var 必填（可为 null）；内核 DSL 允许 io.setVariables 形态', () => {
  // 缺失 output.var → 拒绝
  const missingVar = legacyJudgeFlow()
  delete missingVar.nodes[0].output
  const compiledMissing = compile(missingVar)
  assert.equal(compiledMissing.ok, false)
  assert.ok(compiledMissing.violations.some((item) => item.code === 'E_DSL_INVALID' && item.path.includes('output.var')))

  // output.var = null（显式丢弃）→ 合法，且不产生变量写入
  const discard = compile(legacyJudgeFlow({ outputVar: null }))
  assert.equal(discard.ok, true, `output.var=null 应合法：${JSON.stringify(discard.violations)}`)
  const discardNode = discard.flow.nodes.find((node) => node.id === 'j')
  assert.deepEqual(discardNode.io.setVariables, {})

  // 非法变量名 → 拒绝
  const badVar = compile(legacyJudgeFlow({ outputVar: 'bad name' }))
  assert.equal(badVar.ok, false)
  assert.ok(badVar.violations.some((item) => item.path.includes('output.var')))

  // 内核 DSL：io.setVariables 即输出变量载体（无需 output.var）
  const kernel = compile(kernelJudgeFlow())
  assert.equal(kernel.ok, true, `内核 DSL judge 应可编译：${JSON.stringify(kernel.violations)}`)
})

test('[A45.4] 编译期：judge 自定义 output.schema 被拒（输出 schema 由引擎自动合成，防绕过闭集）', () => {
  const flow = kernelJudgeFlow({ judgeConfig: { outputSchema: { type: 'object', properties: { x: { type: 'string' } } } } })
  const compiled = compile(flow)
  assert.equal(compiled.ok, false)
  assert.ok(
    compiled.violations.some((item) => item.code === 'E_DSL_INVALID' && item.path.includes('config.outputSchema')),
    JSON.stringify(compiled.violations),
  )
})

test('[A45.4] 编译期：多个 judge 违规一次列全（不挤牙膏）', () => {
  const flow = legacyJudgeFlow({
    judgeInput: {
      choices: [],
      labels: ['pass'],
      minConfidence: 2,
      onInvalid: 'ignore',
      fallbackVar: 'bad-name',
      rubric: [1],
    },
  })
  const compiled = compile(flow)
  assert.equal(compiled.ok, false)
  const judgePaths = compiled.violations.filter((item) => item.code === 'E_DSL_INVALID').map((item) => item.path)
  for (const expected of ['config.choices', 'config.minConfidence', 'config.onInvalid', 'config.fallbackVar', 'config.rubric[0]']) {
    assert.ok(judgePaths.some((item) => item.includes(expected)), `一次列全应包含 ${expected}：${JSON.stringify(judgePaths)}`)
  }
  // 所有 judge violation 都带 nodeId
  assert.ok(compiled.violations.filter((item) => item.code === 'E_DSL_INVALID').every((item) => item.nodeId === 'j'))
})

test('[A45.4] fallbackVar 被登记为可引用变量（边条件可读 vars.<fallbackVar>）', () => {
  const flow = kernelJudgeFlow({
    extraNodes: [
      { id: 'fallback_end', type: 'end', title: 'fallback_end', config: { value: { obj: {} } } },
    ],
    extraEdges: [{ from: 'j', to: 'fallback_end', when: '@vars.judgeFallback' }],
  })
  const compiled = compile(flow)
  assert.equal(compiled.ok, true, `fallbackVar 应可被边条件引用：${JSON.stringify(compiled.violations)}`)
})

// ===================== 自动合成 schema + native 投影（A45.5）=====================

test('[A45.5] 自动合成 schema：fullSchema 含 minimum/maximum，nativeSchema 投影剥离这些 keyword', () => {
  const flow = legacyJudgeFlow()
  const compiled = compile(flow)
  assert.equal(compiled.ok, true, JSON.stringify(compiled.violations))
  const node = compiled.flow.nodes.find((item) => item.id === 'j')

  const expectedFull = {
    type: 'object',
    required: ['choice', 'rationale', 'confidence'],
    properties: {
      // M1/T6-fix（2026-11-11 真机 R-m1-05 P0）：choice 必须带 type（DSH 子集：enum 需 type/oneOf）
      choice: { type: 'number', enum: [0, 0.5, 1] },
      rationale: { type: 'string' },
      confidence: { type: 'number', minimum: 0, maximum: 1 },
    },
  }
  assert.deepEqual(node.config.outputSchema, expectedFull, 'fullSchema 必须含 minimum/maximum（引擎侧 G4）')
  assert.deepEqual(
    node.nativeSchema,
    {
      type: 'object',
      required: ['choice', 'rationale', 'confidence'],
      properties: {
        choice: { type: 'number', enum: [0, 0.5, 1] },
        rationale: { type: 'string' },
        confidence: { type: 'number' },
      },
    },
    'nativeSchema 必须剥离 minimum/maximum（DSH 白名单投影，§18-D2）',
  )
})

test('[A45.5] 自动合成 schema：labels 闭集 → enum 字符串；合成函数确定性', () => {
  const config = { labels: ['pass', 'fail', 'needs_fix'], minConfidence: 0.7 }
  const first = synthesizeJudgeOutputSchema(config)
  const second = synthesizeJudgeOutputSchema(config)
  assert.deepEqual(first, second)
  assert.deepEqual(first.properties.choice, {
    type: 'string',
    enum: ['pass', 'fail', 'needs_fix'],
  })
  assert.equal(first.properties.confidence.minimum, 0)
  assert.equal(first.properties.confidence.maximum, 1)
  assert.deepEqual(first.required, [...JUDGE_OUTPUT_FIELDS])
})

test('[A45.5] 同 DSL 两次编译投影深相等（确定性）；传给执行器的 outputSchema 只含白名单', async () => {
  const dsl = kernelJudgeFlow()
  const first = compile(dsl)
  const second = compile(dsl)
  assert.equal(first.ok, true)
  assert.equal(second.ok, true)
  const nodeA = first.flow.nodes.find((item) => item.id === 'j')
  const nodeB = second.flow.nodes.find((item) => item.id === 'j')
  assert.deepEqual(nodeA.config.outputSchema, nodeB.config.outputSchema)
  assert.deepEqual(nodeA.nativeSchema, nodeB.nativeSchema)

  // 引擎执行时执行器实际收到的 outputSchema = nativeSchema（无 minimum/maximum）
  const dsh = makeFakeDsh([{ structured: { choice: 'pass', rationale: 'ok', confidence: 0.9 } }])
  const { snapshot } = await runJudgeFlow(kernelJudgeFlow(), dsh)
  assert.equal(snapshot.status, 'succeeded', JSON.stringify(snapshot.error))
  const passed = dsh.calls[0].input.outputSchema
  assert.deepEqual(passed, nodeA.nativeSchema)
  const serialized = JSON.stringify(passed)
  assert.ok(!serialized.includes('minimum'), `传给 DSH 的 schema 不得含 minimum：${serialized}`)
  assert.ok(!serialized.includes('maximum'), `传给 DSH 的 schema 不得含 maximum：${serialized}`)
})

// ===================== judge 执行器：合法 / 非法输出（A45.1/A45.2/A45.3）=====================

test('[A45.1] judge 合法输出：闭集值 + 提示词含 rubric/choices/严格 JSON 契约', async () => {
  const bridge = makeFakeBridge([{ structured: VALID_JUDGEMENT }])
  const executor = createJudgeExecutor({ executor: bridge })
  const args = judgeArgs({ choices: [0, 0.5, 1] })
  const result = await executor.run(args)

  assert.equal(result.stopReason, 'completed')
  assert.deepEqual(result.output, { choice: 0.5, rationale: VALID_JUDGEMENT.rationale, confidence: 0.9 })
  assert.equal(result.meta.judge, true)
  assert.equal(result.meta.calls, 1)
  assert.equal(result.fallback, undefined)

  const prompt = bridge.calls[0].node.config.prompt
  assert.ok(prompt.includes('判定标准（rubric）'), '提示词应包含 rubric 段落')
  assert.ok(prompt.includes('自洽'), '提示词应逐条列出 rubric')
  assert.ok(prompt.includes('- 0.5') && prompt.includes('- 1'), '提示词应列出判定闭集')
  assert.ok(prompt.includes('{"choice"') && prompt.includes('"rationale"') && prompt.includes('"confidence"'), '提示词应包含严格 JSON 契约')
  assert.ok(prompt.includes('不决定流程走向'), '提示词应声明 judge 只判定、不决定走向')
})

test('[A45.2] choice 不在闭集 → E_OUTPUT_INVALID（fail，details 带原因，不伪造成功）', async () => {
  const executor = createJudgeExecutor({ executor: makeFakeBridge([{ structured: { choice: 'nope', rationale: 'x', confidence: 0.9 } }]) })
  await assert.rejects(
    () => executor.run(judgeArgs({ onInvalid: 'fail' })),
    (error) => {
      assert.equal(error.code, 'E_OUTPUT_INVALID')
      assert.equal(error.details.judge, true)
      assert.equal(error.details.policy, 'fail')
      assert.equal(error.details.reason, 'CHOICE_INVALID')
      assert.ok(error.details.violations.some((item) => item.code === 'CHOICE_INVALID' && item.path === '$.choice'))
      return true
    },
  )
})

test('[A45.2] confidence 低于 minConfidence → E_OUTPUT_INVALID（CONFIDENCE_LOW）', async () => {
  const executor = createJudgeExecutor({ executor: makeFakeBridge([{ structured: { choice: 'pass', rationale: 'x', confidence: 0.3 } }]) })
  await assert.rejects(
    () => executor.run(judgeArgs({ onInvalid: 'fail', minConfidence: 0.6 })),
    (error) => {
      assert.equal(error.code, 'E_OUTPUT_INVALID')
      assert.equal(error.details.reason, 'CONFIDENCE_LOW')
      assert.ok(error.details.violations.some((item) => item.path === '$.confidence'))
      return true
    },
  )
})

test('[A45.2] confidence 超 [0,1] / 夹带状态字段 / 非对象 → E_OUTPUT_INVALID（fail-closed）', async () => {
  const cases = [
    [{ choice: 'pass', rationale: 'x', confidence: 1.5 }, 'CONFIDENCE_RANGE'],
    [{ choice: 'pass', rationale: 'x', confidence: 0.9, status: 'succeeded' }, 'UNEXPECTED_FIELD'],
    [['pass'], 'NOT_OBJECT'],
    [{ choice: 'pass', rationale: 'x' }, 'REQUIRED_MISSING'],
  ]
  for (const [structured, reason] of cases) {
    const executor = createJudgeExecutor({ executor: makeFakeBridge([{ structured }]) })
    await assert.rejects(
      () => executor.run(judgeArgs({ onInvalid: 'fail' })),
      (error) => {
        assert.equal(error.code, 'E_OUTPUT_INVALID')
        assert.equal(error.details.reason, reason, `期望 reason=${reason}，实际 ${error.details.reason}：${JSON.stringify(error.details.violations)}`)
        return true
      },
    )
  }
})

test('[A45.2] retry-once：第一次非法、第二次合法 → 通过（内部重试一次，修复提示带上次违反项）', async () => {
  const bridge = makeFakeBridge([
    { structured: { choice: 'nope', rationale: 'x', confidence: 0.9 } },
    { structured: { choice: 'pass', rationale: '修正后', confidence: 0.8 } },
  ])
  const executor = createJudgeExecutor({ executor: bridge })
  const result = await executor.run(judgeArgs({ onInvalid: 'retry-once' }))
  assert.equal(result.output.choice, 'pass')
  assert.equal(result.meta.calls, 2)
  assert.equal(bridge.calls.length, 2)
  assert.ok(bridge.calls[1].node.config.prompt.includes('[契约]'), '第二次提示词应带修复契约段落')
  assert.ok(bridge.calls[1].node.config.prompt.includes('choice'), '第二次提示词应带上次违反项摘要')
})

test('[A45.2] retry-once：两次都非法 → E_OUTPUT_INVALID（calls=2，不伪造成功）', async () => {
  const bridge = makeFakeBridge([{ structured: { choice: 'nope', rationale: 'x', confidence: 0.9 } }])
  const executor = createJudgeExecutor({ executor: bridge })
  await assert.rejects(
    () => executor.run(judgeArgs({ onInvalid: 'retry-once' })),
    (error) => {
      assert.equal(error.code, 'E_OUTPUT_INVALID')
      assert.equal(error.details.calls, 2)
      assert.equal(bridge.calls.length, 2)
      return true
    },
  )
})

test('[A45.3] onInvalid=fallback：返回显式 fallback 标记（无 output 字段，不写变量、不伪造成功）', async () => {
  const bridge = makeFakeBridge([{ structured: { choice: 'nope', rationale: 'x', confidence: 0.9 } }])
  const executor = createJudgeExecutor({ executor: bridge })
  const result = await executor.run(judgeArgs({ onInvalid: 'fallback', fallbackVar: 'judgeFallback' }))

  assert.equal(result.fallback, true, 'fallback 必须是显式标记（供引擎写 fallbackVar）')
  assert.equal(result.fallbackVar, 'judgeFallback')
  assert.equal(result.fallbackReason, 'E_OUTPUT_INVALID')
  assert.equal(result.output, undefined, 'fallback 不得返回 output（不得伪造判定结果）')
  assert.equal(result.stopReason, 'completed')
  assert.equal(result.meta.fallback, true)
  assert.equal(result.meta.invalid.reason, 'CHOICE_INVALID')
  assert.equal(bridge.calls.length, 1, 'fallback 策略不额外重试（重试仅由 retry-once 声明）')
})

test('[A45.3] onInvalid=fallback：未声明 fallbackVar → fallbackVar=null（引擎不写变量）', async () => {
  const executor = createJudgeExecutor({ executor: makeFakeBridge([{ structured: { choice: 'nope', rationale: 'x', confidence: 0.1 } }]) })
  const result = await executor.run(judgeArgs({ onInvalid: 'fallback', fallbackVar: undefined, minConfidence: 0.6 }))
  assert.equal(result.fallback, true)
  assert.equal(result.fallbackVar, null)
})

test('[A45.3] 上游失败 / 非 completed 原样交还引擎（不掩盖、不伪造成功）', async () => {
  const upstreamError = { code: 'E_SESSION_FAILED', message: 'session boom' }
  const passthrough = createJudgeExecutor({ executor: makeFakeBridge([{ error: upstreamError }]) })
  const errored = await passthrough.run(judgeArgs({ onInvalid: 'fail' }))
  assert.deepEqual(errored.error, upstreamError)

  const cancelled = createJudgeExecutor({ executor: makeFakeBridge([{ stopReason: 'cancelled' }]) })
  const cancelledResult = await cancelled.run(judgeArgs({ onInvalid: 'fail' }))
  assert.equal(cancelledResult.stopReason, 'cancelled')
  assert.equal(cancelledResult.output, undefined)
})

// ===================== 只建议不写状态（A45.1 负向 / HB-1）=====================

test('[A45.1] judge 执行器不触碰 journal/events（无状态写路径，结构断言）', async () => {
  const trap = new Proxy(
    {},
    {
      get() {
        throw new Error('judge 执行器不得访问 journal/events（HB-1 状态写入面）')
      },
    },
  )
  const bridge = makeFakeBridge([{ structured: VALID_JUDGEMENT }])
  const executor = createJudgeExecutor({ executor: bridge })
  const args = judgeArgs({ choices: [0, 0.5, 1] })
  args.ctx = { journal: trap, events: trap, variables: {}, nodeViews: {}, log: () => {} }
  const result = await executor.run(args)
  assert.equal(result.output.choice, 0.5)
  assert.equal(bridge.calls.length, 1)
})

test('[A45.1] judge 走引擎：只写 output.var、无状态写入类事件、run 正常收口', async () => {
  const dsh = makeFakeDsh([{ structured: VALID_JUDGEMENT }])
  const flow = legacyJudgeFlow({ judgeInput: { fallbackVar: 'judgeFallback' }, variables: { topic: 'x' } })
  const { snapshot, entries } = await runJudgeFlow(flow, dsh)

  assert.equal(snapshot.status, 'succeeded', JSON.stringify(snapshot.error))
  const judgeNode = snapshot.nodes.find((node) => node.id === 'j')
  assert.equal(judgeNode.type, 'judge')
  assert.equal(judgeNode.status, 'succeeded')
  assert.deepEqual(judgeNode.output, VALID_JUDGEMENT)
  // 变量池：只出现约定 output.var（fallbackVar 在成功路径不写；inputs/vars 为 flow.vars 声明）
  assert.deepEqual(snapshot.vars, { topic: 'x', logicScore: VALID_JUDGEMENT })
  assert.equal(Object.prototype.hasOwnProperty.call(snapshot.vars, 'judgeFallback'), false)

  // 结构断言：judge 节点事件只允许引擎生命周期事件，不含任何 judge 自写状态事件
  const judgeEvents = entries.filter((entry) => entry.payload?.nodeId === 'j').map((entry) => entry.event)
  const allowed = new Set([JOURNAL_EVENT.NODE_START, JOURNAL_EVENT.NODE_SPAWNED, JOURNAL_EVENT.NODE_SETTLED, JOURNAL_EVENT.EDGE_SELECTED])
  assert.deepEqual(judgeEvents.filter((event) => !allowed.has(event)), [], `judge 产生意外事件：${JSON.stringify(judgeEvents)}`)
  assert.ok(judgeEvents.includes(JOURNAL_EVENT.NODE_SETTLED))

  const settled = entries.find((entry) => entry.payload?.nodeId === 'j' && entry.event === JOURNAL_EVENT.NODE_SETTLED)
  assert.equal(settled.payload.status, 'succeeded')
  assert.deepEqual(settled.payload.output, VALID_JUDGEMENT)
  assert.equal(settled.payload.varWrites.logicScore.choice, 0.5)
  // 非 fallback 路径不得带 fallback 落定字段（Phase-2 engine.js judge 段）
  assert.equal(settled.payload.fallback, undefined)
})

test('[A45.3] judge 走引擎（fail）：节点 FAILED + run 失败，errorCode=E_OUTPUT_INVALID（不伪造成功）', async () => {
  const dsh = makeFakeDsh([{ structured: { choice: 7, rationale: 'x', confidence: 0.9 } }])
  const { snapshot, entries } = await runJudgeFlow(legacyJudgeFlow({ judgeInput: { onInvalid: 'fail' } }), dsh)

  assert.equal(snapshot.status, 'failed')
  assert.equal(snapshot.errorCode, 'E_OUTPUT_INVALID')
  const judgeNode = snapshot.nodes.find((node) => node.id === 'j')
  assert.equal(judgeNode.status, 'failed')
  assert.equal(judgeNode.error.code, 'E_OUTPUT_INVALID')
  assert.equal(judgeNode.error.details.reason, 'CHOICE_INVALID')

  const settled = entries.find((entry) => entry.payload?.nodeId === 'j' && entry.event === JOURNAL_EVENT.NODE_SETTLED)
  assert.equal(settled.payload.status, 'failed')
  assert.equal(settled.payload.error.code, 'E_OUTPUT_INVALID')
  assert.ok(settled.payload.error.details.violations.some((item) => item.code === 'CHOICE_INVALID'))

  // 无变量写入（未写出非法判定结果）
  assert.equal(snapshot.vars.logicScore, undefined)
  assert.equal(dsh.calls.length, 1, 'fail 策略不执行内部重试')
})

test('[A45.3 引擎] fallback 落定：写 fallbackVar=true、不写 output.var、node succeeded/output=null、边条件可选路', async () => {
  const dsh = makeFakeDsh([{ structured: { choice: 'nope', rationale: 'x', confidence: 0.9 } }])
  const flow = {
    id: 'judge-fallback-routing',
    dslVersion: '0.1',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      {
        id: 'j',
        type: 'judge',
        title: 'j',
        config: { prompt: '判定。', rubric: ['自洽'], choices: ['pass', 'fail'], onInvalid: 'fallback', fallbackVar: 'judgeFallback' },
        io: { inputs: {}, outputs: {}, setVariables: { verdict: '@result' } },
      },
      { id: 'normal_end', type: 'end', title: 'normal_end', config: { value: { obj: {} } } },
      { id: 'fallback_end', type: 'end', title: 'fallback_end', config: { value: { obj: {} } } },
    ],
    edges: [
      { from: 'start', to: 'j' },
      { from: 'j', to: 'normal_end', when: { not: '@vars.judgeFallback' } },
      { from: 'j', to: 'fallback_end', when: '@vars.judgeFallback' },
    ],
  }
  const { snapshot, entries } = await runJudgeFlow(flow, dsh)

  assert.equal(snapshot.status, 'succeeded', JSON.stringify(snapshot.error))
  // 变量池：只写 fallbackVar=true；不写 io.setVariables 的 output.var（verdict）
  assert.deepEqual(snapshot.vars, { judgeFallback: true })
  assert.equal(Object.prototype.hasOwnProperty.call(snapshot.vars, 'verdict'), false)
  const judgeNode = snapshot.nodes.find((node) => node.id === 'j')
  assert.equal(judgeNode.status, 'succeeded')
  assert.equal(judgeNode.output, undefined, 'fallback 无判定 output（快照 projection null→undefined）')

  const settled = entries.find((entry) => entry.payload?.nodeId === 'j' && entry.event === JOURNAL_EVENT.NODE_SETTLED)
  assert.equal(settled.payload.status, 'succeeded')
  assert.equal(settled.payload.output, null)
  assert.equal(settled.payload.fallback, true)
  assert.equal(settled.payload.fallbackVar, 'judgeFallback')
  assert.equal(settled.payload.fallbackReason, 'E_OUTPUT_INVALID')
  assert.deepEqual(settled.payload.varWrites, { judgeFallback: true })

  // 边条件消费 fallbackVar：路由到 fallback 分支（normal 分支未选）
  const edgeSelected = entries
    .filter((entry) => entry.event === JOURNAL_EVENT.EDGE_SELECTED)
    .map((entry) => entry.payload)
  assert.equal(edgeSelected.find((edge) => edge.from === 'j' && edge.to === 'fallback_end')?.selected, true)
  assert.equal(edgeSelected.find((edge) => edge.from === 'j' && edge.to === 'normal_end')?.selected, false)
})

test('[A45.3 引擎] fallback 未声明 fallbackVar：不写任何变量、node succeeded/output=null（显式降级而非失败）', async () => {
  const dsh = makeFakeDsh([{ structured: { choice: 7, rationale: 'x', confidence: 0.9 } }])
  const { snapshot, entries } = await runJudgeFlow(legacyJudgeFlow({ judgeInput: { onInvalid: 'fallback' } }), dsh)

  assert.equal(snapshot.status, 'succeeded', JSON.stringify(snapshot.error))
  assert.deepEqual(snapshot.vars, {}, '未声明 fallbackVar → 不写任何变量（output.var 也不写）')
  const settled = entries.find((entry) => entry.payload?.nodeId === 'j' && entry.event === JOURNAL_EVENT.NODE_SETTLED)
  assert.equal(settled.payload.fallback, true)
  assert.equal(settled.payload.fallbackVar, null)
  assert.deepEqual(settled.payload.varWrites, {})
  assert.equal(settled.payload.output, null)
})

test('[A45.2] judge 走引擎（retry-once）：第一次非法第二次合法 → succeeded', async () => {
  const dsh = makeFakeDsh([
    { structured: { choice: 'nope', rationale: 'x', confidence: 0.9 } },
    { structured: VALID_JUDGEMENT },
  ])
  const { snapshot, entries } = await runJudgeFlow(legacyJudgeFlow({ judgeInput: { onInvalid: 'retry-once' } }), dsh)

  assert.equal(snapshot.status, 'succeeded', JSON.stringify(snapshot.error))
  assert.equal(dsh.calls.length, 2)
  assert.deepEqual(snapshot.vars.logicScore, VALID_JUDGEMENT)
  // 同一引擎 attempt 内两次 spawn（内部重试的第二次会话）；不产生 node/retry（不是引擎级重试）
  const judgeEvents = entries.filter((entry) => entry.payload?.nodeId === 'j').map((entry) => entry.event)
  assert.equal(judgeEvents.filter((event) => event === JOURNAL_EVENT.NODE_SPAWNED).length, 2)
  assert.equal(judgeEvents.filter((event) => event === JOURNAL_EVENT.NODE_RETRY).length, 0)
})

// ===================== judgeRoute（config 级缺省模型路由，§6.3 / §18-D5）=====================

test('[A45] judgeRoute：内核 createEngine 读取 config.judgeRoute → 合并进 agentOptions 并回显', async () => {
  const dsh = makeFakeDsh([{ structured: VALID_JUDGEMENT }])
  const judgeRoute = { provider: 'deepseek-official', model: 'judge-other-family' }
  const { snapshot, engine } = await runJudgeFlow(legacyJudgeFlow(), dsh, { config: { judgeRoute } })

  assert.equal(snapshot.status, 'succeeded', JSON.stringify(snapshot.error))
  assert.deepEqual(dsh.calls[0].input.agentOptions, judgeRoute, 'judge 节点缺省 agentOptions 应取 judgeRoute')
  assert.deepEqual(engine.judgeRoute, judgeRoute)
  assert.deepEqual(snapshot.judgeRoute, judgeRoute, 'RunSnapshot 应回显 judgeRoute（Phase-2 flow_status 消费）')
})

test('[A45] judgeRoute：节点级 agentOptions 覆盖 judgeRoute；非法 judgeRoute 形状 fail-closed', async () => {
  const dsh = makeFakeDsh([{ structured: VALID_JUDGEMENT }])
  const flow = legacyJudgeFlow({ judgeInput: { agentOptions: { model: 'node-level-model' } } })
  const { snapshot } = await runJudgeFlow(flow, dsh, {
    config: { judgeRoute: { provider: 'deepseek-official', model: 'judge-default' } },
  })
  assert.equal(snapshot.status, 'succeeded', JSON.stringify(snapshot.error))
  assert.deepEqual(dsh.calls[0].input.agentOptions, { provider: 'deepseek-official', model: 'node-level-model' })

  assert.throws(
    () => createEngine({ executor: makeFakeDsh([{ structured: VALID_JUDGEMENT }]), config: { judgeRoute: 'not-an-object' } }),
    (error) => {
      assert.equal(error.code, 'E_FLOW_CONFIG')
      return true
    },
  )
})

test('[A45] JUDGE_ON_INVALID / JUDGE_OUTPUT_FIELDS 闭集导出（与 docs/04 §6.3 对齐）', () => {
  assert.deepEqual([...JUDGE_ON_INVALID], ['fallback', 'retry-once', 'fail'])
  assert.deepEqual([...JUDGE_OUTPUT_FIELDS], ['choice', 'rationale', 'confidence'])
})

// ===================== buildJudgePrompt 纯函数（确定性 / 无状态）=====================

test('[A45] buildJudgePrompt：确定性（同输入两次相等）且无 prompt 时也产出完整契约', () => {
  const spec = { rubric: ['a', 'b'], closedSet: ['pass', 'fail'], minConfidence: 0.5 }
  assert.equal(buildJudgePrompt(spec), buildJudgePrompt(spec))
  const text = buildJudgePrompt(spec)
  assert.ok(text.includes('1. a') && text.includes('2. b'))
  assert.ok(text.includes('- "pass"') && text.includes('- "fail"'))
  assert.ok(text.includes('minConfidence=0.5'))
  assert.ok(text.includes('{"choice"'))
})
