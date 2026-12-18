/**
 * [A46/structured-hint] 会话节点「结构化输出交付提示」用例（2026-11-11 真机发现）。
 *
 * 真机事实（T10/A36 final-tree 复跑，2026-11-11）：
 *   - 传 outputSchema 时宿主要求子会话通过 `structured_output` 工具交付结构化结果；
 *   - 模型若只回纯文本，宿主 `captureLocalResult` 会把 stopReason 强制成 'error'
 *     → 节点 E_NODE_FAILED（fixture 原样跑出现 2/2 偶发失败）。
 * 修复：仅当执行器输入带 outputSchema 时，在子会话 prompt 末尾追加交付方式尾注；
 *   无 outputSchema 时提示词逐字不变（不污染普通节点）。
 *
 * 断言点：
 *   1) 有 outputSchema → startActivation.request.prompt[0].text 以原 prompt 开头 + 包含 structured_output 指引；
 *   2) 无 outputSchema → 文本与原 prompt 完全一致（逐字）；
 *   3) 空 prompt 仍 fail-closed E_INPUT_INVALID（提示注入不改错误口径）；
 *   4) 结构化 result 映射不被提示改动（stopReason/output/structured 原样返回）。
 */
import test from 'node:test'
import assert from 'node:assert/strict'

import { createSessionExecutor } from '../lib/session-executor.js'

const OUTPUT_SCHEMA = Object.freeze({
  type: 'object',
  required: ['ok'],
  properties: { ok: { type: 'boolean' } },
  additionalProperties: false,
})

/** 假 subagents：捕获 startActivation spec，返回固定 result/dispose。 */
function makeSubagents(result) {
  const calls = []
  return {
    calls,
    service: {
      async startActivation(spec) {
        calls.push(spec)
        return {
          childId: `child-${calls.length}`,
          result: Promise.resolve(result),
          dispose: async () => {},
        }
      },
    },
  }
}

function makeParent() {
  return { session: { id: 'ses-structured-hint-parent' } }
}

function makeExecutor(subagents, extra = {}) {
  return createSessionExecutor({ subagents: subagents.service, provider: 'spawn', log: () => {}, ...extra })
}

test('[A46/structured-hint] 有 outputSchema → prompt 追加 structured_output 交付尾注（原 prompt 为前缀）', async () => {
  const subagents = makeSubagents({ output: 'ok', stopReason: 'completed', structured: { ok: true } })
  const executor = makeExecutor(subagents)
  const node = { id: 'yes', type: 'session', config: { prompt: '只输出一个 JSON 对象', outputSchema: OUTPUT_SCHEMA } }
  const result = await executor.run(node, { prompt: '只输出一个 JSON 对象', outputSchema: OUTPUT_SCHEMA }, { parentAgent: makeParent(), cwd: 'D:/ws', runId: 'R-hint-1', attempt: 1 })
  assert.equal(result.error, undefined, JSON.stringify(result))
  assert.equal(subagents.calls.length, 1)
  const prompt = subagents.calls[0].prompt[0].text
  assert.ok(prompt.startsWith('只输出一个 JSON 对象'), '原 prompt 必须逐字为前缀')
  assert.ok(prompt.includes('structured_output'), '必须包含 structured_output 交付指引')
  assert.ok(prompt.length > '只输出一个 JSON 对象'.length, '必须确实追加了尾注')
  assert.deepEqual(subagents.calls[0].outputSchema, OUTPUT_SCHEMA, 'outputSchema 原样透传')
})

test('[A46/structured-hint] 无 outputSchema → prompt 逐字不变（不污染普通会话节点）', async () => {
  const subagents = makeSubagents({ output: 'hello', stopReason: 'completed' })
  const executor = makeExecutor(subagents)
  const node = { id: 'plain', type: 'session', config: { prompt: '原样提示词 @vars.x' } }
  const result = await executor.run(node, { prompt: '原样提示词 @vars.x' }, { parentAgent: makeParent(), runId: 'R-hint-2', attempt: 1 })
  assert.equal(result.error, undefined, JSON.stringify(result))
  assert.equal(subagents.calls[0].prompt[0].text, '原样提示词 @vars.x')
  assert.equal('outputSchema' in subagents.calls[0], false, '无 outputSchema 时不应携带该键')
})

test('[A46/structured-hint] 空 prompt 仍 fail-closed E_INPUT_INVALID（提示注入不改错误口径、不起会话）', async () => {
  const subagents = makeSubagents({ stopReason: 'completed' })
  const executor = makeExecutor(subagents)
  const result = await executor.run(
    { id: 'empty', type: 'session', config: {} },
    { prompt: '   ', outputSchema: OUTPUT_SCHEMA },
    { parentAgent: makeParent(), runId: 'R-hint-3', attempt: 1 },
  )
  assert.equal(result.error?.code, 'E_INPUT_INVALID')
  assert.equal(subagents.calls.length, 0, '空 prompt 不得 startActivation')
})

test('[A46/structured-hint] 结构化 result 映射保持原样（提示不改变 stopReason/output/structured 语义）', async () => {
  const subagents = makeSubagents({ output: '{"ok":true}', stopReason: 'completed', structured: { ok: true } })
  const executor = makeExecutor(subagents)
  const result = await executor.run(
    { id: 'j', type: 'session', config: { outputSchema: OUTPUT_SCHEMA } },
    { prompt: '判断', outputSchema: OUTPUT_SCHEMA },
    { parentAgent: makeParent(), runId: 'R-hint-4', attempt: 1 },
  )
  assert.equal(result.stopReason, 'completed')
  assert.equal(result.output, '{"ok":true}')
  assert.deepEqual(result.structured, { ok: true })
  assert.equal(typeof result.sessionId, 'string')
  assert.ok(result.sessionId.startsWith('child-'))
})
