/**
 * [A37-prep/output-normalize] 子会话原始 output 归一用例（2026-11-11 真机 T11/A37 dry-run 发现）。
 *
 * 真机事实：`subagents.startActivation().result.output` 是 assistant content blocks 数组
 * （`[{type:'reasoning',...},{type:'text',...}]`），而 flow-core 执行器契约是 `output?: string`。
 * 不归一时：抽取阶梯把非字符串 output 当"结构化 JSON"原样落变量 → 纯文本节点的 output.var 变成 blocks 数组，
 * reasoning 泄漏进下游 `{{vars.x}}` 提示词（A37 dry-run 实测）。
 *
 * 断言点：
 *   1) reasoning + text 块数组 → 只保留 text（\n 连接），不含 reasoning；
 *   2) 多 text 块 → 按序拼接；
 *   3) 纯 reasoning 数组 → output=undefined（下游 NO_OUTPUT，fail-closed）；
 *   4) string / undefined / 非数组对象 → 原样透传（不猜）。
 */
import test from 'node:test'
import assert from 'node:assert/strict'

import { createSessionExecutor } from '../lib/session-executor.js'

/** 假 subagents：返回给定 result（捕获 spec 可选）。 */
function makeSubagents(result) {
  const calls = []
  return {
    calls,
    service: {
      async startActivation(spec) {
        calls.push(spec)
        return { childId: `child-${calls.length}`, result: Promise.resolve(result), dispose: async () => {} }
      },
    },
  }
}

async function runWithOutput(output) {
  const subagents = makeSubagents({ output, stopReason: 'completed' })
  const executor = createSessionExecutor({ subagents: subagents.service, provider: 'spawn', log: () => {} })
  return executor.run(
    { id: 'n', type: 'session', config: {} },
    { prompt: '请写一段短文' },
    { parentAgent: { session: { id: 'ses-parent' } }, runId: 'R-out', attempt: 1 },
  )
}

test('[A37-prep/output-normalize] reasoning+text blocks 数组 → 只保留 text（剔除 reasoning 泄漏）', async () => {
  const result = await runWithOutput([
    { type: 'reasoning', text: '思考过程不应进入变量' },
    { type: 'text', text: '这是正文第一段。' },
  ])
  assert.equal(result.error, undefined, JSON.stringify(result))
  assert.equal(typeof result.output, 'string')
  assert.equal(result.output, '这是正文第一段。')
  assert.ok(!result.output.includes('思考过程'), 'reasoning 不得进入 output')
})

test('[A37-prep/output-normalize] 多 text 块按序拼接（\\n 连接）', async () => {
  const result = await runWithOutput([
    { type: 'text', text: '第一段' },
    { type: 'reasoning', text: 'mid reasoning' },
    { type: 'text', text: '第二段' },
  ])
  assert.equal(result.output, '第一段\n第二段')
})

test('[A37-prep/output-normalize] 纯 reasoning 数组 → output=undefined（下游 NO_OUTPUT 而非把 reasoning 当结果）', async () => {
  const result = await runWithOutput([{ type: 'reasoning', text: 'only thinking' }])
  assert.equal(result.error, undefined, JSON.stringify(result))
  assert.equal(result.output, undefined)
})

test('[A37-prep/output-normalize] string / undefined / 非数组对象原样透传（不猜）', async () => {
  const stringResult = await runWithOutput('纯文本')
  assert.equal(stringResult.output, '纯文本')
  const undefinedResult = await runWithOutput(undefined)
  assert.equal(undefinedResult.output, undefined)
  const objectResult = await runWithOutput({ ok: true })
  assert.deepEqual(objectResult.output, { ok: true }, '非数组对象保持原样交给 structured 级')
})
