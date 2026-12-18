/**
 * M1/T3 · A43：输出抽取阶梯（ADR-007 统一到 flow-core，docs/04 §18-D3）。
 *
 * 顺序（硬优先，不静默跳跃）：structured → 最后一个 ```json 围栏块 → FLOW_RESULT: 哨兵行 → 全文（仅 text 声明）。
 * 子用例（docs/11 §6.1 / T3）：
 *   A43.1 structured 优先（同时给坏 JSON 文本，不得 parse 字符串）
 *   A43.2 最后一个 ```json 围栏块 + 前后噪声（大小写 JSON 标记可容忍）
 *   A43.3 FLOW_RESULT: 哨兵行（多行 JSON / 前导空白）
 *   A43.4 text 声明与未声明（未声明 → 不猜，E_OUTPUT_INVALID）
 *   A43.5 四级全失败（非法 fenced / 非法哨兵 / 无输出）+ 超 maxBytes（E_OUTPUT_TOO_LARGE，不截断）
 *
 * 失败语义：抽取失败发生在引擎侧（执行器已返回），错误码 E_OUTPUT_INVALID / E_OUTPUT_TOO_LARGE，
 * details 带 {nodeId, attempt, stage, reason}；不得触发**额外**会话（fake executor calls 不增）。
 */

import test from 'node:test'
import assert from 'node:assert/strict'

import { adaptLegacyFlow, extractOutput, FakeSessionExecutor } from '../index.js'
import { flowDef, runFlow, sessionNode } from './helpers.mjs'

const N1 = 'n1'

/** 单 session 节点流程（内核 DSL）：start → n1 → end。 */
function oneNodeFlow({ config, outputs = { out: '@result' } } = {}) {
  return flowDef({
    id: 'extract-one',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode(N1, { outputs, ...(config ? { config } : {}) }),
      { id: 'end', title: 'end', type: 'end', config: { value: { obj: { out: '@nodes.n1.outputs.out' } } } },
    ],
    edges: [
      { from: 'start', to: N1 },
      { from: N1, to: 'end' },
    ],
  })
}

/** 固定输出行为跑一次单节点流程（默认行为固定成 {kind:'ok', ...behavior}）。 */
async function runWithOutput(behavior, { flow = oneNodeFlow(), engineOptions } = {}) {
  const fake = new FakeSessionExecutor({ defaultBehavior: { kind: 'ok', ...behavior } })
  const { result } = await runFlow(flow, { executor: fake, ...(engineOptions ? { engineOptions } : {}) })
  return { result, fake }
}

/** 失败断言：E_OUTPUT_INVALID + {stage, reason} + 节点失败 + 无额外会话。 */
function assertInvalid(result, fake, { stage, reason }) {
  assert.equal(result.status, 'failed', `期望 run failed，实际 ${result.status}：${JSON.stringify(result.error)}`)
  assert.equal(result.error.code, 'E_OUTPUT_INVALID')
  assert.equal(result.error.details.stage, stage, `stage 应为 ${stage}：${JSON.stringify(result.error.details)}`)
  assert.equal(result.error.details.reason, reason, `reason 应为 ${reason}：${JSON.stringify(result.error.details)}`)
  assert.equal(result.error.details.nodeId, N1)
  assert.equal(result.nodes[N1].status, 'failed')
  assert.equal(fake.calls().length, 1, '抽取失败发生在引擎侧，不得额外新建/重跑会话')
}

// —— A43.1 structured 优先 ——

test('[A43.1] structured 优先：有 structured 时不解析字符串输出（stage=structured）', async () => {
  const behavior = {
    structured: { answer: '2', confidence: 0.99 },
    output: '这段文本里既有 ```json {broken}``` 也有 FLOW_RESULT: {bad}，但 structured 优先',
  }
  const { result, fake } = await runWithOutput(behavior)
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.deepEqual(result.nodes[N1].output, { answer: '2', confidence: 0.99 })
  assert.deepEqual(result.nodes[N1].outputs.out, { answer: '2', confidence: 0.99 })
  assert.equal(fake.calls().length, 1)
  // 纯函数级：stage 闭集值
  assert.deepEqual(extractOutput(behavior, { config: {} }), { ok: true, value: { answer: '2', confidence: 0.99 }, stage: 'structured' })
})

// —— A43.2 末尾 ```json 围栏块 ——

test('[A43.2] 最后一个 ```json 围栏块 + 前后噪声 → stage=fenced-json', async () => {
  const text = '思考过程：先看 A，再算 B。\n\n```json\n{"value": 42}\n```\n\n以上是结论，后面还有噪声。'
  const { result } = await runWithOutput({ output: text })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.deepEqual(result.nodes[N1].output, { value: 42 })
  assert.deepEqual(extractOutput({ output: text }, { config: {} }), { ok: true, value: { value: 42 }, stage: 'fenced-json' })
})

test('[A43.2] 多个围栏取最后一个；大小写 JSON 标记可容忍', async () => {
  const text = '```json\n{"take": 1}\n```\n中间说明\n```JSON\n{"take": 2}\n```\n收尾'
  const { result } = await runWithOutput({ output: text })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.deepEqual(result.nodes[N1].output, { take: 2 })
  assert.deepEqual(extractOutput({ output: text }, { config: {} }), { ok: true, value: { take: 2 }, stage: 'fenced-json' })
})

// —— A43.3 FLOW_RESULT: 哨兵 ——

test('[A43.3] FLOW_RESULT: 哨兵行（前导空白 + 多行 JSON）→ stage=sentinel', async () => {
  const text = '先分析问题。\n  FLOW_RESULT: {\n  "answer": 42,\n  "note": "多行 JSON"\n}\n'
  const { result } = await runWithOutput({ output: text })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.deepEqual(result.nodes[N1].output, { answer: 42, note: '多行 JSON' })
  assert.deepEqual(extractOutput({ output: text }, { config: {} }), {
    ok: true,
    value: { answer: 42, note: '多行 JSON' },
    stage: 'sentinel',
  })
})

// —— A43.4 text 声明与未声明 ——

test('[A43.4] 声明 extract=text → 全文原样（stage=text）', async () => {
  const text = '纯文本输出，不是 JSON。\n第二行也保留。'
  const flow = oneNodeFlow({ config: { outputExtract: 'text' } })
  const { result } = await runWithOutput({ output: text }, { flow })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(result.nodes[N1].output, text, 'text 级必须原样保留整段输出')
  assert.deepEqual(extractOutput({ output: text }, { config: { outputExtract: 'text' } }), { ok: true, value: text, stage: 'text' })
})

test('[A43.4] 未声明 text → 不猜：E_OUTPUT_INVALID（stage=text / TEXT_NOT_DECLARED）', async () => {
  const { result, fake } = await runWithOutput({ output: '纯文本，无围栏也无哨兵；未声明 extract:text 时不得整段猜成输出。' })
  assertInvalid(result, fake, { stage: 'text', reason: 'TEXT_NOT_DECLARED' })
})

test('[A43.4] legacy DSL output.extract=text → adapter 映射 config.outputExtract（T3 计划外一行）', () => {
  const adapted = adaptLegacyFlow({
    id: 'legacy-extract',
    dslVersion: '0.1',
    nodes: [{ id: 'only', type: 'session', input: { prompt: 'x' }, output: { extract: 'text', var: 'text' } }],
    edges: [],
  })
  assert.equal(adapted.nodes.find((node) => node.id === 'only').config.outputExtract, 'text')

  const adaptedDefault = adaptLegacyFlow({
    id: 'legacy-default',
    dslVersion: '0.1',
    nodes: [{ id: 'only', type: 'session', input: { prompt: 'x' }, output: { var: 'text' } }],
    edges: [],
  })
  assert.equal(adaptedDefault.nodes.find((node) => node.id === 'only').config.outputExtract, undefined)
})

// —— A43.5 全失败 + maxBytes ——

test('[A43.5] 非法 fenced JSON → 失败在 fenced-json 级（即使声明 text 也不静默跳跃）', async () => {
  const flow = oneNodeFlow({ config: { outputExtract: 'text' } })
  const { result, fake } = await runWithOutput({ output: '前言\n```json\n{broken}\n```\n后记' }, { flow })
  assertInvalid(result, fake, { stage: 'fenced-json', reason: 'INVALID_FENCED_JSON' })
})

test('[A43.5] 非法 FLOW_RESULT 哨兵 → 失败在 sentinel 级', async () => {
  const { result, fake } = await runWithOutput({ output: '过程文本\nFLOW_RESULT: {broken' })
  assertInvalid(result, fake, { stage: 'sentinel', reason: 'INVALID_SENTINEL_JSON' })
})

test('[A43.5] 无输出 / 空白文本 → E_OUTPUT_INVALID（stage=text / NO_OUTPUT）', async () => {
  const blank = await runWithOutput({ output: '   \n\t ' })
  assertInvalid(blank.result, blank.fake, { stage: 'text', reason: 'NO_OUTPUT' })
  // 执行器完全没给 output（既不 structured 也无文本）同样 fail-closed
  assert.deepEqual(extractOutput({ stopReason: 'completed' }, { config: {} }), { ok: false, stage: 'text', reason: 'NO_OUTPUT' })
})

test('[A43.5] 超 maxBytes → E_OUTPUT_TOO_LARGE（不静默截断、不落 output）', async () => {
  const { result, fake } = await runWithOutput({ structured: { text: 'x'.repeat(200) } }, { engineOptions: { maxResultBytes: 64 } })
  assert.equal(result.status, 'failed', JSON.stringify(result.error))
  assert.equal(result.error.code, 'E_OUTPUT_TOO_LARGE')
  assert.equal(result.error.details.stage, 'structured')
  assert.equal(result.error.details.reason, 'E_OUTPUT_TOO_LARGE')
  assert.equal(result.error.details.maxBytes, 64)
  assert.ok(result.error.details.bytes > 64, `details.bytes 应记录实际大小：${JSON.stringify(result.error.details)}`)
  assert.equal(result.nodes[N1].status, 'failed')
  assert.equal(result.nodes[N1].output, null, '超限必须失败，不得静默截断后落 output（初始态即 null）')
  assert.equal(fake.calls().length, 1)
  const settledSucceeded = result.events.filter(
    (event) => event.nodeId === N1 && event.type === 'node/settled' && event.payload?.status === 'succeeded',
  )
  assert.equal(settledSucceeded.length, 0, '超限不得产生 succeeded settle')
})

test('[A43.5] maxBytes 逐节点覆盖：config.output.maxBytes 覆盖引擎默认', async () => {
  const flow = oneNodeFlow({ config: { output: { maxBytes: 4096 } } })
  const { result } = await runWithOutput({ output: { note: 'y'.repeat(200) } }, { flow, engineOptions: { maxResultBytes: 32 } })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
})

test('[A43.5] 抽取是纯函数：同输入两次结果深相等（无隐藏状态）', () => {
  const input = { output: '噪声 ```json\n{"a": 1}\n``` 噪声', stopReason: 'completed' }
  const node = { config: {} }
  assert.deepEqual(extractOutput(input, node, { maxBytes: 65536 }), extractOutput(input, node, { maxBytes: 65536 }))
})
