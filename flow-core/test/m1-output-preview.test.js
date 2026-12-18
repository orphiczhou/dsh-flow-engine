/**
 * A1 线 F-7（2026-12-03，台账 §8.22）· 抽取失败带原文末尾预览 + 纠正提示
 *
 * 现象（A1 线 60 号意见 F-7）：E_OUTPUT_INVALID 只回 {nodeId, attempt, stage, reason, policy}——模型看不到
 * 模型原文、也不知道怎么改；dogfood v6 有 3/8 run 因「文件写完、纯文本收尾」中招（台账 §8.16 #4）。
 * 修复 = flow-core/src/extract.js `failed()` 对字符串原文附 preview（末尾 ≤200 字符，控制字符折叠）
 * + outputChars/outputBytes + 按 reason 的 hint；engine.js 把诊断并入 details 与 message。
 *
 * 口径：只增不改判定——抽取阶梯顺序/失败条件/错误码一字不动；E_OUTPUT_TOO_LARGE 不带预览。
 *
 * 覆盖：
 *  F7.1 TEXT_NOT_DECLARED：末尾 200 字符预览 + 字符/字节数 + hint 提到 outputExtract；message 带提示与预览
 *  F7.2 控制字符折叠（换行/制表 → ␍⇥ 可见符号，单行）
 *  F7.3 INVALID_FENCED_JSON / INVALID_SENTINEL_JSON：preview 定位到围栏/哨兵原文
 *  F7.4 NO_OUTPUT：无 preview（没有原文可看）但有 hint；message 只有提示没有预览
 *  F7.5 E_OUTPUT_TOO_LARGE 形状不变（无 preview / 无 hint）
 *  F7.6 短原文不加省略号；journal node/failed 的 details.preview 同样有界（≤ 201 字符）
 *  F7.7 纯函数面：extractOutput 返回形状（ok:false + 诊断字段）
 *  F7.8 兼容：执行器完全没给 output → 形状与旧契约一致（既有 A43.5 deepEqual 不动）
 *
 * 纪律：不改既有测试；mutation = 去掉 failed() 的诊断 → F7.1/2/3/6/7 变红。
 */

import test from 'node:test'
import assert from 'node:assert/strict'

import { EXTRACT_PREVIEW_CHARS, extractOutput, FakeSessionExecutor } from '../index.js'
import { flowDef, runFlow, sessionNode } from './helpers.mjs'
import { createMemoryJournal } from '../src/journal.js'

const N1 = 'n1'

/** start → n1(session) → end（end 不参与断言）。 */
function oneNodeFlow({ config } = {}) {
  return flowDef({
    id: 'f7-preview',
    nodes: [
      { id: 'start', type: 'start' },
      sessionNode(N1, { outputs: { out: '@result' }, ...(config ? { config } : {}) }),
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: N1 },
      { from: N1, to: 'end' },
    ],
  })
}

async function runWithOutput(output, { config } = {}) {
  const fake = new FakeSessionExecutor({ defaultBehavior: { kind: 'ok', output } })
  const journal = createMemoryJournal({ runId: 'f7-run' })
  const { result } = await runFlow(oneNodeFlow({ config }), { executor: fake, journal, runId: 'f7-run' })
  return { result, fake, journal }
}

test('[F7.1] TEXT_NOT_DECLARED：details 带末尾预览（≤200 字符）+ 字符/字节数 + hint；message 含提示与预览', async () => {
  const text = `开头-${'甲'.repeat(250)}-END-OF-OUTPUT`
  const { result, fake } = await runWithOutput(text)
  assert.equal(result.status, 'failed')
  assert.equal(result.error.code, 'E_OUTPUT_INVALID')
  const details = result.error.details
  assert.equal(details.reason, 'TEXT_NOT_DECLARED')
  assert.equal(details.stage, 'text')
  assert.equal(details.nodeId, N1)
  assert.equal(details.outputChars, text.length)
  assert.equal(details.outputBytes, Buffer.byteLength(text, 'utf8'), '字节数按 UTF-8 计')
  assert.ok(details.preview.length <= EXTRACT_PREVIEW_CHARS + 1, `预览须有界，实际 ${details.preview.length}`)
  assert.ok(details.preview.startsWith('…'), '超长原文预览以省略号开头')
  assert.ok(text.endsWith(details.preview.slice(1)), '预览是原文的末尾片段')
  assert.ok(details.preview.includes('END-OF-OUTPUT'))
  assert.match(details.hint, /outputExtract/)
  assert.match(result.error.message, /提示：/)
  assert.match(result.error.message, /原文末尾预览/)
  assert.match(result.error.message, /END-OF-OUTPUT/)
  assert.equal(fake.calls().length, 1, '诊断不触发额外会话')
})

test('[F7.2] 控制字符折叠：换行/制表/控制符 → 可见符号，预览单行', async () => {
  const text = '第一行\n\t缩进\r\n\u0000\u001f结束'
  const { result } = await runWithOutput(text)
  const preview = result.error.details.preview
  assert.equal(result.error.details.reason, 'TEXT_NOT_DECLARED')
  assert.ok(!/[\r\n\t]/.test(preview), `预览不得含换行/制表：${JSON.stringify(preview)}`)
  assert.ok(preview.includes('⏎') && preview.includes('⇥'), `换行/制表须折叠为可见符号：${JSON.stringify(preview)}`)
  assert.ok(preview.includes('␠'), `控制符须折叠：${JSON.stringify(preview)}`)
})

test('[F7.3] INVALID_FENCED_JSON / INVALID_SENTINEL_JSON：预览定位到围栏 / 哨兵原文', async () => {
  const fenced = await runWithOutput('分析完毕，结果如下：\n```json\n{"verdict": "pass",}\n```\n以上。')
  assert.equal(fenced.result.error.details.reason, 'INVALID_FENCED_JSON')
  assert.equal(fenced.result.error.details.stage, 'fenced-json')
  assert.ok(fenced.result.error.details.preview.includes('{"verdict": "pass",}'))
  assert.match(fenced.result.error.details.hint, /尾逗号/)

  const sentinel = await runWithOutput('FLOW_RESULT: {"ok": true "x": 1}')
  assert.equal(sentinel.result.error.details.reason, 'INVALID_SENTINEL_JSON')
  assert.ok(sentinel.result.error.details.preview.includes('{"ok": true "x": 1}'))
  assert.match(sentinel.result.error.details.hint, /FLOW_RESULT/)
})

test('[F7.4] NO_OUTPUT（空白文本）：没有可看原文 → 无 preview，但 hint 与提示仍在；message 不带预览', async () => {
  const { result } = await runWithOutput('   \t ')
  assert.equal(result.error.code, 'E_OUTPUT_INVALID')
  assert.equal(result.error.details.reason, 'NO_OUTPUT')
  assert.equal(result.error.details.preview, undefined)
  assert.equal(result.error.details.outputChars, undefined)
  assert.match(result.error.details.hint, /没有产出任何文本/)
  assert.match(result.error.message, /提示：/)
  assert.ok(!/原文末尾预览/.test(result.error.message))
})

test('[F7.8] 兼容：执行器完全没给 output → 失败形状与旧契约一致（无 preview/hint，message 不变）', async () => {
  // 执行器只给 stopReason、不给 output/structured（FakeSessionExecutor 会补缺省 output，故用手写执行器）
  const bare = { calls: 0, async run() { bare.calls += 1; return { stopReason: 'completed' } } }
  const { result } = await runFlow(oneNodeFlow(), { executor: bare })
  assert.equal(result.error.code, 'E_OUTPUT_INVALID')
  assert.deepEqual(result.error.details, { nodeId: N1, attempt: 1, stage: 'text', reason: 'NO_OUTPUT', policy: 'stop' })
  assert.equal(result.error.message, `节点 ${N1} 输出抽取失败（stage=text, reason=NO_OUTPUT）`)
  assert.equal(bare.calls, 1)
  // 纯函数面：既有 A43.5 deepEqual 契约不变
  assert.deepEqual(extractOutput({ stopReason: 'completed' }, { config: {} }), { ok: false, stage: 'text', reason: 'NO_OUTPUT' })
})

test('[F7.5] E_OUTPUT_TOO_LARGE 形状不变：不带 preview / hint（超限不是"看不懂"）', async () => {
  const { result } = await runWithOutput('x'.repeat(5000), { config: { outputExtract: 'text', maxResultBytes: 1000 } })
  assert.equal(result.error.code, 'E_OUTPUT_TOO_LARGE')
  assert.ok(result.error.details.bytes > result.error.details.maxBytes, `bytes=${result.error.details.bytes} 应 > maxBytes=${result.error.details.maxBytes}`)
  assert.equal(result.error.details.maxBytes, 1000)
  assert.equal(result.error.details.preview, undefined)
  assert.equal(result.error.details.hint, undefined)
})

test('[F7.6] 短原文预览不加省略号；journal node/settled 的 details.preview 同样有界', async () => {
  const short = await runWithOutput('只有一句纯文本。')
  assert.equal(short.result.error.details.preview, '只有一句纯文本。')

  const long = await runWithOutput('y'.repeat(400))
  assert.equal(long.result.status, 'failed')
  // 节点失败落账在 node/settled{status:'failed', error:{code,message,details}}（journal v2 双序；无单独 node/failed 事件）
  const failedEntries = long.journal.snapshot().filter((entry) => entry.event === 'node/settled' && entry.payload?.status === 'failed')
  assert.equal(failedEntries.length, 1, `应有 1 条 node/settled(status=failed)：${JSON.stringify(long.journal.snapshot().map((entry) => entry.event))}`)
  const journaled = failedEntries[0].payload?.error?.details
  assert.ok(journaled && typeof journaled.preview === 'string', `journal 须落预览：${JSON.stringify(failedEntries[0].payload).slice(0, 300)}`)
  assert.ok(journaled.preview.length <= EXTRACT_PREVIEW_CHARS + 1, 'journal 里的预览同样有界（不膨胀 journal）')
  assert.equal(journaled.reason, 'TEXT_NOT_DECLARED')
})

test('[F7.7] 纯函数面：extractOutput 失败返回 {ok:false, stage, reason, preview, outputChars, outputBytes, hint}', () => {
  const out = extractOutput({ output: 'abc' }, { config: {} })
  assert.equal(out.ok, false)
  assert.equal(out.reason, 'TEXT_NOT_DECLARED')
  assert.equal(out.preview, 'abc')
  assert.equal(out.outputChars, 3)
  assert.equal(out.outputBytes, 3)
  assert.equal(typeof out.hint, 'string')
  // 成功路径不受影响
  assert.deepEqual(extractOutput({ structured: { a: 1 } }, { config: {} }), { ok: true, value: { a: 1 }, stage: 'structured' })
})
