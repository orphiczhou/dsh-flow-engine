/**
 * 2026-11-15 / 台账 §8.6 #1 · input/output 便捷形状未消费守卫（fork 会话发现，Lead 复现）。
 *
 * 缺陷史：`input.prompt` 便捷形状 × 显式 start/end → isLegacyDsl() 判非 legacy →
 * adaptLegacyFlow() 原样返回 → input/output 键无人消费且 schema 不报未知 → 编译
 * ok=true violations=0 但产物丢字段，运行期才 E_INPUT_INVALID(empty text)
 * （真机 DEMO-P1..P6 六连失败；根因 index.js isLegacyDsl() 门 + 本守卫补 schema 面）。
 *
 * 断言点：
 *   GUARD-1 显式 start/end + input.prompt/output.{var,extract} → ok=false，
 *          INPUT_UNCONSUMED + OUTPUT_UNCONSUMED 各一条（一次列全），E_DSL_INVALID；
 *   GUARD-2 condition + judge 的 input.rubric → 同样被拦（同族覆盖 judge）；
 *   GUARD-3 两个节点都带 input → 每节点各一条（不挤牙膏）；
 *   CTRL-1 legacy 路径（无控制节点）input.prompt → ok=true 且 config.prompt 归一化（不误伤）；
 *   CTRL-2 内核原生形状（config.prompt + io.setVariables）→ ok=true 且 graphHash 确定（无误报）；
 *   CTRL-3 compile {adapt:false} 绕过适配 → 守卫仍拦；
 *   CTRL-4 非 input/output 的未知键不在本守卫范围（回归边界，行为不变仍 ok）。
 */
import test from 'node:test'
import assert from 'node:assert/strict'

import { compile } from '../index.js'

/** 显式 start/end + input/output 便捷形状（fork 会话 bad.flow.json 同形，自包含内联） */
function badFlow() {
  return {
    dslVersion: '0.1',
    id: 'guard.bad-silent-drop',
    vars: {},
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      {
        id: 'greet',
        type: 'session',
        input: { prompt: '如果这行文本出现在 journal 的 node/spawned prompt 里，说明 fail-silent 已被修复。' },
        output: { var: 'greeting', extract: 'text' },
      },
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'greet' },
      { from: 'greet', to: 'end' },
    ],
  }
}

test('[GUARD-1] 显式 start/end + input.prompt + output.{var,extract} → 编译拒绝，input/output 两条违规一次列全', () => {
  const r = compile(badFlow())
  assert.equal(r.ok, false)
  const codes = r.violations.map((v) => v.code)
  assert.ok(codes.includes('INPUT_UNCONSUMED'), `应含 INPUT_UNCONSUMED，实得 ${JSON.stringify(codes)}`)
  assert.ok(codes.includes('OUTPUT_UNCONSUMED'), `应含 OUTPUT_UNCONSUMED，实得 ${JSON.stringify(codes)}`)
  const inV = r.violations.find((v) => v.code === 'INPUT_UNCONSUMED')
  const outV = r.violations.find((v) => v.code === 'OUTPUT_UNCONSUMED')
  assert.equal(inV.nodeId, 'greet')
  assert.equal(outV.nodeId, 'greet')
  assert.match(inV.path, /nodes\[1\]\.input$/)
  assert.match(outV.path, /nodes\[1\]\.output$/)
  // 消息必须给出修复指引（可解释性，防再以 empty text 形态误导）
  assert.match(inV.message, /config\.prompt/)
  assert.match(outV.message, /io\.setVariables/)
  // 不产出任何编译产物（fail-closed，不给半成品）
  assert.equal(r.flow, undefined)
  assert.equal(r.graphHash, undefined)
})

test('[GUARD-2] condition + judge 的 input.rubric 便捷形状 → 同样被拦（同族覆盖）', () => {
  const r = compile({
    dslVersion: '0.1',
    id: 'guard.judge-native',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      { id: 'gate', type: 'condition', title: 'gate', config: { test: '1 == 1' } },
      { id: 'j', type: 'judge', title: 'j', input: { rubric: ['是否通过'], choices: ['yes', 'no'] }, output: { var: 'verdict' } },
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'gate' },
      { from: 'gate', to: 'j' },
      { from: 'j', to: 'end' },
    ],
  })
  assert.equal(r.ok, false)
  const inV = r.violations.find((v) => v.code === 'INPUT_UNCONSUMED')
  assert.ok(inV, `应含 INPUT_UNCONSUMED，实得 ${JSON.stringify(r.violations.map((v) => v.code))}`)
  assert.equal(inV.nodeId, 'j')
})

test('[GUARD-3] 两个节点都带 input → 每节点各一条（一次列全，不挤牙膏）', () => {
  const r = compile({
    dslVersion: '0.1',
    id: 'guard.multi-node',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      { id: 'a', type: 'session', title: 'a', input: { prompt: 'A' } },
      { id: 'b', type: 'session', title: 'b', input: { prompt: 'B' } },
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'a' },
      { from: 'a', to: 'b' },
      { from: 'b', to: 'end' },
    ],
  })
  assert.equal(r.ok, false)
  const hits = r.violations.filter((v) => v.code === 'INPUT_UNCONSUMED')
  assert.equal(hits.length, 2)
  assert.deepEqual(hits.map((v) => v.nodeId).sort(), ['a', 'b'])
})

test('[CTRL-1] legacy 路径（无显式控制节点）input.prompt → 编译通过且归一化（守卫不误伤）', () => {
  const r = compile({
    dslVersion: '0.1',
    id: 'guard.legacy-ok',
    vars: {},
    nodes: [
      { id: 'a', type: 'session', title: 'a', input: { prompt: '写一句话' }, output: { var: 'out', extract: 'text' } },
      { id: 'b', type: 'session', title: 'b', input: { prompt: '总结：{{vars.out}}' } },
    ],
    edges: [{ from: 'a', to: 'b' }],
  })
  assert.equal(r.ok, true, JSON.stringify(r.violations))
  assert.equal(r.violations.length, 0)
  const nodes = r.flow.nodes || []
  const a = nodes.find((n) => n.id === 'a')
  assert.equal(a.config.prompt, '写一句话')
  assert.ok(!('input' in a), '归一化后产物节点不应残留 input 键')
})

test('[CTRL-2] 内核原生形状（config.prompt + io.setVariables + 显式 start/end）→ 编译通过且 hash 确定（无误报）', () => {
  const native = {
    id: 'guard.native-ok',
    dslVersion: '0.1',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      {
        id: 'n1',
        type: 'session',
        title: 'n1',
        config: { prompt: '你好' },
        io: { setVariables: { greeting: '@result' } },
      },
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'n1' },
      { from: 'n1', to: 'end' },
    ],
  }
  const r1 = compile(native)
  assert.equal(r1.ok, true, JSON.stringify(r1.violations))
  const r2 = compile(native)
  assert.equal(r2.ok, true)
  assert.equal(r1.graphHash, r2.graphHash)
})

test('[CTRL-3] compile {adapt:false} 绕过 legacy 适配 → 守卫仍拦（不能靠选项旁路）', () => {
  const r = compile(badFlow(), { adapt: false })
  assert.equal(r.ok, false)
  assert.ok(r.violations.some((v) => v.code === 'INPUT_UNCONSUMED'))
})

test('[CTRL-4] 边界：守卫只针对 input/output 便捷键，不扩为通用未知键白名单（本守卫范围外的键行为不变）', () => {
  // 说明：title 等既有容忍键 + 无 input/output → 依旧编译通过（本守卫不扩大打击面；
  // 「未知键闭集收紧」是台账 §8.6 #2 的 CR 候选，不在本次范围）。
  const r = compile({
    id: 'guard.boundary',
    dslVersion: '0.1',
    nodes: [
      { id: 'start', type: 'start', title: 'start', note: '容忍键（历史行为）' },
      { id: 'n1', type: 'session', title: 'n1', config: { prompt: 'hi' } },
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'n1' },
      { from: 'n1', to: 'end' },
    ],
  })
  assert.equal(r.ok, true, JSON.stringify(r.violations))
})
