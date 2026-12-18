/**
 * A1 线 60 号意见 F-6（台账 §8.22）：节点 `config` 键闭集 + `agentOptions` 形状校验。
 *
 * 背景：schema 只对 defaults / limits 未知键报错，节点 config 逐键校验但不拒未知键 → 拼错键静默失效。
 * A1 线实锤：`agentOption`（少 s）不报错、整段 agentOptions 丢失；A1P-SKILLPROBE 用 `agentOptions.effort`
 * （宿主键是 reasoningEffort）→ 「节点不能设思考等级」误判为引擎缺陷。
 *
 * 口径：
 *  - 未知 config 键 → `CONFIG_UNKNOWN_KEY`（topCode E_DSL_INVALID），一次列全 + 「是否想写」提示；
 *  - `agentOptions` 键闭集对齐宿主 AgentOptions {provider, model, reasoningEffort, maxTokens, subagentDepth}
 *    （dsh 0.2.2-rc.5）；路由三键非空字符串，maxTokens/subagentDepth 正整数 → 否则 `AGENT_OPTIONS_SHAPE`；
 *  - `__inputs` / `__judgeOutputVar` 是 legacy 适配器内部键，仅 adaptedFromLegacy 放行；
 *  - 既有检查顺序不变：无未知键的流程 violation 顺序/首条 code 不变；未知节点类型不重复报。
 *
 * 说明：本文件只新增用例，不改既有测试（AGENTS.md §7）。
 */

import test from 'node:test'
import assert from 'node:assert/strict'

import { compile, validateFlowDefinition } from '../index.js'
import { sessionNode } from './helpers.mjs'

/** 原生流程：start → n1（session，config 可定制；n1 直接给节点则原样使用）→ end。 */
function nativeFlow(n1ExtraConfig = {}, n1 = undefined) {
  const node = n1 ?? sessionNode('n1', { config: { prompt: 'hello', ...n1ExtraConfig }, outputs: { out: '@result' } })
  return {
    id: 'native',
    title: 'native',
    dslVersion: '0.1',
    variables: {},
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      node,
      { id: 'end', type: 'end', title: 'end', config: { value: { obj: { final: '@nodes.n1.outputs.out' } } } },
    ],
    edges: [
      { from: 'start', to: 'n1' },
      { from: 'n1', to: 'end' },
    ],
  }
}

function violationOf(result, code) {
  return result.violations.filter((item) => item.code === code)
}

test('A3.1 `agentOption`（少 s，A1 线实测）→ CONFIG_UNKNOWN_KEY + 提示 agentOptions', () => {
  const result = compile(nativeFlow({ agentOption: { model: 'm' } }))
  assert.equal(result.ok, false)
  const hits = violationOf(result, 'CONFIG_UNKNOWN_KEY')
  assert.equal(hits.length, 1)
  assert.equal(hits[0].path, 'nodes[1].config.agentOption')
  assert.equal(hits[0].nodeId, 'n1')
  assert.match(hits[0].message, /是否想写 "agentOptions"/)
})

test('A3.2 `agentOptions.effort`（A1P-SKILLPROBE 实测）→ AGENT_OPTIONS_UNKNOWN_KEY + 提示 reasoningEffort', () => {
  const result = compile(nativeFlow({ agentOptions: { model: 'm', effort: 'high' } }))
  assert.equal(result.ok, false)
  const hits = violationOf(result, 'AGENT_OPTIONS_UNKNOWN_KEY')
  assert.equal(hits.length, 1)
  assert.equal(hits[0].path, 'nodes[1].config.agentOptions.effort')
  assert.match(hits[0].message, /是否想写 "reasoningEffort"/)
  assert.match(hits[0].message, /maxTokens, subagentDepth/, '提示里列出宿主全键')
})

test('A3.3 agentOptions 形状：非对象 / 空串 / 非正整数 → AGENT_OPTIONS_SHAPE；宿主全键合法', () => {
  const notObject = compile(nativeFlow({ agentOptions: 'glm-5.3' }))
  assert.equal(violationOf(notObject, 'AGENT_OPTIONS_SHAPE').length, 1)
  assert.equal(violationOf(notObject, 'AGENT_OPTIONS_SHAPE')[0].path, 'nodes[1].config.agentOptions')

  const emptyModel = compile(nativeFlow({ agentOptions: { model: '   ' } }))
  assert.equal(violationOf(emptyModel, 'AGENT_OPTIONS_SHAPE').length, 1)
  assert.match(violationOf(emptyModel, 'AGENT_OPTIONS_SHAPE')[0].message, /非空字符串/)

  const badTokens = compile(nativeFlow({ agentOptions: { maxTokens: 0, subagentDepth: '2' } }))
  assert.equal(violationOf(badTokens, 'AGENT_OPTIONS_SHAPE').length, 2)

  const full = compile(nativeFlow({ agentOptions: { provider: 'zai-coding-cn', model: 'glm-5.3', reasoningEffort: 'low', maxTokens: 4096, subagentDepth: 2 } }))
  assert.equal(full.ok, true, '宿主 AgentOptions 全键合法（原样透传执行器）')
  assert.deepEqual(full.flow.nodes.find((node) => node.id === 'n1').config.agentOptions, { provider: 'zai-coding-cn', model: 'glm-5.3', reasoningEffort: 'low', maxTokens: 4096, subagentDepth: 2 })
})

test('A3.4 agentOptions 只在支持它的节点类型上生效：code 节点写 agentOptions → CONFIG_UNKNOWN_KEY', () => {
  const def = nativeFlow({}, {
    id: 'n1',
    type: 'code',
    title: 'n1',
    config: { expr: { literal: 1 }, agentOptions: { model: 'm' } },
    io: { inputs: {}, outputs: { out: '@result' }, setVariables: {} },
  })
  const result = compile(def)
  const hits = violationOf(result, 'CONFIG_UNKNOWN_KEY')
  assert.equal(hits.length, 1)
  assert.equal(hits[0].path, 'nodes[1].config.agentOptions')
  assert.equal(violationOf(result, 'AGENT_OPTIONS_UNKNOWN_KEY').length, 0, '未知键已报，不再叠加形状违规')
})

test('A3.5 legacy 内部键 `__inputs`：原生路径拒；legacy 适配路径放行', () => {
  const native = compile(nativeFlow({ __inputs: { a: 1 } }))
  assert.equal(native.ok, false)
  assert.equal(violationOf(native, 'CONFIG_UNKNOWN_KEY')[0].path, 'nodes[1].config.__inputs')

  const legacy = {
    id: 'legacy',
    title: 'legacy',
    dslVersion: '0.1',
    vars: {},
    nodes: [{ id: 's1', type: 'session', title: 's1', input: { prompt: 'hello', inputs: { a: 1 } }, output: { var: 'answer' } }],
    edges: [],
  }
  const adapted = compile(legacy)
  assert.equal(adapted.ok, true)
  assert.equal(violationOf(adapted, 'CONFIG_UNKNOWN_KEY').length, 0, '适配器写入的 __inputs 不触发闭集')
})

test('A3.6 session `config.output.schema`（A38 预检面读、内核不消费）→ CONFIG_UNKNOWN_KEY + 提示；`output.maxBytes` 合法', () => {
  const bad = compile(nativeFlow({ output: { schema: { type: 'object' } } }))
  assert.equal(bad.ok, false)
  const hits = violationOf(bad, 'CONFIG_UNKNOWN_KEY')
  assert.equal(hits.length, 1)
  assert.equal(hits[0].path, 'nodes[1].config.output.schema')
  assert.match(hits[0].message, /config\.outputSchema/)

  const good = compile(nativeFlow({ output: { maxBytes: 4096 } }))
  assert.equal(good.ok, true)
})

test('A3.7 未知节点类型不重复报：只出 NODE_TYPE_UNKNOWN，不出 CONFIG_UNKNOWN_KEY', () => {
  const def = nativeFlow()
  def.nodes.push({ id: 'zz', type: 'nope', title: 'zz', config: { foo: 1 } })
  const result = compile(def)
  assert.equal(violationOf(result, 'NODE_TYPE_UNKNOWN').length, 1)
  assert.equal(violationOf(result, 'CONFIG_UNKNOWN_KEY').length, 0)
})

test('A3.8 一次列全：同一节点多个未知键 + 多节点 → 每键一条，带 nodeId', () => {
  const def = nativeFlow({ agentOption: { model: 'm' }, timoutMs: 1000, outputSchema2: {} })
  def.nodes.splice(2, 0, sessionNode('n2', { config: { prompt: 'x', rubric: [] }, outputs: { out: '@result' } }))
  def.edges = [
    { from: 'start', to: 'n1' },
    { from: 'n1', to: 'n2' },
    { from: 'n2', to: 'end' },
  ]
  const result = compile(def)
  const hits = violationOf(result, 'CONFIG_UNKNOWN_KEY')
  assert.deepEqual(
    hits.map((item) => item.path).sort(),
    ['nodes[1].config.agentOption', 'nodes[1].config.outputSchema2', 'nodes[1].config.timoutMs', 'nodes[2].config.rubric'].sort(),
  )
  assert.deepEqual([...new Set(hits.map((item) => item.nodeId))].sort(), ['n1', 'n2'])
  assert.match(hits.find((item) => item.path === 'nodes[1].config.timoutMs').message, /是否想写 "timeoutMs"/)

  assert.throws(
    () => validateFlowDefinition(def, { sourcePath: 'flow', adaptedFromLegacy: false }),
    (err) => err.code === 'E_DSL_INVALID' && err.details.violations.filter((item) => item.code === 'CONFIG_UNKNOWN_KEY').length === 4,
  )
})

test('A3.9 既有检查顺序不变：先出的既有违规仍是首条（闭集检查不抢位）', () => {
  const def = {
    id: 'native',
    title: 'native',
    dslVersion: '0.1',
    variables: {},
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      { id: 'c1', type: 'condition', title: 'c1', config: { bogus: true } },
      sessionNode('n1', { config: { prompt: 'hello', bogus: true }, outputs: { out: '@result' } }),
      { id: 'end', type: 'end', title: 'end', config: { value: { obj: { final: '@nodes.n1.outputs.out' } } } },
    ],
    edges: [
      { from: 'start', to: 'c1' },
      { from: 'c1', to: 'n1', when: '@nodes.c1.output.result' },
      { from: 'c1', to: 'end', when: { not: '@nodes.c1.output.result' } },
      { from: 'n1', to: 'end' },
    ],
  }
  const result = compile(def)
  assert.equal(result.ok, false)
  assert.equal(result.violations[0].code, 'CONFIG_INVALID', '首条仍是 condition 缺 test（既有检查）')
  assert.equal(violationOf(result, 'CONFIG_UNKNOWN_KEY').length, 2, 'c1.bogus + n1.bogus')
})

test('A3.10 全键合法流程零误报：session/judge/human_gate/code/condition/join/loop/end 闭集键全通过', () => {
  const def = {
    id: 'all-keys',
    title: 'all-keys',
    dslVersion: '0.1',
    variables: { v: { default: 0 } },
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('s1', {
        config: {
          executor: 'default',
          retry: { max: 1, backoffMs: 10 },
          onError: 'stop',
          timeoutMs: 60_000,
          prompt: 'hello',
          agentOptions: { model: 'm', reasoningEffort: 'low' },
          cwd: '.',
          sessionMode: 'caller',
          outputSchema: { type: 'object' },
          simulate: { latencyMs: 1 },
          output: { maxBytes: 4096 },
        },
        outputs: { out: '@result' },
      }),
      {
        id: 'j1',
        type: 'judge',
        title: 'j1',
        config: { prompt: 'judge', rubric: ['自洽'], choices: ['yes', 'no'], labels: { yes: '是', no: '否' }, minConfidence: 0.5, onInvalid: 'fallback', fallbackVar: 'v', agentOptions: { model: 'jm' }, maxResultBytes: 4096 },
        io: { inputs: { candidate: '@nodes.s1.outputs.out' } },
      },
      { id: 'k1', type: 'code', title: 'k1', config: { expr: { literal: 1 }, set: { flag: true }, requireVars: ['v'] } },
      { id: 'g1', type: 'human_gate', title: 'g1', config: { prompt: 'ok?', choices: ['approve', 'reject'], amendVarWhitelist: ['v'], timeoutMs: 60_000, onTimeout: 'reject', onReject: 'stop', sideEffects: 'none' } },
      { id: 'c1', type: 'condition', title: 'c1', config: { test: '@nodes.k1.output.result' } },
      { id: 'j2', type: 'join', title: 'j2', config: { mode: 'all' } },
      { id: 'l1', type: 'loop', title: 'l1', config: { maxIterations: 2, times: 1 } },
      { id: 'e1', type: 'end', title: 'e1', config: { value: { obj: { a: 1 } } } },
    ],
    edges: [
      { from: 'start', to: 's1' },
      { from: 's1', to: 'j1' },
      { from: 's1', to: 'k1' },
      { from: 'j1', to: 'g1' },
      { from: 'k1', to: 'g1' },
      { from: 'g1', to: 'c1' },
      { from: 'c1', to: 'j2', when: '@nodes.c1.output.result' },
      { from: 'c1', to: 'l1', when: { not: '@nodes.c1.output.result' } },
      { from: 'j2', to: 'e1' },
      { from: 'l1', to: 'e1' },
    ],
  }
  const result = compile(def)
  assert.equal(violationOf(result, 'CONFIG_UNKNOWN_KEY').length, 0, JSON.stringify(violationOf(result, 'CONFIG_UNKNOWN_KEY')))
  assert.equal(violationOf(result, 'AGENT_OPTIONS_SHAPE').length + violationOf(result, 'AGENT_OPTIONS_UNKNOWN_KEY').length, 0)
  // 其余既有校验（loop 形状/join 入度等）不在本用例范围：只断言闭集零误报
  for (const item of result.violations) assert.ok(!/CONFIG_UNKNOWN_KEY|AGENT_OPTIONS/.test(item.code), item.message)
})
