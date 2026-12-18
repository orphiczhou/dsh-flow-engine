/**
 * A1 线 60 号意见 F-5 / F-12（台账 §8.22）：顶层 `vars` / `outputs` 未消费守卫。
 *
 * 背景：顶层 `vars`→`variables`、`outputs`→`end.value` 只在 legacy 适配路径（流程无显式
 * start/end/code/condition/join）被 adaptLegacyFlow() 翻译；含控制节点的流程走内核原生路径，二者零消费
 * 且 schema 不报 → `{{vars.x}}` 渲染为空 / 运行级 outputs 恒空（静默）。
 * A1 线实锤：E2E2-PRDQM2D-20261120（dogfood v2 run4）vars={idea} 被丢，run 仍 succeeded。
 *
 * 口径（与 §8.6 #1 input/output 守卫同款）：
 *  - 只报错、不做 vars→variables 别名（归一化统一已搁置，台账 §8.6 #2）；
 *  - `vars: {}` / `outputs: {}` 空对象不报（既有夹具形状）；
 *  - topCode = E_DSL_INVALID，一次列全；
 *  - legacy 路径合法流程零退化（映射不变）；对称缺口（legacy 丢 variables / 未映射 input.* / onFailure）同批守卫。
 *
 * 说明：本文件只新增用例，不改既有测试（AGENTS.md §7）。
 */

import test from 'node:test'
import assert from 'node:assert/strict'

import { adaptLegacyFlow, compile, isLegacyDsl, legacyDroppedKeys, validateFlowDefinition } from '../index.js'
import { runFlow, sessionNode } from './helpers.mjs'

/** 含显式控制节点的原生流程（start → n1 → end）。直接构造对象：helpers.flowDef 会丢弃 vars/outputs 等顶层键。 */
function nativeFlow(extra = {}, n1Config = { prompt: 'Write about {{vars.idea}}' }) {
  return {
    id: 'native',
    title: 'native',
    dslVersion: '0.1',
    variables: {},
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('n1', { config: n1Config, outputs: { out: '@result' } }),
      { id: 'end', type: 'end', title: 'end', config: { value: { obj: { final: '@nodes.n1.outputs.out' } } } },
    ],
    edges: [
      { from: 'start', to: 'n1' },
      { from: 'n1', to: 'end' },
    ],
    ...extra,
  }
}

/** docs/04 便捷形状（无控制节点，节点带 input/output）。 */
function legacyFlow(extra = {}, nodeExtra = {}) {
  return {
    id: 'legacy',
    title: 'legacy',
    dslVersion: '0.1',
    vars: { topic: 'hello' },
    nodes: [
      {
        id: 's1',
        type: 'session',
        title: 's1',
        input: { prompt: 'Write about {{vars.topic}}', ...(nodeExtra.input ?? {}) },
        output: { var: 'answer', ...(nodeExtra.output ?? {}) },
        ...(nodeExtra.rest ?? {}),
      },
    ],
    edges: [],
    ...extra,
  }
}

/** 从 compile 结果里取指定 code 的 violation。 */
function violationOf(result, code) {
  return result.violations.filter((item) => item.code === code)
}

test('A2.1 原生路径：顶层 vars 含控制节点 → VARS_UNCONSUMED（topCode E_DSL_INVALID，不静默）', () => {
  const def = nativeFlow({ vars: { idea: 'flow engine' } })
  assert.equal(isLegacyDsl(def), false, '含 start/end → 原生路径')
  const result = compile(def)
  assert.equal(result.ok, false)
  const hits = violationOf(result, 'VARS_UNCONSUMED')
  assert.equal(hits.length, 1)
  assert.equal(hits[0].path, 'vars')
  assert.match(hits[0].message, /顶层 variables/)
  assert.match(hits[0].message, /渲染为空/)

  // details.violations 只带 code（topCode 已折算进 err.code）
  assert.throws(
    () => validateFlowDefinition(def, { sourcePath: 'flow', adaptedFromLegacy: false }),
    (err) => err.code === 'E_DSL_INVALID' && err.details.violations.some((item) => item.code === 'VARS_UNCONSUMED' && item.path === 'vars'),
  )
})

test('A2.2 原生路径：`vars: {}` 空对象不报（既有夹具形状零退化）', () => {
  const result = compile(nativeFlow({ vars: {} }))
  assert.equal(result.ok, true)
  assert.equal(violationOf(result, 'VARS_UNCONSUMED').length, 0)
})

test('A2.3 原生路径：顶层 outputs 含控制节点 → OUTPUTS_UNCONSUMED；空对象不报', () => {
  const bad = compile(nativeFlow({ outputs: { answer: '@nodes.n1.outputs.out' } }))
  assert.equal(bad.ok, false)
  const hits = violationOf(bad, 'OUTPUTS_UNCONSUMED')
  assert.equal(hits.length, 1)
  assert.equal(hits[0].path, 'outputs')
  assert.match(hits[0].message, /恒空/)
  assert.match(hits[0].message, /end 节点 config\.value/)

  const empty = compile(nativeFlow({ outputs: {} }))
  assert.equal(empty.ok, true)
  assert.equal(violationOf(empty, 'OUTPUTS_UNCONSUMED').length, 0)
})

test('A2.4 原生路径：顶层 variables + `{{vars.x}}` 正常编译并跑通（守卫不误伤推荐写法）', async () => {
  const def = nativeFlow({ variables: { idea: { default: 'flow engine' } } })
  const compiled = compile(def)
  assert.equal(compiled.ok, true)
  assert.equal(violationOf(compiled, 'VARS_UNCONSUMED').length, 0)
  assert.equal(compiled.flow.variables.idea.default, 'flow engine')

  const { result } = await runFlow(def, { variables: { idea: 'declared path works' } })
  assert.equal(result.status, 'succeeded', '原生 variables 路径跑通（run 级结果状态小写）')
  assert.ok(result.outputs.final, '运行级 outputs = end 节点 config.value 产出（obj.final ← nodes.n1.outputs.out）')
  assert.equal(result.variables.idea, 'declared path works', '运行期变量经顶层 variables 生效')
})

test('A2.5 legacy 路径：vars 合法（映射 vars→variables 不变，零退化）', () => {
  const def = legacyFlow()
  assert.equal(isLegacyDsl(def), true)
  const result = compile(def)
  assert.equal(result.ok, true)
  assert.equal(result.flow.variables.topic, 'hello')
  assert.equal(violationOf(result, 'VARS_UNCONSUMED').length, 0)
  assert.equal(violationOf(result, 'LEGACY_KEY_UNCONSUMED').length, 0)
})

test('A2.6 legacy 对称缺口：顶层 variables → VARIABLE_UNCONSUMED_ON_LEGACY（此路径只认 vars）', () => {
  const def = legacyFlow({ vars: undefined, variables: { topic: 'hello' } })
  assert.equal(isLegacyDsl(def), true)
  const result = compile(def)
  assert.equal(result.ok, false)
  const hits = violationOf(result, 'VARIABLES_UNCONSUMED_ON_LEGACY')
  assert.equal(hits.length, 1)
  assert.equal(hits[0].path, 'variables')
  assert.match(hits[0].message, /顶层 vars/)
})

test('A2.7 legacy 对称缺口：未映射 input.* / onFailure → LEGACY_KEY_UNCONSUMED + 纠正提示', () => {
  const def = legacyFlow({}, { input: { cwd: '/tmp/x' }, rest: { onFailure: { policy: 'continue' } } })
  assert.deepEqual(legacyDroppedKeys(def), ['nodes[0].input.cwd', 'nodes[0].onFailure'])
  const result = compile(def)
  assert.equal(result.ok, false)
  const hits = violationOf(result, 'LEGACY_KEY_UNCONSUMED')
  assert.equal(hits.length, 2)
  assert.deepEqual(hits.map((item) => item.path), ['nodes[0].input.cwd', 'nodes[0].onFailure'])
  assert.match(hits[0].message, /input\.cwd/)
  assert.match(hits[0].message, /node\.config\.\*/)
  assert.match(hits[1].message, /onError/)

  assert.throws(
    () => validateFlowDefinition(adaptLegacyFlow(def), { sourcePath: 'flow', adaptedFromLegacy: true, legacyDroppedKeys: legacyDroppedKeys(def) }),
    (err) => err.code === 'E_DSL_INVALID' && err.details.violations.length === 2 && err.details.violations.every((item) => item.code === 'LEGACY_KEY_UNCONSUMED'),
  )
})

test('A2.8 legacy 映射清单：已映射键不报（judge 五字段 / gate 两字段 / output 三子键）', () => {
  const def = {
    id: 'legacy-full',
    dslVersion: '0.1',
    vars: {},
    nodes: [
      { id: 'j', type: 'judge', input: { prompt: 'judge it', rubric: [], choices: ['yes', 'no'], labels: {}, minConfidence: 0.5, onInvalid: 'fallback', fallbackVar: 'v' }, output: { var: 'verdict' } },
      { id: 'g', type: 'human_gate', input: { choices: ['approve', 'reject'], amendVarWhitelist: ['x'] }, output: { extract: 'text' } },
      { id: 's', type: 'session', input: { prompt: 'go', agentOptions: { model: 'm' }, outputSchema: { type: 'object' }, inputs: { a: 1 } }, output: { schema: { type: 'object' }, var: 'out' } },
    ],
    edges: [],
  }
  assert.equal(isLegacyDsl(def), true)
  assert.deepEqual(legacyDroppedKeys(def), [])
  const result = compile(def)
  assert.equal(violationOf(result, 'LEGACY_KEY_UNCONSUMED').length, 0)
  assert.equal(violationOf(result, 'VARIABLES_UNCONSUMED_ON_LEGACY').length, 0)
})

test('A2.9 一次列全：vars + outputs + 节点级 input（§8.6 #1 守卫）同批返回', () => {
  const def = nativeFlow({ vars: { idea: 'x' }, outputs: { answer: 'y' } })
  def.nodes[1].input = { prompt: 'legacy shape inside native flow' }
  def.nodes[1].output = { var: 'answer' }
  const result = compile(def)
  assert.equal(result.ok, false)
  const codes = result.violations.map((item) => item.code)
  for (const code of ['VARS_UNCONSUMED', 'OUTPUTS_UNCONSUMED', 'INPUT_UNCONSUMED', 'OUTPUT_UNCONSUMED']) {
    assert.ok(codes.includes(code), `应包含 ${code}；实际：${codes.join(', ')}`)
  }
  assert.throws(
    () => validateFlowDefinition(def, { sourcePath: 'flow', adaptedFromLegacy: false }),
    (err) => err.code === 'E_DSL_INVALID' && err.details.violations.length >= 4,
  )
})

test('A2.10 legacyDroppedKeys：原生流程恒 []（守卫只在 legacy 路径生效）', () => {
  assert.deepEqual(legacyDroppedKeys(nativeFlow()), [])
  assert.deepEqual(legacyDroppedKeys({ nodes: [] }), [])
  assert.deepEqual(legacyDroppedKeys(null), [])
  assert.deepEqual(legacyDroppedKeys('text'), [])
})
