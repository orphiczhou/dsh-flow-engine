/**
 * DSL 编译 / 校验用例（对应 docs/05 A1–A6 及 JSON Schema 子集）。
 */

import test from 'node:test'
import assert from 'node:assert/strict'

import { compile, validateFlowDefinition, validateJsonSchema, hashFlow } from '../index.js'
import { readExample, flowDef } from './helpers.mjs'

test('[A1] 最小流程编译成功，graphHash 稳定（同输入两次相同）', () => {
  const dsl = readExample('demo.flow.json')
  const first = compile(dsl)
  const second = compile(dsl)
  assert.equal(first.ok, true, JSON.stringify(first.violations))
  assert.equal(first.graphHash, second.graphHash)
  assert.equal(first.graphHash, hashFlow(first.flow))
  assert.equal(first.violations.length, 0)
})

test('[A2] 未知 dslVersion → 拒绝，violation code=DSL_VERSION_UNKNOWN', () => {
  const dsl = { ...readExample('demo.flow.json'), dslVersion: '9.9' }
  const result = compile(dsl)
  assert.equal(result.ok, false)
  assert.ok(result.violations.some((item) => item.code === 'DSL_VERSION_UNKNOWN'), JSON.stringify(result.violations))
})

test('[A3] 悬挂边 + 环 + 不可达：一次列全 ≥3 条 violations（不挤牙膏）', () => {
  const dsl = readExample('invalid-cycle.flow.json')
  const result = compile(dsl)
  assert.equal(result.ok, false)
  const codes = new Set(result.violations.map((item) => item.code))
  assert.ok(result.violations.length >= 3, `期望 >=3 条，实际 ${result.violations.length}: ${JSON.stringify(result.violations)}`)
  assert.ok(codes.has('EDGE_TARGET_MISSING'), `缺少 EDGE_TARGET_MISSING：${[...codes]}`)
  assert.ok(codes.has('CYCLE'), `缺少 CYCLE：${[...codes]}`)
  assert.ok(codes.has('UNREACHABLE'), `缺少 UNREACHABLE：${[...codes]}`)
})

test('[A4] 节点数超 budgets.maxNodes → BUDGET_NODES', () => {
  const dsl = flowDef({
    id: 'too-many',
    budgets: { maxNodes: 2 },
    nodes: [
      { id: 'start', type: 'start' },
      { id: 'a', type: 'code', config: { expr: { literal: 1 } } },
      { id: 'b', type: 'code', config: { expr: { literal: 2 } } },
      { id: 'c', type: 'code', config: { expr: { literal: 3 } } },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'a' },
      { from: 'a', to: 'b' },
      { from: 'b', to: 'c' },
      { from: 'c', to: 'end' },
    ],
  })
  const result = compile(dsl)
  assert.equal(result.ok, false)
  assert.ok(result.violations.some((item) => item.code === 'BUDGET_NODES'), JSON.stringify(result.violations))
})

test('[A5] 引用未声明变量 → VAR_UNKNOWN 且带 nodeId', () => {
  const dsl = flowDef({
    id: 'var-unknown',
    variables: {},
    nodes: [
      { id: 'start', type: 'start' },
      {
        id: 'x',
        type: 'session',
        config: { executor: 'default' },
        io: { inputs: { topic: '@vars.nope' } },
      },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'x' },
      { from: 'x', to: 'end' },
    ],
  })
  const result = compile(dsl)
  assert.equal(result.ok, false)
  const violation = result.violations.find((item) => item.code === 'VAR_UNKNOWN')
  assert.ok(violation, JSON.stringify(result.violations))
  assert.equal(violation.nodeId, 'x')
})

test('[A6] join 只有 1 条入边 → JOIN_NEEDS_TWO_INPUTS', () => {
  const dsl = flowDef({
    id: 'join-one-input',
    nodes: [
      { id: 'start', type: 'start' },
      { id: 'a', type: 'code', config: { expr: { literal: 1 } } },
      { id: 'merge', type: 'join', config: { mode: 'all' } },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'a' },
      { from: 'a', to: 'merge' },
      { from: 'merge', to: 'end' },
    ],
  })
  const result = compile(dsl)
  assert.equal(result.ok, false)
  assert.ok(result.violations.some((item) => item.code === 'JOIN_NEEDS_TWO_INPUTS'), JSON.stringify(result.violations))
})

test('join mode=any（MVP 未实现）→ JOIN_MODE_UNSUPPORTED', () => {
  const dsl = flowDef({
    id: 'join-any',
    nodes: [
      { id: 'start', type: 'start' },
      { id: 'a', type: 'code', config: { expr: { literal: 1 } } },
      { id: 'b', type: 'code', config: { expr: { literal: 2 } } },
      { id: 'merge', type: 'join', config: { mode: 'any' } },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'a' },
      { from: 'start', to: 'b' },
      { from: 'a', to: 'merge' },
      { from: 'b', to: 'merge' },
      { from: 'merge', to: 'end' },
    ],
  })
  const result = compile(dsl)
  assert.equal(result.ok, false)
  assert.ok(result.violations.some((item) => item.code === 'JOIN_MODE_UNSUPPORTED'))
})

test('JSON Schema 子集：type/required/properties/items/enum/minLength/pattern/additionalProperties', () => {
  const schema = {
    type: 'object',
    required: ['text', 'tags'],
    additionalProperties: false,
    properties: {
      text: { type: 'string', minLength: 2, pattern: '^[a-z]+$' },
      tags: { type: 'array', minItems: 1, items: { type: 'string', enum: ['a', 'b'] } },
    },
  }
  const ok = validateJsonSchema(schema, { text: 'ab', tags: ['a', 'b'] })
  assert.equal(ok.valid, true, JSON.stringify(ok.errors))

  const bad = validateJsonSchema(schema, { text: 'A', tags: ['c'], extra: 1 })
  assert.equal(bad.valid, false)
  const keywords = new Set(bad.errors.map((item) => item.keyword))
  assert.ok(keywords.has('minLength'))
  assert.ok(keywords.has('pattern'))
  assert.ok(keywords.has('enum'))
  assert.ok(keywords.has('additionalProperties'))
  // 错误带路径定位
  assert.ok(bad.errors.some((item) => item.path.startsWith('$.tags[0]')))

  const missing = validateJsonSchema(schema, {})
  assert.equal(missing.valid, false)
  assert.ok(missing.errors.some((item) => item.keyword === 'required'))
})

test('JSON Schema 类型错误：type 不符时不叠加后续噪声', () => {
  const result = validateJsonSchema({ type: 'object', required: ['x'] }, 'hello')
  assert.equal(result.valid, false)
  assert.equal(result.errors.length, 1)
  assert.equal(result.errors[0].keyword, 'type')
})

test('schema 自身非法：未知关键字 / tuple items / 非法正则 → 编译期拒绝', () => {
  const base = (outputSchema) =>
    flowDef({
      id: 'bad-schema',
      nodes: [
        { id: 'start', type: 'start' },
        { id: 's', type: 'session', config: { executor: 'default', outputSchema } },
        { id: 'end', type: 'end' },
      ],
      edges: [
        { from: 'start', to: 's' },
        { from: 's', to: 'end' },
      ],
    })
  for (const outputSchema of [
    { type: 'object', unknownKeyword: true },
    { type: 'array', items: [{ type: 'string' }] },
    { type: 'string', pattern: '(' },
  ]) {
    const result = compile(base(outputSchema))
    assert.equal(result.ok, false, `期望拒绝：${JSON.stringify(outputSchema)}`)
    assert.ok(result.violations.some((item) => item.code === 'CONFIG_INVALID'), JSON.stringify(result.violations))
  }
})

test('结构错误：重复节点 / 重复边 / 自环 / 无 end / start 数量 / 表达式未知算子', () => {
  const cases = [
    {
      def: flowDef({
        id: 'dup-node',
        nodes: [
          { id: 'start', type: 'start' },
          { id: 'a', type: 'code', config: { expr: { literal: 1 } } },
          { id: 'a', type: 'code', config: { expr: { literal: 2 } } },
          { id: 'end', type: 'end' },
        ],
        edges: [
          { from: 'start', to: 'a' },
          { from: 'a', to: 'end' },
        ],
      }),
      code: 'DUP_NODE_ID',
    },
    {
      def: flowDef({
        id: 'dup-edge',
        nodes: [
          { id: 'start', type: 'start' },
          { id: 'a', type: 'code', config: { expr: { literal: 1 } } },
          { id: 'end', type: 'end' },
        ],
        edges: [
          { from: 'start', to: 'a' },
          { from: 'start', to: 'a' },
          { from: 'a', to: 'end' },
        ],
      }),
      code: 'DUP_EDGE',
    },
    {
      def: flowDef({
        id: 'self-loop',
        nodes: [
          { id: 'start', type: 'start' },
          { id: 'a', type: 'code', config: { expr: { literal: 1 } } },
          { id: 'end', type: 'end' },
        ],
        edges: [
          { from: 'start', to: 'a' },
          { from: 'a', to: 'a' },
          { from: 'a', to: 'end' },
        ],
      }),
      code: 'EDGE_SELF_LOOP',
    },
    {
      def: flowDef({
        id: 'no-end',
        nodes: [
          { id: 'start', type: 'start' },
          { id: 'a', type: 'code', config: { expr: { literal: 1 } } },
        ],
        edges: [{ from: 'start', to: 'a' }],
      }),
      code: 'NO_END',
    },
    {
      def: flowDef({
        id: 'two-starts',
        nodes: [
          { id: 'start1', type: 'start' },
          { id: 'start2', type: 'start' },
          { id: 'end', type: 'end' },
        ],
        edges: [{ from: 'start1', to: 'end' }],
      }),
      code: 'START_COUNT',
    },
    {
      def: flowDef({
        id: 'bad-op',
        nodes: [
          { id: 'start', type: 'start' },
          { id: 'a', type: 'code', config: { expr: { no_such_op: 1 } } },
          { id: 'end', type: 'end' },
        ],
        edges: [
          { from: 'start', to: 'a' },
          { from: 'a', to: 'end' },
        ],
      }),
      code: 'EXPR_UNKNOWN_OP',
    },
  ]
  for (const item of cases) {
    const result = compile(item.def)
    assert.equal(result.ok, false, `期望 ${item.def.id} 编译失败`)
    assert.ok(
      result.violations.some((violation) => violation.code === item.code),
      `${item.def.id} 期望 ${item.code}，实际 ${JSON.stringify(result.violations)}`,
    )
  }
})

test('validateFlowDefinition 失败时抛 FlowError（details.violations 全量）', () => {
  const dsl = readExample('invalid-cycle.flow.json')
  assert.throws(
    () => validateFlowDefinition(dsl, { sourcePath: 'fixture.json' }),
    (error) => {
      assert.equal(error.name, 'FlowError')
      assert.equal(error.details.source, 'fixture.json')
      assert.ok(error.details.violations.length >= 3)
      assert.ok(error.details.errors.every((item) => typeof item.path === 'string' && typeof item.message === 'string'))
      return true
    },
  )
})
