/**
 * M1/T6-fix（2026-11-11 真机 R-m1-05 P0）· judge 合成 outputSchema 的 DSH 原生子集形状守卫。
 *
 * 真机缺陷（证据 evidence/m1/realmachine/r-m1-05-20261111.json）：
 *   judge 节点在真实宿主 `startActivation` 阶段即失败：
 *   `unsupported JSON schema: schema.properties.choice.enum requires type or oneOf`
 *   → 旧 `synthesizeJudgeOutputSchema()` 的 `choice` 只有 `{enum}` 没有 `type`；
 *     DSH `@deepseek-ai/dsh-tools/lib/types/json-schema.js` 要求含 enum/const 的节点
 *     必须带 type 或 oneOf → **任何 judge 节点真机都无法启动**（离线 252 全绿但覆盖缺口）。
 *
 * 本文件锁定修复与防线：
 *   1. choice 合成按闭集标量类型补 `type`；混合标量闭集用 `oneOf:[{type,const},…]`；
 *   2. `collectNativeShapeViolations`（内核镜像 DSH 形状规则）对合成结果零违规；
 *   3. DSL 自带 outputSchema 若违反形状规则（enum 无 type / oneOf 单项 / required 越界等）
 *      → 编译期 `NATIVE_SCHEMA_UNSUPPORTED` fail-closed（不等到真机才炸）。
 */

import test from 'node:test'
import assert from 'node:assert/strict'

import {
  assertNativeSchema,
  collectNativeShapeViolations,
  compile,
  projectNativeSchema,
  synthesizeJudgeOutputSchema,
  validateFlowDefinition,
} from '../index.js'
import { linearSessionFlow } from './helpers.mjs'

/** 内核 DSL 形态 judge flow（最小可编译图：start → judge → end）。 */
function kernelJudgeFlow(judgeConfig = {}) {
  return {
    id: 'judge-shape-flow',
    dslVersion: '0.1',
    variables: {},
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      {
        id: 'j',
        type: 'judge',
        title: 'j',
        config: {
          prompt: '请判定。',
          rubric: ['自洽'],
          choices: [0, 1],
          onInvalid: 'fallback',
          fallbackVar: 'judgeFallback',
          ...judgeConfig,
        },
        io: { inputs: {}, outputs: {}, setVariables: { verdict: '@result' } },
      },
      { id: 'end', type: 'end', title: 'end', config: { value: { obj: {} } } },
    ],
    edges: [
      { from: 'start', to: 'j' },
      { from: 'j', to: 'end' },
    ],
  }
}

/** 构造"一个 session 节点带 outputSchema"的流程（复用 helpers 线性夹具）。 */
function flowWithOutputSchema(schema) {
  const flow = linearSessionFlow({ count: 1 })
  flow.nodes[1].config.outputSchema = schema
  return flow
}

// ===================== 正例：judge 合成 schema 通过 DSH 形状规则 =====================

test('[A45.6] judge 数值 choices：合成 choice 带 type=number + enum，DSH 形状零违规（真机 R-m1-05 P0 回归）', () => {
  const compiled = compile(kernelJudgeFlow({ choices: [0, 0.5, 1] }))
  assert.equal(compiled.ok, true, JSON.stringify(compiled.violations))
  const node = compiled.flow.nodes.find((item) => item.id === 'j')
  // fullSchema：choice 必须带 type（fullSchema 含 minimum/maximum 供引擎 G4）
  assert.deepEqual(node.config.outputSchema.properties.choice, { type: 'number', enum: [0, 0.5, 1] })
  assert.equal(node.config.outputSchema.properties.confidence.minimum, 0)
  assert.equal(node.config.outputSchema.properties.confidence.maximum, 1)
  // nativeSchema：minimum/maximum 被剥离，choice 的 type 保留
  assert.deepEqual(node.nativeSchema.properties.choice, { type: 'number', enum: [0, 0.5, 1] })
  assert.deepEqual(node.nativeSchema.properties.confidence, { type: 'number' })
  // 关键回归锚：合成 schema 必须零形状违规（旧实现 {enum} 会命中 requires type or oneOf）
  assert.deepEqual(
    collectNativeShapeViolations(node.nativeSchema),
    [],
    `合成 nativeSchema 必须满足 DSH 原生子集：${JSON.stringify(node.nativeSchema)}`,
  )
  assert.equal(assertNativeSchema(node.nativeSchema), true)
})

test('[A45.6] judge labels 字符串闭集：合成 choice 带 type=string', () => {
  const schema = synthesizeJudgeOutputSchema({ labels: ['pass', 'fail', 'needs_fix'] })
  assert.deepEqual(schema.properties.choice, { type: 'string', enum: ['pass', 'fail', 'needs_fix'] })
  assert.deepEqual(collectNativeShapeViolations(schema), [])
  // fullSchema 的 confidence.minimum/maximum 由投影剥离后才可交 DSH；对 nativeSchema 断言合法。
  const native = projectNativeSchema(schema).nativeSchema
  assert.deepEqual(collectNativeShapeViolations(native), [])
  assert.equal(assertNativeSchema(native), true)
})

test('[A45.6] judge boolean choices：合成 choice 带 type=boolean', () => {
  const schema = synthesizeJudgeOutputSchema({ choices: [true, false] })
  assert.deepEqual(schema.properties.choice, { type: 'boolean', enum: [true, false] })
  assert.deepEqual(collectNativeShapeViolations(schema), [])
})

test('[A45.6] judge 混合标量闭集（choices 允许 string|number|boolean）：oneOf ≥2 且每项带 type+const', () => {
  const schema = synthesizeJudgeOutputSchema({ choices: [0, 'yes', true] })
  const choice = schema.properties.choice
  assert.equal(choice.enum, undefined, '混合标量闭集不能用 enum（DSH enum 只接受单一标量类型）')
  assert.ok(Array.isArray(choice.oneOf), '混合标量闭集必须用 oneOf')
  assert.equal(choice.oneOf.length, 3)
  assert.deepEqual(choice.oneOf, [
    { type: 'number', const: 0 },
    { type: 'string', const: 'yes' },
    { type: 'boolean', const: true },
  ])
  assert.deepEqual(collectNativeShapeViolations(schema), [])
  const native = projectNativeSchema(schema).nativeSchema
  assert.deepEqual(collectNativeShapeViolations(native), [])
  assert.equal(assertNativeSchema(native), true)
})

// ===================== 负例：DSH 形状规则编译期 fail-closed =====================

test('[A45.6] 负例：DSL outputSchema 中 enum 无 type → 编译期 NATIVE_SCHEMA_UNSUPPORTED（keyword=shape）', () => {
  assert.throws(
    () =>
      validateFlowDefinition(
        flowWithOutputSchema({ type: 'object', properties: { mode: { enum: ['fast', 'slow'] } } }),
      ),
    (error) => {
      assert.equal(error.code, 'NATIVE_SCHEMA_UNSUPPORTED')
      const violations = error.details?.violations ?? []
      const hit = violations.find((violation) => violation.keyword === 'shape')
      assert.ok(hit, `violations 应含 keyword=shape：${JSON.stringify(violations)}`)
      assert.ok(String(hit.path).includes('properties.mode.enum'), `shape violation 定位到 enum 路径：${hit.path}`)
      return true
    },
  )
})

test('[A45.6] 负例：oneOf 只有 1 项 → 形状违规；修正为 ≥2 项后合法', () => {
  const bad = { oneOf: [{ type: 'object', properties: {} }] }
  const badViolations = collectNativeShapeViolations(bad)
  assert.ok(badViolations.some((violation) => violation.path.endsWith('.oneOf')), JSON.stringify(badViolations))
  assert.throws(() => assertNativeSchema(bad), /不符合 DSH 原生结构化输出子集/)

  const good = {
    oneOf: [
      { type: 'object', properties: { kind: { type: 'string' } }, required: ['kind'] },
      { type: 'object', properties: { kind: { type: 'number' } }, required: ['kind'] },
    ],
  }
  assert.deepEqual(collectNativeShapeViolations(good), [])
})

test('[A45.6] 负例：enum 用于 object 类型 / required 名字不在 properties → 形状违规', () => {
  const enumOnObject = collectNativeShapeViolations({ type: 'object', enum: [{ a: 1 }] })
  assert.ok(
    enumOnObject.some((violation) => violation.path.endsWith('.enum')),
    JSON.stringify(enumOnObject),
  )
  const requiredMissing = collectNativeShapeViolations({
    type: 'object',
    properties: { a: { type: 'string' } },
    required: ['b'],
  })
  assert.ok(
    requiredMissing.some((violation) => violation.path.endsWith('.required')),
    JSON.stringify(requiredMissing),
  )
})

test('[A45.6] projectNativeSchema：形状违规进 violations（与 keyword 白名单违规并列）', () => {
  const { violations } = projectNativeSchema({ type: 'object', properties: { mode: { enum: ['a'] } } })
  assert.ok(
    violations.some((violation) => violation.keyword === 'shape'),
    JSON.stringify(violations),
  )
  assert.ok(
    violations.every((violation) => violation.code === 'NATIVE_SCHEMA_UNSUPPORTED'),
    JSON.stringify(violations),
  )
})
