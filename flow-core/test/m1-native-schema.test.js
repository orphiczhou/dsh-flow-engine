/**
 * M1/T2 · A41：nativeSchema 双保险（内核直连也拒非法 schema）+ nativeSchema 投影。
 *
 * 依据：docs/04 §18-D2、docs/08 v1.4 §7.1 ②、docs/11 T2。
 * 关键点：
 *   - 编译期 hit 非白名单 keyword → E_DSL_INVALID / violation code NATIVE_SCHEMA_UNSUPPORTED
 *     （含 nodeId/path/keyword），**零会话创建**（不把 DSL 错误伪装成执行失败）；
 *   - 合法 schema 编译后 nodes[].nativeSchema 存在（双 schema 并存，§18-D2）。
 */

import test from 'node:test'
import assert from 'node:assert/strict'

import { validateFlowDefinition, projectNativeSchema } from '../index.js'
import { linearSessionFlow } from './helpers.mjs'

/** 构造"一个 session 节点带 outputSchema"的流程。 */
function flowWithOutputSchema(schema) {
  const flow = linearSessionFlow({ count: 1 })
  flow.nodes[1].config.outputSchema = schema
  return flow
}

const UNSUPPORTED_NATIVE_ONLY = [
  ['minLength', { type: 'object', properties: { text: { type: 'string', minLength: 1 } } }],
  ['minimum', { type: 'object', properties: { score: { type: 'number', minimum: 0 } } }],
  ['maximum', { type: 'object', properties: { score: { type: 'number', maximum: 10 } } }],
  ['minItems', { type: 'object', properties: { tags: { type: 'array', minItems: 1, items: { type: 'string' } } } }],
  ['pattern', { type: 'object', properties: { code: { type: 'string', pattern: '^[a-z]+$' } } }],
]

// 这些 keyword 连 flow-core fullSchema 子集都不支持（§7.2），会在更早的 validateSchemaShape 处拒绝；
// 无论哪道门先拒，都必须 fail-closed 且不进入执行（A41 的"内核直连也拒"语义）。
const UNSUPPORTED_FULLSCHEMA_TOO = [
  ['format', { type: 'object', properties: { at: { type: 'string', format: 'date-time' } } }],
  ['$ref', { type: 'object', properties: { x: { $ref: '#/defs/x' } } }],
  ['allOf', { allOf: [{ type: 'object' }] }],
  ['anyOf', { anyOf: [{ type: 'object' }] }],
]

for (const [keyword, schema] of UNSUPPORTED_NATIVE_ONLY) {
  test(`[A41] 内核编译拒绝非白名单 keyword：${keyword}（NATIVE_SCHEMA_UNSUPPORTED）`, () => {
    assert.throws(
      () => validateFlowDefinition(flowWithOutputSchema(schema)),
      (error) => {
        assert.equal(error.code, 'NATIVE_SCHEMA_UNSUPPORTED', `应抛 NATIVE_SCHEMA_UNSUPPORTED，实际 ${error.code}`)
        const violations = error.details?.violations ?? []
        const hit = violations.find((violation) => violation.keyword === keyword)
        assert.ok(hit, `violations 应包含 keyword=${keyword}：${JSON.stringify(violations)}`)
        assert.equal(hit.code, 'NATIVE_SCHEMA_UNSUPPORTED')
        assert.ok(typeof hit.nodeId === 'string' && hit.nodeId !== '', 'violation 必须带 nodeId')
        assert.ok(hit.path.includes('outputSchema'), `violation 必须带路径：${hit.path}`)
        return true
      },
    )
  })
}

for (const [keyword, schema] of UNSUPPORTED_FULLSCHEMA_TOO) {
  test(`[A41] 内核编译拒绝 fullSchema 也不支持的 keyword：${keyword}（fail-closed）`, () => {
    assert.throws(
      () => validateFlowDefinition(flowWithOutputSchema(schema)),
      (error) => {
        const violations = error.details?.violations ?? []
        assert.ok(violations.length > 0, '必须有 violations（一次列全）')
        assert.ok(
          violations.some((violation) => String(violation.path ?? '').includes(keyword) || String(violation.message ?? '').includes(keyword)),
          `violations 应定位到 ${keyword}：${JSON.stringify(violations)}`,
        )
        return true
      },
    )
  })
}

test('[A41] 合法嵌套 schema（properties/items/enum/additionalProperties）可编译，且产出 nativeSchema', () => {
  // 注：oneOf 在 DSH 原生白名单内，但 flow-core 的 fullSchema 子集（§7.2）尚未支持 oneOf
  // → outputSchema 需同时满足两者，故正例不用 oneOf（能力缺口登记在 evidence/m1/T2/README.md）。
  const schema = {
    type: 'object',
    required: ['text', 'mode'],
    additionalProperties: false,
    properties: {
      text: { type: 'string', description: '正文' },
      mode: { type: 'string', enum: ['fast', 'slow'] },
      tags: { type: 'array', items: { type: 'string' } },
      nested: { type: 'object', properties: { score: { type: 'number' } } },
    },
  }
  const { flow } = validateFlowDefinition(flowWithOutputSchema(schema))
  const node = flow.nodes.find((item) => item.id === 'n1')
  assert.ok(node.nativeSchema, '合法 schema 编译后应有 nativeSchema（双 schema 并存）')
  assert.deepEqual(node.nativeSchema, schema, 'nativeSchema 与 fullSchema 一致（无被剔除关键字）')
})

test('[A41] projectNativeSchema：含非法 keyword 时返回 violations 且投影剔除该 keyword', () => {
  const full = { type: 'object', properties: { text: { type: 'string', minLength: 2 } } }
  const { nativeSchema, violations } = projectNativeSchema(full, { nodeId: 'n1', path: 'nodes[0].outputSchema' })
  assert.equal(violations.length, 1)
  assert.equal(violations[0].keyword, 'minLength')
  assert.equal(violations[0].code, 'NATIVE_SCHEMA_UNSUPPORTED')
  assert.equal(violations[0].nodeId, 'n1')
  assert.deepEqual(nativeSchema, { type: 'object', properties: { text: { type: 'string' } } })
})
