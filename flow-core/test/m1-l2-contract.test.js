/**
 * M1/T2 · A66：L2 graphPatch 契约（D13：M1 只保契约与校验，不实现执行）。
 *
 * 依据：docs/04 §3.10（五条硬规则）、docs/08 v1.4 D13 / FR-4.3、docs/11 T2 A66。
 * 断言：
 *   - 合法 patch（addNode/addEdge）通过校验；
 *   - 未知/禁止 op（removeNode/updateNode/…）被拒（append-only）；
 *   - baseGraphHash 与当前 graphHash 不一致被拒（防并发改图）；
 *   - **执行入口不存在**：applyGraphPatch 一律抛 E_L2_NOT_IMPLEMENTED（负向）。
 */

import test from 'node:test'
import assert from 'node:assert/strict'

import { GRAPH_PATCH_OPS, validateGraphPatch, assertGraphPatch, applyGraphPatch } from '../index.js'

const HASH = 'sha256:test-graph-hash'

function validPatch() {
  return {
    patchId: 'P-001',
    baseGraphHash: HASH,
    reason: 'fanout over 2 items',
    by: { kind: 'node', nodeId: 'fanout' },
    ops: [
      { op: 'addNode', node: { id: 'item_1', type: 'session', title: 'item_1' } },
      { op: 'addEdge', from: 'fanout', to: 'item_1' },
    ],
  }
}

test('[A66] graphPatch 契约：合法 patch（addNode/addEdge）通过校验', () => {
  assert.deepEqual([...GRAPH_PATCH_OPS], ['addNode', 'addEdge'])
  const result = validateGraphPatch(validPatch(), { graphHash: HASH })
  assert.equal(result.ok, true, JSON.stringify(result.violations))
  assert.equal(assertGraphPatch(validPatch(), { graphHash: HASH }), true)
})

test('[A66] graphPatch 拒绝 append-only 之外的 op（removeNode/updateNode/未知）', () => {
  for (const op of [{ op: 'removeNode', nodeId: 'x' }, { op: 'updateNode', nodeId: 'x' }, { op: 'rename', from: 'a', to: 'b' }]) {
    const patch = { ...validPatch(), ops: [op] }
    const result = validateGraphPatch(patch)
    assert.equal(result.ok, false, `op=${op.op} 应被拒绝`)
    assert.ok(result.violations.some((violation) => violation.path === 'ops[0].op'), 'violation 应定位到 ops[0].op')
  }
})

test('[A66] graphPatch 拒绝 baseGraphHash 与当前 graphHash 不一致（防并发改图）', () => {
  const result = validateGraphPatch(validPatch(), { graphHash: 'sha256:another' })
  assert.equal(result.ok, false)
  assert.ok(result.violations.some((violation) => violation.path === 'baseGraphHash'))
})

test('[A66] graphPatch 拒绝结构缺失（patchId/ops/addNode.node.id/addEdge.from）', () => {
  const result = validateGraphPatch({ baseGraphHash: HASH, ops: [{ op: 'addNode', node: { type: 'session' } }, { op: 'addEdge', from: '', to: 'x' }] })
  assert.equal(result.ok, false)
  const paths = result.violations.map((violation) => violation.path)
  assert.ok(paths.includes('patchId'))
  assert.ok(paths.includes('ops[0].node.id'))
  assert.ok(paths.includes('ops[1].from'))
})

test('[A66] 执行入口不存在：applyGraphPatch 一律 E_L2_NOT_IMPLEMENTED（D13 负向）', () => {
  assert.throws(
    () => applyGraphPatch(),
    (error) => {
      assert.equal(error.code, 'E_L2_NOT_IMPLEMENTED')
      assert.match(error.message, /M1 不实现/)
      return true
    },
  )
})
