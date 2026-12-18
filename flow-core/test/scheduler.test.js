/**
 * 调度器纯函数用例：拓扑序稳定 / 环检测 / 就绪与跳过判定 / join 语义。
 */

import test from 'node:test'
import assert from 'node:assert/strict'

import {
  analyzeFlow,
  computeResolution,
  compareNodes,
  orderKey,
  initialNodeStates,
  initialEdgeStates,
  edgeKey,
  NODE_STATUS,
  EDGE_STATUS,
} from '../index.js'

/** 构造最小图（不经 DSL 校验，直接测调度纯函数）。 */
function graphOf(nodes, edges) {
  return analyzeFlow({ nodes, edges })
}

const linear = () =>
  graphOf(
    [
      { id: 'start', type: 'start' },
      { id: 'a', type: 'code' },
      { id: 'b', type: 'code' },
      { id: 'end', type: 'end' },
    ],
    [
      { from: 'start', to: 'a' },
      { from: 'a', to: 'b' },
      { from: 'b', to: 'end' },
    ],
  )

test('拓扑序稳定：线性图按定义顺序输出，重复分析结果一致', () => {
  const first = linear()
  const second = linear()
  assert.deepEqual(first.topologicalOrder, ['start', 'a', 'b', 'end'])
  assert.deepEqual(first.topologicalOrder, second.topologicalOrder)
  assert.deepEqual(first.outEdges.get('start').map((edge) => edge.to), ['a'])
  assert.deepEqual(first.inEdges.get('end').map((edge) => edge.from), ['b'])
})

test('排序键：定义顺序优先，同序号按 id 字典序 tie-break', () => {
  assert.deepEqual(orderKey({ index: 2, id: 'b' }), [2, 'b'])
  assert.ok(compareNodes({ index: 1, id: 'z' }, { index: 2, id: 'a' }) < 0)
  assert.ok(compareNodes({ index: 1, id: 'a' }, { index: 1, id: 'b' }) < 0)
  assert.equal(compareNodes({ index: 1, id: 'a' }, { index: 1, id: 'a' }), 0)
})

test('环检测：analyzeFlow 抛 E_FLOW_CYCLE 并给出参与节点', () => {
  assert.throws(
    () =>
      graphOf(
        [
          { id: 'start', type: 'start' },
          { id: 'a', type: 'code' },
          { id: 'b', type: 'code' },
          { id: 'end', type: 'end' },
        ],
        [
          { from: 'start', to: 'a' },
          { from: 'a', to: 'b' },
          { from: 'b', to: 'a' },
          { from: 'b', to: 'end' },
        ],
      ),
    (error) => {
      assert.equal(error.code, 'E_FLOW_CYCLE')
      assert.deepEqual(error.details.nodes.sort(), ['a', 'b'])
      return true
    },
  )
})

test('初始状态：全部 pending / 边全部 pending', () => {
  const graph = linear()
  const nodes = initialNodeStates(graph)
  const edges = initialEdgeStates(graph)
  assert.equal(nodes.size, 4)
  assert.ok([...nodes.values()].every((state) => state.status === 'pending'))
  assert.equal(edges.size, 3)
  assert.ok([...edges.values()].every((status) => status === EDGE_STATUS.PENDING))
})

test('computeResolution：初始只有 start 就绪；边未解析时下游不就绪', () => {
  const graph = linear()
  const nodes = initialNodeStates(graph)
  const edges = initialEdgeStates(graph)
  const { readyIds, skips } = computeResolution(graph, nodes, edges)
  assert.deepEqual(readyIds, ['start'])
  assert.deepEqual(skips, [])

  // 标记 start→a 已选中后，a 就绪
  edges.set(edgeKey({ from: 'start', to: 'a' }), EDGE_STATUS.TAKEN)
  nodes.get('start').status = NODE_STATUS.SUCCEEDED
  const second = computeResolution(graph, nodes, edges)
  assert.deepEqual(second.readyIds, ['a'])
})

test('OR 合并：多入边普通节点仅一条 taken 即就绪；全 not_taken → skipped', () => {
  const graph = graphOf(
    [
      { id: 'start', type: 'start' },
      { id: 'a', type: 'code' },
      { id: 'b', type: 'code' },
      { id: 'merge', type: 'code' },
      { id: 'end', type: 'end' },
    ],
    [
      { from: 'start', to: 'a' },
      { from: 'start', to: 'b' },
      { from: 'a', to: 'merge' },
      { from: 'b', to: 'merge' },
      { from: 'merge', to: 'end' },
    ],
  )
  const nodes = initialNodeStates(graph)
  const edges = initialEdgeStates(graph)
  nodes.get('start').status = NODE_STATUS.SUCCEEDED
  edges.set(edgeKey({ from: 'start', to: 'a' }), EDGE_STATUS.TAKEN)
  edges.set(edgeKey({ from: 'start', to: 'b' }), EDGE_STATUS.TAKEN)
  nodes.get('a').status = NODE_STATUS.SUCCEEDED
  edges.set(edgeKey({ from: 'a', to: 'merge' }), EDGE_STATUS.TAKEN)
  nodes.get('b').status = NODE_STATUS.SUCCEEDED
  edges.set(edgeKey({ from: 'b', to: 'merge' }), EDGE_STATUS.NOT_TAKEN)
  const resolution = computeResolution(graph, nodes, edges)
  assert.ok(resolution.readyIds.includes('merge'))

  // 两条入边都 not_taken → merge 进入跳过集合（并级联 end）
  edges.set(edgeKey({ from: 'a', to: 'merge' }), EDGE_STATUS.NOT_TAKEN)
  const skipped = computeResolution(graph, nodes, edges)
  assert.ok(skipped.skips.includes('merge'))
  assert.ok(skipped.readyIds.length === 0)
})

test('join(all)：只有一条入边 taken 时不就绪（等待全部）', () => {
  const graph = graphOf(
    [
      { id: 'start', type: 'start' },
      { id: 'a', type: 'code' },
      { id: 'b', type: 'code' },
      { id: 'merge', type: 'join' },
      { id: 'end', type: 'end' },
    ],
    [
      { from: 'start', to: 'a' },
      { from: 'start', to: 'b' },
      { from: 'a', to: 'merge' },
      { from: 'b', to: 'merge' },
      { from: 'merge', to: 'end' },
    ],
  )
  const nodes = initialNodeStates(graph)
  const edges = initialEdgeStates(graph)
  nodes.get('start').status = NODE_STATUS.SUCCEEDED
  nodes.get('a').status = NODE_STATUS.SUCCEEDED
  edges.set(edgeKey({ from: 'start', to: 'a' }), EDGE_STATUS.TAKEN)
  edges.set(edgeKey({ from: 'start', to: 'b' }), EDGE_STATUS.TAKEN)
  edges.set(edgeKey({ from: 'a', to: 'merge' }), EDGE_STATUS.TAKEN)
  // b 仍 pending → merge 的 b 入边 pending → merge 未解析，不就绪
  const resolution = computeResolution(graph, nodes, edges)
  assert.ok(!resolution.readyIds.includes('merge'))
  assert.ok(resolution.readyIds.includes('b'))

  nodes.get('b').status = NODE_STATUS.SUCCEEDED
  edges.set(edgeKey({ from: 'b', to: 'merge' }), EDGE_STATUS.TAKEN)
  const readyAll = computeResolution(graph, nodes, edges)
  assert.ok(readyAll.readyIds.includes('merge'))
})
