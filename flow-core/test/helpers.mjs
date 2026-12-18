/**
 * 测试夹具（helpers）：
 * - `runFlow`：编译 + 创建引擎 + 执行，返回 {result, engine, journal, compiled}
 * - 流程构造器：线性 / 分支 / join / 条件
 * - 内存 journal / 虚拟时钟 / 假执行器
 */

import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'

import {
  FlowEngine,
  FakeSessionExecutor,
  VirtualClock,
  createMemoryJournal,
  validateFlowDefinition,
} from '../index.js'

/** 读示例流程。 */
export function readExample(name) {
  return JSON.parse(fs.readFileSync(new URL(`../examples/${name}`, import.meta.url), 'utf8'))
}

/** 临时目录（t.after 里清理）。 */
export function tempDir(prefix = 'flow-core-test-') {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix))
}

/** 清理目录。 */
export function cleanup(dir) {
  try {
    fs.rmSync(dir, { recursive: true, force: true })
  } catch {
    /* 尽力而为 */
  }
}

/** 简单流程定义包装。 */
export function flowDef({ id = 'test-flow', variables = {}, budgets, defaults, nodes, edges }) {
  return {
    id,
    title: id,
    dslVersion: '0.1',
    variables,
    ...(budgets ? { budgets } : {}),
    ...(defaults ? { defaults } : {}),
    nodes,
    edges,
  }
}

/** session 节点构造器。 */
export function sessionNode(id, extra = {}) {
  return {
    id,
    type: 'session',
    title: extra.title ?? id,
    config: { executor: 'default', ...(extra.config ?? {}) },
    io: {
      inputs: extra.inputs ?? {},
      outputs: extra.outputs ?? {},
      setVariables: extra.setVariables ?? {},
    },
  }
}

/** 线性 3 节点 session 链：start → n1 → n2 → n3 → end。 */
export function linearSessionFlow({ count = 3, outputKey = 'out' } = {}) {
  /** @type {any[]} */
  const nodes = [{ id: 'start', type: 'start', title: 'start' }]
  for (let index = 1; index <= count; index += 1) {
    nodes.push(sessionNode(`n${index}`, { outputs: { [outputKey]: '@result' } }))
  }
  const last = `n${count}`
  nodes.push({
    id: 'end',
    type: 'end',
    title: 'end',
    config: { value: { obj: { final: `@nodes.${last}.outputs.${outputKey}`, lastNode: last } } },
  })
  /** @type {any[]} */
  const edges = [{ from: 'start', to: 'n1' }]
  for (let index = 1; index < count; index += 1) {
    edges.push({ from: `n${index}`, to: `n${index + 1}` })
  }
  edges.push({ from: last, to: 'end' })
  return flowDef({ id: 'linear-session', nodes, edges })
}

/** 条件分支流程：start → check → [true 分支 b1 / false 分支 b2] → end。 */
export function branchFlow({ test }) {
  return flowDef({
    id: 'branch-flow',
    variables: { x: 1 },
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      {
        id: 'check',
        type: 'condition',
        title: 'check',
        config: { test },
      },
      sessionNode('b1', { outputs: { out: '@result' } }),
      sessionNode('b2', { outputs: { out: '@result' } }),
      {
        id: 'end',
        type: 'end',
        title: 'end',
        config: { value: { obj: { branch: { if: ['@nodes.check.output.result', 'b1', 'b2'] } } } },
      },
    ],
    edges: [
      { from: 'start', to: 'check' },
      { from: 'check', to: 'b1', when: '@nodes.check.output.result' },
      { from: 'check', to: 'b2', when: { not: '@nodes.check.output.result' } },
      { from: 'b1', to: 'end' },
      { from: 'b2', to: 'end' },
    ],
  })
}

/** 并行 + all-join 流程：start → p1/p2 → join → end。 */
export function parallelJoinFlow() {
  return flowDef({
    id: 'parallel-join',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('p1', { outputs: { out: '@result' } }),
      sessionNode('p2', { outputs: { out: '@result' } }),
      { id: 'merge', type: 'join', title: 'merge', config: { mode: 'all' }, io: { inputs: { left: '@nodes.p1.outputs.out', right: '@nodes.p2.outputs.out' } } },
      { id: 'end', type: 'end', title: 'end', config: { value: { obj: { joined: '@nodes.merge.output.joined' } } } },
    ],
    edges: [
      { from: 'start', to: 'p1' },
      { from: 'start', to: 'p2' },
      { from: 'p1', to: 'merge' },
      { from: 'p2', to: 'merge' },
      { from: 'merge', to: 'end' },
    ],
  })
}

/**
 * 编译 + 执行一个流程。
 * @param {any} def 原始 DSL
 * @param {{
 *   executor?: any, clock?: any, variables?: object, journal?: any, runId?: string,
 *   hooks?: object, engineOptions?: object, engine?: any, signal?: AbortSignal,
 * }} [options]
 */
export async function runFlow(def, options = {}) {
  const { flow, graph } = validateFlowDefinition(def)
  const clock = options.clock ?? new VirtualClock(0)
  const executor = options.executor ?? new FakeSessionExecutor()
  const engine =
    options.engine ??
    new FlowEngine({
      executors: { default: executor, session: executor },
      clock,
      ...(options.engineOptions ?? {}),
    })
  const journal = options.journal ?? createMemoryJournal({ runId: options.runId ?? 'mem-run' })
  const result = await engine.run(
    { flow, graph, rawDsl: def },
    {
      ...(options.runId !== undefined ? { runId: options.runId } : {}),
      ...(options.variables !== undefined ? { variables: options.variables } : {}),
      journal,
      ...(options.hooks !== undefined ? { hooks: options.hooks } : {}),
      ...(options.signal !== undefined ? { signal: options.signal } : {}),
      ...(options.executorContext !== undefined ? { executorContext: options.executorContext } : {}),
    },
  )
  return { result, engine, journal, compiled: { flow, graph } }
}

/** 事件类型序列。 */
export function eventTypes(result) {
  return result.events.map((event) => event.type)
}

/** 某节点的事件序列。 */
export function nodeEventTypes(result, nodeId) {
  return result.events.filter((event) => event.nodeId === nodeId).map((event) => event.type)
}
