/**
 * PR-04（D-14）有环 DAG 回边测试共享夹具。
 *
 * 命名刻意不带 `.test.js` 后缀——`node --test test/*.test.js` 不拾取本文件，
 * 只被 ure-tc1..tc4 用例 import（沿用 helpers.mjs / m1-helpers.mjs 的既有模式，不改既有文件）。
 *
 * 提供：
 * - `DAG_OPTIONS`：dag 面编译选项（单一真源）；
 * - `cycleFlowDef`：标准 3 节点环 start→a→b→c→end + c→a 回边（可配 maxTraversals/backWhen/boundaryWhen）；
 * - `cycleExecutor`：FakeSessionExecutor——a 每轮写 round 变量（varWrites 终值锚点）；
 * - `dagHarness`：dag 面 run/resume 收口（engineFace:'dag' 贯穿 run/resume，resume 用账本面还原）。
 */

import {
  FakeSessionExecutor,
  FlowEngine,
  VirtualClock,
  createMemoryJournal,
  validateFlowDefinition,
} from '../index.js'
import { flowDef, sessionNode } from './helpers.mjs'

export const DAG_OPTIONS = { engineFace: 'dag' }

/** 编译期拒绝断言辅助：compile() 收集 violations（不抛），断言含指定 code。 */
export function violationOf(result, code) {
  return result.violations.filter((item) => item.code === code)
}

/**
 * 标准 3 节点环流程：start → a → b → c → end，回边 c → a。
 * @param {{ id?: string, maxTraversals?: number, backWhen?: unknown, boundaryWhen?: unknown, budgets?: object }} [options]
 */
export function cycleFlowDef(options = {}) {
  const nodes = [
    { id: 'start', type: 'start', title: 'start' },
    sessionNode('a', { outputs: { out: '@result' }, setVariables: { round: '@result.round' } }),
    sessionNode('b', { outputs: { out: '@result' } }),
    sessionNode('c', { outputs: { out: '@result' } }),
    { id: 'end', type: 'end', title: 'end', config: { value: { literal: 'done' } } },
  ]
  const edges = [
    { from: 'start', to: 'a' },
    { from: 'a', to: 'b' },
    { from: 'b', to: 'c' },
    {
      from: 'c',
      to: 'end',
      ...(options.boundaryWhen !== undefined ? { when: options.boundaryWhen } : {}),
    },
    {
      from: 'c',
      to: 'a',
      back: true,
      maxTraversals: options.maxTraversals ?? 2,
      ...(options.backWhen !== undefined ? { when: options.backWhen } : {}),
    },
  ]
  return flowDef({
    id: options.id ?? 'pr04-cycle',
    variables: { round: 0 },
    ...(options.budgets ? { budgets: options.budgets } : {}),
    nodes,
    edges,
  })
}

/**
 * 标准环执行器：a 每轮输出 { round: attempt }（配合 a 的 setVariables → vars.round = 轮号）。
 * @param {{ behaviors?: Record<string, any>, defaultBehavior?: any }} [options]
 */
export function cycleExecutor(options = {}) {
  return new FakeSessionExecutor({
    defaultBehavior: options.defaultBehavior ?? { kind: 'ok' },
    behaviors: {
      a: (args) => ({ kind: 'ok', output: { round: args.attempt } }),
      b: (args) => ({ kind: 'ok', output: { node: 'b', round: args.attempt } }),
      c: (args) => ({ kind: 'ok', output: { node: 'c', round: args.attempt } }),
      ...(options.behaviors ?? {}),
    },
  })
}

/**
 * dag 面测试收口：validateFlowDefinition(def, {engineFace:'dag'}) 编译 + engine.run/resume 带 engineFace:'dag'。
 * @param {any} def 原始 DSL
 * @param {{ runId?: string, executor?: any, clock?: any, journal?: any, engineOptions?: object, runOptions?: object }} [options]
 */
export function dagHarness(def, options = {}) {
  const runId = options.runId ?? 'pr04-run'
  const compiled = validateFlowDefinition(def, DAG_OPTIONS)
  const clock = options.clock ?? new VirtualClock(0)
  const journal =
    options.journal ?? createMemoryJournal({ runId, recordVersion: 2, now: () => clock.now() })
  const executor = options.executor ?? cycleExecutor()
  const engine =
    options.engine ??
    new FlowEngine({ executors: { default: executor, session: executor }, clock, ...(options.engineOptions ?? {}) })
  const pack = { flow: compiled.flow, graph: compiled.graph, rawDsl: def }
  return {
    runId,
    clock,
    journal,
    engine,
    executor,
    flow: compiled.flow,
    graph: compiled.graph,
    pack,
    async run(extra = {}) {
      return engine.run(pack, {
        runId,
        journal,
        engineFace: 'dag',
        ...(options.runOptions ?? {}),
        ...extra,
      })
    },
    async resume(extra = {}) {
      return engine.resume(pack, runId, {
        journal,
        engineFace: 'dag',
        ...(options.runOptions ?? {}),
        ...extra,
      })
    },
  }
}

/** journal 记录中指定事件类型的 payload 列表（按物理序）。 */
export function cycleEventsOf(journal, event) {
  return journal
    .snapshot()
    .filter((entry) => entry.event === event)
    .map((entry) => entry.payload)
}
