/**
 * M1/T9 并发确定性测试夹具（`test/m1-concurrency.test.js` 专用；不改既有 helpers.mjs）。
 *
 * 提供：
 * - `Deferred`：可手动 resolve/reject 的 promise（受控交错）；
 * - `ControlledExecutor`：受控执行器——按 nodeId 挂起（hold）到测试显式释放/失败，
 *   记录 start/settle/abort/dispose 与最大并发；abort 走真实 signal（A53 用）；
 * - `waitFor(predicate)`：等待引擎推进到某个可观察条件（受控交错的同步点）；
 * - 流程构造器：`parallelFlow()`（N 分支 + all-join）、`flowDef/sessionNode`；
 * - 投影/比较器：`normalizeRunState`（A51/E1）、`normalizeFoldState`（A51/E2）、
 *   `journalEntries`/`runEndedPayload`（直接读注入的 MemoryJournal）；
 * - 双序纯函数入口（从 `src/journal.js` / `src/scheduler.js` 直接 import：内核新导出面经
 *   `index.js` 对外暴露属 Phase-1 接线，测试在 Phase-0 先用源码入口，避免动 index.js 其它区域）。
 */

import {
  FlowEngine,
  JOURNAL_EVENT,
  VirtualClock,
  createMemoryJournal,
  fold,
  validateFlowDefinition,
} from '../index.js'
import {
  ORDER_CLS,
  RUN_ENDED_RANK,
  compareOrder,
  eventMultiset,
  permutationDigest,
} from '../src/journal.js'
import {
  findWriteConflicts,
  isTopologicallyOrdered,
  nodeWriteSet,
  parallelSiblings,
  topoRank,
} from '../src/scheduler.js'

export {
  ORDER_CLS,
  RUN_ENDED_RANK,
  compareOrder,
  eventMultiset,
  findWriteConflicts,
  fold,
  isTopologicallyOrdered,
  nodeWriteSet,
  parallelSiblings,
  permutationDigest,
  topoRank,
}

// ===================== 受控异步原语 =====================

/** 可手动 settle 的 promise（`settled` 标记幂等：二次 resolve/reject 忽略）。 */
export class Deferred {
  constructor() {
    this.settled = false
    this._resolve = null
    this._reject = null
    this.promise = new Promise((resolve, reject) => {
      this._resolve = resolve
      this._reject = reject
    })
    // 避免测试未及时 await 时产生 unhandledRejection（真正的等待由调用方显式 await）
    this.promise.catch(() => {})
  }

  resolve(value) {
    if (this.settled) return
    this.settled = true
    this._resolve(value)
  }

  reject(error) {
    if (this.settled) return
    this.settled = true
    this._reject(error)
  }
}

/** 轮询等待条件成立（引擎异步推进的同步点；默认 2s 超时）。 */
export async function waitFor(predicate, { timeoutMs = 2000, intervalMs = 2, label = 'waitFor' } = {}) {
  const startedAt = Date.now()
  for (;;) {
    if (predicate()) return
    if (Date.now() - startedAt > timeoutMs) throw new Error(`[T9] ${label} 超时（${timeoutMs}ms）`)
    await new Promise((resolve) => setTimeout(resolve, intervalMs))
  }
}

/** 中止错误（模拟真实会话执行器的 abort 拒绝形状）。 */
function makeAbortError(reason) {
  const error = new Error(`aborted: ${String(reason ?? '')}`)
  error.code = 'E_CANCELLED'
  return error
}

// ===================== 受控执行器 =====================

/**
 * 受控执行器（内核 `executor.run(args)` 契约）。
 *
 * `behavior(args)` 返回值：
 * - `{ hold: true }`：本次执行挂起，直到测试 `release()/fail()`（受控交错主入口）；
 * - `{ output }`：立刻成功（可选 `sessionId`/`stopReason`）；
 * - `{ error: { code, message, retryable? } }`：立刻失败；
 * - `{ throw: Error }`：立即抛出（模拟执行器异常）；
 * - 缺省：成功，output = `{ node: nodeId, attempt }`。
 *
 * 记录：`calls`（每次 run）、`startLog/settleLog`（物理起止序）、`abortLog`（节点 signal abort 次数）、
 * `disposeLog`（引擎 dispose 调用）、`maxActive`（在跑峰值，A49/A50 前缀上限断言用）。
 */
export class ControlledExecutor {
  constructor({ behavior } = {}) {
    this.behavior = behavior ?? null
    /** @type {Array<{ nodeId: string, attempt: number, at: number, signal?: AbortSignal, aborted: number, deferred: Deferred, mode: string, startedAt: number, settledAt: number | null }>} */
    this.calls = []
    this.startLog = []
    this.settleLog = []
    this.abortLog = []
    this.disposeLog = []
    this.maxActive = 0
    /** @type {Map<string, any>} 当前在跑（nodeId → call；同一节点串行重试，故 nodeId 唯一） */
    this.active = new Map()
    /** @type {Array<{ nodeId: string, attempt: number }>} */
    this.disposeCalls = []
    this._seq = 0
    /** @type {Array<() => void>} */
    this._watchers = []
  }

  _notify() {
    const watchers = this._watchers
    this._watchers = []
    for (const watcher of watchers) watcher()
  }

  /** 等待在跑数达到 n（受控交错的"全部已启动"同步点）。 */
  async waitForActive(n, options = {}) {
    return this.waitFor(() => this.active.size >= n, { ...options, label: `active>=${n}` })
  }

  async waitFor(predicate, options = {}) {
    return waitFor(predicate, options)
  }

  /** 当前某节点最近一次调用（受控释放用）。 */
  call(nodeId) {
    for (let index = this.calls.length - 1; index >= 0; index -= 1) {
      if (this.calls[index].nodeId === nodeId) return this.calls[index]
    }
    return null
  }

  /** 释放挂起中的执行（成功）。 */
  release(nodeId, outcome = {}) {
    const call = this.call(nodeId)
    if (!call) throw new Error(`[T9] release(${nodeId})：没有该节点的执行记录`)
    call.deferred.resolve(outcome)
  }

  /** 释放挂起中的执行（失败）。 */
  fail(nodeId, error) {
    const call = this.call(nodeId)
    if (!call) throw new Error(`[T9] fail(${nodeId})：没有该节点的执行记录`)
    const normalized =
      typeof error === 'string'
        ? { code: error, message: `${nodeId} failed` }
        : { code: error.code ?? 'E_SESSION_FAILED', message: error.message ?? `${nodeId} failed`, ...(error.retryable !== undefined ? { retryable: error.retryable } : {}) }
    call.deferred.resolve({ error: normalized })
  }

  /** 引擎在超时/取消路径调用（NodeHandle.dispose 的执行器侧替身）。 */
  dispose(nodeId, attempt) {
    this.disposeCalls.push({ nodeId, attempt })
    this.disposeLog.push({ nodeId, attempt })
  }

  async run(args) {
    const nodeId = args.node.id
    const attempt = args.attempt
    const at = (this._seq += 1)
    const call = {
      nodeId,
      attempt,
      at,
      signal: args.signal,
      aborted: 0,
      deferred: new Deferred(),
      mode: 'pending',
      startedAt: at,
      settledAt: null,
    }
    this.calls.push(call)
    this.active.set(nodeId, call)
    this.startLog.push({ nodeId, attempt, at })
    this.maxActive = Math.max(this.maxActive, this.active.size)
    this._notify()

    const onAbort = () => {
      call.aborted += 1
      this.abortLog.push({ nodeId, attempt })
      call.deferred.reject(makeAbortError(args.signal?.reason))
      this._notify()
    }
    if (args.signal?.aborted) onAbort()
    else args.signal?.addEventListener('abort', onAbort, { once: true })

    try {
      const behavior = this.behavior === null ? undefined : await this.behavior(args)
      if (behavior?.throw !== undefined) throw behavior.throw
      if (behavior !== undefined && behavior !== null && behavior.hold === true) {
        call.mode = 'hold'
        const released = await call.deferred.promise
        if (released?.throw !== undefined) throw released.throw
        return this._finish(call, released ?? {})
      }
      return this._finish(call, behavior ?? {})
    } finally {
      args.signal?.removeEventListener?.('abort', onAbort)
      if (this.active.get(nodeId) === call) this.active.delete(nodeId)
      call.settledAt = (this._seq += 1)
      this.settleLog.push({ nodeId, attempt, at: call.settledAt })
      this._notify()
    }
  }

  _finish(call, outcome = {}) {
    const nodeId = call.nodeId
    const attempt = call.attempt
    if (outcome.error !== undefined) {
      return {
        error: {
          code: outcome.error.code ?? 'E_SESSION_FAILED',
          message: outcome.error.message ?? `${nodeId} failed`,
          ...(outcome.error.retryable !== undefined ? { retryable: outcome.error.retryable } : {}),
        },
        sessionId: `ctl-session:${nodeId}:${attempt}`,
        stopReason: 'error',
      }
    }
    return {
      output: outcome.output !== undefined ? outcome.output : { node: nodeId, attempt },
      ...(outcome.structured !== undefined ? { structured: outcome.structured } : {}),
      sessionId: outcome.sessionId ?? `ctl-session:${nodeId}:${attempt}`,
      stopReason: outcome.stopReason ?? 'completed',
      ...(outcome.meta !== undefined ? { meta: outcome.meta } : {}),
    }
  }
}

// ===================== 流程构造器 =====================

/** 流程定义包装。 */
export function flowDef({ id = 't9-flow', variables = {}, budgets, defaults, nodes, edges }) {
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

/** session 节点构造器（title 缺省 = id，与既有 helpers 同风格）。 */
export function sessionNode(id, extra = {}) {
  return {
    id,
    type: 'session',
    title: extra.title ?? id,
    config: { executor: 'default', ...(extra.config ?? {}) },
    io: {
      inputs: extra.inputs ?? {},
      outputs: extra.outputs ?? { out: '@result' },
      setVariables: extra.setVariables ?? {},
    },
  }
}

/**
 * N 分支并行 + all-join 流程：start → p1..pN → merge(join) → end。
 * 分支默认只写 outputs（不写变量），join 聚合各分支输出；可用于 A49/A51/A55。
 *
 * @param {{ branches?: number, budgets?: object, joinSetVariables?: object, branchSetVariables?: Record<string, object>, onError?: string }} [options]
 */
export function parallelFlow(options = {}) {
  const branches = options.branches ?? 3
  const branchIds = Array.from({ length: branches }, (_, index) => `p${index + 1}`)
  /** @type {any[]} */
  const nodes = [{ id: 'start', type: 'start', title: 'start' }]
  /** @type {Record<string, unknown>} */
  const joinInputs = {}
  for (const id of branchIds) {
    nodes.push(
      sessionNode(id, {
        ...(options.branchSetVariables?.[id] ? { setVariables: options.branchSetVariables[id] } : {}),
        ...(options.onError ? { config: { onError: options.onError } } : {}),
      }),
    )
    joinInputs[id] = `@nodes.${id}.outputs.out`
  }
  nodes.push({
    id: 'merge',
    type: 'join',
    title: 'merge',
    config: { mode: 'all' },
    io: {
      inputs: joinInputs,
      outputs: { joined: '@result.joined' },
      setVariables: options.joinSetVariables ?? {},
    },
  })
  nodes.push({ id: 'end', type: 'end', title: 'end', config: { value: { obj: { joined: '@nodes.merge.outputs.joined' } } } })
  /** @type {any[]} */
  const edges = [{ from: 'start', to: 'p1' }]
  for (const id of branchIds) {
    if (id !== 'p1') edges.push({ from: 'start', to: id })
    edges.push({ from: id, to: 'merge' })
  }
  edges.push({ from: 'merge', to: 'end' })
  return flowDef({ id: `t9-parallel-${branches}`, nodes, edges, budgets: options.budgets })
}

/**
 * 新建一次 run 的受控夹具：编译 + 注入 v2 MemoryJournal（双序）+ 引擎。
 * 返回 `{ run, resume, engine, journal, compiled, flow }`。
 *
 * @param {{
 *   flow: any, executor: any, clock?: any, runId?: string, recordVersion?: 1 | 2,
 *   engineOptions?: object, journal?: any, runOptions?: object,
 * }} options
 */
export function createRunHarness(options) {
  const runId = options.runId ?? 't9-run'
  const { flow, graph } = validateFlowDefinition(options.flow)
  const clock = options.clock ?? new VirtualClock(0)
  const journal =
    options.journal ?? createMemoryJournal({ runId, recordVersion: options.recordVersion ?? 2, now: () => clock.now() })
  const engine = new FlowEngine({
    executors: { default: options.executor, session: options.executor },
    clock,
    ...(options.engineOptions ?? {}),
  })
  const compiled = { flow, graph, rawDsl: options.flow }
  return {
    runId,
    clock,
    journal,
    engine,
    compiled,
    flow,
    async run(extra = {}) {
      return engine.run(compiled, {
        runId,
        journal,
        ...(options.runOptions ?? {}),
        ...extra,
      })
    },
    async resume(extra = {}) {
      return engine.resume(compiled, runId, { journal, ...(options.runOptions ?? {}), ...extra })
    },
  }
}

// ===================== journal / 结果投影 =====================

/** 注入 MemoryJournal 的记录。 */
export function journalEntries(journal) {
  return journal.snapshot()
}

/** 指定事件类型的记录（按物理序）。 */
export function entriesOf(entries, event) {
  return entries.filter((entry) => entry.event === event)
}

/** run/ended 的 payload（缺省 null）。 */
export function runEndedPayload(entries) {
  const ended = entries.find((entry) => entry.event === JOURNAL_EVENT.RUN_ENDED)
  return ended?.payload ?? null
}

/** 某节点的物理序事件类型列表（受控交错调试用）。 */
export function nodeEvents(entries, nodeId) {
  return entries.filter((entry) => entry.payload?.nodeId === nodeId).map((entry) => entry.event)
}

/**
 * A51/E1：RunState 归一投影（深相等比较用；剔除墙钟/时长等非确定字段）。
 * 覆盖：终态/变量池/节点状态与输出/边选中/flowHash/错误码。
 */
export function normalizeRunState(result) {
  /** @type {Record<string, any>} */
  const nodes = {}
  for (const nodeId of Object.keys(result.nodes ?? {})) {
    const node = result.nodes[nodeId]
    nodes[nodeId] = {
      status: node.status,
      attempts: node.attempts,
      output: node.output ?? null,
      outputs: node.outputs ?? {},
      error: node.error ? { code: node.error.code } : null,
      sessionId: node.sessionId ?? null,
      adopted: node.adopted ?? false,
    }
  }
  return {
    status: result.status,
    variables: result.variables,
    result: result.result ?? null,
    nodes,
    edges: (result.edges ?? []).map((edge) => ({ from: edge.from, to: edge.to, selected: edge.selected === true })),
    flowHash: result.flowHash,
  }
}

/**
 * A51/E2：fold 结果归一投影（Map → 排序对象；剔除物理序/时长/墙钟字段）。
 */
export function normalizeFoldState(state) {
  /** @type {Record<string, any>} */
  const nodeStates = {}
  for (const nodeId of [...state.nodeStates.keys()].sort()) {
    const node = state.nodeStates.get(nodeId)
    nodeStates[nodeId] = {
      status: node.status,
      attempts: node.attempts ?? 0,
      output: node.output ?? null,
      outputs: node.outputs ?? {},
      error: node.error ? { code: node.error.code } : null,
      adopted: node.adopted === true,
      sessionId: node.sessionId ?? null,
    }
  }
  /** @type {Record<string, string>} */
  const edgeStates = {}
  for (const key of [...state.edgeStates.keys()].sort()) edgeStates[key] = state.edgeStates.get(key)
  /** @type {Record<string, number>} */
  const attempts = {}
  for (const nodeId of [...state.attempts.keys()].sort()) attempts[nodeId] = state.attempts.get(nodeId)
  /** @type {Record<string, string>} */
  const sessionIds = {}
  for (const nodeId of [...state.sessionIds.keys()].sort()) sessionIds[nodeId] = state.sessionIds.get(nodeId)
  return {
    runId: state.runId,
    flowId: state.flowId,
    flowHash: state.flowHash,
    variables: state.variables,
    nodeStates,
    edgeStates,
    attempts,
    sessionIds,
    interrupted: state.interrupted,
    final:
      state.final === null
        ? null
        : {
            status: state.final.status,
            result: state.final.result ?? null,
            error: state.final.error ? { code: state.final.error.code } : null,
            stats: {
              permutationDigest: state.final.stats?.permutationDigest ?? null,
              maxObservedConcurrency: state.final.stats?.maxObservedConcurrency ?? null,
            },
          },
    resumeCount: state.resumeCount,
    nodeExecutionCount: state.nodeExecutionCount,
    retryCount: state.retryCount,
  }
}

/** 事件多重集（A51/E3；与 permutationDigest 同一投影口径）。 */
export function multisetOf(entries) {
  return eventMultiset(entries)
}
