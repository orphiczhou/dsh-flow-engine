/**
 * 事件总线：run / node 生命周期事件（与 journal 事件同名同形，一份真源两种消费）。
 *
 * 设计意图（为 DSH 集成留 hook）：
 * - 引擎内所有状态变化先经 EventBus 广播，再被 Journal / CLI / 未来的 Web 面板订阅；
 * - 事件类型对齐 `docs/04-架构设计.md` §5.1（run/*、node/*、var/*、edge/*）；
 * - 事件 envelope 固定为 `{ type, ts, runId, nodeId?, payload }`，payload 为 JSON 安全值。
 */

// URE T-U02：URE P0 新事件名从 `event-names.js` 取（单一真源；journal.js 的账本事件名常量表同样取自那里——
// 本文件不得引用账本事件名常量表，见 test/m1-perm.test.js [A48.1] HB-1 结构断言）。
import { URE_P0_EVENT, URE_CYCLE_EVENT } from './event-names.js'

/** 引擎事件类型闭集（= journal event 常量；预留事件不在此列，因 MVP 不发出）。 */
export const EVENT_TYPE = Object.freeze({
  RUN_CREATED: 'run/created',
  RUN_STARTED: 'run/started',
  RUN_RESUMED: 'run/resumed',
  RUN_ENDED: 'run/ended',
  VAR_INIT: 'var/init',
  VAR_SET: 'var/set',
  NODE_START: 'node/start',
  NODE_SPAWNED: 'node/spawned',
  NODE_ADOPTED: 'node/adopted',
  NODE_SETTLED: 'node/settled',
  NODE_RETRY: 'node/retry',
  EDGE_SELECTED: 'edge/selected',
  EXPR_ERROR: 'expr/error',
  BUDGET_EXCEEDED: 'budget/exceeded',
  // —— URE P0（T-U02）：总线订阅面预登记——名字直接取 `src/event-names.js`（单一真源，不在本文件手抄第二份）；
  //    本表只服务订阅者可读性，不参与写侧闭集校验（写侧闭集唯一真源 = journal.js `EVENT_CLS`）——
  PLAN_OPENED: URE_P0_EVENT.PLAN_OPENED,
  PLAN_CLOSED: URE_P0_EVENT.PLAN_CLOSED,
  GATE_REQUESTED: URE_P0_EVENT.GATE_REQUESTED,
  GATE_WAITING: URE_P0_EVENT.GATE_WAITING,
  GATE_PRESENTED: URE_P0_EVENT.GATE_PRESENTED,
  GATE_APPLIED: URE_P0_EVENT.GATE_APPLIED,
  GATE_EXPIRED: URE_P0_EVENT.GATE_EXPIRED,
  GATE_STRAY: URE_P0_EVENT.GATE_STRAY,
  GATE_AMEND_REJECTED: URE_P0_EVENT.GATE_AMEND_REJECTED,
  INTERRUPT_ACCEPTED: URE_P0_EVENT.INTERRUPT_ACCEPTED,
  INTERRUPT_REJECTED: URE_P0_EVENT.INTERRUPT_REJECTED,
  CANCEL_REQUESTED: URE_P0_EVENT.CANCEL_REQUESTED,
  CANCEL_PROPAGATED: URE_P0_EVENT.CANCEL_PROPAGATED,
  CANCEL_ACK: URE_P0_EVENT.CANCEL_ACK,
  PATH_ENDED: URE_P0_EVENT.PATH_ENDED,
  LATE_RESULT_DROPPED: URE_P0_EVENT.LATE_RESULT_DROPPED,
  SCOPE_CHECK: URE_P0_EVENT.SCOPE_CHECK,
  VERIFY_STARTED: URE_P0_EVENT.VERIFY_STARTED,
  VERIFY_RESULT: URE_P0_EVENT.VERIFY_RESULT,
  ARTIFACT_WRITTEN: URE_P0_EVENT.ARTIFACT_WRITTEN,
  ARTIFACT_READ: URE_P0_EVENT.ARTIFACT_READ,
  TOOL_REJECTED: URE_P0_EVENT.TOOL_REJECTED,
  WRITE_REJECTED: URE_P0_EVENT.WRITE_REJECTED,
  DAG_RUN_REJECTED: URE_P0_EVENT.DAG_RUN_REJECTED,
  // —— PR-04（D-14）：cycle/* 总线订阅面（单一真源同上；仅 dag 面回边 run 发出）——
  CYCLE_REARM: URE_CYCLE_EVENT.CYCLE_REARM,
  CYCLE_EXIT: URE_CYCLE_EVENT.CYCLE_EXIT,
})

/** @typedef {{ type: string, ts: number, runId: string, nodeId?: string, payload: Record<string, unknown> }} FlowEvent */

/**
 * 同步事件总线：订阅者异常不会污染引擎主流程（记录到 subscriberErrors，便于诊断）。
 */
export class EventBus {
  /** @param {{ now?: () => number }} [options] 事件时间戳来源（默认 0：由引擎显式传 ts，保持可注入） */
  constructor(options = {}) {
    this.now = options.now ?? (() => 0)
    /** @type {Map<string, Set<(event: FlowEvent) => void>>} */
    this.handlers = new Map()
    /** @type {Set<(event: FlowEvent) => void>} */
    this.anyHandlers = new Set()
    /** @type {FlowEvent[]} */
    this.buffer = []
    /** @type {Array<{ type: string, message: string }>} */
    this.subscriberErrors = []
    this.capture = true
  }

  /**
   * 订阅某类事件；返回取消订阅函数。`*` 表示全部。
   * @param {string} type
   * @param {(event: FlowEvent) => void} handler
   * @returns {() => void}
   */
  on(type, handler) {
    if (type === '*') {
      this.anyHandlers.add(handler)
      return () => this.anyHandlers.delete(handler)
    }
    if (!this.handlers.has(type)) this.handlers.set(type, new Set())
    this.handlers.get(type).add(handler)
    return () => this.handlers.get(type)?.delete(handler)
  }

  /**
   * 订阅全部事件。
   * @param {(event: FlowEvent) => void} handler
   * @returns {() => void}
   */
  onAny(handler) {
    return this.on('*', handler)
  }

  /**
   * 广播事件；返回 envelope。
   * @param {string} type
   * @param {{ runId: string, nodeId?: string, payload?: Record<string, unknown>, ts?: number }} envelope
   * @returns {FlowEvent}
   */
  emit(type, envelope) {
    /** @type {FlowEvent} */
    const event = {
      type,
      ts: envelope.ts ?? this.now(),
      runId: envelope.runId,
      ...(envelope.nodeId === undefined ? {} : { nodeId: envelope.nodeId }),
      payload: envelope.payload ?? {},
    }
    if (this.capture) this.buffer.push(event)
    const fanout = (/** @type {(event: FlowEvent) => void} */ handler) => {
      try {
        handler(event)
      } catch (err) {
        this.subscriberErrors.push({ type, message: /** @type {Error} */ (err)?.message ?? String(err) })
      }
    }
    for (const handler of this.handlers.get(type) ?? []) fanout(handler)
    for (const handler of this.anyHandlers) fanout(handler)
    return event
  }

  /** 取出并清空已捕获事件。 @returns {FlowEvent[]} */
  drain() {
    const events = this.buffer
    this.buffer = []
    return events
  }

  /** 事件类型序列（测试断言用）。 @returns {string[]} */
  types() {
    return this.buffer.map((event) => event.type)
  }
}
