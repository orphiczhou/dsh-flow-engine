/**
 * Run 注册表（URE P0 / T-U01，K-1；docs/19 §4.1、docs/18 §6「RunHandle 多槽」）。
 *
 * 把 M1/需求2 的 `activeRuns: Map<runId, entry>` 收敛为一个**门面**：
 *   - 引擎只经 `runRegistry` 读写活跃 run，不再自持第二份 Map；
 *   - 兼容观测面不变：`engine.activeRuns` 仍是那个 Map（`.size` / `.values()` / `.get()` 可用），
 *     `engine.activeRun` 仍只在「恰好 1 个活跃 run」时返回该 run 的登记，0 个或多个 → null；
 *   - `cancel(reason, runId?)` 语义不变（按 runId 精确取消 / 缺省取消全部；恰好一次 abort；首次 reason 保留）。
 *
 * 递归（T-U02 起给账本条目带 path、T-U05 等待表、T-U30 path 级取消）在**同一张表**上扩展：
 * 根 run 与子计划共享一个注册表，按 `runId` 隔离取消句柄——这就是 U-05「多根并存、取消互不串扰」。
 *
 * 单编排根（T-U20，UB-12 / `docs/18` §6「会话子树判定算法」）：每个活跃 run 另登记其**节点会话集合**
 * （`node/spawned{sessionId}` 的进程内投影；恢复/重启后由账本重建）——`isSessionInActiveRunSubtree` 只看
 * 这份引擎账本，不看模型自报。节点会话登记与引擎面无关（两面都记）；是否拦截由调用方决定。
 *
 * 审计独立性（T-U21a，U-R16a / `docs/20` §5.2-1 ②）：被审 run **不必活跃**（已收口 / 挂起 / 重启前都可以被审）——
 * `subtreeOf(sessionId, runId, { lineage, entries, spawnedEvent })` 先查活跃登记，否则用调用方给入的**账本条目**做投影
 * （`projectNodeSessions`，与 `rebuildNodeSessions` 同一投影规则）；两者都没有 → 不判为真（`source: 'none'`）。
 *
 * 纪律：零 `@deepseek-ai/*` import、零 `process.env`、零 `eval`（architecture.test.js 红线）；
 * 本文件不引用 `JOURNAL_EVENT`（HB-1 结构断言）——账本事件名由调用方（`engine.js`）给入。
 */

import { flowError, ERROR_CODES } from './errors.js'

/** 会话血缘上溯上限（调用方会话 → 父会话 → … ；超过部分不参与判定——正常链长远小于此）。 */
export const MAX_SESSION_LINEAGE = 64

/**
 * 会话血缘归一（纯函数，容错）：`lineage` 为非空数组时取其去重后的合法会话 id，否则退化为 `[sessionId]`。
 * 顺序 = 从调用方会话逐级向外（索引 0 = 调用方自身）。非法项（非字符串 / 空串）丢弃；长度截断到 `MAX_SESSION_LINEAGE`。
 * @param {unknown} sessionId
 * @param {unknown} lineage
 * @returns {string[]}
 */
export function normalizeSessionLineage(sessionId, lineage = undefined) {
  const chain = Array.isArray(lineage) && lineage.length > 0 ? lineage : [sessionId]
  /** @type {string[]} */
  const out = []
  for (const id of chain) {
    if (typeof id !== 'string' || id === '' || out.includes(id)) continue
    out.push(id)
    if (out.length >= MAX_SESSION_LINEAGE) break
  }
  return out
}

/**
 * 从账本条目投影某 run 的节点会话索引（纯函数；不依赖活跃登记——被审 run 可以是已收口 / 挂起 / 重启前的 run）。
 * 同一 sessionId 多条 `node/spawned`（接力 / 恢复）= 以最后一条为准；另记该会话的 `modelFamily` / `provider`
 * （T-U31 只落 `provider`；`modelFamily` 为 P1 预留位，缺失 = null）供审计异族比对（T-U21a）。
 * 本文件不引用引擎账本事件表（HB-1 结构断言）——事件名由 `engine.js` 给入。
 * @param {ReadonlyArray<{ event?: string, payload?: any }> | null | undefined} entries 账本条目（读侧顺序）
 * @param {string} spawnedEvent `node/spawned` 的事件名
 * @returns {Map<string, { nodeId: string | null, attempt: number | null, modelFamily: string | null, provider: string | null }>}
 */
export function projectNodeSessions(entries, spawnedEvent) {
  /** @type {Map<string, { nodeId: string | null, attempt: number | null, modelFamily: string | null, provider: string | null }>} */
  const index = new Map()
  if (!Array.isArray(entries) || typeof spawnedEvent !== 'string') return index
  for (const entry of entries) {
    if (!entry || entry.event !== spawnedEvent) continue
    const payload = entry.payload
    if (!payload || typeof payload !== 'object') continue
    const sessionId = payload.sessionId
    if (typeof sessionId !== 'string' || sessionId === '') continue
    const text = (value) => (typeof value === 'string' && value !== '' ? value : null)
    index.set(sessionId, {
      nodeId: typeof payload.nodeId === 'string' && payload.nodeId !== '' ? payload.nodeId : null,
      attempt: Number.isInteger(payload.attempt) && payload.attempt > 0 ? payload.attempt : null,
      modelFamily: text(payload.modelFamily),
      provider: text(payload.provider),
    })
  }
  return index
}

/**
 * 血缘上溯命中节点会话索引的第一环（从调用方自身逐级向外）。索引为空 / 血缘非数组 → null。
 * @param {ReadonlyMap<string, { nodeId?: string | null, attempt?: number | null }> | null | undefined} index
 * @param {string[]} chain 归一后的会话血缘（索引 0 = 调用方自身）
 * @returns {null | { sessionId: string, nodeId: string | null, attempt: number | null }}
 */
export function subtreeHitOf(index, chain) {
  if (index === undefined || index === null || !Array.isArray(chain)) return null
  for (const sessionId of chain) {
    const meta = index.get(sessionId)
    if (meta !== undefined) return { sessionId, nodeId: meta.nodeId ?? null, attempt: meta.attempt ?? null }
  }
  return null
}

/**
 * 活跃 run 的登记句柄（RunHandle 最小形态；字段集与 M1 既有 entry 完全一致——不猜新字段）。
 * @typedef {object} RunHandle
 * @property {string} runId
 * @property {AbortController} controller 该 run 的取消句柄（向节点级 AbortController 传播）
 * @property {string | undefined} reason 首次取消的原因（未取消时为 undefined）
 */

export class RunRegistry {
  constructor() {
    /** @type {Map<string, RunHandle>} 唯一事实源（引擎不得另持一份）。 */
    this.entries = new Map()
    /**
     * URE/T-U20：活跃 run 的节点会话登记（runId → Map<sessionId, { nodeId, attempt }>）。
     * 不是第二份「活跃 run 登记」——一个 runId 的节点会话随 `unregister(runId)` 一并清除；
     * 判定「会话 ∈ 活跃 run 子树」时仍以 `entries`（活跃）为准。
     * @type {Map<string, Map<string, { nodeId: string | null, attempt: number | null }>>}
     */
    this.nodeSessions = new Map()
  }

  /** 活跃 run 数。 */
  get size() {
    return this.entries.size
  }

  /** @param {string} runId */
  has(runId) {
    return this.entries.has(runId)
  }

  /** @param {string} runId @returns {RunHandle | undefined} */
  get(runId) {
    return this.entries.get(runId)
  }

  /** @returns {RunHandle[]} 全部活跃句柄（登记顺序）。 */
  list() {
    return [...this.entries.values()]
  }

  /**
   * 兼容观测面：恰好 1 个活跃 run → 该句柄；0 个或并发多个 → null（避免歧义）。
   * @returns {RunHandle | null}
   */
  sole() {
    if (this.entries.size !== 1) return null
    return this.entries.values().next().value ?? null
  }

  /**
   * 登记活跃 run。同一 runId 重复登记是引擎不变量被破坏（journal 锁保证同一 runId 不会并发进入），
   * 不静默覆盖——抛 E_RUN_INVALID_STATE。
   * @param {string} runId
   * @param {AbortController} controller
   * @returns {RunHandle}
   */
  register(runId, controller) {
    if (typeof runId !== 'string' || runId.length === 0) {
      throw flowError(ERROR_CODES.E_RUN_INVALID_STATE, 'run 注册失败：runId 必须是非空字符串', { runId: String(runId) })
    }
    if (controller === undefined || controller === null || typeof controller.abort !== 'function') {
      throw flowError(ERROR_CODES.E_RUN_INVALID_STATE, `run 注册失败：run ${runId} 缺少可用的 AbortController`, { runId })
    }
    if (this.entries.has(runId)) {
      throw flowError(ERROR_CODES.E_RUN_INVALID_STATE, `run ${runId} 已在活跃注册表中（同一 runId 不得重复登记）`, { runId })
    }
    const handle = { runId, controller, reason: undefined }
    this.entries.set(runId, handle)
    return handle
  }

  /**
   * 注销活跃 run（finally / 崩溃路径必调；只删除自己的条目，不影响其他并发 run）。
   * @param {string} runId
   * @returns {RunHandle | null} 被删除的句柄；不存在 → null
   */
  unregister(runId) {
    // URE/T-U20：节点会话登记随活跃登记一并清除——「活跃 run 的会话子树」只含本次活跃期的会话
    // （同一 runId 再起时不得把上一次活跃期的会话算进来）。无论该 runId 是否仍在活跃表中都清。
    this.nodeSessions.delete(runId)
    const handle = this.entries.get(runId)
    if (handle === undefined) return null
    this.entries.delete(runId)
    return handle
  }

  /**
   * URE/T-U20：登记「节点会话 ∈ run」（运行期 `node/spawned` 时调用；两面都登记）。
   * 同一 sessionId 重复登记 = 以最后一次为准（接力/恢复时同一会话被再次报告）。
   * @param {string} runId
   * @param {string} sessionId
   * @param {{ nodeId?: string | null, attempt?: number | null }} [meta]
   * @returns {boolean} 是否登记成功（runId / sessionId 非法 → false，不抛错：登记失败不得影响 run）
   */
  registerNodeSession(runId, sessionId, meta = {}) {
    if (typeof runId !== 'string' || runId === '') return false
    if (typeof sessionId !== 'string' || sessionId === '') return false
    let sessions = this.nodeSessions.get(runId)
    if (sessions === undefined) {
      sessions = new Map()
      this.nodeSessions.set(runId, sessions)
    }
    sessions.set(sessionId, {
      nodeId: typeof meta.nodeId === 'string' && meta.nodeId !== '' ? meta.nodeId : null,
      attempt: Number.isInteger(meta.attempt) && meta.attempt > 0 ? meta.attempt : null,
    })
    return true
  }

  /**
   * URE/T-U20：从账本重建某 run 的节点会话登记（恢复 / 重启后——`docs/18` §6「账本 `node/spawned{sessionId}` 投影，
   * 重启后由账本重建」）。**先清后建**（幂等）；只认事件名等于 `spawnedEvent` 且 `payload.sessionId` 为非空字符串的条目。
   * 本文件不引用 `JOURNAL_EVENT`（HB-1 结构断言）——事件名由 `engine.js` 给入。
   * @param {string} runId
   * @param {ReadonlyArray<{ event?: string, payload?: any }>} entries 账本条目（读侧顺序）
   * @param {string} spawnedEvent `node/spawned` 的事件名
   * @returns {number} 登记的节点会话条数
   */
  rebuildNodeSessions(runId, entries, spawnedEvent) {
    this.nodeSessions.delete(runId)
    if (!Array.isArray(entries) || typeof spawnedEvent !== 'string') return 0
    let count = 0
    for (const entry of entries) {
      if (!entry || entry.event !== spawnedEvent) continue
      const payload = entry.payload
      if (!payload || typeof payload !== 'object') continue
      if (this.registerNodeSession(runId, payload.sessionId, { nodeId: payload.nodeId, attempt: payload.attempt })) count += 1
    }
    return count
  }

  /**
   * URE/T-U20：某 run 已登记的节点会话 id（登记顺序）。
   * @param {string} runId
   * @returns {string[]}
   */
  nodeSessionsOf(runId) {
    const sessions = this.nodeSessions.get(runId)
    return sessions === undefined ? [] : [...sessions.keys()]
  }

  /**
   * URE/T-U20：血缘上溯命中某 run 节点会话集合的第一环（从调用方自身逐级向外）。
   * @param {string} runId
   * @param {string[]} chain 归一后的会话血缘（索引 0 = 调用方自身）
   * @returns {null | { sessionId: string, nodeId: string | null, attempt: number | null }}
   */
  subtreeHitInRun(runId, chain) {
    return subtreeHitOf(this.nodeSessions.get(runId), chain)
  }

  /**
   * URE/T-U21a（`docs/18` §6「会话子树判定算法」用于审计自派判定；`docs/20` §5.2-1 ②）：
   * 会话 `sessionId` 及其血缘上溯中任何一环命中 **runId** 的节点会话集合即为真。
   *   - run 活跃 → 用进程内登记（`source: 'active'`，等价 `isSessionInActiveRunSubtree`）；
   *   - run 不活跃但调用方给了该 run 的账本条目 → 由账本重建后判定（`source: 'ledger'`；**调用方负责先校验账本**——
   *     hash 链 / `entry.run` 校验在 `engine.js` 的读路径，本表不重复实现）；
   *   - 两者都没有 → 不判为真（`source: 'none'`）——审计登记侧对「无从判定」另行 fail-closed。
   * 只看引擎账本，不看模型自报。
   * @param {unknown} sessionId 调用方会话 id
   * @param {string} runId 被判定的 run
   * @param {{ lineage?: string[], entries?: ReadonlyArray<{ event?: string, payload?: any }>, spawnedEvent?: string }} [options]
   * @returns {{ inSubtree: boolean, hit: null | { sessionId: string, nodeId: string | null, attempt: number | null }, source: 'active' | 'ledger' | 'none' }}
   */
  subtreeOf(sessionId, runId, options = {}) {
    const chain = normalizeSessionLineage(sessionId, options?.lineage)
    if (this.has(runId)) {
      const activeHit = subtreeHitOf(this.nodeSessions.get(runId), chain)
      return { inSubtree: activeHit !== null, hit: activeHit, source: 'active' }
    }
    const spawnedEvent = options?.spawnedEvent
    if (Array.isArray(options?.entries) && typeof spawnedEvent === 'string') {
      const ledgerHit = subtreeHitOf(projectNodeSessions(options.entries, spawnedEvent), chain)
      return { inSubtree: ledgerHit !== null, hit: ledgerHit, source: 'ledger' }
    }
    return { inSubtree: false, hit: null, source: 'none' }
  }

  /**
   * URE/T-U20（`docs/18` §6「会话子树判定算法」，UB-12 / U-R17 共用）：
   * 调用方会话及其血缘上溯（含 subagent → subagent 的孙会话）中任何一环命中**活跃** run 的节点会话集合即为真。
   * 只看引擎账本，不看模型自报。`runId` 非活跃（未登记 / 已收口 / 挂起）→ 恒 false。
   * @param {string} sessionId 调用方会话 id
   * @param {string} runId 被判定的 run
   * @param {string[]} [lineage] 会话血缘（索引 0 = 调用方自身，逐级向外）；缺省 = 只判调用方自身
   * @returns {boolean}
   */
  isSessionInActiveRunSubtree(sessionId, runId, lineage = undefined) {
    if (!this.has(runId)) return false
    return this.subtreeHitInRun(runId, normalizeSessionLineage(sessionId, lineage)) !== null
  }

  /**
   * URE/T-U20：在**全部活跃 run** 中查找会话子树命中——取**离调用方最近的一环**（索引 0 = 调用方自身，
   * 逐级向外）；同一环命中多个 run 时取先登记者。只看活跃登记（`entries`）。
   * @param {string[]} chain 归一后的会话血缘（索引 0 = 调用方自身）
   * @returns {null | { runId: string, sessionId: string, nodeId: string | null, attempt: number | null }}
   */
  findSubtreeHit(chain) {
    if (!Array.isArray(chain) || chain.length === 0) return null
    for (const sessionId of chain) {
      for (const handle of this.list()) {
        const meta = this.nodeSessions.get(handle.runId)?.get(sessionId)
        if (meta !== undefined) return { runId: handle.runId, sessionId, nodeId: meta.nodeId, attempt: meta.attempt }
      }
    }
    return null
  }

  /**
   * 取消活跃 run（中断在跑节点）。
   * - 给定 `runId`：只取消该 run（并发 run 之间互不串扰；不存在/已结束 → false）；
   * - 缺省 `runId`：取消**当前全部**活跃 run（兼容旧单 run 语义）。
   * 恰好一次：重复 cancel 不重复 abort；reason 保留首次。
   * @param {string} [reason]
   * @param {string} [runId]
   * @returns {boolean} 是否命中至少一个活跃 run
   */
  cancel(reason = 'cancelled by caller', runId = undefined) {
    const targets =
      runId === undefined
        ? this.list()
        : [this.entries.get(runId)].filter((handle) => handle !== undefined)
    if (targets.length === 0) return false
    for (const handle of targets) {
      if (handle.reason === undefined) handle.reason = reason
      if (!handle.controller.signal.aborted) handle.controller.abort(handle.reason)
    }
    return true
  }
}
