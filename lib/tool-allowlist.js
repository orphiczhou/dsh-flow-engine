/**
 * URE/T-U28-P（P0，P-4）：节点工具白名单·插件侧（U-ADR-015 强制点②的工具面接线）。
 *
 * 三块：
 *  ① `createGuardRegistry()` —— 归属索引（R3）：`nodeSessionId → {runId, nodeId, attempt, engineFace,
 *     hasOutputSchema?}`（E2E-FIX-1/F-1：条目可补登 hasOutputSchema=true——带 outputSchema 节点的
 *     structured_output 交付通道豁免，见 `isSchemaDeliveryCall`）
 *     + 血缘边记忆 `rememberParent / parentOf`（带上限的淘汰队列：插入序 FIFO + `parentOf` 命中即 LRU 触碰，防无界增长）。与 provenance registry
 *     （`tools.js#createNodeSessionRegistry`，callerTier 语义）**分离**：两者由同一条引擎
 *     `onNodeSessionSpawned` 钩子同时喂（`spawnHookFor(face)`），本表只服务工具 guard。
 *  ② `createToolGuard({ registry, getEngine, log })`（R4–R6）—— 宿主 `ctx.tools.guard` 的 guard 函数：
 *     同步、零 I/O、**永不抛**；调用方侧归属（血缘上溯）→ 内核 `authorizeToolCall` 裁决 →
 *     非 allowed 即拒；目标侧 `tree_send{target}` 归属（U-46 旁路）；异常 fail-closed（已 positively
 *     命中归属的调用不得放行）。**本文件不复制内核拒绝表**（唯一事实源 = flow-core
 *     `src/tool-allowlist.js`）；插件里唯一的工具参数名表 = `SESSION_TARGET_ARGS`。
 *  ③ `formatToolDenial()`（R5）—— 模型可见拒绝文案（ASCII）。
 *
 * 引擎裁决契约（flow-core `engine.authorizeToolCall(runId, request)`，同步）：
 *  - request 闭集 `{ tool, callerPath?, sessionId?, lineage? }`（未知字段 → E_USAGE 抛出 → guard fail-closed 拒）；
 *  - 返回 `{ allowed, reason?, recorded?, sessionId?, nodeId? }`；拒绝可落账 `tool/rejected{tool, callerPath, reason, ...}`；
 *  - run 不活跃（挂起/已收口）→ `run-not-active`、零账本；flow 面恒放行（面隔离）。
 */

/** 朴素对象判定（本文件自持；不 import tools.js 防环）。 */
function isPlainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

/** 错误文本渲染（不抛）。 */
function renderThrown(error) {
  return error instanceof Error ? `${error.name}: ${error.message}` : String(error)
}

/**
 * R3：归属索引 + 血缘边记忆。
 * @param {{ maxEdges?: number }} [options] 边记忆淘汰上限（缺省 4096；淘汰队首 = 最久未插入也未被触碰的边）
 */
export function createGuardRegistry({ maxEdges = 4096 } = {}) {
  /** @type {Map<string, { runId: string, nodeId: string | undefined, attempt: number | undefined, engineFace: 'dag' | 'flow', hasOutputSchema?: boolean }>} */
  const entries = new Map()
  /** @type {Map<string, Set<string>>} runId → 该 run 的节点会话 id 集合（cleanup 用）。 */
  const runSessions = new Map()
  /** @type {Map<string, string>} childId → 直接父会话 id（血缘边记忆，带上限的淘汰队列）。 */
  const edges = new Map()
  /** 淘汰队列：新边入队尾；`parentOf` 命中的边挪到队尾（C11-a LRU 触碰）；超上限淘汰队首。 */
  const edgeOrder = []

  /** 引擎 spawn 钩子（同步、零 I/O；face 由入口工具给：dag_run → 'dag'，flow_run → 'flow'，flow_resume → 账本面）。 */
  function onSpawned(info, engineFace) {
    if (!isPlainObject(info)) return
    const sessionId = typeof info.sessionId === 'string' && info.sessionId.trim() !== '' ? info.sessionId.trim() : null
    const runId = typeof info.runId === 'string' && info.runId.trim() !== '' ? info.runId.trim() : null
    if (sessionId === null || runId === null) return
    // C11-b（复核 F5）：同一 sessionId 重登记到新 run —— 先把它从旧 run 的集合里剔除，
    // 否则旧 run 的 cleanup 会按集合误删新条目（跨 run sessionId 复用/接管场景）。
    const existing = entries.get(sessionId)
    if (existing !== undefined && existing.runId !== runId) {
      const oldSessions = runSessions.get(existing.runId)
      if (oldSessions !== undefined) {
        oldSessions.delete(sessionId)
        if (oldSessions.size === 0) runSessions.delete(existing.runId)
      }
    }
    entries.set(sessionId, {
      runId,
      nodeId: typeof info.nodeId === 'string' ? info.nodeId : undefined,
      attempt: Number.isSafeInteger(info.attempt) ? info.attempt : undefined,
      engineFace: engineFace === 'dag' ? 'dag' : 'flow',
      // E2E-FIX-1/F-1：钩子 info 若显式携带 hasOutputSchema === true（带 outputSchema 的节点）则登记，
      // 供 guard 对 structured_output 交付通道调用豁免（isSchemaDeliveryCall）。缺省 = 不带 schema。
      // 仅在 true 时落键（不写显式 undefined）——既有用例 deepStrictEqual 锁定条目键形状。
      ...(info.hasOutputSchema === true ? { hasOutputSchema: true } : {}),
    })
    if (!runSessions.has(runId)) runSessions.set(runId, new Set())
    runSessions.get(runId).add(sessionId)
  }

  /** sessionId → 归属条目（未命中 null）。 */
  function resolve(sessionId) {
    if (typeof sessionId !== 'string' || sessionId === '') return null
    return entries.get(sessionId) ?? null
  }

  /**
   * E2E-FIX-1/F-1：把「该节点会话带 outputSchema」补登到既有条目（执行器在 spawn 钩子建条目之后调用——
   * 内核 `onNodeSessionSpawned` 的 info 不含节点配置，钩子路径给不出该信号，由执行器按 input.outputSchema 打标）。
   * 只补登既有条目；条目不存在 → no-op 返回 false（等待真实登记，绝不凭空造归属）。
   * @returns {boolean} true = 已补登
   */
  function markSchemaDelivery(sessionId) {
    if (typeof sessionId !== 'string' || sessionId === '') return false
    const entry = entries.get(sessionId)
    if (entry === undefined) return false
    entry.hasOutputSchema = true
    return true
  }

  /** 记忆一条血缘边 child → 直接父会话（FIFO 上限，防无界增长；自环忽略）。 */
  function rememberParent(childId, parentId) {
    if (typeof childId !== 'string' || childId === '' || typeof parentId !== 'string' || parentId === '' || childId === parentId) {
      return
    }
    if (!edges.has(childId)) {
      while (edgeOrder.length >= maxEdges) {
        const oldest = edgeOrder.shift()
        if (oldest === undefined) break
        edges.delete(oldest)
      }
      edgeOrder.push(childId)
    }
    edges.set(childId, parentId)
  }

  /**
   * childId → 直接父会话 id（无记忆边 → null）。
   * C11-a（复核 F6）：命中即 **LRU 触碰**——把 childId 挪到 `edgeOrder` 队尾（已在队尾则不动）。
   * 这样「被使用中的链」（每次上溯都会碰它的边）不易被后续无关子会话的新边 FIFO 挤掉，
   * 避免活跃链深层上溯提前断裂（断裂 = 上溯失败 → 该流量不拦截，fail-open 类）。
   * `rememberParent` 的淘汰逻辑不变（仍淘汰队首）。
   */
  function parentOf(childId) {
    if (typeof childId !== 'string' || childId === '') return null
    const parent = edges.get(childId) ?? null
    if (parent !== null) {
      const index = edgeOrder.indexOf(childId)
      if (index >= 0 && index !== edgeOrder.length - 1) {
        edgeOrder.splice(index, 1)
        edgeOrder.push(childId)
      }
    }
    return parent
  }

  /**
   * run 收口时清理该 run 的条目（含其边记忆）。**传递清理**（Lead 验收 C4）：以该 run 的节点会话 id
   * 集合为起点，反复把「parent ∈ 集合」的边的 child 并入集合并删边，直到不动点——子/孙会话的边
   * 不再残留（否则 FIFO 淘汰会挤掉活跃链，且孙会话在 run 收口后仍能上溯到已清空的条目）。
   * **C7（跨 run 止步）**：闭包扩张遇到「已登记为**其它 run** 节点会话」的 child 即止——该条目、
   * 它指向父的边、以及它的后代一律不动（否则挂起 run A 收口会把借道其残留节点会话挂到 B 上的
   * B 节点会话连带删掉 → guard passthrough 逃逸）。`entries` 的删除点仅有本函数。
   * SUSPENDED 保留由调用方决定是否调用本函数（R10）。
   */
  function cleanup(runId) {
    const sessions = runSessions.get(runId)
    if (sessions === undefined) return
    const remove = new Set(sessions)
    let grew = true
    while (grew) {
      grew = false
      for (const [child, parent] of edges) {
        if (!remove.has(parent) || remove.has(child)) continue
        const childEntry = entries.get(child)
        if (childEntry !== undefined && childEntry.runId !== runId) continue // C7：跨 run 节点会话止步
        remove.add(child)
        grew = true
      }
    }
    for (const sessionId of remove) {
      entries.delete(sessionId)
      if (edges.delete(sessionId)) {
        const index = edgeOrder.indexOf(sessionId)
        if (index >= 0) edgeOrder.splice(index, 1)
      }
    }
    runSessions.delete(runId)
  }

  function size() {
    return entries.size
  }

  return { onSpawned, resolve, markSchemaDelivery, parentOf, rememberParent, cleanup, size }
}

/**
 * E2E-FIX-1/F-1：交付通道豁免判定（纯函数）。
 * 宿主（dsh-subagent captureLocalResult）对带 outputSchema 的节点会话注入 `structured_output`
 * 工具并把会话终态绑在其结构化捕获上——该调用是「结果交付通道」而非节点主动授权的工具。
 * 仅当：调用工具 === 'structured_output' 且该节点确实带 outputSchema 时豁免（guard 放行、
 * 不调内核 authorizeToolCall、不落账）。缺一不可：不带 schema 的节点调 structured_output
 * 仍按白名单拒（fail-closed 不放宽）。
 * @param {string} tool 工具名
 * @param {boolean} hasOutputSchema 登记表条目的「节点带 outputSchema」标记
 * @returns {boolean}
 */
export function isSchemaDeliveryCall(tool, hasOutputSchema) {
  return tool === 'structured_output' && hasOutputSchema === true
}

/**
 * R4-5：目标侧归属的工具参数名表（**插件里唯一的工具参数名表**，不是拒绝表——
 * 拒绝表唯一事实源在 flow-core `src/tool-allowlist.js`）。键 = 工具名，值 = 目标会话 id 所在参数名。
 */
export const SESSION_TARGET_ARGS = Object.freeze({ tree_send: 'target' })

/** 终态四值闭集（小写；与内核 run 终态语义对齐，但**不 import 内核**——本表只做清理判定）。 */
const TERMINAL_RUN_STATUSES = new Set(['succeeded', 'failed', 'completed_with_errors', 'cancelled'])

/**
 * C8：guard 条目清理判定（纯函数）。**只有确知终态才清理**：
 *  - `finalStatus`（工具路径拿到的快照 status，小写；null = 没拿到）∈ 终态四值 → false（清理）；
 *  - `finalStatus === null` 时看 `ledgerStatus`（抛异常后 best-effort 读到的引擎状态，null = 读不到）：
 *    ∈ 终态四值 → false；否则（suspended / 其它 / null）→ true（保留）；
 *  - 其余一切（suspended / 未知字符串）→ true。
 * 设计口径：**宁可保留（挂起条目调用只会被引擎以 run-not-active 拒、零账本），不可误清（条目被清后
 * 仍活着的节点会话将 guard passthrough、逃出白名单）**——fail-closed 侧。
 * @param {{ finalStatus: string | null, ledgerStatus?: string | null }} parts
 * @returns {boolean} true = 保留 guard 条目
 */
export function shouldRetainGuardEntries({ finalStatus, ledgerStatus = null } = {}) {
  if (typeof finalStatus === 'string' && TERMINAL_RUN_STATUSES.has(finalStatus)) return false
  if (finalStatus === null && typeof ledgerStatus === 'string' && TERMINAL_RUN_STATUSES.has(ledgerStatus)) return false
  return true
}

/**
 * R5：模型可见拒绝文案（ASCII）。须含 工具名、runId、reason、是否已留痕。
 * `run-not-active` / `cancel-requested` 追加等待态说明。
 * @param {{ tool: string, runId: string, reason: string, recorded?: boolean }} parts
 */
export function formatToolDenial({ tool, runId, reason, recorded }) {
  const recordedNote = recorded === true ? 'recorded in the run journal' : 'not recorded in the run journal'
  let text =
    `tool "${tool}" is not allowed for node sessions of dag run ${runId} (reason: ${reason}; ${recordedNote}): ` +
    'node sessions may only call tools granted via dag_run{grants}; ' +
    'orchestration / ask-human / external-send / cross-session tools are never granted (U-ADR-015).'
  if (reason === 'run-not-active' || reason === 'cancel-requested') {
    text += ' (the run is suspended or finished: node sessions may not act on its behalf)'
  }
  return text
}

/** fail-closed 文案（引擎缺失 / authorizeToolCall 不可用 / 抛异常；R4-4）。 */
function failClosedDenial(tool, runId) {
  return (
    `tool "${tool}" is not allowed for node sessions of dag run ${runId} (reason: authorization check failed; ` +
    'not recorded in the run journal): the tool allowlist verdict could not be obtained, so the call is denied fail-closed (U-ADR-015).'
  )
}

/** 血缘上溯环数上限（低于内核 64；与 resolveCallerLineage 同量级）。 */
const LINEAGE_MAX_HOPS = 64

/**
 * R4：宿主 guard 函数工厂。返回 `(execution) => string | undefined`（ToolGuard 契约的 string 形态）：
 *  - `undefined` = 放行（非节点会话 / flow 面条目 / 引擎裁决 allowed）；
 *  - 拒绝文案字符串 = 拒绝（宿主渲染为 `Error: ${reason}`）。
 *  - **永不抛**（R6）：所有分支 try/catch；guard 自身内部异常 → undefined（保守不拦截非归属流量）+
 *    log 一行；已命中归属后的引擎异常 → fail-closed 拒绝。
 *
 * @param {{ registry: ReturnType<typeof createGuardRegistry>, getEngine: () => any, log?: (message: string) => void }} options
 */
export function createToolGuard({ registry, getEngine, log = () => {} }) {
  /** 内核裁决（同步直委托；引擎缺失/方法缺失 → 抛给调用分支走 fail-closed）。 */
  function adjudicate(runId, request) {
    const engine = getEngine()
    if (engine === null || engine === undefined || typeof engine.authorizeToolCall !== 'function') {
      throw new Error('engine or engine.authorizeToolCall unavailable')
    }
    return engine.authorizeToolCall(runId, request)
  }

  /** 拒绝文案（reason 取 verdict，缺省 not-in-allowlist）。 */
  function denyFor(runId, tool, verdict) {
    const reason = typeof verdict?.reason === 'string' && verdict.reason !== '' ? verdict.reason : 'not-in-allowlist'
    return formatToolDenial({ tool, runId, reason, recorded: verdict?.recorded === true })
  }

  /**
   * 调用方侧解析 + 上溯（R4-2；Lead 验收 C5）。返回 `{ identity, hit }`：hit = 首个命中的归属条目
   * （可为 null），identity = `{ sessionId, lineage }`（sessionId 取不到 → identity null）。
   * 候选 0 = `session.id` 与 `header.id`（去重、非空；session.id 优先）：两个候选先各自 `resolve`，
   * 都未命中再从两个起点分别向上走（各自受 64 跳与环检测约束）；命中即返回。lineage 写实际命中的路径
   * （从命中候选起、到命中条目的 parent 链）。
   */
  function resolveCaller(execution) {
    const agent = execution?.agent
    const session = isPlainObject(agent) ? (isPlainObject(agent.session) ? agent.session : null) : null
    const header = session !== null && isPlainObject(session.header) ? session.header : null
    /** @type {string[]} 候选起点（去重、保序；candidates[0] = 报给内核的 sessionId）。 */
    const candidates = []
    for (const value of [session !== null ? session.id : null, header !== null ? header.id : null]) {
      if (typeof value === 'string' && value.trim() !== '' && !candidates.includes(value.trim())) candidates.push(value.trim())
    }
    if (candidates.length === 0) return { identity: null, hit: null, viaSelf: false }
    // header 的 parentSession 是唯一不入边记忆也能拿到的第一跳（子会话 → 节点会话，U-46 用例 7）。
    // 归属到 header.id 候选（session.id === header.id 时即同一候选）。
    const headerParent =
      header !== null && typeof header.parentSession === 'string' && header.parentSession.trim() !== ''
        ? header.parentSession.trim()
        : null
    const headerId = header !== null && typeof header.id === 'string' && header.id.trim() !== '' ? header.id.trim() : null
    // header 的 parentSession 是该会话自身的直接父（session.id 与 header.id 指同一会话；
    // header.id 缺席时归属到 session.id 候选）。
    const edgeOwner = headerId ?? candidates[0]
    let identity = { sessionId: candidates[0], lineage: [candidates[0]] }
    for (const candidate of candidates) {
      if (headerParent !== null && candidate === edgeOwner) registry.rememberParent(candidate, headerParent)
      const lineage = [candidate]
      const seen = new Set()
      let current = candidate
      for (let hops = 0; hops <= LINEAGE_MAX_HOPS; hops++) {
        if (seen.has(current)) break // 环检测
        seen.add(current)
        const entry = registry.resolve(current)
        // Lead 验收 P2③（E2E-FIX-1）：viaSelf = 调用方会话本身直接命中登记条目（hops===0）。
        // 上溯命中（节点会话派生的子/孙会话）不算——交付豁免只给带 schema 的节点会话自己。
        if (entry !== null) return { identity: { sessionId: candidates[0], lineage }, hit: entry, viaSelf: hops === 0 }
        const parent = registry.parentOf(current)
        if (parent === null) break
        lineage.push(parent)
        current = parent
      }
      if (candidate === candidates[0]) identity = { sessionId: candidates[0], lineage }
    }
    return { identity, hit: null, viaSelf: false }
  }

  function guard(execution) {
    try {
      // R4-1：工具名非非空字符串 → 不归我们管。
      const tool = execution?.name
      if (typeof tool !== 'string' || tool === '') return undefined

      // R4-2/R4-3：调用方侧归属 → 命中 dag 面条目才裁决。
      const { identity, hit, viaSelf } = resolveCaller(execution)
      if (hit !== null && hit.engineFace === 'dag') {
        // E2E-FIX-1/F-1：structured_output 交付通道豁免——宿主为带 outputSchema 的节点注入该工具
        // 承载结构化结果捕获（结果交付，非节点自主授权的工具调用）。豁免 = 放行 + 零内核调用 +
        // 零 tool/rejected；**只给带 schema 的节点会话本身**（viaSelf：调用方 sessionId 即登记条目
        // sessionId）。节点会话派生的子/孙会话调用不豁免（Lead 验收 P2③），继续走原裁决路径
        // （内核 authorizeToolCall → tool/rejected）。不带 schema / 其它工具同样不放宽（fail-closed）。
        if (viaSelf === true && isSchemaDeliveryCall(tool, hit.hasOutputSchema === true)) return undefined
        try {
          const verdict = adjudicate(hit.runId, {
            tool,
            callerPath: '/',
            sessionId: identity.sessionId,
            ...(identity.lineage.length > 1 ? { lineage: identity.lineage } : {}),
          })
          if (verdict?.allowed === true) return undefined
          return denyFor(hit.runId, tool, verdict)
        } catch (error) {
          log(`tool guard: authorizeToolCall failed for "${tool}" (dag run ${hit.runId}): ${renderThrown(error)}`)
          return failClosedDenial(tool, hit.runId)
        }
      }

      // R4-5：目标侧归属（U-46 旁路）：tree_send{target} 指向 dag 面节点会话 → 以目标 run 裁决。
      const targetArg = SESSION_TARGET_ARGS[tool]
      if (targetArg === undefined) return undefined
      const arguments_ = execution?.arguments
      const target =
        isPlainObject(arguments_) && typeof arguments_[targetArg] === 'string' && arguments_[targetArg].trim() !== ''
          ? arguments_[targetArg].trim()
          : null
      if (target === null) return undefined
      // R4-5 / Lead 验收 C6：target 自身未命中时沿 parentOf 上溯（≤64 跳、环检测）——
      // tree_send{target} 指向 dag 节点会话的子/孙会话（边记忆里有）同样按该 run 裁决。
      let targetEntry = registry.resolve(target)
      if (targetEntry === null) {
        const seen = new Set()
        let current = target
        for (let hops = 0; hops <= LINEAGE_MAX_HOPS && targetEntry === null; hops++) {
          if (seen.has(current)) break // 环检测
          seen.add(current)
          const parent = registry.parentOf(current)
          if (parent === null) break
          targetEntry = registry.resolve(parent)
          current = parent
        }
      }
      if (targetEntry === null || targetEntry.engineFace !== 'dag') return undefined
      try {
        const verdict = adjudicate(targetEntry.runId, {
          tool,
          callerPath: '/',
          ...(identity !== null
            ? {
                sessionId: identity.sessionId,
                ...(identity.lineage.length > 1 ? { lineage: identity.lineage } : {}),
              }
            : {}),
        })
        if (verdict?.allowed === true) return undefined
        return denyFor(targetEntry.runId, tool, verdict)
      } catch (error) {
        log(`tool guard: authorizeToolCall failed for "${tool}" (dag run ${targetEntry.runId}, target-side): ${renderThrown(error)}`)
        return failClosedDenial(tool, targetEntry.runId)
      }
    } catch (error) {
      // R6：guard 自身内部错误（畸形 execution 等）→ 不抛、不拦截（未命中归属的流量不得因我们自身的 bug 被拒）。
      log(`tool guard: internal error (passthrough): ${renderThrown(error)}`)
      return undefined
    }
  }

  return guard
}
