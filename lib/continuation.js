/**
 * flow_send 续接入口（M1.2 T-4；docs/11 §15.2 / 台账 §8.5 CR-2026-11-13-02）。
 *
 * 纯函数化实现，零 DSH import、零副作用（不写 journal / 不改 run 终态 / 不改 gate·permTier）。
 * 由 `lib/tools.js` 的 `flow_send` 工具装载时注入 `subagents` / `sessionQuery` 服务后调用；
 * 本文件只做「授权校验 → 发送 → 轮询 → 抽取返回」，可离线单测。
 *
 * 宿主续接原语（Lead 已核实）：
 *   `subagents.sendMessage(senderAgent, targetSessionId, content, { signal })`
 *   content = `[{ type: 'text', text }]`；目标是 flow 节点子会话（header.parentSession === 发起 run 的会话，
 *   且宿主 descriptor mode==='continuable'）→ 发送后若目标非驻留会冷恢复并开始新一轮。
 *
 * 授权（fail-closed，全部在发送前执行）：
 *   1. callerAgent 必须存在（工具调用方 exec.agent）；
 *   2. 目标 sessionId 必须来自本 run journal 的 `node/spawned`（由工具层解析后传入，本文件不读盘）；
 *   3. `readSession(sessionId).header.parentSession === callerSessionId`（直接父会话才允许续接；
 *      跨会话/兄弟/root 代发一律拒）；
 *   4. `readSession().live === true` → E_SESSION_BUSY（避免双驱动）。
 *
 * 行为：发送前快照最后一条 `turn/end` 签名（数量 + 末条 seq/id）为 baseline；`sendMessage` 成功
 * （返回 messageId）后轮询 `readSession` 直到出现新的 `turn/end`；超时 `waitMs`（缺省 60000，
 * 钳制 [1000, 300000]）→ `E_CONTINUE_TIMEOUT`（消息已投递，如实返回 messageId）。
 *
 * 错误码（插件层，复用现有口径，不登记 flow-core errors.js）：
 *   E_SESSION_UNAVAILABLE（exec.agent 缺失 / sendMessage·readSession 不可用 / readSession 形状非法）
 *   E_INVALID_ARGUMENT（sessionId 空 / message 空）
 *   E_PERM_DENIED（parentSession 不匹配）
 *   E_SESSION_BUSY（live=true）
 *   E_CONTINUE_TIMEOUT（轮询超时）
 *   E_RUN_CANCELLED（调用方 signal 中止）
 */

/** 缺省续接等待上限（ms）。 */
export const DEFAULT_WAIT_MS = 60_000
/** waitMs 钳制下限（ms）。 */
export const MIN_WAIT_MS = 1_000
/** waitMs 钳制上限（ms）。 */
export const MAX_WAIT_MS = 300_000
/** 轮询间隔缺省（ms）。 */
export const DEFAULT_POLL_INTERVAL_MS = 100
/** message 长度上限（字符数；对抗复核 E 项新增——防超大 payload 直通 sendMessage）。 */
export const MAX_MESSAGE_CHARS = 256 * 1024

/** 失败结果形状（与 tools.js errorResult 对齐；不抛异常，便于工具层直接映射）。 */
function fail(code, message, details = {}) {
  return { ok: false, error: { code, message, ...details } }
}

/** 把任意抛出值渲染成可读文本（不信任 error 形状）。URE/T-U20-P 复用导出（tools.js resolveCallerLineage）。 */
export function renderThrown(error) {
  try {
    if (error && typeof error === 'object' && typeof error.message === 'string') return error.message
    return String(error)
  } catch {
    return '[unrenderable thrown value]'
  }
}

/**
 * 归一化 `waitMs`：缺省 60000；有限数字钳制到 [1000, 300000]；非数字回退缺省（防御，不抛）。
 * @param {any} value
 * @returns {number}
 */
export function normalizeWaitMs(value) {
  if (typeof value !== 'number' || !Number.isFinite(value)) return DEFAULT_WAIT_MS
  return Math.min(MAX_WAIT_MS, Math.max(MIN_WAIT_MS, Math.trunc(value)))
}

/** journal 记录字段兼容：flow-core 用 run/event，builtin 历史格式用 runId/type。 */
function entryEvent(entry) {
  return entry?.event ?? entry?.type
}

/**
 * 从 journal entries 解析某节点某 attempt 的 `node/spawned` sessionId（纯函数、只读）。
 * 规则：只认 `event==='node/spawned'` 且 `payload.nodeId===nodeId`；`attempt` 为正整数时精确匹配，
 * 否则取该节点 `payload.attempt` 最大（最新）的一条。无匹配/无 sessionId → undefined。
 *
 * @param {object[]} entries journal 记录数组（已由调用方经完整性校验）
 * @param {{ nodeId: string, attempt?: number }} options
 * @returns {{ sessionId: string, attempt: number } | undefined}
 */
export function findSpawnedSessionId(entries, { nodeId, attempt }) {
  if (!Array.isArray(entries)) return undefined
  if (typeof nodeId !== 'string' || nodeId === '') return undefined
  const exactAttempt = Number.isInteger(attempt) && attempt > 0 ? attempt : undefined
  let best
  for (const entry of entries) {
    if (!entry || typeof entry !== 'object' || entryEvent(entry) !== 'node/spawned') continue
    const payload = entry.payload
    if (!payload || typeof payload !== 'object' || payload.nodeId !== nodeId) continue
    const spawnedAttempt = Number.isInteger(payload.attempt) ? payload.attempt : 0
    if (typeof payload.sessionId !== 'string' || payload.sessionId === '') continue
    if (exactAttempt !== undefined) {
      if (spawnedAttempt === exactAttempt) return { sessionId: payload.sessionId, attempt: spawnedAttempt }
      continue
    }
    if (best === undefined || spawnedAttempt > best.attempt) best = { sessionId: payload.sessionId, attempt: spawnedAttempt }
  }
  return best
}

/**
 * 从 readSession 返回值取会话 header（双键容错：`header` / `session`；回退事件流 `type:'session'`）。
 * 与 lib/session-executor.js#snapshotHeader 同口径（本文件不自造第二套读取逻辑，仅局部镜像）。
 */
export function snapshotHeader(snapshot, events) {
  for (const candidate of [snapshot?.header, snapshot?.session]) {
    if (candidate && typeof candidate === 'object' && !Array.isArray(candidate)) return candidate
  }
  return events.find((event) => event && typeof event === 'object' && event.type === 'session') ?? undefined
}

/** 最后一条 `turn/end`（无则 undefined）。与 session-executor.js#lastTurnEnd 同口径。 */
export function lastTurnEnd(events) {
  if (!Array.isArray(events)) return undefined
  for (let index = events.length - 1; index >= 0; index -= 1) {
    const event = events[index]
    if (event && typeof event === 'object' && event.type === 'turn/end') return event
  }
  return undefined
}

/** turn/end 的 reason.kind（防御 reason 为字符串的旧形状）。 */
export function turnEndKind(event) {
  const reason = event?.data?.reason
  if (typeof reason === 'string') return reason
  return reason && typeof reason === 'object' && typeof reason.kind === 'string' ? reason.kind : undefined
}

/**
 * 取最后一条**含 text 块**的 assistant/message 的文本（逐字拼接，不 trim 改写）。
 * 与 adopt 同口径（末条 completed turn 的末条 assistant text；冷恢复轮无结构化 schema）。
 */
export function lastAssistantText(events) {
  if (!Array.isArray(events)) return undefined
  for (let index = events.length - 1; index >= 0; index -= 1) {
    const event = events[index]
    if (!event || typeof event !== 'object' || event.type !== 'assistant/message') continue
    const content = event?.data?.message?.content ?? event?.message?.content ?? event?.data?.content
    if (!Array.isArray(content)) continue
    const text = content
      .filter((block) => block && typeof block === 'object' && block.type === 'text' && typeof block.text === 'string')
      .map((block) => block.text)
      .join('\n')
    if (text.trim() !== '') return text
  }
  return undefined
}

/**
 * `turn/end` 基线签名：`<数量>:<末条 seq|id|data.turn>`；无 turn/end → null。
 * 用于「出现新的 turn/end（数量或末条 id 变化）」判定。
 */
export function turnEndSignature(events) {
  if (!Array.isArray(events)) return null
  let count = 0
  let lastId = null
  for (const event of events) {
    if (!event || typeof event !== 'object' || event.type !== 'turn/end') continue
    count += 1
    const id = event.seq ?? event.id ?? event.data?.turn ?? null
    if (id !== null && id !== undefined) lastId = id
  }
  if (count === 0) return null
  return `${count}:${String(lastId)}`
}

/** 缺省 sleep（真实定时器；测试注入即时 sleep 以加速超时负例）。 */
function defaultSleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

/**
 * 创建 `flow_send` 续接执行器（纯函数工厂，便于离线单测注入假 subagents/sessionQuery/时钟）。
 *
 * @param {{
 *   subagents: any,                    // ctx.subagents（需 sendMessage）
 *   sessionQuery: any,                 // ctx.sessionQuery（需 readSession）
 *   now?: () => number,                // 时钟注入（测试用；缺省 Date.now）
 *   sleep?: (ms: number) => Promise<void>,  // 轮询间隔注入（测试用）
 *   pollIntervalMs?: number,           // 轮询间隔（缺省 100ms）
 *   log?: (message: string) => void,
 * }} options
 */
export function createFlowSend({
  subagents,
  sessionQuery,
  now = () => Date.now(),
  sleep = defaultSleep,
  pollIntervalMs = DEFAULT_POLL_INTERVAL_MS,
  log = () => {},
} = {}) {
  const clockNow = typeof now === 'function' ? now : () => Date.now()
  const doSleep = typeof sleep === 'function' ? sleep : defaultSleep
  const intervalMs = Number.isFinite(pollIntervalMs) && pollIntervalMs > 0 ? Math.trunc(pollIntervalMs) : DEFAULT_POLL_INTERVAL_MS

  /**
   * 执行一次续接。
   * @param {{
   *   runId: string, nodeId: string, attempt?: number, message: string, waitMs?: number,
   *   callerAgent: any, callerSessionId: string, sessionId: string, signal?: AbortSignal,
   * }} request
   * @returns {Promise<{ok:true, runId, nodeId, attempt, sessionId, messageId, stopReason, output} | {ok:false, error:{code,message,details?}}>}
   */
  return async function flowSend({
    runId,
    nodeId,
    attempt,
    message,
    waitMs,
    callerAgent,
    callerSessionId,
    sessionId,
    signal,
  } = {}) {
    // 1. 身份：callerAgent 必须存在（工具调用方会话）。
    if (!callerAgent || typeof callerAgent !== 'object' || typeof callerAgent.session !== 'object') {
      return fail('E_SESSION_UNAVAILABLE', 'flow_send requires a calling agent (exec.agent with .session is undefined)', { runId, nodeId })
    }
    const caller = typeof callerSessionId === 'string' && callerSessionId !== '' ? callerSessionId : callerAgent.session?.id
    if (typeof caller !== 'string' || caller === '') {
      return fail('E_SESSION_UNAVAILABLE', 'flow_send requires exec.agent.session.id', { runId, nodeId })
    }
    if (typeof sessionId !== 'string' || sessionId === '') {
      return fail('E_INVALID_ARGUMENT', 'flow_send: no spawned session to continue (journal node/spawned missing)', { runId, nodeId, attempt })
    }
    if (typeof message !== 'string' || message.trim() === '') {
      return fail('E_INVALID_ARGUMENT', 'flow_send.message must be a non-empty string', { runId, nodeId })
    }
    if (message.length > MAX_MESSAGE_CHARS) {
      return fail('E_INVALID_ARGUMENT', `flow_send.message too large (${message.length} chars > ${MAX_MESSAGE_CHARS})`, {
        runId,
        nodeId,
        maxMessageChars: MAX_MESSAGE_CHARS,
      })
    }
    // 依赖形状防御（fail-closed：sendMessage/readSession 缺失 → 不可续接）。
    if (!subagents || typeof subagents.sendMessage !== 'function') {
      return fail('E_SESSION_UNAVAILABLE', 'host subagents.sendMessage is unavailable', { runId, nodeId })
    }
    if (!sessionQuery || typeof sessionQuery.readSession !== 'function') {
      return fail('E_SESSION_UNAVAILABLE', 'host sessionQuery.readSession is unavailable', { runId, nodeId })
    }

    const wait = normalizeWaitMs(waitMs)

    // 2. 读基线快照 + header.parentSession 授权 + live 检查。
    let snapshot
    try {
      snapshot = await sessionQuery.readSession(sessionId)
    } catch (error) {
      return fail('E_SESSION_UNAVAILABLE', `readSession(${sessionId}) failed: ${renderThrown(error)}`, { runId, nodeId, sessionId })
    }
    if (!snapshot || typeof snapshot !== 'object') {
      return fail('E_SESSION_UNAVAILABLE', `readSession(${sessionId}) returned invalid shape`, { runId, nodeId, sessionId })
    }
    const baselineEvents = Array.isArray(snapshot.events) ? snapshot.events : []
    const header = snapshotHeader(snapshot, baselineEvents)

    // 3. 目标必须属于本 run 且直接父会话 === 调用方（跨会话/兄弟/root 代发一律拒）。
    const parentSession = header?.parentSession
    if (parentSession !== caller) {
      return fail(
        'E_PERM_DENIED',
        `target session ${sessionId} parentSession (${String(parentSession)}) !== caller session (${String(caller)}); cross-session relay rejected`,
        { runId, nodeId, sessionId, callerSessionId: caller, parentSession: parentSession ?? null },
      )
    }

    // 4. live=true（仍在跑）→ 拒 E_SESSION_BUSY（避免双驱动）。
    if (snapshot.live === true) {
      return fail('E_SESSION_BUSY', `target session ${sessionId} is still running (live=true); refusing to dual-drive`, {
        runId,
        nodeId,
        sessionId,
      })
    }

    // 5. 基线 turn/end 签名（发送前快照）+ 基线末条 turn/end 的事件下标（output 只从其后抽取，
    //    防止「新 turn 无 assistant text 时回读旧 turn 文本」的串台——对抗复核 H 项）。
    const baselineSignature = turnEndSignature(baselineEvents)
    let baselineTurnEndIndex = -1
    for (let index = baselineEvents.length - 1; index >= 0; index -= 1) {
      if (baselineEvents[index]?.type === 'turn/end') {
        baselineTurnEndIndex = index
        break
      }
    }

    // 6. 发送（content = [{type:'text',text}]）。
    let messageId
    try {
      messageId = await subagents.sendMessage(callerAgent, sessionId, [{ type: 'text', text: message }], { signal })
    } catch (error) {
      return fail('E_SESSION_UNAVAILABLE', `sendMessage to ${sessionId} failed: ${renderThrown(error)}`, {
        runId,
        nodeId,
        sessionId,
      })
    }

    // 7. 轮询 readSession 直到出现新的 turn/end；超时 → E_CONTINUE_TIMEOUT（消息已投递）。
    const deadline = clockNow() + wait
    for (;;) {
      if (signal?.aborted === true) {
        return fail('E_RUN_CANCELLED', 'flow_send cancelled while waiting for continuation turn', {
          runId,
          nodeId,
          sessionId,
          messageId: messageId ?? null,
          delivered: messageId !== undefined && messageId !== null,
        })
      }

      let current
      try {
        current = await sessionQuery.readSession(sessionId)
      } catch (error) {
        // 读失败视为瞬态：继续轮询到 deadline（持久失败最终会以 E_CONTINUE_TIMEOUT 收口）。
        log(`flow_send ${runId}/${nodeId}: readSession(${sessionId}) transient error: ${renderThrown(error)}`)
        current = undefined
      }

      if (current && typeof current === 'object') {
        const events = Array.isArray(current.events) ? current.events : []
        const signature = turnEndSignature(events)
        if (signature !== baselineSignature) {
          const stopReason = turnEndKind(lastTurnEnd(events)) ?? 'completed'
          // 只取基线之后的 assistant text（防串台）；且只在新 turn 以 completed 收口时作为 output
          // （非 completed 的半成品文本不充当结果——对抗复核 H 项）。
          const tail = baselineTurnEndIndex >= 0 ? events.slice(baselineTurnEndIndex + 1) : events
          const output = stopReason === 'completed' ? lastAssistantText(tail) ?? null : null
          return {
            ok: true,
            runId,
            nodeId,
            attempt,
            sessionId,
            messageId: messageId ?? null,
            stopReason,
            output,
          }
        }
      }

      if (clockNow() >= deadline) {
        return fail(
          'E_CONTINUE_TIMEOUT',
          `no new turn/end observed within waitMs=${wait}ms; message was delivered (messageId=${String(messageId)})`,
          { runId, nodeId, attempt, sessionId, messageId: messageId ?? null, waitMs: wait, delivered: true },
        )
      }
      await doSleep(intervalMs)
    }
  }
}
