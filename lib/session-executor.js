/**
 * DSH 会话节点执行器 —— 把 flow-core 的 SessionExecutor 契约桥接到 DSH 原生会话。
 *
 * 契约（与 flow-core 对齐，见 README「引擎接口」）：
 *   executor.run(nodeSpec, input, scope) → Promise<{
 *     output?: string, structured?: object, sessionId?: string,
 *     stopReason?: string, error?: { code, message }
 *   }>
 *   executor.adopt({ node, sessionId, attempt, input, ctx })（M1/T5，ADR-015）→ Promise<{
 *     sessionId: string, output: string, stopReason: 'completed'
 *   } | null>；不满足认领条件抛 .code ∈ E_ADOPT_*（内核记 node/adopt-skipped 后回退重跑）。
 *   仅当宿主注入了含 readSession 的 sessionQuery 时才挂 adopt（缺失 → 降级重跑，不报错）。
 *
 * DSH 侧权威形状（Lead 已核实，生产代码实证：@deepseek-ai/dsh-workflow-ptc
 * lib/index.js L327-388）：
 *   subagents.startActivation({
 *     provider: 'spawn', label, delivery: 'caller', signal,
 *     cwd?, prompt: [{type:'text',text}], parent, outputSchema?, agentOptions?, maxDepth?
 *   }) → { childId, result, dispose }
 *   await run.result → { output, stopReason, structured? }
 *   await run.dispose()（finally 必须执行）
 *
 * **宿主 API（rc.3，2026-11-13 升级）**：startActivation spec 为扁平形状（provider/label/delivery/signal/prompt/parent/cwd/outputSchema/agentOptions/maxDepth 顶层）；rc.1 的 request 嵌套形状不再受支持（真机 2026-11-13 21:46 发现）。
 *
 * 设计约束（docs/04 ADR-009）：
 *   - 形状防御 + fail-closed：provider/方法缺失 → 结构化错误码，不静默降级；
 *   - parent 必须是精确的活 Agent（由 flow_* 工具 execute 的 exec.agent 捕获）；
 *   - 取消：调用方 signal 直接传给 startActivation；超时由引擎侧 AbortController 合并。
 */

const PROVIDER_FALLBACKS = ['spawn']

/** 把任意抛出值渲染成可读文本（不信任 error 形状）。 */
function renderThrown(error) {
  try {
    if (error && typeof error === 'object' && typeof error.message === 'string') return error.message
    return String(error)
  } catch {
    return '[unrenderable thrown value]'
  }
}

/** adopt 默认时间窗（ADR-015 / §18-D4：24h，防陈旧会话误认领）。 */
const DEFAULT_ADOPT_MAX_AGE_MS = 86_400_000

/**
 * T-2（M1.2 深度封口）：取 profile 深度（`subagents.resolveMaxDepth(undefined)`）。
 * 只认有限 number；函数缺失 / 抛错 / 返回非有限数 → undefined（**不影响启动**，只记录可见降级）。
 * @param {any} subagents
 * @param {(message: string) => void} log
 * @returns {number | undefined}
 */
function resolveProfileMaxDepth(subagents, log) {
  try {
    if (typeof subagents?.resolveMaxDepth === 'function') {
      const value = subagents.resolveMaxDepth(undefined)
      if (typeof value === 'number' && Number.isFinite(value)) return value
      log(`[session-executor] resolveMaxDepth() 返回非有限数（忽略）：${String(value)}`)
    }
  } catch (error) {
    log(`[session-executor] resolveMaxDepth() 抛错（忽略，不影响启动）：${renderThrown(error)}`)
  }
  return undefined
}

/**
 * 结构化输出提示尾注（2026-11-11 真机发现，T10/A36 final-tree 复跑）：
 * 传了 `outputSchema` 时宿主会注入 `structured_output` 工具，并把子会话的终态判定绑定在「是否捕获到结构化结果」上——
 * 模型若只回纯文本（不调用该工具），activation.result 的 stopReason 会被宿主强制成 "error"
 * （`dsh-subagent` `captureLocalResult`：structured 存在但 `captured()` 为空且 stopReason==='completed' → 'error'）。
 * 客户端无法改变该宿主语义，因此在**有 outputSchema** 时给子会话追加一句交付方式说明，提升结构化输出的确定性；
 * 无 outputSchema 的节点提示词保持逐字不变。
 */
const STRUCTURED_OUTPUT_HINT =
  '\n\n[交付方式] 本任务要求结构化输出：请调用 `structured_output` 工具提交最终结果（符合给定 JSON Schema）；' +
  '不要仅用纯文本作答——纯文本不会被视为结构化结果。'

/**
 * 造一个带 `.code` 的 adopt 软失败（内核按 .code ∈ 闭集识别；
 * E_ADOPT_UNREADABLE|STALE|NOT_TERMINAL|NO_OUTPUT，`E_ADOPT_SCHEMA_MISMATCH` 由内核侧判定）。
 */
function adoptFailure(code, message) {
  const error = new Error(`${code}: ${message}`)
  error.code = code
  return error
}

/** 时间戳归一化（数字 ms / ISO 字符串；无法识别 → undefined）。 */
function toEpochMs(value) {
  if (typeof value === 'number' && Number.isFinite(value)) return value
  if (typeof value === 'string' && value.trim() !== '') {
    const parsed = Date.parse(value)
    return Number.isFinite(parsed) ? parsed : undefined
  }
  return undefined
}

/**
 * 从 readSession 返回值取会话 header（双键容错）：
 * 实测 0.2.2-rc.1 `readSession` 返回 `{ session: header, inheritedEventCount, events }`，
 * docs/03 §3 记录为 `{ header, ... }`；两者都认，最后回退事件流里的 `type:'session'` 首事件。
 */
function snapshotHeader(snapshot, events) {
  for (const candidate of [snapshot?.header, snapshot?.session]) {
    if (candidate && typeof candidate === 'object' && !Array.isArray(candidate)) return candidate
  }
  return events.find((event) => event && typeof event === 'object' && event.type === 'session') ?? undefined
}

/** 最后一条 `turn/end`（终态判定用；无则 undefined）。 */
function lastTurnEnd(events) {
  for (let index = events.length - 1; index >= 0; index -= 1) {
    const event = events[index]
    if (event && typeof event === 'object' && event.type === 'turn/end') return event
  }
  return undefined
}

/** turn/end 的 reason.kind（防御 reason 为字符串的旧形状）。 */
function turnEndKind(event) {
  const reason = event?.data?.reason
  if (typeof reason === 'string') return reason
  return reason && typeof reason === 'object' && typeof reason.kind === 'string' ? reason.kind : undefined
}

/**
 * 取最后一条**含 text 块**的 assistant/message 的文本（逐字拼接，不 trim 改写）。
 * 形状防御：`data.message.content`（真实形状）、`message.content`；非 text 块/未知类型忽略。
 */
function lastAssistantText(events) {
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

/** 事件流里最早的可识别时间（header.createdAt 缺失时的时间窗回退依据）。 */
function earliestEventTime(events) {
  for (const event of events) {
    if (!event || typeof event !== 'object') continue
    const value = toEpochMs(event.time) ?? toEpochMs(event.ts)
    if (value !== undefined) return value
  }
  return undefined
}

/** 等待 promise，但调用方 signal 中止时立即 reject（不泄漏等待）。 */
function awaitWithAbort(promise, signal) {
  if (!signal) return promise
  if (signal.aborted) return Promise.reject(signal.reason ?? new Error('aborted'))
  return new Promise((resolve, reject) => {
    const onAbort = () => reject(signal.reason ?? new Error('aborted'))
    signal.addEventListener('abort', onAbort, { once: true })
    promise.then(
      (value) => {
        signal.removeEventListener('abort', onAbort)
        resolve(value)
      },
      (error) => {
        signal.removeEventListener('abort', onAbort)
        reject(error)
      },
    )
  })
}

/** 用父 Agent 判定会话是否仍可作 parent（防悬空引用，形状防御）。 */
function isLiveAgent(agent) {
  return Boolean(agent) && typeof agent === 'object' && agent.session !== undefined
}

/**
 * 子会话原始 output 归一（2026-11-11 真机 T11/A37 dry-run 发现）：
 * `subagents.startActivation().result.output` 是**assistant content blocks 数组**（最终文本 + reasoning 等），
 * 而 flow-core 执行器契约是 `output?: string`（抽取阶梯只对字符串做围栏/哨兵/text 判定；非字符串会被当作
 * 已交付的结构化 JSON 原样落变量）。不归一会导致纯文本节点的 output.var 变成 blocks 数组（reasoning 泄漏进下游提示词）。
 *
 * 规则（保守）：
 *   - `string` 原样返回；
 *   - 数组：只拼 `type:'text'` 且 `text` 为字符串的块（`\n` 连接），**剔除 reasoning/工具块**；无 text 块 → undefined（下游 NO_OUTPUT）；
 *   - 其它形状原样返回（交给抽取阶梯的 structured 级，不猜）。
 */
function normalizeSessionOutput(output) {
  if (output === undefined) return undefined
  if (typeof output === 'string') return output
  if (!Array.isArray(output)) return output
  const texts = []
  for (const block of output) {
    if (block && typeof block === 'object' && block.type === 'text' && typeof block.text === 'string') texts.push(block.text)
  }
  return texts.length > 0 ? texts.join('\n') : undefined
}

/**
 * 创建 DSH 会话执行器。
 * @param {{
 *   subagents: any,                 // ctx.subagents（必需）
 *   sessionQuery?: any,             // ctx.sessionQuery（adopt 只读会话用；缺失/无 readSession → 不挂 adopt，降级重跑）
 *   provider?: string,              // 子会话生成机制：'spawn'（缺省）| 'fork'
 *   defaultAgentOptions?: object,   // 全局缺省模型路由 {provider, model, reasoningEffort}
 *   adoptMaxAgeMs?: number,         // adopt 时间窗（缺省 24h；超窗不认领）
 *   now?: () => number,             // 时钟注入（测试用；缺省 Date.now）
 *   schemaDelivery?: {              // E2E-FIX-1/F-1/F-2 窄 facade（index.js 透传 sharedSlotContext.guardRegistry）：
 *     markSchemaDelivery?: (sessionId: string) => boolean,  // 把「节点带 outputSchema」补登进 guard 登记表条目
 *     engineFaceOf?: (sessionId: string) => 'dag' | 'flow' | null,  // 读登记表条目的面标记
 *   },
 *   log?: (message: string) => void,
 * }} options
 */
export function createSessionExecutor({
  subagents,
  sessionQuery,
  provider = 'spawn',
  defaultAgentOptions,
  adoptMaxAgeMs = DEFAULT_ADOPT_MAX_AGE_MS,
  now = () => Date.now(),
  schemaDelivery,
  log = () => {},
} = {}) {
  const resolvedProvider = typeof provider === 'string' && provider !== '' ? provider : PROVIDER_FALLBACKS[0]
  const adoptWindowMs =
    typeof adoptMaxAgeMs === 'number' && Number.isFinite(adoptMaxAgeMs) && adoptMaxAgeMs >= 0
      ? Math.trunc(adoptMaxAgeMs)
      : DEFAULT_ADOPT_MAX_AGE_MS
  const clockNow = typeof now === 'function' ? now : () => Date.now()
  // ADR-015 条件：sessionQuery 缺失 / 无 readSession → 执行器不提供 adopt → 内核按无 adopt 走重跑（降级可见，不报错）。
  const supportsAdopt = Boolean(sessionQuery) && typeof sessionQuery.readSession === 'function'

  /** @type {any} */
  const executor = {
    kind: 'dsh-session',
    provider: resolvedProvider,

    /** 能力预检：装载期 fail-closed 用（见 index.js）。 */
    check() {
      const problems = []
      if (!subagents || typeof subagents.startActivation !== 'function') {
        problems.push('subagents.startActivation is not a function')
      }
      if (typeof subagents?.getProvider === 'function' && subagents.getProvider(resolvedProvider) === undefined) {
        problems.push(`subagent provider "${resolvedProvider}" is not registered (registered: ${typeof subagents.list === 'function' ? subagents.list().join(', ') : '?'})`)
      }
      return problems
    },

    /**
     * 执行一个 session 节点（启动子会话 → 等待结果 → 释放）。
     * @param {{id:string, type:string, label?:string, config?:object}} nodeSpec
     * @param {{prompt:string, outputSchema?:object, agentOptions?:object}} input 已渲染的节点输入
     * @param {{
     *   parentAgent: any, cwd?: string, signal?: AbortSignal, runId?: string,
     *   attempt?: number, label?: string, onSpawn?: (sessionId: string) => Promise<void>|void,
     * }} scope 执行作用域
     */
    async run(nodeSpec, input, scope) {
      const parent = scope?.parentAgent
      if (!isLiveAgent(parent)) {
        return { error: { code: 'E_SESSION_UNAVAILABLE', message: 'no live parent Agent passed to executor (flow_* tool must supply exec.agent)' } }
      }
      const rawPrompt = typeof input?.prompt === 'string' ? input.prompt : ''
      if (rawPrompt.trim() === '') {
        return { error: { code: 'E_INPUT_INVALID', message: `session node "${nodeSpec?.id ?? '?'}" prompt resolved to empty text` } }
      }
      // 2026-11-11 真机：有 outputSchema 时宿主把终态绑定在 structured_output 工具调用上（纯文本 → stopReason=error）。
      // 只在提供 outputSchema 时追加交付方式尾注；无 outputSchema 的提示词逐字不变。
      const promptText = input?.outputSchema !== undefined ? `${rawPrompt}${STRUCTURED_OUTPUT_HINT}` : rawPrompt
      const label = scope?.label ?? `flow:${scope?.runId ?? '?'}/${nodeSpec?.id ?? '?'}#${scope?.attempt ?? 1}`
      const agentOptions = input?.agentOptions ?? defaultAgentOptions
      // T-2（M1.2 深度封口）：profile 深度 + provider 能力守卫。
      // 宿主 resolveChildDepth 只在 request.maxDepth !== undefined 时比较；flow 构造的 request 不传 = 无上限。
      // 只有 provider 声明 capabilities.depthLimit === true 时才放 maxDepth；否则不传并记一行可见降级（不是静默）。
      const profileMaxDepth = resolveProfileMaxDepth(subagents, log)
      const providerInfo = typeof subagents?.getProvider === 'function' ? subagents.getProvider(resolvedProvider) : undefined
      const depthCapable = Boolean(providerInfo) && providerInfo?.capabilities?.depthLimit === true
      let requestMaxDepth
      if (profileMaxDepth !== undefined && depthCapable) {
        requestMaxDepth = profileMaxDepth
      } else if (profileMaxDepth !== undefined && !depthCapable) {
        log(
          `[session-executor] profile maxDepth=${profileMaxDepth} 未注入：provider "${resolvedProvider}" 未声明 capabilities.depthLimit（可见降级）`,
        )
      }
      // rc.1→rc.3：宿主 startActivation 改读扁平 spec（maxDepth/parent/prompt 等全部顶层），
      // 旧 `request: {...}` 嵌套形状 rc.3 已不受支持（真机 E_SESSION_START_FAILED: reading 'id'）。

      let activation
      try {
        activation = await subagents.startActivation({
          provider: resolvedProvider,
          label,
          delivery: 'caller',
          signal: scope?.signal,
          prompt: [{ type: 'text', text: promptText }],
          parent,
          ...(scope?.cwd !== undefined ? { cwd: scope.cwd } : {}),
          ...(input?.outputSchema !== undefined ? { outputSchema: input.outputSchema } : {}),
          ...(agentOptions !== undefined ? { agentOptions } : {}),
          ...(requestMaxDepth !== undefined ? { maxDepth: requestMaxDepth } : {}),
        })
      } catch (error) {
        // T-2（M1.2 深度封口）：宿主超深错误是具名 Error（`name === 'SubagentDepthError'`，**无 .code**），
        // 不落入 E_SESSION_START_FAILED 兜底——具名直通 E_SESSION_DEPTH_EXCEEDED（含 attemptedDepth/maxDepth）。
        if (error?.name === 'SubagentDepthError') {
          const depthBits = []
          if (error?.attemptedDepth !== undefined) depthBits.push(`attemptedDepth=${error.attemptedDepth}`)
          if (error?.maxDepth !== undefined) depthBits.push(`maxDepth=${error.maxDepth}`)
          const suffix = depthBits.length > 0 ? ` (${depthBits.join(', ')})` : ''
          return {
            error: {
              code: 'E_SESSION_DEPTH_EXCEEDED',
              message: `startActivation(${resolvedProvider}) 超过深度上限：${renderThrown(error)}${suffix}`,
            },
          }
        }
        const code = error?.code === 'ACTIVATION_LIMIT_REACHED' ? 'E_SESSION_UNAVAILABLE' : 'E_SESSION_START_FAILED'
        return { error: { code, message: `startActivation(${resolvedProvider}) failed: ${renderThrown(error)}` } }
      }

      const sessionId = activation?.childId ?? activation?.sessionId ?? undefined
      if (sessionId !== undefined && typeof scope?.onSpawn === 'function') {
        try {
          await scope.onSpawn(sessionId)
        } catch (error) {
          log(`onSpawn hook failed for ${String(sessionId)}: ${renderThrown(error)}`)
        }
      }
      // E2E-FIX-1/F-1：节点带 outputSchema 时把该事实补登进 guard 登记表条目（条目已由 spawn 钩子建立），
      // guard 据此对 structured_output 交付通道调用豁免（isSchemaDeliveryCall）。内核 onNodeSessionSpawned
      // 的 info 不含节点配置，钩子路径给不出该信号——由执行器（唯一知道 input.outputSchema 的插件侧位置）
      // 在 onSpawn 之后打标；打标失败只记一行、不影响运行（guard 侧缺标记 = 按白名单拒，fail-closed 不变）。
      const hasOutputSchema = input?.outputSchema !== undefined
      if (hasOutputSchema && sessionId !== undefined && typeof schemaDelivery?.markSchemaDelivery === 'function') {
        try {
          const stamped = schemaDelivery.markSchemaDelivery(sessionId)
          if (stamped !== true) {
            log(`[session-executor] schemaDelivery stamp missed for ${String(sessionId)}（登记表无条目，豁免不生效）`)
          }
        } catch (error) {
          log(`[session-executor] schemaDelivery stamp failed for ${String(sessionId)}: ${renderThrown(error)}`)
        }
      }
      let disposed = false
      const dispose = async () => {
        if (disposed) return
        disposed = true
        try {
          await activation?.dispose?.()
        } catch (error) {
          log(`session dispose failed for ${String(sessionId)}: ${renderThrown(error)}`)
        }
      }

      try {
        const result = await awaitWithAbort(activation?.result, scope?.signal)
        if (result?.stopReason !== undefined && result.stopReason !== 'completed') {
          // E2E-FIX-1/F-2（纯文本作答回退抽取阶梯）：仅 dag 面 run + 节点带 outputSchema + 宿主因
          // 「structured_output 未捕获」强制 stopReason="error"（captureLocalResult 语义，见文件头注释）
          // + 无可用结构化结果 + 会话文本非空 时，不再以 E_NODE_FAILED 提前失败，而是把文本按执行器
          // 既有契约（stopReason:'completed'，output=text）交给 flow-core 抽取阶梯（围栏 JSON → 哨兵 →
          // text）+ outputSchema fullSchema 校验收口——插件不自造第二套解析/校验（ADR-007）。
          // 面判定信号：登记表条目在 spawn 时显式落的面标记（guard 同源；内核桥不向执行器透传
          // toolsAllowed，故不用「toolsAllowed 数组=null」的推断信号）。未登记 / flow 面 / 空文本 /
          // 其它 stopReason（aborted 等）一律保持旧行为（E_NODE_FAILED）。
          const structuredAvailable = result?.structured !== undefined && result?.structured !== null
          let fallbackText
          if (
            hasOutputSchema &&
            result?.stopReason === 'error' &&
            !structuredAvailable &&
            typeof schemaDelivery?.engineFaceOf === 'function' &&
            schemaDelivery.engineFaceOf(sessionId) === 'dag'
          ) {
            const text = normalizeSessionOutput(result?.output)
            if (typeof text === 'string' && text.trim() !== '') fallbackText = text
          }
          if (fallbackText !== undefined) {
            log(
              `[structured-fallback] run=${String(scope?.runId ?? '?')} node=${String(nodeSpec?.id ?? '?')} session=${String(sessionId).slice(0, 8)} chars=${fallbackText.length}`,
            )
            return { sessionId, output: fallbackText, stopReason: 'completed' }
          }
          return {
            sessionId,
            stopReason: result.stopReason,
            error: { code: 'E_NODE_FAILED', message: `session stopped with stopReason="${String(result.stopReason)}"` },
          }
        }
        return { sessionId, output: normalizeSessionOutput(result?.output), structured: result?.structured, stopReason: result?.stopReason ?? 'completed' }
      } catch (error) {
        const aborted = scope?.signal?.aborted === true
        return {
          sessionId,
          error: {
            code: aborted ? 'E_CANCELLED' : 'E_NODE_FAILED',
            message: `${aborted ? 'session cancelled' : 'session failed'}: ${renderThrown(error)}`,
          },
        }
      } finally {
        await dispose()
      }
    },
  }

  if (supportsAdopt) {
    /**
     * 崩溃恢复认领（ADR-015 7 条件 / docs/04 §18-D4）：只读既有会话，**不重发 prompt、不新建会话**。
     *
     * 落点：journal 已判 interrupted 的 attempt 有 `sessionId`（由内核从同 run `node/spawned` 提供）时，
     * `readSession(sessionId)` → 末条 `turn/end` 必须 `reason.kind==='completed'` → 末条含 text 块的
     * assistant/message 文本 → 时间窗（header.createdAt，缺省回退最早事件 time）内 → 返回**原始**
     * `{ sessionId, output, stopReason:'completed' }`（抽取阶梯与 fullSchema 校验收口在 flow-core 引擎侧，
     * 本执行器不自造第二套抽取）。
     *
     * 不满足条件 → 抛 Error 且 `.code` ∈ {E_ADOPT_UNREADABLE, E_ADOPT_STALE, E_ADOPT_NOT_TERMINAL,
     * E_ADOPT_NO_OUTPUT}；内核记 `node/adopt-skipped` 后回退重跑（adopt 失败不是 run 错误）。
     * @param {{ node?: any, sessionId?: string, attempt?: number, input?: any, ctx?: any }} [request]
     */
    executor.adopt = async (request = {}) => {
      const sessionId = request?.sessionId
      if (typeof sessionId !== 'string' || sessionId.trim() === '') {
        throw adoptFailure('E_ADOPT_UNREADABLE', 'adopt 需要非空 sessionId（应来自同 run journal 的 node/spawned）')
      }
      // 条件②：readSession 成功返回事件（冷会话要求 session-persistence 已挂载；读失败 → 不认领）
      let snapshot
      try {
        snapshot = await sessionQuery.readSession(sessionId)
      } catch (error) {
        throw adoptFailure('E_ADOPT_UNREADABLE', `readSession(${sessionId}) 失败：${renderThrown(error)}`)
      }
      if (!snapshot || typeof snapshot !== 'object') {
        throw adoptFailure('E_ADOPT_UNREADABLE', `readSession(${sessionId}) 返回值形状非法（非对象）`)
      }
      const events = Array.isArray(snapshot.events) ? snapshot.events : null
      if (events === null) {
        throw adoptFailure('E_ADOPT_UNREADABLE', `readSession(${sessionId}) 缺少 events 数组`)
      }
      // 条件③：会话已不在运行、且最后 turn/end 为 completed（live / aborted|interrupted|error|max-tokens / 无 turn/end → 不认领）
      if (snapshot.live === true) {
        throw adoptFailure('E_ADOPT_NOT_TERMINAL', `会话 ${sessionId} 仍在运行（live=true）`)
      }
      const turnEnd = lastTurnEnd(events)
      if (turnEnd === undefined) {
        throw adoptFailure('E_ADOPT_NOT_TERMINAL', `会话 ${sessionId} 事件流无终态 turn/end`)
      }
      const kind = turnEndKind(turnEnd)
      if (kind !== 'completed') {
        throw adoptFailure('E_ADOPT_NOT_TERMINAL', `会话 ${sessionId} 最后 turn/end.reason.kind=${String(kind)}（仅 completed 可认领）`)
      }
      // 条件④：最后一条含 text 块的 assistant/message（无 → 不认领）
      const output = lastAssistantText(events)
      if (output === undefined) {
        throw adoptFailure('E_ADOPT_NO_OUTPUT', `会话 ${sessionId} 无 assistant 文本输出`)
      }
      // 条件⑥：时间窗内（header.createdAt；缺省回退最早事件 time；无法判定时间 → 不认领）
      const header = snapshotHeader(snapshot, events)
      const createdAt = toEpochMs(header?.createdAt) ?? earliestEventTime(events)
      if (createdAt === undefined) {
        throw adoptFailure('E_ADOPT_UNREADABLE', `会话 ${sessionId} 缺少 createdAt/事件时间，无法校验 adopt 时间窗`)
      }
      const ageMs = clockNow() - createdAt
      if (ageMs > adoptWindowMs) {
        throw adoptFailure(
          'E_ADOPT_STALE',
          `会话 ${sessionId} 距今 ${Math.round(ageMs)}ms 超过 adoptMaxAgeMs=${adoptWindowMs}（不认领陈旧会话）`,
        )
      }
      return { sessionId, output, stopReason: 'completed' }
    }
  }

  return executor
}
