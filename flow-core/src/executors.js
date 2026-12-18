/**
 * 会话节点执行器（可插拔端口）。
 *
 * 契约（对齐 Lead 与 DSH 实际调用形状；集成层可直接桥接）：
 * ```js
 * executor.run({ node, input, signal, budget, runId, attempt, ctx })
 *   → { output?, structured?, sessionId?, stopReason?, meta?, error? }
 * ```
 * - `stopReason` 采用 DSH 词汇：'completed' | 'cancelled' | 'error' | 'max-steps' | 'timeout'；
 * - `structured` 优先作为节点原始输出（DSH outputSchema 的结构化结果），否则用 `output`；
 * - 抛错 / 返回 `{error}` 都视为节点失败，由引擎按 onError 策略处理（stop / continue-null / retry）。
 *
 * 三个实现：
 * - `FakeSessionExecutor`：测试用脚本化执行器（按 nodeId + attempt 返回预设结果，记录调用序列）；
 * - `DemoSessionExecutor`：CLI / 离线演示用（可配模拟延迟、失败、挂起，经回写调用日志证明"不重跑"）；
 * - `createBridgeExecutor`：把集成层（docs/04 形态）的 `executor.run(nodeSpec, input, scope)` 桥接为
 *   上述接口，并负责 `{{nodes.A.output}}` 提示词模板渲染。
 */

import { renderTemplate } from './template.js'
import { isPlainObject } from './util.js'
import { ERROR_CODES, FlowError } from './errors.js'
import { extractOutput } from './extract.js'
import { JUDGE_ON_INVALID, JUDGE_OUTPUT_FIELDS } from './schema.js'
import { composeSkillPrompt } from './skills.js'

/** 可中止的等待（不泄漏 listener）。 */
function sleepAbortable(clock, ms, signal) {
  if (ms <= 0 && !signal?.aborted) return clock.sleep(0)
  if (signal?.aborted) return Promise.reject(makeAbortError())
  if (ms <= 0) return clock.sleep(0)
  return new Promise((resolve, reject) => {
    const onAbort = () => reject(makeAbortError())
    signal?.addEventListener('abort', onAbort, { once: true })
    clock.sleep(ms).then(
      () => {
        signal?.removeEventListener('abort', onAbort)
        resolve()
      },
      (error) => {
        signal?.removeEventListener('abort', onAbort)
        reject(error)
      },
    )
  })
}

/** 中止错误（携带 E_ABORTED，引擎会归类为 cancelled/timeout）。 */
function makeAbortError() {
  const error = new Error('executor aborted')
  error.name = 'AbortError'
  Object.assign(error, { code: 'E_ABORTED' })
  return error
}

/**
 * 测试用脚本化执行器。
 *
 * 行为脚本格式（`behaviors[nodeId]`）：
 *   - 对象：所有 attempt 相同行为；
 *   - 数组：第 N 次 attempt 用第 N 项（末尾复用）；
 *   - 函数：`(args) => behavior`（可异步）。
 * 行为对象字段：`kind: 'ok'|'throw'|'error'|'hang'|'cancel'|'max-steps'`、
 *   `output`、`structured`、`sessionId`、`delayMs`、`code`、`message`、`retryable`。
 */
export class FakeSessionExecutor {
  /**
   * @param {{ behaviors?: Record<string, any>, defaultBehavior?: any, now?: () => number, clock?: { sleep: (ms: number) => Promise<void> }, adoptBehavior?: any }} [options]
   */
  constructor(options = {}) {
    this.behaviors = options.behaviors ?? {}
    this.defaultBehavior = options.defaultBehavior ?? { kind: 'ok' }
    this.now = options.now ?? (() => 0) // 时间经注入；宿主/测试可传真实时钟
    this.clock = options.clock ?? { sleep: (ms) => new Promise((resolve) => setTimeout(resolve, ms)) }
    this.adoptBehavior = options.adoptBehavior ?? null
    /** @type {Array<{ nodeId: string, attempt: number, input: any, runId?: string, sessionId?: string, at: number }>} */
    this.callLog = []
    /** @type {Array<{ nodeId: string, attempt: number, sessionId: string, at: number }>} */
    this.adoptLog = []
    /** @type {Array<{ nodeId: string, attempt: number }>} */
    this.disposeLog = []
  }

  /** 调用记录（测试断言：次数 / 顺序 / attempt 序列）。 */
  calls() {
    return this.callLog
  }

  /** 某节点 dispose 次数（本 MVP 由引擎在超时/取消路径调用；执行器可选择实现）。 */
  disposed(nodeId) {
    return this.disposeLog.filter((item) => item.nodeId === nodeId).length
  }

  /** 解析某次 attempt 的行为。 @returns {any} */
  async _behaviorFor(args) {
    const configured = Object.prototype.hasOwnProperty.call(this.behaviors, args.node.id)
      ? this.behaviors[args.node.id]
      : this.defaultBehavior
    let behavior = configured
    if (typeof configured === 'function') behavior = await configured(args)
    if (Array.isArray(configured)) {
      const index = Math.min(Math.max(args.attempt - 1, 0), configured.length - 1)
      behavior = configured[index]
      if (typeof behavior === 'function') behavior = await behavior(args)
    }
    return behavior ?? { kind: 'ok' }
  }

  /**
   * 执行一个会话节点（引擎内部契约）。
   * @param {{ node: any, input: any, signal?: AbortSignal, budget?: object, runId: string, attempt: number, ctx?: any }} args
   */
  async run(args) {
    const nodeId = args.node.id
    const sessionId =
      typeof args.node?.config?.sessionId === 'string'
        ? args.node.config.sessionId
        : `fake-session:${args.runId}:${nodeId}:${args.attempt}`
    const call = {
      nodeId,
      attempt: args.attempt,
      input: args.input,
      runId: args.runId,
      at: this.now(),
      sessionId,
    }
    this.callLog.push(call)
    const behavior = await this._behaviorFor({ ...args, attempt: args.attempt })
    if (behavior.delayMs) await sleepAbortable(this.clock, behavior.delayMs, args.signal)

    switch (behavior.kind ?? 'ok') {
      case 'ok':
        if (args.ctx?.onSpawned) await args.ctx.onSpawned(sessionId)
        return {
          output: behavior.output !== undefined ? behavior.output : { echo: args.input },
          ...(behavior.structured !== undefined ? { structured: behavior.structured } : {}),
          sessionId,
          stopReason: 'completed',
          meta: { fake: true },
        }
      case 'throw': {
        const error = new Error(behavior.message ?? `fake executor failure at ${nodeId}#${args.attempt}`)
        Object.assign(error, { code: behavior.code ?? 'E_FAKE_UPSTREAM' })
        if (behavior.retryable !== undefined) Object.assign(error, { retryable: behavior.retryable })
        throw error
      }
      case 'error':
        if (args.ctx?.onSpawned) await args.ctx.onSpawned(sessionId)
        return {
          sessionId,
          stopReason: behavior.stopReason ?? 'error',
          error: {
            code: behavior.code ?? 'E_SESSION_FAILED',
            message: behavior.message ?? 'fake session error',
            ...(behavior.retryable !== undefined ? { retryable: behavior.retryable } : {}),
          },
        }
      case 'hang':
        return new Promise((_resolve, reject) => {
          const onAbort = () => reject(makeAbortError())
          if (args.signal?.aborted) onAbort()
          else args.signal?.addEventListener('abort', onAbort, { once: true })
        })
      case 'cancel':
        return { sessionId, stopReason: 'cancelled' }
      case 'max-steps':
        return { sessionId, stopReason: 'max-steps' }
      default:
        throw new Error(`FakeSessionExecutor: 未知行为 kind="${behavior.kind}"`)
    }
  }

  /**
   * 崩溃恢复探测（可选实现；返回 null 表示无法认领）。
   * @param {{ node: any, sessionId: string, attempt: number, input?: any, ctx?: any }} request
   */
  async adopt(request) {
    const behavior =
      typeof this.adoptBehavior === 'function' ? await this.adoptBehavior(request) : this.adoptBehavior
    this.adoptLog.push({
      nodeId: request.node.id,
      attempt: request.attempt,
      sessionId: request.sessionId,
      at: this.now(),
    })
    if (!behavior) return null
    if (behavior.kind === 'throw') {
      const error = new Error(behavior.message ?? 'fake adopt failure')
      Object.assign(error, { code: behavior.code ?? 'E_ADOPT_FAILED' })
      throw error
    }
    return {
      output: behavior.output !== undefined ? behavior.output : { adopted: true },
      ...(behavior.structured !== undefined ? { structured: behavior.structured } : {}),
      sessionId: request.sessionId,
      stopReason: 'completed',
      meta: { adopted: true },
    }
  }

  /** 引擎在超时/取消时可选调用（证明 dispose 路径被走过）。 */
  dispose(nodeId, attempt) {
    this.disposeLog.push({ nodeId, attempt })
  }
}

/**
 * CLI / 离线演示执行器：模拟延迟、失败、挂起；可选回写"调用日志"，用于证明 resume 不重跑已完成节点。
 */
export class DemoSessionExecutor {
  /**
   * @param {{
   *   delayScale?: number,
   *   clock?: { sleep: (ms: number) => Promise<void> },
   *   logInvocation?: (record: object) => void,
   *   now?: () => number,
   *   log?: (message: string) => void,
   * }} [options]
   */
  constructor(options = {}) {
    this.delayScale = options.delayScale ?? 1
    this.clock = options.clock ?? { sleep: (ms) => new Promise((resolve) => setTimeout(resolve, ms)) }
    this.logInvocation = options.logInvocation ?? null
    this.now = options.now ?? (() => 0) // 时间经注入（CLI 装配层传真实时钟）
    this.log = options.log ?? (() => {})
  }

  /**
   * @param {{ node: any, input: any, signal?: AbortSignal, runId: string, attempt: number, ctx?: any }} args
   */
  async run(args) {
    const node = args.node
    const simulate = isPlainObject(node.config?.simulate) ? node.config.simulate : {}
    const baseDelay = typeof simulate.delayMs === 'number' ? simulate.delayMs : 0
    const delayMs = Math.max(0, Math.round(baseDelay * this.delayScale))
    const sessionId = `demo-session:${args.runId}:${node.id}:#${args.attempt}`
    if (this.logInvocation) {
      this.logInvocation({
        runId: args.runId,
        nodeId: node.id,
        attempt: args.attempt,
        sessionId,
        delayMs,
        at: this.now(),
      })
    }
    if (args.ctx?.onSpawned) await args.ctx.onSpawned(sessionId)
    if (delayMs > 0) await sleepAbortable(this.clock, delayMs, args.signal)
    if (simulate.hang === true) {
      return new Promise((_resolve, reject) => {
        const onAbort = () => reject(makeAbortError())
        if (args.signal?.aborted) onAbort()
        else args.signal?.addEventListener('abort', onAbort, { once: true })
      })
    }
    if (Array.isArray(simulate.failAttempts) && simulate.failAttempts.includes(args.attempt)) {
      const error = new Error(simulate.failMessage ?? `demo 模拟失败（${node.id}#${args.attempt}）`)
      Object.assign(error, { code: simulate.failCode ?? 'E_DEMO_FAILURE' })
      throw error
    }
    const inputText =
      typeof args.input?.text === 'string'
        ? args.input.text
        : typeof args.input?.topic === 'string'
          ? args.input.topic
          : ''
    const output = isPlainObject(simulate.output)
      ? simulate.output
      : {
          text: inputText ? `${inputText} → ${node.id}` : `${node.id} 处理完成`,
          score: inputText.length,
        }
    return { output, sessionId, stopReason: 'completed' }
  }
}

/**
 * 把集成层（docs/04 形态）的 `executor.run(nodeSpec, input, scope)` 桥接为内核接口。
 *
 * - 提示词模板在此渲染（`{{nodes.A.output}}` / `{{vars.x}}` / `{{flow.nodeAttempt}}`）；
 * - `scope` 提供 `{parentAgent, cwd, signal, runId, attempt, label, onSpawn}`（Lead 已核实的形状）；
 * - `ctx.executorContext` 由引擎每次 run 注入（`{parentAgent, cwd}`），支持多次 run 复用同一引擎。
 *
 * @param {{ executor: { run: Function, kind?: string }, log?: (message: string) => void }} options
 * @returns {{ kind: string, run: (args: any) => Promise<any>, adopt?: (request: any) => Promise<any> }}
 */
export function createBridgeExecutor({ executor, log = () => {} }) {
  if (!executor || typeof executor.run !== 'function') {
    const error = new Error('createBridgeExecutor 需要 executor.run(nodeSpec, input, scope)')
    Object.assign(error, { code: 'E_NODE_EXECUTOR_MISSING' })
    throw error
  }
  /** @type {any} */
  const bridge = {
    kind: 'bridge',
    /**
     * @param {{ node: any, input: any, signal?: AbortSignal, runId: string, attempt: number, ctx?: any }} args
     */
    async run(args) {
      const { node, input, signal, runId, attempt, ctx } = args
      const runtime = ctx?.executorContext ?? {}
      const prompt = renderTemplate(node.config?.prompt ?? '', {
        variables: ctx?.variables ?? {},
        nodes: ctx?.nodeViews ?? {},
        input,
        flow: { id: ctx?.flowId, runId, nodeAttempt: attempt },
        // URE/T-U07b（Lead 追认写域 2026-12-13）：父输出视图——仅子计划帧 ctx 带 parent（引擎 engine.js 传入）；
        // 根帧 undefined → {{parent.*}} 按未解析占位符渲染为空串（宽容语义不变，与 main 行为一致）。
        parent: ctx?.parent,
      })
      // URE/T-U15a：技能模板组装——声明了 config.skills 时在基座 prompt 上追加/替换技能正文
      //（目录来自引擎 ctx（config.skillCatalog）；未配置 → E_SKILL_CATALOG_MISSING fail-closed）。
      // ctx.skillCatalog = 引擎选项形状 {catalog: <normalize 后记录>, sha256?}；此处解包出记录
      //（composeSkillPrompt 只认 normalize 后记录——createSkillPrompt 的唯一消费形状）。
      let effectivePrompt = prompt
      if (Array.isArray(node.config?.skills) && node.config.skills.length > 0) {
        const rawSkillCatalog = ctx?.skillCatalog ?? null
        const skillCatalog = rawSkillCatalog !== null && rawSkillCatalog.catalog !== undefined ? rawSkillCatalog.catalog : rawSkillCatalog
        effectivePrompt = composeSkillPrompt({
          node,
          catalog: skillCatalog,
          basePrompt: prompt,
          // 动态 id（{{…}}）与基座共用同一渲染 scope（语义一致：同一 run 一本变量账）。
          scope: {
            variables: ctx?.variables ?? {},
            nodes: ctx?.nodeViews ?? {},
            input,
            flow: { id: ctx?.flowId, runId, nodeAttempt: attempt },
            parent: ctx?.parent,
          },
        })
      }
      // 把引擎解析出的输入合并进执行器输入（模板已渲染的 prompt 优先）
      // M1/T2（§18-D2）：传给 DSH 的必须是 nativeSchema（白名单投影）；fullSchema 只用于引擎侧 G4。
      const nativeOutputSchema =
        node.nativeSchema !== undefined ? node.nativeSchema : node.config?.outputSchema
      const executorInput = {
        ...input,
        prompt: effectivePrompt,
        ...(nativeOutputSchema !== undefined ? { outputSchema: nativeOutputSchema } : {}),
        ...(node.config?.agentOptions !== undefined ? { agentOptions: node.config.agentOptions } : {}),
      }
      const nodeSpec = {
        id: node.id,
        type: node.type,
        title: node.title,
        label: node.title,
        config: node.config,
        input: executorInput,
      }
      const result = await executor.run(nodeSpec, executorInput, {
        parentAgent: runtime.parentAgent,
        cwd: runtime.cwd ?? node.config?.cwd,
        signal,
        runId,
        attempt,
        label: `flow:${runId}/${node.id}#${attempt}`,
        onSpawn: async (/** @type {string} */ sessionId) => {
          if (ctx?.onSpawned) await ctx.onSpawned(sessionId)
        },
      })
      return result
    },
  }
  if (typeof executor.adopt === 'function') {
    bridge.adopt = async (/** @type {any} */ request) => {
      const result = await executor.adopt({
        node: request.node,
        sessionId: request.sessionId,
        attempt: request.attempt,
        input: request.input,
      })
      return result ?? null
    }
  }
  return bridge
}

// ===================== M1/T6（docs/04 §6.3 / §18-D5）：judge 受控执行器 =====================

/** judge 输出契约字段闭集（与 schema.js `JUDGE_OUTPUT_FIELDS` 同源，§6.3）。 */
const JUDGE_RESULT_FIELDS = JUDGE_OUTPUT_FIELDS

/** 汇总 violations 成一行摘要（日志 / 修复提示词用）。 */
function summarizeJudgeViolations(/** @type {Array<any>} */ violations) {
  return violations
    .slice(0, 8)
    .map((violation) => `${violation.path ?? '$'}: ${violation.message ?? violation.reason ?? 'invalid'}`)
    .join('; ')
}

/** judge 默认模型路由（config.judgeRoute）与节点级 agentOptions 合并（节点级优先，§6.2/§18-D5）。 */
function mergeJudgeAgentOptions(judgeRoute, nodeAgentOptions) {
  const base = isPlainObject(judgeRoute) ? judgeRoute : undefined
  const own = isPlainObject(nodeAgentOptions) ? nodeAgentOptions : undefined
  if (base === undefined && own === undefined) return undefined
  return { ...(base ?? {}), ...(own ?? {}) }
}

/** judge 结果 meta（审计用；不参与流程走向）。 */
function judgeMeta(judgeRoute, calls) {
  return {
    judge: true,
    calls,
    ...(judgeRoute !== undefined ? { judgeRoute: { ...judgeRoute } } : {}),
  }
}

/**
 * 构造 judge 判定提示词（纯函数、确定性；docs/04 §6.3）。
 *
 * 结构：原 prompt → 判定任务声明 → rubric 逐条 → 判定闭集（JSON 字面量逐个列出）→
 * 严格 JSON 输出契约 `{choice, rationale, confidence}` →（retry 时）上一次违反项摘要。
 * **不让模型决定流程走向**：只要求从闭集里选一个 `choice`，走向由引擎边条件决定。
 *
 * @param {{
 *   prompt?: string,
 *   rubric?: string[],
 *   closedSet?: unknown[],
 *   minConfidence?: number,
 *   violations?: Array<{ path?: string, message?: string, reason?: string }>,
 * }} [spec]
 * @returns {string}
 */
export function buildJudgePrompt(spec = {}) {
  const prompt = typeof spec.prompt === 'string' ? spec.prompt.trim() : ''
  const rubric = Array.isArray(spec.rubric) ? spec.rubric : []
  const closedSet = Array.isArray(spec.closedSet) ? spec.closedSet : []
  const minConfidence = typeof spec.minConfidence === 'number' && Number.isFinite(spec.minConfidence) ? spec.minConfidence : 0
  const violations = Array.isArray(spec.violations) ? spec.violations : []

  /** @type {string[]} */
  const lines = []
  if (prompt !== '') lines.push(prompt, '')
  lines.push('【judge 判定任务】你只做判定，不决定流程走向；流程走向由引擎的边条件决定。')
  if (rubric.length > 0) {
    lines.push('', '判定标准（rubric）：')
    rubric.forEach((item, index) => lines.push(`${index + 1}. ${item}`))
  }
  lines.push('', '判定结果闭集（必须恰好从以下选项中选择一个 choice）：')
  for (const item of closedSet) lines.push(`- ${JSON.stringify(item)}`)
  lines.push(
    '',
    '输出要求：只输出一个 JSON 对象，不要任何解释文字、不要 Markdown 围栏。',
    '该 JSON 对象必须且只能包含以下三个字段：',
    '{"choice": <上述闭集之一>, "rationale": "<判定理由（字符串）>", "confidence": <0 到 1 之间的数字>}',
  )
  if (minConfidence > 0) {
    lines.push(`注意：confidence 低于 ${minConfidence} 的判定会被引擎视为无效（minConfidence=${minConfidence}）。`)
  }
  if (violations.length > 0) {
    lines.push('', '[契约] 上一次输出未通过校验：', ...violations.slice(0, 8).map((violation) => `- ${violation.path ?? '$'}: ${violation.message ?? violation.reason ?? 'invalid'}`))
    lines.push('请严格按上述格式重新输出，只输出一个 JSON 对象。')
  }
  return lines.join('\n')
}

/**
 * 校验 judge 判定对象（§6.3）：闭集 choice / rationale:string / confidence∈[0,1] 且 ≥ minConfidence；
 * 只接受 `choice/rationale/confidence` 三个字段（夹带状态字段 → UNEXPECTED_FIELD，A45）。
 *
 * @param {unknown} value
 * @param {{ closedSet: unknown[], minConfidence: number }} expected
 * @returns {{ ok: true, value: { choice: unknown, rationale: string, confidence: number } } | { ok: false, stage: string, reason: string, violations: Array<{ path: string, message: string, code: string }> }}
 */
function validateJudgeResult(value, { closedSet, minConfidence }) {
  /** @type {Array<{ path: string, message: string, code: string }>} */
  const violations = []
  if (!isPlainObject(value)) {
    const actual = value === null ? 'null' : Array.isArray(value) ? 'array' : typeof value
    return {
      ok: false,
      stage: 'judge',
      reason: 'NOT_OBJECT',
      violations: [{ path: '$', message: `judge 输出必须是对象（实际 ${actual}）`, code: 'NOT_OBJECT' }],
    }
  }
  for (const key of Object.keys(value)) {
    if (!JUDGE_RESULT_FIELDS.includes(key)) {
      violations.push({
        path: `$.${key}`,
        message: `不允许的字段 "${key}"（judge 输出只允许 ${JUDGE_RESULT_FIELDS.join('/')}；防夹带状态字段）`,
        code: 'UNEXPECTED_FIELD',
      })
    }
  }
  if (!Object.prototype.hasOwnProperty.call(value, 'choice')) {
    violations.push({ path: '$.choice', message: '缺少必填字段 "choice"', code: 'REQUIRED_MISSING' })
  } else if (!closedSet.some((item) => item === value.choice)) {
    violations.push({
      path: '$.choice',
      message: `choice=${JSON.stringify(value.choice)} 不在判定闭集内（闭集：${closedSet.map((item) => JSON.stringify(item)).join(', ')}）`,
      code: 'CHOICE_INVALID',
    })
  }
  if (!Object.prototype.hasOwnProperty.call(value, 'rationale')) {
    violations.push({ path: '$.rationale', message: '缺少必填字段 "rationale"', code: 'REQUIRED_MISSING' })
  } else if (typeof value.rationale !== 'string') {
    violations.push({ path: '$.rationale', message: 'rationale 必须是字符串', code: 'FIELD_INVALID' })
  }
  if (!Object.prototype.hasOwnProperty.call(value, 'confidence')) {
    violations.push({ path: '$.confidence', message: '缺少必填字段 "confidence"', code: 'REQUIRED_MISSING' })
  } else {
    const confidence = value.confidence
    if (typeof confidence !== 'number' || !Number.isFinite(confidence)) {
      violations.push({ path: '$.confidence', message: 'confidence 必须是有限数字', code: 'FIELD_INVALID' })
    } else if (confidence < 0 || confidence > 1) {
      violations.push({ path: '$.confidence', message: `confidence=${confidence} 超出 [0,1]`, code: 'CONFIDENCE_RANGE' })
    } else if (confidence < minConfidence) {
      violations.push({
        path: '$.confidence',
        message: `confidence=${confidence} 低于 minConfidence=${minConfidence}`,
        code: 'CONFIDENCE_LOW',
      })
    }
  }
  if (violations.length > 0) return { ok: false, stage: 'judge', reason: violations[0].code, violations }
  return {
    ok: true,
    value: { choice: value.choice, rationale: value.rationale, confidence: value.confidence },
  }
}

/**
 * judge 受控执行器（M1/T6）：session 的受控特化——包装 bridge（DSH 会话桥）。
 *
 * 职责（docs/04 §6.3 / §18-D5）：
 *  1. 构造判定提示词（rubric + 闭集 + 严格 JSON 契约；retry 时带上次违反项修复提示）；
 *  2. 调用 bridge 执行一次判定会话（judgeRoute/节点 agentOptions 合并下传）；
 *  3. 用 flow-core 唯一抽取阶梯（`extractOutput`）解析输出，校验 choice 闭集 /
 *     confidence≥minConfidence / rationale 字符串 / 禁止夹带字段；
 *  4. `onInvalid` 处置：`retry-once` 内部重试一次（仍失败 → E_OUTPUT_INVALID）；
 *     `fail` → 抛具名 `E_OUTPUT_INVALID`；`fallback`（缺省）→ 返回**显式 fallback 标记**。
 *
 * 关键红线（HB-1）：judge 执行器**只返回 output / fallback 标记**，不写 journal、不写
 * run/node 状态、不写变量池——变量写入只由引擎按 `output.var` / `fallbackVar` 完成
 * （Phase-2 engine.js judge 段）。返回契约：
 *  - 成功：`{ output: {choice,rationale,confidence}, sessionId, stopReason:'completed', meta }`
 *  - fallback：`{ fallback:true, fallbackVar:string|null, fallbackReason:'E_OUTPUT_INVALID',
 *               sessionId, stopReason:'completed', meta }`（**无 output 字段**；Phase-2 引擎在
 *               抽取/状态推进前拦截 `fallback===true`，写 fallbackVar=true 且跳过 output.var 写入）
 *  - 上游失败/非 completed：原样交还引擎（不掩盖、不伪造成功）。
 *
 * @param {{
 *   executor: { run: (args: any) => Promise<any> },
 *   judgeRoute?: { provider?: string, model?: string, [key: string]: unknown },
 *   log?: (message: string) => void,
 * }} options
 * @returns {{ kind: 'judge', run: (args: any) => Promise<any> }}
 */
export function createJudgeExecutor({ executor, judgeRoute, log = () => {} } = {}) {
  if (!executor || typeof executor.run !== 'function') {
    const error = new Error('createJudgeExecutor 需要包装一个 bridge 形状的 executor.run(args)')
    Object.assign(error, { code: ERROR_CODES.E_NODE_EXECUTOR_MISSING })
    throw error
  }
  const fixedRoute = isPlainObject(judgeRoute) ? judgeRoute : undefined
  return {
    kind: 'judge',
    /**
     * @param {{ node: any, input: any, signal?: AbortSignal, budget?: object, runId: string, attempt: number, ctx?: any }} args
     */
    async run(args) {
      const { node, input, signal, runId, attempt, ctx } = args
      const config = isPlainObject(node?.config) ? node.config : {}
      const policy = JUDGE_ON_INVALID.includes(config.onInvalid) ? config.onInvalid : 'fallback'
      const rubric = Array.isArray(config.rubric) ? config.rubric : []
      const closedSet = Array.isArray(config.choices)
        ? config.choices
        : Array.isArray(config.labels)
          ? config.labels
          : []
      const minConfidence =
        typeof config.minConfidence === 'number' && Number.isFinite(config.minConfidence) ? config.minConfidence : 0
      const agentOptions = mergeJudgeAgentOptions(fixedRoute, config.agentOptions)
      const maxCalls = policy === 'retry-once' ? 2 : 1
      const maxBytes =
        typeof config.maxResultBytes === 'number' && Number.isFinite(config.maxResultBytes) && config.maxResultBytes > 0
          ? Math.trunc(config.maxResultBytes)
          : undefined
      /** @type {null | { stage: string, reason: string, violations: Array<any>, call: number }} */
      let lastInvalid = null
      /** @type {string | undefined} */
      let lastSessionId

      for (let call = 1; call <= maxCalls; call += 1) {
        const prompt = buildJudgePrompt({
          prompt: config.prompt,
          rubric,
          closedSet,
          minConfidence,
          violations: lastInvalid?.violations ?? [],
        })
        const callNode = {
          ...node,
          config: {
            ...config,
            prompt,
            ...(agentOptions !== undefined ? { agentOptions } : {}),
          },
        }
        const result = await executor.run({
          node: callNode,
          input: { ...(isPlainObject(input) ? input : {}), prompt },
          signal,
          budget: args.budget,
          runId,
          attempt,
          ctx,
        })
        if (typeof result?.sessionId === 'string' && result.sessionId !== '') lastSessionId = result.sessionId
        // 上游失败 / 非 completed：judge 不掩盖，原样交还引擎（引擎按既有错误路径处理）。
        if (result?.error !== undefined) return result
        if (typeof result?.stopReason === 'string' && result.stopReason !== 'completed') return result
        const extracted = extractOutput(
          { structured: result?.structured, output: result?.output, stopReason: result?.stopReason },
          node,
          ...(maxBytes !== undefined ? [{ maxBytes }] : []),
        )
        /** @type {any} */
        let check
        if (!extracted.ok) {
          check = {
            ok: false,
            stage: extracted.stage,
            reason: extracted.reason,
            violations: [
              {
                path: '$',
                message: `judge 输出抽取失败（stage=${extracted.stage}, reason=${extracted.reason}）`,
                code: extracted.reason,
              },
            ],
          }
        } else {
          check = validateJudgeResult(extracted.value, { closedSet, minConfidence })
        }
        if (check.ok) {
          return {
            output: check.value,
            sessionId: lastSessionId,
            stopReason: 'completed',
            meta: judgeMeta(fixedRoute, call),
          }
        }
        lastInvalid = { stage: check.stage, reason: check.reason, violations: check.violations, call }
        log(
          `judge(${node.id}) 第 ${call} 次输出未通过校验（${check.reason}）：${summarizeJudgeViolations(check.violations)}`,
        )
      }

      const details = {
        nodeId: node.id,
        attempt,
        judge: true,
        policy,
        stage: lastInvalid?.stage ?? 'judge',
        reason: lastInvalid?.reason ?? 'E_OUTPUT_INVALID',
        calls: lastInvalid?.call ?? maxCalls,
        violations: lastInvalid?.violations ?? [],
        ...(lastSessionId !== undefined ? { sessionId: lastSessionId } : {}),
      }

      // fallback：显式降级标记（不抛错、不伪造成功；Phase-2 引擎写 fallbackVar=true 并跳过 output.var）。
      if (policy === 'fallback') {
        return {
          fallback: true,
          fallbackVar: typeof config.fallbackVar === 'string' ? config.fallbackVar : null,
          fallbackReason: 'E_OUTPUT_INVALID',
          sessionId: lastSessionId,
          stopReason: 'completed',
          meta: {
            ...judgeMeta(fixedRoute, lastInvalid?.call ?? maxCalls),
            fallback: true,
            invalid: { stage: lastInvalid?.stage, reason: lastInvalid?.reason },
          },
        }
      }

      // fail / retry-once 重试耗尽：具名错误，不伪造成功（HB-1：judge 不写状态，失败由引擎落账）。
      throw new FlowError(
        ERROR_CODES.E_OUTPUT_INVALID,
        `judge 节点 ${node.id} 输出不合法（onInvalid=${policy}，${details.calls} 次调用后仍无效）`,
        details,
      )
    },
  }
}
