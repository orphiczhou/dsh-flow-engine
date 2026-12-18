/**
 * 内联最小流程引擎（MVP 默认引擎，flow-core 未就绪时的可运行实现）。
 *
 * 设计对齐 docs/04-架构设计.md 的 DSL 子集与 flow-core 的接口约定：
 *   - DSL：{dslVersion?, id, name?, vars?, outputs?, defaults?, limits?, nodes[], edges[]}
 *   - 节点类型：MVP 只实现 session（其余 type 在编译期 fail-closed 拒绝）；
 *   - 调度：Kahn 拓扑序（稳定 tie-break = 节点定义顺序），逐节点执行（MVP 串行）；
 *   - 失败策略：fail-fast + 可选 retry {maxAttempts, on}；
 *   - 持久化：append-only JSONL journal（真源）+ 原子写状态快照（tmp+rename）；
 *   - resume：重放 journal 折叠状态，已完成节点不重跑，失败/未完成节点重新执行；
 *   - 错误码：E_DSL_INVALID / E_NODE_FAILED / E_TIMEOUT / E_OUTPUT_INVALID /
 *            E_CANCELLED / E_RUN_NOT_FOUND / E_RUN_EXISTS / E_RUN_LOCKED / E_JOURNAL_CORRUPTED。
 *
 * 不实现（MVP 明确边界，见 README「未验证/未实现」）：并行并发、join/loop/judge/
 * human_gate、adopt 探测、跨进程锁、token 预算。
 */
import { createHash } from 'node:crypto'
import path from 'node:path'
import { promises as fsp } from 'node:fs'

import { createJournal, journalPath, readJournal, listJournalFiles } from './journal.js'
import { renderTemplate, resolvePath } from './template.js'
import { validateJsonSchema } from './schema.js'

const FLOW_ID_RE = /^[A-Za-z0-9._-]{1,64}$/
const NODE_ID_RE = /^[A-Za-z0-9_-]{1,48}$/
/** B1：runId 只允许可安全拼进文件名的字符（工具层同一正则；内核直连也做兜底）。 */
const RUN_ID_RE = /^[A-Za-z0-9._-]{1,64}$/
const SUPPORTED_NODE_TYPES = new Set(['session'])
/**
 * DSH 原生 structured output 的 schema 子集（`assertObjectJsonSchema` 实测：
 * type/oneOf/properties/required/additionalProperties/items/enum/const + 注解字段）。
 * 节点 output.schema 会原样传给 startActivation(spec.outputSchema)（rc.3 扁平形状），因此编译期就要
 * fail-closed 拒绝不支持的 keyword（否则会在真正建会话时才 E_SESSION_START_FAILED）。
 */
export const NATIVE_SCHEMA_KEYWORDS = new Set([
  'type',
  'oneOf',
  'properties',
  'required',
  'additionalProperties',
  'items',
  'enum',
  'const',
  'description',
  'title',
])

/** 递归收集 schema 里不受 DSH 原生结构化输出支持的关键字。 */
export function collectUnsupportedSchemaKeywords(schema, path, out) {
  if (!isPlainObject(schema)) return
  for (const [key, value] of Object.entries(schema)) {
    if (!NATIVE_SCHEMA_KEYWORDS.has(key)) {
      out.push(`${path}.${key}: keyword "${key}" is not supported by DSH native structured-output schemas (allowed: ${[...NATIVE_SCHEMA_KEYWORDS].join(', ')})`)
    }
    if (key === 'properties' && isPlainObject(value)) {
      for (const [name, child] of Object.entries(value)) collectUnsupportedSchemaKeywords(child, `${path}.properties.${name}`, out)
    } else if (key === 'items') {
      collectUnsupportedSchemaKeywords(value, `${path}.items`, out)
    } else if (key === 'oneOf' && Array.isArray(value)) {
      value.forEach((child, index) => collectUnsupportedSchemaKeywords(child, `${path}.oneOf[${index}]`, out))
    }
  }
}
const ERROR_CODES = Object.freeze({
  DSL_INVALID: 'E_DSL_INVALID',
  NODE_FAILED: 'E_NODE_FAILED',
  TIMEOUT: 'E_TIMEOUT',
  OUTPUT_INVALID: 'E_OUTPUT_INVALID',
  INPUT_INVALID: 'E_INPUT_INVALID',
  CANCELLED: 'E_CANCELLED',
  SESSION_UNAVAILABLE: 'E_SESSION_UNAVAILABLE',
  SESSION_START_FAILED: 'E_SESSION_START_FAILED',
  RUN_NOT_FOUND: 'E_RUN_NOT_FOUND',
  RUN_EXISTS: 'E_RUN_EXISTS',
  RUN_LOCKED: 'E_RUN_LOCKED',
  JOURNAL_CORRUPTED: 'E_JOURNAL_CORRUPTED',
  INVALID_ARGUMENT: 'E_INVALID_ARGUMENT',
  PATH_ESCAPE: 'E_PATH_ESCAPE',
  PREDECESSOR_FAILED: 'E_PREDECESSOR_FAILED',
  INTERNAL: 'E_INTERNAL',
})

/** 可重试的错误码（节点 retry.on 缺省集合）。 */
const DEFAULT_RETRYABLE = new Set([ERROR_CODES.OUTPUT_INVALID, ERROR_CODES.TIMEOUT, ERROR_CODES.NODE_FAILED])

function sha256Short(text) {
  return createHash('sha256').update(String(text), 'utf8').digest('hex').slice(0, 16)
}

function isPlainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

/** 合并多个 AbortSignal（Node 无 AbortSignal.any 时的兼容实现）。 */
function combineSignals(signals) {
  const list = signals.filter((item) => item !== undefined && item !== null && typeof item.addEventListener === 'function')
  if (list.length === 0) return undefined
  if (list.length === 1) return list[0]
  if (typeof AbortSignal.any === 'function') return AbortSignal.any(list)
  const controller = new AbortController()
  for (const item of list) {
    if (item.aborted) {
      controller.abort(item.reason)
      break
    }
    item.addEventListener('abort', () => controller.abort(item.reason), { once: true })
  }
  return controller.signal
}

function normalizeMaxAttempts(retry) {
  const raw = retry && typeof retry === 'object' ? retry.maxAttempts : undefined
  if (!Number.isInteger(raw)) return 1
  return Math.max(1, Math.min(5, raw))
}

function normalizeTimeout(value, fallback) {
  if (Number.isFinite(value) && value > 0) return Math.min(value, 24 * 60 * 60 * 1000)
  return fallback
}

/** B1 兜底（内核直连也拒绝非法 runId；工具层同一正则）。 */
function invalidRunIdResult(runId) {
  return {
    runId: typeof runId === 'string' ? runId : null,
    status: 'failed',
    error: { code: ERROR_CODES.INVALID_ARGUMENT, message: `invalid runId ${JSON.stringify(String(runId))}: must match ${RUN_ID_RE}` },
    nodes: [],
  }
}

/** 从文本里取最后一个 ```json / ``` 围栏块并解析。 */
function parseFencedJson(text) {
  if (typeof text !== 'string') return undefined
  const blocks = [...text.matchAll(/```(?:json)?\s*([\s\S]*?)```/gi)]
  for (let i = blocks.length - 1; i >= 0; i -= 1) {
    try {
      return JSON.parse(blocks[i][1].trim())
    } catch {
      /* 继续尝试前一个块 */
    }
  }
  return undefined
}

/** 取 `FLOW_RESULT: {...}` 哨兵行。 */
function parseSentinelJson(text) {
  if (typeof text !== 'string') return undefined
  const lines = text.split('\n')
  for (let i = lines.length - 1; i >= 0; i -= 1) {
    const index = lines[i].indexOf('FLOW_RESULT:')
    if (index < 0) continue
    try {
      return JSON.parse(lines[i].slice(index + 'FLOW_RESULT:'.length).trim())
    } catch {
      return undefined
    }
  }
  return undefined
}

/** 非 schema 节点的输出兜底：结构化优先，其次疑似 JSON 文本，最后原文。 */
function extractLooseValue(result) {
  if (result.structured !== undefined) return result.structured
  const text = typeof result.output === 'string' ? result.output.trim() : result.output
  if (typeof text === 'string' && (text.startsWith('{') || text.startsWith('['))) {
    try {
      return JSON.parse(text)
    } catch {
      return result.output
    }
  }
  return result.output
}

/**
 * 节点输出抽取（ADR-007 硬优先阶梯）：structured → fenced json → FLOW_RESULT → text。
 * @returns {{value?: unknown, error?: {code:string,message:string}}}
 */
function extractNodeOutput(result, nodeSpec) {
  const schema = nodeSpec?.output?.schema
  if (schema === undefined) return { value: extractLooseValue(result) }
  const extractMode = nodeSpec?.output?.extract ?? 'structured'
  let candidate = result.structured
  if (candidate === undefined) candidate = parseFencedJson(result.output)
  if (candidate === undefined) candidate = parseSentinelJson(result.output)
  if (candidate === undefined) {
    if (extractMode === 'text') candidate = result.output
    else {
      return {
        error: {
          code: ERROR_CODES.OUTPUT_INVALID,
          message: 'no structured output found (expected native structured output or a ```json fenced block)',
        },
      }
    }
  }
  const violations = validateJsonSchema(candidate, schema)
  if (violations.length > 0) {
    return { error: { code: ERROR_CODES.OUTPUT_INVALID, message: `output schema violations: ${violations.join('; ')}` } }
  }
  return { value: candidate }
}

/**
 * 流程 DSL 校验（编译期一次性列全 violations）。
 * @param {any} flow
 * @param {{maxNodes?: number}} limits
 * @returns {string[]} violations（空数组 = 通过）
 */
export function validateFlow(flow, limits = {}) {
  const violations = []
  if (!isPlainObject(flow)) return ['flow must be a JSON object']

  if (flow.dslVersion !== undefined && flow.dslVersion !== '0.1') {
    violations.push(`dslVersion: unsupported version ${JSON.stringify(flow.dslVersion)} (expected "0.1")`)
  }
  if (typeof flow.id !== 'string' || !FLOW_ID_RE.test(flow.id)) {
    violations.push('id: required string matching [A-Za-z0-9._-]{1,64}')
  }
  if (flow.vars !== undefined && !isPlainObject(flow.vars)) violations.push('vars: must be an object')
  if (flow.outputs !== undefined && !isPlainObject(flow.outputs)) violations.push('outputs: must be an object')

  const nodes = Array.isArray(flow.nodes) ? flow.nodes : undefined
  if (nodes === undefined || nodes.length === 0) violations.push('nodes: required non-empty array')
  // 2026-12-15 D-07：诊断兜底与内核 HB-7 同步（maxNodes 缺省 64；nodeTimeoutMs 硬帽 600_000→1_200_000 见下方 limit 校验）。
  const maxNodes = Number.isFinite(limits.maxNodes) ? limits.maxNodes : 64
  if (nodes !== undefined && nodes.length > maxNodes) violations.push(`nodes: ${nodes.length} exceeds maxNodes ${maxNodes}`)

  const ids = new Set()
  for (const [index, node] of (nodes ?? []).entries()) {
    const where = `nodes[${index}]`
    if (!isPlainObject(node)) {
      violations.push(`${where}: must be an object`)
      continue
    }
    if (typeof node.id !== 'string' || !NODE_ID_RE.test(node.id)) {
      violations.push(`${where}.id: required string matching [A-Za-z0-9_-]{1,48}`)
    } else if (ids.has(node.id)) {
      violations.push(`${where}.id: duplicate node id "${node.id}"`)
    } else {
      ids.add(node.id)
    }
    if (typeof node.type !== 'string' || !SUPPORTED_NODE_TYPES.has(node.type)) {
      violations.push(`${where}.type: unsupported node type ${JSON.stringify(node.type)} (MVP supports: ${[...SUPPORTED_NODE_TYPES].join(', ')})`)
    }
    if (node.type === 'session') {
      if (!isPlainObject(node.input) || typeof node.input.prompt !== 'string' || node.input.prompt.trim() === '') {
        violations.push(`${where}.input.prompt: required non-empty string for session nodes`)
      }
      const schema = node.output?.schema
      if (schema !== undefined && (!isPlainObject(schema) || schema.type !== 'object')) {
        violations.push(`${where}.output.schema: must be an object-rooted JSON Schema (native structured output requirement)`)
      }
      if (schema !== undefined && isPlainObject(schema)) {
        collectUnsupportedSchemaKeywords(schema, `${where}.output.schema`, violations)
      }
      if (node.output?.var !== undefined && node.output.var !== null && typeof node.output.var !== 'string') {
        violations.push(`${where}.output.var: must be a string or null`)
      }
      if (Number.isFinite(node.timeoutMs) && node.timeoutMs <= 0) violations.push(`${where}.timeoutMs: must be > 0`)
    }
  }

  const edges = flow.edges === undefined ? [] : flow.edges
  if (!Array.isArray(edges)) violations.push('edges: must be an array')
  const pairs = new Set()
  for (const [index, edge] of (Array.isArray(edges) ? edges : []).entries()) {
    const where = `edges[${index}]`
    if (!isPlainObject(edge)) {
      violations.push(`${where}: must be an object`)
      continue
    }
    if (typeof edge.from !== 'string' || !ids.has(edge.from)) violations.push(`${where}.from: unknown node ${JSON.stringify(edge.from)}`)
    if (typeof edge.to !== 'string' || !ids.has(edge.to)) violations.push(`${where}.to: unknown node ${JSON.stringify(edge.to)}`)
    if (edge.from === edge.to) violations.push(`${where}: self loop on node "${edge.from}"`)
    const key = `${edge.from}->${edge.to}`
    if (pairs.has(key)) violations.push(`${where}: duplicate edge ${key}`)
    pairs.add(key)
  }

  if (flow.outputs !== undefined && isPlainObject(flow.outputs)) {
    for (const [name, spec] of Object.entries(flow.outputs)) {
      if (!isPlainObject(spec) || typeof spec.var !== 'string') {
        violations.push(`outputs.${name}: must be {var: "vars.<name>" | "nodes.<id>.output[...]"}`)
        continue
      }
      if (!spec.var.startsWith('vars.') && !spec.var.startsWith('nodes.')) {
        violations.push(`outputs.${name}.var: unsupported path "${spec.var}" (must start with vars. or nodes.)`)
      }
      if (spec.var.startsWith('nodes.')) {
        const nodeId = spec.var.split('.')[1]
        if (!ids.has(nodeId)) violations.push(`outputs.${name}.var: unknown node "${nodeId}"`)
      }
      if (spec.var.startsWith('vars.') && isPlainObject(flow.vars)) {
        const varName = spec.var.split('.')[1]
        if (!(varName in flow.vars)) violations.push(`outputs.${name}.var: undeclared var "${varName}"`)
      }
    }
  }

  if (violations.length === 0) {
    // 拓扑/可达性检查只在结构合法后执行（避免级联噪音）
    const graph = buildGraph(nodes ?? [], Array.isArray(edges) ? edges : [])
    if (graph.order.length !== (nodes ?? []).length) {
      const ordered = new Set(graph.order)
      const cyclic = (nodes ?? []).map((node) => node?.id).filter((id) => id !== undefined && !ordered.has(id))
      violations.push(`edges: cycle detected among nodes ${JSON.stringify(cyclic)}`)
    } else {
      const roots = (nodes ?? []).map((node) => node.id).filter((id) => (graph.inDegree.get(id) ?? 0) === 0)
      const reached = new Set()
      const queue = [...roots]
      while (queue.length > 0) {
        const id = queue.shift()
        if (reached.has(id)) continue
        reached.add(id)
        for (const next of graph.successors.get(id) ?? []) queue.push(next)
      }
      const unreachable = (nodes ?? []).map((node) => node.id).filter((id) => !reached.has(id))
      if (unreachable.length > 0) violations.push(`nodes: unreachable from entry nodes: ${JSON.stringify(unreachable)}`)
    }
  }
  return violations
}

function buildGraph(nodes, edges) {
  const inDegree = new Map()
  const successors = new Map()
  const predecessors = new Map()
  const indexOf = new Map()
  nodes.forEach((node, index) => {
    inDegree.set(node.id, 0)
    successors.set(node.id, [])
    predecessors.set(node.id, [])
    indexOf.set(node.id, index)
  })
  for (const edge of edges) {
    if (!inDegree.has(edge.from) || !inDegree.has(edge.to)) continue
    inDegree.set(edge.to, (inDegree.get(edge.to) ?? 0) + 1)
    successors.get(edge.from).push(edge.to)
    predecessors.get(edge.to).push(edge.from)
  }
  // Kahn：tie-break = 节点定义顺序（确定性）
  const order = []
  const ready = nodes.filter((node) => inDegree.get(node.id) === 0).map((node) => node.id)
  ready.sort((a, b) => indexOf.get(a) - indexOf.get(b))
  while (ready.length > 0) {
    const id = ready.shift()
    order.push(id)
    for (const next of successors.get(id)) {
      const left = (inDegree.get(next) ?? 1) - 1
      inDegree.set(next, left)
      if (left === 0) {
        ready.push(next)
        ready.sort((a, b) => indexOf.get(a) - indexOf.get(b))
      }
    }
  }
  return { order, inDegree, successors, predecessors }
}

/**
 * 编译流程（校验必须已通过；仍做一次防御性校验）。
 * @param {any} flow
 * @param {{maxNodes?: number}} limits
 */
export function compileFlow(flow, limits = {}) {
  const violations = validateFlow(flow, limits)
  if (violations.length > 0) {
    const error = new Error(`E_DSL_INVALID: ${violations.join('; ')}`)
    error.code = ERROR_CODES.DSL_INVALID
    error.violations = violations
    throw error
  }
  const graph = buildGraph(flow.nodes, flow.edges ?? [])
  const nodes = Object.fromEntries(flow.nodes.map((node) => [node.id, node]))
  return {
    raw: flow,
    id: flow.id,
    name: typeof flow.name === 'string' && flow.name !== '' ? flow.name : flow.id,
    dslVersion: flow.dslVersion ?? '0.1',
    nodes,
    edges: flow.edges ?? [],
    order: graph.order,
    predecessors: graph.predecessors,
    successors: graph.successors,
    vars: isPlainObject(flow.vars) ? flow.vars : {},
    outputs: isPlainObject(flow.outputs) ? flow.outputs : {},
    defaults: isPlainObject(flow.defaults) ? flow.defaults : {},
    limits: isPlainObject(flow.limits) ? flow.limits : {},
    graphHash: sha256Short(JSON.stringify(flow, Object.keys(flow).sort())),
  }
}

function createRunState(compiled, runId) {
  const nodes = {}
  for (const id of compiled.order) {
    nodes[id] = {
      id,
      type: compiled.nodes[id].type,
      status: 'pending',
      attempts: 0,
      sessionId: null,
      output: undefined,
      error: null,
      startedAt: null,
      endedAt: null,
      durationMs: null,
    }
  }
  return { runId, nodes, status: 'running' }
}

/** 模板作用域：vars / nodes.<id>.{output,status} / flow.{runId,nodeId,attempt}。 */
function templateScope(compiled, state, vars, runId, nodeId, attempt) {
  const nodes = {}
  for (const id of compiled.order) {
    const node = state.nodes[id]
    if (node === undefined) continue
    nodes[id] = { output: node.output, status: node.status }
  }
  return { vars, nodes, flow: { runId, nodeId, attempt } }
}

function resolveRunOutputs(compiled, state, vars, runId) {
  const scope = templateScope(compiled, state, vars, runId, null, 1)
  const outputs = {}
  for (const [name, spec] of Object.entries(compiled.outputs)) {
    outputs[name] = resolvePath(scope, spec.var)
  }
  return outputs
}

function stateFilePath(storageDir, runId) {
  return path.join(storageDir, 'runs', `${runId}.state.json`)
}

/** 原子写状态快照（tmp+rename）；快照只是派生缓存，journal 仍是真源。 */
async function writeStateSnapshot(storageDir, snapshot) {
  const file = stateFilePath(storageDir, snapshot.runId)
  const tmp = `${file}.tmp-${process.pid}-${Date.now().toString(36)}`
  await fsp.mkdir(path.dirname(file), { recursive: true })
  await fsp.writeFile(tmp, `${JSON.stringify(snapshot, null, 2)}\n`, 'utf8')
  await fsp.rename(tmp, file)
}

function buildSnapshot({ runId, compiled, state, vars, outputs, journalFile, startedAt, endedAt, status, error, engine }) {
  const nodes = compiled.order.map((id) => {
    const node = state.nodes[id]
    return {
      id,
      type: node.type,
      status: node.status,
      attempts: node.attempts,
      sessionId: node.sessionId ?? undefined,
      durationMs: node.durationMs ?? undefined,
      output: node.output,
      error: node.error ?? undefined,
    }
  })
  const durationMs = startedAt !== undefined && endedAt !== undefined ? Date.parse(endedAt) - Date.parse(startedAt) : undefined
  return {
    runId,
    flowId: compiled.id,
    flowName: compiled.name,
    dslVersion: compiled.dslVersion,
    graphHash: compiled.graphHash,
    engine: engine ?? 'builtin',
    status,
    startedAt,
    endedAt,
    durationMs,
    journalPath: journalFile,
    nodes,
    vars,
    outputs,
    error,
  }
}

/** 重放 journal → {state, vars, ended}（status/list/resume 共用）。 */
function replayJournal(records, compiled) {
  const state = createRunState(compiled, records[0]?.runId ?? compiled.id)
  const created = records.find((record) => record.type === 'run/created')
  const vars = { ...(created?.payload?.inputs ?? {}) }
  let ended
  let startedAt
  let engineKind
  for (const record of records) {
    const payload = record.payload ?? {}
    if (record.type === 'run/started') {
      startedAt = record.ts
      engineKind = payload.engine
    } else if (record.type === 'run/ended') ended = record
    else if (record.type === 'node/start') {
      const node = state.nodes[payload.nodeId]
      if (node !== undefined) {
        node.status = 'running'
        node.attempts = payload.attempt ?? node.attempts + 1
        node.startedAt = record.ts
      }
    } else if (record.type === 'node/spawned') {
      const node = state.nodes[payload.nodeId]
      if (node !== undefined) node.sessionId = payload.sessionId ?? null
    } else if (record.type === 'node/settled') {
      const node = state.nodes[payload.nodeId]
      if (node === undefined) continue
      node.status = payload.status ?? 'failed'
      node.attempts = payload.attempt ?? node.attempts
      node.sessionId = payload.sessionId ?? node.sessionId ?? null
      node.durationMs = payload.durationMs
      node.endedAt = record.ts
      node.error = payload.error ?? null
      if (payload.status === 'succeeded') {
        node.output = payload.output
        for (const [name, value] of Object.entries(payload.varWrites ?? {})) vars[name] = value
      } else if (payload.status === 'failed') {
        node.output = undefined
      }
    }
  }
  return { state, vars, ended, startedAt, engineKind }
}

/**
 * 创建内联引擎实例。
 * @param {{
 *   executor: {run: Function, kind?: string},
 *   config?: {nodeTimeoutMs?: number, maxNodes?: number, maxRunMs?: number},
 *   log?: (message: string) => void,
 * }} options
 */
export function createBuiltinEngine({ executor, config = {}, log = () => {} }) {
  if (!executor || typeof executor.run !== 'function') throw new Error('builtin flow engine requires an executor with run()')
  const cfg = {
    // 2026-12-15 D-07：诊断兜底同值（与内核 HB-7 硬帽同步）。
    nodeTimeoutMs: Number.isFinite(config.nodeTimeoutMs) && config.nodeTimeoutMs > 0 ? config.nodeTimeoutMs : 1_200_000,
    maxNodes: Number.isFinite(config.maxNodes) && config.maxNodes > 0 ? config.maxNodes : 64,
    maxRunMs: Number.isFinite(config.maxRunMs) && config.maxRunMs > 0 ? config.maxRunMs : 14_400_000,
  }
  const activeRuns = new Set()

  async function drive({ compiled, state, vars, journal, parentAgent, cwd, signal, storageDir, startedAtMs, engineKind = 'builtin' }) {
    const startedAt = new Date(startedAtMs).toISOString()
    let fatal
    let cancelled = false

    for (const id of compiled.order) {
      const node = state.nodes[id]
      if (node.status !== 'pending') continue
      const nodeSpec = compiled.nodes[id]

      if (signal?.aborted) {
        fatal = { code: ERROR_CODES.CANCELLED, message: 'run cancelled by caller' }
        cancelled = true
        break
      }
      if (Date.now() - startedAtMs > cfg.maxRunMs) {
        fatal = { code: ERROR_CODES.TIMEOUT, message: `run exceeded maxRunMs (${cfg.maxRunMs}ms)` }
        break
      }
      const blocked = compiled.predecessors.get(id).find((pid) => state.nodes[pid].status !== 'succeeded')
      if (blocked !== undefined) {
        node.status = 'skipped'
        node.error = { code: ERROR_CODES.PREDECESSOR_FAILED, message: `upstream node "${blocked}" is ${state.nodes[blocked].status}` }
        await journal.append('node/settled', { nodeId: id, attempt: 0, status: 'skipped', error: node.error })
        continue
      }

      const scope = templateScope(compiled, state, vars, state.runId, id, node.attempts + 1)
      const prompt = renderTemplate(nodeSpec.input?.prompt, scope)
      const nodeInput = {
        prompt: typeof prompt === 'string' ? prompt : String(prompt),
        ...(nodeSpec.output?.schema !== undefined ? { outputSchema: nodeSpec.output.schema } : {}),
        ...(nodeSpec.input?.agentOptions !== undefined ? { agentOptions: nodeSpec.input.agentOptions } : {}),
      }
      const retryOn = new Set(
        Array.isArray(nodeSpec.retry?.on) && nodeSpec.retry.on.length > 0 ? nodeSpec.retry.on : [...DEFAULT_RETRYABLE],
      )
      const maxAttempts = normalizeMaxAttempts(nodeSpec.retry)
      const timeoutMs = normalizeTimeout(nodeSpec.timeoutMs ?? nodeSpec.input?.timeoutMs, cfg.nodeTimeoutMs)

      while (true) {
        node.attempts += 1
        const attempt = node.attempts
        node.status = 'running'
        node.startedAt = new Date().toISOString()
        await journal.append('node/start', { nodeId: id, attempt })

        const timeoutController = new AbortController()
        let timedOut = false
        const timer = setTimeout(() => {
          timedOut = true
          timeoutController.abort(new Error(`node timeout after ${timeoutMs}ms`))
        }, timeoutMs)
        const attemptStartedMs = Date.now()
        let result
        try {
          result = await executor.run(nodeSpec, nodeInput, {
            parentAgent,
            cwd,
            runId: state.runId,
            attempt,
            label: `flow:${state.runId}/${id}#${attempt}`,
            signal: combineSignals([signal, timeoutController.signal]),
            async onSpawn(sessionId) {
              node.sessionId = sessionId
              await journal.append('node/spawned', { nodeId: id, attempt, sessionId })
            },
          })
        } catch (error) {
          result = { error: { code: ERROR_CODES.NODE_FAILED, message: `executor threw: ${error?.message ?? String(error)}` } }
        } finally {
          clearTimeout(timer)
        }
        const durationMs = Date.now() - attemptStartedMs

        let failure
        let value
        if (result?.error) {
          const code = timedOut ? ERROR_CODES.TIMEOUT : signal?.aborted ? ERROR_CODES.CANCELLED : result.error.code ?? ERROR_CODES.NODE_FAILED
          failure = { code, message: timedOut ? `node timed out after ${timeoutMs}ms` : result.error.message ?? 'session failed' }
        } else {
          const extracted = extractNodeOutput(result, nodeSpec)
          if (extracted.error) failure = extracted.error
          else value = extracted.value
        }

        if (failure !== undefined) {
          if (failure.code === ERROR_CODES.CANCELLED) {
            node.status = 'cancelled'
            node.error = failure
            node.endedAt = new Date().toISOString()
            node.durationMs = durationMs
            await journal.append('node/settled', { nodeId: id, attempt, status: 'cancelled', error: failure, durationMs, sessionId: node.sessionId ?? null })
            fatal = failure
            cancelled = true
            break
          }
          const retryable = retryOn.has(failure.code) || DEFAULT_RETRYABLE.has(failure.code)
          if (retryable && attempt < maxAttempts) {
            await journal.append('node/retry', { nodeId: id, attempt, nextAttempt: attempt + 1, error: failure })
            continue
          }
          node.status = 'failed'
          node.error = failure
          node.endedAt = new Date().toISOString()
          node.durationMs = durationMs
          await journal.append('node/settled', { nodeId: id, attempt, status: 'failed', error: failure, durationMs, sessionId: node.sessionId ?? null })
          fatal = failure
          break
        }

        const varName = nodeSpec.output?.var
        const varWrites = {}
        if (typeof varName === 'string' && varName !== '') {
          vars[varName] = value
          varWrites[varName] = value
        }
        node.status = 'succeeded'
        node.output = value
        node.error = null
        node.endedAt = new Date().toISOString()
        node.durationMs = durationMs
        await journal.append('node/settled', {
          nodeId: id,
          attempt,
          status: 'succeeded',
          output: value,
          varWrites,
          durationMs,
          sessionId: node.sessionId ?? null,
        })
        break
      }

      // 每节点终态后写一次原子快照（崩溃后 status 可快速读取；保留完整 journal 作为真源）
      const midStatus = fatal !== undefined ? (cancelled ? 'cancelled' : 'failed') : 'running'
      await writeStateSnapshot(storageDir, buildSnapshot({
        runId: state.runId,
        compiled,
        state,
        vars,
        outputs: resolveRunOutputs(compiled, state, vars, state.runId),
        journalFile: journal.file,
        startedAt,
        endedAt: undefined,
        status: midStatus,
        error: fatal,
        engine: engineKind,
      }))
      if (fatal !== undefined) break
    }

    const failedNode = compiled.order.find((id) => state.nodes[id].status === 'failed')
    let status
    if (cancelled) status = 'cancelled'
    else if (failedNode !== undefined) status = 'failed'
    else status = 'succeeded'
    const error = fatal ?? (failedNode !== undefined ? state.nodes[failedNode].error : undefined)
    const endedAt = new Date().toISOString()
    const outputs = resolveRunOutputs(compiled, state, vars, state.runId)
    await journal.append('run/ended', { status, outputs, error: error ?? null })
    const snapshot = buildSnapshot({
      runId: state.runId,
      compiled,
      state,
      vars,
      outputs,
      journalFile: journal.file,
      startedAt,
      endedAt,
      status,
      error,
      engine: engineKind,
    })
    state.status = status
    await writeStateSnapshot(storageDir, snapshot)
    log(`run ${state.runId} ended: ${status} (${compiled.id}, ${compiled.order.length} nodes)`)
    return snapshot
  }

  return {
    kind: 'builtin',

    /**
     * 启动并同步执行一个 run（前台语义：tool 调用内跑完）。
     * @returns {Promise<object>} run 快照
     */
    async run({ flow, inputs = {}, runId, parentAgent, cwd, storageDir, signal, engineKind = 'builtin', storage, flowSource, anchorRef, onRunCreated }) {
      if (typeof runId !== 'string' || !RUN_ID_RE.test(runId)) return invalidRunIdResult(runId)
      let compiled
      try {
        compiled = compileFlow(flow, { maxNodes: cfg.maxNodes })
      } catch (error) {
        return {
          runId: runId ?? null,
          flowId: isPlainObject(flow) && typeof flow.id === 'string' ? flow.id : null,
          status: 'failed',
          error: { code: ERROR_CODES.DSL_INVALID, message: error.message, violations: error.violations ?? [] },
          nodes: [],
        }
      }
      const journalFile = journalPath(storageDir, runId)
      const existing = await readJournal(journalFile)
      if (existing.length > 0) {
        return {
          runId,
          flowId: compiled.id,
          status: 'failed',
          error: { code: ERROR_CODES.RUN_EXISTS, message: `run "${runId}" already exists (journal: ${journalFile}); use flow_resume or a new runId` },
          nodes: [],
        }
      }
      if (activeRuns.has(runId)) {
        return { runId, flowId: compiled.id, status: 'failed', error: { code: ERROR_CODES.RUN_LOCKED, message: `run "${runId}" is already executing in this process` }, nodes: [] }
      }
      // 必需变量门禁（G3 子集）
      const missing = Object.entries(compiled.vars)
        .filter(([, spec]) => isPlainObject(spec) && spec.required === true)
        .map(([name]) => name)
        .filter((name) => !(name in inputs))
      if (missing.length > 0) {
        return {
          runId,
          flowId: compiled.id,
          status: 'failed',
          error: { code: ERROR_CODES.DSL_INVALID, message: `missing required vars: ${missing.join(', ')}` },
          nodes: [],
        }
      }

      activeRuns.add(runId)
      try {
        const journal = createJournal({ storageDir, runId })
        await journal.init()
        const startedAtMs = Date.now()
        const state = createRunState(compiled, runId)
        const createdRecord = await journal.append('run/created', {
          flowId: compiled.id,
          flowName: compiled.name,
          graphHash: compiled.graphHash,
          inputs,
          nodeOrder: compiled.order,
          flow: compiled.raw,
          ...(storage !== undefined ? { storage } : {}),
          ...(flowSource !== undefined ? { flowSource } : {}),
          ...(anchorRef !== undefined ? { anchorRef } : {}),
        })
        // M1/T4（ADR-018）：run/created 后、执行任何节点前的钩子（外部锚点 create）；失败 → run 不执行节点。
        if (typeof onRunCreated === 'function') {
          try {
            await onRunCreated({
              runId,
              flowHash: compiled.graphHash,
              seq: createdRecord?.seq ?? null,
              hash: createdRecord?.hash ?? null,
              storage,
              flowSource,
              anchorRef,
            })
          } catch (error) {
            const code = typeof error?.code === 'string' && /^E_[A-Z0-9_]+$/.test(error.code) ? error.code : 'E_INTERNAL'
            return {
              runId,
              flowId: compiled.id,
              flowName: compiled.name,
              engine: engineKind,
              status: 'failed',
              error: { code, message: `onRunCreated failed: ${error?.message ?? String(error)}` },
              errorCode: code,
              nodes: [],
            }
          }
        }
        await journal.append('run/started', {
          ownerSessionId: parentAgent?.session?.id ?? null,
          cwd: cwd ?? null,
          engine: engineKind,
        })
        return await drive({ compiled, state, vars: { ...inputs }, journal, parentAgent, cwd, signal, storageDir, startedAtMs, engineKind })
      } finally {
        activeRuns.delete(runId)
      }
    },

    /**
     * 断点续跑：重放 journal，已完成节点不重跑，失败/未完成节点重新执行。
     * @returns {Promise<object>} run 快照（或 alreadyCompleted 标记）
     */
    async resume({ runId, parentAgent, cwd, storageDir, signal }) {
      if (typeof runId !== 'string' || !RUN_ID_RE.test(runId)) return invalidRunIdResult(runId)
      const journalFile = journalPath(storageDir, runId)
      let records
      try {
        records = await readJournal(journalFile)
      } catch (error) {
        return { runId, status: 'failed', error: { code: ERROR_CODES.JOURNAL_CORRUPTED, message: error.message }, nodes: [] }
      }
      if (records.length === 0) {
        return { runId, status: 'failed', error: { code: ERROR_CODES.RUN_NOT_FOUND, message: `no journal for run "${runId}" at ${journalFile}` }, nodes: [] }
      }
      const created = records.find((record) => record.type === 'run/created')
      if (created === undefined || !isPlainObject(created.payload?.flow)) {
        return { runId, status: 'failed', error: { code: ERROR_CODES.JOURNAL_CORRUPTED, message: 'journal has no run/created record with flow snapshot' }, nodes: [] }
      }
      if (activeRuns.has(runId)) {
        return { runId, status: 'failed', error: { code: ERROR_CODES.RUN_LOCKED, message: `run "${runId}" is already executing in this process` }, nodes: [] }
      }
      let compiled
      try {
        compiled = compileFlow(created.payload.flow, { maxNodes: cfg.maxNodes })
      } catch (error) {
        return { runId, status: 'failed', error: { code: ERROR_CODES.DSL_INVALID, message: error.message, violations: error.violations ?? [] }, nodes: [] }
      }
      const { state, vars, ended, startedAt, engineKind } = replayJournal(records, compiled)
      if (ended !== undefined && ended.payload?.status === 'succeeded') {
        return {
          runId,
          flowId: compiled.id,
          flowName: compiled.name,
          engine: engineKind ?? 'builtin',
          status: 'succeeded',
          alreadyCompleted: true,
          journalPath: journalFile,
          endedAt: ended.ts,
          nodes: buildSnapshot({
            runId, compiled, state, vars,
            outputs: ended.payload?.outputs ?? resolveRunOutputs(compiled, state, vars, runId),
            journalFile, startedAt: startedAt ?? created.ts, endedAt: ended.ts, status: 'succeeded', engine: engineKind ?? 'builtin',
          }).nodes,
          outputs: ended.payload?.outputs ?? resolveRunOutputs(compiled, state, vars, runId),
        }
      }
      if (signal?.aborted) {
        return { runId, status: 'failed', error: { code: ERROR_CODES.CANCELLED, message: 'resume cancelled before start' }, nodes: [] }
      }

      // 重置非 succeeded 节点（failed / interrupted(running) / skipped）→ pending；
      // 注意：这是"重试未完成节点"语义，不保证有副作用节点只执行一次（见 docs/04 §5.3）。
      const resetNodes = []
      for (const id of compiled.order) {
        const node = state.nodes[id]
        if (node.status === 'succeeded') continue
        resetNodes.push({ nodeId: id, previousStatus: node.status })
        const attempts = node.attempts
        Object.assign(node, {
          status: 'pending',
          attempts,
          output: undefined,
          error: null,
          startedAt: null,
          endedAt: null,
          durationMs: null,
        })
      }

      activeRuns.add(runId)
      try {
        const startedAtMs = Date.now()
        const lastSeq = records.reduce((max, record) => (Number.isInteger(record.seq) && record.seq > max ? record.seq : max), 0)
        const journal = createJournal({ storageDir, runId, startSeq: lastSeq })
        await journal.append('run/resumed', {
          resumedAt: new Date().toISOString(),
          resetNodes,
          fromSeq: lastSeq,
          ownerSessionId: parentAgent?.session?.id ?? null,
          cwd: cwd ?? null,
          engine: engineKind ?? 'builtin',
        })
        return await drive({ compiled, state, vars, journal, parentAgent, cwd, signal, storageDir, startedAtMs, engineKind: engineKind ?? 'builtin' })
      } finally {
        activeRuns.delete(runId)
      }
    },

    /**
     * 只读查询 run 概览（不执行）。
     */
    async status({ runId, storageDir }) {
      if (typeof runId !== 'string' || !RUN_ID_RE.test(runId)) return invalidRunIdResult(runId)
      const journalFile = journalPath(storageDir, runId)
      let records
      try {
        records = await readJournal(journalFile)
      } catch (error) {
        return { runId, status: 'failed', error: { code: ERROR_CODES.JOURNAL_CORRUPTED, message: error.message }, nodes: [] }
      }
      if (records.length === 0) {
        return { runId, status: 'unknown', error: { code: ERROR_CODES.RUN_NOT_FOUND, message: `no journal for run "${runId}" at ${journalFile}` }, nodes: [] }
      }
      const created = records.find((record) => record.type === 'run/created')
      if (created === undefined) {
        return { runId, status: 'unknown', error: { code: ERROR_CODES.JOURNAL_CORRUPTED, message: 'journal has no run/created record' }, nodes: [] }
      }
      let compiled
      try {
        compiled = compileFlow(created.payload.flow, { maxNodes: cfg.maxNodes })
      } catch (error) {
        return { runId, status: 'unknown', error: { code: ERROR_CODES.DSL_INVALID, message: error.message, violations: error.violations ?? [] }, nodes: [] }
      }
      const { state, vars, ended, startedAt, engineKind } = replayJournal(records, compiled)
      const status = ended?.payload?.status ?? (state.nodes && Object.values(state.nodes).some((node) => node.status === 'running') ? 'running' : 'incomplete')
      const snapshot = buildSnapshot({
        runId,
        compiled,
        state,
        vars,
        outputs: ended?.payload?.outputs ?? resolveRunOutputs(compiled, state, vars, runId),
        journalFile,
        startedAt: startedAt ?? created.ts,
        endedAt: ended?.ts,
        status,
        error: ended?.payload?.error ?? undefined,
        engine: engineKind ?? 'builtin',
      })
      snapshot.lastSeq = records[records.length - 1]?.seq
      return snapshot
    },

    /**
     * 列出 storageDir 下的 run（按 journal 倒序，最近优先）。
     */
    async list({ storageDir, limit = 20 }) {
      const files = await listJournalFiles(storageDir)
      const runs = []
      for (const file of files.slice(-Math.max(1, Math.min(200, limit)))) {
        try {
          const records = await readJournal(file)
          const created = records.find((record) => record.type === 'run/created')
          const ended = [...records].reverse().find((record) => record.type === 'run/ended')
          const started = records.find((record) => record.type === 'run/started')
          const settled = records.filter((record) => record.type === 'node/settled')
          runs.push({
            runId: records[0]?.runId ?? path.basename(file, '.jsonl'),
            flowId: created?.payload?.flowId ?? null,
            flowName: created?.payload?.flowName ?? null,
            engine: started?.payload?.engine ?? 'builtin',
            status: ended?.payload?.status ?? 'incomplete',
            startedAt: created?.ts ?? null,
            endedAt: ended?.ts ?? null,
            nodesTotal: Array.isArray(created?.payload?.nodeOrder) ? created.payload.nodeOrder.length : null,
            nodesSucceeded: settled.filter((record) => record.payload?.status === 'succeeded').length,
            nodesFailed: settled.filter((record) => record.payload?.status === 'failed').length,
            journalPath: file,
          })
        } catch {
          runs.push({ runId: path.basename(file, '.jsonl'), status: 'corrupted', journalPath: file })
        }
      }
      return { count: runs.length, total: files.length, runs: runs.reverse() }
    },
  }
}

export { ERROR_CODES }
