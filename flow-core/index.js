/**
 * flow-core 公开入口（纯内核 + DSH 集成工厂）。
 *
 * 两层导出：
 * 1) **内核 API**（规范形态，见 README）：
 *      compile(dsl)                       → { ok, flow, graph, graphHash, violations }
 *      fold(records)                      → RunState（纯函数，可重放）
 *      createEngine({executor, config, log}) → {kind, run, resume, status, list}
 *      FlowEngine / validateFlowDefinition / journal 工具 / executors / 表达式 / schema
 * 2) **DSH 集成工厂**（`createEngine`，满足集成层 `core-adapter.js` 契约）：
 *      executor := DSH 侧 `executor.run(nodeSpec, input, scope)`；
 *      同时接受 docs/04 风格 DSL（`input.prompt` / `output.schema` / `vars` / `limits`），
 *      内部经 `adaptLegacyFlow()` 翻译为内核 DSL（不改内核语义）。
 *
 * 纯内核红线：`src/` 不 import 任何 `@deepseek-ai/*`；不直接读 `process.env`；
 * 时间/随机经注入；文件 journal 仅在 `src/journal.js` 一个端口实现里出现。
 */

import fs from 'node:fs'
import path from 'node:path'

import {
  FlowEngine,
  ENGINE_VERSION,
  RUN_STATUS,
  SimulatedCrash,
  WAITING_EVENTS,
} from './src/engine.js'
import { flowDeclaresSkills, normalizeSkillCatalog, unwrapSkillCatalogRef } from './src/skills.js'
import {
  validateFlowDefinition,
  validateJsonSchema,
  validateSchemaShape,
  NODE_TYPES,
  RESERVED_NODE_TYPES,
  FAILURE_POLICIES,
  SUPPORTED_DSL_VERSIONS,
  DEFAULT_BUDGETS,
  DEFAULT_DEFAULTS,
  HB7_HARD_CAPS,
  HB7_MAX_CONCURRENCY,
  SUPPORTED_SCHEMA_KEYWORDS,
  JUDGE_ON_INVALID,
  JUDGE_OUTPUT_FIELDS,
  synthesizeJudgeOutputSchema,
} from './src/schema.js'
import {
  NODE_STATUS,
  EDGE_STATUS,
  edgeKey,
  orderKey,
  compareNodes,
  analyzeFlow,
  topoSort,
  computeResolution,
  initialNodeStates,
  initialEdgeStates,
  isTerminal,
} from './src/scheduler.js'
import {
  JOURNAL_EVENT,
  JournalWriter,
  MemoryJournal,
  createMemoryJournal,
  hashFlow,
  hashJournalEntry,
  journalHashBody,
  generateRunId,
  journalFilePath,
  readJournal,
  verifyJournal,
  replayJournal,
  // URE P0/T-U02：引擎面闭集 + 预登记事件清单 + 账本 path 合法序离线校验 + path 形状
  ENGINE_FACES,
  URE_P0_EVENTS,
  validateLedgerPathOrder,
  isValidPathShape,
  parentPathOf,
  // URE/T-U12a（P-7）：链起点常量（verifyJournal 对首条 prevHash 的硬约束，src/journal.js GENESIS_HASH）
  GENESIS_HASH,
} from './src/journal.js'
// URE/T-U05（K-9）：等待表派生——`status().waiting[]` 读面（仅 dag 面；账本是等待表唯一事实源）。
import { deriveWaiting } from './src/waiting.js'
// URE/T-U19-P（P-6）：结算 envelope 组装（内核纯函数，适配层只组装、不重实现校验）。
import {
  // URE/T-U12a（P-7）：中心账本绑定校验 B1/B2 所需 gateId 派生 / 摘要（直通导出供插件 store 复用）。
  deriveGateId,
  digestOf,
  requestDigestOf,
  evidenceClassOf,
  normalizeSettlementEnvelope,
  settlementPayloadDigest,
} from './src/capability.js'
import { EventBus, EVENT_TYPE } from './src/events.js'
import { systemClock, VirtualClock } from './src/clock.js'
import { ERROR_CODES, URE_P0_ERROR_CODES, FlowError, flowError, isFlowError, normalizeError } from './src/errors.js'
import { FakeSessionExecutor, DemoSessionExecutor, createBridgeExecutor, createJudgeExecutor, buildJudgePrompt } from './src/executors.js'
import { renderTemplate } from './src/template.js'
import { evalExpr, evalCondition, callBuiltinFn, resolveRef, parseRef, BUILTIN_FNS } from './src/expr.js'
import { isPlainObject, jsonSafe, canonicalJson, cloneJson } from './src/util.js'
// M1/T2：A38 内核双保险 + L2 graphPatch 契约（D13）
import {
  NATIVE_SCHEMA_KEYWORDS,
  NATIVE_SCHEMA_TYPES,
  NATIVE_CONSTRAINT_SIBLINGS,
  collectUnsupportedNativeKeywords,
  collectNativeShapeViolations,
  projectNativeSchema,
  assertNativeSchema,
} from './src/native-schema.js'
import {
  GRAPH_PATCH_OPS,
  validateGraphPatch,
  assertGraphPatch,
  applyGraphPatch,
} from './src/graph-patch.js'
// M1/T7（docs/04 ADR-014 / §18-D5）：human_gate（G8）常量/纯逻辑（写侧/读侧/插件工具面共用一套口径）。
import {
  GATE_CHOICES_DEFAULT,
  GATE_DECISION_SOURCES,
  GATE_DECISIONS,
  GATE_DEFAULT_TIMEOUT_MS,
  GATE_MIN_TIMEOUT_MS,
  GATE_ON_TIMEOUT,
  GATE_POLICY_AUTO_MIN_TIMEOUT_MS,
  GATE_STATUS,
  NODE_STATUS_WAITING,
  checkPolicyAutoAllowed,
  gateExpired,
  gateView,
  makeGateId,
  mapOutcomeToDecisionSource,
  normalizeAmendWhitelist,
  openGate,
  pendingGates,
  resolveMinimalTier,
  resolveTimeoutAction,
  sortGates,
  validateAmendVars,
} from './src/gates.js'
// M1/T3（docs/04 §18-D3）：输出抽取阶梯（flow-core 唯一实现；adopt 复用同一函数）。
import { DEFAULT_MAX_RESULT_BYTES, EXTRACT_PREVIEW_CHARS, EXTRACT_STAGES, extractOutput } from './src/extract.js'
// M1/T8（docs/04 ADR-012 / docs/08 D7/D7b/D15）：permTier 两档（解析/冻结/天花板/回显）。
import {
  PERM_CALLER_ORIGINS,
  PERM_CONTROLLED_NODE_TYPES,
  PERM_TIERS,
  PERM_TIER_VERSION,
  assertNoRuntimeTierOverride,
  effectiveRetryMax,
  forcedSafePermissions,
  isPermTier,
  minTier,
  nodeTierOf,
  permissionView,
  policyAutoTimeoutFloor,
  readFrozenPermissions,
  resolvePermissions,
  validatePermissionsDsl,
  validatePermissionNodes,
} from './src/permissions.js'
// URE P0/T-U01（docs/18 §6 RunHandle 多槽）：活跃 run 注册表门面（引擎唯一登记处；外部只读观测用 engine.activeRuns）。
import { RunRegistry } from './src/run-registry.js'
// （URE/T-U15a：normalizeSkillCatalog 已在文件顶部 import；此处只做导出。）

export {
  FlowEngine,
  ENGINE_VERSION,
  RUN_STATUS,
  SimulatedCrash,
  validateFlowDefinition,
  normalizeSkillCatalog,
  validateJsonSchema,
  validateSchemaShape,
  NODE_TYPES,
  RESERVED_NODE_TYPES,
  FAILURE_POLICIES,
  SUPPORTED_DSL_VERSIONS,
  DEFAULT_BUDGETS,
  DEFAULT_DEFAULTS,
  HB7_HARD_CAPS,
  HB7_MAX_CONCURRENCY,
  SUPPORTED_SCHEMA_KEYWORDS,
  JUDGE_ON_INVALID,
  JUDGE_OUTPUT_FIELDS,
  synthesizeJudgeOutputSchema,
  NODE_STATUS,
  EDGE_STATUS,
  edgeKey,
  orderKey,
  compareNodes,
  analyzeFlow,
  topoSort,
  computeResolution,
  initialNodeStates,
  initialEdgeStates,
  isTerminal,
  JOURNAL_EVENT,
  JournalWriter,
  MemoryJournal,
  createMemoryJournal,
  hashFlow,
  // M1/T9（ADR-010）：journal 记录 hash 的**唯一实现**（写/校验/伪造测试同口径；插件读路径与测试经此复用）
  hashJournalEntry,
  journalHashBody,
  generateRunId,
  journalFilePath,
  readJournal,
  verifyJournal,
  replayJournal,
  // URE/T-U12a（P-7）：中心账本（插件 gate-center-store）绑定校验直通——GENESIS_HASH = verifyJournal
  // 首条 prevHash 硬约束常量〔src/journal.js〕；deriveGateId / requestDigestOf / digestOf =
  // gateId 派生与 noticeCore / requestDigest 摘要〔src/capability.js〕（链 hash 不复制第二套实现）。
  GENESIS_HASH,
  deriveGateId,
  requestDigestOf,
  digestOf,
  EventBus,
  EVENT_TYPE,
  // URE P0/T-U01：Run 注册表（门面；engine.runRegistry / engine.activeRuns 同源）
  RunRegistry,
  // URE P0/T-U02：引擎面闭集 / 预登记事件清单 / 账本 path 合法序校验 / path 形状 / 新错误码登记表
  ENGINE_FACES,
  URE_P0_EVENTS,
  validateLedgerPathOrder,
  isValidPathShape,
  parentPathOf,
  URE_P0_ERROR_CODES,
  systemClock,
  VirtualClock,
  ERROR_CODES,
  FlowError,
  isFlowError,
  normalizeError,
  FakeSessionExecutor,
  DemoSessionExecutor,
  createBridgeExecutor,
  // M1/T6（docs/04 §6.3 / §18-D5）：judge 受控执行器（包装 bridge）+ 判定提示词构造
  createJudgeExecutor,
  buildJudgePrompt,
  renderTemplate,
  evalExpr,
  evalCondition,
  callBuiltinFn,
  resolveRef,
  parseRef,
  isPlainObject,
  jsonSafe,
  canonicalJson,
  fs,
  // M1/T2：A38 内核双保险 + L2 graphPatch 契约（D13）
  NATIVE_SCHEMA_KEYWORDS,
  NATIVE_SCHEMA_TYPES,
  NATIVE_CONSTRAINT_SIBLINGS,
  collectUnsupportedNativeKeywords,
  collectNativeShapeViolations,
  projectNativeSchema,
  assertNativeSchema,
  GRAPH_PATCH_OPS,
  validateGraphPatch,
  assertGraphPatch,
  applyGraphPatch,
  // M1/T3：输出抽取阶梯（structured → fenced-json → sentinel → text）
  DEFAULT_MAX_RESULT_BYTES,
  EXTRACT_PREVIEW_CHARS,
  EXTRACT_STAGES,
  extractOutput,
  // M1/T7（docs/04 ADR-014 / §18-D5）：human_gate（G8）
  GATE_CHOICES_DEFAULT,
  GATE_DECISION_SOURCES,
  GATE_DECISIONS,
  GATE_DEFAULT_TIMEOUT_MS,
  GATE_MIN_TIMEOUT_MS,
  GATE_ON_TIMEOUT,
  GATE_POLICY_AUTO_MIN_TIMEOUT_MS,
  GATE_STATUS,
  NODE_STATUS_WAITING,
  checkPolicyAutoAllowed,
  gateExpired,
  gateView,
  makeGateId,
  mapOutcomeToDecisionSource,
  normalizeAmendWhitelist,
  openGate,
  pendingGates,
  resolveMinimalTier,
  resolveTimeoutAction,
  sortGates,
  validateAmendVars,
  // M1/T8（docs/04 ADR-012 / docs/08 D7/D7b/D15 / FR-8.3）：permTier 两档
  PERM_TIERS,
  PERM_TIER_VERSION,
  PERM_CONTROLLED_NODE_TYPES,
  PERM_CALLER_ORIGINS,
  assertNoRuntimeTierOverride,
  effectiveRetryMax,
  forcedSafePermissions,
  isPermTier,
  minTier,
  nodeTierOf,
  permissionView,
  policyAutoTimeoutFloor,
  readFrozenPermissions,
  resolvePermissions,
  validatePermissionsDsl,
  validatePermissionNodes,
}

// ===================== 规范 API：compile / fold =====================

/** 内核错误码 → docs/05 验收用例使用的 violation code（对齐表）。 */
const VIOLATION_CODE_MAP = Object.freeze({
  E_DSL_VERSION_UNKNOWN: 'DSL_VERSION_UNKNOWN',
  E_FLOW_EDGE_REF: 'EDGE_TARGET_MISSING',
  E_FLOW_EDGE_SELF: 'EDGE_SELF_LOOP',
  E_FLOW_DUP_EDGE: 'DUP_EDGE',
  E_FLOW_CYCLE: 'CYCLE',
  E_FLOW_UNREACHABLE: 'UNREACHABLE',
  E_FLOW_DUP_NODE_ID: 'DUP_NODE_ID',
  E_FLOW_START_COUNT: 'START_COUNT',
  E_FLOW_ENTRY: 'ENTRY_HAS_INCOMING',
  E_FLOW_NO_END: 'NO_END',
  E_FLOW_NODE_TYPE: 'NODE_TYPE_UNKNOWN',
  E_FLOW_JOIN_MODE: 'JOIN_MODE_UNSUPPORTED',
  E_FLOW_JOIN_INPUTS: 'JOIN_NEEDS_TWO_INPUTS',
  E_FLOW_VAR_UNKNOWN: 'VAR_UNKNOWN',
  E_FLOW_REF_UNKNOWN: 'NODE_REF_UNKNOWN',
  E_FLOW_BUDGET_NODES: 'BUDGET_NODES',
  E_FLOW_BUDGET_INVALID: 'BUDGET_INVALID',
  E_FLOW_CONFIG: 'CONFIG_INVALID',
  E_FLOW_SCHEMA: 'SCHEMA_INVALID',
  E_EXPR_UNKNOWN_OP: 'EXPR_UNKNOWN_OP',
  E_EXPR_INVALID: 'EXPR_INVALID',
  E_EXPR_REF_INVALID: 'EXPR_REF_INVALID',
})

/**
 * 编译流程 DSL（纯函数，不执行；错误以 violations 返回，不抛异常）。
 *
 * @param {any} dsl 流程定义（内核 DSL 或 docs/04 风格 DSL）
 * @param {{ sourcePath?: string, adapt?: boolean, engineFace?: 'flow' | 'dag', skillCatalog?: unknown }} [options]
 *   `engineFace:"dag"` = URE 引擎面编译（接受 session 节点的 `config.verify`；缺省保持 M1 行为——URE/T-U18）。
 *   `skillCatalog`（URE/T-U15a）= `{ catalog, sha256 }` 包装（catalog = 原始目录记录
 *   `{catalogId,version,templates:[...]}`；sha256 = 64 位十六进制目录指纹）；提供时先验形
 *   （裸记录/缺 sha256/非法 sha256 → E_SKILL_CATALOG_INVALID 违规返回），再 `normalizeSkillCatalog()`
 *   归一并供 config.skills 静态校验使用。
 * @returns {{ ok: boolean, flow?: object, graph?: object, graphHash?: string, warnings: string[], violations: Array<{code:string,message:string,path?:string,nodeId?:string}> }}
 */
export function compile(dsl, options = {}) {
  const sourcePath = options.sourcePath ?? '<dsl>'
  try {
    const adaptedFromLegacy = options.adapt === false ? false : isLegacyDsl(dsl)
    const adapted = options.adapt === false ? dsl : adaptDsl(dsl)
    // URE/T-U15a（复核修复 P2-2）：API 路径只接受 { catalog, sha256 } 包装（sha256 = 64 位十六进制，
    // 装载方计算；裸记录/缺 sha256/非法 sha256 fail-closed）——归一后进静态校验；未提供 = null
    // （静态 id 落 E_SKILL_CATALOG_MISSING）。非法包装经 FlowError 走统一 violations 出口。
    if (options.skillCatalog !== undefined && unwrapSkillCatalogRef(options.skillCatalog) === null) {
      throw new FlowError(ERROR_CODES.E_SKILL_CATALOG_INVALID, 'compile 的 skillCatalog 必须是 { catalog, sha256 } 包装（catalog = 目录记录；sha256 = 64 位小写十六进制目录指纹；裸记录/缺 sha256/非法 sha256 均拒绝）', {
        errors: [{ path: 'options.skillCatalog', code: ERROR_CODES.E_SKILL_CATALOG_INVALID, message: '缺少合法的 { catalog, sha256 } 包装形状' }],
      })
    }
    const skillCatalog = options.skillCatalog === undefined ? null : normalizeSkillCatalog(options.skillCatalog.catalog)
    const { flow, graph, warnings } = validateFlowDefinition(adapted, {
      sourcePath,
      adaptedFromLegacy,
      legacyDroppedKeys: adaptedFromLegacy ? legacyDroppedKeys(dsl) : [],
      // URE/T-U18：只在显式 "dag" 时透传（其余取值保持 undefined → flow 面；非法面的 E_USAGE 仍由引擎入口判）。
      engineFace: options.engineFace === 'dag' ? 'dag' : undefined,
      skillCatalog,
    })
    return {
      ok: true,
      flow,
      graph,
      graphHash: hashFlow(flow),
      flowHash: hashFlow(flow),
      warnings,
      violations: [],
    }
  } catch (err) {
    if (!(err instanceof FlowError)) {
      return {
        ok: false,
        warnings: [],
        violations: [{ code: err?.code ?? 'INTERNAL', message: err?.message ?? String(err) }],
      }
    }
    const rawViolations = Array.isArray(err.details?.violations)
      ? err.details.violations
      : Array.isArray(err.details?.errors)
        ? err.details.errors
        : []
    const violations = rawViolations.map((item) => ({
      code: VIOLATION_CODE_MAP[item.code] ?? item.code ?? 'SCHEMA_INVALID',
      message: item.message,
      ...(item.path !== undefined ? { path: item.path } : {}),
      ...(item.nodeId !== undefined ? { nodeId: item.nodeId } : {}),
    }))
    if (violations.length === 0) {
      violations.push({ code: VIOLATION_CODE_MAP[err.code] ?? err.code, message: err.message })
    }
    return { ok: false, warnings: [], violations }
  }
}

/**
 * fold：journal 记录 → RunState（纯函数；同一 journal 两次 fold 深相等）。
 * 说明：默认不校验 hash 链（内存/测试记录可能无链），文件 journal 请用 verifyJournal。
 * @param {object[]} records
 * @param {{ verify?: boolean }} [options]
 */
export function fold(records, options = {}) {
  return replayJournal(Array.isArray(records) ? records : [], { verify: options.verify ?? false })
}

// ===================== DSL 适配（docs/04 风格 → 内核 DSL）=====================

/**
 * 是否 docs/04 风格 DSL（`nodes[].input/output`、无 start/end/code/condition/join 原生节点）。
 * @param {any} dsl
 * @returns {boolean}
 */
export function isLegacyDsl(dsl) {
  if (!isPlainObject(dsl) || !Array.isArray(dsl.nodes)) return false
  const types = new Set(dsl.nodes.map((node) => node?.type))
  const hasNativeControl = ['start', 'end', 'code', 'condition', 'join'].some((type) => types.has(type))
  if (hasNativeControl) return false
  return dsl.nodes.some((node) => isPlainObject(node?.input) || isPlainObject(node?.output))
}

/** legacy 适配器实际消费的 input.* / output.* 子键（与 adaptLegacyFlow 的映射逐条对应）。 */
const LEGACY_INPUT_KEYS_COMMON = Object.freeze(['prompt', 'agentOptions', 'outputSchema', 'inputs'])
const LEGACY_INPUT_KEYS_BY_TYPE = Object.freeze({
  judge: Object.freeze(['rubric', 'choices', 'labels', 'minConfidence', 'onInvalid', 'fallbackVar']),
  human_gate: Object.freeze(['choices', 'amendVarWhitelist']),
})
const LEGACY_OUTPUT_KEYS_COMMON = Object.freeze(['schema', 'extract', 'var'])

/**
 * 2026-12-03 / A1 线 F-6c（台账 §8.22）：docs/04 便捷形状里会被适配器**静默丢弃**的键路径清单——
 * 顶层 variables（legacy 只认 vars）、未映射的 input.* / output.* 子键（如文档承诺过的 input.cwd /
 * input.agentPreset）、onFailure（实现只消费 onError）。由 compile 经 options.legacyDroppedKeys 传给
 * validateFlowDefinition 做未消费守卫（只报错不改映射；补消费属 CR）。
 * @param {any} dsl
 * @returns {string[]}
 */
export function legacyDroppedKeys(dsl) {
  if (!isLegacyDsl(dsl)) return []
  const dropped = []
  if (isPlainObject(dsl.variables) && Object.keys(dsl.variables).length > 0) dropped.push('variables')
  dsl.nodes.forEach((node, index) => {
    if (!isPlainObject(node)) return
    const typeAllowed = new Set([
      ...LEGACY_INPUT_KEYS_COMMON,
      ...(LEGACY_INPUT_KEYS_BY_TYPE[node.type] ?? []),
    ])
    if (isPlainObject(node.input)) {
      for (const key of Object.keys(node.input)) if (!typeAllowed.has(key)) dropped.push(`nodes[${index}].input.${key}`)
    }
    if (isPlainObject(node.output)) {
      for (const key of Object.keys(node.output)) if (!LEGACY_OUTPUT_KEYS_COMMON.includes(key)) dropped.push(`nodes[${index}].output.${key}`)
    }
    if (Object.prototype.hasOwnProperty.call(node, 'onFailure')) dropped.push(`nodes[${index}].onFailure`)
  })
  return dropped
}

/**
 * 翻译 docs/04 风格 DSL 为内核 DSL（幂等：已是内核 DSL 则原样返回）。
 *
 * 映射：
 *   flow.vars              → variables
 *   flow.limits            → budgets（maxNodes / maxRunMs→maxWallClockMs / maxSessions 忽略）
 *   flow.defaults          → defaults（nodeTimeoutMs / onNoMatch）
 *   node.input.prompt      → config.prompt（执行器桥负责模板渲染）
 *   node.output.schema     → config.outputSchema
 *   node.output.var        → io.setVariables[var] = "@result"
 *   node.retry.maxAttempts → config.retry.max = maxAttempts - 1
 *   入度为 0 的节点自动挂到合成 start；出度为 0 的节点自动汇到合成 end
 *   flow.outputs           → end.value（obj 表达式）
 *
 * @param {any} dsl
 * @returns {any}
 */
export function adaptLegacyFlow(dsl) {
  if (!isLegacyDsl(dsl)) return dsl
  const sourceNodes = dsl.nodes
  const sourceEdges = Array.isArray(dsl.edges) ? dsl.edges : []
  /** @type {Map<string, { in: number, out: number }>} */
  const degrees = new Map(sourceNodes.map((node) => [node.id, { in: 0, out: 0 }]))
  for (const edge of sourceEdges) {
    if (!isPlainObject(edge)) continue
    if (degrees.has(edge.from)) degrees.get(edge.from).out += 1
    if (degrees.has(edge.to)) degrees.get(edge.to).in += 1
  }

  const START_ID = '__start'
  const END_ID = '__end'
  /** @type {any[]} */
  const nodes = [{ id: START_ID, type: 'start', title: 'start', config: {}, io: {} }]
  for (const node of sourceNodes) {
    const config = { executor: 'default' }
    if (isPlainObject(node.input)) {
      if (typeof node.input.prompt === 'string') config.prompt = node.input.prompt
      if (isPlainObject(node.input.agentOptions)) config.agentOptions = node.input.agentOptions
      if (isPlainObject(node.input.outputSchema)) config.outputSchema = node.input.outputSchema
      if (isPlainObject(node.input.inputs)) {
        config.__inputs = node.input.inputs
      }
    }
    if (isPlainObject(node.output)) {
      if (isPlainObject(node.output.schema)) config.outputSchema = node.output.schema
      // M1/T3（计划外一行，已登记 docs/11 §13 备注/evidence/m1/T3/README.md）：四级阶梯里
      // 只有「全文（text）」需要节点显式声明；把它从 docs/04 DSL 的 node.output.extract 下传为
      // 内核 config.outputExtract（其余级别按硬优先顺序自动尝试，无需声明）。
      if (node.output.extract === 'text') config.outputExtract = 'text'
    }
    // M1/T6（docs/04 §6.3）：judge 判定字段从 docs/04 风格 `input.*` 下传内核 config；
    // `output.var` 必填（可为 null=丢弃）由编译期 validateFlowDefinition(adaptedFromLegacy) 校验。
    if (node.type === 'judge') {
      if (isPlainObject(node.input)) {
        for (const field of ['rubric', 'choices', 'labels', 'minConfidence', 'onInvalid', 'fallbackVar']) {
          if (node.input[field] !== undefined) config[field] = node.input[field]
        }
      }
      if (isPlainObject(node.output) && Object.prototype.hasOwnProperty.call(node.output, 'var')) {
        config.__judgeOutputVar = node.output.var === null ? null : node.output.var
      }
    }
    if (typeof node.timeoutMs === 'number') config.timeoutMs = node.timeoutMs
    // M1/T7（docs/04 §6.8 / ADR-014）：human_gate 字段下传内核 config（prompt/choices/amendVarWhitelist
    // 在 docs/04 风格里属于 node.input；onReject/onTimeout/sideEffects 属于节点级声明）。
    if (node.type === 'human_gate') {
      if (isPlainObject(node.input)) {
        for (const field of ['prompt', 'choices', 'amendVarWhitelist']) {
          if (node.input[field] !== undefined) config[field] = node.input[field]
        }
      }
      for (const field of ['onReject', 'onTimeout', 'sideEffects']) {
        if (node[field] !== undefined) config[field] = node[field]
      }
    }
    if (isPlainObject(node.retry) && Number.isFinite(node.retry.maxAttempts)) {
      config.retry = {
        max: Math.max(0, Math.trunc(node.retry.maxAttempts) - 1),
        backoffMs: Number.isFinite(node.retry.backoffMs) ? node.retry.backoffMs : 0,
      }
    }
    if (typeof node.onError === 'string') config.onError = node.onError
    if (isPlainObject(node.config)) Object.assign(config, node.config)

    /** @type {Record<string, unknown>} */
    const setVariables = {}
    if (typeof node.output?.var === 'string' && node.output.var !== '') {
      setVariables[node.output.var] = '@result'
    }
    nodes.push({
      id: node.id,
      type: node.type ?? 'session',
      title: node.label ?? node.title ?? node.name ?? node.id,
      config,
      io: {
        inputs: isPlainObject(node.input?.inputs) ? node.input.inputs : {},
        outputs: isPlainObject(node.output?.outputs) ? node.output.outputs : {},
        setVariables,
      },
    })
  }

  /** @type {any[]} */
  const edges = []
  for (const edge of sourceEdges) {
    if (!isPlainObject(edge) || typeof edge.from !== 'string' || typeof edge.to !== 'string') continue
    edges.push({
      from: edge.from,
      to: edge.to,
      ...(edge.when !== undefined ? { when: translateLegacyExpr(edge.when) } : {}),
    })
  }
  for (const node of sourceNodes) {
    const degree = degrees.get(node.id)
    if (degree && degree.in === 0) edges.push({ from: START_ID, to: node.id })
    if (degree && degree.out === 0) edges.push({ from: node.id, to: END_ID })
  }

  /** @type {Record<string, unknown>} */
  const endConfig = {}
  const legacyOutputs = translateLegacyOutputs(dsl.outputs)
  if (legacyOutputs !== null) endConfig.value = legacyOutputs

  nodes.push({ id: END_ID, type: 'end', title: 'end', config: endConfig, io: {} })

  const limits = isPlainObject(dsl.limits) ? dsl.limits : {}
  /** @type {Record<string, number>} */
  const budgets = {}
  if (Number.isFinite(limits.maxNodes)) budgets.maxNodes = limits.maxNodes
  if (Number.isFinite(limits.maxRunMs)) budgets.maxWallClockMs = limits.maxRunMs
  if (Number.isFinite(limits.maxConcurrency)) budgets.maxConcurrency = limits.maxConcurrency
  if (Number.isFinite(limits.maxLoopIterations)) budgets.maxLoopIterations = limits.maxLoopIterations

  /** @type {Record<string, unknown>} */
  const defaults = {}
  if (isPlainObject(dsl.defaults)) {
    if (Number.isFinite(dsl.defaults.nodeTimeoutMs)) defaults.nodeTimeoutMs = dsl.defaults.nodeTimeoutMs
    if (dsl.defaults.onNoMatch === 'fail' || dsl.defaults.onNoMatch === 'succeed') defaults.onNoMatch = dsl.defaults.onNoMatch
  }

  return {
    id: dsl.id,
    ...(typeof dsl.name === 'string' ? { title: dsl.name } : {}),
    dslVersion: typeof dsl.dslVersion === 'string' ? dsl.dslVersion : '0.1',
    variables: isPlainObject(dsl.vars) ? dsl.vars : {},
    // M1/T7：docs/04 风格 DSL 的 permissions 透传（minimal tier；T8 接管完整 permTier）
    ...(isPlainObject(dsl.permissions) ? { permissions: cloneJson(dsl.permissions) } : {}),
    ...(Object.keys(budgets).length > 0 ? { budgets } : {}),
    ...(Object.keys(defaults).length > 0 ? { defaults } : {}),
    nodes,
    edges,
    /** 保留原始 outputs 规格供 RunSnapshot 使用（引擎不消费） */
    __legacyOutputs: isPlainObject(dsl.outputs) ? dsl.outputs : {},
  }
}

/**
 * 旧版表达式翻译：`{"var":"vars.x"}` / `{"var":"nodes.A.output"}` → `"@vars.x"` / `"@nodes.A.output"`。
 * 其余算子对象递归翻译（算子名保持一致）。
 * @param {any} expr
 * @returns {any}
 */
export function translateLegacyExpr(expr) {
  if (Array.isArray(expr)) return expr.map((item) => translateLegacyExpr(item))
  if (!isPlainObject(expr)) return expr
  const keys = Object.keys(expr)
  if (keys.length === 1) {
    const key = keys[0]
    const value = expr[key]
    if ((key === 'var' || key === 'ref') && typeof value === 'string') {
      return value.startsWith('@') ? value : `@${value}`
    }
    if (key === 'literal') return expr
    if (key === 'obj' && isPlainObject(value)) {
      /** @type {Record<string, unknown>} */
      const out = {}
      for (const [subKey, subValue] of Object.entries(value)) out[subKey] = translateLegacyExpr(subValue)
      return { obj: out }
    }
    if (Array.isArray(value)) return { [key]: value.map((item) => translateLegacyExpr(item)) }
    return { [key]: translateLegacyExpr(value) }
  }
  return expr
}

/**
 * flow.outputs → end.value 的 `obj` 表达式。
 * @param {any} outputs
 * @returns {any}
 */
function translateLegacyOutputs(outputs) {
  if (!isPlainObject(outputs) || Object.keys(outputs).length === 0) return null
  /** @type {Record<string, unknown>} */
  const obj = {}
  for (const [key, spec] of Object.entries(outputs)) {
    if (typeof spec === 'string') {
      obj[key] = spec.startsWith('@') ? spec : `@${spec}`
      continue
    }
    if (isPlainObject(spec) && typeof spec.var === 'string') {
      obj[key] = spec.var.startsWith('@') ? spec.var : `@${spec.var}`
      continue
    }
    if (isPlainObject(spec) && spec.var === null) {
      obj[key] = null
      continue
    }
    obj[key] = { literal: spec ?? null }
  }
  return { obj }
}

/**
 * 任意 DSL → 编译结果（供 createEngine 使用；失败抛 FlowError）。
 * URE/T-U34（D1/R1）：`engineFace` 只在显式 'dag' 时透传给校验器（session 节点 config.verify 等 dag 面键）；
 * 缺省/`'flow'` 保持 M1 行为逐字节不变（与公开 compile 的透传口径一致）。面值闭集校验在适配层 run() 入口。
  * URE/T-U15a：`skillCatalog` = 已 normalize 的目录记录（createEngine 从 config.skillCatalog 的
  * { catalog, sha256 } 包装归一后传入；
 * undefined → null = 未配置目录，静态 id 落 E_SKILL_CATALOG_MISSING）。
 * @param {any} dsl
 * @param {'flow' | 'dag'} [engineFace]
 * @param {ReturnType<typeof normalizeSkillCatalog> | null} [skillCatalog]
 * @returns {{ flow: object, graph: object, dslVersion: string, rawDsl: any, legacyOutputs: object }}
 */
function compileForEngine(dsl, engineFace = 'flow', skillCatalog = null) {
  const rawDsl = isPlainObject(dsl) ? dsl : {}
  const adaptedFromLegacy = isLegacyDsl(dsl)
  const adapted = adaptDsl(dsl)
  const { flow, graph } = validateFlowDefinition(adapted, {
    adaptedFromLegacy,
    legacyDroppedKeys: adaptedFromLegacy ? legacyDroppedKeys(dsl) : [],
    // URE/T-U34：只在显式 'dag' 时透传（其余取值保持 undefined → flow 面编译）。
    engineFace: engineFace === 'dag' ? 'dag' : undefined,
    skillCatalog,
  })
  return {
    flow,
    graph,
    dslVersion: flow.dslVersion ?? '0.1',
    rawDsl, // 保留原始 DSL（journal 快照 / resume 用）
    legacyOutputs: isPlainObject(adapted.__legacyOutputs) ? adapted.__legacyOutputs : {},
  }
}

/**
 * 统一入口：只在需要时做 docs/04 风格翻译。
 * @param {any} dsl
 */
function adaptDsl(dsl) {
  return adaptLegacyFlow(dsl)
}

// ===================== DSH 集成工厂 =====================

/** 从 journal 记录里取 run/created 的原始 DSL 快照。 */
function dslFromJournal(entries) {
  const created = entries.find((entry) => entry.event === JOURNAL_EVENT.RUN_CREATED)
  const dsl = created?.payload?.dsl
  return isPlainObject(dsl) ? dsl : null
}

/**
 * URE/T-U34 修复（Lead 裁定）：从账本 run/created.payload.engineFace 取引擎面——**账本是面的唯一事实源**。
 * 旧 journal（T-U02 之前）无该键 → 'flow'（M1 行为，不静默改判）；账本损坏/缺 run/created 由调用方 fail-closed。
 * @param {object[]} entries
 * @returns {'flow' | 'dag'}
 */
function engineFaceFromJournal(entries) {
  const created = entries.find((entry) => entry.event === JOURNAL_EVENT.RUN_CREATED)
  const face = created?.payload?.engineFace
  return face === 'dag' ? 'dag' : 'flow'
}

/** 清理 undefined 字段，保证快照可直接 JSON 序列化。 */
function prune(value) {
  if (Array.isArray(value)) return value.map((item) => prune(item))
  if (!isPlainObject(value)) return value
  /** @type {Record<string, unknown>} */
  const out = {}
  for (const [key, item] of Object.entries(value)) {
    if (item === undefined) continue
    out[key] = prune(item)
  }
  return out
}

/** 适配层合成的隐式节点（不在用户 DSL 中声明，快照中过滤展示）。 */
const SYNTHETIC_NODE_IDS = new Set(['__start', '__end'])

/**
 * 引擎 run 结果 → 集成层 RunSnapshot（集成契约形状）。
 * @param {any} result
 * @param {{ dslVersion?: string, legacyOutputs?: any }} [extras]
 */
export function toRunSnapshot(result, extras = {}) {
  const legacyOutputs = isPlainObject(extras.legacyOutputs) ? extras.legacyOutputs : {}
  let outputs = result.outputs
  if (!outputs && Object.keys(legacyOutputs).length > 0) {
    /** @type {Record<string, unknown>} */
    const mapped = {}
    for (const [key, spec] of Object.entries(legacyOutputs)) {
      const raw = typeof spec === 'string' ? spec : isPlainObject(spec) && typeof spec.var === 'string' ? spec.var : null
      if (raw === null) {
        mapped[key] = null
        continue
      }
      const match = /^nodes\.([^.]+)\.output(?:\.(.+))?$/.exec(raw)
      if (match) {
        const nodeOutput = result.nodes?.[match[1]]?.output
        mapped[key] = match[2] ? getByPath(nodeOutput, match[2]) : nodeOutput
        continue
      }
      const varMatch = /^vars\.([^.]+)$/.exec(raw)
      mapped[key] = varMatch ? result.variables?.[varMatch[1]] : null
    }
    outputs = mapped
  }
  return prune({
    runId: result.runId,
    flowId: result.flowId,
    flowName: result.flowName,
    dslVersion: extras.dslVersion ?? '0.1',
    graphHash: result.flowHash,
    engine: 'flow-core',
    status: result.status,
    startedAt: result.startedAt,
    endedAt: result.endedAt,
    durationMs: result.stats?.durationMs,
    journalPath: result.journal?.path,
    nodes: (result.nodeList ?? [])
      .filter((node) => !SYNTHETIC_NODE_IDS.has(node.nodeId))
      .map((node) => ({
        id: node.nodeId,
        type: node.type,
        label: node.title,
        status: node.status,
        attempts: node.attempts,
        sessionId: node.sessionId ?? undefined,
        durationMs: node.durationMs ?? undefined,
        output: node.output ?? undefined,
        error: node.error ?? undefined,
        // M1/T8（ADR-012 规则 6）：nodes[].permTier（节点级生效档）
        ...(node.permTier !== undefined ? { permTier: node.permTier } : {}),
      })),
    vars: result.variables,
    outputs: outputs ?? {},
    // M1/T8（ADR-012 规则 6）：permTier 冻结/回显（flow_status.permTier 形状由插件补 judgeRoute）
    ...(result.permTier !== undefined ? { permTier: result.permTier } : {}),
    callerOrigin: result.callerOrigin ?? 'unknown',
    ...(result.permissions !== undefined ? { permissions: result.permissions } : {}),
    ...(result.permTierFallback !== undefined ? { permTierFallback: result.permTierFallback } : {}),
    // M1/T7（ADR-014）：gate 生命周期投影（SUSPENDED 返回含 open gate；`expired` 为读侧派生标记）
    gates: Array.isArray(result.gates) && result.gates.length > 0 ? result.gates : undefined,
    stats: result.stats,
    error: result.error ?? undefined,
    errorCode: result.error?.code,
    // URE/T-U34（Lead 裁定 A，2026-12-07）：引擎本体 dag 面结果带计划层 `tree`（T-U24 `_planTree`）才投影；
    // flow 面结果无该键 → 快照不出现 `tree`（缺省形状不变）。`status()` 走 snapshotFromReplay（本体不产出 tree），
    // 不为对称造键——dag_status 无 tree 属已知残留（登记见 T-U34 证据）。
    ...(result.tree !== undefined ? { tree: result.tree } : {}),
    // PR-04（D-14）：cycle 域只读投影——引擎 dag 面结果带 `cycles`（回边域非空才出现）才透传；
    // flow 面结果无该键 → 快照形状不变。
    ...(result.cycles !== undefined ? { cycles: result.cycles } : {}),
    alreadyCompleted: result.alreadyCompleted === true ? true : undefined,
  })
}

/** fold 结果 → RunSnapshot（status/list 用，不执行）。 */
function snapshotFromReplay({ runId, entries, replay, journalPath: filePath, engine }) {
  // T-U07b 阶段 1（Lead 裁定 A1，2026-12-13；同日 Lead 读码修正）：根表隔离只对「节点表」做——子层事件
  // （`payload.path` 为字符串且非根路径）不进根层 fold：根层 `nodes`（nodeStates/sessionIds/各节点
  // permTier）/ `vars`（子层写变量不回写父）/ `final` 只由根层事件构成，子层 start/end 等同名节点不再污染
  // 根表。run 级读面【用整本 replay】：`lastSeq`（账本尾序号，完整性/新鲜度）、`stats`（dag 面预算 = 根
  // 总量口径 U-R04a，运行期统计含子层）、`gates` 与挂起判定（子层 human_gate 的 gate/* 事件带 path，
  // 必须可见；任一层存在 pending gate → suspended）。flow 面 / 无 path 事件零影响（过滤为恒等时沿用传入
  // replay，行为不变）；写侧账本不动（子层事件仍完整入账）。
  // T-U07b 3e（Lead 13:39 裁定，回归修复）：根路径从账本取——U-30 路径级语义下根 run 可带非根
  // `run.options.path`（如 '/R-T11-PARENT/child'），此时**全部**事件（含 run/created、run/ended）都带
  // `payload.path = 根路径`。旧行 `entryPath !== '/'` 会把整本账本滤空 → 空根 fold（status running、
  // 节点全 pending、permTier fallback——ure-read-authz [T11] 实测回归）。修复：rootPath 取
  // `run/created.payload.path`（字符串则用之，缺省 '/'）；根层事件 = path 非字符串（M1 flow 面）
  // 或 === rootPath；子层 = 字符串且以 rootPath + '/' 为前缀（rootPath '/' 时前缀恰 '/'；边界用
  // `rootPath + '/'` 防 '/ab' 被当成 '/a' 的子层——此类路径只可能来自同 run 的嵌套子计划，均以
  // rootPath 为前缀）。run/created 自身 path 恒 === rootPath（或不带 path）→ 永远进根表。
  const created = entries.find((entry) => entry.event === JOURNAL_EVENT.RUN_CREATED)
  const createdPath = created?.payload?.path
  const rootPath = typeof createdPath === 'string' && createdPath !== '' ? createdPath : '/'
  const childPrefix = rootPath === '/' ? '/' : `${rootPath}/`
  const rootLevelEntries = entries.filter((entry) => {
    const entryPath = entry?.payload?.path
    if (typeof entryPath !== 'string') return true
    if (entryPath === rootPath) return true
    return !entryPath.startsWith(childPrefix)
  })
  const rootReplay = rootLevelEntries.length === entries.length ? replay : fold(rootLevelEntries)
  // PR-04（D-14）：根层 cycle 域只读视图（fold 的 `cycles` Map → 最小形状数组；空则快照不出现 `cycles` 键）。
  const cycleViews = [...(rootReplay.cycles?.values?.() ?? [])].map((region) =>
    prune({
      regionId: region.regionId,
      status: region.status,
      traversals: region.traversals ?? 0,
      ...(region.iterations !== undefined ? { iterations: region.iterations } : {}),
      ...(region.iteration !== undefined ? { iteration: region.iteration } : {}),
      ...(region.reason !== undefined ? { reason: region.reason } : {}),
    }),
  )
  const flowId = created?.payload?.flowId ?? rootReplay.flowId ?? null
  const nodes = (created?.payload?.nodes ?? [])
    .filter((nodeInfo) => !SYNTHETIC_NODE_IDS.has(nodeInfo.id))
    .map((nodeInfo) => {
      const state = rootReplay.nodeStates.get(nodeInfo.id)
      return prune({
        id: nodeInfo.id,
        type: nodeInfo.type,
        label: nodeInfo.title,
        status: state?.status ?? 'pending',
        attempts: state?.attempts ?? 0,
        sessionId: rootReplay.sessionIds.get(nodeInfo.id) ?? state?.sessionId ?? undefined,
        output: state?.output ?? undefined,
        error: state?.error ?? undefined,
        // M1/T8：节点级生效档（读侧以冻结载荷为准；缺失/损坏由 replay 强制 safe）
        permTier: nodeTierOf(rootReplay.permissions, nodeInfo.id),
      })
    })
  const final = rootReplay.final
  // M1/T7（ADR-014）：SUSPENDED 是非终态（无 run/ended + 存在 open gate）；不得误判为 running/interrupted/收口。
  // T-U07b/A1 修正：挂起判定与 gates 视图看全部层（子层 human_gate 的 gate/* 事件带 path）。
  const pending = Array.isArray(replay.pendingGates) ? replay.pendingGates : []
  const status =
    final?.status ?? (pending.length > 0 ? 'suspended' : replay.interrupted.length > 0 ? 'interrupted' : 'running')
  // 惰性超时（ADR-014 规则 4）：读路径只**标记** `expired:true`，绝不写 journal / 不取写锁。
  // 时钟经 clock.js 注入（architecture 红线：src/ 不直调 Date.now）。
  const now = systemClock().now()
  const gates = sortGates([...(replay.gates?.values?.() ?? [])]).map((gate) => gateView(gate, now))
  return prune({
    runId,
    flowId,
    flowName: created?.payload?.flowName ?? flowId,
    dslVersion: created?.payload?.dslVersion ?? '0.1',
    graphHash: created?.payload?.flowHash ?? rootReplay.flowHash ?? undefined,
    engine,
    status,
    startedAt: created ? new Date(created.ts).toISOString() : undefined,
    endedAt: final ? new Date(entries[entries.length - 1].ts).toISOString() : undefined,
    durationMs: final?.durationMs,
    journalPath: filePath,
    nodes,
    vars: rootReplay.variables,
    outputs: final?.result ?? {},
    ...(gates.length > 0 ? { gates } : {}),
    // M1/T8（ADR-012）：permTier 只读回显（读侧缺失/损坏 → forced safe + permTierFallback 原因）
    permTier: permissionView(rootReplay.permissions),
    callerOrigin: rootReplay.permissions?.callerOrigin ?? 'unknown',
    ...(rootReplay.permTierFallback ? { permTierFallback: rootReplay.permTierFallback } : {}),
    stats: {
      // T-U07b/A1 修正：运行期统计用整本 replay（dag 面预算 = 根总量口径 U-R04a，含子层执行数）。
      nodeExecutions: replay.nodeExecutionCount,
      retries: replay.retryCount,
      durationMs: replay.durationMsSoFar,
    },
    error: final?.error ?? undefined,
    errorCode: final?.error?.code,
    // T-U07b/A1 修正：lastSeq 是账本最后序号（完整性/新鲜度读面），用整本 replay。
    lastSeq: replay.lastSeq,
    // PR-04（D-14）：cycle 域只读投影（`cycle/rearm`|`cycle/exit` 折叠出的根层域状态；仅 dag 面
    // 账本会产生 cycle 事件 → flow 面账本 cycles 恒空 → 快照形状不变；子层域事件被根表隔离滤除）。
    ...(cycleViews.length > 0 ? { cycles: cycleViews } : {}),
  })
}

/** run 的四个终态（终态 run 的等待表恒空）。 */
const WAITING_FINAL_STATUSES = new Set([
  RUN_STATUS.SUCCEEDED,
  RUN_STATUS.FAILED,
  RUN_STATUS.COMPLETED_WITH_ERRORS,
  RUN_STATUS.CANCELLED,
])

/**
 * URE/T-U05（docs/17 AC-FR-U04-1）：给 dag 面 run 的快照挂 `waiting[]` 读面（等待子 run / 等待人工门的受保护会话）。
 * - 只有 `run/created.payload.engineFace === 'dag'` 的 run 带该键（flow 面返回形状不变）；
 * - 等待表从账本派生（`gate/waiting` 登记、裁决/取消/过期释放）；旧账本没有 `gate/waiting` 时以 replay 的
 *   open gate 兜底合成；终态恒 `[]`。
 * @param {object} snapshot
 * @param {{ entries: object[], replay: object }} read
 */
function attachWaiting(snapshot, read) {
  const entries = Array.isArray(read?.entries) ? read.entries : []
  const created = entries.find((entry) => entry?.event === JOURNAL_EVENT.RUN_CREATED)
  if (created?.payload?.engineFace !== 'dag') return
  // 根 run 的 `run/created` 不带 path（P0 只有根计划）；缺省 `/`，与引擎 `resolveRecordedIdentity` 同口径。
  const runPath = typeof created.payload.path === 'string' && created.payload.path !== '' ? created.payload.path : '/'
  snapshot.waiting = WAITING_FINAL_STATUSES.has(snapshot.status)
    ? []
    : deriveWaiting(entries, { events: WAITING_EVENTS, pendingGates: read.replay?.pendingGates, path: runPath })
}

/**
 * 创建 flow-core 引擎（集成层 `core-adapter.js` 契约）。
 *
 * @param {{
 *   executor: { run: (nodeSpec: any, input: any, scope: any) => Promise<any>, adopt?: Function, kind?: string },
 *   config?: {
 *     nodeTimeoutMs?: number, maxNodes?: number, maxRunMs?: number, storageDir?: string,
 *     judgeRoute?: { provider?: string, model?: string, [key: string]: unknown },
 *     skillCatalog?: unknown,
 *   },
 *   log?: (message: string) => void,
 * }} options
 * @returns {{
 *   kind: 'flow-core',
 *   run: (request: any) => Promise<any>,
 *   resume: (request: any) => Promise<any>,
 *   status: (request: any) => Promise<any>,
 *   list: (request: any) => Promise<{ runs: any[] }>,
 *   judgeRoute?: object,
 * }}
 */
export function createEngine({ executor, config = {}, log = () => {} }) {
  if (!executor || typeof executor.run !== 'function') {
    const error = new Error('createEngine({executor}) 需要 executor.run(nodeSpec, input, scope)')
    Object.assign(error, { code: ERROR_CODES.E_NODE_EXECUTOR_MISSING })
    throw error
  }
  const bridge = createBridgeExecutor({ executor, log })
  // M1/T6（docs/04 §6.3 / §18-D5）：judge 节点的缺省模型路由（建议异族）。只在内核侧读取，
  // 不接插件 config——插件侧的透传/回显属 T6 Phase-2。非法形状 fail-closed（不静默忽略）。
  let judgeRoute
  if (config.judgeRoute !== undefined) {
    if (!isPlainObject(config.judgeRoute)) {
      flowError(ERROR_CODES.E_FLOW_CONFIG, 'config.judgeRoute 必须是对象（{ provider?, model? }）', {
        received: typeof config.judgeRoute,
      })
    }
    judgeRoute = cloneJson(config.judgeRoute)
  }
  const judge = createJudgeExecutor({ executor: bridge, ...(judgeRoute !== undefined ? { judgeRoute } : {}), log })
  // URE/T-U15a（复核修复 P2-2）：节点技能模板目录——config.skillCatalog 只接受 { catalog, sha256 }
  // 包装（catalog = 原始记录 { catalogId, version, templates }；sha256 = 64 位十六进制目录指纹；
  // 裸记录/缺 sha256/非法 sha256 → E_FLOW_CONFIG fail-closed）。校验/归一在内核唯一实现
  // （unwrapSkillCatalogRef + normalizeSkillCatalog）；未提供 = null（编译期静态 id →
  // E_SKILL_CATALOG_MISSING；无 skills 的 DSL 零影响）。
  // 归一后经引擎选项进运行期（run/resume 同源），并以 options.skillCatalog 供编译（compileForEngine 三参）。
  let skillCatalog = null
  if (config.skillCatalog !== undefined) {
    const ref = unwrapSkillCatalogRef(config.skillCatalog)
    if (ref === null) {
      flowError(ERROR_CODES.E_FLOW_CONFIG, 'config.skillCatalog 必须是 { catalog, sha256 } 包装（catalog = 目录记录；sha256 = 64 位小写十六进制目录指纹；裸记录/缺 sha256/非法 sha256 均拒绝）', {
        errors: [{ path: 'config.skillCatalog', code: ERROR_CODES.E_SKILL_CATALOG_INVALID, message: '缺少合法的 { catalog, sha256 } 包装形状' }],
      })
    }
    try {
      skillCatalog = { catalog: normalizeSkillCatalog(ref.catalog), sha256: ref.sha256 }
    } catch (err) {
      // 部署配置不合法 → E_FLOW_CONFIG fail-closed（judgeRoute 同口径）；逐条违规保留在 details.errors。
      if (!(err instanceof FlowError)) throw err
      flowError(ERROR_CODES.E_FLOW_CONFIG, 'config.skillCatalog 不合法（见 details.errors）', { errors: err.details?.errors ?? [] })
    }
  }
  /** @type {Record<string, number>} */
  const budgets = {}
  if (Number.isFinite(config.nodeTimeoutMs)) budgets.defaultNodeTimeoutMs = config.nodeTimeoutMs
  if (Number.isFinite(config.maxNodes)) budgets.maxNodes = config.maxNodes
  if (Number.isFinite(config.maxRunMs)) budgets.maxWallClockMs = config.maxRunMs
  // M1/T9（§18-D6）：并发三层取 min 的部署侧输入（config → 引擎选项；非法值由 FlowEngine 构造期 E_FLOW_CONFIG 拒绝）。
  // 只有确认为数字时才透传，避免 undefined/非数字污染引擎缺省（DSL 声明侧 HB-7 硬帽仍由编译期执行）。
  const concurrencyOptions = {}
  if (Number.isFinite(config.maxConcurrency)) concurrencyOptions.maxConcurrency = config.maxConcurrency
  if (Number.isFinite(config.hostMaxActiveSubagents)) concurrencyOptions.hostMaxActiveSubagents = config.hostMaxActiveSubagents
  if (Number.isFinite(config.concurrencySafetyMargin)) concurrencyOptions.concurrencySafetyMargin = config.concurrencySafetyMargin
  const engine = new FlowEngine({
    executors: { default: bridge, session: bridge, judge },
    budgets,
    log,
    // URE/T-U15a：技能模板目录（null = 未配置；engine.js 运行期经 ctx 透出执行器桥）。
    ...(skillCatalog !== null ? { skillCatalog } : {}),
    ...concurrencyOptions,
  })
  /** 给 RunSnapshot 挂 judgeRoute 回显（flow_status 经工具层原样透出；Phase-2 消费）。 */
  const withJudgeRoute = (snapshot) => {
    if (judgeRoute !== undefined && snapshot !== null && typeof snapshot === 'object') snapshot.judgeRoute = cloneJson(judgeRoute)
    return snapshot
  }
  const defaultStorageDir = () => config.storageDir ?? '.flow-runs'
  const journalDirFor = (/** @type {string | undefined} */ storageDir) =>
    path.join(storageDir ?? defaultStorageDir(), 'runs')

  /** 读 journal（只读，不执行）。 */
  const readRun = (/** @type {string} */ runId, /** @type {string|undefined} */ storageDir) => {
    const dir = journalDirFor(storageDir)
    const filePath = path.join(dir, `${runId}.jsonl`)
    if (!fs.existsSync(filePath)) return null
    const read = readJournal({ dir, runId })
    return { ...read, replay: fold(read.entries) }
  }

  return {
    kind: 'flow-core',
    // M1/T6：judge 缺省模型路由（Phase-2 插件 flow_status 回显直接消费；未配置时缺省省略）。
    ...(judgeRoute !== undefined ? { judgeRoute: cloneJson(judgeRoute) } : {}),

    /**
     * 执行一个 flow（前台语义：返回时 run 已收口或已失败）。
     * @param {{ flow: any, inputs?: object, runId?: string, parentAgent?: any, cwd?: string, storageDir?: string, signal?: AbortSignal, queuedAt?: number, engineFace?: 'flow' | 'dag', callerSessionId?: string, callerLineage?: string[] }} request
     *   `queuedAt`（URE/T-U06）：调用方进入执行槽排队的时刻（毫秒，引擎时钟域）；内核冻结进 run/created.payload.queuedAt。
     *   `engineFace`（URE/T-U34/D1）：引擎面由入口工具铸造（AI-9），缺省 'flow'（既有行为不变）；闭集外 → E_USAGE fail-closed
     *   （先于编译、零副作用，与引擎本体入口同口径）。'dag' → 按 dag 面编译并透传内核（run/created.payload.engineFace 取锁前冻结）。
     *   `callerSessionId`/`callerLineage`（URE/T-U34/D1，仅透传不接线——插件侧接线归 T-U20-P）：调用方会话身份，
     *   内核仅在 dag 面读取（单编排根守卫 _guardNestedRoot）。
     *   URE/T-U22（P-5）：dag 面另将发起会话 id 冻结进 `run/created.payload.initiatorSessionId`
     *   （callerSessionId ?? callerLineage[0] ?? null；无身份 = null，键恒在；flow 面不落该键）——
     *   读授权（list/status 归属过滤）的归属锚点，仅由插件读侧消费。
     *   `grants`（URE/T-U28 插件侧 K 侧补丁，仅 dag 面）：节点工具授权闭包，原样透传内核
     *   normalizeGrantClosure 校验（非法值 → E_USAGE 具名直通，不静默丢弃）；未传 = 内核缺省（空闭集）。
     */
    async run(request = {}) {
      const { flow, inputs = {}, runId, parentAgent, cwd, storageDir, signal } = request
      // URE/T-U34（R1）：面值闭集 fail-closed（缺省 'flow'；不传/传 'flow' 时请求形状与 M1 完全一致）。
      const engineFace = request.engineFace === undefined ? 'flow' : request.engineFace
      if (engineFace !== 'flow' && engineFace !== 'dag') {
        flowError(ERROR_CODES.E_USAGE, `run() 的 engineFace 必须是 'flow' 或 'dag'（收到 ${JSON.stringify(engineFace) ?? String(engineFace)}）`, {
          received: engineFace ?? null,
        })
      }
      let compiled
      try {
        compiled = compileForEngine(flow, engineFace, skillCatalog === null ? null : skillCatalog.catalog)
      } catch (err) {
        const info = err instanceof FlowError ? err : normalizeError(err)
        return prune({
          runId: runId ?? null,
          flowId: isPlainObject(flow) ? flow.id : null,
          status: 'failed',
          engine: 'flow-core',
          nodes: [],
          error: { code: info.code, message: info.message, details: info.details },
          errorCode: info.code,
        })
      }
      // M1/T4（ADR-011 §10 / ADR-018）：把插件层的存储留痕 / 流程来源 / 锚点引用 / create 钩子传入内核。
      const result = await engine.run(
        { flow: compiled.flow, graph: compiled.graph, rawDsl: compiled.rawDsl },
        {
          ...(runId !== undefined ? { runId } : {}),
          variables: inputs,
          ...(signal !== undefined ? { signal } : {}),
          journalDir: journalDirFor(storageDir),
          executorContext: { parentAgent, cwd },
          ...(request.storage !== undefined ? { storage: request.storage } : {}),
          ...(request.flowSource !== undefined ? { flowSource: request.flowSource } : {}),
          ...(request.anchorRef !== undefined ? { anchorRef: request.anchorRef } : {}),
          ...(typeof request.onRunCreated === 'function' ? { onRunCreated: request.onRunCreated } : {}),
          // M1/T7（ADR-014）：gate 裁决通道（approval 端口由插件 lib/approval-port.js 适配后注入）
          ...(request.approvalPort !== undefined && request.approvalPort !== null ? { approvalPort: request.approvalPort } : {}),
          // M1/T8（ADR-012 callerOrigin ceiling）：插件在 flow_run 入口解析 callerOrigin/callerTier；
          // 引擎入口取 min 并冻结（节点会话新起 run 不得高于父 run 档位）。
          ...(request.callerTier !== undefined && request.callerTier !== null ? { callerTier: request.callerTier } : {}),
          ...(request.callerOrigin !== undefined && request.callerOrigin !== null ? { callerOrigin: request.callerOrigin } : {}),
          ...(typeof request.onNodeSessionSpawned === 'function' ? { onNodeSessionSpawned: request.onNodeSessionSpawned } : {}),
          // URE/T-U06（docs/16 U-R20；K 侧补丁）：插件层执行槽排队观测——入队时刻透传给内核，
          // 由 T-U02 槽位冻结进 run/created.payload.queuedAt（非有限数不透传 → 内核记 null）。
          ...(Number.isFinite(request.queuedAt) ? { queuedAt: request.queuedAt } : {}),
          // URE/T-U34（D1/AI-9）：引擎面铸造后透传内核（仅 'dag' 需要显式带——'flow' 保持不传，引擎缺省即 'flow'，
          // flow 面请求形状不变）。
          ...(engineFace === 'dag' ? { engineFace: 'dag' } : {}),
          // URE/T-U34（D1，仅透传不接线）：调用方会话身份（内核仅 dag 面单编排根守卫读取；空串/非数组不透传）。
          ...(typeof request.callerSessionId === 'string' && request.callerSessionId.length > 0
            ? { callerSessionId: request.callerSessionId }
            : {}),
          ...(Array.isArray(request.callerLineage) ? { callerLineage: request.callerLineage } : {}),
          // URE/T-U28（插件侧 K 侧补丁）：grants 只要定义即原样透传（形状校验归内核 normalizeGrantClosure，
          // 非法 → E_USAGE 具名直通；不静默丢弃）。
          ...(request.grants !== undefined ? { grants: request.grants } : {}),
        },
      )
      const snapshot = toRunSnapshot(result, {
        dslVersion: compiled.dslVersion,
        legacyOutputs: compiled.legacyOutputs,
      })
      snapshot.flowName = compiled.flow.title
      return withJudgeRoute(snapshot)
    },

    /**
     * 从 journal 恢复续跑（flow 快照取自 run/created.dsl，无需重新传入 DSL）。
     * URE/T-U34 修复（Lead 裁定）：引擎面按**账本** `run/created.payload.engineFace` 还原并据此编译/透传
     * （dag 面 run 恢复后仍是 dag 面：dag 专属 DSL〔config.verify 等〕不得因按 flow 面编译而被拒；
     * 新落账事件仍带审计字段）。请求带 `engineFace` 且与账本不一致 → `E_USAGE`（零副作用）；不带 → 以账本为准。
     * @param {{ runId: string, parentAgent?: any, cwd?: string, storageDir?: string, signal?: AbortSignal, engineFace?: 'flow' | 'dag' }} request
     */
    async resume(request = {}) {
      const { runId, parentAgent, cwd, storageDir, signal } = request
      let read
      try {
        read = readRun(runId, storageDir)
      } catch (err) {
        const info = err instanceof FlowError ? err : normalizeError(err)
        return prune({
          runId,
          status: 'failed',
          engine: 'flow-core',
          nodes: [],
          error: { code: info.code, message: info.message, details: info.details },
          errorCode: info.code,
        })
      }
      if (read === null) {
        return prune({
          runId,
          status: 'unknown',
          engine: 'flow-core',
          nodes: [],
          error: { code: 'E_JOURNAL_MISSING', message: `找不到 run ${runId} 的 journal（storageDir=${journalDirFor(storageDir)}）` },
          errorCode: 'E_JOURNAL_MISSING',
        })
      }
      const dsl = dslFromJournal(read.entries)
      if (dsl === null) {
        return prune({
          runId,
          status: 'failed',
          engine: 'flow-core',
          nodes: [],
          error: { code: 'E_JOURNAL_CORRUPT', message: 'journal 缺少 run/created.dsl 快照，无法 resume' },
          errorCode: 'E_JOURNAL_CORRUPT',
        })
      }
      // URE/T-U34 修复（Lead 裁定）：面以账本为唯一事实源。请求带 engineFace 且与账本不一致 → E_USAGE
      // （编译/取锁之前 fail-closed、零副作用；闭集外同样 E_USAGE——与 run() 入口同口径）。
      const ledgerFace = engineFaceFromJournal(read.entries)
      if (request.engineFace !== undefined) {
        if (request.engineFace !== 'flow' && request.engineFace !== 'dag') {
          flowError(ERROR_CODES.E_USAGE, `resume() 的 engineFace 必须是 'flow' 或 'dag'（收到 ${JSON.stringify(request.engineFace) ?? String(request.engineFace)}）`, {
            received: request.engineFace ?? null,
          })
        }
        if (request.engineFace !== ledgerFace) {
          flowError(
            ERROR_CODES.E_USAGE,
            `resume() 的 engineFace 与账本不一致（请求 ${request.engineFace}，账本 run/created.payload.engineFace=${ledgerFace}；账本是面的唯一事实源，不带 engineFace 即以账本为准）`,
            { runId, requested: request.engineFace, ledger: ledgerFace },
          )
        }
      }
      let compiled
      try {
        // URE/T-U34 修复：按账本面编译（dag 专属 DSL 不再因 flow 面编译被拒）。
        // URE/T-U15a：编译带部署目录（挂起态 resume 亦做静态校验；目录变更 → 版本不符 fail-closed）。
        compiled = compileForEngine(dsl, ledgerFace, skillCatalog === null ? null : skillCatalog.catalog)
      } catch (err) {
        const info = err instanceof FlowError ? err : normalizeError(err)
        return prune({
          runId,
          status: 'failed',
          engine: 'flow-core',
          nodes: [],
          error: { code: info.code, message: info.message, details: info.details },
          errorCode: info.code,
        })
      }
      const result = await engine.resume(
        { flow: compiled.flow, graph: compiled.graph, rawDsl: compiled.rawDsl },
        runId,
        {
          ...(signal !== undefined ? { signal } : {}),
          journalDir: journalDirFor(storageDir),
          executorContext: { parentAgent, cwd },
          // URE/T-U34 修复（Lead 裁定）：账本面透传内核（仅 'dag' 需显式带——内核缺省即 'flow'，
          // flow 面 resume 请求形状不变；引擎本体另按 journal run/created 还原运行期面，双保险）。
          ...(ledgerFace === 'dag' ? { engineFace: 'dag' } : {}),
          // M1/T4（ADR-011 §8）：跨 storage 根 resume 由内核二次校验（rootRealpath 不匹配 → E_STORAGE_ROOT_MISMATCH）
          ...(request.storage !== undefined ? { storage: request.storage } : {}),
          // M1/T7（ADR-014）：flow_resume{gate}（恢复/补账；approve/amend/reject 必须带 approvalRef）
          ...(request.gate !== undefined && request.gate !== null ? { gate: request.gate } : {}),
          ...(request.approvalPort !== undefined && request.approvalPort !== null ? { approvalPort: request.approvalPort } : {}),
          // M1/T8（ADR-012）：节点会话 spawn 钩子（插件维护 callerOrigin ceiling 内存索引）
          ...(typeof request.onNodeSessionSpawned === 'function' ? { onNodeSessionSpawned: request.onNodeSessionSpawned } : {}),
        },
      )
      const snapshot = toRunSnapshot(result, {
        dslVersion: compiled.dslVersion,
        legacyOutputs: compiled.legacyOutputs,
      })
      snapshot.flowName = compiled.flow.title
      return withJudgeRoute(snapshot)
    },

    /**
     * 只读 run 快照（读 journal + fold，不执行任何节点）。
     * @param {{ runId: string, storageDir?: string }} request
     */
    async status(request = {}) {
      const { runId, storageDir } = request
      let read
      try {
        read = readRun(runId, storageDir)
      } catch (err) {
        const info = err instanceof FlowError ? err : normalizeError(err)
        return prune({ runId, status: 'unknown', engine: 'flow-core', nodes: [], error: { code: info.code, message: info.message } })
      }
      if (read === null) {
        return prune({
          runId,
          status: 'unknown',
          engine: 'flow-core',
          nodes: [],
          error: { code: 'E_JOURNAL_MISSING', message: `找不到 run ${runId} 的 journal` },
          errorCode: 'E_JOURNAL_MISSING',
        })
      }
      const snapshot = snapshotFromReplay({
        runId,
        entries: read.entries,
        replay: read.replay,
        journalPath: read.path,
        engine: 'flow-core',
      })
      attachWaiting(snapshot, read)
      return withJudgeRoute(snapshot)
    },

    /**
     * 列出 run（读目录 + fold 每个 journal 的轻量投影；按 journal mtime 倒序）。
     * @param {{ storageDir?: string, limit?: number }} request
     */
    async list(request = {}) {
      const dir = journalDirFor(request.storageDir)
      const limit = Number.isFinite(request.limit) && request.limit > 0 ? Math.trunc(request.limit) : 20
      if (!fs.existsSync(dir)) return { runs: [] }
      /** @type {Array<{ file: string, mtime: number, runId: string }>} */
      const files = []
      for (const name of fs.readdirSync(dir)) {
        if (!name.endsWith('.jsonl')) continue
        const file = path.join(dir, name)
        files.push({ file, mtime: fs.statSync(file).mtimeMs, runId: name.slice(0, -'.jsonl'.length) })
      }
      files.sort((a, b) => b.mtime - a.mtime)
      /** @type {any[]} */
      const runs = []
      for (const item of files.slice(0, limit)) {
        try {
          const read = readJournal({ dir, runId: item.runId })
          const replay = fold(read.entries)
          const snapshot = snapshotFromReplay({
            runId: item.runId,
            entries: read.entries,
            replay,
            journalPath: read.path,
            engine: 'flow-core',
          })
          runs.push(prune({
            runId: item.runId,
            flowId: snapshot.flowId,
            flowName: snapshot.flowName,
            status: snapshot.status,
            startedAt: snapshot.startedAt,
            endedAt: snapshot.endedAt,
            durationMs: snapshot.durationMs,
            journalPath: read.path,
            lastSeq: snapshot.lastSeq,
            errorCode: snapshot.errorCode,
            // M1/T7：SUSPENDED 的 gate 摘要（flow_list 只读标记 expired，不写 journal）
            ...(Array.isArray(snapshot.gates) && snapshot.gates.length > 0
              ? { gates: snapshot.gates.map((gate) => ({ gateId: gate.gateId, nodeId: gate.nodeId, expired: gate.expired, status: gate.status })) }
              : {}),
          }))
        } catch (err) {
          runs.push(prune({ runId: item.runId, status: 'corrupt', journalPath: item.file, errorCode: 'E_JOURNAL_CORRUPT' }))
        }
      }
      return { runs }
    },

    /**
     * URE/T-U03 + T-U30 根级/path 级取消入口（URE/T-U34 插件 `dag_cancel` 的委托点）。
     * 按 runId 精确取消；未命中 → not-active（零账本、不抛错）；`path` 指向开着子计划的子树 →
     * E_USAGE（P0 子树取消未接线，不静默降级）；入参非法 → E_USAGE 零副作用。同步返回、不等待级联（终态以 run/ended 为准）。
     * 不进模型工具面（插件 dag_cancel 包装本入口；引擎面的新语义仅 dag 面）。
     * @param {string} runId
     * @param {{ reason?: string, path?: string }} [options]
     * @returns {{ runId: string, path: string, mode: 'run' | 'path', requested: boolean, status: 'requested' | 'not-active', reason: string | null }}
     */
    cancelRun(runId, options = undefined) {
      return engine.cancelRun(runId, options)
    },

    /**
     * URE/T-U28 节点工具白名单·引擎控制面（强制点②，插件 guard 的裁决入口；仅 dag 面生效）。
     * 同步直委托 engine.authorizeToolCall；request 闭集 { tool, callerPath?, sessionId?, lineage? }，
     * 未知字段 → E_USAGE；不在白名单 → 落 tool/rejected{tool, callerPath, reason, ...}。
     * 不进模型工具面（插件 guard 经本入口裁决，不自行复制内核拒绝表）。
     * @param {string} runId
     * @param {{ tool: string, callerPath?: string, sessionId?: string, lineage?: string[] }} request
     * @returns {{ allowed: boolean, reason: string | null, recorded: boolean, detail: string | null }}
     */
    authorizeToolCall(runId, request) {
      return engine.authorizeToolCall(runId, request)
    },

    /**
     * D-08 自适应子计划（节点主导编排）：插件 dag_subplan_run 的引擎适配入口。
     * request.plan 可为完整 dag DSL（legacy 先经 compileForEngine 适配）或已编译的 { flow, graph }；
     * 其余字段原样交给 engine.runAdaptiveSubplan。编译失败包装 E_SUBPLAN_INVALID（零副作用）。
     * @param {string} runId
     * @param {{ callerSessionId: string, plan: any, templateId?: string, vars?: object, parentAgent?: any, signal?: AbortSignal }} request
     */
    async runAdaptiveSubplan(runId, request = {}) {
      if (typeof engine.runAdaptiveSubplan !== 'function') {
        flowError(ERROR_CODES.E_USAGE, '当前引擎内核不支持 runAdaptiveSubplan（D-08 需要新版 flow-core）')
      }
      const rawPlan = request.plan
      let compiledPlan = rawPlan
      if (rawPlan !== undefined && rawPlan !== null) {
        const alreadyCompiled = isPlainObject(rawPlan) && isPlainObject(rawPlan.flow) && rawPlan.graph !== undefined
        if (!alreadyCompiled) {
          try {
            compiledPlan = compileForEngine(rawPlan, 'dag', skillCatalog === null ? null : skillCatalog.catalog)
          } catch (err) {
            const info = err instanceof FlowError ? err : normalizeError(err)
            flowError(ERROR_CODES.E_SUBPLAN_INVALID, `adaptive 子计划定义无效：${info.message}`, {
              reason: 'plan-invalid',
              causeCode: info.code ?? null,
              ...(info.details !== undefined ? { causeDetails: info.details } : {}),
            })
          }
        }
      }
      return await engine.runAdaptiveSubplan(runId, { ...request, plan: compiledPlan })
    },

    /**
     * URE/T-U19-P 通知中心接口面（P-6）：能力视图读面（直委托 engine.capabilitiesOf）。
     * 仅 dag 面 run 挂起期间返回视图；终态 / flow 面 / 未知 run → null。
     * 视图内 writer / publish / settle 令牌为进程内一次性凭据，明文不入任何账本（T-U19 口径）。
     * @param {string} runId
     * @returns {{ runId: string, writer: string, publish: string, settleCapabilityOf: (gateId: string) => string } | null}
     */
    capabilitiesOf(runId) {
      return engine.capabilitiesOf(runId)
    },

    /**
     * URE/T-U19-P 通知中心接口面（P-6）：结算 envelope 组装（适配层只组装、不重实现内核校验；
     * 全部计算用 `src/capability.js` 既有纯函数）。短路序（任务书 §1.1）：
     * ① view = engine.capabilitiesOf(runId)，null / 引擎无该方法 → E_CAPABILITY_DENIED（零副作用）；
     * ② 入参形状缺必填 → E_USAGE{problems}；③ requestDigest 取自 payload（不取调用方自报）；
     * ④ evidenceClass = evidenceClassOf(source, channel)（引擎派生、不信自报；null → E_USAGE）；
     * ⑤ 两段归一：base = normalizeSettlementEnvelope(...) → payloadDigest =
     * settlementPayloadDigest(settleCapability, base) → envelope = normalizeSettlementEnvelope({...base, payloadDigest})；
     * ⑥ envelope.problems 非空 → E_USAGE。payload = 中心发布载荷 { gateId, planId?, attempt,
     * questionDigest, choicesDigest }；draft = { eventId, decision, source, channel, actor, receipt?, rationale? }。
     * @param {string} runId
     * @param {string} gateId
     * @param {object} payload
     * @param {object} draft
     * @returns {{ settleCapability: string, envelope: object }}
     */
    prepareSettlement(runId, gateId, payload, draft) {
      if (typeof engine.capabilitiesOf !== 'function') {
        flowError(ERROR_CODES.E_CAPABILITY_DENIED, 'prepareSettlement: engine has no capabilitiesOf', { runId, reason: 'no-capability' })
      }
      const view = engine.capabilitiesOf(runId)
      if (view === null || view === undefined) {
        flowError(ERROR_CODES.E_CAPABILITY_DENIED, `prepareSettlement: no live capability view for run ${runId}`, { runId, reason: 'no-capability' })
      }
      const problems = []
      if (typeof runId !== 'string' || runId === '') problems.push('runId must be a non-empty string')
      if (typeof gateId !== 'string' || gateId === '') problems.push('gateId must be a non-empty string')
      if (!isPlainObject(payload)) problems.push('payload must be an object')
      if (!isPlainObject(draft)) problems.push('draft must be an object')
      if (isPlainObject(payload)) {
        if (!Number.isInteger(payload.attempt) || payload.attempt < 1) problems.push('payload.attempt must be a positive integer')
        if (typeof payload.questionDigest !== 'string' || payload.questionDigest === '') problems.push('payload.questionDigest must be a non-empty string')
        if (typeof payload.choicesDigest !== 'string' || payload.choicesDigest === '') problems.push('payload.choicesDigest must be a non-empty string')
      }
      if (isPlainObject(draft)) {
        if (typeof draft.eventId !== 'string' || draft.eventId === '') problems.push('draft.eventId must be a non-empty string')
        if (typeof draft.decision !== 'string' || draft.decision === '') problems.push('draft.decision must be a non-empty string')
        if (typeof draft.source !== 'string' || draft.source === '') problems.push('draft.source must be a non-empty string')
        if (typeof draft.channel !== 'string' || draft.channel === '') problems.push('draft.channel must be a non-empty string')
        if (typeof draft.actor !== 'string' || draft.actor === '') problems.push('draft.actor must be a non-empty string')
        if (draft.rationale !== undefined && (typeof draft.rationale !== 'string' || draft.rationale === '')) problems.push('draft.rationale must be a non-empty string when provided')
        if (draft.receipt !== undefined && !isPlainObject(draft.receipt)) problems.push('draft.receipt must be an object when provided')
      }
      if (problems.length > 0) {
        flowError(ERROR_CODES.E_USAGE, 'prepareSettlement: invalid settlement draft', { problems })
      }
      const settleCapability = view.settleCapabilityOf(gateId)
      const requestDigest = requestDigestOf({ gateId, attempt: payload.attempt, questionDigest: payload.questionDigest, choicesDigest: payload.choicesDigest })
      const evidenceClass = evidenceClassOf(draft.source, draft.channel)
      if (evidenceClass === null || evidenceClass === undefined) {
        flowError(ERROR_CODES.E_USAGE, `prepareSettlement: illegal source×channel combination (${JSON.stringify(draft.source)} × ${JSON.stringify(draft.channel)})`, {
          source: draft.source,
          channel: draft.channel,
        })
      }
      const base = normalizeSettlementEnvelope({
        eventId: draft.eventId,
        gateId,
        attempt: payload.attempt,
        decision: draft.decision,
        source: draft.source,
        channel: draft.channel,
        requestDigest,
        evidenceClass,
        actor: draft.actor ?? null,
        receipt: draft.receipt ?? null,
        rationale: draft.rationale ?? null,
      })
      const payloadDigest = settlementPayloadDigest(settleCapability, base)
      const envelope = normalizeSettlementEnvelope({ ...base, payloadDigest })
      if (envelope.problems.length > 0) {
        flowError(ERROR_CODES.E_USAGE, 'prepareSettlement: invalid settlement envelope', { problems: envelope.problems })
      }
      return { settleCapability, envelope }
    },

    /**
     * URE/T-U19-P 通知中心接口面（P-6）：结算应用（直委托 engine.applySettlement；CR-2026-12-03-01 挂起态跨重启恢复通道）。
     * options 须含 flowInput（与挂起时同一编译产物），可选 journalDir 等 run 选项；
     * 携带 settlement / gate 键会被内核拒绝（E_USAGE）。stray（重复 / 迟到 / 证据不足）抛 E_GATE_STRAY{details}。
     * 不进模型工具面（通知中心插件侧 `lib/gate-center.js` 经本入口应用结算）。
     * @param {string} runId
     * @param {string} settleCapability
     * @param {object} envelope
     * @param {object} options
     */
    applySettlement(runId, settleCapability, envelope, options) {
      return engine.applySettlement(runId, settleCapability, envelope, options)
    },
  }
}

/** 快照投影用：点路径取值。 */
function getByPath(root, pathText) {
  let current = root
  for (const segment of String(pathText).split('.')) {
    if (current === null || current === undefined) return undefined
    if (Array.isArray(current)) {
      const index = Number(segment)
      current = Number.isInteger(index) ? current[index] : undefined
      continue
    }
    if (!isPlainObject(current)) return undefined
    current = current[segment]
  }
  return current
}

export default {
  compile,
  fold,
  createEngine,
  FlowEngine,
  adaptLegacyFlow,
  toRunSnapshot,
  extractOutput,
}
