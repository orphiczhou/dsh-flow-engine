/**
 * 流程引擎内核：确定性调度 + 硬门禁 + 可插拔会话执行器 + journal 持久化/resume。
 *
 * 设计定位（对齐 docs/04 与 task-4）：
 * - **硬代码约束**：节点输出 schema、必填变量、预算（节点执行次数 / 重试总次数 / 总耗时）
 *   任一违规 → 结构化错误码，run 立即失败，绝不静默继续；
 * - **可插拔执行器**：`executor.run({node, input, signal, budget, runId, attempt, ctx})`
 *   → `{output, structured, sessionId, stopReason, error, meta}`；DSH 集成由桥接执行器承担；
 * - **journal 真源**：先记账后动作（node/start 先落盘再调用执行器）；resume 重放 journal，
 *   已完成节点不重跑、崩溃时正在执行的节点 attempt+1 续跑、有 sessionId 时优先 adopt 探测；
 * - **确定性**：调度顺序只由流程图结构决定（定义顺序 + id 字典序 tie-break），
 *   时间/随机全部经注入的 clock / runId，虚拟时钟下可逐字节比对。
 *
 * 状态机（闭集）：
 *   pending → running → succeeded | failed | skipped
 *   pending → skipped（边未选中 / join 未满足）
 *   running → (崩溃重放) interrupted → running(attempt+1) | succeeded(adopt)
 */

import { ERROR_CODES, FlowError, flowError, normalizeError } from './errors.js'
import { flowDeclaresSkills } from './skills.js'
import { VERIFY_POLICIES, comparePolicies, normalizeVerifyConfig, validateFlowDefinition, validateJsonSchema } from './schema.js'
import {
  NODE_STATUS,
  EDGE_STATUS,
  analyzeFlow,
  edgeKey,
  compareNodes,
  computeResolution,
  initCycleRegions,
  initialEdgeStates,
  initialNodeStates,
  topoRank,
} from './scheduler.js'
import { EventBus } from './events.js'
import {
  ENGINE_FACES,
  EVENT_CLS,
  JOURNAL_EVENT,
  JournalWriter,
  MemoryJournal,
  ORDER_CLS,
  RUN_ENDED_RANK,
  buildOrder,
  hashFlow,
  generateRunId,
  isValidPathShape,
  permutationDigest,
  readJournal,
  replayJournal,
  verifyJournal,
} from './journal.js'
import { systemClock } from './clock.js'
import { callBuiltinFn, evalCondition, evalExpr, resolveRef } from './expr.js'
import { canonicalJson, cloneJson, compareStrings, isPlainObject, jsonSafe, sha256Hex } from './util.js'
// M1/T3（docs/04 §18-D3）：输出抽取阶梯单一实现（structured → fenced-json → sentinel → text）。
import { DEFAULT_MAX_RESULT_BYTES, extractOutput } from './extract.js'
// 台账§8.8 发现A修复（2026-11-20）：human_gate 提示词与 session 节点同语义模板渲染（{{vars.*}} 等）。
import { renderTemplate } from './template.js'
import { RunRegistry, MAX_SESSION_LINEAGE, normalizeSessionLineage, projectNodeSessions, subtreeHitOf } from './run-registry.js'
// URE/T-U17（K-3）：取消终态纯函数（取消复查 / 取消锚点 / 迟到结果留痕）；新语义仅 dag 面。
import {
  assertRunActive,
  buildCancelRequestedPayload,
  buildLateDroppedPayload,
  cancelErrorInfo,
  classifyLateExecutorResult,
  isCancelRequested,
  buildCancelRunResult,
  normalizeCancelRunArgs,
  resolveCancelTarget,
  selectLateSettles,
} from './cancel.js'
// URE/T-U09（K-5）：作用域纯函数——根作用域 / 剩余深度校验 / 并发高水位 / 活跃时长（T-U16 建模，本任务接线）；新语义仅 dag 面。
// URE/T-U04（K-6）：artifact 路径派生 + 读授权判定（纯函数）；本任务接线，新语义仅 dag 面。
// E2E-FIX-2（2026-12-15）：releaseAllot 子计划收口归还份额——计划用量已随根计数器进父帧 spent，不还即双计。
import {
  HOST_MAX_SESSION_DEPTH,
  allot,
  assertSessionDepth,
  checkConcurrency,
  childPath,
  clockCheck,
  concurrencyCapacity,
  createConcurrencyMeter,
  createRootScope,
  decideArtifactRead,
  deriveArtifactPath,
  DIVISIBLE_BUDGET_KEYS,
  releaseAllot,
  requiredSessionDepth,
  ROOT_PATH,
  SCOPE_BUDGET_KEYS,
  sampleConcurrency,
  sumPausedMs,
} from './scope.js'
// URE/T-U28（K-15）：节点工具白名单（grants 派生 + 拒绝表；U-ADR-015）——纯函数；新语义仅 dag 面、flow 面不裁剪。
import { allowlistDigest, deriveToolsAllowed, isDeniedTool, isToolAllowed } from './tool-allowlist.js'
// URE/T-U21a（K-16）：审计独立性·登记与自派拒绝（纯函数 + 审计登记表；U-ADR-016 / AI-15）——
// 独立审计账本经端口给入，唯一的写入点在本文件的控制面 `openAudit`（`audit/*` 不是引擎 journal 事件）。
import {
  AUDIT_LEDGER_EVENTS,
  AuditRegistry,
  buildAuditRegistration,
  evaluateAuditRegistration,
  familyConflictsOf,
  normalizeAuditOpenOptions,
  normalizeAuditOpenRequest,
} from './audit-registry.js'
// URE/T-U31（K-11）：审计字段读侧纯函数（账本派生的时钟快照——写侧 scope/check 与读侧重算共用同一实现）。
import { scopeClockSnapshot } from './audit-fields.js'
// URE/T-U05（K-9）：等待表派生与中断注入判定（纯函数）——账本是等待表唯一事实源；新语义仅 dag 面。
import {
  deriveWaiting,
  nextExternalOrder,
  resolveInterruptRequest,
  targetInRunSubtree,
  waitingInSubtree,
} from './waiting.js'
// URE/T-U19（K-10）：能力令牌三拆 / gateId 分面派生 / 结算 envelope 五步校验 / 证据两轴（纯函数）——仅 dag 面。
import {
  APPLIED_RESULTS,
  choicesDigestOf,
  DEFAULT_EVIDENCE_CLASS_REQUIRED,
  EVIDENCE_CLASS_REQUIRED_VALUES,
  capabilityFingerprint,
  capabilityView,
  deriveGateId,
  deriveSettleCapability,
  digestOf,
  evidenceClassOf,
  evidenceSatisfies,
  mintRunCapabilities,
  normalizeSettlementEnvelope,
  questionDigestOf,
  requestDigestOf,
  settlementIdempotencyKey,
  settlementPayloadDigest,
  validateSettlement,
  verifyWriterCapability,
} from './capability.js'
// M1/T7（docs/04 ADR-014 / §18-D5）：human_gate 生命周期纯逻辑（G8）——写侧/读侧共用同一套判定。
import {
  GATE_DECISIONS,
  GATE_DECISION_SOURCES,
  GATE_STATUS,
  NODE_STATUS_WAITING,
  checkPolicyAutoAllowed,
  gateExpired,
  gateView,
  makeGateId,
  mapOutcomeToDecisionSource,
  normalizeAmendWhitelist,
  normalizeGateChoices,
  openGate,
  resolveTimeoutAction,
  validateAmendVars,
} from './gates.js'
// M1/T8（docs/04 ADR-012 / docs/08 D15）：permTier 解析/冻结/天花板/能力矩阵（写侧唯一实现）。
import {
  PERM_CONTROLLED_NODE_TYPES,
  PERM_TIER_VERSION,
  assertNoRuntimeTierOverride,
  effectiveRetryMax,
  forcedSafePermissions,
  isPermTier,
  nodeTierOf,
  permissionView,
  policyAutoTimeoutFloor,
  resolvePermissions,
} from './permissions.js'

/** run 状态闭集。 */
export const RUN_STATUS = Object.freeze({
  SUCCEEDED: 'succeeded',
  FAILED: 'failed',
  COMPLETED_WITH_ERRORS: 'completed_with_errors',
  CANCELLED: 'cancelled',
  /**
   * M1/T7（ADR-014）：human_gate 挂起等待裁决——**非终态**（不写 run/ended；用 `flow_resume{gate}`
   * 恢复）。"run 终态四值"口径不变：SUSPENDED 只是运行中的等待态。
   */
  SUSPENDED: 'suspended',
})

/** 引擎版本（写入 run/created，resume 时可见）。 */
export const ENGINE_VERSION = '0.1.0-mvp'

/** 原生节点类型（不经执行器）。 */
const NATIVE_TYPES = new Set(['start', 'code', 'condition', 'join', 'end'])

/**
 * URE/T-U04（`18` §4）：artifact 落盘阈值 `T` 的部署缺省（字节；实现参数，PRD 未定数）。
 * 仅 `dag` 面生效：节点输出（抽取后 raw 的 JSON 序列化）超过 `T` → 写 artifactStore + 账本记引用；
 * `T = 0` = 关闭落盘（输出保持内联）；`T ≥ maxBytes` 时恒不触发（超 maxBytes 仍 E_OUTPUT_TOO_LARGE fail-closed）。
 */
export const DEFAULT_ARTIFACT_THRESHOLD_BYTES = 32768
/**
 * URE/T-U18（docs/16 U-R10）：计划级 verify 缺省策略的引擎缺省值。取 `self-report` = 与 M1「节点输出直接采信」
 * 行为等价（dag 面因此多两条 verify 事件，但结论不变）；部署缺省不得为 `none`（docs/18 §3：`none` 只能由根计划
 * 显式声明——run 选项 `verifyPolicy:'none'`）。关键节点的 stronger 要求由 criticality 规则单独把关。
 */
export const DEFAULT_VERIFY_POLICY = 'self-report'
/**
 * 策略 → `verifierKind`（docs/20 AI-13 闭集 `self-report | heterogeneous | human`；`none` 为 T-U18 补充值——
 * 结论恒 `skipped`、不参与「关键节点禁 self-report」判据）。
 */
const VERIFY_VERIFIER_KINDS = Object.freeze({
  none: 'none',
  'self-report': 'self-report',
  artifact: 'heterogeneous',
  command: 'heterogeneous',
  'llm-judge': 'heterogeneous',
  composite: 'heterogeneous',
  human: 'human',
})
/** 输出落定前即可断定「必须由独立验证执行器执行」的策略（artifact 策略要看输出是否为引用，留给输出后判）。 */
const VERIFY_PORT_POLICIES = Object.freeze(new Set(['command', 'llm-judge', 'composite', 'human']))
/**
 * URE/T-U05：等待表词表——登记 = `gate/waiting`；释放 = 同 gateId 的 `gate/decided | gate/cancelled | gate/expired`
 * （无独立释放事件）；收口 = `run/ended`（之后恒空）。账本事件名的唯一解释者是写入方（本文件），读侧纯函数
 * `src/waiting.js` 不引用 `JOURNAL_EVENT`（HB-1 结构断言），由这里随账本一起给入词表。
 */
export const WAITING_EVENTS = Object.freeze({
  register: JOURNAL_EVENT.GATE_WAITING,
  release: Object.freeze([JOURNAL_EVENT.GATE_DECIDED, JOURNAL_EVENT.GATE_CANCELLED, JOURNAL_EVENT.GATE_EXPIRED]),
  end: JOURNAL_EVENT.RUN_ENDED,
})
/**
 * URE/T-U31：审计事件词表——账本事件名的唯一解释者是写入方（本文件）；读侧纯函数 `src/audit-fields.js`
 * 不引用 `JOURNAL_EVENT`（HB-1 结构断言），由调用方随账本一起给入词表（同 `WAITING_EVENTS` 范式）。
 */
export const AUDIT_EVENTS = Object.freeze({
  runCreated: JOURNAL_EVENT.RUN_CREATED,
  runResumed: JOURNAL_EVENT.RUN_RESUMED,
  runEnded: JOURNAL_EVENT.RUN_ENDED,
  nodeSpawned: JOURNAL_EVENT.NODE_SPAWNED,
  nodeRetried: JOURNAL_EVENT.NODE_RETRY,
  nodeAdopted: JOURNAL_EVENT.NODE_ADOPTED,
  scopeCheck: JOURNAL_EVENT.SCOPE_CHECK,
  gatePrefix: 'gate/',
  gateWaiting: JOURNAL_EVENT.GATE_WAITING,
  gateDecided: JOURNAL_EVENT.GATE_DECIDED,
  gateExpired: JOURNAL_EVENT.GATE_EXPIRED,
  gateCancelled: JOURNAL_EVENT.GATE_CANCELLED,
  cancelRequested: JOURNAL_EVENT.CANCEL_REQUESTED,
})
/** URE/T-U31：通用审计字段 `actor{kind,id}` 的引擎缺省（docs/20 §5 账本级字段）。 */
const ENGINE_ACTOR = Object.freeze({ kind: 'engine', id: 'flow-core' })
/** URE/T-U31：`deadline` 不代填的事件族（gate/* 的 deadline = 门禁自身截止，语义归 T-U13 `gate/requested`）。 */
const AUDIT_GATE_EVENT_PREFIX = 'gate/'
/** URE/T-U31（AI-14）：`node/spawned` 记录的生效路由键（宿主 `AgentOptions` 五键）。 */
const SPAWN_ROUTE_KEYS = Object.freeze(['provider', 'model', 'reasoningEffort', 'maxTokens', 'subagentDepth'])
/** URE/T-U31（AI-17）：在跑节点因取消落定的错误码（这些 node/settled 触发 `cancel/ack`）。 */
const CANCEL_ACK_CODES = new Set([ERROR_CODES.E_NODE_CANCELLED, ERROR_CODES.E_RUN_CANCELLED, ERROR_CODES.E_GATE_BUDGET_DURATION])
/** URE/T-U28（U-ADR-015 强制点 ②）：`authorizeToolCall` 请求字段闭集（未知字段 → `E_USAGE`，防拼写错误被静默忽略）。 */
const TOOL_CALL_REQUEST_KEYS = Object.freeze(['tool', 'callerPath', 'sessionId', 'lineage'])
/** artifact 引用里摘要的字符上限（给下游模型看的头部长度；完整内容按引用读取）。 */
const ARTIFACT_SUMMARY_CHARS = 200
/** 引擎派生的 artifactId 前缀（opaque；读取只按账本查 id，绝不由 id 反推文件路径）。 */
const ARTIFACT_ID_PREFIX = 'art1-'
/** sha256 摘要前缀（`util.js` `sha256Hex`）。 */
const SHA256_PREFIX = 'sha256:'

/** 预留节点类型（执行层无执行器 → E_NODE_UNSUPPORTED）。 */
const RESERVED_TYPES = new Set(['judge', 'human_gate', 'loop'])

/** 不可重试错误码闭集（配置/契约类错误：重试只会重复失败）。 */
const NON_RETRYABLE_CODES = new Set([
  ERROR_CODES.E_NODE_UNSUPPORTED,
  ERROR_CODES.E_NODE_EXECUTOR_MISSING,
  ERROR_CODES.E_GATE_REQUIRED_VAR,
  ERROR_CODES.E_EXPR_INVALID,
  ERROR_CODES.E_EXPR_UNKNOWN_OP,
  ERROR_CODES.E_EXPR_UNKNOWN_FN,
  ERROR_CODES.E_EXPR_ARITY,
  ERROR_CODES.E_EXPR_REF_INVALID,
  ERROR_CODES.E_RUN_CANCELLED,
  ERROR_CODES.E_JOURNAL_WRITE_FAILED,
  ERROR_CODES.E_SCHEDULER_STALL,
  ERROR_CODES.E_EDGE_NO_MATCH,
  // M1/T7（ADR-014）：gate 决策/裁决通道类错误一律不重试（重试会重复弹门禁/重复裁决）。
  ERROR_CODES.E_GATE_PENDING,
  ERROR_CODES.E_GATE_NOT_PENDING,
  ERROR_CODES.E_GATE_MISMATCH,
  ERROR_CODES.E_RUN_NOT_SUSPENDED,
  ERROR_CODES.E_GATE_APPROVAL_REQUIRED,
  ERROR_CODES.E_GATE_AMEND_DENIED,
  ERROR_CODES.E_GATE_REJECTED,
  ERROR_CODES.E_GATE_TIMEOUT,
  ERROR_CODES.E_APPROVAL_UNAVAILABLE,
  // URE/T-U04：artifact 解析路径越界属存储契约违例（重试只会重复越界）；E_ARTIFACT_STORE_UNAVAILABLE 保持可重试（存储可能瞬时不可用）。
  ERROR_CODES.E_PATH_OUT_OF_SCOPE,
  // URE/T-U18：verify 弱化属计划契约违例、验证执行器缺失属部署配置错误——重试只会重复失败；E_VERIFY_FAILED 保持可重试（按节点 retry 重跑）。
  ERROR_CODES.E_VERIFY_WEAKENED,
  ERROR_CODES.E_VERIFY_EXECUTOR_UNAVAILABLE,
])

/** 背压错误码（DSH ACTIVATION_LIMIT_REACHED：不判失败，退避重试）。 */
const BACKPRESSURE_CODES = new Set(['ACTIVATION_LIMIT_REACHED', 'E_ACTIVATION_LIMIT'])
/** 背压退避参数（docs/04 §18-D6：baseDelayMs:250 / maxDelayMs:5000 / maxAttempts:5；不计重试预算）。 */
const BACKPRESSURE_MAX_ATTEMPTS = 5
const BACKPRESSURE_BASE_DELAY_MS = 250
const BACKPRESSURE_MAX_DELAY_MS = 5000

/** HB-7 硬帽：并发上限（与 schema.HB7_MAX_CONCURRENCY 同源；引擎侧防御性复核）。2026-12-15 D-07：3→5。 */
const MAX_CONCURRENCY_HARD_CAP = 5

/** 一次性唤醒信号（settleBuffer 等待用）。 */
function makeDeferred() {
  let resolve = () => {}
  const promise = new Promise((settle) => {
    resolve = () => settle()
  })
  return { promise, resolve }
}

/** 引擎选项解析：缺省回退 / 非法 fail-closed（E_FLOW_CONFIG）。 */
function engineIntOption(value, fallback, name, { min = 1 } = {}) {
  if (value === undefined || value === null) return fallback
  if (!Number.isInteger(value) || value < min) {
    flowError(ERROR_CODES.E_FLOW_CONFIG, `引擎选项 ${name} 必须是 ≥${min} 的整数（实际 ${String(value)}）`, {
      option: name,
      value,
      min,
    })
  }
  return value
}

/** 路径文本等值比较（Windows 大小写不敏感；其余平台精确比较）。M1/T4：跨根 resume 判定用。 */
function samePathText(left, right) {
  if (typeof left !== 'string' || typeof right !== 'string') return false
  if (process.platform === 'win32') return left.toLowerCase() === right.toLowerCase()
  return left === right
}

/**
 * 引擎面字面量（闭集单源 = journal.js `ENGINE_FACES = ['flow','dag']`，这里是数组不是枚举对象）。
 * run() 入口用 `ENGINE_FACES.includes()` 校验；还原身份时按字面量比较，旧 journal / 异常值一律回落 flow 面。
 */
const FLOW_FACE = 'flow'
const DAG_FACE = 'dag'

/**
 * URE/T-U17：从 journal 的 `run/created` 还原引擎面与递归路径（恢复上下文用）。
 * 旧 journal（M1）没有这两个字段 → 按 flow 面 / 根路径处理（读侧不因缺字段判损坏）。
 * @param {any[]} entries
 */
function resolveRecordedIdentity(entries) {
  const created = (entries ?? []).find((entry) => /** @type {any} */ (entry)?.event === JOURNAL_EVENT.RUN_CREATED)
  const payload = /** @type {any} */ (created)?.payload
  const engineFace = payload?.engineFace
  const path = payload?.path
  return {
    engineFace: engineFace === DAG_FACE ? DAG_FACE : FLOW_FACE,
    runPath: typeof path === 'string' && path !== '' ? path : '/',
  }
}

/**
 * URE/T-U09：根 run 的计划规格（`18` §3 `requiredSessionDepth` 的输入）——根图自身不占会话层：
 * 每个节点是一次子会话（leaf，1 层）；`judge` 类型节点多一层裁决会话（+1）。
 * P0 根侧没有子计划挂载点；adaptive 子计划的层数在子计划任务接线时并入本函数。
 * URE/T-U18：verify 层数已并入——节点 `config.verify.policy ∈ {llm-judge, composite}` 时 +1（`scope.js` requiredSessionDepth）。
 * URE/T-U07b：声明式子计划挂载点已并入——`config.subplan` 节点 = `kind:'declared'`（自身会话 1 层 + 子图递归，
 * `scope.js` B 类静态子图；T-U07a 编译产物已保证 nodes/edges 形状）。P1 只交付 declared——adaptive/mixed
 * 仍按 `scope.js` 预留语义在接线时并入。
 * @param {any} flow
 */
function planNodeSpec(node) {
  const subplan = isPlainObject(node?.config?.subplan) ? node.config.subplan : null
  const verify =
    isPlainObject(node?.config?.verify) && typeof node.config.verify.policy === 'string' ? node.config.verify.policy : undefined
  if (subplan !== null && subplan.mode === 'adaptive') {
    return {
      kind: 'adaptive',
      session: true,
      verify,
    }
  }
  if (subplan !== null && Array.isArray(subplan.nodes)) {
    return {
      kind: 'declared',
      session: true,
      children: subplan.nodes.map((child) => planNodeSpec(child)),
      verify,
    }
  }
  return {
    kind: 'leaf',
    session: true,
    judge: node.type === 'judge',
    verify,
  }
}

function rootPlanSpec(flow) {
  return {
    kind: 'declared',
    session: false,
    children: flow.nodes.map((node) => planNodeSpec(node)),
  }
}

/**
 * URE/T-U09：跨 resume 的高水位单调——取 journal 内全部 `scope/check.concurrencyHighWater` 的最大值（缺省 0）。
 * @param {any[] | undefined} entries
 * @returns {number}
 */
function scopeHighWaterOf(entries) {
  let highWater = 0
  for (const entry of entries ?? []) {
    if (/** @type {any} */ (entry)?.event !== JOURNAL_EVENT.SCOPE_CHECK) continue
    const value = /** @type {any} */ (entry)?.payload?.concurrencyHighWater
    if (Number.isInteger(value) && value > highWater) highWater = value
  }
  return highWater
}

/**
 * URE/T-U18：run 选项 `verifyPolicy` 解析（`undefined`/`null` = 未声明 → 引擎缺省；否则须在闭集内）。
 * 非法值 → `E_USAGE`（run 开始之前抛出，零副作用）。
 * @param {unknown} value
 * @returns {string | null}
 */
function parseVerifyPolicyOption(value) {
  if (value === undefined || value === null) return null
  if (typeof value !== 'string' || !VERIFY_POLICIES.includes(value)) {
    throw new FlowError(ERROR_CODES.E_USAGE, `verifyPolicy 必须是闭集之一（${VERIFY_POLICIES.join(' | ')}）`, {
      verifyPolicy: typeof value === 'string' ? value : JSON.stringify(value) ?? String(value),
    })
  }
  return value
}

/**
 * URE/T-U18：resume 时从 `run/created.payload.verifyPolicy` 还原计划级 verify 缺省策略（缺失/损坏 → null = 未声明）。
 * @param {any[] | undefined} entries
 * @returns {string | null}
 */
function recordedVerifyPolicyOf(entries) {
  const created = (entries ?? []).find((entry) => /** @type {any} */ (entry)?.event === JOURNAL_EVENT.RUN_CREATED)
  const policy = /** @type {any} */ (created)?.payload?.verifyPolicy
  return typeof policy === 'string' && VERIFY_POLICIES.includes(policy) ? policy : null
}

/**
 * URE/T-U18：resume 时从 `run/created.payload.verifyAdversarial` 还原计划级 adversarial 维（缺失 → false）。
 * @param {any[] | undefined} entries
 * @returns {boolean}
 */
function recordedVerifyAdversarialOf(entries) {
  const created = (entries ?? []).find((entry) => /** @type {any} */ (entry)?.event === JOURNAL_EVENT.RUN_CREATED)
  return /** @type {any} */ (created)?.payload?.verifyAdversarial === true
}

/**
 * URE/T-U18：编译产物里是否有节点声明了 `config.verify`（flow 面运行防绕过用）。
 * @param {any} flow
 * @returns {boolean}
 */
function hasVerifyConfig(flow) {
  return (flow?.nodes ?? []).some((/** @type {any} */ node) => isPlainObject(node?.config?.verify))
}

/**
 * URE/T-U18：账本里某 `(nodeId, attempt)` 是否已有 `verify/result{verdict:'pass'}`（adopt 认领前判「已验」）。
 * @param {any[] | undefined} entries
 * @param {string} nodeId
 * @param {number} attempt
 * @returns {boolean}
 */
function hasVerifyPass(entries, nodeId, attempt) {
  return (entries ?? []).some((entry) => {
    if (/** @type {any} */ (entry)?.event !== JOURNAL_EVENT.VERIFY_RESULT) return false
    const record = /** @type {any} */ (entry)
    const entryNodeId = record.nodeId ?? record.order?.nodeId
    const entryAttempt = record.order?.attempt ?? record.payload?.attempt
    return entryNodeId === nodeId && entryAttempt === attempt && record.payload?.verdict === 'pass'
  })
}

/** run 4 终态闭集（`AGENTS` §6；URE 不新增 run 终态）——「await 得到的结果」必须落在其中。 */
const TERMINAL_RUN_STATUSES = Object.freeze(new Set([RUN_STATUS.SUCCEEDED, RUN_STATUS.FAILED, RUN_STATUS.COMPLETED_WITH_ERRORS, RUN_STATUS.CANCELLED]))
/**
 * URE/T-U24（`docs/16` U-R01b；`docs/18` §2.2）：子计划未成功时父节点策略闭集，缺省 `fail`。
 */
export const CHILD_FAILURE_POLICIES = Object.freeze(['fail', 'degrade', 'ask'])
/**
 * 父节点按子失败策略收口后的节点状态标签（`18` §2.2「三种形状均在 `node/settled` 留痕，下游条件边可按 `status` 分流」）。
 * 注意：`degraded` / `waiting-gate` 不在 M1 `NODE_STATUS` 闭集内——真实子计划接线（T-U07）须先定节点状态闭集的扩展方式。
 */
export const CHILD_FAILURE_NODE_STATUS = Object.freeze({
  FAILED: 'failed',
  DEGRADED: 'degraded',
  WAITING_GATE: 'waiting-gate',
})
/** `outputPolicy.combine` 首期闭集（`merge(expr)` 后置 P2+，`17` §6）。 */
const OUTPUT_COMBINE_POLICIES = Object.freeze(['own', 'child'])
/** 子计划「未成功」的终态（`suspended` 是非终态，不是 await 的结果；`succeeded` 不得被父策略改写）。 */
const CHILD_UNSUCCESSFUL_STATUSES = Object.freeze([RUN_STATUS.FAILED, RUN_STATUS.COMPLETED_WITH_ERRORS, RUN_STATUS.CANCELLED])
/** 子计划未带具名错误时的兜底错误码（沿用既有码，不新增；`details.childStatus` 保留其真实终态）。 */
const CHILD_OUTCOME_FALLBACK_CODES = Object.freeze({
  [RUN_STATUS.FAILED]: ERROR_CODES.E_NODE_FAILED,
  [RUN_STATUS.COMPLETED_WITH_ERRORS]: ERROR_CODES.E_NODE_FAILED,
  [RUN_STATUS.CANCELLED]: ERROR_CODES.E_RUN_CANCELLED,
})

/**
 * URE/T-U24（`docs/16` U-R01a；`docs/17` AC-FR-U01-2）：计划层返回契约 `{runId, status, tree}`——每层结果按 `path` 可寻址。
 * 只有 `dag` 面的 run 结果带 `tree`（`flow` 面保持 M1 形状）；非终态（如 `suspended`）不是「await 得到的结果」→ 拒绝
 * （部分成功不得伪装成全成功：`completed_with_errors` 原样透出，不折叠为 `succeeded`）。
 * @param {any} runResult
 * @returns {{ runId: string, status: string, tree: any }}
 */
export function returnContractOf(runResult) {
  const result = /** @type {any} */ (runResult)
  if (!isPlainObject(result) || typeof result.runId !== 'string' || result.runId === '' || !isPlainObject(result.tree)) {
    throw new FlowError(ERROR_CODES.E_USAGE, '返回契约 {runId,status,tree} 仅由 dag 面的 run 结果提供', {
      hasRunId: typeof result?.runId === 'string',
      hasTree: isPlainObject(result?.tree),
    })
  }
  if (!TERMINAL_RUN_STATUSES.has(result.status)) {
    throw new FlowError(ERROR_CODES.E_RUN_INVALID_STATE, `run ${result.runId} 尚未到终态（${String(result.status)}）：await 结果必须是 4 终态之一`, {
      runId: result.runId,
      status: result.status ?? null,
      reason: 'RUN_NOT_TERMINAL',
    })
  }
  return { runId: result.runId, status: result.status, tree: cloneJson(result.tree) }
}

/**
 * URE/T-U24（`docs/16` U-R01b；`docs/17` AC-FR-U01-3；`docs/18` §2.2）：子计划未成功时父节点的收口形状。
 * **声明期 = 函数级**（真实子计划的调用点由 T-U07 接线）；本函数不写账本、不改引擎状态，只产出确定性的收口描述。
 * - `fail`（缺省）→ 父节点 `failed`，`error = {code, childPath, …}`，无输出；
 * - `degrade` → 父节点 `degraded`，输出 = `combine(own, child = {status, error})`：`combine='own'` 保留自身输出并附 `child` 键，
 *   `combine='child'` 取子结果对象本身；
 * - `ask` → 父节点转 `waiting-gate`（给出问题与两个选项），裁决见 `applyChildFailureGateDecision`。
 * 三种形状都带 `childFailure`：父层不得静默吞掉子失败（degrade / ask 也留痕）。子计划的真实终态原样保留
 * （`child.status`：失败子计划 = `failed`，与 `18` §2.2 逐字一致；取消 / 带错完成的子计划不被伪装成 `failed`）。
 * @param {{ policy?: string, child: { runId?: string, path: string, status: string, error?: { code?: string, message?: string } | null },
 *           ownOutput?: any, combine?: string }} [params]
 * @returns {{ policy: string, action: string, nodeStatus: string, output: any, error: any, childFailure: any, gate: any }}
 */
export function resolveChildFailure({ policy = 'fail', child, ownOutput = null, combine = 'own' } = {}) {
  if (!CHILD_FAILURE_POLICIES.includes(policy)) {
    throw new FlowError(ERROR_CODES.E_DSL_INVALID, `onChildFailed 不合法："${String(policy)}"（支持：${CHILD_FAILURE_POLICIES.join(' / ')}）`, {
      policy: policy ?? null,
      allowed: [...CHILD_FAILURE_POLICIES],
    })
  }
  if (!OUTPUT_COMBINE_POLICIES.includes(combine)) {
    throw new FlowError(ERROR_CODES.E_DSL_INVALID, `outputPolicy.combine 不合法："${String(combine)}"（首期只交付 own / child；merge(expr) 后置）`, {
      combine: combine ?? null,
      allowed: [...OUTPUT_COMBINE_POLICIES],
    })
  }
  if (!isPlainObject(child) || typeof child.path !== 'string' || child.path === '') {
    throw new FlowError(ERROR_CODES.E_DSL_INVALID, '子计划结果缺少 path（返回契约按 path 可寻址）', { child: jsonSafe(child) })
  }
  if (!CHILD_UNSUCCESSFUL_STATUSES.includes(child.status)) {
    throw new FlowError(ERROR_CODES.E_USAGE, `子计划 ${child.path} 的状态是 "${String(child.status)}"：未成功才走 onChildFailed（成功的子计划不得被父策略改写）`, {
      childPath: child.path,
      status: child.status ?? null,
    })
  }
  const declaredError = isPlainObject(child.error) ? child.error : null
  const failure = {
    code: typeof declaredError?.code === 'string' && declaredError.code !== '' ? declaredError.code : CHILD_OUTCOME_FALLBACK_CODES[child.status],
    message: typeof declaredError?.message === 'string' ? declaredError.message : null,
    childPath: child.path,
    childStatus: child.status,
    childRunId: typeof child.runId === 'string' ? child.runId : null,
  }
  const childSummary = cloneJson({ status: child.status, error: failure })
  const base = { policy, childFailure: cloneJson(failure) }
  if (policy === 'fail') {
    return { ...base, action: 'fail', nodeStatus: CHILD_FAILURE_NODE_STATUS.FAILED, output: null, error: cloneJson(failure), gate: null }
  }
  if (policy === 'degrade') {
    const output =
      combine === 'child'
        ? childSummary
        : { ...(isPlainObject(ownOutput) ? cloneJson(ownOutput) : { own: cloneJson(ownOutput) }), child: cloneJson(childSummary) }
    return { ...base, action: 'degrade', nodeStatus: CHILD_FAILURE_NODE_STATUS.DEGRADED, output, error: null, gate: null }
  }
  return {
    ...base,
    action: 'ask',
    nodeStatus: CHILD_FAILURE_NODE_STATUS.WAITING_GATE,
    output: null,
    error: null,
    gate: {
      reason: 'child-failed',
      childPath: child.path,
      childStatus: child.status,
      code: failure.code,
      question: `子计划 ${child.path} 未成功（${failure.code}）：父节点是否降级继续？`,
      choices: [
        { id: 'accept', label: '降级继续（保留自身输出并附子失败）', intent: 'degrade' },
        { id: 'reject', label: '按失败收口', intent: 'fail' },
      ],
    },
  }
}

/**
 * `onChildFailed = ask` 转人工门后的裁决落形状（`18` §2.2：裁决为拒绝时按 `fail` 形状收口；批准 = 降级继续）。
 * 返回值沿用声明策略 `policy: 'ask'`，并以 `action` / `gateDecision` 记实际动作。
 * @param {'approve' | 'reject'} decision
 * @param {Parameters<typeof resolveChildFailure>[0]} [context]
 */
export function applyChildFailureGateDecision(decision, context = {}) {
  const settled = decision === 'approve' ? resolveChildFailure({ ...context, policy: 'degrade' }) : decision === 'reject' ? resolveChildFailure({ ...context, policy: 'fail' }) : null
  if (settled === null) {
    throw new FlowError(ERROR_CODES.E_USAGE, `子失败人工门裁决不合法："${String(decision)}"（approve / reject）`, { decision: decision ?? null })
  }
  return { ...settled, policy: 'ask', gateDecision: decision }
}

/**
 * URE/T-U07b（`docs/18` §2.2 / 设计 §4）：`{{parent.*}}` 的父输出视图。
 * 普通对象 → 原对象（只读视图）；数组 → 原数组；其它（含 null/undefined）→ `{ value: ownOutput }`
 * （null 包装为 `{ value: null }`，模板对 `.value` 取 null → 空串，与 M1 未解析占位符同口径）。
 * @param {unknown} ownOutput
 * @returns {Record<string, unknown> | unknown[] | { value: unknown }}
 */
export function parentViewOf(ownOutput) {
  if (isPlainObject(ownOutput)) return ownOutput
  if (Array.isArray(ownOutput)) return ownOutput
  return { value: ownOutput }
}

/**
 * URE/T-U07b（设计 §3；`docs/16` U-01 / U-35）：子计划成功后的父节点输出合成（与 `resolveChildFailure` 并列的纯函数）。
 * - `combine:'own'`（缺省）：ownOutput 为普通对象 → `{ ...ownOutput, child: contract }`；否则 `{ value: ownOutput, child: contract }`；
 * - `combine:'child'`：`childResult`（子计划的 end 值，超阈值时为 artifact 引用）；无 end 值回落为 `contract`（返回契约本身）。
 * 失败 / 降级形状不走本函数（`resolveChildFailure` 唯一实现）。
 * @param {{ combine?: string, ownOutput?: any, contract?: any, childResult?: any }} [params]
 * @returns {any}
 */
export function combineChildSuccess({ combine = 'own', ownOutput = null, contract = null, childResult = null } = {}) {
  if (!OUTPUT_COMBINE_POLICIES.includes(combine)) {
    throw new FlowError(ERROR_CODES.E_DSL_INVALID, `outputPolicy.combine 不合法："${String(combine)}"（首期只交付 own / child；merge(expr) 后置）`, {
      combine: combine ?? null,
      allowed: [...OUTPUT_COMBINE_POLICIES],
    })
  }
  if (combine === 'child') return childResult !== null && childResult !== undefined ? childResult : contract
  return isPlainObject(ownOutput) ? { ...cloneJson(ownOutput), child: cloneJson(contract) } : { value: ownOutput, child: cloneJson(contract) }
}

/**
 * URE/T-U07b（设计 §2-6）：`plan/closed.closedReason` 闭集（实现者登记，b 段定稿）。
 * `completed`＝子计划正常跑完（含 succeeded / completed_with_errors）；`node-failed`＝子层节点失败收口；
 * `scope-exhausted` / `scope-depth` / `wall-clock` / `stalled`＝预算 / 深度 / 墙钟 / 停滞；`cancelled`＝run 级取消传播。
 */
export const PLAN_CLOSED_REASONS = Object.freeze(['completed', 'node-failed', 'scope-exhausted', 'scope-depth', 'cancelled', 'wall-clock', 'stalled'])

/**
 * URE/T-U07b（设计 §2-7）：子计划终态 → `statusDetail`（`node/settled` 的子计划区分键；`docs/18` §2.2 D-g 推荐——不扩 `NODE_STATUS` 闭集，
 * 真实节点状态仍落在 `succeeded | failed | waiting`，层次语义由 `statusDetail` + `childFailure` 承载，待用户裁决是否扩闭集）。
 * 成功＝无 detail；带病成功＝`completed-with-errors`；降级继续＝`degraded`；子层门挂起＝`waiting-child`；ask 门挂起＝`waiting-gate`；失败＝`child-failed`。
 */
export const SUBPLAN_STATUS_DETAILS = Object.freeze({
  COMPLETED_WITH_ERRORS: 'completed-with-errors',
  DEGRADED: 'degraded',
  WAITING_CHILD: 'waiting-child',
  WAITING_GATE: 'waiting-gate',
  CHILD_FAILED: 'child-failed',
})

/**
 * URE/T-U07b（设计 D11，b 段）：扫描 journal 条目，返回**仍开着**的子计划路径（最后一条计划窗口事件是
 * `plan/opened`——同一 path 可因父节点 attempt 重开，只看末态）。挂起 run 的子计划保持 open；
 * b 段 resume 无 path 分桶恢复 → 显式 fail-closed（恢复通道归 T-U07b2）。
 * 纯函数、零账本、可在取锁前调用；`flow_*` 面（永不落 plan/opened）恒得空数组。
 * @param {any[] | undefined} entries
 * @returns {string[]}
 */
function openPlanPathsOf(entries) {
  /** @type {Map<string, boolean>} */
  const openByPath = new Map()
  for (const entry of entries ?? []) {
    const payload = /** @type {any} */ (entry)?.payload
    const path = isPlainObject(payload) && typeof payload.path === 'string' ? payload.path : null
    if (path === null) continue
    if (entry.event === JOURNAL_EVENT.PLAN_OPENED) openByPath.set(path, true)
    else if (entry.event === JOURNAL_EVENT.PLAN_CLOSED || entry.event === JOURNAL_EVENT.PATH_ENDED) {
      openByPath.set(path, false)
    }
  }
  return [...openByPath.entries()].filter(([, isOpen]) => isOpen).map(([path]) => path)
}

/**
 * URE/T-U09 + T-U28：resume 时从 `run/created.payload` 还原工具授权（`grants` 优先；兼容只带 `toolsAllowed` 的旧账本）。白名单按拒绝表**重新派生**（纵深：
 * 账本里即使出现被拒工具名也进不了白名单）；缺失 / 损坏 → 空闭集（dag 面 fail-closed：未声明 = 不放行任何工具）。
 * @param {any[] | undefined} entries
 * @returns {{ grants: string[], toolsAllowed: string[] }}
 */
function recordedToolAllowanceOf(entries) {
  const created = (entries ?? []).find((entry) => /** @type {any} */ (entry)?.event === JOURNAL_EVENT.RUN_CREATED)
  const payload = /** @type {any} */ (created)?.payload
  const source = Array.isArray(payload?.grants) ? payload.grants : Array.isArray(payload?.toolsAllowed) ? payload.toolsAllowed : null
  if (source === null) return { grants: [], toolsAllowed: [] }
  const closure = [...new Set(source.filter((/** @type {unknown} */ name) => typeof name === 'string' && name !== ''))]
  return { grants: closure, toolsAllowed: closure.filter((name) => !isDeniedTool(name)) }
}

/** UTF-8 字节数（与 extract.js `sized()` 同口径：JSON 序列化后的 UTF-8 长度；Node 环境全局 Buffer）。 */
function utf8ByteLengthOf(text) {
  if (typeof Buffer !== 'undefined' && typeof Buffer.byteLength === 'function') return Buffer.byteLength(text, 'utf8')
  return new TextEncoder().encode(text).length
}

/** 字节 → UTF-8 文本（非法 UTF-8 解码为替换符 → 再哈希必不相等 → E_ARTIFACT_CORRUPT fail-closed）。 */
function bytesToUtf8(data) {
  if (typeof Buffer !== 'undefined' && typeof Buffer.from === 'function') return Buffer.from(data).toString('utf8')
  return new TextDecoder().decode(data)
}

/**
 * URE/T-U04：从账本条目重建 `artifact/written` 索引（artifactId → payload）。后写覆盖先写（同 id 只会有同一节点同一 attempt）。
 * @param {any[] | undefined} entries
 * @returns {Map<string, any>}
 */
function artifactIndexOf(entries) {
  /** @type {Map<string, any>} */
  const index = new Map()
  for (const entry of entries ?? []) {
    if (/** @type {any} */ (entry)?.event !== JOURNAL_EVENT.ARTIFACT_WRITTEN) continue
    const payload = /** @type {any} */ (entry)?.payload
    if (typeof payload?.artifactId !== 'string' || payload.artifactId === '') continue
    index.set(payload.artifactId, payload)
  }
  return index
}

/** artifact 引用的摘要：类型/规模 + 头部 ≤200 字符（完整内容按引用读取）。 */
function summarizeArtifactValue(value, serialized) {
  const base = { chars: serialized.length, head: serialized.slice(0, ARTIFACT_SUMMARY_CHARS) }
  if (Array.isArray(value)) return { kind: 'array', length: value.length, ...base }
  if (isPlainObject(value)) return { kind: 'object', keys: Object.keys(value).slice(0, ARTIFACT_SUMMARY_CHARS), ...base }
  return { kind: value === null ? 'null' : typeof value, ...base }
}

/**
 * URE/T-U04（AI-19）：存储回执的解析路径是否恰好以引擎派生的声明路径结尾
 * （`…/<declaredPath>` 或恰为 `<declaredPath>`；前一位必须是分隔符，防 `<declaredPath>.bak` / `<xdeclaredPath>` 误判）。
 * @param {string} resolvedPath
 * @param {string} declaredPath
 * @returns {boolean}
 */
function endsWithDeclaredPath(resolvedPath, declaredPath) {
  if (typeof resolvedPath !== 'string' || resolvedPath === '') return false
  const normalized = resolvedPath.replace(/\\/g, '/')
  if (normalized.length < declaredPath.length) return false
  if (!samePathText(normalized.slice(-declaredPath.length), declaredPath)) return false
  const before = normalized.length - declaredPath.length
  return before === 0 || normalized[before - 1] === '/'
}

/**
 * URE/T-U09：run 创建时刻（`run/created.ts`；`scope/check.wallMs` 的起点，跨重启连续）。
 * 账本里取不到（不应发生）→ 回落 `runStart − Σ节点时长`（M1 elapsed 口径），不中断采样。
 * @param {any} c
 * @returns {number}
 */
function runCreatedAt(c) {
  const created = (c.entryLog ?? []).find((entry) => /** @type {any} */ (entry)?.event === JOURNAL_EVENT.RUN_CREATED)
  if (created !== undefined && Number.isFinite(created.ts)) return /** @type {number} */ (created.ts)
  return c.runStart - (c.stats?.durationMsSoFar ?? 0)
}

/**
 * M1/T4（ADR-011 §8）：跨 storage 根不 resume（防止把旧根/伪造根的 run 拿到新根续跑）。
 * 必须在获取 owner.lock 之前调用（抛错不泄漏锁）。
 */
function assertResumeStorageRoot(entries, options, runId) {
  if (options.storage === undefined || options.storage === null) return
  const created = entries.find((entry) => /** @type {any} */ (entry)?.event === JOURNAL_EVENT.RUN_CREATED)
  const recorded = /** @type {any} */ (created)?.payload?.storage
  const recordedRoot = recorded?.rootRealpath ?? recorded?.root
  const currentRoot = /** @type {any} */ (options.storage)?.rootRealpath ?? /** @type {any} */ (options.storage)?.root
  if (
    typeof recordedRoot === 'string' &&
    recordedRoot !== '' &&
    typeof currentRoot === 'string' &&
    currentRoot !== '' &&
    !samePathText(recordedRoot, currentRoot)
  ) {
    flowError(
      ERROR_CODES.E_STORAGE_ROOT_MISMATCH,
      `跨 storage 根 resume 被拒绝：journal 记录 root=${recordedRoot}，当前 root=${currentRoot}`,
      { runId, recordedRoot, currentRoot },
    )
  }
}

/** 模拟进程崩溃（测试把执行到一半的内存态丢弃、从 journal 继续）。 */
export class SimulatedCrash extends Error {
  constructor(message = 'simulated process crash') {
    super(message)
    this.name = 'SimulatedCrash'
  }
}

/**
 * @typedef {object} RunOptions
 * @property {string} [runId] 指定 runId（确定性测试 / 外部指定）
 * @property {Record<string, unknown>} [variables] 覆盖/追加初始变量
 * @property {AbortSignal} [signal] 外部取消信号
 * @property {string} [journalDir] 本次 run 的 journal 目录（覆盖引擎默认）
 * @property {object} [journal] 直接注入 journal 写入器（MemoryJournal/JournalWriter）
 * @property {Record<string, unknown>} [executorContext] 传给执行器的宿主上下文（parentAgent/cwd 等）
 * @property {object} [storage] M1/T4：存储留痕（root/rootRealpath/runCwd/runCwdSource/flowSource/configSource）写入 run/created
 * @property {object} [flowSource] M1/T4：流程来源留痕（inline | {kind:'file', realPath, sha256}）写入 run/created
 * @property {string} [anchorRef] M1/T4：外部锚点引用（ADR-018）写入 run/created
 * @property {'flow'|'dag'} [engineFace] URE/T-U02：引擎面（由入口工具 mint：`flow_run`→`flow`、`dag_run`→`dag`；
 *   缺省 `flow`；不在闭集 → E_USAGE）。写入 `run/created.payload.engineFace`，取锁前冻结、运行期只读（docs/20 AI-9）。
 * @property {string | null} [parentRunId] URE：父 run（递归调用时由引擎派生；根 run = null）
 * @property {string} [path] URE：本 run 在根账本中的路径（根 run 恒 `/`；形状由 journal.js `isValidPathShape` 校验，
 *   非法 → E_USAGE——UB-14「路径只由引擎派生」的入口断言）
 * @property {string | null} [coreSha256] URE：flow-core 源码指纹（插件适配层计算后传入；内核不自读源码；ADR-017 对账用）
 * @property {number | null} [queuedAt] URE：进入执行槽排队的时间戳（**引擎时钟域**，毫秒；插件层排队发生在 journal 创建前，
 *   故落 `run/created.payload.queuedAt` 而非独立事件；`queuedMs = run/started.ts − queuedAt`）
 * @property {string[] | null} [toolsAllowed] URE：节点会话工具白名单的**旧显式列表**入口（T-U02 透传口径：非字符串 / 空项静默丢弃）。
 *   T-U28 起在 `dag` 面被当作授权闭包来源（与 `grants` 互斥；通配符 → E_USAGE），落账值 = 派生后的白名单；`flow` 面恒 null = 不裁剪。
 * @property {string[]} [grants] URE/T-U28（U-ADR-015）：根会话的授权闭包——扁平字符串数组（闭集、无通配、非法项 → E_USAGE）。
 *   仅 `dag` 面读取：节点工具白名单 `toolsAllowed[]` 由它派生（剥离拒绝表：`dag_*`/`flow_*`/`tree_*`、问人与外部发送类、
 *   控制面类工具），落 `run/created.payload.grants` / `toolsAllowed`，并经执行器 `ctx.toolsAllowed` 交给桥做启动前 preset 裁剪。
 *   未声明 = 空闭集（dag 面 fail-closed）；`flow` 面忽略。
 * @property {{ afterNodeStart?: Function, afterNodeSettled?: Function }} [hooks] 测试钩子（可抛 SimulatedCrash）
 * @property {object} [compiled] 已编译的 {flow, graph}
 * @property {'safe'|'relaxed'} [callerTier] M1/T8：调用方档位上限（插件按 callerOrigin 解析；未给 = 无 ceiling）
 * @property {'user'|'subagent'|'unknown'} [callerOrigin] M1/T8：调用方来源（插件从 exec.agent.session.header 解析）
 * @property {(info: { runId: string, nodeId: string, attempt: number, sessionId: string, tier: 'safe'|'relaxed' }) => void} [onNodeSessionSpawned]
 * @property {string} [callerSessionId] URE/T-U20（单编排根）：调用方会话 id（插件从 `exec.agent.session.header` 解析）。
 *   仅 `dag` 面读取；缺省 = 调用方身份未知，内核无从判定嵌套（工具面强制提供由插件侧承担）。
 * @property {string[]} [callerLineage] URE/T-U20：调用方会话血缘（索引 0 = 调用方自身，逐级向外至无父顶层会话；
 *   含 subagent → subagent 的孙会话）。给了则 `callerLineage[0]` 必须等于 `callerSessionId`；缺省 = 只判调用方自身。
 *   M1/T8：节点会话 spawn 钩子（插件维护 `nodeSessionId → owningRun.flowTier` 内存索引，用于 callerOrigin ceiling）。
 */

/**
 * @typedef {object} RunResult
 * @property {string} runId
 * @property {string} status
 * @property {unknown} result
 * @property {Record<string, unknown>} variables
 * @property {Record<string, any>} nodes
 * @property {Array<any>} nodeList
 * @property {Array<{from: string, to: string, selected: boolean}>} edges
 * @property {{ nodeExecutions: number, retries: number, durationMs: number }} stats
 * @property {null | { code: string, message: string, details: object }} error
 * @property {{ path: string, entries: number, lastSeq: number }} journal
 * @property {string} flowHash
 * @property {import('./events.js').FlowEvent[]} events
 * @property {boolean} alreadyCompleted
 */

/**
 * 流程引擎。
 */
export class FlowEngine {
  /**
   * @param {{
   *   executors?: Record<string, any>,
   *   clock?: { now: () => number, sleep: (ms: number) => Promise<void> },
   *   budgets?: Partial<Record<string, number>>,
   *   journalDir?: string | null,
   *   hooks?: { afterNodeStart?: Function, afterNodeSettled?: Function },
   *   log?: (message: string) => void,
   *   maxResultBytes?: number,
   *   engineVersion?: string,
   * }} [options]
   */
  constructor(options = {}) {
    this.executors = options.executors ?? {}
    this.clock = options.clock ?? systemClock()
    this.budgetOverrides = options.budgets ?? {}
    this.journalDir = options.journalDir ?? null
    this.defaultHooks = options.hooks ?? {}
    this.log = options.log ?? (() => {})
    this.engineVersion = options.engineVersion ?? ENGINE_VERSION
    // M1/T3（§18-D3）：抽取 maxBytes 全局缺省；节点级 config.output.maxBytes / config.maxResultBytes 可覆盖。
    this.maxResultBytes =
      typeof options.maxResultBytes === 'number' && Number.isFinite(options.maxResultBytes) && options.maxResultBytes > 0
        ? Math.trunc(options.maxResultBytes)
        : DEFAULT_MAX_RESULT_BYTES
    // URE/T-U04（`18` §4）：artifact 落盘阈值 T（字节；0 = 关闭）+ 缺省 artifact 存储（run/resume 选项可覆盖）。
    // 仅 dag 面读取；flow 面保持 M1 行为（输出恒内联）。
    this.artifactThresholdBytes = engineIntOption(options.artifactThresholdBytes, DEFAULT_ARTIFACT_THRESHOLD_BYTES, 'artifactThresholdBytes', { min: 0 })
    this.defaultArtifactStore = options.artifactStore ?? null
    // URE/T-U18（docs/16 U-R10 / U-R10a；仅 dag 面读取）：计划级 verify 缺省策略的部署缺省。
    // 不得为 `none`——docs/18 §3「none 只能由根计划显式声明」；根计划经 run 选项 `verifyPolicy:'none'` 显式声明。
    const defaultVerifyPolicy = options.verifyPolicy === undefined ? DEFAULT_VERIFY_POLICY : options.verifyPolicy
    if (typeof defaultVerifyPolicy !== 'string' || !VERIFY_POLICIES.includes(defaultVerifyPolicy) || defaultVerifyPolicy === 'none') {
      throw new FlowError(
        ERROR_CODES.E_FLOW_CONFIG,
        `FlowEngine：verifyPolicy 部署缺省必须是闭集内非 none 的策略（${VERIFY_POLICIES.filter((/** @type {string} */ policy) => policy !== 'none').join(' | ')}；收到 ${options.verifyPolicy === undefined ? '缺省' : JSON.stringify(options.verifyPolicy) ?? String(options.verifyPolicy)}）`,
        { option: 'verifyPolicy', verifyPolicy: options.verifyPolicy ?? null },
      )
    }
    this.defaultVerifyPolicy = defaultVerifyPolicy
    // URE/T-U15a：节点技能模板目录（createEngine 已 normalize 的 `{ catalog: <normalized>, sha256 }`；
    // 直构造时原样透传——运行期按需判空，compile 校验经 validateFlowDefinition options.skillCatalog 走）。
    this.skillCatalog = options.skillCatalog ?? null
    /**
     * URE/T-U05：`injectInterrupt` 的调用准入（docs/18 §6 加固①②）。
     * - `interruptPort`：`'closed'`（缺省——生产姿态：不带 capability 的调用一律拒）/ `'test'`（仅测试与离线构建：
     *   离线夹具没有身份体系，允许不带 capability 的调用走到等待保护判定）。端口不开在模型工具面上。
     * - `capabilityVerifier`：writer capability 的校验函数（`async (capability, {kind, runId, path}) => boolean`）；
     *   调用带了 capability 就必须经它校验——缺校验器即 fail-closed。生产令牌铸造/校验归 T-U19。
     */
    const interruptPort = options.interruptPort === undefined ? 'closed' : options.interruptPort
    if (interruptPort !== 'closed' && interruptPort !== 'test') {
      throw new FlowError(ERROR_CODES.E_FLOW_CONFIG, `FlowEngine：interruptPort 只接受 closed | test（收到 ${JSON.stringify(interruptPort) ?? String(interruptPort)}）`, { option: 'interruptPort', interruptPort })
    }
    this.interruptPort = interruptPort
    const capabilityVerifier = options.capabilityVerifier === undefined ? null : options.capabilityVerifier
    if (capabilityVerifier !== null && typeof capabilityVerifier !== 'function') {
      throw new FlowError(ERROR_CODES.E_FLOW_CONFIG, 'FlowEngine：capabilityVerifier 必须是函数', { option: 'capabilityVerifier' })
    }
    this.capabilityVerifier = capabilityVerifier
    /**
     * URE/T-U04：活跃 run 的 artifact 读索引（runId → 运行上下文 `c`）。随活跃上下文存亡
     * （`_unregisterRun` 清除）——已收口 run 的内容读取不在内核范围（审计导出走存储侧显式授权，T-U29）。
     * 不是第二份「活跃 run 登记」：活跃 run 的唯一登记仍是 `runRegistry`。
     * @type {Map<string, any>}
     */
    this.artifactLeads = new Map()
    /**
     * URE/T-U19：根 run 的进程内令牌（runId → `mintRunCapabilities` 结果）。dag 面 `run/created` 前 mint；
     * **挂起（SUSPENDED）后保留、run/ended 后清除**（`_recordRunEnded`）。跨进程随进程丢失——
     * 缺失即 fail-closed（`applySettlement` → `E_GATE_RESUME_UNSUPPORTED{reason:'capability-lost'}`）。
     * 不入 journal 明文、不下发节点会话、不进模型工具面（账本只落 `capabilityFingerprint`）。
     * @type {Map<string, { runId: string, runKey: string, writer: string, publish: string }>}
     */
    this.capabilityLeads = new Map()
    /**
     * URE/T-U20：活跃 run 的运行上下文索引（runId → `c`，**两面都登记**；`run()` 建上下文后登记，
     * `resume()` 续跑路径同样登记，`_unregisterRun` 清除）。用途 = 把 `dag_run/rejected` 落到**外层活跃 run**
     * 的账本（单编排根的留痕属于被嵌套的那个 run，而不是被拒的调用）。不是第二份「活跃 run 登记」。
     * @type {Map<string, any>}
     */
    this.liveContexts = new Map()
    /**
     * D-08（T-U35）：活跃节点上下文索引（runId → Map<sessionId, entry>；仅 dag 面）。
     * entry = { frame, node, attempt, state, sessionId }：`_invokeExecutor` 的 `onSpawned` 在节点会话登记时写入，
     * executor 返回的 finally 注销；`runAdaptiveSubplan`（节点主导编排控制面）据此找到调用节点所属帧/节点/attempt，
     * `authorizeToolCall` 的 U-28 窄豁免只对这里命中的活跃 adaptive 节点会话生效。不是第二份活跃 run 登记。
     * @type {Map<string, Map<string, any>>}
     */
    this.activeNodeContexts = new Map()
    /**
     * URE/T-U21a：审计登记表（人工/Lead 预先登记的授权 id + 已登记的审计会话；五要素 ①③ 的来源）。
     * `audit/session/registered` 另写**独立审计账本**（端口 `auditLedger.append`，缺省 `options.auditLedger`，
     * `openAudit` 调用可覆盖）——账本是登记的事实源，登记表是它的进程内读面；无账本端口不登记（fail-closed）。
     * @type {AuditRegistry}
     */
    this.auditRegistry = new AuditRegistry()
    const auditLedger = options.auditLedger ?? null
    if (auditLedger !== null && (typeof auditLedger !== 'object' || Array.isArray(auditLedger) || typeof auditLedger.append !== 'function')) {
      throw new FlowError(ERROR_CODES.E_FLOW_CONFIG, 'FlowEngine：auditLedger 必须是带 append(event, payload) 的对象（独立审计账本写入端口）', { option: 'auditLedger' })
    }
    /** @type {{ append: (event: string, payload: object) => any } | null} */
    this.defaultAuditLedger = auditLedger
    this.bus = new EventBus()
    /**
     * 活跃 run 登记（M1/需求2「多流程并发」；URE T-U01 收敛为 RunRegistry 门面）。
     * 旧实现只有单个 `this.activeRun`：并发 run 会互相覆盖、任一 run 的 finally 清空登记
     * → `cancel()` 误取消/丢取消。M1 改为 Map；URE P0/T-U01 把 Map 收进 `run-registry.js`——
     * 引擎只经 `runRegistry` 读写，不另持第二份 Map；兼容观测面 `activeRuns`（Map）/`activeRun` 不变。
     * @type {RunRegistry}
     */
    this.runRegistry = new RunRegistry()
    // M1/T9（§18-D6）：并发上限三层取 min 的部署侧输入。2026-12-15 D-07：部署缺省 3→5。
    // maxConcurrency = 部署策略上限（缺省 5）；hostMaxActiveSubagents = 宿主子会话上限（DSH 默认 8）；
    // concurrencySafetyMargin = 给父会话/judge/面板预留的余量（缺省 2；8−2=6 ≥ 5）。
    this.maxConcurrency = engineIntOption(options.maxConcurrency, 5, 'maxConcurrency')
    this.hostMaxActiveSubagents = engineIntOption(options.hostMaxActiveSubagents, 8, 'hostMaxActiveSubagents')
    this.concurrencySafetyMargin = engineIntOption(options.concurrencySafetyMargin, 2, 'concurrencySafetyMargin', { min: 0 })
  }

  /**
   * 订阅事件（`*` 订阅全部）；返回取消订阅函数。
   * @param {string} type
   * @param {Function} handler
   * @returns {() => void}
   */
  on(type, handler) {
    return this.bus.on(type, handler)
  }

  /** 订阅全部事件。 @param {Function} handler */
  onAny(handler) {
    return this.bus.onAny(handler)
  }

  /**
   * 兼容观测面（只读）：runId → { runId, controller, reason? } 的 Map（= `runRegistry.entries`，同一对象）。
   * `.size` / `.get(runId)` / `.values()` 与 M1 一致；写登记请走 `runRegistry`。
   * @returns {Map<string, { runId: string, controller: AbortController, reason?: string }>}
   */
  get activeRuns() {
    return this.runRegistry.entries
  }

  /**
   * 兼容旧观测面（只读）：恰好 1 个活跃 run → 该 run 的登记；0 个或并发多个 → null。
   * 并发多个时请遍历 `activeRuns`（或按 runId 调 `cancel(reason, runId)`）。
   * @returns {null | { runId: string, controller: AbortController, reason?: string }}
   */
  get activeRun() {
    return this.runRegistry.sole()
  }

  /**
   * 取消活跃 run（中断在跑节点）。
   * - 给定 `runId`：只取消该 run（并发 run 之间互不串扰；不存在/已结束 → false）；
   * - 缺省 `runId`：取消**当前全部**活跃 run（兼容旧单 run 语义；多 run 下精确取消请传 runId）。
   * @param {string} [reason]
   * @param {string} [runId]
   * @returns {boolean} 是否命中至少一个活跃 run（旧实现返回 undefined，布尔为增量能力，不改变既有调用）
   */
  cancel(reason = 'cancelled by caller', runId = undefined) {
    return this.runRegistry.cancel(reason, runId)
  }

  /**
   * URE/T-U03（K-12）+ T-U30（K-13）**取消入口**：`cancelRun(runId, { reason, path })`（docs/16 U-R05 `cancel(runId, path?)` /
   * docs/18 §6「path 级取消」）。目标路径做**段边界前缀匹配**（`/a` 不命中 `/ab`）：
   * - 目标覆盖 run 根路径（缺省 `/`）→ 根级取消：run 级 abort → 节点级 AbortController + `executor.dispose`，沿用既有取消传播；
   *   `dag` 面账本 `cancel/requested → propagated → ack → path/ended → run/ended{cancelled}`，`flow` 面账本保持 M1 形状；
   * - 目标是子路径 → 取**账本派生**的开着的子路径（`plan/opened` 减 `plan/closed`）中落在该子树内者：P0 无子计划 →
   *   无活跃对象 → `not-active`、零账本；若存在开着的非根子路径而子树取消尚未接线（P1 T-U07）→ **显式拒绝，不静默降级为根级取消**；
   * - 命中 → `{ runId, path, mode, requested: true, status: 'requested', reason }`（reason = 首次取消原因；重复调用幂等——
   *   恰一次 abort、锚点恰一条）；**同步返回、不等待级联完成**（终态以 `run/ended` 为准）；
   * - 未命中 → `{ …, requested: false, status: 'not-active', reason: null }`：不抛错、零账本。未知的 runId、已终态、
   *   挂起态在内核内不可区分（引擎不持有 runId → journal 的映射）；挂起态 run 的取消与等待中门禁结算 `cancelled`
   *   归 T-U13（中心）；
   * - 入参非法 → `E_USAGE`（先校验后动手，零副作用）。
   * 与 M1 `cancel(reason, runId)` 并存（后者签名 reason 在前、缺省取消全部活跃 run，保持不变）。
   * 不进模型工具面（插件 `dag_cancel` 工具 T-U34 包装本入口；不传任何状态写入能力）。
   * @param {string} runId
   * @param {{ reason?: string, path?: string }} [options]
   * @returns {{ runId: string, path: string, mode: 'run' | 'path', requested: boolean, status: 'requested' | 'not-active', reason: string | null }}
   */
  cancelRun(runId, options = undefined) {
    const request = normalizeCancelRunArgs(runId, options)
    const handle = this.runRegistry.get(request.runId)
    const live = this.artifactLeads.get(request.runId) ?? null
    const target = resolveCancelTarget({
      runPath: typeof live?.runPath === 'string' ? live.runPath : ROOT_PATH,
      openPaths: live === null ? [] : this._openSubPaths(live),
      path: request.path,
    })
    const receipt = { mode: target.mode, path: request.path }
    if (handle === undefined) return buildCancelRunResult(request.runId, null, false, receipt)
    if (target.mode === 'path' && target.paths.length > 0) {
      throw flowError(ERROR_CODES.E_USAGE, `cancelRun：目标路径 ${request.path} 下存在开着的子计划，但子树取消尚未接线（URE P1 T-U07）；不静默降级为根级取消`, {
        runId: request.runId,
        path: request.path,
        openPaths: target.paths,
      })
    }
    if (target.mode === 'run') {
      this.runRegistry.cancel(request.reason, request.runId)
      return buildCancelRunResult(request.runId, handle, true, receipt)
    }
    return buildCancelRunResult(request.runId, null, false, receipt)
  }

  /**
   * URE/T-U30：**账本派生**的「开着的子路径」（`plan/opened{path}` 减去其后同路径的 `plan/closed{path}`）——账本是唯一事实源，
   * 引擎不另持内存路径表。P0 无子计划（子计划接线归 P1 T-U07）→ 恒为空数组。
   * @param {object} c 活跃 dag run 的运行上下文（`c.entryLog` = 账本条目）
   * @returns {string[]}
   */
  _openSubPaths(c) {
    const open = new Set()
    for (const entry of c.entryLog) {
      if (entry.event !== JOURNAL_EVENT.PLAN_OPENED && entry.event !== JOURNAL_EVENT.PLAN_CLOSED) continue
      const path = entry.payload?.path
      if (typeof path !== 'string' || path === '') continue
      if (entry.event === JOURNAL_EVENT.PLAN_OPENED) open.add(path)
      else open.delete(path)
    }
    return [...open]
  }

  /** 登记活跃 run（M1/需求2 并发；URE T-U01：委托 RunRegistry，按 runId 隔离、重复登记不静默覆盖）。 */
  _registerRun(runId, controller) {
    return this.runRegistry.register(runId, controller)
  }

  /** 注销活跃 run（finally / 崩溃路径必调；只删除自己的条目，不影响其他并发 run）。 */
  _unregisterRun(runId) {
    // URE/T-U04：artifact 读索引随活跃上下文一同销毁（finally 统一走这里；崩溃路径同样清）。
    this.artifactLeads.delete(runId)
    // URE/T-U20：运行上下文索引与节点会话登记（registry 内随 unregister 清）同步销毁。
    this.liveContexts.delete(runId)
    // D-08：活跃节点上下文索引随 run 一同销毁。
    this.activeNodeContexts.delete(runId)
    return this.runRegistry.unregister(runId)
  }

  /**
   * D-08：查活跃节点上下文（按调用会话自身 id；lineage 只用于归属判定，不放宽到子会话）。
   * @param {string} runId
   * @param {string | null} sessionId
   * @returns {any | null}
   */
  _activeNodeContextOf(runId, sessionId) {
    if (typeof runId !== 'string' || typeof sessionId !== 'string' || sessionId === '') return null
    const entries = this.activeNodeContexts.get(runId)
    if (!(entries instanceof Map)) return null
    return entries.get(sessionId) ?? null
  }

  /** D-08：U-28 窄豁免判定——调用会话自身是活跃 adaptive 节点会话时放行 `dag_subplan_run`。 */
  _activeAdaptiveNodeContextOf(runId, sessionId) {
    const entry = this._activeNodeContextOf(runId, sessionId)
    if (entry === null) return null
    if (!isPlainObject(entry.node?.config?.subplan) || entry.node.config.subplan.mode !== 'adaptive') return null
    return entry
  }

  /**
   * URE/T-U04（仅 dag 面）：把运行上下文登记为 artifact 读索引，并从既有账本重建 `artifact/written` 索引
   * （resume 续跑或恢复后仍可按引用读取崩溃前落盘的 artifact）。flow 面不登记（读 API 对 flow 面 = run 不活跃）。
   * @param {any} c
   * @param {RunOptions} options
   */
  _attachArtifactLead(c, options) {
    if (c.engineFace !== 'dag') return
    const store = options.artifactStore ?? this.defaultArtifactStore
    c.artifactStore = store ?? null
    c.artifacts = artifactIndexOf(c.entryLog)
    this.artifactLeads.set(c.runId, c)
  }

  /**
   * URE/T-U19：宿主侧取用某 run 的能力令牌视图（**不进 `index.js` 导出面、不进模型工具面**）。
   * 视图不含 `runKey`；settle 令牌按 gateId 现算（按门禁一次性）。run 未 mint / 已终态 / 跨进程 → null。
   * @param {string} runId
   * @returns {null | Readonly<{ runId: string, writer: string, publish: string, settleCapabilityOf: (gateId: string) => string }>}
   */
  capabilitiesOf(runId) {
    return capabilityView(this.capabilityLeads.get(runId) ?? null)
  }

  /**
   * URE/T-U19：run 终态记账的统一出口——记 `run/ended` 之后清除该 run 的进程内令牌（终态后不得再结算）。
   * @param {any} c
   * @param {Record<string, unknown>} payload
   */
  _recordRunEnded(c, payload) {
    // URE/T-U31（仅 dag 面）：先以根 `path/ended{path, status, reason}` 收口该 path，再记 `run/ended`
    // （`docs/18` §6 取消结算顺序 ③「最后 path/ended / run/ended」；order 空间里 run/ended 是尾哨兵，必须最后）。
    if (c.engineFace === 'dag') {
      const status = typeof payload.status === 'string' ? payload.status : null
      this._record(c, JOURNAL_EVENT.PATH_ENDED, {
        path: c.runPath,
        status,
        reason:
          status === RUN_STATUS.CANCELLED
            ? c.cancelReason
            : status === RUN_STATUS.FAILED
              ? (payload.error !== null && payload.error !== undefined && typeof payload.error.code === 'string' ? payload.error.code : null)
              : null,
      })
    }
    this._record(c, JOURNAL_EVENT.RUN_ENDED, payload)
    this.capabilityLeads.delete(c.runId)
  }

  /**
   * URE/T-U05（仅 dag 面；**不进模型工具面，也不从 `index.js` 导出给插件工具面**）：中断注入端口。
   * `docs/18` §6：外观层（竹节接力 / 定时收割 / 取消通道）**只能**经本通道发起中断，不得直接打断节点会话。
   * 判定序（越靠前越不产生副作用）：
   *   ① 请求形状（`E_USAGE`，零账本）；
   *   ② run 在本进程活跃 → 进程内上下文；否则读账本（挂起 run 跨进程可注入）；
   *   ③ 子树归属：目标 path 须为 run 自身 path 或其子树（`E_PATH_OUT_OF_SCOPE`，零账本——越界请求不得产生条目）；
   *   ④ 调用准入：capability 校验（拒 → `interrupt/rejected{reason:'capability-denied'}` + `E_CAPABILITY_DENIED`）；
   *   ⑤ 等待保护：目标子树内有等待者 → `interrupt/rejected{reason:'waiting-protected'}`，**不中断**（U-06）；
   *   ⑥ 其余 → `interrupt/accepted` + 走既有取消通道（`docs/18` 等待态条：取消优先于等待表，且留痕）。
   * `source` 闭集 → `actor` 由引擎派生，调用方不自报。
   * @param {string} runId
   * @param {string} path
   * @param {{ source: string, capability?: unknown, journal?: object, journalDir?: string }} [options]
   * @returns {Promise<{ runId: string, accepted: boolean, reason: string|null, waiting: object[] }>}
   */
  async injectInterrupt(runId, path, options = {}) {
    const request = resolveInterruptRequest(runId, path, options)
    const live = this.artifactLeads.get(request.runId) ?? null
    if (live !== null) return this._injectInterruptLive(live, request)
    return this._injectInterruptSuspended(request, options)
  }

  /** 子树归属断言（docs/18 §6 加固②）：目标 path 不在该 run 的会话子树内 → `E_PATH_OUT_OF_SCOPE`（零账本）。 */
  _assertInterruptSubtree(runPath, request, entries) {
    if (!targetInRunSubtree(entries, runPath, request.path)) {
      throw new FlowError(
        ERROR_CODES.E_PATH_OUT_OF_SCOPE,
        `injectInterrupt：目标 path 不在 run ${request.runId} 的会话子树内（runPath=${runPath}）`,
        { runId: request.runId, path: request.path, runPath },
      )
    }
  }

  /**
   * 调用准入（docs/18 §6 加固①②）：带了 capability 就必须经 `capabilityVerifier` 校验（缺校验器 / 抛错 / 非 true 一律拒）；
   * 不带 capability 仅当引擎以 `interruptPort:'test'` 构造（测试与离线构建）才放行。
   * @returns {Promise<boolean>}
   */
  async _interruptCapabilityOk(request) {
    const capability = request.capability
    if (capability === null || capability === undefined) return this.interruptPort === 'test'
    // URE/T-U19：内核原生 writer 令牌（`docs/18` §5：writer 同时是 `injectInterrupt` 的调用凭据）——常量时间比对；
    // 不匹配不在此处放行也不在此处拒绝，继续走下方 `capabilityVerifier` / `test` 端口规则（伪造令牌在 `closed` 端口下必拒）。
    const caps = this.capabilityLeads.get(request.runId) ?? null
    if (caps !== null && verifyWriterCapability(caps, request.runId, capability)) return true
    if (this.capabilityVerifier === null) return false
    let verdict
    try {
      verdict = await this.capabilityVerifier(capability, { kind: 'writer', runId: request.runId, path: request.path })
    } catch {
      return false
    }
    return verdict === true
  }

  _capabilityDenied(request) {
    return new FlowError(
      ERROR_CODES.E_CAPABILITY_DENIED,
      `injectInterrupt：调用方未持有有效的 writer capability（source=${request.source}）`,
      { runId: request.runId, path: request.path, source: request.source },
    )
  }

  /** 活跃 dag run 的注入：全部经 `_record`（与引擎同一写入口、同一 order 计数）。 */
  async _injectInterruptLive(c, request) {
    this._assertInterruptSubtree(c.runPath, request, c.entryLog)
    const base = { path: request.path, source: request.source, actor: request.actor }
    if (!(await this._interruptCapabilityOk(request))) {
      this._record(c, JOURNAL_EVENT.INTERRUPT_REJECTED, { ...base, reason: 'capability-denied' })
      throw this._capabilityDenied(request)
    }
    const waiting = waitingInSubtree(deriveWaiting(c.entryLog, { events: WAITING_EVENTS }), request.path)
    if (waiting.length > 0) {
      this._record(c, JOURNAL_EVENT.INTERRUPT_REJECTED, { ...base, reason: 'waiting-protected', waiting })
      return { runId: request.runId, accepted: false, reason: 'waiting-protected', waiting }
    }
    this._record(c, JOURNAL_EVENT.INTERRUPT_ACCEPTED, base)
    // 取消优先于等待表（docs/18 等待态条）：accepted 即走既有取消通道——取消锚点、终态、迟到结果留痕由 T-U17 统一承担。
    this.cancel(`interrupt:${request.source}`, c.runId)
    return { runId: request.runId, accepted: true, reason: null, waiting: [] }
  }

  /**
   * 非活跃 run（已挂起——`run()` 已返回 SUSPENDED、上下文已注销）的注入：读账本判定，拒绝时**追加账本**留痕。
   * 账本来源：调用方传入的内存 journal（有 `append`/`snapshot`）或 journalDir 下的文件（持 owner.lock 追加，与 resume 同式）。
   */
  async _injectInterruptSuspended(request, options) {
    /** @type {{ kind: 'memory'|'file', journal?: object, dir?: string, entries: object[] }} */
    let handle
    if (options?.journal && typeof options.journal.append === 'function' && typeof options.journal.snapshot === 'function') {
      handle = { kind: 'memory', journal: options.journal, entries: options.journal.snapshot() }
    } else {
      const dir = options?.journalDir ?? this.journalDir
      if (!dir) {
        throw new FlowError(
          ERROR_CODES.E_JOURNAL_MISSING,
          `injectInterrupt：run ${request.runId} 不在本进程活跃，且未提供 journal / journalDir`,
          { runId: request.runId },
        )
      }
      let read
      try {
        read = readJournal({ dir, runId: request.runId })
      } catch (error) {
        throw error instanceof FlowError ? error : normalizeError(error)
      }
      handle = { kind: 'file', dir, entries: read.entries }
    }
    const { entries } = handle
    const identity = resolveRecordedIdentity(entries)
    // flow 面 run 没有等待保护语义：注入端口对它不存在（零账本）。
    if (identity.engineFace !== 'dag') {
      throw new FlowError(ERROR_CODES.E_USAGE, `injectInterrupt：run ${request.runId} 不是 dag 面的 run`, { runId: request.runId, engineFace: identity.engineFace })
    }
    const replay = replayJournal(entries)
    if (replay.final) {
      throw new FlowError(
        ERROR_CODES.E_RUN_INVALID_STATE,
        `injectInterrupt：run ${request.runId} 已收口（${replay.final.status}），无会话可中断`,
        { runId: request.runId, status: replay.final.status, reason: 'RUN_TERMINATED' },
      )
    }
    const waiting = deriveWaiting(entries, { events: WAITING_EVENTS, pendingGates: replay.pendingGates, path: identity.runPath })
    this._assertInterruptSubtree(identity.runPath, request, entries)
    if (waitingInSubtree(waiting, request.path).length === 0) {
      // 非活跃且该子树无等待者 = 崩溃未收口等异常态：没有存活的会话可中断，不写账本。
      throw new FlowError(
        ERROR_CODES.E_RUN_INVALID_STATE,
        `injectInterrupt：run ${request.runId} 不在本进程活跃，且目标子树没有等待中的会话`,
        { runId: request.runId, reason: 'RUN_NOT_ACTIVE' },
      )
    }
    const base = { path: request.path, source: request.source, actor: request.actor }
    if (!(await this._interruptCapabilityOk(request))) {
      this._appendInterruptRejected(handle, request, { ...base, reason: 'capability-denied' })
      throw this._capabilityDenied(request)
    }
    const inSubtree = waitingInSubtree(waiting, request.path)
    this._appendInterruptRejected(handle, request, { ...base, reason: 'waiting-protected', waiting: inSubtree })
    return { runId: request.runId, accepted: false, reason: 'waiting-protected', waiting: inSubtree }
  }

  /** 给非活跃 run 的账本追加一条 `interrupt/rejected`（order 与引擎 resume 追加同式：epoch 取账本最大值、rank 0、`sub` 顺延）。 */
  _appendInterruptRejected(handle, request, payload) {
    const event = JOURNAL_EVENT.INTERRUPT_REJECTED
    const order = nextExternalOrder(handle.entries, event)
    if (order === null) {
      throw new FlowError(
        ERROR_CODES.E_RUN_INVALID_STATE,
        `injectInterrupt：run ${request.runId} 的账本是 v1（无 order），不支持追加控制面事件`,
        { runId: request.runId, reason: 'JOURNAL_VERSION_UNSUPPORTED' },
      )
    }
    // URE/T-U31：控制面追加同样带通用审计字段——planId / attempt 取缺省，deadline 由账本派生
    // （run/created.ts + limits.maxWallClockMs，与活跃 run 的 c.scope.deadline 同式）；path / actor 为事件自带。
    const audited = { planId: null, attempt: 1, deadline: this._ledgerDeadline(handle.entries), ...payload }
    if (handle.kind === 'memory') {
      handle.journal.append(event, audited, order)
      return
    }
    const last = handle.entries[handle.entries.length - 1]
    if (last === undefined) {
      throw new FlowError(ERROR_CODES.E_JOURNAL_INCOMPLETE, `injectInterrupt：run ${request.runId} 的账本为空`, { runId: request.runId })
    }
    // 与 resume 续写同式：持 owner.lock、接续 seq / hash 链（另一进程仍持有该 run 时 E_RUN_LOCKED fail-closed）。
    const writer = new JournalWriter({
      dir: handle.dir,
      runId: request.runId,
      now: () => this.clock.now(),
      lock: true,
      startSeq: last.seq,
      prevHash: last.hash,
      mode: 'resume',
      recordVersion: 2,
    })
    try {
      writer.append(event, audited, order)
    } finally {
      writer.close()
    }
  }

  /**
   * URE/T-U31：非活跃 run 追加控制面事件时的 run 级绝对截止（账本派生：`run/created.ts + limits.maxWallClockMs`，
   * 与活跃 run 的 `c.scope.deadline` 同式；对不齐 → null，不伪造）。
   * @param {any[]} entries 账本条目
   * @returns {number | null} 绝对截止时刻
   */
  _ledgerDeadline(entries) {
    const created = (entries ?? []).find((entry) => /** @type {any} */ (entry)?.event === JOURNAL_EVENT.RUN_CREATED)
    const limit = created?.payload?.limits?.maxWallClockMs
    return Number.isFinite(created?.ts) && Number.isInteger(limit) ? created.ts + limit : null
  }

  /**
   * URE/T-U18（仅 dag 面）：把计划级 verify 设置挂到运行上下文。
   * - `verifyPort`：独立验证执行器（command / llm-judge / composite / human / adversarial 的执行面；run/resume 选项注入）；
   * - `verifyPolicy` / `verifyAdversarial`：计划级缺省策略与 adversarial 维——run 选项优先（显式声明，记入 `run/created`），
   *   resume 时从账本还原（`run/created.payload.verifyPolicy / verifyAdversarial`），都没有 → 引擎部署缺省。
   * flow 面不挂（verify 子系统对 flow 面不存在）。
   * @param {any} c
   * @param {RunOptions} options
   */
  _attachVerifyContext(c, options, plan = null) {
    if (c.engineFace !== 'dag') return
    c.verifyPort = options.verifyPort ?? null
    const recorded = recordedVerifyPolicyOf(c.entryLog)
    // run：计划级设置 = run 选项（显式声明，记入 run/created）；resume：计划在创建时冻结，只从账本还原（resume 选项不得改计划）。
    if (plan && !plan.resume) {
      c.verifyPolicy = plan.policy ?? recorded ?? this.defaultVerifyPolicy
      c.verifyPolicySource = plan.policy !== null ? 'run-option' : recorded !== null ? 'journal' : 'engine-default'
      c.verifyAdversarial = plan.adversarial === true
    } else {
      c.verifyPolicy = recorded ?? this.defaultVerifyPolicy
      c.verifyPolicySource = recorded !== null ? 'journal' : 'engine-default'
      c.verifyAdversarial = recordedVerifyAdversarialOf(c.entryLog)
    }
  }

  /**
   * URE/T-U18：run 选项 `verifyPolicy` / `verifyAdversarial` 解析（仅 dag 面读取；非法 → `E_USAGE`）。
   * 位置 = 取锁/建 journal 之前（零副作用）。flow 面恒返回空计划（新语义只对 dag 面生效）。
   * @param {RunOptions} options
   * @returns {{ policy: string | null, adversarial: boolean, resume: boolean }}
   */
  _resolveVerifyOptions(options) {
    if (options.engineFace !== 'dag') return { policy: null, adversarial: false, resume: false }
    const adversarial = options.verifyAdversarial === undefined ? false : options.verifyAdversarial
    if (typeof adversarial !== 'boolean') {
      throw new FlowError(ERROR_CODES.E_USAGE, `verifyAdversarial 必须是布尔值（收到 ${JSON.stringify(adversarial) ?? String(adversarial)}）`, {
        verifyAdversarial: adversarial,
      })
    }
    return { policy: parseVerifyPolicyOption(options.verifyPolicy), adversarial, resume: false }
  }

  /**
   * URE/T-U19：run 选项 `capabilityRunKey`（**仅测试注入**确定性 runKey；生产缺省取密码学随机）。
   * 位置 = 取锁/建 journal 之前（非法 → `E_USAGE`，零副作用）；flow 面不读取（恒 undefined）。
   * @param {RunOptions} options
   * @returns {string | undefined}
   */
  _resolveCapabilityRunKey(options) {
    if (options.engineFace !== 'dag' || options.capabilityRunKey === undefined) return undefined
    const key = options.capabilityRunKey
    if (typeof key !== 'string' || !/^[0-9a-f]{64}$/.test(key)) {
      throw new FlowError(ERROR_CODES.E_USAGE, 'capabilityRunKey 必须是 64 位小写 hex（仅测试注入用）', {
        capabilityRunKey: typeof key === 'string' ? key : typeof key,
      })
    }
    return key
  }

  /**
   * URE/T-U20：run 选项 `callerSessionId` / `callerLineage` 的解析与校验（**仅 `dag` 面读取**）。
   * 位置 = 取锁/建 journal 之前（非法 → `E_USAGE`，零副作用）。两者都未给 → null（调用方身份未知：内核无从判定，
   * 不拦截——工具面强制提供调用方身份由插件侧承担，见 `evidence/ure/P0/T-U20/README.md` 残留）。
   * @param {{ callerSessionId?: unknown, callerLineage?: unknown }} options
   * @returns {null | { callerSessionId: string | null, lineage: string[] }}
   */
  _resolveCallerIdentity(options) {
    const sessionId = options.callerSessionId
    const lineage = options.callerLineage
    if (sessionId === undefined && lineage === undefined) return null
    if (sessionId !== undefined && (typeof sessionId !== 'string' || sessionId === '')) {
      throw new FlowError(ERROR_CODES.E_USAGE, 'callerSessionId 必须是非空字符串（调用方会话 id）', {
        callerSessionId: typeof sessionId === 'string' ? sessionId : typeof sessionId,
      })
    }
    const chain = normalizeSessionLineage(sessionId, lineage)
    if (lineage !== undefined) {
      if (
        !Array.isArray(lineage) ||
        lineage.length === 0 ||
        lineage.length > MAX_SESSION_LINEAGE ||
        lineage.some((id) => typeof id !== 'string' || id === '')
      ) {
        throw new FlowError(ERROR_CODES.E_USAGE, `callerLineage 必须是 1..${MAX_SESSION_LINEAGE} 个非空字符串的数组（索引 0 = 调用方自身）`, {
          callerLineage: Array.isArray(lineage) ? lineage.map((id) => (typeof id === 'string' ? id : typeof id)) : typeof lineage,
        })
      }
      if (sessionId !== undefined && lineage[0] !== sessionId) {
        throw new FlowError(ERROR_CODES.E_USAGE, 'callerLineage[0] 必须等于 callerSessionId（血缘从调用方自身起算）', {
          callerSessionId: sessionId,
          callerLineage: [...lineage],
        })
      }
    }
    return { callerSessionId: typeof sessionId === 'string' ? sessionId : null, lineage: chain }
  }

  /**
   * URE/T-U20（单编排根，UB-12 / U-R15a / `docs/20` AI-16；**不进 `index.js` 导出面、不进模型工具面**）：
   * 判定「调用方会话 ∈ 任一活跃 run 的会话子树」并在**该 run 的账本**落 `dag_run/rejected{reason:'nested-root'}`。
   * 内核 `run()` 的 `dag` 面守卫与插件工具面（`flow_run`/`dag_run` 入口）共用本入口——判定与留痕只有一份实现。
   * 判定只看引擎账本（`node/spawned{sessionId}` 的进程内投影 + 恢复后账本重建），不看模型自报；
   * 命中 → 返回命中信息（调用方据此拒 `E_DAG_NESTED_ROOT`）；未命中 → null、零账本。
   * @param {{ callerSessionId?: string, callerLineage?: string[], requestedEngineFace?: string, requestedRunId?: string }} request
   * @returns {null | { runId: string, sessionId: string, nodeId: string | null, attempt: number | null }}
   */
  recordNestedRootRejection(request) {
    if (request === null || typeof request !== 'object') {
      throw new FlowError(ERROR_CODES.E_USAGE, 'recordNestedRootRejection：请求必须是对象', {})
    }
    const identity = this._resolveCallerIdentity(request)
    if (identity === null) return null
    const hit = this.runRegistry.findSubtreeHit(identity.lineage)
    if (hit === null) return null
    const callerSession = identity.callerSessionId ?? identity.lineage[0]
    const outer = this.liveContexts.get(hit.runId)
    if (outer === undefined) {
      // 不变量：活跃 run 必有运行上下文（登记与建上下文在同一同步段内）。异常时拒绝照常生效，仅留痕缺失——显式记日志。
      this.log(`dag_run/rejected 留痕缺失：活跃 run ${hit.runId} 无运行上下文`)
    } else {
      this._record(outer, JOURNAL_EVENT.DAG_RUN_REJECTED, {
        reason: 'nested-root',
        callerSession,
        callerLineage: [...identity.lineage],
        hit: { sessionId: hit.sessionId, nodeId: hit.nodeId, attempt: hit.attempt },
        requestedEngineFace: typeof request.requestedEngineFace === 'string' ? request.requestedEngineFace : null,
        requestedRunId: typeof request.requestedRunId === 'string' && request.requestedRunId !== '' ? request.requestedRunId : null,
      })
    }
    return hit
  }

  /**
   * URE/T-U20 + T-U20c：`run()` 入口的单编排根守卫（U-30：调用方位于活跃 `dag` 面 run 子树内时，再起 `dag_run` 或
   * `flow_run` 都拒；身份解析不了的 flow 面调用尽力而为放行）。
   * 位置 = 创建 journal/取锁之前：被拒的嵌套调用零副作用（不建 journal、不登记 run）。
   * 口径（T-U20c Lead 裁定 2026-12-08）：单编排根是「活跃 dag 面 run」的性质，不是被调工具的面——
   * - `dag` 面请求：沿用 T-U20 行为（身份入参交给 `recordNestedRootRejection` 统一校验，非法 → E_USAGE fail-closed）；
   * - `flow` 面请求：**尽力而为**——身份解析不了（含非法取值 E_USAGE）→ 不拦不报错（flow 面无会话头的调用方
   *   〔测试、脚本〕行为不变）；解析成功但调用方不在任何活跃 run 子树内、或外层活跃 run 非 `dag` 面
   *   （flow 面 M1 嵌套语义）、或无运行上下文（挂起/已收口不构成嵌套）→ 不拦；命中活跃 `dag` 面 run 子树
   *   → 走下方既有路径（判定与留痕只有 `recordNestedRootRejection` 一份实现）拒 `E_DAG_NESTED_ROOT`。
   * @param {RunOptions} options
   * @param {'flow' | 'dag'} engineFace
   * @param {string} runId 被拒调用本应使用的 runId（仅留痕）
   */
  _guardNestedRoot(options, engineFace, runId) {
    if (options.callerSessionId === undefined && options.callerLineage === undefined) return
    if (engineFace !== 'dag') {
      // T-U20c（U-30 判据闭合）：flow 面请求同样以「调用方 ∈ 活跃 dag 面 run 子树」为拒件。
      // 尽力而为：身份解析不了（含非法取值 E_USAGE）→ 不拦不报错；dag 面分支不受影响（非法仍 E_USAGE）。
      let identity = null
      try {
        identity = this._resolveCallerIdentity(options)
      } catch (error) {
        // T-U20c 复核 F3：尽力而为 = 不拦不报错，但留一行观测日志（runId + 一句原因；不打印血缘原文）。
        const cause = error instanceof Error ? (typeof error.code === 'string' && error.code !== '' ? error.code : error.message) : String(error)
        this.log(`flow 面 run ${runId}: 调用方身份解析失败，单编排根守卫未生效（${cause}）`)
        return
      }
      if (identity === null) return
      const probe = this.runRegistry.findSubtreeHit(identity.lineage)
      if (probe === null) return
      const outer = this.liveContexts.get(probe.runId)
      if (outer === undefined || outer.engineFace !== 'dag') return
    }
    // 入参原样交给统一入口（校验与判定只有一处生效）；随后的身份解析基于同一入参，不会再抛错。
    const hit = this.recordNestedRootRejection({
      callerSessionId: options.callerSessionId,
      callerLineage: options.callerLineage,
      requestedEngineFace: engineFace,
      requestedRunId: runId,
    })
    if (hit === null) return
    const identity = /** @type {{ callerSessionId: string | null, lineage: string[] }} */ (this._resolveCallerIdentity(options))
    const callerSession = identity.callerSessionId ?? identity.lineage[0]
    // T-U20c 复核 F8：拒绝文案按被调面选词（dag 面文案逐字不变，既有 dag 面 deepEqual 用例不动）。
    const rejectedTool = engineFace === 'flow' ? 'flow_run' : 'dag_run'
    flowError(
      ERROR_CODES.E_DAG_NESTED_ROOT,
      `${rejectedTool} 被拒：调用方会话 ${callerSession} 位于活跃 run ${hit.runId} 的会话子树内（节点 ${hit.nodeId ?? '?'}#${hit.attempt ?? '?'} 的会话 ${
        hit.sessionId
      }）——单编排根（UB-12；拒绝已落账 dag_run/rejected）`,
      {
        runId: hit.runId,
        callerSession,
        callerLineage: [...identity.lineage],
        sessionId: hit.sessionId,
        nodeId: hit.nodeId,
        attempt: hit.attempt,
        requestedRunId: runId,
      },
    )
  }

  /**
   * URE/T-U28（U-ADR-015 强制点 ②；`docs/18` §6「引擎侧对工具调用做拦截」；**不进 `index.js` 导出面、不进模型工具面**）：
   * 节点会话的工具调用授权——`tool` 不在该 run 的白名单 → 拒绝，并在**该 run 的账本**落
   * `tool/rejected{tool, callerPath, reason}`（`docs/20` §5 事件级最低集）。插件侧在宿主 `tool/called` 拦截点
   * 调用本入口，据 `allowed` 决定放行或拒绝执行。口径：
   * - 仅 `dag` 面裁决（flow 面不裁剪——M1 行为不变：恒 `allowed`、零账本）；
   * - run 不活跃（未登记 / 已收口 / 挂起态）或已请求取消 → 拒绝且**不留痕**（前者无运行上下文可写；
   *   后者取消锚点之后白名单不含 `tool/rejected`——AI-17）；
   * - 调用方身份（`sessionId`，可带 `lineage`——索引 0 = 发起调用的会话自身，向上到会话树根；规则同 T-U20 的
   *   `callerSessionId` / `callerLineage`）给出时，血缘任一环命中该 run 已登记的节点会话（账本 `node/spawned` 投影）
   *   即归属成立——节点 → subagent → 工具调用 同样归属到节点（不看模型自报）；未命中 → `caller-not-in-run`
   *   （调用方声称与本 run 有关、账本不认：拒绝并留痕，`actor` = 引擎，声称的会话 id 原样留在 `sessionId`）；
   *   归属成立时命中的 nodeId / attempt 进 order，`actor` = 发起调用的会话；两者都未给 → 仅按白名单裁决（run 级、`actor` = 引擎）；
   * - `callerPath` = 调用方所在计划路径（缺省 `/`；必须是 run 路径本身或账本里开着的子计划路径，否则 `E_USAGE`——
   *   归属以账本为据，根 run 的 `/` 是全路径祖先，只判前缀会放行越界）；
   * - 放行不留痕（账本只记拒绝）；拒绝条目带 `allowlistDigest`（当时生效白名单的快照哈希，AI-12）。
   * @param {string} runId
   * @param {{ tool: string, callerPath?: string, sessionId?: string | null, lineage?: string[] }} request
   * @returns {{ runId: string, tool: string, callerPath: string, sessionId: string | null, allowed: boolean, reason: string | null, recorded: boolean, detail: string | null, entryRef: object | null, nodeId: string | null, attempt: number | null }}
   */
  authorizeToolCall(runId, request) {
    if (typeof runId !== 'string' || runId === '') {
      throw new FlowError(ERROR_CODES.E_USAGE, 'authorizeToolCall：runId 必须是非空字符串', { runId: runId ?? null })
    }
    if (request === null || typeof request !== 'object' || Array.isArray(request)) {
      throw new FlowError(ERROR_CODES.E_USAGE, 'authorizeToolCall：请求必须是对象', {})
    }
    const unknownKeys = Object.keys(request).filter((key) => !TOOL_CALL_REQUEST_KEYS.includes(key))
    if (unknownKeys.length > 0) {
      throw new FlowError(ERROR_CODES.E_USAGE, `authorizeToolCall：未知字段 ${unknownKeys.join(', ')}（闭集：${TOOL_CALL_REQUEST_KEYS.join(', ')}）`, {
        unknownKeys,
      })
    }
    const tool = request.tool
    if (typeof tool !== 'string' || tool === '') {
      throw new FlowError(ERROR_CODES.E_USAGE, 'authorizeToolCall：tool 必须是非空字符串（工具名）', { tool: tool ?? null })
    }
    const callerPath = request.callerPath === undefined || request.callerPath === null ? ROOT_PATH : request.callerPath
    if (!isValidPathShape(callerPath)) {
      throw new FlowError(
        ERROR_CODES.E_USAGE,
        `authorizeToolCall：callerPath 形状非法：${JSON.stringify(request.callerPath)}（须为 /a/b，段非空且无 . 或 ..）`,
        { callerPath: request.callerPath ?? null },
      )
    }
    // 调用方身份：规则与校验同 T-U20（`_resolveCallerIdentity`）；都未给 → null（仅按白名单裁决）。
    const identity = this._resolveCallerIdentity({ callerSessionId: request.sessionId, callerLineage: request.lineage })
    // `sessionId` = 发起调用的会话自身（血缘索引 0；只给 lineage 时同样取得到）。
    const sessionId = identity === null ? null : identity.lineage[0]
    const verdict = (allowed, reason, recorded, detail, extra = {}) => ({
      runId,
      tool,
      callerPath,
      sessionId,
      allowed,
      reason,
      recorded,
      detail,
      entryRef: null,
      nodeId: null,
      attempt: null,
      ...extra,
    })
    const c = this.liveContexts.get(runId)
    if (c === undefined) return verdict(false, 'run-not-active', false, 'not-registered')
    if (c.engineFace !== 'dag') return verdict(true, null, false, 'flow-face-passthrough')
    if (c.cancelId !== null) return verdict(false, 'run-not-active', false, 'cancel-requested')
    // 归属以账本为据（同 T-U05 `targetInRunSubtree`）：根 run 的路径 `/` 语法上是全路径祖先，只判前缀会放行越界——
    // 调用方计划路径必须是 run 路径本身，或账本里开着的子计划路径（P0 无子计划 → 只有 `/`）。
    const openPaths = this._openSubPaths(c)
    if (callerPath !== c.runPath && !openPaths.includes(callerPath)) {
      throw new FlowError(
        ERROR_CODES.E_USAGE,
        `authorizeToolCall：callerPath "${callerPath}" 不是 run ${runId} 账本中已知的计划路径（run 路径 "${c.runPath}"；开着的子计划 ${openPaths.length} 个）`,
        { runId, runPath: c.runPath, callerPath, openPaths },
      )
    }
    let nodeId = null
    let attempt = null
    let reason = null
    if (identity !== null) {
      const hit = this.runRegistry.subtreeHitInRun(runId, identity.lineage)
      if (hit === null) reason = 'caller-not-in-run'
      else {
        nodeId = hit.nodeId
        attempt = hit.attempt
      }
    }
    // D-08（T-U35）：U-28 拒绝表的窄豁免——`dag_subplan_run` 只对「活跃 adaptive 节点会话」（调用会话自身）放行；
    // 不进入 grants/toolsAllowed、不改变 `run/created.payload`；其它 `dag_/flow_/tree_` 前缀永久拒绝不变。
    const adaptiveNodeExempt = tool === 'dag_subplan_run' && identity !== null && this._activeAdaptiveNodeContextOf(runId, sessionId) !== null
    if (reason === null && !adaptiveNodeExempt && !isToolAllowed(c.toolsAllowed, tool)) reason = 'not-in-allowlist'
    if (reason === null) return verdict(true, null, false, null)
    const entry = this._record(
      c,
      JOURNAL_EVENT.TOOL_REJECTED,
      { tool, callerPath, reason, sessionId, allowlistDigest: allowlistDigest(c.toolsAllowed) },
      nodeId ?? undefined,
      Number.isInteger(attempt) && /** @type {number} */ (attempt) > 0 ? { attempt: /** @type {number} */ (attempt) } : {},
    )
    return verdict(false, reason, entry !== null, null, {
      entryRef: entry === null ? null : this._entryRef(entry),
      nodeId,
      attempt,
    })
  }

  /**
   * 控制面（URE/T-U21a，K-16）：审计独立性·登记与自派拒绝（`docs/18` §6 审计独立性五要素 ①②③；
   * `docs/20` §5.2-1 / §5.4 / AI-15；U-R16a）。
   * - **不进 `index.js` 导出面、不进模型工具面**：授权登记（`registerAuditAuthorization`）只由人工/Lead 经控制面调用
   *   ——调用通道的真实性由宿主保证，内核不自查；`authorizedBy` 只接受这里预先登记的授权 id。
   * - `openAudit(request)` = `dag_audit_open{targetRunIds, preset, reason, authorizedBy}` 的内核侧：
   *   ① 判定（授权 → 目标可达 → 自派 → 异族，`evaluateAuditRegistration`）→ ② 写**独立审计账本**
   *   `audit/session/registered{…}`（端口 `auditLedger.append`）→ ③ 登记表登记（只读 grant 的来源）。
   *   **不派发审计会话**（派发、preset 裁剪、异族收紧与审计会话 id 绑定归插件侧 T-U21b / T-U29）。
   * - 被审 run 不必活跃：活跃 → 进程内账本投影；否则调用方给该 run 的账本条目（`options.ledgers[runId]`，
   *   须过 hash 链与 `entry.run` 校验）；两者都没有 → 拒（判定无从做起，fail-closed）。
   * - 拒绝 = 零写入（独立审计账本无 rejected 事件；也不写被审 run 的 journal）。
   * - 重复登记：`auditId` 由登记内容 + 时刻派生——同一调用方对同一目标、同一毫秒的同内容重复登记 → `E_USAGE`
   *   （账本前置查重，独立审计账本不留第二条 `registered`；登记表只增不覆盖）。未做「幂等返回既有登记」（重试语义归调用方）。
   */
  registerAuditAuthorization(authorizationId, meta = {}) {
    return this.auditRegistry.registerAuthorization(authorizationId, meta, this.clock.now())
  }

  /** 撤销审计授权（之后以其为 `authorizedBy` 的登记一律拒）。 */
  revokeAuditAuthorization(authorizationId) {
    return this.auditRegistry.revokeAuthorization(authorizationId)
  }

  /** 全部有效审计授权（登记顺序）。 */
  auditAuthorizations() {
    return this.auditRegistry.listAuthorizations()
  }

  /** 审计登记读面：按 auditId。 */
  auditOf(auditId) {
    return this.auditRegistry.get(auditId)
  }

  /** 审计登记读面：以某 run 为目标的全部登记。 */
  auditsOfTarget(runId) {
    return this.auditRegistry.ofTarget(runId)
  }

  /**
   * 审计目标取证（纯读）：会话子树命中 + 模型族比对。活跃 run 用进程内账本投影；否则用调用方给入的账本
   * （先校验 hash 链与 `entry.run`——不据未通过校验的账本做判定）。
   * @param {string} runId
   * @param {Record<string, unknown> | null} ledgers
   * @param {string[]} lineage 归一后的调用方血缘（索引 0 = 调用方自身）
   * @param {{ modelFamily: string, provider: string }} request
   * @returns {{ runId: string, reachable: boolean, source: 'active' | 'ledger' | 'none', hit: object | null, family: { conflicts: object[], comparable: number } }}
   */
  _auditTargetFacts(runId, ledgers, lineage, request) {
    const auditor = { modelFamily: request.modelFamily, provider: request.provider }
    const live = this.liveContexts.get(runId)
    if (live !== undefined) {
      const index = projectNodeSessions(live.entryLog, JOURNAL_EVENT.NODE_SPAWNED)
      return { runId, reachable: true, source: 'active', hit: subtreeHitOf(index, lineage), family: familyConflictsOf(index, auditor) }
    }
    if (ledgers === null || !Object.prototype.hasOwnProperty.call(ledgers, runId)) {
      return { runId, reachable: false, source: 'none', hit: null, family: { conflicts: [], comparable: 0 } }
    }
    const entries = ledgers[runId]
    if (!Array.isArray(entries) || entries.length === 0) {
      throw new FlowError(
        ERROR_CODES.E_USAGE,
        `openAudit：目标 run ${runId} 的账本必须是非空条目数组（收到 ${entries === null ? 'null' : Array.isArray(entries) ? '空数组' : typeof entries}）`,
        { runId },
      )
    }
    const check = verifyJournal(entries)
    if (!check.ok) {
      const broken = check.firstBroken
      throw new FlowError(
        ERROR_CODES.E_JOURNAL_CORRUPT,
        `openAudit：目标 run ${runId} 的账本 hash 链校验失败（seq ${broken === null ? '?' : broken.seq}：${broken === null ? '?' : broken.reason}）——不据未通过校验的账本做判定（fail-closed）`,
        { runId, firstBroken: broken },
      )
    }
    if (entries.some((entry) => !entry || entry.run !== runId)) {
      throw new FlowError(
        ERROR_CODES.E_JOURNAL_CORRUPT,
        `openAudit：目标 run ${runId} 的账本混入其它 run 的条目（entry.run 不一致）——不据身份不明的账本做判定（fail-closed）`,
        { runId },
      )
    }
    const index = projectNodeSessions(entries, JOURNAL_EVENT.NODE_SPAWNED)
    return { runId, reachable: true, source: 'ledger', hit: subtreeHitOf(index, lineage), family: familyConflictsOf(index, auditor) }
  }

  /**
   * 审计登记（`dag_audit_open` 的内核侧；控制面）。请求与选项均为闭集（`E_USAGE`）。
   * @param {unknown} request `{ auditor, authorizedBy, provider, modelFamily, model?, targetRunIds, preset?, reason?, callerSessionId, callerLineage? }`
   * @param {unknown} [options] `{ auditLedger?, ledgers? }`
   * @returns {Promise<object>} 登记记录 + `entryRef`（独立审计账本的条目引用）
   */
  async openAudit(request, options = {}) {
    const normalized = normalizeAuditOpenRequest(request)
    const resolved = normalizeAuditOpenOptions(options)
    const ledger = resolved.auditLedger ?? this.defaultAuditLedger
    if (ledger === null || typeof ledger.append !== 'function') {
      throw new FlowError(
        ERROR_CODES.E_USAGE,
        'openAudit 需要独立审计账本写入端口（auditLedger.append）——无账本不登记（fail-closed；docs/20 §5.4 独立审计账本）',
        {},
      )
    }
    const identity = this._resolveCallerIdentity({ callerSessionId: normalized.callerSessionId, callerLineage: normalized.callerLineage })
    if (identity === null) {
      throw new FlowError(
        ERROR_CODES.E_USAGE,
        'openAudit 必须提供调用方会话身份（callerSessionId / callerLineage）——自派判定无从做起（fail-closed；docs/20 §5.2-1 ②）',
        {},
      )
    }
    const callerSession = /** @type {string} */ (identity.callerSessionId ?? identity.lineage[0])
    const targets = normalized.targetRunIds.map((runId) => this._auditTargetFacts(runId, resolved.ledgers, identity.lineage, normalized))
    const verdict = evaluateAuditRegistration({
      request: normalized,
      authorizationKnown: this.auditRegistry.hasAuthorization(normalized.authorizedBy),
      callerSession,
      callerLineage: identity.lineage,
      targets,
    })
    if (!verdict.ok) throw new FlowError(verdict.code, verdict.message, verdict.details)
    const registeredAt = this.clock.now()
    const record = buildAuditRegistration({
      request: normalized,
      callerSession,
      callerLineage: identity.lineage,
      registeredAt,
      modelFamilyCheck: verdict.modelFamilyCheck,
    })
    // 账本前置查重：auditId 内容派生——同内容重复登记不得在独立审计账本留下第二条 registered（登记表只增不覆盖）。
    if (this.auditRegistry.get(record.auditId) !== null) {
      throw new FlowError(ERROR_CODES.E_USAGE, `openAudit：审计登记 ${record.auditId} 已存在（同一调用方 / 目标 / 时刻的重复登记；登记表只增不覆盖）`, {
        auditId: record.auditId,
      })
    }
    const entryRef = await ledger.append(AUDIT_LEDGER_EVENTS.SESSION_REGISTERED, {
      auditor: record.auditor,
      authorizedBy: record.authorizedBy,
      modelFamily: record.modelFamily,
      provider: record.provider,
      model: record.model,
      targetRunIds: record.targetRunIds,
      preset: record.preset,
      registeredAt: record.registeredAt,
      // 追溯字段（`docs/20` §5.4 事件集未列；勘误候选）：登记 id、理由、直接派发者与其血缘、模型族比对结论。
      auditId: record.auditId,
      reason: record.reason,
      callerSession,
      callerLineage: record.callerLineage,
      modelFamilyCheck: record.modelFamilyCheck,
    })
    if (entryRef === null || typeof entryRef !== 'object') {
      throw new FlowError(ERROR_CODES.E_USAGE, 'auditLedger.append 未返回条目引用（期望 { seq, hash }）——登记未生效（登记表不记）', {
        auditId: record.auditId,
      })
    }
    this.auditRegistry.register(record)
    return { ...this.auditRegistry.get(record.auditId), entryRef }
  }

  /**
   * 每 run 作用域事件总线（M1/需求2 并发隔离）：
   * - 捕获 buffer 按 run 隔离 → `result.events` 只含本 run 事件（不再被并发 run 的 drain 偷走/混入）；
   * - emit 同步转发到引擎级共享总线 → `engine.on/onAny` 订阅者对全部 run 的事件流不变；
   *   转发期间临时关闭共享 bus 的 capture，避免共享捕获 buffer 长期驻留 / 串 run。
   * @returns {{ buffer: import('./events.js').FlowEvent[], now: () => number, emit: (type: string, envelope: any) => import('./events.js').FlowEvent, drain: () => import('./events.js').FlowEvent[], types: () => string[] }}
   */
  _runBus() {
    const shared = this.bus
    /** @type {any} */
    const scoped = {
      /** @type {import('./events.js').FlowEvent[]} */
      buffer: [],
      now: shared.now,
      emit: (type, envelope) => {
        /** @type {import('./events.js').FlowEvent} */
        const event = {
          type,
          ts: envelope.ts ?? shared.now(),
          runId: envelope.runId,
          ...(envelope.nodeId === undefined ? {} : { nodeId: envelope.nodeId }),
          payload: envelope.payload ?? {},
        }
        scoped.buffer.push(event)
        const capture = shared.capture
        shared.capture = false
        try {
          shared.emit(type, { runId: envelope.runId, nodeId: envelope.nodeId, payload: envelope.payload, ts: event.ts })
        } finally {
          shared.capture = capture
        }
        return event
      },
      drain: () => {
        const events = scoped.buffer
        scoped.buffer = []
        return events
      },
      types: () => scoped.buffer.map((/** @type {any} */ event) => event.type),
    }
    return scoped
  }

  // ================= 运行时准备 =================

  /**
   * 归一化流程输入：接受原始 DSL 或已编译的 {flow, graph}。
   * @param {any} flowInput
   * @param {'flow' | 'dag'} [engineFace] URE/T-U18：`dag` 面按 dag 面规则校验（接受 session 节点的 `config.verify`）；
   *   缺省/`flow` 保持 M1 行为（`verify` → `CONFIG_UNKNOWN_KEY`）。预编译产物 `{flow, graph}` 两种面都原样接受。
   * @returns {{ flow: any, graph: any, rawDsl: any }}
   */
  _prepare(flowInput, engineFace = 'flow') {
    if (isPlainObject(flowInput) && flowInput.flow && flowInput.graph && Array.isArray(flowInput.flow.nodes)) {
      return {
        flow: flowInput.flow,
        graph: flowInput.graph,
        rawDsl: flowInput.rawDsl ?? flowInput.flow,
      }
    }
    const { flow, graph } =
      engineFace === 'dag'
        ? validateFlowDefinition(flowInput, {
            engineFace: 'dag',
            // URE/T-U15b（D-08 GAP-1 同构收口）：根帧裸 DSL 直收时同样透传引擎目录（runAdaptiveSubplan
            // 处同式解包；预编译 {flow, graph} 上方原样透传分支不经此路径——插件/适配层先编译不受影响）。
            skillCatalog:
              this.skillCatalog !== null && this.skillCatalog.catalog !== undefined
                ? this.skillCatalog.catalog
                : this.skillCatalog,
          })
        : validateFlowDefinition(flowInput)
    return { flow, graph, rawDsl: flowInput }
  }

  /**
   * URE/T-U18：resume 的流程准备——显式 `engineFace:"dag"` 按 dag 面校验；否则先按 flow 面校验，
   * **仅当**失败项全是 `config.verify` 相关时按 dag 面重试（恢复的 dag run 以原始 DSL 续跑）。
   * 引擎面随后以账本记录为准（flow 面续跑含 verify 的流程 → 续跑入口防绕过拒绝）。
   * @param {any} flowInput
   * @param {RunOptions} options
   * @returns {{ flow: any, graph: any, rawDsl: any }}
   */
  _prepareForResume(flowInput, options) {
    if (options.engineFace === 'dag') return this._prepare(flowInput, 'dag')
    try {
      return this._prepare(flowInput, 'flow')
    } catch (err) {
      if (!(err instanceof FlowError) || err.code !== ERROR_CODES.E_DSL_INVALID) throw err
      const violations = err.details?.violations ?? err.details?.errors ?? []
      const onlyVerify =
        Array.isArray(violations) &&
        violations.length > 0 &&
        violations.every(
          (/** @type {any} */ item) =>
            typeof item?.path === 'string' &&
            item.path.endsWith('.config.verify') &&
            (item.code === 'CONFIG_UNKNOWN_KEY' || item.code === 'VERIFY_NODE_TYPE_UNSUPPORTED'),
        )
      if (!onlyVerify) throw err
      return this._prepare(flowInput, 'dag')
    }
  }

  /**
   * 有效预算：流程声明与引擎部署覆盖取更严格者（caps 取 min）。
   * @param {Record<string, number>} flowBudgets
   * @returns {Record<string, number>}
   */
  _effectiveBudgets(flowBudgets) {
    const merged = { ...flowBudgets }
    for (const [key, value] of Object.entries(this.budgetOverrides)) {
      if (typeof value !== 'number' || !Number.isFinite(value) || value <= 0) continue
      if (key === 'defaultNodeTimeoutMs') merged[key] = Math.min(merged[key], value)
      else if (key in merged) merged[key] = Math.min(merged[key], value)
      else merged[key] = value
    }
    return merged
  }

  // ================= M1/T8：permTier 能力矩阵（运行期只读冻结载荷；HB-1..7 不读档位开关） =================

  /** 节点生效档（节点级覆盖 > 流程级；冻结载荷缺失 → safe，fail-closed）。 */
  _nodeTier(c, node) {
    return nodeTierOf(c.permissions, node?.id)
  }

  /** HB-5 `policy_auto` 的 timeoutMs 下限（缺省 60_000；relaxed.humanGate.minTimeoutMs 可下调但恒 ≥10_000）。 */
  _policyAutoFloor(permissions) {
    return policyAutoTimeoutFloor(permissions)
  }

  /**
   * HB-1..7 拒绝留痕（`perm/denied`，cls=9；ADR-012 规则 5「强制点独立于档位」：
   * 本方法**不读档位开关**，任何档位下命中即留痕，违规动作本身 fail-closed）。
   * @param {any} c
   * @param {{ action: string, hb: string, tier?: string, nodeId?: string, details?: object }} info
   */
  _denyPerm(c, info) {
    try {
      this._record(
        c,
        JOURNAL_EVENT.PERM_DENIED,
        {
          action: String(info?.action ?? 'unknown'),
          hb: String(info?.hb ?? 'HB-1'),
          tier: typeof info?.tier === 'string' ? info.tier : c?.effectiveTier ?? 'safe',
          ...(info?.nodeId !== undefined ? { nodeId: info.nodeId } : {}),
          ...(info?.details !== undefined ? { details: jsonSafe(info.details, 'perm/denied.details') } : {}),
        },
        info?.nodeId,
        { attempt: 0 },
      )
    } catch {
      /* journal 已不可写：保留原始拒绝路径（尽力而为，不掩盖原始错误） */
    }
  }

  /**
   * `perm/tier-resolved` 批量落账（ADR-012 规则 6：流程级 1 条 + 每个受控节点 1 条）。
   * 落账值一律来自**冻结后的** permissions（不重读 DSL，防双口径）。
   * @param {any} c
   */
  _emitPermTierResolved(c) {
    const permissions = c.permissions ?? forcedSafePermissions()
    const declaredTier = isPermTier(c.flow?.permissions?.tier) ? c.flow.permissions.tier : permissions.flowTier
    const declarationSource = permissions.source?.kind === 'file' ? 'file' : 'inline'
    const common = {
      effectiveTier: permissions.flowTier,
      declarationSource,
      callerOrigin: permissions.callerOrigin,
      relaxedPolicies: permissions.relaxed ?? null,
      tierVersion: PERM_TIER_VERSION,
    }
    this._record(c, JOURNAL_EVENT.PERM_TIER_RESOLVED, {
      scope: 'flow',
      nodeId: null,
      tier: declaredTier,
      source: c.flow?.permissions?.tier !== undefined ? 'flow' : 'default',
      ...common,
    })
    // 口径（登记于 evidence/m1/T8/README.md）：节点级逐条事件仅在流程**显式声明 permissions** 时落账。
    // 理由：未声明时全流程 = flowTier（effectiveNodes 为空），流程级 1 条 + run/created 冻结载荷已完整；
    // 且 A45.1 冻结测试断言「judge 节点只允许引擎生命周期事件」（既有用例零退化约束，不改测试）。
    if (c.flow?.permissions === undefined) return
    for (const node of c.flow?.nodes ?? []) {
      if (!PERM_CONTROLLED_NODE_TYPES.includes(node.type)) continue
      const declaredNode = c.flow?.permissions?.nodes?.[node.id]
      const nodeDeclaredTier = isPermTier(declaredNode?.tier) ? declaredNode.tier : declaredTier
      this._record(
        c,
        JOURNAL_EVENT.PERM_TIER_RESOLVED,
        {
          scope: 'node',
          nodeId: node.id,
          tier: nodeDeclaredTier,
          source: 'node',
          ...common,
          effectiveTier: this._nodeTier(c, node),
        },
        node.id,
        { attempt: 0 },
      )
    }
  }

  /** 读侧同样口径的节点生效档（resume 预检尚无 `c` 时使用 replay.permissions）。 */
  _nodeTierFromPermissions(permissions, nodeId) {
    return nodeTierOf(permissions, nodeId)
  }

  /**
   * `perm/tier-fallback` 落账（ADR-012 规则 3③）：冻结载荷缺失/损坏 → 强制 safe 的写侧留痕。
   * 幂等：读侧重放已见 fallback 事件（`replay.permFallbackRecorded`）则不再写。
   * @param {any} c
   * @param {any} replay
   */
  _recordPermTierFallbackIfNeeded(c, replay) {
    if (!c?.permTierFallback || replay?.permFallbackRecorded === true) return
    try {
      this._record(c, JOURNAL_EVENT.PERM_TIER_FALLBACK, {
        reason: c.permTierFallback,
        forcedTier: 'safe',
      })
    } catch {
      /* journal 不可写：读侧仍按 forced safe 投影（不掩盖原始错误） */
    }
  }

  /**
   * 创建本次 run 的 journal 写入器。
   * @param {RunOptions} options
   * @param {string} runId
   * @param {'create' | 'resume'} [mode] create=新 run（已存在 journal → E_RUN_EXISTS）；resume=续写
   * @returns {{ journal: any, ownsJournal: boolean }}
   */
  _openJournal(options, runId, mode = 'resume') {
    if (options.journal) return { journal: options.journal, ownsJournal: false }
    const dir = options.journalDir ?? this.journalDir
    if (dir) {
      return {
        // M1/T9（ADR-010）：引擎新建 journal 一律双序 v2（resume 接管时由 resume() 按 replay 版本显式传入）。
        journal: new JournalWriter({ dir, runId, now: () => this.clock.now(), lock: true, mode, recordVersion: 2 }),
        ownsJournal: true,
      }
    }
    return { journal: new MemoryJournal({ runId, now: () => this.clock.now(), recordVersion: 2 }), ownsJournal: true }
  }

  /** 节点视图（供表达式引用 / 模板渲染的只读快照）。 */
  _nodeViews(c) {
    /** @type {Record<string, any>} */
    const views = {}
    for (const [nodeId, state] of c.nodeStates) {
      views[nodeId] = { status: state.status, output: state.output, outputs: state.outputs }
    }
    return views
  }

  /** 表达式作用域。 */
  _scope(c, extra = {}) {
    // URE/T-U07b（设计 §4）：子计划帧增 `parent` 键（父节点 ownOutput 的普通化视图）——
    // `{{parent.<field>[.path]}}` 只在子计划帧可解析；根帧不加（M1 语义不变）。
    if (c.parent !== undefined) {
      return {
        variables: c.variables,
        nodes: this._nodeViews(c),
        flow: { id: c.flow.id, vars: c.flow.variables },
        parent: c.parent,
        ...extra,
      }
    }
    return {
      variables: c.variables,
      nodes: this._nodeViews(c),
      flow: { id: c.flow.id, vars: c.flow.variables },
      ...extra,
    }
  }

  /**
   * 统一记账：先 journal.append（真源），再广播事件。返回写入的 entry（供锚点等后置钩子记录 seq/hash）。
   *
   * M1/T9（ADR-010 规则 1）：order 由事件类型（cls 闭集）+ 节点 rank + attempt 推导，`sub` 为
   * 同 (epoch,rank,nodeId,attempt,cls) 内的写序；v1 journal（`c.orderEnabled===false`）不写 order
   * （旧串行语义回退），v2 一律写 order。
   *
   * @param {any} c
   * @param {string} event
   * @param {Record<string, unknown>} payload
   * @param {string} [nodeId]
   * @param {{ attempt?: number }} [orderOptions]
   */
  _record(c, event, payload, nodeId, orderOptions = {}) {
    // payload 深拷贝快照：journal 是真源，绝不能被后续内存态写入悄悄改写（否则 hash 链断）
    const base = jsonSafe(payload, `journal 事件 ${event} 的 payload`)
    const order = this._orderFor(c, event, base, nodeId, orderOptions)
    // URE/T-U31（仅 dag 面）：通用审计字段（path / planId / attempt / actor / deadline）集中补齐——先定 order
    // 再补字段（order 不受补齐影响）；flow 面 payload 与 M1 逐字节一致（E-P0-3 对拍口径）。
    const safePayload = this._withAuditFields(c, event, base, order)
    let entry
    try {
      entry = c.journal.append(event, safePayload, order)
    } catch (err) {
      // journal 写失败：无法保证可恢复 → 立即停止（fail-closed）
      if (err instanceof FlowError) throw err
      throw new FlowError(ERROR_CODES.E_JOURNAL_WRITE_FAILED, `journal 写入失败：${/** @type {Error} */ (err).message}`)
    }
    if (entry !== undefined && entry !== null) c.entryLog.push(entry)
    c.bus.emit(event, { runId: c.runId, nodeId, payload: safePayload, ts: c.clock.now() })
    // URE/T-U31（仅 dag 面，AI-17）：取消锚点之后，在跑节点因取消落定 → 紧跟一条 `cancel/ack`（逐会话确认）。
    // URE/T-U07b：cancelId 记在**根帧**（run 级；abort 监听闭包只持根帧 c）——子帧经 `_cancelRootOf` 读根帧
    // （`_derivePlanFrame` 的值拷贝在开计划后到达的取消上会 stale）。
    if (c.engineFace === 'dag' && event === JOURNAL_EVENT.NODE_SETTLED && this._cancelRootOf(c).cancelId !== null) {
      this._recordCancelAck(c, safePayload)
    }
    // URE/T-U09（仅 dag 面）：作用域采样点——每次 node/spawned 与每条节点终态事件之后各落一条 scope/check
    // （docs/20 AI-7b：并发按高水位判；高水位 = 全部 scope/check.concurrencyHighWater 的最大值）。
    if (
      c.engineFace === 'dag' &&
      c.scopeSampling !== true &&
      (event === JOURNAL_EVENT.NODE_SPAWNED || event === JOURNAL_EVENT.NODE_SETTLED)
    ) {
      c.scopeSampling = true
      try {
        this._recordScopeCheck(c, entry, event, nodeId)
      } finally {
        c.scopeSampling = false
      }
    }
    return entry ?? null
  }

  /**
   * 推导一条记录的逻辑序（ADR-010 规则 1；cls 闭集 fail-closed）。
   * @param {any} c
   * @param {string} event
   * @param {Record<string, any>} payload
   * @param {string | undefined} nodeId
   * @param {{ attempt?: number }} orderOptions
   * @returns {object | undefined}
   */
  _orderFor(c, event, payload, nodeId, orderOptions) {
    if (!c.orderEnabled) return undefined
    const cls = EVENT_CLS[event]
    if (cls === undefined) {
      flowError(ERROR_CODES.E_JOURNAL_WRITE_FAILED, `事件 "${event}" 没有 order.cls 映射（写侧闭集，ADR-010）`, { event })
    }
    const epoch = c.epoch
    if (event === JOURNAL_EVENT.RUN_ENDED) {
      const sub = this._nextOrderSub(c, epoch, RUN_ENDED_RANK, '', 0, cls)
      return buildOrder({ epoch, rank: RUN_ENDED_RANK, nodeId: '', attempt: 0, cls, sub })
    }
    const hasNode = typeof nodeId === 'string' && nodeId !== '' && c.ranks.has(nodeId)
    const rank = hasNode ? c.ranks.get(nodeId) : 0
    const orderNodeId = hasNode ? nodeId : ''
    const attempt = orderOptions.attempt ?? (typeof payload?.attempt === 'number' ? payload.attempt : 0)
    const sub = this._nextOrderSub(c, epoch, rank, orderNodeId, attempt, cls)
    return buildOrder({ epoch, rank, nodeId: orderNodeId, attempt, cls, sub })
  }

  /** 同 (epoch,rank,nodeId,attempt,cls) 内的确定性写序（sub）。 */
  _nextOrderSub(c, epoch, rank, nodeId, attempt, cls) {
    // URE/T-U07b（设计 §1 ★）：计数键并入计划路径——父层与子层同 id 节点不再共用 sub 计数
    // （根 '/' 的键与 M1 形态一致；flow 面无子帧恒 '/'）。order 对象本身不含 path（journal v2 冻结
    // 形状不改）：跨层同键的 order 元组冲突由既有「同键用物理 seq 兜底」（sortEntriesByOrder）保持
    // 确定性（父节点收口事件在物理写序上恒晚于其子计划全部事件，seq 兜底即正确序）。
    const pathKey = c.engineFace === 'dag' && typeof c.runPath === 'string' && c.runPath !== '' ? c.runPath : '/'
    const key = `${epoch}|${rank}|${nodeId}|${attempt}|${cls}|${pathKey}`
    const sub = c.orderSub.get(key) ?? 0
    c.orderSub.set(key, sub + 1)
    return sub
  }

  /**
   * URE/T-U31（仅 dag 面）：通用审计字段集中补齐（docs/20 §5 账本级字段；U-03「所有层事件 payload 带
   * path / planId / attempt / actor；deadline 绝对时刻」）。只补**缺失**键——事件自带的更具体取值优先：
   * - `path`：事件所属计划路径（P0 恒为根 `/`）；
   * - `planId`：根计划的 planId 待 T-U07（子计划）定义，P0 恒 null；
   * - `attempt`：节点归属事件取 `order.attempt`，计划级事件 = 1（与 `docs/20` §5 读侧兼容缺省一致）；
   * - `actor`：`node/spawned` = 节点会话；`verify/result` 的执行者是会话时 = 该会话；其余 = 引擎。
   *   `gate/decided.actor`（结算主体）与 `interrupt/* .actor`（source 派生）保留事件级定义（docs/20 事件级最低集）；
   * - `deadline`：run 级绝对截止（不顺延，U-ADR-017）；`gate/*` 不代填（门禁自身截止归 T-U13）。
   * @param {any} c
   * @param {string} event
   * @param {Record<string, any>} base
   * @param {any} order
   * @returns {Record<string, any>}
   */
  _withAuditFields(c, event, base, order) {
    if (c.engineFace !== 'dag') return base
    const payload = { ...base }
    if (payload.path === undefined) payload.path = c.runPath
    // URE/T-U07b：planId 按帧取（根帧恒 null，语义与 P0 一致；子计划帧 = "<nodeId>#<n>"）。
    if (payload.planId === undefined) payload.planId = c.planId ?? null
    if (payload.attempt === undefined) {
      payload.attempt = order !== undefined && order !== null && order.attempt > 0 ? order.attempt : 1
    }
    if (payload.actor === undefined || payload.actor === null) payload.actor = this._actorFor(event, base)
    if (payload.deadline === undefined && !event.startsWith(AUDIT_GATE_EVENT_PREFIX)) {
      payload.deadline = c.scope !== null && c.scope !== undefined ? c.scope.deadline ?? null : null
    }
    return payload
  }

  /**
   * URE/T-U31：通用 `actor{kind,id}` 的引擎侧判定（只看事件自带的事实，不推断）。
   * 闭集 `engine|session|center|human|policy|timeout`（docs/20 §事件模型）：`gate/decided` 按裁决来源落
   * center（中心回执结算）/ human（宿主 approvalRef 或插件面板同调用内裁决）/ timeout / policy；事件自带
   * `actor` 字符串（结算 envelope 的 actor、interrupt/* 的发起方）原样保留，不在此处派生；
   * `tool/rejected.actor` = 发起调用的节点会话（事件自带 `sessionId` 时；T-U04 的 artifact 越界拒绝不带会话 → 引擎）。
   */
  _actorFor(event, base) {
    if (event === JOURNAL_EVENT.TOOL_REJECTED && typeof base.sessionId === 'string' && base.sessionId !== '' && base.reason !== 'caller-not-in-run') {
      return { kind: 'session', id: base.sessionId }
    }
    if (event === JOURNAL_EVENT.NODE_SPAWNED && typeof base.sessionId === 'string' && base.sessionId !== '') {
      return { kind: 'session', id: base.sessionId }
    }
    const verifier = event === JOURNAL_EVENT.VERIFY_RESULT ? base.executor : null
    if (verifier !== null && verifier !== undefined && typeof verifier.sessionId === 'string' && verifier.sessionId !== '') {
      return { kind: 'session', id: verifier.sessionId }
    }
    if (event === JOURNAL_EVENT.GATE_DECIDED) {
      const source = base.decisionSource
      if (source === 'human') {
        if (typeof base.centerEventId === 'string' && base.centerEventId !== '') return { kind: 'center', id: base.centerEventId }
        const receipt = base.receipt
        const ref = receipt?.panelReceiptId ?? receipt?.hostApprovalRef ?? base.approvalRef
        return { kind: 'human', id: typeof ref === 'string' && ref !== '' ? ref : null }
      }
      if (source === 'timeout') return { kind: 'timeout', id: null }
      return { kind: 'policy', id: typeof source === 'string' ? source : null }
    }
    return { ...ENGINE_ACTOR }
  }

  /**
   * URE/T-U31（仅 dag 面，AI-14 / U-54）：`node/spawned` 的审计补充字段——生效路由五键（执行器实测 `info`
   * 优先于节点声明 `config.agentOptions`；非法取值记 null，由审计器报警而非引擎静默丢弃）、宿主会话深度
   * `depth`（根 run 的节点会话 = 1）、`relayChain`（本 attempt 依序承接的会话 id；无接力 = 仅首个会话）。
   * @param {any} c
   * @param {string} sessionId
   * @param {any} node
   * @param {{ provider?: unknown, model?: unknown, reasoningEffort?: unknown, maxTokens?: unknown, subagentDepth?: unknown } | undefined} info
   * @param {any} state 节点运行态（承载本 attempt 的会话承接链；进程内，不跨重启）
   * @param {number} attempt 节点尝试号（承接链按 attempt 分开：重试是新尝试，不承接上一尝试的会话）
   * @returns {Record<string, any>}
   */
  _spawnedAuditFields(c, sessionId, node, info, state, attempt) {
    const route = {}
    for (const key of SPAWN_ROUTE_KEYS) {
      const raw = info?.[key] ?? node.config?.agentOptions?.[key] ?? null
      route[key] =
        typeof raw === 'number'
          ? Number.isInteger(raw) && raw > 0
            ? raw
            : null
          : typeof raw === 'string' && raw !== ''
            ? raw
            : null
    }
    const prior = state.spawnChain && state.spawnChain.attempt === attempt ? state.spawnChain.chain : []
    const relayChain = [...prior, sessionId]
    state.spawnChain = { attempt, chain: relayChain }
    return {
      ...route,
      depth: c.scope !== null && c.scope !== undefined ? (c.scope.depth ?? 0) + 1 : null,
      relayChain,
    }
  }

  /**
   * URE/T-U31（仅 dag 面，AI-17）：取消锚点之后，在跑节点因取消落定（`node/settled{failed}` 且错误码属取消类、
   * 且该 attempt 有会话）→ 紧跟一条 `cancel/ack{cancelId, mode, targetPath, targetSessionIds, reason, nodeId, attempt}`。
   * 同一 (nodeId, attempt) 只确认一次。
   * @param {any} c
   * @param {Record<string, any>} settled
   */
  _recordCancelAck(c, settled) {
    if (c.engineFace !== 'dag' || settled === null || settled === undefined) return
    if (settled.status !== 'failed' || !CANCEL_ACK_CODES.has(settled.error?.code)) return
    const sessionId = settled.sessionId
    if (typeof sessionId !== 'string' || sessionId === '') return
    const key = `${settled.nodeId}|${settled.attempt}`
    if (c.cancelAcks === undefined) c.cancelAcks = new Set()
    if (c.cancelAcks.has(key)) return
    c.cancelAcks.add(key)
    // URE/T-U07b：取消锚点（cancelId / cancelReason）取根帧——run 级状态；ack 的 targetPath 仍取本帧 runPath。
    const root = this._cancelRootOf(c)
    this._record(c, JOURNAL_EVENT.CANCEL_ACK, {
      cancelId: root.cancelId,
      mode: 'run',
      targetPath: c.runPath,
      targetSessionIds: [sessionId],
      reason: root.cancelReason,
      nodeId: settled.nodeId,
      attempt: settled.attempt,
    })
  }

  /** URE/T-U07b：取取消锚点所在帧（根帧；`parentFrame` 链上溯，根帧 parentFrame=null 自返）。 */
  _cancelRootOf(c) {
    let root = c
    while (root.parentFrame !== null && root.parentFrame !== undefined) root = root.parentFrame
    return root
  }

  /**
   * URE/T-U31（仅 dag 面）：时钟快照（U-ADR-017 两式）——`scope/check` 与预算快照 `budgetSnapshot` 共用。
   * `wallMs` = now − `run/created.ts`；`pausedMs` = Σ 门禁等待窗口；`activeMs = wallMs − pausedMs`。
   * @param {any} c
   * @returns {{ now: number, runStart: number | null, wallMs: number, pausedMs: number, pausedUnverified: boolean, activeMs: number }}
   */
  _clockSnapshot(c) {
    // URE/T-U31：改为账本派生（`gate/waiting.since` → 首条释放事件时刻；仍等待 = 截至此刻）——与审计读侧重算
    // 共用同一纯函数；跨重启后此前已裁决的门禁窗口按裁决时刻收口（不再依赖内存 gate 的 decidedAt）。
    return scopeClockSnapshot(c.entryLog, { events: AUDIT_EVENTS, now: c.clock.now() })
  }

  /**
   * URE/T-U31（仅 dag 面，AI-8 / U-52）：`node/retry | node/adopted | run/resumed` 的预算快照
   * `{nodes, retries, wallMs, activeMs, pausedMs, pausedUnverified, spent}`——累计消耗（nodes / retries）跨
   * retry×N + adopt + resume 单调不减；`spent` = 根作用域逐键消耗快照。
   * @param {any} c
   * @returns {Record<string, any>} dag 面返回 `{ budgetSnapshot }`，flow 面返回空对象（payload 不变）。
   */
  _budgetSnapshot(c) {
    if (c.engineFace !== 'dag') return {}
    const { wallMs, pausedMs, pausedUnverified, activeMs } = this._clockSnapshot(c)
    return {
      budgetSnapshot: {
        nodes: c.stats.nodeExecutions,
        retries: c.stats.retries,
        wallMs,
        activeMs,
        pausedMs,
        pausedUnverified,
        spent: { ...(c.scope !== null && c.scope !== undefined ? c.scope.spent : {}) },
      },
    }
  }

  /**
   * M1/T9（§18-D6）：有效并发度 = max(1, min(DSL 声明, 部署上限, 宿主余量))。
   * - DSL 声明 > 3（HB-7 硬帽）或 > 宿主余量 → 前置 fail-closed（**不得静默钳**）；
   * - 旧 v1 journal（无 order）/ 恢复中有 interrupted 待 adopt 节点 → 退化串行（等价 v0.1）。
   *
   * @param {any} c
   * @param {any} flow
   * @param {{ forceSerial?: boolean }} [options]
   * @returns {number}
   */
  _computeEffectiveConcurrency(c, flow, options = {}) {
    if (!c.orderEnabled) return 1
    if (options.forceSerial === true) return 1
    const declared = flow?.budgets?.maxConcurrency ?? 5
    if (declared > MAX_CONCURRENCY_HARD_CAP) {
      flowError(
        ERROR_CODES.E_FLOW_BUDGET_INVALID,
        `DSL maxConcurrency=${declared} 超过 HB-7 硬帽 ${MAX_CONCURRENCY_HARD_CAP}（编译期应已拒绝）`,
        { budget: 'maxConcurrency', declared, limit: MAX_CONCURRENCY_HARD_CAP },
      )
    }
    const hostAvailable = this.hostMaxActiveSubagents - this.concurrencySafetyMargin
    if (hostAvailable < 1) {
      flowError(
        ERROR_CODES.E_FLOW_BUDGET_INVALID,
        `宿主无可用并发余量（hostMaxActiveSubagents=${this.hostMaxActiveSubagents}, margin=${this.concurrencySafetyMargin}）`,
        { budget: 'maxConcurrency', hostMaxActiveSubagents: this.hostMaxActiveSubagents, concurrencySafetyMargin: this.concurrencySafetyMargin },
      )
    }
    if (declared > hostAvailable) {
      flowError(
        ERROR_CODES.E_FLOW_BUDGET_INVALID,
        `DSL maxConcurrency=${declared} 超过宿主并发余量 ${hostAvailable}（hostMaxActiveSubagents=${this.hostMaxActiveSubagents} - margin=${this.concurrencySafetyMargin}；不得静默钳）`,
        { budget: 'maxConcurrency', declared, hostAvailable },
      )
    }
    return Math.max(1, Math.min(declared, this.maxConcurrency, hostAvailable))
  }

  // ================= M1/T7：human_gate 生命周期（docs/04 ADR-014 / §18-D5 / §6.8） =================

  /**
   * approval 端口形状防御（fail-closed）：缺失 / 不可用 / request 非函数 → `E_APPROVAL_UNAVAILABLE`。
   * **绝不**降级为"调用方自批"（HB-5）。
   * @param {any} c
   * @param {any} node
   */
  _ensureApprovalAvailable(c, node) {
    const port = c.approvalPort
    /** @type {Record<string, unknown>} */
    const details = { nodeId: node.id, type: node.type }
    if (!port || typeof port.request !== 'function') {
      flowError(
        ERROR_CODES.E_APPROVAL_UNAVAILABLE,
        `节点 ${node.id} 是 human_gate，但 approval 服务不可用（未注入/形状不符）→ fail-closed（不降级为调用方自批）`,
        details,
      )
    }
    if (typeof port.available === 'function') {
      let available
      try {
        available = port.available()
      } catch {
        available = false
      }
      if (available === false) {
        flowError(ERROR_CODES.E_APPROVAL_UNAVAILABLE, `节点 ${node.id} 的 approval 端口自检不可用（E_APPROVAL_UNAVAILABLE）`, details)
      }
    }
  }

  /**
   * 构造 ApprovalRequest（§18-D5：`{gateId, nodeId, prompt, choices, timeoutMs, signal}`）。
   * AbortSignal 透传（取消交互：gate pending 时 abort → 取消/忽略未完成 approval 请求）。
   */
  _buildApprovalRequest(c, node, gate) {
    // M1.1（D19 插件人工决策 UI；docs/11 §15 / evidence/m1/M1.1/00-DESIGN.md §3.1）：
    // 审批请求补充**只读上下文**，供插件 UI 展示（宿主 approval 服务忽略未知字段，M1 行为不变）。
    // 这些字段不改变任何裁决语义：choices/timeoutMs 仍是权威；amend 白名单的权威校验仍在引擎侧。
    return {
      gateId: gate.gateId,
      nodeId: node.id,
      attempt: gate.attempt,
      prompt: gate.prompt,
      choices: [...gate.choices],
      timeoutMs: gate.timeoutMs,
      openedAt: gate.openedAt,
      expiresAt: gate.expiresAt,
      // —— M1.1 新增（additive only；缺省 null/空数组）——
      runId: c.runId,
      flowId: typeof c.flow?.id === 'string' ? c.flow.id : null,
      flowTitle: typeof c.flow?.title === 'string' ? c.flow.title : null,
      amendVarWhitelist: normalizeAmendWhitelist(node?.config?.amendVarWhitelist),
      onTimeout: typeof node?.config?.onTimeout === 'string' ? node.config.onTimeout : null,
      onRejectTo: this._gateRouteOf(node),
      sideEffects: node?.config?.sideEffects === true,
      effectiveTier: this._nodeTier(c, node),
      // M1/T7-fix（2026-11-11 真机 R-m1-05b P0）：宿主 approval.request 必须携带发起方 Agent
      // （dsh approval 服务按 `req.agent.session` 取策略/记 ask 审计；缺 agent → 真机
      // `Cannot read properties of undefined (reading 'session')` → E_APPROVAL_UNAVAILABLE）。
      // Agent 是宿主不透明对象，内核只透传 executorContext（插件注入 parentAgent），不解释其形状。
      ...(c.executorContext?.parentAgent !== undefined ? { agent: c.executorContext.parentAgent } : {}),
      signal: c.signal,
    }
  }

  /**
   * 同一工具调用内 await approval outcome（ADR-014 规则 4：前台同步语义）。
   * run 取消/墙钟超时 → AbortSignal 立刻拒绝（端口收到 signal 也可能自行 reject）。
   * @returns {Promise<any>}
   */
  async _awaitGateOutcome(c, node, gate) {
    const port = c.approvalPort
    let pending
    try {
      pending = port.request(this._buildApprovalRequest(c, node, gate))
    } catch (error) {
      throw this._approvalUnavailable(node, gate, error)
    }
    const promise = Promise.resolve(pending)
    // race 落败后端口 promise 仍可能 reject：挂空 catch 防 unhandledRejection（结果已不再消费）。
    promise.catch(() => {})
    /** @type {null | (() => void)} */
    let onAbort = null
    const abortPromise = new Promise((_resolve, reject) => {
      onAbort = () => reject(this._cancelledError(c, node, gate.attempt))
      if (c.signal.aborted) onAbort()
      else c.signal.addEventListener('abort', onAbort, { once: true })
    })
    try {
      const raw = await Promise.race([promise, abortPromise])
      return this._normalizeApprovalOutcome(raw, node, gate)
    } catch (error) {
      // 取消/墙钟：不当作 approval 不可用（由 gate 生命周期转成 gate/cancelled + run cancelled/预算失败）
      if (error instanceof FlowError && (error.code === ERROR_CODES.E_RUN_CANCELLED || error.code === ERROR_CODES.E_GATE_BUDGET_DURATION)) {
        throw error
      }
      throw error instanceof FlowError ? error : this._approvalUnavailable(node, gate, error)
    } finally {
      if (onAbort !== null) c.signal.removeEventListener('abort', onAbort)
    }
  }

  /** approval 通道异常 → `E_APPROVAL_UNAVAILABLE`（fail-closed；保留上游码在 details.causeCode）。 */
  _approvalUnavailable(node, gate, error) {
    const info = normalizeError(error, { fallbackCode: ERROR_CODES.E_APPROVAL_UNAVAILABLE })
    return new FlowError(
      ERROR_CODES.E_APPROVAL_UNAVAILABLE,
      `human_gate ${node.id}（${gate.gateId}）approval 通道失败：${info.message}（fail-closed，不降级为调用方自批）`,
      { nodeId: node.id, gateId: gate.gateId, causeCode: info.code, cause: info.details ?? {} },
    )
  }

  /**
   * approval outcome 形状防御/归一（ADR-009 形状防御；UNVERIFIED-11 形状未证）。
   * 只接受 approval-port 适配后的规范形状：
   *   `{kind:'decision', decision, source, ref, amendVars?, rationale?}` |
   *   `{kind:'pending', ref}`（宿主异步待答；工具调用返回 SUSPENDED）| `{kind:'timeout'}`（宿主侧超时）。
   * 其余 → `E_APPROVAL_UNAVAILABLE`（不猜、不默认成 human）。
   * @returns {{ kind: 'decision', decision: string, source: 'human'|'policy_auto', ref: string, amendVars?: any, rationale?: string } | { kind: 'pending', ref: string|null } | { kind: 'timeout' }}
   */
  _normalizeApprovalOutcome(raw, node, gate) {
    /** @param {string} reason */
    const invalid = (reason) => {
      flowError(ERROR_CODES.E_APPROVAL_UNAVAILABLE, `human_gate ${node.id}（${gate.gateId}）approval outcome 不可识别：${reason}（fail-closed）`, {
        nodeId: node.id,
        gateId: gate.gateId,
        reason,
        receivedShape: isPlainObject(raw) ? Object.keys(/** @type {Record<string, unknown>} */ (raw)).sort() : typeof raw,
      })
    }
    if (!isPlainObject(raw)) invalid('outcome 不是对象')
    const outcome = /** @type {Record<string, any>} */ (raw)
    if (outcome.kind === 'pending' || outcome.pending === true) {
      const ref = typeof outcome.ref === 'string' && outcome.ref.trim() !== '' ? outcome.ref.trim() : null
      if (outcome.kind === 'pending' && ref === null) invalid('pending outcome 缺少宿主引用 ref')
      return { kind: 'pending', ref }
    }
    if (outcome.kind === 'timeout') return { kind: 'timeout' }
    const decision = outcome.decision
    if (!GATE_DECISIONS.includes(decision)) invalid(`decision 必须是 ${GATE_DECISIONS.join(' | ')}（实际 ${JSON.stringify(decision)}）`)
    const source =
      GATE_DECISION_SOURCES.includes(outcome.source) && outcome.source !== 'timeout'
        ? outcome.source
        : mapOutcomeToDecisionSource(outcome.source)
    if (source === null) invalid('缺少可判定的作答来源（human/policy_auto；宿主不得自称 timeout）')
    if (Array.isArray(gate.choices) && !gate.choices.includes(decision)) {
      flowError(ERROR_CODES.E_GATE_MISMATCH, `approval outcome 决策 "${decision}" 不在 gate choices 内（${gate.choices.join('/')}）`, {
        gateId: gate.gateId,
        nodeId: node.id,
        decision,
        choices: gate.choices,
      })
    }
    const ref = typeof outcome.ref === 'string' && outcome.ref.trim() !== '' ? outcome.ref.trim() : ''
    if (ref === '') invalid('decision outcome 缺少宿主 approvalRef（无法满足 HB-5 审计/幂等）')
    // M1.1（D19 插件人工决策 UI）：通道来源标记闭集——缺省=宿主 approval 通道；
    // 唯一新增值 "plugin-ui"（插件自有人工通道）；其它值 fail-closed（不猜、不静默）。
    if (outcome.approvalChannel !== undefined && outcome.approvalChannel !== null && outcome.approvalChannel !== 'plugin-ui') {
      invalid(`approvalChannel 只允许缺省或 "plugin-ui"（实际 ${JSON.stringify(outcome.approvalChannel)}）`)
    }
    return {
      kind: 'decision',
      decision,
      source: /** @type {'human'|'policy_auto'} */ (source),
      ref,
      ...(outcome.amendVars !== undefined ? { amendVars: outcome.amendVars } : {}),
      ...(typeof outcome.rationale === 'string' ? { rationale: outcome.rationale } : {}),
      ...(outcome.approvalChannel === 'plugin-ui' ? { approvalChannel: 'plugin-ui' } : {}),
    }
  }

  /**
   * approvalRef 校验（HB-5 唯一 mint 入口 = approval 端口；**模型无法凭空构造 ref 通过校验**）。
   * resume 的 approve/amend/reject 均须携带；ref 与决策不匹配/无法校验 → `E_GATE_APPROVAL_REQUIRED`。
   * @returns {{ source: 'human'|'policy_auto' }}
   */
  _verifyApprovalRef(port, { ref, gateId, nodeId, decision }) {
    if (!port || typeof port.verifyRef !== 'function') {
      flowError(ERROR_CODES.E_APPROVAL_UNAVAILABLE, 'approval 端口未实现 verifyRef → 无法校验 approvalRef（fail-closed）', {
        gateId,
        nodeId,
        ref,
      })
    }
    let verdict
    try {
      verdict = port.verifyRef({ ref, gateId, nodeId, decision })
    } catch (error) {
      const info = normalizeError(error, { fallbackCode: ERROR_CODES.E_GATE_APPROVAL_REQUIRED })
      flowError(ERROR_CODES.E_GATE_APPROVAL_REQUIRED, `approvalRef 校验异常：${info.message}`, { gateId, nodeId, ref, causeCode: info.code })
    }
    if (!isPlainObject(verdict) || /** @type {any} */ (verdict).valid !== true) {
      flowError(
        ERROR_CODES.E_GATE_APPROVAL_REQUIRED,
        `approvalRef 无法校验通过（${isPlainObject(verdict) ? String(/** @type {any} */ (verdict).reason ?? 'invalid') : 'invalid'}）：approvalRef 必须来自宿主 approval outcome（HB-5：模型不能自批）`,
        { gateId, nodeId, ref, reason: isPlainObject(verdict) ? /** @type {any} */ (verdict).reason ?? null : null },
      )
    }
    const value = /** @type {Record<string, any>} */ (verdict)
    const source =
      GATE_DECISION_SOURCES.includes(value.source) && value.source !== 'timeout'
        ? value.source
        : mapOutcomeToDecisionSource(value.source)
    if (source === null) {
      flowError(ERROR_CODES.E_GATE_APPROVAL_REQUIRED, 'approvalRef 未记录合法作答来源（human/policy_auto）→ 拒绝（不伪造 decision_source）', {
        gateId,
        nodeId,
        ref,
      })
    }
    if (value.decision !== undefined && value.decision !== decision) {
      flowError(ERROR_CODES.E_GATE_APPROVAL_REQUIRED, `approvalRef 记录的决策（${String(value.decision)}）与请求决策（${decision}）不一致`, {
        gateId,
        nodeId,
        ref,
        recordedDecision: value.decision,
        requestedDecision: decision,
      })
    }
    return { source: /** @type {'human'|'policy_auto'} */ (source) }
  }

  /** gate 摘要（settled 载荷/gate 投影用）。 */
  _gateSummary(gate) {
    return {
      gateId: gate.gateId,
      nodeId: gate.nodeId,
      attempt: gate.attempt,
      decision: gate.decision ?? null,
      decisionSource: gate.decisionSource ?? null,
      ...(gate.approvalRef ? { approvalRef: gate.approvalRef } : {}),
      ...(gate.timeoutPolicy ? { timeoutPolicy: gate.timeoutPolicy } : {}),
    }
  }

  /** gate 节点输出（approve/amend/timeout 成功路径；边条件可消费 `@nodes.g.output.decision`）。 */
  _gateNodeRaw(gate) {
    const raw = {
      gateId: gate.gateId,
      decision: gate.decision,
      decisionSource: gate.decisionSource,
    }
    if (gate.approvalRef) raw.approvalRef = gate.approvalRef
    if (gate.approvalChannel) raw.approvalChannel = gate.approvalChannel
    if (gate.rationale) raw.rationale = gate.rationale
    if (gate.timeoutPolicy) raw.timeoutPolicy = gate.timeoutPolicy
    if (isPlainObject(gate.amendVars)) raw.amendVars = { ...gate.amendVars }
    return raw
  }

  /** onReject.route 目标（节点声明且 shape 合法；编译期已校验目标存在 + 边存在）。 */
  _gateRouteOf(node) {
    const onReject = node?.config?.onReject
    return isPlainObject(onReject) && onReject.policy === 'route' && typeof onReject.to === 'string' && onReject.to !== ''
      ? onReject.to
      : null
  }

  /**
   * 由已落账决策推导结算描述（in-call / resume / 崩溃补账三方共用；不写 journal）。
   * @returns {{ kind: 'approve' } | { kind: 'route', routeTo: string } | { kind: 'fail', errorCode: string }}
   */
  _gateSettlement(gate, node) {
    if (gate.decision === 'reject') {
      const routeTo = this._gateRouteOf(node)
      return routeTo === null ? { kind: 'fail', errorCode: ERROR_CODES.E_GATE_REJECTED } : { kind: 'route', routeTo }
    }
    if (gate.decision === 'timeout') {
      const policy = gate.timeoutPolicy ?? 'fail'
      if (policy === 'approve') return { kind: 'approve' }
      if (policy === 'reject' || policy === 'default-branch') {
        const routeTo = this._gateRouteOf(node)
        return routeTo === null ? { kind: 'fail', errorCode: ERROR_CODES.E_GATE_TIMEOUT } : { kind: 'route', routeTo }
      }
      return { kind: 'fail', errorCode: ERROR_CODES.E_GATE_TIMEOUT }
    }
    return { kind: 'approve' }
  }

  /** 结算失败的错误载荷（E_GATE_REJECTED / E_GATE_TIMEOUT）。 */
  _gateFailureError(gate, settlement) {
    const timeout = settlement.errorCode === ERROR_CODES.E_GATE_TIMEOUT
    return {
      code: settlement.errorCode,
      message: timeout
        ? `human_gate 超时（gate ${gate.gateId}）：onTimeout 未能自动放行（fail-closed）`
        : `human_gate 被拒绝（gate ${gate.gateId}）：reject 且未声明 onReject 回退分支 → run FAILED`,
      details: {
        gateId: gate.gateId,
        nodeId: gate.nodeId,
        decision: gate.decision ?? null,
        decisionSource: gate.decisionSource ?? null,
        ...(timeout ? { timeoutPolicy: gate.timeoutPolicy ?? 'fail' } : {}),
      },
    }
  }

  /**
   * URE/T-U19：门禁声明的最低证据强度（仅 dag 面 human_gate）。编译期已拒非法值；此处运行期防线按缺省处理。
   * @param {any} node
   * @returns {string}
   */
  _evidenceClassRequiredOf(node) {
    const declared = node?.config?.evidenceClassRequired
    return typeof declared === 'string' && EVIDENCE_CLASS_REQUIRED_VALUES.includes(declared)
      ? declared
      : DEFAULT_EVIDENCE_CLASS_REQUIRED
  }

  /**
   * URE/T-U19（仅 dag 面）：`gate/decided` 的两轴补充字段（`docs/16` U-R11c / `docs/20` AI-9）。
   * `evidenceClass` **一律由引擎派生**：结算路径取自 `validateSettlement` 已核对的 `info.settlement`；
   * 同调用内路径按 `(decisionSource, approvalChannel)` 映射——human+plugin-ui → `AUTHENTICATED_BROWSER`（面板回执）、
   * human 宿主通道 → `HOST_APPROVAL`、policy_auto → `PLATFORM_POLICY`、timeout → `TIMEOUT`。不信调用方自报。
   * @returns {{ evidenceClass: string, payload: Record<string, unknown> }}
   */
  _gateDecisionEvidence(c, node, gate, info, attempt) {
    if (isPlainObject(info.settlement)) {
      const s = info.settlement
      const evidenceClass = typeof s.evidenceClass === 'string' ? s.evidenceClass : evidenceClassOf(info.decisionSource, s.channel)
      return {
        evidenceClass,
        payload: {
          path: c.runPath,
          planId: null,
          source: info.decisionSource,
          evidenceClass,
          channel: s.channel ?? null,
          centerEventId: s.centerEventId ?? null,
          requestDigest: s.requestDigest ?? null,
          actor: typeof s.actor === 'string' ? s.actor : null,
          settledBy: 'engine',
          settleCapabilityFingerprint: s.settleCapabilityFingerprint ?? null,
          receipt: s.receipt !== null && isPlainObject(s.receipt) ? { ...s.receipt, settledAt: c.clock.now() } : null,
        },
      }
    }
    const human = info.decisionSource === 'human'
    const viaPanel = human && info.approvalChannel === 'plugin-ui'
    const evidenceClass = human ? (viaPanel ? 'AUTHENTICATED_BROWSER' : 'HOST_APPROVAL') : info.decisionSource === 'timeout' ? 'TIMEOUT' : 'PLATFORM_POLICY'
    // 回执 nonce：由门禁身份 + 裁决时刻 + 回执引用派生（时钟注入下可复现；只作纵深，不是秘密）。
    const nonce = sha256Hex(canonicalJson({ gateId: gate.gateId, attempt, at: c.clock.now(), ref: info.approvalRef ?? null })).slice(7, 39)
    const base = {
      path: c.runPath,
      planId: null,
      source: info.decisionSource,
      evidenceClass,
      channel: viaPanel ? 'panel' : human ? 'host-approval' : null,
      centerEventId: null,
      requestDigest: gate.requestDigest ?? null,
      actor: human ? null : 'engine',
      settledBy: 'in-call',
      settleCapabilityFingerprint: null,
    }
    if (!human) return { evidenceClass, payload: { ...base, receipt: null } }
    return {
      evidenceClass,
      payload: {
        ...base,
        receipt:
          viaPanel
            ? { nonce, oneShot: true, settledAt: c.clock.now(), panelReceiptId: info.approvalRef ?? null }
            : { nonce, oneShot: true, settledAt: c.clock.now(), hostApprovalRef: info.approvalRef ?? null },
      },
    }
  }

  /**
   * URE/T-U19：`gate/stray` 留痕（docs/20 AI-9 / docs/21 §2.4）。`reason` 取 `docs/20` 闭集、`detail` 取 `docs/21` 细目
   * （两份冻结件闭集不一致 → 勘误候选）。`attempt` 恒取门禁自身的尝试号（避免同 path 的 attempt 回退破坏账本路径序）。
   */
  _recordGateStray(c, node, gate, stray, extras = {}) {
    const payload = {
      gateId: gate?.gateId ?? stray.gateId,
      nodeId: node?.id ?? null,
      path: c.runPath,
      planId: null,
      attempt: gate?.attempt ?? stray.attempt ?? 1,
      reason: stray.reason,
      detail: stray.detail,
      triggerEventRef: stray.triggerEventRef ?? null,
      ...extras,
    }
    this._record(c, JOURNAL_EVENT.GATE_STRAY, payload, node?.id ?? null, { attempt: payload.attempt })
    return payload
  }

  /**
   * 记录 `gate/decided` + amend 写入（`var/set{by:'approval-channel'}`）；并更新内存 gate。
   * @param {any} c
   * @param {any} node
   * @param {any} gate
   * @param {{ decision: string, decisionSource: string, approvalRef?: string|null, rationale?: string|null, amendVars?: any, amendWrites?: Array<{name:string,value:unknown}>, timeoutPolicy?: string|null }} info
   * @param {number} attempt
   */
  _applyGateDecisionJournal(c, node, gate, info, attempt) {
    const at = c.clock.now()
    // URE/T-U19（仅 dag 面）：证据两轴字段（docs/16 U-R11c / docs/20 AI-9）——`evidenceClass` 由引擎派生。
    const evidence = c.engineFace === 'dag' ? info.evidence ?? this._gateDecisionEvidence(c, node, gate, info, attempt) : null
    const payload = {
      gateId: gate.gateId,
      nodeId: node.id,
      attempt,
      decision: info.decision,
      decisionSource: info.decisionSource,
      at,
      ...(evidence !== null ? evidence.payload : {}),
      ...(typeof info.approvalRef === 'string' && info.approvalRef !== '' ? { approvalRef: info.approvalRef } : {}),
      // M1.1（D19）：插件人工通道来源标记（宿主通道/超时/旧 journal 缺省省略 → 读侧 null）
      ...(info.approvalChannel === 'plugin-ui' ? { approvalChannel: 'plugin-ui' } : {}),
      ...(typeof info.rationale === 'string' && info.rationale !== '' ? { rationale: info.rationale } : {}),
      ...(info.amendVars !== undefined && info.amendVars !== null ? { amendVars: jsonSafe(info.amendVars, `gate ${gate.gateId} amendVars`) } : {}),
      ...(typeof info.timeoutPolicy === 'string' ? { timeoutPolicy: info.timeoutPolicy } : {}),
    }
    this._record(c, JOURNAL_EVENT.GATE_DECIDED, payload, node.id, { attempt })
    gate.status = GATE_STATUS.DECIDED
    gate.decision = info.decision
    gate.decisionSource = info.decisionSource
    if (evidence !== null) {
      gate.evidenceClass = evidence.evidenceClass
      gate.channel = evidence.payload.channel
    }
    gate.approvalRef = typeof info.approvalRef === 'string' && info.approvalRef !== '' ? info.approvalRef : null
    gate.rationale = typeof info.rationale === 'string' ? info.rationale : null
    gate.amendVars = isPlainObject(info.amendVars) ? { ...info.amendVars } : null
    gate.timeoutPolicy = typeof info.timeoutPolicy === 'string' ? info.timeoutPolicy : null
    gate.approvalChannel = info.approvalChannel === 'plugin-ui' ? 'plugin-ui' : null
    gate.decidedAt = at
    c.suspendedGates.delete(gate.gateId)
    // amend：白名单键写入（ADR-014 规则 3：`var/set{by:'approval-channel'}`）
    for (const write of info.amendWrites ?? []) {
      c.variables[write.name] = write.value
      this._record(c, JOURNAL_EVENT.VAR_SET, { name: write.name, value: write.value, by: 'approval-channel' }, node.id, { attempt })
    }
  }

  /** amend 校验（白名单）+ 写入列表；越界 → E_GATE_AMEND_DENIED（fail-closed）。 */
  _validateGateAmend(node, decision, amendVars) {
    if (decision !== 'amend') {
      if (amendVars !== undefined && amendVars !== null) {
        flowError(ERROR_CODES.E_GATE_AMEND_DENIED, 'amendVars 只在 decision="amend" 时允许（approve/reject 携带 amendVars 一律拒绝）', {
          nodeId: node.id,
          decision,
        })
      }
      return { writes: [] }
    }
    const check = validateAmendVars({ amendVars, whitelist: node.config?.amendVarWhitelist })
    if (check.ok !== true) {
      flowError(check.code ?? ERROR_CODES.E_GATE_AMEND_DENIED, check.message ?? 'amendVars 校验失败', {
        nodeId: node.id,
        denied: check.denied ?? [],
        allowed: check.allowed ?? [],
      })
    }
    return { writes: check.writes }
  }

  /**
   * gate 节点的一次裁决尝试（共享给串行/并发；**只落 gate/* + var/set 事件，不提交节点终态**）。
   *
   * 顺序（ADR-014 规则 4）：`gate/opened` 先记账 → 同调用内 await approval →
   * - outcome=decision → `gate/decided`（+amend var/set）→ 返回 settlement 描述；
   * - outcome=pending → gate 保持 open，返回 `{kind:'suspend'}`（节点 waiting / run SUSPENDED）；
   * - abort/墙钟 → `gate/cancelled` + 抛取消错误；
   * - approval 不可用/形状不可识别 → `E_APPROVAL_UNAVAILABLE`（fail-closed）。
   *
   * @returns {Promise<{ kind: 'suspend', gate: any } | { kind: 'settled', gate: any, settlement: any }>}
   */
  async _runGateAttempt(c, node, state, input, attempt) {
    const config = node.config ?? {}
    const now = c.clock.now()
    // 台账§8.8 发现A修复（2026-11-20）：gate 提示词在打开时做模板渲染，作用域与 session 执行器
    // （executors.js bridge.run）完全同语义：{{vars.*}} / {{nodes.<id>.output}} / {{input.*}} / {{flow.*}}。
    // 渲染发生在 gate 打开时刻：gate/opened 记账、面板确认卡、审批请求三处看到同一份已渲染文本；
    // 挂起后 resume 从 journal 恢复的 gate 保持当时的渲染文本（用户看到什么就记什么）。
    // 未解析占位符 → 空串（template.js 宽容语义，与 session 提示词一致，不 fail-closed）。
    const gatePrompt = renderTemplate(typeof config.prompt === 'string' ? config.prompt : '', {
      variables: c.variables,
      nodes: this._nodeViews(c),
      input,
      flow: { id: c.flow.id, runId: c.runId, nodeAttempt: attempt },
    })
    // URE/T-U19：gateId 分面派生（docs/18 §4）。`dag` 面 = "g-" + sha256(canonicalJSON({runId, path, planId,
    // attempt, questionDigest, choicesDigest}))[0:32]（服务端派生、含路径与问题/选项摘要——防跨 run / 改题重放）；
    // `flow` 面保持 M1 的 makeGateId（G-<runId>-<nodeId>-<attempt>）不变。
    const dagFace = c.engineFace === 'dag'
    const questionDigest = dagFace ? questionDigestOf(gatePrompt) : null
    const choicesDigest = dagFace ? choicesDigestOf(normalizeGateChoices(config.choices)) : null
    const gateId = dagFace
      ? deriveGateId({ runId: c.runId, path: c.runPath, planId: c.planId ?? null, attempt, questionDigest, choicesDigest })
      : makeGateId({ runId: c.runId, nodeId: node.id, attempt })
    const gate = openGate({
      gateId,
      nodeId: node.id,
      prompt: gatePrompt,
      choices: config.choices,
      timeoutMs: config.timeoutMs,
      now,
      attempt,
    })
    const requestDigest = dagFace ? requestDigestOf({ gateId, attempt, questionDigest, choicesDigest }) : null
    const evidenceClassRequired = dagFace ? this._evidenceClassRequiredOf(node) : null
    if (dagFace) {
      gate.requestDigest = requestDigest
      gate.evidenceClassRequired = evidenceClassRequired
    }
    // 1) 先记账后挂起（gate/opened 先于 SUSPENDED；payload 含 openedAt/expiresAt）
    this._record(
      c,
      JOURNAL_EVENT.GATE_OPENED,
      {
        gateId,
        nodeId: node.id,
        attempt,
        prompt: gate.prompt,
        choices: gate.choices,
        timeoutMs: gate.timeoutMs,
        openedAt: gate.openedAt,
        expiresAt: gate.expiresAt,
        approvalRequestId: null,
        // URE/T-U19（仅 dag 面）：结算校验第 ② 步的记录值（requestDigest）与门禁声明的最低证据强度。
        ...(dagFace ? { questionDigest, choicesDigest, requestDigest, evidenceClassRequired } : {}),
        // URE/T-U07b 阶段 2（仅 dag 面）：ask 门标记（子计划失败裁决门；resume 预检 fail-closed 的判据）。
        // flow 面 / 非 ask 门不落键——payload 形状零变化。
        ...(dagFace && isPlainObject(config.subplanAsk)
          ? { subplanAsk: { childPath: config.subplanAsk.childPath, planId: config.subplanAsk.planId } }
          : {}),
      },
      node.id,
      { attempt },
    )
    // URE/T-U05（仅 dag 面）：门禁进入等待 → 登记 `gate/waiting`（等待表的事实源；docs/20 AI-9 全链事件带
    // gateId / path / planId / attempt）。释放不另发事件——同 gateId 的 `gate/decided | gate/cancelled | gate/expired`
    // 即释放。同调用内就裁决的等待窗口同样成立（U-ADR-017：pausedMs 按 waiting → decided 计）。
    // `planId`：根计划的 planId 待 T-U07（子计划）定义，P0 根 run 恒 null。
    // `attempt` 是门禁所在节点的尝试号（与 gate/opened 同值）。
    if (c.engineFace === 'dag') {
      this._record(
        c,
        JOURNAL_EVENT.GATE_WAITING,
        { gateId, nodeId: node.id, path: c.runPath, planId: c.planId ?? null, attempt, since: gate.openedAt },
        node.id,
        { attempt },
      )
    }
    c.gates.set(gateId, gate)

    // 2) 裁决通道：同一工具调用内 await（signal abort → gate/cancelled + 取消）
    let outcome
    try {
      outcome = await this._awaitGateOutcome(c, node, gate)
    } catch (error) {
      if (
        error instanceof FlowError &&
        (error.code === ERROR_CODES.E_RUN_CANCELLED || error.code === ERROR_CODES.E_GATE_BUDGET_DURATION)
      ) {
        // 取消交互（ADR-014 规则 6）：记 gate/cancelled；节点终态/run 终态由外层取消收尾统一落账。
        gate.status = GATE_STATUS.CANCELLED
        gate.cancelledReason = String(c.signal.reason ?? error.message)
        c.gates.set(gateId, gate)
        this._record(
          c,
          JOURNAL_EVENT.GATE_CANCELLED,
          { gateId, nodeId: node.id, attempt, reason: gate.cancelledReason, at: c.clock.now() },
          node.id,
          { attempt },
        )
      }
      throw error
    }

    // 3) 宿主异步待答 → 挂起返回（ref 仅作审计/后续恢复提示，不作 approvalRef）
    if (outcome.kind === 'pending') {
      gate.approvalRequestId = outcome.ref
      return { kind: 'suspend', gate }
    }

    // 4) 宿主侧超时 → 引擎按 onTimeout 执行（decisionSource='timeout'；ADR-014 映射表）
    if (outcome.kind === 'timeout') {
      const settlement = this._decideTimeout(c, node, gate, attempt)
      return { kind: 'settled', gate, settlement }    }

    // 5) 正常决策：HB-5 policy_auto 四条件 + choose/whitelist 校验 → gate/decided
    try {
      const decision = /** @type {'approve'|'reject'|'amend'} */ (outcome.decision)
      // URE/T-U19（仅 dag 面）：证据强度下限（U-ADR-013）——同调用内裁决同样受门禁声明约束；
      // 不足 → `gate/stray{reason:'evidence-below-required'}` + fail-closed（下方 catch 记 gate/cancelled、节点失败）。
      if (c.engineFace === 'dag') {
        const evidence = this._gateDecisionEvidence(c, node, gate, { decisionSource: outcome.source, approvalRef: outcome.ref, approvalChannel: outcome.approvalChannel }, attempt)
        const required = this._evidenceClassRequiredOf(node)
        if (!evidenceSatisfies(evidence.evidenceClass, required)) {
          this._recordGateStray(
            c,
            node,
            gate,
            {
              reason: 'evidence-below-required',
              detail: 'evidence-below-required',
              triggerEventRef: this._findGateEntryRef(c, gateId, JOURNAL_EVENT.GATE_OPENED),
            },
            {
              source: outcome.source,
              channel: evidence.channel,
              evidenceClass: evidence.evidenceClass,
              evidenceClassRequired: required,
            },
          )
          flowError(
            ERROR_CODES.E_GATE_STRAY,
            `门禁 ${gateId} 的裁决证据强度不足（${evidence.evidenceClass} < 要求 ${required}）：不计入结算（fail-closed）`,
            { nodeId: node.id, gateId, reason: 'evidence-below-required', detail: 'evidence-below-required', evidenceClass: evidence.evidenceClass, evidenceClassRequired: required },
          )
        }
      }
      if (outcome.source === 'policy_auto') {
        const check = checkPolicyAutoAllowed({
          // M1/T8（ADR-012 能力矩阵/HB-5）：按**节点**生效档判定（节点级只能收紧，不能借流程级放宽）；
          // timeoutMs 下限来自冻结 relaxed 策略（缺省 60_000，恒 ≥10_000）。
          effectiveTier: this._nodeTier(c, node),
          onTimeout: config.onTimeout,
          timeoutMs: gate.timeoutMs,
          sideEffects: config.sideEffects,
          policyAutoMinTimeoutMs: this._policyAutoFloor(c.permissions),
        })
        if (check.ok !== true) {
          // HB-5 拒绝留痕（perm/denied：不随档位放开；随后按既有契约 fail-closed）
          this._denyPerm(c, {
            action: 'human_gate:policy_auto',
            hb: 'HB-5',
            tier: this._nodeTier(c, node),
            nodeId: node.id,
            details: { gateId, violated: check.violated },
          })
          flowError(
            ERROR_CODES.E_GATE_APPROVAL_REQUIRED,
            `policy_auto 自动裁决不满足 HB-5 四条件（${check.violated.join(', ')}）：只允许人工通道或引擎超时（fail-closed）`,
            { nodeId: node.id, gateId, hb: 'HB-5', violated: check.violated },
          )
        }
      }
      const amend = this._validateGateAmend(node, decision, outcome.amendVars)
      this._applyGateDecisionJournal(
        c,
        node,
        gate,
        {
          decision,
          decisionSource: outcome.source,
          approvalRef: outcome.ref,
          rationale: outcome.rationale ?? null,
          amendVars: outcome.amendVars,
          amendWrites: amend.writes,
          // M1.1（D19）：插件人工通道来源（缺省=宿主通道 → 不写该字段，向后兼容）。
          ...(outcome.approvalChannel === 'plugin-ui' ? { approvalChannel: 'plugin-ui' } : {}),
          // URE/T-U19：证据强度已核对，记账与核对用同一份派生结果（引擎派生，不重算）。
          ...(c.engineFace === 'dag' ? { evidence: this._gateDecisionEvidence(c, node, gate, { decisionSource: outcome.source, approvalRef: outcome.ref, approvalChannel: outcome.approvalChannel }, attempt) } : {}),
        },
        attempt,
      )
    } catch (error) {
      // 决策非法（越界 amend / 缺 approvalRef / policy_auto 越权）→ gate 作废 + 节点失败（fail-closed）
      if (error instanceof FlowError) {
        gate.status = GATE_STATUS.CANCELLED
        gate.cancelledReason = error.code
        this._record(
          c,
          JOURNAL_EVENT.GATE_CANCELLED,
          { gateId, nodeId: node.id, attempt, reason: error.code, at: c.clock.now() },
          node.id,
          { attempt },
        )
      }
      throw error
    }
    return { kind: 'settled', gate, settlement: this._gateSettlement(gate, node) }
  }

  /**
   * 超时裁决（decision='timeout'，decisionSource='timeout'；ADR-012：safe 档只允许 fail 为二道防线）。
   * @returns {{ kind: 'approve' } | { kind: 'route', routeTo: string } | { kind: 'fail', errorCode: string }}
   */
  _decideTimeout(c, node, gate, attempt) {
    const config = node.config ?? {}
    const configured = resolveTimeoutAction({ onTimeout: config.onTimeout, onReject: config.onReject })
    // M1/T8（ADR-012 能力矩阵/D15）：超时自动裁决按**节点**生效档判定（节点级只能收紧）。
    const nodeTier = this._nodeTier(c, node)
    const tierSafe = nodeTier !== 'relaxed'
    // 编译期已拒 safe+非 fail（PERM_RELAXED_BLOCK_IN_SAFE）；此处运行期二道防线（防旧 journal/伪造 DSL/
    // callerOrigin ceiling 把 declared relaxed 降到 safe）——违规动作拒绝并留痕（HB-4 自我提权链），
    // 决策退化为引擎超时 fail（不执行被放宽的高危动作）。
    let action = configured
    if (tierSafe && configured.policy !== 'fail') {
      this._denyPerm(c, {
        action: `human_gate:onTimeout:${configured.policy}`,
        hb: 'HB-4',
        tier: nodeTier,
        nodeId: node.id,
        details: { gateId: gate.gateId, reason: 'relaxed-only timeout action under safe effectiveTier' },
      })
      action = { kind: 'fail', policy: configured.policy, routeTo: null }
    }
    this._applyGateDecisionJournal(
      c,
      node,
      gate,
      { decision: 'timeout', decisionSource: 'timeout', approvalRef: null, rationale: null, timeoutPolicy: action.policy },
      attempt,
    )
    if (action.kind === 'approve') return { kind: 'approve' }
    if (action.kind === 'route' && action.routeTo !== null) return { kind: 'route', routeTo: action.routeTo }
    return { kind: 'fail', errorCode: ERROR_CODES.E_GATE_TIMEOUT }
  }

  /** 把 gate 出边全部标 NOT_TAKEN（拒/超时失败后下游级联 SKIPPED）。 */
  _markGateFailureEdges(c, node) {
    const attempt = c.nodeStates.get(node.id)?.attempts ?? 0
    for (const edge of c.graph.outEdges.get(node.id) ?? []) {
      if (c.edgeStates.get(edgeKey(edge)) !== EDGE_STATUS.PENDING) continue
      // PR-04（D-14）：gate 在域内时——回边记相位决定（selected:false，域静默后出口）；
      // 活跃域边界边保持 PENDING（出口轮由 _exitRegion 统一求值）。
      const backRegion = edge.back === true ? this._regionOfBackEdge(c, edge) : null
      if (backRegion !== null) {
        backRegion.pendingDecision = { selected: false, reason: 'condition' }
        continue
      }
      if (this._heldBoundaryEdge(c, node.id, edge)) continue
      c.edgeStates.set(edgeKey(edge), EDGE_STATUS.NOT_TAKEN)
      this._record(
        c,
        JOURNAL_EVENT.EDGE_SELECTED,
        { from: edge.from, to: edge.to, selected: false, reason: 'gate_rejected' },
        node.id,
        { attempt },
      )
    }
    this._cascadeSkips(c)
  }

  /** 级联跳过（不变量：跳过传播到不动点；与调度循环同一纯函数 computeResolution）。 */
  _cascadeSkips(c) {
    const limit = c.graph.nodes.length + 1
    for (let guard = 0; guard < limit; guard += 1) {
      const resolution = computeResolution(c.graph, c.nodeStates, c.edgeStates, this._heldCycleEdgeKeys(c))
      if (resolution.skips.length === 0) return
      for (const nodeId of resolution.skips) this._skipNode(c, nodeId)
    }
  }

  /** gate 退回分支：只选中 gate→to 这条边（其余 NOT_TAKEN），下游主路径级联 SKIPPED（A46）。 */
  _resolveGateRouteEdges(c, node, routeTo) {
    const outgoing = c.graph.outEdges.get(node.id) ?? []
    if (!outgoing.some((edge) => edge.to === routeTo)) {
      flowError(ERROR_CODES.E_GATE_REJECTED, `gate ${node.id} 的回退分支 ${routeTo} 缺少 gate→${routeTo} 真实边（编译期应已拒绝）`, {
        nodeId: node.id,
        routeTo,
      })
    }
    const attempt = c.nodeStates.get(node.id)?.attempts ?? 0
    for (const edge of outgoing) {
      const selected = edge.to === routeTo
      // PR-04（D-14）：gate 在域内时——回边只记相位决定（selected 按路由目标，域静默后重臂/出口）；
      // 活跃域边界边保持 PENDING（出口轮由 _exitRegion 统一求值）。两者不落 EDGE_SELECTED。
      const backRegion = edge.back === true ? this._regionOfBackEdge(c, edge) : null
      if (backRegion !== null) {
        backRegion.pendingDecision = {
          selected,
          ...(selected ? { reason: 'loop' } : { reason: 'condition' }),
        }
        continue
      }
      if (this._heldBoundaryEdge(c, node.id, edge)) continue
      c.edgeStates.set(edgeKey(edge), selected ? EDGE_STATUS.TAKEN : EDGE_STATUS.NOT_TAKEN)
      this._record(
        c,
        JOURNAL_EVENT.EDGE_SELECTED,
        { from: edge.from, to: edge.to, selected, reason: selected ? 'gate_route' : 'gate_route_other' },
        node.id,
        { attempt },
      )
    }
  }

  /** 挂起结果（`_execute` 返回值）：非终态、不写 run/ended。 */
  _suspendedOutcome(c) {
    return { status: RUN_STATUS.SUSPENDED, result: null, error: null }
  }

  /**
   * R3（Lead 裁定 2026-12-13）：子帧墙钟剔除「开计划前的 durationMsSoFar 基线」——根帧经历 resume 后
   * stats.durationMsSoFar 携带恢复前时长（共享 stats），子帧墙钟若照加，份额会被预扣、spent 也不实。
   * 根帧（planBaseline undefined → 基线 0）公式逐字不变。
   */
  _childWallElapsedMs(c) {
    const baseline = c.planBaseline?.durationMsSoFar ?? 0
    return Math.max(0, c.stats.durationMsSoFar - baseline + (c.clock.now() - c.runStart))
  }

  _checkWallClock(c) {
    const elapsed = this._childWallElapsedMs(c)
    if (elapsed > c.budgets.maxWallClockMs) {
      flowError(
        ERROR_CODES.E_GATE_BUDGET_DURATION,
        `run 总耗时 ${Math.round(elapsed)}ms 超过预算 maxWallClockMs=${c.budgets.maxWallClockMs}`,
        { budget: 'maxWallClockMs', limit: c.budgets.maxWallClockMs, elapsedMs: Math.round(elapsed) },
      )
    }
  }

  _checkNodeExecutionBudget(c) {
    c.stats.nodeExecutions += 1
    if (c.stats.nodeExecutions > c.budgets.maxNodeExecutions) {
      flowError(
        ERROR_CODES.E_GATE_BUDGET_NODES,
        `节点执行次数 ${c.stats.nodeExecutions} 超过预算 maxNodeExecutions=${c.budgets.maxNodeExecutions}`,
        { budget: 'maxNodeExecutions', limit: c.budgets.maxNodeExecutions, actual: c.stats.nodeExecutions },
      )
    }
  }

  // ================= URE/T-U07b：声明式子计划（仅 dag 面；flow_* 面零变化） =================

  /**
   * 子计划配置读取（null = 非子计划节点 / 非声明式 / 非 dag 面 → 节点行为逐字不变）。
   * 编译期（T-U07a）已校验形状闭集；此处是运行期防线（防旧 journal / 伪造 DSL 直进引擎）。
   * @param {any} c
   * @param {any} node
   * @returns {{ subplan: Record<string, any>, combine: string, onChildFailed: string } | null}
   */
  _subplanInfoOf(c, node) {
    if (c.engineFace !== 'dag' || node.type !== 'session') return null
    const subplan = node.config?.subplan
    if (subplan === undefined || subplan === null) return null
    // D-08：adaptive 子计划由节点会话运行期经 dag_subplan_run 声明执行（不走 declared 路径）。
    if (isPlainObject(subplan) && subplan.mode === 'adaptive') return null
    if (!isPlainObject(subplan)) {
      flowError(ERROR_CODES.E_DSL_INVALID, `节点 ${node.id} 的 config.subplan 必须是对象 { mode, share, nodes, edges }`, {
        nodeId: node.id,
        received: typeof subplan,
      })
    }
    if (subplan.mode !== 'declared') {
      flowError(ERROR_CODES.E_DSL_INVALID, `子计划 mode 必须是 "declared"（收到 ${JSON.stringify(subplan.mode)}；编译期应已拒绝，不静默降级）`, {
        nodeId: node.id,
        mode: subplan.mode ?? null,
      })
    }
    if (!Array.isArray(subplan.nodes) || !Array.isArray(subplan.edges)) {
      flowError(ERROR_CODES.E_DSL_INVALID, `子计划 ${node.id} 的 nodes / edges 必须是数组（编译期应已拒绝）`, {
        nodeId: node.id,
        nodesType: Array.isArray(subplan.nodes) ? 'array' : typeof subplan.nodes,
        edgesType: Array.isArray(subplan.edges) ? 'array' : typeof subplan.edges,
      })
    }
    return {
      subplan,
      combine: typeof node.config?.outputPolicy?.combine === 'string' ? node.config.outputPolicy.combine : 'own',
      onChildFailed: typeof node.config?.onChildFailed === 'string' ? node.config.onChildFailed : 'fail',
    }
  }

  /**
   * URE/T-U07b（设计 §1）：从父帧派生计划帧 `cc`——run 级对象全部共享引用（不得复制），计划级键逐项覆盖。
   * 帧内调度状态（running / settleQueue / nodeControllers / endResults / runStart / wallClockExceeded）全新，
   * 使 `_execute(cc)` 成为一次独立且完整的子层调度（复用同一套调度函数，D2）。
   * @param {any} c 父帧
   * @param {any} node 子计划父节点
   * @param {number} attempt 父节点尝试号（= planId 的 n）
   * @param {{ child: object }} allotResult `allot()` 的返回（`.child` = 子作用域）
   * @param {any} ownOutput 自身阶段产物（`{{parent.*}}` 的视图源——此时 `state.output` 尚未落定，须显式传入）
   * @returns {any} 计划帧 cc
   */
  _derivePlanFrame(c, node, attempt, allotResult, ownOutput) {
    const subplan = node.config.subplan
    // 子计划编译产物 = T-U07a 递归 validateFlowDefinition 的产物（不二次编译）；对照根帧 flow 构造逐键镜像。
    const childFlow = {
      id: `${node.id}-subplan`,
      title: `子计划 ${node.id}`,
      variables: {},
      nodes: subplan.nodes,
      edges: subplan.edges,
    }
    // PR-04（D-14）：子计划内允许环（D8 同码路径）——子帧图按 dag 面分类（回边成域）。
    const graph = analyzeFlow(childFlow, { dagFace: true })
    /** @type {any} */
    const cc = {
      ...c,
      // —— 计划级覆盖（设计 §1「每帧覆盖」）——
      flow: childFlow,
      graph,
      ranks: topoRank(graph),
      nodeStates: initialNodeStates(graph),
      edgeStates: initialEdgeStates(graph),
      // PR-04（D-14）：子帧自己的 cycle 域运行时（覆盖 ...c 泄漏的父帧 regions）。
      cycleRegions: initCycleRegions(graph),
      // 变量 = 开计划时父帧变量的深拷贝：子层 setVariables 只写子帧（衰减，不回写父）。
      variables: cloneJson(c.variables),
      // T-U07b 3e（Lead 13:39 回归裁定）：帧 runPath = 计划路径 childPath(c.runPath, node.id)——与
      // plan/opened / plan/closed 落账的 childPathOfPlan 同源（_runChildPlan 3292 一带同式）。此前用
      // allotResult.child.path（scope.js allot 以 scope 树根 '/' 派生）= 隐含「根帧 path 恒 '/'」：
      // 普通 run（runPath '/'）两者相同不发作；U-30 根 run 带非根 path 时，plan/opened 落在
      // '/父/子/lead' 而子帧 node 事件落 '/lead'——路径分歧（validateLedgerPathOrder 误报、
      // selectPathsInSubtree 匹配不到子计划）。scope 对象内部 path 不动（Σ 记账仍按 scope 树，
      // 与账本无交集）；仅事件归属（runPath）以计划路径为准。
      runPath: childPath(c.runPath, node.id),
      planId: `${node.id}#${attempt}`,
      // E2E-FIX-6 · B：本帧对应的父节点 id（活账份额统计「已打开过的不同父节点」用；纯内存态不进账本）。
      parentNodeNodeId: node.id,
      scope: allotResult.child,
      // 设计 D9：b 段子计划恒串行——父节点等待期间仍占父帧一个并发位，父层其它节点（≤2）+ 子层 1 ≤ 3（HB-7 可证）。
      effectiveConcurrency: 1,
      // 帧内调度状态（新引用；`_execute(cc)` 自成一次调度）。
      running: new Map(),
      settleQueue: [],
      settleSignal: null,
      nodeControllers: new Map(),
      maxObservedConcurrency: 0,
      runStats: null,
      // T-U07b 阶段 3a（Lead 任务 3）：子帧墙钟预算 = 划拨份额（scope.limit.maxWallClockMs，可整除键）——
      // 其余预算键保持共享根总量口径（U-R04a：nodeExecutions / retries 等按根 run 总量计）。
      // 不覆盖时子帧 _checkWallClock 会用根预算 → 子计划撞份额墙钟不会被收口成 'wall-clock'（实现缺口，本行补上）。
      budgets: { ...c.budgets, maxWallClockMs: allotResult.child.limit.maxWallClockMs },
      // R3（Lead 裁定 2026-12-13）：墙钟基线（剔除开计划前 durationMsSoFar——见 _childWallElapsedMs）。
      // E2E-FIX-3（2026-12-15）：nodes / retries 基线删除——「计划期间子帧是唯一写入方」在并行兄弟子计划 /
      // 父帧其它节点并行执行时不成立（真机 e2e-9-maxdepth：父剩余被算成负数、后开兄弟被错误降级）。
      // 子计划用量改按子树计数（_subplanUsageOf：本帧 nodeStates.attempts 现算 + 各直接下级子计划帧用量）；
      // planBaseline 只剩墙钟用途，墙钟语义不动。
      planBaseline: { durationMsSoFar: c.stats.durationMsSoFar },
      runStart: c.clock.now(),
      endResults: [],
      wallClockExceeded: false,
      // 帧级并发计量器（子层 scope/check 的在跑计数以子帧 nodeStates 为据；容量 = 1 与恒串行一致）。
      scopeMeter: createConcurrencyMeter(1),
      // {{parent.*}} 的父输出视图（设计 §4：ownOutput 普通化；根帧 undefined → _scope 不落键，根作用域逐字不变）。
      parent: parentViewOf(ownOutput),
      parentFrame: c,
      // 本帧直接子计划的树条目（按开设计划序 → _planTree children）。
      planRecords: [],
      // E2E-FIX-3（2026-12-15）：本帧直接下级子计划帧引用——derive 时登记进父帧，收口后不摘除
      //（子树用量 = own + Σ 直接下级，含「开着的与已收口的」；父节点重开的每次 attempt 各是一帧、各计一次）。
      // 纯内存态不进账本；resume 重建帧恒根帧形状（resume 入口 E_GATE_RESUME_UNSUPPORTED 拒子帧挂起），无断链路径。
      childPlanFrames: [],
    }
    // E2E-FIX-3：登记进父帧的直接下级列表。E2E-FIX-6 · B 起根帧（run()/resume() 构造）也带
    // childPlanFrames（根层并行父节点的活账份额统计需要）；防御性 Array.isArray 守卫保留
    //（手构帧/异常形状不炸——只是不登记，_defaultShareLiveInputs 按保守退化处理）。
    if (Array.isArray(c.childPlanFrames)) c.childPlanFrames.push(cc)
    return cc
  }

  /**
   * E2E-FIX-6 · B（2026-12-15，复核 P1-2）：缺省份额（shareDefaulted）子计划的「活账均分」入参。
   *
   * 旧公式的双重计入：父已耗墙钟已从 P（limit − spent）里扣过一次，`headroom − A` 又把运行中兄弟的
   * **全额**划拨再扣一次（其中包含覆盖同一时段的墙钟），多兄弟时后开者被挤到 ≤0（饿死拒开）。
   * 活账口径：运行中兄弟只冻结「尚未用完」的划拨（allot 需要的 A_eff），再按尚未打开的兄弟数均分。
   *
   * - 兄弟总数 = 本帧 flow 里带 config.subplan 的节点数（与 schema 缺省份额公式的分母同口径）；
   * - 已打开过 = c.childPlanFrames 里出现过的不同父节点 id（帧收口后仍留在数组——父节点重开的
   *   每次 attempt 各是一帧、但同节点只计一次）；
   * - remainingToOpen = max(1, 兄弟总数 − 已打开过的不同父节点数)——含自身；
   * - runningAllottedWallMs = Σ（已开未收口的子帧）max(0, 该帧划拨墙钟 − 该帧已耗墙钟)；
   *   帧收口判定 = _closeChildPlan 打的纯内存标记 planClosed（不进账本）。
   * - 根帧（E2E-FIX-6 · B 起在 run()/resume() 里也带 childPlanFrames——根层并行父节点是「已开未收口
   *   兄弟」唯一能共存的层）与 resume 重建帧（同根帧形状）照常统计；手构帧/异常形状遇
   *   childPlanFrames 不可用：remainingToOpen 退化为兄弟总数、runningAllottedWallMs = 0——只会更
   *   保守（分母更大、A_eff 记 0 不放大头寸），不会放水。
   * @param {any} c 父帧
   * @returns {{ remainingToOpen: number, runningAllottedWallMs: number }}
   */
  _defaultShareLiveInputs(c) {
    const nodes = Array.isArray(c.flow?.nodes) ? c.flow.nodes : []
    const siblingTotal = nodes.filter((flowNode) => flowNode?.config?.subplan !== undefined && flowNode?.config?.subplan !== null).length
    const childFrames = Array.isArray(c.childPlanFrames) ? c.childPlanFrames : null
    if (childFrames === null) {
      return { defaultedShare: true, remainingToOpen: Math.max(1, siblingTotal), runningAllottedWallMs: 0 }
    }
    /** @type {Set<string>} */
    const openedNodeIds = new Set()
    let runningAllottedWallMs = 0
    for (const frame of childFrames) {
      const parentNodeId = typeof frame?.parentNodeNodeId === 'string' ? frame.parentNodeNodeId : null
      if (parentNodeId !== null && parentNodeId !== '') openedNodeIds.add(parentNodeId)
      if (frame?.planClosed === true) continue
      const allottedWallMs = frame?.scope?.limit?.maxWallClockMs
      if (typeof allottedWallMs === 'number' && Number.isFinite(allottedWallMs) && allottedWallMs > 0) {
        runningAllottedWallMs += Math.max(0, allottedWallMs - this._childWallElapsedMs(frame))
      }
    }
    return { defaultedShare: true, remainingToOpen: Math.max(1, siblingTotal - openedNodeIds.size), runningAllottedWallMs }
  }

  /**
   * URE/T-U07b（设计 §2）：声明式子计划的执行主干（父节点 attempt 循环内、jsonSafe 之后调用）。
   * 职责：开计划前校验 → `plan/opened` → 派生帧并 `await _execute(cc)` → `plan/closed`（子计划路径唯一收口，
   * 父收口（成功 / 三种失败形状 / ask 门 / 挂起）。
   *
   * 返回（调用方据此落定父节点）：
   * - `{ kind:'succeeded', output }`（含 degrade：output = combine 形状，statusDetail 由 outcome 携带）
   * - `{ kind:'suspended', statusDetail, childFailure, gate? }`（waiting-child / waiting-gate：父节点落
   *   `node/settled{status:'waiting', …}`，`_execute(F)` 返回 SUSPENDED，run() 不写 run/ended）
   * - 抛 FlowError（fail 形状：调用方走既有失败收口路径，错误体带 childFailure 详情）
   *
   * @param {any} c 父帧
   * @param {any} node 子计划父节点
   * @param {any} state 父节点状态
   * @param {number} attempt 父节点尝试号
   * @param {{ ownOutput: any, input: any }} phase 自身阶段产物
   * @returns {Promise<{ kind: 'succeeded', output: any, statusDetail: string | null, childFailure: any } | { kind: 'suspended', statusDetail: string, childFailure: any, gate: any }>}
   */
  async _runChildPlan(c, node, state, attempt, { ownOutput, input }) {
    const planInfo = this._subplanInfoOf(c, node)
    const planId = `${node.id}#${attempt}`
    const childPathOfPlan = childPath(c.runPath, node.id)
    const subplan = planInfo.subplan
    // E2E-FIX-4（2026-12-15）：declaredNodes 取「声明子树」节点总数（本计划节点 + 嵌套子计划递归）。
    // 口径依据：帧内 spent 按子树计数（E2E-FIX-3 `_subplanUsageOf`），定额口径与之同构，内层 allot 的
    // 父剩余检查（P ≤ 0 拒绝保留）才不会被嵌套孙计划的用量打成负数；「总量已受根 32 帽约束」（K-27 (a)）。
    // 注：任务书原文写本层节点数（自身节点数）——字面实现下嵌套形状（每帧 ≥2 个带子计划的分支）
    // 内层 P 必为负（tmp/ure-fix4/shape-sweep-literal.json：62 形状 6 未跑通）；此差异已回报 Lead 裁决。
    const declaredSubtreeNodes = (function countNodes(nodes) {
      return nodes.reduce(
        (total, childNode) => total + 1 + (childNode.config?.subplan?.nodes ? countNodes(childNode.config.subplan.nodes) : 0),
        0,
      )
    })(subplan.nodes)
    const childFlowForDigest = { id: `${node.id}-subplan`, variables: {}, budgets: {}, nodes: subplan.nodes, edges: subplan.edges }
    // 开计划校验 ④：planDigest = 子计划规范化定义的 sha256（复用 hashFlow 同一实现；与编译产物对拍）。
    const planDigest = hashFlow(childFlowForDigest)

    // —— 开计划前校验（设计 §2-3 / D8）：allot 成功 + 显式 maxNodes ≥ 子计划节点数 + digest 一致 ——
    let allotResult = null
    let preflightFailure = null
    try {
      const nodeTimeoutMs =
        typeof node.config?.timeoutMs === 'number' ? node.config.timeoutMs : (c.budgets.defaultNodeTimeoutMs ?? undefined)
      // E2E-FIX-4（2026-12-15，用户裁决 docs/22 §5 K-27 (a)）：子计划 maxNodes 按声明规模定额
      // （declaredNodes = 声明子树节点总数）——编译期已保证根流程 + 嵌套子计划节点总数 ≤ maxNodes，
      // 故按声明定额总量必够；share 与预留下限只继续作用于墙钟（maxWallClockMs）。
      // E2E-FIX-6 · B（2026-12-15，复核 P1-2）：缺省份额（shareDefaulted）子计划的墙钟份额改在开计划时
      // 按「剩余头寸 ÷ 尚未打开的兄弟数」均分（活账入参见 _defaultShareLiveInputs）；显式 share 不传、
      // 行为不变。
      allotResult = allot(c.scope, {
        planId: node.id,
        now: c.clock.now(),
        share: typeof subplan.share === 'number' ? subplan.share : undefined,
        declaredNodes: declaredSubtreeNodes,
        ...(subplan.shareDefaulted === true ? this._defaultShareLiveInputs(c) : {}),
        timeoutMs: nodeTimeoutMs,
        requiredSessionDepth: 1 + requiredSessionDepth(rootPlanSpec(childFlowForDigest)),
      })
      // C 清理（2026-12-15 复核 P2）：原「limit.maxNodes < childNodeCount」检查在定额口径下恒不成立
      //（定额 = 声明子树节点数 declaredSubtreeNodes，递归计数必然 ≥ 本层节点数 childNodeCount）——删除；
      // 超量保护由编译期「根流程 + 嵌套子计划节点总数 ≤ 根 maxNodes」承担（E2E-FIX-4）。
    } catch (err) {
      if (err instanceof SimulatedCrash) throw err
      allotResult = null
      preflightFailure = err instanceof FlowError ? err : normalizeError(err)
    }

    if (allotResult === null) {
      // 拒绝路径（设计 D8）：不落 plan/opened；按 onChildFailed 形状收口（preflightFailure 即「子失败」事实）。
      const resolved = resolveChildFailure({
        policy: planInfo.onChildFailed,
        child: { runId: c.runId, path: childPathOfPlan, status: RUN_STATUS.FAILED, error: { code: preflightFailure.code, message: preflightFailure.message } },
        ownOutput,
        combine: planInfo.combine,
      })
      return this._applySubplanResolved(c, node, state, attempt, resolved, { planId, childPath: childPathOfPlan, ownOutput, input, combine: planInfo.combine })
    }

    // —— 划拨（设计 §5）：父帧 scope 必须替换为 allot 返回的 parentNext（兄弟 Σ 记账靠 allotted）——
    c.scope = allotResult.parent

    // —— plan/opened（父帧显式记账，带子 path / planId；D5 载荷）——
    // ownOutput 超阈值 → T-U04 同口径落 artifact（fail-closed：无 store 即抛，不内联大对象）；引用进载荷。
    const ownOutputRef = await this._offloadSubplanOwnOutput(c, node, attempt, ownOutput)
    // T-U07b 阶段 1（Lead 裁定 A2，2026-12-13）：子计划节点清单（面板渲染子层节点 type/title 的唯一来源；
    // 按声明顺序；**不含 prompt、不含任何模板原文**）。title 取编译产物值，缺省 null。
    const planNodes = subplan.nodes.map((childNode) => ({
      id: childNode.id,
      type: childNode.type,
      title: typeof childNode.title === 'string' ? childNode.title : null,
    }))
    this._record(
      c,
      JOURNAL_EVENT.PLAN_OPENED,
      {
        path: childPathOfPlan,
        parentPath: c.runPath,
        planId,
        parentNodeId: node.id,
        attempt,
        origin: 'declared',
        depth: allotResult.child.depth,
        planDigest,
        planNodes,
        share: allotResult.snapshot.share,
        ...(ownOutputRef !== null ? { ownOutputRef } : { ownOutput }),
        toolsAllowed: c.toolsAllowed ?? null,
        scopeSnapshot: allotResult.snapshot,
      },
      node.id,
      { attempt },
    )

    // —— 子阶段（设计 §2-5）：派生计划帧并递归调度 ——
    const cc = this._derivePlanFrame(c, node, attempt, allotResult, ownOutput)
    /** @type {{ status: string, result: any, error: any }} */
    let childOutcome = null
    try {
      childOutcome = await this._execute(cc)
    } catch (err) {
      if (err instanceof SimulatedCrash) throw err
      let info = err instanceof FlowError ? { code: err.code, message: err.message, details: err.details ?? {} } : normalizeError(err)
      // 子层调度抛错（节点失败 stop / 取消 / 墙钟 / 预算）：先按取消 vs 失败归一子计划终态，再走收口。
      const childStatus = c.signal.aborted ? RUN_STATUS.CANCELLED : RUN_STATUS.FAILED
      // R2（Lead 裁定 2026-12-13）：nodeExecutions / retries 是根总量口径（U-R04a）——子帧抛 E_GATE_BUDGET_NODES /
      // E_GATE_BUDGET_RETRIES 意味着**根 run 预算耗尽**（HB-7 硬停；M1 根路径同语义，engine.js run 级收口同列三码）。
      // 不受 onChildFailed 管辖（degrade / ask 都不得吞掉 run 级预算错误）：先收口 plan（closedReason 'scope-exhausted'），
      // 然后原样 rethrow，让 run 级失败路径处理（E_JOURNAL_* 类本来就写不了账、自然上抛，不在此列）。
      if (
        childStatus !== RUN_STATUS.CANCELLED &&
        (info.code === ERROR_CODES.E_GATE_BUDGET_NODES || info.code === ERROR_CODES.E_GATE_BUDGET_RETRIES)
      ) {
        this._closeChildPlan(cc, node, attempt, {
          status: RUN_STATUS.FAILED,
          closedReason: 'scope-exhausted',
          error: { code: info.code, message: info.message, details: info.details },
        })
        // P1-1（异族复核 2026-12-13）：rethrow 必须带 run 级标记——节点失败处理（engine.js _runNodeAttempt catch）
        // 只认 info.details.runLevel === true 才在 retry 判定与 onError 节点级策略（continue-null 等）之前直接上抛；
        // 抛原错误（无标记）会被宿主节点的 onError 吞成 completed_with_errors 或被 retry 重试，违反 U-R04a / UB-8。
        // 不把预算三码加进 NON_RETRYABLE_CODES——那是两面共用的表，会改 flow_* 面既有语义。
        const runLevelDetails = { ...(info.details ?? {}), runLevel: true }
        throw err instanceof FlowError
          ? new FlowError(err.code, err.message, runLevelDetails)
          : new FlowError(info.code, info.message, runLevelDetails)
      }
      // 归因先按原码算（E_GATE_BUDGET_DURATION → 'wall-clock'），翻译只换对外错误码、不换归因。
      const closedReason = this._subplanClosedReasonOf(info.code, { cancelled: childStatus === RUN_STATUS.CANCELLED })
      // R1（Lead 裁定 2026-12-13，docs/18:48）：子计划撞自己份额的墙钟 = 作用域触顶·截止，对外错误码统一
      // E_SCOPE_EXHAUSTED；E_GATE_BUDGET_DURATION 是 M1 里根 run 墙钟的码，只在子帧内部（_checkWallClock）使用。
      // 翻译后 closedReason 仍 'wall-clock'；childFailure / plan/closed.error / 父 settle 均用翻译后码；
      // 受 onChildFailed 管辖（可以 degrade）。
      if (childStatus !== RUN_STATUS.CANCELLED && info.code === ERROR_CODES.E_GATE_BUDGET_DURATION) {
        info = {
          code: ERROR_CODES.E_SCOPE_EXHAUSTED,
          message: `子计划 ${childPathOfPlan} 作用域触顶（墙钟份额耗尽）：${info.message}`,
          details: {
            scope: 'wall-clock',
            limit: cc.budgets.maxWallClockMs,
            elapsedMs: this._childWallElapsedMs(cc),
            origin: 'E_GATE_BUDGET_DURATION',
          },
        }
      }
      this._closeChildPlan(cc, node, attempt, { status: childStatus, closedReason, error: { code: info.code, message: info.message, details: info.details } })
      if (childStatus === RUN_STATUS.CANCELLED) throw err
      const resolved = resolveChildFailure({
        policy: planInfo.onChildFailed,
        child: { runId: c.runId, path: childPathOfPlan, status: childStatus, error: { code: info.code, message: info.message, details: info.details } },
        ownOutput,
        combine: planInfo.combine,
      })
      return this._applySubplanResolved(c, node, state, attempt, resolved, { planId, childPath: childPathOfPlan, ownOutput, input, combine: planInfo.combine })
    }

    if (childOutcome.status === RUN_STATUS.SUSPENDED) {
      // 子层门挂起（设计 §2-5）：子层 gate 机制已落 gate/opened + gate/waiting；父节点落 waiting，
      // 计划保持 open（不写 plan/closed——SUSPENDED 不是终态；恢复归 T-U07b2）。
      return {
        kind: 'suspended',
        statusDetail: SUBPLAN_STATUS_DETAILS.WAITING_CHILD,
        childFailure: {
          policy: planInfo.onChildFailed,
          childPath: childPathOfPlan,
          childStatus: RUN_STATUS.SUSPENDED,
        },
        gate: null,
      }
    }

    // —— 子计划终态收口（仅 plan/closed——Lead F-1 裁定 a，2026-12-13：子计划路径恰一个收口事件；
    //    根路径 '/' 的 path/ended 保持不变；子帧记账自动带子 path / planId）——
    //    E2E-FIX-2（2026-12-15）：成功路径同样经 `_closeChildPlan` 单一汇合点收口（份额归还 +
    //    budgetReleased 观测键只在这一处实现；载荷与原先内联记录逐键一致，仅新增 budgetReleased）。
    const childStatus = childOutcome.status // succeeded | completed_with_errors（终态闭集内的非失败值）
    const closedReason = 'completed'
    this._closeChildPlan(cc, node, attempt, { status: childStatus, closedReason })

    // 计划树条目（设计 §3：根树 9 键 + result；children = 本帧直接子计划条目）。
    const planTreeEntry = await this._planTreeEntryOf(cc, childStatus, childOutcome.result)
    c.planRecords.push(planTreeEntry)

    if (childStatus === RUN_STATUS.SUCCEEDED || childStatus === RUN_STATUS.COMPLETED_WITH_ERRORS) {
      // 成功（带病成功同路径，statusDetail 区分——设计 §2-7）。
      const contract = { runId: c.runId, status: childStatus, tree: cloneJson(planTreeEntry) }
      const output = combineChildSuccess({
        combine: planInfo.combine,
        ownOutput,
        contract,
        childResult: this._childResultValue(childOutcome.result, contract),
      })
      return {
        kind: 'succeeded',
        output,
        statusDetail: childStatus === RUN_STATUS.COMPLETED_WITH_ERRORS ? SUBPLAN_STATUS_DETAILS.COMPLETED_WITH_ERRORS : null,
        childFailure:
          childStatus === RUN_STATUS.COMPLETED_WITH_ERRORS
            ? { policy: planInfo.onChildFailed, childPath: childPathOfPlan, childStatus }
            : null,
      }
    }

    // 其余终态（failed / cancelled——`_execute` 正常返回只会带 succeeded / cwe / suspended；此为纵深防线）。
    const resolved = resolveChildFailure({
      policy: planInfo.onChildFailed,
      child: { runId: c.runId, path: childPathOfPlan, status: childStatus, error: childOutcome.error ?? null },
      ownOutput,
      combine: planInfo.combine,
    })
    return this._applySubplanResolved(c, node, state, attempt, resolved, { planId, childPath: childPathOfPlan, ownOutput, input, combine: planInfo.combine })
  }

  /**
   * D-08：自适应子计划帧派生（运行期计划由节点会话经 dag_subplan_run 提交并校验）。
   * 与 declared 帧同构：子帧 flow = 运行期编译产物，scope = allot 子作用域，墙钟 = 划拨份额。
   * 父输出视图不继承（子层 {{parent.*}} 无值）；executorContext 继承父但 parentAgent 换成调用节点会话。
   */
  _deriveAdaptivePlanFrame(c, node, attempt, pathSegment, planId, planFlow, planGraph, allotResult, parentAgent, mergedVariables, childSignal, templateId) {
    const childFlow = {
      id: `${node.id}-subplan`,
      title: `子计划 ${node.id}`,
      variables: cloneJson(mergedVariables),
      nodes: planFlow.nodes,
      edges: planFlow.edges,
    }
    // PR-04（D-14）：自适应子计划同码路径——子帧图按 dag 面分类（回边成域）。
    const graph = planGraph ?? analyzeFlow(childFlow, { dagFace: true })
    /** @type {any} */
    const cc = {
      ...c,
      flow: childFlow,
      graph,
      ranks: topoRank(graph),
      nodeStates: initialNodeStates(graph),
      edgeStates: initialEdgeStates(graph),
      // PR-04（D-14）：子帧自己的 cycle 域运行时（覆盖 ...c 泄漏的父帧 regions）。
      cycleRegions: initCycleRegions(graph),
      variables: cloneJson(mergedVariables),
      runPath: childPath(c.runPath, pathSegment),
      planId,
      parentNodeNodeId: node.id,
      scope: allotResult.child,
      effectiveConcurrency: 1,
      running: new Map(),
      settleQueue: [],
      settleSignal: null,
      nodeControllers: new Map(),
      maxObservedConcurrency: 0,
      runStats: null,
      budgets: { ...c.budgets, maxWallClockMs: allotResult.child.limit.maxWallClockMs },
      planBaseline: { durationMsSoFar: c.stats.durationMsSoFar },
      runStart: c.clock.now(),
      endResults: [],
      wallClockExceeded: false,
      scopeMeter: createConcurrencyMeter(1),
      parent: parentViewOf(null),
      parentFrame: c,
      planRecords: [],
      childPlanFrames: [],
      signal: childSignal,
      executorContext: {
        ...(isPlainObject(c.executorContext) ? c.executorContext : {}),
        parentAgent,
        ...(templateId !== undefined ? { templateId } : {}),
      },
    }
    if (Array.isArray(c.childPlanFrames)) c.childPlanFrames.push(cc)
    return cc
  }

  /**
   * D-08 机制 A：节点会话经 dag_subplan_run 提交自适应计划 → 同 run 账本开子帧（plan/opened origin:'adaptive'）
   * → 子帧内递归调度（await _execute）→ plan/closed 单一收口 → 结果以工具结果返回给节点会话。
   * 请求形状/前置失败抛 E_USAGE（非活跃节点会话、并发、形状、parentAgent 缺失）；计划编译/变量键失败抛
   * E_SUBPLAN_INVALID；allot 失败原码抛出（不落 plan/opened）。子计划失败/取消不抛（返回 {ok:false}），
   * 由节点会话自行决定；根级预算码 E_GATE_BUDGET_NODES / E_GATE_BUDGET_RETRIES 仍带 runLevel 上抛（硬停）。
   * @returns {Promise<{ok:boolean,status:string,planId:string,path:string,output?:any,error?:{code:string,message:string,details?:any}}>}
   */
  async runAdaptiveSubplan(runId, request) {
    if (typeof runId !== 'string' || runId === '') flowError(ERROR_CODES.E_USAGE, 'runAdaptiveSubplan 需要 runId')
    if (!isPlainObject(request)) flowError(ERROR_CODES.E_USAGE, 'runAdaptiveSubplan 需要对象参数')
    const allowedKeys = new Set(['callerSessionId', 'plan', 'templateId', 'vars', 'parentAgent', 'signal'])
    const unknownKeys = Object.keys(request).filter((key) => !allowedKeys.has(key))
    if (unknownKeys.length > 0) {
      flowError(ERROR_CODES.E_USAGE, `dag_subplan_run 不支持参数：${unknownKeys.join(', ')}`, { unknown: unknownKeys })
    }
    if (typeof request.callerSessionId !== 'string' || request.callerSessionId === '') {
      flowError(ERROR_CODES.E_USAGE, 'dag_subplan_run 需要调用方会话 id', { runId })
    }
    const entry = this._activeAdaptiveNodeContextOf(runId, request.callerSessionId)
    if (entry === null) {
      flowError(ERROR_CODES.E_USAGE, 'dag_subplan_run 只能在活跃的 adaptive 节点会话内调用', { runId })
    }
    const c = entry.frame
    const node = entry.node
    const state = entry.state
    if (state?.adaptiveInFlight === true) {
      flowError(ERROR_CODES.E_USAGE, 'dag_subplan_run 并发调用被拒绝：同一节点会话同一时刻仅允许一个自适应子计划', {
        runId,
        nodeId: node.id,
      })
    }
    if (request.parentAgent === undefined || request.parentAgent === null) {
      flowError(ERROR_CODES.E_USAGE, 'dag_subplan_run 缺少 parentAgent（由引擎适配层提供）', { runId, nodeId: node.id })
    }
    if (request.templateId !== undefined && (typeof request.templateId !== 'string' || request.templateId === '')) {
      flowError(ERROR_CODES.E_USAGE, 'dag_subplan_run 的 templateId 必须是非空字符串')
    }
    if (request.vars !== undefined && !isPlainObject(request.vars)) {
      flowError(ERROR_CODES.E_USAGE, 'dag_subplan_run 的 vars 必须是对象')
    }
    if (request.signal !== undefined && (typeof request.signal !== 'object' || request.signal === null)) {
      flowError(ERROR_CODES.E_USAGE, 'dag_subplan_run 的 signal 必须是 AbortSignal')
    }
    if (request.plan === undefined || request.plan === null) {
      flowError(ERROR_CODES.E_USAGE, 'dag_subplan_run 需要 plan（模板由插件层解析为 plan 后传入）')
    }

    // —— 计划校验（运行期计划必须是完整 DSL；legacy 由适配层 compileForEngine 先转换）——
    // URE/T-U15b（D-08 GAP-1）：裸 DSL 动态子计划的编译期校验透传引擎技能目录——子计划内 session
    // 节点静态 config.skills 与根层同源判定（缺传 → 恒 E_SKILL_CATALOG_MISSING；适配层路径已在
    // compileForEngine 带目录，内核直调路径此前漏传）。this.skillCatalog = { catalog, sha256 } 包装
    // （createEngine normalize 后；直构造原样透传）；schema 消费 normalize 后的目录记录——
    // 解包与 executors.js 组装侧同式（裸 record 直传场景不二次包装）。
    const skillCatalogForValidation =
      this.skillCatalog !== null && this.skillCatalog.catalog !== undefined ? this.skillCatalog.catalog : this.skillCatalog
    /** @type {any} */ let planFlow
    /** @type {any} */ let planGraph
    try {
      const compiled =
        isPlainObject(request.plan) && isPlainObject(request.plan.flow) && request.plan.graph !== undefined
          ? request.plan
          : validateFlowDefinition(request.plan, {
              engineFace: 'dag',
              skillCatalog: skillCatalogForValidation,
            })
      planFlow = compiled.flow
      planGraph = compiled.graph ?? analyzeFlow(planFlow, { dagFace: true })
    } catch (err) {
      if (err instanceof SimulatedCrash) throw err
      const info = err instanceof FlowError ? { code: err.code, message: err.message, details: err.details } : normalizeError(err)
      flowError(ERROR_CODES.E_SUBPLAN_INVALID, `adaptive 子计划定义无效：${info.message}`, {
        reason: 'plan-invalid',
        causeCode: info.code ?? null,
        ...(info.details !== undefined ? { causeDetails: info.details } : {}),
      })
    }
    const planVars = isPlainObject(planFlow.variables) ? planFlow.variables : {}
    if (isPlainObject(request.vars)) {
      const unknownVars = Object.keys(request.vars).filter((key) => !Object.prototype.hasOwnProperty.call(planVars, key))
      if (unknownVars.length > 0) {
        flowError(ERROR_CODES.E_SUBPLAN_INVALID, `adaptive 子计划未声明变量：${unknownVars.join(', ')}`, {
          reason: 'unknown-vars',
          unknownVars,
        })
      }
    }

    const attempt = entry.attempt
    const seq = (typeof state.adaptiveSeq === 'number' && Number.isInteger(state.adaptiveSeq) ? state.adaptiveSeq : 0) + 1
    state.adaptiveSeq = seq
    state.adaptiveInFlight = true
    const pathSegment = `${node.id}-${seq}`
    const planId = `${node.id}#${attempt}-${seq}`
    const childPathOfPlan = childPath(c.runPath, pathSegment)
    let didOpen = false
    /** @type {any} */ let cc = null
    let childController = null
    let cleanupSignals = () => {}
    try {
      const adaptiveSubplan = isPlainObject(node.config?.subplan) ? node.config.subplan : {}
      const declaredSubtreeNodes = (function countNodes(nodes) {
        return nodes.reduce(
          (total, childNode) => total + 1 + (childNode.config?.subplan?.nodes ? countNodes(childNode.config.subplan.nodes) : 0),
          0,
        )
      })(planFlow.nodes)
      const childFlowForDigest = { id: `${node.id}-subplan`, variables: {}, budgets: {}, nodes: planFlow.nodes, edges: planFlow.edges }
      const planDigest = hashFlow(childFlowForDigest)
      const nodeTimeoutMs = typeof node.config?.timeoutMs === 'number' ? node.config.timeoutMs : (c.budgets.defaultNodeTimeoutMs ?? undefined)
      const allotResult = allot(c.scope, {
        planId: pathSegment,
        now: c.clock.now(),
        share: typeof adaptiveSubplan.share === 'number' ? adaptiveSubplan.share : undefined,
        declaredNodes: declaredSubtreeNodes,
        ...(adaptiveSubplan.shareDefaulted === true ? this._defaultShareLiveInputs(c) : {}),
        timeoutMs: nodeTimeoutMs,
        requiredSessionDepth: 1 + requiredSessionDepth(rootPlanSpec(planFlow)),
      })
      // 划拨成功后才替换父帧 scope（失败零副作用；不落 plan/opened）
      c.scope = allotResult.parent
      const planNodes = planFlow.nodes.map((childNode) => ({
        id: childNode.id,
        type: childNode.type,
        title: typeof childNode.title === 'string' ? childNode.title : null,
      }))
      this._record(
        c,
        JOURNAL_EVENT.PLAN_OPENED,
        {
          path: childPathOfPlan,
          parentPath: c.runPath,
          planId,
          parentNodeId: node.id,
          attempt,
          origin: 'adaptive',
          depth: allotResult.child.depth,
          planDigest,
          planNodes,
          share: allotResult.snapshot.share,
          ...(request.templateId !== undefined ? { templateId: request.templateId } : {}),
          toolsAllowed: c.toolsAllowed ?? null,
          scopeSnapshot: allotResult.snapshot,
        },
        node.id,
        { attempt },
      )
      didOpen = true
      const mergedVariables = {
        ...cloneJson(isPlainObject(c.variables) ? c.variables : {}),
        ...cloneJson(planVars),
        ...(isPlainObject(request.vars) ? cloneJson(request.vars) : {}),
      }
      // 子帧信号：父帧 / 节点控制器 / 调用方 signal 任一 abort → 子帧 abort；finally 摘监听器。
      childController = new AbortController()
      const sources = [c.signal, entry.controller?.signal ?? entry.signal ?? null, request.signal ?? null].filter(
        (signal) => signal !== null && signal !== undefined,
      )
      const onAbort = () => childController.abort()
      for (const source of sources) {
        if (source.aborted) childController.abort()
        if (typeof source.addEventListener === 'function') source.addEventListener('abort', onAbort, { once: true })
      }
      cleanupSignals = () => {
        for (const source of sources) {
          if (typeof source.removeEventListener === 'function') source.removeEventListener('abort', onAbort)
        }
      }
      cc = this._deriveAdaptivePlanFrame(
        c,
        node,
        attempt,
        pathSegment,
        planId,
        planFlow,
        planGraph,
        allotResult,
        request.parentAgent,
        mergedVariables,
        childController.signal,
        request.templateId,
      )

      let childOutcome = null
      try {
        childOutcome = await this._execute(cc)
      } catch (err) {
        if (err instanceof SimulatedCrash) throw err
        let info = err instanceof FlowError ? { code: err.code, message: err.message, details: err.details ?? {} } : normalizeError(err)
        const cancelled = childController.signal.aborted === true
        const childStatus = cancelled ? RUN_STATUS.CANCELLED : RUN_STATUS.FAILED
        if (
          !cancelled &&
          (info.code === ERROR_CODES.E_GATE_BUDGET_NODES || info.code === ERROR_CODES.E_GATE_BUDGET_RETRIES)
        ) {
          this._closeChildPlan(cc, node, attempt, {
            status: RUN_STATUS.FAILED,
            closedReason: 'scope-exhausted',
            error: { code: info.code, message: info.message, details: info.details },
          })
          const runLevelDetails = { ...(info.details ?? {}), runLevel: true, planId, path: childPathOfPlan }
          throw err instanceof FlowError
            ? new FlowError(err.code, err.message, runLevelDetails)
            : new FlowError(info.code, info.message, runLevelDetails)
        }
        const closedReason = this._subplanClosedReasonOf(info.code, { cancelled })
        if (!cancelled && info.code === ERROR_CODES.E_GATE_BUDGET_DURATION) {
          info = {
            code: ERROR_CODES.E_SCOPE_EXHAUSTED,
            message: `adaptive 子计划 ${childPathOfPlan} 作用域触顶（墙钟份额耗尽）：${info.message}`,
            details: {
              scope: 'wall-clock',
              limit: cc.budgets.maxWallClockMs,
              elapsedMs: this._childWallElapsedMs(cc),
              origin: 'E_GATE_BUDGET_DURATION',
              planId,
              path: childPathOfPlan,
            },
          }
        }
        this._closeChildPlan(cc, node, attempt, {
          status: childStatus,
          closedReason,
          error: { code: info.code, message: info.message, details: info.details },
        })
        return {
          ok: false,
          status: childStatus,
          planId,
          path: childPathOfPlan,
          error: { code: info.code, message: info.message, details: info.details },
        }
      }

      if (childOutcome.status === RUN_STATUS.SUSPENDED) {
        // 子层挂起不可恢复（D-08 约定）：按失败收口，父节点会话收到明确错误。
        const error = {
          code: ERROR_CODES.E_GATE_RESUME_UNSUPPORTED,
          message: `adaptive 子计划 ${childPathOfPlan} 挂起：子层人工门恢复不支持（E_GATE_RESUME_UNSUPPORTED）`,
          details: { planId, path: childPathOfPlan },
        }
        this._closeChildPlan(cc, node, attempt, { status: RUN_STATUS.FAILED, closedReason: 'node-failed', error })
        return { ok: false, status: RUN_STATUS.FAILED, planId, path: childPathOfPlan, error }
      }

      if (childOutcome.status === RUN_STATUS.FAILED || childOutcome.status === RUN_STATUS.CANCELLED) {
        const childStatus = childOutcome.status
        const cancelled = childStatus === RUN_STATUS.CANCELLED
        const raw = isPlainObject(childOutcome.error)
          ? childOutcome.error
          : { code: 'E_NODE_FAILED', message: '自适应子计划失败' }
        let info = { code: raw.code ?? 'E_NODE_FAILED', message: raw.message ?? String(raw), details: raw.details ?? {} }
        if (!cancelled && (info.code === ERROR_CODES.E_GATE_BUDGET_NODES || info.code === ERROR_CODES.E_GATE_BUDGET_RETRIES)) {
          this._closeChildPlan(cc, node, attempt, {
            status: childStatus,
            closedReason: 'scope-exhausted',
            error: { code: info.code, message: info.message, details: info.details },
          })
          throw new FlowError(info.code, info.message, { ...(info.details ?? {}), runLevel: true, planId, path: childPathOfPlan })
        }
        const closedReason = this._subplanClosedReasonOf(info.code, { cancelled })
        if (!cancelled && info.code === ERROR_CODES.E_GATE_BUDGET_DURATION) {
          info = {
            code: ERROR_CODES.E_SCOPE_EXHAUSTED,
            message: `adaptive 子计划 ${childPathOfPlan} 作用域触顶（墙钟份额耗尽）：${info.message}`,
            details: {
              scope: 'wall-clock',
              limit: cc.budgets.maxWallClockMs,
              elapsedMs: this._childWallElapsedMs(cc),
              origin: 'E_GATE_BUDGET_DURATION',
              planId,
              path: childPathOfPlan,
            },
          }
        }
        this._closeChildPlan(cc, node, attempt, {
          status: childStatus,
          closedReason,
          error: { code: info.code, message: info.message, details: info.details },
        })
        return {
          ok: false,
          status: childStatus,
          planId,
          path: childPathOfPlan,
          error: { code: info.code, message: info.message, details: info.details },
        }
      }

      // 成功终态（succeeded | completed_with_errors）：子计划输出 = 子帧 end 值（childOutcome.result）。
      this._closeChildPlan(cc, node, attempt, { status: childOutcome.status, closedReason: 'completed' })
      const planTreeEntry = await this._planTreeEntryOf(cc, childOutcome.status, childOutcome.result)
      c.planRecords.push(planTreeEntry)
      return {
        ok: true,
        status: childOutcome.status,
        planId,
        path: childPathOfPlan,
        output: childOutcome.result,
      }
    } finally {
      cleanupSignals()
      if (didOpen && cc !== null && cc.planClosed !== true) {
        // 异常路径兜底：计划已开但未收口 → 失败收口（不掩盖原异常）。
        try {
          this._closeChildPlan(cc, node, attempt, {
            status: RUN_STATUS.FAILED,
            closedReason: 'node-failed',
            error: { code: 'E_INTERNAL', message: 'adaptive 子计划执行异常终止' },
          })
        } catch {
          /* 收口失败不覆盖原异常 */
        }
      }
      if (state) state.adaptiveInFlight = false
    }
  }

  /**
   * `resolveChildFailure` 收口形状的统一应用（fail / degrade / ask 三分支；纯收口，不再写子层事件）。
   * - `fail` → 抛 FlowError（调用方走既有失败收口路径，错误体带 childFailure 详情）；
   * - `degrade` → 返回 `{kind:'succeeded', statusDetail:'degraded'}`（调用方按成功收口 + soft-failure 登记）；
   * - `ask` → 开人工门（复用 `_runGateAttempt`，同调用内裁决）→ `applyChildFailureGateDecision` → 递归本方法；
   *   拿不到裁决 → 返回 `{kind:'suspended', statusDetail:'waiting-gate'}`。
   * @returns {Promise<{ kind:'succeeded', output:any, statusDetail:string|null, childFailure:any } | { kind:'suspended', statusDetail:string, childFailure:any, gate:any }>}
   */
  async _applySubplanResolved(c, node, state, attempt, resolved, phase) {
    if (resolved.action === 'fail') {
      throw flowError(
        resolved.error.code,
        `子计划 ${phase.childPath}（planId ${phase.planId}）未成功：${resolved.error.message ?? resolved.error.code}`,
        { ...resolved.error, childFailure: resolved.childFailure, statusDetail: SUBPLAN_STATUS_DETAILS.CHILD_FAILED, policy: resolved.policy },
      )
    }
    if (resolved.action === 'degrade') {
      return { kind: 'succeeded', output: resolved.output, statusDetail: SUBPLAN_STATUS_DETAILS.DEGRADED, childFailure: resolved.childFailure }
    }
    // ask：开人工门（同调用内裁决）。choices id 归一到 gate 决策闭集（accept→approve：批准=降级继续；
    // reject→reject：按失败收口）——`openGate` 只认 approve/reject/amend，`resolveChildFailure` 的
    // 'accept'/'reject' 选项 id 在这里是语义标签，须做一次映射。
    const askGateNode = {
      id: node.id,
      type: 'human_gate',
      title: node.title,
      config: {
        prompt: resolved.gate.question,
        // choices = 决策 id 字符串闭集（M1 gate 形状：['approve','reject']；标签语义进 prompt 问题文本）。
        choices: resolved.gate.choices.map((choice) => (choice.id === 'accept' ? 'approve' : 'reject')),
        timeoutMs: typeof node.config?.timeoutMs === 'number' ? node.config.timeoutMs : undefined,
        // T-U07b 阶段 2（仅 dag 面，F-1 同期）：ask 门标记——gate/opened 载荷带 subplanAsk{childPath, planId}，
        // resume() 预检据此识别「子计划失败裁决门」并 fail-closed（E_GATE_RESUME_UNSUPPORTED）。
        subplanAsk: { childPath: phase.childPath, planId: phase.planId },
      },
    }
    const gateAttempt = await this._runGateAttempt(c, askGateNode, state, phase.input ?? {}, attempt)
    if (gateAttempt.kind === 'suspend') {
      return {
        kind: 'suspended',
        statusDetail: SUBPLAN_STATUS_DETAILS.WAITING_GATE,
        childFailure: resolved.childFailure,
        // 完整 gate 对象（挂起表登记用；journal 载荷里由调用方折 `_gateSummary`）。
        gate: gateAttempt.gate,
      }
    }
    // 同调用内裁决：approve（含 gate 机制批准路径）→ 降级；reject / route / timeout-fail → 按失败收口
    // （ask 门不配置路由边，settlement.kind 只看 approve 与非 approve 二分——保守 fail-closed）。
    const decision = gateAttempt.settlement?.kind === 'approve' ? 'approve' : 'reject'
    const settled = applyChildFailureGateDecision(decision, {
      child: {
        runId: c.runId,
        path: phase.childPath,
        status: resolved.childFailure.childStatus,
        error: { code: resolved.childFailure.code, message: resolved.childFailure.message },
      },
      ownOutput: phase.ownOutput,
      combine: phase.combine,
    })
    return this._applySubplanResolved(c, node, state, attempt, settled, phase)
  }

  /**
   * E2E-FIX-3（2026-12-15）：子计划「子树用量」三键（docs/18 §4：spent = 本路径已消耗，含已结算与在跑）。
   *
   * own(cc) = 本帧 nodeStates 已启动的「不同节点数」（E2E-FIX-6：attempts > 0 的条目每条计 1——
   * 与 E2E-FIX-4 定额口径〔declaredNodes = 声明子树节点数〕同构，重试不再把同一节点当新节点消耗）；
   * maxRetriesTotal = Σ max(0, attempts − 1)（仍按尝试次数计，逐键独立）。
   * 再加各**直接下级**子计划帧（cc.childPlanFrames——derive 时登记，含开着的与已收口的）的用量。
   * 取代旧「共享计数器 − 开计划基线」差值：并行的兄弟子计划 / 父帧其它节点一旦执行就进共享计数器，
    * 差值会把别人的执行算进本子计划（离线 32 节点深树：父剩余 −5；真机 plan/closed.spent 虚高 10/10/9）。帧结构是树
   *（每帧只 push 进唯一父帧一次），递归不环。墙钟保持 _childWallElapsedMs 现状（本帧起算）。
   * 根帧不经过本函数（根 spent 语义逐字不变 = run 级统计——见 _recordScopeCheck 根帧分支）。
   * @param {any} cc
   * @returns {{ maxNodes: number, maxRetriesTotal: number, maxWallClockMs: number }}
   */
  _subplanUsageOf(cc) {
    let nodes = 0
    let retries = 0
    // 真实帧恒为 Map（initialNodeStates / resume 恢复同构）；单测手工帧（如 ure-subplan-declared R3
    // 的最小帧对象）可能缺 nodeStates——按 0 计（spent 是观测字段，不因缺表抛错；墙钟键照算）。
    const states = cc.nodeStates instanceof Map ? cc.nodeStates : null
    if (states !== null) {
      for (const state of states.values()) {
        const attempts =
          typeof state?.attempts === 'number' && Number.isFinite(state.attempts) && state.attempts > 0 ? state.attempts : 0
        // E2E-FIX-6（2026-12-15，复核 P1-1）：maxNodes 用量 = 已启动的「不同节点数」——
        // 每个 nodeStates 条目（attempts > 0 即启动过）计 1，重试不把同一节点再当新节点消耗。
        // 口径与 E2E-FIX-4 的定额（declaredNodes = 声明子树节点数）同构：重试的代价只进
        // maxRetriesTotal（仍按 Σ(attempts−1) 尝试次数计，逐键独立、本键不动）。
        nodes += attempts > 0 ? 1 : 0
        retries += attempts > 0 ? attempts - 1 : 0
      }
    }
    const childFrames = Array.isArray(cc.childPlanFrames) ? cc.childPlanFrames : []
    for (const child of childFrames) {
      const childUsage = this._subplanUsageOf(child)
      nodes += childUsage.maxNodes
      retries += childUsage.maxRetriesTotal
    }
    return { maxNodes: nodes, maxRetriesTotal: retries, maxWallClockMs: this._childWallElapsedMs(cc) }
  }

  /**
   * 子计划「实际用量」→ `plan/closed.spent`（设计 §5：recordSpend(childScope, 用量)；根总量口径 = 共享 c.stats 不变）。
   * @param {any} cc 子帧
   * @returns {Record<string, number>}
   */
  _subplanSpentOf(cc) {
    const spent = {}
    try {
      // E2E-FIX-3（2026-12-15）：子层用量按子树计数（_subplanUsageOf）——与子帧 scope/check 采样
      //（_recordScopeCheck 子帧分支）同一实现、数值同源；墙钟口径与 _checkWallClock 同式 = _childWallElapsedMs。
      const usage = this._subplanUsageOf(cc)
      // 覆盖式而非 recordSpend 累加：子帧 scope/check 采样已按同一子树公式维护 cc.scope.spent
      // （见 _recordScopeCheck 子帧分支——不把根总量写进子层），再累加会双计（P-4 实测 8=3+5 即此）。
      // 设计 §5 的「recordSpend(childScope, 用量)」语义由采样 + 此处覆盖共同承担：子层 spent 如实、不污染。
      Object.assign(spent, cc.scope?.spent ?? {})
      Object.assign(spent, usage)
    } catch {
      // 只读汇总失败不阻塞收口（spent 是观测字段）；返回空对象。
    }
    return spent
  }

  /**
   * 计划树条目（设计 §3）：根树 9 键 + `result`（子计划 end 值或其 artifact 引用——超阈值由本方法落盘）。
   * @param {any} cc 子帧
   * @param {string} status 子计划终态
   * @param {any} childResult 子计划 end 值
   * @returns {Promise<any>}
   */
  async _planTreeEntryOf(cc, status, childResult) {
    const nodes = cc.nodeStates
    const terminalCounts = { succeeded: 0, failed: 0, skipped: 0 }
    let unreached = 0
    for (const nodeState of nodes.values()) {
      if (nodeState.status === NODE_STATUS.SUCCEEDED) terminalCounts.succeeded += 1
      else if (nodeState.status === NODE_STATUS.FAILED) terminalCounts.failed += 1
      else if (nodeState.status === NODE_STATUS.SKIPPED) terminalCounts.skipped += 1
      else unreached += 1
    }
    // result 超阈值 → artifact 落盘 + 引用（T-U04 同口径：fail-closed，不内联大对象）。
    let result = childResult
    const offloaded = await this._offloadChildResultArtifact(cc, status, childResult)
    if (offloaded !== null) result = offloaded
    return {
      runId: cc.runId,
      path: cc.runPath,
      depth: cc.scope?.depth ?? 0,
      status,
      nodeCount: cc.graph.nodes.length,
      terminalCounts,
      unreached,
      children: cloneJson(cc.planRecords),
      result,
    }
  }

  /**
   * 子计划 end 值落 artifact（超阈值；路径派生 / 阈值 / 引用形状沿用 T-U04 `_offloadArtifact` 同一实现，
   * 只换寻址键：nodeId 固定 `'end'`、attempt 固定 1——子计划 end 是计划级产物，不属任何父节点 attempt）。
   * 阈值内 / 值为空 / 不可序列化 → 返回 null（内联不变）；超阈值且无 store → fail-closed 抛错。
   * @returns {Promise<{ artifact: any, summary: any } | null>}
   */
  async _offloadChildResultArtifact(cc, status, childResult) {
    const threshold = this.artifactThresholdBytes
    if (threshold <= 0 || cc.cancelId !== null) return null
    if (childResult === undefined || childResult === null) return null
    let serialized
    try {
      serialized = JSON.stringify(childResult)
    } catch {
      return null // 不可序列化的 end 值保持内联（下游 jsonSafe fail-closed 口径不变）
    }
    if (serialized === undefined) return null
    const bytes = utf8ByteLengthOf(serialized)
    if (bytes <= threshold) return null
    const store = cc.artifactStore
    if (store === null || store === undefined || typeof store.write !== 'function') {
      throw new FlowError(
        ERROR_CODES.E_ARTIFACT_STORE_UNAVAILABLE,
        `子计划 ${cc.runPath} 的 end 值 ${bytes} 字节超过 artifact 落盘阈值 ${threshold}，但本次 run 未注入可用的 artifactStore（fail-closed，不回退为内联）`,
        { path: cc.runPath, planId: cc.planId ?? null, bytes, thresholdBytes: threshold },
      )
    }
    const declaredPath = deriveArtifactPath({ runId: cc.runId, planPath: cc.runPath, nodeId: 'end', attempt: 1 })
    const idDigest = sha256Hex(canonicalJson({ runId: cc.runId, nodeId: 'end', attempt: 1, declaredPath }))
    const artifactId = `${ARTIFACT_ID_PREFIX}${idDigest.slice(SHA256_PREFIX.length, SHA256_PREFIX.length + 32)}`
    const sha256 = sha256Hex(serialized)
    let receipt
    try {
      receipt = await store.write({ runId: cc.runId, path: cc.runPath, nodeId: 'end', attempt: 1, artifactId, declaredPath, sha256, bytes, data: serialized })
    } catch (err) {
      throw new FlowError(
        ERROR_CODES.E_ARTIFACT_STORE_UNAVAILABLE,
        `子计划 ${cc.runPath} 的 end 值 artifact 写入失败：${err instanceof Error ? err.message : String(err)}`,
        { path: cc.runPath, planId: cc.planId ?? null, declaredPath, bytes, causeCode: typeof err?.code === 'string' ? err.code : null },
      )
    }
    const resolvedPath = isPlainObject(receipt) && typeof receipt.resolvedPath === 'string' ? receipt.resolvedPath : ''
    if (!endsWithDeclaredPath(resolvedPath, declaredPath)) {
      this._record(
        cc,
        JOURNAL_EVENT.TOOL_REJECTED,
        { tool: 'artifact.write', callerPath: cc.runPath, reason: ERROR_CODES.E_PATH_OUT_OF_SCOPE, planId: cc.planId ?? null, declaredPath, resolvedPath },
        'end',
        { attempt: 1 },
      )
      throw new FlowError(
        ERROR_CODES.E_PATH_OUT_OF_SCOPE,
        `子计划 ${cc.runPath} 的 end 值 artifact 解析路径越界：存储回执 ${JSON.stringify(resolvedPath)} 不以引擎派生路径 ${JSON.stringify(declaredPath)} 结尾`,
        { path: cc.runPath, planId: cc.planId ?? null, declaredPath, resolvedPath, artifactId },
      )
    }
    if (cc.cancelId !== null) return null
    const record = {
      path: cc.runPath,
      declaredPath,
      resolvedPath,
      sha256,
      bytes,
      storageRoot: isPlainObject(receipt) && typeof receipt.storageRoot === 'string' ? receipt.storageRoot : null,
      artifactId,
      producerPath: cc.runPath,
      producerSessionId: null,
      nodeId: 'end',
      nodeAttempt: 1,
    }
    this._record(cc, JOURNAL_EVENT.ARTIFACT_WRITTEN, record, 'end', { attempt: 1 })
    cc.artifacts.set(artifactId, record)
    return {
      artifact: { artifactId, runId: cc.runId, declaredPath, producerPath: cc.runPath, nodeId: 'end', nodeAttempt: 1, sha256, bytes },
      summary: summarizeArtifactValue(childResult, serialized),
    }
  }

  /**
   * ownOutput 超阈值 → 完全委托 T-U04 `_offloadArtifact`（父帧口径：path=父 runPath、nodeId=父节点 id、
   * attempt=父节点 attempt；阈值 / fail-closed / 路径校验 / 记账 / artifacts 登记同一实现）。
   * 返回置换后的引用形状（`{artifact, summary}`）或 null（阈值内 / 空值 / 不可序列化）。
   * @returns {Promise<{ artifact: any, summary: any } | null>}
   */
  async _offloadSubplanOwnOutput(c, node, attempt, ownOutput) {
    const threshold = this.artifactThresholdBytes
    if (threshold <= 0 || c.cancelId !== null) return null
    if (ownOutput === undefined || ownOutput === null) return null
    const state = c.nodeStates.get(node.id)
    const normalized = { raw: ownOutput, sessionId: state?.sessionId ?? undefined, stopReason: 'completed' }
    await this._offloadArtifact(c, node, attempt, state, normalized)
    // _offloadArtifact 落盘成功后把 normalized.raw 置换为 {artifact, summary}（引用不变则未触发）。
    if (normalized.raw !== ownOutput && isPlainObject(normalized.raw) && isPlainObject(normalized.raw.artifact)) {
      return normalized.raw
    }
    return null
  }

  /** 子计划终态 → closedReason（设计 §2-6 闭集）。 */
  _subplanClosedReasonOf(code, { cancelled = false } = {}) {
    if (cancelled) return 'cancelled'
    if (code === ERROR_CODES.E_SCOPE_EXHAUSTED) return 'scope-exhausted'
    if (code === ERROR_CODES.E_SCOPE_DEPTH) return 'scope-depth'
    if (code === ERROR_CODES.E_GATE_BUDGET_DURATION) return 'wall-clock'
    if (code === ERROR_CODES.E_SCHEDULER_STALL) return 'stalled'
    return 'node-failed'
  }

  /**
   * 子计划收口记账（仅 plan/closed——Lead F-1 裁定 a，2026-12-13：每个子计划路径恰一个收口事件；
   * 冻结校验器 validateLedgerPathOrder 把 close(p) 定为首条 plan/closed|path/ended，双写第二条必违规，
   * 故子计划路径不再写 path/ended；根路径 '/' 的 path/ended（run/ended 之前）保持不变）。由子帧记账——
   * 自动带子 path / planId。取消传播路径（D12：子先父后）与墙钟 / 预算失败共用。
   *
   * E2E-FIX-2（2026-12-15）：全部收口路径的单一汇合点——收口即把该子计划的份额还给父帧
   * （allot 划拨进 parent.allotted，实际用量已随根计数器进父帧 spent；不还即双计，兄弟 / 重试
   * 子计划开不出计划）。`plan/closed` 载荷新增观测键 `budgetReleased`（= 实际还给父帧的各键数值，
   * 逐键 = 归还前 allotted − 归还后 allotted；正常账目下恰等于 plan/opened 的
   * scopeSnapshot.budgetAllotted）。归还纯函数 `releaseAllot`（scope.js）带 max(0, …) 钳制。
   */
  _closeChildPlan(cc, node, attempt, { status, closedReason, error = null }) {
    // E2E-FIX-6 · B：纯内存收口标记（活账份额统计跳过已收口帧；不进账本、不影响任何既有读面）。
    cc.planClosed = true
    const parentFrame = cc.parentFrame ?? null
    let budgetReleased = null
    if (parentFrame !== null && parentFrame.scope !== null && parentFrame.scope !== undefined) {
      // 与 releaseAllot 同容差：allotted 缺键 / 非数值按 0 计（正常账路恒为有限非负数）。
      const allottedNumber = (value) => (typeof value === 'number' && Number.isFinite(value) && value >= 0 ? value : 0)
      const before = {}
      for (const key of DIVISIBLE_BUDGET_KEYS) before[key] = allottedNumber(parentFrame.scope.allotted[key])
      parentFrame.scope = releaseAllot(parentFrame.scope, cc.scope.limit)
      budgetReleased = {}
      for (const key of DIVISIBLE_BUDGET_KEYS) {
        budgetReleased[key] = before[key] - allottedNumber(parentFrame.scope.allotted[key])
      }
    }
    const spent = this._subplanSpentOf(cc)
    this._record(cc, JOURNAL_EVENT.PLAN_CLOSED, {
      path: cc.runPath,
      planId: cc.planId,
      status,
      spent,
      childPaths: cc.planRecords.map((entry) => entry.path),
      closedReason,
      ...(budgetReleased !== null ? { budgetReleased } : {}),
      ...(error !== null ? { error: { code: error.code, message: error.message, ...(error.details ? { details: error.details } : {}) } } : {}),
    })
  }

  /** combine:'child' 的取值（end 值；无 end 值回落 contract——设计 §3）。 */
  _childResultValue(childResult, contract) {
    return childResult !== null && childResult !== undefined ? childResult : contract
  }

  // ================= 输入 / 输出解析 =================

  _resolveInputs(c, node) {
    /** @type {Record<string, unknown>} */
    const input = {}
    for (const [key, expr] of Object.entries(node.io?.inputs ?? {})) {
      try {
        input[key] = evalExpr(expr, this._scope(c, { input }))
      } catch (err) {
        const info = normalizeError(err)
        throw new FlowError(info.code, `节点 ${node.id} 输入 "${key}" 求值失败：${info.message}`, {
          nodeId: node.id,
          input: key,
        })
      }
    }
    return jsonSafe(input, `节点 ${node.id} 输入`)
  }

  _checkRequireVars(c, node) {
    const required = node.config?.requireVars
    if (!Array.isArray(required) || required.length === 0) return
    const missing = required.filter((name) => c.variables[name] === undefined || c.variables[name] === null)
    if (missing.length > 0) {
      flowError(ERROR_CODES.E_GATE_REQUIRED_VAR, `节点 ${node.id} 缺少必填变量：${missing.join(', ')}`, {
        nodeId: node.id,
        missing,
      })
    }
  }

  _resolveOutputs(c, node, rawOutput, input) {
    /** @type {Record<string, unknown>} */
    const outputs = {}
    const scope = this._scope(c, { result: rawOutput, input })
    for (const [key, expr] of Object.entries(node.io?.outputs ?? {})) {
      let value
      try {
        value = evalExpr(expr, scope)
      } catch (err) {
        const info = normalizeError(err)
        throw new FlowError(info.code, `节点 ${node.id} 输出 "${key}" 求值失败：${info.message}`, { nodeId: node.id, output: key })
      }
      if (value === undefined) {
        flowError(ERROR_CODES.E_NODE_OUTPUT_MISSING, `节点 ${node.id} 的输出端口 "${key}" 未解析到值`, {
          nodeId: node.id,
          output: key,
          expression: expr,
        })
      }
      outputs[key] = jsonSafe(value, `节点 ${node.id} 输出 ${key}`)
    }
    return outputs
  }

  _resolveVarWrites(c, node, rawOutput) {
    /** @type {Record<string, unknown>} */
    const writes = {}
    const scope = this._scope(c, { result: rawOutput })
    for (const [name, expr] of Object.entries(node.io?.setVariables ?? {})) {
      let value
      try {
        value = evalExpr(expr, scope)
      } catch (err) {
        const info = normalizeError(err)
        throw new FlowError(info.code, `节点 ${node.id} 写变量 "${name}" 失败：${info.message}`, { nodeId: node.id, variable: name })
      }
      if (value === undefined) {
        flowError(ERROR_CODES.E_NODE_OUTPUT_MISSING, `节点 ${node.id} 写变量 "${name}" 未解析到值`, {
          nodeId: node.id,
          variable: name,
        })
      }
      writes[name] = jsonSafe(value, `节点 ${node.id} 变量 ${name}`)
    }
    return writes
  }

  // ================= 执行器 =================

  /**
   * @param {any} node
   * @returns {any}
   */
  _resolveExecutor(node) {
    const name = node.config?.executor ?? 'default'
    if (name !== 'default') {
      return Object.prototype.hasOwnProperty.call(this.executors, name) ? this.executors[name] ?? null : null
    }
    // 预留类型（judge/human_gate/loop）必须有按类型注册的执行器；不得回退到 default 假执行器
    if (this.executors[node.type]) return this.executors[node.type]
    if (RESERVED_TYPES.has(node.type)) return null
    return this.executors.default ?? null
  }

  /**
   * 执行一次会话节点调用（含超时 / 取消仲裁）。
   *
   * M1/T6（docs/04 §6.3 / §18-D5）：judge fallback 是**显式降级契约**（执行器返回
   * `{fallback:true, fallbackVar, fallbackReason, meta}` 且**无 output**）——必须在
   * `_normalizeExecutorResult()`（抽取阶梯）之前拦截，否则无 output 会被判 `NO_OUTPUT`。
   *
   * @returns {Promise<
   *   | { raw: unknown, sessionId?: string, stopReason: string, meta?: object }
   *   | { fallback: true, fallbackVar: string | null, fallbackReason: string, raw: null,
   *       sessionId?: string, stopReason: 'completed', meta?: object }
   * >}
   */
  async _invokeExecutor(c, node, executor, input, attempt) {
    const state = c.nodeStates.get(node.id)
    const controller = new AbortController()
    // M1/T9（§18-D6）：登记节点级 AbortController（并发失败/取消时由引擎主动 abort + dispose）
    c.nodeControllers.set(node.id, controller)
    // URE/T-U07b（设计 §5）：子计划帧节点超时 = min(节点声明超时, 计划截止 − now)——
    // 过计划截止不在这里抛，先钳到 0 让执行器立刻被中止，随后由子帧准入检查（_checkWallClock 对
    // 划拨份额墙钟）以 E_GATE_BUDGET_DURATION（closedReason 'wall-clock'）收口（错误语义归子计划账，不误报 E_NODE_TIMEOUT）。
    let timeoutMs = node.config?.timeoutMs
    if (c.parentFrame !== null && c.parentFrame !== undefined) {
      const deadline = c.scope?.deadline
      if (typeof deadline === 'number') {
        const remaining = deadline - c.clock.now()
        if (typeof timeoutMs !== 'number' || timeoutMs > remaining) timeoutMs = Math.max(0, remaining)
      }
    }
    /** @type {Array<() => void>} */
    const cleanups = []
    /** @type {string[]} D-08：本次调用登记的活跃节点上下文会话 id（finally 注销）。 */
    const activeRegistrations = []
    let timedOut = false

    /** @type {FlowError | null} */
    let timeoutError = null
    const timeoutPromise = new Promise((_resolve, reject) => {
      const timer = setTimeout(() => {
        timedOut = true
        timeoutError = new FlowError(ERROR_CODES.E_NODE_TIMEOUT, `节点 ${node.id} 超时（${timeoutMs}ms）`, {
          nodeId: node.id,
          timeoutMs,
          attempt,
        })
        controller.abort()
        reject(timeoutError)
      }, timeoutMs)
      cleanups.push(() => clearTimeout(timer))
    })
    const abortPromise = new Promise((_resolve, reject) => {
      const onAbort = () => {
        // M1/T9（§18-D6 取消传播）：run 级 abort 必须传播到**节点级** AbortController（恰好一次；
        // 超时路径在 timeoutPromise 内已 abort，故用 signal.aborted 守卫防重复）。
        if (!controller.signal.aborted) controller.abort(c.signal.reason ?? 'run cancelled')
        const error = new FlowError(ERROR_CODES.E_NODE_CANCELLED, `节点 ${node.id} 被取消`, { nodeId: node.id, attempt })
        reject(error)
      }
      if (c.signal.aborted) onAbort()
      else {
        c.signal.addEventListener('abort', onAbort, { once: true })
        cleanups.push(() => c.signal.removeEventListener('abort', onAbort))
      }
    })

    const ctx = {
      runId: c.runId,
      nodeId: node.id,
      nodeType: node.type,
      attempt,
      clock: c.clock,
      journal: c.journal,
      events: c.bus,
      flowId: c.flow.id,
      variables: cloneJson(c.variables),
      nodeViews: this._nodeViews(c),
      // URE/T-U07b（设计 §4）：父输出视图传给执行器（桥据此渲染 {{parent.*}}；根帧 undefined → 桥不落键）。
      parent: c.parent,
      executorContext: c.executorContext,
      // URE/T-U28（仅 dag 面）：节点工具白名单——桥据此在子会话启动前裁剪 preset（U-ADR-015 强制点 ①；flow 面恒 null）。
      toolsAllowed: c.toolsAllowed ?? null,
      // URE/T-U15a：技能模板目录——桥据此组装 config.skills（null = 未配置 → 桥运行期 E_SKILL_CATALOG_MISSING）。
      skillCatalog: c.skillCatalog ?? null,
      budget: {
        ...c.budgets,
        nodeExecutionsUsed: c.stats.nodeExecutions,
        retriesUsed: c.stats.retries,
      },
      log: c.log,
      onSpawned: async (/** @type {string} */ sessionId, info) => {
        if (typeof sessionId !== 'string' || sessionId === '') return
        state.sessionId = sessionId
        // M1.2/T-3：sessionMode 只作可选语义标记——仅节点显式声明时才落 node/spawned payload（缺省不落，hashFlow 不变）。
        // URE/T-U31（仅 dag 面，AI-14 / U-54）：补生效路由 provider/model/reasoningEffort/maxTokens/subagentDepth
        // （执行器实测 > 节点声明）、宿主会话深度 depth（根 run 的节点 = 1）、relayChain（本 attempt 依序承接的会话 id 链）。
        this._record(
          c,
          JOURNAL_EVENT.NODE_SPAWNED,
          {
            nodeId: node.id,
            attempt,
            sessionId,
            ...(node.config?.sessionMode !== undefined ? { sessionMode: node.config.sessionMode } : {}),
            ...(c.engineFace === 'dag' ? this._spawnedAuditFields(c, sessionId, node, info, state, attempt) : {}),
          },
          node.id,
          { attempt },
        )
        // URE/T-U20（单编排根）：把「节点会话 ∈ run」登记进注册表——会话子树判定（`isSessionInActiveRunSubtree`）
        // 只看这份引擎账本；两面都登记（是否拦截由调用方决定）。登记失败不影响 run（函数内已容错）。
        this.runRegistry.registerNodeSession(c.runId, sessionId, { nodeId: node.id, attempt })
        // D-08（T-U35）：dag 面节点会话 → 活跃节点上下文（仅登记在节点会话真正 spawn 之后：
        // 模型在会话中调用工具时必然已 spawn；executor 返回的 finally 注销）。
        if (c.engineFace === 'dag') {
          let entries = this.activeNodeContexts.get(c.runId)
          if (!(entries instanceof Map)) {
            entries = new Map()
            this.activeNodeContexts.set(c.runId, entries)
          }
          entries.set(sessionId, {
            sessionId,
            frame: c,
            node,
            attempt,
            state,
            controller,
            signal: controller.signal,
          })
          activeRegistrations.push(sessionId)
        }
        // M1/T8（ADR-012 callerOrigin ceiling 实现位置）：插件经此钩子维护
        // `nodeSessionId → {runId, flowTier}` 内存索引（节点会话内新起 run 时取 min）；失败不影响 run。
        try {
          c.hooks.onNodeSessionSpawned?.({
            runId: c.runId,
            nodeId: node.id,
            attempt,
            sessionId,
            tier: this._nodeTier(c, node),
          })
        } catch (hookError) {
          c.log(`onNodeSessionSpawned hook failed for ${sessionId}: ${/** @type {Error} */ (hookError)?.message ?? String(hookError)}`)
        }
        // 测试钩子：可在这里模拟"spawn 后立即崩溃"（journal 已有 sessionId，resume 可 adopt）
        await c.hooks.afterNodeSpawned?.(node.id, attempt, sessionId)
      },
      resolve: (/** @type {string} */ ref) => resolveRef(ref, this._scope(c, { input })),
    }

    /** @type {Promise<any>} */
    const runPromise = Promise.resolve().then(() =>
      executor.run({
        node: {
          id: node.id,
          type: node.type,
          title: node.title,
          config: node.config,
          io: node.io,
          // M1/T2（§18-D2）：把 nativeSchema（白名单投影）随节点传给桥接执行器；
          // 执行器/桥接层把它放进 startActivation.request.outputSchema，DSH 只收到受限子集。
          ...(node.nativeSchema !== undefined ? { nativeSchema: node.nativeSchema } : {}),
        },
        input,
        signal: controller.signal,
        budget: ctx.budget,
        runId: c.runId,
        attempt,
        ctx,
      }),
    )
    runPromise.catch(() => {})
    // URE/T-U17（仅 dag 面）：run 级取消后执行器才返回的真实结果不静默丢弃——
    // abortPromise 胜出让本函数按 E_NODE_CANCELLED 返回，runPromise 稍后仍可能正常返回：届时留痕
    // `late/resultDropped`。journal 已收口则只记日志（尽力而为，不得反过来延长取消）。
    if (c.engineFace === 'dag') {
      abortPromise.catch(() => {
        runPromise.then(
          (late) => this._recordLateExecutorResult(c, node, attempt, late),
          () => {},
        )
      })
    }

    try {
      const result = await Promise.race([runPromise, timeoutPromise, abortPromise])
      // M1/T6（docs/04 §6.3 / §18-D5）：judge fallback —— 显式降级标记先于抽取阶梯拦截；
      // judge 自身不写任何变量/状态，fallbackVar 布尔由引擎在落定阶段写入（见 _executeNode）。
      if (node.type === 'judge' && result !== null && typeof result === 'object' && result.fallback === true) {
        return {
          fallback: true,
          fallbackVar:
            typeof node.config?.fallbackVar === 'string' && node.config.fallbackVar !== '' ? node.config.fallbackVar : null,
          fallbackReason: typeof result.fallbackReason === 'string' ? result.fallbackReason : 'E_OUTPUT_INVALID',
          raw: null,
          sessionId:
            typeof result.sessionId === 'string' && result.sessionId !== '' ? result.sessionId : state.sessionId ?? undefined,
          stopReason: 'completed',
          ...(result.meta !== undefined ? { meta: result.meta } : {}),
        }
      }
      const normalized = this._normalizeExecutorResult(result, node, attempt)
      // URE/T-U07b（仅 dag 面）：声明式子计划节点的 own 阶段不做 artifact 落盘 / verify——
      // 两者都移到子计划收口（plan/closed）之后对「合成输出」执行（AC-FR-U01-1：verify 在 plan/closed 之后才跑；
      // ownOutput 若超阈值，由 _runChildPlan 在 plan/opened 载荷里落 ownOutputRef）。
      const subplanOwnPhase = c.engineFace === 'dag' && node.config?.subplan?.mode === 'declared'
      // URE/T-U04（仅 dag 面）：超阈值输出落盘为 artifact + 账本记引用；raw 置换为「引用 + 摘要」。
      if (c.engineFace === 'dag' && !subplanOwnPhase) await this._offloadArtifact(c, node, attempt, state, normalized)
      // URE/T-U18（仅 dag 面）：verify 不可弱化——节点输出落定前按生效策略验证并记账（verify/started → verify/result）。
      // 下限校验已在执行器启动之前（_executeNode / _runNodeTask 前置）；此处再做一次纯读解析 = 手工拼装产物的运行期防御。
      if (c.engineFace === 'dag' && !subplanOwnPhase) {
        const verify = this._resolveVerifyPlan(c, node)
        if (!verify.ok) throw new FlowError(verify.error.code, verify.error.message, verify.error.details)
        if (verify.plan) await this._verifyNodeOutput(c, node, attempt, state, normalized, verify.plan)
      }
      return normalized
    } catch (err) {
      if (timedOut) throw timeoutError ?? new FlowError(ERROR_CODES.E_NODE_TIMEOUT, `节点 ${node.id} 超时`, { nodeId: node.id })
      if (c.signal.aborted) {
        throw new FlowError(ERROR_CODES.E_NODE_CANCELLED, `节点 ${node.id} 被取消：${String(c.signal.reason ?? '')}`, {
          nodeId: node.id,
          attempt,
        })
      }
      throw err
    } finally {
      // D-08：先注销活跃节点上下文（已结束节点会话不再可调 dag_subplan_run）。
      if (activeRegistrations.length > 0) {
        const entries = this.activeNodeContexts.get(c.runId)
        if (entries instanceof Map) {
          for (const sessionId of activeRegistrations) {
            const existing = entries.get(sessionId)
            if (existing !== undefined && existing.controller === controller && existing.attempt === attempt) entries.delete(sessionId)
          }
          if (entries.size === 0) this.activeNodeContexts.delete(c.runId)
        }
      }
      for (const cleanup of cleanups) cleanup()
      if (c.nodeControllers.get(node.id) === controller) c.nodeControllers.delete(node.id)
      // M1/T9（§18-D6 / A53）：异常终止（超时/取消）的在跑节点必须 dispose（幂等，次数=异常终止的在跑数）。
      // 正常完成由执行器自身 finally 释放（内核不持句柄，见 flow-core README §执行器契约）。
      if (timedOut || c.signal.aborted || controller.signal.aborted) this._disposeExecutor(executor, node, attempt)
    }
  }

  /** 尽力 dispose（幂等、不掩盖原始错误；异步结果不等待但吞掉 rejection）。 */
  _disposeExecutor(executor, node, attempt) {
    if (!executor || typeof executor.dispose !== 'function') return
    try {
      const result = executor.dispose(node.id, attempt)
      if (result !== undefined && result !== null && typeof result.then === 'function') result.then(() => {}, () => {})
    } catch (err) {
      this.log(`executor.dispose(${node.id}#${attempt}) 失败：${/** @type {Error} */ (err)?.message}`)
    }
  }

  /**
   * 执行器返回值归一化（stopReason 采用 DSH 词汇）。
   * @param {any} result
   * @param {any} node
   * @param {number} attempt
   * @returns {{ raw: unknown, sessionId?: string, stopReason: string, meta?: object }}
   */
  _normalizeExecutorResult(result, node, attempt) {
    if (result === undefined || result === null || typeof result !== 'object') {
      flowError(ERROR_CODES.E_NODE_EXECUTOR_INVALID, `执行器返回值必须是对象（节点 ${node.id}）`, {
        nodeId: node.id,
        attempt,
        received: typeof result,
      })
    }
    const sessionId = typeof result.sessionId === 'string' && result.sessionId !== '' ? result.sessionId : undefined
    if (result.error) {
      const code = typeof result.error.code === 'string' ? result.error.code : 'E_EXECUTOR_ERROR'
      if (code === 'E_CANCELLED' || code === 'CANCELLED') {
        throw new FlowError(ERROR_CODES.E_NODE_CANCELLED, result.error.message ?? '执行器返回 cancelled', { nodeId: node.id, attempt })
      }
      // 上游错误码透传（对齐 docs/05 A16/A20'：run.error.code 保留 SESSION_FAILED / OUTPUT_INVALID 一类上游码）
      throw new FlowError(code, result.error.message ?? '执行器返回错误', {
        nodeId: node.id,
        attempt,
        causeCode: code,
        ...(sessionId ? { sessionId } : {}),
        ...(typeof result.error.retryable === 'boolean' ? { retryable: result.error.retryable } : {}),
      })
    }
    const stopReason = typeof result.stopReason === 'string' ? result.stopReason : 'completed'
    if (stopReason === 'cancelled') {
      throw new FlowError(ERROR_CODES.E_NODE_CANCELLED, `执行器 stopReason=cancelled（节点 ${node.id}）`, { nodeId: node.id, attempt })
    }
    if (stopReason === 'timeout') {
      throw new FlowError(ERROR_CODES.E_NODE_TIMEOUT, `执行器 stopReason=timeout（节点 ${node.id}）`, { nodeId: node.id, attempt })
    }
    if (stopReason !== 'completed') {
      throw new FlowError(ERROR_CODES.E_NODE_FAILED, `执行器 stopReason=${stopReason}（节点 ${node.id}）`, {
        nodeId: node.id,
        attempt,
        stopReason,
        causeCode: stopReason === 'max-steps' ? 'E_MAX_STEPS' : `E_STOP_REASON_${stopReason.toUpperCase()}`,
      })
    }
    // M1/T3（§18-D3）：`structured ?? output ?? {}` 两级语义退役——统一走四级抽取阶梯
    // （structured → fenced-json → sentinel → text；text 仅节点显式声明）。失败 fail-closed：
    // 不猜、不静默降级，details 带 {stage, reason}（供重试修复提示与审计）。
    // A1 线 F-7（2026-12-03，台账 §8.22）：details 追加原文末尾预览 preview（≤200 字符）与纠正提示 hint；
    // 只增不改判定（E_OUTPUT_TOO_LARGE 不带预览——超限不是"看不懂"，是"太大"）。
    const extracted = extractOutput(
      { structured: result.structured, output: result.output, stopReason },
      node,
      { maxBytes: this._maxResultBytesFor(node) },
    )
    if (!extracted.ok) {
      const diagnostics =
        extracted.preview !== undefined
          ? { preview: extracted.preview, outputChars: extracted.outputChars, outputBytes: extracted.outputBytes, hint: extracted.hint }
          : extracted.hint !== undefined
            ? { hint: extracted.hint }
            : {}
      const details = {
        nodeId: node.id,
        attempt,
        stage: extracted.stage,
        reason: extracted.reason,
        ...(extracted.bytes !== undefined ? { bytes: extracted.bytes, maxBytes: extracted.maxBytes } : {}),
        ...diagnostics,
      }
      if (extracted.reason === 'E_OUTPUT_TOO_LARGE') {
        flowError(
          ERROR_CODES.E_OUTPUT_TOO_LARGE,
          `节点 ${node.id} 输出超过 maxBytes=${extracted.maxBytes}（stage=${extracted.stage}，不静默截断）`,
          details,
        )
      }
      flowError(
        ERROR_CODES.E_OUTPUT_INVALID,
        `节点 ${node.id} 输出抽取失败（stage=${extracted.stage}, reason=${extracted.reason}）${extracted.hint ? `。提示：${extracted.hint}` : ''}${extracted.preview !== undefined ? `。原文末尾预览（${extracted.outputChars} 字符）：${JSON.stringify(extracted.preview)}` : ''}`,
        details,
      )
    }
    return { raw: extracted.value, sessionId, stopReason, meta: result.meta }
  }

  /**
   * 抽取 maxBytes：节点级 `config.output.maxBytes` / `config.maxResultBytes` 覆盖引擎 options.maxResultBytes。
   * @param {any} node
   * @returns {number}
   */
  _maxResultBytesFor(node) {
    const config = node?.config ?? {}
    for (const candidate of [config.maxResultBytes, config.output?.maxBytes]) {
      if (typeof candidate === 'number' && Number.isFinite(candidate) && candidate > 0) return Math.trunc(candidate)
    }
    return this.maxResultBytes
  }

  // ================= URE/T-U04：artifact 落盘（写侧）与按引用读取（读侧）—— 仅 dag 面 =================

  /**
   * URE/T-U04（`16` U-R07/U-R07a、UB-14；`18` §4；`20` AI-17·AI-19）：超阈值输出落盘为 artifact。
   *
   * 写序（fail-closed，任何一步失败都不回退为内联）：
   *  0. `T = 0` 关闭 / 取消锚点之后（结果将被 T-U17 settle 复查丢弃）→ 不落盘；
   *  1. `JSON.stringify(raw)` 的 UTF-8 字节数 ≤ `T` → 不落盘（与 extract.js `sized()` 同口径）；
   *  2. 无可用 artifactStore / `store.write` 抛错 → `E_ARTIFACT_STORE_UNAVAILABLE`；
   *  3. 存储回执 `resolvedPath` 须恰以引擎派生的 `declaredPath` 结尾 → 否则记 `tool/rejected` + `E_PATH_OUT_OF_SCOPE`
   *     （路径只由引擎派生：节点/存储都不得自选，UB-14）；
   *  4. 记 `artifact/written`（引用；`nodeAttempt` 而非顶层 `attempt`——节点级 attempt 跨节点会回退，
   *     顶层 attempt 受 `validateLedgerPathOrder` 规则③非降约束）→ 节点 raw 置换为「引用 + 摘要」。
   *
   * 账本不记内容（记 sha256/bytes/双路径），下游按引用 `readArtifact()` 取回并校验哈希（AC-FR-U05-1）。
   * @param {any} c
   * @param {any} node
   * @param {number} attempt
   * @param {any} state
   * @param {{ raw: any, sessionId?: string | null }} normalized
   */
  async _offloadArtifact(c, node, attempt, state, normalized) {
    const threshold = this.artifactThresholdBytes
    if (threshold <= 0 || c.cancelId !== null) return
    const raw = normalized.raw
    if (raw === undefined || raw === null) return
    let serialized
    try {
      serialized = JSON.stringify(raw)
    } catch {
      return // 不可序列化的输出留给下游 jsonSafe fail-closed，不在这里改判
    }
    if (serialized === undefined) return
    const bytes = utf8ByteLengthOf(serialized)
    if (bytes <= threshold) return
    const store = c.artifactStore
    if (store === null || store === undefined || typeof store.write !== 'function') {
      throw new FlowError(
        ERROR_CODES.E_ARTIFACT_STORE_UNAVAILABLE,
        `节点 ${node.id} 的输出 ${bytes} 字节超过 artifact 落盘阈值 ${threshold}，但本次 run 未注入可用的 artifactStore（fail-closed，不回退为内联）`,
        { nodeId: node.id, attempt, bytes, thresholdBytes: threshold },
      )
    }
    const declaredPath = deriveArtifactPath({ runId: c.runId, planPath: c.runPath, nodeId: node.id, attempt })
    const idDigest = sha256Hex(canonicalJson({ runId: c.runId, nodeId: node.id, attempt, declaredPath }))
    const artifactId = `${ARTIFACT_ID_PREFIX}${idDigest.slice(SHA256_PREFIX.length, SHA256_PREFIX.length + 32)}`
    const sha256 = sha256Hex(serialized)
    const sessionId =
      typeof normalized.sessionId === 'string' && normalized.sessionId !== '' ? normalized.sessionId : (state?.sessionId ?? null)
    let receipt
    try {
      receipt = await store.write({ runId: c.runId, path: c.runPath, nodeId: node.id, attempt, artifactId, declaredPath, sha256, bytes, data: serialized })
    } catch (err) {
      throw new FlowError(
        ERROR_CODES.E_ARTIFACT_STORE_UNAVAILABLE,
        `节点 ${node.id} 的 artifact 写入失败：${err instanceof Error ? err.message : String(err)}`,
        { nodeId: node.id, attempt, declaredPath, bytes, causeCode: typeof err?.code === 'string' ? err.code : null },
      )
    }
    const resolvedPath = isPlainObject(receipt) && typeof receipt.resolvedPath === 'string' ? receipt.resolvedPath : ''
    if (!endsWithDeclaredPath(resolvedPath, declaredPath)) {
      this._record(
        c,
        JOURNAL_EVENT.TOOL_REJECTED,
        { tool: 'artifact.write', callerPath: c.runPath, reason: ERROR_CODES.E_PATH_OUT_OF_SCOPE, nodeId: node.id, nodeAttempt: attempt, declaredPath, resolvedPath },
        node.id,
        { attempt },
      )
      throw new FlowError(
        ERROR_CODES.E_PATH_OUT_OF_SCOPE,
        `节点 ${node.id} 的 artifact 解析路径越界：存储回执 ${JSON.stringify(resolvedPath)} 不以引擎派生路径 ${JSON.stringify(declaredPath)} 结尾`,
        { nodeId: node.id, attempt, declaredPath, resolvedPath, artifactId },
      )
    }
    // 写存储期间收到取消：结果将被 T-U17 settle 复查丢弃 → 不落 artifact/written（存储侧文件成孤儿，见 README 残留）。
    if (c.cancelId !== null) return
    const record = {
      path: c.runPath,
      declaredPath,
      resolvedPath,
      sha256,
      bytes,
      storageRoot: isPlainObject(receipt) && typeof receipt.storageRoot === 'string' ? receipt.storageRoot : null,
      artifactId,
      producerPath: c.runPath,
      producerSessionId: sessionId,
      nodeId: node.id,
      nodeAttempt: attempt,
    }
    this._record(c, JOURNAL_EVENT.ARTIFACT_WRITTEN, record, node.id, { attempt })
    c.artifacts.set(artifactId, record)
    // 节点输出置换：引用（不暴露 resolvedPath）+ 摘要；完整内容只经 readArtifact() 按引用读取。
    normalized.raw = {
      artifact: { artifactId, runId: c.runId, declaredPath, producerPath: c.runPath, nodeId: node.id, nodeAttempt: attempt, sha256, bytes },
      summary: summarizeArtifactValue(raw, serialized),
    }
  }

  /**
   * URE/T-U04（AC-FR-U05-1..3；`20` AI-19）：按引用读取 artifact（读授权 = 同 run ∧ artifact 在调用方自己 path 前缀下）。
   *
   * - 仅**活跃 dag run**（上下文仍在 `artifactLeads`；账本开启中——`artifact/read` 是锚点类事件，须落账）。
   *   run 已收口后的内容读取不在 P0 内核范围（见 README 残留）。
   * - 每次读取（放行或拒绝）都先记 `artifact/read`；拒绝再记 `tool/rejected` 并抛对应错误码
   *   （越权一律 `E_PATH_ESCAPE`，details 带 `attemptedPath / allowedPrefix`；不存在 = `E_ARTIFACT_NOT_FOUND`）。
   * - 内容完整性：重新计算 sha256，与账本不符 → `E_ARTIFACT_CORRUPT`。
   * - 信任边界：`callerPath` 由宿主侧从会话归属索引派生，**不得取自模型参数**。
   * @param {string} runId
   * @param {string | { artifactId?: unknown, runId?: unknown, declaredPath?: unknown }} ref 引用（id 字符串，或带可选 runId/declaredPath 的对象）
   * @param {{ callerPath?: unknown }} options
   * @returns {Promise<{ artifactId: string, runId: string, declaredPath: string, producerPath: string, nodeId: string, nodeAttempt: number, sha256: string, bytes: number, value: any }>}
   */
  async readArtifact(runId, ref, options = {}) {
    const c = this.artifactLeads.get(runId)
    if (!c || c.engineFace !== 'dag') {
      throw new FlowError(ERROR_CODES.E_RUN_INVALID_STATE, `run ${runId} 不是本引擎的活跃 dag run，无法按引用读取 artifact`, {
        runId,
        reason: 'RUN_NOT_ACTIVE',
      })
    }
    const callerPath = options.callerPath
    const refId = typeof ref === 'string' ? ref : isPlainObject(ref) && typeof ref.artifactId === 'string' ? ref.artifactId : null
    const record = refId !== null && refId !== '' ? (c.artifacts.get(refId) ?? null) : null
    const decision = decideArtifactRead({ runId, ref, record, callerPath })
    const callerText = typeof callerPath === 'string' ? callerPath : null
    this._record(
      c,
      JOURNAL_EVENT.ARTIFACT_READ,
      {
        artifactId: refId,
        callerPath: callerText,
        allowed: decision.allowed,
        reason: decision.reason,
        ...(decision.record ? { producerPath: decision.record.producerPath, nodeId: decision.record.nodeId } : {}),
      },
      undefined,
      {},
    )
    if (!decision.allowed) {
      this._record(
        c,
        JOURNAL_EVENT.TOOL_REJECTED,
        { tool: 'artifact.read', callerPath: callerText, reason: decision.code, artifactId: refId, detail: decision.reason },
        undefined,
        {},
      )
      throw new FlowError(
        decision.code,
        `artifact 读取被拒（${decision.reason}）：artifactId=${JSON.stringify(refId)}，callerPath=${JSON.stringify(callerText)}`,
        decision.details,
      )
    }
    const ledger = /** @type {Record<string, any>} */ (decision.record)
    const store = c.artifactStore
    if (store === null || store === undefined || typeof store.read !== 'function') {
      throw new FlowError(ERROR_CODES.E_ARTIFACT_STORE_UNAVAILABLE, `run ${runId} 未注入可用的 artifactStore，无法读取 artifact ${ledger.artifactId}`, {
        runId,
        artifactId: ledger.artifactId,
      })
    }
    let data
    try {
      data = await store.read({
        runId,
        artifactId: ledger.artifactId,
        declaredPath: ledger.declaredPath,
        nodeId: ledger.nodeId,
        nodeAttempt: ledger.nodeAttempt,
        resolvedPath: ledger.resolvedPath,
      })
    } catch (err) {
      throw new FlowError(
        ERROR_CODES.E_ARTIFACT_STORE_UNAVAILABLE,
        `artifact ${ledger.artifactId} 读取失败：${err instanceof Error ? err.message : String(err)}`,
        { runId, artifactId: ledger.artifactId, declaredPath: ledger.declaredPath, causeCode: typeof err?.code === 'string' ? err.code : null },
      )
    }
    if (data === null || data === undefined) {
      throw new FlowError(ERROR_CODES.E_ARTIFACT_NOT_FOUND, `artifact ${ledger.artifactId} 在存储中不存在（账本有引用、内容缺失）`, {
        runId,
        artifactId: ledger.artifactId,
        declaredPath: ledger.declaredPath,
      })
    }
    const text = typeof data === 'string' ? data : bytesToUtf8(data)
    const actual = sha256Hex(text)
    if (actual !== ledger.sha256) {
      throw new FlowError(ERROR_CODES.E_ARTIFACT_CORRUPT, `artifact ${ledger.artifactId} 内容哈希不符（期望 ${ledger.sha256}，实际 ${actual}）`, {
        runId,
        artifactId: ledger.artifactId,
        expected: ledger.sha256,
        actual,
      })
    }
    let value
    try {
      value = JSON.parse(text)
    } catch (err) {
      throw new FlowError(ERROR_CODES.E_ARTIFACT_CORRUPT, `artifact ${ledger.artifactId} 不是合法 JSON：${err instanceof Error ? err.message : String(err)}`, {
        runId,
        artifactId: ledger.artifactId,
      })
    }
    return {
      artifactId: ledger.artifactId,
      runId,
      declaredPath: ledger.declaredPath,
      producerPath: ledger.producerPath,
      nodeId: ledger.nodeId,
      nodeAttempt: ledger.nodeAttempt,
      sha256: actual,
      bytes: utf8ByteLengthOf(text),
      value,
    }
  }

  /** 原生节点执行。 */
  _invokeNative(c, node, input) {
    switch (node.type) {
      case 'start':
        return { raw: { variables: cloneJson(c.variables) }, stopReason: 'completed' }
      case 'code': {
        const scope = this._scope(c, { input })
        if (node.config.expr !== undefined) {
          return { raw: { result: evalExpr(node.config.expr, scope) }, stopReason: 'completed' }
        }
        const args = (node.config.fn?.args ?? []).map((/** @type {unknown} */ item) => evalExpr(item, scope))
        return { raw: { result: callBuiltinFn(node.config.fn.name, args) }, stopReason: 'completed' }
      }
      case 'condition': {
        const result = evalCondition(node.config.test, this._scope(c, { input }))
        return { raw: { result }, stopReason: 'completed' }
      }
      case 'join':
        return { raw: { joined: input }, stopReason: 'completed' }
      case 'end': {
        const raw =
          node.config.value !== undefined
            ? { result: evalExpr(node.config.value, this._scope(c, { input })) }
            : { variables: cloneJson(c.variables) }
        c.endResults.push({ nodeId: node.id, result: raw.result === undefined ? null : jsonSafe(raw.result, 'end 结果') })
        return { raw, stopReason: 'completed' }
      }
      default:
        flowError(ERROR_CODES.E_NODE_UNSUPPORTED, `节点类型 "${node.type}" 无原生执行器`, { nodeId: node.id, type: node.type })
    }
  }

  // ================= 节点生命周期 =================

  _skipNode(c, nodeId) {
    const state = c.nodeStates.get(nodeId)
    if (!state || state.status !== NODE_STATUS.PENDING) return
    const node = c.graph.nodeById.get(nodeId)
    const incoming = c.graph.inEdges.get(nodeId) ?? []
    const takenCount = incoming.filter((edge) => c.edgeStates.get(edgeKey(edge)) === EDGE_STATUS.TAKEN).length
    const reason = node.type === 'join' ? 'join_not_satisfied' : takenCount === 0 ? 'no_selected_edge' : 'skipped'
    state.status = NODE_STATUS.SKIPPED
    this._record(
      c,
      JOURNAL_EVENT.NODE_SETTLED,
      { nodeId, attempt: 0, status: 'skipped', reason, durationMs: 0 },
      nodeId,
    )
    for (const edge of c.graph.outEdges.get(nodeId) ?? []) {
      if (c.edgeStates.get(edgeKey(edge)) !== EDGE_STATUS.PENDING) continue
      // PR-04（D-14）：跳过节点不得定型 cycle 协议拥有的边——活跃域边界边（域内→域外）与该域回边
      // 保持 PENDING（迭代期间挂起；域静默后由 _cycleDrain/_exitRegion 统一处置）。
      const backRegion = edge.back === true ? this._regionOfBackEdge(c, edge) : null
      if (backRegion !== null && backRegion.status === 'active') continue
      if (backRegion === null && this._heldBoundaryEdge(c, nodeId, edge)) continue
      c.edgeStates.set(edgeKey(edge), EDGE_STATUS.NOT_TAKEN)
      this._record(
        c,
        JOURNAL_EVENT.EDGE_SELECTED,
        { from: edge.from, to: edge.to, selected: false, reason: 'node_skipped' },
        nodeId,
      )
    }
  }

  /**
   * PR-04（D-14）：回边 → 所属 cycle 域运行时视图（非回边 / 无环图恒 null）。
   * @param {any} c
   * @param {any} edge
   * @returns {any | null}
   */
  _regionOfBackEdge(c, edge) {
    if (c.cycleRegions === undefined || c.cycleRegions.length === 0) return null
    const key = edgeKey(edge)
    for (const region of c.cycleRegions) {
      if (region.backEdgeKey === key) return region
    }
    return null
  }

  /**
   * PR-04（D-14）：该边是否为「活跃域的边界边」（域内 → 域外；迭代期间挂起不求值）。
   * @param {any} c
   * @param {string} nodeId
   * @param {any} edge
   * @returns {boolean}
   */
  _heldBoundaryEdge(c, nodeId, edge) {
    if (c.cycleRegions === undefined || c.cycleRegions.length === 0) return false
    const key = edgeKey(edge)
    for (const region of c.cycleRegions) {
      if (region.status !== 'active') continue
      if (region.boundaryEdgeKeys.has(key) && region.nodes.has(nodeId)) return true
    }
    return false
  }

  /**
   * 解析节点出边（when 求值失败 → expr/error 软失败 + 视为未选中，不崩溃）。
   * PR-04（D-14）：
   * - 回边（back:true）先走 D6 门限判定（traversals ≥ maxTraversals → 不选中 reason:'traversal-cap'），
   *   再按既有 when 软失败路径求值；选中 → reason:'loop'，条件不成立 → reason:'condition'；
   *   相位决定登记进 region.pendingDecision（域静默后 _cycleDrain 消费）。
   * - 边界边（活跃域的域内→域外出边）迭代期间挂起 PENDING 不求值（出口轮由 _exitRegion 统一求值）。
   * - E_EDGE_NO_MATCH 只对「已求值出边」统计：存在挂起边界边时不触发（出口轮边界求值照常触发）。
   * @param {any} node
   * @param {unknown} rawOutput
   * @param {any} input
   */
  _resolveOutEdges(c, node, rawOutput, input) {
    const outgoing = c.graph.outEdges.get(node.id) ?? []
    if (outgoing.length === 0) return
    // order.attempt：边求值发生在该节点本次 attempt 的终态之后（cls=6 > cls=4，同 attempt 排在其后）
    const edgeAttempt = c.nodeStates.get(node.id)?.attempts ?? 0
    const scope = this._scope(c, { result: rawOutput, input })
    let selectedCount = 0
    let heldCount = 0
    for (const edge of outgoing) {
      const backRegion = edge.back === true ? this._regionOfBackEdge(c, edge) : null
      // PR-04（D-14）：活跃域的边界边（域内 → 域外）迭代期间挂起——不在此处求值；
      // 出口轮由 _exitRegion 用源节点终态统一求值（含 reason:'node_skipped' 分支）。
      if (backRegion === null && this._heldBoundaryEdge(c, node.id, edge)) {
        heldCount += 1
        continue
      }
      let selected = true
      let reason
      if (edge.when !== undefined) {
        // PR-04（D-14）D6 判定顺序：门限在 when 之前——已走次数 ≥ maxTraversals 直接不选中（traversal-cap），
        // 不再求值 when；门限未到才走既有 when 求值（含软失败路径，语义不变）。
        const gated = backRegion !== null && backRegion.traversals >= backRegion.backEdge.maxTraversals
        if (gated) {
          selected = false
          reason = 'traversal-cap'
        } else {
          try {
            selected = evalCondition(edge.when, scope)
          } catch (err) {
            if (err instanceof SimulatedCrash) throw err
            const info = normalizeError(err)
            this._record(
              c,
              JOURNAL_EVENT.EXPR_ERROR,
              { nodeId: node.id, edge: { from: edge.from, to: edge.to }, expr: edge.when, reason: info.message, error: info },
              node.id,
              { attempt: edgeAttempt || 0 },
            )
            c.softFailures.push({ nodeId: node.id, kind: 'expr_error', message: info.message })
            selected = false
          }
        }
      } else if (backRegion !== null && backRegion.traversals >= backRegion.backEdge.maxTraversals) {
        // 无 when 的回边同样先走门限（D6：门限判定先于条件求值）。
        selected = false
        reason = 'traversal-cap'
      }
      if (backRegion !== null && reason === undefined) reason = selected ? 'loop' : 'condition'
      if (backRegion !== null) backRegion.pendingDecision = { selected, reason }
      if (selected) selectedCount += 1
      c.edgeStates.set(edgeKey(edge), selected ? EDGE_STATUS.TAKEN : EDGE_STATUS.NOT_TAKEN)
      this._record(
        c,
        JOURNAL_EVENT.EDGE_SELECTED,
        {
          from: edge.from,
          to: edge.to,
          selected,
          ...(reason !== undefined ? { reason } : {}),
          ...(edge.when !== undefined ? { when: edge.when } : {}),
          // PR-04 P2-②（设计 §2.4/§3.6）：回边带 traversal 序号（1-based，= 求值时 traversals+1——
          // selected:true 即为即将开启的第 k 次遍历，k ≤ maxTraversals；selected:false 即被拒的第 k 次）。
          // 非回边不带（M1 事件形状零变化）；resume 相位重建不消费该字段。
          ...(backRegion !== null ? { traversal: backRegion.traversals + 1 } : {}),
        },
        node.id,
        { attempt: edgeAttempt || 0 },
      )
    }
    if (selectedCount === 0 && heldCount === 0 && (c.flow.defaults?.onNoMatch ?? 'fail') === 'fail') {
      flowError(
        ERROR_CODES.E_EDGE_NO_MATCH,
        `节点 ${node.id} 的所有出边 when 均不成立（defaults.onNoMatch=fail）`,
        { nodeId: node.id, edges: outgoing.map((edge) => ({ from: edge.from, to: edge.to })) },
      )
    }
  }

  // ================= PR-04（D-14）：cycle 域协议（域静默 → 重臂 / 出口） =================

  /**
   * 活跃域协议持有的边键集合（回边 + 边界边）——`computeResolution` 的跳过级联模拟层
   * 不得把这些边置 not_taken（模拟里保持 PENDING → 下游既不就绪也不跳过，求值归域出口协议）。
   * @param {any} c
   * @returns {Set<string>}
   */
  _heldCycleEdgeKeys(c) {
    /** @type {Set<string>} */
    const held = new Set()
    if (!Array.isArray(c.cycleRegions)) return held
    for (const region of c.cycleRegions) {
      if (region.status !== 'active') continue
      held.add(region.backEdgeKey)
      for (const key of region.boundaryEdgeKeys) held.add(key)
    }
    return held
  }

  /**
   * 域静默判定：域内全部节点终态（succeeded / failed / skipped），无运行/等待中节点。
   * @param {any} c
   * @param {any} region
   * @returns {boolean}
   */
  _regionIsQuiet(c, region) {
    for (const nodeId of region.nodeIds) {
      const state = c.nodeStates.get(nodeId)
      if (
        !state ||
        (state.status !== NODE_STATUS.SUCCEEDED &&
          state.status !== NODE_STATUS.FAILED &&
          state.status !== NODE_STATUS.SKIPPED)
      ) {
        return false
      }
    }
    return true
  }

  /**
   * cycle 域静默结算（主循环每步调用；返回 true = 发生了重臂/出口，调用方应 `continue` 重算解析）。
   *
   * - 回边相位决定 selected=true 且未到门限 → `_rearmRegion`（epoch bump + 域内节点重臂 pending
   *   + 域内边重置 pending；回边/entry 域外入边保持终态 → entry 立即就绪）；
   * - 否则（selected=false / 门限已耗尽 / 无相位决定）→ `_exitRegion`（求值全部挂起边界边 + 回边收口）。
   * - 重臂前检查取消/超帽（abort 优先：不再起新一轮，由主循环统一收口）。
   * - 无环图（cycleRegions 为空）恒 false——M1 路径零变化。
   *
   * @param {any} c
   * @returns {boolean}
   */
  _cycleDrain(c) {
    if (!Array.isArray(c.cycleRegions) || c.cycleRegions.length === 0) return false
    let acted = false
    for (const region of c.cycleRegions) {
      if (region.status !== 'active') continue
      if (!this._regionIsQuiet(c, region)) continue
      const decision = region.pendingDecision
      const capReached = region.traversals >= region.backEdge.maxTraversals
      if (decision !== null && decision.selected === true && !capReached) {
        if (c.signal.aborted || c.wallClockExceeded) {
          // 取消/超帽优先：既不重臂也不出口（region 留 active、决定清空），由主循环统一收口。
          region.pendingDecision = null
          continue
        }
        this._rearmRegion(c, region)
        region.pendingDecision = null
        acted = true
        continue
      }
      // 出口：selected=false（reason 透传 condition/traversal-cap）/ 无相位决定（跳过或失败轮）。
      this._exitRegion(c, region, decision, capReached)
      region.pendingDecision = null
      acted = true
    }
    return acted
  }

  /**
   * 重臂（设计 §3.2/§3.3）：严格发生在域静默点（等价域级 join 屏障，跨轮无交错）。
   * epoch bump 保证全序「本轮一切 < cycle/rearm < 下轮一切」（cycle/rearm 以 (epoch+1, rank 0)
   * 落账，本轮全部事件 epoch=e 先行；attempt 不动——重跑自然 attempt+1，session label 区分轮次）。
   * @param {any} c
   * @param {any} region
   */
  _rearmRegion(c, region) {
    region.traversals += 1
    region.iteration += 1
    c.epoch += 1
    for (const nodeId of region.nodeIds) {
      const state = c.nodeStates.get(nodeId)
      if (!state) continue
      state.status = NODE_STATUS.PENDING
      state.output = null
      state.outputs = {}
      state.error = null
      state.adopted = false
    }
    for (const edge of region.innerEdges) {
      // 域内非回边边重置 pending；回边与 entry 的域外入边保持最新终态（entry 因此立即就绪）。
      c.edgeStates.set(edgeKey(edge), EDGE_STATUS.PENDING)
    }
    this._record(
      c,
      JOURNAL_EVENT.CYCLE_REARM,
      {
        regionId: region.regionId,
        iteration: region.iteration + 1,
        traversals: region.traversals,
        reArmed: [...region.nodeIds],
        edgesReset: region.innerEdges.map((/** @type {any} */ edge) => ({ from: edge.from, to: edge.to })),
      },
      undefined,
      // P2-③：attempt=1 与 T-U31 计划级事件（plan/opened、plan/closed）归一（_withAuditFields 缺省 1）；
      // 草案 §2.3 表的 attempt:0 未采纳——order 元组 (epoch,rank='',1,cls=0) 与计划级事件族一致。
      { attempt: 1 },
    )
  }

  /**
   * 出口（设计 §3.2/§3.3）：bump epoch + 记 `cycle/exit`；逐条求值全部挂起边界边
   * （用各源节点最终 output；最终轮被 skip/fail 的源节点其边界边置 not_taken）；
   * 回边若仍 pending（判定源被跳过等）一并收口 not_taken，保证边表全终态。
   *
   * 出口 reason 闭集：`'condition' | 'traversal-cap' | 'skipped' | 'failed'`
   * （设计 §3.3 两值 condition/traversal-cap 为主路径；skipped/failed 覆盖
   * 「回边判定源在本轮被跳过/失败、回边从未求值」的防御性收口）。
   *
   * @param {any} c
   * @param {any} region
   * @param {{ selected: boolean, reason?: string } | null} decision
   * @param {boolean} capReached
   */
  _exitRegion(c, region, decision, capReached) {
    region.status = 'exited'
    region.iteration += 1
    let reason
    if (decision !== null && decision.selected === true && capReached) {
      // 门限后到（正常路径已在 _resolveOutEdges 门限判定处置；防御性兜底）。
      reason = 'traversal-cap'
    } else if (decision !== null && typeof decision.reason === 'string') {
      reason = decision.reason
    } else {
      const failed = region.nodeIds.some((id) => c.nodeStates.get(id)?.status === NODE_STATUS.FAILED)
      reason = failed ? 'failed' : 'skipped'
    }
    region.exitReason = reason
    c.epoch += 1
    this._record(
      c,
      JOURNAL_EVENT.CYCLE_EXIT,
      { regionId: region.regionId, iterations: region.iteration, traversals: region.traversals, reason },
      undefined,
      // P2-③：同 cycle/rearm——attempt=1 与计划级事件族归一（草案 §2.3 的 attempt:0 未采纳，见报告口径登记）。
      { attempt: 1 },
    )
    /** @type {Set<string>} */
    const boundarySources = new Set()
    for (const edge of region.boundaryEdges) {
      const key = edgeKey(edge)
      if (c.edgeStates.get(key) !== EDGE_STATUS.PENDING) continue
      const source = c.nodeStates.get(edge.from)
      if (!source) continue
      boundarySources.add(edge.from)
      const sourceSucceeded = source.status === NODE_STATUS.SUCCEEDED
      let selected = false
      let edgeReason = sourceSucceeded ? 'region-exit' : 'node_skipped'
      if (sourceSucceeded) {
        const sourceNode = c.graph.nodeById.get(edge.from)
        const isGateSource = sourceNode?.type === 'human_gate'
        if (isGateSource) {
          // gate 源：路由即决定——出边唯一选中（routeTo）；边界边仅在「路由目标就是它」时 taken。
          selected = !(c.graph.outEdges.get(edge.from) ?? []).some(
            (/** @type {any} */ other) => edgeKey(other) !== key && c.edgeStates.get(edgeKey(other)) === EDGE_STATUS.TAKEN,
          )
          edgeReason = 'region-exit'
        } else if (edge.when !== undefined) {
          try {
            selected = evalCondition(edge.when, this._scope(c, { result: source.output, input: source.input ?? null }))
          } catch (err) {
            if (err instanceof SimulatedCrash) throw err
            const info = normalizeError(err)
            this._record(
              c,
              JOURNAL_EVENT.EXPR_ERROR,
              { nodeId: edge.from, edge: { from: edge.from, to: edge.to }, expr: edge.when, reason: info.message, error: info },
              edge.from,
              { attempt: source.attempts || 1 },
            )
            c.softFailures.push({ nodeId: edge.from, kind: 'expr_error', message: info.message })
            selected = false
          }
        } else {
          selected = true
        }
      }
      c.edgeStates.set(key, selected ? EDGE_STATUS.TAKEN : EDGE_STATUS.NOT_TAKEN)
      this._record(
        c,
        JOURNAL_EVENT.EDGE_SELECTED,
        {
          from: edge.from,
          to: edge.to,
          selected,
          reason: edgeReason,
          ...(edge.when !== undefined ? { when: edge.when } : {}),
        },
        edge.from,
        { attempt: source.attempts || 1 },
      )
    }
    // 出口轮 onNoMatch 检查（设计 §3.4：成功源的「全部出边均未选中」照常触发）。
    if ((c.flow.defaults?.onNoMatch ?? 'fail') === 'fail') {
      for (const sourceId of boundarySources) {
        const state = c.nodeStates.get(sourceId)
        if (!state || state.status !== NODE_STATUS.SUCCEEDED) continue
        const outgoing = c.graph.outEdges.get(sourceId) ?? []
        if (outgoing.length === 0) continue
        const anyTaken = outgoing.some((/** @type {any} */ edge) => c.edgeStates.get(edgeKey(edge)) === EDGE_STATUS.TAKEN)
        const anyPending = outgoing.some((/** @type {any} */ edge) => c.edgeStates.get(edgeKey(edge)) === EDGE_STATUS.PENDING)
        if (!anyTaken && !anyPending) {
          flowError(
            ERROR_CODES.E_EDGE_NO_MATCH,
            `节点 ${sourceId} 的所有出边（含出口轮边界边）when 均不成立（defaults.onNoMatch=fail）`,
            { nodeId: sourceId, edges: outgoing.map((/** @type {any} */ edge) => ({ from: edge.from, to: edge.to })) },
          )
        }
      }
    }
    // 回边终收口：判定源被跳过等场景下回边仍 pending → not_taken（边表全终态，fold 一致）。
    // （返工第 2 轮·P2-② 定案）原「回边终收口（pending → not_taken，reason='region-exited'）」
    // 分支已删——在当前预封设计下**恒不可达**：`initialEdgeStates`（D-14：回边种子=taken，
    // 第 1 轮 entry 就绪=回边视为已走）使回边自 run 起点即非 PENDING；`innerEdges` 分类
    // 显式排除回边（scheduler.js L314-316），重臂重置也不产生 PENDING；判定源每次提交由
    // `_resolveOutEdges` 覆盖写 TAKEN/NOT_TAKEN。审计真值由 cycle 事件承载：判定源被跳过时
    // 回边零事件 + `cycle/exit{reason:'skipped', traversals:0}`（tc5 [P2-①/skipped] 锁形状、
    // tc6 [P2-②/回边预封口径] 锁读面与 fold 一致性）。保留死分支会在 resume 重放语义上
    // 许诺一条永远写不出的事件，与「事件=事实」纪律相悖，故删除并在此登记。
  }

  /**
   * resume 重建（设计 §3.3）：从 journal 事件回填 cycle 域运行时——
   * - `traversals` = `cycle/rearm` 载荷最新值（无 rearm 时 0）；
   * - `status` = 出现 `cycle/exit` → 'exited'（其余 'active'）；
   * - `pendingDecision` = 最后一条回边 `edge/selected`（且晚于最后一条 cycle 事件）的相位
   *   ——「回边已选中未重臂」崩溃窗口由此恢复：域静默后 drain 补重臂，确定性保持。
   * - **帧隔离（复核 P1-1）**：`regionId` 是帧内局部编号（classifyCycles 每帧 `cycle-0` 起），
   *   同一 run 的子计划帧（D8 声明子计划内环）与根帧各自独立编号。dag 面事件恒带 `payload.path`
   *   （`_withAuditFields`），子帧 path = `childPath(rootPath, node.id)` 与根路径严格不同——
   *   本扫描按 `payload.path === c.runPath` 过滤到**本帧**事件（与 `snapshotFromReplay` 根层
   *   隔离同口径），子帧 cycle 事件不再污染根 region。
   * @param {any} c
   * @param {Array<any>} entries journal 事件（物理序）
   */
  _rebuildCycleRuntime(c, entries) {
    if (!Array.isArray(c.cycleRegions) || c.cycleRegions.length === 0) return
    const framePath = typeof c.runPath === 'string' && c.runPath !== '' ? c.runPath : '/'
    for (const region of c.cycleRegions) {
      let lastCycleSeq = -1
      let exited = false
      let traversals = 0
      let iteration = 0
      let decision = null
      for (const entry of entries) {
        const payload = entry?.payload
        if (!payload || typeof payload.regionId !== 'string' || payload.regionId !== region.regionId) continue
        if (payload.path !== framePath) continue
        if (entry.event === JOURNAL_EVENT.CYCLE_REARM) {
          lastCycleSeq = entry.seq
          traversals = typeof payload.traversals === 'number' ? payload.traversals : traversals
          iteration = typeof payload.iteration === 'number' ? payload.iteration : iteration
        } else if (entry.event === JOURNAL_EVENT.CYCLE_EXIT) {
          lastCycleSeq = entry.seq
          exited = true
          if (typeof payload.iterations === 'number') iteration = payload.iterations
          region.exitReason = typeof payload.reason === 'string' ? payload.reason : region.exitReason
        }
      }
      if (exited) region.status = 'exited'
      region.traversals = traversals
      // 回边相位：最后一条「晚于最后 cycle 事件」的回边 edge/selected。
      for (const entry of entries) {
        if (entry.seq <= lastCycleSeq) continue
        if (entry.event !== JOURNAL_EVENT.EDGE_SELECTED) continue
        const payload = entry.payload
        if (
          payload &&
          payload.path === framePath &&
          payload.from === region.backEdge.from &&
          payload.to === region.backEdge.to
        ) {
          decision = { selected: payload.selected === true, ...(typeof payload.reason === 'string' ? { reason: payload.reason } : {}) }
        }
      }
      // iteration 语义（与活跃引擎同构）：region.iteration = 已完成的重臂数（每次 _rearmRegion 自 +1）；
      // rearm 载荷 iteration = 即将开始的轮号 = region.iteration + 1（重臂后）。因此活跃域重建 =
      // max(0, 最后一条 rearm 载荷 iteration − 1)；崩溃窗口（回边相位已落账、对应 cycle 事件未落账）
      // 无需补偿——重臂/出口载荷与未截断 run 逐字段一致（traversals 由 rearm 载荷直接给出；
      // pendingDecision 恢复 selected=true → 域静默后 drain 补写欠下的 cycle/rearm，顺序与全序不变量保持）。
      region.iteration = exited ? iteration : Math.max(0, iteration - 1)
      region.pendingDecision = decision
    }
  }

  /**
   * 节点失败落地（策略 stop / continue-null）。
   * @returns {Promise<void>}
   */
  async _settleNodeFailure(c, node, state, error, attempt, durationMs) {
    const policy = node.config?.onError ?? 'stop'
    state.status = NODE_STATUS.FAILED
    state.error = error
    state.output = null
    state.outputs = {}
    state.durationMs = durationMs
    this._record(
      c,
      JOURNAL_EVENT.NODE_SETTLED,
      {
        nodeId: node.id,
        attempt,
        status: 'failed',
        error,
        policy,
        durationMs,
        sessionId: state.sessionId ?? null,
      },
      node.id,
    )
    if (policy === 'continue-null') {
      c.softFailures.push({ nodeId: node.id, kind: 'node_failed', code: error.code, message: error.message })
      // 继续语义：出边按 null 结果求值（无 when 的边照常选中）
      this._resolveOutEdges(c, node, null, state.lastInput ?? {})
      return
    }
    throw new FlowError(error.code, error.message, { ...(error.details ?? {}), nodeId: node.id, policy })
  }

  /** 无 node/start 的失败（门禁/执行器缺失等前置失败）。 */
  _failNodeBeforeStart(c, node, state, error) {
    state.attempts += 1
    const durationMs = 0
    state.status = NODE_STATUS.FAILED
    state.error = error
    state.output = null
    state.outputs = {}
    this._record(
      c,
      JOURNAL_EVENT.NODE_SETTLED,
      { nodeId: node.id, attempt: state.attempts, status: 'failed', error, policy: node.config?.onError ?? 'stop', durationMs },
      node.id,
    )
    if ((node.config?.onError ?? 'stop') === 'continue-null') {
      c.softFailures.push({ nodeId: node.id, kind: 'node_failed', code: error.code, message: error.message })
      this._resolveOutEdges(c, node, null, state.lastInput ?? {})
      return
    }
    throw new FlowError(error.code, error.message, { ...(error.details ?? {}), nodeId: node.id })
  }

  /**
   * 崩溃恢复 adopt 探测（A24/A25；M1/T5 ADR-015 / §18-D4）：
   * 有 node/spawned（sessionId）且执行器实现 adopt() 时，尝试认领既有执行结果；
   * 只有输出通过 schema 门禁才记为成功（用结果而非假设判定）。
   *
   * adopt 未成立（探测异常 / 返回 null / 输出过不了抽取阶梯或 fullSchema）→ **不是 run 错误**：
   * 记 `node/adopt-skipped{nodeId, attempt, sessionId, reason}` 审计事件后返回 false，由重试策略回退重跑；
   * `reason` 为 ADR-015 闭集，其余异常码归 `E_ADOPT_UNREADABLE`（保守，不吞测试钩子 SimulatedCrash）。
   * @returns {Promise<boolean>} 是否成功 adopt
   */
  async _tryAdopt(c, node, executor, state, input) {
    if (!state.sessionId || typeof executor?.adopt !== 'function') return false
    const attempt = Math.max(1, state.attempts)
    /** adopt 软失败原因闭集（ADR-015；不新增 run 级错误码）。 */
    const ADOPT_SKIP_REASONS = new Set([
      'E_ADOPT_UNREADABLE',
      'E_ADOPT_STALE',
      'E_ADOPT_NOT_TERMINAL',
      'E_ADOPT_SCHEMA_MISMATCH',
      'E_ADOPT_NO_OUTPUT',
    ])
    /** 记 `node/adopt-skipped`（append-only 审计；读侧未知事件 fail-open，不改写重放状态）。 */
    const recordAdoptSkipped = (/** @type {string} */ reason) => {
      this._record(
        c,
        JOURNAL_EVENT.NODE_ADOPT_SKIPPED,
        { nodeId: node.id, attempt, sessionId: state.sessionId, reason },
        node.id,
      )
    }
    let adopted
    try {
      adopted = await executor.adopt({
        node: { id: node.id, type: node.type, title: node.title, config: node.config, io: node.io },
        sessionId: state.sessionId,
        attempt,
        input,
        ctx: {
          runId: c.runId,
          nodeId: node.id,
          clock: c.clock,
          journal: c.journal,
          executorContext: c.executorContext,
          variables: cloneJson(c.variables),
          nodeViews: this._nodeViews(c),
        },
      })
    } catch (err) {
      if (err instanceof SimulatedCrash) throw err
      const rawCode = typeof (/** @type {any} */ (err))?.code === 'string' ? /** @type {any} */ (err).code : ''
      const reason = ADOPT_SKIP_REASONS.has(rawCode) ? rawCode : 'E_ADOPT_UNREADABLE'
      this.log(`adopt(${node.id}) 探测失败，按未认领处理（${reason}）：${/** @type {Error} */ (err)?.message}`)
      recordAdoptSkipped(reason)
      return false
    }
    // URE/T-U17（仅 dag 面）：adopt 探测期间 run 被取消 → 认领结果不应用（取消锚点后 adopt 不是合法动作）。
    if (c.engineFace === 'dag') assertRunActive(c, 'adopt', { node, attempt })
    if (!adopted) {
      // ADR-015 允许 adopt 返回 null（无法认领）→ 审计为无输出，回退重跑。
      this.log(`adopt(${node.id}) 无返回结果，按未认领处理（E_ADOPT_NO_OUTPUT）`)
      recordAdoptSkipped('E_ADOPT_NO_OUTPUT')
      return false
    }
    let normalized
    let raw
    try {
      // 抽取阶梯复用 T3 唯一实现（ADR-007 / §18-D3）：执行器只回传原始 output/structured。
      normalized = this._normalizeExecutorResult(adopted, node, attempt)
      raw = jsonSafe(normalized.raw, `节点 ${node.id} adopt 输出`)
    } catch (err) {
      if (err instanceof SimulatedCrash) throw err
      this.log(`adopt(${node.id}) 输出归一化/抽取失败，放弃认领（E_ADOPT_SCHEMA_MISMATCH）：${/** @type {Error} */ (err)?.message}`)
      recordAdoptSkipped('E_ADOPT_SCHEMA_MISMATCH')
      return false
    }
    if (node.config?.outputSchema) {
      const check = validateJsonSchema(node.config.outputSchema, raw, '$')
      if (!check.valid) {
        this.log(`adopt(${node.id}) 输出未通过 schema，放弃认领（E_ADOPT_SCHEMA_MISMATCH）`)
        recordAdoptSkipped('E_ADOPT_SCHEMA_MISMATCH')
        return false
      }
    }
    // 输出映射 / 变量写入求值失败同样按"未认领"处理（ADR-015：adopt 失败不是 run 错误；重跑可能产出不同输出而成功）。
    let outputs
    let varWrites
    try {
      outputs = this._resolveOutputs(c, node, raw, input)
      varWrites = this._resolveVarWrites(c, node, raw)
    } catch (err) {
      if (err instanceof SimulatedCrash) throw err
      this.log(`adopt(${node.id}) 输出映射/变量求值失败，放弃认领（E_ADOPT_SCHEMA_MISMATCH）：${/** @type {Error} */ (err)?.message}`)
      recordAdoptSkipped('E_ADOPT_SCHEMA_MISMATCH')
      return false
    }
    // URE/T-U18（仅 dag 面、session 节点）：认领的输出必须「已验」——账本无该 `(nodeId, attempt)` 的 `verify/result{pass}`
    // 时先补验（崩溃在「输出之后、verify 之前」不得跳过验证）。补验未通过 / 验证执行器缺失 → 按未认领处理
    // （ADR-015：adopt 失败不是 run 错误；回退重跑可能重新验证成功）；取消与账本写失败原样上抛（fail-closed）。
    if (c.engineFace === 'dag' && node.type === 'session' && !hasVerifyPass(c.entryLog, node.id, attempt)) {
      const verify = this._resolveVerifyPlan(c, node)
      if (!verify.ok || !verify.plan) {
        this.log(`adopt(${node.id}) 认领前无法补验（${verify.ok ? 'no-plan' : verify.error.code}），放弃认领（E_ADOPT_SCHEMA_MISMATCH）`)
        recordAdoptSkipped('E_ADOPT_SCHEMA_MISMATCH')
        return false
      }
      try {
        await this._verifyNodeOutput(c, node, attempt, state, normalized, verify.plan)
      } catch (err) {
        if (err instanceof SimulatedCrash) throw err
        const code = typeof (/** @type {any} */ (err))?.code === 'string' ? /** @type {any} */ (err).code : ''
        if (code !== ERROR_CODES.E_VERIFY_FAILED && code !== ERROR_CODES.E_VERIFY_EXECUTOR_UNAVAILABLE) throw err
        this.log(`adopt(${node.id}) 认领前补验未通过（${code}），放弃认领（E_ADOPT_SCHEMA_MISMATCH）`)
        recordAdoptSkipped('E_ADOPT_SCHEMA_MISMATCH')
        return false
      }
    }
    // —— 以下状态写入 + node/adopted + node/settled：journal 写失败必须 fail-closed 上抛（不吞成"未认领"）。 ——
    state.status = NODE_STATUS.SUCCEEDED
    state.output = raw
    state.outputs = outputs
    state.error = null
    state.adopted = true
    for (const [name, value] of Object.entries(varWrites)) c.variables[name] = value
    this._record(
      c,
      JOURNAL_EVENT.NODE_ADOPTED,
      { nodeId: node.id, attempt, sessionId: state.sessionId, outputSchemaOk: true, ...this._budgetSnapshot(c) },
      node.id,
    )
    this._record(
      c,
      JOURNAL_EVENT.NODE_SETTLED,
      {
        nodeId: node.id,
        attempt,
        status: 'succeeded',
        output: raw,
        outputs,
        varWrites,
        sessionId: state.sessionId,
        stopReason: 'completed',
        adopted: true,
        durationMs: 0,
      },
      node.id,
    )
    this._resolveOutEdges(c, node, raw, input)
    return true
  }

  // ================= URE/T-U18：verify 不可弱化（仅 dag 面） =================

  /**
   * 节点生效 verify 策略 + 下限校验（纯读；执行器启动 / adopt 探测之前调用）。
   * - 生效策略 = 节点声明 ?? 计划缺省（run 选项显式声明，resume 从账本还原）?? 引擎部署缺省；
   * - `policySource`：`plan`（节点声明或计划级声明）| `engine-default`；`declaredIn`：`node` | `plan` | `engine-default`；
   * - 前置四条：① 主序不得低于计划缺省（含节点自选 `none` 而计划缺省非 `none`）；② 节点显式关闭计划层开启的 adversarial；
   *   ③ `critical:true` 节点禁用 `self-report` / `none`；④ 必须由独立验证执行器执行的策略而 `verifyPort` 缺失
   *   （`E_VERIFY_EXECUTOR_UNAVAILABLE`，在会话启动之前判——不白跑会话；artifact 策略留给输出后判）。
   * 非法声明（手工拼装 `{flow, graph}` 绕过编译校验）→ `E_DSL_INVALID`。
   * @param {any} c
   * @param {any} node
   * @returns {{ ok: true, plan: any } | { ok: false, error: { code: string, message: string, details: any } }}
   */
  _resolveVerifyPlan(c, node) {
    if (node.type !== 'session') return { ok: true, plan: null }
    const rawVerify = node.config?.verify
    let declared = null
    try {
      declared = normalizeVerifyConfig(rawVerify)
    } catch (err) {
      if (!(err instanceof FlowError)) throw err
      return {
        ok: false,
        error: {
          code: ERROR_CODES.E_DSL_INVALID,
          message: `节点 ${node.id} 的 config.verify 不合法：${err.message}`,
          details: { nodeId: node.id, errors: err.details?.errors ?? [] },
        },
      }
    }
    const planPolicy = c.verifyPolicy ?? this.defaultVerifyPolicy
    const planAdversarial = c.verifyAdversarial === true
    const planDeclared = c.verifyPolicySource !== 'engine-default'
    const policy = declared ? declared.policy : planPolicy
    // adversarial 维：节点声明里没写该键 → 继承计划层；显式关闭计划层开启的 → 弱化（下方 ②）。
    const adversarialDeclared = declared !== null && isPlainObject(rawVerify) && rawVerify.adversarial !== undefined
    const adversarial = adversarialDeclared ? declared.adversarial : planAdversarial
    const critical = declared?.critical === true
    const policySource = declared || planDeclared ? 'plan' : 'engine-default'
    const declaredIn = declared ? 'node' : planDeclared ? 'plan' : 'engine-default'
    // policyId = 生效策略身份（策略 × adversarial × criticality）；policyDigest = 绑定 rubric 的完整摘要（docs/20 AI-13）。
    const policyId = `vfy1-${sha256Hex(canonicalJson({ policy, adversarial, critical })).slice(SHA256_PREFIX.length, SHA256_PREFIX.length + 32)}`
    const policyDigest = sha256Hex(canonicalJson({ policy, adversarial, critical, rubric: declared?.rubric ?? null }))
    /** @param {string} reason @param {string} dimension */
    const weakened = (reason, dimension) => ({
      ok: false,
      error: {
        code: ERROR_CODES.E_VERIFY_WEAKENED,
        message: `节点 ${node.id} 的 verify 策略弱化（${reason}）：生效 "${policy}"（${declared ? '节点声明' : declaredIn}）vs 计划缺省 "${planPolicy}"`,
        details: { nodeId: node.id, dimension, reason, policy, planPolicy, policySource, declaredIn, adversarial, planAdversarial, critical },
      },
    })
    if (declared && comparePolicies(policy, planPolicy) === 'weaker') return weakened('policy-below-plan-floor', 'policy')
    if (adversarialDeclared && planAdversarial && declared.adversarial === false) return weakened('adversarial-disabled', 'adversarial')
    if (critical && (policy === 'self-report' || policy === 'none')) {
      return weakened('critical-requires-independent-verification', 'criticality')
    }
    if ((VERIFY_PORT_POLICIES.has(policy) || adversarial) && typeof c.verifyPort?.run !== 'function') {
      return {
        ok: false,
        error: {
          code: ERROR_CODES.E_VERIFY_EXECUTOR_UNAVAILABLE,
          message: `节点 ${node.id} 的 verify 策略 "${policy}" 需要独立验证执行器（run/resume 选项 verifyPort），但未提供`,
          details: { nodeId: node.id, policy, adversarial, reason: 'missing' },
        },
      }
    }
    return {
      ok: true,
      plan: {
        policy,
        adversarial,
        critical,
        rubric: declared?.rubric ?? null,
        policyId,
        policyDigest,
        policySource,
        declaredIn,
        criticality: critical ? 'critical' : 'normal',
        verifierKind: VERIFY_VERIFIER_KINDS[/** @type {string} */ (policy)],
      },
    }
  }

  /**
   * 调一次独立验证执行器（`verifyPort.run`），归一化结论。抛错 / 结论非法 → `E_VERIFY_EXECUTOR_UNAVAILABLE`
   * （不重试、fail-closed，不回退为采信）；取消期间的抛错原样上抛（由调用方按取消语义处理）。
   * @param {any} c
   * @param {any} node
   * @param {number} attempt
   * @param {{ raw: any, sessionId?: string }} normalized
   * @param {any} plan
   * @param {string} policy 本步策略（主策略名或 `'adversarial'`）
   * @param {boolean} adversarial
   * @param {{ sessionId: string | null }} nodeSession
   */
  async _runVerifyPort(c, node, attempt, normalized, plan, policy, adversarial, nodeSession) {
    const port = /** @type {any} */ (c.verifyPort)
    /** @type {any} */
    let outcome
    try {
      outcome = await port.run({
        policy,
        adversarial,
        rubric: plan.rubric,
        node: { id: node.id, type: node.type, title: node.title },
        output: cloneJson(normalized.raw),
        ctx: { runId: c.runId, path: c.runPath, attempt, nodeSessionId: nodeSession.sessionId, clock: c.clock },
      })
    } catch (err) {
      if (err instanceof SimulatedCrash) throw err
      if (c.signal.aborted) throw err
      throw new FlowError(
        ERROR_CODES.E_VERIFY_EXECUTOR_UNAVAILABLE,
        `节点 ${node.id} 的 verify 执行器（${policy}）抛错：${/** @type {Error} */ (err)?.message ?? String(err)}`,
        { nodeId: node.id, attempt, policy, adversarial, reason: 'threw', cause: String(/** @type {any} */ (err)?.code ?? '') },
      )
    }
    const executor = isPlainObject(outcome?.executor) ? outcome.executor : {}
    const refs = outcome?.evidenceRefs ?? []
    const invalid =
      !isPlainObject(outcome) ||
      (outcome.verdict !== 'pass' && outcome.verdict !== 'fail') ||
      !(refs === undefined || (Array.isArray(refs) && refs.every((/** @type {unknown} */ ref) => isPlainObject(ref))))
    if (invalid) {
      throw new FlowError(
        ERROR_CODES.E_VERIFY_EXECUTOR_UNAVAILABLE,
        `节点 ${node.id} 的 verify 执行器（${policy}）返回非法结论（须为 { verdict: "pass" | "fail", evidenceRefs?: 对象数组 }）`,
        { nodeId: node.id, attempt, policy, adversarial, reason: 'invalid-outcome' },
      )
    }
    const text = (/** @type {unknown} */ value) => (typeof value === 'string' && value !== '' ? value : null)
    return {
      verdict: outcome.verdict,
      executor: { sessionId: text(executor.sessionId), provider: text(executor.provider), model: text(executor.model) },
      attacker: text(outcome.attacker),
      findingsRef: text(outcome.findingsRef),
      evidenceRefs: Array.isArray(refs) ? refs.map((/** @type {any} */ ref) => jsonSafe(ref, 'verify evidenceRef')) : [],
    }
  }

  /**
   * 节点输出落定前按生效策略验证并记账（`verify/started` → `verify/result`）。
   * - `none` → 只记 `verdict:'skipped'`（计划层开了 adversarial 时仍跑对抗步）；`self-report` → 内核执行，executor = 节点会话身份；
   * - `artifact` 且输出为 artifact 引用 → 重读复核 sha256（evidenceRefs = `{artifactId, sha256}`）；否则与其余策略同走 `verifyPort`；
   * - 执行器缺失（在 `verify/started` 之前判）/ 抛错 / 结论非法 → `E_VERIFY_EXECUTOR_UNAVAILABLE`；
   * - 结论 `fail`（或 artifact 重读失败）→ 先记 `verify/result{verdict:'fail'}` 再抛 `E_VERIFY_FAILED`（可按节点 retry 重跑）；
   * - 每个 await 之后复查取消（取消锚点后不落 `verify/result`）。
   * @param {any} c
   * @param {any} node
   * @param {number} attempt
   * @param {any} state
   * @param {{ raw: any, sessionId?: string }} normalized
   * @param {any} plan `_resolveVerifyPlan().plan`
   */
  async _verifyNodeOutput(c, node, attempt, state, normalized, plan) {
    const sessionId = normalized.sessionId ?? state?.sessionId ?? null
    const agentOptions = isPlainObject(node.config?.agentOptions) ? node.config.agentOptions : {}
    const text = (/** @type {unknown} */ value) => (typeof value === 'string' && value !== '' ? value : null)
    const nodeSession = { sessionId, provider: text(agentOptions.provider), model: text(agentOptions.model) }
    const base = {
      policy: plan.policy,
      policyId: plan.policyId,
      policySource: plan.policySource,
      policyDigest: plan.policyDigest,
      declaredIn: plan.declaredIn,
      criticality: plan.criticality,
      verifierKind: plan.verifierKind,
      targetPath: c.runPath,
      targetAttempt: attempt,
      parentPolicyId: null,
    }
    const isArtifactRef = isPlainObject(normalized.raw?.artifact) && typeof normalized.raw.artifact.artifactId === 'string'
    const needsPort =
      (plan.policy !== 'none' && plan.policy !== 'self-report' && !(plan.policy === 'artifact' && isArtifactRef)) || plan.adversarial
    if (needsPort && (c.verifyPort === null || typeof c.verifyPort?.run !== 'function')) {
      throw new FlowError(
        ERROR_CODES.E_VERIFY_EXECUTOR_UNAVAILABLE,
        `节点 ${node.id} 的 verify 策略 "${plan.policy}" 需要独立验证执行器（run/resume 选项 verifyPort），但未提供`,
        { nodeId: node.id, attempt, policy: plan.policy, adversarial: plan.adversarial, reason: 'missing' },
      )
    }
    this._record(c, JOURNAL_EVENT.VERIFY_STARTED, { ...base, adversarial: plan.adversarial }, node.id, { attempt })
    /** @type {Array<{ round: number, attacker: string | null, verdict: string, findingsRef: string | null }>} */
    const adversarialRounds = []
    /** @type {any[]} */
    const evidenceRefs = []
    /** @type {any} */
    let executor = null
    let failed = false
    let failReason = null
    if (plan.policy === 'self-report') {
      executor = nodeSession
    } else if (plan.policy === 'artifact' && isArtifactRef) {
      const ref = normalized.raw.artifact
      let rereadError = null
      try {
        await this.readArtifact(c.runId, ref, { callerPath: c.runPath })
      } catch (err) {
        if (err instanceof SimulatedCrash) throw err
        if (c.signal.aborted) throw err
        rereadError = err
      }
      assertRunActive(c, 'verify', { node, attempt })
      executor = { sessionId: null, provider: null, model: null }
      evidenceRefs.push({ artifactId: ref.artifactId, sha256: ref.sha256 })
      if (rereadError !== null) {
        failed = true
        failReason = text(rereadError.code) ?? 'E_ARTIFACT_CORRUPT'
      }
    } else if (plan.policy !== 'none') {
      const step = await this._runVerifyPort(c, node, attempt, normalized, plan, plan.policy, false, nodeSession)
      assertRunActive(c, 'verify', { node, attempt })
      executor = step.executor
      evidenceRefs.push(...step.evidenceRefs)
      if (step.verdict === 'fail') {
        failed = true
        failReason = 'verdict-fail'
      }
    }
    if (plan.adversarial && !failed) {
      const round = await this._runVerifyPort(c, node, attempt, normalized, plan, 'adversarial', true, nodeSession)
      assertRunActive(c, 'verify', { node, attempt })
      adversarialRounds.push({ round: adversarialRounds.length + 1, attacker: round.attacker, verdict: round.verdict, findingsRef: round.findingsRef })
      evidenceRefs.push(...round.evidenceRefs)
      if (executor === null) executor = round.executor
      if (round.verdict === 'fail') {
        failed = true
        failReason = 'adversarial-fail'
      }
    }
    if (plan.policy === 'none' && !plan.adversarial) {
      this._record(c, JOURNAL_EVENT.VERIFY_RESULT, { ...base, adversarial: false, executor: null, adversarialRounds, evidenceRefs, verdict: 'skipped' }, node.id, { attempt })
      return
    }
    this._record(
      c,
      JOURNAL_EVENT.VERIFY_RESULT,
      { ...base, adversarial: plan.adversarial, executor, adversarialRounds, evidenceRefs, verdict: failed ? 'fail' : 'pass', ...(failed ? { failReason } : {}) },
      node.id,
      { attempt },
    )
    if (failed) {
      throw new FlowError(ERROR_CODES.E_VERIFY_FAILED, `节点 ${node.id} 未通过 verify（${plan.policy}${plan.adversarial ? ' + adversarial' : ''}；${failReason}）`, {
        nodeId: node.id,
        attempt,
        policy: plan.policy,
        policyId: plan.policyId,
        adversarial: plan.adversarial,
        failReason,
      })
    }
  }

  // ================= 主流程 =================

  /**
   * 执行一个节点（含重试 / 超时 / 取消 / 失败策略）。
   * @param {any} node
   */
  async _executeNode(c, node) {
    const state = c.nodeStates.get(node.id)
    const config = node.config ?? {}

    // 1) 前置门禁：必填变量 + 输入解析
    /** @type {Record<string, unknown>} */
    let input = {}
    try {
      this._checkRequireVars(c, node)
      input = this._resolveInputs(c, node)
      state.lastInput = input
    } catch (err) {
      if (err instanceof SimulatedCrash) throw err
      return this._failNodeBeforeStart(c, node, state, normalizeError(err))
    }
    // URE/T-U18（仅 dag 面）：verify 下限前置校验——弱化 = 节点前置失败（零会话；E_VERIFY_WEAKENED 不重试）。
    // 位置 = 执行器解析 / adopt 探测之前（弱化的节点连认领都不给）。
    if (c.engineFace === 'dag') {
      const verify = this._resolveVerifyPlan(c, node)
      if (!verify.ok) return this._failNodeBeforeStart(c, node, state, verify.error)
    }

    // 2) 执行器解析（原生类型不需要；human_gate 也不经执行器——裁决通道 = approval outcome）
    let executor = null
    if (node.type === 'human_gate') {
      // approval 不可用 → 节点前置失败（E_APPROVAL_UNAVAILABLE，零会话/零 gate 进度；fail-closed）
      try {
        this._ensureApprovalAvailable(c, node)
      } catch (err) {
        if (err instanceof SimulatedCrash) throw err
        return this._failNodeBeforeStart(c, node, state, normalizeError(err))
      }
    } else if (!NATIVE_TYPES.has(node.type)) {
      executor = this._resolveExecutor(node)
      if (!executor) {
        const code = RESERVED_TYPES.has(node.type) ? ERROR_CODES.E_NODE_UNSUPPORTED : ERROR_CODES.E_NODE_EXECUTOR_MISSING
        return this._failNodeBeforeStart(c, node, state, {
          code,
          message:
            code === ERROR_CODES.E_NODE_UNSUPPORTED
              ? `节点类型 "${node.type}" 在 MVP 中未实现执行器（校验层预留）`
              : `节点 ${node.id} 未注册执行器 "${config.executor ?? 'default'}"`,
          details: { nodeId: node.id, type: node.type },
        })
      }
      // 崩溃恢复：优先 adopt 探测（不重跑有副作用的执行）
      if (state.sessionId) {
        const adopted = await this._tryAdopt(c, node, executor, state, input)
        if (adopted) return
      }
    }

    // M1/T8（D15 relaxed 差异②）：节点生效档=relaxed 时 retry 上限 ×2（仍受 maxRetriesTotal /
    // maxNodeExecutions 硬帽：预算检查在下方独立执行，不随档位放开 → HB-7）。
    const baseMaxAttempts = 1 + effectiveRetryMax({ declaredMax: config.retry?.max, nodeTier: this._nodeTier(c, node), relaxed: c.permissions?.relaxed })
    const backoffMs = config.retry?.backoffMs ?? 0
    let extraAttempts = 0

    for (;;) {
      this._checkWallClock(c)
      const attempt = state.attempts + 1
      state.attempts = attempt
      this._checkNodeExecutionBudget(c)
      const attemptStart = c.clock.now()
      const startEntry = this._record(c, JOURNAL_EVENT.NODE_START, { nodeId: node.id, attempt, inputHash: sha256Hex(canonicalJson(input)) }, node.id)
      state.lastStartSeq = startEntry?.seq ?? null
      try {
        await c.hooks.afterNodeStart?.(node.id, attempt)
        // URE/T-U17（仅 dag 面）：每个 await 之后复查取消——取消后不再派生会话（U-18）。
        if (c.engineFace === 'dag') assertRunActive(c, 'spawn', { node, attempt })
        let raw
        let sessionId = state.sessionId
        let stopReason = 'completed'
        let meta
        // M1/T7（docs/04 ADR-014）：human_gate 裁决（不经执行器；gate/opened 已在 _runGateAttempt 内先记账）
        /** @type {null | { kind: string, gate: any, settlement?: any }} */
        let gateOutcome = null
        // M1/T6（docs/04 §6.3 / §18-D5）：judge fallback 显式降级（无判定 output）——
        // 跳过 output schema 门与 io.setVariables 的 output.var 写入，只由引擎写 fallbackVar=true
        // （边条件 `@vars.<fallbackVar>` 消费；judge 自身不写状态/变量，HB-1 结构保证不变）。
        /** @type {null | { fallbackVar: string | null, fallbackReason: string }} */
        let judgeFallback = null
        // URE/T-U07b（仅 dag 面）：子计划收口附注（成功 = null；降级/带病成功随 NODE_SETTLED 落账）。
        let subplanStatusDetail = null
        let subplanChildFailure = null
        if (node.type === 'human_gate') {
          const gateAttempt = await this._runGateAttempt(c, node, state, input, attempt)
          gateOutcome = gateAttempt
          if (gateAttempt.kind === 'suspend') {
            // 挂起（ADR-014）：节点 waiting + run SUSPENDED；不落 node/settled。
            // journal.close()/owner.lock 释放由 run() 的 finally 统一完成（所有返回路径都 close，R-13 教训）。
            state.status = NODE_STATUS_WAITING
            c.suspendedGates.set(gateAttempt.gate.gateId, gateAttempt.gate)
            return
          }
          if (gateAttempt.settlement.kind === 'fail') {
            const failure = this._gateFailureError(gateAttempt.gate, gateAttempt.settlement)
            state.status = NODE_STATUS.FAILED
            state.error = failure
            state.output = null
            state.outputs = {}
            state.durationMs = Math.max(0, c.clock.now() - attemptStart)
            this._record(
              c,
              JOURNAL_EVENT.NODE_SETTLED,
              {
                nodeId: node.id,
                attempt,
                status: 'failed',
                error: failure,
                durationMs: state.durationMs,
                sessionId: state.sessionId ?? null,
                gate: this._gateSummary(gateAttempt.gate),
              },
              node.id,
              { attempt },
            )
            // 下游级联 SKIPPED（A46：reject 未声明 onReject → run FAILED E_GATE_REJECTED + 下游 skipped）
            this._markGateFailureEdges(c, node)
            throw new FlowError(failure.code, failure.message, { ...failure.details, nodeId: node.id, runLevel: true })
          }
          raw = this._gateNodeRaw(gateAttempt.gate)
          stopReason = gateAttempt.gate.decision === 'timeout' ? 'gate-timeout' : 'gate-approved'
        } else if (NATIVE_TYPES.has(node.type)) {
          const native = this._invokeNative(c, node, input)
          raw = native.raw
          stopReason = native.stopReason
        } else {
          const invoked = await this._invokeExecutor(c, node, executor, input, attempt)
          if (c.engineFace === 'dag' && isCancelRequested(c)) {
            // URE/T-U17（仅 dag 面）：执行器已返回、但 run 在此期间被取消 → 真实结果不应用
            // （不写 state/变量/node-settled），先留痕 `late/resultDropped` 再按取消收口。
            this._record(
              c,
              JOURNAL_EVENT.LATE_RESULT_DROPPED,
              buildLateDroppedPayload(c, {
                nodeId: node.id,
                attempt,
                startSeq: state.lastStartSeq,
                outcomeKind: invoked.fallback === true ? 'fallback' : 'succeeded',
              }),
            )
            const lateCancel = cancelErrorInfo(c, { node, attempt, phase: 'settle' })
            throw new FlowError(lateCancel.code, lateCancel.message, lateCancel.details)
          }
          if (invoked.fallback === true) {
            judgeFallback = { fallbackVar: invoked.fallbackVar, fallbackReason: invoked.fallbackReason }
            raw = null
            sessionId = invoked.sessionId ?? state.sessionId
            meta = invoked.meta
          } else {
            raw = invoked.raw
            sessionId = invoked.sessionId ?? state.sessionId
            stopReason = invoked.stopReason
            meta = invoked.meta
          }
        }
        /** @type {Record<string, unknown>} */
        let outputs = {}
        /** @type {Record<string, unknown>} */
        let varWrites = {}
        if (judgeFallback !== null) {
          // fallback 落定：只写 fallbackVar 布尔（未声明 fallbackVar 时不写任何变量）。
          varWrites = judgeFallback.fallbackVar !== null ? { [judgeFallback.fallbackVar]: true } : {}
        } else {
          raw = jsonSafe(raw, `节点 ${node.id} 原始输出`)
          // 硬门禁：输出 schema
          if (config.outputSchema) {
            const check = validateJsonSchema(config.outputSchema, raw, '$')
            if (!check.valid) {
              flowError(ERROR_CODES.E_GATE_OUTPUT_SCHEMA, `节点 ${node.id} 输出未通过 JSON Schema 校验`, {
                nodeId: node.id,
                attempt,
                violations: check.errors,
              })
            }
          }
          outputs = this._resolveOutputs(c, node, raw, input)
          varWrites = this._resolveVarWrites(c, node, raw)
        }
        // —— URE/T-U07b（设计 §2-2/§2-3，仅 dag 面）：声明式子计划 ——
        // 自身阶段（ownOutput = 本节点会话输出 raw）完成后开计划；计划收口决定父节点终态与最终输出
        // （combine）。flow 面零变化（_subplanInfoOf 恒 null，本块不进）。
        if (c.engineFace === 'dag' && node.config?.subplan?.mode === 'declared') {
          const subplanOutcome = await this._runChildPlan(c, node, state, attempt, { ownOutput: raw, input })
          if (subplanOutcome.kind === 'suspended') {
            // waiting-child / waiting-gate：父节点落 waiting（计划保持 open——SUSPENDED 非终态，不写 plan/closed）。
            state.status = NODE_STATUS_WAITING
            state.durationMs = Math.max(0, c.clock.now() - attemptStart)
            // waiting-gate：把 ask 门登记进挂起表（子层门挂起已由子层 lane 登记过——suspendedGates 为 run 级共享）。
            if (subplanOutcome.gate !== null && subplanOutcome.gate !== undefined) {
              c.suspendedGates.set(subplanOutcome.gate.gateId, subplanOutcome.gate)
            }
            this._record(
              c,
              JOURNAL_EVENT.NODE_SETTLED,
              {
                nodeId: node.id,
                attempt,
                status: 'waiting',
                statusDetail: subplanOutcome.statusDetail,
                childFailure: subplanOutcome.childFailure,
                ...(subplanOutcome.gate !== null && subplanOutcome.gate !== undefined
                  ? { gate: this._gateSummary(subplanOutcome.gate) }
                  : {}),
                durationMs: state.durationMs,
                sessionId: state.sessionId ?? null,
              },
              node.id,
              { attempt },
            )
            return
          }
          // 成功 / 降级 / 带病成功：父节点输出 = combine 合成结果（ownOutput 已进 plan/opened 载荷）。
          raw = subplanOutcome.output
          subplanStatusDetail = subplanOutcome.statusDetail
          subplanChildFailure = subplanOutcome.childFailure
          if (subplanOutcome.statusDetail === SUBPLAN_STATUS_DETAILS.DEGRADED) {
            // 降级 = soft-failure 留痕（run 终态可能因此 COMPLETED_WITH_ERRORS——既有机制不改）。
            c.softFailures.push({
              nodeId: node.id,
              kind: 'subplan_degraded',
              code: subplanOutcome.childFailure?.code ?? null,
              message: subplanOutcome.childFailure?.message ?? null,
            })
          }
        }
        const durationMs = Math.max(0, c.clock.now() - attemptStart)
        state.status = NODE_STATUS.SUCCEEDED
        state.output = raw
        state.outputs = outputs
        state.error = null
        state.sessionId = sessionId ?? state.sessionId
        state.durationMs = durationMs
        for (const [name, value] of Object.entries(varWrites)) c.variables[name] = value
        this._record(
          c,
          JOURNAL_EVENT.NODE_SETTLED,
          {
            nodeId: node.id,
            attempt,
            status: 'succeeded',
            output: raw,
            outputs,
            varWrites,
            sessionId: state.sessionId ?? null,
            stopReason,
            ...(subplanStatusDetail !== null ? { statusDetail: subplanStatusDetail } : {}),
            ...(subplanChildFailure !== null ? { childFailure: subplanChildFailure } : {}),
            ...(judgeFallback !== null
              ? { fallback: true, fallbackVar: judgeFallback.fallbackVar, fallbackReason: judgeFallback.fallbackReason }
              : {}),
            ...(meta !== undefined ? { meta: jsonSafe(meta, `节点 ${node.id} meta`) } : {}),
            ...(gateOutcome !== null ? { gate: this._gateSummary(gateOutcome.gate) } : {}),
            durationMs,
          },
          node.id,
        )
        try {
          if (gateOutcome !== null && gateOutcome.settlement.kind === 'route') {
            // reject/onTimeout 回退分支：只选中 gate→to 边，其余 NOT_TAKEN（下游主路径级联 SKIPPED）
            this._resolveGateRouteEdges(c, node, gateOutcome.settlement.routeTo)
          } else {
            this._resolveOutEdges(c, node, raw, input)
          }
        } catch (edgeError) {
          if (edgeError instanceof FlowError) {
            // 边条件全不成立（onNoMatch=fail）属 run 级失败：节点已成功，不重复 settle
            throw new FlowError(edgeError.code, edgeError.message, { ...(edgeError.details ?? {}), runLevel: true })
          }
          throw edgeError
        }
        await c.hooks.afterNodeSettled?.(node.id, attempt)
        return
      } catch (err) {
        if (err instanceof SimulatedCrash) throw err
        const durationMs = Math.max(0, c.clock.now() - attemptStart)
        /** @type {any} */
        let info
        if (err instanceof FlowError) {
          info = { code: err.code, message: err.message, details: err.details ?? {} }
        } else {
          info = normalizeError(err, { fallbackCode: ERROR_CODES.E_NODE_FAILED })
        }
        if (info.code === ERROR_CODES.E_JOURNAL_WRITE_FAILED) throw new FlowError(info.code, info.message, info.details)
        if (/** @type {any} */ (info.details)?.runLevel === true) {
          // run 级失败（如 EDGE_NO_MATCH）：节点已成功落账，直接中止 run
          throw new FlowError(info.code, info.message, info.details)
        }
        // run 墙钟超时（定时器已 abort）：统一归为预算失败
        if (c.wallClockExceeded) {
          const budgetError = {
            code: ERROR_CODES.E_GATE_BUDGET_DURATION,
            message: `run 总耗时超过预算 maxWallClockMs=${c.budgets.maxWallClockMs}`,
            details: { budget: 'maxWallClockMs', limit: c.budgets.maxWallClockMs, nodeId: node.id },
          }
          state.status = NODE_STATUS.FAILED
          state.error = budgetError
          this._record(
            c,
            JOURNAL_EVENT.NODE_SETTLED,
            { nodeId: node.id, attempt, status: 'failed', error: budgetError, durationMs, sessionId: state.sessionId ?? null },
            node.id,
          )
          throw new FlowError(budgetError.code, budgetError.message, budgetError.details)
        }
        if (info.code === ERROR_CODES.E_NODE_CANCELLED || c.signal.aborted) {
          const cancelError = {
            code: ERROR_CODES.E_RUN_CANCELLED,
            message: `run 被取消：${String(c.signal.reason ?? info.message)}`,
            details: { nodeId: node.id, attempt },
          }
          state.status = NODE_STATUS.FAILED
          state.error = cancelError
          this._record(
            c,
            JOURNAL_EVENT.NODE_SETTLED,
            { nodeId: node.id, attempt, status: 'failed', error: cancelError, durationMs, sessionId: state.sessionId ?? null },
            node.id,
          )
          throw new FlowError(cancelError.code, cancelError.message, cancelError.details)
        }

        const causeCode = /** @type {any} */ (info.details)?.causeCode
        const backpressure = BACKPRESSURE_CODES.has(String(causeCode)) || BACKPRESSURE_CODES.has(String(info.code))
        // 重试判据：显式 retryable:false 一律不重试；配置/契约类错误不重试；其余（上游业务失败/超时/schema 失败）可重试
        const upstreamRetryable =
          typeof /** @type {any} */ (err)?.retryable === 'boolean'
            ? /** @type {any} */ (err).retryable
            : /** @type {any} */ (info.details)?.retryable
        const retryable = upstreamRetryable !== false && !NON_RETRYABLE_CODES.has(info.code)
        if (backpressure && extraAttempts === 0) extraAttempts = Math.max(0, BACKPRESSURE_MAX_ATTEMPTS - baseMaxAttempts)
        const maxAttempts = baseMaxAttempts + extraAttempts
        if (retryable && attempt < maxAttempts) {
          if (c.stats.retries + 1 > c.budgets.maxRetriesTotal) {
            flowError(
              ERROR_CODES.E_GATE_BUDGET_RETRIES,
              `重试次数超过预算 maxRetriesTotal=${c.budgets.maxRetriesTotal}（节点 ${node.id}）`,
              { budget: 'maxRetriesTotal', limit: c.budgets.maxRetriesTotal, nodeId: node.id },
            )
          }
          c.stats.retries += 1
          this._record(
            c,
            JOURNAL_EVENT.NODE_RETRY,
            {
              nodeId: node.id,
              attempt,
              nextAttempt: attempt + 1,
              delayMs: backoffMs,
              error: info,
              ...(backpressure ? { backpressure: true } : {}),
              ...this._budgetSnapshot(c),
            },
            node.id,
          )
          if (backoffMs > 0) await c.clock.sleep(backoffMs)
          if (c.signal.aborted) continue // 下一轮顶部会走取消分支
          continue
        }

        const error = { code: info.code, message: info.message, details: info.details ?? {} }
        await this._settleNodeFailure(c, node, state, error, attempt, durationMs)
        return
      }
    }
  }

  /**
   * run 墙钟硬截止：到点 abort 当前节点执行（用于"节点卡住"场景，A31）。
   * @param {AbortController} controller
   * @param {any} c
   * @param {number} remainingMs
   */
  _startWallClockTimer(controller, c, remainingMs) {
    return setTimeout(() => {
      if (c.wallClockExceeded) return
      c.wallClockExceeded = true
      controller.abort('run wall clock exceeded')
    }, Math.max(1, Math.round(remainingMs)))
  }

  /**
   * 主调度循环（M1/T9 入口）：有效并发度 >1 → 真并行；否则退化串行（旧 v0.1 语义 / v1 journal）。
   * @returns {Promise<{ status: string, result: unknown, error: null }>}
   */
  async _execute(c) {
    if (c.effectiveConcurrency > 1) return this._executeConcurrent(c)
    return this._executeSerial(c)
  }

  /**
   * 串行调度（v0.1 等价路径）：跳过级联 → 取就绪序第一个 → 执行，直到全部终态。
   * 使用场景：`maxConcurrency=1`、旧 v1 journal（无 order）、resume 含 interrupted 待 adopt 节点。
   * @returns {Promise<{ status: string, result: unknown, error: null }>}
   */
  async _executeSerial(c) {
    for (;;) {
      if (c.signal.aborted) {
        if (c.wallClockExceeded) {
          flowError(
            ERROR_CODES.E_GATE_BUDGET_DURATION,
            `run 总耗时超过预算 maxWallClockMs=${c.budgets.maxWallClockMs}`,
            { budget: 'maxWallClockMs', limit: c.budgets.maxWallClockMs },
          )
        }
        flowError(ERROR_CODES.E_RUN_CANCELLED, `run 被取消：${String(c.signal.reason ?? '')}`, { reason: String(c.signal.reason ?? '') })
      }
      // M1/T7（ADR-014）：gate 挂起 → 不推进任何后续节点（兄弟分支留待 resume 后继续），返回 SUSPENDED。
      if (c.suspendedGates.size > 0) return this._suspendedOutcome(c)
      this._checkWallClock(c)
      const resolution = computeResolution(c.graph, c.nodeStates, c.edgeStates, this._heldCycleEdgeKeys(c))
      for (const nodeId of resolution.skips) this._skipNode(c, nodeId)
      // PR-04（D-14）：cycle 域静默 → 重臂/出口（跳过级联后、就绪计算前——STALL 不误触；
      // 重臂/出口改变节点/边状态 → 重新进入循环重算解析）。
      if (this._cycleDrain(c)) continue
      const ready = resolution.readyIds
        .map((nodeId) => c.graph.nodeById.get(nodeId))
        .filter((node) => node !== undefined && c.nodeStates.get(node.id).status === NODE_STATUS.PENDING)
        .sort(compareNodes)
      if (ready.length === 0) {
        const pending = [...c.nodeStates.values()].filter((state) => state.status === NODE_STATUS.PENDING)
        if (pending.length === 0) break
        flowError(
          ERROR_CODES.E_SCHEDULER_STALL,
          `调度停滞：仍有 ${pending.length} 个 pending 节点但无就绪节点（${pending.map((state) => state.nodeId).join(', ')}）`,
          { nodes: pending.map((state) => state.nodeId) },
        )
      }
      await this._executeNode(c, ready[0])
    }

    const status = c.softFailures.length > 0 ? RUN_STATUS.COMPLETED_WITH_ERRORS : RUN_STATUS.SUCCEEDED
    const lastEnd = c.endResults.length > 0 ? c.endResults[c.endResults.length - 1].result : null
    return { status, result: lastEnd, error: null }
  }

  // ================= M1/T9：真并行调度（ADR-010 / §18-D6） =================

  /**
   * 并发调度主循环（确定性）：
   * 1) settleBuffer 批提交：步末按 `(rank,nodeId,attempt)`（= 逻辑 order）稳定排序后逐个应用
   *    （node/settled + varWrites + edge/selected），因此 fold 只依赖记录集合与 order，不依赖完成时刻；
   * 2) 准入：ready 稳定排序（compareNodes）补满 `effectiveConcurrency` 空位；`node/start` 先落账再 spawn；
   * 3) join 屏障：join 就绪条件由 `computeResolution` 保证（全部入边非 pending = 全入边终态）；
   * 4) 失败传播：批内 stop 失败按逻辑序取主错误 → 取消其余在跑兄弟 → run failed。
   *
   * @returns {Promise<{ status: string, result: unknown, error: null }>}
   */
  async _executeConcurrent(c) {
    for (;;) {
      if (c.signal.aborted) {
        await this._abortInFlight(c)
        const abortError = this._cancelledError(c)
        flowError(abortError.code, abortError.message, abortError.details)
      }
      this._checkWallClock(c)
      // 1) 步末批提交（上一轮 settle 结果，按逻辑序应用）
      await this._commitSettleBatch(c)
      // M1/T7（ADR-014）：gate 挂起 → 不再准入新节点（含其他 gate）；等在跑兄弟收尾落盘后返回 SUSPENDED。
      if (c.suspendedGates.size > 0) {
        if (c.running.size === 0) return this._suspendedOutcome(c)
        await this._waitAnySettle(c)
        continue
      }
      // 2) 跳过级联 + 就绪集（稳定排序 = 准入顺序）
      const resolution = computeResolution(c.graph, c.nodeStates, c.edgeStates, this._heldCycleEdgeKeys(c))
      for (const nodeId of resolution.skips) this._skipNode(c, nodeId)
      // PR-04（D-14）：cycle 域静默 → 重臂/出口（跳过级联后、就绪计算前——STALL 不误触；
      // 重臂/出口改变节点/边状态 → 重新进入循环重算解析；gate 挂起路径提前 return 不达此处）。
      if (this._cycleDrain(c)) continue
      const ready = resolution.readyIds
        .map((nodeId) => c.graph.nodeById.get(nodeId))
        .filter((node) => node !== undefined && c.nodeStates.get(node.id).status === NODE_STATUS.PENDING)
        .sort(compareNodes)
      if (ready.length === 0 && c.running.size === 0) {
        const pending = [...c.nodeStates.values()].filter((state) => state.status === NODE_STATUS.PENDING)
        if (pending.length === 0) break
        flowError(
          ERROR_CODES.E_SCHEDULER_STALL,
          `调度停滞：仍有 ${pending.length} 个 pending 节点但无就绪节点（${pending.map((state) => state.nodeId).join(', ')}）`,
          { nodes: pending.map((state) => state.nodeId) },
        )
      }
      // 3) 准入：补满空位（node/start 在任务内先落账再 spawn；准入顺序 = ready 稳定序）
      // M1/T7：同一批准入最多 1 个 human_gate（M1 单 open gate 不变式；第二个 gate 等本轮挂起/resume 后再准入）。
      let slots = c.effectiveConcurrency - c.running.size
      // URE/T-U09（仅 dag 面）：准入同时受作用域并发容量约束（limit − 子层占用；P0 根侧子层占用恒 0，T-U08 接线）。
      if (c.engineFace === 'dag') slots = Math.min(slots, concurrencyCapacity(c.scopeMeter, 0) - c.running.size)
      let gateAdmitted = false
      for (const node of ready) {
        if (slots <= 0) break
        if (c.nodeStates.get(node.id).status !== NODE_STATUS.PENDING) continue
        if (node.type === 'human_gate') {
          if (gateAdmitted) continue
          gateAdmitted = true
        }
        this._admitNodeConcurrent(c, node)
        slots -= 1
      }
      if (c.running.size === 0) continue
      // 4) 等待至少一个在跑节点 settle（步末批提交在下一轮顶部）
      await this._waitAnySettle(c)
    }

    const status = c.softFailures.length > 0 ? RUN_STATUS.COMPLETED_WITH_ERRORS : RUN_STATUS.SUCCEEDED
    const lastEnd = c.endResults.length > 0 ? c.endResults[c.endResults.length - 1].result : null
    return { status, result: lastEnd, error: null }
  }

  /** 取消/墙钟错误（确定性形状；节点级取消也归 E_RUN_CANCELLED）。 */
  _cancelledError(c, node, attempt) {
    if (c.wallClockExceeded) {
      return new FlowError(
        ERROR_CODES.E_GATE_BUDGET_DURATION,
        `run 总耗时超过预算 maxWallClockMs=${c.budgets.maxWallClockMs}`,
        { budget: 'maxWallClockMs', limit: c.budgets.maxWallClockMs, ...(node ? { nodeId: node.id } : {}) },
      )
    }
    return new FlowError(ERROR_CODES.E_RUN_CANCELLED, `run 被取消：${String(c.signal.reason ?? '')}`, {
      reason: String(c.signal.reason ?? ''),
      ...(node ? { nodeId: node.id, attempt } : {}),
    })
  }

  /**
   * URE/T-U17（仅 dag 面）：取消锚点。run 级 signal abort 时同步落 `cancel/requested`
   * （AI-17：锚点 = requested；只能出现在 run/created 之后、恰一次；journal 已不可写则吞掉并留日志——
   * 不得覆盖原始取消原因）。
   */
  _recordCancelRequested(c) {
    if (c.engineFace !== 'dag' || c.cancelId !== null || !c.createdRecorded) return
    if (!isCancelRequested(c)) return
    const reason = String(c.signal.reason ?? (c.wallClockExceeded ? 'run wall clock exceeded' : ''))
    const at = c.clock.now()
    const sessionIds = []
    for (const nodeId of c.running.keys()) {
      const sessionId = c.nodeStates.get(nodeId)?.sessionId
      if (typeof sessionId === 'string' && sessionId !== '') sessionIds.push(sessionId)
    }
    const payload = buildCancelRequestedPayload(c, { reason, at, sessionIds })
    try {
      this._record(c, JOURNAL_EVENT.CANCEL_REQUESTED, payload)
    } catch (err) {
      this.log(`cancel/requested 写入失败：${/** @type {Error} */ (err).message}`)
      return
    }
    c.cancelId = payload.cancelId
    c.cancelReason = reason
    // 锚点落定的同一刻 abort 信号已送达在跑会话 → 立即留传播痕（执行器若即刻响应 abort，_abortInFlight 时会话清单已空）。
    this._recordCancelPropagated(c)
  }

  /**
   * URE/T-U31（仅 dag 面，AI-17）：取消传播留痕——`cancel/propagated{cancelId, mode, targetPath, targetSessionIds, reason}`。
   * 目标 = 取消时刻的在跑会话；同一取消只记一次；无在跑会话（如人工门等待中）不记。
   */
  _recordCancelPropagated(c) {
    if (c.engineFace !== 'dag' || c.cancelPropagated === true || c.cancelId === null) return
    const targetSessionIds = []
    for (const nodeId of c.running.keys()) {
      const sessionId = c.nodeStates.get(nodeId)?.sessionId
      if (typeof sessionId === 'string' && sessionId !== '' && !targetSessionIds.includes(sessionId)) targetSessionIds.push(sessionId)
    }
    if (targetSessionIds.length === 0) return
    c.cancelPropagated = true
    this._record(c, JOURNAL_EVENT.CANCEL_PROPAGATED, {
      cancelId: c.cancelId,
      mode: 'run',
      targetPath: c.runPath,
      targetSessionIds,
      reason: c.cancelReason,
    })
  }

  /**
   * URE/T-U17（仅 dag 面）：`run/ended` 取消终态字段 `reason / cancelledBy`（AI-17）。
   * flow 面返回空对象 → payload 与 M1 逐字节一致（E-P0-3 对拍口径）。
   */
  _runEndedCancelFields(c) {
    if (c.engineFace !== 'dag') return {}
    return { reason: c.cancelReason, cancelledBy: c.cancelId }
  }

  /**
   * URE/T-U09（仅 dag 面）：建根作用域 + 并发计量器（run / resume 共用）。
   * - 根 limit = 生效预算（M1 `_effectiveBudgets`；按 HB-7 根总量语义，flow 面不变）；
   * - `maxSessionDepth` = 调用方声明的剩余会话层数（resume 时按同一规则重新校验，非法 → E_USAGE）；
   * - `priorHighWater` = journal 内既有 `scope/check` 的最大高水位（跨 resume 单调不回零，U-51）。
   * @param {any} c
   * @param {Record<string, number>} budgets
   * @param {number} maxSessionDepth
   * @param {string[] | null} toolsAllowed
   * @param {number} [priorHighWater]
   */
  _initRootScope(c, budgets, maxSessionDepth, toolsAllowed, priorHighWater = 0) {
    // 只取内核预算键（部署覆盖若带了别名键，不进作用域——别名在 schema 解析期已映射）。
    /** @type {Record<string, number>} */
    const limits = {}
    for (const key of SCOPE_BUDGET_KEYS) {
      if (Number.isInteger(budgets[key]) && /** @type {number} */ (budgets[key]) > 0) limits[key] = /** @type {number} */ (budgets[key])
    }
    // deadline = 创建时刻 + maxWallClockMs（绝对墙钟，不顺延——U-ADR-017）：resume 时 runStart 已重置，故以 run/created.ts 为起点。
    c.scope = createRootScope({ limits, now: runCreatedAt(c), grants: toolsAllowed ?? [], maxSessionDepth })
    const meter = createConcurrencyMeter(budgets.maxConcurrency)
    c.scopeMeter = priorHighWater > 0 ? { ...meter, highWater: priorHighWater } : meter
  }

  /**
   * URE/T-U09（仅 dag 面）：作用域采样——每次 `node/spawned` 与每条节点终态事件之后落一条 `scope/check`
   * （docs/20 AI-7a / AI-7b；payload 形状见 docs/20 §5）。口径：
   * - `wallMs` = now − `run/created.ts`（自创建起的墙钟，跨重启连续）；`pausedMs` = Σ 门禁等待窗口
   *   （`openedAt → decidedAt`，仍在等待的计到 now——AI-7a 公式；run 级窗口，不细分并发期间）；
   *   `activeMs = wallMs − pausedMs`；窗口对不齐（at < since，如跨重启时钟回拨）→ `pausedUnverified: true`；
   * - 高水位 = max(历史高水位, 本层在跑 + 子层占用)；P0 根侧子层占用恒 0（跨层合并 T-U08 接线）；
   * - 取消锚点之后不再采样（AI-17 锚点后白名单不含 `scope/check`；取消窗口内也不准入新节点）；
   * - 留痕后校验：合并在跑数 > 上限 → `E_SCOPE_EXHAUSTED`（fail-closed；P0 根侧 `effectiveConcurrency ≤
   *   maxConcurrency` 恒成立，本路径不可达，属防御）。
   * @param {any} c
   * @param {any} entry 触发事件（已落账）
   * @param {string} triggerEvent
   * @param {string | undefined} nodeId
   */
  _recordScopeCheck(c, entry, triggerEvent, nodeId) {
    if (c.scopeMeter === null || entry === null || entry === undefined || c.cancelId !== null) return
    const now = c.clock.now()
    let running = 0
    for (const state of c.nodeStates.values()) if (state.status === NODE_STATUS.RUNNING) running += 1
    const own = typeof nodeId === 'string' && nodeId !== '' ? c.nodeStates.get(nodeId) : undefined
    // 终态采样点：触发事件所属节点若内存态仍是 RUNNING（记账先于状态翻转的路径），此刻已不计在跑；
    // spawn 采样点：所属节点若尚未置 RUNNING（记账先于状态翻转），此刻已计在跑。
    if (triggerEvent === JOURNAL_EVENT.NODE_SETTLED && own?.status === NODE_STATUS.RUNNING) running -= 1
    if (triggerEvent === JOURNAL_EVENT.NODE_SPAWNED && own !== undefined && own.status !== NODE_STATUS.RUNNING) running += 1
    const sample = sampleConcurrency(c.scopeMeter, running, 0)
    c.scopeMeter = sample.meter
    // URE/T-U31：时钟两式抽到 `_clockSnapshot`（与预算快照 budgetSnapshot 同源）。
    const { wallMs, pausedMs, pausedUnverified, activeMs } = this._clockSnapshot(c)
    // 根 run 总量 = 引擎计数器（权威在 stats / 账本）；这里做快照赋值而非增量——activeMs 在等待窗口闭合时可回落。
    // T-U07b：子帧采样只记「子层用量」，不把根总量写进子层 scope.spent——否则嵌套 allot 的 budgetAvailable
    // 被根总量污染，且 plan/closed.spent 双计。E2E-FIX-3（2026-12-15）：子层用量改按子树计数
    //（_subplanUsageOf——与 _subplanSpentOf 同一实现，scope/check 与 plan/closed 数值同源）；
    // 根帧分支逐字不变（spent = run 级统计，U-R04a）。
    const budgetSpent = c.parentFrame !== undefined && c.parentFrame !== null
      ? this._subplanUsageOf(c)
      : { maxNodes: c.stats.nodeExecutions, maxRetriesTotal: c.stats.retries, maxWallClockMs: activeMs }
    c.scope = { ...c.scope, spent: { ...c.scope.spent, ...budgetSpent } }
    this._record(c, JOURNAL_EVENT.SCOPE_CHECK, {
      path: c.runPath,
      atSeq: entry.seq,
      activeMs,
      wallMs,
      pausedMs,
      pausedUnverified,
      concurrencyHighWater: sample.highWater,
      concurrencyRunning: sample.merged,
      nodesStarted: c.stats.nodeExecutions,
      retries: c.stats.retries,
      budgetSpent,
    })
    checkConcurrency(sample, { path: c.runPath })
  }

  /**
   * URE/T-U17（仅 dag 面）：取消时 settle 队列里的**迟到真实结果**不静默丢弃——逐条落
   * `late/resultDropped{path, kind, seq, reason}`（seq = 该 attempt 的 node/start 序号）。
   * 取消本身产生的错误项（E_RUN_CANCELLED / E_NODE_CANCELLED）不算迟到结果。
   * @returns {number} 留痕条数
   */
  _dropLateSettles(c) {
    if (c.engineFace !== 'dag') return 0
    const items = selectLateSettles(c, c.settleQueue)
    for (const item of items) {
      // 逻辑序：cls 0 / rank 0（与 cancel/* 同组），attempt 取该 attempt 号；节点归属只落 payload（path/planId/attempt 规则）。
      this._record(c, JOURNAL_EVENT.LATE_RESULT_DROPPED, buildLateDroppedPayload(c, item))
    }
    return items.length
  }

  /**
   * URE/T-U17（仅 dag 面）：run 级取消后执行器才返回的真实结果留痕（尽力而为）。
   * 取消本身产生的错误（E_RUN_CANCELLED / E_NODE_CANCELLED）与空返回不算迟到结果。
   * journal 已收口（run/ended 之后）时写入会失败——只记日志，不抛出、不延长取消。
   * @param {any} c
   * @param {any} node
   * @param {number} attempt
   * @param {any} late
   */
  _recordLateExecutorResult(c, node, attempt, late) {
    if (c.engineFace !== 'dag') return
    const kind = classifyLateExecutorResult(late)
    if (kind === null) return
    const state = c.nodeStates.get(node.id)
    try {
      this._record(
        c,
        JOURNAL_EVENT.LATE_RESULT_DROPPED,
        buildLateDroppedPayload(c, {
          nodeId: node.id,
          attempt,
          startSeq: state?.lastStartSeq ?? null,
          outcomeKind: kind.kind === 'settled' ? 'succeeded' : null,
          errorCode: kind.errorCode,
        }),
      )
    } catch (error) {
      this.log(`late/resultDropped 写入失败（journal 已收口？）：${/** @type {Error} */ (error).message}`)
    }
  }

  /** 准入一个节点：状态置 running、起任务；并发峰值记账（A49/A50）。 */
  _admitNodeConcurrent(c, node) {
    const state = c.nodeStates.get(node.id)
    state.status = NODE_STATUS.RUNNING
    const promise = this._runNodeTask(c, node, state).then(
      (outcome) => this._onTaskSettled(c, node.id, outcome, null),
      (error) => this._onTaskSettled(c, node.id, null, error),
    )
    c.running.set(node.id, { promise, node })
    if (c.running.size > c.maxObservedConcurrency) c.maxObservedConcurrency = c.running.size
  }

  /** 任务 settle：移出 running、入 settleBuffer、唤醒主循环。 */
  _onTaskSettled(c, nodeId, outcome, error) {
    c.running.delete(nodeId)
    c.settleQueue.push({ nodeId, outcome, error })
    const signal = c.settleSignal
    c.settleSignal = null
    if (signal !== null) signal.resolve()
  }

  /** 等待任一在跑任务 settle（settleBuffer 已有内容则立即返回）。 */
  async _waitAnySettle(c) {
    if (c.settleQueue.length > 0) return
    if (c.settleSignal === null) c.settleSignal = makeDeferred()
    await c.settleSignal.promise
    // 让同一微任务波次内兄弟任务的 settle 回调落队（"同时完成"的批提交语义；不跨宏任务，公平性不变）
    await Promise.resolve()
  }

  /** settleBuffer 排序键：`(rank, nodeId, attempt)` = 逻辑 order 的项目投影。 */
  _settleSortKey(c, item) {
    const rank = c.ranks.get(item.nodeId) ?? 0
    const attempt = item.outcome?.attempt ?? item.error?.attempt ?? c.nodeStates.get(item.nodeId)?.attempts ?? 0
    return { rank, nodeId: item.nodeId, attempt }
  }

  /**
   * 步末批提交：按逻辑序稳定排序后应用（状态 + journal + 边）；stop 失败取逻辑序最小者为主错误，
   * 取消其余在跑兄弟后上抛（A54：主错误按 order 确定，join 不 hang）。
   */
  async _commitSettleBatch(c) {
    if (c.settleQueue.length === 0) return
    const batch = c.settleQueue.splice(0)
    batch.sort((left, right) => {
      const a = this._settleSortKey(c, left)
      const b = this._settleSortKey(c, right)
      if (a.rank !== b.rank) return a.rank - b.rank
      if (a.nodeId !== b.nodeId) return compareStrings(a.nodeId, b.nodeId)
      return a.attempt - b.attempt
    })
    /** @type {FlowError | null} */
    let primaryFailure = null
    for (const item of batch) {
      if (item.error) {
        if (item.error instanceof SimulatedCrash) throw item.error
        if (item.error instanceof FlowError && item.error.code === ERROR_CODES.E_JOURNAL_WRITE_FAILED) throw item.error
        if (item.error instanceof FlowError && item.error.code === ERROR_CODES.E_RUN_INVALID_STATE) throw item.error
        // URE/T-U07b（P1-1 修复，仅 run 级标记传播）：_runNodeTask 的 runLevel rethrow（6173 一带）在
        // 本批提交处不得被 _commitFailure 的节点级 onError/retry 策略消化（U-R04a/UB-8：根 run 预算
        // 耗尽是 run 级事实）。与 E_RUN_INVALID_STATE 同一上抛通道：逃出 _executeConcurrent → run()
        // catch → _markRunningFailed + run/ended。串行 lane 无此二道口（5245 直接上抛）。
        // 3d 面隔离（Lead 13:18）：_commitSettleBatch 两面共用，直通仅限 dag 面——flow 面并发 lane 里
        // 带 runLevel 标记的错误（如执行器抛出的 gate 拒绝形状）保持 8100335 原通道：经 _commitFailure
        // 落节点级 onError 策略（[R5] 探针钉住：continue-null → COMPLETED_WITH_ERRORS）。flow_* 面零变化。
        if (c.engineFace === 'dag' && item.error instanceof FlowError && /** @type {any} */ (item.error.details)?.runLevel === true) throw item.error
        const normalized = normalizeError(item.error, { fallbackCode: ERROR_CODES.E_NODE_FAILED })
        const failure = await this._commitFailure(c, item.nodeId, normalized, {
          attempt: c.nodeStates.get(item.nodeId)?.attempts || 1,
          durationMs: 0,
        })
        if (failure !== null && primaryFailure === null) primaryFailure = failure
        continue
      }
      const outcome = item.outcome
      if (outcome === null || outcome === undefined) continue
      if (outcome.kind === 'success') {
        const failure = await this._commitSuccess(c, item.nodeId, outcome)
        if (failure !== null && primaryFailure === null) primaryFailure = failure
      } else if (outcome.kind === 'prefail') {
        const state = c.nodeStates.get(item.nodeId)
        state.attempts += 1
        const failure = await this._commitFailure(c, item.nodeId, outcome.error, { attempt: state.attempts, durationMs: 0 })
        if (failure !== null && primaryFailure === null) primaryFailure = failure
      } else if (outcome.kind === 'failure') {
        const failure = await this._commitFailure(c, item.nodeId, outcome.error, {
          attempt: outcome.attempt,
          durationMs: outcome.durationMs ?? 0,
        })
        if (failure !== null && primaryFailure === null) primaryFailure = failure
      } else if (outcome.kind === 'gate-suspend') {
        // M1/T7：gate 挂起（节点 waiting；run 主循环检测 c.suspendedGates 后停下并返回 SUSPENDED）
        this._commitGateSuspend(c, item.nodeId, outcome)
      } else if (outcome.kind === 'child-suspend') {
        // URE/T-U07b（仅 dag 面）：子计划挂起（waiting-child / waiting-gate）——设计 §2-5 要求父节点落
        // node/settled{status:'waiting', statusDetail, childFailure}（与 M1 gate 挂起不落 settled 不同）；
        // 计划保持 open，run 主循环随后按 suspendedGates 收敛返回 SUSPENDED。
        const state = c.nodeStates.get(item.nodeId)
        state.status = NODE_STATUS_WAITING
        state.durationMs = outcome.durationMs ?? 0
        if (outcome.gate !== null && outcome.gate !== undefined) {
          // waiting-gate：ask 门登记进挂起表（子层门已由子层 lane 登记——suspendedGates 为 run 级共享）。
          c.suspendedGates.set(outcome.gate.gateId, outcome.gate)
        }
        this._record(
          c,
          JOURNAL_EVENT.NODE_SETTLED,
          {
            nodeId: item.nodeId,
            attempt: outcome.attempt,
            status: 'waiting',
            statusDetail: outcome.statusDetail,
            childFailure: outcome.childFailure ?? null,
            ...(outcome.gate !== null && outcome.gate !== undefined ? { gate: this._gateSummary(outcome.gate) } : {}),
            durationMs: outcome.durationMs ?? 0,
            sessionId: state.sessionId ?? null,
          },
          item.nodeId,
          { attempt: outcome.attempt },
        )
      } else if (outcome.kind === 'gate-rejected') {
        // M1/T7：reject 无回退分支 / onTimeout=fail → 节点 failed + 出边 NOT_TAKEN + 下游级联 SKIPPED
        const failure = this._commitGateRejected(c, item.nodeId, outcome)
        if (failure !== null && primaryFailure === null) primaryFailure = failure
      }
      // kind='adopted'：_tryAdopt 内已落账（node/adopted + node/settled + 变量 + 边），此处无操作
    }
    if (primaryFailure !== null) {
      await this._abortInFlight(c)
      throw primaryFailure
    }
  }

  /**
   * 提交一次成功：状态 + node/settled + varWrites + 出边（edge/selected）+ afterNodeSettled 钩子。
   * 返回 `FlowError | null`：出边全不成立（onNoMatch=fail）属 run 级失败，按主错误上抛（同串行语义）。
   */
  async _commitSuccess(c, nodeId, outcome) {
    const node = c.graph.nodeById.get(nodeId)
    const state = c.nodeStates.get(nodeId)
    state.status = NODE_STATUS.SUCCEEDED
    state.output = outcome.raw
    state.outputs = outcome.outputs
    state.error = null
    state.sessionId = outcome.sessionId ?? state.sessionId
    state.durationMs = outcome.durationMs ?? 0
    for (const [name, value] of Object.entries(outcome.varWrites ?? {})) c.variables[name] = value
    this._record(
      c,
      JOURNAL_EVENT.NODE_SETTLED,
      {
        nodeId,
        attempt: outcome.attempt,
        status: 'succeeded',
        output: outcome.raw,
        outputs: outcome.outputs,
        varWrites: outcome.varWrites ?? {},
        sessionId: state.sessionId ?? null,
        stopReason: outcome.stopReason ?? 'completed',
        // URE/T-U07b（仅 dag 面）：子计划收口附注（降级 'degraded' / 带病 'succeeded-with-failure'）。
        ...(outcome.subplanStatusDetail !== null && outcome.subplanStatusDetail !== undefined
          ? { statusDetail: outcome.subplanStatusDetail }
          : {}),
        ...(outcome.subplanChildFailure !== null && outcome.subplanChildFailure !== undefined
          ? { childFailure: outcome.subplanChildFailure }
          : {}),
        ...(outcome.judgeFallback !== null && outcome.judgeFallback !== undefined
          ? {
              fallback: true,
              fallbackVar: outcome.judgeFallback.fallbackVar,
              fallbackReason: outcome.judgeFallback.fallbackReason,
            }
          : {}),
        ...(outcome.meta !== undefined ? { meta: jsonSafe(outcome.meta, `节点 ${nodeId} meta`) } : {}),
        ...(outcome.gate !== undefined && outcome.gate !== null ? { gate: this._gateSummary(outcome.gate) } : {}),
        durationMs: outcome.durationMs ?? 0,
      },
      nodeId,
      { attempt: outcome.attempt },
    )
    try {
      if (outcome.routeTo !== undefined && outcome.routeTo !== null) {
        // M1/T7：gate reject/onTimeout 回退分支——只选中 gate→to 边，其余 NOT_TAKEN
        this._resolveGateRouteEdges(c, node, outcome.routeTo)
      } else {
        this._resolveOutEdges(c, node, outcome.raw, state.lastInput ?? {})
      }
    } catch (edgeError) {
      if (edgeError instanceof FlowError) {
        // 边条件全不成立（onNoMatch=fail）属 run 级失败：节点已成功落账，不重复 settle
        return new FlowError(edgeError.code, edgeError.message, { ...(edgeError.details ?? {}), runLevel: true })
      }
      throw edgeError
    }
    await c.hooks.afterNodeSettled?.(nodeId, outcome.attempt)
    return null
  }

  /**
   * 提交一次失败（node/settled + 失败策略）。
   * @returns {FlowError | null} stop 策略返回主错误（由批提交统一上抛）；continue-null 返回 null。
   */
  async _commitFailure(c, nodeId, error, meta = {}) {
    const node = c.graph.nodeById.get(nodeId)
    const state = c.nodeStates.get(nodeId)
    const policy = node?.config?.onError ?? 'stop'
    const attempt = meta.attempt ?? state.attempts ?? 1
    const durationMs = meta.durationMs ?? 0
    state.status = NODE_STATUS.FAILED
    state.error = error
    state.output = null
    state.outputs = {}
    state.durationMs = durationMs
    this._record(
      c,
      JOURNAL_EVENT.NODE_SETTLED,
      { nodeId, attempt, status: 'failed', error, policy, durationMs, sessionId: state.sessionId ?? null },
      nodeId,
      { attempt },
    )
    if (policy === 'continue-null') {
      c.softFailures.push({ nodeId, kind: 'node_failed', code: error.code, message: error.message })
      // 继续语义：出边按 null 结果求值（无 when 的边照常选中）
      this._resolveOutEdges(c, node, null, state.lastInput ?? {})
      return null
    }
    return new FlowError(error.code, error.message, { ...(error.details ?? {}), nodeId, policy })
  }

  /**
   * M1/T7：提交 gate 挂起（node 状态 waiting；不写 node/settled；run 主循环随后返回 SUSPENDED）。
   * 挂起**不是终态**：resume 见 journal 的 pending gate 走 gate 语义继续。
   */
  _commitGateSuspend(c, nodeId, outcome) {
    const state = c.nodeStates.get(nodeId)
    state.status = NODE_STATUS_WAITING
    const gate = outcome.gate
    c.gates.set(gate.gateId, gate)
    c.suspendedGates.set(gate.gateId, gate)
  }

  /**
   * M1/T7：提交 gate 拒绝/超时失败（A46：节点 failed + 出边 NOT_TAKEN + 下游级联 SKIPPED；
   * 返回主错误由批提交统一上抛 → run FAILED `E_GATE_REJECTED` / `E_GATE_TIMEOUT`）。
   * @returns {FlowError}
   */
  _commitGateRejected(c, nodeId, outcome) {
    const node = c.graph.nodeById.get(nodeId)
    const state = c.nodeStates.get(nodeId)
    const attempt = outcome.attempt ?? state.attempts ?? 1
    const durationMs = outcome.durationMs ?? 0
    state.status = NODE_STATUS.FAILED
    state.error = outcome.error
    state.output = null
    state.outputs = {}
    state.durationMs = durationMs
    this._record(
      c,
      JOURNAL_EVENT.NODE_SETTLED,
      {
        nodeId,
        attempt,
        status: 'failed',
        error: outcome.error,
        durationMs,
        sessionId: state.sessionId ?? null,
        ...(outcome.gate !== undefined && outcome.gate !== null ? { gate: this._gateSummary(outcome.gate) } : {}),
      },
      nodeId,
      { attempt },
    )
    this._markGateFailureEdges(c, node)
    return new FlowError(outcome.error.code, outcome.error.message, {
      ...(outcome.error.details ?? {}),
      nodeId,
      policy: node?.config?.onError ?? 'stop',
    })
  }

  /**
   * 单个节点的并发执行任务（含 adopt / 重试 / 超时 / 背压）：
   * **不提交**共享状态与终态（成功/失败都作为 outcome 返回，由步末批提交按逻辑序应用）。
   * @returns {Promise<{ kind: string, attempt?: number, error?: any, durationMs?: number }>}
   */
  async _runNodeTask(c, node, state) {
    const config = node.config ?? {}
    // 1) 前置门禁 + 输入解析（纯读；失败 → prefail，提交时按 _failNodeBeforeStart 语义落账）
    /** @type {Record<string, unknown>} */
    let input
    try {
      this._checkRequireVars(c, node)
      input = this._resolveInputs(c, node)
      state.lastInput = input
    } catch (err) {
      if (err instanceof SimulatedCrash) throw err
      return { kind: 'prefail', error: normalizeError(err), durationMs: 0 }
    }
    // URE/T-U18（仅 dag 面）：verify 下限前置校验——弱化 = prefail（零会话；E_VERIFY_WEAKENED 不重试），先于 adopt 探测。
    if (c.engineFace === 'dag') {
      const verify = this._resolveVerifyPlan(c, node)
      if (!verify.ok) return { kind: 'prefail', durationMs: 0, error: verify.error }
    }
    // 2) 执行器解析 + adopt 探测（原生类型不需要；human_gate 不经执行器）
    let executor = null
    if (node.type === 'human_gate') {
      // approval 不可用 → prefail（E_APPROVAL_UNAVAILABLE；无 node/start、无 gate/opened、不起会话）
      try {
        this._ensureApprovalAvailable(c, node)
      } catch (err) {
        if (err instanceof SimulatedCrash) throw err
        return { kind: 'prefail', durationMs: 0, error: normalizeError(err) }
      }
    } else if (!NATIVE_TYPES.has(node.type)) {
      executor = this._resolveExecutor(node)
      if (!executor) {
        const code = RESERVED_TYPES.has(node.type) ? ERROR_CODES.E_NODE_UNSUPPORTED : ERROR_CODES.E_NODE_EXECUTOR_MISSING
        return {
          kind: 'prefail',
          durationMs: 0,
          error: {
            code,
            message:
              code === ERROR_CODES.E_NODE_UNSUPPORTED
                ? `节点类型 "${node.type}" 在 MVP 中未实现执行器（校验层预留）`
                : `节点 ${node.id} 未注册执行器 "${config.executor ?? 'default'}"`,
            details: { nodeId: node.id, type: node.type },
          },
        }
      }
      if (state.sessionId) {
        const adopted = await this._tryAdopt(c, node, executor, state, input)
        if (adopted) return { kind: 'adopted' }
      }
    }
    // 3) attempt 循环（重试/背压；成功与失败都返回 outcome，不提交终态）
    // M1/T8（D15 relaxed 差异②）：节点生效档=relaxed 时 retry 上限 ×2（仍受 maxRetriesTotal /
    // maxNodeExecutions 硬帽：预算检查在下方独立执行，不随档位放开 → HB-7）。
    const baseMaxAttempts = 1 + effectiveRetryMax({ declaredMax: config.retry?.max, nodeTier: this._nodeTier(c, node), relaxed: c.permissions?.relaxed })
    const backoffMs = config.retry?.backoffMs ?? 0
    if (!Number.isInteger(state.backpressureAttempts)) state.backpressureAttempts = 0
    for (;;) {
      if (c.signal.aborted) throw this._cancelledError(c, node, state.attempts + 1)
      this._checkWallClock(c)
      const attempt = state.attempts + 1
      state.attempts = attempt
      this._checkNodeExecutionBudget(c)
      const attemptStart = c.clock.now()
      const startEntry = this._record(
        c,
        JOURNAL_EVENT.NODE_START,
        { nodeId: node.id, attempt, inputHash: sha256Hex(canonicalJson(input)) },
        node.id,
        { attempt },
      )
      state.lastStartSeq = startEntry?.seq ?? null
      try {
        await c.hooks.afterNodeStart?.(node.id, attempt)
        // URE/T-U17（仅 dag 面）：取消后不再派生会话（U-18）。
        if (c.engineFace === 'dag') assertRunActive(c, 'spawn', { node, attempt })
        let raw
        let sessionId = state.sessionId
        let stopReason = 'completed'
        let meta
        /** @type {null | { gate: any, settlement: any }} */
        let gateOutcome = null
        /** @type {null | { fallbackVar: string | null, fallbackReason: string }} */
        let judgeFallback = null
        // URE/T-U07b（仅 dag 面）：子计划收口附注（成功 = null；随 success outcome 交给批提交）。
        let subplanStatusDetail = null
        let subplanChildFailure = null
        if (node.type === 'human_gate') {
          const gateAttempt = await this._runGateAttempt(c, node, state, input, attempt)
          if (gateAttempt.kind === 'suspend') {
            return {
              kind: 'gate-suspend',
              attempt,
              durationMs: Math.max(0, c.clock.now() - attemptStart),
              gate: gateAttempt.gate,
            }
          }
          if (gateAttempt.settlement.kind === 'fail') {
            return {
              kind: 'gate-rejected',
              attempt,
              durationMs: Math.max(0, c.clock.now() - attemptStart),
              error: this._gateFailureError(gateAttempt.gate, gateAttempt.settlement),
              gate: gateAttempt.gate,
            }
          }
          gateOutcome = gateAttempt
          raw = this._gateNodeRaw(gateAttempt.gate)
          stopReason = gateAttempt.gate.decision === 'timeout' ? 'gate-timeout' : 'gate-approved'
        } else if (NATIVE_TYPES.has(node.type)) {
          const native = this._invokeNative(c, node, input)
          raw = native.raw
          stopReason = native.stopReason
        } else {
          const invoked = await this._invokeExecutor(c, node, executor, input, attempt)
          if (c.engineFace === 'dag' && isCancelRequested(c)) {
            // URE/T-U17（仅 dag 面）：执行器已返回、但 run 在此期间被取消 → 真实结果不应用
            // （不写 state/变量/node-settled），先留痕 `late/resultDropped` 再按取消收口。
            this._record(
              c,
              JOURNAL_EVENT.LATE_RESULT_DROPPED,
              buildLateDroppedPayload(c, {
                nodeId: node.id,
                attempt,
                startSeq: state.lastStartSeq,
                outcomeKind: invoked.fallback === true ? 'fallback' : 'succeeded',
              }),
            )
            const lateCancel = cancelErrorInfo(c, { node, attempt, phase: 'settle' })
            throw new FlowError(lateCancel.code, lateCancel.message, lateCancel.details)
          }
          if (invoked.fallback === true) {
            judgeFallback = { fallbackVar: invoked.fallbackVar, fallbackReason: invoked.fallbackReason }
            raw = null
            sessionId = invoked.sessionId ?? state.sessionId
            meta = invoked.meta
          } else {
            raw = invoked.raw
            sessionId = invoked.sessionId ?? state.sessionId
            stopReason = invoked.stopReason
            meta = invoked.meta
          }
        }
        /** @type {Record<string, unknown>} */
        let outputs = {}
        /** @type {Record<string, unknown>} */
        let varWrites = {}
        if (judgeFallback !== null) {
          varWrites = judgeFallback.fallbackVar !== null ? { [judgeFallback.fallbackVar]: true } : {}
        } else {
          raw = jsonSafe(raw, `节点 ${node.id} 原始输出`)
          if (config.outputSchema) {
            const check = validateJsonSchema(config.outputSchema, raw, '$')
            if (!check.valid) {
              flowError(ERROR_CODES.E_GATE_OUTPUT_SCHEMA, `节点 ${node.id} 输出未通过 JSON Schema 校验`, {
                nodeId: node.id,
                attempt,
                violations: check.errors,
              })
            }
          }
          outputs = this._resolveOutputs(c, node, raw, input)
          varWrites = this._resolveVarWrites(c, node, raw)
        }
        // —— URE/T-U07b（设计 §2-2/§2-3，仅 dag 面）：声明式子计划（并发 lane）——
        // 与串行 lane 同一收口函数 _runChildPlan（D2 复用）；本 lane 不提交共享状态，挂起/降级/合成结果
        // 全部随 outcome 交给步末批提交（_commitSettleBatch / _commitSuccess）按逻辑序应用。
        if (c.engineFace === 'dag' && node.config?.subplan?.mode === 'declared') {
          const subplanOutcome = await this._runChildPlan(c, node, state, attempt, { ownOutput: raw, input })
          if (subplanOutcome.kind === 'suspended') {
            // waiting-child / waiting-gate：父节点挂起（计划保持 open；不写 plan/closed）。
            return {
              kind: 'child-suspend',
              attempt,
              durationMs: Math.max(0, c.clock.now() - attemptStart),
              statusDetail: subplanOutcome.statusDetail,
              childFailure: subplanOutcome.childFailure,
              gate: subplanOutcome.gate ?? null,
            }
          }
          raw = subplanOutcome.output
          subplanStatusDetail = subplanOutcome.statusDetail
          subplanChildFailure = subplanOutcome.childFailure
          if (subplanOutcome.statusDetail === SUBPLAN_STATUS_DETAILS.DEGRADED) {
            c.softFailures.push({
              nodeId: node.id,
              kind: 'subplan_degraded',
              code: subplanOutcome.childFailure?.code ?? null,
              message: subplanOutcome.childFailure?.message ?? null,
            })
          }
        }
        const durationMs = Math.max(0, c.clock.now() - attemptStart)
        state.sessionId = sessionId ?? state.sessionId
        // M1/T7：gate 成功结算信息随 outcome 交给步末批提交（routeTo = reject/onTimeout 回退分支）
        const gateCommit =
          gateOutcome !== null
            ? { gate: gateOutcome.gate, ...(gateOutcome.settlement.kind === 'route' ? { routeTo: gateOutcome.settlement.routeTo } : {}) }
            : {}
        return {
          kind: 'success',
          attempt,
          durationMs,
          raw,
          outputs,
          varWrites,
          sessionId: state.sessionId ?? null,
          stopReason,
          meta,
          judgeFallback,
          ...(subplanStatusDetail !== null ? { subplanStatusDetail } : {}),
          ...(subplanChildFailure !== null ? { subplanChildFailure } : {}),
          ...gateCommit,
        }
      } catch (err) {
        if (err instanceof SimulatedCrash) throw err
        const durationMs = Math.max(0, c.clock.now() - attemptStart)
        /** @type {any} */
        let info
        if (err instanceof FlowError) {
          info = { code: err.code, message: err.message, details: err.details ?? {} }
        } else {
          info = normalizeError(err, { fallbackCode: ERROR_CODES.E_NODE_FAILED })
        }
        if (info.code === ERROR_CODES.E_JOURNAL_WRITE_FAILED) throw new FlowError(info.code, info.message, info.details)
        if (/** @type {any} */ (info.details)?.runLevel === true) {
          throw new FlowError(info.code, info.message, info.details)
        }
        if (c.wallClockExceeded) {
          return {
            kind: 'failure',
            attempt,
            durationMs,
            error: {
              code: ERROR_CODES.E_GATE_BUDGET_DURATION,
              message: `run 总耗时超过预算 maxWallClockMs=${c.budgets.maxWallClockMs}`,
              details: { budget: 'maxWallClockMs', limit: c.budgets.maxWallClockMs, nodeId: node.id },
            },
          }
        }
        if (info.code === ERROR_CODES.E_NODE_CANCELLED || c.signal.aborted) throw this._cancelledError(c, node, attempt)
        const causeCode = /** @type {any} */ (info.details)?.causeCode
        const backpressure = BACKPRESSURE_CODES.has(String(causeCode)) || BACKPRESSURE_CODES.has(String(info.code))
        const upstreamRetryable =
          typeof (/** @type {any} */ (err))?.retryable === 'boolean'
            ? /** @type {any} */ (err).retryable
            : /** @type {any} */ (info.details)?.retryable
        const retryable = upstreamRetryable !== false && !NON_RETRYABLE_CODES.has(info.code)
        if (backpressure && state.backpressureAttempts < BACKPRESSURE_MAX_ATTEMPTS) {
          // 背压：退避重试（不判失败、不计重试预算；最多 BACKPRESSURE_MAX_ATTEMPTS 次）
          state.backpressureAttempts += 1
          const delayMs = Math.min(
            BACKPRESSURE_BASE_DELAY_MS * 2 ** (state.backpressureAttempts - 1),
            BACKPRESSURE_MAX_DELAY_MS,
          )
          this._record(
            c,
            JOURNAL_EVENT.NODE_RETRY,
            { nodeId: node.id, attempt, nextAttempt: attempt + 1, delayMs, error: info, backpressure: true, ...this._budgetSnapshot(c) },
            node.id,
            { attempt },
          )
          if (delayMs > 0) await c.clock.sleep(delayMs)
          continue
        }
        if (!backpressure && retryable && attempt < baseMaxAttempts) {
          if (c.stats.retries + 1 > c.budgets.maxRetriesTotal) {
            flowError(
              ERROR_CODES.E_GATE_BUDGET_RETRIES,
              `重试次数超过预算 maxRetriesTotal=${c.budgets.maxRetriesTotal}（节点 ${node.id}）`,
              { budget: 'maxRetriesTotal', limit: c.budgets.maxRetriesTotal, nodeId: node.id },
            )
          }
          c.stats.retries += 1
          this._record(
            c,
            JOURNAL_EVENT.NODE_RETRY,
            { nodeId: node.id, attempt, nextAttempt: attempt + 1, delayMs: backoffMs, error: info, ...this._budgetSnapshot(c) },
            node.id,
            { attempt },
          )
          if (backoffMs > 0) await c.clock.sleep(backoffMs)
          continue
        }
        return { kind: 'failure', attempt, durationMs, error: { code: info.code, message: info.message, details: info.details ?? {} } }
      }
    }
  }

  /**
   * 取消/失败时的在跑节点收尾（A53/A54）：等待任务结束（节点级 signal 已由 run 级 abort 传播）、
   * 按逻辑序（rank,nodeId）补记终态（failed + E_RUN_CANCELLED），保证"无新 node/start + 终态可见"。
   */
  async _abortInFlight(c) {
    // URE/T-U31（仅 dag 面，AI-17）：run 级取消的传播留痕——锚点（cancel/requested）先落（幂等补记），
    // 再记 `cancel/propagated`（在跑会话清单；通常已在锚点落定时记过，此处兜底：执行器未响应 abort 的在跑会话）。
    // 仅 run 级取消（锚点存在）才记；「stop 失败取消兄弟」（run 级未 abort）不属取消通道，不记。
    if (c.engineFace === 'dag') {
      this._recordCancelRequested(c)
      this._recordCancelPropagated(c)
    }
    // 丢弃未提交的 settle 结果（取消时统一按"在跑节点"落 failed/cancelled）
    // URE/T-U17（仅 dag 面）：丢弃前先对「迟到的真实结果」逐条留痕 late/resultDropped（不静默）。
    this._dropLateSettles(c)
    c.settleQueue = []
    const runningIds = [...c.running.keys()].sort((left, right) => {
      const rankLeft = c.ranks.get(left) ?? 0
      const rankRight = c.ranks.get(right) ?? 0
      if (rankLeft !== rankRight) return rankLeft - rankRight
      return compareStrings(left, right)
    })
    const promises = runningIds.map((nodeId) => c.running.get(nodeId)?.promise ?? null).filter((promise) => promise !== null)
    // run 级 abort 已触发各节点 _invokeExecutor 的 listener → 节点级 signal abort；
    // stop 失败取消兄弟（run 级未 abort）时，这里显式 abort 节点级 controller（恰一次）。
    for (const nodeId of runningIds) {
      const nodeController = c.nodeControllers.get(nodeId)
      if (nodeController !== undefined && !nodeController.signal.aborted) nodeController.abort(c.signal.reason ?? 'sibling-cancelled')
    }
    await Promise.all(promises.map((promise) => promise.catch(() => {})))
    // URE/T-U17（仅 dag 面）：在跑任务收尾时可能又推入迟到结果（执行器未响应 abort 而正常返回）——同样先留痕。
    this._dropLateSettles(c)
    c.settleQueue = []
    for (const nodeId of runningIds) {
      const state = c.nodeStates.get(nodeId)
      if (!state || state.status !== NODE_STATUS.RUNNING) continue
      const attempt = state.attempts || 1
      const error = {
        code: c.wallClockExceeded ? ERROR_CODES.E_GATE_BUDGET_DURATION : ERROR_CODES.E_RUN_CANCELLED,
        message: c.wallClockExceeded
          ? `run 总耗时超过预算 maxWallClockMs=${c.budgets.maxWallClockMs}`
          : `run 被取消：${String(c.signal.reason ?? '')}`,
        details: { nodeId, attempt },
      }
      state.status = NODE_STATUS.FAILED
      state.error = error
      state.output = null
      state.outputs = {}
      state.durationMs = 0
      this._record(
        c,
        JOURNAL_EVENT.NODE_SETTLED,
        { nodeId, attempt, status: 'failed', error, durationMs: 0, sessionId: state.sessionId ?? null },
        nodeId,
        { attempt },
      )
    }
  }

  /** run/ended.stats（A49/A51）：并发峰值 + permutationDigest（事件多重集 canonical 摘要）。 */
  _runStats(c) {
    return {
      nodeExecutions: c.stats.nodeExecutions,
      retries: c.stats.retries,
      durationMs: Math.max(0, c.clock.now() - c.runStart),
      maxObservedConcurrency: Math.max(1, c.maxObservedConcurrency || 1),
      permutationDigest: permutationDigest(c.entryLog),
      // M1/T8（ADR-012 规则 6）：run/ended.stats.permTier 汇总（生效档位快照）
      permTier: c.effectiveTier ?? 'safe',
    }
  }

  /** 组装 run 结果对象（engine / factory 共用）。 */
  /**
   * URE/T-U24（`docs/17` AC-FR-U01-2）：计划层 `tree` 概要——节点数 + 各终态计数（每层结果按 `path` 可寻址）。
   * 不变量：`terminalCounts` 三项之和 + `unreached`（未到达终态的节点数）= `nodeCount`——失败 / 取消 / 挂起时
   * 没跑到的节点如实计为 `unreached`，不被计成任何终态。
   * URE/T-U07b：`children` = 本帧直接子计划的树条目（`_runChildPlan` 按开设计划序登记——子层条目
   * {runId,path,depth,status,nodeCount,terminalCounts,unreached,children,result} 带 `result`；根条目保持 T-U24 9 键）。
   */
  _planTree(c, status) {
    /** @type {Record<string, number>} */
    const terminalCounts = { [NODE_STATUS.SUCCEEDED]: 0, [NODE_STATUS.FAILED]: 0, [NODE_STATUS.SKIPPED]: 0 }
    let unreached = 0
    for (const node of c.flow.nodes) {
      const nodeStatus = c.nodeStates.get(node.id)?.status ?? NODE_STATUS.PENDING
      if (Object.prototype.hasOwnProperty.call(terminalCounts, nodeStatus)) terminalCounts[nodeStatus] += 1
      else unreached += 1
    }
    return {
      runId: c.runId,
      path: c.runPath,
      depth: c.scope?.depth ?? 0,
      status,
      nodeCount: c.flow.nodes.length,
      terminalCounts,
      unreached,
      children: Array.isArray(c.planRecords) ? c.planRecords : [],
    }
  }

  _buildResult(c, status, result, error, extra = {}) {
    const durationMs = Math.max(0, c.clock.now() - c.runStart)
    c.stats.durationMs = durationMs
    /** @type {Record<string, any>} */
    const nodes = {}
    for (const node of c.flow.nodes) {
      const state = c.nodeStates.get(node.id)
      nodes[node.id] = {
        nodeId: node.id,
        type: node.type,
        title: node.title,
        status: state?.status ?? NODE_STATUS.PENDING,
        attempts: state?.attempts ?? 0,
        output: state?.output ?? null,
        outputs: state?.outputs ?? {},
        error: state?.error ?? null,
        sessionId: state?.sessionId ?? null,
        durationMs: state?.durationMs ?? 0,
        adopted: state?.adopted ?? false,
        // M1/T8（ADR-012 规则 6）：nodes[].permTier（节点级生效档；非受控节点 = 流程级）
        permTier: nodeTierOf(c.permissions, node.id),
      }
    }
    return {
      runId: c.runId,
      flowId: c.flow.id,
      flowName: c.flow.title,
      engine: 'flow-core',
      engineVersion: this.engineVersion,
      status,
      result,
      outputs: result,
      variables: cloneJson(c.variables),
      nodes,
      nodeList: c.flow.nodes.map((node) => nodes[node.id]),
      // M1/T8（ADR-012）：冻结权限载荷（唯一权威）+ flow_status 回显形状 + 读侧 fallback 标记。
      permissions: cloneJson(c.permissions ?? forcedSafePermissions()),
      permTier: permissionView(c.permissions),
      callerOrigin: c.permissions?.callerOrigin ?? 'unknown',
      ...(c.permTierFallback ? { permTierFallback: c.permTierFallback } : {}),
      edges: c.graph.edges.map((edge) => ({
        from: edge.from,
        to: edge.to,
        selected: c.edgeStates.get(edgeKey(edge)) === EDGE_STATUS.TAKEN,
      })),
      stats: {
        nodeExecutions: c.stats.nodeExecutions,
        retries: c.stats.retries,
        durationMs,
        ...(c.runStats !== null && c.runStats !== undefined
          ? {
              maxObservedConcurrency: c.runStats.maxObservedConcurrency,
              permutationDigest: c.runStats.permutationDigest,
            }
          : {}),
      },
      error: error ?? null,
      // M1/T7（ADR-014）：gate 生命周期投影（SUSPENDED 时含 open gate；resume/收口后含已决/取消记录）。
      // `expired` 是**读侧派生标记**（不写 journal，ADR-014 规则 4 惰性超时）。
      ...(c.gates instanceof Map && c.gates.size > 0 ? { gates: [...c.gates.values()].map((gate) => gateView(gate, c.clock.now())) } : {}),
      // URE/T-U24（`16` U-R01a；`17` AC-FR-U01-2）：`dag` 面带计划层返回契约的 `tree`（`flow` 面保持 M1 形状不变）。
      ...(c.engineFace === 'dag' ? { tree: this._planTree(c, status) } : {}),
      // PR-04（D-14）：cycle 域只读投影（仅 dag 面 + 有域才出现；`flow` 面结果零变化）。
      ...(c.engineFace === 'dag' && Array.isArray(c.cycleRegions) && c.cycleRegions.length > 0
        ? {
            cycles: c.cycleRegions.map((region) => ({
              regionId: region.regionId,
              entryId: region.entryId,
              backEdge: { from: region.backEdge.from, to: region.backEdge.to, maxTraversals: region.backEdge.maxTraversals },
              traversals: region.traversals,
              iteration: region.iteration,
              status: region.status,
              ...(region.status === 'exited' && region.exitReason !== undefined ? { reason: region.exitReason } : {}),
            })),
          }
        : {}),
      journal: { path: c.journal.filePath, entries: c.journal.seq, lastSeq: c.journal.seq },
      flowHash: c.flowHash,
      startedAt: new Date(c.runStart).toISOString(),
      endedAt: new Date(c.runStart + durationMs).toISOString(),
      events: c.bus.drain(),
      alreadyCompleted: extra.alreadyCompleted === true,
      resolvedFromJournal: extra.resolvedFromJournal === true,
    }
  }

  /**
   * 新建并执行一次 run。
   * @param {any} flowInput 原始 DSL 或 {flow, graph}
   * @param {RunOptions} [options]
   * @returns {Promise<RunResult>}
   */
  /**
   * URE/T-U02：解析并冻结「引擎面 + 递归身份 + 观测槽位」（docs/16 U-R03 / docs/20 AI-9 / UB-14）。
   * 在创建 journal/取锁之前调用：非法值 → `E_USAGE` fail-closed（零副作用，不静默钳）。
   * - `engineFace` ∈ {flow, dag}，缺省 `flow`（由入口工具 mint；`flow_run`→flow、`dag_run`→dag）；
   * - `path` 形状由 `isValidPathShape` 校验，根 run 恒 `/`；根不得带 parentRunId，子路径必须带；
   * - `coreSha256` / `queuedAt` 为可选槽位（null = 未提供），内核不自读源码、不自行计时；
   * - `grants` / `toolsAllowed`（U-ADR-015，T-U28）：dag 面由授权闭包派生（拒绝表剥离；未声明 = 空闭集），flow 面恒 null；
   * - `initiatorSessionId`（URE/T-U22，P-5）：仅 dag 面解析——发起本 run 的调用方会话 id（读授权归属锚点，
   *   落 run/created.payload；无调用方身份 = null）；flow 面恒 null、不落键（M1 journal 形状不变）。
   * @param {RunOptions} options
   * @returns {{ engineFace: 'flow'|'dag', parentRunId: string|null, path: string, coreSha256: string|null, queuedAt: number|null, grants: string[]|null, toolsAllowed: string[]|null, maxSessionDepth: number, initiatorSessionId: string|null }}
   */
  _resolveRunIdentity(options) {
    const engineFace = options.engineFace ?? 'flow'
    if (!ENGINE_FACES.includes(engineFace)) {
      flowError(ERROR_CODES.E_USAGE, `engineFace 非法：${JSON.stringify(options.engineFace)}（闭集 ${ENGINE_FACES.join('|')}）`, { engineFace: options.engineFace ?? null })
    }
    const path = options.path ?? '/'
    if (!isValidPathShape(path)) {
      flowError(ERROR_CODES.E_USAGE, `path 形状非法：${JSON.stringify(options.path)}（须为 /a/b，段非空且无 . 或 ..）`, { path: options.path ?? null })
    }
    const parentRunId = typeof options.parentRunId === 'string' && options.parentRunId !== '' ? options.parentRunId : null
    if (path === '/' && parentRunId !== null) {
      flowError(ERROR_CODES.E_USAGE, '根 run（path "/"）不得带 parentRunId', { path, parentRunId })
    }
    if (path !== '/' && parentRunId === null) {
      flowError(ERROR_CODES.E_USAGE, `子路径 run（path "${path}"）必须带 parentRunId`, { path })
    }
    const coreSha256 = typeof options.coreSha256 === 'string' && options.coreSha256 !== '' ? options.coreSha256 : null
    const queuedAt = Number.isFinite(/** @type {any} */ (options.queuedAt)) ? /** @type {number} */ (options.queuedAt) : null
    const toolAllowance = this._resolveToolAllowance(options, /** @type {'flow' | 'dag'} */ (engineFace))
    // URE/T-U09：剩余会话层数（18 §3：5 − depth）——仅 dag 面读取调用方声明；缺省 = 宿主上限 5（根层）。
    // 非法值 → E_USAGE（零副作用）。只进运行期上下文，不落 run/created.payload（落账归 T-U18 plan/opened.depthBudget）。
    const maxSessionDepth = this._resolveMaxSessionDepth(options.maxSessionDepth, /** @type {'flow'|'dag'} */ (engineFace))
    // URE/T-U22（P-5，仅 dag 面）：发起会话 id——读授权（list/status 归属过滤）的归属锚点。位置在
    // grants / maxSessionDepth 校验之后（既有负例首报错误次序不变）；非法调用方身份沿 _resolveCallerIdentity
    // 既有 E_USAGE（零副作用）；两者都未给 → null（调用方身份未知：内核无从判定，不拦截）。
    const initiatorSessionId = engineFace === 'dag' ? this._initiatorSessionIdOf(options) : null
    return {
      engineFace: /** @type {'flow'|'dag'} */ (engineFace),
      parentRunId,
      path,
      coreSha256,
      queuedAt,
      grants: toolAllowance.grants,
      toolsAllowed: toolAllowance.toolsAllowed,
      maxSessionDepth,
      initiatorSessionId,
    }
  }

  /**
   * URE/T-U22（P-5）：解析发起会话 id（仅 dag 面调用）。
   * `_resolveCallerIdentity` 返回 null（两者都未给）→ null；否则 `callerSessionId ?? lineage[0] ?? null`。
   * @param {{ callerSessionId?: unknown, callerLineage?: unknown }} options
   * @returns {string | null}
   */
  _initiatorSessionIdOf(options) {
    const identity = this._resolveCallerIdentity(options)
    if (identity === null) return null
    return identity.callerSessionId ?? identity.lineage[0] ?? null
  }

  /**
   * URE/T-U28（U-ADR-015）：解析节点工具授权——**仅 `dag` 面**：由根授权闭包（`grants`，或旧的显式 `toolsAllowed`）
   * 派生白名单（剥离拒绝表，见 `tool-allowlist.js`）；未声明 = 空闭集（fail-closed：不放行任何工具）。
   * 位置 = 取锁 / 建 journal 之前：非法（非数组 / 非法工具名 / 通配符 / 两者并给）→ `E_USAGE`，零副作用。
   * `flow` 面不读取、不裁剪（两者恒 null——M1 行为不变，R13-E-07）。
   * @param {{ grants?: unknown, toolsAllowed?: unknown }} options
   * @param {'flow' | 'dag'} engineFace
   * @returns {{ grants: string[] | null, toolsAllowed: string[] | null }}
   */
  _resolveToolAllowance(options, engineFace) {
    if (engineFace !== 'dag') return { grants: null, toolsAllowed: null }
    const derived = deriveToolsAllowed({ grants: options.grants, toolsAllowed: options.toolsAllowed })
    if (derived === null) return { grants: [], toolsAllowed: [] }
    return { grants: derived.grants, toolsAllowed: derived.toolsAllowed }
  }

  /**
   * URE/T-U09：解析调用方声明的剩余会话层数 `maxSessionDepth`（整数 0..HOST_MAX_SESSION_DEPTH；
   * 0 = 调用方会话已在宿主深度顶，没有任何子会话层可用）。
   * flow 面不读取声明（恒宿主上限、不使用）；dag 面非法 → `E_USAGE` fail-closed（零副作用，不静默钳）。
   * @param {unknown} declared
   * @param {'flow'|'dag'} engineFace
   * @returns {number}
   */
  _resolveMaxSessionDepth(declared, engineFace) {
    if (engineFace !== 'dag') return HOST_MAX_SESSION_DEPTH
    const value = declared === undefined || declared === null ? HOST_MAX_SESSION_DEPTH : declared
    if (!Number.isInteger(value) || /** @type {number} */ (value) < 0 || /** @type {number} */ (value) > HOST_MAX_SESSION_DEPTH) {
      flowError(
        ERROR_CODES.E_USAGE,
        `maxSessionDepth 非法：${JSON.stringify(declared)}（须为 0..${HOST_MAX_SESSION_DEPTH} 的整数）`,
        { maxSessionDepth: declared === undefined ? null : declared ?? null },
      )
    }
    return /** @type {number} */ (value)
  }

  async run(flowInput, options = {}) {
    const { flow, graph, rawDsl } = this._prepare(flowInput, options.engineFace === 'dag' ? 'dag' : 'flow')
    // PR-04（D-14，D1）：flow 面不接受回边。compile 面（validateFlowDefinition）已拒；此处拦
    // 手工 pack（graph 已带 cycle 分类但请求以 flow 面运行）——创建 journal 之前拒绝，零副作用。
    if (
      options.engineFace !== 'dag' &&
      graph.cycleBackEdgeKeys !== undefined &&
      graph.cycleBackEdgeKeys.size > 0
    ) {
      flowError(ERROR_CODES.E_CYCLE_CONFIG, 'flow 面不接受回边（back:true 仅 dag 面；D1 裁决）', {
        kind: 'face',
        backEdges: [...graph.cycleBackEdgeKeys],
      })
    }
    const runId = options.runId ?? generateRunId(this.clock.now())
    const budgets = this._effectiveBudgets(flow.budgets)
    // M1/T8（ADR-012 规则 2「创建时冻结」）：run 入口一次解析并冻结 permissions
    //     effectiveTier = min(callerTier, declaredTier)（safe < relaxed）；节点级只能收紧/等于。
    // 必须在创建 journal/取锁之前完成（非法 callerTier/callerOrigin → E_PERM_DENIED fail-closed，零副作用）。
    const frozenPermissions = jsonSafe(
      resolvePermissions({
        declared: flow.permissions,
        nodes: flow.nodes,
        callerTier: options.callerTier,
        callerOrigin: options.callerOrigin,
        source: options.flowSource,
      }),
      'permissions 冻结载荷',
    )
    // URE/T-U02：引擎面与递归身份——同样在创建 journal/取锁之前解析并冻结（非法 → E_USAGE fail-closed，零副作用）。
    const runIdentity = this._resolveRunIdentity(options)
    // URE/T-U18：计划级 verify 设置——同样在取锁前解析冻结（非法 → E_USAGE，零副作用；仅 dag 面读取）。
    const verifyOptions = this._resolveVerifyOptions(options)
    // URE/T-U19：能力令牌 runKey 的测试注入口——同样取锁前校验（非法 → E_USAGE，零副作用）。
    const capabilityRunKey = this._resolveCapabilityRunKey(options)
    // URE/T-U20（仅 dag 面）：单编排根入口守卫（UB-12 / U-R15a / docs/20 AI-16）——同样在创建 journal/取锁之前：
    // 调用方会话位于任一活跃 run 的会话子树内 → 在**外层活跃 run** 的账本落 `dag_run/rejected{reason:'nested-root'}`
    // 后拒 `E_DAG_NESTED_ROOT`；被拒的嵌套调用零副作用（不建 journal、不登记 run）。
    this._guardNestedRoot(options, runIdentity.engineFace, runId)
    const { journal, ownsJournal } = this._openJournal(options, runId, 'create')
    // M1/需求2（多 run 并发）：事件捕获按 run 隔离（不再共享 this.bus 的单 buffer / 入口 drain 会偷并发 run 的事件）。
    const bus = this._runBus()
    const controller = new AbortController()
    const onExternalAbort = () => controller.abort(options.signal?.reason ?? 'external abort')
    if (options.signal) {
      if (options.signal.aborted) controller.abort(options.signal.reason)
      else options.signal.addEventListener('abort', onExternalAbort, { once: true })
    }
    this._registerRun(runId, controller)

    const variables = jsonSafe({ ...flow.variables, ...(options.variables ?? {}) }, '初始变量')
    const runStart = this.clock.now()
    // M1/T9（ADR-010）：记录版本决定双序能力；引擎自建 journal 为 v2，注入的旧 v1 journal 保持 v1（回退串行）。
    const orderEnabled = journal.recordVersion === 2
    /** @type {any} */
    const c = {
      runId,
      flow,
      graph,
      journal,
      bus,
      clock: this.clock,
      variables,
      nodeStates: initialNodeStates(graph),
      edgeStates: initialEdgeStates(graph),
      // —— PR-04（D-14）：cycle 域运行时视图（无环图恒空数组——全部 cycle 路径自然 no-op）——
      cycleRegions: initCycleRegions(graph),
      stats: { nodeExecutions: 0, retries: 0, durationMs: 0, durationMsSoFar: 0 },
      budgets,
      signal: controller.signal,
      hooks: {
        ...this.defaultHooks,
        ...(options.hooks ?? {}),
        ...(typeof options.onNodeSessionSpawned === 'function' ? { onNodeSessionSpawned: options.onNodeSessionSpawned } : {}),
      },
      executorContext: options.executorContext ?? {},
      // URE/T-U15a：技能模板目录快照进 run 上下文（执行器 ctx 经此透出；resume 同源）。
      skillCatalog: this.skillCatalog,
      log: this.log,
      runStart,
      softFailures: [],
      endResults: [],
      flowHash: hashFlow(flow),
      wallClockExceeded: false,
      // —— M1/T9 双序/并发上下文 ——
      epoch: 1,
      orderEnabled,
      journalVersion: orderEnabled ? 2 : 1,
      ranks: topoRank(graph),
      orderSub: new Map(),
      entryLog: [],
      maxObservedConcurrency: 0,
      running: new Map(),
      settleQueue: [],
      settleSignal: null,
      effectiveConcurrency: 1,
      runStats: null,
      nodeControllers: new Map(),
      // —— M1/T7（ADR-014）：gate 生命周期 / 裁决通道上下文 ——
      approvalPort: options.approvalPort ?? null,
      // —— M1/T8（ADR-012）：冻结 permTier（运行期只读；无改 tier 通道 → HB-4） ——
      permissions: frozenPermissions,
      effectiveTier: frozenPermissions.flowTier,
      effectiveNodes: frozenPermissions.effectiveNodes,
      gates: new Map(),
      suspendedGates: new Map(),
      // —— URE/T-U17：引擎面与取消终态上下文（新账本语义仅 dag 面；flow 面保持 M1 行为） ——
      engineFace: runIdentity.engineFace,
      runPath: runIdentity.path,
      // —— URE/T-U07b（根帧三键基线；仅 dag 面使用）：planId = null（根「planId = null」断言不变）、
      // parentFrame = null（根帧无父；子帧由 _derivePlanFrame 派生并共享 run 级引用）、
      // planRecords = []（本帧直接子计划的树条目，按开设计划序 → _planTree children）。 ——
      planId: null,
      parentFrame: null,
      planRecords: [],
      // —— E2E-FIX-6 · B（2026-12-15）：根帧也登记直接下级子计划帧（与 _derivePlanFrame 子帧同构）——
      // 根层并行父节点（e2e-10/11 宽树形状）的「活账份额」统计（_defaultShareLiveInputs）需要它；
      // 纯内存态不进账本，根帧 spent 语义不变（_recordScopeCheck 根分支仍走 run 级统计，不消费该数组）。 ——
      childPlanFrames: [],
      // URE/T-U28：节点工具白名单（dag 面 = 由 grants 派生；flow 面恒 null）——经执行器 ctx 交给桥做启动前 preset 裁剪。
      toolsAllowed: runIdentity.toolsAllowed,
      createdRecorded: false,
      cancelId: null,
      cancelReason: null,
      // —— URE/T-U09：根作用域 / 并发计量器 / 采样重入闸（仅 dag 面初始化；flow 面恒 null/false） ——
      scope: null,
      scopeMeter: null,
      scopeSampling: false,
      // —— URE/T-U04：artifact 存储（注入对象或 null）与 artifact/written 索引（仅 dag 面登记） ——
      artifactStore: null,
      artifacts: new Map(),
      // —— URE/T-U18：verify 上下文（执行器端口 / 计划级缺省策略与 adversarial 维；仅 dag 面挂载） ——
      verifyPort: null,
      verifyPolicy: null,
      verifyAdversarial: false,
      verifyPolicySource: null,
    }
    c.effectiveConcurrency = this._computeEffectiveConcurrency(c, flow)
    if (c.engineFace === 'dag') this._initRootScope(c, budgets, runIdentity.maxSessionDepth, runIdentity.toolsAllowed)
    // URE/T-U20：登记运行上下文（两面）——单编排根留痕需要写到外层活跃 run 的账本。
    this.liveContexts.set(runId, c)
    this._attachArtifactLead(c, options)
    this._attachVerifyContext(c, options, verifyOptions)
    const wallTimer = this._startWallClockTimer(controller, c, budgets.maxWallClockMs)
    // URE/T-U17（仅 dag 面）：取消锚点——run 级 signal 一旦 abort（外部 cancel / 兄弟失败传播 / 墙钟到点），
    // 在任何节点级传播之前同步落 cancel/requested（AI-17：锚点 = requested，不是 ack）。
    const onCancelRequested = () => this._recordCancelRequested(c)
    if (c.engineFace === 'dag') controller.signal.addEventListener('abort', onCancelRequested, { once: true })

    let status = RUN_STATUS.FAILED
    /** @type {any} */
    let result = null
    /** @type {any} */
    let error = null
    try {
      // URE/T-U02：引擎面与递归身份槽位已在取锁前冻结（_resolveRunIdentity）。
      const { engineFace, parentRunId, path: runPath, coreSha256, queuedAt, grants, toolsAllowed, initiatorSessionId } = runIdentity
      // URE/T-U19：dag 根 run 在 run/created 之前 mint 进程内令牌（writer / publish / 派生 settle 的 runKey）。
      // runKey 默认取自密码学随机（秘密不可由输入决定）；`capabilityRunKey` 仅供测试注入确定性密钥（取锁前已校验）。
      // 账本只落 writer 指纹——明文不入 journal、不下发节点会话、不进模型工具面。
      if (c.engineFace === 'dag') {
        c.capabilities = mintRunCapabilities({ runId, runKey: capabilityRunKey })
        this.capabilityLeads.set(runId, c.capabilities)
      }
      const createdEntry = this._record(
        c,
        JOURNAL_EVENT.RUN_CREATED,
        {
          flowId: flow.id,
          flowHash: c.flowHash,
          engineVersion: this.engineVersion,
          // 注意：必须是深拷贝快照——后续变量写入不得回改已落账的 journal payload（hash 链会断）
          inputs: cloneJson(variables),
          limits: cloneJson(budgets),
          nodes: flow.nodes.map((node) => ({ id: node.id, type: node.type, title: node.title })),
          dsl: jsonSafe(rawDsl, 'DSL 快照'),
          // M1/T8（ADR-012 规则 2「创建时冻结」/ HB-4）：run/created 必须携带**已取 min 的**档位载荷；
          // 运行期以本载荷为唯一权威（resume 不重解析 caller，不存 raw declared 的放宽意图）。
          permissions: cloneJson(frozenPermissions),
          // M1/T4（ADR-011 §10 / ADR-018）：存储留痕（root/runCwd/flowSource/configSource）+ 锚点引用。
          ...(options.storage !== undefined ? { storage: jsonSafe(options.storage, 'storage 留痕') } : {}),
          ...(options.flowSource !== undefined ? { flowSource: jsonSafe(options.flowSource, 'flowSource 留痕') } : {}),
          ...(options.anchorRef !== undefined ? { anchorRef: jsonSafe(options.anchorRef, 'anchorRef 留痕') } : {}),
          // URE/T-U02：引擎面 / 递归身份 / 观测槽位（只落 payload，受既有 payloadHash 覆盖；hash body 不变）。
          engineFace,
          parentRunId,
          path: runPath,
          coreSha256,
          queuedAt,
          // URE/T-U28（U-ADR-015）：根授权闭包（调用方声明，规范化）+ 由其派生的节点工具白名单（拒绝表已剥离）。
          // dag 面未声明 = 空闭集；flow 面两者恒 null（不裁剪）。审计读侧可由 grants 离线重算 toolsAllowed。
          grants,
          toolsAllowed,
          // URE/T-U22（P-5）：发起会话归属槽位——仅 dag 面落键（无身份 = null，键恒在；读授权归属判定锚点）；
          // flow 面不落该键（M1 journal 形状不变）。
          ...(c.engineFace === 'dag' ? { initiatorSessionId } : {}),
          // URE/T-U18：计划级 verify 设置——仅在根计划显式声明时落账（resume 据此还原；未声明 = 引擎部署缺省，不写）。
          ...(c.engineFace === 'dag' && verifyOptions.policy !== null ? { verifyPolicy: verifyOptions.policy } : {}),
          ...(c.engineFace === 'dag' && verifyOptions.adversarial ? { verifyAdversarial: true } : {}),
          // URE/T-U19：writer 令牌指纹（仅 dag 面；账本不落明文）。
          ...(c.capabilities ? { writerFingerprint: capabilityFingerprint(c.capabilities.writer) } : {}),
          // URE/T-U15a（复核修复 P2-3）：技能目录指纹——流程定义任一层（含 declared 子计划多层）
          // 任一节点声明 config.skills 即落键（对账锚点：面板摘要与 journal 审计可核对装载的目录
          // 版本；无技能声明的 DSL 保持 payload 形状不变）。
          ...(this.skillCatalog !== null && flowDeclaresSkills(flow)
            ? {
                skillCatalog: {
                  catalogId: this.skillCatalog.catalog.catalogId,
                  version: this.skillCatalog.catalog.version,
                  sha256: this.skillCatalog.sha256,
                },
              }
            : {}),
          // URE/T-U31（仅 dag 面，docs/18 §3）：根深度预算 `{remaining, required}` 落账供审计复算
          // （不变量：任何 node/spawned 会话的宿主深度 ≤ maxSessionDepth）。P0 无 plan/opened，先落根 run 创建记录。
          ...(c.engineFace === 'dag'
            ? {
                depthBudget: {
                  maxSessionDepth: c.scope.maxSessionDepth,
                  remaining: c.scope.maxSessionDepth - c.scope.depth,
                  required: requiredSessionDepth(rootPlanSpec(flow)),
                },
              }
            : {}),
        },
      )
      // URE/T-U17：取消锚点只能在 run/created 之后落账；若 run 级 signal 在创建前/创建瞬间已 abort
      // （含调用方传入已 abort 的 signal），创建后立即补锚点 → dag 面每个 CANCELLED 终态都有 cancelledBy。
      c.createdRecorded = true
      if (c.engineFace === 'dag') this._recordCancelRequested(c)
      // M1/T4（ADR-018）：run/created 落账后、执行任何节点前的钩子（外部锚点 create 挂这里）。
      // 失败 → 整个 run 失败（节点零执行），错误码原样透出（如 E_ANCHOR_UNAVAILABLE）。
      if (typeof options.onRunCreated === 'function') {
        await options.onRunCreated({
          runId,
          flowHash: c.flowHash,
          seq: /** @type {any} */ (createdEntry)?.seq,
          hash: /** @type {any} */ (createdEntry)?.hash,
          storage: options.storage,
          flowSource: options.flowSource,
          anchorRef: options.anchorRef,
          // M1/T8（ADR-018 §545）：锚点 create 绑定 permTier/callerOrigin（冻结后的权威值）
          permissions: cloneJson(frozenPermissions),
        })
      }
      // URE/T-U09（仅 dag 面）：根深度校验（18 §3：Σ requiredSessionDepth ≤ 剩余层数；不足 → E_SCOPE_DEPTH）。
      // 位置 = run/created（及锚点 create）之后、任何 run/started / node/start 之前；拒绝走 run/ended{failed} 留痕。
      if (c.engineFace === 'dag') assertSessionDepth(c.scope, rootPlanSpec(flow))
      // URE/T-U18：flow 面防绕过——含 `config.verify` 的编译产物不得在 flow 面运行（flow 面编译器本就不放行该键；
      // 预编译产物 `{flow, graph}` 不经编译校验，故在此拦截）。位置同上：run/created 之后、run/started 之前。
      if (c.engineFace === 'flow' && hasVerifyConfig(flow)) {
        throw new FlowError(
          ERROR_CODES.E_DSL_INVALID,
          'flow 面不支持 config.verify（URE verify 仅对 dag_* 引擎面开放；请以 engineFace:"dag" 运行）',
          {
            errors: [
              {
                path: 'nodes[].config.verify',
                code: 'CONFIG_UNKNOWN_KEY',
                message: 'config 不支持键 "verify"（URE/T-U18：verify 仅 engineFace:"dag" 接受）',
              },
            ],
          },
        )
      }
      // M1/T8（ADR-012 规则 6）：run 启动时批量落账 perm/tier-resolved（流程级 1 条 + 每个受控节点 1 条）。
      this._emitPermTierResolved(c)
      this._record(c, JOURNAL_EVENT.RUN_STARTED, { ownerSessionId: null })
      this._record(c, JOURNAL_EVENT.VAR_INIT, { variables: cloneJson(variables) })
      const outcome = await this._execute(c)
      status = outcome.status
      result = outcome.result
      if (status === RUN_STATUS.SUSPENDED) {
        // M1/T7（ADR-014 规则 4）：挂起 → **不写 run/ended**（非终态）；runStats 不落账。
        // 返回前 journal.close() 释放 owner.lock 由下面 finally 统一完成（所有返回路径都 close）。
      } else {
        c.runStats = this._runStats(c)
        this._recordRunEnded(c, {
          status,
          outputs: result,
          error: null,
          stats: c.runStats,
          ...this._runEndedCancelFields(c),
        })
      }
    } catch (err) {
      if (err instanceof SimulatedCrash) {
        // 模拟进程崩溃：不写 run/ended，异常上抛（测试随后用 journal 重建并 resume）
        if (ownsJournal) journal.close()
        this._unregisterRun(runId)
        throw err
      }
      // M1/T4：保留抛出值自带的具名错误码（normalizeError 归一），不再用未登记的 E_RUN_FAILED。
      const normalized = err instanceof FlowError ? null : normalizeError(err, { fallbackCode: ERROR_CODES.E_NODE_FAILED })
      const info = err instanceof FlowError ? err : new FlowError(normalized.code, normalized.message, normalized.details)
      error = { code: info.code, message: info.message, details: info.details ?? {} }
      status = info.code === ERROR_CODES.E_RUN_CANCELLED || info.code === ERROR_CODES.E_NODE_CANCELLED ? RUN_STATUS.CANCELLED : RUN_STATUS.FAILED
      this._markRunningFailed(c, error)
      this._cancelOpenGates(c, 'run-failed:' + String(info.code ?? 'E_UNKNOWN'))
      try {
        if (info.code === ERROR_CODES.E_GATE_BUDGET_NODES || info.code === ERROR_CODES.E_GATE_BUDGET_RETRIES || info.code === ERROR_CODES.E_GATE_BUDGET_DURATION) {
          this._record(c, JOURNAL_EVENT.BUDGET_EXCEEDED, { ...info.details, code: info.code })
        }
        c.runStats = this._runStats(c)
        this._recordRunEnded(c, {
          status,
          outputs: null,
          error,
          stats: c.runStats,
          ...this._runEndedCancelFields(c),
        })
      } catch (journalError) {
        // journal 已不可写：保留原始错误（原始 error 更有诊断价值）
        this.log(`run/ended 写入失败：${/** @type {Error} */ (journalError).message}`)
      }
    } finally {
      clearTimeout(wallTimer)
      if (ownsJournal) journal.close()
      if (c.engineFace === 'dag') controller.signal.removeEventListener('abort', onCancelRequested)
      if (options.signal) options.signal.removeEventListener('abort', onExternalAbort)
      this._unregisterRun(runId)
    }
    const runResult = this._buildResult(c, status, result, error)
    if (ownsJournal) runResult.journal.entries = journal.seq
    return runResult
  }

  /**
   * 从 journal 恢复并续跑。
   * - 已完成节点不重跑（幂等）；
   * - 崩溃时 running 的节点 → interrupted：有 sessionId 且执行器支持 adopt 则优先认领，否则 attempt+1 重跑；
   * - 已结束（run/ended 存在）的 run → 直接返回已记录结果（alreadyCompleted=true）。
   *
   * @param {any} flowInput 原始 DSL 或 {flow, graph}（必须与 journal 中 flowHash 一致）
   * @param {string} runId
   * @param {RunOptions & {journal?: object, journalDir?: string, replay?: any}} [options]
   * @returns {Promise<RunResult>}
   */
  async resume(flowInput, runId, options = {}) {
    const { flow, graph } = this._prepareForResume(flowInput, options)
    const flowHash = hashFlow(flow)
    const budgets = this._effectiveBudgets(flow.budgets)

    /** @type {object[]} */
    let entries
    /** @type {any} */
    let journal = null
    let ownsJournal = false
    if (options.journal && Array.isArray(options.journal.records)) {
      // 内存 journal：直接复用（测试主路径）
      journal = options.journal
      entries = journal.snapshot ? journal.snapshot() : [...journal.records]
      assertResumeStorageRoot(entries, options, runId)
    } else {
      const dir = options.journalDir ?? this.journalDir
      if (!dir) flowError(ERROR_CODES.E_JOURNAL_MISSING, 'resume 需要 journalDir 或注入 journal')
      const read = readJournal({ dir, runId })
      entries = read.entries
      // 跨 storage 根检查必须在获取 owner.lock 之前（否则抛错会泄漏锁，R-13 同类）。
      assertResumeStorageRoot(entries, options, runId)
    }

    // M1/T9：先 replay 再建写入器（记录版本 v1/v2 决定续写格式；混合版本在 replay 内 fail-closed）。
    // M1/T7：flowHash / gate 预检必须在创建 JournalWriter（取 owner.lock）**之前** fail-closed，
    // 否则抛错会泄漏 owner.lock（R-13 同类）；写入器在预检之后创建。
    const replay = replayJournal(entries)

    // PR-04 返工 P1-1（帧隔离 · resume 状态重建）：dag 面账本自 D8 起混有子计划帧事件
    // （payload.path = 子帧路径），而 nodeStates / edgeStates / sessionIds / variables /
    // interrupted 的折叠键都是「nodeId / from->to」扁平键——根帧与子帧节点 id 相同时，
    // FULL replay 会把子帧已收口的节点/边误标为根帧已执行、已相位（回边相位被污染 →
    // 根环误收口，gate/crash resume 与无子环对照不一致）。为状态重建另折「仅本帧」replay——
    // 口径与 index.js snapshotFromReplay 的根表隔离、journal.js fold 的 cycle 帧过滤一致：
    // 本帧事件 = payload.path 非字符串（T-U31 前旧账本无 path 键）/ 空串 / 等于 run/created 冻结路径。
    // FULL replay 仍服务整账本口径：gate 预检、final 幂等、U-R04a 根 run 总量预算计数、
    // orderEpoch、entryLog 写入锚。flow 面事件无 path 键 → 过滤器恒等（零行为变化）。
    const resumeRunPath = resolveRecordedIdentity(entries).runPath
    const frameEntries = entries.filter((entry) => {
      const entryPath = entry?.payload?.path
      return typeof entryPath !== 'string' || entryPath === '' || entryPath === resumeRunPath
    })
    // 子集的 seq 必然不连续（子帧记录被滤除）——hash 链校验由上方 FULL replay 完成，此处只折叠。
    const stateReplay = frameEntries.length === entries.length ? replay : replayJournal(frameEntries, { verify: false })

    // M1/T8（HB-4）：运行期不存在改 tier 通道——resume 收到 callerTier/callerOrigin/permissions/tier 等
    // 覆盖参数一律 E_PERM_DENIED（在读/写锁之前 fail-closed；tier 只认 run/created 冻结载荷）。
    assertNoRuntimeTierOverride(options)
    // URE/T-U09：resume 同样校验调用方声明的剩余会话层数（取锁/写任何事件之前 fail-closed：非法 → E_USAGE，不泄漏锁；
    // 引擎面按 journal 的 run/created 还原——flow 面不读取声明）。
    this._resolveMaxSessionDepth(options.maxSessionDepth, resolveRecordedIdentity(entries).engineFace)

    if (replay.flowHash && replay.flowHash !== flowHash) {
      flowError(
        ERROR_CODES.E_JOURNAL_FLOW_MISMATCH,
        `resume 的流程定义与 journal 不一致（journal=${replay.flowHash.slice(0, 20)}…，当前=${flowHash.slice(0, 20)}…）`,
        { runId, journalFlowHash: replay.flowHash, currentFlowHash: flowHash },
      )
    }

    // —— M1/T7（ADR-014）resume 预检：**在获取 owner.lock / 写任何事件之前** fail-closed ——
    // URE/T-U19（CR-2026-12-03-01）：结算通道 `options.settlement = { settleCapability, envelope }`——
    // 仅 dag 面；与 `options.gate`（宿主 approvalRef 通道）互斥。以下预检全部零账本。
    // URE/T-U07b（设计 D11，仅 dag 面）：b 段无 path 分桶恢复，三种情形显式 fail-closed：
    // ①挂起点是子计划内的人工门（pending gate 的 path = 某个 open plan 或其后代）；
    // ②裸恢复（无 pending gate）且存在开着的子计划（崩溃点在子层，恢复必然要进子计划）；
    // ③pending gate 是 ask 门（子计划失败裁决门，gate/opened 载荷 subplanAsk 标记；计划已收口，
    //   但 b 段没有「裁决后回父收口」的恢复通道）。
    // 根层门挂起（恢复点在 `/`，账本另有外部条目伪造的 open plan）不属于上述任一情形 → 不拦（U-06 口径）。
    if (resolveRecordedIdentity(entries).engineFace === 'dag') {
      const pendingGate = (replay.pendingGates ?? [])[0] ?? null
      // ③ ask 门：gate/opened 载荷的 subplanAsk 标记（仅 dag 面 ask 门落此键；普通门无此键）。
      if (pendingGate !== null) {
        const openedPayload = this._ledgerGatePayload(entries, pendingGate.gateId, JOURNAL_EVENT.GATE_OPENED)
        if (openedPayload !== null && isPlainObject(openedPayload.subplanAsk)) {
          flowError(
            ERROR_CODES.E_GATE_RESUME_UNSUPPORTED,
            `run ${runId} 的待决门 ${pendingGate.gateId} 是子计划失败裁决门（ask，子计划 ${openedPayload.subplanAsk.childPath} / planId ${openedPayload.subplanAsk.planId} 已收口）：b 段不支持 ask 门恢复，fail-closed；可取消后重开（恢复通道归 T-U07b2）`,
            { runId, pendingGateId: pendingGate.gateId, subplanAsk: openedPayload.subplanAsk },
          )
        }
      }
      const openPlans = openPlanPathsOf(entries)
      if (openPlans.length > 0) {
        // 恢复点 path：gate/opened 载荷的注入审计字段（dag 面恒有；foldGateOpened 不保留 path，须回账本取）。
        const pendingPath = pendingGate !== null
          ? this._ledgerGatePayload(entries, pendingGate.gateId, JOURNAL_EVENT.GATE_OPENED)?.path ?? null
          : null
        const blocked =
          pendingPath === null ||
          openPlans.some((planPath) => pendingPath === planPath || pendingPath.startsWith(`${planPath}/`))
        if (blocked) {
          flowError(
            ERROR_CODES.E_GATE_RESUME_UNSUPPORTED,
            `run ${runId} 存在开着的子计划（${openPlans.join(', ')}）且恢复点落在其中（pendingGate=${pendingGate !== null ? pendingGate.gateId : 'none'}@${pendingPath ?? '无'}）：b 段不支持子计划恢复，fail-closed；可取消后重开（恢复通道归 T-U07b2）`,
            { runId, openPlans, resumePath: pendingPath, pendingGateId: pendingGate !== null ? pendingGate.gateId : null },
          )
        }
      }
    }
    const settlementOption = options.settlement ?? null
    const viaSettlement = settlementOption !== null
    if (viaSettlement) {
      if (!isPlainObject(settlementOption)) {
        flowError(ERROR_CODES.E_USAGE, 'resume：settlement 必须是对象 { settleCapability, envelope }', { runId })
      }
      if (options.gate !== undefined && options.gate !== null) {
        flowError(ERROR_CODES.E_USAGE, 'resume：settlement（结算通道）与 gate（宿主 approvalRef 通道）互斥，不得同时提供', { runId })
      }
      if (resolveRecordedIdentity(entries).engineFace !== 'dag') {
        flowError(ERROR_CODES.E_USAGE, 'resume：settlement 结算通道仅对 dag 引擎面开放', { runId })
      }
    }
    // 1) 已 CANCELLED run 不得复活（ADR-014 规则 6）。结算通道例外：迟到结算不复活 run，改判 stray（late-after-cancel）并留痕。
    if (!viaSettlement && replay.final?.status === RUN_STATUS.CANCELLED) {
      flowError(ERROR_CODES.E_RUN_CANCELLED, `run ${runId} 已 CANCELLED（终态），不得 resume 复活`, { runId })
    }
    const resumeNow = this.clock.now()
    const openGates = replay.pendingGates ?? []
    if (openGates.length > 1) {
      flowError(
        ERROR_CODES.E_JOURNAL_CORRUPT,
        `journal 同时存在 ${openGates.length} 个 open gate（M1 单 gate 不变式被破坏/伪造）`,
        { runId, gateIds: openGates.map((gate) => gate.gateId) },
      )
    }
    const openGate = openGates.length > 0 ? openGates[0] : null
    /** @type {null | any} */
    let resumeGate = null
    /**
     * URE/T-U19：待留痕的 stray。预检阶段（零账本）判定；持锁后落 `gate/stray` 再抛 `E_GATE_STRAY`
     * （`docs/21` §2.4：任一步失败 → stray + 门禁状态不变）。结算通道必经；`options.gate` 通道仅在证据不足时进入。
     * @type {null | any}
     */
    let strayToRecord = null
    if (viaSettlement) {
      const preflight = this._preflightSettlement({ runId, entries, replay, graph, settlement: settlementOption })
      if (preflight.ok) resumeGate = preflight.resumeGate
      else strayToRecord = preflight.stray
    }
    const gateOption = options.gate
    if (gateOption !== undefined && gateOption !== null) {
      if (!isPlainObject(gateOption)) {
        flowError(ERROR_CODES.E_GATE_MISMATCH, 'flow_resume.gate 必须是对象 { gateId, decision, approvalRef?, rationale?, amendVars? }', {
          runId,
        })
      }
      const gateArg = /** @type {Record<string, any>} */ (gateOption)
      const gateId = typeof gateArg.gateId === 'string' ? gateArg.gateId : ''
      /** @type {any} */
      const knownGate = gateId !== '' ? replay.gates.get(gateId) : undefined
      if (replay.final) {
        // 已收口 run：匹配已决 gate → 幂等 alreadyCompleted（不写新事件）；否则 run 非 SUSPENDED
        if (knownGate === undefined) {
          flowError(ERROR_CODES.E_RUN_NOT_SUSPENDED, `run ${runId} 已收口（不是 SUSPENDED），不接受 gate 参数`, { runId, gateId })
        }
        if (knownGate.status === GATE_STATUS.OPEN) {
          flowError(ERROR_CODES.E_JOURNAL_CORRUPT, 'journal 已收口但仍存在 open gate（疑似伪造）', { runId, gateId })
        }
      } else if (openGate === null) {
        if (knownGate !== undefined) {
          flowError(ERROR_CODES.E_GATE_NOT_PENDING, `gate ${gateId} 已 ${knownGate.status}（无待决 gate；不重复裁决）`, {
            runId,
            gateId,
            status: knownGate.status,
          })
        }
        flowError(ERROR_CODES.E_RUN_NOT_SUSPENDED, `run ${runId} 不是 SUSPENDED（无待决 gate），不接受 gate 参数`, { runId })
      } else {
        if (gateId !== openGate.gateId) {
          flowError(
            ERROR_CODES.E_GATE_MISMATCH,
            `gateId 不匹配：当前 open gate=${openGate.gateId}，请求=${gateId === '' ? '<missing>' : gateId}`,
            { runId, gateId, openGateId: openGate.gateId },
          )
        }
        if (gateExpired(openGate, resumeNow)) {
          flowError(
            ERROR_CODES.E_GATE_TIMEOUT,
            `gate ${gateId} 已过期（expiresAt=${openGate.expiresAt}，now=${resumeNow}）：过期决策被拒绝；可无 gate 参数 resume 触发 onTimeout`,
            { runId, gateId, expiresAt: openGate.expiresAt },
          )
        }
        const decision = gateArg.decision
        if (!GATE_DECISIONS.includes(decision)) {
          flowError(ERROR_CODES.E_GATE_MISMATCH, `gate.decision 必须是 ${GATE_DECISIONS.join(' | ')}（实际 ${JSON.stringify(decision)}）`, {
            runId,
            gateId,
          })
        }
        if (Array.isArray(openGate.choices) && !openGate.choices.includes(decision)) {
          flowError(ERROR_CODES.E_GATE_MISMATCH, `decision "${String(decision)}" 不在 gate choices 内（${openGate.choices.join('/')}）`, {
            runId,
            gateId,
            decision,
          })
        }
        // HB-5：approve/amend/reject 都必须携带 approvalRef（不存在"调用方直接通过"旁路）
        const approvalRef = typeof gateArg.approvalRef === 'string' ? gateArg.approvalRef.trim() : ''
        if (approvalRef === '') {
          flowError(
            ERROR_CODES.E_GATE_APPROVAL_REQUIRED,
            `gate ${gateId} 的 ${String(decision)} 必须携带 approvalRef（HB-5：模型不能自批 gate；approvalRef 只能来自宿主 approval outcome）`,
            { runId, gateId, decision },
          )
        }
        // HB-5：approvalRef 校验唯一入口 = approval 端口（进程内 issued 表；伪造 ref 无法通过）
        const verified = this._verifyApprovalRef(options.approvalPort ?? null, {
          ref: approvalRef,
          gateId,
          nodeId: openGate.nodeId,
          decision,
        })
        const gateNode = graph.nodeById.get(openGate.nodeId)
        // HB-5 四条件同样约束 resume 通道的 policy_auto（不因"补账"绕过档位/超时下限/副作用限制）
        if (verified.source === 'policy_auto') {
          const policyCheck = checkPolicyAutoAllowed({
            // M1/T8：档位一律取**冻结载荷**（resume 不接受任何 caller/声明覆盖；节点级经 effectiveNodes 收紧）
            effectiveTier: this._nodeTierFromPermissions(replay.permissions, openGate.nodeId),
            onTimeout: gateNode?.config?.onTimeout,
            timeoutMs: openGate.timeoutMs,
            sideEffects: gateNode?.config?.sideEffects,
            policyAutoMinTimeoutMs: this._policyAutoFloor(replay.permissions),
          })
          if (policyCheck.ok !== true) {
            flowError(
              ERROR_CODES.E_GATE_APPROVAL_REQUIRED,
              `resume 的 policy_auto 决策不满足 HB-5 四条件（${policyCheck.violated.join(', ')}）：只允许人工通道或引擎超时（fail-closed）`,
              { runId, gateId, hb: 'HB-5', violated: policyCheck.violated },
            )
          }
        }
        /** @type {Array<{ name: string, value: unknown }>} */
        let amendWrites = []
        if (decision === 'amend') {
          amendWrites = this._validateGateAmend(gateNode, decision, gateArg.amendVars).writes
        } else if (gateArg.amendVars !== undefined && gateArg.amendVars !== null) {
          flowError(ERROR_CODES.E_GATE_AMEND_DENIED, 'amendVars 只在 decision="amend" 时允许', { runId, gateId, decision })
        }
        // URE/T-U19（仅 dag 面）：宿主 approvalRef 通道同样受门禁声明的证据强度下限约束（U-ADR-013）；
        // 不足 → 不推进、不落 decided，持锁后记 `gate/stray` 并抛 E_GATE_STRAY（run 保持 SUSPENDED）。
        if (resolveRecordedIdentity(entries).engineFace === 'dag') {
          // 宿主 approvalRef 通道（M1 退出条件⑤唯一认可的 human 证据）→ HOST_APPROVAL；经该通道到达的
          // timeout / policy_auto 来源按引擎派生类比较（TIMEOUT / PLATFORM_POLICY 不计人证）。
          const evidenceClass = evidenceClassOf(verified.source, verified.source === 'human' ? 'host-approval' : null)
          const required = this._evidenceClassRequiredOf(gateNode)
          if (evidenceClass === null || !evidenceSatisfies(evidenceClass, required)) {
            strayToRecord = {
              gateId,
              nodeId: openGate.nodeId,
              attempt: openGate.attempt,
              reason: 'evidence-below-required',
              detail: 'evidence-below-required',
              triggerEventRef: this._ledgerGateRef(entries, gateId, JOURNAL_EVENT.GATE_OPENED) ?? this._ledgerGateRef(entries, null, JOURNAL_EVENT.RUN_CREATED),
              source: verified.source,
              channel: verified.source === 'human' ? 'host-approval' : null,
              evidenceClass: evidenceClass ?? null,
              evidenceClassRequired: required,
            }
            resumeGate = null
          }
        }
        if (strayToRecord === null) {
          resumeGate = {
            gate: openGate,
            decision,
            decisionSource: verified.source,
            approvalRef,
            rationale: typeof gateArg.rationale === 'string' ? gateArg.rationale : null,
            amendVars: gateArg.amendVars ?? null,
            amendWrites,
          }
        }
      }
    } else if (openGate !== null && !replay.final && !viaSettlement) {
      // 无 gate 参数 + open gate：未过期 → E_GATE_PENDING（不推进、不落账）；
      // 已过期 → 惰性超时（gate/decided{decision:'timeout'} 由**持锁的** resume 写，ADR-014 规则 4）
      if (gateExpired(openGate, resumeNow)) {
        resumeGate = { gate: openGate, timeout: true }
      } else {
        flowError(
          ERROR_CODES.E_GATE_PENDING,
          `run ${runId} 有未裁决 gate ${openGate.gateId}（SUSPENDED）：无 gate 参数的 resume 不推进；请用 flow_resume{gate:{gateId,decision,approvalRef}} 裁决`,
          { runId, gateId: openGate.gateId, expiresAt: openGate.expiresAt },
        )
      }
    }

    // 预检通过 → 创建/重取写入器（owner.lock 在此获取；E_RUN_LOCKED 表示另一进程仍持有）。
    if (journal === null) {
      const dir = options.journalDir ?? this.journalDir
      const last = entries[entries.length - 1]
      if (last === undefined) {
        flowError(ERROR_CODES.E_JOURNAL_INCOMPLETE, `journal 为空，无法 resume（runId=${runId}）`, { runId, path: dir })
      }
      journal = new JournalWriter({
        dir,
        runId,
        now: () => this.clock.now(),
        lock: true,
        startSeq: last.seq,
        prevHash: last.hash,
        mode: 'resume',
        // 旧 v1 journal 续写必须保持 v1（旧串行语义）；v2 续写 v2（双序/epoch+1）。
        recordVersion: replay.journalVersion === 2 ? 2 : 1,
      })
      ownsJournal = true
    }

    // URE/T-U19：stray 留痕（持锁写一条 `gate/stray`，不写 decided、不推进、门禁状态不变），随后抛 `E_GATE_STRAY`。
    if (strayToRecord !== null) {
      const bus = this._runBus()
      const c = this._resumeContext({ runId, flow, graph, journal, budgets, flowHash, replay, stateReplay, options, controller: new AbortController(), entries, bus })
      const { reason, detail, gateId, nodeId, attempt, triggerEventRef, ...rest } = strayToRecord
      const node = nodeId === null ? undefined : graph.nodeById.get(nodeId)
      try {
        this._recordGateStray(c, node ?? null, null, { gateId, attempt, reason, detail, triggerEventRef }, rest)
      } finally {
        if (ownsJournal) journal.close()
      }
      flowError(
        ERROR_CODES.E_GATE_STRAY,
        `裁决未被采纳（${reason} / ${detail}）：门禁 ${gateId} 状态不变（docs/21 §2.4 五步校验）`,
        { runId, gateId, reason, detail },
      )
    }

    if (replay.final) {
      // 已经收口：不重跑，直接返回记录结果
      const bus = this._runBus()
      const c = this._resumeContext({ runId, flow, graph, journal, budgets, flowHash, replay, stateReplay, options, controller: new AbortController(), entries, bus })
      this._recordPermTierFallbackIfNeeded(c, replay)
      const status = replay.final.status ?? RUN_STATUS.SUCCEEDED
      const result = replay.final.result ?? null
      const error = replay.final.error ?? null
      this._record(c, JOURNAL_EVENT.RUN_RESUMED, { fromSeq: replay.lastSeq, alreadyCompleted: true, epoch: c.epoch, ...this._budgetSnapshot(c) })
      // R-13 修复（M1/T1）：早返回路径必须释放 owner.lock（原先缺这一行 → 同进程二次 resume 报 E_INTERNAL）。
      // 顺序：先 _record 写 run/resumed，再 close（close 负责 unlink lock）。
      if (ownsJournal) journal.close()
      return this._buildResult(c, status, result, error, { alreadyCompleted: true })
    }

    const controller = new AbortController()
    const onExternalAbort = () => controller.abort(options.signal?.reason ?? 'external abort')
    if (options.signal) {
      if (options.signal.aborted) controller.abort(options.signal.reason)
      else options.signal.addEventListener('abort', onExternalAbort, { once: true })
    }
    this._registerRun(runId, controller)
    // M1/需求2（多 run 并发）：resume 的事件捕获同样按 run 隔离。
    const bus = this._runBus()

    const c = this._resumeContext({ runId, flow, graph, journal, budgets, flowHash, replay, stateReplay, options, controller, entries, bus })
    // URE/T-U04（仅 dag 面）：登记 artifact 读索引 + 从既有账本重建 artifact/written 索引（恢复后仍可按引用读取）。
    this._attachArtifactLead(c, options)
    // URE/T-U20：登记运行上下文（两面）+ 从既有账本重建该 run 的节点会话登记——重启/恢复后，
    // 崩溃前已 spawn 的节点会话仍构成「活跃 run 的会话子树」（`docs/18` §6 会话子树判定算法）。
    this.liveContexts.set(runId, c)
    this.runRegistry.rebuildNodeSessions(runId, entries, JOURNAL_EVENT.NODE_SPAWNED)
    // URE/T-U18：计划级 verify 设置在创建时冻结——resume 只从账本还原（verifyPort 取 resume 选项）。
    this._attachVerifyContext(c, options, { policy: null, adversarial: false, resume: true })
    // M1/T8（ADR-012 规则 3③）：冻结载荷缺失/损坏 → 读侧强制 safe；**持锁写路径**补一条 perm/tier-fallback
    // （幂等：journal 已有 fallback 事件则不再重复；孤儿旧 journal 仅首次 resume 补记）。
    this._recordPermTierFallbackIfNeeded(c, replay)
    const wallTimer = this._startWallClockTimer(controller, c, budgets.maxWallClockMs - (replay.durationMsSoFar ?? 0))
    // URE/T-U17（仅 dag 面）：恢复期间同样装取消锚点监听（resume 不得复活 CANCELLED 终态 run 的口径不变）。
    const onCancelRequested = () => this._recordCancelRequested(c)
    if (c.engineFace === 'dag') controller.signal.addEventListener('abort', onCancelRequested, { once: true })
    this._record(c, JOURNAL_EVENT.RUN_RESUMED, {
      fromSeq: replay.lastSeq,
      resumeCount: replay.resumeCount + 1,
      epoch: c.epoch,
      // PR-04 P1-1：留痕「被打断待恢复节点」按本帧口径（子帧同名节点不误入根帧清单）。
      interrupted: stateReplay.interrupted,
      ...this._budgetSnapshot(c),
    })

    let status = RUN_STATUS.FAILED
    /** @type {any} */
    let result = null
    /** @type {any} */
    let error = null
    try {
      // URE/T-U09（仅 dag 面）：恢复续跑前复校根深度（剩余层数不足以再开任何节点会话 → E_SCOPE_DEPTH → run/ended{failed}）。
      if (c.engineFace === 'dag') assertSessionDepth(c.scope, rootPlanSpec(flow))
      // URE/T-U18：flow 面防绕过（续跑侧）——含 `config.verify` 的流程不得按 flow 面续跑（引擎面以账本记录为准）。
      if (c.engineFace === 'flow' && hasVerifyConfig(flow)) {
        throw new FlowError(
          ERROR_CODES.E_DSL_INVALID,
          'flow 面不支持 config.verify（URE verify 仅对 dag_* 引擎面开放）',
          { errors: [{ path: 'nodes[].config.verify', code: 'CONFIG_UNKNOWN_KEY', message: 'config 不支持键 "verify"（URE/T-U18）' }] },
        )
      }
      // M1/T7（ADR-014）：先应用 resume 带入的 gate 决策/惰性超时，再补账（decided 后崩溃窗口），最后续跑。
      if (resumeGate !== null) {
        if (resumeGate.timeout === true) {
          this._applyResumeTimeout(c, resumeGate.gate)
        } else {
          this._applyResumeGateDecision(c, resumeGate)
        }
      }
      this._reconcileDecidedGates(c)
      const outcome = await this._execute(c)
      status = outcome.status
      result = outcome.result
      if (status === RUN_STATUS.SUSPENDED) {
        // 挂起 → 不写 run/ended（非终态）；journal.close() 释放锁由 finally 统一完成。
      } else {
        c.runStats = this._runStats(c)
        this._recordRunEnded(c, {
          status,
          outputs: result,
          error: null,
          stats: c.runStats,
          ...this._runEndedCancelFields(c),
        })
      }
    } catch (err) {
      if (err instanceof SimulatedCrash) {
        if (ownsJournal) journal.close()
        this._unregisterRun(runId)
        throw err
      }
      // M1/T4：保留抛出值自带的具名错误码（normalizeError 归一），不再用未登记的 E_RUN_FAILED。
      const normalized = err instanceof FlowError ? null : normalizeError(err, { fallbackCode: ERROR_CODES.E_NODE_FAILED })
      const info = err instanceof FlowError ? err : new FlowError(normalized.code, normalized.message, normalized.details)
      error = { code: info.code, message: info.message, details: info.details ?? {} }
      status = info.code === ERROR_CODES.E_RUN_CANCELLED ? RUN_STATUS.CANCELLED : RUN_STATUS.FAILED
      this._markRunningFailed(c, error)
      this._cancelOpenGates(c, 'run-failed:' + String(info.code ?? 'E_UNKNOWN'))
      try {
        c.runStats = this._runStats(c)
        this._recordRunEnded(c, {
          status,
          outputs: null,
          error,
          stats: c.runStats,
          ...this._runEndedCancelFields(c),
        })
      } catch (journalError) {
        this.log(`run/ended 写入失败：${/** @type {Error} */ (journalError).message}`)
      }
    } finally {
      clearTimeout(wallTimer)
      if (ownsJournal) journal.close()
      if (c.engineFace === 'dag') controller.signal.removeEventListener('abort', onCancelRequested)
      if (options.signal) options.signal.removeEventListener('abort', onExternalAbort)
      this._unregisterRun(runId)
    }
    return this._buildResult(c, status, result, error, { resolvedFromJournal: true })
  }

  /** @returns {any} */
  _resumeContext({ runId, flow, graph, journal, budgets, flowHash, replay, stateReplay = replay, options, controller, entries, bus }) {
    /** @type {Map<string, any>} */
    const nodeStates = initialNodeStates(graph)
    for (const node of graph.nodes) {
      // PR-04 P1-1：状态重建五键（nodeStates/sessionIds/edgeStates/variables/interrupted）
      // 取帧隔离 replay——flow 面 stateReplay === replay，行为逐字不变。
      const saved = stateReplay.nodeStates.get(node.id)
      const state = nodeStates.get(node.id)
      if (!saved) continue
      state.attempts = saved.attempts ?? 0
      state.sessionId = stateReplay.sessionIds.get(node.id) ?? saved.sessionId ?? null
      if (saved.status === 'succeeded' || saved.status === 'failed' || saved.status === 'skipped') {
        state.status = saved.status
        state.output = saved.output ?? null
        state.outputs = saved.outputs ?? {}
        state.error = saved.error ?? null
        state.adopted = saved.adopted === true
      } else if (saved.status === NODE_STATUS_WAITING) {
        // M1/T7（ADR-014）：gate 挂起节点保持 waiting（非 pending，不得被调度重跑；由 resume gate 语义推进）
        state.status = NODE_STATUS_WAITING
      } else {
        // interrupted / running / pending → 需要重新执行（attempt 从既有计数继续）
        state.status = NODE_STATUS.PENDING
      }
    }
    /** @type {Map<string, string>} */
    const edgeStates = initialEdgeStates(graph)
    // PR-04 P1-1：边相位同样按帧隔离（子帧 a->c 的 taken/not_taken 不得覆盖根帧同名边相位）。
    for (const [key, value] of stateReplay.edgeStates) edgeStates.set(key, value)
    // M1/T9（ADR-010 规则 5）：resume 递增 epoch；旧 v1 journal 无 order → 回退串行；
    // 有 interrupted 节点（待 adopt/重跑）时也退化串行（adopt 提交路径不参与 settleBuffer 批序，串行最稳）。
    const journalVersion = replay.journalVersion === 2 ? 2 : 1
    const orderEnabled = journalVersion === 2
    /** @type {any} */
    const c = {
      runId,
      flow,
      graph,
      journal,
      bus,
      clock: this.clock,
      variables: jsonSafe({ ...stateReplay.variables, ...(options.variables ?? {}) }, 'resume 变量'),
      nodeStates,
      edgeStates,
      // PR-04（D-14）：cycle 域运行时从账本回填（_rebuildCycleRuntime 见下）。
      cycleRegions: initCycleRegions(graph),
      // U-R04a：预算计数取 FULL replay（根 run 总量口径——子帧节点/重试占用根预算，
      // 冻结注记，不随 P1-1 帧隔离变化）。
      stats: {
        nodeExecutions: replay.nodeExecutionCount,
        retries: replay.retryCount,
        durationMs: replay.durationMsSoFar,
        durationMsSoFar: replay.durationMsSoFar,
      },
      budgets,
      signal: controller.signal,
      hooks: {
        ...this.defaultHooks,
        ...(options.hooks ?? {}),
        ...(typeof options.onNodeSessionSpawned === 'function' ? { onNodeSessionSpawned: options.onNodeSessionSpawned } : {}),
      },
      executorContext: options.executorContext ?? {},
      // URE/T-U15a：resume 侧与 run 侧同源（目录来自引擎部署配置，不随 journal 变化）。
      skillCatalog: this.skillCatalog,
      log: this.log,
      runStart: this.clock.now(),
      softFailures: [],
      endResults: [],
      flowHash,
      wallClockExceeded: false,
      // —— M1/T9 双序/并发上下文 ——
      epoch: (replay.orderEpoch ?? 0) + 1,
      orderEnabled,
      journalVersion,
      ranks: topoRank(graph),
      orderSub: new Map(),
      entryLog: [...(entries ?? [])],
      maxObservedConcurrency: 0,
      running: new Map(),
      settleQueue: [],
      settleSignal: null,
      effectiveConcurrency: 1,
      runStats: null,
      nodeControllers: new Map(),
      // —— M1/T7（ADR-014）：gate 生命周期 / 裁决通道上下文（读侧重放 → 写侧续跑） ——
      approvalPort: options.approvalPort ?? null,
      // —— M1/T8（ADR-012 规则 3③）：运行期权限**只读冻结载荷**；缺失/损坏 → 强制 safe + fallback 留痕 ——
      permissions: jsonSafe(replay.permissions ?? forcedSafePermissions(), 'resume permissions'),
      effectiveTier: isPermTier(replay.permissions?.flowTier) ? replay.permissions.flowTier : 'safe',
      effectiveNodes: replay.permissions?.effectiveNodes ?? {},
      permTierFallback: replay.permTierFallback ?? null,
      gates: new Map(replay.gates instanceof Map ? replay.gates : []),
      suspendedGates: new Map((replay.pendingGates ?? []).map((gate) => [gate.gateId, gate])),
      // —— URE/T-U17：恢复的 run 沿用创建时冻结的引擎面与路径（run/created.payload；旧 journal 无此字段 = flow 面） ——
      ...resolveRecordedIdentity(entries),
      // —— URE/T-U07b（根帧三键基线，同 run()）：planId / parentFrame / planRecords。b 段挂起的子计划
      // 在 resume 入口被显式拒绝（E_GATE_RESUME_UNSUPPORTED），故恢复帧恒为根帧形状。 ——
      planId: null,
      parentFrame: null,
      planRecords: [],
      // E2E-FIX-6 · B：根帧直接下级子计划帧登记（同 run() 根帧；活账份额统计用；纯内存态不进账本）。
      childPlanFrames: [],
      createdRecorded: true,
      // URE/T-U28：节点工具白名单——dag 面在根作用域初始化时从账本还原（见下方）；flow 面恒 null。
      toolsAllowed: null,
      cancelId: null,
      cancelReason: null,
      // —— URE/T-U09：根作用域 / 并发计量器 / 采样重入闸（仅 dag 面初始化；flow 面恒 null/false） ——
      scope: null,
      scopeMeter: null,
      scopeSampling: false,
      // —— URE/T-U04：artifact 存储（注入对象或 null）与 artifact/written 索引（仅 dag 面登记） ——
      artifactStore: null,
      artifacts: new Map(),
      // —— URE/T-U18：verify 上下文（执行器端口取 resume 选项；计划级策略从账本还原；仅 dag 面挂载） ——
      verifyPort: null,
      verifyPolicy: null,
      verifyAdversarial: false,
      verifyPolicySource: null,
    }
    c.effectiveConcurrency = this._computeEffectiveConcurrency(c, flow, {
      forceSerial: (stateReplay.interrupted?.length ?? 0) > 0,
    })
    if (c.engineFace === 'dag') {
      // URE/T-U28：从账本还原工具授权——白名单按拒绝表重新派生（纵深）；根作用域 grants = 同一白名单
      // （作用域内任何子层都不可能经 ⊆ 规则重新拿到被拒工具）。
      const toolAllowance = recordedToolAllowanceOf(entries)
      c.toolsAllowed = toolAllowance.toolsAllowed
      this._initRootScope(
        c,
        budgets,
        this._resolveMaxSessionDepth(options.maxSessionDepth, c.engineFace),
        toolAllowance.toolsAllowed,
        scopeHighWaterOf(entries),
      )
      // PR-04（D-14）：cycle 域运行时回填——traversals / exited / 回边相位决定
      // （「回边已选中未重臂」崩溃窗口：pendingDecision 恢复 selected=true，域静默后 drain 补重臂）。
      this._rebuildCycleRuntime(c, entries)
    }
    return c
  }

  // ================= M1/T7：resume 的 gate 决策应用 / 惰性超时 / 崩溃补账 =================

  /**
   * 把 resume 携带的 gate 决策落账并结算节点（ADR-014 规则 3/5：恢复/补账，不再发起 approval）。
   * @param {any} c
   * @param {any} info preflight 校验后的决策（含 approvalRef/decisionSource/amendWrites）
   */
  _applyResumeGateDecision(c, info) {
    const gate = info.gate
    const node = c.graph.nodeById.get(gate.nodeId)
    const state = c.nodeStates.get(gate.nodeId)
    const attempt = Math.max(1, state?.attempts ?? gate.attempt ?? 1)
    this._applyGateDecisionJournal(
      c,
      node,
      gate,
      {
        decision: info.decision,
        decisionSource: info.decisionSource,
        approvalRef: info.approvalRef,
        rationale: info.rationale,
        amendVars: info.amendVars,
        amendWrites: info.amendWrites,
        ...(isPlainObject(info.settlement) ? { settlement: info.settlement } : {}),
      },
      attempt,
    )
    // URE/T-U19（仅 dag 面）：决策已确实应用 → `gate/applied`（docs/18 §4 五值闭集；**只在应用时落账**）。
    // 结算通道带中心事件 id 与幂等键；宿主 approvalRef 通道幂等键同样按 (gateId, attempt) 派生。
    if (c.engineFace === 'dag') {
      this._record(
        c,
        JOURNAL_EVENT.GATE_APPLIED,
        {
          gateId: gate.gateId,
          nodeId: node.id,
          path: c.runPath,
          planId: null,
          attempt,
          centerEventId: info.settlement?.centerEventId ?? null,
          idempotencyKey: info.settlement?.idempotencyKey ?? settlementIdempotencyKey(gate.gateId, attempt),
          result: info.decision === 'reject' ? 'rejected' : 'resumed',
        },
        node.id,
        { attempt },
      )
    }
    this._settleGateDecisionOnNode(c, node, gate, this._gateSettlement(gate, node), attempt)
  }

  /**
   * URE/T-U19：结算通道预检（零账本；`docs/21` §2.4 五步校验的入口）。全部通过 → 返回可直接应用的 `resumeGate`
   * （随后与宿主 approvalRef 通道共用 `_applyResumeGateDecision`）；任一步失败 → 返回待留痕的 stray 描述。
   * 以下情形直接抛错且零账本：挂起中的 run 令牌丢失（跨进程 → `E_GATE_RESUME_UNSUPPORTED`）、envelope 缺 gateId（`E_USAGE`）、
   * policy_auto 不满足 HB-5（`E_GATE_APPROVAL_REQUIRED`，与 `options.gate` 通道同口径）、amend 越界（`E_GATE_AMEND_DENIED`）。
   * @param {{ runId: string, entries: any[], replay: any, graph: any, settlement: { settleCapability?: unknown, envelope: unknown } }} input
   * @returns {{ ok: true, resumeGate: any } | { ok: false, stray: any }}
   */
  _preflightSettlement({ runId, entries, replay, graph, settlement }) {
    const envelope = normalizeSettlementEnvelope(settlement.envelope)
    const gate = replay.gates.get(envelope.gateId) ?? null
    const gateNode = gate !== null ? graph.nodeById.get(gate.nodeId) : undefined
    const requiredClass = this._evidenceClassRequiredOf(gateNode)
    const runFinalStatus = replay.final?.status ?? null
    const caps = this.capabilityLeads.get(runId) ?? null
    /** stray 描述（`docs/20` reason × `docs/21` detail）；无法派生令牌时 `settleCapabilityFingerprint` 为 null。 */
    const strayOf = (reason, detail, settleCapabilityFingerprint, extras = {}) => ({
      gateId: envelope.gateId,
      nodeId: gate?.nodeId ?? null,
      attempt: gate?.attempt ?? envelope.attempt ?? 1,
      reason,
      detail,
      triggerEventRef:
        this._ledgerGateRef(entries, envelope.gateId, JOURNAL_EVENT.GATE_DECIDED) ??
        this._ledgerGateRef(entries, envelope.gateId, JOURNAL_EVENT.GATE_OPENED) ??
        this._ledgerGateRef(entries, null, JOURNAL_EVENT.RUN_CREATED),
      source: envelope.source,
      channel: envelope.channel,
      evidenceClass: envelope.evidenceClass ?? null,
      evidenceClassRequired: requiredClass,
      settleCapabilityFingerprint,
      envelopeDigest: envelope.payloadDigest,
      ...extras,
    })
    if (caps === null) {
      // 令牌丢失（跨进程/重启）：挂起中的 run 无法校验 payloadDigest → fail-closed 且零账本；
      // 但「已结算二次」（U-22）与「run 已终态」（U-26）无需秘密即可判定 → 照常判 stray 并留痕（迟到/重复结算审计可见）。
      if (gate?.status === GATE_STATUS.DECIDED) return { ok: false, stray: strayOf('duplicate', 'duplicate', null) }
      if (runFinalStatus !== null) {
        return {
          ok: false,
          stray: strayOf(runFinalStatus === RUN_STATUS.CANCELLED ? 'late-after-cancel' : 'unavailable', 'run-terminal', null, {
            runStatus: runFinalStatus,
          }),
        }
      }
      flowError(
        ERROR_CODES.E_GATE_RESUME_UNSUPPORTED,
        `run ${runId} 的进程内能力令牌已丢失（跨进程/重启）：结算通道不可用（fail-closed）`,
        { runId, reason: 'capability-lost' },
      )
    }
    // 呈现的 settle 令牌由 validateSettlement 第 ① 步与引擎派生值常量时间比对（缺失 / 错令牌 → bad-envelope）。
    const presented = typeof settlement.settleCapability === 'string' ? settlement.settleCapability : ''
    const expectedSettle = deriveSettleCapability(caps.runKey, envelope.gateId)
    const verdict = validateSettlement({
      envelope,
      expectedSettle,
      presentedSettle: presented,
      gate,
      openRecord: this._ledgerGatePayload(entries, envelope.gateId, JOURNAL_EVENT.GATE_OPENED),
      requiredClass,
      runFinalStatus,
    })
    if (verdict.ok !== true) {
      return { ok: false, stray: strayOf(verdict.reason, verdict.detail, capabilityFingerprint(expectedSettle)) }
    }
    const decision = envelope.decision
    // HB-5 四条件同样约束结算通道的 policy_auto（不因「中心回执」绕过档位/超时下限/副作用限制）。
    if (envelope.source === 'policy_auto') {
      const policyCheck = checkPolicyAutoAllowed({
        effectiveTier: this._nodeTierFromPermissions(replay.permissions, gate.nodeId),
        onTimeout: gateNode?.config?.onTimeout,
        timeoutMs: gate.timeoutMs,
        sideEffects: gateNode?.config?.sideEffects,
        policyAutoMinTimeoutMs: this._policyAutoFloor(replay.permissions),
      })
      if (policyCheck.ok !== true) {
        flowError(
          ERROR_CODES.E_GATE_APPROVAL_REQUIRED,
          `结算的 policy_auto 决策不满足 HB-5 四条件（${policyCheck.violated.join(', ')}）：只允许人工通道或引擎超时（fail-closed）`,
          { runId, gateId: envelope.gateId, hb: 'HB-5', violated: policyCheck.violated },
        )
      }
    }
    /** @type {Array<{ name: string, value: unknown }>} */
    let amendWrites = []
    if (decision === 'amend') {
      amendWrites = this._validateGateAmend(gateNode, decision, envelope.amendVars).writes
    }
    const receipt = envelope.receipt
    return {
      ok: true,
      resumeGate: {
        gate,
        decision,
        decisionSource: envelope.source,
        approvalRef:
          typeof receipt?.hostApprovalRef === 'string'
            ? receipt.hostApprovalRef
            : typeof receipt?.panelReceiptId === 'string'
              ? receipt.panelReceiptId
              : null,
        rationale: envelope.rationale,
        amendVars: envelope.amendVars,
        amendWrites,
        settlement: {
          evidenceClass: verdict.evidenceClass,
          channel: envelope.channel,
          centerEventId: envelope.eventId,
          requestDigest: envelope.requestDigest,
          actor: envelope.actor,
          settleCapabilityFingerprint: capabilityFingerprint(expectedSettle),
          idempotencyKey: settlementIdempotencyKey(envelope.gateId, envelope.attempt),
          receipt:
            envelope.source === 'human'
              ? {
                  nonce: sha256Hex(
                    canonicalJson({
                      gateId: envelope.gateId,
                      attempt: envelope.attempt,
                      eventId: envelope.eventId,
                      payloadDigest: envelope.payloadDigest,
                    }),
                  ).slice(7, 39),
                  oneShot: true,
                  ...(envelope.channel === 'panel' ? { panelReceiptId: receipt.panelReceiptId } : { hostApprovalRef: receipt.hostApprovalRef }),
                }
              : null,
        },
      },
    }
  }

  /** 账本条目引用（`{runId, seq, eventHash}`；`docs/20` evidenceRefs 形态）。 */
  _entryRef(entry) {
    return { runId: entry.run, seq: entry.seq, eventHash: entry.hash }
  }

  /** 自尾部查找某门禁（`gateId === null` 时不按门禁过滤）的指定事件引用；找不到 → null。 */
  _ledgerGateRef(entries, gateId, event) {
    for (let i = entries.length - 1; i >= 0; i--) {
      const entry = entries[i]
      if (entry.event !== event) continue
      if (gateId !== null && entry.payload?.gateId !== gateId) continue
      return this._entryRef(entry)
    }
    return null
  }

  /** 取某门禁指定事件的记账载荷（结算校验第 ② 步用记录时的 requestDigest）；找不到 → null。 */
  _ledgerGatePayload(entries, gateId, event) {
    for (let i = entries.length - 1; i >= 0; i--) {
      const entry = entries[i]
      if (entry.event === event && entry.payload?.gateId === gateId) return entry.payload
    }
    return null
  }

  /** 活跃上下文版（`c.entryLog`）。 */
  _findGateEntryRef(c, gateId, event) {
    return this._ledgerGateRef(c.entryLog, gateId, event)
  }

  /**
   * URE/T-U19 / CR-2026-12-03-01：挂起态结算的控制面入口（**引擎控制面，不进模型工具面**）。
   * 中心把一次性回执送达后调用本方法：五步校验通过 → 写 `gate/decided` + `gate/applied` 并续跑；
   * 任一步失败 → 账本落 `gate/stray`、抛 `E_GATE_STRAY`、门禁与 run 状态不变。
   * 等价于 `resume(flowInput, runId, { ...options, settlement })`——结算通道与宿主 approvalRef 通道共用同一续跑路径。
   * @param {string} runId
   * @param {string} settleCapability 该门禁的一次性 settle 令牌（宿主侧经 `capabilitiesOf(runId).settleCapabilityOf(gateId)` 取得）
   * @param {unknown} envelope 中心回执 envelope（`docs/21` §2.4）
   * @param {{ flowInput: any, journal?: object, journalDir?: string, hooks?: object, [key: string]: unknown }} [options] 其余同 `resume()`
   */
  async applySettlement(runId, settleCapability, envelope, options = {}) {
    if (!isPlainObject(options)) {
      flowError(ERROR_CODES.E_USAGE, 'applySettlement：options 必须是对象（需含 flowInput）', { runId })
    }
    if (options.settlement !== undefined || options.gate !== undefined) {
      flowError(ERROR_CODES.E_USAGE, 'applySettlement：options 不得携带 settlement / gate（由本方法构造）', { runId })
    }
    return this.resume(options.flowInput, runId, { ...options, settlement: { settleCapability, envelope } })
  }

  /**
   * 惰性超时应用（无 gate 参数 resume 命中过期 open gate）：由**持锁的** resume 写
   * `gate/decided{decision:'timeout', decisionSource:'timeout'}`，再按 onTimeout 结算。
   * @param {any} c
   * @param {any} gate
   */
  _applyResumeTimeout(c, gate) {
    const node = c.graph.nodeById.get(gate.nodeId)
    const state = c.nodeStates.get(gate.nodeId)
    const attempt = Math.max(1, state?.attempts ?? gate.attempt ?? 1)
    const settlement = this._decideTimeout(c, node, gate, attempt)
    this._settleGateDecisionOnNode(c, node, gate, settlement, attempt)
  }

  /**
   * 在 c 上下文结算 gate 节点（approve/amend/timeout-approve → succeeded + 边求值；
   * reject 无回退/onTimeout=fail → failed + 下游级联 SKIPPED 并抛 run 级错误）。
   * @param {any} c
   * @param {any} node
   * @param {any} gate 已 decided 的 gate
   * @param {{ kind: 'approve' } | { kind: 'route', routeTo: string } | { kind: 'fail', errorCode: string }} settlement
   * @param {number} attempt
   */
  _settleGateDecisionOnNode(c, node, gate, settlement, attempt) {
    const state = c.nodeStates.get(node.id)
    const effectiveAttempt = Math.max(1, attempt, state?.attempts ?? 0)
    state.attempts = effectiveAttempt
    if (settlement.kind === 'fail') {
      const failure = this._gateFailureError(gate, settlement)
      state.status = NODE_STATUS.FAILED
      state.error = failure
      state.output = null
      state.outputs = {}
      state.durationMs = 0
      this._record(
        c,
        JOURNAL_EVENT.NODE_SETTLED,
        {
          nodeId: node.id,
          attempt: effectiveAttempt,
          status: 'failed',
          error: failure,
          durationMs: 0,
          sessionId: state.sessionId ?? null,
          gate: this._gateSummary(gate),
        },
        node.id,
        { attempt: effectiveAttempt },
      )
      this._markGateFailureEdges(c, node)
      c.suspendedGates.delete(gate.gateId)
      throw new FlowError(failure.code, failure.message, { ...failure.details, nodeId: node.id, runLevel: true })
    }
    const raw = this._gateNodeRaw(gate)
    state.status = NODE_STATUS.SUCCEEDED
    state.output = raw
    state.outputs = {}
    state.error = null
    state.durationMs = 0
    this._record(
      c,
      JOURNAL_EVENT.NODE_SETTLED,
      {
        nodeId: node.id,
        attempt: effectiveAttempt,
        status: 'succeeded',
        output: raw,
        outputs: {},
        varWrites: {},
        sessionId: state.sessionId ?? null,
        stopReason: gate.decision === 'timeout' ? 'gate-timeout' : 'gate-approved',
        gate: this._gateSummary(gate),
        durationMs: 0,
      },
      node.id,
      { attempt: effectiveAttempt },
    )
    if (settlement.kind === 'route') {
      this._resolveGateRouteEdges(c, node, settlement.routeTo)
    } else {
      this._resolveOutEdges(c, node, raw, state.lastInput ?? {})
    }
    c.suspendedGates.delete(gate.gateId)
  }

  /**
   * 崩溃补账（ADR-014 规则 5）：`gate/decided` 已落账但节点未 settle（崩溃窗口）→ 按已落账决策
   * 直接结算节点并续跑（**不再需要 approvalPort / 不重复弹门禁**）。幂等：节点已终态则跳过。
   * @param {any} c
   */
  _reconcileDecidedGates(c) {
    for (const gate of [...c.gates.values()]) {
      if (gate.status !== GATE_STATUS.DECIDED) continue
      const state = c.nodeStates.get(gate.nodeId)
      if (!state) continue
      if (state.status === NODE_STATUS.SUCCEEDED || state.status === NODE_STATUS.FAILED || state.status === NODE_STATUS.SKIPPED) {
        continue
      }
      const node = c.graph.nodeById.get(gate.nodeId)
      // amend 变量补写（若崩溃发生在 var/set 之前；同值去重，避免重复事件）
      if (gate.decision === 'amend' && isPlainObject(gate.amendVars)) {
        this._applyAmendWrites(c, node, gate.amendVars, Math.max(1, state.attempts || gate.attempt || 1))
      }
      this._settleGateDecisionOnNode(c, node, gate, this._gateSettlement(gate, node), Math.max(1, state.attempts || gate.attempt || 1))
    }
  }

  /** amend 变量写入（`var/set{by:'approval-channel'}`；同值幂等跳过，供补账复用）。 */
  _applyAmendWrites(c, node, amendVars, attempt) {
    const check = validateAmendVars({ amendVars, whitelist: node?.config?.amendVarWhitelist })
    if (check.ok !== true) {
      flowError(check.code ?? ERROR_CODES.E_GATE_AMEND_DENIED, check.message ?? 'amendVars 校验失败', {
        nodeId: node?.id ?? null,
        denied: check.denied ?? [],
        allowed: check.allowed ?? [],
      })
    }
    for (const write of check.writes) {
      let same = false
      try {
        same = c.variables[write.name] !== undefined && canonicalJson(c.variables[write.name]) === canonicalJson(write.value)
      } catch {
        same = false
      }
      if (same) continue
      c.variables[write.name] = write.value
      this._record(c, JOURNAL_EVENT.VAR_SET, { name: write.name, value: write.value, by: 'approval-channel' }, node.id, { attempt })
    }
  }

  /** 失败/取消收尾：把仍 open 的 gate 标记 cancelled（审计闭合；不改变 run 终态判定）。 */
  _cancelOpenGates(c, reason) {
    if (!(c.gates instanceof Map)) return
    for (const gate of c.gates.values()) {
      if (gate.status !== GATE_STATUS.OPEN) continue
      gate.status = GATE_STATUS.CANCELLED
      gate.cancelledReason = reason
      try {
        this._record(
          c,
          JOURNAL_EVENT.GATE_CANCELLED,
          { gateId: gate.gateId, nodeId: gate.nodeId, attempt: gate.attempt, reason, at: c.clock.now() },
          gate.nodeId,
          { attempt: gate.attempt },
        )
      } catch {
        /* journal 已不可写：保留原始终态错误（尽力而为） */
      }
    }
    if (c.suspendedGates instanceof Map) c.suspendedGates.clear()
  }

  /** 把仍在 running 的节点标记为 failed（硬失败时补记）。 */
  _markRunningFailed(c, error) {
    for (const [nodeId, state] of c.nodeStates) {
      if (state.status !== NODE_STATUS.RUNNING) continue
      state.status = NODE_STATUS.FAILED
      state.error = error
      try {
        this._record(
          c,
          JOURNAL_EVENT.NODE_SETTLED,
          { nodeId, attempt: state.attempts, status: 'failed', error, durationMs: 0, sessionId: state.sessionId ?? null },
          nodeId,
        )
      } catch {
        /* journal 不可写时尽力而为 */
      }
    }
  }
}
