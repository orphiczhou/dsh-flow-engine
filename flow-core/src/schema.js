/**
 * 流程定义校验 + 最小 JSON Schema 子集校验（不引入 ajv，零依赖）。
 *
 * 两层校验：
 * 1) 装载期（validateFlowDefinition）：结构 / 节点类型 / 边 / 环 / 可达性 / 表达式引用 /
 *    变量声明 / join 入度 / loop 硬上限 / 预算 全量静态校验，错误一次列全
 *    （`errors[]`，每条带 `path` + `message` + `code`，能带 nodeId 就带），fail-closed；
 * 2) 运行期（validateJsonSchema）：节点输出门禁，违规 → E_GATE_OUTPUT_SCHEMA，节点失败，绝不静默继续。
 *
 * 支持的 JSON Schema 关键字（闭集，未知关键字在装载期即拒 —— fail-closed）：
 *   type / required / properties / additionalProperties / items / enum / const /
 *   minItems / maxItems / minLength / maxLength / pattern / minimum / maximum / description / title / default
 */

import { ERROR_CODES, FlowError, flowError } from './errors.js'
import { EVIDENCE_CLASS_REQUIRED_VALUES } from './capability.js'
import { collectNativeShapeViolations, collectUnsupportedNativeKeywords, projectNativeSchema } from './native-schema.js'
import { analyzeFlow, findWriteConflicts, nodeWriteSet, CYCLE_MAX_TRAVERSALS } from './scheduler.js'
import { collectRefs, parseRef } from './expr.js'
import { cloneJson, isPlainObject, jsonTypeOf, canonicalJson } from './util.js'
// M1/T7（docs/04 ADR-014 / §18-D5 / ADR-012）：human_gate 编译期闭集校验。
import {
  GATE_CHOICES_DEFAULT,
  GATE_DEFAULT_TIMEOUT_MS,
  GATE_DECISIONS,
  GATE_ON_TIMEOUT,
  normalizeAmendWhitelist,
} from './gates.js'
// M1/T8（docs/04 ADR-012 / docs/08 D7/D7b/D15 / FR-8.3）：permTier 两档严格闭集 + 天花板 + 冻结。
import {
  collectDualPermissionKeys,
  normalizeDeclaredPermissions,
  validatePermissionNodes,
  validatePermissionsDsl,
} from './permissions.js'
// E2E-FIX-5（用户 2026-12-15 20:53 裁决）：缺省 share 对齐 docs/18 §4 预留公式——reserve 比例取根作用域
// 同一常量（scope.js DEFAULT_RESERVE_RATIO；scope.js 只 import errors.js，无循环依赖——architecture 红线照过）。
import { DEFAULT_RESERVE_RATIO } from './scope.js'
import { validateNodeSkillsDeclaration } from './skills.js'

/** 节点类型闭集（执行层支持 start/session/code/condition/join/end；judge/human_gate/loop 预留）。 */
export const NODE_TYPES = Object.freeze([
  'start',
  'session',
  'code',
  'condition',
  'join',
  'end',
  'judge',
  'human_gate',
  'loop',
])

/** 预留类型（校验层放行，执行层无执行器时返回 E_NODE_UNSUPPORTED）。 */
export const RESERVED_NODE_TYPES = Object.freeze(['judge', 'human_gate', 'loop'])

/** 节点失败策略闭集（对齐 PTC per-item null 语义）。 */
export const FAILURE_POLICIES = Object.freeze(['stop', 'continue-null'])

/**
 * M1.2/T-3：session 节点 `config.sessionMode` 可选语义标记闭集（用户裁决 B 档）。
 * 只作 DSL 语义标记（"caller" | "continuable"），**缺省不注入**（否则 hashFlow 变、旧 journal resume 会 E_JOURNAL_FLOW_MISMATCH）。
 */
export const SESSION_MODES = Object.freeze(['caller', 'continuable'])

/**
 * 2026-12-03 / A1 线 F-6（台账 §8.22）：节点 `config` 键闭集——未知键编译期 fail-fast（`CONFIG_UNKNOWN_KEY`，
 * topCode `E_DSL_INVALID`，一次列全 + 编辑距离「是否想写」提示），把「拼错键静默失效」（A1 线实测
 * `agentOption` 少 s 不报错、agentOptions 全丢）变响亮。清单来源 = `src/**` 内全部 `config.<key>` 消费点
 * 全量扫描（2026-12-03）+ 仓库夹具过编译；**新增被消费的键必须同步登记此处**（防加键忘改闭集）。
 * 通用键对所有类型开放；`__inputs`/`__judgeOutputVar` 是 legacy 适配器内部键，仅 adaptedFromLegacy 放行。
 */
const CONFIG_COMMON_KEYS = Object.freeze(['executor', 'retry', 'onError', 'timeoutMs', 'requireVars', 'maxResultBytes'])
export const CONFIG_KEYS_BY_TYPE = Object.freeze({
  start: CONFIG_COMMON_KEYS,
  session: Object.freeze([
    ...CONFIG_COMMON_KEYS,
    'prompt',
    'agentOptions',
    'cwd',
    'sessionMode',
    'outputSchema',
    'outputExtract',
    'simulate', // Demo 执行器（executors.js）
    'output', // 仅子键 maxBytes（engine.js _maxResultBytesFor）；output.schema 不被内核消费
    'sessionId', // Fake 执行器定会话 id（executors.js）
    'skills', // URE/T-U15a：节点技能模板引用清单（session 专有；形状校验 validateNodeSkillsDeclaration）
  ]),
  code: Object.freeze([...CONFIG_COMMON_KEYS, 'expr', 'fn', 'set']), // set = G14 写集登记（scheduler.js nodeWriteSet）
  condition: Object.freeze([...CONFIG_COMMON_KEYS, 'test']),
  join: Object.freeze([...CONFIG_COMMON_KEYS, 'mode']),
  end: Object.freeze([...CONFIG_COMMON_KEYS, 'value']),
  judge: Object.freeze([
    ...CONFIG_COMMON_KEYS,
    'prompt', // judge 判定提示词原文（executors.js buildJudgePrompt）
    'rubric',
    'choices',
    'labels',
    'minConfidence',
    'onInvalid',
    'fallbackVar',
    'agentOptions',
  ]),
  human_gate: Object.freeze([...CONFIG_COMMON_KEYS, 'prompt', 'choices', 'amendVarWhitelist', 'onTimeout', 'onReject', 'sideEffects']),
  loop: Object.freeze([...CONFIG_COMMON_KEYS, 'maxIterations', 'times']),
})
/** session 节点 `config.output` 子键闭集（引擎只读 maxBytes）。 */
const SESSION_OUTPUT_KEYS = Object.freeze(['maxBytes'])
/**
 * `config.agentOptions` 键闭集——对齐 DSH 宿主 AgentOptions 契约 {provider?, model?, reasoningEffort?, maxTokens?, subagentDepth?}
 * （dsh 0.2.2-rc.5 `dsh-subagent/lib/typert.host.js`；宿主版本漂移时按 AGENTS §6 重核）。内核只校验形状、原样透传执行器。
 */
export const AGENT_OPTION_KEYS = Object.freeze(['provider', 'model', 'reasoningEffort', 'maxTokens', 'subagentDepth'])
const LEGACY_INTERNAL_CONFIG_KEYS = Object.freeze(['__inputs', '__judgeOutputVar'])

/**
 * URE/T-U18：verify 不可弱化（docs/16 U-R10 / U-R10a；docs/17 AC-FR-U07-1 / AC-FR-U07-2）。
 * - 策略闭集七值：主序 `none < self-report < artifact ≈ command < llm-judge < composite`
 *   （artifact 与 command 同档、互不弱化）；`human` 不入主序、单列（与任何主序策略不可比）。
 * - `adversarial` 是独立动作维（布尔），不进主序，单独比较（子层关闭父层开启的 → 弱化）。
 * - 节点声明形状：`config.verify = { policy, adversarial?, critical?, rubric? }`；
 *   **仅 `engineFace:"dag"` 接受**（CR 注记⑥：`flow_*` 面编译器保持 M1 行为——`CONFIG_UNKNOWN_KEY`）；
 *   P0 只对 `session` 节点接线（其余类型声明 → `VERIFY_NODE_TYPE_UNSUPPORTED`，显式拒绝、不静默丢弃）。
 */
export const VERIFY_POLICIES = Object.freeze(['none', 'self-report', 'artifact', 'command', 'llm-judge', 'composite', 'human'])
/** `config.verify` 键闭集。 */
export const VERIFY_CONFIG_KEYS = Object.freeze(['policy', 'adversarial', 'critical', 'rubric'])
/** 主序档位（`human` 不在表内 = 单列）。 */
const VERIFY_MAIN_RANK = Object.freeze({ none: 0, 'self-report': 1, artifact: 2, command: 2, 'llm-judge': 3, composite: 4 })
/** 引擎面闭集（单源 = journal.js `ENGINE_FACES`；schema 不 import journal，此处只作校验字面量）。 */
const ENGINE_FACE_VALUES = Object.freeze(['flow', 'dag'])

/**
 * URE/T-U07a（P1）：子计划 `config.subplan` 编译期闭集与缺省（docs/18 §9 DSL 草案 / §4 share 语义 / docs/16 U-R01b）。
 * - 仅 `engineFace:"dag"` + `type:"session"` 节点接受（CR 注记⑥：`flow_*` 面 → 既有 `CONFIG_UNKNOWN_KEY`）；
 *   不新增节点类型。
 * - ★ 三项「Lead 推荐值，待用户确认」收敛于此（改判只动这一块）：
 *   share 缺省均分 → `normalizeSubplanShare()`；outputPolicy.combine 缺省 → `SUBPLAN_COMBINE_DEFAULT`；
 *   静态嵌套深度上限 → `SUBPLAN_MAX_STATIC_DEPTH`（默认深度 3 = 用户 U-D05）。
 */
/** `config.subplan` 键闭集（docs/18 §9 草案里 P1 用到的键；草案其余键一律显式拒绝、不静默忽略）。 */
export const SUBPLAN_KEYS = Object.freeze(['mode', 'share', 'nodes', 'edges'])
/** P1 交付的子计划模式闭集（adaptive / mixed 属 T-U07 后续；其它 → E_SUBPLAN_INVALID）。 */
export const SUBPLAN_MODES_P1 = Object.freeze(['declared'])
/** D-08（T-U35）：dag 面接受的子计划模式闭集（declared = 静态声明；adaptive = 运行期由节点会话调 dag_subplan_run 声明，静态无 nodes/edges）。 */
export const SUBPLAN_MODES_DAG = Object.freeze(['declared', 'adaptive'])
/** `config.outputPolicy.combine` 闭集（merge(expr) 后置 P2+，P1 拒；docs/18 §9 :202）。 */
export const SUBPLAN_COMBINE_VALUES = Object.freeze(['own', 'child'])
/** `config.outputPolicy` 键闭集。 */
export const SUBPLAN_OUTPUT_POLICY_KEYS = Object.freeze(['combine'])
/** `config.onChildFailed` 闭集（docs/16 U-R01b）。 */
export const SUBPLAN_ON_CHILD_FAILED_VALUES = Object.freeze(['fail', 'degrade', 'ask'])
/** ★ D-f（Lead 推荐值，待用户确认）：`outputPolicy.combine` 缺省 = own。 */
export const SUBPLAN_COMBINE_DEFAULT = 'own'
/** U-R01b（冻结）：`onChildFailed` 缺省 = fail。 */
export const SUBPLAN_ON_CHILD_FAILED_DEFAULT = 'fail'
/** ★ 静态嵌套深度上限（默认 3；U-D05；根计划 depth=0，第一层子计划 depth=1，可嵌到 depth=3）。 */
export const SUBPLAN_MAX_STATIC_DEPTH = 3

/**
 * URE/T-U19：`config.evidenceClassRequired` 形状校验（仅 dag 面 human_gate 节点；闭集单源 = `capability.js`）。
 * 非法 → `E_DSL_INVALID`（details.errors 一次列全，code = EVIDENCE_CLASS_UNKNOWN）；合法 → 原字符串。
 * @param {unknown} declared
 * @param {string} [nodePath] violation 路径
 * @returns {string}
 */
export function normalizeEvidenceClassRequired(declared, nodePath = 'config.evidenceClassRequired') {
  const errors = []
  if (typeof declared !== 'string' || !EVIDENCE_CLASS_REQUIRED_VALUES.includes(declared)) {
    errors.push({
      path: nodePath,
      code: 'EVIDENCE_CLASS_UNKNOWN',
      message: `最低证据强度必须是 ${EVIDENCE_CLASS_REQUIRED_VALUES.join(' | ')} 之一（收到：${JSON.stringify(declared) ?? 'undefined'}）`,
    })
  }
  if (errors.length > 0) {
    throw new FlowError(ERROR_CODES.E_DSL_INVALID, 'config.evidenceClassRequired 不合法', { errors })
  }
  return /** @type {string} */ (declared)
}

/**
 * 主序偏序比较：`left` 相对 `right` 的强弱（AC-FR-U07-2）。
 * @param {string} left
 * @param {string} right
 * @returns {'weaker' | 'equal' | 'stronger' | 'incomparable'}
 */
export function comparePolicies(left, right) {
  const leftRank = VERIFY_MAIN_RANK[/** @type {string} */ (left)]
  const rightRank = VERIFY_MAIN_RANK[/** @type {string} */ (right)]
  if (leftRank !== undefined && rightRank !== undefined) {
    if (leftRank < rightRank) return 'weaker'
    if (leftRank > rightRank) return 'stronger'
    return 'equal'
  }
  if (left === 'human' && right === 'human') return 'equal'
  if (!VERIFY_POLICIES.includes(/** @type {string} */ (left)) || !VERIFY_POLICIES.includes(/** @type {string} */ (right))) {
    return flowError(
      ERROR_CODES.E_FLOW_CONFIG,
      `未知 verify 策略："${String(left)}" / "${String(right)}"（闭集：${VERIFY_POLICIES.join(' | ')}）`,
      { left: String(left), right: String(right) },
    )
  }
  return 'incomparable'
}

/**
 * `config.verify` 归一化（编译期与运行期共用——运行期防御「手工拼装 {flow, graph} 绕过编译校验」）。
 * 不合法 → 抛 `E_DSL_INVALID`（details.errors 一次列全，code ∈ VERIFY_SHAPE | VERIFY_POLICY_UNKNOWN）。
 * @param {unknown} declared
 * @param {string} [nodePath] violation 路径前缀
 * @returns {null | { policy: string, adversarial: boolean, critical: boolean, rubric: string | null }}
 */
export function normalizeVerifyConfig(declared, nodePath = 'config.verify') {
  if (declared === undefined || declared === null) return null
  /** @type {Array<{ path: string, message: string, code: string }>} */
  const violations = []
  if (!isPlainObject(declared)) {
    violations.push({
      path: nodePath,
      code: 'VERIFY_SHAPE',
      message: `config.verify 必须是对象 { ${VERIFY_CONFIG_KEYS.join('?, ')}? }（收到 ${JSON.stringify(declared)}）`,
    })
  } else {
    for (const key of Object.keys(declared)) {
      if (VERIFY_CONFIG_KEYS.includes(key)) continue
      violations.push({
        path: `${nodePath}.${key}`,
        code: 'VERIFY_SHAPE',
        message: `config.verify 不支持键 "${key}"（支持：${VERIFY_CONFIG_KEYS.join(', ')}）`,
      })
    }
    const policy = /** @type {Record<string, any>} */ (declared).policy
    if (typeof policy !== 'string' || !VERIFY_POLICIES.includes(policy)) {
      violations.push({
        path: `${nodePath}.policy`,
        code: 'VERIFY_POLICY_UNKNOWN',
        message: `config.verify.policy 必须是闭集之一（${VERIFY_POLICIES.join(' | ')}；收到 ${policy === undefined ? '缺省' : JSON.stringify(policy)}）`,
      })
    }
    for (const key of ['adversarial', 'critical']) {
      const value = /** @type {Record<string, any>} */ (declared)[key]
      if (value !== undefined && typeof value !== 'boolean') {
        violations.push({
          path: `${nodePath}.${key}`,
          code: 'VERIFY_SHAPE',
          message: `config.verify.${key} 必须是布尔值（收到 ${JSON.stringify(value)}）`,
        })
      }
    }
    const rubric = /** @type {Record<string, any>} */ (declared).rubric
    if (rubric !== undefined && (typeof rubric !== 'string' || rubric.trim() === '')) {
      violations.push({ path: `${nodePath}.rubric`, code: 'VERIFY_SHAPE', message: 'config.verify.rubric 必须是非空字符串' })
    }
  }
  if (violations.length > 0) {
    throw new FlowError(ERROR_CODES.E_DSL_INVALID, 'config.verify 不合法', { errors: violations })
  }
  const record = /** @type {Record<string, any>} */ (declared)
  return {
    policy: record.policy,
    adversarial: record.adversarial === true,
    critical: record.critical === true,
    rubric: typeof record.rubric === 'string' ? record.rubric : null,
  }
}

/**
 * ★ URE/T-U07a（D-e）+ E2E-FIX-5（用户 2026-12-15 20:53 裁决「一并修」）：share 缺省的唯一实现。
 * docs/18 §9 :202「share 由节点声明，缺省均分」× docs/18 §4 冻结公式 Σ(兄弟 share × parent.available)
 * ≤ parent.available − reserve_floor（reserve_floor 比例 = scope.js `DEFAULT_RESERVE_RATIO`，根作用域
 * 缺省 20%）→ 裁定为**编译期规范化**：未声明 share 的子计划缺省 = (1 − reserveRatio) / 同层兄弟数 N
 * （N ≥ 2；N ≤ 1 独子取 1——无兄弟竞争），把结果**显式写进规范化 DSL**（引擎运行期零缺省推断、
 * flowHash 稳定）。旧缺省 1/N 在 N ≥ 2 时 Σ = 100% > 可取额度 80%，第 ⌈0.8N⌉+1 个及以后的兄弟
 * granted ≤ 0 被拒（真机 e2e-11-wide32 / e2e-10-wide 宽树饿死根因）；新缺省 Σ = 80% ≤ 80%
 * （含等号合法，scope.js allot 同式）。reserveRatio 取根作用域同一常量（不另造第二常量；DSL 不可
 * 声明、全链同值）。取值域与 `scope.js` `allot` 同谓词：有限数值、`> 0`、`≤ 1`
 * （NaN / Infinity / 越界 / 非数值 → `E_SUBPLAN_INVALID`，fail-closed 不静默钳制）。
 * @param {unknown} declaredShare 声明的 share（undefined = 未声明 → 均分）
 * @param {number} [siblingCount] 同层声明了 subplan 的 session 节点数（均分分母）
 * @param {string} [nodePath] violation 路径
 * @returns {{ share: number, defaulted: boolean }}
 */
export function normalizeSubplanShare(declaredShare, siblingCount = 1, nodePath = 'config.subplan.share') {
  if (declaredShare === undefined) {
    const siblings = Number.isInteger(siblingCount) && siblingCount > 1 ? siblingCount : 1
    // E2E-FIX-5：缺省对齐 docs/18 §4 预留公式（Σ 缺省 = 1 − reserveRatio，恒 ≤ 可取额度）。
    // siblings ≤ 1（独子）仍取 1：独子无兄弟竞争，全量可用（合计 > 1 的现行处理不受影响）。
    return { share: siblings > 1 ? (1 - DEFAULT_RESERVE_RATIO) / siblings : 1, defaulted: true }
  }
  if (typeof declaredShare !== 'number' || !(declaredShare > 0 && declaredShare <= 1)) {
    throw new FlowError(ERROR_CODES.E_SUBPLAN_INVALID, 'config.subplan.share 不合法', {
      errors: [
        {
          path: nodePath,
          code: 'SUBPLAN_SHARE_INVALID',
          message: `share 必须是 (0, 1] 内的有限数值（scope.js allot 同谓词；收到 ${JSON.stringify(declaredShare) ?? 'undefined'}）`,
        },
      ],
    })
  }
  return { share: declaredShare, defaulted: false }
}

/** 编辑距离（Levenshtein，两行滚动数组；用于未知键「是否想写」提示，阈值 ≤2）。 */
function editDistance(a, b) {
  const left = String(a)
  const right = String(b)
  if (left === right) return 0
  let previous = Array.from({ length: right.length + 1 }, (_, index) => index)
  for (let i = 1; i <= left.length; i += 1) {
    const current = [i]
    for (let j = 1; j <= right.length; j += 1) {
      current[j] = Math.min(previous[j] + 1, current[j - 1] + 1, previous[j - 1] + (left[i - 1] === right[j - 1] ? 0 : 1))
    }
    previous = current
  }
  return previous[right.length]
}

/**
 * 最近似键（距离 ≤2 的最近者；并列取先出现者；大小写不敏感比较）。
 * 另加「包含」规则：键长 ≥4 且是某候选键的子串（如 `effort` ⊂ `reasoningEffort`，A1 线实测拼写）→ 也算命中；
 * 包含命中排在编辑距离命中之后（精确近似优先）。
 */
function nearestConfigKey(key, candidates) {
  const lowered = String(key).toLowerCase()
  let best = null
  let bestDistance = 3
  let contains = null
  for (const candidate of candidates) {
    const candidateLowered = candidate.toLowerCase()
    const distance = editDistance(lowered, candidateLowered)
    if (distance < bestDistance) {
      best = candidate
      bestDistance = distance
    }
    if (contains === null && lowered.length >= 4 && candidateLowered.includes(lowered) && candidateLowered !== lowered) {
      contains = candidate
    }
  }
  return best ?? contains
}

/** DSL 版本闭集（compile 层校验）。 */
export const SUPPORTED_DSL_VERSIONS = Object.freeze(['0.1', '0.1.0', 'mvp'])

/** HB-7 硬帽：并发上限（docs/08 / docs/04 §18-D6；声明超帽 → 编译期 E_FLOW_BUDGET_INVALID，不得静默钳）。2026-12-15 D-07：3→5。 */
export const HB7_MAX_CONCURRENCY = 5

/**
 * HB-7 预算硬帽键清单（M1/T8；docs/04 ADR-012 规则 5 / docs/08 v1.4 FR-8.3）：
 * 流程可下调、**不可超硬帽**；声明值 > 硬帽 → 编译期 `E_FLOW_BUDGET_INVALID`（**不静默钳制**）。
 * 键为内核预算键（`maxRunMs`/`nodeTimeoutMs` 是文档别名，解析后映射到 maxWallClockMs/defaultNodeTimeoutMs）。
 */
export const HB7_HARD_CAPS = Object.freeze({
  /** 2026-12-15 D-07（docs/22）：单流程总节点 32→64。 */
  maxNodes: 64,
  /** 2026-12-15 D-07：总时间长度 30min→4h（14_400_000ms）。 */
  maxWallClockMs: 14_400_000,
  /** 2026-12-15 D-07：单节点超时 10min→20min（1_200_000ms）。 */
  defaultNodeTimeoutMs: 1_200_000,
  maxRetriesTotal: 16,
  maxConcurrency: HB7_MAX_CONCURRENCY,
})

/** 默认预算（对齐 docs/04 §3.5 limits，flow.budgets 可覆盖；HB-7 硬帽 2026-12-15 D-07 生效值）。 */
export const DEFAULT_BUDGETS = Object.freeze({
  /** 编译期：节点总数上限（HB-7 硬帽 = 64（D-07）；插件 config.maxNodes 缺省 64） */
  maxNodes: 64,
  /** 运行期：节点执行次数（含重试的每次尝试）上限，防失控 */
  maxNodeExecutions: 256,
  /** 运行期：重试总次数（跨节点累计）上限 */
  maxRetriesTotal: 16,
  /** 运行期：总耗时上限（含 resume 前累计耗时）。B2′：时间缺省保持 120_000 不变（未声明 limits 的流程保留快速失败；4h 是硬帽，声明即可达）。 */
  maxWallClockMs: 120_000,
  /** 单节点单次尝试默认超时。B2′：缺省保持 30_000 不变（20min 是硬帽，声明即可达）。 */
  defaultNodeTimeoutMs: 30_000,
  /** loop 节点迭代硬上限（缺省 20，超限 BUDGET_EXCEEDED） */
  maxLoopIterations: 20,
  /** 并发上限（M1/T9，ADR-010 / §18-D6；2026-12-15 D-07：默认 5，HB-7 硬帽也是 5（声明 >5 → 编译期 E_FLOW_BUDGET_INVALID）。 */
  maxConcurrency: 5,
})

/** 预算键别名（兼容 docs/04 的 limits 命名）。 */
const BUDGET_ALIASES = Object.freeze({
  maxRunMs: 'maxWallClockMs',
  nodeTimeoutMs: 'defaultNodeTimeoutMs',
})

/** 默认行为配置。 */
export const DEFAULT_DEFAULTS = Object.freeze({
  /** 节点出边全部 when 不成立时：fail → run FAILED（E_EDGE_NO_MATCH）；succeed → 静默跳过 */
  onNoMatch: 'fail',
})

/** 支持的 JSON Schema 关键字闭集。 */
export const SUPPORTED_SCHEMA_KEYWORDS = Object.freeze([
  'type',
  'required',
  'properties',
  'additionalProperties',
  'items',
  'enum',
  'const',
  'minItems',
  'maxItems',
  'minLength',
  'maxLength',
  'pattern',
  'minimum',
  'maximum',
  'description',
  'title',
  'default',
])

/** JSON Schema 类型闭集。 */
const SCHEMA_TYPES = new Set(['string', 'number', 'integer', 'boolean', 'object', 'array', 'null'])

// ===================== M1/T6（docs/04 §6.3 / §18-D5）：judge 节点 =====================

/**
 * judge 非法输出处置策略闭集（docs/04 §6.3）：`fallback`（缺省，走 fallback 分支）|
 * `retry-once`（内部重试一次，仍失败 → E_OUTPUT_INVALID）| `fail`（节点失败）。
 */
export const JUDGE_ON_INVALID = Object.freeze(['fallback', 'retry-once', 'fail'])

/** judge 输出契约字段闭集（§6.3：`{choice, rationale, confidence}`，不允许夹带其它字段）。 */
export const JUDGE_OUTPUT_FIELDS = Object.freeze(['choice', 'rationale', 'confidence'])

/**
 * 合法变量名（fallbackVar / output.var 用）：字母/下划线开头，只含字母、数字、下划线。
 * 与节点 id 的命名风格一致；`@vars.<root>` 引用按第一段匹配。
 */
const VAR_NAME_RE = /^[A-Za-z_][A-Za-z0-9_]*$/

/**
 * 校验 schema 自身是否合法（fail-closed：未知关键字拒绝）。
 * @param {unknown} schema
 * @param {string} path
 * @param {Array<{ path: string, message: string, code: string, nodeId?: string }>} errors
 * @param {string} [nodeId]
 */
export function validateSchemaShape(schema, path, errors, nodeId) {
  /** @param {string} subPath @param {string} message @param {string} [code] */
  const push = (subPath, message, code = ERROR_CODES.E_FLOW_CONFIG) =>
    errors.push({ path: subPath, message, code, ...(nodeId ? { nodeId } : {}) })

  if (!isPlainObject(schema)) {
    push(path, 'outputSchema 必须是对象（JSON Schema 子集）')
    return
  }
  for (const key of Object.keys(schema)) {
    if (!SUPPORTED_SCHEMA_KEYWORDS.includes(key)) {
      push(`${path}.${key}`, `不支持的 schema 关键字 "${key}"（支持：${SUPPORTED_SCHEMA_KEYWORDS.join(', ')}）`)
    }
  }
  if (schema.type !== undefined) {
    const list = Array.isArray(schema.type) ? schema.type : [schema.type]
    if (list.length === 0) push(`${path}.type`, 'type 不能是空数组')
    for (const item of list) {
      if (typeof item !== 'string' || !SCHEMA_TYPES.has(item)) {
        push(`${path}.type`, `未知 type "${item}"（支持：${[...SCHEMA_TYPES].join(' | ')}）`)
      }
    }
  }
  if (schema.required !== undefined && (!Array.isArray(schema.required) || schema.required.some((item) => typeof item !== 'string'))) {
    push(`${path}.required`, 'required 必须是字符串数组')
  }
  if (schema.properties !== undefined) {
    if (!isPlainObject(schema.properties)) {
      push(`${path}.properties`, 'properties 必须是对象')
    } else {
      for (const [key, sub] of Object.entries(schema.properties)) {
        validateSchemaShape(sub, `${path}.properties.${key}`, errors, nodeId)
      }
    }
  }
  if (schema.items !== undefined) {
    if (Array.isArray(schema.items)) {
      push(`${path}.items`, 'MVP 不支持 tuple 形式 items（数组），只支持单个 schema 对象')
    } else {
      validateSchemaShape(schema.items, `${path}.items`, errors, nodeId)
    }
  }
  if (schema.additionalProperties !== undefined) {
    if (typeof schema.additionalProperties !== 'boolean') {
      push(`${path}.additionalProperties`, 'MVP 只支持 additionalProperties: false')
    } else if (schema.additionalProperties === true) {
      push(`${path}.additionalProperties`, 'MVP 不支持 additionalProperties: true（默认即允许），请省略')
    }
  }
  if (schema.enum !== undefined && !Array.isArray(schema.enum)) {
    push(`${path}.enum`, 'enum 必须是数组')
  }
  for (const key of ['minItems', 'maxItems', 'minLength', 'maxLength', 'minimum', 'maximum']) {
    if (schema[key] !== undefined && (typeof schema[key] !== 'number' || !Number.isFinite(schema[key]))) {
      push(`${path}.${key}`, `${key} 必须是有限数字`)
    }
  }
  if (schema.pattern !== undefined) {
    if (typeof schema.pattern !== 'string') {
      push(`${path}.pattern`, 'pattern 必须是字符串')
    } else {
      try {
        new RegExp(schema.pattern)
      } catch (err) {
        push(`${path}.pattern`, `非法正则：${/** @type {Error} */ (err).message}`)
      }
    }
  }
}

/**
 * judge 判定闭集校验（choices XOR labels）：非空、条目类型合法、无重复值。
 * @param {unknown} value
 * @param {'choices'|'labels'} field
 * @param {string} subPath
 * @param {(subPath: string, message: string) => void} invalid
 */
function validateJudgeClosedSet(value, field, subPath, invalid) {
  if (!Array.isArray(value) || value.length === 0) {
    invalid(subPath, `${field} 必须是非空数组（judge 判定闭集，§6.3）`)
    return
  }
  /** @type {Set<string>} */
  const seen = new Set()
  value.forEach((item, index) => {
    const itemPath = `${subPath}[${index}]`
    if (field === 'labels') {
      if (typeof item !== 'string' || item.trim() === '') {
        invalid(itemPath, 'labels 条目必须是非空字符串')
        return
      }
    } else {
      const type = typeof item
      if (type !== 'string' && type !== 'number' && type !== 'boolean') {
        invalid(itemPath, 'choices 条目必须是 string | number | boolean（判定闭集标量值）')
        return
      }
      if (type === 'number' && !Number.isFinite(item)) {
        invalid(itemPath, 'choices 数值条目必须是有限数')
        return
      }
    }
    const key = canonicalJson(item)
    if (seen.has(key)) invalid(itemPath, `${field} 闭集值重复：${JSON.stringify(item)}`)
    seen.add(key)
  })
}

/**
 * judge 节点专属 DSL 校验（docs/04 §6.3 / §18-D5，M1/T6）。
 *
 * 只校验、一次列全（code=E_DSL_INVALID，带 nodeId/path）；不改写 config。
 * 校验项：
 *  - 不接受 DSL 自带 `output.schema`（输出 schema 由引擎自动合成，防绕过判定闭集）；
 *  - `choices` 与 `labels` **二选一**且闭集非空（choices 为 string|number|boolean，labels 为非空字符串）；
 *  - `minConfidence` ∈ [0,1]；`onInvalid` ∈ {fallback, retry-once, fail}；`rubric` 非空字符串数组（可选）；
 *  - `fallbackVar` 必须是合法变量名（并加入 declaredVars 供 `@vars` 引用静态校验）；
 *  - legacy（docs/04 风格）DSL 必须声明 `output.var`（允许 null = 丢弃判定结果，§6.3 / docs/04 L798）。
 *
 * @param {Record<string, any>} config
 * @param {string} nodePath
 * @param {(subPath: string, message: string, code?: string) => void} pushNode
 * @param {Set<string>} declaredVars
 * @param {boolean} adaptedFromLegacy
 */
function validateJudgeNodeConfig(config, nodePath, pushNode, declaredVars, adaptedFromLegacy) {
  /** @param {string} subPath @param {string} message */
  const invalid = (subPath, message) => pushNode(subPath, message, ERROR_CODES.E_DSL_INVALID)

  if (config.outputSchema !== undefined) {
    invalid(
      'config.outputSchema',
      'judge 节点的 output.schema 由引擎自动合成（choice/rationale/confidence 闭集），不允许 DSL 自定义',
    )
  }

  if (config.rubric !== undefined) {
    if (!Array.isArray(config.rubric) || config.rubric.length === 0) {
      invalid('config.rubric', 'rubric 必须是非空字符串数组')
    } else {
      config.rubric.forEach((item, index) => {
        if (typeof item !== 'string' || item.trim() === '') {
          invalid(`config.rubric[${index}]`, 'rubric 条目必须是非空字符串')
        }
      })
    }
  }

  const hasChoices = config.choices !== undefined
  const hasLabels = config.labels !== undefined
  if (hasChoices && hasLabels) {
    invalid('config.choices', 'choices 与 labels 必须二选一（不能同时提供）')
  } else if (!hasChoices && !hasLabels) {
    invalid('config.choices', 'judge 节点必须提供 choices 或 labels 之一（判定闭集非空）')
  }
  if (hasChoices) validateJudgeClosedSet(config.choices, 'choices', 'config.choices', invalid)
  if (hasLabels) validateJudgeClosedSet(config.labels, 'labels', 'config.labels', invalid)

  if (config.minConfidence !== undefined) {
    const value = config.minConfidence
    if (typeof value !== 'number' || !Number.isFinite(value) || value < 0 || value > 1) {
      invalid('config.minConfidence', 'minConfidence 必须是 [0,1] 区间内的有限数')
    }
  }

  if (config.onInvalid !== undefined && !JUDGE_ON_INVALID.includes(config.onInvalid)) {
    invalid('config.onInvalid', `onInvalid 必须是 ${JUDGE_ON_INVALID.join(' | ')} 之一（缺省 fallback）`)
  }

  if (config.fallbackVar !== undefined) {
    if (typeof config.fallbackVar !== 'string' || !VAR_NAME_RE.test(config.fallbackVar)) {
      invalid('config.fallbackVar', 'fallbackVar 必须是合法变量名（字母/下划线开头，只含字母、数字、下划线）')
    } else {
      declaredVars.add(config.fallbackVar)
    }
  }

  if (adaptedFromLegacy) {
    if (!Object.prototype.hasOwnProperty.call(config, '__judgeOutputVar')) {
      invalid('output.var', 'judge 节点必须声明 output.var（可为 null 表示丢弃判定结果，§6.3）')
    } else {
      const outputVar = config.__judgeOutputVar
      if (outputVar !== null && (typeof outputVar !== 'string' || !VAR_NAME_RE.test(outputVar))) {
        invalid('output.var', 'output.var 必须是合法变量名或 null')
      }
    }
  }
}

/**
 * human_gate 节点专属 DSL 校验（docs/04 §6.8 / ADR-014 / §18-D5，M1/T7）。
 *
 * 只校验、一次列全（violation topCode=`E_DSL_INVALID`）；不改写 config。校验项：
 *  - `prompt` 必填非空字符串（裁决问题文本，进 gate/opened 载荷）；
 *  - `choices` 闭集 ⊆ {approve,reject,amend}（缺省 approve/reject/amend）且无重复；
 *  - `amendVarWhitelist` 非空数组、条目形如 `vars.<name>` 或 `<name>`（ADR-014 示例写法）；
 *  - `onTimeout` ∈ {fail,approve,reject,default-branch}；**safe 档（缺省）只允许 fail**，
 *    声明 approve/reject/default-branch → violation `PERM_RELAXED_BLOCK_IN_SAFE`（ADR-012 规则 3/能力矩阵）；
 *  - `onReject` 只支持 `{policy:'route', to}`，且必须有 **gate→to 的真实边**（回退分支不得凭空发明边）；
 *  - `sideEffects` 必须是布尔（`true` 时禁止 relaxed 自动裁决，HB-5 运行期强制）。
 *
 * @param {Record<string, any>} config
 * @param {string} nodePath
 * @param {string} nodeId
 * @param {(subPath: string, message: string, code?: string) => void} pushNode
 * @param {(subPath: string, message: string, violationCode: string) => void} pushViolation
 * @param {{ nodeById: Map<string, any>, edgeKeys: Set<string>, effectiveTier: 'safe' | 'relaxed' }} context
 */
function validateHumanGateNodeConfig(config, nodePath, nodeId, pushNode, pushViolation, context) {
  const { nodeById, edgeKeys, effectiveTier } = context
  /** 通用形状违规（E_DSL_INVALID） */
  const invalid = (/** @type {string} */ subPath, /** @type {string} */ message) =>
    pushNode(subPath, message, ERROR_CODES.E_DSL_INVALID)

  if (typeof config.prompt !== 'string' || config.prompt.trim() === '') {
    invalid('config.prompt', 'human_gate 必须提供非空 config.prompt（裁决问题文本）')
  }

  if (config.choices !== undefined) {
    if (!Array.isArray(config.choices) || config.choices.length === 0) {
      invalid('config.choices', `choices 必须是非空数组（缺省 ${GATE_CHOICES_DEFAULT.join('/')}）`)
    } else {
      /** @type {Set<string>} */
      const seen = new Set()
      config.choices.forEach((item, index) => {
        if (typeof item !== 'string' || !GATE_DECISIONS.includes(item)) {
          invalid(`config.choices[${index}]`, `choices 条目只能是 ${GATE_DECISIONS.join(' | ')}（实际 ${JSON.stringify(item)}）`)
          return
        }
        if (seen.has(item)) invalid(`config.choices[${index}]`, `choices 闭集值重复：${item}`)
        seen.add(item)
      })
    }
  }

  if (config.amendVarWhitelist !== undefined) {
    if (!Array.isArray(config.amendVarWhitelist) || config.amendVarWhitelist.length === 0) {
      invalid('config.amendVarWhitelist', 'amendVarWhitelist 必须是非空数组（空数组等于禁止 amend；不声明即不允许 amendVars）')
    } else {
      try {
        normalizeAmendWhitelist(config.amendVarWhitelist)
      } catch (error) {
        invalid('config.amendVarWhitelist', /** @type {Error} */ (error).message)
      }
    }
  }

  if (config.timeoutMs !== undefined && (typeof config.timeoutMs !== 'number' || !Number.isFinite(config.timeoutMs) || config.timeoutMs <= 0)) {
    invalid('config.timeoutMs', 'human_gate timeoutMs 必须是正数')
  }

  if (config.onTimeout !== undefined) {
    if (!GATE_ON_TIMEOUT.includes(config.onTimeout)) {
      invalid('config.onTimeout', `onTimeout 必须是 ${GATE_ON_TIMEOUT.join(' | ')} 之一（缺省 fail）`)
    } else if (effectiveTier === 'safe' && config.onTimeout !== 'fail') {
      pushViolation(
        'config.onTimeout',
        `safe 档 human_gate 的 onTimeout 只允许 fail（当前声明 "${config.onTimeout}"）：超时自动裁决属 relaxed 能力，须在 permissions.tier="relaxed" 下声明`,
        'PERM_RELAXED_BLOCK_IN_SAFE',
      )
    }
  }

  if (config.onReject !== undefined) {
    if (!isPlainObject(config.onReject)) {
      invalid('config.onReject', 'onReject 必须是对象 { policy:"route", to:"<nodeId>" }')
    } else {
      const onReject = /** @type {Record<string, any>} */ (config.onReject)
      if (onReject.policy !== 'route') {
        invalid('config.onReject.policy', 'onReject.policy 只支持 "route"（显式回退分支）')
      }
      if (typeof onReject.to !== 'string' || onReject.to === '') {
        invalid('config.onReject.to', 'onReject.to 必须是非空节点 id 字符串')
      } else if (onReject.to === nodeId) {
        invalid('config.onReject.to', 'onReject.to 不能是 gate 自身')
      } else if (!nodeById.has(onReject.to)) {
        invalid('config.onReject.to', `onReject.to 引用了不存在的节点 "${onReject.to}"`)
      } else if (!edgeKeys.has(`${nodeId}->${onReject.to}`)) {
        invalid(
          'config.onReject.to',
          `onReject.to=${onReject.to} 缺少 gate→${onReject.to} 的真实边（回退分支必须由图结构声明，不得凭空发明边）`,
        )
      }
    }
  }

  if (config.sideEffects !== undefined && typeof config.sideEffects !== 'boolean') {
    invalid('config.sideEffects', 'sideEffects 必须是布尔值（true = 副作用节点，禁止 relaxed 自动裁决，HB-5）')
  }
}

/**
 * 合成 judge 输出 schema（§6.3 硬口径：fullSchema 含 minimum/maximum，native 投影由
 * `projectNativeSchema()` 在规范化阶段剥离——传给 DSH 的只有 enum/type/required）。
 * 前置：`validateJudgeNodeConfig()` 已通过（choices/labels 闭集非空且合法）。
 *
 * M1/T6-fix（2026-11-11 真机 R-m1-05 P0）：choice 必须带 `type`（DSH 原生子集要求
 * enum/const 节点带 type 或 oneOf，否则真机 `startActivation` 报
 * `schema.properties.choice.enum requires type or oneOf`，任何 judge 节点都无法真机启动）。
 *
 * @param {Record<string, any>} config
 * @returns {{ type: 'object', required: string[], properties: Record<string, any> }}
 */
export function synthesizeJudgeOutputSchema(config) {
  const closedSet = Array.isArray(config.choices)
    ? config.choices
    : Array.isArray(config.labels)
      ? config.labels
      : []
  return {
    type: 'object',
    required: [...JUDGE_OUTPUT_FIELDS],
    properties: {
      choice: synthesizeJudgeChoiceSchema(closedSet),
      rationale: { type: 'string' },
      confidence: { type: 'number', minimum: 0, maximum: 1 },
    },
  }
}

/**
 * 合成 choice 子 schema（M1/T6-fix）。同一标量类型闭集 → `{type, enum}`；
 * 混合标量类型闭集（choices 允许 string|number|boolean 混合）→ `{oneOf:[{type,const},…]}`。
 * DSH 原生子集：enum/const 必须带 type；oneOf 至少 2 项且不得与 enum/const 并列。
 * @param {unknown[]} closedSet
 * @returns {Record<string, any>}
 */
function synthesizeJudgeChoiceSchema(closedSet) {
  const values = closedSet.map((item) => item)
  const types = [...new Set(values.map((item) => judgeChoiceScalarType(item)))]
  if (types.length === 1) return { type: types[0], enum: values }
  return { oneOf: values.map((item) => ({ type: judgeChoiceScalarType(item), const: item })) }
}

/** judge 闭集标量值的 JSON Schema 标量类型（choices 已校验为 string|number|boolean）。 */
function judgeChoiceScalarType(value) {
  if (typeof value === 'boolean') return 'boolean'
  if (typeof value === 'number') return 'number'
  return 'string'
}

/**
 * 最小 JSON Schema 子集校验（运行期门禁）。
 * @param {object} schema
 * @param {unknown} value
 * @param {string} [path]
 * @returns {{ valid: boolean, errors: Array<{ path: string, message: string, keyword: string }> }}
 */
export function validateJsonSchema(schema, value, path = '$') {
  /** @type {Array<{ path: string, message: string, keyword: string }>} */
  const errors = []
  validateValue(schema, value, path, errors)
  return { valid: errors.length === 0, errors }
}

/**
 * @param {object} schema
 * @param {unknown} value
 * @param {string} path
 * @param {Array<{ path: string, message: string, keyword: string }>} errors
 */
function validateValue(schema, value, path, errors) {
  if (isPlainObject(schema) && schema.type !== undefined) {
    const types = Array.isArray(schema.type) ? schema.type : [schema.type]
    const actual = jsonTypeOf(value)
    const matched = types.some((type) => typeMatches(type, value, actual))
    if (!matched) {
      errors.push({ path, message: `期望 type=${types.join(' | ')}，实际 ${actual}`, keyword: 'type' })
      return // 类型不符时不再叠加后续关键字噪声
    }
  }

  if (isPlainObject(schema) && Array.isArray(schema.enum)) {
    if (!schema.enum.some((item) => canonicalJson(item) === canonicalJson(value))) {
      errors.push({ path, message: `值不在 enum 内：${JSON.stringify(value)}`, keyword: 'enum' })
    }
  }
  if (isPlainObject(schema) && Object.prototype.hasOwnProperty.call(schema, 'const')) {
    if (canonicalJson(schema.const) !== canonicalJson(value)) {
      errors.push({ path, message: `值不等于 const：${JSON.stringify(schema.const)}`, keyword: 'const' })
    }
  }

  if (typeof value === 'string' && isPlainObject(schema)) {
    if (typeof schema.minLength === 'number' && value.length < schema.minLength) {
      errors.push({ path, message: `字符串长度 ${value.length} < minLength ${schema.minLength}`, keyword: 'minLength' })
    }
    if (typeof schema.maxLength === 'number' && value.length > schema.maxLength) {
      errors.push({ path, message: `字符串长度 ${value.length} > maxLength ${schema.maxLength}`, keyword: 'maxLength' })
    }
    if (typeof schema.pattern === 'string' && !new RegExp(schema.pattern).test(value)) {
      errors.push({ path, message: `字符串不匹配 pattern /${schema.pattern}/`, keyword: 'pattern' })
    }
  }

  if (typeof value === 'number' && isPlainObject(schema)) {
    if (typeof schema.minimum === 'number' && value < schema.minimum) {
      errors.push({ path, message: `数值 ${value} < minimum ${schema.minimum}`, keyword: 'minimum' })
    }
    if (typeof schema.maximum === 'number' && value > schema.maximum) {
      errors.push({ path, message: `数值 ${value} > maximum ${schema.maximum}`, keyword: 'maximum' })
    }
  }

  if (Array.isArray(value) && isPlainObject(schema)) {
    if (typeof schema.minItems === 'number' && value.length < schema.minItems) {
      errors.push({ path, message: `数组长度 ${value.length} < minItems ${schema.minItems}`, keyword: 'minItems' })
    }
    if (typeof schema.maxItems === 'number' && value.length > schema.maxItems) {
      errors.push({ path, message: `数组长度 ${value.length} > maxItems ${schema.maxItems}`, keyword: 'maxItems' })
    }
    if (isPlainObject(schema.items)) {
      value.forEach((item, index) => validateValue(schema.items, item, `${path}[${index}]`, errors))
    }
  }

  if (isPlainObject(value) && isPlainObject(schema)) {
    if (Array.isArray(schema.required)) {
      for (const key of schema.required) {
        if (!Object.prototype.hasOwnProperty.call(value, key)) {
          errors.push({ path: `${path}.${key}`, message: `缺少必填字段 "${key}"`, keyword: 'required' })
        }
      }
    }
    const properties = isPlainObject(schema.properties) ? schema.properties : {}
    for (const [key, subSchema] of Object.entries(properties)) {
      if (Object.prototype.hasOwnProperty.call(value, key)) {
        validateValue(subSchema, value[key], `${path}.${key}`, errors)
      }
    }
    if (schema.additionalProperties === false) {
      for (const key of Object.keys(value)) {
        if (!Object.prototype.hasOwnProperty.call(properties, key)) {
          errors.push({ path: `${path}.${key}`, message: `不允许的额外字段 "${key}"`, keyword: 'additionalProperties' })
        }
      }
    }
  }
}

/**
 * @param {string} type
 * @param {unknown} value
 * @param {string} actual
 * @returns {boolean}
 */
function typeMatches(type, value, actual) {
  if (type === 'number') return actual === 'number' || actual === 'integer'
  if (type === 'integer') return actual === 'integer'
  return actual === type
}

/**
 * 校验流程定义并规范化（返回 flow + graph + warnings；失败抛 FlowError，details.errors 一次列全）。
 * @param {unknown} def 流程定义 JSON
 * @param {{ sourcePath?: string, adaptedFromLegacy?: boolean, legacyDroppedKeys?: string[], engineFace?: 'flow' | 'dag' }} [options]
 *   `adaptedFromLegacy=true` 表示入参已经过 `adaptLegacyFlow()` 翻译（docs/04 风格），
 *   此时 judge 节点必须声明 `output.var`（§6.3 / docs/04 L798）；
 *   `legacyDroppedKeys` = 适配器静默丢弃的键路径（index.js legacyDroppedKeys），用于未消费守卫（台账 §8.22）；
 *   `engineFace:"dag"` = URE 引擎面（接受 session 节点的 `config.verify`；缺省/`"flow"` 保持 M1 行为——URE/T-U18）。
 *   `skillCatalog`（URE/T-U15a）= 调用方已 `normalizeSkillCatalog()` 的目录记录（或省略 = null）——
 *   编译期 config.skills 静态校验的唯一依据（目录缺失 → 静态 id 落 E_SKILL_CATALOG_MISSING）。
 *   `subplanDepth`/`knownVars`/`ancestorNodeIds`/`budgets` = URE/T-U07a 内部参数（根计划深度 = 0、无祖先层、
 *   预算自声明；子计划递归时传入 depth+1、整池变量名、祖先各层节点 id 并集、**根 resolved budgets**——
 *   S-09 子层自检与根总量检查同一数值来源；不进 index.js 公开面——外部调用方不应手工构造子计划层上下文）。
 * @returns {{ flow: object, graph: ReturnType<typeof analyzeFlow>, warnings: string[] }}
 */
export function validateFlowDefinition(def, options = {}) {
  const sourcePath = options.sourcePath ?? '<flow>'
  // URE/T-U18：引擎面字面量校验（非法面 fail-closed，不静默回落 flow 面）。
  const engineFace = options.engineFace ?? 'flow'
  if (!ENGINE_FACE_VALUES.includes(engineFace)) {
    flowError(ERROR_CODES.E_FLOW_CONFIG, `validateFlowDefinition：未知 engineFace "${String(options.engineFace)}"`, {
      engineFace: options.engineFace,
    })
  }
  const dagFace = engineFace === 'dag'
  // URE/T-U07a：子计划递归深度（根计划 = 0；内部参数，不进 index.js 公开面——只有 normalizeSubplanConfig 递归时传入）
  // 与跨层变量池种子（同一 run 一本账本 → 一个变量池：子计划节点可引用根 variables / 同 run 任意层写变量）。
  const subplanDepth = Number.isInteger(options.subplanDepth) && options.subplanDepth > 0 ? options.subplanDepth : 0
  // URE/T-U07a 补丁（S-01，复核 P2）：祖先层节点 id 并集（子层视角 = 全部祖先层、不含本层；根计划 = 空）。
  // 非字符串成员防御性剔除（正常递归只会传 string[]；防手工构造 options 注入奇形）。
  const ancestorNodeIds = Array.isArray(options.ancestorNodeIds)
    ? options.ancestorNodeIds.filter((id) => typeof id === 'string')
    : []
  /** @type {Array<{ path: string, message: string, code: string, nodeId?: string }>} */
  const errors = []
  /** @type {string[]} */
  const warnings = []
  /**
   * @param {string} path
   * @param {string} message
   * @param {string} [code]
   * @param {string} [nodeId]
   */
  const push = (path, message, code = ERROR_CODES.E_FLOW_SCHEMA, nodeId) =>
    errors.push({ path, message, code, ...(nodeId ? { nodeId } : {}) })

  if (!isPlainObject(def)) {
    flowError(ERROR_CODES.E_FLOW_NOT_OBJECT, '流程定义必须是 JSON 对象', { source: sourcePath })
  }
  const raw = /** @type {Record<string, unknown>} */ (def)

  if (typeof raw.id !== 'string' || raw.id.trim() === '') push('id', '流程 id 必须是非空字符串')
  if (raw.version !== undefined && typeof raw.version !== 'string') push('version', 'version 必须是字符串')
  if (raw.title !== undefined && typeof raw.title !== 'string') push('title', 'title 必须是字符串')
  if (raw.dslVersion !== undefined && !SUPPORTED_DSL_VERSIONS.includes(/** @type {string} */ (raw.dslVersion))) {
    push(
      'dslVersion',
      `未知 DSL 版本 "${raw.dslVersion}"（支持：${SUPPORTED_DSL_VERSIONS.join(' | ')}）`,
      ERROR_CODES.E_DSL_VERSION_UNKNOWN,
    )
  }
  if (raw.variables !== undefined && !isPlainObject(raw.variables)) push('variables', 'variables 必须是对象')

  // —— 2026-12-03 / A1 线 F-5 + F-12（台账 §8.22）：原生路径顶层 vars / outputs 未消费守卫（镜像 §8.6 #1 input/output 守卫）——
  // 顶层 `vars`/`outputs` 只在 legacy 适配路径（流程无显式 start/end/code/condition/join）被 adaptLegacyFlow() 翻译
  // （vars→variables、outputs→end.value）；含控制节点的流程走内核原生路径，二者零消费且 schema 不报
  // → 占位符渲染为空 / 运行级 outputs 恒空（静默；A1 线 60 号意见 F-5/F-12）。编译期 fail-fast；
  // `vars: {}` / `outputs: {}` 空对象不报（既有夹具形状）。只报错、不做 vars→variables 别名（归一化统一已搁置，台账 §8.6 #2）。
  if (options.adaptedFromLegacy !== true) {
    if (Object.prototype.hasOwnProperty.call(raw, 'vars') && !(isPlainObject(raw.vars) && Object.keys(raw.vars).length === 0)) {
      errors.push({
        path: 'vars',
        code: 'VARS_UNCONSUMED',
        topCode: ERROR_CODES.E_DSL_INVALID,
        message:
          '流程声明了顶层 vars（docs/04 便捷写法），但含显式控制节点（start/end/code/condition/join）的流程走内核原生路径，vars 不会被消费（{{vars.x}} 将渲染为空）。请改用顶层 variables，或移除显式控制节点',
      })
    }
    if (Object.prototype.hasOwnProperty.call(raw, 'outputs') && !(isPlainObject(raw.outputs) && Object.keys(raw.outputs).length === 0)) {
      errors.push({
        path: 'outputs',
        code: 'OUTPUTS_UNCONSUMED',
        topCode: ERROR_CODES.E_DSL_INVALID,
        message:
          '流程声明了顶层 outputs（docs/04 便捷写法），但含显式控制节点（start/end/code/condition/join）的流程走内核原生路径，outputs 不会被消费（运行级 outputs 恒空）。运行级结果由 end 节点 config.value 决定，或移除显式控制节点改走便捷形状',
      })
    }
  }
  // 对称缺口：legacy 路径适配器静默丢弃的键（顶层 variables / 未映射的 input.* output.* 子键 / onFailure）
  // 由 compile 经 options.legacyDroppedKeys 传入（index.js legacyDroppedKeys），同样编译期 fail-fast。
  if (options.adaptedFromLegacy === true && Array.isArray(options.legacyDroppedKeys)) {
    for (const dropped of options.legacyDroppedKeys) {
      if (dropped === 'variables') {
        errors.push({
          path: 'variables',
          code: 'VARIABLES_UNCONSUMED_ON_LEGACY',
          topCode: ERROR_CODES.E_DSL_INVALID,
          message:
            '流程使用 docs/04 便捷形状（input/output、无显式控制节点），此路径只消费顶层 vars；声明的顶层 variables 不会被消费。请改用顶层 vars，或改用原生形状（config.prompt + io.inputs/io.setVariables）',
        })
        continue
      }
      const segments = dropped.split('.')
      const leaf = segments[segments.length - 1]
      const section = segments.length > 1 ? segments[segments.length - 2] : null
      const hint = leaf === 'onFailure' ? '；是否想写 "onError"（适配器只消费 onError）' : ''
      errors.push({
        path: dropped,
        code: 'LEGACY_KEY_UNCONSUMED',
        topCode: ERROR_CODES.E_DSL_INVALID,
        message:
          section === 'input' || section === 'output'
            ? `docs/04 便捷形状的 ${section}.${leaf} 未被适配器映射（将被静默丢弃）。请改用 node.config.*（原生形状），或删除该键`
            : `节点声明了 ${leaf}，但 docs/04 便捷形状适配器不消费该键（将被静默丢弃）${hint}`,
      })
    }
  }

  // —— M1/T8 permTier（docs/04 ADR-012；严格闭集 + 单一权威键位 `permissions` + 流程级天花板）——
  // 只认 `permissions.tier` 精确 'safe' | 'relaxed'（缺省 safe）；非法值/未知键/双键位/relaxed 子块
  // → 编译期 `E_DSL_INVALID`（violations 一次列全，fail-closed；绝不 fail-open 成 relaxed）。
  // 编译期无 callerTier（ceiling 在 run 创建时由 permissions.resolvePermissions 取 min 并冻结）。
  const permissionsValidation = validatePermissionsDsl(raw.permissions, collectDualPermissionKeys(raw))
  for (const violation of permissionsValidation.violations) errors.push(violation)
  const declaredTier = permissionsValidation.declaredTier
  const declaredPermissions = normalizeDeclaredPermissions(raw.permissions, declaredTier)

  // —— defaults ——
  /** @type {Record<string, unknown>} */
  const defaults = { ...DEFAULT_DEFAULTS }
  if (raw.defaults !== undefined) {
    if (!isPlainObject(raw.defaults)) {
      push('defaults', 'defaults 必须是对象')
    } else {
      for (const [key, value] of Object.entries(raw.defaults)) {
        if (key === 'nodeTimeoutMs') {
          if (typeof value !== 'number' || !Number.isFinite(value) || value <= 0) {
            push(`defaults.${key}`, 'nodeTimeoutMs 必须是正数')
          } else {
            defaults[key] = value
          }
        } else if (key === 'onNoMatch') {
          if (value !== 'fail' && value !== 'succeed') {
            push(`defaults.${key}`, 'onNoMatch 必须是 fail | succeed')
          } else {
            defaults.onNoMatch = value
          }
        } else {
          push(`defaults.${key}`, `未知默认项 "${key}"（支持：nodeTimeoutMs, onNoMatch）`)
        }
      }
    }
  }

  // —— budgets（兼容 docs/04 limits 命名别名）——
  /** @type {Record<string, number>} */
  // URE/T-U07a 补丁（S-09）：子层预算与根**同源**——子计划递归传入根 resolved budgets（选项直用，逐层拷贝）；
  // 子层自检（validateGraphChecks 的 maxNodes 等）与根总量检查用同一数值来源，报错不再回退 DEFAULT_BUDGETS
  // 与根声明打架。childDef 只含 {id,nodes,edges}（无 budgets/limits 键），下方合并分支在子层不触发；
  // 根层（options.budgets 未传）行为逐字不变。
  const budgets = isPlainObject(options.budgets)
    ? { .../** @type {Record<string, number>} */ (options.budgets) }
    : { ...DEFAULT_BUDGETS }
  /** @type {Map<string, string>} 声明路径（HB-7 违规要指回**声明处**，而不是内部键名）。 */
  const declaredBudgetPaths = new Map()
  if (raw.budgets !== undefined) {
    if (!isPlainObject(raw.budgets)) {
      push('budgets', 'budgets 必须是对象')
    } else {
      for (const [rawKey, value] of Object.entries(raw.budgets)) {
        const key = BUDGET_ALIASES[rawKey] ?? rawKey
        if (!Object.prototype.hasOwnProperty.call(DEFAULT_BUDGETS, key)) {
          push(
            `budgets.${rawKey}`,
            `未知预算键 "${rawKey}"（支持：${[...Object.keys(DEFAULT_BUDGETS), ...Object.keys(BUDGET_ALIASES)].join(', ')}）`,
            ERROR_CODES.E_FLOW_BUDGET_INVALID,
          )
        } else if (typeof value !== 'number' || !Number.isFinite(value) || value <= 0) {
          push(`budgets.${rawKey}`, '预算必须是正数', ERROR_CODES.E_FLOW_BUDGET_INVALID)
        } else {
          budgets[key] = value
          declaredBudgetPaths.set(key, `budgets.${rawKey}`)
        }
      }
    }
  }
  if (defaults.nodeTimeoutMs !== undefined) {
    budgets.defaultNodeTimeoutMs = /** @type {number} */ (defaults.nodeTimeoutMs)
    if (!declaredBudgetPaths.has('defaultNodeTimeoutMs')) declaredBudgetPaths.set('defaultNodeTimeoutMs', 'defaults.nodeTimeoutMs')
  }

  // —— limits（docs/04 风格别名；2026-11-11 真机复跑发现：核心 DSL 之前**静默忽略** limits）——
  // 语义：`limits` 是 `budgets` 的文档别名；仅在 budgets 未显式声明同键时生效（budgets 权威）。
  // `maxSessions` 为 docs/04 legacy 键，M1 无对应预算，显式接受并忽略（不静默报错，与 legacy adapter 口径一致）。
  if (raw.limits !== undefined) {
    if (!isPlainObject(raw.limits)) {
      push('limits', 'limits 必须是对象')
    } else {
      // A1 线 F-10（2026-12-03，台账 §8.22）：limits 同时接受「文档名」（maxRunMs / nodeTimeoutMs）与
      // 「预算规范名」（maxWallClockMs / defaultNodeTimeoutMs，journal run/created.limits 用的键），
      // 两套名字指向同一预算键——不再因键名不一致把合法声明判成 E_FLOW_BUDGET_INVALID。
      const LIMIT_ALIASES = Object.freeze({
        maxNodes: 'maxNodes',
        maxRunMs: 'maxWallClockMs',
        maxWallClockMs: 'maxWallClockMs',
        nodeTimeoutMs: 'defaultNodeTimeoutMs',
        defaultNodeTimeoutMs: 'defaultNodeTimeoutMs',
        maxConcurrency: 'maxConcurrency',
        maxLoopIterations: 'maxLoopIterations',
      })
      for (const [rawKey, value] of Object.entries(raw.limits)) {
        if (rawKey === 'maxSessions') continue
        const key = LIMIT_ALIASES[rawKey]
        if (key === undefined) {
          push(
            `limits.${rawKey}`,
            `未知 limits 键 "${rawKey}"（支持：${Object.keys(LIMIT_ALIASES).join(', ')}, maxSessions[legacy 忽略]；maxRunMs≡maxWallClockMs，nodeTimeoutMs≡defaultNodeTimeoutMs）`,
            ERROR_CODES.E_FLOW_BUDGET_INVALID,
          )
          continue
        }
        if (typeof value !== 'number' || !Number.isFinite(value) || value <= 0) {
          push(`limits.${rawKey}`, 'limits 预算值必须是正数', ERROR_CODES.E_FLOW_BUDGET_INVALID)
          continue
        }
        if (!declaredBudgetPaths.has(key)) {
          budgets[key] = value
          declaredBudgetPaths.set(key, `limits.${rawKey}`)
        }
      }
    }
  }

  // —— M1/T8（HB-7 硬帽，docs/04 ADR-012 规则 5）：五键任一声明值 > 硬帽 → 编译期拒绝 ——
  // **不静默钳制**（AGENTS.md §6 / docs/08 v1.4 FR-8.3）；流程可下调，不可放大。
  for (const [key, cap] of Object.entries(HB7_HARD_CAPS)) {
    const value = budgets[key]
    if (!Number.isFinite(value) || value <= cap) continue
    const declarationPath = declaredBudgetPaths.get(key) ?? `budgets.${key}`
    push(
      declarationPath,
      `${declarationPath}=${value} 超过 HB-7 硬帽 ${cap}（流程可下调、不可放大；引擎不会在运行期静默钳到上限，请降低声明值）`,
      ERROR_CODES.E_FLOW_BUDGET_INVALID,
    )
  }

  // —— nodes（结构）——
  if (!Array.isArray(raw.nodes) || raw.nodes.length === 0) push('nodes', 'nodes 必须是非空数组')
  /** @type {any[]} */
  const rawNodes = Array.isArray(raw.nodes) ? raw.nodes : []
  /** @type {Map<string, any>} */
  const nodeById = new Map()
  rawNodes.forEach((node, index) => {
    const nodePath = `nodes[${index}]`
    if (!isPlainObject(node)) {
      push(nodePath, '节点必须是对象')
      return
    }
    if (typeof node.id !== 'string' || !/^[A-Za-z_][A-Za-z0-9_-]*$/.test(node.id)) {
      push(`${nodePath}.id`, '节点 id 必须以字母/下划线开头，且只含字母、数字、_、-')
      return
    }
    const nodeId = node.id
    if (nodeById.has(nodeId)) {
      push(`${nodePath}.id`, `重复的节点 id "${nodeId}"`, ERROR_CODES.E_FLOW_DUP_NODE_ID, nodeId)
      return
    }
    if (!NODE_TYPES.includes(node.type)) {
      push(
        `${nodePath}.type`,
        `未知节点类型 "${node.type}"（支持：${NODE_TYPES.join(', ')}）`,
        ERROR_CODES.E_FLOW_NODE_TYPE,
        nodeId,
      )
      return
    }
    if (node.title !== undefined && typeof node.title !== 'string') push(`${nodePath}.title`, 'title 必须是字符串', undefined, nodeId)
    if (node.config !== undefined && !isPlainObject(node.config)) push(`${nodePath}.config`, 'config 必须是对象', undefined, nodeId)
    if (node.io !== undefined && !isPlainObject(node.io)) push(`${nodePath}.io`, 'io 必须是对象', undefined, nodeId)
    nodeById.set(nodeId, node)
  })

  // —— M1/T8（ADR-012 规则 2）：节点级覆盖只能收紧/等于，且只有受控节点（judge|human_gate|supervisor）——
  // 形状违规已在 validatePermissionsDsl 一次列全；这里校验 nodeId/节点类型并算出节点生效档
  // （编译期无 caller ceiling，取声明档；run 创建时 resolvePermissions 再取 min 并冻结）。
  const permissionNodeTiers = validatePermissionNodes(
    isPlainObject(raw.permissions) ? /** @type {Record<string, any>} */ (raw.permissions).nodes : undefined,
    nodeById,
    declaredTier,
    errors,
  )
  /** 编译期流程级生效档（= 声明档；callerOrigin ceiling 在 run 创建时由 permissions.resolvePermissions 取 min）。 */
  const effectiveTier = declaredTier

  // —— edges（结构）——
  if (raw.edges !== undefined && !Array.isArray(raw.edges)) push('edges', 'edges 必须是数组')
  /** @type {any[]} */
  const rawEdges = Array.isArray(raw.edges) ? raw.edges : []
  /** @type {Set<string>} */
  const edgeKeys = new Set()
  rawEdges.forEach((edge, index) => {
    const edgePath = `edges[${index}]`
    if (!isPlainObject(edge)) {
      push(edgePath, '边必须是对象')
      return
    }
    if (typeof edge.from !== 'string' || typeof edge.to !== 'string') {
      push(edgePath, 'from / to 必须是字符串')
      return
    }
    if (edge.from === edge.to) {
      push(edgePath, `自环边 ${edge.from} -> ${edge.to} 不允许`, ERROR_CODES.E_FLOW_EDGE_SELF)
      return
    }
    const missing = [edge.from, edge.to].filter((id) => !nodeById.has(id))
    if (missing.length > 0) {
      push(edgePath, `边引用了不存在的节点：${missing.join(', ')}`, ERROR_CODES.E_FLOW_EDGE_REF)
      return
    }
    const key = `${edge.from}->${edge.to}`
    if (edgeKeys.has(key)) {
      push(edgePath, `重复的边 ${key}（同一对节点只允许一条边）`, ERROR_CODES.E_FLOW_DUP_EDGE)
      return
    }
    // —— PR-04（D-14）回边字段闭集校验（D1/D3/D4/D10，fail-closed）——
    // flow 面：back:true → E_CYCLE_CONFIG（kind:'face'）；back:false 视为普通边（M1 兼容：无 back 声明的
    // 流程不受影响）；两面的 maxTraversals 都只在 back:true 时有意义，缺省/非法一律 E_CYCLE_CONFIG。
    if (edge.back !== undefined && typeof edge.back !== 'boolean') {
      push(edgePath, `edges[${index}].back 必须是布尔值（收到 ${typeof edge.back}）`, ERROR_CODES.E_CYCLE_CONFIG)
    } else if (edge.back === true && !dagFace) {
      push(edgePath, `回边 back:true 只在 dag 引擎面可用（flow 面保持 M1 无环语义）：${edge.from} -> ${edge.to}`, ERROR_CODES.E_CYCLE_CONFIG)
    } else if (edge.back === true) {
      if (edge.maxTraversals === undefined) {
        push(edgePath, `回边 ${edge.from} -> ${edge.to} 缺少 maxTraversals（回边必填：整数 1..${CYCLE_MAX_TRAVERSALS}）`, ERROR_CODES.E_CYCLE_CONFIG)
      } else if (!Number.isInteger(edge.maxTraversals) || edge.maxTraversals < 1 || edge.maxTraversals > CYCLE_MAX_TRAVERSALS) {
        push(edgePath, `回边 ${edge.from} -> ${edge.to} 的 maxTraversals 必须是整数 1..${CYCLE_MAX_TRAVERSALS}（收到 ${JSON.stringify(edge.maxTraversals)}）`, ERROR_CODES.E_CYCLE_CONFIG)
      }
    } else if (edge.maxTraversals !== undefined) {
      push(edgePath, `非回边 ${edge.from} -> ${edge.to} 不允许携带 maxTraversals（该字段只对 back:true 有意义）`, ERROR_CODES.E_CYCLE_CONFIG)
    }
    edgeKeys.add(key)
  })

  // —— 节点类型专属 config 校验 + 表达式静态校验 ——
  const declaredVars = new Set(Object.keys(isPlainObject(raw.variables) ? /** @type {Record<string, unknown>} */ (raw.variables) : {}))
  // URE/T-U07a：跨层变量池——同 run 只有一个变量池：本层 + 嵌套子计划里全部 io.setVariables 预先并入
  // declaredVars（对既有行为中性：declaredVars 只在本循环之后消费，循环内只有 add），子计划递归校验
  // 经 options.knownVars 看到整池（子层 @vars 引用根变量不误伤；未声明引用仍由子层 VAR_UNKNOWN fail-closed）。
  if (Array.isArray(options.knownVars)) {
    for (const varName of options.knownVars) if (typeof varName === 'string') declaredVars.add(varName)
  }
  collectSubplanDeclaredVars([...nodeById.values()], declaredVars)
  // ★ URE/T-U07a（D-e）：share「均分」分母 = 同层声明了 config.subplan 的 session 节点数（dag 面；不区分拓扑并行）。
  const subplanSiblingCount = dagFace
    ? [...nodeById.values()].filter(
        (n) =>
          n.type === 'session' && isPlainObject(n.config) && /** @type {Record<string, any>} */ (n.config).subplan !== undefined,
      ).length
    : 0
  /** URE/T-U07a：规范化产物挂接点（nodeId → { subplan, combine, onChildFailed }；仅 dag 面 session 节点且零违规时登记）。 */
  const subplanPlanInfo = new Map()
  // URE/T-U07a 补丁（S-01）：本层节点 id 集合（模板祖先引用判定 + 同名 shadow 提示用；nodeById 建毕于此）。
  const layerNodeIds = new Set(nodeById.keys())
  for (const [nodeId, node] of nodeById) {
    const index = rawNodes.indexOf(node)
    const nodePath = `nodes[${index}]`
    const config = isPlainObject(node.config) ? node.config : {}
    const nodeType = node.type
    const pushNode = (/** @type {string} */ subPath, /** @type {string} */ message, /** @type {string} */ code = ERROR_CODES.E_FLOW_CONFIG) =>
      push(`${nodePath}.${subPath}`, message, code, nodeId)

    if (node.io !== undefined) {
      const io = /** @type {Record<string, any>} */ (node.io)
      for (const section of ['inputs', 'outputs', 'setVariables']) {
        if (io[section] === undefined) continue
        if (!isPlainObject(io[section])) {
          pushNode(`io.${section}`, `io.${section} 必须是对象（键 → 表达式）`)
          continue
        }
        for (const [key, expr] of Object.entries(io[section])) {
          if (key === '') pushNode(`io.${section}`, '键不能是空字符串')
          validateExprStatic(expr, `${nodePath}.io.${section}.${key}`, nodeById, errors, nodeId)
        }
      }
    }

    // M1.2/T-3：sessionMode 是 session 节点的可选语义标记（闭集 "caller" | "continuable"）。
    // 非法值 → E_DSL_INVALID + 具名 violation（fail-closed；**缺省不注入**——未声明时编译产物 config 不含该键）。
    if (nodeType === 'session' && config.sessionMode !== undefined && !SESSION_MODES.includes(config.sessionMode)) {
      errors.push({
        path: `${nodePath}.config.sessionMode`,
        message: `sessionMode 必须是 ${SESSION_MODES.join(' | ')} 之一（收到 "${String(config.sessionMode)}"）`,
        code: 'SESSION_MODE_INVALID',
        topCode: ERROR_CODES.E_DSL_INVALID,
        nodeId,
      })
    }
    // M1.2/T-3（GLM 复核补强）：sessionMode 是 session 节点**专属**字段——非 session 节点声明即拒
    //（fail-closed；否则该键会静默进入编译产物/hash，违反“只允许 session 节点”口径）。
    if (nodeType !== 'session' && config.sessionMode !== undefined) {
      errors.push({
        path: `${nodePath}.config.sessionMode`,
        message: `sessionMode 是 session 节点专属字段，${nodeType} 节点不得声明`,
        code: 'SESSION_MODE_NOT_SESSION_NODE',
        topCode: ERROR_CODES.E_DSL_INVALID,
        nodeId,
      })
    }

    // —— 2026-11-15 / 台账 §8.6 #1（fork 会话发现，Lead 已复现）：input/output 便捷形状未消费守卫 ——
    // docs/04 便捷形状（node.input.prompt / node.output.var 等）只在 legacy 适配路径（流程不含显式
    // start/end/code/condition/join 节点）被 adaptLegacyFlow() 翻译；含控制节点的流程走内核原生路径，
    // input/output 键无人消费且 schema 不报未知 → 曾被静默丢弃，运行期才以 E_INPUT_INVALID
    // (empty text) 失败（真机 DEMO-P1..P6 六连失败，evidence/m1/T-input-guard/）。修复 = 编译期
    // fail-fast：未走 legacy 适配的流程，节点声明 input/output 即 violation（一次列全，fail-closed）。
    if (options.adaptedFromLegacy !== true) {
      if (Object.prototype.hasOwnProperty.call(node, 'input')) {
        errors.push({
          path: `${nodePath}.input`,
          message:
            '节点声明了 input（docs/04 便捷形状），但含显式控制节点（start/end/code/condition/join）的流程走内核原生路径，input.* 不会被翻译消费（将被静默丢弃）。请改用 config.prompt / config.* / io.inputs，或移除显式控制节点',
          code: 'INPUT_UNCONSUMED',
          topCode: ERROR_CODES.E_DSL_INVALID,
          nodeId,
        })
      }
      if (Object.prototype.hasOwnProperty.call(node, 'output')) {
        errors.push({
          path: `${nodePath}.output`,
          message:
            '节点声明了 output（docs/04 便捷形状），但含显式控制节点（start/end/code/condition/join）的流程走内核原生路径，output.* 不会被翻译消费（将被静默丢弃）。请改用 io.setVariables / io.outputs，或移除显式控制节点',
          code: 'OUTPUT_UNCONSUMED',
          topCode: ERROR_CODES.E_DSL_INVALID,
          nodeId,
        })
      }
    }
    if (nodeType === 'condition' && config.test === undefined) {
      pushNode('config.test', 'condition 节点必须提供 config.test 表达式')
    }
    if (nodeType === 'code') {
      const hasExpr = config.expr !== undefined
      const hasFn = config.fn !== undefined
      if (hasExpr === hasFn) pushNode('config', 'code 节点必须且只能提供 config.expr 或 config.fn 之一')
      if (hasFn) {
        if (!isPlainObject(config.fn) || typeof config.fn.name !== 'string' || config.fn.name.trim() === '') {
          pushNode('config.fn', 'config.fn 必须是 { name: string, args?: unknown[] }')
        } else if (config.fn.args !== undefined && !Array.isArray(config.fn.args)) {
          pushNode('config.fn.args', 'config.fn.args 必须是数组')
        }
      }
    }
    if (nodeType === 'join') {
      if (config.mode !== undefined && config.mode !== 'all') {
        pushNode('config.mode', `MVP 只实现 all-join（等待全部入边 taken）；不支持 mode="${config.mode}"`, ERROR_CODES.E_FLOW_JOIN_MODE)
      }
    }
    if (nodeType === 'loop') {
      const maxIterations = config.maxIterations ?? budgets.maxLoopIterations
      if (typeof maxIterations !== 'number' || !Number.isInteger(maxIterations) || maxIterations <= 0) {
        pushNode('config.maxIterations', 'maxIterations 必须是正整数')
      }
      if (config.times !== undefined) {
        if (typeof config.times !== 'number' || !Number.isInteger(config.times) || config.times <= 0) {
          pushNode('config.times', 'times 必须是正整数')
        } else if (typeof maxIterations === 'number' && config.times > maxIterations) {
          pushNode('config.times', `loop times=${config.times} 超过硬上限 maxIterations=${maxIterations}（LOOP_LIMIT）`)
        }
      }
    }
    if (config.onError !== undefined && !FAILURE_POLICIES.includes(config.onError)) {
      pushNode('config.onError', `onError 必须是 ${FAILURE_POLICIES.join(' | ')} 之一`)
    }
    if (config.retry !== undefined) {
      if (!isPlainObject(config.retry)) {
        pushNode('config.retry', 'retry 必须是对象 { max, backoffMs }')
      } else {
        for (const key of ['max', 'backoffMs']) {
          if (config.retry[key] !== undefined) {
            const v = config.retry[key]
            if (typeof v !== 'number' || !Number.isFinite(v) || v < 0 || (key === 'max' && !Number.isInteger(v))) {
              pushNode(`config.retry.${key}`, `${key} 必须是 >=0 的${key === 'max' ? '整数' : '数字'}`)
            }
          }
        }
      }
    }
    if (config.timeoutMs !== undefined && (typeof config.timeoutMs !== 'number' || !Number.isFinite(config.timeoutMs) || config.timeoutMs <= 0)) {
      pushNode('config.timeoutMs', 'timeoutMs 必须是正数')
    } else if (
      nodeType !== 'human_gate' &&
      typeof config.timeoutMs === 'number' &&
      config.timeoutMs > HB7_HARD_CAPS.defaultNodeTimeoutMs
    ) {
      // HB-7（ADR-012 规则 5；2026-12-15 D-07：1_200_000ms）：单节点执行超时不得超 1_200_000ms；human_gate 的 timeoutMs 是**裁决等待窗**
      // （非节点执行超时，T7 缺省 24h），不属五硬帽键，故豁免。
      pushNode(
        'config.timeoutMs',
        `config.timeoutMs=${config.timeoutMs} 超过 HB-7 硬帽 nodeTimeoutMs=${HB7_HARD_CAPS.defaultNodeTimeoutMs}（不静默钳制）`,
        ERROR_CODES.E_FLOW_BUDGET_INVALID,
      )
    }
    if (config.requireVars !== undefined) {
      if (!Array.isArray(config.requireVars) || config.requireVars.some((name) => typeof name !== 'string' || name === '')) {
        pushNode('config.requireVars', 'requireVars 必须是非空字符串数组')
      }
    }
    if (config.outputSchema !== undefined) {
      validateSchemaShape(config.outputSchema, `${nodePath}.config.outputSchema`, errors, nodeId)
      // A38 内核双保险（M1/T2）：DSH 原生结构化输出只支持受限 keyword 子集；
      // 工具层已有防线，这里让 CLI/直连内核同样 fail-closed（关闭 R-12 纵深缺口）。
      for (const violation of collectUnsupportedNativeKeywords(config.outputSchema, `${nodePath}.config.outputSchema`)) {
        errors.push({
          path: violation.path,
          message: violation.message,
          code: 'NATIVE_SCHEMA_UNSUPPORTED',
          keyword: violation.keyword,
          ...(nodeId ? { nodeId } : {}),
        })
      }
      // M1/T6-fix（2026-11-11 真机 R-m1-05 P0）：DSH 子集还有形状规则（enum/const 必须带
      // type 或 oneOf、oneOf ≥2/不得并列等）。只查 keyword 白名单会让这类 schema 真机才炸。
      for (const violation of collectNativeShapeViolations(config.outputSchema, `${nodePath}.config.outputSchema`)) {
        errors.push({
          path: violation.path,
          message: violation.message,
          code: 'NATIVE_SCHEMA_UNSUPPORTED',
          keyword: violation.keyword,
          ...(nodeId ? { nodeId } : {}),
        })
      }
    }
    // M1/T6（docs/04 §6.3 / §18-D5）：judge 节点专属校验——choices XOR labels 闭集非空、
    // minConfidence/onInvalid/fallbackVar 合法、输出 schema 禁止自定义（引擎自动合成）、
    // legacy DSL 必须声明 output.var（可为 null）。fail-closed，违规一次列全。
    if (nodeType === 'judge') {
      validateJudgeNodeConfig(config, nodePath, pushNode, declaredVars, options.adaptedFromLegacy === true)
      // M1/T6-fix（2026-11-11 真机 R-m1-05 P0）：引擎合成 schema 也必须落在 DSH 原生子集内，
      // 否则真机 startActivation 在 judge 启动阶段即失败（历史缺陷：choice.enum 缺 type）。
      for (const violation of collectNativeShapeViolations(
        synthesizeJudgeOutputSchema(config),
        `${nodePath}.config.judgeOutputSchema`,
      )) {
        errors.push({
          path: violation.path,
          message: `judge 合成 outputSchema 违反 DSH 原生子集：${violation.message}`,
          code: 'NATIVE_SCHEMA_UNSUPPORTED',
          keyword: violation.keyword,
          ...(nodeId ? { nodeId } : {}),
        })
      }
    }
    // M1/T7（docs/04 §6.8 / ADR-014 / §18-D5）：human_gate 专属校验——prompt/choices/amendVarWhitelist/
    // onTimeout/onReject（回退分支须有真实边）/sideEffects；safe 档声明非 fail 的 onTimeout → PERM_RELAXED_BLOCK_IN_SAFE。
    if (nodeType === 'human_gate') {
      const nodeEffectiveTier = permissionNodeTiers[nodeId]?.tier ?? effectiveTier
      validateHumanGateNodeConfig(config, nodePath, nodeId, pushNode, (subPath, message, violationCode) => {
        errors.push({
          path: `${nodePath}.${subPath}`,
          message,
          code: violationCode,
          topCode: ERROR_CODES.E_DSL_INVALID,
          nodeId,
        })
      }, { nodeById, edgeKeys, effectiveTier: nodeEffectiveTier })
      // A48.5 / A-perm-14（ADR-012 规则 5 HB-5④）：relaxed 下 sideEffects:true 节点禁止自动裁决声明
      // （sideEffects 节点只允许人工通道或引擎超时 fail；否则 E02 式副作用自放大）。
      if (nodeEffectiveTier === 'relaxed' && config.sideEffects === true && config.onTimeout !== undefined && config.onTimeout !== 'fail') {
        errors.push({
          path: `${nodePath}.config.onTimeout`,
          message: `relaxed + sideEffects:true 禁止声明 onTimeout="${config.onTimeout}"：副作用节点只能人工通道或引擎超时 fail（HB-5④）`,
          code: 'PERM_SIDEEFFECTS_AUTO_DENIED',
          topCode: ERROR_CODES.E_DSL_INVALID,
          nodeId,
        })
      }
    }
    // 表达式位置静态校验（code/end/condition 的 config 也走统一的算子/引用检查）
    if (nodeType === 'code' && config.expr !== undefined) {
      validateExprStatic(config.expr, `${nodePath}.config.expr`, nodeById, errors, nodeId)
    }
    if (nodeType === 'code' && Array.isArray(config.fn?.args)) {
      validateExprStatic(config.fn.args, `${nodePath}.config.fn.args`, nodeById, errors, nodeId)
    }
    if (nodeType === 'end' && config.value !== undefined) {
      validateExprStatic(config.value, `${nodePath}.config.value`, nodeById, errors, nodeId)
    }
    if (nodeType === 'condition' && config.test !== undefined) {
      validateExprStatic(config.test, `${nodePath}.config.test`, nodeById, errors, nodeId)
    }
    // —— 2026-12-03 / A1 线 F-6（台账 §8.22）：节点 config 闭集校验（未知键 fail-fast + 「是否想写」提示）——
    // 放在既有检查之后：不改变无未知键流程的 violation 顺序/首条 code。未知节点类型已由上面 E_FLOW_NODE_TYPE 报过，跳过。
    const allowedConfigKeys = CONFIG_KEYS_BY_TYPE[nodeType]
    if (allowedConfigKeys !== undefined && isPlainObject(node.config)) {
      const legacyInternals = options.adaptedFromLegacy === true ? LEGACY_INTERNAL_CONFIG_KEYS : []
      // URE/T-U18（CR 注记⑥）：`verify` 仅 dag 面对 session 节点开放；其余面/类型保持 M1 的 CONFIG_UNKNOWN_KEY 行为。
      // URE/T-U19：`evidenceClassRequired` 仅 dag 面对 human_gate 节点开放（门禁最低证据强度声明，docs/21 §3）。
      // URE/T-U07a（CR 注记⑥）：`subplan` / `outputPolicy` / `onChildFailed` 仅 dag 面对 session 节点开放；
      //   `flow_*` 面保持 M1 的 CONFIG_UNKNOWN_KEY（零变化——M1 既有测试原样全绿）。
      const dagFaceKeys =
        !dagFace
          ? []
          : nodeType === 'session'
            ? ['verify', 'subplan', 'outputPolicy', 'onChildFailed']
            : nodeType === 'human_gate'
              ? ['evidenceClassRequired']
              : []
      const faceKeys = dagFaceKeys
      const candidates = [...allowedConfigKeys, ...faceKeys, ...legacyInternals]
      for (const key of Object.keys(node.config)) {
        if (candidates.includes(key)) continue
        // URE/T-U18：dag 面非 session 节点声明 verify → 显式拒绝（不静默丢弃；P0 只对 session 节点接线 verify）。
        if (dagFace && key === 'verify') {
          errors.push({
            path: `${nodePath}.config.verify`,
            code: 'VERIFY_NODE_TYPE_UNSUPPORTED',
            topCode: ERROR_CODES.E_DSL_INVALID,
            nodeId,
            message: `dag 面 config.verify 仅支持 session 节点（${nodeType} 节点声明 verify 不被接受：确定性节点输出无需独立验证）`,
          })
          continue
        }
        // URE/T-U19：dag 面非 human_gate 节点声明 evidenceClassRequired → 显式拒绝（证据强度只对人工门有意义）。
        if (dagFace && key === 'evidenceClassRequired') {
          errors.push({
            path: `${nodePath}.config.evidenceClassRequired`,
            code: 'EVIDENCE_CLASS_NODE_TYPE_UNSUPPORTED',
            topCode: ERROR_CODES.E_DSL_INVALID,
            nodeId,
            message: `dag 面 config.evidenceClassRequired 仅支持 human_gate 节点（${nodeType} 节点声明该键不被接受：最低证据强度只对人工门有意义）`,
          })
          continue
        }
        // URE/T-U07a：dag 面非 session 节点声明 subplan/outputPolicy/onChildFailed → 显式拒绝（不静默丢弃；
        // 子计划只能挂在真实子会话节点上；D-a「不新增节点类型」——type:"subplan" 走既有 E_FLOW_NODE_TYPE）。
        if (dagFace && (key === 'subplan' || key === 'outputPolicy' || key === 'onChildFailed')) {
          errors.push({
            path: `${nodePath}.config.${key}`,
            code: 'SUBPLAN_NODE_TYPE_UNSUPPORTED',
            topCode: ERROR_CODES.E_SUBPLAN_INVALID,
            nodeId,
            message: `dag 面 config.${key} 仅支持 session 节点（${nodeType} 节点声明该键不被接受：子计划只挂在真实子会话节点上）`,
          })
          continue
        }
        // URE/T-U15a：非 session 节点声明 config.skills → E_SKILL_NOT_ALLOWED（两面同源；技能模板只组装会话提示词）。
        if (key === 'skills') {
          errors.push({
            path: `${nodePath}.config.skills`,
            code: ERROR_CODES.E_SKILL_NOT_ALLOWED,
            topCode: ERROR_CODES.E_DSL_INVALID,
            nodeId,
            message: `config.skills 仅支持 session 节点（${nodeType} 节点声明 skills 不被接受：技能模板只组装会话提示词）`,
          })
          continue
        }
        const suggestion = nearestConfigKey(key, candidates)
        errors.push({
          path: `${nodePath}.config.${key}`,
          code: 'CONFIG_UNKNOWN_KEY',
          topCode: ERROR_CODES.E_DSL_INVALID,
          nodeId,
          message: `${nodeType} 节点的 config 不支持键 "${key}"（支持：${allowedConfigKeys.join(', ')}）${suggestion !== null ? `；是否想写 "${suggestion}"？` : ''}`,
        })
      }
      // agentOptions 形状（键闭集对齐宿主 AgentOptions；值形状：路由三键非空字符串，maxTokens/subagentDepth 正整数）
      const agentOptions = node.config.agentOptions
      if (agentOptions !== undefined && candidates.includes('agentOptions')) {
        if (!isPlainObject(agentOptions)) {
          errors.push({
            path: `${nodePath}.config.agentOptions`,
            code: 'AGENT_OPTIONS_SHAPE',
            topCode: ERROR_CODES.E_DSL_INVALID,
            nodeId,
            message: `config.agentOptions 必须是对象 { ${AGENT_OPTION_KEYS.join('?, ')}? }（收到 ${JSON.stringify(agentOptions)}）`,
          })
        } else {
          for (const [key, value] of Object.entries(agentOptions)) {
            if (!AGENT_OPTION_KEYS.includes(key)) {
              const suggestion = nearestConfigKey(key, AGENT_OPTION_KEYS)
              errors.push({
                path: `${nodePath}.config.agentOptions.${key}`,
                code: 'AGENT_OPTIONS_UNKNOWN_KEY',
                topCode: ERROR_CODES.E_DSL_INVALID,
                nodeId,
                message: `config.agentOptions 不支持键 "${key}"（支持：${AGENT_OPTION_KEYS.join(', ')}）${suggestion !== null ? `；是否想写 "${suggestion}"？` : ''}`,
              })
              continue
            }
            const isPositiveInteger = Number.isInteger(value) && value > 0
            const valid = key === 'maxTokens' || key === 'subagentDepth' ? isPositiveInteger : typeof value === 'string' && value.trim() !== ''
            if (!valid) {
              errors.push({
                path: `${nodePath}.config.agentOptions.${key}`,
                code: 'AGENT_OPTIONS_SHAPE',
                topCode: ERROR_CODES.E_DSL_INVALID,
                nodeId,
                message: key === 'maxTokens' || key === 'subagentDepth' ? `config.agentOptions.${key} 必须是正整数（收到 ${JSON.stringify(value)}）` : `config.agentOptions.${key} 必须是非空字符串（收到 ${JSON.stringify(value)}）`,
              })
            }
          }
        }
      }
      // session 节点 config.output 子键：引擎只读 maxBytes；output.schema 不被内核消费（原生用 config.outputSchema，legacy 用 node.output.schema）
      if (nodeType === 'session' && isPlainObject(node.config.output)) {
        for (const key of Object.keys(node.config.output)) {
          if (SESSION_OUTPUT_KEYS.includes(key)) continue
          const hint = key === 'schema' ? '；是否想写 config.outputSchema（原生）或 node.output.schema（docs/04 便捷形状）' : ''
          errors.push({
            path: `${nodePath}.config.output.${key}`,
            code: 'CONFIG_UNKNOWN_KEY',
            topCode: ERROR_CODES.E_DSL_INVALID,
            nodeId,
            message: `session 节点的 config.output 不支持键 "${key}"（支持：${SESSION_OUTPUT_KEYS.join(', ')}）${hint}`,
          })
        }
      }
      // URE/T-U18（仅 dag 面）：verify 形状校验（一次列全；运行期 normalizeVerifyConfig 再防手工拼装的编译产物）。
      if (dagFace && nodeType === 'session' && node.config.verify !== undefined) {
        try {
          normalizeVerifyConfig(node.config.verify, `${nodePath}.config.verify`)
        } catch (err) {
          if (!(err instanceof FlowError)) throw err
          for (const violation of err.details?.errors ?? []) {
            errors.push({ ...violation, topCode: ERROR_CODES.E_DSL_INVALID, nodeId })
          }
        }
      }
      // URE/T-U19（仅 dag 面）：human_gate 的最低证据强度声明取值校验（闭集见 capability.js；运行期 normalizeEvidenceClassRequired 再防手工拼装产物）。
      if (dagFace && nodeType === 'human_gate' && node.config.evidenceClassRequired !== undefined) {
        try {
          normalizeEvidenceClassRequired(node.config.evidenceClassRequired, `${nodePath}.config.evidenceClassRequired`)
        } catch (err) {
          if (!(err instanceof FlowError)) throw err
          for (const violation of err.details?.errors ?? []) {
            errors.push({ ...violation, topCode: ERROR_CODES.E_DSL_INVALID, nodeId })
          }
        }
      }
      // URE/T-U15a：config.skills 声明校验（两面同源；skillCatalog 为调用方已 normalize 的目录记录或 null）。
      // 静态 id 的存在性/版本/占位符覆盖可编译期判定；动态 id（{{…}}）放行到运行期（E_SKILL_UNKNOWN 同码 fail-closed）。
      if (nodeType === 'session' && node.config.skills !== undefined) {
        try {
          validateNodeSkillsDeclaration(node, {
            catalog: options.skillCatalog ?? null,
            nodePath,
          })
        } catch (err) {
          if (!(err instanceof FlowError)) throw err
          for (const violation of err.details?.errors ?? []) {
            errors.push({ ...violation, topCode: ERROR_CODES.E_DSL_INVALID, nodeId })
          }
        }
      }
      // URE/T-U07a（docs/18 §9 :202）：HOST_APPROVAL 只有根计划可声明；子层 human_gate 声明 → E_SUBPLAN_INVALID
      // （子计划层免宿主审批绕过；AUTHENTICATED_BROWSER 子层允许）。subplanDepth>0 只可能来自子计划递归调用。
      if (dagFace && nodeType === 'human_gate' && subplanDepth > 0 && node.config.evidenceClassRequired === 'HOST_APPROVAL') {
        errors.push({
          path: `${nodePath}.config.evidenceClassRequired`,
          code: 'SUBPLAN_HOST_APPROVAL_NON_ROOT',
          topCode: ERROR_CODES.E_SUBPLAN_INVALID,
          nodeId,
          message: '子计划层 human_gate 不得声明 evidenceClassRequired:"HOST_APPROVAL"（只有根计划可声明——docs/18 §9）',
        })
      }
      // —— URE/T-U07a（仅 dag 面 session 节点）：config.subplan / outputPolicy / onChildFailed ——
      // 形状闭集 + ★share 编译期规范化 + 子计划递归走同一套 validateFlowDefinition（透传 engineFace:'dag'）；
      // violations 一次列全（仿 T-U24）；零违规时把规范化结果登记 subplanPlanInfo 供产物挂接（share/缺省物化进 DSL → flowHash 稳定）。
      if (dagFace && nodeType === 'session') {
        const declared = /** @type {Record<string, any>} */ (node.config)
        const hasSubplan = declared.subplan !== undefined
        /** @type {Array<{ path: string, message: string, code: string }>} */
        const subplanErrors = []
        let combine = SUBPLAN_COMBINE_DEFAULT
        let onChildFailed = SUBPLAN_ON_CHILD_FAILED_DEFAULT
        let normalizedShare = null
        // E2E-FIX-6 · B（2026-12-15）：未声明 share 走缺省公式的子计划在编译产物上多带
        // `shareDefaulted: true`（显式声明 share 的子计划不加任何键，产物逐字不变）——
        // 引擎 `_runChildPlan` 据此启用「按剩余头寸均分」的活账份额；进编译产物、进 flowHash
        //（仅影响未声明 share 的流程）。
        let normalizedShareDefaulted = false
        let normalizedSubplan = null
        if (declared.outputPolicy !== undefined) {
          if (!hasSubplan) {
            subplanErrors.push({
              path: `${nodePath}.config.outputPolicy`,
              code: 'SUBPLAN_ORPHAN_POLICY',
              message: 'config.outputPolicy 只能与 config.subplan 同用（本节点未声明 subplan）',
            })
          }
          if (!isPlainObject(declared.outputPolicy)) {
            subplanErrors.push({
              path: `${nodePath}.config.outputPolicy`,
              code: 'OUTPUT_POLICY_SHAPE',
              message: `config.outputPolicy 必须是对象 { combine: 'own' | 'child' }（收到 ${JSON.stringify(declared.outputPolicy)}）`,
            })
          } else {
            for (const key of Object.keys(declared.outputPolicy)) {
              if (SUBPLAN_OUTPUT_POLICY_KEYS.includes(key)) continue
              subplanErrors.push({
                path: `${nodePath}.config.outputPolicy.${key}`,
                code: 'OUTPUT_POLICY_UNKNOWN_KEY',
                message: `config.outputPolicy 不支持键 "${key}"（支持：${SUBPLAN_OUTPUT_POLICY_KEYS.join(', ')}）`,
              })
            }
            const declaredCombine = declared.outputPolicy.combine
            if (declaredCombine !== undefined) {
              if (!SUBPLAN_COMBINE_VALUES.includes(declaredCombine)) {
                subplanErrors.push({
                  path: `${nodePath}.config.outputPolicy.combine`,
                  code: 'OUTPUT_POLICY_COMBINE_UNKNOWN',
                  message: `outputPolicy.combine 必须是 ${SUBPLAN_COMBINE_VALUES.join(' | ')} 之一（收到 ${JSON.stringify(declaredCombine)}；merge(expr) 后置 P2+，P1 不交付——docs/18 §9）`,
                })
              } else combine = declaredCombine
            }
          }
        }
        if (declared.onChildFailed !== undefined) {
          if (!hasSubplan) {
            subplanErrors.push({
              path: `${nodePath}.config.onChildFailed`,
              code: 'SUBPLAN_ORPHAN_POLICY',
              message: 'config.onChildFailed 只能与 config.subplan 同用（本节点未声明 subplan）',
            })
          }
          if (typeof declared.onChildFailed !== 'string' || !SUBPLAN_ON_CHILD_FAILED_VALUES.includes(declared.onChildFailed)) {
            subplanErrors.push({
              path: `${nodePath}.config.onChildFailed`,
              code: 'ON_CHILD_FAILED_UNKNOWN',
              message: `onChildFailed 必须是 ${SUBPLAN_ON_CHILD_FAILED_VALUES.join(' | ')} 之一（缺省 ${SUBPLAN_ON_CHILD_FAILED_DEFAULT}——U-R01b；收到 ${JSON.stringify(declared.onChildFailed)}）`,
            })
          } else onChildFailed = declared.onChildFailed
        }
        if (hasSubplan) {
          if (!isPlainObject(declared.subplan)) {
            subplanErrors.push({
              path: `${nodePath}.config.subplan`,
              code: 'SUBPLAN_SHAPE',
              message: `config.subplan 必须是对象 { mode, share?, nodes[], edges[] } 或 { mode:'adaptive', share? }（收到 ${JSON.stringify(declared.subplan)}）`,
            })
          } else {
            for (const key of Object.keys(declared.subplan)) {
              if (SUBPLAN_KEYS.includes(key)) continue
              // E2E-FIX-6 · B：shareDefaulted 是本编译器自己的材料化产物键（defaulted 子计划回灌重编译
              // 幂等用，见下方 normalizeSubplanShare 调用点）；用户手写该键不是错误但也不额外生效——
              // 缺省路径与否由「未声明 share」或该键同时为 true 决定，语义仍是保守活账。非 true 值拒绝。
              if (key === 'shareDefaulted') {
                if (declared.subplan.shareDefaulted !== true) {
                  subplanErrors.push({
                    path: `${nodePath}.config.subplan.shareDefaulted`,
                    code: 'SUBPLAN_UNKNOWN_KEY',
                    message: `config.subplan.shareDefaulted 只接受内部材料化值 true（收到 ${JSON.stringify(declared.subplan.shareDefaulted)}）`,
                  })
                }
                continue
              }
              subplanErrors.push({
                path: `${nodePath}.config.subplan.${key}`,
                code: 'SUBPLAN_UNKNOWN_KEY',
                message: `config.subplan 不支持键 "${key}"（支持：${SUBPLAN_KEYS.join(', ')}；docs/18 §9 草案其余键 P1 显式拒绝、不静默忽略）`,
              })
            }
            if (!SUBPLAN_MODES_DAG.includes(declared.subplan.mode)) {
              subplanErrors.push({
                path: `${nodePath}.config.subplan.mode`,
                code: 'SUBPLAN_MODE_UNSUPPORTED',
                message: `subplan.mode 必须是 ${SUBPLAN_MODES_DAG.join(' | ')}（收到 ${JSON.stringify(declared.subplan.mode) ?? 'undefined'}；P1 只交付 declared / adaptive，mixed 等其它模式见 docs/19 T-U07 后续，fail-closed 不静默降级）`,
              })
            }
            try {
              // E2E-FIX-6 · B：shareDefaulted === true（本编译器材料化产物回灌）→ 一律走缺省路径
              //（share 按本层兄弟数重算——与当初材料化值同式同分母，重编译产物逐字幂等；
              // 用户手写 share + shareDefaulted:true 时声明 share 被忽略，语义保守不放大）。
              const shareNormalization = normalizeSubplanShare(
                declared.subplan.shareDefaulted === true ? undefined : declared.subplan.share,
                subplanSiblingCount,
                `${nodePath}.config.subplan.share`,
              )
              normalizedShare = shareNormalization.share
              normalizedShareDefaulted = shareNormalization.defaulted === true
            } catch (err) {
              if (!(err instanceof FlowError)) throw err
              for (const violation of err.details?.errors ?? []) subplanErrors.push(violation)
            }
            if (declared.subplan.mode === 'adaptive') {
              // D-08：adaptive 子计划在运行期由节点会话经 dag_subplan_run 声明（静态 DSL 不得携带 nodes/edges/outputPolicy/onChildFailed）。
              for (const staticKey of ['nodes', 'edges']) {
                if (!Object.prototype.hasOwnProperty.call(declared.subplan, staticKey)) continue
                subplanErrors.push({
                  path: `${nodePath}.config.subplan.${staticKey}`,
                  code: 'SUBPLAN_ADAPTIVE_STATIC_FIELD',
                  message: `adaptive 子计划的 ${staticKey} 在运行期由 dag_subplan_run 声明，静态 DSL 不得携带（fail-closed 不静默忽略）`,
                })
              }
              if (declared.outputPolicy !== undefined) {
                subplanErrors.push({
                  path: `${nodePath}.config.outputPolicy`,
                  code: 'SUBPLAN_ADAPTIVE_STATIC_FIELD',
                  message: 'adaptive 节点不得声明 config.outputPolicy（子计划输出直接作为工具结果返回给节点会话，不参与 combine）',
                })
              }
              if (declared.onChildFailed !== undefined) {
                subplanErrors.push({
                  path: `${nodePath}.config.onChildFailed`,
                  code: 'SUBPLAN_ADAPTIVE_STATIC_FIELD',
                  message: 'adaptive 节点不得声明 config.onChildFailed（子计划失败作为工具错误结果返回，由节点会话自行决定重试或上报）',
                })
              }
              normalizedSubplan = {
                mode: 'adaptive',
                share: normalizedShare,
                ...(normalizedShareDefaulted ? { shareDefaulted: true } : {}),
              }
            } else {
            const nodesOk = Array.isArray(declared.subplan.nodes) && declared.subplan.nodes.length > 0
            if (!nodesOk) {
              subplanErrors.push({
                path: `${nodePath}.config.subplan.nodes`,
                code: 'SUBPLAN_NODES_EMPTY',
                message: `config.subplan.nodes 必须是非空数组（收到 ${JSON.stringify(declared.subplan.nodes) ?? 'undefined'}）`,
              })
            }
            const edgesDeclared = declared.subplan.edges
            const edgesOk = edgesDeclared === undefined || Array.isArray(edgesDeclared)
            if (!edgesOk) {
              subplanErrors.push({
                path: `${nodePath}.config.subplan.edges`,
                code: 'SUBPLAN_SHAPE',
                message: `config.subplan.edges 必须是数组（收到 ${JSON.stringify(edgesDeclared)}）`,
              })
            }
            if (subplanDepth + 1 > SUBPLAN_MAX_STATIC_DEPTH) {
              subplanErrors.push({
                path: `${nodePath}.config.subplan`,
                code: 'SUBPLAN_DEPTH_EXCEEDED',
                message: `子计划静态嵌套深度超上限：当前深度 ${subplanDepth + 1} > ${SUBPLAN_MAX_STATIC_DEPTH}（默认深度 3，U-D05；更深层级 → 顶层单节点化）`,
              })
            }
            // 递归条件：形状可递归（nodes 非空数组 + edges 是数组）且深度未超——先查深度再递归（防深嵌套 DoS）；
            // mode/share 的违规不阻断递归（violations 仍一次列全）。
            if (nodesOk && edgesOk && subplanDepth + 1 <= SUBPLAN_MAX_STATIC_DEPTH) {
              const childDef = {
                id: `${nodeId}-subplan`,
                nodes: declared.subplan.nodes,
                edges: edgesDeclared === undefined ? [] : edgesDeclared,
              }
              try {
                const {
                  flow: childFlow,
                  // URE/T-U07a 补丁（S-01）：子层 warning（如同名 shadow 提示）上浮到根 warnings——
                  // 递归此前只取 flow，子层 warning 会被静默丢弃。
                  warnings: childWarnings,
                } = validateFlowDefinition(childDef, {
                  sourcePath: `${sourcePath}#${nodeId}/config.subplan`,
                  engineFace: 'dag',
                  subplanDepth: subplanDepth + 1,
                  knownVars: [...declaredVars],
                  // S-01：祖先层 id 并集 = 全部祖先层 ∪ 本层（子层视角：不含子层自身；本层 id 对子层即祖先）。
                  ancestorNodeIds: [...ancestorNodeIds, ...layerNodeIds],
                  // S-09：根 resolved budgets 直下传（子层自检与根总量检查同源）。
                  budgets,
                  // URE/T-U15a（复核修复 P1-1）：技能目录透传——declared 子计划内 session 节点的
                  // config.skills 静态校验与根层同源（缺传 → 子计划内静态 id 恒落 E_SKILL_CATALOG_MISSING）。
                  skillCatalog: options.skillCatalog,
                })
                if (Array.isArray(childWarnings) && childWarnings.length > 0) warnings.push(...childWarnings)
                // E2E-FIX-6 · B：defaulted 子计划产物多带 shareDefaulted（引擎活账份额的开关；显式 share 无此键）。
                normalizedSubplan = {
                  mode: 'declared',
                  share: normalizedShare,
                  ...(normalizedShareDefaulted ? { shareDefaulted: true } : {}),
                  nodes: childFlow.nodes,
                  edges: childFlow.edges,
                }
              } catch (err) {
                if (!(err instanceof FlowError)) throw err
                // 子层违规逐条上浮：path 前缀挂 owner 节点（定位到「哪个节点的子计划里哪个子节点」），topCode 统一 E_SUBPLAN_INVALID。
                const childViolations = err.details?.violations ?? err.details?.errors
                if (Array.isArray(childViolations) && childViolations.length > 0) {
                  for (const violation of childViolations) {
                    subplanErrors.push({
                      path: `${nodePath}.config.subplan.${violation.path}`,
                      message: violation.message,
                      code: violation.code,
                    })
                  }
                } else {
                  subplanErrors.push({ path: `${nodePath}.config.subplan`, message: err.message, code: err.code })
                }
              }
            }
            }
          }
        }
        if (subplanErrors.length > 0) {
          for (const violation of subplanErrors) errors.push({ ...violation, topCode: ERROR_CODES.E_SUBPLAN_INVALID, nodeId })
        } else if (hasSubplan && normalizedSubplan !== null && normalizedShare !== null) {
          subplanPlanInfo.set(nodeId, {
            subplan: normalizedSubplan,
            combine: normalizedSubplan.mode === 'adaptive' ? SUBPLAN_COMBINE_DEFAULT : combine,
            onChildFailed: normalizedSubplan.mode === 'adaptive' ? SUBPLAN_ON_CHILD_FAILED_DEFAULT : onChildFailed,
          })
        }
      }
      // —— URE/T-U07a：{{parent.<field>}} 模板根静态校验（仅 dag 面根计划层；子计划层放行；flow 面零变化）。
      // 根计划节点无父可取 → 拒（渲染期 {{parent.*}} 归 T-U07b，此处只做静态白名单外收口）。config.subplan
      // 内部属子层（depth≥1 允许 {{parent.*}}），扫描时跳过不下钻。
      if (dagFace && subplanDepth === 0) {
        for (const violation of collectParentTemplateViolations(node.config, nodePath)) {
          errors.push({ ...violation, code: 'PARENT_REF_NO_PARENT', topCode: ERROR_CODES.E_DSL_INVALID, nodeId })
        }
      }
      // —— URE/T-U07a 补丁（S-01，复核 P2）：子层模板引用**祖先层**节点 → 拒（对齐 io 表达式 @nodes.<祖先> 的
      // E_FLOW_REF_UNKNOWN；T-U07b 子帧只认本层节点，运行期必然解析不到 → 静默空串陷阱）。仅判「本层 id 之外
      // 的祖先层 id」；两处都不是 → 不新增校验（与根层口径一致：根层对模板里未知 nodes.* id 不做编译期解析，
      // 保持一致不顺手加严）。根层（ancestorNodeIds 为空）整体跳过——M1 行为零变化。
      if (ancestorNodeIds.length > 0) {
        for (const violation of collectAncestorNodeRefViolations(config, nodePath, layerNodeIds, ancestorNodeIds)) {
          errors.push({ ...violation, code: 'SUBPLAN_TEMPLATE_REF_ANCESTOR', topCode: ERROR_CODES.E_SUBPLAN_INVALID, nodeId })
        }
        // 同名提示（warning 非 error，走既有 warnings 通道）：子层节点 id 与任一祖先层节点 id 相同——
        // 账本按 path 区分层级、解析时子层优先；写清两层路径与取值口径，防 T-U07b 命名解析踩坑。
        if (ancestorNodeIds.includes(nodeId)) {
          warnings.push(
            `SUBPLAN_NODE_ID_SHADOWS_ANCESTOR: 子计划节点 ${nodePath}("${nodeId}") 与祖先层节点 "${nodeId}" 同名` +
              `（子计划层 ${sourcePath}；账本按 path 区分层级，模板/表达式解析子层优先，跨层取值请用 {{parent.*}}）`,
          )
        }
      }
    }
    // 变量写入声明（供 @vars 静态校验）
    if (isPlainObject(node.io?.setVariables)) {
      for (const varName of Object.keys(/** @type {Record<string, unknown>} */ (node.io.setVariables))) declaredVars.add(varName)
    }
  }

  // —— 边表达式静态校验 ——
  rawEdges.forEach((edge, index) => {
    if (!isPlainObject(edge) || edge.when === undefined) return
    validateExprStatic(edge.when, `edges[${index}].when`, nodeById, errors)
  })

  // —— @vars 引用静态校验（A5：引用未声明变量 → VAR_UNKNOWN）——
  for (const node of nodeById.values()) {
    const nodeId = node.id
    /** @type {Array<[string, unknown]>} */
    const positions = []
    for (const section of ['inputs', 'outputs', 'setVariables']) {
      for (const [key, expr] of Object.entries(node.io?.[section] ?? {})) positions.push([`nodes[${rawNodes.indexOf(node)}].io.${section}.${key}`, expr])
    }
    if (node.type === 'condition' && node.config?.test !== undefined) positions.push([`nodes[${rawNodes.indexOf(node)}].config.test`, node.config.test])
    if (node.type === 'code' && node.config?.fn?.args !== undefined) positions.push([`nodes[${rawNodes.indexOf(node)}].config.fn.args`, node.config.fn.args])
    if (node.type === 'code' && node.config?.expr !== undefined) positions.push([`nodes[${rawNodes.indexOf(node)}].config.expr`, node.config.expr])
    if (node.type === 'end' && node.config?.value !== undefined) positions.push([`nodes[${rawNodes.indexOf(node)}].config.value`, node.config.value])
    for (const [path, expr] of positions) {
      for (const ref of collectRefs(expr)) {
        try {
          const parsed = parseRef(ref)
          if (parsed.kind === 'vars' && parsed.path !== '') {
            const rootVar = parsed.path.split('.')[0]
            if (!declaredVars.has(rootVar)) {
              errors.push({
                path,
                message: `引用未声明变量 "vars.${rootVar}"（可在 flow.variables 声明，或由某节点 io.setVariables 写入）`,
                code: ERROR_CODES.E_FLOW_VAR_UNKNOWN,
                nodeId,
              })
            }
          }
        } catch {
          /* 引用语法错误已在 validateExprStatic 中记录 */
        }
      }
    }
  }

  // —— 图级校验（累积错误，不提前中断；环/不可达/入口/join 入度/预算）——
  // URE/T-U07a（HB-7 根总量，U-R04a/UB-8）：dag 面把嵌套子计划节点计入根 limits.maxNodes 总量；
  // flow 面与无嵌套声明恒 0（既有流程的 maxNodes 检查消息逐字不变——M1 零变化）。
  const nestedSubplanNodeCount = dagFace ? countSubplanNodes([...nodeById.values()]) : 0
  validateGraphChecks(nodeById, rawEdges, budgets, push, warnings, nestedSubplanNodeCount)

  // —— M1/T9（ADR-010 规则 4 / G14）：并发度 >1 时并行兄弟写集必须两两不相交（编译期硬约束）——
  validateConcurrencyWriteSets(nodeById, rawEdges, budgets, errors)

  if (errors.length > 0) {
    const first = errors[0]
    flowError(first.topCode ?? first.code, `${sourcePath}: ${first.message}`, {
      source: sourcePath,
      violations: errors.map((item) => ({
        path: item.path,
        message: item.message,
        code: item.code,
        ...(item.nodeId ? { nodeId: item.nodeId } : {}),
        ...(item.keyword ? { keyword: item.keyword } : {}),
        ...(item.nodeIds ? { nodeIds: item.nodeIds } : {}),
        ...(item.key ? { key: item.key } : {}),
      })),
      errors: errors.map((item) => ({
        path: item.path,
        message: item.message,
        code: item.code,
        ...(item.nodeId ? { nodeId: item.nodeId } : {}),
        ...(item.keyword ? { keyword: item.keyword } : {}),
        ...(item.nodeIds ? { nodeIds: item.nodeIds } : {}),
        ...(item.key ? { key: item.key } : {}),
      })),
    })
  }

  // —— 规范化（补默认值；深拷贝后写 index）——
  /** @type {any[]} */
  const normalizedNodes = [...nodeById.values()].map((node, index) => {
    const config = isPlainObject(node.config) ? node.config : {}
    const retry = isPlainObject(config.retry) ? config.retry : {}
    // M1/T7（ADR-014/§6.8）：human_gate 的超时是裁决等待窗（缺省 24h，不继承 nodeTimeoutMs）；
    // 其余节点缺省沿用 budgets.defaultNodeTimeoutMs。
    const timeoutMs =
      config.timeoutMs ?? (node.type === 'human_gate' ? GATE_DEFAULT_TIMEOUT_MS : budgets.defaultNodeTimeoutMs)
    // M1/T6（docs/04 §6.3）：judge 的输出 schema 由引擎自动合成（fullSchema 含 minimum/maximum）；
    // DSL 自带 outputSchema 已在 validateJudgeNodeConfig() 处 fail-closed 拒绝。
    const judgeOutputSchema = node.type === 'judge' ? synthesizeJudgeOutputSchema(config) : null
    const fullOutputSchema =
      judgeOutputSchema !== null ? judgeOutputSchema : isPlainObject(config.outputSchema) ? config.outputSchema : undefined
    // URE/T-U07a：subplan / outputPolicy / onChildFailed 规范化物化（仅 dag 面 session 节点且零违规时登记）——
    // ★share 与缺省值显式写进 DSL（引擎运行期零缺省推断；规范化在 flowHash 计算之前完成 → 同输入同 hash）；
    // 无 subplan 的节点不追加任何键 → 产物字节不变（M1 基线对拍零退化）。
    const subplanInfo = subplanPlanInfo.get(node.id)
    /** @type {Record<string, any>} */
    const normalizedConfig = {
      ...config,
      ...(fullOutputSchema !== undefined ? { outputSchema: fullOutputSchema } : {}),
      executor: config.executor ?? 'default',
      retry: { max: retry.max ?? 0, backoffMs: retry.backoffMs ?? 0 },
      onError: config.onError ?? 'stop',
      timeoutMs,
      ...(node.type === 'join' ? { mode: 'all' } : {}),
      ...(node.type === 'loop'
        ? { maxIterations: config.maxIterations ?? budgets.maxLoopIterations }
        : {}),
      ...(subplanInfo !== undefined
        ? subplanInfo.subplan.mode === 'declared'
          ? { subplan: subplanInfo.subplan, outputPolicy: { combine: subplanInfo.combine }, onChildFailed: subplanInfo.onChildFailed }
          : { subplan: subplanInfo.subplan }
        : {}),
    }
    // 内部校验标记不进入编译产物（只用于 legacy output.var 必填判定）
    if (node.type === 'judge') delete normalizedConfig.__judgeOutputVar
    return {
      id: node.id,
      type: node.type,
      title: typeof node.title === 'string' ? node.title : node.id,
      index,
      config: normalizedConfig,
      io: {
        inputs: isPlainObject(node.io?.inputs) ? node.io.inputs : {},
        outputs: isPlainObject(node.io?.outputs) ? node.io.outputs : {},
        setVariables: isPlainObject(node.io?.setVariables) ? node.io.setVariables : {},
      },
      // M1/T2（§18-D2）：双 schema 并存——config.outputSchema 为 fullSchema（引擎侧 G4），
      // nativeSchema 仅白名单 keyword（传给 DSH startActivation.request.outputSchema）。
      // 编译期已拒绝非白名单 keyword（errors 在上方抛出），此处投影不会丢约束。
      // M1/T6（§6.3）：judge 自动合成 schema 同样走白名单投影——minimum/maximum 只在 fullSchema。
      ...(fullOutputSchema !== undefined
        ? { nativeSchema: projectNativeSchema(fullOutputSchema, { nodeId: node.id }).nativeSchema }
        : {}),
    }
  })
  /** @type {any[]} */
  const normalizedEdges = rawEdges.map((edge, index) => ({
    from: edge.from,
    to: edge.to,
    ...(edge.when === undefined ? {} : { when: edge.when }),
    // PR-04（D-14）：回边字段透传（校验层已保证 back:true ⇒ maxTraversals 合法；back:false 视作普通边）。
    ...(edge.back === undefined ? {} : { back: edge.back }),
    ...(edge.maxTraversals === undefined ? {} : { maxTraversals: edge.maxTraversals }),
    index,
  }))
  const flow = {
    id: raw.id,
    version: typeof raw.version === 'string' ? raw.version : '0.0.0-mvp',
    dslVersion: typeof raw.dslVersion === 'string' ? raw.dslVersion : '0.1',
    title: typeof raw.title === 'string' ? raw.title : raw.id,
    variables: isPlainObject(raw.variables) ? cloneJson(raw.variables) : {},
    defaults,
    budgets,
    // M1/T8（ADR-012）：权限声明规范化（只认 permissions 一处；节点级只能收紧/等于）。
    // 仍只在流程显式声明 permissions 时写入，保证既有流程 flowHash 不变（编译产物=**声明意图**；
    // callerOrigin ceiling + 冻结载荷在 run 创建时由 permissions.resolvePermissions 取 min 后写 run/created）。
    ...(raw.permissions !== undefined
      ? {
          permissions: {
            ...declaredPermissions,
            ...(Object.keys(permissionNodeTiers).length > 0 ? { nodes: permissionNodeTiers } : {}),
          },
        }
      : {}),
    nodes: normalizedNodes,
    edges: normalizedEdges,
  }
  const graph = analyzeFlow(flow, { dagFace })
  // —— PR-04（D-14）静态预算上界（编译期终止保证；设计 §2.2-4）——
  // 最坏情况：每个 cycle 域每节点每轮都执行（maxTraversals+1 轮），域外节点各执行一次；
  // 上界超出 maxNodeExecutions → E_FLOW_BUDGET_INVALID（fail-closed，运行期预算仍独立兜底）。
  if (Array.isArray(graph.cycleRegions) && graph.cycleRegions.length > 0) {
    const regionNodeIds = new Set(graph.cycleRegions.flatMap((region) => region.nodes))
    let worstCase = flow.nodes.length - regionNodeIds.size
    for (const region of graph.cycleRegions) {
      worstCase += (region.backEdge.maxTraversals + 1) * region.nodes.length
    }
    if (worstCase > budgets.maxNodeExecutions) {
      flowError(ERROR_CODES.E_FLOW_BUDGET_INVALID,
        `回边静态预算上界超限：最坏情况 ${worstCase} 次节点执行（域 ${graph.cycleRegions.map((region) => `${region.regionId}:${region.nodes.length}×${region.backEdge.maxTraversals + 1}`).join(' + ')} + 域外 ${flow.nodes.length - regionNodeIds.size}）超过预算 maxNodeExecutions=${budgets.maxNodeExecutions}`,
        { budget: 'maxNodeExecutions', worstCase, limit: budgets.maxNodeExecutions })
    }
  }
  return { flow, graph, warnings }
}

/**
 * M1/T9（ADR-010 规则 4 / G14）：并发写集不相交（编译期硬约束）。
 *
 * 判定对象 = 并行兄弟（拓扑不可比节点对，见 `scheduler.parallelSiblings`）的输出写集
 * （`io.setVariables` 键 + judge `fallbackVar` + code `config.set`）；两两必须不相交，
 * 违反 → violation `CONCURRENCY_WRITE_CONFLICT`（顶层错误码 `E_DSL_INVALID`，含两 nodeId + 冲突键）。
 * 并发度 ≤1（串行）时跳过（无写序竞争）。
 *
 * PR-04（D-14，D7）：全图闭包 + 域内写集两两不相交——回边图不再静默跳过（back 标志透传 +
 * `engineFace:'dag'` 分析）；域节点在全图 descendants 下互相可达（轮间串行），但**任一轮内**
 * 域内节点可并行执行 → 域内全部节点对的写集必须两两不相交（比骨架更严，fail-closed；
 * 裁决 D7=全图闭包，有真实需求再放宽）。
 *
 * 图结构错误（环/重复边等）已由其它校验项报出；此处构造失败时静默跳过，不叠加噪声。
 *
 * @param {Map<string, any>} nodeById
 * @param {any[]} rawEdges
 * @param {Record<string, number>} budgets
 * @param {Array<any>} errors 直接 push（带 topCode/nodeIds/key 富字段）
 */
function validateConcurrencyWriteSets(nodeById, rawEdges, budgets, errors) {
  const concurrency = Number.isFinite(budgets?.maxConcurrency) ? budgets.maxConcurrency : 1
  if (!(concurrency > 1)) return
  /** @type {ReturnType<typeof analyzeFlow>} */
  let graph
  try {
    const nodes = [...nodeById.values()].map((node, index) => ({
      id: node.id,
      type: node.type,
      index,
      ...(node.config !== undefined ? { config: node.config } : {}),
      ...(node.io !== undefined ? { io: node.io } : {}),
    }))
    const edges = (Array.isArray(rawEdges) ? rawEdges : [])
      .filter(
        (edge) =>
          isPlainObject(edge) &&
          typeof edge.from === 'string' &&
          typeof edge.to === 'string' &&
          edge.from !== edge.to &&
          nodeById.has(edge.from) &&
          nodeById.has(edge.to),
      )
      .map((edge, index) => ({
        from: edge.from,
        to: edge.to,
        ...(edge.back === true ? { back: true, maxTraversals: edge.maxTraversals } : {}),
        index,
      }))
    graph = analyzeFlow({ nodes, edges }, { dagFace: true })
  } catch {
    return
  }
  for (const conflict of findWriteConflicts(graph, { concurrency })) {
    errors.push({
      path: conflict.path,
      message: conflict.message,
      code: conflict.code,
      topCode: ERROR_CODES.E_DSL_INVALID,
      nodeId: conflict.nodeIds[0],
      nodeIds: conflict.nodeIds,
      key: conflict.key,
    })
  }
  // PR-04（D-14，D7）：域内写集两两不相交（全图闭包裁决——域互达 ⇒ 域内任意两节点都可能
  // 在同一轮内并行执行；写集重叠 = 轮内写序不确定 ⇒ 编译期拒绝）。
  if (Array.isArray(graph.cycleRegions) && concurrency > 1) {
    for (const region of graph.cycleRegions) {
      const memberNodes = region.nodes
        .map((id) => graph.nodeById.get(id))
        .filter((node) => node !== undefined)
      for (let left = 0; left < memberNodes.length; left += 1) {
        for (let right = left + 1; right < memberNodes.length; right += 1) {
          const leftSet = nodeWriteSet(memberNodes[left])
          const rightSet = nodeWriteSet(memberNodes[right])
          if (leftSet.length === 0 || rightSet.length === 0) continue
          const rightLookup = new Set(rightSet)
          for (const key of leftSet) {
            if (!rightLookup.has(key)) continue
            errors.push({
              path: `nodes[${memberNodes[left].index ?? memberNodes[left].id}].io.setVariables.${key}`,
              message:
                `cycle 域 ${region.regionId} 内节点 "${memberNodes[left].id}" 与 "${memberNodes[right].id}" 同时写变量 "${key}"` +
                `（并发度 ${concurrency} > 1；域内节点任一轮内可并行——D7 全图闭包口径：域内写集必须两两不相交）`,
              code: 'CONCURRENCY_WRITE_CONFLICT',
              topCode: ERROR_CODES.E_DSL_INVALID,
              nodeId: memberNodes[left].id,
              nodeIds: [memberNodes[left].id, memberNodes[right].id],
              key,
            })
          }
        }
      }
    }
  }
}

/**
 * 图级校验：start 唯一性 / 入口 / 终点 / 环 / 可达性 / join 入度 / 节点数预算。
 * 错误累积（一次列全），不抛异常。
 *
 * @param {Map<string, any>} nodeById
 * @param {any[]} rawEdges
 * @param {Record<string, number>} budgets
 * @param {(path: string, message: string, code?: string, nodeId?: string) => void} push
 * @param {string[]} warnings
 */
/** URE/T-U07a：子计划模板变量根 parent 的占位形状（静态识别用；运行期渲染归 T-U07b）。 */
const PARENT_TEMPLATE_RE = /\{\{\s*parent\.[^{}]*\}\}/

/**
 * URE/T-U07a：递归收集（原始声明里的）节点 io.setVariables 键入跨层变量池（本层 + 嵌套子计划所有层）。
 * 防御性形状检查：非对象/非数组一律跳过（对应违规由子计划形状校验一次列全上报，此处只收集不判错）。
 * @param {unknown} nodes
 * @param {Set<string>} into
 */
function collectSubplanDeclaredVars(nodes, into) {
  if (!Array.isArray(nodes)) return
  for (const node of nodes) {
    if (!isPlainObject(node)) continue
    if (isPlainObject(node.io?.setVariables)) {
      for (const key of Object.keys(/** @type {Record<string, any>} */ (node.io).setVariables)) into.add(key)
    }
    const subplan = isPlainObject(node.config) ? /** @type {Record<string, any>} */ (node.config).subplan : undefined
    if (isPlainObject(subplan)) collectSubplanDeclaredVars(subplan.nodes, into)
  }
}

/**
 * URE/T-U07a：统计原始声明里嵌套子计划的节点总数（每个子计划自身节点 + 更深嵌套递归累计；根节点本身不计）。
 * 深度帽 = SUBPLAN_MAX_STATIC_DEPTH + 1：超上限层不再下钻（深度违规已由 SUBPLAN_DEPTH_EXCEEDED 上报，此处只计数）。
 * @param {unknown} nodes
 * @param {number} [depth]
 * @returns {number}
 */
function countSubplanNodes(nodes, depth = 1) {
  if (!Array.isArray(nodes) || depth > SUBPLAN_MAX_STATIC_DEPTH + 1) return 0
  let total = 0
  for (const node of nodes) {
    if (!isPlainObject(node)) continue
    const subplan = isPlainObject(node.config) ? /** @type {Record<string, any>} */ (node.config).subplan : undefined
    if (!isPlainObject(subplan) || !Array.isArray(subplan.nodes)) continue
    const childNodes = subplan.nodes.filter((n) => isPlainObject(n))
    total += childNodes.length + countSubplanNodes(childNodes, depth + 1)
  }
  return total
}

/** URE/T-U07a：config 深层字符串里的 `{{...}}` 占位 token（原文，含前后空白形态；S-01 泛化为通用收集）。 */
const TEMPLATE_TOKEN_RE = /\{\{[^{}]*\}\}/g

/**
 * URE/T-U07a（S-01 泛化）：节点 config 深层**模板 token 收集器**（单一遍历实现，多消费方共用）。
 * `{{parent.*}}` 根层白名单外收口 与 `{{nodes.<id>.*}}` 祖先层引用判定 都从本收集器取 token——
 * 不另写第二套遍历。下钻时跳过 `config.subplan` 键——子计划内容属子层（depth≥1 允许 {{parent.*}}），
 * 不属本层扫描范围。
 * @param {unknown} config
 * @param {string} nodePath
 * @returns {Array<{ path: string, token: string }>}
 */
function collectTemplateTokens(config, nodePath) {
  /** @type {Array<{ path: string, token: string }>} */
  const tokens = []
  const visit = (value, path) => {
    if (typeof value === 'string') {
      for (const match of value.matchAll(TEMPLATE_TOKEN_RE)) tokens.push({ path, token: match[0] })
      return
    }
    if (Array.isArray(value)) {
      value.forEach((item, i) => visit(item, `${path}[${i}]`))
      return
    }
    if (isPlainObject(value)) {
      for (const [key, child] of Object.entries(value)) {
        if (key === 'subplan') continue
        visit(child, `${path}.${key}`)
      }
    }
  }
  visit(config, `${nodePath}.config`)
  return tokens
}

/**
 * URE/T-U07a：根计划层扫描（仅根层调用；子计划层放行）：`{{parent.<field>}}` 占位 → 违规。
 * @param {unknown} config
 * @param {string} nodePath
 * @returns {Array<{ path: string, message: string }>}
 */
function collectParentTemplateViolations(config, nodePath) {
  return collectTemplateTokens(config, nodePath)
    .filter(({ token }) => PARENT_TEMPLATE_RE.test(token))
    .map(({ path }) => ({
      path,
      message: `根计划节点模板引用 {{parent.<field>}}：无父可取（{{parent.*}} 只在子计划层有效；运行期渲染归 T-U07b）`,
    }))
}

/** URE/T-U07a（S-01）：模板 token 里 `{{nodes.<id>…}}` 的节点 id 提取（`{{ nodes.x.output}}` 前导空白亦接受）。 */
const NODES_TEMPLATE_RE = /\{\{\s*nodes\.([^.\s{}]+)/

/**
 * URE/T-U07a 补丁（S-01）：子层节点 config 模板引用**祖先层**节点 → 违规。id ∈ 本层 → 通过（同名时子层
 * 优先）；id ∉ 本层 且 ∈ 祖先层 → 违规；两处都不是 → 不判（与根层口径一致：根层对模板里未知 nodes.* id
 * 不做编译期解析）。token 收集复用 collectTemplateTokens（同一遍历器，不另写第二套）。
 * @param {unknown} config
 * @param {string} nodePath
 * @param {Set<string>} layerNodeIds 本层节点 id 集合
 * @param {string[]} ancestorNodeIds 祖先层节点 id 并集
 * @returns {Array<{ path: string, message: string }>}
 */
function collectAncestorNodeRefViolations(config, nodePath, layerNodeIds, ancestorNodeIds) {
  /** @type {Array<{ path: string, message: string }>} */
  const violations = []
  for (const { path, token } of collectTemplateTokens(config, nodePath)) {
    const match = NODES_TEMPLATE_RE.exec(token)
    if (match === null) continue
    const id = match[1]
    if (layerNodeIds.has(id)) continue
    if (ancestorNodeIds.includes(id)) {
      violations.push({
        path,
        message: `子层模板引用了祖先层节点 "${id}"（${token}）：子层模板只能引用本层节点，跨层取值请用 {{parent.*}}（T-U07b 子帧只认本层节点）`,
      })
    }
    // 两处都不是 → 不新增校验（与根层口径一致）。
  }
  return violations
}

function validateGraphChecks(nodeById, rawEdges, budgets, push, warnings, nestedSubplanNodeCount = 0) {
  /** @type {Array<{ id: string, index: number, type: string }>} */
  const nodes = [...nodeById.values()].map((node, index) => ({ id: node.id, index, type: node.type }))
  /** @type {Array<{ from: string, to: string }>} */
  const edges = []
  const seen = new Set()
  rawEdges.forEach((edge) => {
    if (!isPlainObject(edge) || typeof edge.from !== 'string' || typeof edge.to !== 'string') return
    if (!nodeById.has(edge.from) || !nodeById.has(edge.to) || edge.from === edge.to) return
    const key = `${edge.from}->${edge.to}`
    if (seen.has(key)) return
    seen.add(key)
    edges.push({ from: edge.from, to: edge.to, ...(edge.back === true ? { back: true } : {}) })
  })

  /** @type {Map<string, number>} */
  const inDegree = new Map(nodes.map((node) => [node.id, 0]))
  /** @type {Map<string, string[]>} */
  const outAdj = new Map(nodes.map((node) => [node.id, []]))
  for (const edge of edges) {
    inDegree.set(edge.to, (inDegree.get(edge.to) ?? 0) + 1)
    outAdj.get(edge.from)?.push(edge.to)
  }

  const startNodes = nodes.filter((node) => node.type === 'start')
  if (startNodes.length !== 1) {
    push('nodes', `必须恰好有 1 个 start 节点（实际 ${startNodes.length} 个）`, ERROR_CODES.E_FLOW_START_COUNT)
  }
  for (const node of nodes) {
    if (node.type !== 'start' && (inDegree.get(node.id) ?? 0) === 0) {
      push(
        `nodes[${node.index}].id`,
        `非 start 节点 "${node.id}" 没有入边（无入口，不可达语义）`,
        ERROR_CODES.E_FLOW_ENTRY,
        node.id,
      )
    }
    if (node.type === 'join' && (inDegree.get(node.id) ?? 0) < 2) {
      push(
        `nodes[${node.index}]`,
        `join 节点 "${node.id}" 需要至少 2 条入边（当前 ${inDegree.get(node.id) ?? 0} 条）`,
        ERROR_CODES.E_FLOW_JOIN_INPUTS,
        node.id,
      )
    }
  }
  if (nodes.filter((node) => node.type === 'end').length === 0) {
    push('nodes', '流程必须至少包含 1 个 end 节点', ERROR_CODES.E_FLOW_NO_END)
  }
  // URE/T-U07a（HB-7 根总量）：dag 面 maxNodes 按「根计划节点 + 全部嵌套子计划节点」总量计（U-R04a/UB-8）；
  // nested=0 时（flow 面或无子计划）消息逐字不变——M1 既有行为零变化。
  if (nodes.length + nestedSubplanNodeCount > budgets.maxNodes) {
    push(
      'nodes',
      nestedSubplanNodeCount > 0
        ? `节点总数 ${nodes.length + nestedSubplanNodeCount}（根 ${nodes.length} + 嵌套子计划 ${nestedSubplanNodeCount}）超过预算 maxNodes=${budgets.maxNodes}（HB-7 按根 run 总量计）`
        : `节点数 ${nodes.length} 超过预算 maxNodes=${budgets.maxNodes}`,
      ERROR_CODES.E_FLOW_BUDGET_NODES,
    )
  }

  // 环检测（Kahn）
  // PR-04（D-14）：回边不参与骨架环检测（其闭合的环由 classifyCycles 归域；骨架仍须无环）。
  /** @type {Map<string, number>} */
  const skeletonDegree = new Map(nodes.map((node) => [node.id, 0]))
  const skeletonOutAdj = new Map(nodes.map((node) => [node.id, []]))
  for (const edge of edges) {
    if (edge.back === true) continue
    skeletonDegree.set(edge.to, (skeletonDegree.get(edge.to) ?? 0) + 1)
    skeletonOutAdj.get(edge.from)?.push(edge.to)
  }
  const degree = skeletonDegree
  /** @type {string[]} */
  const queue = nodes.filter((node) => (degree.get(node.id) ?? 0) === 0).map((node) => node.id)
  /** @type {Set<string>} */
  const ordered = new Set()
  while (queue.length > 0) {
    const current = queue.shift()
    ordered.add(current)
    for (const next of skeletonOutAdj.get(current) ?? []) {
      const nextDegree = (degree.get(next) ?? 1) - 1
      degree.set(next, nextDegree)
      if (nextDegree === 0) queue.push(next)
    }
  }
  const cycleNodes = nodes.filter((node) => !ordered.has(node.id)).map((node) => node.id)
  if (cycleNodes.length > 0) {
    push(
      'edges',
      `流程存在环路（参与节点：${cycleNodes.join(', ')}）`,
      ERROR_CODES.E_FLOW_CYCLE,
    )
    warnings.push(`环路节点：${cycleNodes.join(' -> ')}`)
  }

  // 可达性（正向 BFS；仅当 start 唯一）
  if (startNodes.length === 1) {
    const reachable = new Set([startNodes[0].id])
    const bfs = [startNodes[0].id]
    while (bfs.length > 0) {
      const current = bfs.shift()
      for (const next of outAdj.get(current) ?? []) {
        if (!reachable.has(next)) {
          reachable.add(next)
          bfs.push(next)
        }
      }
    }
    for (const node of nodes) {
      if (!reachable.has(node.id)) {
        push(
          `nodes[${node.index}].id`,
          `节点 "${node.id}" 从 start 不可达`,
          ERROR_CODES.E_FLOW_UNREACHABLE,
          node.id,
        )
      }
    }
  }
}

/**
 * 静态校验单个表达式（引用语法 + 节点 id 存在性）。
 * @param {unknown} expr
 * @param {string} path
 * @param {Map<string, any>} nodeById
 * @param {Array<{ path: string, message: string, code: string, nodeId?: string }>} errors
 * @param {string} [nodeId]
 */
function validateExprStatic(expr, path, nodeById, errors, nodeId) {
  let refs
  try {
    refs = collectRefs(expr)
  } catch (err) {
    errors.push({ path, message: `表达式结构非法：${/** @type {Error} */ (err).message}`, code: ERROR_CODES.E_FLOW_CONFIG, ...(nodeId ? { nodeId } : {}) })
    return
  }
  for (const ref of refs) {
    try {
      const parsed = parseRef(ref)
      if (parsed.kind === 'node' && !nodeById.has(parsed.nodeId)) {
        errors.push({
          path,
          message: `引用指向不存在的节点 "${parsed.nodeId}"：${ref}`,
          code: ERROR_CODES.E_FLOW_REF_UNKNOWN,
          ...(nodeId ? { nodeId } : {}),
        })
      }
    } catch (err) {
      const flowErr = /** @type {import('./errors.js').FlowError} */ (err)
      errors.push({ path, message: flowErr.message, code: flowErr.code ?? ERROR_CODES.E_FLOW_CONFIG, ...(nodeId ? { nodeId } : {}) })
    }
  }
  checkExprShape(expr, path, errors, nodeId)
}

/** 算子名闭集（与 expr.js OP_SPEC 同源；刻意独立列出，让装载期就能拦住拼写错误）。 */
const OP_NAMES = new Set([
  'eq', 'ne', 'gt', 'gte', 'lt', 'lte', 'and', 'or', 'not', 'in', 'contains', 'len', 'concat',
  'upper', 'lower', 'trim', 'split', 'join', 'sum', 'arr', 'obj', 'coalesce', 'default',
  'exists', 'if', 'number', 'string', 'boolean', 'json', 'literal', 'ref',
])

/**
 * 表达式形态静态检查。
 * @param {unknown} expr
 * @param {string} path
 * @param {Array<{ path: string, message: string, code: string, nodeId?: string }>} errors
 * @param {string} [nodeId]
 */
function checkExprShape(expr, path, errors, nodeId) {
  if (typeof expr === 'string' || typeof expr === 'number' || typeof expr === 'boolean' || expr === null) return
  if (Array.isArray(expr)) {
    expr.forEach((item, index) => checkExprShape(item, `${path}[${index}]`, errors, nodeId))
    return
  }
  if (!isPlainObject(expr)) return
  const keys = Object.keys(/** @type {Record<string, unknown>} */ (expr))
  if (keys.length !== 1) {
    errors.push({
      path,
      message: `表达式对象必须恰好一个算子键（实际：${keys.join(', ') || '空'}）`,
      code: ERROR_CODES.E_EXPR_INVALID,
      ...(nodeId ? { nodeId } : {}),
    })
    return
  }
  const key = keys[0]
  if (!OP_NAMES.has(key)) {
    errors.push({ path, message: `未知算子 "${key}"`, code: ERROR_CODES.E_EXPR_UNKNOWN_OP, ...(nodeId ? { nodeId } : {}) })
    return
  }
  const value = /** @type {Record<string, unknown>} */ (expr)[key]
  if (key === 'obj') {
    if (!isPlainObject(value)) {
      errors.push({ path: `${path}.obj`, message: 'obj 算子参数必须是对象', code: ERROR_CODES.E_EXPR_INVALID, ...(nodeId ? { nodeId } : {}) })
      return
    }
    for (const [subKey, subExpr] of Object.entries(value)) checkExprShape(subExpr, `${path}.obj.${subKey}`, errors, nodeId)
    return
  }
  if (key === 'literal') return
  if (key === 'ref') {
    if (typeof value !== 'string' || !value.startsWith('@')) {
      errors.push({ path: `${path}.ref`, message: 'ref 算子参数必须是 @ 引用字符串', code: ERROR_CODES.E_EXPR_INVALID, ...(nodeId ? { nodeId } : {}) })
    }
    return
  }
  if (Array.isArray(value)) {
    value.forEach((item, index) => checkExprShape(item, `${path}.${key}[${index}]`, errors, nodeId))
    return
  }
  checkExprShape(value, `${path}.${key}`, errors, nodeId)
}
