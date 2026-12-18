/**
 * 结构化错误：所有失败路径都必须给出 `E_XXX` 错误码，禁止"静默继续"。
 * 错误对象可直接 JSON.stringify（日志 / journal / CLI 输出统一形状）：
 *   { code: 'E_XXX', message: '...', details: { ... } }
 */

/** 错误码闭集（新增码必须先在这里登记）。 */
export const ERROR_CODES = Object.freeze({
  // —— 用法 / 装载 ——
  E_USAGE: 'E_USAGE',
  E_FLOW_JSON_PARSE: 'E_FLOW_JSON_PARSE',
  E_FLOW_NOT_OBJECT: 'E_FLOW_NOT_OBJECT',
  E_FLOW_SCHEMA: 'E_FLOW_SCHEMA',
  E_FLOW_DUP_NODE_ID: 'E_FLOW_DUP_NODE_ID',
  E_FLOW_DUP_EDGE: 'E_FLOW_DUP_EDGE',
  E_FLOW_EDGE_REF: 'E_FLOW_EDGE_REF',
  E_FLOW_EDGE_SELF: 'E_FLOW_EDGE_SELF',
  E_FLOW_NODE_TYPE: 'E_FLOW_NODE_TYPE',
  E_FLOW_START_COUNT: 'E_FLOW_START_COUNT',
  E_FLOW_ENTRY: 'E_FLOW_ENTRY',
  E_FLOW_CYCLE: 'E_FLOW_CYCLE',
  /**
   * PR-04（D-14 有环 DAG 回边 + 条件门限）：回边/环配置违规（fail-closed）。
   * `details.kind` 闭集（journal events/design 草案 §2.2）：
   * - `face`：`flow` 面流程声明了 `back:true` 回边（D1：仅 `dag` 面生效）；
   * - `traversals`：回边 `maxTraversals` 缺失 / 非整数 / 超出 1..64（D4/D10）或非回边携带该字段；
   * - `not-in-cycle`：标记为回边的边去掉后图仍成环（未闭合该环）；
   * - `multi-backedge`：同一简化环存在多条回边（设计闭集：单回边/环）。
   */
  E_CYCLE_CONFIG: 'E_CYCLE_CONFIG',
  E_FLOW_UNREACHABLE: 'E_FLOW_UNREACHABLE',
  E_FLOW_NO_END: 'E_FLOW_NO_END',
  E_FLOW_JOIN_MODE: 'E_FLOW_JOIN_MODE',
  E_FLOW_JOIN_INPUTS: 'E_FLOW_JOIN_INPUTS',
  E_FLOW_REF_UNKNOWN: 'E_FLOW_REF_UNKNOWN',
  E_FLOW_VAR_UNKNOWN: 'E_FLOW_VAR_UNKNOWN',
  E_FLOW_BUDGET_INVALID: 'E_FLOW_BUDGET_INVALID',
  E_FLOW_BUDGET_NODES: 'E_FLOW_BUDGET_NODES',
  E_FLOW_CONFIG: 'E_FLOW_CONFIG',
  E_DSL_VERSION_UNKNOWN: 'E_DSL_VERSION_UNKNOWN',
  /**
   * M1/T6：编译期 DSL/schema 子集违规（docs/04 §6.3/§18-D2 等文档既有错误码，本任务补齐登记；
   * 无行为变更——judge 编译期 violations 与 graph-patch/native-schema 的 assert 路径统一用该码）。
   */
  E_DSL_INVALID: 'E_DSL_INVALID',

  // —— 调度 ——
  E_SCHEDULER_STALL: 'E_SCHEDULER_STALL',

  // —— 硬门禁 ——
  E_GATE_OUTPUT_SCHEMA: 'E_GATE_OUTPUT_SCHEMA',
  E_GATE_REQUIRED_VAR: 'E_GATE_REQUIRED_VAR',
  E_GATE_BUDGET_NODES: 'E_GATE_BUDGET_NODES',
  E_GATE_BUDGET_RETRIES: 'E_GATE_BUDGET_RETRIES',
  E_GATE_BUDGET_DURATION: 'E_GATE_BUDGET_DURATION',

  // —— 节点执行 ——
  E_NODE_FAILED: 'E_NODE_FAILED',
  E_NODE_TIMEOUT: 'E_NODE_TIMEOUT',
  E_NODE_CANCELLED: 'E_NODE_CANCELLED',
  E_NODE_UNSUPPORTED: 'E_NODE_UNSUPPORTED',
  /** L2 运行时扩图在执行期的入口（M1 不实现，D13；A66 负向用例）。 */
  E_L2_NOT_IMPLEMENTED: 'E_L2_NOT_IMPLEMENTED',
  E_NODE_EXECUTOR_MISSING: 'E_NODE_EXECUTOR_MISSING',
  E_NODE_EXECUTOR_INVALID: 'E_NODE_EXECUTOR_INVALID',
  E_NODE_OUTPUT_MISSING: 'E_NODE_OUTPUT_MISSING',
  E_NODE_OUTPUT_NOT_SERIALIZABLE: 'E_NODE_OUTPUT_NOT_SERIALIZABLE',
  /**
   * M1/T3（docs/04 §18-D3）：输出抽取阶梯失败——不猜、不静默降级；details 带 {stage, reason}。
   * A1 线 F-7（2026-12-03，台账 §8.22）：另可带 {preview?（原文末尾 ≤200 字符）, outputChars?, outputBytes?, hint?（纠正提示）}。
   */
  E_OUTPUT_INVALID: 'E_OUTPUT_INVALID',
  /** 抽取结果序列化超 maxBytes（**不静默截断**；截断只在工具返回渲染层）。 */
  E_OUTPUT_TOO_LARGE: 'E_OUTPUT_TOO_LARGE',
  /** M1.2/T-2：子会话深度超限（宿主 resolveChildDepth 比较；插件执行器把 SubagentDepthError 映射为具名码，不包 E_INTERNAL）。 */
  E_SESSION_DEPTH_EXCEEDED: 'E_SESSION_DEPTH_EXCEEDED',

  // —— 运行 ——
  E_RUN_CANCELLED: 'E_RUN_CANCELLED',
  E_RUN_INVALID_STATE: 'E_RUN_INVALID_STATE',
  E_RUN_LOCKED: 'E_RUN_LOCKED',
  E_EDGE_NO_MATCH: 'E_EDGE_NO_MATCH',

  // —— human_gate / approval 通道（M1/T7；docs/04 ADR-014 §错误码 / §18-D5；全部 fail-closed）——
  /** gate 未裁决时以"无 gate 参数"resume（挂起下崩溃续跑）→ 不推进 */
  E_GATE_PENDING: 'E_GATE_PENDING',
  /** 当前没有待决 gate（已 decided/cancelled）却收到 gate 决策 */
  E_GATE_NOT_PENDING: 'E_GATE_NOT_PENDING',
  /** gateId 与当前 open gate 不匹配 */
  E_GATE_MISMATCH: 'E_GATE_MISMATCH',
  /** 带 gate 的 resume 但 run 不是 SUSPENDED */
  E_RUN_NOT_SUSPENDED: 'E_RUN_NOT_SUSPENDED',
  /** approve/amend/reject 缺少或伪造 approvalRef（HB-5：模型不能自批 gate） */
  E_GATE_APPROVAL_REQUIRED: 'E_GATE_APPROVAL_REQUIRED',
  /** amendVars 键不在 amendVarWhitelist 内 */
  E_GATE_AMEND_DENIED: 'E_GATE_AMEND_DENIED',
  /** reject 且未声明 onReject → run FAILED（下游 SKIPPED） */
  E_GATE_REJECTED: 'E_GATE_REJECTED',
  /** gate 超时（safe 档 onTimeout=fail / 过期后提交决策被拒） */
  E_GATE_TIMEOUT: 'E_GATE_TIMEOUT',
  /** approval 服务不可用 / outcome 形状不可识别（UNVERIFIED-11）：human_gate fail-closed，不降级自批 */
  E_APPROVAL_UNAVAILABLE: 'E_APPROVAL_UNAVAILABLE',

  // —— permTier / HB-1..7（M1/T8；docs/04 ADR-012 规则 5）——
  /** HB-1..7 违规（含自我提权链/运行期改 tier/受限动作越界）；details 带 hb 标识与留痕 */
  E_PERM_DENIED: 'E_PERM_DENIED',

  // —— journal / resume ——
  E_JOURNAL_MISSING: 'E_JOURNAL_MISSING',
  E_JOURNAL_PARSE: 'E_JOURNAL_PARSE',
  E_JOURNAL_CORRUPT: 'E_JOURNAL_CORRUPT',
  E_JOURNAL_HASH_MISMATCH: 'E_JOURNAL_HASH_MISMATCH',
  E_JOURNAL_FLOW_MISMATCH: 'E_JOURNAL_FLOW_MISMATCH',
  E_JOURNAL_INCOMPLETE: 'E_JOURNAL_INCOMPLETE',
  E_JOURNAL_WRITE_FAILED: 'E_JOURNAL_WRITE_FAILED',
  // M1/T4（ADR-011 B1 加固重建）：runId 唯一性 / 路径围栏 / 跨 storage 根 resume
  E_RUN_EXISTS: 'E_RUN_EXISTS',
  E_PATH_ESCAPE: 'E_PATH_ESCAPE',
  E_STORAGE_ROOT_MISMATCH: 'E_STORAGE_ROOT_MISMATCH',

  // —— 表达式 ——
  E_EXPR_INVALID: 'E_EXPR_INVALID',
  E_EXPR_UNKNOWN_OP: 'E_EXPR_UNKNOWN_OP',
  E_EXPR_ARITY: 'E_EXPR_ARITY',
  E_EXPR_REF_INVALID: 'E_EXPR_REF_INVALID',
  E_EXPR_UNKNOWN_FN: 'E_EXPR_UNKNOWN_FN',

  // —— URE P0（T-U02 新错误码登记表；docs/19 §4.1 T-U02 / docs/16 UB-8..14 / docs/20）——
  // 登记只保证「码存在、可被工具面原样透出」（fail-closed）；每个码的**负例**由首次使用它的任务交付
  // （见各码注释里的交付任务）。E_PATH_ESCAPE 已存在（M1/T4 路径围栏），URE 复用、不重复登记。
  /** 递归深度超限（会话深度 = 父 + 1 > 5，或 `requiredSessionDepth` 预算超剩余深度；UB-8 / `18` §3 深度预算表）。交付：T-U16（编译期负例）/ T-U09（运行期）。 */
  E_SCOPE_DEPTH: 'E_SCOPE_DEPTH',
  /** 作用域预算耗尽：兄弟划拨之和 > `available − reserve_floor`，或子计划 limits 申请超过可划拨额（UB-8 算术；`available ≤ 0` 同码）。交付：T-U16。 */
  E_SCOPE_EXHAUSTED: 'E_SCOPE_EXHAUSTED',
  /** 无进展检测：同一 path 连续 N（缺省 3）次重试/回炉无状态推进（U-R04b / AI-6b）。交付：T-U16。 */
  E_SCOPE_NO_PROGRESS: 'E_SCOPE_NO_PROGRESS',
  /** path 越界写：声明的 path 不是引擎派生 path 的自身或后代（UB-14 / AI-4「越界写 → 不得产生条目」；越界读沿用 E_PATH_ESCAPE）。交付：T-U30（path 级取消）/ T-U05（injectInterrupt）。 */
  E_PATH_OUT_OF_SCOPE: 'E_PATH_OUT_OF_SCOPE',
  /** 单编排根：活跃 `dag_*` run 的节点会话子树内再起编排根（`dag_run`/`flow_run`/`tree_plan`）被拒（UB-12 / AI-16；`dag_run/rejected{reason:"nested-root"}`）。交付：T-U20。 */
  E_DAG_NESTED_ROOT: 'E_DAG_NESTED_ROOT',
  /** 审计独立性：被审 run（其子树）自派或越权登记审计会话（AI-15）。交付：T-U21a。 */
  E_AUDIT_SELF_ASSIGN: 'E_AUDIT_SELF_ASSIGN',
  /** 审计独立性：审计会话与被审 run 同模型族（`modelFamily` 相同）→ 拒绝登记（AI-15 ⑥ 异族）。交付：T-U21a。 */
  E_AUDIT_NOT_HETEROGENEOUS: 'E_AUDIT_NOT_HETEROGENEOUS',
  /** 审计导出越权：非审计角色 / 未过人门申请 `redact:false` / 目标 run 不在读授权内（U-R17a）。交付：T-U29。 */
  E_AUDIT_EXPORT_DENIED: 'E_AUDIT_EXPORT_DENIED',
  /** 挂起态门禁恢复凭据不可用：CR-2026-12-03-01 的 `applySettlement` 恢复通道实现前（或 capability/回执缺失）→ fail-closed，门禁保持 waiting、run 不被误续跑（`16` U-R13b / `21` §5）。交付：T-U19（CR 前负例）。 */
  E_GATE_RESUME_UNSUPPORTED: 'E_GATE_RESUME_UNSUPPORTED',
  /** 结算信封未命中等待中的门禁（gateId/attempt/requestDigest 不匹配、二次结算、取消后迟到）→ 记 stray、零状态变更（`18` §6 / `21` §2.4）。交付：T-U19。 */
  E_GATE_STRAY: 'E_GATE_STRAY',
  /** 能力令牌校验失败：writer/publish/settle capability 缺失、不属于本 run、或被吊销（U-R11a / U-ADR-014）。交付：T-U19。 */
  E_CAPABILITY_DENIED: 'E_CAPABILITY_DENIED',
  /** vendored/内置 flow-core 指纹与登记值不一致（ADR-017；`run/created.payload.coreSha256` 对账）。交付：T-U12a（插件侧）。 */
  E_CORE_HASH_MISMATCH: 'E_CORE_HASH_MISMATCH',
  /** artifact 存储不可用：`dag` 面节点输出超过落盘阈值但没有可用的 `artifactStore`，或存储读写失败（U-R07 / U-R07a；fail-closed，不静默回退为内联）。交付：T-U04。 */
  E_ARTIFACT_STORE_UNAVAILABLE: 'E_ARTIFACT_STORE_UNAVAILABLE',
  /** artifact 不存在：引用的 `artifactId` 不在本 run 的 `artifact/written` 账本里，或存储中找不到对应内容（U-R07a 归属校验——其它 run 的 artifactId 在本 run 即此码）。交付：T-U04。 */
  E_ARTIFACT_NOT_FOUND: 'E_ARTIFACT_NOT_FOUND',
  /** artifact 内容完整性失败：读回内容的 sha256 与账本 `artifact/written.sha256` 不一致，或内容不可解析（AC-FR-U05-1；fail-closed）。交付：T-U04。 */
  E_ARTIFACT_CORRUPT: 'E_ARTIFACT_CORRUPT',
  /** verify 策略被弱化：节点生效策略低于计划缺省（主序偏序）、关闭了计划层开启的 adversarial、或关键节点（`critical:true`）使用 `none`/`self-report`（AC-FR-U07-2 / U-43；不重试）。交付：T-U18。 */
  E_VERIFY_WEAKENED: 'E_VERIFY_WEAKENED',
  /** verify 结论为不通过：独立验证器（或 adversarial 叠加）判定 fail，节点输出不被采信（U-R10；按节点 retry 配置可重跑）。交付：T-U18。 */
  E_VERIFY_FAILED: 'E_VERIFY_FAILED',
  /** verify 执行器不可用：策略需要 `verifyPort`（command / llm-judge / composite / human / adversarial，或非 artifact 引用输出上的 artifact 策略）但未注入，或端口返回非法结论 / 抛错（fail-closed，不回退为采信）。交付：T-U18。 */
  E_VERIFY_EXECUTOR_UNAVAILABLE: 'E_VERIFY_EXECUTOR_UNAVAILABLE',
  /** 子计划（config.subplan）声明不合法：仅 `dag` 面 `session` 节点可挂；P1 只交付 `mode:"declared"`（adaptive/mixed 拒）；形状/键闭集、share 值域、outputPolicy/onChildFailed 闭集、子层 HOST_APPROVAL、静态嵌套深度、递归校验违规——均一次列全、fail-closed 不静默降级（`18` §9 / `17` FR-U01；URE P1 错误码，不入 URE_P0_ERROR_CODES）。交付：T-U07a（负例）。 */
  E_SUBPLAN_INVALID: 'E_SUBPLAN_INVALID',
  /** 节点技能模板目录未注入：流程声明了静态 `config.skills`（或运行期组装需要目录）但引擎未配置技能目录（插件 skills/CATALOG.json 缺失/装载失败 → 不挂目录）。交付：T-U15a（PR-03a，负例）。 */
  E_SKILL_CATALOG_MISSING: 'E_SKILL_CATALOG_MISSING',
  /** 技能目录（CATALOG）形状不合法：顶层/模板键闭集、id/version/promptTemplate 形状、重复 id——normalizeSkillCatalog 一次列全。交付：T-U15a（PR-03a，负例）。 */
  E_SKILL_CATALOG_INVALID: 'E_SKILL_CATALOG_INVALID',
  /** 技能 id 在目录中不存在：编译期静态 id / 运行期动态 id（`{{…}}` 渲染）解析后未命中模板。交付：T-U15a（PR-03a，负例）。 */
  E_SKILL_UNKNOWN: 'E_SKILL_UNKNOWN',
  /** 技能版本不符：条目声明 version 与目录模板当前 version 不一致（编译期与运行期同源校验）。交付：T-U15a（PR-03a，负例）。 */
  E_SKILL_VERSION_MISMATCH: 'E_SKILL_VERSION_MISMATCH',
  /** 技能正文占位符无法解析：模板 `<<NAME>>` 未在条目 params 声明（编译期静态判定 / 运行期组装同码；内建 `<<NODE_ID>>` 豁免）。交付：T-U15a（PR-03a，负例）。 */
  E_SKILL_PARAM_MISSING: 'E_SKILL_PARAM_MISSING',
  /** config.skills 挂在非 session 节点：技能模板只组装会话提示词（两面同源，编译期显式拒绝不静默丢弃）。交付：T-U15a（PR-03a，负例）。 */
  E_SKILL_NOT_ALLOWED: 'E_SKILL_NOT_ALLOWED',
  /** 同一节点 config.skills 混用 append/replace 生效模式：组装语义二义（运行期只按首条 mode 决定基座处理，混用即静默忽略其余条目的 mode），编译期 fail-closed 拒绝（Lead 裁定；面板侧同批统一化单节点模式）。交付：T-U15a（PR-03a，复核修复负例）。 */
  E_SKILL_MODE_MIXED: 'E_SKILL_MODE_MIXED',
})

/** URE P0 新登记错误码（T-U02；与上方登记同源——测试/审计枚举用，禁止手抄第二份）。 */
export const URE_P0_ERROR_CODES = Object.freeze([
  ERROR_CODES.E_SCOPE_DEPTH,
  ERROR_CODES.E_SCOPE_EXHAUSTED,
  ERROR_CODES.E_SCOPE_NO_PROGRESS,
  ERROR_CODES.E_PATH_OUT_OF_SCOPE,
  ERROR_CODES.E_DAG_NESTED_ROOT,
  ERROR_CODES.E_AUDIT_SELF_ASSIGN,
  ERROR_CODES.E_AUDIT_NOT_HETEROGENEOUS,
  ERROR_CODES.E_AUDIT_EXPORT_DENIED,
  ERROR_CODES.E_GATE_RESUME_UNSUPPORTED,
  ERROR_CODES.E_GATE_STRAY,
  ERROR_CODES.E_CAPABILITY_DENIED,
  ERROR_CODES.E_CORE_HASH_MISMATCH,
  ERROR_CODES.E_ARTIFACT_STORE_UNAVAILABLE,
  ERROR_CODES.E_ARTIFACT_NOT_FOUND,
  ERROR_CODES.E_ARTIFACT_CORRUPT,
  ERROR_CODES.E_VERIFY_WEAKENED,
  ERROR_CODES.E_VERIFY_FAILED,
  ERROR_CODES.E_VERIFY_EXECUTOR_UNAVAILABLE,
])

/**
 * 结构化流程错误。
 */
export class FlowError extends Error {
  /**
   * @param {string} code E_XXX 错误码
   * @param {string} message 人类可读信息
   * @param {Record<string, unknown>} [details] 结构化细节（错误列表 / 节点 id / 期望值等）
   */
  constructor(code, message, details = {}) {
    super(message)
    this.name = 'FlowError'
    this.code = code
    this.details = details
  }

  /** @returns {{ code: string, message: string, details: Record<string, unknown> }} */
  toJSON() {
    return { code: this.code, message: this.message, details: this.details }
  }
}

/**
 * 抛出结构化错误（`never` 返回，便于在表达式/校验器中使用）。
 * @param {string} code
 * @param {string} message
 * @param {Record<string, unknown>} [details]
 * @returns {never}
 */
export function flowError(code, message, details = {}) {
  throw new FlowError(code, message, details)
}

/**
 * 是否 FlowError。
 * @param {unknown} err
 * @returns {err is FlowError}
 */
export function isFlowError(err) {
  return err instanceof FlowError
}

/**
 * 任意异常 → 统一错误形状。保留上游的 `code`（宿主/执行器可能自带 code）作为 causeCode。
 * @param {unknown} err
 * @param {{ fallbackCode?: string, fallbackMessage?: string }} [options]
 * @returns {{ code: string, message: string, details: Record<string, unknown> }}
 */
export function normalizeError(err, options = {}) {
  if (err instanceof FlowError) return { code: err.code, message: err.message, details: err.details }
  const source = /** @type {any} */ (err)
  const rawMessage =
    source && typeof source.message === 'string' && source.message.length > 0
      ? source.message
      : options.fallbackMessage ?? String(err)
  const code = typeof source?.code === 'string' && /^E_[A-Z0-9_]+$/.test(source.code)
    ? source.code
    : options.fallbackCode ?? ERROR_CODES.E_NODE_FAILED
  /** @type {Record<string, unknown>} */
  const details = {}
  if (source?.code !== undefined && source.code !== code) details.causeCode = source.code
  if (source?.name) details.causeName = source.name
  if (source?.stack) details.stack = String(source.stack).split('\n').slice(0, 4).join('\n')
  return { code, message: rawMessage, details }
}
