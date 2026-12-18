/**
 * URE P0 · K-15 · T-U28 节点工具白名单（内核侧；纯函数）。
 *
 * 依据：U-ADR-015（`docs/18` §10）与 `docs/18` §6「节点工具白名单」——
 *   - **计算点** = 根 run `run/created` 时由根 `grants` 派生 `toolsAllowed[]`（闭集、无通配）；
 *   - **强制点** = ① 子会话启动前由桥按 `toolsAllowed` 裁剪 preset（插件侧 T-U28-P）；② 引擎侧对工具调用做拦截
 *     （`engine.authorizeToolCall`：不在白名单 → 拒绝并落 `tool/rejected`）；
 *   - 默认白名单**排除**：`dag_*` / `flow_*` / `tree_*`（单编排根）、`ask_user_question`、`feishu_send`、`send_message`、
 *     `tree_send`、`session_handoff`、`schedule_create`；另按 `docs/20` AI-12，节点会话工具面不得出现控制面类工具
 *     （decide / answer / publish / applySettlement / dag_resume / audit_register）。
 *
 * 口径：
 *   - `grants` = 根会话的授权闭包（调用方声明的**扁平**字符串数组；`docs/18` §4「闭集子集，无通配」/ `docs/20` §5 账本级字段）；
 *     根会话自己可以持有被拒工具（它本来就是编排的发起方），节点会话只拿到派生子集；
 *   - **拒绝表恒优先**：任何 grant 都换不来被拒工具（显式列出 `dag_run` 也只会被剥离，不会进白名单）；
 *   - 派生结果 = 规范闭包（去重、字典序）− 拒绝表——审计读侧可由 `run/created.payload.grants` 离线重算；
 *   - 工具名字符集 `[A-Za-z0-9_.:-]+`（覆盖宿主工具名与 MCP 工具名 `mcp__<server>__<tool>`）；`*` / `?` 一律拒（闭集、无通配）；
 *   - 本文件不引用 `JOURNAL_EVENT`（HB-1 结构断言），落账由 `engine.js` 承担；新语义仅 `dag` 面，`flow` 面不裁剪。
 */

import { ERROR_CODES, FlowError } from './errors.js'
import { canonicalJson, sha256Hex } from './util.js'

/** 单编排根（UB-12）：编排/树类工具前缀——节点会话不得另起编排根。 */
export const DENIED_TOOL_PREFIXES = Object.freeze(['dag_', 'flow_', 'tree_'])

/** `docs/18` §6「默认白名单排除」的具名工具（旁路工具：问人 / 外部发送 / 跨树消息 / 自交接 / 定时任务）。 */
export const DENIED_TOOL_NAMES = Object.freeze([
  'ask_user_question',
  'feishu_send',
  'send_message',
  'tree_send',
  'session_handoff',
  'schedule_create',
])

/** `docs/20` AI-12：控制面类工具——只挂在根会话且需能力令牌，节点会话工具面不得出现。 */
export const CONTROL_PLANE_TOOL_NAMES = Object.freeze(['decide', 'answer', 'publish', 'applySettlement', 'dag_resume', 'audit_register'])

/** 拒绝规则闭集（审计违例的 `rule` 标签）。 */
export const DENIAL_RULES = Object.freeze(['prefix', 'denied-name', 'control-plane'])

/** 引擎拦截的拒绝原因闭集（`tool/rejected.reason` 与授权回执 `reason` 同源）。 */
export const TOOL_CALL_REJECTION_REASONS = Object.freeze(['not-in-allowlist', 'caller-not-in-run', 'run-not-active'])

/** 工具名形态（非空、无空白、无通配）。 */
export const TOOL_NAME_PATTERN = /^[A-Za-z0-9_.:-]+$/

const WILDCARD_PATTERN = /[*?]/

const isToolName = (/** @type {unknown} */ name) => typeof name === 'string' && TOOL_NAME_PATTERN.test(name)

/**
 * 某工具名命中的拒绝规则；不在拒绝表 → null。
 * @param {unknown} tool
 * @returns {null | { rule: 'prefix' | 'denied-name' | 'control-plane', matched: string }}
 */
export function denialRuleOf(tool) {
  if (typeof tool !== 'string' || tool === '') return null
  for (const prefix of DENIED_TOOL_PREFIXES) {
    if (tool.startsWith(prefix)) return { rule: 'prefix', matched: prefix }
  }
  if (DENIED_TOOL_NAMES.includes(tool)) return { rule: 'denied-name', matched: tool }
  if (CONTROL_PLANE_TOOL_NAMES.includes(tool)) return { rule: 'control-plane', matched: tool }
  return null
}

/** 工具名是否在拒绝表内（任一规则命中）。 */
export function isDeniedTool(tool) {
  return denialRuleOf(tool) !== null
}

/** 工具名非法的统一报错（`E_USAGE`，fail-closed）。 */
function invalidToolName(/** @type {unknown} */ item, /** @type {number} */ index, /** @type {string} */ label) {
  const wildcard = typeof item === 'string' && WILDCARD_PATTERN.test(item)
  return new FlowError(
    ERROR_CODES.E_USAGE,
    `${label}[${index}] 非法：${JSON.stringify(item)}（${wildcard ? '闭集、无通配——U-ADR-015' : `须为匹配 ${TOOL_NAME_PATTERN.source} 的工具名`}）`,
    { field: label, index, item: typeof item === 'string' ? item : typeof item },
  )
}

/**
 * 授权闭包的**严格**归一（新 run 选项 `grants`）：必须是数组，每项为合法工具名；去重 + 字典序。
 * 非法 → `E_USAGE`（run 入口、零副作用——不静默丢弃：授权闭包里的脏项是配置错误，必须可见）。
 * @param {unknown} raw
 * @param {string} [label]
 * @returns {string[]}
 */
export function normalizeGrantClosure(raw, label = 'grants') {
  if (!Array.isArray(raw)) {
    throw new FlowError(ERROR_CODES.E_USAGE, `${label} 必须是字符串数组（闭集、无通配）`, { [label]: typeof raw })
  }
  /** @type {string[]} */
  const out = []
  raw.forEach((/** @type {unknown} */ item, /** @type {number} */ index) => {
    if (!isToolName(item)) throw invalidToolName(item, index, label)
    if (!out.includes(/** @type {string} */ (item))) out.push(/** @type {string} */ (item))
  })
  return out.sort()
}

/**
 * 兼容 T-U02 透传口径的**宽容**过滤（旧 run 选项 `toolsAllowed` 显式列表）：非字符串 / 空项 / 其它非法形态**静默丢弃**
 * （既有口径，`evidence/ure/P0/T-U02`）；但通配符 `*` / `?` → `E_USAGE`（闭集、无通配——特权模式不得静默消失）。
 * @param {unknown} raw
 * @returns {string[]}
 */
export function normalizeLegacyToolList(raw) {
  if (!Array.isArray(raw)) return []
  /** @type {string[]} */
  const out = []
  raw.forEach((/** @type {unknown} */ item, /** @type {number} */ index) => {
    if (typeof item !== 'string' || item === '') return
    if (WILDCARD_PATTERN.test(item)) throw invalidToolName(item, index, 'toolsAllowed')
    if (!isToolName(item) || out.includes(item)) return
    out.push(item)
  })
  return out
}

/**
 * 由根授权闭包派生节点工具白名单（U-ADR-015 计算点）。
 * 来源优先级：`grants`（严格闭包）；未给则取旧选项 `toolsAllowed`（宽容过滤后当闭包）；两者**不得同时提供**（歧义 → `E_USAGE`）。
 * 都未给 → null（未声明；dag 面由引擎取空闭集 = fail-closed，flow 面恒 null = 不裁剪）。
 * @param {{ grants?: unknown, toolsAllowed?: unknown }} [input]
 * @returns {null | { grants: string[], toolsAllowed: string[], excluded: string[] }}
 */
export function deriveToolsAllowed(input = {}) {
  if (input === null || typeof input !== 'object') {
    throw new FlowError(ERROR_CODES.E_USAGE, 'deriveToolsAllowed：入参必须是对象', {})
  }
  const hasGrants = input.grants !== undefined && input.grants !== null
  const hasLegacy = input.toolsAllowed !== undefined && input.toolsAllowed !== null
  if (!hasGrants && !hasLegacy) return null
  if (hasGrants && hasLegacy) {
    throw new FlowError(ERROR_CODES.E_USAGE, 'grants 与 toolsAllowed 不得同时提供（授权闭包只有一个来源）', {})
  }
  const closure = hasGrants ? normalizeGrantClosure(input.grants, 'grants') : normalizeGrantClosure(normalizeLegacyToolList(input.toolsAllowed), 'toolsAllowed')
  /** @type {string[]} */
  const allowed = []
  /** @type {string[]} */
  const excluded = []
  for (const tool of closure) {
    if (isDeniedTool(tool)) excluded.push(tool)
    else allowed.push(tool)
  }
  return { grants: closure, toolsAllowed: allowed, excluded }
}

/**
 * 白名单判定（精确匹配、大小写敏感）。未声明（null / undefined）→ **不放行**（fail-closed：
 * 「不裁剪」是 flow 面的显式口径，由调用方在调用本函数前分支，不靠 null 放行）。
 * @param {readonly string[] | null | undefined} toolsAllowed
 * @param {unknown} tool
 */
export function isToolAllowed(toolsAllowed, tool) {
  if (!Array.isArray(toolsAllowed) || typeof tool !== 'string') return false
  return toolsAllowed.includes(tool)
}

/**
 * U-53 静态检查（`docs/20` AI-12 / `docs/19` U-53）：节点会话工具面不得出现控制面类与默认排除工具。
 * 逐项给出违例及其命中的规则标签（审计工具与用例共用同一判定）。
 * @param {readonly string[] | null | undefined} toolsAllowed
 * @returns {{ ok: boolean, count: number, violations: { tool: string, rule: string, matched: string }[] }}
 */
export function auditNodeToolAllowlist(toolsAllowed) {
  const list = Array.isArray(toolsAllowed) ? toolsAllowed : []
  /** @type {{ tool: string, rule: string, matched: string }[]} */
  const violations = []
  for (const tool of list) {
    const hit = denialRuleOf(tool)
    if (hit !== null) violations.push({ tool, rule: hit.rule, matched: hit.matched })
  }
  return { ok: violations.length === 0, count: list.length, violations }
}

/**
 * 白名单快照哈希（`docs/20` AI-12「注册表快照哈希入审计包」的最小内核件；审计包组包归 T-U29）。
 * 口径 = 规范 JSON（RFC 8785）的 sha256；内容相同 → 哈希相同。
 * @param {readonly string[] | null | undefined} toolsAllowed
 * @returns {string}
 */
export function allowlistDigest(toolsAllowed) {
  const list = Array.isArray(toolsAllowed) ? toolsAllowed : []
  return `tal1-${sha256Hex(canonicalJson(list))}`
}
