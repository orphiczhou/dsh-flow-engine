/**
 * @local/dsh-flow-engine — DSH Host 插件入口（MVP）。
 *
 * 定位：把"声明式 DAG 流程"接进 DSH —— **每个 session 节点是一个真实 DSH 会话**，
 * 会话间输入输出/校验/持久化由本插件确定性代码承担（硬约束优先）。
 *
 * 对外能力（4 个模型可见工具）：
 *   flow_run     前台执行一个流程（inline DSL 或 flowPath），返回 run 快照
 *   flow_status  只读查询 run（journal 折叠，不执行）
 *   flow_resume  从 journal 断点续跑（已完成节点不重跑）
 *   flow_list    列出 journal 目录下的 run
 *
 * 装配（Lead 决策 2026-11-09）：
 *   - parent = 工具调用的 exec.agent（活 Agent；前台同步跑完，不建 runtime root Agent）；
 *   - journal 缺省落 `<DSH_PROFILE_DIR>/flow-engine-data`（**M1/T4 起改为 `<runCwd>/.dsh-flow/`，D9；当前仍为旧行为**）；
 *   - 装载期 fail-closed：必需服务（tools/subagents/agents/sessionQuery）或 spawn provider
 *     缺失 → 打日志、一个工具都不注册（不半残）。
 *
 * 已知边界（详见 README「已知限制」）：
 *   - 外部 bundle 不能 import '@deepseek-ai/*'（本机实测 ERR_MODULE_NOT_FOUND）→ 零 DSH import；
 *   - delivery:'caller' 的子会话**会登记父会话的 subagent catalog**（与 delivery 无关；caller 的差异=无父通知/不强制持久化/无 return guidance —— B4 勘误 2026-11-09）；
 *   - DSH 默认 maxActiveSubagents=8、maxDepth=1；本 MVP 串行执行 session 节点，不受并发上限影响，
 *     但子会话内部再派子会话会超 depth；
 *   - 不导出 Config（loader 会把 patch config 原样传给 apply，B3 实测），改为装载期手写校验。
 *
 * M1/T12（ADR-013 / docs/04 §18-D8 / §16-X4）：同一 bundle 的**只读运行面板 Host 半边**：
 *   - `ctx.inject(['webServer'], …)` **可选**注入（无 webServer 的 profile 只降级面板，不阻断工具面）；
 *   - 仅注册 1 条 prefix 只读路由 `/flow-panel/`，内部分发 3 条 GET（列表/详情/事件尾部）；无写路由；
 *   - 安全：Host allowlist（防 DNS rebinding）/ 同源 Origin / Sec-Fetch-Site / runId B1 白名单 /
 *     无 `Access-Control-Allow-Origin: *` / no-store / 失败只 log `E_PANEL_ROUTE_FAILED` 不抛出；
 *   - 数据源 = `lib/panel-view.js`（engine.status/list + flow-core verifyJournal + ADR-018 锚点校验后的投影，
 *     与 flow_status / flow_list 同源；corrupted/unverified 不渲染 output）。
 */

import { createSessionExecutor } from './lib/session-executor.js'
import { createEngineResolver } from './lib/core-adapter.js'
import { createFlowTools, createDagTools, createRunSlotContext } from './lib/tools.js'
// URE/T-U28-P（R9）：节点工具白名单——宿主 ctx.tools.guard 的 guard 函数工厂（U-ADR-015 强制点②）。
import { createToolGuard } from './lib/tool-allowlist.js'
import { createAnchorStore } from './lib/anchor-store.js'
import { createPanelView, isValidRunId, resolvePanelStorage } from './lib/panel-view.js'
// M1/T7（docs/04 ADR-014 / §18-D5）：human_gate 裁决通道 = 宿主 approval 服务适配（唯一 mint approvalRef 的入口）。
import { createApprovalPort } from './lib/approval-port.js'
// M1.1（D19 插件人工决策 UI；docs/11 §15 / evidence/m1/M1.1/00-DESIGN.md）：第二人工通道。
import {
  HUMAN_UI_BODY_MAX_BYTES,
  HUMAN_UI_GATE_ID_RE,
  createChannelApprovalPort,
  createHumanUiPort,
  createUiAuth,
} from './lib/human-ui-port.js'
// URE/T-U36：预编排（keeper 合并）——配置解析 / guard / 三件套工具。
import { parseOrchestration, isOrchGuardActive } from './lib/orch-config.js'
import { installGuard } from './lib/orch-guard.js'
import { createKeeperTools } from './lib/orch-tools.js'
import { listPlaybooks, getPlaybook, savePlaybook, updatePlaybook, deletePlaybook, isValidPlaybookId } from './lib/orch-playbook.js'
import { compileWithFlowCore } from './lib/orch-compose.js'
// URE/T-U15a（PR-03a）：bundled 节点技能目录装载与摘要投影（skills/CATALOG.json；只读路由 GET /flow-panel/skill-catalog）。
import { loadBundledSkillCatalog, catalogSummary } from './lib/skill-catalog.js'

export const name = 'flow-engine'

// 必需服务（任一缺失 → 不注册工具，fail-closed）。tools/subagents 用于工具面与会话节点；
// agents/sessionQuery 是 subagents 服务的依赖与后续观测入口，装载期显式检查。
export const inject = ['tools', 'subagents', 'agents', 'sessionQuery']

const ENGINE_MODES = new Set(['auto', 'builtin', 'flow-core'])

/** M1/T12：只读面板路由常量（ADR-013 §5 / docs/04 §10.4）。 */
export const PANEL_ROUTE_PREFIX = '/flow-panel/'
/**
 * M1/T12-fix（真实 host 契约，2026-11-11 真机 R-m1-07 发现）：
 * `dsh-host-webserver` 的前缀匹配是 `pathname === prefix || pathname.startsWith(prefix + '/')`
 * （见 `@deepseek-ai/dsh-host-webserver` WebServer#match），因此 `kind:'prefix'` 的注册 path
 * **不得带尾斜杠**——带 `/flow-panel/` 时只有 `/flow-panel/` 本身能命中，`/flow-panel/runs...`
 * 全部落到 SPA fallback 返回 404（离线 mock 的 webServer 不模拟该语义，故离线全绿而真机 404）。
 * 注册 path 用无尾斜杠形态；handler 仍按 `PANEL_ROUTE_PREFIX` 下的具体路径解析。
 */
export const PANEL_ROUTE_PATH = '/flow-panel'
export const DEFAULT_PANEL_HOST_ALLOWLIST = Object.freeze(['localhost', '127.0.0.1', '[::1]'])
const PANEL_POLL_MIN_MS = 250
const PANEL_POLL_MAX_MS = 60_000

/** panelHostAllowlist 条目形状：hostname / IPv4 / 方括号 IPv6（allowlist 必须精确，禁通配）。 */
const PANEL_ALLOWLIST_ENTRY_RE = /^(?:\[[0-9a-fA-F:]+\]|[a-zA-Z0-9][a-zA-Z0-9.-]{0,253})$/
/** judge 缺省路由（config.judgeRoute）允许的键闭集（与 defaultAgentOptions 形态一致，§18-D5）。 */
const JUDGE_ROUTE_KEYS = Object.freeze(['provider', 'model', 'reasoningEffort'])

function isPlainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function makeLogger(ctx) {
  return (message) => {
    try {
      if (ctx?.logger && typeof ctx.logger.info === 'function') {
        ctx.logger.info(`[flow-engine] ${message}`)
        return
      }
    } catch {
      /* ctx.logger 不可用时退回 console */
    }
    try {
      console.log(`[flow-engine] ${message}`)
    } catch {
      /* 忽略日志失败 */
    }
  }
}

/** 取服务：优先 ctx.<name>（静态 inject 保证），退回 ctx.get(name)（可选服务探测）。 */
function pickService(ctx, key) {
  try {
    const direct = ctx?.[key]
    if (direct !== undefined && direct !== null) return direct
  } catch {
    /* 未注入时访问会抛：走 ctx.get */
  }
  try {
    return typeof ctx?.get === 'function' ? ctx.get(key) : undefined
  } catch {
    return undefined
  }
}

/** 配置契约（手写校验，fail-closed；无 `export const Config`，见文件头）。 */
function normalizeConfig(raw) {
  if (raw !== undefined && raw !== null && !isPlainObject(raw)) {
    throw new Error('E_CONFIG_INVALID: plugin config must be a YAML mapping/object')
  }
  const config = raw ?? {}
  const normalized = {
    subagentProvider: config.subagentProvider ?? 'spawn',
    engine: config.engine ?? 'auto',
    // 2026-12-15 D-07：单节点超时部署缺省 10min→20min（1_200_000ms，与内核 HB-7 硬帽同步；_effectiveBudgets 取 min，两处必须同值）。
    nodeTimeoutMs: config.nodeTimeoutMs ?? 1_200_000,
    // M1/T5（ADR-015 / §18-D4）：崩溃恢复 adopt 认领时间窗（超窗不认领，防陈旧会话误认领）。
    adoptMaxAgeMs: config.adoptMaxAgeMs ?? 86_400_000,
    // 2026-12-15 D-07：总节点部署缺省 32→64（与内核 HB-7 硬帽同步）。
    maxNodes: config.maxNodes ?? 64,
    // 2026-12-15 D-07：总时长部署缺省 30min→4h（14_400_000ms，与内核 HB-7 硬帽同步）。
    maxRunMs: config.maxRunMs ?? 14_400_000,
    storageDir: config.storageDir,
    // M1/T4（ADR-011 / ADR-018）：存储边界 + 外部锚点配置
    allowUnc: config.allowUnc ?? false,
    flowPathRoots: config.flowPathRoots,
    maxFlowPathBytes: config.maxFlowPathBytes ?? 4_194_304,
    anchorEnabled: config.anchorEnabled ?? true,
    anchorDomain: config.anchorDomain ?? 'flow_anchor',
    legacyStorageDir: config.legacyStorageDir,
    defaultAgentOptions: config.defaultAgentOptions,
    // M1/T6（docs/04 §6.3 / §18-D5）：judge 节点缺省模型路由（建议异族）。此处只做形状校验 +
    // 透传；内核 createEngine 消费并在 flow_status/run 快照回显（判断与校验语义留在内核）。
    judgeRoute: config.judgeRoute,
    // M1/T12（ADR-013 / docs/04 §10.4）：只读运行面板（默认开启；关闭=交付降级，需 CR）。
    panelEnabled: config.panelEnabled ?? true,
    panelPollMs: config.panelPollMs ?? 1_500,
    panelHostAllowlist: config.panelHostAllowlist ?? DEFAULT_PANEL_HOST_ALLOWLIST,
    // 2026-11-12 用户需求2：同一插件实例内跨 run 并发上限（默认 5；单 run 内节点并发仍由 HB-7 maxConcurrency≤5 约束（2026-12-15 D-07：3→5））。
    // 工具层 createRunSlots 消费；越界装载期 fail-closed。上限只约束本进程实例，不跨进程共享。
    maxConcurrentRuns: config.maxConcurrentRuns ?? 5,
    // M1.1（D19）：插件自有人工决策 UI 通道（第二通道；宿主 approval 可用时仍优先）。
    // **默认开启（2026-11-13 用户裁决 B'，台账 §8.3 CR-CAND-2026-11-13-01）**：
    // 独立安全复核 P0 已修复——两条面板路由第一道先过宿主浏览器会话鉴权
    // （`ctx.connection.requestRejection`：Host/Origin 栅栏 + HMAC-SHA256 签名 Cookie / API Peer），
    // 未认证裸 HTTP → 401 且不签发任何凭据；宿主鉴权不可用/`connection` 缺失 → 通道禁用
    // （fail-closed，绝不降级为无鉴权 UI）。残余为**宿主级**（owner 凭据 / GUI 自动化可冒充浏览器，
    // 与盗用 GUI 会话同级），用户已书面接受（evidence/m1/M1.1/04-HOST-AUTH-FIX.md §6/§7）。
    // 显式 `humanUiEnabled: false` 可回到 M1 的 host-only（fail-closed）姿态。
    humanUiEnabled: config.humanUiEnabled ?? true,
    // URE/T-U34（D4）：dag_* 最小工具面（dag_run / dag_status / dag_cancel）开关，**缺省 false**。
    // 理由：dag 面尚无真机样本（P0 出口 E-P0-3 样本只覆盖 flow 面），默认是否开启属用户裁决点；
    // 显式 dagToolsEnabled: true 才注册。dag 面新语义要求 flow-core 内核（能力检查在工具调用期 E_FLOW_CONFIG fail-closed，
    // 不静默降级 builtin）；engine: 'builtin' 与之结构性冲突，装载期即拒（见下方 problems）。
    dagToolsEnabled: config.dagToolsEnabled ?? false,
    // URE/T-U36：预编排（keeper 合并）嵌套配置段；顶层 storageDir 仍是流程存储根。
    orchestration: undefined,
  }
  const problems = []
  try {
    normalized.orchestration = parseOrchestration(config.orchestration)
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error)
    problems.push(message.replace(/^E_CONFIG_INVALID:\s*/, ''))
    normalized.orchestration = parseOrchestration(undefined)
  }
  if (typeof normalized.subagentProvider !== 'string' || normalized.subagentProvider.trim() === '') {
    problems.push('subagentProvider: must be a non-empty string')
  }
  if (!ENGINE_MODES.has(normalized.engine)) {
    problems.push(`engine: must be one of ${[...ENGINE_MODES].join('|')}`)
  }
  if (!Number.isFinite(normalized.nodeTimeoutMs) || normalized.nodeTimeoutMs <= 0) problems.push('nodeTimeoutMs: must be a positive number')
  if (!Number.isInteger(normalized.adoptMaxAgeMs) || normalized.adoptMaxAgeMs < 0) {
    problems.push('adoptMaxAgeMs: must be a non-negative integer (default 86400000 = 24h)')
  }
  if (!Number.isInteger(normalized.maxNodes) || normalized.maxNodes < 1 || normalized.maxNodes > 256) {
    problems.push('maxNodes: must be an integer in [1, 256]')
  }
  if (!Number.isFinite(normalized.maxRunMs) || normalized.maxRunMs <= 0) problems.push('maxRunMs: must be a positive number')
  if (!Number.isInteger(normalized.maxConcurrentRuns) || normalized.maxConcurrentRuns < 1 || normalized.maxConcurrentRuns > 10) {
    problems.push('maxConcurrentRuns: must be an integer in [1, 10] (default 5)')
  }
  if (normalized.storageDir !== undefined && typeof normalized.storageDir !== 'string') problems.push('storageDir: must be a string path')
  if (typeof normalized.allowUnc !== 'boolean') problems.push('allowUnc: must be a boolean')
  if (normalized.flowPathRoots !== undefined) {
    if (!Array.isArray(normalized.flowPathRoots) || normalized.flowPathRoots.some((item) => typeof item !== 'string' || item.trim() === '')) {
      problems.push('flowPathRoots: must be an array of non-empty strings')
    }
  }
  if (!Number.isInteger(normalized.maxFlowPathBytes) || normalized.maxFlowPathBytes <= 0) {
    problems.push('maxFlowPathBytes: must be a positive integer')
  }
  if (typeof normalized.anchorEnabled !== 'boolean') problems.push('anchorEnabled: must be a boolean')
  if (typeof normalized.anchorDomain !== 'string' || normalized.anchorDomain.trim() === '') {
    problems.push('anchorDomain: must be a non-empty string')
  }
  if (normalized.legacyStorageDir !== undefined && typeof normalized.legacyStorageDir !== 'string') {
    problems.push('legacyStorageDir: must be a string path')
  }
  if (normalized.defaultAgentOptions !== undefined && !isPlainObject(normalized.defaultAgentOptions)) {
    problems.push('defaultAgentOptions: must be an object {provider?, model?, reasoningEffort?}')
  }
  // M1/T6：judge 缺省路由严格闭集（未知键/非字符串值 → 装载期 E_CONFIG_INVALID，fail-closed）。
  if (normalized.judgeRoute !== undefined) {
    if (!isPlainObject(normalized.judgeRoute)) {
      problems.push('judgeRoute: must be an object {provider?, model?, reasoningEffort?}')
    } else {
      for (const key of Object.keys(normalized.judgeRoute)) {
        if (!JUDGE_ROUTE_KEYS.includes(key)) {
          problems.push(`judgeRoute.${key}: unknown key (allowed: ${JUDGE_ROUTE_KEYS.join('|')})`)
        } else if (typeof normalized.judgeRoute[key] !== 'string' || normalized.judgeRoute[key].trim() === '') {
          problems.push(`judgeRoute.${key}: must be a non-empty string`)
        }
      }
    }
  }
  if (typeof normalized.panelEnabled !== 'boolean') problems.push('panelEnabled: must be a boolean')
  if (typeof normalized.humanUiEnabled !== 'boolean') problems.push('humanUiEnabled: must be a boolean')
  if (typeof normalized.dagToolsEnabled !== 'boolean') problems.push('dagToolsEnabled: must be a boolean')
  // URE/T-U34（R3）：dag 面新语义只有 flow-core 内核支持；显式 engine: 'builtin' 与 dagToolsEnabled: true 结构性冲突 →
  // 装载期 fail-closed（E_CONFIG_INVALID），不静默降级。（engine: 'auto' 允许——builtin 只是兜底路径，
  // 兜底命中时 dag_* 工具在调用期以 E_FLOW_CONFIG 明确报错。）
  if (normalized.dagToolsEnabled === true && normalized.engine === 'builtin') {
    problems.push('dagToolsEnabled: true 与 engine: "builtin" 冲突（dag 面要求 flow-core 内核；请改 engine: auto|flow-core 或关闭 dagToolsEnabled）')
  }
  if (!Number.isInteger(normalized.panelPollMs) || normalized.panelPollMs < PANEL_POLL_MIN_MS || normalized.panelPollMs > PANEL_POLL_MAX_MS) {
    problems.push(`panelPollMs: must be an integer in [${PANEL_POLL_MIN_MS}, ${PANEL_POLL_MAX_MS}]`)
  }
  if (!Array.isArray(normalized.panelHostAllowlist) || normalized.panelHostAllowlist.length === 0) {
    problems.push('panelHostAllowlist: must be a non-empty array of hostnames (localhost|127.0.0.1|[::1])')
  } else {
    const allowlistProblems = []
    for (const entry of normalized.panelHostAllowlist) {
      if (typeof entry !== 'string' || entry.trim() === '') {
        allowlistProblems.push('non-empty string')
        continue
      }
      if (entry.includes('*')) allowlistProblems.push('wildcard not allowed')
      else if (!PANEL_ALLOWLIST_ENTRY_RE.test(entry.trim())) allowlistProblems.push(`invalid hostname ${JSON.stringify(entry)}`)
    }
    if (allowlistProblems.length > 0) {
      problems.push(`panelHostAllowlist: ${[...new Set(allowlistProblems)].join('; ')}`)
    } else {
      normalized.panelHostAllowlist = normalized.panelHostAllowlist.map((entry) => entry.trim().toLowerCase())
    }
  }
  if (problems.length > 0) throw new Error(`E_CONFIG_INVALID: ${problems.join('; ')}`)
  return normalized
}

// ===================== M1/T12：只读面板路由（ADR-013 §5 / §16-X4） =====================

/** 读请求头（大小写无关；兼容裸 headers 对象与 Node getHeader）。 */
function headerValue(req, name) {
  try {
    const headers = req?.headers
    if (headers && typeof headers === 'object') {
      const direct = headers[name] ?? headers[String(name).toLowerCase()]
      if (Array.isArray(direct)) return direct.length > 0 ? String(direct[0]) : undefined
      if (direct !== undefined && direct !== null) return String(direct)
    }
    if (typeof req?.getHeader === 'function') {
      const viaNode = req.getHeader(name)
      return viaNode === undefined || viaNode === null ? undefined : String(viaNode)
    }
  } catch {
    /* 防御：头读取失败按缺失处理（Origin/Host 校验对缺失的口径各自决定） */
  }
  return undefined
}

/** Host 头 → hostname（去端口；IPv6 方括号保留 `[::1]` 形态）。 */
function hostnameOfHostText(value) {
  const text = String(value ?? '').trim().toLowerCase()
  if (text === '') return null
  if (text.startsWith('[')) {
    const end = text.indexOf(']')
    return end === -1 ? text : text.slice(0, end + 1)
  }
  const lastColon = text.lastIndexOf(':')
  if (lastColon > 0 && /^\d+$/.test(text.slice(lastColon + 1))) return text.slice(0, lastColon)
  return text
}

/**
 * Host 头 allowlist（防 DNS rebinding；ADR-013 §5）。
 * 空 Host 容忍（HTTP/1.0 / 本地转发可能不带 Host；此时由回环监听 + 同源校验兜底）。
 * @param {string | undefined} hostHeader
 * @param {string[]} allowlist
 */
export function isHostAllowed(hostHeader, allowlist) {
  const list = Array.isArray(allowlist) && allowlist.length > 0 ? allowlist : DEFAULT_PANEL_HOST_ALLOWLIST
  const raw = typeof hostHeader === 'string' ? hostHeader.trim() : ''
  if (raw === '') return { ok: true, hostname: null, reason: 'empty-host-tolerated' }
  const hostname = hostnameOfHostText(raw)
  for (const entry of list) {
    if (typeof entry !== 'string' || entry.trim() === '') continue
    if (hostnameOfHostText(entry) === hostname) {
      return { ok: true, hostname, reason: 'allowlisted' }
    }
  }
  return { ok: false, hostname, reason: `Host 不在 allowlist（疑似 DNS rebinding）：${hostname}` }
}

/**
 * Origin / Sec-Fetch-Site 同源校验（ADR-013 §5：同源或精确白名单）。
 * - Origin 缺失：容忍（同源 GET 通常不带 Origin）；
 * - `dsh-app://app`：desktop 外壳同源页面（E7 取证）；
 * - 其余 Origin 的 hostname 必须落在 Host allowlist 内；绝不回 ACAO。
 * @param {string | undefined} originHeader
 * @param {string[]} allowlist
 */
export function isOriginAllowed(originHeader, allowlist) {
  const list = Array.isArray(allowlist) && allowlist.length > 0 ? allowlist : DEFAULT_PANEL_HOST_ALLOWLIST
  const origin = typeof originHeader === 'string' ? originHeader.trim() : ''
  if (origin === '') return { ok: true, reason: 'no-origin' }
  if (origin.toLowerCase() === 'null') return { ok: false, reason: 'Origin: null（不透明来源）拒绝' }
  let parsed
  try {
    parsed = new URL(origin)
  } catch {
    return { ok: false, reason: `非法 Origin：${origin}` }
  }
  if (parsed.protocol === 'dsh-app:' && parsed.hostname.toLowerCase() === 'app') {
    return { ok: true, reason: 'desktop-shell-origin' }
  }
  const hostname = parsed.hostname.toLowerCase()
  for (const entry of list) {
    if (typeof entry === 'string' && hostnameOfHostText(entry) === hostname) {
      return { ok: true, hostname, reason: 'same-origin-allowlist' }
    }
  }
  return { ok: false, reason: `跨源 Origin 拒绝：${origin}` }
}

/**
 * 解析 `/flow-panel/` 下路由（纯函数；错误不抛）。
 * M1：3 条只读 GET（list/detail/events）。
 * M1.1（D19）：`GET /gates`（待办列表，只读）+ `POST /gates/<gateId>/decide`（唯一人工决策写入口；
 * 不写 journal，只 resolve live run 的裁决 promise）。
 * URE/T-U15a：`GET /skill-catalog`（bundled 节点技能目录摘要，只读；无正文）。
 * @param {string | undefined} rawUrl
 * @returns {{ ok: true, route: 'list'|'detail'|'events'|'gates'|'decide'|'templates'|'templateDetail'|'templateValidate'|'skillCatalog', runId?: string, gateId?: string, templateId?: string, params: URLSearchParams } | { ok: false, reason: string, notFound?: boolean }}
 */
export function parsePanelPath(rawUrl) {
  let text = typeof rawUrl === 'string' && rawUrl !== '' ? rawUrl : '/'
  // 防御：某些载体把绝对 URL 传给 handler（Fetch 风格）——只取 pathname + query。
  if (/^[a-zA-Z][a-zA-Z0-9+.-]*:\/\//.test(text)) {
    try {
      const absolute = new URL(text)
      text = `${absolute.pathname}${absolute.search}`
    } catch {
      return { ok: false, reason: `非法 URL：${text}` }
    }
  }
  const queryIndex = text.indexOf('?')
  const rawPath = queryIndex >= 0 ? text.slice(0, queryIndex) : text
  const rawQuery = queryIndex >= 0 ? text.slice(queryIndex + 1) : ''
  let pathname
  try {
    pathname = decodeURIComponent(rawPath)
  } catch {
    return { ok: false, reason: 'url 含非法百分号编码' }
  }
  let params
  try {
    params = new URLSearchParams(rawQuery)
  } catch {
    return { ok: false, reason: 'query 非法' }
  }
  if (pathname === '/flow-panel/runs' || pathname === '/flow-panel/runs/') {
    return { ok: true, route: 'list', params }
  }
  // 模板列表（已保存的 playbook；D-10 起 CRUD）
  if (pathname === '/flow-panel/templates' || pathname === '/flow-panel/templates/') {
    return { ok: true, route: 'templates', params }
  }
  if (pathname === '/flow-panel/templates/validate' || pathname === '/flow-panel/templates/validate/') {
    return { ok: true, route: 'templateValidate', params }
  }
  const templatesPrefix = '/flow-panel/templates/'
  if (pathname.startsWith(templatesPrefix)) {
    const rest = pathname.slice(templatesPrefix.length)
    if (rest === '' || rest.includes('/') || rest.includes('%') || isValidPlaybookId(rest) !== true) {
      return { ok: false, reason: `非法 template 路径：${pathname}`, notFound: true }
    }
    return { ok: true, route: 'templateDetail', templateId: rest, params }
  }
  // URE/T-U15a（PR-03a）：技能目录摘要（只读 GET；与 templates 同类安全路径）。
  if (pathname === '/flow-panel/skill-catalog' || pathname === '/flow-panel/skill-catalog/') {
    return { ok: true, route: 'skillCatalog', params }
  }
  // M1.1（D19）：待办列表（只读）
  if (pathname === '/flow-panel/gates' || pathname === '/flow-panel/gates/') {
    return { ok: true, route: 'gates', params }
  }
  // M1.1（D19）：唯一写路由 —— 结构在解析层只做形状校验（gateId 白名单在 handler 二次校验）
  const gatesPrefix = '/flow-panel/gates/'
  if (pathname.startsWith(gatesPrefix)) {
    const rest = pathname.slice(gatesPrefix.length)
    if (rest.endsWith('/decide')) {
      const gateId = rest.slice(0, -'/decide'.length)
      if (gateId === '' || gateId.includes('/')) return { ok: false, reason: `非法 decide 路径：${pathname}` }
      return { ok: true, route: 'decide', gateId, params }
    }
    return { ok: false, reason: `非法 gates 路径：${pathname}`, notFound: true }
  }
  const prefix = '/flow-panel/runs/'
  if (pathname.startsWith(prefix)) {
    const rest = pathname.slice(prefix.length)
    if (rest.endsWith('/events')) {
      const runId = rest.slice(0, -'/events'.length)
      if (runId === '' || runId.includes('/')) return { ok: false, reason: `非法 events 路径：${pathname}` }
      return { ok: true, route: 'events', runId, params }
    }
    if (rest === '' || rest.includes('/')) return { ok: false, reason: `非法 run 路径：${pathname}` }
    return { ok: true, route: 'detail', runId: rest, params }
  }
  return { ok: false, reason: `未知面板路径：${pathname}`, notFound: true }
}

/** 查询参数整数钳制（非法值回退默认；不抛）。 */
function queryInt(value, min, max, fallback) {
  if (typeof value !== 'string' || value.trim() === '') return fallback
  const number = Number(value)
  if (!Number.isFinite(number)) return fallback
  const integer = Math.trunc(number)
  if (integer < min) return min
  if (integer > max) return max
  return integer
}

/** JSON 响应（无 ACAO；no-store；不泄漏任何内部对象）。失败不抛。 */
function respondJson(res, statusCode, body, extraHeaders) {
  let text
  try {
    text = JSON.stringify(body)
  } catch {
    text = JSON.stringify({ ok: false, error: { code: 'E_PANEL_UNAVAILABLE', message: '响应不可序列化' } })
  }
  try {
    if (res && typeof res === 'object') {
      res.statusCode = statusCode
      if (typeof res.setHeader === 'function') {
        res.setHeader('content-type', 'application/json; charset=utf-8')
        res.setHeader('cache-control', 'no-store')
        res.setHeader('x-content-type-options', 'nosniff')
        // ADR-013 §5：绝不发送 `Access-Control-Allow-Origin: *`；同源取数无需 ACAO，任何情况下都不写该头。
        if (extraHeaders !== undefined && extraHeaders !== null) {
          for (const [key, value] of Object.entries(extraHeaders)) res.setHeader(key, value)
        }
      }
      res.end(text)
    }
  } catch {
    try {
      res?.end?.('')
    } catch {
      /* 连接已断：忽略 */
    }
  }
}

/**
 * 读取请求体（Node IncomingMessage 兼容；超上限 fail-closed）。
 * @param {any} req
 * @param {number} maxBytes
 * @returns {Promise<Buffer>}
 */
function readRequestBody(req, maxBytes) {
  return new Promise((resolve, reject) => {
    if (!req || typeof req.on !== 'function') {
      const error = new Error('请求体不可读（非 Node IncomingMessage）')
      error.code = 'E_INVALID_ARGUMENT'
      reject(error)
      return
    }
    const chunks = []
    let size = 0
    let settled = false
    const fail = (error) => {
      if (settled) return
      settled = true
      reject(error)
    }
    req.on('data', (chunk) => {
      if (settled) return
      let buffer
      try {
        buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(String(chunk), 'utf8')
      } catch {
        const error = new Error('请求体分片不可读')
        error.code = 'E_INVALID_ARGUMENT'
        fail(error)
        return
      }
      size += buffer.length
      if (size > maxBytes) {
        const error = new Error(`请求体超过上限 ${maxBytes} 字节`)
        error.code = 'E_BODY_TOO_LARGE'
        fail(error)
        try {
          req.destroy?.()
        } catch {
          /* 连接已断 */
        }
        return
      }
      chunks.push(buffer)
    })
    req.on('end', () => {
      if (settled) return
      settled = true
      resolve(Buffer.concat(chunks))
    })
    req.on('error', (cause) => {
      const error = new Error(`读取请求体失败：${cause?.message ?? String(cause)}`)
      error.code = 'E_INVALID_ARGUMENT'
      fail(error)
    })
  })
}

/**
 * 创建 `/flow-panel/` 请求处理器（Node 风格 `(req,res)`；webServer handler 语义）。
 *
 * 顺序：路径解析 + 方法闸（GET：list/detail/events/gates；POST：仅 decide）→ Host allowlist →
 *       Origin/Sec-Fetch-Site（存在才校验，纵深）→ decide：hostGate + 无 Cookie 一次性令牌 →
 *       待办/决策（内存态，不读 journal）或 runId B1 白名单 → 存储根解析 → panelView 只读查询 → JSON。
 *
 * @param {{
 *   config: any,
 *   log: (message: string) => void,
 *   panelView: { listRuns: Function, readRun: Function, readEvents: Function },
 *   getHostCwd?: () => Promise<{ cwd: string | null, source: string | null }>,
 *   humanUiPort?: any,
 *   uiAuth?: any,
 * }} options
 * @returns {(req: any, res: any) => Promise<void>}
 */
export function createPanelRequestHandler(options) {
  const config = options?.config ?? {}
  const log = typeof options?.log === 'function' ? options.log : () => {}
  const panelView = options?.panelView
  const getHostCwd = typeof options?.getHostCwd === 'function' ? options.getHostCwd : async () => ({ cwd: null, source: null })
  const allowlist = Array.isArray(config.panelHostAllowlist) && config.panelHostAllowlist.length > 0
    ? config.panelHostAllowlist
    : DEFAULT_PANEL_HOST_ALLOWLIST
  const humanUiPort = options?.humanUiPort ?? null
  const uiAuth = options?.uiAuth ?? null

  /** M1.1（D19）：GET /flow-panel/gates —— 待办列表 + 一次性令牌下发（只读；不读 journal；**不下发任何 Set-Cookie**）。 */
  async function handleGates(req, res) {
    const updatedAt = new Date().toISOString()
    const uiEnabled = humanUiPort !== null && typeof humanUiPort.list === 'function' && humanUiPort.ready?.() === true
    if (uiEnabled !== true) {
      respondJson(res, 200, { ok: true, channel: 'disabled', gates: [], csrfToken: null, updatedAt })
      return
    }
    if (uiAuth === null || uiAuth === undefined) {
      respondJson(res, 503, {
        ok: false,
        error: { code: 'E_PUI_UNAVAILABLE', message: '浏览器凭据不可用' },
      })
      return
    }
    // ① 先过宿主浏览器会话鉴权（hostGate；未认证裸 HTTP → 401/403/503 且不下发令牌）
    const gate = typeof uiAuth.hostGate === 'function'
      ? uiAuth.hostGate(req)
      : { ok: false, status: 503, reason: 'E_PUI_UNAVAILABLE', message: '浏览器凭据不可用' }
    if (gate.ok !== true) {
      const status = Number.isFinite(gate.status) ? gate.status : 503
      log(`panel: GET /gates 拒绝（${gate.reason ?? 'E_PUI_UNAVAILABLE'}）`)
      respondJson(res, status, {
        ok: false,
        error: { code: gate.reason ?? 'E_PUI_UNAVAILABLE', message: gate.message ?? '浏览器会话鉴权失败（面板降级；不阻断 run）' },
      })
      return
    }
    // ② 签发一次性令牌（绑定当前待办 gateId 列表；无 Cookie，兼容 dsh-app 壳 set-cookie 屏蔽）
    const gates = humanUiPort.list()
    const token = typeof uiAuth.issueToken === 'function' ? uiAuth.issueToken(gates.map((g) => g.gateId)) : null
    respondJson(res, 200, {
      ok: true,
      channel: 'plugin-ui',
      gates,
      csrfToken: token,
      updatedAt,
    })
  }

  /** M1.1（D19）：POST /flow-panel/gates/<gateId>/decide —— 唯一人工决策写入口（不写 journal）。 */
  async function handleDecide(req, res, gateId) {
    if (humanUiPort === null || typeof humanUiPort.decide !== 'function' || humanUiPort.ready?.() !== true) {
      respondJson(res, 503, {
        ok: false,
        error: { code: 'E_PANEL_UNAVAILABLE', message: '插件人工决策 UI 通道未就绪（humanUiEnabled=false 或面板路由未注册）' },
      })
      return
    }
    if (HUMAN_UI_GATE_ID_RE.test(String(gateId ?? '')) !== true) {
      respondJson(res, 400, {
        ok: false,
        error: { code: 'E_INVALID_ARGUMENT', message: 'gateId 不在白名单（^G-[A-Za-z0-9._-]{1,200}$）' },
      })
      return
    }
    // 浏览器凭据（无 Cookie 一次性令牌）：① hostGate 先过 → ② 令牌存在/未过期/未使用/绑定该 gateId
    const auth = uiAuth !== null && typeof uiAuth.authorizeDecide === 'function'
      ? uiAuth.authorizeDecide({ req, gateId })
      : { ok: false, status: 503, reason: 'E_PUI_UNAVAILABLE' }
    if (auth.ok !== true) {
      const status = Number.isFinite(auth.status) ? auth.status : 403
      log(`panel: decide 拒绝（${auth.reason ?? 'E_PUI_UNAUTHORIZED'}）gate=${gateId}`)
      respondJson(res, status, {
        ok: false,
        error: { code: auth.reason ?? 'E_PUI_UNAUTHORIZED', message: auth.message ?? '浏览器凭据校验失败（decide 只接受持有面板令牌的浏览器）' },
      })
      return
    }
    const contentType = headerValue(req, 'content-type')
    if (typeof contentType !== 'string' || /^application\/json\s*(?:;|$)/i.test(contentType) !== true) {
      respondJson(res, 415, { ok: false, error: { code: 'E_INVALID_ARGUMENT', message: 'decide 只接受 content-type: application/json' } })
      return
    }
    const lengthHeader = headerValue(req, 'content-length')
    if (typeof lengthHeader === 'string' && /^\d+$/.test(lengthHeader.trim()) && Number(lengthHeader.trim()) > HUMAN_UI_BODY_MAX_BYTES) {
      respondJson(res, 413, { ok: false, error: { code: 'E_BODY_TOO_LARGE', message: `请求体超过上限 ${HUMAN_UI_BODY_MAX_BYTES} 字节` } })
      return
    }
    let raw
    try {
      raw = await readRequestBody(req, HUMAN_UI_BODY_MAX_BYTES)
    } catch (error) {
      if (error?.code === 'E_BODY_TOO_LARGE') {
        respondJson(res, 413, { ok: false, error: { code: 'E_BODY_TOO_LARGE', message: error.message } })
        return
      }
      respondJson(res, 400, { ok: false, error: { code: 'E_INVALID_ARGUMENT', message: error?.message ?? '请求体不可读' } })
      return
    }
    let body
    try {
      body = JSON.parse(raw.toString('utf8'))
    } catch {
      respondJson(res, 400, { ok: false, error: { code: 'E_INVALID_ARGUMENT', message: 'decide 请求体必须是合法 JSON 对象' } })
      return
    }
    if (isPlainObject(body) !== true) {
      respondJson(res, 400, { ok: false, error: { code: 'E_INVALID_ARGUMENT', message: 'decide 请求体必须是 JSON 对象' } })
      return
    }
    const allowedKeys = ['decision', 'nonce', 'rationale', 'amendVars']
    const unknownKeys = Object.keys(body).filter((key) => allowedKeys.includes(key) !== true)
    if (unknownKeys.length > 0) {
      respondJson(res, 400, {
        ok: false,
        error: { code: 'E_INVALID_ARGUMENT', message: `decide 请求体含未知字段：${unknownKeys.join(', ')}` },
      })
      return
    }
    const tokenFingerprint = typeof uiAuth?.fingerprint === 'function' ? uiAuth.fingerprint(auth.fingerprint ?? auth.token) : 'anon'
    const result = humanUiPort.decide({
      gateId,
      decision: body.decision,
      nonce: body.nonce,
      rationale: body.rationale,
      amendVars: body.amendVars,
      tokenFingerprint,
    })
    if (result.ok === true) {
      log(`panel: decide gate=${gateId} decision=${result.decision}（插件 UI 人工通道；journal 由 live run 落账）`)
      respondJson(res, 200, {
        ok: true,
        gateId: result.gateId,
        decision: result.decision,
        decidedAt: result.decidedAt,
        alreadyDecided: false,
      })
      return
    }
    const statusCode =
      result.code === 'E_GATE_NOT_FOUND'
        ? 404
        : result.code === 'E_GATE_ALREADY_DECIDED' ||
            result.code === 'E_GATE_NOT_PENDING' ||
            result.code === 'E_GATE_NONCE_MISMATCH' ||
            result.code === 'E_GATE_EXPIRED'
          ? 409
          : 400
    respondJson(res, statusCode, {
      ok: false,
      gateId,
      error: { code: result.code, message: result.message },
      ...(result.details !== undefined ? { details: result.details } : {}),
    })
  }

  const TEMPLATE_BODY_MAX_BYTES = 4 * 1024 * 1024

  /**
   * 读取模板写路由的 JSON 对象 body；失败时已回响应并返回 null。
   * 只接受 JSON 对象（数组/标量拒绝）；超限 → 413。
   */
  async function readTemplateBody(req, res) {
    let raw
    try {
      raw = await readRequestBody(req, TEMPLATE_BODY_MAX_BYTES)
    } catch (error) {
      const tooLarge = error && error.code === 'E_BODY_TOO_LARGE'
      respondJson(res, tooLarge ? 413 : 400, {
        ok: false,
        error: {
          code: tooLarge ? 'E_BODY_TOO_LARGE' : 'E_INVALID_ARGUMENT',
          message: tooLarge
            ? `模板请求体超过上限 ${TEMPLATE_BODY_MAX_BYTES} 字节`
            : `模板请求体读取失败：${error instanceof Error ? error.message : String(error)}`,
        },
      })
      return null
    }
    if (raw.length === 0) {
      respondJson(res, 400, {
        ok: false,
        error: { code: 'E_INVALID_ARGUMENT', message: '模板请求体不能为空' },
      })
      return null
    }
    let parsed
    try {
      parsed = JSON.parse(raw.toString('utf8'))
    } catch (error) {
      respondJson(res, 400, {
        ok: false,
        error: { code: 'E_INVALID_JSON', message: `模板请求体不是合法 JSON：${error instanceof Error ? error.message : String(error)}` },
      })
      return null
    }
    if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
      respondJson(res, 400, {
        ok: false,
        error: { code: 'E_INVALID_ARGUMENT', message: '模板请求体必须是 JSON 对象' },
      })
      return null
    }
    return parsed
  }

  /**
   * 模板 flow 校验：先 flow 面、失败再 dag 面（统一走 flow-core compile，不造第二套校验）。
   *
   * PR-03 实机修复（模板校验/保存通道与运行期装配同源）：按**请求时**读取装配期注入的
   * `config.skillCatalog`（apply() 在 handler 收到任何请求前已完成 `{catalog, sha256}`
   * 注入；此处运行期读取保证模板校验与引擎 run 用同一份目录），透传给 flow-core compile。
   * 未注入（bundled 装载失败）时不传 → flow-core 维持 fail-closed：声明静态 skills 的模板
   * → E_SKILL_CATALOG_MISSING，与运行期同码（不静默放行）。
   */
  async function validateTemplateFlow(flow, forcedFace) {
    const faces = forcedFace === 'dag' ? ['dag'] : forcedFace === 'flow' ? ['flow'] : ['flow', 'dag']
    const skillCatalog = config?.skillCatalog ?? undefined
    const attemptViolations = []
    for (const face of faces) {
      const compileOptions = skillCatalog !== undefined ? { engineFace: face, skillCatalog } : { engineFace: face }
      const checked = await compileWithFlowCore(flow, compileOptions)
      if (checked.ok) {
        return {
          ok: true,
          engineFace: face,
          flowId: typeof checked.flow?.id === 'string' ? checked.flow.id : typeof flow?.id === 'string' ? flow.id : '',
          nodeCount: Array.isArray(flow?.nodes) ? flow.nodes.length : 0,
          warnings: checked.warnings ?? [],
          violations: [],
        }
      }
      if (face === 'flow') attemptViolations.push(...(checked.violations ?? []))
    }
    return {
      ok: false,
      engineFace: null,
      flowId: '',
      nodeCount: 0,
      warnings: [],
      violations: attemptViolations,
    }
  }

  /**
   * 模板路由（playbook）：
   *   GET  /templates            列表
   *   POST /templates            新建（{id?, name, flow, notes?}；flow 经 flow-core compile 校验）
   *   GET  /templates/<id>       详情
   *   PUT  /templates/<id>       编辑/重命名（{name?, flow?, notes?, pattern?}；flow 改动重新校验）
   *   DELETE /templates/<id>     删除
   *   POST /templates/validate   仅校验（{flow, engineFace?}）→ { valid, violations, ... }
   */
  async function handleTemplates(req, res, parsed) {
    let orchestration
    try {
      orchestration =
        config.orchestration !== null &&
        typeof config.orchestration === 'object' &&
        typeof config.orchestration.playbookDir === 'string'
          ? config.orchestration
          : parseOrchestration(config.orchestration)
    } catch (error) {
      respondJson(res, 503, {
        ok: false,
        error: { code: 'E_ORCHESTRATION_UNAVAILABLE', message: '模板存储配置不可用' },
      })
      return
    }
    const method = String(req?.method ?? 'GET').toUpperCase()
    if (parsed.route === 'templates') {
      if (method === 'POST') {
        const body = await readTemplateBody(req, res)
        if (body === null) return
        const allowed = new Set(['id', 'name', 'pattern', 'flow', 'notes', 'source', 'kind'])
        const unknown = Object.keys(body).filter((key) => !allowed.has(key))
        if (unknown.length > 0) {
          respondJson(res, 400, {
            ok: false,
            error: { code: 'E_INVALID_ARGUMENT', message: `模板创建含未知字段：${unknown.join(', ')}` },
          })
          return
        }
        if (typeof body.name !== 'string' || body.name.trim() === '') {
          respondJson(res, 400, {
            ok: false,
            error: { code: 'E_INVALID_ARGUMENT', message: '模板 name 必须是非空字符串' },
          })
          return
        }
        if (body.flow === null || typeof body.flow !== 'object' || Array.isArray(body.flow)) {
          respondJson(res, 400, {
            ok: false,
            error: { code: 'E_INVALID_ARGUMENT', message: '模板 flow 必须是流程 JSON 对象' },
          })
          return
        }
        let id = body.id
        if (id === undefined) {
          id = `tpl-${Date.now().toString(36)}`
        }
        if (isValidPlaybookId(id) !== true) {
          respondJson(res, 400, {
            ok: false,
            error: { code: 'E_INVALID_ARGUMENT', message: '模板 id 不在白名单（^[A-Za-z0-9._-]{1,64}$）' },
          })
          return
        }
        const validated = await validateTemplateFlow(body.flow)
        if (validated.ok !== true) {
          respondJson(res, 400, {
            ok: false,
            error: {
              code: 'E_FLOW_INVALID',
              message: '模板流程校验失败',
              details: { violations: validated.violations },
            },
          })
          return
        }
        const created = savePlaybook(
          orchestration,
          {
            id,
            name: body.name.trim(),
            pattern: typeof body.pattern === 'string' && body.pattern.trim() !== '' ? body.pattern.trim() : 'custom',
            flow: body.flow,
            flowId: validated.flowId,
            nodeCount: validated.nodeCount,
            source: body.source ?? null,
            notes: typeof body.notes === 'string' ? body.notes : '',
            kind: body.kind,
          },
          { overwrite: false },
        )
        if (created.ok !== true) {
          const statusCode = created.code === 'E_PLAYBOOK_EXISTS' ? 409 : 400
          respondJson(res, statusCode, {
            ok: false,
            error: { code: created.code, message: created.message },
          })
          return
        }
        respondJson(res, 201, {
          ok: true,
          template: created.record,
          engineFace: validated.engineFace,
          warnings: validated.warnings,
        })
        return
      }
      const listed = listPlaybooks(orchestration)
      respondJson(res, 200, {
        ok: true,
        templates: listed.playbooks,
        count: listed.playbooks.length,
        invalid: listed.invalid,
        updatedAt: new Date().toISOString(),
      })
      return
    }
    if (parsed.route === 'templateValidate') {
      if (method !== 'POST' && method !== 'PUT') {
        respondJson(res, 405, {
          ok: false,
          error: { code: 'E_METHOD_NOT_ALLOWED', message: `模板校验路由只接受 POST/PUT：${method} 不允许` },
        }, { allow: 'POST, PUT' })
        return
      }
      const body = await readTemplateBody(req, res)
      if (body === null) return
      if (body.flow === null || typeof body.flow !== 'object' || Array.isArray(body.flow)) {
        respondJson(res, 400, {
          ok: false,
          error: { code: 'E_INVALID_ARGUMENT', message: '模板校验请求必须包含 flow 对象' },
        })
        return
      }
      const forcedFace = body.engineFace === 'dag' || body.engineFace === 'flow' ? body.engineFace : undefined
      const validated = await validateTemplateFlow(body.flow, forcedFace)
      respondJson(res, 200, {
        ok: true,
        valid: validated.ok,
        engineFace: validated.engineFace,
        flowId: validated.flowId,
        nodeCount: validated.nodeCount,
        warnings: validated.warnings,
        violations: validated.violations,
      })
      return
    }
    if (isValidPlaybookId(parsed.templateId) !== true) {
      respondJson(res, 400, {
        ok: false,
        error: { code: 'E_INVALID_ARGUMENT', message: '模板 id 不在白名单（^[A-Za-z0-9._-]{1,64}$）' },
      })
      return
    }
    if (method === 'PUT') {
      const body = await readTemplateBody(req, res)
      if (body === null) return
      const allowed = new Set(['name', 'pattern', 'flow', 'flowId', 'nodeCount', 'notes', 'source', 'kind'])
      const unknown = Object.keys(body).filter((key) => !allowed.has(key))
      if (unknown.length > 0) {
        respondJson(res, 400, {
          ok: false,
          error: { code: 'E_INVALID_ARGUMENT', message: `模板更新含未知字段（id 不可改）：${unknown.join(', ')}` },
        })
        return
      }
      if (body.name !== undefined && (typeof body.name !== 'string' || body.name.trim() === '')) {
        respondJson(res, 400, {
          ok: false,
          error: { code: 'E_INVALID_ARGUMENT', message: '模板 name 必须是非空字符串' },
        })
        return
      }
      // 幂等新建通道：PUT /templates/<id> 对不存在 id 视为新建（客户端统一只写 PUT/DELETE，不新增 POST 写入口）。
      const existing = getPlaybook(orchestration, parsed.templateId)
      if (existing.ok !== true) {
        if (existing.code !== 'E_PLAYBOOK_NOT_FOUND') {
          respondJson(res, 400, {
            ok: false,
            error: { code: existing.code, message: existing.message },
          })
          return
        }
        if (
          typeof body.name !== 'string' ||
          body.name.trim() === '' ||
          body.flow === null ||
          typeof body.flow !== 'object' ||
          Array.isArray(body.flow)
        ) {
          respondJson(res, 400, {
            ok: false,
            error: { code: 'E_INVALID_ARGUMENT', message: '新建模板（PUT 不存在 id）需要非空 name 与 flow 对象' },
          })
          return
        }
        const validated = await validateTemplateFlow(body.flow)
        if (validated.ok !== true) {
          respondJson(res, 400, {
            ok: false,
            error: {
              code: 'E_FLOW_INVALID',
              message: '模板流程校验失败',
              details: { violations: validated.violations },
            },
          })
          return
        }
        const created = savePlaybook(
          orchestration,
          {
            id: parsed.templateId,
            name: body.name.trim(),
            pattern: typeof body.pattern === 'string' && body.pattern.trim() !== '' ? body.pattern.trim() : 'custom',
            flow: body.flow,
            flowId: validated.flowId,
            nodeCount: validated.nodeCount,
            source: body.source ?? null,
            notes: typeof body.notes === 'string' ? body.notes : '',
            kind: body.kind,
          },
          { overwrite: false },
        )
        if (created.ok !== true) {
          respondJson(res, created.code === 'E_PLAYBOOK_EXISTS' ? 409 : 400, {
            ok: false,
            error: { code: created.code, message: created.message },
          })
          return
        }
        respondJson(res, 201, {
          ok: true,
          template: created.record,
          engineFace: validated.engineFace,
          warnings: validated.warnings,
        })
        return
      }
      const patch = {}
      for (const key of ['name', 'pattern', 'notes', 'source', 'kind']) {
        if (body[key] !== undefined) patch[key] = body[key]
      }
      if (patch.name !== undefined) patch.name = patch.name.trim()
      if (body.flow !== undefined) {
        if (body.flow === null || typeof body.flow !== 'object' || Array.isArray(body.flow)) {
          respondJson(res, 400, {
            ok: false,
            error: { code: 'E_INVALID_ARGUMENT', message: '模板 flow 必须是流程 JSON 对象' },
          })
          return
        }
        const validated = await validateTemplateFlow(body.flow)
        if (validated.ok !== true) {
          respondJson(res, 400, {
            ok: false,
            error: {
              code: 'E_FLOW_INVALID',
              message: '模板流程校验失败',
              details: { violations: validated.violations },
            },
          })
          return
        }
        patch.flow = body.flow
        patch.flowId = validated.flowId
        patch.nodeCount = validated.nodeCount
      } else {
        if (body.flowId !== undefined) patch.flowId = body.flowId
        if (body.nodeCount !== undefined) patch.nodeCount = body.nodeCount
      }
      const updated = updatePlaybook(orchestration, parsed.templateId, patch)
      if (updated.ok !== true) {
        const statusCode = updated.code === 'E_PLAYBOOK_NOT_FOUND' ? 404 : 400
        respondJson(res, statusCode, {
          ok: false,
          error: { code: updated.code, message: updated.message },
        })
        return
      }
      respondJson(res, 200, { ok: true, template: updated.record })
      return
    }
    if (method === 'DELETE') {
      const deleted = deletePlaybook(orchestration, parsed.templateId)
      if (deleted.ok !== true) {
        const statusCode = deleted.code === 'E_PLAYBOOK_NOT_FOUND' ? 404 : 400
        respondJson(res, statusCode, {
          ok: false,
          error: { code: deleted.code, message: deleted.message },
        })
        return
      }
      respondJson(res, 200, { ok: true, id: parsed.templateId })
      return
    }
    const found = getPlaybook(orchestration, parsed.templateId)
    if (found.ok !== true) {
      const statusCode = found.code === 'E_PLAYBOOK_NOT_FOUND' ? 404 : 400
      respondJson(res, statusCode, {
        ok: false,
        error: { code: found.code, message: found.message },
      })
      return
    }
    respondJson(res, 200, { ok: true, template: found.record })
  }

  async function handle(req, res) {
    try {
      const method = String(req?.method ?? 'GET').toUpperCase()
      const parsed = parsePanelPath(req?.url ?? req?.pathname ?? req?.path)
      const isDecide = parsed.ok === true && parsed.route === 'decide'
      const isTemplateRoute =
        parsed.ok === true &&
        (parsed.route === 'templates' || parsed.route === 'templateDetail' || parsed.route === 'templateValidate')
      if (isDecide === true) {
        if (method !== 'POST') {
          respondJson(res, 405, {
            ok: false,
            error: { code: 'E_METHOD_NOT_ALLOWED', message: `decide 路由只接受 POST：${method} 不允许` },
          }, { allow: 'POST' })
          return
        }
      } else if (isTemplateRoute === true) {
        const allow =
          parsed.route === 'templates'
            ? ['GET', 'POST']
            : parsed.route === 'templateDetail'
              ? ['GET', 'PUT', 'DELETE']
              : ['POST', 'PUT']
        if (allow.includes(method) !== true) {
          respondJson(res, 405, {
            ok: false,
            error: { code: 'E_METHOD_NOT_ALLOWED', message: `模板路由 ${parsed.route} 只接受 ${allow.join('/')}：${method} 不允许` },
          }, { allow: allow.join(', ') })
          return
        }
      } else if (method !== 'GET') {
        respondJson(res, 405, {
          ok: false,
          error: { code: 'E_METHOD_NOT_ALLOWED', message: `面板路由只读（唯一写入口是 POST decide）：${method} 不允许` },
        }, { allow: 'GET' })
        return
      }

      const hostCheck = isHostAllowed(headerValue(req, 'host'), allowlist)
      if (hostCheck.ok !== true) {
        log(`panel: 拒绝 Host=${hostCheck.hostname ?? '?'}（${hostCheck.reason}）`)
        respondJson(res, 403, { ok: false, error: { code: 'E_FORBIDDEN', message: hostCheck.reason } })
        return
      }

      const originCheck = isOriginAllowed(headerValue(req, 'origin'), allowlist)
      if (originCheck.ok !== true) {
        log(`panel: 拒绝 Origin（${originCheck.reason}）`)
        respondJson(res, 403, { ok: false, error: { code: 'E_FORBIDDEN', message: originCheck.reason } })
        return
      }
      const fetchSite = headerValue(req, 'sec-fetch-site')
      if (typeof fetchSite === 'string' && fetchSite.trim().toLowerCase() === 'cross-site') {
        log('panel: 拒绝 Sec-Fetch-Site: cross-site（跨站取数）')
        respondJson(res, 403, { ok: false, error: { code: 'E_FORBIDDEN', message: 'Sec-Fetch-Site: cross-site 拒绝' } })
        return
      }

      if (parsed.ok !== true) {
        respondJson(res, parsed.notFound === true ? 404 : 400, {
          ok: false,
          error: { code: parsed.notFound === true ? 'E_NOT_FOUND' : 'E_INVALID_ARGUMENT', message: parsed.reason },
        })
        return
      }
      // M1.1（D19）：待办/决策路由是内存态（不解析存储根、不读 journal）。
      if (parsed.route === 'gates' || parsed.route === 'decide') {
        if (parsed.route === 'decide') {
          await handleDecide(req, res, parsed.gateId)
        } else {
          await handleGates(req, res)
        }
        return
      }
      // 模板 CRUD/校验是 playbook（不解析流程存储根、不读 journal）。
      if (parsed.route === 'templates' || parsed.route === 'templateDetail' || parsed.route === 'templateValidate') {
        await handleTemplates(req, res, parsed)
        return
      }
      // URE/T-U15a（PR-03a）：技能目录摘要（只读 GET；不解析存储根、不读 journal；fail-closed 不泄漏绝对路径）。
      if (parsed.route === 'skillCatalog') {
        const summary = catalogSummary()
        if (summary.ok === true) {
          respondJson(res, 200, summary)
        } else {
          respondJson(res, 503, { ok: false, error: summary.error })
        }
        return
      }
      if (parsed.route !== 'list' && isValidRunId(parsed.runId) !== true) {
        respondJson(res, 400, {
          ok: false,
          error: { code: 'E_INVALID_ARGUMENT', message: `runId 不在 B1 白名单（^[A-Za-z0-9._-]{1,64}$）：${JSON.stringify(String(parsed.runId))}` },
        })
        return
      }

      const hostCwd = await getHostCwd()
      const storage = resolvePanelStorage({ config, hostCwd: hostCwd?.cwd ?? null, hostCwdSource: hostCwd?.source ?? 'workingDirectory' })
      if (storage.ok !== true) {
        log(`panel: 存储根不可用（${storage.error.code}）→ 面板降级`)
        respondJson(res, 503, { ok: false, error: storage.error })
        return
      }
      const storageRecord = {
        root: storage.root,
        rootRealpath: storage.rootRealpath,
        runCwd: storage.runCwd,
        dirname: storage.dirname,
        source: storage.source,
      }

      if (parsed.route === 'list') {
        const limit = queryInt(parsed.params.get('limit'), 1, 200, 20)
        const result = await panelView.listRuns({ storage: storageRecord, limit })
        if (result.ok !== true) {
          respondJson(res, result.statusCode ?? 503, { ok: false, error: { code: result.code, message: result.message } })
          return
        }
        respondJson(res, 200, result)
        return
      }

      if (parsed.route === 'detail') {
        const result = await panelView.readRun({ storage: storageRecord, runId: parsed.runId })
        if (result.ok !== true) {
          respondJson(res, result.statusCode ?? 400, {
            ok: false,
            error: { code: result.code, message: result.message },
            ...(result.integrity !== undefined ? { integrity: result.integrity } : {}),
          })
          return
        }
        respondJson(res, 200, result.view)
        return
      }

      // route === 'events'
      const since = queryInt(parsed.params.get('since'), 0, Number.MAX_SAFE_INTEGER, 0)
      const limit = queryInt(parsed.params.get('limit'), 1, 200, 200)
      const result = await panelView.readEvents({ storage: storageRecord, runId: parsed.runId, since, limit })
      if (result.ok !== true) {
        respondJson(res, result.statusCode ?? 400, {
          ok: false,
          error: { code: result.code, message: result.message },
          ...(result.integrity !== undefined ? { integrity: result.integrity } : {}),
          ...(Array.isArray(result.events) ? { events: result.events } : {}),
        })
        return
      }
      respondJson(res, 200, result)
    } catch (error) {
      // 任何意外都不得把异常抛回 webServer（面板失败不得影响宿主/工具面）。
      log(`panel: 请求处理失败（已兜底）：${error?.message ?? String(error)}`)
      respondJson(res, 500, { ok: false, error: { code: 'E_PANEL_UNAVAILABLE', message: '面板请求失败（详见 Host 日志）' } })
    }
  }

  return handle
}

/**
 * 注册只读面板路由（M1/T12）：
 *   - `ctx.inject(['webServer'], …)` **可选**注入：无 webServer 的 profile 静默降级（工具面不受影响）；
 *   - `ctx.effect` 持有注册 dispose（HMR/卸载时撤销路由）；
 *   - 注册失败 → log `E_PANEL_ROUTE_FAILED`，**绝不 throw 出 apply**。
 *
 * @param {{ ctx: any, config: any, log: (message: string) => void, anchorStore: any, engineResolver: any, humanUiPort?: any, uiAuth?: any, hostAuthAvailable?: () => boolean }} options
 */
export function registerPanelRoutes(options) {
  const { ctx, config, log, anchorStore, engineResolver, humanUiPort = null, uiAuth = null, hostAuthAvailable = null } = options ?? {}
  const safeLog = typeof log === 'function' ? log : () => {}
  if (config?.panelEnabled !== true) {
    safeLog('panel: panelEnabled=false → 不注册只读面板路由（交付降级，需 CR；工具面不受影响）')
    if (humanUiPort !== null && typeof humanUiPort.setRouteReady === 'function') humanUiPort.setRouteReady(false)
    return { registered: false, reason: 'panelEnabled=false' }
  }
  const panelView = createPanelView({
    getEngine: () => engineResolver.get(),
    config,
    log: safeLog,
    anchorStore,
  })

  /** 面板是 root 级 UI：存储根用宿主默认工作目录（无调用方会话）。 */
  async function getHostCwd() {
    try {
      const workingDirectory = pickService(ctx, 'workingDirectory')
      if (workingDirectory !== undefined && workingDirectory !== null) {
        if (typeof workingDirectory.defaultDirectory === 'string' && workingDirectory.defaultDirectory !== '') {
          return { cwd: workingDirectory.defaultDirectory, source: 'workingDirectory.defaultDirectory' }
        }
        if (typeof workingDirectory.get === 'function') {
          const directory = workingDirectory.get(undefined)
          if (typeof directory === 'string' && directory !== '') return { cwd: directory, source: 'workingDirectory' }
        }
      }
    } catch {
      /* 服务形状防御：退回 null（面板会回 E_STORAGE_ROOT_UNAVAILABLE 503） */
    }
    return { cwd: null, source: null }
  }

  const handler = createPanelRequestHandler({ config, log: safeLog, panelView, getHostCwd, humanUiPort, uiAuth })
  const route = Object.freeze({ kind: 'prefix', path: PANEL_ROUTE_PATH, handler })
  let routeRegistered = false

  const tryRegister = (webServer) => {
    if (!webServer || typeof webServer.register !== 'function') {
      safeLog('panel: webServer 服务不可用 → 只读面板降级（E_PANEL_UNAVAILABLE；工具面不受影响）')
      return undefined
    }
    try {
      const dispose = webServer.register({ ...route })
      routeRegistered = true
      // M1.1（D19）：面板路由注册成功 + **宿主浏览器会话鉴权可用** 才 = 插件人工决策 UI 通道就绪。
      // 无 connection 服务（无法校验浏览器会话）→ fail-closed 禁用通道（不静默降级到「无鉴权 UI」）。
      let hostAuthReady = true
      try {
        hostAuthReady = typeof hostAuthAvailable === 'function' ? hostAuthAvailable() === true : true
      } catch {
        hostAuthReady = false
      }
      if (humanUiPort !== null && typeof humanUiPort.setRouteReady === 'function') humanUiPort.setRouteReady(hostAuthReady)
      if (hostAuthReady !== true) {
        safeLog('human-ui: 宿主 connection.requestRejection 不可用 → 插件 UI 通道禁用（fail-closed；模型裸 HTTP 无法鉴权）')
      }
      safeLog(
        `panel: 只读路由已注册 ${PANEL_ROUTE_PATH}（prefix，GET 只读 + POST /gates/*/decide 人工决策；Host allowlist=${JSON.stringify(config.panelHostAllowlist)}；pollMs=${config.panelPollMs}；humanUi=${hostAuthReady === true ? 'host-auth-bound' : 'disabled(no-host-auth)'}）`,
      )
      return typeof dispose === 'function' ? dispose : undefined
    } catch (error) {
      safeLog(`E_PANEL_ROUTE_FAILED: 面板路由注册失败（不抛出，工具面继续可用）：${error?.message ?? String(error)}`)
      if (humanUiPort !== null && typeof humanUiPort.setRouteReady === 'function') humanUiPort.setRouteReady(false)
      return undefined
    }
  }

  try {
    if (typeof ctx?.inject === 'function') {
      // 告警口径：ctx.inject 回调只在 webServer 可用时运行（服务晚挂载也能补上），
      // 因此先做一次同步探测，缺席时高声告警（不阻断工具面）。
      if (pickService(ctx, 'webServer') === undefined || pickService(ctx, 'webServer') === null) {
        safeLog('panel: 未探测到 webServer 服务（可选）→ 面板等待注入；若宿主无该服务则只读面板不可用（工具面不受影响）')
      }
      // 可选注入：webServer 缺席时不进入回调（headless/web 组合不拖垮插件装载）。
      ctx.inject(['webServer'], (scoped) => {
        try {
          const webServer = (scoped && scoped.webServer) || pickService(ctx, 'webServer')
          if (!webServer) {
            safeLog('panel: webServer 未注入 → 只读面板降级（工具面不受影响）')
            return undefined
          }
          if (typeof scoped?.effect === 'function') {
            return scoped.effect(() => tryRegister(webServer), 'flow-engine: panel routes')
          }
          if (typeof ctx?.effect === 'function') {
            ctx.effect(() => tryRegister(webServer), 'flow-engine: panel routes')
            return undefined
          }
          return tryRegister(webServer)
        } catch (error) {
          safeLog(`E_PANEL_ROUTE_FAILED: 面板路由装配失败（不抛出）：${error?.message ?? String(error)}`)
          return undefined
        }
      })
    } else {
      // 兜底（无 ctx.inject 的宿主/测试夹具）：直接探测 webServer（仍为可选服务）。
      const webServer = pickService(ctx, 'webServer')
      if (webServer === undefined || webServer === null) {
        safeLog('panel: 无 ctx.inject 且无 webServer → 只读面板不可用（降级；工具面不受影响）')
      } else if (typeof ctx?.effect === 'function') {
        ctx.effect(() => tryRegister(webServer), 'flow-engine: panel routes')
      } else {
        tryRegister(webServer)
      }
    }
  } catch (error) {
    safeLog(`E_PANEL_ROUTE_FAILED: 面板路由装配失败（不抛出）：${error?.message ?? String(error)}`)
  }
  return { registered: routeRegistered, panelView, handler, route }
}

/**
 * Cordis Host 插件入口。
 * @param {any} ctx Cordis context（静态 inject 保证必需服务就绪）
 * @param {any} config 来自 cordis.patch.yml 的插件行 config（原样传入）
 */
export function apply(ctx, config) {
  const log = makeLogger(ctx)
  let cfg
  try {
    cfg = normalizeConfig(config)
  } catch (error) {
    log(`装载失败：${error.message}`)
    throw error
  }
  // URE/T-U15a（PR-03a）：bundled 技能目录装配（fail-open）——装载/校验失败只 log，不阻断插件装载：
  // 无 skills 的 flow 照常工作；声明 config.skills 的 flow 由内核 fail-closed（编译期静态 id →
  // E_SKILL_CATALOG_MISSING，运行期动态 id → 同码）。目录成功时以 {catalog, sha256} 形状交内核
  // （createEngine 归一校验；sha256 冻结进 run/created.payload.skillCatalog 作对账锚点）。
  const bundledCatalog = loadBundledSkillCatalog()
  if (bundledCatalog.ok === true) {
    cfg.skillCatalog = { catalog: bundledCatalog.record, sha256: bundledCatalog.sha256 }
  } else {
    log(`E_SKILL_CATALOG_UNAVAILABLE: bundled skill catalog 装载失败（${bundledCatalog.reason}）——使用 config.skills 的 flow 将 fail-closed（E_SKILL_CATALOG_MISSING）`)
  }

  const services = {
    tools: pickService(ctx, 'tools'),
    subagents: pickService(ctx, 'subagents'),
    agents: pickService(ctx, 'agents'),
    sessionQuery: pickService(ctx, 'sessionQuery'),
    // M1/T4：可选服务（缺失 → 存储根退回 exec.cwd / 锚点能力降级，均高声告警，不静默）
    workingDirectory: pickService(ctx, 'workingDirectory'),
    storageDomain: pickService(ctx, 'storageDomain'),
  }
  const problems = []
  if (!services.tools || typeof services.tools.register !== 'function') problems.push('tools.register')
  if (!services.subagents || typeof services.subagents.startActivation !== 'function') problems.push('subagents.startActivation')
  if (!services.agents) problems.push('agents')
  if (!services.sessionQuery) problems.push('sessionQuery')
  if (problems.length > 0) {
    log(`E_PORTS_NOT_WIRED: missing required host services: ${problems.join(', ')} — no flow_* tools registered`)
    return
  }

  // E2E-FIX-1/F-1/F-2：共享槽位上下文提前到执行器创建之前（原在下方工具装配处；仅位置前移、
  // 调用与参数不变），以便把 guard 登记表的窄 facade 透传给会话执行器——
  //  · F-1：执行器在 spawn 钩子建条目后把「节点带 outputSchema」补登进条目（guard 对
  //    structured_output 交付通道调用豁免，见 tool-allowlist.js isSchemaDeliveryCall）；
  //  · F-2：执行器读条目 engineFace 作为 dag 面判定信号（纯文本作答回退抽取阶梯）。
  // 内核 onNodeSessionSpawned 的 info 不含节点配置/outputSchema，钩子路径给不出该信号——
  // 故此处只做「登记表窄 facade」参数透传，不新增语义。
  const sharedSlotContext = createRunSlotContext({ config: cfg, log })
  const executor = createSessionExecutor({
    subagents: services.subagents,
    // M1/T5（ADR-015）：sessionQuery 接线 → 崩溃点节点可只读认领既有会话结果（不重跑）。
    sessionQuery: services.sessionQuery,
    adoptMaxAgeMs: cfg.adoptMaxAgeMs,
    provider: cfg.subagentProvider,
    defaultAgentOptions: cfg.defaultAgentOptions,
    schemaDelivery: {
      markSchemaDelivery: (sessionId) => sharedSlotContext.guardRegistry.markSchemaDelivery(sessionId),
      engineFaceOf: (sessionId) => sharedSlotContext.guardRegistry.resolve(sessionId)?.engineFace ?? null,
    },
    log,
  })
  const executorProblems = executor.check()
  if (executorProblems.length > 0) {
    log(`E_PORTS_NOT_WIRED: ${executorProblems.join('; ')} — no flow_* tools registered`)
    return
  }
  // ADR-015：sessionQuery 在但缺 readSession → 执行器不挂 adopt（降级可见：崩溃点走重跑，不报错）。
  if (typeof services.sessionQuery.readSession !== 'function') {
    log('adopt: sessionQuery 缺少 readSession 方法 → 崩溃恢复不认领会话（自动重跑，降级可见）')
  }

  const ports = {
    jobs: pickService(ctx, 'jobs') !== undefined,
    timer: pickService(ctx, 'timer') !== undefined,
    sessionQuery: true,
    workingDirectory: services.workingDirectory,
  }
  // M1/T4（ADR-018，用户决策 A 2026-11-09）：宿主无 storageDomain 服务 → 锚点能力降级（可见 + 告警）；
  // 服务在但 open 失败 → 写路径 fail-closed（E_ANCHOR_UNAVAILABLE）。anchorEnabled=false 仅排障。
  if (services.storageDomain === undefined || services.storageDomain === null) {
    log('anchor: host service storageDomain 未注入 → 锚点能力降级（integrity 恒 unverified，回显 degraded；不拒绝 run）')
  }
  const anchorStore = createAnchorStore({
    getDomain: () => pickService(ctx, 'storageDomain') ?? services.storageDomain,
    enabled: cfg.anchorEnabled,
    log,
  })
  if (typeof ctx?.effect === 'function') {
    ctx.effect(
      () => () => {
        anchorStore.close().catch((error) => log(`anchor store dispose failed: ${error?.message ?? String(error)}`))
      },
      'flow-engine: anchor store',
    )
  }
  ports.anchorStore = anchorStore
  // M1/T7（ADR-014 / §18-D5 / UNVERIFIED-11）：human_gate 裁决通道。
  // approval 服务为**可选注入**（宿主无该服务 → human_gate 节点 fail-closed E_APPROVAL_UNAVAILABLE，
  // 不降级为调用方自批）；端口每次调用时惰性探测服务（支持晚挂载）。
  const approvalPort = createApprovalPort({
    getService: () => pickService(ctx, 'approval'),
    log,
  })
  ports.approvalPort = approvalPort
  let approvalServiceAvailable = false
  try {
    const approvalService = pickService(ctx, 'approval')
    approvalServiceAvailable = approvalService !== undefined && approvalService !== null && typeof approvalService.request === 'function'
  } catch {
    approvalServiceAvailable = false
  }
  if (!approvalServiceAvailable) {
    log('approval: 宿主 approval 服务未注入/形状不符 → 插件 UI 通道（若可用）或 fail-closed（E_APPROVAL_UNAVAILABLE；不降级为调用方自批）')
  }
  // M1.1（D19）：插件人工决策 UI = 第二人工通道（宿主 approval 可用且策略非 never 时仍优先宿主）。
  // pending 表是内存态（跨重启待办持久化 = M2 二期，D19 不承诺）；/gates 路由注册成功才 ready。
  // **M1.1-fix（2026-11-13 独立复核 P0）**：UI 路由必须通过宿主浏览器会话鉴权
  // （`ctx.connection.requestRejection`：Host/Origin 栅栏 + HMAC 签名浏览器 Cookie / API Peer）——
  // 模型裸 HTTP 自建会话不再能 mint 凭据（见 evidence/m1/M1.1/04-HOST-AUTH-FIX.md）。
  // **M1.1-fix2（2026-11-13 真机）**：`connection` 是宿主**可选**服务，且 Cordis 下**未注入时 `ctx.connection` 不可读**
  // （`ctx.get('connection')` 同样取不到）→ 静态 `inject` 里加 'connection' 是 **required** 语义（无该服务的组合会阻塞装载），
  // 因此用动态 `ctx.inject(['connection'], ...)` 捕获（可选、支持晚挂载；与 webServer 同一模式）。
  // 真机现象：不加动态注入 → 恒 `channel:"disabled"`（fail-closed，安全但功能不可用）。
  // **M1.1-fix3（2026-11-13 真机）**：桌面壳 `protocol.handle('dsh-app')` 的 `forwardWebRequest` 主动删除
  // Origin/Sec-Fetch-Site/Host/Cookie 头并注入壳持有的宿主签名 Cookie，且 `set-cookie` 在
  // `WITHHELD_RESPONSE_HEADERS` → 渲染层拿不到 Set-Cookie → 自有 Cookie 会话必然建立不起来。
  // 因此本层改为无 Cookie 一次性令牌：身份只认宿主签名 Cookie（requestRejection），令牌只做防重放/防跨 gate/防跨站。
  let connectionService = undefined
  let humanUiPortRef = null
  const getConnectionService = () => connectionService ?? pickService(ctx, 'connection')
  const hostAuth = {
    available: () => {
      const connection = getConnectionService()
      return connection !== null && connection !== undefined && typeof connection.requestRejection === 'function'
    },
    reject: (req) => {
      const connection = getConnectionService()
      if (connection === null || connection === undefined || typeof connection.requestRejection !== 'function') return 503
      try {
        return connection.requestRejection(req)
      } catch {
        return 401
      }
    },
  }
  const humanUiPort = createHumanUiPort({ config: cfg, log })
  humanUiPortRef = humanUiPort
  if (typeof ctx?.inject === 'function') {
    try {
      ctx.inject(['connection'], (scoped) => {
        try {
          const connection = (scoped && scoped.connection) || pickService(ctx, 'connection')
          if (connection === undefined || connection === null || typeof connection.requestRejection !== 'function') {
            log('human-ui: connection 注入回调内未取到 requestRejection（形状不符）→ 通道保持禁用（fail-closed）')
            return undefined
          }
          connectionService = connection
          log('human-ui: 宿主浏览器会话鉴权已就绪（ctx.connection.requestRejection 动态注入）')
          // 晚挂载：面板路由已注册但此前因缺鉴权被禁用 → 重新就绪（仍逐请求鉴权，不放开匿名）
          if (humanUiPortRef !== null && typeof humanUiPortRef.setRouteReady === 'function' && humanUiPortRef.ready?.() !== true) {
            humanUiPortRef.setRouteReady(true)
          }
          return undefined
        } catch (error) {
          log(`human-ui: connection 注入处理失败（通道保持禁用，fail-closed）：${error?.message ?? String(error)}`)
          return undefined
        }
      })
    } catch (error) {
      log(`human-ui: ctx.inject(['connection']) 注册失败（回退同步探测）：${error?.message ?? String(error)}`)
    }
  }
  const uiAuth = createUiAuth({ config: cfg, log, hostAuth })
  // M1.1-fix3：身份 = 宿主签名 Cookie（requestRejection）；本层令牌无 Cookie（防重放/防跨 gate/防跨站，兼容 dsh-app 壳 set-cookie 屏蔽）。
  log('human-ui: 身份=宿主签名 Cookie（requestRejection）；本层令牌无 Cookie（一次性，兼容 dsh-app 壳 set-cookie 屏蔽）')
  if (cfg.humanUiEnabled === true && hostAuth.available() !== true) {
    // 注：动态注入可能晚于本次同步检查（Cordis 服务晚挂载）→ 此处只作提示；最终是否就绪由面板路由注册时的
    // hostAuthAvailable() 判定，若届时仍不可用则通道禁用（fail-closed，humanUi=disabled(no-host-auth)）。
    log('human-ui: 宿主 connection 服务当前未就绪（requestRejection 不可用/待注入）→ 若最终不可用则通道禁用（fail-closed）')
  }
  const approvalChannelPort = createChannelApprovalPort({
    hostPort: approvalPort,
    uiPort: humanUiPort,
    // 宿主会话审批策略探测（`approval.overrideOf(session)`；形状不符 → null，不猜）
    getHostApprovalService: () => pickService(ctx, 'approval'),
    log,
  })
  // 工具面/引擎消费组合端口：available()=host||ui；verifyRef 只转发宿主（HB-5 不变）
  ports.approvalPort = approvalChannelPort
  if (typeof ctx?.effect === 'function') {
    ctx.effect(
      () => () => {
        humanUiPort.dispose('plugin-dispose')
      },
      'flow-engine: human-ui pending gates',
    )
  }
  const engineResolver = createEngineResolver({ executor, config: cfg, log, hmr: pickService(ctx, 'hmr') })
  // URE/T-U34（D3/R2）：插件级共享执行槽上下文——flow_* 与 dag_* 共用同一 FIFO 槽位池
  // （同一 maxConcurrentRuns 上限、同一引擎时钟域；不传时 createFlowTools/createDagTools 各自行为不变）。
  // （E2E-FIX-1：本对象的创建已上移到 createSessionExecutor 之前——guard 登记表窄 facade 透传给执行器；
  // 此处仅消费，不再创建。）
  // M1.2/T-4：flow_send 续接需要宿主 subagents.sendMessage + sessionQuery.readSession（装配期传入工具工厂；
  // 工具注册仍自动遍历 definitions，无需改注册循环）。
  const definitions = createFlowTools({
    engineResolver,
    config: cfg,
    log,
    ports,
    subagents: services.subagents,
    sessionQuery: services.sessionQuery,
    shared: sharedSlotContext,
  })
  // URE/T-U34（D4）：dagToolsEnabled（缺省 false）开启时追加 dag 三件套（createDagTools 独立工厂，
  // createFlowTools 返回值仍是 5 件套——既有工具面计数断言不受影响）；同一共享槽位池。
  if (cfg.dagToolsEnabled === true) {
    // URE/T-U28-P（R9）：宿主 ctx.tools.guard 可用 → 注册工具 guard（强制点②的工具面接线；guard 归属索引
    // = 共享槽位上下文的 guardRegistry，与 spawn 钩子同源）。不可用 → 装载不抛、dag_run 入口 fail-closed
    // E_FLOW_CONFIG（createDagTools toolGuardMode='unavailable'）。
    let toolGuardMode = 'unavailable'
    let toolGuardReason = null
    if (typeof services.tools?.guard === 'function') {
      toolGuardMode = 'enforced'
      try {
        const registerToolGuard = () => {
          const dispose = services.tools.guard(
            createToolGuard({
              registry: sharedSlotContext.guardRegistry,
              getEngine: () => sharedSlotContext.engineRef.engine,
              log,
            }),
          )
          return () => {
            try {
              dispose?.()
            } catch (error) {
              log(`dispose of tools.guard failed: ${error?.message ?? String(error)}`)
            }
          }
        }
        if (typeof ctx?.effect === 'function') ctx.effect(registerToolGuard, 'flow-engine: tools.guard')
        else registerToolGuard()
      } catch (error) {
        toolGuardMode = 'unavailable'
        toolGuardReason = `tools.guard 注册失败：${error?.message ?? String(error)}`
        log(`E_FLOW_CONFIG: ${toolGuardReason}`)
      }
    } else {
      toolGuardReason = '宿主未提供 ctx.tools.guard（节点工具白名单无法强制，U-ADR-015 强制点②缺席）'
      log(
        `E_FLOW_CONFIG: ${toolGuardReason}——dag_run 将 fail-closed（flow_* 面行为不变，不注册 guard）`,
      )
    }
    const dagDefinitions = createDagTools({
      engineResolver,
      config: cfg,
      log,
      ports,
      subagents: services.subagents,
      sessionQuery: services.sessionQuery,
      shared: sharedSlotContext,
      toolGuardMode,
      ...(toolGuardMode === 'unavailable' && toolGuardReason !== null ? { toolGuardReason } : {}),
    })
    definitions.push(...dagDefinitions)
    log(
      `dag tools enabled: ${dagDefinitions.length} dag_* tool(s) appended (shared run slots: limit=${cfg.maxConcurrentRuns}, toolGuard=${toolGuardMode})`,
    )
  }

  // URE/T-U36：预编排（keeper 合并）——三件套仅在 orchestration.toolsEnabled===true 时追加；
  // guard 独立于 toolsEnabled：仅当 guard.enabled===true && rules.length>0 时注册，与 dag guard 并存
  // （宿主 ctx.tools.guard 支持多 guard 叠加）；宿主无 guard / 装载失败 → 高声 E_FLOW_CONFIG fail-closed。
  const orchService = {
    config: cfg.orchestration,
    flowConfig: cfg,
    guardState: { hits: [], logErrors: 0, installed: false, installedAt: null },
    engineResolver,
    workingDirectory: services.workingDirectory,
    log,
  }
  if (cfg.orchestration.toolsEnabled === true) {
    const keeperDefinitions = createKeeperTools(orchService)
    definitions.push(...keeperDefinitions)
    log(`orchestration tools enabled: ${keeperDefinitions.length} keeper_* tool(s) appended`)
  }
  let orchGuardStatus = 'off'
  if (isOrchGuardActive(cfg.orchestration)) {
    if (typeof services.tools?.guard !== 'function') {
      const reason = 'orchestration.guard.enabled=true 且规则非空，但宿主未提供 ctx.tools.guard（fail-closed）'
      log(`E_FLOW_CONFIG: ${reason}`)
      throw new Error(`E_FLOW_CONFIG: ${reason}`)
    }
    try {
      const install = () => {
        installGuard(ctx, orchService)
        if (orchService.guardState?.installed !== true) {
          throw new Error(orchService.guardState?.error ?? 'guard install failed')
        }
        const dispose = orchService.guardDispose
        return () => {
          try {
            dispose?.()
          } catch (error) {
            log(`dispose of orchestration guard failed: ${error?.message ?? String(error)}`)
          }
        }
      }
      if (typeof ctx?.effect === 'function') ctx.effect(install, 'flow-engine: orchestration tools.guard')
      else install()
      if (orchService.guardState?.installed !== true) {
        throw new Error(orchService.guardState?.error ?? 'guard install failed')
      }
      orchGuardStatus = `on(${cfg.orchestration.guard.mode}, rules=${cfg.orchestration.guard.rules.length})`
    } catch (error) {
      const reason = `orchestration guard 安装失败：${error instanceof Error ? error.message : String(error)}`
      log(`E_FLOW_CONFIG: ${reason}`)
      throw new Error(`E_FLOW_CONFIG: ${reason}`)
    }
  }

  let registered = 0
  const toolCount = definitions.length
  for (const definition of definitions) {
    try {
      const register = () => {
        const dispose = services.tools.register(definition)
        registered += 1
        return () => {
          try {
            dispose?.()
          } catch (error) {
            log(`dispose of ${definition.name} failed: ${error?.message ?? String(error)}`)
          }
        }
      }
      if (typeof ctx?.effect === 'function') ctx.effect(register, `flow-engine: ${definition.name}`)
      else register()
    } catch (error) {
      log(`register failed for ${definition.name}: ${error?.message ?? String(error)}`)
    }
  }

  // M1/T12（ADR-013 / §18-D8）：只读运行面板的 Host 半边（可选 webServer；失败只 log 不 throw）。
  // M1.1（D19）：同一路由前缀下新增 GET /gates + POST /gates/*/decide（人工决策 UI 通道）。
  let panelState = { registered: false, reason: 'not-attempted' }
  try {
    panelState = registerPanelRoutes({ ctx, config: cfg, log, anchorStore, engineResolver, humanUiPort, uiAuth, hostAuthAvailable: () => hostAuth.available() })
  } catch (error) {
    log(`E_PANEL_ROUTE_FAILED: 面板路由装配失败（不抛出）：${error?.message ?? String(error)}`)
  }

  // M1.1（D19）：两条人工通道都不可用时才是 M1 的 fail-closed（保持可见告警，不静默）。
  if (!approvalServiceAvailable && humanUiPort.ready() !== true) {
    log('approval: 宿主 approval 与插件 UI 通道均不可用 → human_gate 节点 fail-closed（E_APPROVAL_UNAVAILABLE；不降级为调用方自批）')
  }

  log(
    `v0.1.0 registered ${registered}/${toolCount} tools (provider=${cfg.subagentProvider}, engine=${cfg.engine}, ` +
      `dagTools=${cfg.dagToolsEnabled === true ? 'on' : 'off(default)'}, ` +
      `orchTools=${cfg.orchestration.toolsEnabled === true ? 'on' : 'off(default)'}, ` +
      `orchGuard=${orchGuardStatus}, ` +
      `maxNodes=${cfg.maxNodes}, nodeTimeoutMs=${cfg.nodeTimeoutMs}, adoptMaxAgeMs=${cfg.adoptMaxAgeMs}, ` +
      `adopt=${typeof executor.adopt === 'function' ? 'on' : 'off'}, ` +
      `judgeRoute=${cfg.judgeRoute !== undefined ? JSON.stringify(cfg.judgeRoute) : 'default'}, ` +
      `approval=${approvalServiceAvailable ? 'on(host)' : humanUiPort.ready() === true ? 'off(host); ui=on' : 'off(fail-closed)'}, ` +
      `humanUi=${cfg.humanUiEnabled !== true ? 'disabled' : humanUiPort.ready() === true ? 'on' : hostAuth.available() !== true ? 'disabled(no-host-auth)' : 'degraded'}, ` +
      `panel=${cfg.panelEnabled === true ? (panelState?.registered === true ? 'on' : 'degraded') : 'disabled'})`,
  )
}
