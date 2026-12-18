/**
 * T-U36：预编排（原独立插件 orch-keeper 的 compose / playbook / guard）配置解析。
 *
 * 配置挂在 flow-engine 插件 config 的 `orchestration` 嵌套段下（顶层 storageDir 仍是流程存储根）。
 * 校验口径：装载期 fail-closed，非法正则 / 越界数字 / 未知 guard mode 一律抛 `E_CONFIG_INVALID`。
 * 产物 `Object.freeze`（只读），派生目录 `playbookDir` / `composedDir` / `guardLogPath` 不可另行配置。
 *
 * @module lib/orch-config
 */
import os from 'node:os'
import path from 'node:path'

/** compose 支持的 pattern（playbook 走单独分支）。 */
export const PATTERNS = Object.freeze(['three-step', 'critic', 'fanout'])
export const GUARD_MODES = Object.freeze(['dry-run', 'enforce'])
export const RULE_ID_RE = /^[A-Za-z0-9._-]{1,48}$/

function isPlainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function isNonEmptyString(value) {
  return typeof value === 'string' && value.trim() !== ''
}

function configError(message) {
  return new Error(`E_CONFIG_INVALID: ${message}`)
}

/** 默认 keeper 数据根：<DSH_PROFILE_DIR>/orch-keeper-data，否则 ~/.dsh/profiles/<profile>/orch-keeper-data。 */
export function defaultStorageDir() {
  const profileDir = process.env.DSH_PROFILE_DIR
  if (isNonEmptyString(profileDir)) return path.join(profileDir, 'orch-keeper-data')
  const profile = isNonEmptyString(process.env.DSH_PROFILE) ? process.env.DSH_PROFILE : 'desktop'
  return path.join(os.homedir(), '.dsh', 'profiles', profile, 'orch-keeper-data')
}

function parseRule(raw, index) {
  const base = `orchestration.guard.rules[${index}]`
  if (!isPlainObject(raw)) throw configError(`${base} must be an object`)
  const id = isNonEmptyString(raw.id) ? raw.id.trim() : `rule-${index + 1}`
  if (!RULE_ID_RE.test(id)) throw configError(`${base}.id "${id}" must match ${RULE_ID_RE}`)
  // 任务书规则形状：{id, tool|tools, argsRegex, reason, enabled}。兼容旧 keeper 的 tool（字符串或数组），
  // 同时接受新写法 tools；两者都给时以 tools 为准。
  const rawTools = raw.tools !== undefined ? raw.tools : (raw.tool ?? '*')
  const tools = Array.isArray(rawTools) ? rawTools : [rawTools]
  if (tools.length === 0 || tools.some((tool) => !isNonEmptyString(tool))) {
    throw configError(`${base}.tool|tools must be a tool name or an array of tool names`)
  }
  if (!isNonEmptyString(raw.argsRegex)) {
    throw configError(`${base}.argsRegex is required (matched against JSON.stringify(arguments))`)
  }
  let regex
  try {
    regex = new RegExp(raw.argsRegex)
  } catch (error) {
    throw configError(`${base}.argsRegex is not a valid RegExp: ${error?.message ?? String(error)}`)
  }
  const reason = isNonEmptyString(raw.reason) ? raw.reason.trim() : `keeper guard rule ${id}`
  const enabled = raw.enabled !== false
  return Object.freeze({
    id,
    tools: Object.freeze(tools.map((tool) => tool.trim())),
    source: raw.argsRegex,
    regex,
    reason,
    enabled,
  })
}

function parseGuard(raw) {
  if (raw === undefined || raw === null) {
    return Object.freeze({ enabled: false, mode: 'dry-run', rules: Object.freeze([]) })
  }
  if (!isPlainObject(raw)) throw configError('orchestration.guard must be an object')
  if (raw.enabled !== undefined && typeof raw.enabled !== 'boolean') {
    throw configError('orchestration.guard.enabled must be a boolean')
  }
  const mode = raw.mode ?? 'dry-run'
  if (typeof mode !== 'string' || !GUARD_MODES.includes(mode)) {
    throw configError(`orchestration.guard.mode must be "dry-run" or "enforce" (got ${JSON.stringify(mode)})`)
  }
  if (raw.rules !== undefined && !Array.isArray(raw.rules)) {
    throw configError('orchestration.guard.rules must be an array')
  }
  const rules = Array.isArray(raw.rules) ? raw.rules : []
  return Object.freeze({
    enabled: raw.enabled === true,
    mode,
    rules: Object.freeze(rules.map((rule, index) => parseRule(rule, index))),
  })
}

function parseMaxNodes(raw) {
  if (raw === undefined || raw === null) return 12
  if (!Number.isInteger(raw) || raw < 1 || raw > 64) {
    throw configError('orchestration.maxNodes must be an integer in [1, 64]')
  }
  return raw
}

function parseBoundedMs(raw, key, fallback, cap) {
  if (raw === undefined || raw === null) return fallback
  if (!Number.isInteger(raw) || raw < 1000 || raw > cap) {
    throw configError(`orchestration.${key} must be an integer in [1000, ${cap}]`)
  }
  return raw
}

/**
 * 解析 `config.orchestration`（缺省全字段）。抛 `E_CONFIG_INVALID: ...`。
 * @param {unknown} raw
 */
export function parseOrchestration(raw) {
  if (raw === undefined || raw === null) raw = {}
  if (!isPlainObject(raw)) throw configError('orchestration must be an object')
  if (raw.toolsEnabled !== undefined && typeof raw.toolsEnabled !== 'boolean') {
    throw configError('orchestration.toolsEnabled must be a boolean')
  }
  if (raw.storageDir !== undefined && raw.storageDir !== null && typeof raw.storageDir !== 'string') {
    throw configError('orchestration.storageDir must be a string path')
  }
  if (raw.flowDataDir !== undefined && raw.flowDataDir !== null && typeof raw.flowDataDir !== 'string') {
    throw configError('orchestration.flowDataDir must be a string path')
  }
  const storageDir = isNonEmptyString(raw.storageDir) ? path.resolve(raw.storageDir) : defaultStorageDir()
  const flowDataDir = isNonEmptyString(raw.flowDataDir) ? path.resolve(raw.flowDataDir) : null
  return Object.freeze({
    toolsEnabled: raw.toolsEnabled === true,
    storageDir,
    playbookDir: path.join(storageDir, 'playbooks'),
    composedDir: path.join(storageDir, 'composed'),
    guardLogPath: path.join(storageDir, 'guard.log.jsonl'),
    flowDataDir,
    maxNodes: parseMaxNodes(raw.maxNodes),
    maxRunMs: parseBoundedMs(raw.maxRunMs, 'maxRunMs', 600_000, 14_400_000),
    nodeTimeoutMs: parseBoundedMs(raw.nodeTimeoutMs, 'nodeTimeoutMs', 180_000, 1_200_000),
    guard: parseGuard(raw.guard),
  })
}

/** guard 是否应注册：enabled===true 且规则非空（独立于 toolsEnabled）。 */
export function isOrchGuardActive(orchConfig) {
  return orchConfig?.guard?.enabled === true && Array.isArray(orchConfig.guard.rules) && orchConfig.guard.rules.length > 0
}
