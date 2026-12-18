/**
 * T-U36：预编排 guard（原 orch-keeper 的 guard 迁入 flow-engine）。
 *
 * 工具层硬约束：模型决定调用工具之后、工具体执行之前介入。dry-run 只记日志放行；
 * enforce 直接拒绝（`{reason, info}`，模型无法绕过）。日志写 `<guardLogPath>`（JSONL），
 * 命中凭据类参数做掩码；日志写入失败只累计 `logErrors`，绝不打断工具管线。
 *
 * 注册：`installGuard(ctx, service)` 调用 `ctx.tools.guard(makeGuard(service))`，
 * 与 dag guard 并存（宿主多 guard 叠加，先拒者生效）；卸载经 Plugin 装配层 `ctx.effect`。
 *
 * @module lib/orch-guard
 */
import fs from 'node:fs'
import path from 'node:path'

/** 凭据类参数名（命中掩码为 '***'，不落明文）。 */
const SECRET_KEY_RE = /(token|secret|password|passwd|api[-_]?key|authorization|cookie)/i
const MAX_HITS = 100
const MAX_ARGS = 600
const MAX_DEPTH = 4

function maskValue(value, depth) {
  if (depth > MAX_DEPTH) return '[…]'
  if (Array.isArray(value)) return value.map((entry) => maskValue(entry, depth + 1))
  if (value !== null && typeof value === 'object') {
    const out = {}
    for (const [key, entry] of Object.entries(value)) {
      out[key] = SECRET_KEY_RE.test(key) ? '***' : maskValue(entry, depth + 1)
    }
    return out
  }
  return value
}

/** 把工具 arguments 变为可落日志的脱敏结构（深 > 4 截断，凭据键掩码）。 */
export function previewValue(value, depth = 0) {
  return maskValue(value, depth)
}

/** 截断文本（超长加省略号）。 */
export function truncate(text, max) {
  return text.length <= max ? text : `${text.slice(0, max)}…`
}

/** 工具 arguments → 正则匹配用文本（JSON.stringify，失败回退 String）。 */
export function argsTextOf(execution) {
  try {
    return JSON.stringify(execution?.arguments ?? {})
  } catch {
    return String(execution?.arguments)
  }
}

/** 生成 guard 判定函数（同步、零外部 I/O；日志写失败只计数）。 */
export function makeGuard(service) {
  const config = service.config
  return function guard(execution) {
    const guardConfig = config?.guard
    if (!guardConfig || guardConfig.enabled !== true) return undefined
    const argsText = argsTextOf(execution)
    for (const rule of guardConfig.rules ?? []) {
      if (!rule.enabled) continue
      if (!rule.tools.includes('*') && !rule.tools.includes(execution?.name)) continue
      if (!rule.regex.test(argsText)) continue
      const masked = (() => {
        try {
          return JSON.stringify(previewValue(execution?.arguments ?? {}))
        } catch {
          return String(execution?.arguments)
        }
      })()
      const record = {
        ts: new Date().toISOString(),
        rule: rule.id,
        tool: execution?.name ?? null,
        callId: execution?.callId ?? null,
        rootCallId: execution?.rootCallId ?? null,
        agent: execution?.agent?.id ?? null,
        mode: guardConfig.mode,
        args: truncate(masked, MAX_ARGS),
      }
      const state = service.guardState
      if (state && Array.isArray(state.hits)) {
        state.hits.push(record)
        if (state.hits.length > MAX_HITS) state.hits.splice(0, state.hits.length - MAX_HITS)
      }
      try {
        fs.mkdirSync(path.dirname(config.guardLogPath), { recursive: true })
        fs.appendFileSync(config.guardLogPath, `${JSON.stringify(record)}\n`, 'utf8')
      } catch {
        if (state) state.logErrors = (state.logErrors ?? 0) + 1
      }
      if (guardConfig.mode === 'enforce') {
        return {
          reason: `[orch-keeper] ${rule.id}: ${rule.reason}`,
          info: { rule: rule.id, tool: execution?.name ?? null, mode: guardConfig.mode },
        }
      }
      return undefined
    }
    return undefined
  }
}

/**
 * 注册 guard（经宿主 `ctx.tools.guard`）。缺省 guard 状态字段已由调用方建立；
 * 安装失败登记 `installed=false` + `error`（不抛，由装配层策略决定是否 fail-closed）。
 */
export function installGuard(ctx, service) {
  service.guardState = { hits: [], logErrors: 0, installed: false, installedAt: null }
  try {
    if (typeof ctx?.tools?.guard !== 'function') {
      service.guardState.installed = false
      service.guardState.error = 'ctx.tools.guard is not available'
      ctx?.logger?.warn?.('[orch-keeper] guard install failed: ctx.tools.guard is not available')
      return
    }
    const dispose = ctx.tools.guard(makeGuard(service))
    service.guardDispose = typeof dispose === 'function' ? dispose : null
    service.guardState.installed = true
    service.guardState.installedAt = new Date().toISOString()
  } catch (error) {
    service.guardState.installed = false
    service.guardState.error = error instanceof Error ? error.message : String(error)
    ctx?.logger?.warn?.(`[orch-keeper] guard install failed: ${service.guardState.error}`)
  }
}

/** 读 guard 日志（最近 limit 条；limit 钳在 1..100；坏行忽略）。 */
export function readGuardLog(config, limit = 20) {
  let entries = []
  let raw
  try {
    raw = fs.readFileSync(config.guardLogPath, 'utf8')
  } catch {
    return { entries: [], path: config.guardLogPath, total: 0 }
  }
  for (const line of raw.split(/\r?\n/)) {
    const trimmed = line.trim()
    if (trimmed === '') continue
    try {
      const parsed = JSON.parse(trimmed)
      if (parsed !== null && typeof parsed === 'object') entries.push(parsed)
    } catch {
      /* 坏行（含尾行截断）忽略 */
    }
  }
  const size = Math.max(1, Math.min(Number.isInteger(limit) ? limit : 20, 100))
  return { entries: entries.slice(-size), path: config.guardLogPath, total: entries.length }
}
