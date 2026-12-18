/**
 * permTier 权限档位（M1/T8；docs/04 ADR-012 / §3.12 / §18.10-D15；docs/08 D7/D7b/D15 / FR-8.3）。
 *
 * 唯一职责（ADR-012「落点」）：
 * - **严格闭集**：tier 只认精确 `'safe' | 'relaxed'`（`===`；大小写/空白/truthy/否定式一律拒）；
 * - **单一权威键位**：只认流程 DSL 顶层 `permissions` 一处（`permTier` 等双键位 → 编译期 `E_DSL_INVALID`）；
 * - **流程级=天花板**：`effectiveTier = min(callerTier, declaredTier)`（safe < relaxed，
 *   `min(safe, relaxed) = safe`）；节点级只能收紧/等于，且只有 `judge | human_gate | supervisor` 可覆盖；
 * - **创建时冻结**：`resolvePermissions()` 在 run 创建时一次解析，产出
 *   `{flowTier, effectiveNodes, relaxed, tierVersion:1, callerOrigin, source:{kind, sha256}}`，
 *   写 `run/created.payload.permissions`；运行期**不可变更**（HB-4：无工具/无 supervisor 动作可改 tier）；
 * - **fail-closed**：冻结载荷缺失/损坏（fold 时不可解析）→ 读侧强制 `safe` + `perm/tier-fallback`。
 *
 * 纯函数模块（零 DSH import、零 I/O、不读时钟）；schema/engine/journal 三方共用同一套判定，
 * 禁止第二套口径（docs/04 §4.2 确定性红线 / AGENTS.md §6）。
 */

import { ERROR_CODES, flowError } from './errors.js'
import { cloneJson, isPlainObject } from './util.js'

/** 权限档位闭集（safe < relaxed；`safe` 是缺省）。 */
export const PERM_TIERS = Object.freeze(['safe', 'relaxed'])

/** 档位序（`min(callerTier, declaredTier)` 的数值口径；小 = 更严）。 */
export const PERM_TIER_RANK = Object.freeze({ safe: 0, relaxed: 1 })

/** 冻结载荷版本（ADR-012：`tierVersion:1`）。 */
export const PERM_TIER_VERSION = 1

/**
 * 允许节点级覆盖的受控节点类型闭集（ADR-012 规则 2 / 能力矩阵）：
 * `session/start/end/code/condition/join/loop` 出现 `permissions.nodes` 覆盖 → 编译期
 * `E_DSL_INVALID`（violation `PERM_NODE_TYPE_INVALID`）。
 */
export const PERM_CONTROLLED_NODE_TYPES = Object.freeze(['judge', 'human_gate', 'supervisor'])

/** `callerOrigin` 闭集（ADR-012 留痕事件形状：`user|subagent|unknown`）。 */
export const PERM_CALLER_ORIGINS = Object.freeze(['user', 'subagent', 'unknown'])

/** 流程声明来源 kind 闭集（ADR-012：`inline|file`；`unknown` 仅 fold 兜底投影用）。 */
export const PERM_SOURCE_KINDS = Object.freeze(['inline', 'file', 'unknown'])

/** relaxed.retry.maxMultiplier 缺省（D15：节点 retry 上限 ×2）。 */
export const PERM_DEFAULT_RETRY_MULTIPLIER = 2

/** relaxed.retry.maxMultiplier 上限（ADR-012 DSL：≤2）。 */
export const PERM_MAX_RETRY_MULTIPLIER = 2

/** relaxed.humanGate.minTimeoutMs 下限（ADR-012：不得低于 10_000ms）。 */
export const PERM_MIN_GATE_TIMEOUT_FLOOR_MS = 10_000

/** 流程 DSL 顶层允许的权限键位（其余 `permissions.*` 键 → PERM_UNKNOWN_KEY）。 */
export const PERM_ALLOWED_KEYS = Object.freeze(['tier', 'nodes', 'relaxed'])

/**
 * 双键位/变体检测（ADR-012 规则 2「只认 permissions 一处」）：
 * 顶层出现这些键（含大小写变体，例如 `permTier`/`permissionTier`/`Permissions`）→ 编译期 `PERM_DUAL_KEY`。
 */
const PERM_DUAL_KEY_RE = /^(?:perm[_-]?tier|permission[_-]?tier|permissions[_-]?tier|permissions|flow[_-]?tier|tier)$/i

/** `permissions.relaxed` 允许的子键（supervisor.autoExecute 归 M2，出现即拒）。 */
export const PERM_RELAXED_KEYS = Object.freeze(['humanGate', 'retry'])

/** `permissions.relaxed.humanGate` 允许的子键。 */
export const PERM_RELAXED_HUMAN_GATE_KEYS = Object.freeze(['onTimeout', 'minTimeoutMs'])

/** `permissions.relaxed.retry` 允许的子键。 */
export const PERM_RELAXED_RETRY_KEYS = Object.freeze(['maxMultiplier'])

/** 严格档位判定（精确 `===`；**禁止** lowercase/trim/truthy/否定式 fail-open）。 */
export function isPermTier(value) {
  return value === 'safe' || value === 'relaxed'
}

/**
 * 两档取严：`minTier(a, b)`（safe < relaxed；未知输入 fail-closed 到 safe）。
 * @param {unknown} a
 * @param {unknown} b
 * @returns {'safe' | 'relaxed'}
 */
export function minTier(a, b) {
  const left = isPermTier(a) ? /** @type {'safe'|'relaxed'} */ (a) : 'safe'
  const right = isPermTier(b) ? /** @type {'safe'|'relaxed'} */ (b) : 'safe'
  return PERM_TIER_RANK[left] <= PERM_TIER_RANK[right] ? left : right
}

/**
 * 检测 DSL 顶层的双键位/大小写变体（**只认 `permissions` 一处**）。
 * @param {Record<string, unknown>} raw 原始 DSL
 * @returns {string[]} 违规键名（空数组 = 通过）
 */
export function collectDualPermissionKeys(raw) {
  if (!isPlainObject(raw)) return []
  /** @type {string[]} */
  const found = []
  for (const key of Object.keys(raw)) {
    if (key === 'permissions') continue
    if (PERM_DUAL_KEY_RE.test(key)) found.push(key)
  }
  return found
}

/**
 * 编译期校验 `permissions` DSL（tier / unknown keys / relaxed 子块；节点级覆盖由
 * `validatePermissionNodes()` 在 nodeById 建立后校验）。
 *
 * 失败返回 violations（调用方一次列全并抛 `E_DSL_INVALID`）；**不抛异常**。
 *
 * @param {unknown} rawPermissions 原始 `dsl.permissions`
 * @param {string[]} dualKeys `collectDualPermissionKeys()` 结果
 * @returns {{
 *   ok: boolean,
 *   declared: { tier: 'safe'|'relaxed', nodes?: Record<string, {tier: 'safe'|'relaxed'}>, relaxed?: any },
 *   violations: Array<{ path: string, message: string, code: string, topCode?: string }>,
 *   declaredTier: 'safe'|'relaxed',
 * }}
 */
export function validatePermissionsDsl(rawPermissions, dualKeys = []) {
  /** @type {Array<{ path: string, message: string, code: string, topCode?: string }>} */
  const violations = []
  /** @type {string[]} */
  const dual = Array.isArray(dualKeys) ? dualKeys : []
  for (const key of dual) {
    violations.push({
      path: key,
      message: `检测到双键位/变体 "${key}"：权限档位只认流程 DSL 顶层 "permissions" 一处（ADR-012 规则 2；不接受大小写/别名变体）`,
      code: 'PERM_DUAL_KEY',
      topCode: 'E_DSL_INVALID',
    })
  }

  /** @type {'safe'|'relaxed'} */
  let declaredTier = 'safe'
  if (rawPermissions !== undefined && rawPermissions !== null) {
    if (!isPlainObject(rawPermissions)) {
      violations.push({
        path: 'permissions',
        message: 'permissions 必须是对象 { tier?: "safe" | "relaxed", nodes?: {...}, relaxed?: {...} }',
        code: 'E_PERM_TIER_INVALID',
        topCode: 'E_DSL_INVALID',
      })
      return { ok: false, declared: { tier: declaredTier }, violations, declaredTier }
    }
    const raw = /** @type {Record<string, any>} */ (rawPermissions)
    for (const key of Object.keys(raw)) {
      if (!PERM_ALLOWED_KEYS.includes(key)) {
        violations.push({
          path: `permissions.${key}`,
          message: `未知 permissions 键 "${key}"（只支持：${PERM_ALLOWED_KEYS.join(', ')}；supervisor 自动执行归 M2，M1 不得声明）`,
          code: 'PERM_UNKNOWN_KEY',
          topCode: 'E_DSL_INVALID',
        })
      }
    }
    if (raw.tier !== undefined) {
      if (!isPermTier(raw.tier)) {
        violations.push({
          path: 'permissions.tier',
          message: `permissions.tier 只接受精确 "safe" | "relaxed"（实际 ${JSON.stringify(raw.tier)}；不接受大小写/空白/truthy/否定式变体，ADR-012 规则 2）`,
          code: 'E_PERM_TIER_INVALID',
          topCode: 'E_DSL_INVALID',
        })
      } else {
        declaredTier = /** @type {'safe'|'relaxed'} */ (raw.tier)
      }
    }

    if (raw.relaxed !== undefined && raw.relaxed !== null) {
      // safe 档出现 relaxed 块 → 编译期拒绝（PERM_RELAXED_BLOCK_IN_SAFE；fail-closed，不静默忽略）
      if (declaredTier === 'safe') {
        violations.push({
          path: 'permissions.relaxed',
          message: 'safe 档（含缺省）不得声明 permissions.relaxed：超时自动裁决 / retry×2 属于 relaxed 能力（ADR-012 规则 3②）',
          code: 'PERM_RELAXED_BLOCK_IN_SAFE',
          topCode: 'E_DSL_INVALID',
        })
      }
      const relaxed = raw.relaxed
      if (!isPlainObject(relaxed)) {
        violations.push({
          path: 'permissions.relaxed',
          message: 'permissions.relaxed 必须是对象 { humanGate?: {...}, retry?: {...} }',
          code: 'E_PERM_RELAXED_INVALID',
          topCode: 'E_DSL_INVALID',
        })
      } else {
        for (const key of Object.keys(/** @type {Record<string, any>} */ (relaxed))) {
          if (key === 'supervisor') {
            violations.push({
              path: 'permissions.relaxed.supervisor',
              message: 'supervisor.autoExecute 归 M2：M1 不得声明 supervisor 放宽（relaxed 只支持 humanGate / retry）',
              code: 'PERM_NOT_RELAXABLE',
              topCode: 'E_DSL_INVALID',
            })
          } else if (!PERM_RELAXED_KEYS.includes(key)) {
            violations.push({
              path: `permissions.relaxed.${key}`,
              message: `未知 relaxed 键 "${key}"（只支持：${PERM_RELAXED_KEYS.join(', ')}）`,
              code: 'PERM_UNKNOWN_KEY',
              topCode: 'E_DSL_INVALID',
            })
          }
        }
        validateRelaxedHumanGate(/** @type {Record<string, any>} */ (relaxed).humanGate, violations)
        validateRelaxedRetry(/** @type {Record<string, any>} */ (relaxed).retry, violations)
      }
    }

    // 节点级覆盖形状（仅形状；nodeId/节点类型在 nodeById 建立后校验）
    if (raw.nodes !== undefined && raw.nodes !== null) {
      if (!isPlainObject(raw.nodes)) {
        violations.push({
          path: 'permissions.nodes',
          message: 'permissions.nodes 必须是对象 { <nodeId>: { tier: "safe" | "relaxed" } }',
          code: 'E_PERM_TIER_INVALID',
          topCode: 'E_DSL_INVALID',
        })
      } else {
        for (const [nodeId, override] of Object.entries(/** @type {Record<string, any>} */ (raw.nodes))) {
          if (!isPlainObject(override)) {
            violations.push({
              path: `permissions.nodes.${nodeId}`,
              message: '节点级覆盖必须是对象 { tier: "safe" | "relaxed" }',
              code: 'E_PERM_TIER_INVALID',
              topCode: 'E_DSL_INVALID',
            })
            continue
          }
          for (const key of Object.keys(override)) {
            if (key !== 'tier') {
              violations.push({
                path: `permissions.nodes.${nodeId}.${key}`,
                message: `未知节点级权限键 "${key}"（只支持 tier）`,
                code: 'PERM_UNKNOWN_KEY',
                topCode: 'E_DSL_INVALID',
              })
            }
          }
          if (!isPermTier(override.tier)) {
            violations.push({
              path: `permissions.nodes.${nodeId}.tier`,
              message: `节点级 tier 只接受精确 "safe" | "relaxed"（实际 ${JSON.stringify(override.tier)}）`,
              code: 'E_PERM_TIER_INVALID',
              topCode: 'E_DSL_INVALID',
            })
          }
        }
      }
    }
  }

  const declared = { tier: declaredTier }
  return { ok: violations.length === 0, declared, violations, declaredTier }
}

/**
 * 校验 `permissions.relaxed.humanGate`（onTimeout 闭集；minTimeoutMs ≥ 10_000）。
 * @param {unknown} humanGate
 * @param {Array<{ path: string, message: string, code: string, topCode?: string }>} violations
 */
function validateRelaxedHumanGate(humanGate, violations) {
  if (humanGate === undefined || humanGate === null) return
  if (!isPlainObject(humanGate)) {
    violations.push({
      path: 'permissions.relaxed.humanGate',
      message: 'relaxed.humanGate 必须是对象 { onTimeout?: "fail"|"approve"|"reject"|"default-branch", minTimeoutMs?: number }',
      code: 'E_PERM_RELAXED_INVALID',
      topCode: 'E_DSL_INVALID',
    })
    return
  }
  const raw = /** @type {Record<string, any>} */ (humanGate)
  for (const key of Object.keys(raw)) {
    if (!PERM_RELAXED_HUMAN_GATE_KEYS.includes(key)) {
      violations.push({
        path: `permissions.relaxed.humanGate.${key}`,
        message: `未知 relaxed.humanGate 键 "${key}"（只支持：${PERM_RELAXED_HUMAN_GATE_KEYS.join(', ')}）`,
        code: 'PERM_UNKNOWN_KEY',
        topCode: 'E_DSL_INVALID',
      })
    }
  }
  if (raw.onTimeout !== undefined && !['fail', 'approve', 'reject', 'default-branch'].includes(raw.onTimeout)) {
    violations.push({
      path: 'permissions.relaxed.humanGate.onTimeout',
      message: `relaxed.humanGate.onTimeout 必须是 fail | approve | reject | default-branch（实际 ${JSON.stringify(raw.onTimeout)}）`,
      code: 'E_PERM_RELAXED_INVALID',
      topCode: 'E_DSL_INVALID',
    })
  }
  if (raw.minTimeoutMs !== undefined) {
    if (typeof raw.minTimeoutMs !== 'number' || !Number.isFinite(raw.minTimeoutMs) || !Number.isInteger(raw.minTimeoutMs)) {
      violations.push({
        path: 'permissions.relaxed.humanGate.minTimeoutMs',
        message: 'relaxed.humanGate.minTimeoutMs 必须是整数（毫秒）',
        code: 'E_PERM_RELAXED_INVALID',
        topCode: 'E_DSL_INVALID',
      })
    } else if (raw.minTimeoutMs < PERM_MIN_GATE_TIMEOUT_FLOOR_MS) {
      violations.push({
        path: 'permissions.relaxed.humanGate.minTimeoutMs',
        message: `relaxed.humanGate.minTimeoutMs=${raw.minTimeoutMs} 低于 HB-5 硬下限 ${PERM_MIN_GATE_TIMEOUT_FLOOR_MS}ms（ADR-012 规则 5③）`,
        code: 'E_PERM_RELAXED_INVALID',
        topCode: 'E_DSL_INVALID',
      })
    }
  }
}

/**
 * 校验 `permissions.relaxed.retry`（maxMultiplier 闭集：数值 1..2）。
 * @param {unknown} retry
 * @param {Array<{ path: string, message: string, code: string, topCode?: string }>} violations
 */
function validateRelaxedRetry(retry, violations) {
  if (retry === undefined || retry === null) return
  if (!isPlainObject(retry)) {
    violations.push({
      path: 'permissions.relaxed.retry',
      message: 'relaxed.retry 必须是对象 { maxMultiplier?: 2 }',
      code: 'E_PERM_RELAXED_INVALID',
      topCode: 'E_DSL_INVALID',
    })
    return
  }
  const raw = /** @type {Record<string, any>} */ (retry)
  for (const key of Object.keys(raw)) {
    if (!PERM_RELAXED_RETRY_KEYS.includes(key)) {
      violations.push({
        path: `permissions.relaxed.retry.${key}`,
        message: `未知 relaxed.retry 键 "${key}"（只支持：${PERM_RELAXED_RETRY_KEYS.join(', ')}）`,
        code: 'PERM_UNKNOWN_KEY',
        topCode: 'E_DSL_INVALID',
      })
    }
  }
  if (raw.maxMultiplier !== undefined) {
    if (
      typeof raw.maxMultiplier !== 'number' ||
      !Number.isFinite(raw.maxMultiplier) ||
      raw.maxMultiplier < 1 ||
      raw.maxMultiplier > PERM_MAX_RETRY_MULTIPLIER
    ) {
      violations.push({
        path: 'permissions.relaxed.retry.maxMultiplier',
        message: `relaxed.retry.maxMultiplier 必须是 1..${PERM_MAX_RETRY_MULTIPLIER} 的数值（D15：retry 上限最多 ×2）`,
        code: 'E_PERM_RELAXED_INVALID',
        topCode: 'E_DSL_INVALID',
      })
    }
  }
}

/**
 * 校验节点级覆盖（nodeById 建立后调用）：仅受控类型、目标必须存在；产出规范化 nodes 表
 * （flowTier=safe 时该块恒 safe；节点级只能收紧/等于）。
 *
 * @param {unknown} nodesRaw `permissions.nodes` 原始值
 * @param {Map<string, any>} nodeById
 * @param {'safe'|'relaxed'} declaredTier 流程级声明档（天花板）
 * @param {Array<{ path: string, message: string, code: string, topCode?: string }>} violations
 * @returns {Record<string, { tier: 'safe'|'relaxed' }>}
 */
export function validatePermissionNodes(nodesRaw, nodeById, declaredTier, violations) {
  /** @type {Record<string, { tier: 'safe'|'relaxed' }>} */
  const normalized = {}
  if (nodesRaw === undefined || nodesRaw === null || !isPlainObject(nodesRaw)) return normalized
  for (const [nodeId, override] of Object.entries(/** @type {Record<string, any>} */ (nodesRaw))) {
    const node = nodeById.get(nodeId)
    if (node === undefined) {
      violations.push({
        path: `permissions.nodes.${nodeId}`,
        message: `permissions.nodes 引用了不存在的节点 "${nodeId}"`,
        code: 'PERM_NODE_TYPE_INVALID',
        topCode: 'E_DSL_INVALID',
      })
      continue
    }
    if (!PERM_CONTROLLED_NODE_TYPES.includes(node.type)) {
      violations.push({
        path: `permissions.nodes.${nodeId}`,
        message: `节点 "${nodeId}"（type=${node.type}）不允许节点级权限覆盖：只有 ${PERM_CONTROLLED_NODE_TYPES.join(' | ')} 是受控节点（ADR-012 规则 2）`,
        code: 'PERM_NODE_TYPE_INVALID',
        topCode: 'E_DSL_INVALID',
      })
      continue
    }
    if (!isPlainObject(override) || !isPermTier(override.tier)) continue // 形状违规已由 validatePermissionsDsl 报出
    // 流程级=天花板：safe 档时节点该块恒 safe（min(safe, relaxed)=safe），不视为放宽
    normalized[nodeId] = { tier: minTier(declaredTier, /** @type {'safe'|'relaxed'} */ (override.tier)) }
  }
  return normalized
}

/**
 * 解析并冻结 permissions（run 创建时一次完成；ADR-012 规则 2「创建时冻结」）。
 *
 * `effectiveTier = min(callerTier, declaredTier)`；节点级 `min(nodeTier, flowTier)`；
 * relaxed 策略只在最终 flowTier=relaxed 时生效（ceiling 降到 safe 时**不存**放宽意图）。
 *
 * @param {{
 *   declared?: any,             // 编译后 flow.permissions（{tier, nodes?, relaxed?}）
 *   nodes?: Array<{ id: string, type: string }>,  // 当前流程节点（用于枚举受控节点）
 *   callerTier?: 'safe'|'relaxed'|null,           // 调用方档位上限（未给 = 无 ceiling）
 *   callerOrigin?: 'user'|'subagent'|'unknown',
 *   source?: { kind?: string, sha256?: string },
 * }} input
 * @returns {{
 *   flowTier: 'safe'|'relaxed',
 *   effectiveNodes: Record<string, 'safe'|'relaxed'>,
 *   relaxed: null | { humanGate?: { onTimeout?: string, minTimeoutMs?: number }, retry?: { maxMultiplier?: number } },
 *   tierVersion: number,
 *   callerOrigin: 'user'|'subagent'|'unknown',
 *   source: { kind: 'inline'|'file'|'unknown', sha256?: string },
 * }}
 */
export function resolvePermissions({ declared, nodes, callerTier = null, callerOrigin = 'unknown', source } = {}) {
  if (declared !== undefined && declared !== null && !isPlainObject(declared)) {
    flowError(ERROR_CODES.E_PERM_DENIED, 'permissions 声明必须是对象（运行期不接受非编译期产物；fail-closed）', {
      hb: 'HB-4',
    })
  }
  /** @type {any} */
  const rawDeclared = isPlainObject(declared) ? declared : {}
  // 缺省 safe（ADR-012：tier 缺省 = safe；流程完全未声明 permissions 同样 safe）。
  const declaredTier = rawDeclared.tier === undefined ? 'safe' : isPermTier(rawDeclared.tier) ? /** @type {'safe'|'relaxed'} */ (rawDeclared.tier) : null
  if (declaredTier === null) {
    // 运行期防御：编译产物必须是 safe|relaxed；绕过 compile 的非法声明 fail-closed（HB-4）
    flowError(ERROR_CODES.E_PERM_DENIED, `permissions.tier 非法（${JSON.stringify(rawDeclared.tier)}）：运行期不接受非编译期产物（fail-closed）`, {
      hb: 'HB-4',
      tier: rawDeclared.tier ?? null,
    })
  }
  if (callerTier !== null && callerTier !== undefined && !isPermTier(callerTier)) {
    // HB-4：调用方档位只接受闭集（不允许任意字符串/否定式被当成放宽）
    flowError(ERROR_CODES.E_PERM_DENIED, `callerTier 非法（${JSON.stringify(callerTier)}）：只接受 "safe" | "relaxed"（fail-closed）`, {
      hb: 'HB-4',
      callerTier: callerTier ?? null,
    })
  }
  const origin = PERM_CALLER_ORIGINS.includes(/** @type {any} */ (callerOrigin)) ? callerOrigin : null
  if (origin === null) {
    flowError(ERROR_CODES.E_PERM_DENIED, `callerOrigin 非法（${JSON.stringify(callerOrigin)}）：只接受 ${PERM_CALLER_ORIGINS.join('|')}（fail-closed）`, {
      hb: 'HB-4',
      callerOrigin: callerOrigin ?? null,
    })
  }
  // ADR-012 规则 2（R2b 攻击链④）：origin=subagent 且无法解析父 run（无 callerTier）→ **保守 ceiling=safe**；
  // 用户会话 / unknown（如内核直连测试）无 ceiling。插件侧已按节点会话索引解析；内核侧二道防线。
  const ceiling = isPermTier(callerTier) ? /** @type {'safe'|'relaxed'} */ (callerTier) : origin === 'subagent' ? 'safe' : declaredTier
  const flowTier = minTier(declaredTier, ceiling)

  /** @type {Record<string, 'safe'|'relaxed'>} */
  const effectiveNodes = {}
  const nodeList = Array.isArray(nodes) ? nodes : []
  /** @type {Record<string, any>} */
  const declaredNodes = isPlainObject(rawDeclared.nodes) ? rawDeclared.nodes : {}
  for (const node of nodeList) {
    if (!node || !PERM_CONTROLLED_NODE_TYPES.includes(node.type)) continue
    const override = declaredNodes[node.id]
    const overrideTier = isPlainObject(override) && isPermTier(override.tier) ? /** @type {'safe'|'relaxed'} */ (override.tier) : flowTier
    effectiveNodes[node.id] = minTier(overrideTier, flowTier)
  }
  // 防御：声明里覆盖了非受控/不存在节点 → 运行期 fail-closed（compile 已拒；防手搓 flow 绕过）
  for (const nodeId of Object.keys(declaredNodes)) {
    if (effectiveNodes[nodeId] === undefined) {
      flowError(ERROR_CODES.E_PERM_DENIED, `permissions.nodes 覆盖了非受控/不存在的节点 "${nodeId}"：节点级覆盖只允许 ${PERM_CONTROLLED_NODE_TYPES.join(' | ')}（fail-closed）`, {
        hb: 'HB-4',
        nodeId,
      })
    }
  }

  const relaxed =
    flowTier === 'relaxed' && isPlainObject(rawDeclared.relaxed) ? normalizeRelaxedPolicies(rawDeclared.relaxed) : null
  const sourceKind = PERM_SOURCE_KINDS.includes(/** @type {any} */ (source?.kind)) ? source.kind : 'inline'
  /** @type {{ kind: 'inline'|'file'|'unknown', sha256?: string }} */
  const frozenSource = { kind: sourceKind }
  if (typeof source?.sha256 === 'string' && source.sha256 !== '') frozenSource.sha256 = source.sha256

  return {
    flowTier,
    effectiveNodes,
    relaxed,
    tierVersion: PERM_TIER_VERSION,
    callerOrigin: /** @type {'user'|'subagent'|'unknown'} */ (origin),
    source: frozenSource,
  }
}

/**
 * 规范化 relaxed 策略（只保留受支持的子键/值；编译期已校验，这里只做稳定形状）。
 * @param {Record<string, any>} relaxed
 * @returns {{ humanGate?: { onTimeout?: string, minTimeoutMs?: number }, retry?: { maxMultiplier?: number } }}
 */
function normalizeRelaxedPolicies(relaxed) {
  /** @type {{ humanGate?: { onTimeout?: string, minTimeoutMs?: number }, retry?: { maxMultiplier?: number } }} */
  const out = {}
  if (isPlainObject(relaxed.humanGate)) {
    const humanGate = /** @type {Record<string, any>} */ (relaxed.humanGate)
    /** @type {{ onTimeout?: string, minTimeoutMs?: number }} */
    const normalized = {}
    if (typeof humanGate.onTimeout === 'string') normalized.onTimeout = humanGate.onTimeout
    if (typeof humanGate.minTimeoutMs === 'number') normalized.minTimeoutMs = humanGate.minTimeoutMs
    out.humanGate = normalized
  }
  if (isPlainObject(relaxed.retry)) {
    const retry = /** @type {Record<string, any>} */ (relaxed.retry)
    /** @type {{ maxMultiplier?: number }} */
    const normalized = {}
    if (typeof retry.maxMultiplier === 'number') normalized.maxMultiplier = retry.maxMultiplier
    out.retry = normalized
  }
  return out
}

/**
 * 规范化编译产物 `flow.permissions`（保持既有 flowHash 稳定：只输出声明过的块）：
 * `{ tier, nodes?, relaxed? }`。
 * @param {unknown} rawPermissions
 * @param {'safe'|'relaxed'} declaredTier
 * @returns {{ tier: 'safe'|'relaxed', nodes?: Record<string, {tier: 'safe'|'relaxed'}>, relaxed?: any }}
 */
export function normalizeDeclaredPermissions(rawPermissions, declaredTier) {
  /** @type {{ tier: 'safe'|'relaxed', nodes?: Record<string, {tier: 'safe'|'relaxed'}>, relaxed?: any }} */
  const out = { tier: declaredTier }
  if (!isPlainObject(rawPermissions)) return out
  const raw = /** @type {Record<string, any>} */ (rawPermissions)
  if (isPlainObject(raw.nodes)) {
    /** @type {Record<string, {tier: 'safe'|'relaxed'}>} */
    const nodes = {}
    for (const [nodeId, override] of Object.entries(raw.nodes)) {
      if (!isPlainObject(override) || !isPermTier(override.tier)) continue
      nodes[nodeId] = { tier: /** @type {'safe'|'relaxed'} */ (override.tier) }
    }
    if (Object.keys(nodes).length > 0) out.nodes = nodes
  }
  if (isPlainObject(raw.relaxed)) out.relaxed = normalizeRelaxedPolicies(raw.relaxed)
  return out
}

/**
 * 读侧解析冻结载荷（fold 使用；**纯函数、不写 journal**）。
 *
 * 缺失/损坏 → `{ok:false, reason:'frozen-payload-missing'|'frozen-payload-corrupt', permissions: forcedSafe}`：
 * 读侧强制 `safe` 并暴露 fallback 原因（写路径由引擎记 `perm/tier-fallback`，ADR-012 规则 3③）。
 *
 * @param {unknown} payload `run/created.payload.permissions`
 * @returns {{ ok: boolean, reason: string|null, permissions: {
 *   flowTier: 'safe'|'relaxed',
 *   effectiveNodes: Record<string, 'safe'|'relaxed'>,
 *   relaxed: null | { humanGate?: { onTimeout?: string, minTimeoutMs?: number }, retry?: { maxMultiplier?: number } },
 *   tierVersion: number,
 *   callerOrigin: 'user'|'subagent'|'unknown',
 *   source: { kind: 'inline'|'file'|'unknown', sha256?: string },
 * } }}
 */
export function readFrozenPermissions(payload) {
  if (payload === undefined || payload === null) {
    return { ok: false, reason: 'frozen-payload-missing', permissions: forcedSafePermissions() }
  }
  if (!isPlainObject(payload)) {
    return { ok: false, reason: 'frozen-payload-corrupt', permissions: forcedSafePermissions() }
  }
  const raw = /** @type {Record<string, any>} */ (payload)
  const flowTier = raw.flowTier
  const origin = raw.callerOrigin
  const tierVersion = raw.tierVersion
  const source = raw.source
  const effectiveNodesRaw = raw.effectiveNodes
  const valid =
    isPermTier(flowTier) &&
    tierVersion === PERM_TIER_VERSION &&
    PERM_CALLER_ORIGINS.includes(origin) &&
    isPlainObject(source) &&
    PERM_SOURCE_KINDS.includes(source.kind) &&
    isPlainObject(effectiveNodesRaw) &&
    Object.values(effectiveNodesRaw).every((value) => isPermTier(value)) &&
    (raw.relaxed === null || isPlainObject(raw.relaxed))
  if (!valid) {
    return { ok: false, reason: 'frozen-payload-corrupt', permissions: forcedSafePermissions() }
  }
  /** @type {Record<string, 'safe'|'relaxed'>} */
  const effectiveNodes = {}
  for (const [nodeId, tier] of Object.entries(/** @type {Record<string, any>} */ (effectiveNodesRaw))) {
    effectiveNodes[nodeId] = /** @type {'safe'|'relaxed'} */ (tier)
  }
  return {
    ok: true,
    reason: null,
    permissions: {
      flowTier: /** @type {'safe'|'relaxed'} */ (flowTier),
      effectiveNodes,
      relaxed: raw.relaxed === null ? null : normalizeRelaxedPolicies(/** @type {Record<string, any>} */ (raw.relaxed)),
      tierVersion: PERM_TIER_VERSION,
      callerOrigin: /** @type {'user'|'subagent'|'unknown'} */ (origin),
      source: {
        kind: /** @type {'inline'|'file'|'unknown'} */ (source.kind),
        ...(typeof source.sha256 === 'string' && source.sha256 !== '' ? { sha256: source.sha256 } : {}),
      },
    },
  }
}

/**
 * 强制 safe 的冻结载荷（fail-closed 兜底；fold 缺失/损坏与运行期二道防线共用）。
 * @returns {{
 *   flowTier: 'safe',
 *   effectiveNodes: Record<string, 'safe'|'relaxed'>,
 *   relaxed: null,
 *   tierVersion: number,
 *   callerOrigin: 'unknown',
 *   source: { kind: 'unknown' },
 * }}
 */
export function forcedSafePermissions() {
  return {
    flowTier: 'safe',
    effectiveNodes: {},
    relaxed: null,
    tierVersion: PERM_TIER_VERSION,
    callerOrigin: 'unknown',
    source: { kind: 'unknown' },
  }
}

/**
 * `flow_status` 回显形状（ADR-012：`{flowTier, effectiveNodes, callerOrigin}`；judgeRoute 由工具层补）。
 * @param {any} permissions
 * @returns {{ flowTier: 'safe'|'relaxed', effectiveNodes: Record<string, string>, callerOrigin: string } | null}
 */
export function permissionView(permissions) {
  if (!isPlainObject(permissions)) return null
  return {
    flowTier: isPermTier(permissions.flowTier) ? permissions.flowTier : 'safe',
    effectiveNodes: isPlainObject(permissions.effectiveNodes) ? cloneJson(permissions.effectiveNodes) : {},
    callerOrigin: PERM_CALLER_ORIGINS.includes(permissions.callerOrigin) ? permissions.callerOrigin : 'unknown',
  }
}

/**
 * 节点生效档位（节点级覆盖缺省回退流程级）。
 * @param {any} permissions 冻结载荷
 * @param {string} nodeId
 * @returns {'safe'|'relaxed'}
 */
export function nodeTierOf(permissions, nodeId) {
  const nodes = isPlainObject(permissions?.effectiveNodes) ? permissions.effectiveNodes : {}
  const tier = nodes[nodeId]
  if (isPermTier(tier)) return tier
  return isPermTier(permissions?.flowTier) ? permissions.flowTier : 'safe'
}

/**
 * D15 relaxed 差异②：节点 retry 上限 ×2（仅节点生效档位=relaxed；仍受 maxRetriesTotal/
 * maxNodeExecutions/宿主预算硬帽——预算检查在引擎侧独立执行，不随档位放开）。
 *
 * @param {{ declaredMax?: unknown, nodeTier?: string, relaxed?: any }} input
 * @returns {number} 生效的 retry.max（非负整数；未声明 = 0）
 */
export function effectiveRetryMax({ declaredMax, nodeTier, relaxed } = {}) {
  const base = Number.isInteger(declaredMax) && /** @type {number} */ (declaredMax) > 0 ? /** @type {number} */ (declaredMax) : 0
  if (base === 0 || nodeTier !== 'relaxed') return base
  const multiplierRaw = relaxed?.retry?.maxMultiplier
  const multiplier =
    typeof multiplierRaw === 'number' && Number.isFinite(multiplierRaw) && multiplierRaw >= 1 && multiplierRaw <= PERM_MAX_RETRY_MULTIPLIER
      ? multiplierRaw
      : PERM_DEFAULT_RETRY_MULTIPLIER
  return Math.trunc(base * multiplier)
}

/**
 * HB-5 `policy_auto` 的 timeoutMs 下限（插件下限缺省 60_000，可被 `relaxed.humanGate.minTimeoutMs`
 * 下调但**恒 ≥ 10_000**；ADR-012 规则 5③）。
 * @param {any} permissions 冻结载荷（或 null）
 * @returns {number}
 */
export function policyAutoTimeoutFloor(permissions) {
  const declared = permissions?.relaxed?.humanGate?.minTimeoutMs
  const floor = typeof declared === 'number' && Number.isFinite(declared) ? declared : 60_000
  return Math.max(PERM_MIN_GATE_TIMEOUT_FLOOR_MS, floor)
}

/**
 * HB-4：运行期不存在改 tier 通道——resume 侧一旦收到任何档位/权限覆盖参数 → `E_PERM_DENIED`。
 * （run 创建侧只接受 `callerTier`/`callerOrigin` 两个受控入口；resume 只读冻结载荷。）
 *
 * @param {Record<string, any>} options resume 选项
 * @returns {void}
 */
export function assertNoRuntimeTierOverride(options = {}) {
  const forbidden = ['tier', 'permissions', 'permTier', 'callerTier', 'callerOrigin', 'effectiveTier']
  for (const key of forbidden) {
    if (options[key] !== undefined) {
      flowError(ERROR_CODES.E_PERM_DENIED, `运行期不接受档位覆盖参数 "${key}"：permTier 在 run 创建时冻结、运行期不可变更（HB-4）`, {
        hb: 'HB-4',
        key,
      })
    }
  }
}

export default {
  PERM_TIERS,
  PERM_TIER_RANK,
  PERM_TIER_VERSION,
  PERM_CONTROLLED_NODE_TYPES,
  PERM_CALLER_ORIGINS,
  isPermTier,
  minTier,
  collectDualPermissionKeys,
  validatePermissionsDsl,
  validatePermissionNodes,
  normalizeDeclaredPermissions,
  resolvePermissions,
  readFrozenPermissions,
  forcedSafePermissions,
  permissionView,
  nodeTierOf,
  effectiveRetryMax,
  policyAutoTimeoutFloor,
  assertNoRuntimeTierOverride,
}
