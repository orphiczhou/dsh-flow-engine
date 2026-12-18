/**
 * URE 作用域算术（T-U16 / K-4；T-U09 / K-5 增：剩余深度校验 API + 并发高水位）——纯函数、零副作用、零时钟直读。
 *
 * 口径（冻结件）：
 *   - `docs/16` U-R04a / U-R04b；`docs/18` §3（requiredSessionDepth）、§4（衰减公式、暂停语义 U-ADR-017、子层共享根计数器）；
 *     `docs/20` AI-6 / AI-6b / AI-7a / AI-7b / AI-8。
 *
 * 模型：一个作用域（scope）= 某条路径（根 `/` 或子计划）在某一时刻的预算视图。
 *   available（可划拨） = limit − spent − allotted
 *     · limit     本路径生效上限（根 = HB-7 五键；子 = min(申请, 划拨)）
 *     · spent     本路径已消耗（节点数 / 重试数 / 墙钟）
 *     · allotted  已划拨给子计划、尚未归还的额度
 *   child.budget = min( floor(P × share), P − reserve_floor − A )     P = limit − spent（划拨时刻），A = 已划拨
 *   Σ 兄弟划拨 ≤ P − reserve_floor（含等号合法）
 *   【E2E-FIX-4 / 2026-12-15 / 用户裁决 docs/22 §5 K-27 (a)】maxNodes 例外：声明式子计划
 *   携带 declaredNodes（= 声明节点数）时，maxNodes 划拨 = declaredNodes（不乘 share、不扣
 *   reserve_floor 与已划拨、不做 granted≤0 拒绝；P≤0 拒绝保留）——编译期已保证根流程 + 嵌套
 *   子计划节点总数 ≤ maxNodes，故按声明定额总量必够；share 与预留下限只继续作用于墙钟
 *   （maxWallClockMs）。maxRetriesTotal 划拨值维持旧公式（不在子帧内强制，K-26 另案）。
 *   申请制：effective = min(申请, 划拨)；申请 > P → 拒绝（E_SCOPE_EXHAUSTED，不静默钳制）
 *   错误码分判：depth + 1 > 上限 → E_SCOPE_DEPTH；available ≤ 0 / 超额申请 / Σ 超额 → E_SCOPE_EXHAUSTED
 *
 * engineFace 隔离：本模块只被 `dag` 面调用（T-U04 / T-U08 / T-U09 / T-U31 接线）；`flow` 面不经过这里。
 * 不变量：所有函数都不修改入参（返回新对象）；`now` 一律由调用方注入。
 */
import { ERROR_CODES, FlowError, flowError } from './errors.js'

/** 可按 share 划拨的预算键（按根 run 总量计——`docs/08` HB-7 注记）。 */
export const DIVISIBLE_BUDGET_KEYS = Object.freeze(['maxNodes', 'maxWallClockMs', 'maxRetriesTotal'])
/** 只做上限钳制（子 ≤ 父生效值）、不按 share 缩放的预算键。 */
export const CLAMPED_BUDGET_KEYS = Object.freeze(['maxConcurrency', 'maxLoopIterations', 'maxNodeExecutions', 'defaultNodeTimeoutMs'])
/** 参与作用域算术的全部预算键。 */
export const SCOPE_BUDGET_KEYS = Object.freeze([...DIVISIBLE_BUDGET_KEYS, ...CLAMPED_BUDGET_KEYS])

/** 预留下限比例：reserve_floor = limit × 20%（`18` §4 初值）。 */
export const DEFAULT_RESERVE_RATIO = 0.2
/** 默认递归深度上限（U-D05：默认 3，硬帽 5）。 */
export const DEFAULT_DEPTH_LIMIT = 3
/** 宿主会话深度硬帽（profile `subagent.maxDepth = 5`；`18` §5）。 */
export const HOST_MAX_SESSION_DEPTH = 5
/** 无进展阈值（`20` AI-6b：连续 N = 3）。 */
export const DEFAULT_NO_PROGRESS_LIMIT = 3

/** 根路径。 */
export const ROOT_PATH = '/'

/**
 * 是否正整数。
 * @param {unknown} value
 * @returns {boolean}
 */
function isPositiveInt(value) {
  return Number.isInteger(value) && value > 0
}

/**
 * 是否非负有限数。
 * @param {unknown} value
 * @returns {boolean}
 */
function isNonNegativeNumber(value) {
  return typeof value === 'number' && Number.isFinite(value) && value >= 0
}

/**
 * 是否普通对象（非数组、非 null）。
 * @param {unknown} value
 * @returns {boolean}
 */
function isPlainObject(value) {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

/**
 * 子路径拼接：`/` + `planId` → `/planId`；`/a` + `b` → `/a/b`。
 * planId 只允许 `[A-Za-z0-9_-]+`（路径由引擎派生——UB-14；此处只是形状守卫）。
 * @param {string} parentPath
 * @param {string} planId
 * @returns {string}
 */
export function childPath(parentPath, planId) {
  if (typeof planId !== 'string' || !/^[A-Za-z0-9_-]+$/.test(planId)) {
    flowError(ERROR_CODES.E_FLOW_CONFIG, `子计划 id 非法：${JSON.stringify(planId)}（只允许字母、数字、下划线、连字符）`, { planId })
  }
  return parentPath === ROOT_PATH ? `${ROOT_PATH}${planId}` : `${parentPath}/${planId}`
}

/**
 * 规范化并校验一份预算（根 limit 或子计划申请）。
 * 未知键 → E_FLOW_CONFIG；值非正整数 → E_FLOW_BUDGET_INVALID。
 * @param {Record<string, unknown>} limits
 * @param {ReadonlyArray<string>} allowedKeys
 * @param {string} label
 * @returns {Record<string, number>}
 */
export function normalizeBudget(limits, allowedKeys, label = 'limits') {
  if (!isPlainObject(limits)) {
    flowError(ERROR_CODES.E_FLOW_BUDGET_INVALID, `${label} 必须是对象（收到 ${limits === null ? 'null' : typeof limits}）`, { limits })
  }
  /** @type {Record<string, number>} */
  const out = {}
  for (const [key, value] of Object.entries(limits)) {
    if (!allowedKeys.includes(key)) {
      flowError(ERROR_CODES.E_FLOW_CONFIG, `${label} 含未知键 "${key}"（支持：${allowedKeys.join(', ')}）`, { key })
    }
    if (!isPositiveInt(value)) {
      flowError(ERROR_CODES.E_FLOW_BUDGET_INVALID, `${label}.${key} 必须是正整数（收到 ${JSON.stringify(value)}）`, { key, value })
    }
    out[key] = value
  }
  return out
}

/**
 * 全零消耗视图。
 * @returns {Record<string, number>}
 */
function zeros() {
  return Object.fromEntries(SCOPE_BUDGET_KEYS.map((key) => [key, 0]))
}

/**
 * 建根作用域。
 * @param {{
 *   limits: Record<string, number>,
 *   now: number,
 *   grants?: string[],
 *   depthLimit?: number,
 *   maxSessionDepth?: number,
 *   reserveRatio?: number,
 *   noProgressLimit?: number,
 * }} input
 * @returns {Scope}
 */
export function createRootScope(input) {
  if (!isPlainObject(input)) flowError(ERROR_CODES.E_FLOW_CONFIG, 'createRootScope 需要对象参数')
  const limit = normalizeBudget(input.limits, SCOPE_BUDGET_KEYS, '根预算 limits')
  for (const key of DIVISIBLE_BUDGET_KEYS) {
    if (!(key in limit)) flowError(ERROR_CODES.E_FLOW_BUDGET_INVALID, `根预算缺少可划拨键 "${key}"`, { key })
  }
  if (!isNonNegativeNumber(input.now)) flowError(ERROR_CODES.E_FLOW_CONFIG, `now 必须是非负有限数（收到 ${JSON.stringify(input.now)}）`)
  const depthLimit = input.depthLimit ?? DEFAULT_DEPTH_LIMIT
  if (!isPositiveInt(depthLimit)) flowError(ERROR_CODES.E_FLOW_CONFIG, `depthLimit 必须是正整数（收到 ${JSON.stringify(depthLimit)}）`)
  const maxSessionDepth = input.maxSessionDepth ?? HOST_MAX_SESSION_DEPTH
  // T-U09：0 合法 = 调用方会话已在宿主深度顶（没有任何子会话层可用 → 根深度校验必拒 E_SCOPE_DEPTH）。
  if (!Number.isInteger(maxSessionDepth) || /** @type {number} */ (maxSessionDepth) < 0) {
    flowError(ERROR_CODES.E_FLOW_CONFIG, `maxSessionDepth 必须是非负整数（收到 ${JSON.stringify(input.maxSessionDepth)}）`)
  }
  const reserveRatio = input.reserveRatio ?? DEFAULT_RESERVE_RATIO
  if (typeof reserveRatio !== 'number' || !(reserveRatio >= 0 && reserveRatio < 1)) {
    flowError(ERROR_CODES.E_FLOW_CONFIG, `reserveRatio 必须在 [0, 1)（收到 ${JSON.stringify(reserveRatio)}）`)
  }
  const grants = normalizeGrants(input.grants ?? [])
  const noProgressLimit = input.noProgressLimit ?? DEFAULT_NO_PROGRESS_LIMIT
  if (!isPositiveInt(noProgressLimit)) flowError(ERROR_CODES.E_FLOW_CONFIG, `noProgressLimit 必须是正整数`)
  return {
    path: ROOT_PATH,
    depth: 0,
    limit,
    spent: zeros(),
    allotted: zeros(),
    grants,
    deadline: input.now + limit.maxWallClockMs,
    depthLimit,
    maxSessionDepth,
    reserveRatio,
    noProgressLimit,
    parentAvailable: null,
  }
}

/**
 * 规范化 grants：字符串数组、去重、排序（与顺序无关）、禁通配。
 * @param {unknown} grants
 * @returns {string[]}
 */
export function normalizeGrants(grants) {
  if (!Array.isArray(grants)) flowError(ERROR_CODES.E_FLOW_CONFIG, `grants 必须是字符串数组（收到 ${JSON.stringify(grants)}）`)
  for (const grant of grants) {
    if (typeof grant !== 'string' || grant.length === 0 || grant === '*' || /[*?]/.test(grant)) {
      flowError(ERROR_CODES.E_FLOW_CONFIG, `grant 非法：${JSON.stringify(grant)}（闭集、无通配）`, { grant })
    }
  }
  return [...new Set(grants)].sort()
}

/**
 * 划拨时刻的父剩余：P = limit − spent（不含已划拨——已划拨在 Σ 校验里单独计）。
 * @param {Scope} scope
 * @param {string} key
 * @returns {number}
 */
export function budgetAvailable(scope, key) {
  return scope.limit[key] - scope.spent[key]
}

/**
 * 预留下限：reserve_floor = floor(limit × reserveRatio)。
 * @param {Scope} scope
 * @param {string} key
 * @returns {number}
 */
export function reserveFloor(scope, key) {
  return Math.floor(scope.limit[key] * scope.reserveRatio)
}

/**
 * 为一个子计划划拨额度并派生子作用域（纯函数：不修改 parent，返回更新后的 parent 视图）。
 *
 * @param {Scope} parent
 * @param {{
 *   planId: string,
 *   now: number,
 *   share?: number,            // 缺省 1（独子）；多子由调用方按声明均分
 *   declaredNodes?: number,    // E2E-FIX-4：声明式子计划的声明节点数；正整数，非法 E_FLOW_CONFIG。
 *                              // 在场时对 maxNodes 这一个键 granted = declaredNodes（不乘 share、不扣
 *                              // reserve_floor 与已划拨、不做 granted≤0 拒绝；P≤0 拒绝保留）；
 *                              // 其它键算法不变；缺场时本函数行为逐字不变（flow 面与既有调用方零变化）。
 *   limits?: Record<string, number>,   // 申请；缺省取划拨值
 *   grants?: string[],
 *   timeoutMs?: number,        // 缺省 = 父生效 defaultNodeTimeoutMs 或父剩余墙钟
 *   requiredSessionDepth?: number,   // 子图所需会话层数（requiredSessionDepth 的结果）；缺省 1
 *   defaultedShare?: boolean,        // E2E-FIX-6 · B（2026-12-15，复核 P1-2）：该子计划 share 走缺省公式
 *                              //（编译产物带 shareDefaulted）。为 true 时对 maxWallClockMs 这一个键启用
 *                              // 「剩余头寸均分」活账（下两入参必传，缺/非法 E_FLOW_CONFIG）；缺省 false
 *                              //（不传三入参 = 行为与本改动前逐字一致）。
 *   remainingToOpen?: number,  // 尚未打开的兄弟子计划数（含自身；正整数 ≥1）
 *   runningAllottedWallMs?: number,  // 运行中（已开未收口）兄弟「尚未用完的墙钟划拨」之和（≥0）
 * }} request
 * @returns {{ child: Scope, parent: Scope, snapshot: Record<string, unknown> }}
 */
export function allot(parent, request) {
  if (!isPlainObject(parent) || !isPlainObject(request)) flowError(ERROR_CODES.E_FLOW_CONFIG, 'allot 需要对象参数')
  if (!isNonNegativeNumber(request.now)) flowError(ERROR_CODES.E_FLOW_CONFIG, `now 必须是非负有限数`)
  // E2E-FIX-4（2026-12-15，用户裁决 docs/22 §5 K-27 (a)）：declaredNodes 形状守卫——正整数。
  const declaredNodes = request.declaredNodes
  if (declaredNodes !== undefined && !isPositiveInt(declaredNodes)) {
    flowError(ERROR_CODES.E_FLOW_CONFIG, `declaredNodes 必须是正整数（收到 ${JSON.stringify(declaredNodes)}）`, { declaredNodes })
  }
  // E2E-FIX-6 · B：活账路径（defaultedShare）三入参守卫——fail-closed，防 NaN 渗进 limit。
  const defaultedShare = request.defaultedShare === true
  const remainingToOpen = request.remainingToOpen
  const runningAllottedWallMs = request.runningAllottedWallMs
  if (defaultedShare) {
    if (!isPositiveInt(remainingToOpen)) {
      flowError(
        ERROR_CODES.E_FLOW_CONFIG,
        `remainingToOpen 必须是正整数（defaultedShare 活账路径必传；收到 ${JSON.stringify(remainingToOpen)}）`,
        { remainingToOpen },
      )
    }
    if (!isNonNegativeNumber(runningAllottedWallMs)) {
      flowError(
        ERROR_CODES.E_FLOW_CONFIG,
        `runningAllottedWallMs 必须是非负有限数（defaultedShare 活账路径必传；收到 ${JSON.stringify(runningAllottedWallMs)}）`,
        { runningAllottedWallMs },
      )
    }
  }
  const share = request.share ?? 1
  if (typeof share !== 'number' || !(share > 0 && share <= 1)) {
    flowError(ERROR_CODES.E_FLOW_CONFIG, `share 必须在 (0, 1]（收到 ${JSON.stringify(share)}）`)
  }
  const childDepth = parent.depth + 1
  // —— 深度：先判（E_SCOPE_DEPTH 与预算错误码分判——`20` AI-6）——
  if (childDepth > parent.depthLimit) {
    flowError(ERROR_CODES.E_SCOPE_DEPTH, `递归深度超限：${parent.path} 深度 ${parent.depth} + 1 > 上限 ${parent.depthLimit}`, {
      path: parent.path,
      depth: parent.depth,
      depthLimit: parent.depthLimit,
    })
  }
  // 会话深度预算（`18` §3）：requiredSessionDepth = 拥有该子计划的**节点**自父计划深度起算的所需层数
  // （节点自身会话 + 子图最深路径），故与 `5 − parent.depth` 比较；按 childDepth 起算会把节点自身会话多算一层。
  const required = request.requiredSessionDepth ?? 1
  if (!isPositiveInt(required)) flowError(ERROR_CODES.E_FLOW_CONFIG, `requiredSessionDepth 必须是正整数`)
  const depthBudget = checkDepthBudget({ depth: parent.depth, requiredSessionDepth: required, maxSessionDepth: parent.maxSessionDepth, path: parent.path })

  // —— 申请形状 ——
  const requested = request.limits === undefined ? {} : normalizeBudget(request.limits, SCOPE_BUDGET_KEYS, '子计划 limits（申请）')
  const grants = normalizeGrants(request.grants ?? parent.grants)
  for (const grant of grants) {
    if (!parent.grants.includes(grant)) {
      flowError(ERROR_CODES.E_PERM_DENIED, `子计划申请了父作用域没有的权限 "${grant}"（grants 只能是父的子集）`, { grant, parentGrants: parent.grants })
    }
  }

  /** @type {Record<string, number>} */ const limit = {}
  /** @type {Record<string, number>} */ const snapshotAllotted = {}
  /** @type {Record<string, number>} */ const snapshotAvailable = {}
  /** @type {Record<string, number>} */ const snapshotReserve = {}
  /** @type {Record<string, number>} */ const nextAllotted = { ...parent.allotted }
  const rejections = []

  for (const key of DIVISIBLE_BUDGET_KEYS) {
    const P = budgetAvailable(parent, key) // 划拨时刻的父剩余
    const reserve = reserveFloor(parent, key)
    const headroom = P - reserve // 全部子计划合计可取
    const A = parent.allotted[key] // 已划拨给兄弟
    const byShare = Math.floor(P * share)
    // E2E-FIX-4：declaredNodes 在场时对 maxNodes 定额（不乘 share / 不扣预留与已划拨 / 无 granted≤0
    // 拒绝——正整数恒 > 0；P≤0 拒绝在其上方保留）。snapshotAvailable / snapshotReserve 照旧记真实值。
    const declaredQuota = key === 'maxNodes' && declaredNodes !== undefined
    // E2E-FIX-4 收口清理（Lead 2026-12-15 20:56 指示）：原三元 `declaredQuota ? declaredNodes : …` 在
    // declared 路径是死值（limit/nextAllotted 均走 declaredNodes，下方两行不消费 granted；mutation 实证
    // 改它 0 红）——统一为份额公式值，行为逐字不变。
    // E2E-FIX-6 · B（2026-12-15，复核 P1-2）：maxWallClockMs + defaultedShare 走「剩余头寸均分」活账——
    // 旧公式把「父已耗时间」（P 已扣）与「运行中兄弟的全额划拨」（headroom−A 再扣）算两遍，多兄弟时
    // 后开者被挤到 ≤0。活账：A_eff 只计运行中兄弟「尚未用完」的划拨（调用方算好传入），distributable =
    // headroom − A_eff，再按尚未打开的兄弟数（含自身）均分。仅此键此路径；其余键（含显式 share 的
    // maxWallClockMs）与未传 defaultedShare 的调用逐字走旧公式。
    const liveShare = key === 'maxWallClockMs' && defaultedShare
    const granted = liveShare
      ? Math.min(Math.floor((headroom - runningAllottedWallMs) / remainingToOpen), P)
      : Math.min(byShare, headroom - A)
    snapshotAvailable[key] = P
    snapshotReserve[key] = reserve
    if (P <= 0) rejections.push(`${key}: 父剩余 ${P} ≤ 0，不得开子计划`)
    else if (liveShare && headroom - runningAllottedWallMs <= 0) {
      rejections.push(
        `${key}: 可均分头寸 ${headroom - runningAllottedWallMs} ≤ 0（P=${P} headroom=${headroom} 预留=${reserve} runningAllottedWallMs=${runningAllottedWallMs}）`,
      )
    } else if (!declaredQuota && granted <= 0) {
      if (liveShare) {
        rejections.push(
          `${key}: 划拨 ${granted} ≤ 0（distributable=${headroom - runningAllottedWallMs} remainingToOpen=${remainingToOpen} P=${P} headroom=${headroom} 预留=${reserve} runningAllottedWallMs=${runningAllottedWallMs}）`,
        )
      } else {
        rejections.push(`${key}: 划拨 ${granted} ≤ 0（P=${P} share=${share} 按份额=${byShare} 预留=${reserve} 已划拨=${A}）`)
      }
    }
    else if (key in requested && requested[key] > P) rejections.push(`${key}: 申请 ${requested[key]} 超过父剩余 ${P}`)
    limit[key] = declaredQuota ? declaredNodes : (key in requested ? Math.min(requested[key], granted) : granted)
    snapshotAllotted[key] = limit[key]
    nextAllotted[key] = A + limit[key]
  }
  if (rejections.length > 0) {
    flowError(
      ERROR_CODES.E_SCOPE_EXHAUSTED,
      `子计划 ${request.planId} 预算不足：${rejections.join('；')}`,
      { path: parent.path, planId: request.planId, available: snapshotAvailable, reserveFloor: snapshotReserve, share, requested, rejections },
    )
  }

  for (const key of CLAMPED_BUDGET_KEYS) {
    const parentCap = parent.limit[key]
    limit[key] = key in requested ? Math.min(requested[key], parentCap) : parentCap
  }

  // —— 截止：绝对时刻，只能更早 ——
  const timeoutMs = request.timeoutMs ?? limit.defaultNodeTimeoutMs
  if (!isPositiveInt(timeoutMs)) flowError(ERROR_CODES.E_FLOW_CONFIG, `timeoutMs 必须是正整数（收到 ${JSON.stringify(timeoutMs)}）`)
  const deadline = Math.min(request.now + timeoutMs, parent.deadline)

  const path = childPath(parent.path, request.planId)
  const child = {
    path,
    depth: childDepth,
    limit,
    spent: zeros(),
    allotted: zeros(),
    grants,
    deadline,
    depthLimit: parent.depthLimit,
    maxSessionDepth: parent.maxSessionDepth,
    reserveRatio: parent.reserveRatio,
    noProgressLimit: parent.noProgressLimit,
    parentAvailable: snapshotAvailable,
  }
  const parentNext = { ...parent, allotted: nextAllotted }
  const snapshot = {
    path,
    parentPath: parent.path,
    depth: childDepth,
    share,
    budgetAllotted: snapshotAllotted,
    budgetAvailable: snapshotAvailable,
    reserveFloor: snapshotReserve,
    grants,
    deadline,
    concurrencyAllotted: limit.maxConcurrency,
    depthBudget,
  }
  return { child, parent: parentNext, snapshot }
}

/**
 * 记账：给某路径的 spent 加上消耗（纯函数）。
 * @param {Scope} scope
 * @param {Record<string, number>} usage
 * @returns {Scope}
 */
export function recordSpend(scope, usage) {
  if (!isPlainObject(usage)) flowError(ERROR_CODES.E_FLOW_CONFIG, 'usage 必须是对象')
  const spent = { ...scope.spent }
  for (const [key, amount] of Object.entries(usage)) {
    if (!SCOPE_BUDGET_KEYS.includes(key)) flowError(ERROR_CODES.E_FLOW_CONFIG, `usage 含未知键 "${key}"`)
    if (!isNonNegativeNumber(amount)) flowError(ERROR_CODES.E_FLOW_CONFIG, `usage.${key} 必须是非负有限数`)
    spent[key] += amount
  }
  return { ...scope, spent }
}

/**
 * 归还记账：子计划收口时把份额还给父帧（纯函数；E2E-FIX-2，2026-12-15）。
 *
 * 口径：allot 划拨时 `parent.allotted[key] += childLimit[key]`（可分键）；子计划的实际用量由根
 * 计数器共享、随 scope/check 采样进父帧 `spent`——收口后份额若不归还，同一额度会在 `spent` 与
 * `allotted` 里各算一次，后续兄弟 / 重试子计划被 E_SCOPE_EXHAUSTED 拒绝（双计缺陷）。本函数只做
 * 归还：
 *   - 对 `DIVISIBLE_BUDGET_KEYS` 逐键 `allotted[key] = max(0, allotted[key] − childLimit[key])`
 *     （钳制：账目异常时宁少还不多还，不产生负值）；
 *   - 非可分键（CLAMPED_BUDGET_KEYS）不参与划拨记账，原样保留；
 *   - 不修改入参，返回新的父作用域对象。
 *
 * @param {Scope} parent 父帧作用域（须含 limit / allotted）
 * @param {Record<string, number>} childLimit 子计划生效上限（allot 产物的 child.limit，可分键 = 划拨额）
 * @returns {Scope}
 */
export function releaseAllot(parent, childLimit) {
  if (!isPlainObject(parent) || !isPlainObject(parent.allotted) || !isPlainObject(parent.limit)) {
    flowError(ERROR_CODES.E_FLOW_CONFIG, 'releaseAllot 需要作用域对象（含 limit / allotted）')
  }
  if (!isPlainObject(childLimit)) {
    flowError(ERROR_CODES.E_FLOW_CONFIG, `childLimit 必须是对象（收到 ${JSON.stringify(childLimit) ?? String(childLimit)}）`)
  }
  const allotted = { ...parent.allotted }
  for (const key of DIVISIBLE_BUDGET_KEYS) {
    if (!isNonNegativeNumber(childLimit[key])) {
      flowError(ERROR_CODES.E_FLOW_CONFIG, `childLimit.${key} 必须是非负有限数（收到 ${JSON.stringify(childLimit[key]) ?? 'undefined'}）`)
    }
    const current = isNonNegativeNumber(allotted[key]) ? allotted[key] : 0
    allotted[key] = Math.max(0, current - childLimit[key])
  }
  return { ...parent, allotted }
}

/**
 * 某键是否已耗尽（spent ≥ limit）。
 * @param {Scope} scope
 * @param {string} key
 * @returns {boolean}
 */
export function isExhausted(scope, key) {
  return scope.spent[key] >= scope.limit[key]
}

/**
 * 距截止的剩余毫秒（可为负 = 已过期；deadline 是绝对墙钟，不顺延）。
 * @param {Scope} scope
 * @param {number} now
 * @returns {number}
 */
export function remainingMs(scope, now) {
  return scope.deadline - now
}

/**
 * 墙钟暂停窗口：`gate/waiting.since` → `gate/decided|expired|cancel.at`。
 * 跨重启对不齐的窗口（end 缺失或早于 since）按 0 计并标 `pausedUnverified`。
 * @param {ReadonlyArray<{ since: number, at?: number }>} windows
 * @returns {{ pausedMs: number, pausedUnverified: boolean }}
 */
export function sumPausedMs(windows) {
  if (!Array.isArray(windows)) flowError(ERROR_CODES.E_FLOW_CONFIG, 'windows 必须是数组')
  let pausedMs = 0
  let pausedUnverified = false
  for (const window of windows) {
    if (!isPlainObject(window) || !isNonNegativeNumber(window.since)) flowError(ERROR_CODES.E_FLOW_CONFIG, '暂停窗口必须有非负 since')
    if (!isNonNegativeNumber(window.at) || window.at < window.since) {
      pausedUnverified = true
      continue
    }
    pausedMs += window.at - window.since
  }
  return { pausedMs, pausedUnverified }
}

/**
 * 活跃时长（`18` §4 暂停语义 U-ADR-017）：activeMs = (now − runStart) − pausedMs，不为负。
 * `maxRunMs` 判 activeMs；`deadline` 判绝对墙钟——两式各自落账（`scope/check{activeMs, wallMs, pausedMs}`）。
 * @param {{ runStart: number, now: number, pausedMs: number }} input
 * @returns {{ activeMs: number, wallMs: number }}
 */
export function clockCheck(input) {
  const wallMs = input.now - input.runStart
  return { activeMs: Math.max(0, wallMs - input.pausedMs), wallMs }
}

/**
 * 节点所需会话层数（`18` §3 表）。
 *   A 叶子 = 1；B 静态子图 = 1 + 子图内最深节点的所需层数（父节点无会话时 = 0 + …）；
 *   C 动态子计划 = 2 起；D 混合 = max(B, C)；独立 verify（llm-judge/composite）或 judge 会话 +1。
 * @param {{
 *   kind: 'leaf' | 'declared' | 'adaptive' | 'mixed',
 *   session?: boolean,             // 本节点是否需要子会话（缺省：leaf/adaptive/mixed = true，declared = false）
 *   children?: ReadonlyArray<unknown>,  // 子图节点规格（递归）
 *   verify?: string,               // verify 策略（llm-judge / composite 时 +1）
 *   judge?: boolean,               // judge 会话
 * }} spec
 * @returns {number}
 */
export function requiredSessionDepth(spec) {
  if (!isPlainObject(spec)) flowError(ERROR_CODES.E_FLOW_CONFIG, 'requiredSessionDepth 需要对象参数')
  const kind = spec.kind
  const session = spec.session ?? (kind === 'declared' ? false : true)
  let own = session ? 1 : 0
  if (kind === 'adaptive' || kind === 'mixed') own = Math.max(own, 2)
  let deepest = 0
  for (const child of spec.children ?? []) deepest = Math.max(deepest, requiredSessionDepth(child))
  let total = own + deepest
  if (spec.verify === 'llm-judge' || spec.verify === 'composite' || spec.judge === true) total += 1
  return total
}

/**
 * 剩余深度校验：depth + required ≤ maxSessionDepth，否则 E_SCOPE_DEPTH（`plan/opened` 之前拒绝）。
 * @param {{ depth: number, requiredSessionDepth: number, maxSessionDepth: number, path?: string }} input
 * @returns {{ remaining: number, required: number }}
 */
export function checkDepthBudget(input) {
  const remaining = input.maxSessionDepth - input.depth
  if (remaining < input.requiredSessionDepth) {
    flowError(
      ERROR_CODES.E_SCOPE_DEPTH,
      `会话深度预算不足：${input.path ?? ROOT_PATH} 深度 ${input.depth} + 子图所需 ${input.requiredSessionDepth} > 宿主上限 ${input.maxSessionDepth}`,
      { path: input.path ?? ROOT_PATH, depth: input.depth, requiredSessionDepth: input.requiredSessionDepth, maxSessionDepth: input.maxSessionDepth, remaining },
    )
  }
  return { remaining, required: input.requiredSessionDepth }
}

/**
 * 剩余会话层数（`18` §3：`5 − depth`；depth = 递归深度，根 = 0）。
 * @param {Scope} scope
 * @returns {number}
 */
export function remainingSessionDepth(scope) {
  if (!isPlainObject(scope)) flowError(ERROR_CODES.E_FLOW_CONFIG, 'remainingSessionDepth 需要作用域对象')
  return scope.maxSessionDepth - scope.depth
}

/**
 * 剩余深度校验 API（T-U09）：按 `18` §3 公式求子图所需层数，与作用域剩余层数比较；
 * 不足 → `E_SCOPE_DEPTH`（在 `plan/opened` 之前拒绝；与预算耗尽 `E_SCOPE_EXHAUSTED` 两码分离）。
 * @param {Scope} scope
 * @param {Parameters<typeof requiredSessionDepth>[0]} spec 子图节点规格（递归）
 * @returns {{ remaining: number, required: number }}
 */
export function assertSessionDepth(scope, spec) {
  if (!isPlainObject(scope)) flowError(ERROR_CODES.E_FLOW_CONFIG, 'assertSessionDepth 需要作用域对象')
  const required = requiredSessionDepth(spec)
  return checkDepthBudget({
    depth: scope.depth,
    requiredSessionDepth: required,
    maxSessionDepth: scope.maxSessionDepth,
    path: scope.path,
  })
}

// ================= 并发高水位（T-U09；docs/20 AI-7b / docs/18 §4「子层共享根计数器」） =================

/**
 * 并发计量器：`limit` = 生效 `maxConcurrency`（根 run 即 HB-7 上限）；高水位 = 全部采样「合并后在跑数」的最大值。
 * @param {number} limit
 * @returns {{ limit: number, highWater: number, samples: number }}
 */
export function createConcurrencyMeter(limit) {
  if (!isPositiveInt(limit)) flowError(ERROR_CODES.E_FLOW_CONFIG, `并发上限必须是正整数（收到 ${JSON.stringify(limit)}）`)
  return { limit, highWater: 0, samples: 0 }
}

/**
 * 采样一次（纯函数，**不拒绝**——超额拒绝由 `checkConcurrency` 在留痕之后承担）。
 * 高水位合并：merged = running（本层在跑）+ childResident（子层占用；跨层共享根计数器）；
 * highWater = max(历史高水位, merged)。P0 根侧 childResident 恒 0，子层占用由 T-U08 接线。
 * @param {{ limit: number, highWater: number, samples: number }} meter
 * @param {number} running
 * @param {number} [childResident]
 * @returns {{ meter: { limit: number, highWater: number, samples: number }, running: number, childResident: number, merged: number, highWater: number, limit: number }}
 */
export function sampleConcurrency(meter, running, childResident = 0) {
  if (!isPlainObject(meter)) flowError(ERROR_CODES.E_FLOW_CONFIG, 'sampleConcurrency 需要计量器对象')
  if (!Number.isInteger(running) || running < 0) flowError(ERROR_CODES.E_FLOW_CONFIG, '在跑节点数必须是非负整数')
  if (!Number.isInteger(childResident) || childResident < 0) flowError(ERROR_CODES.E_FLOW_CONFIG, '子层占用必须是非负整数')
  const merged = running + childResident
  const highWater = Math.max(meter.highWater, merged)
  return {
    meter: { limit: meter.limit, highWater, samples: meter.samples + 1 },
    running,
    childResident,
    merged,
    highWater,
    limit: meter.limit,
  }
}

/**
 * 准入容量 = limit − 子层占用（下限 0：无空位则不准入）。
 * @param {{ limit: number }} meter
 * @param {number} [childResident]
 * @returns {number}
 */
export function concurrencyCapacity(meter, childResident = 0) {
  if (!isPlainObject(meter)) flowError(ERROR_CODES.E_FLOW_CONFIG, 'concurrencyCapacity 需要计量器对象')
  if (!Number.isInteger(childResident) || childResident < 0) flowError(ERROR_CODES.E_FLOW_CONFIG, '子层占用必须是非负整数')
  return Math.max(0, meter.limit - childResident)
}

/**
 * 高水位校验（fail-closed）：合并后在跑数 > 上限 → `E_SCOPE_EXHAUSTED`（预算超 available 即拒绝，不静默钳）。
 * 调用序约定：先落 `scope/check` 留痕，再调本函数（留痕后拒绝）。
 * @param {{ merged: number, limit: number, running: number, childResident: number, highWater: number }} sample
 * @param {{ path?: string }} [context]
 * @returns {sample}
 */
export function checkConcurrency(sample, context = {}) {
  if (!isPlainObject(sample)) flowError(ERROR_CODES.E_FLOW_CONFIG, 'checkConcurrency 需要采样对象')
  if (sample.merged > sample.limit) {
    flowError(
      ERROR_CODES.E_SCOPE_EXHAUSTED,
      `并发高水位超额：${context.path ?? ROOT_PATH} 合并在跑 ${sample.merged}（本层 ${sample.running} + 子层 ${sample.childResident}）> 上限 ${sample.limit}`,
      {
        path: context.path ?? ROOT_PATH,
        running: sample.running,
        childResident: sample.childResident,
        limit: sample.limit,
        concurrencyHighWater: sample.highWater,
      },
    )
  }
  return sample
}

/**
 * 新建无进展计数器（`20` AI-6b：连续 N 个子计划/重试无产出 → 终止该路径）。
 * @param {number} [limit]
 * @returns {NoProgressTracker}
 */
export function createNoProgressTracker(limit = DEFAULT_NO_PROGRESS_LIMIT) {
  if (!isPositiveInt(limit)) flowError(ERROR_CODES.E_FLOW_CONFIG, `无进展阈值必须是正整数（收到 ${JSON.stringify(limit)}）`)
  return { limit, consecutive: 0, total: 0, unproductive: 0, terminated: false }
}

/**
 * 记一次子计划/重试结局。「产出」= `plan/closed.producedArtifacts[]` 非空 或 产生 `node/settled{succeeded}`。
 * 有产出 → 连续计数清零；无产出 → +1；达到阈值 → 返回 `terminated: true` 的终态计数器。
 * 本函数**不抛错**（纯函数；调用方据 `terminated` 决定记账/终止，错误对象用 `noProgressError` 构造）；
 * 终态计数器再次记录返回同一对象（冻结）。
 * @param {NoProgressTracker} tracker
 * @param {{ produced?: boolean }} outcome（`produced` 缺省视为有产出——漏报不得导致误终止）
 * @returns {NoProgressTracker}
 */
export function recordNoProgress(tracker, outcome = {}) {
  if (tracker.terminated) return tracker
  if (!isPlainObject(outcome)) flowError(ERROR_CODES.E_FLOW_CONFIG, '无进展记录需要对象参数')
  const total = tracker.total + 1
  if (outcome.produced !== false) {
    return { ...tracker, consecutive: 0, total }
  }
  const consecutive = tracker.consecutive + 1
  const next = { ...tracker, consecutive, total, unproductive: tracker.unproductive + 1 }
  if (consecutive >= tracker.limit) next.terminated = true
  return next
}

/**
 * 由终态无进展计数器构造 E_SCOPE_NO_PROGRESS（调用方在 `terminated` 时抛出/记账）。
 * @param {NoProgressTracker} tracker
 * @returns {FlowError}
 */
export function noProgressError(tracker) {
  return new FlowError(
    ERROR_CODES.E_SCOPE_NO_PROGRESS,
    `连续 ${tracker.consecutive} 次子计划/重试无有效产出，终止该路径`,
    { consecutive: tracker.consecutive, limit: tracker.limit, total: tracker.total, unproductive: tracker.unproductive },
  )
}

// ================= T-U04 / K-6：artifact 路径派生与读授权（纯函数） =================
//
// 口径（冻结件）：`16` U-R07 / U-R07a（大结果落盘 + 引用；路径由引擎按 runId/path 派生，读取须归属校验）、
// UB-14（路径不得由节点自选；拒绝 = 路径逃逸，沿用 HB-3）；`18` §4（阈值 T、`@nodes.<id>.artifact`）；
// `17` AC-FR-U05-1..3；`20` AI-19（`declaredPath`/`resolvedPath` 双入账；越界读 = E_PATH_ESCAPE，记 tool/rejected）。

/** artifact 声明路径的首段目录名（相对 storageRoot）。 */
export const ARTIFACT_DIR = 'artifacts'
/** 路径段白名单：runId / planId / nodeId 只允许字母、数字、下划线、连字符（UB-14：路径只由引擎派生）。 */
const SAFE_SEGMENT = /^[A-Za-z0-9_-]+$/

/**
 * 合法计划路径的段列表（与 `journal.js` `isValidPathShape` 同规则：`/` 或 `/a/b`，段非空、无 `.`/`..`）。
 * 额外要求每段满足段白名单（计划路径只会由 `childPath` 拼出，本函数只是 fail-closed 守卫）。
 * @param {unknown} planPath
 * @returns {string[] | null}
 */
function planPathSegments(planPath) {
  if (typeof planPath !== 'string' || planPath.length === 0) return null
  if (planPath === ROOT_PATH) return []
  if (!planPath.startsWith(ROOT_PATH) || planPath.endsWith(ROOT_PATH)) return null
  const segments = planPath.slice(1).split('/')
  return segments.every((segment) => SAFE_SEGMENT.test(segment)) ? segments : null
}

/**
 * 引擎派生的 artifact 声明路径（相对 storageRoot，一律正斜杠）：
 *   `artifacts/<runId>/<计划路径各段>/<nodeId>.<attempt>.json`
 * 说明：`18` §4 写的是 `<runId>/<path>/<attempt>.json`；同一计划里两个节点同一 attempt 会互相覆盖，
 * 故文件名并入 `nodeId`（口径细化，不是语义变更——路径仍只由引擎派生）。根计划的 path 段省略。
 * 任一段非法（含分隔符、`.`、`..`、空）→ `E_PATH_ESCAPE`（路径逃逸，fail-closed；不静默改写）。
 * @param {{ runId: string, planPath: string, nodeId: string, attempt: number }} input
 * @returns {string}
 */
export function deriveArtifactPath({ runId, planPath, nodeId, attempt }) {
  if (typeof runId !== 'string' || !SAFE_SEGMENT.test(runId)) {
    flowError(ERROR_CODES.E_PATH_ESCAPE, `artifact 路径派生失败：runId 非法 ${JSON.stringify(runId)}`, { segment: 'runId', runId })
  }
  const segments = planPathSegments(planPath)
  if (segments === null) {
    flowError(ERROR_CODES.E_PATH_ESCAPE, `artifact 路径派生失败：计划路径非法 ${JSON.stringify(planPath)}`, { segment: 'planPath', planPath })
  }
  if (typeof nodeId !== 'string' || !SAFE_SEGMENT.test(nodeId)) {
    flowError(ERROR_CODES.E_PATH_ESCAPE, `artifact 路径派生失败：nodeId 非法 ${JSON.stringify(nodeId)}`, { segment: 'nodeId', nodeId })
  }
  if (!Number.isInteger(attempt) || attempt < 0) {
    flowError(ERROR_CODES.E_PATH_ESCAPE, `artifact 路径派生失败：attempt 非法 ${JSON.stringify(attempt)}`, { segment: 'attempt', attempt })
  }
  return [ARTIFACT_DIR, runId, ...segments, `${nodeId}.${attempt}.json`].join('/')
}

/**
 * `ancestor` 是否为 `descendant` 的自身或祖先（按路径段比较，不做字符串前缀误判：`/a` 不是 `/ab` 的祖先）。
 * @param {string} ancestor
 * @param {string} descendant
 * @returns {boolean}
 */
export function isSameOrAncestorPath(ancestor, descendant) {
  if (ancestor === ROOT_PATH) return planPathSegments(descendant) !== null
  if (ancestor === descendant) return true
  return planPathSegments(descendant) !== null && descendant.startsWith(ancestor + '/')
}

/**
 * 调用方随引用声明的相对路径是否形状合法（不得绝对、不得反斜杠、不得 `.`/`..`/空段）。
 * 只做形状判定；与账本路径是否一致由 `decideArtifactRead` 比对。
 * @param {unknown} declaredPath
 * @returns {boolean}
 */
export function isSafeRelativeArtifactPath(declaredPath) {
  if (typeof declaredPath !== 'string' || declaredPath.length === 0) return false
  if (declaredPath.includes('\\') || declaredPath.includes('\0') || declaredPath.startsWith('/')) return false
  return declaredPath.split('/').every((segment) => segment !== '' && segment !== '.' && segment !== '..')
}

/**
 * artifact 读授权判定（纯函数，不抛错；调用方据结果记账/抛错）。
 *
 * 判定顺序（先拒高置信的越权形态，再查存在性——跨 run / 自选路径的拒绝不依赖 artifact 是否存在）：
 *   1. `callerPath` 形状非法 → `E_PATH_ESCAPE` / `CALLER_PATH_INVALID`
 *   2. 引用自带 `runId` 且 ≠ 本 run → `E_PATH_ESCAPE` / `CROSS_RUN`
 *   3. 引用缺 `artifactId`（含「只给路径」的自选路径访问）→ `E_PATH_ESCAPE` / `REF_INVALID`
 *   4. 引用自带 `declaredPath` 形状非法（绝对路径、反斜杠、`..`）→ `E_PATH_ESCAPE` / `DECLARED_PATH_INVALID`
 *   5. 账本无此 `artifactId`（或查到的记录 id 与引用不符——宿主查表错误的 fail-closed 兜底）→ `E_ARTIFACT_NOT_FOUND` / `NOT_FOUND`
 *   6. 引用自带 `declaredPath` ≠ 账本声明路径 → `E_PATH_ESCAPE` / `PATH_MISMATCH`
 *   7. artifact 不在调用方自己的 `path` 前缀下——`producerPath` 不是 `callerPath` 的自身或后代
 *      （跨兄弟分支 / 祖先产出 / 其它子树）→ `E_PATH_ESCAPE` / `PATH_OUTSIDE_SUBTREE`
 *   8. 放行
 * `details.attemptedPath / allowedPrefix` 按 AC-FR-U05-3 随拒绝返回（`allowedPrefix` = 调用方 `path`）。
 * 方向说明：`17` AC-FR-U05-3「会话只能读自己 `path` 前缀下的 artifact」= 调用方可读**自身子树内**产出的 artifact；
 * 读祖先产出的 artifact 不在本规则内，属 `16` U-R07a「显式授权」通道（P1 承接，本函数不放行）。
 *
 * 信任边界：`callerPath` 由宿主侧（插件）从会话归属索引派生，**不得取自模型参数**（同 M1 callerOrigin 口径）。
 *
 * @param {{ runId: string, ref: string | { artifactId?: unknown, runId?: unknown, declaredPath?: unknown }, record: Record<string, any> | null, callerPath: unknown }} input
 * @returns {{ allowed: boolean, code: string | null, reason: string, record: Record<string, any> | null, details: Record<string, any> }}
 */
export function decideArtifactRead({ runId, ref, record, callerPath }) {
  const artifactId = typeof ref === 'string' ? ref : isPlainObject(ref) && typeof ref.artifactId === 'string' ? ref.artifactId : null
  const refRunId = isPlainObject(ref) && typeof ref.runId === 'string' ? ref.runId : null
  const declaredPath = isPlainObject(ref) && ref.declaredPath !== undefined && ref.declaredPath !== null ? ref.declaredPath : null
  const callerValid = typeof callerPath === 'string' && planPathSegments(callerPath) !== null
  const deny = (code, reason, extra = {}) => ({
    allowed: false,
    code,
    reason,
    record: null,
    details: {
      runId,
      artifactId,
      callerPath: typeof callerPath === 'string' ? callerPath : null,
      attemptedPath: typeof declaredPath === 'string' ? declaredPath : null,
      allowedPrefix: callerValid ? callerPath : null,
      ...extra,
    },
  })
  if (!callerValid) {
    return deny(ERROR_CODES.E_PATH_ESCAPE, 'CALLER_PATH_INVALID', { attemptedPath: typeof callerPath === 'string' ? callerPath : null, allowedPrefix: null })
  }
  if (refRunId !== null && refRunId !== runId) {
    return deny(ERROR_CODES.E_PATH_ESCAPE, 'CROSS_RUN', { attemptedRun: refRunId, allowedPrefix: ROOT_PATH })
  }
  if (artifactId === null || artifactId === '') return deny(ERROR_CODES.E_PATH_ESCAPE, 'REF_INVALID')
  if (declaredPath !== null && !isSafeRelativeArtifactPath(declaredPath)) {
    return deny(ERROR_CODES.E_PATH_ESCAPE, 'DECLARED_PATH_INVALID')
  }
  if (record === null || record === undefined || record.artifactId !== artifactId) {
    return deny(ERROR_CODES.E_ARTIFACT_NOT_FOUND, 'NOT_FOUND')
  }
  if (declaredPath !== null && declaredPath !== record.declaredPath) {
    return deny(ERROR_CODES.E_PATH_ESCAPE, 'PATH_MISMATCH', { ledgerPath: record.declaredPath })
  }
  if (!isSameOrAncestorPath(callerPath, record.producerPath)) {
    return deny(ERROR_CODES.E_PATH_ESCAPE, 'PATH_OUTSIDE_SUBTREE', { attemptedPath: record.declaredPath, producerPath: record.producerPath })
  }
  return {
    allowed: true,
    code: null,
    reason: 'OK',
    record,
    details: { runId, artifactId, callerPath, producerPath: record.producerPath, declaredPath: record.declaredPath },
  }
}
