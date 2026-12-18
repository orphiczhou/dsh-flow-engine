// URE P1 · T-U25 通知去重与退避（纯函数库 notify-delivery）
// 契约源：tmp/ure-t-u25/lead-design-notes.md（唯一口径）§1/§2 + 任务书 tmp/ure-t-u25/lead-brief.md §3。
// 纪律：纯函数、零 I/O、零 import（node:crypto 也不需要）；不抛异常——非法输入以
//       「返回值形状」降级（problems / null / 默认档）；配置非法的 E_USAGE 由 gate-center
//       构造期抛出（normalizeDeliveryPolicy 只报告 problems，不静默钳制、不部分采纳）。
//
// 输出口径（设计裁定 §2）：
//   DELIVERY_POLICY_DEFAULT / normalizeDeliveryPolicy / URGENCY_RANK（未知档位排最后）
//   floodBackoffOf({publishedAt, rate, deadline, policy}) → {backoffLevel, notBefore}
//   nextRetryAt({lastFailedAt, failedAttempts, policy}) → ts | null（耗尽 → null）
//   planDelivery({records, delivered, failures, sinks, now, policy}) →
//     {batches, deferred, exhausted, waiting, items}（同输入恒同输出）
//   digestCardOf({runId, bucket, items, generatedAt}) → 摘要卡（不含 prompt / payload 正文）
//   stripEvidenceLikeKeys(value) → {value, dropped:[paths]}（键名大小写不敏感精确匹配
//     evidence / receipt；evidenceClass 等前缀键不动）
//   projectReceipt(receipt) → 只留 hostApprovalRef / panelReceiptId 两键（缺键不写）

// 设计裁定 §1：重试 1/5/15 分钟；合并阈值 10 / 窗口 60s；洪泛退避基数 60s、封顶 15 分钟。
const DELIVERY_POLICY_DEFAULT = Object.freeze({
  retryDelaysMs: Object.freeze([60_000, 300_000, 900_000]),
  mergeThreshold: 10,
  windowMs: 60_000,
  floodBackoffBaseMs: 60_000,
  floodBackoffCapMs: 900_000,
})

// urgency 档位序（docs/17 闭集 normal / high；未知档位排最后 = 0）。
const URGENCY_RANK = Object.freeze({ high: 2, normal: 1 })

function isPlainObject(value) {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

function nonEmptyString(value) {
  return typeof value === 'string' && value.length > 0
}

function finiteOrNull(value) {
  return typeof value === 'number' && Number.isFinite(value) ? value : null
}

function positiveFiniteOrNull(value) {
  return typeof value === 'number' && Number.isFinite(value) && value > 0 ? value : null
}

function positiveIntegerOrNull(value) {
  return Number.isInteger(value) && value > 0 ? value : null
}

/**
 * 归一 deliveryPolicy 配置（闭集键：retryDelaysMs / mergeThreshold / windowMs /
 * floodBackoffBaseMs / floodBackoffCapMs）。非法（未知键 / 空重试表 / 非正延迟 / 非正整数阈值 /
 * 非正窗口等）→ {policy: undefined, problems:[...]}（fail-closed：不静默钳制、不部分采纳）。
 * 缺省 / null → 默认策略（深拷贝，调用方可安全持有）。
 */
export function normalizeDeliveryPolicy(input) {
  if (input === undefined || input === null) {
    return { policy: defaultPolicy(), problems: [] }
  }
  if (!isPlainObject(input)) {
    return { policy: undefined, problems: ['deliveryPolicy'] }
  }
  const problems = []
  for (const key of Object.keys(input)) {
    if (!Object.prototype.hasOwnProperty.call(DELIVERY_POLICY_DEFAULT, key)) {
      problems.push(`deliveryPolicy.${key}`)
    }
  }
  const delays = input.retryDelaysMs
  if (
    delays !== undefined &&
    (!Array.isArray(delays) ||
      delays.length === 0 ||
      !delays.every((delay) => positiveFiniteOrNull(delay) != null))
  ) {
    problems.push('deliveryPolicy.retryDelaysMs')
  }
  if (input.mergeThreshold !== undefined && positiveIntegerOrNull(input.mergeThreshold) == null) {
    problems.push('deliveryPolicy.mergeThreshold')
  }
  for (const key of ['windowMs', 'floodBackoffBaseMs', 'floodBackoffCapMs']) {
    if (input[key] !== undefined && positiveFiniteOrNull(input[key]) == null) {
      problems.push(`deliveryPolicy.${key}`)
    }
  }
  if (problems.length > 0) {
    return { policy: undefined, problems }
  }
  return {
    policy: {
      retryDelaysMs:
        delays === undefined ? [...DELIVERY_POLICY_DEFAULT.retryDelaysMs] : [...delays],
      mergeThreshold: input.mergeThreshold ?? DELIVERY_POLICY_DEFAULT.mergeThreshold,
      windowMs: input.windowMs ?? DELIVERY_POLICY_DEFAULT.windowMs,
      floodBackoffBaseMs: input.floodBackoffBaseMs ?? DELIVERY_POLICY_DEFAULT.floodBackoffBaseMs,
      floodBackoffCapMs: input.floodBackoffCapMs ?? DELIVERY_POLICY_DEFAULT.floodBackoffCapMs,
    },
    problems: [],
  }
}

function defaultPolicy() {
  return {
    retryDelaysMs: [...DELIVERY_POLICY_DEFAULT.retryDelaysMs],
    mergeThreshold: DELIVERY_POLICY_DEFAULT.mergeThreshold,
    windowMs: DELIVERY_POLICY_DEFAULT.windowMs,
    floodBackoffBaseMs: DELIVERY_POLICY_DEFAULT.floodBackoffBaseMs,
    floodBackoffCapMs: DELIVERY_POLICY_DEFAULT.floodBackoffCapMs,
  }
}

function policyOr(policy) {
  return isPlainObject(policy)
    ? {
        retryDelaysMs:
          Array.isArray(policy.retryDelaysMs) && policy.retryDelaysMs.length > 0
            ? policy.retryDelaysMs
            : DELIVERY_POLICY_DEFAULT.retryDelaysMs,
        mergeThreshold: positiveIntegerOrNull(policy.mergeThreshold) ?? DELIVERY_POLICY_DEFAULT.mergeThreshold,
        windowMs: positiveFiniteOrNull(policy.windowMs) ?? DELIVERY_POLICY_DEFAULT.windowMs,
        floodBackoffBaseMs:
          positiveFiniteOrNull(policy.floodBackoffBaseMs) ?? DELIVERY_POLICY_DEFAULT.floodBackoffBaseMs,
        floodBackoffCapMs:
          positiveFiniteOrNull(policy.floodBackoffCapMs) ?? DELIVERY_POLICY_DEFAULT.floodBackoffCapMs,
      }
    : defaultPolicy()
}

/**
 * 洪泛退避（设计裁定 §1）：发布时统计同 source.runId 在 (now−windowMs, now] 内既有记录数
 * rate（不含新记录）。rate ≥ mergeThreshold → backoffLevel = rate − mergeThreshold + 1，
 * notBefore = publishedAt + min(floodBackoffBaseMs × 2^(level−1), floodBackoffCapMs)；
 * deadline 有限时 notBefore = min(notBefore, deadline)（绝不推迟过业务截止）。
 * 无退避 → {backoffLevel: 0, notBefore: publishedAt}（publishedAt 非有限 → null）。
 */
export function floodBackoffOf({ publishedAt, rate, deadline, policy } = {}) {
  const p = policyOr(policy)
  const validRate = typeof rate === 'number' && Number.isFinite(rate) && rate > 0 ? Math.floor(rate) : 0
  const at = finiteOrNull(publishedAt)
  if (at == null) {
    return { backoffLevel: 0, notBefore: null }
  }
  const level = validRate >= p.mergeThreshold ? validRate - p.mergeThreshold + 1 : 0
  if (level === 0) {
    return { backoffLevel: 0, notBefore: at }
  }
  // 2^(level−1) 超大时为 Infinity → min 落到封顶；不抛不溢出。
  const factor = Math.pow(2, level - 1)
  const delay = Math.min(p.floodBackoffBaseMs * factor, p.floodBackoffCapMs)
  let notBefore = at + delay
  const deadlineAt = finiteOrNull(deadline)
  if (deadlineAt != null && deadlineAt < notBefore) {
    notBefore = deadlineAt
  }
  return { backoffLevel: level, notBefore }
}

/**
 * 重试时刻（设计裁定 §1）：failedAttempts 次「reason='delivery-failed'」失败后，
 * 下一次可重试时刻 = lastFailedAt + retryDelaysMs[failedAttempts−1]；
 * failedAttempts > retryDelaysMs.length（首发 + 全部重试已用尽；末次失败仍在表内 → 仍给末档延迟）→ null（耗尽，不再排程）。
 */
export function nextRetryAt({ lastFailedAt, failedAttempts, policy } = {}) {
  const p = policyOr(policy)
  const attempts = positiveIntegerOrNull(failedAttempts) ?? 0
  const at = finiteOrNull(lastFailedAt)
  if (at == null || attempts < 1) {
    return null
  }
  // 第 N 次失败 → 下一轮重试延迟 retryDelaysMs[N−1]；失败次数 > 表长（首发 + 全部重试用尽）→ null。
  if (attempts > p.retryDelaysMs.length) {
    return null
  }
  const delay = p.retryDelaysMs[Math.min(attempts, p.retryDelaysMs.length) - 1]
  return at + delay
}

// ————— 通知排序（设计裁定 §1：urgency 档位降序 → source.path 深度升序 → publishedAt 升序 → eventId 升序）—————

function urgencyRankOf(record) {
  const rank = URGENCY_RANK[record?.urgency]
  return typeof rank === 'number' ? rank : 0
}

function pathDepthOf(record) {
  const path = record?.source?.path
  if (typeof path !== 'string') return 0
  return path.split('/').filter((segment) => segment !== '').length
}

function publishedAtOrLast(record) {
  return finiteOrNull(record?.publishedAt) ?? Number.POSITIVE_INFINITY
}

function eventIdOf(record) {
  return typeof record?.eventId === 'string' ? record.eventId : ''
}

function compareNotice(a, b) {
  const rankDiff = urgencyRankOf(b) - urgencyRankOf(a)
  if (rankDiff !== 0) return rankDiff
  const depthDiff = pathDepthOf(a) - pathDepthOf(b)
  if (depthDiff !== 0) return depthDiff
  // R1-P2-2：两条都缺 publishedAt 时 publishedAtOrLast 同为 +Infinity，相减得 NaN——
  // 旧写法会把 NaN 直接返回（比较器返回 NaN = 排序结果未定义）。改为双缺视为该键相等、
  // 落 eventId 兜底；任何情况下比较器都不返回 NaN。单缺（Infinity − 有限）仍为 ±Infinity，
  // 缺失者排末位。
  const pa = publishedAtOrLast(a)
  const pb = publishedAtOrLast(b)
  if (pa !== pb) return pa - pb
  const ea = eventIdOf(a)
  const eb = eventIdOf(b)
  return ea < eb ? -1 : ea > eb ? 1 : 0
}

/**
 * 摘要卡（设计裁定 §1 合并投递；不含 prompt / payload 正文）：
 * {kind:'digest', runId, count, entries:[{eventId, gateId, kind, title, urgency, deadline, source}],
 *  generatedAt}；entries 按通知排序（同 planDelivery 口径）。bucket 仅用于调用方 key/via，
 * 不进卡片。
 */
export function digestCardOf({ runId, bucket, items, generatedAt } = {}) {
  void bucket
  const list = (Array.isArray(items) ? items.filter(isPlainObject) : []).slice().sort(compareNotice)
  const entries = list.map((record) => ({
    eventId: nonEmptyString(record.eventId) ? record.eventId : null,
    gateId: nonEmptyString(record.payload?.gateId) ? record.payload.gateId : null,
    kind: record.kind ?? null,
    title: record.title ?? null,
    urgency: record.urgency ?? null,
    deadline: finiteOrNull(record.deadline),
    source: isPlainObject(record.source) ? { ...record.source } : null,
  }))
  return {
    kind: 'digest',
    runId: nonEmptyString(runId) ? runId : null,
    count: entries.length,
    entries,
    generatedAt: finiteOrNull(generatedAt),
  }
}

/**
 * 投递计划（设计裁定 §1/§2；同输入恒同输出）。
 * @param {{ records?: object[], delivered?: {eventId: string, sink: string}[], failures?: {eventId: string, sink: string, at?: number, attempt?: number}[], sinks?: string[], now?: number, policy?: object }} input
 *   records：候选通知（含 delivery.notBefore / publishedAt / deadline / ttl / status）；
 *   delivered：(eventId, sink) 已投行；failures：reason='delivery-failed' 的失败行索引；
 *   sinks：已注册 sink 名（按入参顺序去重）；now：当前时刻。
 * @returns {{ batches: object[], deferred: object[], exhausted: object[], waiting: object[], items: number }}
 *   batches：[{sink, kind:'single', items, key:'single'}] 与
 *            [{sink, kind:'digest', items(成员), digest, digestId, via, key}]（合并阈值 ≥ mergeThreshold）；
 *   deferred：[{eventId, sink, cause:'not-before'|'retry', at}]（本轮未到点）；
 *   exhausted：[{eventId, sink, attempts}]（重试已用尽，不再投）；
 *   waiting：[{eventId, at}]（每记录最早到点时刻，定时器端口消费；升序）；
 *   items：仍待投（含 deferred）的记录数——已结算 / 已过期（deadline 或 publishedAt+ttl）/
 *          全 sink 已投或已耗尽的记录不计。
 */
export function planDelivery({ records, delivered, failures, sinks, now, policy } = {}) {
  const p = policyOr(policy)
  const recordList = Array.isArray(records) ? records.filter(isPlainObject) : []
  const sinkList = Array.isArray(sinks) ? [...new Set(sinks.filter(nonEmptyString))] : []
  const at = finiteOrNull(now) ?? 0

  const deliveredSet = new Set()
  for (const row of Array.isArray(delivered) ? delivered : []) {
    if (isPlainObject(row) && nonEmptyString(row.eventId) && nonEmptyString(row.sink)) {
      deliveredSet.add(`${row.eventId}\u0000${row.sink}`)
    }
  }

  // (eventId, sink) → {count, lastAt}：失败行计数（attempt 序号或行数，取大者）。
  const failureMap = new Map()
  for (const row of Array.isArray(failures) ? failures : []) {
    if (!isPlainObject(row) || !nonEmptyString(row.eventId) || !nonEmptyString(row.sink)) continue
    const key = `${row.eventId}\u0000${row.sink}`
    const prev = failureMap.get(key) ?? { count: 0, lastAt: null }
    const attempt = positiveIntegerOrNull(row.attempt)
    const count = Math.max(prev.count, attempt ?? prev.count + 1)
    const rowAt = finiteOrNull(row.at)
    failureMap.set(key, {
      count,
      lastAt: rowAt != null && prev.lastAt != null ? Math.max(rowAt, prev.lastAt) : (rowAt ?? prev.lastAt),
    })
  }

  const deferred = []
  const exhausted = []
  const deliverable = []
  const waitingByEventId = new Map()
  let items = 0

  for (const record of recordList) {
    const eventId = record.eventId
    if (!nonEmptyString(eventId)) continue
    if (record.status !== undefined && record.status !== 'pending') continue
    const publishedAt = finiteOrNull(record.publishedAt)
    const deadline = finiteOrNull(record.deadline)
    const ttl = positiveFiniteOrNull(record.ttl)
    if (deadline != null && deadline <= at) continue
    if (publishedAt != null && ttl != null && publishedAt + ttl <= at) continue
    // 旧账本行无 delivery 字段 → notBefore 回退 publishedAt（到点即可投）。
    const notBefore = isPlainObject(record.delivery) ? finiteOrNull(record.delivery.notBefore) : null
    const earliestBase = notBefore ?? publishedAt

    let recordHasWork = false
    for (const sink of sinkList) {
      if (deliveredSet.has(`${eventId}\u0000${sink}`)) continue
      const failure = failureMap.get(`${eventId}\u0000${sink}`)
      let retryAt = null
      if (failure != null) {
        retryAt = nextRetryAt({ lastFailedAt: failure.lastAt, failedAttempts: failure.count, policy: p })
        if (retryAt == null) {
          // 耗尽（或失败行缺 at 时刻无法安全排程——fail-closed 不再投）。
          exhausted.push({ eventId, sink, attempts: failure.count })
          continue
        }
      }
      const earliest = Math.max(retryAt ?? Number.NEGATIVE_INFINITY, earliestBase ?? Number.NEGATIVE_INFINITY)
      if (earliest > at) {
        const cause = retryAt != null && retryAt > at ? 'retry' : 'not-before'
        deferred.push({ eventId, sink, cause, at: earliest })
        recordHasWork = true
        const prevWaiting = waitingByEventId.get(eventId)
        if (prevWaiting == null || earliest < prevWaiting) waitingByEventId.set(eventId, earliest)
        continue
      }
      deliverable.push({ record, sink })
      recordHasWork = true
    }
    if (recordHasWork) items += 1
  }

  const batches = []
  for (const sink of sinkList) {
    const recordsForSink = deliverable.filter((entry) => entry.sink === sink).map((entry) => entry.record)
    if (recordsForSink.length === 0) continue
    // 合并分桶：同 runId 同窗口桶 floor(publishedAt / windowMs)；publishedAt 非有限的记录独立成桶（不合并）。
    const groups = new Map()
    for (const record of recordsForSink) {
      const runId = nonEmptyString(record.source?.runId) ? record.source.runId : ''
      const publishedAt = finiteOrNull(record.publishedAt)
      const bucket = publishedAt != null ? Math.floor(publishedAt / p.windowMs) : `n-${record.eventId}`
      const groupKey = `${runId}\u0000${String(bucket)}`
      if (!groups.has(groupKey)) groups.set(groupKey, { runId, bucket, items: [] })
      groups.get(groupKey).items.push(record)
    }
    const singles = []
    for (const group of groups.values()) {
      const sortedItems = group.items.slice().sort(compareNotice)
      if (group.items.length >= p.mergeThreshold) {
        const digest = digestCardOf({
          runId: group.runId,
          bucket: group.bucket,
          items: sortedItems,
          generatedAt: at,
        })
        const digestId = `digest:${group.runId}:${String(group.bucket)}:${sortedItems.length}`
        batches.push({
          sink,
          kind: 'digest',
          items: sortedItems,
          digest,
          digestId,
          via: digestId,
          key: `digest:${group.runId}:${String(group.bucket)}`,
        })
      } else {
        singles.push(...sortedItems)
      }
    }
    if (singles.length > 0) {
      // R1-P2-3：单张批次做一次全局排序——跨桶（不同 run / 不同分钟桶）的 singles 仍按
      // compareNotice 的全局通知序（urgency 降序 → 路径深度 → publishedAt → eventId）投递，
      // 而不是各桶 sortedItems 的桶序拼接。同桶内顺序与原逐桶排序一致（同一比较器）。
      batches.push({ sink, kind: 'single', items: singles.slice().sort(compareNotice), key: 'single' })
    }
  }

  const waiting = [...waitingByEventId.entries()]
    .map(([eventId, ts]) => ({ eventId, at: ts }))
    .sort((a, b) => a.at - b.at || (a.eventId < b.eventId ? -1 : a.eventId > b.eventId ? 1 : 0))

  return { batches, deferred, exhausted, waiting, items }
}

/**
 * SEC-01（设计裁定 §2）：递归剥离「调用方自带证据」键——键名大小写不敏感**精确**匹配
 * evidence / receipt（evidenceClass 等前缀键不动）。返回 {value（剥离并重建的纯数据树）,
 * dropped:[键路径]}（如 'payload.receipt' / 'payload.a.evidence' / 'payload.list.0.Receipt'；
 * 只记路径不记值）。非纯对象节点（Date 等）原引用透传——本函数用于检测，记录本体仍由
 * gate-center 的 structuredClone 生成。
 */
export function stripEvidenceLikeKeys(value) {
  const dropped = []
  const walk = (node, prefix) => {
    if (Array.isArray(node)) {
      return node.map((item, index) => walk(item, prefix === '' ? String(index) : `${prefix}.${index}`))
    }
    if (isPlainObject(node)) {
      const out = {}
      for (const key of Object.keys(node)) {
        const path = prefix === '' ? key : `${prefix}.${key}`
        const lower = key.toLowerCase()
        if (lower === 'evidence' || lower === 'receipt') {
          dropped.push(path)
          continue
        }
        out[key] = walk(node[key], path)
      }
      return out
    }
    return node
  }
  return { value: walk(value, ''), dropped }
}

/**
 * SEC-04（设计裁定 §2）：settle 回执投影——answered 行的 receipt 只保留
 * hostApprovalRef / panelReceiptId 两键（缺键不写；非字符串值不写）。
 * receipt 缺失 / 非对象 → null（与「无回执」同观测）。
 */
export function projectReceipt(receipt) {
  if (!isPlainObject(receipt)) return null
  const out = {}
  if (nonEmptyString(receipt.hostApprovalRef)) out.hostApprovalRef = receipt.hostApprovalRef
  if (nonEmptyString(receipt.panelReceiptId)) out.panelReceiptId = receipt.panelReceiptId
  return out
}

export { DELIVERY_POLICY_DEFAULT, URGENCY_RANK }
