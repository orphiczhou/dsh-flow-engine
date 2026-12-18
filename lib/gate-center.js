// URE P0 · T-U19-P 通知中心接口面（gate-center）
// 契约源：docs/21 §2.3（通知中心 MVP 接口）+ 任务书 tmp/ure-t-u19p/lead-brief.md §1.2。
// 纪律：零 I/O（内存态）；不 import 宿主 / 内核（引擎经 engineResolver() 运行时解析，node:crypto 允许）；
//       明文能力令牌（publish / settle / writer / digest 令牌）永不进入记录、rejects 留痕与日志。
//
// 口径注记（已按验收判据收敛，README「口径偏离」节登记）：
//   任务书 §1.2 ① 将 capability 列入「非空字符串」形状检查，但 §4 U-21-a（空令牌 →
//   E_CAPABILITY_DENIED + rejects() 一条）与 §5 M1（关掉 capability 校验 → 无令牌发布成功
//   → U-21-a/b/d/g 红）要求空 / 缺失令牌走鉴权短路而非形状短路。本实现按用例映射执行：
//   capability 不做形状硬拒，任何缺失 / 空 / 错值都在鉴权步经常量时间比对失败 →
//   E_CAPABILITY_DENIED + rejects 留痕。U-21-e 的形状负例（缺 dedupKey / attempt 非正整 /
//   eventId 非串）不含 capability，与此自洽。
// ②（Lead 2026-12-08 验收 C1）：settle 不再接受调用方整份 draft——证据唯一出具者 = 构造期登记的
//   通道适配器 channels[via]({runId, gateId, record, context})，且适配器只能出具自己通道的
//   证据（evidence.channel === via，否则 E_USAGE 零副作用）。draft 由中心组装：
//   { eventId: record.eventId, decision, rationale?, amendVars?, ...evidence }。
//   成功返回体收窄为 { ok, result, run: { runId, status } }（C2：不给调用方节点输出/变量面）。
//   rejects 留痕环形上限 1024（C3：丢最旧保最新；items 不设上限——README 残留）。

// ③（T-U12a，Lead 2026-12-08 放行）：publish / settle 可挂持久化账本 store（lib/gate-center-store.js）；
//   store === null 时本文件行为与 T-U19-P（4922bbc）逐字一致（既有 ure-gate-center-api.test.mjs 证明）。
//   带 store 的 publish 额外必填 source.path / payload.questionDigest / payload.choicesDigest /
//   payload.planId（B1 绑定需要，缺失 E_USAGE 零写入）；成功后记录补 store 计算的
//   payloadDigest / requestDigest / coreSha256，并对 jsonl sink 记 delivered（文件 JSONL 兜底即账本本身）。
//   settle ④ 后插一步：带 store 且 store.answeredOf(eventId) 已存在 → stray/duplicate + 既有裁决
//   （置于 capabilitiesOf 调用之后、null 短路之前——重启后引擎无视图不误报 unavailable，README 口径节）；
//   ⑦ 引擎 applySettlement 成功后才 store.appendAnswered（R4：先引擎后 answered；落账失败只告警，
//   C8 类不一致）。draft 展开序改为 { ...evidence, eventId, decision, …rationale?, …amendVars? }——
//   适配器不得覆盖调用方 decision / eventId / rationale / amendVars（用例 U-26-l；store===null 时
//   可观察行为不变：既有通道证据不含这四个键）。
import { createHash, timingSafeEqual } from 'node:crypto'
// T-U25：通知投递去重 / 退避 / 合并纯函数库（零 I/O，不 import 内核 / 宿主）。
import {
  floodBackoffOf,
  nextRetryAt,
  planDelivery,
  projectReceipt,
  stripEvidenceLikeKeys,
  normalizeDeliveryPolicy,
} from './notify-delivery.js'

const PENDING = 'pending'
const SETTLED = 'settled'
const DENIED_REASON = 'capability-denied'
// T-U12a：store 账本追加被绑定校验拒绝（伪造通知）的 rejects 留痕原因（同 4 键形状）。
const FORGED_REASON = 'forged-notification'
// T-U12a：文件 JSONL 兜底 sink 名（published 落账即完成该 sink 投递）。
const JSONL_SINK = 'jsonl'
const REJECT_DECISION = 'reject'
const REJECTS_CAP = 1024
// 与内核 src/capability.js SETTLEMENT_DECISIONS 同源闭集（冻结 docs/20/21；本文件不 import 内核）。
const SETTLE_DECISIONS = ['approve', 'reject', 'amend']

function isPlainObject(value) {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

function fail(code, message, details) {
  const error = new Error(message)
  error.code = code
  if (details !== undefined) error.details = details
  throw error
}

function nonEmptyString(value) {
  return typeof value === 'string' && value.length > 0
}

// §1.2 ②：两侧先 sha256 再 timingSafeEqual，避免长度泄漏。
function timingSafeEqualStrings(a, b) {
  const da = createHash('sha256').update(String(a ?? '')).digest()
  const db = createHash('sha256').update(String(b ?? '')).digest()
  return timingSafeEqual(da, db)
}

function clone(value) {
  return value === undefined ? undefined : structuredClone(value)
}

// §1.2 ①：形状检查（capability 除外——见文件头口径注记）。
function shapeProblemsOf(input) {
  const problems = []
  if (!nonEmptyString(input.eventId)) problems.push('eventId')
  if (!isPlainObject(input.source) || !nonEmptyString(input.source?.runId)) problems.push('source.runId')
  if (!isPlainObject(input.payload)) {
    problems.push('payload')
  } else {
    if (!nonEmptyString(input.payload.gateId)) problems.push('payload.gateId')
    if (!Number.isInteger(input.payload.attempt) || input.payload.attempt < 1) problems.push('payload.attempt')
  }
  if (!nonEmptyString(input.dedupKey)) problems.push('dedupKey')
  return problems
}

/**
 * 创建通知中心接口面实例。
 * @param {{ engineResolver: () => any, channels: Record<string, (args: { runId: string, gateId: string, record: any, context?: any }) => any>, log?: (level: string, message: string, details?: any) => void, clock?: () => number, store?: any, engineFingerprint?: () => string | null }} config
 *   engineResolver：同步返回引擎（适配层 createEngine() 实例或等价面）；每次 publish / settle 重新解析。
 *   channels：必填通道适配器表（键 = 通道名，值 = 函数）；适配器在 settle 时出具证据
 *     { source, channel, actor, receipt?, ... }，且只能出具自己通道（channel === 注册名）。
 *     空对象合法 = 任何 via 都未登记（settle 一律 E_USAGE，fail-closed）。
 *   log：可选日志回调（永不接收令牌明文）；clock：可选时钟注入。
 *   store：可选持久化账本（lib/gate-center-store.js 实例，T-U12a）；null/缺省 = 内存态（T-U19-P 行为）。
 *   engineFingerprint：可选 () => 引擎指纹（T-U12a 预留参数——账本侧同签名；gate-center 自身
 *     不消费，store 的 coreSha256 由 store 自己的 engineFingerprint 选项计算）。
 *   deliveryPolicy（T-U25）：可选投递策略覆盖（normalizeDeliveryPolicy 闭集校验——构造期
 *     E_USAGE，不静默钳制）；缺省 DELIVERY_POLICY_DEFAULT。
 *   timers（T-U25）：可选定时器端口 { set, clear }（缺省 null = 纯拉模式，redeliver 仅靠
 *     调用方驱动）；给了就必须是函数对，否则构造期 E_USAGE{problems:['timers']}。
 * @returns {{ publish: (input: any) => any, settle: (args: { runId: string, gateId: string, via: string, decision: 'approve' | 'reject' | 'amend', rationale?: string, amendVars?: Record<string, unknown>, context?: any, options?: any }) => Promise<any>, items: (filter?: { runId?: string }) => any[], rejects: () => any[], registerSink: (sink: { name: string, deliver: (item: any) => Promise<{ ok: boolean, reason?: string }> | any }) => { registered: string }, redeliver: (args?: { now?: number, detail?: boolean }) => Promise<{ items: number, delivered: number, failed: number } | { items: number, delivered: number, failed: number, deferred: any[], exhausted: any[], digests: number, traceFailed: any[], failures: any[] }>, dispose: () => { disposed: boolean }, storeState: () => any, discrepancies: () => any[] }}
 */
export function createGateCenter({ engineResolver, channels, log, clock, store = null, engineFingerprint = () => null, deliveryPolicy, timers = null } = {}) {
  const configProblems = []
  if (typeof engineResolver !== 'function') configProblems.push('engineResolver')
  if (!isPlainObject(channels)) {
    configProblems.push('channels')
  } else {
    for (const [name, adapter] of Object.entries(channels)) {
      if (typeof adapter !== 'function') configProblems.push(`channels.${name}`)
    }
  }
  if (log !== undefined && typeof log !== 'function') configProblems.push('log')
  if (clock !== undefined && typeof clock !== 'function') configProblems.push('clock')
  // T-U12a：store 可选（null/缺省 = 内存态）；非 null 须为对象（方法契约由 gate-center-store 自验）。
  if (store !== null && store !== undefined && !isPlainObject(store)) configProblems.push('store')
  if (engineFingerprint !== undefined && typeof engineFingerprint !== 'function') {
    configProblems.push('engineFingerprint')
  }
  // T-U25：投递策略闭集校验（非法只进 configProblems —— 构造期 E_USAGE，不静默钳制 / 不静默缺省）。
  const policyResult = normalizeDeliveryPolicy(deliveryPolicy)
  if (policyResult.problems.length > 0) configProblems.push(...policyResult.problems)
  // T-U25：定时器端口可选（null/缺省 = 纯拉模式）；给了就必须是 { set, clear } 函数对。
  let timerPort = null
  if (timers !== null && timers !== undefined) {
    if (!isPlainObject(timers) || typeof timers.set !== 'function' || typeof timers.clear !== 'function') {
      configProblems.push('timers')
    } else {
      timerPort = timers
    }
  }
  if (configProblems.length > 0) {
    fail('E_USAGE', `gate-center 配置非法：${configProblems.join(' / ')}`, { problems: configProblems })
  }
  const policy = policyResult.policy
  const logSafe = log ?? (() => {})
  const now = clock ?? (() => Date.now())
  const records = []
  const denied = []
  const sinks = {}

  function findRecord(runId, gateId) {
    return records.find((r) => r.source?.runId === runId && r.payload?.gateId === gateId) ?? null
  }

  // §1.2 ②：鉴权委托内核（经 engineResolver()）。无 capabilitiesOf（builtin 兜底）→ fail-closed，
  // 不写 rejects（留痕只挂在「view 缺失 / 令牌不等」分支）。
  function authorizedEngineOf(input) {
    const engine = engineResolver()
    if (engine == null || typeof engine.capabilitiesOf !== 'function') {
      fail('E_CAPABILITY_DENIED', 'gate-center publish：引擎无 capabilitiesOf（fail-closed）', {
        runId: input.source.runId,
        gateId: input.payload.gateId,
        reason: 'no-capability',
      })
    }
    const view = engine.capabilitiesOf(input.source.runId)
    if (view == null || view.publish == null || !timingSafeEqualStrings(view.publish, input.capability)) {
      // C3：留痕环形上限 1024——丢最旧保最新（items 不设上限，见 README 残留）。
      if (denied.length >= REJECTS_CAP) denied.shift()
      denied.push({ at: now(), runId: input.source.runId, gateId: input.payload.gateId, reason: DENIED_REASON })
      logSafe('warn', 'gate-center publish 拒绝：能力令牌不匹配', {
        runId: input.source.runId,
        gateId: input.payload.gateId,
        reason: DENIED_REASON,
      })
      fail('E_CAPABILITY_DENIED', 'gate-center publish：能力令牌不匹配', {
        runId: input.source.runId,
        gateId: input.payload.gateId,
        reason: DENIED_REASON,
      })
    }
    return engine
  }

  // §1.2 publish：① 形状 → ② 鉴权（常量时间）→ ③ dedupKey 幂等 → ④ 入库（不存令牌）。
  // T-U12a：带 store 时 ① 追加 B1 绑定字段必填；④ 入库前 store.appendPublished 落账
  // （E_GATE_STRAY → rejects 留痕后原样抛出；E_JOURNAL_CORRUPT / E_RUN_LOCKED 原样抛出），
  // 成功后记录补 store 计算的 payloadDigest / requestDigest / coreSha256，并对 jsonl sink
  // 记 delivered（文件 JSONL 兜底即账本本身；留痕失败只告警，C8 类对账项）。
  function publish(input) {
    if (!isPlainObject(input)) {
      fail('E_USAGE', 'gate-center publish：入参必须是对象', { problems: ['input'] })
    }
    const problems = shapeProblemsOf(input)
    if (store !== null) {
      // B1 绑定字段必填（带 store 的 publish；缺失 E_USAGE 零写入——任务书 §1.4）。
      if (!nonEmptyString(input.source?.path)) problems.push('source.path')
      if (!nonEmptyString(input.payload?.questionDigest)) problems.push('payload.questionDigest')
      if (!nonEmptyString(input.payload?.choicesDigest)) problems.push('payload.choicesDigest')
      if (input.payload != null && input.payload.planId !== null && !nonEmptyString(input.payload.planId)) {
        problems.push('payload.planId')
      }
    }
    if (problems.length > 0) {
      // 形状非法 → 零记录零留痕。
      fail('E_USAGE', `gate-center publish：形状非法（${problems.join(' / ')}）`, { problems })
    }
    authorizedEngineOf(input)
    // F6（补丁轮，R3 伪造判定）：入参顶层出现 evidence / receipt（含大小写变体）→ 调用方自带证据，
    // 判伪造不再静默丢弃——failed{forged-notification} 留痕（store 侧过 F3 软令牌扫描）+ E_GATE_STRAY。
    // source 键不在此列（引擎身份派生，白名单构造已覆盖——README 口径节注记）。
    const smuggledKey = Object.keys(input).find(
      (key) => key.toLowerCase() === 'evidence' || key.toLowerCase() === 'receipt',
    )
    if (smuggledKey !== undefined) {
      if (store !== null) {
        try {
          store.appendFailed({
            eventId: input.eventId,
            reason: FORGED_REASON,
            detail: 'caller-evidence',
            gateId: input.payload.gateId,
            runId: input.source.runId,
            dedupKey: input.dedupKey,
          })
        } catch (failedError) {
          // 留痕写不进账本（只读 / corrupted / 令牌前缀拒写）——不改变主判定（E_GATE_STRAY），只告警。
          logSafe('warn', 'gate-center publish：伪造留痕 appendFailed 失败', {
            runId: input.source.runId,
            gateId: input.payload.gateId,
            reason: failedError?.code ?? null,
          })
        }
      }
      if (denied.length >= REJECTS_CAP) denied.shift()
      denied.push({ at: now(), runId: input.source.runId, gateId: input.payload.gateId, reason: FORGED_REASON })
      logSafe('warn', 'gate-center publish 拒绝：调用方自带 evidence/receipt（判伪造）', {
        runId: input.source.runId,
        gateId: input.payload.gateId,
        reason: FORGED_REASON,
      })
      fail('E_GATE_STRAY', 'gate-center publish：调用方自带 evidence/receipt（判伪造，证据只能出自通道适配器）', {
        detail: 'caller-evidence',
        gateId: input.payload.gateId,
        runId: input.source.runId,
        dedupKey: input.dedupKey,
      })
    }
    // T-U25 SEC-01（嵌套面）：payload 内层递归剥离调用方自带 evidence / receipt（大小写不敏感
    // 精确匹配；evidenceClass / receipts 前缀等近似键不动）。出现即判伪造：与顶层夹带同口径
    // failed{forged-notification, detail:'nested-caller-evidence'} + rejects 留痕 + E_GATE_STRAY
    // （零记录；store===null 同判）。只记键路径，不记值。
    const { dropped: nestedEvidenceDropped } = stripEvidenceLikeKeys(input.payload)
    if (nestedEvidenceDropped.length > 0) {
      if (store !== null) {
        try {
          store.appendFailed({
            eventId: input.eventId,
            reason: FORGED_REASON,
            detail: 'nested-caller-evidence',
            gateId: input.payload.gateId,
            runId: input.source.runId,
            dedupKey: input.dedupKey,
          })
        } catch (failedError) {
          logSafe('warn', 'gate-center publish：伪造留痕 appendFailed 失败', {
            runId: input.source.runId,
            gateId: input.payload.gateId,
            reason: failedError?.code ?? null,
          })
        }
      }
      if (denied.length >= REJECTS_CAP) denied.shift()
      denied.push({ at: now(), runId: input.source.runId, gateId: input.payload.gateId, reason: FORGED_REASON })
      logSafe('warn', 'gate-center publish 拒绝：payload 嵌套 evidence/receipt（判伪造）', {
        runId: input.source.runId,
        gateId: input.payload.gateId,
        reason: FORGED_REASON,
        dropped: nestedEvidenceDropped.slice(),
      })
      fail('E_GATE_STRAY', 'gate-center publish：payload 嵌套调用方证据（判伪造，证据只能出自通道适配器）', {
        detail: 'nested-caller-evidence',
        dropped: nestedEvidenceDropped.slice(),
        gateId: input.payload.gateId,
        runId: input.source.runId,
        dedupKey: input.dedupKey,
      })
    }
    const existing = records.find((r) => r.dedupKey === input.dedupKey)
    if (existing) {
      // §1.2 ③：同 dedupKey → 返回既有记录，不新建不改。
      return clone(existing)
    }
    const publishedAt = now()
    // T-U25 洪泛退避（C2 / R9）：同 runId 在 (publishedAt−windowMs, publishedAt] 窗口内既有记录数
    // rate（不含本条）；档位 = rate−(mergeThreshold−1) 延迟起步。内存 records 为源——重启后重入的
    // 记录不回填 rate（窗口语义跨重启不精确，README 残留登记）。
    const rate = records.filter(
      (r) =>
        r.source?.runId === input.source.runId &&
        Number.isFinite(r.publishedAt) &&
        r.publishedAt > publishedAt - policy.windowMs &&
        r.publishedAt <= publishedAt,
    ).length
    const backoff = floodBackoffOf({ publishedAt, rate, deadline: input.deadline, policy })
    const record = {
      eventId: input.eventId,
      source: clone(input.source),
      kind: input.kind,
      title: input.title,
      body: input.body,
      urgency: input.urgency,
      deadline: input.deadline,
      ttl: input.ttl,
      choices: clone(input.choices),
      payload: clone(input.payload),
      replyTo: clone(input.replyTo),
      dedupKey: input.dedupKey,
      publishedAt,
      status: PENDING,
      // T-U25：投递门线（纯数据，随行透传 / 落账）：notBefore 之前 planDelivery 不投。
      delivery: { backoffLevel: backoff.backoffLevel, notBefore: backoff.notBefore },
    }
    if (store !== null) {
      let appendResult
      try {
        appendResult = store.appendPublished(record)
      } catch (error) {
        if (error != null && error.code === 'E_GATE_STRAY') {
          if (denied.length >= REJECTS_CAP) denied.shift()
          denied.push({ at: now(), runId: input.source.runId, gateId: input.payload.gateId, reason: FORGED_REASON })
          logSafe('warn', 'gate-center publish 拒绝：伪造通知（绑定校验不过）', {
            runId: input.source.runId,
            gateId: input.payload.gateId,
            reason: FORGED_REASON,
          })
        }
        throw error
      }
      record.payloadDigest = appendResult.payloadDigest
      record.requestDigest = appendResult.requestDigest
      record.coreSha256 = appendResult.coreSha256
      if (appendResult.deduplicated === true) {
        // C1：同 dedupKey（或同 eventId）且内容一致 → 幂等返回既有 eventId（记录重入内存，不新增行）。
        record.eventId = appendResult.eventId
      }
      try {
        store.appendDelivered({ eventId: record.eventId, sink: JSONL_SINK })
      } catch (deliveryError) {
        // published 行已落盘（文件 JSONL 投递本身已达成）；delivered 留痕失败只告警。
        // T-U25：细节只记 code（同 redeliver 口径）——消息文本可能含路径 / 环境串。
        logSafe('warn', 'gate-center publish：jsonl sink delivered 留痕失败', {
          eventId: record.eventId,
          reason: deliveryError?.code ?? null,
        })
      }
    }
    records.push(record)
    // R1-P2-5：洪泛退避的记录发布即排程（timers 模式）——notBefore 在未来才排；已有更早排程
    // 不动；纯拉模式（无 timers 端口）/ dispose 后不排。被退避的通知到点由 fireDeliveryTimer
    // 自动补投，不必等外部来拉。纯数据口径不变（delivery 门线仍由 planDelivery 判定）。
    schedulePublishBackoff(backoff.notBefore, publishedAt)
    logSafe('info', 'gate-center publish 创建通知', {
      runId: input.source.runId,
      gateId: input.payload.gateId,
      eventId: input.eventId,
    })
    return clone(record)
  }

  // settle（Lead 2026-12-08 验收 C1）：
  //   ① 形状：via 非空串且 channels[via] 已登记；decision ∈ {approve, reject, amend}
  //     → 否则 E_USAGE{problems} 零副作用（不触引擎 / 不调适配器 / 记录不动）
  //   ② 无记录 → stray/not-found（不调引擎）→ ③ 非 pending → stray/duplicate（不调引擎）
  //   → ④ 无能力视图（run 不在本进程 / 已终态）→ stray/unavailable（不调引擎）
  //   ⑤ 通道适配器 channels[via]({ runId, gateId, record: clone(record), context }) 出具 evidence
  //     （适配器抛错原样透传）；evidence 须为对象且 evidence.channel === via（通道自证：
  //     面板适配器不能出具 host 证据，反之亦然）→ 否则 E_USAGE{problems:['channel']} 零副作用
  //   ⑥ draft = { eventId: record.eventId, decision, rationale?, amendVars?, ...evidence }
  //     （rationale / amendVars 仅在入参不为 undefined 时带上；context 原样透传给适配器）
  //     → prepareSettlement(runId, gateId, record.payload, draft) 归一 envelope（同步抛错原样透传）
  //     + applySettlement(runId, packet.settleCapability, packet.envelope, options)
  //   ⑦ E_GATE_STRAY → 归一 stray；其它错误原样透传 → ⑧ 成功 → 记录收口 settled；
  //     返回体收窄 { ok, result, run: { runId, status } }（C2：runId/status 取自 applySettlement
  //     返回值，取不到给 null——不给调用方节点输出 / 变量泄漏面）。
  // T-U12a：从 store 的 published payload 重建内存记录（重启后 settle 定位用）。
  // 状态取自账本：answeredOf 命中 → settled（带既有裁决）；否则 pending。
  function rehydrateRecord(stored) {
    const answered = store.answeredOf(stored.eventId)
    return {
      eventId: stored.eventId,
      source: clone(stored.source),
      kind: stored.kind,
      title: stored.title,
      body: stored.body,
      urgency: stored.urgency,
      deadline: stored.deadline,
      ttl: stored.ttl,
      choices: clone(stored.choices),
      payload: clone(stored.payload),
      replyTo: clone(stored.replyTo),
      dedupKey: stored.dedupKey,
      publishedAt: stored.publishedAt,
      // T-U25：投递门线随 published 行重入（老行无 delivery → 不带键，planDelivery 回退 publishedAt）。
      ...(isPlainObject(stored.delivery) ? { delivery: clone(stored.delivery) } : {}),
      payloadDigest: stored.payloadDigest,
      requestDigest: stored.requestDigest,
      coreSha256: stored.coreSha256,
      status: answered != null ? SETTLED : PENDING,
      ...(answered != null ? { settledAt: answered.at, decision: answered.decision } : {}),
    }
  }

  async function settle(args) {
    if (!isPlainObject(args)) {
      fail('E_USAGE', 'gate-center settle：入参必须是对象', { problems: ['input'] })
    }
    const { runId, gateId, via, decision, rationale, amendVars, context, options } = args
    const shape = []
    if (!nonEmptyString(via) || typeof channels[via] !== 'function') shape.push('via')
    if (!SETTLE_DECISIONS.includes(decision)) shape.push('decision')
    // T-U25 SEC-05：settle 入参顶层出现 evidence / receipt（大小写不敏感）= 调用方自带证据，
    // 形状期即拒（与 via/decision 同一 E_USAGE{problems}）——不触引擎 / 不调适配器 / 不写账本（零 I/O），
    // 只 rejects 留痕 reason:'caller-evidence'。
    const settleSmuggledKey = Object.keys(args).find(
      (key) => key.toLowerCase() === 'evidence' || key.toLowerCase() === 'receipt',
    )
    if (settleSmuggledKey !== undefined) {
      shape.push(settleSmuggledKey)
      if (denied.length >= REJECTS_CAP) denied.shift()
      denied.push({
        at: now(),
        runId: nonEmptyString(runId) ? runId : null,
        gateId: nonEmptyString(gateId) ? gateId : null,
        reason: 'caller-evidence',
      })
    }
    if (shape.length > 0) {
      fail('E_USAGE', `gate-center settle：形状非法（${shape.join(' / ')}）`, { problems: shape })
    }
    let record = nonEmptyString(runId) && nonEmptyString(gateId) ? findRecord(runId, gateId) : null
    if (record == null && store !== null && nonEmptyString(runId) && nonEmptyString(gateId)) {
      // T-U12a：重启后（本进程内存无记录）从 store 定位 published 行并重入内存。
      const stored = store.publishedOf(runId, gateId)
      if (stored != null) {
        record = rehydrateRecord(stored)
        records.push(record)
      }
    }
    if (record == null) {
      return { ok: false, result: 'stray', reason: 'not-found' }
    }
    if (record.status !== PENDING) {
      // T-U12a：带 store 时补既有裁决（U-13-b：stray/duplicate + decision）。
      const answered = store !== null ? store.answeredOf(record.eventId) : null
      return {
        ok: false,
        result: 'stray',
        reason: 'duplicate',
        ...(answered != null ? { decision: answered.decision } : {}),
      }
    }
    const engine = engineResolver()
    const view = engine != null && typeof engine.capabilitiesOf === 'function' ? engine.capabilitiesOf(runId) : null
    // T-U12a（任务书 §1.4 ④）：capabilitiesOf 调用之后、null 短路之前——带 store 且账本已答
    // → stray/duplicate + 既有裁决（重启后引擎无视图不误报 unavailable；README 口径节）。
    if (store !== null) {
      const answered = store.answeredOf(record.eventId)
      if (answered != null) {
        return { ok: false, result: 'stray', reason: 'duplicate', decision: answered.decision }
      }
    }
    if (view == null) {
      return { ok: false, result: 'stray', reason: 'unavailable' }
    }
    // ⑤ 证据唯一出具者：构造期登记的通道适配器。调用方不能自带 evidence / receipt / source。
    const evidence = channels[via]({ runId, gateId, record: clone(record), context })
    if (!isPlainObject(evidence) || evidence.channel !== via) {
      fail('E_USAGE', 'gate-center settle：通道自证失败（evidence.channel !== via）', { problems: ['channel'] })
    }
    // ⑥ draft 由中心组装（T-U12a 微调展开序）：{ ...evidence, eventId, decision, …rationale?, …amendVars? }
    //    ——适配器不得覆盖调用方的 decision / eventId / rationale / amendVars；evidence 的
    //    source / channel / actor / receipt 原样进 draft（用例 U-26-l 锁定）。
    const draft = {
      ...clone(evidence),
      eventId: record.eventId,
      decision,
      ...(rationale !== undefined ? { rationale } : {}),
      ...(amendVars !== undefined ? { amendVars } : {}),
    }
    const packet = engine.prepareSettlement(runId, gateId, record.payload, draft)
    // F1（补丁轮，P0）：answered 落账失败（E_RUN_LOCKED / E_JOURNAL_CORRUPT / 磁盘异常）时引擎已
    // applied——返回 ok:false 会诱导调用方重试（重试必 stray/重复）；静默 ok:true 又掩盖 C8 不一致。
    // 口径：仍 ok:true，返回体追加 receiptRecorded:false + warnings（正常路径逐键不变）。
    let receiptRecorded = true
    try {
      const applied = await engine.applySettlement(runId, packet.settleCapability, packet.envelope, options)
      if (store !== null) {
        // R4：先引擎后 answered。source / channel / actor / receipt 只取自 evidence；decision
        // 取自 draft（envelope.decision）；requestDigest 取自记录（store 侧回退 published 行）。
        try {
          store.appendAnswered({
            eventId: record.eventId,
            decision: packet.envelope.decision,
            source: evidence.source,
            channel: evidence.channel,
            actor: evidence.actor,
            // T-U25 SEC-04：回执入库只留白名单键 { hostApprovalRef, panelReceiptId }（缺键/非串值不写，
            // 其余键如 nonce / actorNote 不落账本）；draft 仍带完整 evidence——内核 envelope / gate/decided 不受影响。
            receipt: projectReceipt(evidence.receipt),
            requestDigest: record.requestDigest,
            at: now(),
          })
        } catch (answeredError) {
          // F1：引擎已 applied（执行面真源），回执未持久化——error 级告警（C8 对账入口），
          // 细节只记 runId / gateId / eventId / error.code。
          receiptRecorded = false
          logSafe('error', 'gate-center settle：answered 落账失败（引擎已 applied，回执未持久化）', {
            runId,
            gateId,
            eventId: record.eventId,
            reason: answeredError?.code ?? null,
          })
        }
      }
      record.status = SETTLED
      record.settledAt = now()
      record.decision = packet.envelope.decision
      // result 映射与内核 gate/applied 同公式（engine.js：decision === 'reject' ? 'rejected' : 'resumed'）。
      const result = packet.envelope.decision === REJECT_DECISION ? 'rejected' : 'resumed'
      logSafe('info', 'gate-center settlement 已应用', { runId, gateId, result })
      const appliedRun = isPlainObject(applied) ? applied : null
      const appliedRunId = appliedRun !== null && typeof appliedRun.runId === 'string' ? appliedRun.runId : null
      const appliedStatus = appliedRun !== null && typeof appliedRun.status === 'string' ? appliedRun.status : null
      return {
        ok: true,
        result,
        run: { runId: appliedRunId, status: appliedStatus },
        // F1：仅回执未持久化时追加（正常路径返回体逐键不变——不新增任何键）。
        ...(receiptRecorded === false ? { receiptRecorded: false, warnings: ['answered-not-persisted'] } : {}),
      }
    } catch (error) {
      if (error != null && error.code === 'E_GATE_STRAY') {
        const details = error.details ?? {}
        logSafe('warn', 'gate-center settlement stray', { runId, gateId, reason: details.reason })
        return { ok: false, result: 'stray', reason: details.reason, detail: details.detail, error }
      }
      throw error
    }
  }

  // §1.2：只读列表——深拷贝，永不含令牌（记录本就不存令牌）。
  function items(filter = {}) {
    const runId = filter?.runId
    const list = runId === undefined ? records.slice() : records.filter((r) => r.source?.runId === runId)
    return list.map((record) => clone(record))
  }

  // §1.2：鉴权拒绝留痕——只读副本，不含令牌明文（构造时即不存）。
  function rejects() {
    return denied.map((entry) => clone(entry))
  }

  // ————— T-U12a：sink 注册与持久化重投（C3） + store 只读透传 —————

  // §1.4：注册投递 sink（同名覆盖；deliver(item) → { ok, reason? }，可为 async）。
  function registerSink(sink) {
    if (!isPlainObject(sink)) {
      fail('E_USAGE', 'gate-center registerSink：入参必须是对象', { problems: ['input'] })
    }
    const problems = []
    if (!nonEmptyString(sink.name)) problems.push('name')
    if (typeof sink.deliver !== 'function') problems.push('deliver')
    if (problems.length > 0) {
      fail('E_USAGE', `gate-center registerSink：形状非法（${problems.join(' / ')}）`, { problems })
    }
    sinks[sink.name] = sink.deliver
    return { registered: sink.name }
  }

  // §1.4 redeliver（C3 + T-U25）：去重（已投跳过 / 幂等留痕）→ 退避（失败行 attempt 序 →
  // 指数延迟 → 4 次后标记耗尽不再重试）→ 合并（同 run 同窗口 ≥ mergeThreshold 张 → 一张
  // 摘要卡一次 deliver）→ 门线（delivery.notBefore / retryAt 到点才投）→ 定时器（可选端口；
  // 缺省纯拉模式）。失败行 reason 记 sink 自报值（U-13-d 兼容）；无自报 / 适配器抛错 →
  // 'delivery-failed'（投递索引按「带 sink 的 failed 行」识别，R1-P0-1）。留痕失败（F9）不中断循环。
  async function redeliver({ now: at, detail } = {}) {
    if (deliveryRunning) {
      // T-U25 重入保护：在途调用负责本轮投递与排程；并发调用返回零效应。
      return { items: 0, delivered: 0, failed: 0 }
    }
    deliveryRunning = true
    try {
      if (store === null) {
        return { items: 0, delivered: 0, failed: 0 }
      }
      const storeNow = store.state()
      if (storeNow?.corrupted === true) {
        fail('E_JOURNAL_CORRUPT', 'gate-center redeliver：账本 corrupted（fail-closed 不投递）', {
          lastError: storeNow.lastError ?? null,
        })
      }
      if (storeNow?.readOnly === true) {
        fail('E_RUN_LOCKED', 'gate-center redeliver：未持有单写者锁（只读降级不投递）', {})
      }
      const atNow = typeof at === 'number' && Number.isFinite(at) ? at : now()
      const sinkNames = Object.keys(sinks)
      // R1-P2-1：传 atNow（单一时钟口径）——不传原始 at，避免 store 侧回退到自己的 now() 造成双时钟。
      const candidates = store.redeliverable({ now: atNow, sinks: sinkNames })
      // T-U25：投递索引（账本为源）——已投 (eventId, sink) 集 + 带非空 sink 的 failed 行（退避 / 耗尽判定，R1-P0-1）。
      const deliveryState =
        typeof store.deliveryState === 'function' ? store.deliveryState() : { delivered: [], failures: [] }
      const deliveredRows = Array.isArray(deliveryState?.delivered) ? deliveryState.delivered : []
      const failureRows = Array.isArray(deliveryState?.failures) ? deliveryState.failures : []
      const plan = planDelivery({
        records: candidates,
        delivered: [
          // 候选项内嵌的 deliveredSinks 与账本索引合并（跨进程重投双保险）。
          ...candidates.flatMap((item) =>
            (Array.isArray(item.deliveredSinks) ? item.deliveredSinks : []).map((sink) => ({ eventId: item.eventId, sink })),
          ),
          ...deliveredRows,
        ],
        failures: failureRows,
        sinks: sinkNames,
        now: atNow,
        policy,
      })
      // (eventId, sink) → 既有失败行数（attempt 序基线；带 sink 的 failed 行，R1-P0-1）。
      const priorFailures = new Map()
      for (const row of failureRows) {
        const key = `${row.eventId}\u0000${row.sink}`
        priorFailures.set(key, (priorFailures.get(key) ?? 0) + 1)
      }
      let deliveredCount = 0
      let failedCount = 0
      let digests = 0
      const traceFailed = []
      const failuresDetail = []
      for (const batch of plan.batches) {
        if (batch.kind === 'digest') {
          // 合并投递：一张摘要卡 = 一次 deliver；成功 → 每成员 + 摘要卡各一条 delivered
          // （成员行 via=digest id，摘要卡行 eventId=合成 id + count）；失败 → 每成员一条
          // failed（与单张同退避口径，attempt 同步递增）。
          let outcome
          try {
            outcome = await sinks[batch.sink](clone(batch.digest))
          } catch (error) {
            outcome = { ok: false, reason: null, code: error?.code ?? null }
          }
          if (outcome != null && outcome.ok === true) {
            for (const member of batch.items) {
              try {
                store.appendDelivered({ eventId: member.eventId, sink: batch.sink, at: atNow, via: batch.via })
              } catch (deliveryError) {
                traceFailed.push({ eventId: member.eventId, sink: batch.sink, phase: 'delivered', code: deliveryError?.code ?? null })
                logSafe('warn', 'gate-center redeliver：delivered 留痕失败（继续补投）', {
                  eventId: member.eventId,
                  sink: batch.sink,
                  reason: deliveryError?.code ?? null,
                })
              }
            }
            try {
              store.appendDelivered({ eventId: batch.digestId, sink: batch.sink, at: atNow, count: batch.items.length })
            } catch (deliveryError) {
              traceFailed.push({ eventId: batch.digestId, sink: batch.sink, phase: 'delivered', code: deliveryError?.code ?? null })
              logSafe('warn', 'gate-center redeliver：digest 留痕失败（继续补投）', {
                eventId: batch.digestId,
                sink: batch.sink,
                reason: deliveryError?.code ?? null,
              })
            }
            deliveredCount += 1
            digests += 1
          } else {
            const reason = outcome != null && outcome.reason != null ? String(outcome.reason) : 'delivery-failed'
            const code = outcome != null && outcome.code != null ? String(outcome.code) : null
            for (const member of batch.items) {
              const prior = priorFailures.get(`${member.eventId}\u0000${batch.sink}`) ?? 0
              const attempt = prior + 1
              const nextRetryAtValue = nextRetryAt({ lastFailedAt: atNow, failedAttempts: attempt, policy })
              const row = { eventId: member.eventId, sink: batch.sink, reason, attempt, nextRetryAt: nextRetryAtValue, ...(code !== null ? { code } : {}) }
              failuresDetail.push(row)
              // F9：failed 留痕失败不中断——继续投后续批次。
              try {
                store.appendFailed({
                  eventId: member.eventId,
                  sink: batch.sink,
                  reason,
                  attempt,
                  nextRetryAt: nextRetryAtValue,
                  ...(code !== null ? { code } : {}),
                })
              } catch (failedError) {
                traceFailed.push({ eventId: member.eventId, sink: batch.sink, phase: 'failed', code: failedError?.code ?? null })
                logSafe('warn', 'gate-center redeliver：failed 留痕失败（继续补投）', {
                  eventId: member.eventId,
                  sink: batch.sink,
                  reason: failedError?.code ?? null,
                })
              }
            }
            failedCount += 1
          }
          continue
        }
        for (const item of batch.items) {
          let outcome
          try {
            outcome = await sinks[batch.sink](clone(item))
          } catch (error) {
            outcome = { ok: false, reason: null, code: error?.code ?? null }
          }
          if (outcome != null && outcome.ok === true) {
            // F9（补丁轮）：delivered 留痕失败（corrupted / 只读 / 磁盘）不中断补投循环——
            // 只告警继续（sink 已真投出；无 delivered 行则下次 redeliver 会再投，幂等由 sink 侧兜底）。
            try {
              store.appendDelivered({ eventId: item.eventId, sink: batch.sink, at: atNow })
            } catch (deliveryError) {
              traceFailed.push({ eventId: item.eventId, sink: batch.sink, phase: 'delivered', code: deliveryError?.code ?? null })
              logSafe('warn', 'gate-center redeliver：delivered 留痕失败（继续补投）', {
                eventId: item.eventId,
                sink: batch.sink,
                reason: deliveryError?.code ?? null,
              })
            }
            deliveredCount += 1
          } else {
            const reason = outcome != null && outcome.reason != null ? String(outcome.reason) : 'delivery-failed'
            const code = outcome != null && outcome.code != null ? String(outcome.code) : null
            const prior = priorFailures.get(`${item.eventId}\u0000${batch.sink}`) ?? 0
            const attempt = prior + 1
            // T-U25 退避：attempt 序 [1,2,3] → 60s/300s/900s；第 4 次失败 → nextRetryAt:null（耗尽）。
            const nextRetryAtValue = nextRetryAt({ lastFailedAt: atNow, failedAttempts: attempt, policy })
            const row = { eventId: item.eventId, sink: batch.sink, reason, attempt, nextRetryAt: nextRetryAtValue, ...(code !== null ? { code } : {}) }
            failuresDetail.push(row)
            // F9：failed 留痕失败同样不中断——继续投后续 sink / 后续项。
            try {
              store.appendFailed({
                eventId: item.eventId,
                sink: batch.sink,
                reason,
                attempt,
                nextRetryAt: nextRetryAtValue,
                ...(code !== null ? { code } : {}),
              })
            } catch (failedError) {
              traceFailed.push({ eventId: item.eventId, sink: batch.sink, phase: 'failed', code: failedError?.code ?? null })
              logSafe('warn', 'gate-center redeliver：failed 留痕失败（继续补投）', {
                eventId: item.eventId,
                sink: batch.sink,
                reason: failedError?.code ?? null,
              })
            }
            failedCount += 1
          }
        }
      }
      scheduleDeliveryTimer(plan, failuresDetail, atNow)
      logSafe('info', 'gate-center redeliver 完成', {
        items: plan.items,
        delivered: deliveredCount,
        failed: failedCount,
        digests,
      })
      return detail === true
        ? {
            items: plan.items,
            delivered: deliveredCount,
            failed: failedCount,
            deferred: plan.deferred,
            exhausted: plan.exhausted,
            digests,
            traceFailed,
            failures: failuresDetail,
          }
        : { items: plan.items, delivered: deliveredCount, failed: failedCount }
    } finally {
      deliveryRunning = false
      // R2-2（Lead 抽查）：在途期间定时器到点被丢弃（fireDeliveryTimer 置位）→
      // 结尾（scheduleDeliveryTimer 之后）补跑一次：delay 0、仍经 deliveryRunning
      // 串行、不重入；无 timers 端口 / 已 dispose 不补。R3-2：补跑句柄登记进 rerunHandle
      // （单独变量——刻意不进 deliveryTimerHandle / deliveryTimerScheduledFor，否则后续
      // schedulePublishBackoff 会用更晚的退避点把这次「立即补跑」替换掉、已到点条目被延迟）；
      // dispose 可清。回调开头先清句柄再判 disposed——dispose 后补跑不投递。
      if (rerunRequested) {
        rerunRequested = false
        if (timerPort !== null && !disposed) {
          rerunHandle = timerPort.set(
            () => {
              rerunHandle = null
              if (disposed) return
              fireDeliveryTimer()
            },
            0,
          )
        }
      }
    }
  }

  // ————— T-U25：可选定时器端口（缺省 null = 纯拉模式；不依赖宿主 setTimeout 面） —————

  let deliveryTimerHandle = null
  let deliveryTimerScheduledFor = null
  let deliveryRunning = false
  let disposed = false // R1-P2-5：dispose 后不再挂新定时器（在途句柄已被 clear）。
  let rerunRequested = false // R2-2：在途 redeliver 期间定时器到点被丢弃 → 结尾补跑一次。
  let rerunHandle = null // R3-2：R2-2 补跑句柄——单独登记（不进 deliveryTimerHandle），dispose 可清。

  function clearDeliveryTimer() {
    if (timerPort === null) return
    if (deliveryTimerHandle !== null) {
      const handle = deliveryTimerHandle
      deliveryTimerHandle = null
      deliveryTimerScheduledFor = null
      try {
        timerPort.clear(handle)
      } catch {
        // clear 失败不致命（端口自验）；不抛。
      }
    }
  }

  // 取 waiting / deferred / 失败行 nextRetryAt 中最早「未来时点」挂定时器；无未来时点 → 清。
  function scheduleDeliveryTimer(plan, failureRows, atNow) {
    // R3-1（F-R2-1）：dispose 后不再挂新定时器——外部 redeliver() 收尾也不自续（自续链会
    // 一直跑到重试耗尽，违反上方自述不变量「dispose 后不再挂新定时器」）；schedulePublishBackoff
    // 已有同款守卫。纯拉模式（timerPort === null）行为不变。
    if (timerPort === null || disposed) return
    let earliest = null
    const consider = (ts) => {
      if (typeof ts !== 'number' || !Number.isFinite(ts) || ts <= atNow) return
      if (earliest === null || ts < earliest) earliest = ts
    }
    for (const entry of plan?.waiting ?? []) consider(entry.at)
    for (const entry of plan?.deferred ?? []) consider(entry.at)
    for (const row of failureRows ?? []) consider(row.nextRetryAt)
    // R2-1（Lead 抽查）：在途 redeliver 的 plan 可能不含投递期间 publish 落账的退避点——
    // 已排程时点纳入候选；无任何未来时点才清句柄；同点原句柄不动（见下方 return）。
    if (deliveryTimerHandle !== null) consider(deliveryTimerScheduledFor)
    if (earliest === null) {
      clearDeliveryTimer()
      return
    }
    if (deliveryTimerHandle !== null && deliveryTimerScheduledFor === earliest) return
    clearDeliveryTimer()
    deliveryTimerScheduledFor = earliest
    deliveryTimerHandle = timerPort.set(
      () => {
        fireDeliveryTimer()
      },
      Math.max(0, earliest - atNow),
    )
  }

  // R1-P2-5：publish 落账后对洪泛退避记录排定时器——被退避的通知不必等外部来拉才投。
  // notBefore 在未来才排；已有更早（或同点）排程则不动；纯拉模式（无 timers 端口）/ dispose 后不排。
  function schedulePublishBackoff(notBefore, atNow) {
    if (timerPort === null || disposed) return
    if (typeof notBefore !== 'number' || !Number.isFinite(notBefore)) return
    if (notBefore <= atNow) return
    if (deliveryTimerHandle !== null && deliveryTimerScheduledFor !== null && deliveryTimerScheduledFor <= notBefore) return
    clearDeliveryTimer()
    deliveryTimerScheduledFor = notBefore
    deliveryTimerHandle = timerPort.set(
      () => {
        fireDeliveryTimer()
      },
      Math.max(0, notBefore - atNow),
    )
  }

  async function fireDeliveryTimer() {
    deliveryTimerHandle = null
    deliveryTimerScheduledFor = null
    if (deliveryRunning) {
      // R2-2（Lead 抽查）：在途 redeliver 拥有排程权（其 plan 可能不含本时点）→
      // 触发被丢弃时置位，由该次 redeliver 的 finally 补跑一次。
      rerunRequested = true
      return
    }
    try {
      await redeliver({ now: now(), detail: true })
    } catch (error) {
      logSafe('warn', 'gate-center 定时补投失败', { reason: error?.code ?? null })
    }
  }

  // 释放定时器端口句柄（幂等；纯拉模式 no-op）。R1-P2-5：置 disposed——此后 publish 不再挂新定时器。
  // R3-1：scheduleDeliveryTimer 入口同判——dispose 后外部 redeliver() 不再挂新定时器（不自续）。
  // R3-2：R2-2 补跑句柄（rerunHandle）一并清——dispose 之后尚未触发的补跑不再执行（回调自身
  // 亦有 disposed 守卫，双保险）。
  function dispose() {
    disposed = true
    clearDeliveryTimer()
    if (rerunHandle !== null) {
      const handle = rerunHandle
      rerunHandle = null
      try {
        if (timerPort !== null) timerPort.clear(handle)
      } catch {
        // clear 失败不致命（端口自验）；不抛。
      }
    }
    return { disposed: true }
  }

  // §1.4：只读透传（store === null → storeState() 为 null / discrepancies() 为空数组）。
  function storeState() {
    return store === null ? null : store.state()
  }

  function discrepancies() {
    return store === null ? [] : store.discrepancies()
  }

  return { publish, settle, items, rejects, registerSink, redeliver, dispose, storeState, discrepancies }
}
