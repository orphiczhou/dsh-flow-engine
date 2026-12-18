// URE P0 · T-U12a（P-7）通知中心账本（gate-center-store）
// 契约源：任务书 tmp/ure-t-u12a/lead-brief.md §1.3（Lead 2026-12-08 放行）+ 冻结口径
//   docs/20 L92（中心账本 = JSONL + sha256 链 + 单写者；事件闭集恰为 published/delivered/answered/
//   expired/failed；中心账本只记投递生命周期，不是 gate 状态第二事实源；对账只告警不自动择一）
//   + docs/21 L106–123（待办表 <storageRoot>/gate-center/pending.jsonl append-only；重启先重放、
//   过滤过期、再投递、不重复投递；崩溃矩阵 P0 只做 C1/C3/C7/C8）。
// 纪律：
//   - 链 hash / payload hash 一律调 flow-core 公开导出（kernel.hashJournalEntry / kernel.digestOf；
//     src/journal.js:513「禁止复制第二套 hash body 逻辑」），不自写第二套实现；
//   - 明文令牌（pub1-/stl1-/wrt1-/dg1- 前缀）永不入账（docs/21 L36）——每次 append 前正则扫描；
//   - kernel 经 options 注入（生产 = core-adapter 挂载到引擎实例的字段；本文件不静态 import 内核）；
//   - sync I/O（Lead 裁定 R5：openSync('a') + writeSync + fsyncSync，publish 返回即已落盘）；
//   - 单写者锁 = pending.lock（wx 创建 + pid 探活接管，R6；拿不到 → 只读降级 append 抛 E_RUN_LOCKED）；
//   - 运行期到期惰性（R8：open()/pending()/sweepExpired() 时落 expired，不设定时器）。
// 行格式（内核 journal v1 同形状；run 恒 'gate-center'；v1 无 order）：
//   { v:1, seq:N, ts:<ms>, run:"gate-center", event:"published|delivered|answered|expired|failed",
//     payload:{ centerEventId:"gc-N", … }, payloadHash, prevHash, hash }
// centerEventId = "gc-" + 行 seq（published 行自有标识；delivered/answered/expired 引用其 published 行；
// forged-failed 行无 published 行可引 → 用自身行号）。重放不重算（payload 已存）。

import fs from 'node:fs'
import path from 'node:path'

const LEDGER_FILE = 'pending.jsonl'
const LOCK_FILE = 'pending.lock'
const CENTER_RUN = 'gate-center'
const FORGED_REASON = 'forged-notification'
// docs/20 L92 事件闭集（seen/ack 不启用）。
export const CENTER_EVENTS = Object.freeze(['published', 'delivered', 'answered', 'expired', 'failed'])
// 令牌明文红线（docs/21 L36）：账本文本不得出现这四个前缀。
const TOKEN_PREFIX_PATTERN = /(?:pub1-|stl1-|wrt1-|dg1-)/
// run 终态 4 值（小写；AGENTS §6）——engineStatus 返回这些或 null → 孤儿。
const TERMINAL_STATUSES = ['succeeded', 'failed', 'completed_with_errors', 'cancelled']
const REQUIRED_KERNEL_FUNCTIONS = [
  'hashJournalEntry',
  'verifyJournal',
  'readJournal',
  'journalFilePath',
  'canonicalJson',
  'digestOf',
  'deriveGateId',
  'requestDigestOf',
]

function isPlainObject(value) {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

function nonEmptyString(value) {
  return typeof value === 'string' && value.length > 0
}

function fail(code, message, details) {
  const error = new Error(message)
  error.code = code
  if (details !== undefined) error.details = details
  throw error
}

function clone(value) {
  if (value === undefined) return undefined
  try {
    return structuredClone(value)
  } catch {
    try {
      return JSON.parse(JSON.stringify(value))
    } catch {
      return value
    }
  }
}

function nowValueOf(now) {
  if (typeof now === 'function') {
    try {
      const value = now()
      return typeof value === 'number' ? value : null
    } catch {
      return null
    }
  }
  return typeof now === 'number' ? now : null
}

// ———————————————————— 纯函数（供单测；对畸形输入不抛） ————————————————————

/**
 * 解析账本文本。只有最后一行解析失败或缺尾换行 → tornTail（丢弃该行，未提交）；
 * 其它行解析失败 → corrupted。空文本 → 空账本。
 * F5（补丁轮）：末行是完整 JSON 但文本不以 \n 结尾 → tailNeedsNewline=true——
 * 下一行 append 会黏行变 torn，open()/appendLine 前需先补一个换行。
 */
export function parseLedgerText(text) {
  if (typeof text !== 'string' || text === '') {
    return { records: [], tornTail: false, corrupted: false, parseError: null, tailNeedsNewline: false }
  }
  const lines = text.split('\n')
  const hadTrailingNewline = lines.length > 0 && lines[lines.length - 1] === ''
  if (hadTrailingNewline) lines.pop()
  const records = []
  let tornTail = false
  let corrupted = false
  let parseError = null
  lines.forEach((line, index) => {
    if (line.trim() === '') return
    try {
      records.push(JSON.parse(line))
    } catch (error) {
      const isLast = index === lines.length - 1
      if (isLast && !hadTrailingNewline) {
        tornTail = true
        return
      }
      corrupted = true
      parseError = `第 ${index + 1} 行不是合法 JSON：${error?.message ?? String(error)}`
    }
  })
  // tornTail 的半行会被 repairTornTail 截掉（截后必以 \n 结尾），corrupted 走 fail-closed，
  // 二者都无需补行；只有「末行完整 JSON 但缺尾换行」需要。
  const tailNeedsNewline = !tornTail && !corrupted && !hadTrailingNewline
  return { records, tornTail, corrupted, parseError, tailNeedsNewline }
}

/**
 * B2 的摘要对象（noticeCore）——一切「展示给裁决方的字段 + 绑定字段」；
 * publishedAt / coreSha256 / payloadDigest / requestDigest 不参与（任务书 §1.3 B2）。
 */
export function noticeCoreOf(record) {
  if (!isPlainObject(record)) return null
  const source = isPlainObject(record.source) ? record.source : {}
  return {
    eventId: record.eventId,
    source: {
      engine: source.engine,
      runId: source.runId,
      path: source.path,
      nodeId: source.nodeId,
    },
    kind: record.kind,
    title: record.title,
    body: record.body,
    urgency: record.urgency,
    deadline: record.deadline,
    ttl: record.ttl,
    choices: record.choices,
    payload: record.payload,
    replyTo: record.replyTo,
    dedupKey: record.dedupKey,
  }
}

/**
 * 绑定校验 B1 + B2（纯函数，不抛）：
 *   B1 gateId 绑定：kernel.deriveGateId({runId, path, planId, attempt, questionDigest, choicesDigest}) === payload.gateId
 *     → 不过 → { ok:false, detail:'gate-mismatch' }
 *   B2 payloadDigest 自洽：payloadDigest === kernel.digestOf(noticeCore) 且 requestDigest ===
 *     kernel.requestDigestOf({gateId, attempt, questionDigest, choicesDigest}) → 不过 → detail:'digest-mismatch'
 * @param {object} record published 行 payload
 * @param {object} ctx kernel 子集 { deriveGateId, digestOf, requestDigestOf }
 * @returns {{ ok: boolean, detail: 'gate-mismatch'|'digest-mismatch'|null, payloadDigest?: string, requestDigest?: string }}
 */
export function verifyRecordBinding(record, ctx) {
  const derive = typeof ctx?.deriveGateId === 'function' ? ctx.deriveGateId : null
  const digest = typeof ctx?.digestOf === 'function' ? ctx.digestOf : null
  const requestOf = typeof ctx?.requestDigestOf === 'function' ? ctx.requestDigestOf : null
  if (!isPlainObject(record) || derive === null || digest === null || requestOf === null) {
    return { ok: false, detail: 'gate-mismatch' }
  }
  const source = isPlainObject(record.source) ? record.source : {}
  const payload = isPlainObject(record.payload) ? record.payload : {}
  if (
    !nonEmptyString(source.runId) ||
    !nonEmptyString(payload.gateId) ||
    !nonEmptyString(payload.questionDigest) ||
    !nonEmptyString(payload.choicesDigest)
  ) {
    return { ok: false, detail: 'gate-mismatch' }
  }
  let derivedGateId
  let payloadDigest
  let requestDigest
  try {
    derivedGateId = derive({
      runId: source.runId,
      path: source.path,
      planId: payload.planId ?? null,
      attempt: payload.attempt,
      questionDigest: payload.questionDigest,
      choicesDigest: payload.choicesDigest,
    })
    payloadDigest = digest(noticeCoreOf(record))
    requestDigest = requestOf({
      gateId: payload.gateId,
      attempt: payload.attempt,
      questionDigest: payload.questionDigest,
      choicesDigest: payload.choicesDigest,
    })
  } catch {
    return { ok: false, detail: 'gate-mismatch' }
  }
  if (derivedGateId !== payload.gateId) {
    return { ok: false, detail: 'gate-mismatch' }
  }
  if (record.payloadDigest !== payloadDigest || record.requestDigest !== requestDigest) {
    return { ok: false, detail: 'digest-mismatch' }
  }
  return { ok: true, detail: null, payloadDigest, requestDigest }
}

/**
 * 账本记录 → 基础投影（纯函数，kernel 无关；绑定 / 引擎态过滤由调用方叠加）。
 * @param {object[]} records 账本行（{event, payload}）
 * @param {{ now?: number | (() => number) }} options
 */
export function projectLedger(records, options = {}) {
  const list = Array.isArray(records) ? records : []
  const published = []
  const answered = []
  const failedRows = []
  const recordByEventId = new Map()
  const eventIdByDedupKey = new Map()
  const answeredByEventId = new Map()
  const expiredEventIds = new Set()
  const deliveredSinksByEventId = new Map()
  for (const entry of list) {
    if (!isPlainObject(entry) || !nonEmptyString(entry.event)) continue
    const payload = isPlainObject(entry.payload) ? entry.payload : {}
    if (entry.event === 'published') {
      published.push(payload)
      if (nonEmptyString(payload.eventId)) {
        if (!recordByEventId.has(payload.eventId)) recordByEventId.set(payload.eventId, payload)
        if (nonEmptyString(payload.dedupKey) && !eventIdByDedupKey.has(payload.dedupKey)) {
          eventIdByDedupKey.set(payload.dedupKey, payload.eventId)
        }
      }
    } else if (entry.event === 'answered') {
      answered.push(payload)
      if (nonEmptyString(payload.eventId) && !answeredByEventId.has(payload.eventId)) {
        answeredByEventId.set(payload.eventId, payload)
      }
    } else if (entry.event === 'expired') {
      if (nonEmptyString(payload.eventId)) expiredEventIds.add(payload.eventId)
    } else if (entry.event === 'delivered') {
      if (nonEmptyString(payload.eventId) && nonEmptyString(payload.sink)) {
        if (!deliveredSinksByEventId.has(payload.eventId)) deliveredSinksByEventId.set(payload.eventId, new Set())
        deliveredSinksByEventId.get(payload.eventId).add(payload.sink)
      }
    } else if (entry.event === 'failed') {
      failedRows.push(payload)
    }
  }
  const now = nowValueOf(options?.now)
  const todos = []
  const overdue = []
  for (const payload of published) {
    if (!nonEmptyString(payload.eventId)) continue
    if (answeredByEventId.has(payload.eventId) || expiredEventIds.has(payload.eventId)) continue
    todos.push(payload)
    if (now !== null && payload.deadline != null && typeof payload.deadline === 'number' && payload.deadline <= now) {
      overdue.push(payload)
    }
  }
  return {
    published,
    answered,
    failed: failedRows,
    recordByEventId,
    eventIdByDedupKey,
    answeredByEventId,
    expiredEventIds,
    deliveredSinksByEventId,
    todos,
    overdue,
  }
}

// ———————————————————— store 工厂 ————————————————————

/**
 * 创建通知中心账本 store。
 * @param {object} options
 *   dir          string        中心目录（<storageRoot>/gate-center）；文件固定 pending.jsonl / pending.lock
 *   runsDir      string        引擎 run journal 目录（<storageRoot>/runs），B3 重放核对用
 *   kernel       object        flow-core 公开导出子集（core-adapter 挂载面）：
 *                              { hashJournalEntry, verifyJournal, readJournal, journalFilePath, canonicalJson,
 *                              digestOf, deriveGateId, requestDigestOf, GENESIS_HASH }
 *   engineStatus async (runId) => string|null   run 当前状态（小写；未知/读不到 = null → 孤儿）
 *   engineFingerprint () => string|null          当前适配层引擎指纹（engineInfo.sha256；builtin = null）
 *   log          (message: string) => void
 *   now          () => number                    缺省 Date.now
 */
export function createGateCenterStore(options = {}) {
  const problems = []
  if (!nonEmptyString(options.dir)) problems.push('dir')
  if (!nonEmptyString(options.runsDir)) problems.push('runsDir')
  const kernel = isPlainObject(options.kernel) ? options.kernel : null
  if (kernel === null) {
    problems.push('kernel')
  } else {
    for (const name of REQUIRED_KERNEL_FUNCTIONS) {
      if (typeof kernel[name] !== 'function') problems.push(`kernel.${name}`)
    }
    if (typeof kernel.GENESIS_HASH !== 'string') problems.push('kernel.GENESIS_HASH')
  }
  if (options.engineStatus !== undefined && typeof options.engineStatus !== 'function') problems.push('engineStatus')
  if (options.engineFingerprint !== undefined && typeof options.engineFingerprint !== 'function') {
    problems.push('engineFingerprint')
  }
  if (options.log !== undefined && typeof options.log !== 'function') problems.push('log')
  if (options.now !== undefined && typeof options.now !== 'function') problems.push('now')
  if (problems.length > 0) {
    fail('E_USAGE', `gate-center-store 配置非法：${problems.join(' / ')}`, { problems })
  }
  const log = options.log ?? (() => {})
  const now = options.now ?? (() => Date.now())
  const engineStatus = options.engineStatus ?? (async () => null)
  const engineFingerprint = options.engineFingerprint ?? (() => null)
  const ledgerPath = path.join(options.dir, LEDGER_FILE)
  const lockPath = path.join(options.dir, LOCK_FILE)

  // —— 重放态（open() 填充）——
  let opened = false
  let closed = false
  let corrupted = false
  let tornTail = false
  let locked = false
  let lockOwned = false
  let tailNeedsNewline = false
  let ledgerBytes = 0
  let lastError = null
  let entries = []
  let headHash = kernel.GENESIS_HASH
  // 投影 + 绑定 / 引擎态富化（均只在 open() 计算；运行期增量告警不在此范围）。
  let projection = projectLedger([], {})
  let forged = []
  let journalByRunId = new Map()
  let statusByRunId = new Map()
  let nonceByEventId = new Map()
  let mismatchLogged = false
  let discrepancyList = []
  let engineMismatchList = []

  function state() {
    return {
      ok: !corrupted,
      corrupted,
      tornTail,
      readOnly: opened && !locked,
      locked,
      count: entries.length,
      headHash,
      lastError,
      // F7（补丁轮）：R7 指纹失配条目清单（只读读面；不改 discrepancies() 的 kind 集合）。
      engineMismatch: [...engineMismatchList],
    }
  }

  function ensureOpenWritable(action) {
    if (closed) fail('E_USAGE', `gate-center-store ${action}：store 已 close`, {})
    if (!opened) fail('E_USAGE', `gate-center-store ${action}：未 open`, {})
    if (corrupted) {
      fail('E_JOURNAL_CORRUPT', `gate-center-store ${action}：账本 corrupted（fail-closed）`, { lastError })
    }
    if (!locked) {
      fail('E_RUN_LOCKED', `gate-center-store ${action}：未持有单写者锁（只读降级）`, { lockPath })
    }
  }

  function scanTokens(payload, action) {
    let text
    try {
      text = JSON.stringify(payload)
    } catch {
      fail('E_USAGE', `gate-center-store ${action}：payload 不可序列化`, {})
    }
    if (text !== undefined && TOKEN_PREFIX_PATTERN.test(text)) {
      fail('E_USAGE', `gate-center-store ${action}：payload 含能力/结算令牌明文（红线，零写入）`, {})
    }
  }

  /**
   * F3（补丁轮）：failed 留痕的软令牌扫描——调用方可控字段（eventId / gateId / runId / dedupKey）
   * 可能带令牌前缀；此处不能像 scanTokens 那样抛 E_USAGE 打断 publish 既有返回（E_GATE_STRAY），
   * 命中时只拒写该行并告警。
   */
  function failedRowContainsTokenPrefix(payload) {
    try {
      return TOKEN_PREFIX_PATTERN.test(JSON.stringify(payload))
    } catch {
      return true // 不可序列化 → 保守按命中处理（拒写）。
    }
  }

  /** F5（补丁轮）：末行完整 JSON 但缺尾换行 → 补一个 \n，防下一次 append 黏行变 torn。 */
  function ensureTrailingNewline() {
    if (tailNeedsNewline !== true) return
    try {
      const buffer = fs.readFileSync(ledgerPath)
      if (buffer.length === 0 || buffer[buffer.length - 1] === 0x0a) {
        tailNeedsNewline = false
        ledgerBytes = buffer.length
        return
      }
      const fd = fs.openSync(ledgerPath, 'a')
      try {
        const written = fs.writeSync(fd, '\n')
        if (written !== 1) {
          corrupted = true
          lastError = `trailing-newline short-write: written=${written}`
          log(`E_JOURNAL_CORRUPT: gate-center 补写尾换行短写（${written} 字节）——后续 append 将 fail-closed`)
          return
        }
        fs.fsyncSync(fd)
      } finally {
        fs.closeSync(fd)
      }
      tailNeedsNewline = false
      ledgerBytes = buffer.length + 1
      log('gate-center 账本末行缺尾换行已补写（防 append 黏行）')
    } catch (error) {
      if (error?.code && error?.code.startsWith('E_')) throw error
      corrupted = true
      lastError = `trailing-newline repair failed: ${error?.code ?? String(error?.message ?? error)}`
      log(`E_JOURNAL_CORRUPT: gate-center 尾行换行补写失败（append 将 fail-closed）——${lastError}`)
    }
  }

  function appendLine(event, payload) {
    const seq = entries.length + 1
    const record = {
      v: 1,
      seq,
      ts: now(),
      run: CENTER_RUN,
      event,
      payload,
      payloadHash: kernel.digestOf(payload),
      prevHash: headHash,
    }
    record.hash = kernel.hashJournalEntry(record)
    const text = JSON.stringify(record) + '\n'
    // F5：append 前若账本末行缺尾换行，先补（open() 已补过的正常路径不会走到这里；belt-and-braces）。
    if (tailNeedsNewline === true) {
      ensureTrailingNewline()
      if (corrupted) {
        fail('E_JOURNAL_CORRUPT', 'gate-center-store append：尾行换行补写失败（fail-closed）', { lastError })
      }
    }
    const fd = fs.openSync(ledgerPath, 'a')
    try {
      // F8：写前校验文件当前大小与本实例记录一致——open 后被其它写者动过 → 拒写降级只读。
      const sizeBefore = fs.fstatSync(fd).size
      if (sizeBefore !== ledgerBytes) {
        locked = false
        log(
          `E_RUN_LOCKED: gate-center append 拒写：账本已被其它写者修改（期望 ${ledgerBytes} 字节，实际 ${sizeBefore}）——本实例降级只读`,
        )
        fail('E_RUN_LOCKED', 'gate-center-store append：账本已被其它写者修改（拒写，降级只读）', {
          lockPath,
          expectedBytes: ledgerBytes,
          actualBytes: sizeBefore,
        })
      }
      const written = fs.writeSync(fd, text)
      // F11：writeSync 返回字节数 ≠ 文本字节长 → 短写（半行已落盘），按尾行撕裂处理并 fail-closed。
      const expectedBytes = Buffer.byteLength(text)
      if (written !== expectedBytes) {
        corrupted = true
        lastError = `short-write: written=${written} expected=${expectedBytes}`
        fail('E_JOURNAL_CORRUPT', `gate-center-store append：短写（${written}/${expectedBytes} 字节，按尾行撕裂处理）`, {})
      }
      fs.fsyncSync(fd)
      ledgerBytes = fs.fstatSync(fd).size
    } finally {
      fs.closeSync(fd)
    }
    entries.push(record)
    headHash = record.hash
    return record
  }

  function ownCenterEventId() {
    return `gc-${entries.length + 1}`
  }

  /** 一次性回执 nonce：receipt.nonce 优先，否则 receipt 内容摘要（同一回执 = 一次性）。 */
  function nonceOf(receipt) {
    if (receipt === null || receipt === undefined) return null
    if (isPlainObject(receipt) && nonEmptyString(receipt.nonce)) return receipt.nonce
    try {
      return kernel.digestOf(receipt)
    } catch {
      return null
    }
  }

  function refreshProjection() {
    projection = projectLedger(entries, { now })
  }

  /** 追加一行后同步刷新投影（保持读面与账本一致）；新增 published 行 B1/B2 已在 append 时通过 → 绑定记 'ok'（B3 归下次 open 重放）。 */
  function refreshAfterAppend() {
    refreshProjection()
    for (const payload of projection.published) {
      if (nonEmptyString(payload.eventId) && !bindingByEventId.has(payload.eventId)) {
        bindingByEventId.set(payload.eventId, 'ok')
      }
    }
    // 追加 answered 会改变投影；nonce 索引同步补齐。
    for (const payload of projection.answered) {
      const nonce = nonceOf(payload.receipt)
      if (nonce !== null && nonEmptyString(payload.eventId) && !nonceByEventId.has(nonce)) {
        nonceByEventId.set(nonce, payload.eventId)
      }
    }
  }

  // —— B3：引擎账本核对（异步读 run journal；open() 时执行并 memoize）——
  async function readRunJournal(runId) {
    if (journalByRunId.has(runId)) return journalByRunId.get(runId)
    let verdict
    try {
      const read = kernel.readJournal({ dir: options.runsDir, runId })
      const chain = kernel.verifyJournal(read.entries)
      verdict = chain.ok
        ? { status: 'ok', entries: read.entries }
        : { status: 'unverified', entries: [], reason: `verifyJournal: ${chain.firstBroken?.reason ?? '不通过'}` }
    } catch (error) {
      if (error?.code === 'E_JOURNAL_MISSING') {
        verdict = { status: 'missing', entries: [], reason: 'journal 缺失' }
      } else {
        verdict = { status: 'unverified', entries: [], reason: error?.code ?? String(error?.message ?? error) }
      }
    }
    journalByRunId.set(runId, verdict)
    return verdict
  }

  /** 在 run journal 中找与记录一致的开闸事件（gate/opened 携带 gateId/attempt/requestDigest/questionDigest/choicesDigest）。 */
  function matchingGateOpened(journalVerdict, record) {
    if (journalVerdict.status !== 'ok') return null
    const payload = isPlainObject(record.payload) ? record.payload : {}
    return (
      journalVerdict.entries.find((entry) => {
        if (entry?.event !== 'gate/opened' || !isPlainObject(entry.payload)) return false
        const opened = entry.payload
        return (
          opened.gateId === payload.gateId &&
          opened.attempt === payload.attempt &&
          opened.requestDigest === record.requestDigest &&
          opened.questionDigest === payload.questionDigest &&
          opened.choicesDigest === payload.choicesDigest
        )
      }) ?? null
    )
  }

  function engineDecided(journalVerdict, record) {
    if (journalVerdict.status !== 'ok') return null
    const payload = isPlainObject(record.payload) ? record.payload : {}
    return (
      journalVerdict.entries.find((entry) => {
        return entry?.event === 'gate/decided' && isPlainObject(entry.payload) && entry.payload.gateId === payload.gateId
      }) ?? null
    )
  }

  // —— 单写者锁（R6：wx 创建 + pid 探活接管；借鉴内核 JournalWriter 语义）——
  function acquireLock() {
    for (let attempt = 0; attempt < 2; attempt += 1) {
      try {
        const fd = fs.openSync(lockPath, 'wx')
        try {
          fs.writeSync(fd, JSON.stringify({ pid: process.pid, at: now() }) + '\n')
          fs.fsyncSync(fd)
        } finally {
          fs.closeSync(fd)
        }
        // F10：lockOwned = 本实例创建了锁文件（F8 降级只读也不清——close 仍按 pid 归属清理自己的锁）。
        lockOwned = true
        return true
      } catch (error) {
        if (error?.code !== 'EEXIST') return false
      }
      // 锁已存在 → pid 探活：活锁 → 只读降级；死锁 / 坏锁文件 → 接管。
      let alive = true
      try {
        const text = fs.readFileSync(lockPath, 'utf8')
        let pid = null
        try {
          const parsed = JSON.parse(text.trim() || '{}')
          if (Number.isInteger(parsed?.pid)) pid = parsed.pid
        } catch {
          pid = null
        }
        if (pid === null) {
          alive = false
        } else {
          try {
            process.kill(pid, 0)
            alive = true
          } catch {
            alive = false
          }
        }
      } catch {
        alive = false
      }
      if (alive) return false
      try {
        fs.unlinkSync(lockPath)
      } catch {
        return false
      }
    }
    return false
  }

  function writable() {
    return opened && !closed && !corrupted && locked
  }

  // 尾行撕裂修复：半行 = 未提交写盘（无完整行、不在链上）——持锁可写时先按字节截断到
  // 最后一个完整行末，防后续 append 接在半行后把坏行固化成「中间行」→ 下次重放 corrupted。
  // 只读降级（未持锁）不修；修复失败 → 转 corrupted（fail-closed，append 拒绝）。
  function repairTornTail() {
    try {
      const buffer = fs.readFileSync(ledgerPath)
      let last = buffer.length - 1
      while (last >= 0 && buffer[last] === 0x0a) last -= 1
      if (last < 0) return
      const newlineIndex = buffer.lastIndexOf(0x0a, last)
      const cut = newlineIndex < 0 ? 0 : newlineIndex + 1
      if (cut >= buffer.length) return
      fs.truncateSync(ledgerPath, cut)
      ledgerBytes = cut
      log(`gate-center 账本尾行撕裂已截断（丢弃 ${buffer.length - cut} 字节未提交写盘）`)
    } catch (error) {
      corrupted = true
      lastError = `torn-tail repair failed: ${error?.code ?? String(error?.message ?? error)}`
      log(`E_JOURNAL_CORRUPT: gate-center 尾行撕裂修复失败（append 将 fail-closed）——${lastError}`)
    }
  }

  // —— 过期结算（R8 惰性；只对通过三道绑定的真实通知，且未被 answered/expired/settled-elsewhere 收口）——
  function sweepExpired(nowOption) {
    if (!writable()) return 0
    const at = nowValueOf(nowOption) ?? now()
    let swept = 0
    for (const todo of projectLedger(entries, { now: at }).todos) {
      const binding = bindingByEventId.get(todo.eventId)
      if (binding !== 'ok') continue
      const journalVerdict = journalByRunId.get(todo.source?.runId)
      // journalVerdict 无记录 = 本实例 append 的新鲜行（B3 归下次重放）——可扫；
      // 有记录但非 ok（missing/unverified）→ 不扫（不可断言）。
      if (journalVerdict != null && journalVerdict.status !== 'ok') continue
      if (journalVerdict != null && engineDecided(journalVerdict, todo) !== null) continue
      if (todo.deadline == null || typeof todo.deadline !== 'number' || todo.deadline > at) continue
      appendLine('expired', {
        centerEventId: todo.centerEventId,
        eventId: todo.eventId,
        at,
        deadline: todo.deadline,
      })
      swept += 1
    }
    refreshAfterAppend()
    return swept
  }

  // 绑定结果索引：eventId → 'ok' | 'gate-mismatch' | 'digest-mismatch' | 'not-found'（open() 填充）。
  const bindingByEventId = new Map()

  // ————— open()：重放（读文件 → 逐行解析 → 链校验 → 绑定核对 → 建投影 → 取锁 → 过期结算）—————
  async function open() {
    if (closed) fail('E_USAGE', 'gate-center-store open：store 已 close', {})
    if (opened) return state() // 幂等：重复 open 直接回当前态。
    fs.mkdirSync(options.dir, { recursive: true })
    let text = ''
    if (fs.existsSync(ledgerPath)) text = fs.readFileSync(ledgerPath, 'utf8')
    // F8：记录本实例看到的文件字节基线（appendLine 写前 fstat 比对；repairTornTail 同步更新）。
    ledgerBytes = fs.existsSync(ledgerPath) ? fs.statSync(ledgerPath).size : 0
    const parsed = parseLedgerText(text)
    entries = parsed.records
    tornTail = parsed.tornTail ? 1 : 0
    // F5：末行完整 JSON 缺尾换行 → 持锁后补写（与 repairTornTail 同一修复位置；只读态不补）。
    tailNeedsNewline = parsed.tailNeedsNewline === true
    const chain = kernel.verifyJournal(entries)
    if (!chain.ok) {
      corrupted = true
      lastError = `verifyJournal: ${chain.firstBroken?.reason ?? '不通过'}（seq=${chain.firstBroken?.seq ?? '?'}）`
      log(`E_JOURNAL_CORRUPT: gate-center 账本链校验失败（fail-closed：pending/discrepancies 空、append* 拒）——${lastError}`)
    } else if (parsed.corrupted) {
      corrupted = true
      lastError = parsed.parseError ?? '行解析失败'
      log(`E_JOURNAL_CORRUPT: gate-center 账本行解析失败（fail-closed）——${lastError}`)
    }
    opened = true
    if (!corrupted) {
      headHash = entries.length > 0 ? entries[entries.length - 1].hash : kernel.GENESIS_HASH
      refreshProjection()
      await enrich()
    }
    locked = acquireLock()
    if (writable() && tornTail > 0) repairTornTail()
    if (writable() && tailNeedsNewline === true) ensureTrailingNewline()
    if (writable()) sweepExpired()
    return state()
  }

  /**
   * 绑定核对（B1/B2 纯函数 + B3 引擎账本）+ 派生投影（orphaned/cancelled/settled-elsewhere/
   * engineMismatch/discrepancies）——只在 open() 执行（运行期增量告警不在 P0 范围）。
   */
  async function enrich() {
    const fingerprint = engineFingerprint()
    const forgedList = []
    bindingByEventId.clear()
    journalByRunId = new Map()
    statusByRunId = new Map()
    nonceByEventId = new Map()
    for (const payload of projection.answered) {
      const nonce = nonceOf(payload.receipt)
      if (nonce !== null && nonEmptyString(payload.eventId) && !nonceByEventId.has(nonce)) {
        nonceByEventId.set(nonce, payload.eventId)
      }
    }
    // B3 引擎账本核对 + engineStatus（按 runId memoize，避免重复读盘）。
    for (const record of projection.published) {
      if (!nonEmptyString(record.source?.runId)) continue
      await readRunJournal(record.source.runId)
    }
    const runIds = [...new Set(projection.published.map((r) => r.source?.runId).filter(nonEmptyString))]
    for (const runId of runIds) {
      try {
        statusByRunId.set(runId, await engineStatus(runId))
      } catch {
        statusByRunId.set(runId, null)
      }
    }
    for (const record of projection.published) {
      if (!nonEmptyString(record.eventId)) continue
      const source = isPlainObject(record.source) ? record.source : {}
      const payload = isPlainObject(record.payload) ? record.payload : {}
      const binding = verifyRecordBinding(record, kernel)
      if (!binding.ok) {
        bindingByEventId.set(record.eventId, binding.detail)
        forgedList.push({
          eventId: record.eventId,
          runId: source.runId ?? null,
          gateId: payload.gateId ?? null,
          dedupKey: record.dedupKey ?? null,
          detail: binding.detail,
        })
        log(`E_GATE_STRAY: 伪造通知（${binding.detail}）不入待办——eventId=${record.eventId} gateId=${payload.gateId ?? '?'}`)
        continue
      }
      bindingByEventId.set(record.eventId, 'ok')
      // B3：journal 缺失 → orphaned；损坏 → unverified（不投递）；无匹配开闸事件 → not-found（伪造）。
      const journalVerdict = journalByRunId.get(source.runId)
      if (journalVerdict?.status === 'missing') {
        bindingByEventId.set(record.eventId, 'orphaned')
        continue
      }
      if (journalVerdict?.status !== 'ok') {
        bindingByEventId.set(record.eventId, 'unverified')
        continue
      }
      if (matchingGateOpened(journalVerdict, record) === null) {
        bindingByEventId.set(record.eventId, 'not-found')
        forgedList.push({
          eventId: record.eventId,
          runId: source.runId ?? null,
          gateId: payload.gateId ?? null,
          dedupKey: record.dedupKey ?? null,
          detail: 'not-found',
        })
        log(`E_GATE_STRAY: 注入通知（引擎账本无对应开闸事件）不入待办——eventId=${record.eventId}`)
        continue
      }
    }
    forged = forgedList
    // 差额（C8 只读告警；三种闭集，均在重放数据可得范围内——零自动改写）。
    const discrepancies = []
    for (const todo of projection.todos) {
      const eventId = todo.eventId
      const binding = bindingByEventId.get(eventId)
      // unverified / forged（gate-mismatch / digest-mismatch / not-found）→ 无法断言引擎态，不进差额。
      if (binding !== 'ok' && binding !== 'orphaned') continue
      const journalVerdict = journalByRunId.get(todo.source?.runId)
      if (binding === 'orphaned') {
        // journal 缺失（或 open 时 engineStatus 未知）→ 中心已决、引擎侧不可证 → 按终态类报。
        discrepancies.push({
          kind: 'pending-but-run-terminal',
          eventId,
          runId: todo.source?.runId ?? null,
          gateId: todo.payload?.gateId ?? null,
          engineValue: statusByRunId.get(todo.source?.runId) ?? null,
          centerValue: 'pending',
        })
        continue
      }
      // 引擎已决优先于终态（更具体的中心差额事实；避免同条双报）。
      if (journalVerdict?.status === 'ok' && engineDecided(journalVerdict, todo) !== null) {
        discrepancies.push({
          kind: 'pending-but-engine-decided',
          eventId,
          runId: todo.source?.runId ?? null,
          gateId: todo.payload?.gateId ?? null,
          engineValue: 'decided',
          centerValue: 'pending',
        })
        continue
      }
      const status = statusByRunId.get(todo.source?.runId)
      if (status == null || TERMINAL_STATUSES.includes(status)) {
        discrepancies.push({
          kind: 'pending-but-run-terminal',
          eventId,
          runId: todo.source?.runId ?? null,
          gateId: todo.payload?.gateId ?? null,
          engineValue: status ?? null,
          centerValue: 'pending',
        })
      }
    }
    for (const answeredPayload of projection.answered) {
      const eventId = answeredPayload.eventId
      const record = projection.recordByEventId.get(eventId)
      if (record == null) continue
      const journalVerdict = journalByRunId.get(record.source?.runId)
      if (journalVerdict?.status !== 'ok') continue
      if (engineDecided(journalVerdict, record) !== null) continue
      discrepancies.push({
        kind: 'answered-but-engine-undecided',
        eventId,
        runId: record.source?.runId ?? null,
        gateId: record.payload?.gateId ?? null,
        engineValue: null,
        centerValue: answeredPayload.decision ?? null,
      })
    }
    discrepancyList = discrepancies
    // R7 引擎指纹：published 记录 coreSha256 与当前指纹均非空且不同 → engineMismatch（不投递、留痕、不自动对账）。
    engineMismatchList = []
    if (fingerprint != null) {
      for (const todo of projection.todos) {
        if (todo.coreSha256 == null) continue
        if (todo.coreSha256 === fingerprint) continue
        if (bindingByEventId.get(todo.eventId) !== 'ok') continue
        bindingByEventId.set(todo.eventId, 'engine-mismatch')
        // F7（补丁轮）：state().engineMismatch 只读清单（不改 discrepancies() 的 kind 集合）。
        engineMismatchList.push(todo.eventId)
        if (!mismatchLogged) {
          mismatchLogged = true
          log(`E_CORE_HASH_MISMATCH: published.coreSha256 与当前引擎指纹不同（该条不投递、不自动对账）——eventId=${todo.eventId}`)
        } else {
          log(`E_CORE_HASH_MISMATCH: eventId=${todo.eventId}`)
        }
      }
    }
    void statusByRunId
  }

  // ————— 只读读面 ——————

  /** 可投递待办（深拷贝；永不含令牌）：三道绑定通过 + 非孤儿/已答/过期/引擎已决/指纹失配。 */
  function pending(nowOption = {}) {
    if (corrupted || !opened) return []
    const at = nowValueOf(nowOption?.now) ?? now()
    if (writable()) sweepExpired(at)
    const list = []
    for (const todo of projectLedger(entries, { now: at }).todos) {
      const binding = bindingByEventId.get(todo.eventId)
      if (binding !== 'ok') continue
      const journalVerdict = journalByRunId.get(todo.source?.runId)
      // journalVerdict 无记录 = 本实例 append 的新鲜行（B1/B2 已过；B3 归下次重放）——可投递；
      // 有记录但非 ok（journal 缺失 / 损坏）→ 不投递。
      if (journalVerdict != null) {
        if (journalVerdict.status !== 'ok') continue
        if (engineDecided(journalVerdict, todo) !== null) continue
        const runId = todo.source?.runId
        if (statusByRunId.has(runId)) {
          const status = statusByRunId.get(runId)
          if (status == null || TERMINAL_STATUSES.includes(status)) continue
        }
      }
      list.push(clone(todo))
    }
    return list
  }

  /**
   * C3：可重投清单 = 可投递待办，附带 deliveredSinks；传 sinks（已注册 sink 名数组）时
   * 仅保留「至少一个已注册 sink 尚无 delivered 记录」者。
   */
  function redeliverable(nowOption = {}) {
    const sinks = Array.isArray(nowOption?.sinks) ? nowOption.sinks.filter(nonEmptyString) : null
    const list = pending(nowOption).map((todo) => ({
      ...todo,
      deliveredSinks: [...(projection.deliveredSinksByEventId.get(todo.eventId) ?? [])],
    }))
    if (sinks === null || sinks.length === 0) return list
    return list.filter((item) => sinks.some((sink) => !item.deliveredSinks.includes(sink)))
  }

  function recordOf(eventId) {
    if (corrupted || !nonEmptyString(eventId)) return null
    const record = projection.recordByEventId.get(eventId)
    return record == null ? null : clone(record)
  }

  /** (runId, gateId) → published payload（供 gate-center settle 重启后定位记录）。 */
  function publishedOf(runId, gateId) {
    if (corrupted || !nonEmptyString(runId) || !nonEmptyString(gateId)) return null
    const record = projection.published.find(
      (r) => r.source?.runId === runId && r.payload?.gateId === gateId,
    )
    return record == null ? null : clone(record)
  }

  function answeredOf(eventId) {
    if (corrupted || !nonEmptyString(eventId)) return null
    const answered = projection.answeredByEventId.get(eventId)
    return answered == null ? null : clone(answered)
  }

  function receiptOf(nonce) {
    if (corrupted || !nonEmptyString(nonce)) return null
    const eventId = nonceByEventId.get(nonce)
    if (eventId == null) return null
    const answered = projection.answeredByEventId.get(eventId)
    return answered == null ? null : clone(answered?.receipt ?? null)
  }

  /** 重放伪造清单（不进 pending / redeliverable；R3 留痕在 failed 行）。 */
  function forgedList() {
    return forged.map((item) => clone(item))
  }

  function discrepancies() {
    if (corrupted) return []
    return discrepancyList.map((item) => clone(item))
  }

  function events() {
    return entries.map((entry) => clone(entry))
  }

  // ————— append*（写面；corrupted → E_JOURNAL_CORRUPT；未持锁 → E_RUN_LOCKED）—————

  function appendPublished(record) {
    ensureOpenWritable('appendPublished')
    if (!isPlainObject(record)) {
      fail('E_USAGE', 'gate-center-store appendPublished：入参必须是对象', { problems: ['input'] })
    }
    const shape = []
    if (!nonEmptyString(record.eventId)) shape.push('eventId')
    if (!isPlainObject(record.source) || !nonEmptyString(record.source?.runId)) shape.push('source.runId')
    if (!isPlainObject(record.payload)) {
      shape.push('payload')
    } else {
      if (!nonEmptyString(record.payload.gateId)) shape.push('payload.gateId')
      if (!Number.isInteger(record.payload.attempt) || record.payload.attempt < 1) shape.push('payload.attempt')
    }
    if (!nonEmptyString(record.dedupKey)) shape.push('dedupKey')
    if (shape.length > 0) {
      fail('E_USAGE', `gate-center-store appendPublished：形状非法（${shape.join(' / ')}）`, { problems: shape })
    }
    const source = record.source
    const payload = record.payload
    // B1+B2（纯函数）——计算新记录的 payloadDigest / requestDigest。
    const core = noticeCoreOf({
      ...record,
      source: { engine: source.engine, runId: source.runId, path: source.path, nodeId: source.nodeId },
    })
    let payloadDigest
    let requestDigest
    try {
      payloadDigest = kernel.digestOf(core)
      requestDigest = kernel.requestDigestOf({
        gateId: payload.gateId,
        attempt: payload.attempt,
        questionDigest: payload.questionDigest,
        choicesDigest: payload.choicesDigest,
      })
    } catch (error) {
      fail('E_GATE_STRAY', 'gate-center-store appendPublished：绑定摘要计算失败（伪造通知）', {
        detail: 'digest-mismatch',
      })
    }
    const storedPayload = {
      centerEventId: ownCenterEventId(),
      eventId: record.eventId,
      source: { engine: source.engine, runId: source.runId, path: source.path, nodeId: source.nodeId },
      kind: record.kind,
      title: record.title,
      body: record.body,
      urgency: record.urgency,
      deadline: record.deadline,
      ttl: record.ttl,
      choices: clone(record.choices),
      payload: clone(payload),
      replyTo: clone(record.replyTo),
      dedupKey: record.dedupKey,
      publishedAt: typeof record.publishedAt === 'number' ? record.publishedAt : now(),
      // T-U25：洪泛退避档位随发布行透传（纯数据；noticeCoreOf 键集不含 delivery → payloadDigest 不变）。
      ...(isPlainObject(record.delivery) ? { delivery: clone(record.delivery) } : {}),
      coreSha256: engineFingerprint(),
      payloadDigest,
      requestDigest,
    }
    // 幂等 / 冲突（C1 + 已结算不覆盖）。
    const existing = projection.recordByEventId.get(record.eventId)
    const existingByDedup = projection.eventIdByDedupKey.get(record.dedupKey)
    const conflictRecord = existing ?? (existingByDedup != null ? projection.recordByEventId.get(existingByDedup) : null)
    if (conflictRecord != null) {
      if (conflictRecord.payloadDigest === payloadDigest) {
        // C1：同 dedupKey（或同 eventId）且内容一致 → 幂等返回既有 eventId，不新增行。
        return {
          centerEventId: conflictRecord.centerEventId,
          eventId: conflictRecord.eventId,
          deduplicated: true,
          payloadDigest: conflictRecord.payloadDigest,
          requestDigest: conflictRecord.requestDigest ?? null,
          coreSha256: conflictRecord.coreSha256 ?? null,
          publishedAt: conflictRecord.publishedAt ?? null,
        }
      }
      // 内容不一致 → 伪造（stray）+ failed 留痕，不覆盖。
      // F3：failed 留痕含调用方可控字段（dedupKey 等）；带令牌前缀 → 拒写该行（软扫描，不打断 E_GATE_STRAY）。
      const digestMismatchFailed = {
        centerEventId: ownCenterEventId(),
        eventId: record.eventId,
        sink: null,
        reason: FORGED_REASON,
        detail: 'digest-mismatch',
        gateId: payload.gateId,
        runId: source.runId,
        dedupKey: record.dedupKey,
        at: now(),
      }
      if (failedRowContainsTokenPrefix(digestMismatchFailed)) {
        log('gate-center：failed 留痕含令牌前缀，已拒写')
      } else {
        appendLine('failed', digestMismatchFailed)
      }
      refreshAfterAppend()
      fail('E_GATE_STRAY', 'gate-center-store appendPublished：同 dedupKey/eventId 内容不一致（不覆盖）', {
        detail: 'digest-mismatch',
        gateId: payload.gateId,
        runId: source.runId,
        dedupKey: record.dedupKey,
      })
    }
    // B1 gateId 绑定（发布时）。
    const binding = verifyRecordBinding({ ...storedPayload }, kernel)
    if (!binding.ok) {
      // F3：同上——failed 留痕含令牌前缀 → 拒写（gateId/dedupKey 均调用方可控）。
      const bindingFailed = {
        centerEventId: ownCenterEventId(),
        eventId: record.eventId,
        sink: null,
        reason: FORGED_REASON,
        detail: binding.detail,
        gateId: payload.gateId,
        runId: source.runId,
        dedupKey: record.dedupKey,
        at: now(),
      }
      if (failedRowContainsTokenPrefix(bindingFailed)) {
        log('gate-center：failed 留痕含令牌前缀，已拒写')
      } else {
        appendLine('failed', bindingFailed)
      }
      refreshAfterAppend()
      fail('E_GATE_STRAY', `gate-center-store appendPublished：gateId 绑定失败（${binding.detail}，伪造通知）`, {
        detail: binding.detail,
        gateId: payload.gateId,
        runId: source.runId,
        dedupKey: record.dedupKey,
      })
    }
    scanTokens(storedPayload, 'appendPublished')
    const line = appendLine('published', storedPayload)
    refreshAfterAppend()
    return {
      centerEventId: storedPayload.centerEventId,
      eventId: storedPayload.eventId,
      deduplicated: false,
      payloadDigest: storedPayload.payloadDigest,
      requestDigest: storedPayload.requestDigest,
      coreSha256: storedPayload.coreSha256,
      publishedAt: storedPayload.publishedAt,
      seq: line.seq,
    }
  }

  // T-U25：投递留痕行闭集键（多余键 / 非法值一律 E_USAGE，不静默丢弃）。
  const DELIVERED_KEYS = new Set(['eventId', 'sink', 'at', 'via', 'count'])
  // T-U25：失败留痕行闭集键（原七键 + attempt / nextRetryAt / code）。
  const FAILED_KEYS = new Set([
    'eventId', 'sink', 'reason', 'detail', 'gateId', 'runId', 'dedupKey',
    'attempt', 'nextRetryAt', 'code',
  ])

  function appendDelivered(input = {}) {
    ensureOpenWritable('appendDelivered')
    const { eventId, sink, at, via, count } = input
    for (const key of Object.keys(input)) {
      if (!DELIVERED_KEYS.has(key)) {
        fail('E_USAGE', `gate-center-store appendDelivered：形状非法（未知键 ${key}）`, { problems: [key] })
      }
    }
    if (!nonEmptyString(eventId) || !nonEmptyString(sink)) {
      fail('E_USAGE', 'gate-center-store appendDelivered：形状非法（eventId / sink 非空串）', {
        problems: ['eventId', 'sink'].filter((p) => (p === 'eventId' ? !nonEmptyString(eventId) : !nonEmptyString(sink))),
      })
    }
    if (via !== undefined && !nonEmptyString(via)) {
      fail('E_USAGE', 'gate-center-store appendDelivered：形状非法（via 非空串）', { problems: ['via'] })
    }
    if (count !== undefined && !(Number.isInteger(count) && count > 0)) {
      fail('E_USAGE', 'gate-center-store appendDelivered：形状非法（count 正整数）', { problems: ['count'] })
    }
    const atValue = typeof at === 'number' && Number.isFinite(at) ? at : now()
    // 每 (eventId, sink) 至多一条 delivered（幂等：已投递 → 不新增行）。digest 批次用合成
    // eventId（`digest:<runId>:<bucket>:<n>`）留痕摘要卡，不与真实发布行冲突。
    const sinks = projection.deliveredSinksByEventId.get(eventId)
    if (sinks != null && sinks.has(sink)) {
      return { deduplicated: true, eventId, sink }
    }
    const record = projection.recordByEventId.get(eventId)
    appendLine('delivered', {
      centerEventId: record?.centerEventId ?? ownCenterEventId(),
      eventId,
      sink,
      at: atValue,
      ...(via !== undefined ? { via } : {}),
      ...(count !== undefined ? { count } : {}),
    })
    refreshAfterAppend()
    return { deduplicated: false, eventId, sink }
  }

  function appendFailed(input = {}) {
    ensureOpenWritable('appendFailed')
    const { eventId, sink, reason, detail, gateId, runId, dedupKey, attempt, nextRetryAt, code } = input
    for (const key of Object.keys(input)) {
      if (!FAILED_KEYS.has(key)) {
        fail('E_USAGE', `gate-center-store appendFailed：形状非法（未知键 ${key}）`, { problems: [key] })
      }
    }
    if (!nonEmptyString(reason)) {
      fail('E_USAGE', 'gate-center-store appendFailed：形状非法（reason 非空串）', { problems: ['reason'] })
    }
    if (attempt !== undefined && !(Number.isInteger(attempt) && attempt > 0)) {
      fail('E_USAGE', 'gate-center-store appendFailed：形状非法（attempt 正整数）', { problems: ['attempt'] })
    }
    if (nextRetryAt !== undefined && !(nextRetryAt === null || (typeof nextRetryAt === 'number' && Number.isFinite(nextRetryAt)))) {
      fail('E_USAGE', 'gate-center-store appendFailed：形状非法（nextRetryAt 有限数或 null）', { problems: ['nextRetryAt'] })
    }
    if (code !== undefined && !nonEmptyString(code)) {
      fail('E_USAGE', 'gate-center-store appendFailed：形状非法（code 非空串）', { problems: ['code'] })
    }
    const record = nonEmptyString(eventId) ? projection.recordByEventId.get(eventId) : null
    const failedPayload = {
      centerEventId: record?.centerEventId ?? ownCenterEventId(),
      eventId: nonEmptyString(eventId) ? eventId : null,
      sink: nonEmptyString(sink) ? sink : null,
      reason,
      ...(detail !== undefined ? { detail } : {}),
      ...(gateId !== undefined ? { gateId } : {}),
      ...(runId !== undefined ? { runId } : {}),
      ...(dedupKey !== undefined ? { dedupKey } : {}),
      ...(attempt !== undefined ? { attempt } : {}),
      ...(nextRetryAt !== undefined ? { nextRetryAt } : {}),
      ...(code !== undefined ? { code } : {}),
      at: now(),
    }
    scanTokens(failedPayload, 'appendFailed')
    appendLine('failed', failedPayload)
    refreshAfterAppend()
    return { eventId: failedPayload.eventId, sink: failedPayload.sink, reason }
  }

  function appendAnswered(input = {}) {
    ensureOpenWritable('appendAnswered')
    const { eventId, decision, source, channel, actor, receipt, requestDigest } = input
    if (!nonEmptyString(eventId)) {
      fail('E_USAGE', 'gate-center-store appendAnswered：形状非法（eventId 非空串）', { problems: ['eventId'] })
    }
    // 一次性回执 / 已结算不覆盖：eventId 已答 → 返回既有裁决（不写新行）；
    // 同 receipt.nonce 且绑定同一 eventId → 同上。
    // F2（补丁轮）：nonce 复用但绑定的 eventId 不同（两道 gate 各自结算后适配器复用了同 nonce）→
    // 内核已对本次结算 applied，吞掉会让本 eventId 永远无 answered 行（重启后误报待办 / stray）——
    // 为当前 eventId 补写一条 answered 行（nonce 首写者胜的索引不变；各自 eventId 独立幂等）。
    const existingAnswered = projection.answeredByEventId.get(eventId)
    if (existingAnswered != null) {
      return { deduplicated: true, answered: clone(existingAnswered) }
    }
    const nonce = nonceOf(receipt)
    if (nonce !== null && nonceByEventId.has(nonce)) {
      const existingEventId = nonceByEventId.get(nonce)
      if (existingEventId === eventId) {
        const existing = projection.answeredByEventId.get(existingEventId)
        if (existing != null) {
          return { deduplicated: true, answered: clone(existing) }
        }
      }
      // existingEventId !== eventId → 落下继续为当前 eventId 写行（见上注）。
    }
    const record = projection.recordByEventId.get(eventId)
    if (record == null) {
      fail('E_USAGE', 'gate-center-store appendAnswered：eventId 无对应 published 行（零写入）', {
        problems: ['eventId'],
      })
    }
    const answeredPayload = {
      centerEventId: record.centerEventId,
      eventId,
      decision,
      source,
      channel,
      actor,
      receipt: clone(receipt),
      requestDigest: requestDigest ?? record.requestDigest ?? null,
      at: now(),
    }
    scanTokens(answeredPayload, 'appendAnswered')
    appendLine('answered', answeredPayload)
    refreshAfterAppend()
    const nonceAfter = nonceOf(receipt)
    if (nonceAfter !== null && !nonceByEventId.has(nonceAfter)) {
      nonceByEventId.set(nonceAfter, eventId)
    }
    return { deduplicated: false, answered: clone(answeredPayload) }
  }

  function appendExpired(eventId) {
    ensureOpenWritable('appendExpired')
    if (!nonEmptyString(eventId)) {
      fail('E_USAGE', 'gate-center-store appendExpired：形状非法（eventId 非空串）', { problems: ['eventId'] })
    }
    if (projection.expiredEventIds.has(eventId)) return { deduplicated: true, eventId }
    const record = projection.recordByEventId.get(eventId)
    appendLine('expired', {
      centerEventId: record?.centerEventId ?? ownCenterEventId(),
      eventId,
      at: now(),
      deadline: record?.deadline ?? null,
    })
    refreshAfterAppend()
    return { deduplicated: false, eventId }
  }

  // T-U25：投递索引（只读）——delivered 行 + 带非空 sink 的 failed 行（不论 reason 取值）。
  // 退避（attempt 序）与耗尽判定的唯一事实源。R1-P0-1：索引按「带 sink 的 failed 行」识别——
  // 只有投递失败会写 sink（伪造 / 非法发布行无 sink，天然排除）；failed.reason 保持 sink 自报值
  // （U-13-d 兼容），无自报 / 适配器抛错仍记 'delivery-failed'。
  function deliveryState() {
    if (corrupted || !opened) {
      return { delivered: [], failures: [] }
    }
    const delivered = []
    for (const [eventId, sinks] of projection.deliveredSinksByEventId) {
      for (const sink of sinks) {
        delivered.push({ eventId, sink })
      }
    }
    const counts = new Map()
    const failures = []
    for (const row of projection.failed) {
      if (!isPlainObject(row)) continue
      // R1-P0-1：失败索引只看 sink 归属，不看 reason——sink 自报失败原因的行同样计入退避，
      // 否则自报 reason 的 sink 会无限重投、永不耗尽（复核 P0-1）。伪造 / 非法发布行无 sink，
      // 被 :1274（现下一行）的 sink 非空校验天然排除。
      if (!nonEmptyString(row.eventId) || !nonEmptyString(row.sink)) continue
      const key = `${row.eventId}\u0000${row.sink}`
      const attempt = (counts.get(key) ?? 0) + 1
      counts.set(key, attempt)
      failures.push({
        eventId: row.eventId,
        sink: row.sink,
        at: typeof row.at === 'number' && Number.isFinite(row.at) ? row.at : null,
        attempt,
      })
    }
    return { delivered, failures }
  }

  function close() {
    // F10（补丁轮）：unlink 前读回锁文件确认 pid === process.pid（他人接管 / 锁内容被改 → 不删 + 告警）。
    // F8 降级只读不清 lockOwned（锁文件仍是本实例创建的）→ close 仍按 pid 归属清理自己的锁，
    // 降级实例不遗留死锁；从未持锁的只读实例（GC-s6 第二 store）不触碰他人的锁。
    if (lockOwned) {
      try {
        if (fs.existsSync(lockPath)) {
          let ownerPid = null
          try {
            const parsed = JSON.parse(fs.readFileSync(lockPath, 'utf8').trim() || '{}')
            if (Number.isInteger(parsed?.pid)) ownerPid = parsed.pid
          } catch {
            ownerPid = null
          }
          if (ownerPid === process.pid) {
            fs.unlinkSync(lockPath)
          } else {
            log(`E_RUN_LOCKED: gate-center close：锁文件已非本进程持有（pid=${ownerPid ?? '?'}），不删除`)
          }
        }
      } catch {
        // 锁文件已被外部清理（或接管）——close 幂等。
      }
      lockOwned = false
    }
    locked = false
    closed = true
    return state()
  }

  return {
    open,
    appendPublished,
    appendDelivered,
    appendFailed,
    appendAnswered,
    appendExpired,
    pending,
    recordOf,
    answeredOf,
    receiptOf,
    redeliverable,
    discrepancies,
    events,
    state,
    close,
    // 最小补充读面（任务书 §1.3 方法表之外；README 口径节登记）：
    publishedOf, // (runId, gateId) → published payload：gate-center settle 重启后定位记录（U-13-b）
    forged: forgedList, // 重放伪造清单（U-34-b/c 读面）
    sweepExpired, // R8 显式过期结算入口（open/pending 内部同款）
    deliveryState, // T-U25：投递索引（delivered 行 + 带 sink 的 failed 行，R1-P0-1）——退避 / 耗尽判定源
  }
}
