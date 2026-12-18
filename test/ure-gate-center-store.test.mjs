// URE/T-U12a（P-7）插件侧测试：通知中心账本 lib/gate-center-store.js + gate-center 挂 store 接线
// 契约源：任务书 tmp/ure-t-u12a/lead-brief.md §1.3/§1.4/§4/§5（用例映射 + mutation M1–M9）
// + 冻结口径 docs/20 L92（事件闭集 / 只记投递生命周期）/ docs/21 L106–123（待办表 + 崩溃矩阵 C1/C3/C7/C8）。
//
// 用例映射（任务书 §4）：
//   [U-12a-s0] 纯函数畸形输入不抛（parseLedgerText / noticeCoreOf / verifyRecordBinding / projectLedger）
//   [U-12a-s1] parseLedgerText：空文本 / 尾行撕裂 / 中间行坏
//   [U-12a-s2] verifyRecordBinding：B1 正/负（gate-mismatch）+ B2 负（digest-mismatch）
//   [U-12a-s3] projectLedger：幂等索引 + todos / overdue / delivered / failed 投影
//   [U-12a-x0] store 配置负例：缺 dir/runsDir/kernel → E_USAGE{problems}
//   [GC-s10]   带中心 store 的 publish 形状负例：source.path 缺失 → E_USAGE 零写入
//   [U-13-a]   重启后完整：publish → delivered → settle → close → 新 store open：events 相等 / headHash 相同 /
//              pending 空 / answeredOf 有值
//   [U-13-b]   已结算不覆盖：同 eventId 异内容 publish → E_GATE_STRAY + failed 留痕 + 无新 published 行；
//              再 settle → stray/duplicate + 既有裁决 + 无新 answered 行 + 引擎零调用
//   [U-13-c]   孤儿不投递（journal 缺失）：redeliverable 空 + discrepancy pending-but-run-terminal
//   [U-13-c2]  取消后孤儿不投递：cancelled 终态 + engineValue 'cancelled'
//   [U-13-d]   不重复投递：重启后 redeliver 只对无 delivered 的 sink 各投一次；再 redeliver 零调用；失败 sink 记 failed
//   [U-34-a]   发布时 gateId 与派生值不符 → E_GATE_STRAY{detail:'gate-mismatch'} + failed{forged-notification} +
//              pending 空 + rejects 留痕
//   [U-34-b]   账本被改（链有效、payloadDigest 未改）→ forged 清单 + 不进 pending/redeliverable
//   [U-34-c]   账本被注入（B1/B2 自洽、引擎账本无开闸事件）→ forged{not-found} + redeliverable 仅剩真实条
//   [U-44-C1]  重启后同 dedupKey 同内容再 publish → 既有 eventId + 行数不变
//   [U-44-C3]  redeliverable = 待办 − 过期 − 孤儿 − 已答 − forged − engineMismatch
//   [U-44-C7]  run 取消后迟到 settle → stray/unavailable + applySettlement 零调用 + 行数不变
//   [U-44-C8]  三种 discrepancies 各一条 + 重放前后行数不变（零自动改写）
//   [U-26-l]   draft 展开序：适配器 evidence 塞 decision/eventId/rationale 不得覆盖调用方（§1.4 微改）
//   [U-26-x0]  store === null：storeState null / discrepancies [] / redeliver {0,0,0}
//   [GC-s4]    链完整性：改中间行（不重算）→ corrupted fail-closed（pending 空 / append* E_JOURNAL_CORRUPT /
//              events 仍可读）
//   [GC-s5]    尾行撕裂 → tornTail:1 且其余完整重放
//   [GC-s6]    单写者锁：第二个 store 只读 + append E_RUN_LOCKED；死 pid 锁接管
//   [GC-s7]    账本文本不含令牌明文（pub1-/stl1-/wrt1-/dg1-）
//   [GC-s8]    过期：deadline 已过 → open 时 sweep 落 expired + 移出待办 + 不重投
//   [GC-s9]    R7 指纹：coreSha256 ≠ 当前指纹 → 不投递 + E_CORE_HASH_MISMATCH 留痕；任一 null 不判
//
// 补丁轮用例（Lead 2026-12-08 复核处置 F1–F11；mutation M10）：
//   [F1-a]  settle answered 落账失败 → ok:true + result 仍引擎结果 + receiptRecorded:false + warnings；
//           正常路径返回体不含新键；重启重放 discrepancies 见 pending-but-engine-decided
//   [F2-a]  两 eventId 同 nonce 先后 settle → 两条 answered 各自绑定；pending/redeliverable 均不含；重启一致
//   [F3-a]  failed 留痕含令牌前缀（dedupKey/gateId 调用方可控）→ 拒写该行 + 账本全文无四前缀 + E_GATE_STRAY 照旧
//   [F5-a]  末行完整 JSON 缺尾换行 → open 补写；append 不黏行；重 open 零 torn、链过、记录全在
//   [F6-a]  publish 顶层 evidence/Receipt（大小写变体）→ E_GATE_STRAY{caller-evidence} + failed 留痕 +
//           rejects 留痕 + items 不含
//   [F6-b]  store === null 同口径：evidence 夹带 → E_GATE_STRAY + rejects 留痕（内存模式偏离注记）
//   [F7-a]  R7 指纹失配 → state().engineMismatch 列表（只读读面）+ 不投递
//   [F8-a]  open 后外部追加一行再 append → E_RUN_LOCKED「账本已被其它写者修改」+ 只读降级；再次 open 正常
//   [F9-a]  redeliver 留痕抛错不中断 → 后续 sink 仍被投递
//   [F10-a] close() pid 校验：锁文件被改写为他人 pid → 不删除 + close 幂等
//   [F11-a] writeSync 短写（注入半行）→ E_JOURNAL_CORRUPT + corrupted；重 open torn-tail 修复、行数不增
//
// 引擎装配：真实 flow-core 适配层（与 test/ure-gate-center-api.test.mjs 同款造法；store 的 kernel 选项
// 直接传 flow-core/index.js 公开导出子集——与 lib/core-adapter.js 的解析契约一致）。

import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import * as flowCore from '../flow-core/index.js'
import { createGateCenter } from '../lib/gate-center.js'
import {
  createGateCenterStore,
  parseLedgerText,
  verifyRecordBinding,
  noticeCoreOf,
  projectLedger,
} from '../lib/gate-center-store.js'

const { GATE_OPENED, GATE_DECIDED, GATE_APPLIED, RUN_ENDED } = flowCore.JOURNAL_EVENT

// ───────────────────────── 夹具（照抄 ure-gate-center-api.test.mjs 的造法） ─────────────────────────

function tempDir(prefix) {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix))
}

/** 即答执行器（桥形状）。 */
function makeExecutor() {
  return {
    async run(nodeSpec, _input, scope) {
      return { output: { ok: true, node: nodeSpec.id }, sessionId: `sess:${scope.runId}:${nodeSpec.id}`, stopReason: 'completed' }
    },
  }
}

/** 永远 pending 的审批端口（run 以 suspended 返回）。 */
function pendingPort() {
  return {
    available: () => true,
    async request() {
      return { kind: 'pending', ref: 'APR-PENDING' }
    },
    mint() {},
    verifyRef() {
      return { valid: false, reason: 'unknown approvalRef' }
    },
  }
}

/** 请求永不返回的审批端口（run 停在等待审批）。 */
function hangPort() {
  return {
    available: () => true,
    request: () => new Promise(() => {}),
    mint() {},
    verifyRef() {
      return { valid: false, reason: 'unknown approvalRef' }
    },
  }
}

/** 单门禁 DSL（start → g(human_gate) → s2(session) → end；两面均合法）。 */
function gateFlowOf(id, gateConfig = {}) {
  return {
    id,
    dslVersion: '0.1',
    nodes: [
      { id: 'start', type: 'start' },
      { id: 'g', type: 'human_gate', config: { prompt: '是否批准发布？', timeoutMs: 3_600_000, ...gateConfig } },
      { id: 's2', type: 'session', config: { prompt: 'do s2' } },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'g' },
      { from: 'g', to: 's2' },
      { from: 's2', to: 'end' },
    ],
  }
}

function readEntries(dir, runId) {
  const file = path.join(dir, 'runs', `${runId}.jsonl`)
  if (!fs.existsSync(file)) return null
  const parsed = []
  for (const line of fs.readFileSync(file, 'utf8').split('\n')) {
    if (line.trim() === '') continue
    try {
      parsed.push(JSON.parse(line))
    } catch {
      // 半行（并发写盘窗口）：跳过。
    }
  }
  return parsed
}

function entryOf(entries, event) {
  return entries?.find((item) => item.event === event) ?? null
}

function payloadOf(entries, event) {
  const found = entryOf(entries, event)
  return found ? found.payload : null
}

/** 挂起 run：适配层 run → suspended；读出 gate/opened 载荷。 */
async function suspendedRun(runId, { face = 'dag', gateConfig = {} } = {}) {
  const dir = tempDir(`ure-tu12a-${runId.toLowerCase()}-`)
  const adapter = flowCore.createEngine({ executor: makeExecutor() })
  const flow = gateFlowOf(`ure-tu12a-${runId}`, gateConfig)
  const request = { flow, runId, storageDir: dir, approvalPort: pendingPort() }
  if (face === 'dag') request.engineFace = 'dag'
  const result = await adapter.run(request)
  assert.equal(result.status, 'suspended', `run 必须挂起：${JSON.stringify(result.error ?? result)}`)
  const entries = readEntries(dir, runId)
  const opened = payloadOf(entries, GATE_OPENED)
  assert.ok(opened !== null, '必须落 gate/opened')
  return { adapter, dir, flow, result, entries, opened, gateId: opened.gateId, runId }
}

/** 活跃等待审批的 run（hangPort）：轮询等 gate/opened 落账后返回（取消类用例用）。 */
async function liveWaitingRun(runId) {
  const dir = tempDir(`ure-tu12a-${runId.toLowerCase()}-`)
  const adapter = flowCore.createEngine({ executor: makeExecutor() })
  const flow = gateFlowOf(`ure-tu12a-${runId}`)
  const running = adapter.run({ flow, runId, storageDir: dir, engineFace: 'dag', approvalPort: hangPort() })
  const deadline = Date.now() + 10_000
  let opened = null
  while (opened === null) {
    const entries = readEntries(dir, runId)
    if (entries !== null) opened = payloadOf(entries, GATE_OPENED)
    if (opened !== null) break
    if (Date.now() > deadline) throw new Error(`gate/opened 未在 10s 内落账：${runId}`)
    await new Promise((resolve) => setTimeout(resolve, 25))
  }
  return { adapter, dir, flow, running, opened, gateId: opened.gateId, runId }
}

/** 同一存储根下顺序挂起多个 run（共享一个适配层；账本核对共用 runsDir）。 */
async function suspendedRunsIn(root, runIds) {
  const adapter = flowCore.createEngine({ executor: makeExecutor() })
  const flows = {}
  const openedByRun = {}
  for (const runId of runIds) {
    const flow = gateFlowOf(`ure-tu12a-${runId}`)
    const result = await adapter.run({ flow, runId, storageDir: root, approvalPort: pendingPort(), engineFace: 'dag' })
    assert.equal(result.status, 'suspended', `run 必须挂起：${runId} ${JSON.stringify(result.error ?? result)}`)
    const entries = readEntries(root, runId)
    const opened = payloadOf(entries, GATE_OPENED)
    assert.ok(opened !== null, `必须落 gate/opened：${runId}`)
    openedByRun[runId] = opened
    flows[runId] = flow
  }
  return { adapter, dir: root, flows, openedByRun }
}

/** 从 gate/opened 载荷构造中心发布载荷（payload 与账本同源；source.path=null 原样——store 模式须覆盖）。 */
function publishInputOf(runId, opened, capability, overrides = {}) {
  return {
    capability,
    eventId: `ev-${runId}`,
    source: { engine: 'ure', runId, path: null, nodeId: 'g', sessionId: null, label: null },
    kind: 'approval_request',
    title: `待审批 ${runId}`,
    body: '是否批准发布？',
    urgency: 'normal',
    deadline: null,
    ttl: 3_600_000,
    choices: [
      { id: 'approve', label: '批准' },
      { id: 'reject', label: '驳回' },
    ],
    payload: {
      gateId: opened.gateId,
      planId: null,
      attempt: opened.attempt,
      questionDigest: opened.questionDigest,
      choicesDigest: opened.choicesDigest,
    },
    replyTo: { kind: 'gate', ref: opened.gateId },
    dedupKey: `${runId}:${opened.gateId}:${opened.attempt}`,
    ...overrides,
  }
}

/** store 模式发布输入（B1 绑定需要 source.path='/'——根级节点路径与引擎派生一致）。 */
function storePublishInputOf(runId, opened, capability, overrides = {}) {
  return publishInputOf(runId, opened, capability, {
    source: { engine: 'ure', runId, path: '/', nodeId: 'g', sessionId: null, label: null },
    ...overrides,
  })
}

/** 通道适配器登记表（T-U19-P 同款；host-approval 出宿主回执证据）。 */
function channelRegistry({ hostApprovalRef = 'APR-TU12A-1' } = {}) {
  return {
    'host-approval': ({ runId, gateId, record, context }) => {
      assert.ok(typeof runId === 'string' && runId.length > 0, '适配器收到 runId')
      assert.ok(typeof gateId === 'string' && gateId.length > 0, '适配器收到 gateId')
      assert.ok(record?.payload?.gateId === gateId, '适配器收到中心记录副本')
      assert.equal(context, 'ctx-tu12a', 'context 原样透传')
      return { source: 'human', channel: 'host-approval', actor: 'user-1', receipt: { hostApprovalRef } }
    },
    panel: ({ runId, record }) => {
      assert.ok(typeof runId === 'string' && runId.length > 0, '适配器收到 runId')
      return { source: 'human', channel: 'panel', actor: 'user-panel', receipt: { panelReceiptId: 'pr-1' } }
    },
  }
}

function settleArgsOf(runId, gateId, overrides = {}) {
  return {
    runId,
    gateId,
    via: 'host-approval',
    decision: 'approve',
    rationale: '同意发布',
    context: 'ctx-tu12a',
    ...overrides,
  }
}

function settleOptionsOf(flow, dir, face = 'dag') {
  return {
    flowInput: flow,
    journalDir: path.join(dir, 'runs'),
    ...(face === 'dag' ? { engineFace: 'dag' } : {}),
  }
}

/** 引擎调用计数包装。 */
function countingEngine(engine) {
  const calls = { capabilitiesOf: 0, prepareSettlement: 0, applySettlement: 0 }
  return {
    calls,
    engine: {
      capabilitiesOf(runId) {
        calls.capabilitiesOf += 1
        return engine.capabilitiesOf(runId)
      },
      prepareSettlement(runId, gateId, payload, draft) {
        calls.prepareSettlement += 1
        return engine.prepareSettlement(runId, gateId, payload, draft)
      },
      async applySettlement(runId, settleCapability, envelope, options) {
        calls.applySettlement += 1
        return engine.applySettlement(runId, settleCapability, envelope, options)
      },
    },
  }
}

/** prepareSettlement draft 捕获包装（U-26-l 展开序断言）。 */
function draftCapturingEngine(engine) {
  const drafts = []
  return {
    drafts,
    engine: {
      capabilitiesOf(runId) {
        return engine.capabilitiesOf(runId)
      },
      prepareSettlement(runId, gateId, payload, draft) {
        drafts.push(structuredClone(draft))
        return engine.prepareSettlement(runId, gateId, payload, draft)
      },
      async applySettlement(runId, settleCapability, envelope, options) {
        return engine.applySettlement(runId, settleCapability, envelope, options)
      },
    },
  }
}

async function capture(promise) {
  try {
    return { ok: true, value: await promise }
  } catch (error) {
    return { ok: false, error }
  }
}

function captureSync(fn) {
  try {
    return { ok: true, value: fn() }
  } catch (error) {
    return { ok: false, error }
  }
}

function rmDir(dir) {
  fs.rmSync(dir, { recursive: true, force: true })
}

// ───────────────────────── store 侧夹具 ─────────────────────────

/** kernel 子集（与 lib/core-adapter.js 挂载面一致：flow-core/index.js 公开导出直通）。 */
function storeKernelOf() {
  return {
    hashJournalEntry: flowCore.hashJournalEntry,
    verifyJournal: flowCore.verifyJournal,
    readJournal: flowCore.readJournal,
    journalFilePath: flowCore.journalFilePath,
    canonicalJson: flowCore.canonicalJson,
    digestOf: flowCore.digestOf,
    deriveGateId: flowCore.deriveGateId,
    requestDigestOf: flowCore.requestDigestOf,
    GENESIS_HASH: flowCore.GENESIS_HASH,
  }
}

/**
 * 创建并 open 一个 store。options 覆盖 dir / runsDir / engineStatus / engineFingerprint / log / now。
 * 返回 { store, state, logs }。
 */
async function openStore(options) {
  const logs = []
  const store = createGateCenterStore({
    kernel: storeKernelOf(),
    engineStatus: async () => null,
    engineFingerprint: () => null,
    log: (message) => logs.push(String(message)),
    ...options,
  })
  const state = await store.open()
  return { store, state, logs }
}

function ledgerFileOf(centerDir) {
  return path.join(centerDir, 'pending.jsonl')
}

function readLedgerLines(centerDir) {
  const file = ledgerFileOf(centerDir)
  if (!fs.existsSync(file)) return []
  return fs
    .readFileSync(file, 'utf8')
    .split('\n')
    .filter((line) => line.trim() !== '')
    .map((line) => JSON.parse(line))
}

function readLedgerText(centerDir) {
  const file = ledgerFileOf(centerDir)
  return fs.existsSync(file) ? fs.readFileSync(file, 'utf8') : ''
}

/**
 * 追加一条链有效的账本行（伪造测试用）：centerEventId 缺省 = gc-<seq>；
 * payloadHash = digestOf(payload)（与 verifyJournal 重算口径一致）；链 hash 走 flow-core 公开导出。
 */
function appendFabricatedLine(centerDir, event, payload) {
  const file = ledgerFileOf(centerDir)
  const lines = fs.existsSync(file)
    ? fs.readFileSync(file, 'utf8').split('\n').filter((line) => line.trim() !== '')
    : []
  const seq = lines.length + 1
  const finalPayload = { ...payload, centerEventId: payload.centerEventId ?? `gc-${seq}` }
  const record = {
    v: 1,
    seq,
    ts: 1_700_000_000_000,
    run: 'gate-center',
    event,
    payload: finalPayload,
    payloadHash: flowCore.digestOf(finalPayload),
    prevHash: lines.length > 0 ? JSON.parse(lines[lines.length - 1]).hash : flowCore.GENESIS_HASH,
  }
  record.hash = flowCore.hashJournalEntry(record)
  fs.appendFileSync(file, JSON.stringify(record) + '\n')
  return record
}

/** U-34-b：改第一条 published 行的 body（title），重算该行起全部链字段（链有效、payloadDigest 旧值保留）。 */
function retamperPublishedTitle(centerDir, newTitle) {
  const file = ledgerFileOf(centerDir)
  const lines = fs.readFileSync(file, 'utf8').split('\n').filter((line) => line.trim() !== '')
  const records = lines.map((line) => JSON.parse(line))
  const index = records.findIndex((record) => record.event === 'published')
  assert.ok(index >= 0, '必须存在 published 行')
  records[index].payload.title = newTitle
  records[index].payloadHash = flowCore.digestOf(records[index].payload)
  for (let i = index; i < records.length; i += 1) {
    records[i].prevHash = i === 0 ? flowCore.GENESIS_HASH : records[i - 1].hash
    records[i].hash = flowCore.hashJournalEntry(records[i])
  }
  fs.writeFileSync(file, records.map((record) => JSON.stringify(record) + '\n').join(''))
}

/** U-34-b/GC-s4：破坏链（改第一条 published 行 payload，不重算任何 hash）。 */
function tamperMiddleLinePayload(centerDir) {
  const file = ledgerFileOf(centerDir)
  const lines = fs.readFileSync(file, 'utf8').split('\n').filter((line) => line.trim() !== '')
  const records = lines.map((line) => JSON.parse(line))
  const index = records.findIndex((record) => record.event === 'published')
  assert.ok(index >= 0, '必须存在 published 行')
  records[index].payload.title = '被篡改的标题（不重算链）'
  fs.writeFileSync(file, records.map((record) => JSON.stringify(record) + '\n').join(''))
}

/** 构造 B1/B2 自洽的 published payload（伪造注入用；B3 由 runId 是否有真实开闸事件决定）。 */
function fabricatedPublishedPayload({
  eventId,
  runId,
  gateId,
  attempt,
  questionDigest,
  choicesDigest,
  deadline,
  dedupKey,
  coreSha256 = null,
  title = `注入 ${eventId}`,
}) {
  const source = { engine: 'ure', runId, path: '/', nodeId: 'g' }
  const payload = { gateId, planId: null, attempt, questionDigest, choicesDigest }
  const record = {
    eventId,
    source,
    kind: 'approval_request',
    title,
    body: '是否批准发布？',
    urgency: 'normal',
    deadline,
    ttl: 3_600_000,
    choices: [
      { id: 'approve', label: '批准' },
      { id: 'reject', label: '驳回' },
    ],
    payload,
    replyTo: null,
    dedupKey,
    publishedAt: 1_700_000_000_000,
    coreSha256,
  }
  record.payloadDigest = flowCore.digestOf(noticeCoreOf(record))
  record.requestDigest = flowCore.requestDigestOf({ gateId, attempt, questionDigest, choicesDigest })
  return record
}

// ───────────────────────── 纯函数 ─────────────────────────

test('[U-12a-s0] 纯函数对畸形输入不抛', () => {
  // parseLedgerText：非字符串 / 空串。
  for (const input of [null, undefined, 42, {}, '']) {
    const parsed = parseLedgerText(input)
    assert.deepEqual(parsed, { records: [], tornTail: false, corrupted: false, parseError: null, tailNeedsNewline: false })
  }
  // noticeCoreOf：非对象。
  assert.equal(noticeCoreOf(null), null)
  assert.equal(noticeCoreOf('x'), null)
  const core = noticeCoreOf({ eventId: 'e1', source: 'not-object', payload: {} })
  assert.deepEqual(core.source, { engine: undefined, runId: undefined, path: undefined, nodeId: undefined })
  // verifyRecordBinding：非对象 / 缺 kernel。
  assert.equal(verifyRecordBinding(null, null).ok, false)
  assert.equal(verifyRecordBinding({ eventId: 'e1' }, null).detail, 'gate-mismatch')
  assert.equal(verifyRecordBinding({ eventId: 'e1' }, { deriveGateId: flowCore.deriveGateId }).detail, 'gate-mismatch')
  // projectLedger：非数组。
  const empty = projectLedger(null)
  assert.equal(empty.published.length, 0)
  assert.equal(empty.todos.length, 0)
  assert.deepEqual(projectLedger('nope').todos, [])
  assert.deepEqual(projectLedger([{ event: 'bogus', payload: {} }]).todos, [])
})

test('[U-12a-s1] parseLedgerText：空 / 尾行撕裂 / 中间行坏', () => {
  const one = parseLedgerText('{"a":1}\n')
  assert.deepEqual(one.records, [{ a: 1 }])
  assert.equal(one.tornTail, false)
  assert.equal(one.corrupted, false)
  // 尾行撕裂：最后一行解析失败且无尾换行 → tornTail，丢弃。
  const torn = parseLedgerText('{"a":1}\n{"broken"')
  assert.deepEqual(torn.records, [{ a: 1 }])
  assert.equal(torn.tornTail, true)
  assert.equal(torn.corrupted, false)
  // 中间行坏（尾行完好）→ corrupted。
  const broken = parseLedgerText('{"broken"\n{"a":1}\n')
  assert.deepEqual(broken.records, [{ a: 1 }])
  assert.equal(broken.tornTail, false)
  assert.equal(broken.corrupted, true)
  assert.ok(broken.parseError !== null)
  // 空行跳过。
  const blank = parseLedgerText('\n\n{"a":1}\n\n')
  assert.deepEqual(blank.records, [{ a: 1 }])
})

test('[U-12a-s2] verifyRecordBinding：B1 正/负 + B2 负（真实 run 派生值）', { timeout: 60_000 }, async () => {
  const h = await suspendedRun('R-TU12A-BIND')
  try {
    const ctx = storeKernelOf()
    const { attempt, questionDigest, choicesDigest } = h.opened
    const gateId = flowCore.deriveGateId({
      runId: h.runId,
      path: '/',
      planId: null,
      attempt,
      questionDigest,
      choicesDigest,
    })
    assert.equal(gateId, h.opened.gateId, 'store 侧派生与引擎 gate/opened 一致（B1 对齐前提）')
    const record = {
      eventId: 'ev-bind',
      source: { engine: 'ure', runId: h.runId, path: '/', nodeId: 'g' },
      kind: 'approval_request',
      title: 't',
      body: 'b',
      urgency: 'normal',
      deadline: null,
      ttl: 1_000,
      choices: [{ id: 'approve' }],
      payload: { gateId, planId: null, attempt, questionDigest, choicesDigest },
      replyTo: null,
      dedupKey: 'dk-bind',
      payloadDigest: flowCore.digestOf(
        noticeCoreOf({ eventId: 'ev-bind', source: { engine: 'ure', runId: h.runId, path: '/', nodeId: 'g' }, kind: 'approval_request', title: 't', body: 'b', urgency: 'normal', deadline: null, ttl: 1_000, choices: [{ id: 'approve' }], payload: { gateId, planId: null, attempt, questionDigest, choicesDigest }, replyTo: null, dedupKey: 'dk-bind' }),
      ),
      requestDigest: flowCore.requestDigestOf({ gateId, attempt, questionDigest, choicesDigest }),
    }
    const ok = verifyRecordBinding(record, ctx)
    assert.equal(ok.ok, true)
    assert.equal(ok.detail, null)
    assert.equal(ok.payloadDigest, record.payloadDigest)
    assert.equal(ok.requestDigest, record.requestDigest)
    // B1 负：gateId 不符。
    const b1 = verifyRecordBinding({ ...record, payload: { ...record.payload, gateId: 'g-forged' } }, ctx)
    assert.equal(b1.ok, false)
    assert.equal(b1.detail, 'gate-mismatch')
    // B2 负：payloadDigest 不符（payload 改了、digest 未改）。
    const b2 = verifyRecordBinding(
      { ...record, payloadDigest: 'sha256:' + '0'.repeat(64) },
      ctx,
    )
    assert.equal(b2.ok, false)
    assert.equal(b2.detail, 'digest-mismatch')
    // B2 负（requestDigest 不符）。
    const b2b = verifyRecordBinding(
      { ...record, requestDigest: 'sha256:' + '1'.repeat(64) },
      ctx,
    )
    assert.equal(b2b.ok, false)
    assert.equal(b2b.detail, 'digest-mismatch')
  } finally {
    rmDir(h.dir)
  }
})

test('[U-12a-s3] projectLedger：索引 + todos / overdue / delivered / failed', () => {
  const rows = [
    { event: 'published', payload: { eventId: 'e1', dedupKey: 'd1', deadline: 100, payload: { gateId: 'g1' } } },
    { event: 'answered', payload: { eventId: 'e1', decision: 'approve' } },
    { event: 'published', payload: { eventId: 'e2', dedupKey: 'd2', deadline: 50, payload: { gateId: 'g2' } } },
    { event: 'expired', payload: { eventId: 'e3' } },
    { event: 'published', payload: { eventId: 'e3', dedupKey: 'd3', deadline: 200, payload: { gateId: 'g3' } } },
    { event: 'delivered', payload: { eventId: 'e2', sink: 's1' } },
    { event: 'delivered', payload: { eventId: 'e2', sink: 's2' } },
    { event: 'failed', payload: { eventId: null, sink: null, reason: 'x', at: 1 } },
  ]
  const projection = projectLedger(rows, { now: 100 })
  assert.equal(projection.published.length, 3)
  // todos：排除 answered(e1) 与 expired(e3)。
  assert.deepEqual(projection.todos.map((todo) => todo.eventId), ['e2'])
  // overdue：e2 deadline=50 <= now=100。
  assert.deepEqual(projection.overdue.map((todo) => todo.eventId), ['e2'])
  assert.equal(projection.recordByEventId.get('e2').dedupKey, 'd2')
  assert.equal(projection.eventIdByDedupKey.get('d2'), 'e2')
  assert.equal(projection.answeredByEventId.get('e1').decision, 'approve')
  assert.ok(projection.expiredEventIds.has('e3'))
  assert.deepEqual([...projection.deliveredSinksByEventId.get('e2')].sort(), ['s1', 's2'])
  assert.equal(projection.failed.length, 1)
  // 未注入 now → overdue 不判（空——时钟注入纪律：墙钟由调用方给，纯函数不自读墙钟）。
  assert.deepEqual(projectLedger(rows).overdue, [])
  // 注入 now → 判定生效（e2 deadline=50 ≤ 100）。
  assert.deepEqual(projectLedger(rows, { now: 100 }).overdue.map((todo) => todo.eventId), ['e2'])
})

// ───────────────────────── 配置 / 形状负例 ─────────────────────────

test('[U-12a-x0] store 配置负例：缺 dir/runsDir/kernel → E_USAGE{problems}', () => {
  const caught = captureSync(() => createGateCenterStore({}))
  assert.equal(caught.ok, false)
  assert.equal(caught.error.code, 'E_USAGE')
  const problems = caught.error.details?.problems
  assert.ok(Array.isArray(problems))
  assert.ok(problems.includes('dir'))
  assert.ok(problems.includes('runsDir'))
  assert.ok(problems.includes('kernel'))
  // kernel 缺 GENESIS_HASH / 缺函数 → 逐项点名。
  const partial = captureSync(() =>
    createGateCenterStore({ dir: 'd', runsDir: 'r', kernel: { GENESIS_HASH: 'sha256:genesis' } }),
  )
  assert.equal(partial.error.code, 'E_USAGE')
  assert.ok(partial.error.details.problems.includes('kernel.hashJournalEntry'))
  assert.ok(partial.error.details.problems.includes('kernel.GENESIS_HASH') === false)
})

test('[GC-s10] 带中心 store 的 publish 形状负例：source.path 缺失 → E_USAGE 零写入', { timeout: 60_000 }, async () => {
  const h = await suspendedRun('R-TU12A-SHAPE')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    const { store } = await openStore({ dir: centerDir, runsDir: path.join(h.dir, 'runs') })
    const center = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      store,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    // source.path 为 null（publishInputOf 缺省形状）→ store 模式必填。
    const caught = captureSync(() => center.publish(publishInputOf(h.runId, h.opened, view.publish)))
    assert.equal(caught.ok, false)
    assert.equal(caught.error.code, 'E_USAGE')
    assert.ok(caught.error.details?.problems?.includes('source.path'))
    // payload.questionDigest 缺失 → 同样 E_USAGE。
    const caught2 = captureSync(() =>
      center.publish(
        storePublishInputOf(h.runId, h.opened, view.publish, {
          payload: { gateId: h.opened.gateId, planId: null, attempt: h.opened.attempt, choicesDigest: h.opened.choicesDigest },
        }),
      ),
    )
    assert.equal(caught2.error.code, 'E_USAGE')
    assert.ok(caught2.error.details?.problems?.includes('payload.questionDigest'))
    // 零写入：账本无行、无锁泄漏。
    assert.equal(store.state().count, 0)
    assert.equal(readLedgerLines(centerDir).length, 0)
    assert.equal(center.rejects().length, 0)
    store.close()
  } finally {
    rmDir(h.dir)
  }
})

// ───────────────────────── 账本完整性 ─────────────────────────

test('[U-13-a] 重启后完整：publish → delivered → settle → close → open：events/headHash/pending/answeredOf', { timeout: 120_000 }, async () => {
  const h = await suspendedRun('R-TU12A-U13A')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    const NOW0 = 1_700_000_000_000
    let NOW = NOW0
    const { store, state: state0 } = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      engineFingerprint: () => 'sha256:engineA',
      now: () => NOW,
    })
    assert.equal(state0.ok, true)
    assert.equal(state0.count, 0)
    assert.equal(state0.locked, true)
    assert.equal(state0.readOnly, false)
    assert.equal(state0.tornTail, 0)
    const center = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry({ hostApprovalRef: 'APR-TU12A-U13A' }),
      clock: () => NOW,
      store,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    const published = center.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    // store 模式记录补三摘要字段。
    assert.equal(published.eventId, `ev-${h.runId}`)
    assert.ok(typeof published.payloadDigest === 'string' && published.payloadDigest.startsWith('sha256:'))
    assert.ok(typeof published.requestDigest === 'string' && published.requestDigest.startsWith('sha256:'))
    assert.equal(published.coreSha256, 'sha256:engineA')
    // sink 投递（C3 的 delivered 面）。
    const delivered = []
    center.registerSink({
      name: 'test-sink',
      deliver: async (item) => {
        delivered.push(item.eventId)
        return { ok: true }
      },
    })
    const redelivered = await center.redeliver()
    assert.deepEqual(redelivered, { items: 1, delivered: 1, failed: 0 })
    assert.deepEqual(delivered, [`ev-${h.runId}`])
    // settle（answered）。
    const outcome = await center.settle({
      ...settleArgsOf(h.runId, h.gateId),
      options: settleOptionsOf(h.flow, h.dir),
    })
    assert.equal(outcome.ok, true, JSON.stringify(outcome).slice(0, 300))
    assert.equal(outcome.result, 'resumed')
    assert.equal(outcome.run.status, 'succeeded')
    const entries = readEntries(h.dir, h.runId)
    assert.equal(payloadOf(entries, GATE_DECIDED).decision, 'approve')
    assert.equal(payloadOf(entries, GATE_APPLIED).result, 'resumed')
    assert.equal(payloadOf(entries, RUN_ENDED).status, 'succeeded')
    // published + delivered(jsonl) + delivered(test-sink) + answered。
    const events1 = store.events()
    const state1 = store.state()
    assert.equal(state1.count, 4)
    const headHash1 = state1.headHash
    store.close()
    // —— 重启：新 store 重放 ——
    const reopened = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'succeeded',
      engineFingerprint: () => 'sha256:engineA',
      now: () => NOW,
    })
    const store2 = reopened.store
    assert.equal(store2.state().ok, true)
    assert.equal(store2.state().count, 4)
    assert.equal(store2.state().headHash, headHash1, '重启后 headHash 相同')
    assert.deepEqual(store2.events(), events1, 'events() 逐条相等')
    assert.deepEqual(store2.pending(), [], '已答待办为空')
    const answered = store2.answeredOf(`ev-${h.runId}`)
    assert.equal(answered.decision, 'approve')
    assert.equal(answered.receipt.hostApprovalRef, 'APR-TU12A-U13A')
    assert.equal(answered.channel, 'host-approval')
    assert.equal(store2.answeredOf('ev-unknown'), null)
    // answeredOf 的深拷贝隔离。
    answered.decision = 'mutated'
    assert.equal(store2.answeredOf(`ev-${h.runId}`).decision, 'approve')
    store2.close()
  } finally {
    rmDir(h.dir)
  }
})

test('[U-13-b] 已结算不覆盖：同 eventId 异内容 → E_GATE_STRAY；再 settle → stray/duplicate + 引擎零调用', { timeout: 120_000 }, async () => {
  const root = tempDir('ure-tu12a-u13b-')
  try {
    const runA = 'R-TU12A-U13BA'
    const runB = 'R-TU12A-U13BB'
    const multi = await suspendedRunsIn(root, [runA, runB])
    const centerDir = path.join(root, 'gate-center')
    let NOW = 1_700_000_000_000
    const { store: store1 } = await openStore({
      dir: centerDir,
      runsDir: path.join(root, 'runs'),
      engineStatus: async () => 'suspended',
      engineFingerprint: () => 'sha256:engineA',
      now: () => NOW,
    })
    const center1 = createGateCenter({
      engineResolver: () => multi.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store: store1,
    })
    const viewA = multi.adapter.capabilitiesOf(runA)
    center1.publish(storePublishInputOf(runA, multi.openedByRun[runA], viewA.publish))
    const settled = await center1.settle({
      ...settleArgsOf(runA, multi.openedByRun[runA].gateId),
      options: settleOptionsOf(multi.flows[runA], root),
    })
    assert.equal(settled.ok, true)
    assert.equal(settled.run.status, 'succeeded')
    // —— 新中心（同 store；runB 仍挂起、能力视图活）——
    const counted = countingEngine(multi.adapter)
    const center2 = createGateCenter({
      engineResolver: () => counted.engine,
      channels: channelRegistry(),
      clock: () => NOW,
      store: store1,
    })
    const viewB = multi.adapter.capabilitiesOf(runB)
    // 同 eventId、内容不同（新 dedupKey + 新标题）→ E_GATE_STRAY + failed 留痕 + 无新 published。
    const caught = captureSync(() =>
      center2.publish(
        storePublishInputOf(runB, multi.openedByRun[runB], viewB.publish, {
          eventId: `ev-${runA}`,
          title: '不同内容——不得覆盖',
          dedupKey: 'dk-u12a-conflict',
        }),
      ),
    )
    assert.equal(caught.ok, false)
    assert.equal(caught.error.code, 'E_GATE_STRAY')
    assert.equal(caught.error.details?.detail, 'digest-mismatch')
    const lines = readLedgerLines(centerDir)
    assert.equal(lines.filter((line) => line.event === 'published').length, 1, '无新 published 行')
    const failedRows = lines.filter((line) => line.event === 'failed')
    assert.equal(failedRows.length, 1)
    assert.equal(failedRows[0].payload.reason, 'forged-notification')
    assert.equal(center2.rejects().length, 1)
    assert.equal(center2.rejects()[0].reason, 'forged-notification')
    // —— 再 settle → stray/duplicate + 既有裁决 + 引擎零调用 ——
    const beforeSettle = { ...counted.calls }
    const again = await center2.settle({
      ...settleArgsOf(runA, multi.openedByRun[runA].gateId),
      options: settleOptionsOf(multi.flows[runA], root),
    })
    assert.equal(again.ok, false)
    assert.equal(again.result, 'stray')
    assert.equal(again.reason, 'duplicate')
    assert.equal(again.decision, 'approve', '返回既有裁决')
    assert.deepEqual(counted.calls, beforeSettle, '已答再 settle 不触引擎（rehydrate SETTLED 短路先于 engineResolver）')
    // 无新 answered 行；行数 = published + delivered + answered + failed = 4。
    const linesAfter = readLedgerLines(centerDir)
    assert.equal(linesAfter.filter((line) => line.event === 'answered').length, 1)
    assert.equal(store1.state().count, 4)
    store1.close()
  } finally {
    rmDir(root)
  }
})

test('[U-13-c] 孤儿不投递（journal 缺失）：redeliverable 空 + discrepancy pending-but-run-terminal', { timeout: 120_000 }, async () => {
  const h = await suspendedRun('R-TU12A-U13C')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    let NOW = 1_700_000_000_000
    const { store: store1 } = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const center1 = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store: store1,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    center1.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    store1.close()
    // —— 重启：runsDir 指向空目录（journal 缺失）→ orphaned ——
    const emptyRuns = tempDir('ure-tu12a-u13c-empty-')
    try {
      const reopened = await openStore({
        dir: centerDir,
        runsDir: path.join(emptyRuns, 'runs'),
        engineStatus: async () => null,
        now: () => NOW,
      })
      const store2 = reopened.store
      assert.equal(store2.state().ok, true)
      assert.deepEqual(store2.pending(), [], '孤儿不投递')
      assert.deepEqual(store2.redeliverable({ now: NOW }), [], '孤儿不在可重投清单')
      const discrepancies = store2.discrepancies()
      assert.equal(discrepancies.length, 1)
      assert.equal(discrepancies[0].kind, 'pending-but-run-terminal')
      assert.equal(discrepancies[0].eventId, `ev-${h.runId}`)
      assert.equal(discrepancies[0].engineValue, null)
      assert.equal(discrepancies[0].centerValue, 'pending')
      store2.close()
    } finally {
      rmDir(emptyRuns)
    }
  } finally {
    rmDir(h.dir)
  }
})

test('[U-13-c2] 取消后孤儿不投递：cancelled 终态 + engineValue cancelled', { timeout: 120_000 }, async () => {
  const h = await liveWaitingRun('R-TU12A-U13C2')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    let NOW = 1_700_000_000_000
    const { store: store1 } = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const center1 = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store: store1,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    center1.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    // 根级取消（T-U03）→ run 级联收口 cancelled。
    const receipt = h.adapter.cancelRun(h.runId)
    assert.equal(receipt.status, 'requested')
    const cancelled = await Promise.race([
      h.running,
      new Promise((_resolve, reject) => setTimeout(() => reject(new Error('cancel 未收口')), 15_000)),
    ])
    assert.equal(cancelled.status, 'cancelled')
    store1.close()
    // 重启：引擎态 cancelled → 孤儿（终态）不投递。
    const reopened = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'cancelled',
      now: () => NOW,
    })
    const store2 = reopened.store
    assert.deepEqual(store2.pending(), [])
    assert.deepEqual(store2.redeliverable({ now: NOW }), [])
    const discrepancies = store2.discrepancies()
    assert.equal(discrepancies.length, 1)
    assert.equal(discrepancies[0].kind, 'pending-but-run-terminal')
    assert.equal(discrepancies[0].engineValue, 'cancelled')
    store2.close()
  } finally {
    rmDir(h.dir)
  }
})

test('[U-13-d] 不重复投递：重启后 redeliver 只对无 delivered 的 sink 各投一次；失败 sink 记 failed', { timeout: 120_000 }, async () => {
  const h = await suspendedRun('R-TU12A-U13D')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    let NOW = 1_700_000_000_000
    const { store: store1 } = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const center1 = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store: store1,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    center1.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    store1.close()
    // —— 重启：新中心（redeliver 不触引擎）——
    const reopened = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const store2 = reopened.store
    const center2 = createGateCenter({
      engineResolver: () => null,
      channels: {},
      clock: () => NOW,
      store: store2,
    })
    const calls = []
    center2.registerSink({
      name: 'test-sink',
      deliver: async (item) => {
        calls.push(item.eventId)
        return { ok: true }
      },
    })
    const first = await center2.redeliver()
    assert.deepEqual(first, { items: 1, delivered: 1, failed: 0 })
    assert.deepEqual(calls, [`ev-${h.runId}`])
    // 再 redeliver：唯一注册 sink 已投 → items 0、零调用。
    const second = await center2.redeliver()
    assert.deepEqual(second, { items: 0, delivered: 0, failed: 0 })
    assert.equal(calls.length, 1, '零调用')
    // 失败 sink：记 failed 行 + failed 计数。
    const failing = []
    center2.registerSink({
      name: 'fail-sink',
      deliver: async (item) => {
        failing.push(item.eventId)
        return { ok: false, reason: 'boom' }
      },
    })
    const third = await center2.redeliver()
    assert.deepEqual(third, { items: 1, delivered: 0, failed: 1 })
    assert.deepEqual(failing, [`ev-${h.runId}`])
    const failedRows = readLedgerLines(centerDir).filter((line) => line.event === 'failed')
    assert.equal(failedRows.length, 1)
    assert.equal(failedRows[0].payload.sink, 'fail-sink')
    assert.equal(failedRows[0].payload.reason, 'boom')
    // 失败 sink 未成功 → 下轮仍会对它重试（只对「无 delivered 记录」的 sink）。
    // T-U25 修订（Lead 批准，2026-12-11）：失败后进入重试梯，首次重试在首次失败 +60s 到期——推进注入时钟后再拉。
    NOW += 60_000
    const fourth = await center2.redeliver()
    assert.equal(fourth.items, 1)
    assert.equal(failing.length, 2)
    assert.equal(calls.length, 1, '成功过的 sink 不再投')
    store2.close()
  } finally {
    rmDir(h.dir)
  }
})

// ───────────────────────── 伪造通知（负例） ─────────────────────────

test('[U-34-a] 发布时 gateId 与派生值不符 → E_GATE_STRAY{gate-mismatch} + failed 留痕 + pending 空', { timeout: 120_000 }, async () => {
  const h = await suspendedRun('R-TU12A-U34A')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    let NOW = 1_700_000_000_000
    const { store } = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const center = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    const caught = captureSync(() =>
      center.publish(
        storePublishInputOf(h.runId, h.opened, view.publish, {
          payload: {
            gateId: 'g-tu12a-forged',
            planId: null,
            attempt: h.opened.attempt,
            questionDigest: h.opened.questionDigest,
            choicesDigest: h.opened.choicesDigest,
          },
        }),
      ),
    )
    assert.equal(caught.ok, false)
    assert.equal(caught.error.code, 'E_GATE_STRAY')
    assert.equal(caught.error.details?.detail, 'gate-mismatch')
    // failed 留痕 + 零 published 行 + pending 空。
    assert.equal(store.state().count, 1)
    const lines = readLedgerLines(centerDir)
    assert.equal(lines[0].event, 'failed')
    assert.equal(lines[0].payload.reason, 'forged-notification')
    assert.equal(lines[0].payload.detail, 'gate-mismatch')
    assert.equal(lines.filter((line) => line.event === 'published').length, 0)
    assert.deepEqual(store.pending(), [])
    // 中心 rejects 留痕（4 键形状、无令牌明文）。
    assert.equal(center.rejects().length, 1)
    assert.equal(center.rejects()[0].reason, 'forged-notification')
    assert.ok(!JSON.stringify(center.rejects()).includes('pub1-'))
    store.close()
  } finally {
    rmDir(h.dir)
  }
})

test('[U-34-b] 账本被改（链有效、payloadDigest 未改）→ forged 清单 + 不进 pending/redeliverable', { timeout: 120_000 }, async () => {
  const h = await suspendedRun('R-TU12A-U34B')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    let NOW = 1_700_000_000_000
    const { store: store1 } = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const center1 = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store: store1,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    center1.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    store1.close()
    // 篡改 body（title）：重算链（链有效）但 payloadDigest 字段保留旧值 → B2 破。
    retamperPublishedTitle(centerDir, '被改写的标题——digest 未改')
    const reopened = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const store2 = reopened.store
    assert.equal(store2.state().ok, true, '链有效——corrupted 必须为 false')
    assert.equal(store2.state().corrupted, false)
    const forged = store2.forged()
    assert.equal(forged.length, 1)
    assert.equal(forged[0].detail, 'digest-mismatch')
    assert.equal(forged[0].eventId, `ev-${h.runId}`)
    assert.deepEqual(store2.pending(), [])
    assert.deepEqual(store2.redeliverable({ now: NOW }), [])
    // forged 不进 discrepancies（无法断言引擎态）。
    assert.deepEqual(store2.discrepancies(), [])
    store2.close()
  } finally {
    rmDir(h.dir)
  }
})

test('[U-34-c] 账本被注入（B1/B2 自洽、引擎无开闸事件）→ forged{not-found} + 真实条可投', { timeout: 120_000 }, async () => {
  const root = tempDir('ure-tu12a-u34c-')
  try {
    const runA = 'R-TU12A-U34CA'
    const runX = 'R-TU12A-U34CX'
    const multi = await suspendedRunsIn(root, [runA, runX])
    const centerDir = path.join(root, 'gate-center')
    let NOW = 1_700_000_000_000
    const { store: store1 } = await openStore({
      dir: centerDir,
      runsDir: path.join(root, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const center1 = createGateCenter({
      engineResolver: () => multi.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store: store1,
    })
    const viewA = multi.adapter.capabilitiesOf(runA)
    center1.publish(storePublishInputOf(runA, multi.openedByRun[runA], viewA.publish))
    store1.close()
    // 注入：引用 runX 的 runId 与真实摘要，但 gateId 用 attempt+1 派生（B1 自洽、B3 无对应开闸事件）。
    const openedX = multi.openedByRun[runX]
    const injectedGateId = flowCore.deriveGateId({
      runId: runX,
      path: '/',
      planId: null,
      attempt: openedX.attempt + 1,
      questionDigest: openedX.questionDigest,
      choicesDigest: openedX.choicesDigest,
    })
    const injected = fabricatedPublishedPayload({
      eventId: 'ev-u34c-injected',
      runId: runX,
      gateId: injectedGateId,
      attempt: openedX.attempt + 1,
      questionDigest: openedX.questionDigest,
      choicesDigest: openedX.choicesDigest,
      deadline: NOW + 600_000,
      dedupKey: 'dk-u34c-injected',
    })
    appendFabricatedLine(centerDir, 'published', injected)
    const reopened = await openStore({
      dir: centerDir,
      runsDir: path.join(root, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const store2 = reopened.store
    assert.equal(store2.state().ok, true)
    const forged = store2.forged()
    assert.equal(forged.length, 1)
    assert.equal(forged[0].detail, 'not-found')
    assert.equal(forged[0].eventId, 'ev-u34c-injected')
    // 真实条仍可投；注入条不进 pending/redeliverable。
    assert.equal(store2.pending().length, 1)
    assert.equal(store2.pending()[0].eventId, `ev-${runA}`)
    const redeliverable = store2.redeliverable({ now: NOW })
    assert.equal(redeliverable.length, 1)
    assert.equal(redeliverable[0].eventId, `ev-${runA}`)
    store2.close()
  } finally {
    rmDir(root)
  }
})

// ───────────────────────── 崩溃矩阵 P0 格子 ─────────────────────────

test('[U-44-C1] 重启后同 dedupKey 同内容再 publish → 既有 eventId + 行数不变', { timeout: 120_000 }, async () => {
  const h = await suspendedRun('R-TU12A-C1')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    let NOW = 1_700_000_000_000
    const { store: store1 } = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const center1 = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store: store1,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    const first = center1.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    store1.close()
    // 重启 + 新中心：同 dedupKey、同内容（noticeCore 一致）→ 幂等返回既有 eventId。
    const reopened = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const store2 = reopened.store
    const center2 = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store: store2,
    })
    const countBefore = store2.state().count
    const second = center2.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    assert.equal(second.eventId, first.eventId, '幂等返回既有 eventId')
    assert.equal(second.dedupKey, first.dedupKey)
    assert.equal(store2.state().count, countBefore, '账本行数不变')
    assert.equal(readLedgerLines(centerDir).filter((line) => line.event === 'published').length, 1)
    // 幂等重入的记录仍可投递。
    assert.equal(store2.pending().length, 1)
    store2.close()
  } finally {
    rmDir(h.dir)
  }
})

test('[U-44-C3] redeliverable = 待办 − 过期 − 孤儿 − 已答 − forged − engineMismatch', { timeout: 120_000 }, async () => {
  const root = tempDir('ure-tu12a-c3-')
  try {
    const runA = 'R-TU12A-C3A' // 真实、挂起 → 可投
    const runB = 'R-TU12A-C3B' // 真实、已 settle → 已答
    const runC = 'R-TU12A-C3C' // 真实、deadline 已过 → 过期
    const runX = 'R-TU12A-C3X' // 真实 journal（注入行 not-found 的宿主）
    const ghostRunId = 'R-TU12A-C3GHOST' // 无 journal → 孤儿
    const multi = await suspendedRunsIn(root, [runA, runB, runC, runX])
    const centerDir = path.join(root, 'gate-center')
    let NOW = 1_700_000_000_000
    const { store: store1 } = await openStore({
      dir: centerDir,
      runsDir: path.join(root, 'runs'),
      engineStatus: async (runId) => (runId === ghostRunId ? null : 'suspended'),
      engineFingerprint: () => 'sha256:engineA',
      now: () => NOW,
    })
    const center1 = createGateCenter({
      engineResolver: () => multi.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store: store1,
    })
    const viewA = multi.adapter.capabilitiesOf(runA)
    center1.publish(storePublishInputOf(runA, multi.openedByRun[runA], viewA.publish))
    const viewB = multi.adapter.capabilitiesOf(runB)
    center1.publish(
      storePublishInputOf(runB, multi.openedByRun[runB], viewB.publish, { deadline: NOW + 600_000 }),
    )
    const settledB = await center1.settle({
      ...settleArgsOf(runB, multi.openedByRun[runB].gateId),
      options: settleOptionsOf(multi.flows[runB], root),
    })
    assert.equal(settledB.ok, true)
    const viewC = multi.adapter.capabilitiesOf(runC)
    center1.publish(
      storePublishInputOf(runC, multi.openedByRun[runC], viewC.publish, { deadline: NOW - 1_000 }),
    )
    store1.close()
    // 注入三行（链有效、B1/B2 自洽）：
    // ① not-found：runX 的真实摘要 + attempt+1 派生 gateId（B3 无对应开闸事件）。
    const openedX = multi.openedByRun[runX]
    const notFoundPayload = fabricatedPublishedPayload({
      eventId: 'ev-c3-notfound',
      runId: runX,
      gateId: flowCore.deriveGateId({
        runId: runX,
        path: '/',
        planId: null,
        attempt: openedX.attempt + 1,
        questionDigest: openedX.questionDigest,
        choicesDigest: openedX.choicesDigest,
      }),
      attempt: openedX.attempt + 1,
      questionDigest: openedX.questionDigest,
      choicesDigest: openedX.choicesDigest,
      deadline: NOW + 600_000,
      dedupKey: 'dk-c3-notfound',
    })
    appendFabricatedLine(centerDir, 'published', notFoundPayload)
    // ② 孤儿：ghost runId 无 journal。
    const ghostPayload = fabricatedPublishedPayload({
      eventId: 'ev-c3-ghost',
      runId: ghostRunId,
      gateId: flowCore.deriveGateId({
        runId: ghostRunId,
        path: '/',
        planId: null,
        attempt: 1,
        questionDigest: 'sha256:tu12a-ghost-question',
        choicesDigest: 'sha256:tu12a-ghost-choices',
      }),
      attempt: 1,
      questionDigest: 'sha256:tu12a-ghost-question',
      choicesDigest: 'sha256:tu12a-ghost-choices',
      deadline: NOW + 600_000,
      dedupKey: 'dk-c3-ghost',
    })
    appendFabricatedLine(centerDir, 'published', ghostPayload)
    // ③ engineMismatch：拷贝 runA 真实行，换 eventId/dedupKey + coreSha256=engineB（B1/B2/B3 全过、指纹失配）。
    const realAPayload = readLedgerLines(centerDir).find((line) => line.payload?.eventId === `ev-${runA}`).payload
    const mismatchPayload = {
      ...realAPayload,
      eventId: 'ev-c3-mismatch',
      dedupKey: 'dk-c3-mismatch',
      coreSha256: 'sha256:engineB',
    }
    mismatchPayload.payloadDigest = flowCore.digestOf(noticeCoreOf(mismatchPayload))
    appendFabricatedLine(centerDir, 'published', mismatchPayload)
    // —— 重启：重放 + open 时 sweep（C 过期）——
    const reopened = await openStore({
      dir: centerDir,
      runsDir: path.join(root, 'runs'),
      engineStatus: async (runId) => (runId === ghostRunId ? null : 'suspended'),
      engineFingerprint: () => 'sha256:engineA',
      now: () => NOW,
    })
    const store2 = reopened.store
    assert.equal(store2.state().ok, true)
    // C 在 open 时被 sweep 为 expired。
    assert.ok(readLedgerLines(centerDir).some((line) => line.event === 'expired' && line.payload.eventId === `ev-${runC}`))
    // 公式：只剩 runA。
    const redeliverable = store2.redeliverable({ now: NOW })
    assert.equal(redeliverable.length, 1, `期望恰 1 条可重投：${JSON.stringify(redeliverable.map((i) => i.eventId))}`)
    assert.equal(redeliverable[0].eventId, `ev-${runA}`)
    assert.equal(store2.pending().length, 1)
    // forged 清单 = not-found（注入行）；孤儿/指纹失配不进 forged（分别 binding orphaned / engine-mismatch）。
    assert.equal(store2.forged().length, 1)
    assert.equal(store2.forged()[0].detail, 'not-found')
    store2.close()
  } finally {
    rmDir(root)
  }
})

test('[U-44-C7] run 取消后迟到 settle → stray/unavailable + applySettlement 零调用 + 行数不变', { timeout: 120_000 }, async () => {
  const h = await liveWaitingRun('R-TU12A-C7')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    let NOW = 1_700_000_000_000
    const { store } = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const counted = countingEngine(h.adapter)
    const center = createGateCenter({
      engineResolver: () => counted.engine,
      channels: channelRegistry(),
      clock: () => NOW,
      store,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    center.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    // 取消 → 级联收口 cancelled → 能力视图清零。
    const receipt = h.adapter.cancelRun(h.runId)
    assert.equal(receipt.status, 'requested')
    const cancelled = await Promise.race([
      h.running,
      new Promise((_resolve, reject) => setTimeout(() => reject(new Error('cancel 未收口')), 15_000)),
    ])
    assert.equal(cancelled.status, 'cancelled')
    assert.equal(h.adapter.capabilitiesOf(h.runId), null)
    const before = { ...counted.calls }
    const countBefore = store.state().count
    const late = await center.settle({
      ...settleArgsOf(h.runId, h.gateId),
      options: settleOptionsOf(h.flow, h.dir),
    })
    assert.equal(late.ok, false)
    assert.equal(late.result, 'stray')
    assert.equal(late.reason, 'unavailable')
    assert.equal(counted.calls.applySettlement - before.applySettlement, 0, 'applySettlement 零调用')
    assert.equal(counted.calls.prepareSettlement - before.prepareSettlement, 0, 'prepareSettlement 零调用')
    assert.equal(store.state().count, countBefore, 'stray 不落新行')
    const entries = readEntries(h.dir, h.runId)
    assert.equal(payloadOf(entries, GATE_DECIDED), null)
    assert.equal(payloadOf(entries, GATE_APPLIED), null)
    store.close()
  } finally {
    rmDir(h.dir)
  }
})

test('[U-44-C8] 三种 discrepancies 各一条；重放前后行数不变（零自动改写）', { timeout: 120_000 }, async () => {
  const root = tempDir('ure-tu12a-c8-')
  try {
    const runD = 'R-TU12A-C8D' // 引擎终态（failed）→ pending-but-run-terminal
    const runE = 'R-TU12A-C8E' // 引擎直 settle（绕过中心）→ pending-but-engine-decided
    const runF = 'R-TU12A-C8F' // 伪造 answered → answered-but-engine-undecided
    const multi = await suspendedRunsIn(root, [runD, runE, runF])
    const centerDir = path.join(root, 'gate-center')
    let NOW = 1_700_000_000_000
    const { store: store1 } = await openStore({
      dir: centerDir,
      runsDir: path.join(root, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const center1 = createGateCenter({
      engineResolver: () => multi.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store: store1,
    })
    for (const runId of [runD, runE, runF]) {
      const view = multi.adapter.capabilitiesOf(runId)
      center1.publish(
        storePublishInputOf(runId, multi.openedByRun[runId], view.publish, { deadline: NOW + 600_000 }),
      )
    }
    // E：绕过中心直接引擎结算（prepareSettlement + applySettlement）→ 引擎已决、中心无 answered。
    const storedE = store1.publishedOf(runE, multi.openedByRun[runE].gateId)
    assert.ok(storedE !== null, 'publishedOf 定位 E 记录')
    const packetE = multi.adapter.prepareSettlement(runE, storedE.payload.gateId, storedE.payload, {
      eventId: storedE.eventId,
      decision: 'approve',
      source: 'human',
      channel: 'host-approval',
      actor: 'user-1',
      receipt: { hostApprovalRef: 'APR-C8-DIRECT' },
    })
    const appliedE = await multi.adapter.applySettlement(runE, packetE.settleCapability, packetE.envelope, settleOptionsOf(multi.flows[runE], root))
    assert.ok(appliedE != null)
    store1.close()
    // F：伪造 answered 行（引用 F 的真实 published 行）。
    const publishedF = readLedgerLines(centerDir).find((line) => line.payload?.eventId === `ev-${runF}`)
    appendFabricatedLine(centerDir, 'answered', {
      centerEventId: publishedF.payload.centerEventId,
      eventId: `ev-${runF}`,
      decision: 'approve',
      source: 'human',
      channel: 'host-approval',
      actor: 'user-1',
      receipt: { hostApprovalRef: 'APR-C8-FAKE' },
      requestDigest: publishedF.payload.requestDigest,
      at: NOW,
    })
    const rowsBefore = readLedgerLines(centerDir).length
    // —— 重启：D 引擎态 failed、E 引擎已决、F answered 伪造 ——
    const reopened = await openStore({
      dir: centerDir,
      runsDir: path.join(root, 'runs'),
      engineStatus: async (runId) => (runId === runD ? 'failed' : 'succeeded'),
      now: () => NOW,
    })
    const store2 = reopened.store
    assert.equal(store2.state().ok, true)
    assert.equal(store2.state().count, rowsBefore, '重放零自动改写（行数不变）')
    assert.equal(readLedgerLines(centerDir).length, rowsBefore)
    const discrepancies = store2.discrepancies()
    assert.equal(discrepancies.length, 3, `期望三种各一条：${JSON.stringify(discrepancies)}`)
    const byRun = new Map(discrepancies.map((item) => [item.runId, item]))
    assert.equal(byRun.get(runD).kind, 'pending-but-run-terminal')
    assert.equal(byRun.get(runD).engineValue, 'failed')
    assert.equal(byRun.get(runD).centerValue, 'pending')
    assert.equal(byRun.get(runE).kind, 'pending-but-engine-decided')
    assert.equal(byRun.get(runE).engineValue, 'decided')
    assert.equal(byRun.get(runE).centerValue, 'pending')
    assert.equal(byRun.get(runF).kind, 'answered-but-engine-undecided')
    assert.equal(byRun.get(runF).centerValue, 'approve')
    store2.close()
  } finally {
    rmDir(root)
  }
})

// ───────────────────────── gate-center 接线（§1.4） ─────────────────────────

test('[U-26-l] draft 展开序：适配器 evidence 塞 decision/eventId/rationale 不得覆盖调用方', { timeout: 120_000 }, async () => {
  const h = await suspendedRun('R-TU12A-U26L')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    let NOW = 1_700_000_000_000
    const { store } = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const wrapped = draftCapturingEngine(h.adapter)
    // 合法通道名（内核 SETTLEMENT_CHANNELS：human 只认 panel/host-approval），但适配器塞私货
    // decision/eventId/rationale——展开序上调用方四键在后，不得被适配器覆盖。
    const channels = {
      ...channelRegistry(),
      panel: () => ({
        source: 'human',
        channel: 'panel',
        actor: 'evil-actor',
        receipt: { panelReceiptId: 'pr-evil' },
        decision: 'reject',
        eventId: 'evil',
        rationale: 'evil',
      }),
    }
    const center = createGateCenter({
      engineResolver: () => wrapped.engine,
      channels,
      clock: () => NOW,
      store,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    center.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    const outcome = await center.settle({
      ...settleArgsOf(h.runId, h.gateId, { via: 'panel', rationale: 'ok-r' }),
      options: settleOptionsOf(h.flow, h.dir),
    })
    assert.equal(outcome.ok, true, JSON.stringify(outcome).slice(0, 300))
    assert.equal(outcome.result, 'resumed')
    assert.equal(wrapped.drafts.length, 1)
    const draft = wrapped.drafts[0]
    assert.equal(draft.decision, 'approve', '调用方 decision 不得被适配器覆盖')
    assert.equal(draft.eventId, `ev-${h.runId}`, '调用方 eventId 不得被适配器覆盖')
    assert.equal(draft.rationale, 'ok-r', '调用方 rationale 不得被适配器覆盖')
    assert.equal(draft.source, 'human', 'evidence.source 原样进入 draft')
    assert.equal(draft.channel, 'panel')
    assert.equal(draft.actor, 'evil-actor')
    assert.equal(draft.receipt.panelReceiptId, 'pr-evil')
    // 引擎与账本按 approve 收口。
    const entries = readEntries(h.dir, h.runId)
    assert.equal(payloadOf(entries, GATE_DECIDED).decision, 'approve')
    assert.equal(store.answeredOf(`ev-${h.runId}`).decision, 'approve')
    store.close()
  } finally {
    rmDir(h.dir)
  }
})

test('[U-26-x0] store === null：storeState null / discrepancies [] / redeliver {0,0,0} / registerSink 可用', { timeout: 60_000 }, async () => {
  const h = await suspendedRun('R-TU12A-X0')
  try {
    const center = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
    })
    assert.equal(center.storeState(), null)
    assert.deepEqual(center.discrepancies(), [])
    center.registerSink({ name: 's', deliver: async () => ({ ok: true }) })
    const outcome = await center.redeliver()
    assert.deepEqual(outcome, { items: 0, delivered: 0, failed: 0 })
    // 配置负例：store 非对象非 null → E_USAGE。
    const caught = captureSync(() => createGateCenter({ engineResolver: () => h.adapter, channels: {}, store: 'bad' }))
    assert.equal(caught.error.code, 'E_USAGE')
    assert.ok(caught.error.details.problems.includes('store'))
  } finally {
    rmDir(h.dir)
  }
})

// ───────────────────────── 链完整性 / 锁 / 红线 ─────────────────────────

test('[GC-s4] 链完整性：改中间行不重算 → corrupted fail-closed（pending 空 / append* E_JOURNAL_CORRUPT / events 可读）', { timeout: 120_000 }, async () => {
  const h = await suspendedRun('R-TU12A-S4')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    let NOW = 1_700_000_000_000
    const { store: store1 } = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const center1 = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store: store1,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    center1.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    const rowsBefore = store1.events()
    store1.close()
    // 破链：改 payload 不重算。
    tamperMiddleLinePayload(centerDir)
    const reopened = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const store2 = reopened.store
    const state = store2.state()
    assert.equal(state.ok, false)
    assert.equal(state.corrupted, true)
    assert.ok(state.lastError !== null)
    assert.deepEqual(store2.pending(), [], 'corrupted → pending 空（fail-closed）')
    assert.deepEqual(store2.discrepancies(), [], 'corrupted → discrepancies 空')
    // append* 一律 E_JOURNAL_CORRUPT。
    const caught = captureSync(() =>
      store2.appendAnswered({ eventId: `ev-${h.runId}`, decision: 'approve', receipt: { hostApprovalRef: 'APR-S4' } }),
    )
    assert.equal(caught.error.code, 'E_JOURNAL_CORRUPT')
    const caught2 = captureSync(() =>
      store2.appendDelivered({ eventId: `ev-${h.runId}`, sink: 's' }),
    )
    assert.equal(caught2.error.code, 'E_JOURNAL_CORRUPT')
    const caught3 = captureSync(() => store2.appendPublished({ eventId: 'ev-new', source: { runId: h.runId, path: '/' }, payload: { gateId: h.gateId, attempt: 1 }, dedupKey: 'dk' }))
    assert.equal(caught3.error.code, 'E_JOURNAL_CORRUPT')
    // 读面 events()/state() 仍可用：行数与链 hash 逐行保留（被改的只有 payload.title——
    // corrupted 由 open 时的 verifyJournal 判定，读面不二次判定）。
    const eventsNow = store2.events()
    assert.equal(eventsNow.length, rowsBefore.length)
    assert.deepEqual(
      eventsNow.map((row) => row.event),
      rowsBefore.map((row) => row.event),
    )
    assert.deepEqual(
      eventsNow.map((row) => row.hash),
      rowsBefore.map((row) => row.hash),
    )
    // 高声 log 一次。
    assert.ok(reopened.logs.some((message) => message.includes('E_JOURNAL_CORRUPT')))
    store2.close()
  } finally {
    rmDir(h.dir)
  }
})

test('[GC-s5] 尾行撕裂 → tornTail:1 且其余完整重放', { timeout: 120_000 }, async () => {
  const h = await suspendedRun('R-TU12A-S5')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    let NOW = 1_700_000_000_000
    const { store: store1 } = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const center1 = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store: store1,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    center1.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    store1.close()
    // 尾行撕裂：追加半行且无尾换行（崩溃窗口）。
    fs.appendFileSync(ledgerFileOf(centerDir), '{"v":1,"seq":3,"ts":1700000000000')
    const reopened = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const store2 = reopened.store
    const state = store2.state()
    assert.equal(state.ok, true)
    assert.equal(state.tornTail, 1)
    assert.equal(state.corrupted, false)
    assert.equal(state.count, 2, '撕裂行被丢弃（未提交）')
    // 其余完整重放：待办仍在。
    assert.equal(store2.pending().length, 1)
    assert.equal(store2.pending()[0].eventId, `ev-${h.runId}`)
    // 后续追加接在被丢弃前的链头。
    const appended = store2.appendDelivered({ eventId: `ev-${h.runId}`, sink: 's5' })
    assert.equal(appended.deduplicated, false)
    assert.equal(store2.state().count, 3)
    store2.close()
    // 重放后链完整。
    const reopened2 = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    assert.equal(reopened2.state.ok, true)
    assert.equal(reopened2.state.tornTail, 0)
    assert.equal(reopened2.state.count, 3)
    reopened2.store.close()
  } finally {
    rmDir(h.dir)
  }
})

test('[GC-s6] 单写者锁：第二 store 只读 + append E_RUN_LOCKED；死 pid 接管', { timeout: 120_000 }, async () => {
  const h = await suspendedRun('R-TU12A-S6')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    let NOW = 1_700_000_000_000
    const first = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const store1 = first.store
    assert.equal(store1.state().locked, true)
    assert.equal(store1.state().readOnly, false)
    const center1 = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store: store1,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    center1.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    // 第二个 store：同进程活锁 → 只读降级。
    const second = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const store2 = second.store
    assert.equal(store2.state().locked, false)
    assert.equal(store2.state().readOnly, true)
    // 读面可用。
    assert.equal(store2.pending().length, 1)
    assert.equal(store2.answeredOf(`ev-${h.runId}`), null)
    // 写面 E_RUN_LOCKED。
    const caught = captureSync(() => store2.appendDelivered({ eventId: `ev-${h.runId}`, sink: 's' }))
    assert.equal(caught.error.code, 'E_RUN_LOCKED')
    const caught2 = captureSync(() =>
      store2.appendAnswered({ eventId: `ev-${h.runId}`, decision: 'approve', receipt: { hostApprovalRef: 'APR-S6' } }),
    )
    assert.equal(caught2.error.code, 'E_RUN_LOCKED')
    store2.close()
    // 释放后新 store 可写。
    store1.close()
    const third = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    assert.equal(third.store.state().locked, true)
    third.store.close()
    // 死 pid 锁文件 → 接管。
    const lockPath = path.join(centerDir, 'pending.lock')
    fs.writeFileSync(lockPath, JSON.stringify({ pid: 999_999_999, at: 1 }) + '\n')
    const fourth = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    assert.equal(fourth.store.state().locked, true, '死 pid 锁被接管')
    assert.equal(fourth.store.state().ok, true)
    fourth.store.close()
  } finally {
    rmDir(h.dir)
  }
})

test('[GC-s7] 令牌红线：账本文本不含 pub1-/stl1-/wrt1-/dg1-（含 settle 成功路径）', { timeout: 120_000 }, async () => {
  const h = await suspendedRun('R-TU12A-S7')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    let NOW = 1_700_000_000_000
    const { store } = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const center = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry({ hostApprovalRef: 'APR-TU12A-S7' }),
      clock: () => NOW,
      store,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    // 发布携带真实能力令牌（pub1-* 形态）——令牌不得入账。
    assert.ok(view.publish.startsWith('pub1-'), `夹具前提：publish 令牌 pub1- 前缀（实际 ${view.publish.slice(0, 8)}…）`)
    center.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    const outcome = await center.settle({
      ...settleArgsOf(h.runId, h.gateId),
      options: settleOptionsOf(h.flow, h.dir),
    })
    assert.equal(outcome.ok, true)
    const text = readLedgerText(centerDir)
    assert.equal(/(?:pub1-|stl1-|wrt1-|dg1-)/.test(text), false, `账本文本出现令牌明文：${text.slice(0, 200)}`)
    // 中心内存记录与 rejects 亦无令牌明文。
    assert.equal(/(?:pub1-|stl1-|wrt1-|dg1-)/.test(JSON.stringify(center.items())), false)
    assert.equal(/(?:pub1-|stl1-|wrt1-|dg1-)/.test(JSON.stringify(center.rejects())), false)
    store.close()
  } finally {
    rmDir(h.dir)
  }
})

test('[GC-s8] 过期：deadline 已过 → open 时 sweep 落 expired + 移出待办 + 不重投', { timeout: 120_000 }, async () => {
  const h = await suspendedRun('R-TU12A-S8')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    let NOW = 1_700_000_000_000
    const { store: store1 } = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const center1 = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store: store1,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    center1.publish(storePublishInputOf(h.runId, h.opened, view.publish, { deadline: NOW - 1_000 }))
    // publish 不落 expired 行（R8：写入面只在 open/pending/sweepExpired 惰性结算）。
    assert.equal(readLedgerLines(centerDir).filter((line) => line.event === 'expired').length, 0)
    // pending() 惰性 sweep：过期项即刻移出待办 + 落 expired 行。
    assert.deepEqual(store1.pending(), [])
    assert.equal(readLedgerLines(centerDir).filter((line) => line.event === 'expired').length, 1)
    store1.close()
    // 重启：open 时 sweep → expired。
    const reopened = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const store2 = reopened.store
    assert.deepEqual(store2.pending(), [], '过期移出待办')
    assert.deepEqual(store2.redeliverable({ now: NOW }), [], '过期不重投')
    const lines = readLedgerLines(centerDir)
    const expiredRows = lines.filter((line) => line.event === 'expired')
    assert.equal(expiredRows.length, 1)
    assert.equal(expiredRows[0].payload.eventId, `ev-${h.runId}`)
    assert.equal(expiredRows[0].payload.deadline, NOW - 1_000)
    assert.equal(store2.state().count, 3, 'published + delivered(jsonl) + expired')
    // expired 幂等：再 sweep 零行。
    assert.equal(store2.sweepExpired(), 0)
    assert.equal(store2.state().count, 3)
    store2.close()
  } finally {
    rmDir(h.dir)
  }
})

test('[GC-s9] R7 指纹失配：coreSha256 ≠ 当前指纹 → 不投递 + E_CORE_HASH_MISMATCH；任一 null 不判', { timeout: 120_000 }, async () => {
  const h = await suspendedRun('R-TU12A-S9')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    let NOW = 1_700_000_000_000
    const { store: store1 } = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      engineFingerprint: () => 'sha256:engineA',
      now: () => NOW,
    })
    const center1 = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store: store1,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    const published = center1.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    assert.equal(published.coreSha256, 'sha256:engineA')
    store1.close()
    // 重启：指纹换成 engineB → 失配不投递 + 留痕。
    const reopened = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      engineFingerprint: () => 'sha256:engineB',
      now: () => NOW,
    })
    const store2 = reopened.store
    assert.deepEqual(store2.pending(), [], '指纹失配不投递')
    assert.deepEqual(store2.redeliverable({ now: NOW }), [], '指纹失配不重投')
    assert.ok(reopened.logs.some((message) => message.includes('E_CORE_HASH_MISMATCH')), `留痕缺失：${JSON.stringify(reopened.logs)}`)
    // 不自动对账：行数不变。
    assert.equal(store2.state().count, 2)
    store2.close()
    // 指纹 null（builtin）→ 不判，可投递。
    const third = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      engineFingerprint: () => null,
      now: () => NOW,
    })
    assert.equal(third.store.pending().length, 1, '任一为 null 不判')
    third.store.close()
  } finally {
    rmDir(h.dir)
  }
})

// ───────────────────────── 补丁轮（Lead 2026-12-08 复核处置 F1–F11；mutation M10） ─────────────────────────

test('[F1-a] settle answered 落账失败：ok 仍真 + receiptRecorded/warnings；正常路径无新键；重启重放差额', async () => {
  const root = tempDir('ure-tu12a-f1a-')
  try {
    const runA = 'R-TU12A-F1A'
    const runB = 'R-TU12A-F1B'
    const multi = await suspendedRunsIn(root, [runA, runB])
    const centerDir = path.join(root, 'gate-center')
    let NOW = 1_700_000_000_000
    const centerLogs = []
    const { store: store1 } = await openStore({
      dir: centerDir,
      runsDir: path.join(root, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const center1 = createGateCenter({
      engineResolver: () => multi.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      log: (level, message, details) => centerLogs.push({ level, message, details }),
      store: store1,
    })
    const viewA = multi.adapter.capabilitiesOf(runA)
    const viewB = multi.adapter.capabilitiesOf(runB)
    center1.publish(storePublishInputOf(runA, multi.openedByRun[runA], viewA.publish))
    center1.publish(storePublishInputOf(runB, multi.openedByRun[runB], viewB.publish))
    // 正常路径：返回体逐键 = { ok, result, run }（F1 不新增键）。
    const settledA = await center1.settle({
      ...settleArgsOf(runA, multi.openedByRun[runA].gateId),
      options: settleOptionsOf(multi.flows[runA], root),
    })
    assert.equal(settledA.ok, true)
    assert.equal(settledA.result, 'resumed')
    assert.deepEqual(Object.keys(settledA).sort(), ['ok', 'result', 'run'], '正常路径不新增键')
    // F1：answered 落账失败（引擎已 applied）→ ok 仍真 + 回执未持久化标记。
    store1.appendAnswered = () => {
      const error = new Error('patched：answered 落账失败')
      error.code = 'E_RUN_LOCKED'
      throw error
    }
    const settledB = await center1.settle({
      ...settleArgsOf(runB, multi.openedByRun[runB].gateId),
      options: settleOptionsOf(multi.flows[runB], root),
    })
    assert.equal(settledB.ok, true, '引擎已 applied——settle 仍 ok')
    assert.equal(settledB.result, 'resumed')
    assert.equal(settledB.receiptRecorded, false)
    assert.deepEqual(settledB.warnings, ['answered-not-persisted'])
    const f1Entry = centerLogs.find((entry) => entry.level === 'error' && entry.message.includes('answered 落账失败'))
    assert.ok(f1Entry !== undefined, `error 级告警缺失：${JSON.stringify(centerLogs.map((e) => e.message))}`)
    // 细节令牌纪律：告警 details 只含 runId / gateId / eventId / reason（四键闭集）。
    assert.deepEqual(Object.keys(f1Entry.details).sort(), ['eventId', 'gateId', 'reason', 'runId'])
    store1.close()
    // 重启重放：B 的 answered 缺失（引擎已决）→ pending-but-engine-decided 差额（C8 对账入口）。
    const { store: store2 } = await openStore({
      dir: centerDir,
      runsDir: path.join(root, 'runs'),
      engineStatus: async () => 'succeeded',
      now: () => NOW,
    })
    const dis = store2.discrepancies()
    const pend = dis.find((d) => d.kind === 'pending-but-engine-decided')
    assert.ok(pend !== undefined, `差额缺失：${JSON.stringify(dis)}`)
    assert.equal(pend.eventId, `ev-${runB}`)
    assert.ok(store2.answeredOf(`ev-${runA}`) !== null, 'A 的 answered 持久化')
    assert.equal(store2.answeredOf(`ev-${runB}`), null, 'B 的 answered 未持久化')
    store2.close()
  } finally {
    rmDir(root)
  }
})

test('[F2-a] 两 eventId 共享 nonce：各自 answered 独立落账；重启后一致', async () => {
  const root = tempDir('ure-tu12a-f2a-')
  try {
    const runA = 'R-TU12A-F2A'
    const runB = 'R-TU12A-F2B'
    const multi = await suspendedRunsIn(root, [runA, runB])
    const centerDir = path.join(root, 'gate-center')
    let NOW = 1_700_000_000_000
    const { store: store1 } = await openStore({
      dir: centerDir,
      runsDir: path.join(root, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    // 通道回执带共享 nonce（宿主回执复用同 nonce 的场景）。
    const sharedNonceChannels = {
      'host-approval': () => ({
        source: 'human',
        channel: 'host-approval',
        actor: 'user-f2',
        receipt: { hostApprovalRef: 'APR-F2', nonce: 'nonce-shared' },
      }),
    }
    const center1 = createGateCenter({
      engineResolver: () => multi.adapter,
      channels: sharedNonceChannels,
      clock: () => NOW,
      store: store1,
    })
    const viewA = multi.adapter.capabilitiesOf(runA)
    const viewB = multi.adapter.capabilitiesOf(runB)
    center1.publish(storePublishInputOf(runA, multi.openedByRun[runA], viewA.publish))
    center1.publish(storePublishInputOf(runB, multi.openedByRun[runB], viewB.publish))
    await center1.settle({
      ...settleArgsOf(runA, multi.openedByRun[runA].gateId),
      options: settleOptionsOf(multi.flows[runA], root),
    })
    await center1.settle({
      ...settleArgsOf(runB, multi.openedByRun[runB].gateId),
      options: settleOptionsOf(multi.flows[runB], root),
    })
    assert.ok(store1.answeredOf(`ev-${runA}`) !== null, 'A 的 answered 已落账')
    assert.ok(store1.answeredOf(`ev-${runB}`) !== null, 'B 的 answered 不被共享 nonce 吞掉')
    assert.deepEqual(store1.pending(), [], '两条均已 answered')
    store1.close()
    // 重启：两条 answered 行持久；pending 空；count = published×2 + delivered(jsonl)×2 + answered×2。
    const { store: store2 } = await openStore({
      dir: centerDir,
      runsDir: path.join(root, 'runs'),
      engineStatus: async () => 'succeeded',
      now: () => NOW,
    })
    assert.ok(store2.answeredOf(`ev-${runA}`) !== null, '重启后 A 的 answered 在')
    assert.ok(store2.answeredOf(`ev-${runB}`) !== null, '重启后 B 的 answered 在')
    assert.deepEqual(store2.pending(), [], '重启后无待办')
    assert.equal(store2.state().count, 6)
    assert.equal(store2.state().ok, true)
    store2.close()
  } finally {
    rmDir(root)
  }
})

test('[F3-a] failed 留痕含令牌前缀（调用方可控字段）→ 拒写该行；E_GATE_STRAY 照旧', async () => {
  const h = await suspendedRun('R-TU12A-F3')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    fs.mkdirSync(centerDir, { recursive: true })
    // 种子 published 行（合法链 + 真实绑定字段；B1/B2/B3 全过）——攻击面 = 同 eventId 异内容。
    appendFabricatedLine(
      centerDir,
      'published',
      fabricatedPublishedPayload({
        eventId: 'ev-seed-f3',
        runId: h.runId,
        gateId: h.opened.gateId,
        attempt: h.opened.attempt,
        questionDigest: h.opened.questionDigest,
        choicesDigest: h.opened.choicesDigest,
        deadline: null,
        dedupKey: 'dk-f3-seed',
        title: '注入种子（合法）',
      }),
    )
    const { store: store1, logs } = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => 1_700_000_000_000,
    })
    assert.equal(store1.state().count, 1, '前提：种子行已重放')
    const center1 = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => 1_700_000_000_000,
      store: store1,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    const attackerPayload = {
      gateId: 'dg1-f3',
      planId: null,
      attempt: h.opened.attempt,
      questionDigest: h.opened.questionDigest,
      choicesDigest: h.opened.choicesDigest,
    }
    // 分支①（digest-mismatch）：同 eventId（命中种子行）异内容，gateId 为调用方伪造 'dg1-' → failed 行拒写。
    // （中心层 dedupKey 幂等只看 dedupKey——攻击用新 dedupKey 绕过，落进 store 冲突判定。）
    const caughtA = captureSync(() =>
      center1.publish(
        storePublishInputOf(h.runId, h.opened, view.publish, {
          eventId: 'ev-seed-f3',
          title: '攻击内容——同 eventId 异内容',
          dedupKey: 'dk-f3-attack',
          payload: attackerPayload,
        }),
      ),
    )
    assert.equal(caughtA.ok, false)
    assert.equal(caughtA.error.code, 'E_GATE_STRAY')
    assert.equal(caughtA.error.details?.detail, 'digest-mismatch')
    // 分支②（gate-mismatch）：新 eventId + 新 dedupKey + 伪造 gateId 'dg1-f3' → B1 失败 → failed 行拒写。
    const caughtB = captureSync(() =>
      center1.publish(
        storePublishInputOf(h.runId, h.opened, view.publish, {
          eventId: 'ev-f3b',
          dedupKey: 'dk-f3b',
          payload: attackerPayload,
        }),
      ),
    )
    assert.equal(caughtB.ok, false)
    assert.equal(caughtB.error.code, 'E_GATE_STRAY')
    assert.equal(caughtB.error.details?.detail, 'gate-mismatch')
    // 账本红线：全文无四前缀（真实 gateId 前缀为 g-，dg1- 只属令牌/结算摘要）。
    const text = readLedgerText(centerDir)
    for (const prefix of ['pub1-', 'stl1-', 'wrt1-', 'dg1-']) {
      assert.ok(!text.includes(prefix), `账本出现令牌前缀 ${prefix}`)
    }
    // 拒写留痕 + 行数不增（两次 failed 均未落账）。
    const skips = logs.filter((message) => message.includes('failed 留痕含令牌前缀，已拒写'))
    assert.equal(skips.length, 2, `拒写告警缺失：${JSON.stringify(logs)}`)
    assert.equal(store1.state().count, 1, '两次失败留痕均拒写，行数不变')
    assert.equal(center1.rejects().length, 2)
    store1.close()
  } finally {
    rmDir(h.dir)
  }
})

test('[F5-a] 末行完整 JSON 缺尾换行：open 补写防黏行；append 行界完好；重 open 无 torn', async () => {
  const h = await suspendedRun('R-TU12A-F5')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    let NOW = 1_700_000_000_000
    const { store: store1 } = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const center1 = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store: store1,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    const published = center1.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    store1.close()
    // 纯函数：完整 JSON 缺尾换行 → tailNeedsNewline；带换行 → false；torn → false。
    assert.equal(parseLedgerText('{"a":1}').tailNeedsNewline, true)
    assert.equal(parseLedgerText('{"a":1}\n').tailNeedsNewline, false)
    assert.equal(parseLedgerText('{"a":1}\n{"broken').tailNeedsNewline, false)
    // 外部去掉末尾换行（模拟外部工具追加后未收尾）。
    const text = readLedgerText(centerDir)
    assert.ok(text.endsWith('\n'), '前提：正常账本以换行收尾')
    fs.writeFileSync(ledgerFileOf(centerDir), text.slice(0, -1))
    // 重开：补写 + 追加不黏行。
    const second = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    assert.ok(
      second.logs.some((message) => message.includes('已补写')),
      `补写告警缺失：${JSON.stringify(second.logs)}`,
    )
    second.store.appendDelivered({ eventId: published.eventId, sink: 'f5-sink', at: NOW })
    second.store.close()
    const lines = readLedgerLines(centerDir)
    assert.equal(lines.length, 3, 'published + jsonl delivered + f5-sink delivered')
    assert.ok(readLedgerText(centerDir).endsWith('\n'), '追加后仍以换行收尾')
    // 再重开：零 torn、链过、记录全在。
    const third = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    assert.equal(third.state.tornTail, 0)
    assert.equal(third.state.ok, true)
    assert.equal(third.state.count, 3)
    third.store.close()
  } finally {
    rmDir(h.dir)
  }
})

test('[F6-a] publish 顶层 evidence/Receipt（大小写变体）→ E_GATE_STRAY + failed 留痕 + rejects；items 不含', async () => {
  const h = await suspendedRun('R-TU12A-F6')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    const { store: store1 } = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => 1_700_000_000_000,
    })
    const center1 = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => 1_700_000_000_000,
      store: store1,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    const base = () => storePublishInputOf(h.runId, h.opened, view.publish)
    // 顶层 evidence（小写）。
    const caughtA = captureSync(() => center1.publish({ ...base(), evidence: { source: 'human' } }))
    assert.equal(caughtA.ok, false)
    assert.equal(caughtA.error.code, 'E_GATE_STRAY')
    assert.equal(caughtA.error.details?.detail, 'caller-evidence')
    // 顶层 Receipt（大写变体）。
    const caughtB = captureSync(() => center1.publish({ ...base(), Receipt: { hostApprovalRef: 'x' } }))
    assert.equal(caughtB.ok, false)
    assert.equal(caughtB.error.code, 'E_GATE_STRAY')
    assert.equal(caughtB.error.details?.detail, 'caller-evidence')
    // 零记录入库；两次拒绝都进 rejects 环形留痕；账本 failed 行留痕（detail=caller-evidence）。
    assert.deepEqual(center1.items(), [])
    assert.equal(center1.rejects().length, 2)
    assert.ok(center1.rejects().every((item) => item.reason === 'forged-notification'))
    const failedRows = readLedgerLines(centerDir).filter((line) => line.event === 'failed')
    assert.equal(failedRows.length, 2)
    assert.ok(failedRows.every((row) => row.payload.reason === 'forged-notification'))
    assert.ok(failedRows.every((row) => row.payload.detail === 'caller-evidence'))
    store1.close()
  } finally {
    rmDir(h.dir)
  }
})

test('[F6-b] store === null 同口径：evidence 夹带 → E_GATE_STRAY + rejects 留痕（内存模式偏离注记）', async () => {
  const h = await suspendedRun('R-TU12A-F6B')
  try {
    const center = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => 1_700_000_000_000,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    const caught = captureSync(() =>
      center.publish({ ...storePublishInputOf(h.runId, h.opened, view.publish), evidence: { source: 'human' } }),
    )
    assert.equal(caught.ok, false)
    assert.equal(caught.error.code, 'E_GATE_STRAY')
    assert.equal(caught.error.details?.detail, 'caller-evidence')
    assert.deepEqual(center.items(), [])
    assert.equal(center.rejects().length, 1)
    assert.equal(center.rejects()[0].reason, 'forged-notification')
  } finally {
    rmDir(h.dir)
  }
})

test('[F7-a] R7 指纹失配 → state().engineMismatch 只读清单 + 不投递', async () => {
  const h = await suspendedRun('R-TU12A-F7')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    let NOW = 1_700_000_000_000
    const { store: store1 } = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      engineFingerprint: () => 'sha256:engineA',
      now: () => NOW,
    })
    const center1 = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store: store1,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    center1.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    store1.close()
    const reopened = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      engineFingerprint: () => 'sha256:engineB',
      now: () => NOW,
    })
    assert.deepEqual(reopened.state.engineMismatch, [`ev-${h.runId}`])
    assert.deepEqual(reopened.store.pending(), [])
    assert.ok(reopened.logs.some((message) => message.includes('E_CORE_HASH_MISMATCH')))
    reopened.store.close()
  } finally {
    rmDir(h.dir)
  }
})

test('[F8-a] open 后外部追加合法链行 → append 拒写 E_RUN_LOCKED 只读降级；再 open 恢复', async () => {
  const h = await suspendedRun('R-TU12A-F8')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    let NOW = 1_700_000_000_000
    const { store: store1 } = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const center1 = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store: store1,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    const published = center1.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    // 外部写者：合法链行直接追加（不经过本实例）。
    appendFabricatedLine(centerDir, 'failed', {
      eventId: null,
      sink: null,
      reason: 'external-writer',
      at: NOW,
    })
    // 本实例再 append → 期望字节与实际不符 → E_RUN_LOCKED + 降级只读。
    const caught = captureSync(() => store1.appendDelivered({ eventId: published.eventId, sink: 'f8-sink', at: NOW }))
    assert.equal(caught.ok, false)
    assert.equal(caught.error.code, 'E_RUN_LOCKED')
    assert.ok(caught.error.message.includes('账本已被其它写者修改'), caught.error.message)
    assert.equal(store1.state().readOnly, true)
    // close（本实例仍按 pid 归属清理自己的锁）→ 重开恢复正常。
    store1.close()
    const reopened = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    assert.equal(reopened.state.ok, true)
    assert.equal(reopened.state.locked, true)
    assert.equal(reopened.state.count, 3, 'published + jsonl delivered + 外部 failed 行')
    reopened.store.close()
  } finally {
    rmDir(h.dir)
  }
})

test('[F9-a] redeliver 留痕抛错不中断：后续 sink 仍被投递', async () => {
  const h = await suspendedRun('R-TU12A-F9')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    let NOW = 1_700_000_000_000
    const centerLogs = []
    const { store: store1 } = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const center1 = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      log: (level, message, details) => centerLogs.push({ level, message, details }),
      store: store1,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    center1.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    const sinkBCalls = []
    center1.registerSink({
      name: 'sinkA',
      deliver: async () => ({ ok: false, reason: 'boom' }),
    })
    center1.registerSink({
      name: 'sinkB',
      deliver: async (item) => {
        sinkBCalls.push(item.eventId)
        return { ok: true }
      },
    })
    // patch：failed 留痕写盘抛错（模拟 corrupted/只读）——redeliver 不得中断。
    const originalAppendFailed = store1.appendFailed
    store1.appendFailed = () => {
      const error = new Error('patched：failed 留痕失败')
      error.code = 'E_RUN_LOCKED'
      throw error
    }
    let outcome
    try {
      outcome = await center1.redeliver({ now: NOW })
    } finally {
      store1.appendFailed = originalAppendFailed
    }
    assert.deepEqual(outcome, { items: 1, delivered: 1, failed: 1 })
    assert.deepEqual(sinkBCalls, [`ev-${h.runId}`], 'sinkB 仍被投递')
    assert.ok(
      centerLogs.some((entry) => entry.level === 'warn' && entry.message.includes('failed 留痕失败')),
      `留痕失败告警缺失：${JSON.stringify(centerLogs.map((e) => e.message))}`,
    )
    store1.close()
  } finally {
    rmDir(h.dir)
  }
})

test('[F10-a] close 前锁被改写为他人 pid → 不删除 + 告警', async () => {
  const h = await suspendedRun('R-TU12A-F10')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    const { store: store1, logs } = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => 1_700_000_000_000,
    })
    const lockPath = path.join(centerDir, 'pending.lock')
    assert.ok(fs.existsSync(lockPath), '前提：本实例持锁')
    // 锁内容被外部改写为他人 pid（进程不存在——探活接管前提不成立，视为内容被改）。
    fs.writeFileSync(lockPath, JSON.stringify({ pid: process.pid + 1, at: 1 }) + '\n')
    store1.close()
    assert.ok(fs.existsSync(lockPath), '他人 pid → 不删除锁文件')
    assert.ok(
      logs.some((message) => message.includes('已非本进程持有')),
      `pid 校验告警缺失：${JSON.stringify(logs)}`,
    )
  } finally {
    rmDir(h.dir)
  }
})

test('[F11-a] writeSync 短写（半行落盘）→ E_JOURNAL_CORRUPT + corrupted；重 open torn 修复、行数不增', async () => {
  const h = await suspendedRun('R-TU12A-F11')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    let NOW = 1_700_000_000_000
    const { store: store1 } = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    const center1 = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store: store1,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    const published = center1.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    // 注入短写：只写前半行（返回值 ≠ 全长触发 fail-closed）。
    const originalWriteSync = fs.writeSync
    let shortNext = true
    try {
      fs.writeSync = (fd, text) => {
        if (shortNext && typeof text === 'string' && text.startsWith('{"v":1')) {
          shortNext = false
          const half = text.slice(0, Math.max(1, Math.floor(text.length / 2)))
          originalWriteSync(fd, half)
          return half.length
        }
        return originalWriteSync(fd, text)
      }
      const caught = captureSync(() =>
        store1.appendDelivered({ eventId: published.eventId, sink: 'f11-sink', at: NOW }),
      )
      assert.equal(caught.ok, false)
      assert.equal(caught.error.code, 'E_JOURNAL_CORRUPT')
      assert.ok(caught.error.message.includes('短写'), caught.error.message)
      assert.equal(store1.state().corrupted, true)
    } finally {
      fs.writeSync = originalWriteSync
    }
    store1.close()
    // 重 open：半行按尾行撕裂修复（丢弃）；记录 = 2 行（published + jsonl delivered），行数不增。
    const second = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    assert.equal(second.state.tornTail, 1)
    second.store.close()
    const third = await openStore({
      dir: centerDir,
      runsDir: path.join(h.dir, 'runs'),
      engineStatus: async () => 'suspended',
      now: () => NOW,
    })
    assert.equal(third.state.tornTail, 0)
    assert.equal(third.state.count, 2)
    assert.equal(third.state.ok, true)
    third.store.close()
  } finally {
    rmDir(h.dir)
  }
})
