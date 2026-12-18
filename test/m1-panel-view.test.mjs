/**
 * M1/T12 · A63（面板投影）+ A65（client bundle 静态检查）——插件离线用例。
 *
 * 依据：docs/11 T12 / §6 A63/A65；docs/04 ADR-013、§18-D8、§16-X4、ADR-018；evidence/m1/panel/slot-spike.md + lead-crosscheck。
 *
 * 本文件分三段：
 *   ① A63 投影：失败 run 定位 / 伪造·截断 → corrupted 不渲染 output / unverified 不渲染 / degraded 可见降级 /
 *      unverified-tail 派生 / stale / sessionId 同 run+UUID 校验 / 2 KiB 摘要 / 与 flow_status 同源逐字段比对；
 *   ② A63 数据层：run 列表（corrupted 标记）、事件尾部（200/since/不泄漏）、纯函数确定性、存储根解析；
 *   ③ A65 静态检查：client.js 存在/零构建 factory/两 slot 注册/无危险渲染/无 Session 事件写/只读/14 token/
 *      package.json client 段（无构建步骤、无新依赖）。
 *
 * 数据源说明：A63 用**真实 flow-core 引擎**（createEngine）+ 真实 JSONL journal + 真实 anchor-store 验证
 * 「面板投影与 flow_status 同源」；不使用 mock 快照。
 */
import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { createHash } from 'node:crypto'
import { mkdtemp, rm, mkdir } from 'node:fs/promises'

import { createEngine, JournalWriter, JOURNAL_EVENT, canonicalJson, hashJournalEntry, journalHashBody, verifyJournal } from '../flow-core/index.js'
import {
  PANEL_LIMITS,
  createPanelView,
  isValidRunId,
  isValidSessionId,
  panelTrust,
  previewValue,
  projectEvents,
  projectRun,
  projectRuns,
  resolvePanelStorage,
  truncateUtf8,
} from '../lib/panel-view.js'
import { createFlowTools } from '../lib/tools.js'
import { createAnchorStore } from '../lib/anchor-store.js'
import { apply } from '../index.js'

const TEST_DIR = path.dirname(fileURLToPath(import.meta.url))
const NO_ENV = Object.freeze({})

/** sessionId 夹具（UUID 形状；DSH 子会话 id 形状在 T12 真机复核，见 README 残留）。 */
const SESSION_A = '11111111-1111-4111-8111-111111111111'
const SESSION_B = '22222222-2222-4222-8222-222222222222'
const SESSION_C = '33333333-3333-4333-8333-333333333333'
const SESSION_NON_UUID = 'child-not-a-uuid'

const FLOW_HASH = `sha256:${'a'.repeat(64)}`

/** v2 夹具的 order.cls 元数据（docs/04 §5.5 闭集；run/ended 尾哨兵单独处理为 99）。 */
const FIXTURE_EVENT_CLS = Object.freeze({
  'run/created': 0,
  'run/started': 0,
  'run/resumed': 0,
  'var/init': 1,
  'var/set': 1,
  'node/start': 2,
  'node/spawned': 3,
  'node/settled': 4,
  'node/retry': 5,
  'node/adopted': 8,
  'node/adopt-skipped': 8,
  'run/ended': 99,
})

// ===================== 夹具 =====================

async function tempWorkspace(prefix = 'm1-panel-') {
  return mkdtemp(path.join(os.tmpdir(), prefix))
}

/** 建立 `<workspace>/.dsh-flow/runs` 并返回工具面同形状的 storage 记录。 */
async function ensureStorage(workspace) {
  const root = path.join(workspace, '.dsh-flow')
  await mkdir(path.join(root, 'runs'), { recursive: true, mode: 0o700 })
  return { root, rootRealpath: fs.realpathSync(root), runCwd: workspace, dirname: '.dsh-flow', source: 'default' }
}

function runCreatedPayload(storage, nodeSpecs) {
  return {
    flowId: 'fixture-flow',
    flowName: '夹具流程',
    flowHash: FLOW_HASH,
    dslVersion: '0.1',
    engineVersion: 'flow-core@test',
    nodes: nodeSpecs.map((node) => ({ id: node.id, type: node.type ?? 'session', title: node.label ?? node.id })),
    inputs: {},
    storage: {
      root: storage.root,
      rootRealpath: storage.rootRealpath,
      runCwd: storage.runCwd,
      dirname: '.dsh-flow',
      configSource: 'default',
    },
  }
}

/**
 * 用**真实 JournalWriter** 写 journal（hash 链真实可校验），返回 entries。
 * `options.version === 2` 时写双序 v2 记录（order 参与 hash；ADR-010），夹具用固定 order 元数据
 * （run/ended = 尾哨兵 cls=99/rank=0x7FFFFFFF；其余按事件 cls 递增 rank）——不是 hash 逻辑复制。
 */
function writeJournal(storage, runId, events, options = {}) {
  const version = options.version === 2 ? 2 : 1
  const writer = new JournalWriter({
    dir: path.join(storage.root, 'runs'),
    runId,
    durable: false,
    lock: false,
    mode: 'create',
    ...(version === 2 ? { recordVersion: 2 } : {}),
  })
  try {
    let rank = 0
    for (const [event, payload] of events) {
      if (version !== 2) {
        writer.append(event, payload)
        continue
      }
      rank += 1
      const isEnded = event === JOURNAL_EVENT.RUN_ENDED
      writer.append(event, payload, {
        epoch: 1,
        rank: isEnded ? 0x7fffffff : rank,
        nodeId: typeof payload?.nodeId === 'string' ? payload.nodeId : '',
        attempt: Number.isInteger(payload?.attempt) ? payload.attempt : 0,
        cls: isEnded ? 99 : (FIXTURE_EVENT_CLS[event] ?? 0),
        sub: 0,
      })
    }
  } finally {
    writer.close()
  }
  return readJournalEntries(storage, runId)
}

function journalFile(storage, runId) {
  return path.join(storage.root, 'runs', `${runId}.jsonl`)
}

function readJournalEntries(storage, runId) {
  return fs
    .readFileSync(journalFile(storage, runId), 'utf8')
    .trim()
    .split('\n')
    .filter((line) => line !== '')
    .map((line) => JSON.parse(line))
}

/** 失败 run 夹具：a 成功、b 失败（失败节点带 errorCode + sessionId）。 */
function failureRunEvents(storage, options = {}) {
  const sessionA = options.sessionA ?? SESSION_A
  const sessionB = options.sessionB ?? SESSION_B
  const nodeBError = options.nodeBError ?? { code: 'E_NODE_FAILED', message: '节点 B 故意失败' }
  return [
    [JOURNAL_EVENT.RUN_CREATED, runCreatedPayload(storage, [{ id: 'a', label: '节点A' }, { id: 'b', label: '节点B' }])],
    [JOURNAL_EVENT.RUN_STARTED, {}],
    [JOURNAL_EVENT.NODE_START, { nodeId: 'a', attempt: 1 }],
    [JOURNAL_EVENT.NODE_SPAWNED, { nodeId: 'a', attempt: 1, sessionId: sessionA }],
    [JOURNAL_EVENT.NODE_SETTLED, { nodeId: 'a', attempt: 1, status: 'succeeded', output: { answer: 'ok' }, outputs: {}, durationMs: 5 }],
    [JOURNAL_EVENT.NODE_START, { nodeId: 'b', attempt: 1 }],
    [JOURNAL_EVENT.NODE_SPAWNED, { nodeId: 'b', attempt: 1, sessionId: sessionB }],
    [JOURNAL_EVENT.NODE_SETTLED, { nodeId: 'b', attempt: 1, status: 'failed', error: nodeBError, outputs: {}, durationMs: 7 }],
    [JOURNAL_EVENT.RUN_ENDED, { status: 'failed', outputs: {}, error: nodeBError, stats: { durationMs: 12, nodeExecutions: 2, retries: 0 } }],
  ]
}

function makeEngine() {
  const engine = createEngine({ executor: { run: async () => ({}) }, config: {} })
  // core-adapter 在真实装配里把 flow-core 的 verifyJournal 挂到引擎实例（B2 单一 verifier）；
  // 本用例直接加载 flow-core 引擎，手动挂同一函数（不是第二套实现）。
  engine.verifyJournal = verifyJournal
  return engine
}

function makePanel(engine, anchorStore) {
  return createPanelView({ getEngine: async () => engine, config: {}, log: () => {}, anchorStore })
}

function makeStatusTool(engine, anchorStore) {
  const definitions = createFlowTools({
    engineResolver: { get: async () => engine },
    config: {},
    log: () => {},
    ports: { anchorStore },
  })
  return definitions.find((definition) => definition.name === 'flow_status')
}

function execCtx(workspace) {
  return { agent: { session: { id: 'ses-panel-test' } }, cwd: workspace, signal: new AbortController().signal }
}

/** 假 storageDomain（plain spec + table put/get；与 evidence/m1/T4 用例同款）。 */
function makeStorageDomain() {
  const tables = new Map()
  return {
    tables,
    async open(spec) {
      for (const name of Object.keys(spec?.tables ?? {})) if (!tables.has(name)) tables.set(name, new Map())
      return {
        table(name) {
          if (!tables.has(name)) tables.set(name, new Map())
          const map = tables.get(name)
          return {
            get: (key) => (map.has(key) ? JSON.parse(JSON.stringify(map.get(key))) : undefined),
            put: async (key, value) => {
              map.set(key, JSON.parse(JSON.stringify(value)))
            },
          }
        },
        close: async () => {},
      }
    },
  }
}

function degradedAnchorStore() {
  return createAnchorStore({ getDomain: () => undefined, log: () => {} })
}

function anchoredStore() {
  const domain = makeStorageDomain()
  const store = createAnchorStore({ getDomain: () => domain, log: () => {} })
  return { store, domain }
}

function anchorFacts(entries) {
  const created = entries.find((entry) => entry.event === JOURNAL_EVENT.RUN_CREATED)
  const last = entries[entries.length - 1]
  const ended = [...entries].reverse().find((entry) => entry.event === JOURNAL_EVENT.RUN_ENDED)
  return { created, last, status: ended?.payload?.status ?? 'unknown' }
}

/** 写 create 锚点（不 finalize）→ 崩溃中断合法态。 */
async function writeOpenAnchor(store, runId, entries) {
  const { created } = anchorFacts(entries)
  const result = await store.create({
    runId,
    rootRealpath: created.payload.storage.rootRealpath,
    runCwd: created.payload.storage.runCwd,
    flowHash: created.payload.flowHash,
    lastSeq: created.seq,
    lastHash: created.hash,
  })
  assert.equal(result.mode, 'anchored', JSON.stringify(result))
}

/** 写 create + finalize 锚点 → verified 态。 */
async function writeFinalizedAnchor(store, runId, entries) {
  await writeOpenAnchor(store, runId, entries)
  const { last, status } = anchorFacts(entries)
  const finalized = await store.finalize(runId, { lastSeq: last.seq, lastHash: last.hash, status })
  assert.equal(finalized.ok, true, JSON.stringify(finalized))
}

/** 读取并改写 journal payload（伪造夹具用）；返回 entries。 */
function rewriteJournalPayloads(file) {
  const entries = fs
    .readFileSync(file, 'utf8')
    .trim()
    .split('\n')
    .filter((line) => line !== '')
    .map((line) => JSON.parse(line))
  for (const entry of entries) {
    if (entry.event === JOURNAL_EVENT.NODE_SETTLED) {
      entry.payload = { ...entry.payload, status: 'succeeded', output: { FORGED_OUTPUT: true }, outputs: { FORGED_OUTPUT: true } }
    }
    if (entry.event === JOURNAL_EVENT.RUN_ENDED) {
      entry.payload = { ...entry.payload, status: 'succeeded', outputs: { FORGED_OUTPUT: true }, error: null }
    }
  }
  return entries
}

function writeJournalEntries(file, entries) {
  fs.writeFileSync(file, `${entries.map((entry) => JSON.stringify(entry)).join('\n')}\n`, 'utf8')
  return entries
}

/**
 * 伪造 journal：改写输出/终态并**用生产同源 hash 纯函数重算整条链**
 * （flow-core `journalHashBody` + `hashJournalEntry`；禁止测试自造第二套 hash body）。
 * v1/v2 记录都正确（v2 的 order 参与 hash）。
 */
function forgeJournal(file) {
  const entries = rewriteJournalPayloads(file)
  let prevHash = 'sha256:genesis'
  for (const entry of entries) {
    entry.prevHash = prevHash
    delete entry.payloadHash
    const body = journalHashBody(entry) // payloadHash 缺失时由生产实现按 payload 计算
    entry.payloadHash = body.payloadHash
    entry.hash = hashJournalEntry(body)
    prevHash = entry.hash
  }
  return writeJournalEntries(file, entries)
}

/**
 * 伪造 journal（**旧式 v1 重算**）：链 body 不含 order。
 * 用于证明：在 v2 journal 上这样重算 → hash 链无效（B2 阶段 corrupted），走不到锚点比对。
 */
function forgeJournalLegacyChain(file) {
  const entries = rewriteJournalPayloads(file)
  let prevHash = 'sha256:genesis'
  for (const entry of entries) {
    entry.payloadHash = `sha256:${createHash('sha256').update(canonicalJson(entry.payload), 'utf8').digest('hex')}`
    const body = { v: entry.v, seq: entry.seq, ts: entry.ts, run: entry.run, event: entry.event, payloadHash: entry.payloadHash, prevHash }
    entry.hash = `sha256:${createHash('sha256').update(canonicalJson(body), 'utf8').digest('hex')}`
    entry.prevHash = prevHash
    prevHash = entry.hash
  }
  return writeJournalEntries(file, entries)
}

/** 前缀截断：只保留前 keep 行（模拟回滚）。 */
function truncateJournal(file, keep) {
  const lines = fs
    .readFileSync(file, 'utf8')
    .trim()
    .split('\n')
    .filter((line) => line !== '')
  fs.writeFileSync(file, `${lines.slice(0, keep).join('\n')}\n`, 'utf8')
}

function utf8Bytes(text) {
  return Buffer.byteLength(String(text), 'utf8')
}

// ===================== ① A63 投影 =====================

test('[A63] 失败 run → failedNodeId/errorCode/sessionId；degraded 锚点按用户决策 A 可见降级并正常渲染', async () => {
  const workspace = await tempWorkspace()
  try {
    const storage = await ensureStorage(workspace)
    const entries = writeJournal(storage, 'R-panel-fail', failureRunEvents(storage))
    const anchorStore = degradedAnchorStore()
    const panel = makePanel(makeEngine(), anchorStore)

    const result = await panel.readRun({ storage, runId: 'R-panel-fail' })
    assert.equal(result.ok, true, JSON.stringify(result))
    const view = result.view
    assert.equal(view.runId, 'R-panel-fail')
    assert.equal(view.status, 'failed')
    assert.equal(view.errorCode, 'E_NODE_FAILED')
    assert.equal(view.failedNodeId, 'b')
    assert.equal(view.integrity.state, 'unverified')
    assert.equal(view.integrity.degraded, true)
    assert.equal(view.trusted, true, '宿主无 storageDomain = 可见降级，仍可渲染（用户决策 A）')
    assert.equal(view.outputRedacted, false)
    const nodeB = view.nodes.find((node) => node.id === 'b')
    assert.ok(nodeB, 'nodes 应含失败节点 b')
    assert.equal(nodeB.status, 'failed')
    assert.equal(nodeB.errorCode, 'E_NODE_FAILED')
    assert.equal(nodeB.sessionId, SESSION_B, '失败节点 sessionId 可见（定位会话入口）')
    const nodeA = view.nodes.find((node) => node.id === 'a')
    assert.equal(nodeA.sessionId, SESSION_A)
    assert.match(String(nodeA.outputPreview), /answer/, 'degraded 正常渲染 output 摘要')
    assert.equal(entries.length, 9)
  } finally {
    fs.rmSync(workspace, { recursive: true, force: true })
  }
})

test('[A64-fix2] 只读流程图结构投影：dsl.edges + edge/selected → view.edges（不含量值）；无声明结构时为 []', async () => {
  const workspace = await tempWorkspace('m1-panel-graph-')
  try {
    const storage = await ensureStorage(workspace)
    const events = failureRunEvents(storage)
    events[0][1].dsl = {
      dslVersion: '0.1',
      nodes: [{ id: 'a', type: 'session' }, { id: 'b', type: 'session' }],
      edges: [{ from: 'a', to: 'b' }, { from: 'b', to: 'a' }, { from: 'a', to: 'ghost' }],
    }
    events.splice(events.length - 1, 0, [JOURNAL_EVENT.EDGE_SELECTED, { from: 'a', to: 'b', selected: true }])
    writeJournal(storage, 'R-panel-graph', events)
    const panel = makePanel(makeEngine(), degradedAnchorStore())
    const result = await panel.readRun({ storage, runId: 'R-panel-graph' })
    assert.equal(result.ok, true, JSON.stringify(result))
    assert.deepEqual(result.view.edges, [
      { from: 'a', to: 'b', selected: true },
      { from: 'b', to: 'a', selected: false },
      { from: 'a', to: 'ghost', selected: false },
    ])
    assert.deepEqual(Object.keys(result.view.edges[0]).sort(), ['from', 'selected', 'to'], '边投影只含结构布尔，不含量值')
    // 老夹具（无 dsl/edges）→ 空数组，客户端不渲染流程图（优雅降级）。
    writeJournal(storage, 'R-panel-graph-none', failureRunEvents(storage))
    const plain = await panel.readRun({ storage, runId: 'R-panel-graph-none' })
    assert.deepEqual(plain.view.edges, [])
  } finally {
    fs.rmSync(workspace, { recursive: true, force: true })
  }
})

test('[A63] 与 flow_status 同源：verified 锚点下逐字段一致（status/nodes/sessionId/errorCode/integrity）', async () => {
  const workspace = await tempWorkspace()
  try {
    const storage = await ensureStorage(workspace)
    const runId = 'R-panel-same-source'
    const entries = writeJournal(storage, runId, failureRunEvents(storage))
    const { store } = anchoredStore()
    await writeFinalizedAnchor(store, runId, entries)
    const engine = makeEngine()
    const panel = makePanel(engine, store)
    const statusTool = makeStatusTool(engine, store)

    const panelResult = await panel.readRun({ storage, runId })
    const statusResult = await statusTool.execute({ runId }, execCtx(workspace))
    assert.equal(panelResult.ok, true, JSON.stringify(panelResult))
    const view = panelResult.view
    assert.equal(view.integrity.state, 'verified')
    assert.equal(view.status, statusResult.status, '面板 status 必须与 flow_status 一致')
    assert.equal(view.errorCode, statusResult.errorCode)
    assert.equal(view.journalPath, statusResult.journalPath)
    assert.equal(view.storageRoot, statusResult.storageRoot)
    assert.equal(view.integrity.state, statusResult.integrity.state)
    const panelNodes = view.nodes.map((node) => ({ id: node.id, status: node.status, attempts: node.attempts, sessionId: node.sessionId, errorCode: node.errorCode }))
    const statusNodes = statusResult.nodes.map((node) => ({ id: node.id, status: node.status, attempts: node.attempts, sessionId: node.sessionId ?? null, errorCode: node.error?.code ?? null }))
    assert.deepEqual(panelNodes, statusNodes, '节点投影必须与 flow_status 的 fold 结果一致')
  } finally {
    fs.rmSync(workspace, { recursive: true, force: true })
  }
})

test('[A63] 伪造 journal（重算整链）+ 终态锚 → corrupted；nodes=[] 且绝不渲染伪造 output', async () => {
  const workspace = await tempWorkspace()
  try {
    const storage = await ensureStorage(workspace)
    const runId = 'R-panel-forged'
    const entries = writeJournal(storage, runId, failureRunEvents(storage))
    const { store } = anchoredStore()
    await writeFinalizedAnchor(store, runId, entries)
    const file = journalFile(storage, runId)
    forgeJournal(file) // 伪造 succeeded + 重算 hash 链（B2 自证挡不住，必须靠锚点）
    const engine = makeEngine()
    const panel = makePanel(engine, store)

    const result = await panel.readRun({ storage, runId })
    assert.equal(result.ok, true, JSON.stringify(result))
    const view = result.view
    assert.equal(view.status, 'corrupted')
    assert.equal(view.integrity.state, 'corrupted')
    assert.equal(view.trusted, false)
    assert.equal(view.outputRedacted, true)
    assert.equal(view.errorCode, 'E_ANCHOR_MISMATCH')
    assert.deepEqual(view.nodes, [], 'corrupted 不渲染节点')
    assert.equal(view.outputsPreview, null)
    assert.equal(JSON.stringify(view).includes('FORGED_OUTPUT'), false, '绝不渲染伪造 output')

    // 同源负例：flow_status 对同一 journal 同样判 corrupted 且 nodes=[]。
    const statusResult = await makeStatusTool(engine, store).execute({ runId }, execCtx(workspace))
    assert.equal(statusResult.status, 'corrupted')
    assert.deepEqual(statusResult.nodes, [])
  } finally {
    fs.rmSync(workspace, { recursive: true, force: true })
  }
})

test('[A63] 伪造 journal 两段（v2 双序，order 参与 hash）：①旧式重算→链无效 corrupted；②生产同源重算全链→锚点 E_ANCHOR_MISMATCH 且不渲染 output', async () => {
  const workspace = await tempWorkspace()
  try {
    const storage = await ensureStorage(workspace)
    const { store } = anchoredStore()
    const engine = makeEngine()
    const panel = makePanel(engine, store)

    // ① 链无效：v2 夹具 + 旧式 v1 重算（body 不含 order）→ B2 阶段即 corrupted，走不到锚点。
    const invalidRunId = 'R-panel-forge-chain-invalid'
    const invalidEntries = writeJournal(storage, invalidRunId, failureRunEvents(storage), { version: 2 })
    assert.ok(invalidEntries.every((entry) => entry.order !== undefined), '夹具必须是 v2 记录（order 参与 hash）')
    assert.equal(invalidEntries[0].v, 2, 'v2 记录版本号应为 2')
    await writeFinalizedAnchor(store, invalidRunId, invalidEntries)
    forgeJournalLegacyChain(journalFile(storage, invalidRunId))
    const invalidView = (await panel.readRun({ storage, runId: invalidRunId })).view
    assert.equal(invalidView.status, 'corrupted')
    assert.equal(invalidView.errorCode, 'E_JOURNAL_CORRUPTED', '旧式重算链 → B2 无效链（先于锚点）')
    assert.deepEqual(invalidView.nodes, [])
    assert.equal(invalidView.outputsPreview, null)
    assert.equal(JSON.stringify(invalidView).includes('FORGED_OUTPUT'), false)

    // ② 链有效：v2 夹具 + **生产同源 hash 纯函数**重算整链（order 保留）→ B2 通过，必须被外部锚点抓住
    //    （R2 EXP1/2 语义：重算 hash 链的伪造 journal 只能靠锚点识别）。
    const validRunId = 'R-panel-forge-chain-valid'
    const validEntries = writeJournal(storage, validRunId, failureRunEvents(storage), { version: 2 })
    await writeFinalizedAnchor(store, validRunId, validEntries)
    forgeJournal(journalFile(storage, validRunId))
    const validResult = await panel.readRun({ storage, runId: validRunId })
    assert.equal(validResult.ok, true, JSON.stringify(validResult))
    const validView = validResult.view
    assert.equal(validView.status, 'corrupted')
    assert.equal(validView.errorCode, 'E_ANCHOR_MISMATCH', '重算链必须由外部锚点识别（不得只靠 B2）')
    assert.equal(validView.integrity.state, 'corrupted')
    assert.deepEqual(validView.nodes, [])
    assert.equal(validView.outputsPreview, null)
    assert.equal(JSON.stringify(validView).includes('FORGED_OUTPUT'), false, '绝不渲染伪造 output')

    // 同源负例：flow_status 对同一伪造链同样 corrupted（锚点比对同一纯函数）。
    const statusResult = await makeStatusTool(engine, store).execute({ runId: validRunId }, execCtx(workspace))
    assert.equal(statusResult.status, 'corrupted')
    assert.deepEqual(statusResult.nodes, [])
  } finally {
    fs.rmSync(workspace, { recursive: true, force: true })
  }
})

test('[A63] 前缀截断 + 终态锚 → corrupted（回滚可检，不渲染 output）', async () => {
  const workspace = await tempWorkspace()
  try {
    const storage = await ensureStorage(workspace)
    const runId = 'R-panel-truncated'
    const entries = writeJournal(storage, runId, failureRunEvents(storage))
    const { store } = anchoredStore()
    await writeFinalizedAnchor(store, runId, entries)
    truncateJournal(journalFile(storage, runId), 5) // 只剩 run/created..node/spawned(a)
    const panel = makePanel(makeEngine(), store)

    const result = await panel.readRun({ storage, runId })
    assert.equal(result.ok, true, JSON.stringify(result))
    assert.equal(result.view.status, 'corrupted')
    assert.equal(result.view.integrity.state, 'corrupted')
    assert.deepEqual(result.view.nodes, [])
    assert.equal(result.view.outputsPreview, null)
    const reasons = result.view.integrity.reasons.join('; ')
    assert.match(reasons, /截断|回滚|lastSeq|不匹配/, `reasons=${reasons}`)
  } finally {
    fs.rmSync(workspace, { recursive: true, force: true })
  }
})

test('[A63] anchored 模式无锚点 → unverified：不渲染 output、不显示 succeeded（与 flow_status 同判定）', async () => {
  const workspace = await tempWorkspace()
  try {
    const storage = await ensureStorage(workspace)
    const runId = 'R-panel-unverified'
    writeJournal(storage, runId, failureRunEvents(storage))
    const { store } = anchoredStore() // anchored 模式但**没有** create 锚点
    const engine = makeEngine()
    const panel = makePanel(engine, store)

    const result = await panel.readRun({ storage, runId })
    assert.equal(result.ok, true, JSON.stringify(result))
    const view = result.view
    assert.equal(view.integrity.state, 'unverified')
    assert.equal(view.integrity.degraded, false)
    assert.equal(view.trusted, false)
    assert.equal(view.outputRedacted, true)
    assert.equal(view.status, 'unverified', '不显示 succeeded/failed 原状态')
    assert.equal(view.outputsPreview, null)
    assert.ok(view.nodes.length > 0, '节点列表保留（仅去 output）')
    for (const node of view.nodes) assert.equal('outputPreview' in node, false, `节点 ${node.id} 不得渲染 output`)

    const statusResult = await makeStatusTool(engine, store).execute({ runId }, execCtx(workspace))
    assert.equal(statusResult.status, 'unverified', '与 flow_status 同一 unverified 判定')
    assert.equal(statusResult.outputs, null)
  } finally {
    fs.rmSync(workspace, { recursive: true, force: true })
  }
})

test('[A63] unverified-tail 派生：create 锚在、无 finalize 但 journal 已 run/ended → 不显示 succeeded', async () => {
  const workspace = await tempWorkspace()
  try {
    const storage = await ensureStorage(workspace)
    const runId = 'R-panel-tail'
    const entries = writeJournal(storage, runId, failureRunEvents(storage))
    const { store } = anchoredStore()
    await writeOpenAnchor(store, runId, entries) // create 后 finalize 失败/未落账
    const panel = makePanel(makeEngine(), store)

    const result = await panel.readRun({ storage, runId })
    assert.equal(result.ok, true, JSON.stringify(result))
    const view = result.view
    assert.equal(view.integrity.state, 'unverified-tail')
    assert.equal(view.trusted, false)
    assert.equal(view.status, 'unverified-tail')
    assert.equal(view.outputsPreview, null)
    for (const node of view.nodes) assert.equal('outputPreview' in node, false)
    assert.match(view.integrity.reasons.join('; '), /finalize|终态锚/)
  } finally {
    fs.rmSync(workspace, { recursive: true, force: true })
  }
})

test('[A63] stale：journal 缺失但锚点仍在（storage 根被删）→ stale，不显示 succeeded', async () => {
  const workspace = await tempWorkspace()
  try {
    const storage = await ensureStorage(workspace)
    const runId = 'R-panel-stale'
    const entries = writeJournal(storage, runId, failureRunEvents(storage))
    const { store } = anchoredStore()
    await writeFinalizedAnchor(store, runId, entries)
    fs.rmSync(journalFile(storage, runId)) // 模拟删除 .dsh-flow（锚点残留）
    const panel = makePanel(makeEngine(), store)

    const result = await panel.readRun({ storage, runId })
    assert.equal(result.ok, true, JSON.stringify(result))
    assert.equal(result.view.integrity.state, 'stale')
    assert.equal(result.view.status, 'stale')
    assert.equal(result.view.trusted, false)
    assert.equal(result.view.errorCode, 'E_ANCHOR_STALE')
  } finally {
    fs.rmSync(workspace, { recursive: true, force: true })
  }
})

test('[A63] sessionId 安全：非 UUID / 不在本 run node-spawned 集合一律不展示', async () => {
  const workspace = await tempWorkspace()
  try {
    const storage = await ensureStorage(workspace)
    const runId = 'R-panel-session-filter'
    writeJournal(storage, runId, [
      [JOURNAL_EVENT.RUN_CREATED, runCreatedPayload(storage, [{ id: 'a' }, { id: 'b' }, { id: 'c' }])],
      [JOURNAL_EVENT.RUN_STARTED, {}],
      [JOURNAL_EVENT.NODE_START, { nodeId: 'a', attempt: 1 }],
      [JOURNAL_EVENT.NODE_SPAWNED, { nodeId: 'a', attempt: 1, sessionId: SESSION_A }],
      [JOURNAL_EVENT.NODE_SETTLED, { nodeId: 'a', attempt: 1, status: 'succeeded', output: { ok: true } }],
      // b：spawn 的 sessionId 不是 UUID → 不展示
      [JOURNAL_EVENT.NODE_START, { nodeId: 'b', attempt: 1 }],
      [JOURNAL_EVENT.NODE_SPAWNED, { nodeId: 'b', attempt: 1, sessionId: SESSION_NON_UUID }],
      [JOURNAL_EVENT.NODE_SETTLED, { nodeId: 'b', attempt: 1, status: 'succeeded', output: { ok: true } }],
      // c：sessionId 只出现在 node/settled（不在本 run 的 node/spawned）→ 不展示
      [JOURNAL_EVENT.NODE_START, { nodeId: 'c', attempt: 1 }],
      [JOURNAL_EVENT.NODE_SETTLED, { nodeId: 'c', attempt: 1, status: 'succeeded', sessionId: SESSION_C, output: { ok: true } }],
      [JOURNAL_EVENT.RUN_ENDED, { status: 'succeeded', outputs: {}, stats: { durationMs: 3, nodeExecutions: 3, retries: 0 } }],
    ])
    const panel = makePanel(makeEngine(), degradedAnchorStore())
    const result = await panel.readRun({ storage, runId })
    assert.equal(result.ok, true, JSON.stringify(result))
    const nodes = new Map(result.view.nodes.map((node) => [node.id, node]))
    assert.equal(nodes.get('a').sessionId, SESSION_A, '合法 UUID + 本 run node/spawned → 展示')
    assert.equal(nodes.get('b').sessionId, null, '非 UUID → 不展示')
    assert.equal(nodes.get('c').sessionId, null, '不在本 run node/spawned → 不展示')
  } finally {
    fs.rmSync(workspace, { recursive: true, force: true })
  }
})

test('[A63] output/payload 摘要 2 KiB（UTF-8 字节截断，不切断多字节字符）', async () => {
  const workspace = await tempWorkspace()
  try {
    const storage = await ensureStorage(workspace)
    const runId = 'R-panel-big-output'
    const bigText = '汉'.repeat(2000) // 6000 bytes
    const entries = writeJournal(storage, runId, [
      [JOURNAL_EVENT.RUN_CREATED, runCreatedPayload(storage, [{ id: 'a' }])],
      [JOURNAL_EVENT.RUN_STARTED, {}],
      [JOURNAL_EVENT.NODE_START, { nodeId: 'a', attempt: 1 }],
      [JOURNAL_EVENT.NODE_SETTLED, { nodeId: 'a', attempt: 1, status: 'succeeded', output: { text: bigText } }],
      [JOURNAL_EVENT.RUN_ENDED, { status: 'succeeded', outputs: { text: bigText }, stats: { durationMs: 1, nodeExecutions: 1, retries: 0 } }],
    ])
    const panel = makePanel(makeEngine(), degradedAnchorStore())
    const result = await panel.readRun({ storage, runId })
    assert.equal(result.ok, true, JSON.stringify(result))
    const preview = result.view.nodes[0].outputPreview
    assert.ok(preview.length > 0)
    assert.ok(utf8Bytes(preview) <= PANEL_LIMITS.outputPreviewBytes + 64, `node preview bytes=${utf8Bytes(preview)}`)
    assert.match(preview, /truncated \d+ bytes\]$/)
    assert.equal(preview.includes(bigText), false)
    assert.ok(utf8Bytes(result.view.outputsPreview) <= PANEL_LIMITS.outputPreviewBytes + 64)

    const events = projectEvents(entries, { limit: 200 })
    const settled = events.events.find((event) => event.type === JOURNAL_EVENT.NODE_SETTLED)
    assert.ok(settled)
    assert.ok(utf8Bytes(settled.payloadPreview) <= PANEL_LIMITS.payloadPreviewBytes + 64)
    assert.match(settled.payloadPreview, /truncated \d+ bytes\]$/)

    assert.equal(truncateUtf8('汉字', 4), '汉', 'UTF-8 边界安全')
    assert.equal(truncateUtf8('汉字', 0), '')
    assert.equal(truncateUtf8('ascii', 3), 'asc')
  } finally {
    fs.rmSync(workspace, { recursive: true, force: true })
  }
})

// ===================== ② A63 数据层 =====================

test('[A63] 事件流：尾部 200 条 + since 增量 + corrupted/不可校验时 0 事件（不泄漏 payload）', async () => {
  const workspace = await tempWorkspace()
  try {
    const storage = await ensureStorage(workspace)
    const runId = 'R-panel-events'
    const events = [
      [JOURNAL_EVENT.RUN_CREATED, runCreatedPayload(storage, [{ id: 'a' }])],
      [JOURNAL_EVENT.RUN_STARTED, {}],
      ...Array.from({ length: 230 }, (_, index) => [JOURNAL_EVENT.VAR_SET, { name: `v${index}`, value: index }]),
      [JOURNAL_EVENT.RUN_ENDED, { status: 'succeeded', outputs: {}, stats: { durationMs: 1, nodeExecutions: 0, retries: 0 } }],
    ]
    writeJournal(storage, runId, events)
    const panel = makePanel(makeEngine(), degradedAnchorStore())

    const tail = await panel.readEvents({ storage, runId, limit: 500 })
    assert.equal(tail.ok, true, JSON.stringify(tail))
    assert.equal(tail.events.length, PANEL_LIMITS.eventsMax, '默认/上限 200 条尾部')
    assert.equal(tail.redacted, false)
    assert.equal(tail.lastSeq, tail.events[tail.events.length - 1].seq)
    assert.ok(tail.events[0].seq > 1)

    const incremental = await panel.readEvents({ storage, runId, since: tail.lastSeq - 5 })
    assert.equal(incremental.events.length, 5)
    for (const event of incremental.events) assert.ok(event.seq > tail.lastSeq - 5)

    // corrupted（伪造 + 终态锚）→ 0 事件、redacted（不泄漏 payload）。
    const forgedRunId = 'R-panel-events-forged'
    const forgedEntries = writeJournal(storage, forgedRunId, failureRunEvents(storage))
    const { store } = anchoredStore()
    await writeFinalizedAnchor(store, forgedRunId, forgedEntries)
    forgeJournal(journalFile(storage, forgedRunId))
    const forged = await makePanel(makeEngine(), store).readEvents({ storage, runId: forgedRunId })
    assert.equal(forged.ok, true, JSON.stringify(forged))
    assert.equal(forged.redacted, true)
    assert.deepEqual(forged.events, [])
    assert.equal(forged.lastSeq, null)

    // 不可校验（anchored 无锚点）→ 0 事件。
    const unverifiedRunId = 'R-panel-events-unverified'
    writeJournal(storage, unverifiedRunId, failureRunEvents(storage))
    const { store: emptyStore } = anchoredStore()
    const unverified = await makePanel(makeEngine(), emptyStore).readEvents({ storage, runId: unverifiedRunId })
    assert.equal(unverified.redacted, true)
    assert.deepEqual(unverified.events, [])

    // 非法 runId → 400（B1 白名单）。
    const invalid = await panel.readEvents({ storage, runId: '../../etc/passwd' })
    assert.equal(invalid.ok, false)
    assert.equal(invalid.statusCode, 400)
    assert.equal(invalid.code, 'E_INVALID_ARGUMENT')
  } finally {
    fs.rmSync(workspace, { recursive: true, force: true })
  }
})

test('[A63] run 列表：合法 run 与 corrupted run 分标；limit 钳制；journalPath 可回显', async () => {
  const workspace = await tempWorkspace()
  try {
    const storage = await ensureStorage(workspace)
    const { store } = anchoredStore()
    const goodRunId = 'R-panel-list-good'
    const goodEntries = writeJournal(storage, goodRunId, failureRunEvents(storage))
    await writeFinalizedAnchor(store, goodRunId, goodEntries)
    const forgedRunId = 'R-panel-list-forged'
    const forgedEntries = writeJournal(storage, forgedRunId, failureRunEvents(storage))
    await writeFinalizedAnchor(store, forgedRunId, forgedEntries)
    forgeJournal(journalFile(storage, forgedRunId))
    const panel = makePanel(makeEngine(), store)

    const list = await panel.listRuns({ storage, limit: 50 })
    assert.equal(list.ok, true, JSON.stringify(list))
    assert.equal(list.count, 2)
    const byId = new Map(list.runs.map((run) => [run.runId, run]))
    assert.equal(byId.get(goodRunId).status, 'failed')
    assert.equal(byId.get(goodRunId).integrity.state, 'verified')
    assert.equal(byId.get(goodRunId).trusted, true)
    assert.equal(byId.get(forgedRunId).status, 'corrupted')
    assert.equal(byId.get(forgedRunId).trusted, false)
    assert.equal(byId.get(forgedRunId).outputRedacted, true)
    assert.ok(byId.get(goodRunId).journalPath === journalFile(storage, goodRunId))

    const limited = await panel.listRuns({ storage, limit: 1 })
    assert.equal(limited.count, 1)

    // 空根（storage 不存在）→ 合法空列表（不崩）。
    const emptyRoot = { root: path.join(workspace, 'no-such-root') }
    const empty = await panel.listRuns({ storage: emptyRoot, limit: 20 })
    assert.equal(empty.ok, true, JSON.stringify(empty))
    assert.deepEqual(empty.runs, [])
  } finally {
    fs.rmSync(workspace, { recursive: true, force: true })
  }
})

test('[A63] 纯函数/确定性：projectRun、projectEvents、projectRuns 同输入幂等且结构齐全', async () => {
  const workspace = await tempWorkspace()
  try {
    const storage = await ensureStorage(workspace)
    const runId = 'R-panel-pure'
    const entries = writeJournal(storage, runId, failureRunEvents(storage))
    const engine = makeEngine()
    const snapshot = await engine.status({ runId, storageDir: storage.root })
    const integrity = { state: 'verified', reasons: [] }
    const input = {
      runId,
      snapshot,
      integrity,
      entries,
      spawnedSessionIds: new Set([SESSION_A, SESSION_B]),
      storageRoot: storage.root,
      journalPath: journalFile(storage, runId),
    }
    const first = projectRun(input)
    const second = projectRun(input)
    assert.equal(JSON.stringify(first), JSON.stringify(second), 'projectRun 必须确定性')
    for (const key of [
      'runId',
      'status',
      'failedNodeId',
      'errorCode',
      'nodes',
      'gates',
      'stats',
      'integrity',
      'trusted',
      'outputRedacted',
      'storageRoot',
      'journalPath',
      'lastSeq',
      'eventCount',
    ]) {
      assert.ok(key in first, `RunView 缺字段 ${key}`)
    }
    assert.equal(first.integrity.state, 'verified')
    assert.equal(first.trusted, true)

    const eventsA = projectEvents(entries, { limit: 20 })
    const eventsB = projectEvents(entries, { limit: 20 })
    assert.deepEqual(eventsA, eventsB)

    const runsA = projectRuns({ runs: [first, projectRun({ ...input, integrity: { state: 'corrupted' } })], storageRoot: storage.root, updatedAt: '2026-11-09T00:00:00.000Z' })
    assert.equal(runsA.count, 2)
    assert.equal(runsA.runs[0].runId, runId)
    assert.equal(runsA.runs[1].status, 'corrupted')
    assert.equal(runsA.updatedAt, '2026-11-09T00:00:00.000Z')

    // 不可信状态：节点没有 outputPreview（无论输入 snapshot 是否带 output）。
    const untrusted = projectRun({ ...input, integrity: { state: 'unverified' } })
    assert.equal(untrusted.trusted, false)
    assert.equal(untrusted.outputsPreview, null)
    for (const node of untrusted.nodes) assert.equal('outputPreview' in node, false)

    // panelTrust 单点规则。
    assert.equal(panelTrust({ state: 'verified' }).trusted, true)
    assert.equal(panelTrust({ state: 'unfinalized' }).trusted, true)
    assert.equal(panelTrust({ state: 'unverified', degraded: true }).trusted, true)
    assert.equal(panelTrust({ state: 'unverified' }).trusted, false)
    assert.equal(panelTrust({ state: 'unverified-tail' }).trusted, false)
    assert.equal(panelTrust({ state: 'stale' }).trusted, false)

    // 其它纯函数守卫。
    assert.equal(isValidRunId('R-ok_1.2'), true)
    assert.equal(isValidRunId('../evil'), false)
    assert.equal(isValidSessionId(SESSION_A), true)
    assert.equal(isValidSessionId('child-1'), false)
    assert.equal(previewValue(undefined), null)
    assert.equal(previewValue({ a: 1 }), '{"a":1}')
  } finally {
    fs.rmSync(workspace, { recursive: true, force: true })
  }
})

test('[T12] resolvePanelStorage：config.storageDir > env > <hostCwd>/.dsh-flow；无 cwd 无配置 fail-closed', async () => {
  const workspace = await tempWorkspace('m1-panel-ws-')
  const configured = await tempWorkspace('m1-panel-cfg-')
  try {
    const byDefault = resolvePanelStorage({ config: {}, hostCwd: workspace, env: NO_ENV })
    assert.equal(byDefault.ok, true, JSON.stringify(byDefault))
    assert.equal(byDefault.root, path.join(workspace, '.dsh-flow'))
    assert.equal(byDefault.source, 'default')

    const byConfig = resolvePanelStorage({ config: { storageDir: configured }, hostCwd: workspace, env: NO_ENV })
    assert.equal(byConfig.ok, true)
    assert.equal(byConfig.source, 'config')
    assert.equal(byConfig.root, path.resolve(configured))

    const byEnv = resolvePanelStorage({ config: {}, hostCwd: workspace, env: { DSH_FLOW_ENGINE_DIR: configured } })
    assert.equal(byEnv.ok, true)
    assert.equal(byEnv.source, 'env')

    const unavailable = resolvePanelStorage({ config: {}, hostCwd: null, env: NO_ENV })
    assert.equal(unavailable.ok, false)
    assert.equal(unavailable.error.code, 'E_STORAGE_ROOT_UNAVAILABLE')
  } finally {
    fs.rmSync(workspace, { recursive: true, force: true })
    fs.rmSync(configured, { recursive: true, force: true })
  }
})

// ===================== ③ A65 client bundle 静态检查 =====================

const LIVE_THEME_TOKENS = Object.freeze([
  '--dsw-alias-bg-base',
  '--dsw-alias-bg-layer-1',
  '--dsw-alias-bg-layer-2',
  '--dsw-alias-bg-overlay',
  '--dsw-alias-border-l1',
  '--dsw-alias-border-l2',
  '--dsw-alias-brand-primary',
  '--dsw-alias-label-primary',
  '--dsw-alias-label-secondary',
  '--dsw-alias-state-error-primary',
  '--dsw-alias-state-idle-primary',
  '--dsw-alias-state-success-primary',
  '--dsw-alias-state-warn-primary',
  '--dsw-specific-sidebar-fill',
])

function readClientSource() {
  return fs.readFileSync(path.join(TEST_DIR, '..', 'client.js'), 'utf8')
}

test('[A65] client.js 存在：零构建 __ModuleLoader__ factory + exports.inject/apply（无 ESM export）', () => {
  const source = readClientSource()
  assert.ok(source.length > 500, 'client.js 必须有实质内容')
  assert.match(source, /window\.__ModuleLoader__\.load\(\{/)
  assert.match(source, /id:\s*'@local\/dsh-flow-engine'/)
  assert.match(source, /factory\s*:\s*(function\s*\(|\(|\(require\))/)
  assert.match(source, /module\.exports/)
  assert.match(source, /exports\.inject\s*=\s*\['slots'\]/)
  assert.match(source, /exports\.apply\s*=\s*function/)
  assert.equal(/^\s*export\s/m.test(source), false, '零构建 bundle 不得使用 ESM export')
  assert.equal(/\bimport\s+.*from\s+/.test(source), false, '不得 import 任何模块（含 Harness Client 包）')
  assert.doesNotThrow(() => new Function(source), 'client.js 必须是可解析的纯 JS')
})

test('[A65] client.js 注册两 slot（composer.dock 入口 + shell.overlay 面板，含 id/order）', () => {
  const source = readClientSource()
  assert.match(source, /conversation\.composer\.dock/)
  assert.match(source, /shell\.overlay/)
  assert.match(source, /slots\.inject\(/)
  assert.match(source, /slots\.register\(/)
  assert.match(source, /id:\s*'flow-runs'/)
  assert.match(source, /id:\s*'flow-runs-panel'/)
  assert.match(source, /order:\s*5\b/)
  assert.match(source, /order:\s*50\b/)
  assert.match(source, /name:\s*'conversation\.composer\.dock'/)
  assert.match(source, /name:\s*'shell\.overlay'/)
  assert.match(source, /ErrorBoundary/, '组件自兜错（slot 抛错会 blank）')
})

test('[A65] client.js 无危险渲染/无 DOM 越权/无动态执行', () => {
  const source = readClientSource()
  for (const forbidden of [
    /dangerouslySetInnerHTML/,
    /\binnerHTML\b/,
    /insertAdjacentHTML/,
    /\bouterHTML\b/,
    /document\.body/,
    /document\.head/,
    /\beval\s*\(/,
    /\bnew\s+Function\b/,
    /createElement\(\s*['"]script/,
  ]) {
    assert.equal(forbidden.test(source), false, `client.js 不得包含 ${forbidden}`)
  }
})

test('[A65] client.js 只读：仅 GET 取数、无 flow_run/flow_resume 调用、无 Session 事件写调用', () => {
  const source = readClientSource()
  assert.match(source, /method:\s*'GET'|credentials:\s*'same-origin'/, '取数必须同源 GET')
  // M1.1（D19）契约变更（Lead 批准；evidence/m1/M1.1/00-DESIGN.md §7-4）：
  // 面板从「只读」升级为「只读 + **唯一人工决策写入口**」——只允许一处 POST（/flow-panel/gates/<gateId>/decide，
  // 携带 CSRF 头、credentials same-origin）；PUT/DELETE/PATCH 与任何 flow_* 工具调用仍禁止。
  assert.equal(/method:\s*['"](?:PUT|DELETE|PATCH)/i.test(source), false, 'client.js 不得出现 PUT/DELETE/PATCH')
  const postSites = source.match(/method:\s*['"]POST['"]/g) ?? []
  assert.equal(postSites.length, 1, `唯一写请求只允许 1 处 decide POST（实际 ${postSites.length} 处）`)
  assert.match(source, /\/flow-panel\/gates\//, 'POST 目标必须是 /flow-panel/gates/<gateId>/decide')
  assert.match(source, /x-flow-pui-csrf/i, 'decide POST 必须携带 CSRF 头（防模型直连自批，D19 安全负例）')
  for (const forbidden of [
    /\bflow_run\b/,
    /\bflow_resume\b/,
    /\bflow_cancel\b/,
    /appendPluginRecord/,
    /session\.append/,
    /\bJournalWriter\b/,
    /\bbuildEntry\b/,
    /dispatchEvent/,
  ]) {
    assert.equal(forbidden.test(source), false, `client.js 不得包含 ${forbidden}`)
  }
  assert.match(source, /只读/)
  assert.match(source, /setInterval\(/)
  assert.match(source, /clearInterval\(/)
  assert.match(source, /AbortController/)
  assert.match(source, /1500/, '轮询 1.5s（ADR-013 §6）')
})

test('[A65] client.js 样式只用 live 14 个主题 token（不自造 --dsw-*）', () => {
  const source = readClientSource()
  const used = new Set(source.match(/--dsw-[a-z0-9-]+/g) ?? [])
  assert.ok(used.size > 0, 'client.js 必须使用主题 token')
  for (const token of used) {
    assert.ok(LIVE_THEME_TOKENS.includes(token), `未登记的自造/过期 token：${token}`)
  }
})

test('[A65] package.json client 契约：dsh.client/exports["./client"]/files；无构建步骤/无新依赖', () => {
  const pkg = JSON.parse(fs.readFileSync(path.join(TEST_DIR, '..', 'package.json'), 'utf8'))
  assert.deepEqual(pkg.dsh.client, { platform: 'web', immediately: true, inject: [] })
  assert.equal(pkg.dsh.bundle.patch, './cordis.patch.yml', 'bundle patch 不得被改动')
  assert.equal(pkg.exports['./client'], './client.js')
  assert.equal(pkg.exports['.'], './index.js')
  assert.ok(Array.isArray(pkg.files) && pkg.files.includes('client.js'), 'files 必须包含 client.js')
  assert.ok(pkg.files.includes('index.js'))
  assert.equal(pkg.dependencies, undefined, 'T12 不得引入依赖')
  assert.equal(pkg.devDependencies, undefined)
  assert.equal(pkg.scripts, undefined, 'T12 不得引入构建步骤')
})

// ===================== ④ A64 只读 HTTP 路由（fake webServer） =====================

/** A64 夹具：apply 的假 ctx（必需服务齐 + 可选 webServer/storageDomain）。 */
function makeApplyCtx({ workspace, webServer, storageDomain, panelConfig = {} } = {}) {
  const tools = new Map()
  const logs = []
  const routes = []
  const ctx = {
    tools: {
      register(definition) {
        tools.set(definition.name, definition)
        return () => tools.delete(definition.name)
      },
    },
    subagents: {
      list: () => ['spawn'],
      getProvider: (name) => (name === 'spawn' ? { name: 'spawn' } : undefined),
      startActivation: async () => ({ childId: 'child-panel', result: Promise.resolve({ output: '{}' }), dispose: async () => {} }),
    },
    agents: { get: () => undefined },
    sessionQuery: { readSession: async () => ({}) },
    get: () => undefined,
    effect: (fn) => fn(),
    logger: {
      info(message) {
        logs.push(String(message))
      },
      warn(message) {
        logs.push(String(message))
      },
    },
    workingDirectory: { get: () => workspace, defaultDirectory: workspace },
    inject: (dependencies, callback) => {
      if (Array.isArray(dependencies) && dependencies.includes('webServer') && webServer !== undefined) {
        callback({ webServer, effect: (fn) => fn() })
      }
      return () => {}
    },
    ...(webServer !== undefined ? { webServer } : {}),
    ...(storageDomain !== undefined ? { storageDomain } : {}),
  }
  apply(ctx, { engine: 'flow-core', nodeTimeoutMs: 5000, ...panelConfig })
  return { tools, logs, routes, ctx }
}

function makeFakeWebServer(routes, options = {}) {
  return {
    register(route) {
      if (options.throwOnRegister === true) throw new Error('E_TEST_REGISTER_FAILED: simulated webServer.register failure')
      routes.push(route)
      return () => {
        routes.length = 0
      }
    },
  }
}

function makeHttpReq({ method = 'GET', url = '/flow-panel/runs', host = '127.0.0.1:44134', origin, secFetchSite, omitHost = false } = {}) {
  const headers = {}
  if (omitHost !== true && host !== null) headers.host = host
  if (origin !== undefined) headers.origin = origin
  if (secFetchSite !== undefined) headers['sec-fetch-site'] = secFetchSite
  return { method, url, headers }
}

function makeHttpRes() {
  const record = { statusCode: null, headers: {}, body: '', ended: false }
  const res = {
    statusCode: 200,
    setHeader(key, value) {
      record.headers[String(key).toLowerCase()] = value
    },
    end(body) {
      record.statusCode = res.statusCode
      record.body = body === undefined ? '' : String(body)
      record.ended = true
    },
  }
  return { res, record }
}

async function callPanelRoute(handler, reqOptions) {
  const { res, record } = makeHttpRes()
  await handler(makeHttpReq(reqOptions), res)
  let json = null
  try {
    json = record.body === '' ? null : JSON.parse(record.body)
  } catch {
    json = null
  }
  return { statusCode: record.statusCode, headers: record.headers, body: record.body, json }
}

/** 预置 anchors 表的假 storageDomain（模拟 ADR-018 anchored 模式）。 */
function makeStorageDomainWithAnchors(records) {
  const tables = new Map([
    ['anchors', new Map(records.map((record) => [record.runId, JSON.parse(JSON.stringify(record))]))],
  ])
  return {
    tables,
    async open(spec) {
      for (const name of Object.keys(spec?.tables ?? {})) if (!tables.has(name)) tables.set(name, new Map())
      return {
        table(name) {
          if (!tables.has(name)) tables.set(name, new Map())
          const map = tables.get(name)
          return {
            get: (key) => (map.has(key) ? JSON.parse(JSON.stringify(map.get(key))) : undefined),
            put: async (key, value) => {
              map.set(key, JSON.parse(JSON.stringify(value)))
            },
          }
        },
        close: async () => {},
      }
    },
  }
}

function anchorRecordFromEntries(rootRealpath, entries) {
  const created = entries.find((entry) => entry.event === JOURNAL_EVENT.RUN_CREATED)
  const last = entries[entries.length - 1]
  const ended = [...entries].reverse().find((entry) => entry.event === JOURNAL_EVENT.RUN_ENDED)
  return {
    runId: created.run,
    anchorRef: `flow_anchor:${created.run}`,
    state: 'finalized',
    rootRealpath,
    runCwd: created.payload.storage.runCwd,
    flowHash: created.payload.flowHash,
    permTier: null,
    callerOrigin: null,
    lastSeq: last.seq,
    lastHash: last.hash,
    status: ended?.payload?.status ?? 'unknown',
    createdAt: Date.now(),
    updatedAt: Date.now(),
  }
}

test('[A64] 3 条只读 GET 形状：/runs、/runs/:runId、/runs/:runId/events（JSON/no-store/无 ACAO）', async () => {
  const workspace = await tempWorkspace('m1-panel-route-')
  try {
    const storage = await ensureStorage(workspace)
    const runId = 'R-route-shape'
    writeJournal(storage, runId, failureRunEvents(storage))
    const routes = []
    const fakeWebServer = makeFakeWebServer(routes)
    const { tools, logs } = makeApplyCtx({ workspace, webServer: fakeWebServer })
    assert.equal(routes.length, 1, '只注册 1 条 prefix 路由')
    assert.equal(routes[0].kind, 'prefix')
    assert.equal(routes[0].path, '/flow-panel')
    // M1/T12-fix（2026-11-11 真机 R-m1-07 发现）：真实 host（@deepseek-ai/dsh-host-webserver
    // WebServer#match）的前缀匹配是 `pathname === prefix || pathname.startsWith(prefix + '/')`。
    // 若把 `kind:'prefix'` 的注册 path 写成带尾斜杠的 `/flow-panel/`，只有 `/flow-panel/` 本身
    // 能命中，`/flow-panel/runs...` 全部落到 SPA fallback → 真机 404；离线 mock 不模拟该语义。
    const hostPrefixMatches = (prefix, pathname) => pathname === prefix || pathname.startsWith(`${prefix}/`)
    assert.equal(hostPrefixMatches(routes[0].path, '/flow-panel/runs'), true, '真实 host 前缀须命中列表路由')
    assert.equal(hostPrefixMatches(routes[0].path, `/flow-panel/runs/${runId}`), true, '真实 host 前缀须命中详情路由')
    assert.equal(hostPrefixMatches(routes[0].path, `/flow-panel/runs/${runId}/events`), true, '真实 host 前缀须命中事件路由')
    assert.equal(hostPrefixMatches('/flow-panel/', '/flow-panel/runs'), false, '尾斜杠前缀在真实 host 下不命中子路径（回归锚）')
    assert.equal(typeof routes[0].handler, 'function')
    assert.ok(tools.has('flow_run') && tools.has('flow_status') && tools.has('flow_resume') && tools.has('flow_list'), '工具面不受面板影响')

    const list = await callPanelRoute(routes[0].handler, { url: '/flow-panel/runs?limit=20' })
    assert.equal(list.statusCode, 200, list.body)
    assert.match(list.headers['content-type'], /application\/json/)
    assert.equal(list.headers['cache-control'], 'no-store')
    assert.equal('access-control-allow-origin' in list.headers, false, '绝不发送 ACAO（尤其不得 *）')
    assert.ok(Array.isArray(list.json.runs))
    assert.equal(list.json.count, 1)
    assert.equal(list.json.runs[0].runId, runId)
    assert.equal(typeof list.json.storageRoot, 'string')
    assert.equal(typeof list.json.updatedAt, 'string')

    const detail = await callPanelRoute(routes[0].handler, { url: `/flow-panel/runs/${runId}` })
    assert.equal(detail.statusCode, 200, detail.body)
    assert.equal(detail.json.runId, runId)
    assert.equal(detail.json.status, 'failed')
    assert.equal(detail.json.failedNodeId, 'b')
    assert.equal(detail.json.errorCode, 'E_NODE_FAILED')
    assert.ok(Array.isArray(detail.json.nodes) && detail.json.nodes.length === 2)
    assert.ok(detail.json.integrity && typeof detail.json.integrity.state === 'string')

    const events = await callPanelRoute(routes[0].handler, { url: `/flow-panel/runs/${runId}/events?since=0&limit=200` })
    assert.equal(events.statusCode, 200, events.body)
    assert.ok(Array.isArray(events.json.events) && events.json.events.length > 0)
    assert.equal(typeof events.json.lastSeq, 'number')
    assert.ok(events.json.events.every((event) => typeof event.type === 'string'))
    assert.ok(logs.some((line) => line.includes('只读路由已注册')))
  } finally {
    fs.rmSync(workspace, { recursive: true, force: true })
  }
})

test('[A64] 无写方法：POST/PUT/DELETE/PATCH/HEAD → 405 + Allow: GET（含详情路径）', async () => {
  const workspace = await tempWorkspace('m1-panel-route-')
  try {
    const storage = await ensureStorage(workspace)
    const runId = 'R-route-method'
    writeJournal(storage, runId, failureRunEvents(storage))
    const routes = []
    const { } = makeApplyCtx({ workspace, webServer: makeFakeWebServer(routes) })
    const handler = routes[0].handler
    for (const method of ['POST', 'PUT', 'DELETE', 'PATCH', 'HEAD', 'OPTIONS']) {
      for (const url of ['/flow-panel/runs', `/flow-panel/runs/${runId}`, `/flow-panel/runs/${runId}/events`]) {
        const result = await callPanelRoute(handler, { method, url })
        assert.equal(result.statusCode, 405, `${method} ${url} → ${result.body}`)
        assert.equal(result.headers.allow, 'GET')
        assert.equal(result.json.error.code, 'E_METHOD_NOT_ALLOWED')
      }
    }
  } finally {
    fs.rmSync(workspace, { recursive: true, force: true })
  }
})

test('[A64] runId B1 白名单：穿越/超长/非法编码/多段路径 → 4xx（不触达存储读）', async () => {
  const workspace = await tempWorkspace('m1-panel-route-')
  try {
    await ensureStorage(workspace)
    const routes = []
    makeApplyCtx({ workspace, webServer: makeFakeWebServer(routes) })
    const handler = routes[0].handler
    const cases = [
      ['/flow-panel/runs/..%2F..%2Fetc%2Fpasswd', 400],
      ['/flow-panel/runs/%2E%2E%2F%2E%2E', 400],
      [`/flow-panel/runs/${'a'.repeat(65)}`, 400],
      ['/flow-panel/runs/%E0%A4%A', 400],
      ['/flow-panel/runs/R-ok/events/extra', 400],
      ['/flow-panel/runs/R-ok/events', 400], // 合法形状但 run 不存在 → 404（不是 4xx 白名单错）
      ['/flow-panel/nope', 404],
      ['/flow-panel/', 404],
    ]
    for (const [url, expected] of cases) {
      const result = await callPanelRoute(handler, { url })
      const expectedStatus = url === '/flow-panel/runs/R-ok/events' ? 404 : expected
      assert.equal(result.statusCode, expectedStatus, `${url} → ${result.statusCode} ${result.body}`)
      assert.ok(result.json && result.json.error && typeof result.json.error.code === 'string', `${url} 必须有结构化错误`)
    }
  } finally {
    fs.rmSync(workspace, { recursive: true, force: true })
  }
})

test('[A64] Host allowlist（DNS rebinding）：evil/allowlist 后缀 → 403；localhost/127.0.0.1/[::1]/空 Host → 200', async () => {
  const workspace = await tempWorkspace('m1-panel-route-')
  try {
    const storage = await ensureStorage(workspace)
    writeJournal(storage, 'R-route-host', failureRunEvents(storage))
    const routes = []
    makeApplyCtx({ workspace, webServer: makeFakeWebServer(routes) })
    const handler = routes[0].handler
    const denied = ['evil.example.com', '127.0.0.1.evil.example', 'localhost.evil.example', 'example.com:44134']
    for (const host of denied) {
      const result = await callPanelRoute(handler, { url: '/flow-panel/runs', host })
      assert.equal(result.statusCode, 403, `Host=${host} → ${result.body}`)
      assert.equal(result.json.error.code, 'E_FORBIDDEN')
    }
    for (const host of ['localhost', 'localhost:44134', '127.0.0.1', '127.0.0.1:44134', '[::1]', '[::1]:44134']) {
      const result = await callPanelRoute(handler, { url: '/flow-panel/runs', host })
      assert.equal(result.statusCode, 200, `Host=${host} → ${result.body}`)
    }
    const emptyHost = await callPanelRoute(handler, { url: '/flow-panel/runs', omitHost: true })
    assert.equal(emptyHost.statusCode, 200, '空 Host 容忍（回环监听 + 同源校验兜底）')
  } finally {
    fs.rmSync(workspace, { recursive: true, force: true })
  }
})

test('[A64] 同源 Origin / Sec-Fetch-Site：跨源 → 403；127.0.0.1/dsh-app://app/same-origin → 200', async () => {
  const workspace = await tempWorkspace('m1-panel-route-')
  try {
    const storage = await ensureStorage(workspace)
    writeJournal(storage, 'R-route-origin', failureRunEvents(storage))
    const routes = []
    makeApplyCtx({ workspace, webServer: makeFakeWebServer(routes) })
    const handler = routes[0].handler
    for (const origin of ['http://evil.example.com', 'https://attacker.test', 'null']) {
      const result = await callPanelRoute(handler, { url: '/flow-panel/runs', origin })
      assert.equal(result.statusCode, 403, `Origin=${origin} → ${result.body}`)
      assert.equal(result.json.error.code, 'E_FORBIDDEN')
    }
    for (const origin of ['http://127.0.0.1:44134', 'http://localhost:44134', 'dsh-app://app']) {
      const result = await callPanelRoute(handler, { url: '/flow-panel/runs', origin })
      assert.equal(result.statusCode, 200, `Origin=${origin} → ${result.body}`)
    }
    const crossSite = await callPanelRoute(handler, { url: '/flow-panel/runs', secFetchSite: 'cross-site' })
    assert.equal(crossSite.statusCode, 403)
    assert.equal(crossSite.json.error.code, 'E_FORBIDDEN')
    const sameOrigin = await callPanelRoute(handler, { url: '/flow-panel/runs', secFetchSite: 'same-origin' })
    assert.equal(sameOrigin.statusCode, 200)
  } finally {
    fs.rmSync(workspace, { recursive: true, force: true })
  }
})

test('[A64] 查询参数钳制与未知路径：limit 上限、since 负数归零、未知路径 404', async () => {
  const workspace = await tempWorkspace('m1-panel-route-')
  try {
    const storage = await ensureStorage(workspace)
    writeJournal(storage, 'R-route-q1', failureRunEvents(storage))
    const routes = []
    makeApplyCtx({ workspace, webServer: makeFakeWebServer(routes) })
    const handler = routes[0].handler

    const limited = await callPanelRoute(handler, { url: '/flow-panel/runs?limit=1' })
    assert.equal(limited.statusCode, 200)
    assert.equal(limited.json.runs.length, 1)

    const hugeLimit = await callPanelRoute(handler, { url: '/flow-panel/runs?limit=999999' })
    assert.equal(hugeLimit.statusCode, 200)
    assert.ok(hugeLimit.json.runs.length <= 200)

    const badLimit = await callPanelRoute(handler, { url: '/flow-panel/runs?limit=abc' })
    assert.equal(badLimit.statusCode, 200)

    const negativeSince = await callPanelRoute(handler, { url: '/flow-panel/runs/R-route-q1/events?since=-99' })
    assert.equal(negativeSince.statusCode, 200)
    assert.ok(Array.isArray(negativeSince.json.events))
  } finally {
    fs.rmSync(workspace, { recursive: true, force: true })
  }
})

test('[A64] corrupted run 经路由：200 + 错误态视图（nodes=[]、无 output、事件隐藏）；verified run 正常', async () => {
  const workspace = await tempWorkspace('m1-panel-route-')
  try {
    const storage = await ensureStorage(workspace)
    const verifiedRunId = 'R-route-verified'
    const verifiedEntries = writeJournal(storage, verifiedRunId, failureRunEvents(storage))
    const forgedRunId = 'R-route-forged'
    const forgedEntries = writeJournal(storage, forgedRunId, failureRunEvents(storage))
    forgeJournal(journalFile(storage, forgedRunId))
    const domain = makeStorageDomainWithAnchors([
      anchorRecordFromEntries(storage.rootRealpath, verifiedEntries),
      anchorRecordFromEntries(storage.rootRealpath, forgedEntries),
    ])
    const routes = []
    makeApplyCtx({ workspace, webServer: makeFakeWebServer(routes), storageDomain: domain })
    const handler = routes[0].handler

    const verified = await callPanelRoute(handler, { url: `/flow-panel/runs/${verifiedRunId}` })
    assert.equal(verified.statusCode, 200, verified.body)
    assert.equal(verified.json.status, 'failed')
    assert.equal(verified.json.integrity.state, 'verified')
    assert.equal(verified.json.trusted, true)
    assert.equal(verified.json.failedNodeId, 'b')

    const forged = await callPanelRoute(handler, { url: `/flow-panel/runs/${forgedRunId}` })
    assert.equal(forged.statusCode, 200, forged.body)
    assert.equal(forged.json.status, 'corrupted')
    assert.equal(forged.json.integrity.state, 'corrupted')
    assert.deepEqual(forged.json.nodes, [])
    assert.equal(forged.json.outputsPreview, null)
    assert.equal(JSON.stringify(forged.json).includes('FORGED_OUTPUT'), false, '绝不渲染伪造 output')

    const forgedEvents = await callPanelRoute(handler, { url: `/flow-panel/runs/${forgedRunId}/events` })
    assert.equal(forgedEvents.statusCode, 200)
    assert.equal(forgedEvents.json.redacted, true)
    assert.deepEqual(forgedEvents.json.events, [])
    assert.equal(forgedEvents.json.lastSeq, null)

    const list = await callPanelRoute(handler, { url: '/flow-panel/runs' })
    assert.equal(list.statusCode, 200)
    const byId = new Map(list.json.runs.map((run) => [run.runId, run]))
    assert.equal(byId.get(verifiedRunId).status, 'failed')
    assert.equal(byId.get(forgedRunId).status, 'corrupted')
  } finally {
    fs.rmSync(workspace, { recursive: true, force: true })
  }
})

test('[A64] 注册失败降级：webServer.register 抛错 → apply 不抛、工具面完整、日志 E_PANEL_ROUTE_FAILED', async () => {
  const workspace = await tempWorkspace('m1-panel-route-')
  try {
    const storage = await ensureStorage(workspace)
    writeJournal(storage, 'R-route-regfail', failureRunEvents(storage))
    const routes = []
    const webServer = makeFakeWebServer(routes, { throwOnRegister: true })
    let result
    assert.doesNotThrow(() => {
      result = makeApplyCtx({ workspace, webServer })
    })
    assert.equal(result.tools.size, 5, '工具面必须完整')
    assert.equal(routes.length, 0)
    assert.ok(
      result.logs.some((line) => line.includes('E_PANEL_ROUTE_FAILED')),
      `日志必须含 E_PANEL_ROUTE_FAILED：${result.logs.join(' | ')}`,
    )
  } finally {
    fs.rmSync(workspace, { recursive: true, force: true })
  }
})

test('[A64] 无 webServer / panelEnabled=false：面板降级不注册路由，工具面不受影响', async () => {
  const workspace = await tempWorkspace('m1-panel-route-')
  try {
    await ensureStorage(workspace)

    const noServer = makeApplyCtx({ workspace })
    assert.equal(noServer.tools.size, 5)
    assert.ok(noServer.logs.some((line) => line.includes('webServer')), `应有降级日志：${noServer.logs.join(' | ')}`)

    const routes = []
    const disabled = makeApplyCtx({
      workspace,
      webServer: makeFakeWebServer(routes),
      panelConfig: { panelEnabled: false },
    })
    assert.equal(disabled.tools.size, 5)
    assert.equal(routes.length, 0, 'panelEnabled=false 时一条路由都不注册')
    assert.ok(disabled.logs.some((line) => line.includes('panelEnabled=false')))
  } finally {
    fs.rmSync(workspace, { recursive: true, force: true })
  }
})

