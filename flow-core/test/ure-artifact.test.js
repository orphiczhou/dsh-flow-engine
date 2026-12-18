/**
 * URE/T-U04（K-6）：artifact 引用 + 读授权（artifact 侧）—— U-07 / U-19 / AI-17 / AI-19。
 *
 * 口径（冻结件）：
 *   - `16` §2 U-R07 / U-R07a（大结果落盘 + 引用；路径由引擎按 runId/path 派生，读取须归属校验）、
 *     UB-14（artifact / 存储 / 读取路径不得由节点自选；拒绝 = 路径逃逸，沿用 HB-3）；
 *   - `18` §4（阈值 T 可配置不写死；账本记引用；下游按引用读取；读拒绝码 E_PATH_ESCAPE）；
 *   - `17` AC-FR-U05-1..3（artifact/written 字段；路径引擎派生；会话只能读自己 path 前缀下的 artifact）；
 *   - `20` AI-17（取消锚点后的 artifact/written 约束）/ AI-19（declaredPath / resolvedPath 双入账；
 *     越界读 = E_PATH_ESCAPE、越界写 = E_PATH_OUT_OF_SCOPE，均记 tool/rejected）。
 *
 * engineFace 隔离（docs/19 §4 抬头）：以上新语义只对 `dag` 面生效；`flow` 面（缺省）保持 M1 行为。
 */
import test from 'node:test'
import assert from 'node:assert/strict'
// URE/T-U31：dag 面每条事件带通用审计字段（planId / attempt / actor / deadline）——整份 payload 相等断言改经该助手
// （审计字段校验形状与缺省值，业务键仍逐一相等）。
import { assertPayloadWithAudit } from './ure-audit-helpers.mjs'

import { FlowEngine, JOURNAL_EVENT, createMemoryJournal, validateFlowDefinition, verifyJournal } from '../index.js'
import { DEFAULT_ARTIFACT_THRESHOLD_BYTES } from '../src/engine.js'
import { FakeSessionExecutor } from '../src/executors.js'
import { VirtualClock } from '../src/clock.js'
import { isFlowError } from '../src/errors.js'
import { validateLedgerPathOrder } from '../src/journal.js'
import { decideArtifactRead, deriveArtifactPath, isSameOrAncestorPath, isSafeRelativeArtifactPath } from '../src/scope.js'
import { canonicalJson, sha256Hex } from '../src/util.js'
import { Deferred, entriesOf, flowDef, sessionNode } from './m1-helpers.mjs'

/** 每条用例带超时：等待类断言在实现被破坏时变红，而不是挂死（mutation 纪律）。 */
const t = (name, fn) => test(name, { timeout: 60_000 }, fn)

// ===================== 构造器 =====================

/** 序列化后恰为 targetBytes 字节的节点输出（`{"payload":"xxx…"}`）。 */
function bigOutput(targetBytes) {
  const overhead = Buffer.byteLength(JSON.stringify({ payload: '' }), 'utf8')
  return { payload: 'x'.repeat(Math.max(0, targetBytes - overhead)) }
}

/**
 * 内存 artifactStore（契约：`write(info) → { resolvedPath, storageRoot? }`、`read(ref) → 文本 | 字节 | null`）。
 * `relative` = 回执只给相对声明路径（恰为 declaredPath 也合法）；`asBytes` = 读回 Uint8Array（覆盖字节解码分支）。
 */
function memoryStore({ root = 'D:\\store\\root', relative = false, asBytes = false } = {}) {
  const files = new Map()
  const store = {
    root,
    files,
    writes: [],
    reads: [],
    async write(info) {
      store.writes.push(info)
      const resolvedPath = relative ? info.declaredPath : `${root}\\${info.declaredPath.replace(/\//g, '\\')}`
      files.set(resolvedPath, info.data)
      return { resolvedPath, storageRoot: root }
    },
    async read(ref) {
      store.reads.push(ref)
      if (!files.has(ref.resolvedPath)) return null
      const text = files.get(ref.resolvedPath)
      return asBytes ? new TextEncoder().encode(text) : text
    },
  }
  return store
}

function makeHarness(def, executor, runId, engineOptions = {}) {
  const { flow, graph } = validateFlowDefinition(def)
  const clock = new VirtualClock(0)
  const engine = new FlowEngine({ executors: { default: executor, session: executor }, clock, ...engineOptions })
  const journal = createMemoryJournal({ runId, recordVersion: 2 })
  return { engine, clock, journal, compiled: { flow, graph, rawDsl: def }, runId }
}

/** start → big（大输出）→ [g 人工门] → [tail] → end。 */
function bigFlow({ id = 'ure-artifact-big', gate = false, withTail = false } = {}) {
  const nodes = [{ id: 'start', type: 'start' }, sessionNode('big')]
  const edges = [{ from: 'start', to: 'big' }]
  let prev = 'big'
  if (gate) {
    nodes.push({ id: 'g', type: 'human_gate', title: 'g', config: { prompt: '是否批准？', timeoutMs: 3_600_000 } })
    edges.push({ from: prev, to: 'g' })
    prev = 'g'
  }
  if (withTail) {
    nodes.push(sessionNode('tail'))
    edges.push({ from: prev, to: 'tail' })
    prev = 'tail'
  }
  nodes.push({ id: 'end', type: 'end' })
  edges.push({ from: prev, to: 'end' })
  return flowDef({ id, nodes, edges })
}

function pendingApprovalPort(pendingRef) {
  const issued = new Map()
  return {
    available: () => true,
    async request() {
      return { kind: 'pending', ref: pendingRef }
    },
    mint(ref, value) {
      issued.set(ref, value)
    },
    verifyRef({ ref }) {
      const found = issued.get(ref)
      return found ? { valid: true, source: found.source, decision: found.decision } : { valid: false, reason: 'unknown approvalRef' }
    },
  }
}

/** 读探针：每次 readArtifact 的结果（成功摘要 / 错误码 + details）。 */
function readProbe(engine, runId) {
  const outcomes = []
  const attemptRead = async (ref, callerPath) => {
    try {
      const got = await engine.readArtifact(runId, ref, { callerPath })
      outcomes.push({ ok: true, artifactId: got.artifactId, sha256: got.sha256, bytes: got.bytes, nodeId: got.nodeId, nodeAttempt: got.nodeAttempt, value: got.value })
    } catch (err) {
      outcomes.push({ ok: false, code: err.code, details: err.details })
    }
  }
  return { outcomes, attemptRead }
}

const attemptOf = (records, nodeId) =>
  entriesOf(records, JOURNAL_EVENT.NODE_START).find((entry) => entry.payload?.nodeId === nodeId)?.payload?.attempt

const runOptions = (harness, extra = {}) => ({ runId: harness.runId, journal: harness.journal, engineFace: 'dag', ...extra })

// ===================== U-07：超阈值输出 → artifact + 引用 =====================

t('[U-07] dag 面：超阈值输出落盘为 artifact——账本记引用（双路径 + sha256），节点输出置换为「引用 + 摘要」', async () => {
  const store = memoryStore()
  const output = bigOutput(40_000)
  const executor = new FakeSessionExecutor({ behaviors: { big: { kind: 'ok', output } } })
  const harness = makeHarness(bigFlow(), executor, 'R-U04-1', { artifactStore: store })
  const result = await harness.engine.run(harness.compiled, runOptions(harness))
  const records = harness.journal.snapshot()

  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(store.writes.length, 1, '恰写一次')
  const write = store.writes[0]
  const attempt = attemptOf(records, 'big')
  assert.ok(Number.isInteger(attempt) && attempt >= 1, `node/start 须带 attempt（实得 ${String(attempt)}）`)
  assert.equal(write.declaredPath, `artifacts/R-U04-1/big.${attempt}.json`, '路径只由引擎派生：artifacts/<runId>/[计划路径/]<nodeId>.<attempt>.json')
  assert.equal(write.runId, 'R-U04-1')
  assert.equal(write.path, '/')
  assert.equal(write.nodeId, 'big')
  assert.equal(write.attempt, attempt)
  const serialized = JSON.stringify(output)
  assert.equal(write.data, serialized)
  assert.equal(write.bytes, Buffer.byteLength(serialized, 'utf8'))
  assert.equal(write.sha256, sha256Hex(serialized))
  assert.equal(
    write.artifactId,
    `art1-${sha256Hex(canonicalJson({ runId: 'R-U04-1', nodeId: 'big', attempt, declaredPath: write.declaredPath })).slice('sha256:'.length, 'sha256:'.length + 32)}`,
    'artifactId = 引擎按 (runId, nodeId, attempt, declaredPath) 派生的 opaque id',
  )

  const written = entriesOf(records, JOURNAL_EVENT.ARTIFACT_WRITTEN)
  assert.equal(written.length, 1)
  assertPayloadWithAudit(
    written[0].payload,
    {
      path: '/',
      declaredPath: write.declaredPath,
      resolvedPath: `D:\\store\\root\\artifacts\\R-U04-1\\big.${attempt}.json`,
      sha256: write.sha256,
      bytes: write.bytes,
      storageRoot: 'D:\\store\\root',
      artifactId: write.artifactId,
      producerPath: '/',
      producerSessionId: `fake-session:R-U04-1:big:${attempt}`,
      nodeId: 'big',
      nodeAttempt: attempt,
    },
    'artifact/written 字段（AI-19 双路径入账；不记内容）',
  )
  // URE/T-U31：通用审计字段 attempt = order.attempt（路径序 attempt 规则已改按「path + 节点归属」判，顶层 attempt 与 nodeAttempt 不再冲突）。
  assert.equal(written[0].payload.attempt, attempt, '顶层 attempt = 节点 attempt（URE 通用审计字段）')
  assert.equal(written[0].order?.attempt, attempt, 'order.attempt = 节点 attempt')

  const node = result.nodes.big
  assert.equal(node.status, 'succeeded')
  assert.deepEqual(Object.keys(node.output).sort(), ['artifact', 'summary'])
  assert.deepEqual(node.output.artifact, {
    artifactId: write.artifactId,
    runId: 'R-U04-1',
    declaredPath: write.declaredPath,
    producerPath: '/',
    nodeId: 'big',
    nodeAttempt: attempt,
    sha256: write.sha256,
    bytes: write.bytes,
  })
  assert.equal(node.output.artifact.resolvedPath, undefined, '节点输出里的引用不暴露存储解析路径')
  assert.deepEqual(node.output.summary, { kind: 'object', keys: ['payload'], chars: serialized.length, head: serialized.slice(0, 200) })
  assert.equal(JSON.stringify(node.output).length < 1_000, true, '节点输出只剩引用 + 摘要（内容不再内联）')

  const pathOrder = validateLedgerPathOrder(records)
  assert.equal(pathOrder.ok, true, JSON.stringify(pathOrder.violations))
  assert.equal(verifyJournal(records).ok, true, '含 artifact/written 的账本 hash 链完好')
})

t('[U-07] 阈值 T：输出字节数恰等于 T 不落盘（判据为 >）；T 可配置；T = 0 关闭落盘', async () => {
  const inline = bigOutput(DEFAULT_ARTIFACT_THRESHOLD_BYTES)
  const exactly = memoryStore()
  const harnessEqual = makeHarness(bigFlow({ id: 'ure-artifact-equal' }), new FakeSessionExecutor({ behaviors: { big: { kind: 'ok', output: inline } } }), 'R-U04-EQ', { artifactStore: exactly })
  const equalResult = await harnessEqual.engine.run(harnessEqual.compiled, runOptions(harnessEqual))
  assert.equal(equalResult.status, 'succeeded', JSON.stringify(equalResult.error))
  assert.equal(exactly.writes.length, 0, '恰等于阈值不落盘')
  assert.equal(entriesOf(harnessEqual.journal.snapshot(), JOURNAL_EVENT.ARTIFACT_WRITTEN).length, 0)
  assert.deepEqual(equalResult.nodes.big.output, inline)

  const tuned = memoryStore()
  const small = bigOutput(200)
  const harnessTuned = makeHarness(bigFlow({ id: 'ure-artifact-tuned' }), new FakeSessionExecutor({ behaviors: { big: { kind: 'ok', output: small } } }), 'R-U04-T64', { artifactStore: tuned, artifactThresholdBytes: 64 })
  assert.equal(harnessTuned.engine.artifactThresholdBytes, 64)
  const tunedResult = await harnessTuned.engine.run(harnessTuned.compiled, runOptions(harnessTuned))
  assert.equal(tunedResult.status, 'succeeded', JSON.stringify(tunedResult.error))
  assert.equal(tuned.writes.length, 1, '阈值调低后 200 字节也落盘')
  assert.equal(tuned.writes[0].bytes, Buffer.byteLength(JSON.stringify(small), 'utf8'))

  const off = memoryStore()
  const big = bigOutput(40_000)
  const harnessOff = makeHarness(bigFlow({ id: 'ure-artifact-off' }), new FakeSessionExecutor({ behaviors: { big: { kind: 'ok', output: big } } }), 'R-U04-OFF', { artifactStore: off, artifactThresholdBytes: 0 })
  const offResult = await harnessOff.engine.run(harnessOff.compiled, runOptions(harnessOff))
  assert.equal(offResult.status, 'succeeded', JSON.stringify(offResult.error))
  assert.equal(off.writes.length, 0, 'T = 0 关闭')
  assert.deepEqual(offResult.nodes.big.output, big, '关闭后输出保持内联')
})

t('[U-07] 同计划两个大输出节点同一 attempt 互不覆盖；存储回执只给相对声明路径也合法', async () => {
  const store = memoryStore({ relative: true })
  const left = bigOutput(33_000)
  const right = { rows: Array.from({ length: 2_000 }, (_, index) => ({ id: index, name: `row-${index}` })) }
  const executor = new FakeSessionExecutor({ behaviors: { big: { kind: 'ok', output: left }, tail: { kind: 'ok', output: right } } })
  const harness = makeHarness(bigFlow({ id: 'ure-artifact-two', withTail: true }), executor, 'R-U04-2')
  const result = await harness.engine.run(harness.compiled, runOptions(harness, { artifactStore: store }))
  const records = harness.journal.snapshot()

  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  const written = entriesOf(records, JOURNAL_EVENT.ARTIFACT_WRITTEN)
  assert.equal(written.length, 2)
  const paths = written.map((entry) => entry.payload.declaredPath)
  assert.deepEqual(paths, [`artifacts/R-U04-2/big.${attemptOf(records, 'big')}.json`, `artifacts/R-U04-2/tail.${attemptOf(records, 'tail')}.json`])
  assert.notEqual(paths[0], paths[1], '文件名并入 nodeId：同计划不同节点不互相覆盖')
  assert.equal(new Set(written.map((entry) => entry.payload.artifactId)).size, 2, 'artifactId 互不相同')
  for (const entry of written) assert.equal(entry.payload.resolvedPath, entry.payload.declaredPath, '回执路径恰为声明路径')
  assert.equal(result.nodes.big.output.artifact.sha256, sha256Hex(JSON.stringify(left)))
  assert.equal(result.nodes.tail.output.artifact.sha256, sha256Hex(JSON.stringify(right)))
  assert.equal(result.nodes.tail.output.summary.kind, 'object')
  assert.deepEqual(result.nodes.tail.output.summary.keys, ['rows'])
  assert.equal(verifyJournal(records).ok, true)
})

t('[U-07] 重试后按新 attempt 落盘：路径随 attempt 变化，不覆盖上一次尝试的文件', async () => {
  const store = memoryStore()
  const output = bigOutput(40_000)
  const executor = new FakeSessionExecutor({
    behaviors: {
      big: [
        { kind: 'throw', message: 'transient', retryable: true },
        { kind: 'ok', output },
      ],
    },
  })
  const def = bigFlow({ id: 'ure-artifact-retry' })
  def.nodes[1].config.retry = { max: 1 }
  const harness = makeHarness(def, executor, 'R-U04-RETRY', { artifactStore: store })
  const result = await harness.engine.run(harness.compiled, runOptions(harness))
  const records = harness.journal.snapshot()

  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  const starts = entriesOf(records, JOURNAL_EVENT.NODE_START).filter((entry) => entry.payload.nodeId === 'big')
  assert.equal(starts.length, 2, '首试失败后重试一次')
  assert.equal(store.writes.length, 1, '失败的那次尝试没有输出可落盘')
  assert.equal(store.writes[0].attempt, starts[1].payload.attempt)
  assert.equal(store.writes[0].declaredPath, `artifacts/R-U04-RETRY/big.${starts[1].payload.attempt}.json`)
  assert.equal(entriesOf(records, JOURNAL_EVENT.ARTIFACT_WRITTEN).length, 1)
})

t('[U-07] 下游按引用取用：模板 @nodes.<id>.output.artifact.sha256 / summary 可解析（引用对象进入节点输出）', async () => {
  const store = memoryStore()
  const seen = []
  const output = bigOutput(40_000)
  const executor = new FakeSessionExecutor({
    behaviors: {
      big: { kind: 'ok', output },
      tail: (args) => {
        seen.push(args.input)
        return { kind: 'ok', output: { done: true } }
      },
    },
  })
  const def = bigFlow({ id: 'ure-artifact-ref', withTail: true })
  def.nodes[2].io.inputs = { sha: '@nodes.big.output.artifact.sha256', bytes: '@nodes.big.output.artifact.bytes', kind: '@nodes.big.output.summary.kind', ref: '@nodes.big.output.artifact' }
  const harness = makeHarness(def, executor, 'R-U04-REF')
  const result = await harness.engine.run(harness.compiled, runOptions(harness, { artifactStore: store }))

  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(seen.length, 1)
  assert.equal(seen[0].sha, store.writes[0].sha256, '下游拿到 artifact 引用的 sha256')
  assert.equal(seen[0].bytes, store.writes[0].bytes)
  assert.equal(seen[0].kind, 'object')
  assert.equal(seen[0].ref.artifactId, store.writes[0].artifactId, '下游拿到完整引用对象')
  assert.equal(seen[0].ref.producerPath, '/')
  assert.equal(seen[0].ref.resolvedPath, undefined)
})

// ===================== 写侧 fail-closed =====================

t('[U-07 负] dag 面超阈值但未注入 artifactStore → E_ARTIFACT_STORE_UNAVAILABLE（fail-closed，不回退为内联）', async () => {
  const executor = new FakeSessionExecutor({ behaviors: { big: { kind: 'ok', output: bigOutput(40_000) } } })
  const harness = makeHarness(bigFlow({ id: 'ure-artifact-nostore' }), executor, 'R-U04-NOSTORE')
  const result = await harness.engine.run(harness.compiled, runOptions(harness))
  const records = harness.journal.snapshot()

  assert.equal(result.status, 'failed')
  assert.equal(result.nodes.big.error?.code, 'E_ARTIFACT_STORE_UNAVAILABLE')
  assert.equal(result.nodes.big.error?.details?.bytes, 40_000)
  assert.equal(result.nodes.big.error?.details?.thresholdBytes, DEFAULT_ARTIFACT_THRESHOLD_BYTES)
  assert.equal(entriesOf(records, JOURNAL_EVENT.ARTIFACT_WRITTEN).length, 0)
  assert.equal(entriesOf(records, JOURNAL_EVENT.NODE_START).filter((entry) => entry.payload.nodeId === 'big').length, 1, '未注入存储是确定性失败：不重试')
})

t('[U-07 负] store.write 抛错 → E_ARTIFACT_STORE_UNAVAILABLE（details 带 causeCode），无 artifact/written', async () => {
  const store = memoryStore()
  store.write = async () => {
    const err = new Error('disk full')
    err.code = 'ENOSPC'
    throw err
  }
  const executor = new FakeSessionExecutor({ behaviors: { big: { kind: 'ok', output: bigOutput(40_000) } } })
  const harness = makeHarness(bigFlow({ id: 'ure-artifact-write-fail' }), executor, 'R-U04-WFAIL')
  const result = await harness.engine.run(harness.compiled, runOptions(harness, { artifactStore: store }))
  const records = harness.journal.snapshot()

  assert.equal(result.status, 'failed')
  assert.equal(result.nodes.big.error?.code, 'E_ARTIFACT_STORE_UNAVAILABLE')
  assert.equal(result.nodes.big.error?.details?.causeCode, 'ENOSPC')
  assert.equal(entriesOf(records, JOURNAL_EVENT.ARTIFACT_WRITTEN).length, 0)
  assert.equal(verifyJournal(records).ok, true)
})

t('[AI-19] 存储回执的解析路径不以引擎派生路径结尾 → E_PATH_OUT_OF_SCOPE + tool/rejected（artifact.write），不重试', async () => {
  const store = memoryStore()
  store.write = async (info) => ({ resolvedPath: `D:\\elsewhere\\${info.nodeId}.json` })
  const executor = new FakeSessionExecutor({ behaviors: { big: { kind: 'ok', output: bigOutput(40_000) } } })
  const harness = makeHarness(bigFlow({ id: 'ure-artifact-escape' }), executor, 'R-U04-ESC')
  const result = await harness.engine.run(harness.compiled, runOptions(harness, { artifactStore: store }))
  const records = harness.journal.snapshot()

  assert.equal(result.status, 'failed')
  const error = result.nodes.big.error
  const attempt = attemptOf(records, 'big')
  const declaredPath = `artifacts/R-U04-ESC/big.${attempt}.json`
  assert.equal(error?.code, 'E_PATH_OUT_OF_SCOPE')
  assert.equal(error?.details?.declaredPath, declaredPath)
  assert.equal(error?.details?.resolvedPath, 'D:\\elsewhere\\big.json')
  const rejected = entriesOf(records, JOURNAL_EVENT.TOOL_REJECTED)
  assert.equal(rejected.length, 1)
  assertPayloadWithAudit(rejected[0].payload, {
    path: '/',
    tool: 'artifact.write',
    callerPath: '/',
    reason: 'E_PATH_OUT_OF_SCOPE',
    nodeId: 'big',
    nodeAttempt: attempt,
    declaredPath,
    resolvedPath: 'D:\\elsewhere\\big.json',
  })
  assert.equal(entriesOf(records, JOURNAL_EVENT.ARTIFACT_WRITTEN).length, 0)
  assert.equal(entriesOf(records, JOURNAL_EVENT.NODE_START).filter((entry) => entry.payload.nodeId === 'big').length, 1, '越界属契约违例：不重试')
})

t('[AI-17] 写存储期间收到 run 级取消：取消锚点后不落 artifact/written（结果由取消复查丢弃）', async () => {
  const store = memoryStore()
  const gate = new Deferred()
  const entered = new Deferred()
  store.write = async (info) => {
    store.writes.push(info)
    entered.resolve()
    await gate.promise
    return { resolvedPath: `${store.root}\\${info.declaredPath.replace(/\//g, '\\')}`, storageRoot: store.root }
  }
  const executor = new FakeSessionExecutor({ behaviors: { big: { kind: 'ok', output: bigOutput(40_000) } } })
  const harness = makeHarness(bigFlow({ id: 'ure-artifact-cancel', withTail: true }), executor, 'R-U04-CANCEL')
  const running = harness.engine.run(harness.compiled, runOptions(harness, { artifactStore: store }))
  // 落盘未触达时 run 会直接跑完：用竞速把「等不到写入口」变成断言失败，而不是挂死。
  const reached = await Promise.race([entered.promise.then(() => 'entered'), running.then(() => 'finished', () => 'finished')])
  assert.equal(reached, 'entered', '超阈值输出必须进入 artifact 写存储入口')
  harness.engine.cancel('cancel-during-write', harness.runId)
  gate.resolve()
  const result = await running
  const records = harness.journal.snapshot()

  assert.equal(result.status, 'cancelled', JSON.stringify(result.error))
  assert.equal(entriesOf(records, JOURNAL_EVENT.CANCEL_REQUESTED).length, 1)
  assert.equal(store.writes.length, 1, '存储写入确已发生')
  assert.equal(entriesOf(records, JOURNAL_EVENT.ARTIFACT_WRITTEN).length, 0, '取消锚点后不落 artifact/written')
  assert.equal(verifyJournal(records).ok, true)
})

t('[隔离] flow 面（缺省）：即使传入 artifactStore，超阈值输出仍内联、不落盘；readArtifact 视为非活跃 dag run', async () => {
  const store = memoryStore()
  const output = bigOutput(40_000)
  const executor = new FakeSessionExecutor({ behaviors: { big: { kind: 'ok', output } } })
  const harness = makeHarness(bigFlow({ id: 'ure-artifact-flow' }), executor, 'R-U04-FLOW')
  const result = await harness.engine.run(harness.compiled, { runId: harness.runId, journal: harness.journal, artifactStore: store })
  const records = harness.journal.snapshot()

  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.deepEqual(result.nodes.big.output, output, 'flow 面输出保持 M1 行为（内联）')
  assert.equal(store.writes.length, 0)
  assert.equal(entriesOf(records, JOURNAL_EVENT.ARTIFACT_WRITTEN).length, 0)
  await assert.rejects(harness.engine.readArtifact('R-U04-FLOW', 'art1-any', { callerPath: '/' }), (err) => isFlowError(err) && err.code === 'E_RUN_INVALID_STATE')
})

t('[接线] artifactStore 注入：run 选项优先于构造缺省；仅构造缺省也可用', async () => {
  const fromCtor = memoryStore()
  const fromRun = memoryStore()
  const executor = new FakeSessionExecutor({ behaviors: { big: { kind: 'ok', output: bigOutput(200) } } })
  const harness = makeHarness(bigFlow({ id: 'ure-artifact-precedence' }), executor, 'R-U04-PREC', { artifactStore: fromCtor, artifactThresholdBytes: 64 })
  const overridden = await harness.engine.run(harness.compiled, runOptions(harness, { artifactStore: fromRun }))
  assert.equal(overridden.status, 'succeeded', JSON.stringify(overridden.error))
  assert.equal(fromRun.writes.length, 1, 'run 选项覆盖构造缺省')
  assert.equal(fromCtor.writes.length, 0)

  const harnessDefault = makeHarness(bigFlow({ id: 'ure-artifact-ctor' }), executor, 'R-U04-CTOR', { artifactStore: fromCtor, artifactThresholdBytes: 64 })
  const byDefault = await harnessDefault.engine.run(harnessDefault.compiled, runOptions(harnessDefault))
  assert.equal(byDefault.status, 'succeeded', JSON.stringify(byDefault.error))
  assert.equal(fromCtor.writes.length, 1, '未传 run 选项时回落构造缺省')
})

t('[配置] artifactThresholdBytes 非法（负数 / 非整数）→ E_FLOW_CONFIG（装载期 fail-closed）；缺省 32768', () => {
  const executor = new FakeSessionExecutor()
  for (const bad of [-1, 1.5, Number.NaN]) {
    assert.throws(
      () => new FlowEngine({ executors: { default: executor, session: executor }, clock: new VirtualClock(0), artifactThresholdBytes: bad }),
      (err) => isFlowError(err) && err.code === 'E_FLOW_CONFIG' && err.details?.option === 'artifactThresholdBytes',
      `artifactThresholdBytes=${String(bad)} 须被拒`,
    )
  }
  assert.equal(new FlowEngine({ executors: { default: executor, session: executor }, clock: new VirtualClock(0) }).artifactThresholdBytes, 32768)
  assert.equal(DEFAULT_ARTIFACT_THRESHOLD_BYTES, 32768)
})

// ===================== U-19：读授权 =====================

t('[U-19 正] 读授权：同 run 且 artifact 在调用方自己 path 前缀下 → 放行；内容 sha256 与账本一致；artifact/read 落账', async () => {
  const store = memoryStore()
  const output = bigOutput(40_000)
  const executor = new FakeSessionExecutor()
  const harness = makeHarness(bigFlow({ id: 'ure-artifact-read-ok', withTail: true }), executor, 'R-U04-READ')
  const probe = readProbe(harness.engine, harness.runId)
  executor.behaviors = {
    big: { kind: 'ok', output },
    tail: async () => {
      const written = entriesOf(harness.journal.snapshot(), JOURNAL_EVENT.ARTIFACT_WRITTEN)[0].payload
      await probe.attemptRead(written.artifactId, '/')
      await probe.attemptRead({ artifactId: written.artifactId, runId: 'R-U04-READ', declaredPath: written.declaredPath }, '/')
      return { kind: 'ok', output: { done: true } }
    },
  }
  const result = await harness.engine.run(harness.compiled, runOptions(harness, { artifactStore: store }))
  const records = harness.journal.snapshot()

  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(probe.outcomes.length, 2)
  for (const outcome of probe.outcomes) {
    assert.equal(outcome.ok, true, JSON.stringify(outcome))
    assert.equal(outcome.artifactId, store.writes[0].artifactId)
    assert.equal(outcome.sha256, store.writes[0].sha256)
    assert.equal(outcome.bytes, store.writes[0].bytes)
    assert.equal(outcome.nodeId, 'big')
    assert.equal(outcome.nodeAttempt, attemptOf(records, 'big'))
    assert.deepEqual(outcome.value, output, '读回内容与原输出一致')
  }
  const reads = entriesOf(records, JOURNAL_EVENT.ARTIFACT_READ)
  assert.equal(reads.length, 2, '每次读取都落 artifact/read（含放行）')
  for (const entry of reads) {
    assertPayloadWithAudit(entry.payload, { path: '/', artifactId: store.writes[0].artifactId, callerPath: '/', allowed: true, reason: 'OK', producerPath: '/', nodeId: 'big' })
  }
  assert.equal(store.reads.length, 2)
  assert.equal(store.reads[0].declaredPath, store.writes[0].declaredPath)
  assert.equal(store.reads[0].resolvedPath, `D:\\store\\root\\${store.writes[0].declaredPath.replace(/\//g, '\\')}`)
  assert.equal(store.reads[0].nodeId, 'big')
  assert.equal(store.reads[0].nodeAttempt, attemptOf(records, 'big'))
  assert.equal(entriesOf(records, JOURNAL_EVENT.TOOL_REJECTED).length, 0)
  assert.equal(validateLedgerPathOrder(records).ok, true)
  assert.equal(verifyJournal(records).ok, true)
})

t('[U-19 负] 读拒绝：自选路径 / 只给路径 / 跨 run / callerPath 非法 / 绝对路径 / 上跳 → E_PATH_ESCAPE + tool/rejected', async () => {
  const store = memoryStore()
  const output = bigOutput(40_000)
  const executor = new FakeSessionExecutor()
  const harness = makeHarness(bigFlow({ id: 'ure-artifact-read-deny', withTail: true }), executor, 'R-U04-DENY')
  const probe = readProbe(harness.engine, harness.runId)
  executor.behaviors = {
    big: { kind: 'ok', output },
    tail: async () => {
      const written = entriesOf(harness.journal.snapshot(), JOURNAL_EVENT.ARTIFACT_WRITTEN)[0].payload
      await probe.attemptRead({ artifactId: written.artifactId, declaredPath: 'artifacts/R-U04-DENY/other.1.json' }, '/') // ① 自选路径
      await probe.attemptRead({ declaredPath: written.declaredPath }, '/') // ② 只给路径
      await probe.attemptRead({ artifactId: written.artifactId, runId: 'R-OTHER' }, '/') // ③ 跨 run
      await probe.attemptRead(written.artifactId, undefined) // ④ 无 callerPath
      await probe.attemptRead(written.artifactId, 'no-leading-slash') // ⑤ callerPath 形状非法
      await probe.attemptRead({ artifactId: written.artifactId, declaredPath: 'C:\\secrets\\x.json' }, '/') // ⑥ 绝对路径
      await probe.attemptRead({ artifactId: written.artifactId, declaredPath: 'artifacts/../escape.json' }, '/') // ⑦ 上跳
      return { kind: 'ok', output: { done: true } }
    },
  }
  const result = await harness.engine.run(harness.compiled, runOptions(harness, { artifactStore: store }))
  const records = harness.journal.snapshot()

  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  const artifactId = store.writes[0].artifactId
  const declaredPath = store.writes[0].declaredPath
  assert.deepEqual(
    probe.outcomes.map((outcome) => (outcome.ok ? 'OK' : outcome.code)),
    new Array(7).fill('E_PATH_ESCAPE'),
    '七种越权形态一律 E_PATH_ESCAPE',
  )

  // ① 自选路径：与账本声明路径不符
  assert.deepEqual(probe.outcomes[0].details, { runId: 'R-U04-DENY', artifactId, callerPath: '/', attemptedPath: 'artifacts/R-U04-DENY/other.1.json', allowedPrefix: '/', ledgerPath: declaredPath })
  // ② 只给路径：没有 artifactId
  assert.deepEqual(probe.outcomes[1].details, { runId: 'R-U04-DENY', artifactId: null, callerPath: '/', attemptedPath: declaredPath, allowedPrefix: '/' })
  // ③ 跨 run
  assert.deepEqual(probe.outcomes[2].details, { runId: 'R-U04-DENY', artifactId, callerPath: '/', attemptedPath: null, allowedPrefix: '/', attemptedRun: 'R-OTHER' })
  // ④ 无 callerPath
  assert.deepEqual(probe.outcomes[3].details, { runId: 'R-U04-DENY', artifactId, callerPath: null, attemptedPath: null, allowedPrefix: null })
  // ⑤ callerPath 形状非法
  assert.equal(probe.outcomes[4].details?.attemptedPath, 'no-leading-slash')
  // ⑥⑦ 绝对路径 / 上跳
  assert.equal(probe.outcomes[5].details?.attemptedPath, 'C:\\secrets\\x.json')
  assert.equal(probe.outcomes[6].details?.attemptedPath, 'artifacts/../escape.json')

  const reads = entriesOf(records, JOURNAL_EVENT.ARTIFACT_READ)
  assert.deepEqual(
    reads.map((entry) => entry.payload.reason),
    ['PATH_MISMATCH', 'REF_INVALID', 'CROSS_RUN', 'CALLER_PATH_INVALID', 'CALLER_PATH_INVALID', 'DECLARED_PATH_INVALID', 'DECLARED_PATH_INVALID'],
  )
  for (const entry of reads) assert.equal(entry.payload.allowed, false)
  const rejected = entriesOf(records, JOURNAL_EVENT.TOOL_REJECTED)
  assert.equal(rejected.length, 7, '每次拒绝都记 tool/rejected（AI-19）')
  assert.deepEqual(
    rejected.map((entry) => [entry.payload.tool, entry.payload.reason, entry.payload.artifactId, entry.payload.callerPath]),
    [
      ['artifact.read', 'E_PATH_ESCAPE', artifactId, '/'],
      ['artifact.read', 'E_PATH_ESCAPE', null, '/'],
      ['artifact.read', 'E_PATH_ESCAPE', artifactId, '/'],
      ['artifact.read', 'E_PATH_ESCAPE', artifactId, null],
      ['artifact.read', 'E_PATH_ESCAPE', artifactId, 'no-leading-slash'],
      ['artifact.read', 'E_PATH_ESCAPE', artifactId, '/'],
      ['artifact.read', 'E_PATH_ESCAPE', artifactId, '/'],
    ],
  )
  assert.equal(store.reads.length, 0, '被拒的读取不触达存储')
  assert.equal(verifyJournal(records).ok, true)
})

t('[U-19 负] 子树边界：兄弟分支与更深的调用方都读不到（PATH_OUTSIDE_SUBTREE）；产出路径的祖先调用方放行', async () => {
  const store = memoryStore()
  const executor = new FakeSessionExecutor()
  const harness = makeHarness(bigFlow({ id: 'ure-artifact-subtree', withTail: true }), executor, 'R-U04-SUB')
  const probe = readProbe(harness.engine, harness.runId)
  const fabricated = {
    artifactId: 'art1-fabricated',
    declaredPath: 'artifacts/R-U04-SUB/plan-a/sub/a.1.json',
    resolvedPath: null,
    producerPath: '/plan-a/sub',
    nodeId: 'a',
    nodeAttempt: 1,
    sha256: 'sha256:00',
    bytes: 1,
  }
  executor.behaviors = {
    tail: async () => {
      // P0 根侧没有子计划挂载点：直接往活跃索引放一条「子计划产出」的记录，验证读侧子树判定（白盒）。
      harness.engine.artifactLeads.get(harness.runId).artifacts.set(fabricated.artifactId, fabricated)
      await probe.attemptRead(fabricated.artifactId, '/plan-b/sibling') // 兄弟分支
      await probe.attemptRead(fabricated.artifactId, '/plan-a') // 产出路径的祖先 → 放行（存储里没有内容 → E_ARTIFACT_NOT_FOUND）
      await probe.attemptRead(fabricated.artifactId, '/plan-a/sub/deeper') // 比产出路径更深 → 不在自己前缀下
      return { kind: 'ok', output: { done: true } }
    },
  }
  const result = await harness.engine.run(harness.compiled, runOptions(harness, { artifactStore: store }))
  const records = harness.journal.snapshot()

  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.deepEqual(probe.outcomes[0], {
    ok: false,
    code: 'E_PATH_ESCAPE',
    details: {
      runId: 'R-U04-SUB',
      artifactId: 'art1-fabricated',
      callerPath: '/plan-b/sibling',
      attemptedPath: fabricated.declaredPath,
      allowedPrefix: '/plan-b/sibling',
      producerPath: '/plan-a/sub',
    },
  })
  assert.equal(probe.outcomes[1].ok, false)
  assert.equal(probe.outcomes[1].code, 'E_ARTIFACT_NOT_FOUND', '产出路径的祖先调用方通过子树判定（放行后才到存储层）')
  assert.equal(probe.outcomes[2].ok, false)
  assert.equal(probe.outcomes[2].code, 'E_PATH_ESCAPE')
  assert.deepEqual(probe.outcomes[2].details, {
    runId: 'R-U04-SUB',
    artifactId: 'art1-fabricated',
    callerPath: '/plan-a/sub/deeper',
    attemptedPath: fabricated.declaredPath,
    allowedPrefix: '/plan-a/sub/deeper',
    producerPath: '/plan-a/sub',
  })
  assert.deepEqual(store.reads.map((ref) => ref.artifactId), ['art1-fabricated'], '只有放行的那次触达存储')
  assert.deepEqual(
    entriesOf(records, JOURNAL_EVENT.ARTIFACT_READ).map((entry) => [entry.payload.allowed, entry.payload.reason]),
    [[false, 'PATH_OUTSIDE_SUBTREE'], [true, 'OK'], [false, 'PATH_OUTSIDE_SUBTREE']],
  )
})

t('[U-19 负] 内容层：账本无此 id / 存储缺内容 / 内容被改 / store.read 抛错', async () => {
  const store = memoryStore()
  const output = bigOutput(40_000)
  const executor = new FakeSessionExecutor()
  const harness = makeHarness(bigFlow({ id: 'ure-artifact-content', withTail: true }), executor, 'R-U04-CONTENT')
  const probe = readProbe(harness.engine, harness.runId)
  const tampered = {}
  executor.behaviors = {
    big: { kind: 'ok', output },
    tail: async () => {
      const written = entriesOf(harness.journal.snapshot(), JOURNAL_EVENT.ARTIFACT_WRITTEN)[0].payload
      await probe.attemptRead('art1-unknown', '/') // 账本无此 id
      const key = [...store.files.keys()][0]
      const original = store.files.get(key)
      store.files.delete(key)
      await probe.attemptRead(written.artifactId, '/') // 存储缺内容
      const changed = `${original.slice(0, -5)}AAAA"`
      store.files.set(key, changed)
      await probe.attemptRead(written.artifactId, '/') // 内容被改
      tampered.actual = sha256Hex(changed)
      store.read = async () => {
        throw new Error('storage offline')
      }
      await probe.attemptRead(written.artifactId, '/') // 读取抛错
      return { kind: 'ok', output: { done: true } }
    },
  }
  const result = await harness.engine.run(harness.compiled, runOptions(harness, { artifactStore: store }))
  const records = harness.journal.snapshot()

  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.deepEqual(
    probe.outcomes.map((outcome) => outcome.code),
    ['E_ARTIFACT_NOT_FOUND', 'E_ARTIFACT_NOT_FOUND', 'E_ARTIFACT_CORRUPT', 'E_ARTIFACT_STORE_UNAVAILABLE'],
  )
  // 账本无此 id：拒绝落在授权判定（artifact/read.allowed = false + tool/rejected）
  assert.deepEqual(
    entriesOf(records, JOURNAL_EVENT.ARTIFACT_READ).map((entry) => [entry.payload.allowed, entry.payload.reason]),
    [[false, 'NOT_FOUND'], [true, 'OK'], [true, 'OK'], [true, 'OK']],
  )
  assert.equal(entriesOf(records, JOURNAL_EVENT.TOOL_REJECTED).length, 1, '存储层失败不是越权：不记 tool/rejected')
  const artifactId = store.writes[0].artifactId
  assert.equal(probe.outcomes[1].details?.artifactId, artifactId)
  // 内容被改：期望 / 实际哈希都带出
  assert.equal(probe.outcomes[2].details?.expected, store.writes[0].sha256)
  assert.equal(probe.outcomes[2].details?.actual, tampered.actual)
  assert.notEqual(tampered.actual, store.writes[0].sha256)
  assert.equal(probe.outcomes[3].details?.causeCode, null)
})

t('[U-19] 非活跃 run：run 收口后读索引随上下文销毁 → E_RUN_INVALID_STATE（RUN_NOT_ACTIVE）', async () => {
  const store = memoryStore()
  const executor = new FakeSessionExecutor({ behaviors: { big: { kind: 'ok', output: bigOutput(40_000) } } })
  const harness = makeHarness(bigFlow({ id: 'ure-artifact-inactive' }), executor, 'R-U04-INACTIVE', { artifactStore: store })
  assert.equal(harness.engine.artifactLeads.size, 0, 'run 开始前无活跃上下文')
  const result = await harness.engine.run(harness.compiled, runOptions(harness))
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(harness.engine.artifactLeads.has(harness.runId), false, 'run 收口后索引销毁')

  for (const runId of [harness.runId, 'R-NEVER']) {
    await assert.rejects(
      harness.engine.readArtifact(runId, store.writes[0].artifactId, { callerPath: '/' }),
      (err) => isFlowError(err) && err.code === 'E_RUN_INVALID_STATE' && err.details?.reason === 'RUN_NOT_ACTIVE',
    )
  }
})

t('[恢复] 挂起 → resume 后从账本重建 artifact/written 索引：仍可按引用读取（字节存储）', async () => {
  const store = memoryStore({ asBytes: true })
  const output = bigOutput(40_000)
  const executor = new FakeSessionExecutor({ behaviors: { big: { kind: 'ok', output } } })
  const harness = makeHarness(bigFlow({ id: 'ure-artifact-resume', gate: true, withTail: true }), executor, 'R-U04-RESUME', { artifactStore: store })
  const port = pendingApprovalPort('APR-U04')
  const first = await harness.engine.run(harness.compiled, runOptions(harness, { approvalPort: port }))
  assert.equal(first.status, 'suspended', JSON.stringify(first.error))
  const written = entriesOf(harness.journal.snapshot(), JOURNAL_EVENT.ARTIFACT_WRITTEN)[0].payload
  assert.equal(harness.engine.artifactLeads.has(harness.runId), false, '挂起返回后上下文销毁')

  harness.clock.advance(5_000)
  const gateId = entriesOf(harness.journal.snapshot(), JOURNAL_EVENT.GATE_OPENED)[0].payload.gateId
  port.mint('APR-U04', { gateId, decision: 'approve', source: 'human' })
  let readBack = null
  const resumed = await harness.engine.resume(harness.compiled, harness.runId, {
    journal: harness.journal,
    approvalPort: port,
    gate: { gateId, decision: 'approve', approvalRef: 'APR-U04' },
    artifactStore: store,
    hooks: {
      afterNodeStart: async (nodeId) => {
        if (nodeId !== 'tail') return
        readBack = await harness.engine.readArtifact(harness.runId, written.artifactId, { callerPath: '/' })
      },
    },
  })
  const records = harness.journal.snapshot()

  assert.equal(resumed.status, 'succeeded', JSON.stringify(resumed.error))
  assert.ok(readBack !== null, 'resume 后的节点启动钩子里读到了 artifact')
  assert.deepEqual(readBack.value, output)
  assert.equal(readBack.sha256, written.sha256)
  assert.equal(readBack.bytes, written.bytes)
  assert.equal(store.writes.length, 1, 'resume 不重复落盘')
  assert.equal(entriesOf(records, JOURNAL_EVENT.ARTIFACT_WRITTEN).length, 1)
  assert.equal(entriesOf(records, JOURNAL_EVENT.ARTIFACT_READ).length, 1)
  assert.equal(verifyJournal(records).ok, true)
})

// ===================== 纯函数：路径派生与读判定 =====================

t('[UB-14] deriveArtifactPath：路径只由引擎派生；任一段非法 → E_PATH_ESCAPE（不静默改写）', () => {
  assert.equal(deriveArtifactPath({ runId: 'R1', planPath: '/', nodeId: 'big', attempt: 1 }), 'artifacts/R1/big.1.json')
  assert.equal(deriveArtifactPath({ runId: 'R1', planPath: '/plan-a/sub', nodeId: 'big', attempt: 3 }), 'artifacts/R1/plan-a/sub/big.3.json')
  assert.equal(deriveArtifactPath({ runId: 'R1', planPath: '/', nodeId: 'big', attempt: 0 }), 'artifacts/R1/big.0.json')

  const bad = [
    [{ runId: '../x', planPath: '/', nodeId: 'a', attempt: 1 }, 'runId'],
    [{ runId: 'R1', planPath: '/a/../b', nodeId: 'a', attempt: 1 }, 'planPath'],
    [{ runId: 'R1', planPath: '', nodeId: 'a', attempt: 1 }, 'planPath'],
    [{ runId: 'R1', planPath: 'a', nodeId: 'a', attempt: 1 }, 'planPath'],
    [{ runId: 'R1', planPath: '/a/', nodeId: 'a', attempt: 1 }, 'planPath'],
    [{ runId: 'R1', planPath: '/', nodeId: 'a/b', attempt: 1 }, 'nodeId'],
    [{ runId: 'R1', planPath: '/', nodeId: '..\\..\\etc', attempt: 1 }, 'nodeId'],
    [{ runId: 'R1', planPath: '/', nodeId: 'a', attempt: -1 }, 'attempt'],
    [{ runId: 'R1', planPath: '/', nodeId: 'a', attempt: 1.5 }, 'attempt'],
  ]
  for (const [input, segment] of bad) {
    assert.throws(
      () => deriveArtifactPath(input),
      (err) => isFlowError(err) && err.code === 'E_PATH_ESCAPE' && err.details?.segment === segment,
      JSON.stringify(input),
    )
  }
})

t('[UB-14] decideArtifactRead 判定矩阵 + 路径前缀规则（/a 不是 /ab 的祖先）', () => {
  const record = { artifactId: 'art1-x', declaredPath: 'artifacts/R/a.1.json', producerPath: '/plan-a/sub', nodeId: 'a', nodeAttempt: 1 }
  const decide = (ref, callerPath, rec = record) => decideArtifactRead({ runId: 'R', ref, record: rec, callerPath })

  // AC-FR-U05-3：会话只能读自己 path 前缀下的 artifact（产出路径 = 调用方自身或其后代）
  assert.equal(decide('art1-x', '/plan-a/sub').allowed, true, '自身路径产出')
  assert.equal(decide('art1-x', '/plan-a').allowed, true, '祖先调用方：产出在自己前缀下')
  assert.equal(decide('art1-x', '/').allowed, true)
  assert.equal(decide('art1-x', '/plan-a/sub/deeper').reason, 'PATH_OUTSIDE_SUBTREE', '调用方比产出路径更深：不在自己前缀下')
  assert.equal(decide({ artifactId: 'art1-x', runId: 'R', declaredPath: 'artifacts/R/a.1.json' }, '/plan-a').reason, 'OK')

  const sibling = decide('art1-x', '/plan-a/other')
  assert.equal(sibling.allowed, false)
  assert.equal(sibling.code, 'E_PATH_ESCAPE')
  assert.equal(sibling.reason, 'PATH_OUTSIDE_SUBTREE')
  assert.equal(sibling.details.attemptedPath, 'artifacts/R/a.1.json')
  assert.equal(sibling.details.allowedPrefix, '/plan-a/other')
  assert.equal(decide('art1-x', '/plan-ab').reason, 'PATH_OUTSIDE_SUBTREE')
  assert.equal(decide({ artifactId: 'art1-x', runId: 'R2' }, '/').reason, 'CROSS_RUN')
  assert.equal(decide({ declaredPath: 'artifacts/R/a.1.json' }, '/').reason, 'REF_INVALID')
  assert.equal(decide({ artifactId: '', declaredPath: 'artifacts/R/a.1.json' }, '/').reason, 'REF_INVALID')
  assert.equal(decide({ artifactId: 'art1-x', declaredPath: 'artifacts/R/other.1.json' }, '/').reason, 'PATH_MISMATCH')
  assert.equal(decide('art1-unknown', '/').code, 'E_ARTIFACT_NOT_FOUND')
  assert.equal(decide('art1-unknown', '/').reason, 'NOT_FOUND')
  assert.equal(decide('art1-x', '../etc').reason, 'CALLER_PATH_INVALID')
  assert.equal(decide('art1-x', 42).reason, 'CALLER_PATH_INVALID')
  // 跨 run / 自选路径的拒绝不依赖 artifact 是否存在
  assert.equal(decide({ artifactId: 'art1-unknown', runId: 'R2' }, '/').reason, 'CROSS_RUN')
  assert.equal(decide({ artifactId: 'art1-unknown', declaredPath: 'a/../b' }, '/').reason, 'DECLARED_PATH_INVALID')

  assert.equal(isSameOrAncestorPath('/a', '/ab'), false)
  assert.equal(isSameOrAncestorPath('/a', '/a/b'), true)
  assert.equal(isSameOrAncestorPath('/a/b', '/a'), false)
  assert.equal(isSameOrAncestorPath('/a/b', '/a/b'), true)
  assert.equal(isSameOrAncestorPath('/', '/x/y'), true)
  assert.equal(isSameOrAncestorPath('/', 'x'), false)
  assert.equal(isSafeRelativeArtifactPath('artifacts/R/a.1.json'), true)
  for (const unsafe of ['/abs/x.json', 'C:\\x.json', 'a/../b', './a', 'a//b', 'a/', '']) assert.equal(isSafeRelativeArtifactPath(unsafe), false, unsafe)
})
