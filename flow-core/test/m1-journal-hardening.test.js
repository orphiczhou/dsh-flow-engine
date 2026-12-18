/**
 * M1/T4 · 内核 journal 加固（ADR-011 B1 四层断言的"内核侧第二道"）。
 *
 * 覆盖（docs/04 §18-D7 实施位置：`flow-core/src/journal.js` root/runs 断言 + `E_RUN_EXISTS` +
 * `entry.run` + 首写 `wx`；`engine.js` run/created 留痕 + 跨根 resume）：
 *   1. 新 run 首写 `'wx'`：同 runId 已存在 journal → `E_RUN_EXISTS`（禁止 append 复用，EXP2）
 *   2. 目标 journal 是 junction/symlink/目录 → `E_PATH_ESCAPE`（不写穿）
 *   3. 读路径 `entry.run === runId` 校验（替换攻击 EXP4 → E_JOURNAL_CORRUPT）
 *   4. 单 run 单 `run/created`（≥2 → E_JOURNAL_CORRUPT）
 *   5. run/created 留痕：storage / flowSource / anchorRef（ADR-011 §10 / ADR-018）
 *   6. 跨 storage 根 resume → `E_STORAGE_ROOT_MISMATCH`（ADR-011 §8）
 */

import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'

import {
  FlowEngine,
  FakeSessionExecutor,
  VirtualClock,
  JournalWriter,
  journalFilePath,
  readJournal,
  replayJournal,
  validateFlowDefinition,
} from '../index.js'
import { linearSessionFlow, tempDir, cleanup } from './helpers.mjs'

/** 构造"已收口"的 file-journal run。 */
async function runFinished({ dir, runId, storage, flowSource, anchorRef }) {
  const flow = linearSessionFlow({ count: 1 })
  const fake = new FakeSessionExecutor({ defaultBehavior: { kind: 'ok', output: { ok: true } } })
  const clock = new VirtualClock(0)
  const { flow: compiledFlow, graph } = validateFlowDefinition(flow)
  const engine = new FlowEngine({ executors: { default: fake, session: fake }, clock, journalDir: dir })
  const first = await engine.run(
    { flow: compiledFlow, graph, rawDsl: flow },
    {
      runId,
      ...(storage !== undefined ? { storage } : {}),
      ...(flowSource !== undefined ? { flowSource } : {}),
      ...(anchorRef !== undefined ? { anchorRef } : {}),
    },
  )
  return { first, flow: compiledFlow, graph, rawDsl: flow, fake, clock }
}

// —— 1. E_RUN_EXISTS（首写 wx，禁止 append 复用）——

test('[A59] 新 run 首写 wx：同 runId 已存在 journal → E_RUN_EXISTS（不 append、不覆盖）', async (t) => {
  const dir = tempDir('flow-t4-exists-')
  t.after(() => cleanup(dir))
  const runId = 'R-exists-1'
  const writer = new JournalWriter({ dir, runId, mode: 'create' })
  writer.append('run/created', { flowId: 'pre-existing' })
  writer.append('run/ended', { status: 'succeeded', outputs: { forged: true } })
  writer.close()
  const before = fs.readFileSync(journalFilePath(dir, runId), 'utf8')

  const flow = linearSessionFlow({ count: 1 })
  const fake = new FakeSessionExecutor({ defaultBehavior: { kind: 'ok', output: { ok: true } } })
  const engine = new FlowEngine({ executors: { default: fake, session: fake }, clock: new VirtualClock(0), journalDir: dir })
  const { flow: compiledFlow, graph } = validateFlowDefinition(flow)
  await assert.rejects(
    () => engine.run({ flow: compiledFlow, graph, rawDsl: flow }, { runId }),
    (error) => error.code === 'E_RUN_EXISTS',
  )
  const after = fs.readFileSync(journalFilePath(dir, runId), 'utf8')
  assert.equal(after, before, '被拒绝的 run 不得改写既有 journal')
  assert.equal(fake.calls().length, 0, '被拒绝的 run 不得创建任何会话')
  assert.equal(fs.existsSync(path.join(dir, `${runId}.lock`)), false, 'E_RUN_EXISTS 后不得残留 owner.lock')
})

// —— 2. 目标 journal 是 reparse/目录 → E_PATH_ESCAPE ——

test('[A59] 目标 journal 是 junction → E_PATH_ESCAPE（首写前 lstat；不写穿根外）', async (t) => {
  const dir = tempDir('flow-t4-junc-')
  const outside = tempDir('flow-t4-outside-')
  t.after(() => {
    cleanup(dir)
    cleanup(outside)
  })
  const runId = 'R-junc-1'
  fs.symlinkSync(outside, journalFilePath(dir, runId), 'junction')
  const flow = linearSessionFlow({ count: 1 })
  const fake = new FakeSessionExecutor()
  const engine = new FlowEngine({ executors: { default: fake, session: fake }, clock: new VirtualClock(0), journalDir: dir })
  const { flow: compiledFlow, graph } = validateFlowDefinition(flow)
  await assert.rejects(
    () => engine.run({ flow: compiledFlow, graph, rawDsl: flow }, { runId }),
    (error) => error.code === 'E_PATH_ESCAPE',
  )
  assert.deepEqual(fs.readdirSync(outside), [], 'junction 目标目录不得被写入')
  assert.equal(fake.calls().length, 0)
})

// —— 3. entry.run === runId（读路径替换攻击）——

test('[A59] 读路径 entry.run 与 runId 不一致 → E_JOURNAL_CORRUPT（EXP4 替换攻击）', (t) => {
  const dir = tempDir('flow-t4-entryrun-')
  t.after(() => cleanup(dir))
  const writer = new JournalWriter({ dir, runId: 'R-real', mode: 'create' })
  writer.append('run/created', { flowId: 'x' })
  writer.close()
  // 把 A 的 journal 当 B 读
  assert.throws(
    () => readJournal({ dir, runId: 'R-other' }),
    (error) => error.code === 'E_JOURNAL_CORRUPT' || error.code === 'E_JOURNAL_MISSING',
  )
  // 直接改 run 字段（模拟整文件替换）→ E_JOURNAL_CORRUPT
  const file = journalFilePath(dir, 'R-real')
  const text = fs.readFileSync(file, 'utf8')
  fs.writeFileSync(file, text.replace('"run":"R-real"', '"run":"R-other"'), 'utf8')
  assert.throws(
    () => readJournal({ dir, runId: 'R-real' }),
    (error) => error.code === 'E_JOURNAL_CORRUPT',
  )
})

// —— 4. 单 run 单 run/created ——

test('[A59] 单 run 单 run/created：≥2 条 → E_JOURNAL_CORRUPT（append 复用/伪造）', (t) => {
  const dir = tempDir('flow-t4-created-')
  t.after(() => cleanup(dir))
  const writer = new JournalWriter({ dir, runId: 'R-dup-created', mode: 'create' })
  writer.append('run/created', { flowId: 'x' })
  writer.append('run/created', { flowId: 'x' })
  writer.append('run/ended', { status: 'succeeded', outputs: {} })
  writer.close()
  const read = readJournal({ dir, runId: 'R-dup-created' })
  assert.equal(read.entries.length, 3)
  assert.throws(
    () => replayJournal(read.entries),
    (error) => error.code === 'E_JOURNAL_CORRUPT',
  )
})

// —— 5. run/created 留痕（storage / flowSource / anchorRef）——

test('[A61] run/created 留痕 storage / flowSource / anchorRef（ADR-011 §10 + ADR-018）', async (t) => {
  const dir = tempDir('flow-t4-storage-')
  t.after(() => cleanup(dir))
  const storage = {
    root: 'C:/ws/.dsh-flow',
    rootRealpath: 'C:/ws/.dsh-flow',
    runCwd: 'C:/ws',
    runCwdSource: 'exec.cwd',
    dirname: '.dsh-flow',
    configSource: 'default',
  }
  const flowSource = { kind: 'inline' }
  const { first } = await runFinished({ dir, runId: 'R-storage-trail', storage, flowSource, anchorRef: 'flow_anchor:R-storage-trail' })
  assert.equal(first.status, 'succeeded', JSON.stringify(first.error))
  const read = readJournal({ dir, runId: 'R-storage-trail' })
  assert.equal(read.entries[0].event, 'run/created')
  assert.deepEqual(read.entries[0].payload.storage, storage)
  assert.deepEqual(read.entries[0].payload.flowSource, flowSource)
  assert.equal(read.entries[0].payload.anchorRef, 'flow_anchor:R-storage-trail')
})

// —— 6. 跨 storage 根 resume ——

test('[A60] 跨 storage 根 resume → E_STORAGE_ROOT_MISMATCH；同根 resume 正常（alreadyCompleted）', async (t) => {
  const dir = tempDir('flow-t4-crossroot-')
  t.after(() => cleanup(dir))
  const rootA = { root: path.join(dir, 'root-a'), rootRealpath: path.join(dir, 'root-a') }
  const runId = 'R-cross-root'
  const { flow, graph, rawDsl } = await runFinished({ dir, runId, storage: { ...rootA, runCwd: dir } })

  const fake2 = new FakeSessionExecutor()
  const engine2 = new FlowEngine({ executors: { default: fake2, session: fake2 }, clock: new VirtualClock(0), journalDir: dir })
  await assert.rejects(
    () => engine2.resume({ flow, graph, rawDsl }, runId, { journalDir: dir, storage: { root: path.join(dir, 'root-b'), rootRealpath: path.join(dir, 'root-b') } }),
    (error) => error.code === 'E_STORAGE_ROOT_MISMATCH',
  )
  const sameRoot = await engine2.resume({ flow, graph, rawDsl }, runId, { journalDir: dir, storage: { ...rootA, runCwd: dir } })
  assert.equal(sameRoot.status, 'succeeded')
  assert.equal(sameRoot.alreadyCompleted, true)
})
