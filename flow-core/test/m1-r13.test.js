/**
 * M1/T1 · R-13 回归用例（A39 正例 / A40 反例）
 *
 * 背景（docs/07 §7.2 #13、docs/11 T1、docs/04 §18-D1）：
 *   `FlowEngine.resume()` 命中"已收口"（replay.final）时走早返回分支，
 *   该分支创建 JournalWriter（会 _acquireLock 写 <runId>.lock），但原先**没有 journal.close()**，
 *   导致 owner.lock 泄漏 → 同进程第二次 resume 报 E_INTERNAL（真实原因 E_RUN_LOCKED 被插件层吞掉）。
 *
 * 本文件只依赖公开 API（FlowEngine/FakeSessionExecutor/VirtualClock），不触碰 test/index.js。
 */

import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'

import { cleanup, linearSessionFlow, tempDir } from './helpers.mjs'
import {
  FakeSessionExecutor,
  FlowEngine,
  VirtualClock,
  validateFlowDefinition,
} from '../index.js'

/** 构造一个已收口的 file-journal run（2 节点线性流）。 */
async function runToCompletion({ dir, runId }) {
  const flow = linearSessionFlow({ count: 2 })
  const fake = new FakeSessionExecutor({
    defaultBehavior: (args) => ({ kind: 'ok', output: { node: args.node.id } }),
  })
  const clock = new VirtualClock(0)
  const { flow: compiledFlow, graph } = validateFlowDefinition(flow)
  const engine = new FlowEngine({ executors: { default: fake, session: fake }, clock, journalDir: dir })
  const first = await engine.run({ flow: compiledFlow, graph, rawDsl: flow }, { runId })
  return { flow: compiledFlow, graph, rawDsl: flow, fake, clock, first }
}

/** 读取 journal 文件的所有条目（JSONL）。 */
function readJournalLines(dir, runId) {
  const file = path.join(dir, `${runId}.jsonl`)
  return fs
    .readFileSync(file, 'utf8')
    .split('\n')
    .filter((line) => line.trim() !== '')
    .map((line) => JSON.parse(line))
}

test('[A39] R-13：resume 已收口 run 连续 3 次成功、lock 不泄漏、节点不重跑', async (t) => {
  const dir = tempDir('flow-r13-a39-')
  t.after(() => cleanup(dir))
  const runId = 'R-m1-r13-a39'
  const { flow, graph, rawDsl, fake, clock, first } = await runToCompletion({ dir, runId })
  assert.equal(first.status, 'succeeded')

  const lockPath = path.join(dir, `${runId}.lock`)
  assert.equal(fs.existsSync(lockPath), false, '首次 run 收口后不应残留 lock')

  const callsBefore = fake.calls().length
  const resumedEventsBefore = readJournalLines(dir, runId).filter((e) => e.event === 'run/resumed').length

  for (let attempt = 1; attempt <= 3; attempt += 1) {
    const engine = new FlowEngine({ executors: { default: fake, session: fake }, clock, journalDir: dir })
    const resumed = await engine.resume({ flow, graph, rawDsl }, runId)
    assert.equal(resumed.status, 'succeeded', JSON.stringify(resumed.error))
    assert.equal(resumed.alreadyCompleted, true, `第 ${attempt} 次 resume 应 alreadyCompleted`)
    assert.equal(
      fs.existsSync(lockPath),
      false,
      `R-13：第 ${attempt} 次 resume 后 owner.lock 必须被清理（当前泄漏）`,
    )
  }

  assert.equal(fake.calls().length, callsBefore, '已完成节点不得重跑（执行器调用数不变）')

  const lines = readJournalLines(dir, runId)
  const resumedEventsAfter = lines.filter((e) => e.event === 'run/resumed').length
  assert.equal(resumedEventsAfter - resumedEventsBefore, 3, '每次 resume 各追加 1 条 run/resumed')

  // hash 链完整性：每条 prevHash 必须等于上一条 hash
  let prev = lines[0].prevHash
  for (const entry of lines) {
    assert.equal(entry.prevHash, prev, `hash 链断裂 seq=${entry.seq}`)
    prev = entry.hash
  }
})

test('[A40] R-13 反例：活跃 owner.lock → E_RUN_LOCKED（具名错误，不被吞）', async (t) => {
  const dir = tempDir('flow-r13-a40-')
  t.after(() => cleanup(dir))
  const runId = 'R-m1-r13-a40'
  const { flow, graph, rawDsl, fake, clock } = await runToCompletion({ dir, runId })

  // 伪造"活跃锁"：当前进程 pid 存活 → journal 的僵尸锁接管逻辑不会接管，必须报 E_RUN_LOCKED。
  const lockPath = path.join(dir, `${runId}.lock`)
  fs.writeFileSync(lockPath, JSON.stringify({ pid: process.pid, runId, at: 0 }))

  const engine = new FlowEngine({ executors: { default: fake, session: fake }, clock, journalDir: dir })
  await assert.rejects(
    () => engine.resume({ flow, graph, rawDsl }, runId),
    (error) => {
      assert.equal(error.code, 'E_RUN_LOCKED', `应透出 E_RUN_LOCKED，实际 ${error.code}`)
      return true
    },
  )

  // 清理后（模拟持锁进程退出）resume 必须成功——僵尸锁接管路径仍可用。
  fs.unlinkSync(lockPath)
  const engine2 = new FlowEngine({ executors: { default: fake, session: fake }, clock, journalDir: dir })
  const resumed = await engine2.resume({ flow, graph, rawDsl }, runId)
  assert.equal(resumed.status, 'succeeded')
  assert.equal(resumed.alreadyCompleted, true)
  assert.equal(fs.existsSync(lockPath), false)
})

test('[A40b] R-13 反例：僵尸锁（pid 不存在）可被接管', async (t) => {
  const dir = tempDir('flow-r13-a40b-')
  t.after(() => cleanup(dir))
  const runId = 'R-m1-r13-a40b'
  const { flow, graph, rawDsl, fake, clock } = await runToCompletion({ dir, runId })

  const lockPath = path.join(dir, `${runId}.lock`)
  // 用一个几乎不可能存活的 pid（ESRCH → stale → 接管）
  fs.writeFileSync(lockPath, JSON.stringify({ pid: 2 ** 30, runId, at: 0 }))

  const engine = new FlowEngine({ executors: { default: fake, session: fake }, clock, journalDir: dir })
  const resumed = await engine.resume({ flow, graph, rawDsl }, runId)
  assert.equal(resumed.status, 'succeeded')
  assert.equal(resumed.alreadyCompleted, true)
  assert.equal(fs.existsSync(lockPath), false, '僵尸锁接管后必须清理')
})
