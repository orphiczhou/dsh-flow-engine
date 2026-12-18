// URE/T-U06（K 侧补丁）：公开适配层 `createEngine().run({ queuedAt })` 透传内核 T-U02 槽位。
//
// 背景：T-U02 把 `queuedAt` 槽位做到 `FlowEngine.run(flowInput, options)` 层，但适配层
// `flow-core/index.js` 的 `run(request)` 未透传 → 插件层（执行槽排队观测）传入的入队时刻
// 到不了 `run/created.payload.queuedAt`。本文件锁定适配层透传 + 内核冻结，供 T-U06 插件侧
// `flow_run` / `flow_status` / `flow_resume` 三面同源读 queuedMs。
//
// 用例映射：U-39（`queuedMs` 与等待表读面字段存在且数值自洽）——K 侧存在性 / 冻结 / 不改写。
// mutation：去掉 index.js 透传行 → [适配层 正] 红。

import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { createEngine, verifyJournal } from '../index.js'

const t = (name, fn) => test(name, { timeout: 60_000 }, fn)

function makeExecutor(calls = []) {
  return {
    async run(nodeSpec, _input, scope) {
      calls.push({ runId: scope.runId, nodeId: nodeSpec.id })
      return {
        output: { ok: true, node: nodeSpec.id },
        sessionId: `sess:${scope.runId}:${nodeSpec.id}`,
        stopReason: 'completed',
      }
    },
  }
}

function flowOf(id) {
  return { id, dslVersion: '0.1', nodes: [{ id: 's1', type: 'session', input: { prompt: 'x' } }], edges: [] }
}

function makeWorkspace() {
  const storageDir = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'ure-tu06-')), '.dsh-flow')
  fs.mkdirSync(storageDir, { recursive: true })
  return storageDir
}

function journalFile(storageDir, runId) {
  return path.join(storageDir, 'runs', `${runId}.jsonl`)
}

function entriesOf(storageDir, runId) {
  return fs
    .readFileSync(journalFile(storageDir, runId), 'utf8')
    .split(/\r?\n/)
    .filter((line) => line.trim() !== '')
    .map((line) => JSON.parse(line))
}

function entryOf(entries, event) {
  return entries.filter((entry) => entry.event === event)
}

t('[适配层 正] createEngine().run({ queuedAt }) 透传 → run/created.payload.queuedAt 冻结为入队时刻', async () => {
  const storageDir = makeWorkspace()
  const calls = []
  const engine = createEngine({ executor: makeExecutor(calls), config: {} })
  const queuedAt = 1_700_000_000_000

  const result = await engine.run({ flow: flowOf('k1'), runId: 'R-TU06-K1', storageDir, queuedAt })

  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(calls.length, 1, '单节点 run 恰执行一次')
  const entries = entriesOf(storageDir, 'R-TU06-K1')
  const created = entryOf(entries, 'run/created')
  assert.equal(created.length, 1, 'run/created 恰一条')
  assert.equal(created[0].payload.queuedAt, queuedAt, '适配层必须把入队时刻交给内核冻结')
  assert.equal(verifyJournal(entries).ok, true, '账本 hash 链完整')

  const status = await engine.status({ runId: 'R-TU06-K1', storageDir })
  assert.equal(status.status, 'succeeded')
  assert.equal(typeof status.startedAt, 'string', 'status().startedAt 形状不变（ISO 字符串）')
})

t('[适配层 负] 未给 / 非有限数不透传 → 内核记 null（不编造入队时刻）', async () => {
  const storageDir = makeWorkspace()
  const engine = createEngine({ executor: makeExecutor(), config: {} })
  const cases = [
    { label: '未给', request: {} },
    { label: 'NaN', request: { queuedAt: Number.NaN } },
    { label: '字符串', request: { queuedAt: '1700000000000' } },
    { label: 'null', request: { queuedAt: null } },
    { label: '对象', request: { queuedAt: {} } },
  ]
  for (const [index, item] of cases.entries()) {
    const runId = `R-TU06-K2-${index}`
    const result = await engine.run({ flow: flowOf(`k2-${index}`), runId, storageDir, ...item.request })
    assert.equal(result.status, 'succeeded', `${item.label}：${JSON.stringify(result.error)}`)
    const created = entryOf(entriesOf(storageDir, runId), 'run/created')
    assert.equal(created[0].payload.queuedAt, null, `${item.label} → run/created.payload.queuedAt === null`)
  }
})

t('[适配层] resume 不改写冻结值：run/created 仍恰一条、queuedAt 不变', async () => {
  // 本例用已收口 run 的幂等重读验证冻结值不被改写；内核的 `run/started` 只在创建路径写入
  // （`flow-core/src/engine.js` 的 run/started 记录点），续跑路径不追加第二条——
  // 挂起 → resume 的端到端行为由插件用例 ⑪（test/ure-queued-ms.test.mjs）覆盖。
  const storageDir = makeWorkspace()
  const engine = createEngine({ executor: makeExecutor(), config: {} })
  const queuedAt = 1_700_000_000_500
  await engine.run({ flow: flowOf('k3'), runId: 'R-TU06-K3', storageDir, queuedAt })

  const resumed = await engine.resume({ runId: 'R-TU06-K3', storageDir })

  assert.equal(resumed.status, 'succeeded')
  assert.equal(resumed.alreadyCompleted, true, '已收口 run 的 resume = 幂等重读')
  const entries = entriesOf(storageDir, 'R-TU06-K3')
  const created = entryOf(entries, 'run/created')
  assert.equal(created.length, 1, 'resume 不得重写 run/created')
  assert.equal(created[0].payload.queuedAt, queuedAt, 'resume 不改写冻结的入队时刻')
  assert.equal(verifyJournal(entries).ok, true)
})
