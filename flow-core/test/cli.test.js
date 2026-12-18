/**
 * CLI 端到端用例（含**真实进程 kill + 新进程 resume**，对应 task-4 验收项 5 / docs/05 A22）。
 */

import test from 'node:test'
import assert from 'node:assert/strict'
import { spawn, spawnSync } from 'node:child_process'
import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

import { tempDir, cleanup, readExample } from './helpers.mjs'

const NODE_BIN = process.execPath
const CLI = fileURLToPath(new URL('../cli.mjs', import.meta.url))
const FLOW_CORE_DIR = fileURLToPath(new URL('..', import.meta.url))
const DEMO_FLOW = fileURLToPath(new URL('../examples/demo.flow.json', import.meta.url))
const INVALID_FLOW = fileURLToPath(new URL('../examples/invalid-cycle.flow.json', import.meta.url))

/** 同步执行 CLI。 */
function runCli(args, options = {}) {
  const result = spawnSync(NODE_BIN, [CLI, ...args], {
    cwd: options.cwd ?? FLOW_CORE_DIR,
    encoding: 'utf8',
    timeout: options.timeout ?? 30_000,
  })
  return { status: result.status, stdout: result.stdout ?? '', stderr: result.stderr ?? '' }
}

/** 解析 stdout JSONL。 */
function parseJsonl(text) {
  return text
    .split('\n')
    .map((line) => line.trim())
    .filter((line) => line !== '')
    .map((line) => JSON.parse(line))
}

/** 找到目录下唯一的 run journal 文件名（runId）。 */
function findRunId(journalDir) {
  const names = fs.readdirSync(journalDir).filter((name) => name.startsWith('run-') && name.endsWith('.jsonl'))
  assert.equal(names.length, 1, `期望 1 个 run journal，实际：${names.join(', ')}`)
  return names[0].slice(0, -'.jsonl'.length)
}

/** 读取 journal 记录（容忍末行不完整）。 */
function readJournalRecords(journalDir, runId) {
  const file = path.join(journalDir, `${runId}.jsonl`)
  return fs
    .readFileSync(file, 'utf8')
    .split('\n')
    .map((line) => line.trim())
    .filter((line) => line !== '')
    .map((line) => {
      try {
        return JSON.parse(line)
      } catch {
        return null
      }
    })
    .filter(Boolean)
}

/** 轮询等待条件成立（跨进程 kill 演示用）。 */
async function waitFor(predicate, { timeoutMs = 15_000, intervalMs = 50, label = 'condition' } = {}) {
  const start = Date.now()
  for (;;) {
    if (predicate()) return
    if (Date.now() - start > timeoutMs) throw new Error(`等待超时：${label}`)
    await new Promise((resolve) => setTimeout(resolve, intervalMs))
  }
}

test('[CLI] run demo 流程：退出码 0、stdout 事件 JSONL、journal 与执行器调用日志落盘', () => {
  const dir = tempDir('flow-cli-run-')
  try {
    const journalDir = path.join(dir, 'journal')
    const result = runCli(['run', DEMO_FLOW, '--journal', journalDir, '--delay-scale', '0'])
    assert.equal(result.status, 0, `stderr=${result.stderr}`)
    const events = parseJsonl(result.stdout)
    assert.ok(events.length > 10, `事件太少：${events.length}`)
    assert.ok(events.some((event) => event.type === 'run/created'))
    assert.ok(events.some((event) => event.type === 'node/settled' && event.nodeId === 'polish'))
    assert.ok(events.some((event) => event.type === 'run/ended'))
    const runId = findRunId(journalDir)
    const journalText = fs.readFileSync(path.join(journalDir, `${runId}.jsonl`), 'utf8')
    assert.ok(journalText.includes('"node/settled"'))
    const invocations = fs
      .readFileSync(path.join(journalDir, 'executor-invocations.jsonl'), 'utf8')
      .trim()
      .split('\n')
      .map((line) => JSON.parse(line))
    // 3 个串联 session + 条件真分支 1 个 = 4 次会话节点调用（shorten 被跳过）
    assert.deepEqual(invocations.map((item) => item.nodeId), ['draft', 'expand', 'review', 'polish'])
    // stderr 人类摘要 + 结果
    assert.ok(result.stderr.includes('status=succeeded'))
    assert.ok(result.stderr.includes('"branch":"polish"'))
  } finally {
    cleanup(dir)
  }
})

test('[CLI] 非法 DSL：退出码 3，stderr 输出结构化 violations（一次列全）', () => {
  const dir = tempDir('flow-cli-bad-')
  try {
    const result = runCli(['run', INVALID_FLOW, '--journal', path.join(dir, 'journal')])
    assert.equal(result.status, 3, `stdout=${result.stdout} stderr=${result.stderr}`)
    const payload = JSON.parse(result.stderr.trim().split('\n').pop())
    assert.equal(payload.ok, false)
    assert.ok(typeof payload.error.code === 'string' && payload.error.code.startsWith('E_'))
    const violations = payload.error.details?.violations ?? []
    assert.ok(violations.length >= 3, `violations=${JSON.stringify(violations)}`)
    const codes = new Set(violations.map((item) => item.code))
    assert.ok(codes.has('EDGE_TARGET_MISSING'))
    assert.ok(codes.has('CYCLE'))
    assert.ok(codes.has('UNREACHABLE'))
  } finally {
    cleanup(dir)
  }
})

test('[CLI] inspect / verify：只读 journal，hash 链校验通过', () => {
  const dir = tempDir('flow-cli-inspect-')
  try {
    const journalDir = path.join(dir, 'journal')
    const run = runCli(['run', DEMO_FLOW, '--journal', journalDir, '--delay-scale', '0', '--quiet'])
    assert.equal(run.status, 0, run.stderr)
    const runId = findRunId(journalDir)
    const verify = runCli(['verify', runId, '--journal', journalDir])
    assert.equal(verify.status, 0, verify.stderr)
    const verifyPayload = JSON.parse(verify.stdout.trim())
    assert.equal(verifyPayload.ok, true)
    assert.ok(verifyPayload.entries > 10)
    const inspect = runCli(['inspect', runId, '--journal', journalDir, '--verify'])
    assert.equal(inspect.status, 0, inspect.stderr)
    const lines = parseJsonl(inspect.stdout)
    assert.ok(lines.some((line) => line.verify !== undefined && line.verify.ok === true))
    assert.ok(lines.some((line) => line.event === 'run/created'))
    const summary = JSON.parse(inspect.stderr.trim().split('\n').pop())
    assert.equal(summary.status, 'succeeded')
    assert.equal(summary.nodes.draft.status, 'succeeded')
  } finally {
    cleanup(dir)
  }
})

test('[CLI] --set 覆盖变量 → 条件走另一分支（shorten）', () => {
  const dir = tempDir('flow-cli-set-')
  try {
    const journalDir = path.join(dir, 'journal')
    const result = runCli(['run', DEMO_FLOW, '--journal', journalDir, '--delay-scale', '0', '--set', 'minReviewLen=9999'])
    assert.equal(result.status, 0, result.stderr)
    const events = parseJsonl(result.stdout)
    const polishEdge = events.find(
      (event) => event.type === 'edge/selected' && event.payload.from === 'check' && event.payload.to === 'polish',
    )
    assert.ok(polishEdge, '缺少 check→polish 的边选择事件')
    assert.equal(polishEdge.payload.selected, false)
    assert.ok(result.stderr.includes('"branch":"shorten"'))
  } finally {
    cleanup(dir)
  }
})

test('[CLI/kill+resume] 真实进程崩溃后新进程 resume：已完成节点不重跑、run 收口', async () => {
  const dir = tempDir('flow-cli-crash-')
  const journalDir = path.join(dir, 'journal')
  const child = spawn(NODE_BIN, [CLI, 'run', DEMO_FLOW, '--journal', journalDir, '--delay-scale', '0.6'], {
    cwd: FLOW_CORE_DIR,
    stdio: ['ignore', 'pipe', 'pipe'],
  })
  let childStdout = ''
  let childStderr = ''
  child.stdout.on('data', (chunk) => {
    childStdout += chunk
  })
  child.stderr.on('data', (chunk) => {
    childStderr += chunk
  })
  const closed = new Promise((resolve) => child.on('close', (code, signal) => resolve({ code, signal })))

  try {
    // 等 draft 节点成功落账（此时 expand 正在执行）→ 强杀进程模拟崩溃
    await waitFor(
      () => {
        if (!fs.existsSync(journalDir)) return false
        const runFiles = fs.readdirSync(journalDir).filter((name) => name.startsWith('run-') && name.endsWith('.jsonl'))
        if (runFiles.length === 0) return false
        const records = readJournalRecords(journalDir, runFiles[0].slice(0, -'.jsonl'.length))
        return records.some(
          (record) =>
            record.event === 'node/settled' &&
            record.payload?.nodeId === 'draft' &&
            record.payload?.status === 'succeeded',
        )
      },
      { label: 'draft 节点 settled 落账' },
    )
    child.kill('SIGKILL')
    await closed
    // 崩溃后应遗留 owner.lock（验证 resume 的接管路径：pid 已死 → 允许接管）
    assert.ok(
      fs.readdirSync(journalDir).some((name) => name.endsWith('.lock')),
      '崩溃后应遗留 owner.lock',
    )
    const runId = findRunId(journalDir)

    // 新进程 resume（--delay-scale 0.01 加速收尾）
    const resumed = runCli(['run', DEMO_FLOW, '--journal', journalDir, '--resume', runId, '--delay-scale', '0.01'])
    assert.equal(resumed.status, 0, `resume stderr=${resumed.stderr}`)
    const resumedEvents = parseJsonl(resumed.stdout)
    assert.ok(resumedEvents.some((event) => event.type === 'run/resumed'))
    assert.ok(resumedEvents.some((event) => event.type === 'run/ended'))

    // 执行器调用日志：draft 只被调用 1 次（幂等）；expand 因崩溃可能 1~2 次（at-least-once）
    const invocations = fs
      .readFileSync(path.join(journalDir, 'executor-invocations.jsonl'), 'utf8')
      .trim()
      .split('\n')
      .map((line) => JSON.parse(line))
    assert.equal(invocations.filter((item) => item.nodeId === 'draft').length, 1, 'draft 不得重复执行')
    assert.ok(invocations.filter((item) => item.nodeId === 'expand').length >= 1)
    assert.ok(invocations.filter((item) => item.nodeId === 'review').length >= 1)
    // journal 终态 + hash 链完整
    const verify = runCli(['verify', runId, '--journal', journalDir])
    assert.equal(verify.status, 0, verify.stderr)
    assert.equal(JSON.parse(verify.stdout.trim()).ok, true)
    const inspect = runCli(['inspect', runId, '--journal', journalDir])
    const summary = JSON.parse(inspect.stderr.trim().split('\n').pop())
    assert.equal(summary.status, 'succeeded')
    assert.equal(summary.nodes.draft.status, 'succeeded')
    assert.equal(summary.nodes.review.status, 'succeeded')
  } finally {
    try {
      child.kill('SIGKILL')
    } catch {
      /* 已退出 */
    }
    cleanup(dir)
  }
})
