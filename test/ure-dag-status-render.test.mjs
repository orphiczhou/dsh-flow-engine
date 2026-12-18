/**
 * K-17（2026-12-13 真机发现，docs/22 §5）：`dag_status` 的模型可见渲染整段丢失。
 *
 * 现象：真机上模型调用 `dag_status` 后只复述 waiting / toolsAllowed，报不出 run 状态与节点行。
 * 根因：`lib/tools.js` 的 `renderDagStatus` 把 `renderRunSnapshot` 的**字符串**返回值当成内容数组取
 * `base[0]?.text` → 恒 undefined → 状态行整段丢失（`flow_run` / `flow_status` / `flow_resume` 三处调用点
 * 都是 `{ type: 'text', text: renderRunSnapshot(...) }`，只有 dag_status 写错）。
 *
 * 用例（R1–R4）——经插件工具面离线真跑样例流程，再走 `output.render` 取模型可见文本：
 *   R1 dag_status 渲染含状态行「dag_status <runId>: succeeded (…)」与节点行
 *   R2 dag_run 渲染含状态行，且首行标签是 dag_run（改前沿用缺省 flow_run 标签——同类纯展示缺陷）
 *   R3 子节点失败（onChildFailed:'fail'）→ dag_status 渲染是**整段快照**（状态行「: failed」+ 节点行 + error 行），
 *      不是一行「dag_status error …」（失败快照也带 ok:false + error，改前被错误分支截成一行）
 *   R4 未知 runId 的错误结果仍渲染成一行「dag_status error <code>: …」（T-U22 的具名直通不变）且不抛
 *   R5 样例 limits（K-18：nodeTimeoutMs / maxRunMs 在 HB-7 硬帽内）按声明落进 run/created.payload.limits
 *
 * 装配照抄 ure-tu07b-dag-run-subplan.test.mjs 的 makeSmokeHarness；样例只读自
 * examples/ure-recur-demo.flow.json。
 */
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { test } from 'node:test'
import { mkdtemp, rm } from 'node:fs/promises'
import { fileURLToPath } from 'node:url'

import { createDagTools, createRunSlotContext } from '../lib/tools.js'
import * as flowCore from '../flow-core/index.js'

const HERE = path.dirname(fileURLToPath(import.meta.url))
const SAMPLE_FLOW_PATH = path.resolve(HERE, '../examples/ure-recur-demo.flow.json')

function sampleFlow() {
  return JSON.parse(fs.readFileSync(SAMPLE_FLOW_PATH, 'utf8'))
}

function makeExecutor({ failNodeIds = new Set() } = {}) {
  const outputs = {
    lead: '```json\n{"outline":["要点一","要点二","要点三"]}\n```',
    writer: '```json\n{"draft":["展开一","展开二","展开三"]}\n```',
    checker: '```json\n{"verdict":"pass","note":"ok"}\n```',
  }
  return {
    async run(nodeSpec, _input, scope) {
      const nodeId = nodeSpec?.id ?? 'unknown'
      const sessionId = `fake:${scope?.runId ?? 'unknown'}:${nodeId}`
      if (failNodeIds.has(nodeId)) {
        return { sessionId, stopReason: 'error', error: { code: 'E_SESSION_FAILED', message: `failure at ${nodeId}` } }
      }
      return { output: outputs[nodeId] ?? '```json\n{"ok":true}\n```', sessionId, stopReason: 'completed' }
    },
  }
}

async function makeHarness(executor) {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'ure-dag-status-render-'))
  const storageDir = path.join(workspace, '.dsh-flow')
  const engine = flowCore.createEngine({ executor, config: {} })
  const core = { ...engine, verifyJournal: flowCore.verifyJournal, engineInfo: { kind: 'flow-core' } }
  const engineResolver = { get: async () => core }
  const config = { storageDir }
  const shared = createRunSlotContext({ config, log: () => {} })
  const tools = new Map()
  for (const definition of createDagTools({ engineResolver, config, log: () => {}, ports: {}, shared })) {
    tools.set(definition.name, definition)
  }
  const makeExec = () => ({ agent: { session: { id: 'ses-dag-status-render' } }, cwd: workspace, signal: new AbortController().signal })
  /** 模型可见渲染：内容数组 + 拼接文本。 */
  const renderOf = (name, value) => {
    const blocks = tools.get(name).output.render({}, value)
    return { blocks, text: blocks.map((block) => block?.text ?? '').join('\n') }
  }
  return {
    dagRun: (args) => tools.get('dag_run').execute(args, makeExec()),
    dagStatus: (args) => tools.get('dag_status').execute(args, makeExec()),
    renderOf,
    /** 读回该 run 的账本条目（storageDir/runs/<runId>.jsonl）。 */
    journalLines(runId) {
      return fs
        .readFileSync(path.join(storageDir, 'runs', `${runId}.jsonl`), 'utf8')
        .split('\n')
        .filter((line) => line.trim() !== '')
        .map((line) => JSON.parse(line))
    },
    async cleanup() {
      await rm(workspace, { recursive: true, force: true })
    },
  }
}

test('R1 dag_status 渲染含状态行与节点行（K-17 回归：改前状态行整段丢失）', async () => {
  const harness = await makeHarness(makeExecutor())
  try {
    const runId = 'R-K17-R1'
    const runResult = await harness.dagRun({ flow: sampleFlow(), runId })
    assert.equal(runResult.status, 'succeeded')
    const statusValue = await harness.dagStatus({ runId })
    assert.equal(statusValue.status, 'succeeded')
    const { blocks, text } = harness.renderOf('dag_status', statusValue)
    assert.ok(Array.isArray(blocks) && blocks.length > 0, '渲染结果是内容数组')
    for (const block of blocks) assert.equal(block.type, 'text', '每个内容块都是 text')
    assert.ok(
      text.includes(`dag_status ${runId}: succeeded (ure-recur-demo, engine=flow-core)`),
      `首块须含状态行，实得：${JSON.stringify(text.slice(0, 400))}`,
    )
    assert.ok(text.includes('- lead [session] succeeded'), '含根层节点行 lead')
    assert.ok(text.includes('- start [start] succeeded'), '含根层节点行 start')
  } finally {
    await harness.cleanup()
  }
})

test('R2 dag_run 渲染含状态行，且首行标签是 dag_run（改前误显示 flow_run）', async () => {
  const harness = await makeHarness(makeExecutor())
  try {
    const runId = 'R-K17-R2'
    const runResult = await harness.dagRun({ flow: sampleFlow(), runId })
    assert.equal(runResult.status, 'succeeded')
    const { text } = harness.renderOf('dag_run', runResult)
    assert.ok(text.includes(`dag_run ${runId}: succeeded (ure-recur-demo, engine=flow-core)`), `实得：${JSON.stringify(text.slice(0, 400))}`)
    assert.ok(!text.includes(`flow_run ${runId}:`), 'dag_run 的渲染不得再出现 flow_run 标签')
  } finally {
    await harness.cleanup()
  }
})

test('R3 子节点失败 → dag_status 渲染是整段快照（状态行 failed + 节点行 + error 行），不是一行错误', async () => {
  const harness = await makeHarness(makeExecutor({ failNodeIds: new Set(['writer']) }))
  try {
    const runId = 'R-K17-R3'
    const runResult = await harness.dagRun({ flow: sampleFlow(), runId })
    assert.equal(runResult.status, 'failed')
    const statusValue = await harness.dagStatus({ runId })
    assert.equal(statusValue.status, 'failed')
    assert.equal(statusValue.ok, false, '失败快照带 ok:false')
    const { text } = harness.renderOf('dag_status', statusValue)
    assert.ok(text.includes(`dag_status ${runId}: failed (`), `实得：${JSON.stringify(text.slice(0, 400))}`)
    assert.ok(text.includes('- lead [session] failed'), '含失败节点行 lead')
    assert.ok(text.includes('- start [start] succeeded'), '含已成功节点行 start')
    assert.ok(text.includes('error: E_SESSION_FAILED:'), '含 error 行与错误码')
    // dag_run 侧同一失败 run：同样是整段快照。
    const { text: runText } = harness.renderOf('dag_run', runResult)
    assert.ok(runText.includes(`dag_run ${runId}: failed (`), `实得：${JSON.stringify(runText.slice(0, 400))}`)
    assert.ok(runText.includes('- lead [session] failed'), 'dag_run 渲染含失败节点行')
  } finally {
    await harness.cleanup()
  }
})

test('R4 未知 runId 的错误结果仍渲染成一行「dag_status error <code>: …」且不抛', async () => {
  const harness = await makeHarness(makeExecutor())
  try {
    const statusValue = await harness.dagStatus({ runId: 'R-K17-UNKNOWN' })
    assert.notEqual(statusValue?.status, 'succeeded', '未知 run 不得报 succeeded')
    const { blocks, text } = harness.renderOf('dag_status', statusValue)
    assert.ok(Array.isArray(blocks) && blocks.length === 1, '错误结果渲染成单个内容块')
    assert.match(text, /^dag_status error E_[A-Z_]+: /, `须是具名错误行，实得：${JSON.stringify(text)}`)
    assert.ok(!text.includes('dag_status R-K17-UNKNOWN: succeeded'), '错误结果不得出现 succeeded 状态行')
  } finally {
    await harness.cleanup()
  }
})

test('R5 样例 limits 按声明落进 run/created.payload.limits 且在 HB-7 硬帽内（K-18：真机节点延迟 32–121s，样例必须自带足够预算）', async () => {
  const harness = await makeHarness(makeExecutor())
  try {
    const runId = 'R-K17-R5'
    await harness.dagRun({ flow: sampleFlow(), runId })
    const declared = sampleFlow().limits
    assert.equal(typeof declared?.nodeTimeoutMs, 'number', '样例声明了 limits.nodeTimeoutMs')
    // 真机实测（REALMACHINE-20261213-evening.md）：节点延迟 32–121s，节点超时 30s / 120s 都失败、600s 才稳——
    // 所以样例取 HB-7 硬帽值；这里只守住「不超过硬帽」，不再人为收紧。
    assert.ok(declared.nodeTimeoutMs > 0 && declared.nodeTimeoutMs <= 600000, '样例节点超时在 HB-7 硬帽内（≤ 600000ms）')
    assert.equal(typeof declared?.maxRunMs, 'number', '样例声明了 limits.maxRunMs')
    assert.ok(declared.maxRunMs > 0 && declared.maxRunMs <= 1800000, '样例墙钟在 HB-7 硬帽内（≤ 1800000ms）')
    assert.ok(declared.maxRunMs > declared.nodeTimeoutMs, '样例墙钟须大于单节点超时（递归样例 = lead 会话 + 子计划内串行会话节点）')
    const created = harness.journalLines(runId).find((entry) => entry.event === 'run/created')
    assert.ok(created, '账本有 run/created')
    assert.equal(created.payload.limits.defaultNodeTimeoutMs, declared.nodeTimeoutMs, '节点超时按样例声明落进账本')
    assert.equal(created.payload.limits.maxWallClockMs, declared.maxRunMs, '墙钟按样例声明落进账本')
  } finally {
    await harness.cleanup()
  }
})
