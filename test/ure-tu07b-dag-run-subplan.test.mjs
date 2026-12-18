/**
 * T-U07b 离线端到端冒烟（本任务唯一新增文件）：经插件工具面 `dag_run` 把带子计划的样例流程真正跑起来。
 *
 * 背景：T-U07b（内核 a77cbc7，session 节点 config.subplan 递归一层、账本 plan/opened|plan/closed、
 * 子层节点事件带 payload.path）与 T-U14b（面板 projectSubplans）各只有单侧用例——本文件补
 * 「经插件工具面真跑」的整条链离线冒烟（真机下周做）。
 *
 * 用例（S1–S5）：
 *   S1 dag_run 跑样例 → succeeded；plan/opened / plan/closed 各恰一条；子层节点事件都带 payload.path
 *   S2 dag_status 读回 → 根层 nodes 只含根层节点且状态正确；panel-view.projectSubplans 处理同一本
 *      账本 → 得到子计划分组及其子节点
 *   S3 子节点失败 + onChildFailed:'fail' → run failed（错误码按 evidence/ure/P1/T-U07b/README.md
 *      U-36b 口径 E_SESSION_FAILED）；plan/closed 仍恰一条
 *   S4 同上但 onChildFailed:'degrade' → run completed_with_errors；plan/closed 恰一条
 *   S5 同一流程经 flow_run（flow 面）→ E_DSL_INVALID（子计划仅 dag 面支持）
 *
 * 装配方式照抄 test/ure-dag-tools.test.mjs 的 makeHarness 搭法
 * （engineResolver → flow-core/index.js 适配层 + createRunSlotContext 共池 + 临时 journal 目录）；
 * 会话执行器为注入式假执行器，session 节点返回确定性的 ```json 围栏输出。
 * 样例流程只读自 examples/ure-recur-demo.flow.json；S3/S4 的差异在测试内深拷贝改字段，不改样例文件。
 */
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { test } from 'node:test'
import { mkdtemp, rm } from 'node:fs/promises'
import { fileURLToPath } from 'node:url'

import { createFlowTools, createDagTools, createRunSlotContext } from '../lib/tools.js'
import { projectSubplans } from '../lib/panel-view.js'
import * as flowCore from '../flow-core/index.js'

const HERE = path.dirname(fileURLToPath(import.meta.url))
const SAMPLE_FLOW_PATH = path.resolve(HERE, '../examples/ure-recur-demo.flow.json')

/** 样例流程只读输入（每次返回新对象，测试可安全深拷贝修改）。 */
function sampleFlow() {
  return JSON.parse(fs.readFileSync(SAMPLE_FLOW_PATH, 'utf8'))
}

/**
 * 确定性假会话执行器（注入契约 `run(nodeSpec, input, scope)`，同 ure-dag-tools 的 makeFakeExecutor）：
 * - session 节点返回确定性的 ```json 围栏输出（走抽取阶梯 fenced-json 级）；
 * - failNodeIds 中的节点返回 E_SESSION_FAILED（模拟子节点失败）。
 */
function makeSmokeExecutor({ failNodeIds = new Set() } = {}) {
  const outputs = {
    lead: '```json\n{"outline":["要点一","要点二","要点三"]}\n```',
    writer: '```json\n{"draft":["展开一","展开二","展开三"]}\n```',
    checker: '```json\n{"verdict":"pass","note":"ok"}\n```',
  }
  return {
    async run(nodeSpec, _input, scope) {
      const runId = scope?.runId ?? 'unknown'
      const nodeId = nodeSpec?.id ?? 'unknown'
      const sessionId = `fake:${runId}:${nodeId}`
      if (failNodeIds.has(nodeId)) {
        return {
          sessionId,
          stopReason: 'error',
          error: { code: 'E_SESSION_FAILED', message: `smoke child failure at ${nodeId}` },
        }
      }
      return { output: outputs[nodeId] ?? '```json\n{"ok":true}\n```', sessionId, stopReason: 'completed' }
    },
  }
}

/** 工具面夹具（照抄 ure-dag-tools.test.mjs 的 makeHarness 搭法，换成本任务的确定性执行器）。 */
async function makeSmokeHarness(executor) {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'ure-tu07b-smoke-'))
  const storageDir = path.join(workspace, '.dsh-flow')
  const engine = flowCore.createEngine({ executor, config: {} })
  const core = { ...engine, verifyJournal: flowCore.verifyJournal, engineInfo: { kind: 'flow-core' } }
  const logs = []
  const log = (message) => logs.push(String(message))
  const engineResolver = { get: async () => core }
  const config = { storageDir }
  const shared = createRunSlotContext({ config, log })
  const definitions = createFlowTools({ engineResolver, config, log, ports: {}, shared })
  const tools = new Map(definitions.map((definition) => [definition.name, definition]))
  for (const definition of createDagTools({ engineResolver, config, log, ports: {}, shared })) {
    tools.set(definition.name, definition)
  }
  const makeExec = (signal) => ({
    agent: { session: { id: 'ses-ure-tu07b' } },
    cwd: workspace,
    signal: signal ?? new AbortController().signal,
  })
  const call = (name) => (args, extra = {}) => tools.get(name).execute(args, makeExec(extra.signal))
  return {
    workspace,
    storageDir,
    logs,
    core,
    dagRun: call('dag_run'),
    dagStatus: call('dag_status'),
    run: call('flow_run'),
    /** 读回该 run 的账本（storageDir/runs/<runId>.jsonl → 解析后的条目数组）。 */
    journalLines(runId) {
      const file = path.join(storageDir, 'runs', `${runId}.jsonl`)
      return fs
        .readFileSync(file, 'utf8')
        .split('\n')
        .filter((line) => line.trim() !== '')
        .map((line) => JSON.parse(line))
    },
    async cleanup() {
      await rm(workspace, { recursive: true, force: true })
    },
  }
}

// ===================== S1 跑通 =====================

test('S1 dag_run 跑通样例子计划：succeeded + plan/opened/plan/closed 各恰一条 + 子层节点事件带 payload.path', async () => {
  const harness = await makeSmokeHarness(makeSmokeExecutor())
  try {
    const result = await harness.dagRun({ flow: sampleFlow(), runId: 'R-TU07B-S1' })
    assert.equal(result.status, 'succeeded', `dag_run 应 succeeded：${JSON.stringify(result.error ?? result.errorCode ?? {})}`)

    const entries = harness.journalLines('R-TU07B-S1')
    const opened = entries.filter((entry) => entry.event === 'plan/opened')
    const closed = entries.filter((entry) => entry.event === 'plan/closed')
    assert.equal(opened.length, 1, 'plan/opened 恰好一条')
    assert.equal(closed.length, 1, 'plan/closed 恰好一条')
    assert.equal(opened[0].payload.path, '/lead', '子计划路径 = /<子计划宿主节点id>')
    assert.equal(closed[0].payload.path, '/lead')

    // 子层节点事件（writer/checker）都带 payload.path，且等于子计划路径 /lead
    for (const nodeId of ['writer', 'checker']) {
      const childEvents = entries.filter(
        (entry) => typeof entry.event === 'string' && entry.event.startsWith('node/') && entry.payload?.nodeId === nodeId,
      )
      assert.ok(childEvents.length >= 2, `${nodeId} 应至少有 node/start 与 node/settled 两条事件，实得 ${childEvents.length}`)
      for (const entry of childEvents) {
        assert.equal(typeof entry.payload.path, 'string', `${entry.event}/${nodeId} 须带 payload.path`)
        assert.equal(entry.payload.path, '/lead', `${entry.event}/${nodeId} 子层 path = /<节点id>（/lead）`)
      }
    }
    // 根层宿主节点事件 path = '/'
    const leadStart = entries.find((entry) => entry.event === 'node/start' && entry.payload?.nodeId === 'lead')
    assert.ok(leadStart, '根层 lead 须有 node/start')
    assert.equal(leadStart.payload.path, '/', '根层事件 path = /')

    // 序：plan/opened < 子层 node/start < plan/closed
    const seqOf = (entry) => (Number.isFinite(entry?.seq) ? entry.seq : -1)
    const childStart = entries.find(
      (entry) => entry.event === 'node/start' && entry.payload?.nodeId === 'writer',
    )
    assert.ok(seqOf(opened[0]) < seqOf(childStart), 'plan/opened 先于子层 node/start')
    assert.ok(seqOf(childStart) < seqOf(closed[0]), '子层 node/start 先于 plan/closed')
  } finally {
    await harness.cleanup()
  }
})

// ===================== S2 读回 =====================

test('S2 读回：dag_status 根层 nodes 只含根层节点且状态正确；projectSubplans 得子计划分组及子节点', async () => {
  const harness = await makeSmokeHarness(makeSmokeExecutor())
  try {
    const runId = 'R-TU07B-S2'
    const result = await harness.dagRun({ flow: sampleFlow(), runId })
    assert.equal(result.status, 'succeeded', JSON.stringify(result.error ?? result.errorCode ?? {}))

    const statusResult = await harness.dagStatus({ runId })
    assert.equal(statusResult.status, 'succeeded')
    const rootIds = (statusResult.nodes ?? []).map((node) => node.id)
    assert.deepEqual([...rootIds].sort(), ['end', 'lead', 'start'], '根层 nodes 只含根层节点')
    assert.equal(rootIds.includes('writer'), false, '子计划节点不得出现在根层 nodes')
    assert.equal(rootIds.includes('checker'), false, '子计划节点不得出现在根层 nodes')
    for (const node of statusResult.nodes) {
      assert.equal(node.status, 'succeeded', `根层节点 ${node.id} 状态应为 succeeded`)
    }

    // 同一本账本 → panel-view.projectSubplans（T-U14b）得子计划分组及其子节点
    const entries = harness.journalLines(runId)
    const subplans = projectSubplans(entries)
    assert.equal(subplans.length, 1, '恰好一个子计划分组')
    assert.equal(subplans[0].path, '/lead')
    assert.equal(subplans[0].parentNodeId, 'lead')
    assert.equal(subplans[0].status !== 'open', true, '子计划已收口（plan/closed 已落）')
    const childIds = subplans[0].nodes.map((node) => node.id)
    assert.ok(childIds.includes('writer'), `子计划分组应含子节点 writer，实得 ${JSON.stringify(childIds)}`)
    assert.ok(childIds.includes('checker'), `子计划分组应含子节点 checker，实得 ${JSON.stringify(childIds)}`)
    const writerRow = subplans[0].nodes.find((node) => node.id === 'writer')
    assert.equal(writerRow.status, 'succeeded', '子节点 writer 投影状态正确')
  } finally {
    await harness.cleanup()
  }
})

// ===================== S3 子失败 fail =====================

test('S3 子计划子节点失败 + onChildFailed:fail → run failed（README U-36b 口径 E_SESSION_FAILED）+ plan/closed 恰一条', async () => {
  const harness = await makeSmokeHarness(makeSmokeExecutor({ failNodeIds: new Set(['checker']) }))
  try {
    const flow = sampleFlow()
    const lead = flow.nodes.find((node) => node.id === 'lead')
    assert.equal(lead.config.onChildFailed, 'fail', '样例缺省 onChildFailed 即 fail（S3 直接用样例）')
    const result = await harness.dagRun({ flow, runId: 'R-TU07B-S3' })
    assert.equal(result.status, 'failed', `子失败 fail 策略下 run 应 failed，实得 ${result.status}`)
    assert.equal(result.errorCode, 'E_SESSION_FAILED', '错误码按 evidence/ure/P1/T-U07b/README.md U-36b 口径')

    const entries = harness.journalLines('R-TU07B-S3')
    const opened = entries.filter((entry) => entry.event === 'plan/opened')
    const closed = entries.filter((entry) => entry.event === 'plan/closed')
    assert.equal(opened.length, 1, 'plan/opened 仍恰一条')
    assert.equal(closed.length, 1, 'plan/closed 仍恰一条')
    assert.equal(closed[0].payload.path, '/lead')
    assert.equal(closed[0].payload.status, 'failed')
    assert.equal(closed[0].payload.closedReason, 'node-failed')
    assert.equal(closed[0].payload.error?.code, 'E_SESSION_FAILED', 'plan/closed 携带子失败错误码（U-36b）')

    // 父节点 lead 落 failed + childFailure 留痕（U-36b 形状：error.details 携带 policy/childFailure）
    const leadSettled = entries.find(
      (entry) => entry.event === 'node/settled' && entry.payload?.nodeId === 'lead' && entry.payload?.path === '/',
    )
    assert.ok(leadSettled, '根层 lead 须有 node/settled')
    assert.equal(leadSettled.payload.status, 'failed')
    assert.equal(leadSettled.payload.error?.code, 'E_SESSION_FAILED')
    assert.equal(leadSettled.payload.error?.details?.policy, 'fail', 'childFailure 留痕：policy=fail')
    assert.equal(leadSettled.payload.error?.details?.childFailure?.code, 'E_SESSION_FAILED')
    assert.equal(leadSettled.payload.error?.details?.childFailure?.childPath, '/lead', 'childFailure 留痕：childPath=/lead')
    assert.equal(leadSettled.payload.error?.details?.childFailure?.childStatus, 'failed')
    assert.equal(leadSettled.payload.error?.details?.statusDetail, 'child-failed')
  } finally {
    await harness.cleanup()
  }
})

// ===================== S4 子失败 degrade =====================

test('S4 子计划子节点失败 + onChildFailed:degrade → run completed_with_errors + plan/closed 恰一条', async () => {
  const harness = await makeSmokeHarness(makeSmokeExecutor({ failNodeIds: new Set(['checker']) }))
  try {
    const flow = sampleFlow() // 深拷贝后改字段，不改样例文件
    const lead = flow.nodes.find((node) => node.id === 'lead')
    lead.config.onChildFailed = 'degrade'
    const result = await harness.dagRun({ flow, runId: 'R-TU07B-S4' })
    assert.equal(
      result.status,
      'completed_with_errors',
      `子失败 degrade 策略下 run 应 completed_with_errors，实得 ${result.status}（${JSON.stringify(result.error ?? result.errorCode ?? {})}）`,
    )

    const entries = harness.journalLines('R-TU07B-S4')
    const opened = entries.filter((entry) => entry.event === 'plan/opened')
    const closed = entries.filter((entry) => entry.event === 'plan/closed')
    assert.equal(opened.length, 1, 'plan/opened 恰一条')
    assert.equal(closed.length, 1, 'plan/closed 恰一条')
    assert.equal(closed[0].payload.path, '/lead')
    assert.equal(closed[0].payload.status, 'failed', 'U-36c：plan/closed 仍按子失败收口')
    assert.equal(closed[0].payload.closedReason, 'node-failed')

    // 父节点 lead 不 failed（degrade 吞子失败但如实降级留痕；U-36c 形状：childFailure 在 payload 根）
    const leadSettled = entries.find(
      (entry) => entry.event === 'node/settled' && entry.payload?.nodeId === 'lead' && entry.payload?.path === '/',
    )
    assert.ok(leadSettled, '根层 lead 须有 node/settled')
    assert.equal(leadSettled.payload.status, 'succeeded', 'degrade：父节点不 failed（README U-36c）')
    assert.equal(leadSettled.payload.statusDetail, 'degraded', 'degrade：父节点如实降级留痕 statusDetail=degraded')
    assert.equal(leadSettled.payload.childFailure?.childPath, '/lead', 'childFailure 留痕：childPath=/lead')
    assert.equal(leadSettled.payload.childFailure?.childStatus, 'failed')
    assert.equal(leadSettled.payload.childFailure?.code, 'E_SESSION_FAILED')
  } finally {
    await harness.cleanup()
  }
})

// ===================== S5 flow 面拒绝 =====================

test('S5 同一带子计划流程经 flow_run（flow 面）→ E_DSL_INVALID（子计划仅 dag 面支持）', async () => {
  const harness = await makeSmokeHarness(makeSmokeExecutor())
  try {
    const flowResult = await harness.run({ flow: sampleFlow(), runId: 'R-TU07B-S5' })
    const code = flowResult?.error?.code ?? flowResult?.errorCode ?? null
    assert.equal(code, 'E_DSL_INVALID', `flow 面应拒子计划 DSL，实得 ${JSON.stringify(flowResult).slice(0, 400)}`)
  } finally {
    await harness.cleanup()
  }
})
