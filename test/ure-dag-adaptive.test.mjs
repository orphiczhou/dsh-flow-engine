/**
 * D-08（T-U35）dag_subplan_run 插件侧回归。
 *
 * 覆盖：
 *   [P-D08-1] 工具面：createDagTools 返回 4 件套（含 dag_subplan_run）。
 *   [P-D08-2] 节点会话内调用 dag_subplan_run{plan}：子计划在父 run 账本执行、返回 {ok:true,status,planId,path,output}。
 *   [P-D08-3] 模板调用 dag_subplan_run{template}：从 orchestration.playbookDir 读取 flow 模板并执行。
 *   [P-D08-4] saveAs：成功落模板；再次同 id 不覆盖（saved:false + saveError E_PLAYBOOK_EXISTS）。
 *   [P-D08-5] 无效 plan：工具返回错误结果（不抛出到节点）。
 *
 * 夹具：真 flow-core 引擎 + 插件工具；执行器为受控 custom executor（节点内直接调用工具，不真起 DSH 会话）。
 */
import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { mkdtemp, rm, readFile } from 'node:fs/promises'

import { createDagTools, createRunSlotContext } from '../lib/tools.js'
import { savePlaybook, getPlaybook } from '../lib/orch-playbook.js'
import * as flowCore from '../flow-core/index.js'

function childPlan() {
  return {
    id: 'adaptive-child',
    title: 'adaptive-child',
    dslVersion: '0.1',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      {
        id: 'w',
        type: 'session',
        title: 'w',
        config: { executor: 'session', prompt: 'work' },
        io: { inputs: {}, outputs: { out: '@result' } },
      },
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'w' },
      { from: 'w', to: 'end' },
    ],
  }
}

function rootFlow() {
  return {
    id: 'adaptive-root',
    title: 'adaptive-root',
    dslVersion: '0.1',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      {
        id: 'auto',
        type: 'session',
        title: 'auto',
        config: { executor: 'session', prompt: 'orchestrate', subplan: { mode: 'adaptive', share: 0.5 } },
        io: { inputs: {}, outputs: { out: '@result' } },
      },
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: [
      { from: 'start', to: 'auto' },
      { from: 'auto', to: 'end' },
    ],
  }
}

class ToolCallingExecutor {
  constructor() {
    this.mode = 'ok'
    this.workspace = null
    this.callTool = null
    this.toolArgs = null
    this.toolResult = null
    this.toolError = null
    this.calls = []
  }

  reset(mode, toolArgs) {
    this.mode = mode
    this.toolArgs = toolArgs
    this.toolResult = null
    this.toolError = null
    this.calls = []
  }

  // createEngine 会把此 executor 包成 createBridgeExecutor：
  // 内核调用 executor.run(nodeSpec, executorInput, scope)
  async run(nodeSpec, _input, scope) {
    const nodeId = nodeSpec.id
    this.calls.push(nodeId)
    if (nodeId === 'w') {
      if (this.mode === 'child-fail') {
        return { sessionId: 'sess-w', stopReason: 'error', error: { code: 'E_SESSION_FAILED', message: 'child boom' } }
      }
      return { output: { from: 'w' }, sessionId: 'sess-w', stopReason: 'completed' }
    }
    if (nodeId === 'auto') {
      const sessionId = 'sess-auto'
      await scope.onSpawn(sessionId)
      const exec = {
        agent: { session: { id: sessionId } },
        cwd: this.workspace,
        signal: scope.signal,
      }
      try {
        this.toolResult = await this.callTool(this.toolArgs, exec)
      } catch (error) {
        this.toolError = { code: error?.code, message: error?.message }
      }
      return {
        output: { toolResult: this.toolResult, toolError: this.toolError },
        sessionId,
        stopReason: 'completed',
      }
    }
    return { output: { from: nodeId }, sessionId: `sess-${nodeId}`, stopReason: 'completed' }
  }
}

async function makeHarness() {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'ure-dag-adaptive-'))
  const storageDir = path.join(workspace, '.dsh-flow')
  const orchestration = { playbookDir: path.join(storageDir, 'playbooks') }
  const executor = new ToolCallingExecutor()
  executor.workspace = workspace
  const coreEngine = flowCore.createEngine({ executor, config: {} })
  const core = { ...coreEngine, verifyJournal: flowCore.verifyJournal, engineInfo: { kind: 'flow-core' } }
  const logs = []
  const log = (message) => logs.push(String(message))
  const shared = createRunSlotContext({ config: { storageDir, orchestration }, log })
  const definitions = createDagTools({
    engineResolver: { get: async () => core },
    config: { storageDir, orchestration },
    log,
    shared,
  })
  const tools = new Map(definitions.map((definition) => [definition.name, definition]))
  executor.callTool = (args, exec) => tools.get('dag_subplan_run').execute(args, exec)
  const rootExec = {
    agent: { session: { id: 'ses-root-d08' } },
    cwd: workspace,
    signal: new AbortController().signal,
  }
  return {
    workspace,
    storageDir,
    orchestration,
    executor,
    tools,
    logs,
    async dagRun(runId) {
      return tools.get('dag_run').execute({ flow: rootFlow(), runId }, rootExec)
    },
    journalLines(runId) {
      const file = path.join(storageDir, 'runs', `${runId}.jsonl`)
      if (!fs.existsSync(file)) return []
      return fs.readFileSync(file, 'utf8').split('\n').filter(Boolean).map((line) => JSON.parse(line))
    },
    cleanup: () => rm(workspace, { recursive: true, force: true }),
  }
}

test('[P-D08-1] createDagTools 返回含 dag_subplan_run 的四件套', async () => {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'ure-dag-adaptive-tools-'))
  try {
    const definitions = createDagTools({
      engineResolver: { get: async () => null },
      config: { storageDir: path.join(workspace, '.dsh-flow') },
      log: () => {},
    })
    assert.deepEqual(definitions.map((definition) => definition.name), ['dag_run', 'dag_status', 'dag_cancel', 'dag_subplan_run'])
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})

test('[P-D08-2] dag_subplan_run 在 adaptive 节点会话内执行子计划并返回结果', { timeout: 60_000 }, async () => {
  const h = await makeHarness()
  try {
    h.executor.reset('ok', { plan: childPlan(), vars: {} })
    const result = await h.dagRun('run-adaptive-plugin')
    assert.equal(result.status, 'succeeded')
    assert.equal(h.executor.toolError, null)
    assert.equal(h.executor.toolResult.ok, true)
    assert.equal(h.executor.toolResult.status, 'succeeded')
    assert.equal(h.executor.toolResult.planId, 'auto#1-1')
    assert.equal(h.executor.toolResult.path, '/auto-1')
    assert.equal(h.executor.toolResult.engineFace, 'dag')
    const entries = h.journalLines('run-adaptive-plugin')
    const opened = entries.find((entry) => entry.event === 'plan/opened')
    assert.ok(opened)
    assert.equal(opened.payload.origin, 'adaptive')
    assert.equal(opened.payload.path, '/auto-1')
    assert.equal(opened.payload.planId, 'auto#1-1')
    const closed = entries.find((entry) => entry.event === 'plan/closed')
    assert.ok(closed)
    assert.equal(closed.payload.status, 'succeeded')
  } finally {
    await h.cleanup()
  }
})

test('[P-D08-3] dag_subplan_run 从模板库读取 flow playbook 并执行', { timeout: 60_000 }, async () => {
  const h = await makeHarness()
  try {
    const saved = savePlaybook(
      h.orchestration,
      { id: 'tpl-child', name: 'child template', flow: childPlan(), pattern: 'custom', flowId: 'adaptive-child', nodeCount: 3 },
      { overwrite: false },
    )
    assert.equal(saved.ok, true)
    h.executor.reset('ok', { template: 'tpl-child', vars: {} })
    const result = await h.dagRun('run-adaptive-template')
    assert.equal(result.status, 'succeeded')
    assert.equal(h.executor.toolError, null)
    assert.equal(h.executor.toolResult.ok, true)
    assert.equal(h.executor.toolResult.status, 'succeeded')
    const entries = h.journalLines('run-adaptive-template')
    const opened = entries.find((entry) => entry.event === 'plan/opened')
    assert.ok(opened)
    assert.equal(opened.payload.templateId, 'tpl-child')
    assert.equal(opened.payload.origin, 'adaptive')
  } finally {
    await h.cleanup()
  }
})

test('[P-D08-4] dag_subplan_run saveAs 只在成功后保存模板且不覆盖既有 id', { timeout: 60_000 }, async () => {
  const h = await makeHarness()
  try {
    h.executor.reset('ok', { plan: childPlan(), vars: {}, saveAs: 'saved-child', title: '保存的子计划' })
    const first = await h.dagRun('run-adaptive-save-1')
    assert.equal(first.status, 'succeeded')
    assert.equal(h.executor.toolError, null)
    assert.equal(h.executor.toolResult.ok, true)
    assert.equal(h.executor.toolResult.saved, true)
    const loaded = getPlaybook(h.orchestration, 'saved-child')
    assert.equal(loaded.ok, true)
    assert.equal(loaded.record.name, '保存的子计划')
    assert.equal(loaded.record.flow.id, 'adaptive-child')
    const rendered = h.tools.get('dag_subplan_run').output.render({ saveAs: 'saved-child' }, h.executor.toolResult)
    assert.equal(rendered[0].type, 'text')
    assert.ok(rendered[0].text.includes('saved template saved-child'), `render 应展示保存结果：${rendered[0].text}`)

    // 第二次同 id：子计划仍成功，但 saveAs 不覆盖（saved:false + E_PLAYBOOK_EXISTS）
    h.executor.reset('ok', { plan: childPlan(), vars: {}, saveAs: 'saved-child' })
    const second = await h.dagRun('run-adaptive-save-2')
    assert.equal(second.status, 'succeeded')
    assert.equal(h.executor.toolError, null)
    assert.equal(h.executor.toolResult.ok, true)
    assert.equal(h.executor.toolResult.saved, false)
    assert.equal(h.executor.toolResult.saveError?.code, 'E_PLAYBOOK_EXISTS')
  } finally {
    await h.cleanup()
  }
})

test('[P-D08-5] dag_subplan_run 无效 plan 返回错误结果（不抛出到节点）', { timeout: 60_000 }, async () => {
  const h = await makeHarness()
  try {
    const fragment = { id: 'frag', dslVersion: '0.1', nodes: [{ id: 'w', type: 'session', config: { prompt: 'x' } }], edges: [] }
    h.executor.reset('ok', { plan: fragment, vars: {} })
    const result = await h.dagRun('run-adaptive-invalid')
    assert.equal(result.status, 'succeeded')
    assert.equal(h.executor.toolError, null)
    assert.equal(h.executor.toolResult.ok, false)
    assert.equal(h.executor.toolResult.error?.code, 'E_SUBPLAN_INVALID')
    const entries = h.journalLines('run-adaptive-invalid')
    assert.equal(entries.filter((entry) => entry.event === 'plan/opened').length, 0)
  } finally {
    await h.cleanup()
  }
})
