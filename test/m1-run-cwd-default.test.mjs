/**
 * 发现B修复回归（2026-11-20，台账 §8.9-2）：flow_run / flow_resume 缺省 cwd。
 *
 * 背景（evidence/m1/T-dogfood-prd/ v1 真机）：desktop host 工具执行上下文的 `exec.cwd`
 * 可能是 profile 目录；旧缺省 `exec?.cwd ?? process.cwd()` 导致节点子会话写盘落
 * `C:\Users\...\.dsh\profiles\desktop\...` 而非工作区（发现B）。
 * 宿主权威语义（dsh-subagent/lib/index.js:1633 resolveDirectory）：spec.cwd 绝对→原样生效；
 * 缺省→父会话工作目录。修复后缺省 cwd = `storage.runCwd`（ctx.workingDirectory.get(session)
 * → defaultDirectory → exec.cwd 的 resolveHostCwd 链），与存储根/journal runCwd 同源。
 *
 * 用例：
 *   1. flow_run 缺省 cwd = 宿主会话工作目录（workingDirectory.get），不再取 exec.cwd（修复主断言）；
 *   2. 显式 args.cwd 仍优先（既有语义锚，不回归）；
 *   3. workingDirectory 服务缺失 → 退化 exec.cwd（既有容错锚，不回归）；
 *   4. flow_resume（SUSPENDED→gate approve 重续）缺省 cwd 同语义（createFlowTools + 真
 *      session-executor + 可控 approvalPort；干净 FAILED run 是终态不重试，故走挂起重续路径）。
 */
import { test } from 'node:test'
import assert from 'node:assert/strict'
import os from 'node:os'
import path from 'node:path'
import { mkdtemp, rm } from 'node:fs/promises'

import { apply } from '../index.js'
import { createFlowTools } from '../lib/tools.js'
import { createSessionExecutor } from '../lib/session-executor.js'
import * as flowCore from '../flow-core/index.js'

// ===================== 夹具（apply 全链 harness 对齐 m1-storage.test.mjs） =====================

/** a→b 两个 session 节点。 */
function abFlow() {
  return {
    dslVersion: '0.1',
    id: 'm1.cwdfix.ab',
    nodes: [
      {
        id: 'a',
        type: 'session',
        input: { prompt: '节点a：回答 ok' },
        output: {
          var: 'nodeA',
          schema: {
            type: 'object',
            required: ['answer'],
            properties: { answer: { type: 'string' } },
          },
        },
      },
      {
        id: 'b',
        type: 'session',
        input: { prompt: '节点b：回答 ok' },
        output: {
          var: 'nodeB',
          schema: {
            type: 'object',
            required: ['answer'],
            properties: { answer: { type: 'string' } },
          },
        },
      },
    ],
    edges: [{ from: 'a', to: 'b' }],
  }
}

/** 捕获 startActivation spec 的假激活器（全部成功）。 */
function makeActivations() {
  const activations = []
  const startActivation = async (spec) => {
    activations.push(spec)
    return {
      childId: `child-${activations.length}`,
      result: Promise.resolve({ output: { answer: 'ok' }, stopReason: 'completed' }),
      dispose: async () => {},
    }
  }
  return { startActivation, activations }
}

function makeCtx({ startActivation, extraServices = {} } = {}) {
  const tools = new Map()
  const logs = []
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
      startActivation,
    },
    agents: { get: () => undefined },
    sessionQuery: { readSession: async () => ({}) },
    get: (key) => ({ jobs: { start() {} }, timer: { interval() {} } }[key]),
    effect: (fn) => fn(),
    logger: {
      info(message) {
        logs.push(String(message))
      },
      warn(message) {
        logs.push(String(message))
      },
    },
    ...extraServices,
  }
  return { ctx, tools, logs }
}

function execCtx(cwd, { agent = { session: { id: 'ses-parent-cwdfix' } } } = {}) {
  return { agent, cwd, signal: new AbortController().signal }
}

function makeTools(options = {}) {
  const { ctx, tools, logs } = makeCtx(options)
  apply(ctx, { engine: 'flow-core', nodeTimeoutMs: 5000, ...(options.config ?? {}) })
  return { tools, logs, ctx }
}

async function tempDir(prefix = 'm1-cwdfix-') {
  return mkdtemp(path.join(os.tmpdir(), prefix))
}

// ===================== ① 缺省 cwd = 宿主会话工作目录（修复主断言） =====================

test('[B-fix-1] flow_run 缺省 cwd = workingDirectory.get(session)（非 exec.cwd）：journal runCwd 与节点实际 cwd 同源', async () => {
  const workspace = await tempDir('m1-ws-')
  const profileDir = await tempDir('m1-profile-') // 模拟 desktop host 工具执行 cwd=profile 目录
  try {
    const { startActivation, activations } = makeActivations()
    const { tools } = makeTools({
      startActivation,
      extraServices: { workingDirectory: { get: () => workspace, defaultDirectory: workspace } },
    })
    // exec.cwd=profile（发现B复现姿势）；不传 args.cwd
    const result = await tools.get('flow_run').execute({ flow: abFlow(), runId: 'R-bfix-1' }, execCtx(profileDir))
    assert.equal(result?.status ?? result?.error?.code, 'succeeded', `run 应成功：${JSON.stringify(result?.error ?? result)}`)
    assert.equal(activations.length, 2, 'a/b 两节点各激活一次')
    const expected = path.resolve(workspace)
    for (const spec of activations) {
      assert.equal(spec?.cwd, expected, `节点子会话 cwd 必须是宿主会话工作目录（修复前缺陷：=${profileDir}）`)
      assert.notEqual(spec?.cwd, path.resolve(profileDir), '不得再取 exec.cwd=profile 目录（发现B）')
    }
    assert.equal(result.storage.runCwd, expected, 'journal/storage 记录的 runCwd 与节点实际 cwd 同源一致')
  } finally {
    await rm(workspace, { recursive: true, force: true })
    await rm(profileDir, { recursive: true, force: true })
  }
})

// ===================== ② 显式 args.cwd 优先（既有语义锚） =====================

test('[B-fix-2] 显式 args.cwd 仍优先且原样（resolve 后绝对路径）', async () => {
  const workspace = await tempDir('m1-ws-')
  const explicitDir = await tempDir('m1-explicit-')
  try {
    const { startActivation, activations } = makeActivations()
    const { tools } = makeTools({
      startActivation,
      extraServices: { workingDirectory: { get: () => workspace, defaultDirectory: workspace } },
    })
    const result = await tools
      .get('flow_run')
      .execute({ flow: abFlow(), runId: 'R-bfix-2', cwd: explicitDir }, execCtx(workspace))
    assert.equal(result?.status, 'succeeded')
    assert.equal(activations.length, 2)
    for (const spec of activations) {
      assert.equal(spec?.cwd, path.resolve(explicitDir), '显式 cwd 必须优先')
    }
  } finally {
    await rm(workspace, { recursive: true, force: true })
    await rm(explicitDir, { recursive: true, force: true })
  }
})

// ===================== ③ workingDirectory 缺失 → 退化 exec.cwd（容错锚） =====================

test('[B-fix-3] 无 workingDirectory 服务：缺省 cwd 退化 exec.cwd（既有容错不回归）', async () => {
  const workspace = await tempDir('m1-ws-')
  try {
    const { startActivation, activations } = makeActivations()
    const { tools } = makeTools({ startActivation })
    const result = await tools.get('flow_run').execute({ flow: abFlow(), runId: 'R-bfix-3' }, execCtx(workspace))
    assert.equal(result?.status, 'succeeded')
    assert.equal(activations.length, 2)
    for (const spec of activations) {
      assert.equal(spec?.cwd, path.resolve(workspace), '无服务时缺省 cwd=exec.cwd（resolveHostCwd 链尾）')
    }
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})

// ===================== ④ flow_resume（SUSPENDED→gate approve）缺省 cwd 同语义 =====================

/** gate→b：human_gate 挂起后 flow_resume{gate} 批准重续（干净 FAILED 是终态不重试，故走此路径）。 */
function gateFlow() {
  return {
    dslVersion: '0.1',
    id: 'm1.cwdfix.gate',
    nodes: [
      {
        id: 'g',
        type: 'human_gate',
        input: { prompt: '是否继续？', choices: ['approve', 'reject'] },
        timeoutMs: 3_600_000,
      },
      {
        id: 'b',
        type: 'session',
        input: { prompt: '节点b：回答 ok' },
        output: {
          var: 'nodeB',
          schema: {
            type: 'object',
            required: ['answer'],
            properties: { answer: { type: 'string' } },
          },
        },
      },
    ],
    edges: [{ from: 'g', to: 'b' }],
  }
}

/** 可控假 approvalPort（内核接口 request/verifyRef/available）：request 恒 pending；ref 由测试预铸。 */
function fakeApprovalPort() {
  const issued = new Map()
  return {
    available: () => true,
    async request() {
      return { kind: 'pending', ref: 'APR-CWDFIX-PENDING' }
    },
    verifyRef({ ref, gateId } = {}) {
      const found = issued.get(ref)
      if (found === undefined) return { valid: false, reason: 'approvalRef 未预铸（伪造或跨进程）' }
      if (found.gateId !== gateId) return { valid: false, reason: 'gateId 不匹配' }
      return { valid: true, source: found.source, decision: found.decision }
    },
    /** 预铸 ref（模拟宿主 approval 通道已出结果；唯一 mint 入口语义由 issued 表保证）。 */
    __mintApprove(gateId) {
      issued.set('APR-CWDFIX-APPROVE', { gateId, decision: 'approve', source: 'human' })
    },
  }
}

test('[B-fix-4] flow_resume 挂起重续：批准后新激活的 cwd = 宿主会话工作目录（同 flow_run 语义）', async () => {
  const workspace = await tempDir('m1-ws-')
  const profileDir = await tempDir('m1-profile-')
  try {
    const { startActivation, activations } = makeActivations()
    // 真 session-executor + 真 flow-core 引擎（createFlowTools 直连，与 m1-gate/m1-multi-run 同模式）
    const executor = createSessionExecutor({
      subagents: {
        startActivation,
        getProvider: (name) => (name === 'spawn' ? { name: 'spawn' } : undefined),
      },
      sessionQuery: { readSession: async () => ({}) },
      log: () => {},
    })
    assert.deepEqual(executor.check(), [], 'session-executor 端口检查应通过')
    const baseEngine = flowCore.createEngine({ executor, config: {} })
    const engine = { ...baseEngine, kind: 'flow-core', verifyJournal: flowCore.verifyJournal, engineInfo: { kind: 'flow-core' } }
    const approvalPort = fakeApprovalPort()
    const definitions = createFlowTools({
      engineResolver: { get: async () => engine },
      config: { storageDir: path.join(workspace, '.dsh-flow') },
      log: () => {},
      ports: { workingDirectory: { get: () => workspace, defaultDirectory: workspace }, approvalPort },
    })
    const tools = new Map(definitions.map((definition) => [definition.name, definition]))
    const exec = execCtx(profileDir) // 发现B复现姿势：exec.cwd=profile，不传 args.cwd

    // ① gate 挂起 → SUSPENDED（b 未激活）
    const suspended = await tools.get('flow_run').execute({ flow: gateFlow(), runId: 'R-bfix-4' }, exec)
    assert.equal(suspended?.status, 'suspended', `gate 应挂起：${JSON.stringify(suspended?.error ?? suspended)}`)
    assert.equal(activations.length, 0, '挂起时下游 b 尚未激活')
    const gateId = suspended?.gates?.[0]?.gateId
    assert.equal(typeof gateId, 'string', '快照应带 open gate id')

    // ② 预铸审批 ref（模拟宿主 approval 通道结果）→ flow_resume{gate} 批准重续
    approvalPort.__mintApprove(gateId)
    const resumed = await tools
      .get('flow_resume')
      .execute({ runId: 'R-bfix-4', gate: { gateId, decision: 'approve', approvalRef: 'APR-CWDFIX-APPROVE' } }, exec)
    assert.equal(resumed?.status, 'succeeded', `resume 应重续成功：${JSON.stringify(resumed?.error ?? resumed)}`)
    assert.equal(activations.length, 1, '批准后 b 激活一次')
    assert.equal(activations[0]?.cwd, path.resolve(workspace), 'flow_resume 缺省 cwd 与 flow_run 同源（修复前缺陷：=profile 目录）')
    assert.notEqual(activations[0]?.cwd, path.resolve(profileDir), '不得取 exec.cwd=profile（发现B）')
  } finally {
    await rm(workspace, { recursive: true, force: true })
    await rm(profileDir, { recursive: true, force: true })
  }
})
