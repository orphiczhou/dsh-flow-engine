/**
 * 台账§8.8 发现A修复（2026-11-20）· human_gate 提示词模板渲染内核用例。
 *
 * 依据：docs/04 §18-D3 抽取阶梯 / template.js 宽容语义；session 执行器（executors.js bridge.run）
 * 与 gate 打开（engine.js _runGateAttempt）必须**同语义**渲染 {{vars.*}} / {{nodes.<id>.output}} /
 * {{flow.*}}；渲染发生在 gate 打开时刻 → gate/opened 记账、面板确认卡、审批请求三处同源。
 * 修复前行为（红）：gate.prompt 直传 config.prompt，面板出现未渲染 {{vars.*}}。
 *
 * 覆盖：
 *  - 同调用内 approve：审批请求 prompt 与 gate/opened 记账 prompt 均为渲染后文本；
 *  - pending → SUSPENDED → resume：挂起时面板可见 prompt 已渲染，resume 后记账文本不变（用户看到什么就记什么）；
 *  - 宽容语义：未解析占位符 → 空串（不 fail-closed，与 session 提示词一致）；
 *  - 回归护栏：无占位符的纯文本 prompt 原样透传（既有测试/存量流程零扰动）。
 */

import { test } from 'node:test'
import assert from 'node:assert/strict'

import { ERROR_CODES, FlowEngine, JOURNAL_EVENT, VirtualClock, createMemoryJournal, validateFlowDefinition } from '../index.js'

// ===================== 夹具（自包含；对齐 m1-gate.test.js 的最小子集） =====================

const startNode = () => ({ id: 'start', type: 'start', title: 'start' })
const endNode = () => ({ id: 'end', type: 'end', title: 'end', config: { value: { literal: 'done' } } })
const codeNode = (id, value) => ({ id, type: 'code', title: id, config: { expr: { literal: value } } })

/** start → a(code) → g(human_gate, prompt 可含模板) → end。 */
function promptFlow(prompt, options = {}) {
  const { timeoutMs = 3_600_000, variables } = options
  return {
    id: 'gpt-gate-flow',
    title: 'gpt-gate-flow',
    dslVersion: '0.1',
    ...(variables !== undefined ? { variables } : {}),
    nodes: [
      startNode(),
      codeNode('a', '甲方案'),
      { id: 'g', type: 'human_gate', title: 'g', config: { prompt, timeoutMs } },
      endNode(),
    ],
    edges: [
      { from: 'start', to: 'a' },
      { from: 'a', to: 'g' },
      { from: 'g', to: 'end' },
    ],
  }
}

/** 假执行器（本流程无 session 节点；仅满足引擎构造）。 */
const noopExecutor = { async run() { return { output: {}, stopReason: 'completed' } } }

/**
 * 假 approval 端口（对齐 m1-gate.test.js；decision / pending 两模式 + mint/verifyRef）。
 */
function approvalPort(options = {}) {
  const mode = options.mode ?? 'decision'
  const ref = options.ref ?? 'APR-1'
  const state = { calls: [], issued: new Map() }
  return {
    available: () => true,
    calls: state.calls,
    async request(request) {
      state.calls.push(request)
      if (mode === 'pending') return { kind: 'pending', ref: 'APR-PENDING' }
      state.issued.set(ref, { gateId: request.gateId, decision: 'approve', source: 'human' })
      return { kind: 'decision', decision: 'approve', source: 'human', ref }
    },
    mint(recordRef, value) {
      state.issued.set(recordRef, value)
    },
    verifyRef({ ref: queried, gateId }) {
      const found = state.issued.get(queried)
      if (!found) return { valid: false, reason: 'unknown approvalRef' }
      if (found.gateId !== gateId) return { valid: false, reason: 'gateId 不匹配' }
      return { valid: true, source: found.source, decision: found.decision }
    },
  }
}

function compiledInput(def) {
  const { flow, graph } = validateFlowDefinition(def)
  return { flow, graph, rawDsl: def }
}

async function runFlow(def, options = {}) {
  const clock = options.clock ?? new VirtualClock(1000, { stepMs: 0 })
  const engine =
    options.engine ??
    new FlowEngine({ executors: { default: noopExecutor, session: noopExecutor }, clock })
  const runId = options.runId ?? 'R-GPT-1'
  const request = { runId, journal: createMemoryJournal({ runId, recordVersion: 2, now: () => clock.now() }) }
  if (options.port !== undefined) request.approvalPort = options.port
  if (options.variables !== undefined) request.variables = options.variables
  const result = await engine.run(compiledInput(def), request)
  return { result, engine, journal: request.journal, clock, runId, input: compiledInput(def) }
}

function entriesOf(journal, event) {
  return journal.snapshot().filter((entry) => entry.event === event)
}

function lastPayload(journal, event) {
  const found = entriesOf(journal, event)
  return found.length > 0 ? found[found.length - 1].payload : null
}

// ===================== 用例 =====================

test('[发现A/同调用] gate 提示词渲染 {{vars}}/{{nodes}}/{{flow}} → 审批请求与 gate/opened 记账均为渲染后文本', async () => {
  const port = approvalPort()
  const runId = 'R-GPT-1'
  const { result, journal } = await runFlow(
    promptFlow('确认 {{vars.topic}}｜上游={{nodes.a.output.result}}｜run={{flow.runId}}', { variables: { topic: '上线部署' } }),
    { port, runId, variables: { topic: '上线部署' } },
  )
  assert.equal(result.status, 'succeeded')

  const expected = `确认 上线部署｜上游=甲方案｜run=${runId}`
  // 1) 审批请求（发往宿主 approval / 插件 UI 的确认卡）看到的是渲染后文本
  assert.equal(port.calls.length, 1)
  assert.equal(port.calls[0].prompt, expected, '审批请求 prompt 必须是渲染后文本')
  // 2) gate/opened 记账与请求同源（用户看到什么就记什么）
  const opened = lastPayload(journal, JOURNAL_EVENT.GATE_OPENED)
  assert.equal(opened.prompt, expected, 'gate/opened 记账 prompt 必须是渲染后文本')
  assert.ok(!opened.prompt.includes('{{'), '记账文本不得残留未渲染占位符')
})

test('[发现A/挂起-resume] SUSPENDED 时面板 prompt 已渲染；resume 后 gate/opened 记账文本不变', async () => {
  const port = approvalPort({ mode: 'pending' })
  const { result, journal, engine, input, runId } = await runFlow(
    promptFlow('确认 {{vars.topic}}？', { variables: { topic: '灰度发布' } }),
    { port, runId: 'R-GPT-2', variables: { topic: '灰度发布' } },
  )
  assert.equal(result.status, 'suspended')
  const expected = '确认 灰度发布？'

  // 挂起时 run 结果里的 gate 视图（面板数据源 engine.status/list 同构）已渲染
  const openGate = result.gates.find((gate) => gate.status === 'open')
  assert.ok(openGate, '应有一个 open gate')
  assert.equal(openGate.prompt, expected, 'SUSPENDED 结果的 gate.prompt 必须已渲染')

  const openedBefore = lastPayload(journal, JOURNAL_EVENT.GATE_OPENED)
  assert.equal(openedBefore.prompt, expected)

  // resume：决策走 approval 通道 ref
  const resumePort = approvalPort()
  resumePort.mint('APR-RESUME', { gateId: openGate.gateId, decision: 'approve', source: 'human' })
  const resumed = await engine.resume(input, runId, {
    journal,
    approvalPort: resumePort,
    gate: { gateId: openGate.gateId, decision: 'approve', approvalRef: 'APR-RESUME' },
  })
  assert.equal(resumed.status, 'succeeded')

  // resume 不重渲染、不改写已记账文本（当时渲染、当时记账）
  assert.equal(lastPayload(journal, JOURNAL_EVENT.GATE_OPENED).prompt, expected)
  assert.equal(entriesOf(journal, JOURNAL_EVENT.GATE_OPENED).length, 1, '同 attempt 只有一次 gate/opened')
})

test('[发现A/宽容] 未解析占位符渲染为空串（不 fail-closed，与 session 提示词语义一致）', async () => {
  const port = approvalPort()
  const { result, journal } = await runFlow(promptFlow('值[{{vars.missing}}]·{{nodes.ghost.output}}'), { port })
  assert.equal(result.status, 'succeeded')
  assert.equal(port.calls[0].prompt, '值[]·')
  assert.equal(lastPayload(journal, JOURNAL_EVENT.GATE_OPENED).prompt, '值[]·')
})

test('[发现A/回归] 无占位符的纯文本 prompt 原样透传（存量流程零扰动）', async () => {
  const port = approvalPort()
  const plain = '是否批准 g？（纯文本，无占位符）'
  const { result, journal } = await runFlow(promptFlow(plain), { port })
  assert.equal(result.status, 'succeeded')
  assert.equal(port.calls[0].prompt, plain)
  assert.equal(lastPayload(journal, JOURNAL_EVENT.GATE_OPENED).prompt, plain)
  // 顺带锁错误码面：本用例不产生 FlowError
  assert.equal(result.error, null)
  assert.ok(ERROR_CODES.E_GATE_TIMEOUT, '错误码面保持注册')
})
