/**
 * M1.1 · D19 插件人工决策 UI 通道 —— 内核侧契约用例（docs/11 §15；evidence/m1/M1.1/00-DESIGN.md §3.1–§3.2、§5）。
 *
 * 覆盖（6 组）：
 *  1. approval 请求的 M1.1 additive 字段（runId/flowId/flowTitle/amendVarWhitelist/onTimeout/onRejectTo/sideEffects/effectiveTier）；
 *  2. outcome `approvalChannel:'plugin-ui'` → `gate/decided.payload.approvalChannel` + 节点输出 + `gates[]` 投影；
 *  3. 宿主通道 outcome（无 approvalChannel）→ 事件**不含**该字段（向后兼容），投影为 null；
 *  4. 非法 approvalChannel → fail-closed `E_APPROVAL_UNAVAILABLE`（不猜、不降级）；
 *  5. fold 读侧兼容：旧 journal（无该字段）→ null；`gate/opened` 折叠字段恒 null；
 *  6. `gateView` 只读投影：plugin-ui → "plugin-ui"；其它/缺省 → null。
 *
 * 约束：不改既有测试文件；只断言 M1.1 增量（M1 既有 gate 语义由 m1-gate.test.js 锁定）。
 */

import { test } from 'node:test'
import assert from 'node:assert/strict'

import {
  ERROR_CODES,
  FlowEngine,
  JOURNAL_EVENT,
  VirtualClock,
  createMemoryJournal,
  gateView,
  validateFlowDefinition,
} from '../index.js'
import { foldGateDecided, foldGateOpened } from '../src/gates.js'

// ===================== 夹具 =====================

const startNode = () => ({ id: 'start', type: 'start', title: 'start' })
const endNode = () => ({ id: 'end', type: 'end', title: 'end', config: { value: { literal: 'done' } } })
const sessionNode = (id) => ({
  id,
  type: 'session',
  title: id,
  config: { executor: 'default' },
  io: { outputs: { out: '@result' } },
})

/** 最小 gate 流程：start → g(human_gate) → end（title 可定制，验证 flowTitle 透传）。 */
function humanUiFlow(options = {}) {
  const {
    id = 'm11-gate-flow',
    title = 'M1.1 审批流程',
    timeoutMs = 3_600_000,
    onTimeout,
    onReject,
    amendVarWhitelist,
    sideEffects,
    permissions,
  } = options
  const config = { prompt: '是否批准这一步？（M1.1 插件 UI 通道）', timeoutMs }
  if (onTimeout !== undefined) config.onTimeout = onTimeout
  if (onReject !== undefined) config.onReject = onReject
  if (amendVarWhitelist !== undefined) config.amendVarWhitelist = amendVarWhitelist
  if (sideEffects !== undefined) config.sideEffects = sideEffects
  return {
    id,
    title,
    dslVersion: '0.1',
    ...(permissions !== undefined ? { permissions } : {}),
    nodes: [startNode(), { id: 'g', type: 'human_gate', title: 'g', config }, sessionNode('after'), endNode()],
    edges: [
      { from: 'start', to: 'g' },
      { from: 'g', to: 'after' },
      { from: 'after', to: 'end' },
    ],
  }
}

function quickExecutor() {
  return {
    async run(args) {
      return { output: { node: args.node.id }, sessionId: `fake:${args.node.id}`, stopReason: 'completed' }
    },
  }
}

/** 捕获请求的假 approval 端口；outcome 由用例给出。 */
function capturingPort(outcomeFactory) {
  const calls = []
  return {
    calls,
    available: () => true,
    async request(request) {
      calls.push(request)
      return outcomeFactory(request)
    },
    verifyRef() {
      return { valid: false, reason: 'm1.1 内核用例不测 resume 通道' }
    },
  }
}

/** 一次性 run 夹具（MemoryJournal v2，双序；无需磁盘）。 */
async function runOnce(def, option = {}) {
  const clock = option.clock ?? new VirtualClock(1000, { stepMs: 0 })
  const runId = option.runId ?? 'R-M11-KERNEL'
  const { flow, graph } = validateFlowDefinition(def)
  const journal = createMemoryJournal({ runId, recordVersion: 2, now: () => clock.now() })
  const engine = new FlowEngine({ executors: { default: quickExecutor(), session: quickExecutor() }, clock })
  const result = await engine.run(
    { flow, graph, rawDsl: def },
    { runId, journal, approvalPort: option.port, engineKind: 'm1.1-test' },
  )
  const entries = journal.snapshot()
  /** @param {string} event */
  const of = (event) => entries.filter((entry) => entry.event === event)
  /** @param {string} event */
  const lastPayload = (event) => {
    const found = of(event)
    return found.length > 0 ? found[found.length - 1].payload : null
  }
  return { result, entries, of, lastPayload, runId }
}

// ===================== ① approval 请求 additive 字段 =====================

test('[M1.1/req] approval 请求携带 runId/flowId/flowTitle/amendVarWhitelist/onTimeout/onRejectTo/sideEffects/effectiveTier', async () => {
  const port = capturingPort(() => ({ kind: 'decision', decision: 'approve', source: 'human', ref: 'apr:m11-approve' }))
  const flow = humanUiFlow({
    amendVarWhitelist: ['vars.draft', 'answer'],
    onTimeout: 'fail',
    onReject: { policy: 'route', to: 'after' },
    sideEffects: false,
  })
  const harness = await runOnce(flow, { port, runId: 'R-M11-REQ' })
  assert.equal(harness.result.status, 'succeeded')
  assert.equal(port.calls.length, 1)
  const req = port.calls[0]
  assert.equal(req.runId, 'R-M11-REQ')
  assert.equal(req.flowId, 'm11-gate-flow')
  assert.equal(req.flowTitle, 'M1.1 审批流程')
  // normalizeAmendWhitelist 口径：`vars.draft` 归一为变量名 `draft`
  assert.deepEqual(req.amendVarWhitelist, ['draft', 'answer'])
  assert.equal(req.onTimeout, 'fail')
  assert.equal(req.onRejectTo, 'after')
  assert.equal(req.sideEffects, false)
  assert.equal(req.effectiveTier, 'safe')
  // M1 既有字段保持原形状（宿主 approval 兼容）
  assert.equal(typeof req.gateId, 'string')
  assert.equal(req.nodeId, 'g')
  assert.equal(req.prompt, '是否批准这一步？（M1.1 插件 UI 通道）')
  assert.deepEqual(req.choices, ['approve', 'reject', 'amend'])
  assert.equal(req.timeoutMs, 3_600_000)
})

// ===================== ② plugin-ui 通道落账 + 投影 =====================

test('[M1.1/journal] outcome approvalChannel=plugin-ui → gate/decided 落账 + 节点输出 + gates[] 投影一致', async () => {
  const ref = 'pui:G-R-M11-UI-g-1:abc12345:deadbeef'
  const port = capturingPort(() => ({
    kind: 'decision',
    decision: 'approve',
    source: 'human',
    ref,
    rationale: '插件 UI 真人批准',
    approvalChannel: 'plugin-ui',
  }))
  const harness = await runOnce(humanUiFlow(), { port, runId: 'R-M11-UI' })
  assert.equal(harness.result.status, 'succeeded')
  const payload = harness.lastPayload(JOURNAL_EVENT.GATE_DECIDED)
  assert.equal(payload.decisionSource, 'human')
  assert.equal(payload.approvalChannel, 'plugin-ui')
  assert.equal(payload.approvalRef, ref)
  assert.equal(payload.rationale, '插件 UI 真人批准')
  // gates[] 只读投影（run 快照 / flow_status 同源 gateView）
  assert.equal(harness.result.gates.length, 1)
  assert.equal(harness.result.gates[0].approvalChannel, 'plugin-ui')
  assert.equal(harness.result.gates[0].decision, 'approve')
  // 节点输出（边条件可消费）
  assert.equal(harness.result.nodes.g.output.approvalChannel, 'plugin-ui')
  assert.equal(harness.result.nodes.g.output.decisionSource, 'human')
})

// ===================== ③ 宿主通道向后兼容 =====================

test('[M1.1/journal] 宿主通道 outcome（无 approvalChannel）→ gate/decided 不含该字段，投影为 null', async () => {
  const port = capturingPort(() => ({ kind: 'decision', decision: 'approve', source: 'human', ref: 'apr:m11-host' }))
  const harness = await runOnce(humanUiFlow(), { port, runId: 'R-M11-HOST' })
  assert.equal(harness.result.status, 'succeeded')
  const payload = harness.lastPayload(JOURNAL_EVENT.GATE_DECIDED)
  assert.equal('approvalChannel' in payload, false, '宿主通道不得凭空写 approvalChannel（旧 journal 向后兼容）')
  assert.equal(harness.result.gates[0].approvalChannel, null)
  assert.equal('approvalChannel' in harness.result.nodes.g.output, false)
})

test('[M1.1/journal] 引擎超时决策（decision=timeout）不携带 approvalChannel', async () => {
  const port = capturingPort(() => ({ kind: 'timeout' }))
  const harness = await runOnce(humanUiFlow({ onTimeout: 'approve', permissions: { tier: 'relaxed' } }), { port, runId: 'R-M11-TIMEOUT' })
  const payload = harness.lastPayload(JOURNAL_EVENT.GATE_DECIDED)
  assert.equal(payload.decision, 'timeout')
  assert.equal(payload.decisionSource, 'timeout')
  assert.equal('approvalChannel' in payload, false)
  assert.equal(harness.result.gates[0].approvalChannel, null)
})

// ===================== ④ 非法 approvalChannel → fail-closed =====================

test('[M1.1/fail-closed] approvalChannel 非法值（host/大小写/对象）→ E_APPROVAL_UNAVAILABLE，不落 gate/decided', async () => {
  for (const bad of ['host', 'PLUGIN-UI', 'plugin_ui', { kind: 'plugin-ui' }, 42]) {
    const port = capturingPort(() => ({
      kind: 'decision',
      decision: 'approve',
      source: 'human',
      ref: 'apr:m11-bad-channel',
      approvalChannel: bad,
    }))
    const harness = await runOnce(humanUiFlow(), { port, runId: `R-M11-BAD-${String(JSON.stringify(bad)).slice(0, 12)}` })
    assert.equal(harness.result.status, 'failed', `approvalChannel=${JSON.stringify(bad)} 必须 fail-closed`)
    assert.equal(harness.result.error.code, ERROR_CODES.E_APPROVAL_UNAVAILABLE)
    assert.equal(harness.of(JOURNAL_EVENT.GATE_DECIDED).length, 0, '非法通道不得落决定')
    assert.equal(harness.of(JOURNAL_EVENT.GATE_OPENED).length, 1)
  }
})

// ===================== ⑤ fold 读侧兼容（旧 journal） =====================

test('[M1.1/fold] 旧 journal（无 approvalChannel）→ null；新字段 → plugin-ui；opened 恒 null', () => {
  const gates = new Map()
  foldGateOpened(gates, {
    gateId: 'G-R-OLD-g-1',
    nodeId: 'g',
    attempt: 1,
    prompt: '旧 journal',
    choices: ['approve'],
    timeoutMs: 1000,
    openedAt: 100,
    expiresAt: 1100,
    approvalRequestId: null,
  })
  assert.equal(gates.get('G-R-OLD-g-1').approvalChannel, null)
  // 旧版 gate/decided（M1 落账，无 approvalChannel 字段）
  foldGateDecided(gates, { gateId: 'G-R-OLD-g-1', decision: 'approve', decisionSource: 'human', approvalRef: 'apr:old', at: 200 })
  assert.equal(gates.get('G-R-OLD-g-1').approvalChannel, null)

  const next = new Map()
  foldGateOpened(next, {
    gateId: 'G-R-NEW-g-1',
    nodeId: 'g',
    attempt: 1,
    prompt: '新 journal',
    choices: ['approve'],
    timeoutMs: 1000,
    openedAt: 100,
    expiresAt: 1100,
    approvalRequestId: null,
  })
  foldGateDecided(next, {
    gateId: 'G-R-NEW-g-1',
    decision: 'approve',
    decisionSource: 'human',
    approvalRef: 'pui:G-R-NEW-g-1:abc:def',
    approvalChannel: 'plugin-ui',
    at: 300,
  })
  assert.equal(next.get('G-R-NEW-g-1').approvalChannel, 'plugin-ui')
  // 幂等重放同值
  foldGateDecided(next, {
    gateId: 'G-R-NEW-g-1',
    decision: 'approve',
    decisionSource: 'human',
    approvalRef: 'pui:G-R-NEW-g-1:abc:def',
    approvalChannel: 'plugin-ui',
    at: 300,
  })
  assert.equal(next.get('G-R-NEW-g-1').approvalChannel, 'plugin-ui')
})

// ===================== ⑥ gateView 只读投影 =====================

test('[M1.1/gateView] 只读投影：plugin-ui → "plugin-ui"；缺省/伪造其它值 → null（不伪造来源）', () => {
  const base = {
    gateId: 'G-R-VIEW-g-1',
    nodeId: 'g',
    prompt: 'p',
    choices: ['approve'],
    openedAt: 0,
    expiresAt: 1000,
    status: 'decided',
    decision: 'approve',
    decisionSource: 'human',
    approvalRef: 'pui:x',
    approvalRequestId: null,
    rationale: null,
    amendVars: null,
    timeoutPolicy: null,
  }
  assert.equal(gateView({ ...base, approvalChannel: 'plugin-ui' }, 500).approvalChannel, 'plugin-ui')
  assert.equal(gateView({ ...base }, 500).approvalChannel, null)
  assert.equal(gateView({ ...base, approvalChannel: 'host' }, 500).approvalChannel, null)
})
