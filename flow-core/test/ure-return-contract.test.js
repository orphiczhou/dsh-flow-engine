/**
 * URE / T-U24 返回契约与子失败父策略（声明期）——内核用例。
 *
 * 规格锚点：
 * - `docs/16` U-R01a（`{runId, status, tree}`：每层结果按 `path` 可寻址；部分成功不得伪装成全成功）
 *   / U-R01b（子层失败父策略 fail / degrade / ask，缺省 fail；父层不得静默吞掉子失败）
 * - `docs/17` AC-FR-U01-2（返回契约 + `tree`：节点数、各终态计数）/ AC-FR-U01-3（三种父策略形状）
 *   / AC-FR-U01-1（首期只交付 `combine` = own / child）
 * - `docs/18` §2.2（fail → `failed` + `error{code, childPath}`；degrade → `degraded` + `combine(own, child)`；
 *   ask → 转人工门，拒绝时按 `fail` 形状收口）
 * - `docs/19` §7 U-35（声明期形状）/ U-36（函数级正 / 负）
 *
 * 口径：P0 无真实子计划调用点——`tree` 由 `dag` 面 run / resume 的返回值带出（U-35），
 * 父策略是**函数级**交付（`resolveChildFailure` / `applyChildFailureGateDecision`，不写账本、不改引擎状态）；
 * 真实子计划的调用点与 `node/settled` 留痕由 T-U07（P1）接线并复验。
 */
import test from 'node:test'
import assert from 'node:assert/strict'

import { FlowEngine, SimulatedCrash, createMemoryJournal, validateFlowDefinition } from '../index.js'
import { FakeSessionExecutor } from '../src/executors.js'
import { VirtualClock } from '../src/clock.js'
import { applyChildFailureGateDecision, CHILD_FAILURE_POLICIES, resolveChildFailure, returnContractOf } from '../src/engine.js'
import { FlowError } from '../src/errors.js'
import { validateLedgerPathOrder } from '../src/journal.js'
import { flowDef, sessionNode } from './m1-helpers.mjs'

const t = (name, fn) => test(name, { timeout: 60_000 }, fn)

// ---------------------------------------------------------------- 夹具

function makeHarness(def, executor, runId) {
  const { flow, graph } = validateFlowDefinition(def)
  const clock = new VirtualClock(0)
  const engine = new FlowEngine({ executors: { default: executor, session: executor }, clock })
  const journal = createMemoryJournal({ runId, recordVersion: 2 })
  return { engine, clock, journal, compiled: { flow, graph, rawDsl: def }, runId }
}

/** start → s1 → end。 */
function linearDef(id, extra = {}) {
  return flowDef({
    id,
    nodes: [{ id: 'start', type: 'start' }, sessionNode('s1', extra), { id: 'end', type: 'end' }],
    edges: [
      { from: 'start', to: 's1' },
      { from: 's1', to: 'end' },
    ],
  })
}

/** start → g（人工门，挂起）→ end。 */
function gateDef() {
  return flowDef({
    id: 'ure-return-contract-gate',
    nodes: [
      { id: 'start', type: 'start' },
      { id: 'g', type: 'human_gate', title: 'g', config: { prompt: '是否批准？', timeoutMs: 3_600_000 } },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'g' },
      { from: 'g', to: 'end' },
    ],
  })
}

/** 永远 pending 的审批端口（run 以 `suspended` 返回）。 */
function pendingApprovalPort() {
  return {
    available: () => true,
    async request() {
      return { kind: 'pending', ref: 'APR-PENDING' }
    },
    mint() {},
    verifyRef() {
      return { valid: false, reason: 'unknown approvalRef' }
    },
  }
}

/** start → (s1 ∥ s2) → end；s1 失败后继续（`continue-null`）→ `completed_with_errors`。 */
function partiallyFailedDef() {
  return flowDef({
    id: 'ure-return-contract-partial',
    nodes: [
      { id: 'start', type: 'start' },
      sessionNode('s1', { config: { onError: 'continue-null' } }),
      sessionNode('s2'),
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 's1' },
      { from: 'start', to: 's2' },
      { from: 's1', to: 'end' },
      { from: 's2', to: 'end' },
    ],
  })
}

const sumCounts = (tree) => tree.terminalCounts.succeeded + tree.terminalCounts.failed + tree.terminalCounts.skipped + tree.unreached

/** tree 不变量：路径可寻址 + 「终态计数之和 + 未到达 = 节点数」。 */
function assertTreeShape(tree, { runId, status, nodeCount }) {
  assert.equal(tree.runId, runId)
  assert.equal(tree.path, '/')
  assert.equal(tree.depth, 0)
  assert.equal(tree.status, status)
  assert.equal(tree.nodeCount, nodeCount)
  assert.deepEqual(Object.keys(tree.terminalCounts).sort(), ['failed', 'skipped', 'succeeded'])
  assert.deepEqual(tree.children, [])
  assert.equal(sumCounts(tree), nodeCount)
}

/** 子计划失败结果（失败子计划 = `failed`，与 `18` §2.2 逐字一致）。 */
const CHILD = Object.freeze({ runId: 'R-CHILD', path: '/plan-a/sub', status: 'failed', error: { code: 'E_NODE_FAILED', message: 'boom' } })
const FAILURE = { code: 'E_NODE_FAILED', message: 'boom', childPath: '/plan-a/sub', childStatus: 'failed', childRunId: 'R-CHILD' }
const CHILD_SUMMARY = { status: 'failed', error: FAILURE }

/** 断言同步抛出具名 FlowError（并返回，便于再查 details）。 */
function captureCode(fn, code) {
  try {
    fn()
  } catch (error) {
    assert.ok(error instanceof FlowError, `应抛 FlowError，实得 ${error?.constructor?.name}：${error?.message}`)
    assert.equal(error.code, code)
    return error
  }
  return assert.fail(`应抛 ${code}，实际未抛`)
}

// ================================================================ U-35：返回契约 {runId, status, tree}

t('[U-35] dag 面：run 成功结果带计划层返回契约 {runId,status,tree}——tree 逐字段（节点数 / 各终态计数 / children）', async () => {
  const harness = makeHarness(linearDef('ure-return-contract-ok'), new FakeSessionExecutor(), 'R-U35-1')
  const result = await harness.engine.run(harness.compiled, { runId: harness.runId, journal: harness.journal, engineFace: 'dag' })

  assert.equal(result.status, 'succeeded')
  assert.deepEqual(result.tree, {
    runId: 'R-U35-1',
    path: '/',
    depth: 0,
    status: 'succeeded',
    nodeCount: 3,
    terminalCounts: { succeeded: 3, failed: 0, skipped: 0 },
    unreached: 0,
    children: [],
  })
  assertTreeShape(result.tree, { runId: 'R-U35-1', status: 'succeeded', nodeCount: 3 })

  const contract = returnContractOf(result)
  assert.deepEqual(contract, { runId: 'R-U35-1', status: 'succeeded', tree: result.tree })
  assert.deepEqual(Object.keys(contract), ['runId', 'status', 'tree'])

  // tree 是返回值的派生视图，不新增账本事件；账本路径序不受影响。
  const records = harness.journal.snapshot()
  assert.equal(records.some((entry) => String(entry.event).includes('tree')), false)
  assert.equal(validateLedgerPathOrder(records).ok, true)
})

t('[U-35] 失败 run：tree.status = failed；失败节点计 failed、未跑到的节点计 unreached（不计成任何终态）', async () => {
  const fake = new FakeSessionExecutor({ behaviors: { s1: { kind: 'error', code: 'E_FAKE', message: 'boom' } } })
  const harness = makeHarness(linearDef('ure-return-contract-fail'), fake, 'R-U35-2')
  const result = await harness.engine.run(harness.compiled, { runId: harness.runId, journal: harness.journal, engineFace: 'dag' })

  assert.equal(result.status, 'failed')
  assert.equal(result.error?.code, 'E_FAKE')
  assert.deepEqual(result.tree.terminalCounts, { succeeded: 1, failed: 1, skipped: 0 })
  assert.equal(result.tree.unreached, 1)
  assertTreeShape(result.tree, { runId: 'R-U35-2', status: 'failed', nodeCount: 3 })
  assert.equal(result.nodes.s1.status, 'failed')
  assert.equal(result.nodes.end.status, 'pending')
})

t('[U-35] completed_with_errors 原样透出（部分成功不折叠为 succeeded）', async () => {
  const fake = new FakeSessionExecutor({ behaviors: { s1: { kind: 'error', code: 'E_FAKE', message: 'boom' } } })
  const harness = makeHarness(partiallyFailedDef(), fake, 'R-U35-3')
  const result = await harness.engine.run(harness.compiled, { runId: harness.runId, journal: harness.journal, engineFace: 'dag' })

  assert.equal(result.status, 'completed_with_errors')
  assert.deepEqual(result.tree.terminalCounts, { succeeded: 3, failed: 1, skipped: 0 })
  assert.equal(result.tree.unreached, 0)
  assertTreeShape(result.tree, { runId: 'R-U35-3', status: 'completed_with_errors', nodeCount: 4 })
  assert.equal(returnContractOf(result).status, 'completed_with_errors')
})

t('[U-35] 取消 run：tree.status = cancelled；被取消的节点计 failed、未跑到的节点计 unreached', async () => {
  const fake = new FakeSessionExecutor({ behaviors: { s1: { kind: 'hang' } } })
  const harness = makeHarness(linearDef('ure-return-contract-cancel'), fake, 'R-U35-4')
  const result = await harness.engine.run(harness.compiled, {
    runId: harness.runId,
    journal: harness.journal,
    engineFace: 'dag',
    hooks: {
      afterNodeStart: (nodeId) => {
        if (nodeId === 's1') harness.engine.cancel('user-cancel-u35', harness.runId)
      },
    },
  })

  assert.equal(result.status, 'cancelled')
  assert.deepEqual(result.tree.terminalCounts, { succeeded: 1, failed: 1, skipped: 0 })
  assert.equal(result.tree.unreached, 1)
  assertTreeShape(result.tree, { runId: 'R-U35-4', status: 'cancelled', nodeCount: 3 })
})

t('[U-35] 挂起（非终态）结果带 tree，但不构成 await 返回契约：returnContractOf 拒 E_RUN_INVALID_STATE', async () => {
  const harness = makeHarness(gateDef(), new FakeSessionExecutor(), 'R-U35-5')
  const result = await harness.engine.run(harness.compiled, {
    runId: harness.runId,
    journal: harness.journal,
    engineFace: 'dag',
    approvalPort: pendingApprovalPort(),
  })

  assert.equal(result.status, 'suspended')
  assert.equal(result.tree.status, 'suspended')
  assert.deepEqual(result.tree.terminalCounts, { succeeded: 1, failed: 0, skipped: 0 })
  assert.equal(result.tree.unreached, 2)
  assertTreeShape(result.tree, { runId: 'R-U35-5', status: 'suspended', nodeCount: 3 })

  const error = captureCode(() => returnContractOf(result), 'E_RUN_INVALID_STATE')
  assert.deepEqual(error.details, { runId: 'R-U35-5', status: 'suspended', reason: 'RUN_NOT_TERMINAL' })
})

t('[U-35] 崩溃恢复：resume 的返回值（续跑 / 已完成回放）同样带 tree', async () => {
  const fake = new FakeSessionExecutor({ adoptBehavior: { structured: { text: 'adopted' } } })
  const harness = makeHarness(linearDef('ure-return-contract-resume'), fake, 'R-U35-6')
  await assert.rejects(
    harness.engine.run(harness.compiled, {
      runId: harness.runId,
      journal: harness.journal,
      engineFace: 'dag',
      hooks: {
        afterNodeSpawned: () => {
          throw new SimulatedCrash('crash-after-spawn')
        },
      },
    }),
    SimulatedCrash,
  )

  const resumed = await harness.engine.resume(harness.compiled, harness.runId, { journal: harness.journal })
  assert.equal(resumed.alreadyCompleted, false)
  assert.equal(resumed.nodes.s1.adopted, true)
  assert.equal(resumed.status, 'succeeded')
  assert.deepEqual(resumed.tree.terminalCounts, { succeeded: 3, failed: 0, skipped: 0 })
  assertTreeShape(resumed.tree, { runId: 'R-U35-6', status: 'succeeded', nodeCount: 3 })

  const replayed = await harness.engine.resume(harness.compiled, harness.runId, { journal: harness.journal })
  assert.equal(replayed.alreadyCompleted, true)
  assert.deepEqual(returnContractOf(replayed), { runId: 'R-U35-6', status: 'succeeded', tree: replayed.tree })
})

t('[U-35] flow 面隔离：flow_* 面返回形状不变（无 tree 键）；returnContractOf 拒 E_USAGE', async () => {
  const harness = makeHarness(linearDef('ure-return-contract-flow'), new FakeSessionExecutor(), 'R-U35-7')
  const result = await harness.engine.run(harness.compiled, { runId: harness.runId, journal: harness.journal })

  assert.equal(result.status, 'succeeded')
  assert.equal('tree' in result, false)
  assert.equal(result.tree, undefined)

  const error = captureCode(() => returnContractOf(result), 'E_USAGE')
  assert.deepEqual(error.details, { hasRunId: true, hasTree: false })
})

t('[U-35] 返回契约与 tree 均为深拷贝（改返回值不污染 run 结果）', async () => {
  const harness = makeHarness(linearDef('ure-return-contract-clone'), new FakeSessionExecutor(), 'R-U35-8')
  const result = await harness.engine.run(harness.compiled, { runId: harness.runId, journal: harness.journal, engineFace: 'dag' })

  const first = returnContractOf(result)
  const second = returnContractOf(result)
  assert.notEqual(first.tree, result.tree)
  assert.notEqual(first.tree, second.tree)
  first.tree.terminalCounts.succeeded = 99
  first.tree.unreached = 99
  first.tree.children.push({ path: '/forged' })
  first.tree.path = '/forged'

  assert.deepEqual(result.tree.terminalCounts, { succeeded: 3, failed: 0, skipped: 0 })
  assert.equal(result.tree.unreached, 0)
  assert.deepEqual(result.tree.children, [])
  assert.equal(result.tree.path, '/')
  assert.equal(second.tree.path, '/')
})

// ================================================================ U-36：子失败父策略（函数级）

t('[U-36] 缺省 fail：父节点 failed，error 带 code / childPath，无输出，不吞子失败', () => {
  assert.deepEqual(resolveChildFailure({ child: CHILD }), {
    policy: 'fail',
    childFailure: FAILURE,
    action: 'fail',
    nodeStatus: 'failed',
    output: null,
    error: FAILURE,
    gate: null,
  })
})

t('[U-36] degrade（combine=own）：父节点 degraded，输出保留自身输出并附 child{status:failed, error}', () => {
  const settled = resolveChildFailure({ policy: 'degrade', child: CHILD, ownOutput: { own: 1 } })
  assert.equal(settled.policy, 'degrade')
  assert.equal(settled.action, 'degrade')
  assert.equal(settled.nodeStatus, 'degraded')
  assert.equal(settled.error, null)
  assert.equal(settled.gate, null)
  assert.deepEqual(settled.output, { own: 1, child: CHILD_SUMMARY })
  // 降级也要留痕：子失败不被静默吞掉。
  assert.deepEqual(settled.childFailure, FAILURE)
})

t('[U-36] degrade：自身输出非对象时以 own 键承载；combine=child 取子结果对象本身', () => {
  const scalar = resolveChildFailure({ policy: 'degrade', child: CHILD, ownOutput: 'x' })
  assert.deepEqual(scalar.output, { own: 'x', child: CHILD_SUMMARY })

  const childOnly = resolveChildFailure({ policy: 'degrade', child: CHILD, ownOutput: { own: 1 }, combine: 'child' })
  assert.deepEqual(childOnly.output, CHILD_SUMMARY)
  assert.equal('own' in childOnly.output, false)
})

t('[U-36] ask：父节点转 waiting-gate，给出问题与「降级 / 按失败收口」两个选项', () => {
  assert.deepEqual(resolveChildFailure({ policy: 'ask', child: CHILD, ownOutput: { own: 1 } }), {
    policy: 'ask',
    childFailure: FAILURE,
    action: 'ask',
    nodeStatus: 'waiting-gate',
    output: null,
    error: null,
    gate: {
      reason: 'child-failed',
      childPath: '/plan-a/sub',
      childStatus: 'failed',
      code: 'E_NODE_FAILED',
      question: '子计划 /plan-a/sub 未成功（E_NODE_FAILED）：父节点是否降级继续？',
      choices: [
        { id: 'accept', label: '降级继续（保留自身输出并附子失败）', intent: 'degrade' },
        { id: 'reject', label: '按失败收口', intent: 'fail' },
      ],
    },
  })
})

t('[U-36] ask 裁决：approve → 降级继续；reject → 按 fail 形状收口；均保留声明策略 ask 与裁决来源', () => {
  const approved = applyChildFailureGateDecision('approve', { child: CHILD, ownOutput: { own: 1 } })
  assert.equal(approved.policy, 'ask')
  assert.equal(approved.gateDecision, 'approve')
  assert.equal(approved.action, 'degrade')
  assert.equal(approved.nodeStatus, 'degraded')
  assert.equal(approved.error, null)
  assert.equal(approved.gate, null)
  assert.deepEqual(approved.output, { own: 1, child: CHILD_SUMMARY })
  assert.deepEqual(approved.childFailure, FAILURE)

  const rejected = applyChildFailureGateDecision('reject', { child: CHILD, ownOutput: { own: 1 } })
  assert.equal(rejected.policy, 'ask')
  assert.equal(rejected.gateDecision, 'reject')
  assert.equal(rejected.action, 'fail')
  assert.equal(rejected.nodeStatus, 'failed')
  assert.equal(rejected.output, null)
  assert.deepEqual(rejected.error, FAILURE)
  assert.deepEqual(rejected.childFailure, FAILURE)
})

t('[U-36] 非法声明 fail-closed：policy / combine 闭集外、子结果缺 path → E_DSL_INVALID', () => {
  const badPolicy = captureCode(() => resolveChildFailure({ policy: 'ignore', child: CHILD }), 'E_DSL_INVALID')
  assert.deepEqual(badPolicy.details, { policy: 'ignore', allowed: ['fail', 'degrade', 'ask'] })

  const badCombine = captureCode(() => resolveChildFailure({ policy: 'degrade', child: CHILD, combine: 'merge' }), 'E_DSL_INVALID')
  assert.deepEqual(badCombine.details, { combine: 'merge', allowed: ['own', 'child'] })

  captureCode(() => resolveChildFailure({ policy: 'fail', child: { runId: 'R-CHILD', status: 'failed' } }), 'E_DSL_INVALID')
  captureCode(() => resolveChildFailure(), 'E_DSL_INVALID')
})

t('[U-36] 成功 / 非终态子计划不得走 onChildFailed（父策略不得改写成功结果）→ E_USAGE', () => {
  const succeeded = captureCode(() => resolveChildFailure({ policy: 'degrade', child: { ...CHILD, status: 'succeeded' } }), 'E_USAGE')
  assert.deepEqual(succeeded.details, { childPath: '/plan-a/sub', status: 'succeeded' })

  captureCode(() => resolveChildFailure({ policy: 'fail', child: { ...CHILD, status: 'suspended' } }), 'E_USAGE')
})

t('[U-36] 取消的子计划：fail → code E_RUN_CANCELLED；degrade / ask 保留 child.status = cancelled（不伪装成 failed）', () => {
  const cancelledChild = { runId: 'R-CHILD', path: '/plan-a/sub', status: 'cancelled' }

  const failed = resolveChildFailure({ policy: 'fail', child: cancelledChild })
  assert.equal(failed.error.code, 'E_RUN_CANCELLED')
  assert.equal(failed.error.childStatus, 'cancelled')
  assert.equal(failed.error.childRunId, 'R-CHILD')

  const degraded = resolveChildFailure({ policy: 'degrade', child: cancelledChild, ownOutput: { own: 1 } })
  assert.equal(degraded.output.child.status, 'cancelled')
  assert.equal(degraded.output.child.error.code, 'E_RUN_CANCELLED')

  const asked = resolveChildFailure({ policy: 'ask', child: cancelledChild })
  assert.equal(asked.gate.childStatus, 'cancelled')
  assert.equal(asked.gate.code, 'E_RUN_CANCELLED')
})

t('[U-36] 带错完成的子计划无具名错误 → 兜底 E_NODE_FAILED，childStatus 保留 completed_with_errors', () => {
  const settled = resolveChildFailure({ child: { runId: 'R-CHILD', path: '/plan-a/sub', status: 'completed_with_errors' } })
  assert.equal(settled.error.code, 'E_NODE_FAILED')
  assert.equal(settled.error.message, null)
  assert.equal(settled.error.childStatus, 'completed_with_errors')
  assert.equal(settled.childFailure.code, 'E_NODE_FAILED')
})

t('[U-36] 策略闭集 = fail / degrade / ask；输出为深拷贝（输入与内部对象互不共享引用）', () => {
  assert.deepEqual(CHILD_FAILURE_POLICIES, ['fail', 'degrade', 'ask'])
  assert.equal(Object.isFrozen(CHILD_FAILURE_POLICIES), true)

  const ownOutput = { own: 1, nested: { deep: true } }
  const child = { runId: 'R-CHILD', path: '/plan-a/sub', status: 'failed', error: { code: 'E_NODE_FAILED', message: 'boom' } }
  const settled = resolveChildFailure({ policy: 'degrade', child, ownOutput })

  ownOutput.own = 99
  ownOutput.nested.deep = false
  child.error.message = 'mutated'
  assert.equal(settled.output.own, 1)
  assert.equal(settled.output.nested.deep, true)
  assert.equal(settled.output.child.error.message, 'boom')

  const failed = resolveChildFailure({ child: CHILD })
  assert.notEqual(failed.error, failed.childFailure)
  failed.error.childPath = '/forged'
  assert.equal(failed.childFailure.childPath, '/plan-a/sub')
})

t('[U-36] 人工门裁决闭集：非法裁决 → E_USAGE', () => {
  const error = captureCode(() => applyChildFailureGateDecision('maybe', { child: CHILD }), 'E_USAGE')
  assert.deepEqual(error.details, { decision: 'maybe' })
  captureCode(() => applyChildFailureGateDecision(undefined, { child: CHILD }), 'E_USAGE')
})
