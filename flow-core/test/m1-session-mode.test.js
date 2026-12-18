/**
 * M1.2/T-3 · sessionMode 语义标记（docs/08 D20 / 台账 CR-2026-11-13-02；用户裁决 B 档）。
 *
 * sessionMode 只作 session 节点的**可选 DSL 语义标记**（"caller" | "continuable"），
 * **缺省不注入**（否则 hashFlow 变、旧 journal resume 会 E_JOURNAL_FLOW_MISMATCH）。
 *
 * 断言点：
 *   ① 未声明 → 编译产物 config 无 sessionMode 键 + hashFlow 与冻结基线一致（证明未注入缺省）；
 *   ② 非法值（continuable2 / 数字 / 大小写变体）→ validateFlowDefinition 抛 E_DSL_INVALID；
 *   ③ 显式 continuable → 编译通过 + 最小 run 的 node/spawned.payload.sessionMode === 'continuable'；
 *   ④ 显式 caller → payload 有 sessionMode:'caller'；不声明则 payload 无该键；
 *   ⑤ journal hash 链 verify 仍通过（扩展 payload 不破坏链）。
 */
import test from 'node:test'
import assert from 'node:assert/strict'

import {
  FakeSessionExecutor,
  FlowEngine,
  JOURNAL_EVENT,
  VirtualClock,
  createMemoryJournal,
  hashFlow,
  validateFlowDefinition,
  verifyJournal,
} from '../index.js'
import { flowDef, sessionNode } from './helpers.mjs'

/**
 * 最小线性流程：start → n1(session) → end。
 * @param {{ sessionMode?: string }} [options] 传入非 undefined 时给 n1 显式声明 config.sessionMode
 */
function modeFlow({ sessionMode } = {}) {
  return flowDef({
    id: 'm1-session-mode',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('n1', {
        outputs: { out: '@result' },
        ...(sessionMode !== undefined ? { config: { sessionMode } } : {}),
      }),
      { id: 'end', type: 'end', title: 'end', config: { value: { obj: { out: '@nodes.n1.outputs.out' } } } },
    ],
    edges: [
      { from: 'start', to: 'n1' },
      { from: 'n1', to: 'end' },
    ],
  })
}

/** 跑最小 run，返回 { result, journal, spawnedPayload }。 */
async function runModeFlow(sessionMode, runId) {
  const def = modeFlow({ sessionMode })
  const { flow, graph } = validateFlowDefinition(def)
  const journal = createMemoryJournal({ runId })
  const fake = new FakeSessionExecutor({ defaultBehavior: { kind: 'ok', output: { text: 'hi' } } })
  const engine = new FlowEngine({ executors: { default: fake, session: fake }, clock: new VirtualClock(0) })
  const result = await engine.run({ flow, graph, rawDsl: def }, { runId, journal })
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  const spawned = journal
    .snapshot()
    .find((entry) => entry.event === JOURNAL_EVENT.NODE_SPAWNED && entry.payload?.nodeId === 'n1')
  assert.ok(spawned, 'journal 必须有 n1 的 node/spawned')
  return { result, journal, spawnedPayload: spawned.payload }
}

// ===================== ① 未声明 =====================

test('[T-3/sessionMode] ① 未声明 → 编译产物 config 无 sessionMode 键，hashFlow 与冻结基线一致', () => {
  const { flow } = validateFlowDefinition(modeFlow())
  const n1 = flow.nodes.find((node) => node.id === 'n1')
  assert.ok(n1, '必须有 n1 节点')
  assert.equal('sessionMode' in n1.config, false, '缺省不得注入 sessionMode（否则 hashFlow 变、旧 journal resume 失配）')
  // 冻结基线：同一 DSL（不含 sessionMode）编译产物必须在改动前后深相等 + hash 不变
  assert.deepEqual(JSON.parse(JSON.stringify(flow)), JSON.parse(FROZEN_FLOW_JSON_NONE), '编译产物须与冻结基线深相等')
  assert.equal(hashFlow(flow), FROZEN_HASH_NONE, 'hashFlow 须与冻结基线一致')
})

test('[T-3/sessionMode] ① 声明 sessionMode 会改变 hashFlow（证明该字段确为 schema 的一部分）', () => {
  const none = validateFlowDefinition(modeFlow()).flow
  const continuable = validateFlowDefinition(modeFlow({ sessionMode: 'continuable' })).flow
  assert.notEqual(hashFlow(continuable), hashFlow(none), '显式声明 sessionMode 必须反映在 hashFlow 中')
})

// ===================== ② 非法值 =====================

test('[T-3/sessionMode] ② 非法值（continuable2 / 数字 / 大小写变体）→ 编译抛 E_DSL_INVALID', () => {
  for (const bad of ['continuable2', 2, 'CONTINUABLE', 'Caller', 'CALLER', null, {}, []]) {
    assert.throws(
      () => validateFlowDefinition(modeFlow({ sessionMode: bad })),
      (error) => {
        assert.equal(error.code, 'E_DSL_INVALID', `非法 sessionMode=${JSON.stringify(bad)} 必须抛 E_DSL_INVALID（实际 ${error.code}）`)
        const violation = error.details?.violations?.find((v) => v.path?.endsWith('.config.sessionMode'))
        assert.ok(violation, `必须有具名 sessionMode violation：${JSON.stringify(error.details?.violations)}`)
        assert.equal(violation.code, 'SESSION_MODE_INVALID', '具名 violation code 应为 SESSION_MODE_INVALID')
        return true
      },
      `非法 sessionMode=${JSON.stringify(bad)} 应被拒绝`,
    )
  }
})

test('[T-3/sessionMode] ② 合法值 caller / continuable → 编译通过', () => {
  for (const good of ['caller', 'continuable']) {
    const { flow } = validateFlowDefinition(modeFlow({ sessionMode: good }))
    assert.equal(flow.nodes.find((node) => node.id === 'n1').config.sessionMode, good)
  }
})

// —— GLM 复核补强：sessionMode 是 session 节点专属字段，非 session 节点声明即拒 ——

test('[T-3/sessionMode] ② 非 session 节点声明 sessionMode → E_DSL_INVALID（具名 SESSION_MODE_NOT_SESSION_NODE）', () => {
  const def = modeFlow({ sessionMode: 'continuable' })
  // 把 sessionMode 塞到 end 节点上（非 session 节点）
  def.nodes[def.nodes.findIndex((node) => node.id === 'end')].config.sessionMode = 'caller'
  assert.throws(
    () => validateFlowDefinition(def),
    (error) => {
      assert.equal(error.code, 'E_DSL_INVALID', `非 session 节点声明 sessionMode 必须抛 E_DSL_INVALID（实际 ${error.code}）`)
      const violation = error.details?.violations?.find((v) => v.path?.endsWith('.config.sessionMode') && v.nodeId === 'end')
      assert.ok(violation, `必须有具名 violation：${JSON.stringify(error.details?.violations)}`)
      assert.equal(violation.code, 'SESSION_MODE_NOT_SESSION_NODE', '具名 violation code 应为 SESSION_MODE_NOT_SESSION_NODE')
      return true
    },
    '非 session 节点声明 sessionMode 应被拒绝',
  )
})

// ===================== ③ 显式 continuable =====================

test('[T-3/sessionMode] ③ 显式 continuable → node/spawned.payload.sessionMode === "continuable"', async () => {
  const { spawnedPayload } = await runModeFlow('continuable', 'sm-continuable')
  assert.equal(spawnedPayload.sessionMode, 'continuable')
})

// ===================== ④ 显式 caller / 不声明 =====================

test('[T-3/sessionMode] ④ 显式 caller → payload 有 sessionMode:"caller"（显式声明才落）', async () => {
  const { spawnedPayload } = await runModeFlow('caller', 'sm-caller')
  assert.equal(spawnedPayload.sessionMode, 'caller')
})

test('[T-3/sessionMode] ④ 不声明 → payload 无 sessionMode 键', async () => {
  const { spawnedPayload } = await runModeFlow(undefined, 'sm-none')
  assert.equal('sessionMode' in spawnedPayload, false, '不声明时 node/spawned payload 不得含 sessionMode 键')
})

// ===================== ⑤ journal hash 链 =====================

test('[T-3/sessionMode] ⑤ 扩展 payload 后 journal hash 链 verify 仍通过', async () => {
  const { journal } = await runModeFlow('continuable', 'sm-verify')
  const verified = verifyJournal(journal.snapshot())
  assert.equal(verified.ok, true, JSON.stringify(verified.firstBroken))
  assert.ok(verified.checked > 0, '必须校验到记录')
})

// ===================== 冻结基线（由实现者用当前内核计算并冻结） =====================
// 以下两个常量是「未声明 sessionMode 的同一 DSL」编译产物的冻结值——T-3 改动后必须保持不变，
// 证明没有注入缺省 sessionMode（若注入，hashFlow / 编译产物会变，此处即红）。
// 2026-12-15 D-07 上调缺省后重拍（maxNodes 32→64 / maxConcurrency 3→5；sessionMode 未注入语义不变）。
const FROZEN_FLOW_JSON_NONE =
  '{"id":"m1-session-mode","version":"0.0.0-mvp","dslVersion":"0.1","title":"m1-session-mode","variables":{},"defaults":{"onNoMatch":"fail"},"budgets":{"maxNodes":64,"maxNodeExecutions":256,"maxRetriesTotal":16,"maxWallClockMs":120000,"defaultNodeTimeoutMs":30000,"maxLoopIterations":20,"maxConcurrency":5},"nodes":[{"id":"start","type":"start","title":"start","index":0,"config":{"executor":"default","retry":{"max":0,"backoffMs":0},"onError":"stop","timeoutMs":30000},"io":{"inputs":{},"outputs":{},"setVariables":{}}},{"id":"n1","type":"session","title":"n1","index":1,"config":{"executor":"default","retry":{"max":0,"backoffMs":0},"onError":"stop","timeoutMs":30000},"io":{"inputs":{},"outputs":{"out":"@result"},"setVariables":{}}},{"id":"end","type":"end","title":"end","index":2,"config":{"value":{"obj":{"out":"@nodes.n1.outputs.out"}},"executor":"default","retry":{"max":0,"backoffMs":0},"onError":"stop","timeoutMs":30000},"io":{"inputs":{},"outputs":{},"setVariables":{}}}],"edges":[{"from":"start","to":"n1","index":0},{"from":"n1","to":"end","index":1}]}'
const FROZEN_HASH_NONE = 'sha256:875ade6361ea06052ecca5935227ceccd697b1fd8121d08d0f0c80aa6cc30d74'
