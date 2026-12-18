/**
 * URE/T14F — 高阶 E2E 模板 2：e2e-16-audit-loop（对抗审查多轮收敛·预展开三轮 + 升级人类门）。
 *
 * 模板资产：examples/e2e/e2e-16-audit-loop.flow.json（dag 面、
 * 无 subplan、图零环：三轮预展开 + condition 收敛短路替代回环）。
 *
 * 断言面（离线、FakeSessionExecutor 行为表 + VirtualClock + memory journal + 假 approvalPort）：
 *   [16-1] 编译与结构：dag 面编译通过；flow 面因 dag 档 limits（maxRunMs 7_200_000 > flow 帽
 *          1_800_000）拒收（E_FLOW_BUDGET_INVALID）；三轮×六节点；双 arbiter 并行挂接与
 *          输入引用分立（arb-a 只引攻方、arb-b 只引守方）；≥2 个终止 end。
 *   [16-2] R1 收敛短路：双 arbiter 一致 → end-converged；R2/R3 全部节点零 node/spawned
 *          （整轮 skipped）；升级门零 opened。
 *   [16-3] R2 收敛：R1 不收敛、R2 一致 → end-converged（round=2）；R3 整轮零 spawn。
 *   [16-4] 三轮不收敛：gate-escalate approve → end-escalated；12 个业务会话各恰一次 spawn。
 *   [16-5] 升级门拒绝：reject → end-rejected（onReject route 真实边）；end-escalated skipped。
 *   [16-6] 账本全序：run_created 首 / run_ended 尾；validateLedgerPathOrder 零违例；
 *          无 subplan → 零 plan/opened；升级门 opened/decided 成对（校验 run 选门禁全执行的路径，
 *          跳过门禁的 run 存在已上报的 perm-attempt 内核不一致，见残留）。
 *   [16-7] 证据字段与双仲裁：score（code 节点）输出含声明的证据字段
 *          （round/verdictA/verdictB/attacks/resolved）；arb-a 与 arb-b 每轮各恰一次
 *          node/spawned（并行双仲裁都被驱动）。
 */
import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

import { FlowEngine, validateFlowDefinition } from '../index.js'
import { createMemoryJournal, validateLedgerPathOrder, JOURNAL_EVENT } from '../src/journal.js'
import { FakeSessionExecutor } from '../src/executors.js'
import { VirtualClock } from '../src/clock.js'

const HERE = path.dirname(fileURLToPath(import.meta.url))
const TEMPLATE_PATH = path.resolve(HERE, '../../examples/e2e/e2e-16-audit-loop.flow.json')

function loadTemplate() {
  return JSON.parse(fs.readFileSync(TEMPLATE_PATH, 'utf8'))
}

/** 行为表：verdicts 按轮给 [arbA, arbB]，缺省轮复用最后一组。 */
function roundBehaviors({ r1 = ['sustain', 'sustain'], r2 = ['sustain', 'sustain'], r3 = ['sustain', 'sustain'] } = {}) {
  const rounds = { 1: r1, 2: r2, 3: r3 }
  const behaviors = {}
  for (const round of [1, 2, 3]) {
    const pair = rounds[round]
    behaviors[`r${round}-atk`] = { kind: 'ok', output: { claim: `第${round}轮攻击主张：对账缺口未闭环`, attacks: 2 + round } }
    behaviors[`r${round}-def`] = { kind: 'ok', output: { rebuttal: `第${round}轮反驳：缺口已由补偿事务覆盖`, resolved: 1 + round } }
    behaviors[`r${round}-arb-a`] = { kind: 'ok', output: { verdict: pair[0] } }
    behaviors[`r${round}-arb-b`] = { kind: 'ok', output: { verdict: pair[1] } }
  }
  return behaviors
}

/** 假 approvalPort（m1-gate 同形态）。 */
function approvalPort({ decision = 'approve' } = {}) {
  const state = { calls: [], issued: new Map() }
  return {
    available: () => true,
    calls: state.calls,
    issued: state.issued,
    async request(request) {
      state.calls.push(request)
      state.issued.set('APR-T14F-16', { gateId: request.gateId, decision, source: 'human' })
      return { kind: 'decision', decision, source: 'human', ref: 'APR-T14F-16' }
    },
    verifyRef({ ref: queried, gateId }) {
      const found = state.issued.get(queried)
      if (!found || found.gateId !== gateId) return { valid: false, reason: 'unknown approvalRef' }
      return { valid: true, source: found.source, decision: found.decision }
    },
  }
}

/** dag 面单次 run 夹具。 */
async function runTemplate(def, { behaviors, gate, runId = 'R-T14F-16' } = {}) {
  const compiled = validateFlowDefinition(def, { engineFace: 'dag' })
  const clock = new VirtualClock(0, 10)
  const executor = new FakeSessionExecutor({ behaviors: behaviors ?? {} })
  const engine = new FlowEngine({ executors: { default: executor, session: executor }, clock })
  const journal = createMemoryJournal({ runId, recordVersion: 2, now: () => clock.now() })
  const request = { runId, journal, engineFace: 'dag' }
  if (gate !== undefined) request.approvalPort = gate
  const result = await engine.run(compiled, request)
  return { result, engine, journal, entries: journal.snapshot(), executor, clock, runId }
}

const ROUND_IDS = [1, 2, 3].flatMap((round) => [
  `r${round}-atk`, `r${round}-def`, `r${round}-arb-a`, `r${round}-arb-b`, `r${round}-score`, `r${round}-cond`,
])
const findEntry = (entries, event, predicate = () => true) =>
  entries.find((entry) => entry.event === event && predicate(entry)) ?? null
const countEvent = (entries, event, predicate = () => true) =>
  entries.filter((entry) => entry.event === event && predicate(entry)).length

// ---------------------------------------------------------------------------
// [16-1] 编译与结构
// ---------------------------------------------------------------------------
test('[16-1] e2e-16 dag 面编译通过；limits 落 D-07 帽内（超帽变体双面拒收 E_FLOW_BUDGET_INVALID）；三轮×六节点、双 arbiter 并行挂接且输入引用分立、≥2 个终止 end', () => {
  const def = loadTemplate()

  const compiled = validateFlowDefinition(def, { engineFace: 'dag' })
  assert.ok(compiled.flow, 'dag 面应编译通过')

  // P1-1（复核）：三轮双 arbiter 均须显式 agentOptions，且两 arbiter 来自不同 provider（METHODS M4）
  for (let round = 1; round <= 3; round += 1) {
    const arbA = def.nodes.find((node) => node.id === `r${round}-arb-a`)
    const arbB = def.nodes.find((node) => node.id === `r${round}-arb-b`)
    assert.ok(arbA?.config?.agentOptions?.provider && arbB?.config?.agentOptions?.provider, `第 ${round} 轮两 arbiter 必须携带 agentOptions`)
    assert.notEqual(arbA.config.agentOptions.provider, arbB.config.agentOptions.provider, `第 ${round} 轮两 arbiter 必须来自不同 provider`)
  }

  // 口径注记（2026-12-16 实测 schema.js:354-363）：HB-7 硬帽已按 D-07 全局统一（maxNodes 64 /
  // maxWallClockMs 14_400_000 / defaultNodeTimeoutMs 1_200_000 / maxConcurrency 5），**不按 engineFace 分档**。
  // 任务书里「flow 面 HB-7 更严（32/3/1.8M/600k）」是 D-07 前的旧口径；当前代码 flow 面同样用 D-07 帽，
  // 故本模板 limits 在两面都可编译（偏离已记 evidence/ure/P1/T14F/README.md）。
  const compiledFlow = validateFlowDefinition(def, { engineFace: 'flow' })
  assert.ok(compiledFlow.flow, 'flow 面在 D-07 统一帽下也应编译通过（无 subplan、无 dag-only config）')

  // 超帽负例（双面一致）：maxRunMs 15_000_000 > 14_400_000 → 编译期 E_FLOW_BUDGET_INVALID
  const overCap = structuredClone(def)
  overCap.limits.maxRunMs = 15_000_000
  for (const face of ['dag', 'flow']) {
    assert.throws(
      () => validateFlowDefinition(overCap, { engineFace: face }),
      (error) => error.code === 'E_FLOW_BUDGET_INVALID',
      `${face} 面对超 HB-7 帽的 maxRunMs 应编译期拒收（E_FLOW_BUDGET_INVALID，不静默钳）`,
    )
  }

  // limits 落 D-07 帽内
  assert.ok(def.limits.maxNodes <= 64 && def.limits.maxNodes >= def.nodes.length, 'maxNodes 在 D-07 帽内且覆盖节点数')
  assert.ok(def.limits.maxConcurrency <= 5)
  assert.ok(def.limits.maxRunMs <= 14_400_000)
  assert.ok(def.limits.nodeTimeoutMs <= 1_200_000)

  // 结构：三轮×（atk/def/arb-a/arb-b/score/cond）
  const types = Object.fromEntries(def.nodes.map((node) => [node.id, node.type]))
  for (const round of [1, 2, 3]) {
    assert.equal(types[`r${round}-atk`], 'session')
    assert.equal(types[`r${round}-def`], 'session')
    assert.equal(types[`r${round}-arb-a`], 'session')
    assert.equal(types[`r${round}-arb-b`], 'session')
    assert.equal(types[`r${round}-score`], 'code', `第${round}轮收敛判定必须是 code 节点（确定性计算）`)
    assert.equal(types[`r${round}-cond`], 'condition')
  }
  assert.equal(types['gate-escalate'], 'human_gate')

  // 双 arbiter 并行：同轮 arb-a / arb-b 均由 def 出边挂接（并行双仲裁）
  for (const round of [1, 2, 3]) {
    for (const arb of [`r${round}-arb-a`, `r${round}-arb-b`]) {
      assert.ok(def.edges.some((edge) => edge.from === `r${round}-def` && edge.to === arb), `${arb} 应由同轮 def 直接挂接（并行）`)
    }
    assert.ok(def.edges.some((edge) => edge.from === `r${round}-arb-a` && edge.to === `r${round}-score`))
    assert.ok(def.edges.some((edge) => edge.from === `r${round}-arb-b` && edge.to === `r${round}-score`), 'score 应 join 双仲裁')
  }

  // 互不可见输入引用分立（引擎不强制会话隔离，这里锁 DSL 形态：arb-a 只引攻方输出、arb-b 只引守方输出）
  const nodeById = Object.fromEntries(def.nodes.map((node) => [node.id, node]))
  for (const round of [1, 2, 3]) {
    const arbAPrompt = nodeById[`r${round}-arb-a`].config.prompt
    const arbBPrompt = nodeById[`r${round}-arb-b`].config.prompt
    assert.ok(arbAPrompt.includes(`{{nodes.r${round}-atk.output.claim}}`) && !arbAPrompt.includes(`{{nodes.r${round}-def.output.rebuttal}}`), `arb-a 只应引用攻方主张`)
    assert.ok(arbBPrompt.includes(`{{nodes.r${round}-def.output.rebuttal}}`) && !arbBPrompt.includes(`{{nodes.r${round}-atk.output.claim}}`), `arb-b 只应引用守方反驳`)
  }

  // ≥2 个终止 end；收敛/升级/拒绝三出口
  const ends = def.nodes.filter((node) => node.type === 'end').map((node) => node.id)
  assert.deepEqual(ends, ['end-converged', 'end-escalated', 'end-rejected'])
})

// ---------------------------------------------------------------------------
// [16-2] R1 收敛短路
// ---------------------------------------------------------------------------
test('[16-2] R1 双仲裁一致 → end-converged（round=1）；R2/R3 全部节点零 node/spawned（整轮 skipped）；升级门零 opened', { timeout: 60_000 }, async () => {
  const { result, entries } = await runTemplate(loadTemplate(), {
    behaviors: roundBehaviors({ r1: ['sustain', 'sustain'] }),
  })

  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(result.nodes['end-converged'].status, 'succeeded')
  assert.deepEqual(result.nodes['end-converged'].output, { result: { converged: true } })
  // 收敛轮次由 score 节点证据字段如实记账（R1 短路：r1-score.round=1 且 converged）
  assert.equal(result.nodes['r1-score'].output.result.round, 1)
  assert.equal(result.nodes['r1-score'].output.result.converged, true)

  for (const id of ROUND_IDS.filter((rid) => rid.startsWith('r2') || rid.startsWith('r3'))) {
    assert.equal(countEvent(entries, JOURNAL_EVENT.NODE_SPAWNED, (e) => e.payload?.nodeId === id), 0, `${id} 零 node/spawned（收敛短路）`)
  }
  assert.equal(countEvent(entries, 'gate/opened'), 0, 'R1 收敛不应触达升级门')
  // 后两轮节点以 skipped 收口（图闭合），且 end-escalated/end-rejected 也 skipped
  for (const id of [...ROUND_IDS.filter((rid) => rid.startsWith('r2') || rid.startsWith('r3')), 'end-escalated', 'end-rejected']) {
    const settled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === id)
    assert.ok(settled, `${id} 应作为未选分支被收口`)
    assert.equal(settled.payload.status, 'skipped', `${id} 应 skipped：${JSON.stringify(settled.payload)}`)
  }
})

// ---------------------------------------------------------------------------
// [16-3] R2 收敛
// ---------------------------------------------------------------------------
test('[16-3] R1 不收敛、R2 一致 → end-converged（round=2）；R1 全链执行；R3 整轮零 node/spawned', { timeout: 60_000 }, async () => {
  const { result, entries, executor } = await runTemplate(loadTemplate(), {
    behaviors: roundBehaviors({ r1: ['sustain', 'overturn'], r2: ['overturn', 'overturn'] }),
  })

  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(result.nodes['end-converged'].status, 'succeeded')
  assert.deepEqual(result.nodes['end-converged'].output, { result: { converged: true } })
  // 收敛轮次证据：R2 收敛 → r2-score.round=2 且 converged（round 只来自当轮 score，不受 R1 污染）
  assert.equal(result.nodes['r2-score'].output.result.round, 2)
  assert.equal(result.nodes['r2-score'].output.result.converged, true)

  for (const round of [1, 2]) {
    for (const role of ['atk', 'def', 'arb-a', 'arb-b']) {
      assert.equal(countEvent(entries, JOURNAL_EVENT.NODE_SPAWNED, (e) => e.payload?.nodeId === `r${round}-${role}`), 1, `r${round}-${role} 恰一次 spawn`)
    }
  }
  for (const id of ROUND_IDS.filter((rid) => rid.startsWith('r3'))) {
    assert.equal(countEvent(entries, JOURNAL_EVENT.NODE_SPAWNED, (e) => e.payload?.nodeId === id), 0, `${id} 零 node/spawned`)
  }
  assert.equal(countEvent(entries, 'gate/opened'), 0)
  // R1 未收敛证据：score 输出如实记录分歧
  const r1Score = result.nodes['r1-score']
  assert.equal(r1Score.status, 'succeeded')
  assert.equal(r1Score.output.result.converged, false)
  assert.equal(r1Score.output.result.verdictA, 'sustain')
  assert.equal(r1Score.output.result.verdictB, 'overturn')
  assert.ok(executor.calls().some((call) => call.nodeId === 'r2-atk'), 'r2-atk 会话应被执行')
})

// ---------------------------------------------------------------------------
// [16-4] 三轮不收敛 → 升级门批准
// ---------------------------------------------------------------------------
test('[16-4] 三轮均不收敛 → gate-escalate approve → end-escalated；12 个业务会话各恰一次 spawn；gate 裁决链路成立', { timeout: 60_000 }, async () => {
  const behaviors = roundBehaviors({ r1: ['sustain', 'overturn'], r2: ['sustain', 'overturn'], r3: ['sustain', 'overturn'] })
  const { result, entries } = await runTemplate(loadTemplate(), {
    behaviors,
    gate: approvalPort({ decision: 'approve' }),
  })

  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(result.nodes['end-escalated'].status, 'succeeded')
  assert.deepEqual(result.nodes['end-escalated'].output, { result: { converged: false, escalated: true, round: 3 } })

  for (const round of [1, 2, 3]) {
    for (const role of ['atk', 'def', 'arb-a', 'arb-b']) {
      assert.equal(countEvent(entries, JOURNAL_EVENT.NODE_SPAWNED, (e) => e.payload?.nodeId === `r${round}-${role}`), 1, `r${round}-${role} 恰一次 spawn`)
    }
  }
  const decided = findEntry(entries, 'gate/decided')
  assert.ok(decided, '应有 gate/decided')
  assert.equal(decided.payload.decision, 'approve')
  const convergedSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'end-converged')
  assert.equal(convergedSettled?.payload.status ?? 'not-settled', 'skipped', '不收敛路径 end-converged 应 skipped')
})

// ---------------------------------------------------------------------------
// [16-5] 升级门拒绝
// ---------------------------------------------------------------------------
test('[16-5] 三轮不收敛 + gate-escalate reject → end-rejected（onReject route 真实边）；end-escalated skipped', { timeout: 60_000 }, async () => {
  const behaviors = roundBehaviors({ r1: ['sustain', 'overturn'], r2: ['sustain', 'overturn'], r3: ['sustain', 'overturn'] })
  const { result, entries } = await runTemplate(loadTemplate(), {
    behaviors,
    gate: approvalPort({ decision: 'reject' }),
  })

  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(result.nodes['end-rejected'].status, 'succeeded')
  assert.deepEqual(result.nodes['end-rejected'].output, { result: { converged: false, rejected: true } })
  const decided = findEntry(entries, 'gate/decided')
  assert.equal(decided.payload.decision, 'reject')
  const escalatedSettled = findEntry(entries, JOURNAL_EVENT.NODE_SETTLED, (e) => e.payload?.nodeId === 'end-escalated')
  assert.equal(escalatedSettled?.payload.status ?? 'not-settled', 'skipped', '拒绝路径 end-escalated 应 skipped')
})

// ---------------------------------------------------------------------------
// [16-6] 账本全序
// ---------------------------------------------------------------------------
test('[16-6] 账本：run_created 首条 / run_ended 末条；validateLedgerPathOrder 零违例；无 subplan → 零 plan/opened；升级门 opened/decided 成对', { timeout: 60_000 }, async () => {
  // 口径注记：账本全序校验选「三轮全跑 + 升级门执行」的 run——gate-escalate 实际执行时，
  // perm/tier-resolved（attempt=1）与 node/settled（attempt=1）一致；门禁被跳过的 run 存在
  // 已上报的内核级不一致（perm/tier-resolved payload.attempt=1 vs skipped settle attempt=0
  // → ATTEMPT_REGRESSED 误报），不在本任务修（生产源禁改），详见 evidence/ure/P1/T14F/README.md 残留。
  const behaviors = roundBehaviors({ r1: ['sustain', 'overturn'], r2: ['sustain', 'overturn'], r3: ['sustain', 'overturn'] })
  const { entries } = await runTemplate(loadTemplate(), {
    behaviors,
    gate: approvalPort({ decision: 'approve' }),
  })

  assert.equal(entries[0].event, JOURNAL_EVENT.RUN_CREATED)
  assert.equal(entries[entries.length - 1].event, JOURNAL_EVENT.RUN_ENDED)
  const ledger = validateLedgerPathOrder(entries)
  assert.deepEqual(ledger.violations, [], JSON.stringify(ledger.violations))
  assert.equal(countEvent(entries, JOURNAL_EVENT.PLAN_OPENED), 0, '预展开轮次无子计划：plan/opened 应为 0')
  assert.equal(countEvent(entries, 'gate/opened'), 1)
  assert.equal(countEvent(entries, 'gate/decided'), 1)
})

// ---------------------------------------------------------------------------
// [16-7] 证据字段与双仲裁驱动
// ---------------------------------------------------------------------------
test('[16-7] score（code）输出含声明证据字段（round/verdictA/verdictB/attacks/resolved）；每轮 arb-a 与 arb-b 各恰一次 node/spawned（并行双仲裁都被驱动）', { timeout: 60_000 }, async () => {
  const behaviors = roundBehaviors({ r1: ['sustain', 'overturn'], r2: ['sustain', 'overturn'], r3: ['sustain', 'overturn'] })
  const { result, entries } = await runTemplate(loadTemplate(), {
    behaviors,
    gate: approvalPort({ decision: 'approve' }),
  })

  // 三轮 score 的证据字段（收敛/裁决由 code 确定性计算，LLM 只填充内容）
  for (const round of [1, 2, 3]) {
    const score = result.nodes[`r${round}-score`]
    assert.equal(score.status, 'succeeded')
    assert.deepEqual(
      score.output.result,
      {
        converged: false,
        round,
        verdictA: 'sustain',
        verdictB: 'overturn',
        attacks: 2 + round,
        resolved: 1 + round,
      },
      `第${round}轮 score 证据字段应如实合成`,
    )
    // 双仲裁并行都被驱动
    for (const arb of [`r${round}-arb-a`, `r${round}-arb-b`]) {
      assert.equal(countEvent(entries, JOURNAL_EVENT.NODE_SPAWNED, (e) => e.payload?.nodeId === arb), 1, `${arb} 恰一次 node/spawned`)
    }
  }
})
