/**
 * PR-04（D-14）· T-C4 读面投影：snapshot `cycles` 只读视图。
 *
 * 覆盖：
 * - dag 面 run 结果 `cycles` 最小形状（regionId/entryId/backEdge{from,to,maxTraversals}/
 *   traversals/iteration/status/reason）；
 * - flow 面结果 / 无环 dag 面结果零形状变化（无 `cycles` 键）；
 * - `toRunSnapshot`（run 返回体）透传 `cycles`；flow 面不透传；
 * - `fold` 的 cycles Map（regionId/status/traversals/iteration|iterations/reason）+ 域内节点
 *   attempts 保留 / 边终态（回边 not_taken、边界边 taken）——快照读面的事实源；
 * - `createEngine` 适配层 status()（从 journal 回放）投影 `cycles`（fold 派生最小形状）；
 *   flow 面账本 → status 无 `cycles` 键（读面形状不变）。
 */

import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'

import { createEngine, fold, toRunSnapshot } from '../index.js'
import { flowDef, sessionNode } from './helpers.mjs'
import { cycleFlowDef, dagHarness } from './ure-tc0-cycle-fixtures.mjs'

test('[T-C4] dag 面 run 结果 cycles 最小形状（3 轮 × maxT=2，traversal-cap 出口）', async () => {
  const h = dagHarness(cycleFlowDef({ maxTraversals: 2 }), { runId: 'tc4-result' })
  const result = await h.run()
  assert.equal(result.status, 'succeeded')
  assert.ok(Array.isArray(result.cycles), 'dag 面回边 run 结果带 cycles')
  assert.deepEqual(result.cycles, [
    {
      regionId: 'cycle-0',
      entryId: 'a',
      backEdge: { from: 'c', to: 'a', maxTraversals: 2 },
      traversals: 2,
      iteration: 3,
      status: 'exited',
      reason: 'traversal-cap',
    },
  ])
})

test('[T-C4] 零形状变化：flow 面 run / 无环 dag 面 run 均无 cycles 键', async () => {
  // 无环流程（去掉回边）：flow 面 & dag 面都不带 cycles。
  const acyclicDef = cycleFlowDef({})
  acyclicDef.edges = acyclicDef.edges.filter((edge) => edge.back !== true)

  const hFlow = dagHarness(acyclicDef, { runId: 'tc4-acyclic-flow' })
  const flowResult = await hFlow.engine.run(hFlow.pack, { runId: 'tc4-acyclic-flow', journal: hFlow.journal })
  assert.equal(flowResult.status, 'succeeded')
  assert.ok(!('cycles' in flowResult), '无环流程引擎结果不出现 cycles 键')

  const hDag = dagHarness(acyclicDef, { runId: 'tc4-acyclic-dag' })
  const dagResult = await hDag.run()
  assert.equal(dagResult.status, 'succeeded')
  assert.ok(!('cycles' in dagResult), '无环 dag 面结果不出现 cycles 键')
})

test('[T-C4] toRunSnapshot：dag 面 run 返回体透传 cycles；flow 面无该键', async () => {
  const h = dagHarness(cycleFlowDef({ maxTraversals: 2 }), { runId: 'tc4-snapshot-run' })
  const result = await h.run()
  const snapshot = toRunSnapshot(result)
  assert.deepEqual(snapshot.cycles, result.cycles, 'run 返回体（toRunSnapshot）透传 cycles')

  const acyclicDef = cycleFlowDef({})
  acyclicDef.edges = acyclicDef.edges.filter((edge) => edge.back !== true)
  const hFlow = dagHarness(acyclicDef, { runId: 'tc4-snapshot-flow' })
  const flowResult = await hFlow.engine.run(hFlow.pack, { runId: 'tc4-snapshot-flow', journal: hFlow.journal })
  assert.ok(!('cycles' in toRunSnapshot(flowResult)), 'flow 面 run 返回体无 cycles 键')
})

test('[T-C4] fold cycles Map：域状态 + 节点 attempts 保留 + 边终态（快照事实源）', async () => {
  // maxT=5（门限不到）+ backWhen round<3：第 3 轮条件不成立 → reason='condition'（D6 顺序：门限先于条件，
  // 门限未到时条件出口才可见）。
  const h = dagHarness(cycleFlowDef({ maxTraversals: 5, backWhen: { lt: ['@vars.round', 3] } }), { runId: 'tc4-fold' })
  await h.run()
  const replay = fold(h.journal.snapshot())
  // cycles Map：regionId → {status,traversals,iterations,reason}。
  assert.ok(replay.cycles instanceof Map)
  assert.deepEqual(replay.cycles.get('cycle-0'), {
    regionId: 'cycle-0',
    status: 'exited',
    traversals: 2,
    iterations: 3,
    reason: 'condition',
  })
  // 域内节点：attempts 跨重臂累计保留；出口后终态 succeeded；输出 = 最后一轮。
  assert.equal(replay.nodeStates.get('a').attempts, 3)
  assert.equal(replay.nodeStates.get('a').status, 'succeeded')
  assert.deepEqual(replay.nodeStates.get('a').output, { round: 3 })
  // 边终态：回边（第 3 轮条件不成立）not_taken；边界边（出口轮求值成立）taken。
  assert.equal(replay.edgeStates.get('c->a'), 'not_taken')
  assert.equal(replay.edgeStates.get('c->end'), 'taken')
})

test('[T-C4] createEngine 适配层：status() 从 journal 回放投影 cycles（dag 面）；flow 面无该键', async () => {
  const storageDir = fs.mkdtempSync(path.join(os.tmpdir(), 'pr04-tc4-'))
  try {
    // 桥形执行器（executor.run(nodeSpec, input, scope)）：a 每轮输出 {round: attempt}；其余节点输出占位。
    const roundCounter = { a: 0 }
    const executor = {
      run: async (nodeSpec, _input, scope) => {
        const output =
          nodeSpec.id === 'a' ? { round: (roundCounter.a += 1) } : { ok: true }
        return {
          output,
          sessionId: `fake:${scope.runId}:${nodeSpec.id}`,
          stopReason: 'completed',
        }
      },
    }
    const engine = createEngine({ executor, config: { storageDir } })
    const runSnapshot = await engine.run({
      flow: cycleFlowDef({ id: 'tc4-adapter', maxTraversals: 2 }),
      runId: 'tc4-adapter-run',
      engineFace: 'dag',
    })
    assert.equal(runSnapshot.status, 'succeeded', JSON.stringify(runSnapshot.error))
    assert.deepEqual(runSnapshot.cycles, [
      {
        regionId: 'cycle-0',
        entryId: 'a',
        backEdge: { from: 'c', to: 'a', maxTraversals: 2 },
        traversals: 2,
        iteration: 3,
        status: 'exited',
        reason: 'traversal-cap',
      },
    ])
    // status()（不执行，从 journal 回放）：fold 派生最小形状（regionId/status/traversals/iterations/reason）。
    const status = await engine.status({ runId: 'tc4-adapter-run' })
    assert.equal(status.status, 'succeeded')
    assert.deepEqual(status.cycles, [
      { regionId: 'cycle-0', status: 'exited', traversals: 2, iterations: 3, reason: 'traversal-cap' },
    ])
    assert.equal(status.vars.round, 3, 'varWrites 终值经回放可见')
    assert.equal(status.nodes.find((node) => node.id === 'a').attempts, 3)

    // flow 面无环 run（同引擎实例）：status 无 cycles 键（读面形状不变）。
    const acyclicDef = cycleFlowDef({ id: 'tc4-adapter-linear' })
    acyclicDef.edges = acyclicDef.edges.filter((edge) => edge.back !== true)
    const flowRun = await engine.run({ flow: acyclicDef, runId: 'tc4-adapter-flow' })
    assert.equal(flowRun.status, 'succeeded')
    assert.ok(!('cycles' in flowRun), 'flow 面 run 返回体无 cycles')
    const flowStatus = await engine.status({ runId: 'tc4-adapter-flow' })
    assert.ok(!('cycles' in flowStatus), 'flow 面 status 无 cycles（账本无 cycle 事件）')
  } finally {
    fs.rmSync(storageDir, { recursive: true, force: true })
  }
})
