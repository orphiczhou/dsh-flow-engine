/**
 * [A61/header-label] 读侧工具文本首行标签用例（2026-11-11 真机发现）。
 *
 * 真机事实：flow_status 的模型可见文本首行曾错误显示 `flow_run ...`（renderRunSnapshot 共用且硬编码前缀）；
 * 修复：renderRunSnapshot(snapshot, toolName)，flow_status/flow_resume 分别传入自己的名字。
 * 断言：三工具渲染首行标签与工具名一致；node/gate 行不受影响（同一快照渲染）。
 */
import test from 'node:test'
import assert from 'node:assert/strict'

import { createFlowTools } from '../lib/tools.js'

const SNAPSHOT = Object.freeze({
  runId: 'R-header-1',
  flowId: 'header.flow',
  flowName: 'header.flow',
  status: 'succeeded',
  engine: 'flow-core',
  integrity: { state: 'verified' },
  permTier: null,
  nodes: [
    { id: 'a', type: 'session', status: 'succeeded', durationMs: 12 },
    { id: 'b', type: 'session', status: 'skipped', durationMs: 0 },
  ],
  gates: [],
})

function makeDefinitions() {
  return createFlowTools({
    engineResolver: { get: async () => ({ kind: 'flow-core', engineInfo: { kind: 'flow-core' } }) },
    config: {},
    log: () => {},
    ports: {},
  })
}

function renderText(definitions, name) {
  const definition = definitions.find((item) => item.name === name)
  assert.ok(definition, `${name} 工具必须已注册`)
  const blocks = definition.output.render([], SNAPSHOT)
  assert.ok(Array.isArray(blocks) && blocks.length === 1 && typeof blocks[0].text === 'string')
  return blocks[0].text
}

test('[A61/header-label] flow_run / flow_status / flow_resume 首行标签各自正确（不串名）', () => {
  const definitions = makeDefinitions()
  const runText = renderText(definitions, 'flow_run')
  const statusText = renderText(definitions, 'flow_status')
  const resumeText = renderText(definitions, 'flow_resume')

  assert.ok(runText.startsWith('flow_run R-header-1: succeeded'), runText.split('\n')[0])
  assert.ok(statusText.startsWith('flow_status R-header-1: succeeded'), statusText.split('\n')[0])
  assert.ok(resumeText.startsWith('flow_resume R-header-1: succeeded'), resumeText.split('\n')[0])

  // 节点行走同一投影：三种渲染包含相同节点行（标签差异不得影响内容）
  for (const text of [runText, statusText, resumeText]) {
    assert.ok(text.includes('- a [session] succeeded 12ms'), '节点 a 行必须存在')
    assert.ok(text.includes('- b [session] skipped 0ms'), '节点 b 行必须存在')
  }
  assert.ok(!statusText.startsWith('flow_run '), 'flow_status 不得再显示 flow_run 标签（修复前缺陷）')
})
