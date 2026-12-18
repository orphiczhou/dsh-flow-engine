/**
 * 台账 §8.6 #7 · `flow_send` 错误形状渲染（2026-11-15 真机发现，P lane 小修批）。
 *
 * 缺陷史：execute 的 errorResult（{ok:false,status:'failed',error:{code,message,…}}）也走
 * renderFlowSend 成功分支 → 错误码/消息渲染为 `?` 占位符不可见（真机 n1 超时返回
 * `E_CONTINUE_TIMEOUT` 形状时，模型可见文本只有 `[flow_send] run=? node=? …` + no assistant text，
 * 差点误判为「形状未知」）。
 *
 * 断言点：
 *   ① 错误形状 → 首行 `[flow_send] error <CODE>: <message>`（code/message 可见，无 `?` 占位符）；
 *   ② 超时形状（E_CONTINUE_TIMEOUT + error.messageId）→ messageId 随行带出；
 *   ③ 成功形状渲染不受影响（回归：首行 run/node/session/attempt/stopReason + output 行保持）；
 *   ④ 非 object 形状 → 原有 unexpected 提示不变。
 */
import test from 'node:test'
import assert from 'node:assert/strict'

import { createFlowTools } from '../lib/tools.js'

function makeDefinitions() {
  return createFlowTools({
    engineResolver: { get: async () => ({ kind: 'flow-core', engineInfo: { kind: 'flow-core' } }) },
    config: {},
    log: () => {},
    ports: {},
  })
}

function renderText(definitions, value) {
  const definition = definitions.find((item) => item.name === 'flow_send')
  assert.ok(definition, 'flow_send 工具必须已注册')
  const blocks = definition.output.render([], value)
  assert.ok(Array.isArray(blocks) && blocks.length === 1 && typeof blocks[0].text === 'string')
  return blocks[0].text
}

test('[§8.6#7] 错误形状首行显式呈现 code/message（不再吞成 ? 占位符）', () => {
  const text = renderText(makeDefinitions(), {
    ok: false,
    status: 'failed',
    error: { code: 'E_PERM_DENIED', message: 'caller is not the direct parent session of target' },
  })
  assert.ok(text.startsWith('[flow_send] error E_PERM_DENIED: '), text.split('\n')[0])
  assert.ok(text.includes('direct parent session'), text)
  assert.ok(!text.includes('run=?'), '不得再出现 ? 占位符首行')
  assert.ok(!text.includes('no assistant text'), '错误形状不得落入成功摘要分支')
})

test('[§8.6#7] 超时形状（E_CONTINUE_TIMEOUT + error.messageId）→ messageId 随行带出', () => {
  const text = renderText(makeDefinitions(), {
    ok: false,
    status: 'failed',
    error: {
      code: 'E_CONTINUE_TIMEOUT',
      message: 'continuation turn did not finish within waitMs (message delivered)',
      messageId: '5f071551-56a5-4b21-a288-6b3769134089',
      runId: 'E2E2-M12-T6-20261115',
      nodeId: 'n1',
    },
  })
  assert.ok(text.startsWith('[flow_send] error E_CONTINUE_TIMEOUT: '), text.split('\n')[0])
  assert.ok(text.includes('messageId=5f071551'), 'messageId 必须随行带出（真机判读依据）')
})

test('[§8.6#7] 成功形状渲染不受影响（回归）', () => {
  const text = renderText(makeDefinitions(), {
    ok: true,
    runId: 'R-render-1',
    nodeId: 'n2',
    attempt: 1,
    sessionId: '18805851-942c-4125-9850-a0ed2878bd88',
    messageId: 'msg-1',
    stopReason: 'completed',
    output: 'CONTINUED-n2-DONE',
  })
  assert.ok(
    text.startsWith('[flow_send] run=R-render-1 node=n2 session=18805851 attempt=1 stopReason=completed'),
    text.split('\n')[0],
  )
  assert.ok(text.includes('messageId=msg-1'), text)
  assert.ok(text.includes('CONTINUED-n2-DONE'), text)
})

test('[§8.6#7] 边界：error.code 缺失时回落 E_INTERNAL（不裸抛、不静默）', () => {
  const text = renderText(makeDefinitions(), { ok: false, status: 'failed', error: { message: 'boom' } })
  assert.ok(text.startsWith('[flow_send] error E_INTERNAL: boom'), text.split('\n')[0])
})
