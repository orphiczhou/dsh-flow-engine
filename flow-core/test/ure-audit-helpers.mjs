// URE/T-U31（K-11）测试辅助：dag 面账本每条事件都带通用审计字段（path / planId / attempt / actor / deadline）。
// 既有任务用例原本对整份 payload 做相等断言——这里把「审计通用字段」单独校验形状与缺省值，其余业务键仍逐一相等
// （不削弱：事件自带的 attempt / actor（事件级字符串）/ deadline 仍参与相等比较）。
import assert from 'node:assert/strict'

/** 引擎缺省 `actor{kind,id}`。 */
export const ENGINE_ACTOR = Object.freeze({ kind: 'engine', id: 'flow-core' })

/**
 * @param {Record<string, any>} actual 账本条目的 payload
 * @param {Record<string, any>} expected 业务键的期望（可含 attempt / actor / deadline——含则必须相等）
 * @param {string} [message]
 * @param {{ gate?: boolean }} [options] `gate: true` = gate/* 事件（不要求 deadline）
 */
export function assertPayloadWithAudit(actual, expected, message = 'payload', options = {}) {
  const pick = (obj) => {
    const { path, planId, attempt, actor, deadline, ...rest } = obj
    return { path, planId, attempt, actor, deadline, rest }
  }
  const a = pick(actual)
  const e = pick(expected)
  if (e.path !== undefined) assert.equal(a.path, e.path, `${message}：path`)
  else assert.ok(typeof a.path === 'string' && a.path.startsWith('/'), `${message}：path 须为合法路径，实际 ${JSON.stringify(a.path)}`)
  assert.equal(a.planId, null, `${message}：planId（P0 恒 null）`)
  assert.ok(Number.isInteger(a.attempt) && a.attempt >= 1, `${message}：attempt 须为正整数，实际 ${JSON.stringify(a.attempt)}`)
  if (e.attempt !== undefined) assert.equal(a.attempt, e.attempt, `${message}：attempt`)
  if (e.actor !== undefined) {
    if (typeof e.actor === 'string') assert.equal(a.actor, e.actor, `${message}：actor（事件级，保留原取值）`)
    else assert.deepEqual({ ...a.actor }, { ...e.actor }, `${message}：actor`)
  } else {
    assert.deepEqual({ ...a.actor }, { ...ENGINE_ACTOR }, `${message}：actor`)
  }
  if (options.gate !== true) {
    if (e.deadline !== undefined) assert.equal(a.deadline, e.deadline, `${message}：deadline`)
    else assert.ok(a.deadline === null || Number.isFinite(a.deadline), `${message}：deadline 须为有限数或 null，实际 ${JSON.stringify(a.deadline)}`)
  }
  assert.deepEqual(a.rest, e.rest, message)
}
