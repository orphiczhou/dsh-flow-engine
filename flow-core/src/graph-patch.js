/**
 * L2 运行时扩图（graphPatch）**契约与校验**（M1/T2；D13：M1 只保契约，不实现执行）。
 *
 * 合同来源：`docs/04-架构设计.md` §3.10（五条硬规则）。
 *   - ops 只能是 addNode / addEdge（append-only，无 remove/update）；
 *   - addEdge.from 必须是已提交节点、to 必须是未启动节点（本模块只做结构校验，
 *     节点状态判定属执行期，M1 不执行）；
 *   - 新图须过 G1 全集 + 无环 + 预算（执行期规则，M1 不执行）；
 *   - 原子生效（执行期）；
 *   - graph/patched 必须先于任何新节点 node/start（执行期）。
 *
 * M1 的职责只有三件：
 *   1) 数据结构存在（graphPatch 形状可构造）；
 *   2) 编译期/调用期**校验并拒绝**非法 patch（未知 op、缺字段、baseGraphHash 不符）；
 *   3) **执行入口不存在**——`applyGraphPatch()` 一律抛 E_L2_NOT_IMPLEMENTED（A66 负向）。
 */

import { ERROR_CODES, flowError } from './errors.js'

/** 允许的 patch 操作（append-only）。 */
export const GRAPH_PATCH_OPS = Object.freeze(['addNode', 'addEdge'])
const OP_SET = new Set(GRAPH_PATCH_OPS)

/** @param {unknown} value */
function isPlainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

/**
 * 校验 graphPatch 结构（不执行、不改图）。
 * @param {any} patch
 * @param {{ graphHash?: string }} [context] 传入当前 run 的 graphHash 时校验 baseGraphHash 一致性
 * @returns {{ ok: boolean, violations: Array<{ path: string, message: string, code?: string }> }}
 */
export function validateGraphPatch(patch, context = {}) {
  /** @type {Array<{ path: string, message: string }>} */
  const violations = []
  const push = (path, message) => violations.push({ path, message })

  if (!isPlainObject(patch)) {
    push('$', 'graphPatch 必须是对象')
    return fail()
  }
  if (typeof patch.patchId !== 'string' || patch.patchId.trim() === '') {
    push('patchId', 'patchId 必须是非空字符串')
  }
  if (typeof patch.baseGraphHash !== 'string' || patch.baseGraphHash.trim() === '') {
    push('baseGraphHash', 'baseGraphHash 必须是非空字符串（防并发改图）')
  } else if (typeof context.graphHash === 'string' && patch.baseGraphHash !== context.graphHash) {
    push(
      'baseGraphHash',
      `baseGraphHash 与当前 graphHash 不一致（patch=${patch.baseGraphHash}，current=${context.graphHash}）`,
    )
  }
  if (!Array.isArray(patch.ops) || patch.ops.length === 0) {
    push('ops', 'ops 必须是非空数组')
    return fail()
  }
  patch.ops.forEach((op, index) => {
    const at = `ops[${index}]`
    if (!isPlainObject(op)) {
      push(at, 'op 必须是对象')
      return
    }
    if (typeof op.op !== 'string' || !OP_SET.has(op.op)) {
      push(
        `${at}.op`,
        `未知/不允许的 op ${JSON.stringify(op.op)}（append-only，只允许：${GRAPH_PATCH_OPS.join(', ')}）`,
      )
      return
    }
    if (op.op === 'addNode') {
      if (!isPlainObject(op.node)) push(`${at}.node`, 'addNode 必须携带 node 对象')
      else {
        if (typeof op.node.id !== 'string' || op.node.id.trim() === '') push(`${at}.node.id`, 'node.id 必须是非空字符串')
        if (typeof op.node.type !== 'string' || op.node.type.trim() === '') push(`${at}.node.type`, 'node.type 必须是非空字符串')
      }
    } else if (op.op === 'addEdge') {
      if (typeof op.from !== 'string' || op.from.trim() === '') push(`${at}.from`, 'addEdge.from 必须是非空字符串')
      if (typeof op.to !== 'string' || op.to.trim() === '') push(`${at}.to`, 'addEdge.to 必须是非空字符串')
    }
  })
  return fail()

  function fail() {
    return {
      ok: violations.length === 0,
      violations: violations.map((violation) => ({ ...violation, code: ERROR_CODES.E_DSL_INVALID })),
    }
  }
}

/**
 * 断言 graphPatch 合法；非法 → E_DSL_INVALID（violations 全量）。
 * @param {any} patch
 * @param {{ graphHash?: string }} [context]
 */
export function assertGraphPatch(patch, context = {}) {
  const result = validateGraphPatch(patch, context)
  if (!result.ok) {
    flowError(ERROR_CODES.E_DSL_INVALID, `graphPatch 校验失败（${result.violations.length} 项）`, {
      violations: result.violations,
    })
  }
  return true
}

/**
 * L2 执行入口（M1 故意不存在实现）：任何调用都 fail-closed。
 * D13：执行 M2 评估 / M3 交付；M1 只有契约与校验。
 * @returns {never}
 */
export function applyGraphPatch() {
  flowError(
    ERROR_CODES.E_L2_NOT_IMPLEMENTED,
    'L2 运行时扩图（graphPatch 执行）在 M1 不实现（D13：仅保留契约与校验；执行 M2 评估 / M3 交付）',
  )
}
