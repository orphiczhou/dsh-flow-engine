/**
 * 受限表达式与引用解析（硬代码约束层的"值语言"）。
 *
 * 安全/确定性红线：
 * - 不使用 `eval` / `new Function`，只支持闭集算子（OPS）与内置纯函数；
 * - 所有算子都是纯函数（无 I/O、无时间、无随机），因此同输入必同输出。
 *
 * 引用语法（字符串字面量以 `@` 开头）：
 *   @vars.<path>                    变量池取值
 *   @nodes.<nodeId>.output.<path>   上游节点原始输出（executor 返回的 output/structured）
 *   @nodes.<nodeId>.outputs.<key>   上游节点经 io.outputs 导出的端口
 *   @nodes.<nodeId>.status          上游节点状态（succeeded / failed / skipped ...）
 *   @result.<path>                  当前节点原始输出（仅在 outputs / setVariables / 边条件中可用）
 *   @input.<key>                    当前节点解析后的输入
 *   @flow.id / @flow.var.<name>     流程元信息 / 初始变量
 *
 * 表达式对象语法（恰好一个算子键）：
 *   { "eq": [a, b] }         { "and": [a, b, ...] }      { "coalesce": [a, b, ...] }
 *   { "len": x }             { "obj": { "k": expr } }    { "literal": 任意值 }
 * 详见 OPS。
 */

import { FlowError, ERROR_CODES, flowError } from './errors.js'
import { getPath, isPlainObject, canonicalJson, jsonTypeOf } from './util.js'

/**
 * 表达式作用域。
 * @typedef {object} ExprScope
 * @property {Record<string, unknown>} variables 变量池
 * @property {Record<string, { status: string, output?: unknown, outputs?: Record<string, unknown> }>} nodes 节点视图
 * @property {unknown} [result] 当前节点原始输出
 * @property {Record<string, unknown>} [input] 当前节点输入
 * @property {{ id?: string, vars?: Record<string, unknown> }} [flow] 流程元信息
 */

/**
 * 解析引用字符串（静态校验 / 运行时共用）。
 * @param {string} ref 形如 `@nodes.n1.output.text`
 * @returns {{ kind: 'vars'|'node'|'result'|'input'|'flow', nodeId?: string, field?: string, path: string }}
 */
export function parseRef(ref) {
  if (typeof ref !== 'string' || !ref.startsWith('@')) {
    flowError(ERROR_CODES.E_EXPR_REF_INVALID, `引用必须以 @ 开头：${JSON.stringify(ref)}`)
  }
  const body = ref.slice(1)
  const parts = body.split('.')
  const head = parts[0]
  if (head === 'vars') {
    return { kind: 'vars', path: parts.slice(1).join('.') }
  }
  if (head === 'nodes') {
    const nodeId = parts[1]
    if (!nodeId) flowError(ERROR_CODES.E_EXPR_REF_INVALID, `节点引用缺少 nodeId：${ref}`)
    const field = parts[2]
    if (field === 'output') return { kind: 'node', nodeId, field: 'output', path: parts.slice(3).join('.') }
    if (field === 'outputs') return { kind: 'node', nodeId, field: 'outputs', path: parts.slice(3).join('.') }
    if (field === 'status' && parts.length === 3) return { kind: 'node', nodeId, field: 'status', path: '' }
    flowError(
      ERROR_CODES.E_EXPR_REF_INVALID,
      `节点引用只能取 .output / .outputs / .status：${ref}`,
    )
  }
  if (head === 'result') return { kind: 'result', path: parts.slice(1).join('.') }
  if (head === 'input') return { kind: 'input', path: parts.slice(1).join('.') }
  if (head === 'flow') {
    if (parts[1] === 'id') return { kind: 'flow', field: 'id', path: '' }
    if (parts[1] === 'var') return { kind: 'flow', field: 'var', path: parts.slice(2).join('.') }
    flowError(ERROR_CODES.E_EXPR_REF_INVALID, `flow 引用只支持 @flow.id / @flow.var.<name>：${ref}`)
  }
  return flowError(
    ERROR_CODES.E_EXPR_REF_INVALID,
    `未知引用根 "＠${head}"（支持 vars / nodes / result / input / flow）：${ref}`,
  )
}

/**
 * 解析引用为运行期值；缺失返回 undefined（由门禁决定是否致命）。
 * @param {string} ref
 * @param {ExprScope} scope
 * @returns {unknown}
 */
export function resolveRef(ref, scope) {
  const parsed = parseRef(ref)
  switch (parsed.kind) {
    case 'vars':
      return getPath(scope.variables ?? {}, parsed.path)
    case 'result':
      return getPath(scope.result, parsed.path)
    case 'input':
      return getPath(scope.input, parsed.path)
    case 'flow': {
      const flow = scope.flow ?? {}
      if (parsed.field === 'id') return flow.id
      return getPath(flow.vars ?? {}, parsed.path)
    }
    case 'node': {
      const view = scope.nodes?.[parsed.nodeId]
      if (!view) return undefined
      if (parsed.field === 'status') return view.status
      const root = parsed.field === 'outputs' ? view.outputs : view.output
      return getPath(root, parsed.path)
    }
    default:
      return undefined
  }
}

/** 真值判定口径（与 JS 默认真值一致，文档明示）。 @param {unknown} value */
export function truthy(value) {
  return Boolean(value)
}

/**
 * 内置纯函数算子表。每个算子是 `(args: unknown[]) => unknown`。
 * @type {Record<string, (args: unknown[]) => unknown>}
 */
export const OPS = {
  /** 相等（深比较，走规范化 JSON） */
  eq: ([a, b]) => canonicalJson(a === undefined ? null : a) === canonicalJson(b === undefined ? null : b),
  ne: ([a, b]) => canonicalJson(a === undefined ? null : a) !== canonicalJson(b === undefined ? null : b),
  gt: ([a, b]) => Number(a) > Number(b),
  gte: ([a, b]) => Number(a) >= Number(b),
  lt: ([a, b]) => Number(a) < Number(b),
  lte: ([a, b]) => Number(a) <= Number(b),
  and: (args) => args.every((v) => truthy(v)),
  or: (args) => args.some((v) => truthy(v)),
  not: ([a]) => !truthy(a),
  /** 数组/字符串包含；对象按键存在；容器类型非法 → 结构化错误（运行期 expr/error 软失败路径） */
  in: ([needle, haystack]) => {
    if (Array.isArray(haystack)) return haystack.some((item) => canonicalJson(item) === canonicalJson(needle))
    if (typeof haystack === 'string') return haystack.includes(String(needle))
    if (isPlainObject(haystack)) return Object.prototype.hasOwnProperty.call(haystack, String(needle))
    flowError(ERROR_CODES.E_EXPR_INVALID, `in 算子第二参数必须是数组/字符串/对象，实际 ${jsonTypeOf(haystack)}`)
  },
  contains: ([haystack, needle]) => OPS.in([needle, haystack]),
  len: ([value]) => (typeof value === 'string' || Array.isArray(value) ? value.length : 0),
  concat: (args) => args.map((v) => (v === undefined || v === null ? '' : String(v))).join(''),
  upper: ([v]) => String(v ?? '').toUpperCase(),
  lower: ([v]) => String(v ?? '').toLowerCase(),
  trim: ([v]) => String(v ?? '').trim(),
  split: ([v, sep]) => String(v ?? '').split(String(sep ?? '')),
  join: ([arr, sep]) => (Array.isArray(arr) ? arr.map((v) => String(v ?? '')).join(String(sep ?? '')) : ''),
  sum: (args) => {
    const values = args.length === 1 && Array.isArray(args[0]) ? args[0] : args
    return values.reduce((acc, v) => acc + (Number(v) || 0), 0)
  },
  arr: (args) => args,
  obj: ([pairs]) => {
    /** @type {Record<string, unknown>} */
    const out = {}
    if (isPlainObject(pairs)) {
      for (const [key, value] of Object.entries(pairs)) out[key] = value
    }
    return out
  },
  coalesce: (args) => args.find((v) => v !== undefined && v !== null),
  default: ([value, fallback]) => (value === undefined || value === null ? fallback : value),
  exists: ([value]) => value !== undefined && value !== null,
  if: ([condition, a, b]) => (truthy(condition) ? a : b),
  number: ([v]) => Number(v),
  string: ([v]) => String(v ?? ''),
  boolean: ([v]) => truthy(v),
  json: ([v]) => canonicalJson(v === undefined ? null : v),
  literal: ([v]) => v,
  ref: ([v]) => {
    if (typeof v !== 'string' || !v.startsWith('@')) {
      flowError(ERROR_CODES.E_EXPR_INVALID, 'ref 算子参数必须是 @ 引用字符串')
    }
    return undefined // 由 evalExpr 特殊处理：ref 在求值前被替换
  },
}

/** 算子元信息：是否变长、是否需要特殊求值。 */
const OP_SPEC = Object.freeze({
  eq: { arity: 2 },
  ne: { arity: 2 },
  gt: { arity: 2 },
  gte: { arity: 2 },
  lt: { arity: 2 },
  lte: { arity: 2 },
  and: { variadic: true, min: 2 },
  or: { variadic: true, min: 2 },
  not: { arity: 1 },
  in: { arity: 2 },
  contains: { arity: 2 },
  len: { arity: 1 },
  concat: { variadic: true, min: 1 },
  upper: { arity: 1 },
  lower: { arity: 1 },
  trim: { arity: 1 },
  split: { arity: 2 },
  join: { arity: 2 },
  sum: { variadic: true, min: 1 },
  arr: { variadic: true, min: 0 },
  obj: { arity: 1, objectArg: true },
  coalesce: { variadic: true, min: 1 },
  default: { arity: 2 },
  exists: { arity: 1 },
  if: { arity: 3 },
  number: { arity: 1 },
  string: { arity: 1 },
  boolean: { arity: 1 },
  json: { arity: 1 },
  literal: { arity: 1, rawArg: true },
  ref: { arity: 1, rawArg: true },
})

/** 供 code 节点引用的内置函数名清单（文档用）。 */
export const BUILTIN_FNS = Object.freeze(Object.keys(OP_SPEC).filter((name) => name !== 'ref'))

/**
 * 求值表达式。
 * @param {unknown} expr 表达式（字符串引用 / 字面量 / 单算子对象）
 * @param {ExprScope} scope
 * @returns {unknown}
 */
export function evalExpr(expr, scope) {
  if (typeof expr === 'string') {
    return expr.startsWith('@') ? resolveRef(expr, scope) : expr
  }
  if (expr === null || typeof expr !== 'object') return expr
  if (Array.isArray(expr)) return expr.map((item) => evalExpr(item, scope))

  const record = /** @type {Record<string, unknown>} */ (expr)
  const keys = Object.keys(record)
  if (keys.length !== 1) {
    flowError(
      ERROR_CODES.E_EXPR_INVALID,
      `表达式对象必须恰好包含一个算子键（实际 ${keys.length} 个：${keys.join(', ')}）`,
      { expression: record },
    )
  }
  return evalOp(keys[0], record[keys[0]], scope, record)
}

/**
 * 求值单个算子。
 * @param {string} name
 * @param {unknown} rawArg
 * @param {ExprScope} scope
 * @param {Record<string, unknown>} [parent]
 * @returns {unknown}
 */
function evalOp(name, rawArg, scope, parent = {}) {
  const spec = OP_SPEC[name]
  if (!spec) {
    flowError(ERROR_CODES.E_EXPR_UNKNOWN_OP, `未知算子 "${name}"（支持：${Object.keys(OP_SPEC).join(', ')}）`, {
      expression: parent,
    })
  }
  const op = OPS[name]

  if (spec.variadic) {
    if (!Array.isArray(rawArg)) {
      flowError(ERROR_CODES.E_EXPR_ARITY, `算子 ${name} 的参数必须是数组`, { expression: parent })
    }
    const args = rawArg.map((item) => evalExpr(item, scope))
    if (spec.min !== undefined && args.length < spec.min) {
      flowError(ERROR_CODES.E_EXPR_ARITY, `算子 ${name} 至少需要 ${spec.min} 个参数（实际 ${args.length}）`)
    }
    return op(args)
  }

  if (spec.objectArg) {
    if (!isPlainObject(rawArg)) {
      flowError(ERROR_CODES.E_EXPR_INVALID, `算子 ${name} 的参数必须是对象字面量`, { expression: parent })
    }
    /** @type {Record<string, unknown>} */
    const evaluated = {}
    for (const [key, value] of Object.entries(/** @type {Record<string, unknown>} */ (rawArg))) {
      evaluated[key] = evalExpr(value, scope)
    }
    return op([evaluated])
  }

  if (spec.rawArg) {
    return op([rawArg])
  }

  if (spec.arity === 1) return op([evalExpr(rawArg, scope)])
  if (spec.arity === 2) {
    if (!Array.isArray(rawArg) || rawArg.length !== 2) {
      flowError(ERROR_CODES.E_EXPR_ARITY, `算子 ${name} 需要恰好 2 个参数（数组形式）`, { expression: parent })
    }
    return op([evalExpr(rawArg[0], scope), evalExpr(rawArg[1], scope)])
  }
  if (spec.arity === 3) {
    if (!Array.isArray(rawArg) || rawArg.length !== 3) {
      flowError(ERROR_CODES.E_EXPR_ARITY, `算子 ${name} 需要恰好 3 个参数（数组形式）`, { expression: parent })
    }
    return op([evalExpr(rawArg[0], scope), evalExpr(rawArg[1], scope), evalExpr(rawArg[2], scope)])
  }
  flowError(ERROR_CODES.E_EXPR_UNKNOWN_OP, `算子 ${name} 的求值规格缺失`)
}

/**
 * 求值布尔条件（truthiness 口径）。用于 condition.test 与边 when。
 * @param {unknown} expr
 * @param {ExprScope} scope
 * @returns {boolean}
 */
export function evalCondition(expr, scope) {
  return truthy(evalExpr(expr, scope))
}

/**
 * 收集表达式中的所有 `@` 引用（静态校验用）。
 * @param {unknown} expr
 * @param {string[]} [out]
 * @returns {string[]}
 */
export function collectRefs(expr, out = []) {
  if (typeof expr === 'string') {
    if (expr.startsWith('@')) out.push(expr)
    return out
  }
  if (Array.isArray(expr)) {
    for (const item of expr) collectRefs(item, out)
    return out
  }
  if (isPlainObject(expr)) {
    for (const value of Object.values(expr)) collectRefs(value, out)
  }
  return out
}

/**
 * 调用内置函数（code 节点 `fn` 形式）。
 * @param {string} name
 * @param {unknown[]} args 已求值参数
 * @returns {unknown}
 */
export function callBuiltinFn(name, args) {
  const op = OPS[name]
  if (!op || name === 'ref' || name === 'literal') {
    flowError(ERROR_CODES.E_EXPR_UNKNOWN_FN, `未知内置函数 "${name}"（支持：${BUILTIN_FNS.join(', ')}）`)
  }
  return op(args)
}

export { FlowError }
