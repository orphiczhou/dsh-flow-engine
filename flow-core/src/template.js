/**
 * 提示词模板渲染（仅用于 DSH 适配桥：把 docs/04 风格的 `{{nodes.A.output}}` 模板
 * 渲染成纯文本后交给执行器）。纯函数、零依赖。
 *
 * 支持占位符：
 *   {{vars.<path>}}                  变量池
 *   {{nodes.<id>.output[.<path>]}}   上游节点原始输出（对象会 JSON.stringify）
 *   {{input.<path>}}                 当前节点输入
 *   {{parent.<path>}}                父节点 ownOutput（仅子计划帧的 scope 提供 parent 时可解析；URE/T-U07b）
 *   {{flow.id}} / {{flow.runId}} / {{flow.nodeAttempt}} / {{flow.attempt}}
 * 未解析的占位符渲染为空串（宽容）：与模板语义一致——缺值不阻断，由输出契约兜底。
 */

import { isPlainObject } from './util.js'

/**
 * 渲染模板字符串。
 * @param {string} template
 * @param {{
 *   variables?: Record<string, unknown>,
 *   nodes?: Record<string, { status?: string, output?: unknown, outputs?: Record<string, unknown> }>,
 *   input?: Record<string, unknown>,
 *   parent?: unknown,
 *   flow?: { id?: string, runId?: string, nodeAttempt?: number },
 * }} scope
 * @returns {string}
 */
export function renderTemplate(template, scope = {}) {
  if (typeof template !== 'string' || template === '') return ''
  return template.replace(/\{\{\s*([^{}]+?)\s*\}\}/g, (_match, /** @type {string} */ rawPath) => {
    const value = resolvePlaceholder(rawPath.trim(), scope)
    return stringifyValue(value)
  })
}

/**
 * 解析占位符路径。
 * @param {string} rawPath
 * @param {object} scope
 * @returns {unknown}
 */
function resolvePlaceholder(rawPath, scope) {
  const segments = rawPath.split('.')
  const head = segments[0]
  /** @type {any} */
  const anyScope = scope
  if (head === 'vars') return getPath(anyScope.variables, segments.slice(1))
  if (head === 'input') return getPath(anyScope.input, segments.slice(1))
  // URE/T-U07b（设计 §4）：子计划帧的父输出引用 `{{parent.<field>[.path]}}`——
  // 只在子计划帧的 scope 带 parent 键时可解析（根帧恒 undefined → 空串，宽容语义不变）。
  if (head === 'parent') return getPath(anyScope.parent, segments.slice(1))
  if (head === 'nodes') {
    const nodeId = segments[1]
    const view = anyScope.nodes?.[nodeId]
    if (!view) return undefined
    if (segments[2] === 'outputs') return getPath(view.outputs, segments.slice(3))
    if (segments[2] === 'status' && segments.length === 3) return view.status
    // 默认：nodes.<id>.output...（兼容 {{nodes.A.output}} / {{nodes.A.output.foo}}）
    const rest = segments[2] === 'output' ? segments.slice(3) : segments.slice(2)
    return getPath(view.output, rest)
  }
  if (head === 'flow') {
    const field = segments[1]
    if (field === 'id') return anyScope.flow?.id
    if (field === 'runId') return anyScope.flow?.runId
    if (field === 'nodeAttempt' || field === 'attempt') return anyScope.flow?.nodeAttempt
  }
  return undefined
}

/**
 * 占位符取值 → 文本（对象走紧凑 JSON，null/undefined → 空串）。
 * @param {unknown} value
 * @returns {string}
 */
function stringifyValue(value) {
  if (value === undefined || value === null) return ''
  if (typeof value === 'string') return value
  if (typeof value === 'number' || typeof value === 'boolean') return String(value)
  try {
    return JSON.stringify(value)
  } catch {
    return ''
  }
}

/**
 * 点路径取值（模板专用，宽松版）。
 * @param {unknown} root
 * @param {string[]} segments
 * @returns {unknown}
 */
function getPath(root, segments) {
  let current = root
  for (const segment of segments) {
    if (current === null || current === undefined) return undefined
    if (Array.isArray(current)) {
      const index = Number(segment)
      if (!Number.isInteger(index) || index < 0 || index >= current.length) return undefined
      current = current[index]
      continue
    }
    if (!isPlainObject(current)) return undefined
    if (!Object.prototype.hasOwnProperty.call(current, segment)) return undefined
    current = /** @type {Record<string, unknown>} */ (current)[segment]
  }
  return current
}
