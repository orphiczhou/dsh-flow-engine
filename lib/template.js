/**
 * 极简模板渲染（无 JS eval、纯函数、可重放）。
 *
 * 支持占位符：
 *   {{vars.<name>}}                     → run 变量池
 *   {{nodes.<nodeId>.output}}           → 上游节点原始输出（对象会被 JSON.stringify）
 *   {{nodes.<nodeId>.output.<field>}}   → 结构化输出的字段路径
 *   {{nodes.<nodeId>.status}}           → 上游节点状态
 *   {{flow.attempt}} / {{flow.runId}}   → 本次执行的元信息
 *
 * 未解析的占位符**原样保留**（便于在 prompt 里发现拼写错误；引擎不静默吞掉）。
 */

/** 按点分路径取值；任一段取不到（或中途不是对象）返回 undefined。 */
export function resolvePath(scope, expr) {
  if (scope == null) return undefined
  const parts = String(expr).trim().split('.')
  let cur = scope
  for (const part of parts) {
    if (cur === null || typeof cur !== 'object') return undefined
    cur = cur[part]
  }
  return cur
}

/** 模板插值用字符串化：对象/数组转 JSON，null/undefined 视为缺失。 */
export function stringifyValue(value) {
  if (value === undefined || value === null) return undefined
  if (typeof value === 'string') return value
  if (typeof value === 'number' || typeof value === 'boolean') return String(value)
  try {
    return JSON.stringify(value)
  } catch {
    return String(value)
  }
}

/**
 * 渲染模板字符串。
 * @param {unknown} text 模板文本（非字符串原样返回）
 * @param {Record<string, unknown>} scope 模板作用域（见文件头）
 * @returns {unknown} 渲染结果
 */
export function renderTemplate(text, scope) {
  if (typeof text !== 'string') return text
  return text.replace(/\{\{\s*([^{}]+?)\s*\}\}/g, (match, expr) => {
    const rendered = stringifyValue(resolvePath(scope, expr))
    return rendered === undefined ? match : rendered
  })
}
