/**
 * 通用工具：JSON 规范化序列化、sha256、路径取值、深拷贝。
 * 纯逻辑，零依赖（仅 node:builtin）。
 */

import { createHash } from 'node:crypto'

/** 是否为普通对象（非数组 / 非 null）。 */
export function isPlainObject(value) {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

/**
 * 规范化 JSON 字符串化（RFC 8785 JCS，URE/T-U19 核实后按规范实现对齐）：
 *  - 对象键按 UTF-16 码元**纯值升序**递归排序（§3.2.3）——对象/数组**手工拼接**，不经
 *    `JSON.stringify` 的属性枚举（它会把整数形态的键如 `"1"` 提到最前，与 JCS 不符）；
 *  - 字符串**原样保留**（§3.1：JCS 不做 Unicode 归一化，MUST preserve "as is"）；
 *  - 数字与字符串转义由 `JSON.stringify` 承担（ECMAScript Number::toString + well-formed 转义 = JCS 要求）。
 * 语义与 `JSON.stringify` 对齐：undefined/函数/symbol 值按 JSON 规则丢弃（对象键）或转 null（数组项）。
 * 已知偏离（记残留）：lone surrogate / NaN / Infinity 规范要求报错，本实现沿用 JSON.stringify（转义 / null）。
 * @param {unknown} value
 * @returns {string}
 */
export function canonicalJson(value) {
  return canonicalText(value)
}

/**
 * JCS 递归序列化（RFC 8785 附录 A 的结构）：原始类型用 JSON.stringify；数组保序；对象键排序后逐对拼接。
 * @param {unknown} value
 * @returns {string|undefined}  顶层为 undefined/函数/symbol 时与 JSON.stringify 一致返回 undefined
 */
function canonicalText(value) {
  if (value === null || typeof value !== 'object') return JSON.stringify(value)
  if (Array.isArray(value)) {
    /** @type {string[]} */
    const items = []
    for (const item of value) {
      const text = canonicalText(item)
      items.push(text === undefined ? 'null' : text)
    }
    return '[' + items.join(',') + ']'
  }
  // 默认 sort() = UTF-16 码元字典序（对原始未转义的键名比较）
  const keys = Object.keys(value).sort()
  /** @type {string[]} */
  const pairs = []
  for (const key of keys) {
    const text = canonicalText(/** @type {Record<string, unknown>} */ (value)[key])
    if (text === undefined) continue
    pairs.push(JSON.stringify(key) + ':' + text)
  }
  return '{' + pairs.join(',') + '}'
}

/**
 * sha256 摘要（hex），带 `sha256:` 前缀便于识别算法。
 * @param {string} text
 * @returns {string}
 */
export function sha256Hex(text) {
  return 'sha256:' + createHash('sha256').update(text, 'utf8').digest('hex')
}

/**
 * 值 → 可 JSON 安全持久化的副本（undefined→null；非法值抛错）。
 * 门禁：输出必须是 JSON 可序列化的（journal 与事件流都是 JSONL 真源）。
 * @param {unknown} value
 * @param {string} [where] 出错时的定位信息
 * @returns {unknown}
 */
export function jsonSafe(value, where = 'output') {
  try {
    const text = JSON.stringify(value === undefined ? null : value)
    if (text === undefined) {
      const err = new Error(`${where} 不可 JSON 序列化（结果 undefined）`)
      err.code = 'E_NODE_OUTPUT_NOT_SERIALIZABLE'
      throw err
    }
    return JSON.parse(text)
  } catch (err) {
    if (/** @type {any} */ (err).code === 'E_NODE_OUTPUT_NOT_SERIALIZABLE') throw err
    const wrapped = new Error(`${where} 不可 JSON 序列化：${/** @type {Error} */ (err).message}`)
    wrapped.code = 'E_NODE_OUTPUT_NOT_SERIALIZABLE'
    throw wrapped
  }
}

/**
 * 按点路径取值：`a.b.0.c`；空路径返回 root；缺失返回 undefined。
 * @param {unknown} root
 * @param {string} path
 * @returns {unknown}
 */
export function getPath(root, path) {
  if (path === '' || path === undefined || path === null) return root
  let current = root
  for (const segment of String(path).split('.')) {
    if (current === null || current === undefined) return undefined
    if (Array.isArray(current)) {
      const index = Number(segment)
      if (!Number.isInteger(index) || index < 0 || index >= current.length) return undefined
      current = current[index]
      continue
    }
    if (!isPlainObject(current)) return undefined
    const record = /** @type {Record<string, unknown>} */ (current)
    if (!Object.prototype.hasOwnProperty.call(record, segment)) return undefined
    current = record[segment]
  }
  return current
}

/**
 * 稳定比较器：字典序（tie-break 的二级键）。
 * @param {string} a
 * @param {string} b
 * @returns {number}
 */
export function compareStrings(a, b) {
  if (a === b) return 0
  return a < b ? -1 : 1
}

/**
 * JSON 类型名（用于错误信息 / schema 校验）。
 * @param {unknown} value
 * @returns {string}
 */
export function jsonTypeOf(value) {
  if (value === null) return 'null'
  if (Array.isArray(value)) return 'array'
  if (typeof value === 'number') return Number.isInteger(value) ? 'integer' : 'number'
  return typeof value
}

/**
 * 深拷贝（JSON 安全值）。
 * @template T
 * @param {T} value
 * @returns {T}
 */
export function cloneJson(value) {
  if (value === undefined) return value
  return /** @type {T} */ (JSON.parse(JSON.stringify(value)))
}

/**
 * 可读时长。
 * @param {number} ms
 * @returns {string}
 */
export function formatDuration(ms) {
  return `${Math.max(0, Math.round(ms))}ms`
}
