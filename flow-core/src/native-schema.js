/**
 * DSH 原生结构化输出 schema 白名单（A38 内核侧双保险，M1/T2）。
 *
 * 背景（HANDOFF §3.2 H2）：DSH 宿主的 `outputSchema` 只接受受限 keyword 子集
 *   type / oneOf / properties / required / additionalProperties / items / enum / const
 *   + annotations（description / title）。
 * 插件工具层已有一道防线（`lib/engine-builtin.js#validateNativeOutputSchemas`）；
 * 本模块把白名单**下沉到 flow-core 编译期**，使 CLI/直连内核的路径同样 fail-closed
 * （关闭 QA 残留 R-12 的防御纵深缺口）。
 *
 * 设计要点：
 * - 零依赖、纯函数；不引入 ajv；
 * - 违规一次列全（`violations[]`，每条带 path），不挤牙膏；
 * - 只做"受限子集投影校验"，不做值校验（值校验仍由 validateJsonSchema 负责）。
 */

import { ERROR_CODES, flowError } from './errors.js'

/** DSH 原生结构化输出支持的关键字闭集（与插件层保持一致；漂移由 A41 用例守卫）。 */
export const NATIVE_SCHEMA_KEYWORDS = Object.freeze([
  'type',
  'oneOf',
  'properties',
  'required',
  'additionalProperties',
  'items',
  'enum',
  'const',
  'description',
  'title',
])

/** DSH 原生 schema 节点允许的 type 值（与 @deepseek-ai/dsh-tools json-schema.js 的 SCHEMA_TYPES 一致）。 */
export const NATIVE_SCHEMA_TYPES = Object.freeze(['object', 'array', 'string', 'number', 'integer', 'boolean', 'null'])

/**
 * DSH 规则：这些关键字所在 schema 节点必须带 `type` 或 `oneOf`，且不得与 `oneOf` 并列
 * （@deepseek-ai/dsh-tools json-schema.js `ONE_OF_SIBLING_KEYWORDS`）。
 */
export const NATIVE_CONSTRAINT_SIBLINGS = Object.freeze([
  'properties',
  'required',
  'additionalProperties',
  'items',
  'enum',
  'const',
])

const NATIVE_SET = new Set(NATIVE_SCHEMA_KEYWORDS)
const NATIVE_TYPE_SET = new Set(NATIVE_SCHEMA_TYPES)
const NATIVE_SCALAR_TYPES = new Set(['string', 'number', 'integer', 'boolean', 'null'])

/** @param {unknown} value */
function isPlainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

/**
 * 递归收集 schema 中不受 DSH 原生支持的 keyword。
 * @param {any} schema
 * @param {string} [path]
 * @param {Array<{ path: string, keyword: string, message: string }>} [out]
 * @returns {Array<{ path: string, keyword: string, message: string }>}
 */
export function collectUnsupportedNativeKeywords(schema, path = 'outputSchema', out = []) {
  if (!isPlainObject(schema)) return out
  for (const [key, value] of Object.entries(schema)) {
    if (!NATIVE_SET.has(key)) {
      out.push({
        path: `${path}.${key}`,
        keyword: key,
        message:
          `keyword "${key}" 不在 DSH 原生结构化输出支持的子集内 ` +
          `（允许：${NATIVE_SCHEMA_KEYWORDS.join(', ')}）`,
      })
    }
    if (key === 'properties' && isPlainObject(value)) {
      for (const [name, child] of Object.entries(value)) {
        collectUnsupportedNativeKeywords(child, `${path}.properties.${name}`, out)
      }
    } else if (key === 'items') {
      collectUnsupportedNativeKeywords(value, `${path}.items`, out)
    } else if (key === 'oneOf' && Array.isArray(value)) {
      value.forEach((child, index) => collectUnsupportedNativeKeywords(child, `${path}.oneOf[${index}]`, out))
    }
  }
  return out
}

/**
 * 收集 schema 违反 DSH 原生子集**形状/语义**规则的项（与 keyword 白名单互补）。
 *
 * 背景（M1/T6-fix，2026-11-11 真机 R-m1-05 P0）：真实宿主 `@deepseek-ai/dsh-tools`
 * 的 `assertSupportedJsonSchema` 除 keyword 白名单外还有形状规则——**任何含
 * properties/required/additionalProperties/items/enum/const 的节点必须带 type 或 oneOf**
 * （否则真实错误：`schema.properties.choice.enum requires type or oneOf`），且 enum/const
 * 只能用于标量类型、oneOf ≥2 项且不得与上述关键字并列、required 名字必须在 properties 内。
 * 只查 keyword 白名单会让这类 schema 在真机 `startActivation` 阶段才 fail-closed，因此下沉到内核编译期。
 *
 * @param {any} schema
 * @param {string} [path]
 * @param {Array<{ path: string, keyword: string, message: string }>} [out]
 * @returns {Array<{ path: string, keyword: string, message: string }>}
 */
export function collectNativeShapeViolations(schema, path = 'outputSchema', out = []) {
  if (!isPlainObject(schema)) {
    out.push({ path, keyword: 'shape', message: `${path} 必须是 schema 对象（DSH 原生结构化输出子集）` })
    return out
  }
  const hasType = Object.prototype.hasOwnProperty.call(schema, 'type')
  const hasOneOf = Object.prototype.hasOwnProperty.call(schema, 'oneOf')
  if (hasType && hasOneOf) {
    out.push({ path, keyword: 'shape', message: `${path} 不能同时声明 type 与 oneOf` })
    return out
  }
  if (!hasType && !hasOneOf) {
    for (const key of NATIVE_CONSTRAINT_SIBLINGS) {
      if (Object.prototype.hasOwnProperty.call(schema, key)) {
        out.push({
          path: `${path}.${key}`,
          keyword: 'shape',
          message: `${path}.${key} 必须配合 type 或 oneOf（DSH 原生子集规则）`,
        })
      }
    }
    return out
  }
  if (hasOneOf) {
    for (const key of NATIVE_CONSTRAINT_SIBLINGS) {
      if (Object.prototype.hasOwnProperty.call(schema, key)) {
        out.push({
          path: `${path}.${key}`,
          keyword: 'shape',
          message: `${path}.${key} 不能与 oneOf 并列（DSH 原生子集规则）`,
        })
      }
    }
    const oneOf = schema.oneOf
    if (!Array.isArray(oneOf) || oneOf.length < 2) {
      out.push({ path: `${path}.oneOf`, keyword: 'shape', message: `${path}.oneOf 必须是至少 2 项的 schema 数组` })
    } else {
      oneOf.forEach((child, index) => collectNativeShapeViolations(child, `${path}.oneOf[${index}]`, out))
    }
    return out
  }
  const type = schema.type
  if (typeof type !== 'string' || !NATIVE_TYPE_SET.has(type)) {
    out.push({
      path: `${path}.type`,
      keyword: 'shape',
      message: Array.isArray(type)
        ? `${path}.type 不支持数组形式（DSH 只接受单个类型字符串）`
        : `${path}.type 必须是 ${NATIVE_SCHEMA_TYPES.join('/')} 之一`,
    })
    return out
  }
  // 关键字与 type 的兼容性（DSH allowedFor 表）
  const allowedFor = {
    properties: ['object'],
    required: ['object'],
    additionalProperties: ['object'],
    items: ['array'],
    enum: [...NATIVE_SCALAR_TYPES],
    const: [...NATIVE_SCALAR_TYPES],
  }
  for (const [key, types] of Object.entries(allowedFor)) {
    if (Object.prototype.hasOwnProperty.call(schema, key) && !types.includes(type)) {
      out.push({
        path: `${path}.${key}`,
        keyword: 'shape',
        message: `${path}.${key} 不能用于 type "${type}"（DSH 原生子集规则）`,
      })
    }
  }
  if (type === 'object') {
    const hasProperties = Object.prototype.hasOwnProperty.call(schema, 'properties')
    const properties = hasProperties ? schema.properties : undefined
    if (hasProperties && !isPlainObject(properties)) {
      out.push({ path: `${path}.properties`, keyword: 'shape', message: `${path}.properties 必须是 schema 对象映射` })
    } else if (hasProperties) {
      for (const [name, child] of Object.entries(properties)) {
        collectNativeShapeViolations(child, `${path}.properties.${name}`, out)
      }
    }
    if (Object.prototype.hasOwnProperty.call(schema, 'required')) {
      const required = schema.required
      if (!Array.isArray(required) || required.some((entry) => typeof entry !== 'string')) {
        out.push({ path: `${path}.required`, keyword: 'shape', message: `${path}.required 必须是字符串数组` })
      } else if (isPlainObject(properties)) {
        for (const name of required) {
          if (!Object.prototype.hasOwnProperty.call(properties, name)) {
            out.push({
              path: `${path}.required`,
              keyword: 'shape',
              message: `${path}.required 含未在 properties 中声明的名字 "${name}"`,
            })
          }
        }
      }
    }
    if (
      Object.prototype.hasOwnProperty.call(schema, 'additionalProperties') &&
      typeof schema.additionalProperties !== 'boolean'
    ) {
      out.push({
        path: `${path}.additionalProperties`,
        keyword: 'shape',
        message: `${path}.additionalProperties 必须是布尔值`,
      })
    }
    return out
  }
  if (type === 'array') {
    if (Object.prototype.hasOwnProperty.call(schema, 'items')) {
      collectNativeShapeViolations(schema.items, `${path}.items`, out)
    }
    return out
  }
  // 标量：enum 必须是非空同类型数组；const 必须同类型且（同时声明 enum 时）在 enum 内。
  const hasEnum = Object.prototype.hasOwnProperty.call(schema, 'enum')
  const enumValid =
    hasEnum && Array.isArray(schema.enum) && schema.enum.length > 0 && schema.enum.every((entry) => scalarTypeMatches(type, entry))
  if (hasEnum && !enumValid) {
    out.push({ path: `${path}.enum`, keyword: 'shape', message: `${path}.enum 必须是 ${type} 类型的非空数组` })
  }
  if (Object.prototype.hasOwnProperty.call(schema, 'const')) {
    if (!scalarTypeMatches(type, schema.const)) {
      out.push({ path: `${path}.const`, keyword: 'shape', message: `${path}.const 必须是 ${type} 类型的值` })
    } else if (enumValid && !schema.enum.some((entry) => Object.is(entry, schema.const))) {
      out.push({
        path: `${path}.const`,
        keyword: 'shape',
        message: `${path}.const 同时声明 enum 时必须落在 enum 内`,
      })
    }
  }
  return out
}

/** DSH 标量类型匹配（与 json-schema.js scalarMatches 一致的最小实现）。 */
function scalarTypeMatches(type, value) {
  switch (type) {
    case 'string':
      return typeof value === 'string'
    case 'number':
      return typeof value === 'number' && Number.isFinite(value)
    case 'integer':
      return typeof value === 'number' && Number.isInteger(value)
    case 'boolean':
      return typeof value === 'boolean'
    case 'null':
      return value === null
    default:
      return false
  }
}

/**
 * 投影出可安全传给 DSH 的 nativeSchema（§18-D2：双 schema 并存）。
 * - fullSchema：引擎侧 G4 校验用（可含 minLength 等丰富 keyword，M1 起 outputSchema 受白名单约束，
 *   但本函数保持"投影"语义以便未来 §7.2 的引擎侧 schema 复用）；
 * - nativeSchema：只有白名单 keyword，用于 `startActivation.request.outputSchema`。
 * M1/T6-fix：violations 同时包含 keyword 白名单与 DSH 形状规则（enum/const 需 type/oneOf 等）违规。
 * @param {any} fullSchema
 * @param {{ nodeId?: string, path?: string }} [options]
 * @returns {{ nativeSchema: any, violations: Array<{ code: string, nodeId?: string, path: string, keyword: string, message: string }> }}
 */
export function projectNativeSchema(fullSchema, options = {}) {
  const path = options.path ?? 'outputSchema'
  const rawViolations = [
    ...collectUnsupportedNativeKeywords(fullSchema, path),
    ...collectNativeShapeViolations(fullSchema, path),
  ]
  const violations = rawViolations.map((violation) => ({
    code: 'NATIVE_SCHEMA_UNSUPPORTED',
    path: violation.path,
    keyword: violation.keyword,
    message: violation.message,
    ...(options.nodeId !== undefined ? { nodeId: options.nodeId } : {}),
  }))
  return { nativeSchema: violations.length === 0 ? fullSchema : project(fullSchema), violations }
}

/** 递归投影：只保留白名单 keyword 与其子结构。 */
function project(schema) {
  if (!isPlainObject(schema)) return schema
  /** @type {Record<string, any>} */
  const projected = {}
  for (const [key, value] of Object.entries(schema)) {
    if (!NATIVE_SET.has(key)) continue
    if (key === 'properties' && isPlainObject(value)) {
      /** @type {Record<string, any>} */
      const properties = {}
      for (const [name, child] of Object.entries(value)) properties[name] = project(child)
      projected[key] = properties
    } else if (key === 'items') {
      projected[key] = Array.isArray(value) ? value.map((item) => project(item)) : project(value)
    } else if (key === 'oneOf' && Array.isArray(value)) {
      projected[key] = value.map((item) => project(item))
    } else {
      projected[key] = value
    }
  }
  return projected
}

/**
 * 断言 schema 可安全传给 DSH 原生 outputSchema；违规抛 E_DSL_INVALID（带 violations 全量）。
 * 同时覆盖 keyword 白名单（A38）与 DSH 形状规则（M1/T6-fix：enum/const 需 type/oneOf 等）。
 * @param {any} schema
 * @param {{ path?: string, nodeId?: string }} [options]
 * @returns {true}
 */
export function assertNativeSchema(schema, options = {}) {
  const path = options.path ?? 'outputSchema'
  const violations = [...collectUnsupportedNativeKeywords(schema, path), ...collectNativeShapeViolations(schema, path)].map(
    (violation) => ({
      ...violation,
      code: ERROR_CODES.E_DSL_INVALID,
      ...(options.nodeId !== undefined ? { nodeId: options.nodeId } : {}),
    }),
  )
  if (violations.length > 0) {
    flowError(
      ERROR_CODES.E_DSL_INVALID,
      `outputSchema 有 ${violations.length} 处不符合 DSH 原生结构化输出子集（keyword/形状双保险，fail-closed）`,
      { violations },
    )
  }
  return true
}
