/**
 * 最小 JSON Schema 校验器（零依赖，仅覆盖本引擎用到的子集）。
 *
 * 覆盖关键字：type / required / properties / additionalProperties(false) /
 * items / enum / const / minLength / minimum / maximum。
 * 明确**不覆盖**：$ref / allOf / anyOf / oneOf / patternProperties / format 等。
 * 未知关键字被忽略（不报错），但 type 一旦声明就必须匹配。
 *
 * 设计动机（架构文档 §3.7 / §6.2）：节点输出契约必须由硬代码判定，
 * 失败返回结构化 violations（不是抛异常），由引擎统一转成 OUTPUT_INVALID。
 */

const TYPE_CHECKS = {
  object: (v) => v !== null && typeof v === 'object' && !Array.isArray(v),
  array: (v) => Array.isArray(v),
  string: (v) => typeof v === 'string',
  number: (v) => typeof v === 'number' && Number.isFinite(v),
  integer: (v) => typeof v === 'number' && Number.isInteger(v),
  boolean: (v) => typeof v === 'boolean',
  null: (v) => v === null,
}

/**
 * 校验一个值是否满足 schema 子集。
 * @param {unknown} value 被校验值
 * @param {Record<string, unknown>} schema JSON Schema 子集
 * @param {string} [path] 当前路径（用于 violations 定位，如 `$.items[0]`）
 * @returns {string[]} violations；空数组 = 通过
 */
export function validateJsonSchema(value, schema, path = '$') {
  if (schema === null || typeof schema !== 'object' || Array.isArray(schema)) return []
  const violations = []

  if (typeof schema.type === 'string') {
    const check = TYPE_CHECKS[schema.type]
    if (!check) violations.push(`${path}: unsupported schema type "${schema.type}"`)
    else if (!check(value)) violations.push(`${path}: expected ${schema.type}, got ${describeType(value)}`)
  }

  if (schema.const !== undefined && value !== schema.const) {
    violations.push(`${path}: expected const ${JSON.stringify(schema.const)}`)
  }
  if (Array.isArray(schema.enum) && !schema.enum.some((it) => it === value)) {
    violations.push(`${path}: expected one of ${JSON.stringify(schema.enum)}`)
  }

  if (typeof value === 'string') {
    if (typeof schema.minLength === 'number' && value.length < schema.minLength) {
      violations.push(`${path}: string shorter than minLength ${schema.minLength}`)
    }
    if (typeof schema.maxLength === 'number' && value.length > schema.maxLength) {
      violations.push(`${path}: string longer than maxLength ${schema.maxLength}`)
    }
  }

  if (typeof value === 'number') {
    if (typeof schema.minimum === 'number' && value < schema.minimum) {
      violations.push(`${path}: number below minimum ${schema.minimum}`)
    }
    if (typeof schema.maximum === 'number' && value > schema.maximum) {
      violations.push(`${path}: number above maximum ${schema.maximum}`)
    }
  }

  if (Array.isArray(value) && schema.items !== undefined) {
    value.forEach((item, index) => {
      violations.push(...validateJsonSchema(item, schema.items, `${path}[${index}]`))
    })
  }

  const isObject = value !== null && typeof value === 'object' && !Array.isArray(value)
  if (isObject && schema.type === 'object') {
    const properties = schema.properties && typeof schema.properties === 'object' ? schema.properties : {}
    if (Array.isArray(schema.required)) {
      for (const key of schema.required) {
        if (!(key in value)) violations.push(`${path}: missing required property "${key}"`)
      }
    }
    for (const [key, childSchema] of Object.entries(properties)) {
      if (key in value) violations.push(...validateJsonSchema(value[key], childSchema, `${path}.${key}`))
    }
    if (schema.additionalProperties === false) {
      for (const key of Object.keys(value)) {
        if (!(key in properties)) violations.push(`${path}: unexpected property "${key}"`)
      }
    }
  }
  return violations
}

function describeType(value) {
  if (value === null) return 'null'
  if (Array.isArray(value)) return 'array'
  return typeof value
}
