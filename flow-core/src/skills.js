/**
 * 节点技能模板（URE/T-U15a · PR-03a）——纯函数模块（零 DSH import、零 process.env、零 eval）。
 *
 * 三块职责：
 *  1) `normalizeSkillCatalog(record)`：CATALOG 记录形状校验/规范化（插件装载期与 createEngine 共用
 *     的**唯一校验实现**——插件不得自造第二套）。非法 → FlowError(E_SKILL_CATALOG_INVALID, details.errors 一次列全)。
 *  2) `validateNodeSkillsDeclaration(node, { catalog, nodePath })`：编译期 config.skills 声明校验
 *     （schema.js 消费；静态 id 的存在性/版本/占位符覆盖可静态判定——catalog 缺失/未知 id/版本不符/
 *     占位符缺口分别落 E_SKILL_CATALOG_MISSING / E_SKILL_UNKNOWN / E_SKILL_VERSION_MISMATCH /
 *     E_SKILL_PARAM_MISSING；声明形状违规落 SKILLS_ENTRY_SHAPE——对齐 AGENT_OPTIONS_SHAPE 先例，
 *     违规码不登记 ERROR_CODES）。失败 → FlowError，details.errors 一次列全。
 *  3) `composeSkillPrompt({ node, catalog, basePrompt, scope })`：运行期组装——逐条解析 id（静态或
 *     `{{…}}` 模板渲染）→ 版本校验 → params 字符串值按同一模板 scope 渲染（{{vars.*}}/{{nodes.*}}/
 *     {{input.*}}/{{flow.*}}/{{parent.*}}；number/boolean 按原值）→ 正文 `<<NAME>>` 渲染（渲染后
 *     params + 内建 NODE_ID）→ append 拼接（技能块间 `\n\n---\n\n`） / replace 替换。catalog 缺失/
 *     未知 id/版本不符/占位符缺口/同节点混用 append·replace → E_SKILL_CATALOG_MISSING /
 *     E_SKILL_UNKNOWN / E_SKILL_VERSION_MISMATCH / E_SKILL_PARAM_MISSING（fail-closed，不静默降级）。
 *
 * 模板正文占位符语法：`<<NAME>>`（大写标识符）；`<<NODE_ID>>` 为内建（渲染为节点 id，无需 params 声明）。
 * 与流程提示词的 `{{…}}` 渲染正交：基座 prompt 先按既有 scope 渲染，技能正文后组装（compose 只负责 << >>）。
 */

import { ERROR_CODES, FlowError, flowError } from './errors.js'
import { renderTemplate } from './template.js'
import { isPlainObject } from './util.js'

/** 单节点 config.skills 条数硬帽（编译期与运行期同源）。 */
export const SKILL_MAX_PER_NODE = 4

/** config.skills[].mode 闭集：append = 基座 prompt 后拼接（缺省）；replace = 整体替换基座 prompt。 */
export const SKILL_MODES = Object.freeze(['append', 'replace'])
export const SKILL_MODE_DEFAULT = 'append'

/** config.skills 条目键闭集（id 必填）。 */
export const SKILL_ENTRY_KEYS = Object.freeze(['id', 'version', 'mode', 'params'])

/** 技能参数值闭集（渲染时 String() 化；对象/数组/null 拒——防序列化不确定性）。 */
const SKILL_PARAM_VALUE_TYPES = Object.freeze(['string', 'number', 'boolean'])

/** CATALOG 顶层键闭集。 */
const CATALOG_TOP_KEYS = Object.freeze(['catalogId', 'version', 'description', 'templates'])
/** CATALOG 模板键闭集（promptFile 由打包期内联为 promptTemplate，不进入运行时形状）。 */
const CATALOG_TEMPLATE_KEYS = Object.freeze([
  'id',
  'version',
  'name',
  'description',
  'whenToUse',
  'necessity',
  'priority',
  'roles',
  'placeholders',
  'promptTemplate',
])

/** 正文占位符提取：`<<NAME>>`（NAME = 大写字母/数字/下划线）。 */
const PLACEHOLDER_PATTERN = /<<([A-Z][A-Z0-9_]*)>>/g

/** 内建占位符（由引擎侧注入，无需 params 声明）。 */
export const SKILL_BUILTIN_PLACEHOLDERS = Object.freeze(['NODE_ID'])

/**
 * 从模板正文提取占位符名（去重、保持出现序；排除内建 NODE_ID）。
 * @param {string} promptTemplate
 * @returns {string[]}
 */
export function skillTemplatePlaceholdersOf(promptTemplate) {
  const names = []
  for (const match of String(promptTemplate).matchAll(PLACEHOLDER_PATTERN)) {
    const name = match[1]
    if (name === 'NODE_ID') continue
    if (!names.includes(name)) names.push(name)
  }
  return names
}

/**
 * CATALOG 记录规范化（唯一校验实现；插件装载与 createEngine 共用）。
 * @param {unknown} record 期望形状 `{ catalogId: string, version: string, description?: string, templates: Array<{id, version, promptTemplate, ...}> }`
 * @returns {{ catalogId: string, version: string, description?: string, templates: Array<object>, templateMap: Map<string, object> }}
 */
export function normalizeSkillCatalog(record) {
  /** @type {Array<{ path: string, message: string, code: string }>} */
  const errors = []
  const fail = () => {
    throw new FlowError(ERROR_CODES.E_SKILL_CATALOG_INVALID, '技能目录（CATALOG）形状不合法（见 details.errors）', { errors })
  }
  if (!isPlainObject(record)) {
    errors.push({ path: '', code: 'SKILL_CATALOG_SHAPE', message: `技能目录必须是 JSON 对象（收到 ${typeof record}）` })
    fail()
  }
  const raw = /** @type {Record<string, unknown>} */ (record)
  for (const key of Object.keys(raw)) {
    if (!CATALOG_TOP_KEYS.includes(key)) {
      errors.push({ path: key, code: 'SKILL_CATALOG_UNKNOWN_KEY', message: `技能目录不支持顶层键 "${key}"（支持：${CATALOG_TOP_KEYS.join(', ')}）` })
    }
  }
  if (typeof raw.catalogId !== 'string' || raw.catalogId.trim() === '') {
    errors.push({ path: 'catalogId', code: 'SKILL_CATALOG_SHAPE', message: 'catalogId 必须是非空字符串' })
  }
  if (typeof raw.version !== 'string' || raw.version.trim() === '') {
    errors.push({ path: 'version', code: 'SKILL_CATALOG_SHAPE', message: 'version 必须是非空字符串' })
  }
  if (raw.description !== undefined && typeof raw.description !== 'string') {
    errors.push({ path: 'description', code: 'SKILL_CATALOG_SHAPE', message: 'description 必须是字符串' })
  }
  if (!Array.isArray(raw.templates) || raw.templates.length === 0) {
    errors.push({ path: 'templates', code: 'SKILL_CATALOG_SHAPE', message: 'templates 必须是非空数组' })
  }
  const templates = Array.isArray(raw.templates) ? raw.templates : []
  /** @type {Map<string, object>} */
  const templateMap = new Map()
  templates.forEach((template, index) => {
    const path = `templates[${index}]`
    if (!isPlainObject(template)) {
      errors.push({ path, code: 'SKILL_CATALOG_SHAPE', message: `模板条目必须是对象（收到 ${typeof template}）` })
      return
    }
    for (const key of Object.keys(template)) {
      if (!CATALOG_TEMPLATE_KEYS.includes(key)) {
        errors.push({ path: `${path}.${key}`, code: 'SKILL_CATALOG_UNKNOWN_KEY', message: `模板不支持键 "${key}"（支持：${CATALOG_TEMPLATE_KEYS.join(', ')}）` })
      }
    }
    const id = template.id
    const version = template.version
    const promptTemplate = template.promptTemplate
    if (typeof id !== 'string' || id.trim() === '') {
      errors.push({ path: `${path}.id`, code: 'SKILL_CATALOG_SHAPE', message: '模板 id 必须是非空字符串' })
    } else if (templateMap.has(id)) {
      errors.push({ path: `${path}.id`, code: 'SKILL_CATALOG_SHAPE', message: `模板 id 重复："${id}"` })
    }
    if (typeof version !== 'string' || version.trim() === '') {
      errors.push({ path: `${path}.version`, code: 'SKILL_CATALOG_SHAPE', message: '模板 version 必须是非空字符串' })
    }
    if (typeof promptTemplate !== 'string' || promptTemplate.trim() === '') {
      errors.push({ path: `${path}.promptTemplate`, code: 'SKILL_CATALOG_SHAPE', message: '模板 promptTemplate 必须是非空字符串' })
    }
    if (template.description !== undefined && typeof template.description !== 'string') {
      errors.push({ path: `${path}.description`, code: 'SKILL_CATALOG_SHAPE', message: 'description 必须是字符串' })
    }
    if (template.name !== undefined && typeof template.name !== 'string') {
      errors.push({ path: `${path}.name`, code: 'SKILL_CATALOG_SHAPE', message: 'name 必须是字符串' })
    }
    if (template.whenToUse !== undefined && typeof template.whenToUse !== 'string') {
      errors.push({ path: `${path}.whenToUse`, code: 'SKILL_CATALOG_SHAPE', message: 'whenToUse 必须是字符串' })
    }
    if (template.necessity !== undefined && typeof template.necessity !== 'string') {
      errors.push({ path: `${path}.necessity`, code: 'SKILL_CATALOG_SHAPE', message: 'necessity 必须是字符串' })
    }
    if (template.priority !== undefined && typeof template.priority !== 'number') {
      errors.push({ path: `${path}.priority`, code: 'SKILL_CATALOG_SHAPE', message: 'priority 必须是数字' })
    }
    if (template.roles !== undefined) {
      if (!Array.isArray(template.roles) || template.roles.some((role) => typeof role !== 'string' || role.trim() === '')) {
        errors.push({ path: `${path}.roles`, code: 'SKILL_CATALOG_SHAPE', message: 'roles 必须是非空字符串数组' })
      }
    }
    if (template.placeholders !== undefined) {
      if (!Array.isArray(template.placeholders) || template.placeholders.some((name) => typeof name !== 'string' || name.trim() === '')) {
        errors.push({ path: `${path}.placeholders`, code: 'SKILL_CATALOG_SHAPE', message: 'placeholders 必须是非空字符串数组' })
      }
    }
    if (typeof id === 'string' && id.trim() !== '' && !templateMap.has(id)) {
      templateMap.set(id, {
        ...template,
        // 占位符缺省 = 正文提取（出现序、排除内建 NODE_ID）；显式声明时取声明清单。
        placeholders: Array.isArray(template.placeholders) ? template.placeholders.slice() : skillTemplatePlaceholdersOf(promptTemplate ?? ''),
        // 角色标签（面板摘要展示用；缺省 []）。缺省归一保证 templateMap 条目形状稳定。
        roles: Array.isArray(template.roles) ? template.roles.slice() : [],
      })
    }
  })
  if (errors.length > 0) fail()
  return {
    catalogId: /** @type {string} */ (raw.catalogId),
    version: /** @type {string} */ (raw.version),
    ...(raw.description !== undefined ? { description: raw.description } : {}),
    templates,
    templateMap,
  }
}

/** 技能目录 API 引用包装键闭集（compile(dsl,{skillCatalog}) / createEngine({config:{skillCatalog}}) 共用）。 */
const SKILL_CATALOG_REF_KEYS = Object.freeze(['catalog', 'sha256'])
/** sha256 = 64 位小写十六进制（装载方计算；API 路径缺失/非法一律 fail-closed）。 */
const SHA256_HEX_PATTERN = /^[0-9a-f]{64}$/

/**
 * 技能目录 API 引用验形（PR-03a 复核修复 P2-2）：compile / createEngine 的 skillCatalog 只接受
 * `{ catalog, sha256 }` 包装（无未知包装键；sha256 必须为 64 位十六进制——裸记录/缺 sha256/非法
 * sha256 一律不收）。内部 unwrap 只允许发生在验形之后。
 * @param {unknown} input
 * @returns {{ catalog: unknown, sha256: string } | null} null = 形状不合法（调用方按路径报错）
 */
export function unwrapSkillCatalogRef(input) {
  if (
    !isPlainObject(input) ||
    !isPlainObject(input.catalog) ||
    typeof input.sha256 !== 'string' ||
    !SHA256_HEX_PATTERN.test(input.sha256) ||
    Object.keys(input).some((key) => !SKILL_CATALOG_REF_KEYS.includes(key))
  ) {
    return null
  }
  return { catalog: input.catalog, sha256: input.sha256 }
}

/**
 * 流程定义（编译产物）中是否存在任一节点声明了 config.skills——递归含 declared 子计划节点定义
 * （config.subplan.nodes 多层）。run/created.payload.skillCatalog 锚点条件（PR-03a 复核修复 P2-3：
 * 原实现只扫根层，declared 子计划内的技能声明不落锚点）。
 * @param {unknown} flow 编译产物（flow.nodes）
 * @returns {boolean}
 */
export function flowDeclaresSkills(flow) {
  const nodes = isPlainObject(flow) && Array.isArray(flow.nodes) ? flow.nodes : []
  return nodes.some((node) => {
    if (isPlainObject(node) && Array.isArray(node.config?.skills) && node.config.skills.length > 0) return true
    const subplan = isPlainObject(node) ? node.config?.subplan : undefined
    if (isPlainObject(subplan) && Array.isArray(subplan.nodes) && subplan.nodes.length > 0) {
      return flowDeclaresSkills({ nodes: subplan.nodes })
    }
    return false
  })
}

/**
 * 编译期 config.skills 声明校验（schema.js 消费；两面同源）。
 * catalog === null（引擎/编译未配置目录）时：含静态 id 的声明落 E_SKILL_CATALOG_MISSING；
 * 纯动态 id（`{{…}}`）放行——运行期解析后再判（目录缺失时运行期同码 fail-closed）。
 * @param {object} node 已规范化节点（node.config.skills 为声明处）
 * @param {{ catalog: ReturnType<typeof normalizeSkillCatalog> | null, nodePath: string }} ctx
 */
export function validateNodeSkillsDeclaration(node, { catalog, nodePath }) {
  const skills = node.config?.skills
  /** @type {Array<{ path: string, message: string, code: string }>} */
  const errors = []
  const pushSkill = (path, message, code) => errors.push({ path, message, code })

  if (!Array.isArray(skills)) {
    pushSkill(`${nodePath}.config.skills`, `config.skills 必须是非空数组（收到 ${Array.isArray(skills) ? '空数组' : typeof skills}）`, 'SKILLS_ENTRY_SHAPE')
  } else if (skills.length === 0) {
    pushSkill(`${nodePath}.config.skills`, 'config.skills 必须是非空数组（空数组请直接省略该键）', 'SKILLS_ENTRY_SHAPE')
  } else {
    if (skills.length > SKILL_MAX_PER_NODE) {
      pushSkill(`${nodePath}.config.skills`, `config.skills 条数超帽（${skills.length} > ${SKILL_MAX_PER_NODE}）`, 'SKILLS_ENTRY_SHAPE')
    }
    /** @type {Set<string>} */
    const seenIds = new Set()
    skills.forEach((entry, index) => {
      const path = `${nodePath}.config.skills[${index}]`
      if (!isPlainObject(entry)) {
        pushSkill(path, `技能条目必须是对象（收到 ${typeof entry}）`, 'SKILLS_ENTRY_SHAPE')
        return
      }
      for (const key of Object.keys(entry)) {
        if (!SKILL_ENTRY_KEYS.includes(key)) {
          pushSkill(`${path}.${key}`, `技能条目不支持键 "${key}"（支持：${SKILL_ENTRY_KEYS.join(', ')}）`, 'SKILLS_ENTRY_SHAPE')
        }
      }
      const id = entry.id
      if (typeof id !== 'string' || id.trim() === '') {
        pushSkill(`${path}.id`, '技能 id 必须是非空字符串（静态 id 或 {{…}} 模板渲染）', 'SKILLS_ENTRY_SHAPE')
        return
      }
      if (seenIds.has(id)) {
        pushSkill(`${path}.id`, `同节点技能 id 重复："${id}"`, 'SKILLS_ENTRY_SHAPE')
      }
      seenIds.add(id)
      if (entry.version !== undefined && (typeof entry.version !== 'string' || entry.version.trim() === '')) {
        pushSkill(`${path}.version`, 'version 必须是非空字符串（缺省 = 任意版本）', 'SKILLS_ENTRY_SHAPE')
      }
      if (entry.mode !== undefined && !SKILL_MODES.includes(entry.mode)) {
        pushSkill(`${path}.mode`, `mode 必须在闭集内（${SKILL_MODES.join(' | ')}；收到 ${JSON.stringify(entry.mode)}）`, 'SKILLS_ENTRY_SHAPE')
      }
      if (entry.params !== undefined && !isPlainObject(entry.params)) {
        pushSkill(`${path}.params`, 'params 必须是对象（占位符名 → string|number|boolean）', 'SKILLS_ENTRY_SHAPE')
      } else if (isPlainObject(entry.params)) {
        for (const [name, value] of Object.entries(entry.params)) {
          if (!SKILL_PARAM_VALUE_TYPES.includes(typeof value)) {
            pushSkill(`${path}.params.${name}`, `参数值必须是 string|number|boolean（"${name}" 收到 ${value === null ? 'null' : Array.isArray(value) ? 'array' : typeof value}）`, 'SKILLS_ENTRY_SHAPE')
          }
        }
      }
      // —— 静态可判定项（动态 id 留给运行期）——
      const isDynamic = typeof id === 'string' && id.includes('{{')
      if (!isDynamic) {
        if (catalog === null) {
          pushSkill(`${path}.id`, '引用了静态技能 id，但引擎未配置技能目录（config.skillCatalog 未注入）', ERROR_CODES.E_SKILL_CATALOG_MISSING)
          return
        }
        const template = catalog.templateMap.get(id)
        if (template === undefined) {
          pushSkill(`${path}.id`, `技能目录中不存在 id "${id}"`, ERROR_CODES.E_SKILL_UNKNOWN)
          return
        }
        if (entry.version !== undefined && entry.version !== template.version) {
          pushSkill(`${path}.version`, `技能版本不符：声明 ${entry.version}，目录 "${id}" 当前 ${template.version}`, ERROR_CODES.E_SKILL_VERSION_MISMATCH)
        }
        // 占位符覆盖：模板占位符 ⊆ (params 键 ∪ 内建)。params 未声明按 {} 处理。
        const declared = isPlainObject(entry.params) ? entry.params : {}
        for (const name of template.placeholders ?? []) {
          if (!SKILL_BUILTIN_PLACEHOLDERS.includes(name) && !Object.prototype.hasOwnProperty.call(declared, name)) {
            pushSkill(`${path}.params.${name}`, `占位符 <<${name}>> 未在 params 声明（模板 "${id}"）`, ERROR_CODES.E_SKILL_PARAM_MISSING)
          }
        }
      }
    })
    // 同节点混用 append/replace：组装语义二义（运行期只按首条 mode 决定基座处理），编译期 fail-closed
    // （E_SKILL_MODE_MIXED，Lead 裁定；缺省 mode 视为 append 与显式 append 同义）。非法 mode 值已由
    // 闭集校验单独报错，不参与本判定。
    /** @type {Set<string>} */
    const declaredModes = new Set()
    for (const entry of skills) {
      if (!isPlainObject(entry)) continue
      const mode = entry.mode === undefined ? SKILL_MODE_DEFAULT : entry.mode
      if (SKILL_MODES.includes(mode)) declaredModes.add(mode)
    }
    if (declaredModes.size > 1) {
      pushSkill(
        `${nodePath}.config.skills`,
        `同节点技能条目混用 append/replace（生效模式：${[...declaredModes].join(' + ')}）；同一节点所有条目 mode 必须一致（缺省 = append）`,
        ERROR_CODES.E_SKILL_MODE_MIXED,
      )
    }
  }
  if (errors.length > 0) {
    // 信封码 E_DSL_INVALID（声明不合法语义，已登记）；逐条违规码在 details.errors（schema.js 消费后上浮）。
    throw new FlowError(ERROR_CODES.E_DSL_INVALID, 'config.skills 声明不合法（见 details.errors）', { errors })
  }
}

/**
 * 运行期技能组装：返回组装后的提示词（基座已渲染；本函数只处理 config.skills）。
 * @param {{
 *   node: object,
 *   catalog: ReturnType<typeof normalizeSkillCatalog> | null,
 *   basePrompt: string,
 *   scope: object,
 * }} args
 * @returns {string}
 */
export function composeSkillPrompt({ node, catalog, basePrompt, scope }) {
  const skills = node.config?.skills
  if (!Array.isArray(skills) || skills.length === 0) return basePrompt
  if (catalog === null || !isPlainObject(catalog) || !isPlainObject(catalog.templateMap)) {
    flowError(ERROR_CODES.E_SKILL_CATALOG_MISSING, '节点声明了 config.skills，但引擎未配置技能目录（config.skillCatalog）', {
      nodeId: node.id,
    })
  }
  /** @type {string[]} */
  const rendered = []
  for (const entry of skills) {
    if (!isPlainObject(entry)) {
      flowError(ERROR_CODES.E_SKILL_UNKNOWN, `技能条目必须是对象（${node.id}）`, { nodeId: node.id, entry })
    }
    const declaredId = typeof entry.id === 'string' ? entry.id : ''
    // 动态 id：按既有模板 scope 渲染（{{vars.x}} 等）；未解析 → 空串 → trim 后判空（fail-closed）。
    const resolvedId = declaredId.includes('{{') ? renderTemplate(declaredId, scope).trim() : declaredId.trim()
    if (resolvedId === '') {
      flowError(ERROR_CODES.E_SKILL_UNKNOWN, `技能 id 渲染为空（声明 ${JSON.stringify(declaredId)}）`, { nodeId: node.id, declaredId })
    }
    const template = catalog.templateMap.get(resolvedId)
    if (template === undefined) {
      flowError(ERROR_CODES.E_SKILL_UNKNOWN, `技能目录中不存在 id "${resolvedId}"`, { nodeId: node.id, skillId: resolvedId })
    }
    if (entry.version !== undefined && entry.version !== template.version) {
      flowError(ERROR_CODES.E_SKILL_VERSION_MISMATCH, `技能版本不符：声明 ${entry.version}，目录 "${resolvedId}" 当前 ${template.version}`, {
        nodeId: node.id,
        skillId: resolvedId,
        declared: entry.version,
        actual: template.version,
      })
    }
    const params = isPlainObject(entry.params) ? entry.params : {}
    // PR-03a 复核修复 P1-2：参数值若为字符串，先按同一模板 scope 渲染（{{vars.*}}/{{nodes.*}}/
    // {{input.*}}/{{flow.*}}/{{parent.*}}——与动态 id、流程提示词同一数据视野），再做 <<NAME>> 替换；
    // number/boolean 按原值 String() 化。renderTemplate 为宽容语义（未解析占位符 → 空串），抛错属
    // 实现异常 → fail-closed（E_SKILL_PARAM_MISSING 附 cause）。
    /** @type {Record<string, string>} */
    const renderedParams = {}
    for (const [name, value] of Object.entries(params)) {
      if (typeof value !== 'string') {
        renderedParams[name] = String(value)
        continue
      }
      try {
        renderedParams[name] = renderTemplate(value, scope)
      } catch (err) {
        flowError(ERROR_CODES.E_SKILL_PARAM_MISSING, `参数 <<${name}>> 的模板值渲染失败（技能 "${resolvedId}"，节点 ${node.id}）：${err instanceof Error ? err.message : String(err)}`, {
          nodeId: node.id,
          skillId: resolvedId,
          placeholder: name,
        })
      }
    }
    let body = String(template.promptTemplate)
    for (const match of body.matchAll(PLACEHOLDER_PATTERN)) {
      const name = match[1]
      if (SKILL_BUILTIN_PLACEHOLDERS.includes(name)) continue
      if (!Object.prototype.hasOwnProperty.call(params, name)) {
        flowError(ERROR_CODES.E_SKILL_PARAM_MISSING, `占位符 <<${name}>> 未在 params 声明（技能 "${resolvedId}"，节点 ${node.id}）`, {
          nodeId: node.id,
          skillId: resolvedId,
          placeholder: name,
        })
      }
    }
    body = body.replace(PLACEHOLDER_PATTERN, (whole, name) =>
      SKILL_BUILTIN_PLACEHOLDERS.includes(name) ? String(node.id ?? '') : renderedParams[name],
    )
    rendered.push(body)
  }
  // 编译期已拒绝同节点混用（E_SKILL_MODE_MIXED）；运行期防御式同判（invariant breach 不静默取首条 mode）。
  /** @type {Set<string>} */
  const entryModes = new Set(skills.map((entry) => (isPlainObject(entry) ? entry.mode ?? SKILL_MODE_DEFAULT : SKILL_MODE_DEFAULT)))
  if (entryModes.size > 1) {
    flowError(ERROR_CODES.E_SKILL_MODE_MIXED, `同节点技能条目混用 append/replace（生效模式：${[...entryModes].join(' + ')}）`, { nodeId: node.id })
  }
  const mode = skills[0]?.mode === 'replace' ? 'replace' : SKILL_MODE_DEFAULT
  // PR-03a 复核修复 P2-1：技能块间分隔符 = '\n\n---\n\n'（任务书口径；基座 prompt 与首个技能块
  // 之间仍为 '\n\n'，不加 ---）。
  const joined = rendered.join('\n\n---\n\n')
  if (mode === 'replace') return joined
  const base = basePrompt.trim() === '' ? '' : `${basePrompt}\n\n`
  return `${base}${joined}`
}
