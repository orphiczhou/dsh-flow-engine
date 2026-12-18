/**
 * URE/T-U15a（PR-03a）：bundled 节点技能目录装载与摘要投影（插件侧薄层）。
 *
 * 职责（契约见 tmp/tu15a/PR03A-BRIEF.md §4）：
 *  1) `loadSkillCatalogFile(filePath)`：读任意路径的目录文件，计算原始字节 SHA256（hex），
 *     JSON.parse 后交 **内核 `normalizeSkillCatalog` 做唯一结构校验**（插件不得自造第二套校验）。
 *     `loadBundledSkillCatalog()`：读本 bundle `skills/CATALOG.json`（基于 import.meta.url 定位，
 *     不依赖 process.cwd / 宿主存储根；CATALOG_URL / fileURLToPath 只用于 bundled 路径）。
 *     **不 memoize**：每次调用都重新读盘并校验，使插件热重载/同进程内文件更新后的下一次调用
 *     立即看到新内容与新 sha256。历史 K-37 根因：模块级永久缓存 `cached` 跨 plugin reload
 *     仍返回旧 1.0.0（磁盘已 1.1.0），运行期缺 sk.lead-adaptive / sk.adaptive-worker →
 *     实机编译期 E_SKILL_UNKNOWN。
 *     装载失败/校验失败 → `{ ok:false, reason }`（不抛、不含绝对路径——面板路由 fail-closed
 *     不泄漏文件系统布局）。
 *  2) `catalogSummary(entry?)`：给只读路由/面板的摘要投影
 *     `{ ok, catalogId, version, sha256, templates:[{id,version,name,description,roles,placeholders,mode}] }`。
 *     **不返回 promptTemplate 正文**（面板只需要选择器元数据）；`mode` 固定 'append'
 *     （缺省注入模式——config.skills 条目可逐节点覆盖）。
 *
 * 与内核的目录契约：`createEngine({ config: { skillCatalog: { catalog: <原始记录>, sha256 } } })`
 * （index.js apply() 装配时注入；目录加载失败 → 只 log，不阻断插件装载，无 skills 的 flow 照常工作）。
 */

import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

import { normalizeSkillCatalog } from '../flow-core/index.js'

/** 缺省注入模式（config.skills[].mode 的目录级缺省；DSL 条目可逐节点覆盖）。 */
export const SKILL_CATALOG_DEFAULT_MODE = 'append'

const CATALOG_URL = new URL('../skills/CATALOG.json', import.meta.url)

/**
 * 装载任意路径的目录文件（每次读盘 + 每次校验，无模块级缓存）。
 * 成功 → `{ ok:true, record:<CATALOG.json 解析对象>, sha256:<64hex> }`；
 * 任何失败 → `{ ok:false, reason }`（reason 固定文案 / 校验详情，不含入参路径与绝对路径；
 * 调用方只 log，不让插件挂掉）。
 * @param {string} filePath 目录文件路径（bundled 入口传 fileURLToPath(CATALOG_URL)）
 * @returns {{ ok: true, record: object, sha256: string } | { ok: false, reason: string }}
 */
export function loadSkillCatalogFile(filePath) {
  let bytes
  try {
    bytes = readFileSync(filePath)
  } catch {
    return { ok: false, reason: 'skills/CATALOG.json 不可读（缺失或 IO 失败）' }
  }
  const sha256 = createHash('sha256').update(bytes).digest('hex')
  let record
  try {
    record = JSON.parse(bytes.toString('utf8'))
  } catch (error) {
    return { ok: false, reason: `skills/CATALOG.json 不是合法 JSON：${error?.message ?? String(error)}` }
  }
  try {
    // 唯一校验实现 = 内核 normalizeSkillCatalog（E_SKILL_CATALOG_INVALID；errors 一次列全）。
    normalizeSkillCatalog(record)
  } catch (error) {
    const detail = error && typeof error === 'object' ? (error.details?.errors ?? []) : []
    return { ok: false, reason: `技能目录形状不合法（E_SKILL_CATALOG_INVALID，${detail.length} 条）：${detail.map((item) => `${item.path || '(root)'}: ${item.message}`).join(' | ').slice(0, 500)}` }
  }
  return { ok: true, record, sha256 }
}

/**
 * 装载 bundled 目录（无 memoize：每次调用重新读盘并校验，K-37 修复）。
 * @returns {{ ok: true, record: object, sha256: string } | { ok: false, reason: string }}
 */
export function loadBundledSkillCatalog() {
  return loadSkillCatalogFile(fileURLToPath(CATALOG_URL))
}

/**
 * 目录摘要投影（面板/只读路由用；**无 promptTemplate 正文**）。
 * @param {{ ok: true, record: object, sha256: string } | { ok: false, reason: string }} [entry] 缺省 = loadBundledSkillCatalog()
 * @returns {{ ok: true, catalogId: string, version: string, sha256: string, templates: Array<object>, generatedAt: string } | { ok: false, error: { code: string, message: string } }}
 */
export function catalogSummary(entry = loadBundledSkillCatalog()) {
  if (entry?.ok !== true) {
    return { ok: false, error: { code: 'E_SKILL_CATALOG_UNAVAILABLE', message: entry?.reason ?? 'bundled skill catalog unavailable' } }
  }
  const record = entry.record
  const templates = Array.isArray(record.templates) ? record.templates : []
  return {
    ok: true,
    catalogId: record.catalogId,
    version: record.version,
    sha256: entry.sha256,
    templates: templates.map((template) => ({
      id: template.id,
      version: template.version,
      name: template.name ?? template.id,
      description: template.description ?? '',
      roles: Array.isArray(template.roles) ? template.roles.slice() : [],
      // 展示用占位符清单 = 正文提取（出现序、排除内建 NODE_ID）——与内核缺省归一同源。
      placeholders: skillPlaceholdersOf(template.promptTemplate ?? ''),
      mode: SKILL_CATALOG_DEFAULT_MODE,
    })),
  }
}

/** `<<NAME>>` 占位符提取（展示投影；与内核 skills.js 的 PLACEHOLDER_PATTERN 同形状，独立小实现避免引内核内部导出）。 */
function skillPlaceholdersOf(promptTemplate) {
  const names = []
  for (const match of String(promptTemplate).matchAll(/<<([A-Z][A-Z0-9_]*)>>/g)) {
    const name = match[1]
    if (name === 'NODE_ID') continue
    if (!names.includes(name)) names.push(name)
  }
  return names
}
