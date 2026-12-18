/**
 * T-U36：playbook 模板库（原 orch-keeper 的 playbook 迁入 flow-engine）。
 *
 * 一个 playbook = 从真实 succeeded run 的 journal 里固化的流程定义（`orch-keeper/playbook/v1`），
 * 文件 `<playbookDir>/<id>.json`。v1 只保存 flow 模板；记录里若出现 `kind`/非 flow 模板字段，
 * 读取必须容错（不崩），v1 不实现子计划保存（D-08 做）。
 *
 * 安全：ID 正则 `^[A-Za-z0-9._-]{1,64}$` + `path.resolve()` 后仍在 playbookDir 内（防路径穿越）；
 * 写入原子化（同目录临时文件 + rename）；覆盖缺省禁止（`overwrite:true` 才覆盖）。
 *
 * @module lib/orch-playbook
 */
import fs from 'node:fs'
import path from 'node:path'

const ID_RE = /^[A-Za-z0-9._-]{1,64}$/
export const PLAYBOOK_SCHEMA = 'orch-keeper/playbook/v1'

export function isValidPlaybookId(id) {
  return typeof id === 'string' && ID_RE.test(id)
}

/** 解析 `<playbookDir>/<id>.json`；越出 playbookDir 返回 null。 */
function fileOf(config, id) {
  const dir = path.resolve(config.playbookDir)
  const file = path.resolve(dir, `${id}.json`)
  const rel = path.relative(dir, file)
  if (rel === '' || rel.startsWith('..') || path.isAbsolute(rel)) return null
  return file
}

function idError(id) {
  return { ok: false, code: 'E_PLAYBOOK_ID', message: `playbook id 非法：${String(id)}` }
}

function isPlainRecord(record) {
  return record !== null && typeof record === 'object' && !Array.isArray(record)
}

/** 记录是否为 flow 模板（缺省 kind 视为 flow；非 flow 模板 compose 时拒、读取不崩）。 */
export function isFlowPlaybook(record) {
  return record?.kind === undefined || record?.kind === 'flow'
}

/** 列出 playbook（新→旧）。坏文件显式进 invalid，不静默跳过。 */
export function listPlaybooks(config) {
  let entries
  try {
    entries = fs.readdirSync(config.playbookDir, { withFileTypes: true })
  } catch {
    return { playbooks: [], invalid: [] }
  }
  const playbooks = []
  const invalid = []
  for (const entry of entries) {
    if (!entry.isFile() || !entry.name.endsWith('.json')) continue
    const file = path.join(config.playbookDir, entry.name)
    try {
      const record = JSON.parse(fs.readFileSync(file, 'utf8'))
      if (!isPlainRecord(record)) throw new Error('not an object')
      const summary = {
        id: record.id,
        name: record.name,
        pattern: record.pattern,
        flowId: record.flowId,
        nodeCount: record.nodeCount,
        createdAt: record.createdAt,
        source: record.source ?? null,
      }
      if (record.kind !== undefined) summary.kind = record.kind
      if (record.updatedAt !== undefined) summary.updatedAt = record.updatedAt
      playbooks.push(summary)
    } catch (error) {
      invalid.push({ file, error: error instanceof Error ? error.message : String(error) })
    }
  }
  playbooks.sort((a, b) => String(b.createdAt ?? '').localeCompare(String(a.createdAt ?? '')))
  return { playbooks, invalid }
}

/** 读一个 playbook 记录（含旧 `run-r-...json`；坏 JSON / 非对象 → E_PLAYBOOK_INVALID）。 */
export function getPlaybook(config, id) {
  if (!isValidPlaybookId(id)) return idError(id)
  const file = fileOf(config, id)
  if (file === null) return idError(id)
  try {
    const record = JSON.parse(fs.readFileSync(file, 'utf8'))
    if (!isPlainRecord(record)) {
      return { ok: false, code: 'E_PLAYBOOK_INVALID', message: 'playbook 读取失败：not an object' }
    }
    return { ok: true, record, path: file }
  } catch (error) {
    if (error && error.code === 'ENOENT') {
      return { ok: false, code: 'E_PLAYBOOK_NOT_FOUND', message: `playbook 不存在：${id}` }
    }
    return {
      ok: false,
      code: 'E_PLAYBOOK_INVALID',
      message: `playbook 读取失败：${error instanceof Error ? error.message : String(error)}`,
    }
  }
}

/** 原子写：同目录临时文件 + rename（失败清临时文件）。 */
function writeFileAtomic(file, text) {
  const temp = `${file}.${process.pid}.${Date.now()}.${Math.random().toString(36).slice(2, 8)}.tmp`
  try {
    fs.writeFileSync(temp, text, 'utf8')
    fs.renameSync(temp, file)
  } catch (error) {
    try {
      fs.unlinkSync(temp)
    } catch {
      /* 清临时文件失败不影响错误抛出 */
    }
    throw error
  }
}

/**
 * 持久化一个 playbook。
 * @param {{playbookDir: string}} config
 * @param {object} entry {id, name, flow, pattern, flowId, nodeCount, source, notes, kind?}
 * @param {{overwrite?: boolean}} options
 */
export function savePlaybook(config, entry, options = {}) {
  if (!isValidPlaybookId(entry?.id)) return idError(entry?.id)
  const file = fileOf(config, entry.id)
  if (file === null) return idError(entry.id)
  fs.mkdirSync(config.playbookDir, { recursive: true })
  if (!options.overwrite && fs.existsSync(file)) {
    return { ok: false, code: 'E_PLAYBOOK_EXISTS', message: `playbook 已存在：${entry.id}（传 overwrite:true 覆盖）` }
  }
  const record = {
    schema: PLAYBOOK_SCHEMA,
    id: entry.id,
    name: entry.name,
    pattern: entry.pattern ?? 'custom',
    flowId: entry.flowId,
    nodeCount: entry.nodeCount,
    createdAt: new Date().toISOString(),
    source: entry.source ?? null,
    notes: entry.notes ?? '',
    flow: entry.flow,
  }
  if (entry.kind !== undefined) record.kind = entry.kind
  writeFileAtomic(file, `${JSON.stringify(record, null, 2)}\n`)
  return { ok: true, record, path: file }
}

/**
 * 更新一个已有 playbook（模板编辑/重命名共用；不改 id/createdAt）。
 * 只接受白名单键；未知键 fail-closed（避免把任意对象写进模板库）。写入原子化。
 * @param {{playbookDir: string}} config
 * @param {string} id
 * @param {object} patch {name?, pattern?, flow?, flowId?, nodeCount?, notes?, source?, kind?}
 * @returns {{ok: true, record: object, path: string} | {ok: false, code: string, message: string}}
 */
export function updatePlaybook(config, id, patch) {
  if (!isValidPlaybookId(id)) return idError(id)
  const found = getPlaybook(config, id)
  if (found.ok !== true) return found
  if (!isPlainRecord(patch)) {
    return { ok: false, code: 'E_PLAYBOOK_INVALID', message: 'playbook patch 必须是对象' }
  }
  const allowed = new Set(['name', 'pattern', 'flow', 'flowId', 'nodeCount', 'notes', 'source', 'kind'])
  const unknown = Object.keys(patch).filter((key) => !allowed.has(key))
  if (unknown.length > 0) {
    return { ok: false, code: 'E_INVALID_ARGUMENT', message: `playbook patch 含未知字段：${unknown.join(', ')}` }
  }
  if (patch.name !== undefined && (typeof patch.name !== 'string' || patch.name.trim() === '')) {
    return { ok: false, code: 'E_INVALID_ARGUMENT', message: 'playbook name 必须是非空字符串' }
  }
  if (patch.notes !== undefined && typeof patch.notes !== 'string') {
    return { ok: false, code: 'E_INVALID_ARGUMENT', message: 'playbook notes 必须是字符串' }
  }
  if (patch.pattern !== undefined && (typeof patch.pattern !== 'string' || patch.pattern.trim() === '')) {
    return { ok: false, code: 'E_INVALID_ARGUMENT', message: 'playbook pattern 必须是非空字符串' }
  }
  if (patch.flow !== undefined && !isPlainRecord(patch.flow)) {
    return { ok: false, code: 'E_INVALID_ARGUMENT', message: 'playbook flow 必须是对象' }
  }
  if (patch.nodeCount !== undefined && (!Number.isInteger(patch.nodeCount) || patch.nodeCount < 0)) {
    return { ok: false, code: 'E_INVALID_ARGUMENT', message: 'playbook nodeCount 必须是非负整数' }
  }
  const record = Object.assign({}, found.record, patch)
  record.id = id
  record.updatedAt = new Date().toISOString()
  writeFileAtomic(found.path, `${JSON.stringify(record, null, 2)}\n`)
  return { ok: true, record, path: found.path }
}

/** 重命名 playbook（updatePlaybook 的 name 字段专用薄封装；语义等同 PUT name）。 */
export function renamePlaybook(config, id, name) {
  return updatePlaybook(config, id, { name })
}

/** 删除一个 playbook（不存在 → E_PLAYBOOK_NOT_FOUND；幂等由调用方决定）。 */
export function deletePlaybook(config, id) {
  if (!isValidPlaybookId(id)) return idError(id)
  const file = fileOf(config, id)
  if (file === null) return idError(id)
  try {
    fs.unlinkSync(file)
    return { ok: true, id }
  } catch (error) {
    if (error && error.code === 'ENOENT') {
      return { ok: false, code: 'E_PLAYBOOK_NOT_FOUND', message: `playbook 不存在：${id}` }
    }
    return {
      ok: false,
      code: 'E_PLAYBOOK_INVALID',
      message: `playbook 删除失败：${error instanceof Error ? error.message : String(error)}`,
    }
  }
}
