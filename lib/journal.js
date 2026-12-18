/**
 * append-only JSONL journal（MVP 持久化）。
 *
 * 设计依据（docs/04-架构设计.md ADR-005）：
 *   - 外部插件不得往 DSH session 日志写自定义事件 → 插件自管 journal；
 *   - journal 是真源，内存态 = fold(journal)；resume = 重放 journal + 续跑未完成节点；
 *   - 每条记录：{seq, ts, runId, type, payload}，一行一条 JSON（append-only，不修改历史）。
 *
 * 目录布局：<storageDir>/runs/<runId>.jsonl（一个 run 一个文件）。
 */
import path from 'node:path'
import { promises as fsp } from 'node:fs'

/** @param {string} storageDir @returns {string} */
export function runsDir(storageDir) {
  return path.join(storageDir, 'runs')
}

/** @param {string} storageDir @param {string} runId @returns {string} */
export function journalPath(storageDir, runId) {
  return path.join(runsDir(storageDir), `${runId}.jsonl`)
}

/**
 * 打开（或创建）一个 run 的 journal 写入句柄。
 * @param {{storageDir: string, runId: string, startSeq?: number}} options
 */
export function createJournal({ storageDir, runId, startSeq = 0 }) {
  const file = journalPath(storageDir, runId)
  let seq = startSeq
  return {
    file,
    get seq() {
      return seq
    },
    async init() {
      await fsp.mkdir(path.dirname(file), { recursive: true })
    },
    /**
     * 追加一条记录并落盘（await 返回即已写入）。
     * @param {string} type 事件类型（闭集见 engine-builtin.js）
     * @param {Record<string, unknown>} payload
     */
    async append(type, payload = {}) {
      seq += 1
      const record = { seq, ts: new Date().toISOString(), runId, type, payload }
      await fsp.appendFile(file, `${JSON.stringify(record)}\n`, 'utf8')
      return record
    },
  }
}

/**
 * 读取 journal 全部记录；文件不存在返回 []（未知 run 由调用方判定）。
 * @param {string} file
 * @returns {Promise<Array<{seq:number, ts:string, runId:string, type:string, payload:any}>>}
 */
export async function readJournal(file) {
  let raw
  try {
    raw = await fsp.readFile(file, 'utf8')
  } catch (error) {
    if (error?.code === 'ENOENT') return []
    throw error
  }
  const records = []
  const lines = raw.split('\n')
  for (let i = 0; i < lines.length; i += 1) {
    const line = lines[i].trim()
    if (line === '') continue
    try {
      records.push(JSON.parse(line))
    } catch {
      throw new Error(`journal corrupted at ${file}:${i + 1} (not JSON): ${line.slice(0, 120)}`)
    }
  }
  return records
}

/**
 * 列出 storageDir 下所有 run 的 journal 路径（run/list 用）。
 * @param {string} storageDir
 * @returns {Promise<string[]>}
 */
export async function listJournalFiles(storageDir) {
  let names
  try {
    names = await fsp.readdir(runsDir(storageDir))
  } catch (error) {
    if (error?.code === 'ENOENT') return []
    throw error
  }
  return names
    .filter((name) => name.endsWith('.jsonl'))
    .sort()
    .map((name) => path.join(runsDir(storageDir), name))
}
