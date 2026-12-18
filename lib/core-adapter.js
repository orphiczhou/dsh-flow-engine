/**
 * 引擎适配层（薄适配，非引擎实现）。
 *
 * 本层承担三件事：
 *  1) **引擎选择**：优先复用 flow-core（mvp-core 产出的纯引擎），不可用时回退到
 *     本 bundle 自带的 lib/engine-builtin.js。适配时只做接口形状校验，不改写引擎逻辑。
 *  2) **模块新鲜度**：本 profile 的 HMR 不监听本工作区，且 Node ESM 模块缓存不会因插件重装自动
 *     清空外部相对 import。为保证 `engine=flow-core` 跑的是**磁盘上的最终版内核**，加载前：
 *       a. 若宿主 `hmr` 服务可用，调用 `hmr.evict(flow-core 目录下全部 .js 的 file URL)` 清模块缓存；
 *       b. 入口 import URL 追加 `?v=<时间戳>` 强制重新求值。
 *     同时在 `engineInfo` 里记录入口文件 sha256（导入时刻）——运行时证据可核对到具体内核版本。
 *  3) **契约声明**（flow-core 需要满足的最小形状，供 mvp-core / 后续维护者对齐）：
 *
 *      // flow-core 入口模块（任一候选路径）导出：
 *      export function createEngine({ executor, config, log })
 *        → {
 *            kind?: string,
 *            run({ flow, inputs, runId, parentAgent, cwd, storageDir, signal }) → Promise<RunSnapshot>,
 *            resume({ runId, parentAgent, cwd, storageDir, signal })        → Promise<RunSnapshot>,
 *            status({ runId, storageDir })                                   → Promise<RunSnapshot>,
 *            list({ storageDir, limit })                                     → Promise<{runs: RunSummary[]}>,
 *          }
 *      // 其中 executor 即 lib/session-executor.js 的 SessionExecutor：
 *      //   executor.run(nodeSpec, input, scope) → {output, structured?, sessionId?, error?}
 *
 *  候选路径（相对本文件）：../flow-core/{index.js,src/index.js,src/engine.js,engine.js}
 *
 * 失效策略（fail-open 仅限引擎选择）：flow-core 存在但形状不符 / 加载抛错 → 记录告警并回退
 * builtin，**不阻断插件装载**；config.engine = 'flow-core' 时改为 fail-closed（显式报错）。
 */

import { createHash } from 'node:crypto'
import { promises as fsp } from 'node:fs'
import path from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'

import { createBuiltinEngine } from './engine-builtin.js'

const CORE_DIR = new URL('../flow-core/', import.meta.url)
const CORE_CANDIDATES = [
  new URL('index.js', CORE_DIR),
  new URL('src/index.js', CORE_DIR),
  new URL('src/engine.js', CORE_DIR),
  new URL('engine.js', CORE_DIR),
]

const REQUIRED_METHODS = ['run', 'resume', 'status', 'list']

function renderError(error) {
  try {
    return error && typeof error === 'object' && typeof error.message === 'string' ? error.message : String(error)
  } catch {
    return '[unrenderable thrown value]'
  }
}

async function hashFile(file) {
  try {
    const bytes = await fsp.readFile(file)
    return createHash('sha256').update(bytes).digest('hex')
  } catch {
    return undefined
  }
}

/** 收集 flow-core 目录下全部 JS 模块的 file URL（供 hmr.evict 清缓存）。 */
async function collectCoreModuleUrls() {
  const urls = []
  async function walk(dir) {
    let entries
    try {
      entries = await fsp.readdir(dir, { withFileTypes: true })
    } catch {
      return
    }
    for (const entry of entries) {
      const full = path.join(dir, entry.name)
      if (entry.isDirectory()) {
        if (entry.name !== 'node_modules') await walk(full)
      } else if (entry.name.endsWith('.js') || entry.name.endsWith('.mjs')) {
        urls.push(pathToFileURL(full).href)
      }
    }
  }
  await walk(fileURLToPath(CORE_DIR))
  return urls
}

/**
 * 尝试加载 flow-core 引擎（清缓存 + 记录内核版本）。
 * @returns {Promise<object|null>} 可用引擎实例，或 null（不可用/形状不符）
 */
async function tryLoadFlowCore({ executor, config, log, hmr }) {
  const coreUrls = await collectCoreModuleUrls()
  let evicted = false
  if (coreUrls.length > 0 && hmr !== undefined && typeof hmr?.evict === 'function') {
    try {
      hmr.evict(coreUrls)
      evicted = true
    } catch (error) {
      log(`flow-core module eviction failed (continuing with import cache as-is): ${renderError(error)}`)
    }
  }

  for (const candidate of CORE_CANDIDATES) {
    const file = fileURLToPath(candidate)
    let sha256
    try {
      sha256 = await hashFile(file)
    } catch {
      continue
    }
    if (sha256 === undefined) continue // 候选不存在：试下一个
    let module
    try {
      // 入口追加时间戳 query：即使 evict 不可用，也保证入口模块重新求值
      module = await import(`${candidate.href}?v=${Date.now().toString(36)}`)
    } catch (error) {
      log(`flow-core candidate ${file} failed to load: ${renderError(error)}`)
      continue
    }
    const factory = module.createEngine ?? module.createFlowEngine ?? module.default
    if (typeof factory !== 'function') {
      log(`flow-core candidate ${file} has no createEngine() export; falling back to builtin`)
      return null
    }
    let engine
    try {
      engine = await factory({ executor, config, log })
    } catch (error) {
      log(`flow-core createEngine() threw: ${renderError(error)}; falling back to builtin`)
      return null
    }
    const missing = REQUIRED_METHODS.filter((method) => typeof engine?.[method] !== 'function')
    if (missing.length > 0) {
      log(`flow-core engine shape mismatch (missing: ${missing.join(', ')}); falling back to builtin`)
      return null
    }
    const engineInfo = {
      kind: 'flow-core',
      entry: file,
      sha256,
      evicted,
      importedAt: new Date().toISOString(),
    }
    // B2：把 flow-core 的公开 verifyJournal(entries) 挂到引擎实例上，供工具层读路径做 hash 链校验
    // （不改内核；flow-core 导出 verifyJournal 见 index.js）。
    const verifyJournal = typeof module.verifyJournal === 'function' ? module.verifyJournal : undefined
    // URE/T-U12a（P-7）：中心账本（lib/gate-center-store.js）绑定校验 B1/B2 与链 hash 所需内核件，
    // 与 verifyJournal 同处同写法挂载（hashJournalEntry / canonicalJson / deriveGateId / requestDigestOf /
    // digestOf / readJournal / journalFilePath / GENESIS_HASH——均为 flow-core index.js 公开导出；
    // 缺失项不挂，store 侧按缺件 E_USAGE fail-closed）。
    const kernelMount = {}
    for (const name of [
      'hashJournalEntry',
      'canonicalJson',
      'deriveGateId',
      'requestDigestOf',
      'digestOf',
      'readJournal',
      'journalFilePath',
    ]) {
      if (typeof module[name] === 'function') kernelMount[name] = module[name]
    }
    if (typeof module.GENESIS_HASH === 'string') kernelMount.GENESIS_HASH = module.GENESIS_HASH
    log(`engine: flow-core loaded from ${file} (sha256=${sha256.slice(0, 12)}…, evicted=${evicted})`)
    return {
      ...engine,
      kind: 'flow-core',
      engineInfo,
      ...(verifyJournal !== undefined ? { verifyJournal } : {}),
      ...kernelMount,
    }
  }
  return null
}

/**
 * 创建惰性引擎解析器（apply 是同步的；工具 execute 时才等待引擎就绪）。
 * @param {{
 *   executor: object,
 *   config: {engine?: 'auto'|'builtin'|'flow-core', nodeTimeoutMs?: number, maxNodes?: number, maxRunMs?: number, storageDir?: string},
 *   log?: (message: string) => void,
 *   hmr?: {evict?: Function},
 * }} options
 */
export function createEngineResolver({ executor, config = {}, log = () => {}, hmr }) {
  let ready
  return {
    /** @returns {Promise<object>} 引擎实例（builtin 或 flow-core 适配） */
    async get() {
      if (ready === undefined) {
        ready = (async () => {
          const mode = config.engine ?? 'auto'
          if (mode === 'builtin') {
            return { ...createBuiltinEngine({ executor, config, log }), engineInfo: { kind: 'builtin' } }
          }
          if (mode !== 'auto' && mode !== 'flow-core') {
            throw new Error(`E_CONFIG_INVALID: unknown engine mode "${mode}" (expected auto|builtin|flow-core)`)
          }
          const core = await tryLoadFlowCore({ executor, config, log, hmr })
          if (core !== null) return core
          if (mode === 'flow-core') {
            throw new Error('E_ENGINE_UNAVAILABLE: engine="flow-core" requested but flow-core is not loaded (missing or incompatible)')
          }
          return { ...createBuiltinEngine({ executor, config, log }), engineInfo: { kind: 'builtin' } }
        })()
      }
      return ready
    },
  }
}
