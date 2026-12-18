/**
 * 工作区存储根解析 + B1 路径围栏（插件层纯工具，ADR-011 / docs/04 §18-D7）。
 *
 * 零 DSH import、可离线单测；本文件**只做解析与围栏**（不写 run 内容、不读引擎状态），
 * 供 `lib/tools.js` 在每次工具调用前 fail-closed 校验：
 *
 *   1. `resolveStorageRoot({config, hostCwd})`：runCwd 只由宿主解析（`ctx.workingDirectory.get(session)`
 *      或工具执行上下文 `exec.cwd`）；**`flow_run.cwd` 不参与 root 计算**。
 *      优先级：config.storageDir（相对按 runCwd 解析）> env `DSH_FLOW_ENGINE_DIR` > `<runCwd>/.dsh-flow`；
 *      无 runCwd 且无显式配置 → `E_STORAGE_ROOT_UNAVAILABLE`（不隐式回落 profile 目录）。
 *   2. `resolveRunTarget({root, rootRealpath, runId})`：runId 白名单 + 大小写折叠冲突
 *      （`E_RUN_ID_CASE_CONFLICT`）+ `runs/` lstat/realpath 同根断言 + 目标 nearestExistingAncestor
 *      realpath 同根 + 已存在目标必须为常规文件（拒 symlink/junction/目录）→ `E_PATH_ESCAPE`。
 *   3. `resolveFlowPath(...)`：只读 flowPath 边界（允许根 + 大小上限 + 不得落在 storage 根内）。
 *
 * 根来源校验：拒 UNC/设备路径（除非 config.allowUnc===true）、拒 root==runCwd、
 * 拒 root 位于 DSH home/profile/sessions/storages 子树内（`E_STORAGE_ROOT_INVALID`）。
 * 四层断言违规一律不落盘、不读盘（由调用方在进入引擎前返回结构化错误）。
 */

import fs from 'node:fs'
import path from 'node:path'
import os from 'node:os'
import { createHash } from 'node:crypto'

/** 默认存储根目录名（ADR-011 常量）。 */
export const DEFAULT_STORAGE_DIRNAME = '.dsh-flow'

/** runId 白名单（工具层与内核层同一正则）。 */
export const RUN_ID_RE = /^[A-Za-z0-9._-]{1,64}$/

/** flowPath 缺省大小上限（4 MiB）。 */
export const DEFAULT_MAX_FLOW_PATH_BYTES = 4 * 1024 * 1024

/** run 数据文件后缀（大小写折叠冲突要覆盖全部后缀）。 */
const RUN_SUFFIXES = Object.freeze(['.adapter.json', '.state.json', '.jsonl', '.lock'])

/** 结构化错误形状（与工具层 errorResult 的 code/message 对齐）。 */
function failure(code, message, details = {}) {
  return { ok: false, error: { code, message, ...details } }
}

function isPlainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

/** 归一化绝对路径（不 realpath）。 */
function norm(target) {
  return path.resolve(target)
}

/** UNC / Windows 设备路径（`\\server`、`\\?\`、`\\.\`）。 */
export function isUncOrDevicePath(target) {
  if (typeof target !== 'string') return false
  const text = target.replace(/\//g, '\\')
  return text.startsWith('\\\\')
}

/** target 是否严格位于 base 内（不含 base 本身）。 */
export function isPathInside(baseDir, target) {
  const base = norm(baseDir)
  const resolved = norm(target)
  const relative = path.relative(base, resolved)
  return relative !== '' && relative !== '..' && !relative.startsWith(`..${path.sep}`) && !path.isAbsolute(relative)
}

/** target 是否位于 base 内或等于 base。 */
export function isPathInsideOrEqual(baseDir, target) {
  const base = norm(baseDir)
  const resolved = norm(target)
  if (base === resolved) return true
  return isPathInside(base, resolved)
}

/** lstat（缺失返回 null，其他错误抛出）。 */
export function lstatOrNull(target) {
  try {
    return fs.lstatSync(target)
  } catch (error) {
    if (/** @type {any} */ (error)?.code === 'ENOENT') return null
    throw error
  }
}

/**
 * 目标（可能尚不存在）的"有效 realpath"：对最近存在祖先做 realpath，再拼回不存在的后缀。
 * 用于首写前断言（目标不存在时无法直接 realpath）。
 */
export function realpathNearestExisting(target) {
  let current = norm(target)
  /** @type {string[]} */
  const suffix = []
  for (;;) {
    try {
      const real = fs.realpathSync(current)
      return suffix.length === 0 ? real : path.join(real, ...suffix.reverse())
    } catch (error) {
      const code = /** @type {any} */ (error)?.code
      if (code !== 'ENOENT') throw error
      const parent = path.dirname(current)
      if (parent === current) return current
      suffix.push(path.basename(current))
      current = parent
    }
  }
}

/** DSH home/profile 等不得作为写域根的保护目录（默认 `<home>/.dsh` + `DSH_PROFILE_DIR`/`DSH_HOME`）。 */
export function defaultProtectedRoots({ env = process.env, home = os.homedir() } = {}) {
  const roots = []
  if (typeof home === 'string' && home !== '') roots.push(path.join(home, '.dsh'))
  for (const key of ['DSH_PROFILE_DIR', 'DSH_HOME']) {
    const value = env?.[key]
    if (typeof value === 'string' && value.trim() !== '') roots.push(path.resolve(value))
  }
  return [...new Set(roots.filter((item) => item !== ''))]
}

/**
 * 解析本次调用的存储根（ADR-011 三优先级 + 根来源校验）。
 *
 * @param {{
 *   config?: any,
 *   hostCwd?: string | null,
 *   hostCwdSource?: string | null,
 *   env?: Record<string, string | undefined>,
 *   home?: string,
 *   protectedRoots?: string[],
 * }} [options]
 * @returns {{
 *   ok: true,
 *   root: string, rootRealpath: string, dirname: string,
 *   runCwd: string | null, runCwdSource: string | null, source: 'config' | 'env' | 'default',
 * } | { ok: false, error: { code: string, message: string, [key: string]: unknown } }}
 */
export function resolveStorageRoot(options = {}) {
  const config = isPlainObject(options.config) ? options.config : {}
  const env = options.env ?? process.env
  const home = typeof options.home === 'string' && options.home !== '' ? options.home : os.homedir()
  const allowUnc = config.allowUnc === true

  const runCwd =
    typeof options.hostCwd === 'string' && options.hostCwd.trim() !== '' ? path.resolve(options.hostCwd.trim()) : null
  const runCwdSource = runCwd === null ? null : typeof options.hostCwdSource === 'string' ? options.hostCwdSource : 'host'

  const explicit = typeof config.storageDir === 'string' && config.storageDir.trim() !== '' ? config.storageDir.trim() : null
  const envDir =
    typeof env.DSH_FLOW_ENGINE_DIR === 'string' && env.DSH_FLOW_ENGINE_DIR.trim() !== '' ? env.DSH_FLOW_ENGINE_DIR.trim() : null

  /** @type {'config' | 'env' | 'default'} */
  let source
  /** @type {string} */
  let rootText
  if (explicit !== null) {
    source = 'config'
    if (path.isAbsolute(explicit)) rootText = explicit
    else if (runCwd !== null) rootText = path.resolve(runCwd, explicit)
    else {
      return failure(
        'E_STORAGE_ROOT_UNAVAILABLE',
        `config.storageDir 是相对路径（${explicit}），但宿主未提供 runCwd（ctx.workingDirectory / exec.cwd 均不可用）`,
      )
    }
  } else if (envDir !== null) {
    source = 'env'
    rootText = envDir
  } else if (runCwd !== null) {
    source = 'default'
    rootText = path.join(runCwd, DEFAULT_STORAGE_DIRNAME)
  } else {
    return failure(
      'E_STORAGE_ROOT_UNAVAILABLE',
      'runCwd 不可用且未配置 storageDir / DSH_FLOW_ENGINE_DIR：拒绝隐式回落到 DSH profile 目录（ADR-011）',
    )
  }

  if (isUncOrDevicePath(rootText) && !allowUnc) {
    return failure('E_STORAGE_ROOT_INVALID', `storage 根不允许 UNC/设备路径（allowUnc=false）：${rootText}`)
  }

  const root = path.resolve(rootText)
  /** @type {string} */
  let rootRealpath
  try {
    rootRealpath = realpathNearestExisting(root)
  } catch (error) {
    return failure('E_STORAGE_ROOT_INVALID', `storage 根不可解析：${root}（${/** @type {Error} */ (error).message}）`)
  }
  if (isUncOrDevicePath(rootRealpath) && !allowUnc) {
    return failure('E_STORAGE_ROOT_INVALID', `storage 根 realpath 为 UNC/设备路径（allowUnc=false）：${rootRealpath}`)
  }

  // root == runCwd 非法（必须专用子目录，防散落）。
  if (runCwd !== null) {
    let runCwdRealpath
    try {
      runCwdRealpath = realpathNearestExisting(runCwd)
    } catch {
      runCwdRealpath = path.resolve(runCwd)
    }
    if (rootRealpath === runCwdRealpath) {
      return failure('E_STORAGE_ROOT_INVALID', `storage 根不能等于 runCwd（必须专用子目录）：${rootRealpath}`)
    }
  }

  // 拒绝 DSH home/profile/sessions/storages 内的写域根。
  const protectedRoots = Array.isArray(options.protectedRoots) ? options.protectedRoots : defaultProtectedRoots({ env, home })
  for (const protectedRoot of protectedRoots) {
    if (typeof protectedRoot !== 'string' || protectedRoot === '') continue
    let protectedReal
    try {
      protectedReal = realpathNearestExisting(protectedRoot)
    } catch {
      continue
    }
    if (isPathInsideOrEqual(protectedReal, rootRealpath)) {
      return failure(
        'E_STORAGE_ROOT_INVALID',
        `storage 根不得位于 DSH home/profile/sessions/storages 内：${rootRealpath}（保护目录 ${protectedReal}）`,
      )
    }
  }

  return {
    ok: true,
    root,
    rootRealpath,
    dirname: path.basename(root),
    runCwd,
    runCwdSource,
    source,
  }
}

/**
 * 断言并（可选）创建 `<root>/runs` 目录；返回其 realpath。
 * @param {{ root: string, rootRealpath?: string, create?: boolean }} options
 */
export function ensureRunsDir(options) {
  const root = norm(options.root)
  const runsDir = path.join(root, 'runs')
  const create = options.create === true

  // 先校验（或创建）根目录本身：root 已存在时必须是真实目录（否则后面任何 mkdir 都会写穿 junction）。
  let rootStat = lstatOrNull(root)
  if (rootStat === null) {
    if (create !== true) {
      // 读路径且根尚不存在：空根，合法（list/status 视为无 run），不创建任何目录。
      return { ok: true, exists: false, runsDir, runsDirReal: null, rootRealpath: null }
    }
    try {
      fs.mkdirSync(root, { recursive: true, mode: 0o700 })
    } catch (error) {
      return failure('E_PATH_ESCAPE', `无法创建 storage 根：${/** @type {Error} */ (error).message}`, { path: root })
    }
    rootStat = lstatOrNull(root)
    if (rootStat === null) return failure('E_PATH_ESCAPE', `storage 根创建后仍不可见：${root}`)
  }
  if (!rootStat.isDirectory() || rootStat.isSymbolicLink()) {
    return failure('E_PATH_ESCAPE', `storage 根必须是真实目录（拒 symlink/junction）：${root}`)
  }

  let runsStat = lstatOrNull(runsDir)
  if (runsStat === null) {
    if (create !== true) return { ok: true, exists: false, runsDir, runsDirReal: null, rootRealpath: null }
    try {
      fs.mkdirSync(runsDir, { mode: 0o700 })
    } catch (error) {
      return failure('E_PATH_ESCAPE', `无法创建 runs 目录：${/** @type {Error} */ (error).message}`, { path: runsDir })
    }
    runsStat = lstatOrNull(runsDir)
    if (runsStat === null) return failure('E_PATH_ESCAPE', `runs 目录创建后仍不可见：${runsDir}`)
  }
  if (!runsStat.isDirectory() || runsStat.isSymbolicLink()) {
    return failure('E_PATH_ESCAPE', `runs 必须是真实目录（拒 symlink/junction）：${runsDir}`)
  }

  let rootReal
  let runsDirReal
  try {
    rootReal = fs.realpathSync(root)
    runsDirReal = fs.realpathSync(runsDir)
  } catch (error) {
    return failure('E_PATH_ESCAPE', `realpath 失败：${/** @type {Error} */ (error).message}`, { path: runsDir })
  }
  if (!isPathInside(rootReal, runsDirReal)) {
    return failure('E_PATH_ESCAPE', `runs realpath 越出 storage 根：${runsDirReal}（root=${rootReal}）`)
  }
  return { ok: true, exists: true, runsDir, runsDirReal, rootRealpath: rootReal }
}

/**
 * 计算并校验一个 run 的全部数据文件目标（ADR-011 B1 四层断言）。
 *
 * @param {{ root: string, rootRealpath?: string, runId: string, create?: boolean }} options
 * @returns {{
 *   ok: true,
 *   runsDir: string, runsDirReal: string | null, journalFile: string, sidecarFile: string,
 *   lockFile: string, stateFile: string, journalExists: boolean,
 * } | { ok: false, error: { code: string, message: string, [key: string]: unknown } }}
 */
export function resolveRunTarget(options) {
  const runId = options?.runId
  if (typeof runId !== 'string' || !RUN_ID_RE.test(runId)) {
    return failure('E_INVALID_ARGUMENT', `invalid runId ${JSON.stringify(String(runId))}: must match ${RUN_ID_RE}`)
  }
  const root = norm(options.root)
  const runs = ensureRunsDir({ root, rootRealpath: options.rootRealpath, create: options.create === true })
  if (runs.ok !== true) return runs

  const journalFile = path.join(runs.runsDir, `${runId}.jsonl`)
  const sidecarFile = path.join(runs.runsDir, `${runId}.adapter.json`)
  const lockFile = path.join(runs.runsDir, `${runId}.lock`)
  const stateFile = path.join(runs.runsDir, `${runId}.state.json`)

  if (runs.exists !== true) {
    // 读路径且 runs/ 尚不存在：空根，合法（列表为空），不创建目录。
    return { ok: true, runsDir: runs.runsDir, runsDirReal: null, journalFile, sidecarFile, lockFile, stateFile, journalExists: false }
  }

  const rootRealpath = norm(runs.rootRealpath)
  const runsDirReal = runs.runsDirReal

  // 大小写折叠冲突（NTFS/APFS 大小写不敏感）：同名折叠但大小写不同的既有 run 一律拒。
  let names
  try {
    names = fs.readdirSync(runs.runsDir)
  } catch (error) {
    return failure('E_PATH_ESCAPE', `runs 目录不可读：${/** @type {Error} */ (error).message}`, { path: runs.runsDir })
  }
  for (const name of names) {
    const suffix = RUN_SUFFIXES.find((item) => name.endsWith(item))
    if (suffix === undefined) continue
    const existingId = name.slice(0, -suffix.length)
    if (existingId !== runId && existingId.toLowerCase() === runId.toLowerCase()) {
      return failure(
        'E_RUN_ID_CASE_CONFLICT',
        `runId 大小写折叠冲突：已存在 ${JSON.stringify(existingId)}，拒绝 ${JSON.stringify(runId)}（NTFS/APFS 大小写不敏感）`,
        { existingRunId: existingId, runId },
      )
    }
  }

  /** @type {{ journalFile: string, sidecarFile: string, lockFile: string, stateFile: string }} */
  const targets = { journalFile, sidecarFile, lockFile, stateFile }
  for (const [kind, target] of Object.entries(targets)) {
    // ① lexical 断言：目标必须在 runs/ 内（runId 白名单已挡穿越，防御纵深）。
    if (!isPathInside(runs.runsDir, target)) {
      return failure('E_PATH_ESCAPE', `${kind} 路径逃出 runs 目录（runId=${JSON.stringify(runId)}）：${target}`)
    }
    // ② nearestExistingAncestor realpath 必须在 storage 根内（封 junction/symlink 祖先逃逸）。
    let realTarget
    try {
      realTarget = realpathNearestExisting(target)
    } catch (error) {
      return failure('E_PATH_ESCAPE', `${kind} realpath 失败：${/** @type {Error} */ (error).message}`, { path: target })
    }
    if (!isPathInside(rootRealpath, realTarget)) {
      return failure('E_PATH_ESCAPE', `${kind} realpath 逃出 storage 根：${realTarget}（root=${rootRealpath}）`, { path: target })
    }
    // ③ 已存在目标必须是常规文件（拒 symlink/junction/目录）。
    const stat = lstatOrNull(target)
    if (stat !== null && (!stat.isFile() || stat.isSymbolicLink())) {
      return failure('E_PATH_ESCAPE', `${kind} 已存在但不是常规文件（拒 symlink/junction/目录）：${target}`, { path: target })
    }
  }

  return {
    ok: true,
    runsDir: runs.runsDir,
    runsDirReal,
    journalFile,
    sidecarFile,
    lockFile,
    stateFile,
    journalExists: lstatOrNull(journalFile) !== null,
  }
}

/**
 * 只读 flowPath 解析与边界校验（ADR-011 §7）：允许根 + 拒绝 UNC/设备路径 + 不得落在 storage 根内 + 大小上限。
 *
 * @param {{
 *   flowPath: string, runCwd: string | null, storageRootReal?: string | null,
 *   flowPathRoots?: string[], maxBytes?: number, allowUnc?: boolean,
 * }} options
 * @returns {{ ok: true, file: string, realPath: string, sizeBytes: number, sha256: string } |
 *   { ok: false, error: { code: string, message: string, [key: string]: unknown } }}
 */
export function resolveFlowPath(options = {}) {
  const raw = options.flowPath
  if (typeof raw !== 'string' || raw.trim() === '') {
    return failure('E_FLOW_PATH_INVALID', 'flowPath 必须是非空字符串路径')
  }
  const allowUnc = options.allowUnc === true
  if (isUncOrDevicePath(raw) && !allowUnc) {
    return failure('E_FLOW_PATH_INVALID', `flowPath 不允许 UNC/设备路径（allowUnc=false）：${raw}`)
  }
  if (!path.isAbsolute(raw) && (typeof options.runCwd !== 'string' || options.runCwd === '')) {
    return failure('E_FLOW_PATH_INVALID', `flowPath 是相对路径（${raw}）但 runCwd 不可用，无法定位`)
  }
  const file = path.isAbsolute(raw) ? path.resolve(raw) : path.resolve(options.runCwd, raw)

  let realPath
  let sizeBytes
  try {
    realPath = fs.realpathSync(file)
    const stat = fs.lstatSync(realPath)
    if (!stat.isFile() || stat.isSymbolicLink()) {
      return failure('E_FLOW_PATH_INVALID', `flowPath 必须指向常规文件（拒 symlink/junction/目录）：${file}`)
    }
    sizeBytes = stat.size
  } catch (error) {
    return failure('E_FLOW_PATH_INVALID', `flowPath 不可用：${file}（${/** @type {Error} */ (error).message}）`)
  }

  const maxBytes =
    typeof options.maxBytes === 'number' && Number.isFinite(options.maxBytes) && options.maxBytes > 0
      ? Math.trunc(options.maxBytes)
      : DEFAULT_MAX_FLOW_PATH_BYTES
  if (sizeBytes > maxBytes) {
    return failure('E_FLOW_PATH_INVALID', `flowPath 超过大小上限 maxFlowPathBytes=${maxBytes}：${file}（${sizeBytes} bytes）`)
  }

  const storageRootReal = typeof options.storageRootReal === 'string' ? options.storageRootReal : null
  if (storageRootReal !== null && isPathInsideOrEqual(storageRootReal, realPath)) {
    return failure('E_FLOW_PATH_INVALID', `flowPath 不得指向 storage 根内的文件：${realPath}`)
  }

  const roots = Array.isArray(options.flowPathRoots) && options.flowPathRoots.length > 0
    ? options.flowPathRoots
    : options.runCwd
      ? [options.runCwd]
      : []
  if (roots.length > 0) {
    let allowed = false
    for (const rootText of roots) {
      if (typeof rootText !== 'string' || rootText === '') continue
      const rootReal = realpathNearestExisting(path.resolve(rootText))
      if (isPathInsideOrEqual(rootReal, realPath)) {
        allowed = true
        break
      }
    }
    if (!allowed) {
      return failure('E_FLOW_PATH_INVALID', `flowPath 不在允许根内（flowPathRoots / runCwd）：${realPath}`)
    }
  }

  let sha256
  try {
    sha256 = createHash('sha256').update(fs.readFileSync(realPath)).digest('hex')
  } catch (error) {
    return failure('E_FLOW_PATH_INVALID', `flowPath 读取失败：${/** @type {Error} */ (error).message}`)
  }
  return { ok: true, file, realPath, sizeBytes, sha256 }
}
