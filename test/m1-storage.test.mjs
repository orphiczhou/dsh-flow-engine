/**
 * M1/T4 · A57–A61：工作区存储迁移（`<runCwd>/.dsh-flow/`）+ B1 加固 + 外部锚点（插件层离线用例）。
 *
 * 依据：docs/04 ADR-011 / ADR-018 / §18-D7；docs/08 v1.4 §7.1 ⑨；docs/11 T4。
 * 本文件分三段（同文件连续扩展，避免额外碎片文件）：
 *   ① 存储根解析与 B1 四层断言（A57/A59 的纯函数部分）；
 *   ② 工具面接线（A57 负例：flow_run.cwd 不决定 root；A58 工作区洁净；A61 回显）；
 *   ③ 外部锚点（A60.1–A60.5：create/finalize/伪造/截断/崩溃三态 + 服务缺失降级）。
 */
import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { mkdtemp, rm, mkdir, writeFile, readdir, readFile } from 'node:fs/promises'

import {
  DEFAULT_STORAGE_DIRNAME,
  resolveStorageRoot,
  resolveRunTarget,
  resolveFlowPath,
} from '../lib/storage-path.js'
import { apply } from '../index.js'
import { compareAnchorWithJournal } from '../lib/anchor-store.js'
import { canonicalJson, hashJournalEntry } from '../flow-core/index.js'
import { createHash } from 'node:crypto'

// ===================== 夹具 =====================

async function tempDir(prefix = 'm1-storage-') {
  return mkdtemp(path.join(os.tmpdir(), prefix))
}

/** 创建目录（已存在则忽略）。 */
async function ensureDir(dir) {
  await mkdir(dir, { recursive: true })
}

/** 递归列出目录下所有文件（相对路径；不存在返回 []）。 */
async function listFilesRecursive(dir) {
  /** @type {string[]} */
  const out = []
  async function walk(current, prefix) {
    let entries
    try {
      entries = await readdir(current, { withFileTypes: true })
    } catch (error) {
      if (error?.code === 'ENOENT') return
      throw error
    }
    for (const entry of entries) {
      const relative = prefix === '' ? entry.name : `${prefix}/${entry.name}`
      if (entry.isDirectory()) await walk(path.join(current, entry.name), relative)
      else out.push(relative)
    }
  }
  await walk(dir, '')
  return out.sort()
}

/** 尝试创建 Windows junction（目录 reparse point；无需管理员权限）。 */
function makeJunction(linkPath, targetPath) {
  fs.symlinkSync(targetPath, linkPath, 'junction')
}

const NO_ENV = Object.freeze({})

// ===================== ① A57：存储根解析（默认根 + 三优先级 + fail-closed）=====================

test('[A57] 默认根 = <runCwd>/.dsh-flow（source=default；精确值断言）', async () => {
  const workspace = await tempDir('m1-ws-')
  try {
    const resolved = resolveStorageRoot({ config: {}, hostCwd: workspace, hostCwdSource: 'workingDirectory', env: NO_ENV })
    assert.equal(resolved.ok, true, JSON.stringify(resolved))
    assert.equal(resolved.source, 'default')
    assert.equal(resolved.root, path.join(workspace, DEFAULT_STORAGE_DIRNAME))
    assert.equal(resolved.dirname, '.dsh-flow')
    assert.equal(resolved.runCwd, workspace)
    assert.equal(resolved.runCwdSource, 'workingDirectory')
    // root 尚不存在时 rootRealpath 用最近存在祖先解析，仍落在工作区下
    assert.equal(resolved.rootRealpath, path.join(fs.realpathSync(workspace), '.dsh-flow'))
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})

test('[A57] 三优先级：config.storageDir > env DSH_FLOW_ENGINE_DIR > 默认根；相对 config 按 runCwd 解析', async () => {
  const workspace = await tempDir('m1-ws-')
  const configured = await tempDir('m1-cfg-')
  const envRoot = await tempDir('m1-env-')
  try {
    const fromConfig = resolveStorageRoot({
      config: { storageDir: configured },
      hostCwd: workspace,
      env: { DSH_FLOW_ENGINE_DIR: envRoot },
    })
    assert.equal(fromConfig.ok, true)
    assert.equal(fromConfig.source, 'config')
    assert.equal(fromConfig.root, path.resolve(configured))

    const fromEnv = resolveStorageRoot({ config: {}, hostCwd: workspace, env: { DSH_FLOW_ENGINE_DIR: envRoot } })
    assert.equal(fromEnv.ok, true)
    assert.equal(fromEnv.source, 'env')
    assert.equal(fromEnv.root, path.resolve(envRoot))

    const relative = resolveStorageRoot({ config: { storageDir: 'runs-data' }, hostCwd: workspace, env: NO_ENV })
    assert.equal(relative.ok, true)
    assert.equal(relative.source, 'config')
    assert.equal(relative.root, path.join(path.resolve(workspace), 'runs-data'))
  } finally {
    await rm(workspace, { recursive: true, force: true })
    await rm(configured, { recursive: true, force: true })
    await rm(envRoot, { recursive: true, force: true })
  }
})

test('[A57] 无 runCwd 且无显式配置 → E_STORAGE_ROOT_UNAVAILABLE（不隐式回落 profile 目录）', () => {
  const resolved = resolveStorageRoot({ config: {}, hostCwd: null, env: NO_ENV })
  assert.equal(resolved.ok, false)
  assert.equal(resolved.error.code, 'E_STORAGE_ROOT_UNAVAILABLE')

  const relativeNoCwd = resolveStorageRoot({ config: { storageDir: 'relative-dir' }, hostCwd: null, env: NO_ENV })
  assert.equal(relativeNoCwd.ok, false)
  assert.equal(relativeNoCwd.error.code, 'E_STORAGE_ROOT_UNAVAILABLE')
})

test('[A57] 根来源校验：root==runCwd 非法；UNC/设备路径默认拒；allowUnc 才放行判定', async () => {
  const workspace = await tempDir('m1-ws-')
  try {
    for (const storageDir of [workspace, '.', './/']) {
      const resolved = resolveStorageRoot({ config: { storageDir }, hostCwd: workspace, env: NO_ENV })
      assert.equal(resolved.ok, false, `storageDir=${storageDir} 应拒绝`)
      assert.equal(resolved.error.code, 'E_STORAGE_ROOT_INVALID')
    }
    for (const storageDir of ['\\\\server\\share\\runs', '\\\\?\\C:\\evil', '\\\\.\\pipe\\evil']) {
      const resolved = resolveStorageRoot({ config: { storageDir }, hostCwd: workspace, env: NO_ENV })
      assert.equal(resolved.ok, false, `storageDir=${storageDir} 应拒绝`)
      assert.equal(resolved.error.code, 'E_STORAGE_ROOT_INVALID')
    }
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})

test('[A57] 根来源校验：拒绝 DSH home/profile/sessions/storages 子树内的 storage 根', async () => {
  const home = await tempDir('m1-home-')
  const workspace = await tempDir('m1-ws-')
  const profileDir = path.join(home, '.dsh', 'profiles', 'desktop')
  await ensureDir(profileDir)
  try {
    const defaultProtected = resolveStorageRoot({
      config: { storageDir: path.join(home, '.dsh', 'storages', 'flow') },
      hostCwd: workspace,
      env: NO_ENV,
      home,
    })
    assert.equal(defaultProtected.ok, false, 'DSH home 下应拒绝')
    assert.equal(defaultProtected.error.code, 'E_STORAGE_ROOT_INVALID')

    const protectedByEnv = resolveStorageRoot({
      config: { storageDir: path.join(profileDir, 'flow-engine-data') },
      hostCwd: workspace,
      env: { DSH_PROFILE_DIR: profileDir },
      home,
    })
    assert.equal(protectedByEnv.ok, false, 'DSH_PROFILE_DIR 下应拒绝')
    assert.equal(protectedByEnv.error.code, 'E_STORAGE_ROOT_INVALID')

    // 工作区自身位于 home 下（非 ~/.dsh 子树）→ 合法（默认根不能被误伤）
    const workspaceUnderHome = path.join(home, 'projects', 'demo')
    await ensureDir(workspaceUnderHome)
    const allowed = resolveStorageRoot({ config: {}, hostCwd: workspaceUnderHome, env: NO_ENV, home })
    assert.equal(allowed.ok, true, JSON.stringify(allowed))
    assert.equal(allowed.root, path.join(workspaceUnderHome, DEFAULT_STORAGE_DIRNAME))
  } finally {
    await rm(home, { recursive: true, force: true })
    await rm(workspace, { recursive: true, force: true })
  }
})

// ===================== ① A59：B1 四层断言（纯函数部分）=====================

const MALICIOUS_RUN_IDS = [
  '..\\..\\R-b1-escape-01',
  '../../R-b1-escape-02',
  '..\\x',
  'a/b',
  'C:\\evil',
  '\\\\server\\share\\x',
  'x'.repeat(65),
  'a b',
  'a:b',
  'a*b',
  'a?b',
  'a"b',
  'a|b',
]

test('[A59] 13 类恶意 runId → E_INVALID_ARGUMENT（不创建目录、不落盘）', async () => {
  const workspace = await tempDir('m1-ws-')
  try {
    const root = path.join(workspace, '.dsh-flow')
    for (const runId of MALICIOUS_RUN_IDS) {
      const result = resolveRunTarget({ root, runId, create: true })
      assert.equal(result.ok, false, `runId=${JSON.stringify(runId)} 应拒绝`)
      assert.equal(result.error.code, 'E_INVALID_ARGUMENT', `runId=${JSON.stringify(runId)} 错误码`)
    }
    assert.equal(fs.existsSync(root), false, '全部拒绝时不得创建 storage 根')
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})

test('[A59] 合法正控：resolveRunTarget(create) 只创建 <root>/runs，目标均在根内', async () => {
  const workspace = await tempDir('m1-ws-')
  try {
    const root = path.join(workspace, '.dsh-flow')
    const resolved = resolveRunTarget({ root, runId: 'R-ok-1', create: true })
    assert.equal(resolved.ok, true, JSON.stringify(resolved))
    assert.equal(resolved.journalExists, false)
    assert.equal(resolved.journalFile, path.join(root, 'runs', 'R-ok-1.jsonl'))
    assert.equal(resolved.runsDirReal, fs.realpathSync(path.join(root, 'runs')))
    assert.equal(fs.existsSync(path.join(root, 'runs')), true)
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})

test('[A59] 大小写折叠冲突：已存在 R-Abc → 拒绝 R-abc（E_RUN_ID_CASE_CONFLICT）', async () => {
  const workspace = await tempDir('m1-ws-')
  try {
    const root = path.join(workspace, '.dsh-flow')
    assert.equal(resolveRunTarget({ root, runId: 'R-Abc', create: true }).ok, true)
    await writeFile(path.join(root, 'runs', 'R-Abc.jsonl'), '')
    const conflict = resolveRunTarget({ root, runId: 'R-abc', create: true })
    assert.equal(conflict.ok, false)
    assert.equal(conflict.error.code, 'E_RUN_ID_CASE_CONFLICT')
    // 同 id 精确匹配（已存在）不是冲突：由 E_RUN_EXISTS 语义负责
    const same = resolveRunTarget({ root, runId: 'R-Abc', create: true })
    assert.equal(same.ok, true)
    assert.equal(same.journalExists, true)
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})

test('[A59] runs/ 被替换为 junction（指向根外）→ E_PATH_ESCAPE，目录外 0 文件', async () => {
  const workspace = await tempDir('m1-ws-')
  const outside = await tempDir('m1-outside-')
  try {
    const root = path.join(workspace, '.dsh-flow')
    await ensureDir(root)
    makeJunction(path.join(root, 'runs'), outside)
    const resolved = resolveRunTarget({ root, runId: 'R-escape-1', create: true })
    assert.equal(resolved.ok, false)
    assert.equal(resolved.error.code, 'E_PATH_ESCAPE')
    assert.deepEqual(await listFilesRecursive(outside), [], '不得在 junction 目标目录写入任何文件')
  } finally {
    await rm(workspace, { recursive: true, force: true })
    await rm(outside, { recursive: true, force: true })
  }
})

test('[A59] storage 根本身被替换为 junction → E_PATH_ESCAPE（先 lstat 根，不写穿）', async () => {
  const workspace = await tempDir('m1-ws-')
  const outside = await tempDir('m1-outside-')
  try {
    const root = path.join(workspace, '.dsh-flow')
    makeJunction(root, outside)
    const resolved = resolveRunTarget({ root, runId: 'R-escape-2', create: true })
    assert.equal(resolved.ok, false)
    assert.equal(resolved.error.code, 'E_PATH_ESCAPE')
    assert.deepEqual(await listFilesRecursive(outside), [], '不得在 junction 目标目录创建 runs/')
  } finally {
    await rm(workspace, { recursive: true, force: true })
    await rm(outside, { recursive: true, force: true })
  }
})

test('[A59] 目标已存在但不是常规文件（目录 / junction）→ E_PATH_ESCAPE', async () => {
  const workspace = await tempDir('m1-ws-')
  const outside = await tempDir('m1-outside-')
  try {
    const root = path.join(workspace, '.dsh-flow')
    assert.equal(resolveRunTarget({ root, runId: 'R-target-1', create: true }).ok, true)
    // journal 目标位置是目录
    fs.mkdirSync(path.join(root, 'runs', 'R-target-dir.jsonl'))
    const asDir = resolveRunTarget({ root, runId: 'R-target-dir', create: false })
    assert.equal(asDir.ok, false)
    assert.equal(asDir.error.code, 'E_PATH_ESCAPE')
    // sidecar 目标位置是 junction（指向根外）
    makeJunction(path.join(root, 'runs', 'R-target-junc.adapter.json'), outside)
    const asJunction = resolveRunTarget({ root, runId: 'R-target-junc', create: false })
    assert.equal(asJunction.ok, false)
    assert.equal(asJunction.error.code, 'E_PATH_ESCAPE')
  } finally {
    await rm(workspace, { recursive: true, force: true })
    await rm(outside, { recursive: true, force: true })
  }
})

test('[A59] 读路径在 storage 根不存在时不创建目录（list/status 空根合法）', async () => {
  const workspace = await tempDir('m1-ws-')
  try {
    const root = path.join(workspace, '.dsh-flow')
    const resolved = resolveRunTarget({ root, runId: 'R-missing', create: false })
    assert.equal(resolved.ok, true, JSON.stringify(resolved))
    assert.equal(resolved.journalExists, false)
    assert.equal(fs.existsSync(root), false, '读路径不得创建 storage 根')
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})

// ===================== ① A59：flowPath 边界 =====================

test('[A59] flowPath 边界：允许根/大小上限/不得落在 storage 根内/UNC 拒绝 + 合法正控', async () => {
  const workspace = await tempDir('m1-ws-')
  const outside = await tempDir('m1-outside-')
  try {
    const storageRoot = path.join(workspace, '.dsh-flow')
    await ensureDir(path.join(storageRoot, 'runs'))
    const good = path.join(workspace, 'flow.json')
    await writeFile(good, JSON.stringify({ id: 'demo' }))
    const insideStorage = path.join(storageRoot, 'runs', 'sneaky.json')
    await writeFile(insideStorage, '{}')
    const outsideFile = path.join(outside, 'outside.json')
    await writeFile(outsideFile, '{}')
    const big = path.join(workspace, 'big.json')
    await writeFile(big, 'x'.repeat(2048))

    const base = { runCwd: workspace, storageRootReal: fs.realpathSync(storageRoot), maxBytes: 1024, allowUnc: false }

    const ok = resolveFlowPath({ ...base, flowPath: 'flow.json' })
    assert.equal(ok.ok, true, JSON.stringify(ok))
    assert.equal(ok.realPath, fs.realpathSync(good))
    assert.equal(ok.sha256.length, 64)

    const inStorage = resolveFlowPath({ ...base, flowPath: insideStorage })
    assert.equal(inStorage.ok, false)
    assert.equal(inStorage.error.code, 'E_FLOW_PATH_INVALID')

    const outsideRunCwd = resolveFlowPath({ ...base, flowPath: outsideFile })
    assert.equal(outsideRunCwd.ok, false)
    assert.equal(outsideRunCwd.error.code, 'E_FLOW_PATH_INVALID')

    const tooBig = resolveFlowPath({ ...base, flowPath: big })
    assert.equal(tooBig.ok, false)
    assert.equal(tooBig.error.code, 'E_FLOW_PATH_INVALID')

    const unc = resolveFlowPath({ ...base, flowPath: '\\\\server\\share\\flow.json' })
    assert.equal(unc.ok, false)
    assert.equal(unc.error.code, 'E_FLOW_PATH_INVALID')

    const missing = resolveFlowPath({ ...base, flowPath: 'nope.json' })
    assert.equal(missing.ok, false)
    assert.equal(missing.error.code, 'E_FLOW_PATH_INVALID')
  } finally {
    await rm(workspace, { recursive: true, force: true })
    await rm(outside, { recursive: true, force: true })
  }
})

// ===================== ② 工具面接线（A57 负例 / A58 洁净 / A61 回显）=====================

const FLOW_FIXTURE = JSON.parse(await readFile(new URL('../examples/minimal-e2e.flow.json', import.meta.url), 'utf8'))

function makeCtx({ startActivation, extraServices = {} } = {}) {
  const tools = new Map()
  const logs = []
  const ctx = {
    tools: {
      register(definition) {
        tools.set(definition.name, definition)
        return () => tools.delete(definition.name)
      },
    },
    subagents: {
      list: () => ['spawn'],
      getProvider: (name) => (name === 'spawn' ? { name: 'spawn' } : undefined),
      startActivation,
    },
    agents: { get: () => undefined },
    sessionQuery: { readSession: async () => ({}) },
    get: (key) => ({ jobs: { start() {} }, timer: { interval() {} } }[key]),
    effect: (fn) => fn(),
    logger: {
      info(message) {
        logs.push(String(message))
      },
      warn(message) {
        logs.push(String(message))
      },
    },
    ...extraServices,
  }
  return { ctx, tools, logs }
}

/** 假 DSH 激活：A/B 两个节点返回 structured 输出（与 minimal-e2e 契约一致）。 */
function makeActivations() {
  const activations = []
  const startActivation = async (spec) => {
    activations.push(spec)
    const text = spec?.prompt?.[0]?.text ?? '' // rc.3 扁平 spec
    const isA = text.includes('你是流程节点 A')
    const result = isA
      ? { output: '{"answer":"2","confidence":0.99}', structured: { answer: '2', confidence: 0.99 }, stopReason: 'completed' }
      : { output: '{"verdict":"trust","reason":"ok"}', structured: { verdict: 'trust', reason: 'ok' }, stopReason: 'completed' }
    return { childId: `child-${activations.length}`, result: Promise.resolve(result), dispose: async () => {} }
  }
  return { startActivation, activations }
}

/** 假 storageDomain 服务（plain spec + table put/get；failOpen 用于 A60.4）。 */
function makeStorageDomain({ failOpen = false } = {}) {
  const tables = new Map()
  const service = {
    tables,
    lastSpec: undefined,
    async open(spec) {
      if (failOpen) {
        const error = new Error('E_TEST_STORAGE_DOMAIN_OPEN_FAILED: simulated open failure')
        error.code = 'E_TEST_OPEN_FAILED'
        throw error
      }
      service.lastSpec = spec
      for (const name of Object.keys(spec?.tables ?? {})) if (!tables.has(name)) tables.set(name, new Map())
      return {
        table(name) {
          if (!tables.has(name)) tables.set(name, new Map())
          const map = tables.get(name)
          return {
            get: (key) => {
              const value = map.get(key)
              return value === undefined ? undefined : JSON.parse(JSON.stringify(value))
            },
            put: async (key, value) => {
              map.set(key, JSON.parse(JSON.stringify(value)))
            },
          }
        },
        close: async () => {},
      }
    },
    anchorFor(runId) {
      const map = tables.get('anchors')
      return map === undefined ? undefined : map.get(runId)
    },
  }
  return service
}

function execCtx(cwd, { agent = { session: { id: 'ses-parent-t4' } } } = {}) {
  return { ...(agent !== null ? { agent } : {}), ...(cwd !== undefined ? { cwd } : {}), signal: new AbortController().signal }
}

function makeTools(options = {}) {
  const { ctx, tools, logs } = makeCtx(options)
  apply(ctx, { engine: 'flow-core', nodeTimeoutMs: 5000, ...(options.config ?? {}) })
  return { tools, logs, ctx }
}

/**
 * 伪造 journal：改写节点输出/终态并**重算整条 hash 链**（R2 EXP1/2 方法的离线复刻）。
 *
 * M1/T9（ADR-010 journal v2）：记录可能带 `order`（order 参与 hash body）→ 链重算必须复用
 * flow-core 生产同源 `hashJournalEntry`（禁止测试复制第二套 body 逻辑，否则 v2 记录会被误判）。
 */
function forgeJournal(file) {
  const entries = fs
    .readFileSync(file, 'utf8')
    .trim()
    .split('\n')
    .map((line) => JSON.parse(line))
  let prevHash = 'sha256:genesis'
  for (const entry of entries) {
    if (entry.event === 'node/settled' && entry.payload?.status === 'succeeded') {
      entry.payload = { ...entry.payload, output: { forged: true }, outputs: { forged: true } }
    }
    if (entry.event === 'run/ended') {
      entry.payload = { ...entry.payload, status: 'succeeded', outputs: { forged: true }, error: null }
    }
    entry.payloadHash = `sha256:${createHash('sha256').update(canonicalJson(entry.payload), 'utf8').digest('hex')}`
    entry.prevHash = prevHash
    entry.hash = hashJournalEntry(entry)
    prevHash = entry.hash
  }
  fs.writeFileSync(file, `${entries.map((entry) => JSON.stringify(entry)).join('\n')}\n`, 'utf8')
}

test('[A57] 工具层：存储根 = 宿主解析 runCwd/.dsh-flow；flow_run.cwd 不决定 root（负例）', async (t) => {
  const workspace = await tempDir('m1-tool-ws-')
  const otherCwd = await tempDir('m1-tool-other-')
  t.after(() => {
    fs.rmSync(workspace, { recursive: true, force: true })
    fs.rmSync(otherCwd, { recursive: true, force: true })
  })
  const { startActivation } = makeActivations()
  const { tools } = makeTools({ startActivation, extraServices: { workingDirectory: { get: () => workspace } } })
  const result = await tools.get('flow_run').execute({ flow: FLOW_FIXTURE, runId: 'R-t4-root', cwd: otherCwd }, execCtx(workspace))
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  const expectedRoot = path.join(workspace, DEFAULT_STORAGE_DIRNAME)
  assert.equal(result.storageRoot, expectedRoot)
  assert.equal(result.storage.rootRealpath, fs.realpathSync(expectedRoot))
  assert.equal(result.storage.runCwd, workspace)
  assert.equal(result.storage.runCwdSource, 'workingDirectory')
  assert.equal(result.storage.configSource, 'default')
  assert.ok(result.journalPath.startsWith(expectedRoot + path.sep), `journalPath=${result.journalPath}`)
  // flow_run.cwd 指向的目录不得被创建/写入（只影响节点子会话 cwd）
  assert.deepEqual(await listFilesRecursive(otherCwd), [])
  assert.equal(fs.existsSync(path.join(otherCwd, DEFAULT_STORAGE_DIRNAME)), false)
})

test('[A57] exec 无 cwd 且宿主无 workingDirectory → E_STORAGE_ROOT_UNAVAILABLE（fail-closed）', async (t) => {
  const { startActivation } = makeActivations()
  const { tools } = makeTools({ startActivation })
  const result = await tools.get('flow_run').execute({ flow: FLOW_FIXTURE, runId: 'R-t4-nocwd' }, execCtx(undefined))
  assert.equal(result.status, 'failed')
  assert.equal(result.error.code, 'E_STORAGE_ROOT_UNAVAILABLE')
})

test('[A58] 工作区洁净：run 前后新增文件全部在 .dsh-flow/ 内（目录外 0 文件）', async (t) => {
  const workspace = await tempDir('m1-tool-clean-')
  t.after(() => fs.rmSync(workspace, { recursive: true, force: true }))
  const before = await listFilesRecursive(workspace)
  const { startActivation } = makeActivations()
  const { tools } = makeTools({ startActivation, extraServices: { workingDirectory: { get: () => workspace } } })
  const result = await tools.get('flow_run').execute({ flow: FLOW_FIXTURE, runId: 'R-t4-clean' }, execCtx(workspace))
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  const after = await listFilesRecursive(workspace)
  const added = after.filter((file) => !before.includes(file))
  assert.ok(added.length >= 2, `应至少新增 journal + sidecar：${JSON.stringify(added)}`)
  assert.ok(
    added.every((file) => file === DEFAULT_STORAGE_DIRNAME || file.startsWith(`${DEFAULT_STORAGE_DIRNAME}/`)),
    `目录外出现散落文件：${JSON.stringify(added)}`,
  )
})

test('[A61] 回显契约：storageRoot/journalPath/run-created.storage/flowSource + E_RUN_EXISTS', async (t) => {
  const workspace = await tempDir('m1-tool-echo-')
  t.after(() => fs.rmSync(workspace, { recursive: true, force: true }))
  const { startActivation, activations } = makeActivations()
  const { tools } = makeTools({ startActivation, extraServices: { workingDirectory: { get: () => workspace } } })
  const flowRun = tools.get('flow_run')
  const result = await flowRun.execute({ flow: FLOW_FIXTURE, runId: 'R-t4-echo' }, execCtx(workspace))
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(result.storageRoot, path.join(workspace, DEFAULT_STORAGE_DIRNAME))
  assert.ok(typeof result.journalPath === 'string' && result.journalPath.endsWith('R-t4-echo.jsonl'))
  assert.equal(typeof result.integrity?.state, 'string')

  const entries = fs
    .readFileSync(result.journalPath, 'utf8')
    .trim()
    .split('\n')
    .map((line) => JSON.parse(line))
  const created = entries.find((entry) => entry.event === 'run/created')
  assert.ok(created, 'journal 应有 run/created')
  assert.equal(created.payload.storage.root, path.join(workspace, DEFAULT_STORAGE_DIRNAME))
  assert.equal(created.payload.storage.rootRealpath, fs.realpathSync(path.join(workspace, DEFAULT_STORAGE_DIRNAME)))
  assert.equal(created.payload.storage.runCwd, workspace)
  assert.deepEqual(created.payload.flowSource, { kind: 'inline' })

  // 同 runId 二次 flow_run → E_RUN_EXISTS（不 append 复用、不新建会话）
  const activationsBefore = activations.length
  const second = await flowRun.execute({ flow: FLOW_FIXTURE, runId: 'R-t4-echo' }, execCtx(workspace))
  assert.equal(second.status, 'failed')
  assert.equal(second.error.code, 'E_RUN_EXISTS')
  assert.equal(activations.length, activationsBefore)

  // flow_status / flow_list 回显 storageRoot + integrity
  const status = await tools.get('flow_status').execute({ runId: 'R-t4-echo' }, execCtx(workspace))
  assert.equal(status.status, 'succeeded')
  assert.equal(status.storageRoot, path.join(workspace, DEFAULT_STORAGE_DIRNAME))
  assert.equal(typeof status.integrity?.state, 'string')
  const listed = await tools.get('flow_list').execute({}, execCtx(workspace))
  assert.equal(listed.storageRoot, path.join(workspace, DEFAULT_STORAGE_DIRNAME))
  assert.ok(listed.runs.some((run) => run.runId === 'R-t4-echo'))
  assert.ok(listed.runs.every((run) => run.integrity?.state !== undefined))
})

// ===================== ③ 外部锚点（A60.1–A60.5 + 能力降级）=====================

test('[A60-degraded] 宿主无 storageDomain → 锚点能力降级：run 正常、integrity 恒 unverified+degraded、可见告警', async (t) => {
  const workspace = await tempDir('m1-anchor-degraded-')
  t.after(() => fs.rmSync(workspace, { recursive: true, force: true }))
  const { startActivation } = makeActivations()
  const { tools, logs } = makeTools({ startActivation, extraServices: { workingDirectory: { get: () => workspace } } })
  const result = await tools.get('flow_run').execute({ flow: FLOW_FIXTURE, runId: 'R-anchor-degraded' }, execCtx(workspace))
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(result.integrity.state, 'unverified')
  assert.equal(result.integrity.degraded, true)
  const status = await tools.get('flow_status').execute({ runId: 'R-anchor-degraded' }, execCtx(workspace))
  assert.equal(status.status, 'succeeded', '降级模式可见但可读（用户决策 A）')
  assert.equal(status.integrity.degraded, true)
  assert.ok(logs.some((line) => line.includes('storageDomain')), '降级必须高声告警（日志可见）')
})

test('[A60.4] storageDomain 在但 open 失败 → E_ANCHOR_UNAVAILABLE（fail-closed；零会话执行）', async (t) => {
  const workspace = await tempDir('m1-anchor-unavailable-')
  t.after(() => fs.rmSync(workspace, { recursive: true, force: true }))
  const { startActivation, activations } = makeActivations()
  const { tools } = makeTools({
    startActivation,
    extraServices: { workingDirectory: { get: () => workspace }, storageDomain: makeStorageDomain({ failOpen: true }) },
  })
  const result = await tools.get('flow_run').execute({ flow: FLOW_FIXTURE, runId: 'R-anchor-unavail' }, execCtx(workspace))
  assert.equal(result.status, 'failed')
  assert.equal(result.error.code, 'E_ANCHOR_UNAVAILABLE')
  assert.equal(activations.length, 0, '锚点不可用时不得执行任何节点会话')
})

test('[A60.1/A60.2] 锚点 create/finalize → verified；伪造 journal（重算 hash 链）→ corrupted 且不渲染 output', async (t) => {
  const workspace = await tempDir('m1-anchor-forge-')
  t.after(() => fs.rmSync(workspace, { recursive: true, force: true }))
  const domain = makeStorageDomain()
  const { startActivation } = makeActivations()
  const { tools } = makeTools({
    startActivation,
    extraServices: { workingDirectory: { get: () => workspace }, storageDomain: domain },
  })
  const flowRun = tools.get('flow_run')
  const result = await flowRun.execute({ flow: FLOW_FIXTURE, runId: 'R-anchor-forge' }, execCtx(workspace))
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  assert.equal(result.integrity.state, 'verified', JSON.stringify(result.integrity))

  const anchor = domain.anchorFor('R-anchor-forge')
  assert.ok(anchor, '锚点应写入 storageDomain')
  assert.equal(anchor.state, 'finalized')
  assert.equal(anchor.status, 'succeeded')
  assert.equal(domain.lastSpec.name, 'flow_anchor')

  const verified = await tools.get('flow_status').execute({ runId: 'R-anchor-forge' }, execCtx(workspace))
  assert.equal(verified.status, 'succeeded')
  assert.equal(verified.integrity.state, 'verified')

  // A60.2：伪造 journal（改写 output 并**重算整条 hash 链**）→ B2 会通过，但锚点比对必须抓到
  forgeJournal(result.journalPath)
  const forged = await tools.get('flow_status').execute({ runId: 'R-anchor-forge' }, execCtx(workspace))
  assert.equal(forged.status, 'corrupted')
  assert.equal(forged.error.code, 'E_ANCHOR_MISMATCH')
  assert.equal(forged.outputs, null, 'corrupted 不得渲染 outputs')
  assert.deepEqual(forged.nodes, [], 'corrupted 不得渲染节点 output')
})

test('[A60.3] 前缀截断（删末条 run/ended）→ corrupted（终态锚点 lastSeq/lastHash 不匹配）', async (t) => {
  const workspace = await tempDir('m1-anchor-trunc-')
  t.after(() => fs.rmSync(workspace, { recursive: true, force: true }))
  const domain = makeStorageDomain()
  const { startActivation } = makeActivations()
  const { tools } = makeTools({
    startActivation,
    extraServices: { workingDirectory: { get: () => workspace }, storageDomain: domain },
  })
  const result = await tools.get('flow_run').execute({ flow: FLOW_FIXTURE, runId: 'R-anchor-trunc' }, execCtx(workspace))
  assert.equal(result.status, 'succeeded', JSON.stringify(result.error))
  // 删掉最后一条（run/ended）→ 本地链仍是合法前缀，但终态锚点不认
  const lines = fs.readFileSync(result.journalPath, 'utf8').trim().split('\n')
  assert.ok(lines.length > 2)
  fs.writeFileSync(result.journalPath, `${lines.slice(0, -1).join('\n')}\n`, 'utf8')
  const status = await tools.get('flow_status').execute({ runId: 'R-anchor-trunc' }, execCtx(workspace))
  assert.equal(status.status, 'corrupted')
  assert.equal(status.error.code, 'E_ANCHOR_MISMATCH')
})

test('[A60.5] 崩溃三态 + 降级：compareAnchorWithJournal 纯函数（verified/unfinalized/corrupted/stale/unverified）', () => {
  const entries = [
    { seq: 1, hash: 'sha256:h1' },
    { seq: 2, hash: 'sha256:h2' },
  ]
  const facts = {
    journalExists: true,
    entries,
    lastSeq: 2,
    lastHash: 'sha256:h2',
    status: 'succeeded',
    flowHash: 'FH',
    rootRealpath: 'C:/ws/.dsh-flow',
  }
  const baseAnchor = { runId: 'R', anchorRef: 'flow_anchor:R', rootRealpath: 'C:/ws/.dsh-flow', flowHash: 'FH' }

  assert.equal(compareAnchorWithJournal({ anchor: { ...baseAnchor, state: 'finalized', lastSeq: 2, lastHash: 'sha256:h2', status: 'succeeded' }, facts }).integrity, 'verified')
  // 崩溃三态①：create 锚存在 + finalize 缺失 + 本地链在 create 点一致 → unfinalized（合法，允许 resume）
  assert.equal(compareAnchorWithJournal({ anchor: { ...baseAnchor, state: 'open', lastSeq: 1, lastHash: 'sha256:h1' }, facts }).integrity, 'unfinalized')
  // 崩溃三态③：create 锚在但本地链前缀被替换/截断 → corrupted
  assert.equal(
    compareAnchorWithJournal({ anchor: { ...baseAnchor, state: 'open', lastSeq: 2, lastHash: 'sha256:forged' }, facts }).integrity,
    'corrupted',
  )
  // 回滚：终态锚点 lastSeq 比本地大 → corrupted
  assert.equal(
    compareAnchorWithJournal({ anchor: { ...baseAnchor, state: 'finalized', lastSeq: 9, lastHash: 'sha256:h9', status: 'succeeded' }, facts }).integrity,
    'corrupted',
  )
  // 换绑：root/flowHash 不匹配 → corrupted
  assert.equal(
    compareAnchorWithJournal({ anchor: { ...baseAnchor, rootRealpath: 'D:/other', flowHash: 'FH2', state: 'finalized', lastSeq: 2, lastHash: 'sha256:h2', status: 'succeeded' }, facts }).integrity,
    'corrupted',
  )
  // stale：锚点在、journal/root 已删除 → stale
  assert.equal(compareAnchorWithJournal({ anchor: { ...baseAnchor, state: 'finalized' }, facts: { ...facts, journalExists: false } }).integrity, 'stale')
  // unverified：无锚点 → unverified
  assert.equal(compareAnchorWithJournal({ anchor: null, facts }).integrity, 'unverified')
})
