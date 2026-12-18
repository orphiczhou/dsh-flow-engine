/**
 * M1/T1 · A62 错误码直通用例
 *
 * 背景（R3 M-1 / docs/11 A62）：插件工具层原先把所有异常包成 E_INTERNAL，
 * 真实原因（如 E_RUN_LOCKED）被吞 → 同进程二次 resume 只见 "E_INTERNAL" 难自纠。
 * 本用例用 fake engineResolver 直接驱动 flow_resume，断言具名错误原样透出。
 *
 * 只依赖公开模块 lib/tools.js；不修改 offline-smoke.test.mjs（docs/11 §2.2）。
 */

import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'

import { createFlowTools } from '../lib/tools.js'

function makeTools(engine) {
  const resolver = {
    kind: engine.kind,
    get: async () => engine,
  }
  return createFlowTools({ engineResolver: resolver, config: {}, log: () => {}, ports: {} })
}

function execCtx(cwd) {
  return { agent: { session: { id: 'ses-a62' } }, cwd, signal: new AbortController().signal }
}

test('[A62] flow_resume 具名错误直通：E_RUN_LOCKED 不包装成 E_INTERNAL', async (t) => {
  const storageDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-flow-a62-'))
  t.after(() => fs.rmSync(storageDir, { recursive: true, force: true }))

  const engine = {
    kind: 'flow-core',
    engineInfo: { name: 'flow-core', sha: 'test-sha' },
    async run() {
      throw new Error('unexpected run()')
    },
    async resume() {
      const error = new Error('run R-a62 已被占用（owner.lock 存在）')
      error.code = 'E_RUN_LOCKED'
      throw error
    },
    async status() {
      return {}
    },
    async list() {
      return { runs: [] }
    },
  }

  const tools = makeTools(engine)
  const flowResume = tools.find((tool) => tool.name === 'flow_resume')
  assert.ok(flowResume, '应存在 flow_resume 工具')

  const result = await flowResume.execute({ runId: 'R-a62' }, execCtx(storageDir))
  assert.equal(result.ok, false)
  assert.equal(result.error.code, 'E_RUN_LOCKED', `A62：应直通 E_RUN_LOCKED，实际 ${result.error.code}`)
  assert.notEqual(result.error.code, 'E_INTERNAL')
  assert.match(result.error.message, /owner\.lock/)
})

test('[A62b] 无 code 的意外异常仍回落 E_INTERNAL（不伪造具名错误）', async (t) => {
  const storageDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-flow-a62b-'))
  t.after(() => fs.rmSync(storageDir, { recursive: true, force: true }))

  const engine = {
    kind: 'flow-core',
    engineInfo: { name: 'flow-core', sha: 'test-sha' },
    async run() {
      throw new Error('unexpected run()')
    },
    async resume() {
      throw new Error('boom without code')
    },
    async status() {
      return {}
    },
    async list() {
      return { runs: [] }
    },
  }

  const tools = makeTools(engine)
  const flowResume = tools.find((tool) => tool.name === 'flow_resume')
  const result = await flowResume.execute({ runId: 'R-a62b' }, execCtx(storageDir))
  assert.equal(result.ok, false)
  assert.equal(result.error.code, 'E_INTERNAL')
})
